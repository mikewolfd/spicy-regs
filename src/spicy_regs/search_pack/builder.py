"""Streaming off-VM ``fast-search`` collection pack builder for all 23 search collections.

Key invariants:
- Streams source rows and holds a bounded number of them, never a whole multi-GB input. Rows that a source's
  ``row_filters`` refuse are dropped in SQL and never reach a shard.
- A collection of one archive gets one shard per input file, and folds each shard's ``FSBM0003`` stats into a
  single :class:`GlobalBm25Accumulator` before the next. A larger one is split by a hash of ``doc_id`` across
  ``recommended_shards`` in the same single pass, with a ``multi_shard_manifest_staging.json``. Either way the
  corpus statistics are the same exact sums, which every shard must score with (Lean 4 T4).
- Verifies ``FSEK0002`` key uniqueness within each source, across every shard, using a disk-spilled DuckDB query
  instead of an unbounded Python ``set[str]``.
- Supports ``nullable_key_fields`` (encoding NULL as ``""`` under ``keyEncoding="at"`` matching
  ``ddk.serenedb_policy.decode_member_key``), lossless ``at+pct`` escaping for declared free-text
  key fields, and ``allow_duplicate_keys=True`` for log tables (``oira_meetings``).
- Emits normalized shard Parquet carrying ``member_key``, canonical ``source_id``, ``title``,
  ``text``, ``identifiers``, ``date_value``, ``source_url``, and typed ``list<string>`` facet
  columns alongside a ``migrate_to_fast_search.py --dataset``-compatible ``dataset.json``.
"""

from __future__ import annotations

import hashlib
import re
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import ExitStack
from dataclasses import dataclass
from datetime import UTC, date, datetime
from itertools import chain, count, islice
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from spicy_regs.parquet_layout import BufferedParquetWriter
from spicy_regs.search_pack.bm25_stats import (
    BM25_FORMAT_MAGIC,
    DEFAULT_TOKENIZER,
    FORBIDDEN_BM25_FORMATS,
    LEAN4_T4_RULE,
    GlobalBm25Accumulator,
    GlobalBm25Stats,
    ShardBm25Stats,
    tokenize_text,
    validate_bm25_manifest,
)
from spicy_regs.search_pack.pack_files import (
    expand_parquet_files,
    sha256_file,
    spilling_duckdb,
    sql_literal,
    write_json_atomic,
)
from spicy_regs.search_pack.specs import (
    EXACT_KEY_FORMAT_MAGIC,
    FACET_BITMAP_FORMAT_MAGIC,
    FACET_PATTERNS,
    PACK_MANIFEST_SCHEMA,
    CoreCollectionSpec,
    SourcePackSpec,
    build_all_collection_specs,
    build_core_collection_specs,
)
from spicy_regs.transforms.search_views import compile_view_filters_sql

DEFAULT_BATCH_SIZE = 4_096
DEFAULT_ROW_GROUP_SIZE = 16_384
#: Buffered text that forces a write before ``row_group_size`` rows do: one hearing transcript can run to 1 MB.
MAX_BUFFERED_TEXT_CHARS = 32 * 1024**2
#: Length at which a title joined from several columns stops; a source map may let one fall through to prose.
MAX_JOINED_TITLE_CHARS = 300

MULTI_SHARD_STAGING_SCHEMA = "spicy-regs.multi-shard-staging.v1"
#: How :func:`shard_index` assigns documents, named in the staging manifest for a reader that must repeat it.
SHARD_ASSIGNMENT = {"column": "doc_id", "function": "sha256_be_u32_mod"}

_DOCS_GLOB = "shards/*/*/docs.parquet"
_US_DATE = re.compile(r"(\d{1,2})/(\d{1,2})/(\d{4})(?!\d)")

_BASE_PACK_FIELDS: tuple[pa.Field, ...] = (
    pa.field("doc_id", pa.string(), nullable=False),
    pa.field("source_id", pa.string(), nullable=False),
    pa.field("member_key", pa.string(), nullable=False),
    pa.field("table_name", pa.string(), nullable=False),
    pa.field("exact_key", pa.string(), nullable=False),
    pa.field("key_encoding", pa.string(), nullable=False),
    pa.field("title", pa.string(), nullable=True),
    pa.field("text", pa.string(), nullable=False),
    pa.field("identifiers", pa.list_(pa.string()), nullable=False),
    pa.field("date_value", pa.string(), nullable=True),
    pa.field("source_url", pa.string(), nullable=True),
    pa.field("doc_len", pa.int64(), nullable=False),
    pa.field("term_count_unique", pa.int32(), nullable=False),
    pa.field("text_sha256", pa.string(), nullable=False),
)
_RESERVED_BASE_NAMES: frozenset[str] = frozenset(f.name for f in _BASE_PACK_FIELDS)


@dataclass(frozen=True, slots=True)
class ShardBuildResult:
    """Receipt for one streamed shard; ``source_id`` is None where a shard mixes the collection's sources."""

    shard_id: str
    source_id: str | None
    docs_path: Path
    docs_sha256: str
    stats_path: Path
    stats_sha256: str
    doc_count: int
    total_doc_len: int
    escaped_key_count: int = 0


@dataclass(frozen=True, slots=True)
class CollectionBuildResult:
    """Receipt returned by :func:`build_collection_pack`."""

    collection: str
    output_dir: Path
    manifest_path: Path
    dataset_manifest_path: Path
    global_stats_path: Path
    global_stats: GlobalBm25Stats
    shards: tuple[ShardBuildResult, ...]
    duplicate_keys_by_source: dict[str, int]
    filtered_rows_by_source: dict[str, int]
    #: Written only when the collection is split across archives.
    multi_shard_manifest_path: Path | None = None


def _scalar_to_str(value: Any) -> str:
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


def _facet_col_name(facet: str) -> str:
    return f"facet_{facet}" if facet in _RESERVED_BASE_NAMES else facet


def _collection_pack_schema(facet_fields: Sequence[str]) -> pa.Schema:
    facet_pa = [pa.field(_facet_col_name(f), pa.list_(pa.string()), nullable=False) for f in facet_fields]
    return pa.schema([*_BASE_PACK_FIELDS, *facet_pa])


def encode_exact_key_with_mode(
    row: Mapping[str, Any],
    key_fields: Sequence[str],
    key_encoding: str | None,
    *,
    nullable_key_fields: frozenset[str] = frozenset(),
    allow_at_in_free_text_keys: frozenset[str] = frozenset(),
) -> tuple[str, str]:
    """Encode a row's ``FSEK0002`` exact key and return ``(encoded_key, effective_encoding)``.

    - Nullable composite components listed in ``nullable_key_fields`` encode as ``""`` under
      ``keyEncoding="at"`` (round-tripping with ``ddk.serenedb_policy.decode_member_key``).
    - Where ``allow_at_in_free_text_keys`` names a column, a composite key with ``"@"`` or ``"%"`` in any
      part is losslessly percent-escaped whole (``"%" -> "%25"``, ``"@" -> "%40"``) and tagged
      ``effective_encoding="at+pct"``. ``"%"`` alone must escape too, or a title holding a literal ``%40``
      takes the key of the same title holding ``"@"``. Other rows remain byte-identical with ``"at"``.
    - Delimiter ``"@"`` inside non-exempt key fields still fails closed with ``ValueError``.
    """
    if not key_fields:
        raise ValueError("Exact key requires at least one key field")
    composite = len(key_fields) > 1
    encoding = key_encoding or ("at" if composite else "raw")
    if composite and encoding not in {"at", "colon"}:
        raise ValueError(f"Composite FSEK0002 key requires 'at' or 'colon' encoding, got {encoding!r}")
    if encoding not in {"raw", "at", "colon", "hex"}:
        raise ValueError(f"Unsupported FSEK0002 key_encoding: {encoding!r}")
    separator = ":" if encoding == "colon" else "@"

    parts: list[str] = []
    for col in key_fields:
        raw = row.get(col)
        text = "" if raw is None else _scalar_to_str(raw)
        if not text and col not in nullable_key_fields:
            raise ValueError(f"FSEK0002 key column {col!r} is {'NULL' if raw is None else 'empty'}")
        if "\x00" in text:
            raise ValueError(f"FSEK0002 key column {col!r} contains NUL")
        escapable = encoding == "at" and col in allow_at_in_free_text_keys
        if composite and separator in text and not escapable:
            raise ValueError(
                f"FSEK0002 key column {col!r} contains delimiter {separator!r} under keyEncoding={encoding!r}: {text!r}"
            )
        parts.append(text)

    if encoding == "raw":
        return parts[0], "raw"
    if encoding == "hex":
        return parts[0].encode("utf-8").hex(), "hex"
    if composite and encoding == "at" and allow_at_in_free_text_keys and any("@" in p or "%" in p for p in parts):
        return "@".join(p.replace("%", "%25").replace("@", "%40") for p in parts), "at+pct"
    return separator.join(parts), encoding


def encode_exact_key(
    row: Mapping[str, Any],
    key_fields: Sequence[str],
    key_encoding: str | None,
    *,
    nullable_key_fields: frozenset[str] = frozenset(),
    allow_at_in_free_text_keys: frozenset[str] = frozenset(),
) -> str:
    """Convenience wrapper returning only the encoded ``FSEK0002`` exact key string."""
    key, _ = encode_exact_key_with_mode(
        row,
        key_fields,
        key_encoding,
        nullable_key_fields=nullable_key_fields,
        allow_at_in_free_text_keys=allow_at_in_free_text_keys,
    )
    return key


def _is_text(dtype: pa.DataType) -> bool:
    """Whether a column holds strings, plain, dictionary-encoded or listed."""
    if pa.types.is_dictionary(dtype) or pa.types.is_list(dtype) or pa.types.is_large_list(dtype):
        return _is_text(dtype.value_type)
    return pa.types.is_string(dtype) or pa.types.is_large_string(dtype) or pa.types.is_string_view(dtype)


def _strings(value: Any) -> Iterator[str]:
    """Yield a column's non-empty values, several for a list column."""
    for item in value if isinstance(value, (list, tuple)) else (value,):
        if item is not None and (text := _scalar_to_str(item).replace("\x00", "").strip()):
            yield text


def _distinct(row: Mapping[str, Any], columns: Iterable[str]) -> list[str]:
    return list(dict.fromkeys(text for column in columns for text in _strings(row.get(column))))


def _clean_text(value: Any, clean: Callable[[str | None], str | None] | None) -> str:
    text = "; ".join(_strings(value))
    return (clean(text) or "").strip() if text and clean else text


def _join_title(parts: Iterable[str]) -> str:
    """Join title columns in order, dropping one that adds no word: ``SMITH, JOHN`` needs no ``JOHN``."""
    kept: list[str] = []
    words: set[str] = set()
    for part in parts:
        if new := set(tokenize_text(part)) - words:
            words |= new
            kept.append(" ".join(part.split()))
    title = " ".join(kept)
    return title if len(title) <= MAX_JOINED_TITLE_CHARS else title[:MAX_JOINED_TITLE_CHARS].rsplit(" ", 1)[0]


def _date_value(value: Any) -> str | None:
    """Return a source date in ISO form, or None: consumers cast this column, and ``Spring 2018`` would fail it."""
    text = "" if value is None else _scalar_to_str(value).strip()
    if us_date := _US_DATE.match(text):
        text = f"{us_date[3]}-{us_date[1]:0>2}-{us_date[2]:0>2}"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    # Python also parses ``20180401``, which a DATE cast refuses.
    return text if text[4] == text[7] == "-" else parsed.date().isoformat()


def _facet_values(row: Mapping[str, Any], facet: str, columns: Sequence[str]) -> list[str]:
    pattern = FACET_PATTERNS.get(facet)
    if pattern is None:
        return _distinct(row, columns)
    stated = ([found for text in _strings(row.get(column)) for found in pattern.findall(text)] for column in columns)
    return list(dict.fromkeys(next(filter(None, stated), ())))


def _iter_rows(
    source: SourcePackSpec,
    parquet_path: Path,
    columns: Sequence[str],
    *,
    batch_size: int,
    memory_limit: str,
    tmp_dir: Path,
) -> Iterator[dict[str, Any]]:
    """Stream the rows a source may index, in file order.

    Filters run in DuckDB, so a NULL compares as it does in the ``search_views`` that declare them. Without
    filters a batch stays inside one row group, which ``parquet_layout`` caps at 32 MB however long its text.
    """
    if source.row_filters:
        names = ", ".join(f'"{column}"' for column in columns)
        with spilling_duckdb(memory_limit, tmp_dir, ordered=True) as con:
            passing = con.execute(
                f"SELECT {names} FROM read_parquet(?, hive_partitioning=false) "
                f"WHERE {compile_view_filters_sql(source.row_filters)}",
                [str(parquet_path)],
            )
            for batch in passing.to_arrow_reader(batch_size):
                yield from batch.to_pylist()
        return
    file = pq.ParquetFile(parquet_path)
    for group in range(file.num_row_groups):
        for batch in file.iter_batches(batch_size=batch_size, row_groups=[group], columns=list(columns)):
            yield from batch.to_pylist()


def _iter_documents(
    source: SourcePackSpec,
    parquet_path: Path,
    ordinals: Iterator[int],
    *,
    facet_fields: Sequence[str],
    tokenizer: str,
    batch_size: int,
    memory_limit: str,
    tmp_dir: Path,
) -> Iterator[tuple[dict[str, Any], list[str]]]:
    """Yield one input file's documents, each as its pack row and the tokens of its text.

    ``ordinals`` numbers a log table's rows across its files, so their ``doc_id`` does not depend on sharding.
    """
    types = {column.name: column.type for column in pq.read_schema(parquet_path)}
    required = dict.fromkeys([*source.key_fields, *(entry["column"] for entry in source.row_filters)])
    if missing := [column for column in required if column not in types]:
        raise ValueError(f"{parquet_path}: source {source.source_id!r} missing key or filter columns {missing}")

    # A year in a title is worth finding (``humira 2022``); other numbers would only add noise terms.
    titles = [c for c in source.title_columns if c in types and (_is_text(types[c]) or pa.types.is_integer(types[c]))]
    texts = [c for c in source.text_source_columns if c in types and (_is_text(types[c]) or c in titles)]
    bound = (
        *source.key_fields,
        *titles,
        *texts,
        *source.identifiers_columns,
        *(column for columns in source.facet_column_map.values() for column in columns),
        source.date_column,
        source.source_url_field,
    )
    columns = [column for column in dict.fromkeys(bound) if column in types]
    cleaners = {column: source.text_cleaners.get(column) for column in (*titles, *texts)}
    facets = [(_facet_col_name(facet), facet, source.facet_column_map.get(facet, ())) for facet in facet_fields]
    rows = _iter_rows(source, parquet_path, columns, batch_size=batch_size, memory_limit=memory_limit, tmp_dir=tmp_dir)
    for row in rows:
        exact_key, key_encoding = encode_exact_key_with_mode(
            row,
            source.key_fields,
            source.key_encoding,
            nullable_key_fields=source.nullable_key_fields,
            allow_at_in_free_text_keys=source.allow_at_in_free_text_keys,
        )
        doc_id = f"{source.default_source_id}@{exact_key}"
        cleaned = {column: _clean_text(row[column], clean) for column, clean in cleaners.items()}
        title = _join_title(cleaned[c] for c in titles) if len(titles) > 1 else "".join(cleaned[c] for c in titles)
        text = "\n".join(cleaned[c] for c in texts if cleaned[c])
        tokens = tokenize_text(text, tokenizer=tokenizer)
        yield (
            {
                "doc_id": f"{doc_id}#{next(ordinals)}" if source.allow_duplicate_keys else doc_id,
                "source_id": source.default_source_id,
                "member_key": exact_key,
                "table_name": source.table_name,
                "exact_key": exact_key,
                "key_encoding": key_encoding,
                "title": title or None,
                "text": text,
                "identifiers": _distinct(row, source.identifiers_columns),
                "date_value": _date_value(row.get(source.date_column or "")),
                "source_url": next(_strings(row.get(source.source_url_field or "")), None),
                "doc_len": len(tokens),
                "term_count_unique": len(set(tokens)),
                "text_sha256": hashlib.sha256(text.encode("utf-8")).hexdigest(),
                **{name: _facet_values(row, facet, bound_columns) for name, facet, bound_columns in facets},
            },
            tokens,
        )


def _materialize_court_opinions_join(
    *,
    opinion_texts_paths: Sequence[Path],
    opinion_clusters_paths: Sequence[Path],
    opinions_paths: Sequence[Path],
    dest_path: Path,
    memory_limit: str,
    tmp_dir: Path,
) -> Path:
    """Disk-spilled DuckDB ``LEFT JOIN`` assembling enriched ``court_opinions`` rows."""
    t_sql = ", ".join(sql_literal(str(p)) for p in opinion_texts_paths)
    c_sql = ", ".join(sql_literal(str(p)) for p in opinion_clusters_paths) if opinion_clusters_paths else ""
    o_sql = ", ".join(sql_literal(str(p)) for p in opinions_paths) if opinions_paths else ""

    t_cols = set(pq.read_schema(opinion_texts_paths[0]).names)
    c_cols = set(pq.read_schema(opinion_clusters_paths[0]).names) if opinion_clusters_paths else set()
    o_cols = set(pq.read_schema(opinions_paths[0]).names) if opinions_paths else set()

    def col_expr(alias: str, avail: set[str], name: str) -> str:
        return f'{alias}."{name}" AS "{name}"' if name in avail else f'NULL::VARCHAR AS "{name}"'

    select_parts = [
        col_expr("t", t_cols, "opinion_id"),
        col_expr("t", t_cols, "cluster_id"),
        col_expr("t", t_cols, "markdown"),
        col_expr("c", c_cols, "case_name"),
        col_expr("c", c_cols, "case_name_full"),
        col_expr("c", c_cols, "court_id"),
        col_expr("c", c_cols, "court_jurisdiction"),
        col_expr("c", c_cols, "date_filed"),
        col_expr("c", c_cols, "precedential_status"),
        col_expr("c", c_cols, "cl_docket_id"),
        col_expr("c", c_cols, "syllabus"),
        col_expr("c", c_cols, "headnotes"),
        col_expr("c", c_cols, "summary"),
        col_expr("c", c_cols, "headmatter"),
        col_expr("c", c_cols, "absolute_url"),
        col_expr("o", o_cols, "opinion_type"),
        col_expr("o", o_cols, "author_str"),
        col_expr("o", o_cols, "per_curiam"),
    ]
    from_sql = f"FROM read_parquet([{t_sql}], hive_partitioning=false) t"
    if c_sql:
        from_sql += (
            f" LEFT JOIN read_parquet([{c_sql}], hive_partitioning=false) c"
            ' ON CAST(t."cluster_id" AS VARCHAR) = CAST(c."cluster_id" AS VARCHAR)'
        )
    else:
        from_sql += " LEFT JOIN (SELECT NULL::VARCHAR AS cluster_id WHERE FALSE) c ON FALSE"
    if o_sql:
        from_sql += (
            f" LEFT JOIN read_parquet([{o_sql}], hive_partitioning=false) o"
            ' ON CAST(t."opinion_id" AS VARCHAR) = CAST(o."opinion_id" AS VARCHAR)'
        )
    else:
        from_sql += " LEFT JOIN (SELECT NULL::VARCHAR AS opinion_id WHERE FALSE) o ON FALSE"

    with spilling_duckdb(memory_limit, tmp_dir) as con:
        con.execute(
            f"COPY (SELECT {', '.join(select_parts)} {from_sql}) TO {sql_literal(str(dest_path))} "
            "(FORMAT PARQUET, COMPRESSION ZSTD)"
        )
    return dest_path


def shard_index(doc_id: str, shard_count: int) -> int:
    """Return the shard that holds ``doc_id``: ``SHARD_ASSIGNMENT``, which no input order can change."""
    return int.from_bytes(hashlib.sha256(doc_id.encode("utf-8")).digest()[:4], "big") % shard_count


@dataclass(frozen=True, slots=True)
class _ShardGroup:
    """Shards that share one stream of documents: a single input file's, or the whole collection's."""

    source_id: str | None
    docs_paths: Mapping[str, Path]
    documents: Iterable[tuple[dict[str, Any], list[str]]]


def _write_shards(
    group: _ShardGroup, *, max_docs: int | None, pack_schema: pa.Schema, row_group_size: int
) -> Iterator[tuple[ShardBuildResult, ShardBm25Stats]]:
    """Write a group's shards in one pass over its documents, then yield each receipt with its statistics.

    Buffered rows are bounded. Vocabulary is not: every open shard keeps its own, so peak memory is the sum of
    the shards' vocabularies, which grows with the language of the collection and not with its documents.
    """
    stats = [ShardBm25Stats(shard_id=shard_id) for shard_id in group.docs_paths]
    pending: list[list[dict[str, Any]]] = [[] for _ in stats]
    escaped = [0] * len(stats)
    buffered_rows = buffered_chars = 0
    with ExitStack() as open_files:
        writers: list[BufferedParquetWriter] = []
        for docs_path in group.docs_paths.values():
            docs_path.parent.mkdir(parents=True, exist_ok=True)
            writer = BufferedParquetWriter(docs_path, pack_schema, compression="zstd", compression_level=3)
            writers.append(open_files.enter_context(writer))

        def flush() -> None:
            for writer, rows in zip(writers, pending, strict=True):
                writer.write_table(pa.Table.from_pylist(rows, schema=pack_schema))
                rows.clear()

        for row, tokens in islice(group.documents, max_docs):
            index = shard_index(row["doc_id"], len(stats))
            stats[index].add_document(tokens)
            escaped[index] += row["key_encoding"] == "at+pct"
            pending[index].append(row)
            buffered_rows += 1
            buffered_chars += len(row["text"])
            if buffered_rows >= row_group_size or buffered_chars >= MAX_BUFFERED_TEXT_CHARS:
                flush()
                buffered_rows = buffered_chars = 0
        flush()

    for shard, docs_path, escaped_keys in zip(stats, group.docs_paths.values(), escaped, strict=True):
        stats_path = docs_path.with_name("stats.fsbm0003.json")
        write_json_atomic(stats_path, shard.to_dict())
        receipt = ShardBuildResult(
            shard_id=shard.shard_id,
            source_id=group.source_id,
            docs_path=docs_path,
            docs_sha256=sha256_file(docs_path),
            stats_path=stats_path,
            stats_sha256=sha256_file(stats_path),
            doc_count=shard.doc_count,
            total_doc_len=shard.total_doc_len,
            escaped_key_count=escaped_keys,
        )
        yield receipt, shard


def _repeated_keys(docs_paths: Sequence[Path], *, memory_limit: str, tmp_dir: Path) -> dict[str, tuple[int, str]]:
    """Map each ``source_id`` that repeats an exact key to its extra rows and one such key, spilling to disk."""
    if not docs_paths:
        return {}
    with spilling_duckdb(memory_limit, tmp_dir) as con:
        rows = con.execute(
            """
            SELECT source_id, SUM(copies - 1)::BIGINT, MIN(exact_key)
            FROM (
                SELECT source_id, exact_key, count(*) AS copies
                FROM read_parquet(?, hive_partitioning=false)
                GROUP BY source_id, exact_key
                HAVING count(*) > 1
            )
            GROUP BY source_id
            """,
            [[str(path) for path in docs_paths]],
        ).fetchall()
    return {source_id: (extra, sample) for source_id, extra, sample in rows}


def _filtered_row_count(source: SourcePackSpec, files: Sequence[Path], *, memory_limit: str, tmp_dir: Path) -> int:
    """Count the input rows a source's filters refuse, so a filter that takes everything or nothing shows."""
    with spilling_duckdb(memory_limit, tmp_dir) as con:
        row = con.execute(
            "SELECT count(*) FROM read_parquet(?, hive_partitioning=false) "
            f"WHERE ({compile_view_filters_sql(source.row_filters)}) IS NOT TRUE",
            [[str(path) for path in files]],
        ).fetchone()
    return row[0] if row else 0


def _build_migrate_dataset_manifest(
    spec: CoreCollectionSpec,
    output_dir: Path,
    *,
    release_id: str | None,
    has_any_date: bool,
    filter_cols: Sequence[str],
) -> dict[str, Any]:
    """Build a ``migrate_to_fast_search.py --dataset``-compatible ``dataset.json``."""
    fields: dict[str, Any] = {
        "key": spec.dataset_key,
        "title": "title",
        "text": ["text"],
        "url": "source_url",
        "identifiers": "identifiers",
    }
    if has_any_date:
        fields["date_default"] = "date_value"
    if filter_cols:
        fields["filter_fields"] = list(filter_cols)
    manifest: dict[str, Any] = {
        "input": {"parquet": str((output_dir / _DOCS_GLOB).resolve())},
        "label": spec.label,
        "default_source_id": spec.sources[0].default_source_id,
        "fields": fields,
    }
    if release_id is not None:
        manifest["release_id"] = release_id
    return manifest


def _source_files(
    source: SourcePackSpec,
    input_sources: Mapping[str, Path | Sequence[Path]],
    companion_tables: Mapping[str, Path | Sequence[Path]],
    *,
    memory_limit: str,
    tmp_dir: Path,
) -> list[Path]:
    """List a source's input files, joining ``court_opinions`` to its companion tables where they are given."""
    files = expand_parquet_files(input_sources[source.source_id])
    if source.source_id != "court_opinions" or "court_opinion_texts" not in companion_tables:
        return files
    clusters = companion_tables.get("court_opinion_clusters")
    joined = _materialize_court_opinions_join(
        opinion_texts_paths=expand_parquet_files(companion_tables["court_opinion_texts"]),
        opinion_clusters_paths=[] if clusters is None else expand_parquet_files(clusters),
        opinions_paths=files,
        dest_path=tmp_dir / "court_opinions_joined.parquet",
        memory_limit=memory_limit,
        tmp_dir=tmp_dir,
    )
    return [joined]


def _refuse_leftover_shards(output_dir: Path, planned: set[Path]) -> None:
    """Refuse shards this build will not overwrite: ``dataset.json`` names shards by glob and would index them."""
    if leftover := sorted(set(output_dir.glob(_DOCS_GLOB)) - planned):
        raise ValueError(
            f"{output_dir} holds {len(leftover)} shard(s) from an earlier build, such as "
            f"{leftover[0].relative_to(output_dir)}; build into an empty directory"
        )


def build_collection_pack(
    spec: CoreCollectionSpec,
    input_sources: Mapping[str, Path | Sequence[Path]],
    output_dir: Path,
    *,
    companion_tables: Mapping[str, Path | Sequence[Path]] | None = None,
    release_id: str | None = None,
    shard_count: int | None = None,
    bm25_format: str = BM25_FORMAT_MAGIC,
    tokenizer: str = DEFAULT_TOKENIZER,
    k1: float = 1.2,
    b: float = 0.75,
    batch_size: int = DEFAULT_BATCH_SIZE,
    row_group_size: int = DEFAULT_ROW_GROUP_SIZE,
    check_duplicates: bool = True,
    memory_limit: str = "1GB",
    max_docs: int | None = None,
) -> CollectionBuildResult:
    """Stream one collection's source Parquet into ``FSBM0003`` pack artifacts + manifests.

    ``shard_count`` defaults to the spec's ``recommended_shards``. With one, each input file is a shard of a
    single archive; with more, each shard is an archive of its own and scores with the shared corpus statistics.
    """
    if bm25_format in FORBIDDEN_BM25_FORMATS or bm25_format != BM25_FORMAT_MAGIC:
        validate_bm25_manifest({"format": bm25_format, "scope": "global_additive"})
    if k1 < 0 or not 0.0 <= b <= 1.0:
        raise ValueError(f"Invalid BM25 hyperparameters k1={k1!r}, b={b!r}")
    if batch_size <= 0 or row_group_size <= 0:
        raise ValueError("batch_size and row_group_size must be positive integers")
    if shard_count is None:
        shard_count = spec.recommended_shards
    if type(shard_count) is not int or shard_count < 1:
        raise ValueError(f"shard_count must be a positive integer, got {shard_count!r}")

    valid_source_ids = {s.source_id for s in spec.sources}
    unknown = sorted(set(input_sources) - valid_source_ids)
    if unknown:
        raise ValueError(
            f"Collection {spec.name!r}: unknown input source_ids {unknown}; expected subset of {sorted(valid_source_ids)}"
        )
    if not input_sources:
        raise ValueError(f"Collection {spec.name!r}: at least one input source Parquet path is required")

    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    sources = [source for source in spec.sources if source.source_id in input_sources]
    all_facet_fields = tuple(f for f in spec.facet_fields if f != "source_id")
    pack_schema = _collection_pack_schema(all_facet_fields)

    shard_results: list[ShardBuildResult] = []
    accumulator = GlobalBm25Accumulator(spec.name)

    with TemporaryDirectory(prefix=".pack-tmp-", dir=output_dir) as tmp_str:
        tmp_dir = Path(tmp_str)
        files = {
            source.source_id: _source_files(
                source, input_sources, companion_tables or {}, memory_limit=memory_limit, tmp_dir=tmp_dir
            )
            for source in sources
        }
        groups: list[_ShardGroup] = []
        for source in sources:
            ordinals = count()
            for idx, parquet_path in enumerate(files[source.source_id]):
                documents = _iter_documents(
                    source,
                    parquet_path,
                    ordinals,
                    facet_fields=all_facet_fields,
                    tokenizer=tokenizer,
                    batch_size=batch_size,
                    memory_limit=memory_limit,
                    tmp_dir=tmp_dir,
                )
                docs_path = output_dir / "shards" / source.source_id / f"part-{idx:04d}" / "docs.parquet"
                shard_id = f"{source.source_id}.part-{idx:04d}"
                groups.append(_ShardGroup(source.source_id, {shard_id: docs_path}, documents))
        if shard_count > 1:
            names = [f"shard-{idx:04d}-of-{shard_count:04d}" for idx in range(shard_count)]
            docs_paths = {f"{spec.name}.{n}": output_dir / "shards" / spec.name / n / "docs.parquet" for n in names}
            groups = [_ShardGroup(None, docs_paths, chain.from_iterable(group.documents for group in groups))]

        # A capped build may stop before its last shard, so it can vouch for no shard already there.
        planned = {path for group in groups for path in group.docs_paths.values()} if max_docs is None else set()
        _refuse_leftover_shards(output_dir, planned)

        remaining = max_docs
        for group in groups:
            if remaining is not None and remaining <= 0:
                break
            for receipt, stats in _write_shards(
                group, max_docs=remaining, pack_schema=pack_schema, row_group_size=row_group_size
            ):
                # Fold the shard's vocabulary into the running total and drop it before the next.
                accumulator.add_shard_stats(stats)
                stats.term_df.clear()
                shard_results.append(receipt)
                if remaining is not None:
                    remaining -= receipt.doc_count

        checked = [source for source in sources if check_duplicates or source.allow_duplicate_keys]
        repeated = _repeated_keys(
            [shard.docs_path for shard in shard_results] if checked else [], memory_limit=memory_limit, tmp_dir=tmp_dir
        )
        duplicate_keys_by_source: dict[str, int] = {}
        for source in checked:
            extra, sample_key = repeated.get(source.default_source_id, (0, None))
            if extra and not source.allow_duplicate_keys:
                raise ValueError(
                    f"Duplicate FSEK0002 key detected in source {source.source_id!r}: "
                    f"{extra} extra row(s), sample={sample_key!r}"
                )
            duplicate_keys_by_source[source.source_id] = extra
        filtered_rows_by_source = {
            source.source_id: _filtered_row_count(
                source, files[source.source_id], memory_limit=memory_limit, tmp_dir=tmp_dir
            )
            for source in sources
            if source.row_filters
        }

    global_stats = accumulator.finalize()
    global_stats_path = output_dir / "global_bm25_stats.fsbm0003.json"
    write_json_atomic(global_stats_path, global_stats.to_dict())

    filter_cols = [_facet_col_name(f) for f in all_facet_fields]
    dataset_manifest_path = output_dir / "dataset.json"
    dataset_manifest = _build_migrate_dataset_manifest(
        spec,
        output_dir,
        release_id=release_id,
        has_any_date=any(source.date_column is not None for source in sources),
        filter_cols=filter_cols,
    )
    write_json_atomic(dataset_manifest_path, dataset_manifest)

    plan = spec.to_plan_dict(release_id=release_id)
    plan["generatedAt"] = datetime.now(UTC).replace(microsecond=0).isoformat().replace("+00:00", "Z")
    plan["bm25"] = {
        "format": BM25_FORMAT_MAGIC,
        "scope": "global_additive",
        "tokenizer": tokenizer,
        "forbiddenFormats": sorted(FORBIDDEN_BM25_FORMATS),
        "calibrationRule": LEAN4_T4_RULE,
        "k1": k1,
        "b": b,
        "num_docs": global_stats.doc_count,
        "total_doc_len": global_stats.total_doc_len,
        "avgdl": global_stats.avgdl,
        "uniqueTerms": len(global_stats.term_df),
        "statsFile": global_stats_path.name,
        "statsSha256": sha256_file(global_stats_path),
    }
    validate_bm25_manifest(plan["bm25"], require_global_scope=True)
    plan["datasetManifestFile"] = dataset_manifest_path.name
    plan["duplicateKeysBySource"] = duplicate_keys_by_source
    plan["filteredRowsBySource"] = filtered_rows_by_source
    plan["facets"]["columns"] = filter_cols
    plan["shards"] = [
        {
            "shardId": s.shard_id,
            "sourceId": s.source_id,
            "docsPath": str(s.docs_path.relative_to(output_dir)),
            "docsSha256": s.docs_sha256,
            "statsPath": str(s.stats_path.relative_to(output_dir)),
            "statsSha256": s.stats_sha256,
            "num_docs": s.doc_count,
            "total_doc_len": s.total_doc_len,
            "escapedKeyCount": s.escaped_key_count,
        }
        for s in shard_results
    ]

    multi_shard_manifest_path = None
    if shard_count > 1:
        multi_shard_manifest_path = output_dir / "multi_shard_manifest_staging.json"
        write_json_atomic(
            multi_shard_manifest_path,
            {
                "format": MULTI_SHARD_STAGING_SCHEMA,
                "targetFile": "multi_shard_manifest.json",
                "collection": spec.name,
                "release_id": release_id,
                "generatedAt": plan["generatedAt"],
                "datasetManifestFile": dataset_manifest_path.name,
                "shardCount": shard_count,
                "assignment": SHARD_ASSIGNMENT,
                # What every shard scores with: its own avgdl and df would rank its documents on another scale.
                "corpusStats": plan["bm25"],
                "shards": plan["shards"],
            },
        )

    manifest_path = output_dir / "manifest.json"
    write_json_atomic(manifest_path, plan)
    return CollectionBuildResult(
        collection=spec.name,
        output_dir=output_dir,
        manifest_path=manifest_path,
        dataset_manifest_path=dataset_manifest_path,
        global_stats_path=global_stats_path,
        global_stats=global_stats,
        shards=tuple(shard_results),
        duplicate_keys_by_source=duplicate_keys_by_source,
        filtered_rows_by_source=filtered_rows_by_source,
        multi_shard_manifest_path=multi_shard_manifest_path,
    )


def _pack_plan(specs: Mapping[str, CoreCollectionSpec], release_id: str | None) -> dict[str, Any]:
    return {
        "schema_version": PACK_MANIFEST_SCHEMA,
        "release_id": release_id,
        "bm25DefaultFormat": BM25_FORMAT_MAGIC,
        "defaultTokenizer": DEFAULT_TOKENIZER,
        "forbiddenBm25Formats": sorted(FORBIDDEN_BM25_FORMATS),
        "calibrationRule": LEAN4_T4_RULE,
        "exactKeyFormat": EXACT_KEY_FORMAT_MAGIC,
        "facetFormat": FACET_BITMAP_FORMAT_MAGIC,
        "collections": {name: spec.to_plan_dict(release_id=release_id) for name, spec in specs.items()},
    }


def build_core_pack_plan(*, release_id: str | None = None) -> dict[str, Any]:
    """Emit the full engine-agnostic plan manifest for all five core regulatory/court collections."""
    return _pack_plan(build_core_collection_specs(), release_id)


def build_all_pack_plan(*, release_id: str | None = None) -> dict[str, Any]:
    """Emit the same plan manifest for all 23 search collections."""
    return _pack_plan(build_all_collection_specs(), release_id)
