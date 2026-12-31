"""Streaming off-VM ``fast-search`` collection pack builder for all search collections.

Key invariants:
- Streams source rows and holds a bounded number of them, never a whole multi-GB input. Rows that a source's
  ``row_filters`` refuse are dropped in SQL and never reach a shard.
- A collection of one archive gets one shard per input file, and folds each shard's ``FSBM0003`` stats into a
  single :class:`GlobalBm25Accumulator` before the next. A larger one is split by a hash of ``doc_id`` across
  ``recommended_shards`` in the same single pass. Its rows name their shard in a ``shard`` column, which
  ``dataset.json`` gives as ``shard_by``, and ``multi_shard_manifest_staging.json`` states the archive this makes
  in ``fast-search``'s own manifest format. Either way the corpus statistics are the same exact sums, which every
  shard must score with (Lean 4 T4).
- ``member_key`` is unique within its source and is the key an archive publishes, so ``decode_member_key`` in
  ``ddk.serenedb_policy`` turns a search hit back into its record. NULL key parts are ``""``, and values are joined
  as they stand, because the decoder knows no escape, or listed as JSON where two records could join alike. It hands
  back whole, unread, the few keys that it cannot split, and the manifest counts them. A disk-spilled DuckDB query
  checks uniqueness across every shard.
- Where a publisher repeats records (``allow_duplicate_keys``), the rows of one key become one document. It lists
  all their URLs in ``source_urls``, and has a ``source_url`` only where they share it.
- Emits normalized shard Parquet carrying ``member_key``, canonical ``source_id``, ``title``,
  ``text``, ``identifiers``, ``date_value``, ``source_url``, and typed ``list<string>`` facet
  columns alongside a ``migrate_to_fast_search.py --dataset``-compatible ``dataset.json``.

Pack the result with ``migrate_to_fast_search.py pack --collections-manifest <pack>/collections_manifest.json
--out <archives>``. That file asks for global statistics (``fsbm3``, or ``fsbm2`` for one archive), which
``dataset.json`` has no way to say and the tool does not assume. ``manifest.json`` states the format this gives the
archives: ``FSBM0003``, or ``FSBM0002`` for one.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import ExitStack
from dataclasses import dataclass
from datetime import UTC, date, datetime
from itertools import chain, islice
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from spicy_regs.transforms.court_privacy import require_cluster_flags
from spicy_regs.parquet_layout import BufferedParquetWriter
from spicy_regs.relationship_views.core import quoted
from spicy_regs.search_pack.bm25_stats import (
    BM25_B,
    BM25_FORMAT_MAGIC,
    BM25_K1,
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
    SOURCE_URLS_COLUMN,
    CoreCollectionSpec,
    SourcePackSpec,
    build_all_collection_specs,
    build_core_collection_specs,
)
from spicy_regs.transforms.build_comments_search import MAX_MEMBER_KEY_CHARS

DEFAULT_BATCH_SIZE = 4_096
DEFAULT_ROW_GROUP_SIZE = 16_384
#: Buffered text that forces a write before ``row_group_size`` rows do: one hearing transcript can run to 1 MB.
MAX_BUFFERED_TEXT_CHARS = 32 * 1024**2
#: Length at which a title joined from several columns stops; a source map may let one fall through to prose.
MAX_JOINED_TITLE_CHARS = 300

#: ``fast-search``'s manifest of one collection in several archives (``fast_search.server_archive``).
MULTI_SHARD_SCHEMA = "fast-search/multi-shard-archive"
MULTI_SHARD_SCHEMA_VERSION = 1
#: Column that names a row's shard. Only a pack of several archives has it.
SHARD_COLUMN = "shard"
#: The name ``migrate_to_fast_search.py`` looks for beside ``dataset.json``.
CORPUS_STATS_FILE = "fsbm3_corpus_stats.json"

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


@dataclass(frozen=True, slots=True)
class CollectionBuildResult:
    """Receipt returned by :func:`build_collection_pack`."""

    collection: str
    output_dir: Path
    manifest_path: Path
    dataset_manifest_path: Path
    collections_manifest_path: Path
    global_stats_path: Path
    global_stats: GlobalBm25Stats
    shards: tuple[ShardBuildResult, ...]
    #: Rows merged into another row of the same key.
    duplicate_keys_by_source: dict[str, int]
    filtered_rows_by_source: dict[str, int]
    #: Documents whose key DDK hands back whole, for each source with free text in its key.
    unresolved_keys_by_source: dict[str, int]
    #: Those among them whose key is too long to publish, as ``sourceId``, published ``memberKey`` and ``chars``.
    overlong_keys: tuple[dict[str, Any], ...]
    #: Written only when the collection is split across archives.
    multi_shard_manifest_path: Path | None = None


def _scalar_to_str(value: Any) -> str:
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


def _collection_pack_schema(spec: CoreCollectionSpec, facet_fields: Sequence[str], *, sharded: bool) -> pa.Schema:
    shard = [pa.field(SHARD_COLUMN, pa.string(), nullable=False)] if sharded else []
    lists = [*([SOURCE_URLS_COLUMN] if spec.lists_source_urls else []), *facet_fields]
    listed = [pa.field(name, pa.list_(pa.string()), nullable=False) for name in lists]
    schema = pa.schema([*_BASE_PACK_FIELDS, *shard, *listed])
    # A row is given its shard in a single archive too, which would overwrite the values of a facet of that name.
    if taken := [name for name in facet_fields if name == SHARD_COLUMN or schema.names.count(name) > 1]:
        raise ValueError(f"Collection {spec.name!r} gives a facet the name of another pack column: {taken}")
    return schema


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
    - A column that ``allow_at_in_free_text_keys`` names may hold ``"@"``, which is joined as it stands, as
      ``spicyentities`` joins its own. The decoder then finds a part too many and hands the key back whole. An
      escape would do worse: it knows none, so ``100% Rule`` stored as ``100%25 Rule`` reads back as that.
    - With two such columns, different records can join to one key: ``Acme`` with ``amy@example.org``, and
      ``Acme@amy`` with ``example.org``. There a key with ``"@"`` in either is a JSON array of its parts instead,
      stated as ``"json"``. It spells the character ``\\u0040``, so the decoder never splits it.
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
        exempt = encoding == "at" and col in allow_at_in_free_text_keys
        if composite and separator in text and not exempt:
            raise ValueError(
                f"FSEK0002 key column {col!r} contains delimiter {separator!r} under keyEncoding={encoding!r}: {text!r}"
            )
        parts.append(text)

    if encoding == "hex":
        return parts[0].encode("utf-8").hex(), "hex"
    free_text = allow_at_in_free_text_keys.intersection(key_fields)
    if encoding == "at" and len(free_text) > 1 and any("@" in part for part in parts):
        return json.dumps(parts, ensure_ascii=False, separators=(",", ":")).replace("@", "\\u0040"), "json"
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


def _member_key(source: SourcePackSpec, exact_key: str) -> str:
    """Return the key an archive publishes: the exact key, or its digest where that is longer than one accepts.

    A shortened key could name another record, or two at once. A digest holds no ``"@"``, so DDK hands it back
    whole, and ``exact_key`` keeps what it stands for. Only free text runs this long; elsewhere it is bad input.
    """
    if len(exact_key) <= MAX_MEMBER_KEY_CHARS:
        return exact_key
    if not source.allow_at_in_free_text_keys:
        raise ValueError(
            f"Source {source.source_id!r}: exact key of {len(exact_key):,} characters is over the "
            f"{MAX_MEMBER_KEY_CHARS:,} an archive accepts: {exact_key[:80]!r}..."
        )
    return f"sha256-{hashlib.sha256(exact_key.encode('utf-8')).hexdigest()}"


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


def _date_value(text: str) -> str | None:
    """Return a source date in ISO form, or None: consumers cast this column, and ``Spring 2018`` would fail it."""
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
    parquet_path: Path,
    columns: Sequence[str],
    *,
    where: str,
    batch_size: int,
    memory_limit: str,
    tmp_dir: Path,
) -> Iterator[dict[str, Any]]:
    """Stream the rows a source may index, in file order.

    Filters run in DuckDB, so a NULL compares as it does in the ``search_views`` that declare them. Without
    filters a batch stays inside one row group, which ``parquet_layout`` caps at 32 MB however long its text.
    """
    if where:
        names = ", ".join(map(quoted, columns))
        with spilling_duckdb(memory_limit, tmp_dir, ordered=True) as con:
            passing = con.execute(
                f"SELECT {names} FROM read_parquet(?, hive_partitioning=false) WHERE {where}", [str(parquet_path)]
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
    *,
    facet_fields: Sequence[str],
    batch_size: int,
    memory_limit: str,
    tmp_dir: Path,
) -> Iterator[tuple[dict[str, Any], list[str]]]:
    """Yield one input file's documents, each as its pack row and the tokens a packer will count for it."""
    types = {column.name: column.type for column in pq.read_schema(parquet_path)}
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
    facets = [(facet, source.facet_column_map.get(facet, ())) for facet in facet_fields]
    where = source.filter_sql(types)
    rows = _iter_rows(
        parquet_path, columns, where=where, batch_size=batch_size, memory_limit=memory_limit, tmp_dir=tmp_dir
    )
    for row in rows:
        exact_key, key_encoding = encode_exact_key_with_mode(
            row,
            source.key_fields,
            source.key_encoding,
            nullable_key_fields=source.nullable_key_fields,
            allow_at_in_free_text_keys=source.allow_at_in_free_text_keys,
        )
        member_key = _member_key(source, exact_key)
        cleaned = {column: _clean_text(row[column], clean) for column, clean in cleaners.items()}
        title = _join_title(cleaned[c] for c in titles) if len(titles) > 1 else "".join(cleaned[c] for c in titles)
        text = "\n".join(cleaned[c] for c in texts if cleaned[c])
        # A packer indexes the title of a document that has no text, and refuses statistics that do not.
        tokens = tokenize_text(text or title)
        page = row.get(source.source_url_field or "")
        yield (
            {
                "doc_id": f"{source.default_source_id}@{member_key}",
                "source_id": source.default_source_id,
                "member_key": member_key,
                "table_name": source.table_name,
                "exact_key": exact_key,
                "key_encoding": key_encoding,
                "title": title or None,
                "text": text,
                "identifiers": _distinct(row, source.identifiers_columns),
                "date_value": _date_value(next(_strings(row.get(source.date_column or "")), "")),
                # Merged rows that differ here have no one page, and one row's would pass for the source of them all.
                "source_url": None if isinstance(page, list) and len(page) > 1 else next(_strings(page), None),
                SOURCE_URLS_COLUMN: list(_strings(page)),  # Written only where ``pack_schema`` has the column.
                "doc_len": len(tokens),
                "term_count_unique": len(set(tokens)),
                "text_sha256": hashlib.sha256(text.encode("utf-8")).hexdigest(),
                **{facet: _facet_values(row, facet, bound_columns) for facet, bound_columns in facets},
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
    """Disk-spilled DuckDB join of court opinions to their texts and clusters.

    DDK shows the opinion and cluster ID of a document wherever ``court_opinions`` is public, even if the texts are
    withheld. So both come from ``court_opinions``, and a text that it does not have under the same two IDs is left out.
    Require an explicitly unblocked parent even for previously built text files.
    """
    t_sql = ", ".join(sql_literal(str(p)) for p in opinion_texts_paths)
    if not opinion_clusters_paths:
        raise ValueError("Opinion search requires court_opinion_clusters with Boolean blocked")
    for path in opinion_clusters_paths:
        require_cluster_flags(pq.read_schema(path))
    c_sql = ", ".join(sql_literal(str(p)) for p in opinion_clusters_paths)
    o_sql = ", ".join(sql_literal(str(p)) for p in opinions_paths)

    t_cols = set(pq.read_schema(opinion_texts_paths[0]).names)
    c_cols = set(pq.read_schema(opinion_clusters_paths[0]).names)
    o_cols = set(pq.read_schema(opinions_paths[0]).names)

    def col_expr(alias: str, avail: set[str], name: str) -> str:
        return f"{alias}.{quoted(name)} AS {quoted(name)}" if name in avail else f"NULL::VARCHAR AS {quoted(name)}"

    select_parts = [
        col_expr("o", o_cols, "opinion_id"),
        col_expr("o", o_cols, "cluster_id"),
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
    from_sql += (
        f" INNER JOIN read_parquet([{c_sql}], hive_partitioning=false) c"
        ' ON CAST(t."cluster_id" AS VARCHAR) = CAST(c."cluster_id" AS VARCHAR) AND c.blocked IS FALSE'
        f" INNER JOIN read_parquet([{o_sql}], hive_partitioning=false) o"
        ' ON CAST(t."opinion_id" AS VARCHAR) = CAST(o."opinion_id" AS VARCHAR)'
        ' AND CAST(t."cluster_id" AS VARCHAR) = CAST(o."cluster_id" AS VARCHAR)'
    )

    with spilling_duckdb(memory_limit, tmp_dir) as con:
        con.execute(
            f"COPY (SELECT {', '.join(select_parts)} {from_sql}) TO {sql_literal(str(dest_path))} "
            "(FORMAT PARQUET, COMPRESSION ZSTD)"
        )
    return dest_path


def shard_index(doc_id: str, shard_count: int) -> int:
    """Return the shard that holds ``doc_id``, which no input order can change."""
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
            row[SHARD_COLUMN] = stats[index].shard_id  # Written only where ``pack_schema`` has the column.
            stats[index].add_document(tokens)
            pending[index].append(row)
            buffered_rows += 1
            buffered_chars += len(row["text"])
            if buffered_rows >= row_group_size or buffered_chars >= MAX_BUFFERED_TEXT_CHARS:
                flush()
                buffered_rows = buffered_chars = 0
        flush()

    for shard, docs_path in zip(stats, group.docs_paths.values(), strict=True):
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
        )
        yield receipt, shard


def _repeated_keys(docs_paths: Sequence[Path], *, memory_limit: str, tmp_dir: Path) -> dict[str, tuple[int, str]]:
    """Map each ``source_id`` that repeats a key to its extra rows and one such key, spilling to disk."""
    if not docs_paths:
        return {}
    with spilling_duckdb(memory_limit, tmp_dir) as con:
        rows = con.execute(
            """
            SELECT source_id, SUM(copies - 1)::BIGINT, MIN(member_key)
            FROM (
                SELECT source_id, member_key, count(*) AS copies
                FROM read_parquet(?, hive_partitioning=false)
                GROUP BY source_id, member_key
                HAVING count(*) > 1
            )
            GROUP BY source_id
            """,
            [[str(path) for path in docs_paths]],
        ).fetchall()
    return {source_id: (extra, sample) for source_id, extra, sample in rows}


def _unresolved_keys(
    source: SourcePackSpec, docs_paths: Sequence[Path], *, memory_limit: str, tmp_dir: Path
) -> tuple[int, list[dict[str, Any]]]:
    """Count a source's keys that DDK cannot split into columns, and list those published as a digest."""
    if not docs_paths:
        return 0, []
    published = "FROM read_parquet(?, hive_partitioning=false) WHERE source_id = ?"
    bound = [[str(path) for path in docs_paths], source.default_source_id]
    with spilling_duckdb(memory_limit, tmp_dir) as con:
        [(unresolved,)] = con.execute(
            f"SELECT count(*) {published} AND len(string_split(member_key, '@')) <> {len(source.key_fields)}", bound
        ).fetchall()
        overlong = con.execute(
            f"SELECT member_key, length(exact_key) {published} AND member_key <> exact_key ORDER BY member_key", bound
        ).fetchall()
    return unresolved, [{"sourceId": source.source_id, "memberKey": key, "chars": chars} for key, chars in overlong]


def _filtered_row_count(source: SourcePackSpec, files: Sequence[Path], *, memory_limit: str, tmp_dir: Path) -> int:
    """Count the input rows a source's filters refuse, so a filter that takes everything or nothing shows."""
    refused = 0
    with spilling_duckdb(memory_limit, tmp_dir) as con:
        for path in files:
            if where := source.filter_sql(pq.read_schema(path).names):
                counted = f"SELECT count(*) FROM read_parquet(?, hive_partitioning=false) WHERE ({where}) IS NOT TRUE"
                refused += con.execute(counted, [str(path)]).fetchall()[0][0]
    return refused


def _build_migrate_dataset_manifest(
    spec: CoreCollectionSpec,
    output_dir: Path,
    *,
    release_id: str | None,
    has_any_date: bool,
    filter_cols: Sequence[str],
    sharded: bool,
) -> dict[str, Any]:
    """Build a ``migrate_to_fast_search.py --dataset``-compatible ``dataset.json``."""
    fields: dict[str, Any] = {
        "key": "member_key",
        "title": "title",
        "text": ["text"],
        "url": "source_url",
        "identifiers": "identifiers",
    }
    if has_any_date:
        fields["date_default"] = "date_value"
    if filter_cols:
        fields["filter_fields"] = list(filter_cols)
    docs_glob = "shards/*/docs.parquet" if sharded else "shards/*/*/docs.parquet"
    manifest: dict[str, Any] = {
        "input": {"parquet": str((output_dir / docs_glob).resolve())},
        "label": spec.label,
        "default_source_id": spec.sources[0].default_source_id,
        "corpus_stats_path": CORPUS_STATS_FILE,
        "fields": fields,
    }
    if sharded:
        manifest["shard_by"] = SHARD_COLUMN
    if release_id is not None:
        manifest["release_id"] = release_id
    return manifest


def _multi_shard_manifest(
    spec: CoreCollectionSpec, shards: Sequence[ShardBuildResult], *, release_id: str | None
) -> dict[str, Any]:
    """State the archive a packer makes of these shards, as its first release of them.

    ``fast-search`` lists only shards that hold documents, and records ``fsbm2`` as the mode of ``FSBM0003`` shards.
    """
    return {
        "schema": MULTI_SHARD_SCHEMA,
        "schemaVersion": MULTI_SHARD_SCHEMA_VERSION,
        "shardBy": SHARD_COLUMN,
        "numDocs": sum(shard.doc_count for shard in shards),
        "hasGlobalIdf": True,
        "shards": [
            {"name": shard.shard_id, "dir": f"shards/{shard.shard_id}", "numDocs": shard.doc_count, "releaseSeq": 1}
            for shard in shards
            if shard.doc_count
        ],
        "collectionMeta": {
            "label": spec.label,
            "release_id": release_id,
            "tokenizer": DEFAULT_TOKENIZER,
            "lexicalMode": "fsbm2",
            "exactMode": "fsek2",
        },
        "projection": None,
    }


def _merge_repeated_records(
    source: SourcePackSpec, files: Sequence[Path], *, memory_limit: str, tmp_dir: Path
) -> tuple[Path, int]:
    """Write a table with one row for each key, and count the rows this folds into another.

    A key names all its rows, and a DDK lookup returns them all, so they are one document. Each column outside the
    key becomes a list of the distinct values the rows hold, in order, so none is lost to search and none depends
    on the order of the input. The tables that repeat records are small: the lists have to fit in memory. NULL and
    ``""`` make the same key text, so they group as one.
    """
    dest = tmp_dir / f"{source.source_id}.parquet"
    columns = dict.fromkeys(name for path in files for name in pq.read_schema(path).names)
    keys = ", ".join(f"coalesce({name}::VARCHAR, '') AS {name}" for name in map(quoted, source.key_fields))
    lists = "".join(
        f", list(DISTINCT {name} ORDER BY {name}) AS {name}"
        for name in (quoted(column) for column in columns if column not in source.key_fields)
    )
    inputs = ", ".join(sql_literal(str(path)) for path in files)
    with spilling_duckdb(memory_limit, tmp_dir) as con:
        [(kept,)] = con.execute(
            f"COPY (SELECT {keys}{lists} FROM read_parquet([{inputs}], union_by_name=true, hive_partitioning=false) "
            f"GROUP BY ALL ORDER BY ALL) TO {sql_literal(str(dest))} (FORMAT PARQUET, COMPRESSION ZSTD)"
        ).fetchall()
    return dest, sum(pq.read_metadata(path).num_rows for path in files) - kept


def _source_files(
    source: SourcePackSpec,
    input_sources: Mapping[str, Path | Sequence[Path]],
    companion_tables: Mapping[str, Path | Sequence[Path]],
    *,
    memory_limit: str,
    tmp_dir: Path,
) -> tuple[list[Path], int]:
    """List the files that hold a source's rows, one row to a key, and count the rows merged to make it so.

    ``court_opinions`` is joined to its companion tables where they are given.
    """
    files = expand_parquet_files(input_sources[source.source_id])
    if source.source_id == "court_opinions":
        if "court_opinion_texts" not in companion_tables:
            raise ValueError("Opinion search requires court_opinion_texts and court_opinion_clusters")
        clusters = companion_tables.get("court_opinion_clusters")
        joined = _materialize_court_opinions_join(
            opinion_texts_paths=expand_parquet_files(companion_tables["court_opinion_texts"]),
            opinion_clusters_paths=[] if clusters is None else expand_parquet_files(clusters),
            opinions_paths=files,
            dest_path=tmp_dir / "court_opinions_joined.parquet",
            memory_limit=memory_limit,
            tmp_dir=tmp_dir,
        )
        files = [joined]
    filters = (entry["column"] for entry in source.row_filters if "optional" not in entry)
    required = dict.fromkeys([*source.key_fields, *filters])
    for path in files:
        names = set(pq.read_schema(path).names)
        if missing := [column for column in required if column not in names]:
            raise ValueError(f"{path}: source {source.source_id!r} missing key or filter columns {missing}")
    if not source.allow_duplicate_keys:
        return files, 0
    merged, repeats = _merge_repeated_records(source, files, memory_limit=memory_limit, tmp_dir=tmp_dir)
    return [merged], repeats


def _refuse_leftover_shards(output_dir: Path, planned: set[Path]) -> None:
    """Refuse shards this build will not overwrite: ``dataset.json`` names shards by glob and would index them."""
    if leftover := sorted(set(output_dir.glob("shards/**/docs.parquet")) - planned):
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
    batch_size: int = DEFAULT_BATCH_SIZE,
    row_group_size: int = DEFAULT_ROW_GROUP_SIZE,
    check_duplicates: bool = True,
    memory_limit: str = "1GB",
    max_docs: int | None = None,
) -> CollectionBuildResult:
    """Stream one collection's source Parquet into pack artifacts + manifests.

    ``shard_count`` defaults to the spec's ``recommended_shards``. With 1, which any collection may ask for, each
    input file is a shard of a single archive (``FSBM0002``). With more, each shard is an archive of its own and
    scores with the shared corpus statistics (``FSBM0003``). Either way the statistics written here are ``FSBM0003``,
    and a ``bm25_format`` that would score without them is refused.
    """
    if bm25_format in FORBIDDEN_BM25_FORMATS or bm25_format != BM25_FORMAT_MAGIC:
        validate_bm25_manifest({"format": bm25_format, "scope": "global_additive"})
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
    sharded = shard_count > 1
    pack_schema = _collection_pack_schema(spec, all_facet_fields, sharded=sharded)

    shard_results: list[ShardBuildResult] = []
    accumulator = GlobalBm25Accumulator(spec.name)

    with TemporaryDirectory(prefix=".pack-tmp-", dir=output_dir) as tmp_str:
        tmp_dir = Path(tmp_str)
        files: dict[str, list[Path]] = {}
        repeats: dict[str, int] = {}
        for source in sources:
            files[source.source_id], repeats[source.source_id] = _source_files(
                source, input_sources, companion_tables or {}, memory_limit=memory_limit, tmp_dir=tmp_dir
            )
        groups: list[_ShardGroup] = []
        for source in sources:
            for idx, parquet_path in enumerate(files[source.source_id]):
                documents = _iter_documents(
                    source,
                    parquet_path,
                    facet_fields=all_facet_fields,
                    batch_size=batch_size,
                    memory_limit=memory_limit,
                    tmp_dir=tmp_dir,
                )
                docs_path = output_dir / "shards" / source.source_id / f"part-{idx:04d}" / "docs.parquet"
                shard_id = f"{source.source_id}.part-{idx:04d}"
                groups.append(_ShardGroup(source.source_id, {shard_id: docs_path}, documents))
        if sharded:
            names = [f"shard-{idx:04d}-of-{shard_count:04d}" for idx in range(shard_count)]
            docs_paths = {name: output_dir / "shards" / name / "docs.parquet" for name in names}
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

        written = [shard.docs_path for shard in shard_results]
        repeated = _repeated_keys(written, memory_limit=memory_limit, tmp_dir=tmp_dir) if check_duplicates else {}
        for source in sources:
            if source.default_source_id in repeated:
                extra, sample_key = repeated[source.default_source_id]
                raise ValueError(
                    f"Duplicate FSEK0002 key detected in source {source.source_id!r}: "
                    f"{extra} extra row(s), sample={sample_key!r}"
                )
        duplicate_keys_by_source = {
            source.source_id: repeats[source.source_id]
            for source in sources
            if check_duplicates or source.allow_duplicate_keys
        }
        unresolved_keys_by_source: dict[str, int] = {}
        overlong_keys: list[dict[str, Any]] = []
        for source in sources:
            if source.allow_at_in_free_text_keys:
                unresolved_keys_by_source[source.source_id], overlong = _unresolved_keys(
                    source, written, memory_limit=memory_limit, tmp_dir=tmp_dir
                )
                overlong_keys += overlong
        filtered_rows_by_source = {
            source.source_id: _filtered_row_count(
                source, files[source.source_id], memory_limit=memory_limit, tmp_dir=tmp_dir
            )
            for source in sources
            if source.row_filters
        }

    global_stats = accumulator.finalize()
    global_stats_path = output_dir / CORPUS_STATS_FILE
    write_json_atomic(global_stats_path, global_stats.to_dict())

    dataset_manifest_path = output_dir / "dataset.json"
    dataset_manifest = _build_migrate_dataset_manifest(
        spec,
        output_dir,
        release_id=release_id,
        has_any_date=any(source.date_column is not None for source in sources),
        filter_cols=all_facet_fields,
        sharded=sharded,
    )
    write_json_atomic(dataset_manifest_path, dataset_manifest)
    collections_manifest_path = output_dir / "collections_manifest.json"
    packing = {
        "name": spec.name,
        "label": spec.label,  # Here the tool would show the name instead of the label in ``dataset.json``.
        "dataset": dataset_manifest_path.name,
        "lexical_mode": "fsbm3" if sharded else "fsbm2",
        "exact_mode": "fsek2",
    }
    write_json_atomic(collections_manifest_path, {"collections": [packing]})

    plan = spec.to_plan_dict(release_id=release_id, single_archive=not sharded)
    plan["generatedAt"] = datetime.now(UTC).replace(microsecond=0).isoformat().replace("+00:00", "Z")
    plan["bm25"] |= {
        "k1": BM25_K1,
        "b": BM25_B,
        "num_docs": global_stats.doc_count,
        "total_doc_len": global_stats.total_doc_len,
        "avgdl": global_stats.avgdl,
        "uniqueTerms": len(global_stats.term_df),
        "statsFile": global_stats_path.name,
        "statsSha256": sha256_file(global_stats_path),
    }
    validate_bm25_manifest(plan["bm25"], require_global_scope=True)
    plan["datasetManifestFile"] = dataset_manifest_path.name
    plan["collectionsManifestFile"] = collections_manifest_path.name
    plan["duplicateKeysBySource"] = duplicate_keys_by_source
    plan["filteredRowsBySource"] = filtered_rows_by_source
    plan["unresolvedKeysBySource"] = unresolved_keys_by_source
    plan["overlongKeys"] = overlong_keys
    plan["facets"]["columns"] = list(all_facet_fields)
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
        }
        for s in shard_results
    ]

    multi_shard_manifest_path = None
    if sharded:
        multi_shard_manifest_path = output_dir / "multi_shard_manifest_staging.json"
        write_json_atomic(multi_shard_manifest_path, _multi_shard_manifest(spec, shard_results, release_id=release_id))
        plan["multiShardManifestFile"] = multi_shard_manifest_path.name

    manifest_path = output_dir / "manifest.json"
    write_json_atomic(manifest_path, plan)
    return CollectionBuildResult(
        collection=spec.name,
        output_dir=output_dir,
        manifest_path=manifest_path,
        dataset_manifest_path=dataset_manifest_path,
        collections_manifest_path=collections_manifest_path,
        global_stats_path=global_stats_path,
        global_stats=global_stats,
        shards=tuple(shard_results),
        duplicate_keys_by_source=duplicate_keys_by_source,
        filtered_rows_by_source=filtered_rows_by_source,
        unresolved_keys_by_source=unresolved_keys_by_source,
        overlong_keys=tuple(overlong_keys),
        multi_shard_manifest_path=multi_shard_manifest_path,
    )


def _pack_plan(specs: Mapping[str, CoreCollectionSpec], release_id: str | None) -> dict[str, Any]:
    return {
        "schema_version": PACK_MANIFEST_SCHEMA,
        "release_id": release_id,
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
    """Emit the same plan manifest for all search collections."""
    return _pack_plan(build_all_collection_specs(), release_id)
