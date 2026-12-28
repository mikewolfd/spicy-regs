"""Streaming off-VM ``fast-search`` collection pack builder for the 5 core collections.

Key invariants:
- Streams source Parquet batches via ``ParquetFile.iter_batches`` (never materializes multi-GB inputs
  in RAM) and folds each shard's ``FSBM0003`` stats immediately into a single
  :class:`GlobalBm25Accumulator` before dropping the shard's vocabulary dictionary.
- Verifies ``FSEK0002`` key uniqueness (including cross-file duplicates within a source) using a
  disk-spilled DuckDB query (``SET threads=1``, ``temp_directory``, ``memory_limit``) instead of an
  unbounded Python ``set[str]``.
- Supports ``nullable_key_fields`` (encoding NULL as ``""`` under ``keyEncoding="at"`` matching
  ``ddk.serenedb_policy.decode_member_key``), lossless ``at+pct`` escaping for declared free-text
  key fields containing ``@``, and ``allow_duplicate_keys=True`` for log tables (``oira_meetings``).
- Emits normalized shard Parquet carrying ``member_key``, canonical ``source_id``, ``title``,
  ``text``, ``identifiers``, ``date_value``, ``source_url``, and typed ``list<string>`` facet
  columns alongside a ``migrate_to_fast_search.py --dataset``-compatible ``dataset.json``.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

import duckdb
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
from spicy_regs.search_pack.specs import (
    CORE_COLLECTION_NAMES,
    EXACT_KEY_FORMAT_MAGIC,
    FACET_BITMAP_FORMAT_MAGIC,
    PACK_MANIFEST_SCHEMA,
    CoreCollectionSpec,
    SourcePackSpec,
    build_core_collection_specs,
)
from spicy_regs.transforms.search_hygiene import (
    clean_bill_summary_html,
    clean_congress_constitutional_authority,
    clean_court_cluster_html,
    clean_court_opinion_markdown,
    clean_unified_agenda_abstract,
)

DEFAULT_BATCH_SIZE = 4_096
DEFAULT_ROW_GROUP_SIZE = 16_384

_HTML_CLEANERS: dict[str, Callable[[str | None], str | None]] = {
    "bill_summary_html": clean_bill_summary_html,
    "constitutional_authority": clean_congress_constitutional_authority,
    "court_cluster_html": clean_court_cluster_html,
    "court_opinion_markdown": clean_court_opinion_markdown,
    "unified_agenda_abstract": clean_unified_agenda_abstract,
}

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
    """Receipt for one streamed source shard."""

    shard_id: str
    source_id: str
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


def _sha256_file(path: Path) -> str:
    with path.open("rb") as fh:
        return hashlib.file_digest(fh, "sha256").hexdigest()


def _write_json_atomic(path: Path, payload: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.tmp")
    tmp.write_text(
        json.dumps(payload, indent=2, ensure_ascii=False, sort_keys=False, allow_nan=False) + "\n",
        encoding="utf-8",
    )
    tmp.replace(path)


def _sql_lit(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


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
    - When a column in ``allow_at_in_free_text_keys`` contains literal ``"@"``, the whole composite
      key is losslessly percent-escaped (``"%" -> "%25"``, ``"@" -> "%40"``) and tagged
      ``effective_encoding="at+pct"``; ordinary rows remain byte-identical with ``"at"``.
    - Delimiter ``"@"`` inside non-exempt key fields still fails closed with ``ValueError``.
    """
    if not key_fields:
        raise ValueError("Exact key requires at least one key field")
    encoding = key_encoding or ("raw" if len(key_fields) == 1 else "at")
    if len(key_fields) > 1 and encoding not in {"at", "colon"}:
        raise ValueError(f"Composite FSEK0002 key requires 'at' or 'colon' encoding, got {encoding!r}")
    if encoding not in {"raw", "at", "colon", "hex"}:
        raise ValueError(f"Unsupported FSEK0002 key_encoding: {encoding!r}")

    parts: list[str] = []
    needs_at_pct_escape = False
    for col in key_fields:
        raw = row.get(col)
        if raw is None:
            if col in nullable_key_fields:
                parts.append("")
                continue
            raise ValueError(f"FSEK0002 key column {col!r} is NULL")
        text = _scalar_to_str(raw)
        if "\x00" in text:
            raise ValueError(f"FSEK0002 key column {col!r} contains NUL")
        if not text:
            if col in nullable_key_fields:
                parts.append("")
                continue
            raise ValueError(f"FSEK0002 key column {col!r} is empty")
        if encoding == "at" and len(key_fields) > 1 and "@" in text:
            if col in allow_at_in_free_text_keys:
                needs_at_pct_escape = True
            else:
                raise ValueError(f"FSEK0002 key column {col!r} contains delimiter '@' under keyEncoding='at': {text!r}")
        if encoding == "colon" and len(key_fields) > 1 and ":" in text:
            raise ValueError(f"FSEK0002 key column {col!r} contains delimiter ':' under keyEncoding='colon': {text!r}")
        parts.append(text)

    if encoding == "raw":
        return parts[0], "raw"
    if encoding == "hex":
        return parts[0].encode("utf-8").hex(), "hex"
    if needs_at_pct_escape:
        escaped = [p.replace("%", "%25").replace("@", "%40") for p in parts]
        return "@".join(escaped), "at+pct"
    sep = "@" if encoding == "at" else ":"
    return sep.join(parts), encoding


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


def _clean_text_col(col: str, raw: Any, cleaners: Mapping[str, str]) -> str | None:
    if raw is None:
        return None
    text = _scalar_to_str(raw).replace("\x00", "").strip()
    if not text:
        return None
    cleaner_key = cleaners.get(col)
    if cleaner_key is not None:
        cleaned = _HTML_CLEANERS[cleaner_key](text)
        return cleaned.strip() or None if cleaned else None
    return text


def _normalize_str_list(value: Any) -> list[str]:
    if value is None:
        return []
    if isinstance(value, (list, tuple)):
        out: list[str] = []
        seen: set[str] = set()
        for item in value:
            if item is None:
                continue
            text = _scalar_to_str(item).replace("\x00", "").strip()
            if text and text not in seen:
                seen.add(text)
                out.append(text)
        return out
    text = _scalar_to_str(value).replace("\x00", "").strip()
    return [text] if text else []


def _extract_identifiers(row: Mapping[str, Any], source: SourcePackSpec, available: set[str]) -> list[str]:
    out: list[str] = []
    seen: set[str] = set()
    for col in source.identifiers_columns:
        if col not in available:
            continue
        for item in _normalize_str_list(row.get(col)):
            if item not in seen:
                seen.add(item)
                out.append(item)
    return out


def _extract_facets(
    row: Mapping[str, Any],
    source: SourcePackSpec,
    available: set[str],
    all_facet_fields: Sequence[str],
) -> dict[str, list[str]]:
    result: dict[str, list[str]] = {}
    for facet_name in all_facet_fields:
        col_name = _facet_col_name(facet_name)
        cols = source.facet_column_map.get(facet_name)
        if not cols:
            result[col_name] = []
            continue
        values: list[str] = []
        seen: set[str] = set()
        for col in cols:
            if col not in available:
                continue
            for item in _normalize_str_list(row.get(col)):
                if item not in seen:
                    seen.add(item)
                    values.append(item)
        result[col_name] = values
    return result


def _expand_input_files(entry: Path | Sequence[Path]) -> list[Path]:
    raw_items = [entry] if isinstance(entry, (str, Path)) else list(entry)
    files: list[Path] = []
    for item in raw_items:
        p = Path(item)
        if not p.exists():
            raise FileNotFoundError(f"Search pack input path does not exist: {p}")
        if p.is_file():
            files.append(p)
        else:
            found = sorted(c for c in p.rglob("*.parquet") if c.is_file() and not c.name.startswith("."))
            if not found:
                raise ValueError(f"No Parquet files found under {p}")
            files.extend(found)
    return files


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
    t_sql = ", ".join(_sql_lit(str(p)) for p in opinion_texts_paths)
    c_sql = ", ".join(_sql_lit(str(p)) for p in opinion_clusters_paths) if opinion_clusters_paths else ""
    o_sql = ", ".join(_sql_lit(str(p)) for p in opinions_paths) if opinions_paths else ""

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

    with duckdb.connect() as con:
        con.execute("SET threads = 1")
        con.execute(f"SET memory_limit = {_sql_lit(memory_limit)}")
        con.execute("SET preserve_insertion_order = false")
        con.execute(f"SET temp_directory = {_sql_lit(str(tmp_dir))}")
        con.execute(
            f"COPY (SELECT {', '.join(select_parts)} {from_sql}) TO {_sql_lit(str(dest_path))} "
            "(FORMAT PARQUET, COMPRESSION ZSTD)"
        )
    return dest_path


def _check_source_key_duplicates_duckdb(
    docs_paths: Sequence[Path],
    *,
    source_id: str,
    allow_duplicates: bool,
    memory_limit: str,
    tmp_dir: Path,
) -> int:
    """Disk-spilled uniqueness check across ALL emitted shards of one source (bounded RAM)."""
    if not docs_paths:
        return 0
    paths_sql = ", ".join(_sql_lit(str(p)) for p in docs_paths)
    with duckdb.connect() as con:
        con.execute("SET threads = 1")
        con.execute(f"SET memory_limit = {_sql_lit(memory_limit)}")
        con.execute("SET preserve_insertion_order = false")
        con.execute(f"SET temp_directory = {_sql_lit(str(tmp_dir))}")
        row = con.execute(
            f"""
            SELECT COALESCE(SUM(cnt - 1), 0), MIN(exact_key)
            FROM (
                SELECT exact_key, count(*) AS cnt
                FROM read_parquet([{paths_sql}], hive_partitioning=false)
                GROUP BY exact_key
                HAVING count(*) > 1
            )
            """
        ).fetchone()
    dup_count = int(row[0]) if row and row[0] is not None else 0
    sample_key = row[1] if row else None
    if dup_count > 0 and not allow_duplicates:
        raise ValueError(
            f"Duplicate FSEK0002 key detected in source {source_id!r}: {dup_count} extra row(s), sample={sample_key!r}"
        )
    return dup_count


def _build_one_shard(
    *,
    source: SourcePackSpec,
    parquet_path: Path,
    shard_id: str,
    shard_dir: Path,
    pack_schema: pa.Schema,
    all_facet_fields: Sequence[str],
    tokenizer: str,
    batch_size: int,
    row_group_size: int,
    doc_ordinal_start: int,
    max_docs_remaining: int | None,
) -> tuple[ShardBuildResult, ShardBm25Stats]:
    shard_dir.mkdir(parents=True, exist_ok=True)
    docs_path = shard_dir / "docs.parquet"
    stats_path = shard_dir / "stats.fsbm0003.json"
    stats = ShardBm25Stats(shard_id=shard_id)

    pf = pq.ParquetFile(parquet_path)
    available = set(pf.schema_arrow.names)
    missing_keys = [c for c in source.key_fields if c not in available]
    if missing_keys:
        raise ValueError(f"{parquet_path}: source {source.source_id!r} missing key columns {missing_keys}")

    needed_cols = list(
        dict.fromkeys(
            col
            for col in (
                *source.key_fields,
                *((source.title_column,) if source.title_column else ()),
                *source.text_source_columns,
                *source.identifiers_columns,
                *(c for cols in source.facet_column_map.values() for c in cols),
                *((source.source_url_field,) if source.source_url_field else ()),
                *((source.date_column,) if source.date_column else ()),
            )
            if col in available
        )
    )

    batch_rows: list[dict[str, Any]] = []
    docs_written = 0
    escaped_keys = 0
    emitted_source_id = source.default_source_id

    with BufferedParquetWriter(docs_path, pack_schema, compression="zstd", compression_level=3) as writer:
        for batch in pf.iter_batches(batch_size=batch_size, columns=needed_cols):
            for row in batch.to_pylist():
                if max_docs_remaining is not None and docs_written >= max_docs_remaining:
                    break
                exact_key, eff_enc = encode_exact_key_with_mode(
                    row,
                    source.key_fields,
                    source.key_encoding,
                    nullable_key_fields=source.nullable_key_fields,
                    allow_at_in_free_text_keys=source.allow_at_in_free_text_keys,
                )
                if eff_enc == "at+pct":
                    escaped_keys += 1
                ordinal = doc_ordinal_start + docs_written
                doc_id = (
                    f"{emitted_source_id}@{exact_key}#{ordinal}"
                    if source.allow_duplicate_keys
                    else f"{emitted_source_id}@{exact_key}"
                )
                title_val = (
                    _clean_text_col(source.title_column, row.get(source.title_column), source.html_clean_columns)
                    if source.title_column and source.title_column in available
                    else None
                )
                text_parts: list[str] = []
                for col in source.text_source_columns:
                    if col not in available:
                        continue
                    cleaned = _clean_text_col(col, row.get(col), source.html_clean_columns)
                    if cleaned:
                        text_parts.append(cleaned)
                doc_text = "\n".join(text_parts)
                tokens = tokenize_text(doc_text, tokenizer=tokenizer)
                dl = stats.add_document(tokens)

                facets = _extract_facets(row, source, available, all_facet_fields)
                date_val = (
                    _scalar_to_str(row[source.date_column])
                    if source.date_column
                    and source.date_column in available
                    and row.get(source.date_column) is not None
                    else None
                )
                url_val = (
                    _scalar_to_str(row[source.source_url_field]).strip() or None
                    if source.source_url_field
                    and source.source_url_field in available
                    and row.get(source.source_url_field) is not None
                    else None
                )
                batch_rows.append(
                    {
                        "doc_id": doc_id,
                        "source_id": emitted_source_id,
                        "member_key": exact_key,
                        "table_name": source.table_name,
                        "exact_key": exact_key,
                        "key_encoding": eff_enc,
                        "title": title_val,
                        "text": doc_text,
                        "identifiers": _extract_identifiers(row, source, available),
                        "date_value": date_val,
                        "source_url": url_val,
                        "doc_len": dl,
                        "term_count_unique": len(set(tokens)),
                        "text_sha256": hashlib.sha256(doc_text.encode("utf-8")).hexdigest(),
                        **facets,
                    }
                )
                docs_written += 1
                if len(batch_rows) >= row_group_size:
                    writer.write_table(pa.Table.from_pylist(batch_rows, schema=pack_schema))
                    batch_rows.clear()
            if max_docs_remaining is not None and docs_written >= max_docs_remaining:
                break
        if batch_rows:
            writer.write_table(pa.Table.from_pylist(batch_rows, schema=pack_schema))
            batch_rows.clear()
        elif docs_written == 0:
            writer.write_table(pack_schema.empty_table())

    _write_json_atomic(stats_path, stats.to_dict())
    return (
        ShardBuildResult(
            shard_id=shard_id,
            source_id=source.source_id,
            docs_path=docs_path,
            docs_sha256=_sha256_file(docs_path),
            stats_path=stats_path,
            stats_sha256=_sha256_file(stats_path),
            doc_count=stats.doc_count,
            total_doc_len=stats.total_doc_len,
            escaped_key_count=escaped_keys,
        ),
        stats,
    )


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
    manifest: dict[str, Any] = {
        "input": {"parquet": str((output_dir / "shards" / "*" / "*" / "docs.parquet").resolve())},
        "label": spec.label,
        "default_source_id": spec.sources[0].default_source_id,
        "fields": fields,
    }
    if release_id is not None:
        manifest["release_id"] = release_id
    return manifest


def build_collection_pack(
    spec: CoreCollectionSpec,
    input_sources: Mapping[str, Path | Sequence[Path]],
    output_dir: Path,
    *,
    companion_tables: Mapping[str, Path | Sequence[Path]] | None = None,
    release_id: str | None = None,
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
    """Stream Parquet shards for one core collection into ``FSBM0003`` pack artifacts + manifests."""
    if bm25_format in FORBIDDEN_BM25_FORMATS or bm25_format != BM25_FORMAT_MAGIC:
        validate_bm25_manifest({"format": bm25_format, "scope": "global_additive"})
    if k1 < 0 or not 0.0 <= b <= 1.0:
        raise ValueError(f"Invalid BM25 hyperparameters k1={k1!r}, b={b!r}")
    if batch_size <= 0 or row_group_size <= 0:
        raise ValueError("batch_size and row_group_size must be positive integers")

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
    all_facet_fields = tuple(f for f in spec.facet_fields if f != "source_id")
    pack_schema = _collection_pack_schema(all_facet_fields)

    shard_results: list[ShardBuildResult] = []
    duplicate_keys_by_source: dict[str, int] = {}
    accumulator = GlobalBm25Accumulator(spec.name)
    remaining = max_docs
    has_any_date = any(s.date_column is not None for s in spec.sources if s.source_id in input_sources)

    with TemporaryDirectory(prefix=".pack-tmp-", dir=output_dir) as tmp_str:
        tmp_dir = Path(tmp_str)
        for source in spec.sources:
            if source.source_id not in input_sources:
                continue
            files = _expand_input_files(input_sources[source.source_id])
            if (
                source.source_id == "court_opinions"
                and companion_tables is not None
                and "court_opinion_texts" in companion_tables
            ):
                joined_path = tmp_dir / "court_opinions_joined.parquet"
                text_files = _expand_input_files(companion_tables["court_opinion_texts"])
                cluster_files = (
                    _expand_input_files(companion_tables["court_opinion_clusters"])
                    if "court_opinion_clusters" in companion_tables
                    else []
                )
                files = [
                    _materialize_court_opinions_join(
                        opinion_texts_paths=text_files,
                        opinion_clusters_paths=cluster_files,
                        opinions_paths=files,
                        dest_path=joined_path,
                        memory_limit=memory_limit,
                        tmp_dir=tmp_dir,
                    )
                ]

            source_docs_paths: list[Path] = []
            source_ordinal = 0
            for idx, parquet_path in enumerate(files):
                if remaining is not None and remaining <= 0:
                    break
                shard_id = f"{source.source_id}.part-{idx:04d}"
                shard_dir = output_dir / "shards" / source.source_id / f"part-{idx:04d}"
                res, st = _build_one_shard(
                    source=source,
                    parquet_path=parquet_path,
                    shard_id=shard_id,
                    shard_dir=shard_dir,
                    pack_schema=pack_schema,
                    all_facet_fields=all_facet_fields,
                    tokenizer=tokenizer,
                    batch_size=batch_size,
                    row_group_size=row_group_size,
                    doc_ordinal_start=source_ordinal,
                    max_docs_remaining=remaining,
                )
                # Fold shard vocabulary into the single running global accumulator immediately,
                # then drop the shard's term_df reference to keep peak RAM strictly bounded.
                accumulator.add_shard_stats(st)
                st.term_df.clear()
                del st
                shard_results.append(res)
                source_docs_paths.append(res.docs_path)
                source_ordinal += res.doc_count
                if remaining is not None:
                    remaining -= res.doc_count

            if check_duplicates or source.allow_duplicate_keys:
                dup_count = _check_source_key_duplicates_duckdb(
                    source_docs_paths,
                    source_id=source.source_id,
                    allow_duplicates=source.allow_duplicate_keys,
                    memory_limit=memory_limit,
                    tmp_dir=tmp_dir,
                )
                duplicate_keys_by_source[source.source_id] = dup_count

    global_stats = accumulator.finalize()
    global_stats_path = output_dir / "global_bm25_stats.fsbm0003.json"
    _write_json_atomic(global_stats_path, global_stats.to_dict())
    global_stats_sha = _sha256_file(global_stats_path)

    filter_cols = [_facet_col_name(f) for f in all_facet_fields]
    dataset_manifest = _build_migrate_dataset_manifest(
        spec,
        output_dir,
        release_id=release_id,
        has_any_date=has_any_date,
        filter_cols=filter_cols,
    )
    dataset_manifest_path = output_dir / "dataset.json"
    _write_json_atomic(dataset_manifest_path, dataset_manifest)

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
        "statsSha256": global_stats_sha,
    }
    validate_bm25_manifest(plan["bm25"], require_global_scope=True)
    plan["datasetManifestFile"] = dataset_manifest_path.name
    plan["duplicateKeysBySource"] = duplicate_keys_by_source
    plan["exactKey"] = {
        "format": EXACT_KEY_FORMAT_MAGIC,
        "sources": {src.source_id: src.exact_key_spec() for src in spec.sources},
    }
    plan["facets"] = {
        "format": FACET_BITMAP_FORMAT_MAGIC,
        "fields": list(spec.facet_fields),
        "columns": filter_cols,
    }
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

    manifest_path = output_dir / "manifest.json"
    _write_json_atomic(manifest_path, plan)
    return CollectionBuildResult(
        collection=spec.name,
        output_dir=output_dir,
        manifest_path=manifest_path,
        dataset_manifest_path=dataset_manifest_path,
        global_stats_path=global_stats_path,
        global_stats=global_stats,
        shards=tuple(shard_results),
        duplicate_keys_by_source=duplicate_keys_by_source,
    )


def build_core_pack_plan(*, release_id: str | None = None) -> dict[str, Any]:
    """Emit the full engine-agnostic plan manifest for all five core regulatory/court collections."""
    specs = build_core_collection_specs()
    return {
        "schema_version": PACK_MANIFEST_SCHEMA,
        "release_id": release_id,
        "bm25DefaultFormat": BM25_FORMAT_MAGIC,
        "defaultTokenizer": DEFAULT_TOKENIZER,
        "forbiddenBm25Formats": sorted(FORBIDDEN_BM25_FORMATS),
        "calibrationRule": LEAN4_T4_RULE,
        "exactKeyFormat": EXACT_KEY_FORMAT_MAGIC,
        "facetFormat": FACET_BITMAP_FORMAT_MAGIC,
        "collections": {name: specs[name].to_plan_dict(release_id=release_id) for name in CORE_COLLECTION_NAMES},
    }
