"""Streaming off-VM ``fast-search`` collection pack builder for the 5 core collections.

Reads source Parquet files strictly via ``pyarrow.parquet.ParquetFile.iter_batches`` so multi-GB
inputs never materialize whole in RAM, writes pack-ready per-shard Parquet documents and
``FSBM0003`` additive shard statistics, merges global corpus statistics across shards (preventing
local-``avgdl`` / local-IDF rank reversal), and emits engine-agnostic DDK search manifests.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from spicy_regs.parquet_layout import BufferedParquetWriter
from spicy_regs.search_pack.bm25_stats import (
    BM25_FORMAT_MAGIC,
    FORBIDDEN_BM25_FORMATS,
    LEAN4_T4_RULE,
    GlobalBm25Stats,
    ShardBm25Stats,
    merge_shard_stats,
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

PACK_DOC_SCHEMA = pa.schema(
    [
        pa.field("doc_id", pa.string(), nullable=False),
        pa.field("source_id", pa.string(), nullable=False),
        pa.field("table_name", pa.string(), nullable=False),
        pa.field("exact_key", pa.string(), nullable=False),
        pa.field("key_encoding", pa.string(), nullable=False),
        pa.field("doc_len", pa.int64(), nullable=False),
        pa.field("term_count_unique", pa.int32(), nullable=False),
        pa.field("facets_json", pa.string(), nullable=False),
        pa.field("date_value", pa.string(), nullable=True),
        pa.field("source_url", pa.string(), nullable=True),
        pa.field("text_sha256", pa.string(), nullable=False),
    ]
)

DEFAULT_BATCH_SIZE = 4_096
DEFAULT_ROW_GROUP_SIZE = 16_384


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


@dataclass(frozen=True, slots=True)
class CollectionBuildResult:
    """Receipt returned by :func:`build_collection_pack`."""

    collection: str
    output_dir: Path
    manifest_path: Path
    global_stats_path: Path
    global_stats: GlobalBm25Stats
    shards: tuple[ShardBuildResult, ...]


def _sha256_file(path: Path) -> str:
    with path.open("rb") as fh:
        return hashlib.file_digest(fh, "sha256").hexdigest()


def _write_json_atomic(path: Path, payload: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.tmp")
    tmp.write_text(json.dumps(payload, indent=2, ensure_ascii=False, sort_keys=False) + "\n", encoding="utf-8")
    tmp.replace(path)


def _scalar_to_str(value: Any) -> str:
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


def encode_exact_key(
    row: Mapping[str, Any],
    key_fields: Sequence[str],
    key_encoding: str | None,
) -> str:
    """Encode a row's ``FSEK0002`` exact lookup key matching ``ddk_bridge`` delimiter rules."""
    if not key_fields:
        raise ValueError("Exact key requires at least one key field")
    encoding = key_encoding or ("raw" if len(key_fields) == 1 else "at")
    if len(key_fields) > 1 and encoding not in {"at", "colon"}:
        raise ValueError(f"Composite FSEK0002 key requires 'at' or 'colon' encoding, got {encoding!r}")
    if encoding not in {"raw", "at", "colon", "hex"}:
        raise ValueError(f"Unsupported FSEK0002 key_encoding: {encoding!r}")

    parts: list[str] = []
    for col in key_fields:
        raw = row.get(col)
        if raw is None:
            raise ValueError(f"FSEK0002 key column {col!r} is NULL")
        text = _scalar_to_str(raw)
        if not text or "\x00" in text:
            raise ValueError(f"FSEK0002 key column {col!r} is empty or contains NUL")
        if encoding == "at" and len(key_fields) > 1 and "@" in text:
            raise ValueError(f"FSEK0002 key column {col!r} contains delimiter '@' under keyEncoding='at': {text!r}")
        if encoding == "colon" and len(key_fields) > 1 and ":" in text:
            raise ValueError(f"FSEK0002 key column {col!r} contains delimiter ':' under keyEncoding='colon': {text!r}")
        parts.append(text)

    if encoding == "raw":
        return parts[0]
    if encoding == "hex":
        return parts[0].encode("utf-8").hex()
    sep = "@" if encoding == "at" else ":"
    return sep.join(parts)


def _normalize_facet_value(value: Any) -> list[str]:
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


def _extract_facets(row: Mapping[str, Any], source: SourcePackSpec, available: set[str]) -> dict[str, list[str]]:
    facets: dict[str, list[str]] = {}
    if source.search_collection != source.source_id:
        facets["source_id"] = [source.source_id]
    for facet_name in source.facet_fields:
        cols = source.derived_field_sources.get(facet_name)
        if not cols:
            continue
        values: list[str] = []
        seen: set[str] = set()
        for col in cols:
            if col not in available:
                continue
            for item in _normalize_facet_value(row.get(col)):
                if item not in seen:
                    seen.add(item)
                    values.append(item)
        if values:
            facets[facet_name] = values
    return facets


def _extract_deduped_text(row: Mapping[str, Any], source: SourcePackSpec, available: set[str]) -> str:
    parts: list[str] = []
    for col in source.text_source_columns:
        if col not in available:
            continue
        raw = row.get(col)
        if raw is None:
            continue
        text = _scalar_to_str(raw).replace("\x00", "").strip()
        if text:
            parts.append(text)
    return "\n".join(parts)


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


def _build_one_shard(
    *,
    source: SourcePackSpec,
    parquet_path: Path,
    shard_id: str,
    shard_dir: Path,
    batch_size: int,
    row_group_size: int,
    check_duplicates: bool,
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
                *source.text_source_columns,
                *(c for cols in source.derived_field_sources.values() for c in cols),
                *((source.source_url_field,) if source.source_url_field else ()),
                *((source.date_field,) if source.date_field else ()),
            )
            if col in available
        )
    )

    seen_keys: set[str] | None = set() if check_duplicates else None
    batch_rows: list[dict[str, Any]] = []
    docs_written = 0
    key_enc = source.key_encoding or ("raw" if len(source.key_fields) == 1 else "at")

    with BufferedParquetWriter(docs_path, PACK_DOC_SCHEMA, compression="zstd", compression_level=3) as writer:
        for batch in pf.iter_batches(batch_size=batch_size, columns=needed_cols):
            for row in batch.to_pylist():
                if max_docs_remaining is not None and docs_written >= max_docs_remaining:
                    break
                exact_key = encode_exact_key(row, source.key_fields, source.key_encoding)
                if seen_keys is not None:
                    if exact_key in seen_keys:
                        raise ValueError(
                            f"{parquet_path}: duplicate FSEK0002 key {exact_key!r} in source {source.source_id!r}"
                        )
                    seen_keys.add(exact_key)
                doc_text = _extract_deduped_text(row, source, available)
                tokens = tokenize_text(doc_text)
                dl = stats.add_document(tokens)
                facets = _extract_facets(row, source, available)
                date_val = (
                    _scalar_to_str(row[source.date_field])
                    if source.date_field and source.date_field in available and row.get(source.date_field) is not None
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
                        "doc_id": f"{source.source_id}@{exact_key}",
                        "source_id": source.source_id,
                        "table_name": source.table_name,
                        "exact_key": exact_key,
                        "key_encoding": key_enc,
                        "doc_len": dl,
                        "term_count_unique": len(set(tokens)),
                        "facets_json": json.dumps(facets, sort_keys=True, separators=(",", ":"), ensure_ascii=False),
                        "date_value": date_val,
                        "source_url": url_val,
                        "text_sha256": hashlib.sha256(doc_text.encode("utf-8")).hexdigest(),
                    }
                )
                docs_written += 1
                if len(batch_rows) >= row_group_size:
                    writer.write_table(pa.Table.from_pylist(batch_rows, schema=PACK_DOC_SCHEMA))
                    batch_rows.clear()
            if max_docs_remaining is not None and docs_written >= max_docs_remaining:
                break
        if batch_rows:
            writer.write_table(pa.Table.from_pylist(batch_rows, schema=PACK_DOC_SCHEMA))
            batch_rows.clear()
        elif docs_written == 0:
            writer.write_table(PACK_DOC_SCHEMA.empty_table())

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
        ),
        stats,
    )


def build_collection_pack(
    spec: CoreCollectionSpec,
    input_sources: Mapping[str, Path | Sequence[Path]],
    output_dir: Path,
    *,
    release_id: str | None = None,
    bm25_format: str = BM25_FORMAT_MAGIC,
    k1: float = 1.2,
    b: float = 0.75,
    batch_size: int = DEFAULT_BATCH_SIZE,
    row_group_size: int = DEFAULT_ROW_GROUP_SIZE,
    check_duplicates: bool = True,
    max_docs: int | None = None,
) -> CollectionBuildResult:
    """Stream Parquet shards for one core collection into ``FSBM0003`` pack artifacts + manifest."""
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
    shard_results: list[ShardBuildResult] = []
    shard_stats: list[ShardBm25Stats] = []
    remaining = max_docs

    for source in spec.sources:
        if source.source_id not in input_sources:
            continue
        files = _expand_input_files(input_sources[source.source_id])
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
                batch_size=batch_size,
                row_group_size=row_group_size,
                check_duplicates=check_duplicates,
                max_docs_remaining=remaining,
            )
            shard_results.append(res)
            shard_stats.append(st)
            if remaining is not None:
                remaining -= res.doc_count

    global_stats = merge_shard_stats(spec.name, shard_stats)
    global_stats_path = output_dir / "global_bm25_stats.fsbm0003.json"
    _write_json_atomic(global_stats_path, global_stats.to_dict())
    global_stats_sha = _sha256_file(global_stats_path)

    plan = spec.to_plan_dict(release_id=release_id)
    plan["generatedAt"] = datetime.now(UTC).replace(microsecond=0).isoformat().replace("+00:00", "Z")
    plan["bm25"] = {
        "format": BM25_FORMAT_MAGIC,
        "scope": "global_additive",
        "forbiddenFormats": sorted(FORBIDDEN_BM25_FORMATS),
        "calibrationRule": LEAN4_T4_RULE,
        "k1": k1,
        "b": b,
        "docCount": global_stats.doc_count,
        "totalDocLen": global_stats.total_doc_len,
        "avgdl": global_stats.avgdl,
        "uniqueTerms": len(global_stats.term_df),
        "statsFile": global_stats_path.name,
        "statsSha256": global_stats_sha,
    }
    validate_bm25_manifest(plan["bm25"], require_global_scope=True)
    plan["exactKey"] = {
        "format": EXACT_KEY_FORMAT_MAGIC,
        "sources": {src.source_id: src.exact_key_spec() for src in spec.sources},
    }
    plan["facets"] = {
        "format": FACET_BITMAP_FORMAT_MAGIC,
        "fields": list(spec.facet_fields),
    }
    plan["shards"] = [
        {
            "shardId": s.shard_id,
            "sourceId": s.source_id,
            "docsPath": str(s.docs_path.relative_to(output_dir)),
            "docsSha256": s.docs_sha256,
            "statsPath": str(s.stats_path.relative_to(output_dir)),
            "statsSha256": s.stats_sha256,
            "docCount": s.doc_count,
            "totalDocLen": s.total_doc_len,
        }
        for s in shard_results
    ]

    manifest_path = output_dir / "manifest.json"
    _write_json_atomic(manifest_path, plan)
    return CollectionBuildResult(
        collection=spec.name,
        output_dir=output_dir,
        manifest_path=manifest_path,
        global_stats_path=global_stats_path,
        global_stats=global_stats,
        shards=tuple(shard_results),
    )


def build_core_pack_plan(*, release_id: str | None = None) -> dict[str, Any]:
    """Emit the full engine-agnostic plan manifest for all five core regulatory/court collections."""
    specs = build_core_collection_specs()
    return {
        "schema_version": PACK_MANIFEST_SCHEMA,
        "release_id": release_id,
        "bm25DefaultFormat": BM25_FORMAT_MAGIC,
        "forbiddenBm25Formats": sorted(FORBIDDEN_BM25_FORMATS),
        "calibrationRule": LEAN4_T4_RULE,
        "exactKeyFormat": EXACT_KEY_FORMAT_MAGIC,
        "facetFormat": FACET_BITMAP_FORMAT_MAGIC,
        "collections": {name: specs[name].to_plan_dict(release_id=release_id) for name in CORE_COLLECTION_NAMES},
    }
