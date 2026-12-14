"""Sorted key-locator Parquet indexes for fast browser exact-record lookups (ss-ejyi).

Each key index is a compact, immutable sidecar Parquet file containing only a table's
declared identity columns plus ``__row_pos`` (0-based global physical row position across
ordered members), sorted ascending in UTF-8 byte order with nulls last and 1,024-row pages.
Target data tables, browse orders, row-aligned checkpoints, positional release checks,
and dashboard SHA-256 pins remain untouched.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import tempfile
import urllib.request
import warnings
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from functools import lru_cache
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from spicy_regs import parquet_layout

KEY_INDEX_FORMAT = "spicy-regs-key-indexes"
KEY_INDEX_VERSION = 1
KEY_INDEX_FOOTER_KEY = parquet_layout.KEY_INDEX_META_KEY
ROW_POS_COLUMN = "__row_pos"
DEFAULT_ROW_GROUP_ROWS = 16_384
DEFAULT_MAX_ROWS_PER_PAGE = 1_024
OUT_OF_CORE_THRESHOLD_ROWS = 2_000_000
_SHA256_RE = re.compile(r"^sha256:[a-f0-9]{64}$")
_SAFE_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


@dataclass(frozen=True)
class KeyIndexMember:
    """One ordered physical member of the target table covered by a key index."""

    source: str
    sha256: str
    rows: int
    byte_size: int

    def __post_init__(self) -> None:
        if not self.source:
            raise ValueError("member source must be non-empty")
        if not _SHA256_RE.fullmatch(self.sha256):
            raise ValueError(f"invalid member sha256: {self.sha256!r}")
        if not isinstance(self.rows, int) or self.rows < 0:
            raise ValueError(f"invalid member row count: {self.rows!r}")
        if not isinstance(self.byte_size, int) or self.byte_size <= 0:
            raise ValueError(f"invalid member byte size: {self.byte_size!r}")

    def binding_dict(self) -> dict[str, Any]:
        return {"sha256": self.sha256, "rows": self.rows, "byteSize": self.byte_size}


@dataclass(frozen=True)
class KeyIndexReceipt:
    """Verification receipt returned after writing and checking a key-locator Parquet index."""

    table: str
    identity: tuple[str, ...]
    output_path: Path
    sha256: str
    byte_size: int
    rows: int
    row_groups: int
    null_keys: int
    duplicate_keys: int
    disjoint_leading: bool
    members: tuple[KeyIndexMember, ...]

    def manifest_entry(self, object_key: str) -> dict[str, Any]:
        return {
            "key": object_key,
            "sha256": self.sha256,
            "byteSize": self.byte_size,
            "rows": self.rows,
            "identity": list(self.identity),
            "members": [m.binding_dict() for m in self.members],
        }


def _file_sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            h.update(chunk)
    return "sha256:" + h.hexdigest()


def _is_remote(source: str) -> bool:
    return source.startswith(("https://", "http://"))


def _quote_ident(name: str) -> str:
    if not _SAFE_IDENT_RE.fullmatch(name):
        raise ValueError(f"Unsupported SQL identifier in key index: {name!r}")
    return '"' + name.replace('"', '""') + '"'


def _quote_lit(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


@lru_cache(maxsize=1)
def _load_table_metadata() -> dict[str, Any]:
    from spicy_regs.data_dictionary import DEFAULT_MCP_METADATA_PATH

    return json.loads(DEFAULT_MCP_METADATA_PATH.read_text(encoding="utf-8"))


def identity_columns(table: str, available_columns: Iterable[str]) -> tuple[str, ...]:
    """Resolve declared record identity columns matching ``explorer_metadata.py``."""
    from spicy_regs.subject_catalog import descriptors

    available = set(available_columns)
    meta = _load_table_metadata().get(table, {})
    policy = descriptors().get(table, {})
    declared = meta.get("identity_columns") or (
        policy.get("identity_fields") if policy.get("receipt_only") is False else []
    )
    rendition = meta.get("explorer_identity_columns") or []
    if rendition and set(rendition) <= available:
        declared = rendition
    if not declared or len(set(declared)) != len(declared) or not set(declared) <= available:
        return ()
    return tuple(declared)


def _count_nulls_and_dups_in_batch(
    batch: pa.RecordBatch | pa.Table,
    identity: Sequence[str],
    prev_tuple: tuple[Any, ...] | None,
) -> tuple[int, int, tuple[Any, ...] | None]:
    """Count rows with any null identity component and adjacent duplicate non-null tuples."""
    n = batch.num_rows
    if n == 0:
        return 0, 0, prev_tuple

    cols = [batch.column(c).to_pylist() for c in identity]
    null_keys = 0
    dup_keys = 0
    last = prev_tuple
    width = len(identity)
    if width == 1:
        col0 = cols[0]
        for v in col0:
            if v is None:
                null_keys += 1
                last = None
                continue
            cur = (v,)
            if cur == last:
                dup_keys += 1
            last = cur
    else:
        for i in range(n):
            tup = tuple(cols[j][i] for j in range(width))
            if any(v is None for v in tup):
                null_keys += 1
                last = None
                continue
            if tup == last:
                dup_keys += 1
            last = tup
    return null_keys, dup_keys, last


def _dictionary_setting(identity: Sequence[str]) -> bool | list[str]:
    # Unique trailing key columns and __row_pos waste bytes and extra HTTP range requests
    # on dictionary pages; leading repeated columns of composite keys benefit from dictionaries.
    return list(identity[:-1]) if len(identity) > 1 else False


def _validate_members_and_schema(
    members: Sequence[KeyIndexMember],
    identity: Sequence[str],
    *,
    user_agent: str,
) -> pa.Schema:
    if not members:
        raise ValueError("key index requires at least one member")
    if not identity or len(set(identity)) != len(identity):
        raise ValueError(f"invalid identity columns: {identity!r}")
    if ROW_POS_COLUMN in identity:
        raise ValueError(f"identity cannot contain reserved column {ROW_POS_COLUMN!r}")

    schema_fields: list[pa.Field] | None = None
    for member in members:
        if _is_remote(member.source):
            continue
        p = Path(member.source)
        actual_size = p.stat().st_size
        if actual_size != member.byte_size:
            raise ValueError(f"{p}: byte_size {actual_size} != expected {member.byte_size}")
        pf = pq.ParquetFile(p)
        if pf.metadata.num_rows != member.rows:
            raise ValueError(f"{p}: rows {pf.metadata.num_rows} != expected {member.rows}")
        missing = [c for c in identity if c not in pf.schema_arrow.names]
        if missing:
            raise ValueError(f"{p}: missing identity columns {missing}")
        fields = [pf.schema_arrow.field(c) for c in identity]
        if schema_fields is None:
            schema_fields = fields
        elif [f.type for f in fields] != [f.type for f in schema_fields]:
            raise ValueError(f"{p}: identity schema types differ across members")

    if schema_fields is not None:
        return pa.schema([*schema_fields, pa.field(ROW_POS_COLUMN, pa.int64(), nullable=False)])

    # Remote-only members: probe schema via DuckDB metadata (reads footers only).
    con = _open_duckdb(memory_limit="512MB", temp_dir=None, user_agent=user_agent)
    try:
        cols_sql = ", ".join(_quote_ident(c) for c in identity)
        rel = con.sql(f"SELECT {cols_sql} FROM read_parquet({_quote_lit(members[0].source)}) LIMIT 0")
        arrow_schema = rel.to_arrow_table().schema
        return pa.schema([*[arrow_schema.field(c) for c in identity], pa.field(ROW_POS_COLUMN, pa.int64(), nullable=False)])
    finally:
        con.close()


def _open_duckdb(*, memory_limit: str, temp_dir: Path | None, user_agent: str) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(":memory:")
    con.execute(f"SET memory_limit = {_quote_lit(memory_limit)}")
    con.execute("SET preserve_insertion_order = false")
    if temp_dir is not None:
        con.execute(f"SET temp_directory = {_quote_lit(str(temp_dir))}")
    if user_agent:
        try:
            con.execute(f"SET custom_user_agent = {_quote_lit(user_agent)}")
        except duckdb.Error:
            pass
    return con


def _build_in_memory_arrow(
    members: Sequence[KeyIndexMember],
    identity: Sequence[str],
    index_schema: pa.Schema,
) -> tuple[pa.Table, int, int]:
    parts: list[pa.Table] = []
    offset = 0
    for member in members:
        if member.rows == 0:
            continue
        sub = pq.ParquetFile(member.source).read(columns=list(identity))
        pos = pa.array(range(offset, offset + sub.num_rows), type=pa.int64())
        parts.append(sub.append_column(pa.field(ROW_POS_COLUMN, pa.int64(), nullable=False), pos))
        offset += sub.num_rows
    if not parts:
        return index_schema.empty_table(), 0, 0
    combined = pa.concat_tables(parts)
    sort_keys = [(c, "ascending") for c in identity] + [(ROW_POS_COLUMN, "ascending")]
    order = pc.sort_indices(combined, sort_keys=sort_keys, null_placement="at_end")
    ordered = combined.take(order)
    null_keys, dup_keys, _ = _count_nulls_and_dups_in_batch(ordered, identity, None)
    return ordered, null_keys, dup_keys


def _write_out_of_core_duckdb(
    members: Sequence[KeyIndexMember],
    identity: Sequence[str],
    index_schema: pa.Schema,
    staged_path: Path,
    *,
    table: str,
    total_rows: int,
    row_group_rows: int,
    max_rows_per_page: int,
    memory_limit: str,
    temp_dir: Path | None,
    user_agent: str,
) -> tuple[int, int]:
    """Stream sorted identity + global __row_pos from DuckDB into BufferedParquetWriter.

    Uses DuckDB's ``file_row_number=true`` so each member's 0-based physical row index
    is exact even when DuckDB reads row groups in parallel.
    """
    select_parts: list[str] = []
    offset = 0
    cols_sql = ", ".join(_quote_ident(c) for c in identity)
    for member in members:
        if member.rows > 0:
            select_parts.append(
                f"SELECT {cols_sql}, CAST({offset} + file_row_number AS BIGINT) AS {_quote_ident(ROW_POS_COLUMN)} "
                f"FROM read_parquet({_quote_lit(member.source)}, file_row_number=true)"
            )
            offset += member.rows

    sorting = pq.SortingColumn.from_ordering(
        index_schema, [(c, "ascending") for c in identity], null_placement="at_end"
    )
    use_dict = _dictionary_setting(identity)

    if not select_parts:
        footer_payload = _footer_metadata(table, identity, 0, 0, 0, members)
        with parquet_layout.ParquetWriter(
            staged_path,
            index_schema,
            compression="zstd",
            compression_level=3,
            max_rows_per_page=max_rows_per_page,
            write_statistics=list(identity),
            sorting_columns=sorting,
            use_dictionary=use_dict,
        ) as writer:
            writer.add_key_value_metadata({KEY_INDEX_FOOTER_KEY: footer_payload})
            writer.write_table(index_schema.empty_table())
        return 0, 0

    order_sql = ", ".join(f"{_quote_ident(c)} ASC NULLS LAST" for c in identity)
    order_sql += f", {_quote_ident(ROW_POS_COLUMN)} ASC"
    query = f"SELECT * FROM ({' UNION ALL '.join(select_parts)}) ORDER BY {order_sql}"

    with tempfile.TemporaryDirectory(prefix="spicy-key-index-") as spill:
        con = _open_duckdb(memory_limit=memory_limit, temp_dir=temp_dir or Path(spill), user_agent=user_agent)
        try:
            reader = con.execute(query).to_arrow_reader(batch_size=row_group_rows)
            null_keys = 0
            dup_keys = 0
            prev_tuple: tuple[Any, ...] | None = None
            written_rows = 0
            # Buffer counts while streaming to a temporary Parquet file, then attach exact
            # footer counts cleanly before the writer closes (add_key_value_metadata works
            # any time before ParquetWriter.close()).
            with parquet_layout.BufferedParquetWriter(
                staged_path,
                index_schema,
                compression="zstd",
                compression_level=3,
                max_rows_per_page=max_rows_per_page,
                write_statistics=list(identity),
                sorting_columns=sorting,
                use_dictionary=use_dict,
            ) as writer:
                for batch in reader:
                    if batch.num_rows == 0:
                        continue
                    cast_batch = pa.Table.from_batches([batch]).cast(index_schema)
                    nk, dk, prev_tuple = _count_nulls_and_dups_in_batch(cast_batch, identity, prev_tuple)
                    null_keys += nk
                    dup_keys += dk
                    written_rows += cast_batch.num_rows
                    writer.write_table(cast_batch, row_group_size=row_group_rows)
                if written_rows != total_rows:
                    raise ValueError(f"{table}: DuckDB key index streamed {written_rows} rows, expected {total_rows}")
                writer.add_key_value_metadata(
                    {KEY_INDEX_FOOTER_KEY: _footer_metadata(table, identity, total_rows, null_keys, dup_keys, members)}
                )
            return null_keys, dup_keys
        finally:
            con.close()


def _footer_metadata(
    table: str,
    identity: Sequence[str],
    rows: int,
    null_keys: int,
    duplicate_keys: int,
    members: Sequence[KeyIndexMember],
) -> bytes:
    payload = {
        "version": KEY_INDEX_VERSION,
        "table": table,
        "identity": list(identity),
        "rows": rows,
        "null_keys": null_keys,
        "duplicate_keys": duplicate_keys,
        "members": [m.binding_dict() for m in members],
    }
    return json.dumps(payload, separators=(",", ":"), allow_nan=False).encode("utf-8")


def _verify_written_index(
    path: Path,
    *,
    table: str,
    identity: Sequence[str],
    expected_rows: int,
) -> tuple[int, bool]:
    """Verify row count, leaf sorting_columns, identity statistics and disjointness."""
    pf = pq.ParquetFile(path)
    md = pf.metadata
    if md.num_rows != expected_rows:
        raise ValueError(f"{path}: written key index has {md.num_rows} rows, expected {expected_rows}")
    if KEY_INDEX_FOOTER_KEY not in (md.metadata or {}):
        raise ValueError(f"{path}: missing {KEY_INDEX_FOOTER_KEY!r} footer metadata")

    expected_sorting = pq.SortingColumn.from_ordering(
        pf.schema_arrow, [(c, "ascending") for c in identity], null_placement="at_end"
    )
    lead_ranges: list[tuple[Any, Any]] = []
    for g in range(md.num_row_groups):
        rg = md.row_group(g)
        if rg.num_rows == 0:
            continue
        actual_sorting = rg.sorting_columns
        if actual_sorting is None or list(actual_sorting[: len(expected_sorting)]) != list(expected_sorting):
            raise ValueError(f"{path}: row group {g} sorting_columns mismatch")
        for idx_pos, col_name in enumerate(identity):
            leaf_idx = expected_sorting[idx_pos].column_index
            col = rg.column(leaf_idx)
            st = col.statistics
            if st is None or (not st.has_min_max and st.null_count != col.num_values):
                warnings.warn(
                    f"{table}: key index row group {g} column {col_name!r} has no min/max bounds "
                    f"(values >4 KiB are dropped by PyArrow)",
                    stacklevel=3,
                )
            elif idx_pos == 0 and st.has_min_max:
                lead_ranges.append((st.min, st.max))

    disjoint = len(lead_ranges) == md.num_row_groups and all(
        lead_ranges[i][1] < lead_ranges[i + 1][0] for i in range(len(lead_ranges) - 1)
    )
    return md.num_row_groups, disjoint


def build_key_index(
    members: Sequence[KeyIndexMember],
    output_path: str | Path,
    *,
    table: str,
    identity: Sequence[str],
    row_group_rows: int = DEFAULT_ROW_GROUP_ROWS,
    max_rows_per_page: int = DEFAULT_MAX_ROWS_PER_PAGE,
    out_of_core_threshold_rows: int = OUT_OF_CORE_THRESHOLD_ROWS,
    duckdb_memory_limit: str = "2GB",
    duckdb_temp_dir: Path | None = None,
    user_agent: str = "spicygov-key-index/1.0",
) -> KeyIndexReceipt:
    """Build and verify a sorted key-locator Parquet index for one published table."""
    identity_tuple = tuple(identity)
    members_tuple = tuple(members)
    target = Path(output_path)
    target.parent.mkdir(parents=True, exist_ok=True)
    index_schema = _validate_members_and_schema(members_tuple, identity_tuple, user_agent=user_agent)
    total_rows = sum(m.rows for m in members_tuple)
    use_duckdb = total_rows > out_of_core_threshold_rows or any(_is_remote(m.source) for m in members_tuple)

    with parquet_layout._destination(target) as staged:
        if use_duckdb:
            null_keys, dup_keys = _write_out_of_core_duckdb(
                members_tuple,
                identity_tuple,
                index_schema,
                staged,
                table=table,
                total_rows=total_rows,
                row_group_rows=row_group_rows,
                max_rows_per_page=max_rows_per_page,
                memory_limit=duckdb_memory_limit,
                temp_dir=duckdb_temp_dir,
                user_agent=user_agent,
            )
        else:
            ordered, null_keys, dup_keys = _build_in_memory_arrow(members_tuple, identity_tuple, index_schema)
            sorting = pq.SortingColumn.from_ordering(
                index_schema, [(c, "ascending") for c in identity_tuple], null_placement="at_end"
            )
            with parquet_layout.ParquetWriter(
                staged,
                index_schema,
                compression="zstd",
                compression_level=3,
                max_rows_per_page=max_rows_per_page,
                write_statistics=list(identity_tuple),
                sorting_columns=sorting,
                use_dictionary=_dictionary_setting(identity_tuple),
            ) as writer:
                writer.add_key_value_metadata(
                    {
                        KEY_INDEX_FOOTER_KEY: _footer_metadata(
                            table, identity_tuple, total_rows, null_keys, dup_keys, members_tuple
                        )
                    }
                )
                writer.write_table(ordered, row_group_size=row_group_rows)

    if null_keys or dup_keys:
        warnings.warn(
            f"{table}: key index recorded {null_keys} null-key rows and {dup_keys} duplicate-key rows",
            stacklevel=2,
        )

    row_groups, disjoint_leading = _verify_written_index(
        target, table=table, identity=identity_tuple, expected_rows=total_rows
    )
    return KeyIndexReceipt(
        table=table,
        identity=identity_tuple,
        output_path=target,
        sha256=_file_sha256(target),
        byte_size=target.stat().st_size,
        rows=total_rows,
        row_groups=row_groups,
        null_keys=null_keys,
        duplicate_keys=dup_keys,
        disjoint_leading=disjoint_leading,
        members=members_tuple,
    )


def _read_member_manifest(
    prefix: str,
    ref: dict[str, Any],
    *,
    data_base: str,
    local_root: Path | None,
    user_agent: str,
) -> dict[str, Any]:
    rel = f"{prefix}/{ref['key']}"
    if local_root is not None:
        raw = (local_root / rel).read_bytes()
    else:
        req = urllib.request.Request(f"{data_base.rstrip('/')}/{rel}", headers={"User-Agent": user_agent})
        with urllib.request.urlopen(req, timeout=60) as resp:
            raw = resp.read()
    if len(raw) != ref["byteSize"]:
        raise ValueError(f"memberManifest {rel}: byteSize {len(raw)} != {ref['byteSize']}")
    actual_sha = "sha256:" + hashlib.sha256(raw).hexdigest()
    if actual_sha != ref["sha256"]:
        raise ValueError(f"memberManifest {rel}: sha256 {actual_sha} != {ref['sha256']}")
    doc = json.loads(raw.decode("utf-8"))
    if doc.get("format") != "spicy-artifact-members" or doc.get("formatVersion") != "1.0":
        raise ValueError(f"Unsupported member manifest format in {rel}")
    return doc


def _table_members_from_publication(
    family_entry: dict[str, Any],
    table_key: str,
    table_entry: dict[str, Any],
    *,
    data_base: str,
    local_root: Path | None,
    user_agent: str = "spicygov-key-index/1.0",
) -> tuple[KeyIndexMember, ...] | None:
    prefix = family_entry["prefix"]
    if "members" in table_entry:
        raw_members = table_entry["members"]
        result = []
        for m in raw_members:
            rel = f"{prefix}/{m['key']}"
            src = str(local_root / rel) if local_root is not None else f"{data_base.rstrip('/')}/{rel}"
            result.append(KeyIndexMember(source=src, sha256=m["sha256"], rows=m["rows"], byte_size=m["byteSize"]))
        return tuple(result)
    if "memberManifest" in table_entry:
        doc = _read_member_manifest(
            prefix, table_entry["memberManifest"], data_base=data_base, local_root=local_root, user_agent=user_agent
        )
        table_prefix = table_key.removesuffix(".parquet") + "/"
        matched = [
            item
            for item in doc.get("members", [])
            if item.get("role") == "table"
            and item.get("objectKey") != "etl_receipts.parquet"
            and (item.get("objectKey") == table_key or str(item.get("objectKey", "")).startswith(table_prefix))
        ]
        matched.sort(key=lambda item: item["objectKey"])
        if "memberCount" in table_entry and len(matched) != table_entry["memberCount"]:
            raise ValueError(f"{table_key}: memberManifest count {len(matched)} != {table_entry['memberCount']}")
        result = []
        for item in matched:
            rel = f"{prefix}/{item['objectKey']}"
            src = str(local_root / rel) if local_root is not None else f"{data_base.rstrip('/')}/{rel}"
            result.append(
                KeyIndexMember(source=src, sha256=item["sha256"], rows=item["recordCount"], byte_size=item["byteSize"])
            )
        return tuple(result)
    if "sha256" in table_entry:
        rel = f"{prefix}/{table_key}"
        src = str(local_root / rel) if local_root is not None else f"{data_base.rstrip('/')}/{rel}"
        return (
            KeyIndexMember(
                source=src,
                sha256=table_entry["sha256"],
                rows=table_entry["rows"],
                byte_size=table_entry["byteSize"],
            ),
        )
    return None


def build_manifest_for_publication(
    publication: dict[str, Any],
    explorer_metadata: dict[str, Any],
    output_dir: str | Path,
    *,
    tables: Sequence[str],
    data_base: str = "https://data.spicygov.ai",
    local_root: Path | None = None,
    prior_manifest: dict[str, Any] | None = None,
    out_of_core_threshold_rows: int = OUT_OF_CORE_THRESHOLD_ROWS,
    duckdb_memory_limit: str = "2GB",
) -> tuple[dict[str, Any], list[KeyIndexReceipt]]:
    """Build or carry forward content-addressed key indexes for selected tables in a publication."""
    out = Path(output_dir)
    obj_dir = out / "key-indexes" / "v1"
    obj_dir.mkdir(parents=True, exist_ok=True)
    prior_tables = (prior_manifest or {}).get("tables") or {}
    meta_tables = explorer_metadata.get("tables") or {}

    selected = set(tables)
    manifest_tables: dict[str, Any] = {}
    receipts: list[KeyIndexReceipt] = []

    for family_entry in (publication.get("families") or {}).values():
        for table_key, table_entry in (family_entry.get("tables") or {}).items():
            table_id = table_key.removesuffix(".parquet")
            if table_id not in selected:
                continue
            ident_block = (meta_tables.get(table_id) or {}).get("recordIdentity")
            identity = tuple(ident_block["columns"]) if isinstance(ident_block, dict) and ident_block.get("columns") else ()
            if not identity:
                continue
            members = _table_members_from_publication(
                family_entry, table_key, table_entry, data_base=data_base, local_root=local_root
            )
            if not members or sum(m.rows for m in members) == 0:
                continue

            expected_bindings = [m.binding_dict() for m in members]
            prior = prior_tables.get(table_id)
            if (
                isinstance(prior, dict)
                and prior.get("identity") == list(identity)
                and prior.get("rows") == sum(m.rows for m in members)
                and prior.get("members") == expected_bindings
            ):
                manifest_tables[table_id] = prior
                continue

            tmp_target = obj_dir / f".building-{table_id}.parquet"
            receipt = build_key_index(
                members,
                tmp_target,
                table=table_id,
                identity=identity,
                out_of_core_threshold_rows=out_of_core_threshold_rows,
                duckdb_memory_limit=duckdb_memory_limit,
            )
            digest_hex = receipt.sha256.removeprefix("sha256:")
            final_path = obj_dir / f"{digest_hex}.parquet"
            tmp_target.replace(final_path)
            final_receipt = KeyIndexReceipt(
                table=receipt.table,
                identity=receipt.identity,
                output_path=final_path,
                sha256=receipt.sha256,
                byte_size=receipt.byte_size,
                rows=receipt.rows,
                row_groups=receipt.row_groups,
                null_keys=receipt.null_keys,
                duplicate_keys=receipt.duplicate_keys,
                disjoint_leading=receipt.disjoint_leading,
                members=receipt.members,
            )
            receipts.append(final_receipt)
            manifest_tables[table_id] = final_receipt.manifest_entry(f"key-indexes/v1/{digest_hex}.parquet")

    manifest = {
        "format": KEY_INDEX_FORMAT,
        "version": KEY_INDEX_VERSION,
        "generatedAt": datetime.now(UTC).replace(microsecond=0).isoformat().replace("+00:00", "Z"),
        "tables": dict(sorted(manifest_tables.items())),
    }
    manifest_path = out / "key-indexes.v1.json"
    staged_manifest = out / ".key-indexes.v1.json.partial"
    staged_manifest.write_text(json.dumps(manifest, indent=2, sort_keys=False) + "\n", encoding="utf-8")
    staged_manifest.replace(manifest_path)
    return manifest, receipts


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Build sorted key-locator Parquet indexes for SpicyGov tables.")
    parser.add_argument("--publication", type=Path, required=True, help="Path to publication.v2.json")
    parser.add_argument("--explorer-metadata", type=Path, required=True, help="Path to explorer-metadata.v1.json")
    parser.add_argument("--output-dir", type=Path, required=True, help="Directory to write key-indexes/v1/ and manifest")
    parser.add_argument("--tables", nargs="+", required=True, help="Table IDs to build key indexes for")
    parser.add_argument("--data-base", default="https://data.spicygov.ai", help="Base URL for remote Parquet members")
    parser.add_argument("--local-root", type=Path, default=None, help="Optional local root mirroring publication prefixes")
    parser.add_argument("--prior-manifest", type=Path, default=None, help="Optional prior key-indexes.v1.json for carry-forward")
    parser.add_argument("--memory-limit", default="2GB", help="DuckDB memory limit for out-of-core sorts")
    args = parser.parse_args(argv)

    publication = json.loads(args.publication.read_text(encoding="utf-8"))
    metadata = json.loads(args.explorer_metadata.read_text(encoding="utf-8"))
    prior = json.loads(args.prior_manifest.read_text(encoding="utf-8")) if args.prior_manifest else None
    manifest, receipts = build_manifest_for_publication(
        publication,
        metadata,
        args.output_dir,
        tables=args.tables,
        data_base=args.data_base,
        local_root=args.local_root,
        prior_manifest=prior,
        duckdb_memory_limit=args.memory_limit,
    )
    print(json.dumps({
        "manifest_tables": len(manifest["tables"]),
        "built": [
            {
                "table": r.table, "rows": r.rows, "bytes": r.byte_size,
                "row_groups": r.row_groups, "null_keys": r.null_keys,
                "duplicate_keys": r.duplicate_keys, "sha256": r.sha256,
            }
            for r in receipts
        ],
    }, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
