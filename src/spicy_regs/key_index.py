"""Sorted key-locator Parquet indexes for fast browser exact-record lookups (ss-ejyi).

Each key index is a compact, immutable sidecar Parquet file containing only one key's
columns (a table's declared identity, or a key listed in ``SECOND_KEYS``) plus ``__row_pos``
(0-based global physical row position across ordered members), sorted ascending in UTF-8
byte order with nulls last and 1,024-row pages.
Target data tables, browse orders, row-aligned checkpoints, positional release checks,
and dashboard SHA-256 pins remain untouched.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import tempfile
import time
import urllib.error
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

from spicy_regs import duckdb_settings, parquet_layout

KEY_INDEX_FORMAT = "spicy-regs-key-indexes"
KEY_INDEX_VERSION = 1
MANIFEST_KEY = "key-indexes.v1.json"
OBJECT_PREFIX = "key-indexes/v1"
KEY_INDEX_FOOTER_KEY = parquet_layout.KEY_INDEX_META_KEY
ROW_POS_COLUMN = "__row_pos"
DEFAULT_ROW_GROUP_ROWS = 16_384
LARGE_ROW_GROUP_ROWS = 65_536
LARGE_ROW_GROUP_THRESHOLD_ROWS = 10_000_000
TWO_PHASE_MEMBER_THRESHOLD = 4
INGEST_BATCH_MEMBERS = 4
DEFAULT_MAX_ROWS_PER_PAGE = 1_024
OUT_OF_CORE_THRESHOLD_ROWS = 2_000_000
MAX_MEMBER_MANIFEST_BYTES = 32 * 1024 * 1024
#: Manifest section for ``SECOND_KEYS`` indexes. They stay out of ``tables`` because spicygov.ai looks an
#: entry up there by table name and expects the table's record identity.
SECOND_KEYS_SECTION = "secondKeys"
#: Every ``(table, key columns)`` indexed besides record identities: lookups that follow a link into a
#: large table by a column other than its identity. The index publisher builds these and the DDK bridge
#: names them in the catalog; a key is added or retired here only.
SECOND_KEYS: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("court_citation_map", ("cited_opinion_id",)),
    ("court_citations", ("cluster_id",)),
    ("court_opinion_clusters", ("cl_docket_id",)),
    ("court_opinion_texts", ("cluster_id",)),
    ("court_opinions", ("cluster_id",)),
    ("court_parentheticals", ("describing_opinion_id",)),
    ("documents", ("fr_doc_num",)),
    ("federal_register", ("rin",)),
    ("irs990_filings", ("ein",)),
    ("irs990_grants", ("ein",)),
    ("irs990_grants", ("recipient_ein",)),
    ("lobbying_activity_lobbyists", ("lobbyist_id",)),
)
_SHA256_RE = re.compile(r"^sha256:[a-f0-9]{64}$")
_SAFE_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_SAFE_MANIFEST_KEY_RE = re.compile(r"^[A-Za-z0-9._-]+(?:/[A-Za-z0-9._-]+)*\.json$")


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

    def second_key_entry(self, object_key: str) -> dict[str, Any]:
        return {"table": self.table, **self.manifest_entry(object_key), "unique": self.duplicate_keys == 0}


def index_id(table: str, columns: Sequence[str]) -> str:
    """Name one index by table and key, e.g. ``court_opinions.cluster_id``: its ``secondKeys`` manifest key."""
    return ".".join((table, *columns))


def make_manifest(tables: dict[str, Any], second_keys: dict[str, Any]) -> dict[str, Any]:
    return {
        "format": KEY_INDEX_FORMAT,
        "version": KEY_INDEX_VERSION,
        "generatedAt": datetime.now(UTC).replace(microsecond=0).isoformat().replace("+00:00", "Z"),
        "tables": dict(sorted(tables.items())),
        SECOND_KEYS_SECTION: dict(sorted(second_keys.items())),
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


def _unwrap_identity_type(dtype: pa.DataType, col_name: str) -> pa.DataType:
    if pa.types.is_dictionary(dtype):
        dtype = dtype.value_type
    if pa.types.is_floating(dtype):
        raise ValueError(
            f"Floating-point identity column {col_name!r} ({dtype}) is unsupported because "
            "-0.0/NaN ordering differs across engines"
        )
    if pa.types.is_nested(dtype):
        raise ValueError(f"Nested identity column {col_name!r} ({dtype}) is unsupported")
    return dtype


def _row_pos_array(offset: int, count: int) -> pa.Array:
    try:
        import numpy as np

        return pa.array(np.arange(offset, offset + count, dtype=np.int64), type=pa.int64())
    except ImportError:
        return pa.array(range(offset, offset + count), type=pa.int64())


def _compute(name: str, *args):
    """Use Arrow's registry for the compute functions generated at import time."""
    return pc.call_function(name, list(args))


def _null_keys(table: pa.Table, identity: Sequence[str]) -> pa.Array:
    mask = table.column(identity[0]).is_null()
    for col in identity[1:]:
        mask = _compute("or", mask, table.column(col).is_null())
    return mask


def _adjacent_equals(table: pa.Table, identity: Sequence[str]) -> pa.Array:
    """Boolean array of length N-1: True at i iff rows i and i+1 are non-null and equal on identity."""
    n = table.num_rows
    # A comparison involving a null is null, so it never counts as a duplicate.
    def equal_pairs(col):
        arr = table.column(col)
        return pc.fill_null(_compute("equal", arr.slice(0, n - 1), arr.slice(1, n - 1)), False)

    all_eq = equal_pairs(identity[0])
    for col in identity[1:]:
        all_eq = _compute("and", all_eq, equal_pairs(col))
    return all_eq


def _count_nulls_and_dups_in_batch(
    table: pa.Table,
    identity: Sequence[str],
    prev_last: pa.Table | None,
) -> tuple[int, int, pa.Table | None]:
    """Vectorized null-key and adjacent-duplicate counting across streaming batches.

    Works on all Arrow scalar types (including ``timestamp[ns]``) without Python per-row loops.
    """
    n = table.num_rows
    if n == 0:
        return 0, 0, prev_last

    id_table = table.select(list(identity))
    null_keys = int(_compute("sum", _null_keys(id_table, identity)).as_py() or 0)

    dup_keys = 0
    if prev_last is not None:
        boundary = pa.concat_tables([prev_last, id_table.slice(0, 1)])
        dup_keys += int(_compute("sum", _adjacent_equals(boundary, identity)).as_py() or 0)
    if n > 1:
        dup_keys += int(_compute("sum", _adjacent_equals(id_table, identity)).as_py() or 0)

    return null_keys, dup_keys, id_table.slice(n - 1, 1)


def _dictionary_setting(identity: Sequence[str]) -> bool | list[str]:
    # Unique trailing key columns and __row_pos waste bytes and extra HTTP range requests
    # on dictionary pages; leading repeated columns of composite keys benefit from dictionaries.
    return list(identity[:-1]) if len(identity) > 1 else False


def _head_remote_member(member: KeyIndexMember, *, user_agent: str, retries: int = 5) -> str | None:
    """Verify remote member exists and matches expected byteSize; return strong ETag if served."""
    delay = 0.5
    for attempt in range(retries):
        req = urllib.request.Request(member.source, method="HEAD", headers={"User-Agent": user_agent})
        try:
            with urllib.request.urlopen(req, timeout=60) as resp:
                if resp.status != 200:
                    raise ValueError(f"{member.source}: HEAD returned HTTP {resp.status}")
                cl = resp.headers.get("Content-Length")
                if cl is not None and int(cl) != member.byte_size:
                    raise ValueError(f"{member.source}: Content-Length {cl} != expected {member.byte_size}")
                etag = resp.headers.get("ETag")
                return etag if etag and not etag.startswith("W/") else None
        except urllib.error.HTTPError as exc:
            if exc.code in (429, 500, 502, 503, 504) and attempt + 1 < retries:
                time.sleep(delay)
                delay = min(delay * 2, 16.0)
                continue
            raise
        except urllib.error.URLError:
            if attempt + 1 < retries:
                time.sleep(delay)
                delay = min(delay * 2, 16.0)
                continue
            raise
    return None


def _validate_members_and_schema(
    members: Sequence[KeyIndexMember],
    identity: Sequence[str],
    *,
    user_agent: str,
) -> tuple[pa.Schema, dict[str, str | None]]:
    """Validate member byte size, row count, SHA-256 (local) or HEAD size/ETag (remote), and schema.

    Note on remote members: DuckDB range-reads only the projected identity columns rather than
    downloading multi-GB payloads. Remote validation pins Content-Length and pre/post strong ETag
    against immutable content-addressed generation URLs; full byte-hash verification runs on local files.
    """
    if not members:
        raise ValueError("key index requires at least one member")
    if not identity or len(set(identity)) != len(identity):
        raise ValueError(f"invalid identity columns: {identity!r}")
    if ROW_POS_COLUMN in identity:
        raise ValueError(f"identity cannot contain reserved column {ROW_POS_COLUMN!r}")

    schema_types: list[tuple[str, pa.DataType]] | None = None
    remote_etags: dict[str, str | None] = {}
    for member in members:
        if _is_remote(member.source):
            remote_etags[member.source] = _head_remote_member(member, user_agent=user_agent)
            continue
        p = Path(member.source)
        actual_size = p.stat().st_size
        if actual_size != member.byte_size:
            raise ValueError(f"{p}: byte_size {actual_size} != expected {member.byte_size}")
        actual_sha = _file_sha256(p)
        if actual_sha != member.sha256:
            raise ValueError(f"{p}: sha256 {actual_sha} != expected {member.sha256}")
        pf = pq.ParquetFile(p)
        if pf.metadata.num_rows != member.rows:
            raise ValueError(f"{p}: rows {pf.metadata.num_rows} != expected {member.rows}")
        missing = [c for c in identity if c not in pf.schema_arrow.names]
        if missing:
            raise ValueError(f"{p}: missing identity columns {missing}")
        cur_types = [(c, _unwrap_identity_type(pf.schema_arrow.field(c).type, c)) for c in identity]
        if schema_types is None:
            schema_types = cur_types
        elif cur_types != schema_types:
            raise ValueError(f"{p}: identity schema types differ across members")

    if schema_types is not None:
        fields = [pa.field(name, dtype, nullable=True) for name, dtype in schema_types]
        return pa.schema([*fields, pa.field(ROW_POS_COLUMN, pa.int64(), nullable=False)]), remote_etags

    con = _open_duckdb(memory_limit="512MB", temp_dir=None, user_agent=user_agent, load_http=True)
    try:
        cols_sql = ", ".join(_quote_ident(c) for c in identity)
        rel = con.sql(f"SELECT {cols_sql} FROM read_parquet({_quote_lit(members[0].source)}) LIMIT 0")
        arrow_schema = rel.to_arrow_table().schema
        fields = [
            pa.field(c, _unwrap_identity_type(arrow_schema.field(c).type, c), nullable=True) for c in identity
        ]
        return pa.schema([*fields, pa.field(ROW_POS_COLUMN, pa.int64(), nullable=False)]), remote_etags
    finally:
        con.close()


def _open_duckdb(
    *,
    memory_limit: str,
    temp_dir: Path | None,
    user_agent: str,
    load_http: bool,
    database: str = ":memory:",
    threads: int | None = None,
) -> duckdb.DuckDBPyConnection:
    config: dict[str, Any] = {}
    if user_agent:
        config["custom_user_agent"] = user_agent
    con = duckdb.connect(database, config=config)
    con.execute(f"SET memory_limit = {_quote_lit(memory_limit)}")
    if threads is not None:
        con.execute(f"SET threads = {int(threads)}")
    con.execute("SET preserve_insertion_order = false")
    if temp_dir is not None:
        con.execute(f"SET temp_directory = {_quote_lit(str(temp_dir))}")
    if load_http:
        duckdb_settings.load_public_http(con)
        ca_bundle = os.environ.get("SSL_CERT_FILE") or os.environ.get("CURL_CA_BUNDLE")
        if ca_bundle and Path(ca_bundle).is_file():
            con.execute(f"SET ca_cert_file = {_quote_lit(ca_bundle)}")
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
        decoded_cols = []
        for col_name in identity:
            col = sub.column(col_name)
            if pa.types.is_dictionary(col.type):
                col = _compute("dictionary_decode", col)
            decoded_cols.append(col)
        pos = _row_pos_array(offset, sub.num_rows)
        part = pa.table([*decoded_cols, pos], schema=index_schema)
        parts.append(part)
        offset += sub.num_rows
    if not parts:
        return index_schema.empty_table(), 0, 0
    combined = pa.concat_tables(parts)
    sort_keys = [(c, "ascending") for c in identity] + [(ROW_POS_COLUMN, "ascending")]
    ordered = combined.sort_by(sort_keys, null_placement="at_end")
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
    load_http: bool,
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
    use_two_phase = len(select_parts) > TWO_PHASE_MEMBER_THRESHOLD or total_rows > LARGE_ROW_GROUP_THRESHOLD_ROWS

    with tempfile.TemporaryDirectory(prefix="spicy-key-index-") as spill:
        spill_path = Path(spill)
        if use_two_phase:
            tmp_dir = temp_dir or (spill_path / "tmp")
            tmp_dir.mkdir(parents=True, exist_ok=True)
            db_path = spill_path / "work.duckdb"
            con = _open_duckdb(
                memory_limit=memory_limit,
                temp_dir=tmp_dir,
                user_agent=user_agent,
                load_http=load_http,
                database=str(db_path),
                threads=min(8, os.cpu_count() or 4),
            )
        else:
            con = _open_duckdb(
                memory_limit=memory_limit,
                temp_dir=temp_dir or spill_path,
                user_agent=user_agent,
                load_http=load_http,
                threads=min(4, os.cpu_count() or 4),
            )
        try:
            if use_two_phase:
                created = False
                for start in range(0, len(select_parts), INGEST_BATCH_MEMBERS):
                    union = " UNION ALL ".join(select_parts[start : start + INGEST_BATCH_MEMBERS])
                    if not created:
                        con.execute(f"CREATE TABLE _keys AS {union}")
                        created = True
                    else:
                        con.execute(f"INSERT INTO _keys {union}")
                con.execute("CHECKPOINT")
                con.execute("SET threads = 2")
                reader = con.execute(f"SELECT * FROM _keys ORDER BY {order_sql}").to_arrow_reader(
                    batch_size=row_group_rows
                )
            else:
                query = f"SELECT * FROM ({' UNION ALL '.join(select_parts)}) ORDER BY {order_sql}"
                reader = con.execute(query).to_arrow_reader(batch_size=row_group_rows)
            null_keys = 0
            dup_keys = 0
            prev_last: pa.Table | None = None
            written_rows = 0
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
                    nk, dk, prev_last = _count_nulls_and_dups_in_batch(cast_batch, identity, prev_last)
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


def _check_batch_monotonic(table: pa.Table, identity: Sequence[str]) -> bool:
    """Verify rows in ``table`` are monotonically non-decreasing on ``identity`` (nulls last)."""
    n = table.num_rows
    if n <= 1:
        return True
    # Track pairs where all prior columns were equal (tie_mask) and check current column <=.
    tie = pa.array([True] * (n - 1), type=pa.bool_())
    for col in identity:
        arr = table.column(col)
        a = arr.slice(0, n - 1)
        b = arr.slice(1, n - 1)
        a_null = a.is_null()
        b_null = b.is_null()
        # Nulls must come last: (a is null and b is not null) violates order.
        bad_null = _compute("and", a_null, b.is_valid())
        gt = pc.fill_null(_compute("greater", a, b), False)
        violation = _compute("and", tie, _compute("or", bad_null, gt))
        if _compute("any", violation).as_py():
            return False
        eq = _compute("or", _compute("and", a_null, b_null), pc.fill_null(_compute("equal", a, b), False))
        tie = _compute("and", tie, eq)
        if not _compute("any", tie).as_py():
            return True
    return True


def _verify_written_index(
    path: Path,
    *,
    table: str,
    identity: Sequence[str],
    expected_rows: int,
) -> tuple[int, bool]:
    """Verify row count, footer JSON, leaf sorting_columns, identity stats, and actual monotonicity."""
    pf = pq.ParquetFile(path)
    md = pf.metadata
    if md.num_rows != expected_rows:
        raise ValueError(f"{path}: written key index has {md.num_rows} rows, expected {expected_rows}")
    raw_meta = (md.metadata or {}).get(KEY_INDEX_FOOTER_KEY)
    if not raw_meta:
        raise ValueError(f"{path}: missing {KEY_INDEX_FOOTER_KEY!r} footer metadata")
    footer_doc = json.loads(raw_meta.decode("utf-8"))
    if footer_doc.get("rows") != expected_rows or footer_doc.get("identity") != list(identity):
        raise ValueError(f"{path}: footer metadata disagrees with expected rows/identity")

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

    # Streaming monotonicity verification across all batches and batch boundaries.
    prev_last: pa.Table | None = None
    for batch in pf.iter_batches(batch_size=65_536, columns=list(identity)):
        if batch.num_rows == 0:
            continue
        bt = pa.Table.from_batches([batch])
        if prev_last is not None and not _check_batch_monotonic(pa.concat_tables([prev_last, bt.slice(0, 1)]), identity):
            raise ValueError(f"{path}: key index is not sorted across batch boundary")
        if not _check_batch_monotonic(bt, identity):
            raise ValueError(f"{path}: key index is not sorted within batch")
        prev_last = bt.slice(bt.num_rows - 1, 1)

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
    row_group_rows: int | None = None,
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
    index_schema, remote_etags = _validate_members_and_schema(
        members_tuple, identity_tuple, user_agent=user_agent
    )
    total_rows = sum(m.rows for m in members_tuple)
    effective_rg_rows = (
        row_group_rows
        if row_group_rows is not None
        else (LARGE_ROW_GROUP_ROWS if total_rows > LARGE_ROW_GROUP_THRESHOLD_ROWS else DEFAULT_ROW_GROUP_ROWS)
    )
    has_remote = any(_is_remote(m.source) for m in members_tuple)
    use_duckdb = total_rows > out_of_core_threshold_rows or has_remote

    with parquet_layout._destination(target) as staged:
        if use_duckdb:
            null_keys, dup_keys = _write_out_of_core_duckdb(
                members_tuple,
                identity_tuple,
                index_schema,
                staged,
                table=table,
                total_rows=total_rows,
                row_group_rows=effective_rg_rows,
                max_rows_per_page=max_rows_per_page,
                memory_limit=duckdb_memory_limit,
                temp_dir=duckdb_temp_dir,
                user_agent=user_agent,
                load_http=has_remote,
            )
            # Re-verify remote strong ETags after reading to catch mid-build replacements.
            for member in members_tuple:
                if _is_remote(member.source):
                    after_etag = _head_remote_member(member, user_agent=user_agent)
                    if remote_etags.get(member.source) != after_etag:
                        raise ValueError(f"{member.source}: remote ETag changed during key index build")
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
                writer.write_table(ordered, row_group_size=effective_rg_rows)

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
    key = ref.get("key")
    if not isinstance(key, str) or not _SAFE_MANIFEST_KEY_RE.fullmatch(key) or ".." in key.split("/"):
        raise ValueError(f"Unsafe memberManifest key: {key!r}")
    expected_size = ref.get("byteSize")
    if not isinstance(expected_size, int) or expected_size <= 0 or expected_size > MAX_MEMBER_MANIFEST_BYTES:
        raise ValueError(f"Invalid memberManifest byteSize: {expected_size!r}")
    rel = f"{prefix}/{key}"
    if local_root is not None:
        path = local_root / rel
        if path.stat().st_size > MAX_MEMBER_MANIFEST_BYTES:
            raise ValueError(f"memberManifest {rel} exceeds {MAX_MEMBER_MANIFEST_BYTES} bytes")
        raw = path.read_bytes()
    else:
        req = urllib.request.Request(f"{data_base.rstrip('/')}/{rel}", headers={"User-Agent": user_agent})
        with urllib.request.urlopen(req, timeout=60) as resp:
            raw = resp.read(MAX_MEMBER_MANIFEST_BYTES + 1)
        if len(raw) > MAX_MEMBER_MANIFEST_BYTES:
            raise ValueError(f"memberManifest {rel} exceeds {MAX_MEMBER_MANIFEST_BYTES} bytes")
    if len(raw) != expected_size:
        raise ValueError(f"memberManifest {rel}: byteSize {len(raw)} != {expected_size}")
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
    replace_manifest: bool = False,
    out_of_core_threshold_rows: int = OUT_OF_CORE_THRESHOLD_ROWS,
    duckdb_memory_limit: str = "2GB",
    user_agent: str = "spicygov-key-index/1.0",
) -> tuple[dict[str, Any], list[KeyIndexReceipt]]:
    """Build or carry forward content-addressed key indexes for selected tables in a publication.

    By default preserves untouched entries from ``prior_manifest`` (partial update), second keys
    included. Pass ``replace_manifest=True`` to emit only ``tables``. Raises ``ValueError`` if any requested
    table is missing from ``publication`` or has no complete declared identity.
    """
    out = Path(output_dir)
    obj_dir = out / "key-indexes" / "v1"
    obj_dir.mkdir(parents=True, exist_ok=True)
    if prior_manifest is None and not replace_manifest:
        existing_path = out / MANIFEST_KEY
        if existing_path.is_file():
            try:
                loaded = json.loads(existing_path.read_text(encoding="utf-8"))
                if isinstance(loaded, dict) and loaded.get("format") == KEY_INDEX_FORMAT:
                    prior_manifest = loaded
            except (OSError, ValueError):
                pass
    prior_tables = (prior_manifest or {}).get("tables") or {}
    meta_tables = explorer_metadata.get("tables") or {}

    selected = list(dict.fromkeys(tables))
    selected_set = set(selected)
    # Preserve untouched tables from prior_manifest unless explicitly replacing.
    manifest_tables: dict[str, Any] = (
        {} if replace_manifest else {k: v for k, v in prior_tables.items() if k not in selected_set}
    )
    receipts: list[KeyIndexReceipt] = []
    handled: set[str] = set()

    for family_entry in (publication.get("families") or {}).values():
        for table_key, table_entry in (family_entry.get("tables") or {}).items():
            table_id = table_key.removesuffix(".parquet")
            if table_id not in selected_set:
                continue
            ident_block = (meta_tables.get(table_id) or {}).get("recordIdentity")
            identity = (
                tuple(ident_block["columns"])
                if isinstance(ident_block, dict) and ident_block.get("columns")
                else ()
            )
            if not identity:
                raise ValueError(f"{table_id}: no complete declared recordIdentity in explorer metadata")
            members = _table_members_from_publication(
                family_entry,
                table_key,
                table_entry,
                data_base=data_base,
                local_root=local_root,
                user_agent=user_agent,
            )
            if not members:
                raise ValueError(f"{table_id}: could not resolve publication members")
            handled.add(table_id)
            if sum(m.rows for m in members) == 0:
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
                user_agent=user_agent,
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
            manifest_tables[table_id] = final_receipt.manifest_entry(f"{OBJECT_PREFIX}/{digest_hex}.parquet")

    missing = [t for t in selected if t not in handled]
    if missing:
        raise ValueError(f"Selected tables not found in publication: {missing}")

    prior_second_keys = {} if replace_manifest else (prior_manifest or {}).get(SECOND_KEYS_SECTION) or {}
    manifest = make_manifest(manifest_tables, prior_second_keys)
    manifest_path = out / MANIFEST_KEY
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
    parser.add_argument("--replace", action="store_true", help="Drop prior manifest entries not listed in --tables")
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
        replace_manifest=args.replace,
        duckdb_memory_limit=args.memory_limit,
    )
    print(
        json.dumps(
            {
                "manifest_tables": len(manifest["tables"]),
                "built": [
                    {
                        "table": r.table,
                        "rows": r.rows,
                        "bytes": r.byte_size,
                        "row_groups": r.row_groups,
                        "null_keys": r.null_keys,
                        "duplicate_keys": r.duplicate_keys,
                        "sha256": r.sha256,
                    }
                    for r in receipts
                ],
            },
            indent=2,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
