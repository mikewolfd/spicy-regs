"""Deterministic, spicydash sourceBlocks-compliant Parquet writers for USDA tables.

Enforces all client-side direct-read constraints from ``spicydash/src/server/core/sourceBlocks.ts``:
- Single scalar ``pa.string()`` ``keyColumn`` with zero NULLs and min/max statistics
- Strict monotonic ascending UTF-8 order across and within every row group
- Lowercase string keys (unless ``require_lowercase=False``)
- Uniform ``ZSTD`` compression codec across all row groups
- Compressed row-group size ``avg <= 150_000`` B AND ``max <= 150_000`` B
- Lossless ODCS v3.2.0 Arrow types only (no ``string_view``, ``large_list``, ``date64``, ``time32``,
  or non-``us`` timestamps)

Provides both an in-memory sorter (:func:`write_sorted_usda_table`) and a bounded-RAM streaming
external DuckDB sorter (:func:`write_duckdb_sorted_usda_table`) for multi-million-row RMA tables.
Both writers verify layout on a staged file BEFORE atomically replacing ``destination`` so failed
verification never leaves an invalid Parquet artifact behind.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from itertools import islice
from pathlib import Path
import struct
from tempfile import TemporaryDirectory
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from spicy_regs.native_types import extra_field_checker
from spicy_regs.parquet_layout import BufferedParquetWriter, statistics_columns
from spicy_regs.parquet_rows import write_rows

# Matches spicydash/src/server/core/sourceBlocks.ts:MAX_BLOCK_BYTES
SPICYDASH_MAX_BLOCK_BYTES = 150_000
DEFAULT_USDA_RG_ROWS = 1_000
DEFAULT_USDA_RG_MAX_BYTES = 256 * 1024  # ~256 KiB uncompressed -> ~45-110 KiB ZSTD compressed
# Multi-million-row DDK tables (read via key-indexes rather than spicydash sourceBlocks) need
# larger row groups so Parquet footers stay well under Cloudflare Worker's 16 MiB fetch budget.
DDK_LARGE_TABLE_RG_ROWS = 32_768
DDK_LARGE_TABLE_RG_MAX_BYTES = 8 * 1024 * 1024
DDK_LARGE_TABLE_MAX_BLOCK_BYTES = 16 * 1024 * 1024
DDK_MAX_FOOTER_BYTES = 8 * 1024 * 1024
DEFAULT_DUCKDB_MEMORY_LIMIT = "4GB"

#: Canonical ANSI/Census 2-digit state/territory FIPS -> (USPS abbr, standard name).
STATE_FIPS_TO_INFO: dict[str, tuple[str, str]] = {
    "00": ("US", "United States"),
    "01": ("AL", "Alabama"),
    "02": ("AK", "Alaska"),
    "04": ("AZ", "Arizona"),
    "05": ("AR", "Arkansas"),
    "06": ("CA", "California"),
    "08": ("CO", "Colorado"),
    "09": ("CT", "Connecticut"),
    "10": ("DE", "Delaware"),
    "11": ("DC", "District of Columbia"),
    "12": ("FL", "Florida"),
    "13": ("GA", "Georgia"),
    "15": ("HI", "Hawaii"),
    "16": ("ID", "Idaho"),
    "17": ("IL", "Illinois"),
    "18": ("IN", "Indiana"),
    "19": ("IA", "Iowa"),
    "20": ("KS", "Kansas"),
    "21": ("KY", "Kentucky"),
    "22": ("LA", "Louisiana"),
    "23": ("ME", "Maine"),
    "24": ("MD", "Maryland"),
    "25": ("MA", "Massachusetts"),
    "26": ("MI", "Michigan"),
    "27": ("MN", "Minnesota"),
    "28": ("MS", "Mississippi"),
    "29": ("MO", "Missouri"),
    "30": ("MT", "Montana"),
    "31": ("NE", "Nebraska"),
    "32": ("NV", "Nevada"),
    "33": ("NH", "New Hampshire"),
    "34": ("NJ", "New Jersey"),
    "35": ("NM", "New Mexico"),
    "36": ("NY", "New York"),
    "37": ("NC", "North Carolina"),
    "38": ("ND", "North Dakota"),
    "39": ("OH", "Ohio"),
    "40": ("OK", "Oklahoma"),
    "41": ("OR", "Oregon"),
    "42": ("PA", "Pennsylvania"),
    "44": ("RI", "Rhode Island"),
    "45": ("SC", "South Carolina"),
    "46": ("SD", "South Dakota"),
    "47": ("TN", "Tennessee"),
    "48": ("TX", "Texas"),
    "49": ("UT", "Utah"),
    "50": ("VT", "Vermont"),
    "51": ("VA", "Virginia"),
    "53": ("WA", "Washington"),
    "54": ("WV", "West Virginia"),
    "55": ("WI", "Wisconsin"),
    "56": ("WY", "Wyoming"),
    "60": ("AS", "American Samoa"),
    "66": ("GU", "Guam"),
    "69": ("MP", "Northern Mariana Islands"),
    "72": ("PR", "Puerto Rico"),
    "78": ("VI", "Virgin Islands"),
}
STATE_ABBR_TO_FIPS: dict[str, str] = {abbr: fips for fips, (abbr, _) in STATE_FIPS_TO_INFO.items()}
STATE_NAME_TO_FIPS: dict[str, str] = {
    **{name.casefold(): fips for fips, (_, name) in STATE_FIPS_TO_INFO.items()},
    "us summary": "00",
    "u.s. summary": "00",
    "u.s.": "00",
    "national": "00",
    "u.s. virgin islands": "78",
    "virgin islands of the united states": "78",
    "commonwealth of northern mariana islands": "69",
    "commonwealth of the northern mariana islands": "69",
    "cnmi": "69",
    "d.c.": "11",
}
CT_LEGACY_COUNTY_FIPS: frozenset[str] = frozenset(
    {"09001", "09003", "09005", "09007", "09009", "09011", "09013", "09015"}
)
CT_MODERN_PLANNING_REGION_FIPS: frozenset[str] = frozenset(
    {"09110", "09120", "09130", "09140", "09150", "09160", "09170", "09180", "09190"}
)


def _validate_odcs_arrow_types(schema: pa.Schema, *, label: str) -> None:
    """Fail closed if a schema uses Arrow types disallowed by ODCS v3.2.0 lossless mapping."""
    for field in schema:
        dtype = field.type
        if (
            pa.types.is_string(dtype)
            or pa.types.is_boolean(dtype)
            or pa.types.is_date32(dtype)
            or pa.types.is_int16(dtype)
            or pa.types.is_int32(dtype)
            or pa.types.is_int64(dtype)
            or pa.types.is_float64(dtype)
            or pa.types.is_decimal128(dtype)
        ):
            continue
        if pa.types.is_timestamp(dtype) and dtype.unit == "us" and dtype.tz == "UTC":
            continue
        raise ValueError(
            f"{label}: column {field.name!r} uses disallowed Arrow type {dtype!r} for ODCS v3.2.0 lossless Parquet"
        )


def _quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _parquet_footer_bytes(parquet_path: Path) -> int:
    size = parquet_path.stat().st_size
    if size < 12:
        raise ValueError(f"{parquet_path.name}: file too small ({size} B) to be a valid Parquet file")
    with parquet_path.open("rb") as fh:
        fh.seek(-8, 2)
        tail = fh.read(8)
    if len(tail) != 8 or tail[4:] != b"PAR1":
        raise ValueError(f"{parquet_path.name}: missing Parquet PAR1 trailer")
    footer_len = int(struct.unpack("<I", tail[:4])[0])
    if footer_len <= 0 or footer_len > size - 12:
        raise ValueError(f"{parquet_path.name}: invalid Parquet footer length ({footer_len} B for {size} B file)")
    return footer_len


def verify_source_blocks_layout(
    parquet_path: Path,
    key_column: str,
    *,
    max_block_bytes: int = SPICYDASH_MAX_BLOCK_BYTES,
    max_footer_bytes: int | None = None,
    require_lowercase: bool = True,
) -> dict[str, Any]:
    """Fail closed if a Parquet table violates ``spicydash`` ``sourceBlocks.ts`` or DDK footer constraints."""
    parquet_path = Path(parquet_path)
    footer_bytes = _parquet_footer_bytes(parquet_path)
    if max_footer_bytes is not None and footer_bytes > max_footer_bytes:
        raise ValueError(
            f"{parquet_path.name}: Parquet footer ({footer_bytes:,} B) exceeds {max_footer_bytes:,} B budget; "
            "increase row group size or disable page indexes"
        )
    pf = pq.ParquetFile(parquet_path)
    schema = pf.schema_arrow
    _validate_odcs_arrow_types(schema, label=parquet_path.name)

    col_idx = schema.get_field_index(key_column)
    if col_idx < 0:
        raise ValueError(f"{parquet_path.name}: keyColumn {key_column!r} missing from schema")
    if not pa.types.is_string(schema.field(col_idx).type):
        raise ValueError(f"{parquet_path.name}: keyColumn {key_column!r} must be Arrow string")

    meta = pf.metadata
    if meta.num_rows == 0:
        return {"rows": 0, "row_groups": 0, "avg_rg_bytes": 0, "max_rg_bytes": 0, "footer_bytes": footer_bytes}

    prev_stat_max: str | None = None
    prev_row_last: str | None = None
    codecs: list[str] | None = None
    rg_compressed_sizes: list[int] = []

    for rg_i in range(meta.num_row_groups):
        rg = meta.row_group(rg_i)
        rg_codecs = [rg.column(c).compression for c in range(rg.num_columns)]
        if any(codec != "ZSTD" for codec in rg_codecs):
            raise ValueError(f"{parquet_path.name}: row group {rg_i} uses non-ZSTD codec(s) {rg_codecs}")
        if codecs is None:
            codecs = rg_codecs
        elif rg_codecs != codecs:
            raise ValueError(f"{parquet_path.name}: row group {rg_i} codec drift {rg_codecs} != {codecs}")

        key_col = rg.column(col_idx)
        stats = key_col.statistics
        if stats is None or not stats.has_min_max or stats.null_count != 0:
            raise ValueError(
                f"{parquet_path.name}: row group {rg_i} keyColumn {key_column!r} missing non-null min/max statistics"
            )
        lo = stats.min.decode("utf-8") if isinstance(stats.min, bytes) else str(stats.min)
        hi = stats.max.decode("utf-8") if isinstance(stats.max, bytes) else str(stats.max)
        if lo > hi or (prev_stat_max is not None and prev_stat_max > lo):
            raise ValueError(
                f"{parquet_path.name}: row group {rg_i} keyColumn {key_column!r} out of monotonic order "
                f"(prev_max={prev_stat_max!r}, lo={lo!r}, hi={hi!r})"
            )
        if require_lowercase and (lo != lo.lower() or hi != hi.lower()):
            raise ValueError(
                f"{parquet_path.name}: row group {rg_i} keyColumn {key_column!r} has uppercase key ({lo!r}, {hi!r})"
            )

        # Verify actual row-level non-nullness, lowercase invariant, and intra-group ascending order.
        key_arr = pf.read_row_group(rg_i, columns=[key_column]).column(0)
        if key_arr.null_count != 0:
            raise ValueError(f"{parquet_path.name}: row group {rg_i} keyColumn {key_column!r} contains NULL values")
        if len(key_arr) > 0:
            combined = key_arr.combine_chunks()
            first_val = str(combined[0].as_py())
            last_val = str(combined[-1].as_py())
            if prev_row_last is not None and first_val < prev_row_last:
                raise ValueError(
                    f"{parquet_path.name}: row group {rg_i} keyColumn {key_column!r} out of ascending order "
                    f"across boundary ({prev_row_last!r} > {first_val!r})"
                )
            if len(combined) > 1:
                unsorted = pc.call_function(
                    "any",
                    [pc.call_function("greater", [combined.slice(0, len(combined) - 1), combined.slice(1)])],
                ).as_py()
                if unsorted:
                    raise ValueError(
                        f"{parquet_path.name}: row group {rg_i} keyColumn {key_column!r} contains unsorted rows"
                    )
            if require_lowercase:
                lowered = pc.call_function("utf8_lower", [combined])
                has_upper = pc.call_function("any", [pc.call_function("not_equal", [combined, lowered])]).as_py()
                if has_upper:
                    raise ValueError(
                        f"{parquet_path.name}: row group {rg_i} keyColumn {key_column!r} contains uppercase key(s)"
                    )
            prev_row_last = last_val

        prev_stat_max = hi
        rg_compressed_sizes.append(sum(rg.column(c).total_compressed_size for c in range(rg.num_columns)))

    avg_bytes = sum(rg_compressed_sizes) / len(rg_compressed_sizes)
    max_bytes = max(rg_compressed_sizes)
    if avg_bytes > max_block_bytes or max_bytes > max_block_bytes:
        raise ValueError(
            f"{parquet_path.name}: compressed row-group size exceeds {max_block_bytes:,} B "
            f"(avg={avg_bytes:,.0f} B, max={max_bytes:,.0f} B); lower max_bytes to split row groups smaller"
        )
    return {
        "rows": meta.num_rows,
        "row_groups": meta.num_row_groups,
        "avg_rg_bytes": int(avg_bytes),
        "max_rg_bytes": int(max_bytes),
        "footer_bytes": footer_bytes,
    }


def _sort_value(value: Any) -> tuple[int, Any]:
    if value is None:
        return (0, "")
    return (1, value)


def write_sorted_usda_table(
    rows: Iterable[dict[str, Any]],
    destination: Path,
    schema: pa.Schema,
    *,
    key_column: str,
    secondary_sort: Sequence[str] = (),
    batch_size: int = DEFAULT_USDA_RG_ROWS,
    max_bytes: int = DEFAULT_USDA_RG_MAX_BYTES,
    max_block_bytes: int = SPICYDASH_MAX_BLOCK_BYTES,
    max_footer_bytes: int | None = DDK_MAX_FOOTER_BYTES,
    require_lowercase: bool = True,
) -> Path:
    """Sort on ``(key_column, *secondary_sort)``, stage ZSTD RGs, verify layout, then atomically commit."""
    if type(batch_size) is not int or batch_size <= 0:
        raise ValueError("batch_size must be a positive integer")
    if type(max_bytes) is not int or max_bytes <= 0:
        raise ValueError("max_bytes must be a positive integer")
    destination = Path(destination)
    destination.parent.mkdir(parents=True, exist_ok=True)
    _validate_odcs_arrow_types(schema, label=destination.name)
    if schema.get_field_index(key_column) < 0:
        raise ValueError(f"{destination.name}: key_column {key_column!r} not in schema")
    sort_cols = (key_column, *secondary_sort)
    for col in sort_cols:
        if schema.get_field_index(col) < 0:
            raise ValueError(f"{destination.name}: sort column {col!r} not in schema")

    ordered = sorted(rows, key=lambda r: tuple(_sort_value(r.get(c)) for c in sort_cols))
    stats_cols = statistics_columns(schema, required=(key_column,))

    with TemporaryDirectory(dir=destination.parent) as scratch:
        staged = Path(scratch) / destination.name
        with BufferedParquetWriter(
            staged,
            schema,
            compression="zstd",
            max_bytes=max_bytes,
            write_statistics=stats_cols,
        ) as writer:
            check_fields = extra_field_checker(schema)
            row_iter = iter(ordered)
            while batch := list(islice(row_iter, batch_size)):
                for row in batch:
                    check_fields(row)
                writer.write_table(pa.Table.from_pylist(batch, schema=schema))
        verify_source_blocks_layout(
            staged,
            key_column,
            max_block_bytes=max_block_bytes,
            max_footer_bytes=max_footer_bytes,
            require_lowercase=require_lowercase,
        )
        staged.replace(destination)
    return destination


def write_duckdb_sorted_usda_table(
    rows: Iterable[dict[str, Any]],
    destination: Path,
    schema: pa.Schema,
    *,
    key_column: str,
    secondary_sort: Sequence[str] = (),
    batch_size: int = 1_500,
    max_bytes: int = 384 * 1024,
    max_block_bytes: int = SPICYDASH_MAX_BLOCK_BYTES,
    max_footer_bytes: int | None = DDK_MAX_FOOTER_BYTES,
    write_page_index: bool = True,
    memory_limit: str = DEFAULT_DUCKDB_MEMORY_LIMIT,
    unique_keys: bool = False,
    require_lowercase: bool = True,
) -> Path:
    """Stream rows through external-spill DuckDB sort, verify staged ZSTD RGs, then atomically commit."""
    if type(batch_size) is not int or batch_size <= 0:
        raise ValueError("batch_size must be a positive integer")
    if type(max_bytes) is not int or max_bytes <= 0:
        raise ValueError("max_bytes must be a positive integer")
    destination = Path(destination)
    destination.parent.mkdir(parents=True, exist_ok=True)
    _validate_odcs_arrow_types(schema, label=destination.name)
    sort_cols = (key_column, *secondary_sort)
    for col in sort_cols:
        if schema.get_field_index(col) < 0:
            raise ValueError(f"{destination.name}: sort column {col!r} not in schema")

    stats_cols = statistics_columns(schema, required=(key_column,))

    with TemporaryDirectory(dir=destination.parent) as scratch:
        scratch_dir = Path(scratch)
        unsorted_path = scratch_dir / "unsorted.parquet"
        spill_dir = scratch_dir / "duckdb_spill"
        spill_dir.mkdir()
        write_rows(rows, unsorted_path, schema, batch_size=max(batch_size, 4_096), max_bytes=8 * 1024 * 1024)

        staged_out = scratch_dir / destination.name
        unsorted_meta = pq.read_metadata(unsorted_path)
        if unsorted_meta.num_rows == 0:
            with BufferedParquetWriter(
                staged_out,
                schema,
                compression="zstd",
                max_bytes=max_bytes,
                write_statistics=stats_cols,
                write_page_index=write_page_index,
            ):
                pass
            verify_source_blocks_layout(
                staged_out,
                key_column,
                max_block_bytes=max_block_bytes,
                max_footer_bytes=max_footer_bytes,
                require_lowercase=require_lowercase,
            )
            staged_out.replace(destination)
            return destination

        order_expr = ", ".join(f"{_quote_ident(col)} ASC NULLS FIRST" for col in sort_cols)
        select_expr = ", ".join(_quote_ident(field.name) for field in schema)

        conn = duckdb.connect(database=":memory:")
        try:
            conn.execute(f"SET memory_limit = '{memory_limit.replace(chr(39), '')}'")
            conn.execute(f"SET temp_directory = '{str(spill_dir).replace(chr(39), chr(39) * 2)}'")
            conn.execute("SET preserve_insertion_order = false")
            # Identical records collapse before sorting. Equal keys that survive
            # DISTINCT disagree on at least one measure and abort the replacement.
            distinct = "DISTINCT " if unique_keys else ""
            rel = conn.execute(
                f"SELECT {distinct}{select_expr} FROM read_parquet(?) ORDER BY {order_expr}",
                [str(unsorted_path)],
            )
            reader = rel.to_arrow_reader(batch_size=batch_size)
            with BufferedParquetWriter(
                staged_out,
                schema,
                compression="zstd",
                max_bytes=max_bytes,
                write_statistics=stats_cols,
                write_page_index=write_page_index,
            ) as writer:
                last_key = None
                for batch in reader:
                    if unique_keys and batch.num_rows:
                        keys = batch.column(key_column)
                        pc_any = getattr(pc, "any")
                        pc_equal = getattr(pc, "equal")
                        if (keys.null_count or keys[0].as_py() == last_key
                                or pc_any(pc_equal(keys[:-1], keys[1:])).as_py()):
                            raise ValueError(f"{destination.name}: missing or conflicting record key")
                        last_key = keys[-1].as_py()
                    table = pa.Table.from_batches([batch]).cast(schema)
                    writer.write_table(table, row_group_size=batch_size)
        finally:
            conn.close()

        verify_source_blocks_layout(
            staged_out,
            key_column,
            max_block_bytes=max_block_bytes,
            max_footer_bytes=max_footer_bytes,
            require_lowercase=require_lowercase,
        )
        staged_out.replace(destination)
    return destination
