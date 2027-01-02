"""Turn retained EPA releases into bounded, sorted Parquet observations."""

from __future__ import annotations

import hashlib
import math
import re
from collections.abc import Iterable, Iterator, Mapping, Sequence
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.compute as pc

from spicy_docs.sources._epa import _open as open_epa_source, has_contact, identifier
from spicy_docs.sources.source_catalog import epa_readers
from spicy_regs.epa_catalog import DERIVED, FAMILIES, IDENTITY, SCHEMES, SOURCES
from spicy_regs.parquet_layout import BufferedParquetWriter, statistics_columns
from spicy_regs.parquet_rows import write_rows
from spicy_regs.schemas.epa import SCHEMAS
from spicy_regs.transforms.build_geo_crosswalks import validate_county_fips_2020
from spicy_regs.transforms.usda_parquet import (
    DDK_LARGE_TABLE_MAX_BLOCK_BYTES,
    DDK_LARGE_TABLE_RG_MAX_BYTES,
    DDK_LARGE_TABLE_RG_ROWS,
    DDK_MAX_FOOTER_BYTES,
    DEFAULT_DUCKDB_MEMORY_LIMIT,
    SPICYDASH_MAX_BLOCK_BYTES,
    verify_source_blocks_layout,
)

Row = dict[str, Any]
_PROGRAM = {"epa_ghgrp_facilities": "E-GGRT", "epa_campd_emissions": "CAMDBS", "epa_echo_facilities": "NPDES"}
_CROPLAND = "cropland_total_acres"
# Multi-million-row EPA tables read via DDK key-indexes (not spicydash sourceBlocks) use 32K-row /
# 8 MiB row groups without page indexes so Parquet footers stay ~0.2-1.5 MiB instead of 12-67 MiB.
_LARGE_DDK_TABLES = frozenset(
    {
        "epa_frs_crosswalk",
        "epa_frs",
        "epa_echo_facilities",
        "epa_sdwis_violations",
        "epa_ucmr5_results",
    }
)


def _county(raw: str | None) -> str | None:
    # Census of Agriculture uses statistical areas in Alaska and Puerto Rico.
    if not raw or raw[:2] in {"02", "72"} or raw[2:] == "998":
        return None
    try:
        return validate_county_fips_2020(raw)
    except ValueError:
        return None


def _key_part(value: object) -> str:
    """Keep simple keys compact and encode all other bytes without losing case."""
    if value is None:
        return "!"
    text = str(value)
    # Neither the separator nor either reserved prefix can occur in a plain part.
    return text if re.fullmatch(r"[a-z0-9._-]*", text) else "~" + text.encode("utf-8").hex()


def _prepare(name: str, row: Row, digest: str) -> Row:
    if name.startswith("epa_sdwis_") and not re.fullmatch(r"(?:19|20)[0-9]{2}Q[1-4]", row["submission_quarter"]):
        raise ValueError("Missing or invalid reporting quarter")
    if name in _PROGRAM:
        row["pgm_sys_acronym"] = _PROGRAM[name]
    if "pwsid" in row:
        row["state_pwsid"] = row["pwsid"] if row["pwsid_scope"] == "state_or_territory" else None
    if name in {"epa_echo_cafo_permits", "epa_fifra_blt"}:
        row["county_fips_2020"] = _county(row["county_fips"])
    if name == "epa_rfs_sre":
        row.update(state_fips="00", metric_code=_CROPLAND)
    if name == "epa_fifra_blt":
        row["metric_code"] = _CROPLAND
    if name == "epa_ucmr5_results" and (
        row["below_mrl_not_zero"] != (row["result_ppt"] is None)
        or (row["result_ppt"] is not None and row["result_ppt"] < row["mrl_ppt"])
    ):
        raise ValueError("Invalid censored water result")
    if name == "epa_tsca_cdr":
        censored = row["production_volume_raw"].upper() == "CBI"
        if row["cbi_sentinel"] != censored or (censored and row["production_volume_lb"] is not None):
            raise ValueError("Invalid confidential volume")
    if name in {"epa_fifra_blt", "epa_fifra_ppls"} and row["epa_reg_no"]:
        if "-".join(row["epa_reg_no"].split("-")[:2]) != row["base_epa_reg_no"]:
            raise ValueError("Inconsistent distributor registration")
    if name not in DERIVED:
        row["source_sha256"] = digest
    for column, field in row.items():
        if field is None:
            continue
        if isinstance(field, float) and not math.isfinite(field):
            raise ValueError(f"Nonfinite measure in {name}.{column}")
        if column in SCHEMES:
            identifier(SCHEMES[column], field)
        elif isinstance(field, str) and has_contact(field):
            raise ValueError(f"Unexpected contact details in {name}.{column}")
    row["row_key"] = "|".join(_key_part(row[k]) for k in IDENTITY[name])
    if not row["row_key"] or set(row) != set(SCHEMAS[name].names):
        raise ValueError(f"Missing key or unexpected fields for {name}")
    return row


def _read(name: str, paths: Sequence[Path]) -> Iterator[Row]:
    read = epa_readers()[name]
    for path in paths:
        with open_epa_source(path) as stream:
            digest = hashlib.file_digest(stream, "sha256").hexdigest()
        seen = False
        for row in read(path):
            seen = True
            yield _prepare(name, row, digest)
        if not seen:
            raise ValueError(f"No observations for {name}")


def _derived(con: duckdb.DuckDBPyConnection, name: str) -> Iterator[Row]:
    sql = {
        "epa_frs": """
            SELECT pgm_sys_acronym, pgm_sys_id,
                   CASE WHEN count(*)=1 THEN min(registry_id) END AS registry_id,
                   count(*) AS registry_count
            FROM epa_frs_crosswalk GROUP BY pgm_sys_acronym, pgm_sys_id
        """,
        "epa_fifra_products": """
            SELECT base_epa_reg_no, bool_or(NOT is_distributor) AS primary_observed,
                   count(*) FILTER (WHERE is_distributor) AS distributor_count
            FROM epa_fifra_ppls GROUP BY base_epa_reg_no
        """,
    }[name]
    for batch in con.execute(sql).to_arrow_reader(batch_size=4096):
        for row in batch.to_pylist():
            yield _prepare(name, row, "")


def _permits(con: duckdb.DuckDBPyConnection, inputs: Sequence[Path], scratch: Path) -> Iterator[Row]:
    # Collapse interests only for the county lookup. Multiple facility counties
    # leave the permit geography unresolved, never multiple copies of a permit.
    name = "epa_echo_cafo_permits"
    path = write_rows(_read(name, inputs), scratch / "components.parquet", SCHEMAS[name])
    con.from_parquet(str(path)).create_view("components")
    reader = con.execute("""
        WITH locations AS (
            SELECT npdes_id, count(DISTINCT county_fips) AS n,
                   min(county_fips) AS county, min(county_code_raw) FILTER (WHERE county_fips IS NOT NULL) AS code
            FROM epa_echo_facilities GROUP BY npdes_id
        )
        SELECT c.*, l.n, l.county, l.code FROM components c LEFT JOIN locations l USING(npdes_id)
    """).to_arrow_reader(batch_size=4096)
    for batch in reader:
        for row in batch.to_pylist():
            count, county, code = row.pop("n"), row.pop("county"), row.pop("code")
            if count == 1:
                if row["county_fips"] and row["county_fips"] != county:
                    raise ValueError("Conflicting CAFO county evidence")
                row.update(
                    county_code_raw=row["county_code_raw"] or code, county_fips=county, county_fips_2020=_county(county)
                )
            elif count:
                row.update(county_code_raw=None, county_fips=None, county_fips_2020=None)
            yield row


def _stage(con: duckdb.DuckDBPyConnection, name: str, rows: Iterable[Row], scratch: Path) -> Path:
    schema = SCHEMAS[name]
    unsorted = write_rows(rows, scratch / "incoming.parquet", schema, batch_size=4096)
    is_large = name in _LARGE_DDK_TABLES
    rg_rows = DDK_LARGE_TABLE_RG_ROWS if is_large else 1_024
    rg_max_bytes = DDK_LARGE_TABLE_RG_MAX_BYTES if is_large else 100_000
    block_cap = DDK_LARGE_TABLE_MAX_BLOCK_BYTES if is_large else SPICYDASH_MAX_BLOCK_BYTES
    # DISTINCT removes only byte-equivalent observations in a single release.
    # Any remaining equal keys are conflicting claims, including across batches.
    reader = con.execute("SELECT DISTINCT * FROM read_parquet(?) ORDER BY row_key", [str(unsorted)]).to_arrow_reader(
        batch_size=rg_rows
    )
    staged = scratch / f"{name}.parquet"
    last = None
    with BufferedParquetWriter(
        staged,
        schema,
        compression="zstd",
        max_bytes=rg_max_bytes,
        write_statistics=statistics_columns(schema, required=("row_key",)),
        write_page_index=not is_large,
    ) as writer:
        for batch in reader:
            if batch.num_rows == 0:
                continue
            table = pa.Table.from_batches([batch]).cast(schema)
            keys = table["row_key"].combine_chunks()
            if (last is not None and keys[0].as_py() <= last) or pc.call_function(
                "any", [pc.call_function("less_equal", [keys.slice(1), keys.slice(0, len(keys) - 1)])]
            ).as_py():
                raise ValueError(f"Conflicting duplicate EPA identity in {name}")
            last = keys[-1].as_py()
            writer.write_table(table, row_group_size=rg_rows)
    if last is None:
        raise ValueError(f"No {name} observations")
    verify_source_blocks_layout(
        staged,
        "row_key",
        max_block_bytes=block_cap,
        max_footer_bytes=DDK_MAX_FOOTER_BYTES,
        require_lowercase=True,
    )
    con.from_parquet(str(staged)).create_view(name)
    return staged


def build_tables(family: str, inputs: Mapping[str, Sequence[Path]], output_dir: Path) -> dict[str, Path]:
    """Stage the whole family on one volume. Failed input or verification leaves earlier output intact."""
    if family not in SOURCES or set(inputs) != set(SOURCES[family]) or not all(inputs.values()):
        raise ValueError("Supply every required EPA input for one family")
    output_dir.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=output_dir) as work:
        scratch = Path(work)
        with duckdb.connect(
            config={
                "memory_limit": DEFAULT_DUCKDB_MEMORY_LIMIT,
                "temp_directory": str(scratch / "spill"),
                "threads": 2,
                "preserve_insertion_order": False,
            }
        ) as con:
            staged = []
            for name in FAMILIES[family]:
                if name in DERIVED:
                    rows = _derived(con, name)
                elif name == "epa_echo_cafo_permits":
                    rows = _permits(con, inputs[name], scratch)
                else:
                    rows = _read(name, inputs[name])
                staged.append(_stage(con, name, rows, scratch))
        return {p.name: p.replace(output_dir / p.name) for p in staged}
