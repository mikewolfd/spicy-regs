"""Publish only typed, de-duplicated USDA observations from retained releases."""

from __future__ import annotations

from collections.abc import Iterable, Iterator, Mapping
from decimal import Decimal
from hashlib import sha256
import json
import math
from pathlib import Path
import re
from typing import Any
from urllib.parse import quote

import pyarrow.parquet as pq

from spicy_regs.schemas.usda_wave4 import SCHEMAS
from spicy_regs.transforms.usda_parquet import STATE_FIPS_TO_INFO, write_duckdb_sorted_usda_table
from spicy_regs.usda_wave4_tables import IDENTITY

PAYMENTS = "usda_fsa_payments"
CRP = "usda_fsa_crp"
CAP = "usda_fsa_crp_cap"
Row = dict[str, Any]


def map_578_crops(rows: Iterable[Row], crosswalk: list[Row]) -> Iterator[Row]:
    """Match an edition-specific crosswalk exactly, preserving every unmapped stratum."""
    dimensions = ("program_year", "crop", "crop_type", "intended_use", "irrigation")
    codes: dict[tuple[Any, ...], str] = {}
    for entry in crosswalk:
        if not isinstance(entry, dict) or set(entry) != {*dimensions, "rma_commodity_code"}:
            raise ValueError("Incomplete FSA crop crosswalk")
        key = tuple(entry[d] for d in dimensions)
        code = entry["rma_commodity_code"]
        if not isinstance(code, str) or not re.fullmatch("[0-9]{4}", code) or key in codes:
            raise ValueError("Ambiguous FSA crop crosswalk or invalid commodity code")
        codes[key] = code
    for row in rows:
        code = codes.get(tuple(row[d] for d in dimensions))
        if code and row["rma_commodity_code"] not in (None, code):
            raise ValueError("FSA crop crosswalk contradicts the retained code")
        yield row if code is None else {**row, "rma_commodity_code": code}


def _payment(row: Mapping[str, Any]) -> None:
    """Check individual public cells after the reader has protected all margins."""
    state = row["state_fips"]
    county = row["county_fips"]
    amount = row["payment_usd"]
    if (
        not isinstance(state, str)
        or state not in STATE_FIPS_TO_INFO
        or state == "00"
        or not isinstance(county, str)
        or not re.fullmatch("[0-9]{5}", county)
        or county[:2] != state
        or county[2:] in {"000", "998", "999"}
        or (state == "09" and not re.fullmatch("09(?:00[13579]|01[135]|1[1-9]0)", county))
        or type(row["program_year"]) is not int
        or not 1900 <= row["program_year"] < 2100
        or row["fsa_program_code"]
        not in {
            "ARC-CO",
            "ARC-IC",
            "PLC",
            "DMC",
            "CRP",
            "LFP",
            "ELAP",
            "LIP",
            "NAP",
            "ERP",
            "ECAP",
            "MFP",
            "CFAP",
        }
        or not isinstance(row["payment_category"], str)
        or not re.fullmatch("[0-9]{2}|PAYMENT|REFUND|ADJUSTMENT|RENTAL|DISASTER|COST_SHARE", row["payment_category"])
        or type(row["recipient_count"]) is not int
        or row["recipient_count"] < 11
        # Signed transactions net privately. Never flip a negative balance
        # or round a fraction of a cent to fit the public decimal(20, 2).
        or not isinstance(amount, Decimal)
        or not amount.is_finite()
        or not 0 <= amount < 10**18
        or amount != amount.quantize(Decimal("0.01"))
    ):
        # Never publish a partial partition by silently skipping a bad cell.
        raise ValueError("Unsafe FSA payment cell")


def _validate(table: str, row: Row) -> None:
    if table == PAYMENTS:
        _payment(row)
    if table == "usda_nrcs_practices":
        from spicy_docs.sources.usda_nrcs_rca import practice_category

        if practice_category(row["practice_code"]) != row["practice_category"]:
            raise ValueError("Practice category disagrees with code")
    if table in {"usda_rd_community_facilities", "usda_rus_electric_awards"}:
        allocation = {
            "direct_loan": "loan_face_value_usd",
            "guaranteed_loan": "loan_face_value_usd",
            "grant": "grant_usd",
            "unallocated": "unallocated_obligation_usd",
        }
        amounts = {k for k in allocation.values() if row.get(k) is not None}
        if amounts != {allocation.get(row["instrument"])}:
            raise ValueError("Financing must have one amount matching its instrument")
        if table == "usda_rd_community_facilities" and row["aln"] != "10.766":
            raise ValueError("Wrong Community Facilities assistance listing")
    if table == "usda_rd_reconnect_pfsa":
        if row["tract_geoid"][:5] != row["county_fips"] or not row["overlap_area_m2"] > 0:
            raise ValueError("Invalid ReConnect service footprint")
    if table == "usda_fsa_578":
        code = row["rma_commodity_code"]
        if code is not None and not re.fullmatch("[0-9]{4}", code):
            raise ValueError("Invalid reviewed RMA commodity code")


def public_rows(table: str, rows: Iterable[Mapping[str, Any]], source_set_sha256: str) -> Iterator[Row]:
    """Form the natural key only from allowed fields, after disclosure checks."""
    if not re.fullmatch("[0-9a-f]{64}", source_set_sha256):
        raise ValueError("Unpinned source set")
    fields = tuple(SCHEMAS[table])[1:-1]
    for raw in rows:
        row = {field.name: raw[field.name] for field in fields}
        for field in fields:
            value = row[field.name]
            if value is None and not field.nullable:
                raise ValueError(f"Missing {table}.{field.name}")
            if isinstance(value, float) and not math.isfinite(value):
                raise ValueError(f"Invalid {table}.{field.name}")
        _validate(table, row)
        identity = [row[name] for name in IDENTITY[table]]
        prefix = quote(str(identity[0]), safe="").lower()
        digest = sha256(json.dumps(identity, separators=(",", ":")).encode()).hexdigest()
        yield {"record_key": f"{prefix}:{digest}", **row, "source_set_sha256": source_set_sha256}


def cap_rows(crp: Path) -> Iterator[Row]:
    """Collapse repeated county stocks, rejecting inconsistent copies via the writer."""
    for batch in pq.ParquetFile(crp).iter_batches(batch_size=2048):
        for row in batch.to_pylist():
            if row["enrolled_acres"] is None and row["cropland_acres"] is None:
                continue
            yield {field: row[field] for field in SCHEMAS[CAP].names[1:-1]}


def write_table(table: str, rows: Iterable[Mapping[str, Any]], digest: str, output: Path) -> Path:
    """Verify the complete sorted stage before replacing a prior table."""
    return write_duckdb_sorted_usda_table(
        public_rows(table, rows, digest),
        output / f"{table}.parquet",
        SCHEMAS[table],
        key_column="record_key",
        batch_size=400,
        max_bytes=112_000,
        unique_keys=True,
    )
