"""Map the IRS exempt organization roster's regional files into one row per organization with its source line.

Codes keep their leading zeros. Missing or invalid YYYYMM fields become NULL.
Amounts are whole US dollars, including explicit zeros. Where ``state`` is NULL
the IRS record is international and ``city`` holds the country name.
"""

from __future__ import annotations

import re
from collections.abc import Iterator
from datetime import date
from pathlib import Path
from typing import IO, Any

import pyarrow as pa

from spicy_regs.parquet_rows import write_rows
from spicy_regs.sources.irs_eo_bmf import REGIONS, RosterError, read_region

FAMILY = "irs-eo-bmf"
ORGANIZATIONS = "irs_eo_bmf"
REGION_FILES = "irs_eo_bmf_region_files"

#: Output column to source header, in source order. ``ein`` and ``name`` are required; the rest may be NULL.
TEXT_FIELDS = {
    "ein": "EIN",
    "name": "NAME",
    "in_care_of_name": "ICO",
    "street": "STREET",
    "city": "CITY",
    "state": "STATE",
    "zip_code": "ZIP",
    "group_exemption_number": "GROUP",
    "subsection_code": "SUBSECTION",
    "affiliation_code": "AFFILIATION",
    "classification_codes": "CLASSIFICATION",
    "ruling_month": "RULING",
    "deductibility_code": "DEDUCTIBILITY",
    "foundation_code": "FOUNDATION",
    "activity_codes": "ACTIVITY",
    "organization_code": "ORGANIZATION",
    "exempt_status_code": "STATUS",
    "tax_period": "TAX_PERIOD",
    "asset_code": "ASSET_CD",
    "income_code": "INCOME_CD",
    "filing_requirement_code": "FILING_REQ_CD",
    "pf_filing_requirement_code": "PF_FILING_REQ_CD",
    "accounting_period_month": "ACCT_PD",
    "ntee_code": "NTEE_CD",
    "sort_name": "SORT_NAME",
}
AMOUNT_FIELDS = {"asset_amount": "ASSET_AMT", "income_amount": "INCOME_AMT", "revenue_amount": "REVENUE_AMT"}
SCHEMAS = {
    ORGANIZATIONS: pa.schema(
        [
            ("snapshot_date", pa.date32()),
            *((name, pa.string()) for name in TEXT_FIELDS),
            *((name, pa.int64()) for name in AMOUNT_FIELDS),
            ("source_region", pa.string()),
            ("source_row_number", pa.int64()),
            ("source_url", pa.string()),
            ("source_sha256", pa.string()),
        ]
    ),
    REGION_FILES: pa.schema(
        [
            ("snapshot_date", pa.date32()),
            ("source_region", pa.string()),
            ("region_label", pa.string()),
            ("stated_states", pa.list_(pa.string())),
            ("source_url", pa.string()),
            ("source_sha256", pa.string()),
            ("byte_size", pa.int64()),
            ("observed_at", pa.string()),
            ("last_modified", pa.string()),
            ("records", pa.int64()),
            ("directory_url", pa.string()),
            ("directory_sha256", pa.string()),
            ("declared_record_count", pa.int64()),
            ("snapshot_record_count", pa.int64()),
            ("record_count_determination", pa.string()),
        ]
    ),
}

_EIN = re.compile(r"[0-9]{9}\Z")
_AMOUNT = re.compile(r"-?[0-9]+\Z")
_YEAR_MONTH = re.compile(r"(?!0000)[0-9]{4}(?:0[1-9]|1[0-2])")
_STATED = frozenset(code for states in REGIONS.values() if states for code in states)


def region_rows(stream: IO[bytes], region: str, capture: dict, snapshot_date: date) -> Iterator[dict]:
    """Yield one output row per record of ``region``; a row that breaks the reviewed shape refuses the file.

    A record in a stated region must carry one of that region's states, and the residual file must carry none
    of them, so the four files cannot overlap or trade records unnoticed.
    """
    stated = REGIONS[region]
    for line, fields in read_region(stream):
        if not _EIN.match(fields["EIN"]) or not fields["NAME"].strip():
            raise RosterError(f"{region} line {line} lacks a nine-digit EIN or a name")
        state = fields["STATE"]
        if (state not in stated) if stated is not None else (state in _STATED):
            raise RosterError(f"{region} line {line} carries state {state!r} outside the region's stated list")
        row: dict[str, Any] = {name: fields[header] or None for name, header in TEXT_FIELDS.items()}
        for name in ("ruling_month", "tax_period"):
            if row[name] and not _YEAR_MONTH.fullmatch(row[name]):
                row[name] = None
        for name, header in AMOUNT_FIELDS.items():
            raw = fields[header]
            if raw and not _AMOUNT.match(raw):
                raise RosterError(f"{region} line {line} {header} is not a whole-dollar amount")
            row[name] = int(raw) if raw else None
        row.update(
            snapshot_date=snapshot_date,
            source_region=region,
            source_row_number=line,
            source_url=capture["request_url"],
            source_sha256=capture["sha256"],
        )
        yield row


def write_organizations(rows: Iterator[dict], destination: Path) -> Path:
    destination.mkdir(parents=True, exist_ok=True)
    return write_rows(rows, destination / f"{ORGANIZATIONS}.parquet", SCHEMAS[ORGANIZATIONS], batch_size=50_000)


def write_region_files(rows: list[dict], destination: Path) -> Path:
    return write_rows(rows, destination / f"{REGION_FILES}.parquet", SCHEMAS[REGION_FILES])
