"""Parquet table builders for SEC FOIA Form ADV Part 1 Base and Schedule A/B."""

from __future__ import annotations

import json
import re
from collections.abc import Iterable
from datetime import date
from pathlib import Path
from typing import Any

import pyarrow as pa

from spicy_regs.parquet_rows import write_rows

FIRMS = "sec_adv_firms"
SCHEDULE_A = "sec_adv_schedule_a"
SCHEDULE_B = "sec_adv_schedule_b"

SCHEMAS: dict[str, pa.Schema] = {
    FIRMS: pa.schema(
        [
            ("crd_number", pa.string()),
            ("adv_file_number", pa.string()),
            ("adviser_type", pa.string()),
            ("legal_name", pa.string()),
            ("dba_name", pa.string()),
            ("cik", pa.string()),
            ("lei", pa.string()),
            ("city", pa.string()),
            ("state", pa.string()),
            ("country", pa.string()),
            ("filing_date", pa.string()),
            ("source_sha256", pa.string()),
            ("source_url", pa.string()),
            ("observed_at", pa.string()),
            ("source_locator_json", pa.string()),
        ]
    ),
    SCHEDULE_A: pa.schema(
        [
            ("crd_number", pa.string()),
            ("adv_file_number", pa.string()),
            ("adviser_type", pa.string()),
            ("owner_type_code", pa.string()),
            ("owner_org_name", pa.string()),
            ("owner_crd_number", pa.string()),
            ("owner_record_sha256", pa.string()),
            ("ownership_code_raw", pa.string()),
            ("ownership_range", pa.string()),
            ("ownership_min_pct", pa.decimal128(5, 2)),
            ("ownership_max_pct", pa.decimal128(5, 2)),
            ("title_or_status", pa.string()),
            ("acquired_date_raw", pa.string()),
            ("control_person", pa.bool_()),
            ("is_natural_person", pa.bool_()),
            ("audience", pa.string()),
            ("source_sha256", pa.string()),
            ("source_url", pa.string()),
            ("observed_at", pa.string()),
            ("source_locator_json", pa.string()),
        ]
    ),
    SCHEDULE_B: pa.schema(
        [
            ("crd_number", pa.string()),
            ("adv_file_number", pa.string()),
            ("adviser_type", pa.string()),
            ("owner_type_code", pa.string()),
            ("owner_org_name", pa.string()),
            ("owner_crd_number", pa.string()),
            ("owner_record_sha256", pa.string()),
            ("entity_owned_name", pa.string()),
            ("ownership_code_raw", pa.string()),
            ("ownership_range", pa.string()),
            ("ownership_min_pct", pa.decimal128(5, 2)),
            ("ownership_max_pct", pa.decimal128(5, 2)),
            ("title_or_status", pa.string()),
            ("acquired_date_raw", pa.string()),
            ("control_person", pa.bool_()),
            ("is_natural_person", pa.bool_()),
            ("audience", pa.string()),
            ("source_sha256", pa.string()),
            ("source_url", pa.string()),
            ("observed_at", pa.string()),
            ("source_locator_json", pa.string()),
        ]
    ),
}


# Do not turn a clock rejected by the SEC reader into a valid calendar day.
_MINUTES = r":[0-5]\d(?::[0-5]\d(?:\.\d+)?)?"
_CLOCK_12H = rf"(?:0?[1-9]|1[0-2]){_MINUTES}\s*(?:AM|PM)"
_CLOCK_24H = rf"(?:[01]?\d|2[0-3]){_MINUTES}(?:\s*(?:Z|[+-](?:[01]\d|2[0-3]):?[0-5]\d))?"
_TIME_SUFFIX = rf"(?:[T\s](?:{_CLOCK_12H}|{_CLOCK_24H}))?"
_ISO_DATE_PREFIX_RE = re.compile(rf"^(\d{{4}}-\d{{2}}-\d{{2}}){_TIME_SUFFIX}$", re.IGNORECASE)
_US_DATE_PREFIX_RE = re.compile(rf"^(\d{{1,2}})/(\d{{1,2}})/(\d{{4}}){_TIME_SUFFIX}$", re.IGNORECASE)


def _normalize_filing_date(raw: str | None) -> str | None:
    """Normalize parseable SEC Form ADV filing dates (ISO or ``M/D/YYYY``) to ``YYYY-MM-DD``.

    Blank values return ``None``. Unparseable non-empty strings are preserved verbatim
    (never silently discarded or coerced).
    """
    if raw is None:
        return None
    text = raw.strip()
    if not text:
        return None
    if match := _ISO_DATE_PREFIX_RE.fullmatch(text):
        try:
            return date.fromisoformat(match.group(1)).isoformat()
        except ValueError:
            return text
    if match := _US_DATE_PREFIX_RE.fullmatch(text):
        month, day, year = (int(part) for part in match.groups())
        try:
            return date(year, month, day).isoformat()
        except ValueError:
            return text
    return text


def _locator_json(archive_sha256: str, member_name: str, row_number: int, *, raw_filing_date: str | None = None) -> str:
    payload: dict[str, Any] = {"archive_sha256": archive_sha256, "member": member_name, "row": row_number}
    if raw_filing_date is not None:
        payload["raw_filing_date"] = raw_filing_date
    return json.dumps(payload, sort_keys=True, separators=(",", ":"))


def build_foia_adv_tables(
    *,
    base_zips: Iterable[tuple[Path, str, str, str]],
    schedule_ab_zips: Iterable[tuple[Path, str, str, str]],
    output_dir: Path,
) -> tuple[list[Path], dict[str, int]]:
    """Build ``sec_adv_firms``, ``sec_adv_schedule_a``, and ``sec_adv_schedule_b`` Parquet tables.

    Each input tuple is ``(zip_path, sha256, source_url, observed_at)``.
    Fails closed if any Schedule A/B archive omits Schedule A or Schedule B CSV members.
    Natural-person owners (``DE/FE/I == 'I'``) always carry ``owner_org_name=None``,
    ``owner_crd_number=None``, ``is_natural_person=True``, and
    ``audience='internal_evidence_only'``.
    """
    from spicy_docs.sources.sec_foia_adv import (
        iter_foia_adv_base,
        iter_foia_adv_schedule_a,
        iter_foia_adv_schedule_b,
    )

    out_root = Path(output_dir)
    out_root.mkdir(parents=True, exist_ok=True)
    firms_rows: list[dict[str, Any]] = []
    sched_a_rows: list[dict[str, Any]] = []
    sched_b_rows: list[dict[str, Any]] = []

    for zip_path, sha, url, observed_at in base_zips:
        for rec in iter_foia_adv_base(zip_path):
            # The reader supplies the SEC calendar day separately from the submitted text.
            # Keep our additional timestamp formats and preserve unparseable text verbatim.
            raw = rec.filing_date_raw
            filing_date = rec.filing_date or _normalize_filing_date(raw)
            firms_rows.append(
                {
                    "crd_number": rec.crd_number,
                    "adv_file_number": rec.adv_file_number,
                    "adviser_type": rec.adviser_type,
                    "legal_name": rec.legal_name,
                    "dba_name": rec.dba_name,
                    "cik": rec.cik,
                    "lei": rec.lei,
                    "city": rec.city,
                    "state": rec.state,
                    "country": rec.country,
                    "filing_date": filing_date,
                    "source_sha256": sha,
                    "source_url": url,
                    "observed_at": observed_at,
                    "source_locator_json": _locator_json(
                        sha, rec.member_name, rec.row_number, raw_filing_date=raw if raw != filing_date else None
                    ),
                }
            )

    for zip_path, sha, url, observed_at in schedule_ab_zips:
        for rec in iter_foia_adv_schedule_a(zip_path, require_schedule_b=True):
            is_indiv = rec.owner_type_code == "I"
            sched_a_rows.append(
                {
                    "crd_number": rec.crd_number,
                    "adv_file_number": rec.adv_file_number,
                    "adviser_type": rec.adviser_type,
                    "owner_type_code": rec.owner_type_code,
                    "owner_org_name": None if is_indiv else rec.owner_org_name,
                    "owner_crd_number": None if is_indiv else rec.owner_crd_number,
                    "owner_record_sha256": rec.owner_record_sha256,
                    "ownership_code_raw": rec.ownership_code_raw,
                    "ownership_range": rec.ownership_range,
                    "ownership_min_pct": rec.ownership_min_pct,
                    "ownership_max_pct": rec.ownership_max_pct,
                    "title_or_status": rec.title_or_status,
                    "acquired_date_raw": rec.acquired_date_raw,
                    "control_person": rec.control_person,
                    "is_natural_person": is_indiv,
                    "audience": "internal_evidence_only" if is_indiv else "publishable",
                    "source_sha256": sha,
                    "source_url": url,
                    "observed_at": observed_at,
                    "source_locator_json": _locator_json(sha, rec.member_name, rec.row_number),
                }
            )
        for rec in iter_foia_adv_schedule_b(zip_path, require_schedule_a=True):
            is_indiv = rec.owner_type_code == "I"
            sched_b_rows.append(
                {
                    "crd_number": rec.crd_number,
                    "adv_file_number": rec.adv_file_number,
                    "adviser_type": rec.adviser_type,
                    "owner_type_code": rec.owner_type_code,
                    "owner_org_name": None if is_indiv else rec.owner_org_name,
                    "owner_crd_number": None if is_indiv else rec.owner_crd_number,
                    "owner_record_sha256": rec.owner_record_sha256,
                    "entity_owned_name": rec.entity_owned_name,
                    "ownership_code_raw": rec.ownership_code_raw,
                    "ownership_range": rec.ownership_range,
                    "ownership_min_pct": rec.ownership_min_pct,
                    "ownership_max_pct": rec.ownership_max_pct,
                    "title_or_status": rec.title_or_status,
                    "acquired_date_raw": rec.acquired_date_raw,
                    "control_person": rec.control_person,
                    "is_natural_person": is_indiv,
                    "audience": "internal_evidence_only" if is_indiv else "publishable",
                    "source_sha256": sha,
                    "source_url": url,
                    "observed_at": observed_at,
                    "source_locator_json": _locator_json(sha, rec.member_name, rec.row_number),
                }
            )

    if not sched_a_rows or not sched_b_rows:
        raise ValueError("SEC FOIA ADV build requires non-empty Schedule A and Schedule B disclosures")

    rows_by_table = {
        FIRMS: sorted(
            firms_rows, key=lambda r: (r["crd_number"], r["adv_file_number"] or "", r["source_locator_json"])
        ),
        SCHEDULE_A: sorted(
            sched_a_rows, key=lambda r: (r["crd_number"], r["owner_type_code"], r["owner_record_sha256"])
        ),
        SCHEDULE_B: sorted(
            sched_b_rows, key=lambda r: (r["crd_number"], r["owner_type_code"], r["owner_record_sha256"])
        ),
    }

    written: list[Path] = []
    counts: dict[str, int] = {}
    for table_name, schema in SCHEMAS.items():
        path = out_root / f"{table_name}.parquet"
        write_rows(rows_by_table[table_name], path, schema)
        written.append(path)
        counts[table_name] = len(rows_by_table[table_name])
    return written, counts
