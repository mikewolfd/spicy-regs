"""Build deterministic Parquet tables for EPA TRI facilities and chemical releases.

Separates ``epa_tri_facilities`` (facility + parent-company metadata consumed by
downstream entity linking) from ``epa_tri_releases`` (chemical poundage kept
strictly inside ``spicy-regs`` and never exported into ``spicyentities``).
"""

from __future__ import annotations

import hashlib
import json
import math
from collections.abc import Iterable, Mapping
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

import pyarrow as pa

from spicy_regs.parquet_rows import write_rows

FACILITIES_TABLE = "epa_tri_facilities"
RELEASES_TABLE = "epa_tri_releases"

FACILITIES_SCHEMA = pa.schema(
    [
        ("facility_year_id", pa.string()),
        ("reporting_year", pa.int32()),
        ("tri_facility_id", pa.string()),
        ("frs_id", pa.string()),
        ("frs_status", pa.string()),
        ("facility_name", pa.string()),
        ("city", pa.string()),
        ("county", pa.string()),
        ("state", pa.string()),
        ("zip5", pa.string()),
        ("naics_primary", pa.string()),
        ("industry_sector", pa.string()),
        ("parent_company_name", pa.string()),
        ("standardized_parent_company_name", pa.string()),
        ("parent_company_db_num", pa.string()),
        ("source_locator_json", pa.string()),
    ]
)

RELEASES_SCHEMA = pa.schema(
    [
        ("release_record_id", pa.string()),
        ("reporting_year", pa.int32()),
        ("tri_facility_id", pa.string()),
        ("chemical_name", pa.string()),
        ("unit_of_measure", pa.string()),
        ("total_releases", pa.string()),
        ("onsite_releases", pa.string()),
        ("offsite_releases", pa.string()),
        ("total_releases_num", pa.float64()),
        ("onsite_releases_num", pa.float64()),
        ("offsite_releases_num", pa.float64()),
        ("total_releases_pounds", pa.float64()),
        ("onsite_releases_pounds", pa.float64()),
        ("offsite_releases_pounds", pa.float64()),
        ("source_csv_record", pa.int64()),
        ("source_locator_json", pa.string()),
    ]
)

_GRAMS_PER_POUND = Decimal("453.59237")

SCHEMAS = {
    FACILITIES_TABLE: FACILITIES_SCHEMA,
    RELEASES_TABLE: RELEASES_SCHEMA,
}


def _json_str(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _parse_release_decimal(value: Any) -> Decimal | None:
    """Parse finite EPA TRI release strings to Decimal, rejecting underscores and non-finite tokens."""
    if value is None:
        return None
    text = str(value).strip()
    if not text or "_" in text:
        return None
    cleaned = text.replace(",", "")
    try:
        dec = Decimal(cleaned)
    except InvalidOperation:
        return None
    if not dec.is_finite():
        return None
    return dec


def _parse_release_num(value: Any) -> float | None:
    """Parse finite EPA TRI release strings to float64 alongside the literal VARCHAR value."""
    dec = _parse_release_decimal(value)
    if dec is None:
        return None
    num = float(dec)
    if not math.isfinite(num):
        return None
    return 0.0 if num == 0.0 else num


def _parse_release_pounds(value: Any, unit: Any) -> float | None:
    """Normalize Pounds or Grams release strings to Pounds via Decimal division (unknown units -> None)."""
    dec = _parse_release_decimal(value)
    if dec is None or unit is None:
        return None
    unit_norm = str(unit).strip().lower()
    if unit_norm == "pounds":
        pounds = float(dec)
    elif unit_norm == "grams":
        pounds = float(dec / _GRAMS_PER_POUND)
    else:
        return None
    if not math.isfinite(pounds):
        return None
    return 0.0 if pounds == 0.0 else pounds


def _source_csv_record(locator: Mapping[str, Any]) -> int | None:
    raw = locator.get("csv_record")
    if isinstance(raw, int) and not isinstance(raw, bool) and raw >= 1:
        return raw
    return None


def build_epa_tri(records: Iterable[Mapping[str, Any]], output_dir: Path) -> tuple[Path, Path]:
    """Write deduplicated ``epa_tri_facilities`` and chemical ``epa_tri_releases`` Parquet tables."""
    from spicy_docs.sources.epa_tri import EPA_FRS_RE, EPA_TRI_FACILITY_RE

    facilities_by_key: dict[tuple[int, str], dict[str, Any]] = {}
    releases: list[dict[str, Any]] = []
    seen_releases: set[str] = set()

    for rec in records:
        year = int(rec["reporting_year"])
        tri_id = str(rec["tri_facility_id"])
        if EPA_TRI_FACILITY_RE.fullmatch(tri_id) is None:
            raise ValueError(f"Invalid EPA TRI facility ID in transform input: {tri_id!r}")
        frs_id = rec.get("frs_id")
        if frs_id is not None and EPA_FRS_RE.fullmatch(str(frs_id)) is None:
            raise ValueError(f"Invalid EPA FRS ID in transform input: {frs_id!r}")
        locator = rec.get("source_locator") or {}
        locator_json = _json_str(locator)

        fkey = (year, tri_id)
        if fkey not in facilities_by_key:
            facilities_by_key[fkey] = {
                "facility_year_id": f"{year}:{tri_id}",
                "reporting_year": year,
                "tri_facility_id": tri_id,
                "frs_id": frs_id,
                "frs_status": str(rec.get("frs_status") or ("valid" if frs_id else "absent")),
                "facility_name": str(rec["facility_name"]),
                "city": rec.get("city"),
                "county": rec.get("county"),
                "state": rec.get("state"),
                "zip5": rec.get("zip5"),
                "naics_primary": rec.get("naics_primary"),
                "industry_sector": rec.get("industry_sector"),
                "parent_company_name": rec.get("parent_company_name"),
                "standardized_parent_company_name": rec.get("standardized_parent_company_name"),
                "parent_company_db_num": rec.get("parent_company_db_num"),
                "source_locator_json": locator_json,
            }

        chem = rec.get("chemical_name")
        if chem:
            rel_id = (
                "tri-"
                + hashlib.sha256(
                    _json_str(
                        [year, tri_id, chem, rec.get("unit_of_measure"), rec.get("total_releases"), locator_json]
                    ).encode()
                ).hexdigest()[:16]
            )
            if rel_id not in seen_releases:
                seen_releases.add(rel_id)
                releases.append(
                    {
                        "release_record_id": rel_id,
                        "reporting_year": year,
                        "tri_facility_id": tri_id,
                        "chemical_name": str(chem),
                        "unit_of_measure": rec.get("unit_of_measure"),
                        "total_releases": rec.get("total_releases"),
                        "onsite_releases": rec.get("onsite_releases"),
                        "offsite_releases": rec.get("offsite_releases"),
                        "total_releases_num": _parse_release_num(rec.get("total_releases")),
                        "onsite_releases_num": _parse_release_num(rec.get("onsite_releases")),
                        "offsite_releases_num": _parse_release_num(rec.get("offsite_releases")),
                        "total_releases_pounds": _parse_release_pounds(
                            rec.get("total_releases"), rec.get("unit_of_measure")
                        ),
                        "onsite_releases_pounds": _parse_release_pounds(
                            rec.get("onsite_releases"), rec.get("unit_of_measure")
                        ),
                        "offsite_releases_pounds": _parse_release_pounds(
                            rec.get("offsite_releases"), rec.get("unit_of_measure")
                        ),
                        "source_csv_record": _source_csv_record(locator),
                        "source_locator_json": locator_json,
                    }
                )

    out_dir = Path(output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    fac_path = write_rows(
        sorted(facilities_by_key.values(), key=lambda r: r["facility_year_id"]),
        out_dir / f"{FACILITIES_TABLE}.parquet",
        FACILITIES_SCHEMA,
    )
    rel_path = write_rows(
        sorted(releases, key=lambda r: r["release_record_id"]),
        out_dir / f"{RELEASES_TABLE}.parquet",
        RELEASES_SCHEMA,
    )
    return fac_path, rel_path
