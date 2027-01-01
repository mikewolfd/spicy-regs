"""Build deterministic Parquet tables for USDA FNS/FNA SNAP monthly, SNAP retailers, and CACFP/SFSP eligibility."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
import re
from typing import Any

import pyarrow as pa
from spicy_docs.sources.usda_fns import (
    agency_slug_for_date,
    iter_snap_workbook,
    iter_snap_zip,
    normalize_cacfp_sfsp_record,
    normalize_snap_retailer_record,
)

from spicy_regs.transforms.usda_parquet import (
    STATE_ABBR_TO_FIPS,
    STATE_FIPS_TO_INFO,
    STATE_NAME_TO_FIPS,
    write_sorted_usda_table,
)

FAMILY = "usda-fns-nutrition"

SNAP_MONTHLY_TABLE = "usda_fns_snap_state_monthly"
SNAP_RETAILERS_TABLE = "usda_fns_snap_retailers"
CACFP_SFSP_TABLE = "usda_fns_cacfp_sfsp_eligibility"

FNS_FR_AGENCY_ID = 200
FNA_FR_AGENCY_ID = 625

USDA_FNS_SNAP_STATE_MONTHLY_SCHEMA = pa.schema([
    pa.field("state_fips", pa.string(), nullable=False),
    pa.field("state_abbr", pa.string(), nullable=False),
    pa.field("state_name", pa.string(), nullable=False),
    pa.field("fns_region", pa.string(), nullable=True),
    pa.field("fiscal_year", pa.int16(), nullable=False),
    pa.field("calendar_year", pa.int16(), nullable=False),
    pa.field("calendar_month", pa.int16(), nullable=False),
    pa.field("report_month_date", pa.date32(), nullable=False),
    pa.field("program_status", pa.string(), nullable=False),
    pa.field("households_participating", pa.int64(), nullable=True),
    pa.field("persons_participating", pa.int64(), nullable=True),
    pa.field("benefits_cost_usd", pa.decimal128(18, 2), nullable=True),
    pa.field("cost_per_household_usd", pa.decimal128(12, 2), nullable=True),
    pa.field("cost_per_person_usd", pa.decimal128(12, 2), nullable=True),
    pa.field("agency_slug", pa.string(), nullable=False),
    pa.field("fr_agency_id", pa.int32(), nullable=False),
    pa.field("observed_date", pa.date32(), nullable=False),
    pa.field("source_workbook_name", pa.string(), nullable=False),
    pa.field("source_archive_sha256", pa.string(), nullable=False),
])

USDA_FNS_SNAP_RETAILERS_SCHEMA = pa.schema([
    pa.field("county_fips", pa.string(), nullable=False),
    pa.field("record_id", pa.string(), nullable=False),
    pa.field("snapshot_date", pa.date32(), nullable=False),
    pa.field("state_fips", pa.string(), nullable=False),
    pa.field("state_abbr", pa.string(), nullable=False),
    pa.field("county_name", pa.string(), nullable=True),
    pa.field("city", pa.string(), nullable=True),
    pa.field("zip5", pa.string(), nullable=True),
    pa.field("zip4", pa.string(), nullable=True),
    pa.field("store_name", pa.string(), nullable=False),
    pa.field("street_address", pa.string(), nullable=True),
    pa.field("additional_address", pa.string(), nullable=True),
    pa.field("store_type_raw", pa.string(), nullable=False),
    pa.field("store_type_group", pa.string(), nullable=False),
    pa.field("authorization_date", pa.date32(), nullable=True),
    pa.field("end_date", pa.date32(), nullable=True),
    pa.field("latitude", pa.float64(), nullable=True),
    pa.field("longitude", pa.float64(), nullable=True),
    pa.field("agency_slug", pa.string(), nullable=False),
    pa.field("fr_agency_id", pa.int32(), nullable=False),
    pa.field("observed_date", pa.date32(), nullable=False),
    pa.field("source_sha256", pa.string(), nullable=False),
])

USDA_FNS_CACFP_SFSP_ELIGIBILITY_SCHEMA = pa.schema([
    pa.field("block_group_fips", pa.string(), nullable=False),
    pa.field("fiscal_year", pa.int16(), nullable=False),
    pa.field("state_fips", pa.string(), nullable=False),
    pa.field("county_fips", pa.string(), nullable=True),
    pa.field("tract_fips", pa.string(), nullable=True),
    pa.field("is_area_eligible", pa.bool_(), nullable=True),
    pa.field("eligible_status_raw", pa.string(), nullable=True),
    pa.field("pct_eligible_children", pa.float64(), nullable=True),
    pa.field("upstream_erratum_flag", pa.bool_(), nullable=False),
    pa.field("upstream_erratum_reason", pa.string(), nullable=True),
    pa.field("agency_slug", pa.string(), nullable=False),
    pa.field("fr_agency_id", pa.int32(), nullable=False),
    pa.field("observed_date", pa.date32(), nullable=False),
    pa.field("source_sha256", pa.string(), nullable=False),
])

SCHEMAS: dict[str, pa.Schema] = {
    CACFP_SFSP_TABLE: USDA_FNS_CACFP_SFSP_ELIGIBILITY_SCHEMA,
    SNAP_RETAILERS_TABLE: USDA_FNS_SNAP_RETAILERS_SCHEMA,
    SNAP_MONTHLY_TABLE: USDA_FNS_SNAP_STATE_MONTHLY_SCHEMA,
}

_DECIMAL_2 = Decimal("0.01")
_TRUNCATING_COUNTIES = frozenset({"lower connecticut river valley planning reg"})


def fns_agency_lineage(observed: date | datetime | str) -> tuple[str, int]:
    """Return RefSpec date-scoped ``(agency_slug, fr_agency_id)`` across the 2026-06-24 FNS -> FNA transition."""
    slug = agency_slug_for_date(observed)
    return slug, (FNS_FR_AGENCY_ID if slug == "fns" else FNA_FR_AGENCY_ID)


def _coerce_date(value: Any, *, fallback: date | None = None) -> date | None:
    if value is None:
        return fallback
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        # ArcGIS epoch milliseconds.
        seconds = float(value) / 1000.0 if abs(float(value)) > 1e11 else float(value)
        return datetime.fromtimestamp(seconds, tz=UTC).date()
    text = str(value).strip()
    if not text:
        return fallback
    for fmt in ("%Y-%m-%d", "%m/%d/%Y", "%Y/%m/%d"):
        try:
            return datetime.strptime(text, fmt).date()
        except ValueError:
            continue
    try:
        return datetime.fromisoformat(text).date()
    except ValueError:
        return fallback


def _q2(value: Decimal | None) -> Decimal | None:
    return value.quantize(_DECIMAL_2) if value is not None else None


def _as_int_count(value: Decimal | int | float | None) -> int | None:
    if value is None:
        return None
    return int(round(value))


def _resolve_jurisdiction(jurisdiction: str) -> tuple[str, str, str]:
    clean = re.sub(r"\s+", " ", jurisdiction).strip()
    low = clean.casefold()
    # Strip trailing footnote markers such as "Puerto Rico 1/" or "Guam /2".
    stripped = re.sub(r"\s+(?:[0-9]+/|/[0-9]+)$", "", low).strip()
    fips = STATE_NAME_TO_FIPS.get(stripped)
    if fips is None and len(stripped) == 2:
        fips = STATE_ABBR_TO_FIPS.get(stripped.upper())
    if fips is None:
        raise ValueError(f"Unrecognized USDA FNS SNAP jurisdiction: {jurisdiction!r}")
    abbr, canonical_name = STATE_FIPS_TO_INFO[fips]
    return fips, abbr, canonical_name


def _classify_store_type_group(store_type_raw: str) -> str:
    low = store_type_raw.strip().casefold()
    if "convenience" in low:
        return "convenience"
    if "combination" in low or "dollar" in low:
        return "dollar_combo_other"
    if "super store" in low or "superstore" in low:
        return "super_store"
    if "supermarket" in low:
        return "supermarket"
    if "grocery" in low:
        return "grocery"
    if "farmers" in low or "direct marketing" in low:
        return "farmers_market"
    return "specialty_other"


def transform_snap_state_monthly(
    records: Iterable[Mapping[str, Any]],
    *,
    source_archive_sha256: str,
    observed_date: date | None = None,
) -> list[dict[str, Any]]:
    """Transform ``spicy_docs.sources.usda_fns`` SNAP monthly records into typed schema rows."""
    by_key: dict[tuple[str, int, int, int], dict[str, Any]] = {}
    for rec in records:
        kind = str(rec.get("record_kind") or "")
        if kind not in ("state_monthly", "national_monthly"):
            continue
        cal_year = rec.get("year")
        cal_month = rec.get("month")
        fiscal_year = rec.get("fiscal_year")
        if cal_year is None or cal_month is None:
            continue
        cal_year_i = int(cal_year)
        cal_month_i = int(cal_month)
        if fiscal_year is None:
            fiscal_year_i = cal_year_i + 1 if cal_month_i >= 10 else cal_year_i
        else:
            fiscal_year_i = int(fiscal_year)

        state_fips, state_abbr, state_name = _resolve_jurisdiction(str(rec["jurisdiction"]))
        report_month = date(cal_year_i, cal_month_i, 1)
        obs = observed_date or _coerce_date(rec.get("report_date"), fallback=report_month) or report_month
        agency_slug, fr_agency_id = fns_agency_lineage(obs)

        nap = bool(rec.get("nap_block_grant"))
        hh = _as_int_count(rec.get("households"))
        persons = _as_int_count(rec.get("persons"))
        cost = _q2(rec.get("benefit_cost"))
        if nap:
            status = "not_applicable_nap_block_grant"
        elif hh is not None or persons is not None or cost is not None:
            status = "snap_active"
        else:
            status = "missing"

        fns_region = rec.get("fns_region")
        row = {
            "state_fips": state_fips,
            "state_abbr": state_abbr,
            "state_name": state_name,
            "fns_region": str(fns_region).strip() if fns_region else None,
            "fiscal_year": fiscal_year_i,
            "calendar_year": cal_year_i,
            "calendar_month": cal_month_i,
            "report_month_date": report_month,
            "program_status": status,
            "households_participating": hh,
            "persons_participating": persons,
            "benefits_cost_usd": cost,
            "cost_per_household_usd": _q2(rec.get("cost_per_household")),
            "cost_per_person_usd": _q2(rec.get("cost_per_person")),
            "agency_slug": agency_slug,
            "fr_agency_id": fr_agency_id,
            "observed_date": obs,
            "source_workbook_name": str(rec.get("workbook_name") or "").strip(),
            "source_archive_sha256": source_archive_sha256,
        }
        by_key[(state_fips, fiscal_year_i, cal_year_i, cal_month_i)] = row
    return list(by_key.values())


def transform_snap_retailers(
    raw_or_normalized_records: Iterable[Mapping[str, Any]],
    *,
    source_sha256: str,
    observed_date: date,
    snapshot_date: date | None = None,
    county_fips_lookup: Mapping[tuple[str, str], str] | None = None,
) -> list[dict[str, Any]]:
    """Transform FNS SNAP ArcGIS retailer records (raw ArcGIS attrs or reader-normalized dicts)."""
    snap = snapshot_date or observed_date
    agency_slug, fr_agency_id = fns_agency_lineage(observed_date)
    rows: list[dict[str, Any]] = []
    for raw in raw_or_normalized_records:
        if "Store_Name" in raw or "Record_ID" in raw or "Additonal_Address" in raw:
            rec = normalize_snap_retailer_record(raw, observed_at=observed_date)
            auth_raw = raw.get("Authorization_Date")
            end_raw = raw.get("End_Date")
            explicit_county_fips = raw.get("County_FIPS") or raw.get("county_fips")
        else:
            rec = dict(raw)
            auth_raw = rec.get("authorization_date")
            end_raw = rec.get("end_date")
            explicit_county_fips = rec.get("county_fips")

        state_abbr = str(rec.get("state_abbr") or "").strip().upper()
        state_fips = STATE_ABBR_TO_FIPS.get(state_abbr, "00")
        county_name = rec.get("county")
        county_fips = "00000"
        if explicit_county_fips is not None:
            digits = re.sub(r"[^0-9]", "", str(explicit_county_fips))
            if len(digits) == 5:
                county_fips = digits
        elif county_fips_lookup and state_abbr and county_name:
            found = county_fips_lookup.get((state_abbr, str(county_name).strip().casefold()))
            if found and len(found) == 5 and found.isdigit():
                county_fips = found

        raw_id = rec.get("record_id") if rec.get("record_id") is not None else rec.get("object_id")
        if raw_id is None:
            raise ValueError(f"SNAP retailer record missing record_id/object_id: {rec!r}")
        record_id = str(raw_id).strip().lower()
        store_type_raw = str(rec.get("store_type") or "Unknown").strip()
        rows.append({
            "county_fips": county_fips,
            "record_id": record_id,
            "snapshot_date": snap,
            "state_fips": state_fips,
            "state_abbr": state_abbr,
            "county_name": county_name,
            "city": rec.get("city"),
            "zip5": rec.get("zip_code"),
            "zip4": rec.get("zip4"),
            "store_name": str(rec.get("store_name") or "").strip(),
            "street_address": rec.get("store_street_address"),
            "additional_address": rec.get("additional_address"),
            "store_type_raw": store_type_raw,
            "store_type_group": _classify_store_type_group(store_type_raw),
            "authorization_date": _coerce_date(auth_raw),
            "end_date": _coerce_date(end_raw),
            "latitude": rec.get("latitude"),
            "longitude": rec.get("longitude"),
            "agency_slug": agency_slug,
            "fr_agency_id": fr_agency_id,
            "observed_date": observed_date,
            "source_sha256": source_sha256,
        })
    return rows


def _parse_elig_bool(raw: str | None) -> bool | None:
    if not raw:
        return None
    low = raw.strip().casefold()
    if low in ("eligible", "yes", "y", "1", "true", "e"):
        return True
    if low in ("not eligible", "ineligible", "no", "n", "0", "false", "ne"):
        return False
    return None


def transform_cacfp_sfsp_eligibility(
    raw_or_normalized_records: Iterable[Mapping[str, Any]],
    *,
    fiscal_year: int,
    source_sha256: str,
    observed_date: date,
) -> list[dict[str, Any]]:
    """Transform FNS CACFP/SFSP block-group eligibility records with FY27 truncation erratum flagging."""
    agency_slug, fr_agency_id = fns_agency_lineage(observed_date)
    rows: list[dict[str, Any]] = []
    for raw in raw_or_normalized_records:
        if "GEOID" in raw or "STATEFP" in raw or "ELIGFY25" in raw or "ELIGFY27" in raw:
            rec = normalize_cacfp_sfsp_record(raw, observed_at=observed_date)
            raw_elig = (
                raw.get("ELIGFY27")
                or raw.get("ELIGFY26")
                or raw.get("ELIGFY25")
                or raw.get("BGELIGFY27")
                or raw.get("BGELIGFY25")
                or rec.get("elig_fy25")
            )
        else:
            rec = dict(raw)
            raw_elig = rec.get("elig_fy25") or rec.get("bg_elig_fy25")

        bg_raw = str(rec.get("block_group_geoid") or "").strip()
        bg_digits = re.sub(r"[^0-9]", "", bg_raw)
        if not bg_digits or len(bg_digits) > 12:
            raise ValueError(f"Invalid CACFP/SFSP block_group_geoid: {bg_raw!r}")
        bg_was_short = len(bg_digits) < 12
        block_group_fips = bg_digits.zfill(12)

        state_fips = str(rec.get("state_fips") or block_group_fips[:2]).strip().zfill(2)
        county_fips_raw = rec.get("county_fips") or block_group_fips[:5]
        tract_fips_raw = rec.get("tract_fips") or block_group_fips[:11]
        raw_county_label = str(rec.get("raw_county") or rec.get("county") or "").strip()

        erratum_reasons: list[str] = []
        if bg_was_short and not bg_raw.isdigit():
            erratum_reasons.append(f"non-12-digit block group identifier {bg_raw!r}")
        if county_fips_raw and county_fips_raw != block_group_fips[:5]:
            erratum_reasons.append(
                f"county_fips {county_fips_raw!r} disagrees with block_group_fips prefix {block_group_fips[:5]!r}"
            )
        if raw_county_label.casefold() in _TRUNCATING_COUNTIES or bool(rec.get("county_name_truncation_repaired")):
            if fiscal_year >= 2027 or county_fips_raw == "09130":
                erratum_reasons.append(
                    f"FY{fiscal_year} upstream county truncation erratum ({raw_county_label!r}, county {county_fips_raw!r})"
                )
        if fiscal_year >= 2027 and len(bg_raw) < 12:
            erratum_reasons.append(f"FY{fiscal_year} truncated block_group_geoid {bg_raw!r}")

        erratum_flag = bool(erratum_reasons)
        county_fips = None if erratum_flag else county_fips_raw
        tract_fips = None if erratum_flag else tract_fips_raw
        elig_str = str(raw_elig).strip() if raw_elig is not None else None

        rows.append({
            "block_group_fips": block_group_fips,
            "fiscal_year": fiscal_year,
            "state_fips": state_fips,
            "county_fips": county_fips,
            "tract_fips": tract_fips,
            "is_area_eligible": _parse_elig_bool(elig_str),
            "eligible_status_raw": elig_str,
            "pct_eligible_children": rec.get("bg_pct_18"),
            "upstream_erratum_flag": erratum_flag,
            "upstream_erratum_reason": "; ".join(erratum_reasons) if erratum_reasons else None,
            "agency_slug": agency_slug,
            "fr_agency_id": fr_agency_id,
            "observed_date": observed_date,
            "source_sha256": source_sha256,
        })
    return rows


def build_usda_fns_nutrition(
    *,
    snap_zip_source: tuple[Path | bytes, str] | None = None,
    snap_workbook_sources: Iterable[tuple[bytes, str, str]] = (),
    retailer_records: Iterable[Mapping[str, Any]] = (),
    retailers_source_sha256: str = "",
    cacfp_records: Iterable[Mapping[str, Any]] = (),
    cacfp_fiscal_year: int = 2025,
    cacfp_source_sha256: str = "",
    observed_date: date = date(2026, 6, 23),
    snapshot_date: date | None = None,
    county_fips_lookup: Mapping[tuple[str, str], str] | None = None,
    output_dir: Path,
) -> tuple[Path, Path, Path]:
    """Build all 3 FNS/FNA SNAP & nutrition Parquet tables in strict sourceBlocks layout."""
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    monthly_rows: list[dict[str, Any]] = []
    if snap_zip_source is not None:
        monthly_rows.extend(
            transform_snap_state_monthly(
                iter_snap_zip(
                    snap_zip_source[0],
                    observed_at=observed_date,
                    include_totals=False,
                    include_regional_subtotals=False,
                ),
                source_archive_sha256=snap_zip_source[1],
                observed_date=observed_date,
            )
        )
    for wb_bytes, wb_name, wb_sha in snap_workbook_sources:
        monthly_rows.extend(
            transform_snap_state_monthly(
                iter_snap_workbook(
                    wb_bytes,
                    filename=wb_name,
                    observed_at=observed_date,
                    include_totals=False,
                    include_regional_subtotals=False,
                ),
                source_archive_sha256=wb_sha,
                observed_date=observed_date,
            )
        )

    retailer_rows = transform_snap_retailers(
        retailer_records,
        source_sha256=retailers_source_sha256,
        observed_date=observed_date,
        snapshot_date=snapshot_date,
        county_fips_lookup=county_fips_lookup,
    )
    cacfp_rows = transform_cacfp_sfsp_eligibility(
        cacfp_records,
        fiscal_year=cacfp_fiscal_year,
        source_sha256=cacfp_source_sha256,
        observed_date=observed_date,
    )

    p_cacfp = write_sorted_usda_table(
        cacfp_rows,
        output_dir / f"{CACFP_SFSP_TABLE}.parquet",
        USDA_FNS_CACFP_SFSP_ELIGIBILITY_SCHEMA,
        key_column="block_group_fips",
        secondary_sort=("fiscal_year",),
        batch_size=1_500,
        max_bytes=256 * 1024,
    )
    p_retailers = write_sorted_usda_table(
        retailer_rows,
        output_dir / f"{SNAP_RETAILERS_TABLE}.parquet",
        USDA_FNS_SNAP_RETAILERS_SCHEMA,
        key_column="county_fips",
        secondary_sort=("store_type_group", "record_id"),
        batch_size=1_000,
        max_bytes=256 * 1024,
    )
    p_monthly = write_sorted_usda_table(
        monthly_rows,
        output_dir / f"{SNAP_MONTHLY_TABLE}.parquet",
        USDA_FNS_SNAP_STATE_MONTHLY_SCHEMA,
        key_column="state_fips",
        secondary_sort=("fiscal_year", "calendar_year", "calendar_month"),
        batch_size=1_000,
        max_bytes=256 * 1024,
    )
    return (p_cacfp, p_retailers, p_monthly)
