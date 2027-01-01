"""Build deterministic Parquet tables for USDA FNS/FNA SNAP monthly, SNAP retailers, and CACFP/SFSP eligibility."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable, Mapping
import csv
from datetime import UTC, date, datetime
from decimal import Decimal
import json
from pathlib import Path
import re
from typing import Any
import unicodedata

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
_FY_WORKBOOK_RE = re.compile(r"FY([0-9]{2,4})", re.IGNORECASE)
_COUNTY_SUFFIX_RE = re.compile(
    r"\s+(?:city and borough|planning region|planning reg|census area|municipality|municipio|borough|parish|county)$"
)


def fns_agency_lineage(effective_date: date | datetime | str) -> tuple[str, int]:
    """Return RefSpec date-scoped ``(agency_slug, fr_agency_id)`` across the 2026-06-24 FNS -> FNA transition."""
    slug = agency_slug_for_date(effective_date)
    return slug, (FNS_FR_AGENCY_ID if slug == "fns" else FNA_FR_AGENCY_ID)


def _workbook_fiscal_year_rank(workbook_name: str, fallback_fy: int | None = None) -> tuple[int, str]:
    """Order workbooks chronologically by parsed 4-digit FY so FY26 always outranks FY99."""
    match = _FY_WORKBOOK_RE.search(workbook_name)
    if match:
        raw = int(match.group(1))
        fy = raw if raw >= 1900 else (1900 + raw if raw >= 69 else 2000 + raw)
        return (fy, workbook_name)
    return (fallback_fy or 0, workbook_name)


def normalize_county_name(name: str) -> str:
    """Normalize a county/equivalent display name for deterministic matching."""
    norm = unicodedata.normalize("NFKC", name).casefold()
    norm = re.sub(r"[.,'’\"-]+", " ", norm)
    return re.sub(r"\s+", " ", norm).strip()


def _strip_county_suffix(norm_name: str) -> str:
    return _COUNTY_SUFFIX_RE.sub("", norm_name).strip()


def build_county_fips_lookup(
    entries: Iterable[tuple[str, str, str]],
) -> dict[tuple[str, str], str]:
    """Build ``{(state_abbr, normalized_county_name): fips5}`` with unambiguous suffix-stripped aliases.

    Preserves exact names (e.g., ``baltimore city`` vs ``baltimore county``) and only adds a
    suffix-stripped base alias (e.g., ``polk`` from ``polk county``) when it maps to a single
    unique 5-digit FIPS within that state.
    """
    exact: dict[tuple[str, str], str] = {}
    base_candidates: dict[tuple[str, str], set[str]] = defaultdict(set)

    for state_abbr, county_name, fips in entries:
        st = state_abbr.strip().upper()
        fips_digits = re.sub(r"[^0-9]", "", fips)
        if len(st) != 2 or len(fips_digits) != 5:
            continue
        norm = normalize_county_name(county_name)
        if not norm:
            continue
        exact[(st, norm)] = fips_digits
        base = _strip_county_suffix(norm)
        if base and base != norm:
            base_candidates[(st, base)].add(fips_digits)

    result = dict(exact)
    for key, fips_set in base_candidates.items():
        if key not in result and len(fips_set) == 1:
            result[key] = next(iter(fips_set))
    return result


def build_county_fips_lookup_from_cacfp(
    records: Iterable[Mapping[str, Any]],
) -> dict[tuple[str, str], str]:
    """Derive a deterministic ``(state_abbr, county_name) -> county_fips`` lookup from CACFP ArcGIS features."""
    pairs: list[tuple[str, str, str]] = []
    for raw in records:
        state_fips_raw = str(raw.get("STATEFP") or raw.get("STFIPS2") or raw.get("state_fips") or "").strip()
        county_fp_raw = str(raw.get("COUNTYFP") or raw.get("CTYFIPS") or raw.get("county_code") or "").strip()
        explicit_fips = str(raw.get("county_fips") or "").strip()
        if explicit_fips.isdigit() and len(explicit_fips) == 5:
            county_fips = explicit_fips
            state_fips = explicit_fips[:2]
        elif state_fips_raw.isdigit() and county_fp_raw.isdigit():
            state_fips = state_fips_raw.zfill(2)
            county_fips = f"{state_fips}{county_fp_raw.zfill(3)}"
        else:
            continue

        state_info = STATE_FIPS_TO_INFO.get(state_fips)
        if state_info is None:
            continue
        state_abbr = state_info[0]
        county_label = str(raw.get("County") or raw.get("county") or "").strip()
        if not county_label:
            continue
        pairs.append((state_abbr, county_label, county_fips))
    return build_county_fips_lookup(pairs)


def load_county_fips_map(path: Path) -> dict[tuple[str, str], str]:
    """Load a county lookup map from JSON or CSV (including ERS County Typology CSVs)."""
    path = Path(path)
    entries: list[tuple[str, str, str]] = []
    if path.suffix.lower() == ".json":
        payload = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(payload, dict):
            raise ValueError(f"County FIPS map JSON must be an object: {path.name}")
        for key, val in payload.items():
            if isinstance(val, dict):
                for cname, fips in val.items():
                    entries.append((str(key), str(cname), str(fips)))
            elif "|" in str(key):
                st, cname = str(key).split("|", 1)
                entries.append((st, cname, str(val)))
        return build_county_fips_lookup(entries)

    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        for row in reader:
            lowered = {(k or "").strip().casefold(): (v or "").strip() for k, v in row.items()}
            st = lowered.get("state_abbr") or lowered.get("state") or ""
            cname = lowered.get("county_name") or lowered.get("county") or ""
            fips = lowered.get("county_fips") or lowered.get("fipstxt") or lowered.get("county_fips_2022") or ""
            if st and cname and fips:
                entries.append((st, cname, fips))
    return build_county_fips_lookup(entries)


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
    """Transform ``spicy_docs.sources.usda_fns`` SNAP monthly records into typed schema rows.

    Agency lineage (``agency_slug``, ``fr_agency_id``) is governed strictly by ``report_month_date``
    (never by scrape ``observed_date``) so historical pre-2026-06-24 SNAP months always preserve
    ``("fns", 200)`` while months on/after 2026-06-24 transition to ``("fna", 625)``. Overlapping
    months across workbooks prefer the newer parsed 4-digit fiscal-year workbook deterministically.
    """
    by_key: dict[tuple[str, int, int, int], tuple[tuple[int, str], dict[str, Any]]] = {}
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
        # Drive historical monthly agency lineage from report_month_date, never scrape observed_date.
        agency_slug, fr_agency_id = fns_agency_lineage(report_month)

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
        wb_name = str(rec.get("workbook_name") or "").strip()
        wb_rank = _workbook_fiscal_year_rank(wb_name, fallback_fy=fiscal_year_i)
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
            "source_workbook_name": wb_name,
            "source_archive_sha256": str(rec.get("_source_archive_sha256") or source_archive_sha256),
        }
        key = (state_fips, fiscal_year_i, cal_year_i, cal_month_i)
        prev = by_key.get(key)
        if prev is None or wb_rank >= prev[0]:
            by_key[key] = (wb_rank, row)
    return [entry[1] for entry in by_key.values()]


def _lookup_retailer_county_fips(
    state_abbr: str,
    county_name: str | None,
    lookup: Mapping[tuple[str, str], str] | None,
) -> str:
    if not lookup or not state_abbr or not county_name:
        return "00000"
    norm = normalize_county_name(county_name)
    if not norm:
        return "00000"
    st = state_abbr.upper()
    for candidate in (norm, _strip_county_suffix(norm)):
        if not candidate:
            continue
        found = lookup.get((st, candidate))
        if found and len(found) == 5 and found.isdigit():
            return found
    return "00000"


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
    normalized_lookup = (
        {(st.strip().upper(), normalize_county_name(cname)): fips for (st, cname), fips in county_fips_lookup.items()}
        if county_fips_lookup
        else None
    )
    rows: list[dict[str, Any]] = []
    for raw in raw_or_normalized_records:
        if "Store_Name" in raw or "Record_ID" in raw or "Additonal_Address" in raw or "Authorization_Date" in raw:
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
        if county_fips == "00000":
            county_fips = _lookup_retailer_county_fips(state_abbr, county_name, normalized_lookup)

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
    """Transform FNS CACFP/SFSP block-group eligibility records with raw GEOID & FY27 truncation erratum checks."""
    agency_slug, fr_agency_id = fns_agency_lineage(observed_date)
    rows: list[dict[str, Any]] = []
    for raw in raw_or_normalized_records:
        # Inspect raw GEOID BEFORE normalize_cacfp_sfsp_record() pads it with zfill(12).
        raw_unpadded_geoid_val = raw.get("GEOID") if raw.get("GEOID") is not None else raw.get("GEOID_1")
        raw_unpadded_geoid = str(raw_unpadded_geoid_val).strip() if raw_unpadded_geoid_val is not None else None

        is_raw_arcgis = any(
            k in raw for k in ("GEOID", "GEOID_1", "STATEFP", "STFIPS2", "ELIGFY25", "ELIGFY26", "ELIGFY27")
        )
        if is_raw_arcgis:
            rec = normalize_cacfp_sfsp_record(raw, observed_at=observed_date)
            fy2 = f"{fiscal_year % 100:02d}"
            raw_elig = (
                raw.get(f"ELIGFY{fy2}")
                or raw.get(f"BGELIGFY{fy2}")
                or raw.get("ELIGFY27")
                or raw.get("ELIGFY26")
                or raw.get("ELIGFY25")
                or raw.get("BGELIGFY27")
                or raw.get("BGELIGFY26")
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
        block_group_fips = bg_digits.zfill(12)

        state_fips = str(rec.get("state_fips") or block_group_fips[:2]).strip().zfill(2)
        county_fips_raw = rec.get("county_fips") or block_group_fips[:5]
        tract_fips_raw = rec.get("tract_fips") or block_group_fips[:11]
        raw_county_label = str(rec.get("raw_county") or rec.get("county") or "").strip()

        erratum_reasons: list[str] = []
        raw_check = raw_unpadded_geoid if raw_unpadded_geoid is not None else bg_raw
        if not raw_check.isdigit():
            erratum_reasons.append(f"non-digit block group identifier {raw_check!r}")
        elif len(raw_check) < 11:
            erratum_reasons.append(f"truncated raw GEOID {raw_check!r} (length {len(raw_check)} < 11)")
        elif fiscal_year >= 2027 and len(raw_check) != 12:
            erratum_reasons.append(f"FY{fiscal_year} truncated raw GEOID {raw_check!r} (length {len(raw_check)} != 12)")

        if county_fips_raw and county_fips_raw != block_group_fips[:5]:
            erratum_reasons.append(
                f"county_fips {county_fips_raw!r} disagrees with block_group_fips prefix {block_group_fips[:5]!r}"
            )
        if raw_county_label.casefold() in _TRUNCATING_COUNTIES or bool(rec.get("county_name_truncation_repaired")):
            if fiscal_year >= 2027 or county_fips_raw == "09130":
                erratum_reasons.append(
                    f"FY{fiscal_year} upstream county truncation erratum ({raw_county_label!r}, county {county_fips_raw!r})"
                )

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

    raw_monthly: list[dict[str, Any]] = []
    archive_sha_for_monthly = ""
    if snap_zip_source is not None:
        archive_sha_for_monthly = snap_zip_source[1]
        raw_monthly.extend(
            iter_snap_zip(
                snap_zip_source[0],
                observed_at=observed_date,
                include_totals=False,
                include_regional_subtotals=False,
            )
        )
    # Sort standalone workbooks chronologically by parsed 4-digit FY (not alphabetical where FY99 > FY26).
    ordered_workbooks = sorted(snap_workbook_sources, key=lambda item: _workbook_fiscal_year_rank(item[1]))
    for wb_bytes, wb_name, wb_sha in ordered_workbooks:
        archive_sha_for_monthly = wb_sha
        for rec in iter_snap_workbook(
            wb_bytes,
            filename=wb_name,
            observed_at=observed_date,
            include_totals=False,
            include_regional_subtotals=False,
        ):
            rec_with_sha = dict(rec)
            rec_with_sha["_source_archive_sha256"] = wb_sha
            raw_monthly.append(rec_with_sha)

    monthly_rows = transform_snap_state_monthly(
        raw_monthly,
        source_archive_sha256=archive_sha_for_monthly,
        observed_date=observed_date,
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
