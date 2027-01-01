"""Build deterministic Parquet tables for USDA ERS geographic, poverty, SRAM, SNAP policy, and farm income context."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
import json
from pathlib import Path
from typing import Any

import pyarrow as pa
from spicy_docs.sources.usda_ers import (
    SNAP_POLICY_COVERAGE_END_YEARMONTH,
    iter_county_typology_2025,
    iter_farm_income,
    iter_far_zips_2020,
    iter_poverty_area_measures_2025,
    iter_ruca_tracts_2020,
    iter_ruca_zips_2020,
    iter_rucc_2023,
    iter_snap_policy_db,
    iter_sram_2025,
    iter_uic_2024,
)

from spicy_regs.transforms.usda_parquet import (
    CT_LEGACY_COUNTY_FIPS,
    CT_MODERN_PLANNING_REGION_FIPS,
    STATE_ABBR_TO_FIPS,
    STATE_FIPS_TO_INFO,
    write_sorted_usda_table,
)

FAMILY = "usda-ers-context"

RUCC_TABLE = "usda_ers_rucc_2023"
UIC_TABLE = "usda_ers_uic_2024"
COUNTY_TYPOLOGY_TABLE = "usda_ers_county_typology_2025"
RUCA_TRACTS_TABLE = "usda_ers_ruca_2020_tracts"
RUCA_ZIPS_TABLE = "usda_ers_ruca_2020_zips"
FAR_ZIPS_TABLE = "usda_ers_far_2020_zips"
POVERTY_AREA_TABLE = "usda_ers_poverty_area_2025"
SRAM_TABLE = "usda_ers_sram_2025"
SNAP_POLICY_TABLE = "usda_ers_snap_policy"
FARM_INCOME_TABLE = "usda_ers_farm_income"
# Review this cutoff when promoting a newer ERS Farm Income vintage.
FIRST_FORECAST_YEAR = 2025

_COUNTY_FIELDS = [
    pa.field("county_fips", pa.string(), nullable=False),
    pa.field("geo_vintage", pa.string(), nullable=False),
    pa.field("county_fips_2020", pa.string(), nullable=True),
    pa.field("county_fips_2022", pa.string(), nullable=True),
    pa.field("state_fips", pa.string(), nullable=False),
    pa.field("state_abbr", pa.string(), nullable=False),
    pa.field("county_name", pa.string(), nullable=False),
]


def _county_code_schema(code: str) -> pa.Schema:
    return pa.schema([
        *_COUNTY_FIELDS,
        pa.field("population_2020", pa.int64(), nullable=False),
        pa.field(code, pa.int16(), nullable=False),
        pa.field("description", pa.string(), nullable=False),
        pa.field("source_sha256", pa.string(), nullable=False),
    ])


USDA_ERS_RUCC_2023_SCHEMA = _county_code_schema("rucc_2023")
USDA_ERS_UIC_2024_SCHEMA = _county_code_schema("uic_2024")
USDA_ERS_COUNTY_TYPOLOGY_2025_SCHEMA = pa.schema([
    *_COUNTY_FIELDS,
    pa.field("attribute_code", pa.string(), nullable=False),
    pa.field("attribute_group", pa.string(), nullable=False),
    pa.field("value_num", pa.float64(), nullable=True),
    pa.field("value_raw", pa.string(), nullable=True),
    pa.field("value_sentinel", pa.string(), nullable=False),
    pa.field("source_sha256", pa.string(), nullable=False),
])

USDA_ERS_RUCA_2020_TRACTS_SCHEMA = pa.schema([
    pa.field("tract_fips_2020", pa.string(), nullable=False),
    pa.field("state_fips", pa.string(), nullable=False),
    pa.field("state_abbr", pa.string(), nullable=False),
    pa.field("county_fips_2020", pa.string(), nullable=True),
    pa.field("county_fips_2023", pa.string(), nullable=True),
    pa.field("county_name_2020", pa.string(), nullable=True),
    pa.field("county_name_2023", pa.string(), nullable=True),
    pa.field("primary_ruca", pa.int16(), nullable=True),
    pa.field("secondary_ruca", pa.float64(), nullable=True),
    pa.field("ruca_sentinel", pa.string(), nullable=False),
    pa.field("population_2020", pa.int64(), nullable=True),
    pa.field("land_area_sqmi", pa.float64(), nullable=True),
    pa.field("pop_density_per_sqmi", pa.float64(), nullable=True),
    pa.field("source_sha256", pa.string(), nullable=False),
])

USDA_ERS_RUCA_2020_ZIPS_SCHEMA = pa.schema([
    pa.field("zcta5", pa.string(), nullable=False),
    pa.field("state_abbr", pa.string(), nullable=False),
    pa.field("zip_type", pa.string(), nullable=True),
    pa.field("primary_ruca", pa.int16(), nullable=True),
    pa.field("secondary_ruca", pa.float64(), nullable=True),
    pa.field("ruca_sentinel", pa.string(), nullable=False),
    pa.field("population_2020", pa.int64(), nullable=True),
    pa.field("source_sha256", pa.string(), nullable=False),
])

USDA_ERS_FAR_2020_ZIPS_SCHEMA = pa.schema([
    pa.field("zcta5", pa.string(), nullable=False),
    pa.field("state_abbr", pa.string(), nullable=False),
    pa.field("far_level_1", pa.bool_(), nullable=False),
    pa.field("far_level_2", pa.bool_(), nullable=False),
    pa.field("far_level_3", pa.bool_(), nullable=False),
    pa.field("far_level_4", pa.bool_(), nullable=False),
    pa.field("highest_far_level", pa.int16(), nullable=False),
    pa.field("population_2020", pa.int64(), nullable=True),
    pa.field("source_sha256", pa.string(), nullable=False),
])

USDA_ERS_POVERTY_AREA_2025_SCHEMA = pa.schema([
    pa.field("tract_fips_2023", pa.string(), nullable=False),
    pa.field("state_fips", pa.string(), nullable=False),
    pa.field("county_fips_2022", pa.string(), nullable=True),
    pa.field("county_fips_raw", pa.string(), nullable=True),
    pa.field("county_name_raw", pa.string(), nullable=True),
    pa.field("tract_name", pa.string(), nullable=True),
    pa.field("is_poverty_area", pa.bool_(), nullable=True),
    pa.field("is_persistent_poverty", pa.bool_(), nullable=True),
    pa.field("poverty_rate_pct", pa.float64(), nullable=True),
    pa.field("poverty_rate_moe_pct", pa.float64(), nullable=True),
    pa.field("acs_vintage", pa.string(), nullable=False),
    pa.field("upstream_erratum_flag", pa.bool_(), nullable=False),
    pa.field("upstream_erratum_reason", pa.string(), nullable=True),
    pa.field("source_sha256", pa.string(), nullable=False),
])

USDA_ERS_SRAM_2025_SCHEMA = pa.schema([
    pa.field("tract_fips_2020", pa.string(), nullable=False),
    pa.field("state_fips", pa.string(), nullable=False),
    pa.field("county_fips_2020", pa.string(), nullable=False),
    pa.field("county_name", pa.string(), nullable=False),
    pa.field("is_urban", pa.bool_(), nullable=True),
    pa.field("population_total", pa.int64(), nullable=True),
    pa.field("low_income_tract", pa.bool_(), nullable=True),
    pa.field("snap_retailer_count_total", pa.int32(), nullable=True),
    pa.field("supermarket_or_large_grocery_count", pa.int32(), nullable=True),
    pa.field("convenience_store_count", pa.int32(), nullable=True),
    pa.field("dollar_or_combo_store_count", pa.int32(), nullable=True),
    pa.field("low_access_half_mile_flag", pa.bool_(), nullable=True),
    pa.field("low_access_1mile_10mile_flag", pa.bool_(), nullable=True),
    pa.field("metrics_json", pa.string(), nullable=False),
    pa.field("source_sha256", pa.string(), nullable=False),
])

USDA_ERS_SNAP_POLICY_SCHEMA = pa.schema([
    pa.field("state_fips", pa.string(), nullable=False),
    pa.field("state_abbr", pa.string(), nullable=False),
    pa.field("year_month", pa.string(), nullable=False),
    pa.field("year", pa.int16(), nullable=False),
    pa.field("month", pa.int16(), nullable=False),
    pa.field("bbce_flag", pa.bool_(), nullable=True),
    pa.field("bbce_income_limit_pct_fpl", pa.int16(), nullable=True),
    pa.field("bbce_asset_test_eliminated", pa.bool_(), nullable=True),
    pa.field("vehicle_exempt_all", pa.bool_(), nullable=True),
    pa.field("simplified_reporting_flag", pa.bool_(), nullable=True),
    pa.field("short_cert_1_to_3_months_share", pa.float64(), nullable=True),
    pa.field("call_center_flag", pa.bool_(), nullable=True),
    pa.field("online_application_flag", pa.bool_(), nullable=True),
    pa.field("biometric_fingerprint_flag", pa.bool_(), nullable=True),
    pa.field("drug_felon_ban_status", pa.string(), nullable=True),
    pa.field("series_end_month", pa.string(), nullable=False),
    pa.field("policy_fields_json", pa.string(), nullable=False),
    pa.field("source_sha256", pa.string(), nullable=False),
])

USDA_ERS_FARM_INCOME_SCHEMA = pa.schema([
    pa.field("state_fips", pa.string(), nullable=False),
    pa.field("state_abbr", pa.string(), nullable=False),
    pa.field("year", pa.int16(), nullable=False),
    pa.field("is_forecast", pa.bool_(), nullable=False),
    pa.field("variable_code", pa.string(), nullable=False),
    pa.field("variable_description", pa.string(), nullable=False),
    pa.field("chain_type_basis", pa.string(), nullable=False),
    pa.field("unit_desc", pa.string(), nullable=False),
    pa.field("amount_thousands_usd", pa.decimal128(18, 3), nullable=True),
    pa.field("release_date", pa.date32(), nullable=False),
    pa.field("source_sha256", pa.string(), nullable=False),
])

SCHEMAS: dict[str, pa.Schema] = {
    RUCC_TABLE: USDA_ERS_RUCC_2023_SCHEMA,
    UIC_TABLE: USDA_ERS_UIC_2024_SCHEMA,
    COUNTY_TYPOLOGY_TABLE: USDA_ERS_COUNTY_TYPOLOGY_2025_SCHEMA,
    RUCA_TRACTS_TABLE: USDA_ERS_RUCA_2020_TRACTS_SCHEMA,
    RUCA_ZIPS_TABLE: USDA_ERS_RUCA_2020_ZIPS_SCHEMA,
    FAR_ZIPS_TABLE: USDA_ERS_FAR_2020_ZIPS_SCHEMA,
    POVERTY_AREA_TABLE: USDA_ERS_POVERTY_AREA_2025_SCHEMA,
    SRAM_TABLE: USDA_ERS_SRAM_2025_SCHEMA,
    SNAP_POLICY_TABLE: USDA_ERS_SNAP_POLICY_SCHEMA,
    FARM_INCOME_TABLE: USDA_ERS_FARM_INCOME_SCHEMA,
}

_DECIMAL_3 = Decimal("0.001")


def _canonical_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _as_bool(value: Any) -> bool | None:
    if value is None:
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return bool(int(value))
    text = str(value).strip().casefold()
    if text in ("1", "true", "t", "yes", "y"):
        return True
    if text in ("0", "false", "f", "no", "n"):
        return False
    return None


def _as_int(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(round(value))
    text = str(value).strip().replace(",", "")
    if not text:
        return None
    try:
        return int(round(float(text)))
    except ValueError:
        return None


def _as_float(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    text = str(value).strip().replace(",", "")
    if not text:
        return None
    try:
        return float(text)
    except ValueError:
        return None


def _quantize_decimal(value: Any, quantum: Decimal = _DECIMAL_3) -> Decimal | None:
    if value is None:
        return None
    if isinstance(value, Decimal):
        return value.quantize(quantum)
    try:
        dec = Decimal(str(value).replace(",", "").strip())
    except InvalidOperation:
        return None
    return dec.quantize(quantum) if dec.is_finite() else None


def _lookup_ci(mapping: Mapping[str, Any], *candidates: str) -> Any:
    lowered = {k.casefold(): v for k, v in mapping.items()}
    for name in candidates:
        if name.casefold() in lowered and lowered[name.casefold()] is not None:
            return lowered[name.casefold()]
    return None


def _typology_attribute_group(attribute_code: str) -> str:
    low = attribute_code.casefold()
    if "metro" in low:
        return "metro_status"
    if any(
        token in low
        for token in (
            "econ",
            "farming",
            "mining",
            "manufacturing",
            "government",
            "recreation",
            "nonspecialized",
            "federal_state_gov",
        )
    ):
        return "economic_type"
    return "policy_type"


def _map_typology_sentinel(raw_sentinel: str | None, value: Any) -> str:
    if raw_sentinel == "not_available_99":
        return "code_99_not_applicable"
    if raw_sentinel == "insufficient_data_neg1":
        return "code_neg1_missing"
    if raw_sentinel == "missing" or value is None:
        return "blank"
    return "numeric"


def _map_ruca_sentinel(primary_sentinel: str | None, secondary_sentinel: str | None) -> str:
    for sentinel in (primary_sentinel, secondary_sentinel):
        if sentinel == "zero_population_or_unassigned_99":
            return "code_99_zero_pop_or_water"
        if sentinel in ("not_applicable", "missing"):
            return "na_literal"
    return "coded"


def _parse_release_date(raw: str | None, *, fallback: date) -> date:
    if not raw:
        return fallback
    text = raw.strip()
    for fmt in ("%Y-%m-%d", "%B %d, %Y", "%b %d, %Y", "%m/%d/%Y", "%Y/%m/%d"):
        try:
            return datetime.strptime(text, fmt).date()
        except ValueError:
            continue
    try:
        return date.fromisoformat(text[:10])
    except ValueError:
        return fallback


def _county_fields(rec: Mapping[str, Any]) -> dict[str, Any]:
    fips = str(rec["county_fips"]).strip().zfill(5)
    if len(fips) != 5 or not fips.isascii() or not fips.isdigit() or fips[2:] in {"000", "998", "999"}:
        raise ValueError("ERS expected a five-digit county code")
    legacy = fips in CT_LEGACY_COUNTY_FIPS
    modern = fips in CT_MODERN_PLANNING_REGION_FIPS
    if fips.startswith("09") and not (legacy or modern):
        raise ValueError("Unrecognized Connecticut county or planning region")
    return {
        "county_fips": fips,
        "geo_vintage": "2020_legacy" if legacy else "2022_modern",
        "county_fips_2020": None if modern else fips,
        "county_fips_2022": None if legacy else fips,
        "state_fips": fips[:2],
        "state_abbr": (rec.get("state_abbr") or STATE_FIPS_TO_INFO.get(fips[:2], ("", ""))[0]).upper(),
        "county_name": str(rec.get("county_name") or "").strip(),
    }


def transform_county_codes(
    records: Iterable[Mapping[str, Any]], *, code: str, source_sha256: str
) -> Iterable[dict[str, Any]]:
    """Preserve published code definitions and isolate Connecticut vintages."""
    for rec in records:
        yield {
            **_county_fields(rec),
            "population_2020": rec["population_2020"],
            code: rec[code],
            "description": rec["description"],
            "source_sha256": source_sha256,
        }


def transform_county_typology_2025(
    records: Iterable[Mapping[str, Any]],
    *,
    source_sha256: str,
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for rec in records:
        attribute_code = str(rec["attribute"]).strip()
        value = rec.get("value")
        sentinel = _map_typology_sentinel(rec.get("value_sentinel"), value)
        rows.append({
            **_county_fields(rec),
            "attribute_code": attribute_code,
            "attribute_group": _typology_attribute_group(attribute_code),
            "value_num": float(value) if value is not None else None,
            "value_raw": rec.get("raw_value"),
            "value_sentinel": sentinel,
            "source_sha256": source_sha256,
        })
    return rows


def transform_ruca_2020_tracts(
    records: Iterable[Mapping[str, Any]],
    *,
    source_sha256: str,
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for rec in records:
        tract20 = rec.get("tract_fips_20")
        if not tract20:
            raise ValueError(f"ERS 2020 RUCA Tracts row missing tract_fips_20: {rec!r}")
        tract_fips_2020 = str(tract20).strip().zfill(11)
        state_fips = str(rec.get("state_fips_20") or tract_fips_2020[:2]).strip().zfill(2)
        state_abbr = STATE_FIPS_TO_INFO.get(state_fips, ("", ""))[0]
        primary = _as_int(rec.get("primary_ruca"))
        secondary = _as_float(rec.get("secondary_ruca"))
        rows.append({
            "tract_fips_2020": tract_fips_2020,
            "state_fips": state_fips,
            "state_abbr": state_abbr,
            "county_fips_2020": rec.get("county_fips_20"),
            "county_fips_2023": rec.get("county_fips_23"),
            "county_name_2020": rec.get("county_name_20"),
            "county_name_2023": rec.get("county_name_23"),
            "primary_ruca": primary,
            "secondary_ruca": secondary,
            "ruca_sentinel": _map_ruca_sentinel(
                rec.get("primary_ruca_sentinel"), rec.get("secondary_ruca_sentinel")
            ),
            "population_2020": _as_int(rec.get("population")),
            "land_area_sqmi": _as_float(rec.get("land_area")),
            "pop_density_per_sqmi": _as_float(rec.get("pop_density")),
            "source_sha256": source_sha256,
        })
    return rows


def transform_ruca_2020_zips(
    records: Iterable[Mapping[str, Any]],
    *,
    source_sha256: str,
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for rec in records:
        zcta5 = rec.get("zip_code")
        if not zcta5:
            raise ValueError(f"ERS 2020 RUCA ZIPs row missing zip_code: {rec!r}")
        rows.append({
            "zcta5": str(zcta5).strip().zfill(5),
            "state_abbr": str(rec.get("state_abbr") or "").strip().upper(),
            "zip_type": rec.get("zip_code_type"),
            "primary_ruca": _as_int(rec.get("primary_ruca")),
            "secondary_ruca": _as_float(rec.get("secondary_ruca")),
            "ruca_sentinel": _map_ruca_sentinel(
                rec.get("primary_ruca_sentinel"), rec.get("secondary_ruca_sentinel")
            ),
            "population_2020": _as_int(rec.get("population")),
            "source_sha256": source_sha256,
        })
    return rows


def transform_far_2020_zips(
    records: Iterable[Mapping[str, Any]],
    *,
    source_sha256: str,
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for rec in records:
        zcta5 = rec.get("zip_code")
        if not zcta5:
            raise ValueError(f"ERS 2020 FAR ZIPs row missing zip_code: {rec!r}")
        f1 = bool(_as_bool(rec.get("far1")))
        f2 = bool(_as_bool(rec.get("far2")))
        f3 = bool(_as_bool(rec.get("far3")))
        f4 = bool(_as_bool(rec.get("far4")))
        highest = 4 if f4 else (3 if f3 else (2 if f2 else (1 if f1 else 0)))
        rows.append({
            "zcta5": str(zcta5).strip().zfill(5),
            "state_abbr": str(rec.get("state_abbr") or "").strip().upper(),
            "far_level_1": f1,
            "far_level_2": f2,
            "far_level_3": f3,
            "far_level_4": f4,
            "highest_far_level": highest,
            "population_2020": _as_int(rec.get("grid_pop")),
            "source_sha256": source_sha256,
        })
    return rows


def transform_poverty_area_2025(
    records: Iterable[Mapping[str, Any]],
    *,
    source_sha256: str,
    acs_vintage: str = "2019_2023_acs5",
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for rec in records:
        tract23 = rec.get("tract_fips_23")
        if not tract23:
            raise ValueError(f"ERS Poverty Area 2025 row missing tract_fips_23: {rec!r}")
        tract_fips_2023 = str(tract23).strip().zfill(11)
        county_raw = rec.get("county_fips")
        county_fips_raw = str(county_raw).strip().zfill(5) if county_raw else None
        state_fips = tract_fips_2023[:2]

        # Defense-in-depth CT erratum quarantine: honor reader flag AND enforce tract[:5] == fipstxt.
        erratum_flag = bool(rec.get("upstream_ct_erratum"))
        erratum_reason = rec.get("ct_erratum_reason")
        if state_fips == "09" and county_fips_raw is not None and tract_fips_2023[:5] != county_fips_raw:
            erratum_flag = True
            if not erratum_reason:
                erratum_reason = (
                    f"TractFIPS23 prefix {tract_fips_2023[:5]!r} disagrees with fipstxt {county_fips_raw!r}"
                )

        county_fips_2022 = None if erratum_flag else county_fips_raw
        measures = rec.get("measures") or {}

        rows.append({
            "tract_fips_2023": tract_fips_2023,
            "state_fips": state_fips,
            "county_fips_2022": county_fips_2022,
            "county_fips_raw": county_fips_raw,
            "county_name_raw": rec.get("county_name"),
            "tract_name": rec.get("tract_name"),
            "is_poverty_area": _as_bool(
                _lookup_ci(measures, "PovertyArea", "Poverty_Area", "HighPov", "PovArea", "High_Poverty_Area")
            ),
            "is_persistent_poverty": _as_bool(
                _lookup_ci(measures, "PersistentPoverty", "Persistent_Poverty", "PersPov", "Persistent_Poverty_Tract")
            ),
            "poverty_rate_pct": _as_float(
                _lookup_ci(measures, "PovRate", "PovertyRate", "Poverty_Rate", "ACS_PovRate", "PCTPOVALL")
            ),
            "poverty_rate_moe_pct": _as_float(
                _lookup_ci(measures, "PovRateMOE", "PovertyRateMOE", "Poverty_Rate_MOE", "ACS_PovRateMOE")
            ),
            "acs_vintage": acs_vintage,
            "upstream_erratum_flag": erratum_flag,
            "upstream_erratum_reason": erratum_reason,
            "source_sha256": source_sha256,
        })
    return rows


def transform_sram_2025(
    records: Iterable[Mapping[str, Any]],
    *,
    source_sha256: str,
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for rec in records:
        tract20 = rec.get("tract_fips_20")
        if not tract20:
            raise ValueError(f"ERS SRAM 2025 row missing tract_fips_20: {rec!r}")
        tract_fips_2020 = str(tract20).strip().zfill(11)
        state_fips = tract_fips_2020[:2]
        county_fips_2020 = tract_fips_2020[:5]
        county_name = str(rec.get("county_20") or rec.get("county_24") or "").strip()
        metrics = dict(rec.get("metrics") or {})
        rows.append({
            "tract_fips_2020": tract_fips_2020,
            "state_fips": state_fips,
            "county_fips_2020": county_fips_2020,
            "county_name": county_name,
            "is_urban": _as_bool(_lookup_ci(metrics, "Urban", "IsUrban", "UrbanFlag")),
            "population_total": _as_int(_lookup_ci(metrics, "Pop2020", "Population", "TotalPop", "PopTotal")),
            "low_income_tract": _as_bool(_lookup_ci(metrics, "LowIncomeTracts", "LowIncome", "LILATracts")),
            "snap_retailer_count_total": _as_int(
                _lookup_ci(metrics, "TotalStores", "TotalRetailers", "SNAP_Retailers", "TotalSNAPStores")
            ),
            "supermarket_or_large_grocery_count": _as_int(
                _lookup_ci(metrics, "Supermarkets", "SupermarketLargeGrocery", "SM_LG_Count")
            ),
            "convenience_store_count": _as_int(_lookup_ci(metrics, "ConvenienceStores", "CS_Count")),
            "dollar_or_combo_store_count": _as_int(
                _lookup_ci(metrics, "DollarComboStores", "DollarStores", "ComboOtherStores")
            ),
            "low_access_half_mile_flag": _as_bool(_lookup_ci(metrics, "LowAccessHalf", "LAhalf", "LA_HalfMile")),
            "low_access_1mile_10mile_flag": _as_bool(
                _lookup_ci(metrics, "LowAccess1and10", "LA1and10", "LA_1and10")
            ),
            "metrics_json": _canonical_json(metrics),
            "source_sha256": source_sha256,
        })
    return rows


def transform_snap_policy(
    records: Iterable[Mapping[str, Any]],
    *,
    source_sha256: str,
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for rec in records:
        year_month = str(rec["yearmonth"]).strip()
        if year_month > SNAP_POLICY_COVERAGE_END_YEARMONTH:
            raise ValueError(
                f"ERS SNAP Policy row year_month={year_month!r} exceeds official coverage ceiling "
                f"{SNAP_POLICY_COVERAGE_END_YEARMONTH!r}; do not extrapolate 2020 rules"
            )
        if not 1 <= int(rec["month"]) <= 12 or year_month != f"{int(rec['year']):04d}{int(rec['month']):02d}":
            raise ValueError("ERS SNAP policy year/month conflicts with yearmonth")
        state_fips = str(rec["state_fips"]).strip().zfill(2)
        state_abbr = (rec.get("state_abbr") or STATE_FIPS_TO_INFO.get(state_fips, ("", ""))[0] or "").upper()
        policies = dict(rec.get("policies") or {})
        sentinel_fields = dict(rec.get("sentinel_fields") or {})
        drug_raw = _lookup_ci(policies, "drug_felon", "drugfelon")
        drug_status = str(drug_raw) if drug_raw is not None else None
        payload = {"policies": policies, "sentinel_fields": sentinel_fields}
        rows.append({
            "state_fips": state_fips,
            "state_abbr": state_abbr,
            "year_month": year_month,
            "year": int(rec["year"]),
            "month": int(rec["month"]),
            "bbce_flag": _as_bool(_lookup_ci(policies, "bbce")),
            "bbce_income_limit_pct_fpl": _as_int(_lookup_ci(policies, "bbce_inclmt")),
            "bbce_asset_test_eliminated": _as_bool(_lookup_ci(policies, "bbce_asset")),
            "vehicle_exempt_all": _as_bool(_lookup_ci(policies, "vehexclall")),
            "simplified_reporting_flag": _as_bool(_lookup_ci(policies, "reportsimple")),
            "short_cert_1_to_3_months_share": _as_float(_lookup_ci(policies, "certearn0103")),
            "call_center_flag": _as_bool(_lookup_ci(policies, "call")),
            "online_application_flag": _as_bool(_lookup_ci(policies, "oapp")),
            "biometric_fingerprint_flag": _as_bool(_lookup_ci(policies, "fingerprint")),
            "drug_felon_ban_status": drug_status,
            "series_end_month": SNAP_POLICY_COVERAGE_END_YEARMONTH,
            "policy_fields_json": _canonical_json(payload),
            "source_sha256": source_sha256,
        })
    return rows


def transform_farm_income(
    records: Iterable[Mapping[str, Any]],
    *,
    source_sha256: str,
    default_release_date: date = date(2026, 12, 2),
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for rec in records:
        state_abbr = str(rec.get("state_abbr") or "").strip().upper()
        state_fips = STATE_ABBR_TO_FIPS.get(state_abbr)
        if state_fips is None:
            raise ValueError(f"Unrecognized ERS Farm Income state abbreviation: {state_abbr!r}")
        unit_desc = str(rec.get("unit_desc") or "").replace("\xa0", " ").strip()
        var_desc = str(rec.get("variable_description_total") or "").replace("\xa0", " ").strip()
        # Official ERS Farm Income CSVs attach ChainType_GDP_Deflator to nominal rows as well;
        # derive chain_type_basis strictly from explicit unit/variable descriptors.
        basis_haystack = f"{unit_desc} {var_desc}".casefold()
        chain_basis = (
            "real_chained_dollars"
            if any(tok in basis_haystack for tok in ("chained", "real", "constant"))
            else "nominal"
        )
        year = int(rec["year"])
        rows.append({
            "state_fips": state_fips,
            "state_abbr": state_abbr,
            "year": year,
            "is_forecast": year >= FIRST_FORECAST_YEAR,
            "variable_code": str(rec["artificial_key"]).strip(),
            "variable_description": var_desc,
            "chain_type_basis": chain_basis,
            "unit_desc": unit_desc,
            "amount_thousands_usd": _quantize_decimal(rec.get("amount"), _DECIMAL_3),
            "release_date": _parse_release_date(rec.get("publication_date"), fallback=default_release_date),
            "source_sha256": source_sha256,
        })
    return rows


def build_usda_ers_context(
    *,
    county_typology_source: tuple[Path | bytes, str],
    rucc_source: tuple[Path | bytes, str],
    uic_source: tuple[Path | bytes, str],
    ruca_tracts_source: tuple[Path | bytes, str],
    ruca_zips_source: tuple[Path | bytes, str],
    far_zips_source: tuple[Path | bytes, str],
    poverty_area_source: tuple[Path | bytes, str],
    sram_source: tuple[Path | bytes, str],
    snap_policy_source: tuple[Path | bytes, str],
    farm_income_source: tuple[Path | bytes, str],
    output_dir: Path,
    acs_vintage: str = "2019_2023_acs5",
    default_farm_income_release_date: date = date(2026, 12, 2),
) -> tuple[Path, ...]:
    """Transform ERS datasets into sorted, sourceBlocks-compliant ZSTD Parquet tables."""
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    code_paths = [
        write_sorted_usda_table(
            transform_county_codes(reader(source), code=code, source_sha256=digest),
            output_dir / f"{name}.parquet",
            SCHEMAS[name],
            key_column="county_fips",
        )
        for name, code, reader, (source, digest) in (
            (RUCC_TABLE, "rucc_2023", iter_rucc_2023, rucc_source),
            (UIC_TABLE, "uic_2024", iter_uic_2024, uic_source),
        )
    ]
    p_typology = write_sorted_usda_table(
        transform_county_typology_2025(
            iter_county_typology_2025(county_typology_source[0]),
            source_sha256=county_typology_source[1],
        ),
        output_dir / f"{COUNTY_TYPOLOGY_TABLE}.parquet",
        USDA_ERS_COUNTY_TYPOLOGY_2025_SCHEMA,
        key_column="county_fips",
        secondary_sort=("geo_vintage", "attribute_code"),
        batch_size=1_000,
        max_bytes=256 * 1024,
    )
    p_ruca_tracts = write_sorted_usda_table(
        transform_ruca_2020_tracts(
            iter_ruca_tracts_2020(ruca_tracts_source[0]),
            source_sha256=ruca_tracts_source[1],
        ),
        output_dir / f"{RUCA_TRACTS_TABLE}.parquet",
        USDA_ERS_RUCA_2020_TRACTS_SCHEMA,
        key_column="tract_fips_2020",
        batch_size=1_500,
        max_bytes=256 * 1024,
    )
    p_ruca_zips = write_sorted_usda_table(
        transform_ruca_2020_zips(
            iter_ruca_zips_2020(ruca_zips_source[0]),
            source_sha256=ruca_zips_source[1],
        ),
        output_dir / f"{RUCA_ZIPS_TABLE}.parquet",
        USDA_ERS_RUCA_2020_ZIPS_SCHEMA,
        key_column="zcta5",
        batch_size=1_500,
        max_bytes=256 * 1024,
    )
    p_far_zips = write_sorted_usda_table(
        transform_far_2020_zips(
            iter_far_zips_2020(far_zips_source[0]),
            source_sha256=far_zips_source[1],
        ),
        output_dir / f"{FAR_ZIPS_TABLE}.parquet",
        USDA_ERS_FAR_2020_ZIPS_SCHEMA,
        key_column="zcta5",
        batch_size=1_500,
        max_bytes=256 * 1024,
    )
    p_poverty = write_sorted_usda_table(
        transform_poverty_area_2025(
            iter_poverty_area_measures_2025(poverty_area_source[0]),
            source_sha256=poverty_area_source[1],
            acs_vintage=acs_vintage,
        ),
        output_dir / f"{POVERTY_AREA_TABLE}.parquet",
        USDA_ERS_POVERTY_AREA_2025_SCHEMA,
        key_column="tract_fips_2023",
        batch_size=1_500,
        max_bytes=256 * 1024,
    )
    p_sram = write_sorted_usda_table(
        transform_sram_2025(
            iter_sram_2025(sram_source[0], table="general"),
            source_sha256=sram_source[1],
        ),
        output_dir / f"{SRAM_TABLE}.parquet",
        USDA_ERS_SRAM_2025_SCHEMA,
        key_column="tract_fips_2020",
        batch_size=1_000,
        max_bytes=256 * 1024,
    )
    p_snap_policy = write_sorted_usda_table(
        transform_snap_policy(
            iter_snap_policy_db(snap_policy_source[0]),
            source_sha256=snap_policy_source[1],
        ),
        output_dir / f"{SNAP_POLICY_TABLE}.parquet",
        USDA_ERS_SNAP_POLICY_SCHEMA,
        key_column="state_fips",
        secondary_sort=("year_month",),
        batch_size=1_000,
        max_bytes=256 * 1024,
    )
    p_farm_income = write_sorted_usda_table(
        transform_farm_income(
            iter_farm_income(farm_income_source[0]),
            source_sha256=farm_income_source[1],
            default_release_date=default_farm_income_release_date,
        ),
        output_dir / f"{FARM_INCOME_TABLE}.parquet",
        USDA_ERS_FARM_INCOME_SCHEMA,
        key_column="state_fips",
        secondary_sort=("year", "variable_code"),
        batch_size=2_000,
        max_bytes=384 * 1024,
    )
    return (
        p_typology,
        p_farm_income,
        p_far_zips,
        p_poverty,
        p_ruca_tracts,
        p_ruca_zips,
        p_snap_policy,
        p_sram,
        *code_paths,
    )
