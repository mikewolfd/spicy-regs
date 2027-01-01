"""Build deterministic, sourceBlocks-compliant Parquet tables for USDA NASS Census of Agriculture.

Projects retained QuickStats Census archives (``qs.census{2002..2022}.txt.gz``) and the
118th Congressional District Profile (``cdp.csv``) into 6 compact analytical Parquet tables:

1. ``usda_coa_county_core``
2. ``usda_coa_cd118_profiles``
3. ``usda_coa_producer_demographics``
4. ``usda_coa_livestock_concentration``
5. ``usda_coa_state_series``
6. ``usda_coa_suppression_ledger``

Enforces fail-closed custody, geography, suppression, bounds, identity-key uniqueness, and
``spicydash`` ``sourceBlocks.ts`` layout guarantees (compressed row-group size ``<= 150_000`` B).
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from math import isfinite
from pathlib import Path
import re
from typing import Any, cast

import pyarrow as pa
from spicy_docs.sources.usda_nass_census import (
    CoaProjectionBundle,
    RACE_SCHEMA_VINTAGE,
    RETROJECTED_CD118_STATES,
    build_coa_projections,
    iter_cdp_profiles,
    validate_retained_source_url,
)

from spicy_regs.transforms.usda_parquet import (
    DEFAULT_DUCKDB_MEMORY_LIMIT,
    write_duckdb_sorted_usda_table,
    write_sorted_usda_table,
)

FAMILY = "usda-census-ag"

COUNTY_CORE_TABLE = "usda_coa_county_core"
CD118_PROFILES_TABLE = "usda_coa_cd118_profiles"
PRODUCER_DEMOGRAPHICS_TABLE = "usda_coa_producer_demographics"
LIVESTOCK_CONCENTRATION_TABLE = "usda_coa_livestock_concentration"
STATE_SERIES_TABLE = "usda_coa_state_series"
SUPPRESSION_LEDGER_TABLE = "usda_coa_suppression_ledger"

ALLOWED_COUNTY_GRAINS: frozenset[str] = frozenset(
    {"county_2020", "nass_ak_ag_area", "nass_pr_ag_region"}
)
EXCLUDED_COUNTY_GRAINS: frozenset[str] = frozenset({"nass_other_combined"})
#: Single-district at-large states in the 118th Congress (AK, DE, ND, SD, VT, WY).
#: NASS cdp.csv codes them as CD=1; normalize to Census canonical "00" (0200..5600) per RefSpec cd-118.
AT_LARGE_CD118_STATE_FIPS: frozenset[str] = frozenset({"02", "10", "38", "46", "50", "56"})

_COUNTY_GEO_KEY_RE = re.compile(r"^(?:[0-9]{5}|ak_ag:02[0-9]{3}|pr_ag:7200[1-8])$")
_NASS_AK_AG_AREA_RE = re.compile(r"^(?:02010|02020|02090|02110|02122)$")
_NASS_PR_AG_REGION_RE = re.compile(r"^7200[1-8]$")
_CD_GEOID_118_RE = re.compile(r"^[0-9]{4}$")
_STATE_FIPS_RE = re.compile(r"^[0-9]{2}$")
_DUCKDB_SORT_ROW_THRESHOLD = 250_000
_PANEL_FIELDS = (
    pa.field("migrant_worker_contract_labor_break", pa.bool_(), nullable=False),
    pa.field("wetlands_program_era", pa.string(), nullable=False),
)

USDA_COA_COUNTY_CORE_SCHEMA = pa.schema([
    pa.field("county_geo_key", pa.string(), nullable=False),
    pa.field("census_year", pa.int16(), nullable=False),
    pa.field("nass_geo_grain", pa.string(), nullable=False),
    pa.field("state_fips", pa.string(), nullable=False),
    pa.field("county_fips_2020", pa.string(), nullable=True),
    pa.field("nass_ak_ag_area", pa.string(), nullable=True),
    pa.field("nass_pr_ag_region", pa.string(), nullable=True),
    pa.field("county_name", pa.string(), nullable=False),
    pa.field("coa_methodology_era", pa.string(), nullable=False),
    pa.field("nass_model_era", pa.string(), nullable=False),
    *_PANEL_FIELDS,
    pa.field("metric_group", pa.string(), nullable=False),
    pa.field("metric_code", pa.string(), nullable=False),
    pa.field("short_desc", pa.string(), nullable=False),
    pa.field("domain_desc", pa.string(), nullable=False),
    pa.field("domaincat_desc", pa.string(), nullable=False),
    pa.field("unit_desc", pa.string(), nullable=False),
    pa.field("macdonald_top_bin_basis", pa.string(), nullable=True),
    pa.field("value_num", pa.float64(), nullable=True),
    pa.field("value_raw", pa.string(), nullable=True),
    pa.field("value_sentinel", pa.string(), nullable=False),
    pa.field("is_suppressed", pa.bool_(), nullable=False),
    pa.field("cv_pct", pa.float64(), nullable=True),
    pa.field("cv_sentinel", pa.string(), nullable=False),
    pa.field("bounds_lb", pa.float64(), nullable=True),
    pa.field("bounds_ub", pa.float64(), nullable=True),
    pa.field("is_derived_bound", pa.bool_(), nullable=False),
    pa.field("source_archive_sha256", pa.string(), nullable=False),
])

USDA_COA_CD118_PROFILES_SCHEMA = pa.schema([
    pa.field("cd_geoid_118", pa.string(), nullable=False),
    pa.field("census_year", pa.int16(), nullable=False),
    pa.field("congress_session", pa.int16(), nullable=False),
    pa.field("state_fips", pa.string(), nullable=False),
    pa.field("state_abbr", pa.string(), nullable=False),
    pa.field("cd_code", pa.string(), nullable=False),
    pa.field("district_label", pa.string(), nullable=False),
    pa.field("is_retrojected_boundary_state", pa.bool_(), nullable=False),
    pa.field("section_group", pa.string(), nullable=False),
    pa.field("metric_code", pa.string(), nullable=False),
    pa.field("metric_label", pa.string(), nullable=False),
    pa.field("unit_desc", pa.string(), nullable=False),
    pa.field("value_num", pa.float64(), nullable=True),
    pa.field("value_raw", pa.string(), nullable=True),
    pa.field("value_sentinel", pa.string(), nullable=False),
    pa.field("is_suppressed", pa.bool_(), nullable=False),
    pa.field("source_archive_sha256", pa.string(), nullable=False),
])

USDA_COA_PRODUCER_DEMOGRAPHICS_SCHEMA = pa.schema([
    pa.field("county_geo_key", pa.string(), nullable=False),
    pa.field("census_year", pa.int16(), nullable=False),
    pa.field("nass_geo_grain", pa.string(), nullable=False),
    pa.field("state_fips", pa.string(), nullable=False),
    pa.field("county_fips_2020", pa.string(), nullable=True),
    pa.field("nass_ak_ag_area", pa.string(), nullable=True),
    pa.field("nass_pr_ag_region", pa.string(), nullable=True),
    pa.field("county_name", pa.string(), nullable=False),
    pa.field("race_schema_vintage", pa.string(), nullable=False),
    pa.field("producer_unit_basis", pa.string(), nullable=False),
    pa.field("coa_methodology_era", pa.string(), nullable=False),
    pa.field("demographic_dimension", pa.string(), nullable=False),
    pa.field("demographic_category", pa.string(), nullable=False),
    pa.field("metric_code", pa.string(), nullable=False),
    pa.field("short_desc", pa.string(), nullable=False),
    pa.field("unit_desc", pa.string(), nullable=False),
    pa.field("value_num", pa.float64(), nullable=True),
    pa.field("value_raw", pa.string(), nullable=True),
    pa.field("value_sentinel", pa.string(), nullable=False),
    pa.field("is_suppressed", pa.bool_(), nullable=False),
    pa.field("cv_pct", pa.float64(), nullable=True),
    pa.field("cv_sentinel", pa.string(), nullable=False),
    pa.field("source_archive_sha256", pa.string(), nullable=False),
])

USDA_COA_LIVESTOCK_CONCENTRATION_SCHEMA = pa.schema([
    pa.field("county_geo_key", pa.string(), nullable=False),
    pa.field("census_year", pa.int16(), nullable=False),
    pa.field("nass_geo_grain", pa.string(), nullable=False),
    pa.field("state_fips", pa.string(), nullable=False),
    pa.field("county_fips_2020", pa.string(), nullable=True),
    pa.field("nass_ak_ag_area", pa.string(), nullable=True),
    pa.field("nass_pr_ag_region", pa.string(), nullable=True),
    pa.field("county_name", pa.string(), nullable=False),
    pa.field("coa_methodology_era", pa.string(), nullable=False),
    pa.field("species", pa.string(), nullable=False),
    pa.field("metric_code", pa.string(), nullable=False),
    pa.field("large_tier_threshold_desc", pa.string(), nullable=True),
    pa.field("short_desc", pa.string(), nullable=False),
    pa.field("unit_desc", pa.string(), nullable=False),
    pa.field("value_num", pa.float64(), nullable=True),
    pa.field("value_raw", pa.string(), nullable=True),
    pa.field("value_sentinel", pa.string(), nullable=False),
    pa.field("is_suppressed", pa.bool_(), nullable=False),
    pa.field("cv_pct", pa.float64(), nullable=True),
    pa.field("cv_sentinel", pa.string(), nullable=False),
    pa.field("bounds_lb", pa.float64(), nullable=True),
    pa.field("bounds_ub", pa.float64(), nullable=True),
    pa.field("is_derived_bound", pa.bool_(), nullable=False),
    pa.field("source_archive_sha256", pa.string(), nullable=False),
])

USDA_COA_STATE_SERIES_SCHEMA = pa.schema([
    pa.field("state_fips", pa.string(), nullable=False),
    pa.field("census_year", pa.int16(), nullable=False),
    pa.field("state_abbr", pa.string(), nullable=False),
    pa.field("state_name", pa.string(), nullable=False),
    pa.field("coa_methodology_era", pa.string(), nullable=False),
    pa.field("nass_model_era", pa.string(), nullable=False),
    *_PANEL_FIELDS,
    pa.field("race_schema_vintage", pa.string(), nullable=True),
    pa.field("metric_group", pa.string(), nullable=False),
    pa.field("metric_code", pa.string(), nullable=False),
    pa.field("short_desc", pa.string(), nullable=False),
    pa.field("domain_desc", pa.string(), nullable=False),
    pa.field("domaincat_desc", pa.string(), nullable=False),
    pa.field("unit_desc", pa.string(), nullable=False),
    pa.field("value_num", pa.float64(), nullable=True),
    pa.field("value_raw", pa.string(), nullable=True),
    pa.field("value_sentinel", pa.string(), nullable=False),
    pa.field("is_suppressed", pa.bool_(), nullable=False),
    pa.field("cv_pct", pa.float64(), nullable=True),
    pa.field("cv_sentinel", pa.string(), nullable=False),
    pa.field("source_archive_sha256", pa.string(), nullable=False),
])

USDA_COA_SUPPRESSION_LEDGER_SCHEMA = pa.schema([
    pa.field("state_fips", pa.string(), nullable=False),
    pa.field("census_year", pa.int16(), nullable=False),
    pa.field("state_abbr", pa.string(), nullable=False),
    pa.field("commodity_group", pa.string(), nullable=False),
    pa.field("metric_code", pa.string(), nullable=False),
    pa.field("unit_desc", pa.string(), nullable=False),
    pa.field("counties_reporting_ops", pa.int32(), nullable=False),
    pa.field("counties_published", pa.int32(), nullable=False),
    pa.field("counties_suppressed_d", pa.int32(), nullable=False),
    pa.field("suppressed_county_share", pa.float64(), nullable=True),
    pa.field("operations_total_state", pa.int64(), nullable=True),
    pa.field("operations_in_suppressed_counties", pa.int64(), nullable=True),
    pa.field("suppressed_farm_share", pa.float64(), nullable=True),
    pa.field("state_total_value", pa.float64(), nullable=True),
    pa.field("published_county_sum", pa.float64(), nullable=True),
    pa.field("suppressed_residual_value", pa.float64(), nullable=True),
    pa.field("suppressed_value_share", pa.float64(), nullable=True),
    pa.field("counties_with_derived_bounds", pa.int32(), nullable=False),
    pa.field("bounds_coverage_share", pa.float64(), nullable=True),
    pa.field("source_archive_sha256", pa.string(), nullable=False),
])

SCHEMAS: dict[str, pa.Schema] = {
    CD118_PROFILES_TABLE: USDA_COA_CD118_PROFILES_SCHEMA,
    COUNTY_CORE_TABLE: USDA_COA_COUNTY_CORE_SCHEMA,
    LIVESTOCK_CONCENTRATION_TABLE: USDA_COA_LIVESTOCK_CONCENTRATION_SCHEMA,
    PRODUCER_DEMOGRAPHICS_TABLE: USDA_COA_PRODUCER_DEMOGRAPHICS_SCHEMA,
    STATE_SERIES_TABLE: USDA_COA_STATE_SERIES_SCHEMA,
    SUPPRESSION_LEDGER_TABLE: USDA_COA_SUPPRESSION_LEDGER_SCHEMA,
}


@dataclass(frozen=True)
class NassQuickStatsInput:
    """Retained QuickStats Census archive input."""

    source: Path | bytes
    source_archive_sha256: str | None = None
    source_url: str | None = None
    expected_year: int | None = None


@dataclass(frozen=True)
class NassCdpInput:
    """Retained NASS Congressional District Profile (``cdp.csv``) input."""

    source: Path | bytes
    source_archive_sha256: str | None = None
    source_url: str | None = None
    census_year: int = 2022
    congress_session: int = 118


QuickStatsSourceLike = (
    NassQuickStatsInput
    | tuple[Path | bytes, str | None]
    | tuple[Path | bytes, str | None, str | None]
)
CdpSourceLike = (
    NassCdpInput
    | tuple[Path | bytes, str | None]
    | tuple[Path | bytes, str | None, str | None]
)


def _coerce_quickstats_input(item: QuickStatsSourceLike) -> NassQuickStatsInput:
    if isinstance(item, NassQuickStatsInput):
        return item
    if len(item) == 2:
        return NassQuickStatsInput(source=item[0], source_archive_sha256=item[1])
    if len(item) == 3:
        return NassQuickStatsInput(source=item[0], source_archive_sha256=item[1], source_url=item[2])
    raise ValueError(f"Unsupported QuickStats input descriptor: {item!r}")


def _coerce_cdp_input(item: CdpSourceLike) -> NassCdpInput:
    if isinstance(item, NassCdpInput):
        return item
    if len(item) == 2:
        return NassCdpInput(source=item[0], source_archive_sha256=item[1])
    if len(item) == 3:
        return NassCdpInput(source=item[0], source_archive_sha256=item[1], source_url=item[2])
    raise ValueError(f"Unsupported CDP input descriptor: {item!r}")


def _assert_suppression_invariants(row: Mapping[str, Any], *, table_name: str, check_bounds: bool) -> None:
    sentinel = row["value_sentinel"]
    is_suppressed = bool(row["is_suppressed"])
    value_num = row["value_num"]
    if sentinel == "D" or is_suppressed:
        if not is_suppressed or sentinel != "D" or value_num is not None:
            raise ValueError(
                f"{table_name}: (D) suppression conservation violated on row "
                f"(value_sentinel={sentinel!r}, is_suppressed={is_suppressed!r}, value_num={value_num!r})"
            )
    if check_bounds:
        lb = row["bounds_lb"]
        ub = row["bounds_ub"]
        derived = bool(row["is_derived_bound"])
        if derived:
            if not is_suppressed:
                raise ValueError(f"{table_name}: is_derived_bound=True on non-suppressed row")
            if lb is None or ub is None or lb < 0.0 or lb > ub:
                raise ValueError(f"{table_name}: invalid derived Yi bounds (lb={lb!r}, ub={ub!r})")
        elif lb is not None or ub is not None:
            raise ValueError(
                f"{table_name}: bounds_lb/bounds_ub populated when is_derived_bound=False (lb={lb!r}, ub={ub!r})"
            )


def _as_row_dict(raw: Mapping[str, Any]) -> dict[str, Any]:
    return cast(dict[str, Any], raw) if isinstance(raw, dict) else dict(raw)


def _insert_dedup_identity(
    seen: dict[tuple[Any, ...], dict[str, Any]],
    row: dict[str, Any],
    *,
    table_name: str,
    identity_columns: Sequence[str],
) -> None:
    key = tuple(row[col] for col in identity_columns)
    existing = seen.get(key)
    if existing is not None:
        if existing != row:
            raise ValueError(f"{table_name}: conflicting duplicate identity key {key!r}")
        return
    seen[key] = row


def _validate_county_rows_into(
    rows: Iterable[Mapping[str, Any]],
    seen: dict[tuple[Any, ...], dict[str, Any]],
    *,
    table_name: str,
    identity_columns: Sequence[str],
    check_bounds: bool = False,
    require_race_vintage: bool = False,
) -> None:
    for raw in rows:
        grain = str(raw["nass_geo_grain"])
        if grain in EXCLUDED_COUNTY_GRAINS:
            continue
        if grain not in ALLOWED_COUNTY_GRAINS:
            raise ValueError(f"{table_name}: unrecognized nass_geo_grain {grain!r}")

        row = _as_row_dict(raw)
        ckey = str(row["county_geo_key"])
        st = str(row["state_fips"])
        fips20 = row["county_fips_2020"]
        ak_area = row["nass_ak_ag_area"]
        pr_reg = row["nass_pr_ag_region"]

        if not _STATE_FIPS_RE.fullmatch(st) or st == "00":
            raise ValueError(f"{table_name}: invalid county-level state_fips {st!r}")
        if ckey != ckey.lower() or not _COUNTY_GEO_KEY_RE.fullmatch(ckey):
            raise ValueError(
                f"{table_name}: county_geo_key {ckey!r} violates lowercase NASS geo key contract"
            )

        if st in ("02", "72") or grain in ("nass_ak_ag_area", "nass_pr_ag_region"):
            if fips20 is not None:
                raise ValueError(
                    f"{table_name}: AK/PR row ({ckey!r}, state_fips={st!r}) MUST keep county_fips_2020=None, "
                    f"got {fips20!r}"
                )
        if grain == "nass_ak_ag_area":
            if (
                st != "02"
                or ak_area is None
                or not _NASS_AK_AG_AREA_RE.fullmatch(str(ak_area))
                or ckey != f"ak_ag:{ak_area}"
                or pr_reg is not None
            ):
                raise ValueError(f"{table_name}: malformed Alaska NASS Ag Area row: {ckey!r}")
        elif grain == "nass_pr_ag_region":
            if (
                st != "72"
                or pr_reg is None
                or not _NASS_PR_AG_REGION_RE.fullmatch(str(pr_reg))
                or ckey != f"pr_ag:{pr_reg}"
                or ak_area is not None
            ):
                raise ValueError(f"{table_name}: malformed Puerto Rico NASS Ag Region row: {ckey!r}")
        else:
            if (
                st in ("02", "72")
                or not isinstance(fips20, str)
                or len(fips20) != 5
                or not fips20.isascii()
                or not fips20.isdigit()
                or not fips20.startswith(st)
                or fips20.endswith(("000", "998", "999"))
                or fips20 != ckey
                or ak_area is not None
                or pr_reg is not None
            ):
                raise ValueError(f"{table_name}: malformed county_2020 row: {ckey!r} (county_fips_2020={fips20!r})")

        if require_race_vintage and row.get("race_schema_vintage") != RACE_SCHEMA_VINTAGE:
            raise ValueError(
                f"{table_name}: expected race_schema_vintage={RACE_SCHEMA_VINTAGE!r}, got {row.get('race_schema_vintage')!r}"
            )

        _assert_suppression_invariants(row, table_name=table_name, check_bounds=check_bounds)
        _insert_dedup_identity(seen, row, table_name=table_name, identity_columns=identity_columns)


def validate_county_rows(
    rows: Iterable[Mapping[str, Any]],
    *,
    table_name: str,
    identity_columns: Sequence[str],
    check_bounds: bool = False,
    require_race_vintage: bool = False,
) -> list[dict[str, Any]]:
    """Filter ``nass_other_combined`` and fail closed on AK/PR FIPS collisions, keys, suppression, and duplicates."""
    seen: dict[tuple[Any, ...], dict[str, Any]] = {}
    _validate_county_rows_into(
        rows,
        seen,
        table_name=table_name,
        identity_columns=identity_columns,
        check_bounds=check_bounds,
        require_race_vintage=require_race_vintage,
    )
    return list(seen.values())


def validate_cdp_rows(rows: Iterable[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """Normalize at-large CD-118 codes to Census ``00`` and fail closed on key shape, ``blank_zero`` vs ``(D)``, and duplicates."""
    seen: dict[tuple[Any, ...], dict[str, Any]] = {}
    for raw in rows:
        st = str(raw["state_fips"])
        abbr = str(raw["state_abbr"])
        cd_code = str(raw["cd_code"])
        if not _STATE_FIPS_RE.fullmatch(st) or st == "00":
            raise ValueError(f"{CD118_PROFILES_TABLE}: invalid state_fips {st!r}")
        if int(raw["congress_session"]) == 118 and st in AT_LARGE_CD118_STATE_FIPS:
            if cd_code not in ("00", "01"):
                raise ValueError(
                    f"{CD118_PROFILES_TABLE}: unexpected cd_code {cd_code!r} for 118th at-large state {abbr!r} ({st})"
                )
            row = dict(raw)
            row["cd_code"] = "00"
            row["cd_geoid_118"] = f"{st}00"
            row["district_label"] = f"{abbr}-AL"
        else:
            row = _as_row_dict(raw)
        cd = str(row["cd_geoid_118"])
        norm_cd_code = str(row["cd_code"])
        if cd != cd.lower() or not _CD_GEOID_118_RE.fullmatch(cd):
            raise ValueError(f"{CD118_PROFILES_TABLE}: invalid lowercase cd_geoid_118 {cd!r}")
        if cd != f"{st}{norm_cd_code}":
            raise ValueError(
                f"{CD118_PROFILES_TABLE}: cd_geoid_118 {cd!r} disagrees with state_fips+cd_code {st}{norm_cd_code!r}"
            )
        expected_retro = abbr in RETROJECTED_CD118_STATES
        if bool(row["is_retrojected_boundary_state"]) != expected_retro:
            raise ValueError(
                f"{CD118_PROFILES_TABLE}: is_retrojected_boundary_state mismatch for {abbr!r}"
            )
        if row["value_sentinel"] == "blank_zero":
            if row["is_suppressed"] or row["value_num"] != 0.0:
                raise ValueError(
                    f"{CD118_PROFILES_TABLE}: blank_zero cell must have value_num=0.0 and is_suppressed=False"
                )
        _assert_suppression_invariants(row, table_name=CD118_PROFILES_TABLE, check_bounds=False)
        _insert_dedup_identity(
            seen,
            row,
            table_name=CD118_PROFILES_TABLE,
            identity_columns=("census_year", "cd_geoid_118", "metric_code"),
        )
    return list(seen.values())


def _validate_state_rows_into(
    rows: Iterable[Mapping[str, Any]],
    seen: dict[tuple[Any, ...], dict[str, Any]],
) -> None:
    for raw in rows:
        row = _as_row_dict(raw)
        st = str(row["state_fips"])
        if not _STATE_FIPS_RE.fullmatch(st):
            raise ValueError(f"{STATE_SERIES_TABLE}: invalid state_fips {st!r}")
        _assert_suppression_invariants(row, table_name=STATE_SERIES_TABLE, check_bounds=False)
        _insert_dedup_identity(
            seen,
            row,
            table_name=STATE_SERIES_TABLE,
            identity_columns=("census_year", "state_fips", "metric_code"),
        )


def validate_state_rows(rows: Iterable[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """Fail closed on state FIPS shape, suppression conservation, and duplicate identity keys."""
    seen: dict[tuple[Any, ...], dict[str, Any]] = {}
    _validate_state_rows_into(rows, seen)
    return list(seen.values())


def _validate_suppression_ledger_rows_into(
    rows: Iterable[Mapping[str, Any]],
    seen: dict[tuple[Any, ...], dict[str, Any]],
) -> None:
    for raw in rows:
        row = _as_row_dict(raw)
        st = str(row["state_fips"])
        if not _STATE_FIPS_RE.fullmatch(st) or st == "00":
            raise ValueError(f"{SUPPRESSION_LEDGER_TABLE}: invalid state_fips {st!r}")
        n_rep = int(row["counties_reporting_ops"])
        n_pub = int(row["counties_published"])
        n_supp = int(row["counties_suppressed_d"])
        n_bounds = int(row["counties_with_derived_bounds"])
        if n_rep < 0 or n_pub < 0 or n_supp < 0 or n_bounds < 0:
            raise ValueError(f"{SUPPRESSION_LEDGER_TABLE}: negative county counts on {row!r}")
        if n_pub + n_supp > n_rep:
            raise ValueError(
                f"{SUPPRESSION_LEDGER_TABLE}: published ({n_pub}) + suppressed ({n_supp}) > reporting ({n_rep})"
            )
        if n_bounds > n_supp:
            raise ValueError(
                f"{SUPPRESSION_LEDGER_TABLE}: derived bounds ({n_bounds}) > suppressed ({n_supp})"
            )
        _insert_dedup_identity(
            seen,
            row,
            table_name=SUPPRESSION_LEDGER_TABLE,
            identity_columns=("census_year", "state_fips", "commodity_group", "metric_code"),
        )


def validate_suppression_ledger_rows(rows: Iterable[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """Fail closed on state FIPS shape (excluding '00'), count monotonicity, and duplicate identity keys."""
    seen: dict[tuple[Any, ...], dict[str, Any]] = {}
    _validate_suppression_ledger_rows_into(rows, seen)
    return list(seen.values())


def _resolve_top_bin_midpoints(
    counties: dict[tuple[Any, ...], dict[str, Any]],
    states: dict[tuple[Any, ...], dict[str, Any]],
) -> None:
    """Refine only the reader's open-bin crossings using published same-year cells."""
    for (year, county, metric), row in counties.items():
        row.setdefault("macdonald_top_bin_basis", None)
        if metric != "macdonald_midpoint_acres" or row["value_sentinel"] != "lower_bound_ge_2000":
            continue
        row["macdonald_top_bin_basis"] = "lower_bound_ge_2000"
        for source, geo, basis in (
            (counties, county, "county_mean"),
            (states, row["state_fips"], "state_mean"),
        ):
            acres = source.get((year, geo, "acres_2000_plus_farms"))
            farms = source.get((year, geo, "ops_2000_plus_acres"))
            if acres is None or farms is None:
                continue
            if any(
                cell["is_suppressed"] or cell["value_sentinel"] != "numeric"
                or cell["value_num"] is None or not isfinite(cell["value_num"])
                for cell in (acres, farms)
            ):
                continue
            if farms["value_num"] <= 0:
                continue
            mean = acres["value_num"] / farms["value_num"]
            if isfinite(mean) and mean >= 2000:
                row.update(value_num=mean, value_raw=f"{mean:.2f}", value_sentinel="numeric", macdonald_top_bin_basis=basis)
                break


def transform_quickstats_projections(
    quickstats_sources: Sequence[QuickStatsSourceLike],
) -> CoaProjectionBundle:
    """Build and validate all 5 QuickStats-derived tables across one or more retained Census archives.

    Validates and deduplicates incrementally per archive, clearing raw lists immediately to keep
    peak RAM bounded across full multi-vintage (2002-2022) runs.
    """
    if not quickstats_sources:
        raise ValueError("Supply at least one retained QuickStats Census archive")

    county_core_seen: dict[tuple[Any, ...], dict[str, Any]] = {}
    demo_seen: dict[tuple[Any, ...], dict[str, Any]] = {}
    livestock_seen: dict[tuple[Any, ...], dict[str, Any]] = {}
    state_seen: dict[tuple[Any, ...], dict[str, Any]] = {}
    ledger_seen: dict[tuple[Any, ...], dict[str, Any]] = {}

    for item in quickstats_sources:
        spec = _coerce_quickstats_input(item)
        if spec.source_url is not None:
            validate_retained_source_url(spec.source_url)
        bundle = build_coa_projections(
            spec.source,
            source_url=spec.source_url,
            source_archive_sha256=spec.source_archive_sha256,
            expected_year=spec.expected_year,
            include_panel_flags=True,
        )
        _validate_county_rows_into(
            bundle.county_core,
            county_core_seen,
            table_name=COUNTY_CORE_TABLE,
            identity_columns=("census_year", "county_geo_key", "metric_code"),
            check_bounds=True,
        )
        bundle.county_core.clear()

        _validate_county_rows_into(
            bundle.producer_demographics,
            demo_seen,
            table_name=PRODUCER_DEMOGRAPHICS_TABLE,
            identity_columns=(
                "census_year",
                "county_geo_key",
                "demographic_dimension",
                "demographic_category",
                "metric_code",
            ),
            check_bounds=False,
            require_race_vintage=True,
        )
        bundle.producer_demographics.clear()

        _validate_county_rows_into(
            bundle.livestock_concentration,
            livestock_seen,
            table_name=LIVESTOCK_CONCENTRATION_TABLE,
            identity_columns=("census_year", "county_geo_key", "species", "metric_code"),
            check_bounds=True,
        )
        bundle.livestock_concentration.clear()

        _validate_state_rows_into(bundle.state_series, state_seen)
        bundle.state_series.clear()

        _validate_suppression_ledger_rows_into(bundle.suppression_ledger, ledger_seen)
        bundle.suppression_ledger.clear()

    _resolve_top_bin_midpoints(county_core_seen, state_seen)
    county_core = list(county_core_seen.values())
    county_core_seen.clear()
    demographics = list(demo_seen.values())
    demo_seen.clear()
    livestock = list(livestock_seen.values())
    livestock_seen.clear()
    state_series = list(state_seen.values())
    state_seen.clear()
    suppression_ledger = list(ledger_seen.values())
    ledger_seen.clear()

    return CoaProjectionBundle(
        county_core=county_core,
        producer_demographics=demographics,
        livestock_concentration=livestock,
        state_series=state_series,
        suppression_ledger=suppression_ledger,
    )


def transform_cdp_profiles(cdp_sources: Sequence[CdpSourceLike]) -> list[dict[str, Any]]:
    """Stream and validate 118th Congressional District Profile rows across retained ``cdp.csv`` inputs."""
    if not cdp_sources:
        raise ValueError("Supply at least one retained NASS cdp.csv archive")

    rows: list[dict[str, Any]] = []
    for item in cdp_sources:
        spec = _coerce_cdp_input(item)
        if spec.source_url is not None:
            validate_retained_source_url(spec.source_url)
        rows.extend(
            iter_cdp_profiles(
                spec.source,
                census_year=spec.census_year,
                congress_session=spec.congress_session,
                source_url=spec.source_url,
                source_archive_sha256=spec.source_archive_sha256,
                include_ranks=False,
            )
        )
    return validate_cdp_rows(rows)


def _write_coa_table(
    rows: list[dict[str, Any]],
    destination: Path,
    schema: pa.Schema,
    *,
    key_column: str,
    secondary_sort: Sequence[str],
    batch_size: int = 1_000,
    max_bytes: int = 256 * 1024,
    memory_limit: str = DEFAULT_DUCKDB_MEMORY_LIMIT,
) -> Path:
    if len(rows) > _DUCKDB_SORT_ROW_THRESHOLD:
        return write_duckdb_sorted_usda_table(
            rows,
            destination,
            schema,
            key_column=key_column,
            secondary_sort=secondary_sort,
            batch_size=batch_size,
            max_bytes=max_bytes,
            memory_limit=memory_limit,
        )
    return write_sorted_usda_table(
        rows,
        destination,
        schema,
        key_column=key_column,
        secondary_sort=secondary_sort,
        batch_size=batch_size,
        max_bytes=max_bytes,
    )


def build_usda_census_ag(
    *,
    quickstats_sources: Sequence[QuickStatsSourceLike],
    cdp_sources: Sequence[CdpSourceLike],
    output_dir: Path,
    memory_limit: str = DEFAULT_DUCKDB_MEMORY_LIMIT,
) -> tuple[Path, ...]:
    """Transform retained NASS QuickStats + CDP archives into 6 sorted, sourceBlocks-compliant Parquet tables."""
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    cdp_rows = transform_cdp_profiles(cdp_sources)
    p_cd118 = _write_coa_table(
        cdp_rows,
        output_dir / f"{CD118_PROFILES_TABLE}.parquet",
        USDA_COA_CD118_PROFILES_SCHEMA,
        key_column="cd_geoid_118",
        secondary_sort=("metric_code", "census_year"),
        memory_limit=memory_limit,
    )
    cdp_rows.clear()

    bundle = transform_quickstats_projections(quickstats_sources)
    p_county_core = _write_coa_table(
        bundle.county_core,
        output_dir / f"{COUNTY_CORE_TABLE}.parquet",
        USDA_COA_COUNTY_CORE_SCHEMA,
        key_column="county_geo_key",
        secondary_sort=("census_year", "metric_group", "metric_code"),
        memory_limit=memory_limit,
    )
    bundle.county_core.clear()

    p_livestock = _write_coa_table(
        bundle.livestock_concentration,
        output_dir / f"{LIVESTOCK_CONCENTRATION_TABLE}.parquet",
        USDA_COA_LIVESTOCK_CONCENTRATION_SCHEMA,
        key_column="county_geo_key",
        secondary_sort=("census_year", "species", "metric_code"),
        memory_limit=memory_limit,
    )
    bundle.livestock_concentration.clear()

    p_demographics = _write_coa_table(
        bundle.producer_demographics,
        output_dir / f"{PRODUCER_DEMOGRAPHICS_TABLE}.parquet",
        USDA_COA_PRODUCER_DEMOGRAPHICS_SCHEMA,
        key_column="county_geo_key",
        secondary_sort=("census_year", "demographic_dimension", "demographic_category", "metric_code"),
        memory_limit=memory_limit,
    )
    bundle.producer_demographics.clear()

    p_state_series = _write_coa_table(
        bundle.state_series,
        output_dir / f"{STATE_SERIES_TABLE}.parquet",
        USDA_COA_STATE_SERIES_SCHEMA,
        key_column="state_fips",
        secondary_sort=("census_year", "metric_group", "metric_code"),
        memory_limit=memory_limit,
    )
    bundle.state_series.clear()

    p_suppression = _write_coa_table(
        bundle.suppression_ledger,
        output_dir / f"{SUPPRESSION_LEDGER_TABLE}.parquet",
        USDA_COA_SUPPRESSION_LEDGER_SCHEMA,
        key_column="state_fips",
        secondary_sort=("census_year", "commodity_group", "metric_code"),
        memory_limit=memory_limit,
    )
    bundle.suppression_ledger.clear()

    return (
        p_cd118,
        p_county_core,
        p_livestock,
        p_demographics,
        p_state_series,
        p_suppression,
    )
