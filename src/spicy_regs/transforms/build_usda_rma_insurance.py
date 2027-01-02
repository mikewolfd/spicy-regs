"""Build deterministic Parquet tables for USDA RMA crop insurance (SOB, Cause of Loss, county-year rollups)."""

from __future__ import annotations

from collections.abc import Iterable, Iterator, Mapping, Sequence
from decimal import Decimal
import hashlib
from pathlib import Path
import re
from tempfile import TemporaryDirectory
from typing import Any

import duckdb
import pyarrow as pa
from spicy_docs.sources.usda_rma import (
    CT_MODERN_VINTAGE_START_YEAR,
    RESIDUAL_COUNTY_CODES,
    iter_colsom,
    iter_sobcov,
)

from spicy_regs.transforms.usda_parquet import (
    DDK_LARGE_TABLE_MAX_BLOCK_BYTES,
    DDK_LARGE_TABLE_RG_MAX_BYTES,
    DDK_LARGE_TABLE_RG_ROWS,
    DDK_MAX_FOOTER_BYTES,
    DEFAULT_DUCKDB_MEMORY_LIMIT,
    write_duckdb_sorted_usda_table,
    write_sorted_usda_table,
)

FAMILY = "usda-rma-insurance"
# Advance only after reviewing claim maturity. Never infer settlement from the clock.
LAST_SETTLED_CROP_YEAR = 2024
CROP_YEAR_FIELDS = (
    pa.field("commodity_year", pa.int16(), nullable=False),
    pa.field("is_settled_crop_year", pa.bool_(), nullable=False),
    pa.field("settlement_status", pa.string(), nullable=False),
)

SOB_TABLE = "usda_rma_sob_county_crop"
COL_TABLE = "usda_rma_cause_of_loss_monthly"
SUMMARY_TABLE = "usda_rma_county_year_summary"

USDA_RMA_SOB_COUNTY_CROP_SCHEMA = pa.schema([
    pa.field("county_fips", pa.string(), nullable=False),
    *CROP_YEAR_FIELDS,
    pa.field("state_fips", pa.string(), nullable=False),
    pa.field("state_abbr", pa.string(), nullable=False),
    pa.field("county_code", pa.string(), nullable=False),
    pa.field("county_name", pa.string(), nullable=False),
    pa.field("county_geo_vintage", pa.string(), nullable=False),
    pa.field("county_fips_2020", pa.string(), nullable=True),
    pa.field("county_fips_2022", pa.string(), nullable=True),
    pa.field("is_residual_all_other_county", pa.bool_(), nullable=False),
    pa.field("commodity_code", pa.string(), nullable=False),
    pa.field("commodity_name", pa.string(), nullable=False),
    pa.field("insurance_plan_code", pa.string(), nullable=False),
    pa.field("insurance_plan_abbr", pa.string(), nullable=False),
    pa.field("coverage_category", pa.string(), nullable=True),
    pa.field("delivery_type", pa.string(), nullable=False),
    pa.field("coverage_level_pct", pa.float64(), nullable=True),
    pa.field("a_and_o_subsidy_usd", pa.decimal128(18, 2), nullable=True),
    pa.field("policies_sold_count", pa.int64(), nullable=True),
    pa.field("policies_earning_prem_count", pa.int64(), nullable=True),
    pa.field("policies_indemnified_count", pa.int64(), nullable=True),
    pa.field("units_earning_prem_count", pa.int64(), nullable=True),
    pa.field("units_indemnified_count", pa.int64(), nullable=True),
    pa.field("quantity_type", pa.string(), nullable=True),
    pa.field("net_reported_quantity", pa.decimal128(18, 2), nullable=True),
    pa.field("insured_acres", pa.decimal128(18, 2), nullable=True),
    pa.field("companion_endorsed_acres", pa.decimal128(18, 2), nullable=True),
    pa.field("liability_amount_usd", pa.decimal128(18, 2), nullable=True),
    pa.field("total_premium_usd", pa.decimal128(18, 2), nullable=True),
    pa.field("subsidy_amount_usd", pa.decimal128(18, 2), nullable=True),
    pa.field("producer_paid_premium_usd", pa.decimal128(18, 2), nullable=True),
    pa.field("state_private_subsidy_usd", pa.decimal128(18, 2), nullable=True),
    pa.field("additional_subsidy_usd", pa.decimal128(18, 2), nullable=True),
    pa.field("efa_premium_discount_usd", pa.decimal128(18, 2), nullable=True),
    pa.field("indemnity_amount_usd", pa.decimal128(18, 2), nullable=True),
    pa.field("indemnity_minus_producer_premium_usd", pa.decimal128(18, 2), nullable=True),
    pa.field("loss_ratio", pa.float64(), nullable=True),
    pa.field("loss_ratio_raw", pa.string(), nullable=True),
    pa.field("loss_ratio_status", pa.string(), nullable=False),
    pa.field("source_archive_sha256", pa.string(), nullable=False),
])

USDA_RMA_CAUSE_OF_LOSS_MONTHLY_SCHEMA = pa.schema([
    pa.field("county_fips", pa.string(), nullable=False),
    *CROP_YEAR_FIELDS,
    pa.field("year_of_loss", pa.int16(), nullable=True),
    pa.field("year_of_loss_raw", pa.string(), nullable=True),
    pa.field("month_of_loss", pa.int16(), nullable=True),
    pa.field("month_of_loss_raw", pa.string(), nullable=True),
    pa.field("month_of_loss_name", pa.string(), nullable=True),
    pa.field("loss_date_status", pa.string(), nullable=False),
    pa.field("state_fips", pa.string(), nullable=False),
    pa.field("state_abbr", pa.string(), nullable=False),
    pa.field("county_code", pa.string(), nullable=False),
    pa.field("county_name", pa.string(), nullable=False),
    pa.field("county_geo_vintage", pa.string(), nullable=False),
    pa.field("county_fips_2020", pa.string(), nullable=True),
    pa.field("county_fips_2022", pa.string(), nullable=True),
    pa.field("is_residual_all_other_county", pa.bool_(), nullable=False),
    pa.field("commodity_code", pa.string(), nullable=False),
    pa.field("commodity_name", pa.string(), nullable=False),
    pa.field("insurance_plan_code", pa.string(), nullable=False),
    pa.field("insurance_plan_abbr", pa.string(), nullable=False),
    pa.field("coverage_category", pa.string(), nullable=True),
    pa.field("stage_code", pa.string(), nullable=True),
    pa.field("cause_of_loss_code", pa.string(), nullable=False),
    pa.field("cause_of_loss_desc", pa.string(), nullable=True),
    pa.field("policies_earning_prem_count", pa.int64(), nullable=True),
    pa.field("policies_indemnified_count", pa.int64(), nullable=True),
    pa.field("net_planted_quantity", pa.decimal128(18, 2), nullable=True),
    pa.field("net_endorsed_acres", pa.decimal128(18, 2), nullable=True),
    pa.field("net_determined_quantity", pa.decimal128(18, 2), nullable=True),
    pa.field("liability_amount_usd", pa.decimal128(18, 2), nullable=True),
    pa.field("total_premium_usd", pa.decimal128(18, 2), nullable=True),
    pa.field("producer_paid_premium_usd", pa.decimal128(18, 2), nullable=True),
    pa.field("subsidy_amount_usd", pa.decimal128(18, 2), nullable=True),
    pa.field("state_private_subsidy_usd", pa.decimal128(18, 2), nullable=True),
    pa.field("additional_subsidy_usd", pa.decimal128(18, 2), nullable=True),
    pa.field("efa_premium_discount_usd", pa.decimal128(18, 2), nullable=True),
    pa.field("indemnity_amount_usd", pa.decimal128(18, 2), nullable=True),
    pa.field("loss_ratio", pa.float64(), nullable=True),
    pa.field("loss_ratio_raw", pa.string(), nullable=True),
    pa.field("loss_ratio_status", pa.string(), nullable=False),
    pa.field("source_archive_sha256", pa.string(), nullable=False),
])

USDA_RMA_COUNTY_YEAR_SUMMARY_SCHEMA = pa.schema([
    pa.field("county_fips", pa.string(), nullable=False),
    *CROP_YEAR_FIELDS,
    pa.field("state_fips", pa.string(), nullable=False),
    pa.field("state_abbr", pa.string(), nullable=False),
    pa.field("county_name", pa.string(), nullable=False),
    pa.field("county_geo_vintage", pa.string(), nullable=False),
    pa.field("county_fips_2020", pa.string(), nullable=True),
    pa.field("county_fips_2022", pa.string(), nullable=True),
    pa.field("is_residual_all_other_county", pa.bool_(), nullable=False),
    pa.field("policies_earning_prem_count", pa.int64(), nullable=True),
    pa.field("policies_indemnified_count", pa.int64(), nullable=True),
    pa.field("insured_acres", pa.decimal128(18, 2), nullable=True),
    pa.field("liability_amount_usd", pa.decimal128(18, 2), nullable=False),
    pa.field("total_premium_usd", pa.decimal128(18, 2), nullable=False),
    pa.field("subsidy_amount_usd", pa.decimal128(18, 2), nullable=False),
    pa.field("producer_paid_premium_usd", pa.decimal128(18, 2), nullable=False),
    pa.field("indemnity_amount_usd", pa.decimal128(18, 2), nullable=False),
    pa.field("indemnity_minus_producer_premium_usd", pa.decimal128(18, 2), nullable=False),
    pa.field("loss_ratio_1yr", pa.float64(), nullable=True),
    pa.field("years_in_5yr_window", pa.int16(), nullable=False),
    pa.field("years_in_10yr_window", pa.int16(), nullable=False),
    pa.field("loss_ratio_5yr_rolling", pa.float64(), nullable=True),
    pa.field("n_years_in_window", pa.int16(), nullable=False),
    pa.field("loss_ratio_10yr_rolling", pa.float64(), nullable=True),
    pa.field("top_cause_of_loss_code", pa.string(), nullable=True),
    pa.field("top_cause_of_loss_desc", pa.string(), nullable=True),
    pa.field("top_cause_indemnity_usd", pa.decimal128(18, 2), nullable=True),
    pa.field("top_cause_indemnity_share", pa.float64(), nullable=True),
    pa.field("source_archive_sha256", pa.string(), nullable=False),
])

SCHEMAS: dict[str, pa.Schema] = {
    COL_TABLE: USDA_RMA_CAUSE_OF_LOSS_MONTHLY_SCHEMA,
    SUMMARY_TABLE: USDA_RMA_COUNTY_YEAR_SUMMARY_SCHEMA,
    SOB_TABLE: USDA_RMA_SOB_COUNTY_CROP_SCHEMA,
}

_DECIMAL_2 = Decimal("0.01")


def _crop_year_fields(year: int) -> dict[str, Any]:
    settled = year <= LAST_SETTLED_CROP_YEAR
    return {
        "commodity_year": year,
        "is_settled_crop_year": settled,
        "settlement_status": "settled" if settled else "preliminary",
    }


def _q2(value: Decimal | None) -> Decimal | None:
    if value is None:
        return None
    return value.quantize(_DECIMAL_2)


def _validate_rma_geo_codes(rec: Mapping[str, Any], *, dataset: str) -> tuple[str, str]:
    """Fail closed if RMA state_code or county_code is missing or non-numeric."""
    raw_state = rec.get("state_code")
    raw_county = rec.get("county_code")
    state_str = "" if raw_state is None else str(raw_state).strip()
    county_str = "" if raw_county is None else str(raw_county).strip()
    if not state_str.isascii() or not state_str.isdigit() or len(state_str) > 2:
        raise ValueError(f"{dataset}: missing or non-numeric state_code {raw_state!r}")
    if not county_str.isascii() or not county_str.isdigit() or len(county_str) > 3:
        raise ValueError(f"{dataset}: missing or non-numeric county_code {raw_county!r}")
    return state_str.zfill(2), county_str.zfill(3)


def _geo_columns(
    *,
    commodity_year: int,
    state_fips: str,
    county_code: str,
) -> tuple[str, str, str | None, str | None, bool]:
    """Compute canonical county_fips (incl. xx999), vintage, and vintage-split FKs."""
    county_fips = f"{state_fips}{county_code}".lower()
    is_residual = county_code in RESIDUAL_COUNTY_CODES
    vintage = "2020_legacy" if commodity_year < CT_MODERN_VINTAGE_START_YEAR else "2022_modern"
    county_fips_2020 = None if (is_residual or vintage != "2020_legacy") else county_fips
    county_fips_2022 = None if (is_residual or vintage != "2022_modern") else county_fips
    return county_fips, vintage, county_fips_2020, county_fips_2022, is_residual


def iter_sob_rows(
    records: Iterable[Mapping[str, Any]],
    *,
    source_archive_sha256: str,
) -> Iterator[dict[str, Any]]:
    """Transform ``spicy_docs.sources.usda_rma.iter_sobcov`` records into SOB schema rows."""
    for rec in records:
        year = int(rec["commodity_year"])
        state_fips, county_code = _validate_rma_geo_codes(rec, dataset="RMA SOBCOV")
        county_fips, vintage, fips_2020, fips_2022, is_residual = _geo_columns(
            commodity_year=year,
            state_fips=state_fips,
            county_code=county_code,
        )
        quantity_type = rec.get("quantity_type")
        net_qty = rec.get("net_reported_quantity")
        # Defense-in-depth units-mixing firewall: Acres ONLY, never # of Clams / Trees / Vines / Colonies.
        insured_acres = (
            _q2(net_qty)
            if (isinstance(quantity_type, str) and quantity_type.strip().casefold() == "acres" and net_qty is not None)
            else None
        )
        total_prem = _q2(rec.get("total_premium"))
        subsidy = _q2(rec.get("subsidy_amount"))
        state_priv = _q2(rec.get("state_private_subsidy"))
        add_sub = _q2(rec.get("additional_subsidy"))
        efa_disc = _q2(rec.get("efa_premium_discount"))
        producer_paid = _q2(rec.get("producer_paid_premium"))
        if producer_paid is None and total_prem is not None and subsidy is not None:
            producer_paid = _q2(
                total_prem
                - subsidy
                - (state_priv or Decimal(0))
                - (add_sub or Decimal(0))
                - (efa_disc or Decimal(0))
            )
        indemnity = _q2(rec.get("indemnity_amount"))

        cov_level = rec.get("coverage_level_pct", rec.get("coverage_level"))
        loss_ratio = rec.get("loss_ratio")
        loss_ratio_status = rec.get("loss_ratio_status") or (
            "zero_premium_undefined"
            if total_prem == Decimal(0)
            else "ok"
            if loss_ratio is not None
            else "missing"
        )
        cov_cat = str(rec.get("coverage_category") or "").strip() or None
        yield {
            "county_fips": county_fips,
            **_crop_year_fields(year),
            "state_fips": state_fips,
            "state_abbr": str(rec.get("state_abbr") or "").strip().upper(),
            "county_code": county_code,
            "county_name": str(rec.get("county_name") or "").strip(),
            "county_geo_vintage": vintage,
            "county_fips_2020": fips_2020,
            "county_fips_2022": fips_2022,
            "is_residual_all_other_county": is_residual,
            "commodity_code": str(rec.get("commodity_code") or "").strip(),
            "commodity_name": str(rec.get("commodity_name") or "").strip(),
            "insurance_plan_code": str(rec.get("insurance_plan_code") or "").strip(),
            "insurance_plan_abbr": str(rec.get("insurance_plan_abbr") or "").strip(),
            "coverage_category": cov_cat,
            "delivery_type": str(rec.get("delivery_type") or "").strip(),
            "coverage_level_pct": float(cov_level) if cov_level is not None else None,
            "a_and_o_subsidy_usd": _q2(rec.get("a_and_o_subsidy_usd")),
            "policies_sold_count": rec.get("policies_sold_count"),
            "policies_earning_prem_count": rec.get("policies_earning_premium_count"),
            "policies_indemnified_count": rec.get("policies_indemnified_count"),
            "units_earning_prem_count": rec.get("units_earning_premium_count"),
            "units_indemnified_count": rec.get("units_indemnified_count"),
            "quantity_type": quantity_type,
            "net_reported_quantity": _q2(net_qty),
            "insured_acres": insured_acres,
            "companion_endorsed_acres": _q2(rec.get("endorsed_companion_acres")),
            "liability_amount_usd": _q2(rec.get("liability_amount")),
            "total_premium_usd": total_prem,
            "subsidy_amount_usd": subsidy,
            "producer_paid_premium_usd": producer_paid,
            "state_private_subsidy_usd": state_priv,
            "additional_subsidy_usd": add_sub,
            "efa_premium_discount_usd": efa_disc,
            "indemnity_amount_usd": indemnity,
            "indemnity_minus_producer_premium_usd": (
                indemnity - producer_paid if indemnity is not None and producer_paid is not None else None
            ),
            "loss_ratio": None if loss_ratio_status == "zero_premium_undefined" else (float(loss_ratio) if loss_ratio is not None else None),
            "loss_ratio_raw": rec.get("loss_ratio_raw"),
            "loss_ratio_status": loss_ratio_status,
            "source_archive_sha256": source_archive_sha256,
        }


def iter_col_rows(
    records: Iterable[Mapping[str, Any]],
    *,
    source_archive_sha256: str,
) -> Iterator[dict[str, Any]]:
    """Transform ``spicy_docs.sources.usda_rma.iter_colsom`` records into COL schema rows."""
    for rec in records:
        year = int(rec["commodity_year"])
        state_fips, county_code = _validate_rma_geo_codes(rec, dataset="RMA COLSOM")
        county_fips, vintage, fips_2020, fips_2022, is_residual = _geo_columns(
            commodity_year=year,
            state_fips=state_fips,
            county_code=county_code,
        )
        total_prem = _q2(rec.get("total_premium"))
        loss_ratio = rec.get("loss_ratio")
        loss_ratio_status = rec.get("loss_ratio_status") or (
            "zero_premium_undefined"
            if total_prem == Decimal(0)
            else "ok"
            if loss_ratio is not None
            else "missing"
        )
        cov_cat = str(rec.get("coverage_category") or "").strip() or None
        cause_desc = str(rec.get("cause_of_loss_description") or "").strip() or None
        loss_date_status = rec.get("loss_date_status") or (
            "ok" if rec.get("year_of_loss") is not None and rec.get("month_of_loss") is not None else "missing"
        )
        yield {
            "county_fips": county_fips,
            **_crop_year_fields(year),
            "year_of_loss": rec.get("year_of_loss"),
            "year_of_loss_raw": rec.get("year_of_loss_raw"),
            "month_of_loss": rec.get("month_of_loss"),
            "month_of_loss_raw": rec.get("month_of_loss_raw"),
            "month_of_loss_name": rec.get("month_of_loss_name"),
            "loss_date_status": loss_date_status,
            "state_fips": state_fips,
            "state_abbr": str(rec.get("state_abbr") or "").strip().upper(),
            "county_code": county_code,
            "county_name": str(rec.get("county_name") or "").strip(),
            "county_geo_vintage": vintage,
            "county_fips_2020": fips_2020,
            "county_fips_2022": fips_2022,
            "is_residual_all_other_county": is_residual,
            "commodity_code": str(rec.get("commodity_code") or "").strip(),
            "commodity_name": str(rec.get("commodity_name") or "").strip(),
            "insurance_plan_code": str(rec.get("insurance_plan_code") or "").strip(),
            "insurance_plan_abbr": str(rec.get("insurance_plan_abbr") or "").strip(),
            "coverage_category": cov_cat,
            "stage_code": rec.get("stage_code"),
            "cause_of_loss_code": str(rec.get("cause_of_loss_code") or "").strip(),
            "cause_of_loss_desc": cause_desc,
            "policies_earning_prem_count": rec.get("policies_earning_premium_count"),
            "policies_indemnified_count": rec.get("policies_indemnified_count"),
            "net_planted_quantity": _q2(rec.get("net_planted_quantity")),
            "net_endorsed_acres": _q2(rec.get("net_endorsed_acres")),
            "net_determined_quantity": _q2(rec.get("net_determined_quantity")),
            "liability_amount_usd": _q2(rec.get("liability_amount")),
            "total_premium_usd": total_prem,
            "producer_paid_premium_usd": _q2(rec.get("producer_paid_premium")),
            "subsidy_amount_usd": _q2(rec.get("subsidy_amount")),
            "state_private_subsidy_usd": _q2(rec.get("state_private_subsidy")),
            "additional_subsidy_usd": _q2(rec.get("additional_subsidy")),
            "efa_premium_discount_usd": _q2(rec.get("efa_premium_discount")),
            "indemnity_amount_usd": _q2(rec.get("indemnity_amount")),
            "loss_ratio": None if loss_ratio_status == "zero_premium_undefined" else (float(loss_ratio) if loss_ratio is not None else None),
            "loss_ratio_raw": rec.get("loss_ratio_raw"),
            "loss_ratio_status": loss_ratio_status,
            "source_archive_sha256": source_archive_sha256,
        }


def _combined_sha256(digests: Sequence[str]) -> str:
    unique = sorted(set(digests))
    if len(unique) == 1:
        return unique[0]
    return hashlib.sha256("\n".join(unique).encode("utf-8")).hexdigest()


def build_county_year_summary(
    sob_parquet: Path,
    col_parquet: Path,
    destination: Path,
    *,
    source_archive_sha256: str,
    memory_limit: str = DEFAULT_DUCKDB_MEMORY_LIMIT,
) -> Path:
    """Compute ``usda_rma_county_year_summary`` from SOB and COL Parquet via bounded-RAM DuckDB."""
    destination = Path(destination)
    with TemporaryDirectory(dir=destination.parent) as scratch:
        spill_dir = Path(scratch) / "spill"
        spill_dir.mkdir()
        conn = duckdb.connect(database=":memory:")
        try:
            conn.execute(f"SET memory_limit = '{memory_limit.replace(chr(39), '')}'")
            conn.execute(f"SET temp_directory = '{str(spill_dir).replace(chr(39), chr(39) * 2)}'")
            query = """
            WITH sob_agg AS (
                SELECT
                    county_fips,
                    commodity_year,
                    bool_and(is_settled_crop_year) AS is_settled_crop_year,
                    any_value(state_fips) AS state_fips,
                    any_value(state_abbr) AS state_abbr,
                    min(county_name) AS county_name,
                    any_value(county_geo_vintage) AS county_geo_vintage,
                    any_value(county_fips_2020) AS county_fips_2020,
                    any_value(county_fips_2022) AS county_fips_2022,
                    bool_or(is_residual_all_other_county) AS is_residual_all_other_county,
                    CAST(SUM(policies_earning_prem_count) AS BIGINT) AS policies_earning_prem_count,
                    CAST(SUM(policies_indemnified_count) AS BIGINT) AS policies_indemnified_count,
                    CAST(SUM(insured_acres) AS DECIMAL(18, 2)) AS insured_acres,
                    CAST(COALESCE(SUM(liability_amount_usd), 0) AS DECIMAL(18, 2)) AS liability_amount_usd,
                    CAST(COALESCE(SUM(total_premium_usd), 0) AS DECIMAL(18, 2)) AS total_premium_usd,
                    CAST(COALESCE(SUM(subsidy_amount_usd), 0) AS DECIMAL(18, 2)) AS subsidy_amount_usd,
                    CAST(COALESCE(SUM(producer_paid_premium_usd), 0) AS DECIMAL(18, 2)) AS producer_paid_premium_usd,
                    CAST(COALESCE(SUM(indemnity_amount_usd), 0) AS DECIMAL(18, 2)) AS indemnity_amount_usd
                FROM read_parquet(?)
                GROUP BY county_fips, commodity_year
            ),
            sob_rolling AS (
                SELECT
                    *,
                    CASE WHEN total_premium_usd > 0
                         THEN CAST(indemnity_amount_usd AS DOUBLE) / CAST(total_premium_usd AS DOUBLE)
                         ELSE NULL END AS loss_ratio_1yr,
                    COUNT(*) OVER w5 AS years_in_5yr_window,
                    COUNT(*) OVER w10 AS years_in_10yr_window,
                    -- One row per county-year. RANGE excludes older years that could mask a gap.
                    CASE WHEN COUNT(*) FILTER (WHERE is_settled_crop_year) OVER w5 = 5
                              AND SUM(total_premium_usd) OVER w5 > 0
                         THEN CAST(SUM(indemnity_amount_usd) OVER w5 AS DOUBLE)
                              / CAST(SUM(total_premium_usd) OVER w5 AS DOUBLE)
                         ELSE NULL END AS loss_ratio_5yr_rolling,
                    COUNT(*) FILTER (WHERE is_settled_crop_year) OVER w10 AS n_years_in_window,
                    CASE WHEN COUNT(*) FILTER (WHERE is_settled_crop_year) OVER w10 = 10
                              AND SUM(total_premium_usd) OVER w10 > 0
                         THEN CAST(SUM(indemnity_amount_usd) OVER w10 AS DOUBLE)
                              / CAST(SUM(total_premium_usd) OVER w10 AS DOUBLE)
                         ELSE NULL END AS loss_ratio_10yr_rolling
                FROM sob_agg
                WINDOW
                    w5 AS (
                        PARTITION BY county_fips
                        ORDER BY commodity_year
                        RANGE BETWEEN 4 PRECEDING AND CURRENT ROW
                    ),
                    w10 AS (
                        PARTITION BY county_fips
                        ORDER BY commodity_year
                        RANGE BETWEEN 9 PRECEDING AND CURRENT ROW
                    )
            ),
            col_causes AS (
                SELECT
                    county_fips,
                    commodity_year,
                    cause_of_loss_code,
                    min(cause_of_loss_desc) AS cause_of_loss_desc,
                    CAST(COALESCE(SUM(indemnity_amount_usd), 0) AS DECIMAL(18, 2)) AS cause_indemnity_usd
                FROM read_parquet(?)
                GROUP BY county_fips, commodity_year, cause_of_loss_code
                HAVING COALESCE(SUM(indemnity_amount_usd), 0) > 0
            ),
            col_ranked AS (
                SELECT
                    county_fips,
                    commodity_year,
                    cause_of_loss_code AS top_cause_of_loss_code,
                    cause_of_loss_desc AS top_cause_of_loss_desc,
                    cause_indemnity_usd AS top_cause_indemnity_usd,
                    SUM(cause_indemnity_usd) OVER (PARTITION BY county_fips, commodity_year) AS total_col_indemnity_usd,
                    ROW_NUMBER() OVER (
                        PARTITION BY county_fips, commodity_year
                        ORDER BY cause_indemnity_usd DESC, cause_of_loss_code ASC
                    ) AS rn
                FROM col_causes
            )
            SELECT
                s.county_fips,
                s.commodity_year,
                s.is_settled_crop_year,
                CASE WHEN s.is_settled_crop_year THEN 'settled' ELSE 'preliminary' END AS settlement_status,
                s.state_fips,
                s.state_abbr,
                s.county_name,
                s.county_geo_vintage,
                s.county_fips_2020,
                s.county_fips_2022,
                s.is_residual_all_other_county,
                s.policies_earning_prem_count,
                s.policies_indemnified_count,
                s.insured_acres,
                s.liability_amount_usd,
                s.total_premium_usd,
                s.subsidy_amount_usd,
                s.producer_paid_premium_usd,
                s.indemnity_amount_usd,
                s.indemnity_amount_usd - s.producer_paid_premium_usd AS indemnity_minus_producer_premium_usd,
                s.loss_ratio_1yr,
                s.years_in_5yr_window,
                s.years_in_10yr_window,
                s.loss_ratio_5yr_rolling,
                s.n_years_in_window,
                s.loss_ratio_10yr_rolling,
                c.top_cause_of_loss_code,
                c.top_cause_of_loss_desc,
                c.top_cause_indemnity_usd,
                CASE WHEN c.total_col_indemnity_usd > 0
                     THEN CAST(c.top_cause_indemnity_usd AS DOUBLE) / CAST(c.total_col_indemnity_usd AS DOUBLE)
                     ELSE NULL END AS top_cause_indemnity_share
            FROM sob_rolling s
            LEFT JOIN col_ranked c
              ON c.county_fips = s.county_fips
             AND c.commodity_year = s.commodity_year
             AND c.rn = 1
            ORDER BY s.county_fips ASC, s.commodity_year ASC
            """
            cur = conn.execute(query, [str(sob_parquet), str(col_parquet)])
            col_names = [desc[0] for desc in cur.description]
            summary_rows = [
                {**dict(zip(col_names, row, strict=True)), "source_archive_sha256": source_archive_sha256}
                for row in cur.fetchall()
            ]
        finally:
            conn.close()

    return write_sorted_usda_table(
        summary_rows,
        destination,
        USDA_RMA_COUNTY_YEAR_SUMMARY_SCHEMA,
        key_column="county_fips",
        secondary_sort=("commodity_year",),
        batch_size=1_000,
        max_bytes=256 * 1024,
    )


def build_usda_rma_insurance(
    *,
    sobcov_sources: Sequence[tuple[Path | bytes, str]],
    colsom_sources: Sequence[tuple[Path | bytes, str]],
    output_dir: Path,
    memory_limit: str = DEFAULT_DUCKDB_MEMORY_LIMIT,
) -> tuple[Path, Path, Path]:
    """Stream SOBCOV and COLSOM archives into sorted ZSTD Parquet tables plus county-year rollups."""
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    def _archive_year(source: Path | bytes) -> int | None:
        if isinstance(source, Path) and (match := re.fullmatch(r"(?:sobcov|colsom)_([0-9]{4})\.zip", source.name)):
            return int(match.group(1))
        return None

    def _all_sob() -> Iterator[dict[str, Any]]:
        for src, sha in sobcov_sources:
            yield from iter_sob_rows(iter_sobcov(src, expected_year=_archive_year(src)), source_archive_sha256=sha)

    def _all_col() -> Iterator[dict[str, Any]]:
        for src, sha in colsom_sources:
            yield from iter_col_rows(iter_colsom(src, expected_year=_archive_year(src)), source_archive_sha256=sha)

    sob_path = write_duckdb_sorted_usda_table(
        _all_sob(),
        output_dir / f"{SOB_TABLE}.parquet",
        USDA_RMA_SOB_COUNTY_CROP_SCHEMA,
        key_column="county_fips",
        secondary_sort=(
            "commodity_year",
            "commodity_code",
            "insurance_plan_code",
            "coverage_category",
            "delivery_type",
            "coverage_level_pct",
        ),
        batch_size=DDK_LARGE_TABLE_RG_ROWS,
        max_bytes=DDK_LARGE_TABLE_RG_MAX_BYTES,
        max_block_bytes=DDK_LARGE_TABLE_MAX_BLOCK_BYTES,
        max_footer_bytes=DDK_MAX_FOOTER_BYTES,
        write_page_index=False,
        memory_limit=memory_limit,
    )
    col_path = write_duckdb_sorted_usda_table(
        _all_col(),
        output_dir / f"{COL_TABLE}.parquet",
        USDA_RMA_CAUSE_OF_LOSS_MONTHLY_SCHEMA,
        key_column="county_fips",
        secondary_sort=(
            "commodity_year",
            "year_of_loss",
            "month_of_loss",
            "commodity_code",
            "insurance_plan_code",
            "coverage_category",
            "cause_of_loss_code",
            "stage_code",
        ),
        batch_size=DDK_LARGE_TABLE_RG_ROWS,
        max_bytes=DDK_LARGE_TABLE_RG_MAX_BYTES,
        max_block_bytes=DDK_LARGE_TABLE_MAX_BLOCK_BYTES,
        max_footer_bytes=DDK_MAX_FOOTER_BYTES,
        write_page_index=False,
        memory_limit=memory_limit,
    )
    all_shas = [sha for _, sha in sobcov_sources] + [sha for _, sha in colsom_sources]
    summary_sha = _combined_sha256(all_shas) if all_shas else hashlib.sha256(b"").hexdigest()
    summary_path = build_county_year_summary(
        sob_path,
        col_path,
        output_dir / f"{SUMMARY_TABLE}.parquet",
        source_archive_sha256=summary_sha,
        memory_limit=memory_limit,
    )
    return (col_path, summary_path, sob_path)
