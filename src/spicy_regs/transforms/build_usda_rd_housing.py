"""Build deterministic Parquet tables for USDA Rural Development Section 515/514 multifamily housing."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable, Mapping
from datetime import date
from decimal import Decimal, InvalidOperation
import io
from pathlib import Path
import re
from typing import Any
import unicodedata

import pyarrow as pa
from spicy_docs.sources.usda_rd_housing import (
    K_SUPPRESSION_THRESHOLD,
    REDACTED_INDIVIDUAL,
    classify_and_redact_entity_name,
    iter_active_projects,
    iter_program_exit,
    iter_tenant_demographics,
    iter_transfers,
    strip_address_pii,
)

from spicy_regs.transforms.usda_parquet import (
    CT_LEGACY_COUNTY_FIPS,
    CT_MODERN_PLANNING_REGION_FIPS,
    STATE_ABBR_TO_FIPS,
    write_sorted_usda_table,
)

FAMILY = "usda-rd-housing"

ACTIVE_PROJECTS_TABLE = "usda_rd_mfh_active_projects"
PROGRAM_EXITS_TABLE = "usda_rd_mfh_program_exits"
TRANSFERS_TABLE = "usda_rd_mfh_transfers"
TENANT_SUMMARY_TABLE = "usda_rd_mfh_tenant_summary"

MIN_VALID_RD_DATE = date(1970, 1, 1)

USDA_RD_MFH_ACTIVE_PROJECTS_SCHEMA = pa.schema([
    pa.field("county_fips", pa.string(), nullable=False),
    pa.field("project_mfis_id", pa.string(), nullable=False),
    pa.field("snapshot_date", pa.date32(), nullable=False),
    pa.field("state_fips", pa.string(), nullable=False),
    pa.field("state_abbr", pa.string(), nullable=False),
    pa.field("county_name", pa.string(), nullable=True),
    pa.field("county_geo_vintage", pa.string(), nullable=False),
    pa.field("county_fips_2020", pa.string(), nullable=True),
    pa.field("county_fips_2022", pa.string(), nullable=True),
    pa.field("zip5", pa.string(), nullable=True),
    pa.field("city", pa.string(), nullable=True),
    pa.field("project_name", pa.string(), nullable=True),
    pa.field("street_address_sanitized", pa.string(), nullable=True),
    pa.field("address_phone_stripped_flag", pa.bool_(), nullable=False),
    pa.field("borrower_id", pa.string(), nullable=True),
    pa.field("borrower_name", pa.string(), nullable=True),
    pa.field("borrower_is_organization", pa.bool_(), nullable=False),
    pa.field("management_agent_name", pa.string(), nullable=True),
    pa.field("management_agent_redacted_pii", pa.bool_(), nullable=False),
    pa.field("program_type", pa.string(), nullable=False),
    pa.field("labor_housing_type", pa.string(), nullable=True),
    pa.field("profit_type_code", pa.string(), nullable=True),
    pa.field("total_units", pa.int32(), nullable=True),
    pa.field("rental_assistance_units", pa.int32(), nullable=True),
    pa.field("section_521_ra_units", pa.int32(), nullable=True),
    pa.field("rup_expiration_date", pa.date32(), nullable=True),
    pa.field("has_stacked_lihtc", pa.bool_(), nullable=True),
    pa.field("is_unstacked_profit_motivated", pa.bool_(), nullable=False),
    pa.field("origination_date", pa.date32(), nullable=True),
    pa.field("date_quarantine_flag", pa.bool_(), nullable=False),
    pa.field("origination_date_raw", pa.string(), nullable=True),
    pa.field("latitude", pa.float64(), nullable=True),
    pa.field("longitude", pa.float64(), nullable=True),
    pa.field("source_sha256", pa.string(), nullable=False),
])

USDA_RD_MFH_PROGRAM_EXITS_SCHEMA = pa.schema([
    pa.field("county_fips", pa.string(), nullable=False),
    pa.field("project_mfis_id", pa.string(), nullable=False),
    pa.field("snapshot_date", pa.date32(), nullable=False),
    pa.field("state_fips", pa.string(), nullable=False),
    pa.field("state_abbr", pa.string(), nullable=False),
    pa.field("county_geo_vintage", pa.string(), nullable=False),
    pa.field("county_fips_2020", pa.string(), nullable=True),
    pa.field("county_fips_2022", pa.string(), nullable=True),
    pa.field("borrower_id", pa.string(), nullable=True),
    pa.field("program_type", pa.string(), nullable=True),
    pa.field("profit_type_code", pa.string(), nullable=True),
    pa.field("total_units", pa.int32(), nullable=True),
    pa.field("rental_assistance_units", pa.int32(), nullable=True),
    pa.field("section_521_ra_units", pa.int32(), nullable=True),
    pa.field("rup_expiration_date", pa.date32(), nullable=True),
    pa.field("estimated_exit_date", pa.date32(), nullable=True),
    pa.field("estimated_exit_year", pa.int16(), nullable=True),
    pa.field("restrictive_clause_expiry_year", pa.int16(), nullable=True),
    pa.field("exit_cohort", pa.string(), nullable=False),
    pa.field("has_stacked_lihtc", pa.bool_(), nullable=True),
    pa.field("is_unstacked_profit_motivated_expiring", pa.bool_(), nullable=False),
    pa.field("date_quarantine_flag", pa.bool_(), nullable=False),
    pa.field("estimated_exit_date_raw", pa.string(), nullable=True),
    pa.field("source_sha256", pa.string(), nullable=False),
])

USDA_RD_MFH_TRANSFERS_SCHEMA = pa.schema([
    pa.field("county_fips", pa.string(), nullable=False),
    pa.field("project_mfis_id", pa.string(), nullable=False),
    pa.field("transfer_seq", pa.int32(), nullable=False),
    pa.field("snapshot_date", pa.date32(), nullable=False),
    pa.field("state_fips", pa.string(), nullable=False),
    pa.field("state_abbr", pa.string(), nullable=False),
    pa.field("transfer_date", pa.date32(), nullable=True),
    pa.field("transfer_date_raw", pa.string(), nullable=True),
    pa.field("date_quarantine_flag", pa.bool_(), nullable=False),
    pa.field("transfer_type", pa.string(), nullable=True),
    pa.field("revitalization_indicator", pa.bool_(), nullable=True),
    pa.field("seller_borrower_id", pa.string(), nullable=True),
    pa.field("buyer_borrower_id", pa.string(), nullable=True),
    pa.field("buyer_name", pa.string(), nullable=True),
    pa.field("buyer_redacted_pii", pa.bool_(), nullable=False),
    pa.field("total_units", pa.int32(), nullable=True),
    pa.field("source_sha256", pa.string(), nullable=False),
])

USDA_RD_MFH_TENANT_SUMMARY_SCHEMA = pa.schema([
    pa.field("county_fips", pa.string(), nullable=False),
    pa.field("project_mfis_id", pa.string(), nullable=False),
    pa.field("snapshot_date", pa.date32(), nullable=False),
    pa.field("state_fips", pa.string(), nullable=False),
    pa.field("state_abbr", pa.string(), nullable=False),
    pa.field("borrower_id", pa.string(), nullable=True),
    pa.field("household_count", pa.int32(), nullable=True),
    pa.field("is_k_suppressed", pa.bool_(), nullable=False),
    pa.field("suppression_threshold", pa.int16(), nullable=False),
    pa.field("over_30pct_income_count", pa.int32(), nullable=True),
    pa.field("no_income_tenants_count", pa.int32(), nullable=True),
    pa.field("elderly_count", pa.int32(), nullable=True),
    pa.field("disabled_count", pa.int32(), nullable=True),
    pa.field("female_headed_count", pa.int32(), nullable=True),
    pa.field("avg_annual_income_usd", pa.decimal128(18, 2), nullable=True),
    pa.field("avg_tenant_rent_usd", pa.decimal128(18, 2), nullable=True),
    pa.field("minority_household_count", pa.int32(), nullable=True),
    pa.field("source_sha256", pa.string(), nullable=False),
])

SCHEMAS: dict[str, pa.Schema] = {
    ACTIVE_PROJECTS_TABLE: USDA_RD_MFH_ACTIVE_PROJECTS_SCHEMA,
    PROGRAM_EXITS_TABLE: USDA_RD_MFH_PROGRAM_EXITS_SCHEMA,
    TENANT_SUMMARY_TABLE: USDA_RD_MFH_TENANT_SUMMARY_SCHEMA,
    TRANSFERS_TABLE: USDA_RD_MFH_TRANSFERS_SCHEMA,
}

_DECIMAL_2 = Decimal("0.01")
_MINORITY_RACE_COLS = (
    "race_code_a_count",
    "race_code_b_count",
    "race_code_i_count",
    "race_code_m_count",
    "race_code_p_count",
)
_SPLIT_HYPHEN_PHONE_RE = re.compile(r"([2-9][0-9]{2})[./-]\s+([0-9]{3}[\s.-][0-9]{4})")
_SPLIT_PAREN_PHONE_RE = re.compile(r"(\([2-9][0-9]{2}\)),?\s+([0-9]{3}[\s.-][0-9]{4})")
_INCOME_SUPPRESSION_TRIGGERS = frozenset(
    {"annual_income_average", "no_income_tenants_count", "average_tenant_rent"}
)


def _canonical_header_key(name: object) -> str:
    if name is None:
        return ""
    norm = unicodedata.normalize("NFKC", str(name)).lstrip("\ufeff").strip().lower()
    return re.sub(r"[^a-z0-9]+", "_", norm).strip("_")


def _read_rd_aux_columns(
    source: Path | bytes,
    field_aliases: Mapping[str, tuple[str, ...]],
) -> dict[int, dict[str, Any]]:
    """Read optional workbook columns not yet emitted by the 20270101.1 reader, keyed by 1-based row_number.

    Only called on already-validated XLSX workbooks (after ``spicy_docs.sources.usda_rd_housing``
    has performed bounded-ZIP and ``defusedxml`` DTD checks).
    """
    from openpyxl import load_workbook

    stream = io.BytesIO(source) if isinstance(source, bytes) else source.open("rb")
    try:
        wb = load_workbook(stream, read_only=True, data_only=True, keep_links=False)
        try:
            ws = wb.worksheets[0]
            ws.reset_dimensions()
            row_iter = ws.iter_rows(values_only=True)
            raw_header = list(next(row_iter, ()))
            header_keys = [_canonical_header_key(col) for col in raw_header]
            idx_map = {key: i for i, key in enumerate(header_keys) if key}
            resolved_cols: dict[str, int] = {}
            for target_key, aliases in field_aliases.items():
                for alias in aliases:
                    if alias in idx_map:
                        resolved_cols[target_key] = idx_map[alias]
                        break
            if not resolved_cols:
                return {}
            aux_by_row: dict[int, dict[str, Any]] = {}
            for row_num, cells in enumerate(row_iter, 2):
                if not any(cell is not None for cell in cells):
                    continue
                extra: dict[str, Any] = {}
                for target_key, col_i in resolved_cols.items():
                    if col_i < len(cells) and cells[col_i] is not None:
                        extra[target_key] = cells[col_i]
                if extra:
                    aux_by_row[row_num] = extra
            return aux_by_row
        finally:
            wb.close()
    finally:
        stream.close()


def _merge_aux(
    records: Iterable[Mapping[str, Any]],
    aux_by_row: Mapping[int, Mapping[str, Any]],
) -> Iterable[dict[str, Any]]:
    for rec in records:
        row_num = rec.get("row_number")
        extra = aux_by_row.get(int(row_num)) if isinstance(row_num, int) else None
        if not extra:
            yield dict(rec)
            continue
        merged = dict(rec)
        for key, val in extra.items():
            if key not in merged or merged[key] is None:
                merged[key] = val
        yield merged


def _parse_date_with_quarantine(
    iso_value: str | None,
    *,
    quarantined_raw: str | None = None,
) -> tuple[date | None, bool, str | None]:
    """Quarantine any date strictly before 1970-01-01 to NULL while retaining raw string."""
    if quarantined_raw:
        return None, True, quarantined_raw
    if not iso_value:
        return None, False, None
    parsed = date.fromisoformat(iso_value[:10])
    if parsed < MIN_VALID_RD_DATE:
        return None, True, parsed.isoformat()
    return parsed, False, parsed.isoformat()


def _parse_yn_bool(value: Any) -> bool | None:
    if value is None:
        return None
    if isinstance(value, bool):
        return value
    text = str(value).strip().casefold()
    if not text:
        return None
    if text in ("y", "yes", "true", "t", "1", "lihtc", "yes - lihtc"):
        return True
    if text in ("n", "no", "false", "f", "0", "none"):
        return False
    return None


def _county_geo_fields(raw_fips: str | None, state_abbr: str | None) -> tuple[str, str, str, str | None, str | None]:
    """Normalize county_fips (with '00000' non-null sort fallback) and split CT vintages."""
    if raw_fips and len(raw_fips) == 5 and raw_fips.isdigit():
        county_fips = raw_fips
        state_fips = raw_fips[:2]
        if raw_fips in CT_LEGACY_COUNTY_FIPS:
            return county_fips, state_fips, "2020_legacy", county_fips, None
        if raw_fips in CT_MODERN_PLANNING_REGION_FIPS:
            return county_fips, state_fips, "2022_modern", None, county_fips
        return county_fips, state_fips, "2022_modern", county_fips, county_fips
    st_abbr = (state_abbr or "").strip().upper()
    state_fips = STATE_ABBR_TO_FIPS.get(st_abbr, "00")
    return "00000", state_fips, "2022_modern", None, None


def _infer_program_type(*, labor_housing_type: str | None, housing_act_section: str | None = None) -> str:
    combined = " ".join(filter(None, (housing_act_section, labor_housing_type))).casefold()
    if "516" in combined:
        return "516"
    if "514" in combined or (labor_housing_type and labor_housing_type.strip().casefold() not in ("", "none", "n/a")):
        return "514"
    if "515" in combined or not combined:
        return "515"
    return "other"


def _is_profit_motivated(profit_type_code: str | None) -> bool:
    if not profit_type_code:
        return False
    low = profit_type_code.strip().casefold()
    if "non-profit" in low or "nonprofit" in low or "public" in low:
        return False
    return ("profit" in low) or low in ("lp", "fp", "limited profit", "full profit")


def _exit_cohort(exit_year: int | None) -> str:
    if exit_year is None or exit_year < 2026:
        return "pre_2026_or_unknown"
    if exit_year <= 2030:
        return "2026_2030"
    if exit_year <= 2035:
        return "2031_2035"
    return "2036_plus"


def _redact_to_null(
    raw_name: Any,
    entity_class: str | None = None,
    *,
    borrower_type: str | None = None,
) -> tuple[str | None, bool, bool]:
    """Return ``(corporate_name_or_none, is_organization, was_redacted_pii)`` fail-closed.

    Defense in depth: NEVER trusts an upstream ``entity_class == "organization"`` claim without
    re-running ``classify_and_redact_entity_name`` on ``raw_name``.
    """
    if raw_name is None or str(raw_name).strip() == "":
        return None, False, False
    if entity_class == "individual" or raw_name == REDACTED_INDIVIDUAL:
        return None, False, True
    cleaned, inferred_class = classify_and_redact_entity_name(raw_name, borrower_type=borrower_type)
    if inferred_class == "organization" and cleaned and cleaned != REDACTED_INDIVIDUAL:
        return cleaned, True, False
    if inferred_class == "absent":
        return None, False, False
    return None, False, True


def _sanitize_address_lines(*raw_lines: Any) -> tuple[str | None, bool]:
    """Re-run ``strip_address_pii`` on each line AND across concatenated lines (catching split phones)."""
    cleaned_parts: list[str] = []
    stripped_any = False
    for line in raw_lines:
        cleaned, stripped = strip_address_pii(line)
        stripped_any = stripped_any or stripped
        if cleaned:
            cleaned_parts.append(cleaned)
    if not cleaned_parts:
        return None, stripped_any
    joined = ", ".join(cleaned_parts)
    # Catch phones split across adjacent address lines (e.g., line1="123 OAK ST 555-", line2="234-5678").
    rejoined_check = " ".join(cleaned_parts)
    rejoined_check = _SPLIT_HYPHEN_PHONE_RE.sub(r"\1-\2", rejoined_check)
    rejoined_check = _SPLIT_PAREN_PHONE_RE.sub(r"\1 \2", rejoined_check)
    final_rejoined, stripped_across = strip_address_pii(rejoined_check)
    if stripped_across:
        return final_rejoined, True
    final_joined, stripped_joined = strip_address_pii(joined)
    return final_joined, (stripped_any or stripped_joined)


def _snapshot_date(raw_iso: str | None, fallback: date) -> date:
    if raw_iso:
        try:
            return date.fromisoformat(raw_iso[:10])
        except ValueError:
            pass
    return fallback


def _q2(val: Any) -> Decimal | None:
    if val is None or isinstance(val, bool):
        return None
    if isinstance(val, Decimal):
        return val.quantize(_DECIMAL_2) if val.is_finite() else None
    text = str(val).strip().replace(",", "").lstrip("$")
    if not text:
        return None
    try:
        dec = Decimal(text)
    except InvalidOperation:
        return None
    return dec.quantize(_DECIMAL_2) if dec.is_finite() else None


def transform_active_projects(
    records: Iterable[Mapping[str, Any]],
    *,
    source_sha256: str,
    default_snapshot_date: date,
) -> tuple[list[dict[str, Any]], dict[str, dict[str, Any]]]:
    """Transform RD Active Projects rows and return an index keyed by ``project_mfis_id``.

    Deduplicates exact-identical ``(project_mfis_id, snapshot_date)`` rows (observed in live
    ``USDA_RD_MFH_Active_Projects`` workbooks such as ``000005033`` / ``SUNNYDALE APTS``) and
    fails closed with ``ValueError`` if two rows share ``(project_mfis_id, snapshot_date)``
    with conflicting field values.
    """
    rows: list[dict[str, Any]] = []
    by_mfis: dict[str, dict[str, Any]] = {}
    seen_by_identity: dict[tuple[str, date], dict[str, Any]] = {}
    for rec in records:
        mfis_id = str(rec["project_mfis_id_key"]).strip().lower()
        state_abbr = str(rec.get("state_abbr") or "").strip().upper()
        county_fips, state_fips, vintage, fips_2020, fips_2022 = _county_geo_fields(
            rec.get("county_fips"), state_abbr
        )
        street_sanitized, transform_stripped = _sanitize_address_lines(
            rec.get("main_address_line1"),
            rec.get("main_address_line2"),
            rec.get("main_address_line3"),
        )
        address_stripped = bool(rec.get("address_pii_stripped")) or transform_stripped

        mgmt_name, _, mgmt_redacted = _redact_to_null(
            rec.get("management_name"), rec.get("management_entity_class")
        )
        borrower_name, borrower_is_org, _ = _redact_to_null(
            rec.get("borrower_name"),
            rec.get("borrower_entity_class"),
            borrower_type=rec.get("borrower_type"),
        )

        quarantined = rec.get("quarantined_dates") or {}
        orig_date, orig_quarantined, orig_raw = _parse_date_with_quarantine(
            rec.get("date_of_operation"),
            quarantined_raw=quarantined.get("date_of_operation"),
        )
        rup_date, rup_q, _ = _parse_date_with_quarantine(
            rec.get("rup_expiration_date"), quarantined_raw=quarantined.get("date_restrictive_clause_expires")
        )
        any_date_quarantined = orig_quarantined or rup_q or bool(rec.get("invalid_upstream_date"))

        has_lihtc = _parse_yn_bool(rec.get("tax_status_indicator"))
        if has_lihtc is None and rec.get("date_tax_credit_expires"):
            has_lihtc = True
        profit_code = rec.get("profit_type_code")
        unstacked_profit = _is_profit_motivated(profit_code) and (has_lihtc is not True)

        snap_date = _snapshot_date(rec.get("report_date"), default_snapshot_date)
        county_name_raw = rec.get("county_name")
        county_name = str(county_name_raw).strip() if county_name_raw and str(county_name_raw).strip() else None
        row = {
            "county_fips": county_fips,
            "project_mfis_id": mfis_id,
            "snapshot_date": snap_date,
            "state_fips": state_fips,
            "state_abbr": state_abbr,
            "county_name": county_name,
            "county_geo_vintage": vintage,
            "county_fips_2020": fips_2020,
            "county_fips_2022": fips_2022,
            "zip5": rec.get("zip_code"),
            "city": rec.get("city"),
            "project_name": rec.get("project_name"),
            "street_address_sanitized": street_sanitized,
            "address_phone_stripped_flag": address_stripped,
            "borrower_id": rec.get("borrower_id"),
            "borrower_name": borrower_name,
            "borrower_is_organization": borrower_is_org,
            "management_agent_name": mgmt_name,
            "management_agent_redacted_pii": mgmt_redacted,
            "program_type": _infer_program_type(labor_housing_type=rec.get("labor_housing_type")),
            "labor_housing_type": rec.get("labor_housing_type"),
            "profit_type_code": profit_code,
            "total_units": rec.get("project_size"),
            "rental_assistance_units": rec.get("rental_assistance_units"),
            "section_521_ra_units": rec.get("section_521_ra_units"),
            "rup_expiration_date": rup_date,
            "has_stacked_lihtc": has_lihtc,
            "is_unstacked_profit_motivated": unstacked_profit,
            "origination_date": orig_date,
            "date_quarantine_flag": any_date_quarantined,
            "origination_date_raw": orig_raw,
            "latitude": rec.get("latitude"),
            "longitude": rec.get("longitude"),
            "source_sha256": source_sha256,
        }
        identity = (mfis_id, snap_date)
        existing = seen_by_identity.get(identity)
        if existing is not None:
            if existing == row:
                continue
            diff_cols = sorted(k for k in row if existing.get(k) != row.get(k))
            raise ValueError(
                f"Conflicting duplicate RD Active Projects row for {identity!r}; differing columns: {diff_cols}"
            )
        seen_by_identity[identity] = row
        rows.append(row)
        by_mfis[mfis_id] = row
    return rows, by_mfis


def transform_program_exits(
    records: Iterable[Mapping[str, Any]],
    *,
    active_by_mfis: Mapping[str, Mapping[str, Any]],
    source_sha256: str,
    default_snapshot_date: date,
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for rec in records:
        mfis_id = str(rec["project_mfis_id_key"]).strip().lower()
        active = active_by_mfis.get(mfis_id)
        state_abbr = str(rec.get("state_abbr") or (active["state_abbr"] if active else "") or "").strip().upper()
        raw_fips = active["county_fips"] if (active and active["county_fips"] != "00000") else rec.get("county_fips")
        county_fips, state_fips, vintage, fips_2020, fips_2022 = _county_geo_fields(raw_fips, state_abbr)

        quarantined = rec.get("quarantined_dates") or {}
        exit_date, exit_q, exit_raw = _parse_date_with_quarantine(
            rec.get("estimated_property_exit_date"),
            quarantined_raw=quarantined.get("estimated_property_exit_date"),
        )
        exit_year = rec.get("estimated_property_exit_year")
        if exit_year is not None and exit_year < MIN_VALID_RD_DATE.year:
            exit_year = None
            exit_q = True
            if exit_raw is None:
                exit_raw = str(rec.get("estimated_property_exit_year"))
        if exit_raw is None and quarantined.get("estimated_property_exit_year"):
            exit_q = True
            exit_raw = str(quarantined["estimated_property_exit_year"])
        if exit_year is None and exit_date is not None:
            exit_year = exit_date.year

        restrictive_year = rec.get("year_restrictive_clause_expires")
        if restrictive_year is not None and restrictive_year < MIN_VALID_RD_DATE.year:
            restrictive_year = None
            exit_q = True

        rup_date, rup_q, _ = _parse_date_with_quarantine(
            rec.get("rup_expiration_date"), quarantined_raw=quarantined.get("date_restrictive_clause_expires")
        )
        if restrictive_year is None and rup_date is not None:
            restrictive_year = rup_date.year
        any_q = exit_q or rup_q or bool(rec.get("invalid_upstream_date"))
        profit_code = active["profit_type_code"] if active else rec.get("borrower_type")
        has_lihtc = _parse_yn_bool(rec.get("tax_credit_indicator"))
        if has_lihtc is None and active is not None:
            has_lihtc = active["has_stacked_lihtc"]
        if has_lihtc is None and rec.get("tax_credit_expires"):
            has_lihtc = True

        cohort = _exit_cohort(exit_year)
        is_expiring_unstacked_profit = (
            _is_profit_motivated(profit_code)
            and (has_lihtc is not True)
            and cohort in ("2026_2030", "2031_2035")
        )
        program_type = (
            _infer_program_type(
                labor_housing_type=active["labor_housing_type"] if active else None,
                housing_act_section=rec.get("housing_act_section"),
            )
            if (rec.get("housing_act_section") or active)
            else None
        )
        rows.append({
            "county_fips": county_fips,
            "project_mfis_id": mfis_id,
            "snapshot_date": _snapshot_date(rec.get("report_date"), default_snapshot_date),
            "state_fips": state_fips,
            "state_abbr": state_abbr,
            "county_geo_vintage": vintage,
            "county_fips_2020": fips_2020,
            "county_fips_2022": fips_2022,
            "borrower_id": rec.get("borrower_id") or (active["borrower_id"] if active else None),
            "program_type": program_type,
            "profit_type_code": profit_code,
            "total_units": rec.get("total_units") if rec.get("total_units") is not None else (
                active["total_units"] if active else None
            ),
            "rental_assistance_units": (
                rec.get("rental_assistance_units")
                if rec.get("rental_assistance_units") is not None
                else (active["rental_assistance_units"] if active else None)
            ),
            "section_521_ra_units": rec.get("section_521_ra_units"),
            "rup_expiration_date": rup_date,
            "estimated_exit_date": exit_date,
            "estimated_exit_year": exit_year,
            "restrictive_clause_expiry_year": restrictive_year,
            "exit_cohort": cohort,
            "has_stacked_lihtc": has_lihtc,
            "is_unstacked_profit_motivated_expiring": is_expiring_unstacked_profit,
            "date_quarantine_flag": any_q,
            "estimated_exit_date_raw": exit_raw,
            "source_sha256": source_sha256,
        })
    return rows


def transform_transfers(
    records: Iterable[Mapping[str, Any]],
    *,
    active_by_mfis: Mapping[str, Mapping[str, Any]],
    source_sha256: str,
    default_snapshot_date: date,
) -> list[dict[str, Any]]:
    seq_counters: dict[str, int] = defaultdict(int)
    rows: list[dict[str, Any]] = []
    for rec in records:
        mfis_raw = rec.get("new_project_mfis_id_key") or rec.get("old_project_mfis_id_key")
        if not mfis_raw:
            raise ValueError(f"RD Transfer row missing project MFIS ID key: {rec!r}")
        mfis_id = str(mfis_raw).strip().lower()
        seq_counters[mfis_id] += 1
        active = active_by_mfis.get(mfis_id) or active_by_mfis.get(
            str(rec.get("old_project_mfis_id_key") or "").strip().lower()
        )
        state_abbr = str(rec.get("state_abbr") or (active["state_abbr"] if active else "") or "").strip().upper()
        raw_fips = active["county_fips"] if (active and active["county_fips"] != "00000") else rec.get("county_fips")
        county_fips, state_fips, _, _, _ = _county_geo_fields(raw_fips, state_abbr)

        tx_date, tx_q, tx_raw = _parse_date_with_quarantine(rec.get("date_action_effective"))
        raw_buyer = rec.get("buyer_name")
        if raw_buyer is None and active is not None:
            raw_buyer = active["borrower_name"]
        buyer_name, _, buyer_redacted = _redact_to_null(raw_buyer, rec.get("buyer_entity_class"))
        revit = _parse_yn_bool(rec.get("revitalization_indicator"))
        rows.append({
            "county_fips": county_fips,
            "project_mfis_id": mfis_id,
            "transfer_seq": seq_counters[mfis_id],
            "snapshot_date": _snapshot_date(rec.get("report_date"), default_snapshot_date),
            "state_fips": state_fips,
            "state_abbr": state_abbr,
            "transfer_date": tx_date,
            "transfer_date_raw": tx_raw,
            "date_quarantine_flag": tx_q,
            "transfer_type": rec.get("action_type_code"),
            "revitalization_indicator": revit,
            "seller_borrower_id": rec.get("old_borrower_id"),
            "buyer_borrower_id": rec.get("new_borrower_id"),
            "buyer_name": buyer_name,
            "buyer_redacted_pii": buyer_redacted,
            "total_units": active["total_units"] if active else None,
            "source_sha256": source_sha256,
        })
    return rows


def _two_sided_cell(count: int | None, household_count: int) -> int | None:
    if count is None:
        return None
    if count == 0:
        return 0
    if count < K_SUPPRESSION_THRESHOLD or (household_count - count) < K_SUPPRESSION_THRESHOLD:
        return None
    return count


def transform_tenant_summary(
    records: Iterable[Mapping[str, Any]],
    *,
    source_sha256: str,
    default_snapshot_date: date,
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for rec in records:
        mfis_id = str(rec["project_mfis_id_key"]).strip().lower()
        state_abbr = str(rec.get("state_abbr") or "").strip().upper()
        county_fips, state_fips, _, _, _ = _county_geo_fields(rec.get("county_fips"), state_abbr)
        hh = rec.get("household_count")
        is_row_suppressed = hh is None or hh < K_SUPPRESSION_THRESHOLD
        suppressed_cols = {str(col) for col in (rec.get("suppressed_columns") or ())}

        if is_row_suppressed:
            over_30 = no_inc = elderly = disabled = female = minority = None
            avg_income = avg_rent = None
        else:
            assert hh is not None
            over_30 = _two_sided_cell(rec.get("over_30_percent_income_count"), hh)
            no_inc = _two_sided_cell(rec.get("no_income_tenants_count"), hh)
            elderly = _two_sided_cell(rec.get("elderly_count"), hh)
            disabled = _two_sided_cell(rec.get("disabled_count"), hh)
            female = _two_sided_cell(rec.get("head_of_household_female_count"), hh)
            avg_income = _q2(rec.get("annual_income_average"))
            avg_rent = _q2(rec.get("average_tenant_rent"))
            # Suppress income & rent averages whenever upper-tail no-income count leaves < 11 earners
            # OR the reader already flagged income/no-income suppression in suppressed_columns.
            raw_no_inc = rec.get("no_income_tenants_count")
            upper_tail_earners_suppressed = (
                (raw_no_inc is not None and raw_no_inc > 0 and 0 < (hh - raw_no_inc) < K_SUPPRESSION_THRESHOLD)
                or bool(suppressed_cols & _INCOME_SUPPRESSION_TRIGGERS)
            )
            if upper_tail_earners_suppressed:
                avg_income = None
                avg_rent = None
            # Only compute minority_household_count if all 5 minority race cells are unsuppressed and safe two-sided.
            race_vals = [rec.get(col) for col in _MINORITY_RACE_COLS]
            if all(v is not None for v in race_vals):
                minority = _two_sided_cell(sum(int(v) for v in race_vals if v is not None), hh)
            else:
                minority = None

        rows.append({
            "county_fips": county_fips,
            "project_mfis_id": mfis_id,
            "snapshot_date": _snapshot_date(rec.get("report_date"), default_snapshot_date),
            "state_fips": state_fips,
            "state_abbr": state_abbr,
            "borrower_id": rec.get("borrower_id"),
            "household_count": hh,
            "is_k_suppressed": is_row_suppressed,
            "suppression_threshold": K_SUPPRESSION_THRESHOLD,
            "over_30pct_income_count": over_30,
            "no_income_tenants_count": no_inc,
            "elderly_count": elderly,
            "disabled_count": disabled,
            "female_headed_count": female,
            "avg_annual_income_usd": avg_income,
            "avg_tenant_rent_usd": avg_rent,
            "minority_household_count": minority,
            "source_sha256": source_sha256,
        })
    return rows


def build_usda_rd_housing(
    *,
    active_projects_source: tuple[Path | bytes, str],
    program_exits_source: tuple[Path | bytes, str],
    transfers_source: tuple[Path | bytes, str],
    tenant_summary_source: tuple[Path | bytes, str],
    output_dir: Path,
    default_snapshot_date: date = date(2026, 12, 31),
) -> tuple[Path, Path, Path, Path]:
    """Transform all 4 RD Section 515/514 workbooks into sorted, PII-hardened ZSTD Parquet tables."""
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    active_raw = list(iter_active_projects(active_projects_source[0]))
    active_aux = _read_rd_aux_columns(
        active_projects_source[0],
        {
            "county_name": ("county_name", "county"),
            "borrower_name": ("borrower_name",),
            "borrower_type": ("borrower_type",),
        },
    )
    active_rows, active_by_mfis = transform_active_projects(
        _merge_aux(active_raw, active_aux),
        source_sha256=active_projects_source[1],
        default_snapshot_date=default_snapshot_date,
    )

    exit_rows = transform_program_exits(
        iter_program_exit(program_exits_source[0]),
        active_by_mfis=active_by_mfis,
        source_sha256=program_exits_source[1],
        default_snapshot_date=default_snapshot_date,
    )

    transfer_raw = list(iter_transfers(transfers_source[0]))
    transfer_aux = _read_rd_aux_columns(
        transfers_source[0],
        {
            "revitalization_indicator": ("revitalization_indicator", "revitilization_indicator"),
            "buyer_name": ("buyer_name", "new_borrower_name"),
        },
    )
    transfer_rows = transform_transfers(
        _merge_aux(transfer_raw, transfer_aux),
        active_by_mfis=active_by_mfis,
        source_sha256=transfers_source[1],
        default_snapshot_date=default_snapshot_date,
    )

    tenant_raw = list(iter_tenant_demographics(tenant_summary_source[0]))
    tenant_aux = _read_rd_aux_columns(
        tenant_summary_source[0],
        {
            "average_tenant_rent": ("average_tenant_rent", "avg_tenant_rent", "tenant_rent_average"),
        },
    )
    tenant_rows = transform_tenant_summary(
        _merge_aux(tenant_raw, tenant_aux),
        source_sha256=tenant_summary_source[1],
        default_snapshot_date=default_snapshot_date,
    )

    p_active = write_sorted_usda_table(
        active_rows,
        output_dir / f"{ACTIVE_PROJECTS_TABLE}.parquet",
        USDA_RD_MFH_ACTIVE_PROJECTS_SCHEMA,
        key_column="county_fips",
        secondary_sort=("project_mfis_id",),
        batch_size=1_000,
        max_bytes=256 * 1024,
    )
    p_exits = write_sorted_usda_table(
        exit_rows,
        output_dir / f"{PROGRAM_EXITS_TABLE}.parquet",
        USDA_RD_MFH_PROGRAM_EXITS_SCHEMA,
        key_column="county_fips",
        secondary_sort=("estimated_exit_year", "project_mfis_id"),
        batch_size=1_000,
        max_bytes=256 * 1024,
    )
    p_tenant = write_sorted_usda_table(
        tenant_rows,
        output_dir / f"{TENANT_SUMMARY_TABLE}.parquet",
        USDA_RD_MFH_TENANT_SUMMARY_SCHEMA,
        key_column="county_fips",
        secondary_sort=("project_mfis_id",),
        batch_size=1_000,
        max_bytes=256 * 1024,
    )
    p_transfers = write_sorted_usda_table(
        transfer_rows,
        output_dir / f"{TRANSFERS_TABLE}.parquet",
        USDA_RD_MFH_TRANSFERS_SCHEMA,
        key_column="county_fips",
        secondary_sort=("transfer_date", "project_mfis_id", "transfer_seq"),
        batch_size=1_000,
        max_bytes=256 * 1024,
    )
    return (p_active, p_exits, p_tenant, p_transfers)
