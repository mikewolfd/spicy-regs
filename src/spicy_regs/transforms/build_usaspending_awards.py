"""Build one fiscal year at a time, keeping prime actions and first-tier reports separate."""

from __future__ import annotations

import json
import os
import re
from collections.abc import Mapping
from contextlib import nullcontext
from dataclasses import dataclass
from datetime import date
from decimal import Context, Decimal, DecimalException, Inexact, InvalidOperation, Overflow, Rounded
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import BinaryIO

import duckdb
import pyarrow as pa

from spicy_regs.duckdb_settings import max_temp_directory_size, memory_limit as validated_memory_limit
from spicy_regs.enclave_sidecar import EnclaveParquetWriter, validate_enclave_dir
from spicy_regs.parquet_layout import TableLayoutPolicy
from spicy_regs.parquet_rows import stage_partition, write_rows
from spicy_regs.sources.publication import TARGET_PARTITION_SHARD_MAX_BYTES
from spicy_regs.transforms.government_source_shapes import write_duckdb_native

MONEY = pa.decimal128(38, 2)
TEXT = pa.string()
DEFAULT_MAX_PART_BYTES = TARGET_PARTITION_SHARD_MAX_BYTES
SUMMARY_MEMORY_LIMIT_ENV = "SPICY_REGS_USASPENDING_SUMMARY_MEMORY_LIMIT"
DEFAULT_SUMMARY_MEMORY_LIMIT = "2GB"
MIN_FISCAL_YEAR = 2008
_AGENCY_CODE_RE = re.compile(r"[0-9]{3,4}")
_ASCII_DIGITS_RE = re.compile(r"[0-9]+")
_US_ZIP_COUNTRIES = frozenset(
    {"USA", "US", "UNITED STATES", "PRI", "PR", "VIR", "VI", "GUM", "GU", "ASM", "AS", "MNP", "MP"}
)
_US_ZIP_STATES = frozenset(
    {
        "AL",
        "AK",
        "AZ",
        "AR",
        "CA",
        "CO",
        "CT",
        "DE",
        "DC",
        "FL",
        "GA",
        "HI",
        "ID",
        "IL",
        "IN",
        "IA",
        "KS",
        "KY",
        "LA",
        "ME",
        "MD",
        "MA",
        "MI",
        "MN",
        "MS",
        "MO",
        "MT",
        "NE",
        "NV",
        "NH",
        "NJ",
        "NM",
        "NY",
        "NC",
        "ND",
        "OH",
        "OK",
        "OR",
        "PA",
        "RI",
        "SC",
        "SD",
        "TN",
        "TX",
        "UT",
        "VT",
        "VA",
        "WA",
        "WV",
        "WI",
        "WY",
        "PR",
        "VI",
        "GU",
        "AS",
        "MP",
        "AE",
        "AA",
        "AP",
    }
)


def max_fiscal_year(today: date | None = None) -> int:
    """Return the upper supported USAspending fiscal year (at least FY2027)."""
    current = date.today() if today is None else today
    return max(2027, current.year + 1)


def _blank_to_none(value: str | None) -> str | None:
    """Convert missing, empty, or whitespace-only CSV values to SQL NULL while preserving non-blank text."""
    if value is None:
        return None
    return value if value.strip() else None


def _normalize_postal_code(
    raw_zip: str | None,
    *,
    country: str | None = None,
    state: str | None = None,
) -> str | None:
    """Convert blank postal codes to NULL and restore stripped leading zeros for US ZIP / ZIP+4 values."""
    value = _blank_to_none(raw_zip)
    if value is None:
        return None
    stripped = value.strip()
    country_code = (country or "").strip().upper()
    state_code = (state or "").strip().upper()
    if country_code:
        is_us = country_code in _US_ZIP_COUNTRIES
    else:
        is_us = state_code in _US_ZIP_STATES
    if not is_us:
        return stripped
    if _ASCII_DIGITS_RE.fullmatch(stripped) and not stripped.startswith("0"):
        if len(stripped) == 4:
            return stripped.zfill(5)
        if len(stripped) == 3 and 501 <= int(stripped) <= 999:
            return stripped.zfill(5)
        if len(stripped) == 8:
            return stripped.zfill(9)
        if len(stripped) == 7 and 501 <= int(stripped[:3]) <= 999:
            return stripped.zfill(9)
    elif "-" in stripped:
        left, sep, right = stripped.partition("-")
        if (
            _ASCII_DIGITS_RE.fullmatch(left)
            and _ASCII_DIGITS_RE.fullmatch(right)
            and not left.startswith("0")
            and len(right) == 4
            and (len(left) == 4 or (len(left) == 3 and 501 <= int(left) <= 999))
        ):
            return f"{left.zfill(5)}{sep}{right}"
    return stripped


_US_CD_STATES = _US_ZIP_STATES - {"AE", "AA", "AP"}
_CD_PREFIXED_RE = re.compile(r"([A-Za-z]{2})-([0-9]{1,2})")
_CD_DIGITS_RE = re.compile(r"[0-9]{1,2}")


def _normalize_place_of_performance_cd(
    raw_cd: str | None,
    *,
    state: str | None = None,
    country: str | None = None,
) -> str | None:
    """Normalize subaward congressional districts to ``ST-DD`` when US state is known; fail closed otherwise."""
    value = _blank_to_none(raw_cd)
    if value is None:
        return None
    stripped = value.strip()
    country_code = (country or "").strip().upper()
    if match := _CD_PREFIXED_RE.fullmatch(stripped):
        prefix_state = match.group(1).upper()
        is_us = country_code in _US_ZIP_COUNTRIES if country_code else prefix_state in _US_CD_STATES
        if is_us and prefix_state in _US_CD_STATES:
            return f"{prefix_state}-{match.group(2).zfill(2)}"
        return stripped
    if _CD_DIGITS_RE.fullmatch(stripped):
        state_code = (state or "").strip().upper()
        is_us = country_code in _US_ZIP_COUNTRIES if country_code else state_code in _US_CD_STATES
        if is_us and state_code in _US_CD_STATES:
            return f"{state_code}-{stripped.zfill(2)}"
    return stripped


_TRANSACTIONS_LAYOUT = TableLayoutPolicy(
    32_768,
    ("raw_cells_json", "transaction_key", "award_key"),
    omit_statistics=("raw_cells_json", "transaction_key", "award_key"),
)
TRANSACTIONS = "usaspending_transactions"
AWARDS = "usaspending_awards"
MEMBERS = "usaspending_archive_members"
SUBAWARDS = "usaspending_subawards"
ENCLAVE_FILENAME = "usaspending_individual_enclave.parquet"
ENCLAVE_SCHEMA = pa.schema(
    [
        ("record_kind", TEXT),
        ("transaction_key", TEXT),
        ("subaward_number", TEXT),
        ("award_key", TEXT),
        ("fiscal_year", pa.int32()),
        ("awarding_agency_code", TEXT),
        ("award_family", TEXT),
        ("action_date", pa.date32()),
        ("federal_action_obligation", MONEY),
        ("recipient_uei", TEXT),
        ("raw_recipient_name", TEXT),
        ("raw_recipient_dba", TEXT),
        ("raw_address_line_1", TEXT),
        ("raw_address_line_2", TEXT),
        ("raw_city", TEXT),
        ("raw_state", TEXT),
        ("raw_zip", TEXT),
        ("business_types_code", TEXT),
        ("business_types_description", TEXT),
        ("record_type_code", TEXT),
    ]
)
COMMON = [
    ("archive_sha256", TEXT),
    ("archive_url", TEXT),
    ("archive_version", TEXT),
    ("award_family", TEXT),
    ("fiscal_year", pa.int32()),
    ("awarding_agency_code", TEXT),
]
LOCATION = [
    ("source_member", TEXT),
    ("source_member_sha256", TEXT),
    ("record_number", pa.int64()),
    ("line_start", pa.int64()),
    ("line_end", pa.int64()),
]
PRIME_IDS = [("award_id_piid", TEXT), ("award_id_fain", TEXT), ("award_id_uri", TEXT), ("record_type_code", TEXT)]
JOINS = [
    ("recipient_uei", TEXT),
    ("funding_agency_code", TEXT),
    ("naics_code", TEXT),
    ("recipient_zip", TEXT),
    ("place_of_performance_cd", TEXT),
]
TOTALS = [
    ("publisher_overall_award_obligated_amount", MONEY),
    ("publisher_overall_award_outlayed_amount", MONEY),
]
SCHEMAS = {
    TRANSACTIONS: pa.schema(
        COMMON
        + [
            ("transaction_key", TEXT),
            ("award_key", TEXT),
            ("action_date", pa.date32()),
            ("federal_action_obligation", MONEY),
        ]
        + TOTALS
        + PRIME_IDS
        + JOINS
        + [
            ("recipient_name", TEXT),
            ("recipient_state_code", TEXT),
            ("place_of_performance_state_name", TEXT),
            ("award_type_code", TEXT),
            ("modification_number", TEXT),
            ("last_modified_date", TEXT),
            ("correction_delete_indicator_code", TEXT),
        ]
        + LOCATION
        + [("raw_cells_json", TEXT), ("transaction_number", TEXT)]
    ),
    AWARDS: pa.schema(
        COMMON
        + [
            ("award_key", TEXT),
            ("selected_transaction_count", pa.int64()),
            ("selected_fy_obligations", MONEY),
        ]
        + TOTALS
        + PRIME_IDS
        + JOINS
        + [
            ("first_selected_action_date", pa.date32()),
            ("last_selected_action_date", pa.date32()),
            ("award_type_code", TEXT),
            ("obligation_transaction_key", TEXT),
        ]
    ),
    MEMBERS: pa.schema(
        COMMON
        + [
            ("source_member", TEXT),
            ("source_member_sha256", TEXT),
            ("row_count", pa.int64()),
            ("header_json", TEXT),
            ("added_columns_json", TEXT),
            ("missing_columns_json", TEXT),
        ]
    ),
    SUBAWARDS: pa.schema(
        COMMON
        + [
            ("parent_award_key", TEXT),
            ("prime_award_piid", TEXT),
            ("prime_award_fain", TEXT),
            ("prime_awardee_uei", TEXT),
            ("funding_agency_code", TEXT),
            ("prime_award_naics_code", TEXT),
            ("subaward_sam_report_id", TEXT),
            ("subaward_number", TEXT),
            ("subaward_action_date", pa.date32()),
            ("subaward_amount", MONEY),
            ("subawardee_uei", TEXT),
            ("subawardee_zip", TEXT),
            ("place_of_performance_cd", TEXT),
        ]
        + LOCATION
    ),
}


_PLAIN_MONEY_RE = re.compile(r"-?[0-9]+(?:\.[0-9]{1,2})?")
_SCI_MONEY_RE = re.compile(r"-?[0-9]+(?:\.[0-9]+)?[eE][+-]?[0-9]+")
_MONEY_CONTEXT = Context(prec=40, traps=[Inexact, Rounded, Overflow, InvalidOperation])
REDACTED_RECIPIENT_NAME = "REDACTED DUE TO PII"
_SEGMENT_SPLIT_RE = re.compile(r"[;,|:/]+")
_CODE_SPLIT_RE = re.compile(r"[\s;,|:/]+")
_INDIVIDUAL_DESC_RE = re.compile(
    r"^(?:P\s*[-–:]\s*)?INDIVIDUALS?(?:\s+RECIPIENTS?)?(?:\s*\(P\))?$",
    re.IGNORECASE,
)
_FABS_BUSINESS_CODE_RE = re.compile(r"[A-X]{1,3}")
_RAW_INDIVIDUAL_PII_FIELDS = frozenset(
    {
        "recipient_name",
        "recipient_name_raw",
        "recipient_doing_business_as_name",
        "recipient_parent_name",
        "recipient_parent_name_raw",
        "recipient_address_line_1",
        "recipient_address_line_2",
        "recipient_city_code",
        "recipient_city_name",
        "recipient_zip_code",
        "recipient_zip_last_4_code",
        "recipient_zip_4_code",
        "recipient_foreign_city_name",
        "recipient_foreign_province_name",
        "recipient_foreign_postal_code",
        "recipient_phone_number",
        "recipient_fax_number",
        "primary_place_of_performance_city_name",
        "primary_place_of_performance_zip_4",
        "highly_compensated_officer_1_name",
        "highly_compensated_officer_2_name",
        "highly_compensated_officer_3_name",
        "highly_compensated_officer_4_name",
        "highly_compensated_officer_5_name",
    }
)
_PII_KEY_TOKEN_RE = re.compile(r"(?:^|_)(?:name|address|street|zip|city|phone|fax)(?:$|_)")
_SAFE_NON_PERSONAL_KEY_PREFIXES = ("awarding_", "funding_", "cfda_", "program_", "award_")


def _is_raw_pii_key(key: str) -> bool:
    lower = key.lower()
    if lower in _RAW_INDIVIDUAL_PII_FIELDS:
        return True
    if lower.startswith(_SAFE_NON_PERSONAL_KEY_PREFIXES):
        return False
    return bool(_PII_KEY_TOKEN_RE.search(lower))


def _is_individual_business_type_desc(value: str) -> bool:
    return any(_INDIVIDUAL_DESC_RE.fullmatch(segment.strip()) for segment in _SEGMENT_SPLIT_RE.split(value))


def _is_individual_business_type_code(value: str) -> bool:
    # FABS business_types_code carries 1-3 uppercase single-letter SF-424 codes (A-X); 'P' denotes Individual.
    return any(
        bool(_FABS_BUSINESS_CODE_RE.fullmatch(token)) and "P" in token
        for segment in _CODE_SPLIT_RE.split(value)
        if (token := segment.strip().upper())
    )


def _prefer_unredacted_name(raw: Mapping[str, str]) -> str | None:
    primary = raw.get("recipient_name")
    fallback = raw.get("recipient_name_raw")
    for candidate in (primary, fallback):
        if candidate and REDACTED_RECIPIENT_NAME not in candidate.upper():
            return candidate
    return primary or fallback


def _is_individual_recipient(raw: Mapping[str, str], *, assistance: bool) -> bool:
    """Fail-closed screen identifying individual-person recipients and publisher PII redactions."""
    if any(
        REDACTED_RECIPIENT_NAME in (raw.get(field) or "").upper() for field in ("recipient_name", "recipient_name_raw")
    ):
        return True
    if not assistance:
        return _is_individual_business_type_desc(raw.get("organizational_type") or "")
    if (raw.get("record_type_code") or "").strip() == "3":
        return True
    if _is_individual_business_type_desc(raw.get("business_types_description") or ""):
        return True
    return _is_individual_business_type_code(raw.get("business_types_code") or "")


_SOLE_PROPRIETOR = re.compile(r"\bSOLE[ -]PROPRIETOR(?:SHIP)?S?\b", re.I)
_BUSINESS_NAME = re.compile(
    r"\b(?:INC(?:ORPORATED)?|CORP(?:ORATION)?|L\.?L\.?C|L\.?L\.?P|L\.?P\.?|PLC|LTD|LIMITED|CO|COMPANY|COMPANIES|P\.?C|"
    r"PLLC|UNIVERSITY|COLLEGE|SCHOOL|DISTRICT|FOUNDATION|INSTITUTE|ASSOCIATION|HOSPITAL|BANK|TRUST|"
    r"CITY|COUNTY|STATE|DEPARTMENT|GOVERNMENT|AUTHORITY|TRIBE|COUNCIL|CHURCH|CENTER|SERVICES|SOCIETY|VENTURE)\b|,\s*THE\s*\.?$", re.I
)
_DBA = re.compile(r"\b(?:D[./ ]?B[./ ]?A|DOING BUSINESS AS)\b", re.I)
_NAME_PART = r"[^\W\d_](?:[^\W\d_]|[.'’ -])*"
_INVERTED_NAME = re.compile(rf"{_NAME_PART},\s*{_NAME_PART}(?:,\s*(?:JR|SR|II|III|IV)\.?)?", re.I)


def _limit_zip(raw: Mapping[str, str]) -> bool:
    """Screen for residential ZIP+4 risk without reclassifying the public business name."""
    if (raw.get("sole_proprietorship") or "").strip().upper() in {"Y", "YES", "T", "TRUE", "1"}:
        return True
    if any(_SOLE_PROPRIETOR.search(raw.get(k) or "") for k in ("organizational_type", "business_types_description")):
        return True
    for key in ("recipient_name", "recipient_name_raw"):
        name = (raw.get(key) or "").strip()
        legal = _DBA.split(name, maxsplit=1)[0].strip(" ,.-")
        if _BUSINESS_NAME.search(legal):
            continue
        if _INVERTED_NAME.fullmatch(legal) or _DBA.search(name):
            return True
    return bool((raw.get("recipient_doing_business_as_name") or "").strip()) and not _BUSINESS_NAME.search(
        raw.get("recipient_name") or ""
    )


def _is_individual_subawardee(raw: Mapping[str, str]) -> bool:
    """Identify individual subrecipients so residential subawardee ZIPs are suppressed."""
    if REDACTED_RECIPIENT_NAME in (raw.get("subawardee_name") or "").upper():
        return True
    return _is_individual_business_type_desc(raw.get("subawardee_business_types") or "")


def money(raw: str, *, required: bool = False) -> Decimal | None:
    """Exact signed USD, retaining blank as unknown without rounding."""
    if raw == "" and not required:
        return None
    if _PLAIN_MONEY_RE.fullmatch(raw):
        try:
            value = _MONEY_CONTEXT.create_decimal(raw)
        except DecimalException:
            raise ValueError("USAspending money exceeds DECIMAL(38,2)") from None
        if value.copy_abs() >= Decimal("1e36"):
            raise ValueError("USAspending money exceeds DECIMAL(38,2)")
        return value
    if _SCI_MONEY_RE.fullmatch(raw):
        try:
            value = _MONEY_CONTEXT.normalize(_MONEY_CONTEXT.create_decimal(raw))
        except Overflow:
            raise ValueError("USAspending money exceeds DECIMAL(38,2)") from None
        except DecimalException:
            raise ValueError("USAspending money must be a literal decimal with at most two fractional digits") from None
        if value.copy_abs() >= Decimal("1e36"):
            raise ValueError("USAspending money exceeds DECIMAL(38,2)")
        exponent = value.as_tuple().exponent
        if not isinstance(exponent, int) or exponent < -2:
            raise ValueError("USAspending money must be a literal decimal with at most two fractional digits")
        quantum = Decimal("0.01") if exponent < 0 else Decimal(1)
        return value.quantize(quantum, context=_MONEY_CONTEXT)
    raise ValueError("USAspending money must be a literal decimal with at most two fractional digits")


@dataclass
class ArchiveStream:
    """Count source events independently of the converter. Only EOF verifies the closing ZIP pin."""

    original: BinaryIO
    sha256: str
    award_family: str
    members: int = 0
    rows: int = 0
    complete: bool = False

    def __iter__(self):
        from spicy_docs.sources.usaspending_awards import AwardMember, iter_award_archive

        for item in iter_award_archive(self.original, sha256=self.sha256, award_family=self.award_family):
            if isinstance(item, AwardMember):
                self.members += 1
            else:
                self.rows += 1
            yield item
        self.complete = True


def _events(archive):
    # Also accept the wheel's already-collected TransactionArchive for small local callers.
    if isinstance(archive, ArchiveStream):
        yield from archive
        return
    rows = iter(archive.rows)
    row = next(rows, None)
    for member in archive.members:
        yield member
        while row is not None and row.member == member.name:
            yield row
            row = next(rows, None)
    if row is not None:
        raise ValueError("Transaction has no matching member")


# Legacy FABS codes (02-11) plus FY2026+ GSDM codes (F001-F010) from fedspendingtransparency/usaspending-api.
_ASSISTANCE_TYPES = {f"{n:02d}" for n in range(2, 12)} | {f"F{n:03d}" for n in range(1, 11)}
_LOAN_ASSISTANCE_TYPES = frozenset({"07", "08", "F003", "F004"})
_PRIME_REQUIRED = {
    "total_outlayed_amount_for_overall_award",
    "recipient_uei",
    "recipient_name",
    "recipient_state_code",
    "primary_place_of_performance_state_name",
    "funding_agency_code",
    "modification_number",
}
_OPPOSITE_ID = {"contracts": "award_id_fain", "assistance": "award_id_piid"}
_REQUIRED = {
    "assistance": _PRIME_REQUIRED
    | {
        "award_id_fain",
        "total_obligated_amount",
        "correction_delete_indicator_code",
        "assistance_type_code",
        "record_type_code",
    },
    "contracts": _PRIME_REQUIRED
    | {"award_id_piid", "total_dollars_obligated", "award_or_idv_flag", "award_type_code", "idv_type_code"},
    "sub_contracts": {"prime_award_awarding_agency_code"},
    "sub_assistance": {"prime_award_awarding_agency_code"},
}


def is_all_agency(value: object) -> bool:
    """Return True when ``value`` denotes an all-agency USAspending archive selection."""
    return isinstance(value, str) and value.strip().lower() == "all"


def _valid_agency_code(value: object) -> str:
    code = value.strip() if isinstance(value, str) else ""
    if not code or code.lower() == "all" or not _AGENCY_CODE_RE.fullmatch(code):
        raise ValueError("All-agency record lacks a valid awarding agency code")
    return code


def _action(raw, base, *, sub):
    field = "subaward_action_date" if sub else "action_date"
    action = date.fromisoformat(raw[field])
    year = base["fiscal_year"]
    agency = raw["prime_award_awarding_agency_code" if sub else "awarding_agency_code"]
    if action.year + (action.month >= 10) != year or raw.get(field + "_fiscal_year", str(year)) != str(year):
        raise ValueError("Record lies outside the declared awarding agency/fiscal year")
    if is_all_agency(base["awarding_agency_code"]):
        return action, _valid_agency_code(agency)
    if agency != base["awarding_agency_code"]:
        raise ValueError("Record lies outside the declared awarding agency/fiscal year")
    return action, agency


def _contract_type(raw):
    # Orders and their indefinite delivery vehicles share letters but use different source columns.
    flag, award, vehicle = raw["award_or_idv_flag"], raw["award_type_code"], raw["idv_type_code"]
    if flag == "AWARD" and award in {"A", "B", "C", "D"} and vehicle == "":
        return award
    if flag == "IDV" and award == "" and vehicle in {"A", "B", "C", "D", "E"}:
        return f"IDV_{vehicle}"
    raise ValueError("Inconsistent contract flag, award type or IDV type")


def _transaction(raw, base, *, enclave_writer: EnclaveParquetWriter | None = None):
    from spicy_docs.sources.usaspending_awards import pii_filtered_fields

    assistance = base["award_family"] == "assistance"
    prefix = "assistance" if assistance else "contract"
    key, award = raw[f"{prefix}_transaction_unique_key"], raw[f"{prefix}_award_unique_key"]
    if not key.strip() or not award.strip():
        raise ValueError("Missing transaction/award identity")
    if assistance:
        code = raw["assistance_type_code"]
        if code not in _ASSISTANCE_TYPES:
            raise ValueError("Transaction type differs from the selected award family")
        # A loan's face value and subsidy cost are separate measures, never fallback obligations.
        obligation_required = code not in _LOAN_ASSISTANCE_TYPES
    else:
        code = _contract_type(raw)
        obligation_required = raw["award_or_idv_flag"] == "AWARD"
    correction_code = _blank_to_none(raw.get("correction_delete_indicator_code"))
    if correction_code not in {None, "C"}:
        raise ValueError("A deleted or unknown correction code requires reconciliation before full-snapshot use")
    if assistance and raw["record_type_code"] == "1":
        # Aggregate assistance has a URI instead of a FAIN. Never present it as an individual award.
        if not raw.get("award_id_uri", "").strip() or raw["award_id_fain"].strip():
            raise ValueError("Aggregate assistance requires its own URI and no FAIN")
    elif assistance and raw["record_type_code"] not in {"2", "3"}:
        raise ValueError("Unknown assistance record type")
    elif not raw["award_id_fain" if assistance else "award_id_piid"].strip():
        raise ValueError("Missing PIID or FAIN identity")
    action_date, awarding_agency_code = _action(raw, base, sub=False)
    obligation = money(raw["federal_action_obligation"], required=obligation_required)
    is_individual = _is_individual_recipient(raw, assistance=assistance)
    raw_zip = raw.get("recipient_zip_code" if assistance else "recipient_zip_4_code")
    if enclave_writer is not None:
        addr1 = raw.get("recipient_address_line_1")
        addr2 = raw.get("recipient_address_line_2")
        has_street = bool((addr1 or "").strip() or (addr2 or "").strip())
        if is_individual or has_street:
            enclave_writer.write_row(
                {
                    "record_kind": "prime_individual" if is_individual else "prime_business_address",
                    "transaction_key": key,
                    "subaward_number": None,
                    "award_key": award,
                    "fiscal_year": base["fiscal_year"],
                    "awarding_agency_code": awarding_agency_code,
                    "award_family": base["award_family"],
                    "action_date": action_date,
                    "federal_action_obligation": obligation,
                    "recipient_uei": raw["recipient_uei"],
                    "raw_recipient_name": _prefer_unredacted_name(raw),
                    "raw_recipient_dba": raw.get("recipient_doing_business_as_name"),
                    "raw_address_line_1": addr1,
                    "raw_address_line_2": addr2,
                    "raw_city": raw.get("recipient_city_name"),
                    "raw_state": raw.get("recipient_state_code"),
                    "raw_zip": raw_zip,
                    "business_types_code": raw.get("business_types_code"),
                    "business_types_description": (
                        raw.get("business_types_description") if assistance else raw.get("organizational_type")
                    ),
                    "record_type_code": raw.get("record_type_code"),
                }
            )
    postal = None if is_individual else _normalize_postal_code(
        raw_zip,
        country=_blank_to_none(raw.get("recipient_country_code")) or _blank_to_none(raw.get("recipient_country_name")),
        state=raw.get("recipient_state_code"),
    )
    limit_zip = is_individual or _limit_zip(raw)
    if limit_zip and postal and re.fullmatch(r"[0-9]{5}[- ]?[0-9]{4}", postal):
        postal = postal[:5]
    raw_cells = pii_filtered_fields(raw)
    if limit_zip:
        # Defense in depth if the upstream column allowlist ever expands to include names or addresses.
        raw_cells = {k: v for k, v in raw_cells.items() if not _is_raw_pii_key(k)}
    if is_individual:
        raw_cells = {k: v for k, v in raw_cells.items() if k not in {"recipient_uei", "recipient_parent_uei"}}
    return {
        **base,
        "awarding_agency_code": awarding_agency_code,
        "transaction_key": key,
        "award_key": award,
        "action_date": action_date,
        "federal_action_obligation": obligation,
        "publisher_overall_award_obligated_amount": money(
            raw["total_obligated_amount" if assistance else "total_dollars_obligated"]
        ),
        "publisher_overall_award_outlayed_amount": money(raw["total_outlayed_amount_for_overall_award"]),
        **{column: _blank_to_none(raw.get(column)) for column, _ in PRIME_IDS},
        "recipient_uei": None if is_individual else _blank_to_none(raw["recipient_uei"]),
        "recipient_name": REDACTED_RECIPIENT_NAME if is_individual else _blank_to_none(raw["recipient_name"]),
        "recipient_state_code": _blank_to_none(raw["recipient_state_code"]),
        "recipient_zip": postal,
        "place_of_performance_state_name": _blank_to_none(raw["primary_place_of_performance_state_name"]),
        "place_of_performance_cd": _blank_to_none(raw.get("prime_award_transaction_place_of_performance_cd_current")),
        "funding_agency_code": _blank_to_none(raw["funding_agency_code"]),
        "naics_code": _blank_to_none(raw.get("naics_code")),
        "award_type_code": code,
        "modification_number": _blank_to_none(raw["modification_number"]),
        "transaction_number": _blank_to_none(raw.get("transaction_number")),
        "last_modified_date": _blank_to_none(raw["last_modified_date"]),
        "correction_delete_indicator_code": correction_code,
        # Avoid copying unreviewed fields (including personal details) into every query row.
        "raw_cells_json": json.dumps(raw_cells, ensure_ascii=False, separators=(",", ":")),
    }


def _subaward(raw, base, *, enclave_writer: EnclaveParquetWriter | None = None):
    if not raw["prime_award_unique_key"].strip():
        raise ValueError("Missing parent award key")
    action_date, awarding_agency_code = _action(raw, base, sub=True)
    amount = money(raw["subaward_amount"])
    is_individual = _is_individual_subawardee(raw)
    if enclave_writer is not None and is_individual:
        enclave_writer.write_row(
            {
                "record_kind": "subaward_individual",
                "transaction_key": None,
                "subaward_number": raw.get("subaward_number"),
                "award_key": raw["prime_award_unique_key"],
                "fiscal_year": base["fiscal_year"],
                "awarding_agency_code": awarding_agency_code,
                "award_family": base["award_family"],
                "action_date": action_date,
                "federal_action_obligation": amount,
                "recipient_uei": raw.get("subawardee_uei"),
                "raw_recipient_name": raw.get("subawardee_name"),
                "raw_recipient_dba": raw.get("subawardee_dba_name"),
                "raw_address_line_1": raw.get("subawardee_address_line_1"),
                "raw_address_line_2": None,
                "raw_city": raw.get("subawardee_city_name"),
                "raw_state": raw.get("subawardee_state_code"),
                "raw_zip": raw.get("subawardee_zip_code"),
                "business_types_code": None,
                "business_types_description": raw.get("subawardee_business_types"),
                "record_type_code": None,
            }
        )
    return {
        **base,
        "awarding_agency_code": awarding_agency_code,
        "parent_award_key": raw["prime_award_unique_key"],
        "prime_award_piid": _blank_to_none(raw.get("prime_award_piid")),
        "prime_award_fain": _blank_to_none(raw.get("prime_award_fain")),
        "prime_awardee_uei": _blank_to_none(raw.get("prime_awardee_uei")),
        "funding_agency_code": _blank_to_none(raw.get("prime_award_funding_agency_code")),
        "prime_award_naics_code": _blank_to_none(raw.get("prime_award_naics_code")),
        "subaward_sam_report_id": _blank_to_none(raw["subaward_sam_report_id"]),
        "subaward_number": _blank_to_none(raw["subaward_number"]),
        "subaward_action_date": action_date,
        "subaward_amount": amount,
        "subawardee_uei": _blank_to_none(raw.get("subawardee_uei")),
        "subawardee_zip": (
            None
            if is_individual
            else _normalize_postal_code(
                raw.get("subawardee_zip_code"),
                country=_blank_to_none(raw.get("subawardee_country_code"))
                or _blank_to_none(raw.get("subawardee_country_name")),
                state=raw.get("subawardee_state_code"),
            )
        ),
        "place_of_performance_cd": _normalize_place_of_performance_cd(
            raw.get("subaward_place_of_performance_cd_current"),
            state=raw.get("subaward_primary_place_of_performance_state_code"),
            country=_blank_to_none(raw.get("subaward_primary_place_of_performance_country_code"))
            or _blank_to_none(raw.get("subaward_primary_place_of_performance_country_name")),
        ),
    }


def _records(archive, base, members, *, enclave_writer: EnclaveParquetWriter | None = None):
    from spicy_docs.sources.usaspending_awards import AwardMember

    family = archive.award_family
    convert = _subaward if family.startswith("sub_") else _transaction
    for event in _events(archive):
        if isinstance(event, AwardMember):
            member = event
            if not _REQUIRED[family].issubset(member.header):
                raise ValueError("Award header lacks a field needed for the financial tables")
            if _OPPOSITE_ID.get(family) in member.header:
                raise ValueError("Award header mixes PIID and FAIN families")
            members.append(
                {
                    **base,
                    "source_member": member.name,
                    "source_member_sha256": member.sha256,
                    "row_count": 0,
                    "header_json": json.dumps(member.header),
                    "added_columns_json": json.dumps(member.added_columns),
                    "missing_columns_json": json.dumps(member.missing_columns),
                }
            )
            continue
        members[-1]["row_count"] += 1
        yield {
            **convert(member.fields(event), base, enclave_writer=enclave_writer),
            "source_member": member.name,
            "source_member_sha256": member.sha256,
            "record_number": event.record_number,
            "line_start": event.line_start,
            "line_end": event.line_end,
        }


def _scrub_redacted_award_siblings(db: duckdb.DuckDBPyConnection, transactions: Path) -> bool:
    """Scrub unredacted sibling transactions on any award containing a redacted or ``rt='3'`` row.

    Preserves literal ``record_type_code`` while scrubbing ``recipient_name``, ``recipient_zip``,
    ``recipient_uei``, and ``raw_cells_json`` on unredacted siblings so a mis-coded ``rt='2'``
    modification can never leak personal PII alongside its corrected ``rt='3'`` sibling.
    """
    from spicy_regs.parquet_layout import BufferedParquetWriter

    unredacted_expr = (
        f"NOT (coalesce(a.recipient_name = '{REDACTED_RECIPIENT_NAME}', FALSE) "
        "AND a.recipient_zip IS NULL AND a.recipient_uei IS NULL)"
    )
    redacted_cte = f"""
        WITH redacted_awards AS (
            SELECT archive_sha256, award_key
            FROM actions
            GROUP BY archive_sha256, award_key
            HAVING coalesce(bool_or(recipient_name = '{REDACTED_RECIPIENT_NAME}' OR record_type_code = '3'), FALSE)
        )
    """
    needs_scrub = db.execute(
        f"""
        {redacted_cte}
        SELECT 1
        FROM actions a
        SEMI JOIN redacted_awards r USING (archive_sha256, award_key)
        WHERE {unredacted_expr}
        LIMIT 1
        """
    ).fetchone()
    if not needs_scrub:
        return False

    select_exprs = []
    for col in SCHEMAS[TRANSACTIONS].names:
        if col == "recipient_name":
            select_exprs.append(
                f"CASE WHEN r.award_key IS NOT NULL AND {unredacted_expr} "
                f"THEN '{REDACTED_RECIPIENT_NAME}' ELSE a.recipient_name END AS recipient_name"
            )
        elif col in {"recipient_zip", "recipient_uei", "raw_cells_json"}:
            select_exprs.append(
                f"CASE WHEN r.award_key IS NOT NULL AND {unredacted_expr} "
                f"THEN NULL ELSE a.{col} END AS {col}"
            )
        else:
            select_exprs.append(f"a.{col}")
    scrub_query = f"""
        {redacted_cte}
        SELECT {", ".join(select_exprs)}
        FROM actions a
        LEFT JOIN redacted_awards r USING (archive_sha256, award_key)
    """
    staged = transactions.with_name("." + transactions.name + ".scrubbed.parquet")
    try:
        wrote = False
        with BufferedParquetWriter(
            staged,
            SCHEMAS[TRANSACTIONS],
            compression="zstd",
            layout=_TRANSACTIONS_LAYOUT,
        ) as writer:
            for batch in db.execute(scrub_query).to_arrow_reader(_TRANSACTIONS_LAYOUT.row_group_rows):
                if batch.num_rows:
                    writer.write_table(pa.Table.from_batches([batch]).cast(SCHEMAS[TRANSACTIONS]))
                    wrote = True
            if not wrote:
                writer.write_table(SCHEMAS[TRANSACTIONS].empty_table())
        staged.replace(transactions)
    except BaseException:
        staged.unlink(missing_ok=True)
        raise
    return True


def _summarize(transactions: Path, awards: Path, *, memory_limit: str | None = None):
    """Group only the narrow prime columns. Spill beside ``awards`` so volume headroom checks cover spill."""
    if memory_limit is not None:
        effective_memory_limit = validated_memory_limit(memory_limit, "memory_limit")
    else:
        effective_memory_limit = validated_memory_limit(
            os.environ.get(SUMMARY_MEMORY_LIMIT_ENV) or DEFAULT_SUMMARY_MEMORY_LIMIT,
            SUMMARY_MEMORY_LIMIT_ENV,
        )
    awards.parent.mkdir(parents=True, exist_ok=True)
    with (
        TemporaryDirectory(dir=awards.parent) as spill,
        duckdb.connect(config={
            "memory_limit": effective_memory_limit,
            "max_temp_directory_size": max_temp_directory_size(),
            "threads": 2,
            "temp_directory": spill,
            "preserve_insertion_order": False,
        }) as db,
    ):
        db.read_parquet(str(transactions), hive_partitioning=False).create_view("actions")
        if db.execute(
            "SELECT 1 FROM actions GROUP BY archive_sha256, transaction_key HAVING count(*) > 1 LIMIT 1"
        ).fetchone():
            raise ValueError("Repeated transaction identity. Do not combine archive revisions")
        # A blank and a known value disagree, including blank versus known zero.
        # Contract snapshots may change on each action. Assistance totals and outlays must agree.
        # Aggregate assistance (record_type_code='1', URI) can never mix with non-aggregate awards ('2'/'3', FAIN).
        # Real USDA NRCS/RD non-aggregate awards can transition between '2' (entity) and '3' (individual) across
        # modifications; preserve literal codes on transactions, scrub unredacted siblings, and mark summary '3'.
        strict_prime_ids = [item for item in PRIME_IDS if item[0] != "record_type_code"]
        strict_columns = [
            ("awarding_agency_code", TEXT),
            ("publisher_overall_award_outlayed_amount", MONEY),
        ] + strict_prime_ids
        strict_checks = [f"min({c}) <> max({c}) OR count({c}) NOT IN (0, count(*))" for c, _ in strict_columns]
        strict_checks.append(
            "(count(record_type_code) NOT IN (0, count(*)) "
            "OR (min(record_type_code) <> max(record_type_code) "
            "AND coalesce(bool_or(record_type_code NOT IN ('2', '3') OR award_family <> 'assistance'), FALSE)))"
        )
        strict_checks.append(
            "(min(award_family) = 'assistance' AND ("
            "min(publisher_overall_award_obligated_amount) <> max(publisher_overall_award_obligated_amount) "
            "OR count(publisher_overall_award_obligated_amount) NOT IN (0, count(*))))"
        )
        conflicts = " OR ".join(strict_checks)
        if db.execute(
            f"SELECT 1 FROM actions GROUP BY archive_sha256, award_key HAVING {conflicts} LIMIT 1"
        ).fetchone():
            raise ValueError("Award-wide totals or identifiers disagree across transactions")
        if _scrub_redacted_award_siblings(db, transactions):
            db.read_parquet(str(transactions), hive_partitioning=False).create_view("actions", replace=True)
        # Order cumulative snapshots by action, never by dollars (deobligations reduce the total).
        # Compare numeric suffixes numerically, including P2 vs P10. The unique key breaks exact ties.
        # arg_max skips blank amounts. Apply the same filter to the selected transaction key.
        rank = """
            action_date, regexp_replace(coalesce(modification_number, ''), '[0-9]+$', ''),
             coalesce(try_cast(regexp_extract(modification_number, '[0-9]+$') AS HUGEINT), -1),
             coalesce(try_cast(transaction_number AS HUGEINT), -1), coalesce(transaction_number, ''),
             coalesce(try_cast(last_modified_date AS TIMESTAMP), TIMESTAMP '-infinity'), transaction_key
        """
        stable_exprs = [
            "CASE WHEN coalesce(bool_or(record_type_code = '3'), FALSE) THEN '3' "
            "ELSE min(record_type_code) END AS record_type_code",
            "arg_max(award_type_code, action_seq) AS award_type_code",
            "arg_max(publisher_overall_award_obligated_amount, action_seq) AS publisher_overall_award_obligated_amount",
            "arg_max(transaction_key, action_seq) FILTER (WHERE publisher_overall_award_obligated_amount IS NOT NULL) "
            "AS obligation_transaction_key",
        ]
        for c, _ in JOINS:
            if c in {"recipient_zip", "recipient_uei"}:
                stable_exprs.append(
                    "CASE WHEN coalesce(bool_or(is_redacted_recipient), FALSE) THEN NULL "
                    f"WHEN count({c}) > 0 AND min({c}) = max({c}) THEN min({c}) END AS {c}"
                )
            else:
                stable_exprs.append(f"CASE WHEN count({c}) > 0 AND min({c}) = max({c}) THEN min({c}) END AS {c}")
        stable = ", ".join(stable_exprs)
        archive_constants = [c for c, _ in COMMON if c not in {"archive_sha256", "awarding_agency_code"}]
        archive_meta_exprs = ", ".join(f"min({c}) AS {c}" for c in archive_constants)
        strict_names = [c for c, _ in strict_columns]
        strict_agg_exprs = ", ".join(f"min({c}) AS {c}" for c in strict_names)
        join_names = [c for c, _ in JOINS]
        narrow_cols = ", ".join(
            dict.fromkeys([
                "archive_sha256",
                "award_key",
                *strict_names,
                "record_type_code",
                "federal_action_obligation",
                "action_date",
                "award_type_code",
                "publisher_overall_award_obligated_amount",
                "transaction_key",
                *join_names,
            ])
        )
        # Project only the narrow summary columns (omitting wide raw_cells_json, recipient_name,
        # and archive-level strings) through the window sort and hash aggregate, then reattach
        # archive-level metadata per archive_sha256.
        # Count every action. SUM includes reported zeros and stays NULL when no action reports an amount.
        query = f"""
            WITH archive_meta AS (
                SELECT archive_sha256, {archive_meta_exprs}
                FROM actions
                GROUP BY archive_sha256
            ),
            ranked AS (
                SELECT {narrow_cols},
                       (recipient_name = '{REDACTED_RECIPIENT_NAME}' OR record_type_code = '3') AS is_redacted_recipient,
                       row_number() OVER (
                           PARTITION BY archive_sha256, award_key ORDER BY {rank}
                       ) AS action_seq
                FROM actions
            ),
            grouped AS (
                SELECT archive_sha256, award_key, {strict_agg_exprs},
                       count(*) AS selected_transaction_count,
                       sum(federal_action_obligation) AS selected_fy_obligations, {stable},
                       min(action_date) AS first_selected_action_date, max(action_date) AS last_selected_action_date
                FROM ranked
                GROUP BY archive_sha256, award_key
            )
            SELECT grouped.*, {", ".join(f"archive_meta.{c}" for c in archive_constants)}
            FROM grouped
            JOIN archive_meta USING (archive_sha256)
            ORDER BY grouped.archive_sha256, grouped.award_key
        """
        columns = ", ".join(SCHEMAS[AWARDS].names)
        full_query = f"SELECT {columns} FROM ({query})"
        write_duckdb_native(db, full_query, awards, SCHEMAS[AWARDS])


def _base(archive, selection):
    if selection["snapshot_kind"] != "full":
        raise ValueError("Only a complete full snapshot can replace this cohort. Deltas require reconciliation")
    if archive.sha256 != selection["archive"]["sha256"] or archive.award_family != selection["award_family"]:
        raise ValueError("Archive differs from the selected identity or award family")
    year = selection["fiscal_year"]
    upper = max_fiscal_year()
    if type(year) is not int or not MIN_FISCAL_YEAR <= year <= upper:
        raise ValueError(f"Select a fiscal year from {MIN_FISCAL_YEAR} through {upper}")
    code = "all" if is_all_agency(selection["agency_code"]) else selection["agency_code"]
    if (selection["agency_id"] == "all") != (code == "all"):
        raise ValueError("All-agency ID and code must agree")
    return {
        "archive_sha256": archive.sha256,
        "archive_url": selection["archive"]["url"],
        "archive_version": selection["archive"]["updated_date"],
        "award_family": archive.award_family,
        "fiscal_year": year,
        "awarding_agency_code": code,
    }


def _detail_rows(selections, open_archive, member_rows, *, enclave_writer: EnclaveParquetWriter | None = None):
    for selection in selections:
        with open_archive(selection) as archive:
            members = []
            yield from _records(archive, _base(archive, selection), members, enclave_writer=enclave_writer)
            if not members:
                raise ValueError("Expected at least one CSV member")
            member_rows.extend(members)


def build_year(
    selections,
    output: Path,
    *,
    open_archive,
    enclave_dir: Path | None = None,
    enclave_writer: EnclaveParquetWriter | None = None,
    sharded: bool = True,
    max_part_bytes: int = DEFAULT_MAX_PART_BYTES,
) -> tuple[Path, ...]:
    """Write one file or sharded directory per table for the year, opening one ZIP at a time. Discard all on error."""
    if enclave_dir is not None and enclave_writer is not None:
        raise ValueError("Pass either enclave_dir or enclave_writer, not both")
    if type(max_part_bytes) is not int or not 0 < max_part_bytes <= DEFAULT_MAX_PART_BYTES:
        raise ValueError("max_part_bytes must be a positive integer at most 180 MiB")
    selections = tuple(selections)
    if len({s["fiscal_year"] for s in selections}) != 1:
        raise ValueError("A partition needs exactly one fiscal year")
    output = Path(output)
    if enclave_dir is not None:
        validate_enclave_dir(enclave_dir, (output,))
    output.mkdir(parents=True, exist_ok=True)
    if any((output / name).exists() or (output / f"{name}.parquet").exists() for name in SCHEMAS):
        raise ValueError("Use a fresh candidate directory")
    enclave_ctx = (
        EnclaveParquetWriter(enclave_dir, ENCLAVE_FILENAME, ENCLAVE_SCHEMA, public_dirs=(output,))
        if enclave_dir is not None
        else nullcontext(enclave_writer)
    )
    with TemporaryDirectory(dir=output) as scratch, enclave_ctx as active_enclave:
        staged = {name: Path(scratch) / f"{name}.parquet" for name in SCHEMAS}
        member_rows: list[dict] = []
        for detail in (TRANSACTIONS, SUBAWARDS):
            group = [s for s in selections if s["award_family"].startswith("sub_") == (detail == SUBAWARDS)]
            records = _detail_rows(group, open_archive, member_rows, enclave_writer=active_enclave)
            write_rows(records, staged[detail], SCHEMAS[detail], batch_size=512,
                       layout=_TRANSACTIONS_LAYOUT if detail == TRANSACTIONS else None)
        write_rows(member_rows, staged[MEMBERS], SCHEMAS[MEMBERS])
        _summarize(staged[TRANSACTIONS], staged[AWARDS])
        # Keep the legacy single-archive shape only when every closed file fits.
        if sharded or any(path.stat().st_size > max_part_bytes for path in staged.values()):
            for name, source in staged.items():
                directory = Path(scratch) / name
                stage_partition(source, directory, max_shard_bytes=max_part_bytes,
                                layout=_TRANSACTIONS_LAYOUT if name == TRANSACTIONS else None)
                staged[name] = directory
        return tuple(path.rename(output / path.name) for path in staged.values())


def build_tables(
    archive,
    output: Path,
    *,
    selection: dict,
    enclave_dir: Path | None = None,
    enclave_writer: EnclaveParquetWriter | None = None,
) -> tuple[Path, ...]:
    """Single-archive adapter for retained streams and the wheel's small TransactionArchive."""
    return build_year(
        [selection],
        output,
        open_archive=lambda _: nullcontext(archive),
        sharded=False,
        enclave_dir=enclave_dir,
        enclave_writer=enclave_writer,
    )
