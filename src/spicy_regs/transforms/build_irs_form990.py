"""Interpret qualified IRS Form 990 XML cohorts into submission_year-partitioned Parquet tables."""

from __future__ import annotations


from collections import Counter, defaultdict
from collections.abc import Callable, Iterable, Mapping, Sequence
from contextlib import nullcontext
from dataclasses import dataclass
from decimal import Decimal
import gc
import json
from pathlib import Path
import re
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING, Any

import pyarrow as pa

from spicy_regs.enclave_sidecar import EnclaveParquetWriter
from spicy_regs.parquet_layout import ParquetWriter
from spicy_regs.parquet_rows import stage_partition, write_rows
from spicy_regs.sources.publication import TARGET_PARTITION_SHARD_MAX_BYTES
from spicy_regs.transforms.public_contacts import redact_consumer_emails

if TYPE_CHECKING:
    from spicy_regs.sources.irs990_reposts import Reviewed2020Reposts

MONEY = pa.decimal128(38, 0)
FILINGS = "irs990_filings"
OFFICERS = "irs990_officers"
GRANTS = "irs990_grants"
SCHEDULE_R = "irs990_schedule_r"
SCHEDULE_C = "irs990_schedule_c"
SCHEDULE_F = "irs990_schedule_f"
SCHEDULE_J = "irs990_schedule_j"
PF_GRANTS = "irs990_pf_grants"
PF_GRANTS_ENCLAVE_FILE = "irs990_pf_individual_grants_enclave.parquet"
ADDITIONAL_TABLES = (SCHEDULE_C, SCHEDULE_F, SCHEDULE_J, PF_GRANTS)
CHILD_TABLES = (OFFICERS, GRANTS, SCHEDULE_R, *ADDITIONAL_TABLES)
PARTITION_COLUMNS = ("submission_year",)
PARTITIONED_TABLES: dict[str, tuple[str, ...]] = {
    f"{name}.parquet": PARTITION_COLUMNS for name in (FILINGS, *CHILD_TABLES)
}

DEFAULT_BATCH_SIZE = 10_000
DEFAULT_MAX_QUARANTINED_ROWS = 500
DEFAULT_MAX_QUARANTINED_RATIO = 0.001
LEGACY_ARCHIVE_YEARS = frozenset({2019, 2020})

_VERSION_FAMILY_RE = re.compile(r"^(20\d{2}v\d+)\.\d+$", re.ASCII)
_WHOLE_DOLLAR_RE = re.compile(r"[+-]?\d{1,38}", re.ASCII)
_VALID_AMENDED_VALUES = frozenset({None, "", "true", "false", "1", "0", "X"})
_VALID_DOCUMENT_CNT_STATUS = frozenset({"matched", "redacted_fewer", "absent"})
_FATAL_ARCHIVE_ANOMALIES = frozenset({"unsafe_member_path", "encrypted_member", "ambiguous_index_match"})


@dataclass(frozen=True, slots=True)
class VersionSpec:
    """Visually qualified IRS Form 990 XML schema cohort."""

    family: str
    profile: str
    visually_reviewed: tuple[str, ...]
    notes: str


# Qualify each major schema family against rendered original publisher XML before extending this registry.
# Unreviewed older/other cohorts (e.g. 2015v2.*, 2019v4.*) and future (2025v5.*, 2026v*) cohorts stay unqualified until visual review.
QUALIFIED_VERSION_SPECS: dict[str, VersionSpec] = {
    "2016v3": VersionSpec(
        family="2016v3",
        profile="mef-990-standard-v1",
        visually_reviewed=("2016v3.0", "2016v3.1"),
        notes="Visually reviewed 2026-11-28 (2016v3.0, 2016v3.1; 204/204 identical tags in download990xml_2019_4.zip).",
    ),
    "2017v2": VersionSpec(
        family="2017v2",
        profile="mef-990-standard-v1",
        visually_reviewed=("2017v2.2", "2017v2.3"),
        notes="Visually reviewed 2026-11-28 (2017v2.2, 2017v2.3; 15,454/15,454 identical tags in download990xml_2019_4.zip).",
    ),
    "2018v3": VersionSpec(
        family="2018v3",
        profile="mef-990-standard-v1",
        visually_reviewed=("2018v3.0", "2018v3.1", "2018v3.2", "2018v3.3"),
        notes="Visually reviewed 2026-11-28 (2018v3.0, 2018v3.1, 2018v3.2, 2018v3.3; 19,460/19,460 identical tags across download990xml_2019_4.zip and 2020_TEOS_XML_CT1.zip).",
    ),
    "2019v5": VersionSpec(
        family="2019v5",
        profile="mef-990-standard-v1",
        visually_reviewed=("2019v5.0", "2019v5.1"),
        notes="Visually reviewed 2026-11-28 (2019v5.0, 2019v5.1; 11,945/11,945 identical tags in 2020_TEOS_XML_CT1.zip).",
    ),
    "2020v4": VersionSpec(
        family="2020v4",
        profile="mef-990-standard-v1",
        visually_reviewed=("2020v4.0", "2020v4.1"),
        notes="Visually reviewed 2026-11-28 (2020v4.0, 2020v4.1; 2020v4.2 audited 123/123 identical tags).",
    ),
    "2021v4": VersionSpec(
        family="2021v4",
        profile="mef-990-standard-v1",
        visually_reviewed=("2021v4.1", "2021v4.2"),
        notes="Visually reviewed 2026-11-13 & 2026-11-28 (2021v4.1, 2021v4.2; 2021v4.0 audited 3,421/3,421 identical).",
    ),
    "2022v4": VersionSpec(
        family="2022v4",
        profile="mef-990-standard-v1",
        visually_reviewed=("2022v4.1",),
        notes="Visually reviewed 2026-11-28 (2022v4.1).",
    ),
    "2022v5": VersionSpec(
        family="2022v5",
        profile="mef-990-standard-v1",
        visually_reviewed=("2022v5.0",),
        notes="Visually reviewed 2026-11-28 (2022v5.0 from official 2025_TEOS_XML_01A.zip).",
    ),
    "2023v4": VersionSpec(
        family="2023v4",
        profile="mef-990-standard-v1",
        visually_reviewed=("2023v4.0",),
        notes="Visually reviewed 2026-11-28 (2023v4.0; 169/169 identical tags in 2024_TEOS_XML_01A.zip).",
    ),
    "2023v5": VersionSpec(
        family="2023v5",
        profile="mef-990-standard-v1",
        visually_reviewed=("2023v5.0", "2023v5.1"),
        notes="Visually reviewed 2026-11-28 (2023v5.0, 2023v5.1 from official 2025_TEOS_XML_01A.zip).",
    ),
    "2023v6": VersionSpec(
        family="2023v6",
        profile="mef-990-standard-v1",
        visually_reviewed=("2023v6.0",),
        notes="Visually reviewed 2026-11-28 (2023v6.0, dominant 2023 schema in 2025_TEOS_XML_01A.zip).",
    ),
    "2024v5": VersionSpec(
        family="2024v5",
        profile="mef-990-standard-v1",
        visually_reviewed=("2024v5.0", "2024v5.1", "2024v5.2", "2024v5.5"),
        notes="Visually reviewed 2026-11-28 (2024v5.0, 2024v5.1, 2024v5.2, 2024v5.5).",
    ),
    "2025v4": VersionSpec(
        family="2025v4",
        profile="mef-990-standard-v1",
        visually_reviewed=("2025v4.0",),
        notes="Visually reviewed 2026-11-28 (2025v4.0 from official 2026_TEOS_XML_01A.zip).",
    ),
}
SUPPORTED_VERSION_FAMILIES = frozenset(QUALIFIED_VERSION_SPECS)


class UnsupportedReturnVersionError(ValueError):
    """Raised when an IRS Form 990 XML returnVersion is outside QUALIFIED_VERSION_SPECS."""


def resolve_version_spec(return_version: str | None) -> VersionSpec | None:
    """Return the visually qualified VersionSpec for ``return_version``, or ``None`` if unqualified."""
    if not isinstance(return_version, str):
        return None
    match = _VERSION_FAMILY_RE.fullmatch(return_version)
    if match is None:
        return None
    return QUALIFIED_VERSION_SPECS.get(match.group(1))


def is_qualified_version(return_version: str | None) -> bool:
    """Whether ``return_version`` belongs to a visually qualified Form 990 schema family."""
    return resolve_version_spec(return_version) is not None


def _schema(strings: str, typed: Sequence[tuple[str, pa.DataType]] = ()) -> pa.Schema:
    return pa.schema([(name, pa.string()) for name in strings.split()] + list(typed))


def _detail_schema(fields: str, *measures: str) -> pa.Schema:
    return _schema(
        "filing_id ein source_xpath source_element source_locator_json " + fields
        + "".join(f" {m}_raw {m}_status" for m in measures),
        [("submission_year", pa.int32()), ("entry_ordinal", pa.int32()), *((m + "_usd", MONEY) for m in measures)],
    )


SCHEMAS: dict[str, pa.Schema] = {
    FILINGS: _schema(
        """filing_id ein organization_name return_id tax_period return_type return_version
        tax_year tax_period_begin tax_period_end amended_raw amended_status document_cnt_status
        revenue_raw expenses_raw grants_paid_raw revenue_status expenses_status grants_paid_status
        revenue_reconciliation expenses_reconciliation schedule_i_status
        index_native_json source_locator_json""",
        [
            ("submission_year", pa.int32()),
            ("revenue_usd", MONEY),
            ("expenses_usd", MONEY),
            ("grants_paid_usd", MONEY),
        ],
    ),
    OFFICERS: _schema(
        """filing_id ein source_xpath person_name business_name title compensation_raw
        compensation_status related_compensation_raw related_compensation_status other_compensation_raw
        other_compensation_status native_entry_json source_locator_json""",
        [
            ("submission_year", pa.int32()),
            ("entry_ordinal", pa.int32()),
            ("compensation_usd", MONEY),
            ("related_compensation_usd", MONEY),
            ("other_compensation_usd", MONEY),
        ],
    ),
    GRANTS: _schema(
        """filing_id ein source_xpath recipient_ein recipient_name purpose
        cash_raw cash_status noncash_raw noncash_status native_entry_json source_locator_json""",
        [
            ("submission_year", pa.int32()),
            ("entry_ordinal", pa.int32()),
            ("cash_usd", MONEY),
            ("noncash_usd", MONEY),
        ],
    ),
    SCHEDULE_C: _detail_schema(
        "value_raw organization_name listed_ein_raw listed_ein_status native_entry_json",
        "amount", "filing_organizations", "affiliated_group",
    ),
    SCHEDULE_F: _detail_schema(
        "region purpose assistance_type recipient_count_raw native_entry_json", "cash", "noncash",
    ),
    SCHEDULE_J: _detail_schema(
        "person_name business_name title native_entry_json", "filing_compensation", "related_compensation",
    ),
    PF_GRANTS: _detail_schema(
        "recipient_name_field privacy_segregation grantee_organization_name grantee_city grantee_state "
        "grantee_country grantee_relationship grantee_foundation_status grant_purpose",
        "paid",
    ),
    SCHEDULE_R: _schema(
        """filing_id ein source_xpath part source_element organization_name related_ein_raw related_ein_status
        exempt_code_section_raw direct_controller_name direct_controller_na_raw controlled_organization_raw
        transaction_type_raw transaction_indicator_raw involved_raw involved_status
        native_entry_json source_locator_json""",
        [
            ("submission_year", pa.int32()),
            ("entry_ordinal", pa.int32()),
            ("controlled_organization", pa.bool_()),
            ("transaction_indicator", pa.bool_()),
            ("involved_usd", MONEY),
        ],
    ),
}

PF_GRANTS_ENCLAVE_SCHEMA = pa.schema([
    ("filing_id", pa.string()),
    ("ein", pa.string()),
    ("submission_year", pa.int32()),
    ("entry_ordinal", pa.int32()),
    ("recipient_name_field", pa.string()),
    ("raw_recipient_name", pa.string()),
    ("raw_recipient_address", pa.string()),
    ("raw_city", pa.string()),
    ("raw_state", pa.string()),
    ("raw_zip", pa.string()),
    ("grantee_relationship", pa.string()),
    ("grantee_foundation_status", pa.string()),
    ("grant_purpose", pa.string()),
    ("paid_usd", MONEY),
    ("source_xpath", pa.string()),
    ("privacy_segregation", pa.string()),
])

_PF_SAFE_RELATIONSHIPS = frozenset({
    "NONE", "N/A", "NA", "NO", "NO RELATIONSHIP", "NOT APPLICABLE", "UNRELATED",
    "NONPROFIT", "PUBLIC CHARITY", "EXEMPT", "GRANTEE", "CHARITY", "ORGANIZATION",
    "AFFILIATE", "RELATED ORG", "RELATED ORGANIZATION", "SUPPORTING ORG",
    "SUPPORTING ORGANIZATION", "SUBSIDIARY", "COMMON CONTROL",
})
_PF_PERSONAL_RELATIONSHIP_RE = re.compile(
    r"\b(?:SELF|EMPLOYEE|EMPLOYEES|SON|DAUGHTER|SPOUSE|HUSBAND|WIFE|MOTHER|FATHER|BROTHER|SISTER|"
    r"RELATIVE|RELATIVES|FAMILY|CHILD|CHILDREN|PARENT|PARENTS|FRIEND|INDIVIDUAL|TRUSTEE|DIRECTOR|"
    r"OFFICER|FOUNDER|CREATOR|DONOR|GRANTOR|DISQUALIFIED|MANAGER|GRANDCHILD|GRANDSON|GRANDDAUGHTER|"
    r"NIECE|NEPHEW|AUNT|UNCLE|COUSIN|IN-LAW)\b",
    re.IGNORECASE,
)
_PF_PLACEHOLDER_NAME_RE = re.compile(
    r"^(?:SEE\s+(?:ATTACH(?:ED|MENT)?|STATEMENT|SCHEDULE|LIST)\b|ATTACHED\b|VARIOUS\b|MULTIPLE\b|"
    r"SCHEDULE\b|STATEMENT\b|LIST\s+ON\s+FILE\b|AVAILABLE\s+UPON\s+REQUEST\b|CONFIDENTIAL\b|"
    r"ANONYMOUS\b|REDACTED\b|PRIVATE\s+RECIPIENT\b|N/?A\b|NONE\b|UNKNOWN\b|UNDISCLOSED\b)",
    re.IGNORECASE,
)
_PF_INDIVIDUAL_NAME_RE = re.compile(
    r"^(?:INDIVIDUALS?(?:\s+(?:RECIPIENTS?|AWARDEES?|GRANTS?|GRANTEES?|SCHOLARSHIPS?))?|"
    r"(?:SCHOLARSHIP|GRANT|FELLOWSHIP|STUDENT)\s+(?:RECIPIENTS?|AWARDEES?)|"
    r"NATURAL\s+PERSON)$",
    re.IGNORECASE,
)
_PF_BIZ_INDIVIDUAL_CUE_RE = re.compile(
    r"(?:\b(?:FBO|FOR\s+BENEFIT\s+OF|CARE\s+OF|ESTATE\s+OF|SCHOLARSHIPS?|FELLOWSHIPS?)\b|"
    r"\bATTN\s*:|"
    r"(?:^|[\s,(])C/O(?:[\s,):]|$)|"
    r"\b(?:LIVING|REVOCABLE|IRREVOCABLE|FAMILY)\s+TRUST\b|"
    r"(?:,\s*|\s+)(?:JR|SR|II|III|IV|M\.?D|D\.?O|D\.?D\.?S|PH\.?D|ESQ)\.?$)",
    re.IGNORECASE,
)
_PF_BIZ_PERSONAL_RELATIONSHIP_RE = re.compile(
    r"(?:\(\s*(?:SELF|EMPLOYEE|SON|DAUGHTER|SPOUSE|HUSBAND|WIFE|MOTHER|FATHER|BROTHER|SISTER|"
    r"RELATIVE|FAMILY|CHILD|PARENT|FRIEND|INDIVIDUAL|TRUSTEE|DIRECTOR|OFFICER|FOUNDER|DONOR|"
    r"GRANTOR|MANAGER|GRANDCHILD|GRANDSON|GRANDDAUGHTER|NIECE|NEPHEW|AUNT|UNCLE|COUSIN|"
    r"IN-LAW)\b[^)]*\)|"
    r"\b(?:EMPLOYEE|INDIVIDUAL|HARDSHIP)\s+(?:ASSISTANCE|HARDSHIP|RELIEF|AID)\b|"
    r"(?:[-–,]\s*(?:SON|DAUGHTER|SPOUSE|HUSBAND|WIFE|EMPLOYEE|RELATIVE|GRANDCHILD|GRANDSON|"
    r"GRANDDAUGHTER|NIECE|NEPHEW|COUSIN|IN-LAW)\b)$)",
    re.IGNORECASE,
)
_PF_HONORIFIC_RE = re.compile(r"^(?:MR|MRS|MS|MISS|DR|REV|PROF)\.?\s+", re.IGNORECASE)
_PF_INVERTED_NAME_RE = re.compile(
    r"^[A-Za-z'’-]+,\s+[A-Za-z'’-]+(?:\s+(?:(?:&|AND)\s+[A-Za-z'’-]+|[A-Za-z]\.?))?$",
    re.IGNORECASE,
)
_PF_COUPLE_NAME_RE = re.compile(
    r"^[A-Za-z'’-]+(?:\s+[A-Za-z'’-]+)?\s+(?:&|AND)\s+[A-Za-z'’-]+(?:\s+[A-Za-z'’-]+)?$",
    re.IGNORECASE,
)
_PF_INDIVIDUAL_PURPOSE_RE = re.compile(
    r"(?:\b(?:individual|employee|hardship)\s+(?:assistance|hardship|relief|grant|aid|support|recipient|scholarships?)\b|"
    r"\b(?:tuition|scholarship|fellowship|medical\s+expenses|rent|mortgage|funeral)\s+for\s+[A-Za-z])",
    re.IGNORECASE,
)
_PF_INDIVIDUAL_STATUS_RE = re.compile(
    r"^(?:I|IND\.?|INDIV\.?|INDIVIDUALS?|NATURAL\s+PERSON|PERSON|SCHOLARSHIPS?|FELLOWSHIPS?|STUDENTS?)$",
    re.IGNORECASE,
)
_PF_NONCHARITABLE_STATUS_RE = re.compile(
    r"\b(?:NC|NON[\s-]?CHARITABLE|NON[\s-]?EXEMPT)\b",
    re.IGNORECASE,
)
_PF_ORG_STATUS_RE = re.compile(
    r"(?:\b(?:PC|PF|POF|EO|GOV|GOVT|GOVERNMENT|MUNICIPAL|PUBLIC\s+CHARITY|PRIVATE\s+FOUNDATION|"
    r"OPERATING\s+FOUNDATION|SUPPORTING\s+ORG(?:ANIZATION)?|TYPE\s+(?:I|II|III)|"
    r"SO(?:\s*[- ]\s*(?:I|II|III|DP|TYP)(?:\s+(?:FI|NFI))?)?|NONPROFIT|NFP|EXEMPT|"
    r"FOREIGN\s+(?:ORG|GOV|CHARITY))\b|"
    r"501\s*\(?C\)?\s*\(?\s*\d+\s*\)?|509\s*\(?A\)?\s*\(?\s*[123]\s*\)?)",
    re.IGNORECASE,
)
_PF_STRONG_ORG_NAME_RE = re.compile(
    r"\b(?:INC|INCORPORATED|CORP|CORPORATION|LLC|LLP|LTD|LIMITED|FOUNDATION|UNIVERSITY|COLLEGE|"
    r"SCHOOL|ACADEMY|INSTITUTE|HOSPITAL|MEDICAL\s+CENTER|CLINIC|SYNAGOGUE|MOSQUE|MINISTRIES|"
    r"MINISTRY|DIOCESE|ASSOCIATION|SOCIETY|COUNCIL|COALITION|CENTER|CENTRE|MUSEUM|LIBRARY|"
    r"THEATRE|THEATER|SYMPHONY|ORCHESTRA|OPERA|ENDOWMENT|CHARITY|CHARITIES|FEDERATION|"
    r"ALLIANCE|NETWORK|PROJECT|PARTNERSHIP|INITIATIVE|CONSERVANCY|SANCTUARY|ZOO|COMMITTEE|"
    r"COMMISSION|AUTHORITY|DEPARTMENT|CITY\s+OF|COUNTY\s+OF|STATE\s+OF|TOWN\s+OF|VILLAGE\s+OF|"
    r"BOARD\s+OF|REGENTS|CLUB|LEAGUE|SERVICES|RESCUE|SHELTER|YMCA|YWCA|RED\s+CROSS|"
    r"UNITED\s+WAY|SALVATION\s+ARMY|COMMUNITY|PLANNED\s+PARENTHOOD|ORGANIZATION|"
    r"AMERICA|AMERICAN|NATIONAL|HUMANITY|FEEDING|HABITAT|GOODWILL|AUDUBON|GREENPEACE|"
    r"OXFAM|UNICEF|AMNESTY|SCOUTS|HUMANE|WILDLIFE|NATURE|PLANNED|PARENTHOOD|SALVATION|"
    r"ARMY|SIERRA\s+CLUB|MAYO\s+CLINIC|DOCTORS\s+WITHOUT\s+BORDERS|INDUSTRIES|"
    r"SAVE\s+THE\s+CHILDREN|NAACP|ACLU|PBS|NPR|CHARITABLE\s+TRUST)\b",
    re.IGNORECASE,
)
_PF_CONTEXT_ORG_NAME_RE = re.compile(
    r"\b(?:CHURCH|TEMPLE|PARISH|UNION|GARDEN|CHAMBER|MISSION|FUND)\b",
    re.IGNORECASE,
)
_PF_ORG_PREP_RE = re.compile(r"\b(?:OF|FOR|THE|WITHOUT|IN|ON|TO)\b", re.IGNORECASE)
_PF_PERSON_TOKEN_RE = re.compile(
    r"^(?:[A-Z]\.?|[A-Z][a-z]+(?:['’-][A-Z]?[a-z]+)*|[A-Z]{2,}(?:['’-][A-Z]{2,})*)$"
)
_EMAIL_RE = re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b")
_PHONE_RE = re.compile(r"(?<!\d)(?:\+?1[-.\s]?)?(?:\(\d{3}\)|\d{3})[-.\s]\d{3}[-.\s]\d{4}(?!\d)")


def _clean_text(value: str | None) -> str | None:
    if value is None:
        return None
    collapsed = " ".join(value.split())
    return collapsed or None


def _scrub_grant_purpose(value: str | None) -> str | None:
    cleaned = _clean_text(value)
    if cleaned is None:
        return None
    cleaned = _EMAIL_RE.sub("[redacted]", cleaned)
    cleaned = _PHONE_RE.sub("[redacted]", cleaned)
    return cleaned


def _has_org_name_indicator(business_name: str, *, require_multiword_context: bool) -> bool:
    if _PF_STRONG_ORG_NAME_RE.search(business_name):
        return True
    if _PF_CONTEXT_ORG_NAME_RE.search(business_name):
        if not require_multiword_context or len(business_name.split()) >= 3:
            return True
    return False


def _is_bare_person_shaped_name(business_name: str) -> bool:
    if _has_org_name_indicator(business_name, require_multiword_context=True):
        return False
    if _PF_ORG_PREP_RE.search(business_name):
        return False
    tokens = business_name.split()
    if not 2 <= len(tokens) <= 4:
        return False
    return all(_PF_PERSON_TOKEN_RE.fullmatch(tok) for tok in tokens)


def _classify_pf_grant(node: Mapping[str, Any]) -> tuple[str, dict[str, Any]]:
    """Classify a 990-PF GrantOrContributionPdDurYrGrp strictly fail-closed."""
    business_name = _clean_text(_name(_child(node, "RecipientBusinessName")))
    person_name = _clean_text(_text(node, "RecipientPersonNm"))
    us_addr = _child(node, "RecipientUSAddress")
    foreign_addr = _child(node, "RecipientForeignAddress")
    addr_node = us_addr if us_addr is not None else foreign_addr
    raw_addr = _clean_text(" ".join(
        p for p in (_text(addr_node, "AddressLine1Txt"), _text(addr_node, "AddressLine2Txt")) if p
    ))
    raw_city = _clean_text(_text(us_addr, "CityNm") or _text(foreign_addr, "CityNm"))
    raw_state = _clean_text(_text(us_addr, "StateAbbreviationCd") or _text(foreign_addr, "ProvinceOrStateNm"))
    raw_zip = _clean_text(_text(us_addr, "ZIPCd") or _text(foreign_addr, "ForeignPostalCd"))
    raw_country = "US" if us_addr is not None else _clean_text(_text(foreign_addr, "CountryCd"))
    relationship = _clean_text(_text(node, "RecipientRelationshipTxt"))
    status = _clean_text(_text(node, "RecipientFoundationStatusTxt"))
    purpose = _clean_text(_text(node, "GrantOrContributionPurposeTxt"))

    raw = {
        "raw_recipient_name": person_name or business_name,
        "raw_recipient_address": raw_addr,
        "raw_city": raw_city,
        "raw_state": raw_state,
        "raw_zip": raw_zip,
        "raw_country": raw_country,
        "grantee_relationship": relationship,
        "grantee_foundation_status": status,
        "grant_purpose": purpose,
    }
    if person_name is not None:
        return "individual_recipient_withheld", raw
    if business_name is None:
        return "unknown_withheld", raw
    if _PF_PLACEHOLDER_NAME_RE.search(business_name):
        return "unknown_withheld", raw
    has_org_indicator = _has_org_name_indicator(business_name, require_multiword_context=True)
    has_strong_org = _PF_STRONG_ORG_NAME_RE.search(business_name) is not None
    if (
        _PF_INDIVIDUAL_NAME_RE.fullmatch(business_name)
        or _PF_BIZ_INDIVIDUAL_CUE_RE.search(business_name)
        or _PF_BIZ_PERSONAL_RELATIONSHIP_RE.search(business_name)
        or (not has_strong_org and _PF_HONORIFIC_RE.search(business_name))
        or (
            not has_org_indicator
            and (
                _PF_INVERTED_NAME_RE.fullmatch(business_name)
                or _PF_COUPLE_NAME_RE.fullmatch(business_name)
            )
        )
    ):
        return "individual_recipient_withheld", raw
    if purpose is not None and _PF_INDIVIDUAL_PURPOSE_RE.search(purpose):
        return "individual_recipient_withheld", raw
    if relationship is not None:
        rel_norm = relationship.upper().rstrip(".")
        if rel_norm not in _PF_SAFE_RELATIONSHIPS:
            if _PF_PERSONAL_RELATIONSHIP_RE.search(relationship):
                return "individual_recipient_withheld", raw
            return "unknown_withheld", raw
    if status is not None:
        if _PF_INDIVIDUAL_STATUS_RE.fullmatch(status) or re.search(
            r"\b(?:INDIVIDUALS?|NATURAL\s+PERSON|SCHOLARSHIPS?|FELLOWSHIPS?)\b", status, re.IGNORECASE
        ):
            return "individual_recipient_withheld", raw
        if _PF_NONCHARITABLE_STATUS_RE.search(status):
            return "unknown_withheld", raw
        if _PF_ORG_STATUS_RE.search(status):
            if _is_bare_person_shaped_name(business_name):
                return "individual_recipient_withheld", raw
            return "public_org", raw
        return "unknown_withheld", raw
    if _has_org_name_indicator(business_name, require_multiword_context=True):
        return "public_org", raw
    return "unknown_withheld", raw


def _json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _child(node: Mapping[str, Any] | None, name: str) -> dict[str, Any] | None:
    from spicy_docs.sources.irs_form990 import child

    return child(node, name) if node is not None else None


def _text(node: Mapping[str, Any] | None, *path: str) -> str | None:
    from spicy_docs.sources.irs_form990 import text_at

    return text_at(node, *path) if node is not None else None


def _name(node: Mapping[str, Any] | None) -> str | None:
    if node is None:
        return None
    lines = [_text(node, "BusinessNameLine1Txt"), _text(node, "BusinessNameLine2Txt")]
    return (
        " ".join(value for value in lines if value is not None) if any(value is not None for value in lines) else None
    )


def _parse_whole_dollar(raw: str | None) -> tuple[str | None, Decimal | None, str]:
    if raw is None or raw == "":
        return raw, None, "empty"
    if _WHOLE_DOLLAR_RE.fullmatch(raw) is None:
        raise ValueError("IRS amount is not an exact whole US dollar value")
    return raw, Decimal(raw), "exact"


def _amount_from_node(node: Mapping[str, Any] | None, *path: str) -> tuple[str | None, Decimal | None, str]:
    for name in path:
        node = _child(node, name)
    if node is None:
        return None, None, "absent"
    return _parse_whole_dollar(node["text"])


def _amount_from_map(fields: Mapping[str, str | None], key: str) -> tuple[str | None, Decimal | None, str]:
    if key not in fields:
        return None, None, "absent"
    return _parse_whole_dollar(fields[key])


def _set_money(row: dict[str, Any], prefix: str, raw: str | None, amount: Decimal | None, status: str) -> Decimal | None:
    row[prefix + "_raw"], row[prefix + "_usd"], row[prefix + "_status"] = raw, amount, status
    return amount


def _money_from_node(row: dict[str, Any], prefix: str, node: Mapping[str, Any] | None, *path: str) -> Decimal | None:
    raw, amount, status = _amount_from_node(node, *path)
    return _set_money(row, prefix, raw, amount, status)


def _money_from_map(row: dict[str, Any], prefix: str, fields: Mapping[str, str | None], key: str) -> Decimal | None:
    raw, amount, status = _amount_from_map(fields, key)
    return _set_money(row, prefix, raw, amount, status)


def _reconcile(summary: Decimal | None, detail: Decimal | None) -> str:
    if summary is None or detail is None:
        return "missing_field"
    return "matched" if summary == detail else "different"


def _legacy_document_cnt_status(data: Mapping[str, Any] | None) -> str:
    if data is None:
        return "absent"
    declared = data.get("attributes", {}).get("documentCnt")
    if declared is None:
        return "absent"
    if not (isinstance(declared, str) and declared.isascii() and declared.isdigit()):
        raise ValueError("IRS declared return document count is malformed")
    observed = len(data.get("children", ()))
    declared_int = int(declared)
    if observed > declared_int:
        raise ValueError("IRS observed return document count exceeds declared documentCnt")
    return "matched" if observed == declared_int else "redacted_fewer"


# Schedule R group names are source fields. Part II uses DisregardedEntityName
# inside its related-exempt group. The separate Part I and VI groups do not assert
# one of these relationships. Part V checkboxes describe the filing as a whole.
_IRS_NAMESPACE = "{http://www.irs.gov/efile}"
_SCHEDULE_R_GROUPS = {
    "IdRelatedTaxExemptOrgGrp": ("II", "DisregardedEntityName"),
    "IdRelatedOrgTxblPartnershipGrp": ("III", "RelatedOrganizationName"),
    "IdRelatedOrgTxblCorpTrGrp": ("IV", "RelatedOrganizationName"),
    "TransactionsRelatedOrgGrp": ("V", "OtherOrganizationName"),
}
_TRANSACTION_FLAGS = frozenset({
    "ReceiptOfIntAnntsRntsRyltsInd", "GiftGrntOrCapContriToOthOrgInd", "GiftGrntCapContriFromOthOrgInd",
    "LoansOrGuaranteesToOtherOrgInd", "LoansOrGuaranteesFromOthOrgInd", "DivRelatedOrganizationInd",
    "AssetSaleToOtherOrgInd", "AssetPurchaseFromOtherOrgInd", "AssetExchangeInd",
    "RentalOfFacilitiesToOthOrgInd", "RentalOfFcltsFromOthOrgInd", "PerformOfServicesForOthOrgInd",
    "PerformOfServicesByOtherOrgInd", "SharingOfFacilitiesInd", "PaidEmployeesSharingInd",
    "ReimbursementPaidToOtherOrgInd", "ReimbursementPaidByOtherOrgInd", "TransferToOtherOrgInd",
    "TransferFromOtherOrgInd",
})
_INDICATORS = {"0": False, "1": True, "false": False, "true": True}


def _related_ein_status(node: Mapping[str, Any], filer: str) -> str:
    element = _child(node, "EIN")
    if element is None:
        return "absent"
    raw = element["text"]
    if not raw:
        return "empty"
    if re.fullmatch("[0-9]{9}", raw) is None:
        return "invalid_format"
    if raw == "000000000":
        return "all_zero"
    # The retained 2023 filing 202330129349303913 uses all nines for
    # two separately named public bodies. Keep that value out of matching.
    if raw == "999999999":
        return "all_nines"
    return "same_as_filer" if raw == filer else "reported"


def _schedule_r_document(record: Mapping[str, Any]) -> Mapping[str, Any] | None:
    if "form_fields" not in record:
        return _child(_child(record["native_xml"], "ReturnData"), "IRS990ScheduleR")
    # A legacy reader silently omitted the whole schedule, even if present.
    if "schedule_r" not in record:
        raise RuntimeError("IRS streaming reader lacks Schedule R capture")
    return record["schedule_r"]


def _uncovered_schedule_parts(record: Mapping[str, Any]) -> str:
    document = _schedule_r_document(record)
    assert document is not None
    parts = {
        _IRS_NAMESPACE + "IdDisregardedEntitiesGrp": "I",
        _IRS_NAMESPACE + "UnrelatedOrgTxblPartnershipGrp": "VI",
        _IRS_NAMESPACE + "SupplementalInformationDetail": "VII",
    }
    return ",".join(sorted({parts.get(child["tag"], "unrecognized") for child in document["children"]}))


def interpret_schedule_r(
    record: Mapping[str, Any], filing: Mapping[str, Any],
) -> tuple[str, list[dict[str, Any]]]:
    """Keep reported Parts II–V items separate. Never link parties by name or EIN here."""
    schedule = _schedule_r_document(record)
    if schedule is None:
        return "absent", []
    if filing["return_type"] != "990":
        raise ValueError("Unexpected Schedule R outside Form 990")
    items = []
    for ordinal, node in enumerate(schedule["children"], 1):
        if not node["tag"].startswith(_IRS_NAMESPACE):
            continue
        tag = node["tag"].removeprefix(_IRS_NAMESPACE)
        flag = tag in _TRANSACTION_FLAGS
        if not flag and tag not in _SCHEDULE_R_GROUPS:
            continue
        part, name = ("V", None) if flag else _SCHEDULE_R_GROUPS[tag]
        # Part V transactions generally report only a counterparty name.
        # Never copy an EIN or control assertion from another item.
        related = part != "V"
        control = _text(node, "ControlledOrganizationInd") if part in {"II", "IV"} else None
        indicator = node["text"] if flag else None
        item = {
            "filing_id": filing["filing_id"],
            "ein": filing["ein"],
            "submission_year": filing["submission_year"],
            "entry_ordinal": ordinal,
            "source_xpath": node["source_xpath"],
            "part": part,
            "source_element": tag,
            "organization_name": _name(_child(node, name)) if name else None,
            "related_ein_raw": _text(node, "EIN") if related else None,
            "related_ein_status": _related_ein_status(node, filing["ein"]) if related else "not_applicable",
            "exempt_code_section_raw": _text(node, "ExemptCodeSectionTxt") if part == "II" else None,
            "direct_controller_name": _name(_child(node, "DirectControllingEntityName")) if related else None,
            "direct_controller_na_raw": _text(node, "DirectControllingNACd") if related else None,
            "controlled_organization_raw": control,
            "controlled_organization": _INDICATORS.get(control or ""),
            "transaction_type_raw": _text(node, "TransactionTypeTxt") if tag == "TransactionsRelatedOrgGrp" else None,
            "transaction_indicator_raw": indicator,
            "transaction_indicator": _INDICATORS.get(indicator or ""),
            "source_locator_json": filing["source_locator_json"],
            "native_entry_json": _json(node),
        }
        if tag == "TransactionsRelatedOrgGrp":
            _money_from_node(item, "involved", node, "InvolvedAmt")
        else:
            _set_money(item, "involved", None, None, "not_applicable")
        items.append(item)
    return ("present" if schedule["children"] else "empty"), items


# Keep the 2023 archive revisions and the exact additional revisions exercised
# by spicy-docs #116. Form 990 family approval does not qualify EZ or PF.
_EZ_PF_VERSIONS = frozenset({
    "2020v4.0", "2020v4.1", "2020v4.2", "2021v4.0", "2021v4.1", "2021v4.2", "2022v4.1",
    "2023v5.0", "2024v5.5", "2025v4.0",
})
_OFFICER_GROUP = {
    "990": "Form990PartVIISectionAGrp",
    "990EZ": "OfficerDirectorTrusteeEmplGrp",
    "990PF": "OfficerDirTrstKeyEmplGrp",
}
_ADDITIONAL_VERSIONS = {
    "990EZ": _EZ_PF_VERSIONS,
    "990PF": _EZ_PF_VERSIONS,
    "990T": frozenset({
        "2020v1.0", "2020v1.1", "2020v1.2", "2020v1.3", "2021v4.1", "2021v4.2", "2021v4.3", "2022v6.0",
    }),
}
_DOCUMENTS = {
    SCHEDULE_C: ("schedule_c", "IRS990ScheduleC"),
    SCHEDULE_F: ("schedule_f", "IRS990ScheduleF"),
    SCHEDULE_J: ("schedule_j", "IRS990ScheduleJ"),
    PF_GRANTS: ("pf_supplement", "SupplementaryInformationGrp"),
}


def _additional_document(record: Mapping[str, Any], table: str) -> Mapping[str, Any] | None:
    key, name = _DOCUMENTS[table]
    if "form_fields" in record:
        if key not in record:
            raise RuntimeError(f"IRS streaming reader lacks {name} capture")
        return record[key]
    parent = _child(record["native_xml"], "ReturnData")
    if table == PF_GRANTS:
        parent = _child(parent, "IRS990PF")
    return _child(parent, name)


def _detail_fields(
    table: str,
    item: dict[str, Any],
    node: Mapping[str, Any],
    *,
    pf_enclave_rows: list[dict[str, Any]] | None = None,
) -> None:
    if table == PF_GRANTS:
        # Segregate verified organization grantees from individual/unknown recipients fail-closed.
        fields = ("RecipientBusinessName", "RecipientPersonNm")
        field_label = ",".join(key for key in fields if _child(node, key) is not None) or None
        segregation, raw = _classify_pf_grant(node)
        paid_usd = _money_from_node(item, "paid", node, "Amt")
        item["recipient_name_field"] = field_label
        item["privacy_segregation"] = segregation
        if segregation == "public_org":
            item.update(
                grantee_organization_name=raw["raw_recipient_name"],
                grantee_city=raw["raw_city"],
                grantee_state=raw["raw_state"],
                grantee_country=raw["raw_country"],
                grantee_relationship=raw["grantee_relationship"],
                grantee_foundation_status=raw["grantee_foundation_status"],
                grant_purpose=_scrub_grant_purpose(raw["grant_purpose"]),
            )
        else:
            item.update(
                grantee_organization_name=None,
                grantee_city=None,
                grantee_state=None,
                grantee_country=None,
                grantee_relationship=None,
                grantee_foundation_status=None,
                grant_purpose=None,
            )
            if pf_enclave_rows is not None:
                pf_enclave_rows.append({
                    "filing_id": item["filing_id"],
                    "ein": item["ein"],
                    "submission_year": item["submission_year"],
                    "entry_ordinal": item["entry_ordinal"],
                    "recipient_name_field": field_label,
                    "raw_recipient_name": raw["raw_recipient_name"],
                    "raw_recipient_address": raw["raw_recipient_address"],
                    "raw_city": raw["raw_city"],
                    "raw_state": raw["raw_state"],
                    "raw_zip": raw["raw_zip"],
                    "grantee_relationship": raw["grantee_relationship"],
                    "grantee_foundation_status": raw["grantee_foundation_status"],
                    "grant_purpose": raw["grant_purpose"],
                    "paid_usd": paid_usd,
                    "source_xpath": item["source_xpath"],
                    "privacy_segregation": segregation,
                })
        return
    if table == SCHEDULE_J:
        node = _public_officer_node(node)
    item["native_entry_json"] = _json(node)
    if table == SCHEDULE_C:
        item.update(
            value_raw=None if node["children"] else node["text"],
            organization_name=_name(_child(node, "OrganizationBusinessName")),
            listed_ein_raw=_text(node, "EIN"),
            listed_ein_status=_related_ein_status(node, item["ein"]),
        )
        if item["source_element"].endswith("Amt") and not node["children"]:
            _money_from_node(item, "amount", node)
        else:
            _set_money(item, "amount", None, None, "not_applicable")
        _money_from_node(item, "filing_organizations", node, "FilingOrganizationsTotalAmt")
        _money_from_node(item, "affiliated_group", node, "AffiliatedGroupTotalAmt")
    elif table == SCHEDULE_F:
        item.update(
            region=_text(node, "RegionTxt"), purpose=_text(node, "PurposeOfGrantTxt"),
            assistance_type=_text(node, "TypeOfAssistanceTxt"), recipient_count_raw=_text(node, "RecipientCnt"),
        )
        _money_from_node(item, "cash", node, "CashGrantAmt")
        _money_from_node(item, "noncash", node, "NonCashAssistanceAmt")
    elif table == SCHEDULE_J:
        item.update(
            person_name=_text(node, "PersonNm"), business_name=_name(_child(node, "BusinessName")),
            title=_text(node, "TitleTxt"),
        )
        _money_from_node(item, "filing_compensation", node, "TotalCompensationFilingOrgAmt")
        _money_from_node(item, "related_compensation", node, "TotalCompensationRltdOrgsAmt")


_DETAIL_ELEMENTS = {
    PF_GRANTS: {"GrantOrContributionPdDurYrGrp"},
    SCHEDULE_F: {"GrantsToOrgOutsideUSGrp", "ForeignIndividualsGrantsGrp"},
    SCHEDULE_J: {"RltdOrgOfficerTrstKeyEmplGrp"},
}


def _additional_details(
    record: Mapping[str, Any],
    filing: Mapping[str, Any],
    *,
    pf_enclave_rows: list[dict[str, Any]] | None = None,
) -> tuple[dict[str, str], dict[str, list[dict[str, Any]]]]:
    """Record schedule presence independently of whether the document has in-scope items."""
    statuses: dict[str, str] = {}
    items: dict[str, list[dict[str, Any]]] = {name: [] for name in ADDITIONAL_TABLES}
    for table, rows in items.items():
        doc = _additional_document(record, table)
        if doc is None:
            statuses[table] = "absent"
            continue
        allowed = {
            SCHEDULE_C: ("990", "990EZ"), SCHEDULE_F: ("990",), SCHEDULE_J: ("990",), PF_GRANTS: ("990PF",),
        }
        if filing["return_type"] not in allowed[table]:
            raise ValueError(f"Unexpected IRS document {table} for {filing['return_type']}")
        for ordinal, node in enumerate(doc["children"], 1):
            if not node["tag"].startswith(_IRS_NAMESPACE):
                continue
            name = node["tag"].removeprefix(_IRS_NAMESPACE)
            if table == SCHEDULE_C:
                if name == "SupplementalInformationDetail":
                    continue
            elif name not in _DETAIL_ELEMENTS[table]:
                continue
            item = {key: filing[key] for key in ("filing_id", "ein", "submission_year", "source_locator_json")}
            item.update(entry_ordinal=ordinal, source_element=name, source_xpath=node["source_xpath"])
            _detail_fields(table, item, node, pf_enclave_rows=pf_enclave_rows)
            rows.append(item)
        statuses[table] = "with_items" if rows else "without_items" if doc["children"] else "empty"
    return statuses, items


_OFFICER_ADDRESS_FIELDS = frozenset({
    "USAddress", "ForeignAddress", "AddressLine1Txt", "AddressLine2Txt", "AddressLine1", "AddressLine2",
})
_OFFICER_SSN = re.compile(r"(?<![\w-])\d{3}-\d{2}-\d{4}(?![\w-])")
# Bare digits are ambiguous outside a person's name or a Social Security field.
_OFFICER_DIGITS = re.compile(r"(?<![\w-])\d{9}(?![\w-])")
_LABELED_SSN = re.compile(r"\b(?:SSN|Social Security Number)\b[ \t:#-]*+\d{9}(?![\w-])", re.I)


def _public_officer_text(value: str, field: str = "") -> str:
    value = _LABELED_SSN.sub("[redacted]", _OFFICER_SSN.sub("[redacted]", value))
    if field.endswith(("PersonNm", "PersonName", "SSN", "SocialSecurityNumber")):
        value = _OFFICER_DIGITS.sub("[redacted]", value)
    return redact_consumer_emails(value)


def _public_officer_node(node: Mapping[str, Any]) -> dict[str, Any]:
    """Keep source positions, but omit residential addresses from the public officer record."""
    public = dict(node)
    if node["children"]:
        public["children"] = [
            _public_officer_node(child) for child in node["children"]
            if child["tag"].rsplit("}", 1)[-1] not in _OFFICER_ADDRESS_FIELDS
        ]
    for field in ("text", "tail"):
        if value := node.get(field):
            public[field] = _public_officer_text(value, node["tag"] if field == "text" else "")
    if attributes := node.get("attributes"):
        public["attributes"] = {key: _public_officer_text(value, key) for key, value in attributes.items()}
    return public


def _additional_filing(row: dict[str, Any], form: Mapping[str, Any], *, streaming: bool) -> dict[str, Any]:
    # Do not equate PF disbursements or 990-T taxable income with Part I totals.
    for field in ("revenue", "expenses", "grants_paid"):
        _set_money(row, field, None, None, "not_applicable")
    if row["return_type"] == "990EZ":
        take = _money_from_map if streaming else _money_from_node
        take(row, "revenue", form, "TotalRevenueAmt")
        take(row, "expenses", form, "TotalExpensesAmt")
    row["revenue_reconciliation"] = row["expenses_reconciliation"] = "not_applicable"
    row["schedule_i_status"] = "not_applicable"
    return row


def interpret(record: Mapping[str, Any]) -> tuple[dict[str, Any], list[dict[str, Any]], list[dict[str, Any]]]:
    """Return filing, officer and Schedule I domestic-organization grant observations.

    Accepts both streaming ``scan_form990_return()`` dicts (preferred, zero DOM
    retention) and legacy ``parse_return()`` dicts. Amounts are reported whole US
    dollars, never scaled or converted. Missing values remain NULL with an explicit
    status. Absent schedules establish no claim that an organization paid no grants.
    """
    from spicy_docs.sources.irs_form990 import canonical_index_return_type

    submission_year = record["submission_year"]
    index = record.get("native_index")
    if index is None:
        if (
            submission_year not in LEGACY_ARCHIVE_YEARS
            or record.get("archive_year") != submission_year
            or record.get("index_match") != "xml_only_unindexed"
            or record.get("index_year") is not None
            or record.get("index_row") is not None
            or "form_fields" not in record
        ):
            raise ValueError("Missing native index outside a validated legacy XML-only archive record")
        return_type = record["return_type"]
        identity = {
            "ein": record["ein"],
            "organization_name": record["organization_name"],
            "return_id": None,
            "tax_period": record["tax_period"],
            "index_native_json": None,
        }
    else:
        return_type = canonical_index_return_type(
            index["RETURN_TYPE"], submission_year=record.get("index_year", submission_year)
        )
        identity = {
            "ein": index["EIN"],
            "organization_name": index["TAXPAYER_NAME"],
            "return_id": index["RETURN_ID"],
            "tax_period": index["TAX_PERIOD"],
            "index_native_json": _json(index),
        }
    if (
        return_type not in {"990", *_ADDITIONAL_VERSIONS}
        or record.get("return_type", return_type) != return_type
        or (return_type != "990" and "form_fields" in record and record.get("header", {}).get("ReturnTypeCd") != return_type)
        or (index is not None and index["OBJECT_ID"] != record["object_id"])
    ):
        raise ValueError(f"Unsupported IRS form type or conflicting filing identity: {return_type!r}")
    return_version = record.get("return_version")
    if return_type != "990" and return_version not in _ADDITIONAL_VERSIONS[return_type]:
        raise UnsupportedReturnVersionError(
            f"Unsupported IRS {return_type} returnVersion {return_version!r}; visual qualification required"
        )
    if return_type == "990" and resolve_version_spec(return_version) is None:
        raise UnsupportedReturnVersionError(
            f"Unsupported IRS Form 990 returnVersion {return_version!r}; visual qualification required"
        )

    locator = _json(record["source_locator"])

    if "form_fields" in record:
        header_fields = record["header"]
        form = record["form_fields"]
        tax_year = header_fields.get("TaxYr")
        tax_period_begin = header_fields.get("TaxPeriodBeginDt")
        tax_period_end = header_fields.get("TaxPeriodEndDt")
        if "AmendedReturnInd" not in form:
            amended = None
            amended_status = "absent"
        else:
            amended = form["AmendedReturnInd"]
            if amended not in _VALID_AMENDED_VALUES:
                raise ValueError("IRS amended-return indicator changed")
            amended_status = "empty" if amended in {None, ""} else "reported"
        document_cnt_status = record.get("document_cnt_status", "absent")
        if document_cnt_status not in _VALID_DOCUMENT_CNT_STATUS:
            raise ValueError(f"Unexpected IRS document_cnt_status: {document_cnt_status!r}")

        row: dict[str, Any] = {
            **identity,
            "filing_id": record["object_id"],
            "submission_year": submission_year,
            "return_type": return_type,
            "return_version": return_version,
            "tax_year": tax_year,
            "tax_period_begin": tax_period_begin,
            "tax_period_end": tax_period_end,
            "amended_raw": amended,
            "amended_status": amended_status,
            "document_cnt_status": document_cnt_status,
            "source_locator_json": locator,
        }
        officer_nodes = record["part_vii_entries"]
        schedule_present = record["schedule_i_present"]
        schedule_i_nodes = record["schedule_i_grants"]
    else:
        root = record["native_xml"]
        header, data = _child(root, "ReturnHeader"), _child(root, "ReturnData")
        form = _child(data, "IRS" + return_type)
        if form is None:
            raise ValueError(f"IRS XML is missing IRS{return_type} body")
        amended_node = _child(form, "AmendedReturnInd")
        amended = amended_node["text"] if amended_node is not None else None
        if amended not in _VALID_AMENDED_VALUES:
            raise ValueError("IRS amended-return indicator changed")
        document_cnt_status = record.get("document_cnt_status") or _legacy_document_cnt_status(data)
        if document_cnt_status not in _VALID_DOCUMENT_CNT_STATUS:
            raise ValueError(f"Unexpected IRS document_cnt_status: {document_cnt_status!r}")
        row = {
            **identity,
            "filing_id": record["object_id"],
            "submission_year": submission_year,
            "return_type": return_type,
            "return_version": return_version,
            "tax_year": _text(header, "TaxYr"),
            "tax_period_begin": _text(header, "TaxPeriodBeginDt"),
            "tax_period_end": _text(header, "TaxPeriodEndDt"),
            "amended_raw": amended,
            "amended_status": "absent" if amended_node is None else "empty" if amended in {None, ""} else "reported",
            "document_cnt_status": document_cnt_status,
            "source_locator_json": locator,
        }
        parent = _child(form, "OfficerDirTrstKeyEmplInfoGrp") if return_type == "990PF" else form
        officer_nodes = [
            node for node in (parent or {}).get("children", ())
            if node["tag"] == _IRS_NAMESPACE + _OFFICER_GROUP.get(return_type, "")
        ]
        schedule = _child(data, "IRS990ScheduleI")
        schedule_present = schedule is not None
        schedule_i_nodes = [
            node for node in (schedule or {}).get("children", ()) if node["tag"] == _IRS_NAMESPACE + "RecipientTable"
        ]

    # PF paid grants always go through _additional_details and its recipient
    # segregation. Never copy the PF supplement into public native_entry_json.
    if (schedule_present or schedule_i_nodes) and return_type not in {"990", "990EZ"}:
        raise ValueError(f"Unexpected Schedule I for {return_type}")
    if return_type == "990":
        streaming = "form_fields" in record

        def amount(*path: str):
            return _amount_from_map(form, "/".join(path)) if streaming else _amount_from_node(form, *path)

        revenue = _set_money(row, "revenue", *amount("CYTotalRevenueAmt"))
        expenses = _set_money(row, "expenses", *amount("CYTotalExpensesAmt"))
        _set_money(row, "grants_paid", *amount("CYGrantsAndSimilarPaidAmt"))
        row["revenue_reconciliation"] = _reconcile(revenue, amount("TotalRevenueGrp", "TotalRevenueColumnAmt")[1])
        row["expenses_reconciliation"] = _reconcile(expenses, amount("TotalFunctionalExpensesGrp", "TotalAmt")[1])
        row["schedule_i_status"] = "present" if schedule_present else "absent"
    else:
        _additional_filing(row, form, streaming="form_fields" in record)
        # Only explicit RecipientTable entries are structured grants. Do not
        # infer an EZ recipient or amount from free-form Schedule O prose.
        if schedule_present:
            row["schedule_i_status"] = "present"

    officers: list[dict[str, Any]] = []
    for node in officer_nodes:
        if return_type not in _OFFICER_GROUP or node["tag"] != _IRS_NAMESPACE + _OFFICER_GROUP[return_type]:
            raise ValueError(f"Unexpected officer group for {return_type}")
        # Derive both the public columns and the JSON from the same sanitized copy.
        node = _public_officer_node(node)
        officer: dict[str, Any] = {
            "filing_id": row["filing_id"],
            "ein": row["ein"],
            "submission_year": submission_year,
            "entry_ordinal": len(officers) + 1,
            "source_xpath": node["source_xpath"],
            "person_name": _text(node, "PersonNm"),
            "business_name": _name(_child(node, "BusinessName")),
            "title": _text(node, "TitleTxt"),
            "native_entry_json": _json(node),
            "source_locator_json": locator,
        }
        for prefix, field_name in (
            ("compensation", "ReportableCompFromOrgAmt" if return_type == "990" else "CompensationAmt"),
            ("related_compensation", "ReportableCompFromRltdOrgAmt"),
            ("other_compensation", "OtherCompensationAmt"),
        ):
            _money_from_node(officer, prefix, node, field_name)
        officers.append(officer)

    grants: list[dict[str, Any]] = []
    for node in schedule_i_nodes:
        if not schedule_present or node["tag"] != _IRS_NAMESPACE + "RecipientTable":
            raise ValueError("Unexpected Schedule I grant group")
        grant: dict[str, Any] = {
            "filing_id": row["filing_id"],
            "ein": row["ein"],
            "submission_year": submission_year,
            "entry_ordinal": len(grants) + 1,
            "source_xpath": node["source_xpath"],
            "recipient_ein": _text(node, "RecipientEIN"),
            "recipient_name": _name(_child(node, "RecipientBusinessName")),
            "purpose": _text(node, "PurposeOfGrantTxt"),
            "native_entry_json": _json(node),
            "source_locator_json": locator,
        }
        _money_from_node(grant, "cash", node, "CashGrantAmt")
        _money_from_node(grant, "noncash", node, "NonCashAssistanceAmt")
        grants.append(grant)

    return row, officers, grants


@dataclass(frozen=True, slots=True)
class XMLOnlyExclusion:
    """A validated non-990 missing from both legacy indexes."""

    object_id: str
    return_type: str
    archive_path: Path
    member_name: str
    archive_url: str
    archive_sha256: str


def build_irs_form990_year(
    submission_year: int,
    archive_iter: Iterable[Any],
    output_dir: Path,
    *,
    batch_size: int = DEFAULT_BATCH_SIZE,
    max_shard_bytes: int = TARGET_PARTITION_SHARD_MAX_BYTES,
    max_quarantined_rows: int = DEFAULT_MAX_QUARANTINED_ROWS,
    max_quarantined_ratio: float = DEFAULT_MAX_QUARANTINED_RATIO,
    strict_versions: bool = False,
    index_summary: Mapping[str, Any] | None = None,
    archive_dispositions: Sequence[Mapping[str, Any]] | None = None,
    summary_out: Path | None = None,
    quarantined_out: Path | None = None,
    read_exclusion_hashes: Callable[[Sequence[XMLOnlyExclusion]], Mapping[XMLOnlyExclusion, str]] | None = None,
    reviewed_reposts: Reviewed2020Reposts | None = None,
    enclave_dir: Path | None = None,
    enclave_writer: EnclaveParquetWriter | None = None,
) -> dict[str, Any]:
    """Stream one submission year of Form 990 returns directly into partitioned Zstd Parquet files.

    Writes ``<output_dir>/<table>/submission_year=<YYYY>/part-NNNNNN.parquet`` atomically
    through a sibling temporary directory. Deduplicates byte-identical reposted ``OBJECT_ID``
    members within the year, keeps the first filing for proven 2020 reposts, and quarantines
    other conflicting-bytes duplicates and bounded anomalies
    (including unqualified ``returnVersion`` values up to ``max_quarantined_ratio``), and
    never collapses distinct-``OBJECT_ID`` amended filings.
    """
    from spicy_docs.sources.irs_form990 import IRS990Anomaly, IRS990ParsedReturn, IRS990SkippedMember

    if type(submission_year) is not int or not 2011 <= submission_year <= 2099:
        raise ValueError(f"Invalid submission_year: {submission_year!r}")
    if type(batch_size) is not int or batch_size <= 0:
        raise ValueError("batch_size must be a positive integer")
    if type(max_quarantined_rows) is not int or max_quarantined_rows < 0:
        raise ValueError("max_quarantined_rows must be a non-negative integer")
    if (
        not isinstance(max_quarantined_ratio, (int, float))
        or isinstance(max_quarantined_ratio, bool)
        or not 0.0 <= max_quarantined_ratio <= 1.0
    ):
        raise ValueError("max_quarantined_ratio must be between 0.0 and 1.0")

    if enclave_dir is not None and enclave_writer is not None:
        raise ValueError("Pass either enclave_dir or enclave_writer, not both")
    output_dir = Path(output_dir)
    if enclave_dir is not None:
        from spicy_regs.enclave_sidecar import validate_enclave_dir

        validate_enclave_dir(enclave_dir, (output_dir,))
    output_dir.mkdir(parents=True, exist_ok=True)
    destinations = {
        name: output_dir / name / f"submission_year={submission_year}"
        for name in SCHEMAS
    }
    if any(dest.exists() for dest in destinations.values()):
        raise ValueError(f"Use fresh output paths for IRS Form 990 submission_year={submission_year}")

    seen_oids: dict[str, str] = {}
    seen_exclusions: dict[str, XMLOnlyExclusion] = {}
    exclusion_reposts: list[tuple[XMLOnlyExclusion, XMLOnlyExclusion]] = []
    duplicate_identical_oids = 0
    admitted_by_index_match: Counter[str] = Counter()
    admitted_by_archive: dict[str, Counter[str]] = defaultdict(Counter)
    duplicates_by_archive: Counter[str] = Counter()
    reviewed_reposts_by_archive: Counter[str] = Counter()
    transform_anomalies_by_archive: dict[str, Counter[str]] = defaultdict(Counter)
    quarantined: list[dict[str, Any]] = []
    quarantined_by_reason: Counter[str] = Counter()
    excluded_by_return_type: Counter[str] = Counter()
    return_version_counts: Counter[str] = Counter()
    document_cnt_status_counts: Counter[str] = Counter()
    amended_status_counts: Counter[str] = Counter()
    schedule_i_status_counts: Counter[str] = Counter()
    schedule_r_status_counts: Counter[str] = Counter()
    schedule_r_no_items: Counter[str] = Counter()
    admitted_forms: Counter[str] = Counter()
    amendments_by_form = {name: Counter() for name in ("990", *_ADDITIONAL_VERSIONS)}
    detail_statuses = {name: Counter() for name in ADDITIONAL_TABLES}
    revenue_reconciliation_counts: Counter[str] = Counter()
    expenses_reconciliation_counts: Counter[str] = Counter()
    row_counts: dict[str, int] = {name: 0 for name in SCHEMAS}

    def record_quarantine(entry: dict[str, Any], *, archive_url: str | None = None) -> None:
        reason = str(entry["reason"])
        if len(quarantined) >= max_quarantined_rows:
            raise ValueError(
                f"IRS Form 990 submission_year={submission_year} quarantined anomaly count exceeded "
                f"max_quarantined_rows={max_quarantined_rows} ({reason}: {entry.get('detail')})"
            )
        quarantined.append(entry)
        quarantined_by_reason[reason] += 1
        if archive_url is not None:
            transform_anomalies_by_archive[archive_url][reason] += 1

    def record_identical_duplicate(archive_url: str | None) -> None:
        nonlocal duplicate_identical_oids
        duplicate_identical_oids += 1
        if archive_url is not None:
            duplicates_by_archive[archive_url] += 1

    def record_conflicting_duplicate(
        oid: str,
        *,
        member_name: str | None,
        archive_sha: str | None,
        member_sha: str | None,
        existing_member_sha: str | None,
        archive_url: str | None,
        exclusion: XMLOnlyExclusion | None = None,
        mixed_forms: bool = False,
    ) -> None:
        detail = "Duplicate OBJECT_ID with differing XML bytes within submission_year"
        entry = {
            "submission_year": submission_year,
            "reason": "conflicting_duplicate_oid",
            "detail": detail,
            "object_id": oid,
            "member_name": member_name,
            "archive_sha256": archive_sha,
            "member_sha256": member_sha,
            "existing_member_sha256": existing_member_sha,
        }
        if exclusion is not None:
            entry["excluded_return_type"] = exclusion.return_type
            if mixed_forms:
                detail = (
                    f"XML-only Form 990 and {exclusion.return_type} share OBJECT_ID {oid} "
                    f"(excluded member {exclusion.member_name} in {exclusion.archive_url})"
                )
                entry["detail"] = detail
        record_quarantine(entry, archive_url=archive_url)
        if mixed_forms:
            # Refuse the scratch build even if the first filing has already been flushed.
            raise ValueError(f"IRS Form 990 submission_year={submission_year} conflicting_duplicate_oid: {detail}")

    enclave_ctx = (
        EnclaveParquetWriter(
            enclave_dir,
            PF_GRANTS_ENCLAVE_FILE,
            PF_GRANTS_ENCLAVE_SCHEMA,
            public_dirs=(output_dir,),
            batch_size=batch_size,
        )
        if enclave_dir is not None
        else nullcontext(enclave_writer)
    )
    with TemporaryDirectory(dir=output_dir, prefix=f".irs990-{submission_year}-") as scratch, enclave_ctx as active_enclave:
        scratch_dir = Path(scratch)
        scratch_files = {name: scratch_dir / f"{name}.parquet" for name in SCHEMAS}
        dictionaries = {
            name: [col for col in schema.names if not col.endswith("_json") and col != "source_xpath"]
            for name, schema in SCHEMAS.items()
        }
        writers = {
            name: ParquetWriter(
                scratch_files[name],
                schema,
                compression="zstd",
                use_dictionary=dictionaries[name],
            )
            for name, schema in SCHEMAS.items()
        }
        buffers: dict[str, dict[str, list[Any]]] = {
            name: {col: [] for col in schema.names} for name, schema in SCHEMAS.items()
        }
        buffered_counts: dict[str, int] = {name: 0 for name in SCHEMAS}
        try:
            def flush(name: str) -> None:
                if buffered_counts[name]:
                    table = pa.Table.from_pydict(buffers[name], schema=SCHEMAS[name])
                    for values in buffers[name].values():
                        values.clear()
                    buffered_counts[name] = 0
                    writers[name].write_table(table, row_group_size=batch_size)
                    del table
                    gc.collect()
                    pa.default_memory_pool().release_unused()

            def append_row(name: str, row_dict: Mapping[str, Any]) -> None:
                cols = buffers[name]
                for col, values in cols.items():
                    values.append(row_dict[col])
                buffered_counts[name] += 1
                if buffered_counts[name] >= batch_size:
                    flush(name)

            for item in archive_iter:
                if isinstance(item, XMLOnlyExclusion):
                    oid = item.object_id
                    if oid in seen_oids:
                        record_conflicting_duplicate(
                            oid, member_name=item.member_name, archive_sha=item.archive_sha256,
                            member_sha=None, existing_member_sha=seen_oids[oid], archive_url=item.archive_url,
                            exclusion=item, mixed_forms=True,
                        )
                    prior_exclusion = seen_exclusions.get(oid)
                    if prior_exclusion is None:
                        seen_exclusions[oid] = item
                        excluded_by_return_type[item.return_type] += 1
                    else:
                        exclusion_reposts.append((prior_exclusion, item))
                    continue

                if isinstance(item, IRS990SkippedMember):
                    if item.reason == "excluded_return_type" and item.return_type:
                        excluded_by_return_type[item.return_type] += 1
                    continue

                if isinstance(item, IRS990Anomaly):
                    if item.reason in _FATAL_ARCHIVE_ANOMALIES:
                        raise ValueError(
                            f"Fatal IRS Form 990 archive anomaly ({item.reason}) on {item.member_name}: {item.detail}"
                        )
                    record_quarantine({
                        "submission_year": submission_year,
                        "reason": item.reason,
                        "detail": item.detail,
                        "object_id": item.object_id,
                        "member_name": item.member_name,
                        "return_type": item.return_type,
                        "archive_sha256": item.archive_sha256,
                        "member_sha256": item.member_sha256,
                    })
                    continue

                record = item.record if isinstance(item, IRS990ParsedReturn) else item
                if not isinstance(record, Mapping):
                    raise TypeError(f"Unexpected item in IRS Form 990 archive stream: {type(item).__name__}")

                if record.get("submission_year") != submission_year:
                    raise ValueError(
                        f"IRS Form 990 record submission_year={record.get('submission_year')!r} "
                        f"differs from target partition submission_year={submission_year}"
                    )

                oid = str(record["object_id"])
                locator = record.get("source_locator") or {}
                member_sha = locator.get("member_sha256")
                archive_sha = locator.get("archive_sha256")
                member_name = locator.get("member_name")
                archive_url = (locator.get("archive") or {}).get("request_url")
                index_match = record.get("index_match")

                if oid in seen_oids:
                    if member_sha and seen_oids[oid] == member_sha:
                        record_identical_duplicate(archive_url)
                        continue
                    if archive_url is not None and reviewed_reposts is not None and reviewed_reposts.prove(record):
                        reviewed_reposts_by_archive[archive_url] += 1
                        continue
                    record_conflicting_duplicate(
                        oid, member_name=member_name, archive_sha=archive_sha, member_sha=member_sha,
                        existing_member_sha=seen_oids[oid], archive_url=archive_url,
                    )
                    continue

                try:
                    filing, officers, grants = interpret(record)
                    schedule_r_status, schedule_r = interpret_schedule_r(record, filing)
                    pf_enclave_rows: list[dict[str, Any]] | None = [] if active_enclave is not None else None
                    statuses, details = _additional_details(record, filing, pf_enclave_rows=pf_enclave_rows)
                except UnsupportedReturnVersionError as error:
                    if strict_versions:
                        raise
                    record_quarantine({
                        "submission_year": submission_year,
                        "reason": "unsupported_return_version",
                        "detail": str(error),
                        "object_id": oid,
                        "return_version": record.get("return_version"),
                        "member_name": member_name,
                        "archive_sha256": archive_sha,
                        "member_sha256": member_sha,
                    }, archive_url=archive_url)
                    continue
                except ValueError as error:
                    record_quarantine({
                        "submission_year": submission_year,
                        "reason": "interpret_error",
                        "detail": str(error),
                        "object_id": oid,
                        "return_version": record.get("return_version"),
                        "member_name": member_name,
                        "archive_sha256": archive_sha,
                        "member_sha256": member_sha,
                    }, archive_url=archive_url)
                    continue

                if index_match == "xml_only_unindexed" and (exclusion := seen_exclusions.get(oid)) is not None:
                    record_conflicting_duplicate(
                        oid, member_name=member_name, archive_sha=archive_sha, member_sha=member_sha,
                        existing_member_sha=None, archive_url=archive_url, exclusion=exclusion, mixed_forms=True,
                    )
                seen_oids[oid] = member_sha or ""
                if reviewed_reposts is not None:
                    reviewed_reposts.remember(record)
                if index_match is not None:
                    admitted_by_index_match[index_match] += 1
                if archive_url is not None:
                    admitted_by_archive[archive_url][index_match or "indexed"] += 1
                append_row(FILINGS, filing)
                row_counts[FILINGS] += 1
                form_name = filing["return_type"]
                admitted_forms[form_name] += 1
                amendments_by_form[form_name][filing["amended_status"]] += 1
                for table_name, status in statuses.items():
                    detail_statuses[table_name][status] += 1
                details.update({OFFICERS: officers, GRANTS: grants, SCHEDULE_R: schedule_r})
                for table_name, entries in details.items():
                    for entry in entries:
                        append_row(table_name, entry)
                    row_counts[table_name] += len(entries)
                if active_enclave is not None and pf_enclave_rows:
                    for enclave_row in pf_enclave_rows:
                        active_enclave.write_row(enclave_row)
                schedule_r_status_counts[schedule_r_status] += 1
                if schedule_r_status == "present" and not schedule_r:
                    schedule_r_no_items[_uncovered_schedule_parts(record)] += 1
                return_version_counts[filing["return_version"]] += 1
                document_cnt_status_counts[filing["document_cnt_status"]] += 1
                amended_status_counts[filing["amended_status"]] += 1
                schedule_i_status_counts[filing["schedule_i_status"]] += 1
                revenue_reconciliation_counts[filing["revenue_reconciliation"]] += 1
                expenses_reconciliation_counts[filing["expenses_reconciliation"]] += 1

            if exclusion_reposts:
                if read_exclusion_hashes is None:
                    raise ValueError("IRS XML-only exclusion reposts require a member hash reader")
                members = list(dict.fromkeys(member for pair in exclusion_reposts for member in pair))
                hashes = read_exclusion_hashes(members)
                for prior_exclusion, repost in exclusion_reposts:
                    member_sha = hashes[repost]
                    existing_sha = hashes[prior_exclusion]
                    if member_sha == existing_sha:
                        record_identical_duplicate(repost.archive_url)
                    else:
                        record_conflicting_duplicate(
                            repost.object_id, member_name=repost.member_name, archive_sha=repost.archive_sha256,
                            member_sha=member_sha, existing_member_sha=existing_sha, archive_url=repost.archive_url,
                            exclusion=repost,
                        )

            if row_counts[FILINGS] == 0:
                raise ValueError(
                    f"IRS Form 990 submission_year={submission_year} produced zero qualified Form 990 filings "
                    f"(quarantined={len(quarantined)})"
                )
            total_evaluated = row_counts[FILINGS] + len(quarantined)
            if quarantined and (len(quarantined) / total_evaluated) > max_quarantined_ratio:
                raise ValueError(
                    f"IRS Form 990 submission_year={submission_year} quarantined anomaly ratio "
                    f"({len(quarantined)}/{total_evaluated}) exceeded max_quarantined_ratio={max_quarantined_ratio}; "
                    f"reasons={dict(sorted(quarantined_by_reason.items()))}"
                )

            for name in SCHEMAS:
                flush(name)
        finally:
            for writer in writers.values():
                writer.close()

        if reviewed_reposts is not None:
            batch_counts = {batch.repost_url: batch.pair_count for batch in reviewed_reposts.batches()}
            if batch_counts != reviewed_reposts_by_archive:
                raise ValueError("IRS reviewed repost dispositions differ from accepted batch counts")

        # The reader counts every ZIP entry. The legacy stream also resolves year-wide exclusion reposts.
        disposition_excluded: Counter[str] = Counter()
        parsed_by_index_match: Counter[str] = Counter()
        excluded_by_index_match: Counter[str] = Counter()
        disposition_list = [dict(d) for d in (archive_dispositions or ())]
        for disp in disposition_list:
            disposition_excluded.update(disp.get("excluded_by_return_type", {}))
            parsed_by_index_match.update(disp.get("parsed_by_index_match", {}))
            excluded_by_index_match.update(disp.get("excluded_by_index_match", {}))
            if "url" in disp:
                url = disp["url"]
                admitted = admitted_by_archive[url]
                disp["admitted_form990"] = sum(admitted.values())
                disp["duplicate_identical_oids"] = duplicates_by_archive[url]
                if reviewed_reposts_by_archive[url]:
                    disp["duplicate_reviewed_repost_oids"] = reviewed_reposts_by_archive[url]
                disp["transform_anomalies_by_reason"] = dict(sorted(transform_anomalies_by_archive[url].items()))
                if submission_year in LEGACY_ARCHIVE_YEARS:
                    disp["admitted_by_index_match"] = dict(sorted(admitted.items()))
        if seen_exclusions:
            excluded_by_index_match["xml_only_unindexed"] = len(seen_exclusions)
        if read_exclusion_hashes is None and disposition_excluded:
            excluded_by_return_type = disposition_excluded

        members = {
            name: stage_partition(
                scratch_files[name], scratch_dir / name, max_shard_bytes=max_shard_bytes,
                use_dictionary=dictionaries[name],
            )
            for name in SCHEMAS
        }
        partition_members = {
            name: [(dest / part.name).relative_to(output_dir).as_posix() for part in members[name]]
            for name, dest in destinations.items()
        }
        summary: dict[str, Any] = {
            "format": "spicy-irs-form990-year-summary",
            "version": 1,
            "submission_year": submission_year,
            "rows": dict(row_counts),
            "admitted_by_return_type": dict(sorted(admitted_forms.items())),
            "amendment_status_by_return_type": {k: dict(v) for k, v in amendments_by_form.items() if v},
            "detail_status_counts": {k: dict(v) for k, v in detail_statuses.items()},
            "return_version_counts": dict(sorted(return_version_counts.items())),
            "document_cnt_status_counts": dict(sorted(document_cnt_status_counts.items())),
            "amended_status_counts": dict(sorted(amended_status_counts.items())),
            "schedule_i_status_counts": dict(sorted(schedule_i_status_counts.items())),
            "schedule_r_status_counts": dict(sorted(schedule_r_status_counts.items())),
            "schedule_r_filings_with_items": schedule_r_status_counts["present"] - sum(schedule_r_no_items.values()),
            "schedule_r_nonempty_without_items_by_part": dict(sorted(schedule_r_no_items.items())),
            "revenue_reconciliation_counts": dict(sorted(revenue_reconciliation_counts.items())),
            "expenses_reconciliation_counts": dict(sorted(expenses_reconciliation_counts.items())),
            "excluded_by_return_type": dict(sorted(excluded_by_return_type.items())),
            "duplicate_identical_oids": duplicate_identical_oids,
            "quarantined_count": len(quarantined),
            "quarantined_by_reason": dict(sorted(quarantined_by_reason.items())),
            "partition_files": {
                # A directory points readers at all members of a split year. Keep single-file paths compatible.
                name: paths[0] if len(paths) == 1 else destinations[name].relative_to(output_dir).as_posix()
                for name, paths in partition_members.items()
            },
            "partition_members": partition_members,
        }
        if index_summary is not None:
            summary["index"] = dict(index_summary)
        if reviewed_reposts_by_archive:
            summary["duplicate_reviewed_repost_oids"] = sum(reviewed_reposts_by_archive.values())
        if disposition_list:
            summary["archives"] = disposition_list
        if submission_year in LEGACY_ARCHIVE_YEARS:
            summary["admitted_by_index_match"] = dict(sorted(admitted_by_index_match.items()))
            summary["parsed_by_index_match"] = dict(sorted(parsed_by_index_match.items()))
            summary["excluded_by_index_match"] = dict(sorted(excluded_by_index_match.items()))

        moved: list[Path] = []
        try:
            for name, dest in destinations.items():
                dest.parent.mkdir(parents=True, exist_ok=True)
                (scratch_dir / name).rename(dest)
                moved.append(dest)
        except BaseException:
            for dest in moved:
                dest.rename(scratch_dir / dest.parent.name)
            raise

        if quarantined_out is not None and quarantined:
            quarantined_tmp = scratch_dir / "quarantined-anomalies.json"
            quarantined_tmp.write_text(
                json.dumps(
                    {
                        "format": "spicy-irs-form990-quarantined-anomalies",
                        "version": 1,
                        "submission_year": submission_year,
                        "count": len(quarantined),
                        "by_reason": dict(sorted(quarantined_by_reason.items())),
                        "rows": quarantined,
                    },
                    ensure_ascii=False,
                    indent=2,
                    sort_keys=True,
                )
                + "\n",
                encoding="utf-8",
            )
            q_dest = Path(quarantined_out)
            q_dest.parent.mkdir(parents=True, exist_ok=True)
            quarantined_tmp.replace(q_dest)

        if summary_out is not None:
            summary_tmp = scratch_dir / "irs990-population-summary.json"
            summary_tmp.write_text(
                json.dumps(summary, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
                encoding="utf-8",
            )
            s_dest = Path(summary_out)
            s_dest.parent.mkdir(parents=True, exist_ok=True)
            summary_tmp.replace(s_dest)

        return summary


def build_irs_form990(
    records: Iterable[Mapping[str, Any]],
    output_dir: Path,
    *,
    enclave_dir: Path | None = None,
) -> list[Path]:
    """Validate all selected filings before replacing any maintained flat table output."""
    output_dir = Path(output_dir)
    if enclave_dir is not None:
        from spicy_regs.enclave_sidecar import validate_enclave_dir

        validate_enclave_dir(enclave_dir, (output_dir,))
    output_dir.mkdir(parents=True, exist_ok=True)
    if any((output_dir / (name + ".parquet")).exists() for name in SCHEMAS):
        raise ValueError("Use fresh output paths for each IRS generation")
    rows: dict[str, list[dict[str, Any]]] = {name: [] for name in SCHEMAS}
    enclave_rows: list[dict[str, Any]] | None = [] if enclave_dir is not None else None
    seen: set[str] = set()
    for record in records:
        filing, officers, grants = interpret(record)
        if filing["filing_id"] in seen:
            raise ValueError("Duplicate IRS filing identity in selected slice")
        seen.add(filing["filing_id"])
        rows[FILINGS].append(filing)
        rows[OFFICERS].extend(officers)
        rows[GRANTS].extend(grants)
        rows[SCHEDULE_R].extend(interpret_schedule_r(record, filing)[1])
        for table, details in _additional_details(record, filing, pf_enclave_rows=enclave_rows)[1].items():
            rows[table].extend(details)
    if not seen:
        raise ValueError("IRS filing slice must contain an explicitly selected return")
    enclave_ctx = (
        EnclaveParquetWriter(
            enclave_dir,
            PF_GRANTS_ENCLAVE_FILE,
            PF_GRANTS_ENCLAVE_SCHEMA,
            public_dirs=(output_dir,),
        )
        if enclave_dir is not None
        else nullcontext(None)
    )
    with TemporaryDirectory(dir=output_dir) as scratch, enclave_ctx as active_enclave:
        built = [
            write_rows(rows[name], Path(scratch) / (name + ".parquet"), schema) for name, schema in SCHEMAS.items()
        ]
        if active_enclave is not None and enclave_rows:
            for enclave_row in enclave_rows:
                active_enclave.write_row(enclave_row)
        outputs = [(path, output_dir / path.name) for path in built]
        try:
            for source, destination in outputs:
                destination.hardlink_to(source)
        except BaseException:
            for source, destination in outputs:
                try:
                    if not destination.is_symlink() and destination.samefile(source):
                        destination.unlink()
                except FileNotFoundError:
                    pass
            raise
    return [destination for _, destination in outputs]
