"""Transform pinned CMS PECOS ownership, enrollments, CHOW, and MA plan rows into Parquet tables.

Validate and pad PAC IDs to ten digits and preserve leading zeros on CCN, NPI and ZIP5.
Publish owner identifiers and locations only for named organizations. Keep blank
ownership flags and percentages null, with reported percentages stored as Decimal(6, 2).
"""

from __future__ import annotations

import hashlib
import json
from collections import Counter
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

import pyarrow as pa

from spicy_docs.sources.cms_ownership import (
    MA_CONTRACT_ID_COLUMNS,
    normalize_ccn,
    normalize_contract_id,
    normalize_npi,
    normalize_pac_id,
    normalize_zip5,
    parse_cms_bool,
    parse_cms_date,
    parse_ownership_percentage,
)
from spicy_regs.parquet_rows import write_rows

FAMILY = "cms-ownership"

TABLE_ENROLLMENTS = "cms_provider_enrollments"
TABLE_OWNERS = "cms_provider_owners"
TABLE_CHOWS = "cms_provider_chows"
TABLE_MA_PARENTS = "cms_ma_plan_parents"

OUTPUT_ENROLLMENTS = TABLE_ENROLLMENTS + ".parquet"
OUTPUT_OWNERS = TABLE_OWNERS + ".parquet"
OUTPUT_CHOWS = TABLE_CHOWS + ".parquet"
OUTPUT_MA_PARENTS = TABLE_MA_PARENTS + ".parquet"

ALL_TABLES: tuple[str, ...] = (
    TABLE_ENROLLMENTS,
    TABLE_OWNERS,
    TABLE_CHOWS,
    TABLE_MA_PARENTS,
)

ENROLLMENTS_SCHEMA = pa.schema(
    [
        ("enrollment_id", pa.string()),
        ("pac_id", pa.string()),
        ("ccn", pa.string()),
        ("npi", pa.string()),
        ("provider_type", pa.string()),
        ("legal_name", pa.string()),
        ("dba_name", pa.string()),
        ("city", pa.string()),
        ("state", pa.string()),
        ("zip5", pa.string()),
        ("incorporation_state", pa.string()),
        ("incorporation_date", pa.date32()),
        ("proprietary_nonprofit", pa.string()),
        ("release_date", pa.date32()),
        ("source_locator_json", pa.string()),
    ]
)

OWNERS_SCHEMA = pa.schema(
    [
        ("ownership_record_id", pa.string()),
        ("enrollment_id", pa.string()),
        ("provider_type", pa.string()),
        ("enrollee_pac_id", pa.string()),
        ("enrollee_org_name", pa.string()),
        ("enrollee_ccn", pa.string()),
        ("enrollee_npi", pa.string()),
        ("owner_pac_id", pa.string()),
        ("type_owner", pa.string()),
        ("owner_org_name", pa.string()),
        ("owner_role_code", pa.string()),
        ("owner_role_text", pa.string()),
        ("association_date", pa.date32()),
        ("percentage_ownership", pa.decimal128(6, 2)),
        ("is_private_equity", pa.bool_()),
        ("is_reit", pa.bool_()),
        ("is_holding_company", pa.bool_()),
        ("is_investment_firm", pa.bool_()),
        ("is_management_services_co", pa.bool_()),
        ("is_for_profit", pa.bool_()),
        ("is_nonprofit", pa.bool_()),
        ("is_chain_home_office", pa.bool_()),
        ("owner_city", pa.string()),
        ("owner_state", pa.string()),
        ("owner_zip5", pa.string()),
        ("privacy_segregation", pa.string()),
        ("release_date", pa.date32()),
        ("dataset_kind", pa.string()),
        ("source_locator_json", pa.string()),
    ]
)

CHOWS_SCHEMA = pa.schema(
    [
        ("chow_id", pa.string()),
        ("provider_type", pa.string()),
        ("ccn", pa.string()),
        ("seller_ccn", pa.string()),
        ("buyer_ccn", pa.string()),
        ("seller_pac_id", pa.string()),
        ("seller_npi", pa.string()),
        ("seller_name", pa.string()),
        ("buyer_pac_id", pa.string()),
        ("buyer_npi", pa.string()),
        ("buyer_name", pa.string()),
        ("effective_date", pa.date32()),
        ("chow_type", pa.string()),
        ("chow_type_text", pa.string()),
        ("release_date", pa.date32()),
        ("source_locator_json", pa.string()),
    ]
)

MA_PARENTS_SCHEMA = pa.schema(
    [
        ("contract_id", pa.string()),
        ("plan_year", pa.int32()),
        ("legal_entity_name", pa.string()),
        ("parent_organization_name", pa.string()),
        ("organization_type", pa.string()),
        ("plan_type", pa.string()),
        ("release_date", pa.date32()),
        ("source_locator_json", pa.string()),
    ]
)

SCHEMAS_BY_TABLE: dict[str, pa.Schema] = {
    TABLE_ENROLLMENTS: ENROLLMENTS_SCHEMA,
    TABLE_OWNERS: OWNERS_SCHEMA,
    TABLE_CHOWS: CHOWS_SCHEMA,
    TABLE_MA_PARENTS: MA_PARENTS_SCHEMA,
}

_OWNER_FLAG_COLUMNS: dict[str, str] = {
    "is_private_equity": "PRIVATE EQUITY COMPANY - OWNER",
    "is_reit": "REIT - OWNER",
    "is_holding_company": "HOLDING COMPANY - OWNER",
    "is_investment_firm": "INVESTMENT FIRM - OWNER",
    "is_management_services_co": "MANAGEMENT SERVICES COMPANY - OWNER",
    "is_for_profit": "FOR PROFIT - OWNER",
    "is_nonprofit": "NON PROFIT - OWNER",
    "is_chain_home_office": "CHAIN HOME OFFICE - OWNER",
}


@dataclass
class QuarantineStats:
    """Counts of flagged rows, omitted duplicates and inconsistent direct ownership groups."""

    counts: Counter[str] = field(default_factory=Counter)

    def record(self, reason: str) -> None:
        self.counts[reason] += 1

    def as_dict(self) -> dict[str, int]:
        return dict(sorted(self.counts.items()))


def _json_value(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)


def _clean_opt(raw: object) -> str | None:
    if raw is None:
        return None
    text = str(raw).strip()
    return text if text else None


def _clean_state(raw: object) -> str | None:
    val = _clean_opt(raw)
    return val.upper() if val is not None else None


def _digest_id(parts: list[Any]) -> str:
    return "sha256:" + hashlib.sha256(_json_value(parts).encode("utf-8")).hexdigest()


def normalize_enrollment_record(
    record: Mapping[str, Any],
    *,
    quarantine: QuarantineStats | None = None,
) -> dict[str, Any] | None:
    """Normalize one literal CMS PECOS enrollment row, quarantining malformed PAC IDs."""
    raw = record["raw"]
    selection = record["selection"]
    provider_type = record["provider_type"]
    raw_pac = raw.get("ASSOCIATE ID", "")
    try:
        pac_id = normalize_pac_id(raw_pac)
    except (ValueError, TypeError):
        if quarantine is not None:
            quarantine.record("enrollment_invalid_pac_id")
        return None

    enrollment_id = _clean_opt(raw.get("ENROLLMENT ID"))
    legal_name = _clean_opt(raw.get("ORGANIZATION NAME"))
    if enrollment_id is None or legal_name is None:
        if quarantine is not None:
            quarantine.record("enrollment_missing_identity")
        return None

    raw_ccn = raw.get("CCN", "")
    raw_npi = raw.get("NPI", "")
    try:
        ccn = normalize_ccn(raw_ccn)
    except ValueError:
        if quarantine is not None:
            quarantine.record("enrollment_invalid_ccn")
        ccn = None
    try:
        npi = normalize_npi(raw_npi)
    except ValueError:
        if quarantine is not None:
            quarantine.record("enrollment_invalid_npi")
        npi = None

    inc_date_raw = raw.get("INCORPORATION DATE", "")
    try:
        inc_date = parse_cms_date(inc_date_raw)
    except ValueError:
        if quarantine is not None:
            quarantine.record("enrollment_invalid_incorporation_date")
        inc_date = None

    prop_nonprofit = _clean_opt(raw.get("PROPRIETARY NONPROFIT")) or _clean_opt(raw.get("PROPRIETARY_NONPROFIT"))
    locator = {
        **record["source_locator"],
        "raw_pac_id": raw_pac,
        "raw_ccn": raw_ccn,
        "raw_npi": raw_npi,
        "multiple_npi_flag": _clean_opt(raw.get("MULTIPLE NPI FLAG")),
    }
    # The cutoff includes 1800-01-01 and other dates that may be genuine.
    if inc_date is not None and inc_date.year < 1900:
        locator["raw_incorporation_date"] = inc_date_raw
        inc_date = None
    return {
        "enrollment_id": enrollment_id,
        "pac_id": pac_id,
        "ccn": ccn,
        "npi": npi,
        "provider_type": provider_type,
        "legal_name": legal_name,
        "dba_name": _clean_opt(raw.get("DOING BUSINESS AS NAME")),
        "city": _clean_opt(raw.get("CITY")),
        "state": _clean_state(raw.get("STATE")),
        "zip5": normalize_zip5(raw.get("ZIP CODE")),
        "incorporation_state": _clean_state(raw.get("INCORPORATION STATE")),
        "incorporation_date": inc_date,
        "proprietary_nonprofit": prop_nonprofit.upper() if prop_nonprofit else None,
        "release_date": date.fromisoformat(selection["release_date"]),
        "source_locator_json": _json_value(locator),
    }


def normalize_owner_record(
    record: Mapping[str, Any],
    *,
    enrollment_lookup: Mapping[tuple[str, str], tuple[str | None, str | None]] | None = None,
    quarantine: QuarantineStats | None = None,
) -> dict[str, Any] | None:
    """Normalize one literal CMS PECOS All-Owners / CHOW-Owners row with strict individual PII withholding."""
    raw = record["raw"]
    selection = record["selection"]
    provider_type = record["provider_type"]

    record_kind = _clean_opt(record.get("dataset_kind"))
    selection_kind = _clean_opt(selection.get("dataset_kind"))
    if record_kind is not None and selection_kind is not None and record_kind != selection_kind:
        raise ValueError(
            f"Conflicting CMS ownership dataset_kind: record={record_kind!r}, selection={selection_kind!r}"
        )
    dataset_kind = record_kind or selection_kind
    if dataset_kind not in {"owner", "chow_owner"}:
        raise ValueError(f"Unknown CMS ownership dataset_kind: {dataset_kind!r}")

    type_owner_raw = _clean_opt(raw.get("TYPE - OWNER"))
    type_owner = type_owner_raw.upper() if type_owner_raw is not None else ""
    if type_owner not in {"O", "I"}:
        raise ValueError(f"Unknown CMS TYPE - OWNER value: {raw.get('TYPE - OWNER')!r}")

    raw_enrollee_pac = raw.get("ASSOCIATE ID", "")
    raw_owner_pac = raw.get("ASSOCIATE ID - OWNER", "")
    try:
        enrollee_pac_id = normalize_pac_id(raw_enrollee_pac)
    except (ValueError, TypeError):
        if quarantine is not None:
            quarantine.record("owner_invalid_enrollee_pac_id")
        return None
    try:
        owner_pac_id = normalize_pac_id(raw_owner_pac)
    except (ValueError, TypeError):
        if quarantine is not None:
            quarantine.record("owner_invalid_owner_pac_id")
        return None

    enrollment_id = _clean_opt(raw.get("ENROLLMENT ID"))
    if enrollment_id is None:
        if quarantine is not None:
            quarantine.record("owner_missing_enrollment_id")
        return None

    if enrollment_lookup is not None and (provider_type, enrollment_id) not in enrollment_lookup:
        if quarantine is not None:
            quarantine.record("owner_missing_enrollment")
        return None

    assoc_raw = raw.get("ASSOCIATION DATE - OWNER", "")
    try:
        association_date = parse_cms_date(assoc_raw)
        if association_date is not None and association_date > date.today():
            if quarantine is not None:
                quarantine.record("owner_future_association_date")
            association_date = None
    except ValueError:
        if quarantine is not None:
            quarantine.record("owner_invalid_association_date")
        association_date = None

    pct_raw = raw.get("PERCENTAGE OWNERSHIP", "")
    try:
        percentage_ownership = parse_ownership_percentage(pct_raw)
    except ValueError:
        if quarantine is not None:
            quarantine.record("owner_invalid_percentage")
        percentage_ownership = None

    flags: dict[str, bool | None] = {}
    raw_flags: dict[str, str | None] = {}
    for target_col, source_col in _OWNER_FLAG_COLUMNS.items():
        if source_col in raw:
            cell = raw[source_col]
            raw_flags[source_col] = cell
            flags[target_col] = parse_cms_bool(cell)
        else:
            flags[target_col] = None

    enrollee_ccn, enrollee_npi = (enrollment_lookup or {}).get((provider_type, enrollment_id), (None, None))
    enrollee_org_name = _clean_opt(raw.get("ORGANIZATION NAME"))
    role_code = _clean_opt(raw.get("ROLE CODE - OWNER"))
    role_text = _clean_opt(raw.get("ROLE TEXT - OWNER"))

    # Some SNF parties (including ADPs) are coded O without a named organization.
    # The role alone cannot establish that the owner is an organization.
    owner_org_name = _clean_opt(raw.get("ORGANIZATION NAME - OWNER")) if type_owner == "O" else None
    public_org = owner_org_name is not None
    locator = {
        **record["source_locator"],
        "dataset_kind": dataset_kind,
        "raw_enrollee_pac_id": raw_enrollee_pac,
        "raw_owner_pac_id": raw_owner_pac if public_org else None,
        "raw_percentage_ownership": pct_raw,
        **({"raw_association_date": assoc_raw} if assoc_raw and association_date is None else {}),
        "raw_flags": raw_flags,
    }
    # Keep the validated ID in the digest input so withholding does not rekey existing rows.
    rec_id = _digest_id(
        [
            selection["dataset_id"],
            record["source_locator"]["ordinal"],
            enrollment_id,
            enrollee_pac_id,
            owner_pac_id,
            type_owner,
            role_code,
        ]
    )
    return {
        "ownership_record_id": rec_id,
        "enrollment_id": enrollment_id,
        "provider_type": provider_type,
        "enrollee_pac_id": enrollee_pac_id,
        "enrollee_org_name": enrollee_org_name,
        "enrollee_ccn": enrollee_ccn,
        "enrollee_npi": enrollee_npi,
        "owner_pac_id": owner_pac_id if public_org else None,
        "type_owner": type_owner,
        "owner_org_name": owner_org_name,
        "owner_role_code": role_code,
        "owner_role_text": role_text,
        "association_date": association_date,
        "percentage_ownership": percentage_ownership,
        **flags,
        "owner_city": _clean_opt(raw.get("CITY - OWNER")) if public_org else None,
        "owner_state": _clean_state(raw.get("STATE - OWNER")) if public_org else None,
        "owner_zip5": normalize_zip5(raw.get("ZIP CODE - OWNER")) if public_org else None,
        "privacy_segregation": "public_org" if public_org else "individual_owner_withheld",
        "release_date": date.fromisoformat(selection["release_date"]),
        "dataset_kind": dataset_kind,
        "source_locator_json": _json_value(locator),
    }


def normalize_chow_record(
    record: Mapping[str, Any],
    *,
    quarantine: QuarantineStats | None = None,
) -> dict[str, Any] | None:
    """Normalize one literal CMS Change of Ownership (CHOW) buyer/seller transition row."""
    raw = record["raw"]
    selection = record["selection"]
    provider_type = record["provider_type"]

    # CMS files include transitions with identical buyer and seller PAC IDs, sometimes
    # with different NPIs. Preserve both source fields and the event's own ordinal.
    raw_seller_pac = raw.get("ASSOCIATE ID - SELLER", "")
    raw_buyer_pac = raw.get("ASSOCIATE ID - BUYER", "")
    try:
        seller_pac_id = normalize_pac_id(raw_seller_pac)
    except (ValueError, TypeError):
        if quarantine is not None:
            quarantine.record("chow_invalid_seller_pac_id")
        return None
    try:
        buyer_pac_id = normalize_pac_id(raw_buyer_pac)
    except (ValueError, TypeError):
        if quarantine is not None:
            quarantine.record("chow_invalid_buyer_pac_id")
        return None

    try:
        effective_date = parse_cms_date(raw.get("EFFECTIVE DATE", ""))
    except ValueError:
        if quarantine is not None:
            quarantine.record("chow_invalid_effective_date")
        return None
    if effective_date is None:
        if quarantine is not None:
            quarantine.record("chow_missing_effective_date")
        return None

    seller_name = _clean_opt(raw.get("ORGANIZATION NAME - SELLER"))
    buyer_name = _clean_opt(raw.get("ORGANIZATION NAME - BUYER"))
    if seller_name is None or buyer_name is None:
        if quarantine is not None:
            quarantine.record("chow_missing_party_name")
        return None

    raw_seller_ccn = raw.get("CCN - SELLER", "")
    raw_buyer_ccn = raw.get("CCN - BUYER", "")
    try:
        seller_ccn = normalize_ccn(raw_seller_ccn)
    except ValueError:
        if quarantine is not None:
            quarantine.record("chow_invalid_seller_ccn")
        seller_ccn = None
    try:
        buyer_ccn = normalize_ccn(raw_buyer_ccn)
    except ValueError:
        if quarantine is not None:
            quarantine.record("chow_invalid_buyer_ccn")
        buyer_ccn = None

    try:
        seller_npi = normalize_npi(raw.get("NPI - SELLER", ""))
    except ValueError:
        if quarantine is not None:
            quarantine.record("chow_invalid_seller_npi")
        seller_npi = None
    try:
        buyer_npi = normalize_npi(raw.get("NPI - BUYER", ""))
    except ValueError:
        if quarantine is not None:
            quarantine.record("chow_invalid_buyer_npi")
        buyer_npi = None

    ccn = buyer_ccn or seller_ccn
    chow_type = _clean_opt(raw.get("CHOW TYPE CODE")) or _clean_opt(raw.get("CHOW TYPE TEXT")) or "UNKNOWN"
    chow_type_text = _clean_opt(raw.get("CHOW TYPE TEXT"))
    locator = {
        **record["source_locator"],
        "raw_seller_pac_id": raw_seller_pac,
        "raw_buyer_pac_id": raw_buyer_pac,
        "raw_seller_ccn": raw_seller_ccn,
        "raw_buyer_ccn": raw_buyer_ccn,
        "seller_enrollment_id": _clean_opt(raw.get("ENROLLMENT ID - SELLER")),
        "buyer_enrollment_id": _clean_opt(raw.get("ENROLLMENT ID - BUYER")),
    }
    if seller_pac_id and seller_pac_id == buyer_pac_id:
        locator["same_party_pac_id"] = True
        if quarantine is not None:
            quarantine.record("chow_same_party_pac_id")
    chow_id = _digest_id(
        [
            selection["dataset_id"],
            record["source_locator"]["ordinal"],
            provider_type,
            ccn,
            seller_pac_id,
            buyer_pac_id,
            effective_date.isoformat(),
        ]
    )
    return {
        "chow_id": chow_id,
        "provider_type": provider_type,
        "ccn": ccn,
        "seller_ccn": seller_ccn,
        "buyer_ccn": buyer_ccn,
        "seller_pac_id": seller_pac_id,
        "seller_npi": seller_npi,
        "seller_name": seller_name,
        "buyer_pac_id": buyer_pac_id,
        "buyer_npi": buyer_npi,
        "buyer_name": buyer_name,
        "effective_date": effective_date,
        "chow_type": chow_type,
        "chow_type_text": chow_type_text,
        "release_date": date.fromisoformat(selection["release_date"]),
        "source_locator_json": _json_value(locator),
    }


def normalize_ma_plan_record(
    record: Mapping[str, Any],
    *,
    quarantine: QuarantineStats | None = None,
) -> dict[str, Any] | None:
    """Normalize one literal CMS Medicare Advantage / Part D Contract Parent Organization row."""
    raw = record["raw"]
    selection = record["selection"]

    raw_contract = ""
    for col in MA_CONTRACT_ID_COLUMNS:
        if col in raw:
            raw_contract = raw[col]
            break
    try:
        contract_id = normalize_contract_id(raw_contract)
    except (ValueError, TypeError):
        if quarantine is not None:
            quarantine.record("ma_invalid_contract_id")
        return None

    legal_entity_name = _clean_opt(raw.get("Organization Name"))
    parent_org_name = _clean_opt(raw.get("Parent Organization"))
    if legal_entity_name is None or parent_org_name is None:
        if quarantine is not None:
            quarantine.record("ma_missing_entity_or_parent")
        return None

    locator = {
        **record["source_locator"],
        "raw_contract_id": raw_contract,
    }
    return {
        "contract_id": contract_id,
        "plan_year": int(selection["plan_year"]),
        "legal_entity_name": legal_entity_name,
        "parent_organization_name": parent_org_name,
        "organization_type": _clean_opt(raw.get("Organization Type")),
        "plan_type": _clean_opt(raw.get("Plan Type")),
        "release_date": date.fromisoformat(selection["release_date"]),
        "source_locator_json": _json_value(locator),
    }


def build_cms_enrollments(
    records: Iterable[Mapping[str, Any]],
    output_dir: Path,
    *,
    quarantine: QuarantineStats | None = None,
) -> tuple[Path, dict[tuple[str, str], tuple[str | None, str | None]]]:
    """Write ``cms_provider_enrollments.parquet`` atomically and return (provider_type, enrollment_id) -> (ccn, npi)."""
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    enrollment_lookup: dict[tuple[str, str], tuple[str | None, str | None]] = {}

    def _rows() -> Iterable[dict[str, Any]]:
        for record in records:
            row = normalize_enrollment_record(record, quarantine=quarantine)
            if row is None:
                continue
            key = (row["provider_type"], row["enrollment_id"])
            if key in enrollment_lookup:
                if quarantine is not None:
                    quarantine.record("enrollment_duplicate_id")
                continue
            enrollment_lookup[key] = (row["ccn"], row["npi"])
            yield row

    path = write_rows(_rows(), output_dir / OUTPUT_ENROLLMENTS, ENROLLMENTS_SCHEMA)
    return path, enrollment_lookup


def build_cms_owners(
    records: Iterable[Mapping[str, Any]],
    output_dir: Path,
    *,
    enrollment_lookup: Mapping[tuple[str, str], tuple[str | None, str | None]] | None = None,
    quarantine: QuarantineStats | None = None,
) -> Path:
    """Write ``cms_provider_owners.parquet`` atomically with individual PII withheld."""
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    # Keep source rows and raw percentages intact. Withhold a whole inconsistent
    # direct group rather than choosing a winner or prorating the reported shares.
    import duckdb

    from spicy_regs.transforms.government_source_shapes import write_duckdb_native

    def _rows() -> Iterable[dict[str, Any]]:
        for record in records:
            row = normalize_owner_record(record, enrollment_lookup=enrollment_lookup, quarantine=quarantine)
            if row is not None:
                yield row

    destination = output_dir / OUTPUT_OWNERS
    with TemporaryDirectory(dir=output_dir) as scratch, duckdb.connect() as con:
        source = write_rows(_rows(), Path(scratch) / "owners.parquet", OWNERS_SCHEMA)
        con.read_parquet(str(source)).create_view("owners")
        con.execute("""
            CREATE TEMP TABLE inconsistent AS
            SELECT provider_type, enrollment_id, release_date, dataset_kind, owner_role_code
            FROM owners WHERE owner_role_code = '34'
            GROUP BY ALL HAVING sum(percentage_ownership) > 100.50
        """)
        [(count,)] = con.execute("SELECT count(*) FROM inconsistent").fetchall()
        if not count:
            return source.replace(destination)
        if quarantine is not None:
            quarantine.counts["owner_excess_direct_share_groups"] += count
        return write_duckdb_native(con, """
            SELECT * REPLACE (
                CASE WHEN EXISTS (
                    SELECT 1 FROM inconsistent i WHERE i.provider_type = o.provider_type
                        AND i.enrollment_id = o.enrollment_id AND i.release_date = o.release_date
                        AND i.dataset_kind = o.dataset_kind AND i.owner_role_code = o.owner_role_code
                ) THEN NULL ELSE percentage_ownership END AS percentage_ownership
            ) FROM owners o
        """, destination, OWNERS_SCHEMA)


def build_cms_chows(
    records: Iterable[Mapping[str, Any]],
    output_dir: Path,
    *,
    quarantine: QuarantineStats | None = None,
) -> Path:
    """Write ``cms_provider_chows.parquet`` atomically preserving seller/buyer CCNs and PAC IDs."""
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    def _rows() -> Iterable[dict[str, Any]]:
        seen_self: set[str] = set()
        for record in records:
            row = normalize_chow_record(record, quarantine=quarantine)
            if row is None:
                continue
            if row["seller_pac_id"] and row["seller_pac_id"] == row["buyer_pac_id"]:
                key = _digest_id([row["provider_type"], record["selection"]["dataset_id"], record["raw"]])
                if key in seen_self:
                    if quarantine is not None:
                        quarantine.record("chow_duplicate_same_party")
                    continue
                seen_self.add(key)
            yield row

    return write_rows(_rows(), output_dir / OUTPUT_CHOWS, CHOWS_SCHEMA)


def build_cms_ma_plan_parents(
    records: Iterable[Mapping[str, Any]],
    output_dir: Path,
    *,
    quarantine: QuarantineStats | None = None,
) -> Path:
    """Write ``cms_ma_plan_parents.parquet`` atomically, deduplicated by ``(contract_id, plan_year)``."""
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    def _rows() -> Iterable[dict[str, Any]]:
        seen: set[tuple[str, int]] = set()
        for record in records:
            row = normalize_ma_plan_record(record, quarantine=quarantine)
            if row is None:
                continue
            key = (row["contract_id"], row["plan_year"])
            if key in seen:
                continue
            seen.add(key)
            yield row

    return write_rows(_rows(), output_dir / OUTPUT_MA_PARENTS, MA_PARENTS_SCHEMA)
