"""Build deterministic Parquet tables for OpenStates CC0-1.0 50-state people, orgs, and roles."""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

import pyarrow as pa

from spicy_regs.parquet_rows import write_rows

PEOPLE_TABLE = "openstates_people"
ORGS_TABLE = "openstates_organizations"
ROLES_TABLE = "openstates_roles"

PEOPLE_SCHEMA = pa.schema(
    [
        ("ocd_person_id", pa.string()),
        ("name", pa.string()),
        ("given_name", pa.string()),
        ("family_name", pa.string()),
        ("birth_year", pa.int32()),
        ("primary_party", pa.string()),
        ("other_names_json", pa.string()),
        ("external_ids_json", pa.string()),
        ("offices_json", pa.string()),
        ("links_json", pa.string()),
        ("sources_json", pa.string()),
        ("state_code", pa.string()),
        ("record_status", pa.string()),
        ("role_bucket", pa.string()),
        ("source_locator_json", pa.string()),
    ]
)

ORGS_SCHEMA = pa.schema(
    [
        ("ocd_organization_id", pa.string()),
        ("name", pa.string()),
        ("classification", pa.string()),
        ("chamber", pa.string()),
        ("jurisdiction", pa.string()),
        ("state_code", pa.string()),
        ("parent_organization_id", pa.string()),
        ("source_locator_json", pa.string()),
    ]
)

ROLES_SCHEMA = pa.schema(
    [
        ("role_record_id", pa.string()),
        ("ocd_person_id", pa.string()),
        ("role_kind", pa.string()),
        ("role_type", pa.string()),
        ("ocd_organization_id", pa.string()),
        ("jurisdiction", pa.string()),
        ("state_code", pa.string()),
        ("district", pa.string()),
        ("party", pa.string()),
        ("role_title", pa.string()),
        ("start_date", pa.string()),
        ("end_date", pa.string()),
        ("source_locator_json", pa.string()),
    ]
)

SCHEMAS = {
    PEOPLE_TABLE: PEOPLE_SCHEMA,
    ORGS_TABLE: ORGS_SCHEMA,
    ROLES_TABLE: ROLES_SCHEMA,
}


_OFFICE_KEYS = frozenset({"classification", "name", "address", "voice", "fax"})
_LEGISLATIVE_OFFICE = re.compile(r"\b(?:capitol|senate|house|assembly|legislature|legislative)\b", re.I)
_LINK_KEYS = frozenset({"url", "note"})


def _json_str(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _validated_contact_list(
    value: Any, *, field_name: str, allowed_keys: frozenset[str]
) -> list[Mapping[str, Any]]:
    if value is None:
        return []
    if not isinstance(value, (list, tuple)):
        raise ValueError(f"{field_name} must be a list or None, got {type(value).__name__}")
    validated: list[Mapping[str, Any]] = []
    for item in value:
        if not isinstance(item, Mapping):
            raise ValueError(f"{field_name} entries must be mappings")
        extra = set(item.keys()) - allowed_keys
        if extra:
            raise ValueError(f"{field_name} contains unexpected keys: {sorted(extra)}")
        validated.append(item)
    return validated


def _role_id(*parts: object) -> str:
    return "osr-" + hashlib.sha256(_json_str(list(parts)).encode("utf-8")).hexdigest()[:16]


def build_openstates_people(records: Iterable[Mapping[str, Any]], output_dir: Path) -> tuple[Path, Path, Path]:
    """Write PII-stripped OpenStates people, organizations, and legislative/committee role tables."""
    from spicy_docs.sources.openstates_people import (
        OCD_ORG_RE,
        OCD_PERSON_RE,
        _extract_official_offices,
        _extract_safe_links,
    )

    people_rows: list[dict[str, Any]] = []
    org_rows: list[dict[str, Any]] = []
    role_rows: list[dict[str, Any]] = []
    seen_people: set[str] = set()
    seen_orgs: set[str] = set()
    seen_roles: set[str] = set()

    # Keep chambers keyed by (state_code, classification) to link person roles lacking explicit organization_id.
    chamber_lookup: dict[tuple[str, str], str] = {}
    buffered_person_roles: list[dict[str, Any]] = []

    for rec in records:
        kind = rec.get("record_kind")
        locator_json = _json_str(rec.get("source_locator") or {})
        if kind == "person":
            pid = rec.get("ocd_person_id")
            if not isinstance(pid, str) or OCD_PERSON_RE.fullmatch(pid) is None:
                raise ValueError(f"Invalid ocd_person_id in transform input: {pid!r}")
            if pid in seen_people:
                raise ValueError(f"Duplicate ocd_person_id in transform input: {pid!r}")
            seen_people.add(pid)
            birth_year = rec.get("birth_year")
            if birth_year is not None and (not isinstance(birth_year, int) or isinstance(birth_year, bool)):
                raise ValueError("birth_year must be an integer or None")
            status = str(rec.get("record_status") or "unknown")
            bucket = str(rec.get("role_bucket") or "legislature")
            contacts = _validated_contact_list(rec.get("offices"), field_name="offices", allowed_keys=_OFFICE_KEYS)
            offices = []
            if status == "active" and bucket == "legislature":
                for office in _extract_official_offices({"offices": contacts}):
                    label = office["name"] or ""
                    if "district" in label.lower() or "district" in (office["classification"] or ""):
                        continue
                    if office["classification"] == "capitol" or _LEGISLATIVE_OFFICE.search(label):
                        offices.append(office)
            people_rows.append(
                {
                    "ocd_person_id": pid,
                    "name": str(rec["name"]),
                    "given_name": rec.get("given_name"),
                    "family_name": rec.get("family_name"),
                    "birth_year": None,
                    "primary_party": rec.get("primary_party"),
                    "other_names_json": _json_str(rec.get("other_names") or []),
                    "external_ids_json": _json_str(rec.get("external_ids") or {}),
                    "offices_json": _json_str(offices),
                    "links_json": _json_str(
                        _extract_safe_links(
                            _validated_contact_list(rec.get("links"), field_name="links", allowed_keys=_LINK_KEYS)
                        )
                    ),
                    "sources_json": _json_str(
                        _extract_safe_links(
                            _validated_contact_list(
                                rec.get("sources"), field_name="sources", allowed_keys=_LINK_KEYS
                            )
                        )
                    ),
                    "state_code": rec.get("state_code"),
                    "record_status": status,
                    "role_bucket": bucket,
                    "source_locator_json": locator_json,
                }
            )
            for role in rec.get("roles") or ():
                buffered_person_roles.append(
                    {
                        "ocd_person_id": pid,
                        "party": rec.get("primary_party"),
                        "role": role,
                        "source_locator_json": locator_json,
                    }
                )
        elif kind == "organization":
            oid = rec.get("ocd_organization_id")
            if not isinstance(oid, str) or OCD_ORG_RE.fullmatch(oid) is None:
                raise ValueError(f"Invalid ocd_organization_id in transform input: {oid!r}")
            if oid in seen_orgs:
                raise ValueError(f"Duplicate ocd_organization_id in transform input: {oid!r}")
            seen_orgs.add(oid)
            classification = str(rec.get("classification") or "committee").lower()
            st = rec.get("state_code")
            if st and classification in {"upper", "lower", "legislature"}:
                chamber_lookup[(str(st).upper(), classification)] = oid
            org_rows.append(
                {
                    "ocd_organization_id": oid,
                    "name": str(rec["name"]),
                    "classification": classification,
                    "chamber": rec.get("chamber"),
                    "jurisdiction": rec.get("jurisdiction"),
                    "state_code": st,
                    "parent_organization_id": rec.get("parent_organization_id"),
                    "source_locator_json": locator_json,
                }
            )
            for mem in rec.get("memberships") or ():
                mpid = mem.get("ocd_person_id")
                if not isinstance(mpid, str) or OCD_PERSON_RE.fullmatch(mpid) is None:
                    continue
                rid = _role_id(
                    "committee_member", mpid, oid, mem.get("role"), mem.get("start_date"), mem.get("end_date")
                )
                if rid in seen_roles:
                    continue
                seen_roles.add(rid)
                role_rows.append(
                    {
                        "role_record_id": rid,
                        "ocd_person_id": mpid,
                        "role_kind": "committee_member",
                        "role_type": "committee",
                        "ocd_organization_id": oid,
                        "jurisdiction": rec.get("jurisdiction"),
                        "state_code": st,
                        "district": None,
                        "party": None,
                        "role_title": mem.get("role") or "member",
                        "start_date": mem.get("start_date"),
                        "end_date": mem.get("end_date"),
                        "source_locator_json": locator_json,
                    }
                )
        else:
            raise ValueError(f"Unsupported OpenStates record_kind: {kind!r}")

    # Committee files can precede their members in the archive. Resolve the
    # foreign keys only after reading the full person inventory.
    role_rows = [role for role in role_rows if role["ocd_person_id"] in seen_people]
    for item in buffered_person_roles:
        role = item["role"]
        rtype = (role.get("type") or "").lower() or None
        st = role.get("state_code")
        target_org = role.get("organization_id")
        if not target_org and st and rtype:
            target_org = chamber_lookup.get((str(st).upper(), rtype))
        rid = _role_id(
            "legislator_role",
            item["ocd_person_id"],
            target_org,
            rtype,
            role.get("district"),
            role.get("start_date"),
            role.get("end_date"),
        )
        if rid in seen_roles:
            continue
        seen_roles.add(rid)
        role_rows.append(
            {
                "role_record_id": rid,
                "ocd_person_id": item["ocd_person_id"],
                "role_kind": "legislator_role",
                "role_type": rtype,
                "ocd_organization_id": target_org,
                "jurisdiction": role.get("jurisdiction"),
                "state_code": st,
                "district": role.get("district"),
                "party": item["party"],
                "role_title": rtype,
                "start_date": role.get("start_date"),
                "end_date": role.get("end_date"),
                "source_locator_json": item["source_locator_json"],
            }
        )

    out_dir = Path(output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    p_path = write_rows(
        sorted(people_rows, key=lambda r: r["ocd_person_id"]), out_dir / f"{PEOPLE_TABLE}.parquet", PEOPLE_SCHEMA
    )
    o_path = write_rows(
        sorted(org_rows, key=lambda r: r["ocd_organization_id"]), out_dir / f"{ORGS_TABLE}.parquet", ORGS_SCHEMA
    )
    r_path = write_rows(
        sorted(role_rows, key=lambda r: r["role_record_id"]), out_dir / f"{ROLES_TABLE}.parquet", ROLES_SCHEMA
    )
    return p_path, o_path, r_path
