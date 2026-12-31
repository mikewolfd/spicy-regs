"""Tests for OpenStates CC0-1.0 50-state spicy-regs transform and pipeline."""

from __future__ import annotations

import json
import zipfile
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from tests.private_evidence import assert_private_originals
from spicy_regs.pipelines.openstates_people import build as build_openstates_pipeline
from spicy_regs.transforms.build_openstates_people import (
    ORGS_TABLE,
    PEOPLE_TABLE,
    ROLES_TABLE,
    build_openstates_people,
)

SOURCE_URL = "https://github.com/openstates/people/archive/0123456789abcdef.zip"
OBSERVED_AT = "2026-12-23T12:00:00Z"


def test_openstates_pipeline_builds_three_tables_without_personal_pii(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(tmp_path / "raw"))
    zip_path = tmp_path / "openstates.zip"
    with zipfile.ZipFile(zip_path, "w") as zf:
        zf.writestr(
            "people-main/data/tx/legislature/Maria-Alvarez.yml",
            b"id: ocd-person/00018a08-3a14-4d62-9214-2d845f5080f1\n"
            b"name: Maria Alvarez\n"
            b"birth_date: 1974-08-19\n"
            b"email: private@home.example\n"
            b"contact_details:\n"
            b"  - type: voice\n"
            b"    value: 512-555-0188\n"
            b"image: https://example.org/private-headshot.jpg\n"
            b"offices:\n"
            b"  - classification: capitol\n"
            b"    name: Capitol Office\n"
            b"    address: 1100 Congress Ave, Room E2.100, Austin, TX 78701\n"
            b"    voice: 512-555-0101\n"
            b"    fax: 512-555-0102\n"
            b"  - classification: district\n"
            b"    name: District Office\n"
            b"    address: 200 Main St, Suite 4, San Marcos, TX 78666\n"
            b"    voice: 512-555-0103\n"
            b"  - classification: primary\n"
            b"    name: State House Office\n"
            b"    address: 1100 Congress Ave, Room E2.104, Austin, TX 78701\n"
            b"  - classification: home\n"
            b"    address: 42 Private Ln\n"
            b"    voice: 512-555-0199\n"
            b"  - classification: district\n"
            b"    name: Maria (cell)\n"
            b"    voice: 512-555-0177\n"
            b"  - classification: capitol\n"
            b"    name: Personal (home) line\n"
            b"    voice: 512-555-0166\n"
            b"  - classification: campaign\n"
            b"    address: 99 Campaign Way\n"
            b"    voice: 512-555-0155\n"
            b"  - classification: residential\n"
            b"    address: 77 Residence Rd\n"
            b"  - classification: district\n"
            b"    address: 300 Civic Blvd, Room 12\n"
            b"    voice: leak@office.example\n"
            b"links:\n"
            b"  - url: https://house.texas.gov/members/member-page/?district=45\n"
            b"    note: Official profile\n"
            b"  - url: https://user:secret@house.texas.gov/private\n"
            b"    note: Credentialed\n"
            b"  - url: mailto:maria@example.org\n"
            b"    note: Email link\n"
            b"  - url: ftp://house.texas.gov/files\n"
            b"    note: Non-HTTP\n"
            b"sources:\n"
            b"  - url: http://capitol.texas.gov/Members/MemberInfo.aspx?Leg=89\n"
            b"    note: Legislature roster\n"
            b"  - url: https://capitol.texas.gov/leak\n"
            b"    note: Contact maria@example.org\n"
            b"  - url: javascript:alert(1)\n"
            b"    note: Script URL\n"
            b"party:\n"
            b"  - name: Democratic\n"
            b"roles:\n"
            b"  - type: lower\n"
            b"    jurisdiction: ocd-jurisdiction/country:us/state:tx/government\n"
            b"    district: '45'\n"
            b"    start_date: 2021-01-12\n"
            b"ids:\n"
            b"  bioguide: A000371\n",
        )
        zf.writestr(
            "people-main/data/tx/organizations/house.yml",
            b"id: ocd-organization/11112222-3333-4444-8555-666677778888\n"
            b"name: Texas House of Representatives\n"
            b"classification: lower\n"
            b"jurisdiction: ocd-jurisdiction/country:us/state:tx/government\n",
        )
        zf.writestr(
            "people-main/data/tx/committees/judiciary.yml",
            b"id: ocd-organization/01234567-89ab-4cde-8f01-23456789abcd\n"
            b"name: House Judiciary Committee\n"
            b"classification: committee\n"
            b"jurisdiction: ocd-jurisdiction/country:us/state:tx/government\n"
            b"parent: ocd-organization/11112222-3333-4444-8555-666677778888\n"
            b"members:\n"
            b"  - person_id: ocd-person/00018a08-3a14-4d62-9214-2d845f5080f1\n"
            b"    role: chair\n"
            b"    start_date: 2023-01-10\n",
        )

    out_dir = tmp_path / "out"
    artifact, evidence_dir = build_openstates_pipeline(zip_path, out_dir, source_url=SOURCE_URL, observed_at=OBSERVED_AT)
    assert_private_originals(evidence_dir)
    assert artifact.pin.artifact_digest

    people = pq.read_table(out_dir / "generation" / f"{PEOPLE_TABLE}.parquet").to_pylist()
    orgs = pq.read_table(out_dir / "generation" / f"{ORGS_TABLE}.parquet").to_pylist()
    roles = pq.read_table(out_dir / "generation" / f"{ROLES_TABLE}.parquet").to_pylist()

    assert len(people) == 1
    assert people[0]["birth_year"] is None
    assert json.loads(people[0]["external_ids_json"]) == {"bioguide": ["A000371"]}
    assert json.loads(people[0]["offices_json"]) == [
        {
            "address": "1100 Congress Ave, Room E2.100, Austin, TX 78701",
            "classification": "capitol",
            "fax": "512-555-0102",
            "name": "Capitol Office",
            "voice": "512-555-0101",
        },
        {
            "address": "1100 Congress Ave, Room E2.104, Austin, TX 78701",
            "classification": "primary",
            "fax": None,
            "name": "State House Office",
            "voice": None,
        },
    ]
    assert json.loads(people[0]["links_json"]) == [
        {"note": "Official profile", "url": "https://house.texas.gov/members/member-page/?district=45"}
    ]
    assert json.loads(people[0]["sources_json"]) == [
        {"note": "Legislature roster", "url": "http://capitol.texas.gov/Members/MemberInfo.aspx?Leg=89"}
    ]
    assert len(orgs) == 2
    assert len(roles) == 2
    by_kind = {r["role_kind"]: r for r in roles}
    assert by_kind["legislator_role"]["ocd_person_id"] == people[0]["ocd_person_id"]
    assert by_kind["legislator_role"]["ocd_organization_id"] == "ocd-organization/11112222-3333-4444-8555-666677778888"
    assert by_kind["committee_member"]["ocd_organization_id"] == "ocd-organization/01234567-89ab-4cde-8f01-23456789abcd"

    serialized = json.dumps([people, orgs, roles])
    for pii in (
        "private@home.example",
        "512-555-0188",
        "private-headshot.jpg",
        "42 Private Ln",
        "512-555-0199",
        "512-555-0177",
        "(cell)",
        "512-555-0166",
        "(home)",
        "99 Campaign Way",
        "512-555-0155",
        "77 Residence Rd",
        "leak@office.example",
        "user:secret@",
        "mailto:",
        "ftp://",
        "maria@example.org",
        "javascript:",
        "1974-08-19",
    ):
        assert pii not in serialized


def test_openstates_transform_rejects_non_list_contact_fields(tmp_path: Path) -> None:
    for field in ("offices", "links", "sources"):
        rec = {
            "record_kind": "person",
            "ocd_person_id": "ocd-person/00018a08-3a14-4d62-9214-2d845f5080f1",
            "name": "Maria Alvarez",
            field: {"unexpected": "mapping"},
        }
        with pytest.raises(ValueError, match=f"{field} must be a list or None"):
            build_openstates_people([rec], tmp_path / field)


def test_openstates_transform_screens_direct_caller_records_and_rejects_extra_keys(tmp_path: Path) -> None:
    pid = "ocd-person/00018a08-3a14-4d62-9214-2d845f5080f1"
    unscreened = {
        "record_kind": "person",
        "record_status": "active",
        "ocd_person_id": pid,
        "name": "Maria Alvarez",
        "offices": [
            {
                "classification": "capitol",
                "name": "Capitol Office",
                "address": "1100 Congress Ave",
                "voice": "512-555-0101",
            },
            {
                "classification": "home",
                "address": "42 Private Ln",
                "voice": "512-555-0199",
            },
            {
                "classification": "district",
                "name": "Cell (cell)",
                "voice": "512-555-0177",
            },
            {
                "classification": "district",
                "address": "300 Civic Blvd",
                "voice": "leak@example.org",
            },
        ],
        "links": [
            {"url": "https://house.texas.gov/profile", "note": "Official"},
            {"url": "https://user:secret@house.texas.gov/private", "note": "Creds"},
            {"url": "javascript:alert(1)", "note": "Bad scheme"},
        ],
        "sources": [
            {"url": "http://capitol.texas.gov/roster", "note": "Roster"},
            {"url": "mailto:private@example.org", "note": "Mail"},
        ],
    }
    people_path, _, _ = build_openstates_people([unscreened], tmp_path / "direct")
    rows = pq.read_table(people_path).to_pylist()
    assert json.loads(rows[0]["offices_json"]) == [
        {
            "address": "1100 Congress Ave",
            "classification": "capitol",
            "fax": None,
            "name": "Capitol Office",
            "voice": "512-555-0101",
        },
    ]
    assert json.loads(rows[0]["links_json"]) == [{"note": "Official", "url": "https://house.texas.gov/profile"}]
    assert json.loads(rows[0]["sources_json"]) == [{"note": "Roster", "url": "http://capitol.texas.gov/roster"}]
    serialized = json.dumps(rows)
    for leaked in ("42 Private Ln", "512-555-0199", "512-555-0177", "leak@example.org", "user:secret@", "javascript:", "mailto:"):
        assert leaked not in serialized

    for bad_field, bad_value in (
        ("offices", [{"classification": "capitol", "personal_cell": "512-555-0123"}]),
        ("links", [{"url": "https://house.texas.gov", "email": "leak@example.org"}]),
        ("sources", ["not-a-mapping"]),
    ):
        bad_rec = {"record_kind": "person", "ocd_person_id": pid, "name": "Maria Alvarez", bad_field: bad_value}
        with pytest.raises(ValueError, match="unexpected keys|must be mappings"):
            build_openstates_people([bad_rec], tmp_path / f"bad-{bad_field}")


@pytest.mark.parametrize(("status", "bucket"), [
    (None, "legislature"), ("retired", "retired"), ("former", "legislature"),
    ("active", "retired"), ("active", "executive"),
])
def test_inactive_or_nonlegislative_people_keep_roles_without_contacts(tmp_path, status, bucket):
    rec = {
        "record_kind": "person", "record_status": status, "role_bucket": bucket,
        "ocd_person_id": "ocd-person/00000000-0000-4000-8000-000000000001",
        "name": "Fixture", "birth_year": 1900, "primary_party": "Test",
        "roles": [{"type": "lower", "district": "D1"}],
        "offices": [
            {"classification": "capitol", "address": "CAPITOL_FIXTURE"},
            {"classification": "district", "address": "DISTRICT_FIXTURE"},
        ],
    }
    people, _, roles = build_openstates_people([rec], tmp_path)
    [person] = pq.read_table(people).to_pylist()
    assert person["birth_year"] is None and json.loads(person["offices_json"]) == []
    [role] = pq.read_table(roles).to_pylist()
    assert (role["ocd_person_id"], role["party"], role["role_type"], role["district"]) == (
        person["ocd_person_id"], "Test", "lower", "D1",
    )


def test_committee_can_precede_people_but_cannot_publish_an_orphan(tmp_path):
    person = "ocd-person/00000000-0000-4000-8000-000000000001"
    committee = {
        "record_kind": "organization", "name": "Fixture",
        "ocd_organization_id": "ocd-organization/00000000-0000-4000-8000-000000000003",
        "memberships": [{"ocd_person_id": person}, {"ocd_person_id": person[:-1] + "2"}],
    }
    _, _, roles = build_openstates_people(
        [committee, {"record_kind": "person", "name": "Fixture", "ocd_person_id": person}], tmp_path,
    )
    assert pq.read_table(roles)["ocd_person_id"].to_pylist() == [person]
