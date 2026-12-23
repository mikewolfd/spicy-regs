"""Tests for OpenStates CC0-1.0 50-state spicy-regs transform and pipeline."""

from __future__ import annotations

import json
import zipfile
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from spicy_regs.pipelines.openstates_people import build as build_openstates_pipeline
from spicy_regs.transforms.build_openstates_people import ORGS_TABLE, PEOPLE_TABLE, ROLES_TABLE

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
            b"offices:\n"
            b"  - classification: home\n"
            b"    address: 42 Private Ln\n"
            b"    voice: 512-555-0199\n"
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
    artifact, _ = build_openstates_pipeline(
        zip_path, out_dir, source_url=SOURCE_URL, observed_at=OBSERVED_AT
    )
    assert artifact.pin.artifact_digest

    people = pq.read_table(out_dir / "generation" / f"{PEOPLE_TABLE}.parquet").to_pylist()
    orgs = pq.read_table(out_dir / "generation" / f"{ORGS_TABLE}.parquet").to_pylist()
    roles = pq.read_table(out_dir / "generation" / f"{ROLES_TABLE}.parquet").to_pylist()

    assert len(people) == 1
    assert people[0]["birth_year"] == 1974
    assert json.loads(people[0]["external_ids_json"]) == {"bioguide": ["A000371"]}
    assert len(orgs) == 2
    assert len(roles) == 2
    by_kind = {r["role_kind"]: r for r in roles}
    assert by_kind["legislator_role"]["ocd_organization_id"] == "ocd-organization/11112222-3333-4444-8555-666677778888"
    assert by_kind["committee_member"]["ocd_organization_id"] == "ocd-organization/01234567-89ab-4cde-8f01-23456789abcd"

    serialized = json.dumps([people, orgs, roles])
    for pii in ("private@home.example", "42 Private Ln", "512-555-0199", "1974-08-19"):
        assert pii not in serialized
