"""Tests for spicy_regs GLEIF Golden Copy pipeline and transforms."""

from __future__ import annotations

import csv
import hashlib
import io
import json
import zipfile
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from spicy_regs.pipelines.gleif_goldencopy import build, resolve_local_retained_object


def _write_csv_zip(zip_path: Path, member_name: str, headers: list[str], rows: list[list[str]]) -> str:
    buf = io.StringIO()
    writer = csv.writer(buf, lineterminator="\n")
    writer.writerow(headers)
    writer.writerows(rows)
    zip_path.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(zip_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(member_name, buf.getvalue().encode("utf-8"))
    return hashlib.sha256(zip_path.read_bytes()).hexdigest()


def test_gleif_goldencopy_pipeline_builds_all_8_tables_and_enforces_invariants(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw_root = tmp_path / "raw-archive"
    raw_root.mkdir()
    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(raw_root))

    lei2_zip = tmp_path / "inputs" / "lei2.zip"
    lei2_sha = _write_csv_zip(
        lei2_zip,
        "20261204-0800-gleif-goldencopy-lei2-golden-copy.csv",
        [
            "LEI",
            "Entity.LegalName",
            "Entity.LegalJurisdiction",
            "Entity.HeadquartersAddress.Country",
            "Entity.HeadquartersAddress.Region",
            "Entity.EntityCategory",
            "Entity.RegistrationAuthority.RegistrationAuthorityID",
            "Entity.RegistrationAuthority.RegistrationAuthorityEntityID",
            "Entity.EntityStatus",
            "Registration.RegistrationStatus",
            "Registration.LastUpdateDate",
        ],
        [
            [
                "5493001KJTIIGC8Y1R12",
                "First National Test Bank",
                "US",
                "US",
                "US-IL",
                "GENERAL",
                "RA000744",
                "3511",
                "ACTIVE",
                "ISSUED",
                "2026-11-01T00:00:00Z",
            ],
            [
                "7H6GLXDRUGQFU57RNE97",
                "Colorado Holding Co LLC",
                "US-CO",
                "US",
                "US-CO",
                "GENERAL",
                "RA000599",
                "3511",
                "ACTIVE",
                "ISSUED",
                "2026-11-01T00:00:00Z",
            ],
        ],
    )

    rr_zip = tmp_path / "inputs" / "rr.zip"
    rr_sha = _write_csv_zip(
        rr_zip,
        "20261204-0800-gleif-goldencopy-rr-golden-copy.csv",
        [
            "Relationship.StartNode.NodeID",
            "Relationship.StartNode.NodeIDType",
            "Relationship.EndNode.NodeID",
            "Relationship.EndNode.NodeIDType",
            "Relationship.RelationshipType",
            "Relationship.RelationshipStatus",
            "Relationship.Period.1.startDate",
            "Relationship.Period.1.endDate",
            "Relationship.Period.1.periodType",
            "Relationship.Period.2.startDate",
            "Relationship.Period.2.endDate",
            "Relationship.Period.2.periodType",
            "Registration.RegistrationStatus",
            "Registration.ValidationSources",
            "Registration.ValidationDocuments",
            "Registration.ValidationReference",
        ],
        [
            [
                "5493001KJTIIGC8Y1R12",
                "LEI",
                "7H6GLXDRUGQFU57RNE97",
                "LEI",
                "IS_DIRECTLY_CONSOLIDATED_BY",
                "ACTIVE",
                "2021-01-01T00:00:00Z",
                "",
                "RELATIONSHIP_PERIOD",
                "2025-01-01T00:00:00Z",
                "2025-12-31T00:00:00Z",
                "ACCOUNTING_PERIOD",
                "PUBLISHED",
                "FULLY_CORROBORATED",
                "ACCOUNTS_FILING",
                "https://www.sec.gov/Archives/edgar/data/1/10k.htm",
            ]
        ],
    )

    repex_zip = tmp_path / "inputs" / "repex.zip"
    repex_sha = _write_csv_zip(
        repex_zip,
        "20261204-0800-gleif-goldencopy-repex-golden-copy.csv",
        ["LEI", "Exception.Category", "Exception.Reason.1"],
        [["7H6GLXDRUGQFU57RNE97", "ULTIMATE_ACCOUNTING_CONSOLIDATION_PARENT", "NO_KNOWN_PERSON"]],
    )

    cw_dir = tmp_path / "inputs" / "cw"
    cw_dir.mkdir(parents=True)
    bic_csv = cw_dir / "bic.csv"
    bic_csv.write_text("BIC,LEI\nCHASUS33XXX,5493001KJTIIGC8Y1R12\n", encoding="utf-8")
    isin_csv = cw_dir / "isin.csv"
    isin_csv.write_text("ISIN,LEI\nUS46625H1005,5493001KJTIIGC8Y1R12\n", encoding="utf-8")
    mic_csv = cw_dir / "mic.csv"
    mic_csv.write_text("MIC,LEI\nXNYS,5493001KJTIIGC8Y1R12\n", encoding="utf-8")
    oc_csv = cw_dir / "oc.csv"
    oc_csv.write_text("LEI,jurisdiction_code,company_number\n7H6GLXDRUGQFU57RNE97,us_co,3511\n", encoding="utf-8")
    gem_csv = cw_dir / "gem.csv"
    gem_csv.write_text("LEI,GEM_ID\n7H6GLXDRUGQFU57RNE97,E10000001\n", encoding="utf-8")

    out_dir = tmp_path / "out-gleif"
    artifact, evidence_dir = build(
        lei2_path=lei2_zip,
        rr_path=rr_zip,
        repex_path=repex_zip,
        published_at="2026-12-04T08:00:00Z",
        output_dir=out_dir,
        expected_digests={"lei2": lei2_sha, "rr": rr_sha, "repex": repex_sha},
        crosswalk_paths={
            "bic-lei": bic_csv,
            "isin-lei": isin_csv,
            "mic-lei": mic_csv,
            "oc-lei": oc_csv,
            "gem-lei": gem_csv,
        },
        source_urls={
            "lei2": "https://goldencopy.gleif.org/api/v2/golden-copies/publishes/lei2/20261204-0800.zip",
            "rr": "https://goldencopy.gleif.org/api/v2/golden-copies/publishes/rr/20261204-0800.zip",
            "repex": "https://goldencopy.gleif.org/api/v2/golden-copies/publishes/repex/20261204-0800.zip",
        },
    )

    assert evidence_dir.is_dir()
    assert artifact.pin.logical_id

    gen_dir = out_dir / "generation"
    # Verify composite gleif_ra_entity eliminates bare 3511 collision across FDIC vs CO SOS!
    lei_rows = pq.read_table(gen_dir / "gleif_lei_entities.parquet").to_pylist()
    assert {r["gleif_ra_entity"] for r in lei_rows} == {"RA000744|US|3511", "RA000599|US-CO|3511"}

    # Verify separated period columns in gleif_relationships
    rel_rows = pq.read_table(gen_dir / "gleif_relationships.parquet").to_pylist()
    assert len(rel_rows) == 1
    assert rel_rows[0]["relationship_period_start"] == "2021-01-01T00:00:00Z"
    assert rel_rows[0]["accounting_period_start"] == "2025-01-01T00:00:00Z"

    # Verify repex is audit_only=True
    repex_rows = pq.read_table(gen_dir / "gleif_reporting_exceptions.parquet").to_pylist()
    assert len(repex_rows) == 1 and repex_rows[0]["is_audit_only"] is True

    # Verify ISIN security-only & OC ODbL license tier flags
    isin_rows = pq.read_table(gen_dir / "gleif_crosswalk_isin.parquet").to_pylist()
    assert isin_rows[0]["security_mapping_only"] is True
    oc_rows = pq.read_table(gen_dir / "gleif_crosswalk_oc.parquet").to_pylist()
    assert oc_rows[0]["license_tier"] == "odbl_restricted"

    # Verify resolve_local_retained_object locates sharded object in raw_root
    retained_obj = resolve_local_retained_object(raw_root, rr_sha)
    assert retained_obj is not None and retained_obj.is_file()


def test_stream_3b_meta_fragment_valid() -> None:
    from spicy_regs.transforms.build_gleif_goldencopy import SCHEMAS as GLEIF_SCHEMAS
    from spicy_regs.transforms.build_pudl_ex21 import SCHEMA as PUDL_SCHEMA, TABLE as PUDL_TABLE

    frag_path = Path(__file__).resolve().parents[1] / "fragments" / "stream_3b_meta.json"
    doc = json.loads(frag_path.read_text(encoding="utf-8"))
    assert doc["stream"] == "3B"
    assert len(doc["family_tables"]["gleif-goldencopy"]) == 8
    assert doc["family_tables"]["pudl-sec-ex21"] == ["pudl_ex21_subsidiaries"]
    all_schemas = {**GLEIF_SCHEMAS, PUDL_TABLE: PUDL_SCHEMA}
    assert set(doc["tables"]) == set(all_schemas)
    # P2-5: verify 1:1 column parity between stream_3b_meta.json and Arrow schemas for all 9 tables!
    for tbl_name, schema in all_schemas.items():
        meta_cols = [c["column_name"] for c in doc["tables"][tbl_name]["columns"]]
        assert meta_cols == schema.names, f"Column mismatch in stream_3b_meta.json for {tbl_name}"


def test_build_lei_entities_converts_literal_null_sentinels_to_none(tmp_path: Path) -> None:
    from datetime import date
    from spicy_regs.transforms.build_gleif_goldencopy import build_lei_entities

    path = build_lei_entities(
        [
            {
                "lei": "5493001KJTIIGC8Y1R12",
                "legal_name": "Null Corp LLC",
                "legal_jurisdiction": "US-DE",
                "hq_country": "US",
                "hq_region": "NULL",
                "hq_city": " null ",
                "entity_category": "NULL",
                "entity_status": "ACTIVE",
                "registration_status": "ISSUED",
                "registration_authority_id": "RA000599",
                "registration_authority_entity_id": "NULL",
                "gleif_ra_entity": "RA000599|US-DE|NULL",
                "validation_sources": "Null",
                "validation_authority_id": "NULL",
                "validation_authority_entity_id": "NULL",
                "initial_registration_date": "NULL",
                "last_update_date": "2026-11-01T00:00:00Z",
                "is_fund": False,
                "source_locator": {"csv_record": 2},
            }
        ],
        tmp_path,
        snapshot_date=date(2026, 12, 4),
    )
    [row] = pq.read_table(path).to_pylist()
    assert row["legal_name"] == "Null Corp LLC"
    assert row["hq_region"] is None
    assert row["hq_city"] is None
    assert row["entity_category"] is None
    assert row["registration_authority_entity_id"] is None
    assert row["gleif_ra_entity"] is None
    assert row["validation_sources"] is None
    assert row["validation_authority_id"] is None
    assert row["validation_authority_entity_id"] is None
    assert row["initial_registration_date"] is None
    assert row["last_update_date"] == "2026-11-01T00:00:00Z"


def test_build_relationships_and_ra_entity_scrub_literal_null_sentinels(tmp_path: Path) -> None:
    from datetime import date
    from spicy_regs.transforms.build_gleif_goldencopy import _clean_gleif_ra_entity, build_relationships

    assert _clean_gleif_ra_entity("RA000599|US-DE| null ", "RA000599", "US-DE", "12345") is None
    assert _clean_gleif_ra_entity("RA000599|US-DE|12345", "RA000599", "US-DE", "12345") == "RA000599|US-DE|12345"

    import pyarrow as pa

    entities = tmp_path / "entities.parquet"
    pq.write_table(pa.table({"lei": ["7H6GLXDRUGQFU57RNE97"]}), entities)
    path = build_relationships(
        [
            {
                "child_lei": "5493001KJTIIGC8Y1R12",
                "child_node_type": "LEI",
                "parent_lei": "7H6GLXDRUGQFU57RNE97",
                "parent_node_type": "LEI",
                "relationship_type": "IS_FUND-MANAGED_BY",
                "relationship_status": "NULL",
                "registration_status": " null ",
                "validation_sources": "Null",
                "validation_documents": "NULL",
                "validation_reference": "NULL",
                "relationship_period_start": "NULL",
                "relationship_period_end": "NULL",
                "accounting_period_start": "2025-01-01T00:00:00Z",
                "accounting_period_end": "NULL",
                "document_filing_period_start": "NULL",
                "document_filing_period_end": "NULL",
                "initial_registration_date": "NULL",
                "last_update_date": "2026-11-01T00:00:00Z",
                "managing_lou": "NULL",
                "source_locator": {"csv_record": 2},
            }
        ],
        tmp_path,
        snapshot_date=date(2026, 12, 4),
        entities_path=entities,
    )
    [row] = pq.read_table(path).to_pylist()
    for field in (
        "relationship_status",
        "registration_status",
        "validation_sources",
        "validation_documents",
        "validation_reference",
        "relationship_period_start",
        "relationship_period_end",
        "accounting_period_end",
        "document_filing_period_start",
        "document_filing_period_end",
        "initial_registration_date",
        "managing_lou",
    ):
        assert row[field] is None, field
    assert row["accounting_period_start"] == "2025-01-01T00:00:00Z"
    assert row["last_update_date"] == "2026-11-01T00:00:00Z"


def test_relationship_parent_must_exist_and_differ_from_child(tmp_path):
    from datetime import date
    import pyarrow as pa
    from spicy_regs.transforms.build_gleif_goldencopy import build_relationships

    entities = tmp_path / "entities.parquet"
    pq.write_table(pa.table({"lei": ["A", "B", "B"]}), entities)
    common = {"child_lei": "A", "child_node_type": "LEI", "parent_node_type": "LEI",
              "relationship_type": "IS_DIRECTLY_CONSOLIDATED_BY", "relationship_status": "ACTIVE",
              "registration_status": "PUBLISHED", "source_locator": {}}
    path = build_relationships(
        [dict(common, parent_lei=parent) for parent in ("A", "B", "C")],
        tmp_path, entities_path=entities, snapshot_date=date(2026, 12, 4),
    )
    assert pq.read_table(path)["parent_lei"].to_pylist() == ["B"]
