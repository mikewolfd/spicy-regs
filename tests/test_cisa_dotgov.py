"""Tests for CISA .gov spicy-regs transform, pipeline, and metadata fragment."""

from __future__ import annotations

import json
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from tests.private_evidence import assert_private_originals
from spicy_regs.pipelines.cisa_dotgov import build as build_cisa_pipeline
from spicy_regs.transforms.build_cisa_dotgov import TABLE, build_cisa_dotgov

SOURCE_URL = "https://raw.githubusercontent.com/cisagov/dotgov-data/0123456789abcdef/current-full.csv"
OBSERVED_AT = "2026-12-23T12:00:00Z"


def test_cisa_dotgov_pipeline_builds_generation_and_strips_pii(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(tmp_path / "raw"))
    csv_path = tmp_path / "current-full.csv"
    csv_path.write_bytes(
        b"Domain name,Domain type,Agency,Organization name,City,State,Security contact email\n"
        b"CISA.GOV,Federal - Executive,Department of Homeland Security,Cybersecurity and Infrastructure Security Agency,Arlington,VA,sec@cisa.dhs.gov\n"
        b"austintexas.gov,City,Non-Federal Agency,City of Austin,Austin,TX,sec@austintexas.gov\n"
    )
    out_dir = tmp_path / "out"
    artifact, evidence_dir = build_cisa_pipeline(csv_path, out_dir, source_url=SOURCE_URL, observed_at=OBSERVED_AT)
    assert_private_originals(evidence_dir)
    assert artifact.pin.artifact_digest
    assert evidence_dir.is_dir()

    table = pq.read_table(out_dir / "generation" / f"{TABLE}.parquet")
    assert table.num_rows == 2
    assert "security_contact_email" not in table.schema.names
    rows = {r["domain_name"]: r for r in table.to_pylist()}
    assert set(rows) == {"cisa.gov", "austintexas.gov"}
    assert rows["cisa.gov"]["has_security_contact_email"] is True
    assert "sec@cisa.dhs.gov" not in json.dumps(rows)
    assert "sec@austintexas.gov" not in json.dumps(rows)


def test_cisa_dotgov_transform_refuses_leaked_email_field(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="security_contact_email"):
        build_cisa_dotgov(
            [{"domain_name": "cisa.gov", "security_contact_email": "leak@cisa.dhs.gov"}],
            tmp_path,
        )


def test_stream_3d_meta_fragment_declares_all_wave3d_tables() -> None:
    frag_path = Path(__file__).resolve().parents[1] / "fragments" / "stream_3d_meta.json"
    frag = json.loads(frag_path.read_text(encoding="utf-8"))
    expected_families = {
        "cisa-dotgov",
        "openstates-people",
        "usac-erate",
        "epa-tri",
        "opm-plumbook",
    }
    assert set(frag["family_tables"]) == expected_families
    assert set(frag["odcs_contracts"]["family_domain_assignments"]) == expected_families
    assert set(frag["explorer_sources"]) == expected_families
    all_tables = {tbl for tbls in frag["family_tables"].values() for tbl in tbls}
    assert all_tables == set(frag["table_metadata"])
    required_join_keys = {
        "child",
        "child_columns",
        "parent",
        "parent_columns",
        "kind",
        "reason",
        "expected_cardinality",
    }
    for join_entry in frag["table_joins"]:
        assert required_join_keys <= set(join_entry)
