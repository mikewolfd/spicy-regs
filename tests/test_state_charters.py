"""Tests for Wave 4A spicy-regs state_charters transform, CT canary pipeline, and stream_4a_meta.json."""

from __future__ import annotations

import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_docs.sources.state_charters import (
    CT_BUSINESS_DATASET_ID,
    CT_PRINCIPALS_DATASET_ID,
    StateCharterCanaryGateError,
)
from spicy_regs.pipelines.state_charters import (
    StateCharterInput,
    build as build_multi_state,
    build_ct_canary,
)
from spicy_regs.transforms.build_state_charters import (
    CHARTERS_TABLE,
    MANAGERS_TABLE,
    SCHEMAS,
    STOPLIST_TABLE,
    build_state_charters,
)

CT_URL = f"https://data.ct.gov/api/views/{CT_BUSINESS_DATASET_ID}/rows.csv?accessType=DOWNLOAD"
CT_PRINCIPALS_URL = f"https://data.ct.gov/api/views/{CT_PRINCIPALS_DATASET_ID}/rows.csv?accessType=DOWNLOAD"
NY_URL = "https://data.ny.gov/api/views/n9v6-gdp6/rows.csv?accessType=DOWNLOAD"
CO_URL = "https://data.colorado.gov/api/views/4ykn-tg5h/rows.csv?accessType=DOWNLOAD"
OBSERVED_AT = "2026-12-24T00:00:00Z"


def _write_ct_canary_csv(path: Path, *, fanout_rows: int = 22) -> Path:
    lines = [
        "accountnumber,name,business_type,status,date_registration,formation_place,citizenship,"
        "billingstreet,billingcity,billingstate,billingpostalcode,agent_name,agent_business_address,"
        "agent_business_city,agent_business_state"
    ]
    # 22 distinct charters sharing an unseeded local law-office address & custom agent -> dynamic >20 brake!
    for i in range(1, fanout_rows + 1):
        lines.append(
            f'000{i:04d},"Hartford Shell {i} LLC",LLC,Active,2020-01-15,CT,Domestic,'
            f'"500 Custom Mill Street, Suite {i}",Hartford,CT,06103,'
            f'"Nutmeg Corporate Filing Agency","500 Custom Mill Street, Floor 3",Hartford,CT'
        )
    # Seed CT Corp row + blank status row (must remain 'unknown'!) + clean corporate manager target
    lines.append(
        '0099001,"Nutmeg Precision Holdings LLC",LLC,Active,2019-06-01,CT,Domestic,'
        '"120 Charter Oak Avenue",Hartford,CT,06106,'
        '"CT Corporation System","67 Burnside Avenue",East Hartford,CT'
    )
    lines.append(
        '0099002,"Blank Status Ventures Inc",Corporation,,2021-04-20,DE,Foreign,'
        '"P.O. Box 77",New Haven,CT,06510,'
        '"Corporation Service Company","251 Little Falls Drive",Wilmington,DE'
    )
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


def _write_ct_principals_csv(path: Path) -> Path:
    path.write_text(
        "accountnumber,principal_name,title,principal_type\n"
        '0000001,"Jane Private Member",Member,Individual\n'
        '0000001,"Smith, Robert A.",Manager,\n'
        '0000001,"John Trust",Organizer,\n'
        '0000001,"CT Corporation System",Agent,Business\n'
        '0000001,"Nutmeg Corporate Filing Agency",Agent,Business\n'
        '0000001,"Nutmeg Precision Holdings LLC",Managing Member,Business\n',
        encoding="utf-8",
    )
    return path


def test_ct_canary_pipeline_builds_partitioned_generation_and_dynamic_stoplist(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(tmp_path / "raw"))
    ct_csv = _write_ct_canary_csv(tmp_path / "ct_charters.csv")
    princ_csv = _write_ct_principals_csv(tmp_path / "ct_principals.csv")

    out_dir = tmp_path / "ct-out"
    artifact, evidence_dir, receipt = build_ct_canary(
        ct_csv,
        out_dir,
        charters_url=CT_URL,
        observed_at=OBSERVED_AT,
        principals_path=princ_csv,
        principals_url=CT_PRINCIPALS_URL,
        visual_review_ref="evaluation/visual-reviews/ct-canary-2026-12-24.md",
    )
    assert artifact.pin.artifact_digest
    assert evidence_dir.is_dir()
    assert receipt["passed"] is True
    assert receipt["leading_zero_count"] == 24
    assert receipt["unknown_status_count"] == 1
    assert receipt["stripped_natural_person_count"] == 3

    gen_dir = out_dir / "generation"
    ct_part = gen_dir / CHARTERS_TABLE / "jurisdiction=US-CT" / "part-000000.parquet"
    assert ct_part.is_file()

    charters_tbl = pq.read_table(ct_part, partitioning=None)
    assert charters_tbl.schema.field("state_charter_id").type == pa.string()
    assert charters_tbl.schema.field("charter_number_raw").type == pa.string()
    by_id = {r["state_charter_id"]: r for r in charters_tbl.to_pylist()}
    assert by_id["US-CT|0000001"]["charter_number_raw"] == "0000001"
    assert by_id["US-CT|0000001"]["is_statutory_agent_name"] is True
    assert by_id["US-CT|0000001"]["is_statutory_agent_address"] is True
    assert by_id["US-CT|0099001"]["is_statutory_agent_name"] is True
    assert by_id["US-CT|0099001"]["is_statutory_agent_address"] is True
    assert by_id["US-CT|0099002"]["status_raw"] is None
    assert by_id["US-CT|0099002"]["status_norm"] == "unknown"

    # Corporate managers: strictly corporate, ZERO natural persons, ZERO statutory agents!
    mgrs = pq.read_table(gen_dir / f"{MANAGERS_TABLE}.parquet").to_pylist()
    assert len(mgrs) == 1
    assert mgrs[0]["charter_id"] == "US-CT|0000001"
    assert mgrs[0]["manager_name_raw"] == "Nutmeg Precision Holdings LLC"

    # Stoplist captures BOTH deterministic seeds AND dynamic >20 high-fanout local mill!
    sl_rows = {
        (r["entry_kind"], r["normalized_key"]): r
        for r in pq.read_table(gen_dir / f"{STOPLIST_TABLE}.parquet").to_pylist()
    }
    assert sl_rows[("agent_name", "NUTMEG CORPORATE FILING AGENCY")]["distinct_charter_count"] == 22
    assert sl_rows[("agent_name", "NUTMEG CORPORATE FILING AGENCY")]["source_basis"] == "dynamic_fanout_gt_20"
    assert sl_rows[("address", "500 CUSTOM MILL ST | HARTFORD | CT")]["distinct_charter_count"] == 22
    assert sl_rows[("address", "500 CUSTOM MILL ST | HARTFORD | CT")]["source_basis"] == "dynamic_fanout_gt_20"
    assert sl_rows[("address", "67 BURNSIDE AVE | EAST HARTFORD | CT")]["distinct_charter_count"] == 1
    assert sl_rows[("address", "PO BOX 77 | NEW HAVEN | CT")]["source_basis"] == "mail_drop_pobox"


def test_phase2_multi_state_requires_ct_canary_and_degrades_gracefully_on_captcha(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(tmp_path / "raw"))
    ct_csv = _write_ct_canary_csv(tmp_path / "ct.csv", fanout_rows=2)
    ny_csv = tmp_path / "ny.csv"
    ny_csv.write_text(
        "dos_id,current_entity_name,entity_type,status\n"
        "0000145821,Empire Precision Corp,DOMESTIC BUSINESS CORPORATION,Active\n",
        encoding="utf-8",
    )
    co_blocked_csv = tmp_path / "co_blocked.csv"
    co_blocked_csv.write_text("<html><body>cf-turnstile verify you are human</body></html>", encoding="utf-8")

    # Phase 2 refused without CT canary receipt!
    with pytest.raises(StateCharterCanaryGateError):
        build_multi_state(
            [StateCharterInput("NY", ny_csv, NY_URL, OBSERVED_AT)],
            tmp_path / "blocked-no-canary",
            ct_canary_receipt=None,
        )

    # Run Phase-1 CT canary first, then unlock Phase-2 with healthy NY + CAPTCHA-blocked CO
    _, _, canary_receipt = build_ct_canary(
        ct_csv,
        tmp_path / "ct-canary",
        charters_url=CT_URL,
        observed_at=OBSERVED_AT,
    )
    out_multi = tmp_path / "multi-out"
    artifact, _, summary = build_multi_state(
        [
            StateCharterInput("CT", ct_csv, CT_URL, OBSERVED_AT),
            StateCharterInput("NY", ny_csv, NY_URL, OBSERVED_AT),
            StateCharterInput("CO", co_blocked_csv, CO_URL, OBSERVED_AT),
        ],
        out_multi,
        ct_canary_receipt=canary_receipt,
    )
    assert artifact.pin.artifact_digest
    gen = out_multi / "generation"
    assert (gen / CHARTERS_TABLE / "jurisdiction=US-CT" / "part-000000.parquet").is_file()
    assert (gen / CHARTERS_TABLE / "jurisdiction=US-NY" / "part-000000.parquet").is_file()
    assert not (gen / CHARTERS_TABLE / "jurisdiction=US-CO").exists()
    assert len(summary["unavailable_gaps"]) == 1
    assert summary["unavailable_gaps"][0]["jurisdiction"] == "US-CO"
    assert summary["unavailable_gaps"][0]["reason"] == "captcha_or_waf_gate"


def test_transform_rejects_float_coerced_id_and_blank_status_coercion(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="float-coerced"):
        build_state_charters(
            [
                {
                    "state_charter_id": "US-CT|1234.0",
                    "jurisdiction": "US-CT",
                    "charter_number_raw": "1234.0",
                    "legal_name": "Bad Float LLC",
                    "status_raw": "Active",
                    "status_norm": "active",
                }
            ],
            [],
            tmp_path / "bad1",
        )
    with pytest.raises(ValueError, match="MUST preserve status_norm='unknown'"):
        build_state_charters(
            [
                {
                    "state_charter_id": "US-CT|0001234",
                    "jurisdiction": "US-CT",
                    "charter_number_raw": "0001234",
                    "legal_name": "Blank Status Coerced LLC",
                    "status_raw": None,
                    "status_norm": "active",
                }
            ],
            [],
            tmp_path / "bad2",
        )


def test_stream_4a_meta_fragment_matches_arrow_schemas_and_table_joins() -> None:
    frag_path = Path(__file__).resolve().parents[1] / "fragments" / "stream_4a_meta.json"
    doc = json.loads(frag_path.read_text(encoding="utf-8"))
    assert doc["stream"] == "4A"
    assert doc["family_tables"]["state-charters"] == [
        CHARTERS_TABLE,
        MANAGERS_TABLE,
        STOPLIST_TABLE,
    ]
    assert set(doc["tables"]) == set(SCHEMAS)
    for tbl_name, schema in SCHEMAS.items():
        meta = doc["tables"][tbl_name]
        assert meta["identity_columns"]
        assert meta["subject"]
        assert meta["grain"]
        meta_cols = [c["column_name"] for c in meta["columns"]]
        assert meta_cols == schema.names, f"Column mismatch for {tbl_name}"
    assert doc["tables"][CHARTERS_TABLE]["partition_columns"] == ["jurisdiction"]
    assert len(doc["table_joins"]) == 2
    assert all(j["kind"] == "unmeasured" for j in doc["table_joins"])
