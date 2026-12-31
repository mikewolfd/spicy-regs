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
from tests.private_evidence import assert_private_originals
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
            f'"Nutmeg Corporate Filing Agency LLC","500 Custom Mill Street, Floor 3",Hartford,CT'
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
        '0000001,"Nutmeg Corporate Filing Agency LLC",Agent,Business\n'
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
    assert_private_originals(evidence_dir)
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
    # Even a known building or a mail drop needs repeated observations before public listing.
    assert [row["distinct_charter_count"] for row in sl_rows.values() if row["entry_kind"] == "address"] == [22]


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

    # Run Phase-1 CT canary first, then unlock Phase-2 with healthy NY (with blocked principals!) + CAPTCHA-blocked CO
    _, _, canary_receipt = build_ct_canary(
        ct_csv,
        tmp_path / "ct-canary",
        charters_url=CT_URL,
        observed_at=OBSERVED_AT,
        visual_review_ref="evaluation/visual-reviews/ct-canary-2026-12-24.md",
    )
    ny_blocked_princ = tmp_path / "ny_principals_blocked.csv"
    ny_blocked_princ.write_text("<html><body>cf-turnstile verify you are human</body></html>", encoding="utf-8")
    out_multi = tmp_path / "multi-out"
    artifact, evidence_dir, summary = build_multi_state(
        [
            StateCharterInput("CT", ct_csv, CT_URL, OBSERVED_AT),
            StateCharterInput(
                "NY",
                ny_csv,
                NY_URL,
                OBSERVED_AT,
                principals_path=ny_blocked_princ,
                principals_url="https://data.ny.gov/api/views/n9v6-gdp6/principals.csv",
            ),
            StateCharterInput("CO", co_blocked_csv, CO_URL, OBSERVED_AT),
        ],
        out_multi,
        ct_canary_receipt=canary_receipt,
    )
    assert artifact.pin.artifact_digest
    assert_private_originals(evidence_dir)
    gen = out_multi / "generation"
    assert (gen / CHARTERS_TABLE / "jurisdiction=US-CT" / "part-000000.parquet").is_file()
    assert (gen / CHARTERS_TABLE / "jurisdiction=US-NY" / "part-000000.parquet").is_file()
    assert not (gen / CHARTERS_TABLE / "jurisdiction=US-CO").exists()
    # Both CO blocked charters AND NY blocked principals degrade cleanly into unavailable_gaps (P2-2)!
    assert len(summary["unavailable_gaps"]) == 2
    gap_map = {(g["jurisdiction"], g.get("stage")): g["reason"] for g in summary["unavailable_gaps"]}
    assert gap_map == {
        ("US-NY", "principals"): "captcha_or_waf_gate",
        ("US-CO", None): "captcha_or_waf_gate",
    }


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


def test_p1_2_normalizer_parity_and_p1_4_suffix_variant_fanout(tmp_path: Path) -> None:
    """Verify LegalZoom.com, Incfile.com, 8 The Green, embedded Box 45, and LLC/Inc split-suffix >20 fanout."""
    from spicy_docs.sources.state_charters import parse_state_charters_csv

    csv_lines = [
        "accountnumber,name,status,billingstreet,billingcity,billingstate,"
        "agent_name,agent_business_address,agent_business_city,agent_business_state"
    ]
    # P1-2 seed parity probes
    csv_lines.append(
        '0000001,"Zoom Client LLC",Active,"100 Main St Box 45",Hartford,CT,'
        '"LegalZoom.com, Inc.","8 The Green, Suite A",Dover,DE'
    )
    csv_lines.append(
        '0000002,"Incfile Client LLC",Active,"50 Oak Ave",Hartford,CT,"Incfile.com LLC","8 The Green, Ste B",Dover,DE'
    )
    # P1-4 split legal suffix fanout: 15 "SPLIT MILL LLC" + 10 "SPLIT MILL INC" = 25 > 20!
    for i in range(1, 16):
        csv_lines.append(
            f'001{i:04d},"Split LLC Tenant {i} LLC",Active,"200 River Rd",Hartford,CT,'
            f'"Split Mill LLC","200 River Rd",Hartford,CT'
        )
    for j in range(1, 11):
        csv_lines.append(
            f'002{j:04d},"Split Inc Tenant {j} LLC",Active,"201 River Rd",Hartford,CT,'
            f'"Split Mill Inc.","201 River Rd",Hartford,CT'
        )

    csv_path = tmp_path / "p1_probes.csv"
    csv_path.write_text("\n".join(csv_lines) + "\n", encoding="utf-8")
    _, parsed = parse_state_charters_csv(csv_path, state="CT", source_url=CT_URL, observed_at=OBSERVED_AT)
    # Simulate stale/drifted upstream registered_agent_name_norm on row 0 to ensure build_state_charters recomputes from raw!
    parsed[0]["registered_agent_name_norm"] = "LEGALZOOMCOM INC"

    charters_dir, mgrs_path, sl_path = build_state_charters(
        parsed,
        [
            {"charter_id": "US-CT|0000001", "manager_name_raw": "Split Mill Inc", "manager_role_raw": "Manager"},
            {
                "charter_id": "US-CT|0000001",
                "manager_name_raw": "Nutmeg Legit Parent LLC",
                "manager_role_raw": "Manager",
            },
        ],
        tmp_path / "out",
    )
    rows = {
        r["state_charter_id"]: r
        for r in pq.read_table(
            charters_dir / "jurisdiction=US-CT" / "part-000000.parquet", partitioning=None
        ).to_pylist()
    }
    # P1-2: LegalZoom.com, Incfile.com, 8 The Green Dover DE, and embedded Box 45 ALL flag True!
    assert rows["US-CT|0000001"]["registered_agent_name_norm"] == "LEGALZOOM COM INC"
    assert rows["US-CT|0000001"]["is_statutory_agent_name"] is True
    assert rows["US-CT|0000001"]["is_statutory_agent_address"] is True
    assert rows["US-CT|0000001"]["registered_agent_address_norm"] == "8 THE GREEN | DOVER | DE"
    assert rows["US-CT|0000001"]["principal_address_norm"] == "PO BOX 45 | HARTFORD | CT"
    assert rows["US-CT|0000002"]["is_statutory_agent_name"] is True
    assert rows["US-CT|0000002"]["is_statutory_agent_address"] is True

    # P1-4: All 25 Split Mill LLC + Split Mill Inc rows flagged via combined suffix-stripped key "SPLIT MILL"!
    assert rows["US-CT|0010001"]["is_statutory_agent_name"] is True
    assert rows["US-CT|0020001"]["is_statutory_agent_name"] is True
    sl_rows = {(r["entry_kind"], r["normalized_key"]): r for r in pq.read_table(sl_path).to_pylist()}
    assert sl_rows[("agent_name", "SPLIT MILL")]["distinct_charter_count"] == 25
    assert sl_rows[("agent_name", "SPLIT MILL")]["source_basis"] == "dynamic_fanout_gt_20"
    # Statutory agent "Split Mill Inc" stripped from corporate managers while legit parent kept!
    mgr_names = [r["manager_name_raw"] for r in pq.read_table(mgrs_path).to_pylist()]
    assert mgr_names == ["Nutmeg Legit Parent LLC"]


def test_stream_4a_meta_fragment_matches_arrow_schemas_and_table_joins() -> None:
    from datetime import date as _date

    from spicy_regs.data_dictionary import SUBJECTS, coverage_prose_errors
    from spicy_regs.table_joins import KINDS

    frag_path = Path(__file__).resolve().parents[1] / "fragments" / "stream_4a_meta.json"
    doc = json.loads(frag_path.read_text(encoding="utf-8"))
    assert doc["stream"] == "4A"
    assert doc["family_tables"]["state-charters"] == [
        CHARTERS_TABLE,
        MANAGERS_TABLE,
        STOPLIST_TABLE,
    ]
    assert doc["generations"]["partitioned_tables"] == {CHARTERS_TABLE: ["jurisdiction"]}
    assert set(doc["tables"]) == set(SCHEMAS)
    for tbl_name, schema in SCHEMAS.items():
        meta = doc["tables"][tbl_name]
        assert meta["identity_columns"]
        assert meta["subject"] in SUBJECTS and meta["subject"] == "reference"
        assert meta["kind"] == "not_a_range"
        assert meta["data_quality"] is None
        assert _date.fromisoformat(meta["measured_on"])
        assert coverage_prose_errors(tbl_name, meta["coverage"], meta["measured_on"]) == []
        assert meta["grain"]
        assert "partition_columns" not in meta
        assert "ddk_domain" not in meta
        meta_cols = [c["column_name"] for c in meta["columns"]]
        assert meta_cols == schema.names, f"Column mismatch for {tbl_name}"
    assert len(doc["table_joins"]) == 2
    for j in doc["table_joins"]:
        assert j["kind"] in KINDS and j["kind"] == "unmeasured"
        assert j["baseline_keys"] == 0
        assert j["baseline_missing"] == 0


def _charter(index, name=None, address=None, **extra):
    return {
        "jurisdiction": "US-NY", "state_charter_id": f"US-NY|{index:07d}", "charter_number_raw": f"{index:07d}",
        "legal_name": "Fixture Holdings LLC", "registered_agent_name_raw": name,
        "registered_agent_address_norm": address, "release_date": "2026-01-01", **extra,
    }


def test_only_commercial_agents_and_recurring_offices_are_public(tmp_path):
    email = "synthetic+inbox" + "@outlook.com"
    rows = [
        _charter(i, "Private Fixture", "PRIVATE_BUILDING", principal_address_norm="PRIVATE_BUILDING",
                 mailing_address_norm="PRIVATE_BUILDING")
        for i in range(21)
    ]
    rows.extend(_charter(100 + i, "CSC", "OFFICE_FIXTURE") for i in range(10))
    rows.extend(_charter(200 + i, "CT Corp", "LOW_VOLUME") for i in range(9))
    rows.extend(_charter(300 + i, "Registered Agents Inc", "SUITE_FIXTURE") for i in range(21))
    for start, marker in enumerate(("APT 4B", "UNIT 2", "CONDO #3"), 4):
        rows.extend(_charter(start * 100 + i, "CSC", f"FIXTURE {marker}") for i in range(21))
    rows.extend([
        _charter(700, f"CSC {email}", "OFFICE_FIXTURE", mailing_address_norm=f"MAIL {email}"),
        _charter(701, "Private Fixture", "OFFICE_FIXTURE", principal_address_norm=f"OTHER {email}"),
        _charter(702, email, "PRIVATE_BUILDING", registered_agent_name_norm="CSC"),
        _charter(703, "Private Fixture", "RA_FIXTURE", principal_address_norm="OFFICE_FIXTURE"),
        _charter(704, "CT Corp", "PO BOX FIXTURE"),
        _charter(705, legal_name=f"Fixture Holdings LLC {email}", normalized_name="STALE CONTACT"),
    ])
    managers = [{"charter_id": rows[0]["state_charter_id"], "manager_name_raw": f"Test Parent LLC {email}",
                 "manager_role_raw": f"Manager {email}"}]
    directory, manager_file, stop_file = build_state_charters(rows, managers, tmp_path)
    public = pq.read_table(directory, partitioning=None).to_pylist()
    stoplist = pq.read_table(stop_file).to_pylist()
    offices = {r["normalized_key"]: r["distinct_charter_count"] for r in stoplist if r["entry_kind"] == "address"}
    assert offices == {"OFFICE_FIXTURE": 11, "SUITE_FIXTURE": 21}
    by_id = {int(row["charter_number_raw"]): row for row in public}
    for i in (0, 701, 702, 703):
        assert not by_id[i]["is_statutory_agent_name"]
        assert by_id[i]["registered_agent_name_raw"] is by_id[i]["registered_agent_name_norm"] is None
        assert by_id[i]["registered_agent_address_norm"] is None
        assert by_id[i]["legal_name"] == "Fixture Holdings LLC"
    for i in (200, 400, 500, 600, 704):
        assert by_id[i]["is_statutory_agent_name"]
        assert by_id[i]["registered_agent_address_norm"] is None
    assert by_id[704]["is_statutory_agent_address"]  # A mail-drop flag is safe even when its address is withheld.
    assert by_id[300]["registered_agent_name_raw"] == "Registered Agents Inc"
    assert by_id[300]["registered_agent_address_norm"] == "SUITE_FIXTURE"
    assert by_id[700]["registered_agent_name_raw"] == "CSC"
    assert by_id[705]["legal_name"] == "Fixture Holdings LLC [redacted]"
    assert by_id[705]["normalized_name"] != "STALE CONTACT"
    [manager] = pq.read_table(manager_file).to_pylist()
    assert manager["manager_name_raw"] == "Test Parent LLC"
    serialized = json.dumps([public, manager, stoplist], default=str).upper()
    assert email.upper() not in serialized
    assert "PRIVATE FIXTURE" not in serialized and "PRIVATE_BUILDING" not in serialized


def test_recurring_commercial_suites_and_mail_drops_keep_number_signs(tmp_path):
    rows = [_charter(i, "CSC", "600 MAIN AVE #400", mailing_address_norm="PMB #331") for i in range(10)]
    rows.extend(_charter(100 + i, "CSC", "SUITE #107") for i in range(21))
    rows.extend(_charter(200 + i, "CSC", "SUITE #108") for i in range(9))

    _, _, stop_file = build_state_charters(rows, [], tmp_path)
    addresses = {
        row["normalized_key"]: row["distinct_charter_count"]
        for row in pq.read_table(stop_file).to_pylist() if row["entry_kind"] == "address"
    }
    assert addresses == {"600 MAIN AVE #400": 10, "SUITE #107": 21, "PMB #331": 10}


def test_existing_charter_partition_blocks_entire_rerun(tmp_path):
    directory, _, _ = build_state_charters([_charter(1)], [], tmp_path)
    before = {p: p.read_bytes() for p in tmp_path.rglob("*.parquet")}
    earlier = _charter(2, jurisdiction="US-CT", state_charter_id="US-CT|0000002")
    for rows in ([_charter(1)], [earlier, _charter(3)]):
        with pytest.raises(FileExistsError, match="jurisdiction=US-NY"):
            build_state_charters(rows, [], tmp_path)
        assert not (directory / "jurisdiction=US-CT").exists()
        assert {p: p.read_bytes() for p in tmp_path.rglob("*.parquet")} == before


def test_charter_shards_are_bounded_sorted_and_repeatable(tmp_path):
    import hashlib

    rows = [_charter(i, source_locator={"token": hashlib.sha256(str(i).encode()).hexdigest()}) for i in range(512)]
    limit = 16 * 1024
    outputs = []
    for index, records in enumerate((rows, reversed(rows))):
        directory, _, _ = build_state_charters(records, [], tmp_path / str(index), max_shard_bytes=limit)
        parts = sorted((directory / "jurisdiction=US-NY").glob("*.parquet"))
        assert len(parts) > 1
        ids = []
        for i, part in enumerate(parts):
            assert part.name == f"part-{i:06d}.parquet" and part.stat().st_size <= limit
            with pq.ParquetFile(part) as f:
                column = f.metadata.row_group(0).column(0)
                assert column.compression == "ZSTD" and column.has_offset_index and column.has_column_index
                ids.extend(f.read(columns=["state_charter_id"])["state_charter_id"].to_pylist())
        assert ids == [r["state_charter_id"] for r in rows]
        outputs.append([part.read_bytes() for part in parts])
    assert outputs[0] == outputs[1]


def test_unit_markers_are_independent_of_agent_and_preserve_suites(tmp_path):
    units = ["APT. 4", "Apartment 5", "Unit2", "#4B", "CONDO 3", "TRAILER 2", "LOT 5", "APT" + " " * 100000 + "2"]
    offices = ["SUITE #8", "STE. #9", "OFFICE #7", "PO BOX #10", "ROOM #4", "UNITY PLAZA"]
    rows = [
        _charter(i, "CSC", "OTHER OFFICE", principal_address_norm=addr, mailing_address_norm=addr)
        for i, addr in enumerate(units + offices)
    ]
    directory, _, _ = build_state_charters(rows, [], tmp_path)
    records = pq.read_table(directory, partitioning=None).to_pylist()
    for col in ("principal_address_norm", "mailing_address_norm"):
        assert [row[col] for row in records] == [None] * len(units) + offices
