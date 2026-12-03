"""Hermetic tests for the receipts-free ``scdb-supreme-court`` family (Modern + Legacy SCDB)."""

from __future__ import annotations

import csv
from datetime import date
import hashlib
import io
import json
from pathlib import Path
import zipfile

import pyarrow.parquet as pq
import pytest

import scripts.check_rollup_freshness as freshness
from spicy_docs.sources import scdb as scdb_source
from spicy_regs import data_dictionary as dd
from spicy_regs import local_publication, mcp_server, odcs_contracts, table_joins
from spicy_regs.contract_types import described_schema
from spicy_regs.explorer_metadata import build_bundle
from spicy_regs.pipelines import scdb as pipeline
from spicy_regs.source_evidence import JOURNAL
from spicy_regs.sources import publication
from spicy_regs.transforms import build_scdb as module
from tests.generation_fakes import Store

REPO_ROOT = Path(__file__).resolve().parents[1]

pytestmark = pytest.mark.usefixtures("ample_disk_space")


def _write_scdb_zip(
    zip_path: Path,
    member_name: str,
    columns: tuple[str, ...],
    rows: list[dict[str, str]],
    *,
    encoding: str,
) -> tuple[bytes, str]:
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=list(columns), lineterminator="\n")
    writer.writeheader()
    for row in rows:
        writer.writerow({col: row.get(col, "") for col in columns})
    raw_csv = buf.getvalue().encode(encoding)
    with zipfile.ZipFile(zip_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(member_name, raw_csv)
    raw_zip = zip_path.read_bytes()
    return raw_zip, "sha256:" + hashlib.sha256(raw_zip).hexdigest()


def _base_case_row(case_id: str, term: int, decision_date: str, *, law_minor: str = "") -> dict[str, str]:
    return {
        "caseId": case_id,
        "docketId": f"{case_id}-01",
        "caseIssuesId": f"{case_id}-01-01",
        "voteId": f"{case_id}-01-01-01",
        "dateDecision": decision_date,
        "decisionType": "1",
        "usCite": "605 U.S. 1" if term >= 2020 else "1 U.S. 1",
        "sctCite": "145 S. Ct. 1" if term >= 2020 else "",
        "ledCite": "220 L. Ed. 2d 1" if term >= 2020 else "1 L. Ed. 1",
        "lexisCite": "2025 U.S. LEXIS 1",
        "term": str(term),
        "naturalCourt": "1711" if term >= 2020 else "101",
        "chief": "Roberts" if term >= 2020 else "Jay",
        "docket": "24-100",
        "caseName": "EXAMPLE V. UNITED STATES",
        "dateArgument": "1/15/2025" if term >= 2020 else "",
        "dateRearg": "",
        "petitioner": "27",
        "petitionerState": "",
        "respondent": "27",
        "respondentState": "",
        "jurisdiction": "1",
        "adminAction": "",
        "adminActionState": "",
        "threeJudgeFdc": "0",
        "caseOrigin": "48",
        "caseOriginState": "",
        "caseSource": "29",
        "caseSourceState": "",
        "lcDisagreement": "1",
        "certReason": "2",
        "lcDisposition": "2",
        "lcDispositionDirection": "2",
        "declarationUncon": "1",
        "caseDisposition": "4",
        "caseDispositionUnusual": "0",
        "partyWinning": "1",
        "precedentAlteration": "0",
        "voteUnclear": "0",
        "issue": "80010",
        "issueArea": "8",
        "decisionDirection": "1",
        "decisionDirectionDissent": "0",
        "authorityDecision1": "4",
        "authorityDecision2": "",
        "lawType": "3",
        "lawSupp": "307",
        "lawMinor": law_minor,
        "majOpinWriter": "111",
        "majOpinAssigner": "111",
        "splitVote": "1",
        "majVotes": "6",
        "minVotes": "3",
    }


def _base_justice_row(
    case_id: str,
    term: int,
    decision_date: str,
    *,
    justice: str,
    justice_name: str,
    vote_id: str | None = None,
    split_vote: str = "1",
    vote: str = "1",
    opinion: str = "2",
    direction: str = "1",
    majority: str = "2",
) -> dict[str, str]:
    row = _base_case_row(case_id, term, decision_date)
    row["voteId"] = f"{case_id}-01-01-01" if vote_id is None else vote_id
    row["splitVote"] = split_vote
    row["justice"] = justice
    row["justiceName"] = justice_name
    row["vote"] = vote
    row["opinion"] = opinion
    row["direction"] = direction
    row["majority"] = majority
    row["firstAgreement"] = ""
    row["secondAgreement"] = ""
    return row


def _build_scdb_fixture_dir(scdb_dir: Path) -> tuple[dict[str, Path], dict]:
    scdb_dir.mkdir(parents=True, exist_ok=True)
    paths: dict[str, Path] = {}
    editions_meta: dict[str, dict] = {}

    fixture_rows: dict[str, list[dict[str, str]]] = {
        "modern_case_centered": [
            _base_case_row("2024-001", 2024, "6/20/2025", law_minor="35 U.S.C. § 33"),
            _base_case_row("2018-010", 2018, "6/27/2019", law_minor="NA"),
        ],
        "legacy_case_centered": [
            _base_case_row("1791-001", 1791, "8/3/1791", law_minor="1 Stat. § 73"),
            _base_case_row("1803-001", 1803, "2/24/1803", law_minor="NULL"),
        ],
        "modern_justice_centered": [
            _base_justice_row("2024-001", 2024, "6/20/2025", justice="111", justice_name="JGRoberts"),
            _base_justice_row("2024-001", 2024, "6/20/2025", justice="117", justice_name="ACBarrett", opinion="1"),
            _base_justice_row("2018-010", 2018, "6/27/2019", justice="109", justice_name="RBGinsburg", vote="2", majority="1"),
        ],
        "legacy_justice_centered": [
            _base_justice_row("1791-001", 1791, "8/3/1791", justice="1", justice_name="JJay"),
            # Legacy -99 sentinel row whose caseId is absent from caseCentered_Citation
            _base_justice_row(
                "1795-099",
                1795,
                "2/10/1795",
                justice="-99",
                justice_name="-99",
                vote_id="NULL",
                split_vote="-99",
                vote="",
                opinion="",
                direction="",
                majority="",
            ),
        ],
    }

    for key, edition in scdb_source.EDITIONS.items():
        cols = (
            scdb_source.CASE_CENTERED_HEADERS
            if edition.granularity == "case_centered"
            else scdb_source.JUSTICE_CENTERED_HEADERS
        )
        zip_path = scdb_dir / f"{edition.member_name}.zip"
        raw_zip, sha256 = _write_scdb_zip(
            zip_path,
            edition.member_name,
            cols,
            fixture_rows[key],
            encoding=edition.encoding,
        )
        paths[key] = zip_path
        editions_meta[key] = {
            "key": key,
            "era": edition.era,
            "granularity": edition.granularity,
            "release_version": edition.release_version,
            "member_name": edition.member_name,
            "filename": zip_path.name,
            "url": edition.url,
            "sha256": sha256,
            "byte_size": len(raw_zip),
        }

    return paths, {"family": module.FAMILY, "editions": editions_meta}


def test_end_to_end_hash_only_receipts_free_scdb_build_and_dry_run(tmp_path, monkeypatch):
    scdb_dir = tmp_path / "scdb"
    _, selection = _build_scdb_fixture_dir(scdb_dir)

    raw_root = tmp_path / "raw"
    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(raw_root))
    build_dir = tmp_path / "build"

    artifact, evidence_dir, stats = pipeline.build(
        build_dir,
        scdb_dir=scdb_dir,
        selection=selection,
        archive_root=raw_root,
    )

    assert stats["family"] == module.FAMILY
    assert stats["evidence_policy"] == "hash_only"
    assert stats["tables"][module.CASES_TABLE]["rows"] == 4
    assert stats["tables"][module.CASES_TABLE]["post_2019_cases"] == 1
    assert stats["tables"][module.JUSTICE_VOTES_TABLE]["rows"] == 5
    assert stats["tables"][module.JUSTICE_VOTES_TABLE]["sentinel_minus_99_rows"] == 1

    # Verify hash_only: zero raw evidence blobs, body_retained=False on all 4 archives.
    blobs_dir = evidence_dir / "blobs"
    assert not blobs_dir.exists() or [p for p in blobs_dir.rglob("*") if p.is_file()] == []
    journal_events = [json.loads(line) for line in (evidence_dir / JOURNAL).read_text().splitlines() if line.strip()]
    retained = [e for e in journal_events if e.get("stage") == pipeline.STAGE_ARCHIVE]
    assert len(retained) == 4
    assert all(e["evidence_policy"] == "hash_only" and e["body_retained"] is False for e in retained)

    # Verify encoding fidelity (UTF-8 and cp1252 section signs), native DATEs, and publisher sentinels.
    cases_tbl = pq.read_table(build_dir / "generation" / "scdb_cases.parquet")
    assert cases_tbl.schema.equals(module.SCDB_CASES_SCHEMA)
    cases_by_id = {r["case_id"]: r for r in cases_tbl.to_pylist()}
    assert cases_by_id["2024-001"]["date_decision"] == date(2025, 6, 20)
    assert cases_by_id["2024-001"]["date_decision_raw"] == "6/20/2025"
    assert cases_by_id["2024-001"]["law_minor"] == "35 U.S.C. § 33"
    assert cases_by_id["2018-010"]["law_minor"] == "NA"
    assert cases_by_id["1791-001"]["law_minor"] == "1 Stat. § 73"  # decoded from cp1252 0xa7
    assert cases_by_id["1803-001"]["law_minor"] == "NULL"
    assert cases_by_id["2024-001"]["dataset_era"] == "modern"
    assert cases_by_id["1791-001"]["dataset_era"] == "legacy"

    votes_tbl = pq.read_table(build_dir / "generation" / "scdb_justice_votes.parquet")
    assert votes_tbl.schema.equals(module.SCDB_JUSTICE_VOTES_SCHEMA)
    sentinel = next(r for r in votes_tbl.to_pylist() if r["case_id"] == "1795-099")
    assert sentinel["justice"] == -99
    assert sentinel["justice_name"] == "-99"
    assert sentinel["vote_id"] == "NULL"
    assert sentinel["vote"] is None

    # Receipts-free publication into an in-memory Store.
    index = publication.publish_generation(
        build_dir / "generation",
        client=Store(),
        bucket="fixture",
        prior_index=publication.empty_index(),
        evidence_directories=(evidence_dir,),
    )
    entry = index["families"][module.FAMILY]
    assert entry["artifactDigest"] == artifact.pin.artifact_digest
    assert entry.get("etlReceipts") is None
    assert set(entry["tables"]) == {"scdb_cases.parquet", "scdb_justice_votes.parquet"}

    # Explorer metadata documents both tables cleanly.
    bundle = build_bundle(index)
    for table, expected_id in ((module.CASES_TABLE, ["case_id"]), (module.JUSTICE_VOTES_TABLE, ["case_id", "justice"])):
        meta = bundle["tables"][table]
        assert meta["metadataStatus"] == meta["sourceStatus"] == "documented"
        assert meta["recordIdentity"]["columns"] == expected_id
        assert meta["family"] == module.FAMILY
        assert [src["id"] for src in meta["sources"]] == ["scdb"]

    # publish-local-generation --dry-run --scratch-raw accepts the candidate receipts-free.
    live = tmp_path / "live-publication.v2.json"
    live.write_text(json.dumps(publication.empty_index()))
    dry_out = tmp_path / "dry-run-out"
    local_publication.main(
        [
            "--generation",
            str(build_dir / "generation"),
            "--family",
            module.FAMILY,
            "--evidence",
            str(evidence_dir),
            "--output",
            str(dry_out),
            "--dry-run",
            "--scratch-raw",
            "--live-index",
            str(live),
        ]
    )
    receipt = json.loads((dry_out / "dry-run.json").read_text())
    assert receipt["status"] == "dry_run_accepted"
    assert receipt["family"] == module.FAMILY
    assert receipt["etlReceipts"] is None

    # Local MCP connection queries joined SCDB tables cleanly.
    monkeypatch.setattr(mcp_server, "DATA_DIR", build_dir / "generation")
    with mcp_server._build_connection() as con:
        rows = con.execute(
            """
            SELECT c.case_id, c.term, v.justice_name
            FROM scdb_cases c
            JOIN scdb_justice_votes v USING (case_id)
            WHERE c.term >= 2020
            ORDER BY v.justice
            """
        ).fetchall()
        assert rows == [("2024-001", 2024, "JGRoberts"), ("2024-001", 2024, "ACBarrett")]


def test_refuses_non_hash_only_policy_duplicates_and_bad_values(tmp_path):
    scdb_dir = tmp_path / "scdb"
    paths, selection = _build_scdb_fixture_dir(scdb_dir)

    with pytest.raises(ValueError, match="policy='hash_only'"):
        pipeline.build(tmp_path / "bad-policy", scdb_dir=scdb_dir, selection=selection, evidence_policy="full")

    # Duplicate case_id fails closed.
    dup_zip = tmp_path / "dup-modern.zip"
    ed = scdb_source.EDITIONS["modern_case_centered"]
    row = _base_case_row("2024-001", 2024, "6/20/2025")
    _write_scdb_zip(dup_zip, ed.member_name, scdb_source.CASE_CENTERED_HEADERS, [row, row], encoding="utf-8")
    with pytest.raises(ValueError, match="Duplicate SCDB case_id"):
        module.build_scdb_tables({**paths, "modern_case_centered": dup_zip}, tmp_path / "dup-out")

    # Malformed date fails closed.
    bad_date_zip = tmp_path / "bad-date.zip"
    bad_row = _base_case_row("2024-002", 2024, "2025-06-20")  # ISO instead of M/D/YYYY
    _write_scdb_zip(bad_date_zip, ed.member_name, scdb_source.CASE_CENTERED_HEADERS, [bad_row], encoding="utf-8")
    with pytest.raises(ValueError, match="unsupported M/D/YYYY date"):
        module.build_scdb_tables({**paths, "modern_case_centered": bad_date_zip}, tmp_path / "date-out")

    # Malformed integer fails closed.
    bad_int_zip = tmp_path / "bad-int.zip"
    bad_int_row = dict(_base_case_row("2024-003", 2024, "6/20/2025"), majVotes="six")
    _write_scdb_zip(bad_int_zip, ed.member_name, scdb_source.CASE_CENTERED_HEADERS, [bad_int_row], encoding="utf-8")
    with pytest.raises(ValueError, match="unsupported integer"):
        module.build_scdb_tables({**paths, "modern_case_centered": bad_int_zip}, tmp_path / "int-out")

    # Duplicate (case_id, justice) fails closed.
    dup_j_zip = tmp_path / "dup-justice.zip"
    jed = scdb_source.EDITIONS["modern_justice_centered"]
    jrow = _base_justice_row("2024-001", 2024, "6/20/2025", justice="111", justice_name="JGRoberts")
    _write_scdb_zip(dup_j_zip, jed.member_name, scdb_source.JUSTICE_CENTERED_HEADERS, [jrow, jrow], encoding="utf-8")
    with pytest.raises(ValueError, match="Duplicate SCDB"):
        module.build_scdb_tables({**paths, "modern_justice_centered": dup_j_zip}, tmp_path / "dup-j-out")


def test_registration_parity_joins_and_receipts_free_invariants():
    from spicy_regs import etl_policy_registry

    expected_tables = ("scdb_cases", "scdb_justice_votes")
    installed = etl_policy_registry.installed_policies()
    for table in expected_tables:
        assert not (REPO_ROOT / "src" / "spicy_regs" / "etl_policies" / f"{table}.json").exists()
        assert table not in installed

    assert module.FAMILY in local_publication.LOCAL_FAMILIES
    assert local_publication._family_schemas(module.FAMILY) == module.SCHEMAS
    assert odcs_contracts.FAMILY_TABLES[module.FAMILY] == expected_tables
    assert odcs_contracts.FAMILY_DOMAIN_ASSIGNMENTS[module.FAMILY] == ("spicygov", ())

    explorer_sources = json.loads((REPO_ROOT / "src/spicy_regs/explorer_sources.json").read_text())
    assert explorer_sources["sources"]["scdb"]["url"].startswith("https://")
    assert explorer_sources["families"][module.FAMILY]["sources"] == ["scdb"]
    assert explorer_sources["families"][module.FAMILY]["evidence"] == "src/spicy_regs/transforms/build_scdb.py"

    cadence = freshness.FAMILY_CADENCE[module.FAMILY]
    assert (cadence.months, cadence.release_lag, cadence.grace) == (12, 270, 90)

    expected_dd_schemas = dd.expected_schemas()
    descriptions = dd.load_descriptions()
    for table, expected_id in ((module.CASES_TABLE, ["case_id"]), (module.JUSTICE_VOTES_TABLE, ["case_id", "justice"])):
        assert table in dd.TABLES
        assert table in dd.MCP_QUERYABLE
        assert table in mcp_server.TABLES
        assert expected_dd_schemas[table] == described_schema(module.SCHEMAS[table])
        entry = descriptions[table]
        assert entry["subject"] == "courts"
        assert entry["identity_columns"] == expected_id
        assert entry["coverage"].startswith("True range.")
        assert dd.coverage_prose_errors(table, entry["coverage"], str(entry["measured_on"])) == []
        assert dd.data_quality_prose_errors(table, entry["data_quality"]) == []
        assert dd.receipt_pointers(entry) == []

    joins_by_pair = {(j.child, j.child_columns, j.parent, j.parent_columns): j for j in table_joins.JOINS}
    scdb_join = joins_by_pair[("scdb_justice_votes", ("case_id",), "scdb_cases", ("case_id",))]
    assert scdb_join.kind == "unmeasured" and scdb_join.expected_cardinality == "one"

    with pytest.MonkeyPatch.context() as mp:
        from spicy_regs.sources import publication as pub
        from tests.test_generation_mcp import connection_fixture

        mp.setattr(mcp_server, "DATA_DIR", None)
        built = connection_fixture(mp, pub.empty_index(), {}, tables=expected_tables)
        mcp_server._build_connection()
        (con,) = built
        try:
            assert con.seen == []
            avail = mcp_server._available_tables(con.cursor())
            assert "scdb_cases" not in avail
            assert "scdb_justice_votes" not in avail
        finally:
            con.close()
