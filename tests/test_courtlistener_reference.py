"""Hermetic tests for the receipts-free ``courtlistener-reference`` family (2026-09-30 pin)."""

from __future__ import annotations

import bz2
from datetime import date
import hashlib
import json
from pathlib import Path

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import scripts.check_rollup_freshness as freshness
from spicy_docs.sources.courtlistener.listing import BulkObject
from spicy_regs import data_dictionary as dd
from spicy_regs import local_publication, mcp_server, odcs_contracts, table_joins
from spicy_regs.contract_types import described_schema
from spicy_regs.explorer_metadata import build_bundle
from spicy_regs.pipelines import courtlistener_reference as pipeline
from spicy_regs.pipelines.raw_releases import open_raw, raw_original
from spicy_regs.source_evidence import JOURNAL
from spicy_regs.sources import publication
from spicy_regs.transforms import build_courtlistener_reference as module
from tests.generation_fakes import Store

REPO_ROOT = Path(__file__).resolve().parents[1]

pytestmark = pytest.mark.usefixtures("ample_disk_space")


def _pg_escape_csv_line(values: list[str | None]) -> str:
    """Encode one row in PostgreSQL COPY CSV dialect (ESCAPE '\\', FORCE_QUOTE * for non-null)."""
    cells: list[str] = []
    for val in values:
        if val is None:
            cells.append("")
        else:
            escaped = val.replace("\\", "\\\\").replace('"', '\\"')
            cells.append(f'"{escaped}"')
    return ",".join(cells)


def _write_pg_bz2(path: Path, columns: tuple[str, ...], rows: list[dict[str, str | None]]) -> tuple[bytes, str]:
    header = ",".join(f'"{c}"' for c in columns)
    lines = [header]
    for row in rows:
        lines.append(_pg_escape_csv_line([row.get(col) for col in columns]))
    payload = ("\n".join(lines) + "\n").encode("utf-8")
    compressed = bz2.compress(payload)
    path.write_bytes(compressed)
    sha256 = "sha256:" + hashlib.sha256(compressed).hexdigest()
    return compressed, sha256


def _default_row(spec: module.ReferenceTableSpec, idx: int) -> dict[str, str | None]:
    row: dict[str, str | None] = {}
    for col in spec.columns:
        if col.source == "id":
            row[col.source] = "scotus" if spec.dataset == "courts" and idx == 1 else str(idx)
        elif pa.types.is_boolean(col.dtype):
            row[col.source] = "t" if idx % 2 == 1 else "f"
        elif pa.types.is_integer(col.dtype):
            row[col.source] = str(idx * 10)
        elif pa.types.is_floating(col.dtype):
            row[col.source] = f"{idx}.5"
        elif col.source in ("date_created", "date_modified"):
            row[col.source] = "2026-09-30 12:00:00+00"
        elif not col.nullable:
            row[col.source] = f"{spec.dataset}_{col.source}_{idx}"
        else:
            row[col.source] = None
    return row


def _build_fixture_pack(bulk_dir: Path, dump_date: str = "2026-09-30") -> tuple[dict[str, Path], dict]:
    """Create all 19 synthetic PostgreSQL .csv.bz2 exports + a matching selection document."""
    bulk_dir.mkdir(parents=True, exist_ok=True)
    paths: dict[str, Path] = {}
    datasets_meta: dict[str, dict] = {}

    for spec in module.TABLE_SPECS:
        rows = [_default_row(spec, 1), _default_row(spec, 2)]
        # Inject realistic raw visual review edge cases per key dataset.
        if spec.dataset == "courts":
            rows[0]["id"] = "scotus"
            rows[0]["parent_court_id"] = None
            rows[0]["notes"] = "Line one\r\nLine \"two\" with \\slash"
            rows[0]["start_date"] = "1789-09-24"
            rows[1]["id"] = "ca9"
            rows[1]["parent_court_id"] = "scotus"
            rows[1]["notes"] = ""
        elif spec.dataset == "courthouses":
            rows[0]["court_id"] = "scotus"
            rows[0]["zip_code"] = "02110"
            rows[1]["court_id"] = "ca9"
        elif spec.dataset == "people-db-people":
            rows[0]["id"] = "100"
            rows[0]["fjc_id"] = "865"  # pre-2017 legacy jid; living judge (date_dod=None)
            rows[0]["date_dob"] = "1968-04-12"
            rows[0]["date_granularity_dob"] = "%Y-%m-%d"
            rows[0]["dob_city"] = "Austin"
            rows[0]["dob_state"] = "TX"
            rows[0]["dob_country"] = "US"
            rows[0]["date_dod"] = None
            rows[0]["is_alias_of_id"] = None
            rows[1]["id"] = "200"
            rows[1]["fjc_id"] = "3979311"  # post-2017 nid stored in fjc_id; verified deceased judge
            rows[1]["date_dob"] = "1697-09-17"  # historical outlier preserved for verified deceased person
            rows[1]["date_granularity_dob"] = "%Y-%m-%d"
            rows[1]["dob_city"] = "Boston"
            rows[1]["dob_state"] = "MA"
            rows[1]["dob_country"] = "US"
            rows[1]["date_dod"] = "2018-06-15"
            rows[1]["date_granularity_dod"] = "%Y-%m-%d"
            rows[1]["is_alias_of_id"] = None
        elif spec.dataset == "people-db-schools":
            rows[0]["id"] = "10"
            rows[0]["is_alias_of_id"] = None
            rows[1]["id"] = "11"
            rows[1]["is_alias_of_id"] = "10"
        elif spec.dataset == "people-db-positions":
            rows[0]["id"] = "500"
            rows[0]["person_id"] = "100"
            rows[0]["court_id"] = "scotus"
            rows[0]["school_id"] = "10"
            rows[0]["appointer_id"] = None
            rows[0]["date_start"] = "0217-08-11"
            rows[1]["id"] = "501"
            rows[1]["person_id"] = "200"
            rows[1]["court_id"] = "ca9"
            rows[1]["appointer_id"] = "500"  # references position_id, not person_id
            rows[1]["predecessor_id"] = "100"
            rows[1]["supervisor_id"] = "100"
            rows[1]["date_termination"] = "2916-01-01"
        elif spec.dataset == "people-db-educations":
            for r in rows:
                r["person_id"] = "100"
                r["school_id"] = "10"
        elif spec.dataset in ("people-db-political-affiliations", "people-db-races"):
            for r in rows:
                r["person_id"] = "100"
        elif spec.dataset == "search_opinioncluster_panel":
            rows[0]["opinioncluster_id"] = "9001"
            rows[0]["person_id"] = "100"
            rows[1]["opinioncluster_id"] = "9001"
            rows[1]["person_id"] = "200"
        elif spec.dataset == "originating-court-information":
            rows[0]["assigned_to_id"] = "100"
            rows[0]["ordering_judge_id"] = "200"
            rows[0]["docket_number"] = "1:20-cv-001\n2:20-cv-002"
            rows[0]["date_judgment"] = "3030-11-30"
            rows[1]["assigned_to_id"] = None
        elif spec.dataset == "financial-disclosures":
            rows[0]["id"] = "700"
            rows[0]["person_id"] = "100"  # living judge -> withheld under Daniel Anderl Act
            rows[0]["report_type"] = "1"
            rows[0]["download_filepath"] = "pdf/raw/700.pdf"
            rows[0]["filepath"] = "storage/raw/700.pdf"
            rows[0]["thumbnail"] = "thumb/700.png"
            rows[0]["addendum_content_raw"] = "Living judge private addendum"
            rows[0]["addendum_redacted"] = "f"
            rows[1]["id"] = "701"
            rows[1]["person_id"] = "200"  # deceased judge -> retained, PDF paths nulled
            rows[1]["report_type"] = "-1"  # signed publisher sentinel
            rows[1]["download_filepath"] = "pdf/raw/701.pdf"
            rows[1]["filepath"] = "storage/raw/701.pdf"
            rows[1]["thumbnail"] = "thumb/701.png"
            rows[1]["addendum_content_raw"] = "Part VIII line 1\nPart VIII line 2"
            rows[1]["addendum_redacted"] = "f"
        elif spec.dataset.startswith("financial-disclosure"):
            rows[0]["financial_disclosure_id"] = "700"  # living judge -> withheld
            rows[1]["financial_disclosure_id"] = "701"  # deceased judge -> retained (redacted=f)
            if "date_raw" in spec.source_columns:
                rows[1]["date_raw"] = "2025-01-01\n2025-06-01"

        filename = f"{spec.dataset}-{dump_date}.csv.bz2"
        path = bulk_dir / filename
        compressed, sha256 = _write_pg_bz2(path, spec.source_columns, rows)
        paths[spec.dataset] = path
        datasets_meta[spec.dataset] = {
            "dataset": spec.dataset,
            "table": spec.table,
            "filename": filename,
            "url": f"https://com-courtlistener-storage.s3.amazonaws.com/bulk-data/{filename}",
            "byte_size": len(compressed),
            "etag": '"fixture-etag"',
            "sha256": sha256,
        }

    selection = {
        "family": module.FAMILY,
        "dump_date": dump_date,
        "skipped_stub_datasets": sorted(module.SKIPPED_STUB_DATASETS),
        "datasets": datasets_meta,
    }
    return paths, selection


def test_end_to_end_hash_only_receipts_free_build_and_dry_run(tmp_path, monkeypatch):
    bulk_dir = tmp_path / "bulk"
    _, selection = _build_fixture_pack(bulk_dir)

    raw_root = tmp_path / "raw"
    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(raw_root))
    build_dir = tmp_path / "build"

    artifact, evidence_dir, summary = pipeline.build(
        build_dir,
        dump_date="2026-09-30",
        bulk_dir=bulk_dir,
        selection=selection,
        archive_root=raw_root,
        piece_bytes=1 << 20,
        parse_workers=2,
        decompression_threads=2,
    )

    assert summary["family"] == module.FAMILY
    assert summary["evidence_policy"] == "hash_only"
    # 10 non-AO-10 tables x 2 rows + 9 AO-10 tables x 1 retained deceased-judge row.
    assert summary["total_rows"] == 10 * 2 + 9 * 1
    assert summary["scrubbed_living_people_dob_rows"] == 1
    assert summary["withheld_living_judge_rows"] == 9
    assert summary["blanked_redacted_rows"] == 0
    assert summary["scrubbed_pdf_path_rows"] == 1
    assert summary["scrubbed_addendum_pii_rows"] == 0
    assert len(summary["tables"]) == 19
    assert set(summary["skipped_stub_datasets"]) == module.SKIPPED_STUB_DATASETS

    # Verify hash_only: zero raw evidence blobs uploaded, every raw retention has body_retained=False.
    blobs_dir = evidence_dir / "blobs"
    assert not blobs_dir.exists() or [p for p in blobs_dir.rglob("*") if p.is_file()] == []
    journal_events = [json.loads(line) for line in (evidence_dir / JOURNAL).read_text().splitlines() if line.strip()]
    retained = [e for e in journal_events if e.get("stage") == pipeline.STAGE_EXPORT]
    assert len(retained) == 19
    assert all(e["evidence_policy"] == "hash_only" and e["body_retained"] is False for e in retained)

    # Verify raw visual edge cases survived cleanly in typed Parquet.
    courts_tbl = pq.read_table(build_dir / "generation" / "court_courts.parquet")
    assert courts_tbl.schema.equals(module.SCHEMAS["court_courts"])
    courts_rows = {r["court_id"]: r for r in courts_tbl.to_pylist()}
    assert courts_rows["scotus"]["notes"] == 'Line one\r\nLine "two" with \\slash'
    assert courts_rows["scotus"]["parent_court_id"] is None
    assert courts_rows["ca9"]["notes"] == ""

    people_rows = {r["person_id"]: r for r in pq.read_table(build_dir / "generation" / "court_people.parquet").to_pylist()}
    # Living judge 100 has DOB and birth location nulled; deceased judge 200 preserves historical DOB.
    for col in module.LIVING_PERSON_SCRUBBED_COLUMNS:
        assert people_rows["100"][col] is None
    assert people_rows["200"]["date_dob"] == "1697-09-17"
    assert people_rows["200"]["dob_city"] == "Boston"
    assert people_rows["200"]["fjc_id"] == "3979311"

    disc_rows = {
        r["financial_disclosure_id"]: r
        for r in pq.read_table(build_dir / "generation" / "court_financial_disclosures.parquet").to_pylist()
    }
    assert set(disc_rows) == {"701"}
    assert disc_rows["701"]["report_type"] == -1
    assert disc_rows["701"]["addendum_content_raw"] == "Part VIII line 1\nPart VIII line 2"
    assert disc_rows["701"]["download_filepath"] is None
    assert disc_rows["701"]["filepath"] is None
    assert disc_rows["701"]["thumbnail"] is None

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
    assert len(entry["tables"]) == 19

    # Explorer metadata documents all 19 tables cleanly.
    bundle = build_bundle(index)
    for spec in module.TABLE_SPECS:
        meta = bundle["tables"][spec.table]
        assert meta["metadataStatus"] == meta["sourceStatus"] == "documented"
        assert meta["recordIdentity"]["columns"] == [spec.primary_key]
        assert meta["family"] == module.FAMILY
        assert [src["id"] for src in meta["sources"]] == ["courts"]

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
    assert len(receipt["tables"]) == 19

    # Local MCP connection queries joined tables cleanly (only deceased judge 200 appears in AO-10).
    monkeypatch.setattr(mcp_server, "DATA_DIR", build_dir / "generation")
    with mcp_server._build_connection() as con:
        joined = con.execute(
            """
            SELECT p.person_id, pos.position_id, pos.appointer_id, d.report_type
            FROM court_people p
            JOIN court_people_positions pos ON pos.person_id = p.person_id
            JOIN court_financial_disclosures d ON d.person_id = p.person_id
            ORDER BY p.person_id
            """
        ).fetchall()
        assert joined == [("200", "501", "500", -1)]


@pytest.mark.parametrize("stub", sorted(module.SKIPPED_STUB_DATASETS))
def test_skipped_stubs_are_explicitly_refused(tmp_path, stub):
    bulk_dir = tmp_path / "bulk"
    paths, selection = _build_fixture_pack(bulk_dir)

    stub_file = bulk_dir / f"{stub}-2026-09-30.csv.bz2"
    stub_file.write_bytes(bz2.compress(b'"id"\n'))

    # Transform refuses skipped stubs.
    with pytest.raises(ValueError, match="explicitly excluded"):
        module.build_courtlistener_reference_tables({**paths, stub: stub_file}, tmp_path / "out")

    # Pipeline refuses skipped stubs in selection.
    bad_selection = {
        **selection,
        "datasets": {
            **selection["datasets"],
            stub: {
                "dataset": stub,
                "filename": stub_file.name,
                "url": f"https://com-courtlistener-storage.s3.amazonaws.com/bulk-data/{stub_file.name}",
                "byte_size": stub_file.stat().st_size,
                "sha256": "sha256:" + hashlib.sha256(stub_file.read_bytes()).hexdigest(),
            },
        },
    }
    with pytest.raises(ValueError, match="excluded stub"):
        pipeline.build(tmp_path / f"build-{stub}", bulk_dir=bulk_dir, selection=bad_selection)


def test_refuses_non_hash_only_policy_and_corrupt_csv_inputs(tmp_path):
    bulk_dir = tmp_path / "bulk"
    paths, selection = _build_fixture_pack(bulk_dir)

    with pytest.raises(ValueError, match="policy='hash_only'"):
        pipeline.build(tmp_path / "bad-policy", bulk_dir=bulk_dir, selection=selection, evidence_policy="full")

    # Duplicate primary key fails closed.
    spec = module.SPECS_BY_DATASET["courts"]
    row = _default_row(spec, 1)
    dup_path = tmp_path / "dup-courts.csv.bz2"
    _write_pg_bz2(dup_path, spec.source_columns, [row, row])
    with pytest.raises(ValueError, match="duplicate court_id"):
        module.build_reference_table(spec.dataset, dup_path, tmp_path / "dup-out")

    # Malformed boolean fails closed.
    bad_bool = dict(row, in_use="maybe")
    bad_bool_path = tmp_path / "bad-bool.csv.bz2"
    _write_pg_bz2(bad_bool_path, spec.source_columns, [bad_bool])
    with pytest.raises(ValueError, match="canonical PostgreSQL boolean"):
        module.build_reference_table(spec.dataset, bad_bool_path, tmp_path / "bool-out")

    # Malformed integer fails closed.
    bad_int = dict(row, pacer_court_id="not_an_int")
    bad_int_path = tmp_path / "bad-int.csv.bz2"
    _write_pg_bz2(bad_int_path, spec.source_columns, [bad_int])
    with pytest.raises(ValueError, match="valid BIGINT integer"):
        module.build_reference_table(spec.dataset, bad_int_path, tmp_path / "int-out")

    # Header drift fails closed.
    bad_hdr_path = tmp_path / "bad-hdr.csv.bz2"
    _write_pg_bz2(bad_hdr_path, (*spec.source_columns[:-1], "drifted_column"), [row])
    with pytest.raises(ValueError, match="header differs from expected"):
        module.build_reference_table(spec.dataset, bad_hdr_path, tmp_path / "hdr-out")

    # Reuse of existing output dir fails closed.
    existing = tmp_path / "already-exists"
    existing.mkdir()
    with pytest.raises(ValueError, match="fresh output directory"):
        pipeline.build(existing, bulk_dir=bulk_dir, selection=selection)


def test_registration_parity_joins_and_receipts_free_invariants():
    from spicy_regs import etl_policy_registry

    expected_tables = tuple(sorted(module.SCHEMAS))
    assert len(expected_tables) == 19

    # Receipts-free: no etl_policies JSON for any of the 19 tables.
    installed = etl_policy_registry.installed_policies()
    for table in expected_tables:
        assert not (REPO_ROOT / "src" / "spicy_regs" / "etl_policies" / f"{table}.json").exists()
        assert table not in installed

    # local_publication + odcs_contracts + explorer_sources + freshness cadence
    assert module.FAMILY in local_publication.LOCAL_FAMILIES
    assert local_publication._family_schemas(module.FAMILY) == module.SCHEMAS
    assert odcs_contracts.FAMILY_TABLES[module.FAMILY] == expected_tables
    assert odcs_contracts.FAMILY_DOMAIN_ASSIGNMENTS[module.FAMILY] == ("spicygov", ("SpicyEntities",))

    explorer_sources = json.loads((REPO_ROOT / "src/spicy_regs/explorer_sources.json").read_text())
    assert explorer_sources["families"][module.FAMILY]["sources"] == ["courts"]
    assert (
        explorer_sources["families"][module.FAMILY]["evidence"]
        == "src/spicy_regs/transforms/build_courtlistener_reference.py"
    )

    cadence = freshness.FAMILY_CADENCE[module.FAMILY]
    assert (cadence.months, cadence.release_lag, cadence.grace) == (3, 1, 30)

    # Dictionary + MCP parity across all 19 tables.
    expected_dd_schemas = dd.expected_schemas()
    descriptions = dd.load_descriptions()
    for spec in module.TABLE_SPECS:
        assert spec.table in dd.TABLES
        assert spec.table in dd.MCP_QUERYABLE
        assert spec.table in mcp_server.TABLES
        assert expected_dd_schemas[spec.table] == described_schema(spec.schema)
        entry = descriptions[spec.table]
        assert entry["subject"] == "courts"
        assert entry["identity_columns"] == [spec.primary_key]
        assert entry["coverage"].startswith("Not a range.")
        assert dd.coverage_prose_errors(spec.table, entry["coverage"], str(entry["measured_on"])) == []
        assert dd.data_quality_prose_errors(spec.table, entry["data_quality"]) == []
        assert dd.receipt_pointers(entry) == []

    # Cross-family FJC bridge and appointer self-FK declared cleanly.
    joins_by_pair = {(j.child, j.child_columns, j.parent, j.parent_columns): j for j in table_joins.JOINS}
    fjc_join = joins_by_pair[("court_people", ("fjc_id",), "fjc_judges", ("jid_raw",))]
    assert (fjc_join.kind, fjc_join.expected_cardinality) == ("scope", "one")
    appointer_join = joins_by_pair[
        ("court_people_positions", ("appointer_id",), "court_people_positions", ("position_id",))
    ]
    assert (appointer_join.kind, appointer_join.expected_cardinality) == ("complete", "one")

    # managed_only prevents bare legacy fallback when not in publication index.
    with pytest.MonkeyPatch.context() as mp:
        from spicy_regs.sources import publication as pub
        from tests.test_generation_mcp import connection_fixture

        mp.setattr(mcp_server, "DATA_DIR", None)
        built = connection_fixture(mp, pub.empty_index(), {}, tables=("court_people", "court_financial_disclosures"))
        mcp_server._build_connection()
        (con,) = built
        try:
            assert con.seen == []
            avail = mcp_server._available_tables(con.cursor())
            assert "court_people" not in avail
            assert "court_financial_disclosures" not in avail
        finally:
            con.close()


def test_acquire_then_build_round_trip_via_raw_archive(tmp_path, monkeypatch):
    """Mock-transport acquire() -> CentralRawArchiveStore -> build(bulk_dir=None) round-trip."""
    staging_dir = tmp_path / "served"
    paths, expected_selection = _build_fixture_pack(staging_dir)

    raw_root = tmp_path / "raw"
    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(raw_root))
    monkeypatch.delenv("COURTLISTENER_BULK_DIR", raising=False)

    payloads_by_url: dict[str, tuple[bytes, str]] = {}
    bulk_objects: list[BulkObject] = []
    for spec in module.TABLE_SPECS:
        meta = expected_selection["datasets"][spec.dataset]
        payload = paths[spec.dataset].read_bytes()
        etag = f'"{hashlib.md5(payload).hexdigest()}"'
        obj = BulkObject(
            key=f"bulk-data/{meta['filename']}",
            size=len(payload),
            last_modified="2026-09-30T12:00:00.000Z",
            etag=etag,
        )
        payloads_by_url[obj.url] = (payload, etag)
        bulk_objects.append(obj)

    def _handler(request: httpx.Request) -> httpx.Response:
        entry = payloads_by_url.get(str(request.url))
        if entry is None:
            return httpx.Response(404, content=b"not found")
        body, etag = entry
        return httpx.Response(
            200,
            content=body,
            headers={"ETag": etag, "Content-Type": "application/x-bzip2"},
        )

    acq_dir = tmp_path / "acq"
    selection = pipeline.acquire(
        acq_dir,
        dump_date=date(2026, 9, 30),
        objects=bulk_objects,
        transport=httpx.MockTransport(_handler),
    )

    assert selection["family"] == module.FAMILY
    assert selection["dump_date"] == "2026-09-30"
    assert len(selection["datasets"]) == 19
    assert set(selection["skipped_stub_datasets"]) == module.SKIPPED_STUB_DATASETS

    # Every acquired archive lives as an extensionless CAS object in CentralRawArchiveStore.
    store = open_raw(raw_root)
    for spec in module.TABLE_SPECS:
        entry = selection["datasets"][spec.dataset]
        assert entry["sha256"] == expected_selection["datasets"][spec.dataset]["sha256"]
        stored = raw_original(store, entry["sha256"], entry["byte_size"])
        assert stored.is_file()
        assert stored.suffix == ""

    build_dir = tmp_path / "build-from-raw"
    artifact, evidence_dir, summary = pipeline.build(
        build_dir,
        dump_date="2026-09-30",
        bulk_dir=None,
        selection=selection,
        archive_root=raw_root,
        piece_bytes=1 << 20,
        parse_workers=2,
        decompression_threads=2,
    )

    assert artifact.pin.artifact_digest.startswith("sha256:")
    assert summary["evidence_policy"] == "hash_only"
    assert summary["total_rows"] == 10 * 2 + 9 * 1
    assert summary["withheld_living_judge_rows"] == 9
    assert len(summary["tables"]) == 19

    blobs_dir = evidence_dir / "blobs"
    assert not blobs_dir.exists() or [p for p in blobs_dir.rglob("*") if p.is_file()] == []
    courts_rows = {
        r["court_id"]: r for r in pq.read_table(build_dir / "generation" / "court_courts.parquet").to_pylist()
    }
    assert set(courts_rows) == {"scotus", "ca9"}


def test_compressed_decompressed_ceilings_and_courts_single_piece_bound(tmp_path, monkeypatch):
    """Enforce compressed/decompressed size bounds (bz2 bomb guard) and courts single-piece bound."""
    bulk_dir = tmp_path / "bulk"
    paths, _ = _build_fixture_pack(bulk_dir)

    # 1. Oversize compressed export refused BEFORE hashing.
    courts_path = paths["courts"]
    compressed_size = courts_path.stat().st_size
    with monkeypatch.context() as mp:
        mp.setattr(module, "_file_sha256", lambda p: pytest.fail(f"must not hash oversize export {p}"))
        with pytest.raises(ValueError, match="exceeds max_compressed_bytes"):
            module.build_reference_table(
                "courts",
                courts_path,
                tmp_path / "out-comp",
                max_compressed_bytes=compressed_size - 1,
            )

    # 2. Symlink refused BEFORE hashing.
    symlink_path = tmp_path / "courts-link.csv.bz2"
    symlink_path.symlink_to(courts_path)
    with monkeypatch.context() as mp:
        mp.setattr(module, "_file_sha256", lambda p: pytest.fail(f"must not hash symlink {p}"))
        with pytest.raises(ValueError, match="regular file"):
            module.build_reference_table("courts", symlink_path, tmp_path / "out-sym")

    # 3. High-ratio bzip2 payload exceeding max_decompressed_bytes fails closed without committing Parquet.
    spec = module.SPECS_BY_DATASET["courthouses"]
    many_rows = []
    for idx in range(1, 200):
        row = _default_row(spec, idx)
        row["building_name"] = "A" * 512
        many_rows.append(row)
    bomb_path = tmp_path / "courthouses-bomb.csv.bz2"
    _write_pg_bz2(bomb_path, spec.source_columns, many_rows)
    bomb_out = tmp_path / "out-bomb"
    with pytest.raises(ValueError, match="exceeds max_decompressed_bytes"):
        module.build_reference_table(
            "courthouses",
            bomb_path,
            bomb_out,
            max_decompressed_bytes=4096,
            piece_bytes=1 << 20,
            parse_workers=2,
            decompression_threads=2,
        )
    assert not (bomb_out / spec.output).exists()

    # 4. Alphabetic primary-key `courts` table refuses piece_bytes <= decompressed size (single-piece bound).
    courts_out = tmp_path / "out-courts-split"
    with pytest.raises(ValueError, match="alphabetic primary key requires single-piece non-split decoding"):
        module.build_reference_table(
            "courts",
            courts_path,
            courts_out,
            piece_bytes=128,
            parse_workers=2,
            decompression_threads=2,
        )
    assert not (courts_out / "court_courts.parquet").exists()

    # 5. Header-only (zero-row) `courts` export reports "export contains zero data rows" before single-piece check.
    empty_courts_path = tmp_path / "courts-empty.csv.bz2"
    _write_pg_bz2(empty_courts_path, module.SPECS_BY_DATASET["courts"].source_columns, [])
    empty_courts_out = tmp_path / "out-courts-empty"
    with pytest.raises(ValueError, match="export contains zero data rows"):
        module.build_reference_table(
            "courts",
            empty_courts_path,
            empty_courts_out,
            piece_bytes=1 << 20,
            parse_workers=2,
            decompression_threads=2,
        )
    assert not (empty_courts_out / "court_courts.parquet").exists()


def test_anderl_court_people_living_dob_scrubbing_and_vital_status_fail_closed(tmp_path):
    """Fail-closed vital-status classification and living-person DOB/birth-location scrubbing."""
    spec = module.SPECS_BY_DATASET["people-db-people"]

    def _person(
        pid: str,
        *,
        date_dob: str | None = "1964-07-19",
        gran_dob: str | None = "%Y-%m-%d",
        dob_city: str | None = "Example City",
        dob_state: str | None = "VA",
        dob_country: str | None = "US",
        date_dod: str | None = None,
        gran_dod: str | None = "%Y-%m-%d",
        is_alias_of_id: str | None = None,
    ) -> dict[str, str | None]:
        row = _default_row(spec, int(pid))
        row["id"] = pid
        row["date_dob"] = date_dob
        row["date_granularity_dob"] = gran_dob
        row["dob_city"] = dob_city
        row["dob_state"] = dob_state
        row["dob_country"] = dob_country
        row["date_dod"] = date_dod
        row["date_granularity_dod"] = gran_dod
        row["is_alias_of_id"] = is_alias_of_id
        return row

    rows = [
        _person("1", date_dod=None),  # Living full DOB -> scrubbed
        _person("2", date_dob="1960-01-01", gran_dob="%Y", date_dod=None),  # Living year-only DOB -> scrubbed
        _person("3", date_dod="not-a-date"),  # Unparseable date_dod -> fail closed (living)
        _person("4", date_dod="2020-02-30"),  # Invalid calendar date -> fail closed (living)
        _person("5", date_dod="2020"),  # Non-ISO partial date_dod -> fail closed (living)
        _person("6", date_dod="2026-10-01"),  # After dump_date 2026-09-30 -> fail closed (living)
        _person("7", date_dod="2999-01-01"),  # Future sentinel -> fail closed (living)
        _person("8", date_dod="0001-01-01"),  # DB sentinel -> fail closed (living)
        _person("9", date_dod="0031-01-01"),  # Clerical 2-digit year outlier -> fail closed (living)
        _person("10", date_dod="2015-05-01", is_alias_of_id="1"),  # Alias of living person -> fail closed (living)
        _person("11", date_dod="2015-05-01", is_alias_of_id="9999"),  # Alias of missing person -> fail closed (living)
        _person("12", date_dod="2015-05-01", is_alias_of_id="13"),  # Cyclic alias -> fail closed (living)
        _person("13", date_dod="2015-05-01", is_alias_of_id="12"),  # Cyclic alias -> fail closed (living)
        _person("14", date_dob=None, gran_dob=None, dob_city=None, dob_state=None, dob_country=None, date_dod=None),  # Living already-null DOB
        _person("15", date_dob="1965-05-01", date_dod="1960-01-01"),  # dod < dob -> fail closed (living)
        _person("16", date_dob="1965-01-01", date_dod="1965-12-31"),  # dod.year == dob.year -> fail closed (living)
        _person("17", date_dob="1850-01-01", date_dod="1900-01-01", gran_dod="%Y-%m-%d"),  # Exact 1900 placeholder -> living
        _person("18", date_dob="1920-01-01", date_dod="1970-01-01", gran_dod="%Y-%m-%d"),  # Exact 1970 placeholder -> living
        _person("19", date_dob="1920-01-01", date_dod="1970-01-01", gran_dod=None),  # NULL-granularity 1970 placeholder -> living
        _person("22", date_dob="1930-01-01", date_dod="2015-05-01", is_alias_of_id="22"),  # Self-alias cycle -> living
        _person("23", date_dob="1930-01-01", date_dod="2015-05-01", is_alias_of_id="24"),  # 3-hop chain to living root 26
        _person("24", date_dob="1930-01-01", date_dod="2015-05-01", is_alias_of_id="25"),
        _person("25", date_dob="1930-01-01", date_dod="2015-05-01", is_alias_of_id="26"),
        _person("26", date_dob="1960-01-01", date_dod=None),  # Living root of 3-hop chain
        _person("27", date_dob="1930-01-01", date_dod="2026-07-01"),  # After as_of=2026-06-01 -> living
        # Verified deceased people:
        _person("20", date_dob="1930-03-14", dob_city="Chicago", dob_state="IL", date_dod="2019-08-22"),
        _person("21", date_dob="1930-03-14", dob_city="Chicago", dob_state="IL", date_dod="2019-08-22", is_alias_of_id="20"),
        _person("30", date_dob="1835-01-01", dob_city="Albany", dob_state="NY", date_dod="1900-01-01", gran_dod="%Y"),  # Partial %Y historical 1900 death preserved
        # 3-hop verified deceased alias chain (31 -> 32 -> 33 -> 34):
        _person("31", date_dob="1930-03-14", dob_city="Chicago", dob_state="IL", date_dod="2018-01-01", is_alias_of_id="32"),
        _person("32", date_dob="1930-03-14", dob_city="Chicago", dob_state="IL", date_dod="2017-01-01", is_alias_of_id="33"),
        _person("33", date_dob="1930-03-14", dob_city="Chicago", dob_state="IL", date_dod="2019-01-01", is_alias_of_id="34"),
        _person("34", date_dob="1930-03-14", dob_city="Chicago", dob_state="IL", date_dod="2016-01-01"),
    ]

    people_path = tmp_path / "people-db-people-2026-09-30.csv.bz2"
    _write_pg_bz2(people_path, spec.source_columns, rows)

    out_path, stats = module.build_reference_table(
        "people-db-people",
        people_path,
        tmp_path / "out",
        dump_date="2026-09-30",
        as_of=date(2026, 6, 1),
        piece_bytes=1 << 20,
        parse_workers=2,
        decompression_threads=2,
    )

    living_ids = [
        "1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "11", "12", "13", "14",
        "15", "16", "17", "18", "19", "22", "23", "24", "25", "26", "27",
    ]
    deceased_ids = ["20", "21", "30", "31", "32", "33", "34"]
    assert stats["rows"] == len(rows)
    assert stats["deceased_people_rows"] == len(deceased_ids)
    assert stats["living_people_rows"] == len(living_ids)
    assert stats["scrubbed_living_people_dob_rows"] == len(living_ids) - 1  # person 14 already had all-NULL birth columns

    written = {r["person_id"]: r for r in pq.read_table(out_path).to_pylist()}
    for living_id in living_ids:
        for col in module.LIVING_PERSON_SCRUBBED_COLUMNS:
            assert written[living_id][col] is None, f"living person {living_id} leaked {col}"
    for deceased_id in ("20", "21", "31", "32", "33", "34"):
        assert written[deceased_id]["date_dob"] == "1930-03-14"
        assert written[deceased_id]["date_granularity_dob"] == "%Y-%m-%d"
        assert written[deceased_id]["dob_city"] == "Chicago"
        assert written[deceased_id]["dob_state"] == "IL"
        assert written[deceased_id]["dob_country"] == "US"
    assert written["30"]["date_dob"] == "1835-01-01"
    assert written["30"]["dob_city"] == "Albany"

    # Verify min dod_year along 3-hop chain on raw vital rows:
    raw_dod_years = module._classify_deceased_people(
        [
            (str(r["id"]), r["date_dob"], r["date_dod"], r["date_granularity_dod"], r["is_alias_of_id"])
            for r in rows
            if r["id"] is not None
        ],
        cutoff=date(2026, 6, 1),
    )
    assert set(raw_dod_years) == set(deceased_ids)
    assert raw_dod_years["31"] == 2016
    assert raw_dod_years["32"] == 2016
    assert raw_dod_years["33"] == 2016
    assert raw_dod_years["34"] == 2016
    assert raw_dod_years["30"] == 1900


def test_anderl_ao10_parent_and_all_8_children_withholding_and_redacted_blanking(tmp_path):
    """All 9 AO-10 tables withhold living/unknown judges, null PDF paths, scrub addenda, and blank redacted=TRUE rows."""
    bulk_dir = tmp_path / "bulk"
    bulk_dir.mkdir()
    inputs: dict[str, Path] = {}

    # 1. People: 100 (living), 200 (verified deceased), 300 (future date_dod -> living).
    p_spec = module.SPECS_BY_DATASET["people-db-people"]
    p_rows = [_default_row(p_spec, i) for i in (1, 2, 3)]
    p_rows[0]["id"], p_rows[0]["date_dod"], p_rows[0]["date_dob"] = "100", None, "1972-11-05"
    p_rows[1]["id"], p_rows[1]["date_dod"], p_rows[1]["date_dob"] = "200", "2020-04-10", "1938-02-11"
    p_rows[2]["id"], p_rows[2]["date_dod"], p_rows[2]["date_dob"] = "300", "2099-01-01", "1975-09-09"
    p_path = bulk_dir / "people-db-people-2026-09-30.csv.bz2"
    _write_pg_bz2(p_path, p_spec.source_columns, p_rows)
    inputs["people-db-people"] = p_path

    # 2. Financial disclosures:
    #    - 700: living judge 100 -> WITHHELD
    #    - 701: future-dod judge 300 -> WITHHELD
    #    - 702: unknown person_id 999 -> WITHHELD
    #    - 703: deceased judge 200, addendum_redacted=t -> RETAINED, PDF paths NULL, addendum_content_raw NULL
    #    - 704: deceased judge 200, addendum_redacted=f -> RETAINED, PDF paths NULL, contact/address PII redacted
    fd_spec = module.SPECS_BY_DATASET["financial-disclosures"]
    fd_rows = [_default_row(fd_spec, i) for i in range(1, 6)]
    for row, did, pid, redacted_flag, addendum in (
        (fd_rows[0], "700", "100", "f", "Spouse employer and home 456 Maple Ave"),
        (fd_rows[1], "701", "300", "f", "Future date_dod must fail closed"),
        (fd_rows[2], "702", "999", "f", "Unknown person must fail closed"),
        (fd_rows[3], "703", "200", "t", "UNBLANKED SECRET REDACTED ADDENDUM TEXT"),
        (
            fd_rows[4],
            "704",
            "200",
            "f",
            "Note: Historical trust update. Contact 555-234-5678, spouse@example-firm.org, "
            "personal@gmail.com, SSN 123-45-6789, 1234 Oak Street, Apt 2B.",
        ),
    ):
        row["id"] = did
        row["person_id"] = pid
        row["download_filepath"] = f"pdf/raw/{did}.pdf"
        row["filepath"] = f"storage/raw/{did}.pdf"
        row["thumbnail"] = f"thumb/{did}.png"
        row["addendum_redacted"] = redacted_flag
        row["addendum_content_raw"] = addendum
    fd_path = bulk_dir / "financial-disclosures-2026-09-30.csv.bz2"
    _write_pg_bz2(fd_path, fd_spec.source_columns, fd_rows)
    inputs["financial-disclosures"] = fd_path

    # 3. All 8 AO-10 child tables: each has
    #    - row 1 -> living disclosure 700 (WITHHELD)
    #    - row 2 -> orphan disclosure 9999 (WITHHELD)
    #    - row 3 -> deceased disclosure 703 with redacted=t and ALL non-key fields populated (RETAINED & BLANKED)
    #    - row 4 -> deceased disclosure 704 with redacted=f and ALL non-key fields populated (RETAINED INTACT)
    for ds in sorted(module.AO10_CHILD_DATASETS):
        c_spec = module.SPECS_BY_DATASET[ds]
        blanked_sources = {col.source for col in module._ao10_child_blanked_columns(c_spec)}
        c_rows: list[dict[str, str | None]] = []
        for idx, (fd_id, is_redacted) in enumerate(
            [("700", "f"), ("9999", "f"), ("703", "t"), ("704", "f")], start=1
        ):
            row = _default_row(c_spec, idx)
            row["id"] = str(idx)
            row["financial_disclosure_id"] = fd_id
            row["redacted"] = is_redacted
            for col in c_spec.columns:
                if col.source in blanked_sources and row.get(col.source) is None:
                    if pa.types.is_boolean(col.dtype):
                        row[col.source] = "t"
                    elif pa.types.is_integer(col.dtype):
                        row[col.source] = "42"
                    elif pa.types.is_floating(col.dtype):
                        row[col.source] = "12.5"
                    else:
                        row[col.source] = f"sensitive_{ds}_{col.name}_{idx}"
            c_rows.append(row)
        c_path = bulk_dir / f"{ds}-2026-09-30.csv.bz2"
        _write_pg_bz2(c_path, c_spec.source_columns, c_rows)
        inputs[ds] = c_path

    out_dir = tmp_path / "out"
    selected = [module.PEOPLE_DATASET, module.AO10_PARENT_DATASET, *sorted(module.AO10_CHILD_DATASETS)]
    paths, stats_by_table = module.build_courtlistener_reference_tables(
        inputs,
        out_dir,
        dump_date="2026-09-30",
        datasets=selected,
        piece_bytes=1 << 20,
        parse_workers=2,
        decompression_threads=2,
    )
    assert len(paths) == 10

    # Verify parent court_financial_disclosures.
    fd_stats = stats_by_table["court_financial_disclosures"]
    assert fd_stats["raw_rows"] == 5
    assert fd_stats["rows"] == 2
    assert fd_stats["withheld_living_judge_rows"] == 3
    assert fd_stats["blanked_redacted_rows"] == 1
    assert fd_stats["scrubbed_pdf_path_rows"] == 2
    assert fd_stats["scrubbed_addendum_pii_rows"] == 1

    fd_tbl = pq.read_table(out_dir / "court_financial_disclosures.parquet")
    assert fd_tbl.schema.equals(module.SCHEMAS["court_financial_disclosures"])
    fd_written = {r["financial_disclosure_id"]: r for r in fd_tbl.to_pylist()}
    assert set(fd_written) == {"703", "704"}
    for r in fd_written.values():
        assert r["download_filepath"] is None
        assert r["filepath"] is None
        assert r["thumbnail"] is None
    assert fd_written["703"]["addendum_redacted"] is True
    assert fd_written["703"]["addendum_content_raw"] is None
    cleaned_addendum = fd_written["704"]["addendum_content_raw"]
    assert cleaned_addendum is not None
    assert "Historical trust update." in cleaned_addendum
    for leaked_token in ("555-234-5678", "spouse@example-firm.org", "personal@gmail.com", "123-45-6789", "1234 Oak Street"):
        assert leaked_token not in cleaned_addendum

    # Verify every one of the 8 AO-10 child tables.
    for ds in sorted(module.AO10_CHILD_DATASETS):
        c_spec = module.SPECS_BY_DATASET[ds]
        c_stats = stats_by_table[c_spec.table]
        assert c_stats["raw_rows"] == 4
        assert c_stats["rows"] == 2
        assert c_stats["withheld_living_judge_rows"] == 2
        assert c_stats["blanked_redacted_rows"] == 1

        c_tbl = pq.read_table(out_dir / c_spec.output)
        assert c_tbl.schema.equals(c_spec.schema)
        c_written = {r[c_spec.primary_key]: r for r in c_tbl.to_pylist()}
        assert set(c_written) == {"3", "4"}

        # Row 3 (redacted=True): ALL non-key fields strictly NULL; structural keys intact.
        red_row = c_written["3"]
        assert red_row["redacted"] is True
        assert red_row["financial_disclosure_id"] == "703"
        assert red_row["date_created"] is not None
        assert red_row["date_modified"] is not None
        for blanked_col in module._ao10_child_blanked_columns(c_spec):
            assert red_row[blanked_col.name] is None, f"{c_spec.table} leaked {blanked_col.name} on redacted=TRUE"

        # Row 4 (redacted=False): deceased judge non-redacted fields preserved.
        pub_row = c_written["4"]
        assert pub_row["redacted"] is False
        assert pub_row["financial_disclosure_id"] == "704"
        for blanked_col in module._ao10_child_blanked_columns(c_spec):
            assert pub_row[blanked_col.name] is not None


def test_anderl_fail_closed_missing_dependencies_ordering_and_zero_row_all_living(tmp_path):
    """Fail closed when court_people or parent disclosures are missing, reorder safely, and allow 0-row all-living AO-10."""
    bulk_dir = tmp_path / "bulk"
    paths, _ = _build_fixture_pack(bulk_dir)

    # 1. Refuses AO-10 build when people-db-people is omitted.
    with pytest.raises(ValueError, match="requires 'people-db-people'"):
        module.build_courtlistener_reference_tables(
            {"financial-disclosures": paths["financial-disclosures"]},
            tmp_path / "no-people",
            datasets=["financial-disclosures"],
        )

    # 2. Refuses AO-10 child build when financial-disclosures is omitted.
    with pytest.raises(ValueError, match="requires 'financial-disclosures'"):
        module.build_courtlistener_reference_tables(
            {
                "people-db-people": paths["people-db-people"],
                "financial-disclosure-investments": paths["financial-disclosure-investments"],
            },
            tmp_path / "no-parent",
            datasets=["people-db-people", "financial-disclosure-investments"],
        )

    # 3. Direct build_reference_table calls on AO-10 tables fail closed without vital-status/parent sets.
    with pytest.raises(ValueError, match="requires deceased_person_ids"):
        module.build_reference_table("financial-disclosures", paths["financial-disclosures"], tmp_path / "direct-fd")
    with pytest.raises(ValueError, match="requires retained_disclosure_ids"):
        module.build_reference_table(
            "financial-disclosure-investments",
            paths["financial-disclosure-investments"],
            tmp_path / "direct-inv",
        )

    # 4. Reversed dataset order still builds people -> disclosures -> child cleanly and preserves returned path order.
    reversed_order = ["financial-disclosures-spousal-income", "financial-disclosures", "people-db-people"]
    built_paths, _ = module.build_courtlistener_reference_tables(
        {ds: paths[ds] for ds in reversed_order},
        tmp_path / "reversed",
        datasets=reversed_order,
        piece_bytes=1 << 20,
        parse_workers=2,
        decompression_threads=2,
    )
    assert [p.name for p in built_paths] == [
        "court_financial_disclosure_spousal_income.parquet",
        "court_financial_disclosures.parquet",
        "court_people.parquet",
    ]

    # 5. All-living court_people produces valid 0-row Parquet files with exact schemas across AO-10 tables.
    p_spec = module.SPECS_BY_DATASET["people-db-people"]
    all_living_rows = [_default_row(p_spec, 1), _default_row(p_spec, 2)]
    all_living_rows[0]["id"], all_living_rows[0]["date_dod"] = "100", None
    all_living_rows[1]["id"], all_living_rows[1]["date_dod"] = "200", None
    living_people_path = tmp_path / "all-living-people.csv.bz2"
    _write_pg_bz2(living_people_path, p_spec.source_columns, all_living_rows)

    all_living_inputs = {**paths, "people-db-people": living_people_path}
    zero_dir = tmp_path / "all-living-out"
    _, zero_stats = module.build_courtlistener_reference_tables(
        all_living_inputs,
        zero_dir,
        piece_bytes=1 << 20,
        parse_workers=2,
        decompression_threads=2,
    )
    for ds in module.AO10_DATASETS:
        spec = module.SPECS_BY_DATASET[ds]
        assert zero_stats[spec.table]["rows"] == 0
        assert zero_stats[spec.table]["withheld_living_judge_rows"] == 2
        tbl = pq.read_table(zero_dir / spec.output)
        assert tbl.num_rows == 0
        assert tbl.schema.equals(spec.schema)


def test_anderl_single_pass_no_reclassification_and_post_mortem_filing_year_guard(tmp_path):
    """Single-pass vital-status propagation prevents dod<=dob reclassification and enforces filing year <= dod.year + 1."""
    bulk_dir = tmp_path / "bulk"
    bulk_dir.mkdir()
    inputs: dict[str, Path] = {}

    p_spec = module.SPECS_BY_DATASET["people-db-people"]
    p_rows = [_default_row(p_spec, 1), _default_row(p_spec, 2)]
    # Person 50 has impossible dod < dob: scrubbed in court_people AND must stay LIVING for AO-10 (no 2-pass leak!).
    p_rows[0]["id"] = "50"
    p_rows[0]["date_dob"] = "1970-05-01"
    p_rows[0]["date_dod"] = "1960-01-01"
    p_rows[0]["date_granularity_dod"] = "%Y-%m-%d"
    # Person 60 is verified deceased in 2010: filings for 2010 and 2011 allowed, 2012+ withheld.
    p_rows[1]["id"] = "60"
    p_rows[1]["date_dob"] = "1930-01-01"
    p_rows[1]["date_dod"] = "2010-06-01"
    p_rows[1]["date_granularity_dod"] = "%Y-%m-%d"
    p_path = bulk_dir / "people-db-people-2026-09-30.csv.bz2"
    _write_pg_bz2(p_path, p_spec.source_columns, p_rows)
    inputs["people-db-people"] = p_path

    fd_spec = module.SPECS_BY_DATASET["financial-disclosures"]
    fd_rows = [_default_row(fd_spec, i) for i in range(1, 5)]
    for row, did, pid, year in (
        (fd_rows[0], "950", "50", "1959"),  # dod < dob person -> WITHHELD
        (fd_rows[1], "960", "60", "2010"),  # dod year -> RETAINED
        (fd_rows[2], "961", "60", "2011"),  # dod year + 1 (final estate filing) -> RETAINED
        (fd_rows[3], "962", "60", "2012"),  # dod year + 2 (impossible post-mortem filing) -> WITHHELD
    ):
        row["id"] = did
        row["person_id"] = pid
        row["year"] = year
        row["addendum_redacted"] = "f"
        row["addendum_content_raw"] = None
    fd_path = bulk_dir / "financial-disclosures-2026-09-30.csv.bz2"
    _write_pg_bz2(fd_path, fd_spec.source_columns, fd_rows)
    inputs["financial-disclosures"] = fd_path

    debt_spec = module.SPECS_BY_DATASET["financial-disclosures-debts"]
    debt_rows = [_default_row(debt_spec, i) for i in range(1, 5)]
    for debt_id, did in (("1", "950"), ("2", "960"), ("3", "961"), ("4", "962")):
        idx = int(debt_id) - 1
        debt_rows[idx]["id"] = debt_id
        debt_rows[idx]["financial_disclosure_id"] = did
        debt_rows[idx]["redacted"] = "f"
        debt_rows[idx]["creditor_name"] = f"Bank {did}"
    debt_path = bulk_dir / "financial-disclosures-debts-2026-09-30.csv.bz2"
    _write_pg_bz2(debt_path, debt_spec.source_columns, debt_rows)
    inputs["financial-disclosures-debts"] = debt_path

    out_dir = tmp_path / "out"
    _, stats = module.build_courtlistener_reference_tables(
        inputs,
        out_dir,
        dump_date="2026-09-30",
        as_of=date(2026, 9, 30),
        datasets=["people-db-people", "financial-disclosures", "financial-disclosures-debts"],
        piece_bytes=1 << 20,
        parse_workers=2,
        decompression_threads=2,
    )

    assert stats["court_people"]["deceased_people_rows"] == 1
    assert stats["court_people"]["living_people_rows"] == 1
    fd_written = {
        r["financial_disclosure_id"]: r
        for r in pq.read_table(out_dir / "court_financial_disclosures.parquet").to_pylist()
    }
    assert set(fd_written) == {"960", "961"}
    assert stats["court_financial_disclosures"]["withheld_living_judge_rows"] == 2

    debt_written = {
        r["debt_id"]: r for r in pq.read_table(out_dir / "court_financial_disclosure_debts.parquet").to_pylist()
    }
    assert set(debt_written) == {"2", "3"}
    assert stats["court_financial_disclosure_debts"]["withheld_living_judge_rows"] == 2


def test_anderl_alias_min_dod_year_is_order_independent_and_isolated():
    """Child aliases with earlier date_dod never pollute canonical root or sibling alias dod_year regardless of row order."""
    root_row = ("root", "1930-01-01", "2020-05-01", "%Y-%m-%d", None)
    earlier_child = ("child_early", "1930-01-01", "2010-05-01", "%Y-%m-%d", "root")
    sibling_child = ("child_sibling", "1930-01-01", "2021-05-01", "%Y-%m-%d", "root")
    cutoff = date(2026, 9, 30)

    expected = {"root": 2020, "child_early": 2010, "child_sibling": 2020}
    assert module._classify_deceased_people([earlier_child, root_row, sibling_child], cutoff=cutoff) == expected
    assert module._classify_deceased_people([root_row, earlier_child, sibling_child], cutoff=cutoff) == expected
    assert module._classify_deceased_people([sibling_child, earlier_child, root_row], cutoff=cutoff) == expected


def test_anderl_long_ocr_email_and_scrub_disclosure_addendum_direct_flags():
    """Long >64-char OCR emails and %40-encoded emails are redacted in linear O(N) time, and NULL/True flags fail closed."""
    import time

    long_ocr = (
        "See note part-viii-"
        + ("a" * 80)
        + "-judge@gmail.com, dept-x-"
        + ("b" * 70)
        + ".user@example.org, and encoded%40example.net plus first.last%40court-firm.org."
    )
    cleaned = module._scrub_public_addendum_text(long_ocr)
    assert cleaned is not None
    for leaked in ("@gmail.com", "@example.org", "%40example.net", "%40court-firm.org"):
        assert leaked not in cleaned
    assert "See note " in cleaned

    # Pathological non-matching inputs must finish in linear time (no O(N^2) ReDoS backtracking).
    t0 = time.perf_counter()
    pathological_a = ("a" * 10_000) + "@x"
    pathological_b = ("%40" * 2_000) + "1"
    assert module._scrub_public_addendum_text(pathological_a) == pathological_a
    assert module._scrub_public_addendum_text(pathological_b) == pathological_b
    assert (time.perf_counter() - t0) < 0.5

    sample = pa.table(
        {
            "financial_disclosure_id": pa.array(["1", "2", "3"], type=pa.string()),
            "addendum_redacted": pa.array([True, None, False], type=pa.bool_()),
            "addendum_content_raw": pa.array(
                ["UNBLANKED TRUE", "UNBLANKED NULL", "Clean historical note"], type=pa.string()
            ),
        }
    )
    scrubbed, changed = module._scrub_disclosure_addendum_table(sample)
    assert changed == 2
    assert scrubbed.column("addendum_content_raw").to_pylist() == [None, None, "Clean historical note"]


def test_anderl_verify_privacy_invariants_planted_negative_controls(tmp_path):
    """Planted negative controls prove _verify_privacy_invariants rejects every tampered privacy violation."""
    spill = tmp_path / "spill"
    spill.mkdir()

    def _write_tampered(spec: module.ReferenceTableSpec, row_overrides: dict[str, object], name: str) -> Path:
        cols: dict[str, list[object]] = {}
        for field in spec.schema:
            if field.name in row_overrides:
                cols[field.name] = [row_overrides[field.name]]
            elif field.name == spec.primary_key:
                cols[field.name] = ["1"]
            elif field.name in ("date_created", "date_modified", "dump_date", "source_sha256"):
                cols[field.name] = ["2026-09-30"]
            elif pa.types.is_boolean(field.type):
                cols[field.name] = [False]
            elif pa.types.is_integer(field.type):
                cols[field.name] = [2015]
            elif pa.types.is_floating(field.type):
                cols[field.name] = [0.0]
            else:
                cols[field.name] = [None]
        path = tmp_path / f"{name}.parquet"
        pq.write_table(pa.table(cols, schema=spec.schema), path)
        return path

    # 1. Living person with non-null date_dob / dob_city.
    p_spec = module.SPECS_BY_DATASET["people-db-people"]
    bad_people = _write_tampered(p_spec, {"person_id": "100", "date_dob": "1968-01-01"}, "bad_people_dob")
    with pytest.raises(ValueError, match="still contain non-null birth date or birth location"):
        module._verify_privacy_invariants(bad_people, p_spec, temp_dir=spill, deceased_person_ids=frozenset({"200"}))

    # 2a. Living/unknown-person AO-10 disclosure row.
    fd_spec = module.SPECS_BY_DATASET["financial-disclosures"]
    bad_fd_living = _write_tampered(
        fd_spec, {"financial_disclosure_id": "700", "person_id": "100", "year": 2015, "addendum_redacted": False}, "bad_fd_living"
    )
    with pytest.raises(ValueError, match="living/protected or post-mortem-year judge row"):
        module._verify_privacy_invariants(
            bad_fd_living, fd_spec, temp_dir=spill, deceased_person_ids=frozenset({"200"}), deceased_dod_years={"200": 2018}
        )

    # 2b. Post-mortem filing year > dod_year + 1 AND NULL year (3VL guard).
    for label, bad_year in (("post_mortem", 2020), ("null", None)):
        bad_fd_year = _write_tampered(
            fd_spec,
            {"financial_disclosure_id": "701", "person_id": "200", "year": bad_year, "addendum_redacted": False},
            f"bad_fd_year_{label}",
        )
        with pytest.raises(ValueError, match="living/protected or post-mortem-year judge row"):
            module._verify_privacy_invariants(
                bad_fd_year, fd_spec, temp_dir=spill, deceased_person_ids=frozenset({"200"}), deceased_dod_years={"200": 2018}
            )

    # 2c. Orphan child row referencing withheld disclosure.
    inv_spec = module.SPECS_BY_DATASET["financial-disclosure-investments"]
    bad_child_orphan = _write_tampered(
        inv_spec, {"investment_id": "1", "financial_disclosure_id": "700", "redacted": False}, "bad_child_orphan"
    )
    with pytest.raises(ValueError, match="reference withheld/unknown disclosures"):
        module._verify_privacy_invariants(
            bad_child_orphan, inv_spec, temp_dir=spill, retained_disclosure_ids=frozenset({"701"})
        )

    # 3. Exposed raw PDF/thumbnail path fields.
    for path_col in module.AO10_PARENT_NULLED_PATH_COLUMNS:
        bad_fd_path = _write_tampered(
            fd_spec,
            {"financial_disclosure_id": "701", "person_id": "200", "year": 2018, "addendum_redacted": False, path_col: "raw/701.pdf"},
            f"bad_fd_{path_col}",
        )
        with pytest.raises(ValueError, match="expose raw PDF/thumbnail paths"):
            module._verify_privacy_invariants(
                bad_fd_path, fd_spec, temp_dir=spill, deceased_person_ids=frozenset({"200"}), deceased_dod_years={"200": 2018}
            )

    # 4. Unblanked addendum_redacted=True AND addendum_redacted=None (3VL NULL-flag bypass guard).
    for flag_label, flag_val in (("true", True), ("null", None)):
        bad_fd_red = _write_tampered(
            fd_spec,
            {
                "financial_disclosure_id": "701",
                "person_id": "200",
                "year": 2018,
                "addendum_redacted": flag_val,
                "addendum_content_raw": "LEAKED REDACTED ADDENDUM",
            },
            f"bad_fd_red_{flag_label}",
        )
        with pytest.raises(ValueError, match="redacted/NULL-flag addendum row"):
            module._verify_privacy_invariants(
                bad_fd_red, fd_spec, temp_dir=spill, deceased_person_ids=frozenset({"200"}), deceased_dod_years={"200": 2018}
            )

    # 5. Unblanked child redacted=True AND redacted=None (3VL NULL-flag bypass guard).
    for flag_label, flag_val in (("true", True), ("null", None)):
        bad_child_red = _write_tampered(
            inv_spec,
            {
                "investment_id": "1",
                "financial_disclosure_id": "701",
                "redacted": flag_val,
                "description": "LEAKED REDACTED INVESTMENT",
                "page_number": None,
                "has_inferred_values": None,
            },
            f"bad_child_red_{flag_label}",
        )
        with pytest.raises(ValueError, match="redacted/NULL-flag row"):
            module._verify_privacy_invariants(
                bad_child_red, inv_spec, temp_dir=spill, retained_disclosure_ids=frozenset({"701"})
            )

    # 6. Residual email or SSN in retained addendum_content_raw.
    for label, leaked_text in (
        ("email", "Note: contact judge@example.org"),
        ("long_ocr_email", "part-viii-" + ("x" * 80) + "-judge@gmail.com"),
        ("ssn", "Note: identifier 123-45-6789"),
    ):
        bad_fd_pii = _write_tampered(
            fd_spec,
            {
                "financial_disclosure_id": "701",
                "person_id": "200",
                "year": 2018,
                "addendum_redacted": False,
                "addendum_content_raw": leaked_text,
            },
            f"bad_fd_pii_{label}",
        )
        with pytest.raises(ValueError, match="residual email or SSN patterns"):
            module._verify_privacy_invariants(
                bad_fd_pii, fd_spec, temp_dir=spill, deceased_person_ids=frozenset({"200"}), deceased_dod_years={"200": 2018}
            )


def test_courtlistener_reference_shrunken_ao10_replacement_requires_allow_shrink_table(tmp_path, monkeypatch):
    """Replacing a larger pre-Anderl courtlistener-reference generation requires explicit --allow-shrink-table flags."""
    bulk_dir = tmp_path / "bulk"
    _, selection = _build_fixture_pack(bulk_dir)

    raw_root = tmp_path / "raw"
    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(raw_root))
    build_dir = tmp_path / "build"
    _, evidence_dir, _ = pipeline.build(
        build_dir,
        dump_date="2026-09-30",
        bulk_dir=bulk_dir,
        selection=selection,
        archive_root=raw_root,
        piece_bytes=1 << 20,
        parse_workers=2,
        decompression_threads=2,
    )

    # Seed a populated prior live index where all 9 AO-10 tables were 10x larger (pre-Anderl live state).
    prior_index = publication.publish_generation(
        build_dir / "generation",
        client=Store(),
        bucket="fixture",
        prior_index=publication.empty_index(),
        evidence_directories=(evidence_dir,),
    )
    prior_tables = prior_index["families"][module.FAMILY]["tables"]
    ao10_keys = sorted(f"{module.SPECS_BY_DATASET[ds].table}.parquet" for ds in module.AO10_DATASETS)
    for key in ao10_keys:
        prior_tables[key]["byteSize"] = prior_tables[key]["byteSize"] * 10
        prior_tables[key]["rows"] = prior_tables[key]["rows"] * 10
    prior_index["families"][module.FAMILY]["artifactDigest"] = "sha256:" + ("a" * 64)
    prior_index["families"][module.FAMILY]["prefix"] = f"generations/{module.FAMILY}/" + ("a" * 64)

    live = tmp_path / "live-pre-anderl.v2.json"
    live.write_text(json.dumps(prior_index))

    base_args = [
        "--generation",
        str(build_dir / "generation"),
        "--family",
        module.FAMILY,
        "--evidence",
        str(evidence_dir),
        "--dry-run",
        "--scratch-raw",
        "--live-index",
        str(live),
    ]

    # Without --allow-shrink-table, replacing the populated prior index fails closed.
    with pytest.raises(RuntimeError, match="Refusing to upload court_financial_disclosure"):
        local_publication.main([*base_args, "--output", str(tmp_path / "dry-refused")])
    assert not (tmp_path / "dry-refused").exists()

    # With explicit repeatable --allow-shrink-table flags for all 9 AO-10 tables, dry-run accepts and records them.
    shrink_flags: list[str] = []
    for key in ao10_keys:
        shrink_flags.extend(["--allow-shrink-table", key])
    dry_ok = tmp_path / "dry-allowed"
    local_publication.main([*base_args, *shrink_flags, "--output", str(dry_ok)])
    receipt = json.loads((dry_ok / "dry-run.json").read_text())
    assert receipt["status"] == "dry_run_accepted"
    assert receipt["allowed_shrink_tables"] == ao10_keys
