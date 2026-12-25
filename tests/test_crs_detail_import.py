"""The hand-run CRS detail import: built from the published table, and publishable only while that table is live."""

from contextlib import contextmanager
import hashlib
import json

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs import local_publication
from spicy_regs.generations import build_generation
from spicy_regs.pipelines import crs_detail_import as pipeline
from spicy_regs.source_evidence import CaptureEvidence
from spicy_regs.sources import publication
from spicy_regs.transforms.build_crs_reports import _shape
from spicy_regs.transforms.government_source_shapes import SUBJECT_SCHEMAS, map_subject
from tests.test_crs_report_detail import DETAIL, LIST
from tests.test_source_evidence import Store

CURSOR = "2026-12-25T17:34:27+00:00"
REPORTS = [f"R{number}" for number in range(1, 104)]  # More than one origin-bounded detail pass admits.


def publish(tmp_path, store, name, titles, *, cursor=None, prior=None):
    """Publish a list-only CRS table to ``store``; returns the index bytes and the table."""
    table = tmp_path / f"{name}-source" / "crs_reports.parquet"
    table.parent.mkdir()
    rows = [map_subject("crs_reports", _shape({**LIST, "id": report, "title": title})) for report, title in titles]
    pq.write_table(pa.Table.from_pylist(rows, schema=SUBJECT_SCHEMAS["crs_reports"]), table)
    evidence = CaptureEvidence(tmp_path / f"{name}-build", pipeline.FAMILY)
    if prior:
        evidence.inherit(prior, public_url="https://test.invalid")
    evidence.event("crs-discovery", cursor=cursor)
    generation = tmp_path / f"{name}-generation"
    build_generation(generation, family=pipeline.FAMILY, files=[table], expected_keys=[table.name],
                     inputs=evidence.inputs(), read_snapshot=prior)
    evidence.finish()
    publication.publish_generation(generation, client=store, bucket="test",
                                   prior_index=prior or publication.empty_index(),
                                   evidence_directories=(evidence.artifact_dir,))
    path = tmp_path / f"{name}-index.json"
    path.write_bytes(store.objects[publication.INDEX_V2_KEY])
    return path, table


@pytest.fixture
def live(tmp_path, monkeypatch):
    """The published table, the retained details of every report it lists, and the public files they are read from."""
    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(tmp_path / "raw"))
    store = Store()

    @contextmanager
    def stream(method, url, **kwargs):
        key = url.removeprefix("https://test.invalid/")
        status, content = (200, store.objects[key]) if key in store.objects else (404, b"")
        yield httpx.Response(status, content=content, request=httpx.Request(method, url))

    monkeypatch.setattr(publication.httpx, "stream", stream)
    index, table = publish(tmp_path, store, "live", [(report, LIST["title"]) for report in REPORTS], cursor=CURSOR)
    selection = []
    for report in REPORTS:
        body = json.dumps({"CRSReport": {**DETAIL, "id": report, "currentVersion": 5}}).encode()
        digest = hashlib.sha256(body).hexdigest()
        path = tmp_path / "raw/objects/sha256" / digest[:2] / digest
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(body)
        selection.append({"report_id": report, "sha256": "sha256:" + digest, "byte_size": len(body)})
    (tmp_path / "details.json").write_text(json.dumps(selection))
    return store, index, table, selection


def run(tmp_path, index, table, name="build"):
    pipeline.main(["--selection", str(tmp_path / "details.json"), "--read-index", str(index), "--prior-table", str(table),
                   "--public-url", "https://test.invalid", "--output-dir", str(tmp_path / name)])
    [evidence] = (tmp_path / name / "source-evidence").glob("*/artifact")
    return tmp_path / name / "generation", evidence


def dry_run(tmp_path, name, generation, evidence, index):
    local_publication.main(["--family", "crs-reports", "--generation", str(generation), "--evidence", str(evidence),
                            "--dry-run", "--scratch-raw", "--live-index", str(index), "--output", str(tmp_path / name)])
    return json.loads((tmp_path / name / "dry-run.json").read_text())


def test_every_detail_is_added_and_the_next_list_refresh_resumes_from_the_live_cursor(tmp_path, live):
    _, index, table, selection = live
    generation, evidence = run(tmp_path, index, table)
    rows = pq.read_table(generation / "crs_reports.parquet").to_pylist()
    assert {(row["version"], row["detail_version"], row["summary"]) for row in rows} == {(2, 5, "Source summary")}
    assert sorted(row["report_id"] for row in rows) == sorted(REPORTS)
    events = [json.loads(line) for line in (evidence / "journal.jsonl").read_text().splitlines()]
    assert {event["sha256"] for event in events if event.get("stage") == "crs-detail-retained"} == {
        entry["sha256"] for entry in selection}
    assert [event["cursor"] for event in events if event["event"] == "crs-discovery"] == [CURSOR]


def test_the_dry_run_accepts_it_only_while_the_table_it_was_built_on_is_live(tmp_path, live):
    store, index, table, _ = live
    generation, evidence = run(tmp_path, index, table)
    receipt = dry_run(tmp_path, "accepted", generation, evidence, index)
    assert receipt["status"] == "dry_run_accepted"
    assert receipt["tables"]["crs_reports.parquet"]["rows"] == len(REPORTS)

    later, _ = publish(tmp_path, store, "later", [(report, "Later title") for report in REPORTS],
                       prior=publication.parse_index(index.read_bytes()))
    with pytest.raises(publication.PublicationError, match="Family changed since the build read its inputs"):
        dry_run(tmp_path, "refused", generation, evidence, later)


def test_a_generation_that_records_no_live_table_is_refused(tmp_path, live):
    _, index, _, _ = live
    evidence = next((tmp_path / "live-build/source-evidence").glob("*/artifact"))
    with pytest.raises(publication.PublicationError, match="build from the live generation"):
        dry_run(tmp_path, "refused", tmp_path / "live-generation", evidence, index)


def test_a_table_the_index_does_not_publish_and_a_repeated_report_refuse(tmp_path, live):
    _, index, table, selection = live
    (tmp_path / "details.json").write_text(json.dumps([*selection, selection[0]]))
    with pytest.raises(ValueError, match="selected twice"):
        run(tmp_path, index, table)
    other = tmp_path / "other.parquet"
    pq.write_table(pq.read_table(table).slice(1), other)
    with pytest.raises(ValueError, match="not the one the read index publishes"):
        run(tmp_path, index, other)
