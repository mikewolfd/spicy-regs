"""The maintained CRS list/detail merge, including consumer-visible recovery."""
from __future__ import annotations

import hashlib
import importlib
import json
import shutil
from typing import Any, TypedDict

import duckdb
import httpx
import pytest

from spicy_regs.transforms.government_source_shapes import GovernmentShapeError, native_to_legacy_rows

LIST = {"id": "R1", "updateDate": "2026-10-01T00:00:00Z", "version": 2,
        "publishDate": "2026-09-30T00:00:00Z", "title": "Report", "contentType": "Reports", "status": "Active"}
DETAIL = {"id": "R1", "updateDate": LIST["updateDate"], "currentVersion": 2, "title": "Report",
          "summary": "Source summary", "authors": [{"author": "A"}, {"author": "A"}], "formats": [],
          "relatedMaterials": [{"URL": "https://api.congress.gov/v3/law/119/pub/21", "congress": 119,
                                "number": "119-21", "title": None, "type": "PUB"}] * 2,
          "unfamiliar": {"preserved": True}}


class DetailResponse(TypedDict):
    status: int
    report: dict[str, Any]


def setup_builder(tmp_path, monkeypatch):
    module = importlib.import_module("spicy_regs.transforms.build_crs_reports")
    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(tmp_path / "raw"))
    monkeypatch.setattr(module.r2, "download", lambda *_: False)
    incoming, asked = [dict(LIST)], []
    monkeypatch.setattr(module.CrsReportsReader, "iter_records", lambda self: iter(incoming))
    response: DetailResponse = {"status": 200, "report": dict(DETAIL)}
    def handler(request):
        asked.append(request)
        return httpx.Response(response["status"], json={"CRSReport": response["report"]})
    def build(*, limit=1, retry=False):
        output = tmp_path / module.OUTPUT
        if output.exists():
            shutil.copyfile(output, tmp_path / "_crs_prior.parquet")
        return module.build_crs_reports(tmp_path, detail_limit=limit, detail_api_key="test-key",
                                        detail_transport=httpx.MockTransport(handler), retry_completed=retry)
    return build, incoming, response, asked


def literal(path):
    return native_to_legacy_rows("crs_reports", path)


def test_qualified_detail_survives_refresh_failed_retry_and_explicit_clearing(tmp_path, monkeypatch):
    build, incoming, response, asked = setup_builder(tmp_path, monkeypatch)
    path = build()
    [qualified] = literal(path)
    assert qualified["detail_state"] == qualified["detail_attempt_state"] == "ok"
    assert "unfamiliar" not in qualified  # The pinned exact original keeps unfamiliar fields.
    assert json.loads(qualified["detail_fields_json"])[2] == {"name": "topics", "state": "missing"}
    assert len(asked) == 1
    path = build(limit=0)  # Maintained ordinary list-only refresh at the same coordinate.
    assert literal(path) == [qualified]
    path = build()  # Unchanged successful revision needs no second detail request.
    assert len(asked) == 1
    response["status"] = 404
    path = build(retry=True)
    [failed] = literal(path)
    assert failed["detail_attempt_state"] == "failed" and failed["detail_state"] == "ok"
    for field in ("summary", "detail_fields_json", "detail_witness_json"):
        assert failed[field] == qualified[field]
    response["status"] = 200
    path = build()  # Failed latest attempt retries, even with an earlier completion.
    assert len(asked) == 3 and literal(path)[0]["detail_attempt_state"] == "ok"
    response["report"] = {**DETAIL, "summary": None, "authors": [], "formats": None}
    path = build(retry=True)
    [cleared] = literal(path)
    assert cleared["summary"] is None and json.loads(cleared["authors_json"]) == []
    assert json.loads(cleared["formats_json"]) is None
    with duckdb.connect() as con:
        row = con.execute("SELECT summary, authors, topics, formats, len(related_materials) FROM read_parquet(?)", [str(path)]).fetchone()
        assert row == (None, [], None, None, 2)
    assert not (tmp_path / "etl_receipts.parquet").exists()


@pytest.mark.parametrize("change", ["race", "version", "id", "content", "missing", "list"])
def test_incompatible_native_answer_keeps_prior_and_original(tmp_path, monkeypatch, change):
    build, incoming, response, asked = setup_builder(tmp_path, monkeypatch)
    path = build()
    before = path.read_bytes()
    if change == "race":
        response["report"]["updateDate"] = "2026-10-02T00:00:00Z"
    elif change == "version":
        response["report"]["currentVersion"] = 1
    elif change == "id":
        response["report"]["id"] = "R2"
    elif change == "content":
        response["report"]["summary"] = "Incompatible populated content"
    elif change == "missing":
        response["report"].pop("summary")
    else:
        incoming[0]["version"] = 3
    with pytest.raises(GovernmentShapeError, match="prior preserved|same-coordinate"):
        build(retry=True)
    assert path.read_bytes() == before
    # Full original JSON survives even when source identity/coordinate is refused.
    if change != "list":
        raw = json.dumps({"CRSReport": response["report"]}, separators=(",", ":")).encode()
        digest = hashlib.sha256(raw).hexdigest()
        assert (tmp_path / "raw/objects/sha256" / digest[:2] / digest).read_bytes() == raw


def test_initial_detail_with_contradictory_shared_metadata_is_refused(tmp_path, monkeypatch):
    build, incoming, response, asked = setup_builder(tmp_path, monkeypatch)
    response["report"]["title"] = "A different report title at the same coordinate"
    with pytest.raises(GovernmentShapeError, match="incompatible list/detail metadata"):
        build()
    assert not (tmp_path / "crs_reports.parquet").exists()


def test_later_revision_enriches_without_changing_older_rows_and_preserves_multiplicity(tmp_path, monkeypatch):
    build, incoming, response, asked = setup_builder(tmp_path, monkeypatch)
    path = build()
    old = literal(path)[0]
    incoming[0] = {**LIST, "updateDate": "2026-10-02T00:00:00Z", "version": 3}
    response["report"] = {**DETAIL, "updateDate": incoming[0]["updateDate"], "currentVersion": 3}
    path = build()
    assert len(asked) == 2 and literal(path)[1] == old
    with duckdb.connect() as con:
        assert con.execute("SELECT summary, authors[1].author, len(authors), len(related_materials) "
                           "FROM read_parquet(?) ORDER BY update_date", [str(path)]).fetchall() == [
                               ("Source summary", "A", 2, 2), ("Source summary", "A", 2, 2)]
        assert con.execute("SELECT count(*) FROM read_parquet(?)", [str(path)]).fetchone() == (2,)


def test_higher_page_version_at_the_same_instant_pairs_and_keeps_both_versions(tmp_path, monkeypatch):
    """Congress.gov's list keeps a report's first listed version; 2,401 report pages were higher on 2026-12-25."""
    build, incoming, response, asked = setup_builder(tmp_path, monkeypatch)
    response["report"]["currentVersion"] = 5
    path = build()
    with duckdb.connect() as con:
        query = "SELECT version, detail_version, summary, detail_state FROM read_parquet(?)"
        expected = (2, 5, "Source summary", "ok")
        assert con.execute(query, [str(path)]).fetchall() == [expected]
        assert json.loads(literal(path)[0]["detail_witness_json"])[-1]["body_version"] == "5"
        path = build(limit=0)  # An ordinary list refresh keeps the page's version.
        assert con.execute(query, [str(path)]).fetchall() == [expected]
        response["status"] = 404
        path = build(retry=True)  # So does a failed later attempt.
        assert con.execute(query, [str(path)]).fetchall() == [expected]


def test_unrequested_detail_has_no_page_version(tmp_path, monkeypatch):
    build, *_ = setup_builder(tmp_path, monkeypatch)
    with duckdb.connect() as con:
        assert con.execute("SELECT version, detail_version FROM read_parquet(?)", [str(build(limit=0))]).fetchall() == [(2, None)]


@pytest.mark.parametrize(("change", "match"), [
    ({"currentVersion": 1}, "revision mismatch"),
    ({"currentVersion": None}, "revision mismatch"),
    ({"currentVersion": "3a"}, "revision mismatch"),
    ({"currentVersion": 3.5}, "revision mismatch"),
    ({"currentVersion": True}, "revision mismatch"),
    ({"currentVersion": 3, "version": 4}, "revision mismatch"),
    ({"currentVersion": 3, "updateDate": "2026-10-01T00:00:01Z"}, "revision mismatch"),
    ({"currentVersion": 3, "updateDate": "2026-10-01T00:00:00"}, "revision mismatch"),
    ({"currentVersion": 3, "id": "R2"}, "revision mismatch"),
    ({"currentVersion": 3, "title": "Another report"}, "incompatible list/detail metadata"),
    ({"currentVersion": 3, "contentType": "Posts"}, "incompatible list/detail metadata"),
    ({"currentVersion": 3, "status": "Archived"}, "incompatible list/detail metadata"),
    ({"currentVersion": 3, "publishDate": "2026-09-29T00:00:00Z"}, "incompatible list/detail metadata"),
])
def test_higher_version_admits_nothing_else(tmp_path, monkeypatch, change, match):
    build, incoming, response, asked = setup_builder(tmp_path, monkeypatch)
    response["report"].update(change)
    with pytest.raises(GovernmentShapeError, match=match):
        build()
    assert not (tmp_path / "crs_reports.parquet").exists()


def test_list_row_without_a_version_refuses(tmp_path, monkeypatch):
    build, incoming, response, asked = setup_builder(tmp_path, monkeypatch)
    incoming[0]["version"] = None
    with pytest.raises(GovernmentShapeError, match="revision mismatch"):
        build()


def lagging_table(tmp_path, monkeypatch):
    """A retained row whose list states version 2 while its qualified page states version 4."""
    build, incoming, response, asked = setup_builder(tmp_path, monkeypatch)
    response["report"]["currentVersion"] = 4
    return build(), incoming


def refresh(tmp_path, path):
    from spicy_regs.source_evidence import CaptureEvidence

    module = importlib.import_module("spicy_regs.transforms.build_crs_reports")
    prior = tmp_path / "prior.parquet"
    shutil.copyfile(path, prior)
    output, coverage = tmp_path / "refresh", {}
    output.mkdir()
    evidence = CaptureEvidence(output, "crs-reports")
    try:
        built = module.build_crs_reports(output, prior_subject=prior, evidence=evidence, coverage=coverage)
    finally:
        assert prior.read_bytes() == path.read_bytes()
    events = [json.loads(line) for journal in output.glob("source-evidence/*/artifact/journal.jsonl")
              for line in journal.read_text().splitlines()]
    return built, coverage, [event for event in events if event["event"] == "crs-list-version-correction"]


@pytest.mark.parametrize("version", [3, 4])
def test_list_version_correction_keeps_detail_and_records_the_earlier_value(tmp_path, monkeypatch, version):
    path, incoming = lagging_table(tmp_path, monkeypatch)
    [before] = literal(path)
    incoming[0]["version"] = version
    built, coverage, events = refresh(tmp_path, path)
    assert literal(built) == [{**before, "version": str(version)}]
    assert coverage["list_version_corrections"] == 1
    [event] = events
    assert (event["report_id"], event["update_date"]) == ("R1", LIST["updateDate"])
    assert (event["earlier_version"], event["version"], event["detail_version"]) == ("2", str(version), "4")
    [table] = event["earlier_table"]
    assert table["sha256"] == "sha256:" + hashlib.sha256(path.read_bytes()).hexdigest()


def test_unchanged_lagging_list_version_is_not_a_correction(tmp_path, monkeypatch):
    path, _ = lagging_table(tmp_path, monkeypatch)
    built, coverage, events = refresh(tmp_path, path)
    assert literal(built) == literal(path) and coverage["list_version_corrections"] == 0 and events == []


@pytest.mark.parametrize("change", [
    {"version": 5}, {"version": 1}, {"version": "3a"},
    {"version": 3, "title": "Another title"}, {"version": 3, "title": None}, {"version": 3, "status": "Archived"},
    {"version": 3, "publishDate": "2026-10-01T00:00:00Z"}, {"version": 3, "contentType": "Posts"},
])
def test_other_list_changes_at_the_coordinate_keep_the_prior(tmp_path, monkeypatch, change):
    path, incoming = lagging_table(tmp_path, monkeypatch)
    incoming[0].update(change)
    with pytest.raises(GovernmentShapeError, match="prior preserved"):
        refresh(tmp_path, path)
    assert not (tmp_path / "refresh/crs_reports.parquet").exists()


def test_list_version_change_without_qualified_detail_refuses(tmp_path, monkeypatch):
    build, incoming, _, _ = setup_builder(tmp_path, monkeypatch)
    path = build(limit=0)
    incoming[0]["version"] = 3
    with pytest.raises(GovernmentShapeError, match="prior preserved"):
        refresh(tmp_path, path)
