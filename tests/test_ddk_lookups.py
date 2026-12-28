"""Offline coverage of the daily SpicyGov lookup survey."""

from typing import Any

import duckdb
import httpx
import pytest

from scripts import check_ddk_lookups as survey


def test_discover_uses_both_link_directions_and_only_local_large_tables():
    def endpoint(alias, *cols):
        return {"dataset": alias, "paths": [[{"field": col}] for col in cols]}

    nodes = {
        "panel": ({"byteSize": 64_000_000}, {"state": "string", "year": "integer", "id": "string"}),
        "tiny": ({"byteSize": 63_999_999}, {"code": "string"}),
        "parts": ({"members": [{"byteSize": 32_000_000}] * 2}, {"county": "string"}),
    }
    local = {"source": endpoint("tiny", "code"), "target": endpoint("parts", "county"), "match": "equal"}
    peer = {
        "source": {**endpoint("panel", "state", "year"), "pin": {"registration": "spicygov"}},
        "target": {**endpoint("panel", "id", "year"), "pin": {"registration": "other"}},
    }
    snapshot = {
        "id": "spicygov",
        "catalog": {"relationships": [local, local, {**local, "match": "prefix", "target": endpoint("panel", "id")}]},
        "federation": {"links": [peer]},
    }
    assert survey.discover(snapshot, nodes) == {"parts": [("county",)], "panel": [("state", "year")]}


def test_sample_ignores_partial_keys_and_preserves_exact_numbers_and_dates():
    with duckdb.connect() as db:
        db.execute("CREATE TABLE source_keys(code VARCHAR, n BIGINT, day DATE)")
        db.execute("""
            INSERT INTO source_keys VALUES
            ('01', 9007199254740993, '2024-02-29'), ('01', 9007199254740993, '2024-02-29'),
            ('01', 9007199254740994, '2024-02-29'), ('01', 9007199254740993, '2024-03-01')
        """)
        db.execute("INSERT INTO source_keys SELECT '  ', 1, DATE '2024-02-29' FROM range(10)")
        db.execute("INSERT INTO source_keys SELECT '01', NULL, DATE '2024-02-29' FROM range(10)")
        grants = {"code": "string", "n": "integer", "day": "date"}
        real, count, absent = survey.sample(db, ("code", "n", "day"), grants)
        assert real == ["01", {"$number": "9007199254740993"}, "2024-02-29"]
        assert count == 2
        assert db.execute(
            "SELECT count(*) FROM source_keys WHERE code = ? AND n = ? AND day = ?",
            [absent[0], int(absent[1]["$number"]), absent[2]],
        ).fetchone() == (0,)


def test_discover_skips_live_external_before_size_lookup():
    def endpoint(alias, *cols):
        return {"dataset": alias, "paths": [[{"field": col}] for col in cols]}

    nodes = {
        "mutable": ({"sourceMode": "live_external"}, {"code": "string"}),
        "parts": ({"members": [{"byteSize": 32_000_000}] * 2}, {"county": "string"}),
    }
    snapshot = {
        "id": "spicygov",
        "catalog": {
            "relationships": [
                {"source": endpoint("mutable", "code"), "target": endpoint("parts", "county"), "match": "equal"}
            ]
        },
        "federation": {"links": []},
    }
    assert survey.discover(snapshot, nodes) == {"parts": [("county",)]}


def test_sample_picks_a_frequent_key_from_the_prefix_but_counts_all_rows():
    with duckdb.connect(config={"threads": 12}) as db:
        db.execute("SET preserve_insertion_order = false")
        db.execute("CREATE TABLE source_keys AS SELECT 'first' AS code FROM range(65536)")
        db.execute("INSERT INTO source_keys SELECT 'later' FROM range(65538)")
        db.execute("INSERT INTO source_keys VALUES ('first')")
        real, count, _ = survey.sample(db, ("code",), {"code": "string"})
        assert (real, count) == (["first"], 65537)


def test_sample_breaks_frequency_ties_deterministically_under_threads():
    with duckdb.connect(config={"threads": 12}) as db:
        db.execute("SET preserve_insertion_order = false")
        db.execute("""
            CREATE TABLE source_keys AS
            SELECT 'b' AS c1, '1' AS c2
            UNION ALL SELECT 'a', '2'
            UNION ALL SELECT 'a', '1'
        """)
        real, count, _ = survey.sample(db, ("c1", "c2"), {"c1": "string", "c2": "string"})
        assert (real, count) == (["a", "1"], 1)


def test_sample_rejects_a_negative_control_that_now_exists():
    with duckdb.connect() as db:
        db.execute("CREATE TABLE source_keys AS SELECT 'real' AS code FROM range(2)")
        db.execute("INSERT INTO source_keys VALUES (?)", [survey.ABSENT["string"]])
        with pytest.raises(ValueError, match="absent"):
            survey.sample(db, ("code",), {"code": "string"})


@pytest.fixture
def page():
    binding = {"datasetId": "ds", "versionId": "v", "representationId": "rep", "releaseId": "release"}
    request = {
        **binding,
        "columns": ["day"],
        "filters": [{"column": "day", "op": "eq", "value": "1970-01-02"}],
        "limit": 1,
    }
    body = {
        "binding": binding,
        "status": "ok",
        "columns": ["day"],
        "rows": [{"day": {"type": "date", "days": {"$number": "1"}}}],
        "returned": 1,
        "hasMore": True,
        "continuation": "more",
        "nextCursor": "cursor",
        "outcome": "more",
        "readEvidence": {"details": {"accessPath": "key-index"}},
    }
    return body, request


def test_page_with_more_to_come_may_leave_out_the_total_but_not_state_a_wrong_one(page):
    body, request = page
    assert survey.check_page(body, request, count=30, indexed=True, seconds=8.0) == []
    assert survey.check_page(body, request, count=30, indexed=True, seconds=8.001)
    assert survey.check_page({**body, "total": 30}, request, count=30, indexed=True, seconds=1.0) == []


def test_last_page_confirms_the_full_count_including_offset(page):
    body, request = page
    request.update(offset=29, limit=5)
    body.pop("nextCursor")
    body.update(total=30, hasMore=False, continuation="complete", outcome="complete")
    assert survey.check_page(body, request, count=30, indexed=True, seconds=0.5) == []
    assert survey.check_page(body, request, count=31, indexed=True, seconds=0.5)


@pytest.mark.parametrize(
    "change",
    [
        {"status": "unknown"},
        {"binding": {"releaseId": "other"}},
        {"rows": [{"day": {"type": "date", "days": {"$number": "2"}}}]},
        {"rows": []},
        {"returned": 0},
        {"total": 2},
        {"hasMore": False},
        {"continuation": "complete"},
        {"nextCursor": None},
        {"readEvidence": {"details": {"accessPath": "scan"}}},
    ],
)
def test_page_rejects_inconsistent_evidence(page, change):
    body, request = page
    assert survey.check_page({**body, **change}, request, count=30, indexed=True, seconds=0.5)


def test_empty_scan_allowed_only_without_index_and_without_a_match(page):
    body, request = page
    body.pop("nextCursor")
    body.update(rows=[], returned=0, total=0, hasMore=False, continuation="complete", outcome="exhausted_empty")
    body["readEvidence"]["details"]["accessPath"] = "scan"
    assert survey.check_page(body, request, count=0, indexed=False, seconds=0.5) == []
    assert survey.check_page(body, request, count=0, indexed=True, seconds=0.5)
    assert survey.check_page(body, request, count=1, indexed=False, seconds=0.5)


def test_unchanged_files_reuse_counts_but_new_digest_requires_a_fresh_source_read(tmp_path):
    node = {
        "alias": "panel",
        "sha256": "a" * 64,
        "location": "https://data.spicygov.ai/generations/panel/example.parquet",
        "byteSize": 64_000_000,
    }
    grants = {"state": "string"}
    calls = []

    class LocalSource:
        def __init__(self, db):
            self.db = db

        def execute(self, sql, params=()):
            if "read_parquet" in sql:
                calls.append(params)
                return self.db.execute("CREATE OR REPLACE TEMP TABLE source_keys AS SELECT 'AL' AS state")
            return self.db.execute(sql, params)

    with duckdb.connect() as db:

        def read():
            return survey.samples(LocalSource(db), node, grants, [("state",)], tmp_path, 1)

        assert read()[0][1] == read()[0][1] == 1
        assert calls == [[[node["location"]]]]
        node["sha256"] = "b" * 64
        assert read()[0][1] == 1 and len(calls) == 2
        node["location"] = "https://other.example/generations/panel/example.parquet"
        with pytest.raises(ValueError, match="pinned"):
            read()


def test_samples_rejects_live_external_before_member_lookup(tmp_path):
    node = {"alias": "mutable", "sourceMode": "live_external"}
    with duckdb.connect() as db:
        with pytest.raises(ValueError, match="pinned"):
            survey.samples(db, node, {"code": "string"}, [("code",)], tmp_path, 1)


def test_samples_honors_hive_types_and_rejects_invalid_types(tmp_path):
    node = {
        "alias": "partitioned",
        "sha256": "a" * 64,
        "location": "https://data.spicygov.ai/generations/partitioned/example.parquet",
        "byteSize": 64_000_000,
        "hiveTypes": {"state": "VARCHAR", "congress": "BIGINT"},
    }
    grants = {"state": "string", "congress": "integer"}
    sql_seen = []

    class LocalSource:
        def __init__(self, db):
            self.db = db

        def execute(self, sql, params=()):
            if "read_parquet" in sql:
                sql_seen.append(sql)
                return self.db.execute(
                    "CREATE OR REPLACE TEMP TABLE source_keys AS SELECT 'MI' AS state, 118::BIGINT AS congress"
                )
            return self.db.execute(sql, params)

    with duckdb.connect() as db:
        assert survey.samples(LocalSource(db), node, grants, [("state", "congress")], tmp_path, 1)[0][1] == 1
        assert "hive_partitioning=true, hive_types={'congress': BIGINT, 'state': VARCHAR}" in sql_seen[0]
        # Changing hiveTypes invalidates the sample cache.
        node["hiveTypes"] = {"congress": "BIGINT"}
        assert survey.samples(LocalSource(db), node, grants, [("state", "congress")], tmp_path, 1)[0][1] == 1
        assert len(sql_seen) == 2
        node["hiveTypes"] = {"": "VARCHAR"}
        with pytest.raises(ValueError, match="Unsupported hiveTypes"):
            survey.samples(LocalSource(db), node, grants, [("state", "congress")], tmp_path, 1)
        node["hiveTypes"] = {"congress": "DOUBLE"}
        with pytest.raises(ValueError, match="Unsupported hiveTypes"):
            survey.samples(LocalSource(db), node, grants, [("state", "congress")], tmp_path, 1)


def test_expected_release_must_reach_the_viewer(monkeypatch):
    monkeypatch.setattr(survey.time, "sleep", lambda _: None)
    digest = "a" * 64
    short_id = "urn:ddk:release:external:" + digest[:24]
    snapshot = {
        "activeReleaseId": short_id,
        "catalog": {"releases": [{"id": short_id, "reference": {"value": digest}}]},
    }
    transport = httpx.MockTransport(lambda req: httpx.Response(200, json=snapshot))
    with httpx.Client(transport=transport, base_url=survey.VIEWER) as client:
        assert survey.live_catalog(client, digest) == snapshot
        with pytest.raises(ValueError, match="expected release"):
            survey.live_catalog(client, digest[:24] + "b" * 40)


@pytest.mark.parametrize("bad_release", ["", "a" * 24, "g" * 64])
def test_live_catalog_rejects_incomplete_release_id_before_request(bad_release):
    calls = []

    def handler(req):
        calls.append(req)
        raise AssertionError("should not contact viewer")

    with httpx.Client(transport=httpx.MockTransport(handler), base_url=survey.VIEWER) as client:
        with pytest.raises(ValueError, match="64-hex"):
            survey.live_catalog(client, bad_release)
    assert calls == []


def _make_survey_fixture(extensions=None, *, include_extensions=True):
    digest = "a" * 64
    release_id = "urn:ddk:release:external:" + digest[:24]
    nodes = {}
    reps = []
    rels = []
    specs = [
        ("cms-open-payments-summaries", "npi", "1234567890", 3),
        ("indexed-table", "item_id", "item-1", 8),
        ("court-opinion-clusters", "court_id", "mich", 8),
    ]
    for alias, col, _, count in specs:
        binding = {
            "datasetId": f"urn:spicy-regs:dataset:{alias}",
            "versionId": f"urn:ddk:version:{alias}",
            "representationId": f"urn:ddk:rep:{alias}",
            "releaseId": release_id,
        }
        nodes[alias] = (
            {
                "alias": alias,
                "catalogSha256": digest,
                "binding": binding,
                "byteSize": 64_000_000,
                "sha256": digest,
                "location": f"https://data.spicygov.ai/generations/{alias}/data.parquet",
            },
            {col: "string"},
        )
        reps.append({"id": binding["representationId"], "rowCount": count})
    rels.append(
        {
            "match": "equal",
            "source": {"dataset": "cms-open-payments-summaries", "paths": [[{"field": "npi"}]]},
            "target": {"dataset": "indexed-table", "paths": [[{"field": "item_id"}]]},
        }
    )
    rels.append(
        {
            "match": "equal",
            "source": {"dataset": "court-opinion-clusters", "paths": [[{"field": "court_id"}]]},
            "target": {"dataset": "indexed-table", "paths": [[{"field": "item_id"}]]},
        }
    )
    catalog: dict[str, object] = {
        "releases": [{"id": release_id, "reference": {"value": digest}}],
        "representations": reps,
        "relationships": rels,
    }
    if include_extensions:
        catalog["extensions"] = extensions
    snapshot = {
        "title": "SpicyGov",
        "activeReleaseId": release_id,
        "identity": {"catalogSha256": digest},
        "catalog": catalog,
        "federation": {"links": [], "digest": "f" * 64},
    }
    return snapshot, nodes, {alias: (val, count) for alias, _, val, count in specs}


def _mock_viewer(specs, access_paths, *, rg_totals=None, page_reqs=5, last_status=None):
    def handler(req):
        import json

        payload = json.loads(req.content)
        alias = payload["datasetId"].removeprefix("urn:spicy-regs:dataset:")
        col = payload["columns"][0]
        filt = payload["filters"][0]["value"]
        real_val, count = specs[alias]
        offset = payload.get("offset", 0)
        limit = payload["limit"]
        rg_total = (rg_totals or {}).get(alias, 100)
        if offset > 0 and last_status and alias in last_status:
            code = last_status[alias]
            return httpx.Response(
                200,
                json={
                    "status": "unknown",
                    "outcome": "incomplete",
                    "error": {"code": code, "message": "Remote Parquet Range request limit reached."},
                    "readEvidence": {
                        "details": {
                            "accessPath": access_paths[alias],
                            "rowGroupsTotal": rg_total,
                            "rowGroupsScanned": min(rg_total, 84),
                            "rangeRequests": 256,
                            "bytesFetched": 3_786_490,
                        }
                    },
                },
            )
        total_matches = count if filt == real_val else 0
        size = max(0, min(total_matches - offset, limit))
        more = offset + size < total_matches
        body = {
            "status": "ok",
            "binding": {k: payload[k] for k in ("datasetId", "versionId", "representationId", "releaseId")},
            "columns": [col],
            "rows": [{col: filt} for _ in range(size)],
            "returned": size,
            # As the live viewer: a scan that stops early has no total to give.
            **({} if more else {"total": total_matches}),
            "hasMore": more,
            "continuation": "more" if more else "complete",
            "outcome": "more" if more else ("complete" if size else "exhausted_empty"),
            "readEvidence": {
                "details": {
                    "accessPath": access_paths[alias],
                    "rowGroupsTotal": rg_total,
                    "rowGroupsScanned": 1,
                    "rangeRequests": page_reqs.get(alias, 5) if isinstance(page_reqs, dict) else page_reqs,
                    "bytesFetched": 1024,
                }
            },
        }
        if more:
            body["nextCursor"] = f"c-{offset + size}"
        return httpx.Response(200, json=body)

    return httpx.MockTransport(handler)


def _patch_survey_fixture(monkeypatch, nodes, specs):
    monkeypatch.setattr(survey, "bindings", lambda _snap: nodes)

    def fake_samples(_db, node, _grants, groups, _cache_dir, _row_count):
        val, count = specs[node["alias"]]
        return [([val], count, [survey.ABSENT["string"]]) for _ in groups]

    monkeypatch.setattr(survey, "samples", fake_samples)


def test_survey_full_fixture_with_indexed_and_scan_pagination(monkeypatch, tmp_path):
    extensions = {
        survey.INDEX_EXTENSION_KEY: {
            "indexes": [
                {"dataset": "cms-open-payments-summaries", "columns": ["npi"]},
                {"dataset": "indexed-table", "columns": ["item_id"]},
            ]
        }
    }
    snapshot, nodes, specs = _make_survey_fixture(extensions=extensions)
    _patch_survey_fixture(monkeypatch, nodes, specs)
    paths = {
        "cms-open-payments-summaries": "key-index",
        "indexed-table": "key-index",
        "court-opinion-clusters": "scan",
    }
    report = {"requests": [], "errors": []}
    transport = _mock_viewer(specs, paths, rg_totals={"court-opinion-clusters": 541})
    with httpx.Client(transport=transport, base_url=survey.VIEWER) as client:
        survey.survey(client, None, tmp_path, snapshot, report)
    assert report["errors"] == []
    assert report["keys"] == 3
    by_req = {(r["dataset"], tuple(r["columns"]), r["kind"]): r for r in report["requests"]}
    assert by_req[("indexed-table", ("item_id",), "last")]["total"] == 8
    assert by_req[("indexed-table", ("item_id",), "last")]["totalKind"] == "exact"
    assert by_req[("court-opinion-clusters", ("court_id",), "real")]["errors"] == []
    assert by_req[("court-opinion-clusters", ("court_id",), "real")]["accessPath"] == "scan"
    assert by_req[("court-opinion-clusters", ("court_id",), "real")]["totalKind"] is None
    assert ("court-opinion-clusters", ("court_id",), "last") not in by_req

    by_key = {k["dataset"]: k for k in report["keyResults"]}
    assert by_key["cms-open-payments-summaries"]["countVerification"] == "exact_page"
    assert by_key["cms-open-payments-summaries"]["exactCountVerified"] is True
    assert by_key["cms-open-payments-summaries"]["verifiedTotal"] == 3
    assert by_key["indexed-table"]["countVerification"] == "exact_terminal"
    assert by_key["indexed-table"]["exactCountVerified"] is True
    assert by_key["indexed-table"]["verifiedTotal"] == 8
    court = by_key["court-opinion-clusters"]
    assert court["countVerification"] == "page_only"
    assert court["exactCountVerified"] is False
    assert court["verifiedTotal"] is None
    assert court["terminalCheck"]["status"] == "skipped_budget"
    assert court["terminalCheck"]["rowGroupsTotal"] == 541
    assert court["terminalCheck"]["estimatedRangeRequests"] == 1625
    assert court["terminalCheck"]["viewerRangeRequestCap"] == 256
    assert report["counts"] == {
        "totalKeys": 3,
        "exactCountVerified": 2,
        "exactPage": 1,
        "exactTerminal": 1,
        "pageOnly": 1,
        "failed": 0,
        "terminalSkippedBudget": 1,
        "terminalBudgetExceeded": 0,
    }
    assert "2 exact counts verified (1 single-page, 1 terminal), 1 page-only" in survey.format_summary(report)


def test_survey_does_not_ask_an_index_for_a_page_beyond_the_viewers_depth(monkeypatch, tmp_path):
    snapshot, nodes, specs = _make_survey_fixture(
        extensions={
            survey.INDEX_EXTENSION_KEY: {
                "indexes": [
                    {"dataset": "cms-open-payments-summaries", "columns": ["npi"]},
                    {"dataset": "indexed-table", "columns": ["item_id"]},
                ]
            }
        }
    )
    _patch_survey_fixture(monkeypatch, nodes, specs)
    paths = dict.fromkeys(("cms-open-payments-summaries", "indexed-table"), "key-index")
    transport = _mock_viewer(specs, paths | {"court-opinion-clusters": "scan"})
    checks = {}
    for limit in (7, 8):  # indexed-table's key has 8 matches
        monkeypatch.setattr(survey, "MAX_INDEX_TERMINAL_MATCHES", limit)
        report: dict[str, Any] = {"requests": [], "errors": []}
        with httpx.Client(transport=transport, base_url=survey.VIEWER) as client:
            survey.survey(client, None, tmp_path, snapshot, report)
        assert report["errors"] == []
        key = next(k for k in report["keyResults"] if k["dataset"] == "indexed-table")
        asked = any(r["dataset"] == "indexed-table" and r["kind"] == "last" for r in report["requests"])
        checks[limit] = (asked, key["countVerification"], key["terminalCheck"]["status"])
    assert checks == {7: (False, "page_only", "skipped_budget"), 8: (True, "exact_terminal", "verified")}


def test_survey_verifies_terminal_count_for_bounded_scan_and_respects_footer_overhead(monkeypatch, tmp_path):
    extensions = {
        survey.INDEX_EXTENSION_KEY: {
            "indexes": [
                {"dataset": "cms-open-payments-summaries", "columns": ["npi"]},
                {"dataset": "indexed-table", "columns": ["item_id"]},
            ]
        }
    }
    snapshot, nodes, specs = _make_survey_fixture(extensions=extensions)
    _patch_survey_fixture(monkeypatch, nodes, specs)
    paths = {
        "cms-open-payments-summaries": "key-index",
        "indexed-table": "key-index",
        "court-opinion-clusters": "scan",
    }
    # Small scan (40 row groups, single-file footer overhead 2 -> 122 est reqs) verifies terminal count.
    report_ok: dict[str, Any] = {"requests": [], "errors": []}
    with httpx.Client(
        transport=_mock_viewer(specs, paths, rg_totals={"court-opinion-clusters": 40}),
        base_url=survey.VIEWER,
    ) as client:
        survey.survey(client, None, tmp_path, snapshot, report_ok)
    assert report_ok["errors"] == []
    court_ok = next(k for k in report_ok["keyResults"] if k["dataset"] == "court-opinion-clusters")
    assert court_ok["countVerification"] == "exact_terminal"
    assert court_ok["exactCountVerified"] is True
    assert court_ok["verifiedTotal"] == 8
    assert court_ok["terminalCheck"]["status"] == "verified"
    assert court_ok["terminalCheck"]["accessPath"] == "scan"
    assert report_ok["counts"]["exactCountVerified"] == 3

    # Multi-shard footer overhead (180 page-1 reqs, 1 scanned RG -> 177 overhead + 120 = 297 > 240) skips safely.
    report_skip = {"requests": [], "errors": []}
    with httpx.Client(
        transport=_mock_viewer(
            specs,
            paths,
            rg_totals={"court-opinion-clusters": 40},
            page_reqs={"court-opinion-clusters": 180},
        ),
        base_url=survey.VIEWER,
    ) as client:
        survey.survey(client, None, tmp_path, snapshot, report_skip)
    assert report_skip["errors"] == []
    court_skip = next(k for k in report_skip["keyResults"] if k["dataset"] == "court-opinion-clusters")
    assert court_skip["countVerification"] == "page_only"
    assert court_skip["terminalCheck"]["status"] == "skipped_budget"
    assert court_skip["terminalCheck"]["footerRangeOverhead"] == 177
    assert court_skip["terminalCheck"]["estimatedRangeRequests"] == 297


def test_survey_records_scan_remote_budget_but_fails_indexed_remote_budget(monkeypatch, tmp_path):
    extensions = {
        survey.INDEX_EXTENSION_KEY: {
            "indexes": [
                {"dataset": "cms-open-payments-summaries", "columns": ["npi"]},
                {"dataset": "indexed-table", "columns": ["item_id"]},
            ]
        }
    }
    snapshot, nodes, specs = _make_survey_fixture(extensions=extensions)
    _patch_survey_fixture(monkeypatch, nodes, specs)
    paths = {
        "cms-open-payments-summaries": "key-index",
        "indexed-table": "key-index",
        "court-opinion-clusters": "scan",
    }
    # Scan hitting remote_budget is recorded as page_only with measured limits instead of aborting.
    report_scan: dict[str, Any] = {"requests": [], "errors": []}
    with httpx.Client(
        transport=_mock_viewer(
            specs,
            paths,
            rg_totals={"court-opinion-clusters": 40},
            last_status={"court-opinion-clusters": "remote_budget"},
        ),
        base_url=survey.VIEWER,
    ) as client:
        survey.survey(client, None, tmp_path, snapshot, report_scan)
    assert report_scan["errors"] == []
    court = next(k for k in report_scan["keyResults"] if k["dataset"] == "court-opinion-clusters")
    assert court["countVerification"] == "page_only"
    assert court["exactCountVerified"] is False
    assert court["terminalCheck"]["status"] == "budget_exceeded"
    assert court["terminalCheck"]["errorCode"] == "remote_budget"
    assert court["terminalCheck"]["rangeRequests"] == 256
    assert report_scan["counts"]["terminalBudgetExceeded"] == 1
    last_req = next(
        r for r in report_scan["requests"] if r["dataset"] == "court-opinion-clusters" and r["kind"] == "last"
    )
    assert last_req["countScope"] is None
    assert last_req["totalKind"] is None

    # Indexed key hitting remote_budget MUST fail.
    report_idx = {"requests": [], "errors": []}
    with httpx.Client(
        transport=_mock_viewer(
            specs,
            paths,
            rg_totals={"court-opinion-clusters": 541},
            last_status={"indexed-table": "remote_budget"},
        ),
        base_url=survey.VIEWER,
    ) as client:
        survey.survey(client, None, tmp_path, snapshot, report_idx)
    idx_req = next(r for r in report_idx["requests"] if r["dataset"] == "indexed-table" and r["kind"] == "last")
    assert idx_req["errors"] == ["remote_budget"]
    idx_key = next(k for k in report_idx["keyResults"] if k["dataset"] == "indexed-table")
    assert idx_key["countVerification"] == "failed"
    assert idx_key["exactCountVerified"] is False


def test_survey_skips_scan_without_row_group_metadata_and_tracks_sample_failure(monkeypatch, tmp_path):
    assert survey._scan_terminal_plan({"readDetails": {}})[0] is False
    assert survey._scan_terminal_plan({"readDetails": {}})[1]["status"] == "skipped_budget"

    extensions = {survey.INDEX_EXTENSION_KEY: {"indexes": [{"dataset": "indexed-table", "columns": ["item_id"]}]}}
    snapshot, nodes, specs = _make_survey_fixture(extensions=extensions)
    monkeypatch.setattr(survey, "bindings", lambda _snap: nodes)

    def flaky_samples(_db, node, _grants, groups, _cache_dir, _row_count):
        if node["alias"] == "cms-open-payments-summaries":
            raise RuntimeError("boom")
        val, count = specs[node["alias"]]
        return [([val], count, [survey.ABSENT["string"]]) for _ in groups]

    monkeypatch.setattr(survey, "samples", flaky_samples)
    paths = {"cms-open-payments-summaries": "scan", "indexed-table": "key-index", "court-opinion-clusters": "scan"}
    report: dict[str, Any] = {"requests": [], "errors": []}
    with httpx.Client(transport=_mock_viewer(specs, paths), base_url=survey.VIEWER) as client:
        survey.survey(client, None, tmp_path, snapshot, report)
    counts = report["counts"]
    assert counts["totalKeys"] == 3
    assert counts["totalKeys"] == counts["exactCountVerified"] + counts["pageOnly"] + counts["failed"]
    assert counts["failed"] == 1
    assert counts["exactTerminal"] == 1
    assert counts["pageOnly"] == 1


def test_review_hardening_guards_and_budget_degradation(monkeypatch, tmp_path):
    # Non-dict error/readEvidence payloads do not crash check_page() or probe().
    req = {
        "datasetId": "d",
        "versionId": "v",
        "representationId": "r",
        "releaseId": "rel",
        "columns": ["c"],
        "filters": [{"column": "c", "op": "eq", "value": "x"}],
        "limit": 5,
    }
    assert survey.check_page({"status": "unknown", "error": "oops"}, req, 1, False, 0.1) == [
        "lookup did not succeed"
    ]
    assert survey._read_details({"readEvidence": "oops"}) == {}

    # Bool rowGroupsScanned/rangeRequests are ignored; multi-column keys scale estimate by column count.
    can_run, info = survey._scan_terminal_plan(
        {"columns": ["c1", "c2"], "readDetails": {"rowGroupsTotal": 42, "rowGroupsScanned": True, "rangeRequests": True}}
    )
    assert can_run is False
    assert info["rangeRequestsPerRowGroup"] == 6
    assert info["estimatedRangeRequests"] == 252
    # Row-group cap tightened to 48.
    assert survey._scan_terminal_plan({"columns": ["c"], "readDetails": {"rowGroupsTotal": 49}})[0] is False

    # Bounded scan last probe hitting ReadTimeout or >8s degrades cleanly to page_only; indexed stays fatal.
    node = {
        "alias": "scan-ds",
        "catalogSha256": "a" * 64,
        "binding": {k: req[k] for k in ("datasetId", "versionId", "representationId", "releaseId")},
    }
    with httpx.Client(
        transport=httpx.MockTransport(lambda _r: (_ for _ in ()).throw(httpx.ReadTimeout("timed out"))),
        base_url=survey.VIEWER,
    ) as client:
        scan_timeout = survey.probe(client, node, ("c",), ["x"], 10, False, "last", 9, allow_budget_exceeded=True)
        assert scan_timeout["budgetExceeded"] is True
        assert scan_timeout["errorCode"] == "timeout"
        assert scan_timeout["errors"] == []
        idx_timeout = survey.probe(client, node, ("c",), ["x"], 10, True, "last", 9, allow_budget_exceeded=False)
        assert idx_timeout["errors"] and not idx_timeout.get("budgetExceeded")

    clock = iter([0.0, 9.0, 10.0, 19.0])
    monkeypatch.setattr(survey.time, "monotonic", lambda: next(clock))
    ok_body = {
        "status": "ok",
        "binding": node["binding"],
        "columns": ["c"],
        "rows": [{"c": "x"}],
        "returned": 1,
        "total": 10,
        "hasMore": False,
        "continuation": "complete",
        "readEvidence": {"details": {"accessPath": "scan", "rowGroupsTotal": 40, "rowGroupsScanned": 40}},
    }
    with httpx.Client(
        transport=httpx.MockTransport(lambda _r: httpx.Response(200, json=ok_body)),
        base_url=survey.VIEWER,
    ) as client:
        slow_scan = survey.probe(client, node, ("c",), ["x"], 10, False, "last", 9, allow_budget_exceeded=True)
        assert slow_scan["budgetExceeded"] is True
        assert slow_scan["errorCode"] == "over_8_seconds"
        assert slow_scan["errors"] == []
        slow_wrong = survey.probe(client, node, ("c",), ["x"], 11, False, "last", 9, allow_budget_exceeded=True)
        assert not slow_wrong.get("budgetExceeded")
        assert "row count or continuation differs from DuckDB" in slow_wrong["errors"]

    # Absent failure marks keyResults failed.
    extensions = {
        survey.INDEX_EXTENSION_KEY: {
            "indexes": [
                {"dataset": "cms-open-payments-summaries", "columns": ["npi"]},
                {"dataset": "indexed-table", "columns": ["item_id"]},
            ]
        }
    }
    snapshot, nodes, specs = _make_survey_fixture(extensions=extensions)
    _patch_survey_fixture(monkeypatch, nodes, specs)
    paths = {
        "cms-open-payments-summaries": "key-index",
        "indexed-table": "key-index",
        "court-opinion-clusters": "scan",
    }
    clock2 = iter([float(i) for i in range(100)])
    monkeypatch.setattr(survey.time, "monotonic", lambda: next(clock2))

    def absent_fail_and_bad_real(request):
        import json

        payload = json.loads(request.content)
        alias = payload["datasetId"].removeprefix("urn:spicy-regs:dataset:")
        filt = payload["filters"][0]["value"]
        if alias == "indexed-table" and filt == survey.ABSENT["string"]:
            return httpx.Response(200, json={"status": "unknown", "error": "bad"})
        if alias == "court-opinion-clusters" and filt != survey.ABSENT["string"]:
            return httpx.Response(
                200,
                json={
                    "status": "ok",
                    "binding": {k: payload[k] for k in ("datasetId", "versionId", "representationId", "releaseId")},
                    "columns": ["court_id"],
                    "rows": [],
                    "returned": 0,
                    "total": 6,
                    "hasMore": True,
                    "continuation": "more",
                    "readEvidence": {"details": {"accessPath": "scan", "rowGroupsTotal": 541}},
                },
            )
        return _mock_viewer(specs, paths).handle_request(request)

    report: dict[str, Any] = {"requests": [], "errors": []}
    with httpx.Client(transport=httpx.MockTransport(absent_fail_and_bad_real), base_url=survey.VIEWER) as client:
        survey.survey(client, None, tmp_path, snapshot, report)
    by_key = {k["dataset"]: k for k in report["keyResults"]}
    assert by_key["indexed-table"]["absentOk"] is False
    assert by_key["indexed-table"]["absentErrors"] == ["lookup did not succeed"]
    assert by_key["indexed-table"]["countVerification"] == "failed"
    assert by_key["indexed-table"]["exactCountVerified"] is False
    assert by_key["court-opinion-clusters"]["countVerification"] == "failed"
    assert report["counts"]["failed"] == 2


def test_survey_missing_index_extension_retains_unaffected_results(monkeypatch, tmp_path):
    snapshot, nodes, specs = _make_survey_fixture(include_extensions=False)
    _patch_survey_fixture(monkeypatch, nodes, specs)
    paths = {
        "cms-open-payments-summaries": "scan",
        "indexed-table": "key-index",
        "court-opinion-clusters": "scan",
    }
    report = {"requests": [], "errors": []}
    with httpx.Client(transport=_mock_viewer(specs, paths), base_url=survey.VIEWER) as client:
        survey.survey(client, None, tmp_path, snapshot, report)
    assert f"Missing {survey.INDEX_EXTENSION_KEY} extension metadata" in report["errors"]
    assert any("cms-open-payments-summaries.npi" in err for err in report["errors"])
    unaffected = [
        r for r in report["requests"] if r["dataset"] in ("indexed-table", "court-opinion-clusters")
    ]
    assert unaffected and all(r["errors"] == [] for r in unaffected)


def test_survey_reports_missing_second_key_and_keeps_scan_control_passing(monkeypatch, tmp_path):
    extensions = {
        survey.INDEX_EXTENSION_KEY: {
            "indexes": [
                {"dataset": "indexed-table", "columns": ["item_id"]},
                {"dataset": "", "columns": []},
            ]
        }
    }
    snapshot, nodes, specs = _make_survey_fixture(extensions=extensions)
    _patch_survey_fixture(monkeypatch, nodes, specs)
    paths = {
        "cms-open-payments-summaries": "scan",
        "indexed-table": "key-index",
        "court-opinion-clusters": "scan",
    }
    report = {"requests": [], "errors": []}
    with httpx.Client(transport=_mock_viewer(specs, paths), base_url=survey.VIEWER) as client:
        survey.survey(client, None, tmp_path, snapshot, report)
    assert any(
        "cms-open-payments-summaries.npi" in err and "SECOND_KEYS" in err for err in report["errors"]
    )
    assert any(f"Invalid {survey.INDEX_EXTENSION_KEY} entry" in err for err in report["errors"])
    cms_reqs = [r for r in report["requests"] if r["dataset"] == "cms-open-payments-summaries"]
    assert cms_reqs and all("missing or unexpected access path" in r["errors"] for r in cms_reqs)
    control = [r for r in report["requests"] if r["dataset"] == "court-opinion-clusters"]
    assert control and all(r["errors"] == [] for r in control)
    indexed = [r for r in report["requests"] if r["dataset"] == "indexed-table"]
    assert indexed and all(r["errors"] == [] for r in indexed)
