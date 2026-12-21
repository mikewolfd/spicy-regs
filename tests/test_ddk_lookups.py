"""Offline coverage of the daily SpicyGov lookup survey."""

import duckdb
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


def test_sample_picks_a_frequent_key_from_the_prefix_but_counts_all_rows():
    with duckdb.connect(config={"threads": 1}) as db:
        db.execute("CREATE TABLE source_keys AS SELECT 'first' AS code FROM range(65536)")
        db.execute("INSERT INTO source_keys SELECT 'later' FROM range(65538)")
        db.execute("INSERT INTO source_keys VALUES ('first')")
        real, count, _ = survey.sample(db, ("code",), {"code": "string"})
        assert (real, count) == (["first"], 65537)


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
        "total": 2,  # The viewer reports just one extra row when more are available.
        "hasMore": True,
        "continuation": "more",
        "nextCursor": "cursor",
        "outcome": "more",
        "readEvidence": {"details": {"accessPath": "key-index"}},
    }
    return body, request


def test_page_accepts_one_extra_row_and_enforces_time_limit(page):
    body, request = page
    assert survey.check_page(body, request, count=30, indexed=True, seconds=8.0) == []
    assert survey.check_page(body, request, count=30, indexed=True, seconds=8.001)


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
        {"total": 30},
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


def test_expected_release_must_reach_the_viewer(monkeypatch):
    import httpx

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
