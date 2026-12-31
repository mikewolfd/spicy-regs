"""The daily posting series and the monthly index share the published SpicyGov rows."""

from datetime import date
from typing import Any
import json

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from rulespec_artifacts import LocalMemberSource, iter_member_descriptors

from spicy_regs import ddk_bridge, explorer_metadata, generations, odcs_contracts
from spicy_regs.comments_health import check_comments
from spicy_regs.pipelines.comments_generation import build_comments_generation
from spicy_regs.sources import publication
from spicy_regs.transforms import build_docket_daily_comment_volume as volume
from spicy_regs.transforms.regulations_receipts import policy


def _comments(path, groups):
    rows = [
        {"comment_id": str(i), "docket_id": docket, "agency_code": agency, "posted_date": posted,
         "receive_date": "1995-01-07", "duplicate_comments": 150}
        for i, (docket, agency, posted) in enumerate(groups)
    ]
    pq.write_table(pa.Table.from_pylist(rows, schema=policy("comments").subject_schema), path)


def _build(con, root):
    con.from_parquet(str(root / "comments.parquet")).create_view("held")
    return volume.build_comment_counts(con, "SELECT * FROM held", root)


def test_posted_records_keep_monthly_unknowns_and_use_utc_days(tmp_path):
    _comments(tmp_path / "comments.parquet", [
        ('"D-1"', "EPA", "2025-02-01T00:00:00Z"),
        ("D-1", "EPA", "2025-02-01"),
        ("D-1", "EPA", "2025-02-01T05:00:00Z"),
        ("D-1", "ABC", "2025-01-31T22:00:00-05:00"),
        ("D-1", "ABC", "2025-03-01T00:15:00+02:00"),
        ("D-2", "FAA", "1900-04-10"),
        ("D-2", "FAA", "1990-01-01"),
        ("D-1", "EPA", None),
        (None, "EPA", "2025-02-01"),
        (None, "EPA", None),
        ("D-2", "FAA", "0000-12-30T00:00:00Z"),
        ("D-2", "FAA", "1899-12-31"),
        ("D-2", "FAA", "10000-01-01"),
    ])
    with duckdb.connect() as con:
        con.execute("SET TimeZone='Europe/Berlin'")
        index, daily = _build(con, tmp_path)
        con.from_parquet(str(index)).create_view("monthly")
        assert check_comments(con, "SELECT * FROM held", "SELECT * FROM monthly") == []
        assert con.execute("SELECT sum(row_count) FROM monthly").fetchone() == (13,)
        assert con.execute("SELECT sum(row_count) FROM monthly WHERE year IS NULL").fetchone() == (2,)
        assert con.execute("SELECT sum(row_count) FROM monthly WHERE year = 0").fetchone() == (1,)
        assert con.execute("SELECT sum(row_count) FROM monthly WHERE docket_id IS NULL").fetchone() == (2,)
        # UTC shifts can cross into an adjacent month while the index keeps the source month.
        assert con.execute("SELECT month, row_count FROM monthly WHERE agency_code='ABC' ORDER BY month").fetchall() == [
            (1, 1), (3, 1)]
    assert daily.name == volume.OUTPUT
    assert pq.read_schema(daily) == volume.SCHEMA
    assert pq.read_table(daily).to_pylist() == [
        {"docket_id": "D-1", "agency_code": "ABC", "day": date(2025, 2, 1), "comment_count": 4},
        {"docket_id": "D-1", "agency_code": "ABC", "day": date(2025, 2, 28), "comment_count": 1},
        {"docket_id": "D-2", "agency_code": "FAA", "day": date(1990, 1, 1), "comment_count": 1},
    ]


def test_empty_chart_is_distinct_from_invalid_source(tmp_path):
    path = tmp_path / "comments.parquet"
    _comments(path, [(None, "EPA", None), ("EPA-1", "EPA", "0000-12-30T00:00:00Z")])
    with duckdb.connect() as con:
        index, daily = _build(con, tmp_path)
        assert pq.read_table(daily).num_rows == 0 and pq.read_schema(daily) == volume.SCHEMA
        assert pq.read_table(index).num_rows == 2
    for row in [("EPA-1", None, "2025-01-01"), ("EPA-1", "EPA", "invalid")]:
        _comments(path, [row])
        with duckdb.connect() as con, pytest.raises(ValueError, match="invalid coordinates"):
            _build(con, tmp_path)


def test_reconciliation_refuses_equal_total_wrong_docket_and_removes_scratch(tmp_path, monkeypatch):
    _comments(tmp_path / "comments.parquet", [("EPA-1", "EPA", "2025-02-01T00:15:00+02:00")])
    write = volume.write_query

    def damage(relation, path, **options):
        write(relation, path, **options)
        if path.name == volume.OUTPUT:
            table = pq.read_table(path)
            pq.write_table(table.set_column(0, "docket_id", pa.array(["WRONG"])), path)

    monkeypatch.setattr(volume, "write_query", damage)
    with duckdb.connect() as con:
        with pytest.raises(ValueError, match="disagrees with comments_index"):
            _build(con, tmp_path)
        assert con.execute("SHOW TABLES").fetchall() == [("held",)]


def test_one_docket_uses_small_sorted_row_groups(tmp_path):
    with duckdb.connect() as con:
        _, daily = volume.build_comment_counts(con, """
            SELECT i::VARCHAR AS comment_id, 'EPA' AS agency_code,
                   printf('EPA-%05d', i) AS docket_id, '2025-02-01' AS posted_date
            FROM range(17000) t(i)
        """, tmp_path)
    metadata = pq.ParquetFile(daily).metadata
    assert metadata.num_row_groups >= 2
    assert metadata.row_group(0).column(0).statistics.max < metadata.row_group(1).column(0).statistics.min


def _published_comments(root, *, legacy):
    comments = root / "comments.parquet"
    _comments(comments, [("EPA-1", "EPA", "2025-01-31T22:00:00-05:00")])
    with duckdb.connect() as con:
        index, daily = _build(con, root)
    if legacy:
        generation = root / "prior"
        generations.build_generation(generation, family="comments", files=[comments, index],
                                     expected_keys=[comments.name, index.name])
    else:
        generation = build_comments_generation(root, {"comments": comments, "index": index, "daily": daily})
    artifact = generations.verify_generation(generation)
    entry = publication.generation_entry(artifact, iter_member_descriptors(artifact, LocalMemberSource(generation)))
    entry["publishedAt"] = "2026-12-15T10:00:00Z"
    selected = publication.empty_index()
    selected["version"] = 2
    selected["families"]["comments"] = entry
    return generation, selected


@pytest.mark.parametrize("legacy", [True, False])
def test_bridge_uses_only_the_tables_in_the_verified_generation(tmp_path, legacy):
    directory, selected = _published_comments(tmp_path, legacy=legacy)
    entry = selected["families"]["comments"]

    class LocalFetcher(ddk_bridge.AnonymousPublicFetcher):
        def __call__(self, rel_key: str) -> tuple[bytes, str | None]:
            if rel_key == publication.INDEX_V2_KEY:
                return json.dumps(selected).encode(), None
            assert rel_key == entry["prefix"] + "/artifact.json"
            return (directory / "artifact.json").read_bytes(), None

    def collect():
        return ddk_bridge.collect_pilot_external_tables(families=("comments",), fetcher=LocalFetcher())

    collection = collect()
    schemas = dict(collection.declared_schemas)
    assert set(schemas) == {key.removesuffix(".parquet") for key in entry["tables"]}
    odcs_contracts.verify_parquet_schema_parity(schemas, {name: directory / f"{name}.parquet" for name in schemas})
    name = volume.OUTPUT.removesuffix(".parquet")
    if legacy:
        assert name not in schemas
        return
    assert schemas[name] == volume.SCHEMA
    table = explorer_metadata.build_bundle(selected)["tables"][name]
    assert table["metadataStatus"] == table["sourceStatus"] == "documented"
    entry["tables"][volume.OUTPUT]["sha256"] = "invalid"
    with pytest.raises(ddk_bridge.BridgeError, match="sha256"):
        collect()
    del entry["tables"][volume.OUTPUT]
    with pytest.raises(ddk_bridge.BridgeError, match="Missing daily table"):
        collect()


@pytest.mark.parametrize("legacy", [True, False])
def test_mcp_binds_the_selected_daily_file_only(tmp_path, monkeypatch, legacy):
    from spicy_regs import mcp_server
    from tests.test_generation_mcp import connection_fixture

    directory, selected = _published_comments(tmp_path, legacy=legacy)
    entry = selected["families"]["comments"]
    name = volume.OUTPUT.removesuffix(".parquet")
    locations = {f"{entry['prefix']}/{key}": directory / key for key in entry["tables"]}
    # A stray file at a fixed URL must not supply a series for an old generation.
    locations[volume.OUTPUT] = tmp_path / volume.OUTPUT
    monkeypatch.setattr(mcp_server, "DATA_DIR", None)
    built = connection_fixture(monkeypatch, selected, locations, tables=(name,))
    mcp_server._build_connection()
    con, = built
    try:
        assert f"{mcp_server.R2_BASE_URL}/{volume.OUTPUT}" not in con.seen
        if legacy:
            assert name not in mcp_server._available_tables(con.cursor())
        else:
            assert con.inner.execute("""
                SELECT day, comment_count FROM docket_daily_comment_volume WHERE docket_id = 'EPA-1'
            """).fetchall() == [(date(2025, 2, 1), 1)]
    finally:
        con.close()


def test_live_bridge_can_upgrade_but_not_drop_daily_counts(tmp_path):
    pytest.importorskip("ddk")
    from tests.test_ddk_bridge import _LoopbackR2Server, _seed_pilot_subset_bucket

    with _LoopbackR2Server(require_explicit_ua=True) as server:
        _seed_pilot_subset_bucket(server, families=("dockets",))
        adapter = ddk_bridge.Boto3BridgeStorageAdapter(server, bucket="spicy-regs")
        options: dict[str, Any] = dict(families=("comments", "dockets"), public_base_url=server.base_url, allow_insecure_http=True)

        def seed(legacy):
            root = tmp_path / ("old" if legacy else "new")
            root.mkdir()
            directory, selected = _published_comments(root, legacy=legacy)
            entry = selected["families"]["comments"]
            index = json.loads(server.objects[publication.INDEX_V2_KEY])
            index["families"]["comments"] = entry
            server.seed(publication.INDEX_V2_KEY, json.dumps(index).encode())
            for file in directory.iterdir():
                if file.is_file():
                    server.seed(entry["prefix"] + "/" + file.name, file.read_bytes())

        def publish():
            return ddk_bridge.publish_bridge(storage=adapter, purge_pointer_cache=False, **options)

        seed(True)
        old_index = server.objects[publication.INDEX_V2_KEY]
        prior = publish()
        seed(False)
        name = volume.OUTPUT.removesuffix(".parquet")
        for full in (False, True):
            read = ddk_bridge.verify_live_bridge_readback(**options, verify_member_bytes=full)
            assert read["release_id"] == prior["release_id"]
            assert name not in read["verified_schemas"]
        current = publish()
        read = ddk_bridge.verify_live_bridge_readback(**options)
        assert read["release_id"] == current["release_id"]
        assert name in read["verified_schemas"]
        pointer = server.objects[ddk_bridge.BRIDGE_POINTER_KEY]
        with pytest.raises(ddk_bridge.BridgeError, match=f"previously published.*{name}"):
            ddk_bridge.publish_bridge(
                storage=adapter, expected_prior_release_id=current["release_id"], purge_pointer_cache=False,
                public_base_url=server.base_url, allow_insecure_http=True, families=("dockets",),
            )
        assert server.objects[ddk_bridge.BRIDGE_POINTER_KEY] == pointer
        server.seed(publication.INDEX_V2_KEY, old_index)
        with pytest.raises(ddk_bridge.BridgeError, match="previously published"):
            publish()
        assert server.objects[ddk_bridge.BRIDGE_POINTER_KEY] == pointer
