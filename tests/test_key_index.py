"""Tests for sorted key-locator Parquet indexes (spicy_regs.key_index, ss-ejyi)."""

from __future__ import annotations

import hashlib
import http.server
import importlib.util
import io
import json
import os
import threading
import warnings
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs import key_index, parquet_layout

_spec = importlib.util.spec_from_file_location(
    "publish_key_indexes", Path(__file__).parents[1] / "scripts/publish_key_indexes.py"
)
assert _spec and _spec.loader
publisher = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(publisher)


def _write_member(path: Path, table: pa.Table, *, row_group_size: int = 256) -> key_index.KeyIndexMember:
    with parquet_layout.ParquetWriter(path, table.schema, compression="zstd") as writer:
        writer.write_table(table, row_group_size=row_group_size)
    digest = "sha256:" + hashlib.sha256(path.read_bytes()).hexdigest()
    return key_index.KeyIndexMember(
        source=str(path),
        sha256=digest,
        rows=table.num_rows,
        byte_size=path.stat().st_size,
    )


def test_identity_columns_resolves_congress_bills():
    assert key_index.identity_columns("congress_bills", ["bill_id", "title"]) == ("bill_id",)
    assert key_index.identity_columns("congress_bills", ["title"]) == ()


def test_single_column_key_index_maps_every_row_and_forces_payload_named_stats(tmp_path: Path):
    # Payload-named identity column ("url") is normally omitted from statistics by parquet_layout._statistics.
    rows = [(f"https://example.gov/doc/{999 - i:04d}", f"body-{i}") for i in range(600)]
    src_tbl = pa.table({"url": [r[0] for r in rows], "body": [r[1] for r in rows]})
    member = _write_member(tmp_path / "gao_decisions.parquet", src_tbl, row_group_size=200)

    out = tmp_path / "gao_decisions.key_index.parquet"
    receipt = key_index.build_key_index(
        [member],
        out,
        table="gao_decisions",
        identity=["url"],
        row_group_rows=200,
        max_rows_per_page=64,
    )

    assert receipt.rows == 600
    assert receipt.null_keys == 0
    assert receipt.duplicate_keys == 0
    assert receipt.disjoint_leading is True
    assert receipt.row_groups == 3

    idx_tbl = pq.read_table(out)
    assert idx_tbl.column_names == ["url", "__row_pos"]
    # Every __row_pos points directly to the exact original row in the untouched source file.
    for url, pos in zip(idx_tbl.column("url").to_pylist(), idx_tbl.column("__row_pos").to_pylist(), strict=True):
        assert rows[pos][0] == url

    # Footer metadata binds exact target member sha256, rows, and byteSize, and stats exist on "url".
    pf = pq.ParquetFile(out)
    meta = json.loads(pf.metadata.metadata[key_index.KEY_INDEX_FOOTER_KEY].decode("utf-8"))
    assert meta["version"] == 1
    assert meta["table"] == "gao_decisions"
    assert meta["identity"] == ["url"]
    assert meta["members"] == [member.binding_dict()]
    for g in range(pf.metadata.num_row_groups):
        assert pf.metadata.row_group(g).column(0).statistics.has_min_max is True


def test_arrow_and_duckdb_out_of_core_paths_match_on_utf8_nulls_and_duplicates(tmp_path: Path):
    keys = ["b", "a", None, "é", "z", "a", "😀", "\ufffd", "a", None]
    tbl = pa.table({"id": keys, "payload": [f"p{i}" for i in range(len(keys))]})
    member = _write_member(tmp_path / "utf8.parquet", tbl, row_group_size=4)

    with warnings.catch_warnings(record=True) as arrow_warns:
        warnings.simplefilter("always")
        r_arrow = key_index.build_key_index(
            [member],
            tmp_path / "arrow.key_index.parquet",
            table="utf8_test",
            identity=["id"],
            row_group_rows=4,
            max_rows_per_page=2,
            out_of_core_threshold_rows=100,
        )

    with warnings.catch_warnings(record=True) as duck_warns:
        warnings.simplefilter("always")
        r_duck = key_index.build_key_index(
            [member],
            tmp_path / "duckdb.key_index.parquet",
            table="utf8_test",
            identity=["id"],
            row_group_rows=4,
            max_rows_per_page=2,
            out_of_core_threshold_rows=0,
        )

    assert r_arrow.null_keys == 2
    assert r_arrow.duplicate_keys == 2  # three "a" rows => 2 adjacent duplicates
    assert r_duck.null_keys == r_arrow.null_keys
    assert r_duck.duplicate_keys == r_arrow.duplicate_keys
    assert any("duplicate-key" in str(w.message) for w in arrow_warns)
    assert any("duplicate-key" in str(w.message) for w in duck_warns)

    t_arrow = pq.read_table(tmp_path / "arrow.key_index.parquet")
    t_duck = pq.read_table(tmp_path / "duckdb.key_index.parquet")
    assert t_arrow.equals(t_duck), f"Arrow vs DuckDB mismatch:\n{t_arrow.to_pydict()}\nvs\n{t_duck.to_pydict()}"
    assert t_arrow.column("id").to_pylist() == ["a", "a", "a", "b", "z", "é", "\ufffd", "😀", None, None]


def test_multipart_with_empty_member_and_cross_member_duplicate(tmp_path: Path):
    m0_tbl = pa.table({"id": ["k-3", "k-1", "dup"], "val": ["a", "b", "c"]})
    empty_tbl = pa.table({"id": pa.array([], type=pa.string()), "val": pa.array([], type=pa.string())})
    m2_tbl = pa.table({"id": ["k-2", "dup", "k-0"], "val": ["d", "e", "f"]})

    m0 = _write_member(tmp_path / "part-0.parquet", m0_tbl)
    m1 = _write_member(tmp_path / "part-1.parquet", empty_tbl)
    m2 = _write_member(tmp_path / "part-2.parquet", m2_tbl)

    # Exercise both Arrow and DuckDB on multipart input including an empty middle member.
    for threshold, name in [(100, "arrow"), (0, "duck")]:
        out = tmp_path / f"multi-{name}.key_index.parquet"
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            receipt = key_index.build_key_index(
                [m0, m1, m2],
                out,
                table="multi",
                identity=["id"],
                out_of_core_threshold_rows=threshold,
            )
        assert receipt.rows == 6
        assert receipt.duplicate_keys == 1
        idx = pq.read_table(out).to_pydict()
        # Global positions: m0 is [0,1,2], m1 is empty, m2 is [3,4,5].
        flat = ["k-3", "k-1", "dup", "k-2", "dup", "k-0"]
        assert idx["id"] == ["dup", "dup", "k-0", "k-1", "k-2", "k-3"]
        for k, pos in zip(idx["id"], idx["__row_pos"], strict=True):
            assert flat[pos] == k


def test_composite_constant_leading_column_and_empty_and_single_row(tmp_path: Path):
    comp_tbl = pa.table({
        "source_sha": ["sha-const"] * 10,
        "line_num": pa.array(list(reversed(range(10))), type=pa.int32()),
        "text": [f"t-{i}" for i in range(10)],
    })
    m_comp = _write_member(tmp_path / "comp.parquet", comp_tbl)
    r_comp = key_index.build_key_index(
        [m_comp],
        tmp_path / "comp.key_index.parquet",
        table="comp",
        identity=["source_sha", "line_num"],
        row_group_rows=5,
        max_rows_per_page=2,
    )
    assert r_comp.rows == 10
    assert r_comp.duplicate_keys == 0
    out_comp = pq.read_table(tmp_path / "comp.key_index.parquet")
    assert out_comp.column("line_num").to_pylist() == list(range(10))
    assert out_comp.column("__row_pos").to_pylist() == list(reversed(range(10)))

    # Empty and single-row tables
    for n, tag in [(0, "zero"), (1, "one")]:
        t = pa.table({"id": pa.array([f"id-{i}" for i in range(n)], type=pa.string())})
        m = _write_member(tmp_path / f"{tag}.parquet", t)
        r = key_index.build_key_index([m], tmp_path / f"{tag}.key_index.parquet", table=tag, identity=["id"])
        assert r.rows == n


def test_manifest_builder_carries_forward_unchanged_and_rebuilds_changed(tmp_path: Path):
    prefix = "generations/bill-family/" + "a" * 64
    (tmp_path / prefix).mkdir(parents=True)
    tbl = pa.table({"bill_id": ["119-hr-2", "119-hr-1"], "title": ["B", "A"]})
    m = _write_member(tmp_path / prefix / "congress_bills.parquet", tbl)

    pub = {
        "families": {
            "bill-family": {
                "prefix": prefix,
                "tables": {
                    "congress_bills.parquet": {
                        "sha256": m.sha256,
                        "rows": m.rows,
                        "byteSize": m.byte_size,
                    }
                },
            }
        }
    }
    meta = {"tables": {"congress_bills": {"recordIdentity": {"columns": ["bill_id"]}}}}

    out_dir = tmp_path / "out"
    manifest1, receipts1 = key_index.build_manifest_for_publication(
        pub, meta, out_dir, tables=["congress_bills"], local_root=tmp_path
    )
    assert len(receipts1) == 1
    assert "congress_bills" in manifest1["tables"]
    assert (out_dir / manifest1["tables"]["congress_bills"]["key"]).exists()

    # Unchanged publication carries forward with 0 rebuilds.
    manifest2, receipts2 = key_index.build_manifest_for_publication(
        pub, meta, out_dir, tables=["congress_bills"], local_root=tmp_path, prior_manifest=manifest1
    )
    assert receipts2 == []
    assert manifest2["tables"]["congress_bills"] == manifest1["tables"]["congress_bills"]

    # Changed table bytes trigger a rebuild.
    tbl2 = pa.table({"bill_id": ["119-hr-3", "119-hr-2", "119-hr-1"], "title": ["C", "B", "A"]})
    m2 = _write_member(tmp_path / prefix / "congress_bills.parquet", tbl2)
    pub["families"]["bill-family"]["tables"]["congress_bills.parquet"] = {
        "sha256": m2.sha256,
        "rows": m2.rows,
        "byteSize": m2.byte_size,
    }
    manifest3, receipts3 = key_index.build_manifest_for_publication(
        pub, meta, out_dir, tables=["congress_bills"], local_root=tmp_path, prior_manifest=manifest2
    )
    assert len(receipts3) == 1
    assert manifest3["tables"]["congress_bills"]["rows"] == 3
    assert manifest3["tables"]["congress_bills"]["sha256"] != manifest1["tables"]["congress_bills"]["sha256"]


@pytest.mark.parametrize("parts", [3, key_index.TWO_PHASE_MEMBER_THRESHOLD + 1])
def test_duckdb_orders_the_rows_of_a_repeated_key_by_position_across_members(tmp_path: Path, parts: int):
    """Both DuckDB routes, one query and the disk-backed two-phase one. Few keys over many rows make ties the rule."""
    rows = 40_000
    keys = [f"k{i * 7 % 5}" for i in range(parts * rows)]
    members = [
        _write_member(tmp_path / f"part-{n}.parquet", pa.table({"id": keys[n * rows : (n + 1) * rows]}), row_group_size=3_000)
        for n in range(parts)
    ]
    out = tmp_path / "ties.parquet"
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        receipt = key_index.build_key_index(members, out, table="ties", identity=["id"], out_of_core_threshold_rows=0)
    assert receipt.duplicate_keys == parts * rows - 5
    built = pq.read_table(out)
    expected = sorted(range(parts * rows), key=lambda position: (keys[position], position))
    assert built.column("__row_pos").to_pylist() == expected
    assert built.column("id").to_pylist() == [keys[position] for position in expected]


def test_statistics_columns_preserves_defaults_and_adds_required():
    schema = pa.schema([("url", pa.string()), ("title", pa.string()), ("raw_json", pa.string())])
    default = parquet_layout._statistics(schema)
    assert "url" not in default
    assert "title" in default
    with_req = parquet_layout.statistics_columns(schema, required=["url", "title"])
    assert "url" in with_req
    assert with_req.count("title") == 1


def test_manifest_builder_resolves_external_member_manifest(tmp_path: Path):
    prefix = "generations/fec-query/" + "b" * 64
    pdir = tmp_path / prefix / "fec_receipts" / "cycle=2026"
    pdir.mkdir(parents=True)
    m0 = _write_member(pdir / "part-000000.parquet", pa.table({"record_id": ["r-2", "r-0"]}))
    m1 = _write_member(pdir / "part-000001.parquet", pa.table({"record_id": ["r-3", "r-1"]}))
    mm_doc = {
        "format": "spicy-artifact-members",
        "formatVersion": "1.0",
        "members": [
            {"role": "table", "objectKey": "fec_receipts/cycle=2026/part-000001.parquet", "sha256": m1.sha256, "byteSize": m1.byte_size, "recordCount": 2},
            {"role": "table", "objectKey": "fec_receipts/cycle=2026/part-000000.parquet", "sha256": m0.sha256, "byteSize": m0.byte_size, "recordCount": 2},
            {"role": "checkpoint", "objectKey": "fec_receipts/checkpoint.parquet", "sha256": "sha256:" + "0" * 64, "byteSize": 10, "recordCount": 2},
        ],
    }
    mm_bytes = json.dumps(mm_doc).encode("utf-8")
    mm_path = tmp_path / prefix / "members.json"
    mm_path.write_bytes(mm_bytes)
    pub = {
        "families": {
            "fec-query": {
                "prefix": prefix,
                "tables": {
                    "fec_receipts.parquet": {
                        "rows": 4,
                        "byteSize": m0.byte_size + m1.byte_size,
                        "memberCount": 2,
                        "memberManifest": {
                            "key": "members.json",
                            "sha256": "sha256:" + hashlib.sha256(mm_bytes).hexdigest(),
                            "byteSize": len(mm_bytes),
                        },
                    }
                },
            }
        }
    }
    meta = {"tables": {"fec_receipts": {"recordIdentity": {"columns": ["record_id"]}}}}
    manifest, receipts = key_index.build_manifest_for_publication(
        pub, meta, tmp_path / "out", tables=["fec_receipts"], local_root=tmp_path
    )
    assert len(receipts) == 1
    assert receipts[0].rows == 4
    # Sorted by objectKey => part-000000 (rows 0,1: r-2,r-0) then part-000001 (rows 2,3: r-3,r-1).
    idx = pq.read_table(tmp_path / "out" / manifest["tables"]["fec_receipts"]["key"]).to_pydict()
    assert idx == {"record_id": ["r-0", "r-1", "r-2", "r-3"], "__row_pos": [1, 3, 0, 2]}


def test_partial_manifest_preserves_untouched_tables_and_rejects_typos(tmp_path: Path):
    prefix = "generations/demo/" + "c" * 64
    (tmp_path / prefix).mkdir(parents=True)
    m_a = _write_member(tmp_path / prefix / "alpha.parquet", pa.table({"id": ["a2", "a1"]}))
    m_b = _write_member(tmp_path / prefix / "beta.parquet", pa.table({"id": ["b2", "b1"]}))
    pub = {
        "families": {
            "demo": {
                "prefix": prefix,
                "tables": {
                    "alpha.parquet": {"sha256": m_a.sha256, "rows": m_a.rows, "byteSize": m_a.byte_size},
                    "beta.parquet": {"sha256": m_b.sha256, "rows": m_b.rows, "byteSize": m_b.byte_size},
                },
            }
        }
    }
    meta = {
        "tables": {
            "alpha": {"recordIdentity": {"columns": ["id"]}},
            "beta": {"recordIdentity": {"columns": ["id"]}},
        }
    }
    out_dir = tmp_path / "out"
    m1, _ = key_index.build_manifest_for_publication(pub, meta, out_dir, tables=["alpha", "beta"], local_root=tmp_path)
    assert set(m1["tables"]) == {"alpha", "beta"}

    # Partial update for only "alpha" keeps "beta" intact.
    m2, _ = key_index.build_manifest_for_publication(
        pub, meta, out_dir, tables=["alpha"], local_root=tmp_path, prior_manifest=m1
    )
    assert set(m2["tables"]) == {"alpha", "beta"}
    assert m2["tables"]["beta"] == m1["tables"]["beta"]

    # Explicit replace_manifest=True drops untouched tables.
    m3, _ = key_index.build_manifest_for_publication(
        pub, meta, out_dir, tables=["alpha"], local_root=tmp_path, prior_manifest=m1, replace_manifest=True
    )
    assert set(m3["tables"]) == {"alpha"}

    # Unknown / typo'd table name raises rather than silently succeeding.
    with pytest.raises(ValueError, match="not found in publication"):
        key_index.build_manifest_for_publication(pub, meta, out_dir, tables=["does_not_exist"], local_root=tmp_path)


def test_local_sha_mismatch_and_special_types_and_multi_rg_duckdb(tmp_path: Path):
    # Local SHA-256 mismatch is refused.
    m = _write_member(tmp_path / "m.parquet", pa.table({"id": ["b", "a"]}))
    bad = key_index.KeyIndexMember(source=m.source, sha256="sha256:" + "f" * 64, rows=m.rows, byte_size=m.byte_size)
    with pytest.raises(ValueError, match="sha256"):
        key_index.build_key_index([bad], tmp_path / "bad.parquet", table="m", identity=["id"])

    # Float identity is rejected.
    m_flt = _write_member(tmp_path / "flt.parquet", pa.table({"x": pa.array([1.5, -0.0], type=pa.float64())}))
    with pytest.raises(ValueError, match="Floating-point"):
        key_index.build_key_index([m_flt], tmp_path / "flt.idx.parquet", table="flt", identity=["x"])

    # Dictionary-encoded identity + nullability difference across members.
    dict_arr = pa.array(["z", "a", "m", "a"]).dictionary_encode()
    m_d0 = _write_member(tmp_path / "d0.parquet", pa.table([dict_arr], schema=pa.schema([pa.field("id", dict_arr.type, nullable=False)])))
    m_d1 = _write_member(tmp_path / "d1.parquet", pa.table({"id": pa.array(["b", None], type=pa.string())}))
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        r_dict = key_index.build_key_index([m_d0, m_d1], tmp_path / "dict.idx.parquet", table="d", identity=["id"])
    assert r_dict.rows == 6
    assert r_dict.null_keys == 1
    assert r_dict.duplicate_keys == 1
    assert pq.read_table(tmp_path / "dict.idx.parquet").column("id").to_pylist() == ["a", "a", "b", "m", "z", None]

    # timestamp[ns] identity works cleanly on both Arrow and DuckDB paths.
    ts_vals = pa.array([1_700_000_002_000_000_000, 1_700_000_001_000_000_000, None], type=pa.timestamp("ns"))
    m_ts = _write_member(tmp_path / "ts.parquet", pa.table({"ts": ts_vals}))
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        r_ts_a = key_index.build_key_index([m_ts], tmp_path / "ts_a.idx.parquet", table="ts", identity=["ts"], out_of_core_threshold_rows=100)
        r_ts_d = key_index.build_key_index([m_ts], tmp_path / "ts_d.idx.parquet", table="ts", identity=["ts"], out_of_core_threshold_rows=0)
    assert r_ts_a.null_keys == 1 and r_ts_d.null_keys == 1
    assert pq.read_table(tmp_path / "ts_a.idx.parquet").equals(pq.read_table(tmp_path / "ts_d.idx.parquet"))

    # Multi-row-group composite DuckDB path preserves footer metadata across early flushes.
    n = 120
    m_comp = _write_member(
        tmp_path / "comp_duck.parquet",
        pa.table({"g": ["g1" if i % 2 == 0 else "g0" for i in range(n)], "k": pa.array(list(reversed(range(n))), type=pa.int32())}),
    )
    r_cd = key_index.build_key_index(
        [m_comp],
        tmp_path / "comp_duck.idx.parquet",
        table="comp_duck",
        identity=["g", "k"],
        row_group_rows=30,
        max_rows_per_page=10,
        out_of_core_threshold_rows=0,
    )
    assert r_cd.row_groups == 4
    pf = pq.ParquetFile(tmp_path / "comp_duck.idx.parquet")
    assert key_index.KEY_INDEX_FOOTER_KEY in pf.metadata.metadata


def test_remote_http_member_sends_custom_user_agent_and_verifies_size(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("NO_PROXY", "127.0.0.1,localhost")
    monkeypatch.setenv("no_proxy", "127.0.0.1,localhost")
    m = _write_member(tmp_path / "remote.parquet", pa.table({"id": ["r-3", "r-1", "r-2"]}))
    data = Path(m.source).read_bytes()
    seen_ua: list[str] = []

    class Handler(http.server.BaseHTTPRequestHandler):
        def log_message(self, format, *args):
            pass

        def do_HEAD(self):
            seen_ua.append(self.headers.get("User-Agent", ""))
            self.send_response(200)
            self.send_header("Content-Length", str(len(data)))
            self.send_header("ETag", '"r-v1"')
            self.send_header("Accept-Ranges", "bytes")
            self.end_headers()

        def do_GET(self):
            seen_ua.append(self.headers.get("User-Agent", ""))
            rng = self.headers.get("Range")
            if rng and rng.startswith("bytes="):
                s, e = rng[6:].split("-")
                start = int(s)
                end = int(e) if e else len(data) - 1
                chunk = data[start : end + 1]
                self.send_response(206)
                self.send_header("Content-Range", f"bytes {start}-{end}/{len(data)}")
                self.send_header("Content-Length", str(len(chunk)))
                self.send_header("ETag", '"r-v1"')
                self.end_headers()
                self.wfile.write(chunk)
            else:
                self.send_response(200)
                self.send_header("Content-Length", str(len(data)))
                self.send_header("ETag", '"r-v1"')
                self.end_headers()
                self.wfile.write(data)

    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    try:
        url = f"http://127.0.0.1:{srv.server_address[1]}/remote.parquet"
        rm = key_index.KeyIndexMember(source=url, sha256=m.sha256, rows=m.rows, byte_size=m.byte_size)
        out = tmp_path / "remote.idx.parquet"
        receipt = key_index.build_key_index([rm], out, table="remote", identity=["id"], user_agent="test-key-index-ua/1.0")
        assert receipt.rows == 3
        assert pq.read_table(out).to_pydict() == {"id": ["r-1", "r-2", "r-3"], "__row_pos": [1, 2, 0]}
        assert seen_ua and all("test-key-index-ua/1.0" in ua for ua in seen_ua), f"Unexpected UAs: {seen_ua}"
    finally:
        srv.shutdown()
        srv.server_close()


def test_two_phase_disk_backed_duckdb_matches_arrow(tmp_path: Path):
    # 6 members exceeds TWO_PHASE_MEMBER_THRESHOLD (4), exercising batched work.duckdb ingest + threads=2 sort.
    members = []
    for i in range(6):
        keys = [f"k-{5 - i}-{j:02d}" for j in reversed(range(5))]
        members.append(_write_member(tmp_path / f"part-{i}.parquet", pa.table({"id": keys})))

    out_arrow = tmp_path / "arrow.idx.parquet"
    out_duck = tmp_path / "duck.idx.parquet"
    r_arrow = key_index.build_key_index(members, out_arrow, table="six", identity=["id"], out_of_core_threshold_rows=100)
    r_duck = key_index.build_key_index(members, out_duck, table="six", identity=["id"], out_of_core_threshold_rows=0)

    assert r_arrow.rows == 30 and r_duck.rows == 30
    assert pq.read_table(out_arrow).equals(pq.read_table(out_duck))


class _Bucket:
    """The R2 calls the publisher makes, over a dict. ``manifests`` keeps every published manifest in order."""

    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}
        self.manifests: list[dict] = []
        self.meta = self.events = self

    def register(self, *args) -> None:
        pass

    def get_object(self, *, Bucket, Key):
        if Key not in self.objects:
            raise publisher.ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
        return {"Body": io.BytesIO(self.objects[Key])}

    def head_object(self, *, Bucket, Key):
        if Key not in self.objects:
            raise publisher.ClientError({"Error": {"Code": "404"}}, "HeadObject")
        return {"ContentLength": len(self.objects[Key])}

    def put_object(self, *, Bucket, Key, Body, **kwargs) -> None:
        self.objects[Key] = Body
        self.manifests.append(json.loads(Body))

    def upload_file(self, path, bucket, key, ExtraArgs) -> None:
        self.objects[key] = Path(path).read_bytes()


@pytest.fixture
def publish(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]):
    """Run the real publisher against a dict bucket: ``publish(tables, *args)`` -> exit code, manifest, summary, bucket.

    ``tables`` maps a table to its rows. Alpha and beta have the identity ``id`` and the second key ``grp``.
    """
    from spicy_regs.sources import r2

    bucket = _Bucket()
    members = key_index._table_members_from_publication
    monkeypatch.setattr(key_index, "SECOND_KEYS", (("alpha", ("grp",)), ("beta", ("grp",))))
    monkeypatch.setattr(
        key_index, "_table_members_from_publication",
        lambda *args, local_root, **kwargs: members(*args, local_root=tmp_path, **kwargs),
    )
    monkeypatch.setattr(r2, "get_r2_client", lambda: bucket)
    monkeypatch.setattr(r2, "require_credentials", lambda purpose: None)
    monkeypatch.setenv("R2_BUCKET_NAME", "bucket")

    def run(tables: dict[str, dict[str, list]], *args: str):
        entries = {}
        (tmp_path / "gen").mkdir(exist_ok=True)
        for name, columns in tables.items():
            m = _write_member(tmp_path / "gen" / f"{name}.parquet", pa.table(columns))
            entries[f"{name}.parquet"] = {
                "sha256": m.sha256, "rows": m.rows, "byteSize": m.byte_size,
                "columns": [[column, "VARCHAR"] for column in columns],
            }
        identities = {name: {"recordIdentity": {"columns": ["id"]}} for name in tables}
        bucket.objects[publisher.INDEX_V2_KEY] = json.dumps(
            {"families": {"demo": {"prefix": "gen", "tables": entries}}}
        ).encode()
        bucket.objects[publisher.EXPLORER_METADATA_KEY] = json.dumps({"tables": identities}).encode()
        out = tmp_path / "out.json"
        capsys.readouterr()
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")  # a repeated key warns
            code = publisher.main(["--publish", "--no-purge", "--workers", "1", "--output", str(out), *args])
        printed = capsys.readouterr().out
        return code, json.loads(out.read_text()), json.loads(printed[printed.index("\n{") :]), bucket

    return run


ALPHA = {"id": ["a1", "a2", "a3"], "grp": ["g2", "g1", "g2"]}
BETA = {"id": ["b1", "b2"], "grp": ["h1", "h2"]}


def test_second_keys_get_their_own_section_and_leave_tables_as_it_was(publish):
    code, manifest, summary, bucket = publish({"alpha": ALPHA, "beta": BETA})
    assert code == 0 and summary["built"] == 4
    assert bucket.manifests[-1] == manifest
    # spicygov.ai reads ``tables``: original fields stay first in order, followed by truthful unique & footerSha256.
    assert list(manifest) == ["format", "version", "generatedAt", "tables", "secondKeys"]
    assert list(manifest["tables"]) == ["alpha", "beta"]
    for entry in manifest["tables"].values():
        assert list(entry) == ["key", "sha256", "byteSize", "rows", "identity", "members", "unique", "footerSha256"]
        assert entry["identity"] == ["id"]
        assert entry["unique"] is True
        assert len(entry["footerSha256"]) == 64

    second = manifest["secondKeys"]
    assert {name: (e["identity"], e["rows"], e["unique"]) for name, e in second.items()} == {
        "alpha.grp": (["grp"], 3, False),
        "beta.grp": (["grp"], 2, True),
    }
    assert second["alpha.grp"]["members"] == manifest["tables"]["alpha"]["members"]
    built = pq.read_table(io.BytesIO(bucket.objects[second["alpha.grp"]["key"]]))
    assert built.to_pydict() == {"grp": ["g1", "g2", "g2"], "__row_pos": [1, 0, 2]}


def test_publisher_orders_nullable_hearing_keys_and_preserves_source_positions(publish, monkeypatch):
    columns = ("congress", "chamber", "event_id")
    monkeypatch.setattr(key_index, "SECOND_KEYS", (("hearing_transcripts", columns),))
    rows = {
        "id": ["h0", "h1", "h2", "h3", "h4"],
        "congress": ["119", "118", "118", "118", "118"],
        "chamber": ["house", "house", "house", "senate", "house"],
        "event_id": ["200", None, "100", "050", "100"],
    }
    code, manifest, _, bucket = publish({"hearing_transcripts": rows})
    assert code == 0
    entry = manifest["secondKeys"]["hearing_transcripts.congress.chamber.event_id"]
    assert entry["identity"] == list(columns)
    assert entry["unique"] is False
    built = pq.read_table(io.BytesIO(bucket.objects[entry["key"]]))
    assert built["__row_pos"].to_pylist() == [2, 4, 1, 3, 0]


def test_second_keys_carry_forward_and_only_a_changed_table_rebuilds(publish):
    _, first, _, bucket = publish({"alpha": ALPHA, "beta": BETA})
    published = len(bucket.manifests)
    code, same, summary, _ = publish({"alpha": ALPHA, "beta": BETA})
    assert (code, summary["action"], summary["carried"], summary["built"]) == (0, "unchanged", 4, 0)
    assert len(bucket.manifests) == published
    assert {**same, "generatedAt": None} == {**first, "generatedAt": None}

    # The first checkpoint follows the first build. Every entry not yet rebuilt is still in it.
    _, changed, summary, _ = publish(
        {"alpha": {"id": ["a1"], "grp": ["g9"]}, "beta": BETA}, "--checkpoint-every", "1"
    )
    assert summary["built"] == 2
    checkpoint = bucket.manifests[published]
    assert checkpoint["tables"]["alpha"] == changed["tables"]["alpha"] != first["tables"]["alpha"]
    assert checkpoint["secondKeys"] == first["secondKeys"]
    assert changed["secondKeys"]["alpha.grp"] != first["secondKeys"]["alpha.grp"]
    assert changed["secondKeys"]["beta.grp"] == first["secondKeys"]["beta.grp"]


def test_partial_and_failed_runs_keep_the_second_keys_they_did_not_build(publish, monkeypatch):
    _, first, _, _ = publish({"alpha": ALPHA, "beta": BETA})
    changed = {"alpha": {"id": ["a7"], "grp": ["g7"]}, "beta": {"id": ["b7"], "grp": ["h7"]}}
    _, partial, summary, _ = publish(changed, "--tables", "beta")
    assert summary["built"] == 2
    for section, name in (("tables", "alpha"), ("secondKeys", "alpha.grp")):
        assert partial[section][name] == first[section][name]
    assert partial["secondKeys"]["beta.grp"] != first["secondKeys"]["beta.grp"]

    build_multi = key_index.build_key_indexes

    def fail_on_second_key(members, targets, *, on_receipt=None, on_error=None, **kwargs):
        kept = [(cols, out) for cols, out in targets if tuple(cols) != ("grp",)]
        receipts = build_multi(members, kept, on_receipt=on_receipt, on_error=on_error, **kwargs) if kept else []
        for cols, _ in targets:
            if tuple(cols) == ("grp",):
                err = OSError("connection reset")
                if on_error is not None:
                    on_error(("grp",), err)
                else:
                    raise err
        return receipts

    monkeypatch.setattr(key_index, "build_key_indexes", fail_on_second_key)
    code, after, summary, bucket = publish(changed, "--continue-on-error")
    assert code == 1 and [f["table"] for f in summary["failures"]] == ["alpha.grp"]
    assert after["tables"]["alpha"] != first["tables"]["alpha"]
    assert after["secondKeys"] == partial["secondKeys"] and bucket.manifests[-1] == after


def test_max_rows_leaves_out_second_keys_of_larger_tables(publish):
    _, manifest, summary, _ = publish({"alpha": ALPHA, "beta": BETA}, "--max-rows", "2")
    assert summary["built"] == 2
    assert (list(manifest["tables"]), list(manifest["secondKeys"])) == (["beta"], ["beta.grp"])


def test_a_declared_table_missing_from_the_publication_fails_the_run_after_the_rest_publishes(publish):
    code, manifest, summary, bucket = publish({"beta": BETA})
    assert code == 1 and [f["table"] for f in summary["failures"]] == ["alpha.grp"]
    assert set(manifest["tables"]) == {"beta"} and set(manifest["secondKeys"]) == {"beta.grp"}
    assert bucket.manifests[-1] == manifest


def test_manifest_builder_keeps_prior_second_keys(tmp_path: Path):
    (tmp_path / "gen").mkdir()
    m = _write_member(tmp_path / "gen" / "alpha.parquet", pa.table(ALPHA))
    table = {"sha256": m.sha256, "rows": m.rows, "byteSize": m.byte_size}
    pub = {"families": {"demo": {"prefix": "gen", "tables": {"alpha.parquet": table}}}}
    meta = {"tables": {"alpha": {"recordIdentity": {"columns": ["id"]}}}}
    prior = key_index.make_manifest({}, {"alpha.grp": {"kept": True}})
    for replace, expected in ((False, {"alpha.grp": {"kept": True}}), (True, {})):
        manifest, _ = key_index.build_manifest_for_publication(
            pub, meta, tmp_path / "out", tables=["alpha"], local_root=tmp_path, prior_manifest=prior,
            replace_manifest=replace,
        )
        assert manifest[key_index.SECOND_KEYS_SECTION] == expected


def test_dual_ddk_footer_and_footer_sha256_match_ddk(tmp_path: Path):
    ddk_cq = pytest.importorskip("ddk.catalog_query")
    tbl = pa.table({"id": ["a", "b", "a", None], "grp": ["g2", "g1", "g1", "g3"]})
    m = _write_member(tmp_path / "dual.parquet", tbl)

    for threshold, tag in ((100, "arrow"), (0, "duck")):
        out = tmp_path / f"dual-{tag}.parquet"
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            receipt = key_index.build_key_index(
                [m], out, table="dual", identity=["id"], out_of_core_threshold_rows=threshold
            )
        assert receipt.footer_sha256 == ddk_cq.compute_parquet_footer_sha256(out)
        assert receipt.manifest_entry("key-indexes/v1/x.parquet")["footerSha256"] == receipt.footer_sha256

        pf = pq.ParquetFile(out)
        spicy_meta = json.loads(pf.metadata.metadata[key_index.KEY_INDEX_FOOTER_KEY].decode("utf-8"))
        ddk_meta = json.loads(pf.metadata.metadata[key_index.DDK_KEY_INDEX_FOOTER_KEY].decode("utf-8"))
        assert spicy_meta == {
            "version": 1,
            "table": "dual",
            "identity": ["id"],
            "rows": 4,
            "null_keys": 1,
            "duplicate_keys": 1,
            "members": [m.binding_dict()],
        }
        assert ddk_meta == {
            "version": 1,
            "table": "dual",
            "columns": ["id"],
            "rows": 4,
            "nulls": 1,
            "duplicate_keys": 1,
            "unique": False,
            "members": [{"sha256": m.sha256.removeprefix("sha256:"), "rows": m.rows, "byteSize": m.byte_size}],
        }


def test_multi_key_single_remote_scan_coalescing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("NO_PROXY", "127.0.0.1,localhost")
    monkeypatch.setenv("no_proxy", "127.0.0.1,localhost")
    m0 = _write_member(
        tmp_path / "p0.parquet",
        pa.table({"id": ["id-2", "id-0"], "cluster_id": ["c-2", "c-1"], "payload": ["x", "y"]}),
        row_group_size=1,
    )
    m1 = _write_member(
        tmp_path / "p1.parquet",
        pa.table({"id": ["id-1", "id-3"], "cluster_id": ["c-1", "c-0"], "payload": ["z", "w"]}),
        row_group_size=1,
    )
    files = {"/p0.parquet": Path(m0.source).read_bytes(), "/p1.parquet": Path(m1.source).read_bytes()}
    body_gets: list[str] = []

    class Handler(http.server.BaseHTTPRequestHandler):
        def log_message(self, format, *args):
            pass

        def do_HEAD(self):
            data = files[self.path]
            self.send_response(200)
            self.send_header("Content-Length", str(len(data)))
            self.send_header("ETag", f'"etag-{self.path}"')
            self.send_header("Accept-Ranges", "bytes")
            self.end_headers()

        def do_GET(self):
            data = files[self.path]
            rng = self.headers.get("Range")
            if rng and rng.startswith("bytes="):
                s, e = rng[6:].split("-")
                start, end = int(s), int(e) if e else len(data) - 1
                # Count range reads touching bytes outside the Parquet footer tail as data-scan reads.
                if start < max(0, len(data) - 512):
                    body_gets.append(f"{self.path}:{start}-{end}")
                chunk = data[start : end + 1]
                self.send_response(206)
                self.send_header("Content-Range", f"bytes {start}-{end}/{len(data)}")
                self.send_header("Content-Length", str(len(chunk)))
                self.send_header("ETag", f'"etag-{self.path}"')
                self.end_headers()
                self.wfile.write(chunk)
            else:
                body_gets.append(self.path)
                self.send_response(200)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    try:
        base = f"http://127.0.0.1:{srv.server_address[1]}"
        rm0 = key_index.KeyIndexMember(f"{base}/p0.parquet", m0.sha256, m0.rows, m0.byte_size)
        rm1 = key_index.KeyIndexMember(f"{base}/p1.parquet", m1.sha256, m1.rows, m1.byte_size)

        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            coalesced = key_index.build_key_indexes(
                [rm0, rm1],
                [(["id"], tmp_path / "c_id.parquet"), (["cluster_id"], tmp_path / "c_cluster.parquet")],
                table="opinions",
            )
        coalesced_gets = len(body_gets)
        body_gets.clear()

        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            s0 = key_index.build_key_index([rm0, rm1], tmp_path / "s_id.parquet", table="opinions", identity=["id"])
            s1 = key_index.build_key_index(
                [rm0, rm1], tmp_path / "s_cluster.parquet", table="opinions", identity=["cluster_id"]
            )
        separate_gets = len(body_gets)

        assert coalesced_gets < separate_gets
        assert pq.read_table(coalesced[0].output_path).equals(pq.read_table(s0.output_path))
        assert pq.read_table(coalesced[1].output_path).equals(pq.read_table(s1.output_path))
        assert coalesced[0].duplicate_keys == 0 and coalesced[1].duplicate_keys == 1
    finally:
        srv.shutdown()
        srv.server_close()


def test_retired_second_keys_and_zero_row_pruning_publishes_when_built_zero(publish, monkeypatch: pytest.MonkeyPatch):
    _, first, _, bucket = publish({"alpha": ALPHA, "beta": BETA})
    published = len(bucket.manifests)
    assert set(first["secondKeys"]) == {"alpha.grp", "beta.grp"}

    # Retire alpha.grp from SECOND_KEYS and keep a zero-row stale secondKey in the prior manifest.
    monkeypatch.setattr(key_index, "SECOND_KEYS", (("beta", ("grp",)),))
    prior = json.loads(bucket.objects[publisher.MANIFEST_KEY])
    prior["secondKeys"]["stale_zero.grp"] = {"rows": 0, "identity": ["grp"], "unique": True}
    bucket.objects[publisher.MANIFEST_KEY] = json.dumps(prior).encode()

    # Partial (--tables) or capped (--max-rows) runs must NOT prune untouched secondKeys.
    _, partial_manifest, partial_summary, _ = publish({"alpha": ALPHA, "beta": BETA}, "--tables", "beta")
    assert partial_summary["pruned"] == 0
    assert "alpha.grp" in partial_manifest["secondKeys"]

    _, capped_manifest, capped_summary, _ = publish({"alpha": ALPHA, "beta": BETA}, "--max-rows", "10")
    assert capped_summary["pruned"] == 0
    assert "alpha.grp" in capped_manifest["secondKeys"]

    # Full run with unchanged tables (built == 0) still prunes and publishes updated manifest.
    published_before = len(bucket.manifests)
    code, manifest, summary, _ = publish({"alpha": ALPHA, "beta": BETA})
    assert code == 0
    assert summary["built"] == 0
    assert summary["pruned"] == 2
    assert summary["action"] == "published"
    assert set(manifest["secondKeys"]) == {"beta.grp"}
    assert len(bucket.manifests) == published_before + 1
    assert bucket.manifests[-1] == manifest
    assert published < len(bucket.manifests)


def test_large_table_checkpoints_after_every_large_build(publish, monkeypatch: pytest.MonkeyPatch):
    _, _, summary, bucket = publish({"alpha": ALPHA, "beta": BETA}, "--large-threshold", "1", "--checkpoint-every", "10")
    assert summary["built"] == 4
    # Both alpha (3 rows) and beta (2 rows) exceed large_threshold=1, so every one of the 4 builds
    # triggers an intermediate checkpoint plus the final manifest publish.
    assert len(bucket.manifests) == 5

    # Duration > 60s also checkpoints immediately even when rows <= large_threshold.
    bucket.manifests.clear()
    bucket.objects.pop(publisher.MANIFEST_KEY, None)
    ticks = iter([0.0, 65.0, 66.0, 67.0, 68.0, 69.0, 70.0, 71.0, 72.0])
    monkeypatch.setattr(publisher.time, "monotonic", lambda: next(ticks, 100.0))
    _, _, summary_slow, bucket = publish(
        {"alpha": ALPHA, "beta": BETA}, "--large-threshold", "1000000", "--checkpoint-every", "10"
    )
    assert summary_slow["built"] == 4
    assert len(bucket.manifests) >= 2


def test_remote_multimember_validation_catches_row_count_and_schema_drift(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    monkeypatch.setenv("NO_PROXY", "127.0.0.1,localhost")
    monkeypatch.setenv("no_proxy", "127.0.0.1,localhost")
    m0 = _write_member(tmp_path / "p0.parquet", pa.table({"id": ["a", "b"]}))
    m1_rows = _write_member(tmp_path / "p1_rows.parquet", pa.table({"id": ["c", "d", "e"]}))
    m1_type = _write_member(tmp_path / "p1_type.parquet", pa.table({"id": pa.array([1, 2], type=pa.int64())}))
    m1_missing = _write_member(tmp_path / "p1_missing.parquet", pa.table({"other": ["c", "d"]}))
    files = {
        "/p0.parquet": Path(m0.source).read_bytes(),
        "/p1_rows.parquet": Path(m1_rows.source).read_bytes(),
        "/p1_type.parquet": Path(m1_type.source).read_bytes(),
        "/p1_missing.parquet": Path(m1_missing.source).read_bytes(),
    }

    class Handler(http.server.BaseHTTPRequestHandler):
        def log_message(self, format, *args):
            pass

        def do_HEAD(self):
            data = files[self.path]
            self.send_response(200)
            self.send_header("Content-Length", str(len(data)))
            self.send_header("ETag", f'"e-{self.path}"')
            self.send_header("Accept-Ranges", "bytes")
            self.end_headers()

        def do_GET(self):
            data = files[self.path]
            rng = self.headers.get("Range")
            if rng and rng.startswith("bytes="):
                s, e = rng[6:].split("-")
                start, end = int(s), int(e) if e else len(data) - 1
                chunk = data[start : end + 1]
                self.send_response(206)
                self.send_header("Content-Range", f"bytes {start}-{end}/{len(data)}")
                self.send_header("Content-Length", str(len(chunk)))
                self.end_headers()
                self.wfile.write(chunk)
            else:
                self.send_response(200)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    try:
        base = f"http://127.0.0.1:{srv.server_address[1]}"
        rm0 = key_index.KeyIndexMember(f"{base}/p0.parquet", m0.sha256, m0.rows, m0.byte_size)
        # Claim member 1 has 2 rows even though footer has 3 rows -> caught by parquet_file_metadata.
        bad_rows = key_index.KeyIndexMember(f"{base}/p1_rows.parquet", m1_rows.sha256, 2, m1_rows.byte_size)
        with pytest.raises(ValueError, match="rows 3 != expected 2"):
            key_index.build_key_index([rm0, bad_rows], tmp_path / "r.parquet", table="t", identity=["id"])

        bad_type = key_index.KeyIndexMember(f"{base}/p1_type.parquet", m1_type.sha256, m1_type.rows, m1_type.byte_size)
        with pytest.raises(ValueError, match="identity schema types differ"):
            key_index.build_key_index([rm0, bad_type], tmp_path / "t.parquet", table="t", identity=["id"])

        bad_col = key_index.KeyIndexMember(
            f"{base}/p1_missing.parquet", m1_missing.sha256, m1_missing.rows, m1_missing.byte_size
        )
        with pytest.raises(ValueError, match="missing identity columns"):
            key_index.build_key_index([rm0, bad_col], tmp_path / "m.parquet", table="t", identity=["id"])
    finally:
        srv.shutdown()
        srv.server_close()


def test_publish_key_indexes_workflow_validates_inputs_and_allows_branch_skip(tmp_path: Path):
    import subprocess
    import yaml

    wf = yaml.safe_load((Path(__file__).parents[1] / ".github/workflows/publish-key-indexes.yml").read_text())
    dispatch_inputs = wf[True]["workflow_dispatch"]["inputs"]
    assert dispatch_inputs["skip_ci_gate"]["default"] is False
    assert dispatch_inputs["dry_run"]["default"] is False
    assert dispatch_inputs["upgrade_metadata"]["type"] == "boolean"
    assert dispatch_inputs["upgrade_metadata"]["default"] is False
    assert "upgrade_metadata" not in wf[True]["workflow_call"]["inputs"]
    step = next(s for s in wf["jobs"]["publish"]["steps"] if "publish_key_indexes.py" in s.get("run", ""))
    assert "${{ inputs." not in step["run"]
    assert step["env"]["TABLES"] == "${{ inputs.tables }}"
    assert step["env"]["MAX_ROWS"] == "${{ inputs.max_rows }}"
    assert step["env"]["GITHUB_REF"] == "${{ github.ref }}"
    assert step["env"]["DRY_RUN"] == "${{ inputs.dry_run }}"
    assert step["env"]["UPGRADE_METADATA"] == "${{ inputs.upgrade_metadata }}"

    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    captured = tmp_path / "args.txt"
    (bin_dir / "uv").write_text(f'#!/bin/sh\nprintf "%s\\n" "$@" > "{captured}"\n')
    (bin_dir / "uv").chmod(0o755)
    base_env = {"PATH": f"{bin_dir}:/usr/bin:/bin"}

    ok_main = subprocess.run(
        ["bash", "-c", step["run"]],
        env={**base_env, "GITHUB_REF": "refs/heads/main", "DRY_RUN": "false", "TABLES": "court_opinions documents", "MAX_ROWS": "5000"},
        capture_output=True,
        text=True,
    )
    assert ok_main.returncode == 0, ok_main.stderr
    main_args = captured.read_text()
    assert "--publish\n" in main_args
    assert "--tables\ncourt_opinions\ndocuments\n--max-rows\n5000\n" in main_args
    assert "--upgrade-metadata" not in main_args.splitlines()

    # Explicitly setting upgrade_metadata=false (or empty on schedule/workflow_call) omits --upgrade-metadata;
    # upgrade_metadata=true forwards --upgrade-metadata in both publish and dry-run modes.
    for upgrade_env, expect_publish, expect_upgrade in (
        ({"GITHUB_REF": "refs/heads/main", "DRY_RUN": "false", "UPGRADE_METADATA": "false"}, True, False),
        ({"GITHUB_REF": "refs/heads/main", "DRY_RUN": "false", "UPGRADE_METADATA": ""}, True, False),
        ({"GITHUB_REF": "refs/heads/main", "DRY_RUN": "false", "UPGRADE_METADATA": "true"}, True, True),
        ({"GITHUB_REF": "refs/heads/main", "DRY_RUN": "true", "UPGRADE_METADATA": "true"}, False, True),
    ):
        captured.unlink(missing_ok=True)
        res = subprocess.run(["bash", "-c", step["run"]], env={**base_env, **upgrade_env}, capture_output=True, text=True)
        assert res.returncode == 0, res.stderr
        argv = captured.read_text().splitlines()
        assert ("--publish" in argv) is expect_publish
        assert ("--upgrade-metadata" in argv) is expect_upgrade

    # Off main or with dry_run=true, --publish MUST NEVER be passed even if skip_ci_gate was used.
    for non_pub_env in (
        {"GITHUB_REF": "refs/heads/feature-test", "DRY_RUN": "false", "TABLES": "alpha", "MAX_ROWS": ""},
        {"GITHUB_REF": "refs/heads/main", "DRY_RUN": "true", "TABLES": "", "MAX_ROWS": "100"},
    ):
        captured.unlink(missing_ok=True)
        res = subprocess.run(["bash", "-c", step["run"]], env={**base_env, **non_pub_env}, capture_output=True, text=True)
        assert res.returncode == 0, res.stderr
        assert "--publish" not in captured.read_text().splitlines()

    pwned = tmp_path / "pwned"
    for bad_env in (
        {"GITHUB_REF": "refs/heads/main", "TABLES": f"$(touch {pwned})", "MAX_ROWS": ""},
        {"GITHUB_REF": "refs/heads/main", "TABLES": "alpha;id", "MAX_ROWS": ""},
        {"GITHUB_REF": "refs/heads/main", "TABLES": "alpha\nbeta", "MAX_ROWS": ""},
        {"GITHUB_REF": "refs/heads/main", "TABLES": "", "MAX_ROWS": "10;id"},
        {"GITHUB_REF": "refs/heads/main", "TABLES": "", "MAX_ROWS": "10\n20"},
        {"GITHUB_REF": "refs/heads/main", "TABLES": "", "MAX_ROWS": "0"},
        {"GITHUB_REF": "refs/heads/main", "UPGRADE_METADATA": "yes"},
        {"GITHUB_REF": "refs/heads/main", "UPGRADE_METADATA": f"$(touch {pwned})"},
    ):
        res = subprocess.run(["bash", "-c", step["run"]], env={**base_env, **bad_env}, capture_output=True, text=True)
        assert res.returncode != 0
        assert not pwned.exists()


def test_extract_top_level_parquet_columns_duckdb_polars_and_trailing_nested(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    import duckdb

    # Direct unit test: DuckDB ('duckdb_schema'), Polars ('root'), and trailing nested STRUCT/LIST.
    rows = [
        ("duck.parquet", "duckdb_schema", None, 2),
        ("duck.parquet", "id", "VARCHAR", None),
        ("duck.parquet", "payload", None, 2),
        ("duck.parquet", "inner_a", "INTEGER", None),
        ("duck.parquet", "inner_b", None, 1),
        ("duck.parquet", "leaf", "VARCHAR", None),
        ("polars.parquet", "root", None, 3),
        ("polars.parquet", "k1", "BIGINT", None),
        ("polars.parquet", "tags", None, 1),
        ("polars.parquet", "list", None, 1),
        ("polars.parquet", "element", "VARCHAR", None),
        ("polars.parquet", "k2", "VARCHAR", None),
    ]
    extracted = key_index._extract_top_level_parquet_columns(rows)
    assert set(extracted["duck.parquet"]) == {"id", "payload"}
    assert extracted["duck.parquet"]["payload"][1] == 2
    assert set(extracted["polars.parquet"]) == {"k1", "tags", "k2"}

    # End-to-end with DuckDB COPY ... FORMAT PARQUET over 2 remote members + trailing STRUCT & LIST.
    monkeypatch.setenv("NO_PROXY", "127.0.0.1,localhost")
    monkeypatch.setenv("no_proxy", "127.0.0.1,localhost")
    p0 = tmp_path / "duck0.parquet"
    p1 = tmp_path / "duck1.parquet"
    dcon = duckdb.connect()
    dcon.execute(
        f"COPY (SELECT 'b' AS id, [1, 2] AS arr, {{'x': 1, 'y': 'z'}} AS st) TO '{p0}' (FORMAT PARQUET)"
    )
    dcon.execute(
        f"COPY (SELECT 'a' AS id, [3] AS arr, {{'x': 2, 'y': 'w'}} AS st) TO '{p1}' (FORMAT PARQUET)"
    )
    dcon.close()
    raw0, raw1 = p0.read_bytes(), p1.read_bytes()
    files = {"/d0.parquet": raw0, "/d1.parquet": raw1}

    class Handler(http.server.BaseHTTPRequestHandler):
        def log_message(self, format, *args):
            pass

        def do_HEAD(self):
            data = files[self.path]
            self.send_response(200)
            self.send_header("Content-Length", str(len(data)))
            self.send_header("ETag", f'"etag-{self.path}"')
            self.send_header("Accept-Ranges", "bytes")
            self.end_headers()

        def do_GET(self):
            data = files[self.path]
            rng = self.headers.get("Range")
            if rng and rng.startswith("bytes="):
                s, e = rng[6:].split("-")
                start, end = int(s), int(e) if e else len(data) - 1
                chunk = data[start : end + 1]
                self.send_response(206)
                self.send_header("Content-Range", f"bytes {start}-{end}/{len(data)}")
                self.send_header("Content-Length", str(len(chunk)))
                self.send_header("ETag", f'"etag-{self.path}"')
                self.end_headers()
                self.wfile.write(chunk)
            else:
                self.send_response(200)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    try:
        base = f"http://127.0.0.1:{srv.server_address[1]}"
        rm0 = key_index.KeyIndexMember(f"{base}/d0.parquet", "sha256:" + hashlib.sha256(raw0).hexdigest(), 1, len(raw0))
        rm1 = key_index.KeyIndexMember(f"{base}/d1.parquet", "sha256:" + hashlib.sha256(raw1).hexdigest(), 1, len(raw1))
        rec = key_index.build_key_index([rm0, rm1], tmp_path / "duck_out.parquet", table="duck", identity=["id"])
        assert rec.rows == 2
        assert pq.read_table(rec.output_path).to_pydict() == {"id": ["a", "b"], key_index.ROW_POS_COLUMN: [1, 0]}
        # Nested child column names must never be promoted into top-level identity columns.
        with pytest.raises(ValueError, match="missing identity columns"):
            key_index.build_key_index([rm0, rm1], tmp_path / "bad.parquet", table="duck", identity=["x"])
        with pytest.raises(ValueError, match="Nested identity column"):
            key_index.build_key_index([rm0, rm1], tmp_path / "bad2.parquet", table="duck", identity=["st"])
    finally:
        srv.shutdown()
        srv.server_close()


def test_hive_directory_string_column_not_coerced(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("NO_PROXY", "127.0.0.1,localhost")
    monkeypatch.setenv("no_proxy", "127.0.0.1,localhost")
    hive_dir = tmp_path / "cycle=2026"
    hive_dir.mkdir()
    m0 = _write_member(hive_dir / "part0.parquet", pa.table({"cycle": pa.array(["2026", "2024"]), "id": ["b", "a"]}))
    files = {"/cycle=2026/part0.parquet": Path(m0.source).read_bytes()}

    class Handler(http.server.BaseHTTPRequestHandler):
        def log_message(self, format, *args):
            pass

        def do_HEAD(self):
            data = files[self.path]
            self.send_response(200)
            self.send_header("Content-Length", str(len(data)))
            self.send_header("ETag", '"etag-hive"')
            self.send_header("Accept-Ranges", "bytes")
            self.end_headers()

        def do_GET(self):
            data = files[self.path]
            rng = self.headers.get("Range")
            if rng and rng.startswith("bytes="):
                s, e = rng[6:].split("-")
                start, end = int(s), int(e) if e else len(data) - 1
                chunk = data[start : end + 1]
                self.send_response(206)
                self.send_header("Content-Range", f"bytes {start}-{end}/{len(data)}")
                self.send_header("Content-Length", str(len(chunk)))
                self.send_header("ETag", '"etag-hive"')
                self.end_headers()
                self.wfile.write(chunk)
            else:
                self.send_response(200)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    try:
        base = f"http://127.0.0.1:{srv.server_address[1]}"
        rm0 = key_index.KeyIndexMember(f"{base}/cycle=2026/part0.parquet", m0.sha256, m0.rows, m0.byte_size)
        rec = key_index.build_key_index([rm0], tmp_path / "hive.parquet", table="cycles", identity=["cycle", "id"])
        out_tbl = pq.read_table(rec.output_path)
        assert pa.types.is_string(out_tbl.schema.field("cycle").type) or pa.types.is_large_string(
            out_tbl.schema.field("cycle").type
        )
        assert out_tbl.to_pydict()["cycle"] == ["2024", "2026"]
    finally:
        srv.shutdown()
        srv.server_close()


def test_remote_single_duckdb_con_reused_and_closed_before_finalize_and_upload(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    import duckdb

    monkeypatch.setenv("NO_PROXY", "127.0.0.1,localhost")
    monkeypatch.setenv("no_proxy", "127.0.0.1,localhost")
    m0 = _write_member(tmp_path / "p0.parquet", pa.table({"id": ["b", "a"], "grp": ["g2", "g1"]}))
    files = {"/p0.parquet": Path(m0.source).read_bytes()}

    class Handler(http.server.BaseHTTPRequestHandler):
        def log_message(self, format, *args):
            pass

        def do_HEAD(self):
            data = files[self.path]
            self.send_response(200)
            self.send_header("Content-Length", str(len(data)))
            self.send_header("ETag", '"etag-1"')
            self.send_header("Accept-Ranges", "bytes")
            self.end_headers()

        def do_GET(self):
            data = files[self.path]
            rng = self.headers.get("Range")
            if rng and rng.startswith("bytes="):
                s, e = rng[6:].split("-")
                start, end = int(s), int(e) if e else len(data) - 1
                chunk = data[start : end + 1]
                self.send_response(206)
                self.send_header("Content-Range", f"bytes {start}-{end}/{len(data)}")
                self.send_header("Content-Length", str(len(chunk)))
                self.send_header("ETag", '"etag-1"')
                self.end_headers()
                self.wfile.write(chunk)
            else:
                self.send_response(200)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    try:
        base = f"http://127.0.0.1:{srv.server_address[1]}"
        rm0 = key_index.KeyIndexMember(f"{base}/p0.parquet", m0.sha256, m0.rows, m0.byte_size)

        orig_open = key_index._open_duckdb
        orig_finalize = key_index._finalize_key_index
        opened_cons: list[Any] = []
        sql_calls: list[str] = []
        events: list[tuple[str, str, bool]] = []

        class TrackingCon:
            def __init__(self, inner: duckdb.DuckDBPyConnection):
                self._inner = inner

            def sql(self, query: str, *args: Any, **kwargs: Any):
                sql_calls.append(query)
                return self._inner.sql(query, *args, **kwargs)

            def __getattr__(self, name: str):
                return getattr(self._inner, name)

        def tracked_open(**kwargs: Any):
            raw_con = orig_open(**kwargs)
            opened_cons.append(raw_con)
            return TrackingCon(raw_con)

        def is_con_closed(con: duckdb.DuckDBPyConnection) -> bool:
            try:
                con.execute("SELECT 1").fetchall()
                return False
            except duckdb.ConnectionException:
                return True

        def tracked_finalize(path: Path, **kwargs: Any):
            events.append(("finalize", ",".join(kwargs["identity"]), is_con_closed(opened_cons[0])))
            return orig_finalize(path, **kwargs)

        def on_receipt(rec: key_index.KeyIndexReceipt) -> None:
            events.append(("on_receipt", ",".join(rec.identity), is_con_closed(opened_cons[0])))

        monkeypatch.setattr(key_index, "_open_duckdb", tracked_open)
        monkeypatch.setattr(key_index, "_finalize_key_index", tracked_finalize)

        key_index.build_key_indexes(
            [rm0],
            [(["id"], tmp_path / "k1.parquet"), (["grp"], tmp_path / "k2.parquet")],
            table="t",
            on_receipt=on_receipt,
        )
        assert len(opened_cons) == 1
        assert not any("parquet_file_metadata" in q or "parquet_schema" in q for q in sql_calls)
        assert events == [
            ("finalize", "id", False),
            ("on_receipt", "id", False),
            ("finalize", "grp", True),
            ("on_receipt", "grp", True),
        ]
    finally:
        srv.shutdown()
        srv.server_close()


def test_small_groups_divide_memory_and_threads_while_large_gets_full_budget(
    publish, monkeypatch: pytest.MonkeyPatch
):
    assert publisher._split_memory_limit("3GB", 4) == "750MB"
    assert publisher._split_memory_limit("1GB", 4) == "512MB"
    assert publisher._split_memory_limit("256MB", 4) == "256MB"
    assert publisher._split_memory_limit("3GB", 1) == "3GB"
    assert publisher._split_memory_limit("80%", 4) == "80%"

    recorded: list[tuple[str, str, int | None]] = []
    orig_multi = key_index.build_key_indexes

    def spy_multi(*args: Any, **kwargs: Any):
        recorded.append((kwargs["table"], kwargs["duckdb_memory_limit"], kwargs.get("duckdb_threads")))
        return orig_multi(*args, **kwargs)

    monkeypatch.setattr(key_index, "build_key_indexes", spy_multi)
    monkeypatch.setattr(os, "cpu_count", lambda: 4)

    # Both alpha (3 rows) and beta (2 rows) are in small_groups (2 workers -> 1500MB, 2 threads each).
    _, _, _, bucket = publish(
        {"alpha": ALPHA, "beta": BETA}, "--workers", "4", "--memory-limit", "3GB", "--large-threshold", "10"
    )
    assert len(recorded) == 2
    assert all(lim == "1500MB" and th == 2 for _, lim, th in recorded)

    recorded.clear()
    bucket.objects.pop(publisher.MANIFEST_KEY, None)
    # Now alpha (3 rows > threshold=2) goes to large_groups and receives full 3GB + threads=None.
    publish({"alpha": ALPHA, "beta": BETA}, "--workers", "4", "--memory-limit", "3GB", "--large-threshold", "2")
    by_table = {tbl: (lim, th) for tbl, lim, th in recorded}
    assert by_table["alpha"] == ("3GB", None)
    assert by_table["beta"] == ("3GB", None)


def test_upgrade_metadata_flag_and_tables_zero_row_pruning(publish):
    _, first, _, bucket = publish({"alpha": ALPHA, "beta": BETA})
    assert "footerSha256" in first["tables"]["alpha"]
    assert isinstance(first["tables"]["alpha"]["unique"], bool)

    # Simulate legacy tables entry lacking unique + footerSha256 and a stale zero-row tables entry.
    prior = json.loads(bucket.objects[publisher.MANIFEST_KEY])
    legacy_alpha = {k: v for k, v in prior["tables"]["alpha"].items() if k not in {"unique", "footerSha256"}}
    prior["tables"]["alpha"] = legacy_alpha
    prior["tables"]["stale_zero"] = {"rows": 0, "identity": ["id"]}
    bucket.objects[publisher.MANIFEST_KEY] = json.dumps(prior).encode()

    # Without --upgrade-metadata and with --min-rows 10, neither upgrades nor prunes tables.
    _, kept, kept_sum, _ = publish({"alpha": ALPHA, "beta": BETA}, "--min-rows", "10")
    assert kept_sum["built"] == 0 and kept_sum["pruned"] == 0
    assert "footerSha256" not in kept["tables"]["alpha"]
    assert "stale_zero" in kept["tables"]

    # Uncapped full run (min_rows <= 1) prunes stale_zero from tables without touching legacy_alpha.
    _, pruned_m, pruned_sum, _ = publish({"alpha": ALPHA, "beta": BETA})
    assert pruned_sum["built"] == 0 and pruned_sum["pruned"] == 1
    assert "stale_zero" not in pruned_m["tables"]
    assert "footerSha256" not in pruned_m["tables"]["alpha"]

    # Opt-in --upgrade-metadata rebuilds only entries missing unique or footerSha256.
    _, up_m, up_sum, _ = publish({"alpha": ALPHA, "beta": BETA}, "--upgrade-metadata")
    assert up_sum["built"] == 1 and up_sum["carried"] == 3
    assert "footerSha256" in up_m["tables"]["alpha"]
    assert isinstance(up_m["tables"]["alpha"]["unique"], bool)


def test_checkpoint_releases_lock_surfaces_errors_and_handles_overlapping_identities(
    publish, monkeypatch: pytest.MonkeyPatch
):
    # Overlapping (table, identity) between tables and secondKeys updates both from one build.
    monkeypatch.setattr(key_index, "SECOND_KEYS", (("alpha", ("id",)), ("beta", ("grp",))))
    code, manifest, summary, bucket = publish({"alpha": ALPHA, "beta": BETA})
    assert code == 0
    assert summary["built"] == 4
    assert manifest["tables"]["alpha"]["key"] == manifest["secondKeys"]["alpha.id"]["key"]

    # Verify state lock is NOT held during _publish_manifest (while publish_lock serializes checkpoints)
    # and checkpoint failure isn't swallowed under --continue-on-error.
    lock_states_during_publish: list[tuple[bool, bool]] = []
    real_lock = threading.Lock

    class SpyLock:
        def __init__(self) -> None:
            self._inner = real_lock()

        def __enter__(self):
            return self._inner.__enter__()

        def __exit__(self, *args: Any):
            return self._inner.__exit__(*args)

        def acquire(self, blocking: bool = True, timeout: float = -1) -> bool:
            return self._inner.acquire(blocking, timeout)

        def release(self) -> None:
            self._inner.release()

        def locked(self) -> bool:
            return self._inner.locked()

        def __getattr__(self, name: str):
            return getattr(self._inner, name)

    created_locks: list[SpyLock] = []

    def make_lock() -> SpyLock:
        lk = SpyLock()
        created_locks.append(lk)
        return lk

    def failing_checkpoint(*args: Any, **kwargs: Any) -> None:
        lock_states_during_publish.append((created_locks[0].locked(), created_locks[1].locked()))
        if len(lock_states_during_publish) <= 3:
            raise RuntimeError("transient R2 failure")

    bucket.objects.pop(publisher.MANIFEST_KEY, None)
    monkeypatch.setattr(publisher.threading, "Lock", make_lock)
    monkeypatch.setattr(publisher, "_publish_manifest", failing_checkpoint)
    err_code, _, err_sum, _ = publish(
        {"alpha": ALPHA, "beta": BETA},
        "--workers",
        "1",
        "--checkpoint-every",
        "1",
        "--continue-on-error",
    )
    assert err_code == 1
    assert len(lock_states_during_publish) == 4
    assert all(state_locked is False for state_locked, _ in lock_states_during_publish)
    assert all(pub_locked is True for _, pub_locked in lock_states_during_publish[:3])
    assert any("RuntimeError: transient R2 failure" in f["error"] for f in err_sum["failures"])
