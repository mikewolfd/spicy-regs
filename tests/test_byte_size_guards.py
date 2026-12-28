"""No descriptor may carry a Parquet size that nobody measured: zero, negative, boolean or not an integer."""

from __future__ import annotations

import json
from dataclasses import replace
from hashlib import sha256
from types import SimpleNamespace
from typing import Any

import pyarrow as pa
import pytest

from spicy_regs import ddk_bridge
from spicy_regs.processing_checkpoints import CHECKPOINT_DIR, CHECKPOINT_ROLE, CHECKPOINT_VISIBILITY
from spicy_regs.sources import publication as pub
from tests.generation_fakes import Store
from tests.test_ddk_bridge import _LoopbackR2Server, _seed_pilot_subset_bucket
from tests.test_externalized_member_manifests import _build_and_publish_split
from tests.test_generation_publication import build, publish

BAD_SIZES = [0, -1, True, False, None, 1.5, "123"]
DIGEST = "sha256:" + "a" * 64
COLUMNS = [["id", "VARCHAR"], ["year", "VARCHAR"]]
MEMBER_KEY = "split/year=2026/part-000000.parquet"


def _index() -> dict[str, Any]:
    """A valid version 2 index with one table of each layout and a receipt member, all without rows."""
    split = {"byteSize": 12, "rows": 0, "columns": COLUMNS, "partitionColumns": ["year"]}
    member = {"key": MEMBER_KEY, "sha256": DIGEST, "byteSize": 12, "rows": 0, "partition": {"year": "2026"}}
    manifest = {"key": "members.json", "sha256": DIGEST, "byteSize": 12}
    receipt = {"key": "etl_receipts.parquet", "sha256": DIGEST, "byteSize": 12, "rows": 0, "columns": COLUMNS}
    return {
        "format": "spicy-regs-publication",
        "version": 2,
        "families": {
            "test": {
                "prefix": "generations/test/" + "a" * 64,
                "logicalId": "urn:test",
                "artifactDigest": DIGEST,
                "tables": {
                    "single.parquet": {"sha256": DIGEST, "byteSize": 12, "rows": 0, "columns": COLUMNS},
                    "split.parquet": {**split, "members": [member]},
                    "external.parquet": {**split, "memberCount": 1, "memberManifest": manifest},
                },
                "etlReceipts": {**receipt, "generationId": "one", "datasets": ["log"]},
            }
        },
    }


def _member(key: str, size: Any) -> SimpleNamespace:
    return SimpleNamespace(object_key=key, sha256=DIGEST, byte_size=size, record_count=0, role="table")


def test_index_without_rows_is_valid():
    """The guard is on bytes. A table that holds no rows is a legitimate publication."""
    assert pub.parse_index(json.dumps(_index()).encode()) == _index()


@pytest.mark.parametrize("size", BAD_SIZES)
@pytest.mark.parametrize(
    "path",
    [
        ("tables", "single.parquet"),
        ("tables", "split.parquet"),
        ("tables", "split.parquet", "members", 0),
        ("tables", "external.parquet"),
        ("tables", "external.parquet", "memberManifest"),
        ("etlReceipts",),
    ],
    ids=lambda path: ".".join(map(str, path)),
)
def test_index_refuses_an_unmeasured_size(path, size):
    index = _index()
    described: Any = index["families"]["test"]
    for step in path:
        described = described[step]
    described["byteSize"] = size
    if "members" in path:  # keep the sum consistent, so only the member's own size can be at fault
        index["families"]["test"]["tables"]["split.parquet"]["byteSize"] = size
    with pytest.raises(pub.PublicationError, match="Invalid publication index"):
        pub.parse_index(json.dumps(index).encode())


@pytest.mark.parametrize("size", [0, -1, True])
def test_generation_entry_refuses_to_write_an_unmeasured_size(size):
    single = {"single.parquet": {"rows": 0, "columns": COLUMNS}}
    split = {"split.parquet": {"rows": 0, "columns": COLUMNS, "partitionColumns": ["year"]}}
    receipts = {"columns": COLUMNS, "generationId": "one", "policies": []}

    def entry(spec: dict[str, Any], *members: SimpleNamespace) -> dict:
        root = {"spec": {"family": "test", "tables": {}, **spec}}
        pin = SimpleNamespace(artifact_digest=DIGEST, logical_id="urn:test")
        return pub.generation_entry(SimpleNamespace(root=root, pin=pin), members, inline_members=True)

    for spec, key in (
        ({"tables": single}, "single.parquet"),
        ({"tables": split}, MEMBER_KEY),
        ({"etlReceipts": receipts}, "etl_receipts.parquet"),
    ):
        assert entry(spec, _member(key, 12))
        with pytest.raises(pub.PublicationError):
            entry(spec, _member(key, size))


def test_publishing_writes_each_files_measured_size(tmp_path):
    """Every size in the live index is the length of the stored object, also for a table without rows."""
    store = Store()
    directory, _ = build(tmp_path, table=pa.table({"id": pa.array([], pa.string())}))
    family = publish(store, directory)["families"]["test"]
    for key, table in family["tables"].items():
        assert table["rows"] == 0
        assert table["byteSize"] == len(store.objects[f"{family['prefix']}/{key}"]) > 0

    split = _build_and_publish_split(tmp_path, store, name="split", partitions=[("a", 1), ("b", 2)])
    family = split["families"]["demo-family"]
    stored = [len(raw) for key, raw in store.objects.items() if key.startswith(f"{family['prefix']}/demo_events/")]
    assert len(stored) == 2 and family["tables"]["demo_events.parquet"]["byteSize"] == sum(stored) > 0


@pytest.mark.parametrize("size", BAD_SIZES)
def test_checkpoint_member_refuses_an_unmeasured_size(size):
    key = f"{CHECKPOINT_DIR}/state.parquet"
    root = {"spec": {"processingCheckpoints": {key: {"visibility": CHECKPOINT_VISIBILITY}}}}
    member = {"role": CHECKPOINT_ROLE, "objectKey": key, "sha256": DIGEST, "byteSize": 12, "recordCount": 0}
    entry = {"prefix": "generations/test/" + "a" * 64}
    assert pub.family_checkpoint_members(root, [member], entry)[key][1].byte_size == 12
    with pytest.raises(pub.PublicationError, match="invalid manifest digest or size"):
        pub.family_checkpoint_members(root, [{**member, "byteSize": size}], entry)


# --------------------------------------------------------------------------- #
# DDK bridge: it reads the index as plain JSON, so ``parse_index`` does not protect it
# --------------------------------------------------------------------------- #
FAMILIES = ("amendments", "bill-family", "rulemaking")
SNAPSHOT_MANIFEST = "materialized/rulemaking/snapshots/snapshot_test_0001/manifest.json"


@pytest.fixture(scope="module")
def bucket() -> dict[str, bytes]:
    server = _LoopbackR2Server()  # never started: the tests read its objects directly
    _seed_pilot_subset_bucket(server, families=FAMILIES)
    return server.objects


def _collect(objects: dict[str, bytes]) -> ddk_bridge.PilotCollection:
    return ddk_bridge.collect_pilot_external_tables(
        families=FAMILIES,
        public_base_url="https://data.test",
        fetcher=lambda key: (objects[key], None),  # ty: ignore[invalid-argument-type]
    )


def test_bridge_lists_each_files_measured_size(bucket):
    collection = _collect(bucket)
    assert collection.member_count > len(collection.tables) > 0  # at least one split table
    for member in (m for table in collection.tables for m in table.members):
        assert member.size == len(bucket[member.remote_key]) > 0


@pytest.mark.parametrize("size", BAD_SIZES)
@pytest.mark.parametrize("site", ["single", "split-table", "split-member", "rulemaking"])
def test_bridge_refuses_an_unmeasured_size(bucket, site, size):
    index = json.loads(bucket[pub.INDEX_V2_KEY])
    manifest = json.loads(bucket[SNAPSHOT_MANIFEST])
    sections = index["families"]["bill-family"]["tables"]["bill_sections.parquet"]
    artifact = next(art for art in manifest["artifacts"].values() if art["visibility"] == "public")
    if site == "single":
        index["families"]["amendments"]["tables"]["amendments.parquet"]["byteSize"] = size
    elif site == "split-table":
        sections["byteSize"] = size
    elif site == "split-member":
        sections["members"][0]["byteSize"] = size
        if type(size) is int:  # keep the sum consistent, so only the member's own size can be at fault
            sections["byteSize"] = size + sections["members"][1]["byteSize"]
    else:
        artifact["bytes"] = size
    raw = json.dumps(manifest).encode()
    latest = {**json.loads(bucket[pub.SNAPSHOT_POINTER]), "manifest_sha256": sha256(raw).hexdigest()}
    changed = {
        pub.INDEX_V2_KEY: json.dumps(index).encode(),
        SNAPSHOT_MANIFEST: raw,
        pub.SNAPSHOT_POINTER: json.dumps(latest).encode(),
    }
    with pytest.raises(ddk_bridge.BridgeError, match=r"(byteSize|bytes) must be a positive integer, got"):
        _collect({**bucket, **changed})


@pytest.mark.parametrize("size", BAD_SIZES)
def test_no_catalog_member_can_hold_an_unmeasured_size(bucket, size):
    member = _collect(bucket).tables[0].members[0]
    with pytest.raises(ddk_bridge.BridgeError, match="size must be a positive integer"):
        replace(member, size=size)
