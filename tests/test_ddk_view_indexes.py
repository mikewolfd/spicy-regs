"""The indexes behind the federation's combined lists: built once, uploaded file first, selected last."""

from email.message import Message
from hashlib import sha256
import json
from types import SimpleNamespace
from urllib.error import HTTPError

import pytest

from tests.test_ddk_bridge import _LoopbackR2Server

pytest.importorskip("ddk")
from spicy_regs import ddk_view_indexes as indexes  # noqa: E402

VIEW = {"id": "filings", "sources": [{"catalog": "one"}, {"catalog": "two"}]}


@pytest.fixture
def store():
    return _LoopbackR2Server()


def public(store):
    def fetch(url, limit=0):
        key = url.removeprefix(indexes.DEFAULT_PUBLIC_BASE_URL + "/")
        if key not in store.objects:
            raise HTTPError(url, 404, "Not Found", Message(), None)
        return store.objects[key]

    return fetch


def built(folder, data=b"rows"):
    digest = sha256(data).hexdigest()
    folder.mkdir(parents=True, exist_ok=True)
    (folder / f"{digest}.parquet").write_bytes(data)
    index = {"sha256": digest, "rows": 1, "byteSize": len(data), "counts": {}}
    (folder / "current.json").write_text(json.dumps({"version": digest, "index": index}))
    return digest


def test_the_file_is_public_before_the_pointer_selects_it(tmp_path, store):
    first = built(tmp_path / "a")
    indexes.publish_index("filings", tmp_path / "a", store, "bucket", public(store))
    second = built(tmp_path / "b", b"more rows")
    indexes.publish_index("filings", tmp_path / "b", store, "bucket", public(store))
    pointer = "ddk-indexes/filings/current.json"
    assert [put["key"] for put in store.put_log] == [
        f"ddk-indexes/filings/{first}.parquet",
        pointer,
        f"ddk-indexes/filings/{second}.parquet",
        pointer,
    ]
    assert json.loads(store.objects[pointer])["index"]["sha256"] == second
    assert f"ddk-indexes/filings/{first}.parquet" in store.objects, "a reader may still be on the last page of it"


def test_a_damaged_public_file_is_never_selected(tmp_path, store):
    digest = built(tmp_path)
    store.seed(f"ddk-indexes/filings/{digest}.parquet", b"something else")
    with pytest.raises(ValueError, match="differs from the one built"):
        indexes.publish_index("filings", tmp_path, store, "bucket", public(store))
    assert "ddk-indexes/filings/current.json" not in store.objects


@pytest.fixture
def federation(monkeypatch, store):
    """A published federation of two catalogs. ``locks`` says what each catalog has published since."""
    locks = {"one": "1", "two": "2"}
    specs = {name: {"current": f"https://{name}.example.org/current.json"} for name in locks}
    manifest = {"combinedViews": [VIEW], "catalogs": {k: {"lockSha256": v} for k, v in locks.items()}}
    source = SimpleNamespace(data=b"rows", builds=0)

    def prepare(profile, peers, view, folder, **_):
        assert set(peers) == {"one", "two"}
        digest = sha256(source.data).hexdigest()
        rebuilt = not (folder / f"{digest}.parquet").exists()
        if rebuilt:
            source.builds += 1
            built(folder, source.data)
        return json.loads((folder / "current.json").read_bytes()), rebuilt

    refresh = indexes.federation_refresh
    monkeypatch.setattr(refresh, "load_published_profile", lambda *_, **__: {"catalogs": specs})
    monkeypatch.setattr(refresh, "_previous", lambda *_: (manifest, {}))
    monkeypatch.setattr(refresh, "_resolve", lambda spec, raw, folder, _: {**spec, "lockSha256": locks[folder.name]})
    monkeypatch.setattr(
        indexes, "combined_view", lambda *_: type("View", (), {"name": "filings", "inputs": {"one": {}, "two": {}}})
    )
    monkeypatch.setattr(indexes, "prepare_index", prepare)
    for url in (indexes.FEDERATION_URL, *(spec["current"] for spec in specs.values())):
        store.seed(url.removeprefix(indexes.DEFAULT_PUBLIC_BASE_URL + "/"), b"{}")
    return locks, source


def test_an_index_is_built_and_uploaded_only_when_its_sources_change(tmp_path, store, federation):
    _, source = federation

    def run(name, publish=True):
        (receipt,) = indexes.refresh_indexes(
            tmp_path / name, publish=publish, fetch=public(store), client=store, bucket="bucket"
        )
        return receipt["status"], receipt["rebuilt"]

    assert run("dry", publish=False) == ("checked", True)
    assert store.put_log == []
    assert run("first") == ("published", True)
    assert run("again") == ("unchanged", False)
    source.data = b"new rows"
    assert run("changed") == ("published", True)
    assert source.builds == 3 and len(store.put_log) == 4


def test_a_catalog_newer_than_the_federation_stops_the_build(tmp_path, store, federation):
    locks, _ = federation
    locks["two"] = "3"
    with pytest.raises(ValueError, match="Refresh the federation first"):
        indexes.refresh_indexes(tmp_path, fetch=public(store))
    assert store.put_log == []


def test_a_trial_checks_the_federation_it_built_instead_of_the_live_one(tmp_path, store, federation, monkeypatch):
    """The live federation names the catalogs from before the trial, so a catalog that has published since failed it."""
    locks, _ = federation
    locks["two"] = "3"
    base = indexes.FEDERATION_URL.removesuffix("current.json")

    def previous(_, pointer, fetch):
        name = json.loads(pointer).get("manifest")
        return (json.loads(fetch(base + name)) if name else live), {}

    live = {"combinedViews": [VIEW], "catalogs": {"one": {"lockSha256": "1"}, "two": {"lockSha256": "2"}}}
    monkeypatch.setattr(indexes.federation_refresh, "_previous", previous)
    trial = tmp_path / "trial"
    (trial / "releases").mkdir(parents=True)
    with pytest.raises(ValueError, match="No federation"):
        indexes.refresh_indexes(tmp_path / "none", trial=trial, fetch=public(store))
    (trial / "current.json").write_text(json.dumps({"manifest": "releases/new.json"}))
    (trial / "releases/new.json").write_text(
        json.dumps({**live, "catalogs": {"one": {"lockSha256": "1"}, "two": {"lockSha256": "3"}}})
    )

    with pytest.raises(ValueError, match="Refresh the federation first"):
        indexes.refresh_indexes(tmp_path / "live", fetch=public(store))
    (receipt,) = indexes.refresh_indexes(tmp_path / "new", trial=trial, fetch=public(store))
    assert receipt["status"] == "checked"
    with pytest.raises(ValueError, match="only for the published federation"):
        indexes.refresh_indexes(tmp_path / "publish", trial=trial, publish=True, fetch=public(store), client=store)
    assert store.put_log == []
