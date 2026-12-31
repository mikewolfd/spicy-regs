"""Large source files come back exactly as they were, and a failed copy never stops a build."""

import hashlib
import io
import json
import random
import zipfile
from pathlib import Path

import httpx
import pytest

from spicy_regs import raw_copies, source_evidence
from spicy_regs.raw_copies import LocalStore, RawCopyError, keep, restore
from spicy_regs.source_evidence import CaptureEvidence


def _zip(path: Path, records: dict[str, bytes]) -> Path:
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as archive:
        for name, content in records.items():
            archive.writestr(name, content)
    return path


def _filings(count: int = 150) -> dict[str, bytes]:
    return {f"CIK{n:010}.json": json.dumps({"cik": n, "forms": ["10-K"] * n}).encode() for n in range(count)}


def _restored(folder: Path) -> dict[str, bytes]:
    return {path.relative_to(folder).as_posix(): path.read_bytes() for path in folder.rglob("*") if path.is_file()}


def test_a_later_zip_stores_only_what_changed_and_each_version_comes_back(tmp_path):
    store = LocalStore(tmp_path / "bucket")
    first = _filings()
    second = {**first, "CIK0000000003.json": b"changed", "new/CIK9.json": b"added"}
    del second["CIK0000000005.json"]
    third = {**second, "CIK0000000005.json": first["CIK0000000005.json"], "CIK0000000003.json": first["CIK0000000003.json"]}
    kept = [keep(store, _zip(tmp_path / f"{n}.zip", records), family="sec-edgar", name="submissions.zip")
            for n, records in enumerate((first, second, third))]
    assert [version["stored_records"] for version in kept] == [150, 2, 2]
    assert [version["records"] for version in kept] == [150, 150, 151]
    assert kept[1]["base"] == kept[0]["sha256"] and kept[1]["removed"] == ["CIK0000000005.json"]
    for n, records in enumerate((first, second, third)):
        restore(store, "sec-edgar", "submissions.zip", kept[n]["sha256"], tmp_path / f"back{n}")
        assert _restored(tmp_path / f"back{n}") == records


def test_the_same_file_is_stored_once(tmp_path):
    store = LocalStore(tmp_path / "bucket")
    path = _zip(tmp_path / "a.zip", _filings())
    first = keep(store, path, family="f", name="a.zip")
    before = store.keys("")
    assert keep(store, path, family="f", name="a.zip") == first and store.keys("") == before


def test_a_job_can_ask_whether_a_file_is_kept(tmp_path):
    store = LocalStore(tmp_path / "bucket")
    path = _zip(tmp_path / "a.zip", _filings())
    assert not raw_copies.stored(store, "sec", "a.zip", hashlib.sha256(path.read_bytes()).hexdigest())
    kept = keep(store, path, family="sec", name="a.zip")
    assert raw_copies.stored(store, "sec", "a.zip", kept["sha256"])
    assert not raw_copies.stored(store, "sec", "a.zip", "0" * 64)


@pytest.mark.parametrize(("content", "suffix"), [
    (b"name,amount\n" * 1_500_000, ".zst"),  # Longer than one compressed block.
    (random.Random(1).randbytes(20000), ""),
], ids=["text", "noise"])
def test_any_other_file_is_kept_byte_for_byte(tmp_path, content, suffix):
    store = LocalStore(tmp_path / "bucket")
    path = tmp_path / "owners.csv"
    path.write_bytes(content)
    kept = keep(store, path, family="cms", name="owners.csv")
    assert kept["object"] == f"files/{hashlib.sha256(content).hexdigest()}{suffix}"
    restore(store, "cms", "owners.csv", kept["sha256"], tmp_path / "back.csv")
    assert (tmp_path / "back.csv").read_bytes() == content


def test_a_zip_of_pdfs_stays_a_zip(tmp_path):
    pdfs = {f"{n}.pdf": random.Random(n).randbytes(200) for n in range(120)}
    assert keep(LocalStore(tmp_path / "bucket"), _zip(tmp_path / "p.zip", pdfs), family="f", name="p.zip")["kind"] == "file"


def test_a_zip_that_python_cannot_open_is_kept_whole(tmp_path):
    """The IRS packs some Form 990 archives with Deflate64, which Python can list but not read."""
    path = _zip(tmp_path / "2020_TEOS_XML_CT1.zip", _filings())
    body = path.read_bytes()
    with zipfile.ZipFile(path) as archive:
        starts = [info.header_offset + 8 for info in archive.infolist()]
        entry = archive.start_dir
    changed = bytearray(body)
    while body[entry:entry + 4] == b"PK\x01\x02":
        starts.append(entry + 10)
        entry += 46 + sum(int.from_bytes(body[entry + at:entry + at + 2], "little") for at in (28, 30, 32))
    for start in starts:
        changed[start:start + 2] = (9).to_bytes(2, "little")
    path.write_bytes(changed)
    with zipfile.ZipFile(path) as archive, pytest.raises(NotImplementedError):
        archive.read(archive.namelist()[0])
    store = LocalStore(tmp_path / "bucket")
    kept = keep(store, path, family="irs", name=path.name)
    assert kept["kind"] == "file"
    restore(store, "irs", path.name, kept["sha256"], tmp_path / "back.zip")
    assert (tmp_path / "back.zip").read_bytes() == bytes(changed)


def test_a_file_other_than_the_recorded_one_is_refused(tmp_path):
    store = LocalStore(tmp_path / "bucket")
    path = tmp_path / "x.csv"
    path.write_bytes(b"new")
    with pytest.raises(RawCopyError, match="not the file that was recorded"):
        keep(store, path, family="f", name="x.csv", expected_sha256="sha256:" + "0" * 64)
    assert store.keys("") == []


def test_damaged_records_are_noticed(tmp_path):
    store = LocalStore(tmp_path / "bucket")
    first = keep(store, _zip(tmp_path / "a.zip", _filings()), family="f", name="a.zip")
    other = keep(LocalStore(tmp_path / "other"), _zip(tmp_path / "b.zip", _filings(149)), family="f", name="a.zip")
    (store.root / first["object"]).write_bytes((tmp_path / "other" / other["object"]).read_bytes())
    with pytest.raises(RawCopyError, match="don't add up"):
        restore(store, "f", "a.zip", first["sha256"], tmp_path / "back")


def test_a_record_name_cannot_leave_the_folder(tmp_path):
    store = LocalStore(tmp_path / "bucket")
    kept = keep(store, _zip(tmp_path / "a.zip", {**_filings(), "../out.txt": b"x"}), family="f", name="a.zip")
    with pytest.raises(RawCopyError, match="outside"):
        restore(store, "f", "a.zip", kept["sha256"], tmp_path / "back")
    assert not (tmp_path / "out.txt").exists()


def _aside(content: bytes, **fields):
    raw_copies.set_aside(io.BytesIO(content), sha256=hashlib.sha256(content).hexdigest(), byte_size=len(content), family="f", **fields)


def test_setting_a_file_aside_never_fails_the_build(tmp_path, monkeypatch, capsys):
    _aside(b"rows", name="big.csv")  # Nothing is asked for, so nothing happens.
    (tmp_path / "file").write_bytes(b"")
    monkeypatch.setenv(raw_copies.SPOOL_ENV, str(tmp_path / "file" / "folder"))
    _aside(b"rows", name="big.csv")
    monkeypatch.setenv(raw_copies.SPOOL_ENV, str(tmp_path / "spool"))
    monkeypatch.setattr(raw_copies, "MIN_FREE_BYTES", 1 << 60)
    _aside(b"rows", name="big.csv")
    assert capsys.readouterr().err.count("No copy of big.csv") == 2
    assert list((tmp_path / "spool").iterdir()) == []


def test_one_failed_upload_leaves_its_file_and_goes_on(tmp_path, monkeypatch, capsys):
    spool, store = tmp_path / "spool", LocalStore(tmp_path / "bucket")
    monkeypatch.setenv(raw_copies.SPOOL_ENV, str(spool))
    monkeypatch.setattr(raw_copies, "MIN_FREE_BYTES", 0)
    for name in ("good.csv", "damaged.csv"):
        _aside(name.encode(), name=name)
    (spool / hashlib.sha256(b"damaged.csv").hexdigest()).write_bytes(b"other")
    assert raw_copies.upload(store, spool) == 1
    assert len(store.keys("versions/")) == 1 and len(list(spool.glob("*.json"))) == 1
    assert "damaged.csv was not kept" in capsys.readouterr().err


@pytest.mark.parametrize(("name", "url", "expected"), [
    ("FARA All.csv", None, "FARA-All.csv"),
    (None, "https://a.gov/files/2024q1_form345.zip", "2024q1_form345.zip"),
    (None, "https://a.gov/export/?kind=all&fmt=csv", "a.gov-export-kind-all-fmt-csv"),
    (None, "https://data.oregon.gov/api/v3/views/tckn-sxa6/export.csv", "data.oregon.gov-tckn-sxa6-export.csv"),
    (None, "https://data.texas.gov/api/v3/views/9cir-efmm/export.csv", "data.texas.gov-9cir-efmm-export.csv"),
    (None, "https://a.gov/", "a.gov"),
])
def test_a_file_keeps_one_name_from_version_to_version(name, url, expected):
    assert raw_copies.plain_name(name, url) == expected


@pytest.mark.parametrize("policy", ["hash_only", "full"])
def test_a_build_sets_aside_only_what_its_evidence_leaves_out(tmp_path, monkeypatch, policy):
    monkeypatch.setenv(raw_copies.SPOOL_ENV, str(tmp_path / "spool"))
    monkeypatch.setattr(raw_copies, "MIN_FREE_BYTES", 0)
    evidence = CaptureEvidence(tmp_path / "run", "fara", archive_root=tmp_path / "archive", policy="full")
    source = evidence.for_source("fara", policy, parser_version="1", policy_decision_id="test")
    (tmp_path / "small.csv").write_bytes(b"small")
    source.retain_file(tmp_path / "small.csv", stage="acquire", raw_source=True)
    with httpx.Client(transport=source.transport(
        httpx.MockTransport(lambda _: httpx.Response(200, content=b"fetched")), stage="acquire", max_bytes=100,
    )) as client:
        client.get("https://a.gov/fetched.csv")
    notes = [json.loads(path.read_text()) for path in (tmp_path / "spool").glob("*.json")]
    assert sorted(note["name"] for note in notes) == (["fetched.csv", "small.csv"] if policy == "hash_only" else [])


def test_a_build_sets_aside_a_file_over_the_limit(tmp_path, monkeypatch):
    monkeypatch.setenv(raw_copies.SPOOL_ENV, str(tmp_path / "spool"))
    monkeypatch.setattr(raw_copies, "MIN_FREE_BYTES", 0)
    monkeypatch.setattr(source_evidence, "BULK_ARCHIVE_HASH_ONLY_BYTES", 10)
    evidence = CaptureEvidence(tmp_path / "run", "fara", archive_root=tmp_path / "archive", policy="full")
    evidence.retain_bytes(b"x" * 11, stage="acquire", raw_source=True, resolved_url="https://a.gov/bytes.csv")
    (tmp_path / "file.csv").write_bytes(b"y" * 11)
    evidence.retain_file(tmp_path / "file.csv", stage="acquire", raw_source=True)
    with httpx.Client(transport=evidence.transport(
        httpx.MockTransport(lambda _: httpx.Response(200, content=b"z" * 11)), stage="acquire", max_bytes=100,
    )) as client:
        client.get("https://a.gov/fetched.csv")
    store = LocalStore(tmp_path / "bucket")
    assert raw_copies.upload(store, tmp_path / "spool") == 0
    assert {key.split("/")[2] for key in store.keys("versions/")} == {"bytes.csv", "file.csv", "fetched.csv"}
