"""Keep every version of the large source files in a private bucket.

Source evidence holds originals up to 50 MiB; a larger one leaves only its size and SHA-256
(``source_evidence.BULK_ARCHIVE_HASH_ONLY_BYTES``), because evidence is published. This keeps those files in
``spicy-regs-raw``, which has no public address. Nothing here is published and no build reads it.

A zip of many small records becomes Parquet: one row for each record, with its name, SHA-256 and exact bytes. The
next version stores only the records that are new or changed, and names the version it builds on. That rebuilds and
checks every record of any version, but not the zip file itself; the manifest keeps the zip's own size and SHA-256.
Any other file is kept byte for byte, inside zstd when that saves at least a tenth.

``versions/<family>/<file name>/<number>-<sha256>.json`` is written last, so a version without one was never completed.
"""

import argparse
import hashlib
import json
import os
import re
import shutil
import sys
import tempfile
import zipfile
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import IO, Any
from urllib.parse import urlsplit

import pyarrow as pa
import pyarrow.parquet as pq

BUCKET = "spicy-regs-raw"
SPOOL_ENV = "RAW_COPY_DIR"
SCHEMA = pa.schema([("name", pa.string()), ("sha256", pa.binary(32)), ("content", pa.large_binary())])
#: A zip is stored by record when it holds at least this many, none larger than ``MAX_RECORD_BYTES``.
MIN_RECORDS = 100
MAX_RECORD_BYTES = 256 << 20
ROW_GROUP_BYTES = 64 << 20
MIN_FREE_BYTES = 5 << 30
_CHUNK = 1 << 20
#: Members that are compressed already gain nothing from Parquet.
_COMPRESSED = re.compile(r"\.(pdf|zip|gz|7z|jpe?g|png|gif|docx|xlsx|pptx|parquet)$", re.IGNORECASE)
#: The ways of compressing a zip's records that Python can open. The IRS uses another (Deflate64) in some archives.
_READABLE = {zipfile.ZIP_STORED, zipfile.ZIP_DEFLATED, zipfile.ZIP_BZIP2, zipfile.ZIP_LZMA}
#: File names that say nothing about the file, such as ``export.csv`` of several state registers.
_VAGUE = re.compile(r"(export|rows|download|data|file|index|query|records|results)(\.\w+)*", re.IGNORECASE)
_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]*")


class RawCopyError(RuntimeError):
    """A copy that could not be made or checked."""


class LocalStore:
    """A folder with the layout of the bucket, for tests and for reading a downloaded copy."""

    def __init__(self, root: Path):
        self.root = root

    def keys(self, prefix: str) -> list[str]:
        found = (path.relative_to(self.root).as_posix() for path in self.root.rglob("*") if path.is_file())
        return sorted(key for key in found if key.startswith(prefix))

    def size(self, key: str) -> int | None:
        path = self.root / key
        return path.stat().st_size if path.is_file() else None

    def put(self, path: Path, key: str) -> None:
        target = self.root / key
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(path, target)

    def fetch(self, key: str, path: Path) -> None:
        shutil.copyfile(self.root / key, path)


class R2Store:
    """The private bucket, reached with the publishing key."""

    def __init__(self):
        import boto3

        missing = [name for name in ("R2_ACCESS_KEY_ID", "R2_SECRET_ACCESS_KEY", "R2_ENDPOINT") if not os.environ.get(name)]
        if missing:
            raise RawCopyError(f"Not set: {', '.join(missing)}")
        self.client = boto3.client(
            "s3", endpoint_url=os.environ["R2_ENDPOINT"], region_name="auto",
            aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
            aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"],
        )

    def keys(self, prefix: str) -> list[str]:
        pages = self.client.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix)
        return sorted(item["Key"] for page in pages for item in page.get("Contents", ()))

    def size(self, key: str) -> int | None:
        return next((item["Size"] for item in self.client.list_objects_v2(Bucket=BUCKET, Prefix=key).get("Contents", ())
                     if item["Key"] == key), None)

    def put(self, path: Path, key: str) -> None:
        self.client.upload_file(str(path), BUCKET, key)

    def fetch(self, key: str, path: Path) -> None:
        self.client.download_file(BUCKET, key, str(path))


Store = LocalStore | R2Store


def _digest(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def _records(path: Path) -> list[zipfile.ZipInfo] | None:
    """The zip's records when it is worth storing them one by one, else ``None``."""
    if not zipfile.is_zipfile(path):
        return None
    with zipfile.ZipFile(path) as archive:
        records = [info for info in archive.infolist() if not info.is_dir()]
    names = {info.filename for info in records}
    if len(records) < MIN_RECORDS or len(names) != len(records) or max(info.file_size for info in records) > MAX_RECORD_BYTES:
        return None
    if any(info.compress_type not in _READABLE or info.flag_bits & 1 for info in records):
        return None  # Python can't open these records, or they need a password, so the zip is kept whole.
    return None if sum(bool(_COMPRESSED.search(name)) for name in names) * 2 > len(names) else records


def _set_digest(known: dict[str, bytes]) -> str:
    """One fingerprint for a whole version: every record name with its SHA-256, in name order."""
    total = hashlib.sha256()
    for name in sorted(known):
        total.update(name.encode() + b"\0" + known[name])
    return total.hexdigest()


def _write_changes(path: Path, records: list[zipfile.ZipInfo], prior: dict[str, bytes], target: Path) -> tuple[dict[str, bytes], int]:
    """Write the records that ``prior`` lacks to ``target``; return every record's SHA-256 and how many were written."""
    known: dict[str, bytes] = {}
    rows: list[tuple[str, bytes, bytes]] = []
    written = size = 0
    # Text compresses across records only within one page, so pages are large. zstd 9 halved SEC's submissions.zip.
    with zipfile.ZipFile(path) as archive, pq.ParquetWriter(
        target, SCHEMA, compression="zstd", compression_level=9, use_dictionary=False,
        write_statistics=False, data_page_size=8 << 20,
    ) as writer:
        def flush():
            columns = zip(*rows, strict=True)
            writer.write_table(pa.table([pa.array(column, kind) for column, kind in zip(columns, SCHEMA.types)], schema=SCHEMA))
            rows.clear()

        for info in records:
            content = archive.read(info)
            digest = known[info.filename] = hashlib.sha256(content).digest()
            if prior.get(info.filename) == digest:
                continue
            rows.append((info.filename, digest, content))
            written, size = written + 1, size + len(content)
            if size >= ROW_GROUP_BYTES:
                flush()
                size = 0
        if rows:
            flush()
    return known, written


def _stored_records(path: Path) -> Iterator[tuple[str, bytes, bytes]]:
    for batch in pq.ParquetFile(path).iter_batches(256):
        for row in batch.to_pylist():
            yield row["name"], row["sha256"], row["content"]


def _manifests(store: Store, prefix: str, scratch: Path) -> list[dict]:
    """Every completed version, oldest first."""
    result = []
    for key in store.keys(prefix):
        store.fetch(key, scratch / "manifest.json")
        result.append(json.loads((scratch / "manifest.json").read_text()))
    return result


def _chain(versions: list[dict], sha256: str) -> list[dict]:
    """The versions to read, oldest first, to rebuild the one whose file had this SHA-256."""
    by_sha = {version["sha256"]: version for version in versions}
    chain = [by_sha[sha256]]
    while chain[-1]["base"]:
        chain.append(by_sha[chain[-1]["base"]])
    return chain[::-1]


def _known(store: Store, chain: list[dict], scratch: Path) -> dict[str, bytes]:
    """Each record's SHA-256 in the last version of ``chain``."""
    known: dict[str, bytes] = {}
    for version in chain:
        store.fetch(version["object"], scratch / "prior.parquet")
        table = pq.ParquetFile(scratch / "prior.parquet").read(columns=["name", "sha256"])
        known.update(zip(table["name"].to_pylist(), table["sha256"].to_pylist(), strict=True))
        for name in version["removed"]:
            del known[name]
        (scratch / "prior.parquet").unlink()
    if chain and _set_digest(known) != chain[-1]["records_sha256"]:
        raise RawCopyError(f"The stored records of {chain[-1]['name']} don't add up to their fingerprint")
    return known


def _wrap(path: Path, scratch: Path) -> tuple[Path, str]:
    """The file inside zstd, or the file itself when that saves less than a tenth."""
    target = scratch / "file.zst"
    codec = pa.Codec("zstd", compression_level=9)  # pyarrow's own output stream can't set the level.
    with path.open("rb") as source, target.open("wb") as sink:
        while chunk := source.read(8 << 20):
            sink.write(codec.compress(chunk, asbytes=True))
    if target.stat().st_size > path.stat().st_size * 0.9:
        return path, ""
    with pa.CompressedInputStream(str(target), "zstd") as stream:
        if _stream_digest(stream) != _digest(path):
            raise RawCopyError(f"{path.name} doesn't read back from zstd as it was")
    return target, ".zst"


def _stream_digest(stream) -> str:
    total = hashlib.sha256()
    while chunk := stream.read(_CHUNK):
        total.update(chunk)
    return total.hexdigest()


def keep(store: Store, path: Path, *, family: str, name: str, url: str | None = None,
         expected_sha256: str | None = None, observed_at: str | None = None) -> dict:
    """Store one version of a source file, unless this exact file is stored already; return its manifest."""
    if not _NAME.fullmatch(family) or not _NAME.fullmatch(name):
        raise RawCopyError(f"Not a plain name: {family!r}, {name!r}")
    sha256 = _digest(path)
    if expected_sha256 and sha256 != expected_sha256.removeprefix("sha256:"):
        raise RawCopyError(f"{name} is not the file that was recorded: its SHA-256 is {sha256}")
    prefix = f"versions/{family}/{name}/"
    with tempfile.TemporaryDirectory(prefix="raw-copy-") as folder:
        scratch = Path(folder)
        versions = _manifests(store, prefix, scratch)
        if same := [version for version in versions if version["sha256"] == sha256]:
            return same[0]
        manifest: dict[str, Any] = {
            "format": "spicy-regs-raw-copy", "version": 1, "family": family, "name": name, "sha256": sha256,
            "byte_size": path.stat().st_size, "source_url": url,
            "observed_at": observed_at or datetime.now(UTC).isoformat(timespec="seconds"),
        }
        if records := _records(path):
            earlier = [version for version in versions if version["kind"] == "records"]
            chain = _chain(versions, earlier[-1]["sha256"]) if earlier else []
            prior = _known(store, chain, scratch)
            stored = scratch / "records.parquet"
            known, written = _write_changes(path, records, prior, stored)
            back = {}
            for record, digest, content in _stored_records(stored):
                if hashlib.sha256(content).digest() != digest or known[record] != digest:
                    raise RawCopyError(f"{record} doesn't read back as it was")
                back[record] = digest
            if {**prior, **back} != {**prior, **known} or len(back) != written:
                raise RawCopyError(f"The stored records of {name} are not complete")
            manifest |= {
                "kind": "records", "object": f"records/{family}/{name}/{sha256}.parquet",
                "base": chain[-1]["sha256"] if chain else None, "records": len(known), "stored_records": written,
                "removed": sorted(prior.keys() - known.keys()), "records_sha256": _set_digest(known),
            }
        else:
            stored, suffix = _wrap(path, scratch)
            manifest |= {"kind": "file", "object": f"files/{sha256}{suffix}", "base": None}
        manifest["stored_bytes"] = stored.stat().st_size
        store.put(stored, manifest["object"])
        if store.size(manifest["object"]) != manifest["stored_bytes"]:
            raise RawCopyError(f"{manifest['object']} did not arrive whole")
        note = scratch / "manifest.json"
        note.write_text(json.dumps(manifest, indent=1, sort_keys=True))
        store.put(note, f"{prefix}{len(versions) + 1:05}-{sha256}.json")
    return manifest


def stored(store: Store, family: str, name: str, sha256: str) -> bool:
    """Whether this exact file is kept already, so a job need not download it again."""
    return any(key.endswith(f"-{sha256}.json") for key in store.keys(f"versions/{family}/{name}/"))


def restore(store: Store, family: str, name: str, sha256: str, target: Path) -> dict:
    """Write one version back: the file itself, or a folder of its records; every byte is checked."""
    with tempfile.TemporaryDirectory(prefix="raw-copy-") as folder:
        scratch = Path(folder)
        chain = _chain(_manifests(store, f"versions/{family}/{name}/", scratch), sha256.removeprefix("sha256:"))
        manifest = chain[-1]
        if manifest["kind"] == "file":
            store.fetch(manifest["object"], scratch / "stored")
            codec = "zstd" if manifest["object"].endswith(".zst") else None
            source = pa.CompressedInputStream(str(scratch / "stored"), codec) if codec else (scratch / "stored").open("rb")
            with source, target.open("xb") as sink:
                shutil.copyfileobj(source, sink, _CHUNK)
            if _digest(target) != manifest["sha256"]:
                raise RawCopyError(f"{name} doesn't match its SHA-256")
            return manifest
        known = _known(store, chain, scratch)
        target.mkdir(parents=True)
        left = dict(known)
        for version in reversed(chain):
            store.fetch(version["object"], scratch / "stored")
            for record, digest, content in _stored_records(scratch / "stored"):
                if left.get(record) != digest:
                    continue
                if hashlib.sha256(content).digest() != digest:
                    raise RawCopyError(f"{record} doesn't match its SHA-256")
                path = (target / record).resolve()
                if not path.is_relative_to(target.resolve()):
                    raise RawCopyError(f"{record} points outside the folder")
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(content)
                del left[record]
        if left:
            raise RawCopyError(f"{len(left)} records of {name} are missing")
        return manifest


def plain_name(name: str | None, url: str | None) -> str:
    """A name for the file that stays the same from one version to the next: its own, or the end of its address."""
    parts = urlsplit(url or "")
    folder, _, last = parts.path.rstrip("/").rpartition("/")
    if _VAGUE.fullmatch(last):
        last = "-".join(filter(None, (parts.netloc, folder.rpartition("/")[2], last)))
    text = name or "-".join(filter(None, (last, parts.query))) or parts.netloc
    return re.sub(r"[^A-Za-z0-9._-]+", "-", text).strip("-._")[-120:].lstrip("-._") or "file"


def set_aside(body: IO[bytes], *, sha256: str, byte_size: int, family: str, name: str | None = None, url: str | None = None) -> None:
    """During a build, put a copy where the workflow's last step uploads it. Never fails the build."""
    folder = os.environ.get(SPOOL_ENV)
    if not folder:
        return
    try:
        root, digest = Path(folder), sha256.removeprefix("sha256:")
        root.mkdir(parents=True, exist_ok=True)
        if (root / f"{digest}.json").exists():
            return
        # A build that runs out of disk would lose more than the copy is worth.
        if shutil.disk_usage(root).free < 3 * byte_size + MIN_FREE_BYTES:
            raise RawCopyError("too little free disk")
        body.seek(0)
        with (root / digest).open("wb") as target:
            shutil.copyfileobj(body, target, _CHUNK)
        note = {"family": family, "name": plain_name(name, url), "url": url, "sha256": digest,
                "observed_at": datetime.now(UTC).isoformat(timespec="seconds")}
        (root / f"{digest}.json").write_text(json.dumps(note))
    except Exception as error:
        print(f"::warning::No copy of {plain_name(name, url)} set aside: {error}", file=sys.stderr)


def upload(store: Store, folder: Path) -> int:
    """Store every file that a build set aside; return how many failed. One failure doesn't stop the rest."""
    failed = 0
    for note_path in sorted(folder.glob("*.json")):
        note = json.loads(note_path.read_text())
        body = folder / note["sha256"]
        try:
            kept = keep(store, body, family=note["family"], name=note["name"], url=note["url"],
                        expected_sha256=note["sha256"], observed_at=note["observed_at"])
        except Exception as error:
            failed += 1
            print(f"::warning::{note['name']} was not kept: {type(error).__name__}: {error}", file=sys.stderr)
            continue
        print(json.dumps({key: kept[key] for key in ("name", "sha256", "kind", "byte_size", "stored_bytes")}))
        body.unlink()
        note_path.unlink()
    return failed


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="raw-copies", description=(__doc__ or "").partition("\n")[0])
    commands = parser.add_subparsers(dest="command", required=True)
    one = commands.add_parser("keep", help="Store one file")
    one.add_argument("file", type=Path)
    one.add_argument("--family", required=True)
    one.add_argument("--name", help="Defaults to the file's name")
    one.add_argument("--url")
    one.add_argument("--expect-sha256", help="Refuse any other file")
    many = commands.add_parser("upload", help="Store what a build set aside")
    many.add_argument("folder", type=Path)
    has = commands.add_parser("stored", help="Exit with 0 when this exact file is kept already")
    has.add_argument("family")
    has.add_argument("name")
    has.add_argument("sha256")
    back = commands.add_parser("restore", help="Write one version back and check it")
    back.add_argument("family")
    back.add_argument("name")
    back.add_argument("sha256")
    back.add_argument("target", type=Path)
    args = parser.parse_args(argv)
    store = R2Store()
    if args.command == "upload":
        sys.exit(1 if upload(store, args.folder) else 0)
    if args.command == "stored":
        sys.exit(0 if stored(store, args.family, args.name, args.sha256) else 1)
    if args.command == "keep":
        result = keep(store, args.file, family=args.family, name=args.name or args.file.name, url=args.url,
                      expected_sha256=args.expect_sha256)
    else:
        result = restore(store, args.family, args.name, args.sha256, args.target)
    print(json.dumps({key: value for key, value in result.items() if key != "removed"}, indent=1))


if __name__ == "__main__":
    main()
