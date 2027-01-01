"""Replay an EPA family from a dated manifest of retained, SHA-256 pinned originals.

Paths are relative to the local manifest. A private R2 replay instead reads
epa/<family>/manifests/<digest>.json and epa/<family>/objects/<digest>.
Only the source URL, observation dates and hashes belong in public evidence.
Never fetch from a URL supplied by the manifest.
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from contextlib import closing
from dataclasses import dataclass
from datetime import UTC, date, datetime
import hashlib
import json
from pathlib import Path
import re
from tempfile import TemporaryDirectory
from typing import Any, cast
from urllib.parse import parse_qsl, urlsplit

from spicy_docs.reading.json_input import load_bounded_json

from spicy_regs.contract_types import described_schema
from spicy_regs.epa_catalog import FAMILIES, SOURCES
from spicy_regs.generations import build_generation
from spicy_regs.raw_copies import BUCKET, R2Store
from spicy_regs.source_evidence import CaptureEvidence

_MANIFEST_LIMIT = 2 << 20
_OBJECT_LIMIT = 2 << 30
_RELEASE_LIMIT = 8 << 30
_SHA = re.compile("[a-f0-9]{64}")
_EPA_HOST = re.compile(r"(?:[a-z0-9][a-z0-9-]*\.)*epa\.gov")
_EPA_ARCGIS = re.compile(r"/cJ9YHowT8TU7DUyn/[Aa]rc[Gg][Ii][Ss]/rest/services/.+")


@dataclass(frozen=True)
class Pin:
    table: str
    path: str
    url: str
    sha256: str
    observed_on: str


def _check_url(url: str) -> None:
    """Only journal clean publisher URLs, including EPA's ArcGIS tenant."""
    error = ValueError("Expected an official EPA HTTPS source URL without credentials")
    if not url.startswith("https://") or not re.fullmatch(r"[\x21-\x7e]{1,2048}", url) or "#" in url:
        raise error
    try:
        parts = urlsplit(url)
        pairs = parse_qsl(parts.query, strict_parsing=True, keep_blank_values=True, max_num_fields=24)
    except ValueError:
        raise error from None
    arcgis = parts.netloc == "services.arcgis.com" and _EPA_ARCGIS.fullmatch(parts.path)
    if not arcgis and not _EPA_HOST.fullmatch(parts.netloc):
        raise error
    if not re.fullmatch(r"/(?:[a-zA-Z0-9_.,:/()-]|%20)+", parts.path) or any(
        part in {"", ".", ".."} for part in parts.path[1:].split("/")
    ):
        raise error
    # Credentialed API extracts must omit keys, signatures and contact details.
    # Permit only the public selectors used for ArcGIS and CAMPD.
    selectors = {
        "f": r"json|pjson|geojson|csv",
        "where": r"1=1|(?:OBJECTID|limitation_id)=[0-9]+",
        "returngeometry": r"true|false",
        "outfields": r"\*|[a-z0-9_,]+",
        "orderbyfields": r"(?:OBJECTID|limitation_id)(?: ASC)?",
        "resultoffset": r"[0-9]+",
        "resultrecordcount": r"[0-9]+",
        "year": r"[0-9]{4}",
        "begindate": r"[0-9]{4}-[0-9]{2}-[0-9]{2}",
        "enddate": r"[0-9]{4}-[0-9]{2}-[0-9]{2}",
        "page": r"[0-9]+",
        "perpage": r"[0-9]+",
    }
    if len(pairs) != len({key.casefold() for key, _ in pairs}):
        raise error
    for key, val in pairs:
        pattern = selectors.get(key.casefold())
        if not pattern or not re.fullmatch(pattern, val, re.IGNORECASE):
            raise error


def _date(raw: str) -> date:
    try:
        result = date.fromisoformat(raw)
    except (TypeError, ValueError):
        raise ValueError("Expected ISO release and observation dates") from None
    if raw != result.isoformat():
        raise ValueError("Expected YYYY-MM-DD")
    return result


def _manifest(raw: bytes, family: str) -> tuple[date, list[Pin]]:
    parsed = load_bounded_json(
        raw,
        source="EPA manifest",
        error_type=ValueError,
        number_policy="integer",
        max_bytes=_MANIFEST_LIMIT,
        max_depth=6,
    )
    if not isinstance(parsed, dict):
        raise ValueError("Expected an EPA manifest object")
    doc = cast(dict[str, Any], parsed)
    if (
        family not in SOURCES
        or set(doc) != {"family", "as_of", "inputs"}
        or doc["family"] != family
        or not isinstance(doc["inputs"], list)
    ):
        raise ValueError("Wrong EPA manifest shape or family")
    as_of = _date(doc["as_of"])
    if as_of > datetime.now(UTC).date():
        raise ValueError("EPA release is dated in the future")
    pins: list[Pin] = []
    seen = set()
    paths: dict[str, str] = {}
    for item in doc["inputs"]:
        if (
            not isinstance(item, dict)
            or set(item) != {"table", "path", "url", "sha256", "observed_on"}
            or not all(isinstance(v, str) for v in item.values())
        ):
            raise ValueError("Invalid EPA input declaration")
        pin = Pin(**item)
        _check_url(pin.url)
        if (
            not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9._-]*(?:/[a-zA-Z0-9][a-zA-Z0-9._-]*)*", pin.path)
            or re.match(r"(?i)^[^/]+\.(gov|com|org|net)\.?/", pin.path)
            or len(pin.path) > 512
            or paths.setdefault(pin.path, pin.sha256) != pin.sha256
        ):
            raise ValueError("Expected a single relative file identity beneath the EPA manifest")
        if not _SHA.fullmatch(pin.sha256) or _date(pin.observed_on) > as_of:
            raise ValueError("Invalid EPA SHA-256 or observation date")
        if (pin.table, pin.sha256) in seen:
            raise ValueError("Duplicate EPA source for a table")
        seen.add((pin.table, pin.sha256))
        pins.append(pin)
    if {p.table for p in pins} != set(SOURCES[family]):
        raise ValueError("Declare all and only the input tables for this EPA family")
    return as_of, pins


def _local(root: Path, relative: str) -> Path:
    path = root / relative
    if path.resolve() != path or not path.is_file() or path.stat().st_size == 0:
        raise ValueError("Expected a nonempty regular EPA source without symlinks")
    return path


def build(*, family: str, manifest: Path, output_dir: Path, archive_root: Path | None = None):
    """Verify inputs before reading, check them again before sealing and adopt only new table outputs."""
    if manifest.is_symlink() or not manifest.is_file():
        raise ValueError("Expected a local EPA manifest")
    with manifest.open("rb") as stream:
        raw = stream.read(_MANIFEST_LIMIT + 1)
    as_of, pins = _manifest(raw, family)
    digest = hashlib.sha256(raw).hexdigest()
    root = manifest.resolve().parent
    paths = {pin.path: _local(root, pin.path) for pin in pins}
    from spicy_regs.schemas.epa import SCHEMAS
    from spicy_regs.transforms.build_epa import build_tables

    output_dir.mkdir(parents=True, exist_ok=False)
    evidence = CaptureEvidence(output_dir, family, archive_root=archive_root, policy="hash_only")
    try:
        inputs: dict[str, list[Path]] = {table: [] for table in SOURCES[family]}
        evidence.event(
            "epa-release",
            as_of=as_of.isoformat(),
            manifest_sha256=digest,
            sources=[{"table": p.table, "sha256": p.sha256, "observed_on": p.observed_on} for p in pins],
        )
        for pin in pins:
            path = paths[pin.path]
            receipt = evidence.retain_file(
                path, stage=pin.table, raw_source=True, original_location=pin.url, source_url=pin.url
            )
            if receipt["sha256"] != f"sha256:{pin.sha256}":
                raise ValueError("EPA source SHA-256 differs from its manifest")
            inputs[pin.table].append(path)
        with TemporaryDirectory(dir=output_dir) as scratch:
            tables = build_tables(family=family, inputs=inputs, output_dir=Path(scratch))
            # One archive can supply more than one table. Recheck each file once.
            for relative, expected in {p.path: p.sha256 for p in pins}.items():
                with _local(root, relative).open("rb") as stream:
                    if hashlib.file_digest(stream, "sha256").hexdigest() != expected:
                        raise ValueError("EPA input changed during the build")
            with manifest.open("rb") as stream:
                if manifest.is_symlink() or raw != stream.read(_MANIFEST_LIMIT + 1):
                    raise ValueError("EPA manifest changed during the build")
            artifact = build_generation(
                output_dir / "generation",
                family=family,
                files=tuple(tables.values()),
                expected_keys=tuple(f"{table}.parquet" for table in FAMILIES[family]),
                schemas={table: described_schema(SCHEMAS[table]) for table in FAMILIES[family]},
                inputs=evidence.inputs(),
                owned_output_root=output_dir,
            )
    except BaseException as error:
        evidence.finish(error)
        raise
    evidence.finish()
    return artifact, evidence.artifact_dir


def _download(client, bucket: str, key: str, dest: Path, digest: str, limit: int) -> int:
    """Read a private object once, with declared and actual byte limits."""
    obj = client.get_object(Bucket=bucket, Key=key)
    observed = hashlib.sha256()
    size = 0
    with closing(obj["Body"]) as body:
        if not 0 < obj["ContentLength"] <= limit:
            raise ValueError("Private EPA input exceeds replay limits")
        dest.parent.mkdir(parents=True, exist_ok=True)
        with dest.open("xb") as out:
            while chunk := body.read(1 << 20):
                size += len(chunk)
                if size > obj["ContentLength"]:
                    raise ValueError("EPA object exceeded its declared size")
                observed.update(chunk)
                out.write(chunk)
        if observed.hexdigest() != digest or size != obj["ContentLength"]:
            raise ValueError("Private EPA input differs from its SHA-256 pin or size")
    return size


def _restore(root: Path, family: str, bucket: str, digest: str) -> Path:
    if (
        family not in SOURCES
        or not _SHA.fullmatch(digest)
        or not re.fullmatch(r"[a-z0-9][a-z0-9-]{1,61}[a-z0-9]", bucket)
    ):
        raise ValueError("Invalid private EPA manifest selection")
    client = R2Store().client
    manifest = root / "release.json"
    prefix = f"epa/{family}"
    _download(client, bucket, f"{prefix}/manifests/{digest}.json", manifest, digest, _MANIFEST_LIMIT)
    _, pins = _manifest(manifest.read_bytes(), family)
    remaining = _RELEASE_LIMIT
    saved: dict[str, Path] = {}
    for pin in pins:
        dest = root / pin.path
        if pin.sha256 not in saved:
            remaining -= _download(
                client, bucket, f"{prefix}/objects/{pin.sha256}", dest, pin.sha256, min(remaining, _OBJECT_LIMIT)
            )
            saved[pin.sha256] = dest
        elif saved[pin.sha256] != dest:
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.hardlink_to(saved[pin.sha256])
    return manifest


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--family", choices=sorted(FAMILIES), required=True)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--manifest", type=Path)
    source.add_argument("--r2-manifest-sha256")
    parser.add_argument("--r2-bucket", default=BUCKET)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--archive-root", type=Path, help="Scratch archive for offline rehearsals only")
    args = parser.parse_args(argv)
    with TemporaryDirectory(prefix="epa-replay-") as scratch:
        manifest = args.manifest or _restore(Path(scratch), args.family, args.r2_bucket, args.r2_manifest_sha256)
        artifact, evidence_dir = build(
            family=args.family, manifest=manifest, output_dir=args.output_dir, archive_root=args.archive_root
        )
    print(
        json.dumps(
            {
                "directory": str(args.output_dir / "generation"),
                "sourceEvidence": str(evidence_dir),
                "logicalId": artifact.pin.logical_id,
                "artifactDigest": artifact.pin.artifact_digest,
            }
        )
    )


if __name__ == "__main__":
    main()
