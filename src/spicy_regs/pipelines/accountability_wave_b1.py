"""Build one complete Wave B-1 accountability generation from verified archive parts."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
from tempfile import TemporaryDirectory

import pyarrow.parquet as pq

from spicy_regs.contract_types import described_schema
from spicy_regs.generations import build_generation
from spicy_regs.schemas.accountability_wave_b1 import FAMILY, SCHEMAS
from spicy_regs.source_evidence import CaptureEvidence
from spicy_regs.sources import r2, wave_b1
from spicy_regs.transforms.build_accountability_wave_b1 import build_accountability_wave_b1


def directory_fetcher(raw_dir: Path) -> wave_b1.Fetch:
    """Replay verified Wave B-1 bucket keys from a local mirror directory without touching R2."""
    root = Path(raw_dir).resolve()

    def fetch(key: str) -> bytes:
        if not key or "\\" in key or "\x00" in key:
            raise ValueError(f"Wave B-1: invalid archive key {key!r}")
        rel = PurePosixPath(key)
        if rel.is_absolute() or ".." in rel.parts or not rel.parts:
            raise ValueError(f"Wave B-1: invalid archive key {key!r}")
        path = (root / Path(*rel.parts)).resolve()
        if not path.is_relative_to(root):
            raise ValueError(f"Wave B-1: archive key escapes raw directory: {key!r}")
        if not path.is_file():
            raise FileNotFoundError(f"Wave B-1: missing local archive object for key {key!r}")
        with path.open("rb") as stream:
            return stream.read(wave_b1.CHUNK_BYTES + 1)

    return fetch


def _record_manifest_evidence(
    evidence: CaptureEvidence,
    manifest_bytes: bytes,
    entries: dict[str, dict],
    table_rows: dict[str, int],
) -> None:
    """Retain only the verified manifest metadata and per-file digests, never raw FJC or bulk archive bytes."""
    evidence.retain_bytes(
        manifest_bytes,
        stage="wave-b1-manifest",
        private_control=True,
    )
    retained_files = [
        {
            "filename": name,
            "dataset": entry["dataset"],
            "source_url": entry["url"],
            "source_sha256": entry["archive"]["sha256"],
            "bytes": entry["archive"]["bytes"],
            "tier": entry["tier"],
            "storage_tier": entry["storage_tier"],
            "requires_pii_filter": entry["requires_pii_filter"],
            "part_count": len(entry["archive"]["parts"]),
            "sidecar_sha256": entry["archive"]["sidecar"]["sha256"],
        }
        for name, entry in sorted(entries.items())
    ]
    evidence.event(
        "wave-b1-selection",
        manifest_key=wave_b1.MANIFEST_KEY,
        manifest_sha256="sha256:" + hashlib.sha256(manifest_bytes).hexdigest(),
        complete=True,
        files=retained_files,
        table_rows=table_rows,
        pii_policy="FJC IDB raw archives stay private; Parquet holds only PII-filtered approved columns.",
    )


def build(
    fetch: wave_b1.Fetch,
    output_dir: Path,
    *,
    archive_root: Path | None = None,
):
    """Verify all 11 pinned Wave B-1 originals, build the 8 Parquet tables, and seal a complete-family generation."""
    output_dir = Path(output_dir)
    generation_dir = output_dir / "generation"
    if generation_dir.exists() or generation_dir.is_symlink():
        raise ValueError("Use a fresh output directory for each Wave B-1 generation")

    captured_manifest: dict[str, bytes] = {}

    def recording_fetch(key: str) -> bytes:
        if key == wave_b1.MANIFEST_KEY and "bytes" in captured_manifest:
            return captured_manifest["bytes"]
        data = fetch(key)
        if key == wave_b1.MANIFEST_KEY:
            captured_manifest["bytes"] = data
        return data

    evidence = CaptureEvidence(output_dir, FAMILY, archive_root=archive_root)
    try:
        with TemporaryDirectory(dir=output_dir) as staging:
            tables_dir = Path(staging) / "tables"
            table_paths = build_accountability_wave_b1(recording_fetch, tables_dir)
            manifest_bytes = captured_manifest["bytes"]
            entries = wave_b1.read_manifest(manifest_bytes)
            by_stem = {path.stem: path for path in table_paths}
            if set(by_stem) != set(SCHEMAS):
                raise ValueError("Wave B-1 builder emitted unexpected table set")
            ordered_files = tuple(by_stem[name] for name in SCHEMAS)
            table_rows: dict[str, int] = {}
            for name, path in zip(SCHEMAS, ordered_files, strict=True):
                meta = pq.read_metadata(path)
                table_rows[name] = meta.num_rows
            _record_manifest_evidence(evidence, manifest_bytes, entries, table_rows)
            artifact = build_generation(
                output_dir / "generation",
                family=FAMILY,
                files=ordered_files,
                expected_keys=tuple(f"{name}.parquet" for name in SCHEMAS),
                schemas={name: described_schema(schema) for name, schema in SCHEMAS.items()},
                inputs=evidence.inputs(),
                publication_status="complete-family",
                owned_output_root=output_dir,
            )
    except BaseException as error:
        evidence.finish(error)
        raise
    evidence.finish()
    return artifact, evidence.artifact_dir


def _r2_archive_client():
    r2.require_credentials("Wave B-1 archive read")
    if not os.getenv("R2_SECRET_ACCESS_KEY"):
        raise RuntimeError("Wave B-1 archive read requires R2 credentials (R2_SECRET_ACCESS_KEY)")
    endpoint = os.getenv("R2_ENDPOINT")
    if endpoint != r2.VERIFIED_ENDPOINT:
        raise RuntimeError(f"Wave B-1 archive read requires R2_ENDPOINT={r2.VERIFIED_ENDPOINT!r}, got {endpoint!r}")
    return r2.get_r2_client()


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument(
        "--raw-dir",
        type=Path,
        default=None,
        help="Local directory mirroring Wave B-1 R2 object keys for offline replay",
    )
    source.add_argument(
        "--from-r2",
        action="store_true",
        help="Read pinned Wave B-1 archive parts read-only from the private R2 bucket",
    )
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args(argv)
    if args.raw_dir is not None:
        fetch = directory_fetcher(args.raw_dir)
    else:
        fetch = wave_b1.s3_fetcher(_r2_archive_client())
    artifact, evidence_dir = build(fetch, args.output_dir)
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
