"""Build a verified OpenStates CC0-1.0 50-state people, organizations, and roles generation."""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path

from spicy_regs.contract_types import described_schema
from spicy_regs.generations import build_generation
from spicy_regs.source_evidence import CaptureEvidence
from spicy_regs.transforms.build_openstates_people import SCHEMAS, build_openstates_people

FAMILY = "openstates-people"


def build(archive_path: Path, output_dir: Path, *, source_url: str, observed_at: str):
    """Retain a pinned OpenStates ZIP/tar.gz archive, strip personal PII, and emit 3 Parquet tables."""
    from spicy_docs.sources.openstates_people import iter_people_archive, official_url, validate_archive_scope

    official_url(source_url)
    archive_path = Path(archive_path)
    output_dir = Path(output_dir)
    if (output_dir / "generation").exists():
        raise ValueError("Use a fresh output directory for each OpenStates generation")

    raw_bytes = archive_path.read_bytes()
    scope = validate_archive_scope(
        {
            "request_url": source_url,
            "response_sha256": "sha256:" + hashlib.sha256(raw_bytes).hexdigest(),
            "byte_size": len(raw_bytes),
            "observed_at": observed_at,
        }
    )

    evidence = CaptureEvidence(output_dir, FAMILY, policy="hash_only")
    try:
        retained = evidence.retain_file(
            archive_path,
            stage="openstates-people-archive",
            raw_source=True,
            source_url=source_url,
            original_location=source_url,
        )
        if retained["sha256"] != scope["response_sha256"] or retained["byte_size"] != scope["byte_size"]:
            raise ValueError("OpenStates retained archive differs from selected scope")
        tables = build_openstates_people(iter_people_archive(archive_path, scope=scope), output_dir)
        evidence.event("openstates-people-selection", scope=scope)
        artifact = build_generation(
            output_dir / "generation",
            family=FAMILY,
            files=tables,
            expected_keys=tuple(f"{name}.parquet" for name in SCHEMAS),
            schemas={name: described_schema(schema) for name, schema in SCHEMAS.items()},
            inputs=evidence.inputs(),
            owned_output_root=output_dir,
        )
    except BaseException as error:
        evidence.finish(error)
        raise
    evidence.finish()
    return artifact, evidence.artifact_dir


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--source-url", required=True)
    parser.add_argument("--observed-at", required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args()
    artifact, evidence_dir = build(
        args.archive,
        args.output_dir,
        source_url=args.source_url,
        observed_at=args.observed_at,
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
