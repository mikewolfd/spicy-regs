"""Build a verified CISA GetGov (.gov) domain generation from a pinned CSV snapshot."""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path

from spicy_regs.contract_types import described_schema
from spicy_regs.generations import build_generation
from spicy_regs.source_evidence import CaptureEvidence
from spicy_regs.transforms.build_cisa_dotgov import SCHEMA, TABLE, build_cisa_dotgov

FAMILY = "cisa-dotgov"


def build(csv_path: Path, output_dir: Path, *, source_url: str, observed_at: str):
    """Retain the pinned CISA .gov CSV original, parse without email PII, and emit a generation."""
    from spicy_docs.sources.cisa_dotgov import iter_dotgov_records, official_url, validate_scope

    official_url(source_url)
    csv_path = Path(csv_path)
    output_dir = Path(output_dir)
    if (output_dir / "generation").exists():
        raise ValueError("Use a fresh output directory for each CISA .gov generation")

    raw_bytes = csv_path.read_bytes()
    scope = validate_scope(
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
            csv_path,
            stage="cisa-dotgov-csv",
            raw_source=True,
            source_url=source_url,
            original_location=source_url,
        )
        if retained["sha256"] != scope["response_sha256"] or retained["byte_size"] != scope["byte_size"]:
            raise ValueError("CISA .gov retained original differs from selected CSV scope")
        with csv_path.open("rb") as stream:
            table_path = build_cisa_dotgov(iter_dotgov_records(stream, scope=scope), output_dir)
        evidence.event("cisa-dotgov-selection", scope=scope)
        artifact = build_generation(
            output_dir / "generation",
            family=FAMILY,
            files=(table_path,),
            expected_keys=(table_path.name,),
            schemas={TABLE: described_schema(SCHEMA)},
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
    parser.add_argument("--csv", type=Path, required=True)
    parser.add_argument("--source-url", required=True)
    parser.add_argument("--observed-at", required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args()
    artifact, evidence_dir = build(
        args.csv,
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
