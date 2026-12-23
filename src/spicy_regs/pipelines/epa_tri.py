"""Build a verified EPA TRI Basic Data Files generation (forbidding mv_tri_basic_download)."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from spicy_regs.contract_types import described_schema
from spicy_regs.generations import build_generation
from spicy_regs.source_evidence import CaptureEvidence
from spicy_regs.transforms.build_epa_tri import SCHEMAS, build_epa_tri

FAMILY = "epa-tri"


def build(release_path: Path, output_dir: Path, *, source_url: str, observed_at: str):
    """Retain a pinned EPA TRI annual CSV/ZIP release and stream facility + chemical-release tables."""
    from spicy_docs.sources.epa_tri import iter_tri_file, official_url

    # Hard endpoint guard: fails closed on broken 500 mv_tri_basic_download URLs.
    official_url(source_url)
    release_path = Path(release_path)
    output_dir = Path(output_dir)
    if (output_dir / "generation").exists():
        raise ValueError("Use a fresh output directory for each EPA TRI generation")

    scope, row_stream = iter_tri_file(
        release_path,
        source_url=source_url,
        observed_at=observed_at,
    )

    evidence = CaptureEvidence(output_dir, FAMILY)
    try:
        retained = evidence.retain_file(
            release_path,
            stage="epa-tri-basic-release",
            raw_source=True,
            source_url=source_url,
            original_location=source_url,
        )
        if retained["sha256"] != scope["response_sha256"] or retained["byte_size"] != scope["byte_size"]:
            raise ValueError("EPA TRI retained release differs from parsed scope")
        tables = build_epa_tri(row_stream, output_dir)
        evidence.event("epa-tri-selection", scope=scope)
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
    parser.add_argument("--release", type=Path, required=True)
    parser.add_argument("--source-url", required=True)
    parser.add_argument("--observed-at", required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args()
    artifact, evidence_dir = build(
        args.release,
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
