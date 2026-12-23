"""Build a Catalyst PUDL SEC Exhibit 21 generation with EIA/FERC quarantine and filter receipts."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

from spicy_regs.contract_types import described_schema
from spicy_regs.generations import build_generation
from spicy_regs.source_evidence import CaptureEvidence
from spicy_regs.transforms.build_pudl_ex21 import SCHEMA, TABLE, build_pudl_ex21

FAMILY = "pudl-sec-ex21"


def build(
    input_path: Path,
    output_dir: Path,
    *,
    expected_sha256: str | None = None,
    source_url: str | None = None,
) -> tuple[Any, Path, dict[str, Any]]:
    """Build ``pudl-sec-ex21`` generation while quarantining EIA/FERC columns and logging filter stats."""
    from spicy_docs.sources.pudl_ex21 import PudlEx21FilterStats, iter_ex21_records

    input_path = Path(input_path)
    output_dir = Path(output_dir)
    if (output_dir / "generation").exists():
        raise ValueError("Use a fresh PUDL Exhibit 21 generation directory")

    evidence = CaptureEvidence(output_dir, FAMILY)
    try:
        retained = evidence.retain_file(
            input_path,
            stage="pudl-ex21-raw",
            raw_source=True,
            source_url=source_url,
            original_location=source_url,
        )
        actual_sha = retained["sha256"].removeprefix("sha256:")
        if expected_sha256 is not None:
            want_sha = expected_sha256.removeprefix("sha256:").lower()
            if actual_sha != want_sha:
                raise ValueError(f"PUDL Ex-21 SHA-256 mismatch: expected {want_sha}, got {actual_sha}")

        stats = PudlEx21FilterStats()
        table_path, _ = build_pudl_ex21(
            iter_ex21_records(input_path, expected_sha256=actual_sha, stats=stats),
            output_dir,
            stats=stats,
        )
        stats_dict = stats.to_dict()
        evidence.event("pudl-ex21-filter-stats", **stats_dict)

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
    return artifact, evidence.artifact_dir, stats_dict


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--expected-sha256")
    parser.add_argument("--source-url")
    args = parser.parse_args()

    artifact, evidence_dir, stats = build(
        args.input,
        args.output_dir,
        expected_sha256=args.expected_sha256,
        source_url=args.source_url,
    )
    print(
        json.dumps(
            {
                "directory": str(args.output_dir / "generation"),
                "sourceEvidence": str(evidence_dir),
                "logicalId": artifact.pin.logical_id,
                "artifactDigest": artifact.pin.artifact_digest,
                "filterStats": stats,
            }
        )
    )


if __name__ == "__main__":
    main()
