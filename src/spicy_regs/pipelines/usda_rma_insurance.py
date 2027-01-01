"""Build a verified USDA RMA Summary of Business and Cause of Loss generation."""

from __future__ import annotations

import argparse
from collections.abc import Sequence
import json
from pathlib import Path

from spicy_docs.sources.usda_rma import COL_BASE_URL, SOB_BASE_URL

from spicy_regs.contract_types import described_schema
from spicy_regs.generations import build_generation
from spicy_regs.source_evidence import CaptureEvidence
from spicy_regs.transforms.build_usda_rma_insurance import (
    FAMILY,
    SCHEMAS,
    build_usda_rma_insurance,
)
from spicy_regs.transforms.usda_parquet import DEFAULT_DUCKDB_MEMORY_LIMIT


def _hex_digest(retained: dict) -> str:
    return str(retained["sha256"]).removeprefix("sha256:")


def build(
    *,
    sobcov_paths: Sequence[Path],
    colsom_paths: Sequence[Path],
    output_dir: Path,
    memory_limit: str = DEFAULT_DUCKDB_MEMORY_LIMIT,
):
    """Retain pinned RMA SOBCOV/COLSOM ZIPs (auto hash_only >50 MiB) and stream 3 RMA tables."""
    if not sobcov_paths:
        raise ValueError("Supply at least one RMA SOBCOV archive")
    if not colsom_paths:
        raise ValueError("Supply at least one RMA COLSOM archive")
    output_dir = Path(output_dir)
    if (output_dir / "generation").exists():
        raise ValueError("Use a fresh output directory for each USDA RMA generation")

    evidence = CaptureEvidence(output_dir, FAMILY)
    try:
        sob_inputs: list[tuple[Path, str]] = []
        for path in sobcov_paths:
            p = Path(path)
            url = f"{SOB_BASE_URL}{p.name}"
            retained = evidence.retain_file(
                p,
                stage="usda-rma-sobcov",
                raw_source=True,
                source_url=url,
                original_location=url,
            )
            sob_inputs.append((p, _hex_digest(retained)))

        col_inputs: list[tuple[Path, str]] = []
        for path in colsom_paths:
            p = Path(path)
            url = f"{COL_BASE_URL}{p.name}"
            retained = evidence.retain_file(
                p,
                stage="usda-rma-colsom",
                raw_source=True,
                source_url=url,
                original_location=url,
            )
            col_inputs.append((p, _hex_digest(retained)))

        tables = build_usda_rma_insurance(
            sobcov_sources=sob_inputs,
            colsom_sources=col_inputs,
            output_dir=output_dir,
            memory_limit=memory_limit,
        )
        artifact = build_generation(
            output_dir / "generation",
            family=FAMILY,
            files=tables,
            expected_keys=tuple(f"{name}.parquet" for name in sorted(SCHEMAS)),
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
    parser.add_argument("--sobcov", type=Path, action="append", required=True)
    parser.add_argument("--colsom", type=Path, action="append", required=True)
    parser.add_argument("--memory-limit", default=DEFAULT_DUCKDB_MEMORY_LIMIT)
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args()
    artifact, evidence_dir = build(
        sobcov_paths=args.sobcov,
        colsom_paths=args.colsom,
        output_dir=args.output_dir,
        memory_limit=args.memory_limit,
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
