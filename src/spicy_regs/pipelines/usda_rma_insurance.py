"""Build a verified USDA RMA Summary of Business and Cause of Loss generation."""

from __future__ import annotations

import argparse
from collections.abc import Callable, Sequence
import json
from pathlib import Path
import re

from spicy_docs.sources.usda_rma import colsom_url, sobcov_url

from spicy_regs.contract_types import described_schema
from spicy_regs.generations import build_generation
from spicy_regs.source_evidence import CaptureEvidence
from spicy_regs.transforms.build_usda_rma_insurance import (
    FAMILY,
    SCHEMAS,
    build_usda_rma_insurance,
)
from spicy_regs.transforms.usda_parquet import DEFAULT_DUCKDB_MEMORY_LIMIT


def _annual_inputs(
    evidence: CaptureEvidence, paths: Sequence[Path], prefix: str, source_url: Callable[[int], str]
) -> list[tuple[Path, str]]:
    """One publisher URL per archive. Reject duplicates before they inflate annual sums."""
    result: list[tuple[Path, str]] = []
    seen = set()
    for path in paths:
        path = Path(path)
        match = re.fullmatch(rf"{prefix}_([0-9]{{4}})\.zip", path.name)
        if not match:
            raise ValueError(f"Expected {prefix}_YYYY.zip from the RMA archive")
        year = int(match.group(1))
        if year in seen:
            raise ValueError(f"Repeated RMA {prefix} archive for {year}")
        seen.add(year)
        url = source_url(year)
        retained = evidence.retain_file(
            path,
            stage=f"usda-rma-{prefix}",
            raw_source=True,
            source_url=url,
            original_location=url,
        )
        result.append((path, str(retained["sha256"]).removeprefix("sha256:")))
    return result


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
        sob_inputs = _annual_inputs(evidence, sobcov_paths, "sobcov", sobcov_url)
        col_inputs = _annual_inputs(evidence, colsom_paths, "colsom", colsom_url)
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
