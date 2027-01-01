"""Build a verified USDA RD Section 515/514 multifamily housing generation with PII and k>=11 guards."""

from __future__ import annotations

import argparse
from datetime import date
import json
from pathlib import Path

from spicy_docs.sources.usda_rd_housing import CANONICAL_HOST, official_url

from spicy_regs.contract_types import described_schema
from spicy_regs.generations import build_generation
from spicy_regs.source_evidence import CaptureEvidence
from spicy_regs.transforms.build_usda_rd_housing import (
    FAMILY,
    SCHEMAS,
    build_usda_rd_housing,
)


def _hex_digest(retained: dict) -> str:
    return str(retained["sha256"]).removeprefix("sha256:")


def build(
    *,
    active_projects_path: Path,
    program_exits_path: Path,
    transfers_path: Path,
    tenant_summary_path: Path,
    output_dir: Path,
    default_snapshot_date: date = date(2026, 12, 31),
    source_urls: dict[str, str] | None = None,
):
    """Retain RD Section 515/514 workbooks privately (hash_only) and emit 4 PII-hardened Parquet tables."""
    output_dir = Path(output_dir)
    if (output_dir / "generation").exists():
        raise ValueError("Use a fresh output directory for each USDA RD housing generation")

    # Raw RD workbooks contain unredacted personal addresses/names and small-property tenant counts,
    # so retain strictly as hash_only receipts (never publish raw workbook bytes to public evidence blobs).
    evidence = CaptureEvidence(output_dir, FAMILY, policy="hash_only")
    try:
        urls = source_urls or {}
        inputs_spec = (
            ("active_projects", Path(active_projects_path)),
            ("program_exits", Path(program_exits_path)),
            ("transfers", Path(transfers_path)),
            ("tenant_summary", Path(tenant_summary_path)),
        )
        retained_shas: dict[str, str] = {}
        for key, path in inputs_spec:
            url = urls.get(key) or f"https://{CANONICAL_HOST}/data/{path.name}"
            official_url(url)
            retained = evidence.retain_file(
                path,
                stage=f"usda-rd-{key.replace('_', '-')}",
                raw_source=True,
                source_url=url,
                original_location=url,
            )
            retained_shas[key] = _hex_digest(retained)

        tables = build_usda_rd_housing(
            active_projects_source=(Path(active_projects_path), retained_shas["active_projects"]),
            program_exits_source=(Path(program_exits_path), retained_shas["program_exits"]),
            transfers_source=(Path(transfers_path), retained_shas["transfers"]),
            tenant_summary_source=(Path(tenant_summary_path), retained_shas["tenant_summary"]),
            output_dir=output_dir,
            default_snapshot_date=default_snapshot_date,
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
    parser.add_argument("--active-projects", type=Path, required=True)
    parser.add_argument("--program-exits", type=Path, required=True)
    parser.add_argument("--transfers", type=Path, required=True)
    parser.add_argument("--tenant-summary", type=Path, required=True)
    parser.add_argument("--active-url", default=None)
    parser.add_argument("--exit-url", default=None)
    parser.add_argument("--transfer-url", default=None)
    parser.add_argument("--tenant-url", default=None)
    parser.add_argument("--snapshot-date", default="2026-12-31")
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args()
    source_urls = {
        key: url
        for key, url in (
            ("active_projects", args.active_url),
            ("program_exits", args.exit_url),
            ("transfers", args.transfer_url),
            ("tenant_summary", args.tenant_url),
        )
        if url
    }
    artifact, evidence_dir = build(
        active_projects_path=args.active_projects,
        program_exits_path=args.program_exits,
        transfers_path=args.transfers,
        tenant_summary_path=args.tenant_summary,
        output_dir=args.output_dir,
        default_snapshot_date=date.fromisoformat(args.snapshot_date),
        source_urls=source_urls or None,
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
