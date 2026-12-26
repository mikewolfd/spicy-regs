"""Build one ``crs-reports`` generation that adds retained report details to the published table.

The scheduled rollup reads only the publisher's list. This reads detail originals the raw archive already holds, makes
no origin request, and packages the result with every original it used. The build starts from the published
table, carries its discovery cursor forward, and records the index it read, so the publisher refuses it once the
scheduled rollup has published again.
"""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path

from spicy_regs.etl_bulk import bulk_limits
from spicy_regs.generations import build_generation
from spicy_regs.native_types import described_schema
from spicy_regs.pipelines.raw_releases import open_raw, raw_original
from spicy_regs.source_evidence import CaptureEvidence
from spicy_regs.sources import publication, r2
from spicy_regs.transforms.build_crs_reports import OUTPUT, build_crs_reports
from spicy_regs.transforms.government_source_shapes import CRS_SOURCE_SCHEMA

FAMILY = "crs-reports"
#: Decoded bytes the published table may reach; the scheduled rollup holds the result to its own lower default.
MAX_PRIOR_BYTES = 512 * 1024 * 1024


def selected_details(selection: list[dict], store) -> dict[str, tuple[Path, str]]:
    """Each selected report's retained original; refuses an empty selection or a repeated report."""
    details = {}
    for entry in selection:
        if entry["report_id"] in details:
            raise ValueError(f"CRS report selected twice: {entry['report_id']}")
        details[entry["report_id"]] = raw_original(store, entry["sha256"], entry["byte_size"]), entry["sha256"]
    if not details:
        raise ValueError("The selection names no CRS report")
    return details


def published_table(index: dict, path: Path) -> Path:
    """``path``, refused unless it holds the bytes ``index`` publishes as the CRS table."""
    entry = index["families"].get(FAMILY)
    if entry is None:
        raise ValueError(f"The read index publishes no {FAMILY}")
    with path.open("rb") as stream:
        digest = "sha256:" + hashlib.file_digest(stream, "sha256").hexdigest()
    if digest != entry["tables"][OUTPUT]["sha256"]:
        raise ValueError("The prior table is not the one the read index publishes")
    return path


def build(selection: list[dict], output_dir: Path, *, read_index: Path, prior_table: Path, public_url: str):
    """Build and seal the generation; returns its artifact, evidence directory and coverage."""
    output_dir = Path(output_dir)
    if (output_dir / "generation").exists():
        raise ValueError(f"Use a fresh output directory for each {FAMILY} generation")
    index = publication.parse_index(read_index.read_bytes())
    prior = published_table(index, prior_table)
    details = selected_details(selection, open_raw())
    output_dir.mkdir(parents=True, exist_ok=True)
    evidence = CaptureEvidence(output_dir, FAMILY)
    coverage: dict = {}
    try:
        evidence.inherit(index, public_url=public_url)
        with bulk_limits(threads=2, memory_limit="512MB"):
            table = build_crs_reports(
                output_dir, evidence=evidence, prior_subject=prior, refresh_list=False, detail_reports=list(details),
                latest=True, detail_limit=len(details), retained_details=details, max_requests=0,
                max_prior_bytes=MAX_PRIOR_BYTES, coverage=coverage,
            )
        artifact = build_generation(
            output_dir / "generation",
            family=FAMILY,
            files=[table],
            expected_keys=[OUTPUT],
            schemas={"crs_reports": described_schema(CRS_SOURCE_SCHEMA)},
            inputs=evidence.inputs(),
            read_snapshot=index,
        )
    except BaseException as error:
        evidence.finish(error)
        raise
    evidence.finish()
    return artifact, evidence.artifact_dir, coverage


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--selection", required=True, type=Path,
                        help='JSON [{"report_id", "sha256", "byte_size"}, ...] of originals in the raw archive')
    parser.add_argument("--read-index", required=True, type=Path, help="A saved publication.v2.json")
    parser.add_argument("--prior-table", required=True, type=Path, help="The crs_reports.parquet that index publishes")
    parser.add_argument("--public-url", default=r2.VERIFIED_PUBLIC_URL,
                        help="Where the published generation's root and evidence journal are read")
    parser.add_argument("--output-dir", required=True, type=Path)
    args = parser.parse_args(argv)
    artifact, evidence, coverage = build(
        json.loads(args.selection.read_text()), args.output_dir, read_index=args.read_index,
        prior_table=args.prior_table, public_url=args.public_url,
    )
    print(json.dumps({
        "generation": str(args.output_dir / "generation"),
        "evidence": str(evidence),
        "artifactDigest": artifact.pin.artifact_digest,
        "details": coverage["detail_attempted"],
        "failed": coverage["detail_failed"],
    }))


if __name__ == "__main__":
    main()
