"""Build a verified OPM Plum Book generation from OPM SPA CSV/JSON and/or GovInfo PDF."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from spicy_regs.contract_types import described_schema
from spicy_regs.generations import build_generation
from spicy_regs.source_evidence import CaptureEvidence
from spicy_regs.transforms.build_opm_plumbook import SCHEMA, TABLE, build_opm_plumbook, published_ids, with_departures

FAMILY = "opm-plumbook"


def build(
    source_path: Path,
    output_dir: Path,
    *,
    source_url: str,
    source_format: str,
    observed_at: str,
    publication_date: str,
    crosscheck_pdf_path: Path | None = None,
    crosscheck_pdf_url: str | None = None,
    published_table: Path | None = None,
):
    """Retain pinned OPM Plum Book original(s), cross-check optional PDF, and emit occupied political positions."""
    from spicy_docs.sources.opm_plumbook import (
        crosscheck_spa_against_pdf,
        official_url,
        parse_plum_csv,
        parse_plum_json,
        parse_plumbook_pdf,
    )

    official_url(source_url)
    source_path = Path(source_path)
    output_dir = Path(output_dir)
    if (output_dir / "generation").exists():
        raise ValueError("Use a fresh output directory for each OPM Plum Book generation")

    body = source_path.read_bytes()
    if source_format == "opm_spa_csv":
        scope, rows, stats = parse_plum_csv(
            body, source_url=source_url, observed_at=observed_at, publication_date=publication_date
        )
    elif source_format == "opm_spa_json":
        scope, rows, stats = parse_plum_json(
            body, source_url=source_url, observed_at=observed_at, publication_date=publication_date
        )
    elif source_format == "govinfo_pdf":
        scope, rows, stats = parse_plumbook_pdf(
            body, source_url=source_url, observed_at=observed_at, publication_date=publication_date
        )
    else:
        raise ValueError(f"Unsupported OPM Plum source_format: {source_format!r}")

    crosscheck_report = None
    pdf_scope = None
    if crosscheck_pdf_path is not None:
        if not crosscheck_pdf_url:
            raise ValueError("crosscheck_pdf_url is required when crosscheck_pdf_path is provided")
        official_url(crosscheck_pdf_url)
        pdf_scope, pdf_rows, _ = parse_plumbook_pdf(
            Path(crosscheck_pdf_path).read_bytes(),
            source_url=crosscheck_pdf_url,
            observed_at=observed_at,
            publication_date=publication_date,
        )
        crosscheck_report = crosscheck_spa_against_pdf(rows, pdf_rows)

    evidence = CaptureEvidence(output_dir, FAMILY)
    try:
        retained = evidence.retain_file(
            source_path,
            stage=f"opm-plum-{source_format}",
            raw_source=True,
            source_url=source_url,
            original_location=source_url,
        )
        if retained["sha256"] != scope["response_sha256"] or retained["byte_size"] != scope["byte_size"]:
            raise ValueError("OPM Plum retained original differs from parsed scope")
        if crosscheck_pdf_path is not None and pdf_scope is not None:
            ret_pdf = evidence.retain_file(
                Path(crosscheck_pdf_path),
                stage="opm-plum-govinfo-pdf-crosscheck",
                raw_source=True,
                source_url=crosscheck_pdf_url,
                original_location=crosscheck_pdf_url,
            )
            if ret_pdf["sha256"] != pdf_scope["response_sha256"]:
                raise ValueError("OPM Plum crosscheck PDF digest mismatch")
        table_path = build_opm_plumbook(
            with_departures(rows, body, source_format),
            output_dir,
            keep_ids=published_ids(published_table) if published_table else None,
        )
        evidence.event(
            "opm-plum-selection",
            scope=scope,
            stats=stats,
            crosscheck_report=crosscheck_report,
        )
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
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--source-url", required=True)
    parser.add_argument("--source-format", required=True, choices=("opm_spa_csv", "opm_spa_json", "govinfo_pdf"))
    parser.add_argument("--observed-at", required=True)
    parser.add_argument("--publication-date", required=True)
    parser.add_argument("--crosscheck-pdf", type=Path, default=None)
    parser.add_argument("--crosscheck-pdf-url", default=None)
    parser.add_argument("--published-table", type=Path, default=None,
                        help="Published opm_plum_positions.parquet from the same original, whose row ids to keep")
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args()
    artifact, evidence_dir = build(
        args.source,
        args.output_dir,
        source_url=args.source_url,
        source_format=args.source_format,
        observed_at=args.observed_at,
        publication_date=args.publication_date,
        crosscheck_pdf_path=args.crosscheck_pdf,
        crosscheck_pdf_url=args.crosscheck_pdf_url,
        published_table=args.published_table,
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
