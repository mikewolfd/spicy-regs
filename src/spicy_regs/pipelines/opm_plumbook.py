"""Build one OPM export or printed book, or all six GovInfo Plum Books from 2004 through 2024."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from spicy_regs.contract_types import described_schema
from spicy_regs.generations import build_generation
from spicy_regs.source_evidence import CaptureEvidence
from spicy_regs.transforms.build_opm_plumbook import (
    SCHEMA,
    TABLE,
    build_opm_plumbook,
    published_ids,
    read_plum_file,
    read_plumbook_editions,
    with_departures,
)

FAMILY = "opm-plumbook"


def build(
    source_path: Path,
    output_dir: Path,
    *,
    source_url: str | None = None,
    source_format: str,
    observed_at: str,
    publication_date: str | None = None,
    crosscheck_pdf_path: Path | None = None,
    crosscheck_pdf_url: str | None = None,
    published_table: Path | None = None,
):
    """Retain pinned OPM Plum Book original(s), cross-check optional PDF, and emit occupied political positions."""
    from spicy_docs.sources.opm_plumbook import (
        crosscheck_spa_against_pdf,
        parse_plum_csv,
        parse_plum_json,
        parse_plumbook_pdf,
    )

    source_path = Path(source_path)
    output_dir = Path(output_dir)
    if (output_dir / "generation").exists():
        raise ValueError("Use a fresh output directory for each OPM Plum Book generation")

    def sources():
        if source_format == "govinfo_editions":
            if any((source_url, publication_date, crosscheck_pdf_path, crosscheck_pdf_url)):
                raise ValueError("Each printed edition supplies its own URL and date. Omit single-book options.")
            yield from read_plumbook_editions(source_path, observed_at=observed_at)
            return
        parsers = {"opm_spa_csv": parse_plum_csv, "opm_spa_json": parse_plum_json, "govinfo_pdf": parse_plumbook_pdf}
        if source_format not in parsers or not source_url:
            raise ValueError("A single Plum Book source requires a supported format and source URL")
        body = read_plum_file(source_path)
        scope, rows, stats = parsers[source_format](
            body, source_url=source_url, observed_at=observed_at, publication_date=publication_date
        )
        if scope["source_format"] != source_format:
            raise ValueError("Plum Book source format differs from its URL")
        yield source_path, (scope, with_departures(rows, body, source_format), stats)

    def retain(path: Path, scope: dict, stage: str) -> None:
        retained = evidence.retain_file(
            path,
            stage=stage,
            raw_source=True,
            source_url=scope["request_url"],
            original_location=scope["request_url"],
        )
        if retained["sha256"] != scope["response_sha256"] or retained["byte_size"] != scope["byte_size"]:
            raise ValueError("OPM Plum retained original differs from parsed scope")

    def selected_rows():
        for path, (scope, rows, stats) in sources():
            retain(path, scope, f"opm-plum-{scope['source_format']}")
            crosscheck_report = None
            if crosscheck_pdf_path is not None:
                if not crosscheck_pdf_url:
                    raise ValueError("crosscheck_pdf_url is required when crosscheck_pdf_path is provided")
                pdf_scope, pdf_rows, _ = parse_plumbook_pdf(
                    read_plum_file(crosscheck_pdf_path),
                    source_url=crosscheck_pdf_url,
                    observed_at=observed_at,
                    publication_date=scope["publication_date"],
                )
                retain(crosscheck_pdf_path, pdf_scope, "opm-plum-govinfo-pdf-crosscheck")
                crosscheck_report = crosscheck_spa_against_pdf(rows, pdf_rows)
            evidence.event("opm-plum-selection", scope=scope, stats=stats, crosscheck_report=crosscheck_report)
            if source_format == "govinfo_editions" and not rows:
                raise ValueError(f"Plum Book {scope['edition_year']} yielded no occupied political positions")
            yield from rows

    evidence = CaptureEvidence(output_dir, FAMILY)
    try:
        table_path = build_opm_plumbook(
            selected_rows(),
            output_dir,
            keep_ids=published_ids(published_table) if published_table else None,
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


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--source",
        type=Path,
        required=True,
        help="One source file, or a directory of GPO-PLUMBOOK-YYYY.pdf files for govinfo_editions",
    )
    parser.add_argument("--source-url", help="Official URL for a single source file")
    parser.add_argument(
        "--source-format", required=True, choices=("opm_spa_csv", "opm_spa_json", "govinfo_pdf", "govinfo_editions")
    )
    parser.add_argument("--observed-at", required=True)
    parser.add_argument(
        "--publication-date", help="Required for OPM exports. Printed books default to their issue date."
    )
    parser.add_argument("--crosscheck-pdf", type=Path, default=None)
    parser.add_argument("--crosscheck-pdf-url", default=None)
    parser.add_argument(
        "--published-table",
        type=Path,
        default=None,
        help="Published opm_plum_positions.parquet from the same original, whose row ids to keep",
    )
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args(argv)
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
