"""Build one OPM export or printed book, or all six GovInfo Plum Books from 2004 through 2024."""

from __future__ import annotations

import argparse
import hashlib
import json
import re
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory

import httpx

from spicy_regs.contract_types import described_schema
from spicy_regs.generations import build_generation
from spicy_regs.source_evidence import CaptureEvidence, acquisition_evidence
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
ESCS_DOWNLOAD_URL = "https://escs.opm.gov/escs-net/api/pbpub/download-data"
ESCS_REQUEST_BODY = b"{}"
_HTML_SNIFF_RE = re.compile(rb"^\s*(?:<!doctype\s+html|<html\b)", re.IGNORECASE)
_JSON_SNIFF_RE = re.compile(rb"^\s*[\[{]")


def acquire_escs_csv(
    output_path: Path,
    *,
    url: str = ESCS_DOWNLOAD_URL,
    max_bytes: int | None = None,
    timeout: float = 60.0,
    transport: httpx.BaseTransport | None = None,
) -> dict[str, object]:
    """Download the live OPM ESCS Plum Book CSV via POST and write it atomically to ``output_path``."""
    from spicy_docs.sources.opm_plumbook import MAX_PAYLOAD_BYTES, USER_AGENT, official_url

    official_url(url)
    if max_bytes is None:
        limit = MAX_PAYLOAD_BYTES
    elif isinstance(max_bytes, bool) or not isinstance(max_bytes, int) or max_bytes < 1:
        raise ValueError("OPM ESCS byte limit must be a positive integer")
    else:
        limit = min(max_bytes, MAX_PAYLOAD_BYTES)
    output_path = Path(output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    headers = {"Content-Type": "application/json", "Accept": "text/csv", "User-Agent": USER_AGENT}
    hasher = hashlib.sha256()
    size = 0
    prefix = bytearray()
    with (
        httpx.Client(timeout=timeout, follow_redirects=False, transport=transport) as client,
        client.stream("POST", url, content=ESCS_REQUEST_BODY, headers=headers) as response,
    ):
        if response.status_code != 200:
            raise ValueError(f"OPM ESCS download returned HTTP {response.status_code}")
        content_type = response.headers.get("content-type", "").lower()
        if "text/html" in content_type or "application/json" in content_type:
            raise ValueError(f"OPM ESCS download returned unexpected content-type {content_type!r} instead of CSV")
        with TemporaryDirectory(dir=output_path.parent) as scratch:
            staged = Path(scratch) / "escs-plum.csv"
            with staged.open("wb") as handle:
                for chunk in response.iter_bytes():
                    if not chunk:
                        continue
                    size += len(chunk)
                    if size > limit:
                        raise ValueError("OPM ESCS CSV exceeds the declared byte limit")
                    if len(prefix) < 256:
                        prefix.extend(chunk[: 256 - len(prefix)])
                    hasher.update(chunk)
                    handle.write(chunk)
            if size == 0:
                raise ValueError("OPM ESCS download returned an empty body")
            sniffed = bytes(prefix).removeprefix(b"\xef\xbb\xbf")
            if _HTML_SNIFF_RE.match(sniffed):
                raise ValueError("OPM ESCS download body contains HTML instead of CSV")
            if _JSON_SNIFF_RE.match(sniffed):
                raise ValueError("OPM ESCS download body contains JSON instead of CSV")
            # The CLI removes this download even when parsing fails. Verify private custody first.
            observed_at = datetime.now(UTC).isoformat().replace("+00:00", "Z")
            digest = "sha256:" + hasher.hexdigest()
            with acquisition_evidence(FAMILY) as evidence:
                evidence.retain_file(
                    staged, stage="opm-plum-escs-download", raw_source=True, original_location=url,
                    source_url=url, observed_at=observed_at,
                )
                evidence.require_custody(digest, size)
            staged.replace(output_path)
    return {
        "request_url": url,
        "response_sha256": digest,
        "byte_size": size,
        "observed_at": observed_at,
        "source_format": "opm_spa_csv",
    }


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
        default=None,
        help="One source file, or a directory of GPO-PLUMBOOK-YYYY.pdf files for govinfo_editions",
    )
    parser.add_argument(
        "--fetch-escs",
        action="store_true",
        help=f"Fetch the live OPM ESCS CSV via POST {ESCS_DOWNLOAD_URL} before building",
    )
    parser.add_argument("--source-url", help="Official URL for a single source file")
    parser.add_argument(
        "--source-format", default=None, choices=("opm_spa_csv", "opm_spa_json", "govinfo_pdf", "govinfo_editions")
    )
    parser.add_argument("--observed-at", default=None)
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
    if args.fetch_escs:
        if args.source is not None:
            parser.error("--fetch-escs cannot be combined with --source")
        if args.source_format not in (None, "opm_spa_csv"):
            parser.error("--fetch-escs only supports --source-format opm_spa_csv")
        if (args.output_dir / "generation").exists():
            raise ValueError("Use a fresh output directory for each OPM Plum Book generation")
        args.output_dir.mkdir(parents=True, exist_ok=True)
        with TemporaryDirectory(dir=args.output_dir) as scratch:
            fetched = Path(scratch) / "escs-plum.csv"
            descriptor = acquire_escs_csv(fetched, url=args.source_url or ESCS_DOWNLOAD_URL)
            observed_at = args.observed_at or str(descriptor["observed_at"])
            artifact, evidence_dir = build(
                fetched,
                args.output_dir,
                source_url=str(descriptor["request_url"]),
                source_format=args.source_format or "opm_spa_csv",
                observed_at=observed_at,
                publication_date=args.publication_date or observed_at[:10],
                crosscheck_pdf_path=args.crosscheck_pdf,
                crosscheck_pdf_url=args.crosscheck_pdf_url,
                published_table=args.published_table,
            )
    else:
        if args.source is None or args.source_format is None or args.observed_at is None:
            parser.error("--source, --source-format, and --observed-at are required unless --fetch-escs is set")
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
