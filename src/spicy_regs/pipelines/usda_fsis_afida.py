"""Refresh the FSIS MPI directory and latest annual AFIDA holdings, or rebuild from retained inputs."""

from __future__ import annotations

import argparse
from collections.abc import Callable
import json
from pathlib import Path
import re
from tempfile import TemporaryDirectory
from urllib.parse import urljoin

from bs4 import BeautifulSoup
import httpx
from spicy_docs.sources.usda_fsis_afida import MAX_ARCHIVE_BYTES, USER_AGENT, official_afida_url, official_fsis_url

from spicy_regs.contract_types import described_schema
from spicy_regs.generations import build_generation
from spicy_regs.source_evidence import CaptureEvidence
from spicy_regs.transforms.build_usda_fsis_afida import FAMILY, SCHEMAS, build_usda_fsis_afida

MPI_INDEX = "https://www.fsis.usda.gov/inspection/establishments/meat-poultry-and-egg-product-inspection-directory"
AFIDA_INDEX = "https://www.fsa.usda.gov/resources/economic-policy-analysis/afida/annual-reports-underlying-data"


def _fetch(client: httpx.Client, url: str, validate: Callable[[str], str], limit: int) -> tuple[str, bytes]:
    """Check each redirect before sending a request. Refuse incomplete or oversized bodies."""
    for _ in range(5):
        with client.stream("GET", validate(url)) as response:
            if response.is_redirect:
                url = urljoin(url, response.headers["location"])
                continue
            response.raise_for_status()
            if response.status_code != 200:
                raise ValueError("Expected a complete USDA response")
            body = bytearray()
            for chunk in response.iter_bytes(65536):
                if len(body) + len(chunk) > limit:
                    raise ValueError("USDA response exceeds byte limit")
                body.extend(chunk)
            return url, bytes(body)
    raise ValueError("Too many USDA redirects")


def _latest_sources(client: httpx.Client) -> tuple[str, str, int]:
    """Resolve the current directory file and newest dated holdings spreadsheet, excluding PDF reports."""
    base, page = _fetch(client, MPI_INDEX, official_fsis_url, 4_000_000)
    candidates = []
    for a in BeautifulSoup(page, "html.parser").select("a[href]"):
        url = urljoin(base, str(a["href"]))
        filename = url.split("?")[0].rsplit("/", 1)[-1].lower()
        if "inactive" in filename or "inactive" in a.get_text(" ", strip=True).lower():
            continue
        if "mpi" in filename and "director" in filename and filename.endswith((".csv", ".xlsx")):
            candidates.append(("establishment_number" not in filename, not filename.endswith(".csv"), url))
    if not candidates:
        raise ValueError("FSIS directory download link missing")
    mpi = official_fsis_url(min(candidates)[2])
    base, page = _fetch(client, AFIDA_INDEX, official_afida_url, 4_000_000)
    releases = []
    for a in BeautifulSoup(page, "html.parser").select("a[href]"):
        title = " ".join(a.stripped_strings)
        match = re.search(r"detailed data for foreign holdings.*December\s+31,?\s+(20[0-9]{2})", title, re.I)
        if match:
            releases.append((int(match[1]), urljoin(base, str(a["href"]))))
    if not releases:
        raise ValueError("Dated AFIDA holdings download link missing")
    year, afida = max(releases)
    return mpi, official_afida_url(afida), year


def _holdings(client: httpx.Client, url: str, year: int) -> tuple[str, bytes]:
    """FSA may link to a document page, redirect, or directly to the spreadsheet."""
    resolved, body = _fetch(client, url, official_afida_url, MAX_ARCHIVE_BYTES)
    if body.lstrip(b"\xef\xbb\xbf \n\r\t").startswith(b"<"):
        if len(body) > 4_000_000:
            raise ValueError("Oversized AFIDA document page")
        page = BeautifulSoup(body, "html.parser")
        links = {urljoin(resolved, str(a.get("href") or a.get("src"))) for a in page.select("a[href], iframe[src]")}
        files = {link for link in links if link.split("?")[0].lower().endswith((".xlsx", ".xls", ".csv"))}
        if len(files) != 1:
            raise ValueError("Expected one AFIDA holdings spreadsheet on the document page")
        resolved, body = _fetch(client, files.pop(), official_afida_url, MAX_ARCHIVE_BYTES)
    _check_vintage(resolved, year)
    return resolved, body


def _check_vintage(url: str, year: int) -> None:
    vintage = re.search(r"yr[-_ ]?(20[0-9]{2})", url, re.I)
    if vintage and int(vintage[1]) != year:
        raise ValueError("AFIDA holdings filename disagrees with release date")


def build(
    *,
    fsis_path: Path,
    afida_path: Path,
    fsis_url: str,
    afida_url: str,
    report_year: int,
    output_dir: Path,
):
    """Bind private raw digests and actual USDA source locations to one complete generation."""
    if (output_dir / "generation").exists():
        raise ValueError("Use a fresh output directory for each FSIS and AFIDA generation")
    official_fsis_url(fsis_url)
    official_afida_url(afida_url)
    _check_vintage(afida_url, report_year)
    if not 1978 <= report_year <= 9999:
        raise ValueError("Invalid AFIDA report year")
    evidence = CaptureEvidence(output_dir, FAMILY, policy="hash_only")

    def retain(path: Path, stage: str, url: str) -> tuple[Path, str]:
        entry = evidence.retain_file(path, stage=stage, raw_source=True, source_url=url, original_location=url)
        return path, str(entry["sha256"]).removeprefix("sha256:")

    try:
        files = build_usda_fsis_afida(
            fsis_source=retain(fsis_path, "usda-fsis-mpi", fsis_url),
            afida_source=retain(afida_path, "usda-fsa-afida", afida_url),
            report_year=report_year,
            output_dir=output_dir,
        )
        artifact = build_generation(
            output_dir / "generation",
            family=FAMILY,
            files=files,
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


def refresh(client: httpx.Client, output_dir: Path):
    fsis_url, afida_url, year = _latest_sources(client)
    output_dir.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=output_dir) as scratch:
        fsis_path = Path(scratch) / "mpi.csv"
        afida_path = Path(scratch) / "holdings.xlsx"
        fsis_url, body = _fetch(client, fsis_url, official_fsis_url, MAX_ARCHIVE_BYTES)
        fsis_path.write_bytes(body)
        afida_url, body = _holdings(client, afida_url, year)
        afida_path.write_bytes(body)
        return build(
            fsis_path=fsis_path,
            afida_path=afida_path,
            fsis_url=fsis_url,
            afida_url=afida_url,
            report_year=year,
            output_dir=output_dir,
        )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--refresh", action="store_true", help="Discover and download current USDA files")
    parser.add_argument("--fsis", type=Path)
    parser.add_argument("--afida", type=Path)
    parser.add_argument("--fsis-url")
    parser.add_argument("--afida-url")
    parser.add_argument("--report-year", type=int)
    args = parser.parse_args()
    retained = (args.fsis, args.afida, args.fsis_url, args.afida_url, args.report_year)
    if args.refresh and not any(retained):
        with httpx.Client(headers={"User-Agent": USER_AGENT}, timeout=120) as client:
            artifact, directory = refresh(client, args.output_dir)
    elif not args.refresh and all(retained):
        artifact, directory = build(
            fsis_path=args.fsis,
            afida_path=args.afida,
            fsis_url=args.fsis_url,
            afida_url=args.afida_url,
            report_year=args.report_year,
            output_dir=args.output_dir,
        )
    else:
        parser.error("Use --refresh or supply --fsis, --afida, both official source URLs and --report-year")
    print(
        json.dumps(
            {
                "directory": str(args.output_dir / "generation"),
                "sourceEvidence": str(directory),
                "logicalId": artifact.pin.logical_id,
                "artifactDigest": artifact.pin.artifact_digest,
            }
        )
    )


if __name__ == "__main__":
    main()
