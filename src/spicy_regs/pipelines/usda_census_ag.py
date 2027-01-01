"""Build a verified USDA NASS Census of Agriculture (``usda-census-ag``) generation from retained archives.

HARD CUSTODY GUARD:
Direct scraping of ``nass.usda.gov`` and ``quickstats.nass.usda.gov`` is forbidden.
Every ``--source-url`` supplied is validated via ``validate_retained_source_url`` before
reading or journaling, and raw archives >50 MiB are retained under ``policy="hash_only"``.
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
import json
from pathlib import Path
import re
from urllib.parse import urlsplit

from spicy_docs.sources.usda_nass_census import (
    SUPPORTED_CENSUS_YEARS,
    validate_retained_source_url,
)

from spicy_regs.contract_types import described_schema
from spicy_regs.generations import build_generation
from spicy_regs.source_evidence import CaptureEvidence, _LOCAL_PATH
from spicy_regs.transforms.build_usda_census_ag import (
    FAMILY,
    SCHEMAS,
    NassCdpInput,
    NassQuickStatsInput,
    build_usda_census_ag,
)
from spicy_regs.transforms.usda_parquet import DEFAULT_DUCKDB_MEMORY_LIMIT

_CENSUS_FILENAME_YEAR_RE = re.compile(r"census(1997|2002|2007|2012|2017|2022|2027)(?:[^0-9]|$)", re.IGNORECASE)


def _infer_expected_year(path: Path) -> int | None:
    """Infer an unambiguous Census year from filenames like ``qs.census2022.txt.gz``."""
    matches = {int(m.group(1)) for m in _CENSUS_FILENAME_YEAR_RE.finditer(path.name)}
    if len(matches) == 1:
        year = next(iter(matches))
        if year in SUPPORTED_CENSUS_YEARS:
            return year
    return None


def _resolve_expected_years(
    quickstats_paths: Sequence[Path],
    expected_years: Sequence[int | None] | None,
) -> list[int | None]:
    if not expected_years:
        return [_infer_expected_year(Path(p)) for p in quickstats_paths]
    if len(expected_years) == 1 and len(quickstats_paths) == 1:
        return [expected_years[0]]
    if len(expected_years) != len(quickstats_paths):
        raise ValueError(
            f"expected_years length ({len(expected_years)}) must match quickstats_paths ({len(quickstats_paths)})"
        )
    return list(expected_years)


def _journal_location(path: Path, source_url: str | None) -> tuple[str, str | None]:
    """Return ``(original_location, safe_source_url)`` validated, joined on trailing ``/``, and free of local paths."""
    if source_url is None:
        return path.name, None
    validated = validate_retained_source_url(source_url)
    if validated.endswith("/"):
        validated = validate_retained_source_url(f"{validated}{path.name}")
    scheme = urlsplit(validated).scheme.lower()
    if scheme in ("r2", "https") and not _LOCAL_PATH.search(validated):
        return validated, validated
    return path.name, None


def build(
    *,
    quickstats_paths: Sequence[Path],
    cdp_path: Path,
    output_dir: Path,
    source_url: str | None = None,
    cdp_source_url: str | None = None,
    expected_years: Sequence[int | None] | None = None,
    cdp_census_year: int = 2022,
    cdp_congress_session: int = 118,
    memory_limit: str = DEFAULT_DUCKDB_MEMORY_LIMIT,
    archive_root: Path | None = None,
):
    """Retain pinned NASS QuickStats + CDP archives (``policy="hash_only"``) and emit 6 verified Parquet tables."""
    if not quickstats_paths:
        raise ValueError("Supply at least one retained QuickStats .txt.gz archive via --quickstats-gz")
    validated_qs_url = validate_retained_source_url(source_url) if source_url is not None else None
    effective_cdp_url = cdp_source_url if cdp_source_url is not None else source_url
    validated_cdp_url = validate_retained_source_url(effective_cdp_url) if effective_cdp_url is not None else None
    resolved_years = _resolve_expected_years(quickstats_paths, expected_years)

    output_dir = Path(output_dir)
    if (output_dir / "generation").exists():
        raise ValueError("Use a fresh output directory for each USDA Census of Agriculture generation")

    evidence = CaptureEvidence(output_dir, FAMILY, archive_root=archive_root, policy="hash_only")
    try:
        qs_inputs: list[NassQuickStatsInput] = []
        for path, exp_year in zip(quickstats_paths, resolved_years, strict=True):
            p = Path(path)
            orig_loc, journal_url = _journal_location(p, validated_qs_url)
            extra = {"source_url": journal_url} if journal_url is not None else {}
            retained = evidence.retain_file(
                p,
                stage="usda-nass-quickstats",
                raw_source=True,
                original_location=orig_loc,
                **extra,
            )
            qs_inputs.append(
                NassQuickStatsInput(
                    source=p,
                    source_archive_sha256=str(retained["sha256"]),
                    source_url=journal_url or validated_qs_url,
                    expected_year=exp_year,
                )
            )

        cdp_p = Path(cdp_path)
        cdp_orig_loc, cdp_journal_url = _journal_location(cdp_p, validated_cdp_url)
        cdp_extra = {"source_url": cdp_journal_url} if cdp_journal_url is not None else {}
        retained_cdp = evidence.retain_file(
            cdp_p,
            stage="usda-nass-cdp",
            raw_source=True,
            original_location=cdp_orig_loc,
            **cdp_extra,
        )
        cdp_inputs = [
            NassCdpInput(
                source=cdp_p,
                source_archive_sha256=str(retained_cdp["sha256"]),
                source_url=cdp_journal_url or validated_cdp_url,
                census_year=cdp_census_year,
                congress_session=cdp_congress_session,
            )
        ]

        tables = build_usda_census_ag(
            quickstats_sources=qs_inputs,
            cdp_sources=cdp_inputs,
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


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--quickstats-gz",
        type=Path,
        action="append",
        required=True,
        help="Repeatable path to retained QuickStats Census .txt.gz archive (e.g. qs.census2022.txt.gz)",
    )
    parser.add_argument(
        "--expected-year",
        type=int,
        action="append",
        default=None,
        help="Optional Census year per --quickstats-gz (inferred from qs.censusYYYY.txt.gz filenames when omitted)",
    )
    parser.add_argument(
        "--cdp-csv",
        type=Path,
        required=True,
        help="Path to retained NASS 118th Congressional District Profile CSV (cdp_2022.csv)",
    )
    parser.add_argument(
        "--source-url",
        default=None,
        help="Optional retained archive provenance URL or trailing-slash prefix (r2:// or web.archive.org id_; direct nass.usda.gov refused)",
    )
    parser.add_argument(
        "--cdp-source-url",
        default=None,
        help="Optional retained provenance URL specific to --cdp-csv (defaults to --source-url)",
    )
    parser.add_argument("--cdp-census-year", type=int, default=2022)
    parser.add_argument("--cdp-congress-session", type=int, default=118)
    parser.add_argument("--memory-limit", default=DEFAULT_DUCKDB_MEMORY_LIMIT)
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args(argv)
    artifact, evidence_dir = build(
        quickstats_paths=args.quickstats_gz,
        cdp_path=args.cdp_csv,
        output_dir=args.output_dir,
        source_url=args.source_url,
        cdp_source_url=args.cdp_source_url,
        expected_years=args.expected_year,
        cdp_census_year=args.cdp_census_year,
        cdp_congress_session=args.cdp_congress_session,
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
