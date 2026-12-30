"""Build hospital cost-report cohorts from one or more retained HCRIS originals."""
from __future__ import annotations

import argparse
from collections.abc import Collection
from contextlib import ExitStack
from datetime import date
import hashlib
import json
from pathlib import Path

from spicy_regs.contract_types import described_schema
from spicy_regs.generations import build_generation
from spicy_regs.source_evidence import CaptureEvidence
from spicy_regs.transforms.build_hospital_cost_reports import (
    DEFAULT_MAX_FISCAL_YEAR,
    FAMILY,
    MEASURES,
    MIN_FISCAL_YEAR,
    SCHEMAS,
    build_hospital_cost_report_cohorts,
    fiscal_year_range,
    hcris_archive_url,
)

DEFAULT_USER_AGENT = "spicy-regs/1.0"
_DOWNLOAD_CHUNK = 1024 * 1024


def _current_federal_fy(today: date | None = None) -> int:
    current = date.today() if today is None else today
    return current.year + (1 if current.month >= 10 else 0)


def acquire_cohorts(
    output_dir: Path,
    *,
    start_year: int = MIN_FISCAL_YEAR,
    end_year: int = DEFAULT_MAX_FISCAL_YEAR,
    form: str = "CMS-2552-10",
    measures=tuple(MEASURES),
    transport=None,
    max_archive_bytes: int | None = None,
    user_agent: str = DEFAULT_USER_AGENT,
    allow_missing_years: Collection[int] = (),
    current_fiscal_year: int | None = None,
) -> dict:
    """Download CMS-2552-10 ``HOSP10FY{year}.ZIP`` archives for ``start_year..end_year``.

    HTTP 404 is allowed only for unreleased current/future fiscal years (or
    explicitly allowlisted ``allow_missing_years``) and recorded in
    ``unavailable_years``. Historical 404s and HTTP 401/403/5xx fail closed.
    """
    import httpx
    from spicy_docs.sources.hospital_cost_reports import MAX_ARCHIVE_BYTES

    years = fiscal_year_range(start_year, end_year)
    effective_current_fy = _current_federal_fy() if current_fiscal_year is None else current_fiscal_year
    allowed_missing = frozenset(allow_missing_years)
    limit = MAX_ARCHIVE_BYTES if max_archive_bytes is None else max_archive_bytes
    if type(limit) is not int or limit <= 0:
        raise ValueError("max_archive_bytes must be a positive integer")
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    cohorts: list[dict] = []
    unavailable_years: list[int] = []
    headers = {"User-Agent": user_agent}
    with httpx.Client(headers=headers, timeout=180.0, follow_redirects=True, transport=transport) as client:
        for year in years:
            url = hcris_archive_url(year)
            dest = output_dir / f"HOSP10FY{year}.ZIP"
            staged = dest.with_name(f".{dest.name}.partial")
            try:
                with client.stream("GET", url) as response:
                    if response.status_code == 404:
                        if year < effective_current_fy and year not in allowed_missing:
                            raise ValueError(f"HCRIS historical archive missing (HTTP 404) for FY{year}: {url}")
                        unavailable_years.append(year)
                        continue
                    response.raise_for_status()
                    digest = hashlib.sha256()
                    size = 0
                    with staged.open("wb") as out:
                        for chunk in response.iter_bytes(_DOWNLOAD_CHUNK):
                            size += len(chunk)
                            if size > limit:
                                raise ValueError(f"HCRIS FY{year} archive exceeded {limit:,} bytes")
                            digest.update(chunk)
                            out.write(chunk)
                if size == 0:
                    raise ValueError(f"HCRIS FY{year} archive returned an empty response body")
                staged.replace(dest)
            finally:
                staged.unlink(missing_ok=True)
            cohorts.append(
                {
                    "original": str(dest),
                    "sha256": "sha256:" + digest.hexdigest(),
                    "byte_size": size,
                    "form": form,
                    "year": year,
                    "source_url": url,
                }
            )
    if not cohorts:
        raise ValueError(f"No HCRIS archives available for fiscal years {start_year}..{end_year}")
    return {"cohorts": cohorts, "unavailable_years": unavailable_years, "measures": list(measures)}


def build_cohorts(
    selections,
    output_dir: Path,
    *,
    measures=tuple(MEASURES),
    unavailable_years: Collection[int] = (),
):
    """Build one local generation across one or more pinned CMS-2552-10 annual ZIP selections."""
    from spicy_docs.sources.hospital_cost_reports import PARSER_REVISION, open_hospital_archive

    selections = tuple(selections)
    if not selections:
        raise ValueError("Supply at least one hospital cohort selection")
    output_dir = Path(output_dir)
    if output_dir.exists():
        raise ValueError("Use a fresh hospital build output directory")
    output_dir.mkdir(parents=True)
    evidence = CaptureEvidence(output_dir, FAMILY)
    try:
        scopes = [
            {key: item[key] for key in ("sha256", "byte_size", "form", "year", "source_url")}
            for item in selections
        ]
        missing = sorted(unavailable_years)
        if len(scopes) == 1 and not missing:
            evidence.event(
                "hospital-selection",
                selection=scopes[0],
                parser_revision=PARSER_REVISION,
                measures=list(measures),
                coverage="All rows of one pinned CMS highest-status extract",
            )
        else:
            evidence.event(
                "hospital-selection",
                cohorts=scopes,
                unavailable_years=missing,
                parser_revision=PARSER_REVISION,
                measures=list(measures),
                coverage=f"All rows of {len(scopes)} pinned CMS highest-status annual extracts",
            )
        with ExitStack() as stack:
            readers = []
            for item, scope in zip(selections, scopes, strict=True):
                reader = stack.enter_context(
                    open_hospital_archive(
                        Path(item["original"]),
                        **{key: scope[key] for key in ("sha256", "byte_size", "form", "year")},
                    )
                )
                saved = evidence.retain_file(
                    Path(item["original"]),
                    stage="hospital-native-original",
                    raw_source=True,
                    original_location=scope["source_url"],
                    source_url=scope["source_url"],
                    form=scope["form"],
                    cohort_year=scope["year"],
                )
                if saved["sha256"] != scope["sha256"] or saved["byte_size"] != scope["byte_size"]:
                    raise ValueError("Hospital retained input differs from selection")
                evidence.event("hospital-archive-inventory", cohort_year=scope["year"], inventory=reader.inventory)
                readers.append(reader)
            files, counts = build_hospital_cost_report_cohorts(readers, output_dir / "tables", measures=measures)
        evidence.event("hospital-completion", row_counts=counts, all_selected_members_consumed=True)
        artifact = build_generation(
            output_dir / "generation",
            family=FAMILY,
            files=files,
            expected_keys=[path.name for path in files],
            schemas={name: described_schema(schema) for name, schema in SCHEMAS.items()},
            inputs=evidence.inputs(),
            owned_output_root=output_dir,
        )
        evidence.finish()
        return {"pin": artifact.pin.as_dict(), "evidence": str(evidence.artifact_dir), "row_counts": counts}
    except BaseException as error:
        evidence.finish(error)
        raise


def build(selection, output_dir: Path):
    """Build from either a single-cohort selection dict or a multi-cohort dict carrying ``cohorts``."""
    measures = selection.get("measures", list(MEASURES))
    unavailable_years = selection.get("unavailable_years", ())
    if "cohorts" in selection:
        return build_cohorts(selection["cohorts"], output_dir, measures=measures, unavailable_years=unavailable_years)
    return build_cohorts((selection,), output_dir, measures=measures, unavailable_years=unavailable_years)


def main(argv: list[str] | None = None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--selection", type=Path, help="Single- or multi-cohort selection JSON")
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--acquire", action="store_true", help="Download HOSP10FY{year}.ZIP files before building")
    parser.add_argument("--start-year", type=int, default=MIN_FISCAL_YEAR)
    parser.add_argument("--end-year", type=int, default=DEFAULT_MAX_FISCAL_YEAR)
    args = parser.parse_args(argv)
    if args.acquire:
        build_dir = args.output_dir / "build"
        if build_dir.exists():
            raise ValueError("Use a fresh hospital build output directory")
        selection = acquire_cohorts(args.output_dir / "downloads", start_year=args.start_year, end_year=args.end_year)
        selection_path = args.output_dir / "selection.json"
        selection_path.write_text(json.dumps(selection, indent=2) + "\n")
        print(json.dumps(build(selection, build_dir), indent=2))
        return
    if args.selection is None:
        parser.error("Specify --selection or --acquire")
    selection = json.loads(args.selection.read_text())
    if "measures" not in selection:
        selection["measures"] = list(MEASURES)
    print(json.dumps(build(selection, args.output_dir), indent=2))


if __name__ == "__main__":
    main()
