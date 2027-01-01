"""Build a verified USDA FNS/FNA SNAP monthly, SNAP retailers, and CACFP/SFSP eligibility generation."""

from __future__ import annotations

import argparse
from collections.abc import Iterator
from datetime import date
import json
from pathlib import Path
from typing import Any

from spicy_docs.sources.usda_fns import (
    ARCGIS_CACFP_SFSP_FY2025_URL,
    ARCGIS_SNAP_RETAILERS_URL,
    SNAP_ZIP_URL,
)

from spicy_regs.contract_types import described_schema
from spicy_regs.generations import build_generation
from spicy_regs.source_evidence import CaptureEvidence
from spicy_regs.transforms.build_usda_fns_nutrition import (
    FAMILY,
    SCHEMAS,
    build_county_fips_lookup_from_cacfp,
    build_usda_fns_nutrition,
    load_county_fips_map,
)


def _hex_digest(retained: dict) -> str:
    return str(retained["sha256"]).removeprefix("sha256:")


def _iter_jsonl_records(path: Path) -> Iterator[dict[str, Any]]:
    with path.open("r", encoding="utf-8") as handle:
        for line in handle:
            stripped = line.strip()
            if stripped:
                yield json.loads(stripped)


def build(
    *,
    snap_zip_path: Path,
    retailers_jsonl_path: Path,
    cacfp_jsonl_path: Path,
    output_dir: Path,
    observed_date: date,
    cacfp_fiscal_year: int = 2025,
    snapshot_date: date | None = None,
    county_fips_lookup: dict[tuple[str, str], str] | None = None,
    county_fips_map_path: Path | None = None,
):
    """Retain pinned FNS SNAP ZIP and ArcGIS JSONL extracts and build all 3 FNS/FNA Parquet tables.

    Automatically derives a deterministic ``(state_abbr, county_name) -> county_fips`` lookup from
    ``cacfp_jsonl_path`` (merged with any explicit ``county_fips_map_path`` / ``county_fips_lookup``)
    so raw FNS retailer features (which carry ``County`` + ``State``, not ``County_FIPS``) resolve to
    canonical 5-digit county FIPS codes.
    """
    output_dir = Path(output_dir)
    if (output_dir / "generation").exists():
        raise ValueError("Use a fresh output directory for each USDA FNS nutrition generation")

    # Derive baseline county name -> FIPS map from CACFP features, overlaid with explicit overrides.
    resolved_lookup = build_county_fips_lookup_from_cacfp(_iter_jsonl_records(Path(cacfp_jsonl_path)))
    if county_fips_map_path is not None:
        resolved_lookup.update(load_county_fips_map(Path(county_fips_map_path)))
    if county_fips_lookup is not None:
        resolved_lookup.update(county_fips_lookup)

    evidence = CaptureEvidence(output_dir, FAMILY)
    try:
        snap_ret = evidence.retain_file(
            Path(snap_zip_path),
            stage="usda-fns-snap-zip",
            raw_source=True,
            source_url=SNAP_ZIP_URL,
            original_location=SNAP_ZIP_URL,
        )
        ret_ret = evidence.retain_file(
            Path(retailers_jsonl_path),
            stage="usda-fns-snap-retailers",
            raw_source=True,
            source_url=ARCGIS_SNAP_RETAILERS_URL,
            original_location=ARCGIS_SNAP_RETAILERS_URL,
        )
        cacfp_ret = evidence.retain_file(
            Path(cacfp_jsonl_path),
            stage="usda-fns-cacfp-sfsp",
            raw_source=True,
            source_url=ARCGIS_CACFP_SFSP_FY2025_URL,
            original_location=ARCGIS_CACFP_SFSP_FY2025_URL,
        )

        tables = build_usda_fns_nutrition(
            snap_zip_source=(Path(snap_zip_path), _hex_digest(snap_ret)),
            retailer_records=_iter_jsonl_records(Path(retailers_jsonl_path)),
            retailers_source_sha256=_hex_digest(ret_ret),
            cacfp_records=_iter_jsonl_records(Path(cacfp_jsonl_path)),
            cacfp_fiscal_year=cacfp_fiscal_year,
            cacfp_source_sha256=_hex_digest(cacfp_ret),
            observed_date=observed_date,
            snapshot_date=snapshot_date,
            county_fips_lookup=resolved_lookup,
            output_dir=output_dir,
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
    parser.add_argument("--snap-zip", type=Path, required=True)
    parser.add_argument("--retailers-jsonl", type=Path, required=True)
    parser.add_argument("--cacfp-jsonl", type=Path, required=True)
    parser.add_argument("--observed-date", required=True)
    parser.add_argument("--cacfp-fiscal-year", type=int, default=2025)
    parser.add_argument("--county-fips-map", type=Path, default=None)
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args()
    artifact, evidence_dir = build(
        snap_zip_path=args.snap_zip,
        retailers_jsonl_path=args.retailers_jsonl,
        cacfp_jsonl_path=args.cacfp_jsonl,
        output_dir=args.output_dir,
        observed_date=date.fromisoformat(args.observed_date),
        cacfp_fiscal_year=args.cacfp_fiscal_year,
        county_fips_map_path=args.county_fips_map,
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
