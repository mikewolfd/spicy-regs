"""Build a verified USDA ERS geographic, poverty, SRAM, SNAP policy, and farm income generation."""

from __future__ import annotations

import argparse
from datetime import date
import json
from pathlib import Path

from spicy_docs.sources.usda_ers import ERS_DATASETS

from spicy_regs.contract_types import described_schema
from spicy_regs.generations import build_generation
from spicy_regs.source_evidence import CaptureEvidence
from spicy_regs.transforms.build_usda_ers_context import (
    FAMILY,
    SCHEMAS,
    build_usda_ers_context,
)


def _hex_digest(retained: dict) -> str:
    return str(retained["sha256"]).removeprefix("sha256:")


def build(
    *,
    county_typology_path: Path,
    rucc_path: Path,
    uic_path: Path,
    ruca_tracts_path: Path,
    ruca_zips_path: Path,
    far_zips_path: Path,
    poverty_area_path: Path,
    sram_path: Path,
    snap_policy_path: Path,
    farm_income_path: Path,
    output_dir: Path,
    acs_vintage: str = "2019_2023_acs5",
    default_farm_income_release_date: date = date(2026, 12, 2),
):
    """Retain pinned ERS input files and build the sourceBlocks-compliant ERS Parquet tables."""
    output_dir = Path(output_dir)
    if (output_dir / "generation").exists():
        raise ValueError("Use a fresh output directory for each USDA ERS generation")

    evidence = CaptureEvidence(output_dir, FAMILY)
    try:
        inputs_spec = (
            ("county_typology_2025", Path(county_typology_path)),
            ("rucc_2023", Path(rucc_path)),
            ("uic_2024", Path(uic_path)),
            ("ruca_tracts_2020", Path(ruca_tracts_path)),
            ("ruca_zips_2020", Path(ruca_zips_path)),
            ("far_zips_2020", Path(far_zips_path)),
            ("poverty_area_2025", Path(poverty_area_path)),
            ("sram_2025", Path(sram_path)),
            ("snap_policy_db", Path(snap_policy_path)),
            ("farm_income_dec_2026", Path(farm_income_path)),
        )
        retained_shas: dict[str, str] = {}
        for key, path in inputs_spec:
            url = ERS_DATASETS[key]
            retained = evidence.retain_file(
                path,
                stage=f"usda-ers-{key.replace('_', '-')}",
                raw_source=True,
                source_url=url,
                original_location=url,
            )
            retained_shas[key] = _hex_digest(retained)

        tables = build_usda_ers_context(
            rucc_source=(Path(rucc_path), retained_shas["rucc_2023"]),
            uic_source=(Path(uic_path), retained_shas["uic_2024"]),
            county_typology_source=(Path(county_typology_path), retained_shas["county_typology_2025"]),
            ruca_tracts_source=(Path(ruca_tracts_path), retained_shas["ruca_tracts_2020"]),
            ruca_zips_source=(Path(ruca_zips_path), retained_shas["ruca_zips_2020"]),
            far_zips_source=(Path(far_zips_path), retained_shas["far_zips_2020"]),
            poverty_area_source=(Path(poverty_area_path), retained_shas["poverty_area_2025"]),
            sram_source=(Path(sram_path), retained_shas["sram_2025"]),
            snap_policy_source=(Path(snap_policy_path), retained_shas["snap_policy_db"]),
            farm_income_source=(Path(farm_income_path), retained_shas["farm_income_dec_2026"]),
            output_dir=output_dir,
            acs_vintage=acs_vintage,
            default_farm_income_release_date=default_farm_income_release_date,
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
    parser.add_argument("--rucc", type=Path, required=True)
    parser.add_argument("--uic", type=Path, required=True)
    parser.add_argument("--county-typology", type=Path, required=True)
    parser.add_argument("--ruca-tracts", type=Path, required=True)
    parser.add_argument("--ruca-zips", type=Path, required=True)
    parser.add_argument("--far-zips", type=Path, required=True)
    parser.add_argument("--poverty-area", type=Path, required=True)
    parser.add_argument("--sram", type=Path, required=True)
    parser.add_argument("--snap-policy", type=Path, required=True)
    parser.add_argument("--farm-income", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args()
    artifact, evidence_dir = build(
        rucc_path=args.rucc,
        uic_path=args.uic,
        county_typology_path=args.county_typology,
        ruca_tracts_path=args.ruca_tracts,
        ruca_zips_path=args.ruca_zips,
        far_zips_path=args.far_zips,
        poverty_area_path=args.poverty_area,
        sram_path=args.sram,
        snap_policy_path=args.snap_policy,
        farm_income_path=args.farm_income,
        output_dir=args.output_dir,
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
