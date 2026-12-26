"""Build a local ``geo-crosswalks`` generation from a verified HUD-USPS + Census corpus directory.

Reuses already-downloaded local corpus Parquet files and companion ``.sha256.json``
receipts (zero network downloads). Produces an ordinary generation suitable for
``publish-local-generation --family geo-crosswalks`` and retains source evidence
without recording private machine paths.
"""

from __future__ import annotations

import argparse
import json
import re
from pathlib import Path
from typing import Any

from spicy_regs.contract_types import described_schema
from spicy_regs.generations import build_generation
from spicy_regs.source_evidence import CaptureEvidence
from spicy_regs.transforms.build_geo_crosswalks import (
    CD119_COUNTY_TABLE,
    CENSUS_BLOCKS_INPUTS,
    CT_TOWN_BRIDGE_TABLE,
    FAMILY,
    INPUTS,
    MAX_FAMILY_BYTES,
    SCHEMAS,
    TABLES,
    ZIP_CBSA_TABLE,
    ZIP_CD119_TABLE,
    ZIP_COUNTY_TABLE,
    ZIP_TRACT_INPUT,
    build_geo_crosswalks,
)

DEFAULT_CORPUS_FILENAMES: dict[str, str] = {
    ZIP_CD119_TABLE: "hud_zip_cd119_2026q3.parquet",
    ZIP_COUNTY_TABLE: "hud_zip_county_2026q3.parquet",
    ZIP_CBSA_TABLE: "hud_zip_cbsa_2026q3.parquet",
    ZIP_TRACT_INPUT: "hud_zip_tract_2026q3.parquet",
    **{name: f"{name}_2020.parquet" for name in CENSUS_BLOCKS_INPUTS.values()},
    CD119_COUNTY_TABLE: "rel2020_cd119_county_2022.parquet",
    CT_TOWN_BRIDGE_TABLE: "rel2020_cd119_ct_town_bridge.parquet",
}


_HUD_PERIOD_RE = re.compile(r"^[0-9]{4}q[1-4]\Z")


def resolve_corpus_inputs(
    corpus_dir: Path,
    *,
    hud_period: str = "2026q3",
) -> dict[str, Path]:
    """Resolve the required local corpus Parquet files for one HUD period slug (e.g. ``2026q3``)."""
    corpus_dir = Path(corpus_dir)
    if not isinstance(hud_period, str):
        raise ValueError(f"hud_period must match ^[0-9]{{4}}q[1-4]$, got {hud_period!r}")
    slug = hud_period.strip().lower()
    if _HUD_PERIOD_RE.fullmatch(slug) is None:
        raise ValueError(f"hud_period must match ^[0-9]{{4}}q[1-4]$, got {hud_period!r}")
    return {
        ZIP_CD119_TABLE: corpus_dir / f"hud_zip_cd119_{slug}.parquet",
        ZIP_COUNTY_TABLE: corpus_dir / f"hud_zip_county_{slug}.parquet",
        ZIP_CBSA_TABLE: corpus_dir / f"hud_zip_cbsa_{slug}.parquet",
        ZIP_TRACT_INPUT: corpus_dir / f"hud_zip_tract_{slug}.parquet",
        **{name: corpus_dir / f"{name}_2020.parquet" for name in CENSUS_BLOCKS_INPUTS.values()},
        CD119_COUNTY_TABLE: corpus_dir / "rel2020_cd119_county_2022.parquet",
        CT_TOWN_BRIDGE_TABLE: corpus_dir / "rel2020_cd119_ct_town_bridge.parquet",
    }


def _journal_safe(value: Any) -> Any:
    """Convert binary floats to exact decimal strings for Rulespec canonical JSON journals."""
    if isinstance(value, float):
        return f"{value:.12g}"
    if isinstance(value, dict):
        return {k: _journal_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_journal_safe(v) for v in value]
    return value


def build(
    corpus_dir: Path,
    output_dir: Path,
    *,
    hud_period: str = "2026q3",
    published_dir: Path | None = None,
    max_family_bytes: int = MAX_FAMILY_BYTES,
) -> tuple[Any, Path, dict[str, Any]]:
    """Build a verified ``geo-crosswalks`` generation and source-evidence artifact."""
    output_dir = Path(output_dir)
    if (output_dir / "generation").exists():
        raise ValueError("Use a fresh output directory for each geo-crosswalks generation")

    sources = resolve_corpus_inputs(corpus_dir, hud_period=hud_period)
    canonical_period = hud_period.strip().upper()
    evidence = CaptureEvidence(output_dir, FAMILY)
    try:
        table_paths, verified, audit_summary = build_geo_crosswalks(
            zip_cd119_source=sources[ZIP_CD119_TABLE],
            zip_tract_source=sources[ZIP_TRACT_INPUT],
            census_blocks_sources={congress: sources[name] for congress, name in CENSUS_BLOCKS_INPUTS.items()},
            zip_county_source=sources[ZIP_COUNTY_TABLE],
            zip_cbsa_source=sources[ZIP_CBSA_TABLE],
            cd119_county_source=sources[CD119_COUNTY_TABLE],
            ct_town_bridge_source=sources[CT_TOWN_BRIDGE_TABLE],
            output_dir=output_dir,
            published_dir=published_dir,
            expected_hud_period=canonical_period,
            max_family_bytes=max_family_bytes,
        )

        # Retain every verified corpus Parquet input with official HTTPS provenance only
        # (never recording local machine paths in published source-evidence journals).
        for table_name in INPUTS:
            vf = verified[table_name]
            primary_url = vf.source_urls[0]
            retained = evidence.retain_file(
                vf.path,
                stage=f"geo-crosswalks-{table_name}",
                raw_source=False,
                source_url=primary_url,
                original_location=primary_url,
                source_urls=list(vf.source_urls),
                raw_source_sha256=vf.raw_sha256,
                corpus_artifact=vf.path.name,
            )
            if retained["sha256"] != vf.sha256:
                raise ValueError(f"Retained evidence SHA-256 mismatch for {table_name}")

        evidence.event(
            "geo-crosswalks-audit",
            hud_period=hud_period,
            total_bytes=audit_summary["total_bytes"],
            max_family_bytes=audit_summary["max_family_bytes"],
            ratio_sum_tolerance=f"{audit_summary['ratio_sum_tolerance']:.6f}",
            tables=_journal_safe(audit_summary["tables"]),
        )

        audit_path = output_dir / "geo_crosswalks_audit.json"
        audit_path.write_text(json.dumps(audit_summary, indent=2, sort_keys=True) + "\n", encoding="utf-8")

        artifact = build_generation(
            output_dir / "generation",
            family=FAMILY,
            files=tuple(table_paths[name] for name in TABLES),
            expected_keys=tuple(f"{name}.parquet" for name in TABLES),
            schemas={name: described_schema(SCHEMAS[name]) for name in TABLES},
            inputs=evidence.inputs(),
            owned_output_root=output_dir,
        )
    except BaseException as error:
        evidence.finish(error)
        raise
    evidence.finish()
    return artifact, evidence.artifact_dir, audit_summary


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--corpus-dir", type=Path, required=True, help="Directory holding verified HUD/Census Parquet + .sha256.json files")
    parser.add_argument("--output-dir", type=Path, required=True, help="Fresh output directory for tables, generation, and source evidence")
    parser.add_argument("--hud-period", default="2026q3", help="HUD USPS release period slug (default: 2026q3)")
    parser.add_argument(
        "--published-dir",
        type=Path,
        help="Directory holding the published ZIP-to-district tables; required once a Congress is over, to keep its rows",
    )
    args = parser.parse_args(argv)

    artifact, evidence_dir, audit_summary = build(
        args.corpus_dir,
        args.output_dir,
        hud_period=args.hud_period,
        published_dir=args.published_dir,
    )
    print(
        json.dumps(
            {
                "directory": str(args.output_dir / "generation"),
                "sourceEvidence": str(evidence_dir),
                "logicalId": artifact.pin.logical_id,
                "artifactDigest": artifact.pin.artifact_digest,
                "totalBytes": audit_summary["total_bytes"],
                "tables": {k: {"rows": v["rows"], "bytes": v["output_bytes"]} for k, v in audit_summary["tables"].items()},
            },
            indent=2,
            sort_keys=True,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
