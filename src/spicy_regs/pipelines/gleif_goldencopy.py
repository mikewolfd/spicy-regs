"""Build a pinned GLEIF Golden Copy + crosswalks generation through CaptureEvidence."""

from __future__ import annotations

import argparse
import json
from collections.abc import Mapping
from datetime import date, datetime
from pathlib import Path
from typing import Any

from spicy_regs.contract_types import described_schema
from spicy_regs.generations import build_generation
from spicy_regs.source_evidence import CaptureEvidence
from spicy_regs.transforms.build_gleif_goldencopy import (
    CROSSWALK_TABLE_BY_KIND,
    SCHEMAS,
    TABLE_LEI_ENTITIES,
    TABLE_RELATIONSHIPS,
    TABLE_REPORTING_EXCEPTIONS,
    build_crosswalk,
    build_lei_entities,
    build_relationships,
    build_reporting_exceptions,
)

FAMILY = "gleif-goldencopy"


def resolve_local_retained_object(raw_root: Path, sha256_hex: str) -> Path | None:
    """Locate an already-retained archive by SHA-256 inside the central raw corpus before downloading."""
    clean_sha = sha256_hex.removeprefix("sha256:").lower()
    if len(clean_sha) != 64:
        return None
    candidate = Path(raw_root) / "objects" / "sha256" / clean_sha[:2] / clean_sha
    return candidate if candidate.is_file() else None


def build(
    *,
    lei2_path: Path,
    rr_path: Path,
    repex_path: Path,
    published_at: str,
    output_dir: Path,
    expected_digests: Mapping[str, str] | None = None,
    crosswalk_paths: Mapping[str, Path] | None = None,
    source_urls: Mapping[str, str] | None = None,
) -> tuple[Any, Path]:
    """Build ``gleif-goldencopy`` generation from a coherent Golden Copy triplet + optional crosswalks."""
    from spicy_docs.sources.gleif_goldencopy import (
        iter_crosswalk_records,
        iter_lei2_records,
        iter_repex_records,
        iter_rr_records,
        validate_publish_triplet,
    )

    output_dir = Path(output_dir)
    if (output_dir / "generation").exists():
        raise ValueError("Use a fresh GLEIF Golden Copy generation directory")

    snap_dt = datetime.fromisoformat(published_at)
    if snap_dt.utcoffset() is None:
        raise ValueError("published_at must include an explicit UTC timezone offset")
    snapshot_date: date = snap_dt.date()

    digests = dict(expected_digests or {})
    urls = dict(source_urls or {})
    crosswalks = dict(crosswalk_paths or {})

    evidence = CaptureEvidence(output_dir, FAMILY)
    try:
        triplet_meta: dict[str, dict[str, Any]] = {}
        for kind, file_path in (("lei2", lei2_path), ("rr", rr_path), ("repex", repex_path)):
            retained = evidence.retain_file(
                Path(file_path),
                stage=f"gleif-goldencopy-{kind}",
                raw_source=True,
                source_url=urls.get(kind),
                original_location=urls.get(kind),
            )
            got_sha = retained["sha256"].removeprefix("sha256:")
            if kind in digests:
                want_sha = digests[kind].removeprefix("sha256:").lower()
                if got_sha != want_sha:
                    raise ValueError(f"GLEIF {kind} SHA-256 mismatch: expected {want_sha}, got {got_sha}")
            triplet_meta[kind] = {
                "published_at": published_at,
                "sha256": got_sha,
                "byte_size": retained["byte_size"],
                "source_url": urls.get(kind),
            }
        validate_publish_triplet(triplet_meta)

        files: list[Path] = []
        table_schemas: dict[str, list[tuple[str, str]]] = {}

        lei2_out = build_lei_entities(
            iter_lei2_records(Path(lei2_path), expected_sha256=triplet_meta["lei2"]["sha256"]),
            output_dir,
            snapshot_date=snapshot_date,
        )
        files.append(lei2_out)
        table_schemas[TABLE_LEI_ENTITIES] = described_schema(SCHEMAS[TABLE_LEI_ENTITIES])

        rr_out = build_relationships(
            iter_rr_records(Path(rr_path), expected_sha256=triplet_meta["rr"]["sha256"]),
            output_dir,
            snapshot_date=snapshot_date,
            entities_path=lei2_out,
        )
        files.append(rr_out)
        table_schemas[TABLE_RELATIONSHIPS] = described_schema(SCHEMAS[TABLE_RELATIONSHIPS])

        repex_out = build_reporting_exceptions(
            iter_repex_records(Path(repex_path), expected_sha256=triplet_meta["repex"]["sha256"]),
            output_dir,
            snapshot_date=snapshot_date,
        )
        files.append(repex_out)
        table_schemas[TABLE_REPORTING_EXCEPTIONS] = described_schema(SCHEMAS[TABLE_REPORTING_EXCEPTIONS])

        for cw_kind in sorted(crosswalks):
            cw_path = Path(crosswalks[cw_kind])
            retained = evidence.retain_file(
                cw_path,
                stage=f"gleif-crosswalk-{cw_kind}",
                raw_source=True,
                source_url=urls.get(cw_kind),
                original_location=urls.get(cw_kind),
            )
            cw_sha = retained["sha256"].removeprefix("sha256:")
            if cw_kind in digests:
                want = digests[cw_kind].removeprefix("sha256:").lower()
                if cw_sha != want:
                    raise ValueError(f"GLEIF {cw_kind} SHA-256 mismatch: expected {want}, got {cw_sha}")
            cw_out = build_crosswalk(
                cw_kind,
                iter_crosswalk_records(cw_kind, cw_path, expected_sha256=cw_sha),
                output_dir,
                snapshot_date=snapshot_date,
            )
            tbl_name = CROSSWALK_TABLE_BY_KIND[cw_kind]
            files.append(cw_out)
            table_schemas[tbl_name] = described_schema(SCHEMAS[tbl_name])

        evidence.event(
            "gleif-goldencopy-selection",
            published_at=published_at,
            triplet=triplet_meta,
            crosswalks=sorted(crosswalks),
        )
        artifact = build_generation(
            output_dir / "generation",
            family=FAMILY,
            files=tuple(files),
            expected_keys=tuple(f.name for f in files),
            schemas=table_schemas,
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
    parser.add_argument("--lei2", type=Path, required=True)
    parser.add_argument("--rr", type=Path, required=True)
    parser.add_argument("--repex", type=Path, required=True)
    parser.add_argument("--published-at", required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--bic-lei", type=Path)
    parser.add_argument("--isin-lei", type=Path)
    parser.add_argument("--mic-lei", type=Path)
    parser.add_argument("--oc-lei", type=Path)
    parser.add_argument("--gem-lei", type=Path)
    args = parser.parse_args()

    cw: dict[str, Path] = {}
    for flag, kind in (
        ("bic_lei", "bic-lei"),
        ("isin_lei", "isin-lei"),
        ("mic_lei", "mic-lei"),
        ("oc_lei", "oc-lei"),
        ("gem_lei", "gem-lei"),
    ):
        val = getattr(args, flag)
        if val is not None:
            cw[kind] = val

    artifact, evidence_dir = build(
        lei2_path=args.lei2,
        rr_path=args.rr,
        repex_path=args.repex,
        published_at=args.published_at,
        output_dir=args.output_dir,
        crosswalk_paths=cw,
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
