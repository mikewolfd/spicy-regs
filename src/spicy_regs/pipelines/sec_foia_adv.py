"""Acquire and build evidenced SEC FOIA Form ADV Part 1 Base + Schedule A/B generations."""

from __future__ import annotations

import argparse
import hashlib
import json
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from spicy_regs.generations import build_generation
from spicy_regs.native_types import described_schema
from spicy_regs.pipelines.raw_releases import inherit_read_index
from spicy_regs.source_evidence import CaptureEvidence
from spicy_regs.transforms.build_sec_foia_adv import SCHEMAS, build_foia_adv_tables

FAMILY = "sec-foia-adv"
MIN_FREE_DISK_BYTES = 20 * 1024**3


def source_context(evidence: CaptureEvidence, *, policy: str = "hash_only", byte_size: int | None = None):
    """Bind SEC FOIA ADV interpretation to its exact reader revision."""
    from spicy_docs.sources import sec_foia_adv

    digest = hashlib.sha256(Path(sec_foia_adv.__file__).read_bytes()).hexdigest()
    return evidence.for_bulk_archive(
        "sec-foia-adv",
        byte_size=byte_size,
        policy=policy,
        parser_version="sec-foia-adv-v1:sha256:" + digest,
        policy_decision_id="wave3c-sec-foia-adv-schedule-ab",
        allow_large_blob=policy == "full",
    )


def build_from_local_zips(
    *,
    base_zips: Sequence[tuple[Path, str]],
    schedule_ab_zips: Sequence[tuple[Path, str]],
    output_dir: Path,
    observed_at: str | None = None,
    archive_root: Path | None = None,
    read_index: Path | None = None,
    evidence_policy: str = "hash_only",
    min_free_disk_bytes: int = MIN_FREE_DISK_BYTES,
) -> tuple[Any, Path, dict[str, int]]:
    """Build an evidenced ``sec-foia-adv`` generation from local verified FOIA ZIPs."""
    from spicy_docs.sources.sec_foia_adv import require_disk_headroom, validate_foia_adv_url

    out_dir = Path(output_dir)
    if (out_dir / "candidate").exists() or (out_dir / "generation").exists():
        raise ValueError("Use fresh SEC FOIA ADV candidate output paths")
    if not schedule_ab_zips:
        raise ValueError("SEC FOIA ADV build requires at least one Schedule A/B ZIP archive")
    require_disk_headroom(out_dir.parent if out_dir.parent.exists() else Path.cwd(), min_free_bytes=min_free_disk_bytes)

    stamp = observed_at or datetime.now(UTC).isoformat()
    evidence = CaptureEvidence(out_dir, FAMILY, archive_root=archive_root)
    try:
        snapshot = inherit_read_index(evidence, read_index)
        base_inputs: list[tuple[Path, str, str, str]] = []
        sched_inputs: list[tuple[Path, str, str, str]] = []

        for zip_path, url in base_zips:
            validate_foia_adv_url(url)
            path = Path(zip_path)
            owner = source_context(evidence, policy=evidence_policy, byte_size=path.stat().st_size)
            rec = owner.retain_file(
                path,
                stage="sec-foia-adv-base",
                raw_source=True,
                original_location=url,
                observed_at=stamp,
            )
            base_inputs.append((path, rec["sha256"], url, stamp))

        for zip_path, url in schedule_ab_zips:
            validate_foia_adv_url(url)
            path = Path(zip_path)
            owner = source_context(evidence, policy=evidence_policy, byte_size=path.stat().st_size)
            rec = owner.retain_file(
                path,
                stage="sec-foia-adv-schedule-ab",
                raw_source=True,
                original_location=url,
                observed_at=stamp,
            )
            sched_inputs.append((path, rec["sha256"], url, stamp))

        files, counts = build_foia_adv_tables(
            base_zips=base_inputs,
            schedule_ab_zips=sched_inputs,
            output_dir=out_dir / "candidate",
        )
        evidence.retain_bytes(
            json.dumps({"counts": counts, "observed_at": stamp}, sort_keys=True).encode("utf-8"),
            stage="sec-foia-adv-summary",
        )
        artifact = build_generation(
            out_dir / "generation",
            family=FAMILY,
            files=files,
            expected_keys=[f"{name}.parquet" for name in SCHEMAS],
            schemas={name: described_schema(schema) for name, schema in SCHEMAS.items()},
            inputs=evidence.inputs(),
            read_snapshot=snapshot,
            owned_output_root=out_dir,
        )
    except BaseException as exc:
        evidence.finish(exc)
        raise
    evidence.finish()
    return artifact, evidence.artifact_dir, counts


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-zip", action="append", default=[], help="path=https://www.sec.gov/...zip")
    parser.add_argument("--schedule-ab-zip", action="append", required=True, help="path=https://www.sec.gov/...zip")
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--archive-root", type=Path)
    parser.add_argument("--evidence-policy", choices=("hash_only", "full"), default="hash_only")
    args = parser.parse_args()

    def _split(spec: str) -> tuple[Path, str]:
        p, u = spec.split("=", 1)
        return Path(p), u

    artifact, evidence_dir, counts = build_from_local_zips(
        base_zips=[_split(s) for s in args.base_zip],
        schedule_ab_zips=[_split(s) for s in args.schedule_ab_zip],
        output_dir=args.output_dir,
        archive_root=args.archive_root,
        evidence_policy=args.evidence_policy,
    )
    print(
        json.dumps(
            {
                "logical_id": artifact.pin.logical_id,
                "digest": artifact.pin.artifact_digest,
                "counts": counts,
                "evidence": str(evidence_dir),
            },
            sort_keys=True,
        )
    )


if __name__ == "__main__":
    main()
