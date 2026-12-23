"""Canary-gated SEC DERA bulk pipeline with 2026q2+ routing, disk guard, and bounded shard merge.

Mandatory two-phase safety gate:
1. ``run_quarter_canary()`` runs EXACTLY ONE ``2026q2+`` quarter across all four datasets
   (``forms345``, ``form13f``, ``ncen``, ``formd``), verifying non-HTML 200 ZIP magic,
   CRC integrity, exact TSV headers, ``disk_free >= 20 GiB``, and immediate raw ZIP
   unlinking under ``hash_only``, emitting ``canary-receipt.json``.
2. ``run_backfill()`` REFUSES to execute multi-quarter historical backfills unless
   supplied a verified passed ``2026q2+`` canary receipt (fail-closed canary gate!),
   streams each quarter to a per-quarter Parquet shard without buffering rows in RAM,
   re-checks ``disk_free >= 20 GiB`` before EVERY single quarter download, and merges
   shards into deterministically sorted Parquet outputs via bounded DuckDB (``2GB``).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import shutil
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from spicy_regs.generations import build_generation
from spicy_regs.native_types import described_schema
from spicy_regs.pipelines.raw_releases import inherit_read_index
from spicy_regs.source_evidence import CaptureEvidence
from spicy_regs.transforms.build_sec_dera_bulk import (
    DATASET_TO_TABLE,
    SCHEMAS,
    merge_and_sort_dera_shards,
    write_quarter_shard,
)

FAMILY = "sec-dera-bulk"
CANARY_DATASETS: tuple[str, ...] = ("forms345", "form13f", "ncen", "formd")
MIN_FREE_DISK_BYTES = 20 * 1024**3
CANARY_RECEIPT_FORMAT = "spicy-sec-dera-canary-receipt@v1"


def source_context(evidence: CaptureEvidence, *, policy: str = "hash_only", byte_size: int | None = None):
    """Bind SEC DERA bulk interpretation to its exact reader revision."""
    from spicy_docs.sources import sec_dera_bulk

    digest = hashlib.sha256(Path(sec_dera_bulk.__file__).read_bytes()).hexdigest()
    return evidence.for_bulk_archive(
        "sec-dera-bulk",
        byte_size=byte_size,
        policy=policy,
        parser_version="sec-dera-bulk-v1:sha256:" + digest,
        policy_decision_id="wave3c-sec-dera-bulk-hash-only",
        allow_large_blob=policy == "full",
    )


def _is_strict_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _validate_canary_receipt(receipt_path: Path) -> dict[str, Any]:
    path = Path(receipt_path)
    if not path.is_file():
        raise ValueError(f"SEC DERA backfill requires a passed 2026q2+ canary receipt; missing {path}")
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict) or data.get("format") != CANARY_RECEIPT_FORMAT or data.get("status") != "passed":
        raise ValueError("SEC DERA backfill refused: canary receipt has not passed")
    from spicy_docs.sources.sec_dera_bulk import is_dsi_quarter

    quarter = data.get("quarter", "")
    if not is_dsi_quarter(quarter):
        raise ValueError(f"SEC DERA backfill refused: canary quarter {quarter!r} must be >= 2026q2")
    datasets = set(data.get("datasets", ()))
    if not set(CANARY_DATASETS) <= datasets:
        raise ValueError(
            f"SEC DERA backfill refused: canary receipt missing datasets {sorted(set(CANARY_DATASETS) - datasets)}"
        )
    html_errors = data.get("html_200_errors")
    if not _is_strict_int(html_errors) or html_errors != 0:
        raise ValueError(
            f"SEC DERA backfill refused: canary receipt html_200_errors must be exact integer 0, got {html_errors!r}"
        )
    counts = data.get("counts")
    if not isinstance(counts, Mapping):
        raise ValueError("SEC DERA backfill refused: canary receipt missing counts mapping")
    for table_name in SCHEMAS:
        tbl_count = counts.get(table_name)
        if not _is_strict_int(tbl_count) or tbl_count <= 0:
            raise ValueError(
                f"SEC DERA backfill refused: canary receipt requires positive count for {table_name}, got {tbl_count!r}"
            )
    return data


def run_quarter_canary(
    quarter: str,
    output_dir: Path,
    *,
    datasets: Sequence[str] = CANARY_DATASETS,
    user_agent: str | None = None,
    contact_email: str | None = None,
    transport=None,
    min_request_interval_seconds: float = 0.5,
    min_free_disk_bytes: int = MIN_FREE_DISK_BYTES,
    url_overrides: Mapping[tuple[str, str], str] | None = None,
    archive_root: Path | None = None,
    read_index: Path | None = None,
    evidence_policy: str = "hash_only",
) -> tuple[Any, Path, dict[str, Any]]:
    """Execute the mandatory 1-quarter ``2026q2+`` canary across all four SEC DERA datasets."""
    from spicy_docs.sources.sec_dera_bulk import (
        SecDeraBulkAcquirer,
        canonical_quarter,
        is_dsi_quarter,
        require_disk_headroom,
    )

    q_norm = canonical_quarter(quarter)
    if not is_dsi_quarter(q_norm):
        raise ValueError(f"SEC DERA canary must target a 2026q2+ quarter to verify DSI routing, got {q_norm!r}")
    out_dir = Path(output_dir)
    if (out_dir / "candidate").exists() or (out_dir / "generation").exists():
        raise ValueError("Use fresh SEC DERA canary output paths")
    out_dir.mkdir(parents=True, exist_ok=True)
    require_disk_headroom(out_dir, min_free_bytes=min_free_disk_bytes)

    acquirer = SecDeraBulkAcquirer(
        contact_email=contact_email,
        user_agent=user_agent,
        min_request_interval_seconds=min_request_interval_seconds,
        min_free_disk_bytes=min_free_disk_bytes,
        url_overrides=url_overrides,
        transport=transport,
    )
    shards_dir = out_dir / "shards"
    shards_by_table: dict[str, list[Path]] = {name: [] for name in SCHEMAS}
    captures_meta: dict[str, dict[str, Any]] = {}
    evidence = CaptureEvidence(out_dir, FAMILY, archive_root=archive_root)
    try:
        snapshot = inherit_read_index(evidence, read_index)
        for dataset in datasets:
            with acquirer.stream_quarter_zip(
                dataset, q_norm, work_root=out_dir / "scratch", evidence_policy=evidence_policy
            ) as (zip_path, cap):
                owner = source_context(evidence, policy=evidence_policy, byte_size=cap.byte_size)
                owner.retain_file(
                    zip_path,
                    stage=f"sec-dera-{dataset}-{q_norm}",
                    raw_source=True,
                    original_location=cap.url,
                    observed_at=cap.observed_at,
                )
                table_name = DATASET_TO_TABLE[dataset]
                shard_path = shards_dir / table_name / f"{q_norm}.parquet"
                row_count = write_quarter_shard(
                    dataset,
                    q_norm,
                    zip_path,
                    shard_path,
                    source_sha256=cap.sha256,
                    source_url=cap.url,
                    observed_at=cap.observed_at,
                )
                shards_by_table[table_name].append(shard_path)
                captures_meta[dataset] = {
                    "quarter": q_norm,
                    "url": cap.url,
                    "sha256": cap.sha256,
                    "byte_size": cap.byte_size,
                    "rows": row_count,
                    "disk_free_bytes_before": cap.disk_free_bytes_before,
                    "members": sorted(cap.inventory.members_by_leaf),
                }

        files, counts = merge_and_sort_dera_shards(
            shards_by_table, out_dir / "candidate", scratch_dir=out_dir / "scratch" / "duckdb-sort"
        )
        receipt = {
            "format": CANARY_RECEIPT_FORMAT,
            "status": "passed",
            "quarter": q_norm,
            "datasets": list(datasets),
            "html_200_errors": 0,
            "evidence_policy": evidence_policy,
            "min_free_disk_bytes": min_free_disk_bytes,
            "counts": counts,
            "captures": captures_meta,
            "verified_at": datetime.now(UTC).isoformat(),
        }
        receipt_bytes = (json.dumps(receipt, indent=2, sort_keys=True) + "\n").encode("utf-8")
        (out_dir / "canary-receipt.json").write_bytes(receipt_bytes)
        evidence.retain_bytes(receipt_bytes, stage="sec-dera-canary-receipt")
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
    finally:
        shutil.rmtree(shards_dir, ignore_errors=True)
    evidence.finish()
    return artifact, evidence.artifact_dir, receipt


def run_backfill(
    quarters_by_dataset: Mapping[str, Sequence[str]],
    output_dir: Path,
    *,
    canary_receipt_path: Path,
    user_agent: str | None = None,
    contact_email: str | None = None,
    transport=None,
    min_request_interval_seconds: float = 0.5,
    min_free_disk_bytes: int = MIN_FREE_DISK_BYTES,
    url_overrides: Mapping[tuple[str, str], str] | None = None,
    archive_root: Path | None = None,
    read_index: Path | None = None,
    evidence_policy: str = "hash_only",
) -> tuple[Any, Path, dict[str, int]]:
    """Run canary-gated multi-quarter SEC DERA backfill with streaming shard writes & bounded DuckDB merge."""
    from spicy_docs.sources.sec_dera_bulk import SecDeraBulkAcquirer, canonical_quarter

    canary = _validate_canary_receipt(canary_receipt_path)
    out_dir = Path(output_dir)
    if (out_dir / "candidate").exists() or (out_dir / "generation").exists():
        raise ValueError("Use fresh SEC DERA backfill output paths")
    out_dir.mkdir(parents=True, exist_ok=True)

    acquirer = SecDeraBulkAcquirer(
        contact_email=contact_email,
        user_agent=user_agent,
        min_request_interval_seconds=min_request_interval_seconds,
        min_free_disk_bytes=min_free_disk_bytes,
        url_overrides=url_overrides,
        transport=transport,
    )
    shards_dir = out_dir / "shards"
    shards_by_table: dict[str, list[Path]] = {name: [] for name in SCHEMAS}
    evidence = CaptureEvidence(out_dir, FAMILY, archive_root=archive_root)
    try:
        snapshot = inherit_read_index(evidence, read_index)
        evidence.retain_bytes(
            json.dumps(
                {"canary_quarter": canary["quarter"], "verified_at": canary["verified_at"]}, sort_keys=True
            ).encode("utf-8"),
            stage="sec-dera-canary-gate",
        )
        for dataset, quarters in quarters_by_dataset.items():
            table_name = DATASET_TO_TABLE[dataset]
            for quarter in quarters:
                q_norm = canonical_quarter(quarter)
                with acquirer.stream_quarter_zip(
                    dataset, q_norm, work_root=out_dir / "scratch", evidence_policy=evidence_policy
                ) as (zip_path, cap):
                    owner = source_context(evidence, policy=evidence_policy, byte_size=cap.byte_size)
                    owner.retain_file(
                        zip_path,
                        stage=f"sec-dera-{dataset}-{q_norm}",
                        raw_source=True,
                        original_location=cap.url,
                        observed_at=cap.observed_at,
                    )
                    shard_path = shards_dir / table_name / f"{q_norm}.parquet"
                    write_quarter_shard(
                        dataset,
                        q_norm,
                        zip_path,
                        shard_path,
                        source_sha256=cap.sha256,
                        source_url=cap.url,
                        observed_at=cap.observed_at,
                    )
                    shards_by_table[table_name].append(shard_path)
        files, counts = merge_and_sort_dera_shards(
            shards_by_table, out_dir / "candidate", scratch_dir=out_dir / "scratch" / "duckdb-sort"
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
    finally:
        shutil.rmtree(shards_dir, ignore_errors=True)
    evidence.finish()
    return artifact, evidence.artifact_dir, counts


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    canary_cmd = sub.add_parser("canary")
    canary_cmd.add_argument("--quarter", required=True, help="2026q2+ canary quarter")
    canary_cmd.add_argument("--output-dir", type=Path, required=True)
    canary_cmd.add_argument("--contact-email", required=True)
    canary_cmd.add_argument("--archive-root", type=Path)
    args = parser.parse_args()
    if args.command == "canary":
        artifact, evidence_dir, receipt = run_quarter_canary(
            args.quarter,
            args.output_dir,
            contact_email=args.contact_email,
            archive_root=args.archive_root,
        )
        print(
            json.dumps(
                {
                    "logical_id": artifact.pin.logical_id,
                    "digest": artifact.pin.artifact_digest,
                    "receipt": receipt,
                    "evidence": str(evidence_dir),
                },
                sort_keys=True,
            )
        )


if __name__ == "__main__":
    main()
