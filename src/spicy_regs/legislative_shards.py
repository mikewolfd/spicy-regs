"""Bound public legislative files after native conversion and source-link enrichment."""

from __future__ import annotations

import re
from contextlib import ExitStack
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from spicy_regs.parquet_layout import BufferedParquetWriter
from spicy_regs.parquet_rows import cap_partition, stage_partition
from spicy_regs.processing_checkpoints import column_writer, custom_metadata, sidecar_path
from spicy_regs.sources.publication import MAX_TABLE_MEMBERS, TARGET_PARTITION_SHARD_MAX_BYTES

# Use existing columns. In particular, all transcripts are CHRG, so a split
# preserves revision order without creating one small file per Congress.
PARTITION_COLUMNS = {
    "hearing_transcripts": "collection",
    "committee_reports": "collection",
    "report_sections": "part_id",
    "hearing_bill_links": "congress",
    "committee_report_cbo_letters": "letter_seq",
    "laws": "congress",
    "law_sections": "is_quoted",
    "law_code_sections": "congress",
    "table3_records": "congress",
    "section_diff_items": "op",
    "section_diffs": "from_version_code",
    "section_classifications": "label",
    "financial_changes": "label",
    "bill_summaries": "source_type",
    "diff_summaries": "source_type",
    "bill_versions": "kind",
    "bill_publisher_summaries": "source_schema_version",
    "cbo_cost_estimates": "congress",
    "congress_bills": "bill_type",
    "bill_actions": "is_latest_action",
    "bill_cosponsors": "is_original",
    "bill_committees": "is_subcommittee",
    "bill_committee_activities": "occurrence",
    "cbo_feed_items": "congress",
    "cbo_estimate_cards": "congress",
    "public_activity_events": "event_type",
    "bill_vote_references": "chamber",
}


def _partition_files(path: Path, column: str, scratch: Path) -> dict[str, list[Path]]:
    """Route public rows and any aligned private checkpoint through identical masks."""
    files = [path]
    if (checkpoint := sidecar_path(path)).is_file():
        files.append(checkpoint)
    with ExitStack() as stack:
        readers = [stack.enter_context(pq.ParquetFile(p)) for p in files]
        if any(r.metadata.num_rows != readers[0].metadata.num_rows for r in readers):
            raise ValueError(f"{path.stem}: checkpoint row count differs before splitting")
        values = readers[0].read(columns=[column])[column].unique().to_pylist()
        if not values or len(values) > MAX_TABLE_MEMBERS:
            raise ValueError(f"{path.stem}: no bounded partitioning by {column}")
        labels = {}
        for value in values:
            label = str(value).lower() if isinstance(value, bool) else str(value)
            if value is None or label in (".", "..") or not re.fullmatch(r"[A-Za-z0-9_.-]+", label):
                raise ValueError(f"{path.stem}: invalid partition value for {column}")
            labels[value] = f"{column}={label}"
        if len(labels) == 1:
            return {next(iter(labels.values())): files}
        outputs = {}
        writers = {}
        for value, label in labels.items():
            outputs[label] = [scratch / f"{label}-{i}.parquet" for i in range(len(files))]
            writers[value] = []
            for target, reader, source in zip(outputs[label], readers, files, strict=True):
                writer = stack.enter_context(
                    BufferedParquetWriter(target, reader.schema_arrow.remove_metadata(), compression="zstd")
                )
                if metadata := custom_metadata(source):
                    writer.add_key_value_metadata(metadata)
                writers[value].append(writer)
        for batches in zip(*(r.iter_batches(batch_size=2048) for r in readers), strict=True):
            keys = batches[0][column]
            for value in keys.unique().to_pylist():
                mask = pc.call_function("equal", [keys, pa.scalar(value, type=keys.type)])
                for writer, batch in zip(writers[value], batches, strict=True):
                    writer.write_batch(batch.filter(mask))
        return outputs


def _split_checkpoint(source: Path, parts: list[Path]) -> None:
    """Slice a checkpoint at the final compressed public file boundaries."""
    with pq.ParquetFile(source) as reader:
        batches = reader.iter_batches(batch_size=2048)
        batch = next(batches, None)
        for part in parts:
            remaining = pq.read_metadata(part).num_rows
            with column_writer(sidecar_path(part), reader.schema_arrow) as writer:
                while remaining:
                    if batch is None:
                        raise ValueError("Short checkpoint while sharding")
                    take = min(remaining, batch.num_rows)
                    writer.write_batch(batch.slice(0, take))
                    remaining -= take
                    batch = batch.slice(take) if take < batch.num_rows else next(batches, None)
        if batch is not None:
            raise ValueError("Extra checkpoint rows while sharding")


def shard_table(path: Path, *, already_split: bool = False) -> Path:
    """Split oversized candidates and keep published partitions when a later build gets smaller."""
    if path.is_dir() or path.stem not in PARTITION_COLUMNS:
        return path
    if not already_split and path.stat().st_size <= TARGET_PARTITION_SHARD_MAX_BYTES:
        return path
    directory = path.with_suffix("")
    directory.mkdir()
    with TemporaryDirectory(dir=path.parent) as work:
        groups = _partition_files(path, PARTITION_COLUMNS[path.stem], Path(work))
        for label, files in sorted(groups.items()):
            parts = stage_partition(files[0], directory / label, max_shard_bytes=TARGET_PARTITION_SHARD_MAX_BYTES)
            if len(files) > 1:
                _split_checkpoint(files[1], parts)
    path.unlink(missing_ok=True)
    sidecar_path(path).unlink(missing_ok=True)
    return directory


def cap_sections(stage: Path, rows: list[dict]) -> None:
    """Check even untouched native partitions. Keep each original witness over all its output parts."""
    from spicy_regs.legislative_tables import native_member

    changed = {}
    for directory in sorted((stage / "bill_sections").glob("congress=*")):
        if any(p.stat().st_size > TARGET_PARTITION_SHARD_MAX_BYTES for p in directory.glob("*.parquet")):
            for old, parts in cap_partition(directory, max_shard_bytes=TARGET_PARTITION_SHARD_MAX_BYTES).items():
                changed[old.relative_to(stage).as_posix()] = [native_member(stage, part) for part in parts]
    if changed:
        for row in rows:
            if row["source_dataset"] == "bill_sections":
                row["native_members"] = [
                    part for old in row["native_members"] for part in changed.get(old["relative_path"], [old])
                ]
                if sum(p["row_count"] for p in row["native_members"]) != row["row_count"]:
                    raise ValueError("bill_sections: split row count differs from original")
