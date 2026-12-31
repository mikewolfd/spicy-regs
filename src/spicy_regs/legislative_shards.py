"""Bound public legislative files after native conversion and source-link enrichment."""

from __future__ import annotations

import re
from collections.abc import Iterator
from contextlib import ExitStack
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from loguru import logger

from spicy_regs.parquet_layout import BufferedParquetWriter
from spicy_regs.parquet_rows import cap_partition, stage_partition
from spicy_regs.processing_checkpoints import CHECKPOINT_DIR, column_writer, custom_metadata, sidecar_path
from spicy_regs.sources.publication import HIVE_DEFAULT_PARTITION, MAX_TABLE_MEMBERS, TARGET_PARTITION_SHARD_MAX_BYTES

# Only use coarse categories already present in the public schema. Report part IDs,
# historical Congress numbers, printing codes and free text are not bounded.
# Tables without a suitable key (including report_sections and table3_records) stay single-file.
# public_activity_events stays single-file because its internal checkpoint retains
# summary_generated rows that have no matching public row.
PARTITION_COLUMNS = {
    "hearing_transcripts": "collection",
    "committee_reports": "collection",
    "hearing_bill_links": "chamber",
    "laws": "law_type",
    "law_sections": "is_quoted",
    "law_code_sections": "law_type",
    "section_diff_items": "op",
    "financial_changes": "pairing_claim",
    "bill_summaries": "source_type",
    "diff_summaries": "source_type",
    "bill_versions": "kind",
    "bill_publisher_summaries": "source_schema_version",
    "cbo_cost_estimates": "bill_type",
    "congress_bills": "bill_type",
    "bill_actions": "is_latest_action",
    "bill_cosponsors": "is_original",
    "bill_committees": "is_subcommittee",
    "bill_vote_references": "chamber",
}


def _partition_labels(reader: pq.ParquetFile, column: str) -> dict:
    """Check keys before opening any writers. Stop as soon as the column is unsuitable."""
    labels = {}
    folded_labels = set()
    if column not in reader.schema_arrow.names:
        return labels
    for batch in reader.iter_batches(columns=[column], batch_size=2048):
        for value in batch[0].unique().to_pylist():
            if value in labels:
                continue
            if len(labels) == MAX_TABLE_MEMBERS:
                return {}
            if value is None:
                label = HIVE_DEFAULT_PARTITION
            else:
                label = str(value).lower() if isinstance(value, bool) else str(value)
                if (
                    not re.fullmatch(r"[A-Za-z0-9_.-]{1,64}", label)
                    or label.upper() in {".", "..", "NULL", HIVE_DEFAULT_PARTITION}
                ):
                    return {}
            # Distinct values must also name distinct directories on case-insensitive filesystems.
            folded = label.lower()
            if folded in folded_labels:
                return {}
            folded_labels.add(folded)
            labels[value] = f"{column}={label}"
    return labels


def _partition_files(path: Path, column: str, scratch: Path) -> Iterator[tuple[str, list[Path]]]:
    """Keep at most one public writer and its aligned checkpoint writer open at once."""
    files = [path]
    if (checkpoint := sidecar_path(path)).is_file():
        files.append(checkpoint)
    with ExitStack() as stack:
        readers = [stack.enter_context(pq.ParquetFile(p)) for p in files]
        if any(r.metadata.num_rows != readers[0].metadata.num_rows for r in readers):
            raise ValueError(f"{path.stem}: checkpoint row count differs before splitting")
        labels = _partition_labels(readers[0], column)
        if len(labels) == 1:
            # stage_partition consumes its input. Keep the original until the whole table fits.
            source = scratch / path.name
            source.hardlink_to(path)
            yield next(iter(labels.values())), [source, *files[1:]]
            return
        outputs = [scratch / f"{i}.parquet" for i in range(len(files))]
        metadata = [custom_metadata(source) for source in files]
        for value, label in labels.items():
            with ExitStack() as group:
                writers = []
                for target, reader, extra in zip(outputs, readers, metadata, strict=True):
                    writer = group.enter_context(
                        BufferedParquetWriter(target, reader.schema_arrow.remove_metadata(), compression="zstd")
                    )
                    if extra:
                        writer.add_key_value_metadata(extra)
                    writers.append(writer)
                for batches in zip(*(r.iter_batches(batch_size=2048) for r in readers), strict=True):
                    keys = batches[0][column]
                    mask = keys.is_null() if value is None else pc.call_function(
                        "equal", [keys, pa.scalar(value, type=keys.type)]
                    )
                    for writer, batch in zip(writers, batches, strict=True):
                        writer.write_batch(batch.filter(mask))
            yield label, outputs


def _split_checkpoint(source: Path, parts: list[Path]) -> None:
    """Slice a checkpoint at the final compressed public file boundaries."""
    with pq.ParquetFile(source) as reader:
        batches = reader.iter_batches(batch_size=32_000)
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
    with TemporaryDirectory(dir=path.parent) as work:
        scratch = Path(work)
        staged = scratch / path.stem
        staged.mkdir()
        count = 0
        for label, files in _partition_files(path, PARTITION_COLUMNS[path.stem], scratch):
            parts = stage_partition(files[0], staged / label, max_shard_bytes=TARGET_PARTITION_SHARD_MAX_BYTES)
            count += len(parts)
            if count > MAX_TABLE_MEMBERS:
                break
            if len(files) > 1:
                _split_checkpoint(files[1], parts)
        if not 0 < count <= MAX_TABLE_MEMBERS:
            logger.warning("{}: no safe partition within the member budget, keeping the original file", path.stem)
            return path
        staged.rename(directory)
        if sidecar_path(path).is_file():
            (scratch / CHECKPOINT_DIR / path.stem).rename(path.parent / CHECKPOINT_DIR / path.stem)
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
