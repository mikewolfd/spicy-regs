"""Size-bound public campaign finance tables without changing their logical schemas."""

from contextlib import ExitStack
from pathlib import Path
import re
import shutil

import pyarrow.compute as pc
import pyarrow.parquet as pq

from spicy_regs.parquet_layout import BufferedParquetWriter
from spicy_regs.parquet_rows import stage_partition
from spicy_regs.sources.publication import TARGET_PARTITION_SHARD_MAX_BYTES

# Both keys have small, closed vocabularies. A missing IRS date or an orphan
# schedule still has a parse status, even when its amendment flag is unknown.
PARTITION_KEYS = {"fec_source_records": "profile", "irs527_contributions": "contribution_date_status"}


def remove_staged_output(path: Path) -> None:
    """Clear one build-owned file or shard tree without following a symlink."""
    if path.is_symlink() or path.is_file():
        path.unlink()
    elif path.is_dir():
        shutil.rmtree(path)


def stage_campaign_table(source: Path, *, max_shard_bytes: int = TARGET_PARTITION_SHARD_MAX_BYTES) -> Path:
    """Group in bounded batches, retaining within-key order. Check actual closed bytes for each part."""
    column = PARTITION_KEYS[source.stem]
    directory = source.with_suffix("")
    directory.mkdir()
    writers = {}
    with ExitStack() as stack:
        data = stack.enter_context(pq.ParquetFile(source))
        for batch in data.iter_batches(batch_size=8192, use_threads=False):
            keys = batch.column(column)
            for key in keys.unique().to_pylist():
                if not isinstance(key, str) or not re.fullmatch(r"[a-z0-9][a-z0-9_-]*", key):
                    raise ValueError(f"Invalid campaign finance partition value for {column}")
                if key not in writers:
                    writers[key] = stack.enter_context(
                        BufferedParquetWriter(directory / f"{key}.parquet", data.schema_arrow, compression="zstd")
                    )
                writers[key].write_batch(batch.filter(getattr(pc, "equal")(keys, key)))
    if not writers:
        stage_partition(source, directory / f"{column}=empty", max_shard_bytes=max_shard_bytes)
    else:
        for key in sorted(writers):
            stage_partition(
                directory / f"{key}.parquet", directory / f"{column}={key}", max_shard_bytes=max_shard_bytes
            )
        source.unlink()
    return directory


def stage_record_evidence(source: Path, directory: Path, *, max_shard_bytes: int) -> Path:
    """Every record_evidence row targets its own generation, across all witness sources."""
    directory.mkdir()
    stage_partition(source, directory / "target_generation_scope=self", max_shard_bytes=max_shard_bytes)
    return directory
