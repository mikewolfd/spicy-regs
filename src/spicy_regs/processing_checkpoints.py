"""Keep builder-only columns in the same pinned member as their public rows."""

from collections.abc import Iterable, Iterator, Sequence
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

PREFIX = b"spicy_regs.read_checkpoints."
SOURCE_COLUMNS_KEY = PREFIX + b"source_columns.v1"


def custom_metadata(path: Path) -> dict[bytes, bytes]:
    return {key: value for key, value in (pq.read_metadata(path).metadata or {}).items()
            if key != b"ARROW:schema"}


def write_columns(writer: pq.ParquetWriter, source: Path, columns: Sequence[str]) -> None:
    """Store a compressed, columnar checkpoint aligned to one member's source row order."""
    if not columns:
        return
    with pq.ParquetFile(source) as reader:
        schema = pa.schema([(name, pa.string()) for name in columns])
        with pa.BufferOutputStream() as buffer:
            with pq.ParquetWriter(buffer, schema, compression="zstd") as checkpoint:
                present = [name for name in columns if name in reader.schema_arrow.names]
                for batch in reader.iter_batches(columns=present, batch_size=64_000):
                    arrays = [batch[name] if name in present else pa.nulls(batch.num_rows, pa.string())
                              for name in columns]
                    checkpoint.write_batch(pa.RecordBatch.from_arrays(arrays, schema=schema))
            writer.add_key_value_metadata({SOURCE_COLUMNS_KEY: buffer.getvalue().to_pybytes()})


def restore_columns(
    source: pq.ParquetFile, columns: Sequence[str], rows: Iterable[dict[str, Any]]
) -> Iterator[dict[str, Any]]:
    if not columns:
        yield from rows
        return
    with open_columns(source, columns) as checkpoint:
        if checkpoint.metadata.num_rows != source.metadata.num_rows:
            raise ValueError("Selected processing checkpoint has a different row count")
        saved = (row for batch in checkpoint.iter_batches(batch_size=2_000) for row in batch.to_pylist())
        for row, extra in zip(rows, saved, strict=True):
            yield row | extra


def open_columns(source: pq.ParquetFile, columns: Sequence[str]) -> pq.ParquetFile:
    encoded = (source.metadata.metadata or {}).get(SOURCE_COLUMNS_KEY)
    if encoded is None:
        raise ValueError("Selected table is missing its processing checkpoint")
    checkpoint = pq.ParquetFile(pa.BufferReader(encoded))
    if checkpoint.schema_arrow.names != list(columns):
        checkpoint.close()
        raise ValueError("Selected processing checkpoint has unexpected fields")
    return checkpoint
