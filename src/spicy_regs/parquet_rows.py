"""Bounded Arrow writes that replace the destination only on full consumption, and the VARCHAR cell rule."""

from collections.abc import Iterable
from itertools import islice
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq

from spicy_regs.parquet_layout import ROW_GROUP_BYTES, BufferedParquetWriter as ParquetWriter, TableLayoutPolicy
from spicy_regs.parquet_layout import ParquetWriter as GroupWriter
from spicy_regs.sources.publication import TARGET_PARTITION_SHARD_MAX_BYTES


def write_rows(
    records: Iterable[dict],
    destination: Path,
    schema: pa.Schema,
    *,
    batch_size: int = 2_000,
    max_bytes: int = ROW_GROUP_BYTES,
    layout: TableLayoutPolicy | None = None,
    store_schema: bool = True,
) -> Path:
    """Write ``records`` through ``schema`` in ``batch_size`` batches, replacing ``destination`` only when consumed.

    A non-integer or non-positive ``batch_size`` or ``max_bytes`` raises ValueError.
    Batches always coalesce through ``BufferedParquetWriter`` up to the layout's
    ``row_group_rows`` (or ``ROW_GROUP_ROWS`` when ``layout`` is omitted) and ``max_bytes``.
    When ``store_schema`` is false, custom schema metadata (excluding ``ARROW:schema``)
    is written once via ``add_key_value_metadata`` instead of duplicating it inside ``ARROW:schema``.
    """
    if type(batch_size) is not int or batch_size <= 0:
        raise ValueError("batch_size must be a positive integer")
    if type(max_bytes) is not int or max_bytes <= 0:
        raise ValueError("max_bytes must be a positive integer")
    from spicy_regs.native_types import extra_field_checker
    rows = iter(records)
    metadata = (
        {key: value for key, value in (schema.metadata or {}).items() if key != b"ARROW:schema"}
        if not store_schema
        else {}
    )
    writer_schema = schema.remove_metadata() if not store_schema and schema.metadata else schema
    with TemporaryDirectory(dir=destination.parent) as scratch:
        temporary = Path(scratch) / "rows.parquet"
        with ParquetWriter(
            temporary,
            writer_schema,
            compression="zstd",
            max_bytes=max_bytes,
            layout=layout,
            store_schema=store_schema,
        ) as writer:
            if metadata:
                writer.add_key_value_metadata(metadata)
            check_fields = extra_field_checker(writer_schema)
            while batch := list(islice(rows, batch_size)):
                for row in batch:
                    check_fields(row)
                writer.write_table(pa.Table.from_pylist(batch, schema=writer_schema))
        temporary.replace(destination)
    return destination


def str_or_none(value: object) -> str | None:
    """A source scalar as an all-VARCHAR table stores it: NULL stays NULL, anything else is ``str(value)``.

    The one spelling of the rule eight ingest transforms each restated as ``_s`` (DRY work list F35). An empty string
    stays empty; the court clusters' rule, which reads it as NULL, is that transform's own.
    """
    return None if value is None else str(value)


def write_annual_table(
    records: Iterable[dict],
    output_dir: Path,
    table: str,
    schema: pa.Schema,
    *,
    year_column: str,
    year: int,
    max_shard_bytes: int,
    batch_size: int = 2_000,
    layout: TableLayoutPolicy | None = None,
) -> Path:
    """Stage one validated year. Keep the single-file layout when it fits."""
    if type(year) is not int or year_column not in schema.names:
        raise ValueError("Expected an integer year and a year_column in the table schema")
    output_dir.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=output_dir) as scratch:
        root = Path(scratch)
        source = write_rows(records, root / f"{table}.parquet", schema, batch_size=batch_size, layout=layout)
        staged = root / table
        staged.mkdir()
        parts = stage_partition(
            source, staged / f"{year_column}={year}", max_shard_bytes=max_shard_bytes, layout=layout
        )
        # Leave prior outputs intact on failure. Generation callers always use a fresh candidate.
        if (output_dir / table).exists():
            raise ValueError(f"Use a fresh output directory for split table {table}")
        if len(parts) == 1:
            return parts[0].replace(output_dir / source.name)
        if (output_dir / source.name).exists():
            raise ValueError(f"Use a fresh output directory to split {table}")
        return staged.rename(output_dir / table)


def stage_partition(
    source: Path,
    directory: Path,
    *,
    max_shard_bytes: int = TARGET_PARTITION_SHARD_MAX_BYTES,
    use_dictionary: list[str] | None = None,
    layout: TableLayoutPolicy | None = None,
) -> list[Path]:
    """Turn a closed scratch file into ordered parts in a fresh staging directory.

    Keep small files byte-for-byte. For large files, group consecutive row groups by
    compressed size, then check actual bytes including indexes and footer. A single
    large group can be split without ever loading the whole partition.
    """
    if type(max_shard_bytes) is not int or not 0 < max_shard_bytes <= TARGET_PARTITION_SHARD_MAX_BYTES:
        raise ValueError("max_shard_bytes must be a positive integer at most 180 MiB")
    directory.mkdir()
    first = directory / "part-000000.parquet"
    if source.stat().st_size <= max_shard_bytes:
        return [source.replace(first)]

    parts: list[Path] = []
    with pq.ParquetFile(source) as parquet:
        metadata = parquet.metadata
        # Writers can attach checkpoints directly to the footer, outside ARROW:schema.
        custom = {k: v for k, v in (metadata.metadata or {}).items() if k != b"ARROW:schema"}

        def emit(start: int, stop: int, rows: pa.Table | None = None) -> None:
            path = directory / f"part-{len(parts):06d}.parquet"
            with GroupWriter(
                path, parquet.schema_arrow.remove_metadata(), compression="zstd", use_dictionary=use_dictionary, layout=layout
            ) as writer:
                if custom:
                    writer.add_key_value_metadata(custom)
                if rows is None:
                    for i in range(start, stop):
                        writer.write_table(parquet.read_row_group(i))
                else:
                    writer.write_table(rows)
            if path.stat().st_size <= max_shard_bytes:
                parts.append(path)
                return
            path.unlink()
            if stop - start > 1:
                middle = (start + stop) // 2
                emit(start, middle)
                emit(middle, stop)
                return
            if rows is None:
                rows = parquet.read_row_group(start)
            if rows.num_rows < 2:
                raise ValueError("Parquet row or footer exceeds max_shard_bytes")
            middle = rows.num_rows // 2
            emit(start, stop, rows.slice(0, middle))
            emit(start, stop, rows.slice(middle))

        if not metadata.num_rows:
            raise ValueError("Empty Parquet footer exceeds max_shard_bytes")
        start = size = 0
        for i in range(metadata.num_row_groups):
            group = metadata.row_group(i)
            compressed = sum(group.column(j).total_compressed_size for j in range(group.num_columns))
            if i > start and size + compressed + metadata.serialized_size > max_shard_bytes:
                emit(start, i)
                start, size = i, 0
            size += compressed
        emit(start, metadata.num_row_groups)
    source.unlink()
    return parts


def cap_partition(directory: Path, *, max_shard_bytes: int) -> dict[Path, list[Path]]:
    """Split oversized staged parts, numbering all siblings in their original order.

    Only use on private build outputs. A hard link here may share its bytes with a
    pinned input, so move names and write new files without modifying any inode.
    """
    members = sorted(directory.glob("*.parquet"))
    if all(path.stat().st_size <= max_shard_bytes for path in members):
        return {path: [path] for path in members}
    result = {}
    ordinal = 0
    with TemporaryDirectory(dir=directory.parent) as work:
        scratch = Path(work)
        for member in members:
            member.rename(scratch / member.name)
        for member in members:
            parts = stage_partition(scratch / member.name, scratch / member.stem, max_shard_bytes=max_shard_bytes)
            result[member] = [part.rename(directory / f"part-{i:06d}.parquet") for i, part in enumerate(parts, ordinal)]
            ordinal += len(parts)
    return result
