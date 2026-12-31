"""Bounded Arrow writes that replace the destination only on full consumption, and the VARCHAR cell rule."""

from collections.abc import Iterable
from itertools import islice
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa

from spicy_regs.parquet_layout import ROW_GROUP_BYTES, BufferedParquetWriter as ParquetWriter, TableLayoutPolicy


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
