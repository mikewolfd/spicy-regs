"""Physical layout for Parquet tables read over HTTP ranges."""

import re
import warnings
from contextlib import contextmanager
from dataclasses import dataclass
from functools import lru_cache
from os import PathLike
from pathlib import Path
from uuid import uuid4

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

# Arrow bytes before compression. A single row is indivisible.
ROW_GROUP_BYTES = 32 * 1024**2
MAX_ROW_GROUP_BYTES = 64 * 1024**2
ROW_GROUP_ROWS = 128 * 1024
PAGE_BYTES = 256 * 1024
FOOTER_WARNING_BYTES = 14 * 1024**2
KEY_INDEX_META_KEY = b"spicy_regs.key_index.v1"


@dataclass(frozen=True)
class TableLayoutPolicy:
    """Physical settings for one published table. The shared byte cap still applies."""

    row_group_rows: int
    disable_dictionary: tuple[str, ...]
    omit_statistics: tuple[str, ...] = ()
    page_index: bool = True
    bound_dictionary: bool = False


# Plain encoding avoids loading a large dictionary for high-cardinality strings.
# On the two single-page scan keys, page indexes cost two extra HTTP reads per group.
_TABLE_LAYOUTS = {
    "cms_medicare_provider": TableLayoutPolicy(8_000, ("observation_id", "raw_row_json"), page_index=False),
    "hospital_cost_report_cells": TableLayoutPolicy(16_000, ("value_raw",), page_index=False),
    "documents": TableLayoutPolicy(8_000, ("source_sha256",), bound_dictionary=True),
    "federal_register": TableLayoutPolicy(8_000, ("abstract",)),
    "court_opinion_clusters": TableLayoutPolicy(
        50_000, ("case_name", "case_name_full", "absolute_url", "slug"),
        omit_statistics=(
            "case_name_full", "procedural_history", "attorneys.list.element", "posture", "syllabus",
            "headnotes", "disposition", "history", "other_dates", "cross_reference", "correction",
            "arguments", "headmatter", "judges", "absolute_url", "slug",
        ),
        bound_dictionary=True,
    ),
}


def table_layout(name: str) -> TableLayoutPolicy | None:
    return _TABLE_LAYOUTS.get(name)


# PyArrow 23 drops bounds over 4096 bytes. Its Python API exposes per-column
# statistics selection, not a configurable truncation length.
# Retain indexes for filter keys and omit min/max payloads for narrative and raw fields.
_PAYLOAD = re.compile(
    r"(?:^|_)(?:json|text|body|content|comment|description|abstract|summary|html|markdown|raw|blob|url|xml)(?:_|$)"
)
_METADATA_SUFFIXES = ("_date", "_at", "_status", "_scope", "_id", "_code", "_type", "_count", "_url")


def _leaf_paths(schema, *, statistics=False):
    def leaves(path, dtype, name):
        if pa.types.is_dictionary(dtype):
            yield from leaves(path, dtype.value_type, name)
        elif pa.types.is_struct(dtype):
            for child in dtype:
                yield from leaves(f"{path}.{child.name}", child.type, child.name)
        elif pa.types.is_list(dtype) or pa.types.is_large_list(dtype) or pa.types.is_fixed_size_list(dtype):
            yield from leaves(f"{path}.list.element", dtype.value_type, name)
        elif pa.types.is_map(dtype):
            yield from leaves(f"{path}.key_value.key", dtype.key_type, "key")
            yield from leaves(f"{path}.key_value.value", dtype.item_type, "value")
        elif not statistics:
            yield path
        elif pa.types.is_binary(dtype) or pa.types.is_large_binary(dtype):
            return
        elif pa.types.is_string(dtype) or pa.types.is_large_string(dtype):
            if name.endswith(_METADATA_SUFFIXES) or not _PAYLOAD.search(name):
                yield path
        else:
            yield path

    return [path for field in schema for path in leaves(field.name, field.type, field.name)]


def _statistics(schema):
    return _leaf_paths(schema, statistics=True)


def statistics_columns(schema, required=()):
    """Default statistics columns plus any explicitly required leaf paths (e.g. identity keys)."""
    cols = _statistics(schema)
    seen = set(cols)
    for name in required:
        if name not in seen:
            cols.append(name)
            seen.add(name)
    return cols


def _narrow_physical_width(dtype):
    if pa.types.is_integer(dtype) and dtype.bit_width < 32:
        return 4  # Parquet stores INT8 and INT16 as INT32.
    return 1 if pa.types.is_boolean(dtype) else 0


@lru_cache(maxsize=256)
def _needs_size_adjustment(dtype):
    return (
        pa.types.is_dictionary(dtype)
        or _narrow_physical_width(dtype)
        or any(_needs_size_adjustment(dtype.field(i).type) for i in range(dtype.num_fields))
    )


def _plain_size_adjustment(array):
    """Account for Parquet physical widths and dictionary values under plain encoding."""
    if isinstance(array, pa.ChunkedArray):
        return sum(_plain_size_adjustment(chunk) for chunk in array.chunks)
    if width := _narrow_physical_width(array.type):
        return max(0, width * len(array) - array.nbytes)
    if isinstance(array, pa.DictionaryArray):
        dtype = array.dictionary.type
        if (
            pa.types.is_string(dtype)
            or pa.types.is_large_string(dtype)
            or pa.types.is_binary(dtype)
            or pa.types.is_large_binary(dtype)
        ):
            lengths = pc.take(pc.call_function("binary_length", [array.dictionary]), array.indices)
            plain_bytes = (pc.call_function("sum", [lengths]).as_py() or 0) + 4 * len(array)
        else:
            plain_bytes = max(len(array) * _narrow_physical_width(dtype), array.dictionary_decode().nbytes)
        return max(0, plain_bytes - array.nbytes)
    if isinstance(array, pa.StructArray):
        return sum(
            _plain_size_adjustment(array.field(i))
            for i, field in enumerate(array.type)
            if _needs_size_adjustment(field.type)
        )
    if isinstance(array, pa.MapArray):
        first, last = array.offsets[0].as_py(), array.offsets[-1].as_py()
        return _plain_size_adjustment(array.values.slice(first, last - first))
    return _plain_size_adjustment(array.flatten())


def _group_bytes(table):
    return table.nbytes + sum(
        _plain_size_adjustment(table.column(i))
        for i, field in enumerate(table.schema)
        if _needs_size_adjustment(field.type)
    )


def row_group_slices(table, row_group_size=ROW_GROUP_ROWS, max_bytes=ROW_GROUP_BYTES):
    """Yield contiguous slices, checking actual slice bytes so skewed tails split too."""
    if row_group_size < 1 or max_bytes < 1:
        raise ValueError("row group limits must be positive")
    offset = 0
    while offset < table.num_rows:
        count = min(row_group_size, table.num_rows - offset)
        part = table.slice(offset, count)
        while count > 1 and (part_bytes := _group_bytes(part)) > max_bytes:
            count = max(1, count * max_bytes // part_bytes)
            part = table.slice(offset, count)
        yield part
        offset += count


class ParquetWriter(pq.ParquetWriter):
    """Preserve explicit write boundaries while splitting oversized inputs."""

    def __init__(self, where, schema, *, max_bytes=ROW_GROUP_BYTES, layout: TableLayoutPolicy | None = None, **options):
        if max_bytes < 1:
            raise ValueError("max_bytes must be positive")
        self._max_bytes = min(max_bytes, MAX_ROW_GROUP_BYTES)
        self._layout_rows = layout.row_group_rows if layout else ROW_GROUP_ROWS
        if layout:
            options.setdefault("use_dictionary", [p for p in _leaf_paths(schema) if p not in layout.disable_dictionary])
            if layout.bound_dictionary:
                # Leave room for the final batch before Arrow checks the dictionary size.
                options.setdefault("dictionary_pagesize_limit", 192 * 1024)
                options.setdefault("write_batch_size", 128)
        if "write_statistics" not in options:
            omitted = layout.omit_statistics if layout else ()
            options["write_statistics"] = [p for p in _statistics(schema) if p not in omitted]
        options.setdefault("write_page_index", layout.page_index if layout else True)
        super().__init__(where, schema, data_page_size=PAGE_BYTES, **options)

    def write_table(self, table, row_group_size=None):
        if row_group_size is not None and row_group_size < 1:
            raise ValueError("row_group_size must be positive")
        if not table.num_rows:
            super().write_table(table, row_group_size=row_group_size)
        for part in row_group_slices(table, min(row_group_size or self._layout_rows, ROW_GROUP_ROWS), self._max_bytes):
            super().write_table(part, row_group_size=part.num_rows)


class BufferedParquetWriter(ParquetWriter):
    """Pack small transformation batches into a physical group before encoding."""

    def __init__(self, where, schema, **options):
        super().__init__(where, schema, **options)
        self._parts = []
        self._rows = self._bytes = 0

    def _flush(self):
        if self._parts:
            table = pa.concat_tables(self._parts)
            super().write_table(table, row_group_size=table.num_rows)
            self._parts.clear()
            self._rows = self._bytes = 0

    def write_table(self, table, row_group_size=None):
        limit = min(self._layout_rows if row_group_size is None else row_group_size, ROW_GROUP_ROWS)
        if not table.schema.equals(self.schema):
            raise ValueError("Table schema does not match schema used to create file")
        for part in row_group_slices(table, limit, self._max_bytes):
            size = _group_bytes(part)
            if self._bytes + size > self._max_bytes or self._rows + part.num_rows > limit:
                self._flush()
            self._parts.append(part)
            self._rows += part.num_rows
            self._bytes += size

    def close(self):
        if self.is_open:
            try:
                self._flush()
            finally:
                super().close()


@contextmanager
def _destination(where):
    """Replace a local file after its footer closes. Stream sinks own their commit."""
    if not isinstance(where, (str, PathLike)):
        yield where
        return
    path = Path(where)
    staged = path.with_name(f".{path.name}.{uuid4().hex}.partial")
    try:
        yield staged
        with staged.open("rb") as file:
            file.seek(-8, 2)  # The last eight bytes hold the footer length and magic.
            footer_bytes = int.from_bytes(file.read(4), "little")
        if footer_bytes > FOOTER_WARNING_BYTES:
            warnings.warn(
                f"{path}: Parquet footer is {footer_bytes / 1024**2:.2f} MiB "
                f"(warning threshold {FOOTER_WARNING_BYTES / 1024**2:g} MiB)",
                stacklevel=2,
            )
        staged.replace(path)
    finally:
        staged.unlink(missing_ok=True)


def write_table(table, where, *, row_group_size=None, **options):
    with _destination(where) as staged, ParquetWriter(staged, table.schema, **options) as writer:
        writer.write_table(table, row_group_size=row_group_size)


def write_query(relation, path, *, metadata=None, row_group_size=None, max_bytes=ROW_GROUP_BYTES, layout=None):
    """Stream a DuckDB result through the indexed writer in result order.

    DuckDB Parquet exports store their custom keys directly in the footer.
    Keep that representation and avoid duplicating them in an Arrow schema key.
    """
    if row_group_size is None:
        row_group_size = layout.row_group_rows if layout else ROW_GROUP_ROWS
    with _destination(path) as staged, relation.to_arrow_reader(min(row_group_size, 1024)) as batches:
        with BufferedParquetWriter(
            staged, batches.schema, compression="zstd", compression_level=3, store_schema=False, max_bytes=max_bytes, layout=layout
        ) as writer:
            if metadata:
                writer.add_key_value_metadata(metadata)
            for batch in batches:
                writer.write_batch(batch, row_group_size=row_group_size)
