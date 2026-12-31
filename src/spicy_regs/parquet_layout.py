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
DEFAULT_DICTIONARY_PAGESIZE_LIMIT = 48 * 1024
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
    "sam_opportunity_observations": TableLayoutPolicy(
        16_000,
        (
            "native_id", "source_url", "source_locator_json", "unqualified_text_fields_json", "raw_fields_json",
            "record_content_sha256", "title_raw", "solicitation_number", "description_raw", "source_link",
            "additional_info_link", "source_ordinal", "source_line_start", "source_line_end",
        ),
        bound_dictionary=True,
    ),
    "executive_order_observations": TableLayoutPolicy(
        8_000,
        (
            "title", "disposition_notes", "executive_order_notes", "metadata_field_states_json", "body_text",
            "body_url", "body_sha256", "text_sha256", "text_cleanup_json", "body_result_json",
            "offered_renditions_json", "metadata_locator_json", "raw_metadata_json", "source_sha256",
        ),
        bound_dictionary=True,
    ),
    "cms_medicare_provider": TableLayoutPolicy(8_000, ("observation_id", "raw_row_json"), page_index=False),
    "hospital_cost_report_cells": TableLayoutPolicy(16_000, ("value_raw",), page_index=False),
    # A company's page reads its rows straight from this file, one small row group at a time.
    "sec_filings": TableLayoutPolicy(
        4_000,
        ("accession", "acceptance_datetime_raw", "filing_url", "primary_document_url", "raw_row_json", "source_pointer"),
        page_index=False,
    ),
    "sec_insider_trades": TableLayoutPolicy(4_000, ("trade_number", "filing_url"), page_index=False),
    "documents": TableLayoutPolicy(
        8_000,
        (
            "source_sha256",
            "text_content",
            "title",
            "reason_withdrawn",
            "file_url",
            "attachments.list.element.url",
            "attachment_records.list.element.title",
            "attachment_records.list.element.file_formats.list.element.url",
            "pdf_extraction_results_json",
        ),
        bound_dictionary=True,
    ),
    "federal_register": TableLayoutPolicy(
        8_000,
        ("abstract", "title", "html_url", "pdf_url", "body_html_url", "document_number", "docket_ids.list.element"),
        bound_dictionary=True,
    ),
    "court_opinion_clusters": TableLayoutPolicy(
        50_000,
        (
            "case_name", "case_name_full", "absolute_url", "slug",
            "procedural_history", "attorneys.list.element", "posture", "syllabus",
            "headnotes", "summary", "disposition", "history", "other_dates",
            "cross_reference", "correction", "arguments", "headmatter", "judges",
        ),
        omit_statistics=(
            "case_name_full", "procedural_history", "attorneys.list.element", "posture", "syllabus",
            "headnotes", "disposition", "history", "other_dates", "cross_reference", "correction",
            "arguments", "headmatter", "judges", "absolute_url", "slug",
        ),
        bound_dictionary=True,
    ),
    # Scorecard tables repeat low-cardinality edition, snapshot, member, and legislative keys across
    # tens of thousands of rows; bounded dictionaries prevent 70x-84x ZSTD plain-page expansion.
    "scorecard_members": TableLayoutPolicy(50_000, ("notes_text", "source_path"), bound_dictionary=True),
    "scorecard_items": TableLayoutPolicy(
        50_000, ("title", "source_path", "references.list.element.source_path"), bound_dictionary=True
    ),
    "scorecard_metric_items": TableLayoutPolicy(50_000, ("source_path", "contribution_rule_text"), bound_dictionary=True),
    "scorecard_member_ratings": TableLayoutPolicy(50_000, ("notes_text", "source_path"), bound_dictionary=True),
    "scorecard_member_item_results": TableLayoutPolicy(50_000, ("result_id", "source_path"), bound_dictionary=True),
    "scorecard_member_links": TableLayoutPolicy(
        50_000, ("candidates_json", "correction_evidence_json", "source_path"), bound_dictionary=True
    ),
    "scorecard_item_links": TableLayoutPolicy(50_000, ("candidates_json", "source_path"), bound_dictionary=True),
    "scorecard_action_comparisons": TableLayoutPolicy(50_000, ("result_id", "source_path"), bound_dictionary=True),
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

# Schema-guided default dictionary selection for streaming writers without a TableLayoutPolicy.
# Exclude prose/payloads, high-cardinality identifiers/hashes/URLs/paths/names/timestamps, and
# non-dictionary-friendly types so readers never pull multi-hundred-KiB dictionary pages per row group.
_DICT_LOW_CARD_SUFFIXES = (
    "_status",
    "_scope",
    "_type",
    "_code",
    "_kind",
    "_level",
    "_flag",
    "_role",
    "_category",
    "_count",
    "_year",
    "_month",
    "_quarter",
    "_period",
    "_frequency",
    "_chamber",
    "_state",
    "_country",
    "_jurisdiction",
    "_source",
    "_method",
    "_rule",
)
_DICT_PAYLOAD = re.compile(
    r"(?:^|_)(?:json|text|body|content|comment|description|abstract|summary|html|markdown|raw|blob|"
    r"url|uri|xml|narrative|snippet|notes|note|payload|heading|"
    r"syllabus|headnotes|headmatter|procedural_history|posture|disposition|arguments|cross_reference|correction)(?:_|$)"
)
_DICT_HIGH_CARD = re.compile(
    r"(?:^|_)(?:id|ids|uuid|guid|hash|sha1|sha256|sha512|md5|digest|etag|checksum|"
    r"url|urls|uri|uris|href|link|links|path|paths|xpath|filepath|filename|locator|slug|key|keys|ref|refs|token|"
    r"title|titles|name|names|email|emails|phone|phones|fax|address|address1|address2|street|"
    r"uei|duns|ein|ssn|tin|npi|cik|document_number|docket_number|tracking_nbr|petition_nbr|"
    r"timestamp|dt_(?:posted|created|updated|modified|filed|received)|"
    r"modify_date|date_created|date_modified|last_modified)(?:_|$)|_at(?:_utc|_iso)?$"
)


def _iter_leaves(schema):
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
        else:
            yield path, dtype, name

    for field in schema:
        yield from leaves(field.name, field.type, field.name)


def _is_non_dictionary_type(dtype) -> bool:
    return (
        pa.types.is_floating(dtype)
        or pa.types.is_decimal(dtype)
        or pa.types.is_binary(dtype)
        or pa.types.is_large_binary(dtype)
        or pa.types.is_fixed_size_binary(dtype)
        or pa.types.is_binary_view(dtype)
        or pa.types.is_boolean(dtype)
        or pa.types.is_null(dtype)
    )


def _use_default_dictionary(dtype, name: str) -> bool:
    if _is_non_dictionary_type(dtype):
        return False
    low = name.lower()
    if _DICT_HIGH_CARD.search(low) and not low.endswith(_DICT_LOW_CARD_SUFFIXES):
        return False
    if _DICT_PAYLOAD.search(low) and not low.endswith((*_DICT_LOW_CARD_SUFFIXES, "_date")):
        return False
    return True


def _default_dictionary_columns(schema) -> list[str]:
    """Select Parquet leaf paths suited for dictionary encoding on streaming writers."""
    return [path for path, dtype, name in _iter_leaves(schema) if _use_default_dictionary(dtype, name)]


def _leaf_paths(schema, *, statistics=False):
    if not statistics:
        return [path for path, _, _ in _iter_leaves(schema)]
    paths = []
    for path, dtype, name in _iter_leaves(schema):
        if pa.types.is_binary(dtype) or pa.types.is_large_binary(dtype) or pa.types.is_binary_view(dtype):
            continue
        if pa.types.is_string(dtype) or pa.types.is_large_string(dtype) or pa.types.is_string_view(dtype):
            if name.endswith(_METADATA_SUFFIXES) or not _PAYLOAD.search(name):
                paths.append(path)
        else:
            paths.append(path)
    return paths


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

    def __init__(self, where, schema, *, max_bytes=ROW_GROUP_BYTES, layout: TableLayoutPolicy | None = None,
                 before_row_group=None, **options):
        self._before_row_group = before_row_group
        if max_bytes < 1:
            raise ValueError("max_bytes must be positive")
        self._max_bytes = min(max_bytes, MAX_ROW_GROUP_BYTES)
        self._layout_rows = layout.row_group_rows if layout else ROW_GROUP_ROWS
        if "use_dictionary" in options:
            ud = options["use_dictionary"]
            if ud is None:
                del options["use_dictionary"]
            elif isinstance(ud, (str, bytes, bytearray)):
                raise TypeError("use_dictionary must be a bool or sequence of column paths, not str or bytes")
        if "use_dictionary" not in options:
            if layout:
                options["use_dictionary"] = [
                    # A table-specific policy must not re-enable the generic URL dictionary.
                    p for p in _leaf_paths(schema) if p != "url" and p not in layout.disable_dictionary
                ]
            else:
                default_dict = _default_dictionary_columns(schema)
                options["use_dictionary"] = default_dict
                if default_dict:
                    # Check the 48 KiB limit every 128 rows so wide unexcluded strings cannot
                    # accumulate a multi-hundred-KiB dictionary before the first check.
                    options.setdefault("dictionary_pagesize_limit", DEFAULT_DICTIONARY_PAGESIZE_LIMIT)
                    options.setdefault("write_batch_size", 128)
        ud = options.get("use_dictionary")
        dict_enabled = ud if isinstance(ud, bool) else bool(ud)
        if layout and layout.bound_dictionary and dict_enabled:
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
            if self._before_row_group is not None:
                self._before_row_group(self, part.num_rows)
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
        if row_group_size is not None and row_group_size < 1:
            raise ValueError("row_group_size must be positive")
        limit = min(self._layout_rows if row_group_size is None else row_group_size, ROW_GROUP_ROWS)
        if not table.schema.equals(self.schema):
            raise ValueError("Table schema does not match schema used to create file")
        for part in row_group_slices(table, limit, self._max_bytes):
            offset = 0
            while offset < part.num_rows:
                remaining = part.slice(offset, part.num_rows - offset)
                size = _group_bytes(remaining)
                if self._parts and (self._bytes + size > self._max_bytes or self._rows + remaining.num_rows > limit):
                    room_rows = limit - self._rows
                    room_bytes = self._max_bytes - self._bytes
                    if room_rows <= 0 or room_bytes <= 0:
                        self._flush()
                        continue
                    take = min(room_rows, remaining.num_rows)
                    head = remaining.slice(0, take)
                    head_bytes = _group_bytes(head)
                    while take > 1 and head_bytes > room_bytes:
                        take = max(1, take * room_bytes // head_bytes)
                        head = remaining.slice(0, take)
                        head_bytes = _group_bytes(head)
                    if take == 1 and head_bytes > room_bytes:
                        self._flush()
                        continue
                    self._parts.append(head)
                    self._rows += head.num_rows
                    self._bytes += head_bytes
                    offset += take
                    self._flush()
                    continue
                self._parts.append(remaining)
                self._rows += remaining.num_rows
                self._bytes += size
                offset += remaining.num_rows
                if self._rows >= limit or self._bytes >= self._max_bytes:
                    self._flush()

    def write_batch(self, batch: pa.RecordBatch, row_group_size: int | None = None) -> None:
        """Route RecordBatch writes through ``write_table`` so small batches coalesce into coarse row groups."""
        if row_group_size is not None and row_group_size < 1:
            raise ValueError("row_group_size must be positive")
        self.write_table(pa.Table.from_batches([batch], schema=batch.schema), row_group_size=row_group_size)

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
