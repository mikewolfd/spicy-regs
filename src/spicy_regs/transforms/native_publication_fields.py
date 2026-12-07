"""Locate exact scalar values in native and legacy publication fields."""

from __future__ import annotations

import json
import re
from collections import Counter
from collections.abc import Iterable, Iterator, Mapping
from typing import Any, cast

import pyarrow as pa


# Exact native aliases from older publication layouts. Ordinary field paths
# retain the spelling used in the Parquet file actually read.
LEGACY_LISTS: dict[str, tuple[str, ...]] = {
    name: (name + "_json",)
    for name in (
        "action_recorded_votes",
        "amendments",
        "attachment_records",
        "cfr_references",
        "documents",
        "legal_authority",
        "legal_deadlines",
        "lobbying_activities",
        "meeting_documents",
        "proceedings",
        "related_bills",
        "related_docs",
        "related_materials",
        "restatements",
        "sections",
        "timetable",
        "titles",
        "topics",
        "videos",
        "witnesses",
    )
}
LEGACY_LISTS["title_history"] = ("title_history_json", "titles_json")
SERIALIZED_FIELDS = frozenset((*LEGACY_LISTS, "source_observation_json"))
FIELD_STEP = re.compile(r"\[\]|[^.\[\]]+")
FCC_NONCOMMENT_ROLES = frozenset(
    """
AMENDMENT|APPEAL|APPLICATION|APPLICATION FOR REVIEW|BRIEF|COMPLAINT|COMPLIANCE FILING|COMPLIANCE GUIDE|
JOINT STATEMENT|MEMORANDUM OPINION AND ORDER|NOTICE OF EXPARTE|NOTICE OF PROPOSED RULEMAKING|ORDER|PETITION|
PETITION FOR DECLARATORY RULING|PETITION FOR RECONSIDERATION|PETITION FOR REVIEW|PETITION FOR RULEMAKING|
PETITION FOR WAIVER|PROPOSED RULEMAKING|PUBLIC DRAFT|PUBLIC NOTICE|REPORT|REPORT AND ORDER|REQUEST|
REQUEST FOR EXTENSION OF TIME|RULEMAKING|STATEMENT|STATEMENT FOR THE RECORD|TESTIMONY|WAIVER
""".replace("\n", "").split("|")
)


def _has_field_path(field_type: pa.DataType, steps: tuple[str, ...]) -> bool:
    for step in steps:
        if step == "[]" and (
            pa.types.is_list(field_type)
            or pa.types.is_large_list(field_type)
            or pa.types.is_fixed_size_list(field_type)
        ):
            field_type = field_type.value_type
        elif pa.types.is_struct(field_type) and field_type.get_field_index(step) >= 0:
            field_type = field_type.field(step).type
        else:
            return False
    return pa.types.is_string(field_type) or pa.types.is_large_string(field_type)


def field_columns(schema: pa.Schema, fields: Iterable[str]) -> dict[str, tuple[str, ...]]:
    available = set(schema.names)
    found = {}
    for declared in fields:
        root, *steps = FIELD_STEP.findall(declared)
        column = next((name for name in (root, *LEGACY_LISTS.get(root, ())) if name in available), None)
        if column is None:
            continue
        field_type = schema.field(column).type
        if _has_field_path(field_type, tuple(steps)) or (
            steps and root in SERIALIZED_FIELDS and pa.types.is_string(field_type)
        ):
            found[declared] = (column, *steps)
    return found


def field_values(
    row: Mapping[str, Any],
    column: str,
    steps: tuple[str, ...],
    counters: Counter,
) -> Iterator[tuple[str, str, Mapping[str, Any] | None]]:
    cell = row.get(column)
    if steps and isinstance(cell, str):
        try:
            cell = json.loads(cell)
        except ValueError:
            counters["unsupported_values"] += 1
            return
    yield from _walk_field(cell, steps, column, None, counters)


def _walk_field(
    cell: Any,
    steps: tuple[str, ...],
    path: str,
    container: Mapping[str, Any] | None,
    counters: Counter,
) -> Iterator[tuple[str, str, Mapping[str, Any] | None]]:
    if cell is None:
        return
    if not steps:
        if isinstance(cell, str):
            if cell.strip():
                yield path, cell, container
        else:
            counters["unsupported_values"] += 1
        return
    head, tail = steps[0], steps[1:]
    if head == "[]" and isinstance(cell, list):
        for index, item in enumerate(cell):
            yield from _walk_field(item, tail, f"{path}[{index}]", container, counters)
    elif head != "[]" and isinstance(cell, Mapping):
        fields = cast(Mapping[str, Any], cell)
        yield from _walk_field(fields.get(head), tail, f"{path}.{head}", fields, counters)
    else:
        counters["unsupported_values"] += 1
