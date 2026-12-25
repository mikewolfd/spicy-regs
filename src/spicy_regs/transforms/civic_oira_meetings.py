"""Compare a saved Civic meetings snapshot with the fork and retained RegInfo originals.

The bridge omits source_sha256. A match proves the supplied XML and agency directory
reproduce both files. Only separate upstream evidence can establish when those inputs
were last checked.
"""

from __future__ import annotations

from collections import defaultdict, deque
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from hashlib import sha256
from importlib import import_module
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from spicy_regs.transforms.build_oira import MEETING_COLUMNS, MEETING_SCHEMA, _shape_meeting

_REPORT_LIST = "XMLReportList.html"
_BRIDGE_COLUMNS = tuple(name for name in MEETING_COLUMNS if name != "source_sha256")


@dataclass(frozen=True)
class SourceCheck:
    """Evidence from a single upstream run. The caller must authenticate its origin."""

    run_id: str
    scheduled_monday: date
    checked_at: datetime
    success: bool
    original_sha256: Mapping[str, str]
    bridge_sha256: str


def _freshness(
    monday: date, check: SourceCheck | None, originals: dict[str, str], bridge_sha256: str
) -> tuple[str, str]:
    if monday.weekday() != 0:
        raise ValueError("Expected a Monday for the upstream schedule")
    if check is None:
        return "unknown", "No upstream source check supplied"
    if not check.run_id.strip() or check.success is not True:
        return "failed", "No successful run identified"
    start = datetime.combine(monday, time(20, 45), tzinfo=UTC)
    if (
        check.scheduled_monday != monday
        or check.checked_at.utcoffset() is None
        or not start <= check.checked_at < start + timedelta(weeks=1)
        or check.checked_at > datetime.now(UTC)
    ):
        return "failed", "Source check outside the requested week"
    if {k: v.removeprefix("sha256:") for k, v in check.original_sha256.items()} != originals:
        return "failed", "Source check does not cover these exact originals"
    if check.bridge_sha256.removeprefix("sha256:") != bridge_sha256:
        return "failed", "Source check covers a different Parquet file"
    return "verified", "Supplied run evidence matches the scheduled week, inputs and output"


def _read(path: Path, digest: str, label: str) -> bytes:
    try:
        data = path.read_bytes()
    except OSError as exc:
        raise ValueError(f"Cannot read {label} at {path}") from exc
    if sha256(data).hexdigest() != digest.removeprefix("sha256:"):
        raise ValueError(f"{label} checksum mismatch at {path}")
    return data


def _replay(
    originals: Sequence[Mapping[str, str]],
) -> tuple[list[tuple[int, dict]], dict[str, str], dict[str, int]]:
    from spicy_docs.sources.oira import list_report_files, parse_agency_list, parse_meetings_xml

    files = {}
    for entry in originals:
        name = entry["file"]
        if name in files:
            raise ValueError(f"Multiple originals for {name}")
        files[name] = entry

    digests = {}

    def read(name: str) -> bytes:
        if name not in files:
            raise ValueError(f"Missing original for {name}")
        entry = files[name]
        digests[name] = entry["sha256"].removeprefix("sha256:")
        return _read(Path(entry["path"]), entry["sha256"], name)

    index = list_report_files(read(_REPORT_LIST))
    agencies = parse_agency_list(read(index.agency_list))
    rows = []
    counts = {}
    for name in index.meeting_files:
        counts[name] = 0
        records = parse_meetings_xml(read(name), source_file=name)
        for ordinal, doc in enumerate(records, start=1):
            # The published transform filters rows without a RIN, then sorts.
            if doc.get("rin"):
                rows.append((ordinal, _shape_meeting(doc, agencies)))
                counts[name] += 1
    if not rows:
        raise ValueError("No meeting rows with a RIN in the listed originals")
    return rows, digests, counts


def _compare_counts(
    counts: Mapping[str, int], prior_counts: Mapping[str, int] | None
) -> tuple[str, dict[str, dict[str, int | None]]]:
    if not prior_counts:
        return "unknown", {}
    losses = {}
    for name, prior in prior_counts.items():
        if type(prior) is not int or prior < 0:
            raise ValueError(f"Invalid prior meeting count for {name}")
        current = counts.get(name)
        if current is None or current < prior:
            losses[name] = {"prior": prior, "current": current}
    if counts.keys() - prior_counts.keys():
        return "unknown", losses
    return ("decreased" if losses else "no_decrease"), losses


def _match(path: Path, digest: str, label: str, columns: tuple[str, ...], rows: list[tuple[int, dict]]) -> list[int]:
    """Pair equal occurrences in file order. Identical copies are interchangeable."""
    table = pq.ParquetFile(pa.BufferReader(_read(path, digest, label))).read()
    if sorted(table.column_names) != sorted(columns) or any(t != pa.string() for t in table.schema.types):
        raise ValueError(f"Unexpected {label} meeting schema")
    if table.num_rows != len(rows):
        raise ValueError(f"{label} has {table.num_rows} meetings, expected {len(rows)}")
    positions = defaultdict(deque)
    for position, record in enumerate(table.to_pylist(), start=1):
        positions[tuple(record[name] for name in columns)].append(position)
    matched = []
    for ordinal, row in rows:
        copies = positions[tuple(row[name] for name in columns)]
        if not copies:
            raise ValueError(f"{label} has no matching occurrence for {row['source_file']} row {ordinal}")
        matched.append(copies.popleft())
    return matched


def verify_meetings(
    bridge: Path,
    baseline: Path,
    originals: Sequence[Mapping[str, str]],
    *,
    bridge_sha256: str,
    baseline_sha256: str,
    expected_monday: date,
    source_check: SourceCheck | None = None,
    prior_counts: Mapping[str, int] | None = None,
) -> dict[str, Any]:
    """Verify two local Parquets against a retained manifest of file, path and sha256.

    Row numbers are one-based in each file. Structural mismatches raise ValueError.
    Search keys can repeat, so they never determine which XML occurrences survive.

    Pass source_row_counts from a previously accepted run to flag losses after
    the RIN filter. A missing file has current=None, a listed empty file has 0.
    With no prior counts the check is unknown. Stable counts cannot establish
    completeness, freshness or whether collection can stop.
    """
    from spicy_regs.ddk_bridge import SEARCH_SOURCES_BY_ID

    try:
        decode_member_key = import_module("ddk.serenedb_policy").decode_member_key
    except ImportError as exc:
        raise ImportError(
            "Meeting comparisons require the optional ddk-bridge group. Run uv with --group ddk-bridge."
        ) from exc

    rows, digests, counts = _replay(originals)
    count_check, losses = _compare_counts(counts, prior_counts)
    bridge_rows = _match(bridge, bridge_sha256, "bridge", _BRIDGE_COLUMNS, rows)
    baseline_rows = _match(baseline, baseline_sha256, "baseline", MEETING_COLUMNS, rows)

    mapping = SEARCH_SOURCES_BY_ID["oira_meetings"]
    if mapping.key_encoding != "at" or mapping.source_url_field != "url":
        raise ValueError("Unexpected OIRA meeting search mapping")
    fields: list[tuple[str, str | None]] = [(name, "string") for name in mapping.key_fields]
    nullable_fields = {name for name in mapping.key_fields if MEETING_SCHEMA.field(name).nullable}
    occurrences = []
    for (ordinal, row), candidate, published in zip(rows, bridge_rows, baseline_rows, strict=True):
        parts = {name: row[name] for name in mapping.key_fields}
        key = "@".join(value or "" for value in parts.values())
        if decode_member_key(key, fields, mapping.key_encoding, nullable_fields=nullable_fields) != parts:
            raise ValueError(f"Cannot decode search key for {row['source_file']} row {ordinal}")
        occurrences.append(
            {
                "source_file": row["source_file"],
                "source_sha256": row["source_sha256"],
                "xml_row": ordinal,
                "bridge_row": candidate,
                "baseline_row": published,
                "search_key": key,
                "url": row["url"],
            }
        )

    bridge_sha256 = bridge_sha256.removeprefix("sha256:")
    status, reason = _freshness(expected_monday, source_check, digests, bridge_sha256)
    return {
        "structural_match": True,
        "freshness": status,
        "freshness_reason": reason,
        "expected_monday": expected_monday.isoformat(),
        "run_id": source_check.run_id if source_check else None,
        "checked_at": source_check.checked_at.isoformat() if source_check else None,
        "original_sha256": digests,
        "bridge_sha256": bridge_sha256,
        "baseline_sha256": baseline_sha256.removeprefix("sha256:"),
        "row_count": len(rows),
        "source_row_counts": counts,
        "prior_count_check": count_check,
        "prior_count_losses": losses,
        "distinct_search_keys": len({item["search_key"] for item in occurrences}),
        "missing_meeting_ids": sum(row["meeting_id"] is None for _, row in rows),
        "urls_present": sum(item["url"] is not None for item in occurrences),
        "occurrences": occurrences,
    }
