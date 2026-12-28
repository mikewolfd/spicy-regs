"""Build deterministic Parquet table for OPM Plum Book political appointees.

Fail-closed transform enforcing that ONLY occupied political-appointee positions
(``PAS``, ``PA``, ``NA``, ``SC``) enter ``opm_plum_positions.parquet`` — career
civil-service ``CA`` and vacant seats are refused.
"""

from __future__ import annotations

import csv
import hashlib
import io
import json
import re
from collections.abc import Iterable, Mapping
from datetime import datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from spicy_regs.parquet_rows import write_rows

TABLE = "opm_plum_positions"
OUTPUT = f"{TABLE}.parquet"

SCHEMA = pa.schema(
    [
        ("position_record_id", pa.string()),
        ("agency_name", pa.string()),
        ("organization_name", pa.string()),
        ("position_title", pa.string()),
        ("incumbent_name", pa.string()),
        ("appointment_type", pa.string()),
        ("is_senior_publishable", pa.bool_()),
        ("pay_plan", pa.string()),
        ("level_or_grade", pa.string()),
        ("tenure", pa.string()),
        ("location", pa.string()),
        ("incumbent_start_date", pa.string()),
        ("expiration_date", pa.string()),
        ("position_status", pa.string()),
        ("vacate_date", pa.string()),
        ("publication_date", pa.string()),
        ("source_format", pa.string()),
        ("source_locator_json", pa.string()),
    ]
)
SCHEMAS = {TABLE: SCHEMA}


def _json_str(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def with_departures(records: Iterable[Mapping[str, Any]], body: bytes, source_format: str) -> list[dict[str, Any]]:
    """Add OPM's position status and vacate date, which the spicy_docs reader leaves out, from the same source row."""
    if source_format == "opm_spa_csv":
        source = list(csv.DictReader(io.StringIO(body.decode("utf-8-sig")), strict=True))
    elif source_format == "opm_spa_json":
        decoded = json.loads(body)
        source = decoded if isinstance(decoded, list) else (
            decoded.get("positions") or decoded.get("records") or decoded.get("data"))
    else:
        return [dict(record) for record in records]  # The printed book gives neither field.
    result = []
    for record in records:
        ordinal = record["source_locator"]["ordinal"]
        row = {re.sub(r"[^a-z0-9]+", "_", str(name).lower()).strip("_"): value for name, value in source[ordinal].items()}
        status, vacated = (" ".join(str(row.get(name) or "").split()) or None for name in ("position_status", "vacate_date"))
        result.append({**record, "position_status": status, "vacate_date": _iso_date(vacated, ordinal)})
    return result


def _iso_date(value: str | None, ordinal: int) -> str | None:
    if value is None:
        return None
    for form in ("%Y-%m-%d", "%m/%d/%Y", "%Y/%m/%d"):
        try:
            return datetime.strptime(value[:10], form).date().isoformat()
        except ValueError:
            continue
    # Left blank, an unread date would show someone who left as still in office.
    raise ValueError(f"OPM Plum row {ordinal} has an unreadable vacate date: {value!r}")


def published_ids(table: Path) -> dict[tuple[str, int], str]:
    """Each published row's identifier, by its original file's digest and its place in that file."""
    ids = {}
    for row in pq.read_table(table, columns=["position_record_id", "source_locator_json"]).to_pylist():
        locator = json.loads(row["source_locator_json"])
        ids[locator["response_sha256"], locator["ordinal"]] = row["position_record_id"]
    return ids


def build_opm_plumbook(
    records: Iterable[Mapping[str, Any]], output_dir: Path, *, keep_ids: Mapping[tuple[str, int], str] | None = None
) -> Path:
    """Write political-appointee OPM Plum Book rows to ``opm_plum_positions.parquet``.

    ``keep_ids`` (:func:`published_ids`) keeps the identifiers of a table built from the same original. The rows must
    be exactly the published ones: a missing or an added row is refused.
    """
    from spicy_docs.sources.opm_plumbook import (
        POLITICAL_APPOINTMENT_TYPES,
        SENIOR_PUBLISHABLE_APPOINTMENT_TYPES,
        is_vacant_incumbent,
    )

    rows: list[dict[str, Any]] = []
    seen: set[str] = set()

    for rec in records:
        appt = str(rec.get("appointment_type") or "").strip().upper()
        if appt not in POLITICAL_APPOINTMENT_TYPES:
            raise ValueError(f"OPM Plum transform refuses non-political appointment_type: {appt!r}")
        incumbent = rec.get("incumbent_name")
        if is_vacant_incumbent(incumbent):
            raise ValueError(f"OPM Plum transform refuses vacant incumbent: {incumbent!r}")
        agency = str(rec["agency_name"]).strip()
        title = str(rec["position_title"]).strip()
        pub_date = str(rec["publication_date"]).strip()
        locator_json = _json_str(rec.get("source_locator") or {})

        rec_id = (
            "plum-"
            + hashlib.sha256(
                _json_str(
                    [pub_date, agency, rec.get("organization_name"), title, incumbent, appt, locator_json]
                ).encode()
            ).hexdigest()[:16]
        )
        if keep_ids is not None:
            place = (rec["source_locator"]["response_sha256"], rec["source_locator"]["ordinal"])
            if place not in keep_ids:
                raise ValueError(f"OPM Plum row {place[1]} is not in the published table")
            rec_id = keep_ids[place]
        if rec_id in seen:
            continue
        seen.add(rec_id)

        rows.append(
            {
                "position_record_id": rec_id,
                "agency_name": agency,
                "organization_name": rec.get("organization_name"),
                "position_title": title,
                "incumbent_name": str(incumbent).strip(),
                "appointment_type": appt,
                "is_senior_publishable": appt in SENIOR_PUBLISHABLE_APPOINTMENT_TYPES,
                "pay_plan": rec.get("pay_plan"),
                "level_or_grade": rec.get("level_or_grade"),
                "tenure": rec.get("tenure"),
                "location": rec.get("location"),
                "incumbent_start_date": rec.get("incumbent_start_date"),
                "expiration_date": rec.get("expiration_date"),
                "position_status": rec.get("position_status"),
                "vacate_date": rec.get("vacate_date"),
                "publication_date": pub_date,
                "source_format": str(rec.get("source_format") or "opm_spa_csv"),
                "source_locator_json": locator_json,
            }
        )

    if keep_ids is not None and len(rows) != len(keep_ids):
        raise ValueError(f"OPM Plum build has {len(rows)} rows; the published table has {len(keep_ids)}")
    out_dir = Path(output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    return write_rows(sorted(rows, key=lambda r: r["position_record_id"]), out_dir / OUTPUT, SCHEMA)
