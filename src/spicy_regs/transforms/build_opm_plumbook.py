"""Build deterministic Parquet table for OPM Plum Book political appointees.

Fail-closed transform enforcing that ONLY occupied political-appointee positions
(``PAS``, ``PA``, ``NA``, ``SC``) enter ``opm_plum_positions.parquet`` — career
civil-service ``CA`` and vacant seats are refused.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

import pyarrow as pa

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
        ("publication_date", pa.string()),
        ("source_format", pa.string()),
        ("source_locator_json", pa.string()),
    ]
)
SCHEMAS = {TABLE: SCHEMA}


def _json_str(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def build_opm_plumbook(records: Iterable[Mapping[str, Any]], output_dir: Path) -> Path:
    """Write occupied political-appointee OPM Plum Book rows to ``opm_plum_positions.parquet``."""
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
                "publication_date": pub_date,
                "source_format": str(rec.get("source_format") or "opm_spa_csv"),
                "source_locator_json": locator_json,
            }
        )

    out_dir = Path(output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    return write_rows(sorted(rows, key=lambda r: r["position_record_id"]), out_dir / OUTPUT, SCHEMA)
