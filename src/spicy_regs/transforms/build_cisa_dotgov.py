"""Build deterministic Parquet table for CISA GetGov (.gov) domain registry snapshots."""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

import pyarrow as pa

from spicy_regs.parquet_rows import write_rows

TABLE = "cisa_dotgov_domains"
OUTPUT = f"{TABLE}.parquet"

SCHEMA = pa.schema(
    [
        ("domain_name", pa.string()),
        ("domain_status", pa.string()),
        ("domain_type_raw", pa.string()),
        ("domain_type_group", pa.string()),
        ("agency", pa.string()),
        ("organization_name", pa.string()),
        ("city", pa.string()),
        ("state", pa.string()),
        ("has_security_contact_email", pa.bool_()),
        ("observed_at", pa.string()),
        ("source_locator_json", pa.string()),
    ]
)
SCHEMAS = {TABLE: SCHEMA}


def _json_str(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def build_cisa_dotgov(records: Iterable[Mapping[str, Any]], output_dir: Path) -> Path:
    """Write validated CISA .gov domain rows to ``cisa_dotgov_domains.parquet`` (zero email PII)."""
    from spicy_docs.sources.cisa_dotgov import DOTGOV_DOMAIN_RE

    def _rows():
        seen: set[str] = set()
        for rec in records:
            if "security_contact_email" in rec and rec["security_contact_email"]:
                raise ValueError("CISA .gov transform refuses security_contact_email PII in input record")
            domain = rec.get("domain_name")
            if not isinstance(domain, str) or DOTGOV_DOMAIN_RE.fullmatch(domain) is None:
                raise ValueError(f"Invalid canonical .gov domain in transform input: {domain!r}")
            if domain in seen:
                raise ValueError(f"Duplicate canonical .gov domain in transform input: {domain!r}")
            seen.add(domain)
            locator = rec.get("source_locator") or {}
            yield {
                "domain_name": domain,
                "domain_status": str(rec.get("domain_status") or "exact"),
                "domain_type_raw": str(rec.get("domain_type_raw") or ""),
                "domain_type_group": str(rec.get("domain_type_group") or ""),
                "agency": rec.get("agency"),
                "organization_name": rec.get("organization_name"),
                "city": rec.get("city"),
                "state": rec.get("state"),
                "has_security_contact_email": bool(rec.get("has_security_contact_email")),
                "observed_at": str(locator.get("observed_at") or rec.get("observed_at") or ""),
                "source_locator_json": _json_str(locator),
            }

    out_dir = Path(output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    return write_rows(_rows(), out_dir / OUTPUT, SCHEMA)
