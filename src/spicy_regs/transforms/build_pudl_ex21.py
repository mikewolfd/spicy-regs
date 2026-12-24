"""Typed Parquet transform for Catalyst PUDL SEC 10-K Exhibit 21 subsidiaries.

Enforces strict primary-column allowlisting (hard-quarantining all EIA/FERC
linkage columns), deterministic HTML/OCR garbage filtering with auditable
rejection receipts (``pudl_ex21_filter_stats.json``), and bounded filing-period
validity dates (never open-ended).
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

import pyarrow as pa

from spicy_regs.parquet_rows import write_rows

TABLE = "pudl_ex21_subsidiaries"
OUTPUT = f"{TABLE}.parquet"
STATS_FILENAME = "pudl_ex21_filter_stats.json"

SCHEMA = pa.schema(
    [
        ("filename_sec10k", pa.string()),
        ("report_date", pa.date32()),
        ("report_year", pa.int32()),
        ("valid_from", pa.date32()),
        ("valid_through", pa.date32()),
        ("validity_basis", pa.string()),
        ("parent_company_cik", pa.string()),
        ("parent_company_name", pa.string()),
        ("subsidiary_company_name", pa.string()),
        ("subsidiary_company_location", pa.string()),
        ("fraction_owned", pa.float64()),
        ("subsidiary_cik", pa.string()),
        ("source_locator_json", pa.string()),
    ]
)


def _json_str(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True)


def build_pudl_ex21(
    records: Iterable[Mapping[str, Any]],
    output_dir: Path,
    *,
    stats: Any | None = None,
) -> tuple[Path, Path | None]:
    """Write ``pudl_ex21_subsidiaries.parquet`` and optional ``pudl_ex21_filter_stats.json``."""
    from spicy_docs.sources.pudl_ex21 import is_forbidden_eia_ferc_column

    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    def rows():
        for rec in records:
            bad = [k for k in rec if is_forbidden_eia_ferc_column(str(k))]
            if bad:
                raise ValueError(f"Quarantined EIA/FERC column(s) leaked into PUDL Ex-21 row: {bad}")
            if rec.get("validity_basis") != "filing_period" or rec.get("valid_through") is None:
                raise ValueError("PUDL Ex-21 row must carry bounded filing_period valid_through date")
            yield {
                "filename_sec10k": rec.get("filename_sec10k"),
                "report_date": rec["report_date"],
                "report_year": int(rec["report_year"]),
                "valid_from": rec["valid_from"],
                "valid_through": rec["valid_through"],
                "validity_basis": "filing_period",
                "parent_company_cik": rec["parent_company_cik"],
                "parent_company_name": rec.get("parent_company_name"),
                "subsidiary_company_name": rec["subsidiary_company_name"],
                "subsidiary_company_location": rec.get("subsidiary_company_location"),
                "fraction_owned": rec.get("fraction_owned"),
                "subsidiary_cik": rec.get("subsidiary_cik"),
                "source_locator_json": _json_str(rec["source_locator"]),
            }

    out_path = write_rows(rows(), output_dir / OUTPUT, SCHEMA)
    stats_path = stats.write_json(output_dir / STATS_FILENAME) if stats is not None else None
    return out_path, stats_path


__all__ = [
    "OUTPUT",
    "SCHEMA",
    "STATS_FILENAME",
    "TABLE",
    "build_pudl_ex21",
]
