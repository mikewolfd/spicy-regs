"""Build deterministic Parquet tables for USAC E-Rate Service Providers and Billed Entities.

Enforces leading-zero-preserving 10-digit TEXT ``fcc_frn`` (``pa.string()``, NEVER
``int64``) and refuses ``"0000000000"`` or non-10-digit values in ``fcc_frn``.
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

import pyarrow as pa

from spicy_regs.parquet_rows import write_rows

PROVIDERS_TABLE = "usac_erate_service_providers"
ENTITIES_TABLE = "usac_erate_billed_entities"

PROVIDERS_SCHEMA = pa.schema(
    [
        ("spin", pa.string()),
        ("service_provider_name", pa.string()),
        ("dba_name", pa.string()),
        ("fcc_frn", pa.string()),
        ("frn_status", pa.string()),
        ("city", pa.string()),
        ("state", pa.string()),
        ("zip5", pa.string()),
        ("status_raw", pa.string()),
        ("source_locator_json", pa.string()),
    ]
)

ENTITIES_SCHEMA = pa.schema(
    [
        ("ben", pa.string()),
        ("billed_entity_name", pa.string()),
        ("entity_type", pa.string()),
        ("fcc_frn", pa.string()),
        ("frn_status", pa.string()),
        ("city", pa.string()),
        ("state", pa.string()),
        ("zip5", pa.string()),
        ("status_raw", pa.string()),
        ("source_locator_json", pa.string()),
    ]
)

SCHEMAS = {
    PROVIDERS_TABLE: PROVIDERS_SCHEMA,
    ENTITIES_TABLE: ENTITIES_SCHEMA,
}


def _json_str(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _validate_frn_text(value: object) -> str | None:
    from spicy_docs.sources.usac_erate import FCC_FRN_RE

    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError(f"fcc_frn must be a leading-zero-preserving str or None, got {type(value).__name__}")
    if FCC_FRN_RE.fullmatch(value) is None or value == "0000000000":
        raise ValueError(f"Invalid 10-digit fcc_frn value: {value!r}")
    return value


def build_usac_erate(
    service_provider_records: Iterable[Mapping[str, Any]],
    billed_entity_records: Iterable[Mapping[str, Any]],
    output_dir: Path,
) -> tuple[Path, Path]:
    """Write USAC E-Rate service providers (SPIN) and billed entities (BEN) with strict TEXT FRNs."""
    prov_rows: list[dict[str, Any]] = []
    seen_spins: set[str] = set()
    for rec in service_provider_records:
        spin = str(rec["native_id"]).strip()
        if not spin or spin in seen_spins:
            raise ValueError(f"Missing or duplicate USAC SPIN: {spin!r}")
        seen_spins.add(spin)
        frn = _validate_frn_text(rec.get("fcc_frn"))
        prov_rows.append(
            {
                "spin": spin,
                "service_provider_name": str(rec["organization_name"]),
                "dba_name": rec.get("dba_name"),
                "fcc_frn": frn,
                "frn_status": str(rec.get("frn_status") or ("exact_10_digit" if frn else "absent")),
                "city": rec.get("city"),
                "state": rec.get("state"),
                "zip5": rec.get("zip5"),
                "status_raw": rec.get("status_raw"),
                "source_locator_json": _json_str(rec.get("source_locator") or {}),
            }
        )

    ben_rows: list[dict[str, Any]] = []
    seen_bens: set[str] = set()
    for rec in billed_entity_records:
        ben = str(rec["native_id"]).strip()
        if not ben or ben in seen_bens:
            raise ValueError(f"Missing or duplicate USAC BEN: {ben!r}")
        seen_bens.add(ben)
        frn = _validate_frn_text(rec.get("fcc_frn"))
        ben_rows.append(
            {
                "ben": ben,
                "billed_entity_name": str(rec["organization_name"]),
                "entity_type": str(rec.get("entity_type") or "school_or_library"),
                "fcc_frn": frn,
                "frn_status": str(rec.get("frn_status") or ("exact_10_digit" if frn else "absent")),
                "city": rec.get("city"),
                "state": rec.get("state"),
                "zip5": rec.get("zip5"),
                "status_raw": rec.get("status_raw"),
                "source_locator_json": _json_str(rec.get("source_locator") or {}),
            }
        )

    out_dir = Path(output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    p_path = write_rows(
        sorted(prov_rows, key=lambda r: r["spin"]), out_dir / f"{PROVIDERS_TABLE}.parquet", PROVIDERS_SCHEMA
    )
    e_path = write_rows(
        sorted(ben_rows, key=lambda r: r["ben"]), out_dir / f"{ENTITIES_TABLE}.parquet", ENTITIES_SCHEMA
    )
    return p_path, e_path
