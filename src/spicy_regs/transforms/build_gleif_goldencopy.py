"""Typed Parquet builders for GLEIF Golden Copy (LEI2, RR-CDF, REPEX) and 5 crosswalks.

Enforces Kill #6 composite ``gleif_ra_entity`` formatting (``<ra_code>|<jurisdiction>|<native_id>``),
keeps ``RELATIONSHIP_PERIOD`` distinct from ``ACCOUNTING_PERIOD`` and ``DOCUMENT_FILING_PERIOD``,
marks ``gleif_reporting_exceptions`` strictly ``is_audit_only=True``, keeps ``gleif_crosswalk_isin``
as a security-to-LEI reference table, and records ``license_tier`` on ``gleif_crosswalk_oc``.
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

import pyarrow as pa

from spicy_regs.parquet_rows import write_rows

TABLE_LEI_ENTITIES = "gleif_lei_entities"
TABLE_RELATIONSHIPS = "gleif_relationships"
TABLE_REPORTING_EXCEPTIONS = "gleif_reporting_exceptions"
TABLE_CROSSWALK_BIC = "gleif_crosswalk_bic"
TABLE_CROSSWALK_ISIN = "gleif_crosswalk_isin"
TABLE_CROSSWALK_MIC = "gleif_crosswalk_mic"
TABLE_CROSSWALK_OC = "gleif_crosswalk_oc"
TABLE_CROSSWALK_GEM = "gleif_crosswalk_gem"

LEI_ENTITIES_SCHEMA = pa.schema(
    [
        ("lei", pa.string()),
        ("legal_name", pa.string()),
        ("legal_jurisdiction", pa.string()),
        ("hq_country", pa.string()),
        ("hq_region", pa.string()),
        ("hq_city", pa.string()),
        ("entity_category", pa.string()),
        ("entity_status", pa.string()),
        ("registration_status", pa.string()),
        ("registration_authority_id", pa.string()),
        ("registration_authority_entity_id", pa.string()),
        ("gleif_ra_entity", pa.string()),
        ("validation_sources", pa.string()),
        ("validation_authority_id", pa.string()),
        ("validation_authority_entity_id", pa.string()),
        ("initial_registration_date", pa.string()),
        ("last_update_date", pa.string()),
        ("is_fund", pa.bool_()),
        ("snapshot_date", pa.date32()),
        ("source_locator_json", pa.string()),
    ]
)

RELATIONSHIPS_SCHEMA = pa.schema(
    [
        ("child_lei", pa.string()),
        ("child_node_type", pa.string()),
        ("parent_lei", pa.string()),
        ("parent_node_type", pa.string()),
        ("relationship_type", pa.string()),
        ("relationship_status", pa.string()),
        ("registration_status", pa.string()),
        ("validation_sources", pa.string()),
        ("validation_documents", pa.string()),
        ("validation_reference", pa.string()),
        ("relationship_period_start", pa.string()),
        ("relationship_period_end", pa.string()),
        ("accounting_period_start", pa.string()),
        ("accounting_period_end", pa.string()),
        ("document_filing_period_start", pa.string()),
        ("document_filing_period_end", pa.string()),
        ("initial_registration_date", pa.string()),
        ("last_update_date", pa.string()),
        ("managing_lou", pa.string()),
        ("snapshot_date", pa.date32()),
        ("source_locator_json", pa.string()),
    ]
)

REPORTING_EXCEPTIONS_SCHEMA = pa.schema(
    [
        ("lei", pa.string()),
        ("exception_category", pa.string()),
        ("reasons_json", pa.string()),
        ("references_json", pa.string()),
        ("is_audit_only", pa.bool_()),
        ("snapshot_date", pa.date32()),
        ("source_locator_json", pa.string()),
    ]
)

CROSSWALK_BIC_SCHEMA = pa.schema(
    [
        ("bic", pa.string()),
        ("lei", pa.string()),
        ("snapshot_date", pa.date32()),
        ("source_locator_json", pa.string()),
    ]
)

CROSSWALK_ISIN_SCHEMA = pa.schema(
    [
        ("isin", pa.string()),
        ("lei", pa.string()),
        ("security_mapping_only", pa.bool_()),
        ("snapshot_date", pa.date32()),
        ("source_locator_json", pa.string()),
    ]
)

CROSSWALK_MIC_SCHEMA = pa.schema(
    [
        ("mic", pa.string()),
        ("lei", pa.string()),
        ("snapshot_date", pa.date32()),
        ("source_locator_json", pa.string()),
    ]
)

CROSSWALK_OC_SCHEMA = pa.schema(
    [
        ("oc_jurisdiction_code", pa.string()),
        ("oc_company_number", pa.string()),
        ("oc_id", pa.string()),
        ("lei", pa.string()),
        ("license_tier", pa.string()),
        ("snapshot_date", pa.date32()),
        ("source_locator_json", pa.string()),
    ]
)

CROSSWALK_GEM_SCHEMA = pa.schema(
    [
        ("gem_id", pa.string()),
        ("lei", pa.string()),
        ("snapshot_date", pa.date32()),
        ("source_locator_json", pa.string()),
    ]
)

SCHEMAS: Mapping[str, pa.Schema] = {
    TABLE_LEI_ENTITIES: LEI_ENTITIES_SCHEMA,
    TABLE_RELATIONSHIPS: RELATIONSHIPS_SCHEMA,
    TABLE_REPORTING_EXCEPTIONS: REPORTING_EXCEPTIONS_SCHEMA,
    TABLE_CROSSWALK_BIC: CROSSWALK_BIC_SCHEMA,
    TABLE_CROSSWALK_ISIN: CROSSWALK_ISIN_SCHEMA,
    TABLE_CROSSWALK_MIC: CROSSWALK_MIC_SCHEMA,
    TABLE_CROSSWALK_OC: CROSSWALK_OC_SCHEMA,
    TABLE_CROSSWALK_GEM: CROSSWALK_GEM_SCHEMA,
}

CROSSWALK_TABLE_BY_KIND: Mapping[str, str] = {
    "bic-lei": TABLE_CROSSWALK_BIC,
    "isin-lei": TABLE_CROSSWALK_ISIN,
    "mic-lei": TABLE_CROSSWALK_MIC,
    "oc-lei": TABLE_CROSSWALK_OC,
    "gem-lei": TABLE_CROSSWALK_GEM,
}


def _json_str(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True)


def _clean_null_sentinel(value: Any) -> Any:
    """Convert literal ``'NULL'`` sentinel strings (any case/surrounding whitespace) to ``None``."""
    if isinstance(value, str) and value.strip().upper() == "NULL":
        return None
    return value


def _clean_gleif_ra_entity(
    value: Any,
    ra_code: Any,
    jurisdiction: Any,
    ra_entity_id: Any,
) -> Any:
    """Drop composite ``gleif_ra_entity`` keys if any component or pipe segment is a literal ``'NULL'`` sentinel."""
    if ra_code is None or jurisdiction is None or ra_entity_id is None:
        return None
    cleaned = _clean_null_sentinel(value)
    if isinstance(cleaned, str) and any(part.strip().upper() == "NULL" for part in cleaned.split("|")):
        return None
    return cleaned


def build_lei_entities(
    records: Iterable[Mapping[str, Any]],
    output_dir: Path,
    *,
    snapshot_date: date,
) -> Path:
    """Write ``gleif_lei_entities.parquet`` with composite ``gleif_ra_entity`` keys."""
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    def rows():
        for rec in records:
            legal_jurisdiction = _clean_null_sentinel(rec.get("legal_jurisdiction"))
            ra_code = _clean_null_sentinel(rec.get("registration_authority_id"))
            ra_entity_id = _clean_null_sentinel(rec.get("registration_authority_entity_id"))
            yield {
                "lei": rec["lei"],
                "legal_name": _clean_null_sentinel(rec["legal_name"]),
                "legal_jurisdiction": legal_jurisdiction,
                "hq_country": _clean_null_sentinel(rec.get("hq_country")),
                "hq_region": _clean_null_sentinel(rec.get("hq_region")),
                "hq_city": _clean_null_sentinel(rec.get("hq_city")),
                "entity_category": _clean_null_sentinel(rec.get("entity_category")),
                "entity_status": _clean_null_sentinel(rec.get("entity_status")),
                "registration_status": _clean_null_sentinel(rec.get("registration_status")),
                "registration_authority_id": ra_code,
                "registration_authority_entity_id": ra_entity_id,
                "gleif_ra_entity": _clean_gleif_ra_entity(
                    rec.get("gleif_ra_entity"),
                    ra_code,
                    legal_jurisdiction,
                    ra_entity_id,
                ),
                "validation_sources": _clean_null_sentinel(rec.get("validation_sources")),
                "validation_authority_id": _clean_null_sentinel(rec.get("validation_authority_id")),
                "validation_authority_entity_id": _clean_null_sentinel(rec.get("validation_authority_entity_id")),
                "initial_registration_date": _clean_null_sentinel(rec.get("initial_registration_date")),
                "last_update_date": _clean_null_sentinel(rec.get("last_update_date")),
                "is_fund": bool(rec.get("is_fund", False)),
                "snapshot_date": snapshot_date,
                "source_locator_json": _json_str(rec["source_locator"]),
            }

    return write_rows(rows(), output_dir / f"{TABLE_LEI_ENTITIES}.parquet", LEI_ENTITIES_SCHEMA)


def build_relationships(
    records: Iterable[Mapping[str, Any]],
    output_dir: Path,
    *,
    snapshot_date: date,
    entities_path: Path,
) -> Path:
    """Keep non-self relationships whose parent appears in the same entity snapshot."""
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    def rows():
        for rec in records:
            yield {
                "child_lei": rec["child_lei"],
                "child_node_type": rec["child_node_type"],
                "parent_lei": rec["parent_lei"],
                "parent_node_type": rec["parent_node_type"],
                "relationship_type": rec["relationship_type"],
                "relationship_status": _clean_null_sentinel(rec["relationship_status"]),
                "registration_status": _clean_null_sentinel(rec["registration_status"]),
                "validation_sources": _clean_null_sentinel(rec.get("validation_sources")),
                "validation_documents": _clean_null_sentinel(rec.get("validation_documents")),
                "validation_reference": _clean_null_sentinel(rec.get("validation_reference")),
                "relationship_period_start": _clean_null_sentinel(rec.get("relationship_period_start")),
                "relationship_period_end": _clean_null_sentinel(rec.get("relationship_period_end")),
                "accounting_period_start": _clean_null_sentinel(rec.get("accounting_period_start")),
                "accounting_period_end": _clean_null_sentinel(rec.get("accounting_period_end")),
                "document_filing_period_start": _clean_null_sentinel(rec.get("document_filing_period_start")),
                "document_filing_period_end": _clean_null_sentinel(rec.get("document_filing_period_end")),
                "initial_registration_date": _clean_null_sentinel(rec.get("initial_registration_date")),
                "last_update_date": _clean_null_sentinel(rec.get("last_update_date")),
                "managing_lou": _clean_null_sentinel(rec.get("managing_lou")),
                "snapshot_date": snapshot_date,
                "source_locator_json": _json_str(rec["source_locator"]),
            }

    import duckdb

    from spicy_regs.transforms.government_source_shapes import write_duckdb_native

    # A semi join checks membership without multiplying rows for a repeated LEI.
    with TemporaryDirectory(dir=output_dir) as scratch, duckdb.connect() as con:
        source = write_rows(rows(), Path(scratch) / "relationships.parquet", RELATIONSHIPS_SCHEMA)
        con.read_parquet(str(source)).create_view("relationships")
        con.read_parquet(str(entities_path)).create_view("entities")
        return write_duckdb_native(con, """
            SELECT r.* FROM relationships r SEMI JOIN entities e ON e.lei = r.parent_lei
            WHERE r.child_lei <> r.parent_lei
        """, output_dir / f"{TABLE_RELATIONSHIPS}.parquet", RELATIONSHIPS_SCHEMA)


def build_reporting_exceptions(
    records: Iterable[Mapping[str, Any]],
    output_dir: Path,
    *,
    snapshot_date: date,
) -> Path:
    """Write read-only audit table ``gleif_reporting_exceptions.parquet`` (never parent edges)."""
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    def rows():
        for rec in records:
            if rec.get("audit_only") is not True:
                raise ValueError("Reporting exception record must carry audit_only=True")
            yield {
                "lei": rec["lei"],
                "exception_category": rec["exception_category"],
                "reasons_json": _json_str(list(rec.get("reasons") or ())),
                "references_json": _json_str(list(rec.get("references") or ())),
                "is_audit_only": True,
                "snapshot_date": snapshot_date,
                "source_locator_json": _json_str(rec["source_locator"]),
            }

    return write_rows(
        rows(),
        output_dir / f"{TABLE_REPORTING_EXCEPTIONS}.parquet",
        REPORTING_EXCEPTIONS_SCHEMA,
    )


def build_crosswalk(
    kind: str,
    records: Iterable[Mapping[str, Any]],
    output_dir: Path,
    *,
    snapshot_date: date,
) -> Path:
    """Write one of the five official GLEIF crosswalk Parquet tables."""
    if kind not in CROSSWALK_TABLE_BY_KIND:
        raise ValueError(f"Unsupported crosswalk kind {kind!r}")
    table_name = CROSSWALK_TABLE_BY_KIND[kind]
    schema = SCHEMAS[table_name]
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    def rows():
        for rec in records:
            loc_json = _json_str(rec["source_locator"])
            if kind == "bic-lei":
                yield {
                    "bic": rec["bic"],
                    "lei": rec["lei"],
                    "snapshot_date": snapshot_date,
                    "source_locator_json": loc_json,
                }
            elif kind == "isin-lei":
                yield {
                    "isin": rec["isin"],
                    "lei": rec["lei"],
                    "security_mapping_only": True,
                    "snapshot_date": snapshot_date,
                    "source_locator_json": loc_json,
                }
            elif kind == "mic-lei":
                yield {
                    "mic": rec["mic"],
                    "lei": rec["lei"],
                    "snapshot_date": snapshot_date,
                    "source_locator_json": loc_json,
                }
            elif kind == "oc-lei":
                yield {
                    "oc_jurisdiction_code": rec.get("oc_jurisdiction_code"),
                    "oc_company_number": rec.get("oc_company_number"),
                    "oc_id": rec["oc_id"],
                    "lei": rec["lei"],
                    "license_tier": rec.get("license_tier") or "odbl_restricted",
                    "snapshot_date": snapshot_date,
                    "source_locator_json": loc_json,
                }
            elif kind == "gem-lei":
                yield {
                    "gem_id": rec["gem_id"],
                    "lei": rec["lei"],
                    "snapshot_date": snapshot_date,
                    "source_locator_json": loc_json,
                }

    return write_rows(rows(), output_dir / f"{table_name}.parquet", schema)


__all__ = [
    "CROSSWALK_BIC_SCHEMA",
    "CROSSWALK_GEM_SCHEMA",
    "CROSSWALK_ISIN_SCHEMA",
    "CROSSWALK_MIC_SCHEMA",
    "CROSSWALK_OC_SCHEMA",
    "CROSSWALK_TABLE_BY_KIND",
    "LEI_ENTITIES_SCHEMA",
    "RELATIONSHIPS_SCHEMA",
    "REPORTING_EXCEPTIONS_SCHEMA",
    "SCHEMAS",
    "TABLE_CROSSWALK_BIC",
    "TABLE_CROSSWALK_GEM",
    "TABLE_CROSSWALK_ISIN",
    "TABLE_CROSSWALK_MIC",
    "TABLE_CROSSWALK_OC",
    "TABLE_LEI_ENTITIES",
    "TABLE_RELATIONSHIPS",
    "TABLE_REPORTING_EXCEPTIONS",
    "build_crosswalk",
    "build_lei_entities",
    "build_relationships",
    "build_reporting_exceptions",
]
