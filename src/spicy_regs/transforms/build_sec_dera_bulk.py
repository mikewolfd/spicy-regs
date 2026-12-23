"""Parquet table builders for SEC DERA bulk datasets (Form 3/4/5, 13F, N-CEN, Form D)."""

from __future__ import annotations

import json
from collections.abc import Iterable
from pathlib import Path
from typing import Any

import pyarrow as pa

from spicy_regs.parquet_rows import write_rows

FORM345_OWNERS = "sec_dera_form345_owners"
FORM13F_MANAGERS = "sec_dera_13f_managers"
NCEN_FUNDS = "sec_dera_ncen_funds"
FORMD_ISSUERS = "sec_dera_formd_issuers"

SCHEMAS: dict[str, pa.Schema] = {
    FORM345_OWNERS: pa.schema(
        [
            ("quarter", pa.string()),
            ("accession_number", pa.string()),
            ("filing_date", pa.string()),
            ("document_type", pa.string()),
            ("issuer_cik", pa.string()),
            ("issuer_name", pa.string()),
            ("issuer_trading_symbol", pa.string()),
            ("owner_cik", pa.string()),
            ("owner_name", pa.string()),
            ("is_director", pa.bool_()),
            ("is_officer", pa.bool_()),
            ("is_ten_percent_owner", pa.bool_()),
            ("is_other", pa.bool_()),
            ("officer_title", pa.string()),
            ("other_text", pa.string()),
            ("source_sha256", pa.string()),
            ("source_url", pa.string()),
            ("observed_at", pa.string()),
            ("source_locator_json", pa.string()),
        ]
    ),
    FORM13F_MANAGERS: pa.schema(
        [
            ("quarter", pa.string()),
            ("accession_number", pa.string()),
            ("filing_date", pa.string()),
            ("report_period", pa.string()),
            ("submission_type", pa.string()),
            ("filing_manager_cik", pa.string()),
            ("filing_manager_name", pa.string()),
            ("filing_manager_crd", pa.string()),
            ("filing_manager_file_number", pa.string()),
            ("other_manager_source", pa.string()),
            ("other_manager_cik", pa.string()),
            ("other_manager_name", pa.string()),
            ("other_manager_crd", pa.string()),
            ("other_manager_file_number", pa.string()),
            ("sequence_number", pa.string()),
            ("source_sha256", pa.string()),
            ("source_url", pa.string()),
            ("observed_at", pa.string()),
            ("source_locator_json", pa.string()),
        ]
    ),
    NCEN_FUNDS: pa.schema(
        [
            ("quarter", pa.string()),
            ("accession_number", pa.string()),
            ("filing_date", pa.string()),
            ("registrant_cik", pa.string()),
            ("registrant_name", pa.string()),
            ("registrant_lei", pa.string()),
            ("series_id", pa.string()),
            ("series_name", pa.string()),
            ("series_lei", pa.string()),
            ("service_provider_role", pa.string()),
            ("provider_name", pa.string()),
            ("provider_crd", pa.string()),
            ("provider_file_number", pa.string()),
            ("provider_lei", pa.string()),
            ("provider_cik", pa.string()),
            ("source_sha256", pa.string()),
            ("source_url", pa.string()),
            ("observed_at", pa.string()),
            ("source_locator_json", pa.string()),
        ]
    ),
    FORMD_ISSUERS: pa.schema(
        [
            ("quarter", pa.string()),
            ("accession_number", pa.string()),
            ("filing_date", pa.string()),
            ("issuer_cik", pa.string()),
            ("entity_name", pa.string()),
            ("previous_names_json", pa.string()),
            ("jurisdiction_of_inc", pa.string()),
            ("entity_type", pa.string()),
            ("year_of_inc", pa.string()),
            ("state_or_country", pa.string()),
            ("industry_group_type", pa.string()),
            ("is_primary_issuer", pa.bool_()),
            ("source_sha256", pa.string()),
            ("source_url", pa.string()),
            ("observed_at", pa.string()),
            ("source_locator_json", pa.string()),
        ]
    ),
}

DATASET_TO_TABLE: dict[str, str] = {
    "forms345": FORM345_OWNERS,
    "form13f": FORM13F_MANAGERS,
    "ncen": NCEN_FUNDS,
    "formd": FORMD_ISSUERS,
}


def _locator_json(dataset: str, quarter: str, archive_sha256: str, accession: str, row_number: int) -> str:
    return json.dumps(
        {
            "accession_number": accession,
            "archive_sha256": archive_sha256,
            "dataset": dataset,
            "quarter": quarter,
            "row": row_number,
        },
        sort_keys=True,
        separators=(",", ":"),
    )


def extract_quarter_rows(
    dataset: str,
    quarter: str,
    zip_path: Path,
    *,
    source_sha256: str,
    source_url: str,
    observed_at: str,
) -> list[dict[str, Any]]:
    """Stream one validated SEC DERA quarter ZIP into typed row dicts for its table."""
    from spicy_docs.sources.sec_dera_bulk import (
        canonical_quarter,
        iter_form13f_managers,
        iter_form345_owners,
        iter_formd_issuers,
        iter_ncen_service_providers,
    )

    q_norm = canonical_quarter(quarter)
    rows: list[dict[str, Any]] = []
    if dataset == "forms345":
        for rec in iter_form345_owners(zip_path):
            rows.append(
                {
                    "quarter": q_norm,
                    "accession_number": rec.accession_number,
                    "filing_date": rec.filing_date,
                    "document_type": rec.document_type,
                    "issuer_cik": rec.issuer_cik,
                    "issuer_name": rec.issuer_name,
                    "issuer_trading_symbol": rec.issuer_trading_symbol,
                    "owner_cik": rec.owner_cik,
                    "owner_name": rec.owner_name,
                    "is_director": rec.is_director,
                    "is_officer": rec.is_officer,
                    "is_ten_percent_owner": rec.is_ten_percent_owner,
                    "is_other": rec.is_other,
                    "officer_title": rec.officer_title,
                    "other_text": rec.other_text,
                    "source_sha256": source_sha256,
                    "source_url": source_url,
                    "observed_at": observed_at,
                    "source_locator_json": _locator_json(
                        dataset, q_norm, source_sha256, rec.accession_number, rec.row_number
                    ),
                }
            )
    elif dataset == "form13f":
        for rec in iter_form13f_managers(zip_path):
            rows.append(
                {
                    "quarter": q_norm,
                    "accession_number": rec.accession_number,
                    "filing_date": rec.filing_date,
                    "report_period": rec.report_period,
                    "submission_type": rec.submission_type,
                    "filing_manager_cik": rec.filing_manager_cik,
                    "filing_manager_name": rec.filing_manager_name,
                    "filing_manager_crd": rec.filing_manager_crd,
                    "filing_manager_file_number": rec.filing_manager_file_number,
                    "other_manager_source": rec.other_manager_source,
                    "other_manager_cik": rec.other_manager_cik,
                    "other_manager_name": rec.other_manager_name,
                    "other_manager_crd": rec.other_manager_crd,
                    "other_manager_file_number": rec.other_manager_file_number,
                    "sequence_number": rec.sequence_number,
                    "source_sha256": source_sha256,
                    "source_url": source_url,
                    "observed_at": observed_at,
                    "source_locator_json": _locator_json(
                        dataset, q_norm, source_sha256, rec.accession_number, rec.row_number
                    ),
                }
            )
    elif dataset == "ncen":
        for rec in iter_ncen_service_providers(zip_path):
            rows.append(
                {
                    "quarter": q_norm,
                    "accession_number": rec.accession_number,
                    "filing_date": rec.filing_date,
                    "registrant_cik": rec.registrant_cik,
                    "registrant_name": rec.registrant_name,
                    "registrant_lei": rec.registrant_lei,
                    "series_id": rec.series_id,
                    "series_name": rec.series_name,
                    "series_lei": rec.series_lei,
                    "service_provider_role": rec.service_provider_role,
                    "provider_name": rec.provider_name,
                    "provider_crd": rec.provider_crd,
                    "provider_file_number": rec.provider_file_number,
                    "provider_lei": rec.provider_lei,
                    "provider_cik": rec.provider_cik,
                    "source_sha256": source_sha256,
                    "source_url": source_url,
                    "observed_at": observed_at,
                    "source_locator_json": _locator_json(
                        dataset, q_norm, source_sha256, rec.accession_number, rec.row_number
                    ),
                }
            )
    elif dataset == "formd":
        for rec in iter_formd_issuers(zip_path):
            rows.append(
                {
                    "quarter": q_norm,
                    "accession_number": rec.accession_number,
                    "filing_date": rec.filing_date,
                    "issuer_cik": rec.issuer_cik,
                    "entity_name": rec.entity_name,
                    "previous_names_json": json.dumps(list(rec.previous_names), ensure_ascii=False),
                    "jurisdiction_of_inc": rec.jurisdiction_of_inc,
                    "entity_type": rec.entity_type,
                    "year_of_inc": rec.year_of_inc,
                    "state_or_country": rec.state_or_country,
                    "industry_group_type": rec.industry_group_type,
                    "is_primary_issuer": rec.is_primary_issuer,
                    "source_sha256": source_sha256,
                    "source_url": source_url,
                    "observed_at": observed_at,
                    "source_locator_json": _locator_json(
                        dataset, q_norm, source_sha256, rec.accession_number, rec.row_number
                    ),
                }
            )
    else:
        raise ValueError(f"Unsupported SEC DERA dataset: {dataset!r}")
    return rows


def write_dera_tables(
    rows_by_table: dict[str, Iterable[dict[str, Any]]],
    output_dir: Path,
) -> tuple[list[Path], dict[str, int]]:
    """Write all four SEC DERA Parquet tables deterministically."""
    out_root = Path(output_dir)
    out_root.mkdir(parents=True, exist_ok=True)
    written: list[Path] = []
    counts: dict[str, int] = {}
    for table_name, schema in SCHEMAS.items():
        rows = list(rows_by_table.get(table_name, ()))
        path = out_root / f"{table_name}.parquet"
        write_rows(rows, path, schema)
        written.append(path)
        counts[table_name] = len(rows)
    return written, counts
