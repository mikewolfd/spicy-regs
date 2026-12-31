"""Parquet table builders for SEC DERA bulk datasets (Form 3/4/5, 13F, N-CEN, Form D)."""

from __future__ import annotations

import json
import re
import shutil
from collections.abc import Generator, Iterable, Iterator, Mapping, Sequence
from contextlib import closing
from datetime import date
from functools import lru_cache
from pathlib import Path
from typing import Any, cast

import duckdb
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

SORT_KEYS: Mapping[str, tuple[str, ...]] = {
    FORM345_OWNERS: ("quarter", "accession_number", "owner_cik", "source_locator_json"),
    FORM13F_MANAGERS: ("quarter", "accession_number", "other_manager_source", "source_locator_json"),
    NCEN_FUNDS: ("quarter", "accession_number", "service_provider_role", "source_locator_json"),
    FORMD_ISSUERS: ("quarter", "accession_number", "issuer_cik", "source_locator_json"),
}


_MONTHS: dict[str, int] = {
    month: i for i, month in enumerate("JAN FEB MAR APR MAY JUN JUL AUG SEP OCT NOV DEC".split(), 1)
}


@lru_cache(maxsize=4096)
def _dera_date(raw: str | None) -> str | None:
    """Accept ISO dates and SEC's English month abbreviations regardless of host locale."""
    if not raw:
        return None
    text = raw.strip()
    try:
        if match := re.fullmatch(r"([0-9]{1,2})-([A-Za-z]{3})-([0-9]{4})", text):
            day, month, year = match.groups()
            return date(int(year), _MONTHS[month.upper()], int(day)).isoformat()
        # fromisoformat also accepts week dates, which can resolve to a different calendar year.
        if not re.fullmatch(r"[0-9]{4}(?:-[0-9]{2}-[0-9]{2}|[0-9]{4})", text):
            return None
        return date.fromisoformat(text).isoformat()
    except (KeyError, ValueError):
        return None


def _formd_year_placeholder(
    rows: Iterator[tuple[int, dict[str, str]]], row_number: int, accession: str
) -> str | None:
    """Recover a discarded four-digit placeholder for the locator, never for the year column."""
    for number, row in rows:
        if number < row_number:
            continue
        if number != row_number or row["ACCESSIONNUMBER"] != accession:
            break
        for key in ("YEAROFINC_VALUE_ENTERED", "YEAROFINC_STATUS", "YEAROFINC_TIMESPAN_CHOICE"):
            if re.fullmatch(r"[0-9]{4}", value := row.get(key, "")):
                return value
        return None
    raise ValueError(f"Form D issuer evidence does not match ISSUERS.tsv row {row_number}")


def iter_extract_quarter_rows(
    dataset: str,
    quarter: str,
    zip_path: Path,
    *,
    source_sha256: str,
    source_url: str,
    observed_at: str,
) -> Generator[dict[str, Any]]:
    """Stream one validated SEC DERA quarter ZIP into typed row dicts without buffering all rows."""
    from spicy_docs.sources.sec_dera_bulk import (
        canonical_quarter,
        iter_dera_tsv_rows,
        iter_form13f_managers,
        iter_form345_owners,
        iter_formd_issuers,
        iter_ncen_service_providers,
    )

    q_norm = canonical_quarter(quarter)

    def source_fields(record: Any, **details: str | None) -> dict[str, Any]:
        # Newer readers expose the original date separately. Keep changed values
        # in the locator, including any that cannot be parsed as calendar dates.
        raw = record.filing_date_raw
        filing_date = record.filing_date or _dera_date(raw)
        locator = {
            "accession_number": record.accession_number,
            "archive_sha256": source_sha256,
            "dataset": dataset,
            "quarter": q_norm,
            "row": record.row_number,
            **{key: value for key, value in details.items() if value},
        }
        if raw and raw != filing_date:
            locator["raw_filing_date"] = raw
        return {
            "quarter": q_norm,
            "accession_number": record.accession_number,
            "filing_date": filing_date,
            "source_sha256": source_sha256,
            "source_url": source_url,
            "observed_at": observed_at,
            "source_locator_json": json.dumps(locator, sort_keys=True, separators=(",", ":")),
        }

    if dataset == "forms345":
        for rec in iter_form345_owners(zip_path):
            yield {
                **source_fields(rec),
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
            }
    elif dataset == "form13f":
        for rec in iter_form13f_managers(zip_path):
            raw_period = rec.report_period_raw
            period = rec.report_period or _dera_date(raw_period)
            yield {
                **source_fields(rec, raw_report_period=raw_period if raw_period != period else None),
                "report_period": period,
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
            }
    elif dataset == "ncen":
        for rec in iter_ncen_service_providers(zip_path):
            yield {
                **source_fields(rec),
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
            }
    elif dataset == "formd":
        # Advance one lazy evidence stream only when the reader returns neither year nor status.
        # Match source row numbers because the typed reader skips invalid issuers.
        # The reader returns a generator but annotates it as an Iterator.
        with closing(cast(Generator, iter_dera_tsv_rows(zip_path, dataset, "ISSUERS.tsv"))) as issuer_rows:
            for rec in iter_formd_issuers(zip_path):
                status = rec.year_of_inc_status
                if not rec.year_of_inc and not status:
                    status = _formd_year_placeholder(issuer_rows, rec.row_number, rec.accession_number)
                yield {
                    **source_fields(rec, year_of_inc_status=status),
                    "issuer_cik": rec.issuer_cik,
                    "entity_name": rec.entity_name,
                    "previous_names_json": json.dumps(list(rec.previous_names), ensure_ascii=False),
                    "jurisdiction_of_inc": rec.jurisdiction_of_inc,
                    "entity_type": rec.entity_type,
                    "year_of_inc": rec.year_of_inc,
                    "state_or_country": rec.state_or_country,
                    "industry_group_type": rec.industry_group_type,
                    "is_primary_issuer": rec.is_primary_issuer,
                }
    else:
        raise ValueError(f"Unsupported SEC DERA dataset: {dataset!r}")


def extract_quarter_rows(
    dataset: str,
    quarter: str,
    zip_path: Path,
    *,
    source_sha256: str,
    source_url: str,
    observed_at: str,
) -> list[dict[str, Any]]:
    """Materialize one validated SEC DERA quarter ZIP into typed row dicts."""
    return list(
        iter_extract_quarter_rows(
            dataset,
            quarter,
            zip_path,
            source_sha256=source_sha256,
            source_url=source_url,
            observed_at=observed_at,
        )
    )


def write_quarter_shard(
    dataset: str,
    quarter: str,
    zip_path: Path,
    shard_path: Path,
    *,
    source_sha256: str,
    source_url: str,
    observed_at: str,
    batch_size: int = 2_000,
) -> int:
    """Stream one quarter ZIP directly into a bounded Parquet shard and return its row count."""
    table_name = DATASET_TO_TABLE[dataset]
    schema = SCHEMAS[table_name]
    shard_path.parent.mkdir(parents=True, exist_ok=True)
    count = 0

    def _counting_rows() -> Iterator[dict[str, Any]]:
        nonlocal count
        for row in iter_extract_quarter_rows(
            dataset,
            quarter,
            zip_path,
            source_sha256=source_sha256,
            source_url=source_url,
            observed_at=observed_at,
        ):
            count += 1
            yield row

    write_rows(_counting_rows(), shard_path, schema, batch_size=batch_size)
    return count


def merge_and_sort_dera_shards(
    shards_by_table: Mapping[str, Sequence[Path]],
    output_dir: Path,
    *,
    scratch_dir: Path | None = None,
    batch_size: int = 2_000,
) -> tuple[list[Path], dict[str, int]]:
    """Merge per-quarter Parquet shards into deterministically sorted final Parquet tables using bounded DuckDB."""
    out_root = Path(output_dir)
    out_root.mkdir(parents=True, exist_ok=True)
    duck_tmp = (scratch_dir or (out_root / ".duckdb-tmp")).resolve()
    duck_tmp.mkdir(parents=True, exist_ok=True)

    written: list[Path] = []
    counts: dict[str, int] = {}
    con = duckdb.connect(":memory:")
    try:
        con.execute("SET memory_limit = '2GB'")
        con.execute("SET threads = 3")
        con.execute("SET preserve_insertion_order = false")
        quoted_tmp = str(duck_tmp).replace("'", "''")
        con.execute(f"SET temp_directory = '{quoted_tmp}'")

        for table_name, schema in SCHEMAS.items():
            dest = out_root / f"{table_name}.parquet"
            shard_paths = [Path(p) for p in shards_by_table.get(table_name, ()) if Path(p).is_file()]
            if not shard_paths:
                write_rows((), dest, schema, batch_size=batch_size)
                written.append(dest)
                counts[table_name] = 0
                continue

            order_cols = ", ".join(f'"{c}" NULLS LAST' for c in SORT_KEYS[table_name])
            path_literals = ", ".join("'" + str(p).replace("'", "''") + "'" for p in sorted(shard_paths))
            cursor = con.execute(f"SELECT * FROM read_parquet([{path_literals}]) ORDER BY {order_cols}")
            reader = cursor.to_arrow_reader(batch_size=batch_size)
            row_count = 0

            def _iter_sorted_rows() -> Iterator[dict[str, Any]]:
                nonlocal row_count
                for batch in reader:
                    for item in batch.to_pylist():
                        row_count += 1
                        yield item

            write_rows(_iter_sorted_rows(), dest, schema, batch_size=batch_size)
            written.append(dest)
            counts[table_name] = row_count
    finally:
        con.close()
        shutil.rmtree(duck_tmp, ignore_errors=True)
    return written, counts


def write_dera_tables(
    rows_by_table: dict[str, Iterable[dict[str, Any]]],
    output_dir: Path,
) -> tuple[list[Path], dict[str, int]]:
    """Write all four SEC DERA Parquet tables sorted deterministically."""
    out_root = Path(output_dir)
    out_root.mkdir(parents=True, exist_ok=True)
    written: list[Path] = []
    counts: dict[str, int] = {}
    for table_name, schema in SCHEMAS.items():
        keys = SORT_KEYS[table_name]
        rows = sorted(
            list(rows_by_table.get(table_name, ())),
            key=lambda r: tuple("" if r.get(k) is None else str(r.get(k)) for k in keys),
        )
        path = out_root / f"{table_name}.parquet"
        write_rows(rows, path, schema)
        written.append(path)
        counts[table_name] = len(rows)
    return written, counts
