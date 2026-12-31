"""Streaming IRS Form 8871/8872 (Section 527) transformation into typed Parquet tables.

Streams ``PolOrgsFullData.zip`` via ``spicy_docs.sources.irs_527.iter_archive_records``
without loading the full archive or decoded text into memory, preserving literal
date strings, amount strings, and parsed typed columns. Public rows
withhold personal contact details.
"""

from __future__ import annotations

from datetime import date
from decimal import Decimal, InvalidOperation, localcontext
import json
from pathlib import Path
import re
from tempfile import TemporaryDirectory
from typing import BinaryIO

import pyarrow as pa

from spicy_regs.parquet_layout import ParquetWriter
from spicy_regs.transforms.public_contacts import clean_public_narrative, clean_public_tokens

TRANSMISSIONS = "irs527_transmissions"
FORM8871 = "irs527_form8871"
FORM8872 = "irs527_form8872"
DIRECTORS = "irs527_directors"
RELATED_ENTITIES = "irs527_related_entities"
EAINS = "irs527_eains"
CONTRIBUTIONS = "irs527_contributions"
EXPENDITURES = "irs527_expenditures"

_PROVENANCE_FIELDS = [
    ("line_number", pa.int64()),
    ("source_sha256", pa.string()),
    ("source_url", pa.string()),
    ("observed_at", pa.string()),
]

_MONEY = pa.decimal128(38, 2)
_DECIMAL_TEXT = re.compile(r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)\Z")


def _str_fields(*names: str) -> list[tuple[str, pa.DataType]]:
    return [(name, pa.string()) for name in names]


TRANSMISSIONS_SCHEMA = pa.schema([
    *_str_fields("transmission_date_raw", "transmission_time_raw", "file_id_modifier"),
    ("transmission_date", pa.date32()),
    ("transmission_date_status", pa.string()),
    ("footer_transmission_date_raw", pa.string()),
    ("footer_transmission_time_raw", pa.string()),
    ("footer_record_count", pa.int64()),
    ("observed_data_records", pa.int64()),
    ("malformed_row_count", pa.int64()),
    ("source_sha256", pa.string()),
    ("source_url", pa.string()),
    ("observed_at", pa.string()),
])

FORM8871_SCHEMA = pa.schema([
    *_str_fields(
        "form_type",
        "form_id_number",
        "initial_report_indicator",
        "amended_report_indicator",
        "final_report_indicator",
        "ein",
        "organization_name",
        "mailing_address_1",
        "mailing_address_2",
        "mailing_address_city",
        "mailing_address_state",
        "mailing_address_zip_code",
        "mailing_address_zip_ext",
        "email_address",
        "established_date_raw",
    ),
    ("established_date", pa.date32()),
    ("established_date_status", pa.string()),
    *_str_fields(
        "custodian_name",
        "custodian_address_1",
        "custodian_address_2",
        "custodian_address_city",
        "custodian_address_state",
        "custodian_address_zip_code",
        "custodian_address_zip_ext",
        "contact_person_name",
        "contact_address_1",
        "contact_address_2",
        "contact_address_city",
        "contact_address_state",
        "contact_address_zip_code",
        "contact_address_zip_ext",
        "business_address_1",
        "business_address_2",
        "business_address_city",
        "business_address_state",
        "business_address_zip_code",
        "business_address_zip_ext",
        "exempt_8872_indicator",
        "exempt_state",
        "exempt_990_indicator",
        "purpose",
        "material_change_date_raw",
    ),
    ("material_change_date", pa.date32()),
    ("material_change_date_status", pa.string()),
    *_str_fields("insert_datetime_raw", "related_entity_bypass", "eain_bypass"),
    *_PROVENANCE_FIELDS,
])

FORM8872_SCHEMA = pa.schema([
    *_str_fields("form_type", "form_id_number", "period_begin_date_raw"),
    ("period_begin_date", pa.date32()),
    ("period_begin_date_status", pa.string()),
    ("period_end_date_raw", pa.string()),
    ("period_end_date", pa.date32()),
    ("period_end_date_status", pa.string()),
    *_str_fields(
        "initial_report_indicator",
        "amended_report_indicator",
        "final_report_indicator",
        "change_of_address_indicator",
        "organization_name",
        "ein",
        "mailing_address_1",
        "mailing_address_2",
        "mailing_address_city",
        "mailing_address_state",
        "mailing_address_zip_code",
        "mailing_address_zip_ext",
        "email_address",
        "org_formation_date_raw",
    ),
    ("org_formation_date", pa.date32()),
    ("org_formation_date_status", pa.string()),
    *_str_fields(
        "custodian_name",
        "custodian_address_1",
        "custodian_address_2",
        "custodian_address_city",
        "custodian_address_state",
        "custodian_address_zip_code",
        "custodian_address_zip_ext",
        "contact_person_name",
        "contact_address_1",
        "contact_address_2",
        "contact_address_city",
        "contact_address_state",
        "contact_address_zip_code",
        "contact_address_zip_ext",
        "business_address_1",
        "business_address_2",
        "business_address_city",
        "business_address_state",
        "business_address_zip_code",
        "business_address_zip_ext",
        "qtr_indicator",
        "monthly_rpt_month",
        "pre_elect_type",
        "pre_or_post_elect_date_raw",
    ),
    ("pre_or_post_elect_date", pa.date32()),
    ("pre_or_post_elect_date_status", pa.string()),
    ("pre_or_post_elect_state", pa.string()),
    ("sched_a_ind", pa.string()),
    ("total_sched_a_raw", pa.string()),
    ("total_sched_a", _MONEY),
    ("total_sched_a_status", pa.string()),
    ("sched_b_ind", pa.string()),
    ("total_sched_b_raw", pa.string()),
    ("total_sched_b", _MONEY),
    ("total_sched_b_status", pa.string()),
    ("insert_datetime_raw", pa.string()),
    *_PROVENANCE_FIELDS,
    ("is_latest_amendment", pa.bool_()),
    ("superseded_by_form_id", pa.string()),
])

DIRECTORS_SCHEMA = pa.schema([
    *_str_fields(
        "form_id_number",
        "director_id",
        "org_name",
        "ein",
        "entity_name",
        "entity_title",
        "entity_address_1",
        "entity_address_2",
        "entity_address_city",
        "entity_address_state",
        "entity_address_zip_code",
        "entity_address_zip_code_ext",
    ),
    *_PROVENANCE_FIELDS,
])

RELATED_ENTITIES_SCHEMA = pa.schema([
    *_str_fields(
        "form_id_number",
        "entity_id",
        "org_name",
        "ein",
        "entity_name",
        "entity_relationship",
        "entity_address_1",
        "entity_address_2",
        "entity_address_city",
        "entity_address_state",
        "entity_address_zip_code",
        "entity_address_zip_ext",
    ),
    *_PROVENANCE_FIELDS,
])

EAINS_SCHEMA = pa.schema([
    *_str_fields("form_id_number", "eain_id", "election_authority_id_number", "state_issued"),
    *_PROVENANCE_FIELDS,
])

CONTRIBUTIONS_SCHEMA = pa.schema([
    *_str_fields(
        "form_id_number",
        "sched_a_id",
        "org_name",
        "ein",
        "contributor_name",
        "contributor_address_1",
        "contributor_address_2",
        "contributor_address_city",
        "contributor_address_state",
        "contributor_address_zip_code",
        "contributor_address_zip_ext",
        "contributor_employer",
        "contribution_amount_raw",
    ),
    ("contribution_amount", _MONEY),
    ("contribution_amount_status", pa.string()),
    ("contributor_occupation", pa.string()),
    ("agg_contribution_ytd_raw", pa.string()),
    ("agg_contribution_ytd", _MONEY),
    ("agg_contribution_ytd_status", pa.string()),
    ("contribution_date_raw", pa.string()),
    ("contribution_date", pa.date32()),
    ("contribution_date_status", pa.string()),
    *_PROVENANCE_FIELDS,
    ("is_latest_amendment", pa.bool_()),
])

EXPENDITURES_SCHEMA = pa.schema([
    *_str_fields(
        "form_id_number",
        "sched_b_id",
        "org_name",
        "ein",
        "recipient_name",
        "recipient_address_1",
        "recipient_address_2",
        "recipient_address_city",
        "recipient_address_state",
        "recipient_address_zip_code",
        "recipient_address_zip_ext",
        "recipient_employer",
        "expenditure_amount_raw",
    ),
    ("expenditure_amount", _MONEY),
    ("expenditure_amount_status", pa.string()),
    ("recipient_occupation", pa.string()),
    ("expenditure_date_raw", pa.string()),
    ("expenditure_date", pa.date32()),
    ("expenditure_date_status", pa.string()),
    ("expenditure_purpose", pa.string()),
    *_PROVENANCE_FIELDS,
    ("is_latest_amendment", pa.bool_()),
])

SCHEMAS = {
    TRANSMISSIONS: TRANSMISSIONS_SCHEMA,
    FORM8871: FORM8871_SCHEMA,
    FORM8872: FORM8872_SCHEMA,
    DIRECTORS: DIRECTORS_SCHEMA,
    RELATED_ENTITIES: RELATED_ENTITIES_SCHEMA,
    EAINS: EAINS_SCHEMA,
    CONTRIBUTIONS: CONTRIBUTIONS_SCHEMA,
    EXPENDITURES: EXPENDITURES_SCHEMA,
}


def _parse_date(raw: str) -> tuple[date | None, str]:
    text = raw.strip()
    if not text:
        return None, "blank"
    if len(text) == 8 and text.isascii() and text.isdigit():
        try:
            return date(int(text[0:4]), int(text[4:6]), int(text[6:8])), "parsed"
        except ValueError:
            return None, "unparsed"
    return None, "unparsed"


def _parse_amount(raw: str) -> tuple[Decimal | None, str]:
    text = raw.strip()
    if not text:
        return None, "blank"
    cleaned = text.replace(",", "") if "," in text else text
    if _DECIMAL_TEXT.fullmatch(cleaned) is None:
        return None, "unparsed"
    try:
        value = Decimal(cleaned)
    except InvalidOperation:
        return None, "unparsed"
    tup = value.as_tuple()
    exp = tup.exponent
    if isinstance(exp, int) and -2 <= exp <= 0 and len(tup.digits) + exp <= 36:
        return value, "parsed"
    with localcontext() as ctx:
        ctx.prec = 44
        if value != value.quantize(Decimal("0.01")):
            return None, "exceeds_scale"
        if abs(value) >= Decimal("1e36"):
            return None, "exceeds_precision"
    return value, "parsed"


_PERSONAL_STREETS = frozenset(
    {
        "custodian_address_1",
        "custodian_address_2",
        "contact_address_1",
        "contact_address_2",
        "contributor_address_1",
        "contributor_address_2",
    }
)
_NARRATIVES = frozenset(
    {
        "purpose",
        "organization_name",
        "org_name",
        "contact_person_name",
        "custodian_name",
        "email_address",
        "contributor_name",
        "contributor_occupation",
        "contributor_employer",
        "entity_name",
        "entity_title",
        "entity_relationship",
        "recipient_name",
        "recipient_employer",
        "recipient_occupation",
        "expenditure_purpose",
    }
)


def _public_fields(fields: dict[str, str], excluded: set[str]) -> dict[str, str | None]:
    """Keep organization addresses and literal identifiers separate from personal contacts."""
    result = {}
    for name, value in fields.items():
        if name in excluded:
            continue
        if name in _PERSONAL_STREETS:
            result[name] = None
        elif name in _NARRATIVES:
            result[name] = clean_public_narrative(value)
        else:
            result[name] = clean_public_tokens(value) if "@" in value or "_address_" in name else value
    return result


def _row_for_1(fields: dict[str, str], provenance: dict) -> dict:
    est, est_status = _parse_date(fields["established_date"])
    mat, mat_status = _parse_date(fields["material_change_date"])
    return {
        **_public_fields(fields, {"record_type", "established_date", "material_change_date", "insert_datetime"}),
        "established_date_raw": fields["established_date"],
        "established_date": est,
        "established_date_status": est_status,
        "material_change_date_raw": fields["material_change_date"],
        "material_change_date": mat,
        "material_change_date_status": mat_status,
        "insert_datetime_raw": fields["insert_datetime"],
        **provenance,
    }


def _row_for_2(fields: dict[str, str], provenance: dict) -> dict:
    p_begin, p_begin_status = _parse_date(fields["period_begin_date"])
    p_end, p_end_status = _parse_date(fields["period_end_date"])
    org_form, org_form_status = _parse_date(fields["org_formation_date"])
    elect, elect_status = _parse_date(fields["pre_or_post_elect_date"])
    tot_a, tot_a_status = _parse_amount(fields["total_sched_a"])
    tot_b, tot_b_status = _parse_amount(fields["total_sched_b"])
    excluded = {
        "record_type",
        "period_begin_date",
        "period_end_date",
        "org_formation_date",
        "pre_or_post_elect_date",
        "total_sched_a",
        "total_sched_b",
        "insert_datetime",
    }
    return {
        **_public_fields(fields, excluded),
        "period_begin_date_raw": fields["period_begin_date"],
        "period_begin_date": p_begin,
        "period_begin_date_status": p_begin_status,
        "period_end_date_raw": fields["period_end_date"],
        "period_end_date": p_end,
        "period_end_date_status": p_end_status,
        "org_formation_date_raw": fields["org_formation_date"],
        "org_formation_date": org_form,
        "org_formation_date_status": org_form_status,
        "pre_or_post_elect_date_raw": fields["pre_or_post_elect_date"],
        "pre_or_post_elect_date": elect,
        "pre_or_post_elect_date_status": elect_status,
        "total_sched_a_raw": fields["total_sched_a"],
        "total_sched_a": tot_a,
        "total_sched_a_status": tot_a_status,
        "total_sched_b_raw": fields["total_sched_b"],
        "total_sched_b": tot_b,
        "total_sched_b_status": tot_b_status,
        "insert_datetime_raw": fields["insert_datetime"],
        **provenance,
    }


def _row_for_a(fields: dict[str, str], provenance: dict) -> dict:
    amt, amt_status = _parse_amount(fields["contribution_amount"])
    ytd, ytd_status = _parse_amount(fields["agg_contribution_ytd"])
    dt, dt_status = _parse_date(fields["contribution_date"])
    excluded = {"record_type", "contribution_amount", "agg_contribution_ytd", "contribution_date"}
    return {
        **_public_fields(fields, excluded),
        "contribution_amount_raw": fields["contribution_amount"],
        "contribution_amount": amt,
        "contribution_amount_status": amt_status,
        "agg_contribution_ytd_raw": fields["agg_contribution_ytd"],
        "agg_contribution_ytd": ytd,
        "agg_contribution_ytd_status": ytd_status,
        "contribution_date_raw": fields["contribution_date"],
        "contribution_date": dt,
        "contribution_date_status": dt_status,
        **provenance,
    }


def _row_for_b(fields: dict[str, str], provenance: dict) -> dict:
    amt, amt_status = _parse_amount(fields["expenditure_amount"])
    dt, dt_status = _parse_date(fields["expenditure_date"])
    excluded = {"record_type", "expenditure_amount", "expenditure_date"}
    return {
        **_public_fields(fields, excluded),
        "expenditure_amount_raw": fields["expenditure_amount"],
        "expenditure_amount": amt,
        "expenditure_amount_status": amt_status,
        "expenditure_date_raw": fields["expenditure_date"],
        "expenditure_date": dt,
        "expenditure_date_status": dt_status,
        **provenance,
    }


def _row_plain(fields: dict[str, str], provenance: dict) -> dict:
    return {**_public_fields(fields, {"record_type"}), **provenance}


def _row_for_d(fields: dict[str, str], provenance: dict) -> dict:
    # Related organizations use the same field names for their office streets.
    return {
        **_public_fields(fields, {"record_type", "entity_address_1", "entity_address_2"}),
        "entity_address_1": None,
        "entity_address_2": None,
        **provenance,
    }


_TABLE_DISPATCH = {
    "1": (FORM8871, _row_for_1),
    "2": (FORM8872, _row_for_2),
    "D": (DIRECTORS, _row_for_d),
    "R": (RELATED_ENTITIES, _row_plain),
    "E": (EAINS, _row_plain),
    "A": (CONTRIBUTIONS, _row_for_a),
    "B": (EXPENDITURES, _row_for_b),
}


DEFAULT_BATCH_SIZE = 50_000
DEFAULT_MAX_MALFORMED_ROWS = 500
DEFAULT_MAX_MALFORMED_RATIO = 0.001
_QUARANTINEABLE_TYPES = frozenset(_TABLE_DISPATCH)


def _is_publisher_truncated(record) -> bool:
    return record.record_type in _QUARANTINEABLE_TYPES and "is malformed or truncated" in record.reason


_RAW_SCHEMAS: dict[str, pa.Schema] = {
    name: pa.schema(
        [
            field
            for field in schema
            if field.name not in {"is_latest_amendment", "superseded_by_form_id"}
        ]
    )
    for name, schema in SCHEMAS.items()
}


def _sql_quote(path: Path) -> str:
    return "'" + str(path).replace("'", "''") + "'"


def _write_duckdb_table(con, query: str, dest: Path, schema: pa.Schema, *, batch_size: int) -> None:
    """Stream a DuckDB query into Parquet with the exact declared Arrow schema."""
    with ParquetWriter(dest, schema, compression="zstd") as writer:
        reader = con.execute(query).to_arrow_reader(batch_size=batch_size)
        for batch in reader:
            writer.write_table(pa.Table.from_batches([batch]).cast(schema))


def _apply_amendment_flags(scratch_dir: Path, *, batch_size: int) -> None:
    """Flag latest IRS Form 8872 filings and propagate ``is_latest_amendment`` to A/B schedules.

    Rule 1 (show what was filed): superseded original filings and their schedule lines are
    never deleted. Each ``(ein, period_begin_date, period_end_date)`` group marks its single
    authoritative filing ``is_latest_amendment = TRUE`` and records ``superseded_by_form_id``
    on superseded filings. Rows missing ``ein`` or parsed period bounds remain standalone
    (``is_latest_amendment = TRUE``). Orphan Schedule A/B lines without a matching Form 8872
    header receive ``NULL``.
    """
    import duckdb
    from spicy_regs.duckdb_settings import max_temp_directory_size

    tmp_dir = scratch_dir / "duckdb_tmp"
    tmp_dir.mkdir(exist_ok=True)
    raw_8872 = scratch_dir / f"{FORM8872}.raw.parquet"
    raw_contrib = scratch_dir / f"{CONTRIBUTIONS}.raw.parquet"
    raw_exp = scratch_dir / f"{EXPENDITURES}.raw.parquet"

    raw_8872_cols = ", ".join(f'"{name}"' for name in _RAW_SCHEMAS[FORM8872].names)
    raw_contrib_cols = ", ".join(f'r."{name}"' for name in _RAW_SCHEMAS[CONTRIBUTIONS].names)
    raw_exp_cols = ", ".join(f'r."{name}"' for name in _RAW_SCHEMAS[EXPENDITURES].names)

    with duckdb.connect() as con:
        con.execute("SET memory_limit='2GB'")
        con.execute("SET threads=2")
        con.execute("SET preserve_insertion_order=false")
        con.execute("SET temp_directory=?", [str(tmp_dir)])
        con.execute("SET max_temp_directory_size = ?", [max_temp_directory_size()])
        con.execute(f"""
            CREATE TEMP TABLE form8872_flagged AS
            SELECT
                {raw_8872_cols},
                (_rn = 1)::BOOLEAN AS is_latest_amendment,
                CASE WHEN _rn = 1 THEN NULL ELSE _latest_form_id END::VARCHAR AS superseded_by_form_id
            FROM (
                SELECT
                    {raw_8872_cols},
                    ROW_NUMBER() OVER w AS _rn,
                    FIRST_VALUE(NULLIF(trim(form_id_number), '')) OVER w AS _latest_form_id
                FROM read_parquet({_sql_quote(raw_8872)})
                WINDOW w AS (
                    PARTITION BY
                        CASE
                            WHEN NULLIF(trim(ein), '') IS NOT NULL
                                 AND period_begin_date IS NOT NULL
                                 AND period_end_date IS NOT NULL
                            THEN 0 ELSE 1
                        END,
                        NULLIF(trim(ein), ''),
                        period_begin_date,
                        period_end_date,
                        CASE
                            WHEN NULLIF(trim(ein), '') IS NOT NULL
                                 AND period_begin_date IS NOT NULL
                                 AND period_end_date IS NOT NULL
                            THEN ''
                            ELSE concat_ws('|', coalesce(form_id_number, ''), CAST(line_number AS VARCHAR))
                        END
                    ORDER BY
                        TRY_CAST(NULLIF(trim(insert_datetime_raw), '') AS TIMESTAMP) DESC NULLS LAST,
                        CASE
                            WHEN upper(trim(coalesce(amended_report_indicator, ''))) IN ('1', 'Y', 'TRUE')
                            THEN 1 ELSE 0
                        END DESC,
                        TRY_CAST(NULLIF(trim(form_id_number), '') AS HUGEINT) DESC NULLS LAST,
                        form_id_number DESC NULLS LAST,
                        line_number DESC NULLS LAST
                )
            )
        """)
        _write_duckdb_table(
            con,
            f"SELECT {raw_8872_cols}, is_latest_amendment, superseded_by_form_id "
            f"FROM form8872_flagged ORDER BY line_number",
            scratch_dir / f"{FORM8872}.parquet",
            FORM8872_SCHEMA,
            batch_size=batch_size,
        )
        # Deduplicate by trimmed form_id_number so the schedule LEFT JOIN can never fan out.
        con.execute("""
            CREATE TEMP TABLE form8872_lookup AS
            SELECT
                NULLIF(trim(form_id_number), '') AS form_id_key,
                bool_or(is_latest_amendment) AS is_latest_amendment
            FROM form8872_flagged
            WHERE NULLIF(trim(form_id_number), '') IS NOT NULL
            GROUP BY 1
        """)
        con.execute("DROP TABLE form8872_flagged")
        _write_duckdb_table(
            con,
            f"SELECT {raw_contrib_cols}, l.is_latest_amendment "
            f"FROM read_parquet({_sql_quote(raw_contrib)}) r "
            f"LEFT JOIN form8872_lookup l ON NULLIF(trim(r.form_id_number), '') = l.form_id_key",
            scratch_dir / f"{CONTRIBUTIONS}.parquet",
            CONTRIBUTIONS_SCHEMA,
            batch_size=batch_size,
        )
        _write_duckdb_table(
            con,
            f"SELECT {raw_exp_cols}, l.is_latest_amendment "
            f"FROM read_parquet({_sql_quote(raw_exp)}) r "
            f"LEFT JOIN form8872_lookup l ON NULLIF(trim(r.form_id_number), '') = l.form_id_key",
            scratch_dir / f"{EXPENDITURES}.parquet",
            EXPENDITURES_SCHEMA,
            batch_size=batch_size,
        )

    for raw_file in (raw_8872, raw_contrib, raw_exp):
        raw_file.unlink(missing_ok=True)


def build_irs_527(
    archive_source: Path | str | BinaryIO | bytes,
    output_dir: Path,
    *,
    source_sha256: str,
    source_url: str,
    observed_at: str,
    batch_size: int = DEFAULT_BATCH_SIZE,
    malformed_out: Path | None = None,
    max_malformed_rows: int = DEFAULT_MAX_MALFORMED_ROWS,
    max_malformed_ratio: float = DEFAULT_MAX_MALFORMED_RATIO,
) -> tuple[Path, ...]:
    """Stream ``PolOrgsFullData.zip`` into all 8 typed Parquet tables atomically.

    IRS's upstream ``isql`` export occasionally truncates individual lines mid-field
    when a filing contains smart punctuation (observed 148 of 18.88M rows in Nov 2026).
    Bounded publisher-truncated data rows (known record types, ``<= max_malformed_rows``
    and ``<= max_malformed_ratio`` of total data records) are quarantined verbatim to
    ``malformed_out`` and counted in ``irs527_transmissions.malformed_row_count`` so
    ``observed_data_records + malformed_row_count == footer_record_count``. Any other
    malformed row or exceedance refuses atomically via ``Irs527Error``.
    """
    from spicy_docs.sources.irs_527 import Irs527Error, Irs527MalformedRow, iter_archive_records

    if type(batch_size) is not int or batch_size <= 0:
        raise ValueError("batch_size must be a positive integer")
    if type(max_malformed_rows) is not int or max_malformed_rows < 0:
        raise ValueError("max_malformed_rows must be a non-negative integer")
    if not isinstance(max_malformed_ratio, (int, float)) or isinstance(max_malformed_ratio, bool) or not 0.0 <= max_malformed_ratio <= 1.0:
        raise ValueError("max_malformed_ratio must be between 0.0 and 1.0")
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    header_fields: dict[str, str] | None = None
    footer_fields: dict[str, str] | None = None
    data_records = 0
    malformed_rows: list[dict] = []

    flagged_tables = {FORM8872, CONTRIBUTIONS, EXPENDITURES}
    with TemporaryDirectory(dir=output_dir) as scratch:
        scratch_dir = Path(scratch)
        writers = {
            name: ParquetWriter(
                scratch_dir / (f"{name}.raw.parquet" if name in flagged_tables else f"{name}.parquet"),
                _RAW_SCHEMAS[name],
                compression="zstd",
            )
            for name in SCHEMAS
        }
        buffers: dict[str, list[dict]] = {name: [] for name in SCHEMAS}
        try:
            def flush(name: str) -> None:
                if buffers[name]:
                    writers[name].write_table(pa.Table.from_pylist(buffers[name], schema=_RAW_SCHEMAS[name]))
                    buffers[name].clear()

            on_malformed = "yield_error" if max_malformed_rows > 0 else "raise"
            for record in iter_archive_records(archive_source, on_malformed=on_malformed):
                if isinstance(record, Irs527MalformedRow):
                    if not _is_publisher_truncated(record):
                        raise Irs527Error(f"Malformed IRS 527 record at line {record.line_number}: {record.reason}")
                    if len(malformed_rows) >= max_malformed_rows:
                        raise Irs527Error(
                            f"IRS 527 malformed or truncated row count exceeded limit ({max_malformed_rows}) "
                            f"at line {record.line_number}: {record.reason}"
                        )
                    malformed_rows.append({
                        "line_number": record.line_number,
                        "record_type": record.record_type,
                        "reason": record.reason,
                        "raw_line": record.raw_line,
                    })
                    continue
                if record.record_type == "H":
                    header_fields = record.fields
                    continue
                if record.record_type == "F":
                    footer_fields = record.fields
                    continue
                table_name, row_fn = _TABLE_DISPATCH[record.record_type]
                provenance = {
                    "line_number": record.line_number,
                    "source_sha256": source_sha256,
                    "source_url": source_url,
                    "observed_at": observed_at,
                }
                buffers[table_name].append(row_fn(record.fields, provenance))
                data_records += 1
                if len(buffers[table_name]) >= batch_size:
                    flush(table_name)

            if header_fields is None or footer_fields is None:
                raise ValueError("IRS 527 archive omitted required H header or F footer")
            total_records = data_records + len(malformed_rows)
            if malformed_rows and (total_records == 0 or (len(malformed_rows) / total_records) > max_malformed_ratio):
                raise Irs527Error(
                    f"IRS 527 malformed or truncated row ratio ({len(malformed_rows)}/{total_records}) "
                    f"exceeded max_malformed_ratio={max_malformed_ratio}"
                )
            tx_date, tx_date_status = _parse_date(header_fields["transmission_date"])
            buffers[TRANSMISSIONS].append({
                "transmission_date_raw": header_fields["transmission_date"],
                "transmission_time_raw": header_fields["transmission_time"],
                "file_id_modifier": header_fields["file_id_modifier"],
                "transmission_date": tx_date,
                "transmission_date_status": tx_date_status,
                "footer_transmission_date_raw": footer_fields["transmission_date"],
                "footer_transmission_time_raw": footer_fields["transmission_time"],
                "footer_record_count": int(footer_fields["record_count"]),
                "observed_data_records": data_records,
                "malformed_row_count": len(malformed_rows),
                "source_sha256": source_sha256,
                "source_url": source_url,
                "observed_at": observed_at,
            })
            for name in SCHEMAS:
                flush(name)
        finally:
            for writer in writers.values():
                writer.close()

        _apply_amendment_flags(scratch_dir, batch_size=batch_size)

        if malformed_out is not None and malformed_rows:
            by_type: dict[str, int] = {}
            for row in malformed_rows:
                rec_type = row.get("record_type") or "unknown"
                by_type[rec_type] = by_type.get(rec_type, 0) + 1
            malformed_tmp = scratch_dir / "malformed-rows.json"
            malformed_tmp.write_text(
                json.dumps(
                    {
                        "format": "spicy-irs-527-malformed-rows",
                        "version": 1,
                        "source_sha256": source_sha256,
                        "count": len(malformed_rows),
                        "by_record_type": dict(sorted(by_type.items())),
                        "rows": malformed_rows,
                    },
                    ensure_ascii=False,
                    indent=2,
                    sort_keys=True,
                )
                + "\n",
                encoding="utf-8",
            )
            malformed_dest = Path(malformed_out)
            malformed_dest.parent.mkdir(parents=True, exist_ok=True)
            malformed_tmp.replace(malformed_dest)

        destinations = []
        for name in SCHEMAS:
            dest = output_dir / f"{name}.parquet"
            (scratch_dir / f"{name}.parquet").replace(dest)
            destinations.append(dest)
        return tuple(destinations)
