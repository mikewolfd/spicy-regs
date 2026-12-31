"""Type Senate ledger/page observations with shared PDF evidence validation."""

from datetime import date
from pathlib import Path

from spicy_regs.schemas.senate_disbursements import SCHEMAS, TABLES
from spicy_regs.transforms.disbursement_pdf_tables import (
    build_pdf_tables,
    json_value,
    money,
    page_columns,
    pages,
    source_columns,
)


def _rows(source, entry, table):
    for page in pages(source, entry):
        context = page["context"]
        common = {
            **source_columns(source, entry, page),
            **{
                field: context[field]
                for field in ("office", "account_label", "funding_year", "funding_year_end", "appropriation_title")
            },
            "context_basis": page.get("context_basis"),
            "context_origin_json": json_value(page.get("context_origin")),
        }
        if table == TABLES[1]:
            yield {**common, **page_columns(page)}
            continue
        for row in page["records"]:
            dates = {
                field: date.fromisoformat(row[field]) if row[field] else None
                for field in ("date_posted", "service_start", "service_end")
            }
            start, end = dates["service_start"], dates["service_end"]
            yield {
                **common,
                "source_line": row["line"],
                "row_kind": row["row_kind"],
                **{field: row[field] for field in ("document", "payee", "description")},
                **dates,
                "has_inverted_service_period": start is not None and end is not None and end < start,
                "has_date_outside_report_period": any(
                    not common["report_period_start"] <= value <= common["report_period_end"]
                    for value in dates.values()
                    if value is not None
                ),
                "amount": money(row["amount"]),
                "group_notes": row.get("group_notes"),
                "group_origin_json": json_value(row["group_origin"]),
                "payee_origin_json": json_value(row.get("payee_origin")),
                "raw_fields_json": json_value(row["raw_fields"]),
                "word_indices": row["word_indices"],
                "issue_codes": list(dict.fromkeys([*page["issues"], *row["issues"]])),
                "repairs_json": json_value(row["repairs"]),
            }


def build_senate_disbursements(manifest_path: Path, output_dir: Path, *, evidence):
    return build_pdf_tables(
        manifest_path,
        output_dir,
        evidence=evidence,
        chamber="senate",
        tables=TABLES,
        schemas=SCHEMAS,
        rows=_rows,
    )
