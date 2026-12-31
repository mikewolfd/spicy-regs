"""FARA native observations and explicitly limited filing-to-principal label associations."""

from __future__ import annotations

import json
import re
from collections import defaultdict
from datetime import date, datetime
from pathlib import Path

import pyarrow as pa

from spicy_regs.parquet_rows import write_rows

COMMON = [
    ("source_record_id", pa.string()),
    ("source_release_digest", pa.string()),
    ("source_locator_json", pa.string()),
    ("raw_fields_json", pa.string()),
]
SCHEMAS = {
    "fara_registrants": pa.schema([
        ("registration_number", pa.string()),
        ("registrant_name", pa.string()),
        ("registration_date", pa.date32()),
        ("termination_date", pa.date32()),
        ("registration_status", pa.string()),
        ("date_diagnostics_json", pa.string()),
        *COMMON,
    ]),
    "fara_foreign_principals": pa.schema([
        ("registration_number", pa.string()),
        ("native_principal_id", pa.string()),
        ("principal_name", pa.string()),
        ("country", pa.string()),
        ("registration_date", pa.date32()),
        ("termination_date", pa.date32()),
        ("relationship_status", pa.string()),
        ("date_diagnostics_json", pa.string()),
        *COMMON,
    ]),
    "fara_filings": pa.schema([
        ("registration_number", pa.string()),
        ("document_id", pa.string()),
        ("document_url", pa.string()),
        ("document_type", pa.string()),
        ("stamped_date", pa.date32()),
        ("date_diagnostic", pa.string()),
        ("date_after_capture", pa.bool_()),
        ("principal_name", pa.string()),
        ("principal_country", pa.string()),
        ("foreign_principal_observation_id", pa.string()),
        ("association_status", pa.string()),
        ("principal_candidates_json", pa.string()),
        ("document_status", pa.string()),
        ("document_sha256", pa.string()),
        ("document_bytes", pa.int64()),
        ("document_review_status", pa.string()),
        ("document_review_json", pa.string()),
        *COMMON,
    ]),
    "fara_short_forms": pa.schema([
        ("registration_number", pa.string()),
        ("registrant_name", pa.string()),
        ("registration_date", pa.date32()),
        ("short_form_last_name", pa.string()),
        ("short_form_first_name", pa.string()),
        ("short_form_date", pa.date32()),
        ("termination_date", pa.date32()),
        ("short_form_status", pa.string()),
        ("address_1", pa.string()),
        ("address_2", pa.string()),
        ("city", pa.string()),
        ("state", pa.string()),
        ("zip", pa.string()),
        ("date_diagnostics_json", pa.string()),
        *COMMON,
    ]),
    "fara_snapshots": pa.schema([
        ("kind", pa.string()),
        ("capture_sha256", pa.string()),
        ("observed_at", pa.string()),
        ("source_release_digest", pa.string()),
        ("scope_json", pa.string()),
        ("scanned_rows", pa.int64()),
        ("selected_rows", pa.int64()),
        ("omitted_rows", pa.int64()),
        ("registrations_without_rows_json", pa.string()),
    ]),
}


def _json(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _date(value: str | None, observed: date | None = None) -> tuple[date | None, str]:
    if value is None:
        return None, "absent"
    if value == "":
        return None, "blank"
    try:
        parsed = datetime.strptime(value, "%m/%d/%Y").date()
    except ValueError:
        return None, "unparsed"
    if not 1938 <= parsed.year <= (observed or date.today()).year + 2:
        return None, "out_of_range"
    return parsed, "value"


def _status(termination_diagnostic: str) -> str:
    # An invalid termination date is not evidence of an active relationship.
    if termination_diagnostic in ("absent", "blank"):
        return "no_termination_reported"
    return "terminated" if termination_diagnostic == "value" else "unresolved"


def _source_record_id(row: dict) -> str:
    return f"fara:{row['kind']}:{row['source_locator']['response_sha256']}:{row['ordinal']}"


_ADDRESS_REDACTED_KEYS = frozenset({"address_1", "address_2"})


def _redact_address_native_fields(native_fields: dict) -> dict:
    """Redact street address lines from registrant and short-form raw JSON while preserving city/state/ZIP."""
    return {
        key: (None if re.sub(r"[^a-z0-9]+", "_", str(key).lower()).strip("_") in _ADDRESS_REDACTED_KEYS else value)
        for key, value in native_fields.items()
    }


def _write_tables(selected: dict[str, list[tuple[str, dict, str | None]]], snapshots: list[dict], output_dir: Path, *,
                  documents: dict | None):
    from spicy_docs.sources.fara import HEADERS, PUBLIC_OFFICE_DOCUMENT

    if set(selected) != set(HEADERS):
        raise ValueError("FARA needs registrants, foreign principals, filing metadata and short-form exports")
    documents = dict(documents or {})

    def common(record_id: str, row: dict, release_digest: str | None, *, raw_fields: dict | None = None) -> dict:
        return {
            "source_record_id": record_id,
            "source_release_digest": release_digest,
            "source_locator_json": _json(row["source_locator"]),
            "raw_fields_json": _json(row["native_fields"] if raw_fields is None else raw_fields),
        }

    registrants, principals, filings, short_forms = [], [], [], []
    candidates: dict[tuple[str, str, str], list[str]] = defaultdict(list)

    # Each export has its own capture time. Parse it once so replays use the original calendar year.
    observed_dates = {
        snapshot["kind"]: datetime.fromisoformat(snapshot["observed_at"]).date()
        for snapshot in snapshots if snapshot.get("observed_at") is not None
    }
    observed = observed_dates.get("Registrants")
    for record_id, row, release_digest in selected["Registrants"]:
        fields = row["fields"]
        start = _date(fields["Registration Date"], observed)
        end = _date(fields["Termination Date"], observed)
        registrants.append({
            "registration_number": fields["Registration Number"],
            "registrant_name": fields["Name"],
            "registration_date": start[0],
            "termination_date": end[0],
            "registration_status": _status(end[1]),
            "date_diagnostics_json": _json({"registration": start[1], "termination": end[1]}),
            **common(
                record_id,
                row,
                release_digest,
                raw_fields=_redact_address_native_fields(row["native_fields"]),
            ),
        })

    observed = observed_dates.get("ForeignPrincipals")
    for record_id, row, release_digest in selected["ForeignPrincipals"]:
        fields = row["fields"]
        start = _date(fields["Foreign Principal Registration Date"], observed)
        end = _date(fields["Foreign Principal Termination Date"], observed)
        number = fields["Registration Number"]
        name = fields["Foreign Principal"]
        country = fields["Country/Location Represented"]
        candidates[(number, name, country)].append(record_id)
        principals.append({
            "registration_number": number,
            "native_principal_id": None,
            "principal_name": name,
            "country": country,
            "registration_date": start[0],
            "termination_date": end[0],
            "relationship_status": _status(end[1]),
            "date_diagnostics_json": _json({"registration": start[1], "termination": end[1]}),
            **common(
                record_id,
                row,
                release_digest,
                raw_fields=_redact_address_native_fields(row["native_fields"]),
            ),
        })

    used_documents = set()
    observed = observed_dates.get("RegistrantDocs")
    for record_id, row, release_digest in selected["RegistrantDocs"]:
        fields = row["fields"]
        number = fields["Registration Number"]
        name = fields["Foreign Principal Name"]
        country = fields["Foreign Principal Country"]
        url = fields["URL"]
        matches = candidates[(number, name, country)] if name and country else []
        status = (
            "registrant_only"
            if not name
            else "export_label_unique"
            if len(matches) == 1
            else "ambiguous_label"
            if matches
            else "unresolved_label"
        )
        is_public_office = url == PUBLIC_OFFICE_DOCUMENT
        document = None if is_public_office else documents.get(url)
        if document:
            used_documents.add(url)
        stamped, diagnostic = _date(fields["Date Stamped"], observed)
        filings.append({
            "registration_number": number,
            "document_id": None if is_public_office else url.rsplit("/", 1)[-1],
            "document_url": url,
            "document_type": fields["Document Type"],
            "stamped_date": stamped,
            "date_diagnostic": diagnostic,
            "date_after_capture": stamped > observed if stamped and observed else None,
            "principal_name": name,
            "principal_country": country,
            "foreign_principal_observation_id": matches[0] if len(matches) == 1 else None,
            "association_status": status,
            "principal_candidates_json": _json(matches),
            "document_status": "public_office_only" if is_public_office else ("retained" if document else "not_selected"),
            "document_sha256": document["response_sha256"] if document else None,
            "document_bytes": document["byte_size"] if document else None,
            "document_review_status": (
                "public_office_only"
                if is_public_office
                else (document.get("review", {}).get("status", "unreviewed") if document else "not_selected")
            ),
            "document_review_json": _json(document["review"]) if document and "review" in document else None,
            **common(record_id, row, release_digest),
        })

    observed = observed_dates.get("ShortForms")
    for record_id, row, release_digest in selected["ShortForms"]:
        fields = row["fields"]
        reg_date = _date(fields["Registration Date"], observed)
        sf_date = _date(fields["Short Form Date"], observed)
        term_date = _date(fields["Short Form Termination Date"], observed)
        short_forms.append({
            "registration_number": fields["Registration Number"],
            "registrant_name": fields["Registrant Name"],
            "registration_date": reg_date[0],
            "short_form_last_name": fields["Short Form Last Name"],
            "short_form_first_name": fields["Short Form First Name"],
            "short_form_date": sf_date[0],
            "termination_date": term_date[0],
            "short_form_status": _status(term_date[1]),
            "address_1": None,
            "address_2": None,
            "city": fields["City"],
            "state": fields["State"],
            "zip": fields["Zip"],
            "date_diagnostics_json": _json({
                "registration": reg_date[1],
                "short_form": sf_date[1],
                "termination": term_date[1],
            }),
            **common(
                record_id,
                row,
                release_digest,
                raw_fields=_redact_address_native_fields(row["native_fields"]),
            ),
        })

    if used_documents != set(documents):
        raise ValueError("FARA selected document is not listed in the selected registrant filing population")

    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    tables = dict(zip(SCHEMAS, (registrants, principals, filings, short_forms, snapshots), strict=True))
    return [write_rows(tables[name], output_dir / f"{name}.parquet", schema) for name, schema in SCHEMAS.items()]


def build_fara_exports(exports, output_dir: Path, *, documents: dict | None = None):
    """Build all five FARA Parquet tables directly from single-pass ``read_export`` outputs.

    Avoids double ZIP reads and per-record source-native release round-trips while preserving
    identical observation IDs, source coordinates, literal native fields and population accounting.
    """
    from spicy_docs.sources.fara import validate_scope

    selected: dict[str, list[tuple[str, dict, str | None]]] = {}
    snapshots: list[dict] = []
    cohort_initialized = False
    cohort = None
    cohort_set = None

    for raw_scope, result in exports:
        scope = validate_scope(raw_scope)
        kind = scope["kind"]
        if kind in selected:
            raise ValueError("FARA requires one complete export per kind")
        if not cohort_initialized:
            cohort = scope["registration_numbers"]
            cohort_set = None if cohort is None else frozenset(cohort)
            cohort_initialized = True
        elif scope["registration_numbers"] != cohort:
            raise ValueError("FARA exports select different registrants")

        rows = result["rows"]
        count = len(rows)
        if count != result["selected"] or result["scanned"] != count + result["omitted"]:
            raise ValueError("FARA source population differs from the admitted rows")

        items: list[tuple[str, dict, str | None]] = []
        present: set[str] = set()
        for row in rows:
            number = row["fields"]["Registration Number"]
            if row["kind"] != kind or (cohort_set is not None and number not in cohort_set):
                raise ValueError("FARA record differs from its declared cohort")
            present.add(number)
            items.append((_source_record_id(row), row, None))
        selected[kind] = items

        missing = [] if cohort_set is None else sorted(cohort_set - present)
        if kind == "Registrants" and missing:
            raise ValueError("FARA selected registrants are missing from the observed export")
        snapshots.append({
            "kind": kind,
            "capture_sha256": scope["capture"]["response_sha256"],
            "observed_at": scope["capture"]["observed_at"],
            "source_release_digest": None,
            "scope_json": _json(scope),
            "scanned_rows": result["scanned"],
            "selected_rows": count,
            "omitted_rows": result["omitted"],
            "registrations_without_rows_json": _json(missing),
        })

    return _write_tables(selected, snapshots, output_dir, documents=documents)
