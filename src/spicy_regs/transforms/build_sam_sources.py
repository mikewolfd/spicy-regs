"""Source-faithful SAM public file observations, separate from entity registrations.

Rows retain every native CSV cell and its original locator; opportunity rows mask
consumer personal email addresses to ``[redacted]`` across ``raw_fields_json`` and
projected notice cells while preserving agency/business contacts and non-email bytes.
Repeated native IDs and amendments survive. Snapshot replacement never edits the
registration flag.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from datetime import date, datetime
from pathlib import Path
from types import MappingProxyType

import pyarrow as pa

from spicy_regs.parquet_layout import table_layout
from spicy_regs.parquet_rows import write_rows
from spicy_regs.transforms.html_text import _decode_charrefs_once, decode_nested_at_signs
from spicy_regs.transforms.public_contacts import clean_public_text, redact_consumer_emails

COMMON = ["snapshot_id", "native_id", "source_url", "source_sha256", "observed_at", "snapshot_date", "text_encoding",
          "text_interpretation_status", "unqualified_text_fields_json", "member_name", "member_sha256",
          "source_locator_json", "raw_fields_json", "record_content_sha256"]
EXCLUSION_FIELDS = {
    "classification_raw": "Classification", "name_raw": "Name", "prefix_raw": "Prefix", "first_name_raw": "First",
    "middle_name_raw": "Middle", "last_name_raw": "Last", "suffix_raw": "Suffix", "uei": "Unique Entity ID",
    "cage_code": "CAGE", "npi": "NPI", "exclusion_program_raw": "Exclusion Program",
    "excluding_agency_raw": "Excluding Agency", "ct_code_raw": "CT Code", "exclusion_type_raw": "Exclusion Type",
    "additional_comments_raw": "Additional Comments", "active_date_raw": "Active Date",
    "termination_date_raw": "Termination Date", "record_status_raw": "Record Status",
    "cross_reference_raw": "Cross-Reference", "creation_date_raw": "Creation_Date",
}
NOTICE_FIELDS = {
    "title_raw": "Title", "solicitation_number": "Sol#", "department_raw": "Department/Ind.Agency",
    "agency_code_raw": "CGAC", "sub_tier_raw": "Sub-Tier", "office_raw": "Office", "office_code_raw": "AAC Code",
    "posted_date_raw": "PostedDate", "notice_type_raw": "Type", "base_type_raw": "BaseType",
    "response_deadline_raw": "ResponseDeadLine", "set_aside_code_raw": "SetASideCode",
    "set_aside_raw": "SetASide", "naics_code_raw": "NaicsCode", "classification_code_raw": "ClassificationCode",
    "active_raw": "Active", "archive_date_raw": "ArchiveDate", "source_link": "Link",
    "additional_info_link": "AdditionalInfoLink", "description_raw": "Description",
}
TABLES = {"exclusions": "sam_exclusion_observations", "opportunities": "sam_opportunity_observations"}
FIELDS = {"exclusions": EXCLUSION_FIELDS, "opportunities": NOTICE_FIELDS}
SCHEMAS = {
    TABLES[kind]: pa.schema([*((name, pa.string()) for name in [*COMMON, *columns]),
                            ("source_ordinal", pa.int64()), ("source_line_start", pa.int64()),
                            ("source_line_end", pa.int64())])
    for kind, columns in FIELDS.items()
}
SNAPSHOTS = {"exclusions": "sam_exclusion_snapshots", "opportunities": "sam_opportunity_snapshots"}
SNAPSHOT_SCHEMA = pa.schema([
    *((name, pa.string()) for name in ["snapshot_id", "source_kind", "source_url", "source_sha256", "observed_at",
                                      "snapshot_date", "selection_json", "coverage_limit", "text_encoding"]),
    ("source_rows", pa.int64()), ("selected_rows", pa.int64()), ("distinct_native_ids", pa.int64()),
    ("unqualified_text_rows", pa.int64()),
])
SCHEMAS.update({name: SNAPSHOT_SCHEMA for name in SNAPSHOTS.values()})


def _json(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


_DISALLOWED_C0_PATTERN = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f]")


def _unescape_text(value: str) -> str:
    """Decode complete entities once and expose nested at signs before masking contacts."""
    decoded = decode_nested_at_signs(_decode_charrefs_once(value))
    return _DISALLOWED_C0_PATTERN.sub("", decoded.replace("\xa0", " "))


def _public_opportunity_cell(value: str) -> str:
    """Keep literal CSV cells unless direct or decoded scanning reveals a consumer mailbox."""
    if "@" in value or "&" in value or "%40" in value:
        literal = redact_consumer_emails(value)
        decoded = _unescape_text(literal)
        cleaned = clean_public_text(decoded)
        return cleaned if cleaned != decoded else literal
    return value


def _scrub_opportunity_fields(fields: Mapping[str, str]) -> dict[str, str]:
    """Mask consumer personal email addresses while preserving official and business contacts."""
    return {
        name: _public_opportunity_cell(value) if isinstance(value, str) else value
        for name, value in fields.items()
    }


ALL_PUBLIC_EXTRACT: Mapping[str, str] = MappingProxyType({"population": "all-rows-in-public-extract"})
_MIN_EXCLUSION_TERM_YEAR = 1900
_MAX_EXCLUSION_TERM_YEAR = 2099
_MAX_EXCLUSION_ACTIVE_YEAR = 2098
_EXCLUSION_SENTINEL_ID_COLUMNS = frozenset({"npi", "cage_code", "uei"})
_NPI_DIGITS_RE = re.compile(r"^[12][0-9]{9}$")
_ISO_DATE_YEAR_RE = re.compile(r"^([0-9]{4})[-/][0-9]{1,2}[-/][0-9]{1,2}(?:[T ].*)?$")
_US_DATE_YEAR_RE = re.compile(r"^[0-9]{1,2}[-/][0-9]{1,2}[-/]([0-9]{4})(?:[T ].*)?$")
_COMPACT_DATE_YEAR_RE = re.compile(r"^([0-9]{4})(?:0[1-9]|1[0-2]|00)(?:[0-2][0-9]|3[01]|00)$")


def _is_valid_npi(value: str) -> bool:
    """Return True iff ``value`` is a CMS ASCII 10-digit Entity Type 1/2 NPI passing ``80840`` Luhn validation."""
    if _NPI_DIGITS_RE.fullmatch(value) is None:
        return False
    total = 0
    for idx, ch in enumerate(reversed("80840" + value)):
        digit = ord(ch) - 48
        if idx % 2 == 1:
            digit *= 2
            if digit > 9:
                digit -= 9
        total += digit
    return total % 10 == 0


def _clean_exclusion_value(column: str, value: str | None) -> str | None:
    """Normalize blank, whitespace, invalid/all-zero IDs, and impossible exclusion date sentinels to None."""
    if value is None:
        return None
    stripped = value.strip()
    if not stripped:
        return None
    if column in _EXCLUSION_SENTINEL_ID_COLUMNS and set(stripped) == {"0"}:
        return None
    if column == "npi" and not _is_valid_npi(stripped):
        return None
    if column in {"active_date_raw", "termination_date_raw"}:
        match = (
            _ISO_DATE_YEAR_RE.match(stripped)
            or _US_DATE_YEAR_RE.match(stripped)
            or _COMPACT_DATE_YEAR_RE.match(stripped)
        )
        if match:
            year = int(match.group(1))
            max_year = _MAX_EXCLUSION_ACTIVE_YEAR if column == "active_date_raw" else _MAX_EXCLUSION_TERM_YEAR
            if year < _MIN_EXCLUSION_TERM_YEAR or year > max_year:
                return None
    return stripped


def validate_selection(kind, selection):
    if not isinstance(selection, Mapping):
        raise ValueError("SAM selection must be a JSON object")
    if kind == "exclusions":
        if selection != ALL_PUBLIC_EXTRACT:
            raise ValueError("SAM exclusions require the complete selected public extract")
        return
    if kind == "opportunities" and selection == ALL_PUBLIC_EXTRACT:
        return
    if kind != "opportunities" or set(selection) != {"agency_code", "posted_from", "posted_to"}:
        raise ValueError("SAM notice selection requires all-rows-in-public-extract or agency_code, posted_from and posted_to")
    if not isinstance(selection["agency_code"], str) or re.fullmatch(r"[0-9]{3}", selection["agency_code"]) is None:
        raise ValueError("SAM public CSV agency_code must be a three-digit CGAC")
    if not all(isinstance(selection[key], str) for key in ("posted_from", "posted_to")):
        raise ValueError("SAM notice posted_from and posted_to must be ISO date strings")
    first, last = (date.fromisoformat(selection[key]) for key in ("posted_from", "posted_to"))
    if last < first or (last - first).days > 365:
        raise ValueError("SAM notice date window is reversed or exceeds 365 days")


def _selected(fields, selection):
    if selection == ALL_PUBLIC_EXTRACT:
        return True
    if fields["CGAC"].zfill(3) != selection["agency_code"]:
        return False
    # The file's printed calendar date, with no guessed time zone conversion.
    try:
        posted = date.fromisoformat(fields["PostedDate"][:10])
    except ValueError as error:
        raise ValueError("Selected SAM agency has a missing or unrecognized posted date") from error
    return selection["posted_from"] <= posted.isoformat() <= selection["posted_to"]


def validate_capture(capture):
    if set(capture) != {"request_url", "response_sha256", "observed_at", "byte_size"}:
        raise ValueError("SAM capture descriptor fields differ")
    if re.fullmatch(r"sha256:[0-9a-f]{64}", capture["response_sha256"]) is None:
        raise ValueError("SAM capture needs an exact SHA-256")
    if type(capture["byte_size"]) is not int or capture["byte_size"] < 1:
        raise ValueError("SAM capture needs a positive byte size")
    if datetime.fromisoformat(capture["observed_at"].replace("Z", "+00:00")).utcoffset() is None:
        raise ValueError("SAM capture needs a time zone")


def build_sam_source(records, output_dir: Path, *, kind, capture, selection, snapshot_date=None, text_encoding="utf-8-sig"):
    """Exhaust and atomically write one pinned original, plus its population summary.

    The caller checks original size/digest and journals the exact input before
    supplying records. A parse failure leaves any prior destination unchanged.
    """
    validate_selection(kind, selection)
    validate_capture(capture)
    if text_encoding not in {"utf-8-sig", "utf-8", "latin-1", "cp1252"}:
        raise ValueError("Unsupported explicit SAM text encoding")
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    snapshot_id = "sha256:" + hashlib.sha256(_json({"kind": kind, "capture": capture, "selection": selection,
                                                  "text_encoding": text_encoding}).encode()).hexdigest()
    source_count, selected_count, unqualified_count, identities = 0, 0, 0, set()

    def rows():
        nonlocal source_count, selected_count, unqualified_count
        for item in records:
            if item["ordinal"] != source_count:
                raise ValueError("SAM original record ordinals are not contiguous")
            source_count += 1
            fields = item["fields"]
            if kind == "opportunities" and not _selected(fields, selection):
                continue
            selected_count += 1
            native_id = _clean_exclusion_value("native_id", item["native_id"]) if kind == "exclusions" else item["native_id"]
            identities.add(native_id)
            public_fields = _scrub_opportunity_fields(fields) if kind == "opportunities" else fields
            raw = _json(public_fields)
            uncertain = [name for name, value in public_fields.items()
                         if text_encoding == "latin-1" and not value.isascii()]
            unqualified_count += bool(uncertain)
            projected = (
                {column: _clean_exclusion_value(column, fields.get(native)) for column, native in FIELDS[kind].items()}
                if kind == "exclusions"
                else {column: public_fields.get(native) for column, native in FIELDS[kind].items()}
            )
            yield {
                "snapshot_id": snapshot_id, "native_id": native_id,
                "source_url": capture["request_url"], "source_sha256": capture["response_sha256"],
                "observed_at": capture["observed_at"], "snapshot_date": snapshot_date,
                "text_encoding": text_encoding,
                "text_interpretation_status": "byte-preserving-unqualified" if uncertain else "decoded-exact",
                "unqualified_text_fields_json": _json(uncertain),
                "member_name": item.get("member_name"), "member_sha256": item.get("member_sha256"),
                "source_ordinal": item["ordinal"], "source_line_start": item["line_start"],
                "source_line_end": item["line_end"],
                "source_locator_json": _json({key: item[key] for key in ["ordinal", "line_start", "line_end"]}),
                "raw_fields_json": raw, "record_content_sha256": "sha256:" + hashlib.sha256(raw.encode()).hexdigest(),
                **projected,
            }

    table = TABLES[kind]
    path = write_rows(rows(), output_dir / (table + ".parquet"), SCHEMAS[table], layout=table_layout(table))
    summary = {
        "snapshot_id": snapshot_id, "source_kind": kind, "source_url": capture["request_url"],
        "source_sha256": capture["response_sha256"], "observed_at": capture["observed_at"],
        "snapshot_date": snapshot_date, "selection_json": _json(selection), "source_rows": source_count,
        "text_encoding": text_encoding,
        "selected_rows": selected_count, "distinct_native_ids": len(identities),
        "unqualified_text_rows": unqualified_count,
        "coverage_limit": ("All rows of the selected public active-exclusions file; no inactive history or registration inference."
                           if kind == "exclusions" else
                           "All rows of the selected public active-opportunities CSV; amendments retained, API-only attachments and all-version history are omitted."
                           if selection == ALL_PUBLIC_EXTRACT else
                           "Declared agency/posted-date rows in one public file; amendments retained, no all-version or attachment custody claim."),
    }
    summary_path = write_rows([summary], output_dir / (SNAPSHOTS[kind] + ".parquet"), SNAPSHOT_SCHEMA)
    return [path, summary_path], summary
