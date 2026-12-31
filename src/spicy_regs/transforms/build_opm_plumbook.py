"""Build deterministic Parquet table for OPM Plum Book political appointees.

Fail-closed transform enforcing that ONLY occupied political-appointee positions
(``PAS``, ``PA``, ``NA``, ``SC``) enter ``opm_plum_positions.parquet`` — career
civil-service ``CA`` and vacant seats are refused.
"""

from __future__ import annotations

import csv
import hashlib
import io
import json
import re
from collections.abc import Iterable, Iterator, Mapping
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pyarrow as pa
import pyarrow.parquet as pq

from spicy_regs.parquet_rows import write_rows

if TYPE_CHECKING:
    from spicy_docs.sources.opm_plumbook import PlumResult

TABLE = "opm_plum_positions"
OUTPUT = f"{TABLE}.parquet"

SCHEMA = pa.schema(
    [
        ("position_record_id", pa.string()),
        ("agency_name", pa.string()),
        ("organization_name", pa.string()),
        ("position_title", pa.string()),
        ("incumbent_name", pa.string()),
        ("appointment_type", pa.string()),
        ("is_senior_publishable", pa.bool_()),
        ("pay_plan", pa.string()),
        ("level_or_grade", pa.string()),
        ("tenure", pa.string()),
        ("location", pa.string()),
        ("incumbent_start_date", pa.string()),
        ("expiration_date", pa.string()),
        ("position_status", pa.string()),
        ("vacate_date", pa.string()),
        ("publication_date", pa.string()),
        ("edition_year", pa.int32()),
        ("source_edition", pa.string()),
        ("source_format", pa.string()),
        ("source_locator_json", pa.string()),
    ]
)
SCHEMAS = {TABLE: SCHEMA}


def _json_str(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def read_plum_file(path: Path) -> bytes:
    """Bound local inputs before handing them to the reader."""
    from spicy_docs.sources.opm_plumbook import MAX_PAYLOAD_BYTES

    with path.open("rb") as source:
        body = source.read(MAX_PAYLOAD_BYTES + 1)
    if len(body) > MAX_PAYLOAD_BYTES:
        raise ValueError("Plum Book file exceeds the reader's byte limit")
    return body


def read_plumbook_editions(source_dir: Path, *, observed_at: str) -> Iterator[tuple[Path, PlumResult]]:
    """Read the six retained GPO-PLUMBOOK-YYYY.pdf files one at a time, using each book's own issue date."""
    from spicy_docs.sources.opm_plumbook import PLUMBOOK_EDITIONS, parse_plumbook_pdf

    for year, edition in PLUMBOOK_EDITIONS.items():
        path = source_dir / f"{edition.package_id}.pdf"
        yield (
            path,
            parse_plumbook_pdf(
                read_plum_file(path), source_url=edition.pdf_url, edition_year=year, observed_at=observed_at
            ),
        )


def _edition(record: Mapping[str, Any], publication_date: str) -> tuple[int | None, str | None]:
    """Keep rolling OPM snapshots separate from printed editions, even in a publication year."""
    from spicy_docs.sources.opm_plumbook import official_url, plumbook_edition

    locator = record.get("source_locator") or {}
    year = record.get("edition_year", locator.get("edition_year"))
    package = locator.get("govinfo_package_id")
    if year != locator.get("edition_year", year):
        raise ValueError("Plum Book edition differs from the source locator")
    if year is not None:
        edition = plumbook_edition(year)
        if not publication_date.startswith(f"{year}-") or package not in (None, edition.package_id):
            raise ValueError("Plum Book publication date or package differs from its edition")
    elif package is not None:
        raise ValueError("Plum Book package has no edition year")
    url = locator.get("request_url")
    if url is not None:
        official_url(url)
    if year is not None and not (package or url):
        raise ValueError("Plum Book edition has no source locator")
    return year, package or url


def with_departures(records: Iterable[Mapping[str, Any]], body: bytes, source_format: str) -> list[dict[str, Any]]:
    """Add OPM's position status and vacate date, which the spicy_docs reader leaves out, from the same source row."""
    if source_format == "opm_spa_csv":
        source = list(csv.DictReader(io.StringIO(body.decode("utf-8-sig"), newline=""), strict=True))
    elif source_format == "opm_spa_json":
        decoded = json.loads(body)
        source = decoded if isinstance(decoded, list) else (
            decoded.get("positions") or decoded.get("records") or decoded.get("data"))
    else:
        return [dict(record) for record in records]  # The printed book gives neither field.
    result = []
    for record in records:
        ordinal = record["source_locator"]["ordinal"]
        row = {re.sub(r"[^a-z0-9]+", "_", str(name).lower()).strip("_"): value for name, value in source[ordinal].items()}
        status, vacated = (" ".join(str(row.get(name) or "").split()) or None for name in ("position_status", "vacate_date"))
        result.append({**record, "position_status": status, "vacate_date": _iso_date(vacated, ordinal)})
    return result


_MIN_PLUM_YEAR = 1900
_MAX_PLUM_YEAR = 2098  # 2099-12-31, 2999-12-31, and 9999-12-31 are sentinel dates.
_ZERO_DATE_SENTINELS = frozenset({"00/00/0000", "0000-00-00", "0000/00/00"})
_STRICT_DATE_FORMATS = ("%Y-%m-%d", "%m/%d/%Y", "%Y/%m/%d")
_PERMISSIVE_DATE_FORMATS = ("%Y-%m-%d", "%m/%d/%Y", "%Y/%m/%d", "%m/%d/%y")


def _clean_plum_date(
    value: object,
    *,
    ordinal: int | None = None,
    strict: bool = False,
    formats: tuple[str, ...] = _PERMISSIVE_DATE_FORMATS,
) -> str | None:
    """Parse an ISO/US OPM Plum date to YYYY-MM-DD, scrubbing impossible sentinels to None."""
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    date_token = text.split("T", 1)[0].split(" ", 1)[0]
    if date_token in _ZERO_DATE_SENTINELS:
        return None
    for form in formats:
        try:
            parsed = datetime.strptime(date_token, form).date()
        except ValueError:
            continue
        if parsed.year < _MIN_PLUM_YEAR or parsed.year > _MAX_PLUM_YEAR:
            return None
        return parsed.isoformat()
    if strict:
        # Left blank, an unread date would show someone who left as still in office.
        raise ValueError(f"OPM Plum row {ordinal} has an unreadable vacate date: {value!r}")
    return text


def _iso_date(value: str | None, ordinal: int) -> str | None:
    return _clean_plum_date(value, ordinal=ordinal, strict=True, formats=_STRICT_DATE_FORMATS)


def published_ids(table: Path) -> dict[tuple[str, int], str]:
    """Each published row's identifier, by its original file's digest and its place in that file."""
    ids = {}
    for row in pq.read_table(table, columns=["position_record_id", "source_locator_json"]).to_pylist():
        locator = json.loads(row["source_locator_json"])
        ids[locator["response_sha256"], locator["ordinal"]] = row["position_record_id"]
    return ids


def build_opm_plumbook(
    records: Iterable[Mapping[str, Any]], output_dir: Path, *, keep_ids: Mapping[tuple[str, int], str] | None = None
) -> Path:
    """Write political-appointee OPM Plum Book rows to ``opm_plum_positions.parquet``.

    ``keep_ids`` (:func:`published_ids`) keeps the identifiers of a table built from the same original. The rows must
    be exactly the published ones: a missing or an added row is refused.
    """
    from spicy_docs.sources.opm_plumbook import (
        POLITICAL_APPOINTMENT_TYPES,
        SENIOR_PUBLISHABLE_APPOINTMENT_TYPES,
        is_vacant_incumbent,
    )

    rows: list[dict[str, Any]] = []
    seen: set[str] = set()

    for rec in records:
        appt = str(rec.get("appointment_type") or "").strip().upper()
        if appt not in POLITICAL_APPOINTMENT_TYPES:
            raise ValueError(f"OPM Plum transform refuses non-political appointment_type: {appt!r}")
        incumbent = rec.get("incumbent_name")
        status = rec.get("position_status")
        if not isinstance(incumbent, str) or is_vacant_incumbent(incumbent) or (status and is_vacant_incumbent(status)):
            raise ValueError(f"OPM Plum transform refuses vacant incumbent: {incumbent!r}")
        if re.match(r"career\s+incumbent\b", incumbent.strip(), re.IGNORECASE):
            raise ValueError("OPM Plum transform refuses a career incumbent in a political position")
        agency = str(rec.get("agency_name") or "").strip()
        title = str(rec.get("position_title") or "").strip()
        pub_date = str(rec.get("publication_date") or "").strip()
        if not (agency and title and pub_date):
            raise ValueError("OPM Plum row requires agency, position title and publication date")
        year, source_edition = _edition(rec, pub_date)
        locator_json = _json_str(rec.get("source_locator") or {})

        rec_id = (
            "plum-"
            + hashlib.sha256(
                _json_str(
                    [pub_date, agency, rec.get("organization_name"), title, incumbent, appt, locator_json]
                ).encode()
            ).hexdigest()[:16]
        )
        if keep_ids is not None:
            place = (rec["source_locator"]["response_sha256"], rec["source_locator"]["ordinal"])
            if place not in keep_ids:
                raise ValueError(f"OPM Plum row {place[1]} is not in the published table")
            rec_id = keep_ids[place]
        if rec_id in seen:
            continue
        seen.add(rec_id)

        rows.append(
            {
                "position_record_id": rec_id,
                "agency_name": agency,
                "organization_name": rec.get("organization_name"),
                "position_title": title,
                "incumbent_name": incumbent.strip(),
                "appointment_type": appt,
                "is_senior_publishable": appt in SENIOR_PUBLISHABLE_APPOINTMENT_TYPES,
                "pay_plan": rec.get("pay_plan"),
                "level_or_grade": rec.get("level_or_grade"),
                "tenure": rec.get("tenure"),
                "location": rec.get("location"),
                "incumbent_start_date": _clean_plum_date(rec.get("incumbent_start_date")),
                "expiration_date": _clean_plum_date(rec.get("expiration_date")),
                "position_status": status,
                "vacate_date": _clean_plum_date(rec.get("vacate_date")),
                "publication_date": pub_date,
                "edition_year": year,
                "source_edition": source_edition,
                "source_format": str(rec.get("source_format") or "opm_spa_csv"),
                "source_locator_json": locator_json,
            }
        )

    if keep_ids is not None and len(rows) != len(keep_ids):
        raise ValueError(f"OPM Plum build has {len(rows)} rows; the published table has {len(keep_ids)}")
    out_dir = Path(output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    return write_rows(sorted(rows, key=lambda r: r["position_record_id"]), out_dir / OUTPUT, SCHEMA)
