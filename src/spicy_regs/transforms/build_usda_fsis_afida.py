"""Build a public FSIS directory and county-level AFIDA disclosures from private source files."""

from __future__ import annotations

import codecs
from collections.abc import Iterable, Iterator, Mapping
import csv
from decimal import Decimal
import io
from itertools import tee
from math import isfinite
from pathlib import Path
import re
from tempfile import TemporaryDirectory
from typing import Any
import unicodedata

import pyarrow as pa
from spicy_docs.sources import usda_fsis_afida as reader

from spicy_regs.identifiers import FSIS_EST_NUMBER_PATTERN
from spicy_regs.transforms.usda_parquet import (
    CT_LEGACY_COUNTY_FIPS,
    CT_MODERN_PLANNING_REGION_FIPS,
    STATE_ABBR_TO_FIPS,
    STATE_FIPS_TO_INFO,
    STATE_NAME_TO_FIPS,
    write_sorted_usda_table,
)

FAMILY = "usda-fsis-afida"
FSIS_TABLE = "fsis_mpi_establishments"
AFIDA_TABLE = "afida_foreign_land_county"
VOLUNTARY_ACTIVITIES = {
    "is_meat_slaughter": "voluntary slaughter - meat",
    "is_poultry_slaughter": "voluntary slaughter - poultry",
    "is_meat_processing": "voluntary processing - meat",
    "is_poultry_processing": "voluntary processing - poultry",
}
ACTIVITY_FLAGS = (*VOLUNTARY_ACTIVITIES, "is_egg_product")
SCHEMAS = {
    FSIS_TABLE: pa.schema(
        [
            pa.field("establishment_key", pa.string(), nullable=False),
            pa.field("fsis_est_number", pa.string()),
            pa.field("company", pa.string()),
            pa.field("state_abbr", pa.string()),
            pa.field("county_fips", pa.string()),
            pa.field("county_fips_2022", pa.string()),
            pa.field("zip5", pa.string()),
            pa.field("size_class", pa.string()),
            *(pa.field(name, pa.bool_(), nullable=False) for name in ACTIVITY_FLAGS),
            pa.field("source_sha256", pa.string(), nullable=False),
        ]
    ),
    AFIDA_TABLE: pa.schema(
        [
            pa.field("holding_key", pa.string(), nullable=False),
            pa.field("report_year", pa.int16(), nullable=False),
            pa.field("county_fips", pa.string(), nullable=False),
            pa.field("county_fips_2020", pa.string()),
            pa.field("investor_country_code", pa.string()),
            pa.field("filing_rows", pa.int64(), nullable=False),
            pa.field("acres", pa.float64(), nullable=False),
            pa.field("value_usd", pa.decimal128(24, 2)),
            pa.field("source_sha256", pa.string(), nullable=False),
        ]
    ),
}

# The pinned reader predates the directory's FIPS Code and AFIDA's Number of Acres
# headings. Map only the fields we need, before the reader can see owner or contact data.
_MPI_COLUMNS = {
    "est_number": ("establishment_number", "est_number", "estnumber", "est_no", "establishment_id"),
    "company": ("company", "company_name", "establishment_name"),
    "state": ("state", "state_abbr", "st"),
    "county_fips": ("fips_code", "county_fips", "countyfips", "fips", "state_county_fips"),
    "zip": ("zip", "zip_code", "zipcode", "postal_code", "postalcode"),
    "size": ("size", "size_class", "haccp_size"),
    "activities": ("activities", "activity"),
}
_AFIDA_COLUMNS = {
    "county_fips": _MPI_COLUMNS["county_fips"],
    "state_fips": ("state_fips", "statefips", "st_fips"),
    "state": _MPI_COLUMNS["state"],
    "report_year": ("report_year", "year", "as_of_year"),
    "country_of_investor": ("country_code", "investor_country_code"),
    "acres": ("number_of_acres", "acres", "total_acres", "foreign_held_acres", "afida_acres"),
    "value_usd": ("current_value", "value_usd", "value", "total_value", "market_value"),
}
# Bare COMPANY can be a sole proprietor's trade name, as in "John Smith Company".
_LEGAL_SUFFIX = re.compile(r"\b(?:LLC|PLLC|LLP|INC|INCORPORATED|CORP|CORPORATION|LTD|LIMITED|LP|COOPERATIVE|COOP)$")
_TYPE_HINTS = frozenset(
    key.replace("_", "")
    for key in (
        "entity_type", "owner_type", "owner_entity_type", "owner_entity_class", "company_type",
        "business_type", "legal_structure", "ownership_type", "type_of_ownership", "type_of_owner",
    )
)
_PRIVATE = re.compile(
    r"\b(?:SOLE\w*|PROPRIETOR\w*|INDIVIDUAL\w*|PERSONS?|TRUST|TRUSTEE|ESTATE|OWNER|ATTN|PRESIDENT|CEO|MANAGER|"
    r"HUSBAND|WIFE|MARRIED|JOINT|(?:IR)?REVOCABLE|LIVING|HEIRS|DECEDENT|"
    r"M\.?D\.?|PH\.?D\.?|D\.?D\.?S\.?|ET\s+AL|ESQ|MR|MRS|MS|DR|JR|SR|"
    r"C[\s./_-]+O|[AF][\s./_-]*K[\s./_-]*A|[OF][\s./_-]*B[\s./_-]*O|"
    r"D[\W_]*B[\W_]*A|T[\W_]+A|DOING\s+BUSINESS\s+AS|TRADING\s+AS|CARE\s+OF)\b|[@/]|\d{3}",
    re.I,
)


def _is_owner_type(key: object) -> bool:
    return reader._canonical_header_key(key).replace("_", "") in _TYPE_HINTS


def _private_owner_type(value: object) -> bool:
    hint = unicodedata.normalize("NFKC", str(value or "")).upper().replace("_", " ")
    return "FAMILY" in hint or bool(_PRIVATE.search(hint))


def _corporate_name(rec: Mapping[str, Any]) -> str | None:
    """A food-industry word or an upstream 'organization' flag cannot prove incorporation."""
    if rec.get("company_entity_class") != "organization" or any(
        _private_owner_type(value) for key, value in rec.items() if _is_owner_type(key)
    ):
        return None
    name, kind = reader.classify_and_redact_food_or_land_entity(rec.get("company"))
    if not name or kind != "organization":
        return None
    caption = unicodedata.normalize("NFKC", name).upper().strip()
    # Check C.O. and other mixed captions before collapsing dotted legal suffixes.
    if _PRIVATE.search(caption):
        return None
    normalized = caption.replace(".", "")
    if normalized != caption and _PRIVATE.search(normalized):
        return None
    suffix = _LEGAL_SUFFIX.search(normalized)
    if not suffix:
        return None
    # Permit the comma in "Blue River, Inc." but reject "Doe, Jane, LLC".
    base = normalized[:suffix.start()].rstrip().removesuffix(",").rstrip()
    if not base or "," in base:
        return None
    return name


def _encoding(source: Path | bytes) -> str:
    """Detect legacy Windows CSVs before emitting any rows. Workbook readers ignore this setting."""
    with io.BytesIO(source) if isinstance(source, bytes) else source.open("rb") as stream:
        chunk = stream.read(65536)
        if chunk.startswith((b"PK\x03\x04", b"\xd0\xcf\x11\xe0")):
            return "utf-8-sig"
        decode = codecs.getincrementaldecoder("utf-8-sig")().decode
        try:
            while chunk:
                decode(chunk)
                chunk = stream.read(65536)
            decode(b"", final=True)
        except UnicodeDecodeError:
            return "cp1252"
        return "utf-8-sig"


def _records(source: Path | bytes, *, report_year: int | None = None) -> Iterator[dict[str, Any]]:
    """Adapt official headings in bounded batches using the pinned reader's protected workbook stream."""
    mpi = report_year is None
    columns = _MPI_COLUMNS if mpi else _AFIDA_COLUMNS
    required = ("est_number", "company") if mpi else ("county_fips", "acres")
    if (len(source) if isinstance(source, bytes) else source.stat().st_size) > reader.MAX_ARCHIVE_BYTES:
        raise ValueError("USDA input exceeds archive byte limit")
    label = "FSIS MPI" if mpi else "AFIDA"
    with reader._open_tabular_rows(source, label=label, encoding=_encoding(source)) as rows:
        # The reader's column map keeps the last occurrence of each header. Inspect every
        # owner-type column, including aliases that normalize to the same name.
        scan, rows = tee(rows)
        header, header_number = reader._locate_header_row(
            scan, required_groups={k: columns[k] for k in required}, dataset=label
        )
        del scan  # Limit buffering to the reader's bounded header search.
        labels = next(cells for number, cells in rows if number == header_number)
        owner_types = [i for i, key in enumerate(labels) if _is_owner_type(key)]
        buf = io.StringIO(newline="")
        writer = csv.writer(buf)
        writer.writerow(columns)
        count = 0
        for number, cells in rows:
            if not any(str(v).strip() for v in cells if v is not None):
                continue
            record = {key: reader._cell(cells, header, *aliases) for key, aliases in columns.items()}
            if mpi:
                # Check all hints before discarding private columns, even if another says "Corporation".
                if any(_private_owner_type(cells[i]) for i in owner_types if i < len(cells)):
                    record["company"] = None
                # Never let the reader extract digits from a phone number or an address.
                if not re.fullmatch(r"(?:[0-9]{4,5}(?:-[0-9]{4})?|[0-9]{8,9})(?:\.0+)?", str(record["zip"]).strip()):
                    record["zip"] = None
            state = str(record["state"] or "").strip().casefold()
            if state in STATE_NAME_TO_FIPS:
                record["state"] = STATE_FIPS_TO_INFO[STATE_NAME_TO_FIPS[state]][0]
            raw_fips = reader._clean_text(record["county_fips"])
            if raw_fips is not None and not re.fullmatch(r"[0-9]{1,5}(?:\.0+)?", raw_fips):
                raise ValueError(f"Invalid county FIPS at row {number}")
            record["county_fips"] = raw_fips
            writer.writerow(record.values())
            count += 1
            if buf.tell() > 8 * 1024 * 1024:
                raise ValueError("USDA normalized batch exceeds byte budget")
            if count % 1000 == 0:
                yield from _parse_batch(buf, report_year)
                buf.seek(0)
                buf.truncate()
                writer.writerow(columns)
        if count % 1000:
            yield from _parse_batch(buf, report_year)


def _parse_batch(buf: io.StringIO, report_year: int | None) -> Iterator[dict[str, Any]]:
    data = buf.getvalue().encode()
    if report_year is None:
        yield from reader.iter_fsis_mpi_directory(data, include_street_address=False)
    else:
        yield from reader.iter_afida_county_holdings(data, report_year=report_year)


def _county(rec: Mapping[str, Any]) -> str | None:
    code = str(rec.get("county_fips") or "")
    if not code:
        return None
    state_abbr = rec.get("state_abbr")
    state = STATE_ABBR_TO_FIPS.get(state_abbr) if isinstance(state_abbr, str) else None
    state_code = rec.get("state_fips")
    if state and state_code and state_code not in ("00", state):
        raise ValueError("Conflicting USDA state codes")
    state = state or state_code
    if code.startswith("00") and state:
        code = state + code[2:]
    if (
        not re.fullmatch("[0-9]{5}", code)
        or code[:2] not in STATE_FIPS_TO_INFO
        or code[:2] == "00"
        or code[2:] in {"000", "998", "999"}
        or (state and code[:2] != state)
    ):
        raise ValueError("Invalid or inconsistent USDA county FIPS")
    return code


def transform_fsis(records: Iterable[Mapping[str, Any]], *, source_sha256: str) -> list[dict[str, Any]]:
    seen = {}
    for index, rec in enumerate(records, 1):
        grant = rec.get("fsis_est_number")
        if rec.get("fsis_est_number_erratum") or not re.fullmatch(FSIS_EST_NUMBER_PATTERN, grant or ""):
            grant = None
        key = grant.lower() if grant else f"unparsed:{index:08d}"
        fips = _county(rec)
        state = rec.get("state_abbr")
        zip5 = rec.get("zip5")
        size = str(rec.get("size_class") or "").casefold()
        activities = {label.casefold() for label in rec.get("activities") or ()}
        row = {
            "establishment_key": key,
            "fsis_est_number": grant,
            "company": _corporate_name(rec),
            "state_abbr": state if state in STATE_ABBR_TO_FIPS else None,
            "county_fips": fips,
            "county_fips_2022": None if fips in CT_LEGACY_COUNTY_FIPS else fips,
            "zip5": zip5 if re.fullmatch("[0-9]{5}", zip5 or "") and zip5 not in ("00000", "99999") else None,
            "size_class": size if size in ("very small", "small", "large") else None,
            **{flag: rec.get(flag) is True or label in activities for flag, label in VOLUNTARY_ACTIVITIES.items()},
            "is_egg_product": rec.get("is_egg_product") is True,
            "source_sha256": source_sha256,
        }
        if seen.setdefault(key, row) != row:
            raise ValueError("Conflicting duplicate FSIS establishment number")
    if not any(row["fsis_est_number"] for row in seen.values()):
        raise ValueError("No valid FSIS establishments")
    return list(seen.values())


def transform_afida(
    records: Iterable[Mapping[str, Any]], *, source_sha256: str, report_year: int
) -> list[dict[str, Any]]:
    """Aggregate interests, never redistribute an owner, address, parcel ID or free-text country field."""
    groups: dict[str, dict[str, Any]] = {}
    for rec in records:
        fips = _county(rec)
        if not fips or rec.get("report_year") != report_year:
            raise ValueError("Missing AFIDA county or inconsistent report year")
        raw = reader._clean_text(rec.get("country_of_investor"))
        country = None
        if raw and raw != "ALL FOREIGN":
            if not re.fullmatch(r"[0-9]{1,3}(?:\.0+)?", raw):
                raise ValueError("Invalid AFIDA country code")
            # The AFIDA country list has no zero code. Keep nonzero USDA residuals.
            code = raw.split(".")[0].zfill(3)
            if code != "000":
                country = code
        key = f"{fips}:{country or 'all'}"
        group = groups.setdefault(
            key,
            {
                "holding_key": key,
                "report_year": report_year,
                "county_fips": fips,
                "county_fips_2020": None if fips in CT_MODERN_PLANNING_REGION_FIPS else fips,
                "investor_country_code": country,
                "filing_rows": 0,
                "acres": Decimal(0),
                "value_usd": Decimal(0),
                "source_sha256": source_sha256,
            },
        )
        acres = rec.get("acres")
        if acres is None or not isfinite(acres) or acres < 0:
            raise ValueError("Missing or invalid AFIDA acreage")
        group["filing_rows"] += 1
        group["acres"] += acres
        value = rec.get("value_usd")
        if value is None:
            group["value_usd"] = None
        elif not isfinite(value):
            raise ValueError("Invalid AFIDA value")
        elif group["value_usd"] is not None:
            group["value_usd"] += value
    if not groups:
        raise ValueError("No AFIDA holdings")
    for group in groups.values():
        if group["investor_country_code"] and group["county_fips"] + ":all" in groups:
            raise ValueError("Overlapping AFIDA county totals and country detail")
        group["acres"] = float(group["acres"])
        if not isfinite(group["acres"]):
            raise ValueError("AFIDA acreage exceeds storage range")
        if group["value_usd"] is not None:
            group["value_usd"] = group["value_usd"].quantize(Decimal("0.01"))
    return list(groups.values())


def build_usda_fsis_afida(
    *,
    fsis_source: tuple[Path | bytes, str],
    afida_source: tuple[Path | bytes, str],
    report_year: int,
    output_dir: Path,
) -> tuple[Path, ...]:
    tables = {
        FSIS_TABLE: transform_fsis(_records(fsis_source[0]), source_sha256=fsis_source[1]),
        AFIDA_TABLE: transform_afida(
            _records(afida_source[0], report_year=report_year), source_sha256=afida_source[1], report_year=report_year
        ),
    }
    output_dir.mkdir(parents=True, exist_ok=True)
    # Check both files before replacing either table, including all row-group boundaries.
    with TemporaryDirectory(dir=output_dir) as scratch:
        for table, rows in tables.items():
            schema = SCHEMAS[table]
            write_sorted_usda_table(
                rows, Path(scratch) / f"{table}.parquet", schema, key_column=schema.names[0], max_bytes=145_000
            )
        return tuple(p.replace(output_dir / p.name) for p in sorted(Path(scratch).glob("*.parquet")))
