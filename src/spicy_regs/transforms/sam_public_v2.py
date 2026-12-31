"""Keyless SAM.gov Entity Management Public V2 monthly ZIP downloader and parser.

Uses the public ``fileextractservices`` endpoint (no ``SAM_API_KEY`` required),
handles both single-ZIP and nested double-ZIP archives with true decompressed-byte
enforcement, requires valid ``BOF PUBLIC V2`` / ``EOF PUBLIC V2`` control records,
enforces consistent column width across the stream, and emits v4-shaped entity
dicts matching :func:`spicy_regs.transforms.build_sam_entities._shape`.

Column indices and code tables follow GSA's official *SAM Entity Management
Public V2 Extract Layout* (Version 1.5+, 1-based column order, pipe-delimited,
trailing ``!end``) and the *SAM.gov Functional Data Dictionary*.
"""

from __future__ import annotations

import io
import re
import zipfile
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from datetime import date, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import IO, Any

import httpx

from spicy_regs.transforms.build_sam_entities import clean_entity_url

PUBLIC_V2_DOMAIN = "Entity Registration/Public V2"
PUBLIC_V2_BASE_URL = "https://sam.gov/api/prod/fileextractservices/v1/api"
PUBLIC_V2_LIST_URL = f"{PUBLIC_V2_BASE_URL}/listfiles?domain=Entity%20Registration/Public%20V2&privacy=Public"
PUBLIC_V2_LIST_HEADERS = {
    "Accept": "application/hal+json",
    "User-Agent": "spicy-regs/1.0",
}
# Advertise HAL+JSON while accepting binary ZIP media types to avoid HTTP 406.
PUBLIC_V2_DOWNLOAD_HEADERS = {
    "Accept": "application/hal+json, */*;q=0.8",
    "User-Agent": "spicy-regs/1.0",
}
PUBLIC_V2_FILENAME_RE = re.compile(r"^SAM_PUBLIC_UTF-8_MONTHLY_V2_([0-9]{8})\.ZIP$")
PUBLIC_V2_MAX_ZIP_BYTES = 2 * 1024**3
PUBLIC_V2_MAX_DECODED_BYTES = 8 * 1024**3
PUBLIC_V2_MAX_RECORD_BYTES = 1024 * 1024
PUBLIC_V2_TIMEOUT = httpx.Timeout(300.0, connect=30.0)
_STREAM_CHUNK = 1024 * 1024
# GSA Public V2 v1.5 carries 141 data columns before the trailing "|!end" (col 142).
_MIN_COLUMNS = 141

# Purpose of registration codes from GSA Entity Management Public V2 layout (col 7).
PURPOSE_CODES = {
    "Z1": "Federal Assistance Awards",
    "Z2": "All Awards",
    "Z3": "Intergovernmental Transactions Only",
    "Z4": "Federal Assistance Awards & IGT",
    "Z5": "All Awards & IGT",
}
# Official SAM.gov Functional Data Dictionary Entity Structure codes (col 28).
ENTITY_STRUCTURE_CODES = {
    "2A": "U.S. Government Entity",
    "2J": "Sole Proprietorship",
    "2K": "Partnership or Limited Liability Partnership",
    "2L": "Corporate Entity (Not Tax Exempt)",
    "8H": "Corporate Entity (Tax Exempt)",
    "CY": "Country - Foreign Government",
    "X6": "International Organization",
    "ZZ": "Other",
}
_EXTRACT_STATUS = {"A": "Active", "E": "Expired"}

# 0-based indices derived from 1-based column positions in GSA Public V2 v1.5 layout.
_COL_UEI = 0  # col 1: UNIQUE ENTITY IDENTIFIER (SAM)
_COL_EFT = 2  # col 3: ENTITY EFT INDICATOR
_COL_CAGE = 3  # col 4: CAGE CODE
_COL_EXTRACT_CODE = 5  # col 6: SAM EXTRACT CODE (A/E in monthly file)
_COL_PURPOSE = 6  # col 7: PURPOSE OF REGISTRATION
_COL_INITIAL_REG_DATE = 7  # col 8: INITIAL REGISTRATION DATE (YYYYMMDD)
_COL_EXPIRATION_DATE = 8  # col 9: REGISTRATION EXPIRATION DATE (YYYYMMDD)
_COL_LAST_UPDATE_DATE = 9  # col 10: LAST UPDATE DATE (YYYYMMDD)
_COL_ACTIVATION_DATE = 10  # col 11: ACTIVATION DATE (YYYYMMDD)
_COL_LEGAL_NAME = 11  # col 12: LEGAL BUSINESS NAME
_COL_DBA_NAME = 12  # col 13: DBA NAME
_COL_CITY = 17  # col 18: PHYSICAL ADDRESS CITY
_COL_STATE = 18  # col 19: PHYSICAL ADDRESS PROVINCE OR STATE
_COL_ZIP = 19  # col 20: PHYSICAL ADDRESS ZIP/POSTAL CODE
_COL_COUNTRY = 21  # col 22: PHYSICAL ADDRESS COUNTRY CODE
_COL_CONGRESSIONAL_DISTRICT = 22  # col 23: ENTITY CONGRESSIONAL DISTRICT
_COL_ENTITY_URL = 26  # col 27: ENTITY URL
_COL_ENTITY_STRUCTURE = 27  # col 28: ENTITY STRUCTURE (2-char code)
_COL_PRIMARY_NAICS = 32  # col 33: PRIMARY NAICS
_COL_EXCLUSION_FLAG = 115  # col 116: EXCLUSION STATUS FLAG


def _validate_calendar_token(token: str, *, context: str) -> str:
    from spicy_docs.sources.sam_extract import SamExtractError

    try:
        datetime.strptime(token, "%Y%m%d")
    except ValueError as error:
        raise SamExtractError(f"Invalid calendar date in {context}: {token!r}") from error
    return token


def public_v2_filename(as_of: date) -> str:
    """Monthly Public V2 UTF-8 ZIP filename for ``as_of``."""
    return f"SAM_PUBLIC_UTF-8_MONTHLY_V2_{as_of.strftime('%Y%m%d')}.ZIP"


def public_v2_download_url(filename: str) -> str:
    """Build and validate the keyless SAM Public V2 download URL for ``filename``."""
    from spicy_docs.sources.sam_extract import SamExtractError

    match = PUBLIC_V2_FILENAME_RE.fullmatch(filename)
    if match is None:
        raise SamExtractError(f"Unsupported SAM Public V2 filename: {filename!r}")
    _validate_calendar_token(match.group(1), context=f"SAM Public V2 filename {filename!r}")
    return f"{PUBLIC_V2_BASE_URL}/download/Entity%20Registration/Public%20V2/{filename}?privacy=Public"


def select_latest_public_v2(payload: Mapping[str, Any]) -> dict[str, Any]:
    """Select the newest Public V2 UTF-8 monthly archive from SAM's ``listfiles`` HAL JSON."""
    from spicy_docs.sources.sam_extract import SamExtractError

    embedded = payload.get("_embedded") if isinstance(payload, Mapping) else None
    rows = embedded.get("customS3ObjectSummaryList") if isinstance(embedded, Mapping) else None
    if not isinstance(rows, list):
        raise SamExtractError("SAM Public V2 listing response has an unexpected shape")
    candidates: list[tuple[tuple[str, str, str], dict[str, Any]]] = []
    for row in rows:
        if not isinstance(row, Mapping) or row.get("privacy") != "Public":
            continue
        name = row.get("displayKey")
        if not isinstance(name, str):
            continue
        match = PUBLIC_V2_FILENAME_RE.fullmatch(name)
        if match is None:
            continue
        token = _validate_calendar_token(match.group(1), context=f"SAM Public V2 listing entry {name!r}")
        candidates.append(((token, str(row.get("dateModified") or ""), name), dict(row)))
    if not candidates:
        raise SamExtractError("SAM Public V2 listing returned no monthly UTF-8 archives")
    return max(candidates, key=lambda item: item[0])[1]


def _check_auth_status(status_code: int, *, context: str) -> None:
    from spicy_docs.sources.sam_extract import SamExtractError

    if status_code in (401, 403):
        raise SamExtractError(
            f"SAM {context} refused with HTTP {status_code}; verify access (keyless Public V2 requires no API key)"
        )
    if status_code != 200:
        raise SamExtractError(f"SAM {context} failed with HTTP {status_code}")


def _stream_download(
    client: httpx.Client,
    url: str,
    *,
    dest_path: Path,
    max_bytes: int,
    context: str,
) -> int:
    from spicy_docs.sources.sam_extract import SamExtractError

    size = 0
    staged = dest_path.with_name(f".{dest_path.name}.partial")
    try:
        with client.stream("GET", url, headers=PUBLIC_V2_DOWNLOAD_HEADERS) as response:
            if response.status_code == 404:
                return -1
            _check_auth_status(response.status_code, context=context)
            with staged.open("wb") as out:
                for chunk in response.iter_bytes(_STREAM_CHUNK):
                    size += len(chunk)
                    if size > max_bytes:
                        raise SamExtractError(f"SAM {context} exceeded max_bytes ({max_bytes:,})")
                    out.write(chunk)
        if size == 0:
            raise SamExtractError(f"SAM {context} returned an empty response body")
        staged.replace(dest_path)
    finally:
        staged.unlink(missing_ok=True)
    return size


def download_public_v2_archive(
    dest_path: Path,
    *,
    filename: str | None = None,
    as_of_date: date | None = None,
    probe_days: int = 0,
    transport: httpx.BaseTransport | None = None,
    max_bytes: int = PUBLIC_V2_MAX_ZIP_BYTES,
) -> tuple[Path, str, str]:
    """Download a keyless SAM Public V2 monthly ZIP to ``dest_path``.

    Returns ``(dest_path, filename, download_url)``. Uses ``filename`` directly,
    probes backwards from ``as_of_date`` up to ``probe_days`` on HTTP 404, or
    discovers the latest file via ``listfiles``.
    """
    from spicy_docs.sources.sam_extract import SamExtractError

    if probe_days < 0:
        raise ValueError("probe_days must be non-negative")
    dest_path = Path(dest_path)
    dest_path.parent.mkdir(parents=True, exist_ok=True)
    with httpx.Client(timeout=PUBLIC_V2_TIMEOUT, follow_redirects=True, transport=transport) as client:
        if filename is not None:
            url = public_v2_download_url(filename)
            size = _stream_download(client, url, dest_path=dest_path, max_bytes=max_bytes, context="Public V2 download")
            if size < 0:
                raise SamExtractError(f"SAM Public V2 archive not found (HTTP 404): {filename}")
            return dest_path, filename, url

        if as_of_date is not None:
            for offset in range(probe_days + 1):
                candidate = public_v2_filename(as_of_date - timedelta(days=offset))
                url = public_v2_download_url(candidate)
                size = _stream_download(
                    client, url, dest_path=dest_path, max_bytes=max_bytes, context="Public V2 download"
                )
                if size > 0:
                    return dest_path, candidate, url
            raise SamExtractError(
                f"SAM Public V2 archive not found within {probe_days + 1} day(s) ending {as_of_date.isoformat()}"
            )

        listing_resp = client.get(PUBLIC_V2_LIST_URL, headers=PUBLIC_V2_LIST_HEADERS)
        _check_auth_status(listing_resp.status_code, context="Public V2 listing")
        try:
            payload = listing_resp.json()
        except ValueError as error:
            raise SamExtractError("SAM Public V2 listing response is not valid JSON") from error
        selected = select_latest_public_v2(payload)
        chosen_name = str(selected["displayKey"])
        url = public_v2_download_url(chosen_name)
        size = _stream_download(client, url, dest_path=dest_path, max_bytes=max_bytes, context="Public V2 download")
        if size < 0:
            raise SamExtractError(f"SAM Public V2 archive listed but missing (HTTP 404): {chosen_name}")
        return dest_path, chosen_name, url


def _single_zip_member(archive: zipfile.ZipFile, *, label: str) -> zipfile.ZipInfo:
    from spicy_docs.sources.sam_extract import SamExtractError

    members = [info for info in archive.infolist() if not info.is_dir()]
    if len(members) != 1:
        raise SamExtractError(f"{label} requires exactly one non-directory member, found {len(members)}")
    member = members[0]
    parts = Path(member.filename).parts
    if member.filename.startswith(("/", "\\")) or ".." in parts:
        raise SamExtractError(f"{label} contains an unsafe member path: {member.filename!r}")
    return member


def _copy_bounded(src: IO[bytes], dst: IO[bytes], *, max_bytes: int, label: str) -> int:
    from spicy_docs.sources.sam_extract import SamExtractError

    copied = 0
    while chunk := src.read(_STREAM_CHUNK):
        copied += len(chunk)
        if copied > max_bytes:
            raise SamExtractError(f"{label} exceeds max_decoded_bytes ({max_bytes:,})")
        dst.write(chunk)
    return copied


class _BoundedByteReader(io.RawIOBase):
    """Count actual decompressed bytes read, guarding against spoofed ZIP ``file_size`` headers."""

    def __init__(self, stream: IO[bytes], *, max_bytes: int, label: str) -> None:
        self._stream = stream
        self._max_bytes = max_bytes
        self._label = label
        self._read_bytes = 0

    def readable(self) -> bool:
        return True

    def _charge(self, data: bytes) -> bytes:
        from spicy_docs.sources.sam_extract import SamExtractError

        self._read_bytes += len(data)
        if self._read_bytes > self._max_bytes:
            raise SamExtractError(f"{self._label} exceeds max_decoded_bytes ({self._max_bytes:,})")
        return data

    def read(self, size: int = -1) -> bytes:
        chunk = self._stream.read(size if size is not None and size >= 0 else _STREAM_CHUNK)
        return self._charge(chunk)

    def readinto(self, buffer: Any) -> int:
        data = self.read(len(buffer))
        length = len(data)
        buffer[:length] = data
        return length


@contextmanager
def open_public_v2_data_stream(
    archive_path: Path,
    *,
    max_decoded_bytes: int = PUBLIC_V2_MAX_DECODED_BYTES,
) -> Iterator[tuple[IO[bytes], str]]:
    """Open the UTF-8 ``.dat``/``.txt`` stream from a single- or double-ZIP Public V2 archive."""
    from spicy_docs.sources.sam_extract import SamExtractError

    if type(max_decoded_bytes) is not int or max_decoded_bytes <= 0:
        raise ValueError("max_decoded_bytes must be a positive integer")
    try:
        with zipfile.ZipFile(archive_path) as outer:
            outer_member = _single_zip_member(outer, label="SAM Public V2 outer ZIP")
            outer_name = outer_member.filename
            if outer_name.lower().endswith(".zip"):
                with TemporaryDirectory(prefix="sam-v2-inner-") as scratch:
                    inner_path = Path(scratch) / "inner.zip"
                    with outer.open(outer_member) as src, inner_path.open("wb") as dst:
                        _copy_bounded(src, dst, max_bytes=max_decoded_bytes, label="SAM Public V2 inner ZIP")
                    try:
                        with zipfile.ZipFile(inner_path) as inner:
                            inner_member = _single_zip_member(inner, label="SAM Public V2 inner ZIP")
                            inner_name = inner_member.filename
                            if not inner_name.lower().endswith((".dat", ".txt")):
                                raise SamExtractError(
                                    f"SAM Public V2 inner ZIP member must be .dat/.txt, got {inner_name!r}"
                                )
                            if inner_member.file_size > max_decoded_bytes:
                                raise SamExtractError(
                                    f"SAM Public V2 data file exceeds max_decoded_bytes ({max_decoded_bytes:,})"
                                )
                            with inner.open(inner_member) as data_stream:
                                wrapped = io.BufferedReader(
                                    _BoundedByteReader(
                                        data_stream,
                                        max_bytes=max_decoded_bytes,
                                        label="SAM Public V2 data file",
                                    )
                                )
                                yield wrapped, inner_name
                    except zipfile.BadZipFile as error:
                        raise SamExtractError("SAM Public V2 inner ZIP is malformed") from error
                return

            if not outer_name.lower().endswith((".dat", ".txt")):
                raise SamExtractError(f"SAM Public V2 ZIP member must be .zip, .dat, or .txt, got {outer_name!r}")
            if outer_member.file_size > max_decoded_bytes:
                raise SamExtractError(f"SAM Public V2 data file exceeds max_decoded_bytes ({max_decoded_bytes:,})")
            with outer.open(outer_member) as data_stream:
                wrapped = io.BufferedReader(
                    _BoundedByteReader(
                        data_stream,
                        max_bytes=max_decoded_bytes,
                        label="SAM Public V2 data file",
                    )
                )
                yield wrapped, outer_name
    except zipfile.BadZipFile as error:
        raise SamExtractError("SAM Public V2 archive is malformed") from error


def _parse_control_count(line: str, prefix: str) -> int:
    from spicy_docs.sources.sam_extract import SamExtractError

    # Example: "BOF PUBLIC V2 00000000 20261005 0905712 0008359"
    parts = line.split()
    if len(parts) < 6 or parts[0] != prefix or parts[1] != "PUBLIC" or parts[2] != "V2":
        raise SamExtractError(f"Malformed SAM Public V2 {prefix} control line: {line!r}")
    count_token = parts[5]
    if not count_token.isascii() or not count_token.isdigit():
        raise SamExtractError(f"Invalid record count in SAM Public V2 {prefix} line: {line!r}")
    return int(count_token)


def _yyyymmdd_to_iso(value: str) -> str | None:
    from spicy_docs.sources.sam_extract import SamExtractError

    text = value.strip()
    if not text or text == "00000000":
        return None
    if re.fullmatch(r"[0-9]{8}", text) is None:
        raise SamExtractError(f"Unsupported SAM Public V2 date value: {value!r}")
    try:
        return datetime.strptime(text, "%Y%m%d").date().isoformat()
    except ValueError as error:
        raise SamExtractError(f"Invalid calendar date in SAM Public V2 extract: {value!r}") from error


def _blank_to_none(value: str) -> str | None:
    text = value.strip()
    return text or None


def _parse_record_line(line: str, *, expected_columns: int | None) -> tuple[dict[str, Any], int]:
    from spicy_docs.sources.sam_extract import SamExtractError

    if not line.endswith("|!end"):
        raise SamExtractError("SAM Public V2 record is missing its |!end terminator")
    body = line[:-5]
    fields = body.split("|")
    width = len(fields)
    if width < _MIN_COLUMNS:
        raise SamExtractError(f"SAM Public V2 record has {width} columns, expected at least {_MIN_COLUMNS}")
    if expected_columns is not None and width != expected_columns:
        raise SamExtractError(
            f"SAM Public V2 record column width drifted from {expected_columns} to {width} "
            "(possible embedded pipe delimiter)"
        )
    uei = fields[_COL_UEI].strip()
    if not uei:
        raise SamExtractError("SAM Public V2 record lacks a nonempty UEI")
    extract_code = fields[_COL_EXTRACT_CODE].strip()
    purpose_code = fields[_COL_PURPOSE].strip()
    structure_code = fields[_COL_ENTITY_STRUCTURE].strip()
    raw_exclusion = fields[_COL_EXCLUSION_FLAG].strip().upper()
    # Public V2 uses 'D' for excluded and blank otherwise; API v4 publishes 'Y'/'N'.
    exclusion_flag = "Y" if raw_exclusion == "D" else ("N" if raw_exclusion == "" else raw_exclusion)
    entity = {
        "entityRegistration": {
            "ueiSAM": uei,
            "entityEFTIndicator": _blank_to_none(fields[_COL_EFT]),
            "cageCode": _blank_to_none(fields[_COL_CAGE]),
            "legalBusinessName": _blank_to_none(fields[_COL_LEGAL_NAME]),
            "dbaName": _blank_to_none(fields[_COL_DBA_NAME]),
            "registrationStatus": _EXTRACT_STATUS.get(extract_code, _blank_to_none(extract_code)),
            "registrationDate": _yyyymmdd_to_iso(fields[_COL_INITIAL_REG_DATE]),
            "registrationExpirationDate": _yyyymmdd_to_iso(fields[_COL_EXPIRATION_DATE]),
            "lastUpdateDate": _yyyymmdd_to_iso(fields[_COL_LAST_UPDATE_DATE]),
            "activationDate": _yyyymmdd_to_iso(fields[_COL_ACTIVATION_DATE]),
            "exclusionStatusFlag": exclusion_flag,
            "purposeOfRegistrationDesc": PURPOSE_CODES.get(purpose_code, _blank_to_none(purpose_code)),
        },
        "coreData": {
            "entityInformation": {"entityURL": clean_entity_url(fields[_COL_ENTITY_URL])},
            "physicalAddress": {
                "city": _blank_to_none(fields[_COL_CITY]),
                "stateOrProvinceCode": _blank_to_none(fields[_COL_STATE]),
                "zipCode": _blank_to_none(fields[_COL_ZIP]),
                "countryCode": _blank_to_none(fields[_COL_COUNTRY]),
            },
            "congressionalDistrict": _blank_to_none(fields[_COL_CONGRESSIONAL_DISTRICT]),
            "generalInformation": {
                "entityStructureDesc": ENTITY_STRUCTURE_CODES.get(structure_code, _blank_to_none(structure_code)),
                "entityTypeDesc": None,
                "profitStructureDesc": None,
            },
        },
        "assertions": {
            "goodsAndServices": {
                "primaryNaics": _blank_to_none(fields[_COL_PRIMARY_NAICS]),
            }
        },
        "_extract_code": extract_code,
    }
    return entity, width


def iter_public_v2_entities(
    stream: IO[bytes],
    *,
    registration_status: str | None = "A",
    since_year: int | None = None,
    until_year: int | None = None,
) -> Iterator[dict[str, Any]]:
    """Stream v4-shaped entity dicts from a SAM Public V2 UTF-8 pipe-delimited file."""
    from spicy_docs.sources.sam_extract import SamExtractError

    if registration_status is not None and registration_status not in ("A", "E"):
        raise SamExtractError(f"registration_status must be 'A', 'E', or None; got {registration_status!r}")
    text_stream = io.TextIOWrapper(stream, encoding="utf-8", errors="strict", newline="")
    bof_count: int | None = None
    eof_count: int | None = None
    expected_columns: int | None = None
    total_records = 0
    buffer = ""
    try:
        for raw_line in text_stream:
            stripped = raw_line.rstrip("\r\n")
            if eof_count is not None:
                if stripped.strip():
                    raise SamExtractError("SAM Public V2 contains unexpected trailing content after EOF control line")
                continue
            if not buffer:
                if not stripped:
                    continue
                if stripped.startswith("BOF PUBLIC V2"):
                    if bof_count is not None or total_records:
                        raise SamExtractError("SAM Public V2 contains an unexpected BOF control line")
                    bof_count = _parse_control_count(stripped, "BOF")
                    continue
                if stripped.startswith("EOF PUBLIC V2"):
                    eof_count = _parse_control_count(stripped, "EOF")
                    continue
                if bof_count is None:
                    raise SamExtractError("SAM Public V2 is missing its BOF PUBLIC V2 control header")
            candidate = f"{buffer}\n{stripped}" if buffer else stripped
            if not candidate.endswith("|!end"):
                if len(candidate.encode("utf-8")) > PUBLIC_V2_MAX_RECORD_BYTES:
                    raise SamExtractError("SAM Public V2 record exceeds max record byte bound without |!end")
                buffer = candidate
                continue
            buffer = ""
            entity, expected_columns = _parse_record_line(candidate, expected_columns=expected_columns)
            total_records += 1
            extract_code = entity.pop("_extract_code")
            if registration_status is not None and extract_code != registration_status:
                continue
            reg_date = entity["entityRegistration"]["registrationDate"]
            if since_year is not None or until_year is not None:
                if not reg_date:
                    continue
                reg_year = int(reg_date[:4])
                if since_year is not None and reg_year < since_year:
                    continue
                if until_year is not None and reg_year > until_year:
                    continue
            yield entity
    except UnicodeDecodeError as error:
        raise SamExtractError("SAM Public V2 data file is not valid UTF-8") from error
    finally:
        text_stream.detach()

    if buffer:
        raise SamExtractError("SAM Public V2 ended with an incomplete record missing |!end")
    if bof_count is None:
        raise SamExtractError("SAM Public V2 is empty or missing its BOF PUBLIC V2 control header")
    if eof_count is None:
        raise SamExtractError("SAM Public V2 is missing its EOF PUBLIC V2 control trailer")
    if eof_count != bof_count:
        raise SamExtractError(f"SAM Public V2 BOF count ({bof_count:,}) disagrees with EOF count ({eof_count:,})")
    if total_records != bof_count:
        raise SamExtractError(
            f"SAM Public V2 record count ({total_records:,}) disagrees with control count ({bof_count:,})"
        )
