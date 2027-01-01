"""Capture House indexes and selected PTRs, and build source-linked filing and transaction tables.

Use explicit hash-pinned index snapshots and selected PDF captures. Builds are
offline, renew every source hash and keep unsuccessful readings as report/page
facts. A build that reads the published index adds to the published tables: it
replaces what it read again and keeps every other row, IDs included. The
existing generation/evidence path owns admission and publication.
"""

from __future__ import annotations

import argparse
from collections import Counter
from dataclasses import asdict
from datetime import UTC, date, datetime
from decimal import Decimal, InvalidOperation
import hashlib
import json
from pathlib import Path
import re

import pyarrow as pa
import pyarrow.parquet as pq

from spicy_regs.generations import build_generation
from spicy_regs.native_types import described_schema
from spicy_regs.parquet_rows import write_rows
from spicy_regs.phase_log import annotate
from spicy_regs.pipelines.raw_releases import READ_INDEX_HELP, inherit_read_index, open_raw, published_table
from spicy_regs.source_evidence import CaptureEvidence

FAMILY = "house-disclosures"
INDEX = "house_disclosure_filings"
REPORTS = "house_disclosure_reports"
PAGES = "house_disclosure_pages"
TRANSACTIONS = "house_disclosure_transactions"
LINKS = "house_disclosure_amendment_links"
VERSION = "house-disclosures-v1"
#: What an index line says about a filing, without its place in the file.
LINE = ("index_year", "doc_id", "filing_type", "filing_date_raw", "prefix", "first", "last", "suffix",
        "state_district", "year_raw")
#: Of this many new reports or more, at least a quarter must be readable. The House changed its form in April 2022 and
#: no earlier report can be read; since that July no week of 10 or more fell below 57% (measured 2026-12-28). A report
#: saved as unreadable is not read again by itself, so a new form must stop the run instead.
LAYOUT_SAMPLE = 10


def _schema(strings, integers=(), dates=()):
    return pa.schema([(name, pa.string()) for name in strings.split()]
                     + [(name, pa.int64()) for name in integers]
                     + [(name, pa.date32()) for name in dates])


SCHEMAS = {
    INDEX: _schema("filing_id doc_id filing_type prefix first last suffix state_district year_raw "
                   "filing_date_raw filing_date_status report_url report_url_basis index_uri index_sha256 "
                   "observed_at raw_cells_json", ("index_year", "source_line"), ("filing_date",)),
    REPORTS: _schema("report_id filing_id doc_id source_uri source_sha256 observed_at extraction_status "
                     "refusal_reason parser_version backend backend_version model filer_name_raw "
                     "state_district_raw signed_date_raw", ("index_year", "source_bytes", "page_count", "transaction_count")),
    PAGES: _schema("page_id report_id doc_id source_uri source_sha256 page_status native_text page_locator",
                   ("page_number",)),
    TRANSACTIONS: _schema("transaction_id report_id filing_id doc_id owner_raw asset_raw ticker action_raw "
                          "native_transaction_id transaction_date_raw transaction_date_status notification_date_raw "
                          "notification_date_status amount_raw amount_status currency filing_status_raw details_raw "
                          "capital_gains_read_status source_uri source_sha256 page_locator fragments_json",
                          ("row_number", "page_number", "page_end", "amount_lower_usd", "amount_upper_usd"),
                          ("transaction_date", "notification_date")),
    LINKS: _schema("link_id original_report_id amended_report_id original_doc_id amended_doc_id "
                    "original_source_sha256 amended_source_sha256 original_page_locator amended_page_locator "
                    "link_status source_statement basis uncertainty review_sha256",
                    ("original_page_number", "amended_page_number")),
}


def _json(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _id(*values):
    return "sha256:" + hashlib.sha256(_json(values).encode()).hexdigest()


def _date(raw):
    if not raw or not raw.strip():
        return None, "blank"
    try:
        parsed = datetime.strptime(raw.strip(), "%m/%d/%Y").date()
        if not 1978 <= parsed.year <= datetime.now(UTC).year + 1:
            return None, "out_of_range"
        return parsed, "parsed"
    except ValueError:
        return None, "unparsed"


_AMOUNT_MULTIPLIERS = {"k": 1_000, "m": 1_000_000, "b": 1_000_000_000}
_MAX_INT64 = (1 << 63) - 1
_NUM_GROUPED = r"(?:[1-9][0-9]{0,2}(?:,[0-9]{3})+|0|[1-9][0-9]*)"


def _parse_usd_int(raw_number: str, suffix: str | None = None) -> int | None:
    cleaned = raw_number.replace(",", "")
    if suffix:
        try:
            scaled = Decimal(cleaned) * _AMOUNT_MULTIPLIERS[suffix.lower()]
        except InvalidOperation:
            return None
        if scaled != int(scaled):
            return None
        value = int(scaled)
    elif "." in cleaned:
        whole, frac = cleaned.split(".", 1)
        if frac != "00":
            return None
        value = int(whole)
    else:
        value = int(cleaned)
    return value if 0 <= value <= _MAX_INT64 else None


def amount_range(raw):
    """Interpret explicit House PTR dollar bounds and exact USD amounts; retain raw text unchanged."""
    value = " ".join(raw.split())
    if not value:
        return None, None, "blank", None
    normalized = re.sub(r"^Spouse/DC\s+", "", value, flags=re.IGNORECASE)
    match = re.fullmatch(rf"\$({_NUM_GROUPED}(?:\.00)?)\s*[-–—]\s*\$({_NUM_GROUPED}(?:\.00)?)", normalized)
    if match:
        lower = _parse_usd_int(match[1])
        upper = _parse_usd_int(match[2])
        if lower is not None and upper is not None and lower <= upper:
            return lower, upper, "reported_range", "USD"
    match = re.fullmatch(rf"Over\s+\$({_NUM_GROUPED}(?:\.[0-9]+)?)\s*([KMB])?", normalized, re.IGNORECASE)
    if match:
        lower = _parse_usd_int(match[1], match[2])
        # Lower bound is exclusive; never manufacture an inclusive amount.
        if lower is not None and lower > 0:
            return lower, None, "reported_exclusive_lower_bound", "USD"
    match = re.fullmatch(rf"\$({_NUM_GROUPED})(?:\.([0-9]{{2}}))?", normalized)
    if match:
        whole = int(match[1].replace(",", ""))
        cents = match[2]
        if whole > _MAX_INT64:
            return None, None, "unparsed", None
        if cents is None or cents == "00":
            return whole, whole, "reported_exact", "USD"
        if whole + 1 > _MAX_INT64:
            return None, None, "unparsed", None
        # Preserve exact cents in amount_raw without truncating or fabricating a rounded integer.
        return whole, whole + 1, "reported_exact_subdollar_bounds", "USD"
    return None, None, "unparsed", None


def _original(store, source):
    from spicy_docs.sources.house_disclosures import MAX_BYTES

    if type(source.get("bytes")) is not int or not 0 < source["bytes"] <= MAX_BYTES:
        raise ValueError("House source selection lacks a bounded original byte size")
    with store.open(source["sha256"]) as stream:
        body = stream.read(source["bytes"] + 1)
    if len(body) != source["bytes"] or "sha256:" + hashlib.sha256(body).hexdigest() != source["sha256"]:
        raise ValueError("House original differs from its selected size or SHA-256")
    return body


def _indexes(store, selection):
    """Load single-year (``index``) or multi-year (``indexes``) House index ZIPs deterministically."""
    from spicy_docs.sources.house_disclosures import index_url, parse_index_zips

    if selection.get("format") != "house-disclosures-captures" or selection.get("version") != 1:
        raise ValueError("Unsupported House capture selection")
    if "indexes" in selection:
        if "index" in selection:
            raise ValueError("House capture selection cannot specify both index and indexes")
        entries = selection["indexes"]
        if not isinstance(entries, list) or not entries:
            raise ValueError("House multi-year capture selection requires non-empty indexes")
    elif "index" in selection:
        entries = [selection["index"]]
    else:
        raise ValueError("House capture selection requires index or indexes")
    seen_years = set()
    loaded = []
    for index in entries:
        year = index["year"]
        if year in seen_years:
            raise ValueError(f"House index selection repeats year {year}")
        if index["url"] != index_url(year):
            raise ValueError("House index URL differs from its selected year")
        seen_years.add(year)
        loaded.append((index, _original(store, index)))
    rows = parse_index_zips([(index["year"], body) for index, body in loaded])
    return loaded, rows


def refresh_years(today=None):
    """Last year and this year: the indexes a refresh reads when no year is named.

    The House keeps adding to a year's index after the year ends, so the new year's index alone would miss the
    reports filed in the old year's last days.
    """
    year = (today or datetime.now(UTC).date()).year
    return year - 1, year


def _answer(error):
    """The HTTP status and media type of the answer a failed capture carries; ``(None, "")`` when none came."""
    from spicy_docs.reading.media_types import bare_media_type
    from spicy_docs.transport.captured import attached_capture

    capture = attached_capture(error)
    return (None, "") if capture is None else (capture.status_code, bare_media_type(capture.content_type))


def acquire_indexes(years, output_dir, *, max_requests=None, archive_root=None, transport=None, today=None):
    """Capture annual indexes under one bounded request budget; ``refresh_years`` when ``years`` is ``None``.

    The House posts a new year's index once the year has begun. Until February a missing one is noted and the other
    years go on. Every other failure aborts the operation.
    """
    from spicy_docs.sources.house_disclosures import (
        DEFAULT_MAX_REQUESTS,
        HouseDisclosureAcquirer,
        HouseDisclosureError,
        MAX_BYTES,
        index_years,
    )

    today = today or datetime.now(UTC).date()
    selected_years = index_years(refresh_years(today) if years is None else years)
    budget = DEFAULT_MAX_REQUESTS if max_requests is None else max_requests
    evidence = CaptureEvidence(Path(output_dir), FAMILY, archive_root=archive_root, policy="hash_only")
    indexes = []
    try:
        retained = evidence.transport(transport, stage="house-index", max_bytes=MAX_BYTES)
        with HouseDisclosureAcquirer(max_requests=budget, transport=retained) as acquirer:
            for year in selected_years:
                try:
                    _, capture = acquirer.acquire_index(year=year, reset_budget=False)
                except HouseDisclosureError as error:
                    if _answer(error)[0] not in (404, 410) or (today.year, today.month) != (year, 1):
                        raise
                    evidence.event("house-index-not-posted", year=year)
                    annotate("warning", FAMILY, f"The House has not posted its {year} index yet.")
                    continue
                indexes.append({"year": year, "url": capture.requested_url, "sha256": capture.sha256,
                                "bytes": capture.byte_size, "observed_at": capture.observed_at})
        if not indexes:
            raise ValueError("The House has posted none of the selected indexes")
    except BaseException as error:
        evidence.finish(error)
        raise
    evidence.finish()
    captured = ", ".join(str(index["year"]) for index in indexes)
    return {"format": "house-disclosures-captures", "version": 1,
            "scope": f"Observed complete House index responses for {captured}; report originals are selected separately.",
            "indexes": indexes, "reports": []}


def _named_ptrs(rows, doc_ids):
    """The ``(year, DocID)`` of each named PTR, from a DocID or such a pair; any other filing or a repeated ID refuses."""
    from spicy_docs.sources.house_disclosures import is_native_ptr_candidate

    refusal = "Select index-stated P filings; P does not cover the other categories"
    printed = Counter((row.index_year, row.doc_id) for row in rows)
    by_doc, native = {}, set()
    for row in rows:
        if printed[key := (row.index_year, row.doc_id)] == 1:
            by_doc.setdefault(row.doc_id, []).append(key)
            if is_native_ptr_candidate(row):
                native.add(key)
    pairs = set()
    for item in doc_ids:
        if isinstance(item, str):
            matches = by_doc.get(item, ())
            if len(matches) != 1:
                raise ValueError(refusal)
            item = matches[0]
        elif not (isinstance(item, tuple) and len(item) == 2):
            raise ValueError("House PTR selection must be doc_id or (year, doc_id)")
        if item not in native:
            raise ValueError(refusal)
        pairs.add(item)
    if not pairs:
        raise ValueError(refusal)
    return sorted(pairs)


def _unsaved_ptrs(loaded, rows, published):
    """Index lines of the PTRs that have no published report, newest first.

    A corrected line or a stale parser requires another reading. Current reviewed versions stay pinned.
    """
    from spicy_docs.reading.house_ptr import PARSER_VERSION

    lines, _ = _filing_rows(loaded, rows, published[INDEX])
    current = [report for report in published[REPORTS] if report.get("parser_version") == PARSER_VERSION]
    saved = {report["filing_id"] for report in current}
    linked = {link[side] for link in published[LINKS] for side in ("original_report_id", "amended_report_id")}
    reviewed = {_filing_key(report) for report in current if report["report_id"] in linked}
    printed = Counter(map(_filing_key, lines))
    unsaved = [line for line in lines if line["filing_type"] == "P" and line["filing_id"] not in saved
               and printed[_filing_key(line)] == 1 and _filing_key(line) not in reviewed]
    return sorted(unsaved, key=lambda line: (line["filing_date"] or date.min, line["doc_id"]), reverse=True)


def acquire(selection: dict, doc_ids, output_dir: Path, *, newest: int | None = None, read_index: Path | None = None,
            max_requests: int | None = None, archive_root=None, transport=None, all_unsaved=False):
    """Acquire the PTRs that ``doc_ids`` name or, given ``newest``, up to that many that ``read_index`` has no report of.

    A caller checks the source catalog before this operation. Existing entries
    must have the exact expected URL, DocID, year and verified bytes to be reused.
    Source refusal aborts the operation and leaves its ordinary failed evidence.
    One of the newest whose own file is missing, broken or another filing's, or
    that contradicts its index line, is left out with its reason. It never holds
    up the rest, and stays unsaved so that a later run asks for it again.
    """
    from spicy_docs.reading.house_ptr import read_ptr_pdf
    from spicy_docs.sources.house_disclosures import (
        DEFAULT_MAX_REQUESTS,
        HouseDisclosureAcquirer,
        HouseDisclosureError,
        MAX_BYTES,
        report_url,
    )

    store = open_raw(archive_root)
    loaded, rows = _indexes(store, selection)
    years = {index["year"] for index, _ in loaded}
    held = {}
    for source in selection.get("reports", []):
        key = (source["year"], source["doc_id"])
        if key in held or key[0] not in years or source["url"] != report_url(key[0], key[1], ptr=True):
            raise ValueError("Ambiguous or mismatched House report selection")
        held[key] = source
    automatic = all_unsaved or newest is not None
    unsaved = _unsaved_ptrs(loaded, rows, published_rows(read_index)) if automatic else []
    lines = {_filing_key(line): line for line in (unsaved if all_unsaved else unsaved[:newest])}
    wanted = sorted(lines) if automatic else _named_ptrs(rows, doc_ids)
    budget = max(1, len(wanted)) if all_unsaved else (DEFAULT_MAX_REQUESTS if max_requests is None else max_requests)
    statuses, left_out = [], []
    evidence = CaptureEvidence(Path(output_dir), FAMILY, archive_root=archive_root, policy="hash_only")
    try:
        retained = evidence.transport(transport, stage="house-ptr-pdf", max_bytes=MAX_BYTES)
        with HouseDisclosureAcquirer(max_requests=budget, transport=retained) as acquirer:
            for year, doc in wanted:
                if (year, doc) in held:
                    _original(store, held[(year, doc)])
                    evidence.event("house-ptr-reused", year=year, doc_id=doc, sha256=held[(year, doc)]["sha256"])
                    continue
                line, problem = lines.get((year, doc)), None
                try:
                    _, capture = acquirer.acquire_ptr(year=year, doc_id=doc, reset_budget=False)
                    if line:
                        reading = read_ptr_pdf(capture.body, doc_id=doc)
                        statuses.append(reading["status"])
                        problem = _contradiction(reading, line)
                except HouseDisclosureError as error:
                    answer = _answer(error)
                    if not line or not (answer[0] in (404, 410) or answer == (200, "application/pdf")):
                        raise
                    problem = str(error)
                if problem:
                    left_out.append(_leave_out(evidence, year, doc, problem))
                    continue
                held[(year, doc)] = {
                    "year": year,
                    "doc_id": doc,
                    "url": capture.requested_url,
                    "sha256": capture.sha256,
                    "bytes": capture.byte_size,
                    "observed_at": capture.observed_at,
                }
        readable = statuses.count("native_layout")
        if len(statuses) >= LAYOUT_SAMPLE and 4 * readable < len(statuses):
            raise ValueError(f"Only {readable} of {len(statuses)} new House reports could be read; "
                             "the House may have changed its form")
    except BaseException as error:
        evidence.finish(error)
        raise
    evidence.finish()
    outcome = {} if not automatic else {"left_out": left_out, "waiting": len(unsaved) - len(lines)}
    return {**selection, "reports": [held[key] for key in sorted(held, key=lambda item: (item[1], item[0]))], **outcome}


def _leave_out(evidence, year, doc_id, reason):
    """Say on the run and in its evidence why a trade report isn't used, and return that for the summary."""
    evidence.event("house-ptr-left-out", year=year, doc_id=doc_id, reason=reason)
    annotate("warning", FAMILY, f"Trade report {year}:{doc_id} was left out. {reason}")
    return {"year": year, "doc_id": doc_id, "reason": reason}


def published_rows(read_index):
    """Each table's published rows, from the mirror beside ``read_index``; none without one or before a first publication."""
    paths = {name: published_table(read_index, FAMILY, name + ".parquet") for name in SCHEMAS}
    return {name: [] if path is None else pq.read_table(path).to_pylist() for name, path in paths.items()}


def _filing_key(row):
    return row["index_year"], row["doc_id"]


def _filing_rows(loaded, filings, published):
    """One row for each index line, and the published rows that no line matches.

    A line that says what a published row says keeps that row. IDs name a line of one exact file, and the House
    re-sorts an index as it adds to it, so new rows for old lines would change nearly every ID each time.
    """
    index_by_year = {index["year"]: index for index, _ in loaded}
    unmatched = {}
    for row in published:
        unmatched.setdefault(tuple(row[name] for name in LINE), []).append(row)
    rows = []
    for filing in filings:
        row = asdict(filing)
        if same := unmatched.get(tuple(row[name] for name in LINE)):
            rows.append(same.pop(0))
            continue
        index = index_by_year[filing.index_year]
        filing_date, date_status = _date(filing.filing_date_raw)
        row.update(filing_id=_id(index["sha256"], filing.source_line), filing_date=filing_date,
                   filing_date_status=date_status, report_url=filing.url,
                   report_url_basis="publisher_route_constructed_from_category_year_docid;availability_unverified",
                   index_uri=index["url"], index_sha256=index["sha256"], observed_at=index.get("observed_at"),
                   raw_cells_json=_json(row.pop("raw_cells")))
        rows.append(row)
    return rows, [row for same in unmatched.values() for row in same]


def _contradiction(reading, filing):
    """How a report contradicts its index line, or ``None``.

    A PDF that states only another filing's ID is the wrong file, whether or not it can be read. Of the 8,358 reports
    published by 2026-12-28, 5,657 state their own ID, 2,701 state none and none states another's.

    The qualified originals spell the native name as these literal
    index components in this order. Only whitespace is folded; no
    aliases, omitted honorifics, initials or fuzzy names are inferred.
    """
    stated = {found for page in reading["pages"] for found in re.findall(r"Filing ID #([0-9]+)", page["native_text"])}
    if stated and filing["doc_id"] not in stated:
        return f"The House's file is for filing {', '.join(sorted(stated))}, not {filing['doc_id']}"
    if reading["status"] != "native_layout":
        return None
    listed = " ".join(" ".join(filing[field].split()) for field in ("prefix", "first", "last", "suffix")
                      if filing[field].strip())
    printed = " ".join((reading.get("filer_name_raw") or "").split())
    if not listed or printed != listed:
        return f"House native filer name differs from its selected index name: {printed!r}, not {listed!r}"
    if reading.get("state_district_raw") != filing["state_district"]:
        return (f"House report district differs from its selected filing: {reading.get('state_district_raw')!r}, "
                f"not {filing['state_district']!r}")
    return None


_ACCOUNT = re.compile(
    r"\b(?:brokerage(?:[ \t]+(?:account|acct))?|account|acct|a/c)\.?[ \t]*"
    r"(?:(?:number|no\.?|num\.?|ending(?: in)?)[ \t]*)?[:#-]?[ \t]*"
    r"(?=[a-z*\d-]{4,32}\b)(?=[a-z*-]{0,10}\d)[a-z*\d-]{4,32}\b", re.I,
)
_BROKER_ID = re.compile(
    r"(?<![\w-])(?!(?:19|20)\d{2}-(?:19|20)\d{2}\b|202-22[4568]-\d{4}\b)"
    r"(?:[A-Z]\d{2}-?\d{6}|\d{3,4}-\d{4,8}|\d{3}-\d{2,4}-\d{3,5})(?![\w-])"
)
# DC is an owner code only in the ownership cell. In prose it commonly names a bond issuer.
_ENTRY_FIELDS = ("filing status:", "subholding of:", "description:", "location:", "comments:", "digitally signed:")
_EXISTING_MARKER = re.compile(r"\[(?:minor |account )?redacted\]", re.I)
_EXPLICIT_CHILD_CUE = re.compile(
    r"\b(?:dependent|minor)[ \t]+child\b(?:[ \t]*[:(\-–—][ \t]*|[ \t]+(?=[a-z]))", re.I,
)
_MINOR_ACCOUNT = re.compile(
    r"\b(?:529|utma(?:/ugma)?+|ugma(?:/utma)?+|custodial|custodian|coverdell)\b", re.I,
)
_PRIOR_MINOR_CONTEXT = re.compile(
    rf"(?:{_MINOR_ACCOUNT.pattern}|\b(?:dependent|minor)[ \t]+child\b)", re.I,
)
_EDUCATION_PLAN = re.compile(r"^(?:529|coverdell)$", re.I)
_BENEFICIARY_PAT = (
    r"(?:f[./]?b[./]?o\b\.?|for[ \t]+(?:the[ \t]+)?benefit[ \t]+of\b|"
    r"in[ \t]+trust[ \t]+for\b|itf\b\.?|beneficiary\b(?:[ \t]*:)?)"
)
_PLAN_WORDS = r"(?:[ \t]+(?:college|savings|education(?:al)?|plan|account|acct|program|tuition|trust|esa)\b\.?)*+"
_OPT_PLAN_ACCT = r"(?:[ \t]+(?:(?:no\.?|num\.?)[ \t]*)?#?[ \t]*(?=[a-z*\d-]{4,32}\b)(?=[a-z*-]{0,10}\d)[a-z*\d-]{4,32})?"
_ANNOTATION = re.compile(
    rf"(?P<plan>{_MINOR_ACCOUNT.pattern}){_PLAN_WORDS}{_OPT_PLAN_ACCT}"
    rf"(?:"
    rf"(?:[ \t]*\n[ \t]*|[ \t]+)(?P<plan_cue>{_BENEFICIARY_PAT}|for\b)[ \t]*:?[ \t]*"
    rf"|(?:[ \t]*\n)?[ \t]*(?P<plan_dash>[-–—])(?:[ \t]*\n[ \t]*|[ \t]+)"
    rf"|(?:[ \t]*\n)?[ \t]*(?P<plan_sep>[:\-–—,/]|(?=\())(?:[ \t]*\n[ \t]*|[ \t]*)"
    rf")"
    rf"|(?P<bare_utma>\b(?:utma(?:/ugma)?+|ugma(?:/utma)?+)\b)[ \t]+(?=[a-z])"
    rf"|\bminor[ \t]*:[ \t]*"
    rf"|(?P<generic>\b{_BENEFICIARY_PAT})[ \t]*:?[ \t]*",
    re.I,
)
_PARENTHETICAL = re.compile(r"\([^()\n;|$]*\)")
_STATE_CODES = frozenset(
    "AL AK AZ AR CA CO CT DE FL GA HI ID IL IN IA KS KY LA ME MD MA MI MN MS MO MT NE NV NH NJ NM NY NC ND OH OK "
    "OR PA RI SC SD TN TX UT VT VA WA WV WI WY DC AS GU MP PR VI".split()
)
_STATE_NAMES = frozenset({
    "alabama", "alaska", "arizona", "arkansas", "california", "colorado", "connecticut", "delaware", "florida",
    "georgia", "hawaii", "idaho", "illinois", "indiana", "iowa", "kansas", "kentucky", "louisiana", "maine",
    "maryland", "massachusetts", "michigan", "minnesota", "mississippi", "missouri", "montana", "nebraska", "nevada",
    "new hampshire", "new jersey", "new mexico", "new york", "north carolina", "north dakota", "ohio", "oklahoma",
    "oregon", "pennsylvania", "rhode island", "south carolina", "south dakota", "tennessee", "texas", "utah",
    "vermont", "virginia", "washington", "west virginia", "wisconsin", "wyoming", "district of columbia",
    "puerto rico", "american samoa", "guam", "virgin islands", "northern mariana islands",
})
_OPT_ASSET_TAG = re.compile(r"[ \t]+\[[A-Z0-9]{1,5}\]")
_NON_CHILD_QUALIFIERS = frozenset({"SP", "JT", "S", "P"})
_KNOWN_PAREN_SET = frozenset({"DC"} | _NON_CHILD_QUALIFIERS | _STATE_CODES)
_PTR_MODIFIER_PARENS = frozenset({"partial", "full"})
_KNOWN_PAREN_CODES = "|".join(sorted(_KNOWN_PAREN_SET))
_TICKER_SYM_PAT = r"(?:[A-Z]{2,5}\.[A-Z]|[A-Z]{1,5})"
_TICKER_SYM_RE = re.compile(_TICKER_SYM_PAT)
_TRAILING_TAG_NO_TICKER = re.compile(rf"[ \t]+(?:\[[A-Z0-9]{{1,5}}\]|\((?:{_KNOWN_PAREN_CODES})\))")
_TRAILING_TAG_WITH_TICKER = re.compile(
    rf"[ \t]+(?:\[[A-Z0-9]{{1,5}}\]|\((?:{_KNOWN_PAREN_CODES})\)|\({_TICKER_SYM_PAT}\)(?=[ \t]+\[[A-Z0-9]{{1,5}}\]))"
)
_LEADING_ASSET_TAG = re.compile(r"\[[A-Z0-9]{1,5}\]")
_PTR_COLUMN_START = re.compile(
    r"(?:\d{1,2}/\d{1,2}/\d{2,4}\b"
    r"|(?:P|S(?:[ \t]*\((?:partial|full)\))?|E|Purchase|Sale|Exchange)[ \t]+\d{1,2}/\d{1,2}/\d{2,4}\b)",
    re.I,
)
_AFTER_PLAN_CODE_DASH = re.compile(r"(?:[ \t]*\n)?[ \t]*[-–—](?:[ \t]*\n[ \t]*|[ \t]*)")
_AFTER_PLAN_CODE_COLON = re.compile(r"(?:[ \t]*\n)?[ \t]*:(?:[ \t]*\n[ \t]*|[ \t]*)")
_AFTER_SLASH = re.compile(r"(?:[ \t]*\n)?[ \t]*(?<!\d)/(?!\d)(?:[ \t]*\n[ \t]*|[ \t]*)")
_AFTER_PLAN_CODE_CUE = re.compile(rf"(?:[ \t]*\n[ \t]*|[ \t]+)(?:{_BENEFICIARY_PAT}|for\b)[ \t]*:?[ \t]*", re.I)
_AFTER_PLAN_CODE_PAREN = re.compile(r"(?:[ \t]*\n)?[ \t]*(?=\()")
_AFTER_SEGMENT_DASH = re.compile(r"(?:[ \t]*\n[ \t]*|[ \t]+)[-–—](?:[ \t]*\n[ \t]*|[ \t]+)|[-–—][ \t]*\n[ \t]*")
_AFTER_SEGMENT_COLON = re.compile(r"(?:[ \t]*\n)?[ \t]*:(?:[ \t]*\n[ \t]*|[ \t]+)")
_AFTER_SEGMENT_CUE = re.compile(rf"(?:[ \t]*\n[ \t]*|[ \t]+)(?:{_BENEFICIARY_PAT}|for\b)[ \t]*:?[ \t]*", re.I)
_AFTER_SEGMENT_PAREN = re.compile(r"(?:[ \t]*\n)?[ \t]*(?=\()")
_AFTER_MARKER_COMMA = re.compile(r"(?:[ \t]*\n)?[ \t]*,(?:[ \t]*\n[ \t]*|[ \t]*)")
_SAME_LINE_SPACE = re.compile(r"[ \t]+")
_ENTRY_FIELD_START = re.compile(
    r"(?:filing status:|subholding of:|description:|location:|comments:|digitally signed:)", re.I,
)
_NEW_PLAN_START = re.compile(
    rf"(?:{_MINOR_ACCOUNT.pattern}|\b(?:dependent|minor)[ \t]+child\b|\bminor[ \t]*:|\b{_BENEFICIARY_PAT})", re.I,
)
_EXPLICIT_CHILD_END = re.compile(
    rf"[;|$\n]|(?:,[ \t]*|(?<!\s)[ \t]+[-–—][ \t]+)(?={_NEW_PLAN_START.pattern})", re.I,
)
_UTMA_NON_NAME_WORD = re.compile(
    r"(?:account|acct|plan|trust|custodial|custodian|fees?|fund|portfolio|index|etf|option|"
    r"for|f[./]?b[./]?o|itf|beneficiary|in[ \t]+trust)\b",
    re.I,
)
_KNOWN_BROKER = re.compile(
    r"(?:fidelity|schwab|vanguard|merrill|morgan[ \t]+stanley|e\W?trade|ameritrade|goldman[ \t]+sachs|"
    r"ubs|raymond[ \t]+james|wells[ \t]+fargo|edward[ \t]+jones|pershing|baird|stifel|northern[ \t]+trust|"
    r"rbc|lpl|jp[ \t]*morgan|blackrock|tiAA|t\.?[ \t]+rowe[ \t]+price)\b",
    re.I,
)
_UTMA_SAFE_PREFIX = re.compile(
    rf"(?:(?:(?:account|acct|plan|trust|custodial|custodian|fees?|fund|portfolio|index|etf|option)\b"
    rf"|{_KNOWN_BROKER.pattern}|\[[A-Z0-9]{{1,5}}\])[ \t]*)+",
    re.I,
)
_UTMA_SAME_LINE_SEP = re.compile(
    r"[ \t]+for\b(?:[ \t]*\n[ \t]*|[ \t]+)"
    r"|[ \t]+[-–—](?:[ \t]*\n[ \t]*|[ \t]+)"
    r"|[ \t]*(?::|(?<!\d)/(?!\d)|,)(?:[ \t]*\n[ \t]*|[ \t]*)"
    r"|[ \t]*(?=\((?!partial\)|full\)))",
    re.I,
)
_UTMA_CROSS_LINE_SEP = re.compile(
    r"\n[ \t]*(?:"
    r"for\b(?:[ \t]*\n[ \t]*|[ \t]+)"
    r"|[-–—]+(?:[ \t]*\n[ \t]*|[ \t]+)"
    r"|[:,](?![ \t]*$)(?:[ \t]*\n[ \t]*|[ \t]*)"
    r"|(?<!\d)/(?!\d)(?:[ \t]*\n[ \t]*|[ \t]*)"
    r"|(?=\((?!partial\)|full\)))"
    r")",
    re.I,
)
_CLAUSE_STOP = re.compile(r"[;|$\n]")
_END_NAME = re.compile(
    r"[;|$\n]|,(?=[ \t]*(?:529|utma|ugma|custodial|custodian|coverdell|minor|dependent|f[./]?b[./]?o|itf|beneficiary)\b)"
    r"|[ \t]*(?:(?<!\d)/(?!\d)|[-–—]|[,:])(?=[ \t]*\n)"
    rf"|(?<!\s)[ \t]+(?:(?=\()|\[[A-Z0-9]{{1,5}}\]|(?P<dash>[-–—][ \t]+)|\*[ \t]|{_PTR_COLUMN_START.pattern}"
    r"|(?i:filing status:|subholding of:|description:|location:|comments:|account\b|acct\b|ira\b"
    r"|digitally signed:|investment vehicle details))"
)
_TRAILING_GENERIC = re.compile(rf"(?:{_BENEFICIARY_PAT}|for\b)[ \t]*:?[ \t]*", re.I)
_INLINE_BENEFICIARY_CUE = re.compile(rf"\b{_BENEFICIARY_PAT}", re.I)

# Strict fail-closed 529/Coverdell investment-fund recognizer: every token must be a known fund/provider/asset-class term.
_MULTIWORD_FUND_PHRASES = re.compile(
    r"\b(?:t\.?[ \t]+rowe[ \t]+price|s&p(?:[ \t]+500)?|american[ \t]+funds|jp[ \t]*morgan|dodge[ \t]*&[ \t]*cox|"
    r"state[ \t]+street|northern[ \t]+trust|goldman[ \t]+sachs|morgan[ \t]+stanley|capital[ \t]+group|"
    r"lord[ \t]+abbett|franklin[ \t]+templeton|investment[ \t]+trust|money[ \t]+market|fixed[ \t]+income|"
    r"real[ \t]+estate|stable[ \t]+value|capital[ \t]+appreciation|total[ \t]+stock[ \t]+market|"
    r"total[ \t]+bond[ \t]+market|total[ \t]+international|extended[ \t]+market|age[- ]based|"
    r"target[ \t]+(?:date|retirement)|large[- ]cap|mid[- ]cap|small[- ]cap|short[- ]term|"
    r"intermediate[- ]term|long[- ]term|multi[- ]asset|all[- ]equity)\b|\bu\.s\.(?!\w)",
    re.I,
)
_FUND_NOUN_RE = re.compile(r"\b(?:portfolio|fund|option|investment[ \t]+trust|index|etf)\b", re.I)
_FUND_NOUNS = frozenset({"portfolio", "fund", "option", "index", "etf", "trust"})
_FUND_PROVIDERS = frozenset({
    "vanguard", "fidelity", "schwab", "ishares", "spdr", "blackrock", "pimco", "dfa", "dimensional",
    "tiaa", "nuveen", "mfs", "invesco", "putnam", "prudential", "pgim", "merrill", "wellesley", "wellington",
    "american", "franklin", "templeton", "collegeamerica", "bright", "start",
})
_FUND_DESCRIPTORS = frozenset({
    "target", "date", "retirement", "enrollment", "age", "based", "nasdaq", "russell", "msci", "total", "stock",
    "stocks", "bond", "bonds", "market", "index", "growth", "value", "balanced", "blend", "income", "equity",
    "equities", "fixed", "money", "cash", "treasury", "inflation", "tips", "reit", "international", "global",
    "developed", "emerging", "domestic", "large", "mid", "small", "cap", "short", "intermediate", "long", "term",
    "aggressive", "moderate", "conservative", "static", "active", "passive", "core", "extended", "dividend",
    "capital", "appreciation", "stable", "guaranteed", "principal", "protection", "multi", "asset", "allocation",
    "lifecycle", "freedom", "all", "us", "world", "track", "year", "years", "class", "series", "institutional",
    "select", "premier", "ultra", "plus", "high", "yield", "municipal", "corporate", "government", "federal",
    "worldwide", "opportunistic", "dynamic", "tactical", "strategic", "diversified", "managed", "direct", "advisor",
})
_FUND_CONNECTORS = frozenset({"for", "of", "and", "in", "&", "-", "/", "the"})
_POSSESSIVE = re.compile(r"['’]s\b", re.I)
_COLLEGE_FUND = re.compile(r"\bcollege[ \t]+fund\b", re.I)
_FUND_WORD_TOKEN = re.compile(r"[a-z0-9&]+", re.I)
_TRADE_FIELDS = ("owner_raw", "asset_raw", "action_raw", "transaction_date_raw", "notification_date_raw",
                 "amount_raw", "filing_status_raw", "details_raw", "native_transaction_id")


_SYMBOL = re.compile(r"\(([A-Z]{1,5}(?:\.[A-Z])?)\)")
_ASSET_CODE = re.compile(r"\s*\[([A-Z]{2})\]\s*")
_QUALIFIERS = {"DC", "SP", "JT", "S", "P"}
_NON_TICKER_TYPES = frozenset("GS CT HN HE HF OI OL PE RE VA FA WU BD TR EX FE FN".split())
_TYPE_CODES = _NON_TICKER_TYPES | frozenset("ST OP OT AB CS EF MO MF PS SA ET".split())
# CBOE is also the listed symbol for Cboe Global Markets.
_EXCHANGES = frozenset({"NYSE", "AMEX", "ARCA", "BATS", "NASD", "OTC"})


def asset_ticker(asset_raw: str | None) -> str | None:
    """Read the asset's trailing symbol, before any bracketed type. Leave ambiguous cells unlinked."""
    asset = (asset_raw or "").strip()
    matches = [m for m in _SYMBOL.finditer(asset) if m[1] not in _QUALIFIERS]
    if len(matches) != 1:
        return None
    match = matches[0]
    if not asset[: match.start()].strip():
        return None
    suffix = asset[match.end() :]
    code = _ASSET_CODE.fullmatch(suffix)
    if suffix and not code:
        return None
    asset_type = code[1] if code else None
    if asset_type in _NON_TICKER_TYPES:
        return None
    symbol = match[1]
    if symbol in _EXCHANGES:
        return None
    if symbol in {"USD", "MUNI"} and asset_type not in {"ST", "EF", "ET", "OP"}:
        return None
    # GS, MO and ST can be stock or option symbols as well as House type codes.
    if symbol in _TYPE_CODES and asset_type not in {"ST", "OP"}:
        return None
    return symbol


def _is_plan_investment(text: str, start: int, end: int) -> bool:
    """Return True only for genuine 529/Coverdell investment-fund labels (fail closed on any person name)."""
    segment = text[start:end].strip()
    if not segment or _POSSESSIVE.search(segment) or _COLLEGE_FUND.search(segment) or not _FUND_NOUN_RE.search(segment):
        return False
    has_phrase = False

    def _consume_phrase(_match: re.Match[str]) -> str:
        nonlocal has_phrase
        has_phrase = True
        return " "

    stripped = _MULTIWORD_FUND_PHRASES.sub(_consume_phrase, segment)
    tokens = [tok.lower() for tok in _FUND_WORD_TOKEN.findall(stripped)]
    if not tokens and not has_phrase:
        return False
    has_descriptor = has_phrase
    for tok in tokens:
        if tok in _FUND_NOUNS or tok in _FUND_CONNECTORS:
            continue
        if tok in _FUND_PROVIDERS or tok in _FUND_DESCRIPTORS or re.fullmatch(r"(?:20[0-9]{2}|[0-9]{1,4})", tok):
            has_descriptor = True
            continue
        if tok.upper() in _STATE_CODES:
            continue
        return False
    return has_descriptor


def _is_plan_code_paren(symbol: str) -> bool:
    cleaned = symbol.strip()
    return cleaned.isdigit() or cleaned.upper() in _STATE_CODES or cleaned.lower() in _STATE_NAMES


def _has_entry_boundary(gap: str, *, allow_single_newline: bool = False) -> bool:
    lowered = gap.lower()
    if any(boundary in lowered for boundary in (";", "|", *_ENTRY_FIELDS)):
        return True
    return gap.count("\n") > 1 if allow_single_newline else "\n" in gap


def _same_line_minor_space(text: str, pos: int) -> int | None:
    """Return start of same-line trailing text unless a clause, PTR field label, or PTR action/date column begins."""
    ws = _SAME_LINE_SPACE.match(text, pos)
    if ws is None:
        return None
    nxt = ws.end()
    if (
        nxt >= len(text)
        or _CLAUSE_STOP.match(text, nxt)
        or _ENTRY_FIELD_START.match(text, nxt)
        or _PTR_COLUMN_START.match(text, nxt)
    ):
        return None
    return nxt


def _is_known_ptr_paren(symbol: str) -> bool:
    cleaned = symbol.strip()
    return cleaned in _KNOWN_PAREN_SET or cleaned.lower() in _PTR_MODIFIER_PARENS


def _is_non_child_ptr_paren(symbol: str) -> bool:
    cleaned = symbol.strip()
    return cleaned in _NON_CHILD_QUALIFIERS or cleaned.lower() in _PTR_MODIFIER_PARENS


def _advance_continuation(
    text: str,
    pos: int,
    *,
    is_education_plan: bool,
    saw_asset_tag: bool = False,
    allow_ticker: bool = False,
) -> tuple[int, int, bool, bool] | None:
    """Consume optional trailing known tags, then advance across a continuation separator (or post-[5P] space)."""
    after = pos
    consumed_asset_tag = saw_asset_tag
    tag_re = _TRAILING_TAG_WITH_TICKER if allow_ticker else _TRAILING_TAG_NO_TICKER
    while tag := tag_re.match(text, after):
        consumed_asset_tag = "[" in tag.group(0)
        if consumed_asset_tag:
            tag_re = _TRAILING_TAG_NO_TICKER
        after = tag.end()
    if dash := _AFTER_SEGMENT_DASH.match(text, after):
        return after, dash.end(), is_education_plan, False
    if comma := _AFTER_MARKER_COMMA.match(text, after):
        return after, comma.end(), False, False
    if colon := _AFTER_SEGMENT_COLON.match(text, after):
        return after, colon.end(), False, False
    if slash := _AFTER_SLASH.match(text, after):
        return after, slash.end(), False, False
    if cue := _AFTER_SEGMENT_CUE.match(text, after):
        return after, cue.end(), False, False
    if paren := _AFTER_SEGMENT_PAREN.match(text, after):
        next_paren = _PARENTHETICAL.match(text, paren.end())
        if "\n" in paren.group(0) and next_paren and _is_non_child_ptr_paren(next_paren[0][1:-1]):
            return None
        return after, paren.end(), False, (allow_ticker and not consumed_asset_tag and "\n" not in paren.group(0))
    if consumed_asset_tag and (nxt := _same_line_minor_space(text, after)) is not None:
        return after, nxt, is_education_plan, False
    return None


def _scan_plan_tail(
    text: str,
    start: int,
    *,
    is_education_plan: bool,
    used_dash_from_plan: bool,
    spans: list[tuple[int, int, str]],
) -> int:
    """Uniformly scan chained segments (markers, parentheticals, asset codes, funds, and minors) after a cue."""
    end = start
    prev_was_fund = False
    while start < len(text):
        if _CLAUSE_STOP.match(text, start) or _ENTRY_FIELD_START.match(text, start) or _PTR_COLUMN_START.match(text, start):
            break
        if _NEW_PLAN_START.match(text, start) and not _TRAILING_GENERIC.match(text, start):
            break
        if following := _TRAILING_GENERIC.match(text, start):
            start = following.end()
            used_dash_from_plan = False
            prev_was_fund = False
            continue
        saw_asset_tag = False
        seg_was_fund = False
        if tag := _LEADING_ASSET_TAG.match(text, start):
            pos = tag.end()
            saw_asset_tag = True
        elif existing := _EXISTING_MARKER.match(text, start):
            pos = existing.end()
        elif parenthesis := _PARENTHETICAL.match(text, start):
            symbol = parenthesis[0][1:-1].strip()
            pos = parenthesis.end()
            is_ticker = prev_was_fund and bool(_TICKER_SYM_RE.fullmatch(symbol)) and bool(_OPT_ASSET_TAG.match(text, pos))
            if not is_ticker and not _is_known_ptr_paren(symbol) and not _EXISTING_MARKER.fullmatch(symbol):
                spans.append((start, pos, "[redacted]"))
        else:
            stop = _END_NAME.search(text, start)
            pos = stop.start() if stop else len(text)
            if used_dash_from_plan and _is_plan_investment(text, start, pos):
                seg_was_fund = True
            elif pos > start:
                spans.append((start, pos, "[redacted]"))
        end = pos
        nxt = _advance_continuation(
            text, pos, is_education_plan=is_education_plan, saw_asset_tag=saw_asset_tag, allow_ticker=seg_was_fund
        )
        if nxt is None:
            tag_re = _TRAILING_TAG_WITH_TICKER if seg_was_fund else _TRAILING_TAG_NO_TICKER
            while tag := tag_re.match(text, end):
                if "[" in tag.group(0):
                    tag_re = _TRAILING_TAG_NO_TICKER
                end = tag.end()
            break
        end, start, used_dash_from_plan, prev_was_fund = nxt
    return end


def _minor_spans(text: str, *, strict_beneficiary: bool = False) -> list[tuple[int, int, str]]:
    """Collect surgical minor/beneficiary redaction spans on original text without clobbering v5 markers or funds."""
    spans: list[tuple[int, int, str]] = []
    for match in _EXPLICIT_CHILD_CUE.finditer(text):
        start = match.end()
        if _EXISTING_MARKER.match(text, start):
            _scan_plan_tail(text, start, is_education_plan=False, used_dash_from_plan=False, spans=spans)
            continue
        stop = _EXPLICIT_CHILD_END.search(text, start)
        seg_end = stop.start() if stop else len(text)
        if seg_end > start:
            spans.append((match.start(), seg_end, "[redacted]"))
    end = 0
    for cue in _ANNOTATION.finditer(text):
        if cue.start() < end or any(s <= cue.start() < e for s, e, _ in spans):
            continue
        if cue["bare_utma"]:
            rest_start = cue.end()
            clause_stop = _CLAUSE_STOP.search(text, rest_start)
            clause_end = clause_stop.start() if clause_stop else len(text)
            same_line_end = clause_end
            for boundary in (_PTR_COLUMN_START, _ENTRY_FIELD_START):
                if hit := boundary.search(text, rest_start, same_line_end):
                    same_line_end = hit.start()
            starts_non_name_or_broker = bool(
                _UTMA_NON_NAME_WORD.match(text, rest_start) or _KNOWN_BROKER.match(text, rest_start)
            )
            if starts_non_name_or_broker:
                if _INLINE_BENEFICIARY_CUE.search(text, rest_start, same_line_end):
                    continue
                if (
                    (sep := _UTMA_SAME_LINE_SEP.search(text, rest_start))
                    and sep.start() < same_line_end
                    and not _ENTRY_FIELD_START.match(text, sep.end())
                ):
                    end = _scan_plan_tail(
                        text, sep.end(), is_education_plan=False, used_dash_from_plan=False, spans=spans
                    )
                    continue
                if (
                    same_line_end == clause_end
                    and clause_end < len(text)
                    and text[clause_end] == "\n"
                    and (cross := _UTMA_CROSS_LINE_SEP.match(text, clause_end))
                ):
                    next_paren = _PARENTHETICAL.match(text, cross.end())
                    if not _ENTRY_FIELD_START.match(text, cross.end()) and not (
                        next_paren and _is_non_child_ptr_paren(next_paren[0][1:-1])
                    ):
                        end = _scan_plan_tail(
                            text, cross.end(), is_education_plan=False, used_dash_from_plan=False, spans=spans
                        )
                        continue
                if prefix := _UTMA_SAFE_PREFIX.match(text, rest_start, same_line_end):
                    if prefix.end() >= same_line_end or not text[prefix.end() : same_line_end].strip():
                        continue
                    end = _scan_plan_tail(
                        text, prefix.end(), is_education_plan=False, used_dash_from_plan=False, spans=spans
                    )
                    continue
            end = _scan_plan_tail(text, rest_start, is_education_plan=False, used_dash_from_plan=False, spans=spans)
            continue
        if cue["generic"] and not strict_beneficiary:
            entry_start = max((text.rfind(sep, 0, cue.start()) for sep in (";", "|")), default=-1) + 1
            prior = list(_PRIOR_MINOR_CONTEXT.finditer(text, entry_start, cue.start()))
            if not prior or _has_entry_boundary(text[prior[-1].end() : cue.start()], allow_single_newline=True):
                continue
        start = cue.end()
        is_education_plan = bool(cue["plan"] and _EDUCATION_PLAN.fullmatch(cue["plan"]))
        sep = cue["plan_dash"] or cue["plan_sep"] or ""
        used_dash_from_plan = bool(is_education_plan and sep in {"-", "–", "—"})
        if parenthesis := _PARENTHETICAL.match(text, start):
            symbol = parenthesis[0][1:-1].strip()
            p_end = parenthesis.end()
            if "\n" in cue.group(0) and _is_non_child_ptr_paren(symbol):
                end = start
                continue
            if _is_plan_code_paren(symbol):
                if not cue["plan"]:
                    end = p_end
                    continue
                after_code = p_end
                if tag := _OPT_ASSET_TAG.match(text, after_code):
                    after_code = tag.end()
                if dash := _AFTER_PLAN_CODE_DASH.match(text, after_code):
                    start, used_dash_from_plan = dash.end(), is_education_plan
                elif colon := _AFTER_PLAN_CODE_COLON.match(text, after_code):
                    start, used_dash_from_plan = colon.end(), False
                elif slash := _AFTER_SLASH.match(text, after_code):
                    start, used_dash_from_plan = slash.end(), False
                elif after_cue := _AFTER_PLAN_CODE_CUE.match(text, after_code):
                    start, used_dash_from_plan = after_cue.end(), False
                elif comma := _AFTER_MARKER_COMMA.match(text, after_code):
                    start, used_dash_from_plan = comma.end(), False
                elif second_gap := _AFTER_PLAN_CODE_PAREN.match(text, after_code):
                    start, used_dash_from_plan = second_gap.end(), False
                elif (nxt := _same_line_minor_space(text, after_code)) is not None:
                    start, used_dash_from_plan = nxt, is_education_plan
                else:
                    end = after_code
                    continue
        end = _scan_plan_tail(
            text, start, is_education_plan=is_education_plan, used_dash_from_plan=used_dash_from_plan, spans=spans
        )
    return spans


def _mask_text(text, *, strict_beneficiary: bool = False):
    if not text:
        return text
    spans = [(m.start(), m.end(), "[redacted]") for regex in (_ACCOUNT, _BROKER_ID) for m in regex.finditer(text)]
    spans.extend(_minor_spans(text, strict_beneficiary=strict_beneficiary))
    if not spans:
        return text
    spans.sort(key=lambda item: (item[0], item[1]))
    merged: list[tuple[int, int, str]] = []
    for start, end, marker in spans:
        if merged and start < merged[-1][1]:
            prev_start, prev_end, prev_marker = merged[-1]
            merged[-1] = (prev_start, max(prev_end, end), prev_marker)
        else:
            merged.append((start, end, marker))
    out, cursor = [], 0
    for start, end, marker in merged:
        out.append(text[cursor:start])
        out.append(marker)
        cursor = end
    out.append(text[cursor:])
    return "".join(out)


def _fragments_need_mask(fragments_json: str) -> bool:
    """Check fragment word text for unredacted sensitive spans without triggering on JSON punctuation."""
    if not fragments_json or fragments_json == "[]":
        return False
    try:
        fragments = json.loads(fragments_json)
    except ValueError:
        return _mask_text(fragments_json, strict_beneficiary=True) != fragments_json
    if isinstance(fragments, list):
        if all(isinstance(item, str) for item in fragments):
            joined = " ".join(fragments)
            return _mask_text(joined, strict_beneficiary=True) != joined
        if all(isinstance(f, dict) and isinstance(f.get("words"), list) for f in fragments):
            newline_joined = "\n".join(
                " ".join(str(word.get("text", "")) for word in fragment["words"] if isinstance(word, dict))
                for fragment in fragments
            )
            return _mask_text(newline_joined, strict_beneficiary=True) != newline_joined
    return _mask_text(fragments_json, strict_beneficiary=True) != fragments_json


def _protect_readings(tables):
    """Apply the same rules to new and carried readings. Preserve source locators and literal dates."""
    filings = {r["filing_id"]: r["filing_date"] for r in tables[INDEX]}
    counts, seen, child_pages = Counter(), set(), set()
    kept = []
    for row in tables[TRANSACTIONS]:
        report = row["report_id"]
        identity = (report, *(row.get(k) for k in _TRADE_FIELDS))
        # Previously masked trades can look identical after their asset and details are withheld.
        if any(isinstance(value, str) and "redacted]" in value for value in identity):
            identity += (row.get("transaction_id"),)
        if identity in seen:
            continue
        seen.add(identity)
        counts[report] += 1
        tx, status = _date(row["transaction_date_raw"])
        notified, notice_status = _date(row["notification_date_raw"])
        filed = filings.get(row["filing_id"])
        if tx and filed and tx > filed:
            tx, status = None, "after_filing"
        elif tx and notified and tx > notified:
            tx, status = None, "after_notification"
        row.update(transaction_date=tx, transaction_date_status=status,
                   notification_date=notified, notification_date_status=notice_status)
        child = bool(re.search(r"\b(?:DC|dependent child)\b", (row.get("owner_raw") or "").strip(), re.I))
        if child:
            child_pages.update((report, p) for p in range(row["page_number"], (row["page_end"] or row["page_number"]) + 1))
        masked = False
        for key in _TRADE_FIELDS:
            value = row.get(key)
            replacement = _mask_text(value)
            if child and key in {"owner_raw", "asset_raw", "details_raw"}:
                replacement = "DC" if key == "owner_raw" else "[redacted]"
            masked |= value != replacement
            row[key] = replacement
        # Recompute on carried rows too, and only from the public asset cell.
        row["ticker"] = asset_ticker(row["asset_raw"])
        # PDF words can split an account or name across adjacent tokens.
        if child or masked or _fragments_need_mask(row["fragments_json"]):
            row["fragments_json"] = "[]"
        kept.append(row)
    tables[TRANSACTIONS] = kept
    for page in tables[PAGES]:
        if (page["report_id"], page["page_number"]) in child_pages:
            page["native_text"] = "[redacted]"
        else:
            page["native_text"] = _mask_text(page["native_text"])
    for report in tables[REPORTS]:
        report["transaction_count"] = counts[report["report_id"]]


def _keep_published(tables, published, unmatched):
    """Add every published row that this build did not replace, in the published order.

    Stale readings remain eligible for retry until a successful replacement arrives.
    A report stays until its filing is read again, and a filing stays when the House no longer lists it. A filing whose
    line the House corrected gives way to the corrected line, but not before its report has been read under that line.
    The House lists some DocIDs more than once. When more of a DocID's lines are gone than are new, some were withdrawn
    and nothing says which, so they all stay. A new review of the same two filings replaces the earlier one. A link
    names their DocIDs but not their years, and the House has listed one DocID, 9110829, under each of 2008 to 2012.
    """
    read = set(map(_filing_key, tables[REPORTS]))
    reports = [row for row in published[REPORTS] if _filing_key(row) not in read]
    report_ids, held = {row["report_id"] for row in reports}, {row["filing_id"] for row in reports}
    moved = {row["filing_id"] for row in published[REPORTS]} - held
    known = {row["filing_id"] for row in published[INDEX]}
    new = Counter(_filing_key(row) for row in tables[INDEX] if row["filing_id"] not in known)
    gone = Counter(map(_filing_key, unmatched))

    def stays(row):
        key = _filing_key(row)
        return row["filing_id"] in held or (row["filing_id"] not in moved and gone[key] > new[key])

    filing = {row["report_id"]: _filing_key(row) for row in (*published[REPORTS], *tables[REPORTS])}

    def pair(link):
        return filing.get(link["original_report_id"]), filing.get(link["amended_report_id"])

    reviewed = set(map(pair, tables[LINKS]))
    tables[INDEX] += filter(stays, unmatched)
    tables[REPORTS] += reports
    for name in (PAGES, TRANSACTIONS):
        tables[name] += [row for row in published[name] if row["report_id"] in report_ids]
    tables[LINKS] += [row for row in published[LINKS] if pair(row) not in reviewed]
    tables[INDEX].sort(key=lambda row: row["index_year"])
    tables[REPORTS].sort(key=_filing_key)
    place = {row["report_id"]: number for number, row in enumerate(tables[REPORTS])}
    tables[PAGES].sort(key=lambda row: (place[row["report_id"]], row["page_number"]))
    tables[TRANSACTIONS].sort(key=lambda row: (place[row["report_id"]], row["row_number"]))


def candidate(selection, output_dir, evidence, *, store, published=None):
    """Write the tables of what ``selection`` names, with the ``published`` rows it does not replace."""
    from spicy_docs.reading.house_ptr import read_ptr_pdf
    from spicy_docs.sources.house_disclosures import PARSER_VERSION, report_url

    published = published or published_rows(None)
    loaded, filings = _indexes(store, selection)
    years = {index["year"] for index, _ in loaded}
    for index, body in loaded:
        evidence.retain_bytes(body, stage="house-index", raw_source=True, original_location=index["url"],
                              observed_at=index.get("observed_at"))
    tables = {name: [] for name in SCHEMAS}
    tables[INDEX], unmatched = _filing_rows(loaded, filings, published[INDEX])
    indexed = {}
    for row in tables[INDEX]:
        indexed.setdefault(_filing_key(row), []).append(row)
    indexed = {key: group[0] for key, group in indexed.items() if len(group) == 1}
    readable = {_filing_key(row) for row in published[REPORTS] if row["extraction_status"] == "native_layout"}
    left_out = list(selection.get("left_out", []))
    reports_by_doc, seen = {}, set()
    for source in sorted(selection.get("reports", []), key=lambda item: (item["year"], item["doc_id"])):
        key = (source["year"], source["doc_id"])
        doc = source["doc_id"]
        if key in seen or key not in indexed or indexed[key]["filing_type"] != "P":
            raise ValueError("House report selection is duplicate, absent from the index or not P")
        seen.add(key)
        if source["year"] not in years or source["url"] != report_url(source["year"], doc, ptr=True):
            raise ValueError("House report locator differs from its index identity")
        body = _original(store, source)
        evidence.retain_bytes(body, stage="house-ptr-pdf", raw_source=True,
                              original_location=source["url"], observed_at=source.get("observed_at"))
        reading = read_ptr_pdf(body, doc_id=doc)
        if problem := _contradiction(reading, indexed[key]):
            raise ValueError(problem)
        if reading["status"] != "native_layout" and key in readable:
            left_out.append(_leave_out(evidence, *key, f"The House's file can't be read ({reading['reason']}), so the "
                                                       "published reading and its trades stay"))
            continue
        report_id = _id(indexed[key]["filing_id"], source["sha256"])
        report = {"report_id": report_id, "filing_id": indexed[key]["filing_id"], "doc_id": doc,
                  "index_year": source["year"], "source_uri": source["url"], "source_sha256": source["sha256"],
                  "source_bytes": source["bytes"], "observed_at": source.get("observed_at"),
                  "extraction_status": reading["status"], "refusal_reason": reading["reason"],
                  "page_count": reading["page_count"], "transaction_count": len(reading["transactions"]),
                  **{name: reading.get(name) for name in ("parser_version", "backend", "backend_version", "model",
                                                         "filer_name_raw", "state_district_raw", "signed_date_raw")}}
        reports_by_doc.setdefault(doc, []).append(report)
        tables[REPORTS].append(report)
        for page in reading["pages"]:
            number = page["page_number"]
            tables[PAGES].append({"page_id": _id(report_id, number), "report_id": report_id, "doc_id": doc,
                                  "source_uri": source["url"], "source_sha256": source["sha256"],
                                  "page_number": number, "page_status": page["status"], "native_text": page["native_text"],
                                  "page_locator": source["url"] + f"#page={number}"})
        for transaction in reading["transactions"]:
            lower, upper, amount_status, currency = amount_range(transaction["amount_raw"])
            fragments = transaction["fragments"]
            row = {**{name: value for name, value in transaction.items() if name != "fragments"},
                   "transaction_id": _id(report_id, transaction["row_number"]), "report_id": report_id,
                   "filing_id": indexed[key]["filing_id"], "doc_id": doc,
                   "amount_lower_usd": lower, "amount_upper_usd": upper, "amount_status": amount_status,
                   "currency": currency, "source_uri": source["url"], "source_sha256": source["sha256"],
                   "page_locator": source["url"] + f"#page={transaction['page_number']}",
                   "fragments_json": _json(fragments)}
            tables[TRANSACTIONS].append(row)
        evidence.event("house-report-reading", doc_id=doc, year=source["year"], source_sha256=source["sha256"],
                       status=reading["status"], reason=reading["reason"], pages=reading["page_count"],
                       transactions=len(reading["transactions"]), parser_version=reading["parser_version"],
                       backend_version=reading["backend_version"])
    links = selection.get("reviewed_amendment_links", [])
    if links:
        review = selection["review"]
        path = Path(review["path"])
        if "sha256:" + hashlib.sha256(path.read_bytes()).hexdigest() != review["sha256"]:
            raise ValueError("House amendment review differs from its selected SHA-256")
        evidence.retain_file(path, stage="house-amendment-visual-review")
        for asset in review.get("assets", []):
            image = Path(asset["path"])
            if "sha256:" + hashlib.sha256(image.read_bytes()).hexdigest() != asset["sha256"]:
                raise ValueError("House visual review image differs from its selected SHA-256")
            evidence.retain_file(image, stage="house-raw-visual-image")
        link_ids = set()
        for link in links:
            def _resolve_report(prefix):
                doc_id, year = link[prefix + "_doc_id"], link.get(prefix + "_year")
                matches = [found for found in reports_by_doc.get(doc_id, ()) if year is None or found["index_year"] == year]
                if len(matches) != 1:
                    raise ValueError(f"House amendment link {prefix} doc_id {doc_id} is missing or ambiguous")
                return matches[0]

            original, amended = _resolve_report("original"), _resolve_report("amended")
            for key, report in (("original", original), ("amended", amended)):
                if link[key + "_source_sha256"] != report["source_sha256"]:
                    raise ValueError("House amendment link names a different original version")
                number = link[key + "_page_number"]
                if type(number) is not int or not 1 <= number <= report["page_count"]:
                    raise ValueError("House amendment review names an unavailable page")
            first, last = (
                indexed[(original["index_year"], original["doc_id"])],
                indexed[(amended["index_year"], amended["doc_id"])],
            )
            if (first["first"], first["last"], first["state_district"]) != (last["first"], last["last"], last["state_district"]):
                raise ValueError("House amendment review names different filers")
            if (original["doc_id"] == amended["doc_id"] or link["link_status"] != "reviewed_date_reference"
                    or not link["source_statement"].strip() or not link["uncertainty"].strip()
                    or _date(link["prior_filing_date_raw"])[0] != first["filing_date"]
                    or first["filing_date"] is None):
                raise ValueError("House amendment requires an explicit reviewed prior-filing-date reference")
            matching = [row for row in tables[INDEX] if row["filing_type"] == "P"
                        and (row["first"], row["last"], row["state_district"], row["filing_date"])
                        == (first["first"], first["last"], first["state_district"], first["filing_date"])]
            if len(matching) != 1:
                raise ValueError("House prior-filing-date reference is ambiguous in the selected index")
            row = {key: value for key, value in link.items()
                   if key not in {"prior_filing_date_raw", "original_year", "amended_year"}}
            row.update(link_id=_id(original["report_id"], amended["report_id"], review["sha256"]),
                       original_report_id=original["report_id"], amended_report_id=amended["report_id"],
                       review_sha256=review["sha256"],
                       original_page_locator=original["source_uri"] + f"#page={link['original_page_number']}",
                       amended_page_locator=amended["source_uri"] + f"#page={link['amended_page_number']}")
            if row["link_id"] in link_ids:
                raise ValueError("Duplicate House amendment link")
            link_ids.add(row["link_id"])
            tables[LINKS].append(row)
    read, listed = list(tables[REPORTS]), {row["filing_id"] for row in tables[INDEX]}
    _keep_published(tables, published, unmatched)
    before = len(tables[TRANSACTIONS])
    _protect_readings(tables)
    evidence.event("house-transaction-review", duplicates=before - len(tables[TRANSACTIONS]),
                   date_statuses=dict(Counter(row["transaction_date_status"] for row in tables[TRANSACTIONS])),
                   notification_statuses=dict(Counter(row["notification_date_status"] for row in tables[TRANSACTIONS])))
    report_ids = {row["report_id"] for row in tables[REPORTS]}
    if any(link[side] not in report_ids for link in tables[LINKS] for side in ("original_report_id", "amended_report_id")):
        raise ValueError("A published amendment link names a report the House has replaced; select a new review of it")
    output_dir.mkdir(parents=True, exist_ok=False)
    for name, schema in SCHEMAS.items():
        write_rows(tables[name], output_dir / (name + ".parquet"), schema)
    known = {row["filing_id"] for row in published[INDEX]}
    summary = {"scope": selection["scope"], "index_parser_version": PARSER_VERSION,
               "index_categories": sorted({row.filing_type for row in filings}),
               "rows": {name: len(rows) for name, rows in tables.items()},
               "new_filings": sum(row["filing_id"] not in known for row in tables[INDEX]),
               "unlisted_filings": sum(row["index_year"] in years and row["filing_id"] not in listed
                                       for row in tables[INDEX]),
               "reports": [{key: report[key] for key in ("doc_id", "extraction_status", "refusal_reason", "transaction_count")}
                           for report in read],
               "left_out": left_out, "waiting": selection.get("waiting", 0)}
    evidence.event("house-declared-population", **summary)
    return summary


def check_tables(directory, read_index=None):
    """Refuse written tables that lost a published filing, report, reading or amendment link, repeat an ID or disagree
    with their counts.

    This reads the files back with SQL and shares no code with the merge, so it sees the merge's own mistakes. It
    counts a DocID as often as the House listed it.
    """
    import duckdb

    from spicy_regs.sources.publication import parquet_scan

    scans = {name: parquet_scan([str(Path(directory) / (name + ".parquet"))]) for name in SCHEMAS}
    was = {name: parquet_scan([str(path)]) for name in (INDEX, REPORTS, LINKS)
           if (path := published_table(read_index, FAMILY, name + ".parquet")) is not None}
    problems = []
    with duckdb.connect() as con:
        for name, key in ((INDEX, "filing_id"), (REPORTS, "report_id"), (PAGES, "page_id"),
                          (TRANSACTIONS, "transaction_id"), (LINKS, "link_id")):
            repeated = con.sql(f"SELECT count(*) - count(DISTINCT {key}) FROM {scans[name]}").fetchall()[0][0]
            if repeated:
                problems.append(f"{repeated} repeated IDs in {name}")
        if was:
            key, readable = "SELECT index_year, doc_id FROM", "WHERE extraction_status = 'native_layout'"
            # A corrected entry can be published beside the old one, whose report couldn't be read again at the time.
            # Once the report has moved to the corrected entry, the old one goes and no new one takes its place.
            moved = f"""{key} {was[REPORTS]} o JOIN {scans[REPORTS]} r USING (index_year, doc_id)
                WHERE o.filing_id NOT IN (SELECT filing_id FROM {scans[INDEX]})
                    AND r.filing_id IN (SELECT filing_id FROM {was[INDEX]})"""

            def linked(tables):
                return f"""SELECT DISTINCT o.index_year, o.doc_id, a.index_year, a.doc_id FROM {tables[LINKS]}
                    JOIN {tables[REPORTS]} o ON o.report_id = original_report_id
                    JOIN {tables[REPORTS]} a ON a.report_id = amended_report_id"""

            for what, before, after in (
                ("filings", f"{key} {was[INDEX]}", f"{key} {scans[INDEX]} UNION ALL {moved}"),
                ("reports", f"{key} {was[REPORTS]}", f"{key} {scans[REPORTS]}"),
                ("readings", f"{key} {was[REPORTS]} {readable}", f"{key} {scans[REPORTS]} {readable}"),
                ("amendment links", linked(was), linked(scans)),
            ):
                lost = con.sql(f"{before} EXCEPT ALL ({after}) ORDER BY ALL").fetchall()
                if lost:
                    problems.append(f"{len(lost)} published {what} lost, such as {lost[0]}")
        # A PDF that is encrypted or over the page limit is counted but not read page by page.
        uneven = con.sql(f"""SELECT count(*) FROM {scans[REPORTS]} r
            LEFT JOIN {scans[INDEX]} f USING (filing_id)
            LEFT JOIN (SELECT report_id, count(*) AS n FROM {scans[PAGES]} GROUP BY 1) p USING (report_id)
            LEFT JOIN (SELECT report_id, count(*) AS n FROM {scans[TRANSACTIONS]} GROUP BY 1) t USING (report_id)
            WHERE f.filing_id IS NULL OR coalesce(t.n, 0) <> r.transaction_count OR (coalesce(p.n, 0) <> r.page_count
                AND coalesce(r.refusal_reason, '') NOT IN ('encrypted_pdf', 'page_budget_exceeded'))""").fetchall()[0][0]
        if uneven:
            problems.append(f"{uneven} reports without their filing, pages or transactions")
    if problems:
        raise ValueError("House tables are not safe to publish: " + "; ".join(problems))


def build(selection, output_dir, *, archive_root=None, read_index=None):
    output_dir = Path(output_dir)
    if (output_dir / "candidate").exists() or (output_dir / "generation").exists():
        raise ValueError("Use a fresh output directory for each House generation")
    evidence = CaptureEvidence(output_dir, FAMILY, archive_root=archive_root, policy="hash_only")
    try:
        snapshot = inherit_read_index(evidence, read_index)
        # The selection is derived control, never a publisher original.
        control = output_dir / "selection.json"
        control.write_text(_json(selection) + "\n")
        evidence.retain_control(control, stage="house-selection")
        summary = candidate(selection, output_dir / "candidate", evidence, store=open_raw(archive_root),
                            published=published_rows(read_index))
        check_tables(output_dir / "candidate", read_index)
        artifact = build_generation(
            output_dir / "generation", family=FAMILY,
            files=[output_dir / "candidate" / (name + ".parquet") for name in SCHEMAS],
            expected_keys=[name + ".parquet" for name in SCHEMAS],
            schemas={name: described_schema(schema) for name, schema in SCHEMAS.items()},
            inputs=evidence.inputs(), read_snapshot=snapshot,
        )
    except BaseException as error:
        evidence.finish(error)
        raise
    evidence.finish()
    (output_dir / "summary.json").write_text(_json(summary) + "\n")
    return artifact, evidence.artifact_dir, summary


def _parse_doc_arg(value: str):
    if ":" in value:
        year_text, doc_id = value.split(":", 1)
        if year_text.isdigit():
            return (int(year_text), doc_id)
    return value


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    for command in ("acquire-indexes", "acquire", "build"):
        sub = commands.add_parser(command)
        sub.add_argument("--output-dir", type=Path, required=True)
        sub.add_argument("--archive-root", type=Path)
        if command == "acquire-indexes":
            sub.add_argument("--year", type=int, action="append", dest="years",
                             help="Index year, repeatable; last year and this year when none is given")
        else:
            sub.add_argument("--selection", type=Path, required=True)
            sub.add_argument("--read-index", type=Path, help=READ_INDEX_HELP)
        if command == "acquire":
            reports = sub.add_mutually_exclusive_group(required=True)
            reports.add_argument("--doc-id", action="append", help="PTR DocID or YEAR:DOCID, repeatable")
            reports.add_argument("--all-unsaved", action="store_true", help="Read the entire selected backlog")
            reports.add_argument("--newest", type=int, help="Up to this many of the newest PTRs without a published report")
        if command != "build":
            sub.add_argument("--max-requests", type=int)
            sub.add_argument("--captures-out", type=Path, required=True)
    args = parser.parse_args()
    if args.command == "build":
        artifact, evidence, summary = build(json.loads(args.selection.read_text()), args.output_dir,
                                            archive_root=args.archive_root, read_index=args.read_index)
        print(_json({"artifact_digest": artifact.pin.artifact_digest, "evidence": str(evidence), **summary}))
        return
    if args.command == "acquire-indexes":
        selected = acquire_indexes(args.years, args.output_dir, max_requests=args.max_requests,
                                   archive_root=args.archive_root)
    else:
        selected = acquire(json.loads(args.selection.read_text()), [_parse_doc_arg(item) for item in args.doc_id or ()],
                           args.output_dir, newest=args.newest, read_index=args.read_index, all_unsaved=args.all_unsaved,
                           max_requests=args.max_requests, archive_root=args.archive_root)
    args.captures_out.write_text(_json(selected) + "\n")
    print(_json({"captures": str(args.captures_out), "reports": len(selected["reports"])}))


if __name__ == "__main__":
    main()
