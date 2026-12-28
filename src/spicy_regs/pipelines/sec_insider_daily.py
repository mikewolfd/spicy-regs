"""Read the newest insider reports (Forms 4 and 5) from the SEC, day by day, after its last quarterly file.

The SEC lists each day's reports that night. Every report is fetched once and written, with the others of its day, in
the layout of the SEC's own quarterly files, so one builder reads both. Days already in the published table are not
fetched again. Home addresses are in the reports but are never written.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import threading
import time
from collections.abc import Callable, Iterable, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from xml.etree.ElementTree import Element
from zipfile import ZIP_DEFLATED, ZipFile
from zoneinfo import ZoneInfo

import httpx
from spicy_docs.reading.xml import parse_xml

from spicy_regs.transforms.build_sec_insider_trades import MEMBERS, TEST_SEQUENCE

INDEX = "https://www.sec.gov/Archives/edgar/daily-index"
ARCHIVES = "https://www.sec.gov/Archives/"
USER_AGENT = "SpicyGov/1.0 (https://spicygov.ai; contact@spicygov.ai)"
#: Form 3 lists what a new insider holds, not trades.
FORMS = frozenset({"4", "4/A", "5", "5/A"})
#: The SEC allows ten requests a second.
MIN_INTERVAL_SECONDS = 0.15
WORKERS = 6
MAX_REPORT_BYTES = 32 * 1024 * 1024
#: The SEC withdraws a report now and then. More than this share of a day means that something else is wrong.
MAX_UNREADABLE = 0.01

_INDEX_NAME = re.compile(r"master\.(\d{8})\.idx")
_XML = re.compile(rb"<XML>\s*(<.*?)\s*</XML>", re.DOTALL)
_NUMBER = re.compile(r"[-+]?(\d+\.?\d*|\.\d+)([eE][-+]?\d+)?")
_RELATIONSHIPS = (
    ("isDirector", "Director"),
    ("isOfficer", "Officer"),
    ("isTenPercentOwner", "TenPercentOwner"),
    ("isOther", "Other"),
)

Rows = dict[str, list[dict[str, str]]]


class UnreadableReport(ValueError):
    """One report that the SEC lists but does not serve, or that is not a Form 4 or 5."""


@dataclass(frozen=True)
class Listed:
    """One report in a day's list."""

    accession: str
    form: str
    filed: date
    url: str


class SecClient:
    """Spaced requests to sec.gov, shared by several threads."""

    def __init__(self, *, transport=None, interval: float = MIN_INTERVAL_SECONDS, sleep: Callable = time.sleep):
        self._client = httpx.Client(headers={"User-Agent": USER_AGENT}, timeout=60, transport=transport)
        self._interval, self._sleep = interval, sleep
        self._lock, self._next = threading.Lock(), 0.0

    def get(self, url: str) -> bytes | None:
        """The file, or None when the SEC has none there."""
        for attempt in range(6):
            with self._lock:
                now = time.monotonic()
                wait = max(0.0, self._next - now)
                self._next = max(self._next, now) + self._interval
            self._sleep(wait)
            try:
                answer = self._client.get(url)
            except httpx.TransportError as error:
                problem: object = error
            else:
                if answer.status_code == 200:
                    return answer.content
                if answer.status_code == 404:
                    return None
                if answer.status_code != 429 and answer.status_code < 500:
                    raise RuntimeError(f"The SEC answered {answer.status_code} for {url}")
                problem = answer.status_code
            self._sleep(5 * 2**attempt)
        raise RuntimeError(f"The SEC did not serve {url}: {problem}")


def quarter_of(day: date) -> str:
    return f"{day.year}q{(day.month + 2) // 3}"


def end_of_quarter(quarter: str) -> date:
    year, number = int(quarter[:4]), int(quarter[5])
    return date(year + number // 4, number % 4 * 3 + 1, 1) - timedelta(days=1)


def listed_days(client: SecClient, after: date, before: date) -> list[date]:
    """The days between the two for which the SEC has a list of reports."""
    days: list[date] = []
    start = after + timedelta(days=1)
    quarters = {quarter_of(start + timedelta(days=n)) for n in range((before - start).days)}
    for quarter in sorted(quarters):
        body = client.get(f"{INDEX}/{quarter[:4]}/QTR{quarter[5]}/index.json")
        if body is None:  # The first days of a quarter have no folder yet.
            continue
        for item in json.loads(body)["directory"]["item"]:
            if match := _INDEX_NAME.fullmatch(item["name"]):
                days.append(datetime.strptime(match[1], "%Y%m%d").date())
    return sorted(day for day in days if after < day < before)


def index_url(day: date) -> str:
    return f"{INDEX}/{day.year}/QTR{quarter_of(day)[5]}/master.{day:%Y%m%d}.idx"


def read_index(body: bytes) -> list[Listed]:
    """The Forms 4 and 5 in one day's list. Each is listed under its company and again under every owner."""
    found: dict[str, Listed] = {}
    for line in body.decode("latin-1").splitlines():
        parts = line.split("|")
        if len(parts) != 5 or parts[2] not in FORMS:
            continue
        accession = parts[4].rsplit("/", 1)[-1].removesuffix(".txt")
        if not re.fullmatch(r"\d{10}-\d{2}-\d{6}", accession):
            raise ValueError(f"SEC daily list has an unknown path {parts[4]}")
        if int(accession[-6:]) < TEST_SEQUENCE:
            filed = datetime.strptime(parts[3].replace("-", ""), "%Y%m%d").date()
            found.setdefault(accession, Listed(accession, parts[2], filed, ARCHIVES + parts[4]))
    return list(found.values())


def _text(node: Element | None, path: str) -> str:
    found = node.find(path) if node is not None else None
    return " ".join("".join(found.itertext()).split()) if found is not None else ""


def _date(text: str) -> str:
    """The SEC's quarterly files write 2026-09-21 as 21-SEP-2026. A report may add a time zone."""
    try:
        return date.fromisoformat(text[:10]).strftime("%d-%b-%Y").upper()
    except ValueError:
        return ""


def read_report(body: bytes, listed: Listed) -> Rows:
    """The rows that one report adds to each member of a quarterly file."""
    found = _XML.search(body)
    if found is None:
        raise UnreadableReport(f"{listed.accession} has no XML")
    root = parse_xml(found[1], max_bytes=MAX_REPORT_BYTES, error_type=UnreadableReport, label=listed.accession)
    if root.tag != "ownershipDocument" or not _text(root, "issuer/issuerCik"):
        raise UnreadableReport(f"{listed.accession} is not an ownership report")
    key = {"ACCESSION_NUMBER": listed.accession}
    owners = [
        key
        | {
            "RPTOWNERCIK": _text(owner, "reportingOwnerId/rptOwnerCik"),
            "RPTOWNERNAME": _text(owner, "reportingOwnerId/rptOwnerName"),
            "RPTOWNER_RELATIONSHIP": ",".join(
                label
                for tag, label in _RELATIONSHIPS
                if _text(owner, f"reportingOwnerRelationship/{tag}").lower() in ("1", "true")
            ),
            "RPTOWNER_TITLE": _text(owner, "reportingOwnerRelationship/officerTitle"),
            "RPTOWNER_TXT": _text(owner, "reportingOwnerRelationship/otherText"),
        }
        for owner in root.findall("reportingOwner")
    ]
    if not owners:
        raise UnreadableReport(f"{listed.accession} names no owner")
    trades = [
        key
        | {
            "NONDERIV_TRANS_SK": str(number),
            "SECURITY_TITLE": _text(trade, "securityTitle/value"),
            "TRANS_DATE": _date(_text(trade, "transactionDate/value")),
            "TRANS_CODE": _text(trade, "transactionCoding/transactionCode"),
            "TRANS_SHARES": _text(trade, "transactionAmounts/transactionShares/value"),
            "TRANS_PRICEPERSHARE": _text(trade, "transactionAmounts/transactionPricePerShare/value"),
            "TRANS_PRICEPERSHARE_FN": ", ".join(
                note.get("id", "") for note in trade.findall("transactionAmounts/transactionPricePerShare/footnoteId")
            ),
            "TRANS_ACQUIRED_DISP_CD": _text(trade, "transactionAmounts/transactionAcquiredDisposedCode/value"),
            "SHRS_OWND_FOLWNG_TRANS": _text(trade, "postTransactionAmounts/sharesOwnedFollowingTransaction/value"),
            "DIRECT_INDIRECT_OWNERSHIP": _text(trade, "ownershipNature/directOrIndirectOwnership/value"),
            "NATURE_OF_OWNERSHIP": _text(trade, "ownershipNature/natureOfOwnership/value"),
        }
        for number, trade in enumerate(root.findall("nonDerivativeTable/nonDerivativeTransaction"), 1)
    ]
    for trade in trades:
        for name in ("TRANS_SHARES", "TRANS_PRICEPERSHARE", "SHRS_OWND_FOLWNG_TRANS"):
            if trade[name] and not _NUMBER.fullmatch(trade[name]):
                raise UnreadableReport(f"{listed.accession} has {trade[name]!r} for a number")
    report = key | {
        "FILING_DATE": listed.filed.strftime("%d-%b-%Y").upper(),
        "DATE_OF_ORIG_SUB": _date(_text(root, "dateOfOriginalSubmission")),
        "DOCUMENT_TYPE": listed.form,
        "ISSUERCIK": _text(root, "issuer/issuerCik"),
        "ISSUERNAME": _text(root, "issuer/issuerName"),
        "ISSUERTRADINGSYMBOL": _text(root, "issuer/issuerTradingSymbol"),
        "AFF10B5ONE": _text(root, "aff10b5One"),
        "SOURCE_URL": listed.url,
        "SOURCE_SHA256": "sha256:" + hashlib.sha256(body).hexdigest(),
    }
    notes = [
        key | {"FOOTNOTE_ID": note.get("id", ""), "FOOTNOTE_TXT": " ".join("".join(note.itertext()).split())}
        for note in root.findall("footnotes/footnote")
    ]
    return {"SUBMISSION": [report], "REPORTINGOWNER": owners, "NONDERIV_TRANS": trades, "FOOTNOTES": notes}


def write_day(path: Path, reports: Iterable[Rows]) -> None:
    held = list(reports)
    partial = path.with_suffix(".partial")
    with ZipFile(partial, "w", ZIP_DEFLATED) as archive:
        for member, columns in MEMBERS.items():
            lines = ["\t".join(columns)]
            lines += ["\t".join(row.get(name, "") for name in columns) for report in held for row in report[member]]
            archive.writestr(f"{member}.tsv", "\n".join(lines) + "\n")
    partial.rename(path)


def read_day(client: SecClient, day: date, folder: Path, seen: set[str]) -> dict[str, object]:
    """Write one day's reports to ``YYYYMMDD_form4.zip``. ``seen`` skips a report that an earlier day also lists."""
    body = client.get(index_url(day))
    if body is None:
        raise RuntimeError(f"The SEC's list for {day} is gone")
    listed = [item for item in read_index(body) if item.accession not in seen]
    seen.update(item.accession for item in listed)
    unreadable: list[str] = []

    def read(item: Listed) -> Rows | None:
        report = client.get(item.url)
        try:
            if report is None:
                raise UnreadableReport(f"{item.accession} is not there")
            return read_report(report, item)
        except UnreadableReport as error:
            unreadable.append(str(error))
            return None

    with ThreadPoolExecutor(WORKERS) as pool:
        reports = [report for report in pool.map(read, listed) if report is not None]
    if len(unreadable) > max(3, MAX_UNREADABLE * len(listed)):
        raise RuntimeError(f"{len(unreadable)} of {len(listed)} reports of {day} can't be read: {unreadable[:5]}")
    write_day(folder / f"{day:%Y%m%d}_form4.zip", reports)
    trades = sum(len(report["NONDERIV_TRANS"]) for report in reports)
    return {"day": day.isoformat(), "reports": len(reports), "trades": trades, "unreadable": unreadable}


def last_day_held(published: Path | None, newest_quarter: str) -> date:
    """The last day covered by the quarterly files or, after them, by the published table."""
    held = end_of_quarter(newest_quarter)
    if published is not None:
        import duckdb

        ((newest,),) = duckdb.execute(
            "SELECT max(filing_date) FROM read_parquet(?) WHERE quarter > ?", [str(published), newest_quarter]
        ).fetchall()
        if newest:
            held = max(held, date.fromisoformat(newest))
    return held


def read_new_days(
    folder: Path, after: date, before: date, *, minutes: float, client: SecClient | None = None
) -> list[dict[str, object]]:
    """Read every listed day in order, oldest first, so a run that stops at its time limit leaves no hole."""
    client = client or SecClient()
    folder.mkdir(parents=True, exist_ok=True)
    deadline = time.monotonic() + minutes * 60
    seen: set[str] = set()
    done = []
    for day in listed_days(client, after, before):
        if time.monotonic() > deadline:
            print(f"Stopped before {day} at the time limit. The next run goes on from there.", flush=True)
            break
        done.append(read_day(client, day, folder, seen))
        print(json.dumps(done[-1]), flush=True)
    return done


def main(argv: Sequence[str] | None = None) -> None:
    from spicy_regs.pipelines.sec_insider_trades import quarters_in

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--files", type=Path, required=True, help="Folder with the SEC's YYYYqN_form345.zip files")
    parser.add_argument("--published", type=Path, help="The published table, whose newer days are kept")
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--minutes", type=float, default=180)
    args = parser.parse_args(argv)
    newest = quarters_in(args.files)[-1][0]
    # The list of a day is complete once that day has ended in Washington.
    today = datetime.now(UTC).astimezone(ZoneInfo("America/New_York")).date()
    after = last_day_held(args.published, newest)
    done = read_new_days(args.output_dir, after, today, minutes=args.minutes)
    print(f"Read {len(done)} days after {after}")


if __name__ == "__main__":
    main()
