"""Recover attachment text for a pinned comment inventory, once per distinct file.

What goes in: an inventory with one row per comment version, attachment position and format; the pinned
comments member it was cut from; and the central raw archive.

What happens, as four resumable stages over one work directory:

``inventory``
    Re-read every listed format from the pinned comments row. A row whose comment version, position, format,
    size or attachment identifier no longer agrees is a ``version_mismatch`` and is never fetched. Originals the
    archive already holds for the exact publisher URL are reused before any public read.
``fetch``
    Read the files still missing through SpicyDocs' keyless ``downloads.regulations.gov`` reader, smallest
    first and at a fixed request rate. The host blocks a client that asks too fast (roughly 8,000 files in two
    minutes drew a block on 2026-12-13), so a rejection pauses the run instead of failing every later file.
    Each body is retained through :class:`~spicy_regs.source_evidence.CaptureEvidence` before anything
    parses it. Below the retention floor the same writer records the digest only and the bytes wait in a
    private spool through extraction until the archive verifies custody.
``extract``
    Read each distinct file once, keyed by its SHA-256. PDFs keep their native text layer page by page and
    send pages without a usable layer to Tesseract; ``.doc`` and ``.docx`` use the shared Word reader. Magic
    decides the reader because the extension is a publisher claim.
``retain``
    Promote spooled originals to the private archive. Reacquire legacy missing files only on an exact digest match.
``report``
    Give every format, position and post exactly one outcome and reconcile the totals with the inventory.

What comes out: ``work.sqlite`` (state), ``text/part-*.parquet`` (one row per page of each distinct file),
``formats.parquet``, ``positions.parquet``, ``posts.parquet`` and ``summary.json``.

How we check it: a link is a lead until its bytes are held. The publisher states no checksum, so the declared
byte size is the only binding between a comment version and the file now served; a different size is a
``version_mismatch`` whose text is kept but never offered as evidence for that version. When the publisher
declares no size (null or zero), the file cannot be size-verified and is explicitly tagged
``size_check='undeclared'``. Nothing here writes to the comments tables, so text already in a release is never
replaced. Re-running a stage keeps every finished row; only failures are attempted again, and extraction retries
read the retained bytes instead of the network.
"""

from __future__ import annotations

import argparse
import faulthandler
import fcntl
import hashlib
import json
import math
import multiprocessing
import os
import shutil
import signal
import sqlite3
import time
import warnings
from collections.abc import Callable, Iterable, Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing, contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from multiprocessing.connection import Connection, wait
from pathlib import Path
from threading import Event, Lock, local
from typing import Any

FAMILY = "comment-attachments"
STAGE = "comment-attachment"
#: Recorded on every digest-only receipt written below the retention floor.
DISK_FLOOR_DECISION = "ss-wap6-disk-floor-2026-12-13"
PUBLISHER = "regulations.gov-downloads"

#: Ticket vocabulary, best first: a position takes the best outcome among its formats.
OUTCOMES = (
    "usable_text",
    "partial_text",
    "valid_empty",
    "failed_extraction",
    "unreadable",
    "version_mismatch",
    "restricted",
    "missing",
)
#: Fewer non-space characters than this is an empty document, not evidence.
MIN_USABLE_CHARS = 20
#: Content types this host has served for a declared pdf, doc or docx; anything else is kept and flagged.
MEDIA_TYPES = (
    "application/pdf",
    "application/msword",
    "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
    "application/octet-stream",
    "binary/octet-stream",
)
GIB = 1024**3
#: Set by SIGTERM or SIGINT: finish the file in hand, write what is pending, and leave a clean checkpoint.
STOP = Event()

_SCHEMA = """
CREATE TABLE IF NOT EXISTS formats(
  row_no INTEGER, slot INTEGER, rendition INTEGER, priority INTEGER, comment_id TEXT, modify_date TEXT,
  agency_code TEXT, docket_id TEXT, attachment_id TEXT, attachment_modified TEXT, fmt TEXT, declared_size INTEGER,
  url TEXT, title TEXT, listing_check TEXT NOT NULL, prior_text_status TEXT, retained_json TEXT,
  PRIMARY KEY(row_no, slot, rendition));
CREATE INDEX IF NOT EXISTS formats_url ON formats(url);
CREATE TABLE IF NOT EXISTS fetches(
  url TEXT PRIMARY KEY, state TEXT NOT NULL, cause TEXT, http_status INTEGER, sha256 TEXT, byte_size INTEGER,
  content_type TEXT, etag TEXT, last_modified TEXT, observed_at TEXT, retained INTEGER, reused INTEGER,
  receipt_key TEXT, evidence_run TEXT, attempts INTEGER NOT NULL DEFAULT 1);
CREATE INDEX IF NOT EXISTS fetches_sha ON fetches(sha256);
CREATE TABLE IF NOT EXISTS objects(
  sha256 TEXT PRIMARY KEY, state TEXT NOT NULL, cause TEXT, kind TEXT, byte_size INTEGER, pages INTEGER,
  pages_native INTEGER, pages_ocr INTEGER, pages_ocr_skipped INTEGER, pages_failed INTEGER, chars INTEGER,
  extractor TEXT, part TEXT, seconds REAL, attempts INTEGER NOT NULL DEFAULT 1);
CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);
"""

#: One outcome and one cause per format. ``declared_size`` of zero or null is the publisher declining to state
#: a size, so there is nothing to compare; such files are NOT size-verified and are tagged ``size_check='undeclared'``.
_OUTCOME_VIEW = """
CREATE TEMP VIEW format_outcomes AS
SELECT f.*, x.state AS fetch_state, x.http_status, x.sha256, x.byte_size, x.content_type, x.etag, x.observed_at,
       CASE WHEN x.state='ok' AND x.sha256 IS NOT NULL
            THEN coalesce((SELECT max(r.retained) FROM fetches r WHERE r.sha256=x.sha256 AND r.state='ok'), x.retained)
            ELSE x.retained END AS retained,
       x.reused,
       CASE WHEN x.state='ok' AND x.sha256 IS NOT NULL
            THEN coalesce(x.receipt_key, (SELECT min(r.receipt_key) FROM fetches r WHERE r.sha256=x.sha256 AND r.state='ok' AND r.retained=1))
            ELSE x.receipt_key END AS receipt_key,
       o.state AS object_state, o.kind, o.pages, o.pages AS pages_total,
       (o.pages_native + o.pages_ocr) AS pages_extracted, o.pages_native, o.pages_ocr,
       o.pages_ocr_skipped, o.pages_failed, o.chars, o.extractor, o.part,
  CASE WHEN x.state='ok' AND coalesce(f.declared_size,0)<=0 THEN 'undeclared'
       WHEN x.state='ok' AND x.byte_size=f.declared_size THEN 'matched'
       WHEN x.state='ok' THEN 'mismatched' END AS size_check,
  CASE WHEN f.listing_check='restricted' THEN 'restricted'
       WHEN f.listing_check<>'match' THEN 'version_mismatch'
       WHEN x.state IS NULL THEN 'missing'
       WHEN x.state='restricted' THEN 'restricted'
       WHEN x.state<>'ok' THEN 'missing'
       WHEN coalesce(f.declared_size,0)>0 AND x.byte_size<>f.declared_size THEN 'version_mismatch'
       WHEN o.state IS NULL THEN 'failed_extraction'
       WHEN o.state='usable_text' AND (coalesce(o.pages_failed,0)>0 OR coalesce(o.pages_ocr_skipped,0)>0) THEN 'partial_text'
       ELSE o.state END AS outcome,
  CASE WHEN f.listing_check<>'match' THEN 'listing_'||f.listing_check
       WHEN x.state IS NULL THEN 'not_attempted'
       WHEN x.state<>'ok' THEN coalesce(x.cause, x.state)
       WHEN coalesce(f.declared_size,0)>0 AND x.byte_size<>f.declared_size THEN 'served_size_differs_from_declared'
       WHEN o.state IS NULL THEN 'extraction_not_attempted'
       WHEN o.state='usable_text' AND coalesce(o.pages_failed,0)>0 THEN coalesce(o.cause, 'page_errors')
       WHEN o.state='usable_text' AND coalesce(o.pages_ocr_skipped,0)>0 THEN coalesce(o.cause, 'pages_outside_recognition_bound')
       ELSE coalesce(o.cause, CASE WHEN o.pages_ocr>0 AND o.pages_native=0 THEN 'ocr'
                                   WHEN o.pages_ocr>0 THEN 'native_and_ocr'
                                   WHEN o.state='usable_text' THEN 'native' ELSE o.state END) END AS cause
FROM formats f LEFT JOIN fetches x USING(url) LEFT JOIN objects o USING(sha256)
"""


def _now() -> str:
    return datetime.now(UTC).isoformat()


def _sleep_stop(seconds: float) -> None:
    """Wait up to ``seconds``, waking immediately if ``STOP`` is set."""
    if seconds > 0:
        STOP.wait(seconds)


@contextmanager
def _work_lock(work: Path) -> Iterator[None]:
    """Exclusive advisory lock shared between ``extract`` flushes and ``report``."""
    work.mkdir(parents=True, exist_ok=True)
    with (work / "text.lock").open("a+") as handle:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)


def file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        while chunk := stream.read(1 << 22):
            digest.update(chunk)
    return digest.hexdigest()


def connect(work: Path) -> sqlite3.Connection:
    """The work database: one writer per stage, readers welcome while it runs."""
    work.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(work / "work.sqlite", timeout=120, isolation_level=None)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("PRAGMA synchronous=NORMAL")
    db.executescript(_SCHEMA)
    return db


def _log_resources(work: Path, stage: str, archive_root: Path, **fields: Any) -> None:
    """One line per batch: enough to see whether disk, load or the source is the limit."""
    usage = shutil.disk_usage(archive_root)
    line = {"at": _now(), "stage": stage, "free_bytes": usage.free, "load1": round(os.getloadavg()[0], 2), **fields}
    with (work / "resources.jsonl").open("a") as stream:
        stream.write(json.dumps(line, sort_keys=True) + "\n")


# --------------------------------------------------------------------------- inventory


def retained_attachment_urls(raw_root: Path) -> dict[str, tuple[str, int]]:
    """Publisher URL -> (sha256, bytes) for every attachment body an archive receipt already binds.

    Only a receipt that names both the exact ``downloads.regulations.gov`` URL and a stored object counts;
    a digest-only receipt proves a past read, not custody. This is also what lets a retry after a lost work
    database find its own earlier downloads.
    """
    found: dict[str, tuple[str, int]] = {}
    needle = b"https://downloads.regulations.gov/"
    receipts = raw_root / "acquisitions"
    if not receipts.is_dir():
        return found
    for path in receipts.rglob("*"):
        if not path.is_file():
            continue
        body = path.read_bytes()
        if needle not in body:
            continue
        try:
            files = json.loads(body).get("files") or []
        except ValueError:
            continue
        for item in files:
            urls = [item.get("source_url")] + [
                seen.get("fileUrl")
                for seen in (item.get("receipt_context") or {}).get("declared_rendition_observations") or []
            ]
            digest, size, stored = item.get("sha256"), item.get("bytes"), item.get("object")
            if not (stored and digest and isinstance(size, int) and (raw_root / stored).is_file()):
                continue
            for url in urls:
                if isinstance(url, str) and url.startswith(needle.decode()):
                    found[url] = (digest.removeprefix("sha256:"), size)
    return found


def _retained_comment_versions(catalog: Path, wanted: set[str]) -> dict[str, list[str]]:
    """Comment ID -> local paths of retained comment JSON originals, from the selected source catalog."""
    paths: dict[str, list[str]] = {}
    with closing(sqlite3.connect(f"file:{catalog}?mode=ro", uri=True)) as db:
        rows = db.execute(
            "SELECT name, local_path, coalesce(json_extract(data,'$.mapping.content_metadata.native_id'), "
            "json_extract(data,'$.source_record_key')) FROM files "
            "WHERE collection_id IN ('family:comments-mirror','family:regulations-mirrulations') "
            "AND status='held' AND local_path IS NOT NULL"
        )
        for name, path, native_id in rows:
            identity = (native_id or name).rsplit("/", 1)[-1].removesuffix(".json")
            if identity in wanted and path not in paths.setdefault(identity, []):
                paths[identity].append(path)
    return paths


def _json_listing(path: str) -> tuple[str | None, list[list[tuple[str, str, int | None]]]] | None:
    """(modifyDate, per-attachment formats) from one retained Regulations.gov comment JSON, or ``None``."""
    import gzip

    try:
        body = Path(path).read_bytes()
        record = json.loads(gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body)
        data = record["data"]
        attachments = [
            [
                (entry.get("fileUrl"), str(entry.get("format") or "").strip().lstrip(".").lower(), entry.get("size"))
                for entry in (item.get("attributes") or {}).get("fileFormats") or []
            ]
            for item in record.get("included") or []
            if item.get("type") == "attachments"
        ]
        return (data.get("attributes") or {}).get("modifyDate"), attachments
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        return None


def _retained_json_state(row: dict, listings: list[tuple[str | None, list]]) -> str:
    """How the retained comment JSON, if any, bears on this pinned format."""
    if not listings:
        return "not_retained"
    same = [formats for modified, formats in listings if modified == row["modify_date"]]
    if not same:
        return "other_version_only"
    wanted = (row["url"], row["fmt"], row["declared_size"])
    return "agrees" if any(wanted in attachment for formats in same for attachment in formats) else "differs"


def build_inventory(
    work: Path,
    *,
    inventory: Path,
    inventory_sha256: str,
    comments: Path,
    comments_sha256: str,
    raw_root: Path,
    catalog: Path | None = None,
    verify_comments_digest: bool = True,
) -> dict:
    """Pin the inputs, resolve every format against the pinned row and record what the archive already holds."""
    import duckdb
    from spicy_docs.sources.regulations_gov.attachments import RegulationsGovAttachmentError, attachment_locator

    if file_sha256(inventory) != inventory_sha256:
        raise ValueError("inventory digest differs from its pin")
    if verify_comments_digest and file_sha256(comments) != comments_sha256:
        raise ValueError("comments member digest differs from its pin")
    con = duckdb.connect(config={"threads": 4, "memory_limit": "6GB"})
    cursor = con.execute(
        """
        WITH inv AS (FROM read_parquet(?)),
        picked AS (
            SELECT file_row_number AS row_no, comment_id, modify_date, attachments, text_extraction_status
            FROM read_parquet(?, file_row_number=true) WHERE file_row_number IN (SELECT row_no FROM inv)
        ), resolved AS (
            SELECT i.*, r.row_no IS NOT NULL AS has_row, r.comment_id AS row_comment_id,
                   r.modify_date AS row_modify_date, r.text_extraction_status AS prior_text_status,
                   r.attachments[i.slot + 1] AS a
            FROM inv i LEFT JOIN picked r USING(row_no)
        )
        SELECT row_no, slot, rendition, priority, comment_id, modify_date, agency_code, docket_id, attachment_id,
               attachment_modified, fmt, declared_size, a.formats[rendition + 1].url AS url, a.title AS title,
               CASE WHEN NOT has_row THEN 'row_missing'
                    WHEN row_comment_id IS DISTINCT FROM comment_id OR row_modify_date IS DISTINCT FROM modify_date
                         THEN 'comment_version_differs'
                    WHEN a IS NULL THEN 'position_missing'
                    WHEN a.restrict_reason IS NOT NULL OR a.restrict_reason_type IS NOT NULL THEN 'restricted'
                    WHEN a.formats[rendition + 1] IS NULL THEN 'format_missing'
                    WHEN lower(ltrim(trim(a.formats[rendition + 1].format), '.')) IS DISTINCT FROM fmt
                         OR a.formats[rendition + 1].size IS DISTINCT FROM declared_size
                         OR a.attachment_id IS DISTINCT FROM attachment_id
                         OR a.modify_date IS DISTINCT FROM attachment_modified THEN 'format_differs'
                    ELSE 'match' END AS listing_check,
               prior_text_status
        FROM resolved ORDER BY row_no, slot, rendition
        """,
        [str(inventory), str(comments)],
    )
    names = [column[0] for column in cursor.description]
    rows = [dict(zip(names, values, strict=True)) for values in cursor.fetchall()]
    con.close()

    for row in rows:
        if row["listing_check"] != "match":
            continue
        try:
            locator = attachment_locator(row["url"])
        except RegulationsGovAttachmentError:
            row["listing_check"] = "locator_refused"
            continue
        if locator.document_id != row["comment_id"] or locator.kind != "attachment":
            row["listing_check"] = "locator_names_another_record"

    listings: dict[str, list] = {}
    if catalog is not None:
        held = _retained_comment_versions(catalog, {row["comment_id"] for row in rows})
        listings = {identity: [seen for path in paths if (seen := _json_listing(path))] for identity, paths in held.items()}
    for row in rows:
        row["retained_json"] = _retained_json_state(row, listings.get(row["comment_id"], []))
        if row["listing_check"] == "match" and row["retained_json"] == "differs":
            row["listing_check"] = "retained_json_differs"

    reusable = retained_attachment_urls(raw_root)
    db = connect(work)
    columns = [*names, "retained_json"]
    with db:
        db.execute("BEGIN IMMEDIATE")
        db.execute("DELETE FROM formats")
        db.executemany(
            f"INSERT INTO formats({','.join(columns)}) VALUES({','.join('?' * len(columns))})",
            [[row[name] for name in columns] for row in rows],
        )
        reused = 0
        for row in rows:
            held_bytes = reusable.get(row["url"]) if row["listing_check"] == "match" else None
            if held_bytes is None:
                continue
            reused += db.execute(
                "INSERT OR IGNORE INTO fetches(url,state,cause,sha256,byte_size,observed_at,retained,reused) "
                "VALUES(?,?,?,?,?,?,1,1)",
                [row["url"], "ok", "reused_retained_original", *held_bytes, _now()],
            ).rowcount
        manifest = {
            "inventory": {"path": str(inventory), "sha256": inventory_sha256},
            "comments": {"path": str(comments), "sha256": comments_sha256, "digest_verified": verify_comments_digest},
            "catalog": str(catalog) if catalog else None,
            "raw_root": str(raw_root),
            "formats": len(rows),
            "positions": len({(row["row_no"], row["slot"]) for row in rows}),
            "posts": len({row["row_no"] for row in rows}),
            "dockets": len({row["docket_id"] for row in rows}),
            "listing_check": _tally(row["listing_check"] for row in rows),
            "retained_json": _tally(row["retained_json"] for row in rows),
            "formats_without_attachment_id": sum(row["attachment_id"] is None for row in rows),
            "retained_originals_found": len(reusable),
            "retained_originals_reused": reused,
            "built_at": _now(),
        }
        db.execute("INSERT OR REPLACE INTO meta VALUES('inventory', ?)", [json.dumps(manifest, sort_keys=True)])
        db.execute("COMMIT")
    db.close()
    (work / "inventory.json").write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
    return manifest


def _tally(values: Iterable[Any]) -> dict[str, int]:
    counts: dict[str, int] = {}
    for value in values:
        counts[str(value)] = counts.get(str(value), 0) + 1
    return dict(sorted(counts.items()))


# --------------------------------------------------------------------------- fetch


@dataclass(frozen=True)
class Fetched:
    """One public read: the state it ends in and, for a served file, the exact response."""

    url: str
    state: str
    cause: str | None = None
    http_status: int | None = None
    capture: Any = None
    retry_after: float | None = None
    transport_error: bool = False


def _is_host_rejection(fetched: Fetched) -> bool:
    """True when the host rejected or throttled the client rather than answering about the file."""
    if fetched.state != "error":
        return False
    return fetched.http_status in (401, 403, 429) or (fetched.http_status is not None and fetched.http_status >= 500)


def fetch_one(acquirer: Any, url: str, declared_size: int | None, *, max_bytes: int) -> Fetched:
    """Read one declared file. Only 404/410 mean absent and only S3's AccessDenied means restricted."""
    import httpx
    from spicy_docs.sources.regulations_gov.attachments import (
        RegulationsGovAttachmentError,
        RegulationsGovAttachmentUnavailableError,
        attachment_refusal_kind,
    )
    from spicy_docs.transport.captured import attached_capture
    from spicy_docs.transport.credentials import CredentialRefusedError
    from spicy_docs.transport.http import RetryableHTTPStatusError
    from spicy_docs.transport.retry import retry_after_seconds

    if declared_size is not None and declared_size > max_bytes:
        return Fetched(url, "too_large", "declared_size_exceeds_capture_bound")
    try:
        _, capture = acquirer.capture_validated(
            url,
            media_types=MEDIA_TYPES,
            parse=lambda _response, _limit: None,
            max_bytes=max_bytes,
            unavailable=RegulationsGovAttachmentUnavailableError,
            context={"operation": STAGE, "url": url, "declaredSize": declared_size, "maxBytes": max_bytes},
        )
    except RegulationsGovAttachmentUnavailableError as error:
        return Fetched(url, "missing", f"http_{error.capture.status_code}", error.capture.status_code)
    except CredentialRefusedError as error:
        refused = getattr(error, "refused_response", None)
        kind = attachment_refusal_kind(getattr(refused, "response_bytes", None))
        state = "restricted" if kind == "object-access-denied" else "error"
        return Fetched(url, state, kind.replace("-", "_"), getattr(refused, "status_code", 403))
    except RetryableHTTPStatusError as error:
        status = error.response.status_code
        delay = retry_after_seconds(error.response.headers.get("retry-after"), now=datetime.now(UTC))
        if delay is not None and not math.isfinite(delay):
            delay = None
        return Fetched(url, "error", f"http_{status}", status, retry_after=delay)
    except RegulationsGovAttachmentError as error:
        capture = attached_capture(error)
        if capture is None:
            oversize = "bound" in str(error) or "exceed" in str(error)
            return Fetched(url, "too_large" if oversize else "error", "exceeds_capture_bound" if oversize else "response_refused")
        if capture.status_code != 200:
            return Fetched(url, "error", "response_refused", capture.status_code)
        return Fetched(url, "ok", "unexpected_content_type", 200, capture)
    except (ConnectionError, OSError, TimeoutError, httpx.RequestError) as error:
        return Fetched(url, "error", type(error).__name__, transport_error=True)
    except Exception as error:  # other unexpected failure: keep the row and move on
        cause = "exceeds_capture_bound" if "bound" in str(error) or "exceed" in str(error) else type(error).__name__
        return Fetched(url, "too_large" if cause == "exceeds_capture_bound" else "error", cause)
    return Fetched(url, "ok", None, capture.status_code, capture)


class _Retention:
    """One evidence run per batch; bodies go to the archive above the floor and to the spool below it."""

    def __init__(self, work: Path, raw_root: Path, *, retain_floor: int) -> None:
        self.work, self.raw_root, self.retain_floor = work, raw_root, retain_floor
        self.spool = work / "spool"
        self.spool.mkdir(mode=0o700, exist_ok=True)
        self.warned = False
        self._evidence: Any = None

    def _open(self) -> Any:
        if self._evidence is None:
            from spicy_regs.source_evidence import CaptureEvidence

            self._evidence = CaptureEvidence(self.work, FAMILY, archive_root=self.raw_root)
        return self._evidence

    def keep(self, fetched: Fetched, **fields: Any) -> dict:
        """Retain one served body before anything parses it and return the fetch row to record."""
        from importlib.metadata import version

        capture, evidence = fetched.capture, self._open()
        full = shutil.disk_usage(self.raw_root).free >= self.retain_floor
        if full:
            receipt = evidence.capture(capture, stage=STAGE, **fields)
        else:
            context = evidence.for_source(
                PUBLISHER, "hash_only", parser_version=version("spicy-docs"), policy_decision_id=DISK_FLOOR_DECISION
            )
            receipt = context.capture(capture, stage=STAGE)
            if not self.warned:
                warnings.warn("Private custody pending under disk pressure. Run retain to archive the spool.",
                              RuntimeWarning, stacklevel=2)
                self.warned = True
            target = self.spool / receipt["sha256"].removeprefix("sha256:")
            if not target.exists():
                partial = target.with_suffix(".partial")
                with partial.open("wb") as stream:
                    os.fchmod(stream.fileno(), 0o600)
                    stream.write(capture.body)
                    stream.flush()
                    os.fsync(stream.fileno())
                partial.replace(target)
        headers = {name.lower(): value for name, value in capture.response_headers or ()}
        return {
            "sha256": receipt["sha256"].removeprefix("sha256:"),
            "byte_size": len(capture.body),
            "content_type": capture.content_type,
            "etag": headers.get("etag"),
            "last_modified": headers.get("last-modified"),
            "observed_at": capture.observed_at,
            # A body over the writer's 50 MiB journal threshold is still stored locally.
            "retained": int(full),
            "receipt_key": receipt.get("archive_receipt_key"),
            "evidence_run": evidence.run_id,
        }

    def finish(self, error: BaseException | None = None) -> None:
        evidence, self._evidence = self._evidence, None
        if evidence is not None:
            evidence.finish(error)

    def spool_bytes(self) -> int:
        return sum(path.stat().st_size for path in self.spool.iterdir() if path.is_file())


class _Pace:
    """One request rate shared by every reader thread, and one switch that stops them all.

    The host's edge answers a client it has rate-limited with 403, 429 or 5xx (or drops connections
    repeatedly). That says nothing about the file, so the first rejection stops further requests instead of
    spending one on every remaining file.
    """

    def __init__(
        self,
        rate: float,
        sleep: Callable[[float], None],
        *,
        transport_error_limit: int = 3,
    ) -> None:
        self.interval, self._sleep, self._next = 1.0 / rate, sleep, 0.0
        self._lock, self.halted = Lock(), Event()
        self._retry_after: float | None = None
        self._transport_errors = 0
        self._transport_error_limit = transport_error_limit

    def wait(self) -> None:
        with self._lock:
            if self.halted.is_set() or STOP.is_set():
                return
            now = time.monotonic()
            start = max(now, self._next)
            self._next = start + self.interval
        if start > now:
            self._sleep(start - now)

    def halt(self, retry_after: float | None = None) -> None:
        with self._lock:
            self.halted.set()
            if retry_after is not None and retry_after > 0:
                self._retry_after = max(self._retry_after or 0.0, retry_after)

    def note_outcome(self, *, transport_error: bool) -> bool:
        """Track consecutive transport failures; return True once the threshold trips the breaker."""
        with self._lock:
            if not transport_error:
                self._transport_errors = 0
                return False
            self._transport_errors += 1
            if self._transport_errors >= self._transport_error_limit:
                self.halted.set()
                return True
            return False

    def retry_after(self) -> float | None:
        with self._lock:
            return self._retry_after

    def resume_slower(self) -> None:
        with self._lock:
            self.interval *= 2.0
            self._next = 0.0
            self._retry_after = None
            self._transport_errors = 0
            self.halted.clear()


def fetch(
    work: Path,
    *,
    raw_root: Path,
    workers: int = 4,
    rate: float = 5.0,
    batch: int = 500,
    retain_floor: int = 24 * GIB,
    stop_floor: int = 10 * GIB,
    spool_limit: int = 6 * GIB,
    spool_wait: float = 1800.0,
    cooldown: float = 900.0,
    max_halts: int = 6,
    transport_error_limit: int = 3,
    max_bytes: int | None = None,
    serial_above: int = 48 * 1024 * 1024,
    max_attempts: int = 3,
    limit: int | None = None,
    transport: Any = None,
    sleep: Callable[[float], None] = _sleep_stop,
) -> dict:
    """Read every matching format that has no finished fetch, smallest declared size first.

    Requests are paced to ``rate`` per second across all threads. When the host rejects or throttles the client
    (403 block, 429, 5xx or consecutive transport failures), reading stops, waits ``cooldown`` seconds (longer
    each time, and at least any ``Retry-After`` delay) and resumes at half the rate; after ``max_halts``
    rejections in a row the run ends and can be resumed later. A rejected or failed read is not a result:
    the file is tried again, a failure at most ``max_attempts`` times.
    """
    from spicy_docs.sources.regulations_gov.attachments import (
        MAX_ATTACHMENT_BYTES,
        AttachmentBudget,
        RegulationsGovAttachmentAcquirer,
    )

    cap = MAX_ATTACHMENT_BYTES if max_bytes is None else max_bytes
    db = connect(work)
    retryable = f"OR (x.state='error' AND x.attempts < {int(max_attempts)})"
    queue = db.execute(
        f"SELECT f.url, max(f.declared_size) AS declared_size, min(f.comment_id) AS comment_id, "
        f"min(f.modify_date) AS modify_date, min(f.slot) AS slot, min(f.rendition) AS rendition "
        f"FROM formats f LEFT JOIN fetches x USING(url) WHERE f.listing_check='match' AND (x.url IS NULL {retryable}) "
        f"GROUP BY f.url ORDER BY declared_size, f.url" + (f" LIMIT {int(limit)}" if limit else "")
    ).fetchall()
    threads = local()
    pace = _Pace(rate, sleep, transport_error_limit=transport_error_limit)
    budget = AttachmentBudget(max_requests=1, max_bytes=cap, timeout_seconds=120.0, min_request_interval_seconds=0.0)

    def read(row: sqlite3.Row) -> Fetched:
        if pace.halted.is_set() or STOP.is_set():
            return Fetched(row["url"], "deferred")
        pace.wait()
        if pace.halted.is_set() or STOP.is_set():
            return Fetched(row["url"], "deferred")
        if getattr(threads, "acquirer", None) is None:
            threads.acquirer = RegulationsGovAttachmentAcquirer(budget=budget, transport=transport)
        fetched = fetch_one(threads.acquirer, row["url"], row["declared_size"], max_bytes=cap)
        if _is_host_rejection(fetched):  # the host rejected or throttled the client, not the file
            pace.halt(fetched.retry_after)
            return Fetched(row["url"], "deferred", "client_rejected", fetched.http_status, retry_after=fetched.retry_after)
        if pace.note_outcome(transport_error=fetched.transport_error):
            return Fetched(row["url"], "deferred", "client_rejected")
        return fetched

    def results(rows: list[sqlite3.Row]) -> Iterator[tuple[sqlite3.Row, Fetched]]:
        """Read a few files at a time so only that many bodies are in memory; the largest go one by one."""
        small = [row for row in rows if (row["declared_size"] or 0) <= serial_above]
        for start in range(0, len(small), workers * 2):
            window = small[start : start + workers * 2]
            yield from zip(window, pool.map(read, window), strict=True)
        for row in rows:
            if (row["declared_size"] or 0) > serial_above:
                yield row, read(row)

    retention = _Retention(work, raw_root, retain_floor=retain_floor)
    totals: dict[str, int] = {}
    stopped, rejected, halts, position = None, 0, 0, 0
    started = time.monotonic()
    try:
        with ThreadPoolExecutor(max_workers=workers) as pool:
            while position < len(queue):
                if STOP.is_set():
                    stopped = "stop requested; resume with the same command"
                    break
                free = shutil.disk_usage(raw_root).free
                if free < stop_floor:
                    stopped = f"free space {free} is under the stop floor {stop_floor}"
                    break
                waited = 0.0
                while retention.spool_bytes() > spool_limit and waited < spool_wait and not STOP.is_set():
                    step = min(15.0, spool_wait - waited)
                    sleep(step)
                    waited += step
                if STOP.is_set():
                    stopped = "stop requested; resume with the same command"
                    break
                if retention.spool_bytes() > spool_limit:
                    stopped = "spool stayed full; run retain to archive it"
                    break
                chunk = queue[position : position + batch]
                position += len(chunk)
                byte_count, deferred = 0, []
                for row, fetched in results(chunk):
                    if fetched.state == "deferred":
                        deferred.append(row)
                        rejected += int(fetched.cause == "client_rejected")
                        continue
                    values = {"state": fetched.state, "cause": fetched.cause, "http_status": fetched.http_status}
                    if fetched.capture is not None:
                        key = f"{row['comment_id']}@{row['modify_date']}#{row['slot']}.{row['rendition']}"
                        values |= retention.keep(fetched, source_record_key=key, declared_size=row["declared_size"])
                        byte_count += len(fetched.capture.body)
                    _record_fetch(db, row["url"], values)
                    totals[fetched.state] = totals.get(fetched.state, 0) + 1
                retention.finish()
                _log_resources(
                    work, "fetch", raw_root, done=position - len(deferred), todo=len(queue), batch_bytes=byte_count,
                    states=dict(totals), rejected_requests=rejected, requests_per_second=round(1 / pace.interval, 2),
                    seconds=round(time.monotonic() - started, 1),
                )
                if STOP.is_set():
                    stopped = "stop requested; resume with the same command"
                    break
                if not deferred:
                    halts = 0
                    continue
                halts += 1
                if cooldown <= 0 or halts > max_halts:
                    stopped = f"the host rejected this client {halts} time(s) in a row; resume later"
                    break
                position -= len(deferred)
                queue[position : position + len(deferred)] = deferred  # the same files, after the pause
                pause = max(cooldown * halts, pace.retry_after() or 0.0)
                sleep(pause)
                if STOP.is_set():
                    stopped = "stop requested; resume with the same command"
                    break
                pace.resume_slower()
    except BaseException as error:
        retention.finish(error)
        raise
    db.close()
    done = sum(totals.values())
    return {"read": done, "states": totals, "stopped": stopped, "remaining": len(queue) - done, "rejected_requests": rejected}


def retain(
    work: Path,
    *,
    raw_root: Path,
    digests: Iterable[str] | None = None,
    rate: float = 5.0,
    stop_floor: int = 10 * GIB,
    batch: int = 500,
    transport_error_limit: int = 3,
    transport: Any = None,
    sleep: Callable[[float], None] = _sleep_stop,
) -> dict:
    """Archive the local spool first. Reacquire legacy missing files only on an exact digest match.

    Use it when space returns, or with ``digests`` to keep exactly the originals that later work relies on.
    Each distinct ``sha256`` is fetched at most once, falling back to another URL for the same digest only if
    needed; once retained, every URL sharing that digest is marked retained. The publisher's file is accepted as
    the same original by its SHA-256, never by its name or size alone. One request at a time, at ``rate`` per
    second; a rejection by the host or free space under ``stop_floor`` ends the pass, which can be run again.
    """
    from spicy_docs.sources.regulations_gov.attachments import (
        MAX_ATTACHMENT_BYTES,
        AttachmentBudget,
        RegulationsGovAttachmentAcquirer,
    )

    wanted = None if digests is None else set(digests)
    db = connect(work)
    # Sync any digest-only URL rows whose bytes are already held under a sibling URL (e.g. mid-run disk-floor crossing).
    with db:
        db.execute(
            "UPDATE fetches SET retained=1, "
            "receipt_key=coalesce(receipt_key, (SELECT min(r.receipt_key) FROM fetches r "
            "WHERE r.sha256=fetches.sha256 AND r.state='ok' AND r.retained=1)), "
            "evidence_run=coalesce(evidence_run, (SELECT min(r.evidence_run) FROM fetches r "
            "WHERE r.sha256=fetches.sha256 AND r.state='ok' AND r.retained=1)) "
            "WHERE state='ok' AND retained=0 AND sha256 IS NOT NULL "
            "AND EXISTS (SELECT 1 FROM fetches r WHERE r.sha256=fetches.sha256 AND r.state='ok' AND r.retained=1)"
        )
    rows = db.execute(
        "SELECT x.sha256, x.url, x.byte_size, min(f.comment_id) AS comment_id, min(f.modify_date) AS modify_date, "
        "min(f.slot) AS slot, min(f.rendition) AS rendition FROM fetches x JOIN formats f USING(url) "
        "WHERE x.state='ok' AND x.retained=0 AND x.sha256 IS NOT NULL "
        "AND NOT EXISTS (SELECT 1 FROM fetches r WHERE r.sha256=x.sha256 AND r.state='ok' AND r.retained=1) "
        "GROUP BY x.sha256, x.url ORDER BY x.byte_size, x.sha256, x.url"
    ).fetchall()
    by_digest: dict[str, list[sqlite3.Row]] = {}
    for row in rows:
        if wanted is not None and row["sha256"] not in wanted:
            continue
        by_digest.setdefault(row["sha256"], []).append(row)
    groups = sorted(by_digest.items(), key=lambda item: (min(r["byte_size"] for r in item[1]), item[0]))
    budget = AttachmentBudget(
        max_requests=1, max_bytes=MAX_ATTACHMENT_BYTES, timeout_seconds=120.0, min_request_interval_seconds=0.0
    )
    acquirer = RegulationsGovAttachmentAcquirer(budget=budget, transport=transport)
    pace = _Pace(rate, sleep, transport_error_limit=transport_error_limit)
    retention = _Retention(work, raw_root, retain_floor=0)
    counts = {"retained": 0, "changed_at_publisher": 0, "unavailable": 0}
    stopped = None
    try:
        for index, (sha, candidates) in enumerate(groups):
            byte_size = min(row["byte_size"] for row in candidates)
            if STOP.is_set():
                stopped = "stop requested; resume with the same command"
            elif shutil.disk_usage(raw_root).free < stop_floor + byte_size:
                stopped = "free space is under the stop floor"
            if stopped:
                break
            retained_digest = False
            saw_changed = False
            spooled = retention.spool / sha
            if spooled.is_file():
                from spicy_regs.source_evidence import verify_custody

                if spooled.stat().st_size != byte_size:
                    raise ValueError("Spool size differs from the recorded attachment")
                with spooled.open("rb") as stream:
                    if hashlib.file_digest(stream, "sha256").hexdigest() != sha:
                        raise ValueError("Spool digest differs from the recorded attachment")
                evidence = retention._open()
                receipt = evidence.retain_file(spooled, stage=STAGE, raw_source=True, source_url=candidates[0]["url"])
                key = receipt["archive_receipt_key"]
                verify_custody(raw_root, key, sha, byte_size)
                db.execute(
                    "UPDATE fetches SET retained=1, receipt_key=?, evidence_run=? WHERE sha256=? AND state='ok'",
                    [key, evidence.run_id, sha],
                )
                db.commit()
                spooled.unlink()
                counts["retained"] += 1
                retained_digest = True
            for row in ([] if retained_digest else candidates):
                if STOP.is_set():
                    stopped = "stop requested; resume with the same command"
                    break
                pace.wait()
                if STOP.is_set():
                    stopped = "stop requested; resume with the same command"
                    break
                fetched = fetch_one(acquirer, row["url"], None, max_bytes=MAX_ATTACHMENT_BYTES)
                if _is_host_rejection(fetched):
                    hint = f" (retry after {fetched.retry_after:.0f}s)" if fetched.retry_after else ""
                    stopped = f"the host rejected this client{hint}; resume later"
                    break
                if pace.note_outcome(transport_error=fetched.transport_error):
                    stopped = "the host rejected this client (consecutive transport errors); resume later"
                    break
                if fetched.capture is None:
                    continue
                if hashlib.sha256(fetched.capture.body).hexdigest() != sha:
                    saw_changed = True
                    continue
                key = f"{row['comment_id']}@{row['modify_date']}#{row['slot']}.{row['rendition']}"
                kept = retention.keep(fetched, source_record_key=key, declared_size=row["byte_size"])
                db.execute(
                    "UPDATE fetches SET retained=1, receipt_key=?, evidence_run=? WHERE sha256=? AND state='ok'",
                    [kept["receipt_key"], kept["evidence_run"], sha],
                )
                counts["retained"] += 1
                retained_digest = True
                break
            if stopped:
                break
            if not retained_digest:
                counts["changed_at_publisher" if saw_changed else "unavailable"] += 1
            if (index + 1) % batch == 0:
                retention.finish()
                _log_resources(work, "retain", raw_root, done=index + 1, todo=len(groups), **counts)
        retention.finish()
    except BaseException as error:
        retention.finish(error)
        raise
    db.close()
    return {"wanted": len(groups), **counts, "stopped": stopped}


def _record_fetch(db: sqlite3.Connection, url: str, values: dict) -> None:
    """A finished fetch is never replaced by a later failure; a failure counts its attempts."""
    prior = db.execute("SELECT state, attempts FROM fetches WHERE url=?", [url]).fetchone()
    if prior is not None and prior["state"] == "ok":
        return
    names = ["url", *values, "attempts"]
    row = [url, *values.values(), (prior["attempts"] + 1) if prior else 1]
    db.execute(f"INSERT OR REPLACE INTO fetches({','.join(names)}) VALUES({','.join('?' * len(names))})", row)


# --------------------------------------------------------------------------- extract


@dataclass
class ObjectText:
    """What one distinct file yielded: a state, why, and one ``(page, method, text)`` row per page.

    Word and plain-text files are unpaginated and use page ``0``. ``method`` is ``native``, ``ocr``,
    ``ocr_skipped`` (a page past the recognition bound), ``error`` (the page failed; later pages are still
    read), ``word`` or ``text``.
    """

    state: str
    cause: str | None = None
    kind: str | None = None
    pages: list[tuple[int, str, str]] = field(default_factory=list)
    extractor: str | None = None
    page_dpi: dict[int, int] = field(default_factory=dict)

    def count(self, method: str) -> int:
        return sum(1 for _, used, _ in self.pages if used == method)

    @property
    def pages_total(self) -> int:
        return len(self.pages)

    @property
    def pages_extracted(self) -> int:
        return sum(1 for _, used, _ in self.pages if used in ("native", "ocr", "word", "text"))

    @property
    def chars(self) -> int:
        return sum(len("".join(text.split())) for _, _, text in self.pages)


def sniff_kind(data: bytes) -> str:
    """What the bytes are: ``pdf``, ``doc``, ``docx``, ``rtf`` or the shared classifier's answer."""
    from spicy_docs.reading.error_pages import SNIFF_BYTES, sniff

    head = data[:SNIFF_BYTES]
    if b"%PDF-" in head[:1024]:
        return "pdf"
    if head.startswith(b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1"):
        return "doc"
    if head.lstrip().startswith(b"{\\rtf"):
        return "rtf"
    kind = sniff(head)
    return "docx" if kind == "zip" else kind


def _plain_text(data: bytes) -> str:
    """Decode a text file: its byte-order mark, then UTF-8, then Windows-1252 with losses marked."""
    if data[:2] in (b"\xff\xfe", b"\xfe\xff"):
        return data.decode("utf-16", errors="replace")
    try:
        return data.decode("utf-8-sig")
    except UnicodeDecodeError:
        return data.decode("cp1252", errors="replace")


class _GatedOcr:
    """Recognition the page loop can close, so a long scan cannot spend the whole run on one file."""

    def __init__(self, backend: Any) -> None:
        self.backend, self.open, self.skipped = backend, True, False

    def recognize(self, image: Any) -> Any:
        if self.open:
            return self.backend.recognize(image)
        from spicy_docs.extraction.model import Recognition

        self.skipped = True
        return Recognition("", {"backend": "skipped", "reason": "page is outside the recognition bound"}, None)


@dataclass(frozen=True)
class ExtractSettings:
    """Recognition runs on the first ``ocr_head`` and last ``ocr_tail`` pages, where letterhead and signatures sit."""

    ocr_head: int = 6
    ocr_tail: int = 4
    dpi: int = 200
    large_page_dpi: int = 60
    ocr: bool = True
    tessdata_dir: str | None = None

    def recognizer(self) -> Any:
        """Tesseract over the pinned ``eng`` fast model; the provider refuses any other file by digest."""
        from spicy_docs.extraction.ocr import Tesseract

        places = (os.environ.get("TESSDATA_PREFIX"), "/opt/homebrew/share/tessdata", "/usr/share/tesseract-ocr/5/tessdata")
        found = self.tessdata_dir or next((place for place in places if place and Path(place, "eng.traineddata").is_file()), None)
        return Tesseract(tessdata_dir=found)

    def label_for(self, dpis: Iterable[int] = ()) -> str:
        from importlib.metadata import version

        used = sorted(set(dpis))
        if not self.ocr:
            ocr = "no-ocr"
        elif used:
            dpi_text = "/".join(str(value) for value in used)
            ocr = f"tesseract-fast@{dpi_text}dpi head{self.ocr_head}/tail{self.ocr_tail}"
        else:
            ocr = f"tesseract-fast@{self.dpi}dpi head{self.ocr_head}/tail{self.ocr_tail}"
        return f"spicy-docs {version('spicy-docs')} pymupdf-native-or-ocr({ocr}); word=rendition_text"

    @property
    def label(self) -> str:
        return self.label_for()


def _pdf_text(data: bytes, settings: ExtractSettings, backend: Any = None) -> ObjectText:
    from spicy_docs.extraction.api import NativeOrOcr
    from spicy_docs.extraction.model import ExtractionError
    from spicy_docs.extraction.pages import DefaultReader

    if backend is None and settings.ocr:
        backend = settings.recognizer()
    gate = _GatedOcr(backend)
    strategy = NativeOrOcr(gate, native_geometry_fallback=("zero_area", "outside_page"))
    result = ObjectText("usable_text", kind="pdf")
    try:
        with ExitStack() as opened:
            document = opened.enter_context(DefaultReader(dpi=settings.dpi).open(data, "application/pdf"))
            coarse = None  # the same file at low resolution, opened only for a page too large to render
            count = document.page_count
            for number in range(1, count + 1):
                gate.open = backend is not None and (number <= settings.ocr_head or number > count - settings.ocr_tail)
                gate.skipped = False
                render_dpi = settings.dpi
                try:
                    try:
                        content = strategy.extract(document.page(number))
                    except ExtractionError as error:
                        if "max_pixels" not in str(error):
                            raise
                        # A map or poster sheet: its lettering is large, so a coarse render still reads.
                        coarse = coarse or opened.enter_context(DefaultReader(dpi=settings.large_page_dpi).open(data, "application/pdf"))
                        render_dpi = settings.large_page_dpi
                        content = strategy.extract(coarse.page(number))
                except (ExtractionError, ValueError, RuntimeError):
                    result.pages.append((number, "error", ""))
                    continue
                recognized = content.observations[-1].id != "native"
                method = "ocr_skipped" if gate.skipped else "ocr" if recognized else "native"
                if method == "ocr":
                    result.page_dpi[number] = render_dpi
                result.pages.append((number, method, content.text))
    except ExtractionError as error:
        message = str(error).lower()
        return ObjectText("unreadable", "encrypted_pdf" if "ncrypt" in message or "password" in message else "pdf_not_readable", "pdf")
    return result


def extract_bytes(data: bytes, declared: str, settings: ExtractSettings | None = None, backend: Any = None) -> ObjectText:
    """Text of one file by what its bytes are, with every page kept as its own row."""
    settings = settings or ExtractSettings()
    if not data:
        return ObjectText("valid_empty", "zero_bytes", "empty", extractor=settings.label)
    kind = sniff_kind(data)
    if kind == "pdf":
        result = _pdf_text(data, settings, backend)
    elif kind in ("doc", "docx", "rtf"):
        from spicy_regs.enrich_pdf import extract_word_text
        from spicy_regs.transforms.pdf_text import PdfTextStatus

        word = extract_word_text(data, kind)
        if word.status is PdfTextStatus.OK:
            result = ObjectText("usable_text", kind=kind, pages=[(0, "word", word.text)])
        elif word.status is PdfTextStatus.EMPTY:
            result = ObjectText("valid_empty", "no_text_in_document", kind)
        else:
            limit = "limit" in (word.error or "")
            result = ObjectText("failed_extraction" if limit else "unreadable", word.error or "word_reader_refused", kind)
    elif kind in ("text", "xml", "json"):
        # Old dockets hold e-mails and typed letters saved as plain text under a .doc name.
        result = ObjectText("usable_text", kind=kind, pages=[(0, "text", _plain_text(data))])
    else:
        result = ObjectText("unreadable", f"served_{kind}_for_{declared}", kind)
    result.extractor = settings.label_for(result.page_dpi.values())
    if result.state == "usable_text":
        incomplete = result.count("error") + result.count("ocr_skipped")
        if result.chars < MIN_USABLE_CHARS:
            result.state = "failed_extraction" if incomplete else "valid_empty"
            result.cause = (
                "page_errors" if result.count("error") else "pages_outside_recognition_bound" if incomplete
                else "no_text_after_recognition" if result.count("ocr") else "no_text_in_document"
            )
        elif incomplete:
            result.state = "partial_text"
            result.cause = "page_errors" if result.count("error") else "pages_outside_recognition_bound"
    return result


def check_recognizer(settings: ExtractSettings) -> None:
    """Refuse to start when recognition cannot run, so a missing model is not recorded as page failures."""
    import pymupdf

    source = pymupdf.open()
    source.new_page().insert_text((72, 96), "Recognition check 2468", fontsize=24)
    scan = pymupdf.open()
    page = scan.new_page()
    page.insert_image(page.rect, pixmap=source[0].get_pixmap(dpi=120))
    read = _pdf_text(scan.tobytes(), settings)
    if [method for _, method, _ in read.pages] != ["ocr"] or "2468" not in read.pages[0][2]:
        raise RuntimeError("recognition is unavailable: install Tesseract and its pinned eng fast model, or pass ocr=False")


def _read_object(raw_root: Path, spool: Path, digest: str) -> bytes:
    """Bytes for one digest, verified: the spool first (digest-only receipts), then the archive."""
    spooled = spool / digest
    if spooled.is_file():
        body = spooled.read_bytes()
    else:
        from spicy_docs.storage.raw_archive import CentralRawArchiveStore

        with CentralRawArchiveStore(raw_root).open("sha256:" + digest) as stream:
            body = stream.read()
    if hashlib.sha256(body).hexdigest() != digest:
        raise ValueError("stored bytes differ from their digest")
    return body


def _extract_worker(channel: Connection, raw_root: str, spool: str, settings: ExtractSettings) -> None:
    """Child process: one file at a time, so the parent can stop a stuck parser without losing the run."""
    for stop_signal in (signal.SIGTERM, signal.SIGINT):
        signal.signal(stop_signal, signal.SIG_IGN)  # finish the file in hand; the parent says when to leave
    backend = None
    while (task := channel.recv()) is not None:
        digest, declared = task
        try:
            try:
                data = _read_object(Path(raw_root), Path(spool), digest)
            except (OSError, KeyError):
                # A digest-only file has no bytes to read again; its earlier result stands.
                channel.send(ObjectText("not_held", "bytes_not_held", extractor=settings.label))
                continue
            if backend is None and settings.ocr and sniff_kind(data) == "pdf":
                backend = settings.recognizer()
            result = extract_bytes(data, declared, settings, backend)
        except Exception as error:
            result = ObjectText("failed_extraction", f"{type(error).__name__}: {str(error)[:160]}", extractor=settings.label)
        channel.send(result)


class _Worker:
    def __init__(self, raw_root: Path, spool: Path, settings: ExtractSettings) -> None:
        self.args = (str(raw_root), str(spool), settings)
        self.task: tuple[str, str] | None = None
        self.started = 0.0
        self._spawn()

    def _spawn(self) -> None:
        self.channel, child = multiprocessing.Pipe()
        self.process = multiprocessing.get_context("spawn").Process(target=_extract_worker, args=(child, *self.args), daemon=True)
        self.process.start()
        child.close()

    def give(self, task: tuple[str, str]) -> None:
        self.task, self.started = task, time.monotonic()
        self.channel.send(task)

    def kill(self) -> None:
        if self.process.is_alive():
            self.process.kill()
        self.process.join()
        try:
            self.channel.close()
        except OSError:
            pass

    def restart(self) -> None:
        self.kill()
        self._spawn()

    def stop(self) -> None:
        try:
            self.channel.send(None)
        except (OSError, ValueError):
            pass
        if self.process.is_alive():
            self.process.join(timeout=10)
            if self.process.is_alive():
                self.process.kill()
                self.process.join()
        try:
            self.channel.close()
        except OSError:
            pass


_PART_SCHEMA_FIELDS = (
    ("sha256", "string"),
    ("page", "int32"),
    ("page_count", "int32"),
    ("method", "string"),
    ("chars", "int32"),
    ("text", "large_string"),
    ("render_dpi", "int32"),
)


def _write_part(work: Path, rows: list[tuple]) -> str:
    import pyarrow as pa
    from spicy_regs.parquet_layout import write_table

    directory = work / "text"
    directory.mkdir(exist_ok=True)
    name = f"part-{len(list(directory.glob('part-*.parquet'))):05d}-{hashlib.sha256(rows[0][0].encode()).hexdigest()[:8]}.parquet"
    schema = pa.schema([(column, getattr(pa, kind)()) for column, kind in _PART_SCHEMA_FIELDS])
    table = pa.Table.from_arrays([pa.array(column, type=schema.field(i).type) for i, column in enumerate(zip(*rows, strict=True))], schema=schema)
    partial = directory / (name + ".partial")
    write_table(table, partial, compression="zstd")
    partial.rename(directory / name)
    return name


def extract(
    work: Path,
    *,
    raw_root: Path,
    workers: int = 4,
    timeout: float = 300.0,
    settings: ExtractSettings | None = None,
    retry_failed: bool = False,
    follow: bool = False,
    part_bytes: int = 96 * 1024 * 1024,
    part_objects: int = 2000,
    idle_exit: float = 900.0,
) -> dict:
    """Extract every fetched digest that has no result yet. Spooled (digest-only) files go first.

    ``follow`` keeps polling for new fetches until none arrive for ``idle_exit`` seconds, so it can drain the
    spool while ``fetch`` runs. A result is recorded only after its page rows are on disk.
    """
    settings = settings or ExtractSettings()
    if settings.ocr:
        check_recognizer(settings)
    db = connect(work)
    spool = work / "spool"
    spool.mkdir(exist_ok=True)
    pool = [_Worker(raw_root, spool, settings) for _ in range(workers)]
    pending: list[tuple[str, ObjectText, float]] = []
    pending_bytes = 0
    totals: dict[str, int] = {}

    def flush() -> None:
        nonlocal pending, pending_bytes
        if not pending:
            return
        rows = [
            (digest, page, len(result.pages), method, len("".join(text.split())), text, result.page_dpi.get(page))
            for digest, result, _ in pending
            for page, method, text in result.pages
        ]
        with _work_lock(work):
            part = _write_part(work, rows) if rows else None
            with db:
                db.execute("BEGIN IMMEDIATE")  # take the write lock up front; fetch writes to the same file
                for digest, result, seconds in pending:
                    prior = db.execute("SELECT attempts FROM objects WHERE sha256=?", [digest]).fetchone()
                    db.execute(
                        "INSERT OR REPLACE INTO objects VALUES(?,?,?,?,(SELECT max(byte_size) FROM fetches WHERE sha256=?),"
                        "?,?,?,?,?,?,?,?,?,?)",
                        [digest, result.state, result.cause, result.kind, digest, len(result.pages),
                         result.count("native") + result.count("word") + result.count("text"), result.count("ocr"), result.count("ocr_skipped"),
                         result.count("error"), result.chars, result.extractor, part if result.pages else None,
                         round(seconds, 3), (prior["attempts"] + 1) if prior else 1],
                    )
                db.execute("COMMIT")
        pending, pending_bytes = [], 0

    def done(digest: str, result: ObjectText, seconds: float) -> None:
        nonlocal pending_bytes
        if result.state == "not_held":
            totals["not_held"] = totals.get("not_held", 0) + 1
            if db.execute("SELECT 1 FROM objects WHERE sha256=?", [digest]).fetchone():
                return  # keep what the first read recorded
            result = ObjectText("failed_extraction", result.cause, extractor=result.extractor)
        pending.append((digest, result, seconds))
        pending_bytes += sum(len(text) for _, _, text in result.pages)
        totals[result.state] = totals.get(result.state, 0) + 1
        if pending_bytes >= part_bytes or len(pending) >= part_objects:
            flush()
            _log_resources(work, "extract", raw_root, states=dict(totals))

    retry = "OR o.state='failed_extraction'" if retry_failed else ""
    query = (
        "SELECT x.sha256, min(f.fmt) AS fmt, min(x.retained) AS retained FROM fetches x JOIN formats f USING(url) "
        f"LEFT JOIN objects o USING(sha256) WHERE x.state='ok' AND (o.sha256 IS NULL {retry}) "
        "GROUP BY x.sha256 ORDER BY retained, max(x.byte_size) LIMIT 400"
    )
    idle_since = time.monotonic()
    queued: set[str] = set()
    try:
        while True:
            if STOP.is_set() and not any(worker.task for worker in pool):
                break
            tasks = [(row["sha256"], row["fmt"]) for row in db.execute(query) if row["sha256"] not in queued]
            if retry_failed:
                retry_failed, query = False, query.replace(retry, "")
            if not tasks and not any(worker.task for worker in pool):
                flush()
                if not follow or STOP.is_set() or time.monotonic() - idle_since > idle_exit:
                    break
                _sleep_stop(10)
                if STOP.is_set():
                    break
                continue
            idle_since = time.monotonic()
            queued.update(digest for digest, _ in tasks)
            tasks.reverse()
            while tasks or any(worker.task for worker in pool):
                if STOP.is_set():
                    tasks.clear()  # let the files in hand finish; the rest are picked up by the next run
                for worker in pool:
                    if worker.task is None and tasks:
                        worker.give(tasks.pop())
                busy = [worker for worker in pool if worker.task is not None]
                ready = wait([worker.channel for worker in busy], timeout=1.0)
                for worker in busy:
                    assert worker.task is not None
                    digest, elapsed = worker.task[0], time.monotonic() - worker.started
                    if worker.channel in ready:
                        try:
                            result = worker.channel.recv()
                        except (EOFError, OSError):
                            result = ObjectText("failed_extraction", "extractor_process_died", extractor=settings.label)
                            if STOP.is_set():
                                worker.kill()
                            else:
                                worker.restart()
                    elif elapsed > timeout:
                        result = ObjectText("failed_extraction", f"timeout_after_{int(timeout)}s", extractor=settings.label)
                        if STOP.is_set():
                            worker.kill()
                        else:
                            worker.restart()
                    elif not worker.process.is_alive():
                        result = ObjectText("failed_extraction", "extractor_process_died", extractor=settings.label)
                        if STOP.is_set():
                            worker.kill()
                        else:
                            worker.restart()
                    else:
                        continue
                    worker.task = None
                    done(digest, result, elapsed)
            flush()
            _log_resources(work, "extract", raw_root, states=dict(totals))
            if STOP.is_set():
                break
    finally:
        flush()
        for worker in pool:
            worker.stop()
        db.close()
    return {"extracted": sum(totals.values()), "states": totals}


# --------------------------------------------------------------------------- report


def drop_superseded_pages(work: Path, db: sqlite3.Connection) -> int:
    """Quarantine superseded page rows so ``text/part-*.parquet`` holds one reading per file.

    A file read twice leaves its earlier rows behind: an interrupted run wrote a part before recording it, or a
    failed reading was retried. ``objects.part`` names the part that holds the recorded reading. A row is
    considered superseded ONLY when ``objects`` records a different existing part that actually holds rows for
    the same digest; digests with no record in ``work.sqlite`` are never dropped. Dropped rows are written to
    ``text-quarantine/`` before rewriting the affected part atomically.
    """
    import pyarrow as pa
    import pyarrow.parquet as pq
    from spicy_regs.parquet_layout import write_table

    text_dir = work / "text"
    if not text_dir.is_dir():
        return 0
    recorded = dict(db.execute("SELECT sha256, part FROM objects WHERE part IS NOT NULL"))
    if not recorded:
        return 0
    parts = sorted(text_dir.glob("part-*.parquet"))
    digests_by_part: dict[str, list[str]] = {}
    digest_sets: dict[str, set[str]] = {}
    for path in parts:
        digests = pq.read_table(path, columns=["sha256"]).column("sha256").to_pylist()
        digests_by_part[path.name] = digests
        digest_sets[path.name] = set(digests)

    removed = 0
    quarantine_dir = work / "text-quarantine"
    for path in parts:
        digests = digests_by_part[path.name]
        stale = {
            digest
            for digest in digest_sets[path.name]
            if (target := recorded.get(digest)) is not None
            and target != path.name
            and digest in digest_sets.get(target, ())
        }
        if not stale:
            continue
        table = pq.read_table(path)
        keep_mask = pa.array([digest not in stale for digest in digests])
        drop_mask = pa.array([digest in stale for digest in digests])
        dropped = table.filter(drop_mask)
        kept = table.filter(keep_mask)
        quarantine_dir.mkdir(exist_ok=True)
        q_index = len(list(quarantine_dir.glob("superseded-*.parquet")))
        q_name = f"superseded-{q_index:05d}-{path.name}"
        q_partial = quarantine_dir / (q_name + ".partial")
        write_table(dropped, q_partial, compression="zstd")
        q_partial.rename(quarantine_dir / q_name)
        removed += dropped.num_rows
        partial = path.with_suffix(".partial")
        write_table(kept, partial, compression="zstd")
        partial.rename(path)
    return removed


def report(work: Path) -> dict:
    """One outcome per format, position and post, written beside a summary that must reconcile with the inventory."""
    import pyarrow as pa
    from spicy_regs.parquet_layout import write_table

    if not (work / "work.sqlite").is_file():
        raise ValueError("work database is missing; run inventory before report")
    with _work_lock(work):
        db = connect(work)
        try:
            meta_row = db.execute("SELECT value FROM meta WHERE key='inventory'").fetchone()
            if meta_row is None:
                raise ValueError("work database has no inventory record; run inventory before report")
            inventory = json.loads(meta_row[0])
            superseded = drop_superseded_pages(work, db)
            db.execute(_OUTCOME_VIEW)

            def export(name: str, sql: str) -> int:
                cursor = db.execute(sql)
                names = [column[0] for column in cursor.description]
                rows = cursor.fetchall()
                table = pa.Table.from_pydict({column: [row[i] for row in rows] for i, column in enumerate(names)})
                write_table(table, work / name, compression="zstd")
                return len(rows)

            def counts(sql: str) -> list[dict]:
                cursor = db.execute(sql)
                names = [column[0] for column in cursor.description]
                return [dict(zip(names, row, strict=True)) for row in cursor.fetchall()]

            db.execute("CREATE TEMP TABLE ranks(outcome TEXT PRIMARY KEY, r INTEGER)")
            db.executemany("INSERT INTO ranks VALUES(?,?)", [(name, rank) for rank, name in enumerate(OUTCOMES)])
            db.execute("CREATE TEMP TABLE format_rows AS SELECT * FROM format_outcomes")
            db.execute(
                """CREATE TEMP TABLE positions_out AS
                SELECT p.*, k.outcome FROM (
                    SELECT f.row_no, f.slot, min(f.comment_id) AS comment_id, min(f.modify_date) AS modify_date,
                           min(f.agency_code) AS agency_code, min(f.docket_id) AS docket_id,
                           min(f.attachment_id) AS attachment_id, count(*) AS formats,
                           count(DISTINCT f.sha256) AS distinct_files, sum(f.outcome='usable_text') AS usable_formats,
                           group_concat(f.fmt || ':' || f.outcome || ':' || f.cause, ' | ') AS format_outcomes,
                           min(r.r) AS best_rank
                    FROM format_rows f JOIN ranks r USING(outcome) GROUP BY f.row_no, f.slot
                ) p JOIN ranks k ON k.r = p.best_rank"""
            )
            db.execute(
                """CREATE TEMP TABLE posts_out AS
                SELECT p.*, k.outcome FROM (
                    SELECT row_no, min(comment_id) AS comment_id, min(modify_date) AS modify_date,
                           min(agency_code) AS agency_code, min(docket_id) AS docket_id, count(*) AS positions,
                           sum(outcome='usable_text') AS usable_positions, sum(outcome<>'usable_text') AS other_positions,
                           min(best_rank) AS best_rank
                    FROM positions_out GROUP BY row_no
                ) p JOIN ranks k ON k.r = p.best_rank"""
            )
            written = {
                "formats.parquet": export("formats.parquet", "SELECT * FROM format_rows ORDER BY row_no, slot, rendition"),
                "positions.parquet": export("positions.parquet", "SELECT * FROM positions_out ORDER BY row_no, slot"),
                "posts.parquet": export("posts.parquet", "SELECT * FROM posts_out ORDER BY row_no"),
            }
            summary: dict[str, Any] = {
                "inventory": inventory,
                "rows": written,
                "formats_by_outcome": counts("SELECT outcome, count(*) AS formats FROM format_rows GROUP BY 1 ORDER BY 2 DESC"),
                "formats_by_size_check": counts(
                    "SELECT coalesce(size_check, 'no_file') AS size_check, outcome, count(*) AS formats "
                    "FROM format_rows GROUP BY 1, 2 ORDER BY 3 DESC, 1, 2"
                ),
                "formats_by_cause": counts(
                    "SELECT outcome, cause, fmt, count(*) AS formats FROM format_rows GROUP BY 1,2,3 ORDER BY 4 DESC"
                ),
                "positions_by_outcome": counts("SELECT outcome, count(*) AS positions FROM positions_out GROUP BY 1 ORDER BY 2 DESC"),
                "posts_by_outcome": counts(
                    "SELECT outcome, count(*) AS posts, count(DISTINCT docket_id) AS dockets FROM posts_out GROUP BY 1 ORDER BY 2 DESC"
                ),
                "posts_mixed": counts(
                    "SELECT count(*) AS posts FROM posts_out WHERE usable_positions>0 AND other_positions>0"
                )[0]["posts"],
                "gap_by_agency_and_cause": counts(
                    "SELECT agency_code, outcome, cause, count(*) AS formats, count(DISTINCT row_no||'/'||slot) AS positions, "
                    "count(DISTINCT row_no) AS posts FROM format_rows WHERE outcome<>'usable_text' GROUP BY 1,2,3 "
                    "ORDER BY 4 DESC, 1, 2, 3"
                ),
                "distinct_files": counts(
                    "SELECT count(*) AS files, coalesce(sum(retained=1), 0) AS retained, "
                    "coalesce(sum(retained=0), 0) AS digest_only, "
                    "coalesce(sum(CASE WHEN retained=1 THEN byte_size END), 0) AS retained_bytes, "
                    "coalesce(sum(CASE WHEN retained=0 THEN byte_size END), 0) AS digest_only_bytes, "
                    "(SELECT coalesce(sum(reused=1), 0) FROM format_rows WHERE sha256 IS NOT NULL) AS formats_reused_from_archive "
                    "FROM (SELECT sha256, max(retained) AS retained, max(byte_size) AS byte_size "
                    "FROM format_rows WHERE sha256 IS NOT NULL GROUP BY sha256)"
                )[0],
                "identical_bytes": counts(
                    "SELECT count(*) AS shared_files, coalesce(sum(n), 0) AS formats FROM (SELECT sha256, count(*) AS n FROM format_rows "
                    "WHERE sha256 IS NOT NULL GROUP BY 1 HAVING n>1)"
                )[0],
                "pages": counts(
                    "SELECT coalesce(sum(pages), 0) AS pages, coalesce(sum(pages_native), 0) AS native, "
                    "coalesce(sum(pages_ocr), 0) AS ocr, coalesce(sum(pages_ocr_skipped), 0) AS ocr_skipped, "
                    "coalesce(sum(pages_failed), 0) AS failed FROM objects"
                )[0],
                "superseded_page_rows_removed": superseded,
                "reported_at": _now(),
            }
            for key, unit, expected in (
                ("formats_by_outcome", "formats", inventory["formats"]),
                ("positions_by_outcome", "positions", inventory["positions"]),
                ("posts_by_outcome", "posts", inventory["posts"]),
            ):
                total = sum(row[unit] for row in summary[key])
                if total != expected or any(row["outcome"] not in OUTCOMES for row in summary[key]):
                    raise AssertionError(f"{unit} do not reconcile with the inventory: {total} of {expected}")
            with (work / "gap-by-agency.csv").open("w") as stream:
                stream.write("agency_code,outcome,cause,formats,positions,posts\n")
                for row in summary["gap_by_agency_and_cause"]:
                    stream.write(",".join(str(row[name]) for name in ("agency_code", "outcome", "cause", "formats", "positions", "posts")) + "\n")
            (work / "summary.json").write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n")
            return summary
        finally:
            db.close()


# --------------------------------------------------------------------------- CLI


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("--work", type=Path, required=True, help="work directory outside the repository and the raw archive")
    parser.add_argument("--raw-root", type=Path, help="central raw archive (default: the SpicyDocs default root)")
    stages = parser.add_subparsers(dest="stage", required=True)
    inv = stages.add_parser("inventory")
    inv.add_argument("--inventory", type=Path, required=True)
    inv.add_argument("--inventory-sha256", required=True)
    inv.add_argument("--comments", type=Path, required=True)
    inv.add_argument("--comments-sha256", required=True)
    inv.add_argument("--catalog", type=Path)
    got = stages.add_parser("fetch")
    got.add_argument("--workers", type=int, default=4)
    got.add_argument("--rate", type=float, default=5.0, help="requests per second across all workers")
    got.add_argument("--cooldown", type=float, default=900.0, help="seconds to wait after the host rejects the client")
    got.add_argument("--batch", type=int, default=500)
    got.add_argument("--retain-floor-gb", type=float, default=24.0)
    got.add_argument("--stop-floor-gb", type=float, default=10.0)
    got.add_argument("--spool-limit-gb", type=float, default=6.0)
    got.add_argument("--max-attempts", type=int, default=3)
    got.add_argument("--limit", type=int)
    ext = stages.add_parser("extract")
    ext.add_argument("--workers", type=int, default=4)
    ext.add_argument("--timeout", type=float, default=300.0)
    ext.add_argument("--ocr-head", type=int, default=ExtractSettings.ocr_head)
    ext.add_argument("--ocr-tail", type=int, default=ExtractSettings.ocr_tail)
    ext.add_argument("--retry-failed", action="store_true")
    ext.add_argument("--follow", action="store_true")
    keep = stages.add_parser("retain")
    keep.add_argument("--digests", type=Path, help="text file of SHA-256 digests to keep, one per line (default: all)")
    keep.add_argument("--rate", type=float, default=5.0)
    keep.add_argument("--stop-floor-gb", type=float, default=10.0)
    stages.add_parser("report")
    args = parser.parse_args(argv)
    faulthandler.register(signal.SIGUSR1)  # `kill -USR1 <pid>` prints every thread's stack when a run looks stuck
    for stop_signal in (signal.SIGTERM, signal.SIGINT):
        signal.signal(stop_signal, lambda *_: STOP.set())

    if args.raw_root is None:
        from spicy_docs.storage.raw_archive import default_raw_archive_root

        args.raw_root = default_raw_archive_root()
    if args.stage == "inventory":
        result = build_inventory(
            args.work, inventory=args.inventory, inventory_sha256=args.inventory_sha256, comments=args.comments,
            comments_sha256=args.comments_sha256, raw_root=args.raw_root, catalog=args.catalog,
        )
    elif args.stage == "fetch":
        result = fetch(
            args.work, raw_root=args.raw_root, workers=args.workers, rate=args.rate, cooldown=args.cooldown, batch=args.batch,
            retain_floor=int(args.retain_floor_gb * GIB), stop_floor=int(args.stop_floor_gb * GIB),
            spool_limit=int(args.spool_limit_gb * GIB), max_attempts=args.max_attempts, limit=args.limit,
        )
    elif args.stage == "extract":
        result = extract(
            args.work, raw_root=args.raw_root, workers=args.workers, timeout=args.timeout,
            settings=ExtractSettings(ocr_head=args.ocr_head, ocr_tail=args.ocr_tail),
            retry_failed=args.retry_failed, follow=args.follow,
        )
    elif args.stage == "retain":
        digests = args.digests.read_text().split() if args.digests else None
        result = retain(
            args.work, raw_root=args.raw_root, digests=digests, rate=args.rate, stop_floor=int(args.stop_floor_gb * GIB)
        )
    else:
        result = report(args.work)
        result = {key: result[key] for key in ("rows", "formats_by_outcome", "positions_by_outcome", "posts_by_outcome")}
    print(json.dumps(result, indent=2, sort_keys=True, default=str))


if __name__ == "__main__":
    main()
