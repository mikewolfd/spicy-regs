"""Attachment recovery: every listed format ends in exactly one outcome, and a retry repeats no finished work."""

from __future__ import annotations

import hashlib
import json
import threading
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import duckdb
import httpx
import pytest

from spicy_regs.pipelines import comment_attachment_recovery as recovery

pymupdf = pytest.importorskip("pymupdf")


@pytest.fixture(autouse=True)
def _reset_stop() -> Iterator[None]:
    recovery.STOP.clear()
    try:
        yield
    finally:
        recovery.STOP.clear()

HOST = "https://downloads.regulations.gov"
DENIED = b'<?xml version="1.0" encoding="UTF-8"?>\n<Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>'


def typed_pdf(*pages: str) -> bytes:
    document = pymupdf.open()
    for text in pages:
        document.new_page().insert_text((72, 96), text, fontsize=14)
    return document.tobytes()


def scanned_pdf(*pages: str) -> bytes:
    """Pages that are pictures of text: no text layer, as a scanner produces."""
    document = pymupdf.open()
    for text in pages:
        source = pymupdf.open()
        source.new_page().insert_text((72, 96), text, fontsize=20)
        image = source[0].get_pixmap(dpi=150)
        page = document.new_page()
        page.insert_image(page.rect, pixmap=image)
    return document.tobytes()


LETTER = typed_pdf("Comments of the Example Dairy Association on the proposed rule.", "Sincerely,\nJane Roe, President")
SCAN = scanned_pdf("Respectfully submitted,\nExample Growers Cooperative")


def attachment(index: int, formats: list[tuple[str, int]], *, identifier: str | None = None, restrict: str | None = None, comment: str) -> dict:
    return {
        "title": f"Attachment {index}",
        "formats": [{"url": f"{HOST}/{comment}/attachment_{index}.{fmt}", "format": fmt, "size": size} for fmt, size in formats],
        "attachment_id": identifier,
        "restrict_reason": restrict,
        "restrict_reason_type": None,
        "modify_date": "2020-01-02T00:00:00Z",
    }


#: comment -> attachments. The first row is padding so row numbers are not all zero.
COMMENTS = {
    "X-2020-0001-0001": [],
    # No attachment ID, and a .pdf and a .doc URL that serve the same bytes.
    "X-2020-0001-0002": [attachment(1, [("pdf", len(LETTER)), ("doc", len(LETTER))], comment="X-2020-0001-0002")],
    # One readable letter, one missing file, one file the bucket refuses, one scan.
    "X-2020-0001-0003": [
        attachment(1, [("pdf", len(LETTER))], identifier="0900006480000001", comment="X-2020-0001-0003"),
        attachment(2, [("pdf", 4321)], comment="X-2020-0001-0003"),
        attachment(3, [("pdf", 999)], comment="X-2020-0001-0003"),
        attachment(4, [("pdf", len(SCAN))], comment="X-2020-0001-0003"),
    ],
    # The publisher now serves a different file than this comment version declared.
    "X-2020-0001-0004": [attachment(1, [("pdf", len(LETTER) + 7)], comment="X-2020-0001-0004")],
    # A file that is not a document at all, and one that is empty.
    "X-2020-0001-0005": [
        attachment(1, [("pdf", 0)], comment="X-2020-0001-0005"),
        attachment(2, [("docx", 0)], comment="X-2020-0001-0005"),
    ],
}
SERVED = {
    f"{HOST}/X-2020-0001-0002/attachment_1.pdf": (200, LETTER),
    f"{HOST}/X-2020-0001-0002/attachment_1.doc": (200, LETTER),
    f"{HOST}/X-2020-0001-0003/attachment_1.pdf": (200, LETTER),
    f"{HOST}/X-2020-0001-0003/attachment_2.pdf": (404, b"NoSuchKey"),
    f"{HOST}/X-2020-0001-0003/attachment_3.pdf": (403, DENIED),
    f"{HOST}/X-2020-0001-0003/attachment_4.pdf": (200, SCAN),
    f"{HOST}/X-2020-0001-0004/attachment_1.pdf": (200, LETTER),
    f"{HOST}/X-2020-0001-0005/attachment_1.pdf": (200, b"<html><body>Service unavailable</body></html>"),
    f"{HOST}/X-2020-0001-0005/attachment_2.docx": (200, b"PK\x03\x04 not really a package"),
}


class Source(httpx.MockTransport):
    """The publisher's host, counting every request it answers."""

    def __init__(self, served: dict[str, tuple[int, bytes]] | None = None) -> None:
        self.requests: list[str] = []
        self.served = SERVED if served is None else served
        super().__init__(self._answer)

    def _answer(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(str(request.url))
        status, body = self.served[str(request.url)]
        media = "application/xml" if status == 403 else "application/pdf"
        return httpx.Response(status, stream=httpx.ByteStream(body), headers={"content-type": media, "etag": '"e"'})


@pytest.fixture
def inputs(tmp_path: Path) -> dict:
    """A pinned comments member and the inventory cut from it, with their digests."""
    con = duckdb.connect()
    formats = "STRUCT(url VARCHAR, format VARCHAR, size BIGINT)[]"
    con.execute(
        f"""CREATE TABLE comments(comment_id VARCHAR, modify_date VARCHAR, text_extraction_status VARCHAR,
            attachments STRUCT(title VARCHAR, formats {formats}, attachment_id VARCHAR, restrict_reason VARCHAR,
                               restrict_reason_type VARCHAR, modify_date VARCHAR)[])"""
    )
    for identity, attachments in COMMENTS.items():
        con.execute("INSERT INTO comments VALUES (?, '2020-01-03T00:00:00Z', NULL, ?)", [identity, attachments])
    comments, inventory = tmp_path / "comments.parquet", tmp_path / "inventory.parquet"
    con.execute(f"COPY comments TO '{comments}' (FORMAT parquet)")
    con.execute(
        f"""COPY (
            WITH rows AS (SELECT file_row_number AS row_no, * FROM read_parquet('{comments}', file_row_number=true)),
            slots AS (SELECT row_no, comment_id, modify_date, unnest(attachments) AS a,
                             generate_subscripts(attachments, 1) - 1 AS slot FROM rows WHERE len(attachments) > 0)
            SELECT 4 AS priority, row_no, comment_id, modify_date, 'X' AS agency_code, 'X-2020-0001' AS docket_id, slot,
                   generate_subscripts(a.formats, 1) - 1 AS rendition, a.attachment_id,
                   a.modify_date AS attachment_modified, unnest(a.formats).format AS fmt,
                   unnest(a.formats).size AS declared_size
            FROM slots ORDER BY row_no, slot, rendition
        ) TO '{inventory}' (FORMAT parquet)"""
    )
    raw = tmp_path / "raw"
    raw.mkdir()
    return {
        "work": tmp_path / "work", "raw_root": raw, "inventory": inventory, "comments": comments,
        "inventory_sha256": recovery.file_sha256(inventory), "comments_sha256": recovery.file_sha256(comments),
    }


def build(inputs: dict, **changes) -> dict:
    names = ("inventory", "inventory_sha256", "comments", "comments_sha256", "raw_root")
    return recovery.build_inventory(inputs["work"], **{name: inputs[name] for name in names} | changes)


def fetch(inputs: dict, source: Source, **changes) -> dict:
    options: dict[str, Any] = {"workers": 2, "batch": 4, "retain_floor": 0, "stop_floor": 0, "sleep": lambda seconds: None}
    options.update(changes)
    return recovery.fetch(inputs["work"], raw_root=inputs["raw_root"], transport=source, **options)


def run(inputs: dict, source: Source, **fetch_options) -> dict:
    fetch(inputs, source, **fetch_options)
    recovery.extract(inputs["work"], raw_root=inputs["raw_root"], workers=1, timeout=120, settings=recovery.ExtractSettings(ocr=False))
    return recovery.report(inputs["work"])


def outcomes(inputs: dict, table: str = "formats") -> dict:
    rows = duckdb.sql(f"FROM '{inputs['work'] / (table + '.parquet')}'").fetchall()
    names = [column[0] for column in duckdb.sql(f"DESCRIBE FROM '{inputs['work'] / (table + '.parquet')}'").fetchall()]
    keyed = {}
    for values in rows:
        row = dict(zip(names, values, strict=True))
        key = (row["comment_id"][-1], row.get("slot"), row.get("rendition"))
        keyed[tuple(part for part in key if part is not None)] = row
    return keyed


def test_inventory_refuses_changed_pins_and_versions(inputs: dict) -> None:
    with pytest.raises(ValueError, match="inventory digest"):
        build(inputs, inventory_sha256="0" * 64)
    with pytest.raises(ValueError, match="comments member digest"):
        build(inputs, comments_sha256="0" * 64)
    manifest = build(inputs)
    assert (manifest["formats"], manifest["positions"], manifest["posts"]) == (9, 8, 4)
    assert manifest["listing_check"] == {"match": 9}
    assert manifest["formats_without_attachment_id"] == 8

    # The same inventory against a member whose comment moved to a later version, lost a position and
    # restricted an attachment: nothing that changed may be fetched as if it were the pinned version.
    con = duckdb.connect()
    changed = inputs["comments"].with_name("changed.parquet")
    con.execute(
        f"""COPY (SELECT comment_id,
              CASE WHEN comment_id LIKE '%0002' THEN '2021-05-05T00:00:00Z' ELSE modify_date END AS modify_date,
              text_extraction_status,
              CASE WHEN comment_id LIKE '%0005' THEN attachments[1:1]
                   WHEN comment_id LIKE '%0004' THEN list_transform(attachments, a -> struct_update(a, restrict_reason := 'Copyright'))
                   ELSE attachments END AS attachments
            FROM '{inputs["comments"]}') TO '{changed}' (FORMAT parquet)"""
    )
    manifest = build(inputs, comments=changed, comments_sha256=recovery.file_sha256(changed))
    assert manifest["listing_check"] == {"comment_version_differs": 2, "match": 5, "position_missing": 1, "restricted": 1}
    source = Source()
    summary = run(inputs, source)
    assert not [url for url in source.requests if "0002" in url or "0004" in url or "0005/attachment_2" in url]
    by_outcome = {row["outcome"]: row["formats"] for row in summary["formats_by_outcome"]}
    assert by_outcome["version_mismatch"] == 3 and by_outcome["restricted"] == 2


def test_every_format_position_and_post_gets_one_outcome(inputs: dict) -> None:
    build(inputs)
    source = Source()
    summary = run(inputs, source)
    formats = outcomes(inputs)

    # An attachment without an ID is identified by comment version, position and format.
    assert formats[("2", 0, 0)]["attachment_id"] is None and formats[("2", 0, 0)]["outcome"] == "usable_text"
    # Alternate formats with identical bytes: one distinct file, read once, both formats accounted for.
    assert formats[("2", 0, 0)]["sha256"] == formats[("2", 0, 1)]["sha256"] == hashlib.sha256(LETTER).hexdigest()
    assert formats[("2", 0, 1)]["outcome"] == "usable_text" and formats[("2", 0, 1)]["kind"] == "pdf"
    assert summary["identical_bytes"] == {"shared_files": 1, "formats": 4}
    # Mixed results on one comment stay separate by position.
    assert [formats[("3", slot, 0)]["outcome"] for slot in range(4)] == ["usable_text", "missing", "restricted", "failed_extraction"]
    assert [formats[("3", slot, 0)]["cause"] for slot in range(1, 4)] == ["http_404", "object_access_denied", "pages_outside_recognition_bound"]
    assert summary["posts_mixed"] == 1
    assert outcomes(inputs, "posts")[("3",)]["outcome"] == "usable_text"
    # A served file of another size is a different version: kept, never offered as this version's text.
    mismatch = formats[("4", 0, 0)]
    assert (mismatch["outcome"], mismatch["cause"], mismatch["size_check"]) == ("version_mismatch", "served_size_differs_from_declared", "mismatched")
    assert formats[("2", 0, 0)]["size_check"] == "matched"
    assert mismatch["retained"] == 1
    # An undeclared size cannot be checked; the bytes decide. An HTML page is not a PDF, and a broken package is unreadable.
    assert (formats[("5", 0, 0)]["outcome"], formats[("5", 0, 0)]["cause"]) == ("unreadable", "served_html_for_pdf")
    assert formats[("5", 1, 0)]["outcome"] == "unreadable" and formats[("5", 1, 0)]["size_check"] == "undeclared"
    assert summary["distinct_files"]["formats_reused_from_archive"] == 0
    assert any(row["size_check"] == "undeclared" for row in summary["formats_by_size_check"])

    assert sum(row["formats"] for row in summary["formats_by_outcome"]) == 9
    assert sum(row["positions"] for row in summary["positions_by_outcome"]) == 8
    assert sum(row["posts"] for row in summary["posts_by_outcome"]) == 4
    pages = duckdb.sql(f"SELECT sha256, page, method, text, render_dpi FROM '{inputs['work']}/text/*.parquet' ORDER BY 1, 2").fetchall()
    letter = [row for row in pages if row[0] == hashlib.sha256(LETTER).hexdigest()]
    assert [(page, method, dpi) for _, page, method, _, dpi in letter] == [(1, "native", None), (2, "native", None)]
    assert "Example Dairy Association" in letter[0][3] and "Sincerely" in letter[1][3]


def test_retry_keeps_results_and_reuses_retained_bytes(inputs: dict) -> None:
    build(inputs)
    first = Source()
    before = run(inputs, first)
    assert len(first.requests) == 9

    # A second run asks the publisher for nothing and changes no outcome.
    again = Source({})
    after = run(inputs, again)
    assert again.requests == []
    assert after["formats_by_outcome"] == before["formats_by_outcome"]
    parts = sorted(path.name for path in (inputs["work"] / "text").iterdir())

    # Extraction retries read the archive, not the network; finished text is left in place.
    result = recovery.extract(inputs["work"], raw_root=inputs["raw_root"], workers=1, retry_failed=True, settings=recovery.ExtractSettings(ocr=False))
    assert result["states"] == {"failed_extraction": 1}
    assert parts == sorted(path.name for path in (inputs["work"] / "text").iterdir())[: len(parts)]

    # Even with the work database gone, archive receipts bind each URL to its retained bytes.
    (inputs["work"] / "work.sqlite").unlink()
    manifest = build(inputs)
    assert manifest["retained_originals_reused"] == 7
    lost = Source({url: answer for url, answer in SERVED.items() if answer[0] != 200})
    fetch(inputs, lost, workers=1)
    assert sorted(lost.requests) == sorted(lost.served)


def test_transport_failure_is_retried_but_a_finished_fetch_is_not(inputs: dict) -> None:
    build(inputs)

    class Flaky(Source):
        def _answer(self, request: httpx.Request) -> httpx.Response:
            if "0002/attachment_1.pdf" in str(request.url) and not self.served.get("recovered"):
                self.requests.append(str(request.url))
                raise httpx.ConnectError("connection reset")
            return super()._answer(request)

    source = Flaky(dict(SERVED))
    fetch(inputs, source, workers=1)
    db = recovery.connect(inputs["work"])
    failed = db.execute("SELECT state, attempts FROM fetches WHERE url LIKE '%0002/attachment_1.pdf'").fetchone()
    assert failed["state"] == "error"
    source.served["recovered"] = (200, b"")
    source.requests.clear()
    fetch(inputs, source, workers=1)
    assert source.requests == [f"{HOST}/X-2020-0001-0002/attachment_1.pdf"]
    fixed = db.execute("SELECT state, attempts FROM fetches WHERE url LIKE '%0002/attachment_1.pdf'").fetchone()
    assert (fixed["state"], fixed["attempts"]) == ("ok", failed["attempts"] + 1)


def test_below_the_retention_floor_the_digest_is_recorded_and_the_text_still_extracted(inputs: dict) -> None:
    build(inputs)
    summary = run(inputs, Source(), retain_floor=1 << 60)
    assert summary["distinct_files"]["retained"] == 0 and summary["distinct_files"]["digest_only"] == 4
    assert not list((inputs["raw_root"] / "objects").rglob("*")) if (inputs["raw_root"] / "objects").exists() else True
    assert len(list((inputs["work"] / "spool").iterdir())) == 4
    assert outcomes(inputs)[("2", 0, 0)]["outcome"] == "usable_text"
    receipts = [json.loads(path.read_bytes())["receipt"] for path in (inputs["raw_root"] / "acquisitions").rglob("*") if path.is_file()]
    captures = [receipt for receipt in receipts if receipt.get("event") == "capture"]
    assert captures and all(receipt["evidence_policy"] == "hash_only" and not receipt["body_retained"] for receipt in captures)
    assert {receipt["policy_decision_id"] for receipt in captures} == {recovery.DISK_FLOOR_DECISION}
    source = Source()
    result = recovery.retain(inputs["work"], raw_root=inputs["raw_root"], stop_floor=0, transport=source)
    assert result["retained"] == 4 and not source.requests
    assert not list((inputs["work"] / "spool").iterdir())


def test_failed_custody_preserves_the_only_copy(inputs, monkeypatch):
    from spicy_regs import source_evidence

    build(inputs)
    with pytest.warns(RuntimeWarning, match="custody pending"):
        fetch(inputs, Source(), retain_floor=1 << 60, workers=1)
    spool = inputs["work"] / "spool"
    held = set(spool.iterdir())

    def refuse(*args):
        raise source_evidence.SourceEvidenceError("unverified")

    monkeypatch.setattr(source_evidence, "verify_custody", refuse)
    with pytest.raises(source_evidence.SourceEvidenceError, match="unverified"):
        recovery.retain(inputs["work"], raw_root=inputs["raw_root"], stop_floor=0, transport=Source())
    assert held and set(spool.iterdir()) == held


def test_digest_only_files_can_be_kept_later_if_the_publisher_still_serves_the_same_bytes(inputs: dict) -> None:
    build(inputs)
    run(inputs, Source(), retain_floor=1 << 60)
    # Simulate a legacy digest-only run whose spool was already lost.
    (inputs["work"] / "spool").rename(inputs["work"] / "legacy-spool")
    changed = dict(SERVED) | {f"{HOST}/X-2020-0001-0003/attachment_4.pdf": (200, SCAN + b"%appended")}
    source = Source(changed)
    wanted = [hashlib.sha256(body).hexdigest() for body in (LETTER, SCAN)]
    result = recovery.retain(inputs["work"], raw_root=inputs["raw_root"], digests=wanted, stop_floor=0, transport=source, sleep=lambda s: None)
    # Four URLs serve the letter, but retain fetches each distinct sha256 once and marks all four URLs retained.
    assert result == {"wanted": 2, "retained": 1, "changed_at_publisher": 1, "unavailable": 0, "stopped": None}
    assert len(source.requests) == 2
    db = recovery.connect(inputs["work"])
    retained_flags = [row[0] for row in db.execute("SELECT retained FROM fetches WHERE sha256=?", [wanted[0]])]
    db.close()
    assert retained_flags == [1, 1, 1, 1]
    stored = inputs["raw_root"] / "objects/sha256" / wanted[0][:2] / wanted[0]
    assert stored.read_bytes() == LETTER and not (stored.parent.parent / wanted[1][:2] / wanted[1]).exists()
    summary = recovery.report(inputs["work"])
    assert (summary["distinct_files"]["retained"], summary["distinct_files"]["digest_only"]) == (1, 3)
    # A second pass asks only for the file still not kept.
    again = recovery.retain(inputs["work"], raw_root=inputs["raw_root"], digests=wanted, stop_floor=0, transport=source, sleep=lambda s: None)
    assert (again["wanted"], again["retained"], again["changed_at_publisher"]) == (1, 0, 1)


def test_retain_falls_back_to_next_url_and_stops_on_throttling(inputs: dict) -> None:
    build(inputs)
    run(inputs, Source(), retain_floor=1 << 60)
    # Simulate a legacy digest-only run whose spool was already lost.
    (inputs["work"] / "spool").rename(inputs["work"] / "legacy-spool")
    letter_sha = hashlib.sha256(LETTER).hexdigest()
    # First URL in sorted order fails with 404; retain falls back to the second URL and skips the remaining two.
    fallback_served = dict(SERVED) | {f"{HOST}/X-2020-0001-0002/attachment_1.doc": (404, b"NoSuchKey")}
    source = Source(fallback_served)
    result = recovery.retain(
        inputs["work"], raw_root=inputs["raw_root"], digests=[letter_sha], stop_floor=0, transport=source, sleep=lambda s: None
    )
    assert result == {"wanted": 1, "retained": 1, "changed_at_publisher": 0, "unavailable": 0, "stopped": None}
    assert len(source.requests) == 2

    # A 429 or 503 during retain stops immediately after 1 attempt (max_requests=1).
    scan_sha = hashlib.sha256(SCAN).hexdigest()

    class Throttled(httpx.MockTransport):
        def __init__(self, status: int) -> None:
            self.requests: list[str] = []
            self.status = status
            super().__init__(self._answer)

        def _answer(self, request: httpx.Request) -> httpx.Response:
            self.requests.append(str(request.url))
            return httpx.Response(self.status, stream=httpx.ByteStream(b"SlowDown"), headers={"retry-after": "30"})

    for status in (429, 503):
        throttled = Throttled(status)
        stopped = recovery.retain(
            inputs["work"], raw_root=inputs["raw_root"], digests=[scan_sha], stop_floor=0, transport=throttled, sleep=lambda s: None
        )
        assert len(throttled.requests) == 1
        assert stopped["retained"] == 0 and stopped["unavailable"] == 0
        assert stopped["stopped"] is not None and "rejected this client" in stopped["stopped"] and "30s" in stopped["stopped"]


def test_retrying_a_failed_digest_only_file_keeps_its_first_result(inputs: dict) -> None:
    build(inputs)
    run(inputs, Source(), retain_floor=1 << 60)
    # Simulate a legacy digest-only run whose spool was already lost.
    (inputs["work"] / "spool").rename(inputs["work"] / "legacy-spool")
    db = recovery.connect(inputs["work"])
    before = db.execute("SELECT sha256, state, cause FROM objects ORDER BY 1").fetchall()
    result = recovery.extract(inputs["work"], raw_root=inputs["raw_root"], workers=1, retry_failed=True, settings=recovery.ExtractSettings(ocr=False))
    # The scan failed for lack of recognition; its bytes were never kept, so there is nothing to read again.
    assert result["states"] == {"not_held": 1}
    assert db.execute("SELECT sha256, state, cause FROM objects ORDER BY 1").fetchall() == before


def test_report_drops_page_rows_left_by_an_interrupted_or_retried_reading(inputs: dict) -> None:
    import pyarrow.parquet as pq

    build(inputs)
    run(inputs, Source())
    text = inputs["work"] / "text"
    part = next(text.glob("part-*.parquet"))
    rows = pq.read_table(part)
    # An interrupted run left a part that no result points to, holding an earlier reading of the same files.
    pq.write_table(rows, text / "part-99999-orphaned.parquet")
    assert duckdb.sql(f"SELECT count(*) - count(DISTINCT (sha256, page)) FROM '{text}/*.parquet'").fetchone() == (rows.num_rows,)
    summary = recovery.report(inputs["work"])
    assert summary["superseded_page_rows_removed"] == rows.num_rows
    assert duckdb.sql(f"SELECT count(*), count(DISTINCT (sha256, page)) FROM '{text}/*.parquet'").fetchone() == (rows.num_rows, rows.num_rows)
    assert pq.read_table(part).equals(rows) and recovery.report(inputs["work"])["superseded_page_rows_removed"] == 0
    # Superseded rows are quarantined into text-quarantine/, never deleted outright.
    quarantined = sorted((inputs["work"] / "text-quarantine").glob("superseded-*.parquet"))
    assert len(quarantined) == 1 and pq.read_table(quarantined[0]).equals(rows)


def test_report_preserves_text_parts_when_work_sqlite_is_missing_fresh_or_rebuilt(inputs: dict) -> None:
    import pyarrow.parquet as pq

    build(inputs)
    run(inputs, Source(), retain_floor=1 << 60)
    text = inputs["work"] / "text"
    part = next(text.glob("part-*.parquet"))
    original = pq.read_table(part)
    assert original.num_rows > 0

    # 1. Missing work.sqlite: report refuses without recreating work.sqlite or mutating text parts.
    work_db = inputs["work"] / "work.sqlite"
    work_db.unlink()
    with pytest.raises(ValueError, match="missing"):
        recovery.report(inputs["work"])
    assert not work_db.exists()
    assert pq.read_table(part).equals(original)

    # 2. Fresh empty work.sqlite (no inventory meta): report refuses before touching text parts.
    recovery.connect(inputs["work"]).close()
    with pytest.raises(ValueError, match="inventory"):
        recovery.report(inputs["work"])
    assert pq.read_table(part).equals(original)

    # 3. Rebuilt inventory with an empty objects table: digests with no objects record are preserved intact.
    build(inputs)
    summary = recovery.report(inputs["work"])
    assert summary["superseded_page_rows_removed"] == 0
    assert pq.read_table(part).equals(original)
    assert not (inputs["work"] / "text-quarantine").exists()

    # 4. Shared lock file serializes report with extract flushes.
    entered = threading.Event()
    finished = threading.Event()

    def run_report() -> None:
        entered.set()
        recovery.report(inputs["work"])
        finished.set()

    with recovery._work_lock(inputs["work"]):
        worker = threading.Thread(target=run_report)
        worker.start()
        assert entered.wait(timeout=5)
        time.sleep(0.05)
        assert not finished.is_set()
    worker.join(timeout=5)
    assert finished.is_set()


def test_free_space_under_the_stop_floor_reads_nothing(inputs: dict) -> None:
    build(inputs)
    source = Source()
    result = fetch(inputs, source, stop_floor=1 << 60)
    assert source.requests == [] and "stop floor" in result["stopped"] and result["remaining"] == 9


BLOCKED = (
    b"<HTML><HEAD><TITLE>ERROR: The request could not be satisfied</TITLE></HEAD><BODY><H1>403 ERROR</H1>"
    b"<H2>The request could not be satisfied.</H2>Request blocked. Generated by cloudfront (CloudFront)</BODY></HTML>"
)


class RateLimited(Source):
    """Serves ``allowed`` requests, then blocks the client until ``lift`` is called, as the publisher's edge does."""

    def __init__(self, allowed: int) -> None:
        super().__init__()
        self.allowed, self.blocked = allowed, 0

    def _answer(self, request: httpx.Request) -> httpx.Response:
        if len(self.requests) - self.blocked >= self.allowed:
            self.requests.append(str(request.url))
            self.blocked += 1
            return httpx.Response(403, stream=httpx.ByteStream(BLOCKED), headers={"content-type": "text/html", "server": "CloudFront"})
        return super()._answer(request)


def test_a_block_by_the_host_stops_requests_and_is_not_recorded_as_a_result(inputs: dict) -> None:
    build(inputs)
    source = RateLimited(allowed=3)
    result = fetch(inputs, source, workers=1, batch=9, cooldown=0)
    # One rejected request, not one per remaining file; nothing is recorded for the files not read.
    assert (source.blocked, result["rejected_requests"], result["read"], result["remaining"]) == (1, 1, 3, 6)
    assert "rejected this client" in result["stopped"]
    db = recovery.connect(inputs["work"])
    assert db.execute("SELECT count(*) FROM fetches").fetchone()[0] == 3
    db.close()

    # With a cooldown the same run waits, halves its rate and finishes once the block lifts.
    waits: list[float] = []

    def wait(seconds: float) -> None:
        waits.append(seconds)
        if seconds >= 600:
            source.allowed = 10**6

    result = fetch(inputs, source, workers=1, batch=9, cooldown=600, sleep=wait)
    assert (result["stopped"], result["remaining"], result["rejected_requests"]) == (None, 0, 1)
    assert 600 in waits and source.blocked == 2
    assert recovery.report(inputs["work"])["formats_by_outcome"]


def test_429_503_and_consecutive_transport_errors_trip_circuit_breaker(inputs: dict) -> None:
    # F8: rates below 0.5 req/s strictly slow down rather than speeding up to 2.0s.
    pace = recovery._Pace(0.25, lambda _: None)
    assert pace.interval == pytest.approx(4.0)
    pace.resume_slower()
    assert pace.interval == pytest.approx(8.0)

    # 1. HTTP 429 with Retry-After and 3 workers: waiting threads recheck halted after pace.wait(),
    #    max_requests=1 sends no hidden retry, and cooldown honors Retry-After > cooldown.
    build(inputs)
    halted_seen = threading.Event()

    class Throttle429(Source):
        def __init__(self) -> None:
            super().__init__()
            self.lifted = False
            self.throttled = 0

        def _answer(self, request: httpx.Request) -> httpx.Response:
            if not self.lifted:
                self.requests.append(str(request.url))
                self.throttled += 1
                halted_seen.set()
                return httpx.Response(
                    429,
                    stream=httpx.ByteStream(b"Too Many Requests"),
                    headers={"content-type": "text/plain", "retry-after": "45"},
                )
            return super()._answer(request)

    source429 = Throttle429()
    waits: list[float] = []

    def paced_sleep(seconds: float) -> None:
        waits.append(seconds)
        if seconds >= 45:
            source429.lifted = True
        else:
            # Hold sibling workers inside pace.wait() until worker 1 has received 429 and set halted.
            halted_seen.wait(timeout=5)
            time.sleep(0.02)

    result = fetch(inputs, source429, workers=3, rate=5.0, batch=9, cooldown=10, sleep=paced_sleep)
    assert (result["stopped"], result["remaining"]) == (None, 0)
    assert source429.throttled == 1 and result["rejected_requests"] == 1
    assert any(delay >= 45 for delay in waits)

    # 2. HTTP 503 SlowDown with 2 workers and cooldown=0 halts immediately without recording the 503 row.
    fresh_raw = inputs["raw_root"].with_name("raw-503")
    fresh_raw.mkdir()
    fresh_work = inputs["work"].with_name("work-503")
    inputs_503 = inputs | {"work": fresh_work, "raw_root": fresh_raw}
    build(inputs_503)
    seen_503 = threading.Event()

    class SlowDown503(Source):
        def __init__(self) -> None:
            super().__init__()
            self.throttled = 0

        def _answer(self, request: httpx.Request) -> httpx.Response:
            self.requests.append(str(request.url))
            self.throttled += 1
            seen_503.set()
            return httpx.Response(503, stream=httpx.ByteStream(b"<Error><Code>SlowDown</Code></Error>"))

    source503 = SlowDown503()

    def wait_503(seconds: float) -> None:
        seen_503.wait(timeout=5)
        time.sleep(0.02)

    result503 = fetch(inputs_503, source503, workers=2, rate=5.0, batch=9, cooldown=0, sleep=wait_503)
    assert source503.throttled == 1 and result503["rejected_requests"] == 1
    assert result503["read"] == 0 and result503["remaining"] == 9
    assert result503["stopped"] is not None and "rejected this client" in result503["stopped"]
    db = recovery.connect(inputs_503["work"])
    assert db.execute("SELECT count(*) FROM fetches").fetchone()[0] == 0
    db.close()

    # 3. Three consecutive transport errors trip the breaker instead of burning through the whole queue.
    class BrokenTransport(Source):
        def _answer(self, request: httpx.Request) -> httpx.Response:
            self.requests.append(str(request.url))
            raise httpx.ConnectError("network down")

    broken = BrokenTransport()
    result_err = fetch(inputs_503, broken, workers=1, batch=9, cooldown=0, transport_error_limit=3)
    assert len(broken.requests) == 3
    assert result_err["rejected_requests"] == 1
    assert result_err["stopped"] is not None and "rejected this client" in result_err["stopped"]


def test_stop_clean_shutdown_across_fetch_retain_and_extract(inputs: dict, monkeypatch: pytest.MonkeyPatch) -> None:
    # 1. fetch stops cleanly on STOP after the in-flight request and preserves finished rows.
    build(inputs)

    class StopAfterOne(Source):
        def _answer(self, request: httpx.Request) -> httpx.Response:
            response = super()._answer(request)
            recovery.STOP.set()
            return response

    source = StopAfterOne()
    stopped_fetch = fetch(inputs, source, workers=1, batch=9)
    assert stopped_fetch["read"] == 1 and stopped_fetch["remaining"] == 8
    assert stopped_fetch["stopped"] is not None and "stop requested" in stopped_fetch["stopped"]
    recovery.STOP.clear()

    # Default sleep (STOP.wait) wakes immediately when STOP is set during cooldown.
    class Always429(Source):
        def _answer(self, request: httpx.Request) -> httpx.Response:
            self.requests.append(str(request.url))
            threading.Timer(0.05, recovery.STOP.set).start()
            return httpx.Response(429, stream=httpx.ByteStream(b"Too Many Requests"))

    started = time.monotonic()
    interrupted = recovery.fetch(
        inputs["work"], raw_root=inputs["raw_root"], workers=1, batch=8, retain_floor=0, stop_floor=0,
        cooldown=60.0, transport=Always429(),
    )
    assert time.monotonic() - started < 5.0
    assert interrupted["stopped"] is not None and "stop requested" in interrupted["stopped"]
    recovery.STOP.clear()

    # Default sleep (STOP.wait) also wakes immediately during the spool wait loop (F7).
    spool_dir = inputs["work"] / "spool"
    spool_dir.mkdir(exist_ok=True)
    dummy_spool = spool_dir / ("f" * 64)
    dummy_spool.write_bytes(b"x" * 1024)
    threading.Timer(0.05, recovery.STOP.set).start()
    started = time.monotonic()
    spool_stopped = recovery.fetch(
        inputs["work"], raw_root=inputs["raw_root"], workers=1, batch=8, retain_floor=0, stop_floor=0,
        spool_limit=10, spool_wait=60.0, transport=Source(),
    )
    dummy_spool.unlink(missing_ok=True)
    assert time.monotonic() - started < 5.0
    assert spool_stopped["stopped"] is not None and "stop requested" in spool_stopped["stopped"]
    recovery.STOP.clear()

    # Finish fetching digest-only so we can test retain and extract STOP paths.
    (inputs["work"] / "work.sqlite").unlink()
    build(inputs)
    fetch(inputs, Source(), retain_floor=1 << 60, workers=1)
    # Simulate a legacy digest-only run whose spool was already lost.
    (inputs["work"] / "spool").rename(inputs["work"] / "legacy-spool")

    # 2. retain stops cleanly on STOP after one digest, keeping that digest retained.
    class StopRetainAfterOne(Source):
        def _answer(self, request: httpx.Request) -> httpx.Response:
            response = super()._answer(request)
            recovery.STOP.set()
            return response

    stopped_retain = recovery.retain(
        inputs["work"], raw_root=inputs["raw_root"], stop_floor=0, transport=StopRetainAfterOne(), sleep=lambda s: None
    )
    assert stopped_retain["retained"] == 1
    assert stopped_retain["stopped"] is not None and "stop requested" in stopped_retain["stopped"]
    recovery.STOP.clear()

    (inputs["work"] / "legacy-spool").rename(inputs["work"] / "spool")
    # 3. extract flushes cleanly in finally on STOP and leaves unfinished files for the next run.
    original_wait = recovery.wait

    def stop_after_first_ready(objects, timeout=None):
        ready = original_wait(objects, timeout=timeout)
        if ready:
            recovery.STOP.set()
        return ready

    monkeypatch.setattr(recovery, "wait", stop_after_first_ready)
    partial = recovery.extract(
        inputs["work"], raw_root=inputs["raw_root"], workers=1, timeout=120, settings=recovery.ExtractSettings(ocr=False)
    )
    monkeypatch.setattr(recovery, "wait", original_wait)
    recovery.STOP.clear()
    assert partial["extracted"] == 1
    db = recovery.connect(inputs["work"])
    recorded_before = db.execute("SELECT count(*) FROM objects").fetchone()[0]
    db.close()
    assert recorded_before == 1
    # Even if an exception aborts extract before the batch ends, finally flushes already-finished pending work.
    calls = 0

    def fail_on_second_wait(objects, timeout=None):
        nonlocal calls
        ready = original_wait(objects, timeout=timeout)
        if ready:
            calls += 1
            if calls == 2:
                raise RuntimeError("simulated interrupt")
        return ready

    monkeypatch.setattr(recovery, "wait", fail_on_second_wait)
    with pytest.raises(RuntimeError, match="simulated interrupt"):
        recovery.extract(
            inputs["work"], raw_root=inputs["raw_root"], workers=1, timeout=120, settings=recovery.ExtractSettings(ocr=False)
        )
    monkeypatch.setattr(recovery, "wait", original_wait)
    db = recovery.connect(inputs["work"])
    recorded_mid = db.execute("SELECT count(*) FROM objects").fetchone()[0]
    db.close()
    assert recorded_mid == 2
    # Resuming extract completes the remaining 2 distinct files without repeating finished ones.
    rest = recovery.extract(
        inputs["work"], raw_root=inputs["raw_root"], workers=1, timeout=120, settings=recovery.ExtractSettings(ocr=False)
    )
    assert rest["extracted"] == 2


def test_timeout_keeps_spool_copy_and_skips_worker_restart_on_stop(inputs: dict, monkeypatch: pytest.MonkeyPatch) -> None:
    build(inputs)
    fetch(inputs, Source(), retain_floor=1 << 60, workers=1)
    spool = inputs["work"] / "spool"
    spooled_before = {path.name for path in spool.iterdir()}
    assert len(spooled_before) == 4

    class HangingWorker:
        instances: list[HangingWorker] = []

        def __init__(self, raw_root: Path, spool_dir: Path, settings: recovery.ExtractSettings) -> None:
            self.task: tuple[str, str] | None = None
            self.started = 0.0
            self.channel = object()
            self.restarts = 0
            self.kills = 0
            self.stops = 0
            HangingWorker.instances.append(self)

        class _Alive:
            @staticmethod
            def is_alive() -> bool:
                return True

        process = _Alive()

        def give(self, task: tuple[str, str]) -> None:
            self.task = task
            self.started = time.monotonic() - 10.0  # already past timeout

        def kill(self) -> None:
            self.kills += 1

        def restart(self) -> None:
            self.restarts += 1

        def stop(self) -> None:
            self.stops += 1

    monkeypatch.setattr(recovery, "_Worker", HangingWorker)
    monkeypatch.setattr(recovery, "wait", lambda _channels, timeout=None: [])

    # When STOP is set as a worker times out, it kills instead of restarting and preserves the spool copy (F7, F9).
    HangingWorker.instances.clear()
    original_give = HangingWorker.give

    def give_and_stop(self, task: tuple[str, str]) -> None:
        original_give(self, task)
        recovery.STOP.set()

    monkeypatch.setattr(HangingWorker, "give", give_and_stop)
    result = recovery.extract(
        inputs["work"], raw_root=inputs["raw_root"], workers=1, timeout=1.0, settings=recovery.ExtractSettings(ocr=False)
    )
    recovery.STOP.clear()
    worker = HangingWorker.instances[0]
    assert result["states"] == {"failed_extraction": 1}
    assert worker.kills == 1 and worker.restarts == 0 and worker.stops == 1
    db = recovery.connect(inputs["work"])
    timed_out = db.execute("SELECT sha256, state, cause FROM objects").fetchall()
    db.close()
    assert len(timed_out) == 1 and timed_out[0]["cause"] == "timeout_after_1s"
    # F9: spool copy is preserved for retry after timeout_after_*.
    assert (spool / timed_out[0]["sha256"]).is_file()

    # Without STOP, a timeout restarts the worker and idle cleanup still preserves all timed-out spool copies (F9).
    monkeypatch.setattr(HangingWorker, "give", original_give)
    HangingWorker.instances.clear()
    rest_result = recovery.extract(
        inputs["work"], raw_root=inputs["raw_root"], workers=1, timeout=1.0, settings=recovery.ExtractSettings(ocr=False)
    )
    assert rest_result["states"] == {"failed_extraction": 3}
    assert HangingWorker.instances[0].restarts == 3
    assert {path.name for path in spool.iterdir()} == spooled_before


class Typist:
    """A recognizer that answers with fixed text and counts the pages it was shown."""

    def __init__(self) -> None:
        self.calls = 0

    def recognize(self, image):
        from spicy_docs.extraction.model import Recognition

        self.calls += 1
        return Recognition("Respectfully submitted, Example Growers Cooperative", {"backend": "test"}, None)


def test_scanned_pages_are_recognized_within_the_page_bound() -> None:
    scan = scanned_pdf(*[f"page {number}" for number in range(1, 8)])
    backend = Typist()
    result = recovery.extract_bytes(scan, "pdf", recovery.ExtractSettings(ocr_head=2, ocr_tail=1), backend)
    assert backend.calls == 3
    assert [method for _, method, _ in result.pages] == ["ocr", "ocr", *["ocr_skipped"] * 4, "ocr"]
    assert result.page_dpi == {1: 200, 2: 200, 7: 200}
    assert "@200dpi" in (result.extractor or "")
    assert result.state == "partial_text"
    assert result.cause == "pages_outside_recognition_bound"
    assert result.count("ocr_skipped") == 4
    assert result.pages_extracted == 3 and result.pages_total == 7

    # A typed page keeps its own text and never reaches the recognizer.
    backend = Typist()
    result = recovery.extract_bytes(LETTER, "pdf", recovery.ExtractSettings(), backend)
    assert backend.calls == 0 and [method for _, method, _ in result.pages] == ["native", "native"]
    assert result.page_dpi == {}

    assert recovery.extract_bytes(b"", "pdf").state == "valid_empty"
    # A sheet too large to render at full resolution is read from a coarse render, not dropped as a page error.
    sheet = pymupdf.open()
    poster = sheet.new_page(width=4000, height=4000)
    poster.insert_image(poster.rect, pixmap=pymupdf.open(stream=scanned_pdf("x"), filetype="pdf")[0].get_pixmap(dpi=20))
    backend = Typist()
    large = recovery.extract_bytes(sheet.tobytes(), "pdf", recovery.ExtractSettings(), backend)
    assert (large.state, [method for _, method, _ in large.pages], backend.calls) == ("usable_text", ["ocr"], 1)
    assert large.page_dpi == {1: 60}
    assert "@60dpi" in (large.extractor or "") and "@200dpi" not in (large.extractor or "")
    # A typed letter saved as plain text under a .doc name is read as text, not refused as a bad Word file.
    note = recovery.extract_bytes("From: Example Growers Cooperative\nWe oppose the rule \u2014 strongly.".encode("cp1252"), "doc")
    assert (note.state, note.kind, note.pages[0][:2]) == ("usable_text", "text", (0, "text")) and "\u2014" in note.pages[0][2]
    blank = pymupdf.open()
    blank.new_page()
    empty = recovery.extract_bytes(blank.tobytes(), "pdf", recovery.ExtractSettings(), Typist())
    assert (empty.state, empty.cause) == ("valid_empty", "no_text_in_document")
    encrypted = pymupdf.open()
    encrypted.new_page().insert_text((72, 96), "secret")
    locked = encrypted.tobytes(encryption=pymupdf.PDF_ENCRYPT_AES_256, user_pw="u", owner_pw="o")
    assert recovery.extract_bytes(locked, "pdf").cause == "encrypted_pdf"


def test_a_scanned_signature_is_read_by_tesseract() -> None:
    settings = recovery.ExtractSettings()
    try:
        recovery.check_recognizer(settings)
    except Exception as error:
        pytest.skip(f"Tesseract with the pinned model is not installed: {error}")
    result = recovery.extract_bytes(SCAN, "pdf", settings)
    assert result.state == "usable_text" and result.pages[0][:2] == (1, "ocr")
    assert "Example Growers Cooperative" in result.pages[0][2]


def test_recognition_must_work_before_a_run_starts(tmp_path: Path) -> None:
    with pytest.raises(RuntimeError, match="recognition is unavailable"):
        recovery.check_recognizer(recovery.ExtractSettings(tessdata_dir=str(tmp_path)))


def test_mixed_retention_across_sibling_urls_marks_all_urls_retained(inputs: dict) -> None:
    """Post-merge W1: a mid-run disk-floor crossing never leaves sibling URLs for a held digest marked retained=0."""
    build(inputs)
    run(inputs, Source(), retain_floor=0)
    letter_sha = hashlib.sha256(LETTER).hexdigest()
    db = recovery.connect(inputs["work"])
    urls = [row[0] for row in db.execute("SELECT url FROM fetches WHERE sha256=? ORDER BY url", [letter_sha])]
    assert len(urls) >= 2
    # Simulate a mid-run disk-floor crossing where URL 0 was retained=1 and URL 1 was recorded retained=0.
    with db:
        db.execute("UPDATE fetches SET retained=0, receipt_key=NULL WHERE url=?", [urls[1]])
    db.close()

    # report() computes retained per digest so formats.parquet marks every URL for the held digest retained=1.
    recovery.report(inputs["work"])
    formats = outcomes(inputs, "formats")
    letter_formats = [row for row in formats.values() if row["sha256"] == letter_sha]
    assert len(letter_formats) >= 2 and all(row["retained"] == 1 and row["receipt_key"] for row in letter_formats)

    # retain() also syncs the stale retained=0 sibling row in work.sqlite without re-fetching over the network.
    source = Source()
    res = recovery.retain(
        inputs["work"], raw_root=inputs["raw_root"], digests=[letter_sha], stop_floor=0, transport=source, sleep=lambda s: None
    )
    assert res["wanted"] == 0 and source.requests == []
    db = recovery.connect(inputs["work"])
    assert [row[0] for row in db.execute("SELECT retained FROM fetches WHERE sha256=?", [letter_sha])] == [1] * len(urls)
    db.close()


def test_head_tail_capped_and_page_error_pdfs_are_partial_text_not_usable_text(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # 1. Default head=6/tail=4 cap on a 12-page scanned PDF skips middle pages 7 & 8 -> partial_text, NOT usable_text.
    twelve_pages = scanned_pdf(*[f"Scanned page {number}" for number in range(1, 13)])
    backend = Typist()
    capped = recovery.extract_bytes(twelve_pages, "pdf", recovery.ExtractSettings(ocr_head=6, ocr_tail=4), backend)
    assert backend.calls == 10
    assert capped.state == "partial_text"
    assert capped.cause == "pages_outside_recognition_bound"
    assert capped.count("ocr") == 10 and capped.count("ocr_skipped") == 2
    assert capped.pages_extracted == 10 and capped.pages_total == 12

    # 2. A PDF with 1 readable native page and 1 failing page -> partial_text (page_errors), NOT usable_text.
    two_page = typed_pdf("Readable first page with ample text content for extraction.", "Second page triggers error.")
    from spicy_docs.extraction.api import NativeOrOcr
    from spicy_docs.extraction.model import ExtractionError

    original_extract = NativeOrOcr.extract

    def fail_page_two(self, page):
        if page.number == 2:
            raise ExtractionError("synthetic page error")
        return original_extract(self, page)

    monkeypatch.setattr(NativeOrOcr, "extract", fail_page_two)
    errored = recovery.extract_bytes(two_page, "pdf", recovery.ExtractSettings(ocr=False))
    monkeypatch.setattr(NativeOrOcr, "extract", original_extract)
    assert errored.state == "partial_text"
    assert errored.cause == "page_errors"
    assert errored.pages_extracted == 1 and errored.pages_total == 2

    # 3. End-to-end report() preserves partial_text across formats/positions/posts and gap_by_agency_and_cause.
    con = duckdb.connect()
    formats_type = "STRUCT(url VARCHAR, format VARCHAR, size BIGINT)[]"
    con.execute(
        f"""CREATE TABLE comments(comment_id VARCHAR, modify_date VARCHAR, text_extraction_status VARCHAR,
            attachments STRUCT(title VARCHAR, formats {formats_type}, attachment_id VARCHAR, restrict_reason VARCHAR,
                               restrict_reason_type VARCHAR, modify_date VARCHAR)[])"""
    )
    doc_url = f"{HOST}/X-2020-0099-0001/attachment_1.pdf"
    con.execute(
        "INSERT INTO comments VALUES (?, '2020-01-03T00:00:00Z', NULL, ?)",
        ["X-2020-0099-0001", [{"title": "Long scan", "formats": [{"url": doc_url, "format": "pdf", "size": len(twelve_pages)}], "attachment_id": "A1", "restrict_reason": None, "restrict_reason_type": None, "modify_date": "2020-01-02T00:00:00Z"}]],
    )
    comments_p = tmp_path / "comments.parquet"
    inv_p = tmp_path / "inventory.parquet"
    con.execute(f"COPY comments TO '{comments_p}' (FORMAT parquet)")
    con.execute(
        f"""COPY (
            SELECT 1 AS priority, 0::BIGINT AS row_no, 'X-2020-0099-0001' AS comment_id,
                   '2020-01-03T00:00:00Z' AS modify_date, 'X' AS agency_code, 'X-2020-0099' AS docket_id,
                   0::BIGINT AS slot, 0::BIGINT AS rendition, 'A1' AS attachment_id,
                   '2020-01-02T00:00:00Z' AS attachment_modified, 'pdf' AS fmt, {len(twelve_pages)}::BIGINT AS declared_size
        ) TO '{inv_p}' (FORMAT parquet)"""
    )
    raw = tmp_path / "raw"
    raw.mkdir()
    work = tmp_path / "work"
    recovery.build_inventory(work, inventory=inv_p, inventory_sha256=recovery.file_sha256(inv_p), comments=comments_p, comments_sha256=recovery.file_sha256(comments_p), raw_root=raw)
    recovery.fetch(work, raw_root=raw, transport=Source({doc_url: (200, twelve_pages)}), workers=1, batch=1, retain_floor=0, stop_floor=0, sleep=lambda _: None)
    # Persist the mocked partial_text object result directly to exercise report()'s SQL view and aggregations offline.
    sha = hashlib.sha256(twelve_pages).hexdigest()
    db = recovery.connect(work)
    with db:
        db.execute(
            "INSERT INTO objects VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            [sha, capped.state, capped.cause, capped.kind, len(twelve_pages), capped.pages_total,
             capped.count("native"), capped.count("ocr"), capped.count("ocr_skipped"), capped.count("error"),
             capped.chars, capped.extractor, None, 0.1, 1],
        )
    db.close()
    summary = recovery.report(work)
    for table in ("formats", "positions", "posts"):
        row = duckdb.sql(f"FROM '{work / (table + '.parquet')}'").fetchall()
        cols = [c[0] for c in duckdb.sql(f"DESCRIBE FROM '{work / (table + '.parquet')}'").fetchall()]
        rec = dict(zip(cols, row[0], strict=True))
        assert rec["outcome"] == "partial_text"
        if table == "formats":
            assert rec["cause"] == "pages_outside_recognition_bound"
            assert rec["pages_extracted"] == 10 and rec["pages_total"] == 12
    assert summary["gap_by_agency_and_cause"] == [
        {"agency_code": "X", "outcome": "partial_text", "cause": "pages_outside_recognition_bound", "formats": 1, "positions": 1, "posts": 1}
    ]

    # 4. Pre-PR legacy work.sqlite rows recorded as usable_text with skipped/failed pages are reclassified by report().
    for legacy_skipped, legacy_failed, expected_cause in ((3, 0, "pages_outside_recognition_bound"), (0, 2, "page_errors"), (3, 2, "page_errors")):
        db = recovery.connect(work)
        with db:
            db.execute(
                "UPDATE objects SET state='usable_text', cause=NULL, pages_ocr_skipped=?, pages_failed=? WHERE sha256=?",
                [legacy_skipped, legacy_failed, sha],
            )
        db.close()
        legacy_summary = recovery.report(work)
        row = duckdb.sql(f"FROM '{work / 'formats.parquet'}'").fetchall()
        cols = [c[0] for c in duckdb.sql(f"DESCRIBE FROM '{work / 'formats.parquet'}'").fetchall()]
        rec = dict(zip(cols, row[0], strict=True))
        assert rec["outcome"] == "partial_text"
        assert rec["cause"] == expected_cause
        assert legacy_summary["gap_by_agency_and_cause"] == [
            {"agency_code": "X", "outcome": "partial_text", "cause": expected_cause, "formats": 1, "positions": 1, "posts": 1}
        ]
