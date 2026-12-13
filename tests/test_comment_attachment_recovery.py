"""Attachment recovery: every listed format ends in exactly one outcome, and a retry repeats no finished work."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

import duckdb
import httpx
import pytest

from spicy_regs.pipelines import comment_attachment_recovery as recovery

pymupdf = pytest.importorskip("pymupdf")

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
    options = {"workers": 2, "batch": 4, "retain_floor": 0, "stop_floor": 0, "sleep": lambda seconds: None} | changes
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
    assert (mismatch["outcome"], mismatch["cause"], mismatch["size_check"]) == ("version_mismatch", "served_size_differs_from_declared", "differs")
    assert mismatch["retained"] == 1
    # An undeclared size cannot be checked; the bytes decide. An HTML page is not a PDF, and a broken package is unreadable.
    assert (formats[("5", 0, 0)]["outcome"], formats[("5", 0, 0)]["cause"]) == ("unreadable", "served_html_for_pdf")
    assert formats[("5", 1, 0)]["outcome"] == "unreadable" and formats[("5", 1, 0)]["size_check"] == "undeclared"

    assert sum(row["formats"] for row in summary["formats_by_outcome"]) == 9
    assert sum(row["positions"] for row in summary["positions_by_outcome"]) == 8
    assert sum(row["posts"] for row in summary["posts_by_outcome"]) == 4
    pages = duckdb.sql(f"SELECT sha256, page, method, text FROM '{inputs['work']}/text/*.parquet' ORDER BY 1, 2").fetchall()
    letter = [row for row in pages if row[0] == hashlib.sha256(LETTER).hexdigest()]
    assert [(page, method) for _, page, method, _ in letter] == [(1, "native"), (2, "native")]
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
    assert list((inputs["work"] / "spool").iterdir()) == []
    assert outcomes(inputs)[("2", 0, 0)]["outcome"] == "usable_text"
    receipts = [json.loads(path.read_bytes())["receipt"] for path in (inputs["raw_root"] / "acquisitions").rglob("*") if path.is_file()]
    captures = [receipt for receipt in receipts if receipt.get("event") == "capture"]
    assert captures and all(receipt["evidence_policy"] == "hash_only" and not receipt["body_retained"] for receipt in captures)
    assert {receipt["policy_decision_id"] for receipt in captures} == {recovery.DISK_FLOOR_DECISION}


def test_digest_only_files_can_be_kept_later_if_the_publisher_still_serves_the_same_bytes(inputs: dict) -> None:
    build(inputs)
    run(inputs, Source(), retain_floor=1 << 60)
    changed = dict(SERVED) | {f"{HOST}/X-2020-0001-0003/attachment_4.pdf": (200, SCAN + b"%appended")}
    source = Source(changed)
    wanted = [hashlib.sha256(body).hexdigest() for body in (LETTER, SCAN)]
    result = recovery.retain(inputs["work"], raw_root=inputs["raw_root"], digests=wanted, stop_floor=0, transport=source, sleep=lambda s: None)
    # Four URLs serve the letter; the scan now differs at the publisher and is not accepted as the same original.
    assert result == {"wanted": 5, "retained": 4, "changed_at_publisher": 1, "unavailable": 0, "stopped": None}
    stored = inputs["raw_root"] / "objects/sha256" / wanted[0][:2] / wanted[0]
    assert stored.read_bytes() == LETTER and not (stored.parent.parent / wanted[1][:2] / wanted[1]).exists()
    summary = recovery.report(inputs["work"])
    assert (summary["distinct_files"]["retained"], summary["distinct_files"]["digest_only"]) == (1, 3)
    # A second pass asks only for the file still not kept.
    again = recovery.retain(inputs["work"], raw_root=inputs["raw_root"], digests=wanted, stop_floor=0, transport=source, sleep=lambda s: None)
    assert (again["wanted"], again["retained"], again["changed_at_publisher"]) == (1, 0, 1)


def test_retrying_a_failed_digest_only_file_keeps_its_first_result(inputs: dict) -> None:
    build(inputs)
    run(inputs, Source(), retain_floor=1 << 60)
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
    assert duckdb.sql(f"SELECT count(*) - count(DISTINCT (sha256, page)) FROM '{text}/*.parquet'").fetchone()[0] == rows.num_rows
    summary = recovery.report(inputs["work"])
    assert summary["superseded_page_rows_removed"] == rows.num_rows
    assert duckdb.sql(f"SELECT count(*), count(DISTINCT (sha256, page)) FROM '{text}/*.parquet'").fetchone() == (rows.num_rows, rows.num_rows)
    assert pq.read_table(part).equals(rows) and recovery.report(inputs["work"])["superseded_page_rows_removed"] == 0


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
    assert result.state == "usable_text" and result.count("ocr_skipped") == 4

    # A typed page keeps its own text and never reaches the recognizer.
    backend = Typist()
    result = recovery.extract_bytes(LETTER, "pdf", recovery.ExtractSettings(), backend)
    assert backend.calls == 0 and [method for _, method, _ in result.pages] == ["native", "native"]

    assert recovery.extract_bytes(b"", "pdf").state == "valid_empty"
    # A sheet too large to render at full resolution is read from a coarse render, not dropped as a page error.
    sheet = pymupdf.open()
    poster = sheet.new_page(width=4000, height=4000)
    poster.insert_image(poster.rect, pixmap=pymupdf.open(stream=scanned_pdf("x"), filetype="pdf")[0].get_pixmap(dpi=20))
    backend = Typist()
    large = recovery.extract_bytes(sheet.tobytes(), "pdf", recovery.ExtractSettings(), backend)
    assert (large.state, [method for _, method, _ in large.pages], backend.calls) == ("usable_text", ["ocr"], 1)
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
