"""Tests for documents/comments PDF-text enrichment: URL selection, dedupe, status, and the in-catalog upsert.

Extraction runs against synthetic PDFs; the catalog upsert uses a local DuckDB.
"""

import json

import duckdb
import polars as pl

from tests.pdf_fixtures import make_pdf, make_textless_pdf

from spicy_regs.enrich_pdf import (
    _enrich_comment_agency_in_catalog,
    enrich_comments_with_pdf_text,
    enrich_documents_with_pdf_text,
    pdf_urls_for_comment,
    pdf_urls_for_document,
)
from spicy_regs.schemas import COMMENT
from spicy_regs.transforms.pdf_text import extract_pdf_text
from spicy_regs.sources import iceberg
from spicy_regs.sources.regulatory_catalog import processing_table


def test_pdf_urls_prefers_pdf_renditions() -> None:
    attachments = json.dumps(
        [
            {"url": "https://x/doc.htm", "format": "htm"},
            {"url": "https://x/doc.pdf", "format": "pdf"},
        ]
    )
    assert pdf_urls_for_document(attachments, None) == ["https://x/doc.pdf"]


def test_pdf_urls_falls_back_to_file_url() -> None:
    assert pdf_urls_for_document(None, "https://x/content.pdf") == ["https://x/content.pdf"]
    assert pdf_urls_for_document(None, "https://x/content.htm") == []


def test_pdf_urls_dedupes_and_handles_bad_json() -> None:
    assert pdf_urls_for_document("not json", "https://x/a.pdf") == ["https://x/a.pdf"]
    dup = json.dumps([{"url": "https://x/a.pdf", "format": "pdf"}, {"url": "https://x/a.pdf", "format": "pdf"}])
    assert pdf_urls_for_document(dup, None) == ["https://x/a.pdf"]


def _docs_frame() -> pl.DataFrame:
    """The three-document fixture frame: one good PDF, one textless PDF, and one with no rendition."""
    return pl.DataFrame(
        {
            "document_id": ["D-pdf", "D-scan", "D-none"],
            "attachments_json": [
                json.dumps([{"url": "https://x/good.pdf", "format": "pdf"}]),
                json.dumps([{"url": "https://x/scan.pdf", "format": "pdf"}]),
                None,
            ],
            "file_url": ["https://x/good.pdf", "https://x/scan.pdf", None],
            "text_content": [None, None, None],
            "text_extraction_status": [None, None, None],
        },
        schema={
            "document_id": pl.Utf8,
            "attachments_json": pl.Utf8,
            "file_url": pl.Utf8,
            "text_content": pl.Utf8,
            "text_extraction_status": pl.Utf8,
        },
    )


def test_enrich_fills_text_and_status() -> None:
    pdfs = {
        "https://x/good.pdf": make_pdf(["Important regulatory comment"]),
        "https://x/scan.pdf": make_textless_pdf(),
    }
    enriched, stats = enrich_documents_with_pdf_text(
        _docs_frame(),
        fetch=lambda url: pdfs.get(url),
        max_workers=2,
    )

    by_id = {r["document_id"]: r for r in enriched.iter_rows(named=True)}
    assert by_id["D-pdf"]["text_extraction_status"] == "ok"
    assert "Important regulatory comment" in by_id["D-pdf"]["text_content"]
    assert by_id["D-scan"]["text_extraction_status"] == "empty"
    assert by_id["D-scan"]["text_content"] is None
    # No PDF rendition → never selected, stays untouched.
    assert by_id["D-none"]["text_extraction_status"] is None

    assert stats == {"selected": 2, "ok": 1, "empty": 1, "encrypted": 0, "error": 0}


def test_enrich_records_error_when_fetch_fails() -> None:
    enriched, stats = enrich_documents_with_pdf_text(
        _docs_frame().head(1),
        fetch=lambda url: None,  # download always fails
    )
    row = enriched.row(0, named=True)
    assert row["text_extraction_status"] == "error"
    assert stats["error"] == 1


def test_enrich_skips_already_processed_unless_overwrite() -> None:
    df = _docs_frame().with_columns(
        text_extraction_status=pl.Series(["ok", None, None]),
        text_content=pl.Series(["existing text", None, None]),
    )
    calls: list[str] = []

    def fetch(url: str) -> bytes:
        calls.append(url)
        return make_pdf(["new text"])

    enriched, stats = enrich_documents_with_pdf_text(df, fetch=fetch)
    # D-pdf already has a status, so only D-scan is fetched.
    assert "https://x/good.pdf" not in calls
    assert enriched.row(0, named=True)["text_content"] == "existing text"
    assert stats["selected"] == 1


def test_enrich_overwrite_reprocesses() -> None:
    df = _docs_frame().with_columns(
        text_extraction_status=pl.Series(["ok", "ok", None]),
        text_content=pl.Series(["old", "old", None]),
    )
    enriched, stats = enrich_documents_with_pdf_text(
        df,
        fetch=lambda url: make_pdf(["fresh text"]),
        overwrite=True,
    )
    assert stats["selected"] == 2
    assert enriched.row(0, named=True)["text_content"] == "fresh text"


def test_enrich_respects_limit() -> None:
    _, stats = enrich_documents_with_pdf_text(
        _docs_frame(),
        fetch=lambda url: make_pdf(["t"]),
        limit=1,
    )
    assert stats["selected"] == 1


# --- Comment attachments (nested formats shape) ---------------------------


def test_comment_pdf_urls_reads_nested_formats() -> None:
    # Comment attachments nest renditions under each attachment's "formats".
    attachments = json.dumps(
        [
            {
                "title": "Exhibit A",
                "formats": [
                    {"url": "https://x/a.htm", "format": "htm"},
                    {"url": "https://x/a.pdf", "format": "pdf"},
                ],
            },
            {"title": "Exhibit B", "formats": [{"url": "https://x/b.pdf", "format": "pdf"}]},
        ]
    )
    assert pdf_urls_for_comment(attachments) == ["https://x/a.pdf", "https://x/b.pdf"]


def test_comment_pdf_urls_none_and_bad_json() -> None:
    assert pdf_urls_for_comment(None) == []
    assert pdf_urls_for_comment("not json") == []
    assert pdf_urls_for_comment(json.dumps([{"title": "no formats"}])) == []


def _comments_frame() -> pl.DataFrame:
    """The two-comment fixture frame: one with a PDF attachment and one without."""
    return pl.DataFrame(
        {
            "comment_id": ["C-pdf", "C-plain"],
            "attachments_json": [
                json.dumps([{"title": "Letter", "formats": [{"url": "https://x/c.pdf", "format": "pdf"}]}]),
                None,
            ],
            "text_content": [None, None],
            "text_extraction_status": [None, None],
        },
        schema={
            "comment_id": pl.Utf8,
            "attachments_json": pl.Utf8,
            "text_content": pl.Utf8,
            "text_extraction_status": pl.Utf8,
        },
    )


def test_enrich_comments_fills_attachment_text() -> None:
    enriched, stats = enrich_comments_with_pdf_text(
        _comments_frame(),
        fetch=lambda url: make_pdf(["Comment attachment body"]),
    )
    by_id = {r["comment_id"]: r for r in enriched.iter_rows(named=True)}
    assert by_id["C-pdf"]["text_extraction_status"] == "ok"
    assert "Comment attachment body" in by_id["C-pdf"]["text_content"]
    # Comment with no attachment is never selected.
    assert by_id["C-plain"]["text_extraction_status"] is None
    assert stats == {"selected": 1, "ok": 1, "empty": 0, "encrypted": 0, "error": 0}


def _pdf_attach(url: str) -> str:
    """Serialize one PDF attachment in the comment attachments' nested ``formats`` shape."""
    return json.dumps([{"title": "Letter", "formats": [{"url": url, "format": "pdf"}]}])


def _seed_catalog(con, rows: list[dict]) -> None:
    """Insert comment rows into the local catalog table (all COMMENT columns)."""
    iceberg._ensure_table(con, COMMENT)
    frame = pl.DataFrame([{**{c: None for c in COMMENT.schema}, **r} for r in rows], schema=COMMENT.schema)
    con.register("_seed_src", frame.to_arrow())
    iceberg.replace_rows(con, COMMENT, "_seed_src")
    con.unregister("_seed_src")


def test_catalog_pdf_enrich_upserts_extracted_text_in_place() -> None:
    # Local DuckDB standing in for the attached R2 catalog (same alias the
    # connector uses), so the DELETE+INSERT upsert runs without network.
    con = duckdb.connect()
    con.execute(f"ATTACH ':memory:' AS {iceberg._CATALOG_ALIAS};")
    try:
        _seed_catalog(
            con,
            [
                {
                    "comment_id": "ACF-1",
                    "docket_id": "ACF-2025-0001",
                    "agency_code": "ACF",
                    "attachments_json": _pdf_attach("https://x/c1.pdf"),
                    "comment": "See attached file(s)",
                },
                # attachment but the download fails → status recorded (error), text stays NULL
                {
                    "comment_id": "ACF-2",
                    "docket_id": "ACF-2025-0001",
                    "agency_code": "ACF",
                    "attachments_json": _pdf_attach("https://x/c2.pdf"),
                },
                # no attachment → never a candidate
                {"comment_id": "ACF-3", "docket_id": "ACF-2025-0001", "agency_code": "ACF", "attachments_json": None},
            ],
        )

        # Deterministic by URL (extraction runs on a thread pool): c1 downloads,
        # c2 is missing from the map → fetch returns None → error status.
        pdfs = {"https://x/c1.pdf": make_pdf(["Comment attachment body"])}
        stats = _enrich_comment_agency_in_catalog(con, COMMENT, "ACF", fetch=lambda url: pdfs.get(url))
        assert stats["selected"] == 2  # two attachment-bearing, no status
        assert stats["ok"] == 1
        assert stats["error"] == 1

        out = dict(
            con.execute(
                f"SELECT comment_id, text_content FROM {processing_table(con, COMMENT)} ORDER BY comment_id"
            ).fetchall()
        )
        assert out["ACF-1"] is not None and "Comment attachment body" in out["ACF-1"]
        assert out["ACF-2"] is None  # download failed → text stays NULL (status marks it attempted)
        assert out["ACF-3"] is None  # non-candidate untouched

        # Other columns preserved, no duplication.
        row = con.execute(
            f"SELECT comment, text_extraction_status FROM {processing_table(con, COMMENT)} WHERE comment_id = 'ACF-1'"
        ).fetchall()
        assert len(row) == 1
        assert row[0] == ("See attached file(s)", "ok")
        count = con.execute(f"SELECT count(*) FROM {processing_table(con, COMMENT)}").fetchone()
        assert count is not None and count[0] == 3

        # Idempotent: every attachment row now carries a status, so nothing is re-selected.
        again = _enrich_comment_agency_in_catalog(con, COMMENT, "ACF", fetch=lambda url: pdfs.get(url))
        assert again == {"selected": 0, "ok": 0, "empty": 0, "encrypted": 0, "error": 0}
    finally:
        con.close()


def test_enrich_fetches_each_url_once_and_extracts_each_pdf_once() -> None:
    """Two rows sharing a URL cost one fetch; two URLs with the same bytes cost one extraction."""
    shared = make_pdf(["Shared notice"])
    frame = pl.DataFrame(
        {
            "document_id": ["D-1", "D-2", "D-3"],
            "attachments_json": [
                json.dumps([{"url": "https://x/a.pdf", "format": "pdf"}]),
                json.dumps([{"url": "https://x/a.pdf", "format": "pdf"}]),
                json.dumps([{"url": "https://x/b.pdf", "format": "pdf"}]),
            ],
            "file_url": [None, None, None],
            "text_content": [None, None, None],
            "text_extraction_status": [None, None, None],
        },
        schema=_docs_frame().schema,
    )
    fetches: list[str] = []
    extractions: list[bytes] = []

    def fetch(url: str) -> bytes:
        fetches.append(url)
        return shared

    def extract(data: bytes):
        extractions.append(data)
        return extract_pdf_text(data)

    # One worker so the digest cache is consulted in sequence, not raced.
    enriched, stats = enrich_documents_with_pdf_text(frame, fetch=fetch, extract=extract, max_workers=1)

    assert sorted(fetches) == ["https://x/a.pdf", "https://x/b.pdf"]
    assert len(extractions) == 1
    assert all(r["text_extraction_status"] == "ok" for r in enriched.iter_rows(named=True))
    assert stats == {"selected": 3, "ok": 3, "empty": 0, "encrypted": 0, "error": 0}


def test_replace_derived_reprocesses_mirrulations_rows_and_keeps_fast_ocr_metadata() -> None:
    """``replace_derived=True`` overrides Mirrulations 'derived' and object-shaped provenance rows."""
    from dataclasses import dataclass

    import pytest

    from spicy_regs.transforms.pdf_text import PdfTextStatus

    @dataclass(frozen=True)
    class _FastOcrResult:
        status: PdfTextStatus
        text: str
        page_count: int
        error: str | None = None
        engine_name: str = "fast-ocr"
        engine_backend: str = "apple-vision"
        engine_version: str = "0.9.1"

    frame = pl.DataFrame(
        {
            "comment_id": ["C-derived", "C-obj", "C-done"],
            "attachments_json": [
                _pdf_attach("https://x/d1.pdf"),
                _pdf_attach("https://x/d2.pdf"),
                _pdf_attach("https://x/d3.pdf"),
            ],
            "text_content": ["old pypdf", "old mirrulations", "already fast-ocr"],
            "text_extraction_status": ["derived", "ok", "ok"],
            "pdf_extraction_results_json": [
                json.dumps([{"url": "https://x/d1.pdf", "status": "derived"}]),
                json.dumps({"source": "mirrulations", "extractor": "pdfminer"}),
                json.dumps([{"url": "https://x/d3.pdf", "status": "ok", "engine_name": "fast-ocr"}]),
            ],
        },
        schema={
            "comment_id": pl.Utf8,
            "attachments_json": pl.Utf8,
            "text_content": pl.Utf8,
            "text_extraction_status": pl.Utf8,
            "pdf_extraction_results_json": pl.Utf8,
        },
    )

    # Default (replace_derived=False) leaves derived & object-shaped rows untouched.
    _, stats_default = enrich_comments_with_pdf_text(
        frame,
        fetch=lambda url: make_pdf(["fast-ocr text"]),
        extract=lambda data: _FastOcrResult(PdfTextStatus.OK, "fast-ocr text", 1),
    )
    assert stats_default["selected"] == 0

    # With replace_derived=True, BOTH derived and object-shaped rows are replaced; C-done stays untouched.
    enriched, stats_replace = enrich_comments_with_pdf_text(
        frame,
        fetch=lambda url: make_pdf(["fast-ocr text"]),
        extract=lambda data: _FastOcrResult(PdfTextStatus.OK, "fast-ocr text", 1),
        replace_derived=True,
    )
    assert stats_replace["selected"] == 2
    by_id = {r["comment_id"]: r for r in enriched.iter_rows(named=True)}
    assert by_id["C-derived"]["text_content"] == "fast-ocr text"
    assert by_id["C-derived"]["text_extraction_status"] == "ok"
    assert json.loads(by_id["C-derived"]["pdf_extraction_results_json"])[0]["engine_name"] == "fast-ocr"
    assert by_id["C-obj"]["text_content"] == "fast-ocr text"
    assert by_id["C-done"]["text_content"] == "already fast-ocr"

    # Idempotent second pass: list-shaped provenance + status "ok" is not re-selected.
    _, stats_again = enrich_comments_with_pdf_text(
        enriched,
        fetch=lambda url: make_pdf(["unused"]),
        extract=lambda data: _FastOcrResult(PdfTextStatus.OK, "unused", 1),
        replace_derived=True,
    )
    assert stats_again["selected"] == 0

    # Negative control: refuse extractor declaring a derived engine name on replace_derived=True.
    @dataclass(frozen=True)
    class _BadDerivedResult:
        status: PdfTextStatus = PdfTextStatus.OK
        text: str = "pypdf text"
        page_count: int = 1
        error: str | None = None
        engine_name: str = "pdfminer"

    with pytest.raises(ValueError, match="Refusing to promote derived engine"):
        enrich_comments_with_pdf_text(
            frame.head(1),
            fetch=lambda url: make_pdf(["x"]),
            extract=lambda data: _BadDerivedResult(),
            replace_derived=True,
        )


def test_catalog_replace_derived_updates_derived_rows() -> None:
    from dataclasses import dataclass

    from spicy_regs.transforms.pdf_text import PdfTextStatus

    @dataclass(frozen=True)
    class _FastOcrResult:
        status: PdfTextStatus = PdfTextStatus.OK
        text: str = "Fresh OCR text"
        page_count: int = 1
        error: str | None = None
        engine_name: str = "fast-ocr"
        engine_backend: str = "apple-vision"
        engine_version: str = "0.9.1"

    con = duckdb.connect()
    con.execute(f"ATTACH ':memory:' AS {iceberg._CATALOG_ALIAS};")
    try:
        _seed_catalog(
            con,
            [
                {
                    "comment_id": "ACF-D1",
                    "docket_id": "ACF-2025-0001",
                    "agency_code": "ACF",
                    "attachments_json": _pdf_attach("https://x/d1.pdf"),
                    "text_content": "old pypdf",
                    "text_extraction_status": "derived",
                },
            ],
        )
        skipped = _enrich_comment_agency_in_catalog(
            con, COMMENT, "ACF", fetch=lambda url: make_pdf(["Fresh OCR text"])
        )
        assert skipped["selected"] == 0

        updated = _enrich_comment_agency_in_catalog(
            con,
            COMMENT,
            "ACF",
            fetch=lambda url: make_pdf(["Fresh OCR text"]),
            extract=lambda _: _FastOcrResult(),
            replace_derived=True,
        )
        assert updated["selected"] == 1
        assert updated["ok"] == 1
        row = con.execute(
            f"SELECT text_content, text_extraction_status FROM {processing_table(con, COMMENT)} WHERE comment_id = 'ACF-D1'"
        ).fetchone()
        assert row is not None
        assert "Fresh OCR text" in row[0]
        assert row[1] == "ok"
    finally:
        con.close()


def test_replace_derived_refuses_default_pypdf_and_cli_flag(monkeypatch) -> None:
    import sys

    import pytest

    from spicy_regs import enrich_pdf

    frame = pl.DataFrame(
        {
            "comment_id": ["C-derived"],
            "attachments_json": [_pdf_attach("https://x/d1.pdf")],
            "text_content": ["old pypdf"],
            "text_extraction_status": ["derived"],
            "pdf_extraction_results_json": [json.dumps([{"url": "https://x/d1.pdf", "status": "derived"}])],
        }
    )
    called = False

    def _no_fetch(url: str) -> bytes:
        nonlocal called
        called = True
        return make_pdf(["should never fetch"])

    with pytest.raises(ValueError, match="Refusing to run default extract_pdf_text"):
        enrich_pdf.enrich_comments_with_pdf_text(frame, fetch=_no_fetch, replace_derived=True)
    assert called is False

    con = duckdb.connect()
    con.execute(f"ATTACH ':memory:' AS {iceberg._CATALOG_ALIAS};")
    try:
        _seed_catalog(
            con,
            [
                {
                    "comment_id": "ACF-D2",
                    "docket_id": "ACF-2025-0001",
                    "agency_code": "ACF",
                    "attachments_json": _pdf_attach("https://x/d2.pdf"),
                    "text_extraction_status": "derived",
                }
            ],
        )
        with pytest.raises(ValueError, match="Refusing to run default extract_pdf_text"):
            _enrich_comment_agency_in_catalog(con, COMMENT, "ACF", fetch=_no_fetch, replace_derived=True)
        assert called is False
    finally:
        con.close()

    monkeypatch.setattr(sys, "argv", ["enrich_pdf", "--target", "comments", "--replace-derived"])
    with pytest.raises(SystemExit) as exc:
        enrich_pdf.main()
    assert exc.value.code != 0


