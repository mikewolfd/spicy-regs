"""Offline tests for ``attachment-ocr.v1`` content-hash dedup, magic-byte/withheld guards, and accounting."""

from __future__ import annotations

import json
from dataclasses import dataclass

import pyarrow.parquet as pq
import pytest

from spicy_regs.transforms.attachment_ocr import (
    ATTACHMENT_OCR_BLOBS_SCHEMA,
    ATTACHMENT_OCR_LINKS_SCHEMA,
    COMMENT_ATTACHMENT_PASSAGES_V2_SCHEMA,
    DOCKET_OCR_ACCOUNTING_SCHEMA,
    PASSAGE_MAX_CHARS,
    AttachmentFetchResult,
    build_attachment_ocr_artifacts,
)
from spicy_regs.transforms.pdf_text import PdfTextStatus


@dataclass(frozen=True)
class _FakePage:
    page_number: int
    status: str
    text: str
    confidence: float = 0.99


@dataclass(frozen=True)
class _FakeFastOcrResult:
    status: PdfTextStatus
    text: str
    page_count: int
    pages: tuple[_FakePage, ...]
    error: str | None = None
    engine_name: str = "fast-ocr"
    engine_backend: str = "apple-vision"
    engine_version: str = "0.9.1"
    settings_digest: str = "sha256:" + "d" * 64


def test_attachment_ocr_dedup_withheld_magic_byte_size_sentinel_and_accounting(tmp_path) -> None:
    shared_pdf = b"%PDF-1.7\nShared hospital legal brief bytes"
    partial_pdf = b"%PDF-1.7\nSecond page unreadable bytes"
    html_403 = b"<!DOCTYPE html><html>403 Forbidden</html>"
    long_page = "Regulatory statutory analysis word " * 120  # > 2,400 chars -> multi-chunk!

    fetched_urls: list[str] = []
    ocr_calls: list[bytes] = []

    def fetch(url: str):
        fetched_urls.append(url)
        if url.endswith("shared1.pdf") or url.endswith("shared2.pdf"):
            return AttachmentFetchResult(body=shared_pdf, http_status=200)
        if url.endswith("partial.pdf"):
            return AttachmentFetchResult(body=partial_pdf, http_status=200)
        if url.endswith("interstitial.pdf"):
            return AttachmentFetchResult(body=html_403, http_status=200)
        if url.endswith("blocked.pdf"):
            return AttachmentFetchResult(body=None, http_status=403)
        return AttachmentFetchResult(body=None, http_status=404)

    def extract(data: bytes):
        ocr_calls.append(data)
        if data == shared_pdf:
            return _FakeFastOcrResult(
                status=PdfTextStatus.OK,
                text=long_page + "\n\nPage two summary.",
                page_count=2,
                pages=(
                    _FakePage(1, "ok", long_page, 0.98),
                    _FakePage(2, "ok", "Page two summary.", 0.97),
                ),
            )
        # Fail-closed partial page failure: page 2 unreadable!
        return _FakeFastOcrResult(
            status=PdfTextStatus.ERROR,
            text="",
            page_count=2,
            pages=(
                _FakePage(1, "ok", "Page one readable", 0.95),
                _FakePage(2, "unreadable", "", 0.0),
            ),
            error="page 2 unreadable",
        )

    rows = [
        # Two comments sharing identical PDF bytes across distinct URLs -> OCR invoked ONCE!
        {
            "comment_id": "CMS-1",
            "modify_date": "2024-06-01",
            "docket_id": "CMS-2024-0131",
            "agency_code": "CMS",
            "attachment_index": 0,
            "formats": [{"url": "https://downloads.regulations.gov/shared1.pdf", "format": "pdf", "size": -1}],
        },
        {
            "comment_id": "CMS-2",
            "modify_date": "2024-06-01",
            "docket_id": "CMS-2024-0131",
            "agency_code": "CMS",
            "attachment_index": 0,
            "formats": [{"url": "https://downloads.regulations.gov/shared2.pdf", "format": "pdf", "size": 1234}],
        },
        # Partial-page failure -> unreadable bucket, zero passages emitted.
        {
            "comment_id": "CMS-3",
            "modify_date": "2024-06-01",
            "docket_id": "CMS-2024-0131",
            "agency_code": "CMS",
            "attachment_index": 0,
            "formats": [{"url": "https://downloads.regulations.gov/partial.pdf", "format": "pdf", "size": 500}],
        },
        # HTML interstitial disguised as 200 -> magic_byte_mismatch, NEVER sent to OCR!
        {
            "comment_id": "CMS-4",
            "modify_date": "2024-06-01",
            "docket_id": "CMS-2024-0131",
            "agency_code": "CMS",
            "attachment_index": 0,
            "formats": [{"url": "https://downloads.regulations.gov/interstitial.pdf", "format": "pdf", "size": 40}],
        },
        # HTTP 403 -> unreadable (http_403).
        {
            "comment_id": "CMS-5",
            "modify_date": "2024-06-01",
            "docket_id": "CMS-2024-0131",
            "agency_code": "CMS",
            "attachment_index": 0,
            "formats": [{"url": "https://downloads.regulations.gov/blocked.pdf", "format": "pdf", "size": 40}],
        },
        # Non-PDF attachment -> excluded from pdf_attachments count.
        {
            "comment_id": "CMS-6",
            "modify_date": "2024-06-01",
            "docket_id": "CMS-2024-0131",
            "agency_code": "CMS",
            "attachment_index": 0,
            "formats": [{"url": "https://downloads.regulations.gov/note.docx", "format": "docx", "size": 100}],
        },
        # Restricted row (EPA-style) -> withheld with ZERO HTTP fetch!
        {
            "comment_id": "EPA-1",
            "modify_date": "2024-06-01",
            "docket_id": "EPA-HQ-OAR-2022-0829",
            "agency_code": "EPA",
            "attachment_index": 0,
            "restrict_reason": "PII",
            "restrict_reason_type": "RESTRICTED",
            "formats": [],
        },
    ]

    result = build_attachment_ocr_artifacts(rows, extract=extract, fetch=fetch, output_dir=tmp_path / "ocr")

    # Content-hash dedup: shared1 + shared2 extracted once, partial extracted once; interstitial NEVER sent to OCR!
    assert len(ocr_calls) == 2
    assert set(ocr_calls) == {shared_pdf, partial_pdf}
    # Zero HTTP fetch for EPA-1 withheld restricted row!
    assert len(fetched_urls) == 5

    # -1 sentinel normalized to NULL with had_negative_size_sentinel=True.
    link_by_cid = {link["comment_id"]: link for link in result.links}
    assert link_by_cid["CMS-1"]["reported_size_bytes"] is None
    assert link_by_cid["CMS-1"]["had_negative_size_sentinel"] is True
    assert link_by_cid["CMS-2"]["reported_size_bytes"] == 1234
    assert link_by_cid["CMS-2"]["had_negative_size_sentinel"] is False
    assert link_by_cid["CMS-3"]["survival_bucket"] == "unreadable"
    assert link_by_cid["CMS-4"]["ocr_reason"] == "magic_byte_mismatch"
    assert link_by_cid["CMS-5"]["ocr_reason"] == "http_403"
    assert link_by_cid["EPA-1"]["survival_bucket"] == "withheld"
    assert link_by_cid["EPA-1"]["official_attachment_url"] is None

    # Passages emitted ONLY for indexed PDFs, page_number >= 1 NOT NULL, text <= 2,400 chars.
    assert result.passages
    assert all(p["comment_id"] in {"CMS-1", "CMS-2"} for p in result.passages)
    assert all(p["page_number"] >= 1 for p in result.passages)
    assert all(len(p["text"]) <= PASSAGE_MAX_CHARS for p in result.passages)
    assert any(p["page_number"] == 2 for p in result.passages)

    # Exact survival conservation on both dockets.
    acc = {a["docket_id"]: a for a in result.accounting}
    cms = acc["CMS-2024-0131"]
    assert cms["total_attachments"] == 6
    assert cms["non_pdf_attachments"] == 1
    assert cms["pdf_attachments"] == 5
    assert cms["indexed_count"] == 2
    assert cms["unreadable_count"] == 3
    assert cms["withheld_count"] == 0
    assert cms["indexed_count"] + cms["unreadable_count"] + cms["withheld_count"] == cms["pdf_attachments"]
    assert json.loads(cms["unreadable_breakdown_json"]) == {
        "corrupt_pdf": 1,
        "http_403": 1,
        "magic_byte_mismatch": 1,
    }
    epa = acc["EPA-HQ-OAR-2022-0829"]
    assert epa["pdf_attachments"] == 1
    assert epa["withheld_count"] == 1
    assert epa["indexed_count"] + epa["unreadable_count"] + epa["withheld_count"] == epa["pdf_attachments"]

    # Parquet schemas match frozen contract.
    assert pq.read_table(result.blobs_path).schema.equals(ATTACHMENT_OCR_BLOBS_SCHEMA)
    assert pq.read_table(result.links_path).schema.equals(ATTACHMENT_OCR_LINKS_SCHEMA)
    assert pq.read_table(result.passages_path).schema.equals(COMMENT_ATTACHMENT_PASSAGES_V2_SCHEMA)
    assert pq.read_table(result.accounting_path).schema.equals(DOCKET_OCR_ACCOUNTING_SCHEMA)


def test_attachment_ocr_refuses_derived_pypdf_engine() -> None:
    @dataclass(frozen=True)
    class _DerivedResult:
        status: PdfTextStatus = PdfTextStatus.OK
        text: str = "mirrulations pypdf text"
        page_count: int = 1
        error: str | None = None
        engine_name: str = "pypdf"

    rows = [
        {
            "comment_id": "C-1",
            "docket_id": "D-1",
            "agency_code": "EPA",
            "attachment_index": 0,
            "formats": [{"url": "https://x/a.pdf", "format": "pdf", "size": 100}],
        }
    ]
    with pytest.raises(ValueError, match="Refusing to promote derived engine"):
        build_attachment_ocr_artifacts(
            rows,
            extract=lambda _: _DerivedResult(),
            fetch=lambda _: b"%PDF-1.7\nbody",
        )


def test_attachment_ocr_refuses_default_pypdf_extractor() -> None:
    from spicy_regs.transforms.pdf_text import extract_pdf_text

    with pytest.raises(ValueError, match="Refusing to run default extract_pdf_text"):
        build_attachment_ocr_artifacts([], extract=extract_pdf_text, fetch=lambda _: None)


def test_attachment_ocr_sdskp_focr_shape_and_multi_agency_null_dockets() -> None:
    """Matches ``FastOcrPdfResult`` / ``FastOcrPageSpan`` field names and separates null dockets by agency."""

    @dataclass(frozen=True)
    class _FocrSpan:
        page_number: int
        text: str
        text_extraction_status: str
        source_sha256: str
        engine_version: str
        backend_used: str | None = None

    @dataclass(frozen=True)
    class _FocrResult:
        source_sha256: str
        status: str
        page_count: int
        pages: tuple[_FocrSpan, ...]
        text: str
        engine_version: str
        error: str | None = None
        withheld_reason: str | None = None
        encrypted: bool = False

    blobs_by_url = {
        "https://x/ovis.pdf": b"%PDF-1.7\novis",
        "https://x/partial_span.pdf": b"%PDF-1.7\npartial",
        "https://x/withheld.pdf": b"%PDF-1.7\nwithheld",
        "https://x/enc.pdf": b"%PDF-1.7\nenc",
    }

    def extract(data: bytes):
        if data.endswith(b"ovis"):
            return _FocrResult(
                source_sha256="sha256:" + "1" * 64,
                status="ok",
                page_count=1,
                pages=(_FocrSpan(1, "Ovis extracted page text", "ok", "sha256:" + "1" * 64, "fast-ocr/0.9.1", "ovis"),),
                text="Ovis extracted page text",
                engine_version="fast-ocr/0.9.1",
            )
        if data.endswith(b"partial"):
            return _FocrResult(
                source_sha256="sha256:" + "2" * 64,
                status="ok",
                page_count=2,
                pages=(
                    _FocrSpan(1, "Page 1 ok", "ok", "sha256:" + "2" * 64, "fast-ocr/0.9.1", "apple-vision"),
                    _FocrSpan(2, "", "unreadable", "sha256:" + "2" * 64, "fast-ocr/0.9.1", "apple-vision"),
                ),
                text="",
                engine_version="fast-ocr/0.9.1",
            )
        if data.endswith(b"withheld"):
            return _FocrResult(
                source_sha256="sha256:" + "3" * 64,
                status="withheld",
                page_count=0,
                pages=(),
                text="",
                engine_version="fast-ocr/0.9.1",
                withheld_reason="restricted_source",
            )
        return _FocrResult(
            source_sha256="sha256:" + "4" * 64,
            status="unreadable",
            page_count=0,
            pages=(),
            text="",
            engine_version="fast-ocr/0.9.1-ovis",
            encrypted=True,
        )

    rows = [
        # EPA null-docket row
        {
            "comment_id": "E-1",
            "docket_id": None,
            "agency_code": "EPA",
            "attachment_index": 0,
            "formats": [{"url": "https://x/ovis.pdf", "format": "pdf", "size": 10}],
        },
        # CMS null-docket rows (must NOT merge with EPA null-docket!)
        {
            "comment_id": "C-1",
            "docket_id": None,
            "agency_code": "CMS",
            "attachment_index": 0,
            "formats": [{"url": "https://x/partial_span.pdf", "format": "pdf", "size": 10}],
        },
        {
            "comment_id": "C-2",
            "docket_id": None,
            "agency_code": "CMS",
            "attachment_index": 0,
            "formats": [{"url": "https://x/withheld.pdf", "format": "pdf", "size": 10}],
        },
        {
            "comment_id": "C-3",
            "docket_id": None,
            "agency_code": "CMS",
            "attachment_index": 0,
            "formats": [{"url": "https://x/enc.pdf", "format": "pdf", "size": 10}],
        },
    ]

    result = build_attachment_ocr_artifacts(rows, extract=extract, fetch=lambda u: blobs_by_url[u])
    by_cid = {link["comment_id"]: link for link in result.links}
    assert by_cid["E-1"]["survival_bucket"] == "indexed"
    assert by_cid["C-1"]["survival_bucket"] == "unreadable"
    assert by_cid["C-1"]["ocr_reason"] == "corrupt_pdf"
    assert by_cid["C-2"]["survival_bucket"] == "withheld"
    assert by_cid["C-2"]["ocr_reason"] == "withheld_restricted"
    assert by_cid["C-3"]["survival_bucket"] == "unreadable"
    assert by_cid["C-3"]["ocr_reason"] == "encrypted"

    by_sha = {b["content_sha256"]: b for b in result.blobs}
    e1_blob = by_sha[by_cid["E-1"]["content_sha256"]]
    c3_blob = by_sha[by_cid["C-3"]["content_sha256"]]
    assert e1_blob["engine_backend"] == "ovis"
    assert c3_blob["engine_backend"] == "ovis"

    # Separate accounting rows for (CMS, None) and (EPA, None).
    acc_by_agency = {a["agency_code"]: a for a in result.accounting}
    assert set(acc_by_agency) == {"CMS", "EPA"}
    assert acc_by_agency["EPA"]["pdf_attachments"] == 1
    assert acc_by_agency["EPA"]["indexed_count"] == 1
    assert acc_by_agency["CMS"]["pdf_attachments"] == 3
    assert acc_by_agency["CMS"]["unreadable_count"] == 2
    assert acc_by_agency["CMS"]["withheld_count"] == 1

