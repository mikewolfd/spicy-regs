"""Build ``attachment-ocr.v1`` content-hash-deduped ``fast-ocr`` artifacts and survival accounting.

Compatible with any duck-typed ``sdskp-focr`` ``FastOcrPdfAdapter.extract_pdf`` callable
returning page-numbered ``FastOcrPdfResult`` / ``FastOcrPageSpan`` spans (whereas
``as_enrich_pdf_extractor()`` returns flat ``EnrichPdfTextResult`` for ``enrich_pdf.py``).
Never promotes Mirrulations ``pypdf`` / ``pdfminer`` ``"derived"`` output as production OCR,
checks ``%PDF-`` magic bytes before invoking OCR, classifies restricted / empty-format rows
as ``withheld`` with zero HTTP calls, normalizes ``-1`` attachment byte sizes to ``NULL``
(recording ``had_negative_size_sentinel``), fails closed on partial-page failures, and
enforces exact survival accounting:

    indexed_count + unreadable_count + withheld_count == pdf_attachments
"""

from __future__ import annotations

import hashlib
import json
from collections import Counter, defaultdict
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, cast
from urllib.parse import unquote, urlsplit

import pyarrow as pa

from spicy_regs.enrich_pdf import (
    assert_not_default_pypdf_extractor,
    assert_not_derived_result,
    fetch_pdf_bytes,
)
from spicy_regs.parquet_layout import BufferedParquetWriter
from spicy_regs.transforms.rules_hygiene import normalize_attachment_size

#: Maximum PDF body size permitted for attachment OCR (100 MiB).
MAX_PDF_BYTES = 100 * 1024 * 1024
PDF_MAGIC = b"%PDF-"
PASSAGE_MAX_CHARS = 2_400

SURVIVAL_BUCKETS = ("indexed", "unreadable", "withheld")
OCR_REASONS = (
    "ok",
    "empty_scan",
    "encrypted",
    "corrupt_pdf",
    "oversize_gt_100mb",
    "timeout",
    "http_403",
    "http_404",
    "magic_byte_mismatch",
    "withheld_restricted",
)

PAGE_STRUCT_TYPE = pa.struct([
    ("page_number", pa.int32()),
    ("text", pa.string()),
    ("char_count", pa.int32()),
    ("confidence", pa.float32()),
])

#: Exact Arrow schema for ``attachment_ocr_blobs.parquet`` (1 row per unique ``content_sha256``).
ATTACHMENT_OCR_BLOBS_SCHEMA = pa.schema([
    pa.field("content_sha256", pa.string(), nullable=False),
    pa.field("byte_size", pa.int64(), nullable=False),
    pa.field("media_type", pa.string(), nullable=False),
    pa.field("page_count", pa.int32(), nullable=True),
    pa.field("survival_bucket", pa.string(), nullable=False),
    pa.field("ocr_reason", pa.string(), nullable=False),
    pa.field("engine_name", pa.string(), nullable=False),
    pa.field("engine_backend", pa.string(), nullable=False),
    pa.field("engine_version", pa.string(), nullable=False),
    pa.field("settings_digest", pa.string(), nullable=False),
    pa.field("processed_at", pa.string(), nullable=False),
    pa.field("full_text_sha256", pa.string(), nullable=True),
    pa.field("pages", pa.list_(PAGE_STRUCT_TYPE), nullable=False),
])

#: Exact Arrow schema for ``attachment_ocr_links.parquet`` (1 row per attachment link).
ATTACHMENT_OCR_LINKS_SCHEMA = pa.schema([
    pa.field("comment_id", pa.string(), nullable=False),
    pa.field("modify_date", pa.string(), nullable=True),
    pa.field("docket_id", pa.string(), nullable=True),
    pa.field("agency_code", pa.string(), nullable=False),
    pa.field("attachment_index", pa.int32(), nullable=False),
    pa.field("attachment_id", pa.string(), nullable=True),
    pa.field("attachment_title", pa.string(), nullable=True),
    pa.field("attachment_filename", pa.string(), nullable=True),
    pa.field("official_attachment_url", pa.string(), nullable=True),
    pa.field("reported_size_bytes", pa.int64(), nullable=True),
    pa.field("had_negative_size_sentinel", pa.bool_(), nullable=False),
    pa.field("restrict_reason", pa.string(), nullable=True),
    pa.field("restrict_reason_type", pa.string(), nullable=True),
    pa.field("content_sha256", pa.string(), nullable=True),
    pa.field("survival_bucket", pa.string(), nullable=False),
    pa.field("ocr_reason", pa.string(), nullable=False),
    pa.field("page_count", pa.int32(), nullable=True),
    pa.field("http_status", pa.int16(), nullable=True),
])

#: Exact Arrow schema for ``comment_attachment_passages_v2.parquet``.
COMMENT_ATTACHMENT_PASSAGES_V2_SCHEMA = pa.schema([
    pa.field("passage_id", pa.string(), nullable=False),
    pa.field("docket_id", pa.string(), nullable=True),
    pa.field("agency_code", pa.string(), nullable=False),
    pa.field("comment_id", pa.string(), nullable=False),
    pa.field("attachment_index", pa.int32(), nullable=False),
    pa.field("attachment_filename", pa.string(), nullable=True),
    pa.field("page_number", pa.int32(), nullable=False),
    pa.field("char_start", pa.int32(), nullable=False),
    pa.field("char_end", pa.int32(), nullable=False),
    pa.field("text", pa.string(), nullable=False),
    pa.field("content_sha256", pa.string(), nullable=False),
    pa.field("official_attachment_url", pa.string(), nullable=True),
    pa.field("engine_version", pa.string(), nullable=False),
])

#: Exact Arrow schema for ``docket_ocr_accounting.parquet`` (1 row per ``docket_id``).
DOCKET_OCR_ACCOUNTING_SCHEMA = pa.schema([
    pa.field("docket_id", pa.string(), nullable=True),
    pa.field("agency_code", pa.string(), nullable=False),
    pa.field("total_attachments", pa.int64(), nullable=False),
    pa.field("pdf_attachments", pa.int64(), nullable=False),
    pa.field("non_pdf_attachments", pa.int64(), nullable=False),
    pa.field("unique_pdf_sha256_count", pa.int64(), nullable=False),
    pa.field("dedup_ratio", pa.float64(), nullable=True),
    pa.field("indexed_count", pa.int64(), nullable=False),
    pa.field("unreadable_count", pa.int64(), nullable=False),
    pa.field("withheld_count", pa.int64(), nullable=False),
    pa.field("unreadable_breakdown_json", pa.string(), nullable=False),
    pa.field("last_ocr_run_at", pa.string(), nullable=False),
])


@dataclass(frozen=True, slots=True)
class AttachmentFetchResult:
    """Optional structured fetch outcome carrying HTTP status alongside bytes."""

    body: bytes | None
    http_status: int | None = None
    reason: str | None = None


@dataclass(frozen=True, slots=True)
class AttachmentOcrBuildResult:
    """Output paths and summary tables produced by :func:`build_attachment_ocr_artifacts`."""

    blobs: list[dict[str, Any]]
    links: list[dict[str, Any]]
    passages: list[dict[str, Any]]
    accounting: list[dict[str, Any]]
    blobs_path: Path | None = None
    links_path: Path | None = None
    passages_path: Path | None = None
    accounting_path: Path | None = None


AttachmentFetchFn = Callable[[str], bytes | AttachmentFetchResult | None]
FastOcrExtractFn = Callable[[bytes], Any]


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _clean_opt_str(value: object) -> str | None:
    if not isinstance(value, str):
        return None
    stripped = value.strip()
    return stripped or None


def _sha256_prefixed(data: bytes) -> str:
    return f"sha256:{hashlib.sha256(data).hexdigest()}"


def _filename_from_url(url: str | None) -> str | None:
    if not url:
        return None
    try:
        name = Path(unquote(urlsplit(url).path)).name
    except ValueError:
        return None
    return name or None


def _select_pdf_format(formats: object) -> tuple[bool, str | None, int | None, bool]:
    """Return ``(is_pdf_or_missing_fmt, url, reported_size_bytes, had_negative_sentinel)``."""
    if not isinstance(formats, Sequence) or isinstance(formats, (str, bytes, bytearray)):
        return False, None, None, False
    for fmt in formats:
        if not isinstance(fmt, Mapping):
            continue
        fmt_map = cast(Mapping[str, Any], fmt)
        url = _clean_opt_str(fmt_map.get("url"))
        label = (_clean_opt_str(fmt_map.get("format")) or "").split(";", 1)[0].strip().lower().lstrip(".")
        is_pdf = label in ("pdf", "application/pdf") or bool(url and url.lower().endswith(".pdf"))
        if is_pdf:
            size_norm, had_neg = normalize_attachment_size(fmt_map.get("size"))
            return True, url, size_norm, had_neg
    return False, None, None, False


def _is_non_pdf_only(formats: object) -> bool:
    if not isinstance(formats, Sequence) or isinstance(formats, (str, bytes, bytearray)):
        return False
    entries = [fmt for fmt in formats if isinstance(fmt, Mapping)]
    if not entries:
        return False
    is_pdf, _, _, _ = _select_pdf_format(entries)
    return not is_pdf


def _map_status_to_bucket(raw_result: Any, pages: list[dict[str, Any]], has_unreadable_page: bool) -> tuple[str, str]:
    status_obj = getattr(raw_result, "status", None)
    status_val = (status_obj.value if hasattr(status_obj, "value") else str(status_obj or "")).strip().lower()
    err = (getattr(raw_result, "error", None) or "").strip().lower()
    withheld_reason = (getattr(raw_result, "withheld_reason", None) or "").strip().lower()

    if status_val == "withheld":
        if "oversize" in withheld_reason or "100mb" in withheld_reason:
            return "withheld", "oversize_gt_100mb"
        return "withheld", "withheld_restricted"
    if status_val == "http_403":
        return "unreadable", "http_403"
    if has_unreadable_page:
        return "unreadable", "corrupt_pdf"
    if getattr(raw_result, "encrypted", False) or status_val == "encrypted":
        return "unreadable", "encrypted"
    if status_val == "ok":
        if any(p["char_count"] > 0 for p in pages):
            return "indexed", "ok"
        return "unreadable", "empty_scan"
    if status_val == "empty":
        return "unreadable", "empty_scan"
    if "timeout" in err:
        return "unreadable", "timeout"
    if "encrypt" in err or "password" in err:
        return "unreadable", "encrypted"
    return "unreadable", "corrupt_pdf"


def _extract_pages(raw_result: Any) -> tuple[list[dict[str, Any]], bool, str | None]:
    raw_pages = getattr(raw_result, "pages", None)
    pages: list[dict[str, Any]] = []
    has_unreadable_page = False
    first_backend: str | None = None

    if isinstance(raw_pages, Sequence) and not isinstance(raw_pages, (str, bytes, bytearray)):
        for idx, page in enumerate(raw_pages, start=1):
            if isinstance(page, Mapping):
                page_map = cast(Mapping[str, Any], page)
                pnum = int(page_map.get("page_number") or idx)
                pstatus = str(page_map.get("text_extraction_status") or page_map.get("status") or "").strip().lower()
                ptext = str(page_map.get("text") or "")
                pconf_raw = page_map.get("confidence")
                pbackend = _clean_opt_str(page_map.get("backend_used"))
            else:
                pnum = int(getattr(page, "page_number", idx) or idx)
                pstatus = str(
                    getattr(page, "text_extraction_status", None) or getattr(page, "status", "") or ""
                ).strip().lower()
                ptext = str(getattr(page, "text", "") or "")
                pconf_raw = getattr(page, "confidence", None)
                pbackend = _clean_opt_str(getattr(page, "backend_used", None))
            if pnum < 1:
                raise ValueError(f"OCR page_number must be >= 1, got {pnum}")
            if pstatus == "unreadable":
                has_unreadable_page = True
            if first_backend is None and pbackend is not None:
                first_backend = pbackend
            pconf = float(pconf_raw) if isinstance(pconf_raw, (int, float)) and not isinstance(pconf_raw, bool) else None
            pages.append(
                {
                    "page_number": pnum,
                    "text": ptext,
                    "char_count": len(ptext),
                    "confidence": pconf,
                }
            )
    else:
        text = str(getattr(raw_result, "text", "") or "")
        if text.strip():
            # Fall back to single page 1 only when the extractor supplies flat text without page spans.
            pages.append(
                {
                    "page_number": 1,
                    "text": text,
                    "char_count": len(text),
                    "confidence": None,
                }
            )
    return pages, has_unreadable_page, first_backend


def _resolve_engine_backend(
    raw_result: Any,
    first_page_backend: str | None,
    engine_version: str,
    default_engine_backend: str,
) -> str:
    explicit = _clean_opt_str(getattr(raw_result, "engine_backend", None))
    if explicit:
        return explicit
    if first_page_backend:
        return first_page_backend
    low_ver = engine_version.lower()
    if "ovis" in low_ver:
        return "ovis"
    if "apple-vision" in low_ver or "vision" in low_ver:
        return "apple-vision"
    return default_engine_backend


def _chunk_page_text(text: str, max_chars: int = PASSAGE_MAX_CHARS) -> list[tuple[int, int, str]]:
    """Split one page's text into deterministic non-empty ``<= max_chars`` chunks."""
    if not text or not text.strip():
        return []
    chunks: list[tuple[int, int, str]] = []
    start = 0
    length = len(text)
    while start < length:
        end = min(length, start + max_chars)
        if end < length:
            split_at = text.rfind(" ", start, end)
            if split_at > start:
                end = split_at
        raw_slice = text[start:end]
        lead_ws = len(raw_slice) - len(raw_slice.lstrip())
        snippet = raw_slice.strip()
        if snippet:
            c_start = start + lead_ws
            chunks.append((c_start, c_start + len(snippet), snippet))
        start = end
        while start < length and text[start].isspace():
            start += 1
    return chunks


def _unwrap_fetch(raw: bytes | AttachmentFetchResult | None) -> AttachmentFetchResult:
    if isinstance(raw, AttachmentFetchResult):
        return raw
    if raw is None:
        return AttachmentFetchResult(body=None, http_status=None, reason="http_404")
    return AttachmentFetchResult(body=raw, http_status=200)


def _default_settings_digest(engine_name: str, engine_backend: str, engine_version: str) -> str:
    payload = json.dumps(
        {"engine_name": engine_name, "engine_backend": engine_backend, "engine_version": engine_version},
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return _sha256_prefixed(payload)


def verify_ocr_accounting(accounting: Sequence[Mapping[str, Any]]) -> None:
    """Fail closed unless ``indexed + unreadable + withheld == pdf_attachments`` on every docket."""
    for row in accounting:
        total_pdf = int(row["pdf_attachments"])
        reconciled = int(row["indexed_count"]) + int(row["unreadable_count"]) + int(row["withheld_count"])
        if reconciled != total_pdf:
            raise ValueError(
                f"docket {row['docket_id']!r} OCR survival mismatch: "
                f"indexed+unreadable+withheld={reconciled} != pdf_attachments={total_pdf}"
            )


def build_attachment_ocr_artifacts(
    attachment_rows: Sequence[Mapping[str, Any]],
    *,
    extract: FastOcrExtractFn,
    fetch: AttachmentFetchFn = fetch_pdf_bytes,
    output_dir: Path | None = None,
    default_engine_backend: str = "apple-vision",
    default_engine_version: str = "unknown",
    processed_at: str | None = None,
) -> AttachmentOcrBuildResult:
    """Run content-hash-deduped ``fast-ocr`` extraction and emit ``attachment-ocr.v1`` outputs."""
    assert_not_default_pypdf_extractor(extract)
    run_ts = processed_at or _utc_now_iso()
    blob_cache: dict[str, dict[str, Any]] = {}
    links: list[dict[str, Any]] = []
    passages: list[dict[str, Any]] = []

    # Key accounting by (agency_code, docket_id) so null-docket rows from distinct agencies never merge.
    group_keys: set[tuple[str, str | None]] = set()
    docket_total: Counter[tuple[str, str | None]] = Counter()
    docket_pdf: Counter[tuple[str, str | None]] = Counter()
    docket_non_pdf: Counter[tuple[str, str | None]] = Counter()
    docket_buckets: dict[tuple[str, str | None], Counter[str]] = defaultdict(Counter)
    docket_unreadable_reasons: dict[tuple[str, str | None], Counter[str]] = defaultdict(Counter)
    docket_unique_shas: dict[tuple[str, str | None], set[str]] = defaultdict(set)

    for row in attachment_rows:
        comment_id = _clean_opt_str(row.get("comment_id"))
        agency_code = _clean_opt_str(row.get("agency_code"))
        if not comment_id or not agency_code:
            raise ValueError("attachment row requires non-empty comment_id and agency_code")
        docket_id = _clean_opt_str(row.get("docket_id"))
        group_key = (agency_code, docket_id)
        modify_date = _clean_opt_str(row.get("modify_date"))
        att_index = int(row.get("attachment_index") or 0)
        att_id = _clean_opt_str(row.get("attachment_id"))
        att_title = _clean_opt_str(row.get("title") or row.get("attachment_title"))
        restrict_reason = _clean_opt_str(row.get("restrict_reason"))
        restrict_reason_type = _clean_opt_str(row.get("restrict_reason_type"))
        formats = row.get("formats")

        group_keys.add(group_key)
        docket_total[group_key] += 1

        # Non-PDF-only rows count toward total_attachments/non_pdf_attachments, never pdf_attachments.
        if _is_non_pdf_only(formats):
            docket_non_pdf[group_key] += 1
            continue

        has_pdf, pdf_url, reported_size, had_neg_sentinel = _select_pdf_format(formats)
        docket_pdf[group_key] += 1
        filename = _clean_opt_str(row.get("attachment_filename")) or _filename_from_url(pdf_url)

        # Immediate withheld classification with ZERO HTTP fetch on restricted or empty-format rows.
        if restrict_reason or restrict_reason_type or not has_pdf or not pdf_url:
            docket_buckets[group_key]["withheld"] += 1
            links.append(
                {
                    "comment_id": comment_id,
                    "modify_date": modify_date,
                    "docket_id": docket_id,
                    "agency_code": agency_code,
                    "attachment_index": att_index,
                    "attachment_id": att_id,
                    "attachment_title": att_title,
                    "attachment_filename": filename,
                    "official_attachment_url": None,
                    "reported_size_bytes": reported_size,
                    "had_negative_size_sentinel": had_neg_sentinel,
                    "restrict_reason": restrict_reason,
                    "restrict_reason_type": restrict_reason_type,
                    "content_sha256": None,
                    "survival_bucket": "withheld",
                    "ocr_reason": "withheld_restricted",
                    "page_count": None,
                    "http_status": None,
                }
            )
            continue

        fetched = _unwrap_fetch(fetch(pdf_url))
        http_status = fetched.http_status
        body = fetched.body

        if body is None or http_status in (403, 404):
            reason = (
                "http_403"
                if http_status == 403
                else "http_404"
                if http_status == 404
                else (fetched.reason if fetched.reason in OCR_REASONS else "http_404")
            )
            docket_buckets[group_key]["unreadable"] += 1
            docket_unreadable_reasons[group_key][reason] += 1
            links.append(
                {
                    "comment_id": comment_id,
                    "modify_date": modify_date,
                    "docket_id": docket_id,
                    "agency_code": agency_code,
                    "attachment_index": att_index,
                    "attachment_id": att_id,
                    "attachment_title": att_title,
                    "attachment_filename": filename,
                    "official_attachment_url": pdf_url,
                    "reported_size_bytes": reported_size,
                    "had_negative_size_sentinel": had_neg_sentinel,
                    "restrict_reason": restrict_reason,
                    "restrict_reason_type": restrict_reason_type,
                    "content_sha256": None,
                    "survival_bucket": "unreadable",
                    "ocr_reason": reason,
                    "page_count": None,
                    "http_status": http_status,
                }
            )
            continue

        content_sha = _sha256_prefixed(body)
        docket_unique_shas[group_key].add(content_sha)

        if content_sha not in blob_cache:
            if len(body) > MAX_PDF_BYTES:
                blob_cache[content_sha] = {
                    "content_sha256": content_sha,
                    "byte_size": len(body),
                    "media_type": "application/pdf",
                    "page_count": None,
                    "survival_bucket": "unreadable",
                    "ocr_reason": "oversize_gt_100mb",
                    "engine_name": "fast-ocr",
                    "engine_backend": default_engine_backend,
                    "engine_version": default_engine_version,
                    "settings_digest": _default_settings_digest("fast-ocr", default_engine_backend, default_engine_version),
                    "processed_at": run_ts,
                    "full_text_sha256": None,
                    "pages": [],
                }
            elif not body.lstrip().startswith(PDF_MAGIC):
                blob_cache[content_sha] = {
                    "content_sha256": content_sha,
                    "byte_size": len(body),
                    "media_type": "application/pdf",
                    "page_count": None,
                    "survival_bucket": "unreadable",
                    "ocr_reason": "magic_byte_mismatch",
                    "engine_name": "fast-ocr",
                    "engine_backend": default_engine_backend,
                    "engine_version": default_engine_version,
                    "settings_digest": _default_settings_digest("fast-ocr", default_engine_backend, default_engine_version),
                    "processed_at": run_ts,
                    "full_text_sha256": None,
                    "pages": [],
                }
            else:
                raw_result = extract(body)
                assert_not_derived_result(raw_result)
                pages, has_unreadable_page, first_page_backend = _extract_pages(raw_result)
                bucket, reason = _map_status_to_bucket(raw_result, pages, has_unreadable_page)
                engine_name = _clean_opt_str(getattr(raw_result, "engine_name", None)) or "fast-ocr"
                engine_version = _clean_opt_str(getattr(raw_result, "engine_version", None)) or default_engine_version
                engine_backend = _resolve_engine_backend(
                    raw_result, first_page_backend, engine_version, default_engine_backend
                )
                settings_digest = _clean_opt_str(getattr(raw_result, "settings_digest", None)) or (
                    _default_settings_digest(engine_name, engine_backend, engine_version)
                )
                page_count_raw = getattr(raw_result, "page_count", None)
                page_count = int(page_count_raw) if isinstance(page_count_raw, int) and page_count_raw > 0 else (
                    len(pages) if pages else None
                )
                full_text = "\n\n".join(p["text"] for p in pages if p["text"])
                full_text_sha = _sha256_prefixed(full_text.encode("utf-8")) if bucket == "indexed" and full_text else None
                blob_cache[content_sha] = {
                    "content_sha256": content_sha,
                    "byte_size": len(body),
                    "media_type": "application/pdf",
                    "page_count": page_count,
                    "survival_bucket": bucket,
                    "ocr_reason": reason,
                    "engine_name": engine_name,
                    "engine_backend": engine_backend,
                    "engine_version": engine_version,
                    "settings_digest": settings_digest,
                    "processed_at": run_ts,
                    "full_text_sha256": full_text_sha,
                    "pages": pages,
                }

        blob = blob_cache[content_sha]
        bucket = blob["survival_bucket"]
        reason = blob["ocr_reason"]
        docket_buckets[group_key][bucket] += 1
        if bucket == "unreadable":
            docket_unreadable_reasons[group_key][reason] += 1

        links.append(
            {
                "comment_id": comment_id,
                "modify_date": modify_date,
                "docket_id": docket_id,
                "agency_code": agency_code,
                "attachment_index": att_index,
                "attachment_id": att_id,
                "attachment_title": att_title,
                "attachment_filename": filename,
                "official_attachment_url": pdf_url,
                "reported_size_bytes": reported_size,
                "had_negative_size_sentinel": had_neg_sentinel,
                "restrict_reason": restrict_reason,
                "restrict_reason_type": restrict_reason_type,
                "content_sha256": content_sha,
                "survival_bucket": bucket,
                "ocr_reason": reason,
                "page_count": blob["page_count"],
                "http_status": http_status,
            }
        )

        if bucket == "indexed":
            for page in blob["pages"]:
                pnum = int(page["page_number"])
                for chunk_idx, (c_start, c_end, snippet) in enumerate(_chunk_page_text(page["text"])):
                    passages.append(
                        {
                            "passage_id": f"{comment_id}#a{att_index}#p{pnum}#c{chunk_idx}",
                            "docket_id": docket_id,
                            "agency_code": agency_code,
                            "comment_id": comment_id,
                            "attachment_index": att_index,
                            "attachment_filename": filename,
                            "page_number": pnum,
                            "char_start": c_start,
                            "char_end": c_end,
                            "text": snippet,
                            "content_sha256": content_sha,
                            "official_attachment_url": pdf_url,
                            "engine_version": blob["engine_version"],
                        }
                    )

    blobs = [blob_cache[k] for k in sorted(blob_cache)]
    accounting: list[dict[str, Any]] = []
    for agency_code, docket_id in sorted(group_keys, key=lambda key: (key[0], key[1] is None, key[1] or "")):
        group_key = (agency_code, docket_id)
        pdf_count = docket_pdf[group_key]
        unique_count = len(docket_unique_shas[group_key])
        dedup_ratio = (pdf_count / unique_count) if unique_count > 0 else None
        accounting.append(
            {
                "docket_id": docket_id,
                "agency_code": agency_code,
                "total_attachments": docket_total[group_key],
                "pdf_attachments": pdf_count,
                "non_pdf_attachments": docket_non_pdf[group_key],
                "unique_pdf_sha256_count": unique_count,
                "dedup_ratio": dedup_ratio,
                "indexed_count": docket_buckets[group_key]["indexed"],
                "unreadable_count": docket_buckets[group_key]["unreadable"],
                "withheld_count": docket_buckets[group_key]["withheld"],
                "unreadable_breakdown_json": json.dumps(dict(sorted(docket_unreadable_reasons[group_key].items()))),
                "last_ocr_run_at": run_ts,
            }
        )
    verify_ocr_accounting(accounting)

    blobs_path = links_path = passages_path = accounting_path = None
    if output_dir is not None:
        output_dir.mkdir(parents=True, exist_ok=True)
        blobs_path = output_dir / "attachment_ocr_blobs.parquet"
        links_path = output_dir / "attachment_ocr_links.parquet"
        passages_path = output_dir / "comment_attachment_passages_v2.parquet"
        accounting_path = output_dir / "docket_ocr_accounting.parquet"
        for path, rows, schema in (
            (blobs_path, blobs, ATTACHMENT_OCR_BLOBS_SCHEMA),
            (links_path, links, ATTACHMENT_OCR_LINKS_SCHEMA),
            (passages_path, passages, COMMENT_ATTACHMENT_PASSAGES_V2_SCHEMA),
            (accounting_path, accounting, DOCKET_OCR_ACCOUNTING_SCHEMA),
        ):
            table = pa.Table.from_pylist(rows, schema=schema)
            with BufferedParquetWriter(path, schema, compression="zstd", compression_level=3, write_page_index=True) as w:
                w.write_table(table)

    return AttachmentOcrBuildResult(
        blobs=blobs,
        links=links,
        passages=passages,
        accounting=accounting,
        blobs_path=blobs_path,
        links_path=links_path,
        passages_path=passages_path,
        accounting_path=accounting_path,
    )
