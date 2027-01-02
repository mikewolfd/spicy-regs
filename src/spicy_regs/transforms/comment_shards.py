"""Build ``comment-shard.v1`` Parquet shards, router, DURIAN tables, and detached ``FSBM0003`` sidecar.

Partitions comments purely by ``agency_code`` / ``docket_id`` (never monolithic multi-GB files),
enforces ``<= 20,000`` rows and ``<= 16 MiB`` uncompressed row groups via ``BufferedParquetWriter``,
runs DuckDB single-threaded (``threads=1``, ``memory_limit='3GB'``), enforces a fail-closed public
PII column denylist and individual-row contact redaction, and preserves exact row and
``represented_submissions`` conservation alongside a detached ``global_corpus_df.fsbm3`` sidecar.
"""

from __future__ import annotations

import base64
import hashlib
import json
import math
import re
import struct
from collections import Counter, defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from spicy_regs.parquet_layout import BufferedParquetWriter, TableLayoutPolicy
from spicy_regs.transforms.durian_cluster import (
    DOCKET_DURIAN_SUMMARY_SCHEMA,
    DURIAN_CLUSTERS_SCHEMA,
    MIN_TEXT_CLUSTER_CHARS,
    cluster_comments_durian,
    durian_tables_to_arrow,
    represented_submissions_for,
    tokenize_alnum,
)
from spicy_regs.transforms.html_text import strip_html_xml
from spicy_regs.transforms.public_contacts import clean_public_narrative, clean_public_tokens
from spicy_regs.transforms.regulations_quality import redact_emails
from spicy_regs.transforms.rules_hygiene import is_catchall_frdoc_docket

#: Frozen row-group and shard-routing constants from ``wave2_data_canary_spec.md`` §1.1.
SHARD_ROW_GROUP_ROWS = 20_000
SHARD_MAX_ROW_GROUP_BYTES = 16 * 1024 * 1024
LARGE_DOCKET_THRESHOLD = 2_000
MAX_GLOBAL_DF_BYTES = 500 * 1024

FSBM3_MAGIC = b"FSBM0003"
FSBM3_VERSION = 1
_FSBM3_HEADER_FMT = "<8sIQdII"
_FSBM3_HEADER_SIZE = struct.calcsize(_FSBM3_HEADER_FMT)

CACHE_CONTROL_SHARDS = "public, max-age=31536000, immutable"
CACHE_CONTROL_MANIFEST = "public, no-cache, must-revalidate"

#: Official ``subtype`` values treated as government entities (``wave2_data_canary_spec.md`` §1.2).
GOV_SUBTYPES = frozenset(
    {
        "Government Local",
        "Government State",
        "Government Federal",
        "Government Tribal",
        "Member of Congress",
    }
)

#: Low-cardinality columns encoded with Parquet dictionaries.
LOW_CARD_DICT_COLUMNS = (
    "agency_code",
    "docket_id",
    "subtype",
    "category",
    "state_province_region",
    "gov_agency_type",
    "durian_class",
    "cluster_method",
    "ocr_rollup_status",
)
#: Narrative payload columns excluded from both dictionaries and min/max statistics.
NO_STATS_COLUMNS = ("comment_text", "durian_residual_text", "title")

#: Exact 43-column Arrow schema frozen by ``comment-shard.v1``.
COMMENT_SHARD_SCHEMA = pa.schema([
    pa.field("comment_id", pa.string(), nullable=False),
    pa.field("docket_id", pa.string(), nullable=True),
    pa.field("agency_code", pa.string(), nullable=False),
    pa.field("comment_on_document_id", pa.string(), nullable=True),
    pa.field("modify_date", pa.string(), nullable=True),
    pa.field("official_comment_url", pa.string(), nullable=False),
    pa.field("is_catchall_frdoc_docket", pa.bool_(), nullable=False),
    pa.field("posted_date", pa.string(), nullable=True),
    pa.field("receive_date", pa.string(), nullable=True),
    pa.field("postmark_date", pa.string(), nullable=True),
    pa.field("withdrawn", pa.bool_(), nullable=False),
    pa.field("reason_withdrawn", pa.string(), nullable=True),
    pa.field("restrict_reason_type", pa.string(), nullable=True),
    pa.field("organization", pa.string(), nullable=True),
    pa.field("org_named", pa.bool_(), nullable=False),
    pa.field("gov_agency", pa.string(), nullable=True),
    pa.field("gov_agency_type", pa.string(), nullable=True),
    pa.field("is_gov_entity", pa.bool_(), nullable=False),
    pa.field("subtype", pa.string(), nullable=True),
    pa.field("category", pa.string(), nullable=True),
    pa.field("state_province_region", pa.string(), nullable=True),
    pa.field("se2_entity_id", pa.string(), nullable=True),
    pa.field("se2_statutory_takedown", pa.bool_(), nullable=False),
    pa.field("title", pa.string(), nullable=True),
    pa.field("comment_text", pa.string(), nullable=True),
    pa.field("comment_text_chars", pa.int32(), nullable=False),
    pa.field("is_attachment_stub", pa.bool_(), nullable=False),
    pa.field("duplicate_comments_raw", pa.int32(), nullable=True),
    pa.field("represented_submissions", pa.int64(), nullable=False),
    pa.field("has_attachment", pa.bool_(), nullable=False),
    pa.field("attachment_count", pa.int32(), nullable=False),
    pa.field("attachment_pdf_count", pa.int32(), nullable=False),
    pa.field("attachment_indexed_count", pa.int32(), nullable=False),
    pa.field("attachment_unreadable_count", pa.int32(), nullable=False),
    pa.field("attachment_withheld_count", pa.int32(), nullable=False),
    pa.field("ocr_rollup_status", pa.string(), nullable=False),
    pa.field("cluster_id", pa.string(), nullable=False),
    pa.field("cluster_method", pa.string(), nullable=False),
    pa.field("cluster_similarity", pa.float32(), nullable=False),
    pa.field("is_cluster_exemplar", pa.bool_(), nullable=False),
    pa.field("durian_class", pa.string(), nullable=False),
    pa.field("durian_residual_tokens", pa.int32(), nullable=False),
    pa.field("durian_residual_text", pa.string(), nullable=True),
])

COMMENT_SHARD_STATS_COLUMNS = tuple(
    name for name in COMMENT_SHARD_SCHEMA.names if name not in NO_STATS_COLUMNS
)

COMMENT_SHARD_LAYOUT = TableLayoutPolicy(
    row_group_rows=SHARD_ROW_GROUP_ROWS,
    disable_dictionary=tuple(name for name in COMMENT_SHARD_SCHEMA.names if name not in LOW_CARD_DICT_COLUMNS),
    omit_statistics=NO_STATS_COLUMNS,
    page_index=True,
    bound_dictionary=True,
)

DOCKET_SHARD_ROUTER_SCHEMA = pa.schema([
    pa.field("docket_id", pa.string(), nullable=True),
    pa.field("agency_code", pa.string(), nullable=False),
    pa.field("relative_path", pa.string(), nullable=False),
    pa.field("row_count", pa.int64(), nullable=False),
    pa.field("byte_size", pa.int64(), nullable=False),
    pa.field("first_rg", pa.int32(), nullable=False),
    pa.field("last_rg", pa.int32(), nullable=False),
    pa.field("sha256", pa.string(), nullable=False),
    pa.field("is_tail", pa.bool_(), nullable=False),
])

_FORBIDDEN_EXACT_COLUMNS = frozenset(
    {
        "first_name",
        "last_name",
        "city",
        "zip",
        "submitter_rep",
        "comment",
        "pdf_extraction_results_json",
    }
)
_FORBIDDEN_TOKEN_RE = re.compile(
    r"(?:^|_)(?:street|address|email|phone|telephone|ssn)|(?:^|_)(?:city|zip)$"
)
_NON_GOV_EMAIL_RE = re.compile(
    r"(?<![\w.%+\-'])[\w.%+\-]+@(?P<domain>[\w\-]+(?:\.[\w\-]+)+)",
    re.I,
)
_US_PHONE_RE = re.compile(
    r"(?<!\d)(?:\+?1[ .-]{0,3})?(?:\(\d{3}\)[ .-]{0,3}|\d{3}[ .-]{1,3})\d{3}[ .-]{1,3}\d{4}(?!\d)"
)
_SAFE_SEGMENT_RE = re.compile(r"^[A-Za-z0-9._-]+$")
_VALID_SORTS = ("newest", "oldest", "represented")


def _validate_path_segment(value: str, *, label: str) -> str:
    if not value or value in (".", "..") or "/" in value or "\\" in value or not _SAFE_SEGMENT_RE.fullmatch(value):
        raise ValueError(f"unsafe {label} path segment: {value!r}")
    return value


def _resolve_safe_shard_path(output_dir: Path, *parts: str) -> Path:
    base = output_dir.resolve()
    candidate = output_dir.joinpath(*parts)
    resolved = candidate.resolve()
    try:
        resolved.relative_to(base)
    except ValueError as exc:
        raise ValueError(f"shard path escapes output_dir: {candidate}") from exc
    return candidate


class CommentShardPrivacyError(ValueError):
    """Raised when a ``comment-shard.v1`` export violates the fail-closed PII gate."""


@dataclass(frozen=True, slots=True)
class GlobalCorpusDf:
    """Detached global corpus document-frequency table (``FSBM0003``)."""

    n_docs: int
    avgdl: float
    total_unique_terms: int
    df: dict[str, int]


@dataclass(frozen=True, slots=True)
class CommentShardBuildResult:
    """Output paths and verified conservation counters from :func:`build_comment_shards`."""

    output_dir: Path
    manifest_path: Path
    router_path: Path
    durian_clusters_path: Path
    docket_summary_path: Path
    global_df_path: Path
    shard_paths: tuple[Path, ...]
    row_count: int
    represented_submissions_total: int


def connect_single_threaded_duckdb(memory_limit: str = "3GB") -> duckdb.DuckDBPyConnection:
    """Create a deterministic single-threaded DuckDB connection matching Wave-2 build rules."""
    con = duckdb.connect()
    con.execute("SET threads=1")
    con.execute(f"SET memory_limit='{memory_limit}'")
    con.execute("SET preserve_insertion_order=false")
    return con


def is_forbidden_pii_column(name: str) -> bool:
    """Return True if ``name`` is forbidden in public ``comment-shard.v1`` exports."""
    low = name.strip().lower()
    return low in _FORBIDDEN_EXACT_COLUMNS or bool(_FORBIDDEN_TOKEN_RE.search(low))


def assert_no_forbidden_columns(columns: Sequence[str], *, context: str = "comment-shard.v1") -> None:
    """Fail closed if any column matches the public PII denylist."""
    bad = sorted({col for col in columns if is_forbidden_pii_column(col)})
    if bad:
        raise CommentShardPrivacyError(f"{context}: forbidden PII column(s) present: {bad}")


def assert_individual_text_redacted(text: str | None, *, comment_id: str) -> None:
    """Fail closed if an individual row's text retains an unredacted non-``.gov``/``.mil`` email or phone."""
    if not text:
        return
    for match in _NON_GOV_EMAIL_RE.finditer(text):
        domain = match.group("domain").lower()
        if not domain.endswith((".gov", ".mil")):
            raise CommentShardPrivacyError(
                f"comment {comment_id!r}: unredacted personal email survived redaction"
            )
    if _US_PHONE_RE.search(text):
        raise CommentShardPrivacyError(
            f"comment {comment_id!r}: unredacted phone number survived redaction"
        )


def _redact_plain_text(raw: object, *, is_individual: bool) -> str | None:
    if raw is None or not isinstance(raw, str):
        return None
    text = strip_html_xml(raw)
    if not text:
        return None
    if is_individual:
        cleaned = redact_emails(clean_public_narrative(text), keep_government=True)
    else:
        cleaned = redact_emails(clean_public_tokens(text), keep_government=True)
    return cleaned or None


def _clean_opt_str(value: object) -> str | None:
    if not isinstance(value, str):
        return None
    stripped = value.strip()
    return stripped or None


def _ocr_rollup_status(pdf_count: int, indexed: int, unreadable: int, withheld: int) -> str:
    if pdf_count <= 0 and indexed == 0 and unreadable == 0 and withheld == 0:
        return "none"
    if indexed > 0 and unreadable == 0 and withheld == 0:
        return "indexed"
    if indexed > 0:
        return "partial"
    if withheld > 0 and unreadable == 0:
        return "withheld"
    if unreadable > 0:
        return "unreadable"
    return "none"


def _file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _prepare_public_rows(raw_rows: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """Project raw joined comments strictly onto the safe non-PII intermediate record shape."""
    prepared: list[dict[str, Any]] = []
    for raw in raw_rows:
        comment_id = _clean_opt_str(raw.get("comment_id"))
        agency_code = _clean_opt_str(raw.get("agency_code"))
        if not comment_id or not agency_code:
            raise ValueError("every comment row requires non-empty comment_id and agency_code")

        docket_id = _clean_opt_str(raw.get("docket_id"))
        comment_on_doc = _clean_opt_str(raw.get("comment_on_document_id"))
        subtype = _clean_opt_str(raw.get("subtype"))
        gov_agency = _clean_opt_str(raw.get("gov_agency"))
        gov_agency_type = _clean_opt_str(raw.get("gov_agency_type"))
        is_gov_entity = bool(
            gov_agency is not None or gov_agency_type is not None or (subtype in GOV_SUBTYPES)
        )
        raw_org = _clean_opt_str(raw.get("organization"))
        organization = (
            redact_emails(clean_public_tokens(raw_org), keep_government=True) if raw_org else None
        )
        org_named = bool(organization and organization.strip())
        is_individual = not org_named and not is_gov_entity

        takedown = bool(raw.get("se2_statutory_takedown", False))
        # Read plain text from `comment_text`, falling back to HTML-stripped `comment` only internally.
        raw_body = raw.get("comment_text") if raw.get("comment_text") is not None else raw.get("comment")
        if takedown:
            organization = None
            org_named = False
            title = None
            comment_text = None
        else:
            title = _redact_plain_text(raw.get("title"), is_individual=is_individual)
            comment_text = _redact_plain_text(raw_body, is_individual=is_individual)
            if is_individual:
                assert_individual_text_redacted(title, comment_id=comment_id)
                assert_individual_text_redacted(comment_text, comment_id=comment_id)

        comment_text_chars = len(comment_text) if comment_text else 0
        att_count = int(raw.get("attachment_count") or 0)
        att_pdf = int(raw.get("attachment_pdf_count") or 0)
        att_indexed = int(raw.get("attachment_indexed_count") or 0)
        att_unreadable = int(raw.get("attachment_unreadable_count") or 0)
        att_withheld = int(raw.get("attachment_withheld_count") or 0)
        is_stub = comment_text_chars < MIN_TEXT_CLUSTER_CHARS and att_count > 0

        dup_raw = raw.get("duplicate_comments_raw", raw.get("duplicate_comments"))
        dup_int = None if dup_raw is None else int(dup_raw)
        rep = represented_submissions_for(dup_int)

        prepared.append(
            {
                "comment_id": comment_id,
                "docket_id": docket_id,
                "agency_code": agency_code,
                "comment_on_document_id": comment_on_doc,
                "modify_date": _clean_opt_str(raw.get("modify_date")),
                "official_comment_url": f"https://www.regulations.gov/comment/{comment_id}",
                "is_catchall_frdoc_docket": is_catchall_frdoc_docket(docket_id, comment_on_doc),
                "posted_date": _clean_opt_str(raw.get("posted_date")),
                "receive_date": _clean_opt_str(raw.get("receive_date")),
                "postmark_date": _clean_opt_str(raw.get("postmark_date")),
                "withdrawn": bool(raw.get("withdrawn", False)),
                "reason_withdrawn": _clean_opt_str(raw.get("reason_withdrawn")),
                "restrict_reason_type": _clean_opt_str(raw.get("restrict_reason_type")),
                "organization": organization,
                "org_named": org_named,
                "gov_agency": gov_agency,
                "gov_agency_type": gov_agency_type,
                "is_gov_entity": is_gov_entity,
                "subtype": subtype,
                "category": _clean_opt_str(raw.get("category")),
                "state_province_region": _clean_opt_str(raw.get("state_province_region")),
                "se2_entity_id": _clean_opt_str(raw.get("se2_entity_id")),
                "se2_statutory_takedown": takedown,
                "title": title,
                "comment_text": comment_text,
                "comment_text_chars": comment_text_chars,
                "is_attachment_stub": is_stub,
                "duplicate_comments_raw": dup_int,
                "represented_submissions": rep,
                "has_attachment": att_count > 0,
                "attachment_count": att_count,
                "attachment_pdf_count": att_pdf,
                "attachment_indexed_count": att_indexed,
                "attachment_unreadable_count": att_unreadable,
                "attachment_withheld_count": att_withheld,
                "ocr_rollup_status": _ocr_rollup_status(att_pdf, att_indexed, att_unreadable, att_withheld),
                # Internal-only fields consumed by DURIAN clustering, stripped before Arrow emission.
                "_attachment_pdf_sha256s": raw.get("attachment_pdf_sha256s"),
                "_attachment_sha256s": raw.get("attachment_sha256s"),
            }
        )
    return prepared


def _build_global_corpus_df(rows: Sequence[Mapping[str, Any]]) -> GlobalCorpusDf:
    n_docs = 0
    total_tokens = 0
    doc_freq: Counter[str] = Counter()
    for row in rows:
        if row.get("se2_statutory_takedown"):
            continue
        n_docs += 1
        text = row.get("comment_text") or ""
        tokens = tokenize_alnum(text)
        total_tokens += len(tokens)
        for term in set(tokens):
            doc_freq[term] += 1
    avgdl = (total_tokens / n_docs) if n_docs > 0 else 0.0
    return GlobalCorpusDf(
        n_docs=n_docs,
        avgdl=avgdl,
        total_unique_terms=len(doc_freq),
        df=dict(doc_freq),
    )


def write_global_corpus_df(path: Path, corpus_df: GlobalCorpusDf, *, max_bytes: int = MAX_GLOBAL_DF_BYTES) -> int:
    """Serialize detached ``global_corpus_df.fsbm3`` capped at ``<= max_bytes``."""
    # Prefer storing all terms when they fit; otherwise keep highest-df terms first (deterministic tie-break).
    all_entries: list[tuple[bytes, int]] = []
    for term, df in corpus_df.df.items():
        raw_term = term.encode("utf-8")
        if len(raw_term) > 0xFFFF:
            continue
        all_entries.append((raw_term, int(df)))

    total_needed = _FSBM3_HEADER_SIZE + sum(2 + len(t) + 4 for t, _ in all_entries)
    if total_needed <= max_bytes:
        selected = sorted(all_entries, key=lambda item: item[0])
    else:
        budget = max_bytes - _FSBM3_HEADER_SIZE
        chosen: list[tuple[bytes, int]] = []
        used = 0
        for item in sorted(all_entries, key=lambda kv: (-kv[1], kv[0])):
            entry_len = 2 + len(item[0]) + 4
            if used + entry_len > budget:
                continue
            chosen.append(item)
            used += entry_len
        selected = sorted(chosen, key=lambda item: item[0])

    buf = bytearray()
    buf.extend(
        struct.pack(
            _FSBM3_HEADER_FMT,
            FSBM3_MAGIC,
            FSBM3_VERSION,
            corpus_df.n_docs,
            corpus_df.avgdl,
            corpus_df.total_unique_terms,
            len(selected),
        )
    )
    for raw_term, df in selected:
        buf.extend(struct.pack("<H", len(raw_term)))
        buf.extend(raw_term)
        buf.extend(struct.pack("<I", df))
    if len(buf) > max_bytes:
        raise ValueError(f"FSBM0003 sidecar exceeded cap: {len(buf)} > {max_bytes}")
    path.write_bytes(bytes(buf))
    return len(buf)


def load_global_corpus_df(path: Path) -> GlobalCorpusDf:
    """Read and validate a detached ``global_corpus_df.fsbm3`` sidecar."""
    blob = path.read_bytes()
    if len(blob) < _FSBM3_HEADER_SIZE:
        raise ValueError("FSBM0003 sidecar truncated")
    magic, version, n_docs, avgdl, total_unique, stored_terms = struct.unpack_from(_FSBM3_HEADER_FMT, blob, 0)
    if magic != FSBM3_MAGIC or version != FSBM3_VERSION:
        raise ValueError(f"invalid FSBM0003 header: magic={magic!r} version={version!r}")
    offset = _FSBM3_HEADER_SIZE
    df: dict[str, int] = {}
    for _ in range(stored_terms):
        (term_len,) = struct.unpack_from("<H", blob, offset)
        offset += 2
        term = blob[offset : offset + term_len].decode("utf-8")
        offset += term_len
        (count,) = struct.unpack_from("<I", blob, offset)
        offset += 4
        df[term] = count
    if offset != len(blob):
        raise ValueError(f"FSBM0003 trailing bytes: parsed={offset} total={len(blob)}")
    return GlobalCorpusDf(n_docs=n_docs, avgdl=avgdl, total_unique_terms=total_unique, df=df)


def score_bm25_with_global_df(
    doc_text: str,
    query_terms: Sequence[str],
    global_df: GlobalCorpusDf,
    *,
    k1: float = 1.2,
    b: float = 0.75,
) -> float:
    """Score one document against ``query_terms`` using detached global corpus IDF (zero shard drift)."""
    tokens = tokenize_alnum(doc_text)
    if not tokens or global_df.n_docs == 0:
        return 0.0
    counts = Counter(tokens)
    dl = len(tokens)
    avgdl = global_df.avgdl if global_df.avgdl > 0 else 1.0
    score = 0.0
    for term in query_terms:
        norm = term.lower().strip()
        tf = counts.get(norm, 0)
        if tf == 0:
            continue
        df = global_df.df.get(norm, 0)
        idf = math.log(1.0 + (global_df.n_docs - df + 0.5) / (df + 0.5))
        denom = tf + k1 * (1.0 - b + b * dl / avgdl)
        score += idf * (tf * (k1 + 1.0)) / denom
    return score


def _write_shard_parquet(path: Path, rows: list[dict[str, Any]]) -> tuple[int, str, list[tuple[str | None, str | None]]]:
    path.parent.mkdir(parents=True, exist_ok=True)
    table = pa.Table.from_pylist(rows, schema=COMMENT_SHARD_SCHEMA)
    assert_no_forbidden_columns(table.column_names)
    tmp_path = path.with_suffix(".parquet.tmp")
    with BufferedParquetWriter(
        tmp_path,
        COMMENT_SHARD_SCHEMA,
        max_bytes=SHARD_MAX_ROW_GROUP_BYTES,
        layout=COMMENT_SHARD_LAYOUT,
        compression="zstd",
        compression_level=3,
        use_dictionary=list(LOW_CARD_DICT_COLUMNS),
        write_statistics=list(COMMENT_SHARD_STATS_COLUMNS),
        write_page_index=True,
    ) as writer:
        writer.write_table(table, row_group_size=SHARD_ROW_GROUP_ROWS)
    sha256 = _file_sha256(tmp_path)
    # Content-addressed final path replaces temp name with part-<sha12>.parquet.
    final_path = path.with_name(f"part-{sha256[:12]}.parquet")
    tmp_path.replace(final_path)
    pf = pq.ParquetFile(final_path)
    docket_idx = COMMENT_SHARD_SCHEMA.get_field_index("docket_id")
    rg_bounds: list[tuple[str | None, str | None]] = []
    for rg_i in range(pf.metadata.num_row_groups):
        stats = pf.metadata.row_group(rg_i).column(docket_idx).statistics
        if stats is None or not stats.has_min_max:
            rg_bounds.append((None, None))
        else:
            rg_bounds.append((stats.min, stats.max))
    return final_path.stat().st_size, sha256, rg_bounds


def _rg_span_for_docket(docket_id: str | None, rg_bounds: Sequence[tuple[str | None, str | None]]) -> tuple[int, int]:
    if not rg_bounds:
        return 0, 0
    if docket_id is None:
        return len(rg_bounds) - 1, len(rg_bounds) - 1
    matching = [
        idx for idx, (lo, hi) in enumerate(rg_bounds)
        if lo is None or hi is None or (lo <= docket_id <= hi)
    ]
    if not matching:
        return 0, len(rg_bounds) - 1
    return matching[0], matching[-1]


def encode_comment_cursor(sort: str, sort_key: str | int | None, comment_id: str) -> str:
    """Encode an opaque base64url keyset pagination cursor for ``comment-shard.v1``."""
    if sort not in _VALID_SORTS:
        raise ValueError(f"unsupported sort {sort!r}; expected one of {_VALID_SORTS}")
    payload = json.dumps({"s": sort, "k": sort_key, "id": comment_id}, separators=(",", ":")).encode("utf-8")
    return base64.urlsafe_b64encode(payload).rstrip(b"=").decode("ascii")


def decode_comment_cursor(token: str) -> tuple[str, str | int | None, str]:
    """Decode an opaque base64url keyset pagination cursor into ``(sort, sort_key, comment_id)``."""
    padded = token + "=" * (-len(token) % 4)
    data = json.loads(base64.urlsafe_b64decode(padded.encode("ascii")).decode("utf-8"))
    sort = data.get("s")
    comment_id = data.get("id")
    if sort not in _VALID_SORTS or not isinstance(comment_id, str) or not comment_id:
        raise ValueError(f"invalid comment cursor payload: {data!r}")
    return sort, data.get("k"), comment_id


def build_comment_shards(
    raw_rows: Sequence[Mapping[str, Any]],
    output_dir: Path,
    *,
    large_docket_threshold: int = LARGE_DOCKET_THRESHOLD,
    assert_duckdb_single_threaded: bool = True,
) -> CommentShardBuildResult:
    """Build ``comment-shard.v1`` shards, router, DURIAN tables, manifest, and ``FSBM0003`` sidecar."""
    if raw_rows:
        # Validate the union of keys across EVERY row so PII on rows 1..N never bypasses the gate.
        all_input_cols = {col for row in raw_rows for col in row.keys()}
        # Public output schema is strictly checked below; callers may pass `comment` internally
        # only when projecting raw comments, so explicitly forbid PII-only columns here except `comment`.
        bad_input = sorted(c for c in all_input_cols if is_forbidden_pii_column(c) and c.lower() != "comment")
        if bad_input:
            raise CommentShardPrivacyError(f"input contains forbidden PII column(s): {bad_input}")

    if assert_duckdb_single_threaded:
        con = connect_single_threaded_duckdb()
        try:
            threads_row = con.execute("SELECT current_setting('threads')").fetchone()
            assert threads_row is not None and int(threads_row[0]) == 1
        finally:
            con.close()

    prepared = _prepare_public_rows(raw_rows)
    durian_inputs = [
        {
            "comment_id": r["comment_id"],
            "docket_id": r["docket_id"],
            "agency_code": r["agency_code"],
            "comment_text": r["comment_text"],
            "comment_text_chars": r["comment_text_chars"],
            "is_attachment_stub": r["is_attachment_stub"],
            "attachment_count": r["attachment_count"],
            "duplicate_comments_raw": r["duplicate_comments_raw"],
            "posted_date": r["posted_date"],
            "org_named": r["org_named"],
            "is_gov_entity": r["is_gov_entity"],
            "attachment_pdf_sha256s": r["_attachment_pdf_sha256s"],
            "attachment_sha256s": r["_attachment_sha256s"],
        }
        for r in prepared
    ]
    durian = cluster_comments_durian(durian_inputs)

    shard_rows: list[dict[str, Any]] = []
    for r in prepared:
        a = durian.assignments[r["comment_id"]]
        takedown = r["se2_statutory_takedown"]
        row = {k: v for k, v in r.items() if not k.startswith("_")}
        row.update(
            {
                "cluster_id": a.cluster_id,
                "cluster_method": a.cluster_method,
                "cluster_similarity": float(a.cluster_similarity),
                "is_cluster_exemplar": a.is_cluster_exemplar,
                "durian_class": a.durian_class,
                "durian_residual_tokens": 0 if takedown else a.durian_residual_tokens,
                "durian_residual_text": None if takedown else a.durian_residual_text,
            }
        )
        shard_rows.append(row)

    # Group strictly by (agency_code, docket_id) and partition >= threshold vs _tail/.
    by_agency_docket: dict[str, dict[str | None, list[dict[str, Any]]]] = defaultdict(lambda: defaultdict(list))
    for row in shard_rows:
        by_agency_docket[row["agency_code"]][row["docket_id"]].append(row)

    output_dir.mkdir(parents=True, exist_ok=True)
    router_rows: list[dict[str, Any]] = []
    shard_paths: list[Path] = []
    docket_byte_sizes: dict[tuple[str, str | None], int] = {}

    for agency in sorted(by_agency_docket):
        safe_agency = _validate_path_segment(agency, label="agency_code")
        dockets = by_agency_docket[agency]
        tail_rows: list[dict[str, Any]] = []
        tail_counts: dict[str | None, int] = {}
        for docket_id in sorted(dockets, key=lambda d: (d is None, d or "")):
            rows = dockets[docket_id]
            if docket_id is not None and len(rows) >= large_docket_threshold:
                safe_docket = _validate_path_segment(docket_id, label="docket_id")
                rows.sort(key=lambda r: (r["posted_date"] or "", r["comment_id"]), reverse=True)
                placeholder = _resolve_safe_shard_path(
                    output_dir, f"agency_code={safe_agency}", f"docket_id={safe_docket}", "part.parquet"
                )
                byte_size, sha256, rg_bounds = _write_shard_parquet(placeholder, rows)
                final_path = placeholder.with_name(f"part-{sha256[:12]}.parquet")
                rel_path = final_path.relative_to(output_dir).as_posix()
                shard_paths.append(final_path)
                docket_byte_sizes[(agency, docket_id)] = byte_size
                router_rows.append(
                    {
                        "docket_id": docket_id,
                        "agency_code": agency,
                        "relative_path": rel_path,
                        "row_count": len(rows),
                        "byte_size": byte_size,
                        "first_rg": 0,
                        "last_rg": max(0, len(rg_bounds) - 1),
                        "sha256": sha256,
                        "is_tail": False,
                    }
                )
            else:
                tail_rows.extend(rows)
                tail_counts[docket_id] = len(rows)

        if tail_rows:
            # Strict sort: (docket_id ASC NULLS LAST, posted_date DESC, comment_id DESC).
            tail_rows.sort(key=lambda r: (r["posted_date"] or "", r["comment_id"]), reverse=True)
            tail_rows.sort(key=lambda r: (r["docket_id"] is None, r["docket_id"] or ""))
            placeholder = _resolve_safe_shard_path(
                output_dir, f"agency_code={safe_agency}", "_tail", "part.parquet"
            )
            byte_size, sha256, rg_bounds = _write_shard_parquet(placeholder, tail_rows)
            final_path = placeholder.with_name(f"part-{sha256[:12]}.parquet")
            rel_path = final_path.relative_to(output_dir).as_posix()
            shard_paths.append(final_path)
            for docket_id, count in sorted(tail_counts.items(), key=lambda kv: (kv[0] is None, kv[0] or "")):
                first_rg, last_rg = _rg_span_for_docket(docket_id, rg_bounds)
                docket_byte_sizes[(agency, docket_id)] = byte_size
                router_rows.append(
                    {
                        "docket_id": docket_id,
                        "agency_code": agency,
                        "relative_path": rel_path,
                        "row_count": count,
                        "byte_size": byte_size,
                        "first_rg": first_rg,
                        "last_rg": last_rg,
                        "sha256": sha256,
                        "is_tail": True,
                    }
                )

    # Populate verified shard_byte_size (> 0) into docket_durian_summary (closes dd-w0fb).
    updated_summaries = [
        {**summary, "shard_byte_size": int(docket_byte_sizes[(summary["agency_code"], summary["docket_id"])])}
        for summary in durian.docket_summaries
    ]
    for summary in updated_summaries:
        if summary["shard_byte_size"] <= 0:
            raise ValueError(f"docket {summary['docket_id']!r} has non-positive shard_byte_size")

    router_path = output_dir / "docket_shard_router.parquet"
    router_table = pa.Table.from_pylist(router_rows, schema=DOCKET_SHARD_ROUTER_SCHEMA)
    with BufferedParquetWriter(router_path, DOCKET_SHARD_ROUTER_SCHEMA, compression="zstd", compression_level=3) as w:
        w.write_table(router_table)

    clusters_table, _ = durian_tables_to_arrow(durian)
    durian_clusters_path = output_dir / "durian_clusters.parquet"
    with BufferedParquetWriter(durian_clusters_path, DURIAN_CLUSTERS_SCHEMA, compression="zstd", compression_level=3) as w:
        w.write_table(clusters_table)

    docket_summary_path = output_dir / "docket_durian_summary.parquet"
    summary_table = pa.Table.from_pylist(updated_summaries, schema=DOCKET_DURIAN_SUMMARY_SCHEMA)
    with BufferedParquetWriter(
        docket_summary_path, DOCKET_DURIAN_SUMMARY_SCHEMA, compression="zstd", compression_level=3
    ) as w:
        w.write_table(summary_table)

    global_df = _build_global_corpus_df(shard_rows)
    global_df_path = output_dir / "global_corpus_df.fsbm3"
    global_df_bytes = write_global_corpus_df(global_df_path, global_df)

    total_rep = sum(r["represented_submissions"] for r in shard_rows)
    manifest = {
        "schema_version": "comment-shard.v1",
        "cache_control_manifest": CACHE_CONTROL_MANIFEST,
        "cache_control_shards": CACHE_CONTROL_SHARDS,
        "duckdb_threads": 1,
        "row_group_max_rows": SHARD_ROW_GROUP_ROWS,
        "row_group_max_bytes": SHARD_MAX_ROW_GROUP_BYTES,
        "large_docket_threshold": large_docket_threshold,
        "row_count": len(shard_rows),
        "represented_submissions_total": total_rep,
        "unique_cluster_count": len(durian.clusters),
        "global_corpus_df": {
            "path": global_df_path.name,
            "byte_size": global_df_bytes,
            "n_docs": global_df.n_docs,
            "avgdl": global_df.avgdl,
            "total_unique_terms": global_df.total_unique_terms,
        },
        "shards": [
            {
                "relative_path": p.relative_to(output_dir).as_posix(),
                "byte_size": p.stat().st_size,
                "sha256": _file_sha256(p),
            }
            for p in shard_paths
        ],
    }
    manifest_path = output_dir / "manifest.json"
    manifest_path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8")

    return CommentShardBuildResult(
        output_dir=output_dir,
        manifest_path=manifest_path,
        router_path=router_path,
        durian_clusters_path=durian_clusters_path,
        docket_summary_path=docket_summary_path,
        global_df_path=global_df_path,
        shard_paths=tuple(shard_paths),
        row_count=len(shard_rows),
        represented_submissions_total=total_rep,
    )
