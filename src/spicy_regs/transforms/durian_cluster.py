"""Deterministic 3-stage DURIAN template-core subtraction and clustering for rulemaking comments.

Groups near-duplicate form-letter campaigns strictly within each ``docket_id`` while preserving
every posted record, agency-collapsed ``duplicate_comments`` count, attachment stub, and
modified-unique letter. Uses strictly neutral framing (zero sentiment or stance scoring).
"""

from __future__ import annotations

import hashlib
import math
import re
import unicodedata
from collections import Counter, defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

import pyarrow as pa

#: Valid ``cluster_method`` values frozen by ``durian-cluster.v1``.
CLUSTER_METHODS = ("singleton", "exact_sha256", "simhash_64", "minhash_128")
#: Valid ``durian_class`` values frozen by ``durian-cluster.v1``.
DURIAN_CLASSES = ("singleton", "template_copy", "modified_unique")

MIN_TEXT_CLUSTER_CHARS = 40
SIMHASH_MAX_HAMMING = 3
MINHASH_PERMUTATIONS = 128
MINHASH_SHINGLE_WORDS = 5
MINHASH_THRESHOLD = 0.85
MODIFIED_UNIQUE_MIN_RESIDUAL_TOKENS = 25
TEMPLATE_CORE_MIN_SHARE = 0.5

_MERSENNE_PRIME = (1 << 61) - 1
_TOKEN_RE = re.compile(r"[a-z0-9]+")
_SENTENCE_SPLIT_RE = re.compile(r"(?<=[.!?])\s+|\n+")
_WS_RE = re.compile(r"\s+")
_SALUTATION_RE = re.compile(
    r"^(?:dear\b|to whom it may concern\b|re\s*:|subject\s*:|hello\b|hi\b|greetings\b)",
    re.I,
)
_CLOSING_RE = re.compile(
    r"^(?:sincerely|respectfully(?:\s+submitted)?|best\s+regards|warm\s+regards|regards|"
    r"cordially|yours\s+truly|thank\s+you(?:\s+for\s+your\s+(?:time|consideration))?|thanks|with\s+gratitude)\s*[,!.:;-]*$",
    re.I,
)

# Deterministic 128-permutation universal hash coefficients derived from SHA-256 (never salted hash()).
def _derive_minhash_coeffs(num_perms: int) -> tuple[tuple[int, int], ...]:
    coeffs: list[tuple[int, int]] = []
    for idx in range(num_perms):
        digest_a = hashlib.sha256(f"durian-minhash-a:{idx}".encode("ascii")).digest()
        digest_b = hashlib.sha256(f"durian-minhash-b:{idx}".encode("ascii")).digest()
        a = (int.from_bytes(digest_a[:8], "big") % (_MERSENNE_PRIME - 1)) + 1
        b = int.from_bytes(digest_b[:8], "big") % _MERSENNE_PRIME
        coeffs.append((a, b))
    return tuple(coeffs)


_MINHASH_COEFFS = _derive_minhash_coeffs(MINHASH_PERMUTATIONS)

#: Exact Arrow schema for ``durian_clusters.parquet``.
DURIAN_CLUSTERS_SCHEMA = pa.schema([
    pa.field("cluster_id", pa.string(), nullable=False),
    pa.field("docket_id", pa.string(), nullable=True),
    pa.field("agency_code", pa.string(), nullable=False),
    pa.field("cluster_method", pa.string(), nullable=False),
    pa.field("similarity_threshold", pa.float32(), nullable=False),
    pa.field("exemplar_comment_id", pa.string(), nullable=False),
    pa.field("posted_record_count", pa.int64(), nullable=False),
    pa.field("represented_submissions", pa.int64(), nullable=False),
    pa.field("modified_unique_count", pa.int64(), nullable=False),
    pa.field("template_copy_count", pa.int64(), nullable=False),
    pa.field("unique_attachment_sha256_count", pa.int32(), nullable=False),
    pa.field("template_core_text", pa.string(), nullable=True),
    pa.field("template_core_sha256", pa.string(), nullable=True),
    pa.field("min_posted_date", pa.string(), nullable=True),
    pa.field("max_posted_date", pa.string(), nullable=True),
    pa.field("has_org_submitter", pa.bool_(), nullable=False),
    pa.field("has_gov_or_congress_submitter", pa.bool_(), nullable=False),
])

#: Exact Arrow schema for ``docket_durian_summary.parquet``.
DOCKET_DURIAN_SUMMARY_SCHEMA = pa.schema([
    pa.field("docket_id", pa.string(), nullable=True),
    pa.field("agency_code", pa.string(), nullable=False),
    pa.field("raw_posted_records", pa.int64(), nullable=False),
    pa.field("represented_submissions_total", pa.int64(), nullable=False),
    pa.field("unique_cluster_count", pa.int64(), nullable=False),
    pa.field("modified_unique_count", pa.int64(), nullable=False),
    pa.field("unique_comment_share", pa.float64(), nullable=False),
    pa.field("docket_comment_hhi", pa.float64(), nullable=False),
    pa.field("synonym_swap_blind_spot_disclosed", pa.bool_(), nullable=False),
    pa.field("shard_byte_size", pa.int64(), nullable=False),
])


@dataclass(frozen=True, slots=True)
class DurianAssignment:
    """Per-comment cluster assignment and Stage-3 template-core residual metadata."""

    comment_id: str
    cluster_id: str
    cluster_method: str
    cluster_similarity: float
    is_cluster_exemplar: bool
    durian_class: str
    durian_residual_tokens: int
    durian_residual_text: str | None


@dataclass(frozen=True, slots=True)
class DurianResult:
    """Complete ``durian-cluster.v1`` output for one batch or docket partition."""

    assignments: dict[str, DurianAssignment]
    clusters: list[dict[str, Any]]
    docket_summaries: list[dict[str, Any]]


def represented_submissions_for(duplicate_comments_raw: object) -> int:
    """Return ``GREATEST(COALESCE(duplicate_comments, 1), 1)`` for exact conservation accounting."""
    if duplicate_comments_raw is None:
        return 1
    if isinstance(duplicate_comments_raw, bool):
        raise TypeError("duplicate_comments must be an integer or None, not bool")
    if isinstance(duplicate_comments_raw, int):
        val = duplicate_comments_raw
    elif isinstance(duplicate_comments_raw, float) and duplicate_comments_raw.is_integer():
        val = int(duplicate_comments_raw)
    elif isinstance(duplicate_comments_raw, str):
        val = int(duplicate_comments_raw)
    else:
        raise TypeError(f"unsupported duplicate_comments value: {duplicate_comments_raw!r}")
    return val if val >= 1 else 1


def normalize_comment_body(text: str | None) -> str:
    """Normalize text with NFKC, lowercase, and collapsed whitespace."""
    if not text:
        return ""
    return _WS_RE.sub(" ", unicodedata.normalize("NFKC", text).lower()).strip()


def compute_sha256_hex(text: str) -> str:
    """Return lowercase 64-hex SHA-256 of UTF-8 text."""
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def tokenize_alnum(text: str) -> list[str]:
    """Extract lowercase alphanumeric tokens."""
    return _TOKEN_RE.findall(normalize_comment_body(text))


def compute_simhash64(text: str) -> int:
    """Compute a deterministic 64-bit token SimHash using SHA-256 token digests."""
    tokens = tokenize_alnum(text)
    if not tokens:
        return 0
    weights = [0] * 64
    for token, count in Counter(tokens).items():
        digest = int.from_bytes(hashlib.sha256(token.encode("utf-8")).digest()[:8], "big")
        for bit in range(64):
            if (digest >> bit) & 1:
                weights[bit] += count
            else:
                weights[bit] -= count
    fingerprint = 0
    for bit, weight in enumerate(weights):
        if weight > 0:
            fingerprint |= 1 << bit
    return fingerprint


def hamming_distance64(a: int, b: int) -> int:
    """Return Hamming distance between two 64-bit integers."""
    return (a ^ b).bit_count()


def _simhash_bands(value: int) -> tuple[tuple[int, int], ...]:
    # 4 x 16-bit bands guarantee 100% candidate recall for Hamming distance <= 3.
    return tuple((band, (value >> (16 * band)) & 0xFFFF) for band in range(4))


def word_shingles(text: str, k: int = MINHASH_SHINGLE_WORDS) -> set[int]:
    """Build deterministic integer base hashes for ``k``-word shingles."""
    tokens = tokenize_alnum(text)
    if not tokens:
        return set()
    if len(tokens) < k:
        raw = " ".join(tokens)
        return {int.from_bytes(hashlib.sha256(raw.encode("utf-8")).digest()[:8], "big") % _MERSENNE_PRIME}
    shingles: set[int] = set()
    for idx in range(len(tokens) - k + 1):
        raw = " ".join(tokens[idx : idx + k])
        shingles.add(int.from_bytes(hashlib.sha256(raw.encode("utf-8")).digest()[:8], "big") % _MERSENNE_PRIME)
    return shingles


def compute_minhash128(text: str, shingle_words: int = MINHASH_SHINGLE_WORDS) -> tuple[int, ...]:
    """Compute a deterministic 128-permutation MinHash signature over ``k``-word shingles."""
    shingles = word_shingles(text, k=shingle_words)
    if not shingles:
        return (0,) * MINHASH_PERMUTATIONS
    signature: list[int] = []
    for a, b in _MINHASH_COEFFS:
        signature.append(min((a * s + b) % _MERSENNE_PRIME for s in shingles))
    return tuple(signature)


def minhash_jaccard(sig_a: Sequence[int], sig_b: Sequence[int]) -> float:
    """Estimate Jaccard similarity from two equal-length MinHash signatures."""
    if len(sig_a) != len(sig_b) or not sig_a:
        raise ValueError("MinHash signatures must be non-empty and equal length")
    matches = sum(1 for a, b in zip(sig_a, sig_b, strict=True) if a == b)
    return matches / len(sig_a)


def strip_salutation_and_signature(text: str) -> str:
    """Remove leading salutation lines and short trailing closing/signature blocks."""
    if not text:
        return ""
    lines = [line.strip() for line in text.replace("\r\n", "\n").replace("\r", "\n").split("\n")]
    lines = [line for line in lines if line]
    while lines and _SALUTATION_RE.match(lines[0]):
        # Preserve inline body text when a salutation shares the same line after a comma/colon + long prose.
        head = lines[0]
        if len(head) > 120 and ("," in head or ":" in head):
            comma_pos = head.find(",")
            colon_pos = head.find(":")
            # Choose the earliest delimiter present in the salutation prefix (avoid crashing when ',' is past index 90 and ':' is absent).
            if comma_pos != -1 and comma_pos < 90:
                sep_pos = comma_pos
            elif colon_pos != -1 and colon_pos < 90:
                sep_pos = colon_pos
            else:
                sep_pos = -1
            if sep_pos != -1:
                lines[0] = head[sep_pos + 1 :].strip()
                break
            break
        lines.pop(0)
    # Remove short closing/signature tail only if bounded (<= 6 lines, <= 320 chars) so addenda survive.
    for idx in range(len(lines) - 1, -1, -1):
        if _CLOSING_RE.match(lines[idx]):
            tail_lines = lines[idx:]
            if len(tail_lines) <= 6 and sum(len(t) for t in tail_lines) <= 320:
                lines = lines[:idx]
            break
    return "\n".join(lines).strip()


def segment_sentences(text: str) -> list[tuple[str, str]]:
    """Split stripped text into ``(normalized_sentence, display_sentence)`` pairs."""
    stripped = strip_salutation_and_signature(text)
    if not stripped:
        return []
    pairs: list[tuple[str, str]] = []
    for raw_part in _SENTENCE_SPLIT_RE.split(stripped):
        display = _WS_RE.sub(" ", raw_part).strip()
        if not display:
            continue
        norm = normalize_comment_body(display)
        if norm:
            pairs.append((norm, display))
    return pairs


def _deterministic_cluster_id(agency_code: str, docket_id: str | None, member_ids: Sequence[str]) -> str:
    prefix = docket_id if docket_id else f"{agency_code}:NULL_DOCKET"
    min_id = min(member_ids)
    digest8 = compute_sha256_hex(min_id)[:8]
    return f"{prefix}:C-{digest8}"


def _clean_pdf_hashes(raw: object) -> tuple[str, ...]:
    if raw is None:
        return ()
    if isinstance(raw, str):
        token = raw.strip()
        return (token,) if token else ()
    if isinstance(raw, (list, tuple, set, frozenset)):
        hashes = sorted({str(item).strip() for item in raw if isinstance(item, str) and item.strip()})
        return tuple(hashes)
    raise TypeError(f"unsupported attachment_sha256s value: {type(raw).__name__}")


def _norm_row(row: Mapping[str, Any]) -> dict[str, Any]:
    comment_id = str(row["comment_id"])
    raw_docket = row.get("docket_id")
    docket_id = raw_docket.strip() if isinstance(raw_docket, str) and raw_docket.strip() else None
    agency_code = str(row["agency_code"]).strip()
    comment_text = row.get("comment_text")
    text_str = comment_text if isinstance(comment_text, str) else ""
    text_chars = int(row["comment_text_chars"]) if row.get("comment_text_chars") is not None else len(text_str)
    att_count = int(row.get("attachment_count") or 0)
    is_stub = bool(row.get("is_attachment_stub")) if row.get("is_attachment_stub") is not None else (
        text_chars < MIN_TEXT_CLUSTER_CHARS and att_count > 0
    )
    rep = represented_submissions_for(row.get("duplicate_comments_raw"))
    pdf_hashes = _clean_pdf_hashes(row.get("attachment_pdf_sha256s"))
    all_att_hashes = _clean_pdf_hashes(row.get("attachment_sha256s")) or pdf_hashes
    posted_date = row.get("posted_date")
    posted_str = posted_date if isinstance(posted_date, str) and posted_date.strip() else None
    org_named = bool(row.get("org_named"))
    is_gov = bool(row.get("is_gov_entity"))
    # Strip salutation/signature before Stage-1 exact hashing and Stage-2 SimHash/MinHash
    # so personalized greetings/sign-offs don't split identical form-letter campaigns.
    stripped_body = strip_salutation_and_signature(text_str)
    cluster_norm = normalize_comment_body(stripped_body) if stripped_body else normalize_comment_body(text_str)
    return {
        "comment_id": comment_id,
        "docket_id": docket_id,
        "agency_code": agency_code,
        "comment_text": text_str,
        "comment_text_chars": text_chars,
        "normalized_text": cluster_norm,
        "is_attachment_stub": is_stub,
        "attachment_count": att_count,
        "represented_submissions": rep,
        "pdf_hashes": pdf_hashes,
        "attachment_hashes": all_att_hashes,
        "posted_date": posted_str,
        "org_named": org_named,
        "is_gov_entity": is_gov,
    }


def _cluster_docket_rows(
    agency_code: str,
    docket_id: str | None,
    rows: list[dict[str, Any]],
    *,
    shard_byte_size: int,
) -> tuple[dict[str, DurianAssignment], list[dict[str, Any]], dict[str, Any]]:
    # Partition rows into text-clusterable (>= 40 chars, non-stub), stub-with-pdf, and unclusterable singletons.
    exact_groups: dict[str, list[dict[str, Any]]] = defaultdict(list)
    stub_pdf_groups: dict[tuple[str, ...], list[dict[str, Any]]] = defaultdict(list)
    forced_singletons: list[dict[str, Any]] = []

    for row in rows:
        if row["is_attachment_stub"]:
            if row["pdf_hashes"]:
                stub_pdf_groups[row["pdf_hashes"]].append(row)
            else:
                forced_singletons.append(row)
        elif row["comment_text_chars"] < MIN_TEXT_CLUSTER_CHARS or not row["normalized_text"]:
            forced_singletons.append(row)
        else:
            body_sha = compute_sha256_hex(row["normalized_text"])
            exact_groups[body_sha].append(row)

    # Stage 2: deterministic non-transitive center clustering on unique exact text bodies using
    # 4-band 64-bit SimHash blocking (Hamming <= 3) verified by 128-perm 5-word-shingle MinHash (>= 0.85).
    unique_bodies = sorted(
        exact_groups.items(),
        key=lambda item: (-len(item[1]), min(r["comment_id"] for r in item[1]), item[0]),
    )
    body_meta: dict[str, tuple[int, tuple[int, ...], str]] = {}
    for body_sha, members in unique_bodies:
        norm_text = members[0]["normalized_text"]
        body_meta[body_sha] = (compute_simhash64(norm_text), compute_minhash128(norm_text), norm_text)

    centers: list[tuple[str, int, tuple[int, ...]]] = []
    band_index: dict[tuple[int, int], list[int]] = defaultdict(list)
    # cluster_entries: list of (method, threshold, [(row, similarity), ...])
    cluster_entries: list[tuple[str, float, list[tuple[dict[str, Any], float]]]] = []
    center_members: list[list[tuple[dict[str, Any], float]]] = []
    center_has_near_dup: list[bool] = []

    for body_sha, members in unique_bodies:
        simhash, minhash, _ = body_meta[body_sha]
        candidate_indices: set[int] = set()
        for band_key in _simhash_bands(simhash):
            candidate_indices.update(band_index.get(band_key, ()))
        best_idx: int | None = None
        best_jaccard = -1.0
        for idx in sorted(candidate_indices):
            _, c_simhash, c_minhash = centers[idx]
            if hamming_distance64(simhash, c_simhash) <= SIMHASH_MAX_HAMMING:
                jaccard = minhash_jaccard(minhash, c_minhash)
                if jaccard >= MINHASH_THRESHOLD and jaccard > best_jaccard:
                    best_jaccard = jaccard
                    best_idx = idx
        if best_idx is not None:
            for row in members:
                center_members[best_idx].append((row, float(best_jaccard)))
            center_has_near_dup[best_idx] = True
        else:
            idx = len(centers)
            centers.append((body_sha, simhash, minhash))
            for band_key in _simhash_bands(simhash):
                band_index[band_key].append(idx)
            center_members.append([(row, 1.0) for row in members])
            center_has_near_dup.append(False)

    for idx, pairs in enumerate(center_members):
        if len(pairs) == 1:
            cluster_entries.append(("singleton", 1.0, pairs))
        elif center_has_near_dup[idx]:
            cluster_entries.append(("minhash_128", float(MINHASH_THRESHOLD), pairs))
        else:
            cluster_entries.append(("exact_sha256", 1.0, pairs))

    for _, members in sorted(stub_pdf_groups.items(), key=lambda item: min(r["comment_id"] for r in item[1])):
        method = "exact_sha256" if len(members) >= 2 else "singleton"
        cluster_entries.append((method, 1.0, [(row, 1.0) for row in members]))

    for row in sorted(forced_singletons, key=lambda r: r["comment_id"]):
        cluster_entries.append(("singleton", 1.0, [(row, 1.0)]))

    assignments: dict[str, DurianAssignment] = {}
    clusters: list[dict[str, Any]] = []
    docket_agency = agency_code
    total_modified_unique = 0

    for method, threshold, member_pairs in cluster_entries:
        members = [row for row, _ in member_pairs]
        sims = {row["comment_id"]: sim for row, sim in member_pairs}
        member_ids = [row["comment_id"] for row in members]
        cluster_id = _deterministic_cluster_id(docket_agency, docket_id, member_ids)
        posted_count = len(members)
        rep_total = sum(row["represented_submissions"] for row in members)

        # Stage 3: template-core sentence subtraction for multi-record clusters.
        core_text: str | None = None
        core_sha: str | None = None
        row_classes: dict[str, tuple[str, int, str | None]] = {}

        if posted_count == 1:
            row = members[0]
            row_classes[row["comment_id"]] = ("singleton", 0, None)
        else:
            doc_sentences = {
                row["comment_id"]: segment_sentences(row["comment_text"])
                for row in members
            }
            sent_doc_freq: Counter[str] = Counter()
            sent_display: dict[str, str] = {}
            core_order: list[str] = []
            for row in sorted(members, key=lambda r: r["comment_id"]):
                seen_in_doc: set[str] = set()
                for norm, display in doc_sentences[row["comment_id"]]:
                    sent_display.setdefault(norm, display)
                    if norm not in seen_in_doc:
                        seen_in_doc.add(norm)
                        sent_doc_freq[norm] += 1
            # Require both records to share a sentence when posted_record_count == 2 so a unique
            # paragraph in one member is never swallowed into the template core as "50%".
            core_min_docs = 2 if posted_count == 2 else (posted_count + 1) // 2
            core_norms = {
                norm for norm, freq in sent_doc_freq.items()
                if freq >= core_min_docs
            }
            if core_norms:
                # Preserve canonical order from the earliest member carrying each core sentence.
                seen_core: set[str] = set()
                for row in sorted(members, key=lambda r: r["comment_id"]):
                    for norm, _ in doc_sentences[row["comment_id"]]:
                        if norm in core_norms and norm not in seen_core:
                            seen_core.add(norm)
                            core_order.append(sent_display[norm])
                core_text = " ".join(core_order).strip() or None
                core_sha = compute_sha256_hex(core_text) if core_text else None

            att_doc_freq: Counter[str] = Counter()
            for row in members:
                for digest in set(row["attachment_hashes"]):
                    att_doc_freq[digest] += 1

            for row in members:
                residual_parts = [
                    display for norm, display in doc_sentences[row["comment_id"]]
                    if norm not in core_norms
                ]
                residual_text = " ".join(residual_parts).strip()
                residual_tokens = len(tokenize_alnum(residual_text)) if residual_text else 0
                has_unique_attachment = any(
                    att_doc_freq[digest] * 2 < posted_count
                    for digest in set(row["attachment_hashes"])
                )
                if residual_tokens >= MODIFIED_UNIQUE_MIN_RESIDUAL_TOKENS or has_unique_attachment:
                    row_classes[row["comment_id"]] = (
                        "modified_unique",
                        residual_tokens,
                        residual_text or None,
                    )
                else:
                    row_classes[row["comment_id"]] = ("template_copy", 0, None)

        # Deterministic exemplar selection: prefer modified_unique, then org/gov non-stub,
        # then max represented_submissions, then earliest posted_date, tie-broken by comment_id ASC.
        exemplar_row = min(
            members,
            key=lambda r: (
                0 if row_classes[r["comment_id"]][0] == "modified_unique" else 1,
                0 if (r["org_named"] or r["is_gov_entity"]) and not r["is_attachment_stub"] else 1,
                1 if r["is_attachment_stub"] else 0,
                -r["represented_submissions"],
                r["posted_date"] or "9999-12-31",
                r["comment_id"],
            ),
        )
        exemplar_id = exemplar_row["comment_id"]

        mod_count = 0
        copy_count = 0
        for row in members:
            cid = row["comment_id"]
            dclass, res_tokens, res_text = row_classes[cid]
            if dclass == "modified_unique":
                mod_count += 1
            elif dclass == "template_copy":
                copy_count += 1
            assignments[cid] = DurianAssignment(
                comment_id=cid,
                cluster_id=cluster_id,
                cluster_method=method,
                cluster_similarity=1.0 if method in ("singleton", "exact_sha256") else float(sims[cid]),
                is_cluster_exemplar=(cid == exemplar_id),
                durian_class=dclass,
                durian_residual_tokens=res_tokens,
                durian_residual_text=res_text,
            )

        total_modified_unique += mod_count
        all_dates = sorted(r["posted_date"] for r in members if r["posted_date"] is not None)
        unique_att_hashes = {digest for r in members for digest in r["attachment_hashes"]}
        clusters.append(
            {
                "cluster_id": cluster_id,
                "docket_id": docket_id,
                "agency_code": docket_agency,
                "cluster_method": method,
                "similarity_threshold": float(threshold),
                "exemplar_comment_id": exemplar_id,
                "posted_record_count": posted_count,
                "represented_submissions": rep_total,
                "modified_unique_count": mod_count,
                "template_copy_count": copy_count,
                "unique_attachment_sha256_count": len(unique_att_hashes),
                "template_core_text": core_text,
                "template_core_sha256": core_sha,
                "min_posted_date": all_dates[0] if all_dates else None,
                "max_posted_date": all_dates[-1] if all_dates else None,
                "has_org_submitter": any(r["org_named"] for r in members),
                "has_gov_or_congress_submitter": any(r["is_gov_entity"] for r in members),
            }
        )

    clusters.sort(key=lambda c: c["cluster_id"])
    raw_posted = len(rows)
    rep_sum = sum(r["represented_submissions"] for r in rows)
    unique_clusters = len(clusters)
    hhi = (
        sum((c["represented_submissions"] / rep_sum) ** 2 for c in clusters)
        if rep_sum > 0
        else 0.0
    )
    summary = {
        "docket_id": docket_id,
        "agency_code": docket_agency,
        "raw_posted_records": raw_posted,
        "represented_submissions_total": rep_sum,
        "unique_cluster_count": unique_clusters,
        "modified_unique_count": total_modified_unique,
        "unique_comment_share": (unique_clusters / raw_posted) if raw_posted > 0 else 0.0,
        "docket_comment_hhi": hhi,
        "synonym_swap_blind_spot_disclosed": True,
        "shard_byte_size": shard_byte_size,
    }
    return assignments, clusters, summary


def verify_durian_conservation(
    raw_rows: Sequence[Mapping[str, Any]],
    result: DurianResult,
) -> None:
    """Fail closed unless row, represented-submission, and exemplar invariants hold identically."""
    raw_count = len(raw_rows)
    expected_rep = sum(represented_submissions_for(r.get("duplicate_comments_raw")) for r in raw_rows)
    cluster_posted = sum(int(c["posted_record_count"]) for c in result.clusters)
    cluster_rep = sum(int(c["represented_submissions"]) for c in result.clusters)
    exemplar_count = sum(1 for a in result.assignments.values() if a.is_cluster_exemplar)

    if cluster_posted != raw_count:
        raise ValueError(f"DURIAN posted_record_count drift: clusters={cluster_posted} != raw={raw_count}")
    if len(result.assignments) != raw_count:
        raise ValueError(f"DURIAN assignment count drift: assignments={len(result.assignments)} != raw={raw_count}")
    if cluster_rep != expected_rep:
        raise ValueError(f"DURIAN represented_submissions drift: clusters={cluster_rep} != raw={expected_rep}")
    if exemplar_count != len(result.clusters):
        raise ValueError(f"DURIAN exemplar count mismatch: exemplars={exemplar_count} != clusters={len(result.clusters)}")
    for summary in result.docket_summaries:
        if not summary["synonym_swap_blind_spot_disclosed"]:
            raise ValueError(f"docket {summary['docket_id']!r} missing synonym_swap_blind_spot_disclosed=True")
        hhi = float(summary["docket_comment_hhi"])
        if summary["raw_posted_records"] > 0 and not (0.0 <= hhi <= 1.0 + 1e-12) or math.isnan(hhi):
            raise ValueError(f"docket {summary['docket_id']!r} has invalid HHI {hhi!r}")


def cluster_comments_durian(
    rows: Sequence[Mapping[str, Any]],
    *,
    shard_byte_sizes: Mapping[tuple[str, str | None] | str | None, int] | None = None,
) -> DurianResult:
    """Run deterministic 3-stage DURIAN clustering per ``(agency_code, docket_id)`` and verify conservation."""
    seen_ids: set[str] = set()
    by_agency_docket: dict[tuple[str, str | None], list[dict[str, Any]]] = defaultdict(list)
    for raw in rows:
        norm = _norm_row(raw)
        cid = norm["comment_id"]
        if cid in seen_ids:
            raise ValueError(f"duplicate comment_id in DURIAN input: {cid!r}")
        seen_ids.add(cid)
        by_agency_docket[(norm["agency_code"], norm["docket_id"])].append(norm)

    all_assignments: dict[str, DurianAssignment] = {}
    all_clusters: list[dict[str, Any]] = []
    all_summaries: list[dict[str, Any]] = []

    sizes = shard_byte_sizes or {}
    for agency_code, docket_id in sorted(by_agency_docket, key=lambda key: (key[0], key[1] is None, key[1] or "")):
        group_key = (agency_code, docket_id)
        byte_size = sizes.get(group_key, sizes.get(docket_id, 0))
        assignments, clusters, summary = _cluster_docket_rows(
            agency_code,
            docket_id,
            by_agency_docket[group_key],
            shard_byte_size=int(byte_size),
        )
        all_assignments.update(assignments)
        all_clusters.extend(clusters)
        all_summaries.append(summary)

    result = DurianResult(
        assignments=all_assignments,
        clusters=all_clusters,
        docket_summaries=all_summaries,
    )
    verify_durian_conservation(rows, result)
    return result


def durian_tables_to_arrow(result: DurianResult) -> tuple[pa.Table, pa.Table]:
    """Convert ``DurianResult`` into Arrow tables conforming to the frozen schemas."""
    clusters_table = pa.Table.from_pylist(result.clusters, schema=DURIAN_CLUSTERS_SCHEMA)
    summary_table = pa.Table.from_pylist(result.docket_summaries, schema=DOCKET_DURIAN_SUMMARY_SCHEMA)
    return clusters_table, summary_table
