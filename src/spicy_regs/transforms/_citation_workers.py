"""Pure-stdlib + ``spicy_docs_citations`` worker entrypoints for parallel citation extraction.

Kept strictly free of heavy data dependencies (``pyarrow``, ``duckdb``, ``polars``, ``numpy``)
so ``ProcessPoolExecutor(..., mp_context=get_context("spawn"))`` workers start rapidly with
bounded RSS (~30-45 MB per worker) and initialize shared RefSpec ``act_names`` once per pool.
"""

from __future__ import annotations

from dataclasses import dataclass
import re
from typing import Any

from spicy_docs_citations.engine_evidence import (
    MAX_ROW_BYTES,
    CitationMiss,
    ExtractionPolicy,
    extract_document_citation_evidence,
    policy_digest,
)

#: Minimum single-field length (characters) before intra-document halo-chunk splitting activates.
LARGE_FIELD_CHUNK_THRESHOLD = 256_000
#: Symmetric context halo (characters) retained on both sides of each paragraph-aligned core cut.
DEFAULT_HALO_CHARS = 4_096

_PARAGRAPH_BREAK_RE = re.compile(r"\r?\n[ \t]*\r?\n")
#: Matches ``spicy_docs_citations.bills.CONGRESS_SUBHEADING`` standalone lines whose scope spans paragraphs.
_CONGRESS_SUBHEADING_LINE_RE = re.compile(r"(?m)^\d{1,3}(?:st|nd|rd|th|d) Congress[ \t]*$")


@dataclass(frozen=True, slots=True)
class _WorkerConfig:
    kinds: tuple[str, ...]
    policy: ExtractionPolicy
    act_names: frozenset[str] | None
    act_names_digest: str | None
    max_row_bytes: int
    max_references: int | None
    allow_document_fallback: bool
    want_misses: bool


_WORKER_CONFIG: _WorkerConfig | None = None


def policy_from_dict(policy_dict: dict[str, Any]) -> ExtractionPolicy:
    """Reconstruct an :class:`ExtractionPolicy` from ``policy.to_policy_dict()``."""
    explicit = set(policy_dict.get("explicit_axes", ())) if policy_dict.get("kind_rigor") else None

    def _axis(name: str) -> Any:
        if explicit is not None and name not in explicit:
            return None
        return policy_dict[name]

    return ExtractionPolicy(
        rigor=policy_dict["rigor"],
        strict_prose_boundaries=_axis("strict_prose_boundaries"),
        act_relative_mode=_axis("act_relative_mode"),
        fr_document_mode=_axis("fr_document_mode"),
        expand_abbreviated_usc=_axis("expand_abbreviated_usc"),
        expand_ranges=_axis("expand_ranges"),
        allow_ambiguous_coordinates=bool(policy_dict["allow_ambiguous_coordinates"]),
        record_misses=_axis("record_misses"),
        kind_rigor=policy_dict["kind_rigor"],
    )


def init_citation_worker(
    kinds: tuple[str, ...],
    policy_dict: dict[str, Any],
    act_names: frozenset[str] | None,
    act_names_digest: str | None,
    max_row_bytes: int,
    max_references: int | None,
    allow_document_fallback: bool,
    expected_policy_digest: str,
) -> None:
    """Initialize worker-local extraction config and verify exact ``policy_digest`` parity."""
    global _WORKER_CONFIG

    policy = policy_from_dict(policy_dict)
    actual_digest = policy_digest(
        kinds=kinds,
        policy=policy,
        max_row_bytes=max_row_bytes,
        max_references=max_references,
        include_pinpoints=True,
        allow_document_fallback=allow_document_fallback,
        act_names_mode="vocab" if act_names is not None else "prose",
        act_names_digest=act_names_digest,
    )
    if actual_digest != expected_policy_digest:
        raise ValueError(
            f"Parallel citation worker policy_digest mismatch: {actual_digest!r} != {expected_policy_digest!r}"
        )

    want_misses = bool(policy.record_misses) or any(policy.for_kind(kind).record_misses for kind in kinds)
    _WORKER_CONFIG = _WorkerConfig(
        kinds=kinds,
        policy=policy,
        act_names=act_names,
        act_names_digest=act_names_digest,
        max_row_bytes=max_row_bytes,
        max_references=max_references,
        allow_document_fallback=allow_document_fallback,
        want_misses=want_misses,
    )


def _require_worker_config() -> _WorkerConfig:
    if _WORKER_CONFIG is None:
        raise RuntimeError("Parallel citation worker was not initialized")
    return _WORKER_CONFIG


def plan_field_chunks(
    text: str,
    *,
    num_chunks: int,
    min_field_chars: int = LARGE_FIELD_CHUNK_THRESHOLD,
    halo_chars: int = DEFAULT_HALO_CHARS,
    check_congress_subheading: bool = False,
) -> list[tuple[int, int, int, int]] | None:
    """Plan paragraph-aligned ``(halo_start, halo_end, core_start, core_end)`` chunks for a large field.

    Splits core intervals strictly on paragraph breaks (``\\r?\\n[ \\t]*\\r?\\n``) so no multi-item
    USC/CFR/act-relative/report list can cross a cut from outside the halo, and attaches a
    symmetric context halo (at least ``halo_chars`` characters, snapped cleanly to paragraph/line/
    whitespace boundaries) so local lookback/lookahead rules and overlap suppression agree exactly
    with full-field scanning. Returns ``None`` when whole-field extraction should be used instead
    (including whenever a standalone Congress subheading line is present and ``bill_number`` is
    enabled).
    """
    n = len(text)
    if num_chunks < 2 or n < min_field_chars:
        return None
    if check_congress_subheading and _CONGRESS_SUBHEADING_LINE_RE.search(text) is not None:
        return None

    target = n // num_chunks
    if target < 1:
        return None

    cuts: list[int] = [0]
    for idx in range(1, num_chunks):
        ideal = idx * target
        lo = max(cuts[-1] + 1, ideal - target // 3)
        hi = min(n - 1, ideal + target // 3)
        m_right = _PARAGRAPH_BREAK_RE.search(text, ideal, hi)
        if m_right is not None:
            cut = m_right.end()
        else:
            best = -1
            for m_left in _PARAGRAPH_BREAK_RE.finditer(text, lo, ideal):
                best = m_left.end()
            if best == -1:
                continue
            cut = best
        if cuts[-1] < cut < n:
            cuts.append(cut)
    cuts.append(n)
    if len(cuts) < 3:
        return None

    chunks: list[tuple[int, int, int, int]] = []
    for idx in range(len(cuts) - 1):
        core_start = cuts[idx]
        core_end = cuts[idx + 1]
        if core_start == 0:
            halo_start = 0
        else:
            raw_hs = max(0, core_start - halo_chars)
            m_pb = _PARAGRAPH_BREAK_RE.search(text, max(0, raw_hs - 1024), raw_hs)
            if m_pb is not None:
                halo_start = m_pb.end()
            else:
                nl = text.rfind("\n", max(0, raw_hs - 512), raw_hs)
                if nl != -1:
                    halo_start = nl + 1
                else:
                    ws = text.rfind(" ", max(0, raw_hs - 256), raw_hs)
                    halo_start = (ws + 1) if ws != -1 else raw_hs

        if core_end == n:
            halo_end = n
        else:
            raw_he = min(n, core_end + halo_chars)
            m_pb = _PARAGRAPH_BREAK_RE.search(text, raw_he, min(n, raw_he + 1024))
            if m_pb is not None:
                halo_end = m_pb.start()
            else:
                nl = text.find("\n", raw_he, min(n, raw_he + 512))
                if nl != -1:
                    halo_end = nl
                else:
                    ws = text.find(" ", raw_he, min(n, raw_he + 256))
                    halo_end = ws if ws != -1 else raw_he

        chunks.append((halo_start, halo_end, core_start, core_end))
    return chunks


def extract_doc_batch_worker(
    batch: list[
        tuple[
            dict[str, str | None],
            dict[str, tuple[int, ...]] | None,
            tuple[Any, ...],
            int | None,
        ]
    ],
) -> list[tuple[list[str], str, int, bool, tuple[CitationMiss, ...]]]:
    """Extract citation evidence for a micro-batch of documents; propagates all errors fail-closed."""
    cfg = _require_worker_config()
    results: list[tuple[list[str], str, int, bool, tuple[CitationMiss, ...]]] = []
    for fields_map, page_offsets_map, extra_occurrences, document_congress in batch:
        evidence = extract_document_citation_evidence(
            fields_map,
            kinds=cfg.kinds,
            page_offsets=page_offsets_map,
            extra_occurrences=extra_occurrences,
            max_row_bytes=cfg.max_row_bytes,
            max_references=cfg.max_references,
            policy=cfg.policy,
            document_congress=document_congress,
            allow_document_fallback=cfg.allow_document_fallback,
            act_names=cfg.act_names,
            act_names_digest=cfg.act_names_digest,
            include_pinpoints=True,
        )
        results.append(
            (
                list(evidence.cited_references),
                evidence.citation_occurrences_json,
                len(evidence.occurrences),
                evidence.truncated,
                evidence.misses if cfg.want_misses else (),
            )
        )
    return results


def extract_field_chunk_worker(
    task: tuple[str, str, int, int, int, int | None],
) -> tuple[list[dict[str, Any]], list[CitationMiss]]:
    """Extract one halo-padded field chunk and return core-interval shifted occurrences and misses."""
    cfg = _require_worker_config()
    field_name, slice_text, halo_start, core_start, core_end, document_congress = task
    evidence = extract_document_citation_evidence(
        {field_name: slice_text},
        kinds=cfg.kinds,
        page_offsets=None,
        extra_occurrences=(),
        max_row_bytes=max(MAX_ROW_BYTES, len(slice_text) * 32),
        max_references=None,
        policy=cfg.policy,
        document_congress=document_congress,
        allow_document_fallback=cfg.allow_document_fallback,
        act_names=cfg.act_names,
        act_names_digest=cfg.act_names_digest,
        include_pinpoints=True,
    )
    kept_occurrences: list[dict[str, Any]] = []
    for occ in evidence.occurrences:
        abs_start = occ["span_start"] + halo_start
        if core_start <= abs_start < core_end:
            entry: dict[str, Any] = {
                "cited_reference": occ["cited_reference"],
                "source_field": field_name,
                "span_start": abs_start,
                "span_end": occ["span_end"] + halo_start,
                "matched_text": occ["matched_text"],
            }
            aliases = occ.get("cited_reference_aliases")
            if aliases:
                entry["cited_reference_aliases"] = aliases
            kept_occurrences.append(entry)

    kept_misses: list[CitationMiss] = []
    if cfg.want_misses and evidence.misses:
        for miss in evidence.misses:
            abs_start = miss.span_start + halo_start
            if core_start <= abs_start < core_end:
                kept_misses.append(
                    CitationMiss(
                        kind=miss.kind,
                        source_field=field_name,
                        span_start=abs_start,
                        span_end=miss.span_end + halo_start,
                        matched_text=miss.matched_text,
                        reason=miss.reason,
                        candidate_selector=miss.candidate_selector,
                        admitted_at_rigor=miss.admitted_at_rigor,
                        knob=miss.knob,
                    )
                )
    return kept_occurrences, kept_misses
