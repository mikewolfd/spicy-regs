"""Offline, fail-closed ``rule_litigation_dispositions`` builder for ``ss-h2sy``.

Strictly gated behind ``ss-t5cr``:
- MUST NOT be wired to live R2 publication or DDK ``rowSearch``/``all-titles`` indexing
  until ``ss-t5cr`` completes live R2 scrubbing and republish.
- Fail-closed privacy invariant: raises ``ValueError`` if ``blocked`` is absent from a
  cluster row, admits ONLY rows where ``blocked is False`` (exact Python bool), excludes
  non-federal courts, drops all ``firms``/``attorneys``/``parties`` fields, and scrubs
  contact tokens from any retained excerpt text.
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterable, Mapping
from typing import Any

from spicy_regs.identifiers import RIN_PATTERN
from spicy_regs.transforms.public_contacts import clean_public_text, redact_phones

FEDERAL_APPELLATE_COURTS: frozenset[str] = frozenset(
    {
        "scotus",
        "cadc",
        "cafc",
        "ca1",
        "ca2",
        "ca3",
        "ca4",
        "ca5",
        "ca6",
        "ca7",
        "ca8",
        "ca9",
        "ca10",
        "ca11",
    }
)

DISPOSITION_PRIORITY: Mapping[str, int] = {
    "vacated": 5,
    "set_aside": 4,
    "enjoined": 3,
    "stayed": 2,
    "remanded": 1,
}

_FR_DOC_RE = re.compile(r"\b((?:19|20)\d{2}-\d{4,5})\b")
_RIN_RE = re.compile(rf"\b({RIN_PATTERN})\b")
_CFR_RE = re.compile(
    r"\b(\d{1,2})\s+C\.?F\.?R\.?\s+(?:(?:part|pt\.?)\s*)?(\d+)(?:\.\d+)?\b",
    re.IGNORECASE,
)

# Reject pleadings/requests/denials describing non-operative disposition mentions.
_NON_DISPOSITION_RE = re.compile(
    r"\b(?:"
    r"seek(?:s|ing)?\s+(?:to\s+)?(?:vacat\w*|set\s+aside|stay\w*|enjoin\w*|remand\w*)|"
    r"move[sd]?\s+(?:to\s+)?(?:vacat\w*|set\s+aside|stay\w*|enjoin\w*|remand\w*)|"
    r"motion\s+(?:to|for)\s+(?:a\s+|the\s+)?(?:vacat\w*|set\s+aside|stay\w*|preliminary\s+injunction|remand\w*)|"
    r"ask(?:s|ed|ing)?\s+(?:the\s+)?court\s+to\s+(?:vacat\w*|set\s+aside|stay\w*|enjoin\w*|remand\w*)|"
    r"deni(?:ed|es)\s+(?:the\s+)?(?:motion\s+(?:to|for)\s+(?:a\s+|the\s+)?)?(?:vacat\w*|stay\w*|injunction|remand\w*)|"
    r"(?:is|was|are|were)\s+denied|"
    r"declin(?:ed|es)\s+to\s+(?:vacat\w*|set\s+aside|stay\w*|enjoin\w*|remand\w*)|"
    r"request(?:s|ed|ing)?\s+(?:a\s+)?(?:vacatur|stay|remand|injunction)|"
    r"petitions?\s+(?:for\s+review\s+)?denied|"
    r"not\s+vacated|not\s+stayed|not\s+enjoined"
    r")\b",
    re.IGNORECASE,
)

# Order matters: highest-impact operative disposition wins on tie.
_OPERATIVE_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("vacated", re.compile(r"\b(?:is|are|was|were|hereby)\s+(?:vacated|unlawful\s+and\s+vacated)\b|\bvacat(?:e[sd]?|ing)\s+(?:the\s+)?(?:final\s+)?(?:rule|regulation|order|mandate)\b", re.IGNORECASE)),
    ("set_aside", re.compile(r"\b(?:is|are|was|were|hereby)\s+set\s+aside\b|\bset(?:s|ting)?\s+aside\s+(?:the\s+)?(?:final\s+)?(?:rule|regulation|order)\b", re.IGNORECASE)),
    ("enjoined", re.compile(r"\b(?:is|are|was|were|hereby)\s+(?:preliminarily\s+|permanently\s+)?enjoined\b|\b(?:preliminarily|permanently)\s+enjoin(?:s|ed|ing)\s+(?:the\s+)?(?:rule|regulation|enforcement|agency)\b", re.IGNORECASE)),
    ("stayed", re.compile(r"\b(?:is|are|was|were|hereby)\s+stayed\b|\bstay(?:s|ed|ing)\s+(?:the\s+)?(?:effective\s+date|final\s+rule|rule|regulation)\b|\bgrant(?:s|ed|ing)?\s+(?:a\s+|the\s+)?stay\b", re.IGNORECASE)),
    ("remanded", re.compile(r"\b(?:is|are|was|were|hereby)\s+remanded\b|\bremand(?:s|ed|ing)\s+(?:the\s+)?(?:rule|regulation|order|matter)\b", re.IGNORECASE)),
)

# Fields strictly banned from ever entering output or excerpts.
_FORBIDDEN_CONTACT_KEYS = frozenset({"firms", "firms_json", "attorneys", "attorneys_json", "parties", "parties_json"})
_EMAIL_CHECK_RE = re.compile(r"\b[\w.+-]+@[\w.-]+\.[A-Za-z]{2,}\b")
_SENTENCE_SPLIT_RE = re.compile(r"(?<=[.!?])\s+|\n+")


def _scrub_excerpt(text: str) -> str:
    cleaned = redact_phones(clean_public_text(text))
    cleaned = _EMAIL_CHECK_RE.sub("[redacted]", cleaned)
    return re.sub(r"\s+", " ", cleaned).strip()[:360]


def _extract_disposition(text: str) -> tuple[str, str] | None:
    """Return ``(disposition, scrubbed_sentence)`` only for operative holdings."""
    for sentence in _SENTENCE_SPLIT_RE.split(text):
        snippet = sentence.strip()
        if not snippet or _NON_DISPOSITION_RE.search(snippet):
            continue
        for disposition, pattern in _OPERATIVE_PATTERNS:
            if pattern.search(snippet):
                return disposition, _scrub_excerpt(snippet)
    return None


def _is_verified_federal_cluster(cluster: Mapping[str, Any]) -> bool:
    """Fail-closed admission gate for CourtListener opinion cluster rows."""
    if "blocked" not in cluster:
        raise ValueError(f"cluster {cluster.get('cluster_id')!r} missing required 'blocked' column (ss-t5cr fail-closed gate)")
    if cluster["blocked"] is not False:
        return False
    is_federal = cluster.get("court_is_federal")
    court_id = str(cluster.get("court_id") or "").strip().lower()
    if is_federal is True:
        return True
    if is_federal is False:
        return False
    return court_id in FEDERAL_APPELLATE_COURTS


def _extract_rule_refs(text: str) -> tuple[list[str], list[str], list[str]]:
    fr_docs = sorted(set(_FR_DOC_RE.findall(text)))
    rins = sorted(set(match.upper() for match in _RIN_RE.findall(text)))
    cfr_parts = sorted({f"{int(title)}-cfr-{part}" for title, part in _CFR_RE.findall(text)})
    return fr_docs, rins, cfr_parts


def build_rule_litigation_dispositions(
    clusters: Iterable[Mapping[str, Any]],
    *,
    opinion_texts: Mapping[str, str] | None = None,
) -> list[dict[str, Any]]:
    """Build deterministic ``rule_litigation_dispositions`` rows from ``blocked=FALSE`` clusters only.

    Raises ``ValueError`` if any cluster omits the ``blocked`` column. Drops ``blocked=True``,
    ``blocked=None``, non-bool ``blocked``, non-federal courts, and non-disposition prose mentions.
    """
    texts = opinion_texts or {}
    rows: list[dict[str, Any]] = []
    seen_keys: set[tuple[str, str, str, str]] = set()

    for cluster in clusters:
        if not _is_verified_federal_cluster(cluster):
            continue

        cluster_id = str(cluster.get("cluster_id") or "").strip()
        if not cluster_id:
            continue

        # Never read or propagate forbidden firm/attorney/party contact fields.
        disposition_text = " ".join(
            str(cluster.get(col) or "")
            for col in ("disposition", "procedural_history", "posture", "summary", "syllabus")
            if col not in _FORBIDDEN_CONTACT_KEYS
        )
        body_text = str(texts.get(cluster_id) or "")
        combined_text = f"{disposition_text}\n{body_text}".strip()
        if not combined_text:
            continue

        extracted = _extract_disposition(disposition_text) or _extract_disposition(body_text)
        if extracted is None:
            continue
        disposition, excerpt = extracted

        fr_docs, rins, cfr_parts = _extract_rule_refs(combined_text)
        # Allow explicit structured targets if passed by an already-verified citation join.
        explicit_fr = str(cluster.get("target_fr_document_number") or "").strip()
        explicit_rin = str(cluster.get("target_rin") or "").strip().upper()
        if explicit_fr and explicit_fr not in fr_docs:
            fr_docs = sorted({*fr_docs, explicit_fr})
        if explicit_rin and explicit_rin not in rins:
            rins = sorted({*rins, explicit_rin})
        if not fr_docs and not rins and not cfr_parts:
            continue

        case_name = _scrub_excerpt(str(cluster.get("case_name") or ""))
        citation = _scrub_excerpt(str(cluster.get("citation") or ""))
        court_id = str(cluster.get("court_id") or "").strip().lower()
        decision_date = str(cluster.get("date_filed") or "").strip()[:10]

        targets = fr_docs or [""]
        rin_targets = rins or [""]
        for fr_doc in targets:
            for rin in rin_targets:
                dedupe_key = (cluster_id, fr_doc, rin, disposition)
                if dedupe_key in seen_keys:
                    continue
                seen_keys.add(dedupe_key)
                rows.append(
                    {
                        "cluster_id": cluster_id,
                        "court_id": court_id,
                        "case_name": case_name,
                        "citation": citation,
                        "decision_date": decision_date,
                        "fr_document_number": fr_doc or None,
                        "rin": rin or None,
                        "cfr_parts_json": json.dumps(cfr_parts),
                        "disposition": disposition,
                        "evidence_excerpt": excerpt,
                        "blocked_verified": False,
                        "source_table": "court_opinion_clusters",
                    }
                )

    rows.sort(
        key=lambda r: (
            r["fr_document_number"] or "",
            r["rin"] or "",
            -DISPOSITION_PRIORITY.get(r["disposition"], 0),
            r["decision_date"],
            r["cluster_id"],
        ),
        reverse=False,
    )
    return rows


def summarize_disposition_for_rule_posture(
    dispositions: Iterable[Mapping[str, Any]],
    *,
    fr_document_number: str | None = None,
    rin: str | None = None,
) -> dict[str, str | None] | None:
    """Return the highest-priority verified disposition matching ``c7-rules-ui``'s ``rule_current_posture`` seam."""
    if not fr_document_number and not rin:
        return None
    norm_fr = fr_document_number.strip() if fr_document_number else None
    norm_rin = rin.strip().upper() if rin else None

    matches = [
        row
        for row in dispositions
        if row.get("blocked_verified") is False
        and (
            (norm_fr and row.get("fr_document_number") == norm_fr)
            or (norm_rin and row.get("rin") == norm_rin)
        )
    ]
    if not matches:
        return None

    best = max(
        matches,
        key=lambda r: (
            DISPOSITION_PRIORITY.get(str(r.get("disposition") or ""), 0),
            str(r.get("decision_date") or ""),
            str(r.get("cluster_id") or ""),
        ),
    )
    return {
        "litigation_disposition": str(best["disposition"]),
        "litigation_case_name": str(best.get("case_name") or "") or None,
        "litigation_citation": str(best.get("citation") or "") or None,
        "litigation_decision_date": str(best.get("decision_date") or "") or None,
        "litigation_cluster_id": str(best.get("cluster_id") or "") or None,
    }
