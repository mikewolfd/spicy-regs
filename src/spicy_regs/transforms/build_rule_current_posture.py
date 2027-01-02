"""Deterministic ``rule_current_posture`` legal-posture overlay (ss-2hld).

Synthesizes Federal Register rules, cross-docket withdrawals (including omnibus withdrawals
such as ``2025-04088``), cross-RIN rescissions (such as OCC ``2024-21560``), ``-CN``
corrections (such as FY26 IPPS ``2025-14681``), ``cra_disapproval_links``, and an explicit
nullable ``litigation_disposition`` join seam reserved for ``ss-h2sy`` (never bypassing
the ``ss-t5cr`` privacy gate).
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable, Mapping, Sequence
import json
from pathlib import Path
import re
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from spicy_regs.identifiers import RIN_PATTERN

RULE_POSTURE_OUTPUT = "rule_current_posture.parquet"

RULE_POSTURE_SCHEMA = pa.schema(
    [
        ("fr_document_number", pa.string()),
        ("rin", pa.string()),
        ("cfr_parts_json", pa.string()),
        ("current_posture", pa.string()),
        ("posture_reason", pa.string()),
        ("superseded_by_fr_doc", pa.string()),
        ("correction_fr_docs_json", pa.string()),
        ("cra_resolution_ids_json", pa.string()),
        ("litigation_disposition", pa.string()),
        ("as_of_date", pa.string()),
    ]
)

VALID_POSTURES = frozenset(
    {
        "active_published",
        "draft_under_oira_review",
        "proposed_open",
        "proposed_closed",
        "withdrawn",
        "superseded_rescinded",
        "cra_disapproved",
        "corrected",
        "litigation_status_unknown",
    }
)

_RIN_RE = re.compile(rf"\b({RIN_PATTERN})\b", re.IGNORECASE)
_FR_DOC_RE = re.compile(r"\b((?:[A-Z]\d-)?(?:19|20)\d{2}-\d{4,5})\b")
_FILE_CODE_RE = re.compile(r"\b([A-Z]{2,5}-\d{3,5}-[A-Z0-9]{1,4})\b")
_CORRECTION_RE = re.compile(r"(?:\bcorrect(?:ion|ing|ed)\b|-cn\b)", re.IGNORECASE)
_WITHDRAWAL_RE = re.compile(r"\bwithdraw(?:n|al|s|ing)?\b", re.IGNORECASE)
_RESCISSION_RE = re.compile(r"\b(?:rescind(?:s|ed|ing)?|rescission|repeal(?:s|ed|ing)?)\b", re.IGNORECASE)


def _clean(value: Any) -> str:
    return " ".join(str(value or "").split()).strip()


def _day(value: Any) -> str:
    return _clean(value)[:10]


def _canonical_json(items: Iterable[str]) -> str:
    return json.dumps(sorted(set(items)), separators=(",", ":"))


def _parse_cfr_parts(row: Mapping[str, Any]) -> list[str]:
    raw = row.get("cfr_references") or row.get("cfr_references_json") or ()
    if isinstance(raw, str):
        try:
            items = json.loads(raw)
        except json.JSONDecodeError:
            items = []
    else:
        items = list(raw)
    parts: set[str] = set()
    for item in items:
        obj = item
        if isinstance(item, str):
            try:
                obj = json.loads(item)
            except json.JSONDecodeError:
                parts.add(_clean(item))
                continue
        if isinstance(obj, Mapping):
            title = _clean(obj.get("title"))
            part = _clean(obj.get("part"))
            if title and part:
                parts.add(f"{title} CFR Part {part}")
    return sorted(p for p in parts if p and p.lower() != "none")


def _extract_rins(row: Mapping[str, Any]) -> list[str]:
    raw = row.get("regulation_id_numbers") or row.get("rins") or row.get("regulation_id_numbers_json") or ()
    if isinstance(raw, str):
        found = _RIN_RE.findall(raw)
    else:
        found = [m for val in raw for m in _RIN_RE.findall(str(val))]
    if not found:
        single = _clean(row.get("rin"))
        if _RIN_RE.fullmatch(single):
            found = [single]
    return sorted({r.upper() for r in found})


def _agency_key(row: Mapping[str, Any]) -> str:
    return _clean(row.get("agency_code") or row.get("primary_agency_code") or row.get("agency_slug")).upper()


def _file_code_stem(text: str) -> str | None:
    match = _FILE_CODE_RE.search(text)
    if not match:
        return None
    parts = match.group(1).upper().split("-")
    return f"{parts[0]}-{parts[1]}" if len(parts) >= 2 else None


def _is_correction(row: Mapping[str, Any]) -> bool:
    return bool(_clean(row.get("correction_of"))) or bool(
        _CORRECTION_RE.search(f"{_clean(row.get('action'))} {_clean(row.get('title'))}")
    )


def _is_withdrawal(row: Mapping[str, Any]) -> bool:
    return bool(_WITHDRAWAL_RE.search(f"{_clean(row.get('action'))} {_clean(row.get('title'))}"))


def _is_rescission(row: Mapping[str, Any]) -> bool:
    return bool(_RESCISSION_RE.search(f"{_clean(row.get('action'))} {_clean(row.get('title'))}"))


def derive_rule_current_postures(
    fr_rows: Sequence[Mapping[str, Any]],
    *,
    cra_links: Sequence[Mapping[str, Any]] = (),
    oira_reviews: Sequence[Mapping[str, Any]] = (),
    litigation_dispositions: Mapping[str, str] | None = None,
    as_of_date: str,
) -> list[dict[str, Any]]:
    """Compute canonical ``rule_current_posture`` rows keyed by ``fr_document_number``."""
    docs: list[dict[str, Any]] = []
    by_doc: dict[str, dict[str, Any]] = {}
    by_rin: dict[str, list[dict[str, Any]]] = defaultdict(list)
    by_agency_cfr: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    by_file_stem: dict[str, list[dict[str, Any]]] = defaultdict(list)

    for raw in fr_rows:
        num = _clean(raw.get("document_number")).upper()
        if not num:
            continue
        rins = _extract_rins(raw)
        cfr_parts = _parse_cfr_parts(raw)
        title = _clean(raw.get("title"))
        action = _clean(raw.get("action"))
        abstract = _clean(raw.get("abstract"))
        doc = {
            "num": num,
            "date": _day(raw.get("publication_date")),
            "type": _clean(raw.get("document_type") or raw.get("type")),
            "title": title,
            "action": action,
            "abstract": abstract,
            "agency": _agency_key(raw),
            "rins": rins,
            "cfr_parts": cfr_parts,
            "correction_of": _clean(raw.get("correction_of")).upper(),
            "comments_close_on": _day(raw.get("comments_close_on")),
            "stem": _file_code_stem(f"{title} {abstract}"),
            "is_withdrawal": _is_withdrawal(raw),
            "is_rescission": _is_rescission(raw),
            "is_correction": _is_correction(raw),
        }
        docs.append(doc)
        by_doc[num] = doc
        for rin in rins:
            by_rin[rin].append(doc)
        for part in cfr_parts:
            by_agency_cfr[(doc["agency"], part)].append(doc)
        if doc["stem"]:
            by_file_stem[doc["stem"]].append(doc)

    # Index CRA resolutions by target FR doc and RIN.
    cra_by_doc: dict[str, list[str]] = defaultdict(list)
    cra_by_rin: dict[str, list[str]] = defaultdict(list)
    for link in cra_links:
        status = _clean(link.get("resolution_status")).lower()
        res_id = _clean(link.get("resolution_bill_id")).lower()
        if not res_id or status != "enacted":
            continue
        target_doc = _clean(link.get("target_fr_document_number")).upper()
        target_rin = _clean(link.get("target_rin")).upper()
        if target_doc:
            cra_by_doc[target_doc].append(res_id)
        elif target_rin:
            cra_by_rin[target_rin].append(res_id)

    # Index omnibus withdrawals citing target FR docs or RINs in abstract/title.
    withdrawals_by_doc: dict[str, list[dict[str, Any]]] = defaultdict(list)
    withdrawals_by_rin: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for doc in docs:
        if not doc["is_withdrawal"]:
            continue
        blob = f"{doc['title']} {doc['abstract']}"
        for ref_doc in _FR_DOC_RE.findall(blob):
            ref_upper = ref_doc.upper()
            if ref_upper != doc["num"] and ref_upper in by_doc:
                withdrawals_by_doc[ref_upper].append(doc)
        for rin in doc["rins"] + [r.upper() for r in _RIN_RE.findall(blob)]:
            withdrawals_by_rin[rin].append(doc)

    # Index corrections pointing to prior FR doc via correction_of, RIN, or file-code stem (-CN).
    corrections_by_doc: dict[str, set[str]] = defaultdict(set)
    for doc in docs:
        if not doc["is_correction"]:
            continue
        if doc["correction_of"] and doc["correction_of"] in by_doc:
            corrections_by_doc[doc["correction_of"]].add(doc["num"])
        if doc["stem"]:
            for prior in by_file_stem[doc["stem"]]:
                if prior["num"] != doc["num"] and not prior["is_correction"] and prior["date"] <= doc["date"]:
                    corrections_by_doc[prior["num"]].add(doc["num"])
        for rin in doc["rins"]:
            for prior in by_rin[rin]:
                if prior["num"] != doc["num"] and not prior["is_correction"] and prior["date"] <= doc["date"]:
                    corrections_by_doc[prior["num"]].add(doc["num"])

    # Pending OIRA final-rule drafts (must never elevate published proposal to active final).
    pending_oira_by_rin: set[str] = set()
    for review in oira_reviews:
        if _clean(review.get("review_status")).lower() == "under review":
            rin = _clean(review.get("rin")).upper()
            if rin:
                pending_oira_by_rin.add(rin)

    lit = litigation_dispositions or {}
    results: list[dict[str, Any]] = []

    for doc in sorted(docs, key=lambda d: d["num"]):
        num = doc["num"]
        primary_rin = doc["rins"][0] if doc["rins"] else None
        cra_ids = sorted(set(cra_by_doc.get(num, []) + [rid for r in doc["rins"] for rid in cra_by_rin.get(r, [])]))
        correction_docs = sorted(corrections_by_doc.get(num, set()))
        litigation_disp = _clean(lit.get(num)) or None

        later_withdrawals = [
            w for w in withdrawals_by_doc.get(num, []) + [w for r in doc["rins"] for w in withdrawals_by_rin.get(r, [])]
            if w["num"] != num and w["date"] >= doc["date"]
        ]
        later_withdrawals.sort(key=lambda w: (w["date"], w["num"]))

        later_rescissions = [
            other
            for part in doc["cfr_parts"]
            for other in by_agency_cfr[(doc["agency"], part)]
            if other["num"] != num
            and other["is_rescission"]
            and other["date"] > doc["date"]
            and not doc["is_rescission"]
        ]
        later_rescissions.sort(key=lambda o: (o["date"], o["num"]))

        superseded_by: str | None = None
        if cra_ids:
            posture = "cra_disapproved"
            reason = f"Disapproved by enacted CRA joint resolution ({', '.join(cra_ids)})."
        elif later_withdrawals:
            superseded_by = later_withdrawals[-1]["num"]
            posture = "withdrawn"
            reason = f"Withdrawn by subsequent Federal Register document {superseded_by} ({later_withdrawals[-1]['date']})."
        elif doc["is_withdrawal"]:
            posture = "withdrawn"
            reason = "Published withdrawal notice."
        elif later_rescissions:
            superseded_by = later_rescissions[-1]["num"]
            posture = "superseded_rescinded"
            reason = f"Rescinded or repealed on the same CFR part by {superseded_by} ({later_rescissions[-1]['date']})."
        elif doc["type"].lower() == "proposed rule" and any(r in pending_oira_by_rin for r in doc["rins"]):
            posture = "draft_under_oira_review"
            reason = "Published proposed rule; follow-on draft is currently Under Review at White House OIRA (unpublished)."
        elif correction_docs:
            posture = "corrected"
            reason = f"Subsequent correction notice(s) issued: {', '.join(correction_docs)}."
        elif doc["type"].lower() == "proposed rule":
            if doc["comments_close_on"] and doc["comments_close_on"] >= as_of_date:
                posture = "proposed_open"
                reason = f"Proposed rule open for public comment through {doc['comments_close_on']}."
            else:
                posture = "proposed_closed"
                reason = "Proposed rule; verify whether a final rule or withdrawal followed."
        else:
            posture = "active_published"
            reason = "Published Federal Register document; verify current binding text in eCFR and court dockets."

        assert posture in VALID_POSTURES
        results.append(
            {
                "fr_document_number": num,
                "rin": primary_rin,
                "cfr_parts_json": _canonical_json(doc["cfr_parts"]),
                "current_posture": posture,
                "posture_reason": reason,
                "superseded_by_fr_doc": superseded_by,
                "correction_fr_docs_json": _canonical_json(correction_docs),
                "cra_resolution_ids_json": _canonical_json(cra_ids),
                "litigation_disposition": litigation_disp,
                "as_of_date": as_of_date,
            }
        )

    return results


def write_rule_current_postures(rows: Sequence[Mapping[str, Any]], output_path: Path) -> Path:
    """Write ``rule_current_posture`` Parquet with the locked Arrow schema."""
    table = pa.Table.from_pylist(list(rows), schema=RULE_POSTURE_SCHEMA)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, output_path, compression="zstd")
    return output_path


def build_rule_current_posture(
    input_dir: Path,
    *,
    as_of_date: str,
    output_dir: Path | None = None,
) -> Path:
    """Materialize ``rule_current_posture.parquet`` from snapshot tables in ``input_dir``."""
    out = (output_dir or input_dir) / RULE_POSTURE_OUTPUT
    fr_rows = pq.read_table(input_dir / "federal_register.parquet").to_pylist()
    cra_path = (output_dir or input_dir) / "cra_disapproval_links.parquet"
    cra_links = pq.read_table(cra_path).to_pylist() if cra_path.is_file() else []
    oira_path = input_dir / "oira_reviews.parquet"
    oira_reviews = pq.read_table(oira_path).to_pylist() if oira_path.is_file() else []
    rows = derive_rule_current_postures(
        fr_rows,
        cra_links=cra_links,
        oira_reviews=oira_reviews,
        litigation_dispositions=None,  # Seam reserved for ss-h2sy once ss-t5cr privacy gate clears.
        as_of_date=as_of_date,
    )
    return write_rule_current_postures(rows, out)
