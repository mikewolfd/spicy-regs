"""Deterministic Congressional Review Act (5 U.S.C. 801) disapproval-resolution linker.

Extracts target Federal Register document numbers, FR citations, RINs, and agency codes
from joint resolutions in ``congress_bills``, ``laws``, and ``bill_sections`` / ``law_sections``.
Non-CRA joint resolutions (continuing resolutions, constitutional amendments, war-powers)
and ordinary bills mentioning 5 U.S.C. 801 are explicitly excluded.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path
import re
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from spicy_regs.identifiers import RIN_PATTERN

CRA_LINKS_OUTPUT = "cra_disapproval_links.parquet"
STATUTORY_BASIS = "5 U.S.C. 801"

CRA_LINKS_SCHEMA = pa.schema(
    [
        ("resolution_bill_id", pa.string()),
        ("congress", pa.int32()),
        ("law_number", pa.string()),
        ("resolution_status", pa.string()),
        ("target_fr_document_number", pa.string()),
        ("target_rin", pa.string()),
        ("target_fr_citation", pa.string()),
        ("target_agency_code", pa.string()),
        ("match_method", pa.string()),
        ("evidence_excerpt", pa.string()),
        ("statutory_basis", pa.string()),
    ]
)

_JOINT_RES_ID_RE = re.compile(r"^(\d+)-(hjres|sjres)-(\d+)$", re.IGNORECASE)
_CRA_TITLE_RE = re.compile(
    r"providing\s+for\s+congressional\s+disapproval\s+under\s+chapter\s+8\s+of\s+title\s+5",
    re.IGNORECASE,
)
_CRA_BODY_RE = re.compile(
    r"(?:chapter\s+8\s+of\s+title\s+5|5\s*u\.?s\.?c\.?\s*(?:§\s*)?801\b)",
    re.IGNORECASE,
)
_NO_FORCE_RE = re.compile(
    r"such\s+rule\s+shall\s+have\s+no\s+force\s+or\s+effect",
    re.IGNORECASE,
)
_FR_DOC_RE = re.compile(r"\b((?:[A-Z]\d-)?(?:19|20)\d{2}-\d{4,5})\b")
_FR_CITE_RE = re.compile(r"\b(\d{2,3})\s+(?:FR|Fed\.?\s*Reg\.?)\s+(\d{1,5})\b", re.IGNORECASE)
_RIN_RE = re.compile(rf"\b({RIN_PATTERN})\b", re.IGNORECASE)
_EXCLUDED_NON_CRA_RE = re.compile(
    r"\b(?:continuing\s+appropriations|proposing\s+an\s+amendment\s+to\s+the\s+constitution|war\s+powers|directing\s+the\s+removal\s+of\s+united\s+states\s+armed\s+forces|national\s+emergency\s+declared)\b",
    re.IGNORECASE,
)


def _clean_text(value: Any) -> str:
    return " ".join(str(value or "").split()).strip()


def _normalize_fr_citation(text: str) -> str | None:
    match = _FR_CITE_RE.search(text)
    if not match:
        return None
    return f"{int(match.group(1))} FR {int(match.group(2))}"


def is_cra_disapproval_resolution(
    bill_id: str,
    title: str,
    body_text: str = "",
) -> bool:
    """Return True only for H.J.Res./S.J.Res. Congressional Review Act disapproval resolutions."""
    if not _JOINT_RES_ID_RE.match(bill_id.strip()):
        return False
    combined = f"{title}\n{body_text}"
    if _EXCLUDED_NON_CRA_RE.search(title):
        return False
    if _CRA_TITLE_RE.search(title):
        return True
    return bool(_CRA_BODY_RE.search(combined) and _NO_FORCE_RE.search(combined))


def derive_resolution_status(
    law_number: str | None,
    latest_action_text: str,
) -> str:
    """Normalize CRA joint resolution status deterministically."""
    if law_number and law_number.strip():
        return "enacted"
    action = latest_action_text.lower()
    if "became public law" in action:
        return "enacted"
    if "vetoed" in action or "veto" in action:
        return "vetoed"
    if "failed" in action or "rejected" in action or "sustained" in action:
        return "failed"
    if "presented to president" in action or "cleared for white house" in action:
        return "passed_both"
    if "passed senate" in action or "passed house" in action or "agreed to in" in action:
        return "passed_one_chamber"
    return "introduced"


def _excerpt(text: str, start: int = 0, limit: int = 240) -> str:
    clean = _clean_text(text)
    if not clean:
        return ""
    head = max(0, start - 60)
    return clean[head : head + limit]


def _build_fr_indexes(
    fr_rows: Sequence[Mapping[str, Any]],
) -> tuple[dict[str, Mapping[str, Any]], dict[str, Mapping[str, Any]], dict[str, list[Mapping[str, Any]]]]:
    by_doc: dict[str, Mapping[str, Any]] = {}
    by_cite: dict[str, Mapping[str, Any]] = {}
    by_rin: dict[str, list[Mapping[str, Any]]] = {}
    for row in fr_rows:
        doc = _clean_text(row.get("document_number")).upper()
        if not doc:
            continue
        by_doc[doc] = row
        vol = _clean_text(row.get("volume"))
        start_page = _clean_text(row.get("start_page"))
        if vol.isdigit() and start_page.isdigit():
            by_cite[f"{int(vol)} FR {int(start_page)}"] = row
        rins_raw = row.get("rins") or row.get("regulation_id_numbers") or ()
        if isinstance(rins_raw, str):
            rins = [r.upper() for r in _RIN_RE.findall(rins_raw)]
        else:
            rins = [_clean_text(r).upper() for r in rins_raw if _clean_text(r)]
        for rin in rins:
            by_rin.setdefault(rin, []).append(row)
    return by_doc, by_cite, by_rin


def _pick_agency_code(row: Mapping[str, Any] | None, fallback: str = "") -> str | None:
    if row:
        code = _clean_text(row.get("agency_code") or row.get("primary_agency_code")).upper()
        if code:
            return code
    return fallback.strip().upper() or None


def _pick_rin(row: Mapping[str, Any] | None, found_rin: str | None) -> str | None:
    if found_rin:
        return found_rin.upper()
    if not row:
        return None
    raw = row.get("rins") or row.get("regulation_id_numbers") or ()
    if isinstance(raw, str):
        matches = _RIN_RE.findall(raw)
        return matches[0].upper() if matches else None
    for value in raw:
        cleaned = _clean_text(value).upper()
        if _RIN_RE.fullmatch(cleaned):
            return cleaned
    return None


def _match_target_rule(
    combined_text: str,
    by_doc: Mapping[str, Mapping[str, Any]],
    by_cite: Mapping[str, Mapping[str, Any]],
    by_rin: Mapping[str, Sequence[Mapping[str, Any]]],
    gao_by_cite: Mapping[str, Mapping[str, Any]],
) -> tuple[str | None, str | None, str | None, str | None, str, str]:
    fr_doc_match = _FR_DOC_RE.search(combined_text)
    cite_match = _FR_CITE_RE.search(combined_text)
    rin_match = _RIN_RE.search(combined_text)

    extracted_cite = _normalize_fr_citation(combined_text)
    extracted_rin = rin_match.group(1).upper() if rin_match else None

    if fr_doc_match:
        doc_id = fr_doc_match.group(1).upper()
        row = by_doc.get(doc_id)
        if row is not None:
            vol = _clean_text(row.get("volume"))
            page = _clean_text(row.get("start_page"))
            cite = extracted_cite or (f"{int(vol)} FR {int(page)}" if vol.isdigit() and page.isdigit() else None)
            return (
                doc_id,
                _pick_rin(row, extracted_rin),
                cite,
                _pick_agency_code(row),
                "fr_doc_number",
                _excerpt(combined_text, fr_doc_match.start()),
            )

    if extracted_cite:
        row = by_cite.get(extracted_cite)
        if row is not None:
            return (
                _clean_text(row.get("document_number")).upper(),
                _pick_rin(row, extracted_rin),
                extracted_cite,
                _pick_agency_code(row),
                "fr_citation",
                _excerpt(combined_text, cite_match.start() if cite_match else 0),
            )
        gao = gao_by_cite.get(extracted_cite)
        if gao is not None:
            gao_rins = gao.get("major_rule_rins") or ()
            rin = extracted_rin or (str(gao_rins[0]).upper() if gao_rins else None)
            return (
                None,
                rin,
                extracted_cite,
                _pick_agency_code(None, str(gao.get("major_rule_agency") or "")),
                "gao_major_rule",
                _excerpt(combined_text, cite_match.start() if cite_match else 0),
            )

    if extracted_rin:
        candidates = by_rin.get(extracted_rin, ())
        # Only link uniquely when one published final rule exists under that RIN.
        finals = [r for r in candidates if str(r.get("document_type") or "").strip().lower() == "rule"]
        chosen = finals[-1] if len(finals) == 1 else (candidates[-1] if len(candidates) == 1 else None)
        if chosen is not None:
            return (
                _clean_text(chosen.get("document_number")).upper(),
                extracted_rin,
                extracted_cite,
                _pick_agency_code(chosen),
                "rin",
                _excerpt(combined_text, rin_match.start() if rin_match else 0),
            )
        return (
            None,
            extracted_rin,
            extracted_cite,
            None,
            "rin",
            _excerpt(combined_text, rin_match.start() if rin_match else 0),
        )

    return (
        None,
        None,
        extracted_cite,
        None,
        "unresolved",
        _excerpt(combined_text),
    )


def extract_cra_disapproval_links(
    bills: Iterable[Mapping[str, Any]],
    *,
    laws: Sequence[Mapping[str, Any]] = (),
    bill_texts_by_id: Mapping[str, str] | None = None,
    fr_rows: Sequence[Mapping[str, Any]] = (),
    gao_rows: Sequence[Mapping[str, Any]] = (),
) -> list[dict[str, Any]]:
    """Build deterministic CRA disapproval links sorted by (congress, resolution_bill_id)."""
    texts = bill_texts_by_id or {}
    law_by_bill: dict[str, Mapping[str, Any]] = {}
    for law in laws:
        bid = _clean_text(law.get("bill_id")).lower()
        if bid:
            law_by_bill[bid] = law

    by_doc, by_cite, by_rin = _build_fr_indexes(fr_rows)
    gao_by_cite: dict[str, Mapping[str, Any]] = {}
    for gao in gao_rows:
        for cite_raw in gao.get("major_rule_fr_citations") or ():
            norm = _normalize_fr_citation(str(cite_raw))
            if norm:
                gao_by_cite[norm] = gao

    links: list[dict[str, Any]] = []
    for bill in bills:
        bill_id = _clean_text(bill.get("bill_id")).lower()
        title = _clean_text(bill.get("title"))
        body = _clean_text(texts.get(bill_id, ""))
        if not is_cra_disapproval_resolution(bill_id, title, body):
            continue
        id_match = _JOINT_RES_ID_RE.match(bill_id)
        assert id_match is not None
        congress = int(bill.get("congress") or id_match.group(1))
        law = law_by_bill.get(bill_id)
        law_number = _clean_text(bill.get("public_law_number") or (law.get("law_number") if law else "")) or None
        status = derive_resolution_status(law_number, _clean_text(bill.get("latest_action_text")))
        combined = f"{title}. {body}".strip()
        target_doc, target_rin, target_cite, target_agency, method, excerpt = _match_target_rule(
            combined,
            by_doc,
            by_cite,
            by_rin,
            gao_by_cite,
        )
        links.append(
            {
                "resolution_bill_id": bill_id,
                "congress": congress,
                "law_number": law_number,
                "resolution_status": status,
                "target_fr_document_number": target_doc,
                "target_rin": target_rin,
                "target_fr_citation": target_cite,
                "target_agency_code": target_agency,
                "match_method": method,
                "evidence_excerpt": excerpt or None,
                "statutory_basis": STATUTORY_BASIS,
            }
        )

    links.sort(key=lambda row: (row["congress"], row["resolution_bill_id"]))
    return links


def write_cra_disapproval_links(rows: Sequence[Mapping[str, Any]], output_path: Path) -> Path:
    """Write ``cra_disapproval_links`` Parquet with the locked Arrow schema."""
    table = pa.Table.from_pylist(list(rows), schema=CRA_LINKS_SCHEMA)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, output_path, compression="zstd")
    return output_path


def build_cra_disapproval_links(
    input_dir: Path,
    output_dir: Path | None = None,
) -> Path:
    """Materialize ``cra_disapproval_links.parquet`` from snapshot tables in ``input_dir``."""
    out = (output_dir or input_dir) / CRA_LINKS_OUTPUT
    bills = pq.read_table(input_dir / "congress_bills.parquet").to_pylist()
    laws = (
        pq.read_table(input_dir / "laws.parquet").to_pylist()
        if (input_dir / "laws.parquet").is_file()
        else []
    )
    fr_rows = (
        pq.read_table(input_dir / "federal_register.parquet").to_pylist()
        if (input_dir / "federal_register.parquet").is_file()
        else []
    )
    gao_rows = (
        pq.read_table(input_dir / "gao_reports.parquet").to_pylist()
        if (input_dir / "gao_reports.parquet").is_file()
        else []
    )
    bill_texts: dict[str, str] = {}
    sections_path = input_dir / "bill_sections.parquet"
    if sections_path.is_file():
        for sec in pq.read_table(sections_path, columns=["bill_id", "body"]).to_pylist():
            bid = _clean_text(sec.get("bill_id")).lower()
            if bid:
                bill_texts[bid] = f"{bill_texts.get(bid, '')} {_clean_text(sec.get('body'))}".strip()
    rows = extract_cra_disapproval_links(
        bills,
        laws=laws,
        bill_texts_by_id=bill_texts,
        fr_rows=fr_rows,
        gao_rows=gao_rows,
    )
    return write_cra_disapproval_links(rows, out)
