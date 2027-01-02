"""Pure deterministic hygiene helpers for Wave-2 Federal Register, Unified Agenda, and comment tables.

Preserves original published identifiers and rows while separating catch-all dockets,
normalizing ``id@YYYY-MM-DD`` Federal Register keys (preventing REF-066 date collisions),
stripping literal ``'None'`` strings in ``unified_agenda.cfr_references``, flagging sentinel
``close_date > 2030-12-31`` values, and normalizing ``-1`` attachment byte-size sentinels.
"""

from __future__ import annotations

import json
import re
from collections import defaultdict
from collections.abc import Iterable, Mapping
from datetime import date

#: Any close date strictly after this day is flagged as a distant/sentinel close date.
SENTINEL_CLOSE_DATE_CUTOFF = date(2030, 12, 31)

_CATCHALL_FRDOC_SUFFIX = "_FRDOC_0001"
_ISO_DATE_RE = re.compile(r"^(\d{4})-(\d{2})-(\d{2})(?:$|[T\s])")
_NONE_LITERALS = frozenset({"none"})


def _clean_text_token(value: object) -> str | None:
    if not isinstance(value, str):
        return None
    stripped = value.strip()
    return stripped or None


def is_catchall_frdoc_docket(
    docket_id: str | None,
    comment_on_document_id: str | None = None,
) -> bool:
    """Return True when ``docket_id`` is a catch-all ``*_FRDOC_0001`` docket with no document link.

    Rows carrying a non-empty ``comment_on_document_id`` remain attached to their specific notice
    rather than being separated as unanchored catch-all rows.
    """
    docket = _clean_text_token(docket_id)
    if docket is None or not docket.upper().endswith(_CATCHALL_FRDOC_SUFFIX):
        return False
    return _clean_text_token(comment_on_document_id) is None


def clean_cfr_references(values: object) -> list[str]:
    """Return CFR reference strings with ``None``, blank entries, and literal ``'None'`` stripped.

    Accepts either a Python iterable/list or a JSON-encoded list string. Non-list / null inputs
    yield ``[]``. Order and valid CFR reference strings are preserved verbatim (trimmed).
    """
    if values is None:
        return []
    if isinstance(values, str):
        stripped = values.strip()
        if not stripped:
            return []
        try:
            parsed = json.loads(stripped)
        except json.JSONDecodeError:
            return []
        values = parsed
    if not isinstance(values, Iterable) or isinstance(values, (str, bytes, bytearray, Mapping)):
        return []
    cleaned: list[str] = []
    for item in values:
        text = _clean_text_token(item)
        if text is None or text.lower() in _NONE_LITERALS:
            continue
        cleaned.append(text)
    return cleaned


def clean_cfr_references_json(raw_json: object) -> str:
    """Clean a serialized ``cfr_references_json`` array string, dropping literal ``'None'`` entries."""
    return json.dumps(clean_cfr_references(raw_json))


def _iso_date_prefix(value: object) -> str | None:
    if isinstance(value, date):
        return value.isoformat()
    text = _clean_text_token(value)
    if text is None:
        return None
    match = _ISO_DATE_RE.match(text)
    if match is None:
        return None
    year, month, day = int(match.group(1)), int(match.group(2)), int(match.group(3))
    try:
        return date(year, month, day).isoformat()
    except ValueError:
        return None


def normalize_fr_document_key(
    raw_id: str | None,
    publication_date: object = None,
) -> tuple[str | None, str | None]:
    """Split an optional ``id@YYYY-MM-DD`` FR key into ``(base_document_number, date_qualified_id)``.

    Raises ``ValueError`` when an embedded ``@date`` suffix disagrees with an explicit
    ``publication_date`` so REF-066 date collisions fail closed instead of merging silently.
    """
    token = _clean_text_token(raw_id)
    if token is None:
        return None, None
    embedded_date: str | None = None
    if "@" in token:
        base_raw, suffix = token.split("@", 1)
        base = base_raw.strip() or None
        embedded_date = _iso_date_prefix(suffix)
        if base is None:
            raise ValueError(f"FR document key {raw_id!r} has empty base document_number")
        if embedded_date is None:
            raise ValueError(f"FR document key {raw_id!r} has invalid @date suffix {suffix!r}")
    else:
        base = token

    explicit_date = _iso_date_prefix(publication_date)
    if embedded_date is not None and explicit_date is not None and embedded_date != explicit_date:
        raise ValueError(
            f"FR document key {raw_id!r} date {embedded_date} conflicts with publication_date {explicit_date}"
        )
    resolved_date = explicit_date or embedded_date
    qualified = f"{base}@{resolved_date}" if resolved_date is not None else None
    return base, qualified


def detect_fr_document_collisions(rows: Iterable[Mapping[str, object]]) -> list[dict[str, object]]:
    """Detect Federal Register ``document_number`` values reused across multiple publication dates.

    Covers REF-066 collision pairs where bare ``document_number`` joins conflate two distinct
    dated Federal Register notices. Returns deterministic sorted collision descriptors.
    """
    dates_by_doc: dict[str, set[str]] = defaultdict(set)
    for row in rows:
        raw_id = row.get("document_number")
        if raw_id is None:
            raw_id = row.get("id")
        base, qualified = normalize_fr_document_key(
            raw_id if isinstance(raw_id, str) else None,
            row.get("publication_date"),
        )
        if base is None or qualified is None:
            continue
        _, pub_date = qualified.split("@", 1)
        dates_by_doc[base].add(pub_date)

    collisions: list[dict[str, object]] = []
    for doc_num in sorted(dates_by_doc):
        pub_dates = sorted(dates_by_doc[doc_num])
        if len(pub_dates) > 1:
            collisions.append(
                {
                    "document_number": doc_num,
                    "publication_dates": pub_dates,
                    "date_qualified_ids": [f"{doc_num}@{d}" for d in pub_dates],
                }
            )
    return collisions


def is_sentinel_close_date(
    raw: object,
    *,
    cutoff: date = SENTINEL_CLOSE_DATE_CUTOFF,
) -> bool:
    """Return True when ``raw`` represents a real calendar date strictly after ``cutoff``.

    Flags placeholder/distant close dates (e.g., ``> 2030-12-31``) explicitly without
    silently dropping the underlying docket, document, or comment record.
    """
    iso = _iso_date_prefix(raw)
    if iso is None:
        return False
    parsed = date.fromisoformat(iso)
    return parsed > cutoff


def normalize_attachment_size(size_bytes: object) -> tuple[int | None, bool]:
    """Normalize negative attachment byte-size sentinels (e.g., ``-1``) to ``(None, True)``.

    Preserves ``0`` and positive integers verbatim with ``had_negative_sentinel=False``.
    Maps ``None`` to ``(None, False)``. Rejects booleans explicitly.
    """
    if size_bytes is None:
        return None, False
    if isinstance(size_bytes, bool):
        raise TypeError("attachment size_bytes must be an integer or None, not bool")
    if isinstance(size_bytes, int):
        value = size_bytes
    elif isinstance(size_bytes, float) and size_bytes.is_integer():
        value = int(size_bytes)
    elif isinstance(size_bytes, str):
        stripped = size_bytes.strip()
        if not stripped:
            return None, False
        value = int(stripped)
    else:
        raise TypeError(f"unsupported attachment size_bytes value: {size_bytes!r}")
    if value < 0:
        return None, True
    return value, False
