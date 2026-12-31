"""Public rulemaking values. Keep original observations in the source archive or private catalog."""

from __future__ import annotations

import re
from datetime import date

from spicy_regs.transforms.html_text import strip_html_xml

# Limit a scan to one token. The left boundary prevents retrying a long local part
# from each character. Match whole domains before deciding whether to retain one.
_EMAIL = re.compile(
    r"(?<![\w.%+\-'])(?P<quotes>'*+)[\w.%+\-][\w.%+\-']*+@(?P<domain>[\w-]++(?:\.[\w-]++)++)"
)
_YEAR = re.compile(r"([0-9]{4,6})(?=-|$)")
CONTACT_FIELDS = ("first_name", "last_name", "organization")
COMMENT_TEXT_FIELDS = ("title", "comment", "comment_text", "text_content", "category", "subtype")
COMMENT_ATTACHMENT_TEXT_FIELDS = ("title", "agency_note", "description", "doc_abstract", "publication", "restrict_reason")
COMMENT_DATES = ("posted_date", "modify_date", "receive_date")
PERIOD_DATES = ("open_date", "close_date", "register_close_date", "regulations_gov_close_date")


def redact_emails(text: str, *, keep_government: bool = False) -> str:
    text = text.replace("\x00", "")
    if "@" not in text:
        return text

    def replacement(match: re.Match[str]) -> str:
        if keep_government and match["domain"].lower().endswith((".gov", ".mil")):
            return match[0]
        return match["quotes"] + "[redacted]"

    return _EMAIL.sub(replacement, text)


def document_comment(value: str | None) -> str | None:
    text = strip_html_xml(value)
    return redact_emails(text, keep_government=True) if text else None


def public_date(value, *, minimum: int = 1900):
    """Null sentinel years without changing the spelling, offset or precision of real dates."""
    if isinstance(value, date):
        year = value.year
    elif isinstance(value, str) and (match := _YEAR.match(value.strip())):
        year = int(match[1])
    else:
        return value
    return value if minimum <= year <= 2098 else None


def public_date_sql(column: str, *, minimum: int = 1900) -> str:
    """DuckDB equivalent for ISO text columns. Leave malformed dates for existing validation."""
    year = f"try_cast(regexp_extract(trim({column}), '^([0-9]{{4,6}})(-|$)', 1) AS INTEGER)"
    return f"CASE WHEN {year} NOT BETWEEN {minimum} AND 2098 THEN NULL ELSE {column} END"
