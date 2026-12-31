"""Public LDA text and contact rules shared by new filings and native history."""

import re
from typing import Literal

from spicy_regs.transforms.html_text import _decode_charrefs_once, strip_html_xml
from spicy_regs.transforms.public_contacts import clean_public_text

# Repair only byte sequences that round-trip as a single UTF-8 character. A whole-field
# codec conversion would corrupt good Unicode next to a damaged punctuation mark.
_MISDECODED = re.compile(r"[ÃÂ].|â..|ðŸ..")
_MARKUP = re.compile(r"</?(?:br|p|span|div|b|i|a|li|ul|ol|em|strong|script|style|font|table|tr|td)\b[^>]*>", re.I)
_SOLO = re.compile(
    r"\b(?:self[- ]?employed|sole propriet(?:or|orship)|solo(?: practitioner)?|(?:individual|independent) lobbyist)\b"
    r"|^\s*individual\.?\s*$", re.I
)
RegistrantRole = Literal["solo", "firm"]
_FIRM_DESCRIPTION = re.compile(
    r"\b(?:firm|association|utilit(?:y|ies)|non[- ]?profit|corporation|company|organization|"
    r"university|college|hospital)\b", re.I
)
_RESIDENTIAL = re.compile(r"\b(?:apt|apartment|condo(?:minium)?)\b|\bapt(?=\d)", re.I)
_UNIT = re.compile(r"\bunit(?:\b|(?=\d))", re.I)
_OFFICE = re.compile(r"\b(?:suite|ste|office|floor|fl)\b", re.I)
_INDUSTRIAL = re.compile(r"\b(?:industrial|warehouse|business park|enterprise drive)\b", re.I)
_FIRM = re.compile(
    r"\b(?:L\.?L\.?[CP]|PLLC|PLLP|PLC|LLLP|P\.?A\.?|P\.?C|INC(?:ORPORATED)?|CORP(?:ORATION)?|"
    r"COMPANY|COMPANIES|CO|LTD|GROUP|ASSOCIATES|ASSOCIATION|ASSN|ASSOC|PARTNERS|CHAMBER|FIRM|"
    r"CONSULTING|CONSULTANTS|ADVISORS|SOLUTIONS|STRATEGIES|STRATEGIC|POLICY|PUBLIC|GOVERNMENT|"
    r"RELATIONS|AFFAIRS|ADVOCACY|SERVICES|COMMUNICATIONS|LAW|CENTER|BANK|UNIVERSITY|COUNCIL|"
    r"FOUNDATION|COALITION|NETWORK|INSTITUTE|SOCIETY|ALLIANCE|DEVELOPMENT|INTERNATIONAL|ENTERPRISES|"
    r"MANAGEMENT|UNION|COMMITTEE|FEDERATION|ENERGY|ELECTRIC|UTILITY|WIRELESS|CLUB|CAUSE|AMERICA|"
    r"AMERICAN|NATIONAL|USA|METALS|BLUE\s+CROSS|HEALTH|SYSTEMS|INSURANCE|AIRLINES|MOTORS|ATOMICS|"
    r"GROWERS|COLLEGE|HOSPITAL|TRUST|CAPITAL|VENTURES|GLOBAL|TECHNOLOGIES|PRODUCTS|OF|FOR|AND|THE)\b|&", re.I
)
_PERSON = re.compile(r"[^\W\d_][^\W\d_.'’-]*(?:[.'’-][^\W\d_]*)*")
_HONORIFIC = re.compile(r"^(?:mr|ms|mrs|dr)\.?\s+", re.I)
_NICKNAME = re.compile(rf"\({_PERSON.pattern}\)")
# Keep keys, codes, URLs and source hashes out of text normalization.
_TEXT = frozenset({
    "name", "registrant_name", "client_name", "posted_by_name", "description", "general_description",
    "foreign_entity_issues", "covered_position", "first_name", "middle_name", "last_name", "nickname",
    "prefix", "suffix", "address", "address_1", "address_2", "address_3", "address_4", "city", "ppb_city",
    "registrant_address_1", "registrant_address_2", "registrant_city", "registrant_country", "registrant_ppb_country",
})


def _repair(match: re.Match[str]) -> str:
    fragment = match.group()
    for encoding in ("cp1252", "latin1"):
        try:
            decoded = fragment.encode(encoding).decode("utf-8")
            return fragment if any("\x80" <= ch <= "\x9f" for ch in decoded) else decoded
        except UnicodeError:
            continue
    return fragment


def _clean(value: str) -> str:
    value = value.replace("\x00", "")
    # Complete entity references only (preserve literal ampersands in firm names).
    while "&" in value and ";" in value:
        decoded = _decode_charrefs_once(value)
        if decoded == value:
            break
        value = decoded
    if "<" in value and _MARKUP.search(value):
        value = strip_html_xml(value) or ""
    # Each successful repair shortens the string. Finish multiple rounds of corruption
    # now so that carrying the same row forward a second time cannot change it again.
    while (repaired := _MISDECODED.sub(_repair, value)) != value:
        value = repaired
    return clean_public_text(value.replace("\xa0", " ").replace("\u200b", "").replace("\ufeff", ""))


def registrant_role(description: str | None) -> RegistrantRole | None:
    """Use self-identification first, including a sole proprietor describing their firm."""
    if not description:
        return None
    description = _clean(description)
    if _SOLO.search(description):
        return "solo"
    if _FIRM_DESCRIPTION.search(description):
        return "firm"
    return None


def _personal_name(name: str) -> bool:
    tokens = _HONORIFIC.sub("", name.strip()).replace(",", " ").split()
    parts = [token for token in tokens if not _NICKNAME.fullmatch(token)]
    return 2 <= len(parts) <= 4 and all(_PERSON.fullmatch(part) for part in parts)


def _contact(row: dict, *, profile: bool, role: RegistrantRole | None) -> None:
    name = row.get("name" if profile else "registrant_name") or ""
    role = role or registrant_role(row.get("description"))
    lines = ("address_1", "address_2", "address_3", "address_4") if profile else (
        "registrant_address_1", "registrant_address_2"
    )
    street = " ".join(row.get(k) or "" for k in lines)
    explicit_solo = role == "solo" or _SOLO.search(name)
    office = _OFFICE.search(street)
    # A suite is positive business evidence. A unit alone can also be a campus or industrial address.
    business = office or role == "firm" or _FIRM.search(name) or _INDUSTRIAL.search(street)
    solo = explicit_solo or (not business and _personal_name(name))
    residential = _RESIDENTIAL.search(street) or (_UNIT.search(street) and (explicit_solo or not business))
    if residential or (solo and not office):
        for key in lines:
            row[key] = None
    if profile and (solo or residential):
        row["contact_telephone"] = None


def clean_lobbying_text(dataset: str, row: dict, *, role: RegistrantRole | None = None) -> None:
    """Clean a newly materialized public row in place, including both copies of activity text."""
    for key, value in row.items():
        if isinstance(value, str) and (key in _TEXT or key.endswith("_display")):
            row[key] = _clean(value)
    for key in ("lobbying_activities", "government_entities"):
        for entry in row.get(key) or ():
            if entry:
                for field in ("description", "general_issue_code_display", "name"):
                    if entry.get(field):
                        entry[field] = _clean(entry[field])
    if dataset in {"lobbying_filings", "lobbying_registrants"}:
        _contact(row, profile=dataset == "lobbying_registrants", role=role)
