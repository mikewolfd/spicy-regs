"""Mask personal contact details and Social Security numbers in public text."""

import re

_CONSUMER_DOMAIN = (
    r"(?:@|%40)(?:(?:gmail|googlemail|yahoo|hotmail|outlook|live|msn|icloud|me|mac|"
    r"aol|protonmail|fastmail|ymail|mail|rr|juno|gmx|zoho|rocketmail)\.com|proton\.me|"
    r"(?:comcast|att|verizon|cox|sbcglobal|earthlink|bellsouth|charter|optonline|gmx)\.net)\b(?![.-]\w)"
)
_CONSUMER_EMAIL = re.compile(r"(?<![\w.+%-])[\w.+%-]{1,64}" + _CONSUMER_DOMAIN, re.I)
# Skip full token matching on long bodies without a candidate domain or four-digit phone suffix.
_MAIL_DOMAIN = re.compile(_CONSUMER_DOMAIN, re.I)
_PHONE_SUFFIX = re.compile(r"[ .-]\d{4}")
_PHONE = re.compile(
    r"(?<!\d)(?:\+?1[ .-]{0,3})?(?:\(\d{3}\)[ .-]{0,3}|\d{3}[ .-]{1,3})\d{3}[ .-]{1,3}\d{4}(?!\d)"
    r"(?:[ \t]{0,3}(?:ext\.?|x)[ \t]{0,3}\d{1,6})?", re.I
)


def redact_consumer_emails(value: str, replacement: str = "[redacted]") -> str:
    if ("@" in value or "%40" in value) and _MAIL_DOMAIN.search(value):
        return _CONSUMER_EMAIL.sub(replacement, value)
    return value


_CONTROLS = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f]")
_FORMATTED_SSN = r"\d{3}[- .]\d{2}[- .]\d{4}"
# Keep the label, even when it touches the digits. Explicit SSNs need no validity check.
_SSN = re.compile(
    r"(?:(?P<label>\b(?:ssn|ss\s*#|social\s+security|soc\.?\s*sec\.?)"
    r"(?:\s*(?:number|no\.?))?[^\w]*+)"
    rf"(?:{_FORMATTED_SSN}|\d{{9}})|(?<![\w-]){_FORMATTED_SSN})(?![\w-])",
    re.I,
)
# Bare numbers are ambiguous. In prose, spare labeled public IDs and exclude
# impossible SSA area, group and serial numbers. Keep embedded docket IDs intact.
_BARE_SSN = re.compile(
    r"(?:(?P<public_id>\b(?:f?ein|tin|filing|form|id|no|fec)\b(?:\s+number)?[^\w]*+)|(?<![\w-]))"
    r"(?!000|666|9)\d{3}(?!00)\d{2}(?!0000)\d{4}(?![\w-])",
    re.I,
)
# Bound every token and separator. Never scan arbitrary prose looking for a suffix.
_STREET = re.compile(
    r"(?<![\w.-])\d{1,6}(?:-\d{1,5})?[a-z]?"
    # A street name begins with a capital or a numbered ordinal. Years, distances
    # and court names in public comments often end in the same words as addresses.
    r"(?:[ \t]{1,4}(?!(?:in|at|and|or|to|of|the|a|an|that|this|from|down|on|feet|miles?|years?|"
    r"people|percent|supreme|federal|district|circuit|telecommunications|act|hearing|took|was|were)\b)"
    r"(?:(?-i:[A-Z])[a-z.'’-]{0,31}+|\d{1,4}(?:st|nd|rd|th))){1,5}?[ \t]{1,4}"
    r"(?:st(?:reet)?|rd|road|ave(?:nue)?|blvd|boulevard|ln|lane|dr(?:ive)?|ct|court|pl(?:ace)?|"
    r"ter(?:race)?|way|cir(?:cle)?|pkwy|parkway|hwy|highway|trail|trl|pike)\b\.?"
    r"(?:[ \t]{1,4}(?:[ns][ew]?)\b)?(?:,?[ \t]{1,4}(?:apt\.?|unit|#)[ \t]{0,3}[\w-]{1,10})?",
    re.I,
)
_AGENCY = re.compile(
    r"\b(?:agency|department|dept|commission|bureau|office|EPA|DEQ|VDOT|FCC|SEC|FTC|FDA|FERC|NRC|STB|"
    r"CFTC|CFPB|USDA|HUD|DOT|DOE|DOJ|HHS|IRS|PUC|PSC|CPUC|CARB|NYPSC|NYSDEC|TCEQ)"
    r"(?: of [a-z &-]{1,64})?(?: address)?[ \t\r\n,:.-]*+(?=\d)", re.I,
)


def clean_public_text(value: str) -> str:
    """Strip embedded controls before matching mailboxes. Preserve text layout."""
    return redact_consumer_emails(_CONTROLS.sub("", value))


_AGENCY_LINE = re.compile(
    r"\b(?:agency|office|government|contracting office|help desk|switchboard)"
    r"(?:[ \t]{1,4}(?:phone|telephone|desk|line|tel\.?|fax|number|poc)){0,2}[ \t:.-]{0,6}$", re.I,
)


def redact_phones(value: str, *, preserve_agency_lines: bool = False) -> str:
    """Mask formatted phone numbers while retaining unformatted filing IDs."""
    if not _PHONE_SUFFIX.search(value):
        return value
    if not preserve_agency_lines:
        return _PHONE.sub("[redacted]", value)

    def replace(match: re.Match[str]) -> str:
        # Only a label directly attached to this number qualifies. A nearby
        # agency email does not establish that a second phone is official.
        prefix = value[max(0, match.start() - 64):match.start()]
        return match.group() if _AGENCY_LINE.search(prefix) else "[redacted]"

    return _PHONE.sub(replace, value)


def clean_public_tokens(value: str) -> str:
    """Remove personal identifiers even in fields where an office street is public."""
    return _SSN.sub(r"\g<label>[redacted]", redact_phones(clean_public_text(value)))


def clean_public_narrative(value: str) -> str:
    """Mask residential lines and personal contact tokens, preserving labeled agency addresses."""
    value = clean_public_tokens(value)
    value = _BARE_SSN.sub(lambda m: m.group() if m["public_id"] else "[redacted]", value)
    if not _STREET.search(value):
        return value
    # Collect labeled address offsets once, even in a long list of addresses.
    official = {label.end() for label in _AGENCY.finditer(value)}
    return _STREET.sub(lambda m: m.group() if m.start() in official else "[redacted]", value)


# Public comments and campaign filing narratives share the same token rules.
clean_state_comment = clean_public_narrative
