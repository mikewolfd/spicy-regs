"""Mask consumer mailboxes and formatted phone numbers in public text."""

import re

_CONSUMER_DOMAIN = (
    r"@(?:(?:gmail|googlemail|yahoo|hotmail|outlook|live|msn|icloud|me|mac|"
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
    return _CONSUMER_EMAIL.sub(replacement, value) if "@" in value and _MAIL_DOMAIN.search(value) else value


_CONTROLS = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f]")
_SSN = re.compile(r"(?<!\d)\d{3}[- ]\d{2}[- ]\d{4}(?!\d)")
# Bound every token and separator. Never scan arbitrary prose looking for a suffix.
_STREET = re.compile(
    r"(?<!\w)\d{1,6}[a-z]?(?:[ \t]{1,4}[\w.'’-]{1,32}){1,6}[ \t]{1,4}"
    r"(?:st(?:reet)?|rd|road|ave(?:nue)?|blvd|boulevard|ln|lane|dr(?:ive)?|ct|court|pl(?:ace)?|"
    r"ter(?:race)?|way|cir(?:cle)?|pkwy|parkway|hwy|highway|trail|trl|pike)\b\.?"
    r"(?:[ \t]{1,4}(?:[ns][ew]?)\b)?(?:,?[ \t]{1,4}(?:apt\.?|unit|#)[ \t]{0,3}[\w-]{1,10})?",
    re.I,
)
_AGENCY = re.compile(
    r"\b(?:agency|department|dept|commission|bureau|office|EPA|DEQ|VDOT)"
    r"(?: of [a-z &-]{1,64})?(?: address)?[ \t,:.-]*$", re.I,
)


def clean_public_text(value: str) -> str:
    """Strip embedded controls before matching mailboxes. Preserve text layout."""
    return redact_consumer_emails(_CONTROLS.sub("", value))


def redact_phones(value: str) -> str:
    """Mask formatted phone numbers while retaining unformatted filing IDs."""
    return _PHONE.sub("[redacted]", value) if _PHONE_SUFFIX.search(value) else value


def clean_state_comment(value: str) -> str:
    """Mask residential lines and personal contact tokens, preserving labeled agency addresses."""
    def street(match: re.Match[str]) -> str:
        prefix = match.string[max(0, match.start() - 100):match.start()]
        if _AGENCY.search(prefix.rstrip().split("\n")[-1]):
            return match.group()
        return "[redacted]"

    value = redact_phones(clean_public_text(value))
    return _STREET.sub(street, _SSN.sub("[redacted]", value))
