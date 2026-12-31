"""Mask consumer mailboxes and formatted phone numbers in public text."""

import re

_CONSUMER_DOMAIN = (
    r"@(?:(?:gmail|googlemail|yahoo|hotmail|outlook|live|msn|icloud|me|mac|"
    r"aol|protonmail|fastmail|ymail|mail)\.com|proton\.me|comcast\.net|att\.net|verizon\.net|cox\.net)\b(?![.-]\w)"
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


def clean_public_text(value: str) -> str:
    """Remove NUL first so a split mailbox cannot evade masking."""
    return redact_consumer_emails(value.replace("\x00", ""))


def redact_phones(value: str) -> str:
    """Mask formatted phone numbers while retaining unformatted filing IDs."""
    return _PHONE.sub("[redacted]", value) if _PHONE_SUFFIX.search(value) else value
