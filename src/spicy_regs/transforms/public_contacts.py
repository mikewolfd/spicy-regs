"""Consumer mailboxes in public text, preserving institutional addresses and non-email strings."""

import re

_CONSUMER_EMAIL = re.compile(
    r"(?<![\w.+%-])[\w.+%-]{1,64}@(?:gmail|googlemail|yahoo|hotmail|outlook|live|msn|icloud|me|mac|"
    r"aol|protonmail|fastmail|ymail|mail)\.com\b(?![.-]\w)|"
    r"(?<![\w.+%-])[\w.+%-]{1,64}@(?:proton\.me|comcast\.net|att\.net|verizon\.net|cox\.net)\b(?![.-]\w)",
    re.I,
)


def redact_consumer_emails(value: str, replacement: str = "[redacted]") -> str:
    return _CONSUMER_EMAIL.sub(replacement, value) if "@" in value else value
