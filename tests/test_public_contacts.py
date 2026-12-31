from time import perf_counter

import pytest

from spicy_regs.transforms.public_contacts import clean_public_text, redact_phones


def test_consumer_masks_preserve_institutional_domains_and_prose():
    text = "Test+tag@GMa\x00il.com, office@example.invalid, info@agency.gov and Team @ Work"
    clean = "[redacted], office@example.invalid, info@agency.gov and Team @ Work"
    assert clean_public_text(text) == clean_public_text(clean) == clean
    assert clean_public_text("unit@gmail.com.example.invalid") == "unit@gmail.com.example.invalid"


@pytest.mark.parametrize("text", ["a" * 50_000 + "@gmail.com", "1-" * 25_000, "." * 50_000 + "@bad.invalid"])
def test_long_nonmatches_are_bounded(text):
    start = perf_counter()
    assert redact_phones(clean_public_text(text)) == text
    assert perf_counter() - start < 0.05
