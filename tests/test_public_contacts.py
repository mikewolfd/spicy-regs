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


@pytest.mark.parametrize("domain", (
    "sbcglobal.net earthlink.net bellsouth.net charter.net optonline.net rr.com juno.com gmx.com gmx.net "
    "zoho.com rocketmail.com protonmail.com proton.me me.com live.com msn.com att.net cox.net ymail.com"
).split())
def test_consumer_domains_removed_from_search_while_agency_contacts_remain(domain):
    from spicy_regs.transforms.search_hygiene import clean_table_field

    for table, field in (("documents", "title"), ("federal_register_documents", "abstract"),
                         ("federal_register", "abstract"), ("comments_search", "comment_text")):
        text = f"\x03fixture+comment@{domain} office@agency.gov"
        assert clean_table_field(table, field, text) == "[redacted] office@agency.gov"


@pytest.mark.parametrize("text", ["1 a " * 12500, "1 1 " * 12500, "a" * 49990 + "@gmail.com", "1-" * 25000])
def test_full_state_comment_cleaner_cpu_bound(text):
    from time import process_time

    from spicy_regs.transforms.public_contacts import clean_state_comment

    start = process_time()
    assert clean_state_comment(text) == text
    assert process_time() - start < 0.05
