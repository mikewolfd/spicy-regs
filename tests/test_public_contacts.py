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


@pytest.mark.parametrize("text", [
    "In 2024 the Supreme Court ruled on Chevron deference.",
    "The 1996 Telecommunications Act paved the way for broadband.",
    "The 2025 hearing took place in Washington.",
    "I live 500 feet from the road and oppose this permit.",
    "10 years down the road this will cost billions.",
    "100 miles of highway need repair.",
    "The 2021 federal court decision applies here.",
    "Please send comments to FCC, 45 L Street NE, Washington DC.",
    "EPA docket EPA-123-45-6789-01 is referenced.",
    "ISBN 978-01-2345-678-9 and ref 12-123-45-6789.",
    "In 2024 THE SUPREME COURT decided.",
    "Department of Transportation, 123 Oak Street",
    "FCC\n45 L Street NE",
])
def test_state_comment_keeps_prose_dockets_and_official_addresses(text):
    from spicy_regs.transforms.public_contacts import clean_state_comment

    assert clean_state_comment(text) == text


@pytest.mark.parametrize("agency", (
    "FCC SEC FTC FDA FERC NRC STB CFTC CFPB USDA HUD DOT DOE DOJ HHS IRS PUC PSC CPUC CARB NYPSC NYSDEC TCEQ"
).split())
def test_state_comment_preserves_labeled_agency_but_masks_residential_address(agency):
    from spicy_regs.transforms.public_contacts import clean_state_comment

    address = f"{agency}, 100 Fixture Street"
    assert clean_state_comment(address + "\n123 Oak Street") == address + "\n[redacted]"


@pytest.mark.parametrize("contact", [
    "123 Oak Street", "456 Elm Ave Apt 3B", "789 MAPLE RD", "321 W 12th Street",
    "000-00-0000", "000 00 0000", "(202) 555-0100", "fixture+test@earthlink.net",
])
def test_state_comment_masks_standalone_personal_contacts(contact):
    from spicy_regs.transforms.public_contacts import clean_state_comment

    assert clean_state_comment("Contact: " + contact) == "Contact: [redacted]"


def test_dense_address_list_is_linear_and_preserves_agency_lines():
    from time import process_time

    from spicy_regs.transforms.public_contacts import clean_state_comment

    text = "1 B St\nFCC 1 K St\n" * 2750
    start = process_time()
    assert clean_state_comment(text.ljust(50_000)) == ("[redacted]\nFCC 1 K St\n" * 2750) + " " * (50_000 - len(text))
    assert process_time() - start < 0.05
