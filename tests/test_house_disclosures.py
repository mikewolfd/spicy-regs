"""Test which public House asset cells can supply a ticker."""

import pytest

from spicy_regs.pipelines import house_disclosures as house


@pytest.mark.parametrize(
    "asset",
    [
        "(AAPL)",
        "(AAPL) [ST]",
        "Bond (ABC) [GS]",
        "PASSAIC CNTY N J GO 2% 11/01/23 MN (MUNI) [GS]",
        "HICKSVILLE N Y WTR DIST GO 5% 03/01/27 MS (MUNI) [GS]",
        "US Dollar Cash (USD) [OT]",
        "US Dollar Cash (USD)",
        "Municipal bond (MUNI) [BD]",
        "Municipal bond (MUNI)",
        "Litecoin (LTC) [CT]",
        "Bitcoin (BTC) [CT]",
        "Trimer Capital Partners I LP (GLAS)\n[HN]",
        "FIG (NYSE) [OT]",
    ],
)
def test_house_rejects_bare_symbols_non_ticker_assets_and_markers(asset):
    assert house.asset_ticker(asset) is None


@pytest.mark.parametrize("exchange", ["AMEX", "ARCA", "BATS", "NASD", "OTC"])
def test_house_rejects_exchange_tags_even_on_stocks(exchange):
    assert house.asset_ticker(f"Issuer ({exchange}) [ST]") is None


@pytest.mark.parametrize(
    ("asset", "ticker"),
    [
        ("Cboe Global Markets, Inc. (CBOE) [ST]", "CBOE"),
        ("Cboe Global Markets, Inc. (CBOE)\n[ST]", "CBOE"),
        ("Cboe Global Markets, Inc. (CBOE) [OP]", "CBOE"),
        ("Goldman Sachs Group, Inc. (GS) [OP]", "GS"),
        ("Altria Group, Inc. (MO) [OP]", "MO"),
        ("Sensata Technologies (ST) [OP]", "ST"),
    ],
)
def test_house_preserves_stock_and_option_symbols_that_also_name_exchanges_or_types(asset, ticker):
    assert house.asset_ticker(asset) == ticker


@pytest.mark.parametrize("symbol", ["USD", "MUNI"])
@pytest.mark.parametrize("asset_type", ["ST", "EF", "ET", "OP"])
def test_house_explicit_equity_types_allow_symbols_that_double_as_markers(symbol, asset_type):
    assert house.asset_ticker(f"Issuer ({symbol}) [{asset_type}]") == symbol


@pytest.mark.parametrize(
    ("raw", "kept_prefix", "leaked_name"),
    [
        ("529 Plan (VA) - Jane Example", "529 Plan (VA) - [minor redacted]", "Jane"),
        ("529 Plan (NY) FBO Bobby Example", "529 Plan (NY) FBO [minor redacted]", "Bobby"),
        ("529 Plan Beneficiary: Alice Example", "529 Plan Beneficiary: [minor redacted]", "Alice"),
    ],
)
def test_house_ptr_v5_masks_529_beneficiary_and_fbo_names_and_survives_house_mask(raw, kept_prefix, leaked_name):
    from spicy_docs.reading import house_ptr
    from spicy_docs.reading._house_ptr_redaction import mask_field

    assert house_ptr.PARSER_VERSION == "house-ptr-native-v5"
    words: list[dict[str, object]] = [
        {"index": i, "text": token, "bbox": [i * 10.0, 0.0, i * 10.0 + 8.0, 10.0]}
        for i, token in enumerate(raw.split())
    ]
    mask_field([words], dependent=False, wrap_names=True)
    v5_masked = " ".join(str(w["public"]) for w in words).strip()
    assert v5_masked == kept_prefix
    assert leaked_name not in v5_masked
    # Passing v5-masked text through house_disclosures._mask_text preserves the surgical mask without clobbering state/plan info.
    assert house._mask_text(v5_masked) == v5_masked
    # Passing raw carried text through house_disclosures._mask_text still redacts the minor name.
    carried_masked = house._mask_text(raw)
    assert leaked_name not in carried_masked and "redacted]" in carried_masked


@pytest.mark.parametrize(
    ("raw", "forbidden", "expected_substring"),
    [
        # Blocker 2A: carried pre-v5 rows must mask every minor/custodial/FBO/ITF/UTMA variant.
        ("UTMA Account #1234-5678 FBO Jane Example", ("Jane", "1234", "5678"), "FBO [redacted]"),
        ("529 Plan F.B.O. Jane Example", ("Jane",), "529 Plan F.B.O. [redacted]"),
        ("529 Plan F/B/O Jane Example", ("Jane",), "529 Plan F/B/O [redacted]"),
        ("529 Plan FBO. Jane Example", ("Jane",), "529 Plan FBO. [redacted]"),
        ("529 Plan ITF Jane Example", ("Jane",), "529 Plan ITF [redacted]"),
        ("529 Plan in trust for Jane Example", ("Jane",), "529 Plan in trust for [redacted]"),
        ("529 Plan Fidelity FBO Jane Example", ("Jane",), "529 Plan Fidelity FBO [redacted]"),
        ("UTMA Schwab FBO Jane Example", ("Jane",), "UTMA Schwab FBO [redacted]"),
        ("Custodian: Jane Example", ("Jane",), "Custodian: [redacted]"),
        ("Minor: Jane Example", ("Jane",), "Minor: [redacted]"),
        ("UTMA/UGMA Jane Example", ("Jane", "UTMA/["), "UTMA/UGMA [redacted]"),
        ("UTMA Jane Example", ("Jane",), "UTMA [redacted]"),
        ("UTMA/UGMA - Jane Example", ("Jane", "UTMA/["), "UTMA/UGMA - [redacted]"),
        # Blocker 2B: second unredacted minor on the same line after an existing [minor redacted].
        (
            "529 Plan (VA) - [minor redacted], 529 Plan (NY) - Bobby Example",
            ("Bobby",),
            "529 Plan (VA) - [minor redacted], 529 Plan (NY) - [redacted]",
        ),
        (
            "529 Plan (VA) - [minor redacted] | 529 Plan (NY) - Bobby Example",
            ("Bobby",),
            "529 Plan (VA) - [minor redacted] | 529 Plan (NY) - [redacted]",
        ),
        (
            "529 Plan (VA) - [minor redacted] - ITF Bobby Example",
            ("Bobby",),
            "529 Plan (VA) - [minor redacted] - ITF [redacted]",
        ),
    ],
)
def test_house_mask_text_redacts_carried_and_same_line_minor_variants(raw, forbidden, expected_substring):
    masked = house._mask_text(raw)
    assert expected_substring in masked
    for leak in forbidden:
        assert leak not in masked


@pytest.mark.parametrize(
    "text",
    [
        # Blocker 2B/2C: legitimate 529 investment-fund descriptions and trailing fund names stay intact.
        "529 Plan (VA) - Vanguard Target 2035 Portfolio",
        "529 Plan (VA) - S&P 500 Index Fund",
        "529 Plan (VA) - Total Stock Market ETF",
        "Fidelity 529 College Savings Plan (NH) - Fidelity NH 2036 Portfolio",
        "529 Plan (VA) - [minor redacted] - Fund for Growth",
        "529 College Savings Plan - Vanguard Target 2035 Portfolio",
        "Fidelity 529 Plan - Total Stock Market Index Fund",
        "CollegeAmerica 529 - T. Rowe Price Balanced Fund",
    ],
)
def test_house_mask_text_preserves_529_investment_fund_descriptions(text):
    assert house._mask_text(text) == text


def test_protect_readings_preserves_529_fund_descriptions_and_fragments():
    import json
    from datetime import date

    funds = [
        "529 Plan (VA) - Vanguard Target 2035 Portfolio",
        "529 Plan (VA) - S&P 500 Index Fund",
        "529 Plan (VA) - Total Stock Market ETF",
        "Fidelity 529 College Savings Plan (NH) - Fidelity NH 2036 Portfolio",
        "529 Plan (VA) - [minor redacted] - Fund for Growth",
        "529 College Savings Plan - Vanguard Target 2035 Portfolio",
        "Fidelity 529 Plan - Total Stock Market Index Fund",
        "CollegeAmerica 529 - T. Rowe Price Balanced Fund",
    ]
    txs = []
    for idx, fund in enumerate(funds, 1):
        frag = json.dumps([
            {
                "page_number": 1,
                "bbox": [0, 0, 100, 10],
                "words": [{"index": i, "text": tok, "bbox": [i * 10, 0, i * 10 + 8, 10]} for i, tok in enumerate(fund.split())],
            }
        ])
        txs.append(
            {
                "transaction_id": f"tx-{idx}",
                "report_id": "r1",
                "filing_id": "f1",
                "row_number": idx,
                "page_number": 1,
                "page_end": 1,
                "owner_raw": "",
                "asset_raw": fund,
                "action_raw": "P",
                "transaction_date_raw": "05/01/2025",
                "notification_date_raw": "05/05/2025",
                "amount_raw": "$1,001 - $15,000",
                "filing_status_raw": "New",
                "details_raw": f"Filing Status: New\nDescription: {fund}",
                "native_transaction_id": str(idx),
                "fragments_json": frag,
            }
        )
    tables = {
        house.INDEX: [{"filing_id": "f1", "filing_date": date(2025, 6, 1)}],
        house.REPORTS: [{"report_id": "r1", "transaction_count": len(txs)}],
        house.PAGES: [{"report_id": "r1", "page_number": 1, "native_text": "\n".join(funds)}],
        house.TRANSACTIONS: txs,
    }
    house._protect_readings(tables)
    assert [row["asset_raw"] for row in tables[house.TRANSACTIONS]] == funds
    assert all(row["fragments_json"] != "[]" for row in tables[house.TRANSACTIONS])
    assert tables[house.PAGES][0]["native_text"] == "\n".join(funds)


@pytest.mark.parametrize(
    "text",
    [
        # Blocker 1: bare UTMA non-name labels stay intact.
        "UTMA Account",
        "UTMA Trust",
        "UTMA Index Fund",
        # Blocker 3: House 529 asset code [5P] and full-state/lowercase-state fund descriptions stay intact.
        "529 Plan (NY) - Aggressive Growth Portfolio [5P]",
        "529 Plan (Virginia) - Vanguard Target 2035 Portfolio",
        "529 Plan (va) - Vanguard Target 2035 Portfolio",
    ],
)
def test_house_mask_text_preserves_non_name_utma_and_5p_funds(text):
    assert house._mask_text(text) == text


@pytest.mark.parametrize(
    ("raw", "forbidden"),
    [
        # Blocker 1: trailing beneficiary cues after plan dash/fund must never be skipped by dead-code ^ anchors.
        ("529 Plan (VA) - FBO Jane Example College Fund", ("Jane",)),
        ("529 Plan (VA) - ITF Jane's College Fund", ("Jane",)),
        ("529 Plan (VA) - Beneficiary: Jane Portfolio", ("Jane",)),
        ("529 Plan (VA) - Vanguard Target 2035 Portfolio - FBO Jane Example College Fund", ("Jane",)),
        # Blocker 2: coloned FBO, colonless Beneficiary, state variants/non-dash separators, explicit child, UTMA broker dash, trailing minors.
        ("529 Plan FBO: Jane Example", ("Jane",)),
        ("529 Plan F.B.O.: Jane Example", ("Jane",)),
        ("529 Plan (VA) - [minor redacted] - FBO: Bobby Example", ("Bobby",)),
        ("529 Plan Beneficiary Jane Example", ("Jane",)),
        ("529 Plan (VA) - [minor redacted] - Beneficiary Bobby Example", ("Bobby",)),
        ("529 Plan (VA): Jane Example", ("Jane",)),
        ("529 Plan (VA) for Jane Example", ("Jane",)),
        ("529 Plan (VA) (Jane Example)", ("Jane",)),
        ("529 Plan (Virginia) - Jane Example", ("Jane",)),
        ("529 Plan (va) - Jane Example", ("Jane",)),
        ("Dependent Child: [minor redacted], Dependent Child: Bobby Example", ("Bobby",)),
        ("Dependent Child: [minor redacted] - Bobby Example", ("Bobby",)),
        ("UTMA Schwab - Jane Example", ("Jane",)),
        ("UTMA Account #1234-5678 - Jane Example", ("Jane", "1234")),
        ("529 Plan (VA) - [minor redacted] - for Bobby Example", ("Bobby",)),
        ("529 Plan (VA) - [minor redacted], Bobby Example", ("Bobby",)),
        ("529 Plan (VA) - [minor redacted] - Bobby Example", ("Bobby",)),
        # Blocker 3: fail-closed 529 fund allowlist rejects personal names, possessives, College Fund, and UTMA.
        ("529 Plan (VA) - Jane Example College Fund", ("Jane",)),
        ("529 Plan (VA) - Jane's College Fund", ("Jane",)),
        ("529 Plan (VA) - Bobby's Portfolio", ("Bobby",)),
        ("529 Plan (VA) - John Fund", ("John",)),
        ("529 Plan (VA) - Jane Portfolio", ("Jane",)),
        ("529 Plan (VA) - Jane Example ETF", ("Jane",)),
        ("UTMA - Jane Example College Fund", ("Jane",)),
        # Blocker 4: overlapping account + minor spans merge without leaking trailing name.
        ("Account #529-1234: Jane Example", ("Jane", "529-1234")),
        ("Account #529-1234 Jane Example", ("Jane", "529-1234")),
        # Blocker 5: wrapped PDF lines across a single newline.
        ("529 Plan (VA)\nFBO Jane Example", ("Jane",)),
        ("UTMA Account\nFBO Jane Example", ("Jane",)),
        ("529 College Savings Plan\nITF Jane Example", ("Jane",)),
        ("529 Plan (VA)\n- Jane Example", ("Jane",)),
    ],
)
def test_house_mask_text_handles_r2_redaction_blockers(raw, forbidden):
    masked = house._mask_text(raw)
    assert "[redacted]" in masked
    for leak in forbidden:
        assert leak not in masked


def test_fragments_need_mask_catches_flat_and_cross_fragment_leaks_and_keeps_5p_funds():
    import json

    must_mask = [
        json.dumps(["529", "Plan", "FBO", "Jane", "Example"]),
        json.dumps(["FBO", "Jane", "Example"]),
        json.dumps([
            {"words": [{"text": "529"}, {"text": "Plan"}]},
            {"words": [{"text": "FBO"}, {"text": "Jane"}, {"text": "Example"}]},
        ]),
        json.dumps([
            {"words": [{"text": "529"}, {"text": "Plan"}, {"text": "(VA)"}]},
            {"words": [{"text": "-"}, {"text": "Jane"}, {"text": "Example"}]},
        ]),
        json.dumps([
            {"words": [{"text": "529"}, {"text": "Plan"}, {"text": "FBO:"}, {"text": "Jane"}, {"text": "Example"}]},
        ]),
    ]
    for payload in must_mask:
        assert house._fragments_need_mask(payload), payload

    must_keep = [
        json.dumps([{"words": [{"text": tok} for tok in "529 Plan (VA) - Vanguard Target 2035 Portfolio".split()]}]),
        json.dumps([{"words": [{"text": tok} for tok in "529 Plan (VA) - [minor redacted] - Fund for Growth".split()]}]),
        json.dumps([{"words": [{"text": tok} for tok in "529 Plan (NY) - Aggressive Growth Portfolio [5P]".split()]}]),
    ]
    for payload in must_keep:
        assert not house._fragments_need_mask(payload), payload


@pytest.mark.parametrize(
    ("raw", "forbidden"),
    [
        # R3 Blocker 1: explicit-child lookback and multi-segment continuations.
        ("Dependent Child: [minor redacted] - FBO Bobby Example", ("Bobby",)),
        ("Minor Child: [minor redacted] - FBO Bobby Example", ("Bobby",)),
        ("Dependent Child: Jane Example - FBO Bobby Example", ("Jane", "Bobby")),
        ("Dependent Child: Jane Example - Bobby Example", ("Jane", "Bobby")),
        ("Dependent Child: [minor redacted], Bobby Example", ("Bobby",)),
        ("Dependent Child: [minor redacted] - Bobby Example - Sally Example", ("Bobby", "Sally")),
        # R3 Blocker 2: chained plans, chained minors, parenthetical continuations, and [5P] asset codes.
        ("529 Plan (VA) - Vanguard Target 2035 Portfolio - 529 Plan (NY) - Bobby Example", ("Bobby",)),
        ("529 Plan (VA) - 529 Plan (NY) - Bobby Example", ("Bobby",)),
        ("529 Plan (VA) - Jane Example - Bobby Example", ("Jane", "Bobby")),
        ("UTMA Account: Jane Example - Bobby Example", ("Jane", "Bobby")),
        ("UTMA - Jane Example - Bobby Example", ("Jane", "Bobby")),
        ("Custodial Account - Jane Example - Bobby Example", ("Jane", "Bobby")),
        ("Account #529-1234 - Jane Example", ("529-1234", "Jane")),
        ("529 Plan (VA) (Jane Example): Bobby Example", ("Jane", "Bobby")),
        ("529 Plan (VA) (Jane Example), Bobby Example", ("Jane", "Bobby")),
        ("529 Plan (VA) [5P] - Jane Example", ("Jane",)),
        ("529 Plan (NY) - Aggressive Growth Portfolio [5P] - Jane Example", ("Jane",)),
        ("529 Plan (VA) - [5P] - Jane Example", ("Jane",)),
        # R3 Blocker 3: bare_utma `for` handling and multi-segment broker-dash loops.
        ("UTMA Schwab for Jane Example", ("Jane",)),
        ("UTMA Account #1234-5678 for Jane Example", ("1234", "Jane")),
        ("UTMA Jane Example for College", ("Jane",)),
        ("UTMA Schwab - [minor redacted] - Bobby Example", ("Bobby",)),
        ("UTMA Schwab - Jane Example - Bobby Example", ("Jane", "Bobby")),
        # R3 Blocker 4: wrapped-line continuations and 529 account-number before dash.
        ("529 Plan\n- Jane Example", ("Jane",)),
        ("UTMA Account\n- Jane Example", ("Jane",)),
        ("529 College Savings Plan\n- Jane Example", ("Jane",)),
        ("529 Plan (VA)\nfor Jane Example", ("Jane",)),
        ("529 Plan (VA)\n(Jane Example)", ("Jane",)),
        ("529 Plan (VA)\n: Jane Example", ("Jane",)),
        ("529 Account #1234-5678 - Jane Example", ("1234", "Jane")),
    ],
)
def test_house_mask_text_handles_r3_redaction_blockers(raw, forbidden):
    masked = house._mask_text(raw)
    assert "[redacted]" in masked
    for leak in forbidden:
        assert leak not in masked


def test_house_mask_text_preserves_us_equity_index_fund_and_chained_529_fund_prefix():
    # R3 Blocker 5: U.S. period boundary no longer fails \b.
    assert house._mask_text("529 Plan (VA) - U.S. Equity Index Fund") == "529 Plan (VA) - U.S. Equity Index Fund"
    # Chained plan preserves the first fund and redacts only the second plan's minor.
    chained = house._mask_text("529 Plan (VA) - Vanguard Target 2035 Portfolio - 529 Plan (NY) - Bobby Example")
    assert chained == "529 Plan (VA) - Vanguard Target 2035 Portfolio - 529 Plan (NY) - [redacted]"
    # Preserved fund before [5P] stays intact while trailing minor after [5P] - is redacted.
    tagged = house._mask_text("529 Plan (NY) - Aggressive Growth Portfolio [5P] - Jane Example")
    assert tagged == "529 Plan (NY) - Aggressive Growth Portfolio [5P] - [redacted]"
    # Non-dash next-line ordinary holdings after a preserved 529 fund stay untouched.
    multiline_holding = "529 Plan (VA) - Vanguard Target 2035 Portfolio\nApple Inc. (AAPL) [ST]"
    assert house._mask_text(multiline_holding) == multiline_holding


@pytest.mark.parametrize(
    ("raw", "forbidden"),
    [
        # R4 Blocker 1: bare_utma guard symmetry — personal name before dash/FBO/plan must always redact.
        ("UTMA Jane Example - Vanguard S&P 500", ("Jane",)),
        ("UTMA Jane Example - Bobby Example", ("Jane", "Bobby")),
        ("UTMA Jane Example - College Savings", ("Jane",)),
        ("UTMA Jane Example - FBO Bobby Example", ("Jane", "Bobby")),
        ("UTMA Jane Example - 529 Plan (VA) - Bobby Example", ("Jane", "Bobby")),
        # R4 Blocker 2: unified _scan_plan_tail & parenthetical/comma/space/tag continuations.
        ("529 Plan (VA), Jane Example", ("Jane",)),
        ("529 Plan (VA) Jane Example", ("Jane",)),
        ("529 Plan (VA) [5P] Jane Example", ("Jane",)),
        ("UTMA (VA), Jane Example", ("Jane",)),
        ("529 Plan (VA) - Jane Example [5P] - Bobby Example", ("Jane", "Bobby")),
        ("529 Plan (VA) - Jane Example (DC) - Bobby Example", ("Jane", "Bobby")),
        ("529 Plan (VA) (Jane Example) [5P] - Bobby Example", ("Jane", "Bobby")),
        ("529 Plan (VA) (Jane Example) for Bobby Example", ("Jane", "Bobby")),
        ("529 Plan (Jane Example) for Bobby Example", ("Jane", "Bobby")),
        ("529 Plan (VA) - Vanguard Target 2035 Portfolio [5P], Bobby Example", ("Bobby",)),
        ("529 Plan (VA) - Vanguard Target 2035 Portfolio [5P]: Bobby Example", ("Bobby",)),
        ("529 Plan (VA) - Vanguard Target 2035 Portfolio [5P] (Jane Example)", ("Jane",)),
        ("529 Plan (VA) - [5P] (Jane Example)", ("Jane",)),
        ("Dependent Child: [minor redacted] (Bobby Example)", ("Bobby",)),
        ("529 Plan: [minor redacted] (Bobby Example)", ("Bobby",)),
        # R4 Blocker 3: hoisted _OPT_PLAN_ACCT and optional single newline before/after separators.
        ("529 Account #1234-5678 for Jane Example", ("1234", "Jane")),
        ("529 Account #1234-5678: Jane Example", ("1234", "Jane")),
        ("529 Account #1234-5678 (Jane Example)", ("1234", "Jane")),
        ("Custodial Account #1234-5678 for Jane Example", ("1234", "Jane")),
        ("UTMA Account #1234-5678: Jane Example", ("1234", "Jane")),
        ("UTMA Account #1234-5678 (Jane Example)", ("1234", "Jane")),
        ("529 Plan\nfor Jane Example", ("Jane",)),
        ("529 Plan\n: Jane Example", ("Jane",)),
        ("529 Plan\n(Jane Example)", ("Jane",)),
        ("UTMA Account\nfor Jane Example", ("Jane",)),
        ("529 Plan -\nJane Example", ("Jane",)),
        ("529 Plan (VA) -\nJane Example", ("Jane",)),
        ("529 Plan (VA):\nJane Example", ("Jane",)),
    ],
)
def test_house_mask_text_handles_r4_redaction_blockers(raw, forbidden):
    import json

    masked = house._mask_text(raw)
    assert "[redacted]" in masked
    for leak in forbidden:
        assert leak not in masked
    frag = json.dumps([{"words": [{"text": tok} for tok in raw.split()]}])
    assert house._fragments_need_mask(frag), raw


@pytest.mark.parametrize(
    ("raw", "forbidden"),
    [
        # R5 P1 Blocker 1: ALL-CAPS names & initials in parentheticals redact while (DC)/(VA)/(AAPL) [ST] stay intact.
        ("529 Plan (VA) - Vanguard Target 2035 Portfolio [5P] (BOBBY)", ("BOBBY",)),
        ("529 PLAN (VA) - VANGUARD TARGET 2035 PORTFOLIO [5P] (BOBBY)", ("BOBBY",)),
        ("529 Plan (VA) - Vanguard Target 2035 Portfolio (BOBBY)", ("BOBBY",)),
        ("529 Plan (VA) - [5P] (BOBBY)", ("BOBBY",)),
        ("Dependent Child: [minor redacted] (BOBBY)", ("BOBBY",)),
        ("529 Plan (VA) - [minor redacted] (J.E.)", ("J.E.",)),
        ("529 Plan (VA) - Jane Example (J.E.)", ("Jane", "J.E.")),
        ("529 Plan (VA) - Jane Example (BOBBY)", ("Jane", "BOBBY")),
        # R5 P1 Blocker 2: bare_utma unified separators, wrapped lines, and trailing name after non-name words.
        ("UTMA Fund: Jane Example", ("Jane",)),
        ("UTMA Fund (Jane Example)", ("Jane",)),
        ("UTMA Fund, Jane Example", ("Jane",)),
        ("UTMA Index Fund: Jane Example", ("Jane",)),
        ("UTMA Index Fund (Jane Example)", ("Jane",)),
        ("UTMA Portfolio: Jane Example", ("Jane",)),
        ("UTMA Portfolio (Jane Example)", ("Jane",)),
        ("UTMA Custodial Jane Example", ("Jane",)),
        ("UTMA Schwab\n- Jane Example", ("Jane",)),
        ("UTMA Schwab\nfor Jane Example", ("Jane",)),
        # R5 P1 Blocker 3: post-[5P] space continuation, single-newline continuations, and plan-code slash.
        ("529 Plan (VA) - [5P] Jane Example", ("Jane",)),
        ("529 Plan (VA) - Vanguard Target 2035 Portfolio [5P] Jane Example", ("Jane",)),
        ("529 Plan (VA) - Vanguard Target 2035 Portfolio\n- Jane Example", ("Jane",)),
        ("529 Plan (VA) - [minor redacted]\n- Bobby Example", ("Bobby",)),
        ("529 Plan (VA) - [minor redacted]\nfor Bobby Example", ("Bobby",)),
        ("529 Plan (VA) - [minor redacted]\n(Bobby Example)", ("Bobby",)),
        ("529 Plan (VA) - Jane Example\n- Bobby Example", ("Jane", "Bobby")),
        ("529 Plan (VA) (Jane Example)\n- Bobby Example", ("Jane", "Bobby")),
        ("529 Plan (VA),\nJane Example", ("Jane",)),
        ("529 Plan (VA)/Jane Example", ("Jane",)),
    ],
)
def test_house_mask_text_handles_r5_p1_blockers(raw, forbidden):
    import json

    masked = house._mask_text(raw)
    assert "[redacted]" in masked
    for leak in forbidden:
        assert leak not in masked
    frag = json.dumps([{"words": [{"text": tok} for tok in raw.split()]}])
    assert house._fragments_need_mask(frag), raw


@pytest.mark.parametrize(
    "text",
    [
        # R5 P2: PTR action codes and transaction/notification dates on native page lines stay verbatim.
        "SP 529 Plan (VA) [5P] P 01/15/2025 01/20/2025 $1,001 - $15,000",
        "SP 529 Plan (VA) [5P] S (partial) 03/10/2025 03/14/2025 $15,001 - $50,000",
        "529 Plan (VA) [5P] 01/15/2025 01/20/2025 $1,001 - $15,000",
        # Known qualifiers, state codes, and ticker+type stay preserved.
        "529 Plan (VA) - Vanguard Target 2035 Portfolio (VFIFX) [5P]",
        "529 Plan (VA) - Vanguard Target 2035 Portfolio\nApple Inc. (AAPL) [ST]",
    ],
)
def test_house_mask_text_preserves_r5_ptr_dates_and_known_tags(text):
    import json

    assert house._mask_text(text) == text
    if "\n" not in text:
        frag = json.dumps([{"words": [{"text": tok} for tok in text.split()]}])
        assert not house._fragments_need_mask(frag), text


@pytest.mark.parametrize(
    ("text", "check_single_frag"),
    [
        # R6 P1 Fix 1: UTMA PTR rows, actions, dates, metadata lines, and subsequent holdings stay 100% verbatim.
        ("UTMA Account P 01/15/2025 01/20/2025 $1,001 - $15,000", True),
        ("UTMA Account [OT] P 01/15/2025 01/20/2025 $1,001 - $15,000", True),
        ("UTMA Custodial Account [OT] P 01/15/2025 01/20/2025 $1,001 - $15,000", True),
        ("UTMA Fund P 01/15/2025 01/20/2025 $1,001 - $15,000", True),
        ("UTMA Schwab [OT] P 01/15/2025 01/20/2025 $1,001 - $15,000", True),
        ("UTMA Account S (partial) 03/10/2025 03/14/2025 $15,001 - $50,000", True),
        ("UTMA Schwab S (partial) 03/10/2025 03/14/2025 $15,001 - $50,000", True),
        ("UTMA Fund S (partial) 03/10/2025 03/14/2025 $15,001 - $50,000", True),
        ("UTMA Account\nFiling Status: New", True),
        ("UTMA Account\nSubholding Of: Family Trust", True),
        ("UTMA Account\nLocation: Richmond, VA", True),
        ("UTMA Account\nComments: Quarterly contribution", True),
        ("UTMA Schwab\nFiling Status: New", True),
        ("UTMA Account\nBerkshire Hathaway (Class B) [ST]", False),
        ("UTMA Index Fund\nVanguard 500, Admiral Shares", False),
        # R6 P1 Fix 2: real tickers after genuine investment labels stay intact.
        ("529 Plan (VA) - Vanguard Target 2035 Portfolio (VFIFX) [5P]", True),
        ("529 Plan (VA) - Vanguard Target 2035 Portfolio (BRK.B) [ST]", True),
        # R6 P2 Fix 4: cross-line (SP) / (partial) PTR continuations stay verbatim.
        ("529 Plan (VA) - Vanguard Target 2035 Portfolio [5P]\n(SP) Apple Inc. (AAPL) [ST]", True),
        ("529 Plan (VA) - Vanguard Target 2035 Portfolio\n(partial) 03/10/2025", True),
    ],
)
def test_house_mask_text_preserves_r6_utma_ptr_and_known_parens(text, check_single_frag):
    import json

    assert house._mask_text(text) == text
    if check_single_frag:
        frag = json.dumps([{"words": [{"text": tok} for tok in text.split()]}])
        assert not house._fragments_need_mask(frag), text


@pytest.mark.parametrize(
    ("raw", "forbidden"),
    [
        # R6 P1 Fix 2: strict ticker shape & investment-context requirement closes ALL-CAPS/initial/long-word leaks.
        ("529 Plan (VA) - Vanguard Target 2035 Portfolio (J.E.) [5P]", ("J.E.",)),
        ("529 Plan (VA) - (J.E.) [5P]", ("J.E.",)),
        ("529 Plan (VA) (J.E.) [5P]", ("J.E.",)),
        ("529 Plan (VA) - [minor redacted] (J.E.) [5P]", ("J.E.",)),
        ("529 Plan (VA) - Jane Example (J.E.) [5P]", ("Jane", "J.E.")),
        ("529 Plan (VA) - Vanguard Target 2035 Portfolio (BENJAMIN) [5P]", ("BENJAMIN",)),
        ("529 Plan (VA) - (ELIZABETH) [5P]", ("ELIZABETH",)),
        ("529 Plan (VA) - (JANE-DOE) [5P]", ("JANE-DOE",)),
        ("529 Plan (VA) - [minor redacted] (BENJAMIN) [5P]", ("BENJAMIN",)),
        ("529 Plan (VA) - (BOBBY) [5P]", ("BOBBY",)),
        ("UTMA Account (J.E.) [OT]", ("J.E.",)),
        ("UTMA Account (BENJAMIN) [OT]", ("BENJAMIN",)),
        # R6 P1 Fix 3: slash continuations and newline-wrapped slashes.
        ("529 Plan (VA) - [minor redacted] / Bobby Example", ("Bobby",)),
        ("529 Plan (VA) (Jane Example) / Bobby Example", ("Jane", "Bobby")),
        ("529 Plan (VA)\n/ Jane Example", ("Jane",)),
        ("529 Plan (VA) /\nJane Example", ("Jane",)),
    ],
)
def test_house_mask_text_handles_r6_p1_blockers(raw, forbidden):
    import json

    masked = house._mask_text(raw)
    assert "[redacted]" in masked
    for leak in forbidden:
        assert leak not in masked
    frag = json.dumps([{"words": [{"text": tok} for tok in raw.split()]}])
    assert house._fragments_need_mask(frag), raw


@pytest.mark.parametrize(
    ("raw", "forbidden"),
    [
        # R7 P1 Fix 1: bare_utma wrapped separators before \n and cross-line / and for wraps.
        ("UTMA Fund:\nJane Example", ("Jane",)),
        ("UTMA Fund -\nJane Example", ("Jane",)),
        ("UTMA Fund /\nJane Example", ("Jane",)),
        ("UTMA Fund,\nJane Example", ("Jane",)),
        ("UTMA Schwab:\nJane Example", ("Jane",)),
        ("UTMA Schwab -\nJane Example", ("Jane",)),
        ("UTMA Schwab /\nJane Example", ("Jane",)),
        ("UTMA Schwab,\nJane Example", ("Jane",)),
        ("UTMA Schwab\n/\nJane Example", ("Jane",)),
        ("UTMA Fund\n/\nJane Example", ("Jane",)),
        ("UTMA Schwab\nfor\nJane Example", ("Jane",)),
        # R7 P1 Fix 2: trailing EOL continuation separators (/, -, ,) handled by _advance_continuation.
        ("529 Plan (VA) - Jane Example /\nBobby Example", ("Jane", "Bobby")),
        ("529 Plan (VA) - Vanguard Target 2035 Portfolio /\nBobby Example", ("Bobby",)),
        ("UTMA Account - Jane Example /\nBobby Example", ("Jane", "Bobby")),
        ("529 Plan (VA) - Jane Example,\nBobby Example", ("Jane", "Bobby")),
        ("529 Plan (VA) - Vanguard Target 2035 Portfolio -\nBobby Example", ("Bobby",)),
        # R7 P1 Fix 3: 1-letter-dot initials and post-[5P] ticker loop closed.
        ("529 Plan (VA) - Vanguard Target 2035 Portfolio (J.E) [5P]", ("J.E",)),
        ("529 Plan (VA) - Vanguard Target 2035 Portfolio [5P] (BOBBY) [5P]", ("BOBBY",)),
        ("529 Plan (VA) - Berkshire Hathaway Inc. (BRK.B) [ST]", ("Berkshire",)),
    ],
)
def test_house_mask_text_handles_r7_p1_blockers(raw, forbidden):
    import json

    masked = house._mask_text(raw)
    assert "[redacted]" in masked
    for leak in forbidden:
        assert leak not in masked
    frag = json.dumps([{"words": [{"text": tok} for tok in line.split()]} for line in raw.splitlines()])
    assert house._fragments_need_mask(frag), raw


@pytest.mark.parametrize(
    "text",
    [
        # R7 P2: bare_utma cross-line (SP) stays verbatim; multi-line UTMA holdings stay false in _fragments_need_mask.
        "UTMA Account\n(SP) - Apple Inc.",
        "UTMA Account\n(SP) [ST] Apple Inc.",
        "UTMA Account\nBerkshire Hathaway (Class B) [ST]",
        "UTMA Index Fund\nVanguard 500, Admiral Shares",
    ],
)
def test_house_mask_text_preserves_r7_p2_utma_multiline_and_fragments(text):
    import json

    assert house._mask_text(text) == text
    single_word_frag = json.dumps([{"words": [{"text": text}]}])
    assert not house._fragments_need_mask(single_word_frag), text
    multi_line_frag = json.dumps([{"words": [{"text": tok} for tok in line.split()]} for line in text.splitlines()])
    assert not house._fragments_need_mask(multi_line_frag), text


@pytest.mark.parametrize(
    ("raw", "forbidden"),
    [
        # R8 P1: cross-line (DC) and state-code parentheticals never abort redaction.
        ("UTMA Schwab\n(VA) - Jane Example", ("Jane",)),
        ("UTMA Fund\n(VA) - Jane Example", ("Jane",)),
        ("UTMA Fund\n(CA): Jane Example", ("Jane",)),
        ("UTMA Schwab\n(DC) - Jane Example", ("Jane",)),
        ("529 Plan\n(DC) - Jane Example", ("Jane",)),
        ("529 Plan\n(DC) Jane Example", ("Jane",)),
        ("529 Plan\n(DC) - Vanguard Target 2035 Portfolio - Jane Example", ("Jane",)),
        ("UTMA Account\n(DC) - Jane Example", ("Jane",)),
        ("UTMA Account\n(DC) Jane Example", ("Jane",)),
        ("529 Plan (VA) - Jane Example\n(DC) - Bobby Example", ("Jane", "Bobby")),
        ("529 Plan (VA) - Vanguard Target 2035 Portfolio [5P]\n(VA) - Jane Example", ("Jane",)),
        # R8 P2: wrapped colon/comma in bare_utma and tight dash before newline.
        ("UTMA Schwab\n:\nJane Example", ("Jane",)),
        ("UTMA Schwab\n,\nJane Example", ("Jane",)),
        ("529 Plan (VA) - Jane Example-\nBobby Example", ("Jane", "Bobby")),
    ],
)
def test_house_mask_text_handles_r8_cross_line_dc_state_and_wraps(raw, forbidden):
    import json

    masked = house._mask_text(raw)
    assert "[redacted]" in masked
    for leak in forbidden:
        assert leak not in masked
    frag = json.dumps([{"words": [{"text": tok} for tok in line.split()]} for line in raw.splitlines()])
    assert house._fragments_need_mask(frag), raw
