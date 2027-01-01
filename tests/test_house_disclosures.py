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
