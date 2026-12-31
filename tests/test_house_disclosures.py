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
