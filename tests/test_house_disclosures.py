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
