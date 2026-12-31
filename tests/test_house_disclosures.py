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
    ],
)
def test_house_rejects_bare_symbols_government_securities_and_markers(asset):
    assert house.asset_ticker(asset) is None


@pytest.mark.parametrize(
    ("asset", "ticker"),
    [
        ("Goldman Sachs Group, Inc. (GS) [OP]", "GS"),
        ("Altria Group, Inc. (MO) [OP]", "MO"),
        ("Sensata Technologies (ST) [OP]", "ST"),
    ],
)
def test_house_options_can_use_symbols_that_double_as_type_codes(asset, ticker):
    assert house.asset_ticker(asset) == ticker


@pytest.mark.parametrize("symbol", ["USD", "MUNI"])
@pytest.mark.parametrize("asset_type", ["ST", "EF", "OP"])
def test_house_explicit_equity_types_allow_symbols_that_double_as_markers(symbol, asset_type):
    assert house.asset_ticker(f"Issuer ({symbol}) [{asset_type}]") == symbol
