"""Bounded visual review of public transaction cells, without filer or account details."""

import json

from spicy_docs.sources.senate_disclosures import SenateYear, parse_electronic_ptr, parse_search

from spicy_regs.pipelines import house_disclosures as house
from tests.test_senate_disclosures import report, rows


def test_house_reviewed_symbols_survive_wrapping_and_rebuilds():
    # 20 distinct public cells from the House generation in join-disclosures-ofac-2026-12-31.json.
    sample = [
        ("Corteva, Inc. (CTVA) [ST]", "CTVA"),
        ("Dow Inc. (DOW) [ST]", "DOW"),
        ("DuPont de Nemours, Inc. (DD) [ST]", "DD"),
        ("International Flavors & Fragrances,\nInc. (IFF) [ST]", "IFF"),
        ("Oracle Corporation (ORCL) [ST]", "ORCL"),
        ("Golub Capital BDC, Inc. (GBDC) [ST]", "GBDC"),
        ("Vaisala Oy Ordinary Shares -A-\n(VAIAF) [ST]", "VAIAF"),
        ("BlackRock Utility, Infrastructure &\nPower Opportunities Trust (BUI) [ST]", "BUI"),
        ("NVIDIA Corporation (NVDA) [ST]", "NVDA"),
        ("Apple Inc. (AAPL) [ST]", "AAPL"),
        ("Tesla, Inc. (TSLA) [ST]", "TSLA"),
        ("Advanced Micro Devices, Inc. (AMD)\n[ST]", "AMD"),
        ("Affirm Holdings, Inc. - Class A\n(AFRM) [ST]", "AFRM"),
        ("Block, Inc. Class A Common Stock,\n(SQ) [ST]", "SQ"),
        ("Boeing Company (BA) [ST]", "BA"),
        ("Eaton Corporation, PLC Ordinary\nShares (ETN) [ST]", "ETN"),
        ("Generac Holdlings Inc. (GNRC) [ST]", "GNRC"),
        ("General Motors Company (GM) [ST]", "GM"),
        ("GlobalFoundries Inc. - Ordinary\nShare (GFS) [ST]", "GFS"),
        ("Goldman Sachs Group, Inc. (GS) [ST]", "GS"),
    ]
    transactions = [
        dict(
            report_id="r",
            filing_id="f",
            owner_raw="SP",
            asset_raw=asset,
            transaction_date_raw="",
            notification_date_raw="",
            fragments_json="[]",
        )
        for asset, _ in sample
    ]
    child = dict(transactions[0], owner_raw="DC", page_number=1, page_end=1, ticker="STALE")
    tables = {house.INDEX: [], house.TRANSACTIONS: [*transactions, child], house.PAGES: [], house.REPORTS: []}
    house._protect_readings(tables)
    assert [(r["asset_raw"], r["ticker"]) for r in tables[house.TRANSACTIONS]] == [*sample, ("[redacted]", None)]
    assert (
        house.SCHEMAS[house.TRANSACTIONS].field("ticker").type
        == house.SCHEMAS[house.TRANSACTIONS].field("asset_raw").type
    )


def test_asset_codes_and_qualifiers_do_not_supply_symbols():
    for code in "S P DC SP JT HN ST OP EX GS OT BD AB CS CT EF FA FE FN HE HF MO MF OI OL PE PS RE SA TR WU".split():
        assert house.asset_ticker(f"Asset ({code})") is None
        assert house.asset_ticker(f"Asset [{code}]") is None
    for value in (
        None,
        "",
        "(DC) [ST]",
        "Issuer (JT) [ST]",
        "Asset (A) (B) [ST]",
        "Asset (ZZZZZZ)",
        "Asset (Abc)",
        "Asset (X.AA)",
        "Bond (ABC) due later [GS]",
    ):
        assert house.asset_ticker(value) is None
    assert house.asset_ticker("Issuer\n(BRK.B) [ST]") == "BRK.B"
    assert house.asset_ticker("Issuer (V)") == "V"
    assert house.asset_ticker("Option (NVDA) [OP]") == "NVDA"
    assert house.asset_ticker("Issuer (SP) (ABC) [ST]") == "ABC"


def test_senate_reviewed_ticker_cells_keep_missing_markers_out_of_joins():
    # First 20 ticker cells in the Senate generation from the same review. Replay on a synthetic filing.
    cells = "-- -- BITB BITB -- -- -- -- -- -- WFC -- -- VEA VNQI TPYP CRM RNWAX LLY IVV".split()
    payload = {"result": "ok", "recordsTotal": 3, "recordsFiltered": 3, "data": rows()}
    _, _, filings = parse_search(json.dumps(payload).encode(), SenateYear(2025), start=0)
    for cell in cells:
        body = report().replace(b"<td>--</td>", f"<td>{cell}</td>".encode(), 1)
        (row,) = parse_electronic_ptr(body, filings[0])["transactions"]
        assert (row["ticker_raw"], row["ticker"]) == (cell, None if cell == "--" else cell)
