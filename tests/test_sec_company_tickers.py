"""Offline build, provenance and failure checks for the SEC company ticker snapshot."""

import hashlib
import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import httpx
import pyarrow.parquet as pq
import pytest

from spicy_regs import ddk_bridge, key_index, table_joins
from spicy_regs.generations import verify_generation
from spicy_regs.pipelines import sec_company_tickers as sec

# Visual review, 2026-12-31. SEC JSON keys 0–19, in file order.
# The response digest and public input generations are in the join receipt.
SAMPLE = [
    ("AAPL", "0000320193"),
    ("GOOGL", "0001652044"),
    ("MSFT", "0000789019"),
    ("NVDA", "0001045810"),
    ("AMZN", "0001018724"),
    ("AVGO", "0001730168"),
    ("META", "0001326801"),
    ("TSLA", "0001318605"),
    ("BRK-B", "0001067983"),
    ("LLY", "0000059478"),
    ("WMT", "0000104169"),
    ("V", "0001403161"),
    ("JPM", "0000019617"),
    ("SKHY", "0002120882"),
    ("MU", "0000723125"),
    ("AMD", "0000002488"),
    ("XOM", "0002115436"),
    ("JNJ", "0000200406"),
    ("MA", "0001141391"),
    ("CSCO", "0000858877"),
]


def test_snapshot_preserves_symbols_and_multiple_share_classes(tmp_path):
    data = {
        str(i): {"cik_str": int(cik), "ticker": ticker, "title": "Fixture"} for i, (ticker, cik) in enumerate(SAMPLE)
    }
    data["20"] = {"cik_str": "1067983", "ticker": " brk-a ", "title": " Berkshire Hathaway "}
    body = json.dumps(data).encode()
    digest = "sha256:" + hashlib.sha256(body).hexdigest()

    def serve(request):
        assert request.method == "GET" and str(request.url) == sec.URL
        assert "sec-edgar" in request.headers["User-Agent"]
        assert "contact:" in request.headers["User-Agent"]
        return httpx.Response(200, content=body, headers={"Content-Type": "application/json"})

    artifact, evidence = sec.build(tmp_path, transport=httpx.MockTransport(serve))
    verify_generation(tmp_path / "generation", expected_pin=artifact.pin)
    table = pq.read_table(tmp_path / "generation" / f"{sec.TABLE}.parquet")
    assert table.schema.equals(sec.SCHEMA)
    rows = table.to_pylist()
    assert [(r["ticker"], r["cik"]) for r in rows] == [*SAMPLE, ("BRK-A", "0001067983")]
    for row in rows:
        raw = data[row["source_key"]]
        assert (row["ticker_raw"], row["cik_raw"], row["company_title"]) == (
            raw["ticker"],
            str(raw["cik_str"]),
            raw["title"],
        )
        assert (row["source_url"], row["source_sha256"]) == (sec.URL, digest)
    events = [json.loads(line) for line in (evidence / "journal.jsonl").read_text().splitlines()]
    (capture,) = [e for e in events if e["event"] == "capture"]
    assert (capture["evidence_policy"], capture["body_retained"], capture["sha256"]) == ("hash_only", False, digest)


@pytest.mark.parametrize(
    "body",
    [
        b"{}",
        b'{"0": {}, "0": {"cik_str": 1, "ticker": "A", "title": "A"}}',
        b'{"0": {"cik_str": 0, "ticker": "A", "title": "A"}}',
        b'{"0": {"cik_str": "12345678901", "ticker": "A", "title": "A"}}',
        b'{"0": {"cik_str": 1, "ticker": " ", "title": "A"}}',
        b'{"0": {"cik_str": 1, "ticker": "A"}}',
    ],
)
def test_invalid_response_cannot_make_a_partial_snapshot(tmp_path, body):
    transport = httpx.MockTransport(
        lambda _: httpx.Response(200, content=body, headers={"Content-Type": "application/json"})
    )
    with pytest.raises(ValueError):
        sec.build(tmp_path, transport=transport)
    assert not (tmp_path / "generation").exists()


@pytest.mark.parametrize("second_cik", [1, 2])
def test_duplicate_normalized_symbol_rejects_the_snapshot(tmp_path, second_cik):
    data = {
        "0": {"cik_str": 1, "ticker": "ABC", "title": "Fixture"},
        "1": {"cik_str": second_cik, "ticker": " abc ", "title": "Fixture"},
    }
    transport = httpx.MockTransport(lambda _: httpx.Response(200, json=data))
    with pytest.raises(ValueError, match="duplicate normalized ticker"):
        sec.build(tmp_path, transport=transport)
    assert not (tmp_path / "generation").exists()


def test_live_request_requires_a_real_contact_before_wrapping_the_transport(tmp_path, monkeypatch):
    monkeypatch.delenv("SPICY_DOCS_CONTACT_EMAIL", raising=False)
    with pytest.raises(ValueError, match="contact"):
        sec.build(tmp_path)


def test_unpublished_joins_reach_ddk_without_promoting_candidate_measurements():
    root = Path(__file__).parents[1]
    receipt_path = "docs/evidence/join-disclosures-ofac-2026-12-31.json"
    assert receipt_path not in table_joins.BASELINE_RECEIPTS
    receipt = json.loads((root / receipt_path).read_text())
    candidates = {r["join"]: r for r in receipt["results"]}
    # Register these only after the SEC snapshot and rebuilt House transactions publish to data.spicygov.ai.
    deferred = {
        "house_disclosure_transactions.ticker -> sec_company_tickers.ticker",
        "senate_disclosure_transactions.ticker -> sec_company_tickers.ticker",
    }
    joins = {j.name: j for j in table_joins.JOINS if {j.child, j.parent} & {sec.TABLE, "ofac_entity_feins"}}
    assert len(joins) == 7
    assert set(candidates) - set(joins) == deferred
    for name, join in joins.items():
        assert (join.baseline_keys, join.baseline_missing, join.kind) == (0, 0, "unmeasured")
        assert join.expected_cardinality == candidates[name]["expected_cardinality"]
    assert {(sec.TABLE, ("ticker",)), (sec.TABLE, ("cik",)), ("ofac_entity_feins", ("ein",))} <= set(
        key_index.SECOND_KEYS
    )
    families = (
        "house-disclosures",
        "senate-disclosures",
        "sec-company-tickers",
        "sec-edgar",
        "sec-dera-bulk",
        "ofac-sanctions",
        "irs-form990",
        "irs-527",
    )
    tables: list[Any] = [
        SimpleNamespace(table_name=s["name"], schema_obj=s, withheld_columns=())
        for family in families
        for s in json.loads((root / "data_dictionary/odcs/families" / f"{family}.odcs.json").read_text())["schema"]
    ]
    ids = {r["id"] for r in ddk_bridge._extract_ddk_relationships(tables)}
    assert {table_joins.catalog_link_id(j) for j in joins} <= ids
    assert ids.isdisjoint(table_joins.catalog_link_id(j) for j in deferred)
