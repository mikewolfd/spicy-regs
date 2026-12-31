"""Small consumer/failure checks; live-source acceptance is recorded separately."""

import json

import duckdb
import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_docs.sources.senate_disclosures import ORIGIN, HEADERS, SenateDisclosureError, SenateEfdReader
from spicy_regs.generations import verify_generation
from spicy_regs.pipelines import senate_disclosures
from spicy_regs.pipelines.senate_disclosures import amount_range, build, capture_year

IDS = [
    "10000000-0000-0000-0000-000000000001",
    "10000000-0000-0000-0000-000000000002",
    "10000000-0000-0000-0000-000000000003",
]


def rows():
    return [
        [
            "Jane",
            "Example",
            "Senator",
            f'<a href="/search/view/{kind}/{identity}/">Periodic Transaction Report for 06/01/2025{amendment}</a>',
            filed,
        ]
        for identity, kind, amendment, filed in [
            (IDS[0], "ptr", "", "06/01/2025"),
            (IDS[1], "ptr", " (Amendment 1)", "06/02/2025"),
            (IDS[2], "paper", "", "06/01/2025"),
        ]
    ]


def report(amended=False):
    suffix, filed = (" (Amendment 1)", "06/02/2025") if amended else ("", "06/01/2025")
    cells = ["1", "05/15/2025", "", "--", "Example Asset", "Stock", "Purchase", "$1,001 - $15,000", "--"]
    return (
        f"<h1>Periodic Transaction Report for 06/01/2025{suffix}</h1>"
        f'<h2 class="filedReport">Jane Example (Example, Jane)</h2><p class="muted"><strong>Filed {filed} @ 1:01 PM</strong></p>'
        "<h3>Transactions</h3><ul><li>(1 transactions total)</li></ul><table><thead><tr>"
        + "".join(f"<th>{h}</th>" for h in HEADERS)
        + "</tr></thead><tbody><tr>"
        + "".join(f"<td>{cell}</td>" for cell in cells)
        + "</tr></tbody></table>"
    ).encode()


def reader(requests, *, data=None):
    def respond(request):
        requests.append(str(request.url))
        is_search = request.url.path == "/search/report/data/"
        body = (
            json.dumps(
                {"result": "ok", "recordsTotal": 3, "recordsFiltered": 3, "data": rows() if data is None else data}
            ).encode()
            if is_search
            else report(IDS[1] in str(request.url))
        )
        return httpx.Response(
            200,
            stream=httpx.ByteStream(body),
            headers={"Content-Type": "application/json" if is_search else "text/html"},
        )

    return SenateEfdReader(
        cookie="sessionid=private", csrf="csrf-private", transport=httpx.MockTransport(respond), interval=0
    )


def test_capture_replay_refresh_and_source_linked_consumer(tmp_path):
    archive = tmp_path / "raw"
    requests = []
    r = reader(requests)
    try:
        captures = capture_year(tmp_path / "capture", year=2025, reader=r, archive_root=archive)
    finally:
        r.close()
    assert len(requests) == 3
    artifact = build(captures, tmp_path / "built", archive_root=archive)
    assert verify_generation(tmp_path / "built" / "generation", expected_pin=artifact.pin).pin == artifact.pin
    for name in ("senate_disclosure_reports", "senate_disclosure_transactions"):
        metadata = pq.read_metadata(tmp_path / "built" / "generation" / f"{name}.parquet")
        assert {
            metadata.row_group(group).column(col).compression
            for group in range(metadata.num_row_groups) for col in range(metadata.num_columns)
        } == {"ZSTD"}
    con = duckdb.connect()
    con.read_parquet(str(tmp_path / "built/generation/senate_disclosure_reports.parquet")).create_view("reports")
    con.read_parquet(str(tmp_path / "built/generation/senate_disclosure_transactions.parquet")).create_view(
        "transactions"
    )
    result = con.execute(
        "SELECT r.amendment_status,t.owner,t.ticker,t.ticker_raw,t.amount_lower_usd,t.amount_upper_usd,t.source_url,t.source_locator FROM reports r JOIN transactions t USING(report_id) ORDER BY r.submitted_date"
    ).fetchall()
    assert len(result) == 2
    assert result[1][:6] == ("numbered", "", None, "--", 1001, 15000)
    assert result[1][6:] == (ORIGIN + "/search/view/ptr/" + IDS[1] + "/", "table tbody tr:nth-of-type(1)")
    assert con.execute(
        "SELECT original_candidate_ids,amendment_link_status FROM reports WHERE amendment_status='numbered'"
    ).fetchone() == ([IDS[0]], "unique_candidate")
    assert con.execute(
        "SELECT parse_status,report_sha256,transaction_count FROM reports WHERE report_kind='paper'"
    ).fetchone() == ("unsupported_paper", None, None)
    requests = []
    r = reader(requests)
    try:
        refreshed = capture_year(tmp_path / "refresh", year=2025, prior=captures, reader=r, archive_root=archive)
    finally:
        r.close()
    assert len(requests) == 1
    assert json.loads(refreshed.read_text())["reused_reports"] == 2
    replay = build(refreshed, tmp_path / "replayed", archive_root=archive)
    assert replay.root["spec"]["tables"] == artifact.root["spec"]["tables"]


def test_incomplete_selection_and_original_tamper_refuse(tmp_path):
    requests = []
    r = reader(requests)
    try:
        capture = capture_year(tmp_path / "capture", year=2025, reader=r, archive_root=tmp_path / "raw")
    finally:
        r.close()
    selection = json.loads(capture.read_text())
    selection["reports"].pop(IDS[0])
    capture.write_text(json.dumps(selection))
    with pytest.raises(SenateDisclosureError, match="population"):
        build(capture, tmp_path / "bad-population", archive_root=tmp_path / "raw")
    selection["complete"] = False
    capture.write_text(json.dumps(selection))
    with pytest.raises(SenateDisclosureError, match="complete"):
        build(capture, tmp_path / "incomplete", archive_root=tmp_path / "raw")


def test_search_truncation_retains_failed_evidence(tmp_path):
    requests = []
    r = reader(requests, data=rows()[:1])
    try:
        with pytest.raises(SenateDisclosureError, match="truncated"):
            capture_year(tmp_path / "failed", year=2025, reader=r, archive_root=tmp_path / "raw")
    finally:
        r.close()
    assert json.loads((tmp_path / "failed/captures.partial.json").read_text())["complete"] is False
    outcomes = list((tmp_path / "failed/source-evidence").glob("*/artifact/artifact.json"))
    assert outcomes and json.loads(outcomes[0].read_text())["spec"]["outcome"] == "failed"


@pytest.mark.parametrize(
    "raw,expected",
    [
        ("$1,001 - $15,000", (1001, 15000, True, "closed_range")),
        ("Over $1,000,000", (1000000, None, False, "open_upper")),
        ("unknown", (None, None, None, "unresolved")),
    ],
)
def test_amounts_are_ranges_or_qualified_unknowns(raw, expected):
    assert amount_range(raw) == expected


def test_retained_original_size_pin_is_enforced(tmp_path):
    requests = []
    r = reader(requests)
    try:
        captures = capture_year(tmp_path / "capture", year=2025, reader=r, archive_root=tmp_path / "raw")
    finally:
        r.close()
    selected = json.loads(captures.read_text())
    selected["reports"][IDS[0]]["bytes"] += 1
    captures.write_text(json.dumps(selected))
    with pytest.raises(SenateDisclosureError, match="checksum/size"):
        build(captures, tmp_path / "bad-original", archive_root=tmp_path / "raw")


def test_duplicate_originals_keep_ambiguous_amendment_candidates(tmp_path):
    extra_id = "10000000-0000-0000-0000-000000000004"
    listing = rows()
    listing.append([*listing[0][:3], listing[0][3].replace(IDS[0], extra_id), listing[0][4]])

    def respond(request):
        body = (
            json.dumps({"result": "ok", "recordsTotal": 4, "recordsFiltered": 4, "data": listing}).encode()
            if request.url.path == "/search/report/data/"
            else report(IDS[1] in str(request.url))
        )
        return httpx.Response(
            200,
            stream=httpx.ByteStream(body),
            headers={"Content-Type": "application/json" if request.url.path == "/search/report/data/" else "text/html"},
        )

    r = SenateEfdReader(
        cookie="sessionid=private", csrf="csrf-private", transport=httpx.MockTransport(respond), interval=0
    )
    try:
        captures = capture_year(tmp_path / "capture", year=2025, reader=r, archive_root=tmp_path / "raw")
    finally:
        r.close()
    build(captures, tmp_path / "built", archive_root=tmp_path / "raw")
    with duckdb.connect() as con:
        result = con.execute(
            "SELECT original_candidate_ids,amendment_link_status FROM read_parquet(?) WHERE amendment_status='numbered'",
            [str(tmp_path / "built/generation/senate_disclosure_reports.parquet")],
        ).fetchone()
    assert result == ([IDS[0], extra_id], "ambiguous")


def test_explicit_partial_retains_declared_population_and_cannot_publish(tmp_path):
    from rulespec_artifacts import LocalMemberSource
    from spicy_regs.sources.publication import PublicationError, _stage_verified_generation

    requests = []
    r = reader(requests)
    try:
        capture = capture_year(tmp_path / "capture", year=2025, reader=r, archive_root=tmp_path / "raw")
    finally:
        r.close()
    selected = json.loads(capture.read_text())
    selected["reports"].pop(IDS[0])
    selected["complete"] = False
    selected["source_refusal"] = {"stage": "agreement", "status_code": 403, "body_retained": False}
    capture.write_text(json.dumps(selected))
    artifact = build(capture, tmp_path / "partial", archive_root=tmp_path / "raw", local_partial=True)
    assert artifact.root["spec"]["publicationStatus"] == "local-partial"
    with duckdb.connect() as con:
        result = con.execute(
            "SELECT report_id,parse_status,transaction_count FROM read_parquet(?) ORDER BY report_id",
            [str(tmp_path / "partial/generation/senate_disclosure_reports.parquet")],
        ).fetchall()
    assert result == [
        (IDS[0], "unrequested_electronic", None),
        (IDS[1], "parsed", 1),
        (IDS[2], "unsupported_paper", None),
    ]
    uploads = []
    with pytest.raises(PublicationError, match="partial candidate"):
        _stage_verified_generation(
            artifact,
            LocalMemberSource(tmp_path / "partial/generation"),
            upload_member=lambda *a, **k: uploads.append(a),
            client=None,
            bucket="unused",
            index={"families": {}},
        )
    assert not uploads


def test_build_joins_filing_years_and_links_an_amendment_to_last_years_report(tmp_path):
    archive = tmp_path / "raw"
    later = [r for r in rows() if "Amendment" in r[3]]
    later = [[*r[:4], "01/05/2026"] for r in later]
    captures = []
    for year, listing in ((2025, [r for r in rows() if "Amendment" not in r[3]]), (2026, later)):

        def respond(request, listing=listing, year=year):
            is_search = request.url.path == "/search/report/data/"
            body = report(year == 2026).replace(b"06/02/2025", b"01/05/2026")
            if is_search:
                count = len(listing)
                body = json.dumps(
                    {"result": "ok", "recordsTotal": count, "recordsFiltered": count, "data": listing}
                ).encode()
            return httpx.Response(
                200,
                stream=httpx.ByteStream(body),
                headers={"Content-Type": "application/json" if is_search else "text/html"},
            )

        r = SenateEfdReader(
            cookie="sessionid=private", csrf="csrf-private", transport=httpx.MockTransport(respond), interval=0
        )
        try:
            captures.append(capture_year(tmp_path / str(year), year=year, reader=r, archive_root=archive))
        finally:
            r.close()
    # Order given doesn't matter: the oldest year comes first.
    build(captures[::-1], tmp_path / "built", archive_root=archive)
    with duckdb.connect() as con:
        path = str(tmp_path / "built/generation/senate_disclosure_{}.parquet")
        assert con.execute(
            "SELECT filing_year, count(*) FROM read_parquet(?) GROUP BY 1 ORDER BY 1", [path.format("reports")]
        ).fetchall() == [(2025, 2), (2026, 1)]
        assert con.execute(
            "SELECT filing_year FROM read_parquet(?) ORDER BY 1", [path.format("transactions")]
        ).fetchall() == [(2025,), (2026,)]
        assert con.execute(
            "SELECT original_candidate_ids, amendment_link_status FROM read_parquet(?) WHERE filing_year = 2026",
            [path.format("reports")],
        ).fetchone() == ([IDS[0]], "unique_candidate")
    with pytest.raises(SenateDisclosureError, match="same filing year"):
        build([captures[0], captures[0]], tmp_path / "repeated", archive_root=archive)


def test_build_refuses_to_drop_a_published_year(tmp_path, monkeypatch):
    published = tmp_path / "published.parquet"
    pq.write_table(pa.table({"filing_year": pa.array([2025, 2025, 2026], pa.int32())}), published)
    monkeypatch.setattr(senate_disclosures, "published_table", lambda *_: published)
    senate_disclosures.require_published_years(tmp_path / "index.json", [2025, 2026, 2027])
    with pytest.raises(SenateDisclosureError, match=r"drop published filing years \[2025\]"):
        senate_disclosures.require_published_years(tmp_path / "index.json", [2026])


def test_duplicate_printed_trades_and_bare_heading_preserve_report_links(tmp_path, monkeypatch):
    archive = tmp_path / "raw"
    source = reader([])
    try:
        captures = capture_year(tmp_path / "capture", year=2025, reader=source, archive_root=archive)
    finally:
        source.close()
    parse = senate_disclosures.parse_electronic_ptr

    def duplicate(body, filing):
        parsed = parse(body, filing)
        trade = parsed["transactions"][0]
        duplicate_row = {**trade, "raw_cells": ["2", *trade["raw_cells"][1:]]}
        return {**parsed, "transactions": [trade, duplicate_row], "transaction_count": 2, "filer_heading": "Senator"}

    monkeypatch.setattr(senate_disclosures, "parse_electronic_ptr", duplicate)
    build(captures, tmp_path / "built", archive_root=archive)
    generation = tmp_path / "built/generation"
    reports = pq.read_table(generation / "senate_disclosure_reports.parquet").to_pylist()
    trades = pq.read_table(generation / "senate_disclosure_transactions.parquet").to_pylist()
    assert {r["report_id"] for r in trades} == set(IDS[:2]) and len(trades) == 2
    assert all(r["filer_heading"] is None and r["filer_label"] is None for r in reports)
    assert all("Senator" in r["raw_search_cells_json"] for r in reports)
    assert sum(r["transaction_count"] or 0 for r in reports) == 2
    journals = list(tmp_path.glob("*/source-evidence/*/artifact/journal.jsonl"))
    assert len(journals) == 2 and all("blob_member" not in path.read_text() for path in journals)
