"""IRS exempt organization roster: complete region list, separate outcomes, reconciliation and safe selection."""

from datetime import date
import io
import json
import os
from pathlib import Path
import subprocess
import sys

import duckdb
import httpx
import pytest
import yaml

from spicy_regs import data_dictionary as dd
from spicy_regs import local_publication
from spicy_regs import mcp_server
from spicy_regs import odcs_contracts
from spicy_regs import table_joins
from spicy_regs.pipelines import irs_eo_bmf as pipeline
from spicy_regs.sources import publication
from spicy_regs.sources.irs_eo_bmf import (
    DIRECTORY_URL,
    HEADER,
    REGIONS,
    EmptyRegion,
    RosterError,
    read_directory,
    read_region,
    region_url,
)
from spicy_regs.transforms.build_irs_eo_bmf import FAMILY, ORGANIZATIONS, REGION_FILES, SCHEMAS, region_rows
from tests.generation_fakes import Store

STATED = {
    "eo1": "Connecticut, Maine, Massachusetts, New Hampshire, New Jersey, New York, Rhode Island, Vermont.",
    "eo2": "Delaware, District of Columbia, Illinois, Indiana, Iowa, Kentucky, Maryland, Michigan, Minnesota, "
    "Nebraska, North Carolina, North Dakota, Ohio, Pennsylvania, South Carolina, South Dakota, Virginia, "
    "West Virginia, Wisconsin.",
    "eo3": "Alabama, Alaska, Arkansas, Arizona, California, Colorado, Florida, Georgia, Hawaii, Idaho, Kansas, "
    "Louisiana, Mississippi, Missouri, Montana, Nevada, New Mexico, Oklahoma, Oregon, Texas, Tennessee, Utah, "
    "Washington, Wyoming",
    "eo4": "International and all others.",
}


def page(count, stated=STATED, posting_date="12/08/2026"):
    regions = "".join(
        f'<p>Region {name[2:]}: <a href="/pub/irs-soi/{name}.csv" title="{name}.csv">Area {name[2:]} (CSV)</a>: '
        f"Includes {states}</p>"
        for name, states in stated.items()
    )
    return (
        "<html><body><h2>Exempt organizations by state and region</h2>"
        f"<p>Updated data posting date: <strong>{posting_date}</strong></p><p>Record Count:&nbsp;<strong>{count:,}&nbsp;"
        '</strong></p><h3>CSV files by state</h3><p><a href="/pub/irs-soi/eo_al.csv">Alabama</a></p>'
        f"<h3>CSV files by region</h3>{regions}"
        '<ul><li><a href="/pub/irs-soi/eo_xx.csv">International</a></li></ul></body></html>'
    ).encode()


def record(ein, name, state, **overrides):
    fields: dict[str, str] = {col: "" for col in HEADER}
    fields.update(
        EIN=ein,
        NAME=name,
        STREET="PO BOX 1",
        CITY="ANYTOWN",
        STATE=state,
        ZIP="00000-0000",
        SUBSECTION="03",
        RULING="201111",
        STATUS="01",
        ASSET_AMT="0",
        INCOME_AMT="",
        REVENUE_AMT="-5",
    )
    fields.update(overrides)
    return fields


def region_csv(*records):
    def cell(value):
        return f'"{value}"' if "," in value else value

    lines = [",".join(HEADER), *(",".join(cell(row[name]) for name in HEADER) for row in records)]
    return ("\r\n".join(lines) + "\r\n").encode()


FILES = {
    "eo1": region_csv(record("010000001", "FIRST,INC", "ME"), record("010000002", "SECOND", "NY")),
    "eo2": region_csv(record("020000001", "THIRD", "OH")),
    "eo3": region_csv(record("030000001", "FOURTH", "AZ", RULING="000000")),
    "eo4": region_csv(record("040000001", "FIFTH", "", CITY="JAPAN"), record("040000002", "SIXTH", "PR")),
}


def serve(files=FILES, count=6, statuses=None, body=None, last_modified=None, posting_date="12/08/2026"):
    statuses = statuses or {}
    last_modified = last_modified or {}

    def handler(request):
        url = str(request.url)
        if url == DIRECTORY_URL:
            return httpx.Response(
                200, content=body or page(count, posting_date=posting_date), headers={"content-type": "text/html"}
            )
        name = next(name for name in REGIONS if url == region_url(name))
        if name in statuses:
            return httpx.Response(statuses[name], content=b"no", headers={"content-type": "text/plain"})
        headers = {"content-type": "text/csv"}
        if last_modified.get(name):
            headers["last-modified"] = last_modified[name]
        return httpx.Response(200, content=files[name], headers=headers)

    return httpx.MockTransport(handler)


def built(tmp_path, selection, name="build"):
    pipeline.build(selection, tmp_path / name)
    return tmp_path / name / "generation"


def test_directory_states_date_count_and_the_complete_region_list():
    directory = read_directory(page(1_990_059))
    assert (directory["posting_date"], directory["record_count"]) == ("2026-12-08", 1_990_059)
    assert {name: entry["states"] and tuple(entry["states"]) for name, entry in directory["regions"].items()} == REGIONS


@pytest.mark.parametrize(
    "stated",
    [
        {**STATED, "eo5": "Guam."},  # a fifth regional file
        {name: states for name, states in STATED.items() if name != "eo2"},  # a missing region
        {**STATED, "eo1": STATED["eo1"].replace("Vermont", "Ohio")},  # a regrouped state
        {**STATED, "eo4": "Puerto Rico."},  # the residual file redefined
    ],
)
def test_directory_with_another_region_inventory_refuses(stated):
    with pytest.raises(RosterError):
        read_directory(page(6, stated))


def test_complete_capture_builds_one_snapshot_with_source_lines_and_literal_values(tmp_path):
    selection = pipeline.acquire(tmp_path / "acquire", transport=serve())
    assert {name: (entry["status"], entry["rows"]) for name, entry in selection["regions"].items()} == {
        "eo1": ("captured", 2),
        "eo2": ("captured", 1),
        "eo3": ("captured", 1),
        "eo4": ("captured", 2),
    }
    generation = built(tmp_path, selection)
    rows = duckdb.sql(
        f"SELECT ein, name, state, city, ruling_month, asset_amount, income_amount, revenue_amount, source_region, "
        f"source_row_number, CAST(snapshot_date AS VARCHAR), source_sha256 "
        f"FROM '{generation / (ORGANIZATIONS + '.parquet')}' ORDER BY ein"
    ).fetchall()
    assert [row[0] for row in rows] == ["010000001", "010000002", "020000001", "030000001", "040000001", "040000002"]
    # A quoted comma stays in the name; an empty amount is NULL while a printed zero stays zero.
    assert rows[0][1:3] == ("FIRST,INC", "ME") and rows[0][5:8] == (0, None, -5)
    assert rows[1][8:11] == ("eo1", 3, "2026-12-08") and rows[1][11] == selection["regions"]["eo1"]["sha256"]
    assert rows[4][2:4] == (None, "JAPAN")
    assert rows[0][4] == "201111" and rows[3][4] is None
    inventory = duckdb.sql(
        f"SELECT source_region, records, declared_record_count, snapshot_record_count "
        f"FROM '{generation / (REGION_FILES + '.parquet')}' ORDER BY 1"
    ).fetchall()
    assert inventory == [("eo1", 2, 6, 6), ("eo2", 1, 6, 6), ("eo3", 1, 6, 6), ("eo4", 2, 6, 6)]


@pytest.mark.parametrize("value", ["", "000000", "000012", "202600", "202613", "0000", "00", "2026xx"])
def test_invalid_year_months_do_not_erase_other_zero_codes(value):
    data = region_csv(
        record("010000001", "Missing", "ME", RULING=value, TAX_PERIOD=value, ACTIVITY="000000"),
        record("010000002", "Valid", "ME", RULING="190001", TAX_PERIOD="209812"),
    )
    capture = {"request_url": region_url("eo1"), "sha256": "fixture"}
    missing, valid = region_rows(io.BytesIO(data), "eo1", capture, date(2026, 12, 8))
    assert missing["ruling_month"] is None and missing["tax_period"] is None
    assert missing["activity_codes"] == "000000" and missing["asset_amount"] == 0
    assert (valid["ruling_month"], valid["tax_period"]) == ("190001", "209812")


def test_missing_refused_and_empty_regions_stay_separate_and_refuse_the_build(tmp_path):
    header_only = region_csv()
    selection = pipeline.acquire(
        tmp_path / "acquire",
        transport=serve({**FILES, "eo4": header_only}, statuses={"eo2": 404, "eo3": 403}),
    )
    assert {name: entry["status"] for name, entry in selection["regions"].items()} == {
        "eo1": "captured",
        "eo2": "missing",
        "eo3": "refused",
        "eo4": "empty",
    }
    assert selection["regions"]["eo2"]["http_status"] == 404 and "sha256" not in selection["regions"]["eo3"]
    with pytest.raises(RosterError, match="empty: eo4; missing: eo2; refused: eo3"):
        pipeline.build(selection, tmp_path / "build")
    assert not (tmp_path / "build").exists()


def test_zero_byte_region_is_empty(tmp_path):
    selection = pipeline.acquire(tmp_path / "acquire", transport=serve({**FILES, "eo2": b""}))
    assert selection["regions"]["eo2"]["status"] == "empty"


def test_chunked_zero_byte_region_without_content_length_is_empty_and_empty_error_text_is_failed(tmp_path):
    class EmptyStream(httpx.SyncByteStream):
        def __iter__(self):
            return iter(())

    def handler(request):
        url = str(request.url)
        if url == DIRECTORY_URL:
            return httpx.Response(200, content=page(6), headers={"content-type": "text/html"})
        name = next(name for name in REGIONS if url == region_url(name))
        if name == "eo2":
            return httpx.Response(200, stream=EmptyStream(), headers={"content-type": "text/csv"})
        return httpx.Response(200, content=FILES[name], headers={"content-type": "text/csv"})

    selection = pipeline.acquire(tmp_path / "acquire", transport=httpx.MockTransport(handler))
    assert selection["regions"]["eo2"]["status"] == "empty"
    # A non-empty HTTP 200 whose error message happens to contain "empty" must be classified as failed, not empty.
    assert pipeline._failed_outcome((200, "128", 128), RosterError("empty column value"))["status"] == "failed"
    assert pipeline._failed_outcome((200, "128", 128), EmptyRegion("no header"))["status"] == "empty"


def test_region_reader_refuses_empty_header_mismatch_and_field_count_mismatch():
    with pytest.raises(EmptyRegion):
        list(read_region(io.BytesIO(b"")))
    with pytest.raises(RosterError, match="header differs"):
        list(read_region(io.BytesIO(b"EIN,WRONG\r\n010000001,FOO\r\n")))
    bad_fields = (",".join(HEADER) + "\r\n010000001,ONLY_TWO\r\n").encode()
    with pytest.raises(RosterError, match="has 2 fields; expected 28"):
        list(read_region(io.BytesIO(bad_fields)))


def test_http_401_410_500_and_malformed_csv_outcomes_stay_separate_and_refuse_build(tmp_path):
    bad_header = b"EIN,WRONG\r\n010000001,FOO\r\n"
    bad_fields = (",".join(HEADER) + "\r\n040000001,ONLY_TWO\r\n").encode()
    selection = pipeline.acquire(
        tmp_path / "acquire-status",
        transport=serve({**FILES, "eo4": bad_fields}, statuses={"eo1": 401, "eo2": 410, "eo3": 500}),
    )
    assert {name: entry["status"] for name, entry in selection["regions"].items()} == {
        "eo1": "refused",
        "eo2": "missing",
        "eo3": "failed",
        "eo4": "failed",
    }
    assert (selection["regions"]["eo1"]["http_status"], selection["regions"]["eo2"]["http_status"]) == (401, 410)
    assert selection["regions"]["eo3"]["http_status"] == 500
    assert selection["regions"]["eo4"]["error_type"] == "RosterError"
    with pytest.raises(RosterError, match="failed: eo3, eo4; missing: eo2; refused: eo1"):
        pipeline.build(selection, tmp_path / "build-status")
    assert not (tmp_path / "build-status").exists()

    selection_header = pipeline.acquire(tmp_path / "acquire-header", transport=serve({**FILES, "eo1": bad_header}))
    assert selection_header["regions"]["eo1"]["status"] == "failed"
    assert selection_header["regions"]["eo1"]["error_type"] == "RosterError"
    with pytest.raises(RosterError, match="failed: eo1"):
        pipeline.build(selection_header, tmp_path / "build-header")
    assert not (tmp_path / "build-header").exists()


def test_absent_selection_region_is_reported_distinct_from_http_missing(tmp_path):
    selection = pipeline.acquire(tmp_path / "acquire", transport=serve(statuses={"eo2": 404}))
    selection["regions"].pop("eo4")
    with pytest.raises(RosterError, match="absent: eo4; captured: eo1, eo3; missing: eo2"):
        pipeline.build(selection, tmp_path / "build")
    assert not (tmp_path / "build").exists()


@pytest.mark.parametrize(
    ("files", "count", "message"),
    [
        (FILES, 7, "declares 7"),  # fewer records than the page declares
        ({**FILES, "eo2": region_csv(record("010000001", "FIRST AGAIN", "OH"))}, 6, "repeats 1 EINs"),
        ({**FILES, "eo1": region_csv(record("010000001", "FIRST", "OH"))}, 5, "outside the region's stated list"),
        ({**FILES, "eo4": region_csv(record("040000001", "FIFTH", "NY"))}, 5, "outside the region's stated list"),
        ({**FILES, "eo3": region_csv(record("03000001", "SHORT EIN", "AZ"))}, 6, "nine-digit EIN"),
        ({**FILES, "eo3": region_csv(record("030000001", "   ", "AZ"))}, 6, "nine-digit EIN or a name"),
        ({**FILES, "eo3": region_csv(record("030000001", "FOURTH", "AZ", ASSET_AMT="12.50"))}, 6, "whole-dollar amount"),
    ],
)
def test_unreconciled_snapshots_refuse(tmp_path, files, count, message):
    selection = pipeline.acquire(tmp_path / "acquire", transport=serve(files, count))
    with pytest.raises(RosterError, match=message):
        pipeline.build(selection, tmp_path / "build")
    assert not (tmp_path / "build" / "generation").exists()


@pytest.mark.parametrize(("field", "tampered"), [("record_count", 7), ("posting_date", "2026-12-09")])
def test_page_drift_between_selection_and_retained_page_refuses(tmp_path, field, tampered):
    selection = pipeline.acquire(tmp_path / "acquire", transport=serve())
    selection["directory"][field] = tampered
    with pytest.raises(RosterError, match="differs from its selected posting date or record count"):
        pipeline.build(selection, tmp_path / "build")
    assert not (tmp_path / "build" / "generation").exists()


def test_reviewed_count_difference_applies_only_to_its_exact_page_regions_and_totals(tmp_path, monkeypatch):
    digest, reviewed = next(iter(pipeline.REVIEWED_RECORD_COUNTS.items()))
    regions = reviewed["regions"]
    assert set(regions) == set(REGIONS)
    assert "typo" in pipeline.reconcile_record_count(digest, reviewed["declared"], reviewed["observed"], regions)
    with pytest.raises(RosterError):
        pipeline.reconcile_record_count(digest, reviewed["declared"], reviewed["observed"] - 1, regions)
    with pytest.raises(RosterError):
        pipeline.reconcile_record_count("sha256:" + "0" * 64, reviewed["declared"], reviewed["observed"], regions)
    with pytest.raises(RosterError):
        pipeline.reconcile_record_count(
            digest, reviewed["declared"], reviewed["observed"], {**regions, "eo4": "sha256:" + "0" * 64}
        )

    # End-to-end check: build & describe_generation enforce the four regional digests on a reviewed exception.
    selection = pipeline.acquire(tmp_path / "acquire", transport=serve(FILES, count=5))
    synthetic_regions = {name: selection["regions"][name]["sha256"] for name in REGIONS}
    monkeypatch.setitem(
        pipeline.REVIEWED_RECORD_COUNTS,
        selection["directory"]["sha256"],
        {
            "declared": 5,
            "observed": 6,
            "regions": synthetic_regions,
            "determination": "Synthetic reviewed count difference.",
        },
    )
    generation = built(tmp_path, selection, name="reviewed-build")
    described = pipeline.describe_generation(generation)
    assert described["record_count_determination"] == "Synthetic reviewed count difference."

    # Replacing a regional digest in the reviewed table causes describe_generation to refuse.
    monkeypatch.setitem(
        pipeline.REVIEWED_RECORD_COUNTS,
        selection["directory"]["sha256"],
        {
            "declared": 5,
            "observed": 6,
            "regions": {**synthetic_regions, "eo4": "sha256:" + "0" * 64},
            "determination": "Synthetic reviewed count difference.",
        },
    )
    with pytest.raises(RosterError):
        pipeline.describe_generation(generation)


def test_failed_selection_keeps_the_previous_selection(tmp_path):
    selection = pipeline.acquire(tmp_path / "acquire", transport=serve())
    generation = built(tmp_path, selection)
    pointer = tmp_path / "selected" / "irs-eo-bmf.json"
    first = pipeline.select(generation, pointer)
    assert first["snapshot_record_count"] == 6 and set(first["regions"]) == set(REGIONS)
    assert (
        first["tables"][ORGANIZATIONS]["sha256"] == json.loads(pointer.read_text())["tables"][ORGANIZATIONS]["sha256"]
    )
    before = pointer.read_bytes()

    # A later candidate whose organization table lost a region cannot replace the selection.
    broken = tmp_path / "broken"
    broken.mkdir()
    for member in generation.iterdir():
        (broken / member.name).write_bytes(member.read_bytes())
    duckdb.sql(
        f"COPY (SELECT * FROM '{generation / (ORGANIZATIONS + '.parquet')}' WHERE source_region <> 'eo4') "
        f"TO '{broken / (ORGANIZATIONS + '.parquet')}' (FORMAT parquet)"
    )
    with pytest.raises(RosterError):
        pipeline.select(broken, pointer)
    assert pointer.read_bytes() == before and not pointer.with_name(pointer.name + ".pending").exists()


def test_irs_eo_bmf_enrollment_in_dictionary_odcs_mcp_explorer_joins_and_local_publication():
    assert FAMILY in local_publication.LOCAL_FAMILIES
    assert local_publication._family_schemas(FAMILY) == SCHEMAS
    for table in (ORGANIZATIONS, REGION_FILES):
        assert table in dd.TABLES
        assert table in dd.MCP_QUERYABLE
        assert table in mcp_server.TABLES
    assert odcs_contracts.FAMILY_TABLES[FAMILY] == (ORGANIZATIONS, REGION_FILES)
    loaded = odcs_contracts.load_enrolled_family_contract(FAMILY)
    assert loaded is not None
    contract, _ = loaded
    assert contract["id"] == f"urn:spicy-regs:odcs:family:{FAMILY}"
    assert {item["name"] for item in contract["schema"]} == {ORGANIZATIONS, REGION_FILES}

    explorer = json.loads((Path(__file__).parents[1] / "src/spicy_regs/explorer_sources.json").read_text())
    assert FAMILY in explorer["sources"] and FAMILY in explorer["families"]
    assert explorer["tables"][ORGANIZATIONS]["sources"] == [FAMILY]
    assert explorer["tables"][REGION_FILES]["sources"] == [FAMILY]

    declared_joins = {j.name: j for j in table_joins.JOINS}
    expected_joins = {
        "irs_eo_bmf.source_region -> irs_eo_bmf_region_files.source_region",
        "irs_eo_bmf.ein -> irs990_filings.ein",
        "irs_eo_bmf.ein -> irs990_grants.recipient_ein",
        "irs_eo_bmf.ein -> irs527_form8871.ein",
    }
    assert expected_joins <= set(declared_joins)
    assert table_joins.declaration_errors(dd.expected_schemas()) == []
    for ein_join_name in (
        "irs_eo_bmf.ein -> irs990_filings.ein",
        "irs_eo_bmf.ein -> irs990_grants.recipient_ein",
        "irs_eo_bmf.ein -> irs527_form8871.ein",
    ):
        join = declared_joins[ein_join_name]
        assert join.child_transforms == ("hyphenless_ein",)
        assert join.parent_transforms == ("hyphenless_ein",)


def test_regional_last_modified_consistency_accepts_aligned_and_refuses_stale_or_divergent(tmp_path):
    aligned = {
        "eo1": "Mon, 07 Dec 2026 05:11:52 GMT",
        "eo2": "Mon, 07 Dec 2026 05:11:55 GMT",
        "eo3": "Mon, 07 Dec 2026 05:11:58 GMT",
        "eo4": "Mon, 07 Dec 2026 05:12:01 GMT",
    }
    captures = pipeline.acquire(tmp_path / "acq-aligned", transport=serve(last_modified=aligned))
    plan = pipeline.assess_refresh(captures)
    assert plan["action"] == "publish" and plan["changed_regions"] == list(REGIONS)
    gen = built(tmp_path, captures, name="build-aligned")
    described = pipeline.describe_generation(gen)
    assert described["regions"]["eo1"]["last_modified"] == aligned["eo1"]

    # Divergent regional Last-Modified (eo4 stuck on previous month) refuses in assess_refresh and build.
    divergent = {**aligned, "eo4": "Mon, 09 Nov 2026 05:12:01 GMT"}
    captures_div = pipeline.acquire(tmp_path / "acq-div", transport=serve(last_modified=divergent))
    with pytest.raises(RosterError, match="inconsistent regional posting"):
        pipeline.assess_refresh(captures_div)
    with pytest.raises(RosterError, match="inconsistent regional posting"):
        pipeline.build(captures_div, tmp_path / "build-div")
    assert not (tmp_path / "build-div" / "generation").exists()

    # All regions >14 days behind posting_date refuses as stale.
    all_stale = {name: "Mon, 09 Nov 2026 05:11:52 GMT" for name in REGIONS}
    captures_stale = pipeline.acquire(tmp_path / "acq-stale", transport=serve(last_modified=all_stale))
    with pytest.raises(RosterError, match="stale or inconsistent region"):
        pipeline.assess_refresh(captures_stale)

    # Partial Last-Modified presence and unreadable headers also refuse.
    partial_lm = {k: v for k, v in aligned.items() if k != "eo3"}
    with pytest.raises(RosterError, match="mixes regions with and without Last-Modified"):
        pipeline.validate_region_last_modified("2026-12-08", partial_lm)
    with pytest.raises(RosterError, match="unreadable Last-Modified"):
        pipeline.validate_region_last_modified("2026-12-08", {**aligned, "eo2": "not-a-http-date"})


def test_weekly_refresh_lifecycle_unchanged_refusals_and_recovery_after_incomplete_input(tmp_path, monkeypatch):
    monkeypatch.setattr(local_publication, "DRY_RUN_FREE_FLOOR_BYTES", 0)
    lm_dec = {name: "Mon, 07 Dec 2026 05:11:52 GMT" for name in REGIONS}
    dec_captures = pipeline.acquire(tmp_path / "acq-dec", transport=serve(last_modified=lm_dec, posting_date="12/08/2026"))
    dec_artifact, dec_evidence = pipeline.build(dec_captures, tmp_path / "build-dec")
    dec_gen = tmp_path / "build-dec" / "generation"

    # Publish December generation into an in-memory Store to stand in for R2.
    store = Store()
    published_index = publication.publish_generation(
        dec_gen,
        client=store,
        bucket="fixture",
        prior_index=publication.empty_index(),
        evidence_directories=(dec_evidence,),
    )
    index_bytes = store.objects[publication.INDEX_V2_KEY]
    dec_digest = published_index["families"][FAMILY]["artifactDigest"]
    seen_user_agents: list[str] = []

    def serve_r2(request: httpx.Request) -> httpx.Response:
        seen_user_agents.append(request.headers.get("user-agent", ""))
        key = request.url.path.lstrip("/")
        if key not in store.objects:
            return httpx.Response(404)
        return httpx.Response(200, content=store.objects[key])

    # 1. Read published state + prior mirror over HTTP transport; verify User-Agent, expect_prior, and tamper refusal.
    state = pipeline.read_published_state(
        index_bytes,
        base_url="https://data.spicygov.example",
        prior_mirror_dir=tmp_path / "prior-mirror",
        expect_prior=dec_digest.removeprefix("sha256:")[:12],
        transport=httpx.MockTransport(serve_r2),
    )
    assert state["present"] is True
    assert state["snapshot_date"] == "2026-12-08"
    assert state["artifact_digest"] == dec_digest
    assert state["read_index"] and Path(state["read_index"]).is_file()
    assert seen_user_agents and all(ua == pipeline.DEFAULT_USER_AGENT for ua in seen_user_agents)
    with pytest.raises(RosterError, match="does not match expect_prior"):
        pipeline.read_published_state(
            index_bytes,
            base_url="https://data.spicygov.example",
            expect_prior="deadbeef1234",
            transport=httpx.MockTransport(serve_r2),
        )
    # Tampered remote region_files bytes refuse fail-closed on SHA-256/byte-size pin mismatch.
    tampered_key = f"{published_index['families'][FAMILY]['prefix']}/{REGION_FILES}.parquet"
    original_regions = store.objects[tampered_key]
    store.objects[tampered_key] = b"corrupted"
    try:
        with pytest.raises(RosterError, match="differs from pinned"):
            pipeline.read_published_state(
                index_bytes,
                base_url="https://data.spicygov.example",
                transport=httpx.MockTransport(serve_r2),
            )
    finally:
        store.objects[tampered_key] = original_regions

    # 2. Unchanged weekly poll returns action="unchanged" (zero writes), including when IRS makes
    # a cosmetic HTML edit to the directory page while posting_date, declared count, and all 4 CSVs stay identical.
    unchanged_plan = pipeline.assess_refresh(dec_captures, prior=state)
    assert unchanged_plan["action"] == "unchanged" and unchanged_plan["changed_regions"] == []
    assert unchanged_plan["directory_page_changed"] is False

    cosmetic_captures = json.loads(json.dumps(dec_captures))
    cosmetic_captures["directory"]["sha256"] = "sha256:" + ("a" * 64)
    cosmetic_plan = pipeline.assess_refresh(cosmetic_captures, prior=state)
    assert cosmetic_plan["action"] == "unchanged"
    assert cosmetic_plan["changed_regions"] == []
    assert cosmetic_plan["directory_page_changed"] is True
    assert cosmetic_plan["prior_directory_sha256"] == state["directory_sha256"]

    # If the IRS fixes the declared count on the same posting date, assess_refresh triggers a metadata refresh.
    count_fixed = json.loads(json.dumps(dec_captures))
    count_fixed["directory"]["record_count"] = int(state["declared_record_count"]) + 1
    assert pipeline.assess_refresh(count_fixed, prior=state)["action"] == "publish"

    # 3. Stale posting date regression (Nov < Dec) refuses, leaving live index untouched.
    lm_nov = {name: "Mon, 09 Nov 2026 05:11:52 GMT" for name in REGIONS}
    nov_captures = pipeline.acquire(tmp_path / "acq-nov", transport=serve(last_modified=lm_nov, posting_date="11/10/2026"))
    with pytest.raises(RosterError, match="predates published snapshot 2026-12-08"):
        pipeline.assess_refresh(nov_captures, prior=state)

    # 4. Inconsistent rollover (Jan posting date while all 4 CSVs stay identical to Dec) refuses.
    lm_jan = {name: "Mon, 11 Jan 2027 05:11:52 GMT" for name in REGIONS}
    inconsistent_jan = pipeline.acquire(
        tmp_path / "acq-jan-inconsistent", transport=serve(last_modified=lm_jan, posting_date="01/12/2027")
    )
    with pytest.raises(RosterError, match="all four regional CSV digests stayed unchanged"):
        pipeline.assess_refresh(inconsistent_jan, prior=state)

    # 5. Incomplete weekly capture (eo2=404, eo3=403) refuses before build; prior published family stays intact.
    incomplete_jan = pipeline.acquire(
        tmp_path / "acq-jan-incomplete",
        transport=serve(statuses={"eo2": 404, "eo3": 403}, last_modified=lm_jan, posting_date="01/12/2027"),
    )
    with pytest.raises(RosterError, match="missing: eo2; refused: eo3"):
        pipeline.assess_refresh(incomplete_jan, prior=state)
    assert store.objects[publication.INDEX_V2_KEY] == index_bytes

    # 6. Recovery on next complete January snapshot: builds inheriting prior pin and passes dry-run publish.
    jan_files = {
        **FILES,
        "eo1": region_csv(
            record("010000001", "FIRST,INC", "ME"),
            record("010000002", "SECOND", "NY"),
            record("010000003", "NEW ORG", "VT"),
        ),
    }
    jan_captures = pipeline.acquire(
        tmp_path / "acq-jan-good",
        transport=serve(files=jan_files, count=7, last_modified=lm_jan, posting_date="01/12/2027"),
    )
    jan_plan = pipeline.assess_refresh(jan_captures, prior=state)
    assert jan_plan["action"] == "publish" and jan_plan["changed_regions"] == ["eo1"]
    jan_artifact, jan_evidence = pipeline.build(
        jan_captures,
        tmp_path / "build-jan",
        read_index=Path(state["read_index"]),
    )
    jan_gen = tmp_path / "build-jan" / "generation"
    live_index_file = tmp_path / "live-index.json"
    live_index_file.write_bytes(index_bytes)
    dry_out = tmp_path / "jan-dry-run"
    local_publication.main(
        [
            "--generation", str(jan_gen),
            "--family", FAMILY,
            "--evidence", str(jan_evidence),
            "--expect-prior", dec_digest.removeprefix("sha256:")[:12],
            "--live-index", str(live_index_file),
            "--dry-run",
            "--scratch-raw",
            "--require-odcs-contract",
            "--output", str(dry_out),
        ]
    )
    receipt = json.loads((dry_out / "dry-run.json").read_text())
    assert receipt["status"] == "dry_run_accepted"
    assert receipt["etlReceipts"] is None
    assert receipt["artifactDigest"] == jan_artifact.pin.artifact_digest
    assert receipt["tables"]["irs_eo_bmf.parquet"]["rows"] == 7
    assert receipt["tables"]["irs_eo_bmf.parquet"]["priorRows"] == 6
    assert receipt["odcs_schema_parity"]["contract_id"] == f"urn:spicy-regs:odcs:family:{FAMILY}"
    assert receipt["other_family_changes"] == []
    assert live_index_file.read_bytes() == index_bytes


def test_publish_local_generation_refuses_incomplete_or_stale_irs_eo_bmf_generation(tmp_path, monkeypatch):
    monkeypatch.setattr(local_publication, "DRY_RUN_FREE_FLOOR_BYTES", 0)
    lm_dec = {name: "Mon, 07 Dec 2026 05:11:52 GMT" for name in REGIONS}
    captures = pipeline.acquire(tmp_path / "acq", transport=serve(last_modified=lm_dec))
    _, evidence = pipeline.build(captures, tmp_path / "build")
    gen = tmp_path / "build" / "generation"
    live = tmp_path / "live.json"
    live.write_text(json.dumps(publication.empty_index()))

    # Missing eo4 rows in irs_eo_bmf.parquet is refused fail-closed before touching live index.
    broken_missing = tmp_path / "broken-missing"
    broken_missing.mkdir()
    for member in gen.iterdir():
        (broken_missing / member.name).write_bytes(member.read_bytes())
    duckdb.sql(
        f"COPY (SELECT * FROM '{gen / (ORGANIZATIONS + '.parquet')}' WHERE source_region <> 'eo4') "
        f"TO '{broken_missing / (ORGANIZATIONS + '.parquet')}' (FORMAT parquet)"
    )
    with pytest.raises(publication.PublicationError, match="completeness check failed"):
        local_publication.main(
            [
                "--generation", str(broken_missing),
                "--family", FAMILY,
                "--evidence", str(evidence),
                "--live-index", str(live),
                "--dry-run",
                "--scratch-raw",
                "--output", str(tmp_path / "out-missing"),
            ]
        )
    assert not (tmp_path / "out-missing").exists()

    # Stale/divergent last_modified in irs_eo_bmf_region_files.parquet is also refused fail-closed.
    broken_stale = tmp_path / "broken-stale"
    broken_stale.mkdir()
    for member in gen.iterdir():
        (broken_stale / member.name).write_bytes(member.read_bytes())
    duckdb.sql(
        f"COPY (SELECT * REPLACE (CASE WHEN source_region = 'eo4' THEN 'Mon, 09 Nov 2026 05:12:01 GMT' "
        f"ELSE last_modified END AS last_modified) FROM '{gen / (REGION_FILES + '.parquet')}') "
        f"TO '{broken_stale / (REGION_FILES + '.parquet')}' (FORMAT parquet)"
    )
    with pytest.raises(publication.PublicationError, match="completeness check failed"):
        local_publication.main(
            [
                "--generation", str(broken_stale),
                "--family", FAMILY,
                "--evidence", str(evidence),
                "--live-index", str(live),
                "--dry-run",
                "--scratch-raw",
                "--output", str(tmp_path / "out-stale"),
            ]
        )
    assert not (tmp_path / "out-stale").exists()


def test_refresh_irs_eo_bmf_weekly_workflow_structure_and_safety(tmp_path):
    wf_path = Path(__file__).parents[1] / ".github/workflows/refresh-irs-eo-bmf.yml"
    raw = wf_path.read_text(encoding="utf-8")
    doc = yaml.safe_load(raw)
    triggers = doc.get("on", doc.get(True, {}))
    assert triggers["schedule"] == [{"cron": "19 8 * * 0"}]
    dispatch_inputs = triggers["workflow_dispatch"]["inputs"]
    assert dispatch_inputs["skip_upload"]["default"] is True
    assert dispatch_inputs["expect_prior"]["default"] == ""
    assert doc["permissions"] == {"contents": "read"}
    assert doc["concurrency"] == {"group": "refresh-irs-eo-bmf", "cancel-in-progress": False}

    # Env hygiene: never hardcode shrink overrides or paid routes.
    assert "R2_ALLOW_SHRINK=" not in raw
    assert "R2_MIN_SIZE_RATIO=" not in raw
    assert "secrets.ZYTE_TOKEN" not in raw
    assert "secrets.FIRECRAWL_API_KEY" not in raw

    steps = doc["jobs"]["run"]["steps"]
    by_name = {step["name"]: step for step in steps if "name" in step}
    for name, step in by_name.items():
        if "run" in step:
            subprocess.run(["bash", "-n"], input=step["run"], text=True, check=True)
            if name not in {"Free preinstalled toolchains on Linux runners", "Install pinned dependencies", "Retain invocation scope"}:
                assert 'TMPDIR="$RUNNER_TEMP"' in step["run"], name
        if name != "Publish candidate generation":
            step_env = step.get("env", {})
            assert "R2_ACCESS_KEY_ID" not in step_env
            assert "R2_SECRET_ACCESS_KEY" not in step_env

    publish = by_name["Publish candidate generation"]
    assert publish["if"] == "steps.validate.outputs.effective_skip_upload == 'false' && steps.acquire.outputs.action == 'publish'"
    assert "unset SPICYGOV_RAW_ROOT R2_ALLOW_SHRINK R2_MIN_SIZE_RATIO" in publish["run"]
    assert "live-before-publish.v2.json" in publish["run"]
    assert "--family irs-eo-bmf" in publish["run"]
    assert '-H "User-Agent: $WORKFLOW_USER_AGENT"' in publish["run"]

    # Validate step Python guard: schedule -> effective_skip_upload=false; manual default -> true; bad hex -> refused.
    py_block = by_name["Validate inputs"]["run"].split("<<'PY'\n", 1)[1].split("\nPY", 1)[0]
    py_script = "\n".join(line[10:] if line.startswith(" " * 10) else line for line in py_block.splitlines())
    gh_out = tmp_path / "gh_out.txt"
    gh_out.write_text("")
    sched = subprocess.run(
        [sys.executable, "-c", py_script],
        env={**os.environ, "RUNNER_TEMP": str(tmp_path), "GITHUB_OUTPUT": str(gh_out), "EVENT_NAME": "schedule", "EXPECT_PRIOR": "", "SKIP_UPLOAD_INPUT": ""},
        text=True,
        capture_output=True,
    )
    assert sched.returncode == 0, sched.stderr
    assert "effective_skip_upload=false" in gh_out.read_text()

    gh_out.write_text("")
    manual = subprocess.run(
        [sys.executable, "-c", py_script],
        env={**os.environ, "RUNNER_TEMP": str(tmp_path), "GITHUB_OUTPUT": str(gh_out), "EVENT_NAME": "workflow_dispatch", "EXPECT_PRIOR": "", "SKIP_UPLOAD_INPUT": "true"},
        text=True,
        capture_output=True,
    )
    assert manual.returncode == 0, manual.stderr
    assert "effective_skip_upload=true" in gh_out.read_text()

    bad = subprocess.run(
        [sys.executable, "-c", py_script],
        env={**os.environ, "RUNNER_TEMP": str(tmp_path), "GITHUB_OUTPUT": str(gh_out), "EVENT_NAME": "workflow_dispatch", "EXPECT_PRIOR": "not-hex!", "SKIP_UPLOAD_INPUT": "true"},
        text=True,
        capture_output=True,
    )
    assert bad.returncode != 0
    assert "expect_prior" in bad.stderr
