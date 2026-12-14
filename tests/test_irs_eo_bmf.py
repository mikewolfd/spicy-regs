"""IRS exempt organization roster: complete region list, separate outcomes, reconciliation and safe selection."""

import io
import json

import duckdb
import httpx
import pytest

from spicy_regs.pipelines import irs_eo_bmf as pipeline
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
from spicy_regs.transforms.build_irs_eo_bmf import ORGANIZATIONS, REGION_FILES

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


def page(count, stated=STATED):
    regions = "".join(
        f'<p>Region {name[2:]}: <a href="/pub/irs-soi/{name}.csv" title="{name}.csv">Area {name[2:]} (CSV)</a>: '
        f"Includes {states}</p>"
        for name, states in stated.items()
    )
    return (
        "<html><body><h2>Exempt organizations by state and region</h2>"
        f"<p>Updated data posting date: <strong>12/08/2026</strong></p><p>Record Count:&nbsp;<strong>{count:,}&nbsp;"
        '</strong></p><h3>CSV files by state</h3><p><a href="/pub/irs-soi/eo_al.csv">Alabama</a></p>'
        f"<h3>CSV files by region</h3>{regions}"
        '<ul><li><a href="/pub/irs-soi/eo_xx.csv">International</a></li></ul></body></html>'
    ).encode()


def record(ein, name, state, **overrides):
    fields = dict.fromkeys(HEADER, "")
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


def serve(files=FILES, count=6, statuses=None, body=None):
    statuses = statuses or {}

    def handler(request):
        url = str(request.url)
        if url == DIRECTORY_URL:
            return httpx.Response(200, content=body or page(count), headers={"content-type": "text/html"})
        name = next(name for name in REGIONS if url == region_url(name))
        if name in statuses:
            return httpx.Response(statuses[name], content=b"no", headers={"content-type": "text/plain"})
        return httpx.Response(200, content=files[name], headers={"content-type": "text/csv"})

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
    # The international record keeps its literal country in ``city`` and no state; a zero ruling stays literal.
    assert rows[4][2:4] == (None, "JAPAN") and rows[3][4] == "000000"
    inventory = duckdb.sql(
        f"SELECT source_region, records, declared_record_count, snapshot_record_count "
        f"FROM '{generation / (REGION_FILES + '.parquet')}' ORDER BY 1"
    ).fetchall()
    assert inventory == [("eo1", 2, 6, 6), ("eo2", 1, 6, 6), ("eo3", 1, 6, 6), ("eo4", 2, 6, 6)]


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
