"""Source/consumer boundary, failure atomicity, exact amounts and ordinary generation."""

import copy
import json
from decimal import Decimal
from itertools import chain, repeat
from pathlib import Path

import duckdb
import pyarrow.parquet as pq
import pytest

from spicy_docs.sources.cms_open_payments import CATALOG_URL, TITLES, iter_summary, page_url, select_summary
from spicy_docs.transport.captured import CapturedBodyResponse
from spicy_regs.generations import verify_generation
from spicy_regs.pipelines import cms_open_payments as pipeline
from spicy_regs.transforms.build_cms_open_payments import (
    TABLE,
    build_cms_open_payments,
    compare_payments,
    measure,
    observation,
)

DATA = json.loads((Path(__file__).parent / "fixtures/cms_open_payments/source-excerpts.json").read_text())
NOW = "2026-11-13T11:30:00+00:00"
RELEASE = "P06302026_06032026"


def captured(url, data):
    return CapturedBodyResponse(url, url, 200, "application/json", NOW, json.dumps(data).encode())


def cohort(level, *, count=1):
    selected = select_summary(captured(CATALOG_URL, DATA["catalog"]), aggregation_level=level, program_year=2024)
    data = copy.deepcopy(DATA["examples"][level]["page"])
    # Repeat the excerpt with distinct source occurrences for sharded generations.
    data["count"] = count
    if count > 1:
        data["results"] = [dict(data["results"][0], record_number=str(i + 1)) for i in range(count)]
    c = captured(page_url(selected), data)
    return selected, c, list(iter_summary(selected, [c]))


def test_exact_money_association_identity_and_missing_values():
    _, _, rows = cohort("recipients")
    item = rows[0]
    item["raw"]["general_total_payment"] = "-123456789012345.67"
    item["raw"]["total_associated_research_payments"] = "99.99"
    item["raw"]["covered_recipient_npi"] = ""
    item["raw"]["future_column"] = None
    row = observation(item)
    assert row["general_amount_usd"] == Decimal("-123456789012345.67")
    assert row["associated_research_amount_usd"] == Decimal("99.99")
    assert row["npi"] is None
    parsed_raw = json.loads(row["raw_row_json"])
    assert parsed_raw["future_column"] is None
    assert "covered_recipient_profile_address_line_1" not in parsed_raw
    assert "covered_recipient_profile_address_line_2" not in parsed_raw
    assert parsed_raw["covered_recipient_profile_city"] == item["raw"]["covered_recipient_profile_city"]
    assert parsed_raw["covered_recipient_profile_state"] == item["raw"]["covered_recipient_profile_state"]
    assert measure(None) == (None, "source_null") and measure("") == (None, "source_empty")
    assert measure("0.0") == (Decimal("0.0"), "reported")
    for malformed in ("1.001", "NaN", "1,000", "bad"):
        with pytest.raises(ValueError):
            measure(malformed)


def test_recipient_suffix_whitespace_npi_and_address_scrubbing():
    _, _, recipient_rows = cohort("recipients")
    rec = copy.deepcopy(recipient_rows[0])
    rec["raw"].update(
        {
            "covered_recipient_npi": "   ",
            "covered_recipient_profile_first_name": " JOHN ",
            "covered_recipient_profile_last_name": " DOE ",
            "covered_recipient_profile_suffix": " III ",
            "Recipient_Primary_Business_Street_Address_Line1": "742 Evergreen Ter",
            "Recipient_Primary_Business_Street_Address_Line2": "Suite 9",
            "recipient_email": "john.doe@example.org",
            "recipient_phone": "555-0199",
        }
    )
    row = observation(rec)
    assert row["npi"] is None
    assert row["name"] == "JOHN DOE III"
    parsed = json.loads(row["raw_row_json"])
    for forbidden in (
        "covered_recipient_profile_address_line_1",
        "covered_recipient_profile_address_line_2",
        "Recipient_Primary_Business_Street_Address_Line1",
        "Recipient_Primary_Business_Street_Address_Line2",
        "recipient_email",
        "recipient_phone",
    ):
        assert forbidden not in parsed
    assert parsed["covered_recipient_profile_primary_specialty"] == rec["raw"][
        "covered_recipient_profile_primary_specialty"
    ]

    for last, suffix, expected in [
        (" DOE ", "JR.", "JOHN DOE JR."),
        (" DOE ", "SR", "JOHN DOE SR"),
        (" DOE ", "", "JOHN DOE"),
        (" DOE ", None, "JOHN DOE"),
        ("DOE JR.", "JR.", "JOHN DOE JR."),
        ("DOE JR", "JR.", "JOHN DOE JR"),
        ("DOE jr.", "JR", "JOHN DOE jr."),
    ]:
        rec["raw"]["covered_recipient_profile_last_name"] = last
        rec["raw"]["covered_recipient_profile_suffix"] = suffix
        assert observation(rec)["name"] == expected

    _, _, hospital_rows = cohort("hospitals")
    hosp_raw = json.loads(observation(hospital_rows[0])["raw_row_json"])
    assert "teaching_hospital_address1" not in hosp_raw
    assert "teaching_hospital_address2" not in hosp_raw
    assert hosp_raw["teaching_hospital_city"] == hospital_rows[0]["raw"]["teaching_hospital_city"]
    assert hosp_raw["teaching_hospital_state"] == hospital_rows[0]["raw"]["teaching_hospital_state"]


def test_repeated_provider_associations_are_not_deduplicated_by_npi(tmp_path):
    _, _, rows = cohort("recipients")
    first = rows[0]
    second = copy.deepcopy(first)
    second["raw"]["covered_recipient_profile_id"] = "another-source-profile"
    second["source_locator"]["source_record_id"] = "second-source-occurrence"
    table = build_cms_open_payments([first, second], tmp_path, year=2024, release=RELEASE)
    data = pq.read_table(table).to_pylist()
    assert len(data) == 2 and data[0]["npi"] == data[1]["npi"]
    assert data[0]["native_id"] != data[1]["native_id"]


def test_open_payments_parts_are_bounded_and_ordered(tmp_path):
    import hashlib

    _, _, rows = cohort("recipients")
    records = []
    for i in range(400):
        row = copy.deepcopy(rows[0])
        row["source_locator"]["source_record_id"] = hashlib.sha256(str(i).encode()).hexdigest()
        records.append(row)
    limit = 24 * 1024
    path = build_cms_open_payments(records, tmp_path, year=2024, release=RELEASE, max_shard_bytes=limit)
    parts = sorted((path / "program_year=2024").glob("part-*.parquet"))
    assert len(parts) > 1 and all(part.stat().st_size <= limit for part in parts)
    assert pq.read_table(parts, partitioning=None, columns=["observation_id"])["observation_id"].to_pylist() == [
        row["source_locator"]["source_record_id"] for row in records
    ]


def test_provider_batches_keep_the_final_partial_group(tmp_path):
    _, _, rows = cohort("recipients")
    last = copy.deepcopy(rows[0])
    last["raw"]["covered_recipient_profile_id"] = "last-profile"
    last["source_locator"]["source_record_id"] = "last-occurrence"
    records = chain(repeat(rows[0], 8_000), [last])
    path = build_cms_open_payments(records, tmp_path, year=2024, release=RELEASE)
    with pq.ParquetFile(path) as table:
        assert [table.metadata.row_group(i).num_rows for i in range(table.num_row_groups)] == [8_001]
        assert table.read(columns=["native_id"]).slice(8_000, 1).to_pylist() == [{"native_id": "last-profile"}]


def test_source_failure_does_not_replace_existing_table(tmp_path):
    selected, c, rows = cohort("recipients")
    table = build_cms_open_payments(rows, tmp_path, year=2024, release=RELEASE)
    before = table.read_bytes()
    d = json.loads(c.body)
    d["count"] = 2
    incomplete = iter_summary(selected, [captured(c.requested_url, d)])
    with pytest.raises(ValueError):
        build_cms_open_payments(incomplete, tmp_path, year=2024, release=RELEASE)
    assert table.read_bytes() == before
    with pytest.raises(ValueError, match="release or program year mismatch"):
        build_cms_open_payments(rows, tmp_path, year=2024, release="wrong")
    assert table.read_bytes() == before


def _summary_manifest(tmp_path, monkeypatch, *, recipients=1):
    from spicy_docs.storage.raw_archive import CentralRawArchiveStore

    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(tmp_path / "raw"))
    store = CentralRawArchiveStore(tmp_path / "raw")
    catalog = captured(CATALOG_URL, DATA["catalog"])

    def save(c):
        store.put_blob(c.sha256, c.byte_size, [c.body])
        return {
            "request_url": c.requested_url,
            "sha256": c.sha256,
            "byte_size": c.byte_size,
            "observed_at": c.observed_at,
        }

    manifest = {
        "program_year": 2024,
        "complete": True,
        "catalog": save(catalog),
        "final_catalog": save(catalog),
        "families": {},
    }
    expected_ids = []
    for level in TITLES:
        selected, c, rows = cohort(level, count=recipients if level == "recipients" else 1)
        manifest["families"][level] = {"selection": selected.as_dict(), "pages": [save(c)], "count": len(rows)}
        expected_ids.extend(row["source_locator"]["source_record_id"] for row in rows)
    path = tmp_path / "manifest.json"
    path.write_text(json.dumps(manifest))
    return path, expected_ids


def test_open_payments_shards_round_trip_through_generation(tmp_path, monkeypatch):
    path, expected_ids = _summary_manifest(tmp_path, monkeypatch, recipients=400)
    limit = 32 * 1024

    def small_shards(*args, **kwargs):
        return build_cms_open_payments(*args, **kwargs, max_shard_bytes=limit)

    monkeypatch.setattr(pipeline, "build_cms_open_payments", small_shards)
    artifact, _ = pipeline.build(path, tmp_path / "candidate")
    generation = tmp_path / "candidate/generation"
    verify_generation(generation, expected_pin=artifact.pin)
    parts = sorted((generation / TABLE / "program_year=2024").glob("part-*.parquet"))
    assert len(parts) > 1 and all(part.stat().st_size <= limit for part in parts)
    assert pq.read_table(parts, partitioning=None, columns=["observation_id"])["observation_id"].to_pylist() == expected_ids


def test_ordinary_generation_and_consumer_refuse_mismatched_scope(tmp_path, monkeypatch):
    path, _ = _summary_manifest(tmp_path, monkeypatch)
    artifact, evidence = pipeline.build(path, tmp_path / "candidate")
    verified = verify_generation(tmp_path / "candidate/generation", expected_pin=artifact.pin)
    assert verified.pin == artifact.pin
    con = duckdb.connect(config={"threads": 1})
    con.read_parquet(str(tmp_path / "candidate/generation" / f"{TABLE}.parquet")).create_view(TABLE)
    row = compare_payments(con, level="recipients", year=2024, release=RELEASE, category="General")[0]
    assert row[4] == Decimal("121.96")
    assert json.loads(row[5])["json_pointer"] == "/results/0"
    for changes in ({"year": 2023}, {"release": "Pold"}, {"category": "All"}, {"category": "associated research"}):
        args = dict(level="recipients", year=2024, release=RELEASE, category="General")
        args.update(changes)
        with pytest.raises(ValueError):
            compare_payments(con, **args)
    with pytest.raises(ValueError, match="recipient type"):
        compare_payments(con, level="states", year=2024, release=RELEASE, category="Research")
    with pytest.raises(ValueError, match="unavailable"):
        compare_payments(con, level="hospitals", year=2024, release=RELEASE, category="Investment")
    manifest = json.loads(path.read_text())
    manifest["families"].pop("recipients")
    path.write_text(json.dumps(manifest))
    with pytest.raises(ValueError, match="all declared complete"):
        pipeline.build(path, tmp_path / "refused")


def test_supported_csv_suffix_and_resume_avoid_repeated_data_requests(tmp_path, monkeypatch):
    import csv
    import io
    import httpx
    from spicy_regs.pipelines.cms_open_payments import capture

    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(tmp_path / "raw"))
    requested = []
    interrupted = False
    monkeypatch.setattr("spicy_regs.pipelines.cms_open_payments.CSV_ROWS", 1)
    levels = {item["dataset"]["identifier"]: level for level, item in DATA["examples"].items()}

    def answer(request):
        nonlocal interrupted
        requested.append(str(request.url))
        if request.url.path == "/data.json":
            return httpx.Response(200, json=DATA["catalog"])
        if request.url.path.endswith("/download"):
            raw = copy.deepcopy(DATA["examples"]["recipients"]["page"]["results"][0])
            if request.url.params.get("offset") == "501" and not interrupted:
                interrupted = True
                raise KeyboardInterrupt("bounded interruption after the first retained CSV range")
            raw["record_number"] = str(int(request.url.params["offset"]) + 1)
            text = io.StringIO(newline="")
            writer = csv.writer(text)
            writer.writerow(raw)
            writer.writerow(raw.values())
            writer.writerow([])
            return httpx.Response(200, content=text.getvalue().encode(), headers={"content-type": "text/csv"})
        level = levels[request.url.path.split("/")[-2]]
        data = copy.deepcopy(DATA["examples"][level]["page"])
        data["count"] = 502 if level == "recipients" else 1
        if request.url.params.get("results") == "false":
            data["results"] = []
        elif level == "recipients":
            data["results"] = [{**data["results"][0], "record_number": str(i + 1)} for i in range(500)]
        return httpx.Response(200, json=data)

    transport = httpx.MockTransport(answer)
    with pytest.raises(KeyboardInterrupt):
        capture(tmp_path / "capture", year=2024, transport=transport)
    before_resume = len(requested)
    manifest = capture(tmp_path / "capture", year=2024, transport=transport)
    assert not any("/download" in url and "offset=500&" in url for url in requested[before_resume:])
    saved = json.loads(manifest.read_text())
    assert saved["families"]["recipients"]["count"] == 502
    assert len(saved["families"]["recipients"]["pages"]) == 1
    assert len(saved["families"]["recipients"]["csv_chunks"]) == 2
    artifact, _ = pipeline.build(manifest, tmp_path / "candidate")
    table = pq.read_table(tmp_path / "candidate/generation" / f"{TABLE}.parquet")
    assert table.num_rows == 506
    data = [row for row in table.to_pylist() if row["aggregation_level"] == "recipients"]
    assert len(data) == 502 and len({row["native_id"] for row in data}) == 1
    assert json.loads(data[-1]["source_locator_json"])["source_format"] == "csv"
    before = len(requested)
    capture(tmp_path / "capture", year=2024, transport=transport)
    repeated = requested[before:]
    assert len(repeated) == 2
    assert all("/data.json" in url or "results=false" in url for url in repeated)
