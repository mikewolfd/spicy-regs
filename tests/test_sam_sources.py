"""Local SAM delivery and failure controls; these fixtures are not a live census."""

import csv
import hashlib
import io
import json
from zipfile import ZipFile

import httpx
import pyarrow.parquet as pq
import pytest

from spicy_docs.sources.sam_public import REQUIRED, csv_records, download_url
from spicy_docs.storage.raw_archive import CentralRawArchiveStore
from tests.private_evidence import assert_private_originals
from spicy_regs import data_dictionary, mcp_server
from spicy_regs.contract_types import described_schema
from spicy_regs.explorer_metadata import build_bundle
from spicy_regs.pipelines import sam_sources as pipeline
from spicy_regs.transforms import build_sam_sources as module


def csv_body(kind="exclusions", rows=None):
    row_list = rows if rows is not None else [{"SAM Number":"S4NATIVE", "Name":"Not registered",
                                              "Additional Comments":"PII data has been masked from view"}]
    extra = {key for row in row_list for key in row}
    columns = sorted(REQUIRED[kind] | ({"Record Status", "Creation_Date", "CAGE"} if kind == "exclusions" else set()) | extra)
    stream = io.StringIO(newline="")
    writer = csv.writer(stream)
    writer.writerow(columns)
    for row in row_list:
        writer.writerow([row.get(key, "") for key in columns])
    return stream.getvalue().encode()


def capture(body, kind="exclusions", filename="SAM_Exclusions_Public_Extract_V2_26316.ZIP", observed="2026-11-13T12:00:00Z"):
    return {"request_url": download_url(kind, filename), "response_sha256":"sha256:"+hashlib.sha256(body).hexdigest(),
            "byte_size":len(body), "observed_at":observed}


def test_literal_exclusions_blank_uei_repeats_and_raw_fields_survive(tmp_path):
    body=csv_body(rows=[{"SAM Number":"S4","Name":"One","Unique Entity ID":""},
                        {"SAM Number":"S4","Name":"Two","Termination Date":"Indefinite"}])
    paths,summary=module.build_sam_source(csv_records(io.BytesIO(body),kind="exclusions"),tmp_path,
        kind="exclusions", capture=capture(body), selection={"population":"all-rows-in-public-extract"})
    rows=pq.read_table(paths[0]).to_pylist()
    assert [r["native_id"] for r in rows]==["S4","S4"]
    assert rows[0]["uei"] is None and rows[1]["termination_date_raw"]=="Indefinite"
    assert json.loads(rows[0]["raw_fields_json"])["Unique Entity ID"]==""
    assert summary["source_rows"]==summary["selected_rows"]==2 and summary["distinct_native_ids"]==1
    assert "exclusion_status_flag" not in pq.read_schema(paths[0]).names


def test_notice_window_keeps_amendments_missing_deadlines_and_no_award_join(tmp_path):
    body=csv_body("opportunities",[{"NoticeId":"n1","CGAC":"047","PostedDate":"2026-11-01 12:00:00","Title":"original"},
        {"NoticeId":"n1","CGAC":"047","PostedDate":"2026-11-02 12:00:00","Title":"revision","ResponseDeadLine":"2026-11-20"},
        {"NoticeId":"n2","CGAC":"047","PostedDate":"2026-10-31"},
        {"NoticeId":"n3","CGAC":"097","PostedDate":"2026-11-02"}])
    paths,summary=module.build_sam_source(csv_records(io.BytesIO(body),kind="opportunities"),tmp_path,
        kind="opportunities",capture=capture(body,"opportunities","ContractOpportunitiesFullCSV.csv"),
        selection={"agency_code":"047","posted_from":"2026-11-01","posted_to":"2026-11-07"})
    rows=pq.read_table(paths[0]).to_pylist()
    group = pq.read_metadata(paths[0]).row_group(0)
    columns = {group.column(i).path_in_schema: group.column(i) for i in range(group.num_columns)}
    for field in (
        "source_url", "title_raw", "description_raw", "source_link", "additional_info_link",
        "source_locator_json", "raw_fields_json", "solicitation_number",
    ):
        assert columns[field].has_offset_index and not columns[field].has_dictionary_page, field
    assert [row["title_raw"] for row in rows]==["original","revision"]
    assert rows[0]["response_deadline_raw"]=="" and rows[1]["response_deadline_raw"]=="2026-11-20"
    assert summary["source_rows"]==4 and summary["selected_rows"]==2
    assert summary["coverage_limit"] == (
        "Declared agency/posted-date rows in one public file; amendments retained, no all-version or attachment custody claim."
    )


def test_parse_failure_does_not_replace_previous_table(tmp_path):
    body=csv_body()
    options=dict(kind="exclusions",capture=capture(body),selection={"population":"all-rows-in-public-extract"})
    paths,_=module.build_sam_source(csv_records(io.BytesIO(body),kind="exclusions"),tmp_path,**options)
    before={p.name:p.read_bytes() for p in paths}
    def broken():
        yield from csv_records(io.BytesIO(body),kind="exclusions")
        raise OSError("truncated retained source")
    with pytest.raises(OSError,match="truncated"):
        module.build_sam_source(broken(),tmp_path,**options)
    assert {p.name:p.read_bytes() for p in paths}==before


def test_valid_empty_retains_population_summary(tmp_path):
    body=csv_body(rows=[])
    paths,summary=module.build_sam_source(csv_records(io.BytesIO(body),kind="exclusions"),tmp_path,
        kind="exclusions",capture=capture(body),selection={"population":"all-rows-in-public-extract"})
    assert pq.read_table(paths[0]).num_rows==0
    assert summary["source_rows"]==summary["selected_rows"]==0
    assert pq.read_table(paths[1]).num_rows==1


def test_native_generation_replay_query_and_update(tmp_path,monkeypatch):
    raw=tmp_path/"raw"
    store=CentralRawArchiveStore(raw)
    summaries=[]
    outputs=[]
    for index,comment in enumerate(["original explanation","updated explanation"]):
        stream=io.BytesIO()
        with ZipFile(stream,"w") as archive:
            archive.writestr("SAM_Exclusions_Public_Extract_V2_26316.CSV",csv_body(rows=[
                {"SAM Number":"S4NATIVE","Name":"Unregistered party","Additional Comments":comment}]))
        body=stream.getvalue()
        descriptor=capture(body)
        store.put_blob(descriptor["response_sha256"],len(body),[body])
        output=tmp_path/str(index)
        artifact,summary=pipeline.build("exclusions","SAM_Exclusions_Public_Extract_V2_26316.ZIP",descriptor,
            {"population":"all-rows-in-public-extract"},output,archive_root=raw)
        assert artifact.pin.artifact_digest.startswith("sha256:")
        monkeypatch.setattr(mcp_server,"DATA_DIR",output/"generation")
        with mcp_server._build_connection() as con:
            row=con.execute("SELECT native_id,name_raw,uei,additional_comments_raw,source_sha256 FROM sam_exclusion_observations WHERE native_id='S4NATIVE'").fetchone()
        assert row is not None
        assert row[:4]==("S4NATIVE","Unregistered party",None,comment)
        assert summary["text_encoding"] == "utf-8-sig"
        summaries.append(summary)
        outputs.append(output)
    assert summaries[0]["snapshot_id"]!=summaries[1]["snapshot_id"]
    assert pq.read_table(outputs[0]/"generation/sam_exclusion_observations.parquet")["additional_comments_raw"].to_pylist()==["original explanation"]
    with pytest.raises(ValueError,match="new SAM generation"):
        pipeline.build("exclusions","SAM_Exclusions_Public_Extract_V2_26316.ZIP",descriptor,
            {"population":"all-rows-in-public-extract"},outputs[-1],archive_root=raw)


def test_ordinary_acquisition_retains_public_redirects_without_signed_query(tmp_path,monkeypatch):
    monkeypatch.setenv("SPICYGOV_RAW_ROOT",str(tmp_path/"raw"))
    target="https://falextracts.s3.amazonaws.com/Exclusions/Public%20V2/SAM_Exclusions_Public_Extract_V2_26316.ZIP?X-Amz-Signature=private-signature"
    calls = []
    seen_headers = []
    body = b"PK\x03\x04bounded-fixture"

    def answer(request):
        calls.append(str(request.url))
        seen_headers.append((request.url.host, request.headers.get("accept"), request.headers.get("user-agent")))
        if request.url.host == "sam.gov":
            return httpx.Response(303, headers={"Location": target}, stream=httpx.ByteStream(b""))
        return httpx.Response(200, headers={"Content-Type": "application/zip"}, stream=httpx.ByteStream(body))

    out = tmp_path / "acquire"
    result = pipeline.acquire("exclusions", "SAM_Exclusions_Public_Extract_V2_26316.ZIP", out, max_bytes=1024,
                              transport=httpx.MockTransport(answer))
    assert result["request_url"] == download_url("exclusions", "SAM_Exclusions_Public_Extract_V2_26316.ZIP")
    assert result["byte_size"] == len(body) and len(calls) == 2
    assert seen_headers[0] == ("sam.gov", "application/hal+json, */*;q=0.8", "spicy-docs/0.2 FEC acquisition")
    assert seen_headers[1] == ("falextracts.s3.amazonaws.com", "*/*", "spicy-docs/0.2 FEC acquisition")
    text = "\n".join(path.read_text() for path in out.rglob("*.jsonl"))
    assert "private-signature" not in text


def test_opportunities_acquire_allows_spicy_regs_user_agent_string_in_s3_body(tmp_path, monkeypatch):
    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(tmp_path / "raw"))
    target = (
        "https://falextracts.s3.amazonaws.com/Contract%20Opportunities/datagov/"
        "ContractOpportunitiesFullCSV.csv?X-Amz-Signature=private-signature"
    )
    body = b"NoticeId,Title\nn-1,Published by spicy-regs/1.0 mirror\n"
    seen_headers: list[tuple[str, str | None, str | None]] = []

    def answer(request: httpx.Request) -> httpx.Response:
        seen_headers.append((request.url.host, request.headers.get("accept"), request.headers.get("user-agent")))
        if request.url.host == "sam.gov":
            return httpx.Response(303, headers={"Location": target}, stream=httpx.ByteStream(b""))
        return httpx.Response(200, headers={"Content-Type": "text/csv"}, stream=httpx.ByteStream(body))

    result = pipeline.acquire(
        "opportunities",
        "ContractOpportunitiesFullCSV.csv",
        tmp_path / "acquire-opp",
        max_bytes=1024,
        transport=httpx.MockTransport(answer),
    )
    assert result["byte_size"] == len(body)
    assert seen_headers[0][:2] == ("sam.gov", "application/hal+json, */*;q=0.8")
    assert seen_headers[1][:2] == ("falextracts.s3.amazonaws.com", "*/*")


def test_installed_schemas_and_source_descriptions_are_consumable():
    schemas=data_dictionary.expected_schemas()
    curated=data_dictionary.load_curated_descriptions()
    for name,schema in module.SCHEMAS.items():
        assert schemas[name]==described_schema(schema)
        assert set(curated[name]["columns"])==set(schema.names)
        assert name in mcp_server.TABLES
    index={"format":"spicy-regs-publication","version":2,"families":{
        "sam-exclusions":{"artifactDigest":"sha256:"+"0"*64,"tables":{name+".parquet":{"columns":[list(pair) for pair in described_schema(module.SCHEMAS[name])]}
            for name in [module.TABLES["exclusions"],module.SNAPSHOTS["exclusions"]]}},
        "sam-opportunities":{"artifactDigest":"sha256:"+"1"*64,"tables":{name+".parquet":{"columns":[list(pair) for pair in described_schema(module.SCHEMAS[name])]}
            for name in [module.TABLES["opportunities"],module.SNAPSHOTS["opportunities"]]}}}}
    bundle=build_bundle(index)
    assert bundle["tables"]["sam_exclusion_observations"]["sources"][0]["id"]=="sam-public"
    assert bundle["tables"]["sam_opportunity_observations"]["sources"][0]["id"]=="sam-public"
    assert bundle["tables"]["sam_opportunity_snapshots"]["sources"][0]["id"]=="sam-public"


def test_byte_preserving_notice_decoding_records_its_uncertainty(tmp_path):
    body=csv_body("opportunities",[{"NoticeId":"x","CGAC":"047","PostedDate":"2026-11-01",
                                   "Title":"Ja\u0092Quan"}]).decode().encode("latin-1")
    options=dict(kind="opportunities",capture=capture(body,"opportunities","ContractOpportunitiesFullCSV.csv"),
        selection={"agency_code":"047","posted_from":"2026-11-01","posted_to":"2026-11-07"})
    paths,summary=module.build_sam_source(csv_records(io.BytesIO(body),kind="opportunities",encoding="latin-1"),
                                        tmp_path,**options,text_encoding="latin-1")
    row=pq.read_table(paths[0]).to_pylist()[0]
    assert row["title_raw"].encode("latin-1")==b"Ja\x92Quan"
    assert row["text_encoding"]==summary["text_encoding"]=="latin-1"
    assert row["text_interpretation_status"] == "byte-preserving-unqualified"
    assert json.loads(row["unqualified_text_fields_json"]) == ["Title"]
    assert summary["unqualified_text_rows"] == 1


def test_full_public_extract_opportunities_retains_all_agencies_and_omits_api_only_scope(tmp_path, monkeypatch):
    body=csv_body("opportunities",[
        {"NoticeId":"n-gsa","CGAC":"047","PostedDate":"2026-11-06 09:33:33","Title":"GSA Lease",
         "ResponseDeadLine":"2026-11-13T16:00:00-05:00","Description":"ASCII description"},
        {"NoticeId":"n-dod","CGAC":"097","PostedDate":"2026-11-05 11:00:00","Title":"DoD Support",
         "ResponseDeadLine":"2026-11-20T17:00:00-05:00","Description":"vendor\u0092s scope"},
        {"NoticeId":"n-blank-cgac","CGAC":"","PostedDate":"2025-02-01 08:00:00","Title":"Blank CGAC Notice",
         "ResponseDeadLine":"","Description":"38 U.S.C. \u00c2\u00a7\u00c2\u00a7 8127"},
    ]).decode().encode("latin-1")
    raw=tmp_path/"raw"
    store=CentralRawArchiveStore(raw)
    descriptor=capture(body,"opportunities","ContractOpportunitiesFullCSV.csv")
    store.put_blob(descriptor["response_sha256"],len(body),[body])
    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(raw))
    output=tmp_path/"full-extract"
    artifact,summary=pipeline.build(
        "opportunities","ContractOpportunitiesFullCSV.csv",descriptor,
        {"population":"all-rows-in-public-extract"},output,archive_root=raw,encoding="latin-1")
    assert artifact.pin.artifact_digest.startswith("sha256:")
    assert_private_originals(next((output / "source-evidence").glob("*/artifact")))
    assert summary["source_rows"]==summary["selected_rows"]==summary["distinct_native_ids"]==3
    assert summary["unqualified_text_rows"]==2
    assert summary["snapshot_date"] is None
    assert "API-only attachments and all-version history are omitted" in summary["coverage_limit"]
    rows=pq.read_table(output/"generation/sam_opportunity_observations.parquet").to_pylist()
    assert [r["native_id"] for r in rows]==["n-gsa","n-dod","n-blank-cgac"]
    assert rows[0]["text_interpretation_status"]=="decoded-exact"
    assert rows[1]["text_interpretation_status"]=="byte-preserving-unqualified"
    assert rows[1]["description_raw"].encode("latin-1")==b"vendor\x92s scope"
    assert rows[2]["agency_code_raw"]==""
    assert rows[2]["description_raw"].encode("latin-1")==b"38 U.S.C. \xc2\xa7\xc2\xa7 8127"
    monkeypatch.setattr(mcp_server,"DATA_DIR",output/"generation")
    with mcp_server._build_connection() as con:
        found=con.execute(
            "SELECT native_id, response_deadline_raw, text_interpretation_status "
            "FROM sam_opportunity_observations "
            "WHERE try_cast(substr(response_deadline_raw, 1, 10) AS DATE) BETWEEN DATE '2026-11-13' AND DATE '2026-12-31' "
            "ORDER BY response_deadline_raw, native_id"
        ).fetchall()
    assert found==[
        ("n-gsa","2026-11-13T16:00:00-05:00","decoded-exact"),
        ("n-dod","2026-11-20T17:00:00-05:00","byte-preserving-unqualified"),
    ]
    with pytest.raises(ValueError,match="SAM notice selection requires"):
        module.validate_selection("opportunities",{"population":"unsupported-slice"})


def test_validate_selection_rejects_malformed_and_mixed_inputs():
    from typing import Any

    public_extract: Any = module.ALL_PUBLIC_EXTRACT
    with pytest.raises(TypeError):
        public_extract["extra"] = "bad"
    for bad in (None, ["agency_code", "posted_from", "posted_to"], "all-rows-in-public-extract"):
        with pytest.raises(ValueError, match="JSON object"):
            module.validate_selection("opportunities", bad)
        with pytest.raises(ValueError, match="JSON object"):
            module.validate_selection("exclusions", bad)
    for bad_opp in (
        {"population": "all-rows-in-public-extract", "agency_code": "047"},
        {"population": "all-rows-in-public-extract", "extra": "x"},
        {"agency_code": "047", "posted_from": "2026-11-01", "posted_to": "2026-11-07", "extra": "x"},
    ):
        with pytest.raises(ValueError, match="SAM notice selection requires"):
            module.validate_selection("opportunities", bad_opp)
    for bad_dates in (
        {"agency_code": "047", "posted_from": 20261101, "posted_to": "2026-11-07"},
        {"agency_code": "047", "posted_from": "2026-11-01", "posted_to": None},
    ):
        with pytest.raises(ValueError, match="ISO date strings"):
            module.validate_selection("opportunities", bad_dates)
    for bad_excl in (
        {"agency_code": "047", "posted_from": "2026-11-01", "posted_to": "2026-11-07"},
        {"population": "all-rows-in-public-extract", "extra": "x"},
    ):
        with pytest.raises(ValueError, match="SAM exclusions require"):
            module.validate_selection("exclusions", bad_excl)
    with pytest.raises(ValueError, match="SAM notice selection requires"):
        module.validate_selection("entities", {"population": "all-rows-in-public-extract"})


def test_exclusions_normalize_blanks_sentinels_and_far_future_typos_without_touching_raw(tmp_path):
    body = csv_body(rows=[
        {
            "SAM Number": "S-SENTINEL",
            "Name": "  Acme Example  ",
            "First": "   ",
            "Unique Entity ID": "000000000000",
            "CAGE": "00000",
            "NPI": "0000000000",
            "Active Date": "2024-01-10",
            "Termination Date": "2227-09-01",
            "Additional Comments": "",
        },
        {
            "SAM Number": "S-SHORT-UEI",
            "Name": "Beta Example",
            "Unique Entity ID": "00000",
            "CAGE": "",
            "NPI": "   ",
            "Termination Date": "2103-02-07",
        },
        {
            "SAM Number": "S-US-TYPO",
            "Name": "Gamma Example",
            "Unique Entity ID": "ABC123DEF456",
            "CAGE": "1A2B3",
            "NPI": "1234567893",
            "Termination Date": "09/01/2227",
        },
        {
            "SAM Number": "S-VALID",
            "Name": "Delta Example",
            "Unique Entity ID": "",
            "CAGE": "   ",
            "NPI": "1234567893",
            "Termination Date": "Indefinite",
        },
        {
            "SAM Number": "S-NORMAL-DATE",
            "Name": "Epsilon Example",
            "Termination Date": "2099-12-31",
        },
        {
            "SAM Number": " S-NORMAL-DATE ",
            "Name": "Epsilon Padded Duplicate",
            "Termination Date": "0000-00-00",
        },
        {
            "SAM Number": "S-US-TYPO-TIME",
            "Name": "Zeta Example",
            "Termination Date": "09/01/2227 00:00:00",
        },
    ])
    paths, summary = module.build_sam_source(
        csv_records(io.BytesIO(body), kind="exclusions"),
        tmp_path,
        kind="exclusions",
        capture=capture(body),
        selection={"population": "all-rows-in-public-extract"},
    )
    rows = pq.read_table(paths[0]).to_pylist()
    assert summary["selected_rows"] == 7 and summary["distinct_native_ids"] == 6
    by_id = {row["name_raw"]: row for row in rows}

    s = by_id["Acme Example"]
    assert s["name_raw"] == "Acme Example"
    assert s["first_name_raw"] is None
    assert s["uei"] is None and s["cage_code"] is None and s["npi"] is None
    assert s["termination_date_raw"] is None and s["additional_comments_raw"] is None
    assert s["active_date_raw"] == "2024-01-10"
    raw_s = json.loads(s["raw_fields_json"])
    assert raw_s["NPI"] == "0000000000" and raw_s["CAGE"] == "00000"
    assert raw_s["Unique Entity ID"] == "000000000000" and raw_s["Termination Date"] == "2227-09-01"

    short = by_id["Beta Example"]
    assert short["uei"] is None and short["cage_code"] is None and short["npi"] is None
    assert short["termination_date_raw"] is None

    typo = by_id["Gamma Example"]
    assert typo["uei"] == "ABC123DEF456" and typo["cage_code"] == "1A2B3" and typo["npi"] == "1234567893"
    assert typo["termination_date_raw"] is None

    valid = by_id["Delta Example"]
    assert valid["uei"] is None and valid["cage_code"] is None and valid["npi"] == "1234567893"
    assert valid["termination_date_raw"] == "Indefinite"

    assert by_id["Epsilon Example"]["termination_date_raw"] == "2099-12-31"
    assert by_id["Epsilon Padded Duplicate"]["native_id"] == "S-NORMAL-DATE"
    assert by_id["Epsilon Padded Duplicate"]["termination_date_raw"] is None
    assert by_id["Zeta Example"]["termination_date_raw"] is None


def test_exclusions_scrub_impossible_active_dates_and_luhn_invalid_npis_keeping_raw(tmp_path):
    body = csv_body(rows=[
        {
            "SAM Number": "S-BAD-NPI-1",
            "Name": "Bad NPI One",
            "NPI": "0447984000",
            "Active Date": "2099-12-30",
        },
        {
            "SAM Number": "S-BAD-NPI-2",
            "Name": "Bad NPI Two",
            "NPI": "9090004080",
            "Active Date": "1753-01-01",
        },
        {
            "SAM Number": "S-SENTINEL-1899",
            "Name": "Bad Active 1899",
            "NPI": "12345",
            "Active Date": "1899-12-30",
        },
        {
            "SAM Number": "S-SENTINEL-2099-START",
            "Name": "Bad Active 2099",
            "NPI": "1003000126",
            "Active Date": "01/01/2099",
        },
        {
            "SAM Number": "S-NPI-PREFIX-0",
            "Name": "Bad NPI Prefix 0",
            "NPI": "0000000006",
            "Active Date": "20991230",
        },
        {
            "SAM Number": "S-NPI-PREFIX-3",
            "Name": "Bad NPI Prefix 3",
            "NPI": "3000000000",
            "Active Date": "00000000",
        },
        {
            "SAM Number": "S-NPI-ARABIC-INDIC",
            "Name": "Bad NPI Non-ASCII",
            "NPI": "\u0661\u0662\u0663\u0664\u0665\u0666\u0667\u0668\u0669\u0661",
            "Active Date": "2024-03-15",
        },
        {
            "SAM Number": "S-VALID-NPI-1679576722",
            "Name": "Valid NPI A",
            "NPI": "1679576722",
            "Active Date": "2024-03-15",
        },
        {
            "SAM Number": "S-VALID-NPI-1992999825",
            "Name": "Valid NPI B",
            "NPI": "1992999825",
            "Active Date": "2024-03-15",
        },
        {
            "SAM Number": "S-VALID-NPI-1245319599",
            "Name": "Valid NPI C",
            "NPI": "1245319599",
            "Active Date": "2024-03-15",
        },
        {
            "SAM Number": "S-VALID-ROW",
            "Name": "Valid Row",
            "NPI": "1234567893",
            "Active Date": "2024-03-15",
        },
    ])
    paths, _ = module.build_sam_source(
        csv_records(io.BytesIO(body), kind="exclusions"),
        tmp_path,
        kind="exclusions",
        capture=capture(body),
        selection={"population": "all-rows-in-public-extract"},
    )
    by_id = {row["native_id"]: row for row in pq.read_table(paths[0]).to_pylist()}

    assert by_id["S-BAD-NPI-1"]["npi"] is None
    assert by_id["S-BAD-NPI-1"]["active_date_raw"] is None
    raw_1 = json.loads(by_id["S-BAD-NPI-1"]["raw_fields_json"])
    assert raw_1["NPI"] == "0447984000" and raw_1["Active Date"] == "2099-12-30"

    assert by_id["S-BAD-NPI-2"]["npi"] is None
    assert by_id["S-BAD-NPI-2"]["active_date_raw"] is None
    raw_2 = json.loads(by_id["S-BAD-NPI-2"]["raw_fields_json"])
    assert raw_2["NPI"] == "9090004080" and raw_2["Active Date"] == "1753-01-01"

    assert by_id["S-SENTINEL-1899"]["npi"] is None
    assert by_id["S-SENTINEL-1899"]["active_date_raw"] is None
    assert by_id["S-SENTINEL-2099-START"]["npi"] == "1003000126"
    assert by_id["S-SENTINEL-2099-START"]["active_date_raw"] is None
    assert by_id["S-NPI-PREFIX-0"]["npi"] is None
    assert by_id["S-NPI-PREFIX-0"]["active_date_raw"] is None
    assert json.loads(by_id["S-NPI-PREFIX-0"]["raw_fields_json"])["Active Date"] == "20991230"
    assert by_id["S-NPI-PREFIX-3"]["npi"] is None
    assert by_id["S-NPI-PREFIX-3"]["active_date_raw"] is None
    assert json.loads(by_id["S-NPI-PREFIX-3"]["raw_fields_json"])["Active Date"] == "00000000"
    assert by_id["S-NPI-ARABIC-INDIC"]["npi"] is None
    assert by_id["S-NPI-ARABIC-INDIC"]["active_date_raw"] == "2024-03-15"
    assert by_id["S-VALID-NPI-1679576722"]["npi"] == "1679576722"
    assert by_id["S-VALID-NPI-1992999825"]["npi"] == "1992999825"
    assert by_id["S-VALID-NPI-1245319599"]["npi"] == "1245319599"
    assert by_id["S-VALID-ROW"]["npi"] == "1234567893"
    assert by_id["S-VALID-ROW"]["active_date_raw"] == "2024-03-15"


def test_opportunities_scrub_consumer_emails_preserving_official_contacts_and_json(tmp_path):
    body = csv_body(
        "opportunities",
        [
            {
                "NoticeId": "n-email-mix",
                "CGAC": "047",
                "PostedDate": "2026-11-01 12:00:00",
                "Title": "Support Services (contact fixture.person@gmail.com or officer@gsa.gov)",
                "PrimaryContactEmail": "fixture.primary@yahoo.com",
                "SecondaryContactEmail": "fixture.secondary@outlook.com",
                "Description": (
                    "Submit questions to fixture.personal+tag@gmail.com, "
                    "backup@proton.me, officer@gsa.gov, unit@army.mil, and sales@acme-contractor.com."
                ),
            },
            {
                "NoticeId": "n-official-only",
                "CGAC": "047",
                "PostedDate": "2026-11-02 12:00:00",
                "Title": "Agency Only Notice",
                "PrimaryContactEmail": "contracting@va.gov",
                "SecondaryContactEmail": "support@navy.mil",
                "Description": "Contact bids@example-vendor.org or contracting@va.gov.",
            },
        ],
    )
    paths, summary = module.build_sam_source(
        csv_records(io.BytesIO(body), kind="opportunities"),
        tmp_path,
        kind="opportunities",
        capture=capture(body, "opportunities", "ContractOpportunitiesFullCSV.csv"),
        selection={"population": "all-rows-in-public-extract"},
    )
    assert summary["selected_rows"] == 2
    by_id = {row["native_id"]: row for row in pq.read_table(paths[0]).to_pylist()}

    mixed = by_id["n-email-mix"]
    assert mixed["title_raw"] == "Support Services (contact [redacted] or officer@gsa.gov)"
    assert "gmail.com" not in mixed["description_raw"]
    assert "proton.me" not in mixed["description_raw"]
    assert "officer@gsa.gov" in mixed["description_raw"]
    assert "unit@army.mil" in mixed["description_raw"]
    assert "sales@acme-contractor.com" in mixed["description_raw"]
    raw_mixed = json.loads(mixed["raw_fields_json"])
    assert raw_mixed["PrimaryContactEmail"] == "[redacted]"
    assert raw_mixed["SecondaryContactEmail"] == "[redacted]"
    assert raw_mixed["Description"] == mixed["description_raw"]
    assert raw_mixed["Title"] == mixed["title_raw"]
    assert "yahoo.com" not in mixed["raw_fields_json"]
    assert "outlook.com" not in mixed["raw_fields_json"]
    assert "gmail.com" not in mixed["raw_fields_json"]
    assert "proton.me" not in mixed["raw_fields_json"]
    assert mixed["record_content_sha256"] == "sha256:" + hashlib.sha256(mixed["raw_fields_json"].encode()).hexdigest()

    official = by_id["n-official-only"]
    raw_official = json.loads(official["raw_fields_json"])
    assert raw_official["PrimaryContactEmail"] == "contracting@va.gov"
    assert raw_official["SecondaryContactEmail"] == "support@navy.mil"
    assert official["description_raw"] == "Contact bids@example-vendor.org or contracting@va.gov."
    assert raw_official["Description"] == official["description_raw"]


def test_opportunities_scrub_html_entity_and_c0_evasion_preserving_non_email_html(tmp_path):
    body = csv_body(
        "opportunities",
        [
            {
                "NoticeId": "n-evasion",
                "CGAC": "047",
                "PostedDate": "2026-11-03 12:00:00",
                "Title": "Evaded contact fixture.c0@gma\x00il.com",
                "PrimaryContactEmail": "fixture.dec&#64;gmail.com",
                "SecondaryContactEmail": "fixture.hex&#x40;yahoo.com",
                "Description": (
                    "Reach fixture.named&commat;outlook.com or officer&#64;gsa.gov "
                    "with scope &amp; terms."
                ),
            },
            {
                "NoticeId": "n-literal-html",
                "CGAC": "047",
                "PostedDate": "2026-11-04 12:00:00",
                "Title": "Scope &amp; Deliverables",
                "PrimaryContactEmail": "officer&#64;gsa.gov",
                "Description": "Keep &amp; literal entities &amp; officer&#64;gsa.gov untouched.",
            },
        ],
    )
    paths, _ = module.build_sam_source(
        csv_records(io.BytesIO(body), kind="opportunities"),
        tmp_path,
        kind="opportunities",
        capture=capture(body, "opportunities", "ContractOpportunitiesFullCSV.csv"),
        selection={"population": "all-rows-in-public-extract"},
    )
    by_id = {row["native_id"]: row for row in pq.read_table(paths[0]).to_pylist()}

    evaded = by_id["n-evasion"]
    assert evaded["title_raw"] == "Evaded contact [redacted]"
    raw_evaded = json.loads(evaded["raw_fields_json"])
    assert raw_evaded["PrimaryContactEmail"] == "[redacted]"
    assert raw_evaded["SecondaryContactEmail"] == "[redacted]"
    assert "outlook.com" not in evaded["description_raw"]
    assert "gmail.com" not in evaded["raw_fields_json"]
    assert "yahoo.com" not in evaded["raw_fields_json"]
    assert "officer@gsa.gov" in evaded["description_raw"]

    literal = by_id["n-literal-html"]
    assert literal["title_raw"] == "Scope &amp; Deliverables"
    assert literal["description_raw"] == "Keep &amp; literal entities &amp; officer&#64;gsa.gov untouched."
    assert json.loads(literal["raw_fields_json"])["PrimaryContactEmail"] == "officer&#64;gsa.gov"
