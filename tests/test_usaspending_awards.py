"""Financial grain, full-snapshot replay and ordinary generation consumption."""

import csv
import io
import json
import zipfile
from decimal import Decimal

import duckdb
import httpx
import pyarrow.parquet as pq
import pytest

from spicy_docs.sources.usaspending_awards import digest, read_transaction_archive
from spicy_regs.generations import verify_generation
from spicy_regs.pipelines.usaspending_awards import build, capture, selected_archive
from spicy_regs.source_evidence import CaptureEvidence
from spicy_regs.transforms.build_usaspending_awards import build_tables, money

NAME = "FY2025_513_Assistance_Full_20261106.zip"
URL = "https://files.usaspending.gov/award_data_archive/" + NAME
ROW = {
    "assistance_transaction_unique_key": "T1",
    "assistance_award_unique_key": "A1",
    "award_id_fain": "DENALI-01",
    "action_date": "2025-01-01",
    "action_date_fiscal_year": "2025",
    "federal_action_obligation": "100.01",
    "total_obligated_amount": "80.00",
    "total_outlayed_amount_for_overall_award": "",
    "awarding_agency_code": "513",
    "funding_agency_code": "513",
    "last_modified_date": "2026-01-01",
    "recipient_uei": "",
    "recipient_name": "EXAMPLE",
    "recipient_state_code": "MT",
    "primary_place_of_performance_state_name": "ALASKA",
    "modification_number": "0",
    "correction_delete_indicator_code": "",
    "record_type_code": "2",
    "assistance_type_code": "04",
}


def archive(rows):
    csv_body = io.StringIO(newline="")
    writer = csv.DictWriter(csv_body, fieldnames=list(rows[0]) if rows else list(ROW))
    writer.writeheader()
    writer.writerows(rows)
    body = io.BytesIO()
    with zipfile.ZipFile(body, "w", compression=zipfile.ZIP_DEFLATED) as z:
        z.writestr("records.csv", csv_body.getvalue())
    return body.getvalue()


def selection(body):
    return {
        "schema": "usaspending-full-transactions/1",
        "snapshot_kind": "full",
        "agency_id": 120,
        "agency_code": "513",
        "fiscal_year": 2025,
        "award_family": "assistance",
        "archive": {"sha256": digest(body), "url": URL, "updated_date": "2026-11-06"},
    }


def tables(rows, output):
    body = archive(rows)
    literal = read_transaction_archive(body, sha256=digest(body), award_family="assistance")
    return build_tables(literal, output, selection=selection(body))


def test_obligations_award_totals_outlays_and_locations_have_distinct_grains(tmp_path):
    files = tables(
        [
            ROW,
            {
                **ROW,
                "assistance_transaction_unique_key": "T2",
                "federal_action_obligation": "-20.01",
                "modification_number": "1",
            },
        ],
        tmp_path,
    )
    with duckdb.connect() as db:
        tx = str(files[0])
        total = db.execute("select sum(federal_action_obligation) from read_parquet(?)", [tx]).fetchone()
        assert total is not None and str(total[0]) == "80.00"
        assert db.execute(
            "select count(publisher_overall_award_outlayed_amount) from read_parquet(?)", [tx]
        ).fetchone() == (0,)
        award = pq.read_table(files[1]).to_pylist()[0]
        assert str(award["publisher_overall_award_obligated_amount"]) == "80.00"
        assert award["selected_transaction_count"] == 2
    raw = pq.read_table(files[0]).to_pylist()[0]
    assert raw["recipient_state_code"] == "MT" and raw["place_of_performance_state_name"] == "ALASKA"
    assert json.loads(raw["raw_cells_json"])["total_outlayed_amount_for_overall_award"] == ""


@pytest.mark.parametrize("loan_type", ["07", "08", "F003", "F004"])
def test_loan_obligations_distinguish_unreported_from_zero(tmp_path, loan_type):
    loan = {
        **ROW,
        "assistance_type_code": loan_type,
        "federal_action_obligation": "",
        "face_value_of_loan": "5000.00",
        "original_loan_subsidy_cost": "100.00",
        "total_obligated_amount": "",
    }
    other = {**loan, "assistance_award_unique_key": "A2", "award_id_fain": "LOAN-02"}
    actions, awards, *_ = tables(
        [
            loan,
            {**other, "assistance_transaction_unique_key": "T2"},
            {**other, "assistance_transaction_unique_key": "T3", "federal_action_obligation": "0.00"},
        ],
        tmp_path,
    )
    assert pq.read_table(actions)["federal_action_obligation"].to_pylist() == [None, None, Decimal("0.00")]
    assert {
        a["award_key"]: (a["selected_transaction_count"], a["selected_fy_obligations"])
        for a in pq.read_table(awards).to_pylist()
    } == {"A1": (1, None), "A2": (2, Decimal("0.00"))}


@pytest.mark.parametrize(
    "changed,reason",
    [
        ({"federal_action_obligation": "1.001"}, "decimal"),
        ({"federal_action_obligation": ""}, "decimal"),
        ({"assistance_type_code": "07", "federal_action_obligation": " "}, "decimal"),
        ({"assistance_type_code": "08", "federal_action_obligation": "1.001"}, "decimal"),
        ({"action_date_fiscal_year": "2024"}, "outside"),
        ({"action_date": "2024-09-30"}, "outside"),
        ({"awarding_agency_code": "012"}, "outside"),
        ({"assistance_type_code": "A"}, "family"),
        ({"correction_delete_indicator_code": "D"}, "deleted"),
        ({"correction_delete_indicator_code": "unknown"}, "unknown correction"),
        ({"record_type_code": "1"}, "Aggregate"),
        ({"assistance_transaction_unique_key": ""}, "identity"),
        ({"award_id_fain": ""}, "FAIN"),
        ({"award_id_piid": "P1"}, "mixes PIID"),
    ],
)
def test_bad_values_population_or_delete_refuse_without_tables(tmp_path, changed, reason):
    with pytest.raises(ValueError, match=reason):
        tables([{**ROW, **changed}], tmp_path)
    assert not list(tmp_path.glob("*.parquet"))


@pytest.mark.parametrize(
    "other",
    [
        ROW,
        {**ROW, "assistance_transaction_unique_key": "T2", "total_obligated_amount": "81.00"},
        {**ROW, "assistance_transaction_unique_key": "T2", "total_outlayed_amount_for_overall_award": "0.00"},
    ],
)
def test_duplicate_revisions_and_conflicting_award_totals_refuse(tmp_path, other):
    with pytest.raises(ValueError):
        tables([ROW, other], tmp_path)
    assert not list(tmp_path.glob("*.parquet"))


def test_full_capture_replay_generation_empty_and_tamper_controls(tmp_path, monkeypatch):
    original = archive([ROW])
    item = {
        "agency_name": "Denali Commission",
        "agency_acronym": "DENALI",
        "fiscal_year": 2025,
        "type": "assistance",
        "file_name": NAME,
        "url": URL,
        "updated_date": "2026-11-06",
    }
    calls = []

    def response(request):
        calls.append(request)
        return (
            httpx.Response(200, json={"monthly_files": [item]})
            if request.method == "POST"
            else httpx.Response(200, content=original)
        )

    raw = tmp_path / "raw"
    evidence = CaptureEvidence(tmp_path / "acquire", "usaspending-awards", archive_root=raw)
    selected = capture(
        evidence,
        agency_id=120,
        agency_code="513",
        fiscal_year=2025,
        award_family="assistance",
        file_name=NAME,
        transport=httpx.MockTransport(response),
    )
    evidence.finish()
    assert len(calls) == 2
    first, first_evidence = build(selected, tmp_path / "first", archive_root=raw)
    second, _ = build(selected, tmp_path / "second", archive_root=raw)
    assert len(calls) == 2  # Offline unchanged replay performs no network requests.
    verify_generation(tmp_path / "first" / "generation", expected_pin=first.pin)
    verify_generation(tmp_path / "second" / "generation", expected_pin=second.pin)
    assert first.root["spec"]["publicationStatus"] == "complete-family"
    events = [json.loads(line) for line in (first_evidence / "journal.jsonl").read_text().splitlines()]
    (cohort,) = [event for event in events if event["event"] == "usaspending-cohort"]
    (declared,) = [event["manifest"] for event in events if event["event"] == "selected-inputs"]
    assert cohort["complete"] and cohort["scope"]["finite"]
    assert cohort["scope"]["awarding_agency_code"] == "513"
    assert cohort["scope"]["awarding_agency_database_id"] == 120
    assert cohort["scope"]["fiscal_year"] == 2025 and cohort["scope"]["award_family"] == "assistance"
    assert cohort["scope"]["geographic_filter"] is None
    assert cohort["scope"]["archive_sha256"] == digest(original)
    assert cohort["table_rows"] == dict.fromkeys(
        ("usaspending_transactions", "usaspending_awards", "usaspending_archive_members"), 1
    ) | {"usaspending_subawards": 0}
    assert declared["scope"] == {"id": cohort["scope"]["id"], "finite": True}
    assert declared["complete"] and len(declared["used"]) == 2
    assert digest(original) in {source["sha256"] for source in declared["used"]}
    assert (
        pq.read_table(tmp_path / "first/generation/usaspending_awards.parquet").to_pylist()[0][
            "publisher_overall_award_outlayed_amount"
        ]
        is None
    )
    for name in ("usaspending_transactions", "usaspending_awards", "usaspending_archive_members"):
        assert pq.read_table(tmp_path / "first/generation" / f"{name}.parquet").equals(
            pq.read_table(tmp_path / "second/generation" / f"{name}.parquet")
        )
    with pytest.raises(ValueError, match="request"):
        selected_archive({**selected, "fiscal_year": 2024}, evidence.store)
    with pytest.raises((ValueError, FileNotFoundError)):
        selected_archive(
            {**selected, "archive": {**selected["archive"], "sha256": "sha256:" + "0" * 64}}, evidence.store
        )
    with pytest.raises(ValueError, match="full"):
        selected_archive({**selected, "snapshot_kind": "delta"}, evidence.store)
    # A later converter bug cannot label a source cohort complete after dropping a native record.
    from spicy_regs.pipelines import usaspending_awards as pipeline

    original_builder = pipeline.build_tables

    def drop_record(literal, output, *, selection):
        paths = original_builder(literal, output, selection=selection)
        pq.write_table(pq.read_table(paths[0]).slice(0, 0), paths[0])
        return paths

    with monkeypatch.context() as broken:
        broken.setattr(pipeline, "build_tables", drop_record)
        with pytest.raises(ValueError, match="retain every original"):
            pipeline.build(selected, tmp_path / "dropped-record", archive_root=raw)
    assert not (tmp_path / "dropped-record/generation/artifact.json").exists()
    (failed_journal,) = (tmp_path / "dropped-record/source-evidence").glob("*/artifact/journal.jsonl")
    assert all(json.loads(line)["event"] != "selected-inputs" for line in failed_journal.read_text().splitlines())
    empty = tmp_path / "empty"
    paths = tables([], empty)
    assert pq.read_table(paths[0]).num_rows == pq.read_table(paths[1]).num_rows == 0
    assert pq.read_table(paths[2]).num_rows == 1


def test_exact_large_decimal_is_not_a_float():
    assert str(money("9007199254740993.01")) == "9007199254740993.01"
    assert str(money("1.167218176E7")) == "11672181.76"
    assert str(money("-7.8668959119E8")) == "-786689591.19"
    assert str(money("2E7")) == "20000000"
    assert str(money("1E-2")) == "0.01"
    assert money("") is None
    for bad in ("NaN", "Infinity", "1.2345E1", "1E-3", "1E36", "1E999999999", "1.0000000000000000000000000000000000000001E2"):
        with pytest.raises(ValueError):
            money(bad)


def test_gsdm_fy2026_assistance_codes_and_contract_mod_snapshots(tmp_path):
    # Build FY2026 GSDM assistance (F001 grant + F003 direct loan) and multi-mod FPDS contracts.
    raw = tmp_path / "raw"
    evidence = CaptureEvidence(tmp_path / "acquire", "usaspending-awards", archive_root=raw)
    gsdm_rows = [
        {**ROW, "action_date": "2025-10-15", "action_date_fiscal_year": "2026", "assistance_type_code": "F001"},
        {
            **ROW,
            "assistance_transaction_unique_key": "T-LOAN",
            "assistance_award_unique_key": "A-LOAN",
            "award_id_fain": "DENALI-LOAN",
            "action_date": "2025-10-16",
            "action_date_fiscal_year": "2026",
            "assistance_type_code": "F003",
            "federal_action_obligation": "",
            "total_obligated_amount": "",
        },
    ]
    # Multi-modification FPDS contract where total_dollars_obligated advances per modification
    # (and includes scientific notation >= $10M). The summary identifies its cumulative source action.
    contract_rows = [
        _contract(
            contract_transaction_unique_key="M0",
            modification_number="0",
            federal_action_obligation="10000000.00",
            total_dollars_obligated="1.0E7",
        ),
        _contract(
            contract_transaction_unique_key="M1",
            modification_number="P00001",
            federal_action_obligation="1672181.76",
            total_dollars_obligated="1.167218176E7",
        ),
    ]
    selections = [
        _retain(evidence, gsdm_rows, "assistance", 2026, "513"),
        _retain(evidence, contract_rows, "contracts", 2026, "097"),
    ]
    evidence.finish()
    artifact, _ = build(selections, tmp_path / "candidate", archive_root=raw)
    root = tmp_path / "candidate/generation"
    verify_generation(root, expected_pin=artifact.pin, verify_pages=True)
    awards_rows = {
        r["award_key"]: r
        for r in pq.ParquetFile(root / "usaspending_awards/fiscal_year=2026/part-000000.parquet").read().to_pylist()
    }
    assert awards_rows["A1"]["selected_fy_obligations"] == Decimal("100.01")
    assert awards_rows["A-LOAN"]["selected_fy_obligations"] is None
    assert awards_rows["CONT_AWD_01"]["selected_fy_obligations"] == Decimal("11672181.76")
    assert awards_rows["CONT_AWD_01"]["publisher_overall_award_obligated_amount"] == Decimal("11672181.76")
    assert awards_rows["CONT_AWD_01"]["obligation_transaction_key"] == "M1"
    assert awards_rows["A1"]["award_type_code"] == "F001"
    assert awards_rows["CONT_AWD_01"]["publisher_overall_award_outlayed_amount"] == Decimal("37.25")
    tx_rows = {
        r["transaction_key"]: r
        for r in pq.ParquetFile(
            root / "usaspending_transactions/fiscal_year=2026/part-000000.parquet"
        ).read().to_pylist()
    }
    assert tx_rows["M0"]["publisher_overall_award_obligated_amount"] == Decimal("10000000.00")
    assert tx_rows["M1"]["publisher_overall_award_obligated_amount"] == Decimal("11672181.76")
    assert tx_rows["T1"]["award_type_code"] == "F001"
    assert tx_rows["T-LOAN"]["award_type_code"] == "F003"
    # Conflicting outlays on a contract award still refuse cleanly.
    bad_ev = CaptureEvidence(tmp_path / "bad-acquire", "usaspending-awards", archive_root=raw)
    bad_sel = _retain(
        bad_ev,
        [
            _contract(contract_transaction_unique_key="M0", total_outlayed_amount_for_overall_award="10.00"),
            _contract(contract_transaction_unique_key="M1", total_outlayed_amount_for_overall_award="20.00"),
        ],
        "contracts",
        2026,
        "097",
    )
    bad_ev.finish()
    with pytest.raises(ValueError, match="disagree"):
        build([bad_sel], tmp_path / "bad-candidate", archive_root=raw)


def test_refreshed_full_version_replaces_cohort_instead_of_appending(tmp_path):
    """An amended source with the same native key contributes only its new amount."""
    raw = tmp_path / "raw"
    candidates = []
    calls = []
    for version, amount in (("2026-10-06", "100.01"), ("2026-11-06", "75.00")):
        original = archive([{**ROW, "federal_action_obligation": amount, "total_obligated_amount": amount}])
        filename = NAME.replace("20261106", version.replace("-", ""))
        item = {
            "agency_name": "Denali Commission",
            "agency_acronym": "DENALI",
            "fiscal_year": 2025,
            "type": "assistance",
            "file_name": filename,
            "url": URL.replace(NAME, filename),
            "updated_date": version,
        }

        def response(request):
            calls.append(request)
            return (
                httpx.Response(200, json={"monthly_files": [item]})
                if request.method == "POST"
                else httpx.Response(200, content=original)
            )

        evidence = CaptureEvidence(tmp_path / version, "usaspending-awards", archive_root=raw)
        selected = capture(
            evidence,
            agency_id=120,
            agency_code="513",
            fiscal_year=2025,
            award_family="assistance",
            file_name=filename,
            transport=httpx.MockTransport(response),
        )
        evidence.finish()
        destination = tmp_path / (version + "-candidate")
        build(selected, destination, archive_root=raw)
        candidates.append(pq.read_table(destination / "generation/usaspending_transactions.parquet").to_pylist())
    assert len(calls) == 4
    assert len(candidates[0]) == len(candidates[1]) == 1
    assert candidates[0][0]["transaction_key"] == candidates[1][0]["transaction_key"]
    assert str(candidates[0][0]["federal_action_obligation"]) == "100.01"
    assert str(candidates[1][0]["federal_action_obligation"]) == "75.00"
    assert candidates[0][0]["archive_sha256"] != candidates[1][0]["archive_sha256"]


def _agency_directory():
    return {
        "agencies": {
            "cfo_agencies": [{"name": "Department of Defense", "toptier_code": "097", "toptier_agency_id": 42}],
            "other_agencies": [
                {"name": f"Agency {n}", "toptier_code": str(n), "toptier_agency_id": n + 1000} for n in range(200, 311)
            ],
        },
        "sub_agencies": [],
    }


def _offer(family, year, code, *, delta=False):
    kind = "Delta" if delta else "Full"
    date = "(All)" if delta else str(year)
    name = f"FY{date}_{code}_{family.capitalize()}_{kind}_20261106.zip"
    return {
        "agency_name": "Department of Defense" if code == "097" else "Denali Commission",
        "agency_acronym": None,
        "fiscal_year": None if delta else year,
        "type": family,
        "file_name": name,
        "url": "https://files.usaspending.gov/award_data_archive/" + name,
        "updated_date": "2026-11-06",
    }


def _json_response(body):
    return httpx.Response(
        200, headers={"Content-Type": "application/json"}, stream=httpx.ByteStream(json.dumps(body).encode())
    )


def test_directory_walk_preserves_all_cells_without_fetching_archives(monkeypatch):
    from spicy_docs.sources.usaspending_bulk import UsaspendingBulkReader
    from spicy_regs.pipelines.usaspending_awards import discover

    calls = []

    def handler(request):
        assert request.method == "POST"
        calls.append(json.loads(request.content))
        if request.url.path.endswith("list_agencies/"):
            return _json_response(_agency_directory())
        return _json_response({"monthly_files": []})

    # Skip network pacing only in this synthetic directory walk.
    with UsaspendingBulkReader(transport=httpx.MockTransport(handler)) as reader:
        monkeypatch.setattr(reader._http, "min_request_interval_seconds", 0)
        cells = list(discover(reader))
        assert len(cells) == 112 * 6 * 4 and len(calls) == len(cells) + 1
        assert {c.fiscal_year for c in cells} == set(range(2021, 2027))
        assert len({c.agency.toptier_code for c in cells}) == 112
        assert all(c.plan.status == "requested-empty" for c in cells)
        assert calls[1] == {"agency": 42, "fiscal_year": 2021, "type": "contracts"}
        plan = cells[2].manifest()
        assert plan["agency"]["toptier_code"] == "097"
        filters = plan["custom_export_request"]["body"]["filters"]
        assert filters["date_range"] == {"start_date": "2020-10-01", "end_date": "2021-09-30"}
        assert filters["sub_award_types"] == ["procurement"]
        from spicy_regs.transforms.build_usaspending_awards import MIN_FISCAL_YEAR, max_fiscal_year

        assert len(list(discover(reader, agency_codes=["097"], fiscal_years=[2017]))) == 4
        for year in (MIN_FISCAL_YEAR - 1, max_fiscal_year() + 1):
            with pytest.raises(ValueError, match="fiscal years"):
                list(discover(reader, fiscal_years=[year]))


def test_full_and_all_year_delta_probe_416_without_disk_or_implicit_download(tmp_path, monkeypatch):
    from spicy_docs.sources.usaspending_bulk import UsaspendingBulkReader
    from spicy_regs.pipelines.usaspending_awards import discover, probe_and_hash

    monkeypatch.chdir(tmp_path)
    offers = [_offer("contracts", 2026, "097", delta=delta) for delta in (True, False)]
    body = archive([_contract()])
    gets = []

    def handler(request):
        if request.method == "POST":
            return _json_response(
                _agency_directory() if request.url.path.endswith("list_agencies/") else {"monthly_files": offers}
            )
        assert str(request.url) == offers[1]["url"]
        gets.append((request.method, request.headers.get("range")))
        if request.method == "HEAD":
            return httpx.Response(405)
        if "range" in request.headers:
            return httpx.Response(416)
        return httpx.Response(200, stream=httpx.ByteStream(body))

    with UsaspendingBulkReader(transport=httpx.MockTransport(handler)) as reader:
        (cell,) = discover(reader, agency_codes=["097"], fiscal_years=[2026], award_families=["contracts"])
        delta, full = cell.plan.archives
        assert delta.full_or_delta == "delta" and delta.fiscal_year is None and delta.requested_fiscal_year == 2026
        assert full.full_or_delta == "full" and full.fiscal_year == 2026
        assert not gets
        result = probe_and_hash(reader, full)
    assert gets == [("HEAD", None), ("GET", "bytes=0-127"), ("GET", None), ("GET", None)]
    assert result["policy"] == "hash_only" and result["probe"]["range_status"] == 416
    assert result["probe"]["prefix_bytes"] == 128
    assert result["receipt"]["sha256"] == digest(body) and result["receipt"]["byte_size"] == len(body)
    assert not list(tmp_path.iterdir())


def _contract(**changes):
    return {
        "contract_transaction_unique_key": "T-A",
        "contract_award_unique_key": "CONT_AWD_01",
        "award_id_piid": "00042",
        "action_date": "2025-10-01",
        "action_date_fiscal_year": "2026",
        "federal_action_obligation": "101.02",
        "total_dollars_obligated": "91.01",
        "total_outlayed_amount_for_overall_award": "37.25",
        "awarding_agency_code": "097",
        "funding_agency_code": "089",
        "last_modified_date": "2026-01-02",
        "recipient_uei": "CONTRACT0001",
        "recipient_name": "TEST",
        "recipient_state_code": "MA",
        "recipient_zip_4_code": "012340123",
        "primary_place_of_performance_state_name": "VIRGINIA",
        "prime_award_transaction_recipient_cd_current": "MA-01",
        "prime_award_transaction_place_of_performance_cd_current": "VA-03",
        "naics_code": "541330",
        "modification_number": "000",
        "award_or_idv_flag": "AWARD",
        "award_type_code": "C",
        "idv_type_code": "",
        "unknown_extension": "private detail",
        **changes,
    }


def _report(*, assistance=False):
    return {
        "prime_award_unique_key": "A1" if assistance else "CONT_AWD_01",
        ("prime_award_fain" if assistance else "prime_award_piid"): "DENALI-01" if assistance else "00042",
        "prime_award_awarding_agency_code": "513" if assistance else "097",
        "prime_award_funding_agency_code": "089",
        "prime_awardee_uei": "PRIME0000001" if assistance else "CONTRACT0001",
        "prime_award_amount": "100000.00",
        "prime_award_total_outlayed_amount": "37.25",
        "subaward_sam_report_id": "R-1",
        "subaward_number": "00003",
        "subaward_action_date": "2025-09-30" if assistance else "2025-10-02",
        "subaward_action_date_fiscal_year": "2025" if assistance else "2026",
        "subaward_amount": "9.99",
        "subawardee_uei": "SUB000000001",
        "subawardee_zip_code": "00501",
        "subaward_place_of_performance_cd_current": "AK-00",
    }


def _retain(evidence, rows, family, year, code):
    offer = _offer(family, year, code)
    body = archive(rows)

    def handler(request):
        if request.method == "POST":
            return _json_response({"monthly_files": [offer]})
        assert str(request.url) == offer["url"]
        return httpx.Response(200, stream=httpx.ByteStream(body))

    return capture(
        evidence,
        agency_id=42 if code == "097" else 120,
        agency_code=code,
        fiscal_year=year,
        award_family=family,
        file_name=offer["file_name"],
        transport=httpx.MockTransport(handler),
    )


def test_contract_partition_distinguishes_idvs_from_orders(tmp_path):
    raw = tmp_path / "raw"
    evidence = CaptureEvidence(tmp_path / "capture", "usaspending-awards", archive_root=raw)
    rows = [_contract(award_type_code="B")]
    for code, amount in zip("ABCDE", ("", "0", "-3.25", "1.00", ""), strict=True):
        rows.append(
            _contract(
                contract_transaction_unique_key=f"V-{code}",
                contract_award_unique_key=f"CONT_IDV_{code}",
                award_or_idv_flag="IDV",
                award_type_code="",
                idv_type_code=code,
                federal_action_obligation=amount,
            )
        )
    selected = _retain(evidence, rows, "contracts", 2026, "097")
    evidence.finish()
    artifact, _ = build([selected], tmp_path / "candidate", archive_root=raw)
    root = tmp_path / "candidate/generation"
    verify_generation(root, expected_pin=artifact.pin, verify_pages=True)
    part = "fiscal_year=2026/part-000000.parquet"
    actions = pq.ParquetFile(root / "usaspending_transactions" / part).read().to_pylist()
    assert [row["award_type_code"] for row in actions] == ["B", "IDV_A", "IDV_B", "IDV_C", "IDV_D", "IDV_E"]
    # The vehicle and order can share a PIID. Keep their native award keys and obligations separate.
    awards = pq.ParquetFile(root / "usaspending_awards" / part).read().to_pylist()
    assert {row["award_key"]: row["award_type_code"] for row in awards} == {
        "CONT_AWD_01": "B", **{f"CONT_IDV_{c}": f"IDV_{c}" for c in "ABCDE"}
    }
    assert {row["award_key"]: row["selected_fy_obligations"] for row in awards} == {
        "CONT_AWD_01": Decimal("101.02"),
        "CONT_IDV_A": None,
        "CONT_IDV_B": Decimal("0.00"),
        "CONT_IDV_C": Decimal("-3.25"),
        "CONT_IDV_D": Decimal("1.00"),
        "CONT_IDV_E": None,
    }


@pytest.mark.parametrize(
    "flag,award_type,idv_type,amount,reason",
    [
        ("IDV", "B", "B", "0", "contract"),
        ("AWARD", "B", "B", "0", "contract"),
        ("IDV", "B", "", "0", "contract"),
        ("AWARD", "", "B", "0", "contract"),
        ("IDV", "", "", "0", "contract"),
        ("IDV", "", "F", "0", "contract"),
        ("AWARD", "E", "", "0", "contract"),
        ("", "B", "", "0", "contract"),
        ("AWARD", "B", "", "", "decimal"),
        ("IDV", "", "B", "1.001", "decimal"),
    ],
)
def test_invalid_contract_or_idv_refuses_whole_archive(tmp_path, flag, award_type, idv_type, amount, reason):
    invalid = _contract(
        contract_transaction_unique_key="T-B",
        award_or_idv_flag=flag,
        award_type_code=award_type,
        idv_type_code=idv_type,
        federal_action_obligation=amount,
    )
    raw = tmp_path / "raw"
    evidence = CaptureEvidence(tmp_path / "capture", "usaspending-awards", archive_root=raw)
    selected = _retain(evidence, [_contract(), invalid], "contracts", 2026, "097")
    evidence.finish()
    candidate = tmp_path / "candidate"
    with pytest.raises(ValueError, match=reason):
        build([selected], candidate, archive_root=raw)
    assert not (candidate / "generation").exists()
    assert not list(candidate.rglob("*.parquet"))


def test_partitioned_replay_preserves_financial_grains_and_join_keys(tmp_path):
    from spicy_regs.local_publication import _verify_family_schemas
    from spicy_regs.pipelines.usaspending_awards import FAMILY

    raw = tmp_path / "raw"
    evidence = CaptureEvidence(tmp_path / "acquire", FAMILY, archive_root=raw)
    prior = _contract(
        action_date="2025-09-30",
        action_date_fiscal_year="2025",
        contract_transaction_unique_key="PRIOR",
        federal_action_obligation="12.00",
        total_dollars_obligated="12.00",
    )
    actions = [
        _contract(),
        _contract(contract_transaction_unique_key="T-B", federal_action_obligation="-10.01", modification_number="001"),
        _contract(contract_transaction_unique_key="T-C", federal_action_obligation="0", modification_number="002"),
    ]
    selections = [
        _retain(evidence, actions, "contracts", 2026, "097"),
        _retain(evidence, [prior], "contracts", 2025, "097"),
        _retain(
            evidence,
            [{**ROW, "recipient_uei": "PRIME0000001", "recipient_zip_code": "00501"}],
            "assistance",
            2025,
            "513",
        ),
        _retain(evidence, [_report()], "sub_contracts", 2026, "097"),
        _retain(evidence, [_report(assistance=True)], "sub_assistance", 2025, "513"),
    ]
    evidence.finish()
    artifact, journal = build(selections, tmp_path / "candidate", archive_root=raw)
    root = tmp_path / "candidate/generation"
    verify_generation(root, expected_pin=artifact.pin, verify_pages=True)
    assert _verify_family_schemas(root, FAMILY, artifact.root, require_odcs_contract=True)
    with duckdb.connect() as db:
        for key, table in artifact.root["spec"]["tables"].items():
            assert table["partitionColumns"] == ["fiscal_year"]
            name = key.removesuffix(".parquet")
            files = sorted((root / name).glob("fiscal_year=*/part-*.parquet"))
            assert len(files) == 2
            assert {p.parent.name for p in files} == {"fiscal_year=2025", "fiscal_year=2026"}
            db.read_parquet([str(p) for p in files], hive_partitioning=False).create_view(name)
        assert db.execute("""
            SELECT count(*), sum(t.federal_action_obligation), countif(t.federal_action_obligation = 0)
            FROM usaspending_transactions t JOIN usaspending_awards a USING(archive_sha256, award_key)
            WHERE t.fiscal_year=2026
        """).fetchone() == (3, Decimal("91.01"), 1)
        assert db.execute("""
            SELECT selected_fy_obligations, publisher_overall_award_outlayed_amount, award_id_piid,
                   recipient_uei, awarding_agency_code, funding_agency_code, naics_code, recipient_zip,
                   place_of_performance_cd FROM usaspending_awards WHERE fiscal_year=2026
        """).fetchone() == (
            Decimal("91.01"),
            Decimal("37.25"),
            "00042",
            "CONTRACT0001",
            "097",
            "089",
            "541330",
            "012340123",
            "VA-03",
        )
        assert db.execute("""
            SELECT federal_action_obligation, modification_number, raw_cells_json LIKE '%private detail%'
            FROM usaspending_transactions WHERE transaction_key='T-B'
        """).fetchone() == (Decimal("-10.01"), "001", False)
        assert db.execute("""
            SELECT a.award_id_fain, a.award_id_piid, s.subaward_number, s.subaward_amount, s.subawardee_uei
            FROM usaspending_subawards s JOIN usaspending_awards a
              ON s.parent_award_key = a.award_key AND s.fiscal_year = a.fiscal_year
            ORDER BY a.fiscal_year
        """).fetchall() == [
            ("DENALI-01", None, "00003", Decimal("9.99"), "SUB000000001"),
            (None, "00042", "00003", Decimal("9.99"), "SUB000000001"),
        ]
        assert db.execute("SELECT sum(selected_fy_obligations) FROM usaspending_awards").fetchone() == (
            Decimal("203.02"),
        )
        assert db.execute("SELECT sum(row_count) FROM usaspending_archive_members").fetchone() == (7,)
    events = [json.loads(line) for line in (journal / "journal.jsonl").read_text().splitlines()]
    (declared,) = [e["manifest"] for e in events if e["event"] == "selected-inputs"]
    assert declared["complete"] and len(declared["used"]) == 10
    retained = [e for e in events if e["event"] == "retained-file"]
    assert len(retained) == 5 and all(e["evidence_policy"] == "hash_only" and not e["body_retained"] for e in retained)
    with pytest.raises(ValueError, match="one full revision"):
        build(selections + [selections[0]], tmp_path / "duplicate", archive_root=raw)
    with pytest.raises(ValueError, match="full"):
        build([selections[1], {**selections[0], "snapshot_kind": "delta"}], tmp_path / "delta", archive_root=raw)
    assert not list((tmp_path / "delta").rglob("*.parquet"))


def test_stream_more_than_eight_mib_and_fifty_thousand_rows_without_spooling(tmp_path, monkeypatch):
    import tempfile

    from spicy_regs.transforms.build_usaspending_awards import ArchiveStream

    class Bounded(io.BytesIO):
        def read(self, size=-1):
            # zipfile reads the end record relative to EOF.
            assert (len(self.getbuffer()) - self.tell() if size < 0 else size) <= 128 * 1024
            return super().read(size)

    def forbid_spool(*args, **kwargs):
        pytest.fail("The reader must use the supplied seekable stream directly")

    count = 50_001
    source = Bounded()
    with zipfile.ZipFile(source, "w", compression=zipfile.ZIP_STORED) as z, z.open("actions.csv", "w") as member:
        with io.TextIOWrapper(member, encoding="utf-8", newline="") as text:
            writer = csv.DictWriter(text, fieldnames=list(ROW) + ["extension"])
            writer.writeheader()
            for i in range(count):
                writer.writerow({**ROW, "assistance_transaction_unique_key": str(i), "extension": "x" * 128})
    assert len(source.getbuffer()) > 8 * 1024**2
    selected = selection(source.getbuffer())
    stream = ArchiveStream(source, selected["archive"]["sha256"], "assistance")
    for name in ("NamedTemporaryFile", "SpooledTemporaryFile", "TemporaryFile"):
        monkeypatch.setattr(tempfile, name, forbid_spool)
    files = build_tables(stream, tmp_path, selection=selected)
    assert stream.complete and stream.rows == count == pq.read_metadata(files[0]).num_rows
    assert pq.read_metadata(files[0]).num_row_groups > 1
    assert pq.read_table(files[1]).to_pylist()[0]["selected_transaction_count"] == count
    assert set(tmp_path.iterdir()) == set(files)


@pytest.mark.parametrize(
    "fault", ["wrong-family", "missing", "mixed", "duplicate", "late-width", "bad-zip", "bad-hash"]
)
def test_corrupt_or_mismatched_stream_never_commits_tables(tmp_path, fault):
    from spicy_regs.transforms.build_usaspending_awards import ArchiveStream

    row = dict(ROW)
    if fault == "missing":
        del row["award_id_fain"]
    if fault == "mixed":
        row["subaward_number"] = "1"
    original = archive([_contract() if fault == "wrong-family" else row])
    if fault in {"duplicate", "late-width"}:
        with zipfile.ZipFile(io.BytesIO(original)) as z:
            good = z.read("records.csv")
        broken = b"field,field\n1,2\n" if fault == "duplicate" else good + b"short,row\n"
        source = io.BytesIO()
        with zipfile.ZipFile(source, "w") as z:
            z.writestr("records.csv", good)
            z.writestr("late.csv", broken)
        original = source.getvalue()
    if fault == "bad-zip":
        original = original[:-14]
    selected = selection(original)
    stream = ArchiveStream(
        io.BytesIO(original + (b"!" if fault == "bad-hash" else b"")), digest(original), "assistance"
    )
    with pytest.raises(ValueError):
        build_tables(stream, tmp_path, selection=selected)
    assert not stream.complete and not list(tmp_path.iterdir())


def test_finished_custom_export_replays_without_resubmission(tmp_path):
    from spicy_docs.sources.usaspending import API
    from spicy_docs.sources.usaspending_bulk import UsaspendingBulkReader
    from spicy_regs.pipelines.usaspending_awards import capture_subawards

    report = _report()
    body = archive([report])
    file_name = "procurement.zip"
    file_url = f"https://files.usaspending.gov/generated_downloads/{file_name}"
    status_url = f"{API}/bulk_download/status/?file_name={file_name}"
    identity = {"file_name": file_name, "file_url": file_url}
    requests = []

    def handler(request):
        requests.append(str(request.url))
        if request.url.path.endswith("list_agencies/"):
            return _json_response(_agency_directory())
        if request.url.path.endswith("awards/"):
            query = json.loads(request.content)["filters"]
            data = {
                "file_format": "csv",
                "download_types": ["elasticsearch_sub_awards"],
                "filters": {
                    "prime_and_sub_award_types": {"elasticsearch_sub_awards": ["procurement"]},
                    "agencies": query["agencies"],
                    "time_period": [{**query["date_range"], "date_type": "action_date"}],
                },
            }
            return _json_response({**identity, "status_url": status_url, "download_request": data})
        if str(request.url) == status_url:
            return _json_response({**identity, "status": "finished"})
        assert str(request.url) == file_url
        return httpx.Response(200, stream=httpx.ByteStream(body))

    raw = tmp_path / "raw"
    evidence = CaptureEvidence(tmp_path / "capture", "usaspending-awards", archive_root=raw)
    transport = httpx.MockTransport(handler)
    with UsaspendingBulkReader(transport=transport) as reader:
        directory = reader.agencies()
        job = reader.request_subawards(agency=directory.by_code("097"), fiscal_year=2026, award_type="sub_contracts")
        with pytest.raises(ValueError, match="finished"):
            capture_subawards(evidence, directory=directory, agency_code="097", job=job, transport=transport)
        finished = reader.check_subawards(job)
    selected = capture_subawards(evidence, directory=directory, agency_code="097", job=finished, transport=transport)
    evidence.finish()
    candidate = tmp_path / "candidate"
    artifact, _ = build([selected], candidate, archive_root=raw)
    tables = artifact.root["spec"]["tables"]
    assert tables["usaspending_subawards.parquet"]["rows"] == 1
    assert tables["usaspending_transactions.parquet"]["rows"] == tables["usaspending_awards.parquet"]["rows"] == 0
    with pytest.raises(ValueError, match="request"):
        selected_archive({**selected, "fiscal_year": 2025}, evidence.store)
    assert len(requests) == 4


def test_aggregate_assistance_keeps_uri_separate_from_fain_and_conflicting_joins_stay_on_actions(tmp_path):
    first = {**ROW, "record_type_code": "1", "award_id_fain": "", "award_id_uri": "AGGREGATE-01"}
    other = {**first, "assistance_transaction_unique_key": "T2", "funding_agency_code": "097"}
    tx, awards, *_ = tables([first, other], tmp_path)
    (award,) = pq.read_table(awards).to_pylist()
    assert (award["record_type_code"], award["award_id_uri"], award["award_id_fain"]) == ("1", "AGGREGATE-01", None)
    assert award["funding_agency_code"] is None
    assert pq.read_table(tx)["funding_agency_code"].to_pylist() == ["513", "097"]


@pytest.mark.parametrize(
    "change",
    [
        {"prime_award_unique_key": ""},
        {"prime_award_fain": "wrong-family"},
        {"subaward_amount": "1.234"},
        {"subaward_action_date": "2025-09-30"},
        {"prime_award_awarding_agency_code": "098"},
        {"federal_action_obligation": "0.00"},
    ],
)
def test_invalid_subaward_cannot_complete_a_generation(tmp_path, change):
    raw = tmp_path / "raw"
    evidence = CaptureEvidence(tmp_path / "capture", "usaspending-awards", archive_root=raw)
    selected = _retain(evidence, [{**_report(), **change}], "sub_contracts", 2026, "097")
    evidence.finish()
    dest = tmp_path / "failed"
    with pytest.raises(ValueError):
        build([selected], dest, archive_root=raw)
    assert not (dest / "generation").exists()
    (journal,) = (dest / "source-evidence").glob("*/artifact/journal.jsonl")
    assert all(json.loads(line)["event"] != "selected-inputs" for line in journal.read_text().splitlines())


def test_individual_recipient_pii_is_redacted_while_entities_stay_intact(tmp_path, monkeypatch):
    """SBA/FABS individual records redact names, home ZIPs, and raw PII fields without harming entities."""
    import spicy_docs.sources.usaspending_awards as upstream
    from spicy_regs.transforms.build_usaspending_awards import REDACTED_RECIPIENT_NAME

    base_sba = {
        **ROW,
        "awarding_agency_code": "073",
        "funding_agency_code": "073",
        "cfda_number": "59.008",
        "recipient_address_line_1": "123 Elm St Apt 4B",
        "business_types_code": "",
        "business_types_description": "",
    }
    rows = [
        # SBA 073 INDIVIDUAL with record_type_code=2 (unredacted publisher row).
        {
            **base_sba,
            "assistance_transaction_unique_key": "IND-DESC",
            "assistance_award_unique_key": "A-IND-DESC",
            "award_id_fain": "SBA-1",
            "recipient_name": "Jane Q. Example",
            "recipient_state_code": "WA",
            "recipient_zip_code": "981011234",
            "business_types_description": "INDIVIDUAL",
        },
        # record_type_code=3 without business_types fields.
        {
            **base_sba,
            "assistance_transaction_unique_key": "IND-RT3",
            "assistance_award_unique_key": "A-IND-RT3",
            "award_id_fain": "SBA-2",
            "record_type_code": "3",
            "recipient_name": "John R. Sample",
            "recipient_zip_code": "200015678",
        },
        # FABS business_types_code containing P (solo and multi-code).
        {
            **base_sba,
            "assistance_transaction_unique_key": "IND-CODE-P",
            "assistance_award_unique_key": "A-IND-CODE-P",
            "award_id_fain": "SBA-3",
            "recipient_name": "Alex M. Citizen",
            "recipient_zip_code": "021391111",
            "business_types_code": "P",
        },
        {
            **base_sba,
            "assistance_transaction_unique_key": "IND-CODE-PR",
            "assistance_award_unique_key": "A-IND-CODE-PR",
            "award_id_fain": "SBA-4",
            "recipient_name": "Pat L. Citizen",
            "recipient_zip_code": "021392222",
            "business_types_code": "PR",
        },
        # Multi-valued and mixed-case description.
        {
            **base_sba,
            "assistance_transaction_unique_key": "IND-MULTI",
            "assistance_award_unique_key": "A-IND-MULTI",
            "award_id_fain": "SBA-5",
            "recipient_name": "Taylor S. Person",
            "recipient_zip_code": "941023333",
            "business_types_description": "Small Business; individual",
        },
        # Publisher-redacted marker with leftover ZIP+4.
        {
            **base_sba,
            "assistance_transaction_unique_key": "IND-MARKER",
            "assistance_award_unique_key": "A-IND-MARKER",
            "award_id_fain": "SBA-6",
            "recipient_name": "Redacted Due To PII",
            "recipient_zip_code": "303019999",
        },
        # Positive entity controls (including NON-INDIVIDUAL and substring negative controls).
        {
            **base_sba,
            "assistance_transaction_unique_key": "ENT-CORP",
            "assistance_award_unique_key": "A-ENT-CORP",
            "award_id_fain": "CORP-1",
            "recipient_uei": "CORP00000001",
            "recipient_name": "ACME MANUFACTURING INC",
            "recipient_zip_code": "100010001",
            "business_types_code": "Q",
            "business_types_description": "FOR-PROFIT ORGANIZATION",
        },
        {
            **base_sba,
            "assistance_transaction_unique_key": "ENT-NONIND",
            "assistance_award_unique_key": "A-ENT-NONIND",
            "award_id_fain": "NONIND-1",
            "recipient_uei": "NONIND000001",
            "recipient_name": "NON-INDIVIDUAL VENTURES LLC",
            "recipient_zip_code": "606010002",
            "business_types_code": "X",
            "business_types_description": "NON-INDIVIDUAL",
        },
        {
            **base_sba,
            "assistance_transaction_unique_key": "ENT-SUBSTR",
            "assistance_award_unique_key": "A-ENT-SUBSTR",
            "award_id_fain": "SUBSTR-1",
            "recipient_uei": "ORG000000001",
            "recipient_name": "INDIVIDUAL RIGHTS COALITION",
            "recipient_zip_code": "200020003",
            "business_types_code": "M",
            "business_types_description": "OTHER (NON-INDIVIDUAL)",
        },
        {
            **base_sba,
            "assistance_transaction_unique_key": "ENT-TRIBAL",
            "assistance_award_unique_key": "A-ENT-TRIBAL",
            "award_id_fain": "TRIBAL-1",
            "recipient_uei": "TRIBAL000001",
            "recipient_name": "EXAMPLE TRIBAL GOVERNMENT",
            "recipient_zip_code": "995010004",
            "business_types_code": "I",
            "business_types_description": "INDIAN/NATIVE AMERICAN TRIBAL GOVERNMENT",
        },
        {
            **base_sba,
            "assistance_transaction_unique_key": "ENT-UNIV",
            "assistance_award_unique_key": "A-ENT-UNIV",
            "award_id_fain": "UNIV-1",
            "recipient_uei": "UNIV00000001",
            "recipient_name": "STATE UNIVERSITY",
            "recipient_zip_code": "481090005",
            "business_types_code": "H",
            "business_types_description": "PUBLIC/STATE CONTROLLED INSTITUTION OF HIGHER EDUCATION",
        },
        {
            **base_sba,
            "assistance_transaction_unique_key": "ENT-GOV",
            "assistance_award_unique_key": "A-ENT-GOV",
            "award_id_fain": "GOV-1",
            "recipient_uei": "GOV000000001",
            "recipient_name": "EXAMPLE STATE DEPARTMENT",
            "recipient_zip_code": "958140006",
            "business_types_code": "A",
            "business_types_description": "STATE GOVERNMENT",
        },
    ]

    # Simulate an upstream allowlist that leaves name/address keys inside raw_cells_json.
    real_filter = upstream.pii_filtered_fields

    def leaky_filter(fields):
        filtered = real_filter(fields)
        for key in ("recipient_name", "recipient_address_line_1", "recipient_zip_code"):
            if key in fields:
                filtered[key] = fields[key]
        return filtered

    monkeypatch.setattr(upstream, "pii_filtered_fields", leaky_filter)
    body = archive(rows)
    sel = {**selection(body), "agency_code": "073"}
    literal = read_transaction_archive(body, sha256=digest(body), award_family="assistance")
    tx_path, awards_path, *_ = build_tables(literal, tmp_path, selection=sel)

    tx_by_key = {row["transaction_key"]: row for row in pq.read_table(tx_path).to_pylist()}
    awards_by_key = {row["award_key"]: row for row in pq.read_table(awards_path).to_pylist()}

    for key, award_key, planted_name, planted_zip in (
        ("IND-DESC", "A-IND-DESC", "Jane Q. Example", "981011234"),
        ("IND-RT3", "A-IND-RT3", "John R. Sample", "200015678"),
        ("IND-CODE-P", "A-IND-CODE-P", "Alex M. Citizen", "021391111"),
        ("IND-CODE-PR", "A-IND-CODE-PR", "Pat L. Citizen", "021392222"),
        ("IND-MULTI", "A-IND-MULTI", "Taylor S. Person", "941023333"),
        ("IND-MARKER", "A-IND-MARKER", "Redacted Due To PII", "303019999"),
    ):
        row = tx_by_key[key]
        assert row["recipient_name"] == REDACTED_RECIPIENT_NAME
        assert row["recipient_zip"] is None
        assert awards_by_key[award_key]["recipient_zip"] is None
        raw_cells = json.loads(row["raw_cells_json"])
        assert raw_cells["cfda_number"] == "59.008"
        assert "recipient_name" not in raw_cells
        assert "recipient_address_line_1" not in raw_cells
        assert "recipient_zip_code" not in raw_cells
        assert "123 Elm St" not in row["raw_cells_json"]
        assert planted_zip not in row["raw_cells_json"]
        if planted_name != "Redacted Due To PII":
            assert planted_name not in row["raw_cells_json"]
    assert tx_by_key["IND-DESC"]["recipient_state_code"] == "WA"

    for key, award_key, expected_name, expected_zip in (
        ("ENT-CORP", "A-ENT-CORP", "ACME MANUFACTURING INC", "100010001"),
        ("ENT-NONIND", "A-ENT-NONIND", "NON-INDIVIDUAL VENTURES LLC", "606010002"),
        ("ENT-SUBSTR", "A-ENT-SUBSTR", "INDIVIDUAL RIGHTS COALITION", "200020003"),
        ("ENT-TRIBAL", "A-ENT-TRIBAL", "EXAMPLE TRIBAL GOVERNMENT", "995010004"),
        ("ENT-UNIV", "A-ENT-UNIV", "STATE UNIVERSITY", "481090005"),
        ("ENT-GOV", "A-ENT-GOV", "EXAMPLE STATE DEPARTMENT", "958140006"),
    ):
        assert tx_by_key[key]["recipient_name"] == expected_name
        assert tx_by_key[key]["recipient_zip"] == expected_zip
        assert awards_by_key[award_key]["recipient_zip"] == expected_zip


def test_subaward_and_contract_individual_pii_screens(tmp_path):
    from spicy_regs.transforms.build_usaspending_awards import REDACTED_RECIPIENT_NAME, _subaward, _transaction

    sub_base = {
        "archive_sha256": "sha256:" + "0" * 64,
        "archive_url": URL,
        "archive_version": "2026-11-06",
        "award_family": "sub_assistance",
        "fiscal_year": 2025,
        "awarding_agency_code": "513",
    }
    ind_sub = _subaward(
        {**_report(assistance=True), "subawardee_business_types": "Small Business, Individual"}, sub_base
    )
    inds_sub = _subaward(
        {**_report(assistance=True), "subawardee_business_types": "Small Business, Individuals"}, sub_base
    )
    marker_sub = _subaward(
        {**_report(assistance=True), "subawardee_name": "REDACTED DUE TO PII"}, sub_base
    )
    nonind_sub = _subaward(
        {**_report(assistance=True), "subawardee_business_types": "Non-Individual, For-Profit"}, sub_base
    )
    assert ind_sub["subawardee_zip"] is None
    assert inds_sub["subawardee_zip"] is None
    assert marker_sub["subawardee_zip"] is None
    assert nonind_sub["subawardee_zip"] == "00501"

    contract_base = {**sub_base, "award_family": "contracts", "fiscal_year": 2026, "awarding_agency_code": "097"}
    redacted_contract = _transaction(_contract(recipient_name="Redacted Due To PII"), contract_base)
    raw_marker_contract = _transaction(_contract(recipient_name_raw="REDACTED DUE TO PII"), contract_base)
    org_ind_contract = _transaction(_contract(organizational_type="INDIVIDUAL"), contract_base)
    org_sole_prop_contract = _transaction(_contract(organizational_type="SOLE PROPRIETORSHIP"), contract_base)
    normal_contract = _transaction(_contract(), contract_base)
    assert redacted_contract["recipient_name"] == REDACTED_RECIPIENT_NAME
    assert redacted_contract["recipient_zip"] is None
    assert raw_marker_contract["recipient_name"] == REDACTED_RECIPIENT_NAME
    assert raw_marker_contract["recipient_zip"] is None
    assert org_ind_contract["recipient_name"] == REDACTED_RECIPIENT_NAME
    assert org_ind_contract["recipient_zip"] is None
    assert org_sole_prop_contract["recipient_name"] == "TEST"
    assert org_sole_prop_contract["recipient_zip"] == "01234"
    assert normal_contract["recipient_name"] == "TEST"
    assert normal_contract["recipient_zip"] == "012340123"
    assert not list(tmp_path.iterdir())


def test_individual_screen_code_delimiters_label_wrappers_and_raw_key_strip(monkeypatch):
    """Cover whitespace-delimited FABS codes, label variants, negative controls, and token-based raw strip."""
    import spicy_docs.sources.usaspending_awards as upstream
    from spicy_regs.transforms.build_usaspending_awards import (
        REDACTED_RECIPIENT_NAME,
        _is_individual_recipient,
        _transaction,
    )

    assist_base = {
        "archive_sha256": "sha256:" + "1" * 64,
        "archive_url": URL,
        "archive_version": "2026-11-06",
        "award_family": "assistance",
        "fiscal_year": 2025,
        "awarding_agency_code": "073",
    }

    # Whitespace-delimited FABS code and expanded description variants trigger redaction.
    for extra in (
        {"business_types_code": "P R"},
        {"business_types_code": "Q / P"},
        {"business_types_description": "INDIVIDUALS"},
        {"business_types_description": "INDIVIDUAL RECIPIENT"},
        {"business_types_description": "INDIVIDUAL (P)"},
        {"business_types_description": "P - INDIVIDUAL"},
        {"recipient_name_raw": "Redacted Due To PII"},
    ):
        assert _is_individual_recipient({**ROW, **extra}, assistance=True) is True

    # Negative controls remain untouched.
    for extra in (
        {"business_types_code": "NONPROFIT"},
        {"business_types_code": "Q R"},
        {"business_types_description": "NON-INDIVIDUAL"},
        {"business_types_description": "OTHER (NON-INDIVIDUAL)"},
        {"business_types_description": "INDIVIDUAL RIGHTS COALITION"},
    ):
        assert _is_individual_recipient({**ROW, **extra}, assistance=True) is False

    # Expanded raw_cells_json defense-in-depth strip drops explicit + token-matched keys while keeping safe keys.
    leaky_extra = {
        "recipient_doing_business_as_name": "DBA Person",
        "recipient_parent_name": "Parent Person",
        "recipient_parent_name_raw": "Parent Person Raw",
        "recipient_city_code": "99999",
        "primary_place_of_performance_city_name": "Hometown",
        "primary_place_of_performance_zip_4": "981011234",
        "highly_compensated_officer_1_name": "Officer Name",
        "contact_phone": "555-0100",
        "home_street_1": "42 Maple Ln",
        "awarding_agency_name": "Small Business Administration",
        "cfda_number": "59.008",
    }
    real_filter = upstream.pii_filtered_fields
    monkeypatch.setattr(upstream, "pii_filtered_fields", lambda raw: {**real_filter(raw), **leaky_extra})
    redacted = _transaction(
        {**ROW, "awarding_agency_code": "073", "business_types_code": "P R", "recipient_zip_code": "981011234", **leaky_extra},
        assist_base,
    )
    assert redacted["recipient_name"] == REDACTED_RECIPIENT_NAME
    assert redacted["recipient_zip"] is None
    raw_cells = json.loads(redacted["raw_cells_json"])
    for forbidden in (
        "recipient_doing_business_as_name",
        "recipient_parent_name",
        "recipient_parent_name_raw",
        "recipient_city_code",
        "primary_place_of_performance_city_name",
        "primary_place_of_performance_zip_4",
        "highly_compensated_officer_1_name",
        "contact_phone",
        "home_street_1",
    ):
        assert forbidden not in raw_cells
    assert raw_cells["awarding_agency_name"] == "Small Business Administration"
    assert raw_cells["cfda_number"] == "59.008"


def test_enclave_sidecar_emits_private_individual_and_shared_address_rows(tmp_path):
    """ss-hcmb: public outputs stay #622-redacted while 0o600 enclave captures raw SBA & shared-address fields."""
    import stat
    from pathlib import Path

    from spicy_regs.transforms.build_usaspending_awards import ENCLAVE_FILENAME, REDACTED_RECIPIENT_NAME

    raw = tmp_path / "raw"
    evidence = CaptureEvidence(tmp_path / "acquire", "usaspending-awards", archive_root=raw)
    sba_rows = [
        # Two awards to the same redacted SBA individual (one with redacted primary + real raw name)
        {
            **ROW,
            "assistance_transaction_unique_key": "SBA-IND-1",
            "assistance_award_unique_key": "A-SBA-1",
            "award_id_fain": "EIDL-001",
            "awarding_agency_code": "073",
            "funding_agency_code": "073",
            "recipient_name": "REDACTED DUE TO PII",
            "recipient_name_raw": "Jordan A. Borrower",
            "recipient_doing_business_as_name": "Jordan Consulting",
            "recipient_address_line_1": "500 Oak Lane",
            "recipient_address_line_2": "Apt 2",
            "recipient_city_name": "Tacoma",
            "recipient_state_code": "WA",
            "recipient_zip_code": "984021234",
            "business_types_code": "P",
            "business_types_description": "INDIVIDUAL",
        },
        {
            **ROW,
            "assistance_transaction_unique_key": "SBA-IND-2",
            "assistance_award_unique_key": "A-SBA-2",
            "award_id_fain": "EIDL-002",
            "awarding_agency_code": "073",
            "funding_agency_code": "073",
            "recipient_name": "Jordan A. Borrower",
            "recipient_address_line_1": "500 Oak Lane",
            "recipient_city_name": "Tacoma",
            "recipient_state_code": "WA",
            "recipient_zip_code": "984021234",
            "business_types_code": "P",
            "business_types_description": "INDIVIDUAL",
        },
        # Two non-individual LLCs sharing one business address
        {
            **ROW,
            "assistance_transaction_unique_key": "LLC-1",
            "assistance_award_unique_key": "A-LLC-1",
            "award_id_fain": "LLC-FAIN-1",
            "awarding_agency_code": "073",
            "funding_agency_code": "073",
            "recipient_uei": "LLCUEI000001",
            "recipient_name": "SHELL ALPHA LLC",
            "recipient_address_line_1": "1209 Orange St",
            "recipient_city_name": "Wilmington",
            "recipient_state_code": "DE",
            "recipient_zip_code": "198011120",
            "business_types_code": "Q",
            "business_types_description": "FOR-PROFIT ORGANIZATION",
        },
        {
            **ROW,
            "assistance_transaction_unique_key": "LLC-2",
            "assistance_award_unique_key": "A-LLC-2",
            "award_id_fain": "LLC-FAIN-2",
            "awarding_agency_code": "073",
            "funding_agency_code": "073",
            "recipient_uei": "LLCUEI000002",
            "recipient_name": "SHELL BETA LLC",
            "recipient_address_line_1": "1209 Orange St",
            "recipient_city_name": "Wilmington",
            "recipient_state_code": "DE",
            "recipient_zip_code": "198011120",
            "business_types_code": "Q",
            "business_types_description": "FOR-PROFIT ORGANIZATION",
        },
        # Non-individual without street address -> not written to enclave
        {
            **ROW,
            "assistance_transaction_unique_key": "NO-ADDR",
            "assistance_award_unique_key": "A-NO-ADDR",
            "award_id_fain": "NOADDR-1",
            "awarding_agency_code": "073",
            "funding_agency_code": "073",
            "recipient_uei": "ORGUEI000003",
            "recipient_name": "RURAL CO-OP INC",
            "recipient_address_line_1": "",
            "recipient_address_line_2": "",
            "recipient_zip_code": "995010001",
            "business_types_code": "Q",
            "business_types_description": "FOR-PROFIT ORGANIZATION",
        },
    ]
    sub_rows = [
        {
            **_report(assistance=True),
            "prime_award_awarding_agency_code": "073",
            "subaward_action_date": "2025-02-01",
            "subaward_action_date_fiscal_year": "2025",
            "subawardee_name": "Morgan Subperson",
            "subawardee_address_line_1": "88 Pine St",
            "subawardee_city_name": "Boise",
            "subawardee_state_code": "ID",
            "subawardee_zip_code": "837020001",
            "subawardee_business_types": "Individual",
        },
    ]
    selections = [
        _retain(evidence, sba_rows, "assistance", 2025, "073"),
        _retain(evidence, sub_rows, "sub_assistance", 2025, "073"),
    ]
    evidence.finish()

    pub_dir = tmp_path / "public"
    enclave_dir = tmp_path / "enclave"
    build(selections, pub_dir, archive_root=raw, enclave_dir=enclave_dir)

    # Public outputs keep #622 redactions 100% intact
    tx_rows = {
        r["transaction_key"]: r
        for r in pq.ParquetFile(
            pub_dir / "generation/usaspending_transactions/fiscal_year=2025/part-000000.parquet"
        ).read().to_pylist()
    }
    for key in ("SBA-IND-1", "SBA-IND-2"):
        assert tx_rows[key]["recipient_name"] == REDACTED_RECIPIENT_NAME
        assert tx_rows[key]["recipient_zip"] is None
        assert "Jordan" not in tx_rows[key]["raw_cells_json"]
        assert "500 Oak Lane" not in tx_rows[key]["raw_cells_json"]
    sub_pub = pq.ParquetFile(
        pub_dir / "generation/usaspending_subawards/fiscal_year=2025/part-000000.parquet"
    ).read().to_pylist()[0]
    assert sub_pub["subawardee_zip"] is None
    assert tx_rows["LLC-1"]["recipient_name"] == "SHELL ALPHA LLC"
    assert tx_rows["LLC-1"]["recipient_zip"] == "198011120"

    # Private enclave dir is 0o700 and Parquet sidecar is 0o600
    assert stat.S_IMODE(enclave_dir.stat().st_mode) == 0o700
    enclave_path = enclave_dir / ENCLAVE_FILENAME
    assert stat.S_IMODE(enclave_path.stat().st_mode) == 0o600
    enclave_rows = pq.read_table(enclave_path).to_pylist()
    assert len(enclave_rows) == 5
    by_kind = {}
    for row in enclave_rows:
        by_kind.setdefault(row["record_kind"], []).append(row)
    assert len(by_kind["prime_individual"]) == 2
    assert {r["raw_recipient_name"] for r in by_kind["prime_individual"]} == {"Jordan A. Borrower"}
    assert {r["raw_address_line_1"] for r in by_kind["prime_individual"]} == {"500 Oak Lane"}
    assert {r["award_key"] for r in by_kind["prime_individual"]} == {"A-SBA-1", "A-SBA-2"}
    assert len(by_kind["prime_business_address"]) == 2
    assert {r["raw_recipient_name"] for r in by_kind["prime_business_address"]} == {"SHELL ALPHA LLC", "SHELL BETA LLC"}
    assert {r["raw_address_line_1"] for r in by_kind["prime_business_address"]} == {"1209 Orange St"}
    assert len(by_kind["subaward_individual"]) == 1
    assert by_kind["subaward_individual"][0]["raw_recipient_name"] == "Morgan Subperson"
    assert by_kind["subaward_individual"][0]["raw_zip"] == "837020001"

    # Default enclave_dir=None emits no enclave sidecar
    pub_default = tmp_path / "public-default"
    build(selections, pub_default, archive_root=raw)
    assert not list(pub_default.rglob(f"*{ENCLAVE_FILENAME}*"))

    # Overlapping / nested / relative / symlink enclave_dir fails closed without leaking host paths
    for bad in (pub_dir, pub_dir / "inside", pub_dir / "generation", Path("relative/enclave")):
        with pytest.raises(ValueError) as exc_info:
            build(selections, tmp_path / "pub-bad", archive_root=raw, enclave_dir=bad) if bad != pub_dir and not str(bad).startswith(str(pub_dir)) else build(selections, pub_dir, archive_root=raw, enclave_dir=bad)
        assert str(Path.home()) not in str(exc_info.value) and str(pub_dir) not in str(exc_info.value)

    sym_escape = tmp_path / "sym-enclave"
    sym_escape.symlink_to(tmp_path / "real-enclave")
    with pytest.raises(ValueError, match="symlink"):
        build(selections, tmp_path / "pub-sym", archive_root=raw, enclave_dir=sym_escape)


def test_latest_cumulative_snapshot_is_replayable_even_after_deobligations_and_blanks(tmp_path):
    from spicy_regs.transforms.build_usaspending_awards import ArchiveStream

    def action(key, day, mod, tx, amount, *, award="A", revised="2026-01-01"):
        return _contract(contract_transaction_unique_key=key, contract_award_unique_key=award,
                         action_date=f"2025-10-{day:02d}", modification_number=mod,
                         last_modified_date=revised, transaction_number=tx, total_dollars_obligated=amount)

    rows = [
        action("late-blank", 4, "P11", "1", ""),
        action("old", 1, "Z99", "1", "500"),
        action("same-day", 3, "P2", "1", "400"),
        action("earlier-tx", 3, "P10", "2", "300"),
        action("old-revision", 3, "P10", "10", "200", revised="2025-12-31"),
        action("tie-a", 3, "P10", "10", "100"),
        action("tie-b", 3, "P10", "10", "-2.50"),
        action("missing", 1, "0", "", "", award="B"),
        action("zero", 1, "0", "", "0", award="C") | {"recipient_name": "FIXTURE, SAMPLE"},
    ]
    for n, ordered in enumerate((rows, rows[::-1])):
        body = archive(ordered)
        sel = selection(body) | {"award_family": "contracts", "fiscal_year": 2026, "agency_code": "097"}
        _, awards, *_ = build_tables(ArchiveStream(io.BytesIO(body), digest(body), "contracts"),
                                     tmp_path / str(n), selection=sel)
        by_key = {r["award_key"]: r for r in pq.read_table(awards).to_pylist()}
        assert {k: (v["publisher_overall_award_obligated_amount"], v["obligation_transaction_key"])
                for k, v in by_key.items()} == {
            "A": (Decimal("-2.50"), "tie-b"), "B": (None, None), "C": (Decimal(0), "zero"),
        }
        assert by_key["C"]["recipient_zip"] == "01234"
        assert by_key["A"]["selected_fy_obligations"] == 7 * Decimal("101.02")


@pytest.mark.parametrize("extra", [
    {"recipient_name": "EXAMPLE, SAMPLE Q."},
    {"recipient_name_raw": "EXAMPLE, SAMPLE"},
    {"recipient_name": "SAMPLE EXAMPLE D/B/A FIXTURE"},
    {"recipient_doing_business_as_name": "FIXTURE"},
    {"business_types_description": "Small Business, Sole Proprietor"},
    {"sole_proprietorship": "Y"},
])
def test_zip_plus_four_screen_preserves_business_name_and_removes_raw_zip(extra, monkeypatch):
    from spicy_docs.sources import usaspending_awards as source
    from spicy_regs.transforms.build_usaspending_awards import _transaction

    base = {"award_family": "contracts", "fiscal_year": 2026, "awarding_agency_code": "097"}
    monkeypatch.setattr(source, "pii_filtered_fields", lambda row: {"recipient_zip_4_code": row["recipient_zip_4_code"]})
    for postal in ("012345678", "01234-5678", "12345678"):
        raw = _contract(recipient_zip_4_code=postal, **extra)
        row = _transaction(raw, base)
        assert row["recipient_name"] == raw["recipient_name"]
        assert row["recipient_zip"] == "01234" and json.loads(row["raw_cells_json"]) == {}


@pytest.mark.parametrize("organization", [
    "FIXTURE, INC.", "EXAMPLE, UNIVERSITY", "EXAMPLE LLC DBA FIXTURE", "FERRELLGAS, L.P",
    "RJ BORDER INTERNATIONAL, L.P.", "BALL PAVILION, THE", "JS GLOBAL-MORTENSON, A JOINT VENTURE",
    "EVANGELICAL LUTHERAN GOOD SAMARITAN SOCIETY, THE", "CHANGE COMPANIES, THE", "EXAMPLE, PLC",
    "EXAMPLE, SOCIETY", "EXAMPLE, COMPANIES",
])
def test_business_suffixes_and_trailing_articles_preserve_zip_plus_four(organization):
    from spicy_regs.transforms.build_usaspending_awards import _transaction

    base = {"award_family": "contracts", "fiscal_year": 2026, "awarding_agency_code": "097"}
    row = _transaction(_contract(recipient_name=organization), base)
    assert row["recipient_zip"] == "012340123"


def test_summarize_narrow_window_projection_and_configurable_memory_limit(tmp_path, monkeypatch):
    from spicy_regs.transforms.build_usaspending_awards import (
        ArchiveStream,
        SUMMARY_MEMORY_LIMIT_ENV,
        _summarize,
    )

    rows = [
        _contract(
            contract_transaction_unique_key="M0",
            contract_award_unique_key="CONT_AWD_01",
            action_date="2025-10-01",
            modification_number="0",
            transaction_number="1",
            total_dollars_obligated="100.00",
        ),
        _contract(
            contract_transaction_unique_key="M1",
            contract_award_unique_key="CONT_AWD_01",
            action_date="2025-10-05",
            modification_number="P10",
            transaction_number="2",
            total_dollars_obligated="75.50",
        ),
        _contract(
            contract_transaction_unique_key="M2",
            contract_award_unique_key="CONT_AWD_01",
            action_date="2025-10-05",
            modification_number="P2",
            transaction_number="2",
            total_dollars_obligated="90.00",
        ),
    ]
    body = archive(rows)
    sel = selection(body) | {"award_family": "contracts", "fiscal_year": 2026, "agency_code": "097"}
    tx_path, default_awards, *_ = build_tables(
        ArchiveStream(io.BytesIO(body), digest(body), "contracts"), tmp_path / "default", selection=sel
    )
    expected = pq.read_table(default_awards).to_pylist()
    assert len(expected) == 1
    assert expected[0]["publisher_overall_award_obligated_amount"] == Decimal("75.50")
    assert expected[0]["obligation_transaction_key"] == "M1"
    assert expected[0]["archive_url"] == sel["archive"]["url"]

    tight_awards = tmp_path / "tight_awards.parquet"
    monkeypatch.setenv(SUMMARY_MEMORY_LIMIT_ENV, "256MB")
    _summarize(tx_path, tight_awards)
    assert pq.read_table(tight_awards).to_pylist() == expected

    monkeypatch.setenv(SUMMARY_MEMORY_LIMIT_ENV, "not-a-size")
    with pytest.raises(RuntimeError, match=SUMMARY_MEMORY_LIMIT_ENV):
        _summarize(tx_path, tmp_path / "bad_awards.parquet")
    with pytest.raises(RuntimeError, match="memory_limit"):
        _summarize(tx_path, tmp_path / "empty_awards.parquet", memory_limit="")


def _retain_agency(evidence, rows, family, year, code, *, agency_id, agency_name):
    offer = {
        **_offer(family, year, code),
        "agency_name": agency_name,
    }
    body = archive(rows)

    def handler(request):
        if request.method == "POST":
            return _json_response({"monthly_files": [offer]})
        assert str(request.url) == offer["url"]
        return httpx.Response(200, stream=httpx.ByteStream(body))

    return capture(
        evidence,
        agency_id=agency_id,
        agency_code=code,
        fiscal_year=year,
        award_family=family,
        file_name=offer["file_name"],
        transport=httpx.MockTransport(handler),
    )


def test_usda_012_record_types_1_2_3_mixed_2_3_delete_and_planted_pii(tmp_path, monkeypatch):
    """USDA 012 separates record_type_code 1/2/3, handles mixed 2/3 non-aggregate mods, refuses D, and scrubs PII."""
    import spicy_docs.sources.usaspending_awards as upstream
    from spicy_regs.transforms.build_usaspending_awards import REDACTED_RECIPIENT_NAME

    base_usda = {
        **ROW,
        "awarding_agency_code": "012",
        "funding_agency_code": "012",
        "action_date": "2025-05-14",
        "action_date_fiscal_year": "2025",
        "cfda_number": "10.924",
        "award_id_uri": "",
        "recipient_address_line_1": "742 Prairie Rd",
        "business_types_code": "",
        "business_types_description": "",
    }
    rows = [
        # record_type_code=1: county/state aggregate assistance (URI only, no FAIN).
        {
            **base_usda,
            "assistance_transaction_unique_key": "USDA-AGG-1",
            "assistance_award_unique_key": "ASST_AGG_COUNTY01_012",
            "award_id_fain": "",
            "award_id_uri": "COUNTY-AGG-01",
            "record_type_code": "1",
            "assistance_type_code": "10",
            "federal_action_obligation": "500000.00",
            "total_obligated_amount": "500000.00",
            "recipient_name": "MULTIPLE RECIPIENTS",
            "recipient_state_code": "IA",
            "recipient_zip_code": "",
        },
        # record_type_code=2: pure state-government / entity grant (FAIN only).
        {
            **base_usda,
            "assistance_transaction_unique_key": "USDA-ENT-1",
            "assistance_award_unique_key": "ASST_NON_254NY744W5003_012",
            "award_id_fain": "254NY744W5003",
            "record_type_code": "2",
            "assistance_type_code": "03",
            "federal_action_obligation": "5854980.00",
            "total_obligated_amount": "5854980.00",
            "recipient_uei": "STATEGOV0001",
            "recipient_name": "NYS DEPARTMENT OF HEALTH",
            "recipient_state_code": "NY",
            "recipient_zip_code": "122371234",
            "business_types_code": "A",
            "business_types_description": "STATE GOVERNMENT",
        },
        # record_type_code=3: individual recipient with planted PII + UEI.
        {
            **base_usda,
            "assistance_transaction_unique_key": "USDA-IND-1",
            "assistance_award_unique_key": "ASST_NON_0000740211230P6_012",
            "award_id_fain": "0000740211230P6",
            "record_type_code": "3",
            "assistance_type_code": "11",
            "federal_action_obligation": "-3072.06",
            "total_obligated_amount": "10000.00",
            "recipient_uei": "INDUEI000001",
            "recipient_name": "Planted Individual Farmer",
            "recipient_state_code": "MO",
            "recipient_zip_code": "652019876",
            "business_types_code": "P",
            "business_types_description": "INDIVIDUAL",
        },
        # Real USDA NRCS pattern: same non-aggregate award transitions between rt=3 (individual) and rt=2 (entity with UEI).
        {
            **base_usda,
            "assistance_transaction_unique_key": "USDA-MIX-NRCS-0",
            "assistance_award_unique_key": "ASST_NON_0000816424251ZR_012",
            "award_id_fain": "0000816424251ZR",
            "record_type_code": "3",
            "assistance_type_code": "11",
            "modification_number": "0000",
            "federal_action_obligation": "20000.00",
            "total_obligated_amount": "20000.95",
            "total_outlayed_amount_for_overall_award": "4000.00",
            "recipient_name": "REDACTED DUE TO PII",
            "recipient_state_code": "MO",
            "recipient_zip_code": "652011111",
            "business_types_code": "P",
            "business_types_description": "INDIVIDUAL",
        },
        {
            **base_usda,
            "assistance_transaction_unique_key": "USDA-MIX-NRCS-1",
            "assistance_award_unique_key": "ASST_NON_0000816424251ZR_012",
            "award_id_fain": "0000816424251ZR",
            "action_date": "2025-09-11",
            "record_type_code": "2",
            "assistance_type_code": "11",
            "modification_number": "0001",
            "federal_action_obligation": "-4836.00",
            "total_obligated_amount": "20000.95",
            "total_outlayed_amount_for_overall_award": "4000.00",
            "recipient_uei": "MIXEDUEI0001",
            "recipient_name": "PRAIRIE CREEK FARMS LLC",
            "recipient_state_code": "MO",
            "recipient_zip_code": "652012222",
            "business_types_code": "Q",
            "business_types_description": "FOR-PROFIT ORGANIZATION (OTHER THAN SMALL BUSINESS)",
        },
        # Planted negative control: Mod 1 mis-coded rt=2 with BLANK business_types + real human name/ZIP/UEI,
        # Mod 2 corrected to rt=3 -> sibling scrub MUST remove ALL unredacted PII from BOTH tables!
        {
            **base_usda,
            "assistance_transaction_unique_key": "USDA-MISCODED-1",
            "assistance_award_unique_key": "ASST_NON_MISCODED_012",
            "award_id_fain": "MISCODED-FAIN-1",
            "action_date": "2025-01-15",
            "record_type_code": "2",
            "assistance_type_code": "10",
            "modification_number": "0000",
            "federal_action_obligation": "12500.00",
            "total_obligated_amount": "15000.00",
            "recipient_uei": "HUMUEI000099",
            "recipient_name": "Evelyn Q. Homestead",
            "recipient_state_code": "MT",
            "recipient_zip_code": "590019999",
            "business_types_code": "",
            "business_types_description": "",
        },
        {
            **base_usda,
            "assistance_transaction_unique_key": "USDA-MISCODED-2",
            "assistance_award_unique_key": "ASST_NON_MISCODED_012",
            "award_id_fain": "MISCODED-FAIN-1",
            "action_date": "2025-04-20",
            "record_type_code": "3",
            "assistance_type_code": "10",
            "modification_number": "0001",
            "federal_action_obligation": "2500.00",
            "total_obligated_amount": "15000.00",
            "recipient_uei": "",
            "recipient_name": "REDACTED DUE TO PII",
            "recipient_state_code": "MT",
            "recipient_zip_code": "590019999",
            "business_types_code": "P",
            "business_types_description": "INDIVIDUAL",
        },
        # Real USDA RD 10.427 pattern: mod 0511 mis-coded rt=2 with bt_code=P + planted PII, corrected to rt=3 on 0512.
        {
            **base_usda,
            "assistance_transaction_unique_key": "USDA-MIX-RD-0511",
            "assistance_award_unique_key": "ASST_NON_AMAS000000020084_012",
            "award_id_fain": "AMAS000000020084",
            "action_date": "2024-11-13",
            "record_type_code": "2",
            "assistance_type_code": "06",
            "modification_number": "0511",
            "federal_action_obligation": "2089.45",
            "total_obligated_amount": "81253.45",
            "recipient_name": "Planted Rental Tenant",
            "recipient_state_code": "MT",
            "recipient_zip_code": "590014321",
            "business_types_code": "P",
            "business_types_description": "INDIVIDUAL",
        },
        {
            **base_usda,
            "assistance_transaction_unique_key": "USDA-MIX-RD-0512",
            "assistance_award_unique_key": "ASST_NON_AMAS000000020084_012",
            "award_id_fain": "AMAS000000020084",
            "action_date": "2025-05-14",
            "record_type_code": "3",
            "assistance_type_code": "06",
            "modification_number": "0512",
            "federal_action_obligation": "79164.00",
            "total_obligated_amount": "81253.45",
            "recipient_name": "REDACTED DUE TO PII",
            "recipient_state_code": "MT",
            "recipient_zip_code": "590014321",
            "business_types_code": "P",
            "business_types_description": "INDIVIDUAL",
        },
    ]

    # Planted PII leak defense-in-depth check even if upstream allowlist widens.
    real_filter = upstream.pii_filtered_fields
    monkeypatch.setattr(
        upstream,
        "pii_filtered_fields",
        lambda fields: {
            **real_filter(fields),
            **{k: fields[k] for k in ("recipient_name", "recipient_address_line_1", "recipient_zip_code") if k in fields},
        },
    )

    body = archive(rows)
    sel = {**selection(body), "agency_id": 14, "agency_code": "012"}
    literal = read_transaction_archive(body, sha256=digest(body), award_family="assistance")
    tx_path, awards_path, *_ = build_tables(literal, tmp_path / "good", selection=sel)

    tx_by_key = {row["transaction_key"]: row for row in pq.read_table(tx_path).to_pylist()}
    aw_by_key = {row["award_key"]: row for row in pq.read_table(awards_path).to_pylist()}

    # Pure populations remain cleanly separated.
    assert aw_by_key["ASST_AGG_COUNTY01_012"]["record_type_code"] == "1"
    assert aw_by_key["ASST_AGG_COUNTY01_012"]["award_id_uri"] == "COUNTY-AGG-01"
    assert aw_by_key["ASST_AGG_COUNTY01_012"]["award_id_fain"] is None
    assert aw_by_key["ASST_NON_254NY744W5003_012"]["record_type_code"] == "2"
    assert aw_by_key["ASST_NON_254NY744W5003_012"]["recipient_zip"] == "122371234"
    assert aw_by_key["ASST_NON_254NY744W5003_012"]["recipient_uei"] == "STATEGOV0001"
    assert aw_by_key["ASST_NON_0000740211230P6_012"]["record_type_code"] == "3"
    assert aw_by_key["ASST_NON_0000740211230P6_012"]["recipient_zip"] is None
    assert aw_by_key["ASST_NON_0000740211230P6_012"]["recipient_uei"] is None

    # Mixed 2/3 awards preserve literal transaction codes, scrub unredacted siblings, and fail closed to rt=3 + NULL ZIP/UEI.
    assert tx_by_key["USDA-MIX-NRCS-0"]["record_type_code"] == "3"
    assert tx_by_key["USDA-MIX-NRCS-0"]["recipient_name"] == REDACTED_RECIPIENT_NAME
    assert tx_by_key["USDA-MIX-NRCS-0"]["recipient_zip"] is None
    assert tx_by_key["USDA-MIX-NRCS-0"]["recipient_uei"] is None
    assert tx_by_key["USDA-MIX-NRCS-1"]["record_type_code"] == "2"
    assert tx_by_key["USDA-MIX-NRCS-1"]["recipient_name"] == REDACTED_RECIPIENT_NAME
    assert tx_by_key["USDA-MIX-NRCS-1"]["recipient_zip"] is None
    assert tx_by_key["USDA-MIX-NRCS-1"]["recipient_uei"] is None
    assert tx_by_key["USDA-MIX-NRCS-1"]["raw_cells_json"] is None
    assert aw_by_key["ASST_NON_0000816424251ZR_012"]["record_type_code"] == "3"
    assert aw_by_key["ASST_NON_0000816424251ZR_012"]["recipient_zip"] is None
    assert aw_by_key["ASST_NON_0000816424251ZR_012"]["recipient_uei"] is None
    assert aw_by_key["ASST_NON_0000816424251ZR_012"]["selected_fy_obligations"] == Decimal("15164.00")

    # Mis-coded rt=2 sibling with blank business_types + real human name/ZIP/UEI is completely scrubbed in BOTH tables.
    miscoded_tx = tx_by_key["USDA-MISCODED-1"]
    assert miscoded_tx["record_type_code"] == "2"
    assert miscoded_tx["recipient_name"] == REDACTED_RECIPIENT_NAME
    assert miscoded_tx["recipient_zip"] is None
    assert miscoded_tx["recipient_uei"] is None
    assert miscoded_tx["raw_cells_json"] is None
    miscoded_aw = aw_by_key["ASST_NON_MISCODED_012"]
    assert miscoded_aw["record_type_code"] == "3"
    assert miscoded_aw["recipient_zip"] is None
    assert miscoded_aw["recipient_uei"] is None
    assert miscoded_aw["selected_fy_obligations"] == Decimal("15000.00")
    all_serialized = json.dumps([tx_by_key, aw_by_key], default=str)
    for forbidden in ("Evelyn Q. Homestead", "590019999", "HUMUEI000099", "INDUEI000001", "MIXEDUEI0001"):
        assert forbidden not in all_serialized

    # Sibling-scrubbed transactions Parquet preserves _TRANSACTIONS_LAYOUT omitted statistics.
    tx_meta = pq.read_metadata(tx_path)
    tx_schema_names = pq.read_schema(tx_path).names
    for omitted in ("raw_cells_json", "transaction_key", "award_key"):
        col_idx = tx_schema_names.index(omitted)
        assert not tx_meta.row_group(0).column(col_idx).is_stats_set

    # Planted PII never appears in public transactions or raw_cells_json.
    for key, planted_name, planted_zip in (
        ("USDA-IND-1", "Planted Individual Farmer", "652019876"),
        ("USDA-MIX-RD-0511", "Planted Rental Tenant", "590014321"),
    ):
        assert tx_by_key[key]["recipient_name"] == REDACTED_RECIPIENT_NAME
        assert tx_by_key[key]["recipient_zip"] is None
        assert tx_by_key[key]["recipient_uei"] is None
        assert planted_name not in tx_by_key[key]["raw_cells_json"]
        assert planted_zip not in tx_by_key[key]["raw_cells_json"]
        assert "742 Prairie Rd" not in tx_by_key[key]["raw_cells_json"]
    assert aw_by_key["ASST_NON_AMAS000000020084_012"]["record_type_code"] == "3"
    assert aw_by_key["ASST_NON_AMAS000000020084_012"]["recipient_zip"] is None
    assert aw_by_key["ASST_NON_AMAS000000020084_012"]["recipient_uei"] is None

    # Negative control: mixing aggregate rt=1 with non-aggregate rt=2 or rt=3 on one award_key MUST refuse.
    mixed_agg = [
        {**rows[0], "assistance_award_unique_key": "ASST_COLLISION_012"},
        {**rows[1], "assistance_award_unique_key": "ASST_COLLISION_012"},
    ]
    bad_body = archive(mixed_agg)
    bad_sel = {**selection(bad_body), "agency_id": 14, "agency_code": "012"}
    bad_literal = read_transaction_archive(bad_body, sha256=digest(bad_body), award_family="assistance")
    with pytest.raises(ValueError, match="disagree"):
        build_tables(bad_literal, tmp_path / "mixed-agg", selection=bad_sel)
    assert not list((tmp_path / "mixed-agg").rglob("*.parquet"))

    # Negative control: 'D' delete indicator refuses in full snapshots per USAspending spec.
    deleted_body = archive([{**rows[1], "correction_delete_indicator_code": "D"}])
    del_sel = {**selection(deleted_body), "agency_id": 14, "agency_code": "012"}
    del_literal = read_transaction_archive(deleted_body, sha256=digest(deleted_body), award_family="assistance")
    with pytest.raises(ValueError, match="deleted"):
        build_tables(del_literal, tmp_path / "deleted", selection=del_sel)
    assert not list((tmp_path / "deleted").rglob("*.parquet"))


def test_multi_agency_preservation_adds_usda_012_without_dropping_seven_live_agencies(tmp_path):
    """Adding USDA 012 composes onto all 7 existing live agencies and refuses silent agency drops."""
    from spicy_regs.pipelines.usaspending_awards import (
        FAMILY,
        merge_selections,
        require_preserved_agencies,
    )

    live_seven = (
        ("015", 20, "Department of Justice"),
        ("020", 29, "Department of the Treasury"),
        ("036", 36, "Department of Veterans Affairs"),
        ("068", 68, "Environmental Protection Agency"),
        ("070", 70, "Department of Homeland Security"),
        ("089", 89, "Department of Energy"),
        ("513", 120, "Denali Commission"),
    )
    raw = tmp_path / "raw"
    evidence = CaptureEvidence(tmp_path / "acquire", FAMILY, archive_root=raw)
    base_selections = []
    for code, aid, name in live_seven:
        row = {
            **ROW,
            "assistance_transaction_unique_key": f"TX-{code}-1",
            "assistance_award_unique_key": f"AWD-{code}-1",
            "award_id_fain": f"FAIN-{code}-1",
            "awarding_agency_code": code,
            "funding_agency_code": code,
        }
        base_selections.append(_retain_agency(evidence, [row], "assistance", 2025, code, agency_id=aid, agency_name=name))

    usda_row = {
        **ROW,
        "assistance_transaction_unique_key": "TX-012-1",
        "assistance_award_unique_key": "AWD-012-1",
        "award_id_fain": "FAIN-012-1",
        "awarding_agency_code": "012",
        "funding_agency_code": "012",
        "recipient_name": "STATE AGRICULTURE BOARD",
    }
    usda_sel = _retain_agency(
        evidence,
        [usda_row],
        "assistance",
        2025,
        "012",
        agency_id=14,
        agency_name="Department of Agriculture",
    )
    usda_updated = _retain_agency(
        evidence,
        [{**usda_row, "federal_action_obligation": "250.00", "total_obligated_amount": "250.00"}],
        "assistance",
        2025,
        "012",
        agency_id=14,
        agency_name="Department of Agriculture",
    )
    evidence.finish()

    # Merging USDA 012 onto the 7 live agencies preserves all 8 agencies and is idempotent.
    merged = merge_selections(base_selections, [usda_sel])
    assert len(merged) == 8
    assert merge_selections(merged, [usda_sel]) == merged
    with pytest.raises(ValueError, match="replace_existing"):
        merge_selections(merged, [usda_updated])
    with pytest.raises(ValueError, match="replace_existing"):
        merge_selections(merged, [{**usda_sel, "agency_id": 999}])
    replaced = merge_selections(merged, [usda_updated], replace_existing=True)
    assert len(replaced) == 8

    # require_preserved_agencies normalizes 'ALL' via is_all_agency and rejects blank/non-string entries fail-closed.
    from typing import Any, cast

    all_sel = {**usda_sel, "agency_id": "all", "agency_code": "all"}
    require_preserved_agencies([all_sel], [" ALL "])
    for invalid in ("", "   ", 123):
        with pytest.raises(ValueError, match="non-empty strings"):
            require_preserved_agencies(merged, cast(Any, [invalid]))

    # Building USDA-only while preserving the 7 live agencies MUST fail closed.
    preserved_codes = tuple(code for code, _, _ in live_seven)
    with pytest.raises(ValueError, match="drops preserved awarding agencies"):
        build([usda_sel], tmp_path / "dropped-seven", archive_root=raw, preserve_agencies=preserved_codes)
    assert not (tmp_path / "dropped-seven" / "generation").exists()

    # Building the merged 8-agency cohort preserves all 7 live agencies + USDA 012 with hash_only receipts.
    require_preserved_agencies(merged, preserved_codes)
    artifact, ev_dir = build(
        merged,
        tmp_path / "eight-agencies",
        archive_root=raw,
        preserve_agencies=preserved_codes,
    )
    root = tmp_path / "eight-agencies/generation"
    verify_generation(root, expected_pin=artifact.pin, verify_pages=True)
    expected_codes = set(preserved_codes) | {"012"}
    for table_name in ("usaspending_transactions", "usaspending_awards", "usaspending_archive_members"):
        codes = {
            r["awarding_agency_code"]
            for r in pq.ParquetFile(root / table_name / "fiscal_year=2025/part-000000.parquet").read().to_pylist()
        }
        assert codes == expected_codes
    events = [json.loads(line) for line in (ev_dir / "journal.jsonl").read_text().splitlines()]
    retained = [e for e in events if e["event"] == "retained-file"]
    assert len(retained) == 8
    assert all(e["evidence_policy"] == "hash_only" and e["body_retained"] is False for e in retained)


def test_build_streams_over_eight_mib_with_hash_only_and_enforces_disk_headroom(tmp_path):
    """Full capture+build streams >8 MiB ZIP under policy=hash_only and enforces the 60 GiB disk headroom guard."""
    from collections import namedtuple

    from spicy_regs.pipelines.usaspending_awards import FAMILY, MIN_BUILD_FREE_BYTES

    Usage = namedtuple("Usage", ["total", "used", "free"])
    buf = io.BytesIO()
    row_count = 30_000
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_STORED) as zf, zf.open("usda.csv", "w") as member:
        with io.TextIOWrapper(member, encoding="utf-8", newline="") as text:
            writer = csv.DictWriter(text, fieldnames=list(ROW) + ["padding"])
            writer.writeheader()
            for idx in range(row_count):
                writer.writerow(
                    {
                        **ROW,
                        "assistance_transaction_unique_key": f"U-{idx}",
                        "assistance_award_unique_key": f"A-{idx % 100}",
                        "award_id_fain": f"FAIN-{idx % 100}",
                        "awarding_agency_code": "012",
                        "funding_agency_code": "012",
                        "padding": "p" * 200,
                    }
                )
    large_zip = buf.getvalue()
    assert len(large_zip) > 8 * 1024**2

    offer = {**_offer("assistance", 2025, "012"), "agency_name": "Department of Agriculture"}

    def handler(request):
        if request.method == "POST":
            return _json_response({"monthly_files": [offer]})
        return httpx.Response(200, stream=httpx.ByteStream(large_zip))

    raw = tmp_path / "raw"
    evidence = CaptureEvidence(tmp_path / "acquire", FAMILY, archive_root=raw)

    # capture() enforces free disk headroom on archive_root before downloading (explicit or live transport=None).
    with pytest.raises(ValueError, match="Insufficient free disk headroom"):
        capture(
            evidence,
            agency_id=14,
            agency_code="012",
            fiscal_year=2025,
            award_family="assistance",
            file_name=offer["file_name"],
            transport=httpx.MockTransport(handler),
            min_free_bytes=MIN_BUILD_FREE_BYTES,
            disk_usage=lambda _: Usage(100 * 1024**3, 50 * 1024**3, 50 * 1024**3),
        )
    with pytest.raises(ValueError, match="Insufficient free disk headroom"):
        capture(
            evidence,
            agency_id=14,
            agency_code="012",
            fiscal_year=2025,
            award_family="assistance",
            file_name=offer["file_name"],
            transport=None,
            disk_usage=lambda _: Usage(100 * 1024**3, 50 * 1024**3, 50 * 1024**3),
        )

    selected = capture(
        evidence,
        agency_id=14,
        agency_code="012",
        fiscal_year=2025,
        award_family="assistance",
        file_name=offer["file_name"],
        transport=httpx.MockTransport(handler),
        min_free_bytes=MIN_BUILD_FREE_BYTES,
        disk_usage=lambda _: Usage(200 * 1024**3, 100 * 1024**3, 100 * 1024**3),
    )
    evidence.finish()

    # Fail closed before touching generation if free disk is below 60 GiB.
    with pytest.raises(ValueError, match="Insufficient free disk headroom"):
        build(
            [selected],
            tmp_path / "low-disk",
            archive_root=raw,
            min_free_bytes=MIN_BUILD_FREE_BYTES,
            disk_usage=lambda _: Usage(100 * 1024**3, 50 * 1024**3, 50 * 1024**3),
        )
    assert not (tmp_path / "low-disk" / "generation").exists()

    # Succeed with >= 60 GiB free and verify hash_only evidence receipt (no >8 MiB blob duplicated in evidence).
    artifact, ev_dir = build(
        [selected],
        tmp_path / "large-ok",
        archive_root=raw,
        min_free_bytes=MIN_BUILD_FREE_BYTES,
        disk_usage=lambda _: Usage(200 * 1024**3, 100 * 1024**3, 100 * 1024**3),
    )
    verify_generation(tmp_path / "large-ok/generation", expected_pin=artifact.pin, verify_pages=True)
    events = [json.loads(line) for line in (ev_dir / "journal.jsonl").read_text().splitlines()]
    (retained,) = [e for e in events if e["event"] == "retained-file"]
    assert retained["evidence_policy"] == "hash_only"
    assert retained["body_retained"] is False
    assert "blob_member" not in retained
    assert retained["byte_size"] == len(large_zip)
    assert retained["sha256"] == digest(large_zip)
    large_hex = digest(large_zip).removeprefix("sha256:")
    blob_files = [p for p in (ev_dir / "blobs").rglob("*") if p.is_file()] if (ev_dir / "blobs").exists() else []
    assert all(p.name != large_hex for p in blob_files)
    members_manifest = json.loads((ev_dir / "members.json").read_text())
    assert all(m["sha256"] != digest(large_zip) for m in members_manifest["members"])


def test_summarize_rejects_disallowed_record_type_code_mixes(tmp_path):
    """Isolated _summarize() negative controls with matching IDs/totals reject ('1','2'), (None,'2'), ('2','4'), and non-assistance mixes."""
    from datetime import date

    import pyarrow as pa

    from spicy_regs.transforms.build_usaspending_awards import SCHEMAS, TRANSACTIONS, _summarize

    base_row = {
        "archive_sha256": "sha256:" + "a" * 64,
        "archive_url": URL,
        "archive_version": "2026-12-06",
        "award_family": "assistance",
        "fiscal_year": 2025,
        "awarding_agency_code": "012",
        "transaction_key": "T1",
        "award_key": "AWD-1",
        "action_date": date(2025, 5, 1),
        "federal_action_obligation": Decimal("100.00"),
        "publisher_overall_award_obligated_amount": Decimal("200.00"),
        "publisher_overall_award_outlayed_amount": Decimal("50.00"),
        "award_id_piid": None,
        "award_id_fain": "FAIN-SAME",
        "award_id_uri": None,
        "record_type_code": "2",
        "recipient_uei": "UEI000000001",
        "funding_agency_code": "012",
        "naics_code": None,
        "recipient_zip": "12345",
        "place_of_performance_cd": "IA-01",
        "recipient_name": "EXAMPLE ORG",
        "recipient_state_code": "IA",
        "place_of_performance_state_name": "IOWA",
        "award_type_code": "04",
        "modification_number": "0",
        "last_modified_date": "2025-05-01",
        "correction_delete_indicator_code": None,
        "source_member": "records.csv",
        "source_member_sha256": "sha256:" + "b" * 64,
        "record_number": 1,
        "line_start": 2,
        "line_end": 2,
        "raw_cells_json": "{}",
        "transaction_number": "1",
    }

    for idx, (family, rt_a, rt_b) in enumerate(
        (
            ("assistance", "1", "2"),
            ("assistance", None, "2"),
            ("assistance", "2", "4"),
            ("contracts", "2", "3"),
        )
    ):
        case_dir = tmp_path / f"case-{idx}"
        case_dir.mkdir()
        tx_path = case_dir / "tx.parquet"
        aw_path = case_dir / "aw.parquet"
        rows = [
            {**base_row, "award_family": family, "transaction_key": "T1", "record_type_code": rt_a},
            {**base_row, "award_family": family, "transaction_key": "T2", "record_type_code": rt_b, "record_number": 2},
        ]
        pq.write_table(pa.Table.from_pylist(rows, schema=SCHEMAS[TRANSACTIONS]), tx_path)
        with pytest.raises(ValueError, match="disagree"):
            _summarize(tx_path, aw_path)
        assert not aw_path.exists()


def test_cli_base_selection_composes_without_dropping_agencies(tmp_path, monkeypatch):
    """CLI exercises --base-selection, --preserve-agency, --replace-existing, --discover conflicts, and --min-free-bytes."""
    import shutil
    import sys
    from collections import namedtuple

    from spicy_regs.pipelines import usaspending_awards as pipeline

    Usage = namedtuple("Usage", ["total", "used", "free"])
    raw = tmp_path / "raw"
    evidence = CaptureEvidence(tmp_path / "acquire", pipeline.FAMILY, archive_root=raw)
    base_sel = _retain_agency(
        evidence,
        [{**ROW, "awarding_agency_code": "513", "funding_agency_code": "513"}],
        "assistance",
        2025,
        "513",
        agency_id=120,
        agency_name="Denali Commission",
    )
    usda_sel = _retain_agency(
        evidence,
        [
            {
                **ROW,
                "assistance_transaction_unique_key": "T-USDA",
                "assistance_award_unique_key": "A-USDA",
                "award_id_fain": "USDA-01",
                "awarding_agency_code": "012",
                "funding_agency_code": "012",
            }
        ],
        "assistance",
        2025,
        "012",
        agency_id=14,
        agency_name="Department of Agriculture",
    )
    usda_updated = _retain_agency(
        evidence,
        [
            {
                **ROW,
                "assistance_transaction_unique_key": "T-USDA",
                "assistance_award_unique_key": "A-USDA",
                "award_id_fain": "USDA-01",
                "awarding_agency_code": "012",
                "funding_agency_code": "012",
                "federal_action_obligation": "300.00",
                "total_obligated_amount": "300.00",
            }
        ],
        "assistance",
        2025,
        "012",
        agency_id=14,
        agency_name="Department of Agriculture",
    )
    evidence.finish()

    base_path = tmp_path / "base.json"
    add_path = tmp_path / "usda.json"
    updated_path = tmp_path / "usda-updated.json"
    merged_path = tmp_path / "merged.json"
    base_path.write_text(json.dumps([base_sel]))
    add_path.write_text(json.dumps([usda_sel]))
    updated_path.write_text(json.dumps([usda_updated]))
    merged_path.write_text(json.dumps([base_sel, usda_sel]))

    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(raw))

    # 1. --base-selection + --selection + --preserve-agency succeeds.
    out_dir = tmp_path / "cli-out"
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "usaspending_awards",
            "--base-selection",
            str(base_path),
            "--selection",
            str(add_path),
            "--preserve-agency",
            "513",
            "--min-free-bytes",
            "0",
            "--output",
            str(out_dir),
        ],
    )
    pipeline.main()
    codes = {
        r["awarding_agency_code"]
        for r in pq.ParquetFile(
            out_dir / "generation/usaspending_awards/fiscal_year=2025/part-000000.parquet"
        ).read().to_pylist()
    }
    assert codes == {"012", "513"}

    # 2. --preserve-agency fails closed when an agency is omitted.
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "usaspending_awards",
            "--selection",
            str(add_path),
            "--preserve-agency",
            "513",
            "--min-free-bytes",
            "0",
            "--output",
            str(tmp_path / "cli-drop"),
        ],
    )
    with pytest.raises(ValueError, match="drops preserved awarding agencies"):
        pipeline.main()
    assert not (tmp_path / "cli-drop" / "generation").exists()

    # 3. Replacing an existing cohort in --base-selection refuses without --replace-existing, succeeds with it.
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "usaspending_awards",
            "--base-selection",
            str(merged_path),
            "--selection",
            str(updated_path),
            "--min-free-bytes",
            "0",
            "--output",
            str(tmp_path / "cli-noreplace"),
        ],
    )
    with pytest.raises(ValueError, match="replace_existing"):
        pipeline.main()

    out_replaced = tmp_path / "cli-replaced"
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "usaspending_awards",
            "--base-selection",
            str(merged_path),
            "--selection",
            str(updated_path),
            "--replace-existing",
            "--min-free-bytes",
            "0",
            "--output",
            str(out_replaced),
        ],
    )
    pipeline.main()
    replaced_awards = {
        r["awarding_agency_code"]: r["selected_fy_obligations"]
        for r in pq.ParquetFile(
            out_replaced / "generation/usaspending_awards/fiscal_year=2025/part-000000.parquet"
        ).read().to_pylist()
    }
    assert replaced_awards == {"012": Decimal("300.00"), "513": Decimal("100.01")}

    # 4. Invalid CLI flag combinations exit with parser error.
    for bad_argv in (
        ["usaspending_awards", "--selection", str(add_path), "--replace-existing", "--output", str(tmp_path / "bad1")],
        ["usaspending_awards", "--discover", "--base-selection", str(base_path), "--output", str(tmp_path / "bad2")],
    ):
        monkeypatch.setattr(sys, "argv", bad_argv)
        with pytest.raises(SystemExit):
            pipeline.main()

    # 5. --min-free-bytes fails closed when disk_usage reports insufficient headroom.
    monkeypatch.setattr(shutil, "disk_usage", lambda _: Usage(100 * 1024**3, 80 * 1024**3, 20 * 1024**3))
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "usaspending_awards",
            "--selection",
            str(add_path),
            "--min-free-bytes",
            str(pipeline.MIN_BUILD_FREE_BYTES),
            "--output",
            str(tmp_path / "cli-low-disk"),
        ],
    )
    with pytest.raises(ValueError, match="Insufficient free disk headroom"):
        pipeline.main()
    assert not (tmp_path / "cli-low-disk" / "generation").exists()
