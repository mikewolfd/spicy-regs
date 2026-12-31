"""Quarterly selection uses native identity and report meaning, never latest posting alone."""

from datetime import datetime, UTC
import json
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs.transforms import build_lobbying_quarterly_profiles as m


def filing(id="original", **changes):
    return dict.fromkeys(m.FIELDS) | dict(
        filing_uuid=id, filing_type="Q1", filing_year=2025, filing_period="first_quarter",
        dt_posted=datetime(2025, 4, 20, tzinfo=UTC), registrant_id="10", client_id="20",
        registrant_name="Same name", client_name="Same client name", income="9000.00",
        url="https://lda.gov/filings/public/filing/" + id + "/print/",
    ) | changes


def selection(**changes):
    return dict(filing_year=2025, periods=["first_quarter"], cutoff="2026-11-13T00:00:00+00:00",
                registrant_ids=[], source_table_generation="sha256:" + "a" * 64,
                source_table_sha256="sha256:" + "b" * 64) | changes


def amended(**changes):
    return filing("amendment", **(dict(filing_type="1A", income="10000.00",
                  dt_posted=datetime(2026, 6, 19, tzinfo=UTC)) | changes))


def test_late_amendment_restatement_and_cutoff():
    old, new = filing(), amended()
    row = m.profile([old, new], selection())
    assert (row["income"], row["income_amendment_change"]) == ("10000.00", "1000.00")
    assert row["selection_reason"] == "unique_amendment_restatement"
    assert json.loads(row["witnesses_json"])[0]["income"] == "9000.00"
    earlier = m.profile([old, new], selection(cutoff="2025-12-31T00:00:00+00:00"))
    assert earlier["selected_filing_uuid"] == "original"
    assert json.loads(earlier["excluded_filing_uuids_json"]) == ["amendment"]
    assert earlier["income_amendment_change"] is None


@pytest.mark.parametrize("rows,reason", [
    ([filing(), amended(), filing("another", filing_type="1A", dt_posted=datetime(2026, 8, 1, tzinfo=UTC))], "competing_amendments_no_predecessor_link"),
    ([amended()], "missing_original"),
    ([filing(), filing("second", dt_posted=datetime(2026, 1, 1, tzinfo=UTC))], "competing_originals"),
    ([filing(), amended(dt_posted=datetime(2025, 4, 20, tzinfo=UTC))], "amendment_order_unresolved"),
    ([filing(dt_posted=datetime(1905, 1, 1, tzinfo=UTC))], "unresolved_posting_time"),
    ([filing(client_id=None)], "missing_native_identity"),
])
def test_unresolved_competitors_do_not_pick_latest(rows, reason):
    result = m.profile(rows, selection())
    assert result["selection_reason"] == reason
    assert result["selection_status"] == "unresolved"
    assert result["income"] is None and result["selected_filing_uuid"] is None
    assert len(json.loads(result["witnesses_json"])) == len(rows)


def test_termination_and_no_activity_do_not_erase_amount():
    original = filing(filing_type="1T", termination_date="2025-03-31")
    restated = amended(filing_type="1@Y", termination_date="2025-03-31")
    result = m.profile([original, restated], selection())
    assert result["selected_filing_type"] == "1@Y"
    assert result["income"] is None and result["termination_date"] == "2025-03-31"
    assert result["income_status"] == "no_activity_with_amount"
    assert result["income_amendment_change"] is None
    assert json.loads(result["witnesses_json"])[1]["income"] == "10000.00"
    assert m.profile([original], selection())["income"] == "9000.00"


@pytest.mark.parametrize("value,status", [(None, "active_threshold_or_missing"), ("", "source_empty"), ("0.00", "below_threshold_or_zero_unresolved"),
    ("4999", "below_threshold"), ("-1", "invalid_amount"), ("NaN", "invalid_amount"), (12.5, "unsupported_number")])
def test_amount_missing_threshold_and_invalid_states(value, status):
    result = m.profile([filing(income=value)], selection())
    assert result["income"] is None and result["income_status"] == status
    assert json.loads(result["witnesses_json"])[0]["income"] == value


def test_blank_active_returns_are_distinct_from_missing_measures_and_no_activity():
    assert m.profile([filing()], selection())["expenses_status"] == "source_null"
    blank = m.profile([filing(income=None, filing_type="Q1Y")], selection())
    assert blank["income_status"] == blank["expenses_status"] == "source_null"
    active = m.profile([filing(income=None)], selection())
    assert active["income_status"] == active["expenses_status"] == "active_threshold_or_missing"
    assert active["income"] is active["expenses"] is None


def test_restatement_does_not_compute_a_change_against_an_outlier():
    result = m.profile([filing(income="990000000"), amended()], selection())
    assert result["income"] == "10000.00"
    assert result["original_income"] is result["income_amendment_change"] is None
    assert json.loads(result["witnesses_json"])[0]["income"] == "990000000"


def test_expense_method_and_dual_measure_qualifications():
    for method in ["A", "a", "B", "c", None, ""]:
        result = m.profile([filing(income=None, expenses="100000000.00", expenses_method=method)], selection())
        assert result["expenses_method"] == method
        assert (result["expenses"] is not None) == (method not in [None, ""])
    both = m.profile([filing(expenses="10000.00", expenses_method="A")], selection())
    assert both["income"] is None and both["expenses"] is None
    assert both["income_status"] == "both_measures_reported_unresolved"


@pytest.mark.parametrize("fail", [False, True])
def test_spill_directory_is_private_and_cleaned_after_each_build(tmp_path, monkeypatch, fail):
    source = tmp_path / "source.parquet"
    pq.write_table(pa.Table.from_pylist([filing()]), source)
    selected = selection(source_table_sha256=m.digest_file(source))
    other = tmp_path / ".quarterly-spill-other"
    other.mkdir()
    write = m.write_rows

    def observe_spill(*args, **kwargs):
        spill, = set(tmp_path.glob(".quarterly-spill-*")) - {other}
        (spill / "temporary").touch()
        if fail:
            raise OSError("interrupted writer")
        return write(*args, **kwargs)

    monkeypatch.setattr(m, "write_rows", observe_spill)
    if fail:
        with pytest.raises(OSError, match="interrupted writer"):
            m.build_profiles(selected, source, tmp_path / m.OUTPUT)
    else:
        assert m.build_profiles(selected, source, tmp_path / m.OUTPUT)["profiles"] == 1
    assert list(tmp_path.glob(".quarterly-spill*")) == [other]


def test_native_ids_quarter_types_schema_and_input_integrity(tmp_path):
    source, output = tmp_path / "source.parquet", tmp_path / m.OUTPUT
    rows = [filing(), amended(), filing("registration", filing_type="RA", income="999999.00"),
            filing("other-firm", registrant_id="11", client_id="21", income="50000.00")]
    pq.write_table(pa.Table.from_pylist(rows), source)
    selected = selection(source_table_sha256=m.digest_file(source))
    summary = m.build_profiles(selected, source, output)
    assert summary["filings"] == 3 and summary["profiles"] == 2
    actual = pq.read_table(output).to_pylist()
    assert [row["income"] for row in actual] == ["10000.00", "50000.00"]
    assert all(row["coverage_status"] == "incomplete_retained_population" for row in actual)
    prior = output.read_bytes()
    with pytest.raises(ValueError, match="SHA-256"):
        m.build_profiles(selected | {"source_table_sha256": "sha256:" + "0" * 64}, source, output)
    assert output.read_bytes() == prior
    with pytest.raises(ValueError, match="empty"):
        m.build_profiles(selected | {"registrant_ids": ["99"]}, source, output)
    assert output.read_bytes() == prior
    pq.write_table(pa.Table.from_pylist([filing(), filing()]), source)
    with pytest.raises(ValueError, match="repeats"):
        m.build_profiles(selected | {"source_table_sha256": m.digest_file(source)}, source, output)
    assert output.read_bytes() == prior


@pytest.mark.parametrize("unknown_type", [None, "", "UNKNOWN"])
def test_build_retains_unknown_type_competitors_and_excludes_only_explicit_registrations(tmp_path, unknown_type):
    source, output = tmp_path / "source.parquet", tmp_path / m.OUTPUT
    rows = [filing(), filing("unknown-type", filing_type=unknown_type, income="12000.125000",
                            dt_posted=datetime(2025, 5, 20, tzinfo=UTC)),
            filing("registration", filing_type="RR"), filing("registration-amendment", filing_type="RA")]
    pq.write_table(pa.Table.from_pylist(rows), source)

    summary = m.build_profiles(selection(source_table_sha256=m.digest_file(source)), source, output)
    (result,) = pq.read_table(output).to_pylist()

    assert summary == {"filings": 2, "profiles": 1, "unsupported_quarterly_type": 1}
    assert result["filing_count"] == 2
    assert result["selection_status"] == "unresolved"
    assert result["selection_reason"] == "unsupported_quarterly_type"
    assert result["selected_filing_uuid"] is None
    assert result["income"] is None and result["expenses"] is None
    witnesses = {row["filing_uuid"]: row for row in json.loads(result["witnesses_json"])}
    assert set(witnesses) == {"original", "unknown-type"}
    assert witnesses["original"]["income"] == "9000.00"
    assert witnesses["unknown-type"]["filing_type"] == unknown_type
    assert witnesses["unknown-type"]["income"] == "12000.125000"

    # The same observed competitor stays visible before its posting cutoff,
    # while only the eligible original determines that earlier comparison.
    earlier_output = tmp_path / "before-competitor.parquet"
    m.build_profiles(selection(source_table_sha256=m.digest_file(source), cutoff="2025-04-30T00:00:00+00:00"),
                     source, earlier_output)
    (earlier,) = pq.read_table(earlier_output).to_pylist()
    assert earlier["selection_status"] == "selected" and earlier["income"] == "9000.00"
    assert earlier["filing_count"] == 2
    assert json.loads(earlier["excluded_filing_uuids_json"]) == ["unknown-type"]


def test_native_missing_type_competitor_remains_unresolved_in_ordinary_mcp(tmp_path, monkeypatch):
    from spicy_regs import mcp_server
    from spicy_regs.transforms.build_lobbying_filings import map_subject, SUBJECT_SCHEMAS
    from tests.test_mcp_query_results import call
    from tests.test_mcp_server import _records
    from starlette.testclient import TestClient

    source = tmp_path / "source.parquet"
    raw = [filing(), filing("unknown-type", filing_type=None, income="12000.125000")]
    native = [map_subject("lobbying_filings", row | {"lobbying_activities_json": "null", "government_entities_json": "null"})
              for row in raw]
    pq.write_table(pa.Table.from_pylist(native, schema=SUBJECT_SCHEMAS["lobbying_filings"]), source)
    output_dir = tmp_path / "consumer"
    output_dir.mkdir()
    m.build_profiles(selection(source_table_sha256=m.digest_file(source)), source, output_dir / m.OUTPUT)

    monkeypatch.setattr(mcp_server, "DATA_DIR", output_dir)
    with mcp_server._build_connection() as con:
        monkeypatch.setattr(mcp_server, "_get_connection", lambda: con)
        with TestClient(mcp_server.build_app()) as client:
            result = call(client, "query_sql", {"sql": (
                "SELECT filing_count, selection_status, selection_reason, income, expenses, witnesses_json "
                "FROM lobbying_quarterly_profiles"
            )})
            assert result["isError"] is False
            (record,) = _records(result["structuredContent"])
            assert (record["filing_count"], record["selection_status"], record["selection_reason"]) == (
                2, "unresolved", "unsupported_quarterly_type")
            assert record["income"] is None and record["expenses"] is None
            witnesses = {row["filing_uuid"]: row for row in json.loads(record["witnesses_json"])}
            assert witnesses["unknown-type"]["filing_type"] is None
            assert witnesses["unknown-type"]["income"] == "12000.125000"
            assert call(client, "query_sql", {"sql": "DELETE FROM lobbying_quarterly_profiles"})["isError"] is True
            recovered = call(client, "query_sql", {"sql": "SELECT sum(filing_count) AS retained_filings FROM lobbying_quarterly_profiles"})
            assert _records(recovered["structuredContent"]) == [{"retained_filings": 2}]


def test_reject_missing_source_fields_and_undeclared_scope(tmp_path):
    path = tmp_path / "old.parquet"
    pq.write_table(pa.Table.from_pylist([{"filing_uuid": "a"}]), path)
    with pytest.raises(ValueError, match="source columns"):
        m.build_profiles(selection(source_table_sha256=m.digest_file(path)), path, tmp_path / m.OUTPUT)
    with pytest.raises(ValueError, match="timezone"):
        m.validate_selection(selection(cutoff="2026-11-13"))
    with pytest.raises(ValueError, match="2008"):
        m.validate_selection(selection(filing_year=2007))


def test_quarter_four_and_method_changes_remain_distinct():
    q4 = m.profile([filing(filing_period="fourth_quarter", filing_type="Q4", dt_posted=datetime(2026, 1, 20, tzinfo=UTC))],
                   selection(periods=["fourth_quarter"]))
    assert str(q4["period_start"]) == "2025-10-01" and str(q4["period_end"]) == "2025-12-31"
    old = filing(income=None, expenses="10000.00", expenses_method="a")
    new = amended(income=None, expenses="20000.00", expenses_method="B")
    result = m.profile([old, new], selection())
    assert result["expenses"] == "20000.00" and result["expenses_amendment_change"] is None


def test_amendment_difference_keeps_full_native_decimal_precision():
    before = "99999999999999999999999999999999.999999"
    after = "99999999999999999999999999999998.999998"
    result = m.profile([filing(income=before), amended(income=after)], selection())
    assert m.reported_change(after, before) == "-1.000001"
    assert result["income"] is result["original_income"] is result["income_amendment_change"] is None
    assert result["income_status"] == "unverified_outlier"
    assert [r["income"] for r in json.loads(result["witnesses_json"])] == [before, after]


def test_generation_binding_publication_and_ordinary_mcp(tmp_path, monkeypatch):
    from spicy_regs import mcp_server
    from spicy_regs.contract_types import described_schema
    from spicy_regs.generations import build_generation, verify_generation
    from spicy_regs.pipelines import lobbying_quarterly_profiles as pipeline
    from spicy_regs.sources import publication
    from spicy_regs.transforms.build_lobbying_filings import map_subject, SUBJECT_SCHEMAS
    from tests.generation_fakes import Store
    from tests.test_mcp_query_results import call
    from tests.test_mcp_server import _records
    from starlette.testclient import TestClient

    source = tmp_path / "lobbying_filings.parquet"
    schema = SUBJECT_SCHEMAS["lobbying_filings"]
    native = [map_subject("lobbying_filings", row | {"lobbying_activities_json": "null", "government_entities_json": "null"})
              for row in [filing(), amended()]]
    pq.write_table(pa.Table.from_pylist(native, schema=schema), source)
    root = build_generation(tmp_path / "source-generation", family="lobbying-filings", files=(source,),
                            expected_keys=(source.name,), schemas={"lobbying_filings": described_schema(schema)})
    source = tmp_path / "source-generation" / source.name
    selected = selection(source_table_generation=root.pin.artifact_digest, source_table_sha256=m.digest_file(source))
    artifact, evidence, summary = pipeline.build(selected, source, tmp_path / "profiles")
    assert summary["profiles"] == 1
    assert verify_generation(tmp_path / "profiles/generation").pin == artifact.pin
    # Exercise the existing publisher against a bounded private store; no external writes.
    store = Store()
    published = publication.publish_generation(tmp_path / "profiles/generation", client=store, bucket="fixture",
        prior_index=publication.empty_index(), evidence_directories=(evidence,))
    assert published["families"][pipeline.FAMILY]["artifactDigest"] == artifact.pin.artifact_digest
    monkeypatch.setattr(mcp_server, "DATA_DIR", tmp_path / "profiles/generation")
    with mcp_server._build_connection() as con:
        monkeypatch.setattr(mcp_server, "_get_connection", lambda: con)
        with TestClient(mcp_server.build_app()) as client:
            result = call(client, "query_sql", {"sql": "SELECT income, income_amendment_change FROM lobbying_quarterly_profiles"})
            assert result["isError"] is False
            assert _records(result["structuredContent"]) == [{"income": "10000.000000", "income_amendment_change": "1000.000000"}]
            assert call(client, "query_sql", {"sql": "DELETE FROM lobbying_quarterly_profiles"})["isError"] is True
    with pytest.raises(ValueError, match="source generation"):
        pipeline.build(selected | {"source_table_generation": "sha256:" + "0" * 64}, source, tmp_path / "wrong-source")


def test_refresh_published_skips_unchanged_and_publishes_with_fresh_index(tmp_path):
    from pathlib import Path
    import yaml

    from spicy_regs.contract_types import described_schema
    from spicy_regs.generations import build_generation
    from spicy_regs.pipelines import lobbying_quarterly_profiles as pipeline
    from spicy_regs.sources import publication
    from spicy_regs.transforms.build_lobbying_filings import SUBJECT_SCHEMAS, map_subject

    source_file = tmp_path / "lobbying_filings.parquet"
    schema = SUBJECT_SCHEMAS["lobbying_filings"]
    native = [map_subject("lobbying_filings", row | {"lobbying_activities_json": "null", "government_entities_json": "null"})
              for row in [filing(), amended()]]
    pq.write_table(pa.Table.from_pylist(native, schema=schema), source_file)
    root = build_generation(tmp_path / "src-gen", family="lobbying-filings", files=(source_file,),
                            expected_keys=(source_file.name,), schemas={"lobbying_filings": described_schema(schema)})
    src_sha = m.digest_file(tmp_path / "src-gen" / source_file.name)
    src_digest = root.pin.artifact_digest

    index = {
        "version": 2,
        "families": {
            "lobbying-filings": {
                "artifactDigest": src_digest,
                "prefix": "generations/lobbying-filings/abc",
                "tables": {"lobbying_filings.parquet": {"sha256": src_sha, "byteSize": source_file.stat().st_size, "rows": 2}},
            }
        },
    }

    # Unchanged live binding skips fetch and publish entirely.
    skipped = pipeline.refresh_published(
        tmp_path / "skip",
        public_url="https://data.example.dev",
        filing_year=2025,
        publish=True,
        load_index_fn=lambda _url: index,
        current_binding_fn=lambda _url, _idx: (src_digest, src_sha, 2025),
        fetch_member_fn=lambda *a, **kw: (_ for _ in ()).throw(AssertionError("should not fetch")),
        publish_generation_fn=lambda *a, **kw: (_ for _ in ()).throw(AssertionError("should not publish")),
    )
    assert skipped["status"] == "unchanged"

    # Changed binding downloads artifact.json + parquet, builds, re-reads index, and publishes.
    index_calls = []
    publish_calls = []

    def fake_fetch(_base, member, dest, label=None):
        name = Path(member.path).name
        dest.write_bytes((tmp_path / "src-gen" / name).read_bytes())
        return True

    def fake_publish(gen_dir, **kwargs):
        publish_calls.append((gen_dir, kwargs["prior_index"]))

    result = pipeline.refresh_published(
        tmp_path / "refresh",
        public_url="https://data.example.dev",
        filing_year=2025,
        cutoff="2026-11-13T00:00:00+00:00",
        publish=True,
        client=object(),
        bucket="fixture",
        load_index_fn=lambda url: (index_calls.append(url), index)[1],
        current_binding_fn=lambda _url, _idx: None,
        fetch_member_fn=fake_fetch,
        publish_generation_fn=fake_publish,
    )
    assert result["status"] == "published"
    assert len(index_calls) == 2  # re-read live index immediately before publish
    assert len(publish_calls) == 1
    assert publish_calls[0][1] is index  # preserve original CAS baseline, not fresh_index
    assert isinstance(publication.Member("x", None, None, None), tuple)

    # Planted negative control 1: lobbying-filings advanced mid-build -> refuse publish.
    stale_filings_index = {
        "version": 2,
        "families": {
            "lobbying-filings": {
                "artifactDigest": "sha256:" + "9" * 64,
                "prefix": "generations/lobbying-filings/xyz",
                "tables": {"lobbying_filings.parquet": {"sha256": src_sha, "byteSize": source_file.stat().st_size, "rows": 2}},
            }
        },
    }
    responses = iter([index, stale_filings_index])
    with pytest.raises(publication.PublicationError, match="lobbying-filings advanced mid-build"):
        pipeline.refresh_published(
            tmp_path / "drift-filings",
            public_url="https://data.example.dev",
            filing_year=2025,
            cutoff="2026-11-13T00:00:00+00:00",
            publish=True,
            client=object(),
            bucket="fixture",
            load_index_fn=lambda _url: next(responses),
            current_binding_fn=lambda _url, _idx: None,
            fetch_member_fn=fake_fetch,
            publish_generation_fn=lambda *a, **kw: (_ for _ in ()).throw(AssertionError("must not publish")),
        )

    # Planted negative control 2: lobbying-quarterly-profiles changed mid-build -> refuse publish.
    concurrent_profiles_index = {
        "version": 2,
        "families": {
            **index["families"],
            pipeline.FAMILY: {"artifactDigest": "sha256:" + "8" * 64},
        },
    }
    responses = iter([index, concurrent_profiles_index])
    with pytest.raises(publication.PublicationError, match="lobbying-quarterly-profiles changed mid-build"):
        pipeline.refresh_published(
            tmp_path / "drift-profiles",
            public_url="https://data.example.dev",
            filing_year=2025,
            cutoff="2026-11-13T00:00:00+00:00",
            publish=True,
            client=object(),
            bucket="fixture",
            load_index_fn=lambda _url: next(responses),
            current_binding_fn=lambda _url, _idx: None,
            fetch_member_fn=fake_fetch,
            publish_generation_fn=lambda *a, **kw: (_ for _ in ()).throw(AssertionError("must not publish")),
        )

    # Explicit cutoff or custom periods must bypass the unchanged short-circuit.
    for label, custom_cutoff, custom_periods in (
        ("custom-cutoff", "2026-11-13T00:00:00+00:00", None),
        ("custom-periods", None, ["first_quarter"]),
    ):
        custom = pipeline.refresh_published(
            tmp_path / label,
            public_url="https://data.example.dev",
            filing_year=2025,
            cutoff=custom_cutoff,
            periods=custom_periods,
            publish=False,
            load_index_fn=lambda _url: index,
            current_binding_fn=lambda _url, _idx: (src_digest, src_sha, 2025),
            fetch_member_fn=fake_fetch,
        )
        assert custom["status"] == "built"

    workflow = yaml.safe_load((Path(__file__).resolve().parents[1] / ".github/workflows/rollup-lobbying-filings.yml").read_text())
    assert workflow["concurrency"]["cancel-in-progress"] is False
    assert workflow["jobs"]["quarterly_profiles"]["needs"] == "run"
    assert workflow["jobs"]["sector_comparisons"]["needs"] == ["run", "quarterly_profiles"]
    assert workflow["jobs"]["sector_comparisons"]["with"]["command"] == "run-rollup-sector-comparisons"
    qp_run = workflow["jobs"]["quarterly_profiles"]["steps"][-1]["run"]
    assert "--filing-year all" in qp_run
    assert "--filing-year 2025 " not in qp_run


def test_multi_year_quarterly_profiles_and_year_selector_parsing(tmp_path):
    from pathlib import Path

    from spicy_regs.contract_types import described_schema
    from spicy_regs.generations import build_generation
    from spicy_regs.pipelines import lobbying_quarterly_profiles as pipeline
    from spicy_regs.transforms.build_lobbying_filings import SUBJECT_SCHEMAS, map_subject

    assert pipeline._parse_filing_years(2025) == (2025,)
    assert pipeline._parse_filing_years("2025,2026") == (2025, 2026)
    assert pipeline._parse_filing_years("2025-2026") == (2025, 2026)
    assert pipeline._parse_filing_years("2025-2025") == (2025,)
    assert pipeline._parse_filing_years("all") == "all"
    bad_specs: tuple[Any, ...] = ("2026-2025", "2007", "not-a-year", "", [], [2025, "2026"], [True, 2025])
    for bad in bad_specs:
        with pytest.raises(ValueError):
            pipeline._parse_filing_years(bad)

    source_file = tmp_path / "lobbying_filings.parquet"
    schema = SUBJECT_SCHEMAS["lobbying_filings"]
    rows = [
        filing("f-2025", filing_year=2025, dt_posted=datetime(2025, 4, 20, tzinfo=UTC), income="10000.00"),
        filing("f-2026", filing_year=2026, dt_posted=datetime(2026, 4, 20, tzinfo=UTC), income="20000.00"),
        filing("f-2024", filing_year=2024, dt_posted=datetime(2024, 4, 20, tzinfo=UTC), income="30000.00"),
    ]
    native = [
        map_subject("lobbying_filings", r | {"lobbying_activities_json": "null", "government_entities_json": "null"})
        for r in rows
    ]
    pq.write_table(pa.Table.from_pylist(native, schema=schema), source_file)
    root = build_generation(
        tmp_path / "src-gen",
        family="lobbying-filings",
        files=(source_file,),
        expected_keys=(source_file.name,),
        schemas={"lobbying_filings": described_schema(schema)},
    )
    src_sha = m.digest_file(tmp_path / "src-gen" / source_file.name)
    src_digest = root.pin.artifact_digest

    with pytest.raises(ValueError, match="one of filing_year or filing_years"):
        m.validate_selection(selection(filing_years=[2025, 2026]))
    with pytest.raises(ValueError, match="repeat"):
        m.validate_selection({k: v for k, v in selection().items() if k != "filing_year"} | {"filing_years": [2025, 2025]})

    out = tmp_path / "multi.parquet"
    multi_sel = {k: v for k, v in selection(source_table_sha256=src_sha).items() if k != "filing_year"} | {
        "filing_years": [2025, 2026]
    }
    summary = m.build_profiles(multi_sel, tmp_path / "src-gen" / source_file.name, out)
    assert summary["profiles"] == 2
    built = pq.read_table(out).to_pylist()
    assert [(r["filing_year"], r["income"]) for r in built] == [(2025, "10000.000000"), (2026, "20000.000000")]

    index = {
        "version": 2,
        "families": {
            "lobbying-filings": {
                "artifactDigest": src_digest,
                "prefix": "generations/lobbying-filings/abc",
                "tables": {"lobbying_filings.parquet": {"sha256": src_sha, "byteSize": source_file.stat().st_size, "rows": 3}},
            }
        },
    }

    def fake_fetch(_base, member, dest, label=None):
        dest.write_bytes((tmp_path / "src-gen" / Path(member.path).name).read_bytes())
        return True

    # Single-year live binding must NOT short-circuit when multi-year 2025-2026 is requested.
    rebuilt = pipeline.refresh_published(
        tmp_path / "multi-refresh",
        public_url="https://data.example.dev",
        filing_year="2025-2026",
        cutoff="2026-12-30T00:00:00+00:00",
        load_index_fn=lambda _url: index,
        current_binding_fn=lambda _url, _idx: (src_digest, src_sha, 2025),
        fetch_member_fn=fake_fetch,
    )
    assert rebuilt["status"] == "built" and rebuilt["population"]["profiles"] == 2

    # Matching multi-year live binding short-circuits cleanly.
    skipped = pipeline.refresh_published(
        tmp_path / "multi-skip",
        public_url="https://data.example.dev",
        filing_year="2025-2026",
        load_index_fn=lambda _url: index,
        current_binding_fn=lambda _url, _idx: (src_digest, src_sha, (2025, 2026)),
        fetch_member_fn=lambda *a, **kw: (_ for _ in ()).throw(AssertionError("should not fetch")),
    )
    assert skipped["status"] == "unchanged" and skipped["filing_years"] == [2025, 2026]

    # 'all' discovers all held years >= 2008.
    all_built = pipeline.refresh_published(
        tmp_path / "all-refresh",
        public_url="https://data.example.dev",
        filing_year="all",
        cutoff="2026-12-30T00:00:00+00:00",
        load_index_fn=lambda _url: index,
        current_binding_fn=lambda _url, _idx: None,
        fetch_member_fn=fake_fetch,
    )
    assert all_built["status"] == "built" and all_built["population"]["profiles"] == 3


@pytest.mark.parametrize("selector", ["2025-2027", "all"])
def test_refresh_published_unchanged_when_newest_year_has_only_registrations(tmp_path, selector):
    """2027-01-01 regression: a range or 'all' run must short-circuit when 2027 holds only RR/RA filings."""
    from pathlib import Path

    from spicy_regs.contract_types import described_schema
    from spicy_regs.generations import build_generation
    from spicy_regs.pipelines import lobbying_quarterly_profiles as pipeline
    from spicy_regs.transforms.build_lobbying_filings import SUBJECT_SCHEMAS, map_subject

    source_file = tmp_path / "lobbying_filings.parquet"
    schema = SUBJECT_SCHEMAS["lobbying_filings"]
    rows = [
        filing("f-2025", filing_year=2025, dt_posted=datetime(2025, 4, 20, tzinfo=UTC), income="10000.00"),
        filing("f-2026", filing_year=2026, dt_posted=datetime(2026, 4, 20, tzinfo=UTC), income="20000.00"),
        filing("f-2027-rr", filing_year=2027, filing_type="RR", dt_posted=datetime(2027, 1, 1, tzinfo=UTC), income=None),
        filing("f-2027-ra", filing_year=2027, filing_type="RA", dt_posted=datetime(2027, 1, 2, tzinfo=UTC), income=None),
    ]
    native = [
        map_subject("lobbying_filings", r | {"lobbying_activities_json": "null", "government_entities_json": "null"})
        for r in rows
    ]
    pq.write_table(pa.Table.from_pylist(native, schema=schema), source_file)
    root = build_generation(
        tmp_path / "src-gen",
        family="lobbying-filings",
        files=(source_file,),
        expected_keys=(source_file.name,),
        schemas={"lobbying_filings": described_schema(schema)},
    )
    src_sha = m.digest_file(tmp_path / "src-gen" / source_file.name)
    src_digest = root.pin.artifact_digest
    index = {
        "version": 2,
        "families": {
            "lobbying-filings": {
                "artifactDigest": src_digest,
                "prefix": "generations/lobbying-filings/abc",
                "tables": {"lobbying_filings.parquet": {"sha256": src_sha, "byteSize": source_file.stat().st_size, "rows": 4}},
            }
        },
    }

    def fake_fetch(_base, member, dest, label=None):
        dest.write_bytes((tmp_path / "src-gen" / Path(member.path).name).read_bytes())
        return True

    # Run 1: no prior quarterly profiles yet -> builds (2025, 2026) only (2027 RR/RA excluded).
    first = pipeline.refresh_published(
        tmp_path / "run1",
        public_url="https://data.example.dev",
        filing_year=selector,
        cutoff="2027-01-03T00:00:00+00:00",
        publish=True,
        client=object(),
        bucket="fixture",
        load_index_fn=lambda _url: index,
        current_binding_fn=lambda _url, _idx: None,
        fetch_member_fn=fake_fetch,
        publish_generation_fn=lambda *a, **kw: None,
    )
    assert first["status"] == "published" and first["population"]["profiles"] == 2
    built_years = sorted(
        pq.read_table(tmp_path / "run1/build/generation" / m.OUTPUT)["filing_year"].to_pylist()
    )
    assert built_years == [2025, 2026]

    # Run 2: live quarterly profiles hold (2025, 2026) for the exact same source -> must return unchanged with zero publish!
    second = pipeline.refresh_published(
        tmp_path / "run2",
        public_url="https://data.example.dev",
        filing_year=selector,
        publish=True,
        client=object(),
        bucket="fixture",
        load_index_fn=lambda _url: index,
        current_binding_fn=lambda _url, _idx: (src_digest, src_sha, (2025, 2026)),
        fetch_member_fn=fake_fetch,
        publish_generation_fn=lambda *a, **kw: (_ for _ in ()).throw(AssertionError("must not republish")),
    )
    assert second == {
        "status": "unchanged",
        "filing_years": [2025, 2026],
        "source_table_generation": src_digest,
        "source_table_sha256": src_sha,
    }


@pytest.mark.parametrize("period,quarter", list(m.PERIODS.items()))
def test_no_activity_money_is_visible_only_as_filed(period, quarter):
    row = filing(filing_type=f"Q{quarter}Y", filing_period=period, dt_posted=datetime(2026, 1, 14, tzinfo=UTC))
    result = m.profile([row], selection(periods=[period]))
    assert result["selected_filing_type"] == f"Q{quarter}Y"
    assert result["income_status"] == "no_activity_with_amount"
    assert result["income"] is result["original_income"] is None
    assert json.loads(result["witnesses_json"])[0]["income"] == "9000.00"


@pytest.mark.parametrize(("value", "status"), [
    ("4999.99", "below_threshold"), ("5000", "reported_estimate"),
    ("100000000", "reported_estimate"), ("100000000.01", "unverified_outlier"),
    ("999999999", "unverified_outlier"), ("990000000", "unverified_outlier"),
])
def test_only_qualified_quarterly_expenses_can_enter_totals(value, status):
    result = m.profile([filing(income=None, expenses=value, expenses_method="A")], selection())
    assert result["expenses_status"] == status
    assert result["expenses"] == (value if status == "reported_estimate" else None)
    assert json.loads(result["witnesses_json"])[0]["expenses"] == value


def test_pinned_split_filings_refresh_every_held_year_and_refuse_modified_parts(tmp_path, monkeypatch):
    from rulespec_artifacts import LocalMemberSource, iter_member_descriptors

    from spicy_regs.contract_types import described_schema
    from spicy_regs.generations import build_generation, verify_generation
    from spicy_regs.pipelines import lobbying_quarterly_profiles as pipeline
    from spicy_regs.sources import publication
    from spicy_regs.transforms.build_lobbying_filings import SUBJECT_SCHEMAS, map_subject, stage_filing_years

    rows = [
        filing("past", filing_year=2008, dt_posted=datetime(2008, 4, 20, tzinfo=UTC)),
        filing("recent", filing_type="Q1Y"),
    ]
    schema = SUBJECT_SCHEMAS["lobbying_filings"]
    native = [map_subject("lobbying_filings", row) for row in rows]
    source = tmp_path / "source.parquet"
    pq.write_table(pa.Table.from_pylist(native, schema=schema), source)
    parts = stage_filing_years(source, tmp_path / "lobbying_filings", 64 * 1024)
    gen = tmp_path / "generation"
    root = build_generation(gen, family="lobbying-filings", files=(parts,), expected_keys=(pipeline.FILINGS,),
                            schemas={"lobbying_filings": described_schema(schema)},
                            partitioned={pipeline.FILINGS: ["filing_year"]})
    entry = publication.generation_entry(root, iter_member_descriptors(root, LocalMemberSource(gen)))
    assert entry["tables"][pipeline.FILINGS]["memberCount"] == 2
    index = {"families": {"lobbying-filings": entry}}

    def fetch(_url, member, dest, label):
        dest.write_bytes((gen / member.path.removeprefix(entry["prefix"] + "/")).read_bytes())
        return True

    monkeypatch.setattr(publication, "_load_manifest_bytes", lambda *a, **kw: (gen / "members.json").read_bytes())
    built = pipeline.refresh_published(tmp_path / "refresh", public_url="https://fixture.invalid",
                                       filing_year="all", load_index_fn=lambda _: index, fetch_member_fn=fetch)
    output = tmp_path / "refresh/build/generation"
    assert verify_generation(output).pin.artifact_digest == built["generation"]
    records = pq.read_table(output / m.OUTPUT).to_pylist()
    assert [(r["filing_year"], r["income_status"]) for r in records] == [
        (2008, "reported_estimate"), (2025, "no_activity_with_amount"),
    ]
    selected = selection(source_table_generation=root.pin.artifact_digest,
                         source_table_sha256=built["source_table_sha256"])
    source_dir = gen / "lobbying_filings"
    assert pipeline.source_pin(selected, source_dir).pin == root.pin
    next(source_dir.rglob("part-*.parquet")).unlink()
    with pytest.raises(ValueError, match="SHA-256"):
        m.build_profiles(selected, source_dir, tmp_path / "refused.parquet")
