"""SEC native observation delivery and ordinary consumer failure controls."""

from copy import deepcopy
from datetime import date, timedelta
import hashlib
import json
import shutil
from pathlib import Path
from typing import Any

import duckdb
import pyarrow.parquet as pq
import pytest

from spicy_docs.storage.raw_archive import CentralRawArchiveStore
from spicy_regs import mcp_server
from spicy_regs.pipelines.sec_edgar import acquire, build
from spicy_regs.transforms.build_sec_edgar import FILINGS, SCHEMAS, select_fact

FIXTURES = Path(__file__).parent / "fixtures/sec_edgar"
CONCEPTS = [("us-gaap", "Assets"), ("us-gaap", "EarningsPerShareDiluted"), ("us-gaap", "MissingConcept")]


def sources(tmp_path, monkeypatch, *, mutate=None):
    raw = tmp_path / "raw"
    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(raw))
    store = CentralRawArchiveStore(raw)
    selection = {
        "format": "spicy-sec-edgar-captures",
        "version": 1,
        "filing_start": "2023-01-01",
        "filing_end": "2024-12-31",
        "sources": [],
    }
    for kind in ("submissions", "companyfacts"):
        value = json.loads((FIXTURES / (kind + ".json")).read_bytes())
        if mutate:
            mutate(kind, value)
        body = json.dumps(value).encode()
        digest = "sha256:" + hashlib.sha256(body).hexdigest()
        store.put_blob(digest, len(body), [body])
        path = "submissions/" if kind == "submissions" else "api/xbrl/companyfacts/"
        selection["sources"].append(
            {
                "cik": "0000320193",
                "kind": kind,
                "continuation": None,
                "sha256": digest,
                "bytes": len(body),
                "url": f"https://data.sec.gov/{path}CIK0000320193.json",
                "observed_at": "2026-11-13T12:00:00Z",
            }
        )
    return raw, selection


def connection(directory):
    con = duckdb.connect()
    for name in SCHEMAS:
        con.read_parquet(str(directory / (name + ".parquet"))).create_view(name)
    return con


def test_generation_and_ordinary_company_period_query(tmp_path, monkeypatch):
    raw, selection = sources(tmp_path, monkeypatch)
    output = tmp_path / "build"
    artifact, evidence = build(
        selection, CONCEPTS, output, fact_start="2023-01-01", fact_end="2024-12-31", archive_root=raw
    )
    assert artifact.pin.artifact_digest and (evidence / "artifact.json").exists()
    from rulespec_artifacts import LocalMemberSource, iter_member_descriptors
    from spicy_regs.explorer_metadata import build_bundle
    from spicy_regs.local_data import selection_record
    from spicy_regs.sources.publication import empty_index, generation_entry

    index = empty_index()
    index["version"] = 2
    index["families"]["sec-edgar"] = generation_entry(
        artifact, iter_member_descriptors(artifact, LocalMemberSource(output / "generation"))
    )
    bundle = build_bundle(index)
    for name in SCHEMAS:
        assert bundle["tables"][name]["metadataStatus"] == bundle["tables"][name]["sourceStatus"] == "documented"
    query = output / "local-query"
    shutil.copytree(output / "generation", query)
    (query / "download.json").write_text(
        json.dumps(
            {
                "version": 1,
                "status": "complete",
                "publication": index,
                "selected": {name: selection_record(index, name) for name in SCHEMAS},
            }
        )
    )
    monkeypatch.setattr(mcp_server, "DATA_DIR", query)
    with mcp_server._build_connection() as con:
        result = select_fact(
            con,
            cik="320193",
            taxonomy="us-gaap",
            concept="Assets",
            unit="USD",
            end="2024-09-28",
            accession="0000320193-24-000123",
        )
        assert result["outcome"] == "selected"
        assert result["observations"][0]["value_text"] == "364980000000"
        assert (
            select_fact(con, cik="320193", taxonomy="us-gaap", concept="Assets", unit="USD", end="2024-09-28")[
                "outcome"
            ]
            == "competing_observations"
        )
        assert (
            select_fact(con, cik="320193", taxonomy="us-gaap", concept="MissingConcept", unit="USD", end="2024-09-28")[
                "outcome"
            ]
            == "concept_not_reported"
        )
        assert con.execute("SELECT DISTINCT source_pointer FROM sec_fact_scopes").fetchall() == [("/facts",)]
        assert (
            select_fact(con, cik="789019", taxonomy="us-gaap", concept="Assets", unit="USD", end="2024-09-28")[
                "outcome"
            ]
            == "not_selected"
        )
        assert con.execute(f"select count(*) from {FILINGS} where form='10-K'").fetchone() == (2,)
    from tests.published_paths import local_paths

    assert local_paths(output / "generation", evidence) == []
    with (query / "sec_reported_facts.parquet").open("ab") as stream:
        stream.write(b"changed native member")
    with pytest.raises(RuntimeError, match="generation pin"):
        mcp_server._build_connection()


def test_changed_units_nulls_and_amendments_are_competing_native_observations(tmp_path, monkeypatch):
    def change(kind, value):
        if kind != "companyfacts":
            return
        units = value["facts"]["us-gaap"]["Assets"]["units"]
        row = deepcopy(next(r for r in units["USD"] if r["end"] == "2024-09-28"))
        row.update(accn="0000320193-24-999999", form="10-K/A", val=None, start=None)
        units["USD"].append(row)
        units["CAD"] = [{**row, "val": 999}]
        eps = value["facts"]["us-gaap"]["EarningsPerShareDiluted"]["units"]["USD/shares"]
        annual = next(r for r in eps if r.get("start") == "2023-10-01" and r["accn"] == "0000320193-24-000123")
        eps.append({**annual, "start": "2024-06-30", "val": 1.23})

    raw, selection = sources(tmp_path, monkeypatch, mutate=change)
    output = tmp_path / "build"
    build(selection, CONCEPTS, output, fact_start="2023-01-01", fact_end="2024-12-31", archive_root=raw)
    with connection(output / "generation") as con:
        args = dict(
            cik="320193", taxonomy="us-gaap", concept="Assets", end="2024-09-28", accession="0000320193-24-999999"
        )
        result = select_fact(con, unit="USD", **args)
        assert result["outcome"] == "reported_null"
        assert result["observations"][0]["is_amendment"] is True
        assert result["observations"][0]["period_kind"] == "unknown"
        assert select_fact(con, unit="CAD", **args)["observations"][0]["value_text"] == "999"
        assert select_fact(con, unit="EUR", **args)["outcome"] == "missing"
        duration = dict(
            cik="320193",
            taxonomy="us-gaap",
            concept="EarningsPerShareDiluted",
            unit="USD/shares",
            end="2024-09-28",
            accession="0000320193-24-000123",
        )
        assert select_fact(con, start="2023-10-01", **duration)["observations"][0]["value_text"] == "6.08"
        assert select_fact(con, start="2024-06-30", **duration)["observations"][0]["value_text"] == "1.23"
        assert select_fact(con, **duration)["outcome"] == "missing"


@pytest.mark.parametrize("failure", ["missing_continuation", "duplicate", "wrong_digest", "wrong_size"])
def test_incomplete_or_changed_original_refuses_without_generation(tmp_path, monkeypatch, failure):
    def change(kind, value):
        if failure == "missing_continuation" and kind == "submissions":
            value["filings"]["files"] = [
                {
                    "name": "CIK0000320193-submissions-001.json",
                    "filingCount": 1,
                    "filingFrom": "2023-01-01",
                    "filingTo": "2023-12-31",
                }
            ]

    raw, selection = sources(tmp_path, monkeypatch, mutate=change)
    if failure == "duplicate":
        selection["sources"].append(selection["sources"][0])
    if failure == "wrong_digest":
        selection["sources"][0]["sha256"] = selection["sources"][1]["sha256"]
    if failure == "wrong_size":
        selection["sources"][0]["bytes"] += 1
    output = tmp_path / "build"
    with pytest.raises(ValueError):
        build(selection, CONCEPTS, output, fact_start="2023-01-01", fact_end="2024-12-31", archive_root=raw)
    assert not (output / "generation").exists()
    assert not list(output.glob("candidate/*.parquet"))


def test_blank_report_date_and_schema_are_retained(tmp_path, monkeypatch):
    def change(kind, value):
        if kind == "submissions":
            value["filings"]["recent"]["filingDate"][2] = "2024-01-01"

    raw, selection = sources(tmp_path, monkeypatch, mutate=change)
    output = tmp_path / "build"
    build(selection, CONCEPTS, output, fact_start="2023-01-01", fact_end="2024-12-31", archive_root=raw)
    assert all(
        pq.read_schema(output / "generation" / (name + ".parquet")).equals(schema) for name, schema in SCHEMAS.items()
    )
    assert any(
        row["report_date_raw"] == ""
        for row in pq.read_table(output / "generation" / (FILINGS + ".parquet")).to_pylist()
    )


def assert_issuer_sources(con, continuation):
    rows = con.execute("SELECT cik, kind, continuation, source_pointer, source_url FROM sec_issuer_sources").fetchall()
    assert sorted((cik, kind, name, pointer) for cik, kind, name, pointer, _ in rows) == [
        ("0000320193", "companyfacts", "CIK0000320193.json", "/facts"),
        ("0000320193", "submissions", continuation, "/accessionNumber"),
        ("0000320193", "submissions", "CIK0000320193.json", "/filings"),
    ]
    assert all(url.endswith(name) for _, _, name, _, url in rows)


def test_complete_continuation_and_empty_fact_scope(tmp_path, monkeypatch):
    raw, selection = sources(tmp_path, monkeypatch)
    store = CentralRawArchiveStore(raw)
    root = json.loads((FIXTURES / "submissions.json").read_text())
    columns = root["filings"]["recent"]
    name = "CIK0000320193-submissions-001.json"
    root["filings"] = {
        "recent": {key: [] for key in columns},
        "files": [
            {
                "name": name,
                "filingCount": len(columns["form"]),
                "filingFrom": min(columns["filingDate"]),
                "filingTo": max(columns["filingDate"]),
            }
        ],
    }
    for value, descriptor in [
        (root, selection["sources"][0]),
        (columns, {**selection["sources"][0], "continuation": name, "url": "https://data.sec.gov/submissions/" + name}),
    ]:
        body = json.dumps(value).encode()
        digest = "sha256:" + hashlib.sha256(body).hexdigest()
        store.put_blob(digest, len(body), [body])
        descriptor.update(sha256=digest, bytes=len(body))
        if descriptor["continuation"]:
            selection["sources"].append(descriptor)
    output = tmp_path / "build"
    build(selection, CONCEPTS, output, fact_start="2000-01-01", fact_end="2000-12-31", archive_root=raw)
    with connection(output / "generation") as con:
        assert_issuer_sources(con, name)
        assert con.execute("select count(*) from sec_filings").fetchone()[0] == 2
        assert con.execute("select count(*) from sec_reported_facts").fetchone()[0] == 0
        assert (
            select_fact(con, cik="320193", taxonomy="us-gaap", concept="Assets", unit="USD", end="2000-01-01")[
                "outcome"
            ]
            == "no_observations_in_period"
        )


def test_acquisition_reuses_exact_originals_without_network(tmp_path, monkeypatch):
    import httpx

    _raw, selection = sources(tmp_path, monkeypatch)

    def unexpected(request):
        raise AssertionError("A retained exact original must not be downloaded again")

    actual = acquire(
        ["320193"],
        "2023-01-01",
        "2024-12-31",
        tmp_path / "acquire",
        contact_email="ops@example.org",
        transport=httpx.MockTransport(unexpected),
        reuse=selection["sources"],
    )
    assert actual == selection


def test_bulk_zip_streaming_build_and_completeness_guards(tmp_path, monkeypatch):
    from zipfile import ZIP_DEFLATED, ZipFile

    from spicy_regs.pipelines.sec_edgar import build_bulk

    raw = tmp_path / "raw"
    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(raw))

    sub_root = json.loads((FIXTURES / "submissions.json").read_text())
    facts_root = json.loads((FIXTURES / "companyfacts.json").read_text())

    # Include a second CIK and a continuation page to prove streaming + CIK filtering + continuation checks.
    other_sub = deepcopy(sub_root)
    other_sub["cik"] = "0000789019"
    other_sub["name"] = "MICROSOFT CORP"
    other_facts = deepcopy(facts_root)
    other_facts["cik"] = 789019
    other_facts["entityName"] = "MICROSOFT CORP"

    columns = sub_root["filings"]["recent"]
    cont_name = "CIK0000320193-submissions-001.json"
    paged_sub = deepcopy(sub_root)
    paged_sub["filings"] = {
        "recent": {key: [] for key in columns},
        "files": [
            {
                "name": cont_name,
                "filingCount": len(columns["form"]),
                "filingFrom": min(columns["filingDate"]),
                "filingTo": max(columns["filingDate"]),
            }
        ],
    }

    sub_zip = tmp_path / "submissions.zip"
    with ZipFile(sub_zip, "w", compression=ZIP_DEFLATED) as zf:
        zf.writestr("CIK0000320193.json", json.dumps(paged_sub))
        zf.writestr(cont_name, json.dumps(columns))
        zf.writestr("CIK0000789019.json", json.dumps(other_sub))

    facts_zip = tmp_path / "companyfacts.zip"
    with ZipFile(facts_zip, "w", compression=ZIP_DEFLATED) as zf:
        zf.writestr("CIK0000320193.json", json.dumps(facts_root))
        zf.writestr("CIK0000789019.json", json.dumps(other_facts))

    out = tmp_path / "bulk-build"
    artifact, evidence = build_bulk(
        sub_zip,
        facts_zip,
        CONCEPTS,
        out,
        filing_start="2023-01-01",
        filing_end="2024-12-31",
        fact_start="2023-01-01",
        fact_end="2024-12-31",
        ciks=["320193"],
        observed_at="2026-11-25T12:00:00Z",
        archive_root=raw,
    )
    assert artifact.pin.artifact_digest and (evidence / "journal.jsonl").exists()
    assert all(
        pq.read_schema(out / "generation" / (name + ".parquet")).equals(schema)
        for name, schema in SCHEMAS.items()
    )
    with connection(out / "generation") as con:
        assert_issuer_sources(con, cont_name)
        assert con.execute("select count(*) from sec_filings").fetchone()[0] == 2
        res = select_fact(
            con,
            cik="320193",
            taxonomy="us-gaap",
            concept="Assets",
            unit="USD",
            end="2024-09-28",
            accession="0000320193-24-000123",
        )
        assert res["outcome"] == "selected" and res["observations"][0]["value_text"] == "364980000000"

    # Missing selected CIK refuses cleanly without leaving a generation.
    with pytest.raises(ValueError, match="omit selected issuer"):
        build_bulk(
            sub_zip,
            facts_zip,
            CONCEPTS,
            tmp_path / "missing-cik",
            filing_start="2023-01-01",
            filing_end="2024-12-31",
            fact_start="2023-01-01",
            fact_end="2024-12-31",
            ciks=["999999"],
            archive_root=raw,
        )
    assert not (tmp_path / "missing-cik" / "generation").exists()

    # Incomplete continuation inside bulk submissions.zip refuses cleanly.
    bad_sub_zip = tmp_path / "bad-submissions.zip"
    with ZipFile(bad_sub_zip, "w", compression=ZIP_DEFLATED) as zf:
        zf.writestr("CIK0000320193.json", json.dumps(paged_sub))
    with pytest.raises(ValueError, match="continuation selection is incomplete"):
        build_bulk(
            bad_sub_zip,
            facts_zip,
            CONCEPTS,
            tmp_path / "bad-cont",
            filing_start="2023-01-01",
            filing_end="2024-12-31",
            fact_start="2023-01-01",
            fact_end="2024-12-31",
            ciks=["320193"],
            archive_root=raw,
        )
    assert not (tmp_path / "bad-cont" / "generation").exists()

    # Orphan continuation without a root refuses cleanly.
    orphan_sub_zip = tmp_path / "orphan-submissions.zip"
    with ZipFile(orphan_sub_zip, "w", compression=ZIP_DEFLATED) as zf:
        zf.writestr(cont_name, json.dumps(columns))
    with pytest.raises(ValueError, match="without issuer root"):
        build_bulk(
            orphan_sub_zip,
            facts_zip,
            CONCEPTS,
            tmp_path / "orphan-cont",
            filing_start="2023-01-01",
            filing_end="2024-12-31",
            fact_start="2023-01-01",
            fact_end="2024-12-31",
            ciks=None,
            archive_root=raw,
        )
    assert not (tmp_path / "orphan-cont" / "generation").exists()


def test_non_xbrl_filer_404_companyfacts_empty_facts_and_bulk_no_companyfacts(tmp_path, monkeypatch):
    import httpx
    from zipfile import ZIP_DEFLATED, ZipFile

    from spicy_docs.sources.sec_edgar import EdgarError
    from spicy_docs.transport.http import RetryableHTTPStatusError
    from spicy_regs.pipelines.sec_edgar import build_bulk

    raw = tmp_path / "raw"
    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(raw))

    sub_bytes = (FIXTURES / "submissions.json").read_bytes()
    not_found_body = b"<Error><Code>NoSuchKey</Code></Error>"

    def handler(request):
        if "/api/xbrl/companyfacts/" in str(request.url):
            return httpx.Response(404, content=not_found_body, headers={"content-type": "application/xml"})
        return httpx.Response(200, content=sub_bytes, headers={"content-type": "application/json"})

    selection = acquire(
        ["320193"],
        "2023-01-01",
        "2024-12-31",
        tmp_path / "acq-404",
        contact_email="ops@example.org",
        transport=httpx.MockTransport(handler),
    )
    facts_src = next(s for s in selection["sources"] if s["kind"] == "companyfacts")
    assert facts_src["status"] == "no-companyfacts"
    assert facts_src["bytes"] == len(not_found_body)

    reused = acquire(
        ["320193"],
        "2023-01-01",
        "2024-12-31",
        tmp_path / "acq-reuse",
        contact_email="ops@example.org",
        transport=httpx.MockTransport(lambda req: pytest.fail("Reused no-companyfacts should not hit network")),
        reuse=selection["sources"],
    )
    assert reused == selection

    out_404 = tmp_path / "build-404"
    build(selection, CONCEPTS, out_404, fact_start="2023-01-01", fact_end="2024-12-31", archive_root=raw)
    with connection(out_404 / "generation") as con:
        assert con.execute("select count(*) from sec_filings").fetchone()[0] == 2
        assert con.execute("select count(*) from sec_reported_facts").fetchone()[0] == 0
        src_meta = json.loads(
            con.execute("select metadata_json from sec_issuer_sources where kind='companyfacts'").fetchone()[0]
        )
        assert src_meta["status"] == "no-companyfacts"
        assert con.execute(
            "SELECT continuation, source_pointer FROM sec_issuer_sources WHERE kind = 'companyfacts'"
        ).fetchall() == [("CIK0000320193.json", "#")]
        res = select_fact(con, cik="320193", taxonomy="us-gaap", concept="Assets", unit="USD", end="2024-09-28")
        assert res == {"outcome": "no_companyfacts", "observations": []}
        assert con.execute("SELECT DISTINCT source_pointer FROM sec_fact_scopes").fetchall() == [("#",)]

    # HTTP 500 on companyfacts or HTTP 404 on submissions must still fail loudly.
    with pytest.raises(RetryableHTTPStatusError):
        acquire(
            ["320193"],
            "2023-01-01",
            "2024-12-31",
            tmp_path / "acq-500",
            contact_email="ops@example.org",
            transport=httpx.MockTransport(
                lambda req: httpx.Response(500, content=b"err")
                if "/api/xbrl/companyfacts/" in str(req.url)
                else httpx.Response(200, content=sub_bytes, headers={"content-type": "application/json"})
            ),
        )
    with pytest.raises(EdgarError):
        acquire(
            ["320193"],
            "2023-01-01",
            "2024-12-31",
            tmp_path / "acq-sub-404",
            contact_email="ops@example.org",
            transport=httpx.MockTransport(lambda req: httpx.Response(404, content=b"missing")),
        )

    # Empty facts object (`{}`) succeeds and records explicit facts_status + concept_not_reported.
    raw_empty, sel_empty = sources(
        tmp_path / "empty-case",
        monkeypatch,
        mutate=lambda kind, value: value.update(facts={}) if kind == "companyfacts" else None,
    )
    out_empty = tmp_path / "build-empty"
    build(sel_empty, CONCEPTS, out_empty, fact_start="2023-01-01", fact_end="2024-12-31", archive_root=raw_empty)
    with connection(out_empty / "generation") as con:
        meta_empty = json.loads(
            con.execute("select metadata_json from sec_issuer_sources where kind='companyfacts'").fetchone()[0]
        )
        assert meta_empty["facts_status"] == "empty_facts"
        assert (
            select_fact(con, cik="320193", taxonomy="us-gaap", concept="Assets", unit="USD", end="2024-09-28")["outcome"]
            == "concept_not_reported"
        )

    # Bulk build tolerates legitimate non-XBRL filers present in submissions.zip and absent from companyfacts.zip.
    sub_root = json.loads(sub_bytes)
    non_xbrl_sub = deepcopy(sub_root)
    non_xbrl_sub["cik"] = "0000789019"
    non_xbrl_sub["name"] = "NON XBRL FILER"
    sub_zip = tmp_path / "bulk-sub.zip"
    with ZipFile(sub_zip, "w", compression=ZIP_DEFLATED) as zf:
        zf.writestr("CIK0000320193.json", sub_bytes)
        zf.writestr("CIK0000789019.json", json.dumps(non_xbrl_sub))
    facts_zip = tmp_path / "bulk-facts.zip"
    with ZipFile(facts_zip, "w", compression=ZIP_DEFLATED) as zf:
        zf.writestr("CIK0000320193.json", (FIXTURES / "companyfacts.json").read_bytes())

    bulk_out = tmp_path / "bulk-no-facts"
    build_bulk(
        sub_zip,
        facts_zip,
        CONCEPTS,
        bulk_out,
        filing_start="2023-01-01",
        filing_end="2024-12-31",
        fact_start="2023-01-01",
        fact_end="2024-12-31",
        observed_at="2026-11-25T12:00:00Z",
        archive_root=raw,
    )
    with connection(bulk_out / "generation") as con:
        assert con.execute(
            "SELECT continuation, source_pointer, source_bytes FROM sec_issuer_sources "
            "WHERE kind = 'companyfacts' AND cik = '0000789019'"
        ).fetchall() == [("CIK0000789019.json", "#", 0)]
        assert con.execute(
            "SELECT DISTINCT source_pointer FROM sec_fact_scopes WHERE outcome = 'no_companyfacts'"
        ).fetchall() == [("#",)]
        assert (
            select_fact(con, cik="789019", taxonomy="us-gaap", concept="Assets", unit="USD", end="2024-09-28")["outcome"]
            == "no_companyfacts"
        )
        assert (
            select_fact(
                con,
                cik="320193",
                taxonomy="us-gaap",
                concept="Assets",
                unit="USD",
                end="2024-09-28",
                accession="0000320193-24-000123",
            )["outcome"]
            == "selected"
        )


def test_bulk_public_companies_keep_reports_only_and_sort_by_company(tmp_path, monkeypatch):
    from zipfile import ZIP_DEFLATED, ZipFile

    from spicy_regs.pipelines.sec_edgar import build_bulk
    from spicy_regs.transforms.build_sec_edgar import REPORT_FORMS

    raw = tmp_path / "raw"
    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(raw))
    template = json.loads((FIXTURES / "submissions.json").read_text())

    def filer(issuer, filings):
        value = deepcopy(template)
        value["cik"], value["name"] = issuer, f"FILER {int(issuer)}"
        columns = value["filings"]["recent"]
        row = {key: values[0] for key, values in columns.items()}
        rows = [
            {**row, "accessionNumber": f"{issuer}-24-{n:06d}", "form": form, "filingDate": filed}
            for n, (form, filed) in enumerate(filings)
        ]
        for item in rows:
            if item["form"] == "6-K":
                item["reportDate"] = "2024-03-31"
        value["filings"] = {"recent": {key: [item[key] for item in rows] for key in columns}, "files": []}
        return json.dumps(value)

    sub_zip, facts_zip = tmp_path / "submissions.zip", tmp_path / "companyfacts.zip"
    with ZipFile(sub_zip, "w", compression=ZIP_DEFLATED) as zf:
        zf.writestr("CIK0000000009.json", filer("0000000009", [("8-K", "2024-01-02"), ("10-Q/A", "2024-05-01"), ("4", "2024-06-01")]))
        zf.writestr("CIK0000000002.json", filer("0000000002", [("10-K", "2024-02-01"), ("6-K", "2024-03-01")]))
        # An insider, a company whose only annual report is too old, and one with event reports alone.
        zf.writestr("CIK0000000003.json", filer("0000000003", [("4", "2024-02-01")]))
        zf.writestr("CIK0000000004.json", filer("0000000004", [("8-K", "2024-02-01"), ("10-K", "2019-02-01")]))
        zf.writestr("CIK0000000005.json", filer("0000000005", [("8-K", "2024-02-01")]))
        zf.writestr("placeholder.txt", "")
    with ZipFile(facts_zip, "w", compression=ZIP_DEFLATED) as zf:
        zf.writestr("CIK0000320193.json", (FIXTURES / "companyfacts.json").read_text())

    options: dict[str, Any] = dict(
        filing_start="2023-01-01", filing_end="2024-12-31", fact_start="2023-01-01", fact_end="2024-12-31",
        archive_root=raw, public_companies=True,
    )
    out = tmp_path / "public"
    build_bulk(sub_zip, facts_zip, CONCEPTS, out, forms=REPORT_FORMS, **options)
    rows = pq.read_table(out / "generation" / "sec_filings.parquet").to_pylist()
    # A 6-K can name a later report date. Filing windows must still use filing_date.
    assert (rows[0]["filing_date"], rows[0]["report_date_raw"]) == ("2024-03-01", "2024-03-31")
    assert [(row["cik"], row["form"]) for row in rows] == [
        ("0000000002", "6-K"), ("0000000002", "10-K"), ("0000000009", "10-Q/A"), ("0000000009", "8-K"),
    ]
    assert set(pq.read_table(out / "generation" / "sec_issuer_sources.parquet")["cik"].to_pylist()) == {
        "0000000002", "0000000009",
    }

    with pytest.raises(ValueError, match="not both"):
        build_bulk(sub_zip, facts_zip, CONCEPTS, tmp_path / "both", ciks=["2"], **options)


def test_bulk_reads_repeated_filings_once_and_refuses_disagreement(tmp_path, monkeypatch):
    """The SEC repeats some filings on two pages, and closes some page inventories a day early."""
    from zipfile import ZipFile

    from spicy_regs.pipelines.sec_edgar import build_bulk

    raw = tmp_path / "raw"
    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(raw))
    root = json.loads((FIXTURES / "submissions.json").read_text())
    columns = root["filings"]["recent"]
    page = "CIK0000320193-submissions-001.json"
    newest = max(columns["filingDate"])
    root["filings"]["files"] = [
        {
            "name": page,
            "filingCount": len(columns["form"]),
            "filingFrom": min(columns["filingDate"]),
            "filingTo": str(date.fromisoformat(newest) - timedelta(days=1)),
        }
    ]

    def build(name, repeated):
        sub_zip, facts_zip = tmp_path / f"{name}-submissions.zip", tmp_path / f"{name}-companyfacts.zip"
        with ZipFile(sub_zip, "w") as zf:
            zf.writestr("CIK0000320193.json", json.dumps(root))
            zf.writestr(page, json.dumps(repeated))
        with ZipFile(facts_zip, "w") as zf:
            zf.writestr("CIK0000320193.json", (FIXTURES / "companyfacts.json").read_text())
        build_bulk(
            sub_zip, facts_zip, CONCEPTS, tmp_path / name, filing_start="2023-01-01", filing_end="2024-12-31",
            fact_start="2023-01-01", fact_end="2024-12-31", archive_root=raw,
        )
        return pq.read_table(tmp_path / name / "generation" / "sec_filings.parquet")["accession"].to_pylist()

    renamed = {**columns, "primaryDocument": ["other.htm"] * len(columns["form"])}
    accessions = build("same", renamed)
    assert accessions and len(accessions) == len(set(accessions))
    with pytest.raises(ValueError, match="disagree about accession"):
        build("other-form", {**columns, "form": ["10-Q"] * len(columns["form"])})


def test_bulk_reads_facts_without_a_cik_and_nulls_impossible_fiscal_years(tmp_path, monkeypatch):
    from zipfile import ZipFile

    from spicy_regs.pipelines.sec_edgar import build_bulk

    raw = tmp_path / "raw"
    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(raw))
    sub_zip, facts_zip = tmp_path / "submissions.zip", tmp_path / "companyfacts.zip"
    facts = json.loads((FIXTURES / "companyfacts.json").read_text())
    del facts["cik"]
    years = iter([0, 43465])
    for rows in facts["facts"]["us-gaap"]["Assets"]["units"].values():
        for row in rows:
            row["fy"] = next(years, row.get("fy"))
    with ZipFile(sub_zip, "w") as zf:
        root = json.loads((FIXTURES / "submissions.json").read_text())
        root["filings"]["files"] = []
        zf.writestr("CIK0000320193.json", json.dumps(root))
    with ZipFile(facts_zip, "w") as zf:
        zf.writestr("CIK0000320193.json", json.dumps(facts))
    build_bulk(
        sub_zip, facts_zip, CONCEPTS, tmp_path / "out", filing_start="2000-01-01", filing_end="2030-12-31",
        fact_start="2000-01-01", fact_end="2030-12-31", archive_root=raw,
    )
    rows = pq.read_table(tmp_path / "out" / "generation" / "sec_reported_facts.parquet").to_pylist()
    assert rows and {row["cik"] for row in rows} == {"0000320193"}
    nulled = [json.loads(row["context_json"])["fy"] for row in rows if row["fiscal_year"] is None]
    assert {0, 43465} <= set(nulled)
    assert all(row["fiscal_year"] is None or 1900 <= row["fiscal_year"] <= 2200 for row in rows)


def test_bulk_public_companies_leave_out_edgar_test_filings(tmp_path, monkeypatch):
    """Test filings sit beside real ones, some under a real company's name."""
    from zipfile import ZipFile

    from spicy_regs.pipelines.sec_edgar import build_bulk

    raw = tmp_path / "raw"
    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(raw))
    template = json.loads((FIXTURES / "submissions.json").read_text())
    columns = template["filings"]["recent"]
    first = {key: values[0] for key, values in columns.items()}

    def filer(issuer, filings):
        rows = [
            {**first, "form": form, "filingDate": "2024-05-01", "accessionNumber": number, "primaryDocument": document}
            for form, number, document in filings
        ]
        recent = {key: [row[key] for row in rows] for key in columns}
        return json.dumps({**template, "cik": issuer, "filings": {"recent": recent, "files": []}})

    real, tester = "0000000002", "0000000007"
    sub_zip, facts_zip = tmp_path / "submissions.zip", tmp_path / "companyfacts.zip"
    with ZipFile(sub_zip, "w") as zf:
        own = [("10-Q", f"{real}-24-{n:06d}", "q.htm") for n in range(1, 13)]
        zf.writestr(f"CIK{real}.json", filer(real, [
            *own,
            ("10-Q/A", f"{real}-24-000099", "test5.txt"),  # One slip doesn't make its login a test login.
            ("10-K/A", f"{real}-24-808384", "am.htm"),
            ("8-K", "9999999997-24-800580", "a.paper"),
            ("10-K/A", f"{tester}-24-000004", "fund.htm"),
        ]))
        zf.writestr(f"CIK{tester}.json", filer(tester, [
            ("20-F/A", f"{tester}-24-000001", "test1.txt"), ("10-K", f"{tester}-24-000002", "doc1.txt"),
        ]))
    facts = json.loads((FIXTURES / "companyfacts.json").read_text())
    observations = facts["facts"]["us-gaap"]["Assets"]["units"]["USD"]
    observations[:] = [
        {**observations[0], "end": "2024-03-31", "accn": f"{real}-24-{number}"} for number in ("000001", "808384")
    ]
    facts["cik"] = int(real)
    with ZipFile(facts_zip, "w") as zf:
        zf.writestr(f"CIK{real}.json", json.dumps(facts))
    build_bulk(
        sub_zip, facts_zip, [("us-gaap", "Assets")], tmp_path / "out", filing_start="2023-01-01",
        filing_end="2024-12-31", fact_start="2023-01-01", fact_end="2024-12-31", archive_root=raw,
        public_companies=True,
    )
    generation = tmp_path / "out" / "generation"
    kept = pq.read_table(generation / "sec_filings.parquet").to_pylist()
    assert {row["accession"] for row in kept} == {number for _, number, _ in own} | {"9999999997-24-800580"}
    assert pq.read_table(generation / "sec_reported_facts.parquet")["accession"].to_pylist() == [f"{real}-24-000001"]


def test_international_figures_keep_their_currency_beside_us_ones(tmp_path, monkeypatch):
    """A foreign company's amounts are read as reported: one row for each currency, none converted or merged."""
    def foreign(kind, value):
        if kind == "companyfacts":
            units = value["facts"]["us-gaap"]["Assets"]["units"]["USD"]
            value["facts"]["ifrs-full"] = {"Assets": {
                "label": "Assets", "description": None,
                "units": {"JPY": [{**units[0], "val": 90_114_296_000_000}], "USD": [{**units[0], "val": 595_000_000_000}]},
            }}

    raw, selection = sources(tmp_path, monkeypatch, mutate=foreign)
    build(selection, [*CONCEPTS, ("ifrs-full", "Assets")], tmp_path / "build",
          fact_start="2000-01-01", fact_end="2024-12-31", archive_root=raw)
    with connection(tmp_path / "build" / "generation") as con:
        rows = con.execute("select unit, value_text from sec_reported_facts where taxonomy = 'ifrs-full' order by unit").fetchall()
        assert rows == [("JPY", "90114296000000"), ("USD", "595000000000")]
        assert con.execute("select count(*) from sec_reported_facts where taxonomy = 'us-gaap' and concept = 'Assets'").fetchone()[0]


def test_the_weekly_refresh_reads_the_same_figures_under_both_accounting_rules():
    workflow = (Path(__file__).parents[1] / ".github/workflows/refresh-sec-edgar.yml").read_text()
    for concept in ("us-gaap:Assets", "us-gaap:Revenues", "us-gaap:ProfitLoss", "us-gaap:EarningsPerShareDiluted",
                    "ifrs-full:Assets", "ifrs-full:Revenue", "ifrs-full:ProfitLoss", "ifrs-full:DilutedEarningsLossPerShare"):
        assert f"--concept {concept} " in workflow
