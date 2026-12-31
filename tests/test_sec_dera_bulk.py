"""Unit tests for canary-gated SEC DERA bulk pipeline, 2026q2+ routing, disk guard, and ODCS fragment parity."""

from __future__ import annotations

import io
import json
from collections import namedtuple
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile

import httpx
import pyarrow.parquet as pq
import pytest

from spicy_docs.sources.sec_dera_bulk import (
    DEFAULT_USER_AGENT,
    DERA_DSI_PREFIX,
    DERA_LEGACY_PREFIX,
    SecDeraDiskHeadroomError,
    SecDeraHtml200Error,
    dera_quarter_url,
)
from spicy_regs.odcs_contracts import build_family_contract, validate_odcs_v320_contract
from spicy_regs.pipelines import sec_dera_bulk as pipeline
from spicy_regs.transforms import build_sec_dera_bulk as transform

_DiskUsage = namedtuple("_DiskUsage", "total used free")


def _zip_bytes(members: dict[str, str]) -> bytes:
    buf = io.BytesIO()
    with ZipFile(buf, "w", compression=ZIP_DEFLATED) as zf:
        for name, text in members.items():
            zf.writestr(name, text.encode("utf-8"))
    return buf.getvalue()


def _quarter_zips() -> dict[str, bytes]:
    return {
        "forms345": _zip_bytes(
            {
                "SUBMISSION.tsv": (
                    "ACCESSION_NUMBER\tFILING_DATE\tDOCUMENT_TYPE\tISSUERCIK\tISSUERNAME\tISSUERTRADINGSYMBOL\n"
                    "0001234567-26-000001\t2026-04-15\t4\t0000320193\tApple Inc.\tAAPL\n"
                ),
                "REPORTINGOWNER.tsv": (
                    "ACCESSION_NUMBER\tRPTOWNERCIK\tRPTOWNERNAME\tRPTOWNER_RELATIONSHIP\tRPTOWNER_TITLE\n"
                    "0001234567-26-000001\t0001214156\tCOOK TIMOTHY D\tDirector,Officer\tCEO\n"
                ),
            }
        ),
        "form13f": _zip_bytes(
            {
                "SUBMISSION.tsv": "ACCESSION_NUMBER\tFILING_DATE\tSUBMISSIONTYPE\tCIK\n0000950123-26-000010\t2026-05-15\t13F-HR\t0001364742\n",
                "COVERPAGE.tsv": "ACCESSION_NUMBER\tREPORTCALENDARORQUARTER\tFILINGMANAGER_NAME\tCRDNUMBER\tSECFILENUMBER\n0000950123-26-000010\t2026-03-31\tBlackRock Inc.\t107105\t028-12345\n",
                "OTHERMANAGER.tsv": "ACCESSION_NUMBER\tOTHERMANAGER_SK\tCIK\tNAME\tCRDNUMBER\n0000950123-26-000010\t1\t0001086364\tBlackRock Fund Advisors\t105247\n",
                "OTHERMANAGER2.tsv": "ACCESSION_NUMBER\tSEQUENCENUMBER\tCIK\tNAME\n",
            }
        ),
        "ncen": _zip_bytes(
            {
                "SUBMISSION.tsv": "ACCESSION_NUMBER\tFILING_DATE\n0001145549-26-000100\t2026-05-01\n",
                "REGISTRANT.tsv": "ACCESSION_NUMBER\tCIK\tREGISTRANT_NAME\tLEI\n0001145549-26-000100\t0000036405\tVanguard Index Funds\t5493001KJTIIGC8Y1R12\n",
                "FUND_REPORTED_INFO.tsv": "ACCESSION_NUMBER\tFUND_ID\tSERIES_NAME\tSERIES_ID\n0001145549-26-000100\tF1\tVanguard 500\tS000002839\n",
                "ADVISER.tsv": "ACCESSION_NUMBER\tFUND_ID\tADVISER_NAME\tCRD_NUM\tFILE_NUM\n0001145549-26-000100\tF1\tThe Vanguard Group\t105958\t801-11953\n",
            }
        ),
        "formd": _zip_bytes(
            {
                "FORMDSUBMISSION.tsv": "ACCESSIONNUMBER\tFILING_DATE\tSUBMISSIONTYPE\tINDUSTRYGROUPTYPE\n0001999999-26-000005\t2026-04-20\tD\tTechnology\n",
                "ISSUERS.tsv": "ACCESSIONNUMBER\tCIK\tENTITYNAME\tPREVIOUSNAMES\tJURISDICTIONOFINC\tENTITYTYPE\tSTATEORCOUNTRY\tIS_PRIMARYISSUER_FLAG\n0001999999-26-000005\t0001999999\tNova AI Labs Inc.\tOld Nova Corp|None\tDE\tCorporation\tCA\t1\n",
                "RELATEDPERSONS.tsv": "ACCESSIONNUMBER\tFIRSTNAME\tLASTNAME\tSTREET1\n0001999999-26-000005\tJane\tPrivate\t99 Home Rd\n",
            }
        ),
    }


def test_dera_dates_and_incorporation_status_keep_the_original_values(tmp_path):
    def extract(dataset, changes):
        with ZipFile(io.BytesIO(_quarter_zips()[dataset])) as archive:
            members = {name: archive.read(name).decode() for name in archive.namelist()}
        members.update(changes)
        path = tmp_path / f"{dataset}.zip"
        path.write_bytes(_zip_bytes(members))
        return transform.extract_quarter_rows(
            dataset,
            "2026q2",
            path,
            source_sha256="fixture",
            source_url="https://example.test/",
            observed_at="2026-04-22T00:00:00Z",
        )

    managers = extract(
        "form13f",
        {
            "SUBMISSION.tsv": "ACCESSION_NUMBER\tFILING_DATE\tSUBMISSIONTYPE\tCIK\n"
            "0000950123-26-000010\t7-May-2026\t13F-HR\t0001364742\n",
            "COVERPAGE.tsv": "ACCESSION_NUMBER\tREPORTCALENDARORQUARTER\tFILINGMANAGER_NAME\n"
            "0000950123-26-000010\t31-MAR-2026\tExample\n",
        },
    )
    (manager,) = managers
    assert (manager["filing_date"], manager["report_period"]) == ("2026-05-07", "2026-03-31")
    locator = json.loads(manager["source_locator_json"])
    assert (locator["raw_filing_date"], locator["raw_report_period"]) == ("7-May-2026", "31-MAR-2026")

    values = ["overFiveYears", "yetToBeFormed", "withinFiveYears", "1999", "", "0000"]
    issuers = extract(
        "formd",
        {
            "ISSUERS.tsv": "ACCESSIONNUMBER\tCIK\tENTITYNAME\tPREVIOUSNAMES\tJURISDICTIONOFINC\tYEAROFINC_STATUS\n"
            + "".join(
                f"0001999999-26-000005\t{i:010d}\tExample {i}\t\tDE\t{value}\n" for i, value in enumerate(values, 1)
            ),
        },
    )
    assert [r["year_of_inc"] for r in issuers] == [None, None, None, "1999", None, None]
    assert [json.loads(r["source_locator_json"]).get("year_of_inc_status") for r in issuers] == [
        *values[:3],
        None,
        None,
        "0000",
    ]
    assert {r["filing_date"] for r in issuers} == {"2026-04-20"}


def test_formd_placeholders_follow_source_rows_past_skipped_issuers(tmp_path):
    path = tmp_path / "formd.zip"
    path.write_bytes(_zip_bytes({
        "FORMDSUBMISSION.tsv": "ACCESSIONNUMBER\tFILING_DATE\tSUBMISSIONTYPE\nA\t20260420\tD\n",
        "ISSUERS.tsv": (
            "ACCESSIONNUMBER\tCIK\tENTITYNAME\tPREVIOUSNAMES\tJURISDICTIONOFINC\tYEAROFINC_VALUE_ENTERED\tYEAROFINC_STATUS\n"
            "A\t1\tFirst\t\tDE\t0000\t\n"
            "A\t\tSkipped\t\tDE\t1111\t\n"
            "A\t2\tSecond\t\tDE\t1999\toverFiveYears\n"
            "A\t3\tThird\t\tDE\t\t9999\n"
        ),
    }))
    rows = transform.extract_quarter_rows(
        "formd", "2026q2", path, source_sha256="fixture", source_url="https://example.test/",
        observed_at="2026-04-22T00:00:00Z",
    )
    assert [row["year_of_inc"] for row in rows] == [None, "1999", None]
    locators = [json.loads(row["source_locator_json"]) for row in rows]
    assert [(loc["row"], loc["year_of_inc_status"]) for loc in locators] == [
        (2, "0000"), (4, "overFiveYears"), (5, "9999"),
    ]
    assert all(row["filing_date"] == "2026-04-20" for row in rows)
    assert all(loc["raw_filing_date"] == "20260420" for loc in locators)


@pytest.mark.parametrize("raw", [
    "31-APR-2026", "29-FEB-2025", "2026-13-01", "7-XYZ-2026", "2025-W01-1", "2025W011", "0000-01-01", "", None,
])
def test_invalid_dera_dates_are_null(raw):
    assert transform._dera_date(raw) is None


def test_canary_2026q2_gates_backfill_and_matches_odcs_fragment(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr(
        "spicy_docs.sources.sec_dera_bulk.shutil.disk_usage",
        lambda _p: _DiskUsage(100 * 1024**3, 70 * 1024**3, 30 * 1024**3),
    )
    zips = _quarter_zips()
    url_map = {
        **{dera_quarter_url(ds, "2026q2"): zips[ds] for ds in zips},
        **{dera_quarter_url(ds, "2025q4"): zips[ds] for ds in zips},
    }
    requested: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requested.append(str(request.url))
        body = url_map.get(str(request.url))
        if body is None:
            return httpx.Response(200, headers={"content-type": "text/html"}, content=b"<html>Missing</html>")
        return httpx.Response(200, headers={"content-type": "application/zip"}, content=body)

    transport = httpx.MockTransport(handler)

    # Canary refuses pre-2026q2 quarters!
    with pytest.raises(ValueError, match="2026q2\\+"):
        pipeline.run_quarter_canary(
            "2026q1",
            tmp_path / "bad-canary",
            user_agent=DEFAULT_USER_AGENT,
            min_request_interval_seconds=0.0,
            transport=transport,
            archive_root=tmp_path / "raw",
        )

    # Backfill refuses without a passed canary receipt!
    with pytest.raises(ValueError, match="canary receipt"):
        pipeline.run_backfill(
            {"forms345": ["2025q4"]},
            tmp_path / "unapproved-backfill",
            canary_receipt_path=tmp_path / "missing-receipt.json",
            user_agent=DEFAULT_USER_AGENT,
            min_request_interval_seconds=0.0,
            transport=transport,
            archive_root=tmp_path / "raw",
        )

    # Run 1-quarter 2026q2 canary across all 4 datasets!
    canary_dir = tmp_path / "canary-2026q2"
    artifact, _ev, receipt = pipeline.run_quarter_canary(
        "2026q2",
        canary_dir,
        user_agent=DEFAULT_USER_AGENT,
        min_request_interval_seconds=0.0,
        transport=transport,
        archive_root=tmp_path / "raw",
    )
    assert artifact.root["spec"]["family"] == "sec-dera-bulk"
    assert receipt["status"] == "passed"
    assert receipt["html_200_errors"] == 0
    assert len(requested) == 4
    assert sum(u.startswith(DERA_DSI_PREFIX + "/") for u in requested) == 3
    assert dera_quarter_url("ncen", "2026q2") in requested
    assert receipt["counts"] == {
        "sec_dera_form345_owners": 1,
        "sec_dera_13f_managers": 1,
        "sec_dera_ncen_funds": 1,
        "sec_dera_formd_issuers": 1,
    }
    # Raw ZIPs unlinked immediately under hash_only!
    assert list((canary_dir / "scratch").glob("**/*.zip")) == []

    # Verify Form D table has PREVIOUSNAMES and ZERO RELATEDPERSONS columns!
    fd_tbl = pq.read_table(canary_dir / "generation/sec_dera_formd_issuers.parquet")
    assert json.loads(fd_tbl.to_pylist()[0]["previous_names_json"]) == ["Old Nova Corp"]
    assert "street1" not in fd_tbl.schema.names and "related_person" not in fd_tbl.schema.names

    # Now backfill succeeds with passed canary receipt and routes 2025q4 via legacy /files/dera/data/...!
    requested.clear()
    bf_dir = tmp_path / "backfill-2025q4"
    _bf_art, _bf_ev, bf_counts = pipeline.run_backfill(
        {"forms345": ["2025q4"], "formd": ["2025q4"]},
        bf_dir,
        canary_receipt_path=canary_dir / "canary-receipt.json",
        user_agent=DEFAULT_USER_AGENT,
        min_request_interval_seconds=0.0,
        transport=transport,
        archive_root=tmp_path / "raw",
    )
    assert all(u.startswith(DERA_LEGACY_PREFIX + "/") for u in requested)
    assert bf_counts["sec_dera_form345_owners"] == 1
    assert bf_counts["sec_dera_formd_issuers"] == 1

    # Verify fragments/stream_3c_meta.json ODCS v3.2.0 contract parity!
    frag = json.loads((Path(__file__).resolve().parents[1] / "fragments/stream_3c_meta.json").read_text())
    contract = build_family_contract(
        "sec-dera-bulk",
        frag["odcs_contracts_family_tables"]["sec-dera-bulk"],
        frag["table_metadata_additions"],
        verified_parquet_schemas=transform.SCHEMAS,
    )
    assert validate_odcs_v320_contract(contract) == []


def test_canary_aborts_on_html200_and_low_disk(tmp_path: Path, monkeypatch) -> None:
    def html_handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, headers={"content-type": "text/html"}, content=b"<html>Redirected</html>")

    monkeypatch.setattr(
        "spicy_docs.sources.sec_dera_bulk.shutil.disk_usage",
        lambda _p: _DiskUsage(100 * 1024**3, 85 * 1024**3, 15 * 1024**3),
    )
    with pytest.raises(SecDeraDiskHeadroomError, match="20.00 GiB"):
        pipeline.run_quarter_canary(
            "2026q2",
            tmp_path / "low-disk",
            user_agent=DEFAULT_USER_AGENT,
            min_request_interval_seconds=0.0,
            transport=httpx.MockTransport(html_handler),
            archive_root=tmp_path / "raw",
        )

    monkeypatch.setattr(
        "spicy_docs.sources.sec_dera_bulk.shutil.disk_usage",
        lambda _p: _DiskUsage(100 * 1024**3, 70 * 1024**3, 30 * 1024**3),
    )
    with pytest.raises(SecDeraHtml200Error):
        pipeline.run_quarter_canary(
            "2026q2",
            tmp_path / "html-200",
            user_agent=DEFAULT_USER_AGENT,
            min_request_interval_seconds=0.0,
            transport=httpx.MockTransport(html_handler),
            archive_root=tmp_path / "raw",
        )


def test_p1_4_canary_receipt_strict_types_and_bounded_sorted_backfill(tmp_path: Path, monkeypatch) -> None:
    """P1-4 regression: reject bool/non-int html_200_errors and zero canary counts; verify sorted shard merge."""
    monkeypatch.setattr(
        "spicy_docs.sources.sec_dera_bulk.shutil.disk_usage",
        lambda _p: _DiskUsage(100 * 1024**3, 70 * 1024**3, 30 * 1024**3),
    )
    base_receipt = {
        "format": pipeline.CANARY_RECEIPT_FORMAT,
        "status": "passed",
        "quarter": "2026q2",
        "datasets": list(pipeline.CANARY_DATASETS),
        "html_200_errors": 0,
        "counts": dict.fromkeys(transform.SCHEMAS, 1),
        "verified_at": "2026-12-23T00:00:00+00:00",
    }
    for bad_patch, match in (
        ({"html_200_errors": False}, "exact integer 0"),
        ({"html_200_errors": "0"}, "exact integer 0"),
        ({"counts": {**base_receipt["counts"], transform.NCEN_FUNDS: 0}}, "positive count"),
        ({"counts": {**base_receipt["counts"], transform.FORMD_ISSUERS: True}}, "positive count"),
    ):
        rp = tmp_path / f"bad-{abs(hash(match + str(bad_patch)))}.json"
        rp.write_text(json.dumps({**base_receipt, **bad_patch}))
        with pytest.raises(ValueError, match=match):
            pipeline._validate_canary_receipt(rp)

    # Multi-quarter backfill passed in reverse quarter order MUST emit deterministically sorted Parquet & unlink shards!
    valid_rp = tmp_path / "good-receipt.json"
    valid_rp.write_text(json.dumps(base_receipt))
    zips = _quarter_zips()
    url_map = {
        dera_quarter_url("forms345", "2025q3"): zips["forms345"],
        dera_quarter_url("forms345", "2025q4"): zips["forms345"],
    }

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, headers={"content-type": "application/zip"}, content=url_map[str(request.url)])

    bf_dir = tmp_path / "sorted-backfill"
    _art, _ev, counts = pipeline.run_backfill(
        {"forms345": ["2025q4", "2025q3"]},
        bf_dir,
        canary_receipt_path=valid_rp,
        user_agent=DEFAULT_USER_AGENT,
        min_request_interval_seconds=0.0,
        transport=httpx.MockTransport(handler),
        archive_root=tmp_path / "raw",
    )
    assert counts[transform.FORM345_OWNERS] == 2
    assert not (bf_dir / "shards").exists()
    rows = pq.read_table(bf_dir / "generation/sec_dera_form345_owners.parquet").to_pylist()
    assert [r["quarter"] for r in rows] == ["2025q3", "2025q4"]


def test_formd_early_exit_closes_lazy_issuer_stream(tmp_path, monkeypatch):
    from spicy_docs.sources import sec_dera_bulk as reader

    path = tmp_path / "early.zip"
    path.write_bytes(_quarter_zips()["formd"])
    streams = []
    original = reader.iter_dera_tsv_rows

    def track(*args):
        stream = original(*args)
        streams.append(stream)  # Retain a reference so garbage collection cannot close it for us.
        return stream

    monkeypatch.setattr(reader, "iter_dera_tsv_rows", track)
    rows = transform.iter_extract_quarter_rows(
        "formd", "2026q2", path, source_sha256="fixture", source_url="https://example.test/",
        observed_at="2026-04-22T00:00:00Z",
    )
    next(rows)
    assert streams[0].gi_frame is not None
    rows.close()
    assert streams[0].gi_frame is None
