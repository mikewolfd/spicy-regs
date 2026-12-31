"""Unit tests for SEC FOIA Form ADV transform, pipeline, privacy wall, and ODCS fragment parity."""

from __future__ import annotations

import io
import json
from collections import namedtuple
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile

import pyarrow.parquet as pq
import pytest

from spicy_docs.sources.sec_foia_adv import SecFoiaAdvError, SecFoiaDiskHeadroomError
from spicy_regs.odcs_contracts import build_family_contract, validate_odcs_v320_contract
from spicy_regs.pipelines import sec_foia_adv as pipeline
from spicy_regs.transforms import build_sec_foia_adv as transform

_DiskUsage = namedtuple("_DiskUsage", "total used free")


def _write_zip(path: Path, members: dict[str, bytes]) -> Path:
    buf = io.BytesIO()
    with ZipFile(buf, "w", compression=ZIP_DEFLATED) as zf:
        for name, data in members.items():
            zf.writestr(name, data)
    path.write_bytes(buf.getvalue())
    return path


def _fixtures(tmp_path: Path) -> tuple[Path, Path]:
    base = _write_zip(
        tmp_path / "IA_ADV_Base_A_20260401.zip",
        {
            "IA_ADV_Base_A_20260401.csv": (
                b"Organization CRD#,SEC#,Primary Business Name,Legal Name,1D,1N,Main Office City,Main Office State,Main Office Country,Date Submitted\n"
                b"104518,801-48408,Acme Advisers,Acme Advisers LLC,0000123456,5493001KJTIIGC8Y1R12,New York,NY,US,2026-03-31\n"
                b"288378,802-74518,Summit Ventures,Summit Ventures LP,,,San Francisco,CA,US,2026-03-15\n"
            )
        },
    )
    sched = _write_zip(
        tmp_path / "IA_Schedule_A_B_20260401.zip",
        {
            "IA_Schedule_A_20260401.csv": (
                b"Organization CRD#,SEC#,Owner Name,DE/FE/I,Title or Status,Date Status Acquired,Ownership Code,Control Person,CRD#\n"
                b"104518,801-48408,Acme Parent Corp,DE,Parent,01/2020,E,Y,107105\n"
                b"104518,801-48408,Jane Individual Owner,I,Managing Member,01/2020,D,Y,5555555\n"
                b"288378,802-74518,Summit Offshore GP,FE,General Partner,06/2021,C,Y,\n"
            ),
            "IA_Schedule_B_20260401.csv": (
                b"Organization CRD#,SEC#,Indirect Owner Name,DE/FE/I,Entity in Which Interest is Owned,Status,Date Status Acquired,Ownership Code,Control Person,CRD#\n"
                b"104518,801-48408,Acme Ultimate Holdings,DE,Acme Parent Corp,Shareholder,01/2018,E,Y,\n"
                b"104518,801-48408,John Natural Person,I,Acme Parent Corp,Trustee,01/2018,B,N,6666666\n"
            ),
        },
    )
    return base, sched


def test_build_foia_adv_generation_enforces_privacy_wall_and_odcs_fragment(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr(
        "spicy_docs.sources.sec_foia_adv.shutil.disk_usage",
        lambda _p: _DiskUsage(100 * 1024**3, 70 * 1024**3, 30 * 1024**3),
    )
    base_zip, sched_zip = _fixtures(tmp_path)
    out = tmp_path / "out"
    artifact, evidence_dir, counts = pipeline.build_from_local_zips(
        base_zips=[(base_zip, "https://www.sec.gov/foia/docs/IA_ADV_Base_A_20260401.zip")],
        schedule_ab_zips=[(sched_zip, "https://www.sec.gov/foia/docs/IA_Schedule_A_B_20260401.zip")],
        output_dir=out,
        archive_root=tmp_path / "raw",
    )
    assert artifact.root["spec"]["family"] == "sec-foia-adv"
    assert evidence_dir.joinpath("artifact.json").is_file()
    assert counts == {"sec_adv_firms": 2, "sec_adv_schedule_a": 3, "sec_adv_schedule_b": 2}

    sched_a_rows = pq.read_table(out / "generation/sec_adv_schedule_a.parquet").to_pylist()
    indiv_a = [r for r in sched_a_rows if r["owner_type_code"] == "I"]
    assert len(indiv_a) == 1
    assert indiv_a[0]["owner_org_name"] is None
    assert indiv_a[0]["owner_crd_number"] is None
    assert indiv_a[0]["is_natural_person"] is True
    assert indiv_a[0]["audience"] == "internal_evidence_only"

    sched_b_rows = pq.read_table(out / "generation/sec_adv_schedule_b.parquet").to_pylist()
    indiv_b = [r for r in sched_b_rows if r["owner_type_code"] == "I"]
    assert len(indiv_b) == 1
    assert indiv_b[0]["owner_org_name"] is None
    assert indiv_b[0]["audience"] == "internal_evidence_only"

    # Verify fragments/stream_3c_meta.json builds a valid ODCS v3.2.0 contract matching physical Parquet schemas!
    frag = json.loads((Path(__file__).resolve().parents[1] / "fragments/stream_3c_meta.json").read_text())
    contract = build_family_contract(
        "sec-foia-adv",
        frag["odcs_contracts_family_tables"]["sec-foia-adv"],
        frag["table_metadata_additions"],
        verified_parquet_schemas=transform.SCHEMAS,
    )
    assert validate_odcs_v320_contract(contract) == []


def test_foia_adv_refuses_missing_schedule_b_and_low_disk(tmp_path: Path, monkeypatch) -> None:
    bad_sched = _write_zip(
        tmp_path / "only_a.zip",
        {
            "IA_Schedule_A_20260401.csv": (
                b"Organization CRD#,SEC#,Owner Name,DE/FE/I,Title or Status,Date Status Acquired,Ownership Code,Control Person,CRD#\n"
                b"104518,801-48408,Acme Parent Corp,DE,Parent,01/2020,E,Y,107105\n"
            )
        },
    )
    monkeypatch.setattr(
        "spicy_docs.sources.sec_foia_adv.shutil.disk_usage",
        lambda _p: _DiskUsage(100 * 1024**3, 85 * 1024**3, 15 * 1024**3),
    )
    with pytest.raises(SecFoiaDiskHeadroomError, match="20.00 GiB"):
        pipeline.build_from_local_zips(
            base_zips=[],
            schedule_ab_zips=[(bad_sched, "https://www.sec.gov/foia/docs/IA_Schedule_A_B_20260401.zip")],
            output_dir=tmp_path / "low",
            archive_root=tmp_path / "raw",
        )

    monkeypatch.setattr(
        "spicy_docs.sources.sec_foia_adv.shutil.disk_usage",
        lambda _p: _DiskUsage(100 * 1024**3, 70 * 1024**3, 30 * 1024**3),
    )
    with pytest.raises(SecFoiaAdvError, match="Schedule A .* or Schedule B"):
        pipeline.build_from_local_zips(
            base_zips=[],
            schedule_ab_zips=[(bad_sched, "https://www.sec.gov/foia/docs/IA_Schedule_A_B_20260401.zip")],
            output_dir=tmp_path / "missing-b",
            archive_root=tmp_path / "raw",
        )


def test_foia_adv_normalizes_filing_dates_to_iso_and_preserves_unparseable(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr(
        "spicy_docs.sources.sec_foia_adv.shutil.disk_usage",
        lambda _p: _DiskUsage(100 * 1024**3, 70 * 1024**3, 30 * 1024**3),
    )
    base_zip = _write_zip(
        tmp_path / "IA_ADV_Base_A_20260501.zip",
        {
            "IA_ADV_Base_A_20260501.csv": (
                b"Organization CRD#,SEC#,Primary Business Name,Legal Name,1D,1N,Main Office City,Main Office State,Main Office Country,Date Submitted\n"
                b"104518,801-48408,US Date,US Date LLC,,,New York,NY,US,3/5/2026\n"
                b"288378,802-74518,US Datetime,US Datetime LP,,,San Francisco,CA,US,03/31/2026 12:00:00 AM\n"
                b"300001,801-11111,ISO Date,ISO Date LLC,,,Boston,MA,US,2026-04-10T08:15:00Z\n"
                b"300002,801-22222,Bad Date,Bad Date LLC,,,Chicago,IL,US,not-a-date\n"
                b"300003,801-33333,Blank Date,Blank Date LLC,,,Austin,TX,US,\n"
                b"300004,801-44444,Trailing Garbage,Trailing Garbage LLC,,,Seattle,WA,US,01/05/2025 garbage\n"
                b"300005,801-55555,Space Date,Space Date LLC,,,Denver,CO,US,   \n"
                b"300006,801-66666,Invalid Clock,Invalid Clock LLC,,,Denver,CO,US,04/15/2026 13:00:00 PM\n"
                b"300007,801-77777,Clock,Clock LLC,,,Denver,CO,US,04/15/2026 13:00:00\n"
            )
        },
    )
    _, sched_zip = _fixtures(tmp_path)
    out = tmp_path / "out-dates"
    pipeline.build_from_local_zips(
        base_zips=[(base_zip, "https://www.sec.gov/foia/docs/IA_ADV_Base_A_20260501.zip")],
        schedule_ab_zips=[(sched_zip, "https://www.sec.gov/foia/docs/IA_Schedule_A_B_20260401.zip")],
        output_dir=out,
        archive_root=tmp_path / "raw",
    )
    by_crd = {r["crd_number"]: r for r in pq.read_table(out / "generation/sec_adv_firms.parquet").to_pylist()}
    assert by_crd["104518"]["filing_date"] == "2026-03-05"
    assert json.loads(by_crd["104518"]["source_locator_json"])["raw_filing_date"] == "3/5/2026"
    assert by_crd["288378"]["filing_date"] == "2026-03-31"
    assert json.loads(by_crd["288378"]["source_locator_json"])["raw_filing_date"] == "03/31/2026 12:00:00 AM"
    assert by_crd["300001"]["filing_date"] == "2026-04-10"
    assert json.loads(by_crd["300001"]["source_locator_json"])["raw_filing_date"] == "2026-04-10T08:15:00Z"
    assert by_crd["300002"]["filing_date"] == "not-a-date"
    assert "raw_filing_date" not in json.loads(by_crd["300002"]["source_locator_json"])
    assert by_crd["300003"]["filing_date"] is None
    assert "raw_filing_date" not in json.loads(by_crd["300003"]["source_locator_json"])
    assert by_crd["300004"]["filing_date"] == "01/05/2025 garbage"
    assert "raw_filing_date" not in json.loads(by_crd["300004"]["source_locator_json"])
    assert by_crd["300005"]["filing_date"] is None
    assert "raw_filing_date" not in json.loads(by_crd["300005"]["source_locator_json"])
    assert by_crd["300006"]["filing_date"] == "04/15/2026 13:00:00 PM"
    assert "raw_filing_date" not in json.loads(by_crd["300006"]["source_locator_json"])
    assert by_crd["300007"]["filing_date"] == "2026-04-15"
    assert json.loads(by_crd["300007"]["source_locator_json"])["raw_filing_date"] == "04/15/2026 13:00:00"
