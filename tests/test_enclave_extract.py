"""Tests for opt-in private 0o600 SBA and FMCSA enclave Parquet extraction CLI."""

from __future__ import annotations

import json
import os
import stat
import subprocess
import sys
import zipfile
from pathlib import Path

import openpyxl
import pyarrow.parquet as pq
import pytest
from spicy_docs.sources import dot_epa_filtered, sba_loans

from spicy_regs.pipelines import enclave_extract

# Exact column keys consumed by spicyentities-v2 civic_loaders.py (load_sba / load_fmcsa).
_EXPECTED_SBA_LOADER_KEYS = {
    "BorrowerName",
    "BorrowerState",
    "LoanNumber",
    "BusinessType",
    "BorrowerAddress",
    "BorrowerCity",
    "BorrowerZip",
    "LoanAmount",
}
_EXPECTED_FMCSA_LOADER_KEYS = {
    "DOT_NUMBER",
    "LEGAL_NAME",
    "COMPANY_OFFICER_1",
    "COMPANY_OFFICER_2",
    "PHY_CITY",
    "PHY_STATE",
    "PHY_ZIP",
}


def test_enclave_schemas_match_spicy_docs_and_spicyentities_loader_keys() -> None:
    sba_schema = enclave_extract.sba_enclave_schema()
    fmcsa_schema = enclave_extract.fmcsa_enclave_schema()
    assert sba_schema.names == list(sba_loans._ENCLAVE_COLUMNS)
    assert _EXPECTED_SBA_LOADER_KEYS <= set(sba_schema.names)
    assert fmcsa_schema.names == list(dot_epa_filtered._FMCSA_ENCLAVE_FIELDS)
    assert set(fmcsa_schema.names) == _EXPECTED_FMCSA_LOADER_KEYS


def test_sba_csv_zip_and_xlsx_extract_private_0o600_sidecars(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    csv_text = (
        "LoanNumber,BorrowerName,BorrowerAddress,BorrowerCity,BorrowerState,BorrowerZip,"
        "BusinessType,LoanAmount,UnreviewedExtra\n"
        "1001,Jane Example Sole Prop,10 Maple Ave,Springfield,IL,62701,Sole Proprietorship,25000.00,drop-me\n"
    )
    csv_path = tmp_path / "sba.csv"
    csv_path.write_text(csv_text, encoding="utf-8")

    # CSV happy path via CLI main()
    csv_enclave = tmp_path / "enclave-csv"
    public_dir = tmp_path / "public"
    enclave_extract.main(
        [
            "sba",
            "--input",
            str(csv_path),
            "--enclave-output",
            str(csv_enclave),
            "--public-output",
            str(public_dir),
        ]
    )
    summary = json.loads(capsys.readouterr().out)
    assert summary == {
        "classification": "enclave_private",
        "columnCount": len(sba_loans._ENCLAVE_COLUMNS),
        "dataset": "sba",
        "filename": "sba_enclave.parquet",
        "mode": "0o600",
        "rowCount": 1,
    }
    assert str(Path.home()) not in json.dumps(summary)
    assert str(tmp_path) not in json.dumps(summary)

    out_file = csv_enclave / "sba_enclave.parquet"
    assert stat.S_IMODE(os.lstat(csv_enclave).st_mode) == 0o700
    assert stat.S_IMODE(os.lstat(out_file).st_mode) == 0o600
    assert pq.read_schema(out_file).names == list(sba_loans._ENCLAVE_COLUMNS)
    rows = pq.read_table(out_file).to_pylist()
    assert len(rows) == 1
    assert rows[0]["LoanNumber"] == "1001"
    assert rows[0]["BorrowerName"] == "Jane Example Sole Prop"
    assert rows[0]["BorrowerAddress"] == "10 Maple Ave"
    assert rows[0]["BorrowerZip"] == "62701"
    assert rows[0]["LoanAmount"] == "25000.00"
    assert rows[0]["BorrName"] is None
    assert b"drop-me" not in out_file.read_bytes()

    # ZIP happy path (multiple CSV members streamed without unpacking)
    zip_path = tmp_path / "sba.zip"
    with zipfile.ZipFile(zip_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("part1.csv", csv_text)
        zf.writestr(
            "part2.csv",
            "LoanNumber,BorrowerName,BorrowerState,LoanAmount\n"
            "1002,Acme Holdings LLC,TX,50000.00\n",
        )
    zip_enclave = tmp_path / "enclave-zip"
    zip_summary = enclave_extract.extract_sba_enclave(zip_path, zip_enclave)
    assert zip_summary["rowCount"] == 2
    zip_out = zip_enclave / "sba_enclave.parquet"
    assert stat.S_IMODE(os.lstat(zip_out).st_mode) == 0o600
    zip_rows = pq.read_table(zip_out).to_pylist()
    assert [r["LoanNumber"] for r in zip_rows] == ["1001", "1002"]

    # XLSX happy path (FY22 disaster header on row 5)
    xlsx_path = tmp_path / "sba.xlsx"
    wb = openpyxl.Workbook()
    ws = wb.active
    assert ws is not None
    ws.title = "FY22_DATA"
    for _ in range(4):
        ws.append(["Banner"])
    ws.append(["SBA Disaster Number", "Damaged Property City", "Damaged Property State Code", "Total Approved Loan Amount", "IgnoreCol"])
    ws.append(["D-900", "Austin", "TX", 75000, "secret-extra"])
    wb.save(xlsx_path)

    xlsx_enclave = tmp_path / "enclave-xlsx"
    xlsx_summary = enclave_extract.extract_sba_enclave(xlsx_path, xlsx_enclave, sheet="FY22_DATA", header_row=5)
    assert xlsx_summary["rowCount"] == 1
    xlsx_out = xlsx_enclave / "sba_enclave.parquet"
    assert stat.S_IMODE(os.lstat(xlsx_out).st_mode) == 0o600
    xlsx_rows = pq.read_table(xlsx_out).to_pylist()
    assert xlsx_rows[0]["SBA Disaster Number"] == "D-900"
    assert xlsx_rows[0]["Damaged Property City"] == "Austin"
    assert xlsx_rows[0]["Total Approved Loan Amount"] == "75000"
    assert b"secret-extra" not in xlsx_out.read_bytes()


def test_fmcsa_extract_private_0o600_sidecar_and_exact_seven_columns(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    csv_path = tmp_path / "fmcsa.csv"
    csv_path.write_text(
        "DOT_NUMBER,LEGAL_NAME,COMPANY_OFFICER_1,COMPANY_OFFICER_2,PHY_CITY,PHY_STATE,PHY_ZIP,EMAIL_ADDRESS\n"
        "123456,Example Freight LLC,Alice Example,Bob Example,Columbus,OH,43215,drop@example.org\n",
        encoding="utf-8",
    )
    enclave_dir = tmp_path / "fmcsa-enclave"
    enclave_extract.main(["fmcsa", "--input", str(csv_path), "--enclave-output", str(enclave_dir)])
    summary = json.loads(capsys.readouterr().out)
    assert summary == {
        "classification": "enclave_private",
        "columnCount": 7,
        "dataset": "fmcsa",
        "filename": "fmcsa_officers_enclave.parquet",
        "mode": "0o600",
        "rowCount": 1,
    }
    assert str(Path.home()) not in json.dumps(summary)
    out_file = enclave_dir / "fmcsa_officers_enclave.parquet"
    assert stat.S_IMODE(os.lstat(enclave_dir).st_mode) == 0o700
    assert stat.S_IMODE(os.lstat(out_file).st_mode) == 0o600
    rows = pq.read_table(out_file).to_pylist()
    assert rows == [
        {
            "DOT_NUMBER": "123456",
            "LEGAL_NAME": "Example Freight LLC",
            "COMPANY_OFFICER_1": "Alice Example",
            "COMPANY_OFFICER_2": "Bob Example",
            "PHY_CITY": "Columbus",
            "PHY_STATE": "OH",
            "PHY_ZIP": "43215",
        }
    ]
    assert b"drop@example.org" not in out_file.read_bytes()


def test_enclave_extract_rejects_insecure_overlapping_and_home_dirs(tmp_path: Path) -> None:
    csv_path = tmp_path / "fmcsa.csv"
    csv_path.write_text("DOT_NUMBER,LEGAL_NAME\n1,Test Carrier\n", encoding="utf-8")

    # Pre-existing 0o755 directory refused
    insecure = tmp_path / "insecure"
    insecure.mkdir(mode=0o755)
    os.chmod(insecure, 0o755)
    with pytest.raises(ValueError, match="0o700") as exc_insecure:
        enclave_extract.extract_fmcsa_enclave(csv_path, insecure)
    assert str(Path.home()) not in str(exc_insecure.value)
    assert str(insecure) not in str(exc_insecure.value)

    # $HOME and / refused
    for forbidden in (Path.home(), Path("/")):
        with pytest.raises(ValueError, match="home or root") as exc_forb:
            enclave_extract.extract_fmcsa_enclave(csv_path, forbidden)
        assert str(Path.home()) not in str(exc_forb.value)

    # Overlapping public dir refused
    pub = tmp_path / "public"
    with pytest.raises(ValueError, match="overlap") as exc_overlap:
        enclave_extract.extract_fmcsa_enclave(csv_path, pub / "nested", public_dirs=(pub,))
    assert str(Path.home()) not in str(exc_overlap.value)
    assert str(pub) not in str(exc_overlap.value)

    # Symlink directory refused
    real_dir = tmp_path / "real"
    real_dir.mkdir(mode=0o700)
    os.chmod(real_dir, 0o700)
    link_dir = tmp_path / "link"
    link_dir.symlink_to(real_dir)
    with pytest.raises(ValueError, match="symlink") as exc_link:
        enclave_extract.extract_fmcsa_enclave(csv_path, link_dir)
    assert str(Path.home()) not in str(exc_link.value)


def test_enclave_extract_rejects_excessive_header_and_unsafe_archives_cleanly(tmp_path: Path) -> None:
    wide_cols = [f"COL{i}" for i in range(1025)]
    wide_sba = tmp_path / "wide_sba.csv"
    wide_sba.write_text(",".join(wide_cols) + "\n" + ",".join(["x"] * 1025) + "\n", encoding="utf-8")
    sba_dir = tmp_path / "wide-sba-out"
    with pytest.raises(ValueError, match="header"):
        enclave_extract.extract_sba_enclave(wide_sba, sba_dir)
    assert not list(sba_dir.iterdir())

    wide_fmcsa = tmp_path / "wide_fmcsa.csv"
    wide_fmcsa.write_text(",".join(wide_cols) + "\n" + ",".join(["x"] * 1025) + "\n", encoding="utf-8")
    fmcsa_dir = tmp_path / "wide-fmcsa-out"
    with pytest.raises(ValueError, match="header"):
        enclave_extract.extract_fmcsa_enclave(wide_fmcsa, fmcsa_dir)
    assert not list(fmcsa_dir.iterdir())

    bad_zip = tmp_path / "bad.zip"
    with zipfile.ZipFile(bad_zip, "w") as zf:
        zf.writestr("notes.txt", "not csv")
    bad_zip_dir = tmp_path / "bad-zip-out"
    with pytest.raises(ValueError, match="unrecognized SBA archive member"):
        enclave_extract.extract_sba_enclave(bad_zip, bad_zip_dir)
    assert not list(bad_zip_dir.iterdir())

    # XLSX containing a DTD declaration fails closed before openpyxl parses it
    clean_xlsx = tmp_path / "clean.xlsx"
    wb = openpyxl.Workbook()
    wb.save(clean_xlsx)
    dtd_xlsx = tmp_path / "dtd.xlsx"
    with zipfile.ZipFile(clean_xlsx, "r") as src_zf, zipfile.ZipFile(dtd_xlsx, "w") as dst_zf:
        for info in src_zf.infolist():
            body = src_zf.read(info.filename)
            if info.filename == "xl/workbook.xml":
                body = b'<?xml version="1.0"?><!DOCTYPE x [<!ENTITY e "1">]>' + body.replace(
                    b'<?xml version="1.0"?>', b""
                )
            dst_zf.writestr(info, body)
    dtd_dir = tmp_path / "dtd-out"
    with pytest.raises(ValueError, match="unsafe workbook XML"):
        enclave_extract.extract_sba_enclave(dtd_xlsx, dtd_dir, sheet=0, header_row=1)
    assert not list(dtd_dir.iterdir())


def test_enclave_extract_scrubs_unreadable_input_paths_and_tightens_sheet_parsing(tmp_path: Path) -> None:
    assert enclave_extract._parse_sheet("0") == 0
    assert enclave_extract._parse_sheet(2) == 2
    assert enclave_extract._parse_sheet("²") == "²"
    with pytest.raises(ValueError, match="sheet selector"):
        enclave_extract._parse_sheet(True)

    if os.geteuid() != 0:
        unreadable = tmp_path / "unreadable_sba.csv"
        unreadable.write_text("LoanNumber,BorrowerName\n1,Hidden\n", encoding="utf-8")
        os.chmod(unreadable, 0o000)
        out_dir = tmp_path / "unreadable-out"
        try:
            with pytest.raises(ValueError, match="Could not open enclave input file") as exc:
                enclave_extract.extract_sba_enclave(unreadable, out_dir)
            assert str(tmp_path) not in str(exc.value)
            assert str(Path.home()) not in str(exc.value)
            assert not list(out_dir.iterdir())
        finally:
            os.chmod(unreadable, 0o600)


def test_enclave_extract_cli_help_has_no_formatting_errors() -> None:
    for sub in ([], ["sba"], ["fmcsa"]):
        proc = subprocess.run(
            [sys.executable, "-m", "spicy_regs.pipelines.enclave_extract", *sub, "--help"],
            check=True,
            capture_output=True,
            text=True,
        )
        assert "%" not in proc.stdout
        assert "extract-civic-enclave" in proc.stdout
