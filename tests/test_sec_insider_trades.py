"""Insider trades keep one row per reported trade, find corrections and never read home addresses."""

from __future__ import annotations

from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile

import pyarrow.parquet as pq
import pytest

from spicy_regs.pipelines.sec_insider_trades import build

SUBMISSION = (
    "ACCESSION_NUMBER\tFILING_DATE\tDATE_OF_ORIG_SUB\tDOCUMENT_TYPE\tISSUERCIK\tISSUERNAME\tISSUERTRADINGSYMBOL"
)
OWNER = (
    "ACCESSION_NUMBER\tRPTOWNERCIK\tRPTOWNERNAME\tRPTOWNER_RELATIONSHIP\tRPTOWNER_TITLE\tRPTOWNER_TXT\tRPTOWNER_STREET1"
)
TRADE = (
    "ACCESSION_NUMBER\tNONDERIV_TRANS_SK\tSECURITY_TITLE\tTRANS_DATE\tTRANS_CODE\tTRANS_SHARES\tTRANS_PRICEPERSHARE\t"
    "TRANS_PRICEPERSHARE_FN\tTRANS_ACQUIRED_DISP_CD\tSHRS_OWND_FOLWNG_TRANS\tDIRECT_INDIRECT_OWNERSHIP\tNATURE_OF_OWNERSHIP"
)
A, B, C, TEST = "0000000001-23-000001", "0000000001-23-000002", "0000000001-23-000003", "0000000001-23-700001"


def quarter(folder: Path, name: str, submissions, owners, trades, *, notes=(), planned: bool = True) -> None:
    folder.mkdir(exist_ok=True)
    header = SUBMISSION + ("\tAFF10B5ONE" if planned else "")
    with ZipFile(folder / f"{name}_form345.zip", "w", ZIP_DEFLATED) as archive:
        for member, head, rows in (
            ("SUBMISSION", header, submissions),
            ("REPORTINGOWNER", OWNER, owners),
            ("NONDERIV_TRANS", TRADE, trades),
            ("FOOTNOTES", "ACCESSION_NUMBER\tFOOTNOTE_ID\tFOOTNOTE_TXT", notes),
        ):
            archive.writestr(f"{member}.tsv", "\n".join([head, *("\t".join(row) for row in rows)]) + "\n")


def trade(
    accession: str,
    number: str,
    date="10-MAY-2023",
    code="S",
    shares="100.0",
    price="5.5",
    note="",
    title='"Common ""A"" Stock"',
):
    return (accession, number, title, date, code, shares, price, note, "D", "900.0", "D", "")


def sample(folder: Path) -> None:
    quarter(
        folder,
        "2023q1",
        [("0000000001-23-000000", "02-JAN-2023", "", "4", "320193", "Apple Inc.", "AAPL")],
        [("0000000001-23-000000", "9", "DOE JANE", "Officer", "CFO", "", "1 Home Rd")],
        [trade("0000000001-23-000000", "1", date="01-JAN-0023")],
        planned=False,
    )
    quarter(
        folder,
        "2023q2",
        [
            (A, "12-MAY-2023", "", "4", "0000320193", "Apple Inc.", "AAPL", "1"),
            (B, "15-MAY-2023", "12-MAY-2023", "4/A", "0000320193", "Apple Inc.", "AAPL", "true"),
            (C, "12-MAY-2023", "", "4", "0000000002", "Other Co", "", "0"),
            (TEST, "12-MAY-2023", "", "4", "0000000002", "Other Co", "", "0"),
        ],
        [
            (A, "9", "DOE JANE", "Officer", "CFO", "", "1 Home Rd"),
            (B, "9", "DOE JANE", "Officer", "CFO", "", "1 Home Rd"),
            (C, "7", "Fund LP", "TenPercentOwner", "", "", "2 Home Rd"),
            (C, "8", "Fund GP LLC", "TenPercentOwner", "", "", "2 Home Rd"),
            (TEST, "7", "Fund LP", "TenPercentOwner", "", "", "2 Home Rd"),
        ],
        [
            trade(A, "2"),
            trade(A, "3", shares="50.0", price="6.0"),
            trade(B, "4", shares="120.0"),
            trade(C, "5", code="P", price=""),
            trade(TEST, "6"),
            trade(C, "7", code="P", note="F1, F2"),
            trade(C, "8", code="P", note="F1, F2", title="American Depositary Shares"),
            trade(C, "9", code="P", note="F1"),
        ],
        notes=[(C, "F1", "A weighted average."), (C, "F2", '"Price per ADS (""ADS""). Each is 43,200 shares."')],
    )


def test_build_keeps_each_trade_and_marks_the_corrected_one(tmp_path):
    sample(tmp_path / "files")
    artifact, _, count = build(tmp_path / "files", tmp_path / "out", archive_root=tmp_path / "raw")
    path = tmp_path / "out/generation/sec_insider_trades.parquet"
    rows = pq.read_table(path).to_pylist()
    assert artifact.pin.artifact_digest and count == len(rows) == 8
    assert [(row["issuer_cik"], row["trade_number"]) for row in rows] == [
        ("0000000002", 5), ("0000000002", 7), ("0000000002", 8), ("0000000002", 9), ("0000320193", 4), ("0000320193", 2), ("0000320193", 3), ("0000320193", 1)
    ]  # fmt: skip
    by_number = {row["trade_number"]: row for row in rows}
    assert {n for n, row in by_number.items() if row["is_restated"]} == {2}
    assert {n for n, row in by_number.items() if row["price_may_be_per_depositary_share"]} == {7}
    assert by_number[1]["trade_date"] is None and by_number[1]["is_planned_10b5_1"] is None
    assert by_number[4]["is_planned_10b5_1"] is True and by_number[4]["original_filing_date"] == "2023-05-12"
    fund = by_number[5]
    assert (fund["owner_name"], fund["owner_count"], fund["other_owner_names"]) == ("Fund LP", 2, "Fund GP LLC")
    assert fund["price_per_share"] is None and fund["is_planned_10b5_1"] is False
    assert by_number[2]["trade_date"] == "2023-05-10" and by_number[2]["security_title"] == 'Common "A" Stock'
    assert "Home Rd" not in str(rows)


def test_a_skipped_quarter_or_a_missing_column_stops_the_build(tmp_path):
    folder = tmp_path / "files"
    sample(folder)
    (folder / "2023q2_form345.zip").rename(folder / "2023q3_form345.zip")
    with pytest.raises(ValueError, match="skip a quarter"):
        build(folder, tmp_path / "gap", archive_root=tmp_path / "raw")
    (folder / "2023q3_form345.zip").unlink()
    with ZipFile(folder / "2023q1_form345.zip", "w") as archive:
        archive.writestr("SUBMISSION.tsv", "ACCESSION_NUMBER\n")
    with pytest.raises(ValueError, match="lacks"):
        build(folder, tmp_path / "bad", archive_root=tmp_path / "raw")


def test_suspect_trade_values_are_null_without_losing_filings_or_gifts(tmp_path):
    quarter(
        tmp_path / "files", "2023q2",
        [(A, "12-MAY-2023", "", "4", "0000000001", "Fixture", "FIX", "0")],
        [(A, "9", "Fixture", "Officer", "CFO", "", "")],
        [trade(A, "1", shares="0", price="5"), trade(A, "2", price="1000000.01"),
         trade(A, "3", price="1000000"), trade(A, "4", code="G", price="0")],
    )
    _, _, count = build(tmp_path / "files", tmp_path / "out", archive_root=tmp_path / "raw")
    rows = pq.read_table(tmp_path / "out/generation/sec_insider_trades.parquet").to_pylist()
    assert count == 4
    assert {r["trade_number"]: (r["shares"], r["price_per_share"]) for r in rows} == {
        1: (None, 5), 2: (100, None), 3: (100, 1000000), 4: (100, 0),
    }
