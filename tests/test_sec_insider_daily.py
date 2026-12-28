"""The days after the last quarterly file are read once, kept between runs and replaced by the SEC's own file."""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import httpx
import pyarrow.parquet as pq
import pytest
from tests.test_sec_insider_trades import quarter, trade

from spicy_regs.pipelines.sec_insider_daily import SecClient, last_day_held, listed_days, main, read_new_days
from spicy_regs.pipelines.sec_insider_trades import build

SALE, FIX, NOTE = "0000000009-23-000001", "0000000009-23-000002", "0000000009-23-000003"
HEAD = "Description: Master Index\n\nCIK|Company Name|Form Type|Date Filed|File Name\n-----\n"


def report(form="4", *, shares="100", price="<value>5.50</value>", original="", owners=1) -> bytes:
    owner = """<reportingOwner><reportingOwnerId><rptOwnerCik>000000000{n}</rptOwnerCik>
        <rptOwnerName>DOE &amp; {n}</rptOwnerName></reportingOwnerId>
        <reportingOwnerAddress><rptOwnerStreet1>1 Home Rd</rptOwnerStreet1></reportingOwnerAddress>
        <reportingOwnerRelationship><isDirector>1</isDirector><isOfficer>true</isOfficer>
        <isTenPercentOwner>0</isTenPercentOwner><officerTitle>CFO</officerTitle></reportingOwnerRelationship>
        </reportingOwner>"""
    return f"""<SEC-DOCUMENT>x
<TYPE>{form}
<TEXT>
<XML>
<?xml version="1.0"?>
<ownershipDocument><documentType>{form}</documentType>
<dateOfOriginalSubmission>{original}</dateOfOriginalSubmission>
<issuer><issuerCik>0000320193</issuerCik><issuerName>Apple Inc.</issuerName>
<issuerTradingSymbol>AAPL</issuerTradingSymbol></issuer>
{"".join(owner.format(n=n) for n in range(1, owners + 1))}
<aff10b5One>1</aff10b5One>
<nonDerivativeTable><nonDerivativeTransaction>
<securityTitle><value>Ordinary Shares</value></securityTitle>
<transactionDate><value>2023-04-03-05:00</value></transactionDate>
<transactionCoding><transactionFormType>4</transactionFormType><transactionCode>S</transactionCode></transactionCoding>
<transactionAmounts><transactionShares><value>{shares}</value></transactionShares>
<transactionPricePerShare>{price}<footnoteId id="F1"/></transactionPricePerShare>
<transactionAcquiredDisposedCode><value>D</value></transactionAcquiredDisposedCode></transactionAmounts>
<postTransactionAmounts><sharesOwnedFollowingTransaction><value>900</value></sharesOwnedFollowingTransaction></postTransactionAmounts>
<ownershipNature><directOrIndirectOwnership><value>I</value></directOrIndirectOwnership>
<natureOfOwnership><value>By
	trust</value></natureOfOwnership></ownershipNature>
</nonDerivativeTransaction></nonDerivativeTable>
<footnotes><footnote id="F1">Price per ADS.</footnote></footnotes>
</ownershipDocument>
</XML>
</TEXT>""".encode()


def line(accession: str, form: str, day: str, cik: str = "320193") -> str:
    return f"{cik}|APPLE INC|{form}|{day}|edgar/data/{cik}/{accession}.txt\n"


class Sec:
    """Answers like sec.gov, and remembers what was asked."""

    def __init__(self, files: dict[str, bytes]):
        self.files, self.asked = files, []

    def client(self) -> SecClient:
        def answer(request: httpx.Request) -> httpx.Response:
            self.asked.append(request.url.path.removeprefix("/Archives/edgar/"))
            body = self.files.get(self.asked[-1])
            return httpx.Response(404) if body is None else httpx.Response(200, content=body)

        return SecClient(transport=httpx.MockTransport(answer), interval=0, sleep=lambda _: None)


def folder_list(*days: str) -> bytes:
    names = [f"{kind}.{day}.idx" for day in days for kind in ("form", "master")]
    return json.dumps({"directory": {"item": [{"name": name} for name in names]}}).encode()


@pytest.fixture
def sec() -> Sec:
    first = (
        line(SALE, "4", "20230404") + line(SALE, "4", "20230404", "1") + line("0000000009-23-000009", "3", "20230404")
    )
    return Sec(
        {
            "daily-index/2023/QTR2/index.json": folder_list("20230404", "20230405", "20230406"),
            "daily-index/2023/QTR2/master.20230404.idx": (HEAD + first).encode(),
            "daily-index/2023/QTR2/master.20230405.idx": (HEAD + line(FIX, "4/A", "20230405")).encode(),
            f"data/320193/{SALE}.txt": report(owners=2),
            f"data/320193/{FIX}.txt": report("4/A", shares="120", original="2023-04-04"),
        }
    )


def first_quarter(folder: Path) -> None:
    accession = "0000000001-23-000001"
    quarter(
        folder,
        "2023q1",
        [(accession, "12-MAR-2023", "", "4", "320193", "Apple Inc.", "AAPL", "0")],
        [(accession, "9", "OLD JANE", "Officer", "CFO", "", "1 Home Rd")],
        [trade(accession, "1", date="10-MAR-2023")],
    )


def test_days_are_read_once_and_kept_until_the_quarterly_file_replaces_them(tmp_path, sec):
    files = tmp_path / "files"
    first_quarter(files)
    read = read_new_days(tmp_path / "day1", date(2023, 3, 31), date(2023, 4, 5), minutes=1, client=sec.client())
    assert [(day["day"], day["reports"], day["trades"]) for day in read] == [("2023-04-04", 1, 1)]
    assert sec.asked.count(f"data/320193/{SALE}.txt") == 1

    build(files, tmp_path / "one", days=tmp_path / "day1", archive_root=tmp_path / "raw")
    published = tmp_path / "one/generation/sec_insider_trades.parquet"
    row = next(row for row in pq.read_table(published).to_pylist() if row["accession"] == SALE)
    assert (row["trade_date"], row["filing_date"], row["quarter"]) == ("2023-04-03", "2023-04-04", "2023q2")
    assert (row["shares"], row["price_per_share"], row["shares_owned_after"]) == (100, 5.5, 900)
    assert (row["owner_name"], row["owner_count"], row["other_owner_names"]) == ("DOE & 1", 2, "DOE & 2")
    assert (row["owner_relationship"], row["owner_title"]) == ("Director,Officer", "CFO")
    assert (row["ownership"], row["nature_of_ownership"]) == ("I", "By trust")
    assert row["is_planned_10b5_1"] is True and row["price_may_be_per_depositary_share"] is True
    assert row["source_url"].endswith(f"/data/320193/{SALE}.txt") and row["is_restated"] is False
    assert "Home Rd" not in str(row)

    # The next run starts after the published days, keeps their rows and finds the correction of one of them.
    assert last_day_held(published, "2023q1") == date(2023, 4, 4)
    read_new_days(tmp_path / "day2", date(2023, 4, 4), date(2023, 4, 6), minutes=1, client=sec.client())
    build(files, tmp_path / "two", days=tmp_path / "day2", published=published, archive_root=tmp_path / "raw")
    published = tmp_path / "two/generation/sec_insider_trades.parquet"
    rows = {row["accession"]: row for row in pq.read_table(published).to_pylist()}
    assert len(rows) == 3
    assert rows[SALE]["is_restated"] is True and rows[FIX]["is_restated"] is False
    assert rows[FIX]["original_filing_date"] == "2023-04-04"

    # The SEC's own file for the quarter takes the place of the days.
    quarter(
        files,
        "2023q2",
        [(NOTE, "04-APR-2023", "", "4", "320193", "Apple Inc.", "AAPL", "0")],
        [(NOTE, "9", "OLD JANE", "Officer", "CFO", "", "1 Home Rd")],
        [trade(NOTE, "1", date="03-APR-2023")],
    )
    assert last_day_held(published, "2023q2") == date(2023, 6, 30)
    build(files, tmp_path / "three", published=published, archive_root=tmp_path / "raw")
    rows = pq.read_table(tmp_path / "three/generation/sec_insider_trades.parquet").to_pylist()
    assert {row["accession"] for row in rows} == {"0000000001-23-000001", NOTE}
    with pytest.raises(ValueError, match="already in"):
        build(files, tmp_path / "four", days=tmp_path / "day2", archive_root=tmp_path / "raw")


def test_a_few_unreadable_reports_are_named_and_many_stop_the_run(tmp_path, sec):
    sec.files[f"data/320193/{SALE}.txt"] = report(price="<value>about 5</value>")
    (day,) = read_new_days(tmp_path / "few", date(2023, 4, 3), date(2023, 4, 5), minutes=1, client=sec.client())
    assert day["reports"] == 0 and "about 5" in str(day["unreadable"])
    lines = "".join(line(f"0000000009-23-00001{n}", "4", "20230404") for n in range(5))
    sec.files["daily-index/2023/QTR2/master.20230404.idx"] = (HEAD + lines).encode()
    with pytest.raises(RuntimeError, match="5 of 5 reports"):
        read_new_days(tmp_path / "many", date(2023, 4, 3), date(2023, 4, 5), minutes=1, client=sec.client())


def test_a_run_out_of_time_stops_between_days_and_a_refusal_stops_at_once(tmp_path, sec):
    assert read_new_days(tmp_path / "none", date(2023, 4, 3), date(2023, 4, 7), minutes=-1, client=sec.client()) == []
    # A new year starts without a folder for its first quarter.
    assert listed_days(sec.client(), date(2023, 4, 5), date(2023, 7, 2)) == [date(2023, 4, 6)]
    refused = SecClient(transport=httpx.MockTransport(lambda _: httpx.Response(403)), interval=0)
    with pytest.raises(RuntimeError, match="answered 403"):
        refused.get("https://www.sec.gov/")


def test_the_command_reads_the_days_after_the_newest_quarter(tmp_path, sec, monkeypatch):
    first_quarter(tmp_path / "files")
    monkeypatch.setattr("spicy_regs.pipelines.sec_insider_daily.SecClient", sec.client)
    monkeypatch.setattr("spicy_regs.pipelines.sec_insider_daily.listed_days", lambda *_: [date(2023, 4, 4)])
    main(["--files", str(tmp_path / "files"), "--output-dir", str(tmp_path / "days")])
    assert [path.name for path in (tmp_path / "days").iterdir()] == ["20230404_form4.zip"]
