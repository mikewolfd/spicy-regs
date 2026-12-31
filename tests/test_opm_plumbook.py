"""Tests for OPM Plum Book spicy-regs transform and pipeline (SPA CSV/JSON + GovInfo PDF)."""

from __future__ import annotations

import json
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from spicy_regs.pipelines.opm_plumbook import build as build_plum_pipeline
from spicy_regs.pipelines.opm_plumbook import main as plum_main
from spicy_regs.transforms.build_opm_plumbook import TABLE, build_opm_plumbook, published_ids, with_departures
from tests.private_evidence import assert_private_originals

SPA_URL = "https://www.opm.gov/about-us/open-government/plum-reporting/plum-data-2024.csv"
PDF_URL = "https://www.govinfo.gov/content/pkg/GPO-PLUMBOOK-2024/pdf/GPO-PLUMBOOK-2024.pdf"
OBSERVED_AT = "2026-12-23T12:00:00Z"


def _minimal_pdf(lines: list[str]) -> bytes:
    escaped = [line.replace("\\", "\\\\").replace("(", "\\(").replace(")", "\\)") for line in lines]
    ops = ["BT", "/F1 10 Tf", "50 750 Td", "14 TL"]
    for i, line in enumerate(escaped):
        ops.append(f"({line}) Tj" if i == 0 else f"T* ({line}) Tj")
    ops.append("ET")
    stream = "\n".join(ops).encode("latin-1")
    objs = [
        b"1 0 obj << /Type /Catalog /Pages 2 0 R >> endobj\n",
        b"2 0 obj << /Type /Pages /Kids [3 0 R] /Count 1 >> endobj\n",
        b"3 0 obj << /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Resources << /Font << /F1 4 0 R >> >> /Contents 5 0 R >> endobj\n",
        b"4 0 obj << /Type /Font /Subtype /Type1 /BaseFont /Helvetica >> endobj\n",
        f"5 0 obj << /Length {len(stream)} >>\nstream\n".encode("ascii") + stream + b"\nendstream\nendobj\n",
    ]
    out = bytearray(b"%PDF-1.4\n")
    offs = [0]
    for obj in objs:
        offs.append(len(out))
        out.extend(obj)
    xref = len(out)
    out.extend(f"xref\n0 {len(offs)}\n0000000000 65535 f \n".encode("ascii"))
    for o in offs[1:]:
        out.extend(f"{o:010d} 00000 n \n".encode("ascii"))
    out.extend(f"trailer << /Size {len(offs)} /Root 1 0 R >>\nstartxref\n{xref}\n%%EOF\n".encode("ascii"))
    return bytes(out)


@pytest.mark.parametrize("snapshot_date", ["2024-12-01", "2025-12-01", "2026-06-15"])
def test_opm_plumbook_pipeline_with_pdf_crosscheck(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, snapshot_date: str
) -> None:
    from spicy_docs.sources import opm_plumbook

    compare = opm_plumbook.crosscheck_spa_against_pdf
    matched_counts = []

    def check_pdf_date(spa_rows, pdf_rows):
        assert {row["publication_date"] for row in pdf_rows} == {"2024-11-12"}
        report = compare(spa_rows, pdf_rows)
        matched_counts.append(report["matched_count"])
        return report

    monkeypatch.setattr(opm_plumbook, "crosscheck_spa_against_pdf", check_pdf_date)
    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(tmp_path / "raw"))
    csv_path = tmp_path / "plum-2024.csv"
    csv_path.write_bytes(
        b"Agency Name,Organization Name,Position Title,Incumbent Name,Type of Appointment,Pay Plan,Location,Incumbent Start Date\n"
        b"Department of Energy,Office of the Secretary,Secretary of Energy,Jennifer Granholm,PAS,EX,Washington DC,2021-02-25\n"
        b"Department of Energy,Public Affairs,Special Assistant,Sam Junior,SC,GS,Washington DC,2024-01-10\n"
        b"Department of Energy,Science,Career Deputy,Pat Career,CA,ES,Washington DC,2018-01-01\n"
        b"Department of Energy,General Counsel,General Counsel,Vacant,PAS,EX,Washington DC,\n"
    )
    pdf_path = tmp_path / "GPO-PLUMBOOK-2024.pdf"
    pdf_path.write_bytes(
        _minimal_pdf(
            [
                "AGENCY: Department of Energy",
                "ORGANIZATION: Office of the Secretary",
                "Secretary of Energy | Jennifer Granholm | PAS | EX | Washington, DC",
                "Special Assistant | Sam Junior | SC | GS | Washington, DC",
            ]
        )
    )

    out_dir = tmp_path / "out"
    artifact, evidence = build_plum_pipeline(
        csv_path,
        out_dir,
        source_url=SPA_URL,
        source_format="opm_spa_csv",
        observed_at=OBSERVED_AT,
        publication_date=snapshot_date,
        crosscheck_pdf_path=pdf_path,
        crosscheck_pdf_url=PDF_URL,
    )
    assert artifact.pin.artifact_digest
    assert matched_counts == [2]
    assert_private_originals(evidence)

    rows = pq.read_table(out_dir / "generation" / f"{TABLE}.parquet").to_pylist()
    assert len(rows) == 2
    assert {row["publication_date"] for row in rows} == {snapshot_date}
    assert all(row["edition_year"] is None and row["source_edition"] == SPA_URL for row in rows)
    by_type = {r["appointment_type"]: r for r in rows}
    assert set(by_type) == {"PAS", "SC"}
    assert by_type["PAS"]["is_senior_publishable"] is True
    assert by_type["SC"]["is_senior_publishable"] is False


def test_opm_plumbook_transform_refuses_career_and_vacant(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="non-political"):
        build_opm_plumbook(
            [
                {
                    "agency_name": "Department of Energy",
                    "position_title": "Career Chief",
                    "incumbent_name": "Pat Career",
                    "appointment_type": "CA",
                    "publication_date": "2024-12-01",
                }
            ],
            tmp_path,
        )
    with pytest.raises(ValueError, match="vacant"):
        build_opm_plumbook(
            [
                {
                    "agency_name": "Department of Energy",
                    "position_title": "General Counsel",
                    "incumbent_name": "Vacant",
                    "appointment_type": "PAS",
                    "publication_date": "2024-12-01",
                }
            ],
            tmp_path,
        )


@pytest.mark.parametrize("source_format", ["opm_spa_csv", "opm_spa_json"])
def test_an_appointee_who_left_keeps_the_departure_date_and_row_id(tmp_path: Path, source_format: str) -> None:
    from spicy_docs.sources.opm_plumbook import parse_plum_csv, parse_plum_json

    names = ["Agency Name", "Position Title", "Incumbent Name", "Type of Appointment", "Position Status", "Vacate Date"]
    source = [
        ["Library of Congress", "Counsel", "Vacant", "PA", "Vacant", ""],  # Skipped, so rows and records don't line up.
        ["Library of Congress", "Librarian of Congress", "Carla Hayden", "PAS", "Historical", "05/08/2025"],
        ["Department of Energy", "Secretary", "Chris Wright", "PAS", "Filled", ""],
    ]
    if source_format == "opm_spa_csv":
        body, parse = "\n".join(",".join(row) for row in [names, *source]).encode(), parse_plum_csv
    else:
        body, parse = json.dumps([dict(zip(names, row)) for row in source]).encode(), parse_plum_json
    _, records, _ = parse(body, source_url=SPA_URL, observed_at=OBSERVED_AT, publication_date="2025-12-01")

    before = pq.read_table(build_opm_plumbook(records, tmp_path / "before")).to_pylist()
    after = pq.read_table(build_opm_plumbook(with_departures(records, body, source_format), tmp_path / "after")).to_pylist()
    assert [row["position_record_id"] for row in after] == [row["position_record_id"] for row in before]
    assert {row["incumbent_name"]: (row["position_status"], row["vacate_date"]) for row in after} == {
        "Carla Hayden": ("Historical", "2025-05-08"), "Chris Wright": ("Filled", None)}

    with pytest.raises(ValueError, match="unreadable vacate date"):
        with_departures(records, body.replace(b"05/08/2025", b"May 2025"), source_format)


def test_a_rebuild_keeps_the_ids_of_the_published_table(tmp_path: Path) -> None:
    records: list[dict] = [
        {"agency_name": "Library of Congress", "position_title": "Librarian", "incumbent_name": name,
         "appointment_type": "PAS", "publication_date": "2025-12-01",
         "source_locator": {"response_sha256": "sha256:" + "a" * 64, "ordinal": ordinal}}
        for ordinal, name in [(1, "Carla Hayden"), (4, "Robert Newlen")]
    ]
    table = pq.read_table(build_opm_plumbook(records, tmp_path / "first"))
    other_ids = tmp_path / "published.parquet"
    pq.write_table(table.set_column(0, "position_record_id", [["older-a", "older-b"]]), other_ids)
    ids = published_ids(other_ids)

    rebuilt = pq.read_table(build_opm_plumbook(records, tmp_path / "again", keep_ids=ids))
    assert published_ids(tmp_path / "again" / f"{TABLE}.parquet") == ids and rebuilt.num_rows == 2
    with pytest.raises(ValueError, match="has 1 rows; the published table has 2"):
        build_opm_plumbook(records[:1], tmp_path / "short", keep_ids=ids)
    extra = {**records[0], "source_locator": {**records[0]["source_locator"], "ordinal": 9}}
    with pytest.raises(ValueError, match="row 9 is not in the published table"):
        build_opm_plumbook([*records, extra], tmp_path / "extra", keep_ids=ids)


def _printed_book(year: int) -> bytes:
    """Lay out real columns so only the printed-table reader can recover these rows."""
    import pymupdf

    lines = [
        ("Location", "Position", "Name of Incumbent", "Appt"),
        ("DC", "Secretary", "Sam Secretary", "PAS"),
        ("Do.", "Counsel", "Pat Counsel", "PA"),
        ("DC", "Director", "Dana Director", "NA"),
        ("DC", "Assistant", "Alex Assistant", "SC"),
        ("DC", "Deputy", "Pat Career", "CA"),
        ("DC", "Advisor", "Do.", "PA"),  # A ditto cannot turn the career deputy into an appointee.
        ("DC", "Acting Secretary", "Career Incumbent (acting)", "PAS"),
        ("DC", "Vacant Post", "Vacant", "SC"),
    ]
    with pymupdf.open() as book:
        page = book.new_page()
        page.insert_text((57, 45), f"Policy and Supporting Positions {year}", fontsize=12)
        page.insert_text((57, 70), "Department of Energy", fontsize=7)
        for i, fields in enumerate(lines):
            for x, field in zip((57, 134, 302, 390), fields, strict=True):
                page.insert_text((x, 90 + 12 * i), field, fontsize=6)
        return book.tobytes(no_new_id=True)


def test_six_printed_editions_keep_their_dates_sources_and_distinct_positions(tmp_path: Path) -> None:
    import hashlib

    from spicy_regs.transforms.build_opm_plumbook import SCHEMA

    dates = {
        2004: "2004-11-22",
        2008: "2008-11-12",
        2012: "2012-12-01",
        2016: "2016-12-01",
        2020: "2020-12-01",
        2024: "2024-11-12",
    }
    books = tmp_path / "books"
    books.mkdir()
    originals = {}
    for year in reversed(dates):
        body = _printed_book(year)
        (books / f"GPO-PLUMBOOK-{year}.pdf").write_bytes(body)
        originals[year] = "sha256:" + hashlib.sha256(body).hexdigest()

    def generate(name: str) -> Path:
        build_plum_pipeline(books, tmp_path / name, source_format="govinfo_editions", observed_at=OBSERVED_AT)
        return tmp_path / name / "generation" / f"{TABLE}.parquet"

    first = generate("first")
    plum_main(
        [
            "--source",
            str(books),
            "--source-format",
            "govinfo_editions",
            "--observed-at",
            OBSERVED_AT,
            "--output-dir",
            str(tmp_path / "second"),
        ]
    )
    assert first.read_bytes() == (tmp_path / "second" / "generation" / first.name).read_bytes()
    table = pq.read_table(first)
    assert table.schema == SCHEMA
    rows = table.to_pylist()
    assert len(rows) == len({row["position_record_id"] for row in rows}) == 24
    assert {(row["edition_year"], row["appointment_type"]) for row in rows} == {
        (year, code) for year in dates for code in ("PAS", "PA", "NA", "SC")
    }
    for row in rows:
        year = row["edition_year"]
        package = f"GPO-PLUMBOOK-{year}"
        assert row["source_edition"] == package
        assert row["publication_date"] == dates[year]
        assert row["is_senior_publishable"] == (row["appointment_type"] != "SC")
        locator = json.loads(row["source_locator_json"])
        assert locator["request_url"] == f"https://www.govinfo.gov/content/pkg/{package}/pdf/{package}.pdf"
        assert locator["response_sha256"] == originals[year]
        assert locator["edition_year"] == year and locator["page"] == 1
        assert locator["end_line"] == locator["line"] and row["location"] == "DC"
        if row["appointment_type"] == "PA":
            assert row["incumbent_name"] == "Pat Counsel"
            assert locator["location_from"] == {"page": 1, "line": 4}

    (books / "GPO-PLUMBOOK-2024.pdf").write_bytes((books / "GPO-PLUMBOOK-2020.pdf").read_bytes())
    with pytest.raises(ValueError, match="title page and edition disagree"):
        generate("wrong-book")
    (books / "GPO-PLUMBOOK-2024.pdf").unlink()
    with pytest.raises(FileNotFoundError, match="GPO-PLUMBOOK-2024"):
        generate("incomplete")
    assert not (tmp_path / "incomplete" / f"{TABLE}.parquet").exists()
    (books / "GPO-PLUMBOOK-2024.pdf").write_bytes(_minimal_pdf(["AGENCY: Energy", "Career Deputy | Pat Career | CA"]))
    with pytest.raises(ValueError, match="2024 yielded no occupied political positions"):
        generate("empty-edition")


@pytest.mark.parametrize(
    ("change", "reason"),
    [
        ({"incumbent_name": "Career Incumbent (acting)"}, "career"),
        ({"position_status": "Vacant"}, "vacant"),
        ({"edition_year": 2016}, "edition"),
        ({"publication_date": "2024-11-12"}, "edition"),
    ],
)
def test_planted_political_row_must_agree_with_its_status_and_edition(tmp_path: Path, change: dict, reason: str):
    from spicy_docs.sources.opm_plumbook import parse_plum_csv

    _, [row], _ = parse_plum_csv(
        b"Agency,Title,Name,Appt\nEnergy,Secretary,Sam Secretary,PAS\n",
        source_url="https://www.opm.gov/plum-2020.csv",
        observed_at=OBSERVED_AT,
        edition_year=2020,
    )
    with pytest.raises(ValueError, match=reason):
        build_opm_plumbook([row, {**row, **change}], tmp_path)
    assert not (tmp_path / f"{TABLE}.parquet").exists()


def test_escs_post_acquisition_and_parse(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import httpx

    from spicy_docs.storage.raw_archive import iter_acquisition_receipts
    from spicy_regs.pipelines.opm_plumbook import ESCS_DOWNLOAD_URL, acquire_escs_csv

    sample_csv = (
        "\ufeffAgency,Organization,Position Title,Position Placement,Position Status,Appointment Type,"
        'Expiration Date,"Level, Grade, or Pay",Duty Location,First Name,Last Name,Individual Unique ID,'
        "Pay Plan,Tenure,Begin Date,Vacate Date\r\n"
        'Department of Energy,Office of the Secretary,"Secretary\nof Energy",Plum,Filled,PAS,,I,'
        '"Washington, DC",Alex,Example,1001,EX,,01/20/2025,\r\n'
        "Library of Congress,Office,Librarian,Plum,Historical,PAS,,III,"
        '"Washington, DC",Jordan,Former,1002,EX,,09/14/2016,05/08/2025\r\n'
        "Department of Energy,Science,Deputy,Plum,Filled,CA,,ES,"
        '"Washington, DC",Pat,Career,1003,ES,,01/01/2018,\r\n'
        "Department of Energy,Counsel,General Counsel,Plum,Vacant,PAS,,IV,"
        '"Washington, DC",,,1004,EX,,01/20/2025,\r\n'
    ).encode("utf-8")
    seen: list[tuple[str, str, bytes]] = []

    def serve(request: httpx.Request) -> httpx.Response:
        seen.append((request.method, str(request.url), request.content))
        return httpx.Response(200, headers={"content-type": "text/csv"}, content=sample_csv)

    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(tmp_path / "raw"))
    csv_path = tmp_path / "escs.csv"
    descriptor = acquire_escs_csv(csv_path, transport=httpx.MockTransport(serve))
    assert seen == [("POST", ESCS_DOWNLOAD_URL, b"{}")]
    assert descriptor["request_url"] == ESCS_DOWNLOAD_URL
    assert descriptor["byte_size"] == len(sample_csv)
    assert descriptor["source_format"] == "opm_spa_csv"

    # The download must already be recoverable before any parser sees it.
    [pin] = [
        file for _, doc in iter_acquisition_receipts(tmp_path / "raw", verify_objects=True)
        for file in doc["files"]
    ]
    assert pin["source_url"] == ESCS_DOWNLOAD_URL
    assert "sha256:" + pin["sha256"] == descriptor["response_sha256"]
    assert pin["bytes"] == len(sample_csv)
    out_dir = tmp_path / "out"
    build_plum_pipeline(
        csv_path,
        out_dir,
        source_url=ESCS_DOWNLOAD_URL,
        source_format="opm_spa_csv",
        observed_at=str(descriptor["observed_at"]),
        publication_date="2026-12-30",
    )
    rows = pq.read_table(out_dir / "generation" / f"{TABLE}.parquet").to_pylist()
    assert len(rows) == 2
    by_name = {r["incumbent_name"]: r for r in rows}
    assert by_name["Alex Example"]["position_status"] == "Filled"
    assert by_name["Alex Example"]["incumbent_start_date"] == "2025-01-20"
    assert by_name["Alex Example"]["vacate_date"] is None
    assert by_name["Jordan Former"]["position_status"] == "Historical"
    assert by_name["Jordan Former"]["vacate_date"] == "2025-05-08"

    for bad_response in (
        httpx.Response(503, content=b"down"),
        httpx.Response(302, headers={"location": "https://example.invalid/redirect"}),
        httpx.Response(200, headers={"content-type": "text/html"}, content=b"<html>nope</html>"),
        httpx.Response(200, headers={"content-type": "application/json"}, content=b'{"error":"nope"}'),
        httpx.Response(200, headers={"content-type": "text/csv"}, content=b"\xef\xbb\xbf<!doctype html><html></html>"),
        httpx.Response(200, headers={"content-type": "text/csv"}, content=b"\xef\xbb\xbf{\"error\":\"nope\"}"),
        httpx.Response(200, headers={"content-type": "text/csv"}, content=b""),
    ):
        target = tmp_path / "bad.csv"
        with pytest.raises(ValueError, match="OPM ESCS"):
            acquire_escs_csv(target, transport=httpx.MockTransport(lambda _r, resp=bad_response: resp))
        assert not target.exists()

    over = tmp_path / "over.csv"
    with pytest.raises(ValueError, match="byte limit"):
        acquire_escs_csv(
            over,
            max_bytes=16,
            transport=httpx.MockTransport(
                lambda _r: httpx.Response(200, headers={"content-type": "text/csv"}, content=sample_csv)
            ),
        )
    assert not over.exists()

    bad_limits: tuple[object, ...] = (0, -5, True, "100")
    for bad_limit in bad_limits:
        with pytest.raises(ValueError, match="positive integer"):
            acquire_escs_csv(
                tmp_path / "bad-limit.csv",
                max_bytes=bad_limit,  # ty: ignore[invalid-argument-type]
                transport=httpx.MockTransport(lambda _r: pytest.fail("must validate max_bytes before fetch")),
            )

    existing_out = tmp_path / "existing-out"
    (existing_out / "generation").mkdir(parents=True)
    monkeypatch.setattr(
        "spicy_regs.pipelines.opm_plumbook.acquire_escs_csv",
        lambda *_a, **_kw: pytest.fail("must refuse existing generation dir before downloading"),
    )
    with pytest.raises(ValueError, match="fresh output directory"):
        plum_main(["--fetch-escs", "--output-dir", str(existing_out)])

    with pytest.raises(ValueError, match="allowlist"):
        acquire_escs_csv(tmp_path / "evil.csv", url="https://example.invalid/plum.csv")


def test_sentinel_dates_are_nulled_without_rejecting_valid_dates(tmp_path: Path) -> None:
    from spicy_docs.sources.opm_plumbook import parse_plum_csv

    body = (
        "Agency Name,Position Title,Incumbent Name,Type of Appointment,Begin Date,Expiration Date,Position Status,Vacate Date\n"
        "Energy,Secretary,Alex One,PAS,01/01/0001,1753-01-01,Historical,01/01/0001\n"
        "Energy,Counsel,Sam Two,PA,1899-12-30,9999-12-31,Historical,9999-12-31\n"
        "Energy,Deputy,Jo Zero,SC,00/00/0000,0000-00-00,Historical,00/00/0000\n"
        "Energy,Analyst,Lee Future,NA,0000-00-00,2099-12-31,Historical,2999-12-31\n"
        "Energy,Director,Pat Three,NA,01/20/2025,2029-01-20,Historical,05/08/2025\n"
    ).encode("utf-8")
    _, records, _ = parse_plum_csv(body, source_url=SPA_URL, observed_at=OBSERVED_AT, publication_date="2026-12-30")
    enriched = with_departures(records, body, "opm_spa_csv")
    rows = {r["incumbent_name"]: r for r in pq.read_table(build_opm_plumbook(enriched, tmp_path)).to_pylist()}

    assert (rows["Alex One"]["incumbent_start_date"], rows["Alex One"]["expiration_date"], rows["Alex One"]["vacate_date"]) == (None, None, None)
    assert (rows["Sam Two"]["incumbent_start_date"], rows["Sam Two"]["expiration_date"], rows["Sam Two"]["vacate_date"]) == (None, None, None)
    assert (rows["Jo Zero"]["incumbent_start_date"], rows["Jo Zero"]["expiration_date"], rows["Jo Zero"]["vacate_date"]) == (None, None, None)
    assert (rows["Lee Future"]["incumbent_start_date"], rows["Lee Future"]["expiration_date"], rows["Lee Future"]["vacate_date"]) == (None, None, None)
    assert (rows["Pat Three"]["incumbent_start_date"], rows["Pat Three"]["expiration_date"], rows["Pat Three"]["vacate_date"]) == ("2025-01-20", "2029-01-20", "2025-05-08")

    for bad_vacate in ("N/A", "Indefinite", "01/20/25"):
        bad_body = (
            "Agency Name,Position Title,Incumbent Name,Type of Appointment,Position Status,Vacate Date\n"
            f"Energy,Secretary,Bad Date,PAS,Historical,{bad_vacate}\n"
        ).encode("utf-8")
        _, bad_records, _ = parse_plum_csv(
            bad_body, source_url=SPA_URL, observed_at=OBSERVED_AT, publication_date="2026-12-30"
        )
        with pytest.raises(ValueError, match="unreadable vacate date"):
            with_departures(bad_records, bad_body, "opm_spa_csv")
