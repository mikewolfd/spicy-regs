"""Tests for OPM Plum Book spicy-regs transform and pipeline (SPA CSV/JSON + GovInfo PDF)."""

from __future__ import annotations

import json
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from spicy_regs.pipelines.opm_plumbook import build as build_plum_pipeline
from spicy_regs.transforms.build_opm_plumbook import TABLE, build_opm_plumbook, published_ids, with_departures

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


def test_opm_plumbook_pipeline_with_pdf_crosscheck(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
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
    artifact, _ = build_plum_pipeline(
        csv_path,
        out_dir,
        source_url=SPA_URL,
        source_format="opm_spa_csv",
        observed_at=OBSERVED_AT,
        publication_date="2024-12-01",
        crosscheck_pdf_path=pdf_path,
        crosscheck_pdf_url=PDF_URL,
    )
    assert artifact.pin.artifact_digest

    rows = pq.read_table(out_dir / "generation" / f"{TABLE}.parquet").to_pylist()
    assert len(rows) == 2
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
