"""Tests for EPA TRI spicy-regs transform and pipeline (forbidding mv_tri_basic_download)."""

from __future__ import annotations

import zipfile
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from spicy_docs.sources.epa_tri import EpaTriForbiddenEndpointError
from spicy_regs.pipelines.epa_tri import build as build_epa_tri_pipeline
from spicy_regs.transforms.build_epa_tri import FACILITIES_TABLE, RELEASES_TABLE

VALID_URL = "https://www.epa.gov/system/files/other-files/2025-10/tri_2024_us.zip"
OBSERVED_AT = "2026-12-23T12:00:00Z"


def test_epa_tri_pipeline_separates_facilities_and_chemical_releases(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(tmp_path / "raw"))
    zip_path = tmp_path / "tri_2024_us.zip"
    csv_body = (
        b"1. YEAR,2. TRIFD,3. FRS ID,4. FACILITY NAME,6. CITY,8. ST,9. ZIP,"
        b"15. PARENT CO NAME,16. PARENT CO DB NUM,17. STANDARD PARENT CO NAME,"
        b"22. PRIMARY NAICS,34. CHEMICAL,47. UNIT OF MEASURE,104. TOTAL RELEASES,"
        b"62. ON-SITE RELEASE TOTAL,88. OFF-SITE RELEASE TOTAL\n"
        b"2024,77536DXNLL2401S,110000350174,DEER PARK CHEMICAL PLANT,DEER PARK,TX,77536,"
        b"ACME CHEMICAL CORP,001316561,ACME CHEMICAL CORPORATION,325199,Benzene,Pounds,12450.5,12000.0,450.5\n"
        b"2024,77536DXNLL2401S,110000350174,DEER PARK CHEMICAL PLANT,DEER PARK,TX,77536,"
        b"ACME CHEMICAL CORP,001316561,ACME CHEMICAL CORPORATION,325199,Benzene,Pounds,12450.5,12000.0,450.5\n"
        b"2024,77536DXNLL2401S,110000350174,DEER PARK CHEMICAL PLANT,DEER PARK,TX,77536,"
        b"ACME CHEMICAL CORP,001316561,ACME CHEMICAL CORPORATION,325199,Toluene,Pounds,520.0,520.0,\n"
        b"2024,77536DXNLL2401S,110000350174,DEER PARK CHEMICAL PLANT,DEER PARK,TX,77536,"
        b"ACME CHEMICAL CORP,001316561,ACME CHEMICAL CORPORATION,325199,Dioxin and dioxin-like compounds,Grams,0.0025,0.0025,0\n"
    )
    with zipfile.ZipFile(zip_path, "w") as zf:
        zf.writestr("2024_us.csv", csv_body)

    out_dir = tmp_path / "out"
    artifact, _ = build_epa_tri_pipeline(zip_path, out_dir, source_url=VALID_URL, observed_at=OBSERVED_AT)
    assert artifact.pin.artifact_digest

    fac_tbl = pq.read_table(out_dir / "generation" / f"{FACILITIES_TABLE}.parquet")
    rel_tbl = pq.read_table(out_dir / "generation" / f"{RELEASES_TABLE}.parquet")
    assert fac_tbl.num_rows == 1  # deduplicated per (reporting_year, tri_facility_id)
    assert rel_tbl.num_rows == 4  # repeated chemical rows remain distinct via source_csv_record & release_record_id
    assert "total_releases" not in fac_tbl.schema.names
    assert "chemical_name" not in fac_tbl.schema.names
    rel_rows = rel_tbl.to_pylist()
    assert {r["chemical_name"] for r in rel_rows} == {"Benzene", "Toluene", "Dioxin and dioxin-like compounds"}
    benzene = sorted((r for r in rel_rows if r["chemical_name"] == "Benzene"), key=lambda r: r["source_csv_record"])
    assert [r["source_csv_record"] for r in benzene] == [2, 3]
    assert benzene[0]["release_record_id"] != benzene[1]["release_record_id"]
    assert benzene[0]["total_releases"] == "12450.5"
    assert benzene[0]["total_releases_num"] == 12450.5
    assert benzene[0]["onsite_releases_num"] == 12000.0
    assert benzene[0]["offsite_releases_num"] == 450.5
    toluene = next(r for r in rel_rows if r["chemical_name"] == "Toluene")
    assert toluene["offsite_releases"] is None and toluene["offsite_releases_num"] is None
    dioxin = next(r for r in rel_rows if r["chemical_name"] == "Dioxin and dioxin-like compounds")
    assert dioxin["unit_of_measure"] == "Grams" and dioxin["total_releases_num"] == 0.0025


def test_epa_tri_pipeline_refuses_mv_tri_basic_download_fail_closed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(tmp_path / "raw"))
    dummy = tmp_path / "tri.csv"
    dummy.write_bytes(b"YEAR,TRIFD,FACILITY NAME,ST\n")
    with pytest.raises(EpaTriForbiddenEndpointError, match="mv_tri_basic_download"):
        build_epa_tri_pipeline(
            dummy,
            tmp_path / "out",
            source_url="https://data.epa.gov/efservice/mv_tri_basic_download/year/2024/CSV",
            observed_at=OBSERVED_AT,
        )
