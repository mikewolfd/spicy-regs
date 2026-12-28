"""Unit, contract, ratio-conservation, negative-control, and plain-SQL join tests for geo-crosswalks (ss-5s7x)."""

from __future__ import annotations

import hashlib
import json
import math
import re
from datetime import date
import zipfile
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs import data_dictionary as dd
from spicy_regs import local_publication, mcp_server, odcs_contracts, table_joins
from spicy_regs.pipelines import geo_census_blocks as census_blocks
from spicy_regs.pipelines import geo_crosswalks as pipeline
from spicy_regs.transforms import build_geo_crosswalks as builder


def _write_corpus_file(
    directory: Path,
    filename: str,
    rows: list[dict],
    *,
    raw_sha256: str | dict[str, str],
    source_urls: list[str],
    schema: pa.Schema | None = None,
) -> Path:
    path = directory / filename
    tbl = pa.Table.from_pylist(rows, schema=schema) if schema is not None else pa.Table.from_pylist(rows)
    pq.write_table(tbl, path)
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    meta = {
        "artifact": filename,
        "parquet_sha256": digest,
        "raw_sha256": raw_sha256,
        "size_bytes": path.stat().st_size,
        "row_count": len(rows),
        "col_count": tbl.num_columns,
        "source_urls": source_urls,
    }
    Path(f"{path}.sha256.json").write_text(json.dumps(meta, indent=2, sort_keys=True), encoding="utf-8")
    return path


def _cd119_county_fixture_rows() -> list[dict]:
    """Mathematically self-consistent Census 119th CD -> 2022 county rows matching the CT town bridge."""
    return [
        # CT Planning Region 09110 split across 0901 (land=400, water=15) and 0902 (land=400, water=15)
        {
            "congress": 119, "cd_geoid_119": "0901", "cd_name": "Congressional District 1",
            "State_Abbr": "CT", "county_fips_2022": "09110", "county_name": "Capitol Planning Region",
            "via_ct_town_bridge": True, "arealand_cd": 400, "areawater_cd": 15,
            "arealand_county": 800, "areawater_county": 30, "arealand_part": 400, "areawater_part": 15,
            "county_land_share_in_cd": 0.5, "cd_land_share_from_county": 1.0,
            "county_cd_count": 2, "is_split_county": True, "cd_exact_land_share": 0.0, "requires_manski_bounds": True,
        },
        {
            "congress": 119, "cd_geoid_119": "0902", "cd_name": "Congressional District 2",
            "State_Abbr": "CT", "county_fips_2022": "09110", "county_name": "Capitol Planning Region",
            "via_ct_town_bridge": True, "arealand_cd": 400, "areawater_cd": 15,
            "arealand_county": 800, "areawater_county": 30, "arealand_part": 400, "areawater_part": 15,
            "county_land_share_in_cd": 0.5, "cd_land_share_from_county": 1.0,
            "county_cd_count": 2, "is_split_county": True, "cd_exact_land_share": 0.0, "requires_manski_bounds": True,
        },
        # DC non-voting delegate 1198
        {
            "congress": 119, "cd_geoid_119": "1198", "cd_name": "Delegate District (at Large)",
            "State_Abbr": "DC", "county_fips_2022": "11001", "county_name": "District of Columbia",
            "via_ct_town_bridge": False, "arealand_cd": 500, "areawater_cd": 50,
            "arealand_county": 500, "areawater_county": 50, "arealand_part": 500, "areawater_part": 50,
            "county_land_share_in_cd": 1.0, "cd_land_share_from_county": 1.0,
            "county_cd_count": 1, "is_split_county": False, "cd_exact_land_share": 1.0, "requires_manski_bounds": False,
        },
        # NH Rockingham County (33015): 1 positive-land CD (3301) + 1 zero-land water-only district (33ZZ)
        {
            "congress": 119, "cd_geoid_119": "33ZZ", "cd_name": "Congressional Districts not defined",
            "State_Abbr": "NH", "county_fips_2022": "33015", "county_name": "Rockingham County",
            "via_ct_town_bridge": False, "arealand_cd": 0, "areawater_cd": 131522062,
            "arealand_county": 1800, "areawater_county": 131522162, "arealand_part": 0, "areawater_part": 131522062,
            "county_land_share_in_cd": 0.0, "cd_land_share_from_county": 1.0,
            "county_cd_count": 1, "is_split_county": False, "cd_exact_land_share": 0.0, "requires_manski_bounds": True,
        },
        {
            "congress": 119, "cd_geoid_119": "3301", "cd_name": "Congressional District 1",
            "State_Abbr": "NH", "county_fips_2022": "33015", "county_name": "Rockingham County",
            "via_ct_town_bridge": False, "arealand_cd": 1800, "areawater_cd": 100,
            "arealand_county": 1800, "areawater_county": 131522162, "arealand_part": 1800, "areawater_part": 100,
            "county_land_share_in_cd": 1.0, "cd_land_share_from_county": 1.0,
            "county_cd_count": 1, "is_split_county": False, "cd_exact_land_share": 1.0, "requires_manski_bounds": False,
        },
    ]


def _ct_town_bridge_fixture_rows() -> list[dict]:
    """CT town rows aggregating identically to 0901 (400 land, 15 water) and 0902 (400 land, 15 water)."""
    return [
        {
            "congress": 119, "cd_geoid_119": "0901", "cd_name": "Congressional District 1",
            "State_Abbr": "CT", "ct_town_fips": "0900331240", "town_name": "GLASTONBURY TOWN",
            "county_fips_2020": "09003", "county_fips_2022": "09110",
            "arealand_cd": 400, "arealand_cousub": 500, "arealand_part": 100, "areawater_part": 5,
            "town_land_share_in_cd": 0.2, "cd_land_share_from_town": 0.25,
        },
        {
            "congress": 119, "cd_geoid_119": "0902", "cd_name": "Congressional District 2",
            "State_Abbr": "CT", "ct_town_fips": "0900331240", "town_name": "GLASTONBURY TOWN",
            "county_fips_2020": "09003", "county_fips_2022": "09110",
            "arealand_cd": 400, "arealand_cousub": 500, "arealand_part": 400, "areawater_part": 15,
            "town_land_share_in_cd": 0.8, "cd_land_share_from_town": 1.0,
        },
        {
            "congress": 119, "cd_geoid_119": "0901", "cd_name": "Congressional District 1",
            "State_Abbr": "CT", "ct_town_fips": "0900304300", "town_name": "BERLIN TOWN",
            "county_fips_2020": "09003", "county_fips_2022": "09110",
            "arealand_cd": 400, "arealand_cousub": 300, "arealand_part": 300, "areawater_part": 10,
            "town_land_share_in_cd": 1.0, "cd_land_share_from_town": 0.75,
        },
    ]


def _tract_row(zip5, tract, city, state, *, res=1.0, bus=1.0, oth=1.0, tot=1.0) -> dict:
    return {
        "year": 2026, "quarter": 3, "crosswalk_type": "zip_tract", "zip5": zip5, "zcta3": zip5[:3], "geoid": tract,
        "city": city, "State_Abbr": state, "res_ratio": res, "bus_ratio": bus, "oth_ratio": oth, "tot_ratio": tot,
    }


#: tract, ZIP area, district, housing units, population, blocks
_CENSUS_PARTS: list[tuple] = [
    ("42005951300", "16229", "4215", 900, 2000, 30),
    ("42129800100", "16229", "4216", 100, 220, 9),
    ("36103158607", "11742", "3602", 700, 1500, 20),
    ("48201211100", "77020", "4818", 500, 1200, 12),
    ("15003005900", "96817", "1501", 400, 900, 11),
    # The whole tract is split between districts, but its part inside 78704 is all in District 37.
    ("48453001301", "78704", "4837", 1000, 1800, 14),
    ("48453001301", "78745", "4821", 3000, 6000, 40),
    ("48453001400", "78704", "4837", 1500, 2500, 21),
    # Connecticut: 2020 tract codes carry the old counties.
    ("09003400100", "06010", "0901", 300, 700, 8),
]


def _write_census_blocks(directory: Path, parts: list[tuple], congress: int = 119) -> Path:
    names = ("tract_geoid", "zcta5", f"cd_geoid_{congress}", "housing_units", "population", "blocks")
    return _write_corpus_file(
        directory,
        f"census_tract_zcta_cd{congress}_2020.parquet",
        [{"congress": congress, **dict(zip(names, part, strict=True))} for part in parts],
        raw_sha256={"cd119": "7" * 64, "zcta": "8" * 64},
        source_urls=["https://www2.census.gov/programs-surveys/decennial/rdo/mapping-files/2025/119-congressional-district-befs/cd119.zip"],
    )


def _fixture_corpus(tmp_path: Path) -> Path:
    corpus = tmp_path / "corpus"
    corpus.mkdir(parents=True, exist_ok=True)
    _write_corpus_file(
        corpus,
        "hud_zip_cd119_2026q3.parquet",
        [
            # Split ZIP summing to 1.0
            {"year": 2026, "quarter": 3, "crosswalk_type": "zip_cd119", "zip5": "16229", "zcta3": "162", "geoid": "4215", "city": "FREEPORT", "State_Abbr": "PA", "res_ratio": 0.8, "bus_ratio": 0.9, "oth_ratio": 1.0, "tot_ratio": 0.82},
            {"year": 2026, "quarter": 3, "crosswalk_type": "zip_cd119", "zip5": "16229", "zcta3": "162", "geoid": "4216", "city": "FREEPORT", "State_Abbr": "PA", "res_ratio": 0.2, "bus_ratio": 0.1, "oth_ratio": 0.0, "tot_ratio": 0.18},
            # PO-box / business-only ZIP (res_ratio == 0.0) + leading zero
            {"year": 2026, "quarter": 3, "crosswalk_type": "zip_cd119", "zip5": "00501", "zcta3": "005", "geoid": "3602", "city": "HOLTSVILLE", "State_Abbr": "NY", "res_ratio": 0.0, "bus_ratio": 1.0, "oth_ratio": 0.0, "tot_ratio": 1.0},
            # HUD delegate alias 1100 -> Census 1198
            {"year": 2026, "quarter": 3, "crosswalk_type": "zip_cd119", "zip5": "20515", "zcta3": "205", "geoid": "1100", "city": "WASHINGTON", "State_Abbr": "DC", "res_ratio": 0.0, "bus_ratio": 1.0, "oth_ratio": 1.0, "tot_ratio": 1.0},
            # HUD delegate alias 7200 -> Census 7298
            {"year": 2026, "quarter": 3, "crosswalk_type": "zip_cd119", "zip5": "00601", "zcta3": "006", "geoid": "7200", "city": "ADJUNTAS", "State_Abbr": "PR", "res_ratio": 1.0, "bus_ratio": 1.0, "oth_ratio": 1.0, "tot_ratio": 1.0},
            # HUD unassigned district 0048 preserved with district_geoid=None to keep tot_ratio=1.0
            {"year": 2026, "quarter": 3, "crosswalk_type": "zip_cd119", "zip5": "77020", "zcta3": "770", "geoid": "4818", "city": "HOUSTON", "State_Abbr": "TX", "res_ratio": 1.0, "bus_ratio": 0.985, "oth_ratio": 0.998, "tot_ratio": 0.9985},
            {"year": 2026, "quarter": 3, "crosswalk_type": "zip_cd119", "zip5": "77020", "zcta3": "770", "geoid": "0048", "city": "HOUSTON", "State_Abbr": "TX", "res_ratio": 0.0, "bus_ratio": 0.015, "oth_ratio": 0.002, "tot_ratio": 0.0015},
            # Austin: HUD's district file still says District 21, on lines used before 2023
            {"year": 2026, "quarter": 3, "crosswalk_type": "zip_cd119", "zip5": "78704", "zcta3": "787", "geoid": "4821", "city": "AUSTIN", "State_Abbr": "TX", "res_ratio": 0.99, "bus_ratio": 0.97, "oth_ratio": 0.99, "tot_ratio": 0.9878},
            {"year": 2026, "quarter": 3, "crosswalk_type": "zip_cd119", "zip5": "78704", "zcta3": "787", "geoid": "4837", "city": "AUSTIN", "State_Abbr": "TX", "res_ratio": 0.01, "bus_ratio": 0.03, "oth_ratio": 0.01, "tot_ratio": 0.0122},
            # Wake Island non-represented territory 6800
            {"year": 2026, "quarter": 3, "crosswalk_type": "zip_cd119", "zip5": "96898", "zcta3": "968", "geoid": "6800", "city": "WAKE ISLAND", "State_Abbr": "HI", "res_ratio": 0.0, "bus_ratio": 1.0, "oth_ratio": 0.0, "tot_ratio": 1.0},
        ],
        raw_sha256="1" * 64,
        source_urls=["https://www.huduser.gov/hudapi/public/usps?type=5&query=All&year=2026&quarter=3"],
    )
    _write_corpus_file(
        corpus,
        "hud_zip_tract_2026q3.parquet",
        [
            _tract_row("16229", "42005951300", "FREEPORT", "PA", res=0.8, bus=0.9, oth=1.0, tot=0.82),
            _tract_row("16229", "42129800100", "FREEPORT", "PA", res=0.2, bus=0.1, oth=0.0, tot=0.18),
            _tract_row("00501", "36103158607", "HOLTSVILLE", "NY", res=0.0, oth=0.0),
            _tract_row("20515", "11001980000", "WASHINGTON", "DC", res=0.0),
            _tract_row("00601", "72001956300", "ADJUNTAS", "PR"),
            _tract_row("77020", "48201211100", "HOUSTON", "TX"),
            # HUD files Wake Island under a Honolulu tract.
            _tract_row("96898", "15003005900", "WAKE ISLAND", "HI", res=0.0, oth=0.0),
            _tract_row("78704", "48453001301", "AUSTIN", "TX", res=0.6, bus=0.6, oth=0.6, tot=0.6),
            _tract_row("78704", "48453001400", "AUSTIN", "TX", res=0.4, bus=0.4, oth=0.4, tot=0.4),
        ],
        raw_sha256="6" * 64,
        source_urls=["https://www.huduser.gov/hudapi/public/usps?type=1&query=All&year=2026&quarter=3"],
    )
    _write_census_blocks(corpus, _CENSUS_PARTS)
    # New lines from January 3, 2027: the first tract's part of 78704 leaves District 37.
    _write_census_blocks(corpus, [(*part[:2], "4810", *part[3:]) if part[:2] == ("48453001301", "78704") else part
                                  for part in _CENSUS_PARTS], congress=120)
    _write_corpus_file(
        corpus,
        "hud_zip_county_2026q3.parquet",
        [
            # CT 2022 Planning Regions split ZIP
            {"year": 2026, "quarter": 3, "crosswalk_type": "zip_county", "zip5": "06010", "zcta3": "060", "geoid": "09140", "city": "BRISTOL", "State_Abbr": "CT", "res_ratio": 0.99, "bus_ratio": 1.0, "oth_ratio": 1.0, "tot_ratio": 0.99},
            {"year": 2026, "quarter": 3, "crosswalk_type": "zip_county", "zip5": "06010", "zcta3": "060", "geoid": "09110", "city": "BRISTOL", "State_Abbr": "CT", "res_ratio": 0.01, "bus_ratio": 0.0, "oth_ratio": 0.0, "tot_ratio": 0.01},
            # DC county 11001
            {"year": 2026, "quarter": 3, "crosswalk_type": "zip_county", "zip5": "20515", "zcta3": "205", "geoid": "11001", "city": "WASHINGTON", "State_Abbr": "DC", "res_ratio": 0.0, "bus_ratio": 1.0, "oth_ratio": 1.0, "tot_ratio": 1.0},
            # HUD Pacific placeholder 00060
            {"year": 2026, "quarter": 3, "crosswalk_type": "zip_county", "zip5": "96799", "zcta3": "967", "geoid": "00060", "city": "PAGO PAGO", "State_Abbr": "AS", "res_ratio": 0.0, "bus_ratio": 0.0, "oth_ratio": 1.0, "tot_ratio": 1.0},
        ],
        raw_sha256="2" * 64,
        source_urls=["https://www.huduser.gov/hudapi/public/usps?type=2&query=All&year=2026&quarter=3"],
    )
    _write_corpus_file(
        corpus,
        "hud_zip_cbsa_2026q3.parquet",
        [
            {"year": 2026, "quarter": 3, "crosswalk_type": "zip_cbsa", "zip5": "00601", "zcta3": "006", "geoid": "99999", "city": "ADJUNTAS", "State_Abbr": "PR", "res_ratio": 0.99, "bus_ratio": 0.99, "oth_ratio": 0.99, "tot_ratio": 0.99},
            {"year": 2026, "quarter": 3, "crosswalk_type": "zip_cbsa", "zip5": "00601", "zcta3": "006", "geoid": "29720", "city": "ADJUNTAS", "State_Abbr": "PR", "res_ratio": 0.01, "bus_ratio": 0.01, "oth_ratio": 0.01, "tot_ratio": 0.01},
            {"year": 2026, "quarter": 3, "crosswalk_type": "zip_cbsa", "zip5": "20515", "zcta3": "205", "geoid": "47900", "city": "WASHINGTON", "State_Abbr": "DC", "res_ratio": 0.0, "bus_ratio": 1.0, "oth_ratio": 1.0, "tot_ratio": 1.0},
        ],
        raw_sha256="3" * 64,
        source_urls=["https://www.huduser.gov/hudapi/public/usps?type=3&query=All&year=2026&quarter=3"],
    )
    _write_corpus_file(
        corpus,
        "rel2020_cd119_county_2022.parquet",
        _cd119_county_fixture_rows(),
        raw_sha256={"cd119_county": "4" * 64, "cd119_cousub": "5" * 64},
        source_urls=[
            "https://www2.census.gov/geo/docs/maps-data/data/rel2020/cd-sld/tab20_cd11920_county20_natl.txt",
            "https://www2.census.gov/geo/docs/maps-data/data/rel2020/cd-sld/tab20_cd11920_cousub20_natl.txt",
        ],
    )
    _write_corpus_file(
        corpus,
        "rel2020_cd119_ct_town_bridge.parquet",
        _ct_town_bridge_fixture_rows(),
        raw_sha256="5" * 64,
        source_urls=["https://www2.census.gov/geo/docs/maps-data/data/rel2020/cd-sld/tab20_cd11920_cousub20_natl.txt"],
    )
    return corpus


def test_build_geo_crosswalks_pipeline_end_to_end_and_plain_sql_joins(tmp_path: Path):
    corpus = _fixture_corpus(tmp_path)
    out = tmp_path / "out"
    artifact, evidence_dir, audit = pipeline.build(corpus, out, hud_period="2026q3")

    assert artifact.pin.artifact_digest.startswith("sha256:")
    assert evidence_dir.is_dir()
    assert audit["total_bytes"] < builder.MAX_FAMILY_BYTES

    gen_dir = out / "generation"
    for name, expected_schema in builder.SCHEMAS.items():
        parquet_path = gen_dir / f"{name}.parquet"
        assert parquet_path.is_file()
        assert pq.read_schema(parquet_path).equals(expected_schema)

    # Non-fresh output directory must refuse cleanly.
    with pytest.raises(ValueError, match="fresh output directory"):
        pipeline.build(corpus, out, hud_period="2026q3")

    # Check normalization & anomaly handling in geo_zip_cd119.
    cd_rows = {
        (r["zip5"], r["source_cd_geoid"]): r
        for r in pq.read_table(gen_dir / "geo_zip_cd119.parquet").to_pylist()
    }
    assert cd_rows[("20515", "1100")]["district_geoid"] == "1198"
    assert cd_rows[("20515", "1100")]["geoid_status"] == "normalized_delegate_98"
    assert cd_rows[("20515", "1100")]["is_non_residential_zip"] is True
    assert cd_rows[("00601", "7200")]["district_geoid"] == "7298"
    assert cd_rows[("00501", "3602")]["is_non_residential_zip"] is True
    assert cd_rows[("16229", "4215")]["is_split_zip"] is True
    assert cd_rows[("16229", "4215")]["is_primary_cd"] is True
    assert cd_rows[("16229", "4216")]["is_primary_cd"] is False
    # The tract file places every Houston address, so HUD's unassigned fraction is gone.
    assert ("77020", "0048") not in cd_rows
    assert cd_rows[("77020", "4818")]["tot_ratio"] == 1.0
    # Austin follows the Census lines, not HUD's district file, and says what HUD's file said.
    assert [code for zip5, code in cd_rows if zip5 == "78704"] == ["4837"]
    austin = cd_rows[("78704", "4837")]
    assert austin["is_primary_cd"] is True and austin["is_split_zip"] is False
    assert austin["tot_ratio"] == pytest.approx(1.0) and austin["census_housing_share"] == 1.0
    assert austin["hud_primary_district_geoid"] == "4821" and austin["congress"] == 119
    assert austin["district_method"] == builder.METHOD_TRACT
    assert audit["tables"]["geo_zip_cd119"]["zips_whose_main_district_differs_from_hud"] == 1
    # HUD lists American Samoa in its county file only, under a placeholder county.
    samoa = cd_rows[("96799", "6000")]
    assert samoa["district_geoid"] == "6098" and samoa["is_primary_cd"] is True
    assert samoa["district_method"] == builder.METHOD_COUNTY and samoa["census_housing_share"] is None
    assert {r["congress"] for r in pq.read_table(gen_dir / "geo_zip_congressional_districts.parquet").to_pylist()
            if r["district_geoid"] == "6098"} == set(builder.CONGRESSES)
    # No ZIP area to compare with, and an island with no district whatever tract HUD gives it.
    assert cd_rows[("00501", "3602")]["census_housing_share"] is None
    assert cd_rows[("96898", "6800")]["district_method"] == builder.METHOD_HUD
    assert cd_rows[("96898", "6800")]["district_geoid"] is None
    assert cd_rows[("96898", "6800")]["geoid_status"] == "non_represented_territory"

    # Check HUD Pacific placeholder and CT 2022 Planning Region in geo_zip_county.
    cty_rows = {
        (r["zip5"], r["source_county_geoid"]): r
        for r in pq.read_table(gen_dir / "geo_zip_county.parquet").to_pylist()
    }
    assert cty_rows[("06010", "09140")]["county_geoid"] == "09140"
    assert cty_rows[("06010", "09140")]["is_primary_county"] is True
    assert cty_rows[("96799", "00060")]["county_geoid"] is None
    assert cty_rows[("96799", "00060")]["geoid_status"] == "hud_pacific_placeholder"

    # Check CBSA 99999 sentinel separation.
    cbsa_rows = {
        (r["zip5"], r["source_cbsa_code"]): r
        for r in pq.read_table(gen_dir / "geo_zip_cbsa.parquet").to_pylist()
    }
    assert cbsa_rows[("00601", "99999")]["cbsa_code"] is None
    assert cbsa_rows[("00601", "99999")]["is_non_cbsa"] is True
    assert cbsa_rows[("00601", "29720")]["cbsa_code"] == "29720"
    assert cbsa_rows[("00601", "29720")]["is_non_cbsa"] is False

    # Check CT town bridge derives exact 2022 Planning-Region-prefixed COUSUB GEOID.
    town_rows = {
        (r["district_geoid"], r["ct_town_fips_2020"]): r
        for r in pq.read_table(gen_dir / "geo_cd119_ct_town_bridge.parquet").to_pylist()
    }
    assert town_rows[("0901", "0900331240")]["ct_town_fips_2022"] == "0911031240"
    assert town_rows[("0901", "0900331240")]["is_split_town"] is True
    assert town_rows[("0901", "0900304300")]["is_split_town"] is False

    # Verify plain SQL joins (zero spatial extension) work across FEC, IRS 990/BMF, USAspending/SAM, and ACS.
    con = duckdb.connect()
    for name in builder.TABLES:
        con.execute(f"CREATE VIEW {name} AS SELECT * FROM read_parquet('{gen_dir}/{name}.parquet')")
    con.execute("""
        CREATE TABLE fec_receipts AS SELECT * FROM (VALUES
            ('16229-1234', 1000.0), ('20515-0001', 500.0)
        ) t(contributor_zip, amount);
        CREATE TABLE irs990_filings AS SELECT * FROM (VALUES ('123456789', 200000.0)) t(ein, revenue_usd);
        CREATE TABLE irs_eo_bmf AS SELECT * FROM (VALUES ('123456789', '06010-4321')) t(ein, zip_code);
        CREATE TABLE usaspending_recipients AS SELECT * FROM (VALUES ('UEI123456789', 500000.0)) t(uei, total_award_amount);
        CREATE TABLE sam_entities AS SELECT * FROM (VALUES ('UEI123456789', '20515-0001')) t(uei, zip_code);
        CREATE TABLE census_acs_congressional_district_observations AS SELECT * FROM (VALUES ('1198', 700000)) t(district_geoid, estimate);
    """)

    fec_agg = con.execute("""
        SELECT x.district_geoid, ROUND(SUM(r.amount * x.tot_ratio), 2)
        FROM fec_receipts r
        JOIN geo_zip_cd119 x ON LEFT(TRIM(r.contributor_zip), 5) = x.zip5
        GROUP BY 1 ORDER BY 1
    """).fetchall()
    assert fec_agg == [("1198", 500.0), ("4215", 820.0), ("4216", 180.0)]

    irs_agg = con.execute("""
        SELECT x.county_geoid, ROUND(SUM(f.revenue_usd * x.tot_ratio), 2)
        FROM irs990_filings f
        JOIN irs_eo_bmf b USING (ein)
        JOIN geo_zip_county x ON LEFT(TRIM(b.zip_code), 5) = x.zip5
        GROUP BY 1 ORDER BY 1
    """).fetchall()
    assert irs_agg == [("09110", 2000.0), ("09140", 198000.0)]

    usa_agg = con.execute("""
        SELECT x.district_geoid, a.estimate, ROUND(SUM(r.total_award_amount * x.tot_ratio), 2)
        FROM usaspending_recipients r
        JOIN sam_entities s USING (uei)
        JOIN geo_zip_cd119 x ON LEFT(TRIM(s.zip_code), 5) = x.zip5
        JOIN geo_cd119_county c USING (district_geoid)
        JOIN census_acs_congressional_district_observations a USING (district_geoid)
        GROUP BY 1, 2
    """).fetchall()
    assert usa_agg == [("1198", 700000, 500000.0)]


def test_verify_corpus_file_refuses_tampered_corrupt_or_incomplete_receipts(tmp_path: Path):
    corpus = _fixture_corpus(tmp_path / "tamper")
    target = corpus / "hud_zip_cd119_2026q3.parquet"
    meta_path = Path(f"{target}.sha256.json")
    orig_meta = json.loads(meta_path.read_text())

    # 1. Tampered SHA-256
    bad_sha = dict(orig_meta, parquet_sha256="0" * 64)
    meta_path.write_text(json.dumps(bad_sha))
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        builder.verify_corpus_file(target)

    # 2. Missing required receipt fields (size_bytes, row_count, col_count)
    for field in ("size_bytes", "row_count", "col_count"):
        incomplete = {k: v for k, v in orig_meta.items() if k != field}
        meta_path.write_text(json.dumps(incomplete))
        with pytest.raises(ValueError, match=f"Missing or invalid.*{field}"):
            builder.verify_corpus_file(target)

    # 3. Corrupt / non-Parquet bytes WITH matching .sha256.json digest
    corrupt_path = tmp_path / "corrupt.parquet"
    payload = b"NOT A VALID PARQUET FILE"
    corrupt_path.write_bytes(payload)
    Path(f"{corrupt_path}.sha256.json").write_text(
        json.dumps(
            {
                "parquet_sha256": hashlib.sha256(payload).hexdigest(),
                "raw_sha256": "a" * 64,
                "size_bytes": len(payload),
                "row_count": 1,
                "col_count": 1,
                "source_urls": ["https://www.huduser.gov/hudapi/public/usps?type=5&query=All&year=2026&quarter=3"],
            }
        )
    )
    with pytest.raises(ValueError, match="Corrupt or unreadable Parquet"):
        builder.verify_corpus_file(corrupt_path)

    # 4. Missing companion receipt
    meta_path.unlink()
    with pytest.raises(FileNotFoundError, match="companion checksum receipt"):
        builder.verify_corpus_file(target)


def test_refspec_geoid_validators_enforce_ct_planning_regions_at_large_and_cd_bounds():
    assert builder.validate_county_fips_2022("09110") == "09110"
    assert builder.validate_county_fips_2022("48201") == "48201"
    for bad in ("09001", "09015", "02261", "46113", "51515", "01000", "01999", "23099", "901"):
        with pytest.raises(ValueError):
            builder.validate_county_fips_2022(bad)

    assert builder.validate_cd119_geoid("0200") == "0200"
    assert builder.validate_cd119_geoid("0652") == "0652"
    assert builder.validate_cd119_geoid("1198") == "1198"
    assert builder.validate_cd119_geoid("17ZZ") == "17ZZ"
    for bad in ("0201", "1001", "3801", "4601", "5001", "5601", "0600", "0653", "1100", "7200", "902", "0012", "9901"):
        with pytest.raises(ValueError):
            builder.validate_cd119_geoid(bad)


def test_hud_negative_controls_columns_duplicates_nan_empty_period_and_bounds(tmp_path: Path):
    # 1. Invalid hud_period slugs & bool/None/non-positive boundary checks
    for bad_period in ("", "2026", "2026q5", "2026q0", "../2026q3", "bad"):
        with pytest.raises(ValueError, match="hud_period"):
            pipeline.resolve_corpus_inputs(tmp_path, hud_period=bad_period)

    for bad_year, bad_qtr in ((None, 3), (2026, None), (True, 3), (2026, True), (2026, 5), (1999, 1)):
        with pytest.raises(ValueError, match="Invalid HUD release period"):
            builder._check_period(bad_year, bad_qtr)

    valid_corpus = _fixture_corpus(tmp_path / "bounds")
    bad_limits: tuple[Any, ...] = (0, -1, True, False, None)
    for bad_limit in bad_limits:
        with pytest.raises(ValueError, match="max_family_bytes"):
            pipeline.build(valid_corpus, tmp_path / f"bad-limit-{bad_limit}", max_family_bytes=bad_limit)

    # 2. Declared hud_period vs Parquet row period mismatch
    corpus_pm = _fixture_corpus(tmp_path / "period-mismatch")
    _write_corpus_file(
        corpus_pm,
        "hud_zip_cd119_2026q3.parquet",
        [
            {"year": 2026, "quarter": 2, "crosswalk_type": "zip_cd119", "zip5": "16229", "zcta3": "162", "geoid": "4215", "city": "FREEPORT", "State_Abbr": "PA", "res_ratio": 1.0, "bus_ratio": 1.0, "oth_ratio": 1.0, "tot_ratio": 1.0},
        ],
        raw_sha256="1" * 64,
        source_urls=["https://www.huduser.gov/hudapi/public/usps?type=5&query=All&year=2026&quarter=3"],
    )
    with pytest.raises(ValueError, match="differs from declared hud_period"):
        pipeline.build(corpus_pm, tmp_path / "out-pm", hud_period="2026q3")

    # 3. Missing required column
    corpus_mc = _fixture_corpus(tmp_path / "missing-col")
    _write_corpus_file(
        corpus_mc,
        "hud_zip_cd119_2026q3.parquet",
        [{"year": 2026, "quarter": 3, "zip5": "16229", "geoid": "4215", "State_Abbr": "PA"}],
        raw_sha256="1" * 64,
        source_urls=["https://www.huduser.gov/hudapi/public/usps?type=5&query=All&year=2026&quarter=3"],
    )
    with pytest.raises(ValueError, match="missing required columns"):
        pipeline.build(corpus_mc, tmp_path / "out-mc")

    # 4. Duplicate key
    corpus_dup = _fixture_corpus(tmp_path / "dup-key")
    dup_row = {"year": 2026, "quarter": 3, "crosswalk_type": "zip_cd119", "zip5": "16229", "zcta3": "162", "geoid": "4215", "city": "FREEPORT", "State_Abbr": "PA", "res_ratio": 0.5, "bus_ratio": 0.5, "oth_ratio": 0.5, "tot_ratio": 0.5}
    _write_corpus_file(
        corpus_dup,
        "hud_zip_cd119_2026q3.parquet",
        [dup_row, dup_row],
        raw_sha256="1" * 64,
        source_urls=["https://www.huduser.gov/hudapi/public/usps?type=5&query=All&year=2026&quarter=3"],
    )
    with pytest.raises(ValueError, match="Duplicate zip_cd119 key"):
        pipeline.build(corpus_dup, tmp_path / "out-dup")

    # 5. NaN / out-of-bounds ratio
    for bad_ratio in (math.nan, -0.1, 1.5):
        corpus_nan = _fixture_corpus(tmp_path / f"ratio-{bad_ratio}")
        _write_corpus_file(
            corpus_nan,
            "hud_zip_cd119_2026q3.parquet",
            [{"year": 2026, "quarter": 3, "crosswalk_type": "zip_cd119", "zip5": "16229", "zcta3": "162", "geoid": "4215", "city": "FREEPORT", "State_Abbr": "PA", "res_ratio": bad_ratio, "bus_ratio": 1.0, "oth_ratio": 1.0, "tot_ratio": 1.0}],
            raw_sha256="1" * 64,
            source_urls=["https://www.huduser.gov/hudapi/public/usps?type=5&query=All&year=2026&quarter=3"],
        )
        with pytest.raises(ValueError, match="out of \\[0, 1\\] bounds"):
            pipeline.build(corpus_nan, tmp_path / f"out-ratio-{bad_ratio}")

    # 6. Zero-row / empty Parquet refusal
    corpus_empty = _fixture_corpus(tmp_path / "empty-hud")
    empty_hud_schema = pa.schema([
        ("year", pa.int64()), ("quarter", pa.int64()), ("crosswalk_type", pa.string()),
        ("zip5", pa.string()), ("zcta3", pa.string()), ("geoid", pa.string()),
        ("city", pa.string()), ("State_Abbr", pa.string()),
        ("res_ratio", pa.float64()), ("bus_ratio", pa.float64()),
        ("oth_ratio", pa.float64()), ("tot_ratio", pa.float64()),
    ])
    _write_corpus_file(
        corpus_empty,
        "hud_zip_cd119_2026q3.parquet",
        [],
        raw_sha256="1" * 64,
        source_urls=["https://www.huduser.gov/hudapi/public/usps?type=5&query=All&year=2026&quarter=3"],
        schema=empty_hud_schema,
    )
    with pytest.raises(ValueError, match="produced zero rows"):
        pipeline.build(corpus_empty, tmp_path / "out-empty-hud")


def test_ratio_conservation_and_size_ceiling_guards_fail_closed(tmp_path: Path):
    corpus = _fixture_corpus(tmp_path / "bad-tot")
    # Break split-ZIP tot_ratio conservation beyond 0.001 tolerance.
    _write_corpus_file(
        corpus,
        "hud_zip_cd119_2026q3.parquet",
        [
            {"year": 2026, "quarter": 3, "crosswalk_type": "zip_cd119", "zip5": "16229", "zcta3": "162", "geoid": "4215", "city": "FREEPORT", "State_Abbr": "PA", "res_ratio": 0.5, "bus_ratio": 0.5, "oth_ratio": 0.5, "tot_ratio": 0.5},
            {"year": 2026, "quarter": 3, "crosswalk_type": "zip_cd119", "zip5": "16229", "zcta3": "162", "geoid": "4216", "city": "FREEPORT", "State_Abbr": "PA", "res_ratio": 0.5, "bus_ratio": 0.5, "oth_ratio": 0.5, "tot_ratio": 0.45},
        ],
        raw_sha256="1" * 64,
        source_urls=["https://www.huduser.gov/hudapi/public/usps?type=5&query=All&year=2026&quarter=3"],
    )
    with pytest.raises(ValueError, match="ratio conservation failure"):
        pipeline.build(corpus, tmp_path / "out-bad-tot")

    # Restore valid fixture and verify max_family_bytes ceiling fails closed.
    corpus2 = _fixture_corpus(tmp_path / "size-case")
    with pytest.raises(ValueError, match="exceeds"):
        pipeline.build(corpus2, tmp_path / "too-big", max_family_bytes=100)


def test_sub_ratio_violation_and_ct_legacy_county_are_rejected(tmp_path: Path):
    corpus = _fixture_corpus(tmp_path / "sub-ratio")
    # tot_ratio sums to 1.0, but non-zero res_ratio sums to 0.90 -> must fail closed!
    _write_corpus_file(
        corpus,
        "hud_zip_cd119_2026q3.parquet",
        [
            {"year": 2026, "quarter": 3, "crosswalk_type": "zip_cd119", "zip5": "16229", "zcta3": "162", "geoid": "4215", "city": "FREEPORT", "State_Abbr": "PA", "res_ratio": 0.5, "bus_ratio": 0.5, "oth_ratio": 0.5, "tot_ratio": 0.5},
            {"year": 2026, "quarter": 3, "crosswalk_type": "zip_cd119", "zip5": "16229", "zcta3": "162", "geoid": "4216", "city": "FREEPORT", "State_Abbr": "PA", "res_ratio": 0.4, "bus_ratio": 0.5, "oth_ratio": 0.5, "tot_ratio": 0.5},
        ],
        raw_sha256="1" * 64,
        source_urls=["https://www.huduser.gov/hudapi/public/usps?type=5&query=All&year=2026&quarter=3"],
    )
    with pytest.raises(ValueError, match="ratio conservation failure"):
        pipeline.build(corpus, tmp_path / "out-sub-ratio")

    corpus_ct = _fixture_corpus(tmp_path / "ct-legacy")
    # Legacy CT county 09003 in HUD zip_county must be rejected by county-fips-2022 validation.
    _write_corpus_file(
        corpus_ct,
        "hud_zip_county_2026q3.parquet",
        [
            {"year": 2026, "quarter": 3, "crosswalk_type": "zip_county", "zip5": "06010", "zcta3": "060", "geoid": "09003", "city": "BRISTOL", "State_Abbr": "CT", "res_ratio": 1.0, "bus_ratio": 1.0, "oth_ratio": 1.0, "tot_ratio": 1.0},
        ],
        raw_sha256="2" * 64,
        source_urls=["https://www.huduser.gov/hudapi/public/usps?type=2&query=All&year=2026&quarter=3"],
    )
    with pytest.raises(ValueError, match="Planning Region"):
        pipeline.build(corpus_ct, tmp_path / "out-ct-legacy")


def test_census_cd119_county_and_ct_town_bridge_negative_controls(tmp_path: Path):
    cd_urls = [
        "https://www2.census.gov/geo/docs/maps-data/data/rel2020/cd-sld/tab20_cd11920_county20_natl.txt",
        "https://www2.census.gov/geo/docs/maps-data/data/rel2020/cd-sld/tab20_cd11920_cousub20_natl.txt",
    ]
    ct_urls = ["https://www2.census.gov/geo/docs/maps-data/data/rel2020/cd-sld/tab20_cd11920_cousub20_natl.txt"]

    def _run_with_cd(case: str, rows: list[dict], pattern: str) -> None:
        c = _fixture_corpus(tmp_path / case)
        _write_corpus_file(c, "rel2020_cd119_county_2022.parquet", rows, raw_sha256={"cd119_county": "4" * 64}, source_urls=cd_urls)
        with pytest.raises(ValueError, match=pattern):
            pipeline.build(c, tmp_path / f"out-{case}")

    def _run_with_ct(case: str, rows: list[dict], pattern: str) -> None:
        c = _fixture_corpus(tmp_path / case)
        _write_corpus_file(c, "rel2020_cd119_ct_town_bridge.parquet", rows, raw_sha256="5" * 64, source_urls=ct_urls)
        with pytest.raises(ValueError, match=pattern):
            pipeline.build(c, tmp_path / f"out-{case}")

    # 1. congress != 119
    bad = _cd119_county_fixture_rows()
    bad[0]["congress"] = 118
    _run_with_cd("bad-congress", bad, "119th Congress")

    # 2. CD/county state FIPS mismatch
    bad = _cd119_county_fixture_rows()
    bad[2]["county_fips_2022"] = "24031"
    _run_with_cd("state-mismatch", bad, "State FIPS mismatch")

    # 3. CT via_ct_town_bridge=False
    bad = _cd119_county_fixture_rows()
    bad[0]["via_ct_town_bridge"] = False
    _run_with_cd("ct-flag-false", bad, "via_ct_town_bridge")

    # 4. Non-CT via_ct_town_bridge=True
    bad = _cd119_county_fixture_rows()
    bad[2]["via_ct_town_bridge"] = True
    _run_with_cd("nonct-flag-true", bad, "via_ct_town_bridge")

    # 5. Negative area value
    bad = _cd119_county_fixture_rows()
    bad[2]["areawater_part"] = -1
    _run_with_cd("neg-area", bad, "non-negative")

    # 6. Non-zero arealand_part on water-only ZZ district
    bad = _cd119_county_fixture_rows()
    bad[3]["arealand_part"] = 10
    _run_with_cd("zz-nonzero-land", bad, "Water-only district")

    # 7. Precomputed share vs area-ratio mismatch
    bad = _cd119_county_fixture_rows()
    bad[0]["county_land_share_in_cd"] = 0.6
    _run_with_cd("share-area-mismatch", bad, "county_land_share_in_cd mismatch")

    # 8. County share conservation failure (drop one split CT row so county 09110 sums to 0.5)
    bad = [r for r in _cd119_county_fixture_rows() if r["cd_geoid_119"] != "0902"]
    _run_with_cd("county-share-sum", bad, "land share conservation failure")

    # 9. CT town bridge: split town mapping to two different Planning Regions
    bad_ct = _ct_town_bridge_fixture_rows()
    bad_ct[1]["county_fips_2022"] = "09140"
    _run_with_ct("ct-town-inconsistent-region", bad_ct, "inconsistent Planning Regions")

    # 10. CT town bridge: cd_land_share_from_town conservation failure (0901 sums to 0.25 without Berlin)
    bad_ct = [r for r in _ct_town_bridge_fixture_rows() if r["ct_town_fips"] != "0900304300"]
    _run_with_ct("ct-cd-share-sum", bad_ct, "cd_land_share_from_town conservation failure")

    # 11. Cross-table CT bridge <-> geo_cd119_county area sum mismatch (consistent CT bridge, mismatched county table)
    c_cross = _fixture_corpus(tmp_path / "ct-cross-mismatch")
    cd_mod = _cd119_county_fixture_rows()
    # Change 0901 & 0902 water area in geo_cd119_county from 15 to 99 (passes intra-table checks, fails cross-table!)
    cd_mod[0]["areawater_part"] = 99
    cd_mod[0]["areawater_cd"] = 99
    _write_corpus_file(c_cross, "rel2020_cd119_county_2022.parquet", cd_mod, raw_sha256={"cd119_county": "4" * 64}, source_urls=cd_urls)
    with pytest.raises(ValueError, match="Cross-table Connecticut bridge mismatch"):
        pipeline.build(c_cross, tmp_path / "out-ct-cross-mismatch")


def test_geo_crosswalks_registered_in_dictionary_odcs_mcp_local_publication_and_joins():
    expected = set(builder.TABLES)
    assert builder.FAMILY in local_publication.LOCAL_FAMILIES
    schemas = local_publication._family_schemas(builder.FAMILY)
    assert schemas is not None and set(schemas) == expected
    assert set(odcs_contracts.FAMILY_TABLES[builder.FAMILY]) == expected
    assert odcs_contracts.domain_for_family(builder.FAMILY) == ("RefSpec", ("spicygov",))
    assert expected <= set(dd.TABLES)
    assert expected <= dd.MCP_QUERYABLE
    assert expected <= set(mcp_server.TABLES)

    schemas = dd.expected_schemas()
    for table in expected:
        assert table in schemas

    declared_joins = {j.name for j in table_joins.JOINS}
    required_joins = {
        "fec_receipts.contributor_zip -> geo_zip_cd119.zip5",
        "fec_receipts.contributor_zip -> geo_zip_county.zip5",
        "irs_eo_bmf.zip_code -> geo_zip_cd119.zip5",
        "irs_eo_bmf.zip_code -> geo_zip_county.zip5",
        "sam_entities.zip_code -> geo_zip_cd119.zip5",
        "sam_entities.zip_code -> geo_zip_county.zip5",
        "lobbying_filings.registrant_zip -> geo_zip_cd119.zip5",
        "geo_cd119_county.district_geoid -> census_acs_congressional_district_observations.district_geoid",
        "geo_cd119_county.county_geoid -> census_acs_county_observations.county_geoid",
        "geo_cd119_ct_town_bridge.congress+district_geoid+county_geoid -> geo_cd119_county.congress+district_geoid+county_geoid",
    }
    assert required_joins <= declared_joins

    # Verify committed ODCS contract carries RefSpec geography concepts on all reviewed columns.
    loaded = odcs_contracts.load_enrolled_family_contract(builder.FAMILY)
    assert loaded is not None
    contract, _ = loaded
    assert contract["domain"] == "RefSpec"
    props_by_table = {
        tbl["name"]: {p["name"]: p for p in tbl["properties"]}
        for tbl in contract["schema"]
    }
    assert set(props_by_table) == expected

    def _ddk_concept(table: str, col: str) -> str | None:
        for cp in props_by_table[table][col].get("customProperties", ()):
            if cp.get("vendor") == "ddk" and cp.get("property") == "concept":
                return cp.get("value")
        return None

    assert _ddk_concept("geo_zip_cd119", "district_geoid") == "urn:ddk:geography:concept:cd-119"
    assert _ddk_concept("geo_zip_county", "county_geoid") == "urn:ddk:geography:concept:county-fips-2022"
    assert _ddk_concept("geo_cd119_county", "district_geoid") == "urn:ddk:geography:concept:cd-119"
    assert _ddk_concept("geo_cd119_county", "county_geoid") == "urn:ddk:geography:concept:county-fips-2022"
    assert _ddk_concept("geo_cd119_ct_town_bridge", "county_geoid_2020") == "urn:ddk:geography:concept:county-fips-2020"
    assert _ddk_concept("geo_cd119_ct_town_bridge", "county_geoid") == "urn:ddk:geography:concept:county-fips-2022"
    assert _ddk_concept("geo_cd119_ct_town_bridge", "ct_town_fips_2020") == "urn:ddk:geography:concept:ct-town-fips"
    assert _ddk_concept("geo_cd119_ct_town_bridge", "ct_town_fips_2022") == "urn:ddk:geography:concept:ct-town-fips"


def test_connecticut_tracts_match_across_the_2022_county_change(tmp_path: Path):
    shares = builder.CensusDistrictShares(
        builder.verify_corpus_file(_write_census_blocks(tmp_path, _CENSUS_PARTS))
    )
    assert shares.districts("09110400100", "06010") == {"0901": 1.0}
    assert shares.districts("09190999999", "06010") is None
    # Guam and the at-large states need no blocks at all.
    assert shares.districts("66010951900", "96910") == {"6698": 1.0}
    assert shares.districts("56021000200", "82001") == {"5600": 1.0}
    # Outside its own ZIP areas, a split tract is shared out by all of its housing.
    assert shares.districts("48453001301", "78768") == {"4837": 0.25, "4821": 0.75}


def test_census_blocks_never_guess_between_tracts_and_refuse_another_state(tmp_path: Path):
    clash = [*_CENSUS_PARTS, ("09005400100", "06790", "0905", 10, 20, 1)]
    shares = builder.CensusDistrictShares(builder.verify_corpus_file(_write_census_blocks(tmp_path, clash)))
    assert shares.ambiguous_tract_keys == {"09400100"} and shares.districts("09110400100", "06010") is None
    with pytest.raises(ValueError, match="State mismatch"):
        builder.CensusDistrictShares(
            builder.verify_corpus_file(_write_census_blocks(tmp_path, [("48453001301", "78704", "0621", 1, 1, 1)]))
        )


def test_main_district_is_withheld_where_census_housing_contradicts_it(tmp_path: Path, monkeypatch):
    # HUD's tract for 77020 lies outside the ZIP area, whose housing is all in another district.
    parts = [part for part in _CENSUS_PARTS if part[1] != "77020"]
    parts += [("48201211100", "77011", "4818", 500, 1200, 12), ("48201999900", "77020", "4829", 800, 1500, 10)]
    corpus = _fixture_corpus(tmp_path)
    _write_census_blocks(corpus, parts)
    with pytest.raises(ValueError, match="Census housing contradicts"):
        pipeline.build(corpus, tmp_path / "refused", hud_period="2026q3")
    monkeypatch.setattr(builder, "MAX_UNCONFIRMED_ZIP_SHARE", 0.5)
    pipeline.build(corpus, tmp_path / "out", hud_period="2026q3")
    rows = pq.read_table(tmp_path / "out/generation/geo_zip_cd119.parquet").to_pylist()
    houston = [row for row in rows if row["zip5"] == "77020"]
    assert [(row["district_geoid"], row["is_primary_cd"]) for row in houston] == [("4818", False)]
    assert houston[0]["census_housing_share"] == 0.0


def test_every_congress_keeps_its_own_rows(tmp_path: Path):
    corpus = _fixture_corpus(tmp_path)
    pipeline.build(corpus, tmp_path / "out", hud_period="2026q3")
    generation = tmp_path / "out/generation"
    rows = pq.read_table(generation / "geo_zip_congressional_districts.parquet").to_pylist()
    current = pq.read_table(generation / "geo_zip_cd119.parquet").to_pylist()

    # The 119th's rows are the ones geo_zip_cd119 states.
    shared = set(rows[0]) - {"congress_start", "congress_end", "geoid_status"}
    assert [{name: row[name] for name in shared} for row in rows if row["congress"] == 119] == [
        {name: row[name] for name in shared} for row in current
    ]
    assert {(row["congress"], row["congress_start"], row["congress_end"]) for row in rows} == {
        (119, date(2025, 1, 3), date(2027, 1, 3)),
        (120, date(2027, 1, 3), date(2029, 1, 3)),
    }
    austin = {(r["congress"], r["district_geoid"]): (r["tot_ratio"], r["is_primary_cd"]) for r in rows if r["zip5"] == "78704"}
    assert austin == {(119, "4837"): (1.0, True), (120, "4810"): (0.6, True), (120, "4837"): (0.4, False)}
    wake = [(row["congress"], row["district_geoid"]) for row in rows if row["zip5"] == "96898"]
    assert wake == [(119, None), (120, None)]
    # HUD's own district describes one Congress only.
    assert "hud_primary_district_geoid" not in rows[0]

    assert builder.congress_dates(74) == (date(1935, 1, 3), date(1937, 1, 3))
    with pytest.raises(ValueError, match="did not start on January 3"):
        builder.congress_dates(73)
    (corpus / "census_tract_zcta_cd120_2020.parquet").unlink()
    with pytest.raises((ValueError, FileNotFoundError)):
        pipeline.build(corpus, tmp_path / "missing", hud_period="2026q3")


def _as_quarter(corpus: Path, year: int, quarter: int) -> Path:
    """The same corpus, stated by HUD for another quarter."""
    moved = corpus.parent / f"corpus-{year}q{quarter}"
    moved.mkdir()
    for path in corpus.glob("*.parquet"):
        rows = [{**row, **({"year": year, "quarter": quarter} if "quarter" in row else {})}
                for row in pq.read_table(path).to_pylist()]
        receipt = json.loads(Path(f"{path}.sha256.json").read_text())
        _write_corpus_file(moved, path.name.replace("2026q3", f"{year}q{quarter}"), rows,
                           raw_sha256=receipt["raw_sha256"], source_urls=receipt["source_urls"])
    return moved


def test_rows_of_a_congress_that_is_over_are_locked(tmp_path: Path):
    assert builder.closed_congresses(2027, 1, (119, 120)) == frozenset()  # January 1 comes before January 3.
    assert builder.closed_congresses(2027, 2, (119, 120)) == {119}

    corpus = _fixture_corpus(tmp_path)
    pipeline.build(corpus, tmp_path / "first", hud_period="2026q3")
    published = tmp_path / "first/generation"
    later = _as_quarter(corpus, 2027, 2)
    # The 119th's block file changes too, which must not reach its published rows.
    _write_census_blocks(later, [(*part[:2], "4801", *part[3:]) if part[2] == "4837" else part for part in _CENSUS_PARTS])
    with pytest.raises(ValueError, match="name the published tables"):
        pipeline.build(later, tmp_path / "refused", hud_period="2027q2")
    pipeline.build(later, tmp_path / "second", hud_period="2027q2", published_dir=published)
    updated = tmp_path / "second/generation"

    assert pq.read_table(updated / "geo_zip_cd119.parquet").equals(pq.read_table(published / "geo_zip_cd119.parquet"))
    name = "geo_zip_congressional_districts.parquet"
    before, after = (pq.read_table(folder / name).to_pylist() for folder in (published, updated))
    assert [r for r in after if r["congress"] == 119] == [r for r in before if r["congress"] == 119]
    assert {r["period"] for r in after if r["congress"] == 120} == {"2027Q2"}


def test_hud_district_stands_where_only_it_agrees_with_census_housing(tmp_path: Path):
    # HUD's tract for 77020 lies in another district, but its district file names the one the housing is in.
    parts = [part for part in _CENSUS_PARTS if part[1] != "77020"]
    parts += [("48201211100", "77011", "4829", 500, 1200, 12), ("48201999900", "77020", "4818", 800, 1500, 10)]
    corpus = _fixture_corpus(tmp_path)
    _write_census_blocks(corpus, parts)
    # Next Congress, half the ZIP's own housing gets a new district.
    _write_census_blocks(corpus, [*parts[:-1], ("48201999900", "77020", "4818", 300, 700, 5),
                                  ("48201999900", "77020", "4807", 500, 800, 5)], congress=120)
    pipeline.build(corpus, tmp_path / "out", hud_period="2026q3")
    following = {
        row["district_geoid"]: (row["tot_ratio"], row["is_primary_cd"], row["district_method"])
        for row in pq.read_table(tmp_path / "out/generation/geo_zip_congressional_districts.parquet").to_pylist()
        if row["zip5"] == "77020" and row["congress"] == 120
    }
    assert following == {
        "4807": (0.625, True, builder.METHOD_ZIP_AREA),
        "4818": (0.375, False, builder.METHOD_ZIP_AREA),
    }
    rows = pq.read_table(tmp_path / "out/generation/geo_zip_cd119.parquet").to_pylist()
    houston = {row["source_cd_geoid"]: row for row in rows if row["zip5"] == "77020"}
    assert set(houston) == {"4818", "0048"}
    assert houston["4818"]["is_primary_cd"] is True and houston["4818"]["census_housing_share"] == 1.0
    assert {row["district_method"] for row in houston.values()} == {builder.METHOD_HUD}


def _census_downloads(root: Path) -> dict[str, Any]:
    """The three Census downloads, in their published layouts."""
    root.mkdir(parents=True, exist_ok=True)
    districts = root / "cd119.zip"
    with zipfile.ZipFile(districts, "w") as archive:
        archive.writestr("NationalCD119.txt", "GEOID,CDFP\r\n484530013011000,37\r\n484530013011001,21\r\n484530013011002,37\r\n720019563001000,98\r\n")
        archive.writestr("48_TX_CD119.txt", "GEOID,CDFP\r\n484530013011000,37\r\n")
    zip_areas = root / "tab20_zcta520_tabblock20_natl.txt"
    zip_areas.write_text(
        "\ufeffOID_ZCTA5_20|GEOID_ZCTA5_20|GEOID_TABBLOCK_20|AREALAND_PART\n"
        "1|78704|484530013011000|5\n2|78745|484530013011001|5\n||484530013011002|5\n3|00601|720019563001000|5\n"
    )
    counts = root / "pl"
    counts.mkdir()
    for state, blocks in (
        ("tx", {"484530013011000": (18, 10), "484530013011001": (60, 30), "484530013011002": (0, 0)}),
        ("pr", {"720019563001000": (7, 4)}),
    ):
        lines = []
        for level, block, (people, homes) in [("140", "48453001301", (78, 40)), *(("750", b, c) for b, c in blocks.items())]:
            fields = [""] * 97
            fields[2], fields[9], fields[90], fields[91] = level, block, str(people), str(homes)
            fields[86] = "Do\xf1a Ana"
            lines.append("|".join(fields))
        with zipfile.ZipFile(counts / f"{state}2020.pl.zip", "w") as archive:
            archive.writestr(f"{state}geo2020.pl", "\n".join(lines).encode("latin-1"))
    return {"districts_zip": districts, "zip_areas": zip_areas, "counts_dir": counts}


def test_census_block_parts_are_built_from_the_published_downloads(tmp_path: Path):
    path, receipt = census_blocks.build(**_census_downloads(tmp_path / "raw"), output_dir=tmp_path / "out", expected_blocks=4)
    rows = {(r["tract_geoid"], r["zcta5"], r["cd_geoid_119"]): r for r in pq.read_table(path).to_pylist()}
    assert set(rows) == {
        ("48453001301", "78704", "4837"),
        ("48453001301", "78745", "4821"),
        ("48453001301", None, "4837"),
        ("72001956300", "00601", "7298"),
    }
    assert rows[("48453001301", "78704", "4837")]["housing_units"] == 10
    assert rows[("48453001301", "78745", "4821")]["population"] == 60
    assert receipt["totals"] == {"blocks": 4, "housing_units": 44, "population": 85}
    # The receipt is one the crosswalk builder accepts, and the parts place a tract by the ZIP it is in.
    shares = builder.CensusDistrictShares(builder.verify_corpus_file(path))
    assert shares.districts("48453001301", "78704") == {"4837": 1.0}
    with pytest.raises(ValueError, match="Use a fresh"):
        census_blocks.build(**_census_downloads(tmp_path / "again"), output_dir=tmp_path / "out", expected_blocks=4)


def test_census_block_parts_name_their_congress(tmp_path: Path):
    downloads = _census_downloads(tmp_path / "raw")
    with pytest.raises(ValueError, match="exactly one NationalCD120.txt"):
        census_blocks.build(**downloads, output_dir=tmp_path / "wrong", congress=120, expected_blocks=4)
    with zipfile.ZipFile(downloads["districts_zip"]) as archive:
        lines = archive.read("NationalCD119.txt")
    with zipfile.ZipFile(downloads["districts_zip"], "w") as archive:
        archive.writestr("NationalCD120.txt", lines)
    path, receipt = census_blocks.build(**downloads, output_dir=tmp_path / "out", congress=120, expected_blocks=4)
    assert path.name == "census_tract_zcta_cd120_2020.parquet"
    assert "/2027/120-congressional-district-befs/cd120.zip" in receipt["source_urls"][0]
    shares = builder.CensusDistrictShares(builder.verify_corpus_file(path), 120)
    assert shares.districts("48453001301", "78704") == {"4837": 1.0}
    with pytest.raises(ValueError, match="missing required columns"):
        builder.CensusDistrictShares(builder.verify_corpus_file(path), 119)


def test_census_block_parts_refuse_a_missing_state(tmp_path: Path):
    downloads = _census_downloads(tmp_path / "raw")
    (downloads["counts_dir"] / "pr2020.pl.zip").unlink()
    with pytest.raises(ValueError, match="have no 2020 counts"):
        census_blocks.build(**downloads, output_dir=tmp_path / "out", expected_blocks=4)
    with pytest.raises(ValueError, match="Expected 5 blocks"):
        census_blocks.build(**_census_downloads(tmp_path / "short"), output_dir=tmp_path / "out2", expected_blocks=5)


def test_published_descriptions_hold_no_unfilled_placeholder():
    text = dd.DEFAULT_DESCRIPTIONS.read_text(encoding="utf-8")
    assert re.findall(r"__[A-Z]{2,}__", text) == []


@pytest.mark.parametrize("counties, district", [
    (["00060"], "6098"),  # American Samoa, as HUD writes it
    (["69110"], "6998"),
    (["69100", "69120"], "6998"),
    (["00068"], None),  # the Marshall Islands have no delegate
    (["48453"], None),  # a state with several districts needs more than a county
    (["69110", "48453"], None),
])
def test_a_county_places_a_zip_only_in_a_state_or_territory_with_one_district(counties, district):
    rows = [{**dict.fromkeys(builder._SHARED_ZIP_FIELDS, "x"), "source_county_geoid": county,
             **dict.fromkeys(builder._RATIOS, 1 / len(counties))} for county in counties]
    placed = builder._place_by_county(rows)
    assert [row["district_geoid"] for row in placed] == ([district] if district else [])
    assert all(row["tot_ratio"] == pytest.approx(1.0) for row in placed)
