"""Unit, contract, ratio-conservation, and plain-SQL join tests for geo-crosswalks (ss-5s7x)."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs import data_dictionary as dd
from spicy_regs import local_publication, mcp_server, odcs_contracts, table_joins
from spicy_regs.pipelines import geo_crosswalks as pipeline
from spicy_regs.transforms import build_geo_crosswalks as builder


def _write_corpus_file(
    directory: Path,
    filename: str,
    rows: list[dict],
    *,
    raw_sha256: str | dict[str, str],
    source_urls: list[str],
) -> Path:
    path = directory / filename
    tbl = pa.Table.from_pylist(rows)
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
            # Wake Island non-represented territory 6800
            {"year": 2026, "quarter": 3, "crosswalk_type": "zip_cd119", "zip5": "96898", "zcta3": "968", "geoid": "6800", "city": "WAKE ISLAND", "State_Abbr": "HI", "res_ratio": 0.0, "bus_ratio": 1.0, "oth_ratio": 0.0, "tot_ratio": 1.0},
        ],
        raw_sha256="1" * 64,
        source_urls=["https://www.huduser.gov/hudapi/public/usps?type=5&query=All&year=2026&quarter=3"],
    )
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
        [
            {"congress": 119, "cd_geoid_119": "0901", "cd_name": "Congressional District 1", "State_Abbr": "CT", "county_fips_2022": "09110", "county_name": "Capitol Planning Region", "via_ct_town_bridge": True, "arealand_cd": 1000, "areawater_cd": 10, "arealand_county": 1000, "areawater_county": 10, "arealand_part": 1000, "areawater_part": 10, "county_land_share_in_cd": 1.0, "cd_land_share_from_county": 1.0, "county_cd_count": 1, "is_split_county": False, "cd_exact_land_share": 1.0, "requires_manski_bounds": False},
            {"congress": 119, "cd_geoid_119": "1198", "cd_name": "Delegate District (at Large)", "State_Abbr": "DC", "county_fips_2022": "11001", "county_name": "District of Columbia", "via_ct_town_bridge": False, "arealand_cd": 500, "areawater_cd": 50, "arealand_county": 500, "areawater_county": 50, "arealand_part": 500, "areawater_part": 50, "county_land_share_in_cd": 1.0, "cd_land_share_from_county": 1.0, "county_cd_count": 1, "is_split_county": False, "cd_exact_land_share": 1.0, "requires_manski_bounds": False},
            # Water-only ZZ district (arealand_part == 0)
            {"congress": 119, "cd_geoid_119": "33ZZ", "cd_name": "Congressional Districts not defined", "State_Abbr": "NH", "county_fips_2022": "33015", "county_name": "Rockingham County", "via_ct_town_bridge": False, "arealand_cd": 0, "areawater_cd": 131522062, "arealand_county": 1800, "areawater_county": 131522062, "arealand_part": 0, "areawater_part": 131522062, "county_land_share_in_cd": 0.0, "cd_land_share_from_county": 1.0, "county_cd_count": 2, "is_split_county": True, "cd_exact_land_share": 0.0, "requires_manski_bounds": True},
            {"congress": 119, "cd_geoid_119": "3301", "cd_name": "Congressional District 1", "State_Abbr": "NH", "county_fips_2022": "33015", "county_name": "Rockingham County", "via_ct_town_bridge": False, "arealand_cd": 1800, "areawater_cd": 100, "arealand_county": 1800, "areawater_county": 131522162, "arealand_part": 1800, "areawater_part": 100, "county_land_share_in_cd": 1.0, "cd_land_share_from_county": 1.0, "county_cd_count": 2, "is_split_county": True, "cd_exact_land_share": 0.0, "requires_manski_bounds": True},
        ],
        raw_sha256={"cd119_county": "4" * 64, "cd119_cousub": "5" * 64},
        source_urls=[
            "https://www2.census.gov/geo/docs/maps-data/data/rel2020/cd-sld/tab20_cd11920_county20_natl.txt",
            "https://www2.census.gov/geo/docs/maps-data/data/rel2020/cd-sld/tab20_cd11920_cousub20_natl.txt",
        ],
    )
    _write_corpus_file(
        corpus,
        "rel2020_cd119_ct_town_bridge.parquet",
        [
            {"congress": 119, "cd_geoid_119": "0901", "cd_name": "Congressional District 1", "State_Abbr": "CT", "ct_town_fips": "0900331240", "town_name": "GLASTONBURY TOWN", "county_fips_2020": "09003", "county_fips_2022": "09110", "arealand_cd": 1000, "arealand_cousub": 500, "arealand_part": 100, "areawater_part": 5, "town_land_share_in_cd": 0.2, "cd_land_share_from_town": 0.1},
            {"congress": 119, "cd_geoid_119": "0902", "cd_name": "Congressional District 2", "State_Abbr": "CT", "ct_town_fips": "0900331240", "town_name": "GLASTONBURY TOWN", "county_fips_2020": "09003", "county_fips_2022": "09110", "arealand_cd": 2000, "arealand_cousub": 500, "arealand_part": 400, "areawater_part": 15, "town_land_share_in_cd": 0.8, "cd_land_share_from_town": 0.2},
            {"congress": 119, "cd_geoid_119": "0901", "cd_name": "Congressional District 1", "State_Abbr": "CT", "ct_town_fips": "0900304300", "town_name": "BERLIN TOWN", "county_fips_2020": "09003", "county_fips_2022": "09110", "arealand_cd": 1000, "arealand_cousub": 300, "arealand_part": 300, "areawater_part": 10, "town_land_share_in_cd": 1.0, "cd_land_share_from_town": 0.3},
        ],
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
    assert cd_rows[("77020", "0048")]["district_geoid"] is None
    assert cd_rows[("77020", "0048")]["geoid_status"] == "hud_unassigned_district"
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


def test_verify_corpus_file_refuses_tampered_checksum_or_missing_receipt(tmp_path: Path):
    corpus = _fixture_corpus(tmp_path)
    target = corpus / "hud_zip_cd119_2026q3.parquet"
    meta_path = Path(f"{target}.sha256.json")

    meta = json.loads(meta_path.read_text())
    meta["parquet_sha256"] = "0" * 64
    meta_path.write_text(json.dumps(meta))
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        builder.verify_corpus_file(target)

    meta_path.unlink()
    with pytest.raises(FileNotFoundError, match="companion checksum receipt"):
        builder.verify_corpus_file(target)


def test_refspec_geoid_validators_enforce_ct_planning_regions_and_reject_retired_codes():
    assert builder.validate_county_fips_2022("09110") == "09110"
    assert builder.validate_county_fips_2022("48201") == "48201"
    for bad in ("09001", "09015", "02261", "46113", "51515", "01000", "01999", "23099", "901"):
        with pytest.raises(ValueError):
            builder.validate_county_fips_2022(bad)

    assert builder.validate_cd119_geoid("0200") == "0200"
    assert builder.validate_cd119_geoid("1198") == "1198"
    assert builder.validate_cd119_geoid("17ZZ") == "17ZZ"
    for bad in ("0600", "1100", "7200", "902", "0012", "9901"):
        with pytest.raises(ValueError):
            builder.validate_cd119_geoid(bad)


def test_ratio_conservation_and_size_ceiling_guards_fail_closed(tmp_path: Path):
    corpus = _fixture_corpus(tmp_path)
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
        pipeline.build(corpus, tmp_path / "bad-ratio")

    # Restore valid fixture and verify max_family_bytes ceiling fails closed.
    corpus2 = _fixture_corpus(tmp_path / "size-case")
    with pytest.raises(ValueError, match="exceeds"):
        pipeline.build(corpus2, tmp_path / "too-big", max_family_bytes=100)


def test_geo_crosswalks_registered_in_dictionary_odcs_mcp_local_publication_and_joins():
    expected = set(builder.TABLES)
    assert builder.FAMILY in local_publication.LOCAL_FAMILIES
    assert set(local_publication._family_schemas(builder.FAMILY)) == expected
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
