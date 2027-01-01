"""Comprehensive tests and planted negative controls for Wave 2B-2 ``usda-census-ag`` (6 tables)."""

from __future__ import annotations

import gzip
import hashlib
import json
from pathlib import Path
import re

import pyarrow.parquet as pq
import pytest
from spicy_docs.sources.usda_nass_census import (
    UsdaNassForbiddenEndpointError,
    validate_retained_source_url,
)

from scripts import check_rollup_freshness as freshness
from spicy_regs import (
    data_dictionary,
    ddk_bridge,
    local_publication,
    mcp_server,
    odcs_contracts,
    table_joins,
)
from spicy_regs.pipelines import usda_census_ag as coa_pipeline
from spicy_regs.source_evidence import _LOCAL_PATH
from spicy_regs.transforms import build_usda_census_ag as coa_mod
from spicy_regs.transforms.usda_parquet import (
    SPICYDASH_MAX_BLOCK_BYTES,
    verify_source_blocks_layout,
)

_QS_HEADER = [
    "SOURCE_DESC",
    "SECTOR_DESC",
    "GROUP_DESC",
    "COMMODITY_DESC",
    "CLASS_DESC",
    "PRODN_PRACTICE_DESC",
    "UTIL_PRACTICE_DESC",
    "STATISTICCAT_DESC",
    "UNIT_DESC",
    "SHORT_DESC",
    "DOMAIN_DESC",
    "DOMAINCAT_DESC",
    "AGG_LEVEL_DESC",
    "STATE_ANSI",
    "STATE_FIPS_CODE",
    "STATE_ALPHA",
    "STATE_NAME",
    "ASD_CODE",
    "ASD_DESC",
    "COUNTY_ANSI",
    "COUNTY_CODE",
    "COUNTY_NAME",
    "REGION_DESC",
    "ZIP_5",
    "WATERSHED_CODE",
    "WATERSHED_DESC",
    "CONGR_DISTRICT_CODE",
    "COUNTRY_CODE",
    "COUNTRY_NAME",
    "LOCATION_DESC",
    "YEAR",
    "FREQ_DESC",
    "BEGIN_CODE",
    "END_CODE",
    "REFERENCE_PERIOD_DESC",
    "WEEK_ENDING",
    "LOAD_TIME",
    "VALUE",
    "CV_%",
]


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _qs_row(
    *,
    year: int,
    agg_level: str,
    state_fips: str,
    state_alpha: str,
    state_name: str,
    county_code: str = "",
    county_name: str = "",
    short_desc: str,
    domain_desc: str = "TOTAL",
    domaincat_desc: str = "NOT SPECIFIED",
    unit_desc: str = "OPERATIONS",
    value: str,
    cv: str = "",
) -> str:
    cells = {col: "" for col in _QS_HEADER}
    cells.update({
        "SOURCE_DESC": "CENSUS",
        "SECTOR_DESC": "DEMOGRAPHICS",
        "GROUP_DESC": "FARMS & LAND & ASSETS",
        "COMMODITY_DESC": "FARM OPERATIONS",
        "UNIT_DESC": unit_desc,
        "SHORT_DESC": short_desc,
        "DOMAIN_DESC": domain_desc,
        "DOMAINCAT_DESC": domaincat_desc,
        "AGG_LEVEL_DESC": agg_level,
        "STATE_ANSI": "" if state_fips == "99" else state_fips,
        "STATE_FIPS_CODE": state_fips,
        "STATE_ALPHA": state_alpha,
        "STATE_NAME": state_name,
        "COUNTY_ANSI": county_code,
        "COUNTY_CODE": county_code,
        "COUNTY_NAME": county_name,
        "YEAR": str(year),
        "FREQ_DESC": "ANNUAL",
        "REFERENCE_PERIOD_DESC": "YEAR",
        "VALUE": value,
        "CV_%": cv,
    })
    return "\t".join(cells[col] for col in _QS_HEADER)


def _build_synthetic_quickstats_gz(*, year: int = 2022) -> bytes:
    """Build a realistic gzipped QuickStats TSV covering 48-state, CT, AK, PR, 998/999, (D), Yi bounds, MacDonald, livestock, and demographics."""
    rows: list[str] = ["\t".join(_QS_HEADER)]

    # US National + State totals (IA, CT, AK, PR)
    rows.extend([
        _qs_row(
            year=year, agg_level="NATIONAL", state_fips="99", state_alpha="US", state_name="US TOTAL",
            short_desc="FARM OPERATIONS - NUMBER OF OPERATIONS", unit_desc="OPERATIONS", value="1,900,487", cv="1.2",
        ),
        _qs_row(
            year=year, agg_level="NATIONAL", state_fips="99", state_alpha="US", state_name="US TOTAL",
            short_desc="FARM OPERATIONS - ACRES OPERATED", unit_desc="ACRES", value="880,100,848", cv="1.1",
        ),
        _qs_row(
            year=year, agg_level="STATE", state_fips="19", state_alpha="IA", state_name="IOWA",
            short_desc="FARM OPERATIONS - NUMBER OF OPERATIONS", unit_desc="OPERATIONS", value="2,000", cv="0.9",
        ),
        _qs_row(
            year=year, agg_level="STATE", state_fips="19", state_alpha="IA", state_name="IOWA",
            short_desc="FARM OPERATIONS - ACRES OPERATED", unit_desc="ACRES", value="100,000", cv="0.8",
        ),
        _qs_row(
            year=year, agg_level="STATE", state_fips="19", state_alpha="IA", state_name="IOWA",
            short_desc="HOGS - INVENTORY", unit_desc="HEAD", value="25,000", cv="1.4",
        ),
        _qs_row(
            year=year, agg_level="STATE", state_fips="19", state_alpha="IA", state_name="IOWA",
            short_desc="HOGS - OPERATIONS WITH INVENTORY", unit_desc="OPERATIONS", value="50", cv="1.1",
        ),
        _qs_row(
            year=year, agg_level="STATE", state_fips="09", state_alpha="CT", state_name="CONNECTICUT",
            short_desc="FARM OPERATIONS - NUMBER OF OPERATIONS", unit_desc="OPERATIONS", value="5,058", cv="2.1",
        ),
        _qs_row(
            year=year, agg_level="STATE", state_fips="02", state_alpha="AK", state_name="ALASKA",
            short_desc="FARM OPERATIONS - NUMBER OF OPERATIONS", unit_desc="OPERATIONS", value="1,173", cv="3.0",
        ),
        _qs_row(
            year=year, agg_level="STATE", state_fips="72", state_alpha="PR", state_name="PUERTO RICO",
            short_desc="FARM OPERATIONS - NUMBER OF OPERATIONS", unit_desc="OPERATIONS", value="7,602", cv="2.5",
        ),
    ])

    # IA County 19153 (Polk): published land_in_farms (40,000 acres) + interior MacDonald midpoint (crosses 50% in 500-999 bin)
    rows.extend([
        _qs_row(
            year=year, agg_level="COUNTY", state_fips="19", state_alpha="IA", state_name="IOWA",
            county_code="153", county_name="POLK",
            short_desc="FARM OPERATIONS - NUMBER OF OPERATIONS", unit_desc="OPERATIONS", value="1,000", cv="2.0",
        ),
        _qs_row(
            year=year, agg_level="COUNTY", state_fips="19", state_alpha="IA", state_name="IOWA",
            county_code="153", county_name="POLK",
            short_desc="FARM OPERATIONS - ACRES OPERATED", unit_desc="ACRES", value="40,000", cv="1.5",
        ),
        # Area bins for Polk: 100-139 (10,000 ac), 500-999 (20,000 ac), 1,000-1,999 (10,000 ac)
        # 50% of 40,000 = 20,000 -> halfway through 500-999 bin -> 500 + (999 - 500) * (10000 / 20000) = 749.5
        _qs_row(
            year=year, agg_level="COUNTY", state_fips="19", state_alpha="IA", state_name="IOWA",
            county_code="153", county_name="POLK",
            short_desc="FARM OPERATIONS - ACRES OPERATED", domain_desc="AREA OPERATED",
            domaincat_desc="AREA OPERATED: (100 TO 139 ACRES)", unit_desc="ACRES", value="10,000",
        ),
        _qs_row(
            year=year, agg_level="COUNTY", state_fips="19", state_alpha="IA", state_name="IOWA",
            county_code="153", county_name="POLK",
            short_desc="FARM OPERATIONS - ACRES OPERATED", domain_desc="AREA OPERATED",
            domaincat_desc="AREA OPERATED: (500 TO 999 ACRES)", unit_desc="ACRES", value="20,000",
        ),
        _qs_row(
            year=year, agg_level="COUNTY", state_fips="19", state_alpha="IA", state_name="IOWA",
            county_code="153", county_name="POLK",
            short_desc="FARM OPERATIONS - ACRES OPERATED", domain_desc="AREA OPERATED",
            domaincat_desc="AREA OPERATED: (1,000 TO 1,999 ACRES)", unit_desc="ACRES", value="10,000",
        ),
        # Livestock published in Polk
        _qs_row(
            year=year, agg_level="COUNTY", state_fips="19", state_alpha="IA", state_name="IOWA",
            county_code="153", county_name="POLK",
            short_desc="HOGS - INVENTORY", unit_desc="HEAD", value="10,000", cv="3.1",
        ),
        _qs_row(
            year=year, agg_level="COUNTY", state_fips="19", state_alpha="IA", state_name="IOWA",
            county_code="153", county_name="POLK",
            short_desc="HOGS - OPERATIONS WITH INVENTORY", unit_desc="OPERATIONS", value="20", cv="2.4",
        ),
    ])

    # IA County 19169 (Story): suppressed (D) land_in_farms + published bin ops -> Yi bounds,
    # Open-ended 2,000+ acre MacDonald bin without published detail.
    rows.extend([
        _qs_row(
            year=year, agg_level="COUNTY", state_fips="19", state_alpha="IA", state_name="IOWA",
            county_code="169", county_name="STORY",
            short_desc="FARM OPERATIONS - NUMBER OF OPERATIONS", unit_desc="OPERATIONS", value="500", cv="2.1",
        ),
        _qs_row(
            year=year, agg_level="COUNTY", state_fips="19", state_alpha="IA", state_name="IOWA",
            county_code="169", county_name="STORY",
            short_desc="FARM OPERATIONS - ACRES OPERATED", unit_desc="ACRES", value="(D)", cv="(D)",
        ),
        _qs_row(
            year=year, agg_level="COUNTY", state_fips="19", state_alpha="IA", state_name="IOWA",
            county_code="169", county_name="STORY",
            short_desc="FARM OPERATIONS - NUMBER OF OPERATIONS", domain_desc="AREA OPERATED",
            domaincat_desc="AREA OPERATED: (100 TO 139 ACRES)", unit_desc="OPERATIONS", value="100",
        ),
        _qs_row(
            year=year, agg_level="COUNTY", state_fips="19", state_alpha="IA", state_name="IOWA",
            county_code="169", county_name="STORY",
            short_desc="FARM OPERATIONS - ACRES OPERATED", domain_desc="AREA OPERATED",
            domaincat_desc="AREA OPERATED: (100 TO 139 ACRES)", unit_desc="ACRES", value="12,000",
        ),
        _qs_row(
            year=year, agg_level="COUNTY", state_fips="19", state_alpha="IA", state_name="IOWA",
            county_code="169", county_name="STORY",
            short_desc="FARM OPERATIONS - ACRES OPERATED", domain_desc="AREA OPERATED",
            domaincat_desc="AREA OPERATED: (2,000 OR MORE ACRES)", unit_desc="ACRES", value="30,000",
        ),
        # Suppressed Hogs in Story with published size-bin operations -> deterministic Yi bounds!
        _qs_row(
            year=year, agg_level="COUNTY", state_fips="19", state_alpha="IA", state_name="IOWA",
            county_code="169", county_name="STORY",
            short_desc="HOGS - INVENTORY", unit_desc="HEAD", value="(D)", cv="(D)",
        ),
        _qs_row(
            year=year, agg_level="COUNTY", state_fips="19", state_alpha="IA", state_name="IOWA",
            county_code="169", county_name="STORY",
            short_desc="HOGS - OPERATIONS WITH INVENTORY", unit_desc="OPERATIONS", value="15",
        ),
        _qs_row(
            year=year, agg_level="COUNTY", state_fips="19", state_alpha="IA", state_name="IOWA",
            county_code="169", county_name="STORY",
            short_desc="HOGS - OPERATIONS WITH INVENTORY", domain_desc="INVENTORY OF HOGS",
            domaincat_desc="INVENTORY OF HOGS: (100 TO 199 HEAD)", unit_desc="OPERATIONS", value="10",
        ),
        _qs_row(
            year=year, agg_level="COUNTY", state_fips="19", state_alpha="IA", state_name="IOWA",
            county_code="169", county_name="STORY",
            short_desc="HOGS - OPERATIONS WITH INVENTORY", domain_desc="INVENTORY OF HOGS",
            domaincat_desc="INVENTORY OF HOGS: (500 TO 999 HEAD)", unit_desc="OPERATIONS", value="5",
        ),
    ])

    # IA County 19113 (Linn): second suppressed (D) county for state adding-up tightening
    rows.extend([
        _qs_row(
            year=year, agg_level="COUNTY", state_fips="19", state_alpha="IA", state_name="IOWA",
            county_code="113", county_name="LINN",
            short_desc="FARM OPERATIONS - NUMBER OF OPERATIONS", unit_desc="OPERATIONS", value="500",
        ),
        _qs_row(
            year=year, agg_level="COUNTY", state_fips="19", state_alpha="IA", state_name="IOWA",
            county_code="113", county_name="LINN",
            short_desc="FARM OPERATIONS - ACRES OPERATED", unit_desc="ACRES", value="(D)", cv="(D)",
        ),
        _qs_row(
            year=year, agg_level="COUNTY", state_fips="19", state_alpha="IA", state_name="IOWA",
            county_code="113", county_name="LINN",
            short_desc="FARM OPERATIONS - NUMBER OF OPERATIONS", domain_desc="AREA OPERATED",
            domaincat_desc="AREA OPERATED: (260 TO 499 ACRES)", unit_desc="OPERATIONS", value="100",
        ),
        _qs_row(
            year=year, agg_level="COUNTY", state_fips="19", state_alpha="IA", state_name="IOWA",
            county_code="113", county_name="LINN",
            short_desc="HOGS - INVENTORY", unit_desc="HEAD", value="(D)", cv="(D)",
        ),
        _qs_row(
            year=year, agg_level="COUNTY", state_fips="19", state_alpha="IA", state_name="IOWA",
            county_code="113", county_name="LINN",
            short_desc="HOGS - OPERATIONS WITH INVENTORY", unit_desc="OPERATIONS", value="15",
        ),
        _qs_row(
            year=year, agg_level="COUNTY", state_fips="19", state_alpha="IA", state_name="IOWA",
            county_code="113", county_name="LINN",
            short_desc="HOGS - OPERATIONS WITH INVENTORY", domain_desc="INVENTORY OF HOGS",
            domaincat_desc="INVENTORY OF HOGS: (500 TO 999 HEAD)", unit_desc="OPERATIONS", value="15",
        ),
    ])

    # Producer demographics (2022 all_producers vs 2007 principal_operators)
    if year >= 2017:
        demo_short = "PRODUCERS, FEMALE - NUMBER OF PRODUCERS"
        demo_unit = "PRODUCERS"
    else:
        demo_short = "OPERATORS, PRINCIPAL, FEMALE - NUMBER OF OPERATORS"
        demo_unit = "OPERATORS"
    rows.append(
        _qs_row(
            year=year, agg_level="COUNTY", state_fips="19", state_alpha="IA", state_name="IOWA",
            county_code="153", county_name="POLK",
            short_desc=demo_short, unit_desc=demo_unit, value="620", cv="3.5",
        )
    )

    # CT legacy county 09001, AK NASS Ag Area 02020, PR NASS Ag Region 72001, and NASS 998/999 combined-other residual
    rows.extend([
        _qs_row(
            year=year, agg_level="COUNTY", state_fips="09", state_alpha="CT", state_name="CONNECTICUT",
            county_code="001", county_name="FAIRFIELD",
            short_desc="FARM OPERATIONS - NUMBER OF OPERATIONS", unit_desc="OPERATIONS", value="310", cv="4.2",
        ),
        _qs_row(
            year=year, agg_level="COUNTY", state_fips="02", state_alpha="AK", state_name="ALASKA",
            county_code="020", county_name="ANCHORAGE",
            short_desc="FARM OPERATIONS - NUMBER OF OPERATIONS", unit_desc="OPERATIONS", value="412", cv="5.0",
        ),
        _qs_row(
            year=year, agg_level="COUNTY", state_fips="02", state_alpha="AK", state_name="ALASKA",
            county_code="020", county_name="ANCHORAGE",
            short_desc=demo_short, unit_desc=demo_unit, value="290", cv="5.5",
        ),
        _qs_row(
            year=year, agg_level="COUNTY", state_fips="72", state_alpha="PR", state_name="PUERTO RICO",
            county_code="001", county_name="UTUADO",
            short_desc="FARM OPERATIONS - NUMBER OF OPERATIONS", unit_desc="OPERATIONS", value="1,250", cv="3.8",
        ),
        _qs_row(
            year=year, agg_level="COUNTY", state_fips="72", state_alpha="PR", state_name="PUERTO RICO",
            county_code="001", county_name="UTUADO",
            short_desc="HOGS - INVENTORY", unit_desc="HEAD", value="(D)", cv="(D)",
        ),
        # Must be filtered out of county tables so county_geo_key strictly matches 3-grain contract!
        _qs_row(
            year=year, agg_level="COUNTY", state_fips="19", state_alpha="IA", state_name="IOWA",
            county_code="998", county_name="OTHER (COMBINED) COUNTIES",
            short_desc="FARM OPERATIONS - NUMBER OF OPERATIONS", unit_desc="OPERATIONS", value="12",
        ),
        _qs_row(
            year=year, agg_level="COUNTY", state_fips="19", state_alpha="IA", state_name="IOWA",
            county_code="999", county_name="OTHER (COMBINED) COUNTIES",
            short_desc="HOGS - INVENTORY", unit_desc="HEAD", value="500",
        ),
    ])

    return gzip.compress(("\n".join(rows) + "\n").encode("utf-8"), mtime=0)


def _build_synthetic_cdp_csv() -> bytes:
    """Build a realistic cp1252 NASS cdp.csv with 11-row preamble, blank_zero vs (D) vs (Z), and retrojected states."""
    lines = [
        '"2022 Census of Agriculture - Congressional District Profile"',
        '"118th Congress"',
        '"Blank represents zero."',
        '"(D) Withheld to avoid disclosing data for individual operations."',
        '"(Z) Less than half of the unit shown."',
        '""',
        '""',
        '""',
        '""',
        '""',
        '""',
        "State,Congressional District,Label,Value,State Rank,State Universe,US Rank,US Universe",
        '1,1,"Farms: Number of farms","1,450",4,7,210,435',
        '1,1,"Market Value of Agricultural Products Sold: Total ($)","",7,7,400,435',
        '1,1,"Livestock: Hogs and pigs inventory","(D)",,,,',
        '1,1,"Top Crops in Acres","",,,,',
        '1,1,"Corn for grain","12,340",3,7,180,435',
        '1,1," "," ",,,,',
        '19,4,"Farms: Number of farms","35,100",1,4,2,435',
        '19,4,"Farms: Percent of state farms (%)","(Z)",,,,',
        # Live NASS cdp_2022.csv encodes all 6 118th single-district at-large states (AK, DE, ND, SD, VT, WY) as CD=1.
        '2,1,"Farms: Number of farms","1,173",1,1,420,435',
        '56,1,"Farms: Number of farms","10,544",1,1,98,435',
        '56,1,"Land in Farms: Do\xf1a Ana Reference Test (acres)","26,400,000",1,1,12,435',
    ]
    return ("\r\n".join(lines) + "\r\n").encode("cp1252")


# ---------------------------------------------------------------------------
# 1. Planted Negative Control #1: Direct nass.usda.gov / quickstats rejection
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "forbidden_url",
    [
        "https://www.nass.usda.gov/Publications/AgCensus/2022/index.php",
        "https://nass.usda.gov/AgCensus/",
        "https://quickstats.nass.usda.gov/api/api_GET/",
        "nass.usda.gov/datasets/qs.census2022.txt.gz",
        "quickstats.nass.usda.gov/data",
    ],
)
def test_direct_nass_endpoints_hard_refused(tmp_path: Path, forbidden_url: str):
    with pytest.raises(UsdaNassForbiddenEndpointError):
        validate_retained_source_url(forbidden_url)

    qs_bytes = _build_synthetic_quickstats_gz()
    cdp_bytes = _build_synthetic_cdp_csv()

    with pytest.raises(UsdaNassForbiddenEndpointError):
        coa_mod.transform_quickstats_projections([(qs_bytes, _sha256_bytes(qs_bytes), forbidden_url)])

    with pytest.raises(UsdaNassForbiddenEndpointError):
        coa_mod.transform_cdp_profiles([(cdp_bytes, _sha256_bytes(cdp_bytes), forbidden_url)])

    qs_path = tmp_path / "qs.census2022.txt.gz"
    cdp_path = tmp_path / "cdp_2022.csv"
    qs_path.write_bytes(qs_bytes)
    cdp_path.write_bytes(cdp_bytes)
    with pytest.raises(UsdaNassForbiddenEndpointError):
        coa_pipeline.build(
            quickstats_paths=(qs_path,),
            cdp_path=cdp_path,
            source_url=forbidden_url,
            output_dir=tmp_path / "refused_out",
            archive_root=tmp_path / "raw_archive",
        )


def test_retained_r2_and_wayback_id_urls_accepted():
    r2_url = "r2://spicy-regs-raw/usda-pillar-20261231/nass/qs.census2022.txt.gz"
    wb_url = "https://web.archive.org/web/20240501000000id_/https://www.nass.usda.gov/datasets/qs.census2022.txt.gz"
    assert validate_retained_source_url(r2_url) == r2_url
    assert validate_retained_source_url(wb_url) == wb_url


# ---------------------------------------------------------------------------
# 2. Planted Negative Controls #2–#5: AK/PR isolation, (D) conservation,
#    Yi bounds, MacDonald midpoint + top-bin basis, cdp blank_zero vs (D), & layout
# ---------------------------------------------------------------------------


def test_build_usda_census_ag_invariants_and_layout(tmp_path: Path):
    qs_2022 = _build_synthetic_quickstats_gz(year=2022)
    qs_2007 = _build_synthetic_quickstats_gz(year=2007)
    cdp_2022 = _build_synthetic_cdp_csv()

    out_dir = tmp_path / "coa_tables"
    paths = coa_mod.build_usda_census_ag(
        quickstats_sources=[
            coa_mod.NassQuickStatsInput(
                source=qs_2022,
                source_archive_sha256=_sha256_bytes(qs_2022),
                source_url="r2://spicy-regs-raw/usda-pillar-20261231/nass/qs.census2022.txt.gz",
            ),
            coa_mod.NassQuickStatsInput(
                source=qs_2007,
                source_archive_sha256=_sha256_bytes(qs_2007),
                source_url="r2://spicy-regs-raw/usda-pillar-20261231/nass/qs.census2007.txt.gz",
            ),
        ],
        cdp_sources=[
            coa_mod.NassCdpInput(
                source=cdp_2022,
                source_archive_sha256=_sha256_bytes(cdp_2022),
                source_url="r2://spicy-regs-raw/usda-pillar-20261231/nass/cdp_2022.csv",
            )
        ],
        output_dir=out_dir,
    )
    assert len(paths) == 6

    key_cols = {
        coa_mod.COUNTY_CORE_TABLE: "county_geo_key",
        coa_mod.CD118_PROFILES_TABLE: "cd_geoid_118",
        coa_mod.PRODUCER_DEMOGRAPHICS_TABLE: "county_geo_key",
        coa_mod.LIVESTOCK_CONCENTRATION_TABLE: "county_geo_key",
        coa_mod.STATE_SERIES_TABLE: "state_fips",
        coa_mod.SUPPRESSION_LEDGER_TABLE: "state_fips",
    }
    for table_name, key_col in key_cols.items():
        stats = verify_source_blocks_layout(out_dir / f"{table_name}.parquet", key_col)
        assert stats["rows"] > 0
        assert stats["max_rg_bytes"] <= SPICYDASH_MAX_BLOCK_BYTES
        assert stats["avg_rg_bytes"] <= SPICYDASH_MAX_BLOCK_BYTES

    # Verify AK/PR isolation and 998/999 exclusion across ALL 3 county tables.
    geo_re = re.compile(r"^(?:[0-9]{5}|ak_ag:02[0-9]{3}|pr_ag:7200[1-8])$")
    for tbl_name in (
        coa_mod.COUNTY_CORE_TABLE,
        coa_mod.PRODUCER_DEMOGRAPHICS_TABLE,
        coa_mod.LIVESTOCK_CONCENTRATION_TABLE,
    ):
        rows = pq.read_table(out_dir / f"{tbl_name}.parquet").to_pylist()
        assert rows
        for row in rows:
            assert row["nass_geo_grain"] in coa_mod.ALLOWED_COUNTY_GRAINS
            assert geo_re.fullmatch(row["county_geo_key"])
            if row["state_fips"] in ("02", "72"):
                assert row["county_fips_2020"] is None
        assert not any("998" in r["county_geo_key"] or "999" in r["county_geo_key"] for r in rows)

    core_rows = pq.read_table(out_dir / f"{coa_mod.COUNTY_CORE_TABLE}.parquet").to_pylist()
    ak_rows = [r for r in core_rows if r["county_geo_key"] == "ak_ag:02020" and r["census_year"] == 2022]
    pr_rows = [r for r in core_rows if r["county_geo_key"] == "pr_ag:72001" and r["census_year"] == 2022]
    ct_rows = [r for r in core_rows if r["county_geo_key"] == "09001" and r["census_year"] == 2022]
    assert ak_rows and ak_rows[0]["county_fips_2020"] is None and ak_rows[0]["nass_ak_ag_area"] == "02020"
    assert pr_rows and pr_rows[0]["county_fips_2020"] is None and pr_rows[0]["nass_pr_ag_region"] == "72001"
    assert ct_rows and ct_rows[0]["county_fips_2020"] == "09001" and ct_rows[0]["nass_geo_grain"] == "county_2020"

    # Verify (D) conservation + deterministic Yi [bounds_lb, bounds_ub] on county_core & livestock!
    story_land = next(
        r for r in core_rows
        if r["census_year"] == 2022 and r["county_geo_key"] == "19169" and r["metric_code"] == "land_in_farms_acres"
    )
    assert story_land["value_num"] is None
    assert story_land["value_sentinel"] == "D"
    assert story_land["is_suppressed"] is True
    assert story_land["is_derived_bound"] is True
    # Local Story LB0=100*100=10,000, UB0=100*139=13,900; Linn LB0=100*260=26,000, UB0=100*499=49,900;
    # State residual R=100,000-40,000=60,000 -> Story LB=max(10,000, 60,000-49,900)=10,100, UB=min(13,900, 60,000-26,000)=13,900.
    assert story_land["bounds_lb"] == pytest.approx(10_100.0)
    assert story_land["bounds_ub"] == pytest.approx(13_900.0)

    liv_rows = pq.read_table(out_dir / f"{coa_mod.LIVESTOCK_CONCENTRATION_TABLE}.parquet").to_pylist()
    story_hogs = next(
        r for r in liv_rows
        if r["census_year"] == 2022
        and r["county_geo_key"] == "19169"
        and r["species"] == "hogs_pigs"
        and r["metric_code"] == "inventory_head"
    )
    assert story_hogs["value_num"] is None and story_hogs["is_suppressed"] is True
    assert story_hogs["is_derived_bound"] is True
    assert 0.0 <= story_hogs["bounds_lb"] <= story_hogs["bounds_ub"]
    # Published Polk hogs must NOT have derived bounds.
    polk_hogs = next(
        r for r in liv_rows
        if r["census_year"] == 2022
        and r["county_geo_key"] == "19153"
        and r["species"] == "hogs_pigs"
        and r["metric_code"] == "inventory_head"
    )
    assert polk_hogs["value_num"] == pytest.approx(10_000.0)
    assert polk_hogs["is_derived_bound"] is False
    assert polk_hogs["bounds_lb"] is None and polk_hogs["bounds_ub"] is None

    # Verify MacDonald midpoint: interior interpolation (Polk=749.5) AND explicit lower bound (Story=2000.0)!
    polk_mid = next(
        r for r in core_rows
        if r["census_year"] == 2022 and r["county_geo_key"] == "19153" and r["metric_code"] == "macdonald_midpoint_acres"
    )
    assert polk_mid["value_sentinel"] == "numeric"
    assert polk_mid["value_num"] == pytest.approx(749.5)

    story_mid = next(
        r for r in core_rows
        if r["census_year"] == 2022 and r["county_geo_key"] == "19169" and r["metric_code"] == "macdonald_midpoint_acres"
    )
    assert story_mid["value_sentinel"] == "lower_bound_ge_2000"
    assert polk_mid["macdonald_top_bin_basis"] is None
    assert story_mid["macdonald_top_bin_basis"] == "lower_bound_ge_2000"
    assert story_mid["value_num"] == pytest.approx(2000.0)
    assert story_mid["is_suppressed"] is False

    # Verify 2007 vs 2022 methodology/model/producer_unit eras!
    demo_rows = pq.read_table(out_dir / f"{coa_mod.PRODUCER_DEMOGRAPHICS_TABLE}.parquet").to_pylist()
    demo_2007 = [r for r in demo_rows if r["census_year"] == 2007]
    demo_2022 = [r for r in demo_rows if r["census_year"] == 2022]
    assert demo_2007 and all(
        r["producer_unit_basis"] == "principal_operators"
        and r["coa_methodology_era"] == "2002_2007_pre_cr"
        and r["race_schema_vintage"] == "spd15_1997"
        for r in demo_2007
    )
    assert demo_2022 and all(
        r["producer_unit_basis"] == "all_producers"
        and r["coa_methodology_era"] == "2012_2022_capture_recapture"
        and r["race_schema_vintage"] == "spd15_1997"
        for r in demo_2022
    )

    # Verify state series includes "00" US national total and era tags!
    state_rows = pq.read_table(out_dir / f"{coa_mod.STATE_SERIES_TABLE}.parquet").to_pylist()
    us_2022 = [r for r in state_rows if r["state_fips"] == "00" and r["census_year"] == 2022]
    us_2007 = [r for r in state_rows if r["state_fips"] == "00" and r["census_year"] == 2007]
    assert us_2022 and all(r["nass_model_era"] == "2020_plus_bayesian_sae" for r in us_2022)
    assert us_2007 and all(r["nass_model_era"] == "pre_2020_asb" for r in us_2007)

    # Verify suppression ledger MNAR diagnostics!
    ledger_rows = pq.read_table(out_dir / f"{coa_mod.SUPPRESSION_LEDGER_TABLE}.parquet").to_pylist()
    ia_land_ledger = next(
        r for r in ledger_rows
        if r["census_year"] == 2022 and r["state_fips"] == "19" and r["metric_code"] == "land_in_farms_acres"
    )
    assert ia_land_ledger["counties_reporting_ops"] == 3
    assert ia_land_ledger["counties_published"] == 1
    assert ia_land_ledger["counties_suppressed_d"] == 2
    assert ia_land_ledger["counties_with_derived_bounds"] == 2
    assert ia_land_ledger["bounds_coverage_share"] == pytest.approx(1.0)
    assert ia_land_ledger["suppressed_residual_value"] == pytest.approx(60_000.0)
    assert ia_land_ledger["suppressed_farm_share"] == pytest.approx(0.5)

    # Verify cdp.csv blank_zero vs (D) vs (Z), cp1252 decoding, at-large CD=1 -> 00 normalization, and AL retrojection flag!
    cdp_rows = pq.read_table(out_dir / f"{coa_mod.CD118_PROFILES_TABLE}.parquet").to_pylist()
    al_rows = [r for r in cdp_rows if r["cd_geoid_118"] == "0101"]
    ak_cdp_rows = [r for r in cdp_rows if r["cd_geoid_118"] == "0200"]
    ia_rows = [r for r in cdp_rows if r["cd_geoid_118"] == "1904"]
    wy_rows = [r for r in cdp_rows if r["cd_geoid_118"] == "5600"]
    assert al_rows and all(r["is_retrojected_boundary_state"] is True for r in al_rows)
    assert ak_cdp_rows and all(r["cd_code"] == "00" and r["district_label"] == "AK-AL" for r in ak_cdp_rows)
    assert ia_rows and all(r["is_retrojected_boundary_state"] is False for r in ia_rows)
    assert wy_rows and all(r["cd_code"] == "00" and r["district_label"] == "WY-AL" for r in wy_rows)
    assert not any(r["cd_geoid_118"] in ("0201", "5601") for r in cdp_rows)

    blank_zero_row = next(r for r in al_rows if r["value_sentinel"] == "blank_zero")
    assert blank_zero_row["value_num"] == 0.0 and blank_zero_row["is_suppressed"] is False

    suppressed_cdp = next(r for r in al_rows if r["value_sentinel"] == "D")
    assert suppressed_cdp["value_num"] is None and suppressed_cdp["is_suppressed"] is True

    z_cdp = next(r for r in ia_rows if r["value_sentinel"] == "Z")
    assert z_cdp["value_num"] is None and z_cdp["is_suppressed"] is False

    assert any("Doña Ana" in r["metric_label"] for r in wy_rows)


def test_planted_negative_controls_fail_closed_on_ak_pr_fips_and_coerced_d_and_duplicates():
    base_ak_row = {
        "county_geo_key": "ak_ag:02020",
        "census_year": 2022,
        "nass_geo_grain": "nass_ak_ag_area",
        "state_fips": "02",
        "county_fips_2020": "02020",  # FORBIDDEN collision!
        "nass_ak_ag_area": "02020",
        "nass_pr_ag_region": None,
        "county_name": "ANCHORAGE",
        "coa_methodology_era": "2012_2022_capture_recapture",
        "nass_model_era": "2020_plus_bayesian_sae",
        "metric_group": "farms",
        "metric_code": "farm_operations_count",
        "short_desc": "FARM OPERATIONS - NUMBER OF OPERATIONS",
        "domain_desc": "TOTAL",
        "domaincat_desc": "NOT SPECIFIED",
        "unit_desc": "OPERATIONS",
        "value_num": 412.0,
        "value_raw": "412",
        "value_sentinel": "numeric",
        "is_suppressed": False,
        "cv_pct": None,
        "cv_sentinel": "blank",
        "bounds_lb": None,
        "bounds_ub": None,
        "is_derived_bound": False,
        "source_archive_sha256": "sha256:" + "0" * 64,
    }
    with pytest.raises(ValueError, match="county_fips_2020=None"):
        coa_mod.validate_county_rows(
            [base_ak_row],
            table_name=coa_mod.COUNTY_CORE_TABLE,
            identity_columns=("census_year", "county_geo_key", "metric_code"),
            check_bounds=True,
        )

    # Planted PR collision fails closed.
    bad_pr_row = {
        **base_ak_row,
        "county_geo_key": "pr_ag:72001",
        "nass_geo_grain": "nass_pr_ag_region",
        "state_fips": "72",
        "county_fips_2020": "72001",
        "nass_ak_ag_area": None,
        "nass_pr_ag_region": "72001",
    }
    with pytest.raises(ValueError, match="county_fips_2020=None"):
        coa_mod.validate_county_rows(
            [bad_pr_row],
            table_name=coa_mod.COUNTY_CORE_TABLE,
            identity_columns=("census_year", "county_geo_key", "metric_code"),
            check_bounds=True,
        )

    # Planted county_2020 negative controls: non-digit prefixed FIPS, 998/999 suffix, and state prefix mismatch.
    for bad_county in (
        {
            **base_ak_row,
            "nass_geo_grain": "county_2020",
            "state_fips": "19",
            "county_geo_key": "ak_ag:02020",
            "county_fips_2020": "ak_ag:02020",
            "nass_ak_ag_area": None,
        },
        {
            **base_ak_row,
            "nass_geo_grain": "county_2020",
            "state_fips": "19",
            "county_geo_key": "19999",
            "county_fips_2020": "19999",
            "nass_ak_ag_area": None,
        },
        {
            **base_ak_row,
            "nass_geo_grain": "county_2020",
            "state_fips": "19",
            "county_geo_key": "01001",
            "county_fips_2020": "01001",
            "nass_ak_ag_area": None,
        },
    ):
        with pytest.raises(ValueError, match="malformed county_2020"):
            coa_mod.validate_county_rows(
                [bad_county],
                table_name=coa_mod.COUNTY_CORE_TABLE,
                identity_columns=("census_year", "county_geo_key", "metric_code"),
                check_bounds=True,
            )

    # Planted suppression_ledger negative control: state_fips="00" rejected to match state-fips ODCS concept.
    bad_ledger_row = {
        "state_fips": "00",
        "census_year": 2022,
        "state_abbr": "US",
        "commodity_group": "all_farms",
        "metric_code": "land_in_farms_acres",
        "unit_desc": "ACRES",
        "counties_reporting_ops": 10,
        "counties_published": 10,
        "counties_suppressed_d": 0,
        "suppressed_county_share": 0.0,
        "operations_total_state": 100,
        "operations_in_suppressed_counties": 0,
        "suppressed_farm_share": 0.0,
        "state_total_value": 1000.0,
        "published_county_sum": 1000.0,
        "suppressed_residual_value": 0.0,
        "suppressed_value_share": 0.0,
        "counties_with_derived_bounds": 0,
        "bounds_coverage_share": None,
        "source_archive_sha256": "sha256:" + "0" * 64,
    }
    with pytest.raises(ValueError, match="invalid state_fips"):
        coa_mod.validate_suppression_ledger_rows([bad_ledger_row])

    # Planted CD-118 negative controls: "17ZZ" rejected and cd_geoid_118 != state_fips+cd_code rejected.
    base_cdp_row = {
        "cd_geoid_118": "17ZZ",
        "census_year": 2022,
        "congress_session": 118,
        "state_fips": "17",
        "state_abbr": "IL",
        "cd_code": "ZZ",
        "district_label": "IL-ZZ",
        "is_retrojected_boundary_state": False,
        "section_group": "Farms",
        "metric_code": "farms_number_of_farms",
        "metric_label": "Number of farms",
        "unit_desc": "OPERATIONS",
        "value_num": 0.0,
        "value_raw": "0",
        "value_sentinel": "numeric",
        "is_suppressed": False,
        "source_archive_sha256": "sha256:" + "0" * 64,
    }
    with pytest.raises(ValueError, match="invalid lowercase cd_geoid_118"):
        coa_mod.validate_cdp_rows([base_cdp_row])

    mismatched_cdp_row = {
        **base_cdp_row,
        "state_fips": "19",
        "state_abbr": "IA",
        "cd_code": "04",
        "cd_geoid_118": "1901",
        "district_label": "IA-04",
    }
    with pytest.raises(ValueError, match="disagrees with state_fips\\+cd_code"):
        coa_mod.validate_cdp_rows([mismatched_cdp_row])

    # Planted (D) coerced to 0.0 fails closed.
    coerced_d_row = {
        **base_ak_row,
        "county_fips_2020": None,
        "value_num": 0.0,
        "value_raw": "(D)",
        "value_sentinel": "D",
        "is_suppressed": True,
    }
    with pytest.raises(ValueError, match="suppression conservation"):
        coa_mod.validate_county_rows(
            [coerced_d_row],
            table_name=coa_mod.COUNTY_CORE_TABLE,
            identity_columns=("census_year", "county_geo_key", "metric_code"),
            check_bounds=True,
        )

    # Conflicting duplicate identity key fails closed.
    clean_ak_1 = {**base_ak_row, "county_fips_2020": None}
    clean_ak_2 = {**clean_ak_1, "value_num": 999.0}
    with pytest.raises(ValueError, match="conflicting duplicate identity key"):
        coa_mod.validate_county_rows(
            [clean_ak_1, clean_ak_2],
            table_name=coa_mod.COUNTY_CORE_TABLE,
            identity_columns=("census_year", "county_geo_key", "metric_code"),
            check_bounds=True,
        )


def test_pipeline_trailing_slash_url_join_and_expected_year_filter(tmp_path: Path):
    """Trailing-slash --source-url joins archive filename; expected_year inference filters non-census follow-on rows."""
    # Add a follow-on non-census year row (2023) that would crash coa_methodology_era() without expected_year=2022!
    raw_tsv = gzip.decompress(_build_synthetic_quickstats_gz(year=2022)).decode("utf-8")
    extra_2023 = _qs_row(
        year=2023, agg_level="STATE", state_fips="19", state_alpha="IA", state_name="IOWA",
        short_desc="FARM OPERATIONS - NUMBER OF OPERATIONS", unit_desc="OPERATIONS", value="1,999",
    )
    qs_bytes = gzip.compress((raw_tsv + extra_2023 + "\n").encode("utf-8"), mtime=0)
    cdp_bytes = _build_synthetic_cdp_csv()

    qs_path = tmp_path / "qs.census2022.txt.gz"
    cdp_path = tmp_path / "cdp_2022.csv"
    qs_path.write_bytes(qs_bytes)
    cdp_path.write_bytes(cdp_bytes)

    assert coa_pipeline._infer_expected_year(qs_path) == 2022
    assert coa_pipeline._infer_expected_year(Path("custom_archive.txt.gz")) is None
    assert coa_pipeline._journal_location(qs_path, "r2://spicy-regs-raw/usda-pillar-20261231/nass/") == (
        "r2://spicy-regs-raw/usda-pillar-20261231/nass/qs.census2022.txt.gz",
        "r2://spicy-regs-raw/usda-pillar-20261231/nass/qs.census2022.txt.gz",
    )

    out_dir = tmp_path / "prefix_build"
    raw_root = tmp_path / "isolated_raw"
    _, ev_dir = coa_pipeline.build(
        quickstats_paths=(qs_path,),
        cdp_path=cdp_path,
        source_url="r2://spicy-regs-raw/usda-pillar-20261231/nass/",
        output_dir=out_dir,
        archive_root=raw_root,
    )
    archive_receipts = [
        json.loads(p.read_text("utf-8")).get("receipt", {})
        for p in sorted((raw_root / "acquisitions").rglob("*"))
        if p.is_file()
    ]
    by_stage = {r["stage"]: r for r in archive_receipts if r.get("event") == "retained-file"}
    assert by_stage["usda-nass-quickstats"]["original_location"] == (
        "r2://spicy-regs-raw/usda-pillar-20261231/nass/qs.census2022.txt.gz"
    )
    assert by_stage["usda-nass-quickstats"]["source_url"] == (
        "r2://spicy-regs-raw/usda-pillar-20261231/nass/qs.census2022.txt.gz"
    )
    assert by_stage["usda-nass-cdp"]["original_location"] == (
        "r2://spicy-regs-raw/usda-pillar-20261231/nass/cdp_2022.csv"
    )
    assert by_stage["usda-nass-cdp"]["source_url"] == (
        "r2://spicy-regs-raw/usda-pillar-20261231/nass/cdp_2022.csv"
    )
    core_rows = pq.read_table(out_dir / "generation" / f"{coa_mod.COUNTY_CORE_TABLE}.parquet").to_pylist()
    assert core_rows
    assert all(r["census_year"] == 2022 for r in core_rows)
    assert all(r["source_archive_sha256"] == f"sha256:{_sha256_bytes(qs_bytes)}" for r in core_rows)


# ---------------------------------------------------------------------------
# 3. 12-Touchpoint Enrollment, Forbidden FK Guard, & Dry-Run Parity
# ---------------------------------------------------------------------------


def test_usda_census_ag_enrolled_cleanly_with_forbidden_fk_guard():
    family = coa_mod.FAMILY
    expected_tables = set(coa_mod.SCHEMAS)
    assert len(expected_tables) == 6

    root = Path(__file__).resolve().parents[1]
    explorer = json.loads((root / "src/spicy_regs/explorer_sources.json").read_text(encoding="utf-8"))

    assert family in local_publication.LOCAL_FAMILIES
    assert set(local_publication._family_schemas(family) or {}) == expected_tables
    assert set(odcs_contracts.FAMILY_TABLES[family]) == expected_tables
    assert odcs_contracts.FAMILY_DOMAIN_ASSIGNMENTS[family] == ("spicygov", ("RefSpec",))
    assert family in explorer["families"]
    assert family in freshness.FAMILY_CADENCE
    assert all(t in explorer["tables"] for t in expected_tables)
    assert expected_tables <= set(data_dictionary.TABLES)
    assert expected_tables <= set(data_dictionary.MCP_QUERYABLE)
    assert expected_tables <= set(mcp_server.TABLES)

    # Workflow must be workflow_dispatch only, named refresh-usda-census-ag.yml (NEVER rollup-usda-*!).
    wf_path = root / ".github" / "workflows" / "refresh-usda-census-ag.yml"
    assert wf_path.is_file()
    assert not (root / ".github" / "workflows" / "rollup-usda-census-ag.yml").exists()
    wf_text = wf_path.read_text(encoding="utf-8")
    assert "workflow_dispatch:" in wf_text
    assert "schedule:" not in wf_text
    assert "Missing mandatory multipart manifest" in wf_text
    assert "original_sha256" in wf_text
    assert "--memory-limit 2GB" in wf_text
    assert 'rm -rf "$NASS/qs" "$NASS/cdp"' in wf_text
    assert "shopt -s nullglob" in wf_text

    # DDK bridge layer must be ("extracted", "derived", "rule") for all 6 tables.
    for t in expected_tables:
        cls = ddk_bridge.TABLE_LAYERS[t]
        assert (cls.layer, cls.role, cls.origin) == ("extracted", "derived", "rule")

    # Concept URN verification: county_geo_key MUST use nass-geo-key (NEVER county-geoid!).
    m_geo, _ = odcs_contracts.resolve_refspec_mapping("usda_coa_county_core", "county_geo_key", {})
    assert m_geo is not None
    assert m_geo.ddk_concept == "urn:ddk:usda:concept:nass-geo-key"
    assert m_geo.refspec_urn is None
    assert "county-geoid" not in m_geo.ddk_concept

    m_ak, _ = odcs_contracts.resolve_refspec_mapping("usda_coa_county_core", "nass_ak_ag_area", {})
    assert m_ak is not None and m_ak.ddk_concept == "urn:ddk:usda:concept:nass-ak-ag-area" and m_ak.refspec_urn is None

    m_pr, _ = odcs_contracts.resolve_refspec_mapping("usda_coa_county_core", "nass_pr_ag_region", {})
    assert m_pr is not None and m_pr.ddk_concept == "urn:ddk:usda:concept:nass-pr-ag-region" and m_pr.refspec_urn is None

    m_cd, _ = odcs_contracts.resolve_refspec_mapping("usda_coa_cd118_profiles", "cd_geoid_118", {})
    assert m_cd is not None and m_cd.ddk_concept == "urn:ddk:geography:concept:cd-118" and m_cd.refspec_urn is None

    # Joins: exact 6 Stage-B joins, zero home paths, and FORBIDDEN county_geo_key -> census_acs join absent!
    coa_joins = [j for j in table_joins.JOINS if j.child in expected_tables]
    assert len(coa_joins) == 6
    for join in coa_joins:
        assert not _LOCAL_PATH.search(join.reason)
        if join.parent == "census_acs_county_observations":
            assert "county_geo_key" not in join.child_columns
            assert join.child_columns == ("county_fips_2020",)


def test_usda_census_ag_odcs_parity_local_pub_and_ddk_bridge_dry_run(tmp_path: Path):
    """End-to-end: build via pipeline (hash_only), verify ODCS parity, publish-local-generation & publish-ddk-bridge dry-run."""
    from spicy_regs.sources import publication
    from tests.test_ddk_bridge import _LoopbackR2Server

    qs_path = tmp_path / "qs.census2022.txt.gz"
    cdp_path = tmp_path / "cdp_2022.csv"
    qs_path.write_bytes(_build_synthetic_quickstats_gz(year=2022))
    cdp_path.write_bytes(_build_synthetic_cdp_csv())

    out_dir = tmp_path / "coa_build"
    art, ev_dir = coa_pipeline.build(
        quickstats_paths=(qs_path,),
        cdp_path=cdp_path,
        source_url="r2://spicy-regs-raw/usda-pillar-20261231/nass/qs.census2022.txt.gz",
        cdp_source_url="r2://spicy-regs-raw/usda-pillar-20261231/nass/cdp_2022.csv",
        output_dir=out_dir,
    )

    # Confirm hash_only evidence policy on retained NASS archives.
    journal_lines = [
        json.loads(line)
        for line in (ev_dir / "journal.jsonl").read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    retained_events = [e for e in journal_lines if e.get("event") == "retained-file"]
    assert len(retained_events) == 2
    assert all(e["evidence_policy"] == "hash_only" and e["body_retained"] is False for e in retained_events)

    # Verify ODCS v3.2.0 Arrow parity on all 6 tables.
    gen_dir = out_dir / "generation"
    loaded = odcs_contracts.load_enrolled_family_contract(coa_mod.FAMILY)
    assert loaded is not None
    contract, _ = loaded
    declared = odcs_contracts.contract_declared_schemas(contract)
    assert set(declared) == set(coa_mod.SCHEMAS)
    for table_name, expected_schema in declared.items():
        actual_schema = pq.read_schema(gen_dir / f"{table_name}.parquet")
        diffs = odcs_contracts.parquet_schema_diff(expected_schema, actual_schema, check_order=True)
        assert diffs == [], f"{coa_mod.FAMILY}.{table_name} ODCS schema drift: {diffs}"

    # Verify publish-local-generation --dry-run --require-odcs-contract.
    live_index = tmp_path / "publication.v2.json"
    live_index.write_text(json.dumps(publication.empty_index()), encoding="utf-8")
    dry_out = tmp_path / "local-dry-coa"
    local_publication.main([
        "--generation", str(gen_dir),
        "--family", coa_mod.FAMILY,
        "--evidence", str(ev_dir),
        "--dry-run",
        "--scratch-raw",
        "--live-index", str(live_index),
        "--require-odcs-contract",
        "--output", str(dry_out),
    ])
    receipt = json.loads((dry_out / "dry-run.json").read_text(encoding="utf-8"))
    assert receipt["status"] == "dry_run_accepted"

    # Verify publish-ddk-bridge --dry-run --families usda-census-ag!
    with _LoopbackR2Server(require_explicit_ua=True) as srv:
        digest_hex = art.pin.artifact_digest.removeprefix("sha256:")
        prefix = f"generations/{coa_mod.FAMILY}/{digest_hex}"
        art_doc = {"artifactDigest": art.pin.artifact_digest, "spec": {"family": coa_mod.FAMILY}}
        srv.seed(f"{prefix}/artifact.json", json.dumps(art_doc).encode(), content_type="application/json")
        tables_entry = {}
        for table_name in sorted(declared):
            p = gen_dir / f"{table_name}.parquet"
            raw = p.read_bytes()
            srv.seed(f"{prefix}/{table_name}.parquet", raw)
            meta = pq.read_metadata(p)
            schema = pq.read_schema(p)
            tables_entry[f"{table_name}.parquet"] = {
                "byteSize": len(raw),
                "rows": meta.num_rows,
                "columns": [[f.name, str(f.type)] for f in schema],
                "sha256": f"sha256:{_sha256_bytes(raw)}",
            }
        pub_index = {
            "format": "spicy-regs-publication",
            "version": 2,
            "families": {
                coa_mod.FAMILY: {
                    "prefix": prefix,
                    "logicalId": art.pin.logical_id,
                    "artifactDigest": art.pin.artifact_digest,
                    "publishedAt": "2027-01-01T00:00:00Z",
                    "tables": tables_entry,
                }
            },
        }
        srv.seed("publication.v2.json", json.dumps(pub_index).encode(), content_type="application/json")

        pytest.importorskip("ddk")
        bridge_out = tmp_path / "bridge-dry-run.json"
        rc = ddk_bridge.main([
            "--dry-run",
            "--families", coa_mod.FAMILY,
            "--public-base-url", srv.base_url,
            "--allow-insecure-http",
            "--output", str(bridge_out),
        ])
        assert rc == 0
        summary = json.loads(bridge_out.read_text(encoding="utf-8"))
        assert summary["status"] == "ok"
        assert summary["tables"] == 6
        assert summary["schema_parity_passed"] == 6
        assert summary["schema_parity_total"] == 6
        assert summary["parquet_upload_count"] == 0
        assert summary["families"] == [coa_mod.FAMILY]


@pytest.mark.parametrize(
    ("count", "basis", "expected"),
    [("3", "county_mean", 10_000), ("(D)", "state_mean", 4_500), ("0", "state_mean", 4_500)],
)
def test_macdonald_open_bin_uses_only_published_same_year_cells(count, basis, expected):
    raw = gzip.decompress(_build_synthetic_quickstats_gz())
    for level, unit, measure, value in [
        ("COUNTY", "OPERATIONS", "NUMBER OF OPERATIONS", count),
        ("STATE", "ACRES", "ACRES OPERATED", "45,000"),
        ("STATE", "OPERATIONS", "NUMBER OF OPERATIONS", "10"),
    ]:
        row = _qs_row(
            year=2022, agg_level=level, state_fips="19", state_alpha="IA", state_name="IOWA",
            county_code="169" if level == "COUNTY" else "", county_name="STORY" if level == "COUNTY" else "",
            short_desc=f"FARM OPERATIONS - {measure}", domain_desc="AREA OPERATED",
            domaincat_desc="AREA OPERATED: (2,000 OR MORE ACRES)", unit_desc=unit, value=value,
        )
        raw += (row + "\n").encode()
    sources = [gzip.compress(raw), _build_synthetic_quickstats_gz(year=2007)]
    result = coa_mod.transform_quickstats_projections([(src, _sha256_bytes(src)) for src in sources])
    # Arrow fills missing fields with nulls, so check the Python rows before serialization.
    for row in result.county_core:
        if row["metric_code"] != "macdonald_midpoint_acres" or row["county_geo_key"] == "19153":
            assert row["macdonald_top_bin_basis"] is None
    mids = {r["census_year"]: r for r in result.county_core
            if r["county_geo_key"] == "19169" and r["metric_code"] == "macdonald_midpoint_acres"}
    assert mids[2022]["macdonald_top_bin_basis"] == basis
    assert mids[2022]["value_num"] == expected
    assert mids[2022]["value_sentinel"] == "numeric"
    assert mids[2007]["macdonald_top_bin_basis"] == "lower_bound_ge_2000"
