"""USDA transform controls and cross-family publication checks."""

from __future__ import annotations

from datetime import date
from decimal import Decimal
import hashlib
import io
import json
from pathlib import Path
import random
import zipfile

import openpyxl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from spicy_docs.sources.usda_fns import UsdaFnsError

from spicy_regs import (
    data_dictionary,
    ddk_bridge,
    local_publication,
    mcp_server,
    odcs_contracts,
    table_joins,
)
from spicy_regs.pipelines import (
    usda_ers_context as ers_pipeline,
    usda_fns_nutrition as fns_pipeline,
    usda_fsis_afida as inspection_pipeline,
    usda_rd_housing as rd_pipeline,
    usda_rma_insurance as rma_pipeline,
)
from spicy_regs.transforms import (
    build_usda_ers_context as ers_mod,
    build_usda_fns_nutrition as fns_mod,
    build_usda_rd_housing as rd_mod,
    build_usda_rma_insurance as rma_mod,
)
from spicy_regs.transforms.usda_parquet import (
    SPICYDASH_MAX_BLOCK_BYTES,
    verify_source_blocks_layout,
    write_duckdb_sorted_usda_table,
    write_sorted_usda_table,
)


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _make_zip_bytes(members: dict[str, bytes]) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for name, raw in members.items():
            zf.writestr(name, raw)
    return buf.getvalue()


def _make_xlsx_bytes(sheets: dict[str, list[list[object]]]) -> bytes:
    wb = openpyxl.Workbook()
    first = True
    for name, rows in sheets.items():
        ws = wb.active if first else wb.create_sheet(title=name)
        assert ws is not None
        ws.title = name
        first = False
        for row in rows:
            ws.append(row)
    buf = io.BytesIO()
    wb.save(buf)
    wb.close()
    return buf.getvalue()


# ---------------------------------------------------------------------------
# 1. spicydash sourceBlocks.ts layout verifier & planted negative controls
# ---------------------------------------------------------------------------


def test_verify_source_blocks_layout_accepts_compact_sorted_zstd(tmp_path: Path):
    schema = pa.schema([
        pa.field("county_fips", pa.string(), nullable=False),
        pa.field("value", pa.int64(), nullable=True),
    ])
    rows = [{"county_fips": f"{i:05d}", "value": i} for i in reversed(range(50))]
    out = write_sorted_usda_table(rows, tmp_path / "ok.parquet", schema, key_column="county_fips")
    stats = verify_source_blocks_layout(out, "county_fips")
    assert stats["rows"] == 50
    assert stats["max_rg_bytes"] <= SPICYDASH_MAX_BLOCK_BYTES
    assert stats["avg_rg_bytes"] <= SPICYDASH_MAX_BLOCK_BYTES


def test_verify_source_blocks_layout_planted_negative_controls(tmp_path: Path):
    schema = pa.schema([
        pa.field("county_geo_key", pa.string(), nullable=True),
        pa.field("payload", pa.string(), nullable=True),
    ])

    # 1. Unsorted row inside a single row group.
    unsorted_path = tmp_path / "unsorted.parquet"
    pq.write_table(
        pa.table({"county_geo_key": ["02001", "01001"], "payload": ["a", "b"]}, schema=schema),
        unsorted_path,
        compression="zstd",
    )
    with pytest.raises(ValueError, match="unsorted"):
        verify_source_blocks_layout(unsorted_path, "county_geo_key")

    # 2. Uppercase key (e.g. AK_AG:02020 violates sourceBlocks.ts lowercase invariant).
    upper_path = tmp_path / "upper.parquet"
    pq.write_table(
        pa.table({"county_geo_key": ["AK_AG:02020"], "payload": ["a"]}, schema=schema),
        upper_path,
        compression="zstd",
    )
    with pytest.raises(ValueError, match="uppercase"):
        verify_source_blocks_layout(upper_path, "county_geo_key")

    # 3. NULL key in keyColumn.
    null_path = tmp_path / "null_key.parquet"
    pq.write_table(
        pa.table({"county_geo_key": ["01001", None], "payload": ["a", "b"]}, schema=schema),
        null_path,
        compression="zstd",
    )
    with pytest.raises(ValueError, match="NULL|non-null"):
        verify_source_blocks_layout(null_path, "county_geo_key")

    # 4. Oversized compressed row group (> 150_000 B).
    rng = random.Random(42)
    alphabet = "abcdefghijklmnopqrstuvwxyz0123456789"
    incompressible = ["".join(rng.choices(alphabet, k=512)) for _ in range(700)]
    oversized_path = tmp_path / "oversized.parquet"
    pq.write_table(
        pa.table(
            {"county_geo_key": [f"{i:05d}" for i in range(700)], "payload": incompressible},
            schema=schema,
        ),
        oversized_path,
        compression="zstd",
        row_group_size=700,
    )
    with pytest.raises(ValueError, match="exceeds 150,000 B"):
        verify_source_blocks_layout(oversized_path, "county_geo_key")

    # 5. Non-ZSTD codec rejected.
    snappy_path = tmp_path / "snappy.parquet"
    pq.write_table(
        pa.table({"county_geo_key": ["01001"], "payload": ["ok"]}, schema=schema),
        snappy_path,
        compression="snappy",
    )
    with pytest.raises(ValueError, match="non-ZSTD"):
        verify_source_blocks_layout(snappy_path, "county_geo_key")

    # 6. Disallowed Arrow type (large_list / non-us timestamp) rejected.
    bad_type_path = tmp_path / "bad_type.parquet"
    bad_schema = pa.schema([
        pa.field("county_geo_key", pa.string(), nullable=False),
        pa.field("tags", pa.large_list(pa.string()), nullable=True),
    ])
    pq.write_table(
        pa.table({"county_geo_key": ["01001"], "tags": [["x"]]}, schema=bad_schema),
        bad_type_path,
        compression="zstd",
    )
    with pytest.raises(ValueError, match="disallowed Arrow type"):
        verify_source_blocks_layout(bad_type_path, "county_geo_key")

    # 7. Oversized Parquet footer (> max_footer_bytes) rejected fail-closed.
    with pytest.raises(ValueError, match="Parquet footer"):
        verify_source_blocks_layout(oversized_path, "county_geo_key", max_block_bytes=10_000_000, max_footer_bytes=10)


def test_write_duckdb_sorted_usda_table_streams_and_sorts(tmp_path: Path):
    schema = pa.schema([
        pa.field("county_fips", pa.string(), nullable=False),
        pa.field("commodity_year", pa.int16(), nullable=False),
        pa.field("amount", pa.decimal128(18, 2), nullable=True),
    ])
    rows = [
        {"county_fips": "48201", "commodity_year": 2024, "amount": Decimal("10.50")},
        {"county_fips": "01001", "commodity_year": 2025, "amount": Decimal("25.00")},
        {"county_fips": "01001", "commodity_year": 2023, "amount": None},
    ]
    out = write_duckdb_sorted_usda_table(
        rows,
        tmp_path / "duck.parquet",
        schema,
        key_column="county_fips",
        secondary_sort=("commodity_year",),
    )
    table = pq.read_table(out)
    assert table.column("county_fips").to_pylist() == ["01001", "01001", "48201"]
    assert table.column("commodity_year").to_pylist() == [2023, 2025, 2024]


def test_usda_parquet_verify_before_replace_and_payload_stats_shield(tmp_path: Path):
    # P1 #7: Failed verification MUST NOT leave an invalid Parquet file behind at destination.
    schema = pa.schema([
        pa.field("county_geo_key", pa.string(), nullable=False),
        pa.field("val", pa.int64(), nullable=True),
    ])
    bad_rows = [{"county_geo_key": "AK_AG:02020", "val": 1}]
    dest_mem = tmp_path / "never_written_mem.parquet"
    with pytest.raises(ValueError, match="uppercase"):
        write_sorted_usda_table(bad_rows, dest_mem, schema, key_column="county_geo_key")
    assert not dest_mem.exists()

    dest_duck = tmp_path / "never_written_duck.parquet"
    with pytest.raises(ValueError, match="uppercase"):
        write_duckdb_sorted_usda_table(bad_rows, dest_duck, schema, key_column="county_geo_key")
    assert not dest_duck.exists()

    # P2 #9: keyColumn matching _PAYLOAD (e.g. raw_key) still gets min/max stats via statistics_columns(required=...).
    payload_key_schema = pa.schema([
        pa.field("raw_key", pa.string(), nullable=False),
        pa.field("val", pa.int64(), nullable=True),
    ])
    dest_shield = tmp_path / "shield.parquet"
    write_sorted_usda_table(
        [{"raw_key": "01001", "val": 1}, {"raw_key": "02020", "val": 2}],
        dest_shield,
        payload_key_schema,
        key_column="raw_key",
    )
    stats = verify_source_blocks_layout(dest_shield, "raw_key")
    assert stats["rows"] == 2


# ---------------------------------------------------------------------------
# 2. Family 1: USDA ERS Context + planted negative controls
# ---------------------------------------------------------------------------


def _write_ers_fixtures(root: Path) -> dict[str, Path]:
    root.mkdir(parents=True, exist_ok=True)

    typology = root / "county_typology_2025.csv"
    typology.write_bytes(
        "\ufeffFIPStxt,State,County_Name,Metro2023,Attribute,Value,PublicationDate,Source\n"
        "09001,CT,Fairfield County,1,Farming_2025,0,2025-05-01,ERS\n"
        "09110,CT,Capitol Planning Region,1,Persistent_Poverty_2025,99,2025-05-01,ERS\n"
        "19153,IA,Polk County,1,Low_Education_2025,-1,2025-05-01,ERS\n".encode("utf-8")
    )

    rucc = root / "rucc.csv"
    uic = root / "uic.csv"
    for path, header, code in [(rucc, "FIPS", "RUCC_2023"), (uic, "FIPS-UIC", "UIC_2024")]:
        path.write_text(
            f"{header},State,County_Name,Attribute,Value\n"
            "09110,CT,Capitol Planning Region,Population_2020,976248\n"
            f"09110,CT,Capitol Planning Region,{code},1\n"
            "09110,CT,Capitol Planning Region,Description,Large metro\n"
            "09001,CT,Fairfield County,Population_2020,957419\n"
            f"09001,CT,Fairfield County,{code},1\n"
            "09001,CT,Fairfield County,Description,Large metro\n"
            "60030,AS,Rose Island,Population_2020,0\n"
            "60030,AS,Rose Island,Description,Not Applicable\n",
            encoding="cp1252",
        )

    ruca_tracts = root / "ruca_tracts_2020.csv"
    ruca_tracts.write_bytes(
        "TractFIPS23,CountyFIPS23,CountyName23,TractFIPS20,CountyFIPS20,CountyName20,"
        "StateFIPS20,StateName20,PrimaryRUCA,SecondaryRUCA,Population,LandArea,PopDensity\n"
        "09110010101,09110,Capitol Planning Region,09003010101,09003,Hartford County,09,Connecticut,1,1.0,4500,1.2,3750.0\n"
        "N/A,N/A,N/A,01001990000,01001,Autauga County,01,Alabama,99,99,0,5.0,0.0\n".encode("cp1252")
    )

    ruca_zips = root / "ruca_zips_2020.csv"
    ruca_zips.write_text(
        "ZIPCode,State,ZIPCodeType,POName,PrimaryRUCA,SecondaryRUCA\n"
        "01001,MA,Zip Code Area,Agawam,1,1.0\n"
        "01002,MA,Post Office or large volume customer,Test point,2,2.0\n"
        "00601,PR,Zip Code Area,Adjuntas,99,99\n",
        encoding="utf-8",
    )

    far_zip = root / "far_zips_2020.zip"
    far_csv = (
        "ZIPCode,State,POName,FAR1,FAR2,FAR3,FAR4,GridPop\n"
        "59001,MT,Absarokee,1,1,1,0,1200\n"
        "01001,MA,Agawam,0,0,0,0,16000\n"
    ).encode("utf-8")
    far_zip.write_bytes(_make_zip_bytes({"FAR-codes-2020-zipcode.csv": far_csv}))

    # Planted negative control: corrupt CT tract 09190010101 assigned fipstxt=09110!
    poverty = root / "poverty_area_2025.csv"
    poverty.write_bytes(
        "\ufeffSTUSAB,fipstxt,CountyName,TractFIPS23,TractName,PovertyArea,PersistentPoverty,PovRate,PovRateMOE\n"
        'CT,09110,"Capitol Planning Region, CT",09190010101,"Census Tract 101.01; Western Connecticut Planning Region; Connecticut",1,0,22.4,3.1\n'
        'CT,09110,"Capitol Planning Region, CT",09110010102,"Census Tract 101.02; Capitol Planning Region; Connecticut",0,0,8.1,1.5\n'
        'NM,35013,"Doña Ana County, NM",35013000101,"Census Tract 1.01; Doña Ana County; New Mexico",1,1,31.2,4.0\n'.encode("utf-8")
    )

    # Planted cp1252 Doña Ana (0xf1) and leading-zero-stripped CensusTract20.
    sram_zip = root / "sram_2025.zip"
    sram_csv = (
        "CensusTract20,State,County20,County24,Urban,Pop2020,LowIncomeTracts,TotalStores,Supermarkets,ConvenienceStores,DollarComboStores,LAhalf,LA1and10\n"
        "1001020100,Alabama,Autauga County,Autauga County,1,2100,1,5,1,2,2,1,0\n"
        "35013000101,New Mexico,Doña Ana County,Doña Ana County,0,3400,1,4,1,1,1,0,1\n"
    ).encode("cp1252")
    sram_zip.write_bytes(_make_zip_bytes({"SRAM General Tract Characteristics Data.csv": sram_csv}))

    snap_policy_zip = root / "snap_policy_db.zip"
    snap_policy_csv = (
        "state_fips,state_pc,statename,yearmonth,bbce,bbce_inclmt,bbce_asset,vehexclall,reportsimple,certearn0103,call,oapp,fingerprint,drug_felon\n"
        "1,AL,Alabama,202012,1,130,1,1,1,0.12,1,1,0,2\n"
        "9,CT,Connecticut,199601,-9,-9,-9,-9,-9,-9,0,0,0,-9\n"
    ).encode("utf-8")
    snap_policy_zip.write_bytes(_make_zip_bytes({"SNAPPolicyDatabase.csv": snap_policy_csv}))

    farm_income_zip = root / "farm_income_dec_2026.zip"
    # Nominal row carries ChainType_GDP_Deflator=124.5 (as in official ERS CSVs) and MUST stay nominal!
    farm_income_csv = (
        "Year,State,artificialKey,VariableDescriptionTotal,Amount,unit_desc,PublicationDate,Source,ChainType_GDP_Deflator\n"
        '2025,US,NFI_TOTAL,Net farm income,140000000.125,"$1,000\xa0\xa0\xa0",2026-12-02,ERS,124.5\n'
        '2025,IA,NFI_REAL,Net farm income (real),9500000.500,"Chained 2025 $1,000\xa0",2026-12-02,ERS,1.02\n'
    ).encode("cp1252")
    farm_income_zip.write_bytes(_make_zip_bytes({"December-2-2026-release.csv": farm_income_csv}))

    return {
        "county_typology_path": typology,
        "rucc_path": rucc,
        "uic_path": uic,
        "ruca_tracts_path": ruca_tracts,
        "ruca_zips_path": ruca_zips,
        "far_zips_path": far_zip,
        "poverty_area_path": poverty,
        "sram_path": sram_zip,
        "snap_policy_path": snap_policy_zip,
        "farm_income_path": farm_income_zip,
    }


def test_usda_ers_context_pipeline_and_negative_controls(tmp_path: Path):
    fixtures = _write_ers_fixtures(tmp_path / "inputs")
    out_dir = tmp_path / "ers_build"
    artifact, _ = ers_pipeline.build(
        county_typology_path=fixtures["county_typology_path"],
        rucc_path=fixtures["rucc_path"],
        uic_path=fixtures["uic_path"],
        ruca_tracts_path=fixtures["ruca_tracts_path"],
        ruca_zips_path=fixtures["ruca_zips_path"],
        far_zips_path=fixtures["far_zips_path"],
        poverty_area_path=fixtures["poverty_area_path"],
        sram_path=fixtures["sram_path"],
        snap_policy_path=fixtures["snap_policy_path"],
        farm_income_path=fixtures["farm_income_path"],
        output_dir=out_dir,
    )
    gen_dir = out_dir / "generation"
    assert artifact.pin.logical_id

    expected_keys = {
        "usda_ers_county_typology_2025": "county_fips",
        "usda_ers_rucc_2023": "county_fips",
        "usda_ers_uic_2024": "county_fips",
        "usda_ers_ruca_2020_tracts": "tract_fips_2020",
        "usda_ers_ruca_2020_zips": "zcta5",
        "usda_ers_far_2020_zips": "zcta5",
        "usda_ers_poverty_area_2025": "tract_fips_2023",
        "usda_ers_sram_2025": "tract_fips_2020",
        "usda_ers_snap_policy": "state_fips",
        "usda_ers_farm_income": "state_fips",
    }
    for table_name, key_col in expected_keys.items():
        stats = verify_source_blocks_layout(gen_dir / f"{table_name}.parquet", key_col)
        assert stats["rows"] >= 2
        assert stats["max_rg_bytes"] <= SPICYDASH_MAX_BLOCK_BYTES

    # An area-only match must not silently erase or reclassify a postal point.
    zips = pq.read_table(gen_dir / "usda_ers_ruca_2020_zips.parquet").to_pylist()
    assert {r["zcta5"] for r in zips if r["zip_type"] == "Post Office or large volume customer"} == {"01002"}
    for table in ("usda_ers_ruca_2020_zips", "usda_ers_far_2020_zips"):
        mapping, _ = odcs_contracts.resolve_refspec_mapping(table, "zcta5", {})
        assert mapping is not None
        assert mapping.ddk_concept == "urn:ddk:usda:concept:ers-zip"
    for field in ("rucc_2023", "uic_2024"):
        legacy, modern, uninhabited = pq.read_table(gen_dir / f"usda_ers_{field}.parquet").to_pylist()
        assert (legacy["county_fips_2020"], legacy["county_fips_2022"]) == ("09001", None)
        assert (modern["county_fips_2020"], modern["county_fips_2022"]) == (None, "09110")
        assert modern[field] == 1 and modern["population_2020"] == 976248
        assert (uninhabited["county_fips"], uninhabited["state_abbr"], uninhabited["population_2020"]) == ("60030", "AS", 0)
        assert uninhabited[field] is None and uninhabited["description"] == "Not Applicable"

    # Planted negative control #1: corrupt CT row quarantined!
    pov_rows = {r["tract_fips_2023"]: r for r in pq.read_table(gen_dir / "usda_ers_poverty_area_2025.parquet").to_pylist()}
    corrupt_ct = pov_rows["09190010101"]
    assert corrupt_ct["upstream_erratum_flag"] is True
    assert corrupt_ct["county_fips_2022"] is None
    assert corrupt_ct["county_fips_raw"] == "09110"
    assert corrupt_ct["upstream_erratum_reason"]
    valid_ct = pov_rows["09110010102"]
    assert valid_ct["upstream_erratum_flag"] is False
    assert valid_ct["county_fips_2022"] == "09110"

    # cp1252 Doña Ana and zero-padding in SRAM.
    sram_rows = {r["tract_fips_2020"]: r for r in pq.read_table(gen_dir / "usda_ers_sram_2025.parquet").to_pylist()}
    assert "01001020100" in sram_rows
    assert sram_rows["35013000101"]["county_name"] == "Doña Ana County"

    # Farm Income NBSP strip, US "00" aggregate, and P1 #4 nominal-with-deflator guard.
    fi_rows = {r["variable_code"]: r for r in pq.read_table(gen_dir / "usda_ers_farm_income.parquet").to_pylist()}
    assert fi_rows["NFI_TOTAL"]["state_fips"] == "00"
    assert fi_rows["NFI_TOTAL"]["is_forecast"] is True
    vintages = ers_mod.transform_farm_income(
        [{"state_abbr": "IA", "year": y, "artificial_key": "NFI"} for y in (2024, 2025, 2026, 2027)],
        source_sha256="a" * 64,
    )
    assert [r["is_forecast"] for r in vintages] == [False, True, True, True]
    assert fi_rows["NFI_TOTAL"]["unit_desc"] == "$1,000"
    assert "\xa0" not in fi_rows["NFI_TOTAL"]["unit_desc"]
    assert fi_rows["NFI_TOTAL"]["chain_type_basis"] == "nominal"
    assert fi_rows["NFI_REAL"]["chain_type_basis"] == "real_chained_dollars"

    # County Typology CT dual vintage & 99 / -1 sentinels.
    typ_rows = {(r["county_fips"], r["geo_vintage"]): r for r in pq.read_table(gen_dir / "usda_ers_county_typology_2025.parquet").to_pylist()}
    assert typ_rows[("09001", "2020_legacy")]["county_fips_2020"] == "09001"
    assert typ_rows[("09001", "2020_legacy")]["county_fips_2022"] is None
    assert typ_rows[("09110", "2022_modern")]["county_fips_2020"] is None
    assert typ_rows[("09110", "2022_modern")]["value_num"] is None
    assert typ_rows[("09110", "2022_modern")]["value_sentinel"] == "code_99_not_applicable"
    assert typ_rows[("19153", "2022_modern")]["value_sentinel"] == "code_neg1_missing"

    # SNAP Policy series_end_month guard rejects post-202012 extrapolation fail-closed.
    snap_rows = pq.read_table(gen_dir / "usda_ers_snap_policy.parquet").to_pylist()
    assert all(r["series_end_month"] == "202012" for r in snap_rows)
    with pytest.raises(ValueError, match="202012"):
        ers_mod.transform_snap_policy(
            [{"state_fips": "01", "state_abbr": "AL", "yearmonth": "202101", "year": 2021, "month": 1, "policies": {}}],
            source_sha256="0" * 64,
        )


# ---------------------------------------------------------------------------
# 3. Family 2: USDA RMA Crop Insurance (3 tables) + planted negative controls
# ---------------------------------------------------------------------------


def _sob_line(
    year: int,
    st: str,
    st_abbr: str,
    cty: str,
    cty_name: str,
    comm_code: str,
    comm_name: str,
    qty_type: str,
    net_qty: str,
    liability: str,
    total_prem: str,
    subsidy: str,
    indemnity: str,
) -> str:
    cols = [
        str(year), st, st_abbr, cty, cty_name, comm_code, comm_name,
        "02", "RP", "A", "RBUP", "0.75", "10", "8", "4", "20", "10",
        qty_type, net_qty, "0", liability, total_prem, subsidy, "0", "0", "0", indemnity, "0.50",
    ]
    assert len(cols) == 28
    return "|".join(cols)


def _col_line(
    year: int,
    st: str,
    st_abbr: str,
    cty: str,
    cty_name: str,
    cause_code: str,
    cause_desc: str,
    month: str,
    month_name: str,
    total_prem: str,
    prod_prem: str,
    subsidy: str,
    indemnity: str,
) -> str:
    cols = [
        str(year), st, st_abbr, cty, cty_name, "0041", "CORN", "02", "RP", "A", "H",
        cause_code, cause_desc, month, month_name, str(year),
        "8", "4", "1000", "0", "500000", total_prem, prod_prem, subsidy, "0", "0", "0", "400", indemnity, "0.50",
    ]
    assert len(cols) == 30
    return "|".join(cols)


def test_rma_complete_settled_windows_only(tmp_path: Path):
    # A gap plus a duplicate commodity must not masquerade as ten settled years.
    sob = []
    for year in range(2014, 2027):
        for county in ("153", "169", "113"):
            if county == "169" and year == 2017:
                continue
            premium = "0" if county == "113" else ("200" if year == 2024 else "100")
            for crop in (["0041", "0081"] if year == 2020 else ["0041"]):
                sob.append(_sob_line(year, "19", "IA", county, "County", crop, "CORN", "Acres",
                                     "10", "1000", premium, "0", "50" if year <= 2024 else "99999"))
    col = [_col_line(y, "19", "IA", "153", "Polk", "11", "Drought", "7", "JUL", "100", "40", "60", "50")
           for y in (2024, 2025, 2026)]
    rma_mod.build_usda_rma_insurance(
        sobcov_sources=[(_make_zip_bytes({"sobcov.txt": "\n".join(sob).encode()}), "a" * 64)],
        colsom_sources=[(_make_zip_bytes({"colsom.txt": "\n".join(col).encode()}), "b" * 64)],
        output_dir=tmp_path,
    )
    for table in rma_mod.SCHEMAS:
        rows = pq.read_table(tmp_path / f"{table}.parquet").to_pylist()
        assert rows
        for row in rows:
            settled = row["commodity_year"] <= 2024
            assert row["is_settled_crop_year"] is settled
            assert row["settlement_status"] == ("settled" if settled else "preliminary")
    summary = {(r["county_fips"], r["commodity_year"]): r
               for r in pq.read_table(tmp_path / f"{rma_mod.SUMMARY_TABLE}.parquet").to_pylist()}
    assert summary["19153", 2024]["loss_ratio_10yr_rolling"] == pytest.approx(550 / 1200)
    assert summary["19153", 2024]["loss_ratio_5yr_rolling"] == pytest.approx(300 / 700)
    assert summary["19169", 2024]["n_years_in_window"] == 9
    assert summary["19169", 2024]["loss_ratio_10yr_rolling"] is None
    assert summary["19113", 2024]["loss_ratio_10yr_rolling"] is None
    for y in (2025, 2026):
        assert summary["19153", y]["years_in_5yr_window"] == 5
        assert summary["19153", y]["years_in_10yr_window"] == 10
        assert summary["19153", y]["n_years_in_window"] == 2034 - y
        assert summary["19153", y]["loss_ratio_10yr_rolling"] is None
        assert summary["19153", y]["loss_ratio_5yr_rolling"] is None


def test_usda_rma_insurance_pipeline_and_negative_controls(tmp_path: Path):
    # Planted negative controls:
    # 1. # of Clams (311,300,000) MUST keep insured_acres = None (never inflate acreage!)
    # 2. COUNTY_CODE = '999' residual -> is_residual_all_other_county=True, both vintage FKs None
    # 3. 2023 CT legacy (09001) vs 2024 CT Planning Region (09110) vintage flip
    sob_2023 = "\n".join([
        _sob_line(2023, "09", "CT", "001", "Fairfield", "0041", "CORN", "Acres", "1000.00", "200000", "20000", "12000", "10000"),
        _sob_line(2023, "12", "FL", "075", "Levy", "0116", "CLAMS", "# of Clams", "311300000.00", "500000", "50000", "30000", "25000"),
        _sob_line(2023, "19", "IA", "153", "Polk", "0041", "CORN", "Acres", "5000.00", "1000000", "100000", "60000", "50000"),
        _sob_line(2023, "19", "IA", "999", "All Other Counties", "0041", "CORN", "Acres", "250.00", "50000", "5000", "3000", "1000"),
    ]).encode("cp1252")
    sob_2024 = "\n".join([
        _sob_line(2024, "09", "CT", "110", "Capitol", "0041", "CORN", "Acres", "1200.00", "240000", "24000", "14400", "12000"),
        _sob_line(2024, "19", "IA", "153", "Polk", "0041", "CORN", "Acres", "5200.00", "1100000", "100000", "60000", "150000"),
    ]).encode("cp1252")

    col_2023 = "\n".join([
        _col_line(2023, "19", "IA", "153", "Polk", "11", "Drought", "7", "JUL", "100000", "40000", "60000", "40000"),
        _col_line(2023, "19", "IA", "153", "Polk", "21", "Hail", "8", "AUG", "100000", "40000", "60000", "10000"),
        # P2 #8: Zero-indemnity cause row must NOT populate top_cause_of_loss_* on summary!
        _col_line(2023, "09", "CT", "001", "Fairfield", "11", "Drought", "7", "JUL", "20000", "8000", "12000", "0"),
    ]).encode("cp1252")
    col_2024 = "\n".join([
        _col_line(2024, "19", "IA", "153", "Polk", "31", "Excess Moisture/Precip/Rain", "6", "JUN", "100000", "40000", "60000", "150000"),
    ]).encode("cp1252")

    sob23_path = tmp_path / "sobcov_2023.zip"
    sob24_path = tmp_path / "sobcov_2024.zip"
    col23_path = tmp_path / "colsom_2023.zip"
    col24_path = tmp_path / "colsom_2024.zip"
    sob23_path.write_bytes(_make_zip_bytes({"sobcov_2023.txt": sob_2023}))
    sob24_path.write_bytes(_make_zip_bytes({"sobcov_2024.txt": sob_2024}))
    col23_path.write_bytes(_make_zip_bytes({"colsom_2023.txt": col_2023}))
    col24_path.write_bytes(_make_zip_bytes({"colsom_2024.txt": col_2024}))

    out_dir = tmp_path / "rma_build"
    rma_pipeline.build(
        sobcov_paths=(sob23_path, sob24_path),
        colsom_paths=(col23_path, col24_path),
        output_dir=out_dir,
    )
    gen_dir = out_dir / "generation"
    for table_name in rma_mod.SCHEMAS:
        stats = verify_source_blocks_layout(gen_dir / f"{table_name}.parquet", "county_fips")
        assert stats["rows"] >= 1
        assert stats["max_rg_bytes"] <= SPICYDASH_MAX_BLOCK_BYTES

    sob_rows = {(r["commodity_year"], r["county_fips"]): r for r in pq.read_table(gen_dir / "usda_rma_sob_county_crop.parquet").to_pylist()}
    # Clams firewall: net_reported_quantity preserved, insured_acres strictly None!
    clams = sob_rows[(2023, "12075")]
    assert clams["quantity_type"] == "# of Clams"
    assert clams["net_reported_quantity"] == Decimal("311300000.00")
    assert clams["insured_acres"] is None

    # Residual 999 guard.
    resid = sob_rows[(2023, "19999")]
    assert resid["is_residual_all_other_county"] is True
    assert resid["county_fips_2020"] is None
    assert resid["county_fips_2022"] is None

    # 2023 vs 2024 CT switch.
    ct23 = sob_rows[(2023, "09001")]
    ct24 = sob_rows[(2024, "09110")]
    assert (ct23["county_geo_vintage"], ct23["county_fips_2020"], ct23["county_fips_2022"]) == ("2020_legacy", "09001", None)
    assert (ct24["county_geo_vintage"], ct24["county_fips_2020"], ct24["county_fips_2022"]) == ("2022_modern", None, "09110")

    # Keep non-acre quantities out of the summary and require complete trailing windows.
    sum_rows = {(r["commodity_year"], r["county_fips"]): r for r in pq.read_table(gen_dir / "usda_rma_county_year_summary.parquet").to_pylist()}
    assert sum_rows[(2023, "12075")]["insured_acres"] is None
    polk_2023 = sum_rows[(2023, "19153")]
    assert polk_2023["producer_paid_premium_usd"] == Decimal("40000.00")
    assert polk_2023["indemnity_minus_producer_premium_usd"] == Decimal("10000.00")
    assert polk_2023["top_cause_of_loss_code"] == "11"
    assert polk_2023["top_cause_indemnity_share"] == pytest.approx(0.8)
    polk_2024 = sum_rows[(2024, "19153")]
    # Two observations cannot fill either rolling window.
    assert polk_2024["loss_ratio_1yr"] == pytest.approx(1.5)
    assert polk_2024["loss_ratio_5yr_rolling"] is None
    assert polk_2024["loss_ratio_10yr_rolling"] is None
    assert polk_2024["n_years_in_window"] == 2
    assert polk_2024["years_in_5yr_window"] == polk_2024["years_in_10yr_window"] == 2

    # P2 #8: COL uses net_determined_quantity (never net_determined_acres), $0-indemnity top cause is None,
    # and missing/non-numeric state_code or county_code fails closed.
    col_schema = pq.read_schema(gen_dir / "usda_rma_cause_of_loss_monthly.parquet")
    assert "net_determined_quantity" in col_schema.names
    assert "net_determined_acres" not in col_schema.names
    ct_zero_indem = sum_rows[(2023, "09001")]
    assert ct_zero_indem["top_cause_of_loss_code"] is None
    assert ct_zero_indem["top_cause_of_loss_desc"] is None
    assert ct_zero_indem["top_cause_indemnity_usd"] is None
    assert ct_zero_indem["top_cause_indemnity_share"] is None
    with pytest.raises(ValueError, match="county_code"):
        list(rma_mod.iter_sob_rows([{"commodity_year": 2024, "state_code": "19", "county_code": None}], source_archive_sha256="0" * 64))
    with pytest.raises(ValueError, match="state_code"):
        list(rma_mod.iter_col_rows([{"commodity_year": 2024, "state_code": "XX", "county_code": "153"}], source_archive_sha256="0" * 64))


# ---------------------------------------------------------------------------
# 4. Family 3: USDA RD Section 515/514 Housing (4 tables) + negative controls
# ---------------------------------------------------------------------------


def test_usda_rd_housing_pipeline_and_negative_controls(tmp_path: Path):
    active_xlsx = tmp_path / "Active_Projects.xlsx"
    active_xlsx.write_bytes(
        _make_xlsx_bytes({
            "mfhd_active_projects": [
                [
                    "Report_Date", "#Borrower_ID", "Project_ID", "Project_Check_Digit", "Project_Mfis_Id_Key",
                    "State_County_FIPS_Code", "County_Name", "Project_Name", "Main_Address_Line1", "City", "State_Abbreviation",
                    "Zip_Code", "Project_Size", "Rental_Assistance_Units", "Labor_Housing_Type",
                    "Tax_Status_Indicator", "Profit_Type_Code", "Borrower_Name", "Management_Name", "Date_of_Operation",
                    "Latitude", "Longitude",
                ],
                # Planted phone in address, personal manager TONY PUETZ, pre-1970 date 1954-01-01, legacy CT 09001!
                [
                    "2026-12-31", 12345, "01", 1, 10001, 9001.0, "Fairfield", "Oak Manor",
                    "123 OAK ST PH 555-234-5678", "Danbury", "CT", 6810.0, 24, 12, None,
                    "N", "Limited Profit", "SCHAIBLE, GARY L", "TONY PUETZ", "1954-01-01", 41.39, -73.45,
                ],
                # Corporate manager retained, modern CT 09140, LIHTC stacked!
                [
                    "2026-12-31", 67890, "02", 2, 10002, 9140.0, "Lower CT River Valley", "River Commons",
                    "450 MAIN ST", "Middletown", "CT", 6457.0, 48, 30, None,
                    "Y", "Limited Profit", "RIVER COMMONS LLC", "RURAL HOUSING AUTHORITY", "1985-06-15", 41.56, -72.65,
                ],
            ]
        })
    )

    exit_xlsx = tmp_path / "Program_Exit.xlsx"
    exit_xlsx.write_bytes(
        _make_xlsx_bytes({
            "mfhd_property_nopii": [
                [
                    "Report_Date", "#Borrower_ID", "Project_ID", "Project_Mfis_Id_Key", "State",
                    "Number_of_Total_Units", "Rental_Assistance_Units",
                    "Rural_Housing_Labor_Housing_Section_of_Housing_Act", "Tax_Credit_Indicator",
                    "Management_Name", "Borrower_Name", "Borrower_Type",
                    "Estimated_Property_Exit_Date", "Estimated_Property_Exit_Year", "Year_Restrictive_Clause_Expires",
                ],
                [
                    "2026-12-31", 12345, "01", 10001, "CT", 24, 12, "515", "N",
                    "TONY PUETZ", "SCHAIBLE, GARY L", "Individual", "2028-09-01", 2028, 2028,
                ],
                [
                    "2026-12-31", 67890, "02", 10002, "CT", 48, 30, "515", "Y",
                    "RURAL HOUSING AUTHORITY", "RIVER COMMONS LLC", "Limited Partnership", "1954-01-01", 1954, 2032,
                ],
            ]
        })
    )

    transfer_xlsx = tmp_path / "Transfer.xlsx"
    transfer_xlsx.write_bytes(
        _make_xlsx_bytes({
            "mfhd_active_projects_transfer_i": [
                [
                    "Report_Date", "New_Borrower_ID", "New_Project_ID", "Old_Borrower_ID", "Old_Project_ID",
                    "Action_Type_Code", "Date_Action_Effective", "New_Project_Mfis_Id_Key", "Old_Project_Mfis_Id_Key",
                    "Revitilization_Indicator", "Buyer_Name",
                ],
                ["2026-12-31", 67890, "02", 12345, "01", "TR", "2024-03-15", 10002, 10002, "Y", "RIVER COMMONS LLC"],
                ["2026-12-31", 12345, "01", 67890, "02", "TR", "2024-04-01", 10001, 10001, "N", "TONY PUETZ"],
            ]
        })
    )

    tenant_xlsx = tmp_path / "Tenant.xlsx"
    tenant_xlsx.write_bytes(
        _make_xlsx_bytes({
            "mfhd_tenant_info_all_properties": [
                [
                    "Report_Date", "#Borrower_ID", "Project_ID", "State_County_FIPS_Code", "Project_Mfis_Id_Key",
                    "State_Abbreviation", "Household_Count", "Over_30_Percent_Income_Count",
                    "No_Income_Tenants_Count", "Head_of_Household_Female_Count", "Elderly_Count",
                    "Disabled_COunt", "Annual_Income_Average", "Average_Tenant_Rent",
                    "Race_Code_A_Count", "Race_Code_B_Count", "Race_Code_I_Count",
                    "Race_Code_M_Count", "Race_Code_P_Count", "Race_Code_W_Count", "Race_Code_X_Count",
                ],
                # Planted negative control: Household_Count = 10 (< 11) -> ALL 8 sensitive cols MUST be None!
                ["2026-12-31", 12345, "01", 9001.0, 10001, "CT", 10, 4, 1, 6, 8, 3, 18500.00, 350.00, 0, 2, 0, 0, 0, 8, 0],
                # Larger property (40 HH): elderly=20 passes two-sided k>=11, disabled=3 suppressed to None!
                ["2026-12-31", 67890, "02", 9140.0, 10002, "CT", 40, 15, 0, 22, 20, 3, 21400.50, 425.75, 0, 15, 0, 0, 0, 25, 0],
            ]
        })
    )

    out_dir = tmp_path / "rd_build"
    pinned_urls = {
        "active_projects": "https://www.sc.egov.usda.gov/data/files/MFH_Section_515/Active_Projects.xlsx",
        "program_exits": "https://www.sc.egov.usda.gov/data/files/MFH_Section_515/Program_Exit.xlsx",
        "transfers": "https://www.sc.egov.usda.gov/data/files/MFH_Section_515/Transfer.xlsx",
        "tenant_summary": "https://www.sc.egov.usda.gov/data/files/MFH_Section_515/Tenant.xlsx",
    }
    _, evidence_dir = rd_pipeline.build(
        active_projects_path=active_xlsx,
        program_exits_path=exit_xlsx,
        transfers_path=transfer_xlsx,
        tenant_summary_path=tenant_xlsx,
        output_dir=out_dir,
        default_snapshot_date=date(2026, 12, 31),
        source_urls=pinned_urls,
    )
    gen_dir = out_dir / "generation"
    for table_name in rd_mod.SCHEMAS:
        stats = verify_source_blocks_layout(gen_dir / f"{table_name}.parquet", "county_fips")
        assert stats["rows"] >= 1
        assert stats["max_rg_bytes"] <= SPICYDASH_MAX_BLOCK_BYTES

    # Verify private raw workbooks were retained strictly hash_only (zero raw blob files in public evidence dir).
    blobs_dir = evidence_dir / "blobs"
    assert not blobs_dir.exists() or not any(p.is_file() for p in blobs_dir.rglob("*"))
    journal_entries = [
        json.loads(line)
        for line in (evidence_dir / "journal.jsonl").read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    retained_events = [e for e in journal_entries if e.get("event") == "retained-file"]
    assert len(retained_events) == 4
    assert all(e["body_retained"] is False for e in retained_events)
    # P1 #6: Official pinned source URLs recorded verbatim in CaptureEvidence journal (resolved_url under hash_only).
    assert {e["resolved_url"] for e in retained_events} == set(pinned_urls.values())
    assert all("/data/Active_Projects.xlsx" not in e["resolved_url"] for e in retained_events)

    # P1 #6 negative control: unofficial source URL must fail closed before writing generation.
    with pytest.raises(ValueError):
        rd_pipeline.build(
            active_projects_path=active_xlsx,
            program_exits_path=exit_xlsx,
            transfers_path=transfer_xlsx,
            tenant_summary_path=tenant_xlsx,
            output_dir=tmp_path / "rd_bad_url",
            default_snapshot_date=date(2026, 12, 31),
            source_urls={**pinned_urls, "active_projects": "https://evil.example/Active_Projects.xlsx"},
        )

    active_rows = {r["project_mfis_id"]: r for r in pq.read_table(gen_dir / "usda_rd_mfh_active_projects.parquet").to_pylist()}
    oak = active_rows["000010001"]
    assert oak["county_name"] == "Fairfield"
    assert oak["borrower_name"] is None
    assert oak["borrower_is_organization"] is False
    assert oak["address_phone_stripped_flag"] is True
    assert "555-234-5678" not in (oak["street_address_sanitized"] or "")
    assert oak["management_agent_name"] is None
    assert oak["management_agent_redacted_pii"] is True
    assert oak["origination_date"] is None
    assert oak["date_quarantine_flag"] is True
    assert oak["origination_date_raw"] == "1954-01-01"
    assert (oak["county_geo_vintage"], oak["county_fips_2020"], oak["county_fips_2022"]) == ("2020_legacy", "09001", None)

    river = active_rows["000010002"]
    assert river["county_name"] == "Lower CT River Valley"
    assert river["borrower_name"] == "RIVER COMMONS LLC"
    assert river["borrower_is_organization"] is True
    assert river["management_agent_name"] == "RURAL HOUSING AUTHORITY"
    assert river["management_agent_redacted_pii"] is False
    assert (river["county_geo_vintage"], river["county_fips_2020"], river["county_fips_2022"]) == ("2022_modern", None, "09140")

    # P1 #5: Verify usda_rd_mfh_transfers revitalization_indicator normalization and buyer PII redaction!
    transfer_rows = {r["project_mfis_id"]: r for r in pq.read_table(gen_dir / "usda_rd_mfh_transfers.parquet").to_pylist()}
    assert transfer_rows["000010002"]["revitalization_indicator"] is True
    assert transfer_rows["000010002"]["buyer_name"] == "RIVER COMMONS LLC"
    assert transfer_rows["000010002"]["buyer_redacted_pii"] is False
    assert transfer_rows["000010001"]["revitalization_indicator"] is False
    assert transfer_rows["000010001"]["buyer_name"] is None
    assert transfer_rows["000010001"]["buyer_redacted_pii"] is True

    # Exit -> Active join attaches county_fips & flags unstacked profit-motivated expiring property!
    exit_rows = {r["project_mfis_id"]: r for r in pq.read_table(gen_dir / "usda_rd_mfh_program_exits.parquet").to_pylist()}
    assert exit_rows["000010001"]["county_fips"] == "09001"
    assert exit_rows["000010001"]["exit_cohort"] == "2026_2030"
    assert exit_rows["000010001"]["is_unstacked_profit_motivated_expiring"] is True
    assert exit_rows["000010002"]["county_fips"] == "09140"
    assert exit_rows["000010002"]["is_unstacked_profit_motivated_expiring"] is False
    assert exit_rows["000010002"]["estimated_exit_date"] is None
    assert exit_rows["000010002"]["date_quarantine_flag"] is True

    # Two-sided k>=11 suppression check on Tenant summary!
    tenant_rows = {r["project_mfis_id"]: r for r in pq.read_table(gen_dir / "usda_rd_mfh_tenant_summary.parquet").to_pylist()}
    small = tenant_rows["000010001"]
    assert small["is_k_suppressed"] is True
    assert small["suppression_threshold"] == 11
    for sensitive in (
        "over_30pct_income_count",
        "no_income_tenants_count",
        "elderly_count",
        "disabled_count",
        "female_headed_count",
        "avg_annual_income_usd",
        "avg_tenant_rent_usd",
        "minority_household_count",
    ):
        assert small[sensitive] is None, f"Small property leaked {sensitive}={small[sensitive]!r}"

    large = tenant_rows["000010002"]
    assert large["is_k_suppressed"] is False
    assert large["elderly_count"] == 20
    assert large["disabled_count"] is None  # 3 < 11 suppressed two-sided!
    assert large["avg_annual_income_usd"] == Decimal("21400.50")
    assert large["avg_tenant_rent_usd"] == Decimal("425.75")


def test_usda_rd_pii_defense_in_depth_and_exit_year_quarantine_negative_controls():
    # P0 #1a: Spoofed management_entity_class="organization" with personal name STILL redacts fail-closed!
    rows, _ = rd_mod.transform_active_projects(
        [
            {
                "report_date": "2026-12-31",
                "project_mfis_id_key": "000020001",
                "county_fips": "19153",
                "state_abbr": "IA",
                "management_name": "TONY PUETZ",
                "management_entity_class": "organization",
                # P0 #1b: Phone split across two lines with address_pii_stripped=False STILL strips!
                "main_address_line1": "123 OAK ST 555-",
                "main_address_line2": "234-5678",
                "address_pii_stripped": False,
            }
        ],
        source_sha256="b" * 64,
        default_snapshot_date=date(2026, 12, 31),
    )
    assert rows[0]["management_agent_name"] is None
    assert rows[0]["management_agent_redacted_pii"] is True
    assert rows[0]["address_phone_stripped_flag"] is True
    assert "234-5678" not in (rows[0]["street_address_sanitized"] or "")

    # P0 #1c: Reader-pre-suppressed upper-tail tenant row suppresses BOTH avg_annual_income_usd and avg_tenant_rent_usd!
    t_rows = rd_mod.transform_tenant_summary(
        [
            {
                "report_date": "2026-12-31",
                "project_mfis_id_key": "000020001",
                "county_fips": "19153",
                "state_abbr": "IA",
                "household_count": 40,
                "no_income_tenants_count": None,
                "annual_income_average": None,
                "average_tenant_rent": Decimal("425.00"),
                "suppressed_columns": ("no_income_tenants_count", "annual_income_average"),
            }
        ],
        source_sha256="b" * 64,
        default_snapshot_date=date(2026, 12, 31),
    )
    assert t_rows[0]["avg_annual_income_usd"] is None
    assert t_rows[0]["avg_tenant_rent_usd"] is None

    # P2 #10: Quarantined exit year preserved in estimated_exit_date_raw when estimated_property_exit_date is blank.
    e_rows = rd_mod.transform_program_exits(
        [
            {
                "report_date": "2026-12-31",
                "project_mfis_id_key": "000020001",
                "state_abbr": "IA",
                "estimated_property_exit_date": None,
                "estimated_property_exit_year": None,
                "invalid_upstream_date": True,
                "quarantined_dates": {"estimated_property_exit_year": "1954"},
            }
        ],
        active_by_mfis={},
        source_sha256="b" * 64,
        default_snapshot_date=date(2026, 12, 31),
    )
    assert e_rows[0]["date_quarantine_flag"] is True
    assert e_rows[0]["estimated_exit_date_raw"] == "1954"


def test_usda_rd_active_projects_dedup_exact_and_refuse_conflicting_duplicates():
    base = {
        "report_date": "2026-12-17",
        "project_mfis_id_key": "000005033",
        "county_fips": "29101",
        "state_abbr": "MO",
        "city": "Holden",
        "project_name": "SUNNYDALE APTS",
        "project_size": 16,
        "rental_assistance_units": 10,
        "management_name": "HOLDEN HOUSING AUTHORITY",
        "management_entity_class": "organization",
        "profit_type_code": "Non-Profit",
    }
    # Live workbook exact duplicate collapses cleanly to 1 row.
    deduped, by_mfis = rd_mod.transform_active_projects(
        [base, dict(base)],
        source_sha256="a" * 64,
        default_snapshot_date=date(2026, 12, 17),
    )
    assert len(deduped) == 1
    assert "000005033" in by_mfis

    # Conflicting duplicate with same (project_mfis_id, snapshot_date) fails closed!
    conflict = {**base, "project_size": 18}
    with pytest.raises(ValueError, match="Conflicting duplicate RD Active Projects row"):
        rd_mod.transform_active_projects(
            [base, conflict],
            source_sha256="a" * 64,
            default_snapshot_date=date(2026, 12, 17),
        )


# ---------------------------------------------------------------------------
# 5. Family 4: USDA FNS/FNA SNAP & Nutrition (3 tables) + negative controls
# ---------------------------------------------------------------------------


def test_usda_fns_nutrition_pipeline_and_negative_controls(tmp_path: Path):
    # FY14 puts Cost in col 5 (after Per Household & Per Person), FY15 puts Cost in col 3!
    fy14_wb = _make_xlsx_bytes({
        "US Summary ": [
            ["SNAP Participation and Costs", "", "", "", "", "2014-12-01"],
            ["Fiscal Year and Month", "Participation 1/", "", "Cost", "", ""],
            ["", "Household", "Persons", "Per Household", "Per Person", "Total"],
            ["US Summary", None, None, None, None, None],
            ["Oct 2013", 23_000_000, 47_000_000, 265.00, 129.68, 6_095_000_000.00],
        ],
        "MARO ": [
            ["SNAP State Monthly", "", "", "", "", "2014-12-01"],
            ["Fiscal Year and Month", "Participation 1/", "", "Cost", "", ""],
            ["", "Household", "Persons", "Per Household", "Per Person", "Total"],
            ["Puerto Rico", None, None, None, None, None],
            ["Oct 2013", "--", "--", "--", "--", "--"],
        ],
    })
    fy15_wb = _make_xlsx_bytes({
        "US Summary": [
            ["SNAP Participation and Costs", "", "", "", "", "2015-12-01"],
            ["Fiscal Year and Month", "Participation 1/", "", "Cost", "Cost Per", ""],
            ["", "Household", "Persons", "", "Household", "Person"],
            ["US Summary", None, None, None, None, None],
            ["Oct 2014", 22_500_000, 46_000_000, 5_900_000_000.00, 262.22, 128.26],
        ],
    })
    # Post-succession FY26 month (Jul 2026 >= 2026-06-24 -> fna / 625) alongside pre-succession Jun 2026 (2026-06-01 -> fns / 200).
    fy26_wb = _make_xlsx_bytes({
        "US Summary": [
            ["SNAP Participation and Costs", "", "", "", "", "2026-08-15"],
            ["Fiscal Year and Month", "Participation 1/", "", "Cost", "Cost Per", ""],
            ["", "Household", "Persons", "", "Household", "Person"],
            ["US Summary", None, None, None, None, None],
            ["Jun 2026", 21_000_000, 41_000_000, 7_000_000_000.00, 333.33, 170.73],
            ["Jul 2026", 21_100_000, 41_200_000, 7_100_000_000.00, 336.49, 172.33],
        ],
    })

    snap_zip = tmp_path / "snap-zip.zip"
    snap_zip.write_bytes(_make_zip_bytes({"FY14.xlsx": fy14_wb, "FY15.xlsx": fy15_wb, "FY26.xlsx": fy26_wb}))

    # P0 #3: Realistic raw ArcGIS retailer payload (NO County_FIPS! Must resolve via CACFP-derived County+State lookup!)
    retailers_jsonl = tmp_path / "retailers.jsonl"
    retailers_jsonl.write_text(
        "\n".join([
            json.dumps({
                "Record_ID": "REC-100",
                "Store_Name": "Valley Market",
                "Store_Street_Address": "10 Main St",
                "Additonal_Address": "Suite B",
                "City": "Des Moines",
                "State": "IA",
                "Zip_Code": "50309",
                "Zip4": "1234",
                "County": "POLK",
                "Store_Type": "Supermarket",
                "Authorization_Date": 1704067200000,  # 2024-01-01 UTC
                "End_Date": "2026-12-31",
                "Latitude": 41.5868,
                "Longitude": -93.6250,
            }),
        ]) + "\n",
        encoding="utf-8",
    )

    # Planted FY27 09130 truncation erratum + raw 10-digit truncated GEOID + clean row.
    cacfp_jsonl = tmp_path / "cacfp.jsonl"
    cacfp_jsonl.write_text(
        "\n".join([
            json.dumps({
                "OBJECTID_1": 1,
                "STATEFP": "09",
                "COUNTYFP": "130",
                "GEOID": "091306101001",
                "GEOIDTRACT": "09130610100",
                "County": " Lower Connecticut River Valley Planning Reg",
                "State": " Connecticut",
                "ELIGFY27": "Eligible",
                "BGPct18": 58.2,
            }),
            json.dumps({
                "OBJECTID_1": 2,
                "STATEFP": "19",
                "COUNTYFP": "153",
                "GEOID": "191530001001",
                "GEOIDTRACT": "19153000100",
                "County": "Polk County",
                "State": "Iowa",
                "ELIGFY27": "Not Eligible",
                "BGPct18": 22.0,
            }),
            # Planted raw 10-digit truncated FY27 GEOID (must be caught BEFORE zfill(12)!).
            json.dumps({
                "OBJECTID_1": 3,
                "STATEFP": "19",
                "COUNTYFP": "153",
                "GEOID": "1915300010",
                "GEOIDTRACT": "19153000100",
                "County": "Polk County",
                "State": "Iowa",
                "ELIGFY27": "Eligible",
                "BGPct18": 61.0,
            }),
        ]) + "\n",
        encoding="utf-8",
    )

    # Test pre-succession observation date 2026-06-23.
    out_pre = tmp_path / "fns_pre"
    fns_pipeline.build(
        snap_zip_path=snap_zip,
        retailers_jsonl_path=retailers_jsonl,
        cacfp_jsonl_path=cacfp_jsonl,
        observed_date=date(2026, 6, 23),
        cacfp_fiscal_year=2027,
        output_dir=out_pre,
    )
    gen_pre = out_pre / "generation"
    for table_name, key_col in (
        ("usda_fns_snap_state_monthly", "state_fips"),
        ("usda_fns_snap_retailers", "county_fips"),
        ("usda_fns_cacfp_sfsp_eligibility", "block_group_fips"),
    ):
        stats = verify_source_blocks_layout(gen_pre / f"{table_name}.parquet", key_col)
        assert stats["rows"] >= 1
        assert stats["max_rg_bytes"] <= SPICYDASH_MAX_BLOCK_BYTES

    monthly_pre = {
        (r["state_fips"], r["calendar_year"], r["calendar_month"]): r
        for r in pq.read_table(gen_pre / "usda_fns_snap_state_monthly.parquet").to_pylist()
    }
    # FY14 vs FY15 column-order verification: benefits_cost_usd holds billions, never ~$265/HH!
    assert monthly_pre[("00", 2013, 10)]["benefits_cost_usd"] == Decimal("6095000000.00")
    assert monthly_pre[("00", 2013, 10)]["cost_per_household_usd"] == Decimal("265.00")
    assert monthly_pre[("00", 2014, 10)]["benefits_cost_usd"] == Decimal("5900000000.00")
    assert monthly_pre[("00", 2014, 10)]["cost_per_household_usd"] == Decimal("262.22")
    assert (monthly_pre[("00", 2013, 10)]["agency_slug"], monthly_pre[("00", 2013, 10)]["fr_agency_id"]) == ("fns", 200)
    # Jul 2026 transitions to fna (625) based on report_month_date!
    assert (monthly_pre[("00", 2026, 6)]["agency_slug"], monthly_pre[("00", 2026, 6)]["fr_agency_id"]) == ("fns", 200)
    assert (monthly_pre[("00", 2026, 7)]["agency_slug"], monthly_pre[("00", 2026, 7)]["fr_agency_id"]) == ("fna", 625)

    # Puerto Rico '--' NAP block grant preserved.
    pr_row = monthly_pre[("72", 2013, 10)]
    assert pr_row["program_status"] == "not_applicable_nap_block_grant"
    assert pr_row["benefits_cost_usd"] is None
    assert pr_row["households_participating"] is None

    # P0 #3: Retailer resolves county_fips="19153" from CACFP lookup, parses Authorization_Date/End_Date, fixes typo!
    ret_rows = pq.read_table(gen_pre / "usda_fns_snap_retailers.parquet").to_pylist()
    assert ret_rows[0]["county_fips"] == "19153"
    assert ret_rows[0]["additional_address"] == "Suite B"
    assert ret_rows[0]["store_type_group"] == "supermarket"
    assert ret_rows[0]["authorization_date"] == date(2024, 1, 1)
    assert ret_rows[0]["end_date"] == date(2026, 12, 31)
    assert (ret_rows[0]["agency_slug"], ret_rows[0]["fr_agency_id"]) == ("fns", 200)

    # FY27 09130 truncation erratum AND raw short GEOID flagged & county_fips/tract_fips nulled!
    cacfp_rows = {r["block_group_fips"]: r for r in pq.read_table(gen_pre / "usda_fns_cacfp_sfsp_eligibility.parquet").to_pylist()}
    bad_ct = cacfp_rows["091306101001"]
    assert bad_ct["upstream_erratum_flag"] is True
    assert bad_ct["county_fips"] is None
    assert bad_ct["tract_fips"] is None
    bad_geoid = cacfp_rows["001915300010"]
    assert bad_geoid["upstream_erratum_flag"] is True
    assert bad_geoid["county_fips"] is None
    assert bad_geoid["tract_fips"] is None
    ok_ia = cacfp_rows["191530001001"]
    assert ok_ia["upstream_erratum_flag"] is False
    assert ok_ia["county_fips"] == "19153"
    assert ok_ia["tract_fips"] == "19153000100"

    # P0 #2: Running on post-succession date 2026-06-24 transitions snapshot tables (retailers, CACFP) to ("fna", 625)
    # while NEVER retroactively rewriting historical pre-2026-06-24 SNAP monthly rows!
    out_post = tmp_path / "fns_post"
    fns_pipeline.build(
        snap_zip_path=snap_zip,
        retailers_jsonl_path=retailers_jsonl,
        cacfp_jsonl_path=cacfp_jsonl,
        observed_date=date(2026, 6, 24),
        cacfp_fiscal_year=2027,
        output_dir=out_post,
    )
    gen_post = out_post / "generation"
    for table_name in ("usda_fns_snap_retailers", "usda_fns_cacfp_sfsp_eligibility"):
        rows = pq.read_table(gen_post / f"{table_name}.parquet").to_pylist()
        assert rows and all((r["agency_slug"], r["fr_agency_id"]) == ("fna", 625) for r in rows)

    monthly_post = {
        (r["state_fips"], r["calendar_year"], r["calendar_month"]): r
        for r in pq.read_table(gen_post / "usda_fns_snap_state_monthly.parquet").to_pylist()
    }
    assert (monthly_post[("00", 2013, 10)]["agency_slug"], monthly_post[("00", 2013, 10)]["fr_agency_id"]) == ("fns", 200)
    assert (monthly_post[("00", 2014, 10)]["agency_slug"], monthly_post[("00", 2014, 10)]["fr_agency_id"]) == ("fns", 200)
    assert (monthly_post[("00", 2026, 7)]["agency_slug"], monthly_post[("00", 2026, 7)]["fr_agency_id"]) == ("fna", 625)
    assert monthly_post[("00", 2013, 10)]["observed_date"] == date(2026, 6, 24)

    # P2 #10: Chronological workbook precedence ensures FY26 beats FY99 on overlapping months (not alphabetical).
    overlap = fns_mod.transform_snap_state_monthly(
        [
            {
                "workbook_name": "FY26.xlsx",
                "jurisdiction": "US Summary",
                "record_kind": "national_monthly",
                "fiscal_year": 2026,
                "year": 2025,
                "month": 10,
                "benefit_cost": Decimal("7500000000.00"),
                "nap_block_grant": False,
            },
            {
                "workbook_name": "FY99.xls",
                "jurisdiction": "US Summary",
                "record_kind": "national_monthly",
                "fiscal_year": 2026,
                "year": 2025,
                "month": 10,
                "benefit_cost": Decimal("1000000000.00"),
                "nap_block_grant": False,
            },
        ],
        source_archive_sha256="c" * 64,
    )
    assert len(overlap) == 1
    assert overlap[0]["source_workbook_name"] == "FY26.xlsx"
    assert overlap[0]["benefits_cost_usd"] == Decimal("7500000000.00")

    # P0 #3 ambiguity guard: Baltimore County vs Baltimore City stay distinct and bare "Baltimore" stays unresolved.
    md_lookup = fns_mod.build_county_fips_lookup([
        ("MD", "Baltimore County", "24005"),
        ("MD", "Baltimore City", "24510"),
        ("IA", "Polk County", "19153"),
    ])
    md_retailers = fns_mod.transform_snap_retailers(
        [
            {"Record_ID": "m1", "Store_Name": "A", "State": "MD", "County": "Baltimore City", "Store_Type": "Grocery"},
            {"Record_ID": "m2", "Store_Name": "B", "State": "MD", "County": "Baltimore County", "Store_Type": "Grocery"},
            {"Record_ID": "m3", "Store_Name": "C", "State": "IA", "County": "Polk", "Store_Type": "Grocery"},
        ],
        source_sha256="d" * 64,
        observed_date=date(2026, 6, 23),
        county_fips_lookup=md_lookup,
    )
    by_id = {r["record_id"]: r["county_fips"] for r in md_retailers}
    assert by_id == {"m1": "24510", "m2": "24005", "m3": "19153"}

    # Planted negative control: corrupt swapped Cost / Per Household values fail closed!
    bad_swap_wb = _make_xlsx_bytes({
        "US Summary": [
            ["SNAP Participation and Costs", "", "", "", "", "2015-12-01"],
            ["Fiscal Year and Month", "Participation 1/", "", "Cost", "Cost Per", ""],
            ["", "Household", "Persons", "", "Household", "Person"],
            ["US Summary", None, None, None, None, None],
            ["Oct 2014", 22_500_000, 46_000_000, 262.22, 5_900_000_000.00, 128.26],
        ],
    })
    with pytest.raises(UsdaFnsError, match="Cost vs Cost-Per-Household"):
        fns_mod.build_usda_fns_nutrition(
            snap_workbook_sources=[(bad_swap_wb, "FY15_bad.xlsx", _sha256_bytes(bad_swap_wb))],
            output_dir=tmp_path / "bad_swap",
        )


# ---------------------------------------------------------------------------
# 6. Full 12-touchpoint enrollment & workflow naming invariants
# ---------------------------------------------------------------------------


def test_four_stage_a_usda_families_enrolled_cleanly():
    stage_a_families = {
        "usda-ers-context": set(ers_mod.SCHEMAS),
        "usda-rma-insurance": set(rma_mod.SCHEMAS),
        "usda-rd-housing": set(rd_mod.SCHEMAS),
        "usda-fns-nutrition": set(fns_mod.SCHEMAS),
    }
    all_tables = set().union(*stage_a_families.values())
    assert len(all_tables) == 20

    root = Path(__file__).resolve().parents[1]
    explorer = json.loads((root / "src/spicy_regs/explorer_sources.json").read_text(encoding="utf-8"))

    for family, expected_tables in stage_a_families.items():
        assert family in local_publication.LOCAL_FAMILIES
        assert set(local_publication._family_schemas(family) or {}) == expected_tables
        assert set(odcs_contracts.FAMILY_TABLES[family]) == expected_tables
        assert family in odcs_contracts.FAMILY_DOMAIN_ASSIGNMENTS
        assert family in explorer["families"]
        assert (root / ".github" / "workflows" / f"refresh-{family}.yml").is_file()
        assert not (root / ".github" / "workflows" / f"rollup-{family}.yml").exists()

    # P1 #6: Verify RD housing workflow has no dead schedule trigger and passes official provenance URLs.
    rd_wf = (root / ".github" / "workflows" / "refresh-usda-rd-housing.yml").read_text(encoding="utf-8")
    assert "schedule:" not in rd_wf
    assert "--active-url" in rd_wf and "--tenant-url" in rd_wf
    # P0 #3: Verify FNS workflow acquires raw ArcGIS features via iter_arcgis_features().
    fns_wf = (root / ".github" / "workflows" / "refresh-usda-fns-nutrition.yml").read_text(encoding="utf-8")
    assert "iter_arcgis_features" in fns_wf

    assert all_tables <= set(data_dictionary.TABLES)
    assert all_tables <= set(data_dictionary.MCP_QUERYABLE)
    assert all_tables <= set(mcp_server.TABLES)
    assert ddk_bridge.TABLE_LAYERS["usda_rma_county_year_summary"].layer == "extracted"
    assert ddk_bridge.TABLE_LAYERS["usda_rd_mfh_tenant_summary"].layer == "extracted"
    assert ddk_bridge.TABLE_LAYERS["usda_ers_county_typology_2025"].layer == "source"

    # Confirm all Stage-A USDA joins are registered and free of home paths.
    from spicy_regs.source_evidence import _LOCAL_PATH

    usda_joins = [j for j in table_joins.JOINS if j.child in all_tables]
    assert len(usda_joins) == 20
    for join in usda_joins:
        assert not _LOCAL_PATH.search(join.reason)


def test_usda_scope_warnings_reach_contract_and_bridge_readers():
    # Check the exported text, since column notes alone do not reach catalog readers.
    zip_gaps = ("PO Box", "General Delivery", "Indian Country", "frontier")
    census_limits = ("farm-payroll jobs", "never divide payroll", "WRP", "ACEP-WRE")
    warnings = {
        "usda_ers_ruca_2020_tracts": ("HRSA FORHP", "Medicare"),
        "usda_ers_ruca_2020_zips": zip_gaps,
        "usda_ers_far_2020_zips": zip_gaps,
        "usda_ers_snap_policy": ("Pre-2021 Historical Baseline Only", "202012"),
        "usda_ers_farm_income": ("ERS forecasts", "2025", "2026"),
        "usda_ers_sram_2025": ("Supplemental Nutrition Assistance Program", "Retailer Access Map"),
        "usda_fns_snap_retailers": ("storefronts", "redemption dollars", "2018(c)"),
        "usda_fns_snap_state_monthly": ("Food and Nutrition Administration", "2026-06-24"),
        "usda_rma_cause_of_loss_monthly": ("non-additive", "months", "perils"),
        "usda_coa_county_core": census_limits,
        "usda_coa_state_series": census_limits,
        "usda_coa_cd118_profiles": ("modeled estimates", "superseded", "AL, GA, LA, NC and NY"),
        "usda_coa_livestock_concentration": ("122.23(b)(4)", "poultry sales", "inventory"),
        "usaspending_awards": ("012", "loan face values", "repaid"),
    }
    contracts = odcs_contracts.DEFAULT_ODCS_DIR / "families"
    schemas = {
        schema["name"]: schema
        for family in {odcs_contracts.family_for_table(t) for t in warnings}
        for schema in json.loads((contracts / f"{family}.odcs.json").read_bytes())["schema"]
    }
    assert any(
        prop["name"] == "is_forecast" and prop["logicalType"] == "boolean"
        for prop in schemas["usda_ers_farm_income"]["properties"]
    )
    assert "is_forecast" in ddk_bridge._TABLE_SCOPE_GUIDANCE["usda_ers_farm_income"]["usage"]
    for table in ("usda_coa_county_core", "usda_coa_state_series"):
        assert "hired_labor_workers" in ddk_bridge._TABLE_SCOPE_GUIDANCE[table]["limitations"]
    for name, phrases in warnings.items():
        guidance = " ".join(str(v) for v in ddk_bridge._TABLE_SCOPE_GUIDANCE[name].values()).casefold()
        for phrase in phrases:
            assert phrase.casefold() in schemas[name]["description"].casefold(), (name, phrase)
            assert phrase.casefold() in guidance, (name, phrase)


def test_usda_families_pass_odcs_parity_local_pub_and_ddk_bridge_dry_run(tmp_path: Path):
    """End-to-end: build all five families, verify ODCS v3.2.0 Parquet parity, local pub dry-run, and DDK bridge dry-run."""
    from spicy_regs.sources import publication
    from tests.test_ddk_bridge import _LoopbackR2Server

    # 1. Build USDA families from realistic fixtures.
    ers_fixtures = _write_ers_fixtures(tmp_path / "ers_in")
    ers_dir = tmp_path / "ers_out"
    ers_art, ers_ev = ers_pipeline.build(
        county_typology_path=ers_fixtures["county_typology_path"],
        rucc_path=ers_fixtures["rucc_path"],
        uic_path=ers_fixtures["uic_path"],
        ruca_tracts_path=ers_fixtures["ruca_tracts_path"],
        ruca_zips_path=ers_fixtures["ruca_zips_path"],
        far_zips_path=ers_fixtures["far_zips_path"],
        poverty_area_path=ers_fixtures["poverty_area_path"],
        sram_path=ers_fixtures["sram_path"],
        snap_policy_path=ers_fixtures["snap_policy_path"],
        farm_income_path=ers_fixtures["farm_income_path"],
        output_dir=ers_dir,
    )

    sob24 = _sob_line(2024, "09", "CT", "110", "Capitol", "0041", "CORN", "Acres", "1200.00", "240000", "24000", "14400", "12000").encode("cp1252")
    col24 = _col_line(2024, "09", "CT", "110", "Capitol", "11", "Drought", "7", "JUL", "24000", "9600", "14400", "12000").encode("cp1252")
    sob_zip = tmp_path / "sobcov_2024.zip"
    col_zip = tmp_path / "colsom_2024.zip"
    sob_zip.write_bytes(_make_zip_bytes({"sobcov_2024.txt": sob24}))
    col_zip.write_bytes(_make_zip_bytes({"colsom_2024.txt": col24}))
    rma_dir = tmp_path / "rma_out"
    rma_art, rma_ev = rma_pipeline.build(sobcov_paths=(sob_zip,), colsom_paths=(col_zip,), output_dir=rma_dir)

    active_xlsx = tmp_path / "Active_Projects.xlsx"
    active_xlsx.write_bytes(_make_xlsx_bytes({
        "mfhd_active_projects": [
            ["Report_Date", "#Borrower_ID", "Project_ID", "Project_Mfis_Id_Key", "State_County_FIPS_Code", "Project_Name", "State_Abbreviation", "Management_Name", "Project_Size"],
            ["2026-12-31", 12345, "01", 10001, 19153.0, "Polk Manor", "IA", "POLK HOUSING AUTHORITY", 30],
        ]
    }))
    exit_xlsx = tmp_path / "Program_Exit.xlsx"
    exit_xlsx.write_bytes(_make_xlsx_bytes({
        "mfhd_property_nopii": [
            ["Report_Date", "#Borrower_ID", "Project_ID", "Project_Mfis_Id_Key", "State", "Estimated_Property_Exit_Year"],
            ["2026-12-31", 12345, "01", 10001, "IA", 2030],
        ]
    }))
    transfer_xlsx = tmp_path / "Transfer.xlsx"
    transfer_xlsx.write_bytes(_make_xlsx_bytes({
        "mfhd_active_projects_transfer_i": [
            ["Report_Date", "New_Borrower_ID", "Old_Borrower_ID", "New_Project_Mfis_Id_Key", "Old_Project_Mfis_Id_Key", "Date_Action_Effective"],
            ["2026-12-31", 67890, 12345, 10001, 10001, "2024-05-01"],
        ]
    }))
    tenant_xlsx = tmp_path / "Tenant.xlsx"
    tenant_xlsx.write_bytes(_make_xlsx_bytes({
        "mfhd_tenant_info_all_properties": [
            ["Report_Date", "#Borrower_ID", "Project_ID", "State_County_FIPS_Code", "Project_Mfis_Id_Key", "State_Abbreviation", "Household_Count", "Elderly_Count"],
            ["2026-12-31", 12345, "01", 19153.0, 10001, "IA", 30, 15],
        ]
    }))
    rd_dir = tmp_path / "rd_out"
    rd_art, rd_ev = rd_pipeline.build(
        active_projects_path=active_xlsx,
        program_exits_path=exit_xlsx,
        transfers_path=transfer_xlsx,
        tenant_summary_path=tenant_xlsx,
        output_dir=rd_dir,
    )

    fy15_wb = _make_xlsx_bytes({
        "US Summary": [
            ["SNAP Participation and Costs", "", "", "", "", "2026-07-01"],
            ["Fiscal Year and Month", "Participation 1/", "", "Cost", "Cost Per", ""],
            ["", "Household", "Persons", "", "Household", "Person"],
            ["US Summary", None, None, None, None, None],
            ["Oct 2025", 22_000_000, 42_000_000, 7_500_000_000.00, 340.91, 178.57],
        ],
    })
    snap_zip = tmp_path / "snap.zip"
    snap_zip.write_bytes(_make_zip_bytes({"FY26.xlsx": fy15_wb}))
    ret_jsonl = tmp_path / "ret.jsonl"
    ret_jsonl.write_text(json.dumps({"Record_ID": "r1", "Store_Name": "Co-op", "State": "IA", "County_FIPS": "19153", "Store_Type": "Supermarket"}) + "\n", encoding="utf-8")
    cacfp_jsonl = tmp_path / "cacfp.jsonl"
    cacfp_jsonl.write_text(json.dumps({"OBJECTID_1": 1, "STATEFP": "19", "COUNTYFP": "153", "GEOID": "191530001001", "GEOIDTRACT": "19153000100", "County": "Polk County", "State": "Iowa", "ELIGFY25": "Eligible", "BGPct18": 55.0}) + "\n", encoding="utf-8")
    fns_dir = tmp_path / "fns_out"
    fns_art, fns_ev = fns_pipeline.build(
        snap_zip_path=snap_zip,
        retailers_jsonl_path=ret_jsonl,
        cacfp_jsonl_path=cacfp_jsonl,
        observed_date=date(2026, 7, 1),
        output_dir=fns_dir,
    )

    mpi_path, afida_path = tmp_path / "mpi.csv", tmp_path / "holdings.csv"
    mpi_path.write_text("EstNumber,Company,FIPS Code,State,Zip,Activities\nM1,Blue River Foods LLC,19153,IA,50301,Meat Processing\n")
    afida_path.write_text("FIPS,Country Code,Number of Acres\n19153,124,150.5\n")
    inspection_dir = tmp_path / "inspection"
    inspection_art, inspection_ev = inspection_pipeline.build(
        fsis_path=mpi_path, afida_path=afida_path, output_dir=inspection_dir,
        fsis_url="https://www.fsis.usda.gov/sites/default/files/media_file/documents/MPI_Directory_by_Establishment_Number.csv",
        afida_url="https://www.fsa.usda.gov/documents/afida-yr2024-holdings-data", report_year=2024,
    )
    built = (
        ("usda-fsis-afida", inspection_dir / "generation", inspection_art, inspection_ev),
        ("usda-ers-context", ers_dir / "generation", ers_art, ers_ev),
        ("usda-rma-insurance", rma_dir / "generation", rma_art, rma_ev),
        ("usda-rd-housing", rd_dir / "generation", rd_art, rd_ev),
        ("usda-fns-nutrition", fns_dir / "generation", fns_art, fns_ev),
    )

    # 2. Verify ODCS v3.2.0 Arrow parity + publish-local-generation --dry-run --require-odcs-contract for every family.
    live_index = tmp_path / "publication.v2.json"
    live_index.write_text(json.dumps(publication.empty_index()), encoding="utf-8")

    pub_families: dict[str, dict] = {}
    with _LoopbackR2Server(require_explicit_ua=True) as srv:
        for family, gen_dir, art, ev_dir in built:
            loaded = odcs_contracts.load_enrolled_family_contract(family)
            assert loaded is not None
            contract, _ = loaded
            declared = odcs_contracts.contract_declared_schemas(contract)
            for table_name, expected_schema in declared.items():
                actual_schema = pq.read_schema(gen_dir / f"{table_name}.parquet")
                diffs = odcs_contracts.parquet_schema_diff(expected_schema, actual_schema, check_order=True)
                assert diffs == [], f"{family}.{table_name} ODCS schema drift: {diffs}"

            dry_out = tmp_path / f"local-dry-{family}"
            local_publication.main([
                "--generation", str(gen_dir),
                "--family", family,
                "--evidence", str(ev_dir),
                "--dry-run",
                "--scratch-raw",
                "--live-index", str(live_index),
                "--require-odcs-contract",
                "--output", str(dry_out),
            ])
            receipt = json.loads((dry_out / "dry-run.json").read_text(encoding="utf-8"))
            assert receipt["status"] == "dry_run_accepted"

            # Seed real generated files into loopback R2 for publish-ddk-bridge --dry-run.
            digest_hex = art.pin.artifact_digest.removeprefix("sha256:")
            prefix = f"generations/{family}/{digest_hex}"
            art_doc = {"artifactDigest": art.pin.artifact_digest, "spec": {"family": family}}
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
            pub_families[family] = {
                "prefix": prefix,
                "logicalId": art.pin.logical_id,
                "artifactDigest": art.pin.artifact_digest,
                "publishedAt": "2027-01-01T00:00:00Z",
                "tables": tables_entry,
            }

        pub_index = {
            "format": "spicy-regs-publication",
            "version": 2,
            "families": pub_families,
        }
        srv.seed("publication.v2.json", json.dumps(pub_index).encode(), content_type="application/json")

        # 3. Run publish-ddk-bridge --dry-run across all five USDA families.
        pytest.importorskip("ddk")
        bridge_out = tmp_path / "bridge-dry-run.json"
        rc = ddk_bridge.main([
            "--dry-run",
            "--families",
            ",".join(pub_families),
            "--public-base-url",
            srv.base_url,
            "--allow-insecure-http",
            "--output",
            str(bridge_out),
        ])
        assert rc == 0
        summary = json.loads(bridge_out.read_text(encoding="utf-8"))
        assert summary["status"] == "ok"
        # ERS has ten tables including RUCC and UIC. FSIS and AFIDA add two more.
        assert summary["tables"] == 22
        assert summary["schema_parity_passed"] == 22
        assert summary["schema_parity_total"] == 22
        assert summary["parquet_upload_count"] == 0
        assert set(summary["families"]) == {
            "usda-ers-context",
            "usda-fsis-afida",
            "usda-rma-insurance",
            "usda-rd-housing",
            "usda-fns-nutrition",
        }


def test_rma_large_ddk_layout_footer_guard_and_round4_3rule_columns(tmp_path: Path):
    """Large RMA tables coalesce >1,500 rows with write_page_index=False while county summary stays <=150KB, and footer guards fail closed."""
    from spicy_regs.transforms.usda_parquet import (
        DDK_LARGE_TABLE_MAX_BLOCK_BYTES,
        DDK_MAX_FOOTER_BYTES,
        _parquet_footer_bytes,
    )

    # 1. Corrupt / truncated Parquet footer length guard (Finding 9).
    tiny = tmp_path / "tiny.parquet"
    tiny.write_bytes(b"PAR1PAR1")
    with pytest.raises(ValueError, match="too small"):
        _parquet_footer_bytes(tiny)
    bad_len = tmp_path / "bad_len.parquet"
    bad_len.write_bytes(b"PAR1" + b"\xff\xff\xff\x7f" + b"PAR1")
    with pytest.raises(ValueError, match="invalid Parquet footer length"):
        _parquet_footer_bytes(bad_len)

    # 2. Build 1,600 SOB + COL rows across 2 counties plus Round-4 3-Rule edge cases.
    sob_lines = [
        _sob_line(2024, "19", "IA", "153", "Polk", f"{i:04d}", '"CORN, SWEET"', "Acres", "10.00", "1000", "0", "0", "0")
        for i in range(1, 1601)
    ]
    col_lines = [
        _col_line(2024, "19", "IA", "153", "Polk", "11", '"Other (Snow,Lightning,etc)"', "0", "UNK", "0", "0", "0", "0"),
        # Override year_of_loss=9999 and NULL cause_of_loss_desc on row 2
        _col_line(2024, "19", "IA", "153", "Polk", "99", "", "80", "UNK", "1000", "400", "600", "200"),
    ]
    p2 = col_lines[1].split("|")
    p2[15] = "9999"
    col_lines[1] = "|".join(p2)
    col_lines.extend(
        _col_line(2024, "19", "IA", "153", "Polk", f"{(i % 90) + 10:02d}", "Drought", "7", "JUL", "1000", "400", "600", "100")
        for i in range(1600)
    )

    sob_zip = tmp_path / "sobcov_2024.zip"
    col_zip = tmp_path / "colsom_2024.zip"
    sob_zip.write_bytes(_make_zip_bytes({"sobcov_2024.txt": "\n".join(sob_lines).encode("cp1252")}))
    col_zip.write_bytes(_make_zip_bytes({"colsom_2024.txt": "\n".join(col_lines).encode("cp1252")}))

    out_dir = tmp_path / "rma_large"
    rma_pipeline.build(sobcov_paths=(sob_zip,), colsom_paths=(col_zip,), output_dir=out_dir)
    gen = out_dir / "generation"

    for large_name in ("usda_rma_sob_county_crop.parquet", "usda_rma_cause_of_loss_monthly.parquet"):
        p = gen / large_name
        meta = pq.read_metadata(p)
        assert meta.num_row_groups == 1 and meta.num_rows >= 1600
        assert meta.row_group(0).column(0).has_column_index is False
        layout = verify_source_blocks_layout(
            p,
            "county_fips",
            max_block_bytes=DDK_LARGE_TABLE_MAX_BLOCK_BYTES,
            max_footer_bytes=DDK_MAX_FOOTER_BYTES,
        )
        assert layout["footer_bytes"] < 65_536
        with pytest.raises(ValueError, match="exceeds 1 B budget"):
            verify_source_blocks_layout(p, "county_fips", max_block_bytes=DDK_LARGE_TABLE_MAX_BLOCK_BYTES, max_footer_bytes=1)

    # Summary table keeps compact <=150KB sourceBlocks layout + page index intact.
    sum_path = gen / "usda_rma_county_year_summary.parquet"
    assert verify_source_blocks_layout(sum_path, "county_fips")["max_rg_bytes"] <= SPICYDASH_MAX_BLOCK_BYTES
    assert pq.read_metadata(sum_path).row_group(0).column(0).has_column_index is True

    # Round-4 3-Rule columns survive into published Parquet.
    sob0 = pq.read_table(gen / "usda_rma_sob_county_crop.parquet").to_pylist()[0]
    assert sob0["commodity_name"] == "CORN, SWEET"
    assert sob0["loss_ratio"] is None and sob0["loss_ratio_status"] == "zero_premium_undefined"

    col_rows = pq.read_table(gen / "usda_rma_cause_of_loss_monthly.parquet").to_pylist()
    s9999 = next(r for r in col_rows if r["loss_date_status"] == "sentinel_9999")
    assert s9999["year_of_loss"] is None and s9999["year_of_loss_raw"] == "9999"
    assert s9999["month_of_loss"] is None and s9999["month_of_loss_raw"] == "80"
    assert s9999["cause_of_loss_desc"] is None
    m0 = next(r for r in col_rows if r["loss_date_status"] == "missing_month_0")
    assert m0["cause_of_loss_desc"] == "Other (Snow,Lightning,etc)"
    assert m0["loss_ratio"] is None and m0["loss_ratio_status"] == "zero_premium_undefined"
