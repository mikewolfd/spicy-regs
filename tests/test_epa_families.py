"""Exercise EPA observations through Parquet, ODCS, cross-family links and a local DDK dry run."""

from __future__ import annotations

from hashlib import sha256
import json
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from spicy_docs.sources import _epa
from spicy_docs.sources.source_catalog import epa_readers
from spicy_regs import ddk_bridge, epa_catalog, local_publication, odcs_contracts
from spicy_regs.schemas.epa import SCHEMAS
from spicy_regs.sources import publication
from spicy_regs.transforms import build_epa
from tests.test_ddk_bridge import _LoopbackR2Server, _seed_pilot_subset_bucket

# Synthetic values under publisher column names. Keep all three program links
# for a single number so an unqualified program join changes the answer.
_RAW = {
    "epa_frs_crosswalk": (
        "REGISTRY_ID,PGM_SYS_ACRNM,PGM_SYS_ID,PRIMARY_NAME\n"
        "110000350174,CAMDBS,3,Private\n110000350174,E-GGRT,1000001,Private\n"
        "110000350174,NPDES,NC0001234,Private\n110000350174,TRIS,77536DXNLL2401S,Private\n"
        "110000350175,CAMDBS,3,Private\n110000350175,CAMDBS,3,Private\n"
    ),
    "epa_echo_facilities": (
        "ICIS_FACILITY_INTEREST_ID,NPDES_ID,FACILITY_UIN,COUNTY_CODE,STATE_CODE\n"
        "1,NC0001234,110000350174,NC061,NC\n4,NC0001234,,AL001,NC\n2,CAG010001,,CA013,CA\n3,CAG010001,,CA015,CA\n"
    ),
    "epa_echo_cafo_permits": "EXTERNAL_PERMIT_NMBR,COMPONENT_TYPE_CODE\nNC0001234,CAF\nCAG010001,CAF\nNC9999999,BIO\n",
    "epa_echo_cases": "ACTIVITY_ID,CASE_NUMBER,FISCAL_YEAR,ACTIVITY_TYPE_CODE,CASE_NAME\n4,02-1990-0398,1990,AFR,Private\n",
    "epa_sems_sites": "EPA_ID,NPL_STATUS_CODE,SITE_FEATURE_NAME,HRS_SCORE,CONTAMINANT,ACTIVE\nNHD980520225,F,1,42.0,Lead,Y\n",
    "epa_sdwis_systems": "PWSID,SUBMISSIONYEARQUARTER,PWS_TYPE_CODE,IS_WHOLESALER_IND\nNC0000123,2026Q3,CWS,Y\n",
    "epa_sdwis_violations": (
        "PWSID,SUBMISSIONYEARQUARTER,VIOLATION_ID,ENFORCEMENT_ID,VIOLATION_CATEGORY_CODE,IS_HEALTH_BASED_IND\n"
        "NC0000123,2026Q3,1,1,MON,N\nNC0000123,2026Q3,1,2,MON,N\n"
    ),
    "epa_ucmr5_results": (
        "PWSID,FacilityID,CollectionDate,SampleID,Contaminant,MRL,Units,AnalyticalResultsSign,AnalyticalResultValue\n"
        "010106001,00006,9/27/2023,S1,PFOS,0.004,µg/L,<,\nNC0000123,1,9/27/2023,S2,PFOS,0.004,µg/L,=,0.005\n"
    ),
    "epa_rfs_generation": "FUEL_CODE,RIN_YEAR,Production Month,RIN_QUANTITY,BATCH_VOLUME\n5,2010,7,1542139,1076782\n",
    "epa_rfs_origins": "RIN_YEAR,Fuel Code,DOMESTIC,IMPORTER,Foreign Generation,Total RINs\n2010,4,304545142,18731306,0,323276448\n",
    "epa_rfs_retirement": "RIN_YEAR,FUEL_CD,RETIRE_REASON_CD,RIN_QUANTITY\n2010,4,10,76007\n",
    "epa_rfs_sre": "Compliance Year,Petitions,Grants,Denials,Remands\n2022,4,2,1,1\n",
    "epa_fifra_ppls": "EPAREGNO,PRODUCT_STATUS\n67702-6,Active\n67702-6-11204,Active\n",
    "epa_fifra_blt": "limitation_id,pula_id,code,product_registration_number,county_fips\n7,2,100,67702-6,37061\n8,2,101,67702-6,\n",
    "epa_tsca_cdr": "CHEMICAL ID,EPA-TSCA PROGRAM ID,2023 PV\n50-00-0,CBI,CBI\n",
    "epa_ghgrp_facilities": (
        "facility_id,year,subpart_name,subpart_type,co2e_emission,ghg_quantity,gas_code\n"
        "1000001,2023,C,E,25,1,CH4\n1000001,2024,C,E,28,1,CH4\n"
    ),
    "epa_campd_emissions": "Facility ID,Year,CO2 Mass (short tons),SO2 Mass (lbs),NOx Mass (lbs)\n3,2023,999,4,5\n",
    "epa_aqs_design_values": (
        "AQSID,DVYearText,parameter_code,standard_description,design_value,dv_validity_ind,edt_id,units_of_measure\n"
        "060932001,2025,88101,PM25 Annual 2024,7.7,Y,5,Micrograms/cubic meter (LC)\n"
    ),
}


def sources(root: Path, family: str):
    paths = {}
    for table in epa_catalog.SOURCES[family]:
        path = root / f"{table}.csv"
        path.write_text(_RAW[table], encoding="utf-8")
        paths[table] = [path]
    return paths


@pytest.fixture(scope="module")
def built(tmp_path_factory):
    root = tmp_path_factory.mktemp("epa")
    paths = {}
    for family in epa_catalog.FAMILIES:
        paths.update(build_epa.build_tables(family, sources(root, family), root / "public"))
    return paths


def test_all_catalog_columns_and_program_namespaces():
    assert epa_readers().keys() == _RAW.keys()
    assert set(epa_catalog.TABLES) == SCHEMAS.keys()
    for family, tables in epa_catalog.FAMILIES.items():
        assert family in local_publication.LOCAL_FAMILIES
        assert local_publication._family_schemas(family) == {t: SCHEMAS[t] for t in tables}
    for name, schema in SCHEMAS.items():
        for col in set(schema.names) & epa_catalog.SCHEMES.keys():
            mapping, _ = odcs_contracts.resolve_refspec_mapping(name, col, {})
            scheme = epa_catalog.SCHEMES[col]
            assert mapping is not None
            assert mapping.refspec_urn is None and mapping.pattern == _epa.PATTERNS[scheme]
            assert mapping.ddk_concept == f"urn:ddk:environment:concept:{scheme}"


def test_reader_grammars_follow_refspec_when_available():
    keys = pytest.importorskip("refspec.spicyentities")
    assert set(epa_catalog.SCHEMES.values()) == set(_epa.PATTERNS)
    for scheme, pattern in _epa.PATTERNS.items():
        assert scheme in keys.NON_MERGE_KEY_SYSTEMS
        assert keys.load_definition(scheme)["logicalTypeOptions"]["pattern"] == pattern


def test_contracts_on_actual_sorted_files(built):
    for family, names in epa_catalog.FAMILIES.items():
        enrolled = odcs_contracts.load_enrolled_family_contract(family)
        assert enrolled is not None
        contract, _ = enrolled
        schemas = odcs_contracts.contract_declared_schemas(contract)
        for name in names:
            path = built[f"{name}.parquet"]
            layout = build_epa.verify_source_blocks_layout(path, "row_key")
            assert layout["rows"] > 0 and layout["max_rg_bytes"] <= 150000
            table = pq.read_table(path)
            assert table.schema == schemas[name]
            assert "Private" not in str(table.to_pylist())
            keys = table["row_key"].to_pylist()
            assert keys == sorted({key.lower() for key in keys})


def test_mcp_reads_censored_values_and_one_to_many_joins(built, monkeypatch):
    from spicy_regs import data_dictionary, mcp_server

    tables = set(epa_catalog.TABLES)
    assert tables <= data_dictionary.MCP_QUERYABLE
    assert tables <= set(mcp_server.TABLES)
    monkeypatch.setattr(mcp_server, "DATA_DIR", built["epa_frs.parquet"].parent)
    with mcp_server._build_connection() as db:
        assert tables <= {name for (name,) in db.execute("SHOW TABLES").fetchall()}

        def rows(sql):
            return db.execute(sql).fetchall()

        assert rows(
            "SELECT registry_id, registry_count FROM epa_campd_emissions c JOIN epa_frs f "
            "ON c.pgm_sys_acronym=f.pgm_sys_acronym AND c.orispl=f.pgm_sys_id"
        ) == [(None, 2)]
        assert rows(
            "SELECT ch4_mt, co2e_mt, gwp_vintage, registry_id FROM epa_ghgrp_facilities g JOIN epa_frs f "
            "ON g.pgm_sys_acronym=f.pgm_sys_acronym AND g.ghgrp_id=f.pgm_sys_id ORDER BY reporting_year"
        ) == [(1, 25, "AR4", "110000350174"), (1, 28, "AR5", "110000350174")]
        assert rows("SELECT county_code_raw FROM epa_echo_cafo_permits WHERE npdes_id='NC0001234'") == [("NC061",)]
        assert rows("SELECT npdes_id,county_fips_2020 FROM epa_echo_cafo_permits ORDER BY npdes_id") == [
            ("CAG010001", None),
            ("NC0001234", "37061"),
        ]
        assert rows("SELECT state_pwsid,result_ppt,below_mrl_not_zero FROM epa_ucmr5_results ORDER BY pwsid") == [
            (None, None, True),
            ("NC0000123", 5.0, False),
        ]
        assert rows("SELECT count(*), count(DISTINCT violation_id) FROM epa_sdwis_violations") == [(2, 1)]
        assert rows("SELECT base_epa_reg_no,primary_observed,distributor_count FROM epa_fifra_products") == [
            ("67702-6", True, 1)
        ]
        assert rows("SELECT state_fips, metric_code FROM epa_rfs_sre") == [("00", "cropland_total_acres")]
        assert rows("SELECT county_fips_2020 FROM epa_fifra_blt ORDER BY limitation_id") == [("37061",), (None,)]
        assert rows("SELECT production_volume_raw,production_volume_lb,cbi_sentinel FROM epa_tsca_cdr") == [
            ("CBI", None, True)
        ]


def test_duplicate_across_batches_fails_before_replacement(tmp_path):
    family = "epa-echo-water"
    paths = sources(tmp_path, family)
    path = paths["epa_echo_cases"][0]
    path.write_text(
        "ACTIVITY_ID,CASE_NUMBER,ACTIVITY_TYPE_CODE\n"
        + "".join(f"{i:05d},C{i},AFR\n" for i in range(1024))
        + "01023,conflict,AFR\n"
    )
    target = tmp_path / "epa_frs.parquet"
    target.write_bytes(b"previous")
    with pytest.raises(ValueError, match="Conflicting duplicate"):
        build_epa.build_tables(family, paths, tmp_path)
    assert target.read_bytes() == b"previous" and not (tmp_path / "epa_echo_cases.parquet").exists()


def test_layout_failure_cannot_replace_existing_generation(tmp_path, monkeypatch):
    def reject(*args, **kwargs):
        raise ValueError("bad layout")

    monkeypatch.setattr(build_epa, "verify_source_blocks_layout", reject)
    family = "epa-sdwis-pfas"
    path = tmp_path / "epa_sdwis_systems.parquet"
    path.write_bytes(b"keep")
    with pytest.raises(ValueError, match="bad layout"):
        build_epa.build_tables(family, sources(tmp_path, family), tmp_path)
    assert path.read_bytes() == b"keep"


@pytest.mark.parametrize(
    ("table", "column", "bad"),
    [
        ("epa_frs_crosswalk", "pgm_sys_id", "202.555.0171"),
        ("epa_frs_crosswalk", "pgm_sys_id", "TEL 2025550171"),
        ("epa_frs_crosswalk", "pgm_sys_id", "202 / 555 / 0171"),
        ("epa_frs_crosswalk", "pgm_sys_id", "(202)-555-0171"),
        ("epa_frs_crosswalk", "email", "private@example.org"),
        ("epa_sdwis_violations", "submission_quarter", ""),
        ("epa_tsca_cdr", "production_volume_lb", 0),
        ("epa_ucmr5_results", "result_ppt", 0),
        ("epa_ghgrp_facilities", "ch4_mt", float("inf")),
        ("epa_fifra_ppls", "base_epa_reg_no", "23-4"),
    ],
)
def test_transform_rechecks_source_invariants(table, column, bad):
    row = next(epa_readers()[table](_RAW[table].encode()))
    with pytest.raises(ValueError):
        build_epa._prepare(table, {**row, column: bad}, "a" * 64)


def seed_epa(server, built):
    # Use real EPA transform output, replacing the helper's synthetic table members.
    raw = _seed_pilot_subset_bucket(server, families=tuple(epa_catalog.FAMILIES))["pub_bytes"]
    doc = json.loads(raw)
    for family in doc["families"].values():
        for filename, member in family["tables"].items():
            data = built[filename].read_bytes()
            server.seed(f"{family['prefix']}/{filename}", data)
            member.update(
                byteSize=len(data),
                rows=pq.read_metadata(built[filename]).num_rows,
                sha256="sha256:" + sha256(data).hexdigest(),
            )
    server.seed(publication.INDEX_V2_KEY, json.dumps(doc).encode(), content_type="application/json")


def test_local_epa_bridge_reads_transformed_members_without_upload(built, tmp_path):
    pytest.importorskip("ddk")
    receipt = tmp_path / "bridge.json"
    with _LoopbackR2Server() as server:
        seed_epa(server, built)
        assert (
            ddk_bridge.main(
                [
                    "--dry-run",
                    "--families",
                    ",".join(epa_catalog.FAMILIES),
                    "--public-base-url",
                    server.base_url,
                    "--allow-insecure-http",
                    "--verify-member-bytes",
                    "--output",
                    str(receipt),
                ]
            )
            == 0
        )
        assert not server.put_log
    assert json.loads(receipt.read_text())["parquet_upload_count"] == 0
