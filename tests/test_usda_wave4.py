"""End-to-end checks of retained program releases, local publication and the bridge."""

from decimal import Decimal
from hashlib import sha256
import json
from pathlib import Path

import pyarrow.parquet as pq
import pytest
import yaml

from spicy_regs import data_dictionary, ddk_bridge, local_publication, mcp_server, odcs_contracts
from spicy_regs.pipelines import usda_wave4 as pipeline
from spicy_regs.schemas.usda_wave4 import SCHEMAS
from spicy_regs.sources import publication
from spicy_regs.transforms import usda_parquet
from spicy_regs.transforms.build_usda_wave4 import CAP, PAYMENTS, public_rows, write_table
from spicy_regs.usda_wave4_tables import FAMILY_TABLES, TABLES
from tests.test_ddk_bridge import _LoopbackR2Server

ROOT = Path(__file__).resolve().parents[1]


def _parts():
    pay = "State Code,County Code,Program Year,Program Code,Category Code,Transaction Amount,Customer Number,Name\n"
    return {
        "usda_fsa_payments": pay + "".join(f"1,1,2024,PLC,01,99.99,{i},NEVER_PUBLIC\n" for i in range(1, 12)),
        "usda_fsa_arc_plc": "Year,Fips,Crop,Program,Base Acres\n2024,01001,Corn,PLC,30",
        "usda_fsa_578": "Year,Fips,Crop,Planted,Prevent Plant,RMA Commodity Code\n2024,01001,Corn,120,20,0041",
        "usda_fsa_crp": "Year,Fips,CRP Acres,Cropland Acres,Expiration Year,Expiring Acres\n2024,01001,30,100,2028,3\n2024,01001,30,100,2029,2",
        "usda_cbo_farm_baseline": "Program,Baseline Date,Fiscal Year,Outlays USD\n"
        + "".join(
            f"{program},2026-02-01,{year},120\n"
            for program in ("Commodity", "FCIP", "Conservation", "SNAP")
            for year in range(2027, 2037)
        ),
        "usda_ams_lmr": json.dumps(
            {
                "reportSection": "Summary",
                "results": [
                    {
                        "report_date": "12/28/2026",
                        "slug_id": "2477",
                        "report_title": "Market (LM_CT150)",
                        "previous_week_head_count": "123",
                    }
                ],
            }
        ),
        "usda_ams_market_news": json.dumps(
            {
                "results": [
                    {
                        "slug_id": "1352",
                        "slug_name": "MN_SU103",
                        "report_name": "Auction Report",
                        "report_date": "05/29/2019",
                        "commodity": "Cattle",
                        "low_price": "109.10",
                        "high_price": "127",
                    }
                ]
            }
        ),
        "usda_ams_cr4": "year,species,market,cr4_pct\n2024,steers_heifers,slaughter_head,81.2",
        "usda_ers_meat_spreads": "Year,Period,Period_Number,Data_Item,Value,Units\n2025,Annual,17,Choice beef price spread,90,Cents/lb",
        "usda_nrcs_practices": "Fiscal Year,County FIPS,Conservation Program,Funding Source,Practice Code,Quantity,Unit,Contracts\n2024,01001,EQIP,IRA Climate-Smart,366,2,Number,2",
        "usda_nrcs_backlog": "FY,State FIPS,County FIPS,Program,Applications,Funded Applications,Unfunded Applications\n2024,09,,EQIP,100,30,(D)",
        "usda_fas_esr": "commodity_code,country_code,market_year,week_ending,unit,net_sales,weekly_exports,outstanding_sales\n104,1,2025,2025-11-06,MT,-10,3,70",
        "usda_fas_gats": "year,month,partner_code,trade_flow,classification,commodity_code,unit,quantity,trade_value_usd\n2025,12,CH,import,BICO,Bulk,MT,--,10000",
        "usda_fas_psd": "Commodity_Code,Commodity_Description,Country_Code,Country_Name,Market_Year,Calendar_Year,Month,Attribute_ID,Attribute_Description,Unit_ID,Unit_Description,Value\n0577400,Almonds,AF,Afghanistan,2010,2018,10,176,Ending Stocks,21,(MT),100",
        "usda_rd_community_facilities": "aln,award_id,transaction_id,fiscal_year,instrument,county_fips,facility_type,ccn,loan_face_value_usd,status\n10.766,A,B,2024,direct loan,01001,hospital,010012,50000,repaid",
        "usda_rus_electric_awards": "APP_ID,LOI_ID,Status,ObligAmt\nABC,33,Obligated,400",
        "usda_rus_service_areas": "borrower_id,eia_utility_id,county_fips,geo_vintage\nTX12,10,01001,2020",
        "usda_rd_reconnect_pfsa": "program,status,pfsa_id,overlap_area_m2,tract_geoid,geo_vintage\nReConnect,Approved,42,1.5,01001020100,2020",
    }


def _sources(family, root):
    hosts = {
        "usda-fsa-programs": "www.fsa.usda.gov",
        "usda-ams-markets": "www.ams.usda.gov",
        "usda-nrcs-conservation": "www.nrcs.usda.gov",
        "usda-fas-trade": "apps.fas.usda.gov",
        "usda-rd-infrastructure": "www.rd.usda.gov",
    }
    files = []
    for table in FAMILY_TABLES[family]:
        if table == CAP:
            continue
        path = root / (table + ".csv")
        data = _parts()[table].encode()
        path.write_bytes(data)
        host = "www.cbo.gov" if table.startswith("usda_cbo") else hosts[family]
        files.append(
            {
                "table": table,
                "name": path.name,
                "url": f"https://{host}/{path.name}",
                "sha256": sha256(data).hexdigest(),
            }
        )
    source = root / "manifest.json"
    source.write_text(json.dumps({"family": family, "files": files}))
    return pipeline.read_manifest(source, family)


def test_all_public_surfaces_agree():
    assert set(SCHEMAS) == set(TABLES)
    assert set(TABLES) <= set(mcp_server.TABLES) & set(data_dictionary.MCP_QUERYABLE)
    for family, names in FAMILY_TABLES.items():
        family_schemas = local_publication._family_schemas(family)
        assert family_schemas is not None
        assert set(names) == set(family_schemas)
        assert set(names) == set(odcs_contracts.FAMILY_TABLES[family])
        path = ROOT / ".github" / "workflows" / f"refresh-usda-wave4-{family[5:]}.yml"
        workflow = yaml.safe_load(path.read_text())
        assert workflow["jobs"]["refresh"]["with"]["family"] == family
        assert "schedule:" in path.read_text()
    assert "schedule:" not in (path.parent / "refresh-usda-wave4-backfill.yml").read_text()


@pytest.mark.parametrize("family", sorted(FAMILY_TABLES))
def test_build_publish_and_bridge_without_network(tmp_path, family):
    sources = _sources(family, tmp_path)
    out = tmp_path / "build"
    art, journal = pipeline.build(family=family, sources=sources, output_dir=out)
    loaded = odcs_contracts.load_enrolled_family_contract(family)
    assert loaded is not None
    contract, _ = loaded
    declared = odcs_contracts.contract_declared_schemas(contract)
    assert set(declared) == set(FAMILY_TABLES[family])
    generation = out / "generation"
    index = tmp_path / "empty.json"
    index.write_text(json.dumps(publication.empty_index()))
    local_publication.main(
        [
            "--generation",
            str(generation),
            "--family",
            family,
            "--evidence",
            str(journal),
            "--dry-run",
            "--scratch-raw",
            "--live-index",
            str(index),
            "--require-odcs-contract",
            "--output",
            str(tmp_path / "dry"),
        ]
    )
    assert json.loads((tmp_path / "dry/dry-run.json").read_text())["status"] == "dry_run_accepted"
    with _LoopbackR2Server(require_explicit_ua=True) as srv:
        prefix = f"generations/{family}/{art.pin.artifact_digest.removeprefix('sha256:')}"
        tables = {}
        for name, schema in declared.items():
            file = generation / f"{name}.parquet"
            meta = usda_parquet.verify_source_blocks_layout(file, "record_key")
            assert 0 < meta["max_rg_bytes"] <= 150_000
            actual = pq.read_schema(file)
            assert not odcs_contracts.parquet_schema_diff(schema, actual, check_order=True)
            if name == CAP:
                assert meta["rows"] == 1 and pq.read_table(file)["at_or_above_25_pct"][0].as_py()
            if name == "usda_cbo_farm_baseline":
                observations = pq.read_table(file).to_pylist()
                assert {(r["program"], r["fiscal_year"]) for r in observations} == {
                    (program, year)
                    for program in ("Commodity", "FCIP", "Conservation", "SNAP")
                    for year in range(2027, 2037)
                }
            if name == PAYMENTS:
                assert "NEVER_PUBLIC" not in str(pq.read_table(file).to_pylist())
                assert not any(b"NEVER_PUBLIC" in p.read_bytes() for p in journal.rglob("*") if p.is_file())
            data = file.read_bytes()
            srv.seed(f"{prefix}/{file.name}", data)
            tables[file.name] = {
                "byteSize": len(data),
                "rows": meta["rows"],
                "columns": [[f.name, str(f.type)] for f in actual],
                "sha256": "sha256:" + sha256(data).hexdigest(),
            }
        family_doc = {
            "prefix": prefix,
            "logicalId": art.pin.logical_id,
            "artifactDigest": art.pin.artifact_digest,
            "publishedAt": "2027-01-01T00:00:00Z",
            "tables": tables,
        }
        srv.seed(
            f"{prefix}/artifact.json",
            json.dumps({"artifactDigest": art.pin.artifact_digest, "spec": {"family": family}}).encode(),
            content_type="application/json",
        )
        srv.seed(
            "publication.v2.json",
            json.dumps({"format": "spicy-regs-publication", "version": 2, "families": {family: family_doc}}).encode(),
            content_type="application/json",
        )
        pytest.importorskip("ddk")
        result = tmp_path / "bridge.json"
        assert (
            ddk_bridge.main(
                [
                    "--dry-run",
                    "--families",
                    family,
                    "--public-base-url",
                    srv.base_url,
                    "--allow-insecure-http",
                    "--output",
                    str(result),
                ]
            )
            == 0
        )
        summary = json.loads(result.read_text())
        assert summary["schema_parity_passed"] == summary["schema_parity_total"] == len(declared)
        assert summary["parquet_upload_count"] == 0


def test_guard_private_release_and_pins(tmp_path):
    family = "usda-fsa-programs"
    parts = _sources(family, tmp_path)
    repeated = {**parts, PAYMENTS: [*parts[PAYMENTS], *parts[PAYMENTS]]}
    with pytest.raises(ValueError, match="Repeated input"):
        pipeline.build(family=family, sources=repeated, output_dir=tmp_path / "out")
    parts[PAYMENTS][0].path.write_text("input drift")
    with pytest.raises(ValueError, match="digest"):
        pipeline.build(family=family, sources=parts, output_dir=tmp_path / "out")
    with pytest.raises(ValueError, match="all and only"):
        pipeline.build(family=family, sources={}, output_dir=tmp_path / "out")
    assert not (tmp_path / "out/generation").exists()


def test_payment_release_protects_connected_margins_across_input_parts(tmp_path):
    family = "usda-fsa-programs"
    parts = _sources(family, tmp_path)
    inputs = []
    for i, groups in enumerate((
        [("19001", "LIP", 2), ("19153", "PLC", 15)],
        [("19153", "LIP", 11), ("19113", "LIP", 12), ("19113", "PLC", 13), ("01001", "PLC", 11)],
    )):
        path = tmp_path / f"payments-{i}.csv"
        data = "Fips,Program Year,Program Code,Category Code,Transaction Amount,Customer Number,Name\n"
        for county, program, count in groups:
            data += "".join(f"{county},2024,{program},01,2,{n},NEVER_PUBLIC\n" for n in range(1, count + 1))
        path.write_bytes(data.encode())
        inputs.append(pipeline.Input(path, f"https://www.fsa.usda.gov/{path.name}", sha256(data.encode()).hexdigest(), {}))
    out = tmp_path / "out"
    pipeline.build(family=family, sources={**parts, PAYMENTS: inputs}, output_dir=out)
    path = out / "generation" / f"{PAYMENTS}.parquet"
    (row,) = pq.read_table(path).to_pylist()
    assert (row["county_fips"], row["recipient_count"], row["payment_usd"]) == ("01001", 11, Decimal("22"))
    assert set(row) == set(SCHEMAS[PAYMENTS].names)
    assert "NEVER_PUBLIC" not in str(row) and b"NEVER_PUBLIC" not in path.read_bytes()


@pytest.mark.parametrize("category", ["REFUND", "ADJUSTMENT"])
def test_signed_fsa_payments_keep_their_sign_through_publication(tmp_path, category):
    from spicy_docs.sources import usda_fsa

    header = "Fips,Program Year,Program Code,Category Code,Transaction Amount,Customer Number\n"
    data = (header + "".join(f"01001,2025,CRP,{category},-1.23,{i}\n" for i in range(1, 12))).encode()
    digest = sha256(data).hexdigest()
    (cell,) = usda_fsa.iter_fsa_payments(data)
    (row,) = public_rows(PAYMENTS, [cell], digest)
    assert row["payment_category"] == category
    assert row["recipient_count"] == 11
    assert row["payment_usd"] == Decimal("-13.53")
    path = write_table(PAYMENTS, [cell], digest, tmp_path)
    assert pq.read_table(path).to_pylist() == [row]


def test_double_check_payment_and_verify_before_replacement(tmp_path, monkeypatch):
    row = {
        "state_fips": "01",
        "county_fips": "01001",
        "program_year": 2025,
        "payment_category": "01",
        "fsa_program_code": "CRP",
        "recipient_count": 11,
        "payment_usd": Decimal("12.34"),
        "name": "NEVER_PUBLIC",
    }
    digest = "a" * 64
    (clean,) = public_rows(PAYMENTS, [row], digest)
    assert "NEVER_PUBLIC" not in str(clean)
    for county in ("09001", "09015", "09110", "09190"):
        (valid,) = public_rows(PAYMENTS, [row | {"state_fips": "09", "county_fips": county}], digest)
        assert valid["county_fips"] == county
    for bad in [
        {"recipient_count": -1},
        {"recipient_count": 10},
        {"recipient_count": True},
        {"payment_category": "NEVER_PUBLIC"},
        {"state_fips": "02"},
        {"state_fips": "09", "county_fips": "09002"},
        {"county_fips": "01999"},
        {"payment_category": "TOTAL"},
        {"payment_usd": Decimal("-1000000000000000000.00")},
        {"payment_usd": Decimal("1000000000000000000.00")},
        {"payment_usd": Decimal("0.001")},
        {"payment_usd": Decimal("NaN")},
        {"fsa_program_code": "UNREVIEWED"},
    ]:
        with pytest.raises(ValueError):
            list(public_rows(PAYMENTS, [row | bad], digest))
    file = write_table(PAYMENTS, [row, row], digest, tmp_path)
    assert pq.read_metadata(file).num_rows == 1
    original = file.read_bytes()
    with pytest.raises(ValueError, match="conflicting"):
        write_table(PAYMENTS, [row, row | {"recipient_count": 12}], digest, tmp_path)

    def fail(*args, **kwargs):
        raise ValueError("layout check")

    monkeypatch.setattr(usda_parquet, "verify_source_blocks_layout", fail)
    with pytest.raises(ValueError, match="layout check"):
        write_table(PAYMENTS, [row], digest, tmp_path)
    assert file.read_bytes() == original


def test_insured_to_planted_avoids_fanout_and_retains_missing_denominators():
    import duckdb

    with duckdb.connect() as con:
        con.execute("""
            CREATE TABLE usda_fsa_578 AS FROM (VALUES
                ('01001', 2024, '0041', 30, 5), ('01001', 2024, '0041', 70, 20),
                ('01001', 2024, NULL, 200, 0),
                ('01003', 2024, '0041', 0, 70),
                ('01005', 2024, '0041', 90, 0), ('01005', 2024, '0041', NULL, 0),
                ('01007', 2024, '0041', 1, 0)
            ) t(county_fips, program_year, rma_commodity_code, planted_acres, prevented_acres);
            CREATE TABLE usda_rma_sob_county_crop AS FROM (VALUES
                ('01001', '01', 'Acres', 70, false), ('01001', '02', 'Acres', 40, false),
                ('01001', '31', 'Acres', 50, false), ('01001', '01', 'Trees', 5, false),
                ('01001', '01', 'Acres', 99, true), ('01003', '02', 'Acres', 1, false),
                ('01005', '03', 'Acres', 10, false)
            ) t(county_fips, insurance_plan_code, quantity_type, insured_acres, is_residual_all_other_county)
            SELECT *, '0041' AS commodity_code, 2024 AS commodity_year, true AS is_settled_crop_year
        """)
        rows = con.execute((ROOT / "docs/usda-insured-planted.sql").read_text()).fetchall()
        assert rows[0][4:] == (110, 100, 1.1, True)
        assert [r[4:] for r in rows[1:]] == [(1, 0, None, None), (10, None, None, None), (None, 1, None, None)]


def test_replay_from_private_bucket_does_not_stage_recipient_files_with_generation(tmp_path, monkeypatch):
    import io
    from types import SimpleNamespace

    import boto3

    family = "usda-fsa-programs"
    _sources(family, tmp_path)
    objects = {p.name: p.read_bytes() for p in tmp_path.iterdir()}
    requested = []
    private_paths = []

    def get_object(*, Bucket, Key):
        assert Bucket == "restricted" and Key.startswith(f"usda-wave4/{family}/reviewed/")
        name = Key.rsplit("/", 1)[1]
        requested.append(name)
        data = objects[name]
        return {"Body": io.BytesIO(data), "ContentLength": len(data)}

    original_build = pipeline.build

    def observed_build(**kwargs):
        private_paths.append(kwargs["sources"][PAYMENTS][0].path)
        return original_build(**kwargs)

    monkeypatch.setattr(pipeline, "build", observed_build)
    monkeypatch.setattr(boto3, "client", lambda *a, **kw: SimpleNamespace(get_object=get_object))
    for key in ("R2_RAW_BUCKET", "R2_ENDPOINT", "R2_ACCESS_KEY_ID", "R2_SECRET_ACCESS_KEY"):
        monkeypatch.setenv(key, "restricted")
    out = tmp_path / "build"
    args = ["--family", family, "--private-release", "reviewed", "--output-dir", str(out)]
    pipeline.main(args)
    assert set(requested) == set(objects)
    assert private_paths and not private_paths[0].exists()
    assert not any(b"NEVER_PUBLIC" in path.read_bytes() for path in out.rglob("*") if path.is_file())
    with pytest.raises(ValueError, match="Invalid release"):
        pipeline.main([*args[:3], "../latest", *args[4:]])
    objects[PAYMENTS + ".csv"] += b"truncated"
    with pytest.raises(ValueError, match="digest"):
        pipeline.main([*args[:-1], str(tmp_path / "failed")])
    assert not (tmp_path / "failed/generation").exists()


def test_refspec_concepts_and_patterns_match_when_worktrees_are_available():
    # RefSpec is a separate package and not a runtime requirement in this fork.
    se = pytest.importorskip("refspec.spicyentities")
    schemes = set()
    for concept, pattern in odcs_contracts._USDA_CODES.values():
        scheme = "usda-" + concept.rsplit(":", 1)[1]
        schemes.add(scheme)
        definition = se.load_definition(scheme)
        props = {p["property"]: p["value"] for p in definition["customProperties"]}
        assert definition["logicalTypeOptions"]["pattern"] == pattern
        assert odcs_contracts._CONCEPT_DESCRIPTIONS[concept] == definition["description"]
        assert props["concept"] == concept and props["multiplicity"] == "multiple"
    assert schemes == se.USDA_NON_MERGE_KEY_SYSTEMS


def test_backfill_uses_complete_panels_and_scheduled_rehearsals_cannot_publish():
    root = ROOT / ".github/workflows"
    plan = yaml.safe_load((root / "refresh-usda-wave4-backfill.yml").read_text())["jobs"]
    assert plan["insurance"]["with"]["years"].split() == [str(y) for y in range(1989, 2027)]
    assert plan["census"]["with"]["quickstats_specs"].split() == [f"qs.census{y}.txt.gz" for y in range(2002, 2023, 5)]
    for job in plan.values():
        called = yaml.safe_load((ROOT / job["uses"]).read_text())
        assert set(job["with"]) == set(called[True]["workflow_call"]["inputs"])
    for name in ("wave4", "rma-insurance"):
        flow = yaml.safe_load((root / f"refresh-usda-{name}.yml").read_text())
        job = next(iter(flow["jobs"].values()))
        assert "github.event_name != 'workflow_dispatch'" in job["env"]["SKIP_UPLOAD"]


def test_crosswalk_is_pinned_and_cannot_match_another_crop_use_or_year(tmp_path):
    from dataclasses import replace

    from spicy_docs.sources import usda_fsa

    table = "usda_fsa_578"
    path = tmp_path / "acreage.csv"
    path.write_bytes(
        b"Fips,Year,Crop,Intended Use,Planted\n01001,2024,Corn,Grain,30\n"
        b"01001,2024,Corn,Silage,12\n01001,2023,Corn,Grain,50\n"
    )
    item = pipeline.Input(path, "https://www.fsa.usda.gov/acreage.csv", sha256(path.read_bytes()).hexdigest(), {})
    entry = {
        "program_year": 2024,
        "crop": "Corn",
        "crop_type": None,
        "intended_use": "Grain",
        "irrigation": None,
        "rma_commodity_code": "0041",
    }
    mapped = replace(item, options={"commodity_crosswalk": [entry]})
    assert pipeline._digest([mapped]) != pipeline._digest([item])
    rows = list(pipeline._read(usda_fsa, table, [mapped]))
    assert [row["rma_commodity_code"] for row in rows] == ["0041", None, None]
    duplicate = replace(item, options={"commodity_crosswalk": [entry, entry]})
    with pytest.raises(ValueError, match="Ambiguous"):
        list(pipeline._read(usda_fsa, table, [duplicate]))
