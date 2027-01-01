"""Privacy, provenance, grain, refresh and cross-catalog checks for the joint USDA release."""

from decimal import Decimal
from hashlib import sha256
from io import BytesIO
import json
from pathlib import Path
import re
from zipfile import ZipFile

import duckdb
import httpx
import openpyxl
import pyarrow.parquet as pq
import pytest
import yaml
from spicy_docs.sources import usda_fsis_afida as reader

from scripts import check_rollup_freshness
from spicy_regs import data_dictionary, ddk_bridge, local_publication, mcp_server, odcs_contracts, table_joins
from spicy_regs.identifiers import FSIS_EST_NUMBER_PATTERN
from spicy_regs.pipelines import usda_fsis_afida as pipeline
from spicy_regs.transforms import build_usda_fsis_afida as transform
from spicy_regs.transforms import usda_parquet

ROOT = Path(__file__).resolve().parents[1]
MPI = b"""Establishment Number,Establishment Name,State,Zip,FIPS Code,Activities,Size,DBAs,Phone,Street,Owner Type
P00017D+M17D,Blue River Foods LLC,AL,35005,1001,Meat Processing; Poultry Slaughter,Small,Jane Doe,202-555-0100,Home Road,Corporation
M2,Jane Doe,CT,06001,09001,Meat Slaughter,Large,Blue River Foods LLC,202-555-0100,Home Road,Individual
M3,Jane Doe Foods LLC,IA,50301,19153,Meat Processing,Jane Doe,Jane Doe,,,Sole-proprietorship
M123ERR,Jane Doe Meat Processing,MD,21201,,Jane Doe,,,,,
"""
AFIDA = b"""State,County,FIPS,Country Code,Number of Acres,Current Value,Owner Name 1/,Parcel Id,Owner Address
Alabama,Autauga,1001,124,100.3333,125.33,Jane Doe,SECRET,Home Road
Alabama,Autauga,1001,124,50.5,100.01,Jane Doe,SECRET,Home Road
Alabama,Autauga,1001,826,0.01,,Jane Doe,SECRET,Home Road
Alabama,Autauga,1001,826,2,50.55,Jane Doe,SECRET,Home Road
Connecticut,Capitol,9110,36,10,50.55,Jane Doe,SECRET,Home Road
"""
MPI_URL = "https://www.fsis.usda.gov/files/MPI_Directory_by_Establishment_Number.csv"
AFIDA_URL = "https://www.fsa.usda.gov/sites/default/files/2026-01/AFIDACurrentHoldingsYR2024.xlsx"


def _holdings_workbook():
    wb = openpyxl.Workbook()
    wb.active.append(["Agricultural land holdings"])
    for line in AFIDA.decode().splitlines():
        wb.active.append(line.split(","))
    data = BytesIO()
    wb.save(data)
    wb.close()
    return data.getvalue()


def test_discovery_latest_annual_file_hash_only_and_public_rows(tmp_path):
    workbook = _holdings_workbook()

    def serve(request):
        assert request.headers["user-agent"] == reader.USER_AGENT
        if str(request.url) == pipeline.MPI_INDEX:
            return httpx.Response(
                200,
                text=(
                    '<a href="/files/Inactive_MPI_Directory_by_Establishment_Number.csv">Inactive plants</a>'
                    f'<a href="{MPI_URL}">Directory CSV</a>'
                ),
            )
        if str(request.url) == pipeline.AFIDA_INDEX:
            return httpx.Response(
                200,
                text="".join(
                    f'<a href="/documents/afida-{y}">Detailed data for foreign holdings of U.S. agricultural land through December 31, {y}</a>'
                    for y in [2024, 2022, 2023]
                ),
            )
        if request.url.path == "/documents/afida-2024":
            return httpx.Response(200, text=f'<a href="{AFIDA_URL}">Download</a><iframe src="{AFIDA_URL}"></iframe>')
        return httpx.Response(200, content={MPI_URL: MPI, AFIDA_URL: workbook}[str(request.url)])

    with httpx.Client(transport=httpx.MockTransport(serve), headers={"User-Agent": reader.USER_AGENT}) as client:
        _, evidence = pipeline.refresh(client, tmp_path)
    journal = (evidence / "journal.jsonl").read_text()
    retained = [ev for ev in map(json.loads, journal.splitlines()) if ev["event"] == "retained-file"]
    assert len(retained) == 2 and all(
        ev["evidence_policy"] == "hash_only" and not ev["body_retained"] for ev in retained
    )
    originals = [
        json.loads(p.read_bytes())["receipt"] for p in (tmp_path / "central-raw/acquisitions").rglob("*") if p.is_file()
    ]
    assert {ev["source_url"] for ev in originals if ev["event"] == "retained-file"} == {MPI_URL, AFIDA_URL}
    public = {}
    for table, schema in transform.SCHEMAS.items():
        path = tmp_path / "generation" / f"{table}.parquet"
        stats = usda_parquet.verify_source_blocks_layout(path, schema.names[0])
        assert 0 < stats["max_rg_bytes"] <= 150_000
        rows = pq.read_table(path).to_pylist()
        raw = MPI if table == transform.FSIS_TABLE else workbook
        assert {r["source_sha256"] for r in rows} == {sha256(raw).hexdigest()}
        keys = [r[schema.names[0]] for r in rows]
        assert keys == sorted(set(keys))
        public[table] = dict(zip(keys, rows, strict=True))
    for private in ("Jane Doe", "Home Road", "202-555", "SECRET", "M123ERR"):
        assert private not in journal + str(public)
    fsis = public[transform.FSIS_TABLE]
    assert len(fsis) == 4
    valid = fsis["m17d+p17d"]
    assert valid["company"] == "Blue River Foods LLC"
    assert valid["is_meat_processing"] and valid["is_poultry_slaughter"]
    assert valid["county_fips_2022"] == "01001"
    assert fsis["m2"]["county_fips_2022"] is None
    assert fsis["m2"]["company"] is None and fsis["m3"]["company"] is None
    assert fsis["unparsed:00000004"]["fsis_est_number"] is None
    land = public[transform.AFIDA_TABLE]
    assert len(land) == 3
    group = land["01001:124"]
    assert group["filing_rows"] == 2 and group["report_year"] == 2024
    assert group["acres"] == pytest.approx(150.8333)
    assert group["value_usd"] == Decimal("225.34")
    assert land["01001:826"]["value_usd"] is None
    assert land["09110:036"]["county_fips_2020"] is None


def test_transform_distrusts_organization_hints_and_free_text():
    names = [
        "Jane Doe Meat Processing",
        "Jane Doe d-b-a Blue River Foods LLC",
        "Jane Doe d. b. a. Blue River Foods LLC",
        "Jane Doe - SoleProprietor - Blue River Foods LLC",
        "Jane Doe Trading As Blue River Foods LLC",
        "Jane Doe (President) Blue River Foods LLC",
        "Jane Doe",
        "Owner Blue River Foods LLC",
        "Blue River Foods DBA Jane Doe LLC",
        "Jane Doe Sole Proprietorship LLC",
        "Doe, Jane Meat LLC",
        "Jane Doe Family Trust LLC",
        "Blue River 202/555-0100 LLC",
        "Jane@example.org LLC",
        "Jane Doe (sole-proprietor) Foods LLC",
    ]
    records = [
        {
            "fsis_est_number": f"M{i}",
            "company": name,
            "company_entity_class": "organization",
            "dba": "Jane Doe",
            "activities": ["Jane Doe"],
            "size_class": "Jane Doe",
            "state_abbr": "Jane Doe",
            "street": "Jane Doe",
            "phone": "202/555-0100",
        }
        for i, name in enumerate(names, 1)
    ]
    records.append(
        {
            "company": "Jane Doe Foods LLC",
            "owner_type": "Sole proprietor",
            "company_entity_class": "organization",
            "fsis_est_number": "M42",
        }
    )
    rows = transform.transform_fsis(records, source_sha256="a" * 64)
    assert len(rows) == len(records)
    assert all(row["company"] is None for row in rows)
    assert "Jane" not in str(rows) and "202/555" not in str(rows)
    land = transform.transform_afida(
        [
            {
                "county_fips": "00123",
                "state_fips": "26",
                "report_year": 2024,
                "owner_entity_class": "organization",
                "owner_name": "Jane Doe",
                "owner_phone": "202/555-0100",
                "acres": Decimal("3.1"),
            }
        ],
        report_year=2024,
        source_sha256="b" * 64,
    )
    assert land[0]["county_fips"] == "26123"
    assert "Jane" not in str(land) and "202/555" not in str(land)


@pytest.mark.parametrize(
    "name",
    [
        "Jane Doe, M.D., LLC",
        "Doe, Jane, LLC",
        "Smith, John, Inc.",
        "Doe, Jane, P.L.L.C.",
        "Jane Doe a.k.a. Blue River COOPERATIVE",
        "Jane Doe C.O. Blue River COOP",
        "John Smith Company",
        *(
            f"Jane Doe {marker} Blue River LLC"
            for marker in (
                "C.O.", "a.k.a.", "a-k-a", "f.k.a.", "O_B_O", "F.B.O.", "T.A.", "d-b-a",
                "M.D.", "Ph.D.", "D.D.S.", "Et Al", "Esq.", "Mr.", "Mrs.", "Ms.", "Dr.", "Jr.", "Sr.",
                "Husband", "Wife", "Married", "Joint", "Revocable", "Living", "Heirs", "Decedent",
            )
        ),
    ],
)
def test_fsis_private_caption_overrides_legal_suffix(name, monkeypatch):
    data = f'EstNumber,Company\nM1,"{name}"\n'.encode()
    row, = transform.transform_fsis(transform._records(data), source_sha256="a" * 64)
    assert row["company"] is None

    # Independently exercise the publication filter even if a reader accepts the entire caption.
    monkeypatch.setattr(reader, "classify_and_redact_food_or_land_entity", lambda value: (value, "organization"))
    rec = {"fsis_est_number": "M1", "company": name, "company_entity_class": "organization"}
    assert transform.transform_fsis([rec], source_sha256="a" * 64)[0]["company"] is None


@pytest.mark.parametrize(
    ("column", "hint"),
    [
        ("Owner Type", "Husband and Wife"),
        ("Owner Type", "Married Couple"),
        ("Owner Type", "Joint Tenants"),
        ("OwnerType", "Husband and Wife"),
        ("owner_type", "Family"),
        ("business_type", "Family partnership"),
        ("entity_type", "Individual"),
        ("ownership_type", "Joint tenants"),
        ("legal_structure", "Revocable Trust"),
        ("owner_entity_type", "Married couple"),
        ("company_type", "Sole Proprietor"),
    ],
)
def test_fsis_private_owner_hint_overrides_other_organization_fields(column, hint):
    name = "Blue River Foods LLC"
    data = f"EstNumber,Company,{column},Entity Type\nM1,{name},{hint},Corporation\n".encode()
    record, = transform._records(data)
    assert record["company"] is None
    assert hint not in str(record)
    # Direct callers can also supply an already classified record.
    direct = {"fsis_est_number": "M1", "company": name, "company_entity_class": "organization", column: hint}
    assert transform.transform_fsis([direct], source_sha256="a" * 64)[0]["company"] is None


@pytest.mark.parametrize(
    "name",
    ["BLUE RIVER FOODS P.L.L.C.", "Blue River Foods Cooperative", "Blue River Foods Coop", "Blue River Foods, Inc."],
)
def test_fsis_unambiguous_corporate_names_survive(name):
    data = f'EstNumber,Company\nM1,"{name}"\n'.encode()
    row, = transform.transform_fsis(transform._records(data), source_sha256="a" * 64)
    assert row["company"] == name


@pytest.mark.parametrize("missing", ["N/A", "-", "--", "na", "none", "null", ".", " n/A ", ""])
def test_missing_county_is_optional_only_for_fsis(missing):
    mpi = f"EstNumber,Company,State,FIPS Code\nM1,Blue River Foods LLC,IA,{missing}\n".encode()
    row, = transform.transform_fsis(transform._records(mpi), source_sha256="a" * 64)
    assert row["county_fips"] is row["county_fips_2022"] is None
    land = f"State,FIPS,Acres\nIA,{missing},4\n".encode()
    with pytest.raises(ValueError, match="Missing AFIDA county"):
        transform.transform_afida(transform._records(land, report_year=2024), source_sha256="b" * 64, report_year=2024)


def test_non_placeholder_fips_cannot_be_salvaged_as_digits():
    mpi = b"EstNumber,Company,FIPS Code\nM1,Blue River Foods LLC,IA19153\n"
    with pytest.raises(ValueError, match="Invalid county FIPS"):
        list(transform._records(mpi))


def test_afida_zero_country_codes_use_the_missing_country_group():
    data = b"FIPS,Country Code,Acres\n01001,0,1\n01001,000,2\n01001,0.0,3\n01003,4,1\n01005,999,3\n"
    rows = transform.transform_afida(transform._records(data, report_year=2024), source_sha256="b" * 64, report_year=2024)
    by_key = {row["holding_key"]: row for row in rows}
    assert set(by_key) == {"01001:all", "01003:004", "01005:999"}
    assert by_key["01001:all"]["investor_country_code"] is None
    assert by_key["01001:all"]["filing_rows"] == 3
    assert by_key["01001:all"]["acres"] == 6


def test_legacy_directory_checks_owner_hints_and_zip_before_normalization():
    data = """EstNumber,Company,Entity Type,Owner Type,Zip,Activities
M1,Jane Doe Foods LLC,Company,Sole Proprietor,Jane Doe 555-1212,Voluntary Slaughter - Meat
M2,Jane Doe Foods LLC,Corporation,SoleProp,35005-1234,Voluntary Processing - Poultry
M3,Peña Foods LLC,LLC,,00646,Voluntary Slaughter - Poultry; Voluntary Processing - Meat
""".encode("cp1252")
    a, b, c = transform.transform_fsis(transform._records(data), source_sha256="a" * 64)
    assert a["company"] is b["company"] is a["zip5"] is None
    assert b["zip5"] == "35005" and c["zip5"] == "00646"
    assert c["company"] == "Peña Foods LLC"
    assert a["is_meat_slaughter"] and not a["is_poultry_slaughter"]
    assert b["is_poultry_processing"] and not b["is_meat_processing"]
    assert c["is_poultry_slaughter"] and c["is_meat_processing"]


def test_duplicate_grants_must_agree():
    item = {"fsis_est_number": "M2", "zip5": "35005"}
    assert len(transform.transform_fsis([item, item], source_sha256="a" * 64)) == 1
    with pytest.raises(ValueError, match="Conflicting duplicate"):
        transform.transform_fsis([item, dict(item, zip5="00646")], source_sha256="a" * 64)


def test_refspec_reader_contract_and_duckdb_re2_agree():
    (wheel,) = (ROOT / "vendor").glob("refspec-*.whl")
    with ZipFile(wheel) as z:
        spec = json.loads(z.read("refspec/resources/spicyentities/definitions/fsis-est-number.json"))
    mapping, _ = odcs_contracts.resolve_refspec_mapping(transform.FSIS_TABLE, "fsis_est_number", {})
    assert mapping is not None
    pattern = spec["logicalTypeOptions"]["pattern"]
    assert mapping.refspec_urn is None
    assert mapping.pattern == pattern == FSIS_EST_NUMBER_PATTERN == reader.FSIS_EST_NUMBER_RE.pattern
    valid = spec["examples"] + ["M1234AB", "G1+V2"]
    with duckdb.connect() as db:
        for value in valid + ["99", "m7", "P00", "M1ERR", "P1234567", "M1+2", "M2+", "M123\n"]:
            assert bool(re.fullmatch(pattern, value)) == (value in valid)
            row = db.execute("SELECT regexp_full_match(?, ?)", [value, pattern]).fetchone()
            assert row is not None and row[0] == (value in valid)


@pytest.mark.parametrize(
    "bad",
    [
        b"<html>Access denied</html>",
        b"FIPS,Acres\n19999,3",
        b"FIPS,Acres\n19153,NaN",
        b"FIPS,Acres\n19153,1e400",
        b"FIPS,Acres,Current Value\n19153,4,Infinity",
        b"FIPS,Acres,Report Year\n19153,2,2025",
        b"FIPS,Acres,State\n19153,3,TX",
        b"FIPS,Acres,Country Code\n19153,4,124\n19153,4,",
        b"FIPS,Acres,Country Code\n19153,4,124\n19153,4,000",
        b"FIPS,Acres,Country Code\n19153,4,Jane Doe",
        b"FIPS,Acres\n",
    ],
)
def test_invalid_land_cannot_replace_either_file(tmp_path, bad):
    prior = tmp_path / f"{transform.FSIS_TABLE}.parquet"
    prior.write_bytes(b"verified")
    with pytest.raises(ValueError):
        transform.build_usda_fsis_afida(
            fsis_source=(MPI, "a" * 64), afida_source=(bad, "b" * 64), report_year=2024, output_dir=tmp_path
        )
    assert prior.read_bytes() == b"verified"


def test_second_layout_failure_keeps_both_previous_tables(tmp_path, monkeypatch):
    for table in transform.SCHEMAS:
        (tmp_path / f"{table}.parquet").write_bytes(b"verified")
    original = usda_parquet.verify_source_blocks_layout

    def verify(path, *args, **kwargs):
        if path.stem == transform.AFIDA_TABLE:
            raise ValueError("oversized group")
        return original(path, *args, **kwargs)

    monkeypatch.setattr(usda_parquet, "verify_source_blocks_layout", verify)
    with pytest.raises(ValueError, match="oversized group"):
        transform.build_usda_fsis_afida(
            fsis_source=(MPI, "a" * 64), afida_source=(AFIDA, "b" * 64), report_year=2024, output_dir=tmp_path
        )
    assert all((tmp_path / f"{t}.parquet").read_bytes() == b"verified" for t in transform.SCHEMAS)


def test_reject_off_host_redirect_before_fetch_and_oversized_body():
    seen = []

    def serve(request):
        seen.append(str(request.url))
        return httpx.Response(302, headers={"location": "https://example.org/file"})

    with httpx.Client(transport=httpx.MockTransport(serve)) as client, pytest.raises(ValueError):
        pipeline._fetch(client, MPI_URL, reader.official_fsis_url, 10)
    assert seen == [MPI_URL]
    with httpx.Client(transport=httpx.MockTransport(lambda r: httpx.Response(200, content=b"x" * 11))) as client:
        with pytest.raises(ValueError, match="limit"):
            pipeline._fetch(client, MPI_URL, reader.official_fsis_url, 10)


def test_enrollment_and_context_only_joins():
    family = transform.FAMILY
    tables = set(transform.SCHEMAS)
    family_schemas = local_publication._family_schemas(family)
    assert family_schemas is not None
    assert set(family_schemas) == tables == set(odcs_contracts.FAMILY_TABLES[family])
    assert family in local_publication.LOCAL_FAMILIES and family in check_rollup_freshness.FAMILY_CADENCE
    explorer = json.loads((ROOT / "src/spicy_regs/explorer_sources.json").read_text())
    assert family in explorer["families"] and tables <= explorer["tables"].keys()
    assert tables <= set(mcp_server.TABLES) & set(data_dictionary.MCP_QUERYABLE) & set(data_dictionary.TABLES)
    assert all(ddk_bridge.TABLE_LAYERS[table].layer == "extracted" for table in tables)
    workflow = ROOT / ".github/workflows" / f"refresh-{family}.yml"
    config = yaml.load(workflow.read_text(), Loader=yaml.BaseLoader)
    assert set(config["on"]) == {"workflow_dispatch"}
    steps = {step["name"]: step.get("run", "") for step in config["jobs"]["run"]["steps"]}
    build = steps["Resolve current USDA files and build both tables"]
    assert build.index('export TMPDIR="$RUNNER_TEMP"') < build.index("python -m spicy_regs.pipelines.usda_fsis_afida")
    assert "--expect-prior" in steps["Dry run, then publish"]
    assert not workflow.with_name(f"rollup-{family}.yml").exists()
    edges = {(j.child, j.parent): j for j in table_joins.JOINS if j.child in tables}
    assert edges[transform.AFIDA_TABLE, "usda_coa_county_core"].child_columns == ("county_fips_2020",)
    assert edges[transform.FSIS_TABLE, "census_acs_county_observations"].child_columns == ("county_fips_2022",)
    for parent in ("epa_tri_facilities", "usaspending_awards"):
        assert "3116" in edges[transform.FSIS_TABLE, parent].reason


def test_afida_redirect_and_annual_vintage_guard(tmp_path):
    def serve(request):
        if str(request.url) == AFIDA_URL:
            return httpx.Response(200, content=AFIDA)
        return httpx.Response(302, headers={"location": AFIDA_URL})

    with httpx.Client(transport=httpx.MockTransport(serve)) as client:
        assert pipeline._holdings(client, pipeline.AFIDA_INDEX, 2024) == (AFIDA_URL, AFIDA)
        with pytest.raises(ValueError, match="release date"):
            pipeline._holdings(client, pipeline.AFIDA_INDEX, 2026)
    with pytest.raises(ValueError, match="release date"):
        pipeline.build(
            fsis_path=tmp_path / "mpi.csv",
            afida_path=tmp_path / "afida.xlsx",
            fsis_url=MPI_URL,
            afida_url=AFIDA_URL,
            report_year=2026,
            output_dir=tmp_path,
        )
