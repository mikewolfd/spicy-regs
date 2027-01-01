"""Exercise the public surfaces from private inputs, including planted worker data."""

import hashlib
import json

import pyarrow.parquet as pq
import pytest

from spicy_regs import ddk_bridge, local_publication, odcs_contracts
from spicy_regs.dol_tables import FAMILY_TABLES, TABLES
from spicy_regs.pipelines import dol
from spicy_regs.sources import publication
from spicy_regs.transforms import build_dol
from spicy_regs.transforms.usda_parquet import verify_source_blocks_layout

_CASES = {
    "h2a": "H-300-25060-000007",
    "h2b": "H-400-25060-000007",
    "lca": "I-200-25060-000007",
    "perm": "A-18043-42507",
}
_INPUTS = {
    "dol_osha_inspections": (
        "activity_nr,estab_name,reporting_id,naics_code,site_state\n11,Acme LLC,0000001,311611,CA\n",
        {},
    ),
    "dol_osha_violations": (
        "activity_nr,citation_id,initial_penalty,current_penalty,contest_date,abate_complete\n"
        "11,01001,1200,500,2023-05-01,Y\n",
        {},
    ),
    "dol_osha_sir": (
        "id,eventdate,state,hospitalized,amputation,narrative,nr_in_estab\n17,2025-01-01,CA,1,1,Private Worker,7\n",
        {},
    ),
    "dol_osha_ita_300a": (
        "id,year_of_filing,state,annual_average_employees,total_deaths,total_dafw_cases,total_djtr_cases,"
        "total_other_cases,establishment_name\n42,2024,IA,9,1,0,0,0,Acme LLC\n",
        {},
    ),
    "dol_osha_ita_cases": (
        "id,year_of_filing,state,incident_outcome,size,new_nar_what_happened\n123,2023,PA,2,22,Private Worker\n",
        {},
    ),
    "dol_whd_enforcement": (
        "case_id,ee_violtd_cnt,bw_atp_amt,findings_end_date,naic_cd,legal_name,flsa_cl_minor_cnt,flsa_ee_atp_cnt\n"
        "111,12,3400.00,2026-08-01,311611,Acme LLC,3,99\n",
        {"as_of": "2027-01-01"},
    ),
    "dol_whd_debarments": (
        "program,registry_status,name,state,uei,phone\nh2a,debarred,Acme LLC,CA,ABCD1234EFGH,\n"
        "mspa,registered,Private Worker,CA,ABCD1234EFGH,2025551234\n",
        {},
    ),
    **{
        "dol_oflc_" + program: (
            "case_number,case_status,employer_name,nbr_workers_certified,worksite_state,worksite_county,visa_class,preparer_phone\n"
            f"{case},Certified,Acme LLC,200,CA,Fresno,H-1B,2025551234\n",
            {"program": program, "fiscal_year": 2026},
        )
        for program, case in _CASES.items()
    },
    "dol_oflc_worksites": (
        "case_number,worksite_state,worksite_county,nbr_workers_certified\n"
        + "".join(
            f"{_CASES['h2a']},CA,{county},200\n"
            for county in ("Imperial", "Tulare", "Kern", "Kings", "Yolo", "Yuba", "Monterey", "Sonoma")
        ),
        {"program": "h2a", "fiscal_year": 2026},
    ),
    "dol_olms_persuaders": ("file_number,report_id,form,employer_name,amount\nE-01234,11,LM-10,Acme LLC,123\n", {}),
    "dol_olms_union_financials": (
        "RPT_ID|F_NUM|FORM_TYPE|UNION_NAME|TTL_RECEIPTS|MEMBERS\n45|1234|LM-2|SEIU|1200|21\n",
        {},
    ),
    "nlrb_case_members": (
        "case_number,lead_case_number,case_stage,charging_party,employer_name\n"
        "01-CA-123456,,filed,Private Worker,Acme LLC\n01-CB-123457,01-CA-123456,settled,Private Worker,Acme LLC\n",
        {},
    ),
    "nlrb_elections": (
        "case_number,unit_id,tally_date,tally_type,votes_against,votes_for\n01-RC-222222,A,2024-03-20,Initial,20,40\n",
        {},
    ),
    "nlrb_gc_memos": ("memo_number,memo_date,memo_status\nGC 25-05,2025-02-14,active\n", {}),
}


def digest(data):
    return "sha256:" + hashlib.sha256(data).hexdigest()


def recipe(root, family):
    root.mkdir()
    inputs = []
    for name in FAMILY_TABLES[family]:
        if name not in _INPUTS:
            continue
        body, options = _INPUTS[name]
        path = root / f"private-{name}.csv"
        path.write_text(body)
        agency = "nlrb" if name.startswith("nlrb_") else "dol"
        inputs.append(
            dict(
                table=name,
                file=path.name,
                source_url=f"https://www.{agency}.gov/{name}.csv",
                sha256=digest(path.read_bytes()),
                options=options,
            )
        )
    manifest = root / "manifest.json"
    manifest.write_text(json.dumps(dict(family=family, inputs=inputs)))
    return manifest


@pytest.fixture(scope="module")
def builds(tmp_path_factory):
    root = tmp_path_factory.mktemp("labor")
    results = {}
    for family in FAMILY_TABLES:
        out = root / family
        manifest = recipe(root / ("raw-" + family), family)
        art, evidence = dol.build(family=family, manifest=manifest, output_dir=out)
        results[family] = (art, evidence, out / "generation")
    return results


@pytest.mark.parametrize("family", FAMILY_TABLES)
def test_every_table_and_receipt(tmp_path, family):
    out = tmp_path / "build"
    manifest = recipe(tmp_path / "raw", family)
    _, evidence = dol.build(family=family, manifest=manifest, output_dir=out)
    journal = (evidence / "journal.jsonl").read_text()
    assert "Private Worker" not in journal and "private-dol_" not in journal
    events = [json.loads(line) for line in journal.splitlines()]
    receipts = [e for e in events if e["event"] == "retained-file"]
    assert len(receipts) == 1 + len(json.loads(manifest.read_text())["inputs"])
    assert all(e["evidence_policy"] == "hash_only" and not e["body_retained"] for e in receipts)
    contract, _ = odcs_contracts.load_enrolled_family_contract(family)
    declared = odcs_contracts.contract_declared_schemas(contract)
    assert set(declared) == set(FAMILY_TABLES[family])
    for name, schema in declared.items():
        path = out / "generation" / f"{name}.parquet"
        assert not odcs_contracts.parquet_schema_diff(schema, pq.read_schema(path), check_order=True)
        assert verify_source_blocks_layout(path, "row_key")["rows"] > 0
        data = pq.read_table(path).to_pylist()
        assert "Private Worker" not in repr(data) and "2025551234" not in repr(data)
        keys = [r["row_key"] for r in data]
        assert keys == sorted(set(keys)) and all(key and key == key.lower() for key in keys)


def test_conservation_and_scope_after_publication(builds):
    rows = {
        name: pq.read_table(root / (name + ".parquet")).to_pylist()
        for family, (_, _, root) in builds.items()
        for name in FAMILY_TABLES[family]
    }
    assert sum(r["nbr_workers_certified"] for r in rows["dol_oflc_h2a"]) == 200
    assert rows["dol_oflc_h2a"][0]["worksite_count_per_case"] == len(rows["dol_oflc_worksites"]) == 8
    assert all(
        r["allocation_basis"] == "presence_only" and "nbr_workers_certified" not in r
        for r in rows["dol_oflc_worksites"]
    )
    assert len(rows["nlrb_case_members"]) == 2
    [lead] = rows["nlrb_cases"]
    assert lead["member_count"] == 2 and lead["case_stage"] == "filed"
    assert len([r for r in rows["dol_osha_state_plans"] if r["federal_sir_covered"] is False]) == 22
    [violation] = rows["dol_osha_violations"]
    assert (violation["initial_penalty"], violation["current_penalty"]) == (1200, 500)
    [incident] = rows["dol_osha_sir"]
    assert incident["suppressed"] and incident["hospitalized"] is None and not incident["federal_sir_covered"]
    [summary] = rows["dol_osha_ita_300a"]
    assert summary["suppressed"] and summary["establishment_name"] is None and summary["source_row"] is None
    [case] = rows["dol_whd_enforcement"]
    assert (case["ee_violtd_cnt"], case["recent_18m_lag_caution"], case["back_wages_agreed_to_pay"]) == (12, True, 3400)
    [person] = [r for r in rows["dol_whd_debarments"] if r["program"] == "mspa"]
    assert person["source_row"] is person["employer_name"] is person["uei"] is None


def test_generation_and_ddk_roundtrip(builds, tmp_path, monkeypatch):
    monkeypatch.delenv("SPICYGOV_RAW_ROOT", raising=False)
    from tests.test_ddk_bridge import _LoopbackR2Server

    index = publication.empty_index()
    live_index = tmp_path / "publication.v2.json"
    live_index.write_text(json.dumps(index))
    with _LoopbackR2Server() as srv:
        for family, (art, evidence, root) in builds.items():
            dry = tmp_path / family
            local_publication.main(
                [
                    "--generation",
                    str(root),
                    "--family",
                    family,
                    "--evidence",
                    str(evidence),
                    "--dry-run",
                    "--scratch-raw",
                    "--live-index",
                    str(live_index),
                    "--require-odcs-contract",
                    "--output",
                    str(dry),
                ]
            )
            assert json.loads((dry / "dry-run.json").read_text())["status"] == "dry_run_accepted"
            prefix = f"generations/{family}/{art.pin.artifact_digest.removeprefix('sha256:')}"
            srv.seed(f"{prefix}/artifact.json", (root / "artifact.json").read_bytes(), content_type="application/json")
            tables = {}
            for name in FAMILY_TABLES[family]:
                file = root / f"{name}.parquet"
                raw = file.read_bytes()
                srv.seed(f"{prefix}/{file.name}", raw)
                tables[file.name] = {
                    "byteSize": len(raw),
                    "rows": pq.read_metadata(file).num_rows,
                    "columns": [[f.name, str(f.type)] for f in pq.read_schema(file)],
                    "sha256": digest(raw),
                }
            index["families"][family] = {
                "prefix": prefix,
                "logicalId": art.pin.logical_id,
                "artifactDigest": art.pin.artifact_digest,
                "publishedAt": "2027-01-01T00:00:00Z",
                "tables": tables,
            }
        srv.seed("publication.v2.json", json.dumps(index).encode(), content_type="application/json")
        report = tmp_path / "bridge.json"
        assert (
            ddk_bridge.main(
                [
                    "--dry-run",
                    "--families",
                    ",".join(builds),
                    "--public-base-url",
                    srv.base_url,
                    "--allow-insecure-http",
                    "--output",
                    str(report),
                ]
            )
            == 0
        )
        result = json.loads(report.read_text())
        assert result["status"] == "ok" and result["parquet_upload_count"] == 0
        assert result["tables"] == result["schema_parity_passed"] == result["schema_parity_total"] == len(TABLES)
        assert set(result["families"]) == set(builds) and not srv.put_log


@pytest.mark.parametrize("bad", ["path", "secret", "sha", "family", "unobserved", "partial", "bypass", "symlink"])
def test_manifest_fails_before_generation(tmp_path, bad):
    family = "dol-whd-enforcement"
    manifest = recipe(tmp_path / "inputs", family)
    doc = json.loads(manifest.read_text())
    item = next(i for i in doc["inputs"] if i["table"] == "dol_whd_enforcement")
    if bad == "path":
        item["file"] = "../raw.csv"
    elif bad == "secret":
        item["source_url"] += "?key=Private"
    elif bad == "sha":
        item["sha256"] = digest(b"x")
    elif bad == "family":
        item["source_url"] = "https://www.nlrb.gov/wrong.csv"
    elif bad == "unobserved":
        item["options"].clear()
    elif bad == "partial":
        doc["inputs"].remove(item)
    elif bad == "bypass":
        item["options"]["max_bytes"] = 2**50
    else:
        p = manifest.parent / item["file"]
        p.symlink_to(p.rename(tmp_path / "outside.csv"))
    manifest.write_text(json.dumps(doc))
    out = tmp_path / "build"
    with pytest.raises(ValueError) as exc:
        dol.build(family=family, manifest=manifest, output_dir=out)
    assert "Private" not in str(exc.value) and not (out / "generation").exists()


def test_transform_defense_in_depth():
    fake = dict(
        case_number="01-CA-123456",
        case_stage="filed",
        employer_name="Private Worker",
        charging_party="Private Worker",
        union_name="Private Worker",
        pii_checked=True,
        source_sha256=digest(b"raw"),
        source_row=1,
        row_key="Private Worker",
    )
    public = build_dol.public_row("nlrb_case_members", fake)
    assert "Private" not in repr(public) and public["row_key"] == "01-ca-123456"
    assert build_dol.public_row("nlrb_case_members", fake | {"case_stage": "guilty"})["case_stage"] == "unknown"


def test_multiple_groups_dedup_and_pre_replace_verification(tmp_path, monkeypatch):
    family = "dol-whd-enforcement"
    name = "dol_whd_enforcement"
    recipe_file = recipe(tmp_path / "raw", family)
    doc = json.loads(recipe_file.read_text())
    entry = next(i for i in doc["inputs"] if i["table"] == name)
    p = recipe_file.parent / entry["file"]
    header, row = p.read_text().splitlines()
    rows = [row.replace("111,", f"{n},") for n in range(15000, 9999, -1)]
    p.write_text("\n".join([header, *rows, rows[905]]))
    entry["sha256"] = digest(p.read_bytes())
    recipe_file.write_text(json.dumps(doc))
    out = tmp_path / "build"
    dol.build(family=family, manifest=recipe_file, output_dir=out)
    out = out / "generation"
    layout = verify_source_blocks_layout(out / f"{name}.parquet", "row_key")
    assert layout["rows"] == 5001 and layout["row_groups"] > 1 and layout["max_rg_bytes"] <= 150_000
    previous = {p: p.read_bytes() for p in out.glob("*.parquet")}

    def incoming():
        for path in previous:
            for record in pq.read_table(path).to_pylist():
                if path.stem == "dol_whd_debarments" and record["source_row"] is None:
                    continue
                yield path.stem, record

    def conflict():
        yield from incoming()
        yield name, next(r for t, r in incoming() if t == name) | {"ee_violtd_cnt": 8000}

    with pytest.raises(ValueError, match="conflicting"):
        build_dol.build_dol(family, conflict(), out)

    def rejecting(path, key):
        if path.stem == name:
            raise ValueError("layout rejected")
        return verify_source_blocks_layout(path, key)

    monkeypatch.setattr(build_dol, "verify_source_blocks_layout", rejecting)
    with pytest.raises(ValueError, match="layout rejected"):
        build_dol.build_dol(family, incoming(), out)
    assert all(p.read_bytes() == data for p, data in previous.items())


@pytest.mark.parametrize(
    ("family", "name", "other"),
    [
        ("dol-oflc-labor", "dol_oflc_h2a", {"fiscal_year": 2025}),
        ("dol-whd-enforcement", "dol_whd_debarments", {"registry_status": "revoked"}),
        ("dol-olms-nlrb", "dol_olms_persuaders", {"form": "LM-20"}),
        ("dol-osha-safety", "dol_osha_ita_300a", {"year": 2025}),
    ],
)
def test_cannot_relabel_the_same_capture(tmp_path, family, name, other):
    doc = json.loads(recipe(tmp_path / "raw", family).read_text())
    item = next(i for i in doc["inputs"] if i["table"] == name)
    doc["inputs"].append(item | {"options": item["options"] | other})
    with pytest.raises(ValueError, match="overlapping"):
        dol.parse_manifest(json.dumps(doc), family)


def test_refspec_identifier_parity():
    from spicy_regs.dol_tables import SCHEMES

    refspec = pytest.importorskip("refspec.spicyentities")
    from refspec.spicyentities.definitions import load_definition

    for name, (pattern, _) in SCHEMES.items():
        assert name in refspec.NON_MERGE_KEY_SYSTEMS
        assert load_definition(name)["logicalTypeOptions"]["pattern"] == pattern


@pytest.mark.parametrize("table", ["dol_whd_debarments", "dol_oflc_worksites"])
def test_private_ordinal_is_not_reused_for_different_members(tmp_path, table):
    family = next(f for f, tables in FAMILY_TABLES.items() if table in tables)
    doc = json.loads(recipe(tmp_path / "input", family).read_text())
    item = next(i for i in doc["inputs"] if i["table"] == table)
    item["options"]["member"] = "one.csv"
    doc["inputs"].append(item | {"options": item["options"] | {"member": "two.csv"}})
    with pytest.raises(ValueError, match="overlapping"):
        dol.parse_manifest(json.dumps(doc), family)


def test_joint_list_program_selections_have_disjoint_sections(tmp_path):
    family = "dol-whd-enforcement"
    doc = json.loads(recipe(tmp_path / "input", family).read_text())
    item = next(i for i in doc["inputs"] if i["table"] == "dol_whd_debarments")
    item["options"] = {"program": "H-2A", "format": "pdf"}
    doc["inputs"].append(item | {"options": {"program": "H-2B", "format": "pdf"}})
    assert len(dol.parse_manifest(json.dumps(doc), family)) == 3


def test_workflow_private_source_replay(tmp_path, monkeypatch, capsys):
    import io
    from pathlib import Path

    import boto3

    family = "dol-olms-nlrb"
    manifest = recipe(tmp_path / "raw", family)
    doc = json.loads(manifest.read_text())
    docket = next(item for item in doc["inputs"] if item["table"] == "nlrb_case_members")
    docket["source_url"] = "https://www.nlrb.gov/case/Private%20Worker.csv"
    manifest.write_text(json.dumps(doc))
    prefix = "snapshots/january"
    output = tmp_path / "output"

    class Private:
        def get_object(self, *, Bucket, Key):
            assert Bucket == "test-bucket" and Key == f"{prefix}/manifest.json"
            return {"Body": io.BytesIO(manifest.read_bytes())}

        def download_file(self, bucket, key, filename):
            assert bucket == "test-bucket" and key.startswith(prefix + "/")
            path = manifest.parent / key.removeprefix(prefix + "/")
            Path(filename).write_bytes(path.read_bytes())

    monkeypatch.setattr(boto3, "client", lambda *a, **kw: Private())
    for name in ("R2_ENDPOINT", "R2_ACCESS_KEY_ID", "R2_SECRET_ACCESS_KEY", "R2_RAW_BUCKET"):
        monkeypatch.setenv(name, "test-bucket")
    from spicy_docs.storage import raw_archive

    monkeypatch.delenv("SPICYGOV_RAW_ROOT", raising=False)
    monkeypatch.setattr(raw_archive, "default_raw_archive_root", lambda: tmp_path / "publisher-archive")
    dol.main(
        ["--family", family, "--private-key", f"{prefix}/manifest.json", "--output-dir", str(output), "--shared-raw"]
    )
    build = json.loads(capsys.readouterr().out)
    assert build["artifactDigest"].startswith("sha256:")
    evidence = Path(build["sourceEvidence"])
    journal = (evidence / "journal.jsonl").read_text()
    assert "Private" not in journal and prefix not in journal
    assert "https://www.nlrb.gov/advanced-search" in journal
    assert digest(manifest.read_bytes()) in journal
    # Exercise the real shared-archive admission used by the workflow.
    index = tmp_path / "publication.v2.json"
    index.write_text(json.dumps(publication.empty_index()))
    dry = tmp_path / "admission"
    local_publication.main(
        [
            "--generation",
            str(output / "generation"),
            "--family",
            family,
            "--evidence",
            str(evidence),
            "--dry-run",
            "--live-index",
            str(index),
            "--require-odcs-contract",
            "--output",
            str(dry),
        ]
    )
    receipt = json.loads((dry / "dry-run.json").read_text())
    assert receipt["status"] == "dry_run_accepted" and receipt["prior"] is None


def test_refresh_and_explorer_enrollment():
    import subprocess
    from pathlib import Path

    import yaml

    from scripts.check_rollup_freshness import FAMILY_CADENCE
    from spicy_regs import mcp_server

    root = Path(__file__).resolve().parents[1]
    workflows = root / ".github/workflows"
    shared = workflows / "build-dol-generation.yml"
    actions = yaml.load(shared.read_text(), Loader=yaml.BaseLoader)["jobs"]["refresh"]["steps"]
    commands = [action["run"] for action in actions if "run" in action]
    for command in commands:
        subprocess.run(["bash", "-n"], input=command, check=True, text=True)
    assert any("--shared-raw" in run and "--private-key" in run for run in commands)
    assert any(
        ".prior.artifactDigest" in run and "--expect-prior" in run and "--scratch-raw" not in run for run in commands
    )
    assert any("--require-odcs-contract" in run and "--dry-run" in run for run in commands)
    assert set(FAMILY_TABLES) <= set(FAMILY_CADENCE)
    assert {f.stem for f in workflows.glob("refresh-dol-*.yml")} == {"refresh-" + f for f in FAMILY_TABLES}
    assert not list(workflows.glob("rollup-dol-*.yml"))
    for family in FAMILY_TABLES:
        workflow = yaml.load((workflows / f"refresh-{family}.yml").read_text(), Loader=yaml.BaseLoader)
        assert (
            workflow["on"]["schedule"]
            and workflow["on"]["workflow_dispatch"]["inputs"]["skip_upload"]["default"] == "true"
        )
        job = workflow["jobs"]["refresh"]
        assert job["with"]["family"] == family and job["uses"] == f"./.github/workflows/{shared.name}"
    explorer = json.loads((root / "src/spicy_regs/explorer_sources.json").read_text())
    assert set(TABLES) <= set(mcp_server.TABLES)
    for table in TABLES:
        sources = explorer["tables"][table]["sources"]
        assert sources and set(sources) <= set(explorer["sources"])
