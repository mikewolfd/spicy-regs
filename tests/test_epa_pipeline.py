"""Verify raw custody, deterministic replay inputs and EPA workflow guards offline."""

from __future__ import annotations

import hashlib
import io
import json
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

from spicy_docs.sources.epa_air_ghgrp import AQS_SERVICE, CAMPD_ANNUAL, GHGRP_CSV
from spicy_regs import local_publication
from spicy_regs.epa_catalog import FAMILIES
from spicy_regs.generations import verify_generation
from spicy_regs.pipelines import epa
from spicy_regs.source_evidence import JOURNAL, verify_evidence
from spicy_regs.sources import publication

FAMILY = "epa-air-ghgrp"
_AIR = {
    "epa_ghgrp_facilities": (
        GHGRP_CSV,
        b"facility_id,year,subpart_name,subpart_type,co2e_emission,ghg_quantity,gas_code\n1000001,2010,C,E,138.25,5.53,CH4\n",
    ),
    "epa_campd_emissions": (
        CAMPD_ANNUAL + "?year=2023",
        b"Facility ID,Year,CO2 Mass (short tons),SO2 Mass (lbs),NOx Mass (lbs)\n3,2023,999,4,5\n",
    ),
    "epa_aqs_design_values": (
        AQS_SERVICE + "/4/query?where=OBJECTID%3D98346&outFields=*&returnGeometry=false&f=json",
        b"AQSID,DVYearText,parameter_code,standard_description,design_value,dv_validity_ind,edt_id,units_of_measure\n"
        b"060932001,2025,88101,PM25 Annual 2024,7.7,Y,5,Micrograms/cubic meter (LC)\n",
    ),
}


def _release(root: Path) -> Path:
    (root / "private").mkdir()
    pins = []
    for name, (url, body) in _AIR.items():
        relative = f"private/{name}.csv"
        (root / relative).write_bytes(body)
        pins.append(
            {
                "table": name,
                "url": url,
                "sha256": hashlib.sha256(body).hexdigest(),
                "path": relative,
                "observed_on": "2026-06-01",
            }
        )
    path = root / "release.json"
    path.write_text(json.dumps({"family": FAMILY, "as_of": "2026-06-30", "inputs": pins}))
    return path


def test_local_cli_seals_public_urls_and_hashes_but_no_file_names_or_raw_payload(tmp_path, capsys):
    manifest = _release(tmp_path)
    out = tmp_path / "output"
    epa.main(["--family", FAMILY, "--manifest", str(manifest), "--output-dir", str(out)])
    receipt = json.loads(capsys.readouterr().out)
    generation = verify_generation(out / "generation", verify_pages=True)
    evidence_dir = Path(receipt["sourceEvidence"])
    evidence = verify_evidence(evidence_dir)
    assert generation.pin.artifact_digest == receipt["artifactDigest"]
    assert generation.root["inputs"][0]["artifactDigest"] == evidence.pin.artifact_digest
    journal = (evidence_dir / JOURNAL).read_text()
    assert "private/" not in journal and "epa_aqs_design_values.csv" not in journal
    events = [json.loads(line) for line in journal.splitlines()]
    [release] = [event for event in events if event["event"] == "epa-release"]
    assert release["manifest_sha256"] == hashlib.sha256(manifest.read_bytes()).hexdigest()
    assert {p["observed_on"] for p in release["sources"]} == {"2026-06-01"}
    captures = [event for event in events if event["event"] == "retained-file"]
    assert {event["resolved_url"] for event in captures} == {url for url, _ in _AIR.values()}
    for event in captures:
        assert event["evidence_policy"] == "hash_only" and event["body_retained"] is False
        assert event["sha256"] == "sha256:" + hashlib.sha256(_AIR[event["stage"]][1]).hexdigest()

    # Rehearse the workflow's publication command against an empty offline index.
    live = tmp_path / "publication.v2.json"
    live.write_text(json.dumps(publication.empty_index()))
    rehearsal = tmp_path / "rehearsal"
    local_publication.main(
        [
            "--family",
            FAMILY,
            "--generation",
            receipt["directory"],
            "--evidence",
            str(evidence_dir),
            "--dry-run",
            "--deep-audit",
            "--scratch-raw",
            "--require-odcs-contract",
            "--live-index",
            str(live),
            "--output",
            str(rehearsal),
        ]
    )
    dry_run = json.loads((rehearsal / "dry-run.json").read_text())
    assert dry_run["status"] == "dry_run_accepted" and dry_run["prior"] is None
    assert dry_run["artifactDigest"] == receipt["artifactDigest"]
    assert set(dry_run["tables"]) == {f"{name}.parquet" for name in _AIR}

    with pytest.raises(FileExistsError):
        epa.build(family=FAMILY, manifest=manifest, output_dir=out)


def test_manifest_parent_symlink_cannot_hide_source_custody(tmp_path):
    root = tmp_path / "retained"
    root.mkdir()
    manifest = _release(root)
    alias = tmp_path / "alias"
    alias.symlink_to(root, target_is_directory=True)
    with pytest.raises(ValueError, match="custody"):
        epa.build(family=FAMILY, manifest=alias / manifest.name, output_dir=tmp_path / "out")


@pytest.mark.parametrize("truncated", [True, False])
def test_geojson_release_checks_collection_metadata_and_reads_only_properties(tmp_path, truncated):
    manifest = _release(tmp_path)
    doc = json.loads(manifest.read_bytes())
    pin = next(item for item in doc["inputs"] if item["table"] == "epa_aqs_design_values")
    fields = {"AQSID": "060932001", "DVYearText": "2025", "parameter_code": 42401, "design_value": 7}
    body = json.dumps(
        {
            "type": "FeatureCollection",
            "properties": {"exceededTransferLimit": truncated},
            "features": [{"type": "Feature", "properties": fields, "geometry": None, "design_value": -1}],
        }
    ).encode()
    (tmp_path / pin["path"]).write_bytes(body)
    pin.update(url=pin["url"].replace("f=json", "f=geojson"), sha256=hashlib.sha256(body).hexdigest())
    manifest.write_text(json.dumps(doc))
    out = tmp_path / "out"
    if truncated:
        with pytest.raises(ValueError, match="Incomplete"):
            epa.build(family=FAMILY, manifest=manifest, output_dir=out)
        assert not (out / "generation").exists()
    else:
        epa.build(family=FAMILY, manifest=manifest, output_dir=out)
        assert (out / "generation").is_dir()


def test_blt_provenance_keeps_the_selected_limitation():
    url = (
        "https://blt.epa.gov/arcgis/rest/services/BLT/PesticideUsageLimitationAreas/MapServer/1/query?"
        "where=limitation_id%3D7&outFields=limitation_id,pula_id,code,product_registration_number"
        "&returnGeometry=false&f=json"
    )
    epa._check_url(url)
    with pytest.raises(ValueError, match="official EPA"):
        epa._check_url(url.replace("%3D7", "%3Dprivate"))


@pytest.mark.parametrize(
    "bad_url",
    [
        "https://DATA.EPA.GOV/a",
        "//data.epa.gov/a",
        "https://data.epa.gov./a",
        "https://data.epa.gov.evil.invalid/a",
        "https://data.epa.gov:443/a",
        "https://user@data.epa.gov/a",
        "https://api.epa.gov/x?api_key=private",
        "https://api.epa.gov/x?%61pi_key=private",
        "https://api.epa.gov/x#private",
        "https://api.epa.gov/x?year=2020&year=2021",
        "https://api.epa.gov/x?year=2020%26api_key%3Dprivate",
        "https://services.arcgis.com/another-tenant/ArcGIS/rest/services/x",
        AQS_SERVICE + "/../other",
        AQS_SERVICE + "/%2e%2e/other",
    ],
)
def test_provenance_rejects_private_or_ambiguous_urls_without_echoing_them(bad_url):
    with pytest.raises(ValueError, match="official EPA") as caught:
        epa._check_url(bad_url)
    assert "private" not in str(caught.value)


@pytest.mark.parametrize(
    "change",
    [
        {"path": "../release.csv"},
        {"path": "/release.csv"},
        {"path": "data.epa.gov/a.csv"},
        {"path": r"files\asset"},
        {"sha256": "a" * 63},
        {"observed_on": "2026-07-01"},
        {"observed_on": "2026-02-29"},
        {"table": "epa_frs"},
    ],
)
def test_reject_bad_pin_before_output(tmp_path, change):
    manifest = _release(tmp_path)
    doc = json.loads(manifest.read_bytes())
    doc["inputs"][0].update(change)
    manifest.write_text(json.dumps(doc))
    out = tmp_path / "out"
    with pytest.raises(ValueError):
        epa.build(family=FAMILY, manifest=manifest, output_dir=out)
    assert not out.exists()


def test_incomplete_wrong_family_duplicate_sources_and_symlink_ancestors(tmp_path):
    manifest = _release(tmp_path)
    doc = json.loads(manifest.read_bytes())
    with pytest.raises(ValueError, match="family"):
        epa._manifest(manifest.read_bytes(), "epa-echo-water")
    pins = doc["inputs"]
    for partial in (pins[:-1], pins + [pins[0]]):
        with pytest.raises(ValueError):
            epa._manifest(json.dumps(doc | {"inputs": partial}).encode(), FAMILY)
    (tmp_path / "alias").symlink_to(tmp_path / "private", target_is_directory=True)
    pins[0]["path"] = pins[0]["path"].replace("private", "alias")
    manifest.write_text(json.dumps(doc))
    with pytest.raises(ValueError, match="symlink"):
        epa.build(family=FAMILY, manifest=manifest, output_dir=tmp_path / "out")


@pytest.mark.parametrize("when", ["before", "during", "manifest"])
def test_changed_inputs_cannot_seal_a_generation(tmp_path, monkeypatch, when):
    manifest = _release(tmp_path)
    first = tmp_path / json.loads(manifest.read_bytes())["inputs"][0]["path"]
    out = tmp_path / "out"
    if when == "before":
        first.write_bytes(b"changed before capture")

    def mutate(**kwargs):
        assert when != "before", "Rejected bytes reached the parser"
        if when == "during":
            first.write_bytes(b"changed after capture")
        else:
            manifest.write_text("{}")
        return {}

    monkeypatch.setattr("spicy_regs.transforms.build_epa.build_tables", mutate)
    with pytest.raises(ValueError, match="SHA-256|changed during"):
        epa.build(family=FAMILY, manifest=manifest, output_dir=out)
    assert not (out / "generation").exists()
    assert next((out / "source-evidence").rglob(JOURNAL)).is_file()


def test_private_restore_uses_only_digest_keys_and_downloads_shared_inputs_once(tmp_path, monkeypatch):
    family = "epa-sdwis-pfas"
    saved = {}
    pins = []
    prefix = f"epa/{family}"
    for table in epa.SOURCES[family]:
        body = b"sdwis" if table.startswith("epa_sdwis") else b"ucmr"
        digest = hashlib.sha256(body).hexdigest()
        saved[f"{prefix}/objects/{digest}"] = body
        pins.append(
            {
                "table": table,
                "url": "https://echo.epa.gov/files/" + body.decode() + ".zip",
                "sha256": digest,
                "path": table + ".zip",
                "observed_on": "2025-01-01",
            }
        )
    release = json.dumps({"family": family, "as_of": "2025-03-01", "inputs": pins}).encode()
    release_digest = hashlib.sha256(release).hexdigest()
    saved[f"{prefix}/manifests/{release_digest}.json"] = release

    def get_object(*, Bucket, Key):
        assert Bucket == "raw-test"
        payload = saved.pop(Key)
        return {"Body": io.BytesIO(payload), "ContentLength": len(payload)}

    client = SimpleNamespace(get_object=get_object)
    monkeypatch.setattr(epa, "R2Store", lambda: SimpleNamespace(client=client))
    path = epa._restore(tmp_path, family, "raw-test", release_digest)
    assert path.read_bytes() == release and not saved
    assert all(hashlib.sha256((tmp_path / p["path"]).read_bytes()).hexdigest() == p["sha256"] for p in pins)


@pytest.mark.parametrize("length,limit,pin", [(5, 4, b"input"), (4, 5, b"input"), (5, 5, b"other"), (6, 6, b"input")])
def test_private_restore_enforces_declared_and_actual_size_and_digest(tmp_path, length, limit, pin):
    stream = io.BytesIO(b"input")
    client = SimpleNamespace(get_object=lambda **kwargs: {"Body": stream, "ContentLength": length})
    with pytest.raises(ValueError):
        epa._download(client, "raw-test", "object", tmp_path / "input", hashlib.sha256(pin).hexdigest(), limit)
    assert stream.closed


def test_workflows_skip_unchanged_releases_and_reserve_publication_for_dispatch():
    directory = Path(__file__).resolve().parents[1] / ".github" / "workflows"
    for family in FAMILIES:
        assert not (directory / f"rollup-{family}.yml").exists()
        caller = yaml.safe_load((directory / f"refresh-{family}.yml").read_text())
        triggers = caller[True]
        assert triggers["workflow_dispatch"]["inputs"]["skip_upload"]["default"] is True
        assert triggers["schedule"][0]["cron"]
        job = caller["jobs"]["run"]
        assert job["uses"] == "./.github/workflows/_refresh-epa.yml"
        assert job["with"]["family"] == family
        variable = f"vars.{family.upper().replace('-', '_')}_MANIFEST_SHA256"
        assert variable in job["if"] and variable in job["with"]["manifest_sha256"]
        assert variable in caller["run-name"] and caller["run-name"].startswith(f"Verify {family} ")
        assert caller["permissions"]["actions"] == "read"
    jobs = yaml.safe_load((directory / "_refresh-epa.yml").read_text())["jobs"]
    [previous] = [step for step in jobs["check"]["steps"] if step.get("id") == "previous"]
    assert previous["if"] == "github.event_name == 'schedule'"
    assert "event=schedule&status=success" in previous["run"]
    assert '== "Verify $FAMILY $MANIFEST_SHA256"' in previous["run"]
    assert "unchanged != 'true'" in jobs["build"]["if"]
    steps = jobs["build"]["steps"]
    dry_run, publish = [step for step in steps if "publish-local-generation" in step.get("run", "")]
    assert "--dry-run" in dry_run["run"] and "--require-odcs-contract" in dry_run["run"]
    assert "--require-odcs-contract" in publish["run"] and "--dry-run" not in publish["run"]
    assert 'args=(--family "$FAMILY" --require-odcs-contract)' in publish["run"]
    assert ".prior.artifactDigest // empty" in publish["run"]
    assert 'if [[ -n "$prior" ]]; then args+=(--expect-prior "$prior")' in publish["run"]
    assert '"${args[@]}"' in publish["run"]
    assert all(term in publish["if"] for term in ("workflow_dispatch", "refs/heads/main", "!inputs.skip_upload"))
    [upload] = [step for step in steps if step.get("uses", "").startswith("actions/upload-artifact")]
    assert upload["with"]["path"].splitlines() == ["output/dry-run.json", "output/receipt.json"]
