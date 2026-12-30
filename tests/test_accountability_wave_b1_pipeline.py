"""Offline pipeline, ODCS enrollment, local publication dry-run, DDK bridge, and PII tests for Wave B-1."""

from __future__ import annotations

import json
from pathlib import Path, PurePosixPath
from types import SimpleNamespace

import pyarrow.parquet as pq
import pytest

from spicy_regs import ddk_bridge, local_publication, odcs_contracts, publisher_terms
from spicy_regs.generations import verify_generation
from spicy_regs.pipelines import accountability_wave_b1 as pipeline
from spicy_regs.schemas.accountability_wave_b1 import FAMILY, SCHEMAS
from spicy_regs.source_evidence import INPUT_ROLE
from spicy_regs.sources import publication, wave_b1
from tests.test_accountability_wave_b1 import PERSON, Bucket, _zip

pytestmark = pytest.mark.usefixtures("ample_disk_space")


def _mirror_bucket(bucket: Bucket, root: Path) -> Path:
    for key, body in bucket.objects.items():
        target = root / Path(*PurePosixPath(key).parts)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(body)
    return root


def test_pipeline_cli_builds_verifiable_complete_family_generation(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys) -> None:
    bucket = Bucket()
    fetch = bucket.pin(monkeypatch)
    raw_dir = _mirror_bucket(bucket, tmp_path / "raw-mirror")
    out_dir = tmp_path / "wave-build"

    pipeline.main(["--raw-dir", str(raw_dir), "--output-dir", str(out_dir)])
    summary = json.loads(capsys.readouterr().out)
    gen_dir = Path(summary["directory"])
    evidence_dir = Path(summary["sourceEvidence"])
    assert gen_dir == out_dir / "generation"
    assert verify_generation(gen_dir).pin.artifact_digest == summary["artifactDigest"]

    root = json.loads((gen_dir / "artifact.json").read_bytes())
    assert root["spec"]["family"] == FAMILY
    assert root["spec"]["publicationStatus"] == "complete-family"
    assert any(item["role"] == INPUT_ROLE for item in root["inputs"])
    assert set(root["spec"]["tables"]) == {f"{name}.parquet" for name in SCHEMAS}

    verified = local_publication._candidate(
        gen_dir,
        FAMILY,
        (evidence_dir,),
        require_odcs_contract=True,
    )
    assert verified["spec"]["family"] == FAMILY
    parity = local_publication._verify_family_schemas(
        gen_dir,
        FAMILY,
        verified,
        require_odcs_contract=True,
    )
    assert parity is not None
    assert parity["contract_id"] == f"urn:spicy-regs:odcs:family:{FAMILY}"
    assert set(parity["tables"]) == set(SCHEMAS)

    # Evidence keeps manifest metadata only: zero raw FJC bytes and zero synthetic PII anywhere on output paths.
    blobs = list((evidence_dir / "blobs").rglob("*")) if (evidence_dir / "blobs").exists() else []
    assert len([p for p in blobs if p.is_file()]) == 1
    for artifact_file in (*gen_dir.rglob("*"), *evidence_dir.rglob("*")):
        if artifact_file.is_file():
            assert PERSON.encode() not in artifact_file.read_bytes(), artifact_file.name

    # Local publication dry-run accepts the complete-family generation with enrolled ODCS parity.
    live_index = tmp_path / "live-publication.v2.json"
    live_index.write_text(json.dumps(publication.empty_index()), encoding="utf-8")
    pub_out = tmp_path / "dry-run"
    local_publication.main(
        [
            "--generation",
            str(gen_dir),
            "--family",
            FAMILY,
            "--evidence",
            str(evidence_dir),
            "--output",
            str(pub_out),
            "--dry-run",
            "--scratch-raw",
            "--live-index",
            str(live_index),
        ]
    )
    receipt = json.loads((pub_out / "dry-run.json").read_text(encoding="utf-8"))
    assert receipt["status"] == "dry_run_accepted"
    assert receipt["family"] == FAMILY
    assert receipt["artifactDigest"] == summary["artifactDigest"]
    assert set(receipt["tables"]) == {f"{name}.parquet" for name in SCHEMAS}

    # Reusing the same output directory fails closed.
    with pytest.raises(ValueError, match="fresh output directory"):
        pipeline.build(fetch, out_dir)


def test_directory_fetcher_rejects_path_traversal(tmp_path: Path) -> None:
    fetch = pipeline.directory_fetcher(tmp_path)
    with pytest.raises(ValueError, match="invalid archive key"):
        fetch("../secret")
    with pytest.raises(ValueError, match="invalid archive key"):
        fetch("/etc/passwd")


def test_planted_fjc_pii_defect_leaves_no_generation_or_pii_leak(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    bucket = Bucket({"ap08on.zip": _zip({"ap08on.txt": f"CIRCUIT\tAPPELLAN\tappellan\n03\tUSA\t{PERSON}\n"})})
    fetch = bucket.pin(monkeypatch)
    out_dir = tmp_path / "bad-wave"
    with pytest.raises(ValueError) as exc:
        pipeline.build(fetch, out_dir)
    assert PERSON not in str(exc.value)
    assert not (out_dir / "generation").exists()
    for path in out_dir.rglob("*"):
        if path.is_file():
            assert PERSON.encode() not in path.read_bytes(), path.name


def test_unreviewed_fjc_column_is_dropped_without_leaking_pii(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    bucket = Bucket({"ap08on.zip": _zip({"ap08on.txt": f"CIRCUIT\tAPPELLAN\tBAD\n03\t{PERSON}\t{PERSON}\n"})})
    out_dir = tmp_path / "dropped-col"
    pipeline.build(bucket.pin(monkeypatch), out_dir)
    fjc_path = out_dir / "generation" / "fjc_idb_cases.parquet"
    assert "bad" not in pq.read_schema(fjc_path).names
    assert PERSON.encode() not in fjc_path.read_bytes()


def test_wave_b1_odcs_ddk_layers_and_conservative_discovery_terms() -> None:
    assert FAMILY in local_publication.LOCAL_FAMILIES
    assert local_publication._family_schemas(FAMILY) == SCHEMAS
    loaded = odcs_contracts.load_enrolled_family_contract(FAMILY)
    assert loaded is not None
    contract, _ = loaded
    assert odcs_contracts.validate_odcs_v320_contract(contract) == []
    declared = odcs_contracts.contract_declared_schemas(contract)
    assert set(declared) == set(SCHEMAS)
    for table_name, expected_schema in SCHEMAS.items():
        assert odcs_contracts.parquet_schema_diff(
            declared[table_name], expected_schema, check_order=True, check_nullability=False
        ) == [], table_name
    assert odcs_contracts.domain_for_family(FAMILY) == ("spicygov", ("spicycongress", "RefSpec", "SpicyEntities"))

    expected_layer = ddk_bridge.TableLayerClassification("source", "source_record", "publisher")
    for table_name in SCHEMAS:
        assert ddk_bridge.TABLE_LAYERS[table_name] == expected_layer

    all_tables = [
        SimpleNamespace(family=fam, table_name=name)
        for fam, names in odcs_contracts.FAMILY_TABLES.items()
        for name in names
    ]
    discovery = ddk_bridge._publisher_discovery(all_tables)
    by_alias = {row["target"]["dataset"]: row for row in discovery["records"]}
    assert "No open license" in discovery["defaults"]["terms"][0]["label"]
    for table_name in SCHEMAS:
        alias = ddk_bridge._normalize_dataset_alias(table_name)
        row = by_alias[alias]
        assert len(row["publishers"]) == 1
        assert row["publishers"][0]["url"].startswith("https://")
        assert "terms" not in row
        assert "definition" not in row["target"]
    assert "fjc.gov" in by_alias["fjc-idb-cases"]["publishers"][0]["url"]
    assert "irs.gov" in by_alias["irs-soi-zip-agi"]["publishers"][0]["url"]
    assert "PII" in by_alias["fjc-idb-cases"]["publishers"][0]["name"]

    # Ensure total discovery size keeps > 100 KiB headroom below 512 KiB even with Wave B-1 added.
    estimated = len(json.dumps(discovery)) + 350 * len(discovery["records"])
    assert 512 * 1024 - estimated > 100 * 1024

    # Ensure direct apply_terms rejects attempting to assert an unreviewed open license on Wave B-1.
    with pytest.raises(ValueError, match="Conflicting publisher terms"):
        publisher_terms.apply_terms(
            [
                {
                    "target": {"kind": "dataset", "dataset": "fjc-idb-cases"},
                    "publishers": by_alias["fjc-idb-cases"]["publishers"],
                    "terms": [{"label": "CC0", "scope": "data"}],
                }
            ]
        )


def test_wave_b1_fjc_parquet_contains_only_filtered_columns(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    bucket = Bucket()
    out_dir = tmp_path / "clean-wave"
    artifact, _ = pipeline.build(bucket.pin(monkeypatch), out_dir)
    fjc_path = out_dir / "generation" / "fjc_idb_cases.parquet"
    assert pq.read_schema(fjc_path).equals(SCHEMAS["fjc_idb_cases"])
    assert artifact.pin.artifact_digest.startswith("sha256:")
    rows = pq.read_table(fjc_path).to_pylist()
    assert PERSON not in str(rows)
    assert all(row["tier"] == wave_b1.FILTERED for row in rows)
