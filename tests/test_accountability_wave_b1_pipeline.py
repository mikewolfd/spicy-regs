"""Offline pipeline, ODCS enrollment, local publication dry-run, DDK bridge, and PII tests for Wave B-1."""

from __future__ import annotations

import json
from pathlib import Path, PurePosixPath
from types import SimpleNamespace

import pyarrow.parquet as pq
import pytest
from spicy_docs.storage.raw_archive import CentralRawArchiveStore, iter_acquisition_receipts

from spicy_regs import ddk_bridge, local_publication, odcs_contracts, publisher_terms
from spicy_regs.generations import verify_generation
from spicy_regs.pipelines import accountability_wave_b1 as pipeline
from spicy_regs.schemas.accountability_wave_b1 import FAMILY, SCHEMAS
from spicy_regs.source_evidence import INPUT_ROLE
from spicy_regs.sources import publication, r2, wave_b1
from tests.private_evidence import private_receipt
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

    # Only the verified manifest enters private custody. No archive part or manifest is public.
    assert not any(p.is_file() for p in (evidence_dir / "blobs").rglob("*"))
    events = [json.loads(line) for line in (evidence_dir / "journal.jsonl").read_text().splitlines()]
    [manifest] = [event for event in events if event.get("stage") == "wave-b1-manifest"]
    private_receipt(manifest, role="control")
    store = CentralRawArchiveStore(create=False)
    assert sum(len(doc["files"]) for _, doc in iter_acquisition_receipts(store.root)) == 1
    with store.open(manifest["sha256"]) as stream:
        assert stream.read() == bucket.objects[wave_b1.MANIFEST_KEY]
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
    raw_dir = tmp_path / "raw"
    raw_dir.mkdir()
    outside = tmp_path / "outside.bin"
    outside.write_bytes(b"secret")
    (raw_dir / "escape").symlink_to(outside)
    fetch = pipeline.directory_fetcher(raw_dir)
    for bad_key in ("../secret", "/etc/passwd", "", ".", "a\\..\\b", "a\x00b", "escape"):
        with pytest.raises(ValueError, match="invalid archive key|escapes raw directory"):
            fetch(bad_key)


def test_build_rejects_broken_generation_symlink_before_fetching(tmp_path: Path) -> None:
    out_dir = tmp_path / "out"
    out_dir.mkdir()
    (out_dir / "generation").symlink_to(tmp_path / "nonexistent-target")
    called = False

    def fail_fetch(key: str) -> bytes:
        nonlocal called
        called = True
        raise AssertionError(f"unexpected fetch: {key}")

    with pytest.raises(ValueError, match="fresh output directory"):
        pipeline.build(fail_fetch, out_dir)
    assert not called


@pytest.mark.parametrize(
    ("env", "match"),
    [
        ({}, "R2_ACCESS_KEY_ID"),
        ({"R2_ACCESS_KEY_ID": "key"}, "R2_SECRET_ACCESS_KEY"),
        ({"R2_ACCESS_KEY_ID": "key", "R2_SECRET_ACCESS_KEY": "secret"}, "R2_ENDPOINT"),
        (
            {
                "R2_ACCESS_KEY_ID": "key",
                "R2_SECRET_ACCESS_KEY": "secret",
                "R2_ENDPOINT": "https://wrong.example.com",
            },
            "R2_ENDPOINT",
        ),
    ],
)
def test_from_r2_fails_closed_without_verified_r2_env(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, env: dict[str, str], match: str
) -> None:
    for var in ("R2_ACCESS_KEY_ID", "R2_SECRET_ACCESS_KEY", "R2_ENDPOINT"):
        monkeypatch.delenv(var, raising=False)
    for var, val in env.items():
        monkeypatch.setenv(var, val)
    monkeypatch.setattr(r2, "get_r2_client", lambda: (_ for _ in ()).throw(AssertionError("should not dial")))
    with pytest.raises(RuntimeError, match=match):
        pipeline.main(["--from-r2", "--output-dir", str(tmp_path / "out")])


def test_from_r2_uses_verified_env_and_injected_client(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys
) -> None:
    bucket = Bucket()
    bucket.pin(monkeypatch)
    monkeypatch.setenv("R2_ACCESS_KEY_ID", "key")
    monkeypatch.setenv("R2_SECRET_ACCESS_KEY", "secret")
    monkeypatch.setenv("R2_ENDPOINT", r2.VERIFIED_ENDPOINT)
    monkeypatch.setattr(r2, "get_r2_client", lambda: bucket)
    out_dir = tmp_path / "r2-out"
    pipeline.main(["--from-r2", "--output-dir", str(out_dir)])
    summary = json.loads(capsys.readouterr().out)
    assert verify_generation(Path(summary["directory"])).pin.artifact_digest == summary["artifactDigest"]


def test_full_ddk_publication_before_and_after_first_wave_b1_release(monkeypatch: pytest.MonkeyPatch) -> None:
    pytest.importorskip("ddk")
    from tests.test_ddk_bridge import _LoopbackR2Server, _seed_pilot_subset_bucket

    old = ("dockets", "documents", "federal-register", "fr-docket-links", "rulemaking", "unified-agenda")
    enrolled = tuple(sorted((*old, FAMILY)))
    monkeypatch.setattr(odcs_contracts, "FAMILY_TABLES", {f: odcs_contracts.FAMILY_TABLES[f] for f in enrolled})
    wave_b1_tables = set(odcs_contracts.FAMILY_TABLES[FAMILY])
    auto = ddk_bridge._parse_families_arg(["all"])

    with _LoopbackR2Server() as server:
        options: dict = dict(public_base_url=server.base_url, allow_insecure_http=True)
        _seed_pilot_subset_bucket(server, families=old)
        assert ddk_bridge.collect_pilot_external_tables(families=auto, **options).families == old
        with pytest.raises(ddk_bridge.BridgeError, match="missing from"):
            ddk_bridge.collect_pilot_external_tables(families=[FAMILY], **options)
        with pytest.raises(ddk_bridge.BridgeError, match="Full cohort"):
            ddk_bridge.collect_pilot_external_tables(families=enrolled, **options)

        adapter = ddk_bridge.Boto3BridgeStorageAdapter(server, bucket="spicy-regs")
        published = ddk_bridge.publish_bridge(
            storage=adapter, expected_prior_release_id="none", purge_pointer_cache=False, families=("all",), **options
        )
        _seed_pilot_subset_bucket(server, families=enrolled)
        collected = ddk_bridge.collect_pilot_external_tables(families=auto, **options)
        assert collected.families == enrolled
        assert wave_b1_tables <= set(collected.declared_schemas)

        # Prior bridge release without Wave B-1 still verifies cleanly after publication.v2.json advances.
        for full in (False, True):
            read = ddk_bridge.verify_live_bridge_readback(families=("all",), verify_member_bytes=full, **options)
            assert read["release_id"] == published["release_id"]
            assert wave_b1_tables.isdisjoint(read["verified_schemas"])

        upgraded = ddk_bridge.publish_bridge(
            storage=adapter,
            expected_prior_release_id=published["release_id"],
            purge_pointer_cache=False,
            families=("all",),
            **options,
        )
        read = ddk_bridge.verify_live_bridge_readback(families=("all",), **options)
        assert read["release_id"] == upgraded["release_id"]
        assert wave_b1_tables <= set(read["verified_schemas"])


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

    # Ensure total discovery size keeps > 50 KiB headroom below 512 KiB across all 498 enrolled tables.
    estimated = len(json.dumps(discovery)) + 350 * len(discovery["records"])
    assert 512 * 1024 - estimated > 50 * 1024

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
