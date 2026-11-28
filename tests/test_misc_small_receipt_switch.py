"""Two successive builds across the five receipt cutovers, with the legacy writers as the table oracle."""

from contextlib import nullcontext
from datetime import date
import json
from pathlib import Path
import shutil
from types import SimpleNamespace
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from rulespec_artifacts import LocalMemberSource, iter_member_descriptors

from spicy_regs import crs_file_preparation, generation_retention
from spicy_regs.court_receipts import write_court_rows
from spicy_regs.court_subjects import SUBJECT_SCHEMAS
from spicy_regs.etl_receipts import DatasetPolicy, ReceiptContext, write_dataset
from spicy_regs.generations import build_generation, verify_generation
from spicy_regs.pipelines.rollups.court_docket_groups import CourtDocketGroupsRollup
from spicy_regs.pipelines.rollups.courtlistener import CourtListenerRollup
from spicy_regs.receipt_switch import receipt_files, table_differences
from spicy_regs.sources import publication, table3_history
from spicy_regs.transforms import build_court_pdf_extractions as pdf
from spicy_regs.transforms import build_courtlistener as docket
from spicy_regs.transforms import build_crs_report_files as crs
from spicy_regs.transforms.build_court_docket_groups import build_court_docket_groups
from spicy_regs.transforms.government_source_shapes import (
    CRS_DETAIL_WITNESSES_METADATA, SUBJECT_SCHEMAS as GOV_SCHEMAS, encode_kv_json, map_subject,
)
from spicy_regs.transforms.pdf_text import PdfTextResult, PdfTextStatus
from tests.test_compact_read_snapshot import _family_entry
from tests.test_court_docket_groups import ALMD, CLEMENTS, _export
from tests.test_court_pdf_extractions import case
from tests.test_court_receipts import unretire
from tests.test_crs_file_preparation import capture, qualified
from tests.test_table3_history import FIXTURE, archive

FAMILIES = {
    "courtlistener": "court_dockets",
    "court-docket-groups": "court_docket_groups",
    pdf.FAMILY: pdf.KEY.removesuffix(".parquet"),
    table3_history.FAMILY: table3_history.POLICY.dataset,
    crs.FAMILY: crs.DATASET,
}
WITNESS = {"source_id": "retained test original", "sha256": "sha256:" + "a" * 64}
BASE = "https://fixture.invalid"


def _legacy_bundle(directory: Path, rows: list[dict], policy: DatasetPolicy) -> Path:
    subject, _ = write_dataset(
        ((row, ReceiptContext("old-build", str(i), "legacy-reader", [WITNESS]))
         for i, row in enumerate(rows)), directory, policy, generation_id="old-build",
    )
    assert subject is not None
    return subject


def _entry(directory: Path) -> dict:
    artifact = verify_generation(directory)
    return publication.generation_entry(artifact, iter_member_descriptors(artifact, LocalMemberSource(directory)))


def _pin_prior(monkeypatch, dataset: str, family: str, entry: dict) -> None:
    monkeypatch.setattr(generation_retention, "receipt_archive_pins", lambda: {
        dataset: {"family": family, "artifactDigest": entry["artifactDigest"]},
    })


def _same_table(actual: Path, expected: Path, *key: str) -> None:
    assert table_differences(actual, expected, key=key) == []


def test_dockets_delta_and_fill_keep_exact_rows_on_both_nights(tmp_path, monkeypatch):
    held: list[dict[str, Any]] = [
        {"docket_id": 1, "dateFiled": "2026-11-25", "docketNumber": "2:19-CV-01234",
         "party": ["Name", None, "", "Name"], "blocked": "f"},
        {"docket_id": 2, "dateFiled": "2012-11-11", "docketNumber": "2:19-cr-01235"},
        {"docket_id": 3, "dateFiled": "2025-10-10", "party": []},
    ]
    raw = [docket._shape(row) for row in held]
    inputs = tmp_path / "old"
    prior = write_court_rows("court_dockets", raw, inputs, witnesses=[WITNESS])
    held[1].update(party=["Recovered"])
    new = {"docket_id": 4, "dateFiled": "2026-11-26", "party": []}
    expected = write_court_rows("court_dockets", [
        docket._shape(new), raw[0] | {"case_type": "cv"}, raw[2],
        docket._shape(held[1]) | {"case_type": "cr"},
    ], tmp_path / "expected", witnesses=[WITNESS])
    since, fills = [], []

    class Delta:
        def __init__(self, **kwargs):
            since.append(kwargs["since"])

        def iter_records(self):
            yield new
            yield {"docket_id": 1, "party": [7]}  # Cannot replace the held valid row.

    class Fill:
        def __init__(self, *, query, evidence):
            fills.append(query)

        def iter_records(self):
            yield held[1]

    monkeypatch.setattr(docket, "CourtListenerReader", Delta)
    monkeypatch.setattr(docket, "CourtListenerDocketIdReader", Fill)

    def download(key, target):
        assert key == docket.OUTPUT
        shutil.copyfile(prior, target)
        return True

    monkeypatch.setattr(docket.r2, "download", download)
    first = docket.build_courtlistener(tmp_path / "night-one")
    prior = first
    second = docket.build_courtlistener(tmp_path / "night-two")
    for path in (first, second):
        _same_table(path, expected, "cl_docket_id")
    assert since == [date(2026, 11, 11), date(2026, 11, 12)]
    assert fills == ["docket_id:(2)"]
    assert receipt_files(tmp_path / "night-one", tmp_path / "night-two") == []


def test_docket_groups_rebuild_over_both_docket_formats(tmp_path):
    parent_rows = [{"cl_docket_id": row["id"], "court_id": row["court_id"], "docket_number": row["docket_number"]}
                   for row in CLEMENTS]
    old = write_court_rows("court_dockets", parent_rows, tmp_path / "old-dockets", witnesses=[WITNESS])
    new = tmp_path / "court_dockets.parquet"
    pq.write_table(pa.Table.from_pylist(parent_rows, schema=SUBJECT_SCHEMAS["court_dockets"]), new)
    expected = write_court_rows("court_docket_groups", [
        {"cl_docket_id": row["id"], "parent_cl_docket_id": "69130490", "confidence_tier": "duplicate_records",
         "group_size": 2, "edition": "2026-06-30", "rule_version": "2", "match_basis": "same_caption"}
        for row in CLEMENTS
    ], tmp_path / "old-groups", witnesses=[WITNESS])
    native = tmp_path / "dockets-2026-06-30.csv.bz2"
    native.write_bytes(_export([*CLEMENTS, *ALMD]))
    for i, prior in enumerate((old, new)):
        output = tmp_path / f"night-{i}"
        built = build_court_docket_groups(output, dockets_file=prior, native_file=native, edition="2026-06-30")
        _same_table(built, expected, "cl_docket_id")
        proof = json.loads((output / "court_docket_groups.parquet.receipt.json").read_text())
        assert proof["same_caption"] == 1 and proof["edition"] == "2026-06-30"
        assert receipt_files(output) == []


def test_pdf_cutover_reads_native_parent_and_carries_prior_without_receipts(tmp_path, monkeypatch):
    opinion, body = case()
    body.media_type = "application/pdf"
    parent_path = tmp_path / "court_opinions.parquet"
    pq.write_table(pa.Table.from_pylist([opinion], schema=SUBJECT_SCHEMAS["court_opinions"]), parent_path)
    build_generation(tmp_path / "parent", family="court-opinions", files=[parent_path], expected_keys=[parent_path.name])
    parent = _entry(tmp_path / "parent")
    prior_raw = pdf.shape_captured_opinion(opinion, body, parent=parent,
        extract=lambda _: PdfTextResult(PdfTextStatus.OK, "retained text", 1))
    old = write_court_rows(FAMILIES[pdf.FAMILY], [prior_raw], tmp_path / "old", witnesses=[WITNESS])
    from spicy_regs.court_receipts import build_court_generation
    with monkeypatch.context() as patch:
        unretire(patch, FAMILIES[pdf.FAMILY])
        build_court_generation(tmp_path / "old-generation", family=pdf.FAMILY, files=[old])
    old_generation = tmp_path / "old-generation"
    snapshot = publication.empty_index()
    snapshot["families"].update({"court-opinions": parent, pdf.FAMILY: _entry(old_generation)})
    _pin_prior(monkeypatch, FAMILIES[pdf.FAMILY], pdf.FAMILY, snapshot["families"][pdf.FAMILY])

    prior_generation = old_generation

    def load_root(_, entry):
        raw = (prior_generation / "artifact.json").read_bytes()
        return raw, publication.family_root(raw, entry)

    def download(_, key, target):
        assert key.endswith("/" + pdf.KEY)
        shutil.copyfile(prior_generation / pdf.KEY, target)

    monkeypatch.setattr(publication, "load_family_root", load_root)
    monkeypatch.setattr(pdf.r2, "get_r2_client", lambda: SimpleNamespace(download_file=download))
    monkeypatch.setattr(publication, "fetch_member", lambda *_: pytest.fail("Prior receipt was fetched"))
    shape = pdf.shape_captured_opinion
    monkeypatch.setattr(pdf, "shape_captured_opinion", lambda op, cap, *, parent: shape(
        op, cap, parent=parent, extract=lambda _: PdfTextResult(PdfTextStatus.ERROR, "", 0, error="failed retry"),
    ))
    for label in ("night-one", "night-two"):
        output = tmp_path / label
        result = pdf.prepare_captured_opinions(
            output, [(opinion, body)], read_snapshot=snapshot, public_url=BASE, parent_subjects=[parent_path])
        prior_generation = Path(result["generation_directory"])
        _same_table(prior_generation / pdf.KEY, old_generation / pdf.KEY, "opinion_body_id")
        artifact = verify_generation(prior_generation)
        assert artifact.root["spec"]["parents"]["court_opinions.parquet"]["artifactDigest"] == parent["artifactDigest"]
        snapshot["families"][pdf.FAMILY] = _entry(prior_generation)
        assert "etlReceipts" not in snapshot["families"][pdf.FAMILY]
        assert receipt_files(output) == []


def test_table3_replay_and_both_candidate_reuses_match_receipt_era(tmp_path):
    body = archive(FIXTURE.read_bytes())
    source = tmp_path / "table3.zip"
    source.write_bytes(body)
    sha256, release_point = table3_history.digest(body), "119-73"
    key = (*table3_history.IDENTITY_FIELDS, "member_name", "fragment_position",
           "fragment_record_position", "record_native_id")
    old = _legacy_bundle(tmp_path / "old", [
        {**row, "source_position": {name: row[name] for name in key}}
        for row in table3_history.historical_records(body, expected_sha256=sha256, release_point=release_point)
    ], table3_history.POLICY)
    replay = tmp_path / "replay"
    table3_history.replay(source, replay, expected_sha256=sha256, release_point=release_point)
    _same_table(replay / old.name, old, "id")
    for label, candidate in (("night-one", old.parent), ("night-two", tmp_path / "night-one" / "generation")):
        output = tmp_path / label
        result = table3_history.prepare_generation(
            source, output, candidate=candidate, expected_sha256=sha256, release_point=release_point)
        _same_table(Path(result["generation"]) / old.name, old, "id")
        assert result["reused_candidate"] and receipt_files(output) == []
    assert receipt_files(replay) == []


def test_crs_native_metadata_and_both_file_priors_reuse_exact_text(tmp_path, monkeypatch):
    selected = qualified()
    _, rows = capture(tmp_path, selected)
    # Reusing the same observation carries the release that processed it.
    rows[0]["provider_version"] = "0.85.0+readers.receipt.era"
    old = _legacy_bundle(tmp_path / "old", rows, crs.POLICY)
    metadata_path = tmp_path / "crs_reports.parquet"
    schema = GOV_SCHEMAS["crs_reports"].with_metadata({
        CRS_DETAIL_WITNESSES_METADATA: encode_kv_json({
            f"{selected['report_id']}@{selected['update_date']}": selected["detail_witness_json"],
        }),
    })
    metadata_row = map_subject("crs_reports", selected)
    pq.write_table(pa.Table.from_pylist([metadata_row], schema=schema), metadata_path)
    monkeypatch.setattr(crs, "extract_text", lambda *_: pytest.fail("Previously completed text was extracted twice"))
    prior = old.parent
    for label in ("night-one", "night-two"):
        prepared = crs_file_preparation.prepare_crs_report_files(
            metadata_path, reports=["RL12345"], latest=True, subject_sha256=crs_file_preparation._sha(metadata_path),
            prior_bundle=prior, prior_subject_sha256=crs_file_preparation._sha(prior / crs.KEY),
        )
        output = tmp_path / label
        result = crs.build_crs_report_files(output, prepared["selection"]["reports"], prior_bundle=prior)
        prior = Path(result["generation_directory"])
        _same_table(prior / crs.KEY, old, *crs.POLICY.identity_fields)
        assert result["requests"] == 0 and result["reused_text"] == 1
        assert "etlReceipts" not in verify_generation(prior).root["spec"]
        assert receipt_files(output) == []


@pytest.mark.parametrize("family,dataset", FAMILIES.items())
def test_stale_pin_refuses_before_inputs_or_build(tmp_path, monkeypatch, family, dataset):
    snapshot = publication.empty_index()
    entry: dict[str, Any] = _family_entry(family, dataset + ".parquet", seed="stale-pin", column_count=1)
    entry["etlReceipts"] = {
        **entry["tables"][dataset + ".parquet"], "key": "etl_receipts.parquet",
        "datasets": [dataset], "generationId": "receipted",
    }
    snapshot["families"][family] = entry
    index_path = tmp_path / "publication.v2.json"
    index_path.write_text(json.dumps(snapshot))
    _pin_prior(monkeypatch, dataset, family, {"artifactDigest": "sha256:" + "0" * 64})
    monkeypatch.setattr(publication, "snapshot", lambda _: nullcontext(snapshot))
    monkeypatch.setenv("R2_PUBLIC_URL", BASE)
    output = tmp_path / "refused"
    with pytest.raises(publication.PublicationError, match="pin the live generation"):
        if family == "courtlistener":
            CourtListenerRollup(output_dir=output, skip_upload=True).run()
        elif family == "court-docket-groups":
            CourtDocketGroupsRollup(native_sha256="a" * 64, edition="2026-06-30", output_dir=output).run()
        elif family == pdf.FAMILY:
            pdf.prepare_captured_opinions(output, [case()], read_snapshot=snapshot, public_url=BASE)
        elif family == table3_history.FAMILY:
            table3_history.prepare_generation(tmp_path / "missing.zip", output,
                expected_sha256="sha256:" + "a" * 64, release_point="119-73", read_snapshot=snapshot)
        else:
            crs.build_crs_report_files(output, [qualified()], prior_bundle=tmp_path / "missing", read_index=index_path)
    assert not list(output.rglob("*.parquet"))
