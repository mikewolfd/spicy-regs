"""Offline native approvals tests. Title cases adapted from Eugene Kim's civictechdc/spicy-regs #230."""

from __future__ import annotations

import hashlib
import json
import tomllib
from datetime import date
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import yaml

from spicy_regs import data_dictionary, mcp_server, odcs_contracts, table_joins
from spicy_regs.generations import verify_generation
from spicy_regs.pipelines.rollups.state_program_approvals import StateProgramApprovalsRollup
from spicy_regs.sources import publication
from spicy_regs.transforms import build_state_program_approvals as mod
from spicy_regs.transforms.build_federal_register_bodies import SCHEMA as BODY_SCHEMA
from spicy_regs.transforms.regulations_shape import subject_schema
from spicy_regs.transforms.state_programs import extract_citations, program_for, states_in_title
from tests.generation_fakes import Store

# -- State matching -----------------------------------------------------------


@pytest.mark.parametrize(
    "title, expected",
    [
        ("Air Plan Approval; Virginia; Definition of Volatile Organic Compound", ["VA"]),
        ("Air Plan Approval; West Virginia; Regional Haze", ["WV"]),
        (
            "Approval and Promulgation of Air Quality Implementation Plans; District of Columbia, Maryland, "
            "and Virginia; Attainment Demonstration",
            ["DC", "MD", "VA"],
        ),
        ("State Implementation Plans; States of Arizona, California, and Nevada; Correction", ["AZ", "CA", "NV"]),
        ("Approval of Air Quality Implementation Plans; State of Utah; Logan, Utah-Idaho PM2.5", ["UT"]),
        ("Air Plan Approval; FL; GA; KY: Definition of Chemical Process Plants", ["FL", "GA", "KY"]),
        ("Air Plan Approval; NC; Miscellaneous NSR Revisions", ["NC"]),
        ("Air Plan Approval; ID, Updates to Incorporations by Reference", ["ID"]),
        ("Air Plan Approval; OR; Regional Haze Plan", ["OR"]),
        ("Approval of State Plans for Designated Facilities; City of Memphis, TN; Hospital Incinerators", ["TN"]),
        # No segment: first mention wins.
        ("Revisions to the California State Implementation Plan, South Coast AQMD", ["CA"]),
        ("Virginia Regulatory Program", ["VA"]),
        ("Approval and Promulgation of Implementation Plans Kentucky: 1-Hour Ozone Maintenance Plan", ["KY"]),
        # Area and company names don't add states.
        (
            "Air Plan Approval; Indiana; Redesignation of the Indiana Portion of the Cincinnati, "
            "Ohio-Kentucky-Indiana Area",
            ["IN"],
        ),
        ("Air Plan Approval; Virginia; Source-Specific Permits in the Metropolitan Washington Area", ["VA"]),
        ("Air Plan Approval; Virginia; Opacity Limit for Dryer Stacks at Georgia-Pacific Corporation", ["VA"]),
        ("Determination of Attainment; Washington, DC-MD-VA Nonattainment Area", ["DC"]),
        ("Ozone Maintenance Plan for the Kansas City Area, Missouri", ["MO"]),
        ("Air Plan Approval; Washington; Spokane Carbon Monoxide", ["WA"]),
        # National rules name no state.
        ("Finding of Failure To Submit State Implementation Plans for the 2015 Ozone NAAQS", []),
        ("", []),
        (None, []),
    ],
)
def test_states_in_title(title, expected):
    assert states_in_title(title) == expected


@pytest.mark.parametrize(
    "title,part,expected",
    [(40, "271", "rcra"), (30, "946", "smcra"), (29, "1952", "osha_state_plan"), (40, "052", "sip")],
)
def test_first_qualifying_reference_in_publisher_order(title, part, expected):
    refs = [
        {"title": 33, "part": "165"},
        {"title": 40, "part": "52a"},
        {"title": 40, "part": None},
        {"title": title, "part": part},
        {"title": 40, "part": "70"},
    ]
    assert program_for(refs) == (expected, title, part, 3)


def _digest(data: bytes):
    return "sha256:" + hashlib.sha256(data).hexdigest()


def _document(day: str = "2026-04-23", **changes):
    return {
        "document_number": "2026-07885",
        "publication_date": day,
        "document_type": "Rule",
        "title": "Air Plan Approval; Virginia; General definitions",
        "action": "Final rule.",
        "html_url": f"https://example.org/{day}",
        "source_sha256": _digest(day.encode()),
        "docket_ids": ["Docket A", "Docket A", None],
        "cfr_references": [{"title": 40, "part": "81"}, {"title": 40, "part": "52"}, {"title": 40, "part": "70"}],
        **changes,
    }


def _body(doc: dict, text: str | None = "No references.", **changes):
    return {
        "document_number": doc["document_number"],
        "publication_date": date.fromisoformat(doc["publication_date"]),
        "source_record_id": f"{doc['document_number']}@{doc['publication_date']}",
        "document_type": doc["document_type"],
        "title": doc["title"],
        "significant": True,
        "body_status": "acquired",
        "body_text": text,
        "body_sha256": _digest(b"raw") if text else None,
        "text_sha256": _digest(text.encode()) if text else None,
        **changes,
    }


def _inputs(directory: Path, documents: list, bodies: list):
    pq.write_table(
        pa.Table.from_pylist(documents, schema=subject_schema("federal_register")), directory / mod.INPUTS[0]
    )
    pq.write_table(pa.Table.from_pylist(bodies, schema=BODY_SCHEMA), directory / mod.INPUTS[1], row_group_size=1)


def _build(directory: Path):
    return pq.read_table(mod.build_state_program_approvals(directory)).to_pylist()


def test_native_dated_identity_changed_text_and_proposal_retained(tmp_path):
    final = _document()
    proposal = _document("2025-05-09", document_type="Proposed Rule", action="Proposed rule.", docket_ids=[])
    body = _body(final, "9 VAC 5-10-20 and 9VAC5-10-20. The revision became effective on April 11, 2024.")
    _inputs(tmp_path, [proposal, final], [body, _body(proposal)])
    rule, proposed = _build(tmp_path)
    assert rule["source_record_id"] == "2026-07885@2026-04-23"
    assert rule["source_sha256"] == final["source_sha256"]
    assert rule["html_url"] == final["html_url"]
    assert (rule["body_sha256"], rule["text_sha256"]) == (body["body_sha256"], body["text_sha256"])
    assert (rule["program"], rule["cfr_title"], rule["cfr_part"], rule["cfr_position"]) == ("sip", 40, "52", 1)
    assert rule["state_citations"] == ["9VAC5-10-20"]
    assert rule["state_effective_date"] == date(2024, 4, 11)
    assert rule["docket_ids"] == ["Docket A", "Docket A", None]
    assert proposed["docket_ids"] == []
    assert proposed["publication_date"] == date(2025, 5, 9)
    assert proposed["document_type"] == "Proposed Rule"
    assert proposed["action"] == "Proposed rule."
    assert proposed["citation_status"] == "parsed" and proposed["state_citations"] == []
    assert proposed["state_effective_date"] is None
    _inputs(tmp_path, [final], [_body(final, "Now 9VAC5-140. This became effective on May 3, 2026.")])
    [changed] = _build(tmp_path)
    assert changed["state_citations"] == ["9VAC5-140"] and changed["state_effective_date"] is None


def test_multi_jurisdiction_disambiguates_citations_and_omits_unattributable_dates(tmp_path):
    doc = _document(
        title="Air Plan Disapproval; District of Columbia, Maryland and Virginia; Virginia", docket_ids=None
    )
    text = "9VAC5-140. (COMAR) 26.11.08.10A and COMAR 26.11.08.01. The revision became effective on May 1, 2020."
    _inputs(tmp_path, [doc], [_body(doc, text)])
    dc, md, va = _build(tmp_path)
    assert [r["jurisdiction"] for r in (dc, md, va)] == ["DC", "MD", "VA"]
    assert dc["citation_status"] == "unsupported_jurisdiction" and dc["state_citations"] is None
    assert md["state_citations"] == ["COMAR 26.11.08.01", "COMAR 26.11.08.10A"]
    assert va["state_citations"] == ["9VAC5-140"]
    assert all(r["state_effective_date"] is None and r["docket_ids"] is None for r in (dc, md, va))
    assert extract_citations("MD", "(COMAR)\n26.11.08.11") == []


@pytest.mark.parametrize("status", ["refused", "missing_locator"])
def test_unavailable_and_refused_are_distinct_from_parsed_empty(tmp_path, status):
    docs = [_document("2025-05-09"), _document()]
    _inputs(tmp_path, docs, [_body(docs[0], None, body_status=status, body_failure_reason="Reason given")])
    missing, failure = _build(tmp_path)
    assert missing["citation_status"] == "body_not_held" and missing["state_citations"] is None
    assert failure["citation_status"] == status and failure["state_citations"] is None
    assert failure["body_failure_reason"] == "Reason given"


def test_ignores_non_programs_and_non_rule_types_and_avoids_unrelated_payloads(tmp_path, monkeypatch):
    docs = [
        _document(document_type="Notice"),
        _document(cfr_references=None),
        _document(cfr_references=[]),
        _document(cfr_references=[{"title": 40, "part": "52a"}]),
        _document(cfr_references=[{"title": 33, "part": "165"}]),
        _document(title="National Air Plan"),
    ]
    doc = _document(cfr_references=[{"title": 40, "part": "271"}])
    _inputs(
        tmp_path,
        [*docs, doc],
        [
            _body(_document("2025-05-09"), "9VAC5-10-20"),
            _body(doc, "The EPA approval became effective on November 10, 2025."),
        ],
    )
    read = pq.ParquetFile.read_row_group
    payload_groups = []

    def observe(self, i, *, columns):
        if "body_text" in columns:
            payload_groups.append(i)
        return read(self, i, columns=columns)

    monkeypatch.setattr(pq.ParquetFile, "read_row_group", observe)
    [row] = _build(tmp_path)
    assert row["program"] == "rcra" and row["state_effective_date"] is None
    assert payload_groups == [1]
    _inputs(tmp_path, docs, [])
    assert _build(tmp_path) == []
    assert pq.read_schema(tmp_path / mod.OUTPUT).equals(mod.SCHEMA)


def test_invalid_or_missing_inputs_do_not_replace_a_good_table(tmp_path):
    doc = _document()
    body = _body(doc)
    _inputs(tmp_path, [doc], [body])
    table = mod.build_state_program_approvals(tmp_path)
    before = table.read_bytes()
    for documents, bodies, error in [
        ([doc, doc], [], "Repeated dated Federal Register candidate"),
        ([doc], [body, body], "Repeated dated Federal Register body"),
        ([doc], [_body(doc, source_record_id="wrong")], "Body identity"),
        ([doc], [_body(doc, document_type="Proposed Rule")], "Body identity"),
        ([doc], [_body(doc, None)], "Incomplete acquired body"),
        ([doc], [_body(doc, text_sha256=_digest(b"stale"))], "Text digest mismatch"),
    ]:
        _inputs(tmp_path, documents, bodies)
        with pytest.raises(ValueError, match=error):
            _build(tmp_path)
        assert table.read_bytes() == before
    legacy = pa.Table.from_pylist([body], schema=BODY_SCHEMA)
    pq.write_table(
        legacy.set_column(1, "publication_date", [pa.array([doc["publication_date"]])]), tmp_path / mod.INPUTS[1]
    )
    with pytest.raises(ValueError, match="Incompatible .*publication_date"):
        _build(tmp_path)
    assert table.read_bytes() == before
    (tmp_path / mod.INPUTS[1]).unlink()
    with pytest.raises(FileNotFoundError):
        _build(tmp_path)
    assert table.read_bytes() == before


def test_generation_pins_both_inputs_and_registers_dated_links(tmp_path):
    _inputs(tmp_path, [_document()], [])
    StateProgramApprovalsRollup(output_dir=tmp_path, skip_upload=True).run()
    [generation] = (tmp_path / "generations").iterdir()
    assert verify_generation(generation).root["spec"]["parents"] == {
        key: {"sha256": _digest((tmp_path / key).read_bytes()), "byteSize": (tmp_path / key).stat().st_size}
        for key in mod.INPUTS
    }
    index = publication.publish_generation(
        generation, client=Store(), bucket="fixture", prior_index=publication.empty_index()
    )
    assert list(index["families"][mod.FAMILY]["tables"]) == [mod.OUTPUT]
    assert mod.TABLE in mcp_server.TABLES and mod.TABLE in data_dictionary.MCP_QUERYABLE
    loaded = odcs_contracts.load_enrolled_family_contract(mod.FAMILY)
    assert loaded is not None
    contract, _ = loaded
    odcs_contracts.verify_parquet_schema_parity(
        {mod.TABLE: contract["schema"][0]}, {mod.TABLE: generation / mod.OUTPUT}
    )
    joins = [j for j in table_joins.JOINS if j.child == mod.TABLE]
    # Not federal_register_document_bodies: the bodies selected are significant rules since 2021, and no approval is one.
    assert {j.parent for j in joins} == {
        "federal_register",
        "federal_register_documents",
        "federal_register_cfr_references",
    }
    assert all(j.child_columns[:2] == j.parent_columns[:2] == ("document_number", "publication_date") for j in joins)
    repo = Path(__file__).resolve().parents[1]
    scripts = tomllib.loads((repo / "pyproject.toml").read_text())["project"]["scripts"]
    command = f"run-rollup-{mod.FAMILY}"
    assert scripts[command] == "spicy_regs.pipelines.rollups.state_program_approvals:app"
    workflow = yaml.safe_load((repo / ".github/workflows" / f"rollup-{mod.FAMILY}.yml").read_text())
    assert workflow["jobs"]["run"]["with"]["command"] == command


@pytest.fixture
def enrolled_families(monkeypatch):
    # Rulemaking reads the other four inputs from the same publication index.
    old = ("dockets", "documents", "federal-register", "federal-register-bodies",
           "fr-docket-links", "rulemaking", "unified-agenda")
    enrolled = tuple(sorted((*old, mod.FAMILY)))
    monkeypatch.setattr(odcs_contracts, "FAMILY_TABLES", {f: odcs_contracts.FAMILY_TABLES[f] for f in enrolled})
    return old, enrolled


def _seed_approvals(server, families):
    """Give the approvals artifact real parent pins and its own canonical digest."""
    from rulespec_artifacts import canonical_json_bytes, expected_artifact_digest
    from tests.test_ddk_bridge import _seed_pilot_subset_bucket

    _seed_pilot_subset_bucket(server, families=families)
    index = json.loads(server.objects[publication.INDEX_V2_KEY])
    entry = index["families"][mod.FAMILY]
    parents = {k: publication.table_pin(index, k) for k in mod.INPUTS}
    root = {"logicalId": entry["logicalId"], "inputs": [], "spec": {"family": mod.FAMILY, "parents": parents}}
    digest = expected_artifact_digest(root)
    root["artifactDigest"] = entry["artifactDigest"] = digest
    previous = entry["prefix"]
    prefix = entry["prefix"] = f"generations/{mod.FAMILY}/{digest.split(':')[1]}"
    server.seed(f"{prefix}/artifact.json", canonical_json_bytes(root))
    server.seed(f"{prefix}/{mod.OUTPUT}", server.objects[f"{previous}/{mod.OUTPUT}"])
    server.seed(publication.INDEX_V2_KEY, json.dumps(index).encode())


def test_full_ddk_publication_before_and_after_first_approvals_release(enrolled_families):
    from spicy_regs import ddk_bridge as bridge
    from tests.test_ddk_bridge import _LoopbackR2Server, _seed_pilot_subset_bucket

    old, enrolled = enrolled_families
    auto = bridge._parse_families_arg(["all"])
    with _LoopbackR2Server() as server:
        options: dict[str, Any] = dict(public_base_url=server.base_url, allow_insecure_http=True)
        _seed_pilot_subset_bucket(server, families=old)
        assert bridge.collect_pilot_external_tables(families=auto, **options).families == old
        with pytest.raises(bridge.BridgeError, match="missing from"):
            bridge.collect_pilot_external_tables(families=[mod.FAMILY], **options)
        with pytest.raises(bridge.BridgeError, match="Full cohort"):
            bridge.collect_pilot_external_tables(families=enrolled, **options)

        _seed_approvals(server, enrolled)
        selected = bridge.collect_pilot_external_tables(families=auto, **options)
        assert selected.families == enrolled
        assert mod.TABLE in selected.declared_schemas
        index = json.loads(server.objects[publication.INDEX_V2_KEY])
        for name in mod.INPUTS:
            owner = selected.rollup_inputs[mod.FAMILY][name]["family"]
            table = index["families"][owner]["tables"][name]
            old_sha = table["sha256"]
            table["sha256"] = "sha256:" + "f" * 64
            server.seed(publication.INDEX_V2_KEY, json.dumps(index).encode())
            with pytest.raises(bridge.BridgeError, match=f"stale or invalid input {name}"):
                bridge.collect_pilot_external_tables(families=auto, verify_artifact_roots=False, **options)
            table["sha256"] = old_sha
        index["families"][mod.FAMILY]["tables"] = {}
        server.seed(publication.INDEX_V2_KEY, json.dumps(index).encode())
        with pytest.raises(bridge.BridgeError, match="Full cohort"):
            bridge.collect_pilot_external_tables(families=auto, **options)
        _seed_pilot_subset_bucket(server, families=(mod.FAMILY, "rulemaking"))
        with pytest.raises(bridge.BridgeError, match="Full cohort"):
            bridge.collect_pilot_external_tables(families=auto, **options)


def test_ddk_readback_uses_pinned_release_after_publication_advances(enrolled_families):
    pytest.importorskip("ddk")
    from spicy_regs import ddk_bridge as bridge
    from tests.test_ddk_bridge import _LoopbackR2Server, _seed_pilot_subset_bucket

    old, enrolled = enrolled_families
    with _LoopbackR2Server() as server:
        _seed_pilot_subset_bucket(server, families=old)
        options: dict[str, Any] = dict(public_base_url=server.base_url, allow_insecure_http=True, families=("all",))
        adapter = bridge.Boto3BridgeStorageAdapter(server, bucket="spicy-regs")
        published = bridge.publish_bridge(
            storage=adapter, expected_prior_release_id="none", purge_pointer_cache=False, **options
        )
        _seed_approvals(server, enrolled)
        for full in (False, True):
            read = bridge.verify_live_bridge_readback(**options, verify_member_bytes=full)
            assert read["release_id"] == published["release_id"]
            assert mod.TABLE not in read["verified_schemas"]
        upgraded = bridge.publish_bridge(
            storage=adapter, expected_prior_release_id=published["release_id"], purge_pointer_cache=False, **options
        )
        read = bridge.verify_live_bridge_readback(**options)
        assert read["release_id"] == upgraded["release_id"]
        assert mod.TABLE in read["verified_schemas"]
        before = server.objects[bridge.BRIDGE_POINTER_KEY]
        with pytest.raises(bridge.BridgeError, match="previously published.*state_program_approvals"):
            bridge.publish_bridge(
                storage=adapter, purge_pointer_cache=False,
                public_base_url=server.base_url, allow_insecure_http=True, families=("dockets",),
            )
        assert server.objects[bridge.BRIDGE_POINTER_KEY] == before
        current = json.loads(server.objects[publication.INDEX_V2_KEY])
        del current["families"][mod.FAMILY]
        server.seed(publication.INDEX_V2_KEY, json.dumps(current).encode())
        for prior in ("auto", upgraded["release_id"]):
            with pytest.raises(bridge.BridgeError, match="previously published"):
                bridge.publish_bridge(
                    storage=adapter, expected_prior_release_id=prior, purge_pointer_cache=False, **options
                )
        assert server.objects[bridge.BRIDGE_POINTER_KEY] == before


def test_remote_approvals_cannot_use_bare_files_or_resume_unmanaged_parents(tmp_path, monkeypatch):
    from spicy_regs.pipelines.rollups.base import ResumeRefusedError

    monkeypatch.delenv("R2_PUBLIC_URL", raising=False)
    _inputs(tmp_path, [_document()], [])
    producer = StateProgramApprovalsRollup(output_dir=tmp_path, skip_upload=True)
    producer.run()
    [directory] = (tmp_path / "generations").iterdir()
    artifact = verify_generation(directory)
    monkeypatch.setenv("R2_PUBLIC_URL", "https://example.invalid")
    index = publication.empty_index()
    index["families"]["federal-register"] = {"tables": {mod.INPUTS[0]: {}}}
    with pytest.raises(RuntimeError, match="Missing selected federal-register-bodies"):
        producer._prime(tmp_path, index)
    with pytest.raises(ResumeRefusedError, match="retained candidate"):
        producer._validate_resumed_candidate(directory, artifact)
