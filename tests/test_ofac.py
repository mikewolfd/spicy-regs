"""Literal reviewed OFAC excerpts, retained history and ordinary exact-ID lookup."""

from copy import deepcopy
import hashlib
from io import BytesIO
import json
from typing import Any
from pathlib import Path
from xml.sax.saxutils import escape, quoteattr
from zipfile import ZipFile

import httpx
import pyarrow.parquet as pq
import pytest
from rulespec_artifacts import ArtifactPin

from spicy_regs import data_dictionary, mcp_server
from spicy_regs.explorer_metadata import build_bundle
from spicy_regs.pipelines import ofac as pipeline
from spicy_regs.sources import publication
from spicy_regs.transforms import build_ofac as module
from tests.generation_fakes import Store
from tests.private_evidence import assert_private_originals, private_receipt
from tests.published_paths import local_paths

FIXTURE = json.loads((Path(__file__).parent / "fixtures/ofac/enhanced-excerpts.json").read_text())
EXCERPTS = FIXTURE["samples"]


class Reader:
    """Admitted-reader test double with synthetic pins, not a complete real list."""

    def __init__(self, selected="sdn", *, records=None, observation="2026-10-20T18:00:00Z"):
        records = deepcopy(EXCERPTS[selected]["records"] if records is None else records)
        self.body = json.dumps(records).encode()
        digest = "sha256:" + hashlib.sha256(self.body + observation.encode()).hexdigest()
        self.pin = ArtifactPin("urn:test:ofac:" + digest[7:], digest)
        capture = {
            **{key: records[0]["source_locator"][key] for key in ("request_url", "response_sha256")},
            "response_sha256": "sha256:" + hashlib.sha256(self.body).hexdigest(),
            "observed_at": observation,
            "byte_size": len(self.body),
        }
        self.collection_outcome: dict[str, Any] = {
            "requestedScope": {
                "selected_list": selected, "capture": capture,
                "member_name": records[0]["source_locator"]["member_name"],
            },
            "failedRecordCount": 0, "discardedObservationCount": 0,
            "discoveredRecordCount": len(records), "publishedRecordCount": len(records),
        }
        self.records: list[dict[str, Any]] = []
        for record in records:
            record["source_locator"].update({key: capture[key] for key in ("response_sha256", "observed_at")})
            self.records.append({"sourceRecordId": record["id"], "record": record})
        self.iterations = 0

    def iter_records(self):
        self.iterations += 1
        yield from deepcopy(self.records)


def read(paths):
    return [pq.read_table(path).to_pylist() for path in paths]


def child(node, *path):
    for name in path:
        node = next(item for item in node["content"]
                    if isinstance(item, dict) and item["name"] == module.NAMESPACE + name)
    return node


def test_reviewed_ids_aliases_sparse_addresses_and_metadata(tmp_path):
    readers = [Reader("sdn"), Reader("consolidated")]
    paths = module.build_ofac(readers, tmp_path)
    (sdn, consolidated), snapshots, _ = read(paths)
    assert [reader.iterations for reader in readers] == [1, 1]
    assert [(row["entity_id"], row["identity_id"]) for row in (sdn, consolidated)] == [
        ("36", "4375"), ("9640", "1979"),
    ]
    assert json.loads(sdn["primary_names_json"]) == ["AEROCARIBBEAN AIRLINES"]
    assert json.loads(consolidated["primary_names_json"]) == ["ABU TEIR, Mohammed"]
    assert "AERO-CARIBBEAN" in sdn["names_json"]
    assert "ABOU TAYR, Mohammad Mahmoud" in consolidated["names_json"]
    assert "Non-SDN Palestinian Legislative Council List" in consolidated["list_memberships_json"]
    assert "Reject" in consolidated["sanction_types_json"] and "CUBA" in sdn["programs_json"]
    # The original empty address has primary/script fields but no country or parts.
    address = json.loads(consolidated["addresses_json"])[0]
    assert "country" not in json.dumps(address) and "Latin" in json.dumps(address)
    assert "1951-01-01" in consolidated["features_json"] and "1951-12-31" in consolidated["features_json"]
    assert [row["data_as_of_raw"] for row in snapshots] == [
        "2026-10-15T00:00:00", "2026-10-19T00:00:00-04:00",
    ]
    for name, row, snapshot in zip(("sdn", "consolidated"), (sdn, consolidated), snapshots, strict=True):
        assert json.loads(row["raw_entity_json"]) == EXCERPTS[name]["records"][-1]["element"]
        assert snapshot["entity_count"] == 1 and len(json.loads(snapshot["raw_metadata_json"])) == 3
    assert all(pq.read_schema(path).equals(schema) for path, schema in zip(paths, module.SCHEMAS.values(), strict=True))


def test_unknown_metadata_and_entity_values_survive(tmp_path):
    records = deepcopy(EXCERPTS["sdn"]["records"])
    extension = {"name": "{urn:future}unknown", "attributes": [["code", "0012"]],
                 "namespace_declarations": [["f", "urn:future"]], "path": [1, 4, 1, 99],
                 "content": [" leading ", {"name": "{urn:future}value", "attributes": [],
                                          "namespace_declarations": [], "path": [1, 4, 1, 99, 1],
                                          "content": ["repeat", "repeat"]}]}
    records[-1]["element"]["content"].append(extension)
    metadata = deepcopy(records[1])
    metadata["element"] = deepcopy(extension)
    metadata["kind"] = "extension"
    records.insert(2, metadata)
    rows, snapshots, _ = read(module.build_ofac([Reader(records=records)], tmp_path))
    assert json.loads(rows[0]["raw_entity_json"])["content"][-1] == extension
    assert json.loads(snapshots[0]["raw_metadata_json"])[2]["record"]["element"] == extension


def test_reviewed_document_number_and_typed_relationship_remain_literal(tmp_path):
    records = deepcopy(EXCERPTS["sdn"]["records"][:-1] + FIXTURE["deeper_sdn"]["records"])
    (company, related), _, _ = read(module.build_ofac([Reader(records=records)], tmp_path))
    assert company["entity_id"] == "906" and company["identity_id"] == "4267"
    document = child(json.loads(company["identifiers_json"])[0], "identityDocument")
    assert child(document, "documentNumber")["content"] == ["01074897"]
    assert child(document, "issuingCountry")["attributes"] == [["refId", "11211"]]
    assert related["entity_id"] == "2686"
    relation = child(json.loads(related["relationships_json"])[0], "relationship")
    assert relation["attributes"] == [["id", "6659"]]
    assert child(relation, "type")["content"] == ["Acting for or on behalf of"]
    assert child(relation, "relatedEntity")["attributes"] == [["entityId", "4697"]]
    assert child(relation, "relatedEntity")["content"] == ["HIZBALLAH"]
    assert json.loads(company["raw_entity_json"]) == FIXTURE["deeper_sdn"]["records"][0]["element"]
    assert json.loads(related["raw_entity_json"]) == module._scrub_individual_entity(
        FIXTURE["deeper_sdn"]["records"][1]["element"]
    )
    assert related["entity_content_sha256"] != company["entity_content_sha256"]
    related_doc = child(json.loads(related["identifiers_json"])[0], "identityDocument")
    assert child(related_doc, "documentNumber")["content"] == [module.REDACTED_TEXT]


def test_refresh_add_change_and_absence_preserve_prior_observations(tmp_path):
    before = deepcopy(EXCERPTS["sdn"]["records"])
    removed = deepcopy(before[-1])
    removed["entity_id"] = "old"
    removed["element"]["attributes"] = [["id", "old"]]
    before.append(removed)
    after = deepcopy(EXCERPTS["sdn"]["records"])
    name = child(after[-1]["element"], "names", "name", "translations", "translation", "formattedFullName")
    name["content"] = ["CHANGED SOURCE NAME"]
    added = deepcopy(after[-1])
    added["entity_id"] = "new"
    added["element"]["attributes"] = [["id", "new"]]
    after.append(added)
    first = Reader(records=before)
    later = Reader(records=after, observation="2026-10-21T18:00:00Z")
    rows, snapshots, _ = read(module.build_ofac([first, later], tmp_path))
    assert [(row["snapshot_id"], row["entity_id"]) for row in rows] == [
        (first.pin.artifact_digest, "36"), (first.pin.artifact_digest, "old"),
        (later.pin.artifact_digest, "36"), (later.pin.artifact_digest, "new"),
    ]
    assert rows[0]["entity_content_sha256"] != rows[2]["entity_content_sha256"]
    assert len(snapshots) == 2 and "delisted" not in module.ENTITY_SCHEMA.names
    assert json.loads(rows[0]["primary_names_json"]) == ["AEROCARIBBEAN AIRLINES"]


def test_moving_entity_position_does_not_claim_content_change(tmp_path):
    def move(node):
        node["path"] = [9, *node["path"]]
        for item in node["content"]:
            if isinstance(item, dict):
                move(item)

    shifted = deepcopy(EXCERPTS["sdn"]["records"])
    move(shifted[-1]["element"])
    rows, _, _ = read(module.build_ofac([
        Reader(), Reader(records=shifted, observation="2026-10-21T18:00:00Z"),
    ], tmp_path))
    assert rows[0]["entity_content_sha256"] == rows[1]["entity_content_sha256"]
    assert rows[0]["raw_entity_json"] != rows[1]["raw_entity_json"]


@pytest.mark.parametrize("defect", [
    "failed", "discarded", "short", "duplicate_entity", "capture", "identity", "scalar", "duplicate_release",
])
def test_refusal_does_not_publish_partial_tables(tmp_path, defect):
    reader = Reader()
    readers = [reader]
    if defect == "failed":
        reader.collection_outcome["failedRecordCount"] = 1
    elif defect == "discarded":
        reader.collection_outcome["discardedObservationCount"] = 1
    elif defect == "short":
        reader.records.pop()
    elif defect == "duplicate_entity":
        reader.records.append(deepcopy(reader.records[-1]))
        reader.collection_outcome.update(discoveredRecordCount=5, publishedRecordCount=5)
    elif defect == "capture":
        reader.records[-1]["record"]["source_locator"]["member_name"] = "wrong.xml"
    elif defect == "identity":
        reader.records[-1]["record"]["identity_id"] = "other"
    elif defect == "scalar":
        node = child(reader.records[-1]["record"]["element"], "generalInfo")
        node["content"].append(deepcopy(child(node, "entityType")))
    else:
        readers.append(reader)
    with pytest.raises(ValueError):
        module.build_ofac(readers, tmp_path)
    assert not list(tmp_path.glob("*.parquet"))


def test_stream_failure_and_fresh_output_boundary(tmp_path):
    class Broken(Reader):
        def iter_records(self):
            yield from self.records
            raise OSError("source stream failed")

    with pytest.raises(OSError, match="source stream failed"):
        module.build_ofac([Broken()], tmp_path)
    assert not list(tmp_path.glob("*.parquet"))
    paths = module.build_ofac([Reader()], tmp_path)
    before = [path.read_bytes() for path in paths]
    with pytest.raises(ValueError, match="fresh"):
        module.build_ofac([Reader("consolidated")], tmp_path)
    assert [path.read_bytes() for path in paths] == before


def test_explicit_empty_snapshot_retains_metadata_and_typed_tables(tmp_path):
    records = EXCERPTS["sdn"]["records"][:-1]
    paths = module.build_ofac([Reader(records=records)], tmp_path)
    rows, snapshots, feins = read(paths)
    assert feins == []
    assert rows == [] and snapshots[0]["entity_count"] == 0
    assert pq.read_schema(paths[0]).equals(module.ENTITY_SCHEMA)


def test_ordinary_publication_metadata_and_exact_identifier_lookup(tmp_path, monkeypatch):
    reader = Reader()
    archive = tmp_path / "fixture.zip"
    archive.write_bytes(reader.body)
    ref = reader.collection_outcome["requestedScope"]["capture"]["response_sha256"]
    output = tmp_path / "build"
    artifact, evidence = pipeline.build([reader], output, archives={ref: archive})
    assert_private_originals(evidence)
    index = publication.publish_generation(
        output / "generation", client=Store(), bucket="fixture",
        prior_index=publication.empty_index(), evidence_directories=(evidence,),
    )
    assert index["families"]["ofac-sanctions"]["artifactDigest"] == artifact.pin.artifact_digest
    metadata = build_bundle(index)
    for name in module.SCHEMAS:
        entry = metadata["tables"][name]
        assert entry["metadataStatus"] == entry["sourceStatus"] == "documented"
        assert entry["sources"][0]["id"] == "ofac"
        assert name in data_dictionary.expected_schemas()
    monkeypatch.setattr(mcp_server, "DATA_DIR", output / "generation")
    with mcp_server._build_connection() as connection:
        actual = connection.execute("""
            SELECT e.entity_id, e.identity_id, e.primary_names_json, s.data_as_of_raw,
                   json_extract_string(e.source_locator_json, '$.source_xpath')
            FROM ofac_entity_observations e JOIN ofac_snapshots s USING(snapshot_id, selected_list)
            WHERE e.selected_list='sdn' AND e.entity_id='36'
        """).fetchall()
    assert actual == [("36", "4375", '["AEROCARIBBEAN AIRLINES"]', "2026-10-15T00:00:00", "/*[1]/*[4]/*[1]")]


def test_changed_archive_refuses_before_table_or_generation(tmp_path):
    reader = Reader()
    archive = tmp_path / "changed.zip"
    archive.write_bytes(b"!" * len(reader.body))
    ref = reader.collection_outcome["requestedScope"]["capture"]["response_sha256"]
    output = tmp_path / "build"
    with pytest.raises(ValueError, match="digest"):
        pipeline.build([reader], output, archives={ref: archive})
    assert not list(output.glob("*.parquet")) and not (output / "generation").exists()


@pytest.mark.parametrize("blocked_output", [0, 1, 2])
def test_concurrent_output_is_preserved_and_install_can_retry(tmp_path, monkeypatch, blocked_output):
    targets = [tmp_path / f"{table}.parquet" for table in module.SCHEMAS]
    unrelated = tmp_path / "owner-notes"
    unrelated.write_bytes(b"unrelated")
    write_rows = module.write_rows

    def reserve_destination_after_staging(rows, path, schema, **kwargs):
        staged = write_rows(rows, path, schema, **kwargs)
        if path.name == targets[-1].name:
            targets[blocked_output].write_bytes(b"foreign")
        return staged

    with monkeypatch.context() as patch:
        patch.setattr(module, "write_rows", reserve_destination_after_staging)
        with pytest.raises(FileExistsError):
            module.build_ofac([Reader()], tmp_path)
    assert targets[blocked_output].read_bytes() == b"foreign"
    assert [target for target in targets if target.exists()] == [targets[blocked_output]]
    assert unrelated.read_bytes() == b"unrelated"
    targets[blocked_output].unlink()
    entities, snapshots, _ = read(module.build_ofac([Reader()], tmp_path))
    assert entities and snapshots[0]["entity_count"] == len(entities)
    assert unrelated.read_bytes() == b"unrelated"


def _xml(node):
    """One fixture element as XML in the export's default namespace."""
    name = node["name"].removeprefix(module.NAMESPACE)
    attributes = "".join(f" {key}={quoteattr(value)}" for key, value in node["attributes"])
    body = "".join(escape(item) if isinstance(item, str) else _xml(item) for item in node["content"])
    return f"<{name}{attributes}>{body}</{name}>"


def _el(tag: str, content: list[Any], attrs: list[list[str]] | None = None) -> dict[str, Any]:
    return {
        "name": module.NAMESPACE + tag,
        "attributes": attrs or [],
        "namespace_declarations": [],
        "path": [1],
        "content": content,
    }


def _sensitive_sections() -> list[dict[str, Any]]:
    return [
        _el("addresses", [
            _el("address", [
                _el("country", ["United States"], [["refId", "11001"]]),
                _el("translations", [
                    _el("translation", [
                        _el("addressParts", [
                            _el("addressPart", [_el("type", ["ADDRESS1"]), _el("value", ["123 Main St Apt 4B"])]),
                            _el("addressPart", [_el("type", ["ADDRESS2"]), _el("value", ["Floor 2"])]),
                            _el("addressPart", [_el("type", ["CITY"]), _el("value", ["Anytown"])]),
                        ]),
                    ]),
                ]),
            ]),
        ]),
        _el("identityDocuments", [
            _el("identityDocument", [
                _el("type", ["US SSN"]),
                _el("documentNumber", ["000-00-0000"]),
                _el("comments", ["Synthetic doc note SSN001"]),
            ]),
            _el("identityDocument", [_el("type", ["Driver's License No."]), _el("documentNumber", ["DL0000000"])]),
            _el("identityDocument", [
                _el("type", ["Passport"]),
                _el("documentNumber", ["P00000000"]),
                _el("idFeatures", [
                    _el("idFeature", ["Birthdate: 15 Mar 1980"], [["id", "43"], ["featureVersionId", "4196"]]),
                    _el("idFeature", [
                        _el("type", ["Issue Date"]),
                        _el("value", ["1980-03-15"]),
                        _el("valueDate", [_el("fromDateBegin", ["1980-03-15"])]),
                        _el("comments", ["Synthetic passport feature note"]),
                    ]),
                ]),
            ]),
            _el("identityDocument", [_el("type", ["C.U.R.P."]), _el("documentNumber", ["XXXX800315HDFXXX00"])]),
            _el("identityDocument", [_el("type", ["R.F.C."]), _el("documentNumber", ["XXXX800315XX0"])]),
            _el("identityDocument", [_el("type", ["D.N.I."]), _el("documentNumber", ["00.000.000"])]),
            _el("identityDocument", [_el("type", ["VisaNumberID"]), _el("documentNumber", ["V00000000"])]),
            _el("identityDocument", [_el("type", ["Unknown Future Personal Permit"]), _el("documentNumber", ["UNK-999999"])]),
        ]),
        _el("features", [
            _el("feature", [
                _el("type", ["Birthdate"], [["featureTypeId", "8"]]),
                _el("value", ["15 Mar 1980"]),
                _el("valueDate", [
                    _el("fromDateBegin", ["1980-03-15T00:00:00"]),
                    _el("fromDateEnd", ["1980-03-15T00:00:00"]),
                    _el("toDateBegin", ["1980-03-15T00:00:00"]),
                    _el("toDateEnd", ["1980-03-15T00:00:00"]),
                    _el("isApproximate", ["false"]),
                ]),
                _el("comments", ["Born March 15 in synthetic comment"]),
            ]),
            _el("feature", [
                _el("type", ["Passport Details"]),
                _el("value", ["P00000000"]),
            ]),
            _el("feature", [
                _el("type", ["Email Address"], [["featureTypeId", "21"]]),
                _el("value", ["person@example.invalid"]),
            ]),
            _el("feature", [
                _el("type", ["Phone Number"], [["featureTypeId", "524"]]),
                _el("value", ["+1-555-0100"]),
            ]),
            _el("feature", [
                _el("type", ["Notes"]),
                _el("value", ["Listed with synthetic SSN 000-00-0000"]),
            ]),
        ]),
    ]


def test_individual_pii_scrubbed_while_entity_vessel_aircraft_stay_intact(tmp_path):
    base = deepcopy(EXCERPTS["sdn"]["records"][:-1])
    entities = []
    for entity_id, identity_id, kind_label, kind_ref in (
        ("9001", "19001", "Individual", "600"),
        ("9002", "19002", "Entity", "601"),
        ("9003", "19003", "Vessel", "602"),
        ("9004", "19004", "Aircraft", "91120"),
    ):
        rec = deepcopy(EXCERPTS["sdn"]["records"][-1])
        rec["id"] = f"ofac:sdn:synthetic:{entity_id}"
        rec["entity_id"] = entity_id
        rec["identity_id"] = identity_id
        rec["element"]["attributes"] = [["id", entity_id]]
        rec["element"]["content"] = [
            _el("generalInfo", [
                _el("identityId", [identity_id]),
                _el("entityType", [kind_label], [["refId", kind_ref]]),
                _el("remarks", ["Synthetic remark ref 1980-03-15 person@example.invalid"]),
            ]),
            _el("sanctionsPrograms", [_el("sanctionsProgram", ["TEST-PROG"])]),
            _el("names", [
                _el("name", [
                    _el("isPrimary", ["true"]),
                    _el("translations", [
                        _el("translation", [
                            _el("isPrimary", ["true"]),
                            _el("formattedFullName", [f"SYNTHETIC {kind_label.upper()}"]),
                        ]),
                    ]),
                ]),
            ]),
            *_sensitive_sections(),
        ]
        entities.append(rec)

    rows, _, _ = read(module.build_ofac([Reader(records=base + entities)], tmp_path))
    by_id = {row["entity_id"]: row for row in rows}

    indiv = by_id["9001"]
    assert indiv["entity_id"] == "9001" and indiv["identity_id"] == "19001"
    assert json.loads(indiv["primary_names_json"]) == ["SYNTHETIC INDIVIDUAL"]
    assert "TEST-PROG" in indiv["programs_json"]
    assert "Anytown" in indiv["addresses_json"] and "United States" in indiv["addresses_json"]
    for col in ("identifiers_json", "features_json", "addresses_json", "raw_entity_json"):
        text = indiv[col]
        for secret in (
            "000-00-0000",
            "DL0000000",
            "P00000000",
            "XXXX800315HDFXXX00",
            "XXXX800315XX0",
            "00.000.000",
            "V00000000",
            "UNK-999999",
            "Synthetic doc note SSN001",
            "Synthetic passport feature note",
            "Born March 15 in synthetic comment",
            "Synthetic remark ref",
            "person@example.invalid",
            "+1-555-0100",
            "123 Main St Apt 4B",
            "Floor 2",
            "1980-03-15",
            "1980-03-15T00:00:00",
            "15 Mar 1980",
        ):
            assert secret not in text, f"{secret!r} leaked in {col}"
    assert "1980-01-01" in indiv["features_json"] and "1980-12-31" in indiv["features_json"]
    assert '"1980"' in indiv["features_json"]
    assert '"false"' in indiv["features_json"]
    assert "C.U.R.P." in indiv["identifiers_json"] and "Unknown Future Personal Permit" in indiv["identifiers_json"]
    assert f"Birthdate: {module.REDACTED_TEXT}" in indiv["identifiers_json"]
    assert module.REDACTED_TEXT in indiv["identifiers_json"]
    assert module.REDACTED_TEXT in indiv["addresses_json"]
    assert module.REDACTED_TEXT in indiv["raw_entity_json"]

    for non_person_id in ("9002", "9003", "9004"):
        row = by_id[non_person_id]
        assert "000-00-0000" in row["identifiers_json"]
        assert "DL0000000" in row["identifiers_json"]
        assert "P00000000" in row["identifiers_json"]
        assert "XXXX800315HDFXXX00" in row["identifiers_json"]
        assert "Synthetic passport feature note" in row["identifiers_json"]
        assert "person@example.invalid" in row["features_json"]
        assert "+1-555-0100" in row["features_json"]
        assert "123 Main St Apt 4B" in row["addresses_json"]
        assert "1980-03-15T00:00:00" in row["features_json"]
        assert "Synthetic remark ref" in row["raw_entity_json"]


def export_zip(selected="sdn"):
    """A small official-shaped export: the reviewed publication metadata and first entity of one list."""
    _root, metadata, _container, entity = EXCERPTS[selected]["records"]
    document = (f'<sanctionsData xmlns="{module.NAMESPACE[1:-1]}">{_xml(metadata["element"])}'
                f'<referenceValues/><entities>{_xml(entity["element"])}</entities></sanctionsData>')
    body = BytesIO()
    with ZipFile(body, "w") as archive:
        archive.writestr("SDN_ENHANCED.XML" if selected == "sdn" else "CONS_ENHANCED.XML", document)
    return body.getvalue()


def test_acquisition_refuses_a_descriptor_without_private_custody(tmp_path, monkeypatch):
    from spicy_regs.source_evidence import SourceEvidenceError

    def missing_original(*args, **kwargs):
        return {"response_sha256": "sha256:" + "a" * 64, "byte_size": 42}

    monkeypatch.setattr(pipeline, "download_original", missing_original)
    with pytest.raises(SourceEvidenceError, match="Missing private custody"):
        pipeline.acquire(["sdn"], tmp_path / "acquire")


def test_acquire_retains_the_export_in_raw_and_builds_from_its_capture(tmp_path, monkeypatch, capsys):
    """The ZIP lands in the raw archive bound to the official URL; the build reads it from there."""
    from spicy_docs.storage.raw_archive import CentralRawArchiveStore, iter_acquisition_receipts

    official = "https://sanctionslistservice.ofac.treas.gov/api/PublicationPreview/exports/SDN_ENHANCED.ZIP"
    signed = ("https://wc2h-sls-prod-public-published.s3.us-gov-west-1.amazonaws.com/Published/a/2026-11-09/b/"
              "SDN_ENHANCED.ZIP")
    archive = export_zip()
    digest = "sha256:" + hashlib.sha256(archive).hexdigest()
    requests = []

    def serve(request):
        requests.append(str(request.url).split("?")[0])
        if str(request.url) == official:
            return httpx.Response(302, headers={"location": signed + "?X-Amz-Signature=temporarysignature"})
        return httpx.Response(200, content=archive, headers={"content-type": "application/zip"})

    selection = pipeline.acquire(["sdn"], tmp_path / "acquire", transport=httpx.MockTransport(serve))
    assert requests == [official, signed]
    (scope,) = selection["releases"]
    assert scope["selected_list"] == "sdn" and scope["member_name"] == "SDN_ENHANCED.XML"
    assert {key: scope["capture"][key] for key in ("request_url", "response_sha256", "byte_size")} == {
        "request_url": official, "response_sha256": digest, "byte_size": len(archive)}
    raw = tmp_path / "central-raw"  # the archive every test is given
    assert CentralRawArchiveStore(raw, create=False).describe_blob(digest, len(archive))["encoding"] == "raw"
    receipts = [document for _path, document in iter_acquisition_receipts(raw)]
    files = [(row["source_url"], row.get("original_location"), row["sha256"])
             for document in receipts for row in document["files"]]
    # One receipt of the response as the redirect target sent it, one binding the same bytes to the official URL.
    assert sorted(files, key=lambda row: row[1] or "") == [
        (signed + "?X-Amz-Signature=<redacted>", None, digest[7:]), (official, official, digest[7:])]
    assert "temporarysignature" not in json.dumps(receipts)
    assert not list((tmp_path / "acquire").rglob("download-*"))

    captures = tmp_path / "captures.json"
    captures.write_text(json.dumps(selection))
    output = tmp_path / "build"
    monkeypatch.setattr("sys.argv", ["ofac", "build", "--captures", str(captures), "--output-dir", str(output)])
    pipeline.main()
    built = json.loads(capsys.readouterr().out)
    evidence = Path(built["sourceEvidence"])
    (entity,), (snapshot,), _ = read([output / "generation" / f"{table}.parquet" for table in module.SCHEMAS])
    assert (entity["entity_id"], entity["identity_id"]) == ("36", "4375")
    assert json.loads(entity["primary_names_json"]) == ["AEROCARIBBEAN AIRLINES"]
    assert json.loads(entity["source_locator_json"])["request_url"] == official
    assert (snapshot["data_as_of_raw"], snapshot["entity_count"]) == ("2026-10-15T00:00:00", 1)
    assert snapshot["observed_at"] == scope["capture"]["observed_at"]
    (retained,) = [event for line in (evidence / "journal.jsonl").read_text().splitlines()
                   if (event := json.loads(line))["event"] == "retained-file"]
    assert (retained["resolved_url"], retained["sha256"]) == (official, digest)
    private = private_receipt(retained)
    assert (private["original_location"], private["sha256"]) == (official, digest)
    assert local_paths(output / "generation", evidence, also=(str(tmp_path),)) == []
    index = publication.publish_generation(
        output / "generation", client=Store(), bucket="fixture",
        prior_index=publication.empty_index(), evidence_directories=(evidence,),
    )
    assert index["families"]["ofac-sanctions"]["artifactDigest"] == built["artifactDigest"]


@pytest.mark.parametrize("identifiers", [{}, {"identifiers_json": None}])
def test_entity_without_identifiers_has_no_feins(identifiers):
    row = {"entity_type_raw": "Entity", "entity_type_ref_id": "601", **identifiers}
    assert list(module.entity_feins(row)) == []


def test_reviewed_fein_shapes_and_native_irs_joins(tmp_path):
    """Review of 20 SDN identity documents with synthetic replacements for every number.

    SDN_ENHANCED.XML in archive b1a309ce7249d8fa64d3123b79add447efcb35fa569090c92b6f030b075cbc18.
    All 12 US FEIN entries (8 hyphenated, 3 plain, 1 malformed) and the first 8 Tax ID No. entries.
    The latter included nine-digit and hyphenated lookalikes. Only the 11 well-formed US FEINs qualify.
    """
    import duckdb

    from scripts import check_table_joins
    from spicy_regs import table_joins

    def document(kind, number, valid="true"):
        return _el(
            "identityDocument",
            [_el("type", [kind]), _el("documentNumber", [number]), _el("isValid", [valid])],
        )

    expected = [f"01{i:07d}" for i in range(1, 12)]
    docs = [document("US FEIN", f"{n[:2]}-{n[2:]}") for n in expected[:8]]
    docs.extend(document("US FEIN", n) for n in expected[8:])
    docs.append(document("US FEIN", "01-000-0-000-000-0"))
    docs.extend(document("Tax ID No.", f"02{i:07d}") for i in range(8))
    docs.extend(
        [
            document("US FEIN", expected[0]),
            document("US FEIN", "  01-0000002  "),
            document("US FEIN", "000000000"),
            document("US FEIN", "123-456789"),
            document("US FEIN", "01-0000012", "false"),
            document("US FEIN", "01-000001X"),
            document("US FEIN", "０１-００００００１"),
        ]
    )
    section = _el("identityDocuments", docs)
    records = deepcopy(EXCERPTS["sdn"]["records"])
    records[-1]["element"]["content"].append(section)
    reader = Reader(records=records)
    (entity,), _, feins = read(module.build_ofac([reader], tmp_path))
    assert entity["identifiers_json"] == module._json([section])
    assert json.loads(entity["raw_entity_json"]) == records[-1]["element"]
    assert feins == [
        {"entity_id": entity["entity_id"], "snapshot_id": reader.pin.artifact_digest, "ein": number}
        for number in expected
    ]
    for person in ({"entity_type_raw": "Individual"}, {"entity_type_ref_id": "600"}):
        assert not list(module.entity_feins({**entity, **person}))

    # Live IRS populations have no overlap in this snapshot. Prove actual matching and fanout on fixture filings.
    joins = [j for j in table_joins.JOINS if j.child == module.FEIN_TABLE]
    with duckdb.connect() as con:
        for parent in ("irs990_filings", "irs527_form8871", "irs527_form8872"):
            con.execute(
                f"COPY (SELECT unnest(?) AS ein) TO '{tmp_path}/{parent}.parquet' (FORMAT PARQUET)",
                [[*expected, "01-0000001"]],
            )
        results = check_table_joins.check(con, joins, lambda name: [str(tmp_path / f"{name}.parquet")], bounded_rows=50)
    assert len(results) == 4
    for result in results:
        # Fixture matches do not establish a published baseline.
        assert result["status"] == "UNBASELINED"
        # One entity has eleven EINs. The first EIN matches two filings in each IRS table.
        counts = (result["keys"], result["missing"], result["inner_join_rows"])
        assert counts == ((1, 0, 11) if result["expected_cardinality"] == "one" else (11, 0, 12))
