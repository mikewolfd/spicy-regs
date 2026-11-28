"""Compare the scheduled print/held producers and citation MCP across the receipt cutover."""

import gzip
import base64
import json
from pathlib import Path
import shutil

import duckdb
from mcp.server.mcpserver.exceptions import ToolError
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs import mcp_server, native_conversion, subject_catalog
from spicy_regs.etl_receipts import DatasetPolicy, ReceiptContext, receipt_policies, write_dataset
from spicy_regs.generations import verify_generation
from spicy_regs.legislative_documents import field_registry, native_document_key
from spicy_regs.legislative_tables import to_public
from spicy_regs.native_types import described_schema
from spicy_regs.navigation_read_outcomes import POLICIES
from spicy_regs.pipelines.rollups import held_citations, print_citations
from spicy_regs.pipelines.rollups.subject_receipts import SelectedPriors, SubjectReceiptRollup
from spicy_regs.receipt_switch import receipt_files, table_differences
from spicy_regs.selected_generations import SelectedDataset, remember_selection
from spicy_regs.sources import publication
from spicy_regs.transforms import build_print_citations, read_checkpoints
from spicy_regs.transforms.held_citations import NAMESPACE, build_held_citations, parse_selections, write_citation_reads
from tests.test_citation_receipts import select
from tests.test_legislative_receipts import retained, row
from tests.test_mcp_server import _tool_data
from tests.test_print_citations import (
    BUDGET_ID, BUDGET_PAGES, CRPT_ID, REPORT_PAGES, _Acquirer, _listing, _NoRosters, _package, _Reader,
)
from tests.test_receipts_retired import pin_archive

DIGEST = "9b04e91b5209f19af9150552b3e9d667e5312497fcc3d6ba2409ed84388b6ff9"
PRINT = print_citations.PrintCitationsRollup
HELD = held_citations.HeldCitationsRollup
OUTCOMES = "document_citation_read_outcomes"
FILE_OUTCOMES = "print_citations_document_file_outcomes"
BASE = "https://print-citations.test"
INPUT_PIN = {"family": "comments", "artifactDigest": "sha256:" + "a" * 64, "sha256": "sha256:" + "b" * 64}
SELECTIONS = [{"kind": "comment_inline", "keys": [key]} for key in ("empty", "cited")]
RECORD_SELECTION = {"kind": "communication_record_entry", "keys": ["119", "EC", "5"]}
RECORD_KEY = '["119","EC","5"]'
RECORD_TEXT = "Public Law No: 118-11 was enacted."
HOUSE_PIN = {"family": "house-communications", "artifactDigest": "sha256:" + "f" * 64}



class ReceiptEraPrint(SubjectReceiptRollup):
    name = "print-citations"
    outputs = PRINT.source_outputs

    def build(self, output_dir):
        def builder(work, *, download_prior):
            paths = print_citations.build_print_citations(work, download_prior=download_prior)
            citations = paths[3]
            cursor = duckdb.connect()
            with cursor:
                cursor.execute("CREATE TABLE comments(comment_id VARCHAR, comment VARCHAR)")
                cursor.execute("INSERT INTO comments VALUES ('empty', 'No citations here.'), ('cited', 'See 5 U.S.C. 552.')")
                cursor.execute(
                    "CREATE TABLE house_communications (congress INTEGER, communication_type VARCHAR, "
                    "number VARCHAR, record_entry_text VARCHAR)"
                )
                cursor.execute("INSERT INTO house_communications VALUES (119, 'EC', '5', ?)", [RECORD_TEXT])
                citations = build_held_citations(
                    work, cursor=cursor, selections=parse_selections([*SELECTIONS, RECORD_SELECTION]),
                    input_pins={"comments": INPUT_PIN, "house_communications": HOUSE_PIN}, download_prior=download_prior,
                )
            return (*paths[:3], citations, write_citation_reads(work, citations))

        return self.build_receipts(output_dir, builder)


def _archived_root():
    path = Path(__file__).parent / "fixtures" / "receipt_archive" / f"{DIGEST}.json.gz"
    return json.loads(gzip.decompress(path.read_bytes()))


def test_live_root_matches_the_full_receipt_free_family():
    live = _archived_root()["spec"]
    assert PRINT.receipt_policies == HELD.receipt_policies == ()
    assert PRINT.outputs == HELD.outputs
    assert set(PRINT.outputs) == set(live["tables"])
    declared = {item["dataset"] for item in live["etlReceipts"]["policies"] if not subject_catalog.is_shared_log(item)}
    assert declared - {"legislative_document_file_states"} == set(PRINT.retired_receipt_datasets)
    assert set(PRINT.retired_receipt_datasets) <= subject_catalog.retired_receipt_datasets()
    assert not {"legislative_document_file_states", "congress_acquisition"} & subject_catalog.retired_receipt_datasets()
    assert native_conversion._rollup_class("print-citations") is None
    for key, columns in PRINT().generation_schemas().items():
        assert [list(column) for column in columns] == live["tables"][key + ".parquet"]["columns"]


@pytest.fixture
def print_prior(tmp_path, monkeypatch):
    monkeypatch.delenv("R2_PUBLIC_URL", raising=False)
    monkeypatch.setattr(build_print_citations, "_now", lambda: "2026-11-28T00:00:00Z")
    calls = []
    bodies = {CRPT_ID: _package(CRPT_ID, pages=REPORT_PAGES), BUDGET_ID: _package(BUDGET_ID, pages=BUDGET_PAGES)}

    def build(work, **kwargs):
        reader = _Reader({"CRPT": [_listing(CRPT_ID, "Activity Report of the Committee")],
                          "BUDGET": [_listing(BUDGET_ID, "Mid-Session Review")]})
        acquirer = _Acquirer(bodies)
        calls.append(acquirer.asked)
        return build_print_citations.build_print_citations(
            work, reader=reader, acquirer=acquirer, rosters=_NoRosters(), **kwargs,
        )

    monkeypatch.setattr(print_citations, "build_print_citations", build)
    root = tmp_path / "night-0"
    retired = subject_catalog.retired_receipt_datasets()
    with monkeypatch.context() as patch:
        patch.setattr(subject_catalog, "retired_receipt_datasets", lambda: retired - set(PRINT.retired_receipt_datasets))
        ReceiptEraPrint(output_dir=root).run()
    old, = (root / "generations").iterdir()
    return root, old, calls


def _assert_switch_parity(legacy, current):
    for key in PRINT.outputs:
        name = key.removesuffix(".parquet")
        if name in POLICIES:
            assert pq.read_schema(legacy / key).equals(pq.read_schema(current / key))
            before = pq.read_table(legacy / key).drop(["generation_id"])
            after = pq.read_table(current / key).drop(["generation_id"])
            if name == FILE_OUTCOMES:
                # Mapped Parquet bytes change at cutover. File outcomes bind to
                # the new bytes while continuing to describe the original files.
                for member in (item for group in after["native_members"].to_pylist() for item in group):
                    actual = publication.file_identity(current / member["relative_path"])
                    assert (actual["sha256"], actual["bytes"]) == (member["sha256"], member["byte_size"])
                def checkpoints(table):
                    return {
                        (row["source_dataset"], key): base64.b64decode(meta["value_base64"])
                        for row in table.to_pylist() for meta in row["source_metadata"]
                        if (key := base64.b64decode(meta["key_base64"])).startswith(b"spicy_regs.read_checkpoints.")
                    }

                assert checkpoints(before) == checkpoints(after)
                before, after = (table.drop(["native_members", "original_byte_sha256", "source_metadata"])
                                 for table in (before, after))
            assert before.equals(after)
        else:
            assert not table_differences(current / key, legacy / key, key=field_registry()[name]["identity_fields"])


def test_two_nights_preserve_print_rows_and_observations(print_prior):
    root, old, calls = print_prior
    old_receipts = receipt_files(root)
    PRINT(output_dir=root).run()
    first, = set((root / "generations").iterdir()) - {old}
    PRINT(output_dir=root).run()
    _assert_switch_parity(old, first)
    assert calls == [[CRPT_ID, BUDGET_ID], [], []]
    assert receipt_files(root) == old_receipts
    assert receipt_files(first) == []
    assert "etlReceipts" not in verify_generation(first).root["spec"]
    for key in PRINT.outputs:
        assert (root / key).read_bytes() == (first / key).read_bytes(), key
    for key in PRINT.outputs[:4]:
        assert read_checkpoints.read_checkpoints(first / key, build_print_citations.CHECKPOINT_NAMESPACE)
    states = read_checkpoints.read_checkpoints(first / "document_citations.parquet", NAMESPACE)
    assert {state["document_key"] for state in states} == {"empty", "cited", RECORD_KEY}
    assert {state["findings"] for state in states} == {0, 1}
    prior = SelectedPriors(root / "probe", root=root, public_url="")
    assert prior.select("document_citation_reads").receipts is None
    assert {row["document_key"] for row in pq.read_table(prior.get("document_citation_reads")).to_pylist()} == {"empty", "cited", RECORD_KEY}


def _selection(tmp_path):
    manifest = tmp_path / "selection.json"
    manifest.write_text(json.dumps({"selections": SELECTIONS,
                                    "input_generations": {"comments": INPUT_PIN["artifactDigest"]}}))
    return manifest


@pytest.mark.parametrize("pipeline", [PRINT, HELD])
def test_stale_checkpoint_archive_refuses_before_build(tmp_path, monkeypatch, pipeline):
    index = publication.empty_index()
    index["families"]["print-citations"] = {
        "artifactDigest": "sha256:" + "e" * 64,
        "etlReceipts": {"datasets": ["document_citation_reads"]},
    }
    pin_archive(monkeypatch, tmp_path, {"document_citation_reads": {
        "family": "print-citations", "artifactDigest": "sha256:" + DIGEST,
        "publishedAt": "2026-11-28T07:17:39Z",
        "receipts": f"generations/print-citations/{DIGEST}/etl_receipts.parquet",
    }})
    monkeypatch.setenv("R2_PUBLIC_URL", BASE)
    monkeypatch.setattr(publication, "current_index", lambda _: index)
    monkeypatch.setattr(print_citations, "build_print_citations", lambda *_a, **_kw: pytest.fail("started build"))
    monkeypatch.setattr(HELD, "_observe_remote_inputs", lambda *_: pytest.fail("opened held-text inputs"))
    rollup = pipeline(**({"selection": _selection(tmp_path)} if pipeline is HELD else {}))
    with pytest.raises(publication.PublicationError, match="document_citation_reads leaves its receipts"):
        rollup.build(tmp_path / "output")
    rollup.output_dir = tmp_path / "output"
    with pytest.raises(publication.PublicationError, match="document_citation_reads leaves its receipts"):
        rollup.run()


def _index_entry(family, generation, tables, receipts=None, datasets=(), generation_id="test"):
    prefix = f"generations/{family}/{generation}"
    paths = {prefix + "/" + path.name: path for path in tables}
    entry = {"prefix": prefix, "artifactDigest": "sha256:" + generation, "tables": {}}
    for path in tables:
        pin = publication.file_identity(path)
        entry["tables"][path.name] = {"sha256": pin["sha256"], "byteSize": pin["bytes"],
                                     "rows": pq.read_metadata(path).num_rows,
                                     "columns": described_schema(pq.read_schema(path))}
    if receipts is not None:
        pin = publication.file_identity(receipts)
        paths[prefix + "/etl_receipts.parquet"] = receipts
        entry["etlReceipts"] = {"key": "etl_receipts.parquet", "sha256": pin["sha256"], "byteSize": pin["bytes"],
                                "rows": pq.read_metadata(receipts).num_rows, "datasets": list(datasets),
                                "generationId": generation_id}
    return entry, paths


def _resolve(server, documents):
    return [_tool_data(server, "resolve_document_citations", {"document_kind": kind, "document_key": key})
            for kind, key in documents]


@pytest.mark.parametrize("remote", [False, True], ids=["local-selection", "remote-index"])
def test_mcp_parity_across_both_generations(print_prior, tmp_path, monkeypatch, remote):
    root, old, _ = print_prior
    PRINT(output_dir=root).run()
    current, = set((root / "generations").iterdir()) - {old}
    legacy_root = verify_generation(old).root["spec"]["etlReceipts"]
    docs = [("govinfo_package", CRPT_ID), ("budget_volume", BUDGET_ID),
            ("comment_inline", "empty"), ("comment_inline", "cited"), ("communication_record_entry", RECORD_KEY)]
    comments = [{"comment_id": "empty", "comment": "No citations here."},
                {"comment_id": "cited", "comment": "See 5 U.S.C. 552."}]
    from spicy_regs.transforms.regulations_receipts import write_held_dataset
    from tests.test_citation_receipts import connection

    raw = tmp_path / "comments-source.parquet"
    pq.write_table(pa.Table.from_pylist(comments), raw)
    comment_public, comment_receipts = write_held_dataset("comments", raw, tmp_path / "comment-bundle",
                                                          generation_id="comments-gen")
    target, _ = select(tmp_path / "target", "laws", [row("laws", law_id="118-public-11", congress="118",
                                                           law_type="public", number="11")])
    replies = []
    for receipt_era, generation in ((True, old), (False, current)):
        label = "legacy" if receipt_era else "current"
        store = {}
        index = publication.empty_index()
        print_receipts = old / "etl_receipts.parquet" if receipt_era else None
        house_public, house_receipts = _house_communication(tmp_path / label / "house", legacy=receipt_era)
        for family, token, tables, receipts, datasets, generation_id in (
            ("print-citations", "a" if receipt_era else "b", [generation / key for key in PRINT.outputs],
             print_receipts, [p["dataset"] for p in legacy_root["policies"]], legacy_root["generationId"]),
            ("comments", "c" if receipt_era else "d", [comment_public], comment_receipts if receipt_era else None,
             ["comments"], "comments-gen"),
            ("house-communications", "9" if receipt_era else "8", [house_public], house_receipts,
             ["house_communications"], "house-gen"),
            ("laws", "f", [target], None, [], "target"),
        ):
            entry, paths = _index_entry(family, token * 64, tables, receipts, datasets, generation_id)
            index["families"][family] = entry
            store.update(paths)
        fetched = []

        def fetch(_base, member, target, *_args):
            fetched.append(member.key)
            assert receipt_era or member.key != "etl_receipts.parquet"
            shutil.copyfile(store[member.path], target)
            return True

        with monkeypatch.context() as patch:
            patch.setattr(publication, "fetch_member", fetch)
            if remote:
                # Expose the captured index with real immutable table members.
                # DuckDB reads local stand-ins for the public HTTPS views.
                patch.setattr(mcp_server, "DATA_DIR", None)
                with duckdb.connect(config={"threads": 2}) as con:
                    con.execute("CREATE TABLE _spicy_publication(snapshot VARCHAR)")
                    con.execute("INSERT INTO _spicy_publication VALUES (?)", [json.dumps(index)])
                    for entry in index["families"].values():
                        for key in entry["tables"]:
                            name = key.removesuffix(".parquet")
                            con.read_parquet(str(store[entry["prefix"] + "/" + key])).create_view(name)
                    patch.setattr(mcp_server, "_get_connection", lambda: con)
                    server = mcp_server.build_server()
                    replies.append(_resolve(server, docs))
            else:
                local = tmp_path / label
                datasets = {p["dataset"] for p in legacy_root["policies"]} if receipt_era else {
                    key.removesuffix(".parquet") for key in PRINT.outputs}
                remember_selection(local, [
                    SelectedDataset(name, (generation / (name + ".parquet"),) if name + ".parquet" in PRINT.outputs else (),
                                    print_receipts, legacy_root["generationId"] if receipt_era else "public-print")
                    for name in sorted(datasets)
                ] + [SelectedDataset("comments", (comment_public,), comment_receipts if receipt_era else None, "comments-gen"),
                     SelectedDataset("laws", (target,), None, "target"),
                     SelectedDataset("house_communications", (house_public,), house_receipts, "house-gen")])
                with connection(local, patch)[0]:
                    server = mcp_server.build_server()
                    replies.append(_resolve(server, docs))
                    with pytest.raises(ToolError, match="Internal"):
                        _tool_data(server, "query_sql", {
                            "sql": "SELECT * FROM _spicy_citation_processing_document_citation_reads"})
        if remote and receipt_era:
            assert "etl_receipts.parquet" in fetched
    before, after = replies
    assert after[2]["source_read"]["status"] == "read_none_found"
    assert OUTCOMES in after[2]["publication"]
    assert "document_citation_reads" in before[2]["publication"]
    assert after[0]["occurrences"] and after[1]["occurrences"] and after[3]["occurrences"] and after[4]["occurrences"]
    for legacy, current_reply in zip(before, after, strict=True):
        for field in ("source_read", "coverage", "occurrences", "occurrence_fields"):
            assert legacy[field] == current_reply[field]


def _house_communication(directory, *, legacy):
    current = DatasetPolicy.from_descriptor(subject_catalog.descriptors()["house_communications"])
    subject = {"communication_id": "119-ec-5", "congress": "119", "communication_type": "EC", "number": "5"}
    if legacy:
        policy = next(item for item in receipt_policies(current) if item.policy_version == "congress-subjects/1")
        row = dict.fromkeys(policy.subject_schema.names) | subject | {
            "source_fields": {"record_entry_text": RECORD_TEXT}, "source_metadata": {},
            "entry_kind": "row", "source_schema": {},
        }
        context = ReceiptContext("house-gen", "house-attempt", "house-test",
                                 [{"source_id": "house", "sha256": "9" * 64}])
        return write_dataset([(row, context)], directory, policy)
    directory.mkdir(parents=True)
    path = directory / "house_communications.parquet"
    pq.write_table(pa.Table.from_pylist([subject | {"record_entry_text": RECORD_TEXT}],
                                      schema=current.subject_schema), path)
    return path, None


def test_held_producer_reads_a_receipt_only_record_entry(tmp_path, monkeypatch):
    subject, receipts = _house_communication(tmp_path / "house", legacy=True)
    entry, paths = _index_entry("house-communications", "f" * 64, [subject], receipts,
                                ("house_communications",), "house-gen")
    index = publication.empty_index()
    index["families"]["house-communications"] = entry
    selection = tmp_path / "request.json"
    selection.write_text(json.dumps({"selections": [RECORD_SELECTION],
                                     "input_generations": {"house_communications": HOUSE_PIN["artifactDigest"]}}))
    pipeline = HELD(selection=selection)
    monkeypatch.setattr(publication, "current_index", lambda _: index)

    def fetch(_base, member, target):
        shutil.copyfile(paths[member.path], target)
        return True

    monkeypatch.setattr(publication, "fetch_member", fetch)
    pipeline._observe_remote_inputs(tmp_path, BASE)
    with duckdb.connect(config={"threads": 2}) as con:
        pipeline._bind_source(con, "house_communications", pipeline.source_members["house_communications"])
        assert con.execute("SELECT record_entry_text FROM house_communications").fetchall() == [(RECORD_TEXT,)]


def test_cutover_refuses_historical_court_keys_that_converge(tmp_path):
    kind = "court_opinion_derived_pdf"
    historical = json.dumps(["512", "sha256:" + "c" * 64])
    native = native_document_key(kind, historical)
    source = row(
        "document_citations", document_kind=kind, document_key=historical, cite_kind="public_law",
        target_key="118-public-11", span_start="1", text_sha256="sha256:" + "d" * 64,
    )
    raw = retained(tmp_path / "input", "document_citations", [source, source | {"document_key": native, "span_start": "2"}])
    output = tmp_path / "document_citations.parquet"
    with pytest.raises(ValueError, match="Historical citation keys converge"):
        to_public("document_citations", raw, output)
    assert not output.exists()
