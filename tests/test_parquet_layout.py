import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs import parquet_layout
from spicy_regs.duckdb_settings import ExportResources
from spicy_regs.parquet_layout import ROW_GROUP_BYTES, write_table
from spicy_regs.transforms.build_fec_observations import RECORD_SCHEMA
from spicy_regs.transforms.fec_observations_splice import _splice_source_records
from spicy_regs.transforms.fec_query_builder import StreamingTableWriter, load_fec_typed_schemas
from spicy_regs.transforms.partition_comments import assemble_comments


def test_statistics_keep_filter_leaves_and_omit_payloads(tmp_path):
    keep = {
        "comment_start_date": ["2026-01-01"],
        "comment_end_date": ["2026-02-01"],
        "text_extraction_status": ["ok"],
        "content_scope": ["source_page"],
        "content_status": ["body_extracted"],
        "comment_id": ["EPA-1"],
        "document_id": ["EPA-2"],
        "source_record_id": ["FEC-1"],
        "file_url": ["https://example.org/file"],
    }
    omit = {name: ["short payload"] for name in ("comment", "comment_text", "raw_json", "body_text")}
    table = pa.table({**keep, **omit, "raw": [{"label": "usable", "body_text": "nested payload"}]})
    path = tmp_path / "statistics.parquet"
    write_table(table, path)
    group = pq.read_metadata(path).row_group(0)
    for i in range(group.num_columns):
        column = group.column(i)
        expected = column.path_in_schema in keep or column.path_in_schema == "raw.label"
        assert column.is_stats_set == expected, column.path_in_schema
        assert column.has_column_index == expected, column.path_in_schema
        assert column.has_offset_index


@pytest.mark.parametrize("fail", [False, True])
def test_atomic_write_uses_hidden_partial_and_cleans_up(tmp_path, monkeypatch, fail):
    target = tmp_path / "target.parquet"
    old_table = pa.table({"ordinal": [1]})
    new_table = pa.table({"ordinal": [2]})
    write_table(old_table, target)
    write = parquet_layout.ParquetWriter.write_table

    def inspect_stage(self, *args, **kwargs):
        write(self, *args, **kwargs)
        assert list(tmp_path.rglob("*.parquet")) == [target]
        staged, = tmp_path.glob(".*.partial")
        assert staged.name.startswith(".target.parquet.")
        assert pq.read_table(target).equals(old_table)
        if fail:
            raise RuntimeError("injected write failure")

    monkeypatch.setattr(parquet_layout.ParquetWriter, "write_table", inspect_stage)
    if fail:
        with pytest.raises(RuntimeError, match="injected write failure"):
            write_table(new_table, target)
    else:
        write_table(new_table, target)

    assert list(tmp_path.iterdir()) == [target]
    assert pq.read_table(target).equals(old_table if fail else new_table)


def test_footer_warning_reports_final_path(tmp_path, monkeypatch):
    monkeypatch.setattr(parquet_layout, "FOOTER_WARNING_BYTES", 1)
    target = tmp_path / "target.parquet"
    table = pa.table({"ordinal": [1]})
    with pytest.warns(UserWarning, match=r"target\.parquet: Parquet footer is"):
        write_table(table, target)
    assert pq.read_table(target).equals(table)


def test_page_indexes_and_high_compression_groups(tmp_path):
    # Distinct values defeat dictionary-only deduplication. Zstd still compresses
    # each long repeated prefix, just like the election workbook rows.
    values = ["x" * 1024 + str(i) for i in range(72_000)]
    table = pa.table({"ordinal": range(len(values)), "workbook_value": values})
    path = tmp_path / "workbook.parquet"
    write_table(table, path, compression="zstd")
    with pq.ParquetFile(path) as file:
        groups = [file.metadata.row_group(i) for i in range(file.num_row_groups)]
        assert len(groups) >= 3
        assert sum(group.total_byte_size for group in groups) > 47 * path.stat().st_size
        assert max(group.total_byte_size for group in groups) < ROW_GROUP_BYTES + 256 * 1024
        for group in groups:
            for i in range(group.num_columns):
                # These properties test presence of the corresponding Thrift offsets.
                assert group.column(i).has_offset_index
                assert group.column(i).has_column_index
        assert file.read().equals(table, check_metadata=True)


def compact_round_trip(path, expected, payload):
    with pq.ParquetFile(path) as file:
        assert file.read().equals(expected, check_metadata=True)
        assert file.metadata.serialized_size < 64 * 1024
        assert set(file.metadata.metadata or ()) <= {b"ARROW:schema"}
        assert file.num_row_groups == 1
        chunks = file.metadata.row_group(0)
        columns = {chunks.column(i).path_in_schema: chunks.column(i) for i in range(chunks.num_columns)}
        assert all(c.has_offset_index for c in columns.values())
        assert not columns[payload].is_stats_set
        assert any(c.has_column_index for c in columns.values())


def test_fec_record_evidence_coalesces_writer_batches(tmp_path):
    name = "fec_record_evidence"
    schema = load_fec_typed_schemas()[name]
    rows = [{"source_record_id": str(i), "witness_locator_json": "a" * 2000 + str(i)} for i in range(512)]
    with StreamingTableWriter(
        table=name,
        schema=schema,
        tables_dir=tmp_path,
        checkpoints_dir=tmp_path / "cp",
        source_generation_pin="sha256:" + "a" * 64,
        batch_rows=2,
    ) as writer:
        for row in rows:
            writer.append(row)
        writer.finish()
    compact_round_trip(tmp_path / f"{name}.parquet", pa.Table.from_pylist(rows, schema=schema), "witness_locator_json")


def test_fec_source_records_splice_coalesces_read_batches(tmp_path):
    rows = [
        {"collection_id": "unchanged", "source_record_id": str(i), "source_locator_json": "a" * 2000 + str(i)}
        for i in range(512)
    ]
    table = pa.Table.from_pylist(rows, schema=RECORD_SCHEMA)
    prior, target = tmp_path / "prior.parquet", tmp_path / "fec_source_records.parquet"
    pq.write_table(table, prior)
    with duckdb.connect() as con:
        assert _splice_source_records(prior, target, {}, con=con, batch_size=2, check_resources=lambda: None) == (
            512,
            512,
        )
    compact_round_trip(target, table, "source_locator_json")


def test_comments_assembly_omits_large_text_bounds(tmp_path):
    # The flat export can keep this >32 MiB input in one group.
    rows = 8_000
    table = pa.table(
        {
            "comment_id": [str(i) for i in range(rows)],
            "comment_text": [None if i % 3 == 0 else "a" * 8192 + str(i) for i in range(rows)],
            "agency_code": ["EPA"] * rows,
        }
    )
    member = tmp_path / "agencies/agency_code=EPA/part-0.parquet"
    member.parent.mkdir(parents=True)
    pq.write_table(table.drop(["agency_code"]), member, row_group_size=128)
    with duckdb.connect() as con:
        target = assemble_comments(con, member.parent.parent, tmp_path, table.column_names, resources=ExportResources())
    compact_round_trip(target, table, "comment_text")


def test_dictionary_input_remains_bounded_under_plain_encoding(tmp_path):
    values = pa.DictionaryArray.from_arrays(pa.array([0, 1] * 6000), pa.array(["x" * 8191, "y" * 8191]))
    table = pa.table({"payload": values})
    path = tmp_path / "dictionary.parquet"
    write_table(table, path, compression="zstd", use_dictionary=False)
    with pq.ParquetFile(path) as file:
        assert file.num_row_groups >= 3
        assert max(file.metadata.row_group(i).total_byte_size for i in range(file.num_row_groups)) < 33 * 1024**2
        assert file.read().equals(table, check_metadata=True)


def test_nested_int8_values_budget_their_parquet_int32_width(tmp_path):
    import numpy as np

    # The 16 MiB Arrow child array becomes 64 MiB of plain INT32 before compression.
    values = pa.array(np.zeros(16 * 1024**2, dtype=np.int8))
    lists = pa.ListArray.from_arrays(pa.array(range(0, len(values) + 1, 1024**2)), values)
    table = pa.table({"values": lists})
    path = tmp_path / "nested.parquet"
    write_table(table, path, compression="zstd", use_dictionary=False)
    with pq.ParquetFile(path) as file:
        assert file.num_row_groups > 1
        assert max(file.metadata.row_group(i).total_byte_size for i in range(file.num_row_groups)) < 33 * 1024**2
        assert file.read().equals(table)


def test_indivisible_payload_occupies_its_own_group(tmp_path):
    from spicy_regs.parquet_layout import BufferedParquetWriter

    table = pa.table({"ordinal": [1, 2, 3], "text_content": ["before", "x" * 8192, None]})
    path = tmp_path / "wide-row.parquet"
    with BufferedParquetWriter(path, table.schema, max_bytes=1024) as writer:
        writer.write_table(table)
    with pq.ParquetFile(path) as file:
        assert [file.metadata.row_group(i).num_rows for i in range(file.num_row_groups)] == [1, 1, 1]
        assert file.read().equals(table)


def test_write_rows_honors_max_bytes_and_federal_register_bodies_budget(tmp_path):
    from spicy_regs.parquet_rows import write_rows
    from spicy_regs.transforms.build_federal_register_bodies import BODY_ROW_GROUP_BYTES

    assert BODY_ROW_GROUP_BYTES == 8 * 1024 * 1024
    schema = pa.schema([("document_number", pa.string()), ("body_text", pa.string())])
    rows = [{"document_number": f"2026-{i:04d}", "body_text": f"doc-{i}-" + ("z" * 40_000)} for i in range(40)]
    path = tmp_path / "bodies.parquet"
    write_rows(rows, path, schema, batch_size=64, max_bytes=256 * 1024)
    with pq.ParquetFile(path) as file:
        assert file.num_row_groups >= 6
        for rg_idx in range(file.num_row_groups):
            rg = file.metadata.row_group(rg_idx)
            cols = {rg.column(c).path_in_schema: rg.column(c) for c in range(rg.num_columns)}
            assert cols["document_number"].has_offset_index
            assert cols["document_number"].has_column_index
            assert cols["body_text"].has_offset_index
            assert not cols["body_text"].is_stats_set
        assert file.read().num_rows == 40
    with pytest.raises(ValueError, match="max_bytes"):
        write_rows(rows, tmp_path / "bad.parquet", schema, max_bytes=0)


def test_uscode_edition_publication_aligns_row_group_bytes_with_parquet_layout():
    from spicy_regs import uscode_edition_publication

    assert uscode_edition_publication.ROW_GROUP_BYTES == ROW_GROUP_BYTES


def test_coverage_diff_writes_indexed_parquet_layout(tmp_path):
    import json
    from spicy_regs.source_catalog.coverage_diff import compare

    schema = pa.schema([("key", pa.string()), ("etag", pa.string()), ("size", pa.int64())])
    expected_pq = tmp_path / "expected.parquet"
    actual_pq = tmp_path / "actual.parquet"
    pq.write_table(pa.Table.from_pylist([{"key": "k1", "etag": "v1", "size": 10}], schema=schema), expected_pq)
    pq.write_table(pa.Table.from_pylist([{"key": "k1", "etag": "v2", "size": 12}], schema=schema), actual_pq)
    expected_desc = tmp_path / "expected.json"
    actual_desc = tmp_path / "actual.json"
    for desc, pq_path, role in ((expected_desc, expected_pq, "expected"), (actual_desc, actual_pq, "used")):
        desc.write_text(
            json.dumps(
                {
                    "path": str(pq_path),
                    "format": "parquet",
                    "role": role,
                    "columns": {"source_id": "key", "source_version": "etag", "bytes": "size"},
                    "asset_kind": "json-body",
                    "version_kind": "etag",
                    "complete": True,
                    "scope": {"id": "fixture", "finite": True},
                }
            )
        )
    out = tmp_path / "out"
    compare(expected_desc, actual_desc, out, memory_limit="64MB", threads=1)
    diff_pq = out / "diff.parquet"
    with pq.ParquetFile(diff_pq) as file:
        rg = file.metadata.row_group(0)
        cols = {rg.column(i).path_in_schema: rg.column(i) for i in range(rg.num_columns)}
        assert all(c.has_offset_index for c in cols.values())
        assert cols["source_id"].has_column_index
        assert cols["status"].has_column_index


def test_backfill_derived_text_streams_through_parquet_layout(tmp_path):
    import json
    from spicy_regs import backfill_derived_text
    from tests.test_derived_text import _FakeS3Resource, derived_key

    comments_path = tmp_path / "comments.parquet"
    initial = pa.table(
        {
            "comment_id": ["EPA-2026-0001-0001", "EPA-2026-0001-0002"],
            "docket_id": ["EPA-2026-0001", "EPA-2026-0001"],
            "agency_code": ["EPA", "EPA"],
            "attachments_json": [
                json.dumps([{"formats": [{"url": "https://example.test/a.pdf", "format": "pdf"}]}]),
                None,
            ],
            "comment_text": ["inline comment one", "inline comment two"],
            "text_content": pa.array([None, None], type=pa.string()),
            "text_extraction_status": pa.array([None, None], type=pa.string()),
            "pdf_extraction_results_json": pa.array([None, None], type=pa.string()),
        }
    )
    pq.write_table(initial, comments_path)

    key = derived_key("EPA", "EPA-2026-0001", "pypdf", "0001", 1)
    store = {key: b"Extracted attachment body for layout check"}
    stats = backfill_derived_text.backfill_comments_parquet(
        comments_path, resource_factory=lambda: _FakeS3Resource(store)
    )
    assert stats["derived"] == 1
    with pq.ParquetFile(comments_path) as file:
        rg = file.metadata.row_group(0)
        cols = {rg.column(i).path_in_schema: rg.column(i) for i in range(rg.num_columns)}
        assert all(c.has_offset_index for c in cols.values())
        assert cols["comment_id"].has_column_index
        assert cols["text_extraction_status"].has_column_index
        assert not cols["text_content"].is_stats_set
        assert not cols["comment_text"].is_stats_set
        rows = {r["comment_id"]: r for r in file.read().to_pylist()}
        assert rows["EPA-2026-0001-0001"]["text_content"] == "Extracted attachment body for layout check"
        assert rows["EPA-2026-0001-0001"]["text_extraction_status"] == "derived"


def test_backfill_derived_text_handles_multi_batch_and_empty_stream_fallback(tmp_path, monkeypatch):
    import json
    import polars as pl
    from spicy_regs import backfill_derived_text
    from tests.test_derived_text import _FakeS3Resource, derived_key

    key = derived_key("EPA", "EPA-2026-0001", "pypdf", "0001", 1)
    store = {key: b"Extracted multi-batch attachment body"}

    def _make_comments(path):
        pq.write_table(
            pa.table(
                {
                    "comment_id": ["EPA-2026-0001-0001", "EPA-2026-0001-0002"],
                    "docket_id": ["EPA-2026-0001", "EPA-2026-0001"],
                    "agency_code": ["EPA", "EPA"],
                    "attachments_json": [
                        json.dumps([{"formats": [{"url": "https://example.test/a.pdf", "format": "pdf"}]}]),
                        None,
                    ],
                    "comment_text": ["first", "second"],
                    "text_content": pa.array([None, None], type=pa.string()),
                    "text_extraction_status": pa.array([None, None], type=pa.string()),
                    "pdf_extraction_results_json": pa.array([None, None], type=pa.string()),
                }
            ),
            path,
        )

    # 1. Multi-batch stream (with an interleaved empty chunk) writes all rows via BufferedParquetWriter.
    multi_path = tmp_path / "comments_multi.parquet"
    _make_comments(multi_path)
    original_collect_batches = pl.LazyFrame.collect_batches

    def _split_batches(self, **kwargs):
        full = self.collect()
        assert isinstance(full, pl.DataFrame)
        yield full.slice(0, 1)
        yield full.slice(0, 0)
        yield full.slice(1, 1)

    monkeypatch.setattr(pl.LazyFrame, "collect_batches", _split_batches)
    stats_multi = backfill_derived_text.backfill_comments_parquet(
        multi_path, resource_factory=lambda: _FakeS3Resource(store)
    )
    assert stats_multi["derived"] == 1
    with pq.ParquetFile(multi_path) as file:
        assert file.metadata.num_rows == 2
        rg = file.metadata.row_group(0)
        cols = {rg.column(i).path_in_schema: rg.column(i) for i in range(rg.num_columns)}
        assert cols["comment_id"].has_offset_index and cols["comment_id"].has_column_index
        assert not cols["text_content"].is_stats_set
        rows = {r["comment_id"]: r for r in file.read().to_pylist()}
        assert rows["EPA-2026-0001-0001"]["text_content"] == "Extracted multi-batch attachment body"
        assert rows["EPA-2026-0001-0002"]["text_content"] is None

    # 2. Empty-batch stream exercises the `writer is None` fallback cleanly via parquet_layout.write_table.
    fallback_path = tmp_path / "comments_fallback.parquet"
    _make_comments(fallback_path)

    def _empty_batches(self, **kwargs):
        full = self.collect()
        assert isinstance(full, pl.DataFrame)
        yield full.slice(0, 0)

    monkeypatch.setattr(pl.LazyFrame, "collect_batches", _empty_batches)
    stats_fallback = backfill_derived_text.backfill_comments_parquet(
        fallback_path, resource_factory=lambda: _FakeS3Resource(store)
    )
    assert stats_fallback["derived"] == 1
    monkeypatch.setattr(pl.LazyFrame, "collect_batches", original_collect_batches)
    with pq.ParquetFile(fallback_path) as file:
        assert file.metadata.num_rows == 2
        rg = file.metadata.row_group(0)
        cols = {rg.column(i).path_in_schema: rg.column(i) for i in range(rg.num_columns)}
        assert cols["comment_id"].has_offset_index and cols["comment_id"].has_column_index
        assert not cols["text_content"].is_stats_set


def test_spicyentities_public_pack_uses_parquet_layout(tmp_path):
    from spicy_regs.spicyentities_client import CATALOG_URN, SpicyEntitiesCatalog, VerifiedCatalog

    src_dir = tmp_path / "catalog"
    src_dir.mkdir()
    res_pq = src_dir / "entity_resolution.parquet"
    people_pq = src_dir / "people.parquet"
    orgs_pq = src_dir / "organizations.parquet"
    ids_pq = src_dir / "entity_identifiers.parquet"
    wit_pq = src_dir / "witness_decisions.parquet"

    pq.write_table(
        pa.table(
            {
                "entity_id": ["org:1", "person:2", "org:internal"],
                "entity_kind": ["organization", "person", "organization"],
                "status": ["active", "active", "active"],
                "resolution_status": ["canonical", "canonical", "canonical"],
                "current_entity_id": ["org:1", "person:2", "org:internal"],
                "current_successor_entity_ids": [None, None, None],
                "audience": ["publishable", "publishable", "internal_evidence_only"],
            }
        ),
        res_pq,
    )
    pq.write_table(
        pa.table(
            {
                "person_id": ["person:2"],
                "canonical_name": ["Jane Doe"],
                "primary_role": ["Senator"],
                "birth_year": [1970],
                "audience": ["publishable"],
            }
        ),
        people_pq,
    )
    pq.write_table(
        pa.table(
            {
                "org_id": ["org:1", "org:internal"],
                "canonical_name": ["Clean Air Coalition", "Internal Org"],
                "org_kind": ["nonprofit", "internal"],
                "state": ["DC", "VA"],
                "country": ["US", "US"],
                "audience": ["publishable", "internal_evidence_only"],
            }
        ),
        orgs_pq,
    )
    pq.write_table(
        pa.table(
            {
                "person_id": [None, "person:2", "person:2", "person:2", None],
                "org_id": ["org:1", None, None, None, "org:internal"],
                "entity_kind": ["organization", "person", "person", "person", "organization"],
                "source_system": ["ein", "bioguide", "ct_witness_appearance", "lda_lobbyist", "ein"],
                "source_identifier": ["12-3456789", "D000001", "wit:1", "lob:1", "99-9999999"],
                "is_primary": [True, True, False, False, True],
                "valid_from": ["2020-01-01", "2021-01-03", "2021-01-03", "2021-01-03", "2020-01-01"],
                "valid_through": [None, None, None, None, None],
            }
        ),
        ids_pq,
    )
    pq.write_table(
        pa.table(
            {
                "witness_key": ["wit:1"],
                "lda_lobbyist_id": ["lob:1"],
                "decision": ["accepted"],
                "rule": ["exact_name"],
                "meeting_event_id": ["evt:1"],
                "chamber": ["senate"],
                "ct_person_key_display": ["Jane Doe"],
                "disposition": ["accepted"],
                "ruling": ["publish"],
                "as_of": ["2026-12-07"],
                "audience": ["publishable"],
            }
        ),
        wit_pq,
    )

    cat = SpicyEntitiesCatalog(
        VerifiedCatalog(
            directory=src_dir,
            lock_sha256="a" * 64,
            catalog_id=CATALOG_URN,
            as_of="2026-12-07",
            table_paths={
                "answers/entity-resolution": res_pq,
                "linked/people": people_pq,
                "linked/organizations": orgs_pq,
                "linked/entity-identifiers": ids_pq,
                "answers/witness-appearance-decisions": wit_pq,
            },
        )
    )
    pack_dir = tmp_path / "pack"
    manifest = cat.export_public_lookup_pack(pack_dir)
    assert manifest["files"]["entities"]["rows"] == 2
    assert manifest["files"]["identifiers"]["rows"] == 4
    assert manifest["files"]["witness_decisions"]["rows"] == 1
    assert not list(pack_dir.glob("*.partial"))
    assert not list(pack_dir.glob("*.tmp"))
    for name in ("entities.parquet", "identifiers.parquet", "witness_decisions.parquet"):
        with pq.ParquetFile(pack_dir / name) as file:
            rg = file.metadata.row_group(0)
            for idx in range(rg.num_columns):
                col = rg.column(idx)
                assert col.has_offset_index, (name, col.path_in_schema)
                assert col.has_column_index, (name, col.path_in_schema)


def _column_meta(path):
    with pq.ParquetFile(path) as file:
        rg = file.metadata.row_group(0)
        return {rg.column(i).path_in_schema: rg.column(i) for i in range(rg.num_columns)}


def _has_dict(column) -> bool:
    return "RLE_DICTIONARY" in column.encodings or "PLAIN_DICTIONARY" in column.encodings


def test_table_layouts_match_published_fields():
    from spicy_regs.transforms.build_executive_orders import SCHEMA as ORDER_SCHEMA
    from spicy_regs.transforms.build_sam_sources import SCHEMAS as SAM_SCHEMAS
    from spicy_regs.court_subjects import SUBJECT_SCHEMAS
    from spicy_regs.scorecards.etl import POLICIES as SCORECARD_POLICIES
    from spicy_regs.transforms.build_cms_provider import SCHEMA as CMS_SCHEMA
    from spicy_regs.transforms.build_hospital_cost_reports import CELL_SCHEMA
    from spicy_regs.transforms.build_sec_edgar import SCHEMAS as SEC_SCHEMAS
    from spicy_regs.transforms.build_sec_insider_trades import SCHEMA as INSIDER_TRADE_SCHEMA
    from spicy_regs.transforms.regulations_shape import subject_schema

    schemas = {
        "executive_order_observations": ORDER_SCHEMA,
        "sam_opportunity_observations": SAM_SCHEMAS["sam_opportunity_observations"],
        "court_opinion_clusters": SUBJECT_SCHEMAS["court_opinion_clusters"],
        "documents": subject_schema("documents"),
        "federal_register": subject_schema("federal_register"),
        "cms_medicare_provider": CMS_SCHEMA,
        "hospital_cost_report_cells": CELL_SCHEMA,
        "sec_filings": SEC_SCHEMAS["sec_filings"],
        "sec_insider_trades": INSIDER_TRADE_SCHEMA,
        **{
            name: SCORECARD_POLICIES[name].subject_schema
            for name in (
                "scorecard_members",
                "scorecard_items",
                "scorecard_metric_items",
                "scorecard_member_ratings",
                "scorecard_member_item_results",
                "scorecard_member_links",
                "scorecard_item_links",
                "scorecard_action_comparisons",
            )
        },
    }
    assert set(parquet_layout._TABLE_LAYOUTS) == set(schemas)
    for name, schema in schemas.items():
        policy = parquet_layout.table_layout(name)
        assert policy is not None
        leaves = set(parquet_layout._leaf_paths(schema))
        assert set(policy.omit_statistics) <= leaves
        assert set(policy.disable_dictionary) <= leaves
    assert parquet_layout.table_layout("comments") is None


@pytest.mark.parametrize("table,key,plain,rows", [
    ("hospital_cost_report_cells", "report_id", "value_raw", 16_000),
    ("cms_medicare_provider", "npi", "observation_id", 8_000),
])
def test_write_rows_coalesces_batches_with_and_without_layout(tmp_path, table, key, plain, rows):
    from spicy_regs.parquet_rows import write_rows

    records = [{key: str(i // 100), plain: str(i)} for i in range(rows + 1)]
    values = pa.Table.from_pylist(records)
    baseline, target = tmp_path / "before.parquet", tmp_path / "after.parquet"
    write_rows(records, baseline, values.schema)
    write_rows(records, target, values.schema, layout=parquet_layout.table_layout(table))
    with pq.ParquetFile(baseline) as file:
        assert [file.metadata.row_group(i).num_rows for i in range(file.num_row_groups)] == [rows + 1]
        assert file.read().equals(values)
    assert _column_meta(baseline)[key].has_offset_index
    with pq.ParquetFile(target) as file:
        assert [file.metadata.row_group(i).num_rows for i in range(file.num_row_groups)] == [rows, 1]
        assert file.read().equals(values)
    cols = _column_meta(target)
    assert cols[key].is_stats_set and _has_dict(cols[key])
    assert not cols[key].has_column_index and not cols[key].has_offset_index
    assert not _has_dict(cols[plain])


def test_layout_flushes_buffered_batches_at_byte_limit(tmp_path):
    layout = parquet_layout.table_layout("hospital_cost_report_cells")
    assert layout is not None
    path = tmp_path / "bounded.parquet"
    values = pa.table({"report_id": ["a", "b", "c"], "value_raw": ["1", "2", "3"]})
    with parquet_layout.BufferedParquetWriter(
        path, values.schema, layout=layout, max_bytes=values.slice(0, 2).nbytes,
    ) as writer:
        for batch in values.to_batches(max_chunksize=1):
            writer.write_batch(batch)
    with pq.ParquetFile(path) as file:
        assert [file.metadata.row_group(i).num_rows for i in range(file.num_row_groups)] == [2, 1]
        assert file.read().equals(values)


def test_court_opinion_clusters_writers_apply_layout_and_leave_siblings_alone(tmp_path, monkeypatch):
    from spicy_regs import court_bulk
    from spicy_regs.court_subjects import SUBJECT_SCHEMAS, normalize_court_row
    from spicy_regs.parquet_layout import table_layout
    from spicy_regs.transforms.build_court_opinion_clusters import _add_empty_links
    from spicy_regs.transforms import catch_up_court_opinion_clusters as catchup
    from spicy_regs.transforms.table_merge import merge_local_prior

    digest = "sha256:" + "a" * 64
    cluster_rows = [
        {
            "cluster_id": str(100 + i),
            "cl_docket_id": str(200 + i),
            "court_id": "scotus",
            "court_jurisdiction": "F",
            "court_is_federal": "t",
            "case_name": f"Case {i}",
            "case_name_short": f"C{i}",
            "case_name_full": f"Full Case Name {i}",
            "date_filed": "2026-01-01",
            "date_filed_is_approximate": "f",
            "judges": "Justice A",
            "nature_of_suit": "Civil",
            "precedential_status": "Published",
            "citation_count": "1",
            "scdb_id": f"2026-{i:03d}",
            "scdb_decision_direction": "1",
            "scdb_votes_majority": "5",
            "scdb_votes_minority": "4",
            "procedural_history": "History prose",
            "attorneys": ["Counsel A"],
            "posture": "Appeal",
            "syllabus": "Syllabus prose",
            "headnotes": "Headnotes prose",
            "summary": "Summary prose",
            "disposition": "Affirmed",
            "history": "Prior history",
            "other_dates": "Argued Jan 1",
            "cross_reference": "See X",
            "correction": "None",
            "arguments": "Arguments prose",
            "headmatter": "Headmatter prose",
            "blocked": "f",
            "date_blocked": None,
            "source": "R",
            "slug": f"case-{i}",
            "absolute_url": f"https://www.courtlistener.com/opinion/{100 + i}/case-{i}/",
            "date_created": "2026-01-01T00:00:00Z",
            "date_modified": "2026-01-02T00:00:00Z",
            "ingest_source": "bulk",
        }
        for i in range(16)
    ]
    staged = tmp_path / "clusters_staged.parquet"
    staged_schema = pa.schema(
        [(name, pa.list_(pa.string()) if name == "attorneys" else pa.string()) for name in cluster_rows[0]]
    )
    pq.write_table(pa.Table.from_pylist(cluster_rows, schema=staged_schema), staged)
    native = tmp_path / "court_opinion_clusters.parquet"
    exc = tmp_path / "exceptions.parquet"
    court_bulk.write_table(
        "court_opinion_clusters",
        staged,
        native,
        constants={"source_sha256": digest},
        exceptions=exc,
        attempt=lambda row: normalize_court_row("court_opinion_clusters", row),
    )
    cols = _column_meta(native)
    for kept in ("cluster_id", "cl_docket_id", "court_id", "court_is_federal", "date_filed", "scdb_id", "ingest_source"):
        assert cols[kept].is_stats_set and cols[kept].has_column_index, kept
    for omitted in ("case_name_full", "procedural_history", "attorneys.list.element", "headmatter", "slug", "absolute_url"):
        assert not cols[omitted].is_stats_set, omitted
    assert not _has_dict(cols["case_name"]) and not _has_dict(cols["slug"]) and not _has_dict(cols["absolute_url"])
    assert _has_dict(cols["court_id"]) and _has_dict(cols["source_sha256"])

    # Sibling court_citations writer stays on default stats and dictionary behavior.
    cite_rows = [
        {
            "citation_id": str(i),
            "cluster_id": str(100 + i),
            "volume": "100",
            "reporter": "U.S.",
            "page": str(i),
            "citation_type": "1",
            "date_created": "2026-01-01",
            "date_modified": "2026-01-02",
            "dump_date": "2026-06-30",
        }
        for i in range(8)
    ]
    cite_src = tmp_path / "citations_staged.parquet"
    cite_out = tmp_path / "court_citations.parquet"
    pq.write_table(pa.Table.from_pylist(cite_rows), cite_src)
    court_bulk.write_table(
        "court_citations",
        cite_src,
        cite_out,
        constants={"source_sha256": digest},
        exceptions=tmp_path / "cite_exc.parquet",
        attempt=lambda row: normalize_court_row("court_citations", row),
    )
    cite_cols = _column_meta(cite_out)
    assert cite_cols["citation_id"].is_stats_set and not _has_dict(cite_cols["citation_id"])
    assert _has_dict(cite_cols["reporter"]) and _has_dict(cite_cols["citation_type"])

    # _add_empty_links preserves custom metadata and applies cluster layout.
    schema = SUBJECT_SCHEMAS["court_opinion_clusters"]
    legacy_schema = schema.remove(schema.get_field_index("source_sha256")).with_metadata({b"custom_key": b"kept"})
    legacy_table = pq.read_table(native).drop(["source_sha256"]).cast(legacy_schema.remove_metadata())
    legacy_path = tmp_path / "legacy.parquet"
    pq.write_table(legacy_table.replace_schema_metadata(legacy_schema.metadata), legacy_path)
    linked = tmp_path / "linked.parquet"
    _add_empty_links(legacy_path, linked)
    assert (pq.read_metadata(linked).metadata or {}).get(b"custom_key") == b"kept"
    assert not _column_meta(linked)["headmatter"].is_stats_set
    assert not _has_dict(_column_meta(linked)["case_name"])

    # _append_native preserves metadata, order, and applies cluster layout.
    prior = pq.read_table(native).slice(0, 8).replace_schema_metadata({b"prior_key": b"yes"})
    delta = pq.read_table(native).slice(8, 8)
    prior_path, delta_path, appended = tmp_path / "prior.parquet", tmp_path / "delta.parquet", tmp_path / "appended.parquet"
    pq.write_table(prior, prior_path)
    pq.write_table(delta, delta_path)
    # Record both headroom checks without requiring 100 GiB free on the test runner.
    checks = []
    monkeypatch.setattr(catchup, "check_headroom", lambda needed, *, path: checks.append((needed, path)))
    catchup._append_native(prior_path, delta_path, appended, guard=lambda: None)
    assert checks == [(0, tmp_path), (0, tmp_path)]
    assert pq.read_table(appended)["cluster_id"].to_pylist() == [str(100 + i) for i in range(16)]
    assert (pq.read_metadata(appended).metadata or {}).get(b"prior_key") == b"yes"
    assert not _column_meta(appended)["headmatter"].is_stats_set
    assert not _has_dict(_column_meta(appended)["case_name"])

    # merge_local_prior opts into layout policy cleanly.
    merged = tmp_path / "merged.parquet"
    clusters_layout = table_layout("court_opinion_clusters")
    assert clusters_layout is not None
    with duckdb.connect() as con:
        merge_local_prior(
            con,
            columns=tuple(schema.names),
            identity="cluster_id",
            order_by="date_filed DESC, cluster_id",
            prior_file=prior_path,
            new_file=delta_path,
            out_file=merged,
            row_group_size=clusters_layout.row_group_rows,
            layout=clusters_layout,
        )
    assert pq.read_table(merged).num_rows == 16
    assert not _column_meta(merged)["headmatter"].is_stats_set
    assert not _has_dict(_column_meta(merged)["case_name"])
    assert _has_dict(_column_meta(merged)["source_sha256"])


def test_documents_writers_apply_layout(tmp_path):
    from spicy_regs.parquet_layout import table_layout
    from spicy_regs.pipelines import docket_reconcile
    from spicy_regs.regulations_source_pointers import carry_detail_links
    from spicy_regs.schemas.regulations_subjects import SOURCE_COLUMNS
    from spicy_regs.transforms import regulations_shape

    assert regulations_shape.ROW_GROUP_ROWS == 2000

    # documents: mapped_table and carry_detail_links coalesce into 8000-row groups.
    doc_src_schema = pa.schema([(name, regulations_shape.TYPES[kind]) for name, kind in SOURCE_COLUMNS["documents"]])
    doc_count = 8_010
    doc_columns = {name: [None] * doc_count for name, _ in SOURCE_COLUMNS["documents"]}
    doc_columns["document_id"] = [f"EPA-2026-0001-{i:05d}" for i in range(doc_count)]
    doc_columns["docket_id"] = ["EPA-2026-0001"] * doc_count
    doc_columns["agency_code"] = ["EPA"] * doc_count
    doc_columns["title"] = [f"Document Title {i}" for i in range(doc_count)]
    doc_columns["document_type"] = ["Rule"] * doc_count
    doc_columns["posted_date"] = ["2026-01-01"] * doc_count
    doc_columns["file_url"] = [f"https://example.org/doc/{i}" for i in range(doc_count)]
    doc_src = tmp_path / "documents_src.parquet"
    pq.write_table(pa.table(doc_columns, schema=doc_src_schema).replace_schema_metadata({b"doc_meta": b"v1"}), doc_src)

    docs_layout = table_layout("documents")
    docs_mapped = tmp_path / "documents.parquet"
    regulations_shape.mapped_table("documents", doc_src, docs_mapped, layout=docs_layout)
    with pq.ParquetFile(docs_mapped) as file:
        assert [file.metadata.row_group(i).num_rows for i in range(file.num_row_groups)] == [8000, 10]
    doc_cols = _column_meta(docs_mapped)
    assert doc_cols["document_id"].is_stats_set and doc_cols["docket_id"].is_stats_set
    assert doc_cols["source_sha256"].is_stats_set
    assert not _has_dict(doc_cols["source_sha256"])
    assert _has_dict(doc_cols["docket_id"]) and _has_dict(doc_cols["agency_code"])

    # carry_detail_links preserves 8000-row groups and layout policy instead of reverting to 2000.
    doc_schema = regulations_shape.subject_schema("documents")
    prior_docs = pq.read_table(docs_mapped).set_column(
        doc_schema.get_field_index("source_sha256"),
        "source_sha256",
        pa.array(["sha256:" + "d" * 64] * doc_count, type=pa.string()),
    )
    prior_docs_path = tmp_path / "prior_documents.parquet"
    pq.write_table(prior_docs, prior_docs_path)
    carried = tmp_path / "carried_documents.parquet"
    carry_detail_links(
        docs_mapped,
        prior_docs_path,
        doc_schema,
        identity="document_id",
        target=carried,
        layout=docs_layout,
    )
    with pq.ParquetFile(carried) as file:
        assert [file.metadata.row_group(i).num_rows for i in range(file.num_row_groups)] == [8000, 10]
    assert (pq.read_metadata(carried).metadata or {}).get(b"doc_meta") == b"v1"
    carried_cols = _column_meta(carried)
    assert carried_cols["title"].is_stats_set and not _has_dict(carried_cols["source_sha256"])

    # with_publisher_status preserves row-group boundaries while keeping documents policy.
    docket_reconcile.with_publisher_status(carried, None)
    with pq.ParquetFile(carried) as file:
        assert [file.metadata.row_group(i).num_rows for i in range(file.num_row_groups)] == [8000, 10]
    reconciled_cols = _column_meta(carried)
    assert reconciled_cols["title"].is_stats_set and not _has_dict(reconciled_cols["source_sha256"])
    assert _has_dict(reconciled_cols["docket_id"])


def test_federal_register_merge_applies_layout(tmp_path, monkeypatch):
    import hashlib
    from spicy_regs.schemas.regulations_subjects import SOURCE_COLUMNS
    from spicy_regs.transforms import build_federal_register as build_fr
    from spicy_regs.transforms import regulations_shape

    assert regulations_shape.ROW_GROUP_ROWS == 2000
    src_schema = pa.schema([(name, regulations_shape.TYPES[kind]) for name, kind in SOURCE_COLUMNS["federal_register"]])
    count = 8_010
    cols = {name: [None] * count for name, _ in SOURCE_COLUMNS["federal_register"]}
    cols["document_number"] = [f"2026-{i:05d}" for i in range(count)]
    cols["publication_date"] = ["2026-01-01"] * count
    cols["abstract"] = [f"Abstract {i}" for i in range(count)]
    cols["title"] = [f"Rule title {i}" for i in range(count)]
    cols["document_type"] = ["Rule"] * count
    cols["rin"] = ["2060-AA01"] * count
    cols["docket_ids_json"] = [f'["EPA-HQ-2026-{i:05d}"]' for i in range(count)]
    # Populate an enabled dictionary column with wide high-entropy values to prove bound_dictionary=True caps it.
    cols["action"] = [
        "".join(hashlib.sha256(f"act-{i}-{j}".encode()).hexdigest() for j in range(4))[:250] for i in range(count)
    ]
    cols["html_url"] = [f"https://www.federalregister.gov/d/2026-{i:05d}" for i in range(count)]
    cols["pdf_url"] = [f"https://www.federalregister.gov/p/2026-{i:05d}.pdf" for i in range(count)]
    cols["body_html_url"] = [f"https://www.federalregister.gov/b/2026-{i:05d}.html" for i in range(count)]
    cols["source_sha256"] = ["sha256:" + "e" * 64] * count

    def fake_build(output_dir, **_kwargs):
        observed = output_dir / build_fr.OUTPUT
        pq.write_table(pa.table(cols, schema=src_schema), observed)
        return observed

    monkeypatch.setattr(build_fr, "build_federal_register", fake_build)
    out = build_fr.merge_federal_register(tmp_path, since="2026-01-01", download_prior=lambda _k, _p: False)
    with pq.ParquetFile(out) as file:
        assert [file.metadata.row_group(i).num_rows for i in range(file.num_row_groups)] == [8000, 10]
        assert file.read()["document_number"].to_pylist() == [f"2026-{i:05d}" for i in range(count)]
    meta = _column_meta(out)
    for kept in ("document_number", "publication_date", "document_type", "rin"):
        assert meta[kept].is_stats_set and meta[kept].has_column_index, kept
    for plain in (
        "abstract",
        "title",
        "html_url",
        "pdf_url",
        "body_html_url",
        "document_number",
        "docket_ids.list.element",
    ):
        assert not _has_dict(meta[plain]), plain
    assert _has_dict(meta["document_type"]) and _has_dict(meta["source_sha256"])
    action_col = meta["action"]
    assert action_col.has_dictionary_page
    assert action_col.data_page_offset - action_col.dictionary_page_offset <= 192 * 1024


def _assert_footer_page_indexes(path, *, expect_page_index: bool = True) -> None:
    with pq.ParquetFile(path) as file:
        for rg_idx in range(file.num_row_groups):
            rg = file.metadata.row_group(rg_idx)
            for col_idx in range(rg.num_columns):
                col = rg.column(col_idx)
                assert col.has_offset_index == expect_page_index, (rg_idx, col.path_in_schema)
                if expect_page_index and col.is_stats_set and col.statistics.has_min_max:
                    assert col.has_column_index, (rg_idx, col.path_in_schema)
                elif not expect_page_index:
                    assert not col.has_column_index, (rg_idx, col.path_in_schema)


@pytest.mark.parametrize("writer_cls", [parquet_layout.ParquetWriter, parquet_layout.BufferedParquetWriter])
def test_default_dictionary_excludes_high_cardinality_payloads_and_non_dict_types(tmp_path, writer_cls):
    from decimal import Decimal

    rows = 32
    schema = pa.schema(
        [
            # Low-cardinality columns expected to remain dictionary-encoded.
            ("agency_code", pa.string()),
            ("document_type", pa.string()),
            ("text_extraction_status", pa.string()),
            ("content_scope", pa.string()),
            ("comment_start_date", pa.string()),
            ("publication_date", pa.string()),
            ("key_type", pa.string()),
            ("year", pa.int64()),
            ("long_label", pa.string()),
            # Payloads and high-cardinality identifiers/hashes/URLs/paths/names/timestamps.
            ("body_text", pa.string()),
            ("comment", pa.string()),
            ("raw_json", pa.string()),
            ("html_with_citations", pa.string()),
            ("abstract", pa.string()),
            ("narrative", pa.string()),
            ("snippet", pa.string()),
            ("notes", pa.string()),
            ("comment_id", pa.string()),
            ("docket_id", pa.string()),
            ("filing_uuid", pa.string()),
            ("source_sha256", pa.string()),
            ("sha1", pa.string()),
            ("file_url", pa.string()),
            ("evidence_uri", pa.string()),
            ("local_path", pa.string()),
            ("witness_locator", pa.string()),
            ("record_key", pa.string()),
            ("document_ref", pa.string()),
            ("title", pa.string()),
            ("client_name", pa.string()),
            ("contact_email", pa.string()),
            ("phone", pa.string()),
            ("street_address", pa.string()),
            ("created_at", pa.string()),
            ("dt_posted", pa.string()),
            ("modify_date", pa.string()),
            ("date_created", pa.string()),
            # Non-dictionary-friendly physical/Arrow types.
            ("score", pa.float64()),
            ("ratio", pa.float32()),
            ("amount", pa.decimal128(10, 2)),
            ("raw_bytes", pa.binary()),
            ("large_bytes", pa.large_binary()),
            ("fixed_bytes", pa.binary(4)),
            ("is_active", pa.bool_()),
            ("empty_col", pa.null()),
        ]
    )
    table = pa.table(
        {
            "agency_code": ["EPA", "FDA"] * (rows // 2),
            "document_type": ["Rule", "Notice"] * (rows // 2),
            "text_extraction_status": ["ok", "derived"] * (rows // 2),
            "content_scope": ["source_page"] * rows,
            "comment_start_date": ["2026-01-01"] * rows,
            "publication_date": ["2026-01-15"] * rows,
            "key_type": ["primary"] * rows,
            "year": [2025, 2026] * (rows // 2),
            # > 4,096 B string exercises the PyArrow max_statistics_size ColumnIndex rule.
            "long_label": ["x" * 5_000, "y" * 5_000] * (rows // 2),
            "body_text": [f"body {i}" for i in range(rows)],
            "comment": [f"comment {i}" for i in range(rows)],
            "raw_json": [f'{{"i": {i}}}' for i in range(rows)],
            "html_with_citations": [f"<p>{i}</p>" for i in range(rows)],
            "abstract": [f"abstract {i}" for i in range(rows)],
            "narrative": [f"narrative {i}" for i in range(rows)],
            "snippet": [f"snippet {i}" for i in range(rows)],
            "notes": [f"note {i}" for i in range(rows)],
            "comment_id": [f"EPA-2026-{i:04d}" for i in range(rows)],
            "docket_id": [f"EPA-2026-{i // 2:04d}" for i in range(rows)],
            "filing_uuid": [f"uuid-{i:04d}" for i in range(rows)],
            "source_sha256": [f"sha256:{i:064x}" for i in range(rows)],
            "sha1": [f"{i:040x}" for i in range(rows)],
            "file_url": [f"https://example.org/file/{i}" for i in range(rows)],
            "evidence_uri": [f"urn:doc:{i}" for i in range(rows)],
            "local_path": [f"dir/sub/file_{i}.pdf" for i in range(rows)],
            "witness_locator": [f"p.{i}:l.1" for i in range(rows)],
            "record_key": [f"rec:{i}" for i in range(rows)],
            "document_ref": [f"2026-{i:05d}" for i in range(rows)],
            "title": [f"Title {i}" for i in range(rows)],
            "client_name": [f"Client {i}" for i in range(rows)],
            "contact_email": [f"user{i}@example.org" for i in range(rows)],
            "phone": [f"555-01{i:02d}" for i in range(rows)],
            "street_address": [f"{i} Main St" for i in range(rows)],
            "created_at": [f"2026-01-01T00:00:{i:02d}Z" for i in range(rows)],
            "dt_posted": [f"2026-01-01T01:00:{i:02d}Z" for i in range(rows)],
            "modify_date": [f"2026-01-01T02:00:{i:02d}Z" for i in range(rows)],
            "date_created": [f"2026-01-01T03:00:{i:02d}Z" for i in range(rows)],
            "score": [float(i) / 10.0 for i in range(rows)],
            "ratio": pa.array([float(i) / 10.0 for i in range(rows)], type=pa.float32()),
            "amount": pa.array([Decimal(f"{i}.25") for i in range(rows)], type=pa.decimal128(10, 2)),
            "raw_bytes": [b"abc"] * rows,
            "large_bytes": pa.array([b"xyz"] * rows, type=pa.large_binary()),
            "fixed_bytes": pa.array([b"abcd"] * rows, type=pa.binary(4)),
            "is_active": [i % 2 == 0 for i in range(rows)],
            "empty_col": pa.array([None] * rows, type=pa.null()),
        },
        schema=schema,
    )
    path = tmp_path / f"{writer_cls.__name__}.parquet"
    with writer_cls(path, schema, compression="zstd") as writer:
        writer.write_table(table)

    cols = _column_meta(path)
    expected_dict = {
        "agency_code",
        "document_type",
        "text_extraction_status",
        "content_scope",
        "comment_start_date",
        "publication_date",
        "key_type",
        "year",
        "long_label",
    }
    for name, col in cols.items():
        assert _has_dict(col) == (name in expected_dict), name

    # Verify footer audit rule including >4,096 B min/max truncation on long_label.
    _assert_footer_page_indexes(path, expect_page_index=True)
    assert cols["long_label"].is_stats_set
    assert not cols["long_label"].statistics.has_min_max
    assert not cols["long_label"].has_column_index
    assert cols["long_label"].has_offset_index
    assert pq.read_table(path).equals(table, check_metadata=True)


def test_default_dictionary_bounds_unexpected_high_cardinality_column(tmp_path):
    import hashlib

    rows = 4_000
    # 250 B high-entropy values let an uncapped 1024-row batch exceed 48 KiB before the first
    # dictionary-size check; the default write_batch_size=128 bounds the dictionary page <= 48 KiB.
    values = ["".join(hashlib.sha256(f"{i}-{j}".encode()).hexdigest() for j in range(4))[:250] for i in range(rows)]
    table = pa.table({"custom_label": values})
    default_path = tmp_path / "default_cap.parquet"
    uncapped_batch_path = tmp_path / "uncapped_batch.parquet"
    custom_path = tmp_path / "custom_cap.parquet"
    parquet_layout.write_table(table, default_path, compression="zstd")
    parquet_layout.write_table(table, uncapped_batch_path, compression="zstd", write_batch_size=1024)
    parquet_layout.write_table(
        table, custom_path, compression="zstd", dictionary_pagesize_limit=512 * 1024, write_batch_size=1024
    )

    default_col = _column_meta(default_path)["custom_label"]
    uncapped_batch_col = _column_meta(uncapped_batch_path)["custom_label"]
    custom_col = _column_meta(custom_path)["custom_label"]
    assert default_col.has_dictionary_page
    assert uncapped_batch_col.has_dictionary_page
    assert custom_col.has_dictionary_page
    default_dict_bytes = default_col.data_page_offset - default_col.dictionary_page_offset
    uncapped_batch_dict_bytes = uncapped_batch_col.data_page_offset - uncapped_batch_col.dictionary_page_offset
    custom_dict_bytes = custom_col.data_page_offset - custom_col.dictionary_page_offset
    assert default_dict_bytes <= parquet_layout.DEFAULT_DICTIONARY_PAGESIZE_LIMIT
    assert uncapped_batch_dict_bytes > parquet_layout.DEFAULT_DICTIONARY_PAGESIZE_LIMIT
    assert default_dict_bytes < uncapped_batch_dict_bytes < custom_dict_bytes
    _assert_footer_page_indexes(default_path, expect_page_index=True)
    assert pq.read_table(default_path).equals(table, check_metadata=True)


def test_explicit_dictionary_and_layout_overrides_are_respected(tmp_path, monkeypatch):
    table = pa.table(
        {
            "agency_code": ["EPA", "FDA"] * 8,
            "comment_id": [f"EPA-{i:04d}" for i in range(16)],
            "body_text": [f"prose {i}" for i in range(16)],
            "source_sha256": ["sha256:" + "a" * 64] * 16,
        }
    )

    p_false = tmp_path / "false.parquet"
    parquet_layout.write_table(table, p_false, compression="zstd", use_dictionary=False)
    assert all(not _has_dict(col) for col in _column_meta(p_false).values())

    p_true = tmp_path / "true.parquet"
    parquet_layout.write_table(table, p_true, compression="zstd", use_dictionary=True)
    assert all(_has_dict(col) for col in _column_meta(p_true).values())

    p_list = tmp_path / "list.parquet"
    parquet_layout.write_table(table, p_list, compression="zstd", use_dictionary=["comment_id"])
    list_cols = _column_meta(p_list)
    assert _has_dict(list_cols["comment_id"])
    assert not _has_dict(list_cols["agency_code"])
    assert not _has_dict(list_cols["body_text"])

    # use_dictionary=None falls through to default schema-guided selection (not PyArrow's True).
    p_none = tmp_path / "none.parquet"
    parquet_layout.write_table(table, p_none, compression="zstd", use_dictionary=None)
    none_cols = _column_meta(p_none)
    assert _has_dict(none_cols["agency_code"])
    assert not _has_dict(none_cols["comment_id"])
    assert not _has_dict(none_cols["body_text"])
    assert not _has_dict(none_cols["source_sha256"])

    # String/bytes values are rejected instead of iterating characters into PyArrow.
    for bad in ("false", b"agency_code"):
        with pytest.raises(TypeError, match="use_dictionary"):
            parquet_layout.write_table(table, tmp_path / "bad.parquet", use_dictionary=bad)

    # TableLayoutPolicy remains authoritative over default schema-guided exclusions.
    policy = parquet_layout.TableLayoutPolicy(
        row_group_rows=8_000,
        disable_dictionary=("body_text",),
        page_index=False,
        bound_dictionary=True,
    )
    p_policy = tmp_path / "policy.parquet"
    parquet_layout.write_table(table, p_policy, compression="zstd", layout=policy)
    policy_cols = _column_meta(p_policy)
    assert not _has_dict(policy_cols["body_text"])
    assert _has_dict(policy_cols["source_sha256"]) and _has_dict(policy_cols["comment_id"])
    _assert_footer_page_indexes(p_policy, expect_page_index=False)

    # Explicit caller use_dictionary=False or [] skips bound_dictionary limit/batch overrides.
    seen_options: list[dict] = []
    orig_init = pq.ParquetWriter.__init__

    def capture_init(self, where, schema, **kwargs):
        seen_options.append(dict(kwargs))
        orig_init(self, where, schema, **kwargs)

    monkeypatch.setattr(pq.ParquetWriter, "__init__", capture_init)
    for tag, empty_setting in (("false", False), ("empty_list", [])):
        p_policy_override = tmp_path / f"policy_override_{tag}.parquet"
        parquet_layout.write_table(
            table, p_policy_override, compression="zstd", layout=policy, use_dictionary=empty_setting
        )
        assert all(not _has_dict(col) for col in _column_meta(p_policy_override).values())
        _assert_footer_page_indexes(p_policy_override, expect_page_index=False)
        forwarded = seen_options[-1]
        assert "dictionary_pagesize_limit" not in forwarded
        assert "write_batch_size" not in forwarded


@pytest.mark.parametrize("writer_cls", [parquet_layout.ParquetWriter, parquet_layout.BufferedParquetWriter])
def test_default_dictionary_handles_nested_schemas_and_empty_tables(tmp_path, writer_cls):
    nested_schema = pa.schema(
        [
            ("tags", pa.list_(pa.string())),
            ("urls", pa.large_list(pa.string())),
            ("embedding", pa.list_(pa.float32(), 2)),
            (
                "meta",
                pa.struct(
                    [
                        ("status", pa.string()),
                        ("body_text", pa.string()),
                        ("item_id", pa.string()),
                        ("score", pa.float64()),
                    ]
                ),
            ),
            ("attrs", pa.map_(pa.string(), pa.string())),
            ("dict_code", pa.dictionary(pa.int8(), pa.string())),
            ("dict_body", pa.dictionary(pa.int8(), pa.string())),
        ]
    )
    nested_table = pa.table(
        {
            "tags": [["alpha", "beta"], ["alpha"]] * 4,
            "urls": pa.array([["https://example.org/a"], ["https://example.org/b"]] * 4, type=pa.large_list(pa.string())),
            "embedding": pa.array([[0.1, 0.2], [0.3, 0.4]] * 4, type=pa.list_(pa.float32(), 2)),
            "meta": [
                {"status": "ok", "body_text": f"long {i}", "item_id": f"id-{i}", "score": float(i)}
                for i in range(8)
            ],
            "attrs": [[("k1", "v1"), ("k2", "v2")]] * 8,
            "dict_code": pa.array(["C1", "C2"] * 4).dictionary_encode(),
            "dict_body": pa.array([f"body-{i}" for i in range(8)]).dictionary_encode(),
        },
        schema=nested_schema,
    )
    nested_path = tmp_path / f"nested_{writer_cls.__name__}.parquet"
    with writer_cls(nested_path, nested_schema, compression="zstd") as writer:
        writer.write_table(nested_table)

    cols = _column_meta(nested_path)
    expected_dict = {"tags.list.element", "meta.status", "attrs.key_value.value", "dict_code"}
    for path_name, col in cols.items():
        assert _has_dict(col) == (path_name in expected_dict), path_name
    _assert_footer_page_indexes(nested_path, expect_page_index=True)
    roundtripped = pq.read_table(nested_path)
    assert roundtripped.equals(nested_table)
    assert roundtripped.to_pylist() == nested_table.to_pylist()

    # Empty table and all-excluded schema write cleanly with schema preserved.
    all_excluded_schema = pa.schema(
        [("comment_id", pa.string()), ("body_text", pa.string()), ("score", pa.float64())]
    )
    assert parquet_layout._default_dictionary_columns(all_excluded_schema) == []
    empty_table = pa.table({f.name: pa.array([], type=f.type) for f in all_excluded_schema}, schema=all_excluded_schema)
    empty_path = tmp_path / f"empty_{writer_cls.__name__}.parquet"
    with writer_cls(empty_path, all_excluded_schema, compression="zstd") as writer:
        writer.write_table(empty_table)
    with pq.ParquetFile(empty_path) as file:
        assert file.metadata.num_rows == 0
        assert file.read().equals(empty_table, check_metadata=True)

    non_empty_excluded = pa.table(
        {"comment_id": ["c1", "c2"], "body_text": ["a", "b"], "score": [1.0, 2.0]},
        schema=all_excluded_schema,
    )
    all_plain_path = tmp_path / f"all_plain_{writer_cls.__name__}.parquet"
    with writer_cls(all_plain_path, all_excluded_schema, compression="zstd") as writer:
        writer.write_table(non_empty_excluded)
    assert all(not _has_dict(col) for col in _column_meta(all_plain_path).values())
    _assert_footer_page_indexes(all_plain_path, expect_page_index=True)
    assert pq.read_table(all_plain_path).equals(non_empty_excluded, check_metadata=True)


def test_buffered_parquet_writer_write_batch_coalesces_small_batches(tmp_path):
    schema = pa.schema(
        [
            ("record_id", pa.string()),
            ("source_locator_json", pa.string()),
            ("agency_code", pa.string()),
        ]
    )
    batches = [
        pa.record_batch(
            {
                "record_id": [f"r-{b * 128 + i:05d}" for i in range(128)],
                "source_locator_json": [f'{{"b": {b}, "i": {i}}}' for i in range(128)],
                "agency_code": ["EPA"] * 128,
            },
            schema=schema,
        )
        for b in range(50)
    ]
    empty_batch = pa.record_batch(
        {"record_id": pa.array([], pa.string()), "source_locator_json": pa.array([], pa.string()), "agency_code": pa.array([], pa.string())},
        schema=schema,
    )
    path = tmp_path / "coalesced_batches.parquet"
    with parquet_layout.BufferedParquetWriter(path, schema, compression="zstd") as writer:
        writer.write_batch(empty_batch)
        for batch in batches:
            writer.write_batch(batch)
        with pytest.raises(ValueError, match="row_group_size must be positive"):
            writer.write_batch(batches[0], row_group_size=0)
        with pytest.raises(ValueError, match="schema does not match"):
            writer.write_batch(pa.record_batch({"wrong": [1]}, schema=pa.schema([("wrong", pa.int64())])))

    with pq.ParquetFile(path) as file:
        assert file.num_row_groups == 1
        assert file.metadata.num_rows == 50 * 128
        expected = pa.Table.from_batches(batches, schema=schema)
        assert file.read().equals(expected, check_metadata=True)
        rg = file.metadata.row_group(0)
        cols = {rg.column(i).path_in_schema: rg.column(i) for i in range(rg.num_columns)}
        assert not cols["source_locator_json"].is_stats_set
        assert not _has_dict(cols["source_locator_json"])
        assert cols["record_id"].is_stats_set
        assert _has_dict(cols["agency_code"])


def test_buffered_parquet_writer_and_write_query_emit_uniform_row_groups_without_sawtooth(tmp_path):
    """Splitting across batch boundaries emits exact target-sized groups instead of alternating sawtooth chunks."""
    schema = pa.schema([("id", pa.int64()), ("label", pa.string())])
    policy = parquet_layout.TableLayoutPolicy(row_group_rows=8_000, disable_dictionary=())

    # 8 x 3,000 rows = 24,000 rows -> [8_000, 8_000, 8_000], never [6_000, 6_000, 6_000, 6_000].
    sawtooth_path = tmp_path / "uniform_batches.parquet"
    with parquet_layout.BufferedParquetWriter(sawtooth_path, schema, layout=policy, compression="zstd") as writer:
        for i in range(8):
            chunk = pa.table(
                {"id": list(range(i * 3_000, (i + 1) * 3_000)), "label": ["ok"] * 3_000},
                schema=schema,
            )
            writer.write_table(chunk)
    with pq.ParquetFile(sawtooth_path) as file:
        assert [file.metadata.row_group(i).num_rows for i in range(file.num_row_groups)] == [8_000, 8_000, 8_000]
        assert file.read()["id"].to_pylist() == list(range(24_000))

    # Planted sawtooth negative control via write_query (DuckDB yields 1,024-row batches against row_group_rows=8,000).
    # Previously emitted [7_168, 7_168, 7_168, 3_496]; now emits uniform [8_000, 8_000, 8_000, 1_000].
    query_path = tmp_path / "uniform_query.parquet"
    with duckdb.connect() as con:
        rel = con.sql("SELECT range::BIGINT AS id, 'ok'::VARCHAR AS label FROM range(25000)")
        parquet_layout.write_query(rel, query_path, layout=policy, metadata={b"query_meta": b"kept"})
    with pq.ParquetFile(query_path) as file:
        assert [file.metadata.row_group(i).num_rows for i in range(file.num_row_groups)] == [
            8_000,
            8_000,
            8_000,
            1_000,
        ]
        assert file.read()["id"].to_pylist() == list(range(25_000))
        assert (file.metadata.metadata or {}).get(b"query_meta") == b"kept"


def test_write_query_routes_through_buffered_write_batch_override(tmp_path, monkeypatch):
    """Verify write_query executes BufferedParquetWriter.write_batch and preserves row order and coalescing."""
    called = 0
    original = parquet_layout.BufferedParquetWriter.write_batch

    def spy(self, batch, row_group_size=None):
        nonlocal called
        called += 1
        return original(self, batch, row_group_size=row_group_size)

    monkeypatch.setattr(parquet_layout.BufferedParquetWriter, "write_batch", spy)
    path = tmp_path / "query_spy.parquet"
    with duckdb.connect() as con:
        rel = con.sql("SELECT range::BIGINT AS id, ('v' || (range % 5))::VARCHAR AS kind FROM range(5000)")
        parquet_layout.write_query(rel, path)
    assert called >= 5
    with pq.ParquetFile(path) as file:
        assert file.num_row_groups == 1
        assert file.read()["id"].to_pylist() == list(range(5_000))


def test_write_rows_default_layout_coalesces_small_batches_and_preserves_metadata_rules(tmp_path):
    """write_rows(layout=None) packs small batches into 1 coarse RG instead of emitting tiny 2,000-row groups."""
    from spicy_regs.parquet_rows import write_rows

    schema = pa.schema([("row_id", pa.string()), ("agency_code", pa.string()), ("body_text", pa.string())])
    records = [
        {"row_id": f"r-{i:05d}", "agency_code": "EPA" if i % 2 == 0 else "FDA", "body_text": f"text {i}"}
        for i in range(6_500)
    ]
    path = tmp_path / "default_coalesced.parquet"
    write_rows(records, path, schema, batch_size=500)
    with pq.ParquetFile(path) as file:
        assert [file.metadata.row_group(i).num_rows for i in range(file.num_row_groups)] == [6_500]
        assert file.read().to_pylist() == records
        cols = _column_meta(path)
        assert cols["row_id"].is_stats_set and not _has_dict(cols["row_id"])
        assert _has_dict(cols["agency_code"])
        assert not cols["body_text"].is_stats_set and not _has_dict(cols["body_text"])


def test_buffered_parquet_writer_mid_table_byte_split_and_eager_oversized_flush(tmp_path):
    """Mid-table max_bytes splitting packs room_bytes cleanly and flushes indivisible oversized rows eagerly."""
    schema = pa.schema([("id", pa.int64()), ("text_content", pa.string())])

    # Mid-table byte split: 4 rows of 64B buffered, then a 12-row batch arrives pushing past max_bytes.
    # Head fits room_bytes and flushes without exceeding max_bytes; remainder keeps exact order.
    split_path = tmp_path / "byte_split.parquet"
    seed = pa.table({"id": [0, 1, 2, 3], "text_content": ["a" * 64] * 4}, schema=schema)
    more = pa.table({"id": list(range(4, 16)), "text_content": ["b" * 64] * 12}, schema=schema)
    cap = seed.nbytes + more.slice(0, 2).nbytes
    with parquet_layout.BufferedParquetWriter(split_path, schema, max_bytes=cap, compression="zstd") as writer:
        writer.write_table(seed)
        writer.write_table(more)
    with pq.ParquetFile(split_path) as file:
        counts = [file.metadata.row_group(i).num_rows for i in range(file.num_row_groups)]
        assert len(counts) >= 3
        assert counts[0] == 6
        assert file.read()["id"].to_pylist() == list(range(16))

    # Indivisible oversized single row queued after a small row flushes eagerly once written.
    oversized_path = tmp_path / "eager_oversized.parquet"
    small_before = pa.table({"id": [1], "text_content": ["ok"]}, schema=schema)
    giant = pa.table({"id": [2], "text_content": ["x" * 4096]}, schema=schema)
    small_after = pa.table({"id": [3], "text_content": ["tail"]}, schema=schema)
    with parquet_layout.BufferedParquetWriter(oversized_path, schema, max_bytes=512, compression="zstd") as writer:
        writer.write_table(small_before)
        writer.write_table(giant)
        # Eager flush on self._bytes >= self._max_bytes clears giant immediately before small_after arrives.
        assert writer._parts == []
        writer.write_table(small_after)
    with pq.ParquetFile(oversized_path) as file:
        assert [file.metadata.row_group(i).num_rows for i in range(file.num_row_groups)] == [1, 1, 1]
        assert file.read()["id"].to_pylist() == [1, 2, 3]


def test_text_content_markdown_and_prose_disable_dictionary_and_emit_page_index(tmp_path):
    """Negative control: prose/payload columns never emit DICTIONARY_PAGE and emit page indexes."""
    from spicy_regs.court_subjects import SUBJECT_SCHEMAS
    from spicy_regs.pipelines import comment_attachment_recovery as recovery
    from spicy_regs.transforms import regulations_shape, table_merge

    # 1. documents layout disables dictionary on text_content, title, reason_withdrawn, URLs, and PDF JSON.
    doc_schema = regulations_shape.subject_schema("documents")
    doc_rows = []
    for i in range(8):
        row = {f.name: None for f in doc_schema}
        row.update(
            document_id=f"EPA-2026-{i:04d}",
            docket_id="EPA-2026-0001",
            agency_code="EPA",
            title=f"Title {i}",
            document_type="Rule",
            file_url=f"https://example.org/{i}",
            reason_withdrawn=f"Reason {i}",
            text_content=f"Extracted prose body {i} " + ("x" * 256),
            pdf_extraction_results_json=f'[{{"page":{i}}}]',
            attachments=[{"url": f"https://example.org/a/{i}", "format": "pdf", "size": 100}],
            attachment_records=[
                {
                    "attachment_id": f"att-{i}",
                    "title": f"Attachment {i}",
                    "file_formats": [{"url": f"https://example.org/ff/{i}", "format": "pdf", "size": 100}],
                    "restrict_reason": None,
                    "restrict_reason_type": None,
                }
            ],
        )
        doc_rows.append(row)
    docs_path = tmp_path / "docs_layout.parquet"
    parquet_layout.write_table(
        pa.Table.from_pylist(doc_rows, schema=doc_schema),
        docs_path,
        compression="zstd",
        layout=parquet_layout.table_layout("documents"),
    )
    doc_cols = _column_meta(docs_path)
    for plain in (
        "source_sha256",
        "text_content",
        "title",
        "reason_withdrawn",
        "file_url",
        "attachments.list.element.url",
        "attachment_records.list.element.title",
        "attachment_records.list.element.file_formats.list.element.url",
        "pdf_extraction_results_json",
    ):
        assert not doc_cols[plain].has_dictionary_page, plain
        assert not _has_dict(doc_cols[plain]), plain
    assert _has_dict(doc_cols["agency_code"]) and _has_dict(doc_cols["docket_id"])
    _assert_footer_page_indexes(docs_path, expect_page_index=True)

    # 2. court_opinion_clusters disables dictionary on every prose column.
    cluster_schema = SUBJECT_SCHEMAS["court_opinion_clusters"]
    cluster_rows = []
    for i in range(8):
        row = {f.name: None for f in cluster_schema}
        row.update(
            cluster_id=str(i),
            court_id="ca9",
            case_name=f"Case {i}",
            case_name_full=f"Full Case {i}",
            procedural_history=f"History {i}",
            attorneys=[f"Counsel {i}"],
            posture=f"Posture {i}",
            syllabus=f"Syllabus {i}",
            headnotes=f"Headnotes {i}",
            summary=f"Summary {i}",
            disposition=f"Disposition {i}",
            history=f"Hist {i}",
            other_dates=f"Dates {i}",
            cross_reference=f"Ref {i}",
            correction=f"Corr {i}",
            arguments=f"Args {i}",
            headmatter=f"Headmatter {i}",
            judges=f"Judge {i}",
            absolute_url=f"https://www.courtlistener.com/opinion/{i}/c/",
            slug=f"case-{i}",
            ingest_source="bulk",
        )
        cluster_rows.append(row)
    clusters_path = tmp_path / "clusters_layout.parquet"
    parquet_layout.write_table(
        pa.Table.from_pylist(cluster_rows, schema=cluster_schema),
        clusters_path,
        compression="zstd",
        layout=parquet_layout.table_layout("court_opinion_clusters"),
    )
    cluster_cols = _column_meta(clusters_path)
    for plain in (
        "case_name",
        "case_name_full",
        "absolute_url",
        "slug",
        "procedural_history",
        "attorneys.list.element",
        "posture",
        "syllabus",
        "headnotes",
        "summary",
        "disposition",
        "history",
        "other_dates",
        "cross_reference",
        "correction",
        "arguments",
        "headmatter",
        "judges",
    ):
        assert not cluster_cols[plain].has_dictionary_page, plain
        assert not _has_dict(cluster_cols[plain]), plain
    assert _has_dict(cluster_cols["court_id"]) and _has_dict(cluster_cols["ingest_source"])
    _assert_footer_page_indexes(clusters_path, expect_page_index=True)

    # 3. Default schema-guided selection disables dictionary on markdown, text_content, and court prose columns.
    prose_schema = pa.schema(
        [
            ("markdown", pa.string()),
            ("text_content", pa.string()),
            ("syllabus", pa.string()),
            ("headnotes", pa.string()),
            ("headmatter", pa.string()),
            ("procedural_history", pa.string()),
            ("ingest_source", pa.string()),
        ]
    )
    assert parquet_layout._default_dictionary_columns(prose_schema) == ["ingest_source"]

    # 4. comment_attachment_recovery._write_part uses parquet_layout (page index + no dict on prose).
    part_work = tmp_path / "recovery"
    part_work.mkdir()
    sample = tuple(
        "sha256:" + "0" * 64 if name == "sha256" else (1 if "int" in kind else f"val-{name}")
        for name, kind in recovery._PART_SCHEMA_FIELDS
    )
    part_name = recovery._write_part(part_work, [sample])
    part_cols = _column_meta(part_work / "text" / part_name)
    assert all(col.has_offset_index for col in part_cols.values())
    if "text" in part_cols:
        assert not part_cols["text"].has_dictionary_page

    # 5. table_merge._prior_file and retire_prior_rows route through write_query (page index + plain text_content).
    p1, p2 = tmp_path / "p1.parquet", tmp_path / "p2.parquet"
    pq.write_table(pa.table({"id": ["a"], "text_content": ["first prose"], "scope": ["keep"]}), p1)
    pq.write_table(pa.table({"id": ["b"], "text_content": ["second prose"], "scope": ["drop"]}), p2)
    merged = tmp_path / "merged_prior.parquet"
    table_merge._prior_file([p1, p2], merged)
    merged_cols = _column_meta(merged)
    assert merged_cols["id"].has_offset_index and not merged_cols["text_content"].has_dictionary_page
    assert table_merge.retire_prior_rows(merged, scope="drop") == 1
    retired_cols = _column_meta(merged)
    assert retired_cols["id"].has_offset_index and not retired_cols["text_content"].has_dictionary_page
    assert pq.read_table(merged)["id"].to_pylist() == ["a"]


def test_scorecard_table_layouts_bound_zstd_expansion_with_dictionaries(tmp_path):
    """Scorecard tables dictionary-encode repeating IDs/keys/URLs while keeping prose/JSON plain."""
    from spicy_regs.scorecards.etl import POLICIES

    table_name = "scorecard_member_links"
    schema = POLICIES[table_name].subject_schema
    policy = parquet_layout.table_layout(table_name)
    assert policy is not None and policy.bound_dictionary

    rows = 20_000
    data = {}
    for field in schema:
        name = field.name
        if name == "candidate_count":
            data[name] = pa.array([1] * rows, type=field.type)
        elif name == "publisher_member_key":
            data[name] = pa.array([f"member-{i % 500:04d}" for i in range(rows)], type=field.type)
        elif name == "bioguide_id":
            data[name] = pa.array([f"A{i % 500:06d}" for i in range(rows)], type=field.type)
        elif name == "scorecard_id":
            data[name] = pa.array([f"publisher-slug-{i % 40:02d}:2025" for i in range(rows)], type=field.type)
        elif name == "source_snapshot_id":
            data[name] = pa.array([f"scorecard-snapshot:00000000-0000-0000-0000-{i % 40:012d}" for i in range(rows)], type=field.type)
        elif name == "capture_id":
            data[name] = pa.array([f"{i % 40:032x}" for i in range(rows)], type=field.type)
        elif name == "source_url":
            data[name] = pa.array([f"https://publisher.example.org/scorecards/congress-119/edition-{i % 40:02d}" for i in range(rows)], type=field.type)
        elif name == "source_path":
            data[name] = pa.array([f"table/rows/{i}/record" for i in range(rows)], type=field.type)
        elif name == "candidates_json":
            data[name] = pa.array([f'[{{"bioguide_id":"A{i % 500:06d}"}}]' for i in range(rows)], type=field.type)
        elif name == "correction_evidence_json":
            data[name] = pa.array([None] * rows, type=field.type)
        elif name == "reason":
            data[name] = pa.array(["unique_normalized_name_historical_term" for _ in range(rows)], type=field.type)
        else:
            data[name] = pa.array(["resolved"] * rows, type=field.type)
    table = pa.table(data, schema=schema)

    dict_path = tmp_path / "scorecard_dict.parquet"
    plain_path = tmp_path / "scorecard_plain.parquet"
    parquet_layout.write_table(table, dict_path, compression="zstd", layout=policy)
    parquet_layout.write_table(table, plain_path, compression="zstd", use_dictionary=False)

    def _sizes(path):
        meta = pq.read_metadata(path)
        rg = meta.row_group(0)
        uncompressed = sum(rg.column(i).total_uncompressed_size for i in range(rg.num_columns))
        compressed = sum(rg.column(i).total_compressed_size for i in range(rg.num_columns))
        return uncompressed, compressed

    plain_u, plain_c = _sizes(plain_path)
    dict_u, dict_c = _sizes(dict_path)
    # Planted negative control: plain encoding inflates uncompressed buffers and ZSTD expansion dramatically.
    assert plain_u / plain_c > 30.0
    assert dict_u < plain_u * 0.30
    assert dict_c < plain_c * 0.35

    cols = _column_meta(dict_path)
    for dict_col in (
        "scorecard_id",
        "source_snapshot_id",
        "capture_id",
        "source_url",
        "bioguide_id",
        "publisher_member_key",
        "reason",
    ):
        assert _has_dict(cols[dict_col]), dict_col
    for plain_col in ("candidates_json", "correction_evidence_json", "source_path"):
        assert not _has_dict(cols[plain_col]), plain_col
    assert pq.read_table(dict_path).equals(table)

    items_policy = parquet_layout.table_layout("scorecard_items")
    assert items_policy is not None
    assert "references.list.element.source_path" in items_policy.disable_dictionary
    assert "title" in items_policy.disable_dictionary


@pytest.mark.parametrize("layout", [None, parquet_layout.TableLayoutPolicy(512, ())])
def test_url_stays_plain_even_when_a_table_supplies_a_layout(tmp_path, layout):
    # Cover the standalone url field reported for omb_control_numbers and executive_orders.
    values = [f"https://example.invalid/{i}" for i in range(256)]
    table = pa.table({"status": ["active"] * len(values), "url": values})
    path = tmp_path / "urls.parquet"
    write_table(table, path, compression="zstd", layout=layout)
    columns = _column_meta(path)
    assert _has_dict(columns["status"])
    assert columns["url"].has_offset_index and not columns["url"].has_dictionary_page
