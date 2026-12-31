"""Hermetic regression tests for ``legislative_tables`` Parquet footer and row-group layout."""

from __future__ import annotations

import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from spicy_regs import legislative_tables
from spicy_regs.legislative_documents import field_registry
from spicy_regs.processing_checkpoints import custom_metadata
from spicy_regs.transforms.read_checkpoints import read_checkpoints

_CHECKPOINT_KEY = b"spicy_regs.read_checkpoints.laws-uslm.v1"


def _varchar_row(dataset: str, **values: str | None) -> dict[str, str | None]:
    base = {field["name"]: None for field in field_registry()[dataset]["fields"]}
    base.update(values)
    return base


def _write_source(path: Path, dataset: str, rows: list[dict[str, str | None]], metadata: dict[bytes, bytes] | None = None) -> Path:
    schema = pa.schema([(field["name"], pa.string()) for field in field_registry()[dataset]["fields"]])
    table = pa.Table.from_pylist(rows, schema=schema)
    with pq.ParquetWriter(path, schema, compression="zstd") as writer:
        if metadata:
            writer.add_key_value_metadata(metadata)
        writer.write_table(table)
    return path


def test_to_public_stores_kv_metadata_once_outside_arrow_schema(tmp_path: Path):
    payload = [
        {"law_id": f"119-public-{i}", "uslm_reader_version": "laws-uslm-v3", "uslm_sha256": f"sha256:{i:064x}"}
        for i in range(400)
    ]
    encoded = json.dumps(payload, separators=(",", ":")).encode()
    assert len(encoded) > 40_000

    src = _write_source(
        tmp_path / "laws_src.parquet",
        "laws",
        [
            _varchar_row(
                "laws",
                law_id="119-public-1",
                congress="119",
                law_type="public",
                number="1",
                uslm_outcome="captured",
                law_text_outcome="not_requested",
            )
        ],
        {_CHECKPOINT_KEY: encoded},
    )
    dst = tmp_path / "laws.parquet"
    legislative_tables.to_public("laws", src, dst)

    meta = pq.read_metadata(dst).metadata or {}
    assert meta[_CHECKPOINT_KEY] == encoded
    assert len(meta[b"ARROW:schema"]) < 4_096
    assert pq.read_schema(dst).metadata is None
    assert custom_metadata(dst) == {_CHECKPOINT_KEY: encoded}
    assert pq.ParquetFile(dst).read().schema.metadata == {_CHECKPOINT_KEY: encoded}
    assert read_checkpoints(dst, "laws-uslm") == payload

    # Planted negative control: schema.with_metadata(metadata) duplicates the payload inside ARROW:schema.
    control = tmp_path / "laws_dup_meta.parquet"
    schema = pq.read_schema(dst)
    table = pq.read_table(dst).replace_schema_metadata({_CHECKPOINT_KEY: encoded})
    with pq.ParquetWriter(control, schema.with_metadata({_CHECKPOINT_KEY: encoded}), compression="zstd") as writer:
        writer.write_table(table)
    ctrl_meta = pq.read_metadata(control).metadata or {}
    assert len(ctrl_meta[b"ARROW:schema"]) > len(encoded)


def test_to_public_coalesces_non_print_batches_into_coarse_row_groups(tmp_path: Path):
    digest_a = "a" * 64
    digest_b = "b" * 64
    rows = [
        _varchar_row(
            "section_diff_items",
            bill_id="119-hr-1",
            from_version_code="ih",
            from_source="govinfo",
            to_version_code="eh",
            to_source="govinfo",
            seq=str(i),
            op="modified",
            moved="false",
            from_text_sha256=digest_a,
            to_text_sha256=digest_b,
            from_text_chars="10",
            to_text_chars="12",
            text_diff_truncated="false",
            financial_amounts_changed="false",
            financial_has_amendment_annotations="false",
        )
        for i in range(6_500)
    ]
    src = _write_source(tmp_path / "diff_src.parquet", "section_diff_items", rows)
    dst = tmp_path / "section_diff_items.parquet"

    legislative_tables.to_public("section_diff_items", src, dst)

    with pq.ParquetFile(dst) as pf:
        assert pf.metadata.num_rows == 6_500
        assert pf.metadata.num_row_groups == 1
        rg = pf.metadata.row_group(0)
        assert all(rg.column(i).has_offset_index for i in range(rg.num_columns))


def test_to_public_preserves_print_subject_row_group_context_alignment(tmp_path: Path):
    body_sha = "c" * 64
    rows = [
        _varchar_row(
            "document_citations",
            document_key=f"doc-{i}",
            document_kind="crs_report",
            cite_kind="usc",
            target_key="42-usc-1983",
            span_start="0",
            span_end="12",
            evidence_page=str((i % 9) + 1),
            matched_text="42 U.S.C. 1983",
            target_table="usc",
            target_resolved="true",
            target_rule="usc_v1",
            stated_by_index="false",
            rule_name="rule-a",
            rule_version="v1",
            body_rendition="text",
            body_derivation="native",
            text_sha256=body_sha,
        )
        for i in range(legislative_tables._CITATION_BATCH + 1)
    ]
    src = _write_source(tmp_path / "cites_src.parquet", "document_citations", rows)
    dst = tmp_path / "document_citations.parquet"

    legislative_tables.to_public("document_citations", src, dst)

    with pq.ParquetFile(dst) as pf:
        # Compact citation groups span multiple input batches, with one context per physical group.
        assert pf.metadata.row_group(0).num_rows == legislative_tables._CITATION_BATCH > legislative_tables._BATCH
        assert pf.metadata.num_row_groups == 2
        assert len((pf.metadata.metadata or {})[b"ARROW:schema"]) < 4_096

    restored = [row for batch in legislative_tables.iter_source_batches("document_citations", [dst]) for row in batch]
    assert len(restored) == len(rows)
    assert restored[0]["evidence_page"] == "1"
    assert restored[-1]["evidence_page"] == rows[-1]["evidence_page"]


def test_as_builder_input_coalesces_batches_and_avoids_arrow_schema_duplication(tmp_path: Path):
    payload = [{"law_id": f"119-public-{i}", "uslm_sha256": f"sha256:{i:064x}"} for i in range(400)]
    encoded = json.dumps(payload, separators=(",", ":")).encode()
    rows = [
        _varchar_row(
            "laws",
            law_id=f"119-public-{i}",
            congress="119",
            law_type="public",
            number=str(i),
            uslm_outcome="captured",
            law_text_outcome="not_requested",
        )
        for i in range(1, 4_501)
    ]
    src = _write_source(tmp_path / "laws_src.parquet", "laws", rows, {_CHECKPOINT_KEY: encoded})
    public = tmp_path / "laws.parquet"
    restored = tmp_path / "laws_restored.parquet"

    legislative_tables.to_public("laws", src, public)
    legislative_tables.as_builder_input("laws", [public], restored)

    with pq.ParquetFile(restored) as pf:
        assert pf.metadata.num_rows == 4_500
        assert pf.metadata.num_row_groups == 1
        meta = pf.metadata.metadata or {}
        assert meta[_CHECKPOINT_KEY] == encoded
        assert b"ARROW:schema" not in meta
    assert pq.read_schema(restored).metadata == {_CHECKPOINT_KEY: encoded}
    assert custom_metadata(restored) == {_CHECKPOINT_KEY: encoded}
