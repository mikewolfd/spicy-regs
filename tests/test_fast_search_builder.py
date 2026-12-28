"""Tests and planted negative controls for ``spicy_regs.search_pack`` (Wave 1F / ``ss-j8b1`` Part A)."""

from __future__ import annotations

import json
import math
from datetime import date
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs import ddk_bridge, key_index
from spicy_regs.search_pack import (
    BM25_FORMAT_MAGIC,
    CORE_COLLECTION_NAMES,
    EXACT_KEY_FORMAT_MAGIC,
    FACET_BITMAP_FORMAT_MAGIC,
    GRAPH_FORMAT_MAGIC,
    GRAPH_LAYOUT_VERSION,
    SPAN_SIDECAR_FORMAT_MAGIC,
    ShardBm25Stats,
    bm25_score,
    build_citation_spans,
    build_collection_pack,
    build_core_collection_specs,
    build_core_pack_plan,
    build_fr_docket_graph,
    encode_exact_key,
    get_core_collection_spec,
    merge_shard_stats,
    tokenize_text,
    validate_bm25_manifest,
)
from spicy_regs.search_pack import graph_spans


def _uncalibrated_local_bm25(
    tf: int,
    doc_len: int,
    local_n: int,
    local_df: int,
    local_avgdl: float,
    *,
    k1: float = 1.2,
    b: float = 0.75,
) -> float:
    """Deliberately buggy local-stats BM25 (FSHI0001 anti-pattern) used only as a negative control."""
    idf = math.log(1.0 + (local_n - local_df + 0.5) / (local_df + 0.5))
    denom = tf + k1 * (1.0 - b + b * (doc_len / local_avgdl))
    return idf * (tf * (k1 + 1.0)) / denom


def _write_parquet(path: Path, table: pa.Table) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, path)
    return path


# --------------------------------------------------------------------------- #
# Core 5 collection specs & parity with ddk_bridge / key_index
# --------------------------------------------------------------------------- #


def test_core_pack_plan_covers_five_collections_and_preserves_key_index() -> None:
    plan = build_core_pack_plan(release_id="rel-test-1")
    assert tuple(plan["collections"].keys()) == CORE_COLLECTION_NAMES
    assert plan["bm25DefaultFormat"] == BM25_FORMAT_MAGIC
    assert "FSHI0001" in plan["forbiddenBm25Formats"]
    assert plan["exactKeyFormat"] == EXACT_KEY_FORMAT_MAGIC
    assert plan["facetFormat"] == FACET_BITMAP_FORMAT_MAGIC

    specs = build_core_collection_specs()
    assert len(specs["comments_search"].sources) == 1
    assert len(specs["federal_register_documents"].sources) == 1
    assert len(specs["legislation"].sources) == 7
    assert len(specs["rulemaking_dockets"].sources) == 6
    assert len(specs["court_opinions"].sources) == 1

    # Composite keys must always declare keyEncoding='at' matching ddk_bridge.
    for col_name, col_plan in plan["collections"].items():
        validate_bm25_manifest(col_plan["bm25"], require_global_scope=True)
        assert col_plan["exactKey"]["format"] == EXACT_KEY_FORMAT_MAGIC
        assert col_plan["facets"]["format"] == FACET_BITMAP_FORMAT_MAGIC
        assert col_plan["facets"]["fields"], f"{col_name}: facets must be non-empty"
        assert col_plan["ddkSourceMap"]["extension"] == ddk_bridge.SEARCH_SOURCE_MAP_EXT
        assert col_plan["keyIndexesPreserved"]["secondKeysCount"] == len(key_index.SECOND_KEYS) == 30
        for src_id, ek in col_plan["exactKey"]["sources"].items():
            if len(ek["keyFields"]) > 1:
                assert ek["keyEncoding"] == "at", f"{col_name}.{src_id} composite key must use 'at'"

    # court_opinions preserves sorted SECOND_KEYS on author_id and cluster_id.
    court_preserved = {
        (entry["table"], tuple(entry["columns"]))
        for entry in plan["collections"]["court_opinions"]["keyIndexesPreserved"]["preservedSecondKeys"]
    }
    assert ("court_opinions", ("author_id",)) in court_preserved
    assert ("court_opinions", ("cluster_id",)) in court_preserved
    assert ("court_opinion_texts", ("cluster_id",)) in court_preserved


def test_encode_exact_key_rules_and_delimiter_guards() -> None:
    assert (
        encode_exact_key(
            {"document_number": "2026-0001", "publication_date": date(2026, 3, 1)},
            ("document_number", "publication_date"),
            "at",
        )
        == "2026-0001@2026-03-01"
    )
    assert encode_exact_key({"opinion_id": 42}, ("opinion_id",), "raw") == "42"
    assert encode_exact_key({"k": "a:b"}, ("k",), "hex") == b"a:b".hex()

    with pytest.raises(ValueError, match="delimiter '@'"):
        encode_exact_key(
            {"document_number": "bad@id", "publication_date": "2026-03-01"},
            ("document_number", "publication_date"),
            "at",
        )
    with pytest.raises(ValueError, match="NULL"):
        encode_exact_key({"comment_id": None}, ("comment_id",), "raw")
    with pytest.raises(ValueError, match="Composite FSEK0002"):
        encode_exact_key({"a": "1", "b": "2"}, ("a", "b"), "raw")


# --------------------------------------------------------------------------- #
# Lean 4 T4 negative control: FSBM0003 additive stats vs FSHI0001 inversion
# --------------------------------------------------------------------------- #


def test_lean4_t4_planted_cross_shard_rank_reversal_prevented_by_fsbm0003() -> None:
    # Shard A: 100 short docs (avgdl = 10), "tariff" is locally common (df = 80).
    # Doc X lives in Shard A with tf("tariff") = 1, len = 12.
    shard_a = ShardBm25Stats(shard_id="short_shard")
    doc_x = ["tariff"] + [f"s{i}" for i in range(11)]  # len = 12
    shard_a.add_document(doc_x)
    for idx in range(79):
        shard_a.add_document(["tariff"] + [f"sa{idx}_{j}" for j in range(9)])
    for idx in range(20):
        filler = [f"sf{idx}_{j}" for j in range(10)]
        if idx == 19:
            # Adjust total length to exactly 1000 so avgdl_A == 10.0 cleanly.
            filler = filler[:8]
        shard_a.add_document(filler)
    assert shard_a.doc_count == 100
    assert shard_a.total_doc_len == 1_000
    assert shard_a.avgdl == 10.0
    assert shard_a.term_df["tariff"] == 80

    # Shard B: 100 long docs (avgdl = 1000), "tariff" is locally rare (df = 1).
    # Doc Y lives in Shard B with tf("tariff") = 1, len = 50 (strictly longer than Doc X!).
    shard_b = ShardBm25Stats(shard_id="long_shard")
    doc_y = ["tariff"] + [f"l{i}" for i in range(49)]  # len = 50
    shard_b.add_document(doc_y)
    for idx in range(99):
        length = 1_009 if idx < 40 else 1_010
        shard_b.add_document([f"lf{idx}_{j}" for j in range(length)])
    assert shard_b.doc_count == 100
    assert shard_b.total_doc_len == 100_000
    assert shard_b.avgdl == 1_000.0
    assert shard_b.term_df["tariff"] == 1

    # Negative control: uncalibrated local scoring REVERSES true rank (Y > X)!
    local_x = _uncalibrated_local_bm25(1, len(doc_x), shard_a.doc_count, shard_a.term_df["tariff"], shard_a.avgdl)
    local_y = _uncalibrated_local_bm25(1, len(doc_y), shard_b.doc_count, shard_b.term_df["tariff"], shard_b.avgdl)
    assert local_y > local_x, f"Planted rank reversal failed: local_y={local_y} <= local_x={local_x}"

    # FSBM0003 additive global merge recovers true global ranking (X > Y)!
    global_ab = merge_shard_stats("legislation", [shard_a, shard_b])
    global_ba = merge_shard_stats("legislation", [shard_b, shard_a])
    assert global_ab.doc_count == 200
    assert global_ab.total_doc_len == 101_000
    assert global_ab.avgdl == 505.0
    assert global_ab.term_df["tariff"] == 81
    assert global_ab.canonical_sha256() == global_ba.canonical_sha256()

    global_x = bm25_score({"tariff": 1}, len(doc_x), ["tariff"], global_ab)
    global_y = bm25_score({"tariff": 1}, len(doc_y), ["tariff"], global_ab)
    assert global_x > global_y, f"FSBM0003 failed to prevent rank reversal: global_x={global_x} <= global_y={global_y}"


def test_fsbm0003_rejects_fshi0001_and_local_flags() -> None:
    with pytest.raises(ValueError, match="LEAN4-T4-LOCAL-BM25-FORBIDDEN"):
        validate_bm25_manifest({"format": "FSHI0001", "scope": "global_additive"})
    with pytest.raises(ValueError, match="LEAN4-T4-LOCAL-BM25-FORBIDDEN"):
        validate_bm25_manifest({"format": BM25_FORMAT_MAGIC, "scope": "shard_local"})
    with pytest.raises(ValueError, match="LEAN4-T4-LOCAL-BM25-FORBIDDEN"):
        validate_bm25_manifest({"format": BM25_FORMAT_MAGIC, "scope": "global_additive", "localAvgdl": True})
    with pytest.raises(ValueError, match="LEAN4-T4-LOCAL-BM25-FORBIDDEN"):
        ShardBm25Stats(shard_id="bad", format_magic="FSHI0001")
    with pytest.raises(ValueError, match="out of valid range"):
        ShardBm25Stats(shard_id="bad", doc_count=1, total_doc_len=2, term_df={"x": 2}).validate()


# --------------------------------------------------------------------------- #
# Streaming build_collection_pack() across all 5 core collections
# --------------------------------------------------------------------------- #


def test_build_collection_pack_multi_shard_global_stats_and_deduped_columns(tmp_path: Path) -> None:
    spec = get_core_collection_spec("federal_register_documents")
    # Title is listed once in snippetSourceFields for FR docs; confirm composite 'at' key and multi-shard merge.
    p1 = _write_parquet(
        tmp_path / "in" / "fr_1.parquet",
        pa.table(
            {
                "document_number": ["2026-0001", "2026-0002"],
                "publication_date": ["2026-01-10", "2026-01-11"],
                "title": ["Clean Air Rule", "Tariff Update"],
                "abstract": ["Limits emissions.", "Adjusts tariff schedules."],
                "action": ["Final rule", "Notice"],
                "disposition_notes": [None, None],
                "executive_order_notes": [None, None],
                "agency_names": [["EPA"], ["USTR"]],
                "type": ["Rule", "Notice"],
                "docket_ids": [["EPA-2026-0001"], []],
                "regulation_id_numbers": [["2060-AA01"], []],
                "cfr_references": [["40 CFR 50"], []],
                "html_url": ["https://example.gov/1", "https://example.gov/2"],
            }
        ),
    )
    p2 = _write_parquet(
        tmp_path / "in" / "fr_2.parquet",
        pa.table(
            {
                "document_number": ["2026-0003"],
                "publication_date": ["2026-01-12"],
                "title": ["Tariff Notice"],
                "abstract": ["Tariff hearing schedule."],
                "action": ["Notice"],
                "disposition_notes": [None],
                "executive_order_notes": [None],
                "agency_names": [["USTR"]],
                "type": ["Notice"],
                "docket_ids": [[]],
                "regulation_id_numbers": [[]],
                "cfr_references": [[]],
                "html_url": ["https://example.gov/3"],
            }
        ),
    )

    out_dir = tmp_path / "out_fr"
    result = build_collection_pack(
        spec,
        {"federal_register_documents": [p1, p2]},
        out_dir,
        release_id="rel-fr",
        batch_size=1,
    )
    assert result.global_stats.doc_count == 3
    assert result.global_stats.term_df["tariff"] == 2
    assert result.global_stats.term_df["clean"] == 1
    assert len(result.shards) == 2

    manifest = json.loads(result.manifest_path.read_text(encoding="utf-8"))
    validate_bm25_manifest(manifest["bm25"], require_global_scope=True)
    assert manifest["bm25"]["docCount"] == 3
    assert manifest["bm25"]["avgdl"] == pytest.approx(result.global_stats.avgdl)

    shard0_docs = pq.read_table(result.shards[0].docs_path).to_pylist()
    assert shard0_docs[0]["exact_key"] == "2026-0001@2026-01-10"
    assert shard0_docs[0]["key_encoding"] == "at"
    assert json.loads(shard0_docs[0]["facets_json"])["agencies"] == ["EPA"]

    # Refuse FSHI0001 build attempts fail-closed.
    with pytest.raises(ValueError, match="LEAN4-T4-LOCAL-BM25-FORBIDDEN"):
        build_collection_pack(
            spec,
            {"federal_register_documents": [p1]},
            tmp_path / "out_bad",
            bm25_format="FSHI0001",
        )


def test_build_collection_pack_remaining_four_core_collections(tmp_path: Path) -> None:
    # 1. comments_search
    c_pq = _write_parquet(
        tmp_path / "comments.parquet",
        pa.table(
            {
                "source_id": ["regulations_comments"],
                "member_key": ["EPA-1"],
                "comment_id": ["EPA-1"],
                "title": ["Comment on air rule"],
                "source_url": ["https://www.regulations.gov/comment/EPA-1"],
                "identifiers": [["EPA-1", "EPA-2026-0001"]],
                "comment_text": ["Support clean air standards."],
                "organization": ["Civic Group"],
                "agency_code": [["EPA"]],
                "docket_id": [["EPA-2026-0001"]],
                "document_type": [["Public Submission"]],
                "has_attachments": [["false"]],
                "posted_date": [date(2026, 2, 1)],
                "duplicate_comments": pa.array([1], type=pa.int32()),
            }
        ),
    )
    res_c = build_collection_pack(
        get_core_collection_spec("comments_search"),
        {"comments_search": c_pq},
        tmp_path / "out_comments",
    )
    assert res_c.global_stats.doc_count == 1

    # 2. legislation (multiple sources; verify title column listed twice in snippetSourceFields is deduped!)
    bills_pq = _write_parquet(
        tmp_path / "bills.parquet",
        pa.table(
            {
                "bill_id": ["hr1-119"],
                "title": ["Clean Water Act"],
                "short_title": ["Water Act"],
                "policy_area": ["Environment"],
                "sponsor_full_name": ["Jane Doe"],
                "latest_action_text": ["Introduced"],
                "constitutional_authority_statement_text": ["Article I"],
                "introduced_date": ["2026-01-03"],
                "congress": [119],
                "bill_type": ["hr"],
                "bill_number": [1],
                "origin_chamber": ["House"],
                "stage": ["introduced"],
            }
        ),
    )
    laws_pq = _write_parquet(
        tmp_path / "laws.parquet",
        pa.table(
            {
                "law_id": ["pl119-1"],
                "seq": [0],
                "heading": ["Short Title"],
                "section_number": ["1"],
                "body": ["This Act may be cited as the Water Act."],
            }
        ),
    )
    res_leg = build_collection_pack(
        get_core_collection_spec("legislation"),
        {"congress_bills": bills_pq, "law_sections": laws_pq},
        tmp_path / "out_leg",
    )
    assert res_leg.global_stats.doc_count == 2
    assert res_leg.global_stats.term_df["water"] == 2
    leg_keys = [row["exact_key"] for sh in res_leg.shards for row in pq.read_table(sh.docs_path).to_pylist()]
    assert leg_keys == ["hr1-119", "pl119-1@0"]

    # 3. rulemaking_dockets (confirm title not double-counted in doc_len!)
    dockets_pq = _write_parquet(
        tmp_path / "dockets.parquet",
        pa.table(
            {
                "docket_id": ["EPA-HQ-2026-0001"],
                "agency_code": ["EPA"],
                "title": ["Ozone Standard"],
                "docket_type": ["Rulemaking"],
                "modify_date": ["2026-02-02"],
                "abstract": ["Review of ozone limits."],
                "rin": ["2060-AB02"],
            }
        ),
    )
    res_d = build_collection_pack(
        get_core_collection_spec("rulemaking_dockets"),
        {"dockets": dockets_pq},
        tmp_path / "out_dockets",
    )
    d_row = pq.read_table(res_d.shards[0].docs_path).to_pylist()[0]
    expected_tokens = tokenize_text("Ozone Standard\nRulemaking\nEPA\nReview of ozone limits.")
    assert d_row["doc_len"] == len(expected_tokens)

    # 4. court_opinions
    court_pq = _write_parquet(
        tmp_path / "court.parquet",
        pa.table(
            {
                "opinion_id": ["9001"],
                "cluster_id": ["1001"],
                "opinion_type": ["lead"],
                "author_str": ["Justice Example"],
                "per_curiam": [False],
            }
        ),
    )
    res_court = build_collection_pack(
        get_core_collection_spec("court_opinions"),
        {"court_opinions": court_pq},
        tmp_path / "out_court",
    )
    assert res_court.global_stats.doc_count == 1
    assert json.loads(pq.read_table(res_court.shards[0].docs_path).to_pylist()[0]["facets_json"])["opinion_types"] == [
        "lead"
    ]


def test_build_collection_pack_rejects_duplicate_keys(tmp_path: Path) -> None:
    p = _write_parquet(
        tmp_path / "dup.parquet",
        pa.table(
            {
                "opinion_id": ["1", "1"],
                "cluster_id": ["10", "10"],
                "opinion_type": ["lead", "lead"],
                "author_str": ["A", "A"],
                "per_curiam": [False, False],
            }
        ),
    )
    with pytest.raises(ValueError, match="duplicate FSEK0002 key"):
        build_collection_pack(
            get_core_collection_spec("court_opinions"),
            {"court_opinions": p},
            tmp_path / "out_dup",
        )


# --------------------------------------------------------------------------- #
# FSGX0001 / csr-v2: fr_docket_links streaming graph builder
# --------------------------------------------------------------------------- #


def test_fr_docket_graph_csr_provenance_namespace_and_hub_guard(tmp_path: Path) -> None:
    # Include a literal document_number == docket_id to verify node namespaces prevent false self-loops!
    inp = _write_parquet(
        tmp_path / "fr_docket_links.parquet",
        pa.table(
            {
                "document_number": ["EPA-2026-0001", "2026-0002", "2026-0003", "2026-0003"],
                "publication_date": ["2026-01-01", "2026-01-02", "2026-01-03", "2026-01-03"],
                "docket_id": ["EPA-2026-0001", "EPA-2026-0001", "EPA-2026-0001", "EPA-2026-0001"],
                "link_source": ["both", "printed", "regulations_dot_gov_info", "printed"],
                "docket_source_ordinal": pa.array([0, 0, None, 1], type=pa.int64()),
            }
        ),
    )
    res = build_fr_docket_graph(inp, tmp_path / "graph", max_hub_degree=3)
    assert res.node_count == 4  # 3 fr_document nodes + 1 docket node
    assert res.edge_count == 8  # 4 forward + 4 reverse
    assert res.self_loops == 0
    assert res.duplicate_pairs == 1  # 2026-0003 -> EPA-2026-0001 appears twice (kept visible)
    assert res.bipartite_dag_verified is True
    assert res.hub_guard_exceeded_count == 1  # docket:EPA-2026-0001 has degree 4 > 3

    manifest = json.loads(res.manifest_path.read_text(encoding="utf-8"))
    assert manifest["format"] == GRAPH_FORMAT_MAGIC
    assert manifest["layout"] == GRAPH_LAYOUT_VERSION
    assert manifest["provenanceCounts"] == {"both": 1, "printed": 2, "regulations_dot_gov_info": 1}
    assert manifest["warnings"]

    edges = pq.read_table(res.edges_path).to_pylist()
    indptr = pq.read_table(res.csr_indptr_path).to_pylist()
    # CSR indptr must be contiguous [0..edge_count) and match edge slices exactly.
    cursor = 0
    for row in indptr:
        assert row["offset_start"] == cursor
        assert row["offset_end"] - row["offset_start"] == row["degree"]
        slice_edges = edges[row["offset_start"] : row["offset_end"]]
        assert all(e["src_idx"] == row["node_idx"] for e in slice_edges)
        cursor = row["offset_end"]
    assert cursor == res.edge_count

    # Strict fail_on_hub=True rejects hub overflow.
    with pytest.raises(ValueError, match="FSGX0001-HUB-GUARD"):
        build_fr_docket_graph(inp, tmp_path / "graph_strict", max_hub_degree=3, fail_on_hub=True)


def test_fr_docket_graph_cycle_guard_and_empty_input(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    empty_pq = _write_parquet(
        tmp_path / "empty.parquet",
        pa.table(
            {
                "document_number": pa.array([], type=pa.string()),
                "publication_date": pa.array([], type=pa.string()),
                "docket_id": pa.array([], type=pa.string()),
                "link_source": pa.array([], type=pa.string()),
                "docket_source_ordinal": pa.array([], type=pa.int64()),
            }
        ),
    )
    res_empty = build_fr_docket_graph(empty_pq, tmp_path / "graph_empty")
    assert res_empty.node_count == 0
    assert res_empty.edge_count == 0
    assert res_empty.bipartite_dag_verified is True

    # Planted self-loop negative control verifying FSGX0001-CYCLE-GUARD fails closed.
    monkeypatch.setattr(
        graph_spans,
        "_build_fr_docket_graph_sql",
        lambda _paths_sql, *, include_reverse: (
            "SELECT 'docket:X' AS src_id, 'docket:X' AS dst_id, 'fr_to_docket' AS direction, "
            "'references_docket' AS edge_kind, 'printed' AS link_source, "
            "CAST(0 AS BIGINT) AS docket_source_ordinal, 'X' AS document_number, "
            "'2026-01-01' AS publication_date, 'X' AS docket_id"
        ),
    )
    with pytest.raises(ValueError, match="FSGX0001-CYCLE-GUARD"):
        build_fr_docket_graph(empty_pq, tmp_path / "graph_loop")


# --------------------------------------------------------------------------- #
# FSTX0001: document_citations span sidecar builder
# --------------------------------------------------------------------------- #


def test_citation_spans_multibyte_utf8_codepoint_and_byte_alignment(tmp_path: Path) -> None:
    # Includes 2-byte (§, é), 3-byte (—), and 4-byte non-BMP (🏛) UTF-8 characters before the citation!
    doc_text = "🏛 See résumé — 42 U.S.C. § 1983 (amended)."
    needle = "42 U.S.C. § 1983"
    cp_start = doc_text.index(needle)
    cp_end = cp_start + len(needle)
    expected_byte_start = len(doc_text[:cp_start].encode("utf-8"))
    expected_byte_end = len(doc_text[:cp_end].encode("utf-8"))
    assert expected_byte_start != cp_start
    assert (expected_byte_end - expected_byte_start) != (cp_end - cp_start)

    inp = _write_parquet(
        tmp_path / "document_citations.parquet",
        pa.table(
            {
                "document_kind": ["govinfo_package"],
                "document_key": ["CRPT-119hrpt1"],
                "body_version_id": ["sha256:abc123"],
                "cite_kind": ["usc_section"],
                "target_key": ["42-usc-1983"],
                "span_start": pa.array([cp_start], type=pa.int64()),
                "span_end": pa.array([cp_end], type=pa.int64()),
                "matched_text": [needle],
                "target_table": ["uscode_edition_sections"],
                "target_resolved": [True],
                "target_rule": ["usc_section:001"],
                "stated_by_index": [False],
            }
        ),
    )

    res = build_citation_spans(
        inp,
        tmp_path / "spans_verified",
        texts_by_doc={("govinfo_package", "CRPT-119hrpt1", "sha256:abc123"): doc_text},
    )
    assert res.row_count == 1
    assert res.verified_count == 1
    assert res.length_only_count == 0
    assert res.multibyte_span_count == 1

    manifest = json.loads(res.manifest_path.read_text(encoding="utf-8"))
    assert manifest["format"] == SPAN_SIDECAR_FORMAT_MAGIC
    assert manifest["offsetUnit"] == "unicode_codepoint"
    assert manifest["byteOffsetEncoding"] == "utf-8"

    row = pq.read_table(res.spans_path).to_pylist()[0]
    assert row["doc_key_at"] == "govinfo_package@CRPT-119hrpt1@sha256:abc123"
    assert row["span_start"] == cp_start
    assert row["span_end"] == cp_end
    assert row["byte_start"] == expected_byte_start
    assert row["byte_end"] == expected_byte_end
    assert doc_text.encode("utf-8")[row["byte_start"] : row["byte_end"]].decode("utf-8") == needle
    assert row["alignment_status"] == "verified"

    # Without source text: allowed by default as explicit length_only, refused when strict.
    res_len = build_citation_spans(inp, tmp_path / "spans_len_only")
    assert res_len.length_only_count == 1
    assert pq.read_table(res_len.spans_path).to_pylist()[0]["byte_start"] is None
    with pytest.raises(ValueError, match="FSTX0001-MISSING-TEXT"):
        build_citation_spans(inp, tmp_path / "spans_strict", allow_unverified_length_only=False)


@pytest.mark.parametrize(
    ("bad_start", "bad_end", "bad_text", "match"),
    [
        (10, 27, "42 U.S.C. § 1983", "FSTX0001-OFFSET-MISMATCH"),  # off-by-1 length
        (18, 34, "42 U.S.C. § 1983", "FSTX0001-TEXT-MISMATCH"),  # byte offset mistakenly used as codepoint offset
        (100, 116, "42 U.S.C. § 1983", "FSTX0001-OFFSET-OOB"),  # out of bounds
        (15, 31, "42 U.S.C. § 1984", "FSTX0001-TEXT-MISMATCH"),  # wrong text at valid length/bounds
        (5, 5, "", "must be a non-empty string"),  # empty matched_text
    ],
)
def test_citation_spans_negative_controls(
    tmp_path: Path,
    bad_start: int,
    bad_end: int,
    bad_text: str,
    match: str,
) -> None:
    doc_text = "🏛 See résumé — 42 U.S.C. § 1983 (amended)."
    inp = _write_parquet(
        tmp_path / "bad_cite.parquet",
        pa.table(
            {
                "document_kind": ["govinfo_package"],
                "document_key": ["CRPT-1"],
                "text_sha256": ["sha256:def456"],  # also exercises legacy version column fallback
                "cite_kind": ["usc_section"],
                "target_key": ["42-usc-1983"],
                "span_start": pa.array([bad_start], type=pa.int64()),
                "span_end": pa.array([bad_end], type=pa.int64()),
                "matched_text": [bad_text],
            }
        ),
    )
    with pytest.raises(ValueError, match=match):
        build_citation_spans(
            inp,
            tmp_path / "out_bad",
            texts_by_doc={("govinfo_package", "CRPT-1", "sha256:def456"): doc_text},
        )
