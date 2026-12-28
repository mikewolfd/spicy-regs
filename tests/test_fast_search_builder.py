"""Tests and planted negative controls for ``spicy_regs.search_pack`` (Wave 1F / ``ss-j8b1`` Part A)."""

from __future__ import annotations

import json
import math
from datetime import date
from pathlib import Path
from types import MappingProxyType

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs import ddk_bridge, key_index
from spicy_regs.search_pack import (
    BM25_FORMAT_MAGIC,
    CITATION_SPANS_STAGING_SCHEMA,
    CORE_COLLECTION_NAMES,
    DEFAULT_TOKENIZER,
    EXACT_KEY_FORMAT_MAGIC,
    FACET_BITMAP_FORMAT_MAGIC,
    GRAPH_FORMAT_MAGIC,
    GRAPH_LAYOUT_VERSION,
    GRAPH_STAGING_SCHEMA,
    SPAN_SIDECAR_FORMAT_MAGIC,
    GlobalBm25Stats,
    ShardBm25Stats,
    bm25_idf,
    bm25_score,
    build_citation_spans,
    build_collection_pack,
    build_core_collection_specs,
    build_core_pack_plan,
    build_fr_docket_graph,
    encode_exact_key,
    encode_exact_key_with_mode,
    get_core_collection_spec,
    graph_spans,
    merge_shard_stats,
    tokenize_text,
    validate_bm25_manifest,
)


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
# P0-3 / Specs & parity with ddk_bridge and key_index
# --------------------------------------------------------------------------- #


def test_core_pack_plan_covers_five_collections_and_preserves_key_index() -> None:
    plan = build_core_pack_plan(release_id="rel-test-1")
    assert tuple(plan["collections"].keys()) == CORE_COLLECTION_NAMES
    assert plan["defaultTokenizer"] == DEFAULT_TOKENIZER == "plain"
    assert "FSHI0001" in plan["forbiddenBm25Formats"]
    assert plan["exactKeyFormat"] == EXACT_KEY_FORMAT_MAGIC
    assert plan["facetFormat"] == FACET_BITMAP_FORMAT_MAGIC

    specs = build_core_collection_specs()
    assert len(specs["comments_search"].sources) == 1
    assert len(specs["federal_register_documents"].sources) == 1
    assert len(specs["legislation"].sources) == 7
    assert len(specs["rulemaking_dockets"].sources) == 6
    assert len(specs["court_opinions"].sources) == 1

    forbidden_facet_or_date_cols = {
        "cluster_id",
        "law_id",
        "proceeding_id",
        "edition_id",
        "body_text",
        "abstract",
        "summary_html",
    }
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
        # Verify zero FK/prose provenance columns leak into physical facets or dates.
        for src in specs[col_name].sources:
            assert src.date_column not in forbidden_facet_or_date_cols
            for cols in src.facet_column_map.values():
                for c in cols:
                    assert c not in (forbidden_facet_or_date_cols - {"edition_id"})

    # P0-3: federal_register_documents preserves ("federal_register", ("rin",)).
    fr_preserved = {
        (entry["table"], tuple(entry["columns"]))
        for entry in plan["collections"]["federal_register_documents"]["keyIndexesPreserved"]["preservedSecondKeys"]
    }
    assert ("federal_register", ("rin",)) in fr_preserved

    # court_opinions preserves sorted SECOND_KEYS on author_id and cluster_id.
    court_preserved = {
        (entry["table"], tuple(entry["columns"]))
        for entry in plan["collections"]["court_opinions"]["keyIndexesPreserved"]["preservedSecondKeys"]
    }
    assert ("court_opinions", ("author_id",)) in court_preserved
    assert ("court_opinions", ("cluster_id",)) in court_preserved
    assert ("court_opinion_texts", ("cluster_id",)) in court_preserved


def test_encode_exact_key_nullable_free_text_and_delimiter_guards() -> None:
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

    # P0-4: OIRA nullable composite key parts encode as "" under 'at' (matching ddk.serenedb_policy).
    oira_spec = next(s for s in get_core_collection_spec("rulemaking_dockets").sources if s.source_id == "oira_reviews")
    plain_key, plain_enc = encode_exact_key_with_mode(
        {
            "rin": "2060-AA01",
            "agency_code": "EPA",
            "stage": "Final Rule",
            "received_date": "2026-01-01",
            "concluded_date": None,  # pending review
            "title": "Clean Air Rule",
            "source_sha256": "abc",
        },
        oira_spec.key_fields,
        oira_spec.key_encoding,
        nullable_key_fields=oira_spec.nullable_key_fields,
        allow_at_in_free_text_keys=oira_spec.allow_at_in_free_text_keys,
    )
    assert plain_enc == "at"
    assert plain_key == "2060-AA01@EPA@Final Rule@2026-01-01@@Clean Air Rule@abc"

    # Free-text '@' and '%' in oira_reviews.title stay as they are: DDK's decoder knows no escape.
    free_key, free_enc = encode_exact_key_with_mode(
        {
            "rin": "2060-AA01",
            "agency_code": "EPA",
            "stage": "Final Rule",
            "received_date": "2026-01-01",
            "concluded_date": None,
            "title": "100% Rule @ EPA",
            "source_sha256": "abc",
        },
        oira_spec.key_fields,
        oira_spec.key_encoding,
        nullable_key_fields=oira_spec.nullable_key_fields,
        allow_at_in_free_text_keys=oira_spec.allow_at_in_free_text_keys,
    )
    assert free_enc == "at"
    assert free_key == "2060-AA01@EPA@Final Rule@2026-01-01@@100% Rule @ EPA@abc"

    # Non-exempt strict key fields still fail closed on '@', NULL, and invalid encoding.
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
# P0-5 + P1-8: Lean 4 T4, CorpusStats wire keys, plain tokenizer, immutability
# --------------------------------------------------------------------------- #


def test_tokenizer_defaults_to_plain_without_silent_nfkd_drift() -> None:
    assert tokenize_text("Café & Résumé") == ["café", "résumé"]
    assert tokenize_text("Café & Résumé", tokenizer="nfkd") == ["cafe", "resume"]
    with pytest.raises(ValueError, match="Unsupported tokenizer"):
        tokenize_text("x", tokenizer="bogus")


def test_lean4_t4_planted_cross_shard_rank_reversal_prevented_by_fsbm0003() -> None:
    shard_a = ShardBm25Stats(shard_id="short_shard")
    doc_x = ["tariff"] + [f"s{i}" for i in range(11)]  # len = 12
    shard_a.add_document(doc_x)
    for idx in range(79):
        shard_a.add_document(["tariff"] + [f"sa{idx}_{j}" for j in range(9)])
    for idx in range(20):
        filler = [f"sf{idx}_{j}" for j in range(10)]
        if idx == 19:
            filler = filler[:8]
        shard_a.add_document(filler)
    assert shard_a.num_docs == 100
    assert shard_a.total_doc_len == 1_000
    assert shard_a.avgdl == 10.0
    assert shard_a.term_df["tariff"] == 80

    shard_b = ShardBm25Stats(shard_id="long_shard")
    doc_y = ["tariff"] + [f"l{i}" for i in range(49)]  # len = 50
    shard_b.add_document(doc_y)
    for idx in range(99):
        length = 1_009 if idx < 40 else 1_010
        shard_b.add_document([f"lf{idx}_{j}" for j in range(length)])
    assert shard_b.num_docs == 100
    assert shard_b.total_doc_len == 100_000
    assert shard_b.avgdl == 1_000.0
    assert shard_b.term_df["tariff"] == 1

    # Negative control: uncalibrated local scoring REVERSES true rank (Y > X).
    local_x = _uncalibrated_local_bm25(1, len(doc_x), shard_a.num_docs, shard_a.term_df["tariff"], shard_a.avgdl)
    local_y = _uncalibrated_local_bm25(1, len(doc_y), shard_b.num_docs, shard_b.term_df["tariff"], shard_b.avgdl)
    assert local_y > local_x

    # FSBM0003 additive global merge recovers true global ranking (X > Y).
    global_ab = merge_shard_stats("legislation", [shard_a, shard_b])
    global_ba = merge_shard_stats("legislation", [shard_b, shard_a])
    assert isinstance(global_ab.term_df, MappingProxyType)
    with pytest.raises(TypeError):
        global_ab.term_df["tariff"] = 999  # type: ignore[index]

    assert global_ab.num_docs == 200
    assert global_ab.total_doc_len == 101_000
    assert global_ab.avgdl == 505.0
    assert global_ab.df["tariff"] == 81
    assert global_ab.canonical_sha256() == global_ba.canonical_sha256()

    # Wire format aligns with fast_search.bm25_wire.CorpusStats.
    wire = global_ab.to_dict()
    assert {"num_docs", "avgdl", "df", "total_doc_len"} <= set(wire)
    roundtrip = GlobalBm25Stats.from_dict(wire)
    assert roundtrip.canonical_sha256() == global_ab.canonical_sha256()

    global_x = bm25_score({"tariff": 1}, len(doc_x), ["tariff"], global_ab)
    global_y = bm25_score({"tariff": 1}, len(doc_y), ["tariff"], global_ab)
    assert global_x > global_y


def test_fsbm0003_validation_and_p1_8_invariants() -> None:
    with pytest.raises(ValueError, match="LEAN4-T4-LOCAL-BM25-FORBIDDEN"):
        validate_bm25_manifest({"format": "FSHI0001", "scope": "global_additive"})
    with pytest.raises(ValueError, match="LEAN4-T4-LOCAL-BM25-FORBIDDEN"):
        validate_bm25_manifest({"format": BM25_FORMAT_MAGIC, "scope": "shard_local"})
    with pytest.raises(ValueError, match="LEAN4-T4-LOCAL-BM25-FORBIDDEN"):
        validate_bm25_manifest({"format": BM25_FORMAT_MAGIC, "scope": "global_additive", "localAvgdl": True})
    # FSBM0002 scores with an archive's own statistics, which are the collection's only where it is alone.
    validate_bm25_manifest({"format": "FSBM0002", "scope": "global_additive", "singleArchive": True})
    for split in ({"singleArchive": False}, {}):
        with pytest.raises(ValueError, match="LEAN4-T4-LOCAL-BM25-FORBIDDEN"):
            validate_bm25_manifest({"format": "FSBM0002", "scope": "global_additive", **split})
    # To Python 1 and 1.0 equal True, but a manifest that vouches for an archive says so in as many words.
    for flag in (1, 1.0, 0, "true", None):
        for bm25_format in ("FSBM0002", BM25_FORMAT_MAGIC):
            with pytest.raises(ValueError, match="singleArchive as true or false"):
                validate_bm25_manifest({"format": bm25_format, "scope": "global_additive", "singleArchive": flag})
    with pytest.raises(ValueError, match="LEAN4-T4-LOCAL-BM25-FORBIDDEN"):
        ShardBm25Stats(shard_id="bad", format_magic="FSHI0001")
    with pytest.raises(ValueError, match="out of valid range"):
        ShardBm25Stats(shard_id="bad", doc_count=1, total_doc_len=2, term_df={"x": 2}).validate()
    with pytest.raises(ValueError, match="exceeds doc_count"):
        bm25_idf(10, 11)

    base = GlobalBm25Stats("c", 2, 10, {"a": 1}, ("s0",)).to_dict()
    bad_avgdl = {**base, "avgdl": 9.9}
    with pytest.raises(ValueError, match="avgdl"):
        GlobalBm25Stats.from_dict(bad_avgdl)
    bad_nan = {**base, "avgdl": float("nan")}
    with pytest.raises(ValueError, match="avgdl"):
        GlobalBm25Stats.from_dict(bad_nan)
    bad_ut = {**base, "uniqueTerms": 5}
    with pytest.raises(ValueError, match="uniqueTerms"):
        GlobalBm25Stats.from_dict(bad_ut)


# --------------------------------------------------------------------------- #
# P0-1, P0-3, P0-4, P0-5: Streaming build_collection_pack()
# --------------------------------------------------------------------------- #


def test_build_collection_pack_multi_shard_and_cross_file_duplicate_check(tmp_path: Path) -> None:
    spec = get_core_collection_spec("federal_register_documents")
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
                "subtype": [None, None],
                "docket_ids": [["EPA-2026-0001"], []],
                "regulation_id_numbers": [["2060-AA01"], []],
                "cfr_references": [["40 CFR 50"], []],
                "topics": [["Air"], ["Trade"]],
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
                "subtype": [None],
                "docket_ids": [[]],
                "regulation_id_numbers": [[]],
                "cfr_references": [[]],
                "topics": [["Trade"]],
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
    assert result.global_stats.num_docs == 3
    assert result.global_stats.df["tariff"] == 2
    assert result.duplicate_keys_by_source == {"federal_register_documents": 0}

    ds = json.loads(result.dataset_manifest_path.read_text(encoding="utf-8"))
    assert ds["fields"]["key"] == "member_key"
    assert ds["fields"]["text"] == ["text"]
    assert ds["fields"]["date_default"] == "date_value"
    assert "agencies" in ds["fields"]["filter_fields"]
    assert "abstract" not in ds["fields"]["filter_fields"]

    shard0 = pq.read_table(result.shards[0].docs_path).to_pylist()
    assert shard0[0]["member_key"] == "2026-0001@2026-01-10"
    assert shard0[0]["agencies"] == ["EPA"]
    assert "Clean Air Rule" in shard0[0]["text"]

    # P0-1: disk-spilled DuckDB duplicate check catches CROSS-FILE duplicates too.
    p_dup = _write_parquet(
        tmp_path / "in" / "fr_dup.parquet",
        pa.table(
            {
                "document_number": ["2026-0001"],
                "publication_date": ["2026-01-10"],
                "title": ["Duplicate"],
                "abstract": ["Dup."],
                "action": ["Notice"],
                "disposition_notes": [None],
                "executive_order_notes": [None],
                "agency_names": [["EPA"]],
                "type": ["Notice"],
                "subtype": [None],
                "docket_ids": [[]],
                "regulation_id_numbers": [[]],
                "cfr_references": [[]],
                "topics": [[]],
                "html_url": ["https://example.gov/dup"],
            }
        ),
    )
    with pytest.raises(ValueError, match="Duplicate FSEK0002 key"):
        build_collection_pack(
            spec,
            {"federal_register_documents": [p1, p_dup]},
            tmp_path / "out_fr_dup",
        )


def test_court_opinions_joins_texts_and_clusters_and_cleans_html(tmp_path: Path) -> None:
    opinions_pq = _write_parquet(
        tmp_path / "court_opinions.parquet",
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
    texts_pq = _write_parquet(
        tmp_path / "court_opinion_texts.parquet",
        pa.table(
            {
                "opinion_id": ["9001"],
                "cluster_id": ["1001"],
                "markdown": ["# Opinion Body\n\nHolding on administrative deference."],
            }
        ),
    )
    clusters_pq = _write_parquet(
        tmp_path / "court_opinion_clusters.parquet",
        pa.table(
            {
                "cluster_id": ["1001"],
                "case_name": ["Example v. Agency"],
                "case_name_full": ["Example Corp. v. Federal Agency"],
                "court_id": ["scotus"],
                "court_jurisdiction": ["F"],
                "date_filed": ["2026-03-15"],
                "precedential_status": ["Published"],
                "cl_docket_id": ["25-100"],
                "syllabus": ["<p>Key holding on deference.</p>"],
                "headnotes": [None],
                "summary": [None],
                "headmatter": [None],
                "absolute_url": ["/opinion/1001/example-v-agency/"],
            }
        ),
    )

    res = build_collection_pack(
        get_core_collection_spec("court_opinions"),
        {"court_opinions": opinions_pq},
        tmp_path / "out_court",
        companion_tables={
            "court_opinion_texts": texts_pq,
            "court_opinion_clusters": clusters_pq,
        },
        shard_count=1,
    )
    row = pq.read_table(res.shards[0].docs_path).to_pylist()[0]
    assert row["title"] == "Example v. Agency"
    assert row["date_value"] == "2026-03-15"
    assert row["court_id"] == ["scotus"]
    assert row["opinion_type"] == ["lead"]
    assert row["precedential_status"] == ["Published"]
    assert "Holding on administrative deference." in row["text"]
    assert "<p>" not in row["text"]


def test_comments_canonical_source_id_bill_html_cleanup_and_oira_duplicates(tmp_path: Path) -> None:
    # P0-5: comments_search emits canonical source_id='regulations_comments'.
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
        shard_count=1,
    )
    c_row = pq.read_table(res_c.shards[0].docs_path).to_pylist()[0]
    assert c_row["source_id"] == "regulations_comments"
    c_ds = json.loads(res_c.dataset_manifest_path.read_text(encoding="utf-8"))
    assert c_ds["default_source_id"] == "regulations_comments"

    # P0-3: legislation cleans bill_publisher_summaries.summary_html.
    bs_pq = _write_parquet(
        tmp_path / "bill_summaries.parquet",
        pa.table(
            {
                "bill_id": ["hr1-119"],
                "summary_version_code": ["00"],
                "action_date": ["2026-01-03"],
                "update_date": ["2026-01-04"],
                "action_desc": ["Introduced in House"],
                "summary_html": ["<p>Amends the <b>Clean Water Act</b>.</p>"],
            }
        ),
    )
    res_leg = build_collection_pack(
        get_core_collection_spec("legislation"),
        {"bill_publisher_summaries": bs_pq},
        tmp_path / "out_leg",
    )
    leg_row = pq.read_table(res_leg.shards[0].docs_path).to_pylist()[0]
    assert "<p>" not in leg_row["text"]
    assert "Clean Water Act" in leg_row["text"]

    # P0-4: oira_meetings allows repeated keys, whose rows make one document, nullable fields, and free-text '@'.
    meetings_pq = _write_parquet(
        tmp_path / "oira_meetings.parquet",
        pa.table(
            {
                "meeting_id": ["m1", "m2"],
                "rin": ["2060-AA01", "2060-AA01"],
                "agency_code": ["EPA", "EPA"],
                "agency_name": ["EPA", "EPA"],
                "title": ["Air Rule", "Air Rule"],
                "rule_stage": ["Final Rule", "Final Rule"],
                "meeting_date": ["2026-02-01", "2026-02-01"],
                "meeting_status": ["Completed", "Completed"],
                "requestor_organization": ["Org @ DC", "Org @ DC"],
                "requestor_name": [None, None],
                "summary": ["Discussion.", "Discussion."],
                "url": ["https://reginfo.gov/m1", "https://reginfo.gov/m2"],
            }
        ),
    )
    res_m = build_collection_pack(
        get_core_collection_spec("rulemaking_dockets"),
        {"oira_meetings": meetings_pq},
        tmp_path / "out_oira",
    )
    assert res_m.duplicate_keys_by_source["oira_meetings"] == 1
    [meeting] = pq.read_table(res_m.shards[0].docs_path).to_pylist()
    assert meeting["identifiers"] == ["2060-AA01", "m1", "m2"]
    # Two columns of this key are free text, so an '@' in one of them could be read as either's.
    assert meeting["key_encoding"] == "json"
    assert meeting["member_key"] == r"""["2060-AA01","2026-02-01","Org \u0040 DC",""]"""


# --------------------------------------------------------------------------- #
# P0-5 + P1-7: fr_docket_links graph staging (targeting FSGX0001 / csr-v2)
# --------------------------------------------------------------------------- #


def test_fr_docket_graph_staging_dag_flags_and_hub_guard(tmp_path: Path) -> None:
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
    # include_reverse=True -> bipartite verified, forward DAG verified, emitted graph NOT a DAG (2-cycles!).
    res_bi = build_fr_docket_graph(inp, tmp_path / "graph_bi", include_reverse=True, max_hub_degree=3)
    assert res_bi.bipartite_verified is True
    assert res_bi.forward_subgraph_dag_verified is True
    assert res_bi.emitted_graph_dag_verified is False
    assert res_bi.hub_guard_exceeded_count == 1
    manifest_bi = json.loads(res_bi.manifest_path.read_text(encoding="utf-8"))
    assert manifest_bi["format"] == GRAPH_STAGING_SCHEMA
    assert manifest_bi["targetFormat"] == GRAPH_FORMAT_MAGIC
    assert manifest_bi["targetLayout"] == GRAPH_LAYOUT_VERSION
    assert manifest_bi["audienceScope"] == "public"
    assert manifest_bi["cycleGuard"]["emittedGraphDagVerified"] is False

    # include_reverse=False -> emitted graph IS a DAG.
    res_fwd = build_fr_docket_graph(inp, tmp_path / "graph_fwd", include_reverse=False)
    assert res_fwd.emitted_graph_dag_verified is True

    edges = pq.read_table(res_bi.edges_path).to_pylist()
    indptr = pq.read_table(res_bi.csr_indptr_path).to_pylist()
    cursor = 0
    for row in indptr:
        assert row["offset_start"] == cursor
        assert row["offset_end"] - row["offset_start"] == row["degree"]
        assert all(e["src_idx"] == row["node_idx"] for e in edges[row["offset_start"] : row["offset_end"]])
        cursor = row["offset_end"]
    assert cursor == res_bi.edge_count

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
    res_empty = build_fr_docket_graph(empty_pq, tmp_path / "graph_empty", include_reverse=False)
    assert res_empty.node_count == 0
    assert res_empty.edge_count == 0
    assert res_empty.emitted_graph_dag_verified is True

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
# P0-2, P0-5, P1-6: document_citations VARCHAR schema & single-pass byte cursor
# --------------------------------------------------------------------------- #


def test_citation_spans_varchar_schema_and_single_pass_incremental_offsets(tmp_path: Path) -> None:
    doc_text = "🏛 See résumé — 42 U.S.C. § 1983 and 5 U.S.C. § 552 (amended)."
    n1 = "42 U.S.C. § 1983"
    n2 = "42 U.S.C. §"  # overlapping prefix span starting at same span_start!
    n3 = "5 U.S.C. § 552"
    s1, s2, s3 = doc_text.index(n1), doc_text.index(n2), doc_text.index(n3)

    # Mirror published all-VARCHAR document_citations.parquet schema (table_merge.py:529)!
    inp = _write_parquet(
        tmp_path / "document_citations_varchar.parquet",
        pa.table(
            {
                "document_kind": ["govinfo_package", "govinfo_package", "govinfo_package"],
                "document_key": ["CRPT-119hrpt1", "CRPT-119hrpt1", "CRPT-119hrpt1"],
                "body_version_id": ["sha256:abc123", "sha256:abc123", "sha256:abc123"],
                "cite_kind": ["usc_section", "usc_section", "usc_section"],
                "target_key": ["5-usc-552", "42-usc-1983", "42-usc-prefix"],
                "span_start": [str(s3), str(s1), str(s2)],  # intentionally unsorted input!
                "span_end": [str(s3 + len(n3)), str(s1 + len(n1)), str(s2 + len(n2))],
                "matched_text": [n3, n1, n2],
                "target_table": ["uscode_edition_sections"] * 3,
                "target_resolved": ["false", "true", None],  # bool("false") trap!
                "target_rule": ["usc_section:001"] * 3,
                "stated_by_index": ["true", "false", None],
            }
        ),
    )

    # Confirm text_lookup is invoked EXACTLY ONCE per document (P1-6 O(L + sum|span_i|)).
    calls: list[tuple[str, str, str]] = []

    def lookup(kind: str, key: str, ver: str) -> str | None:
        calls.append((kind, key, ver))
        return doc_text if (kind, key, ver) == ("govinfo_package", "CRPT-119hrpt1", "sha256:abc123") else None

    res = build_citation_spans(inp, tmp_path / "spans_verified", text_lookup=lookup)
    assert calls == [("govinfo_package", "CRPT-119hrpt1", "sha256:abc123")]
    assert res.row_count == 3
    assert res.verified_count == 3
    assert res.multibyte_span_count == 3

    manifest = json.loads(res.manifest_path.read_text(encoding="utf-8"))
    assert manifest["format"] == CITATION_SPANS_STAGING_SCHEMA
    assert manifest["targetFormat"] == SPAN_SIDECAR_FORMAT_MAGIC
    assert manifest["audienceScope"] == "public"

    rows = pq.read_table(res.spans_path).to_pylist()
    raw_bytes = doc_text.encode("utf-8")
    for r in rows:
        assert raw_bytes[r["byte_start"] : r["byte_end"]].decode("utf-8") == r["matched_text"]
        assert r["byte_start"] != r["span_start"]
    by_target = {r["target_key"]: r for r in rows}
    assert by_target["5-usc-552"]["target_resolved"] is False
    assert by_target["5-usc-552"]["stated_by_index"] is True
    assert by_target["42-usc-1983"]["target_resolved"] is True
    assert by_target["42-usc-1983"]["stated_by_index"] is False
    assert by_target["42-usc-prefix"]["target_resolved"] is None

    # Length-only fallback when text absent.
    res_len = build_citation_spans(inp, tmp_path / "spans_len_only")
    assert res_len.length_only_count == 3
    with pytest.raises(ValueError, match="FSTX0001-MISSING-TEXT"):
        build_citation_spans(inp, tmp_path / "spans_strict", allow_unverified_length_only=False)


@pytest.mark.parametrize(
    ("bad_start", "bad_end", "bad_text", "bad_resolved", "match"),
    [
        ("10", "27", "42 U.S.C. § 1983", "true", "FSTX0001-OFFSET-MISMATCH"),
        ("18", "34", "42 U.S.C. § 1983", "true", "FSTX0001-TEXT-MISMATCH"),
        ("100", "116", "42 U.S.C. § 1983", "true", "FSTX0001-OFFSET-OOB"),
        ("15", "31", "42 U.S.C. § 1984", "true", "FSTX0001-TEXT-MISMATCH"),
        ("1.5", "17.5", "42 U.S.C. § 1983", "true", "integer or ASCII decimal"),
        ("15", "31", "42 U.S.C. § 1983", "yes", "bool, 'true', 'false'"),
        ("15", "31", "42 U.S.C. § 1983", "TRUE", "bool, 'true', 'false'"),
        ("5", "5", "", "false", "must be a non-empty string"),
    ],
)
def test_citation_spans_negative_controls(
    tmp_path: Path,
    bad_start: str,
    bad_end: str,
    bad_text: str,
    bad_resolved: str,
    match: str,
) -> None:
    doc_text = "🏛 See résumé — 42 U.S.C. § 1983 (amended)."
    inp = _write_parquet(
        tmp_path / "bad_cite.parquet",
        pa.table(
            {
                "document_kind": ["govinfo_package"],
                "document_key": ["CRPT-1"],
                "text_sha256": ["sha256:def456"],
                "cite_kind": ["usc_section"],
                "target_key": ["42-usc-1983"],
                "span_start": [bad_start],
                "span_end": [bad_end],
                "matched_text": [bad_text],
                "target_resolved": [bad_resolved],
            }
        ),
    )
    with pytest.raises(ValueError, match=match):
        build_citation_spans(
            inp,
            tmp_path / "out_bad",
            texts_by_doc={("govinfo_package", "CRPT-1", "sha256:def456"): doc_text},
        )
