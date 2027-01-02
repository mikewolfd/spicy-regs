"""Offline tests for ``comment-shard.v1`` layout, privacy gates, row-group caps, and FSBM0003 BM25 parity."""

from __future__ import annotations

import json
import math

import pyarrow.parquet as pq
import pytest

from spicy_regs.transforms.comment_shards import (
    COMMENT_SHARD_SCHEMA,
    LOW_CARD_DICT_COLUMNS,
    MAX_GLOBAL_DF_BYTES,
    NO_STATS_COLUMNS,
    SHARD_MAX_ROW_GROUP_BYTES,
    SHARD_ROW_GROUP_ROWS,
    CommentShardPrivacyError,
    assert_individual_text_redacted,
    assert_no_forbidden_columns,
    build_comment_shards,
    decode_comment_cursor,
    encode_comment_cursor,
    load_global_corpus_df,
    score_bm25_with_global_df,
)
from spicy_regs.transforms.durian_cluster import tokenize_alnum


def _make_row(idx: int, *, docket_id: str | None, agency_code: str, text: str, **overrides) -> dict:
    base = {
        "comment_id": f"{agency_code}-{idx:05d}",
        "docket_id": docket_id,
        "agency_code": agency_code,
        "comment_on_document_id": None,
        "modify_date": "2024-05-01T12:00:00Z",
        "posted_date": f"2024-05-{(idx % 28) + 1:02d}T12:00:00Z",
        "receive_date": "2024-05-01T10:00:00Z",
        "postmark_date": None,
        "withdrawn": False,
        "reason_withdrawn": None,
        "restrict_reason_type": None,
        "organization": None,
        "gov_agency": None,
        "gov_agency_type": None,
        "subtype": "Public Comment",
        "category": "Individual",
        "state_province_region": "VA",
        "title": f"Comment {idx}",
        "comment": text,
        "duplicate_comments_raw": 1,
        "attachment_count": 0,
        "attachment_pdf_count": 0,
        "attachment_indexed_count": 0,
        "attachment_unreadable_count": 0,
        "attachment_withheld_count": 0,
    }
    base.update(overrides)
    return base


def test_build_comment_shards_layout_metadata_router_and_fsbm3_parity(tmp_path) -> None:
    rows = [
        _make_row(
            1,
            docket_id="EPA-BIG",
            agency_code="EPA",
            text="<p>Clean air monitoring stations protect downwind neighborhoods. Contact me at alice@gmail.com or 202-555-0199.</p>",
            duplicate_comments_raw=10,
        ),
        _make_row(
            2,
            docket_id="EPA-BIG",
            agency_code="EPA",
            text="Emissions baseline verification rules require reliable hourly measurements across states.",
        ),
        _make_row(
            3,
            docket_id="EPA-BIG",
            agency_code="EPA",
            text="Power plant turbine retrofits reduce sulfur dioxide emissions substantially.",
        ),
        _make_row(
            4,
            docket_id="EPA-SMALL-B",
            agency_code="EPA",
            text="Rare wetland hydroperiod mitigation guidance for coastal estuary permitting.",
        ),
        _make_row(
            5,
            docket_id="EPA-SMALL-A",
            agency_code="EPA",
            text="Standard ozone calibration comment submitted by municipal lab. Reach desk@epa.gov for test logs.",
            organization="County Air Quality Lab",
            subtype="Government Local",
            gov_agency="County Lab",
        ),
        _make_row(
            6,
            docket_id="EPA_FRDOC_0001",
            agency_code="EPA",
            text="Catch-all FRDOC notice comment without specific comment_on_document_id.",
        ),
        # Statutory takedown row clears display fields.
        _make_row(
            7,
            docket_id="EPA-SMALL-A",
            agency_code="EPA",
            text="This body must be cleared on statutory takedown.",
            organization="Suppressed Entity",
            title="Suppressed Title",
            se2_statutory_takedown=True,
        ),
    ]

    result = build_comment_shards(rows, tmp_path / "shards", large_docket_threshold=3)
    assert result.row_count == 7
    assert result.represented_submissions_total == 16  # 10 + 1*6

    # Large docket gets dedicated dir; small dockets and catch-all go to _tail/.
    rel_paths = [p.relative_to(result.output_dir).as_posix() for p in result.shard_paths]
    assert any(p.startswith("agency_code=EPA/docket_id=EPA-BIG/part-") for p in rel_paths)
    assert any(p.startswith("agency_code=EPA/_tail/part-") for p in rel_paths)

    # Verify exact 43-column schema, no forbidden PII cols, page index, selective dicts/stats, RG caps.
    all_out_rows: list[dict] = []
    for shard in result.shard_paths:
        pf = pq.ParquetFile(shard)
        assert pf.schema_arrow.names == COMMENT_SHARD_SCHEMA.names
        assert len(COMMENT_SHARD_SCHEMA.names) == 43
        assert_no_forbidden_columns(pf.schema_arrow.names)
        assert pf.metadata.num_row_groups >= 1
        for rg_i in range(pf.metadata.num_row_groups):
            rg = pf.metadata.row_group(rg_i)
            assert rg.num_rows <= SHARD_ROW_GROUP_ROWS
            assert rg.total_byte_size <= SHARD_MAX_ROW_GROUP_BYTES
            for col_name in NO_STATS_COLUMNS:
                col_idx = COMMENT_SHARD_SCHEMA.get_field_index(col_name)
                stats = rg.column(col_idx).statistics
                assert stats is None or not stats.has_min_max
                assert "PLAIN" in str(rg.column(col_idx).encodings)
            for col_name in LOW_CARD_DICT_COLUMNS:
                col_idx = COMMENT_SHARD_SCHEMA.get_field_index(col_name)
                col_meta = rg.column(col_idx)
                assert col_meta.encodings is not None
        assert pf.read_row_group(0).num_rows > 0
        # Confirm Arrow offset index / page index written.
        assert pf.metadata.row_group(0).column(0).has_offset_index
        all_out_rows.extend(pf.read().to_pylist())

    by_id = {r["comment_id"]: r for r in all_out_rows}
    # Individual email/phone redacted & HTML stripped; .gov preserved on gov row.
    assert "<p>" not in by_id["EPA-00001"]["comment_text"]
    assert "alice@gmail.com" not in by_id["EPA-00001"]["comment_text"]
    assert "202-555-0199" not in by_id["EPA-00001"]["comment_text"]
    assert "desk@epa.gov" in by_id["EPA-00005"]["comment_text"]
    assert by_id["EPA-00006"]["is_catchall_frdoc_docket"] is True
    assert by_id["EPA-00007"]["comment_text"] is None
    assert by_id["EPA-00007"]["organization"] is None
    assert by_id["EPA-00007"]["title"] is None
    assert by_id["EPA-00007"]["comment_text_chars"] == 0

    # Tail shard sorted (docket_id ASC, posted_date DESC, comment_id DESC).
    # Read with ParquetFile (not Hive auto-discovery) because physical agency_code is stored inside the shard.
    tail_path = next(p for p in result.shard_paths if "/_tail/" in p.as_posix())
    tail_dockets = pq.ParquetFile(tail_path).read()["docket_id"].to_pylist()
    assert tail_dockets == sorted(tail_dockets)

    # Router and summary carry verified shard_byte_size > 0.
    router = pq.read_table(result.router_path).to_pylist()
    assert all(r["byte_size"] > 0 for r in router)
    summary = pq.read_table(result.docket_summary_path).to_pylist()
    assert all(s["shard_byte_size"] > 0 for s in summary)

    # Manifest headers and single-thread metadata.
    manifest = json.loads(result.manifest_path.read_text(encoding="utf-8"))
    assert manifest["duckdb_threads"] == 1
    assert manifest["cache_control_manifest"] == "public, no-cache, must-revalidate"
    assert manifest["cache_control_shards"] == "public, max-age=31536000, immutable"

    # Detached FSBM0003 exact BM25 IDF parity against monolithic corpus (excluding statutory takedowns)!
    assert result.global_df_path.stat().st_size <= MAX_GLOBAL_DF_BYTES
    global_df = load_global_corpus_df(result.global_df_path)
    query = ["hydroperiod", "estuary", "ozone"]
    docs = [r["comment_text"] or "" for r in all_out_rows if not r["se2_statutory_takedown"]]
    mono_n = len(docs)
    mono_avgdl = sum(len(tokenize_alnum(d)) for d in docs) / mono_n
    mono_df = {t: sum(1 for d in docs if t in set(tokenize_alnum(d))) for t in query}
    assert global_df.n_docs == 6
    assert global_df.n_docs == mono_n
    assert math.isclose(global_df.avgdl, mono_avgdl, rel_tol=1e-12)
    for t in query:
        assert global_df.df.get(t, 0) == mono_df[t]
    target_doc = by_id["EPA-00004"]["comment_text"]
    actual_score = score_bm25_with_global_df(target_doc, query, global_df)
    toks = tokenize_alnum(target_doc)
    expected_score = sum(
        math.log(1.0 + (mono_n - mono_df[t] + 0.5) / (mono_df[t] + 0.5))
        * (toks.count(t) * 2.2)
        / (toks.count(t) + 1.2 * (0.25 + 0.75 * len(toks) / mono_avgdl))
        for t in query
        if toks.count(t) > 0
    )
    assert math.isclose(actual_score, expected_score, rel_tol=1e-12)


@pytest.mark.parametrize(
    "bad_col",
    [
        "first_name",
        "last_name",
        "street_line1",
        "address_home",
        "home_address",
        "city",
        "mailing_city",
        "zip",
        "email_addr",
        "submitter_email",
        "phone_num",
        "home_phone",
        "telephone",
        "ssn_last4",
        "submitter_rep",
        "pdf_extraction_results_json",
    ],
)
def test_forbidden_pii_columns_fail_closed(tmp_path, bad_col: str) -> None:
    with pytest.raises(CommentShardPrivacyError, match="forbidden PII column"):
        assert_no_forbidden_columns(["comment_id", bad_col])
    row = _make_row(1, docket_id="D-1", agency_code="EPA", text="Clean comment body text.")
    row[bad_col] = "secret"
    with pytest.raises(CommentShardPrivacyError, match="forbidden PII column"):
        build_comment_shards([row], tmp_path / bad_col)


def test_individual_redaction_verifier_and_cursor_roundtrip() -> None:
    with pytest.raises(CommentShardPrivacyError, match="personal email"):
        assert_individual_text_redacted("Email bob@private-org.com directly.", comment_id="C-1")
    with pytest.raises(CommentShardPrivacyError, match="phone number"):
        assert_individual_text_redacted("Call 703-555-0123 anytime.", comment_id="C-2")
    # Government .gov emails remain permitted.
    assert_individual_text_redacted("Send comments to docket@epa.gov.", comment_id="C-3")

    token = encode_comment_cursor("represented", 500, "EPA-00001")
    assert decode_comment_cursor(token) == ("represented", 500, "EPA-00001")


def test_indivisible_gt_16mib_single_row_emits_dedicated_row_group(tmp_path) -> None:
    """A single comment exceeding 16 MiB stays intact as a dedicated 1-row RG (never silently dropped)."""
    big_text = "A" * (SHARD_MAX_ROW_GROUP_BYTES + 1024)
    rows = [
        _make_row(1, docket_id="BIG-ROW", agency_code="FWS", text=big_text),
        _make_row(2, docket_id="BIG-ROW", agency_code="FWS", text="Normal small comment body exceeding forty characters cleanly."),
    ]
    result = build_comment_shards(rows, tmp_path / "big_row", large_docket_threshold=2)
    assert result.row_count == 2
    pf = pq.ParquetFile(result.shard_paths[0])
    assert pf.metadata.num_row_groups == 2
    rg_sizes = [pf.metadata.row_group(i).num_rows for i in range(pf.metadata.num_row_groups)]
    assert rg_sizes == [1, 1]
    assert pf.read().num_rows == 2


def test_pii_gate_checks_all_rows_and_path_traversal_and_null_dockets(tmp_path) -> None:
    # Row 1 is clean, row 2 carries forbidden PII -> MUST fail closed!
    clean = _make_row(1, docket_id="D-1", agency_code="EPA", text="Clean comment body text.")
    dirty = _make_row(2, docket_id="D-1", agency_code="EPA", text="Second row body.", first_name="Jane")
    with pytest.raises(CommentShardPrivacyError, match="first_name"):
        build_comment_shards([clean, dirty], tmp_path / "row2_pii")

    # Path traversal in docket_id or agency_code -> MUST fail closed without escaping output_dir.
    bad_docket = _make_row(1, docket_id="../../escape", agency_code="EPA", text="Traversal attempt body text.")
    with pytest.raises(ValueError, match="unsafe docket_id"):
        build_comment_shards([bad_docket], tmp_path / "trav_d", large_docket_threshold=1)
    bad_agency = _make_row(1, docket_id="D-1", agency_code="../EPA", text="Traversal attempt body text.")
    with pytest.raises(ValueError, match="unsafe agency_code"):
        build_comment_shards([bad_agency], tmp_path / "trav_a", large_docket_threshold=1)

    # Personal email in individual title is redacted cleanly before emission.
    titled = _make_row(
        1, docket_id="D-TITLE", agency_code="EPA", title="Call me 703-555-0199 or bob@example.org", text="Body text here."
    )
    titled_res = build_comment_shards([titled], tmp_path / "titled")
    emitted_title = pq.ParquetFile(titled_res.shard_paths[0]).read()["title"].to_pylist()[0]
    assert "bob@example.org" not in emitted_title
    assert "703-555-0199" not in emitted_title

    # Multi-agency docket_id=None rows stay strictly separated across router & summary!
    null_epa = _make_row(1, docket_id=None, agency_code="EPA", text="EPA null docket body text exceeding forty chars.")
    null_cms = _make_row(2, docket_id=None, agency_code="CMS", text="CMS null docket body text exceeding forty chars.")
    null_res = build_comment_shards([null_epa, null_cms], tmp_path / "null_multi")
    router = pq.read_table(null_res.router_path).to_pylist()
    summary = pq.read_table(null_res.docket_summary_path).to_pylist()
    assert {(r["agency_code"], r["docket_id"]) for r in router} == {("CMS", None), ("EPA", None)}
    assert {(s["agency_code"], s["docket_id"]) for s in summary} == {("CMS", None), ("EPA", None)}
    assert all(s["shard_byte_size"] > 0 for s in summary)


