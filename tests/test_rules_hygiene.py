"""Offline tests for Wave-2 rules hygiene helpers, UA/FR wiring, and comment_attachments manifest registration."""

from __future__ import annotations

import json
from datetime import date

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs.comment_attachment_release import (
    ATTACHMENT_PREFIX,
    build_comment_attachment_manifest_entries,
    register_comment_attachments_in_release_manifest,
)
from spicy_regs.transforms.build_fr_docket_links import (
    build_fr_docket_links_hygiene_report,
    classify_fr_docket_link,
    partition_catchall_frdoc_links,
)
from spicy_regs.transforms.build_unified_agenda import _shape
from spicy_regs.transforms.rules_hygiene import (
    clean_cfr_references,
    clean_cfr_references_json,
    detect_fr_document_collisions,
    is_catchall_frdoc_docket,
    is_sentinel_close_date,
    normalize_attachment_size,
    normalize_fr_document_key,
)


def test_is_catchall_frdoc_docket_respects_document_link() -> None:
    assert is_catchall_frdoc_docket("EPA_FRDOC_0001") is True
    assert is_catchall_frdoc_docket("EPA_FRDOC_0001", None) is True
    assert is_catchall_frdoc_docket("EPA_FRDOC_0001", "   ") is True
    # Linked to a specific document -> NOT separated as unanchored catch-all.
    assert is_catchall_frdoc_docket("EPA_FRDOC_0001", "EPA_FRDOC_0001-1234") is False
    assert is_catchall_frdoc_docket("EPA-HQ-OAR-2022-0829", None) is False
    assert is_catchall_frdoc_docket(None, None) is False


def test_clean_cfr_references_strips_none_literals_and_keeps_valid() -> None:
    assert clean_cfr_references(["40 CFR 60", "None", " none ", None, "", "   ", "40 CFR 63"]) == [
        "40 CFR 60",
        "40 CFR 63",
    ]
    assert clean_cfr_references(["None"]) == []
    assert clean_cfr_references(None) == []
    assert json.loads(clean_cfr_references_json('["None", "42 CFR 412"]')) == ["42 CFR 412"]

    shaped = _shape(
        {
            "rin": "2060-AV49",
            "agenda_edition": "202510",
            "cfr_references": ["None", "40 CFR 60", "None"],
            "timetable": [],
        }
    )
    assert json.loads(shaped["cfr_references_json"]) == ["40 CFR 60"]


def test_normalize_fr_document_key_and_ref066_collisions() -> None:
    assert normalize_fr_document_key("2024-12345@2024-06-15") == ("2024-12345", "2024-12345@2024-06-15")
    assert normalize_fr_document_key("2024-12345", "2024-06-15") == ("2024-12345", "2024-12345@2024-06-15")
    assert normalize_fr_document_key("2024-12345@2024-06-15", "2024-06-15") == (
        "2024-12345",
        "2024-12345@2024-06-15",
    )
    with pytest.raises(ValueError, match="conflicts with publication_date"):
        normalize_fr_document_key("2024-12345@2024-06-15", "2024-06-16")
    with pytest.raises(ValueError, match="invalid @date suffix"):
        normalize_fr_document_key("2024-12345@not-a-date")

    collisions = detect_fr_document_collisions(
        [
            {"document_number": "2020-00111", "publication_date": "2020-01-03"},
            {"document_number": "2020-00111", "publication_date": "2020-01-10"},
            {"document_number": "2024-99999", "publication_date": "2024-05-01"},
            {"document_number": "2024-99999", "publication_date": "2024-05-01"},
        ]
    )
    assert collisions == [
        {
            "document_number": "2020-00111",
            "publication_dates": ["2020-01-03", "2020-01-10"],
            "date_qualified_ids": ["2020-00111@2020-01-03", "2020-00111@2020-01-10"],
        }
    ]


def test_fr_docket_links_partition_and_hygiene_report(tmp_path) -> None:
    classified = classify_fr_docket_link(
        "HHS_FRDOC_0001",
        None,
        document_number="2024-00001@2024-03-01",
    )
    assert classified == {
        "docket_id": "HHS_FRDOC_0001",
        "is_catchall_frdoc_docket": True,
        "document_number_base": "2024-00001",
        "date_qualified_document_id": "2024-00001@2024-03-01",
    }

    table = pa.table(
        {
            "docket_id": ["HHS_FRDOC_0001", "HHS_FRDOC_0001", "CMS-2024-0131"],
            "comment_on_document_id": [None, "HHS_FRDOC_0001-0555", None],
            "document_number": ["2024-00001", "2024-00001", "2024-00002"],
            "publication_date": ["2024-03-01", "2024-03-02", "2024-05-10"],
        }
    )
    specific, catchall = partition_catchall_frdoc_links(table)
    assert specific.num_rows == 2
    assert catchall.num_rows == 1

    path = tmp_path / "fr_docket_links.parquet"
    pq.write_table(table, path)
    report = build_fr_docket_links_hygiene_report(path)
    assert report["total_rows"] == 3
    assert report["specific_rows"] == 2
    assert report["catchall_frdoc_rows"] == 1
    assert report["fr_document_collision_count"] == 1


def test_sentinel_close_date_and_attachment_size_normalization() -> None:
    assert is_sentinel_close_date("2030-12-31") is False
    assert is_sentinel_close_date("2031-01-01") is True
    assert is_sentinel_close_date("2099-12-31T23:59:59Z") is True
    assert is_sentinel_close_date(date(2050, 2, 21)) is True
    assert is_sentinel_close_date(None) is False
    assert is_sentinel_close_date("invalid") is False

    assert normalize_attachment_size(-1) == (None, True)
    assert normalize_attachment_size(-42) == (None, True)
    assert normalize_attachment_size(0) == (0, False)
    assert normalize_attachment_size(4096) == (4096, False)
    assert normalize_attachment_size(None) == (None, False)
    with pytest.raises(TypeError, match="not bool"):
        normalize_attachment_size(True)


def test_comment_attachments_release_manifest_registration_and_guards() -> None:
    sha_a = "a" * 64
    sha_b = "b" * 64
    entries = build_comment_attachment_manifest_entries(
        comment_attachments_meta={
            "remote_key": f"{ATTACHMENT_PREFIX}/comment_attachments.parquet",
            "row_count": 4_028_649,
            "byte_size": 123_456_789,
            "sha256": f"sha256:{sha_a}",
            "remaining_negative_size_sentinels": 0,
            "negative_size_sentinels_normalized": 17,
        },
        coverage_meta={
            "remote_key": f"{ATTACHMENT_PREFIX}/comment_attachment_coverage.parquet",
            "row_count": 3_571_561,
            "byte_size": 45_678_901,
            "sha256": sha_b,
        },
    )
    manifest = {"release_id": "rel-1", "logical_tables": [{"table_name": "comments", "byte_size": 100}]}
    updated = register_comment_attachments_in_release_manifest(manifest, entries)
    names = [item["table_name"] for item in updated["logical_tables"]]
    assert names == ["comments", "comment_attachments", "comment_attachment_coverage"]
    att_entry = updated["logical_tables"][1]
    assert att_entry["size_sentinel_normalized"] is True
    assert att_entry["negative_size_sentinels_normalized"] == 17
    # Idempotent re-registration does not duplicate entries.
    updated_again = register_comment_attachments_in_release_manifest(updated, entries)
    assert [item["table_name"] for item in updated_again["logical_tables"]] == names

    # Planted negative controls: unnormalized -1 sentinels and zero byte_size fail closed.
    with pytest.raises(ValueError, match="unnormalized negative size sentinels"):
        build_comment_attachment_manifest_entries(
            comment_attachments_meta={
                "remote_key": f"{ATTACHMENT_PREFIX}/comment_attachments.parquet",
                "row_count": 10,
                "byte_size": 100,
                "sha256": sha_a,
                "remaining_negative_size_sentinels": 3,
            }
        )
    with pytest.raises(ValueError, match="byte_size must be a positive integer"):
        build_comment_attachment_manifest_entries(
            comment_attachments_meta={
                "remote_key": f"{ATTACHMENT_PREFIX}/comment_attachments.parquet",
                "row_count": 10,
                "byte_size": 0,
                "sha256": sha_a,
            }
        )
