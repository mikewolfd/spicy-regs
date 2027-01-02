"""Fail-closed privacy and disposition extraction tests for ``ss-h2sy`` (gated on ``ss-t5cr``)."""

from __future__ import annotations

import json

import pytest

from spicy_regs.transforms.build_rule_litigation_dispositions import (
    build_rule_litigation_dispositions,
    summarize_disposition_for_rule_posture,
)


def _cluster(**overrides):
    base = {
        "cluster_id": "1001",
        "court_id": "ca5",
        "court_is_federal": True,
        "case_name": "Example v. Agency",
        "citation": "100 F.4th 1",
        "date_filed": "2025-07-08",
        "blocked": False,
        "disposition": "",
        "procedural_history": "",
        "summary": "",
        "firms_json": json.dumps(["Private Firm LLP alice@gmail.com (202) 555-0199"]),
        "attorneys_json": json.dumps(["counsel@yahoo.com 555-123-4567"]),
    }
    base.update(overrides)
    return base


def test_landmark_dispositions_extract_verified_links_without_contact_pii():
    clusters = [
        _cluster(
            cluster_id="9001",
            court_id="txnd",
            case_name="Ryan LLC v. Federal Trade Commission",
            citation="746 F. Supp. 3d 369",
            date_filed="2024-08-20",
            disposition="The FTC Non-Compete Rule (89 FR 38342; FR Doc. 2024-09171; 16 CFR Part 910; RIN 3084-AB74) is set aside.",
        ),
        _cluster(
            cluster_id="9002",
            court_id="txed",
            case_name="Texas v. U.S. Department of Labor",
            citation="756 F. Supp. 3d 361",
            date_filed="2024-11-15",
            disposition="The 2024 final rule (2024-08038; 29 CFR Part 541; RIN 1235-AA39) is hereby vacated.",
        ),
        _cluster(
            cluster_id="9003",
            court_id="scotus",
            case_name="Ohio v. EPA",
            citation="603 U.S. 279",
            date_filed="2024-06-27",
            disposition="The application for a stay is granted; enforcement of 2023-11724 (40 CFR Part 52) is stayed.",
        ),
        _cluster(
            cluster_id="9004",
            court_id="ca8",
            case_name="Custom Communications, Inc. v. FTC",
            citation="143 F.4th 820",
            date_filed="2025-07-08",
            disposition="We grant the petitions and vacate the final rule (2024-25534; 16 CFR Part 425).",
        ),
        _cluster(
            cluster_id="9005",
            court_id="cadc",
            case_name="Agency Rule Remand",
            date_filed="2025-03-01",
            disposition="The rule (2023-01234; 40 CFR Part 60) is remanded to the agency.",
        ),
    ]

    rows = build_rule_litigation_dispositions(clusters)
    by_fr = {row["fr_document_number"]: row for row in rows}
    assert by_fr["2024-09171"]["disposition"] == "set_aside"
    assert by_fr["2024-08038"]["disposition"] == "vacated"
    assert by_fr["2023-11724"]["disposition"] == "stayed"
    assert by_fr["2024-25534"]["disposition"] == "vacated"
    assert by_fr["2023-01234"]["disposition"] == "remanded"

    serialized = json.dumps(rows)
    assert "alice@gmail.com" not in serialized
    assert "counsel@yahoo.com" not in serialized
    assert "555-0199" not in serialized
    assert "555-123-4567" not in serialized
    assert "firms_json" not in serialized
    assert all(row["blocked_verified"] is False for row in rows)

    posture = summarize_disposition_for_rule_posture(rows, fr_document_number="2024-09171")
    assert posture == {
        "litigation_disposition": "set_aside",
        "litigation_case_name": "Ryan LLC v. Federal Trade Commission",
        "litigation_citation": "746 F. Supp. 3d 369",
        "litigation_decision_date": "2024-08-20",
        "litigation_cluster_id": "9001",
    }
    assert summarize_disposition_for_rule_posture(rows, fr_document_number="2099-99999") is None


def test_fail_closed_blocks_missing_true_null_string_and_state_courts():
    with pytest.raises(ValueError, match="missing required 'blocked' column"):
        cluster = _cluster()
        del cluster["blocked"]
        build_rule_litigation_dispositions([cluster])

    bad = [
        _cluster(cluster_id="b1", blocked=True, disposition="Final rule 2024-00001 is vacated."),
        _cluster(cluster_id="b2", blocked=None, disposition="Final rule 2024-00002 is vacated."),
        _cluster(cluster_id="b3", blocked="false", disposition="Final rule 2024-00003 is vacated."),
        _cluster(cluster_id="b4", court_id="calctapp", court_is_federal=False, disposition="Final rule 2024-00004 is vacated."),
    ]
    assert build_rule_litigation_dispositions(bad) == []


def test_rejects_non_disposition_motions_and_scrubs_inline_contact_tokens():
    noise = [
        _cluster(cluster_id="n1", disposition="Plaintiffs seek to vacate the final rule (2024-11111)."),
        _cluster(cluster_id="n2", disposition="The motion for a stay of 2024-22222 is denied."),
        _cluster(cluster_id="n3", disposition="The court declined to enjoin 2024-33333."),
    ]
    assert build_rule_litigation_dispositions(noise) == []

    scrubbed = build_rule_litigation_dispositions(
        [
            _cluster(
                cluster_id="s1",
                disposition="The rule 2024-44444 is vacated. Contact test@gmail.com or (202) 555-0101.",
            )
        ]
    )
    assert len(scrubbed) == 1
    assert "test@gmail.com" not in scrubbed[0]["evidence_excerpt"]
    assert "555-0101" not in scrubbed[0]["evidence_excerpt"]
    assert "2024-44444" == scrubbed[0]["fr_document_number"]
