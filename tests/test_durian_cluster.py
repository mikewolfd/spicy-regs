"""Offline unit and conservation tests for ``durian-cluster.v1``."""

from __future__ import annotations

import math

import pytest

from spicy_regs.transforms.durian_cluster import (
    DOCKET_DURIAN_SUMMARY_SCHEMA,
    DURIAN_CLUSTERS_SCHEMA,
    cluster_comments_durian,
    durian_tables_to_arrow,
    strip_salutation_and_signature,
    verify_durian_conservation,
)

_TEMPLATE_BODY = (
    "I urge the agency to strengthen monitoring standards for regional air quality stations. "
    "Accurate hourly measurements protect communities living downwind of industrial facilities. "
    "The proposed rule should retain public reporting timelines without weakening verification. "
    "Consistent calibration checks across every state ensure comparable long-term environmental records."
)


def test_exact_and_near_dup_clustering_with_modified_unique_and_conservation() -> None:
    rows = [
        # Exact template copy #1 (agency-collapsed bulk count = 500)
        {
            "comment_id": "EPA-1",
            "docket_id": "EPA-HQ-OAR-2022-0829",
            "agency_code": "EPA",
            "comment_text": f"Dear Administrator,\n{_TEMPLATE_BODY}\nSincerely,\nJane A.",
            "duplicate_comments_raw": 500,
            "posted_date": "2024-01-02",
        },
        # Exact template copy #2
        {
            "comment_id": "EPA-2",
            "docket_id": "EPA-HQ-OAR-2022-0829",
            "agency_code": "EPA",
            "comment_text": f"Dear Administrator,\n{_TEMPLATE_BODY}\nSincerely,\nJane A.",
            "duplicate_comments_raw": None,
            "posted_date": "2024-01-03",
        },
        # Personalized salutation/signature only -> still template_copy in same cluster (not modified_unique).
        {
            "comment_id": "EPA-3",
            "docket_id": "EPA-HQ-OAR-2022-0829",
            "agency_code": "EPA",
            "comment_text": f"To Whom It May Concern,\n{_TEMPLATE_BODY}\nRespectfully,\nBob B., Ohio",
            "duplicate_comments_raw": 0,
            "posted_date": "2024-01-04",
        },
        # Near-duplicate adding >= 25 substantive residual tokens -> modified_unique!
        {
            "comment_id": "EPA-4",
            "docket_id": "EPA-HQ-OAR-2022-0829",
            "agency_code": "EPA",
            "comment_text": (
                f"Dear EPA,\n{_TEMPLATE_BODY} "
                "As a municipal laboratory director managing four coastal stations, our team documented "
                "seventeen calibration drift incidents during summer inversions last year that required "
                "manual audit logs and independent secondary verification before publishing final readings."
            ),
            "duplicate_comments_raw": 2,
            "posted_date": "2024-01-05",
            "org_named": True,
        },
        # Template copy carrying a unique PDF attachment hash -> modified_unique!
        {
            "comment_id": "EPA-5",
            "docket_id": "EPA-HQ-OAR-2022-0829",
            "agency_code": "EPA",
            "comment_text": f"Dear Administrator,\n{_TEMPLATE_BODY}\nSincerely,\nCounsel",
            "duplicate_comments_raw": 1,
            "posted_date": "2024-01-06",
            "attachment_count": 1,
            "attachment_pdf_sha256s": ["sha256:" + "f" * 64],
            "org_named": True,
        },
        # Distinct substantive legal brief -> separate singleton cluster.
        {
            "comment_id": "EPA-6",
            "docket_id": "EPA-HQ-OAR-2022-0829",
            "agency_code": "EPA",
            "comment_text": (
                "Counsel submits statutory analysis under Clean Air Act section 110 regarding state "
                "implementation plan delegation, administrative record completeness, and judicial review "
                "deadlines applicable to interstate transport determinations."
            ),
            "duplicate_comments_raw": 1,
            "posted_date": "2024-01-07",
            "org_named": True,
        },
    ]

    result = cluster_comments_durian(rows, shard_byte_sizes={"EPA-HQ-OAR-2022-0829": 4096})
    verify_durian_conservation(rows, result)

    # Conservation: 500 + 1 + 1 + 2 + 1 + 1 = 506 represented submissions across 6 posted rows.
    summary = result.docket_summaries[0]
    assert summary["raw_posted_records"] == 6
    assert summary["represented_submissions_total"] == 506
    assert summary["synonym_swap_blind_spot_disclosed"] is True
    assert summary["shard_byte_size"] == 4096
    assert summary["unique_cluster_count"] == len(result.clusters)

    # EPA-1..EPA-3 share exact or salutation/signature-stripped core; EPA-4 & EPA-5 are modified_unique or separate.
    a = result.assignments
    assert a["EPA-1"].cluster_id == a["EPA-2"].cluster_id == a["EPA-3"].cluster_id
    assert a["EPA-3"].durian_class == "template_copy"
    assert a["EPA-3"].durian_residual_tokens == 0
    assert a["EPA-3"].durian_residual_text is None
    assert a["EPA-5"].cluster_id == a["EPA-1"].cluster_id
    assert a["EPA-5"].durian_class == "modified_unique"
    assert a["EPA-6"].cluster_id != a["EPA-1"].cluster_id
    assert a["EPA-6"].durian_class == "singleton"

    # EPA-4 has >= 25 residual tokens (if merged into campaign cluster, classified modified_unique; if separate, singleton).
    if a["EPA-4"].cluster_id == a["EPA-1"].cluster_id:
        assert a["EPA-4"].durian_class == "modified_unique"
        assert a["EPA-4"].durian_residual_tokens >= 25
    else:
        assert a["EPA-4"].durian_class == "singleton"

    # HHI reflects heavy concentration from EPA-1's 500 represented submissions.
    expected_hhi = sum((c["represented_submissions"] / 506) ** 2 for c in result.clusters)
    assert math.isclose(summary["docket_comment_hhi"], expected_hhi, rel_tol=1e-12)
    assert summary["docket_comment_hhi"] > 0.9

    # Deterministic re-run produces identical cluster IDs.
    rerun = cluster_comments_durian(list(reversed(rows)), shard_byte_sizes={"EPA-HQ-OAR-2022-0829": 4096})
    assert {k: v.cluster_id for k, v in rerun.assignments.items()} == {
        k: v.cluster_id for k, v in result.assignments.items()
    }

    clusters_tbl, summary_tbl = durian_tables_to_arrow(result)
    assert clusters_tbl.schema.equals(DURIAN_CLUSTERS_SCHEMA)
    assert summary_tbl.schema.equals(DOCKET_DURIAN_SUMMARY_SCHEMA)


def test_attachment_stubs_and_short_bodies_never_text_cluster() -> None:
    pdf_a = "sha256:" + "1" * 64
    pdf_b = "sha256:" + "2" * 64
    rows = [
        # Two stubs sharing same PDF hash -> cluster on PDF hash only.
        {
            "comment_id": "S-1",
            "docket_id": "CMS-2024-0131",
            "agency_code": "CMS",
            "comment_text": "See attached file(s)",
            "attachment_count": 1,
            "attachment_pdf_sha256s": [pdf_a],
        },
        {
            "comment_id": "S-2",
            "docket_id": "CMS-2024-0131",
            "agency_code": "CMS",
            "comment_text": "See attached file(s)",
            "attachment_count": 1,
            "attachment_pdf_sha256s": [pdf_a],
        },
        # Same stub text, different PDF hash -> MUST stay separate!
        {
            "comment_id": "S-3",
            "docket_id": "CMS-2024-0131",
            "agency_code": "CMS",
            "comment_text": "See attached file(s)",
            "attachment_count": 1,
            "attachment_pdf_sha256s": [pdf_b],
        },
        # Same stub text, no PDF hash -> singleton (zero-norm guard).
        {
            "comment_id": "S-4",
            "docket_id": "CMS-2024-0131",
            "agency_code": "CMS",
            "comment_text": "See attached file(s)",
            "attachment_count": 1,
            "attachment_pdf_sha256s": [],
        },
        # Empty text -> singleton (zero-norm guard).
        {
            "comment_id": "S-5",
            "docket_id": "CMS-2024-0131",
            "agency_code": "CMS",
            "comment_text": "",
            "attachment_count": 0,
        },
        # Short < 40 char repeated text -> MUST remain separate singletons.
        {
            "comment_id": "S-6",
            "docket_id": "CMS-2024-0131",
            "agency_code": "CMS",
            "comment_text": "I support this rule.",
            "attachment_count": 0,
        },
        {
            "comment_id": "S-7",
            "docket_id": "CMS-2024-0131",
            "agency_code": "CMS",
            "comment_text": "I support this rule.",
            "attachment_count": 0,
        },
    ]

    result = cluster_comments_durian(rows)
    verify_durian_conservation(rows, result)
    a = result.assignments
    assert a["S-1"].cluster_id == a["S-2"].cluster_id
    assert a["S-1"].cluster_method == "exact_sha256"
    assert a["S-3"].cluster_id != a["S-1"].cluster_id
    assert a["S-4"].cluster_id not in {a["S-1"].cluster_id, a["S-3"].cluster_id}
    assert a["S-5"].durian_class == "singleton"
    assert a["S-6"].cluster_id != a["S-7"].cluster_id
    assert a["S-6"].durian_class == "singleton"


def test_strip_salutation_and_signature_preserves_long_body() -> None:
    text = (
        "Dear Secretary,\n"
        "Re: Docket No. CMS-2024-0131\n"
        "Please retain the rural hospital wage index adjustment.\n"
        "Thank you,\n"
        "Dr. Pat Lee, Rural Clinic"
    )
    assert strip_salutation_and_signature(text) == "Please retain the rural hospital wage index adjustment."
    # Regression (live 61,299-comment canary): long "Dear ..." line with ',' past index 90 and no ':'.
    long_salutation = (
        "Dear Administrator of the Federal Agency Reviewing This Important Proposed Rule "
        "on Public Health Standards, I urge you to retain full monitoring coverage."
    )
    assert strip_salutation_and_signature(long_salutation) == long_salutation


def test_neutral_vocabulary_and_duplicate_id_refusal() -> None:
    all_names = [*DURIAN_CLUSTERS_SCHEMA.names, *DOCKET_DURIAN_SUMMARY_SCHEMA.names]
    joined = " ".join(all_names).lower()
    assert "astroturf" not in joined
    assert "sentiment" not in joined
    assert "stance" not in joined

    with pytest.raises(ValueError, match="duplicate comment_id"):
        cluster_comments_durian(
            [
                {"comment_id": "DUP-1", "docket_id": "D-1", "agency_code": "EPA", "comment_text": "x" * 50},
                {"comment_id": "DUP-1", "docket_id": "D-1", "agency_code": "EPA", "comment_text": "x" * 50},
            ]
        )


def test_two_record_cluster_does_not_swallow_unique_paragraph_into_core() -> None:
    """In a 2-record cluster, a sentence present in only 1 of 2 records must remain residual."""
    # Add an extra 30-word personalized sentence while keeping the 4-sentence template body dominant
    # enough to cluster? Use a longer shared body so MinHash Jaccard >= 0.85!
    adjectives = [
        "northern", "southern", "eastern", "western", "coastal", "inland", "alpine", "prairie",
        "estuarine", "riverine", "arid", "temperate", "subtropical", "boreal", "urban", "suburban",
        "rural", "frontier", "insular", "highland", "lowland", "riparian", "karst", "deltaic",
        "basin", "ridge", "valley", "harbor", "wetland", "forest",
    ]
    nouns = [
        "clinics", "hospitals", "pharmacies", "laboratories", "stations", "depots", "hubs", "centers",
        "warehouses", "archives", "registries", "networks", "conduits", "monitors", "sensors", "gauges",
        "terminals", "facilities", "campuses", "annexes", "branches", "units", "offices", "portals",
        "bureaus", "boards", "panels", "councils", "trusts", "districts",
    ]
    shared = " ".join(
        f"Section {i} preserves {adj} {noun} reporting thresholds across multiyear accreditation audits."
        for i, (adj, noun) in enumerate(zip(adjectives, nouns, strict=True), start=1)
    )
    extra = (
        "Our rural clinic operates two mobile clinics across mountain counties where winter outages "
        "regularly delay electronic filings by forty eight hours requiring a documented hardship waiver "
        "for small community health providers nationwide."
    )
    rows = [
        {"comment_id": "T-1", "docket_id": "D-2", "agency_code": "CMS", "comment_text": shared},
        {"comment_id": "T-2", "docket_id": "D-2", "agency_code": "CMS", "comment_text": f"{shared} {extra}"},
    ]
    res = cluster_comments_durian(rows)
    verify_durian_conservation(rows, res)
    a = res.assignments
    assert a["T-1"].cluster_id == a["T-2"].cluster_id
    assert a["T-1"].durian_class == "template_copy"
    assert a["T-2"].durian_class == "modified_unique"
    assert a["T-2"].durian_residual_tokens >= 25
    assert "rural clinic" in (a["T-2"].durian_residual_text or "")


def test_null_docket_rows_stay_separated_by_agency() -> None:
    body = "Shared body text exceeding forty characters across two agencies without a docket."
    rows = [
        {"comment_id": "E-1", "docket_id": None, "agency_code": "EPA", "comment_text": body},
        {"comment_id": "C-1", "docket_id": None, "agency_code": "CMS", "comment_text": body},
    ]
    res = cluster_comments_durian(rows, shard_byte_sizes={("EPA", None): 111, ("CMS", None): 222})
    verify_durian_conservation(rows, res)
    assert res.assignments["E-1"].cluster_id.startswith("EPA:NULL_DOCKET:C-")
    assert res.assignments["C-1"].cluster_id.startswith("CMS:NULL_DOCKET:C-")
    assert res.assignments["E-1"].cluster_id != res.assignments["C-1"].cluster_id
    by_agency = {s["agency_code"]: s for s in res.docket_summaries}
    assert set(by_agency) == {"CMS", "EPA"}
    assert by_agency["EPA"]["shard_byte_size"] == 111
    assert by_agency["CMS"]["shard_byte_size"] == 222


