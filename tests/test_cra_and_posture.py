"""Tests for ss-2hld CRA disapproval resolution links and rule_current_posture overlay."""

from __future__ import annotations

import json
from pathlib import Path

import pyarrow.parquet as pq

from spicy_regs import odcs_contracts as odcs
from spicy_regs.transforms.build_cra_disapproval_links import (
    CRA_LINKS_SCHEMA,
    extract_cra_disapproval_links,
    write_cra_disapproval_links,
)
from spicy_regs.transforms.build_rule_current_posture import (
    RULE_POSTURE_SCHEMA,
    derive_rule_current_postures,
    write_rule_current_postures,
)


def _sample_fr_rows() -> list[dict]:
    return [
        {
            "document_number": "2024-18203",
            "document_type": "Proposed Rule",
            "publication_date": "2024-08-23",
            "title": "Unsafe Brokered Deposits Restrictions",
            "action": "Notice of proposed rulemaking.",
            "abstract": "FDIC proposes updates to brokered deposits.",
            "agency_code": "FDIC",
            "cfr_references": ['{"title":12,"part":"337"}'],
            "regulation_id_numbers": ["3064-AF99"],
        },
        {
            "document_number": "2025-04088",
            "document_type": "Proposed Rule",
            "publication_date": "2025-03-11",
            "title": "Withdrawal of Proposed Regulatory Actions",
            "action": "Notice of proposed rulemaking; withdrawal.",
            "abstract": "FDIC withdraws the proposed rule 2024-18203 (RIN 3064-AF99) and related proposals.",
            "agency_code": "FDIC",
            "cfr_references": ['{"title":12,"part":"337"}'],
            "regulation_id_numbers": ["3064-AG00"],
        },
        {
            "document_number": "2024-21560",
            "document_type": "Rule",
            "publication_date": "2024-09-25",
            "title": "Business Combinations Under the Bank Merger Act",
            "action": "Final rule.",
            "abstract": "OCC final rule amending 12 CFR Part 5.",
            "agency_code": "OCC",
            "volume": 89,
            "start_page": 78207,
            "cfr_references": ['{"title":12,"part":"5"}'],
            "regulation_id_numbers": ["1557-AF24"],
        },
        {
            "document_number": "2025-08500",
            "document_type": "Rule",
            "publication_date": "2025-05-15",
            "title": "Rescission of 2024 Bank Merger Act Rule",
            "action": "Final rule; rescission.",
            "abstract": "OCC rescinds its prior 2024 Bank Merger Act rule.",
            "agency_code": "OCC",
            "cfr_references": ['{"title":12,"part":"5"}'],
            "regulation_id_numbers": ["1557-AF99"],
        },
        {
            "document_number": "2025-14681",
            "document_type": "Rule",
            "publication_date": "2025-08-04",
            "title": "FY 2026 IPPS Final Rule (CMS-1833-F)",
            "action": "Final rule.",
            "abstract": "Annual hospital inpatient payment update.",
            "agency_code": "CMS",
            "volume": 90,
            "start_page": 36000,
            "cfr_references": ['{"title":42,"part":"412"}'],
            "regulation_id_numbers": ["0938-AV45"],
        },
        {
            "document_number": "2025-19001",
            "document_type": "Rule",
            "publication_date": "2025-10-02",
            "title": "FY 2026 IPPS Correction (CMS-1833-CN)",
            "action": "Final rule; correction.",
            "abstract": "Corrects technical errors in CMS-1833-F.",
            "agency_code": "CMS",
            "correction_of": "2025-14681",
            "cfr_references": ['{"title":42,"part":"412"}'],
            "regulation_id_numbers": ["0938-AV45"],
        },
        {
            "document_number": "2025-23710",
            "document_type": "Proposed Rule",
            "publication_date": "2025-12-23",
            "title": "CMS-5546-P GUARD Model",
            "action": "Proposed rule.",
            "abstract": "Proposes Medicare model.",
            "agency_code": "CMS",
            "cfr_references": ['{"title":42,"part":"512"}'],
            "regulation_id_numbers": ["0938-AV74"],
            "comments_close_on": "2026-02-23",
        },
        {
            "document_number": "2023-19999",
            "document_type": "Rule",
            "publication_date": "2023-09-12",
            "title": "Sample Energy Efficiency Standard",
            "action": "Final rule.",
            "abstract": "DOE efficiency standard.",
            "agency_code": "DOE",
            "volume": 88,
            "start_page": 62000,
            "cfr_references": ['{"title":10,"part":"430"}'],
            "regulation_id_numbers": ["1904-AE99"],
        },
    ]


def test_cra_disapproval_resolution_matching_and_negative_controls() -> None:
    bills = [
        {
            "bill_id": "118-hjres-42",
            "congress": 118,
            "title": "Providing for congressional disapproval under chapter 8 of title 5, United States Code, of the rule submitted by the Department of Energy relating to Sample Energy Efficiency Standard.",
            "latest_action_text": "Became Public Law No: 118-55.",
            "public_law_number": "118-55",
        },
        {
            "bill_id": "119-sjres-18",
            "congress": 119,
            "title": "Providing for congressional disapproval under chapter 8 of title 5, United States Code, of the rule relating to Bank Mergers (89 FR 78207).",
            "latest_action_text": "Passed Senate.",
        },
        # Planted negative controls (MUST be excluded)
        {
            "bill_id": "119-hjres-10",
            "congress": 119,
            "title": "Further Continuing Appropriations and Disaster Relief Supplemental Appropriations Act, 2026",
            "latest_action_text": "Became Public Law No: 119-4.",
        },
        {
            "bill_id": "119-hr-500",
            "congress": 119,
            "title": "A bill to amend 5 U.S.C. 801 regarding congressional review procedures",
            "latest_action_text": "Introduced in House.",
        },
        {
            "bill_id": "119-sjres-99",
            "congress": 119,
            "title": "Proposing an amendment to the Constitution of the United States",
            "latest_action_text": "Introduced in Senate.",
        },
    ]
    links = extract_cra_disapproval_links(
        bills,
        bill_texts_by_id={
            "118-hjres-42": "That Congress disapproves the rule 2023-19999 (88 FR 62000; RIN 1904-AE99) and such rule shall have no force or effect.",
            "119-sjres-18": "That Congress disapproves the rule published at 89 FR 78207 and such rule shall have no force or effect.",
            "119-hr-500": "Amends 5 U.S.C. 801; such rule shall have no force or effect.",
        },
        fr_rows=_sample_fr_rows(),
    )
    assert [row["resolution_bill_id"] for row in links] == ["118-hjres-42", "119-sjres-18"]
    assert links[0]["resolution_status"] == "enacted"
    assert links[0]["law_number"] == "118-55"
    assert links[0]["target_fr_document_number"] == "2023-19999"
    assert links[0]["target_rin"] == "1904-AE99"
    assert links[0]["match_method"] == "fr_doc_number"
    assert links[0]["statutory_basis"] == "5 U.S.C. 801"

    assert links[1]["resolution_status"] == "passed_one_chamber"
    assert links[1]["target_fr_document_number"] == "2024-21560"
    assert links[1]["target_fr_citation"] == "89 FR 78207"
    assert links[1]["match_method"] == "fr_citation"


def test_rule_current_posture_flags_withdrawn_rescinded_corrected_cra_and_oira_draft() -> None:
    fr_rows = _sample_fr_rows()
    cra_links = [
        {
            "resolution_bill_id": "118-hjres-42",
            "resolution_status": "enacted",
            "target_fr_document_number": "2023-19999",
            "target_rin": "1904-AE99",
        },
        {
            # Non-enacted resolution must NOT mark OCC as CRA-disapproved.
            "resolution_bill_id": "119-sjres-18",
            "resolution_status": "passed_one_chamber",
            "target_fr_document_number": "2024-21560",
            "target_rin": "1557-AF24",
        },
    ]
    rows = derive_rule_current_postures(
        fr_rows,
        cra_links=cra_links,
        oira_reviews=[{"rin": "0938-AV74", "review_status": "Under Review"}],
        as_of_date="2026-01-15",
    )
    by_doc = {r["fr_document_number"]: r for r in rows}

    assert by_doc["2024-18203"]["current_posture"] == "withdrawn"
    assert by_doc["2024-18203"]["superseded_by_fr_doc"] == "2025-04088"
    assert by_doc["2024-21560"]["current_posture"] == "superseded_rescinded"
    assert by_doc["2024-21560"]["superseded_by_fr_doc"] == "2025-08500"
    assert by_doc["2025-14681"]["current_posture"] == "corrected"
    assert json.loads(by_doc["2025-14681"]["correction_fr_docs_json"]) == ["2025-19001"]
    assert by_doc["2023-19999"]["current_posture"] == "cra_disapproved"
    assert json.loads(by_doc["2023-19999"]["cra_resolution_ids_json"]) == ["118-hjres-42"]
    assert by_doc["2025-23710"]["current_posture"] == "draft_under_oira_review"
    assert by_doc["2024-21560"]["litigation_disposition"] is None


def test_odcs_contract_and_parquet_schema_parity(tmp_path: Path) -> None:
    contract_path = Path(__file__).resolve().parents[1] / "data_dictionary" / "odcs" / "candidates" / "rule-posture.odcs.json"
    contract = json.loads(contract_path.read_text(encoding="utf-8"))
    assert contract["apiVersion"] == "v3.2.0"
    declared = odcs.contract_declared_schemas(contract)
    assert set(declared) == {"cra_disapproval_links", "rule_current_posture"}

    cra_path = write_cra_disapproval_links([], tmp_path / "cra_disapproval_links.parquet")
    posture_path = write_rule_current_postures([], tmp_path / "rule_current_posture.parquet")

    assert pq.read_schema(cra_path).names == CRA_LINKS_SCHEMA.names
    assert pq.read_schema(posture_path).names == RULE_POSTURE_SCHEMA.names
    assert declared["cra_disapproval_links"].names == CRA_LINKS_SCHEMA.names
    assert declared["rule_current_posture"].names == RULE_POSTURE_SCHEMA.names
