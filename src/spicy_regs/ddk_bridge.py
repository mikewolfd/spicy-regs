"""Additive zero-copy DDK catalog and Iceberg v2 bridge over immutable R2 generations.

This module publishes a shadow DDK catalog and Iceberg v2 table-metadata bridge under
``ddk-catalogs/spicy-regs/`` pointing zero-copy to pre-existing immutable Parquet
generations under ``generations/<family>/<sha256>/`` and materialized rulemaking
snapshots under ``materialized/rulemaking/snapshots/<snapshot_id>/``.

Zero Parquet payloads are copied or uploaded, and existing live pointers
(``publication.v2.json``, ``materialized/rulemaking/latest.json``,
``pins/archive-releases.json``, ``data.spicygov.ai``, and ``mcp.spicygov.ai``) remain
strictly read-only and unmodified.

``data-design-kit`` (``ddk``) is imported lazily so base ``spicy-regs`` CLI/MCP
installs require zero ``ddk`` runtime dependency.
"""

from __future__ import annotations

import argparse
from collections.abc import Callable, Collection, Iterable, Iterator, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime, timezone
from functools import cache, partial
from hashlib import sha256
import http.client
import importlib
import ipaddress
import json
from pathlib import Path, PurePosixPath
import re
import sys
import tempfile
from types import MappingProxyType
from typing import Any, NotRequired, Protocol, TypedDict, TypeGuard, TypeVar
import urllib.error
from urllib.parse import urlsplit
import urllib.request

import pyarrow as pa
import pyarrow.parquet as pq

from spicy_regs import epa_catalog, key_index, odcs_contracts, publisher_terms, table_joins
from spicy_regs.dol_tables import FAMILY_TABLES as DOL_FAMILIES
from spicy_regs.usda_wave4_tables import FAMILY_TABLES as USDA_WAVE4_FAMILIES
from spicy_regs.sources import cloudflare, publication as pub, r2
from spicy_regs.transforms.search_hygiene import PRIVATE_SEARCH_FIELDS, PRIVATE_SOURCE_FIELDS

BRIDGE_PREFIX = "ddk-catalogs/spicy-regs"
BRIDGE_POINTER_KEY = f"{BRIDGE_PREFIX}/current.json"
BRIDGE_RELEASES_PREFIX = f"{BRIDGE_PREFIX}/releases"
BRIDGE_USER_AGENT = "spicy-regs-ddk-bridge/1.0"
MAX_PARQUET_FOOTER_BYTES = 128 << 20

DEFAULT_PUBLIC_BASE_URL = r2.VERIFIED_PUBLIC_URL
FEDERATION_PREFIX = "ddk-catalogs/federation"
FEDERATION_URL = f"{DEFAULT_PUBLIC_BASE_URL}/{FEDERATION_PREFIX}/current.json"
DEFAULT_BUCKET = r2.VERIFIED_BUCKET
DEFAULT_DATASET = "spicy-regs-pilot"
DEFAULT_CATALOG_ID = "urn:spicy-regs:catalog:public"
DEFAULT_PROJECT_ID = "urn:spicy-regs:project:public"
DEFAULT_AUTHORITY_ID = "urn:spicy-regs:authority:spicygov"
DEFAULT_PRODUCT_ID = "urn:spicy-regs:product:public"
DEFAULT_PURPOSE = "shadow-read"
DEFAULT_AUDIENCE = "public"
DEFAULT_VERSION = "1.0.0"

CACHE_CONTROL_POINTER = "no-store"
CACHE_CONTROL_IMMUTABLE = "public, max-age=31536000, immutable"

DDK_RELEASE_LOCK_PINS_FORMAT = "ddk-release-lock-pins"
DDK_RELEASE_LOCK_PINS_VERSION = 1
#: DDK managed Arrow schema observation profile mapping to ``odcs_contracts.DDK_ARROW_EXACT_PROFILE``.
DDK_MANAGED_SCHEMA_V3 = "urn:ddk:metadata:arrow-odcs:3"

_RESERVED_WRITE_PREFIXES = frozenset({"generations", "materialized", "pins", "source-evidence", "retention"})
_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
_SAFE_PART_RE = re.compile(r"^[A-Za-z0-9._-]{1,128}$")
_SAFE_PART_WITH_EQ_RE = re.compile(r"^[A-Za-z0-9._=-]{1,128}$")
_SENTINEL: Any = object()


@dataclass(frozen=True)
class TableLayerClassification:
    """Explicit L0–L4 architectural layer and DDK role/origin categorization for one table."""

    layer: str
    role: str
    origin: str


# Family groups share an origin or transformation. Table exceptions capture mixed families.
_LAYER_FAMILIES = {
    TableLayerClassification("source", "source_record", "third_party"): (
        "court-citations", "court-opinion-clusters", "court-opinions", "courtlistener",
        "courtlistener-bankruptcy-dockets", "courtlistener-reference", "members", "scdb-supreme-court",
        "scorecards",
    ),
    TableLayerClassification("extracted", "derived", "rule"): (
        "executive-disclosures", "federal-register-typed", "house-allowance-formula",
        "house-allowance-summary", "house-disbursement-pages", "house-financial-summary",
        "house-mailing-summary", "senate-disbursements", "senate-financial-summary",
        *DOL_FAMILIES,
        *epa_catalog.FAMILIES,
        "usda-census-ag", "usda-fsis-afida",
        "usda-fsa-programs", "usda-nrcs-conservation", "usda-rd-infrastructure",
    ),
    TableLayerClassification("linked", "derived", "rule"): (
        "state-program-approvals",
        "court-docket-groups", "fr-docket-links", "member-vote-terms", "org-committee-links",
    ),
    TableLayerClassification("answers", "application", "rule"): (
        "agency-monthly-volume", "agency-stats", "discovery-signals", "feed-summary",
        "fec-research-profiles", "lobbying-quarterly-profiles", "sector-comparisons",
    ),
}
_LAYER_TABLES = {
    TableLayerClassification("original", "evidence", "rule"): (
        "bill_family_document_file_outcomes", "cbo_data_snapshots", "committee_meetings_detail_reads",
        "committee_report_read_outcomes",
        "committee_reports_document_file_outcomes", "document_citation_read_outcomes", "failed_keys",
        "fara_snapshots", "fec_agency_mapping_dispositions", "fec_api_response_controls",
        "fec_collection_selection", "fec_collections", "fec_election_workbook_rows",
        "fec_source_catalog", "fjc_snapshots", "foreign_assistance_snapshots", "gsa_iolp_snapshots",
        "historical_veto_snapshots", "house_communications_detail_reads", "irs527_transmissions",
        "laws_document_file_outcomes", "native_legal_reference_reads",
        "native_legal_references_document_file_outcomes", "nominations_detail_reads", "ofac_snapshots",
        "pending_comment_text",
        "print_citations_document_file_outcomes", "sam_exclusion_snapshots", "sam_opportunity_snapshots",
        "scorecard_snapshots", "sec_fact_scopes", "senate_expenditures_document_file_outcomes",
        "usaspending_archive_members",
    ),
    TableLayerClassification("extracted", "derived", "rule"): (
        "bill_committee_actions", "bill_sections", "cbo_estimate_cards", "committee_report_cbo_letters",
        "court_opinion_texts",
        "document_citations", "fec_agency_report_text", "fec_election_results", "fec_filing_definitions",
        "fec_reference_source_pages", "federal_register_document_bodies", "hearing_transcripts",
        "hospital_cost_report_measures", "house_disclosure_pages", "house_disclosure_reports",
        "house_disclosure_transactions", "law_sections", "native_legal_references", "report_sections",
        "ofac_entity_feins",
        "senate_expenditures", "statute_compilation_sections", "treasury_statement_classification_cells",
        "uscode_edition_sections", "uscode_edition_structure",
        "usda_rd_mfh_tenant_summary", "usda_rma_county_year_summary", "usda_ams_lmr",
    ),
    TableLayerClassification("extracted", "derived", "model"): ("section_classifications",),
    TableLayerClassification("linked", "derived", "rule"): (
        "epa_frs", "epa_echo_cafo_permits", "epa_fifra_products",
        "administration_policy_bill_links", "cbo_cost_estimates", "comment_periods", "fec_financial_profiles",
        "fec_filing_header_associations", "financial_changes", "hearing_bill_links",
        "house_disclosure_amendment_links", "house_district_members", "law_code_sections", "lifecycle_events",
        "lobbying_issue_financial_observations", "proceedings", "regulatory_agenda_items",
        "rulemaking_lifecycles", "scorecard_item_links", "scorecard_member_links",
        "section_diff_items", "section_diffs",
    ),
    TableLayerClassification("linked", "evidence", "rule"): (
        "agenda_item_proceedings", "crs_report_files", "fec_filing_definition_evidence", "fec_record_evidence",
        "house_record_enrichment_results", "rule_targets", "sector_classification_evidence",
    ),
    TableLayerClassification("linked", "evidence", "human"): ("person_identity_decisions",),
    TableLayerClassification("answers", "application", "rule"): (
        "agency_lifecycle_stats", "comments_index", "docket_daily_comment_volume", "public_activity_events",
        "scorecard_action_comparisons",
        # Placed or counted by rule; a row a model wrote says so in its own source_type.
        "bill_summaries", "diff_summaries",
    ),
}
# An explicit family request always requires a published generation. Only automatic
# cohort selection can omit these families before their first publication.
_PRE_RELEASE_FAMILIES = frozenset({
    *USDA_WAVE4_FAMILIES,
    *DOL_FAMILIES,
    *epa_catalog.FAMILIES,
    "state-program-approvals", "accountability-wave-b1", "usda-census-ag",
    "usda-ers-context", "usda-fns-nutrition", "usda-fsis-afida", "usda-rd-housing", "usda-rma-insurance",
})
_SOURCE_LAYER = TableLayerClassification("source", "source_record", "publisher")
_FAMILY_LAYERS = {family: cls for cls, families in _LAYER_FAMILIES.items() for family in families}
TABLE_LAYERS: Mapping[str, TableLayerClassification] = {
    **{
        table: _FAMILY_LAYERS.get(family, _SOURCE_LAYER)
        for family, tables in odcs_contracts.FAMILY_TABLES.items() for table in tables
    },
    **{table: cls for cls, tables in _LAYER_TABLES.items() for table in tables},
}
PILOT_TABLE_LAYERS: Mapping[str, TableLayerClassification] = {
    table: TABLE_LAYERS[table]
    for family in odcs_contracts.PILOT_FAMILIES for table in odcs_contracts.FAMILY_TABLES[family]
}

# An empty pilot table declares the producer's default Gemini method. The hash
# covers the UTF-8 prompt template in the pinned spicy-docs reader wheel.
_EMPTY_MODEL_PROMPT_HASHES = {
    "section_classifications": "1a805b2e4693c1d389f1315ae5638819ecc66fd61978a9827d90def386514a0f",
}

_DERIVATIONS = (
    {
        "upstream": "epa_frs_crosswalk", "downstream": "epa_frs",
        "label": "Program identifier resolution",
        "meaning": "Expose a registry ID only where the program and identifier select one facility.",
    },
    {
        "upstream": "epa_echo_facilities", "downstream": "epa_echo_cafo_permits",
        "label": "Discharge permit geography",
        "meaning": "Use unambiguous facility counties for permits with an explicit CAFO component.",
    },
    {
        "upstream": "epa_fifra_ppls", "downstream": "epa_fifra_products",
        "label": "Primary pesticide registrations",
        "meaning": "Collapse distributor registrations to each distinct company and product pair.",
    },
    {
        "upstream": "usda_fsa_crp",
        "downstream": "usda_fsa_crp_cap",
        "label": "County CRP enrollment screen",
        "meaning": "Use one consistent county stock for the enrollment share across contract expiration years.",
    },
    {
        "upstream": "federal_register",
        "downstream": "proceedings",
        "label": "Register documents",
        "meaning": "Group Register documents with related dockets and retain standalone Register proceedings.",
    },
    {
        "upstream": "proceedings",
        "downstream": "rulemaking_lifecycles",
        "label": "Rulemaking stages",
        "meaning": "Identify proposal, final rule and withdrawal milestones for docketed proceedings.",
    },
    {
        "upstream": "rulemaking_lifecycles",
        "downstream": "agency_lifecycle_stats",
        "label": "Time to final rule",
        "meaning": "Estimate time to a final rule by agency and rule category.",
    },
    {
        "upstream": "bill_sections",
        "downstream": "section_classifications",
        "label": "Section labels",
        "meaning": "Assign labels from the fixed vocabulary to sections of a bill printing.",
    },
    {
        "upstream": "comments",
        "downstream": "docket_daily_comment_volume",
        "label": "Daily docket comment counts",
        "meaning": "Count posted records for each docket by UTC posting date in the same comments generation.",
    },
    {
        "upstream": "comments_index",
        "downstream": "feed_summary",
        "label": "Docket comment counts",
        "meaning": "Roll up posted comment counts for each docket's feed entry.",
    },
    {
        "upstream": "federal_register",
        "downstream": "fr_docket_links",
        "label": "Register documents with docket IDs",
        "meaning": "Keep each docket identifier found in a Register document and record how the link was found.",
    },
    {
        "upstream": "federal_register",
        "downstream": "state_program_approvals",
        "label": "State program candidates",
        "meaning": "Select rules and proposals by CFR reference and jurisdiction in the title.",
    },
    {
        "upstream": "federal_register_document_bodies",
        "downstream": "state_program_approvals",
        "label": "State code citations",
        "meaning": "Search retained text for Virginia and Maryland citations on the same dated record.",
    },
    # Verified scorecard action comparisons (src/spicy_regs/scorecards/action_comparisons.py)
    {
        "upstream": "scorecard_item_links",
        "downstream": "scorecard_action_comparisons",
        "label": "Resolved scorecard items",
        "meaning": "Compare publisher-scored bill and vote targets against pinned official actions.",
    },
    {
        "upstream": "scorecard_member_links",
        "downstream": "scorecard_action_comparisons",
        "label": "Resolved scorecard members",
        "meaning": "Match publisher member keys to official Bioguide and LIS member identities.",
    },
    {
        "upstream": "scorecard_member_item_results",
        "downstream": "scorecard_action_comparisons",
        "label": "Publisher member scores",
        "meaning": "Carry literal publisher action and credit text into official action comparisons.",
    },
    {
        "upstream": "member_votes",
        "downstream": "scorecard_action_comparisons",
        "label": "Official roll-call votes",
        "meaning": "Supply recorded floor vote positions for roll-call scorecard comparisons.",
    },
    {
        "upstream": "bill_cosponsors",
        "downstream": "scorecard_action_comparisons",
        "label": "Official bill cosponsorships",
        "meaning": "Supply official sponsorship dates for cosponsorship scorecard comparisons.",
    },
    # Verified L0 snapshot / file-read evidence -> L1/L2 outputs within the same family
    {
        "upstream": "bill_family_document_file_outcomes",
        "downstream": "bill_sections",
        "label": "Retained bill text reads",
        "meaning": "Record file read outcomes for bill XML bodies parsed into bill_sections.",
    },
    {
        "upstream": "committee_meetings_detail_reads",
        "downstream": "committee_meetings",
        "label": "Meeting detail captures",
        "meaning": "Record detail capture reads normalized into committee_meetings.",
    },
    {
        "upstream": "committee_reports_document_file_outcomes",
        "downstream": "report_sections",
        "label": "Committee report file reads",
        "meaning": "Record retained report file reads parsed into report_sections.",
    },
    {
        "upstream": "committee_reports_document_file_outcomes",
        "downstream": "committee_report_cbo_letters",
        "label": "Report CBO letter reads",
        "meaning": "Record retained report file reads inspected for embedded CBO cost estimate letters.",
    },
    {
        "upstream": "document_citation_read_outcomes",
        "downstream": "document_citations",
        "label": "Citation extraction reads",
        "meaning": "Record document read coverage and depth for extracted legal citations.",
    },
    {
        "upstream": "print_citations_document_file_outcomes",
        "downstream": "document_citations",
        "label": "Print citation file reads",
        "meaning": "Record retained print file reads feeding document_citations.",
    },
    {
        "upstream": "print_citations_document_file_outcomes",
        "downstream": "bill_committee_actions",
        "label": "Activity report file reads",
        "meaning": "Record retained House activity report file reads parsed into bill_committee_actions.",
    },
    {
        "upstream": "fara_snapshots",
        "downstream": "fara_registrants",
        "label": "FARA bulk snapshot",
        "meaning": "Extract FARA registrant records from pinned DOJ FARA bulk snapshots.",
    },
    {
        "upstream": "fara_snapshots",
        "downstream": "fara_foreign_principals",
        "label": "FARA bulk snapshot",
        "meaning": "Extract FARA foreign principal records from pinned DOJ FARA bulk snapshots.",
    },
    {
        "upstream": "fara_snapshots",
        "downstream": "fara_filings",
        "label": "FARA bulk snapshot",
        "meaning": "Extract FARA filing index records from pinned DOJ FARA bulk snapshots.",
    },
    {
        "upstream": "fara_snapshots",
        "downstream": "fara_short_forms",
        "label": "FARA bulk snapshot",
        "meaning": "Extract FARA short-form registrations from pinned DOJ FARA bulk snapshots.",
    },
    {
        "upstream": "fec_collections",
        "downstream": "fec_source_records",
        "label": "FEC bulk collection",
        "meaning": "Normalize raw FEC bulk collection snapshots into fec_source_records.",
    },
    {
        "upstream": "fec_collections",
        "downstream": "fec_relationships",
        "label": "FEC bulk collection",
        "meaning": "Normalize raw FEC bulk collection snapshots into fec_relationships.",
    },
    {
        "upstream": "fec_election_workbook_rows",
        "downstream": "fec_election_results",
        "label": "FEC election workbooks",
        "meaning": "Normalize retained FEC official election result workbook rows into fec_election_results.",
    },
    {
        "upstream": "fjc_snapshots",
        "downstream": "fjc_judges",
        "label": "FJC bulk snapshot",
        "meaning": "Normalize pinned Federal Judicial Center snapshots into fjc_judges.",
    },
    {
        "upstream": "fjc_snapshots",
        "downstream": "fjc_appointments",
        "label": "FJC bulk snapshot",
        "meaning": "Normalize pinned Federal Judicial Center snapshots into fjc_appointments.",
    },
    {
        "upstream": "fjc_snapshots",
        "downstream": "fjc_courts",
        "label": "FJC bulk snapshot",
        "meaning": "Normalize pinned Federal Judicial Center snapshots into fjc_courts.",
    },
    {
        "upstream": "fjc_snapshots",
        "downstream": "fjc_service_terms",
        "label": "FJC bulk snapshot",
        "meaning": "Normalize pinned Federal Judicial Center snapshots into fjc_service_terms.",
    },
    {
        "upstream": "foreign_assistance_snapshots",
        "downstream": "foreign_assistance_observations",
        "label": "ForeignAssistance.gov snapshot",
        "meaning": "Normalize retained ForeignAssistance.gov bulk snapshots into observations.",
    },
    {
        "upstream": "historical_veto_snapshots",
        "downstream": "historical_veto_administrations",
        "label": "Senate veto table snapshot",
        "meaning": "Normalize retained Senate historical presidential veto snapshots.",
    },
    {
        "upstream": "house_communications_detail_reads",
        "downstream": "house_communications",
        "label": "Communications detail reads",
        "meaning": "Record detail capture reads normalized into house_communications.",
    },
    {
        "upstream": "irs527_transmissions",
        "downstream": "irs527_form8871",
        "label": "IRS 527 transmission archive",
        "meaning": "Parse Form 8871 notices from pinned IRS Section 527 bulk transmissions.",
    },
    {
        "upstream": "irs527_transmissions",
        "downstream": "irs527_form8872",
        "label": "IRS 527 transmission archive",
        "meaning": "Parse Form 8872 filings from pinned IRS Section 527 bulk transmissions.",
    },
    {
        "upstream": "irs527_transmissions",
        "downstream": "irs527_contributions",
        "label": "IRS 527 transmission archive",
        "meaning": "Parse Schedule A contribution records from pinned IRS Section 527 bulk transmissions.",
    },
    {
        "upstream": "irs527_transmissions",
        "downstream": "irs527_expenditures",
        "label": "IRS 527 transmission archive",
        "meaning": "Parse Schedule B expenditure records from pinned IRS Section 527 bulk transmissions.",
    },
    {
        "upstream": "irs527_transmissions",
        "downstream": "irs527_directors",
        "label": "IRS 527 transmission archive",
        "meaning": "Parse officer and director records from pinned IRS Section 527 bulk transmissions.",
    },
    {
        "upstream": "irs527_transmissions",
        "downstream": "irs527_related_entities",
        "label": "IRS 527 transmission archive",
        "meaning": "Parse related entity records from pinned IRS Section 527 bulk transmissions.",
    },
    {
        "upstream": "irs527_transmissions",
        "downstream": "irs527_eains",
        "label": "IRS 527 transmission archive",
        "meaning": "Parse EIN records from pinned IRS Section 527 bulk transmissions.",
    },
    {
        "upstream": "laws_document_file_outcomes",
        "downstream": "law_sections",
        "label": "Public law text reads",
        "meaning": "Record retained public law file reads parsed into law_sections.",
    },
    {
        "upstream": "laws_document_file_outcomes",
        "downstream": "law_code_sections",
        "label": "Public law code link reads",
        "meaning": "Record retained public law file reads mapped to U.S. Code sections.",
    },
    {
        "upstream": "native_legal_reference_reads",
        "downstream": "native_legal_references",
        "label": "Legal XML read receipts",
        "meaning": "Record native legal XML reads extracted into native_legal_references.",
    },
    {
        "upstream": "native_legal_references_document_file_outcomes",
        "downstream": "native_legal_references",
        "label": "Legal XML file outcomes",
        "meaning": "Record retained legal XML file read outcomes feeding native_legal_references.",
    },
    {
        "upstream": "nominations_detail_reads",
        "downstream": "nominations",
        "label": "Nomination detail reads",
        "meaning": "Record Congress.gov nomination detail reads normalized into nominations.",
    },
    {
        "upstream": "ofac_entity_observations",
        "downstream": "ofac_entity_feins",
        "label": "OFAC employer identification numbers",
        "meaning": "Extract US FEIN documents from the same entity and snapshot after privacy filtering.",
    },
    {
        "upstream": "ofac_snapshots",
        "downstream": "ofac_entity_observations",
        "label": "OFAC SDN snapshot",
        "meaning": "Normalize pinned Treasury OFAC sanctions list snapshots into entity observations.",
    },
    {
        "upstream": "scorecard_snapshots",
        "downstream": "scorecards",
        "label": "Scorecard capture snapshot",
        "meaning": "Normalize retained publisher scorecard snapshots into scorecards.",
    },
    {
        "upstream": "scorecard_snapshots",
        "downstream": "scorecard_items",
        "label": "Scorecard capture snapshot",
        "meaning": "Extract scored policy and vote items from retained scorecard snapshots.",
    },
    {
        "upstream": "scorecard_snapshots",
        "downstream": "scorecard_members",
        "label": "Scorecard capture snapshot",
        "meaning": "Extract publisher member rows from retained scorecard snapshots.",
    },
    {
        "upstream": "scorecard_snapshots",
        "downstream": "scorecard_member_ratings",
        "label": "Scorecard capture snapshot",
        "meaning": "Extract overall member ratings from retained scorecard snapshots.",
    },
    {
        "upstream": "scorecard_snapshots",
        "downstream": "scorecard_member_item_results",
        "label": "Scorecard capture snapshot",
        "meaning": "Extract per-item member score results from retained scorecard snapshots.",
    },
    {
        "upstream": "senate_expenditures_document_file_outcomes",
        "downstream": "senate_expenditures",
        "label": "Senate disbursement file reads",
        "meaning": "Record retained Secretary of the Senate disbursement file reads parsed into senate_expenditures.",
    },
    {
        "upstream": "usaspending_archive_members",
        "downstream": "usaspending_transactions",
        "label": "USAspending archive members",
        "meaning": "Normalize pinned USAspending ZIP archive CSV members into transaction rows.",
    },
    {
        "upstream": "usaspending_archive_members",
        "downstream": "usaspending_subawards",
        "label": "USAspending first-tier reports",
        "meaning": "Trace each reported subaward to its own source file.",
    },
    {
        "upstream": "usda_rma_sob_county_crop",
        "downstream": "usda_rma_county_year_summary",
        "label": "RMA Summary of Business rollup",
        "meaning": "Aggregate county-crop premiums, subsidies, indemnities, Acres-only insured acreage, and 5- and 10-year rolling loss ratios.",
    },
    {
        "upstream": "usda_rma_cause_of_loss_monthly",
        "downstream": "usda_rma_county_year_summary",
        "label": "RMA leading cause of loss",
        "meaning": "Attach each county-year's highest-indemnity cause of loss and indemnity share from monthly Cause of Loss filings.",
    },
    {
        "upstream": "usda_rd_mfh_active_projects",
        "downstream": "usda_rd_mfh_program_exits",
        "label": "RD active project geography and stacking",
        "meaning": "Join Section 515/514 exit schedules to active projects on project_mfis_id to attach county FIPS and unstacked profit-motivated risk flags.",
    },
    {
        "upstream": "usda_rd_mfh_active_projects",
        "downstream": "usda_rd_mfh_tenant_summary",
        "label": "RD property metadata",
        "meaning": "Align k>=11 disclosure-controlled property tenant summaries with active Section 515/514 project identifiers.",
    },
    {
        "upstream": "nlrb_case_members",
        "downstream": "nlrb_cases",
        "label": "Consolidated NLRB dockets",
        "meaning": "Group members by lead case number. Only the observed lead supplies the lead disposition.",
    },
    {
        "upstream": "usda_coa_county_core",
        "downstream": "usda_coa_suppression_ledger",
        "label": "County core suppression accounting",
        "meaning": "Summarize county-level (D) disclosure suppression rates, suppressed farm shares, and Yi deterministic bounds coverage per state and Census vintage.",
    },
    {
        "upstream": "usda_coa_livestock_concentration",
        "downstream": "usda_coa_suppression_ledger",
        "label": "Livestock suppression accounting",
        "meaning": "Summarize species-level county (D) disclosure suppression rates, residual headcount shares, and Yi bounds coverage per state and Census vintage.",
    },
    {
        "upstream": "usda_coa_state_series",
        "downstream": "usda_coa_suppression_ledger",
        "label": "State adding-up totals",
        "meaning": "Provide state-level published totals to compute county suppression residuals and Yi deterministic interval bounds.",
    },
)


def _all_derivations() -> tuple[dict[str, str], ...]:
    """Return curated derivations merged with verified ``explorer_sources.json`` table inputs."""
    merged: list[dict[str, str]] = []
    seen: set[tuple[str, str]] = set()
    for edge in _DERIVATIONS:
        pair = (edge["upstream"], edge["downstream"])
        if pair not in seen:
            seen.add(pair)
            merged.append(dict(edge))

    sources_path = Path(__file__).with_name("explorer_sources.json")
    if sources_path.is_file():
        doc: Any = json.loads(sources_path.read_text(encoding="utf-8"))
        raw_tables: Any = doc.get("tables") if isinstance(doc, dict) else None
        if isinstance(raw_tables, dict):
            known_tables = TABLE_LAYERS.keys()
            for downstream, meta in sorted(raw_tables.items()):
                if not isinstance(downstream, str) or downstream not in known_tables or not isinstance(meta, dict):
                    continue
                meta_map: Any = meta
                transformation = str(meta_map.get("transformation") or "").strip()
                raw_inputs = meta_map.get("inputs")
                if not isinstance(raw_inputs, list):
                    continue
                for upstream in raw_inputs:
                    if (
                        not isinstance(upstream, str)
                        or upstream == downstream
                        or upstream not in known_tables
                    ):
                        continue
                    pair = (upstream, downstream)
                    if pair in seen:
                        continue
                    seen.add(pair)
                    merged.append(
                        {
                            "upstream": upstream,
                            "downstream": downstream,
                            "label": upstream.replace("_", " "),
                            "meaning": transformation
                            or f"Derive {downstream} from {upstream}.",
                        }
                    )
    return tuple(merged)


class _TableIdentity(Protocol):
    @property
    def family(self) -> str: ...
    @property
    def table_name(self) -> str: ...


def _publisher_discovery(tables: Iterable[_TableIdentity]) -> dict[str, Any]:
    """Name the original sources ``explorer_sources.json`` states for each table.

    A table's own entry replaces its family's, as in ``explorer_metadata.build_bundle``.
    A reviewed table must still name the sources covered by its notices.
    """
    registry = json.loads(Path(__file__).with_name("explorer_sources.json").read_text(encoding="utf-8"))
    records: list[dict[str, Any]] = []
    for table in tables:
        origin = {**registry["families"].get(table.family, {}), **registry["tables"].get(table.table_name, {})}
        sources = [registry["sources"][key] for key in origin.get("sources", ())]
        records.append({
            "target": {"kind": "dataset", "dataset": _normalize_dataset_alias(table.table_name)},
            "publishers": [{"name": source["name"], "url": source["url"]} for source in sources],
        })
    return publisher_terms.apply_terms(records)


class _ReadPreset(TypedDict):
    id: str
    dataset: str
    title: str
    columns: list[str]
    filters: NotRequired[list[dict[str, str]]]
    sort: NotRequired[list[dict[str, str]]]
    limit: int


class _LookupKeySpec(TypedDict):
    dataset: str
    fields: list[str]
    cardinality: str
    meaning: str


class _TableScopeGuidance(TypedDict, total=False):
    usage: str
    limitations: str


_LOOKUP_KEYS_EXT = "urn:ddk:catalog:lookup-keys"
SEARCH_SOURCE_MAP_EXT = "urn:ddk:search:source-map"
KEY_INDEXES_EXT = "urn:ddk:catalog:key-indexes"
PUBLISHER_DISCOVERY_EXT = publisher_terms.DISCOVERY
#: A reader scans a smaller dataset quickly enough that naming its identity index is not worth the catalog bytes.
KEY_INDEX_IDENTITY_MIN_BYTES = 16_000_000
#: The extension's limit on key columns. One longer entry would make DDK refuse every index.
KEY_INDEX_MAX_COLUMNS = 8
#: The code of every DDK error that concerns only this extension.
KEY_INDEX_REFUSED = "CATALOG-KEY-INDEX"
_SEARCH_SOURCE_ID_RE = re.compile(r"^[a-z][a-z0-9_-]{0,63}\Z")
_SEARCH_COLLECTION_RE = re.compile(r"^[a-z][a-z0-9_-]{0,43}\Z")
_RESERVED_SEARCH_COLLECTIONS = frozenset({"all", "default"})
_SEARCH_KEY_ENCODINGS = frozenset({"colon", "at", "hex", "raw"})
_COMPOUND_KEY_ENCODINGS = frozenset({"colon", "at"})

_COA_LABOR_AND_EASEMENTS = (
    "hired_labor_workers counts farm-payroll jobs. One worker can appear on multiple payrolls. "
    "Never divide payroll by this count to estimate pay per worker. The 2014 Farm Bill folded the "
    "Wetlands Reserve Program (WRP) into the Agricultural Conservation Easement Program – "
    "Wetland Reserve Easements (ACEP-WRE)."
)

_TABLE_SCOPE_GUIDANCE: dict[str, _TableScopeGuidance] = {
    **{
        name: _TableScopeGuidance(usage=entry["usage"], limitations=entry["limitations"])
        for name, entry in epa_catalog.GUIDANCE.items()
    },
    "sam_entities": {
        "limitations": "A shared ZIP code or district cannot establish that an entity holds a federal lease.",
        "usage": "Count distinct uei values for entities. Use uei and entity_eft_indicator together for registrations.",
    },
    "senate_financial_summary_pages": {
        "limitations": "Joining summary pages to disbursement pages on package_id multiplies pages.",
        "usage": "Locate a printed summary by source_file_id and source_page. A package can contain many pages.",
    },
    "senate_financial_summary_rows": {
        "limitations": "Identical labels can appear in different accounts on the same report.",
        "usage": "Choose one report period and summary kind. Check row_kind to separate totals from components.",
    },
    "senate_financial_summary_values": {
        "limitations": "A single printed row can contain several figures for different periods.",
        "usage": "Compare the same metric and unit within one period. Keep blank cells separate from reported zeros.",
    },
    "house_disbursements": {
        "limitations": "Organization totals and subtotals repeat the underlying payments.",
        "usage": "Use WHERE row_kind = 'transaction' before SUM(amount). This includes pay and benefits.",
    },
    "senate_disbursements": {
        "limitations": "Printed subtotals repeat payments. Unassigned amounts need separate review.",
        "usage": "Use WHERE row_kind IN ('transaction', 'payroll') before SUM(amount) to include staff pay.",
    },
    "cms_open_payments_summaries": {
        "limitations": "The national rows in the audited release omit teaching hospitals.",
        "usage": (
            "For general payments to teaching hospitals across states, use SUM(category_amount_usd) "
            "WHERE aggregation_level = 'states' AND payment_category = 'General' "
            "AND recipient_type = 'Covered Recipient Teaching Hospital' AND NULLIF(TRIM(state), '') IS NOT NULL "
            "within one release and year."
        ),
    },
    "cms_part_b_drug_use_information": {
        "limitations": "A billing code alone cannot identify the manufacturer.",
        "usage": "Compare billing codes within one benefit year. A code can cover several products.",
    },
    "cms_part_b_manufacturer_associations": {
        "limitations": "An association does not allocate spending to a manufacturer.",
        "usage": "Use these rows to look up brands. Joining on a billing code can repeat its spending for each brand.",
    },
    "hospital_cost_reports": {
        "limitations": "Hospitals can submit multiple reports covering the same period.",
        "usage": "Select one reporting period and check for revisions before counting hospitals.",
    },
    "hospital_cost_report_cells": {
        "limitations": "Cell coordinates only have meaning within the relevant worksheet.",
        "usage": "Select a worksheet, line and column within one report. Printed totals can include other cells.",
    },
    "hospital_cost_report_measures": {
        "limitations": "Different measures can cover the same costs.",
        "usage": "Compare the same measure across reports with matching periods and units.",
    },
    "cbo_data_snapshots": {
        "limitations": "Different vintages can project the same fiscal year.",
        "usage": "Use each file to check one projection vintage and series.",
    },
    "foreign_assistance_snapshots": {
        "limitations": "File counts alone cannot establish aid totals.",
        "usage": "Use file counts to check coverage. Count assistance in the detail rows.",
    },
    "gsa_iolp_snapshots": {
        "limitations": "A missing property does not establish disposal.",
        "usage": "Check lease and property counts within the same workbook pair.",
    },
    "usaspending_archive_members": {
        "limitations": "One award can appear in several archive members.",
        "usage": "Check the files in each archive before counting awards or transactions.",
    },
    "fec_reported_financial_summaries": {
        "usage": (
            "Check a candidate's total against the row for their main campaign committee, and use the "
            "larger one. Don't add candidate rows, committee rows and joint fundraising committees "
            "together, because the same money can appear in each."
        ),
        "limitations": (
            "A candidate's own row can leave out the main campaign. Donald Trump's 2024 row shows $29,134, "
            "while his campaign committee, now named Never Surrender, Inc., reported $495.9 million. About "
            "20 other 2024 candidates show $0 or a blank although their committees reported money."
        ),
    },
    "fec_receipts": {
        "usage": (
            "Don't add rows to get what a candidate raised. For totals, use Money totals reported by "
            "candidates and committees, or for 2026, Money raised and spent by candidates and committees."
        ),
        "limitations": (
            "Original, amended and corrected entries all appear, and not every FEC file is here, so a sum "
            "can be too high or too low. The table is very large, so searches that don't name a committee "
            "can run out of time."
        ),
    },
    "geo_zip_cd119": {
        "usage": (
            "Use it to share out totals across districts, not to tell a person who represents them. For "
            "that, look up the full street address at house.gov/representatives/find-your-representative. "
            "A ZIP Code that crosses district lines has a row for each district."
        ),
        "limitations": (
            "Covers only the 119th Congress, which ends on January 3, 2027. For the districts after that, "
            "use ZIP Code to congressional district, by Congress. Shares are estimates. Where our two "
            "sources disagree, no row is marked as the main district. A PO box ZIP Code can be in a "
            "different district from the people who use it."
        ),
    },
    "geo_zip_congressional_districts": {
        "usage": (
            "Pick one congress before you add or join, or every ZIP Code counts once for each Congress. Use "
            "119 for dates before January 3, 2027 and 120 from that day. Match congress and district_geoid to "
            "House members by district and Congress for who held the seat then. Compare the two to see which "
            "ZIP Codes change district. To tell a person who represents them, use their full street address."
        ),
        "limitations": (
            "Holds the 119th and 120th Congresses only. District numbers can repeat while the area changes, "
            "so never compare a district across Congresses by its number alone. Shares are estimates from "
            "2026 addresses and 2020 housing. Where our sources disagree, no row is marked as the main district."
        ),
    },
    "fec_election_results": {
        "usage": (
            "For who won a House seat and how they voted, match state, district, source_cycle and seat_term to "
            "state_abbr, election_district, contest_year and contest_term in House members by district and "
            "Congress. For a normal House winner, use seat_term full and stage general, or the runoff where there "
            "was one."
        ),
        "limitations": (
            "House and Senate results cover 2016 to 2022. The link to Members of Congress by state and district "
            "leads to whoever holds the district today, not to the winner. Vote bases overlap, so never add them up."
        ),
    },
    "house_district_members": {
        "usage": (
            "Pick one congress first. From a ZIP Code, match congress and district_geoid in ZIP Code to "
            "congressional district, by Congress. For that member's votes, match bioguide_id and term_index in "
            "Votes matched to members' terms, with the same congress there, because Puerto Rico's terms span two. "
            "For the election that "
            "sent them, match state_abbr, election_district, contest_year and contest_term to state, district, "
            "source_cycle and seat_term in the FEC's results."
        ),
        "limitations": (
            "A seat that changed hands has a row for each member, so count seats by district_geoid, not by row. "
            "service_end is the day the term is due to end unless the member left early. Election results here "
            "cover 2016 to 2022 only. election_year alone leads to the contest for the whole Congress, "
            "even for a member who won a special election; contest_year and contest_term lead to their own."
        ),
    },
    "sec_reported_facts": {
        "usage": (
            "Pick one unit, one concept and one period before you compare companies. The unit is the currency, "
            "such as USD, EUR or JPY, and nothing is converted. Companies under US accounting use us-gaap concepts "
            "such as Revenues and NetIncomeLoss; many foreign ones use ifrs-full concepts such as Revenue and "
            "ProfitLoss."
        ),
        "limitations": (
            "Never add or rank amounts across units: a figure in yen looks far larger than the same value in dollars. "
            "The same figure can appear in several filings. US and international accounting define some figures "
            "differently. A missing company or figure doesn't mean it reported none. In December 2026 the SEC's file had "
            "no ifrs-full figure from filings made after April 3, 2026, so check filed_date before you call one the latest."
        ),
    },
    "cms_part_d_drug_spending": {
        "usage": (
            "For 2024 totals, use SUM(total_spending_usd) WHERE benefit_year = 2024 "
            "AND aggregation_level = 'all_manufacturers'."
        ),
        "limitations": (
            "Covers 2020 to 2024. Spending is before rebates, so it is more than Medicare finally paid. "
            "Drugs that CMS left out of its 2024 file are missing from earlier years too."
        ),
    },
    "cms_part_b_drug_spending": {
        "usage": (
            "Pick one benefit_year before you add, because each billing code has a row for every year."
        ),
        "limitations": (
            "Covers 2020 to 2024. Private Medicare Advantage plans aren't included. Drugs with fewer than "
            "11 claims in 2024 are missing from every year."
        ),
    },
    "cms_medicaid_drug_spending": {
        "usage": (
            "For 2024 totals, use SUM(total_spending_usd) WHERE benefit_year = 2024 "
            "AND aggregation_level = 'all_manufacturers'."
        ),
        "limitations": (
            "Covers 2020 to 2024. Spending is before rebates, so it is more than Medicaid finally paid. "
            "Drugs with fewer than 11 claims in 2024 are missing from every year."
        ),
    },
    "congress_bills": {
        "usage": (
            "To find what became law, use stage = 'law', not a bill type. Joint resolutions (hjres and "
            "sjres) can become law, just like bills. The stages passed_both, cleared and presented mean "
            "both chambers have passed it but it isn't law yet. For laws since 2013, use Laws passed by "
            "Congress."
        ),
        "limitations": (
            "The most detailed list of bills here, with stages, sponsors and subjects. The SpicyRegs "
            "list has only basic details and a slightly different count. The Congressional Tech list is "
            "much shorter: only bills tied to committee work, action or laws since 2013. The stage is "
            "worked out from the bill's listed actions, so it can lag, and it is blank for bills before 2003. "
            "One bill has a law number by mistake in Congress's own files: H.R. 766 (119th Congress) didn't "
            "become law. Three others had another Congress's number there, corrected here: S. 2499 (110th) is "
            "Public Law 110-173, H.R. 6124 (110th) is 110-246 and H.R. 5441 (109th) is 109-295."
        ),
    },
    "roll_call_votes": {
        "usage": (
            "Sort and filter by vote_day, which is written year first. The vote_date column is text as "
            "each chamber printed it, so sorting by it gives the wrong order."
        ),
        "limitations": (
            "House votes start in 1990 and Senate votes in 2003. Some votes may be missing."
        ),
    },
    "member_votes": {
        "usage": (
            "To sort or filter by date, connect to House and Senate roll-call votes by vote_id and use "
            "vote_day there. The vote_date column here is text as each chamber printed it, so sorting by "
            "it gives the wrong order."
        ),
        "limitations": (
            "House votes start in 1990 and Senate votes in 2003. Some votes may be missing, so don't work "
            "out attendance from it without checking."
        ),
    },
    "federal_register": {
        "usage": (
            "To count new final rules, don't count every document of type Rule. That type also covers "
            "corrections, delayed effective dates and confirmations of earlier rules. Read the action "
            "column to tell them apart."
        ),
        "limitations": (
            "The action column is blank on about 1 in 80 documents of type Rule and on many other "
            "documents, so a few corrections can't be told apart from rules."
        ),
    },
    "comments": {
        "usage": (
            "Count rows as comments posted, not comments received. One posted comment can stand for "
            "thousands of copies of the same letter. The duplicate_comments column gives that number "
            "where the agency states it."
        ),
        "limitations": (
            "Covers only comments posted on Regulations.gov. Comments that an agency received another way "
            "and didn't post there are missing, so an agency's own total can be much higher."
        ),
    },
    "agency_stats": {
        "usage": (
            "Read comment_count as comments posted, not comments received. One posted comment can stand "
            "for thousands of copies of the same letter."
        ),
        "limitations": (
            "Covers only what is posted on Regulations.gov. Agencies that take comments on their own "
            "websites look smaller than they are, or show 0 comments."
        ),
    },
    "nominations": {
        "usage": (
            "One nomination can have several rows, one for each time its status was seen to change. Use "
            "the newest update date for the latest status."
        ),
        "limitations": (
            "Covers nominations from the 108th Congress (2003) to the 119th. A nomination that names "
            "several people can be split into numbered parts, each with its own rows."
        ),
    },
    "usaspending_awards": {
        "usage": "Sum selected fiscal-year obligations. A lifetime award total can repeat across years.",
        "limitations": (
            "Covers only the selected awarding agencies, fiscal years, and award families in this release, "
            "not the entire federal government. Check usaspending_archive_members for the agencies and "
            "fiscal years included. USDA (012) can include Rural Development loan face values, even for loans "
            "later repaid. Keep principal separate from grants and net federal cost."
        ),
    },
    "usaspending_transactions": {
        "usage": "Join actions to awards using both archive_sha256 and award_key. Keep cuts and zero-dollar changes.",
        "limitations": (
            "Each file covers one awarding agency, fiscal year and prime award family. USDA (012) can include "
            "Rural Development loan face values, even for loans later repaid. Keep principal separate from "
            "grants and net federal cost."
        ),
    },
    "usaspending_subawards": {
        "usage": "Use parent_award_key to trace first-tier reports. Keep these amounts separate from prime obligations.",
        "limitations": "The prime award may have no transaction in the year of the subaward.",
    },
    "usaspending_recipients": {
        "usage": (
            "Parent organizations and their subsidiaries are listed separately, and a parent's total can "
            "include its subsidiaries. Don't add the levels together."
        ),
        "limitations": (
            "Amounts cover the 12 months before each update, not a fiscal year. The 10,000 largest "
            "recipients are updated daily and the rest weekly, so some amounts are older than others."
        ),
    },
    "grants_opportunity_observations": {
        "usage": (
            "The same funding notice can appear on many days. Count opportunity numbers, not rows."
        ),
        "limitations": (
            "These are notices of money on offer, not grants that were awarded or paid."
        ),
    },
    "oira_reviews": {
        "usage": (
            "One rule can be reviewed several times as it moves from proposal to final version. Use its "
            "regulation number (RIN) to connect the reviews."
        ),
        "limitations": (
            "Covers only reviews under Executive Order 12866. Rules from independent agencies that are "
            "exempt from that review aren't here."
        ),
    },
    "press_releases": {
        "usage": (
            "Links to bills were found by matching words in the release, so some may be wrong or missing."
        ),
        "limitations": (
            "Covers only the House and Senate Appropriations committees since September 19, 2026. It has "
            "the title and any short summary in the feed, not the full release."
        ),
    },
    "scorecard_publishers": {
        "usage": (
            "Look here first to see which organizations' scorecards are in this catalog."
        ),
        "limitations": (
            "Covers a selected group of organizations, not every group that rates members of Congress. A "
            "group missing here may still publish scorecards."
        ),
    },
    "scorecards": {
        "usage": (
            "Check which years are here for an organization before you compare members over time."
        ),
        "limitations": (
            "Covers a selected group of organizations. Some have many past years and others only recent "
            "ones."
        ),
    },
    "scorecard_member_ratings": {
        "usage": (
            "Each organization uses its own scale. Don't average or compare scores from different "
            "organizations without reading how each one scores."
        ),
        "limitations": (
            "Covers only the scorecards in this catalog, not every rating a member has received."
        ),
    },
    "scorecard_member_links": {
        "usage": (
            "A row with no member ID means the match wasn't certain. It doesn't mean the person isn't a "
            "member of Congress."
        ),
        "limitations": (
            "Names are never matched by guesswork, so some members on a scorecard have no match here."
        ),
    },
    "scorecard_action_comparisons": {
        "usage": (
            "Check the status of each comparison. Some scorecard items couldn't be compared with a "
            "recorded vote."
        ),
        "limitations": (
            "Covers only scorecard items tied to a recorded vote. Other items are listed as not compared "
            "and are never scored."
        ),
    },
    "usda_ers_ruca_2020_tracts": {
        "usage": "Use tract-level commuting patterns for geographic context.",
        "limitations": (
            "Raw RUCA codes alone cannot establish HRSA FORHP or Medicare rural eligibility. Check the specific "
            "program rules."
        ),
    },
    "usda_ers_ruca_2020_zips": {
        "usage": "Distinguish ZIP areas from post office points before matching voters.",
        "limitations": (
            "ZIP area joins can omit PO Box and General Delivery ZIPs and undercount voters in Indian Country "
            "and frontier communities."
        ),
    },
    "usda_ers_far_2020_zips": {
        "usage": "Compare remoteness levels across ZIP areas.",
        "limitations": (
            "ZIP area joins can omit PO Box and General Delivery ZIPs and undercount voters in Indian Country "
            "and frontier communities."
        ),
    },
    "usda_ers_farm_income": {
        "usage": "Check release_date and is_forecast before comparing years.",
        "limitations": "Treat 2025–2026 as ERS forecasts in this vintage. Later years stay flagged until reviewed.",
    },
    "usda_ers_sram_2025": {
        "usage": (
            "Use the Supplemental Nutrition Assistance Program (SNAP)–authorized Retailer Access Map (SRAM) to "
            "compare tract access."
        ),
        "limitations": "Distance to stores does not measure benefit redemption.",
    },
    "usda_fns_snap_retailers": {
        "usage": "Count authorized storefronts as of snapshot_date.",
        "limitations": "Store counts cannot measure redemption dollars. See 7 U.S.C. § 2018(c) on applicant information.",
    },
    "usda_rma_cause_of_loss_monthly": {
        "usage": "Use the Summary of Business for annual exposure.",
        "limitations": "Non-additive across months and perils within a crop year. Crop loss is not a worker heat measure.",
    },
    "fsis_mpi_establishments": {
        "usage": "Use establishment_key for lookup and fsis_est_number for valid inspection grants.",
        "limitations": (
            "Compare NAICS 3116 meatpacking by geography only. Shared ZIP codes cannot establish a common "
            "facility, owner or federal award."
        ),
    },
    "afida_foreign_land_county": {
        "usage": (
            "Compare reported interests by county, report year and investor country code. Match county vintages "
            "before joining."
        ),
        "limitations": (
            "Disclosures can include leases and partial interests. Reported acres can overlap. Values reflect "
            "filings, not current appraisals."
        ),
    },
    "usda_ers_poverty_area_2025": {
        "usage": (
            "Filter upstream_erratum_flag = false before rolling up to counties. Corrupt Connecticut tract "
            "county assignments keep county_fips_2022 NULL while preserving raw source text for audit."
        ),
        "limitations": (
            "Upstream September 2025 ERS Poverty Area Measures misassign most Connecticut tracts across "
            "Planning Regions; quarantined tracts cannot be joined to county tables via county_fips_2022."
        ),
    },
    "usda_ers_snap_policy": {
        "usage": (
            "Use for state-month SNAP administrative policy rules between January 1996 and December 2020 "
            "(series_end_month = 202012)."
        ),
        "limitations": (
            "Pre-2021 Historical Baseline Only (<= 202012). Do not extrapolate 2020 eligibility or "
            "reporting rules into later years."
        ),
    },
    "usda_rma_sob_county_crop": {
        "usage": (
            "Use insured_acres for acreage totals; it is populated only when quantity_type is Acres. "
            "Read indemnity_minus_producer_premium_usd alongside liability_amount_usd, "
            "producer_paid_premium_usd and loss_ratio. Filter on is_settled_crop_year."
        ),
        "limitations": (
            "Residual county codes 000, 998 and 999 lack a county match (county_fips_2020 "
            "and county_fips_2022 stay NULL). Connecticut switches from legacy counties to Planning Regions in 2024."
        ),
    },
    "usda_rma_county_year_summary": {
        "usage": (
            "Use for county-year crop insurance premiums, federal subsidies, indemnities, rolling 5- and "
            "10-year loss ratios, and leading cause of loss. Both windows require complete settled years through 2024."
        ),
        "limitations": (
            "Excludes non-acre commodities such as clams, trees, and vines from insured_acres. "
            "Residual codes 000, 998 and 999 do not map to a single county polygon. "
            "Rolling ratios require positive total premiums."
        ),
    },
    "usda_rd_mfh_tenant_summary": {
        "usage": (
            "Check is_k_suppressed before aggregating tenant demographics. Properties with fewer than 11 "
            "households suppress all demographic and income columns to NULL."
        ),
        "limitations": (
            "Two-sided k >= 11 disclosure control also suppresses individual small-tail cells on larger "
            "properties, so county sums of unsuppressed rows understate total Section 515/514 households."
        ),
    },
    "usda_fns_snap_state_monthly": {
        "usage": (
            "Check program_status before summing caseloads; Puerto Rico, American Samoa, and CNMI operate "
            "NAP block grants recorded as NULL rather than zero. Use agency_slug and fr_agency_id to track "
            "the Food and Nutrition Service (FNS) rebrand to Food and Nutrition Administration (FNA) "
            "in the Federal Register on 2026-06-24."
        ),
        "limitations": (
            "Covers monthly SNAP participation and issuance from official FNS workbooks; sub-state county "
            "caseloads are not reported in this series."
        ),
    },
    "dol_osha_farm_rider": {
        "usage": "Check the applicable annual appropriations law, maximum nonfamily workforce and temporary labor camp history.",
        "limitations": "The FY1977 reference describes a funding restriction. It does not decide jurisdiction or prove continuing authority for a later fiscal year.",
    },
    "dol_osha_inspections": {
        "usage": "Find inspected establishments and their reporting offices. Check the state plan before comparing enforcement.",
        "limitations": "Inspection counts depend on jurisdiction and funding limits. A farm industry code alone cannot establish an exemption.",
    },
    "dol_osha_ita_300a": {
        "usage": "Do not calculate unadjusted industry injury or fatality rates from unsuppressed rows alone.",
        "limitations": "Whole-row suppression for small establishments or outcome groups below 11 creates selection bias. It removes both cases and hours from rate calculations.",
    },
    "dol_osha_ita_cases": {
        "usage": "Compare broad injury codes within the selected case detail releases. The 2024 filing cycle includes 2023 incidents.",
        "limitations": "Designated higher hazard establishments with peak employment of at least 100 report details. Employer identifiers, narratives and exact dates are withheld.",
    },
    "dol_osha_sir": {
        "usage": "Review reported injuries by year and broad industry. Check federal reporting coverage before mapping them.",
        "limitations": "Comprehensive state plans generally fall outside federal reporting. Missing federal rows cannot establish zero injuries. Narratives and employer details are withheld.",
    },
    "dol_osha_state_plans": {
        "usage": "Check federal coverage of private sector employers before counting severe injury reports.",
        "limitations": "The matrix summarizes general jurisdiction. Check the applicable plan for historical boundaries, federal enclaves and industry exceptions.",
    },
    "dol_osha_violations": {
        "usage": "Compare initial and current penalties together with contest and abatement status.",
        "limitations": "Check deletion flags and order dates. A reduction alone does not establish a settlement or payment.",
    },
    "dol_legal_status_overlay": {
        "usage": "Filter by when a status took effect and when it was recorded. Check which parties and provisions the cited authority covers.",
        "limitations": "Selected events can overlap. An injunction may apply only to named parties or provisions. Check later orders and bulletins before relying on a rule.",
    },
    "dol_whd_debarments": {
        "usage": "Check dated H-2A and H-2B debarments and separate registered and revoked farm labor contractor records.",
        "limitations": "A missing entry cannot establish eligibility or revocation. Verify identity and dates against SAM exclusions. Redacted entries remain separate.",
    },
    "dol_whd_enforcement": {
        "usage": "Count affected workers once per case and report the back wages employers agreed to pay.",
        "limitations": "Statutory subsets overlap. The same person can appear in other cases. Agreed wages may remain uncollected. Findings dates describe the lookback period and recent observations may lag.",
    },
    "dol_oflc_h2a": {
        "usage": "Filter to certified determinations for historical certified slots. Compare the basic rate only within the reported pay unit. Keep positions on the case and consult additional worksites for itineraries.",
        "limitations": "Applications and certified positions differ from visas and unique workers. Payroll counts in the Census of Agriculture can include the same person on multiple farms. The primary county cannot allocate a mobile crew. Keep domestic Section 514 housing separate.",
    },
    "dol_oflc_h2b": {
        "usage": "Filter to certified determinations for historical certified slots. Compare the basic rate only within the reported pay unit. Keep positions on the case and consult additional worksites for itineraries.",
        "limitations": "Applications and certified positions differ from visas and unique workers. Payroll counts in the Census of Agriculture can include the same person on multiple farms. The primary county cannot allocate a mobile crew.",
    },
    "dol_oflc_lca": {
        "usage": "Count determinations by status. Requested positions cannot establish certified positions. Compare the basic rate only within the reported pay unit.",
        "limitations": "Applications and certified positions differ from visas and unique workers. Payroll counts in the Census of Agriculture can include the same person on multiple farms.",
    },
    "dol_oflc_perm": {
        "usage": "Count determinations by status. Requested positions cannot establish certified positions. Compare the basic rate only within the reported pay unit.",
        "limitations": "Applications and certified positions differ from visas and unique workers. Payroll counts in the Census of Agriculture can include the same person on multiple farms.",
    },
    "dol_oflc_worksites": {
        "usage": "Use a semi-join on program, fiscal year and case number to find cases present in a county.",
        "limitations": "Never sum case totals after expanding an itinerary. A worksite records presence only. Several worksites can share a county.",
    },
    "dol_olms_persuaders": {
        "usage": "Compare disclosed agreements, payments and receipts by form and reporting date.",
        "limitations": "A filing can contain several distinct entries. Count report totals once per filing. A shared employer name cannot prove a payment affected an election.",
    },
    "dol_olms_union_financials": {
        "usage": "Use report ID for a filing and file number for the organization. Select one applicable version for totals.",
        "limitations": "Covers LM-2 reports only. Smaller unions can use other forms. Personal contact and payee fields are excluded.",
    },
    "nlrb_case_members": {
        "usage": "Read each docket’s own reported disposition and join by lead case number for consolidated totals.",
        "limitations": "A filed charge is an allegation. Charging-party names and case captions are excluded. Consolidated members can have different outcomes.",
    },
    "nlrb_cases": {
        "usage": "Count leads once and inspect member dockets for their individual outcomes.",
        "limitations": "Filing a charge does not establish merit or liability. A missing lead has unknown disposition. No member outcome is transferred to the lead.",
    },
    "nlrb_elections": {
        "usage": "Review RC, RD and RM tallies by voting unit. Select one relevant tally per contest.",
        "limitations": "Revised tallies can replace earlier results. The first listed union may be one of several choices. A tally alone does not establish certification.",
    },
    "nlrb_gc_memos": {
        "usage": "Check rescission date and successor memorandum before citing guidance.",
        "limitations": "Active means explicitly active or unmarked on the selected index page when captured. Later actions and omitted pages can change this assessment.",
    },
    "usda_ams_cr4": {
        "usage": "Use one row per year, species and slaughter market.",
        "limitations": "Select a single market and basis. Shares measured in head, weight and purchase value have different denominators.",
    },
    "usda_ams_lmr": {
        "usage": "Use one row per report series, report date, section and market observation.",
        "limitations": "Match purchase categories by region, time and basis before comparing shares. Keep boxed beef cutouts separate from live animal prices.",
    },
    "usda_ams_market_news": {
        "usage": "Use one row per numeric report identifier, report date, section and market observation.",
        "limitations": "Compare prices only within matching commodities, units and grades. The API requires authorized access.",
    },
    "usda_cbo_farm_baseline": {
        "usage": "Use one row per Congressional Budget Office release, program and projected fiscal year.",
        "limitations": "Select one baseline vintage. Ten-year projections of commodity programs, crop insurance, conservation and SNAP differ from observed agency transactions.",
    },
    "usda_ers_meat_spreads": {
        "usage": "Use one row per year, period, series and unit.",
        "limitations": "Compare farm, wholesale and retail values on the same weight basis. Keep reported annual and monthly values separate.",
    },
    "usda_ers_rucc_2023": {
        "usage": "Use one row per county and geographic vintage.",
        "limitations": "Retain the Connecticut boundary vintage. This county classification cannot determine Medicare eligibility.",
    },
    "usda_ers_uic_2024": {
        "usage": "Use one row per county and geographic vintage.",
        "limitations": "Retain the Connecticut boundary vintage. This county classification cannot determine Medicare eligibility.",
    },
    "usda_fas_esr": {
        "usage": "Use one row per commodity, destination, marketing year, reporting week and unit.",
        "limitations": "Sales include cancellations. Shipments are flows. Outstanding sales are a balance that cannot be summed across weeks.",
    },
    "usda_fas_gats": {
        "usage": "Use one row per year, month, trading partner, direction, classification, commodity and unit.",
        "limitations": "Separate Harmonized System codes from bulk, intermediate and consumer-oriented categories. The groupings can describe the same trade.",
    },
    "usda_fas_psd": {
        "usage": "Use one row per commodity, country, marketing year, release year and month, attribute and unit.",
        "limitations": "Select one release before comparing production, consumption or ending stocks. Country marketing calendars and measurement units differ.",
    },
    "usda_fsa_578": {
        "usage": "Use one row per county, crop year, crop, type, use and irrigation practice.",
        "limitations": "Use planted acres alone as the denominator for matched insured acreage. Failed acres can overlap planted acres. Require a reviewed crop crosswalk.",
    },
    "usda_fsa_arc_plc": {
        "usage": "Use one row per county, program year, election, crop, subcounty, yield designation and unit.",
        "limitations": "Keep county and individual elections separate. Base acres measure enrollment. Benchmark yields, revenues and payment rates use the reported crop basis.",
    },
    "usda_fsa_crp": {
        "usage": "Use one row per county, program year and optional contract expiration year.",
        "limitations": "Sum expirations by expiration year. Count county stocks once. The 25 percent screen uses reported cropland and does not establish a statutory violation.",
    },
    "usda_fsa_crp_cap": {
        "usage": "Use one row per county and program year with county stocks.",
        "limitations": "Check the share once per county even when the expiration schedule repeats the stock. This screening threshold ignores exemptions and waivers.",
    },
    "usda_fsa_payments": {
        "usage": "Use one row per county, program year, program and payment category.",
        "limitations": (
            "Small groups and additional cells across categories, programs and counties are withheld. "
            "Customer counts overlap and cannot be added across cells."
        ),
    },
    "usda_nrcs_backlog": {
        "usage": "Use one row per state or county, fiscal year, program and funding source.",
        "limitations": "Select a single geographic level. Unfunded applications do not measure unique producers.",
    },
    "usda_nrcs_practices": {
        "usage": "Use one row per county, fiscal year, program, practice, funding source and unit.",
        "limitations": "Compare livestock waste and digester practices separately from soil, water and buffer practices. Activity acres can overlap. Use public aggregates only.",
    },
    "usda_rd_community_facilities": {
        "usage": "Use one row per Assistance Listing 10.766 award and transaction.",
        "limitations": "Compare hospitals, other health services, municipal facilities and emergency services separately. Loan face value describes principal even after repayment. It does not measure current debt.",
    },
    "usda_rd_reconnect_pfsa": {
        "usage": "Use one row per approved service polygon, intersected tract and boundary year.",
        "limitations": "The protected borrower layer describes historical approved areas. Positive overlap does not establish construction, current service or adoption.",
    },
    "usda_rus_electric_awards": {
        "usage": "Use one row per electric program award and transaction.",
        "limitations": "Separate traditional electric financing, New ERA and PACE. An unsplit obligation cannot be classified as a grant. Avoid stacking overlapping award lists.",
    },
    "usda_rus_service_areas": {
        "usage": "Use one row per borrower, utility, intersected county and boundary year.",
        "limitations": "Use the territory to locate service. Do not allocate a borrower’s full financing to every county served.",
    },
    "usda_coa_county_core": {
        "usage": (
            "Check is_suppressed and value_sentinel before aggregating; NASS (D) disclosure-suppressed cells "
            "stay NULL in value_num (never zero) with deterministic Yi interval bounds in bounds_lb/bounds_ub "
            "when published size-class operation counts exist. Join to Census ACS counties strictly on "
            "non-null county_fips_2020 (never county_geo_key)."
        ),
        "limitations": (
            "Alaska NASS Agricultural Areas (ak_ag:02xxx) and Puerto Rico Agricultural Regions (pr_ag:72001..72008) "
            "do not correspond to Census boroughs or municipios and keep county_fips_2020 NULL. Connecticut uses "
            "legacy 2020 counties; 2012 introduced capture-recapture coverage adjustment (coa_methodology_era). "
            "Check macdonald_top_bin_basis for the county or state mean or the 2,000-acre lower bound. "
            f"{_COA_LABOR_AND_EASEMENTS}"
        ),
    },
    "usda_coa_cd118_profiles": {
        "usage": (
            "Join on 4-character cd_geoid_118 for 118th Congress district farm profiles. Distinguish "
            "value_sentinel='blank_zero' (NASS explicit blank-represents-zero convention, value_num=0.0) "
            "from (D) disclosure suppression (value_num=NULL)."
        ),
        "limitations": (
            "Modeled estimates for 435 voting districts. AL, GA, LA, NC and NY boundaries were superseded by "
            "redistricting. Check is_retrojected_boundary_state=true."
        ),
    },
    "usda_coa_producer_demographics": {
        "usage": (
            "Segment longitudinal analyses by producer_unit_basis: 2002-2012 report principal_operators while "
            "2017-2022 report all_producers (up to four producers per farm). Join Census ACS strictly on "
            "non-null county_fips_2020."
        ),
        "limitations": (
            "Race and ethnicity categories follow the OMB SPD 15 1997 vintage (race_schema_vintage='spd15_1997'). "
            "Alaska and Puerto Rico NASS areas keep county_fips_2020 NULL; (D) suppressed cells remain NULL."
        ),
    },
    "usda_coa_livestock_concentration": {
        "usage": (
            "Use is_suppressed alongside bounds_lb/bounds_ub (Yi deterministic bounds) when analyzing "
            "county livestock headcount concentration; large_tier_threshold_desc documents the species-specific "
            "large-operation cutoff."
        ),
        "limitations": (
            "NASS large-tier cutoffs differ from EPA Large CAFO (concentrated animal feeding operation) thresholds "
            "under 40 CFR § 122.23(b)(4). Annual poultry sales measure flow. Inventory counts birds on a date. "
            "County livestock headcounts are frequently disclosure-suppressed (D) in concentrated counties. "
            "Do not substitute zero for NULL. Alaska and Puerto Rico NASS areas keep county_fips_2020 NULL."
        ),
    },
    "usda_coa_state_series": {
        "usage": (
            "Filter by census_year and check coa_methodology_era (2002_2007_pre_cr vs 2012_2022_capture_recapture) "
            "and nass_model_era before comparing across Census vintages; state_fips='00' records U.S. national totals."
        ),
        "limitations": (
            "2012 capture-recapture coverage adjustment creates a structural series break against 2002 and 2007. "
            f"Demographic rows reflect OMB SPD 15 1997 categories. {_COA_LABOR_AND_EASEMENTS}"
        ),
    },
    "usda_coa_suppression_ledger": {
        "usage": (
            "Inspect suppressed_county_share, suppressed_farm_share, and suppressed_value_share (Yi et al. 2021) "
            "before interpreting county-level Census of Agriculture averages or rankings."
        ),
        "limitations": (
            "Summarizes county-level (D) disclosure suppression against state totals excluding NASS 998/999 "
            "combined-other residuals; bounds_coverage_share reports the fraction of suppressed counties with "
            "deterministic interval bounds."
        ),
    },
}

_LOOKUP_KEYS: tuple[_LookupKeySpec, ...] = (
    *({
        "dataset": table,
        "fields": list(columns),
        "cardinality": "partial",
        "meaning": epa_catalog.GUIDANCE[table]["usage"],
    } for table, columns in epa_catalog.IDENTITY.items()),
    *(
        {"dataset": table, "fields": [key], "cardinality": "one-to-many", "meaning": meaning}
        for table, key, meaning in (
            ("dol_osha_violations", "activity_nr", "An OSHA inspection can have multiple citations."),
            ("dol_whd_debarments", "program", "Program entries can differ in status and applicable period."),
            ("dol_legal_status_overlay", "instrument_id", "Orders can differ by date, parties and provision."),
            ("dol_oflc_worksites", "case_number", "Additional sites indicate presence. Count workers on cases only."),
            ("dol_olms_persuaders", "file_number", "A filer can submit multiple reports."),
            ("dol_olms_union_financials", "file_number", "A filer can submit multiple years and amendments."),
            ("nlrb_case_members", "lead_case_number", "Each member retains its own procedural stage."),
            ("nlrb_elections", "case_number", "A docket can have multiple units and revised tallies."),
        )
    ),
    {
        "dataset": "oira_reviews",
        "fields": ["rin"],
        "cardinality": "one-to-many",
        "meaning": "A Regulation Identifier Number (RIN) may undergo multiple OIRA reviews across stages or resubmissions.",
    },
    {
        "dataset": "grants_opportunity_observations",
        "fields": ["opportunity_number"],
        "cardinality": "one-to-many",
        "meaning": "A Grants.gov funding opportunity number (e.g. CMS-RHT-26-001) appears across daily snapshots and revisions.",
    },
    {
        "dataset": "usaspending_awards",
        "fields": ["award_key"],
        "cardinality": "one-to-many",
        "meaning": "USAspending generated award key within the declared agency/FY archive scope (may repeat across archive snapshots).",
    },
    {
        "dataset": "usaspending_transactions",
        "fields": ["award_key"],
        "cardinality": "one-to-many",
        "meaning": "Find prime actions across fiscal years. Include archive_sha256 to match a single award summary.",
    },
    {
        "dataset": "usaspending_subawards",
        "fields": ["parent_award_key"],
        "cardinality": "one-to-many",
        "meaning": "Find first-tier reports for a prime award across fiscal years.",
    },
    {
        "dataset": "usaspending_transactions",
        "fields": ["recipient_uei"],
        "cardinality": "partial",
        "meaning": "Recipient Unique Entity Identifier (UEI) when populated; joins to SAM.gov entities.",
    },
    {
        "dataset": "usaspending_recipients",
        "fields": ["uei"],
        "cardinality": "partial",
        "meaning": "Unique Entity Identifier (UEI) linking recipient rollups to SAM.gov registrations (nullable and may span parent/child levels).",
    },
    {
        "dataset": "docket_daily_comment_volume",
        "fields": ["docket_id"],
        "cardinality": "one-to-many",
        "meaning": "Filter on a docket identifier and sort by day to read its UTC posting history.",
    },
    {
        "dataset": "nominations",
        "fields": ["nomination_id"],
        "cardinality": "one-to-many",
        "meaning": "Canonical lowercase nomination key ({congress}-pn-{number}[-{part}], e.g. 114-pn-230-1); multiple rows record observed Congress.gov revisions.",
    },
    {
        "dataset": "nominations",
        "fields": ["citation"],
        "cardinality": "one-to-many",
        "meaning": "Congress.gov display citation with part suffix (e.g. PN230-2); pair with congress to identify one nomination.",
    },
    {
        "dataset": "press_releases",
        "fields": ["bill_id"],
        "cardinality": "partial",
        "meaning": "Regex-inferred congressional bill_id candidate matched from Appropriations press-release title or excerpt text (nullable; not an official committee citation).",
    },
    {
        "dataset": "scorecards",
        "fields": ["publisher_id"],
        "cardinality": "one-to-many",
        "meaning": "Stable scorecard publisher identifier (e.g. 'lcv', 'cpac', 'afl_cio'); verify published IDs in scorecard-publishers for the live release.",
    },
    {
        "dataset": "scorecards",
        "fields": ["series_id"],
        "cardinality": "one-to-many",
        "meaning": "Publisher scorecard series continuity identifier grouping multiple editions over time.",
    },
    {
        "dataset": "scorecard_member_ratings",
        "fields": ["scorecard_id"],
        "cardinality": "one-to-many",
        "meaning": "Published scorecard edition identifier (e.g. 'lcv:2025'); verify available live editions in scorecards first.",
    },
    {
        "dataset": "scorecard_member_links",
        "fields": ["bioguide_id"],
        "cardinality": "partial",
        "meaning": "Exact resolved congressional BioGuide member identifier (NULL when unresolved, ambiguous, or conflicting).",
    },
    {
        "dataset": "scorecard_action_comparisons",
        "fields": ["scorecard_id"],
        "cardinality": "one-to-many",
        "meaning": "Published scorecard edition identifier linking action comparisons back to scorecards.",
    },
    {
        "dataset": "scorecard_action_comparisons",
        "fields": ["bioguide_id"],
        "cardinality": "partial",
        "meaning": "Exact resolved congressional BioGuide member identifier when identity resolution succeeded.",
    },
    {
        "dataset": "fsis_mpi_establishments",
        "fields": ["fsis_est_number"],
        "cardinality": "partial",
        "meaning": "Canonical FSIS facility grant number. Quarantined identifiers remain NULL.",
    },
    {
        "dataset": "afida_foreign_land_county",
        "fields": ["county_fips"],
        "cardinality": "one-to-many",
        "meaning": "County FIPS across investor country codes for the reporting year.",
    },
    {
        "dataset": "usda_ers_county_typology_2025",
        "fields": ["county_fips"],
        "cardinality": "one-to-many",
        "meaning": "Five-digit county or Connecticut Planning Region FIPS sorted for direct block lookup; pair with geo_vintage.",
    },
    {
        "dataset": "usda_ers_ruca_2020_tracts",
        "fields": ["county_fips_2023"],
        "cardinality": "partial",
        "meaning": "Five-digit 2023/2022-modern county or Connecticut Planning Region FIPS linking tracts to Census ACS counties (NULL on water/N/A tracts).",
    },
    {
        "dataset": "usda_rma_county_year_summary",
        "fields": ["county_fips"],
        "cardinality": "one-to-many",
        "meaning": "Five-digit county FIPS (including residual codes 000, 998 and 999) sorted for direct county-year crop insurance lookup.",
    },
    {
        "dataset": "usda_rd_mfh_active_projects",
        "fields": ["county_fips"],
        "cardinality": "one-to-many",
        "meaning": "Five-digit county FIPS sorted for direct lookup of active Section 515/514 multifamily housing properties.",
    },
    {
        "dataset": "usda_rd_mfh_active_projects",
        "fields": ["project_mfis_id"],
        "cardinality": "one-to-many",
        "meaning": "Canonical USDA RD Multifamily Information System property key linking active, exit, transfer, and tenant tables.",
    },
    {
        "dataset": "usda_fns_snap_state_monthly",
        "fields": ["state_fips"],
        "cardinality": "one-to-many",
        "meaning": "Two-digit state/territory FIPS ('00' for U.S. total) sorted for monthly SNAP participation and benefit lookup.",
    },
    {
        "dataset": "usda_fns_snap_retailers",
        "fields": ["county_fips"],
        "cardinality": "one-to-many",
        "meaning": "Five-digit county FIPS ('00000' if unresolved) sorted for direct lookup of SNAP-authorized food retailers.",
    },
    {
        "dataset": "usda_ams_cr4",
        "fields": ["record_key"],
        "cardinality": "one-to-many",
        "meaning": "Look up a single year, species and slaughter market in Packers and Stockyards four-firm concentration.",
    },
    {
        "dataset": "usda_ams_lmr",
        "fields": ["record_key"],
        "cardinality": "one-to-many",
        "meaning": "Look up a single report series, report date, section and market observation in AMS Livestock Mandatory Reporting.",
    },
    {
        "dataset": "usda_ams_market_news",
        "fields": ["record_key"],
        "cardinality": "one-to-many",
        "meaning": "Look up a single numeric report identifier, report date, section and market observation in AMS My Market News.",
    },
    {
        "dataset": "usda_cbo_farm_baseline",
        "fields": ["record_key"],
        "cardinality": "one-to-many",
        "meaning": "Look up a single Congressional Budget Office release, program and projected fiscal year in CBO mandatory agriculture and nutrition baseline.",
    },
    {
        "dataset": "usda_ers_meat_spreads",
        "fields": ["record_key"],
        "cardinality": "one-to-many",
        "meaning": "Look up a single year, period, series and unit in ERS meat prices and spreads.",
    },
    {
        "dataset": "usda_ers_rucc_2023",
        "fields": ["county_fips"],
        "cardinality": "one-to-many",
        "meaning": "Look up a single county and geographic vintage in Rural-Urban Continuum Codes.",
    },
    {
        "dataset": "usda_ers_uic_2024",
        "fields": ["county_fips"],
        "cardinality": "one-to-many",
        "meaning": "Look up a single county and geographic vintage in Urban Influence Codes.",
    },
    {
        "dataset": "usda_fas_esr",
        "fields": ["record_key"],
        "cardinality": "one-to-many",
        "meaning": "Look up a single commodity, destination, marketing year, reporting week and unit in FAS weekly export sales.",
    },
    {
        "dataset": "usda_fas_gats",
        "fields": ["record_key"],
        "cardinality": "one-to-many",
        "meaning": "Look up a single year, month, trading partner, direction, classification, commodity and unit in FAS monthly agricultural trade.",
    },
    {
        "dataset": "usda_fas_psd",
        "fields": ["record_key"],
        "cardinality": "one-to-many",
        "meaning": "Look up a single commodity, country, marketing year, release year and month, attribute and unit in FAS production, supply and distribution.",
    },
    {
        "dataset": "usda_fsa_578",
        "fields": ["record_key"],
        "cardinality": "one-to-many",
        "meaning": "Look up a single county, crop year, crop, type, use and irrigation practice in FSA reported crop acreage.",
    },
    {
        "dataset": "usda_fsa_arc_plc",
        "fields": ["record_key"],
        "cardinality": "one-to-many",
        "meaning": "Look up a single county, program year, election, crop, subcounty, yield designation and unit in FSA Agriculture Risk Coverage and Price Loss Coverage.",
    },
    {
        "dataset": "usda_fsa_crp",
        "fields": ["record_key"],
        "cardinality": "one-to-many",
        "meaning": "Look up a single county, program year and optional contract expiration year in FSA Conservation Reserve Program acreage.",
    },
    {
        "dataset": "usda_fsa_crp_cap",
        "fields": ["record_key"],
        "cardinality": "one-to-many",
        "meaning": "Look up a single county and program year with county stocks in CRP county cropland screen.",
    },
    {
        "dataset": "usda_fsa_payments",
        "fields": ["record_key"],
        "cardinality": "one-to-many",
        "meaning": "Look up a single county, program year, program and payment category in FSA farm program payments.",
    },
    {
        "dataset": "usda_nrcs_backlog",
        "fields": ["record_key"],
        "cardinality": "one-to-many",
        "meaning": "Look up a single state or county, fiscal year, program and funding source in NRCS conservation application backlog.",
    },
    {
        "dataset": "usda_nrcs_practices",
        "fields": ["record_key"],
        "cardinality": "one-to-many",
        "meaning": "Look up a single county, fiscal year, program, practice, funding source and unit in NRCS conservation practice summaries.",
    },
    {
        "dataset": "usda_rd_community_facilities",
        "fields": ["record_key"],
        "cardinality": "one-to-many",
        "meaning": "Look up a single Assistance Listing 10.766 award and transaction in RD Community Facilities financing.",
    },
    {
        "dataset": "usda_rd_reconnect_pfsa",
        "fields": ["record_key"],
        "cardinality": "one-to-many",
        "meaning": "Look up a single approved service polygon, intersected tract and boundary year in Approved ReConnect service areas.",
    },
    {
        "dataset": "usda_rus_electric_awards",
        "fields": ["record_key"],
        "cardinality": "one-to-many",
        "meaning": "Look up a single electric program award and transaction in Rural Utilities Service electric financing.",
    },
    {
        "dataset": "usda_rus_service_areas",
        "fields": ["record_key"],
        "cardinality": "one-to-many",
        "meaning": "Look up a single borrower, utility, intersected county and boundary year in Rural electric service territories.",
    },
    {
        "dataset": "usda_coa_county_core",
        "fields": ["county_geo_key"],
        "cardinality": "one-to-many",
        "meaning": "Non-colliding lowercase NASS county/ag-area key (5-digit county FIPS, ak_ag:02xxx, or pr_ag:7200x) sorted for direct Census of Agriculture lookup.",
    },
    {
        "dataset": "usda_coa_cd118_profiles",
        "fields": ["cd_geoid_118"],
        "cardinality": "one-to-many",
        "meaning": "Four-character 118th U.S. Congressional District GEOID sorted for direct lookup of NASS Congressional District agricultural profiles.",
    },
    {
        "dataset": "usda_coa_producer_demographics",
        "fields": ["county_geo_key"],
        "cardinality": "one-to-many",
        "meaning": "Non-colliding lowercase NASS county/ag-area key sorted for direct lookup of producer demographic breakdowns.",
    },
    {
        "dataset": "usda_coa_livestock_concentration",
        "fields": ["county_geo_key"],
        "cardinality": "one-to-many",
        "meaning": "Non-colliding lowercase NASS county/ag-area key sorted for direct lookup of species headcount and large-tier concentration metrics.",
    },
    {
        "dataset": "usda_coa_state_series",
        "fields": ["state_fips"],
        "cardinality": "one-to-many",
        "meaning": "Two-digit state/territory FIPS ('00' for U.S. national total) sorted for longitudinal Census of Agriculture lookup.",
    },
    {
        "dataset": "usda_coa_suppression_ledger",
        "fields": ["state_fips"],
        "cardinality": "one-to-many",
        "meaning": "Two-digit state/territory FIPS sorted for direct lookup of county-level (D) disclosure suppression diagnostics.",
    },
)


#: Tables whose rows only say that one thing goes with another. The viewer shows them inside the
#: connections of the tables they join, not in the list of datasets.
LINKING_TAG = "kind:linking"
LINKING_TABLES = frozenset({
    "agenda_item_proceedings",
    "bill_vote_references",
    "court_docket_groups",
    "federal_register_docket_candidates",
    "fr_docket_links",
    "house_disclosure_amendment_links",
    "irs527_eains",
    "member_vote_terms",
    "person_identity_decisions",
    "rule_targets",
    "scorecard_item_links",
    "scorecard_member_links",
})


_IRS_527_DISCLOSURE_TABLES = frozenset({
    "irs527_form8871",
    "irs527_form8872",
    "irs527_contributions",
    "irs527_expenditures",
    "irs527_directors",
    "irs527_related_entities",
    "irs527_eains",
})
_IRS_527_PUBLIC_INSPECTION_NOTICE = (
    "26 U.S.C. § 6104 governs public inspection of IRS Section 527 notices and reports (Forms 8871/8872). "
    "Public inspection alone does not confer redistribution rights; redistribution remains restricted pending "
    "source terms and privacy review."
)
_FEC_STATUTORY_MARKERS = ("52 U.S.C. § 30111(a)(4)", "11 CFR § 104.15")
_FINANCIAL_DISCLOSURE_ALIASES = frozenset({
    *(name.replace("_", "-") for name in odcs_contracts.FAMILY_TABLES["executive-disclosures"]),
    "house-disclosure-amendment-links", "house-disclosure-filings", "house-disclosure-pages",
    "house-disclosure-reports", "house-disclosure-transactions",
    "senate-disclosure-reports", "senate-disclosure-transactions",
})
_PROJECT_RESTRICTION_ALIASES = frozenset({"irs527-contributions"})
_PROJECT_RESTRICTION_PREFIX = "Project restriction on IRS § 527 donor lists."
_DATASET_ID_PREFIX = "urn:spicy-regs:dataset:"


@cache
def _table_data_quality() -> dict[str, str]:
    """Keep table warnings and reviewed redistribution holds together in catalog limitations."""
    meta, _ = odcs_contracts.load_table_metadata()
    result: dict[str, str] = {}
    for table_name, entry in meta.items():
        if not isinstance(entry, Mapping):
            continue
        for note in ("limitations", "data_quality"):
            text = entry.get(note)
            if isinstance(text, str) and text.strip():
                result[table_name] = _append_section(result.get(table_name), text)
    # spicygov.discovery.json records unresolved redistribution clearance as an unknown.
    # Read the pinned review so a missing exception cannot silently become permission.
    for record in publisher_terms._review()["records"]:
        target = record["target"]
        name = target["definition"]["object"]
        if target["datasetId"] != _DATASET_ID_PREFIX + _normalize_dataset_alias(name):
            raise ValueError(f"Discovery target differs from table {name}")
        if "discoveryHold" in record:
            raise ValueError(f"Review the new discoveryHold format for {name}")
        for unknown in record.get("unknowns", ()):
            reason = unknown["reason"].strip()
            if not reason or unknown["fact"] != "Redistribution clearance":
                raise ValueError(f"Unrecognized discovery restriction for {name}")
            result[name] = _append_section(result.get(name), f"Redistribution clearance is unresolved. {reason}")
    return result


@cache
def _statutory_usage_notices() -> dict[str, tuple[str, ...]]:
    """Select reviewed usage notices for FEC, IRS 527 and financial disclosures."""
    review = publisher_terms._review()
    by_alias: dict[str, tuple[str, ...]] = {}
    for record in review.get("records", ()):
        if not isinstance(record, Mapping):
            continue
        target = record.get("target")
        dataset_id = target.get("datasetId") if isinstance(target, Mapping) else None
        if not isinstance(dataset_id, str) or not dataset_id.startswith(_DATASET_ID_PREFIX):
            continue
        alias = dataset_id.removeprefix(_DATASET_ID_PREFIX)
        labels: list[str] = []
        for term in record.get("terms", ()):
            label = term.get("label") if isinstance(term, Mapping) else None
            if not isinstance(label, str):
                continue
            clean = label.strip()
            if not clean or clean in labels:
                continue
            if alias in _PROJECT_RESTRICTION_ALIASES:
                if clean.startswith(_PROJECT_RESTRICTION_PREFIX):
                    labels.append(clean)
            elif alias in _FINANCIAL_DISCLOSURE_ALIASES and clean.startswith("5 U.S.C. § 13107(c)."):
                labels.append(clean)
            elif any(marker in clean for marker in _FEC_STATUTORY_MARKERS):
                labels.append(clean)
        if labels:
            by_alias[alias] = tuple(labels)
    return by_alias


def _append_section(existing: Any, addition: str) -> str:
    """Append ``addition`` separated by a blank line unless empty or already present."""
    clean = addition.strip()
    base = existing.strip() if isinstance(existing, str) else ""
    if not clean:
        return base
    if not base:
        return clean
    if clean in base:
        return base
    return f"{base}\n\n{clean}"


def _table_contract_for_ddk(table: CollectedTable) -> dict[str, Any]:
    """Attach scope guidance, data-quality warnings, and statutory notices; strip ODCS boilerplate."""
    base_desc = table.contract.get("description")
    desc: dict[str, Any] = dict(base_desc) if isinstance(base_desc, Mapping) else {}
    purpose = desc.get("purpose")
    if isinstance(purpose, str) and purpose.startswith("Deterministic ODCS "):
        schema_desc = table.schema_obj.get("description")
        if isinstance(schema_desc, str) and schema_desc.strip():
            desc["purpose"] = schema_desc.strip()
        else:
            desc.pop("purpose", None)
    usage = desc.get("usage")
    if isinstance(usage, str) and usage.startswith("Verify Parquet Arrow schema parity"):
        desc.pop("usage", None)
    guidance = _TABLE_SCOPE_GUIDANCE.get(table.table_name)
    if guidance:
        desc.update(guidance)
    data_quality = _table_data_quality().get(table.table_name)
    if data_quality:
        updated_limits = _append_section(desc.get("limitations"), data_quality)
        if updated_limits:
            desc["limitations"] = updated_limits
    alias = _normalize_dataset_alias(table.table_name)
    for notice in _statutory_usage_notices().get(alias, ()):
        desc["limitations"] = _append_section(desc.get("limitations"), notice)
        updated_usage = _append_section(desc.get("usage"), notice)
        if updated_usage:
            desc["usage"] = updated_usage
    if table.table_name in _IRS_527_DISCLOSURE_TABLES:
        desc["limitations"] = _append_section(desc.get("limitations"), _IRS_527_PUBLIC_INSPECTION_NOTICE)
        updated_usage = _append_section(desc.get("usage"), _IRS_527_PUBLIC_INSPECTION_NOTICE)
        if updated_usage:
            desc["usage"] = updated_usage
    contract = {**table.contract, "schema": [table.schema_obj]}
    if desc:
        contract["description"] = desc
    else:
        contract.pop("description", None)
    if table.table_name in LINKING_TABLES:
        contract["tags"] = [*(contract.get("tags") or ()), LINKING_TAG]
    return contract


_READ_PRESETS: tuple[_ReadPreset, ...] = (
    {
        "id": "november-2026-proposed-rules",
        "dataset": "federal_register",
        "title": "Proposed rules published in November 2026",
        "columns": ["document_number", "publication_date", "title"],
        "filters": [
            {"column": "document_type", "op": "eq", "value": "Proposed Rule"},
            {"column": "publication_date", "op": "gte", "value": "2026-11-01"},
            {"column": "publication_date", "op": "lt", "value": "2026-12-01"},
        ],
        "sort": [
            {"column": "publication_date", "direction": "desc"},
            {"column": "document_number", "direction": "asc"},
        ],
        "limit": 25,
    },
    {
        "id": "recently-finalized-rulemakings",
        "dataset": "rulemaking_lifecycles",
        "title": "Recently finalized rulemakings",
        "columns": ["proceeding_id", "agency_code", "proposal_date", "final_date", "duration_days"],
        "filters": [{"column": "outcome", "op": "eq", "value": "final"}],
        "sort": [
            {"column": "final_date", "direction": "desc"},
            {"column": "proceeding_id", "direction": "asc"},
        ],
        "limit": 25,
    },
    {
        "id": "recent-register-docket-links",
        "dataset": "fr_docket_links",
        "title": "Recent Federal Register documents linked to a docket",
        "columns": ["publication_date", "document_number", "docket_id", "title", "link_source"],
        "sort": [
            {"column": "publication_date", "direction": "desc"},
            {"column": "document_number", "direction": "asc"},
            {"column": "docket_id", "direction": "asc"},
        ],
        "limit": 25,
    },
    {
        "id": "recent-nominations",
        "dataset": "nominations",
        "title": "Recent Congress.gov presidential nominations",
        "columns": ["nomination_id", "citation", "congress", "organization", "received_date", "latest_action_date"],
        "sort": [
            {"column": "received_date", "direction": "desc"},
            {"column": "nomination_id", "direction": "asc"},
        ],
        "limit": 25,
    },
    {
        "id": "recent-grants-opportunities",
        "dataset": "grants_opportunity_observations",
        "title": "Recent Grants.gov funding opportunity notices",
        "columns": ["snapshot_date", "opportunity_number", "agency_code", "title", "close_date"],
        "sort": [
            {"column": "snapshot_date", "direction": "desc"},
            {"column": "opportunity_number", "direction": "asc"},
        ],
        "limit": 25,
    },
    {
        "id": "top-usaspending-recipients",
        "dataset": "usaspending_recipients",
        "title": "Top trailing-12-month federal award recipients",
        "columns": ["recipient_id", "uei", "name", "recipient_level", "total_award_amount"],
        "sort": [
            {"column": "total_award_amount", "direction": "desc"},
            {"column": "recipient_id", "direction": "asc"},
        ],
        "limit": 25,
    },
    {
        "id": "oira-pending-reviews",
        "dataset": "oira_reviews",
        "title": "Rules currently pending OIRA EO 12866 review",
        "columns": ["rin", "agency_code", "title", "stage", "received_date"],
        "filters": [{"column": "review_status", "op": "eq", "value": "Under Review"}],
        "sort": [
            {"column": "received_date", "direction": "desc"},
            {"column": "rin", "direction": "asc"},
        ],
        "limit": 25,
    },
    {
        "id": "recent-appropriations-press-releases",
        "dataset": "press_releases",
        "title": "Recent House & Senate Appropriations press releases",
        "columns": ["pub_date_instant", "chamber", "title", "bill_id", "link"],
        "sort": [
            {"column": "pub_date_instant", "direction": "desc"},
            {"column": "release_id", "direction": "asc"},
        ],
        "limit": 25,
    },
    {
        "id": "scorecard-publishers-directory",
        "dataset": "scorecard_publishers",
        "title": "Verified scorecard publishers in the live release",
        "columns": ["publisher_id", "name", "abbreviation", "homepage_url"],
        "sort": [{"column": "publisher_id", "direction": "asc"}],
        "limit": 50,
    },
    {
        "id": "published-scorecard-editions",
        "dataset": "scorecards",
        "title": "Published congressional scorecard editions (e.g. lcv:2025)",
        "columns": ["scorecard_id", "publisher_id", "publisher_name_text", "year_text", "title"],
        "sort": [
            {"column": "year_text", "direction": "desc"},
            {"column": "scorecard_id", "direction": "asc"},
        ],
        "limit": 25,
    },
)


def classify_table_layer(
    table_name: str,
    *,
    require_explicit: bool = False,
) -> TableLayerClassification:
    """Return the audited L0–L4 layer, role, and origin classification for a bridge table."""
    found = TABLE_LAYERS.get(table_name)
    if found is not None:
        return found
    if require_explicit:
        raise BridgeError(f"Table {table_name!r} is missing from TABLE_LAYERS")
    return _SOURCE_LAYER

_DDK_INSTALL_HINT = (
    "Optional dependency 'data-design-kit' (ddk) is not installed. "
    "Install the optional 'ddk-bridge' dependency group "
    "(e.g. `uv sync --group ddk-bridge` or `uv run --group ddk-bridge ...`) "
    "to use spicy_regs.ddk_bridge."
)


class BridgeError(RuntimeError):
    """Raised when DDK bridge collection, validation, or policy enforcement fails."""


class _FallbackCatalogError(RuntimeError):
    """Fallback error matching ``ddk.catalog_access.CatalogError`` when ``ddk`` is absent."""

    def __init__(self, code: str, message: str):
        super().__init__(f"{code}: {message}")
        self.code = code
        self.message = message


def _catalog_error_cls() -> type[Exception]:
    try:
        mod = importlib.import_module("ddk.catalog_access")
        err = getattr(mod, "CatalogError", None)
        if isinstance(err, type) and issubclass(err, Exception):
            return err
    except ImportError:
        pass
    return _FallbackCatalogError


def _catalog_error(code: str, message: str) -> Exception:
    return _catalog_error_cls()(code, message)


def _load_ddk_publication() -> Any:
    """Lazily import ``ddk.publication``, raising ``ImportError`` with an install hint if absent."""
    try:
        mod = importlib.import_module("ddk.publication")
    except ImportError as exc:
        raise ImportError(_DDK_INSTALL_HINT) from exc
    required = (
        "RemoteDestination",
        "ExternalParquetObjectSpec",
        "ExternalTableSpec",
        "build_external_generation_bundle",
        "dry_run_remote_publication",
        "publish_and_verify_remote_publication",
        "verify_http_consumer_readback",
    )
    missing = [name for name in required if not hasattr(mod, name)]
    if missing:
        raise ImportError(
            f"Installed ddk.publication is missing required bridge APIs ({', '.join(missing)}). {_DDK_INSTALL_HINT}"
        )
    return mod


def _load_ddk_federation() -> Any:
    """Lazily import ``ddk.federation``, raising ``ImportError`` with an install hint if absent."""
    try:
        mod = importlib.import_module("ddk.federation")
    except ImportError as exc:
        raise ImportError(_DDK_INSTALL_HINT) from exc
    if not callable(getattr(mod, "is_federation_asset_key", None)):
        raise ImportError(
            f"Installed ddk.federation is missing required API is_federation_asset_key. {_DDK_INSTALL_HINT}"
        )
    return mod


def ddk_bridge_available() -> bool:
    """Return True when the optional ``data-design-kit`` bridge APIs are importable."""
    try:
        _load_ddk_publication()
    except ImportError:
        return False
    return True


def _safe_rel_path(value: str, *, label: str = "key", allow_equals: bool = True) -> str:
    if not isinstance(value, str) or not value or value.startswith("/") or "\\" in value:
        raise ValueError(f"Unsafe {label}: {value!r}")
    pattern = _SAFE_PART_WITH_EQ_RE if allow_equals else _SAFE_PART_RE
    parts = value.split("/")
    if any(not part or part in {".", ".."} or not pattern.fullmatch(part) for part in parts):
        raise ValueError(f"Unsafe {label} segment in {value!r}")
    return "/".join(parts)


def validate_bridge_prefix(prefix: str) -> str:
    """Validate that the bridge write prefix is isolated outside existing live R2 prefixes."""
    clean = _safe_rel_path(prefix.strip("/"), label="bridge_prefix", allow_equals=False)
    top = clean.split("/", 1)[0]
    if top in _RESERVED_WRITE_PREFIXES or clean.lower().endswith(".parquet"):
        raise ValueError(
            f"bridge_prefix {clean!r} must be isolated outside reserved prefixes {sorted(_RESERVED_WRITE_PREFIXES)!r}"
        )
    return clean


def _is_loopback_ip(ip_obj: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    mapped = getattr(ip_obj, "ipv4_mapped", None)
    if mapped is not None:
        return _is_loopback_ip(mapped)
    return bool(ip_obj.is_loopback)


def _is_disallowed_ip(
    ip_obj: ipaddress.IPv4Address | ipaddress.IPv6Address,
    *,
    allow_loopback: bool = False,
) -> bool:
    mapped = getattr(ip_obj, "ipv4_mapped", None)
    if mapped is not None:
        return _is_disallowed_ip(mapped, allow_loopback=allow_loopback)
    if ip_obj.is_loopback:
        return not allow_loopback
    return bool(
        not ip_obj.is_global
        or ip_obj.is_private
        or ip_obj.is_link_local
        or ip_obj.is_multicast
        or ip_obj.is_reserved
        or ip_obj.is_unspecified
    )


def _is_loopback_host(host_clean: str, ip_literal: ipaddress.IPv4Address | ipaddress.IPv6Address | None) -> bool:
    if ip_literal is not None:
        return _is_loopback_ip(ip_literal)
    return host_clean == "localhost" or host_clean.endswith(".localhost")


def _validate_http_url(url: str, *, allow_insecure_http: bool = False, allow_path: bool = True) -> str:
    if not isinstance(url, str) or not url.strip():
        raise ValueError(f"URL must be a nonempty string, got {url!r}")
    raw = url.strip()
    if "?" in raw or "#" in raw:
        raise ValueError(f"URL must not contain query or fragment: {url!r}")
    parts = urlsplit(raw)
    if parts.username is not None or parts.password is not None or "@" in parts.netloc:
        raise ValueError(f"URL must not contain credentials: {url!r}")
    if parts.query or parts.fragment:
        raise ValueError(f"URL must not contain query or fragment: {url!r}")
    if not allow_path and parts.path not in {"", "/"}:
        raise ValueError(f"public_base_url must not contain a path: {url!r}")
    hostname = parts.hostname
    if not parts.netloc or not hostname:
        raise ValueError(f"URL requires host: {url!r}")

    host_clean = hostname.strip("[]").lower()
    try:
        ip_literal: ipaddress.IPv4Address | ipaddress.IPv6Address | None = ipaddress.ip_address(host_clean)
    except ValueError:
        ip_literal = None

    if ip_literal is not None:
        if _is_disallowed_ip(ip_literal, allow_loopback=allow_insecure_http):
            raise ValueError(f"URL resolves to disallowed IP {ip_literal}: {url!r}")
    elif _is_loopback_host(host_clean, None) and not allow_insecure_http:
        raise ValueError(f"Loopback URL requires allow_insecure_http=True: {url!r}")

    scheme = parts.scheme.lower()
    clean = raw.rstrip("/") if not allow_path else raw
    if scheme == "https":
        return clean
    if scheme == "http":
        if allow_insecure_http and _is_loopback_host(host_clean, ip_literal):
            return clean
        raise ValueError(f"allow_insecure_http only permits loopback http origins, got {url!r}")
    raise ValueError(f"URL must use https (or loopback http with allow_insecure_http=True): {url!r}")


def validate_public_base_url(url: str, *, allow_insecure_http: bool = False) -> str:
    """Validate and normalize the public HTTPS origin (or loopback HTTP when explicitly allowed)."""
    return _validate_http_url(url, allow_insecure_http=allow_insecure_http, allow_path=False)


def _clean_etag(etag: Any) -> str | None:
    if etag is None:
        return None
    text = str(etag).strip()
    if text.startswith("W/"):
        text = text[2:].strip()
    text = text.strip('"')
    return text or None


def _http_status_from_client_error(exc: Exception) -> int | None:
    resp = getattr(exc, "response", None)
    if not isinstance(resp, Mapping):
        return None
    err = resp.get("Error")
    if isinstance(err, Mapping):
        code = str(err.get("Code", ""))
        if code in {"404", "NoSuchKey", "NotFound"}:
            return 404
        if code in {"409", "412", "PreconditionFailed", "ConditionalRequestConflict"}:
            return 412
    meta = resp.get("ResponseMetadata")
    if isinstance(meta, Mapping) and isinstance(meta.get("HTTPStatusCode"), int):
        status = meta["HTTPStatusCode"]
        return 412 if status == 409 else status
    return None


def _normalize_dataset_alias(table_name: str) -> str:
    cleaned = re.sub(r"[^a-z0-9-]+", "-", table_name.strip().lower()).strip("-")
    if not cleaned:
        raise BridgeError(f"Cannot normalize table name {table_name!r} to a valid DDK dataset alias")
    return cleaned


# Keep personal records and free-text disclosures out of public search,
# including keys, aliases and optional shard receipts.
PUBLIC_SEARCH_EXCLUSIONS = frozenset({
    # Payment rows and the underlying PDF text can both identify staff and their compensation.
    "house_disbursements",
    "house_disbursement_pdf_pages",
    "house_disbursement_pdf_rows",
    "senate_disbursements",
    "senate_disbursement_pages",
    "irs990_officers",
    "irs990_grants",
    "ofac_entity_observations",
    *(alias.replace("-", "_") for alias in _FINANCIAL_DISCLOSURE_ALIASES),
    # Donor, guarantor and personal contact records, including raw filing narratives.
    "fec_bundled_contributions",
    "fec_committee_observations",
    "fec_contribution_aggregates",
    "fec_contribution_decisions",
    "fec_filing_text_observations",
    "fec_inaugural_donations",
    "fec_loan_guarantors",
    "fec_loan_terms",
    "fec_loans",
    "fec_postgres_committee_history_observations",
    "fec_receipts",
    "fec_registration_statements",
    "irs527_contributions",
    "irs527_directors",
    "irs527_expenditures",
    "irs527_form8871",
    "irs527_form8872",
    "scorecard_members",
    "scorecard_member_ratings",
    "scorecard_member_item_results",
    "scorecard_metric_components",
    "scorecard_metric_items",
    "scorecard_action_comparisons",
    "scorecard_items",
    "scorecard_methodologies",
    "scorecard_metrics",
    "scorecard_publishers",
    "scorecards",
    "court_dockets",
    "court_financial_disclosure_agreements",
    "court_financial_disclosure_debts",
    "court_financial_disclosure_gifts",
    "court_financial_disclosure_investments",
    "court_financial_disclosure_non_investment_income",
    "court_financial_disclosure_positions",
    "court_financial_disclosure_reimbursements",
    "court_financial_disclosure_spousal_income",
    "court_financial_disclosures",
    "courtlistener_bankruptcy_dockets",
    "state_comments",
    "fcc_filings",
})


def validate_public_search_fields(source_id: str, tables: Iterable[str], columns: Iterable[str | None]) -> None:
    """Check every contributing table, including aliases and joins, before building a map or a pack."""
    names = {name.lower().replace("-", "_") for name in (source_id, *tables)}
    if names & PUBLIC_SEARCH_EXCLUSIONS:
        raise ValueError(f"Excluded from public search: {source_id}")
    fields = {column.casefold() for column in columns if column}
    for table in names & PRIVATE_SEARCH_FIELDS.keys():
        if PRIVATE_SEARCH_FIELDS[table] & fields:
            if table in PRIVATE_SOURCE_FIELDS:
                raise ValueError(f"Raw source fields are excluded from public search for {table}")
            label = {
                "court_people": "Judge birth locations",
                "fara_short_forms": "FARA street addresses",
            }.get(table, "Lobbying contact details")
            raise ValueError(f"{label} are excluded from public search")


@dataclass(frozen=True)
class SearchSourceMapping:
    """Declarative DDK ``urn:ddk:search:source-map`` entry for one public SpicyGov table."""

    source_id: str
    table_name: str
    search_collection: str
    key_fields: tuple[str, ...]
    key_encoding: str | None
    source_url_field: str | None
    snippet_source_fields: Mapping[str, tuple[str, ...]]
    derived_field_sources: Mapping[str, tuple[str, ...]] = MappingProxyType({})

    def __post_init__(self) -> None:
        if not isinstance(self.source_id, str) or not _SEARCH_SOURCE_ID_RE.fullmatch(self.source_id):
            raise ValueError(f"Invalid DDK search source_id: {self.source_id!r}")
        if not isinstance(self.table_name, str) or not self.table_name or self.table_name != self.table_name.strip():
            raise ValueError(f"Search source {self.source_id!r} requires a trimmed non-empty table_name")
        if (
            not isinstance(self.search_collection, str)
            or not _SEARCH_COLLECTION_RE.fullmatch(self.search_collection)
            or self.search_collection in _RESERVED_SEARCH_COLLECTIONS
        ):
            raise ValueError(
                f"Search source {self.source_id!r} has invalid searchCollection: {self.search_collection!r}"
            )
        if isinstance(self.key_fields, (str, bytes)) or not isinstance(self.key_fields, Sequence):
            raise ValueError(
                f"Search source {self.source_id!r} key_fields must be a sequence of column names, "
                f"got {type(self.key_fields).__name__}"
            )
        key_fields_tuple = tuple(self.key_fields)
        if any(not isinstance(col, str) or not col or col != col.strip() for col in key_fields_tuple):
            raise ValueError(
                f"Search source {self.source_id!r} has blank or whitespace-padded key_fields: {key_fields_tuple!r}"
            )
        if len(set(key_fields_tuple)) != len(key_fields_tuple):
            raise ValueError(f"Search source {self.source_id!r} has duplicate key_fields: {key_fields_tuple!r}")
        object.__setattr__(self, "key_fields", key_fields_tuple)
        if not key_fields_tuple:
            if self.key_encoding is not None:
                raise ValueError(
                    f"Search source {self.source_id!r} cannot declare key_encoding without key_fields"
                )
        elif len(key_fields_tuple) == 1:
            if self.key_encoding not in _SEARCH_KEY_ENCODINGS:
                raise ValueError(
                    f"Search source {self.source_id!r} has invalid single-field key_encoding: {self.key_encoding!r}"
                )
        elif self.key_encoding not in _COMPOUND_KEY_ENCODINGS:
            raise ValueError(
                f"Search source {self.source_id!r} compound key_fields require key_encoding in "
                f"{sorted(_COMPOUND_KEY_ENCODINGS)!r}, got {self.key_encoding!r}"
            )
        if self.source_url_field is not None and (
            not isinstance(self.source_url_field, str)
            or not self.source_url_field
            or self.source_url_field != self.source_url_field.strip()
        ):
            raise ValueError(
                f"Search source {self.source_id!r} has blank or whitespace-padded source_url_field: "
                f"{self.source_url_field!r}"
            )
        if not isinstance(self.snippet_source_fields, Mapping) or not self.snippet_source_fields:
            raise ValueError(f"Search source {self.source_id!r} requires non-empty snippet_source_fields")
        frozen_snippets: dict[str, tuple[str, ...]] = {}
        for field_name, columns in self.snippet_source_fields.items():
            if not isinstance(field_name, str) or not field_name or field_name != field_name.strip():
                raise ValueError(
                    f"Search source {self.source_id!r} has blank or whitespace-padded snippet field name: "
                    f"{field_name!r}"
                )
            if isinstance(columns, (str, bytes)) or not isinstance(columns, Sequence) or not columns:
                raise ValueError(
                    f"Search source {self.source_id!r} snippet_source_fields[{field_name!r}] must be a "
                    f"non-empty sequence of column names"
                )
            cols_tuple = tuple(columns)
            if any(not isinstance(col, str) or not col or col != col.strip() for col in cols_tuple):
                raise ValueError(
                    f"Search source {self.source_id!r} has blank or whitespace-padded column in "
                    f"snippet_source_fields[{field_name!r}]: {cols_tuple!r}"
                )
            if len(set(cols_tuple)) != len(cols_tuple):
                raise ValueError(
                    f"Search source {self.source_id!r} has duplicate columns in "
                    f"snippet_source_fields[{field_name!r}]: {cols_tuple!r}"
                )
            frozen_snippets[field_name] = cols_tuple
        object.__setattr__(self, "snippet_source_fields", MappingProxyType(frozen_snippets))

        if not isinstance(self.derived_field_sources, Mapping):
            raise ValueError(
                f"Search source {self.source_id!r} derived_field_sources must be a mapping, "
                f"got {type(self.derived_field_sources).__name__}"
            )
        frozen_derived: dict[str, tuple[str, ...]] = {}
        for field_name, columns in self.derived_field_sources.items():
            if not isinstance(field_name, str) or not field_name or field_name != field_name.strip():
                raise ValueError(
                    f"Search source {self.source_id!r} has blank or whitespace-padded derived field name: "
                    f"{field_name!r}"
                )
            if isinstance(columns, (str, bytes)) or not isinstance(columns, Sequence) or not columns:
                raise ValueError(
                    f"Search source {self.source_id!r} derived_field_sources[{field_name!r}] must be a "
                    f"non-empty sequence of column names"
                )
            cols_tuple = tuple(columns)
            if any(not isinstance(col, str) or not col or col != col.strip() for col in cols_tuple):
                raise ValueError(
                    f"Search source {self.source_id!r} has blank or whitespace-padded column in "
                    f"derived_field_sources[{field_name!r}]: {cols_tuple!r}"
                )
            if len(set(cols_tuple)) != len(cols_tuple):
                raise ValueError(
                    f"Search source {self.source_id!r} has duplicate columns in "
                    f"derived_field_sources[{field_name!r}]: {cols_tuple!r}"
                )
            frozen_derived[field_name] = cols_tuple
        object.__setattr__(self, "derived_field_sources", MappingProxyType(frozen_derived))

        fields = {*self.key_fields, self.source_url_field}
        for columns in (*frozen_snippets.values(), *frozen_derived.values()):
            fields.update(columns)
        validate_public_search_fields(self.source_id, (self.dataset_alias,), fields)

    @property
    def dataset_alias(self) -> str:
        return _normalize_dataset_alias(self.table_name)

    def to_ddk_target(self) -> dict[str, Any]:
        target: dict[str, Any] = {
            "dataset": self.dataset_alias,
            "searchCollection": self.search_collection,
        }
        if self.key_fields:
            target["keyFields"] = list(self.key_fields)
            if self.key_encoding is not None:
                target["keyEncoding"] = self.key_encoding
        if self.source_url_field is not None:
            target["sourceUrlField"] = self.source_url_field
        target["snippetSourceFields"] = {
            field: list(columns) for field, columns in self.snippet_source_fields.items()
        }
        if self.derived_field_sources:
            target["derivedFieldSources"] = {
                field: list(columns) for field, columns in self.derived_field_sources.items()
            }
        return target


def search_source_mapping_from_dict(source_id: str, raw: Mapping[str, Any]) -> SearchSourceMapping:
    """Parse a declarative shard-builder ``ddk_sourcemap`` dict into a validated ``SearchSourceMapping``."""
    dataset_ref = str(raw.get("table_name") or raw.get("dataset") or "").strip()
    table_name = dataset_ref.replace("-", "_")
    raw_kf = raw.get("keyFields") or ()
    key_fields = tuple(raw_kf)
    key_encoding = raw.get("keyEncoding") if key_fields else None
    raw_url_field = raw.get("sourceUrlField")
    source_url_field = (
        raw_url_field.strip()
        if isinstance(raw_url_field, str) and raw_url_field.strip()
        else None
    )
    raw_snips = raw.get("snippetSourceFields") or {}
    raw_derived = raw.get("derivedFieldSources") or {}
    return SearchSourceMapping(
        source_id=source_id,
        table_name=table_name,
        search_collection=str(raw.get("searchCollection") or ""),
        key_fields=key_fields,
        key_encoding=key_encoding,
        source_url_field=source_url_field,
        snippet_source_fields={k: tuple(v) for k, v in raw_snips.items()},
        derived_field_sources={k: tuple(v) for k, v in raw_derived.items()},
    )


def load_extra_search_source_mappings(
    path: Path | str,
    *,
    catalog: str = "spicygov",
) -> tuple[SearchSourceMapping, ...]:
    """Load Wave collection ``SearchSourceMapping`` entries from a builder receipt JSON file.

    Supports:
    - W4 receipt layout: ``doc["ddk_source_map_targets"][catalog]`` (strictly scoped to ``catalog``,
      defaulting to ``"spicygov"`` so Congressional Tech targets are never imported into SpicyGov).
    - W5 receipt layout: ``doc["ddk_sourcemap_all"]`` or ``doc["ddk_sourcemap"]``.
    - Nested collection layout: ``doc["collections"][col]["ddk_sourcemap"]`` or ``doc[col]["ddk_sourcemap"]``.
    """
    doc = json.loads(Path(path).read_text(encoding="utf-8"))
    entries: list[SearchSourceMapping] = []
    if not isinstance(doc, Mapping):
        return ()

    def is_mapping(value: object) -> TypeGuard[Mapping[str, Any]]:
        # JSON object keys are strings at every nesting level.
        return isinstance(value, Mapping)

    def mappings(raw: object) -> tuple[SearchSourceMapping, ...]:
        if not is_mapping(raw):
            return ()
        return tuple(
            search_source_mapping_from_dict(sid, item) for sid, item in sorted(raw.items()) if is_mapping(item)
        )

    raw_by_catalog = doc.get("ddk_source_map_targets")
    if isinstance(raw_by_catalog, Mapping):
        return mappings(raw_by_catalog.get(catalog))

    raw_all = doc.get("ddk_sourcemap_all") or doc.get("ddk_sourcemap")
    if isinstance(raw_all, Mapping):
        return mappings(raw_all)

    containers: list[Mapping[str, Any]] = [doc]
    if isinstance(doc.get("collections"), Mapping):
        containers.append(doc["collections"])
    seen_sids: set[str] = set()
    for container in containers:
        for val in container.values():
            if isinstance(val, Mapping) and isinstance(val.get("ddk_sourcemap"), Mapping):
                for sid, item in sorted(val["ddk_sourcemap"].items()):
                    if isinstance(item, Mapping) and sid not in seen_sids:
                        seen_sids.add(sid)
                        entries.append(search_source_mapping_from_dict(sid, item))
    return tuple(entries)


# Declarative non-comment SpicyGov search source registry grouped by SereneDB collection.
# Regulatory comment tables (comments, comment_attributes, comment_attachments, comments_index,
# pending_comment_text, state_comments, fcc_filings) are intentionally excluded.
# snippet_source_fields keys target prepared SpicyEngine search-shard field names (title/summary/body,
# plus the four explicit ODCS text columns on federal_register_documents) rather than raw Lane A
# search_views.py column names, mapping each prepared field to its public ODCS source columns.
# derived_field_sources declares exact disclosed ODCS constituent columns for normalized shard facets,
# dates, identifiers, cited_reference/citation_roles, and synthesized source_url values (W1 contract).
# Compound keys use "@" (keyEncoding="at") because timestamps, URLs, sha256:... digests,
# printing:... IDs, and OIRA organization strings contain ":" (whereas audited rows contain 0 "@").
CORE_SEARCH_SOURCE_MAPPINGS: tuple[SearchSourceMapping, ...] = (
    # --- federal_register ---
    SearchSourceMapping(
        source_id="federal_register_bodies",
        table_name="federal_register_document_bodies",
        search_collection="federal_register",
        key_fields=("document_number", "publication_date"),
        key_encoding="at",
        source_url_field="body_url",
        snippet_source_fields={
            "title": ("title",),
            "body": ("body_text",),
        },
        derived_field_sources={
            "document_date": ("publication_date",),
            "identifiers": ("document_number", "source_record_id"),
            "agency_code": ("document_number", "source_record_id"),
            "document_type": ("document_type",),
            "docket_id": ("document_number", "body_text"),
            "rin": ("document_number", "body_text"),
            "corpus": ("document_type",),
            "cited_reference": ("body_text", "title"),
            "citation_roles": ("body_text", "title"),
            "cited_defining": ("body_text", "title"),
            "cited_value": ("body_text", "title"),
            "cited_amending": ("body_text", "title"),
            "cited_guard": ("body_text", "title"),
        },
    ),
    # --- federal_register_documents ---
    SearchSourceMapping(
        source_id="federal_register_documents",
        table_name="federal_register_documents",
        search_collection="federal_register_documents",
        key_fields=("document_number", "publication_date"),
        key_encoding="at",
        source_url_field="html_url",
        snippet_source_fields={
            "title": ("title",),
            "abstract": ("abstract",),
            "action": ("action",),
            "disposition_notes": ("disposition_notes",),
            "executive_order_notes": ("executive_order_notes",),
        },
        derived_field_sources={
            "document_date": ("publication_date",),
            "identifiers": ("document_number", "docket_ids", "regulation_id_numbers"),
            "agencies": ("agency_names",),
            "document_types": ("type",),
            "document_type": ("type",),
            "cited_reference": ("document_number", "docket_ids", "regulation_id_numbers", "cfr_references", "abstract"),
        },
    ),
    # --- legislation ---
    SearchSourceMapping(
        source_id="congress_bills",
        table_name="congress_bills",
        search_collection="legislation",
        key_fields=("bill_id",),
        key_encoding="raw",
        source_url_field=None,
        snippet_source_fields={
            "title": ("title", "short_title"),
            "summary": ("short_title", "policy_area", "sponsor_full_name", "latest_action_text"),
            "body": ("constitutional_authority_statement_text", "latest_action_text"),
        },
        derived_field_sources={
            "document_date": ("introduced_date", "latest_action_date", "update_date"),
            "source_url": ("congress", "bill_type", "bill_number"),
            "identifiers": ("bill_id", "public_law_number", "statutes_at_large_cite", "sponsor_bioguide_id"),
            "agency_codes": ("origin_chamber",),
            "document_types": ("bill_type", "origin_chamber", "stage"),
            "cited_reference": ("bill_id", "public_law_number", "statutes_at_large_cite", "constitutional_authority_statement_text"),
        },
    ),
    SearchSourceMapping(
        source_id="bill_publisher_summaries",
        table_name="bill_publisher_summaries",
        search_collection="legislation",
        key_fields=("bill_id", "summary_version_code", "action_date", "update_date"),
        key_encoding="at",
        source_url_field=None,
        snippet_source_fields={
            "title": ("action_desc", "bill_id"),
            "summary": ("action_desc", "summary_html"),
            "body": ("summary_html",),
        },
        derived_field_sources={
            "document_date": ("action_date", "update_date"),
            "source_url": ("bill_id",),
            "identifiers": ("bill_id", "summary_version_code"),
            "agency_codes": ("bill_id",),
            "document_types": ("action_desc", "summary_version_code"),
            "cited_reference": ("bill_id", "summary_html"),
        },
    ),
    SearchSourceMapping(
        source_id="uscode_edition_sections",
        table_name="uscode_edition_sections",
        search_collection="legislation",
        key_fields=("observation_id",),
        key_encoding="raw",
        source_url_field=None,
        snippet_source_fields={
            "title": ("native_identifier", "source_context"),
            "summary": ("native_identifier", "source_context"),
            "body": ("body_text",),
        },
        derived_field_sources={
            "document_date": ("edition_id",),
            "identifiers": ("observation_id", "native_identifier", "edition_id"),
            "agency_codes": ("source_kind",),
            "document_types": ("source_kind",),
            "cited_reference": ("native_identifier", "body_text"),
        },
    ),
    SearchSourceMapping(
        source_id="statute_compilation_sections",
        table_name="statute_compilation_sections",
        search_collection="legislation",
        key_fields=("compilation_id", "seq"),
        key_encoding="at",
        source_url_field=None,
        snippet_source_fields={
            "title": ("heading", "section_number", "compilation_id"),
            "summary": ("heading", "section_number"),
            "body": ("body",),
        },
        derived_field_sources={
            "document_date": ("observed_at",),
            "source_url": ("compilation_id",),
            "identifiers": ("compilation_id", "publisher_identifier", "publisher_id", "section_number"),
            "agency_codes": ("section_namespace",),
            "document_types": ("section_namespace",),
            "cited_reference": ("compilation_id", "body"),
        },
    ),
    SearchSourceMapping(
        source_id="law_sections",
        table_name="law_sections",
        search_collection="legislation",
        key_fields=("law_id", "seq"),
        key_encoding="at",
        source_url_field=None,
        snippet_source_fields={
            "title": ("heading", "section_number", "law_id"),
            "summary": ("heading", "section_number"),
            "body": ("body",),
        },
        derived_field_sources={
            "document_date": ("law_id",),
            "identifiers": ("law_id", "publisher_identifier", "publisher_id", "section_number"),
            "agency_codes": ("law_id",),
            "document_types": ("law_id",),
            "cited_reference": ("law_id", "section_number", "body"),
        },
    ),
    SearchSourceMapping(
        source_id="amendments",
        table_name="amendments",
        search_collection="legislation",
        key_fields=("amendment_id", "update_date", "source_revision_sha256"),
        key_encoding="at",
        source_url_field=None,
        snippet_source_fields={
            "title": ("purpose", "amendment_id"),
            "summary": ("purpose", "description", "latest_action_text"),
            "body": ("description", "purpose", "latest_action_text"),
        },
        derived_field_sources={
            "document_date": ("proposed_date", "submitted_date", "latest_action_date", "update_date"),
            "identifiers": ("amendment_id", "amended_bill_id", "amended_amendment_id", "sponsor_bioguide_id"),
            "agency_codes": ("chamber",),
            "document_types": ("amendment_type", "chamber"),
            "cited_reference": ("amended_bill_id", "purpose", "description"),
        },
    ),
    SearchSourceMapping(
        source_id="cbo_cost_estimates",
        table_name="cbo_cost_estimates",
        search_collection="legislation",
        key_fields=("bill_id", "publication_id"),
        key_encoding="at",
        source_url_field=None,
        snippet_source_fields={
            "title": ("title",),
            "summary": ("title", "description"),
            "body": ("description",),
        },
        derived_field_sources={
            "document_date": ("pub_date",),
            "source_url": ("publication_id",),
            "identifiers": ("bill_id", "publication_id", "title_bill_id"),
            "agency_codes": ("publication_id",),
            "document_types": ("bill_type",),
            "cited_reference": ("bill_id", "title_bill_id", "description"),
        },
    ),
    # --- rulemaking_dockets ---
    SearchSourceMapping(
        source_id="executive_order_observations",
        table_name="executive_order_observations",
        search_collection="rulemaking_dockets",
        key_fields=("source_record_id",),
        key_encoding="raw",
        source_url_field="body_url",
        snippet_source_fields={
            "title": ("title",),
            "summary": ("president_name", "disposition_notes", "executive_order_notes"),
            "body": ("body_text",),
        },
        derived_field_sources={
            "document_date": ("signing_date", "publication_date"),
            "identifiers": ("executive_order_number", "document_number", "source_record_id"),
            "agency_codes": ("president_identifier",),
            "document_types": ("president_identifier",),
            "cited_reference": ("executive_order_number", "document_number", "disposition_notes", "body_text"),
        },
    ),
    SearchSourceMapping(
        source_id="unified_agenda",
        table_name="unified_agenda",
        search_collection="rulemaking_dockets",
        key_fields=("rin", "agenda_edition"),
        key_encoding="at",
        source_url_field=None,
        snippet_source_fields={
            "title": ("title",),
            "summary": ("agency_name", "rule_stage", "abstract"),
            "body": ("abstract",),
        },
        derived_field_sources={
            "document_date": ("first_action_date", "next_action_date", "agenda_edition"),
            "source_url": ("rin", "agenda_edition"),
            "identifiers": ("rin", "agenda_edition", "parent_rin", "child_rins"),
            "agency_codes": ("agency_code",),
            "document_types": ("rule_stage", "rin_status", "priority_category"),
            "cited_reference": ("rin", "cfr_references", "legal_authority", "abstract"),
        },
    ),
    SearchSourceMapping(
        source_id="dockets",
        table_name="dockets",
        search_collection="rulemaking_dockets",
        key_fields=("docket_id",),
        key_encoding="raw",
        source_url_field=None,
        snippet_source_fields={
            "title": ("title",),
            "summary": ("docket_type", "agency_code", "abstract"),
            "body": ("abstract", "title"),
        },
        derived_field_sources={
            "document_date": ("modify_date",),
            "source_url": ("docket_id",),
            "identifiers": ("docket_id", "rin"),
            "agency_codes": ("agency_code",),
            "document_types": ("docket_type",),
            "cited_reference": ("docket_id", "rin", "abstract", "title"),
        },
    ),
    SearchSourceMapping(
        source_id="proceedings",
        table_name="proceedings",
        search_collection="rulemaking_dockets",
        key_fields=("proceeding_id",),
        key_encoding="raw",
        source_url_field=None,
        snippet_source_fields={
            "title": ("title",),
            "summary": ("agency_code", "current_stage", "title"),
            "body": ("title",),
        },
        derived_field_sources={
            "document_date": ("proceeding_id",),
            "identifiers": ("proceeding_id", "rin", "rins", "docket_ids", "fr_document_numbers"),
            "agency_codes": ("agency_code",),
            "document_types": ("current_stage",),
            "cited_reference": ("docket_ids", "rins", "fr_document_numbers", "cfr_refs", "authority_refs"),
        },
    ),
    SearchSourceMapping(
        source_id="oira_reviews",
        table_name="oira_reviews",
        search_collection="rulemaking_dockets",
        key_fields=("review_key",),
        key_encoding="raw",
        source_url_field=None,
        snippet_source_fields={
            "title": ("title",),
            "summary": ("agency_name", "agency_code", "stage", "review_status", "review_outcome"),
            "body": (
                "agency_name",
                "stage",
                "review_status",
                "review_outcome",
                "received_date",
                "concluded_date",
            ),
        },
        derived_field_sources={
            "document_date": ("received_date", "concluded_date", "published_date"),
            "source_url": ("rin",),
            "identifiers": ("rin",),
            "agency_codes": ("agency_code",),
            "document_types": ("stage", "review_status", "review_outcome"),
            "cited_reference": ("rin", "title"),
        },
    ),
    SearchSourceMapping(
        source_id="oira_meetings",
        table_name="oira_meetings",
        search_collection="rulemaking_dockets",
        key_fields=("meeting_key",),
        key_encoding="raw",
        source_url_field="url",
        snippet_source_fields={
            "title": ("title",),
            "summary": ("requestor_organization", "requestor_name", "agency_name"),
            "body": ("summary", "requestor_organization", "requestor_name", "agency_name", "rule_stage"),
        },
        derived_field_sources={
            "document_date": ("meeting_date",),
            "source_url": ("url", "rin"),
            "identifiers": ("rin", "meeting_id"),
            "agency_codes": ("agency_code",),
            "document_types": ("rule_stage", "meeting_status"),
            "cited_reference": ("rin", "summary"),
        },
    ),
    # --- oversight_and_spending ---
    SearchSourceMapping(
        source_id="gao_reports",
        table_name="gao_reports",
        search_collection="oversight_and_spending",
        key_fields=("report_id",),
        key_encoding="raw",
        source_url_field="url",
        snippet_source_fields={
            "title": ("title",),
            "summary": ("report_type", "product_type", "abstract"),
            "body": ("abstract",),
        },
        derived_field_sources={
            "document_date": ("published_date",),
            "identifiers": ("citation_product_id", "report_number", "report_id", "major_rule_rins"),
            "agency_codes": ("agencies", "major_rule_agency"),
            "document_types": ("report_type", "product_type"),
            "cited_reference": ("citation_product_id", "report_number", "report_id", "major_rule_rins", "major_rule_fr_citations", "abstract"),
        },
    ),
    SearchSourceMapping(
        source_id="gao_recommendations",
        table_name="gao_recommendations",
        search_collection="oversight_and_spending",
        key_fields=("recommendation_id",),
        key_encoding="raw",
        source_url_field=None,
        snippet_source_fields={
            "title": ("publication_title",),
            "summary": ("agency", "status", "priority", "recommendation"),
            "body": ("recommendation", "comments"),
        },
        derived_field_sources={
            "document_date": ("publication_date", "first_seen"),
            "source_url": ("report_id",),
            "identifiers": ("recommendation_id", "publication_number", "report_id"),
            "agency_codes": ("agency",),
            "document_types": ("recommendation_kind", "status"),
            "cited_reference": ("publication_number", "report_id", "recommendation", "comments"),
        },
    ),
    SearchSourceMapping(
        source_id="gao_decisions",
        table_name="gao_decisions",
        search_collection="oversight_and_spending",
        key_fields=("decision_number", "url"),
        key_encoding="at",
        source_url_field="url",
        snippet_source_fields={
            "title": ("title",),
            "summary": ("decision_type", "decision_status", "outcome"),
            "body": ("title",),
        },
        derived_field_sources={
            "document_date": ("decided_date", "released_date"),
            "identifiers": ("decision_number", "b_numbers"),
            "agency_codes": ("decision_type",),
            "document_types": ("decision_type", "outcome"),
            "cited_reference": ("decision_number", "b_numbers", "title"),
        },
    ),
    SearchSourceMapping(
        source_id="crs_reports",
        table_name="crs_reports",
        search_collection="oversight_and_spending",
        key_fields=("report_id", "update_date"),
        key_encoding="at",
        source_url_field=None,
        snippet_source_fields={
            "title": ("title",),
            "summary": ("report_type", "status", "summary"),
            "body": ("summary", "title"),
        },
        derived_field_sources={
            "document_date": ("published_date", "update_date"),
            "source_url": ("report_id",),
            "identifiers": ("report_id",),
            "agency_codes": ("report_id",),
            "document_types": ("report_type", "status"),
            "cited_reference": ("report_id", "title", "summary"),
        },
    ),
    SearchSourceMapping(
        source_id="hearing_transcripts",
        table_name="hearing_transcripts",
        search_collection="oversight_and_spending",
        key_fields=("package_id", "last_modified"),
        key_encoding="at",
        source_url_field="detail_source_url",
        snippet_source_fields={
            "title": ("title",),
            "summary": ("hearing_type", "chamber", "title"),
            "body": ("body_text",),
        },
        derived_field_sources={
            "document_date": ("held_date", "date_issued"),
            "identifiers": ("package_id", "event_id", "mods_event_id", "jacket_number"),
            "agency_codes": ("committee_system_codes",),
            "document_types": ("hearing_type", "chamber"),
            "cited_reference": ("package_id", "body_text"),
        },
    ),
    SearchSourceMapping(
        source_id="committee_reports",
        table_name="committee_reports",
        search_collection="oversight_and_spending",
        key_fields=("package_id", "part_id", "last_modified"),
        key_encoding="at",
        source_url_field=None,
        snippet_source_fields={
            "title": ("title",),
            "summary": ("report_type", "chamber", "estimate_heading"),
            "body": ("title", "estimate_heading"),
        },
        derived_field_sources={
            "document_date": ("date_issued",),
            "source_url": ("package_id",),
            "identifiers": ("package_id", "part_id", "bill_id", "recital_bill_id"),
            "agency_codes": ("chamber",),
            "document_types": ("report_type", "chamber"),
            "cited_reference": ("package_id", "bill_id", "recital_bill_id"),
        },
    ),
    SearchSourceMapping(
        source_id="report_sections",
        table_name="report_sections",
        search_collection="oversight_and_spending",
        key_fields=("package_id", "part_id", "last_modified", "seq"),
        key_encoding="at",
        source_url_field=None,
        snippet_source_fields={
            "title": ("heading", "package_id"),
            "summary": ("heading",),
            "body": ("body",),
        },
        derived_field_sources={
            "document_date": ("last_modified",),
            "source_url": ("package_id",),
            "identifiers": ("package_id", "part_id"),
            "agency_codes": ("package_id",),
            "document_types": ("package_id",),
            "cited_reference": ("package_id", "body"),
        },
    ),
    SearchSourceMapping(
        source_id="grants_opportunity_observations",
        table_name="grants_opportunity_observations",
        search_collection="oversight_and_spending",
        key_fields=("source_release_digest", "source_ordinal", "opportunity_id"),
        key_encoding="at",
        source_url_field=None,
        snippet_source_fields={
            "title": ("title",),
            "summary": ("agency_name", "notice_type", "description"),
            "body": (
                "description",
                "eligibility_text",
                "close_date_explanation",
                "estimated_synopsis_close_date_explanation",
            ),
        },
        derived_field_sources={
            "document_date": ("post_date", "last_updated_date", "snapshot_date"),
            "source_url": ("opportunity_id",),
            "identifiers": ("opportunity_number", "opportunity_id", "source_record_id"),
            "agency_codes": ("agency_code",),
            "document_types": ("notice_type", "opportunity_category"),
            "cited_reference": ("description", "eligibility_text"),
        },
    ),
    SearchSourceMapping(
        source_id="sam_opportunity_observations",
        table_name="sam_opportunity_observations",
        search_collection="oversight_and_spending",
        key_fields=("snapshot_id", "source_ordinal"),
        key_encoding="at",
        source_url_field="source_link",
        snippet_source_fields={
            "title": ("title_raw",),
            "summary": ("department_raw", "notice_type_raw", "title_raw"),
            "body": ("description_raw",),
        },
        derived_field_sources={
            "document_date": ("posted_date_raw", "snapshot_date"),
            "identifiers": ("solicitation_number", "native_id", "naics_code_raw", "classification_code_raw"),
            "agency_codes": ("agency_code_raw", "department_raw"),
            "document_types": ("notice_type_raw", "set_aside_raw"),
            "cited_reference": ("description_raw",),
        },
    ),
    SearchSourceMapping(
        source_id="sam_exclusion_observations",
        table_name="sam_exclusion_observations",
        search_collection="oversight_and_spending",
        key_fields=("snapshot_id", "source_ordinal"),
        key_encoding="at",
        source_url_field="source_url",
        snippet_source_fields={
            "title": ("name_raw", "first_name_raw", "last_name_raw"),
            "summary": ("classification_raw", "excluding_agency_raw", "exclusion_type_raw"),
            "body": ("additional_comments_raw", "cross_reference_raw", "name_raw"),
        },
        derived_field_sources={
            "document_date": ("active_date_raw", "creation_date_raw", "snapshot_date"),
            "identifiers": ("native_id", "uei", "cage_code", "npi", "ct_code_raw"),
            "agency_codes": ("excluding_agency_raw",),
            "document_types": ("classification_raw", "exclusion_type_raw", "record_status_raw"),
            "cited_reference": ("additional_comments_raw", "cross_reference_raw"),
        },
    ),
    # --- lobbying ---
    SearchSourceMapping(
        source_id="lobbying_activities",
        table_name="lobbying_activities",
        search_collection="lobbying",
        key_fields=("filing_uuid", "activity_index"),
        key_encoding="at",
        source_url_field=None,
        snippet_source_fields={
            "title": ("general_issue_code_display", "general_issue_code"),
            "summary": ("general_issue_code_display", "description"),
            "body": ("description", "foreign_entity_issues"),
        },
        derived_field_sources={
            "document_date": ("filing_uuid",),
            "source_url": ("filing_uuid",),
            "identifiers": ("filing_uuid", "general_issue_code"),
            "issue_code": ("general_issue_code",),
            "issue_codes": ("general_issue_code",),
            "filing_year": ("filing_uuid",),
            "filing_years": ("filing_uuid",),
        },
    ),
    # --- bill_sections ---
    SearchSourceMapping(
        source_id="bill_sections",
        table_name="bill_sections",
        search_collection="bill_sections",
        key_fields=("bill_id", "version_code", "printing_id", "seq"),
        key_encoding="at",
        source_url_field=None,
        snippet_source_fields={
            "title": ("heading", "section_number", "bill_id", "division_label", "display_text", "body"),
            "summary": ("heading", "section_number", "division_label"),
            "body": ("body", "display_text"),
        },
        derived_field_sources={
            "document_date": ("version_date",),
            "source_url": ("congress", "bill_id"),
            "identifiers": ("bill_id", "version_code"),
            "congresses": ("congress",),
            "version_codes": ("version_code",),
            "cited_reference": ("bill_id", "section_number", "body", "display_text"),
        },
    ),
)


WAVE_SEARCH_SOURCEMAP_PATH: Path = Path(__file__).resolve().with_name("ddk_search_wave_sourcemap.json")
WAVE_SEARCH_SOURCE_MAPPINGS: tuple[SearchSourceMapping, ...] = load_extra_search_source_mappings(
    WAVE_SEARCH_SOURCEMAP_PATH
)
SEARCH_SOURCE_MAPPINGS: tuple[SearchSourceMapping, ...] = (
    *CORE_SEARCH_SOURCE_MAPPINGS,
    *WAVE_SEARCH_SOURCE_MAPPINGS,
)


def _merge_search_source_mappings(
    base: Sequence[SearchSourceMapping],
    extra: Sequence[SearchSourceMapping] | None,
) -> tuple[SearchSourceMapping, ...]:
    """Layer optional ``extra`` mappings onto ``base``, allowing explicit ``source_id`` overrides."""
    if not extra:
        return tuple(base)
    # Validate extra itself has no internal duplicate source_ids or table_names.
    _index_search_source_mappings(extra)
    overrides_by_id = {entry.source_id: entry for entry in extra}
    merged: list[SearchSourceMapping] = [overrides_by_id.get(entry.source_id, entry) for entry in base]
    seen_ids = {entry.source_id for entry in merged}
    for entry in extra:
        if entry.source_id not in seen_ids:
            merged.append(entry)
            seen_ids.add(entry.source_id)
    return tuple(merged)


def _index_search_source_mappings(
    mappings: Sequence[SearchSourceMapping],
) -> tuple[
    tuple[str, ...],
    Mapping[str, tuple[SearchSourceMapping, ...]],
    Mapping[str, SearchSourceMapping],
]:
    by_id: dict[str, SearchSourceMapping] = {}
    by_table: dict[str, str] = {}
    grouped: dict[str, list[SearchSourceMapping]] = {}
    for entry in mappings:
        if entry.source_id in by_id:
            raise ValueError(f"Duplicate search source_id in SEARCH_SOURCE_MAPPINGS: {entry.source_id!r}")
        if entry.table_name in by_table:
            raise ValueError(
                f"Duplicate search table_name {entry.table_name!r} across "
                f"{by_table[entry.table_name]!r} and {entry.source_id!r}"
            )
        by_id[entry.source_id] = entry
        by_table[entry.table_name] = entry.source_id
        grouped.setdefault(entry.search_collection, []).append(entry)
    return (
        tuple(grouped),
        MappingProxyType({col: tuple(items) for col, items in grouped.items()}),
        MappingProxyType(by_id),
    )


SEARCH_COLLECTIONS, SEARCH_SOURCES_BY_COLLECTION, SEARCH_SOURCES_BY_ID = _index_search_source_mappings(
    SEARCH_SOURCE_MAPPINGS
)


@dataclass(frozen=True)
class PeerCatalogImportSpec:
    """Declarative cross-catalog DDK peer import (ss-k8lf)."""

    alias: str
    catalog_id: str
    bridge_prefix: str
    public_base_url: str = DEFAULT_PUBLIC_BASE_URL
    audience: str = "public"
    shared_concepts: tuple[str, ...] = ()


DEFAULT_PEER_CATALOG_IMPORTS: Mapping[str, PeerCatalogImportSpec] = MappingProxyType({
    "spicyentities": PeerCatalogImportSpec(
        alias="spicyentities",
        catalog_id="urn:spicyentities:catalog:public",
        bridge_prefix="ddk-catalogs/spicyentities",
        public_base_url=DEFAULT_PUBLIC_BASE_URL,
        audience="public",
        shared_concepts=(
            "urn:ddk:corporate:concept:sec-cik",
            "urn:ddk:entity:concept:ein",
            "urn:ddk:entity:concept:uei",
            "urn:ddk:fec:concept:candidate-id",
            "urn:ddk:fec:concept:committee-id",
            "urn:ddk:healthcare:concept:npi",
            "urn:ddk:judicial:concept:courtlistener-court-id",
            "urn:ddk:legislative:concept:bioguide-id",
            "urn:ddk:legislative:concept:event-id",
            "urn:ddk:legislative:concept:witness-key",
            "urn:ddk:lobbying:concept:lda-client-id",
            "urn:ddk:lobbying:concept:lda-lobbyist-id",
            "urn:ddk:lobbying:concept:lda-registrant-id",
            "urn:ddk:regulatory:concept:agency-code",
            "urn:ddk:regulatory:concept:federal-register-agency",
        ),
    ),
    "congressional-tech": PeerCatalogImportSpec(
        alias="congressional-tech",
        catalog_id="urn:congressional-tech:catalog:archive",
        bridge_prefix="ddk-catalogs/congressional-tech",
        public_base_url="https://congressional-data.spicygov.ai",
        audience="public",
        shared_concepts=(
            "urn:ddk:fec:concept:candidate-id",
            "urn:ddk:gpo:concept:package-id",
            "urn:ddk:legislative:concept:bill-id",
            "urn:ddk:legislative:concept:bioguide-id",
            "urn:ddk:legislative:concept:committee-code",
            "urn:ddk:legislative:concept:event-id",
            "urn:ddk:legislative:concept:roll-call-id",
        ),
    ),
})


@dataclass(frozen=True)
class CrossCatalogLinkSpec:
    """Verified cross-catalog ``many_to_one`` foreign-key link (ss-k8lf)."""

    source_table: str
    source_column: str
    peer_alias: str
    target_dataset: str
    target_column: str
    meaning: str
    target_when: Mapping[str, Any] | None = None


CROSS_CATALOG_LINKS: tuple[CrossCatalogLinkSpec, ...] = (
    # SpicyGov -> SpicyEntities (many_to_one when.all against entity-identifiers composite key)
    CrossCatalogLinkSpec(
        source_table="members",
        source_column="bioguide_id",
        peer_alias="spicyentities",
        target_dataset="entity-identifiers",
        target_column="source_identifier",
        target_when={"all": [{"field": "entity_kind", "equals": "person"}, {"field": "source_system", "equals": "bioguide"}]},
        meaning="Resolve a Congressional member's Bioguide ID into SpicyEntities canonical person identity.",
    ),
    CrossCatalogLinkSpec(
        source_table="congress_bills",
        source_column="sponsor_bioguide_id",
        peer_alias="spicyentities",
        target_dataset="entity-identifiers",
        target_column="source_identifier",
        target_when={"all": [{"field": "entity_kind", "equals": "person"}, {"field": "source_system", "equals": "bioguide"}]},
        meaning="Resolve a bill sponsor's Bioguide ID into SpicyEntities canonical person identity.",
    ),
    CrossCatalogLinkSpec(
        source_table="amendments",
        source_column="sponsor_bioguide_id",
        peer_alias="spicyentities",
        target_dataset="entity-identifiers",
        target_column="source_identifier",
        target_when={"all": [{"field": "entity_kind", "equals": "person"}, {"field": "source_system", "equals": "bioguide"}]},
        meaning="Resolve an amendment sponsor's Bioguide ID into SpicyEntities canonical person identity.",
    ),
    CrossCatalogLinkSpec(
        source_table="sam_exclusion_observations",
        source_column="uei",
        peer_alias="spicyentities",
        target_dataset="entity-identifiers",
        target_column="source_identifier",
        target_when={"all": [{"field": "entity_kind", "equals": "organization"}, {"field": "source_system", "equals": "sam"}]},
        meaning="Resolve a SAM exclusion UEI into SpicyEntities canonical organization identity.",
    ),
    CrossCatalogLinkSpec(
        source_table="sam_entities",
        source_column="uei",
        peer_alias="spicyentities",
        target_dataset="entity-identifiers",
        target_column="source_identifier",
        target_when={"all": [{"field": "entity_kind", "equals": "organization"}, {"field": "source_system", "equals": "sam"}]},
        meaning="Resolve a SAM registered entity UEI into SpicyEntities canonical organization identity.",
    ),
    CrossCatalogLinkSpec(
        source_table="usaspending_recipients",
        source_column="uei",
        peer_alias="spicyentities",
        target_dataset="entity-identifiers",
        target_column="source_identifier",
        target_when={"all": [{"field": "entity_kind", "equals": "organization"}, {"field": "source_system", "equals": "sam"}]},
        meaning="Resolve a USAspending recipient UEI into SpicyEntities canonical organization identity.",
    ),
    CrossCatalogLinkSpec(
        source_table="fec_committees",
        source_column="committee_id",
        peer_alias="spicyentities",
        target_dataset="entity-identifiers",
        target_column="source_identifier",
        target_when={"all": [{"field": "entity_kind", "equals": "organization"}, {"field": "source_system", "equals": "fec_committee"}]},
        meaning="Resolve an FEC committee ID into SpicyEntities canonical organization identity.",
    ),
    CrossCatalogLinkSpec(
        source_table="dockets",
        source_column="agency_code",
        peer_alias="spicyentities",
        target_dataset="entity-identifiers",
        target_column="source_identifier",
        target_when={"all": [{"field": "entity_kind", "equals": "organization"}, {"field": "source_system", "equals": "regulations_gov_agency"}]},
        meaning="Resolve a Regulations.gov agency code into SpicyEntities canonical federal agency identity.",
    ),
    CrossCatalogLinkSpec(
        source_table="court_courts",
        source_column="court_id",
        peer_alias="spicyentities",
        target_dataset="entity-identifiers",
        target_column="source_identifier",
        target_when={"all": [{"field": "entity_kind", "equals": "organization"}, {"field": "source_system", "equals": "courtlistener_court"}]},
        meaning="Resolve a CourtListener court ID into SpicyEntities canonical court identity.",
    ),
    # SpicyGov -> Congressional Tech (many_to_one against verified CT single-column primary keys)
    CrossCatalogLinkSpec(
        source_table="congress_bills",
        source_column="bill_id",
        peer_alias="congressional-tech",
        target_dataset="bills",
        target_column="bill_id",
        meaning="Link a SpicyGov Congress.gov bill to Congressional Tech hearing-referenced bill metadata.",
    ),
    CrossCatalogLinkSpec(
        source_table="members",
        source_column="bioguide_id",
        peer_alias="congressional-tech",
        target_dataset="members",
        target_column="bioguide_id",
        meaning="Link a SpicyGov congressional member to Congressional Tech committee hearing member records.",
    ),
    CrossCatalogLinkSpec(
        source_table="committees",
        source_column="system_code",
        peer_alias="congressional-tech",
        target_dataset="committees",
        target_column="system_code",
        meaning="Link a SpicyGov congressional committee to Congressional Tech committee archive records.",
    ),
)


def _extract_cross_catalog_relationships(
    table_names: Collection[str],
    *,
    imports: Mapping[str, Mapping[str, Any]] | None,
    peer_catalogs: Mapping[str, Any] | None = None,
) -> tuple[dict[str, Any], ...]:
    """Build verified cross-catalog ``many_to_one`` relationships for bound peer catalogs (ss-k8lf)."""
    if not imports:
        return ()
    peer_datasets_by_alias: dict[str, set[str]] = {}
    for alias, peer_ref in (peer_catalogs or {}).items():
        peer_dir = Path(peer_ref) if isinstance(peer_ref, (str, Path)) else None
        if peer_dir is not None and (peer_dir / "catalog.ddk.json").is_file():
            try:
                peer_cat = json.loads((peer_dir / "catalog.ddk.json").read_text(encoding="utf-8"))
                peer_datasets_by_alias[alias] = {
                    d["alias"] for d in (peer_cat.get("datasets") or ()) if isinstance(d, Mapping) and d.get("alias")
                }
            except (OSError, ValueError):
                pass

    table_set = set(table_names)
    rels: list[dict[str, Any]] = []
    for spec in CROSS_CATALOG_LINKS:
        if spec.peer_alias not in imports or spec.source_table not in table_set:
            continue
        known_peer_ds = peer_datasets_by_alias.get(spec.peer_alias)
        if known_peer_ds is not None and spec.target_dataset not in known_peer_ds:
            continue
        src_alias = _normalize_dataset_alias(spec.source_table)
        target_obj: dict[str, Any] = {
            "catalog": spec.peer_alias,
            "dataset": spec.target_dataset,
            "paths": [[{"field": spec.target_column}]],
        }
        if spec.target_when is not None:
            target_obj["when"] = json.loads(json.dumps(spec.target_when))
        rels.append({
            "id": (
                f"urn:spicy-regs:rel:{spec.source_table}:{spec.source_column}"
                f":to:{spec.peer_alias}:{spec.target_dataset}:{spec.target_column}"
            ),
            "source": {
                "dataset": src_alias,
                "paths": [[{"field": spec.source_column}]],
            },
            "target": target_obj,
            "cardinality": "many_to_one",
            "match": "equal",
            "nulls": "skip",
            "scope": "version_pair",
            "meaning": spec.meaning,
            "resolution": "unresolved_allowed",
            "unresolvedReason": "scope_boundary",
        })
    return tuple(rels)


def resolve_peer_catalog_imports(
    import_peers: Sequence[str] | Mapping[str, Path | str] | None,
    *,
    stage_dir: Path,
    fetcher: AnonymousPublicFetcher | None = None,
    storage: Any | None = None,
    user_agent: str = BRIDGE_USER_AGENT,
    allow_insecure_http: bool = False,
) -> tuple[dict[str, dict[str, str]], dict[str, Path]]:
    """Resolve peer catalog directories or remote R2 DDK prefixes into verified ``(imports, peer_catalogs)``.

    Each entry in ``import_peers`` may be:
    - A known default peer alias from ``DEFAULT_PEER_CATALOG_IMPORTS`` (e.g. ``'spicyentities'``,
      ``'congressional-tech'``), fetched anonymously over HTTPS/storage from its live pointer and
      SHA-256 verified against its release manifest and ``catalog.lock.json`` output-set inventory.
    - ``'<alias>=<local_dir>'`` pointing to a directory containing a complete DDK catalog output set.
    - ``'<alias>=<r2_prefix>'`` or ``'<alias>=https://<origin>/<prefix>'`` pointing to a remote
      DDK catalog prefix holding ``current.json``.
    """
    if not import_peers:
        return {}, {}

    items: list[tuple[str, str | Path | None]] = []
    if isinstance(import_peers, Mapping):
        for alias, target in import_peers.items():
            if target is not None and not isinstance(target, (str, Path)):
                raise BridgeError(f"Invalid catalog location for peer {alias!r}")
            items.append((str(alias).strip(), target))
    else:
        for raw in import_peers:
            if not isinstance(raw, str) or not raw.strip():
                raise BridgeError(f"Empty --import-peers entry: {raw!r}")
            for token in raw.split(","):
                tok = token.strip()
                if not tok or tok == "none":
                    continue
                if tok == "all":
                    for alias in DEFAULT_PEER_CATALOG_IMPORTS:
                        items.append((alias, None))
                elif "=" in tok:
                    alias, target = tok.split("=", 1)
                    items.append((alias.strip(), target.strip()))
                else:
                    items.append((tok, None))

    imports_out: dict[str, dict[str, str]] = {}
    peers_out: dict[str, Path] = {}
    origin_fetchers: dict[str, AnonymousPublicFetcher] = {}
    default_origin = fetcher.public_base_url.rstrip("/") if fetcher is not None else DEFAULT_PUBLIC_BASE_URL.rstrip("/")

    def _fetch_bytes(remote_key: str, *, origin: str | None = None) -> bytes:
        eff_origin = (origin or default_origin).rstrip("/")
        if eff_origin == default_origin:
            if storage is not None:
                return storage.get_bytes(remote_key)
            if fetcher is not None:
                raw_bytes, _ = fetcher(remote_key)
                return raw_bytes
        peer_fetcher = origin_fetchers.get(eff_origin)
        if peer_fetcher is None:
            peer_fetcher = AnonymousPublicFetcher(
                eff_origin,
                user_agent=fetcher.user_agent if fetcher is not None else user_agent,
                allow_insecure_http=allow_insecure_http,
            )
            origin_fetchers[eff_origin] = peer_fetcher
        raw_bytes, _ = peer_fetcher(remote_key)
        return raw_bytes

    for alias, explicit_target in items:
        if not alias or not re.fullmatch(r"[a-z][a-z0-9-]*", alias):
            raise BridgeError(f"Invalid peer catalog alias {alias!r}")
        if alias in imports_out:
            continue

        local_dir: Path | None = None
        remote_prefix: str | None = None
        peer_origin: str | None = None
        if explicit_target is not None:
            target_str = str(explicit_target)
            if target_str.startswith(("https://", "http://")):
                parsed = urlsplit(target_str)
                peer_origin = f"{parsed.scheme}://{parsed.netloc}"
                remote_prefix = parsed.path.strip("/")
            else:
                cand = Path(explicit_target)
                if cand.is_dir():
                    local_dir = cand.resolve()
                else:
                    remote_prefix = target_str.strip("/")
        elif alias in DEFAULT_PEER_CATALOG_IMPORTS:
            spec = DEFAULT_PEER_CATALOG_IMPORTS[alias]
            remote_prefix = spec.bridge_prefix
            peer_origin = spec.public_base_url
        else:
            raise BridgeError(
                f"Unknown peer catalog {alias!r}; use one of {sorted(DEFAULT_PEER_CATALOG_IMPORTS)} "
                f"or pass '{alias}=<local_dir_or_r2_prefix>'"
            )

        if local_dir is not None:
            cat_file = local_dir / "catalog.ddk.json"
            lock_file = local_dir / "catalog.lock.json"
            if not cat_file.is_file() or not lock_file.is_file():
                raise BridgeError(f"Peer catalog dir {local_dir} missing catalog.ddk.json or catalog.lock.json")
            cat_doc = json.loads(cat_file.read_bytes())
            lock_sha = sha256(lock_file.read_bytes()).hexdigest()
            imports_out[alias] = {
                "id": str(cat_doc["id"]),
                "audience": str(cat_doc.get("audience") or "public"),
                "lockSha256": lock_sha,
            }
            peers_out[alias] = local_dir
            continue

        assert remote_prefix is not None
        ptr = json.loads(_fetch_bytes(f"{remote_prefix}/current.json", origin=peer_origin))
        rel_meta = ptr.get("release_manifest") or {}
        rel_key = rel_meta.get("remote_key")
        if not isinstance(rel_key, str) or not rel_key:
            raise BridgeError(f"Peer pointer {remote_prefix}/current.json missing release_manifest.remote_key")
        rel_bytes = _fetch_bytes(rel_key, origin=peer_origin)
        expected_rel_sha = rel_meta.get("sha256")
        if isinstance(expected_rel_sha, str) and sha256(rel_bytes).hexdigest() != expected_rel_sha:
            raise BridgeError(f"Peer release manifest SHA-256 mismatch for {rel_key!r}")
        rel_doc = json.loads(rel_bytes)
        artifacts: dict[str, Mapping[str, Any]] = {}
        for art in rel_doc.get("catalog_artifacts") or ():
            if not isinstance(art, Mapping):
                continue
            art_name = art.get("name") or art.get("path")
            if isinstance(art_name, str) and art_name:
                artifacts[art_name] = art
        peer_stage = stage_dir / f"peer-{alias}"
        peer_stage.mkdir(parents=True, exist_ok=True)

        lock_art = artifacts.get("catalog.lock.json")
        if not lock_art or not isinstance(lock_art.get("remote_key"), str):
            raise BridgeError(f"Peer release manifest for {alias!r} missing catalog.lock.json")
        lock_payload = _fetch_bytes(lock_art["remote_key"], origin=peer_origin)
        lock_sha = sha256(lock_payload).hexdigest()
        exp_lock_sha = lock_art.get("sha256")
        if isinstance(exp_lock_sha, str) and lock_sha != exp_lock_sha:
            raise BridgeError(f"Peer {alias!r} catalog.lock.json SHA-256 mismatch")
        (peer_stage / "catalog.lock.json").write_bytes(lock_payload)

        # Fetch the complete output-set inventory declared in catalog.lock.json so DDK
        # load_catalog_artifacts() verifies exact companion membership and digests.
        lock_doc = json.loads(lock_payload)
        output_set = (lock_doc.get("extensions") or {}).get("urn:ddk:catalog:output-set")
        required_files: list[tuple[str, str | None]] = []
        if isinstance(output_set, list) and output_set:
            for row in output_set:
                if isinstance(row, Mapping) and isinstance(row.get("path"), str):
                    required_files.append((row["path"], row.get("sha256")))
        else:
            required_files = [("catalog.ddk.json", None), ("catalog.report.json", None)]

        stage_root = peer_stage.resolve()
        for rel_path, lock_item_sha in required_files:
            if not rel_path or rel_path.startswith("/") or ".." in PurePosixPath(rel_path).parts:
                raise BridgeError(f"Unsafe peer artifact path {rel_path!r} for {alias!r}")
            dest = (peer_stage / rel_path).resolve()
            if not dest.is_relative_to(stage_root) or dest == stage_root:
                raise BridgeError(f"Peer artifact path {rel_path!r} escapes staging directory for {alias!r}")
            art = artifacts.get(rel_path)
            if not art or not isinstance(art.get("remote_key"), str):
                raise BridgeError(f"Peer release manifest for {alias!r} missing required artifact {rel_path!r}")
            payload = _fetch_bytes(art["remote_key"], origin=peer_origin)
            actual_sha = sha256(payload).hexdigest()
            exp_art_sha = art.get("sha256")
            if isinstance(exp_art_sha, str) and actual_sha != exp_art_sha:
                raise BridgeError(f"Peer {alias!r} {rel_path} SHA-256 mismatch against release manifest")
            if isinstance(lock_item_sha, str) and actual_sha != lock_item_sha:
                raise BridgeError(f"Peer {alias!r} {rel_path} SHA-256 mismatch against catalog.lock.json")
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.write_bytes(payload)

        cat_doc = json.loads((peer_stage / "catalog.ddk.json").read_bytes())
        imports_out[alias] = {
            "id": str(cat_doc["id"]),
            "audience": str(cat_doc.get("audience") or "public"),
            "lockSha256": lock_sha,
        }
        peers_out[alias] = peer_stage

    return imports_out, peers_out


def _validate_indexed_collections(
    indexed_collections: Sequence[str] | None,
    *,
    extra_mappings: Sequence[SearchSourceMapping] | None = None,
) -> tuple[str, ...]:
    if indexed_collections is None:
        return ()
    if isinstance(indexed_collections, (str, bytes)):
        raise BridgeError(
            "indexed_collections must be a sequence of collection names, not a bare string "
            f"(got {indexed_collections!r})"
        )
    if extra_mappings:
        all_cols, by_col, _ = _index_search_source_mappings(
            _merge_search_source_mappings(SEARCH_SOURCE_MAPPINGS, extra_mappings)
        )
    else:
        all_cols, by_col = SEARCH_COLLECTIONS, SEARCH_SOURCES_BY_COLLECTION
    selected: list[str] = []
    seen: set[str] = set()
    for raw_col in indexed_collections:
        if not isinstance(raw_col, str) or not raw_col.strip():
            raise BridgeError(f"Invalid search collection entry: {raw_col!r}")
        col = raw_col.strip()
        if col in _RESERVED_SEARCH_COLLECTIONS or not _SEARCH_COLLECTION_RE.fullmatch(col):
            raise BridgeError(
                f"Invalid search collection {col!r}; supported collections: {', '.join(all_cols)}"
            )
        if col not in by_col:
            raise BridgeError(
                f"Unknown or unsupported search collection {col!r}; "
                f"supported non-comment collections: {', '.join(all_cols)}"
            )
        if col not in seen:
            seen.add(col)
            selected.append(col)
    return tuple(selected)


def build_search_source_map(
    *,
    indexed_collections: Sequence[str] | None,
    available_tables: Collection[str] | None = None,
    extra_mappings: Sequence[SearchSourceMapping] | None = None,
) -> dict[str, dict[str, Any]]:
    """Build a ``urn:ddk:search:source-map`` object restricted to explicitly indexed collections.

    Returns an empty dict when ``indexed_collections`` is ``None`` or empty so unindexed
    collections are never advertised as searchable in ``catalog.ddk.json``. When
    ``available_tables`` is provided, only entries whose underlying table is present in the
    bridge build are emitted.
    """
    enabled = _validate_indexed_collections(indexed_collections, extra_mappings=extra_mappings)
    if not enabled:
        return {}
    if extra_mappings:
        _, by_col, _ = _index_search_source_mappings(
            _merge_search_source_mappings(SEARCH_SOURCE_MAPPINGS, extra_mappings)
        )
    else:
        by_col = SEARCH_SOURCES_BY_COLLECTION
    available_set = set(available_tables) if available_tables is not None else None
    source_map: dict[str, dict[str, Any]] = {}
    for col in enabled:
        for entry in by_col[col]:
            if available_set is not None and entry.table_name not in available_set:
                continue
            source_map[entry.source_id] = entry.to_ddk_target()
    return source_map


def _parse_indexed_collections_arg(
    raw: Sequence[str] | None,
    *,
    extra_mappings: Sequence[SearchSourceMapping] | None = None,
) -> tuple[str, ...] | None:
    if not raw:
        return None
    if extra_mappings:
        all_cols, _, _ = _index_search_source_mappings(
            _merge_search_source_mappings(SEARCH_SOURCE_MAPPINGS, extra_mappings)
        )
    else:
        all_cols = SEARCH_COLLECTIONS
    tokens: list[str] = []
    for item in raw:
        if not isinstance(item, str) or not item.strip():
            raise BridgeError(f"Empty --indexed-collections argument: {item!r}")
        for part in item.split(","):
            slug = part.strip()
            if not slug:
                raise BridgeError(f"Empty collection token in --indexed-collections: {item!r}")
            tokens.append(slug)
    if set(tokens) == {"none"}:
        return None
    expanded: list[str] = []
    for slug in tokens:
        if slug == "all":
            expanded.extend(all_cols)
        elif slug == "none":
            raise BridgeError("Cannot combine 'none' with other --indexed-collections values")
        else:
            expanded.append(slug)
    return _validate_indexed_collections(expanded, extra_mappings=extra_mappings)


def _parse_utc_timestamp(value: str, *, label: str) -> datetime:
    if not isinstance(value, str) or not value.strip():
        raise BridgeError(f"{label} must be a non-empty ISO-8601 UTC timestamp, got {value!r}")
    text = value.strip()
    try:
        dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError as exc:
        raise BridgeError(f"Invalid ISO-8601 timestamp for {label}: {value!r}") from exc
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _format_utc_timestamp(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class Boto3BridgeStorageAdapter:
    """DDK ``ObjectStoragePort`` over ``r2.verified_target_client()`` enforcing zero-copy and prefix isolation.

    Invariants enforced on every write:
    - Hard-refuses any ``.parquet`` PUT (``CATALOG-ZERO-COPY-VIOLATION``).
    - Refuses keys outside the configured prefix. Only the federation can stage graph and SQL objects.
    - Sets ``Cache-Control: no-store`` and requires CAS (``IfNoneMatch='*'`` or ``IfMatch=<etag>``)
      on ``ddk-catalogs/spicy-regs/current.json``.
    - Sets ``Cache-Control: public, max-age=31536000, immutable`` and enforces create-only
      ``IfNoneMatch='*'`` on all ``ddk-catalogs/spicy-regs/releases/<release_id>/*`` objects.
    - Strictly additive: ``delete_object`` is always refused.
    """

    def __init__(
        self,
        client: Any | None = None,
        *,
        bucket: str | None = None,
        bridge_prefix: str = BRIDGE_PREFIX,
        pointer_key: str | None = None,
    ) -> None:
        if client is None:
            verified_client, verified_bucket = r2.verified_target_client()
            if bucket is not None and bucket.strip() != verified_bucket:
                raise ValueError(
                    f"Requested bucket {bucket!r} differs from verified target bucket {verified_bucket!r}"
                )
            self.client = verified_client
            self.bucket = verified_bucket
        else:
            for method_name in ("head_object", "get_object", "put_object"):
                if not callable(getattr(client, method_name, None)):
                    raise TypeError(f"S3/R2 storage client requires callable {method_name}()")
            resolved_bucket = (bucket if bucket is not None else DEFAULT_BUCKET).strip()
            if not resolved_bucket:
                raise ValueError(f"Invalid bucket: {bucket!r}")
            self.client = client
            self.bucket = resolved_bucket

        self.thread_safe = client is None
        self.bridge_prefix = validate_bridge_prefix(bridge_prefix)
        self.releases_prefix = f"{self.bridge_prefix}/releases"
        resolved_pointer = (
            _safe_rel_path(pointer_key, label="pointer_key", allow_equals=False)
            if pointer_key is not None
            else f"{self.bridge_prefix}/current.json"
        )
        if not resolved_pointer.startswith(f"{self.bridge_prefix}/") or resolved_pointer.lower().endswith(".parquet"):
            raise ValueError(
                f"pointer_key {resolved_pointer!r} must reside inside {self.bridge_prefix + '/'!r} and not be .parquet"
            )
        self.pointer_key = resolved_pointer
        self.put_keys: list[str] = []
        self.put_records: list[dict[str, Any]] = []

    def head_object(self, key: str) -> dict[str, Any]:
        safe_key = _safe_rel_path(key, allow_equals=True)
        try:
            resp = self.client.head_object(Bucket=self.bucket, Key=safe_key)
        except Exception as exc:
            if _http_status_from_client_error(exc) == 404:
                raise _catalog_error("CATALOG-OBJECT-MISSING", f"Remote object missing: {safe_key}") from exc
            raise
        return {
            "key": safe_key,
            "etag": _clean_etag(resp.get("ETag")),
            "size": resp.get("ContentLength"),
            "contentType": resp.get("ContentType"),
        }

    def get_bytes(
        self,
        key: str,
        *,
        byte_range: tuple[int, int] | None = None,
        if_match: str | None = None,
    ) -> bytes:
        safe_key = _safe_rel_path(key, allow_equals=True)
        kwargs: dict[str, Any] = {"Bucket": self.bucket, "Key": safe_key}
        if byte_range is not None:
            start, end = byte_range
            if (
                not isinstance(start, int)
                or isinstance(start, bool)
                or not isinstance(end, int)
                or isinstance(end, bool)
                or start < 0
                or end < start
            ):
                raise ValueError(f"Invalid byte_range for {safe_key!r}: {byte_range!r}")
            kwargs["Range"] = f"bytes={start}-{end}"
        if if_match is not None:
            kwargs["IfMatch"] = _clean_etag(if_match) or if_match
        try:
            resp = self.client.get_object(**kwargs)
        except Exception as exc:
            status = _http_status_from_client_error(exc)
            if status == 404:
                raise _catalog_error("CATALOG-OBJECT-MISSING", f"Remote object missing: {safe_key}") from exc
            if status == 412:
                raise _catalog_error("CATALOG-UPSTREAM-MUTATED", f"Precondition failed reading {safe_key}") from exc
            raise
        body = resp["Body"]
        try:
            return bytes(body.read())
        finally:
            close = getattr(body, "close", None)
            if callable(close):
                close()

    def put_bytes(
        self,
        key: str,
        data: bytes,
        *,
        content_type: str = "application/octet-stream",
        if_match: str | None = None,
        if_none_match: bool = False,
    ) -> dict[str, Any]:
        safe_key = _safe_rel_path(key, allow_equals=True)
        if safe_key.lower().endswith(".parquet"):
            raise _catalog_error(
                "CATALOG-ZERO-COPY-VIOLATION",
                f"Zero-copy DDK bridge forbids uploading Parquet objects: {safe_key!r}",
            )
        prefix_slash = f"{self.bridge_prefix}/"
        if not safe_key.startswith(prefix_slash):
            raise _catalog_error(
                "CATALOG-WRITE-OUTSIDE-PREFIX",
                f"DDK bridge refuses writes outside isolated prefix {prefix_slash!r}: {safe_key!r}",
            )
        if if_match is not None and if_none_match:
            raise ValueError("Cannot specify both if_match and if_none_match")

        clean_if_match = _clean_etag(if_match) if if_match is not None else None
        if safe_key == self.pointer_key:
            if not if_none_match and not clean_if_match:
                raise _catalog_error(
                    "CATALOG-REMOTE-CONFLICT",
                    f"CAS precondition (if_none_match=True or if_match) is required when writing {safe_key!r}",
                )
            cache_control = CACHE_CONTROL_POINTER
        else:
            if self.bridge_prefix == FEDERATION_PREFIX:
                is_federation_asset_key = _load_ddk_federation().is_federation_asset_key
                federation_pointer_key = f"{FEDERATION_PREFIX}/current.json"
                if safe_key == federation_pointer_key or not is_federation_asset_key(FEDERATION_PREFIX, safe_key):
                    raise _catalog_error(
                        "CATALOG-WRITE-OUTSIDE-PREFIX",
                        f"Non-pointer federation write is not an authorized federation asset: {safe_key!r}",
                    )
            else:
                releases_slash = f"{self.releases_prefix}/"
                if not safe_key.startswith(releases_slash):
                    raise _catalog_error(
                        "CATALOG-WRITE-OUTSIDE-PREFIX",
                        f"Non-pointer bridge writes must live under {releases_slash!r}: {safe_key!r}",
                    )
            if not if_none_match or clean_if_match is not None:
                raise _catalog_error(
                    "CATALOG-REMOTE-CONFLICT",
                    f"Immutable release artifact {safe_key!r} requires create-only if_none_match=True",
                )
            cache_control = CACHE_CONTROL_IMMUTABLE

        payload = bytes(data)
        kwargs: dict[str, Any] = {
            "Bucket": self.bucket,
            "Key": safe_key,
            "Body": payload,
            "ContentType": content_type,
            "CacheControl": cache_control,
        }
        if clean_if_match is not None:
            kwargs["IfMatch"] = clean_if_match
        if if_none_match:
            kwargs["IfNoneMatch"] = "*"

        try:
            resp = self.client.put_object(**kwargs)
        except Exception as exc:
            if _http_status_from_client_error(exc) == 412:
                raise _catalog_error(
                    "CATALOG-REMOTE-CONFLICT",
                    f"CAS precondition failed writing {safe_key}",
                ) from exc
            raise

        etag = _clean_etag(resp.get("ETag"))
        digest = sha256(payload).hexdigest()
        record = {
            "key": safe_key,
            "etag": etag,
            "sha256": digest,
            "bytes": len(payload),
            "content_type": content_type,
            "cache_control": cache_control,
            "if_match": clean_if_match,
            "if_none_match": if_none_match,
        }
        self.put_keys.append(safe_key)
        self.put_records.append(record)
        return {
            "key": safe_key,
            "etag": etag,
            "sha256": digest,
            "bytes": len(payload),
            "cacheControl": cache_control,
        }

    def delete_object(self, key: str) -> None:
        raise _catalog_error(
            "CATALOG-READONLY-DELETE",
            f"DDK bridge storage is strictly additive; refusing delete of {key!r}",
        )


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


_ReadResult = TypeVar("_ReadResult")


def _read_with_timeout_retry(method: str, url: str, read: Callable[[], _ReadResult]) -> _ReadResult:
    """Retry only the timed-out public read, after the first connection has closed."""
    try:
        try:
            return read()
        except TimeoutError:
            print(f"{method} timed out for {url}. Retrying once.", file=sys.stderr)
            return read()
    except OSError as exc:
        raise _catalog_error("CATALOG-REMOTE-IO", f"Failed {method} {url}: {exc}") from exc


class AnonymousPublicFetcher:
    """No-redirect anonymous HTTPS/HTTP fetcher with explicit ``User-Agent`` propagation.

    Exposes ``.user_agent`` and ``.fetch_url`` matching ``ddk.publication._build_anonymous_http_fetcher``
    so ``ddk.publication.verify_http_consumer_readback`` propagates ``User-Agent`` to Range footer reads.
    """

    thread_safe = True

    def __init__(
        self,
        public_base_url: str = DEFAULT_PUBLIC_BASE_URL,
        *,
        user_agent: str = BRIDGE_USER_AGENT,
        timeout: float = 30.0,
        allow_insecure_http: bool = False,
    ) -> None:
        self.public_base_url = validate_public_base_url(
            public_base_url,
            allow_insecure_http=allow_insecure_http,
        )
        self.user_agent = (user_agent or "").strip() or BRIDGE_USER_AGENT
        self.timeout = float(timeout)
        self.allow_insecure_http = bool(allow_insecure_http)
        self._opener = urllib.request.build_opener(_NoRedirectHandler())

    def url_for_key(self, rel_key: str) -> str:
        safe_key = _safe_rel_path(rel_key, allow_equals=True)
        url = f"{self.public_base_url}/{safe_key}"
        if not url.startswith(self.public_base_url + "/"):
            raise _catalog_error("CATALOG-REMOTE-IO", f"Key {rel_key!r} escaped public_base_url")
        return url

    def _request_headers(self, *, byte_range: tuple[int, int] | None = None) -> dict[str, str]:
        headers = {
            "User-Agent": self.user_agent,
            "Cache-Control": "no-cache",
            "Accept-Encoding": "identity",
        }
        if byte_range is not None:
            start, end = byte_range
            if (
                not isinstance(start, int)
                or isinstance(start, bool)
                or not isinstance(end, int)
                or isinstance(end, bool)
                or start < 0
                or end < start
            ):
                raise ValueError(f"Invalid byte_range: {byte_range!r}")
            headers["Range"] = f"bytes={start}-{end}"
        return headers

    def fetch_url(
        self,
        url: str,
        *,
        byte_range: tuple[int, int] | None = None,
    ) -> tuple[bytes, str | None]:
        clean_url = _validate_http_url(url, allow_insecure_http=self.allow_insecure_http, allow_path=True)
        return _read_with_timeout_retry("GET", clean_url, lambda: self._get_once(clean_url, byte_range))

    def _get_once(
        self, clean_url: str, byte_range: tuple[int, int] | None,
    ) -> tuple[bytes, str | None]:
        req = urllib.request.Request(
            clean_url,
            method="GET",
            headers=self._request_headers(byte_range=byte_range),
        )
        try:
            with self._opener.open(req, timeout=self.timeout) as resp:
                status = getattr(resp, "status", 200)
                if status in {301, 302, 303, 307, 308}:
                    raise _catalog_error("CATALOG-REMOTE-REDIRECT", f"Refusing HTTP {status} redirect for {clean_url}")
                if byte_range is not None and status != 206:
                    raise _catalog_error(
                        "CATALOG-REMOTE-INCOMPLETE",
                        f"Expected HTTP 206 Partial Content for range read of {clean_url}, got HTTP {status}",
                    )
                if byte_range is None:
                    body = resp.read()
                else:
                    start, end = byte_range
                    size = end - start + 1
                    content_range = resp.headers.get("Content-Range") or ""
                    body = resp.read(size + 1)
                    if not content_range.startswith(f"bytes {start}-{end}/") or len(body) != size:
                        raise _catalog_error(
                            "CATALOG-REMOTE-INCOMPLETE", f"Unexpected HTTP range for {clean_url}: {content_range!r}"
                        )
                etag = _clean_etag(resp.headers.get("ETag"))
                return body, etag
        except urllib.error.HTTPError as exc:
            if exc.code in {301, 302, 303, 307, 308}:
                raise _catalog_error(
                    "CATALOG-REMOTE-REDIRECT",
                    f"Refusing HTTP {exc.code} redirect for {clean_url}",
                ) from exc
            err = _catalog_error("CATALOG-REMOTE-IO", f"HTTP {exc.code} fetching {clean_url}")
            setattr(err, "http_status", exc.code)
            raise err from exc
        except urllib.error.URLError as exc:
            if isinstance(exc.reason, TimeoutError):
                raise exc.reason from exc
            raise _catalog_error("CATALOG-REMOTE-IO", f"Failed to fetch {clean_url}: {exc.reason}") from exc

    def head_url(self, url: str) -> dict[str, Any]:
        clean_url = _validate_http_url(url, allow_insecure_http=self.allow_insecure_http, allow_path=True)
        return _read_with_timeout_retry("HEAD", clean_url, lambda: self._head_once(clean_url))

    def _head_once(self, clean_url: str) -> dict[str, Any]:
        parts = urlsplit(clean_url)
        conn_cls = http.client.HTTPSConnection if parts.scheme == "https" else http.client.HTTPConnection
        conn = conn_cls(parts.hostname or "", parts.port, timeout=self.timeout)
        target = parts.path or "/"
        try:
            conn.request(
                "HEAD",
                target,
                headers={
                    "User-Agent": self.user_agent,
                    "Accept-Encoding": "identity",
                },
            )
            resp = conn.getresponse()
            resp.read()
            if resp.status in {301, 302, 303, 307, 308}:
                raise _catalog_error("CATALOG-REMOTE-REDIRECT", f"Refusing HTTP {resp.status} redirect on HEAD {clean_url}")
            if resp.status == 404:
                raise _catalog_error("CATALOG-OBJECT-MISSING", f"Remote object missing (HTTP 404): {clean_url}")
            if resp.status not in {200, 206}:
                err = _catalog_error("CATALOG-REMOTE-IO", f"HTTP {resp.status} on HEAD {clean_url}")
                setattr(err, "http_status", resp.status)
                raise err
            raw_len = resp.getheader("Content-Length")
            size = int(raw_len) if raw_len is not None and raw_len.isdigit() else None
            return {
                "url": clean_url,
                "status": resp.status,
                "etag": _clean_etag(resp.getheader("ETag")),
                "size": size,
                "contentType": resp.getheader("Content-Type"),
            }
        finally:
            conn.close()

    def head_key(self, rel_key: str) -> dict[str, Any]:
        safe_key = _safe_rel_path(rel_key, allow_equals=True)
        meta = self.head_url(self.url_for_key(safe_key))
        return {
            "key": safe_key,
            "etag": meta["etag"],
            "size": meta["size"],
            "contentType": meta["contentType"],
        }

    def get_range(self, rel_key: str, start: int, end: int) -> bytes:
        url = self.url_for_key(rel_key)
        try:
            body, _ = self.fetch_url(url, byte_range=(start, end))
        except Exception as exc:
            if getattr(exc, "http_status", None) == 404:
                raise _catalog_error("CATALOG-OBJECT-MISSING", f"Remote object missing: {rel_key}") from exc
            raise
        return body

    def __call__(self, rel_key: str) -> tuple[bytes, str | None]:
        return self.fetch_url(self.url_for_key(rel_key))


class PublicHttpReadOnlyStorage:
    """Read-only object storage over the public bridge origin for Parquet schema verification."""

    thread_safe = True

    def __init__(self, fetcher: AnonymousPublicFetcher) -> None:
        self.fetcher = fetcher

    def head_object(self, key: str) -> dict[str, Any]:
        return self.fetcher.head_key(key)

    def get_bytes(
        self,
        key: str,
        *,
        byte_range: tuple[int, int] | None = None,
        if_match: str | None = None,
    ) -> bytes:
        safe_key = _safe_rel_path(key, allow_equals=True)
        if byte_range is not None:
            if byte_range[1] - byte_range[0] + 1 > MAX_PARQUET_FOOTER_BYTES:
                raise BridgeError(f"Parquet range exceeds the {MAX_PARQUET_FOOTER_BYTES}-byte budget for {safe_key}")
            return self.fetcher.get_range(safe_key, byte_range[0], byte_range[1])
        try:
            body, _ = self.fetcher(safe_key)
        except Exception as exc:
            if getattr(exc, "http_status", None) == 404:
                raise _catalog_error("CATALOG-OBJECT-MISSING", f"Remote object missing: {safe_key}") from exc
            raise
        return body

    def put_bytes(
        self,
        key: str,
        data: bytes,
        *,
        content_type: str = "application/octet-stream",
        if_match: str | None = None,
        if_none_match: bool = False,
    ) -> dict[str, Any]:
        raise _catalog_error(
            "CATALOG-READONLY-DRYRUN",
            f"Read-only dry-run storage forbids writes (refused PUT {key!r})",
        )


@dataclass(frozen=True)
class CollectedMember:
    """One pre-existing immutable Parquet file discovered from live R2 manifests."""

    table_name: str
    remote_key: str
    url: str
    sha256: str
    size: int
    rows: int
    partition_values: Mapping[str, str]
    output_name: str

    def __post_init__(self) -> None:
        """Hold the size rule on the type, so no way of making a member can put an unmeasured file in the catalog."""
        _positive_byte_size(self.size, label=f"{self.remote_key} size")


@dataclass(frozen=True)
class CollectedTable:
    """One logical table paired with its committed ODCS contract and immutable Parquet member(s)."""

    family: str
    table_name: str
    domain: str
    contract: Mapping[str, Any]
    contract_path: Path
    contract_sha256: str
    schema_obj: Mapping[str, Any]
    arrow_schema: pa.Schema
    partition_keys: tuple[str, ...]
    members: tuple[CollectedMember, ...]
    generation_digest: str
    #: When the publisher selected this generation. Not when the source last changed its data.
    published_at: str | None = None


@dataclass(frozen=True)
class PilotCollection:
    """Deterministic collection of pilot-wave tables, Arrow schemas, relationships, and provenance."""

    families: tuple[str, ...]
    tables: tuple[CollectedTable, ...]
    declared_schemas: Mapping[str, pa.Schema]
    relationships: tuple[dict[str, Any], ...]
    product: dict[str, Any]
    observed_at: str
    public_base_url: str
    bridge_prefix: str
    source_index_sha256: str | None
    source_index_etag: str | None
    rulemaking_snapshot_id: str | None
    rulemaking_latest_sha256: str | None
    rulemaking_manifest_sha256: str | None
    odcs_manifest_sha256: str
    family_generations: Mapping[str, str]
    rollup_inputs: dict[str, dict[str, dict]]
    #: Tables a live family declares but has not published yet, left out of an automatic ``all`` selection.
    unpublished_tables: Mapping[str, list[str]] = field(default_factory=dict)

    @property
    def member_count(self) -> int:
        return sum(len(t.members) for t in self.tables)

    @property
    def total_bytes(self) -> int:
        return sum(m.size for t in self.tables for m in t.members)

    @property
    def total_rows(self) -> int:
        return sum(m.rows for t in self.tables for m in t.members)


def _strip_sha256_prefix(value: Any, *, label: str) -> str:
    if not isinstance(value, str):
        raise BridgeError(f"{label} must be a SHA-256 string, got {value!r}")
    digest = value.removeprefix("sha256:")
    if not _HEX64_RE.fullmatch(digest):
        raise BridgeError(f"{label} is not a valid 64-hex lowercase sha256: {value!r}")
    return digest


def _positive_byte_size(value: Any, *, label: str) -> int:
    """Refuse a size that no Parquet file can have, instead of letting ``int()`` read ``True`` or ``1.5`` as 1."""
    if not pub.is_positive_byte_size(value):
        raise BridgeError(f"{label} must be a positive integer, got {value!r}")
    return value


def _parse_hive_partition(rel_key: str) -> dict[str, str]:
    parsed: dict[str, str] = {}
    for seg in PurePosixPath(rel_key).parts[1:-1]:
        if "=" not in seg:
            raise BridgeError(f"Split member key {rel_key!r} contains non-Hive segment {seg!r}")
        col, val = seg.split("=", 1)
        if not col or not val or col in parsed:
            raise BridgeError(f"Malformed or duplicate Hive partition segment {seg!r} in {rel_key!r}")
        parsed[col] = val
    return parsed


def _ddk_join_field_type(prop: Mapping[str, Any]) -> str | None:
    """Mirror ``ddk.catalog_access.field_type`` so emitted relationships stay inside DDK's equality profile."""
    logical = prop.get("logicalType")
    physical = str(prop.get("physicalType") or "").lower()
    if physical in {"binary", "bytes", "bytea", "blob", "varbinary", "fixed_size_binary"}:
        return "binary"
    raw_opts = prop.get("logicalTypeOptions")
    opts: Mapping[str, Any] = raw_opts if isinstance(raw_opts, Mapping) else {}
    if logical == "string" and opts.get("format") in {"byte", "binary"}:
        return None
    if logical == "date":
        calendars = [
            item.get("value")
            for item in prop.get("customProperties", ())
            if isinstance(item, Mapping) and item.get("vendor") == "ddk" and item.get("property") == "calendar"
        ]
        if calendars and calendars != ["gregorian"]:
            return None
    if logical in {"integer", "string", "date"}:
        return str(logical)
    return None


def _odcs_primary_key_columns(schema_obj: Mapping[str, Any]) -> tuple[str, ...]:
    primary = [
        prop
        for prop in schema_obj.get("properties", ())
        if isinstance(prop, Mapping) and prop.get("primaryKey") is True and isinstance(prop.get("name"), str)
    ]
    if not primary:
        return ()
    if len(primary) == 1:
        return (primary[0]["name"],)
    return tuple(
        prop["name"]
        for prop in sorted(primary, key=lambda item: int(item.get("primaryKeyPosition", -1)))
    )


#: ``table_joins.json`` leaves these links out of ``joins``: a resolver's ID counts only where its row says the
#: match was resolved, and a member-vote term copies the IDs that ``member_votes`` already joins on. A catalog
#: link can state the condition. Counted on live data on 2026-12-23: each finds at least 96% of its distinct IDs
#: and none matches more than one row.
_RESOLVED = {"field": "resolution_status", "equals": "resolved"}
_COPIED_ID_LINKS: tuple[tuple[str, str, str, Mapping[str, str] | None, str], ...] = (
    ("scorecard_member_links", "bioguide_id", "members", _RESOLVED,
     "The member of Congress that the scorecard's name was matched to."),
    ("scorecard_item_links", "vote_id", "roll_call_votes", _RESOLVED,
     "The roll call vote that the scorecard item was matched to."),
    ("scorecard_item_links", "bill_id", "congress_bills", _RESOLVED,
     "The bill that the scorecard item was matched to."),
    ("member_vote_terms", "vote_id", "roll_call_votes", None, "The roll call vote."),
    ("member_vote_terms", "bioguide_id", "members", None,
     "The member who voted. It is blank where the member couldn't be identified."),
)


#: Links that ``joins`` can't state, or that it keeps out of the SQL server's routes: a column that holds two kinds
#: of ID, each named by another column; a list, where every item is an ID; and three keys that ``table_joins`` files
#: under processing. Counted on live data on 2026-12-26 (docs/evidence/join-missing-links-2026-12-26.json).
#: Each is (table, path, other table, its column, condition, cardinality, meaning).
#: A cardinality ending in ``one`` needs the other table's declared key; ``record_issues`` declares volume and issue.
_CATALOG_LINKS: tuple[
    tuple[str, tuple[Mapping[str, Any], ...], str, str, Mapping[str, str] | None, str, str], ...
] = (
    *(
        ("fec_relationships", ({"field": f"{side}_id"},), parent, f"{kind}_id",
         {"field": f"{side}_type", "equals": kind}, cardinality, meaning)
        for side, kind, parent, cardinality, meaning in (
            ("subject", "committee", "fec_committees", "many_to_one", "The committee that the row is about."),
            ("subject", "candidate", "fec_candidate_history", "many_to_many",
             "The candidate that the row is about, with one match for each two-year cycle."),
            ("object", "committee", "fec_committees", "many_to_one", "The committee that it is connected to."),
            ("object", "candidate", "fec_candidate_history", "many_to_many",
             "The candidate that it is connected to, with one match for each two-year cycle."),
        )
    ),
    ("comment_periods", ({"field": "proceeding_ids"}, {"each": True}), "proceedings", "proceeding_id",
     None, "many_to_many", "The rulemakings that the comment period belongs to."),
    ("comment_periods", ({"field": "docket_ids"}, {"each": True}), "dockets", "docket_id",
     None, "many_to_many", "The dockets that take the comments."),
    ("comment_periods", ({"field": "rins"}, {"each": True}), "regulatory_agenda_items", "rin",
     None, "many_to_many", "The planned rules that the comment period is for."),
    ("house_communications", ({"field": "record_package_id"},), "record_issues", "package_id",
     None, "unknown", "The issue of the Congressional Record that lists the communication."),
    ("scorecard_snapshots", ({"field": "scorecard_id"},), "scorecards", "scorecard_id",
     None, "many_to_one", "The scorecard that the copy is of."),
    ("native_legal_references", ({"field": "scope_id"},), "native_legal_reference_reads", "scope_id",
     None, "many_to_one", "The text that the citation was found in."),
)


def _catalog_link(
    child: str, path: Sequence[Mapping[str, Any]], parent: str, parent_column: str,
    when: Mapping[str, str] | None, cardinality: str, meaning: str,
) -> dict[str, Any]:
    """One link that the catalog states itself, where a key without a match is allowed."""
    return {
        "id": f"urn:spicy-regs:rel:{child}:{path[0]['field']}:to:{parent}:{parent_column}",
        "source": {
            "dataset": _normalize_dataset_alias(child),
            "paths": [[dict(step) for step in path]],
            **({"when": dict(when)} if when else {}),
        },
        "target": {"dataset": _normalize_dataset_alias(parent), "paths": [[{"field": parent_column}]]},
        "match": "equal",
        "cardinality": cardinality,
        "scope": "same_release",
        "resolution": "unresolved_allowed",
        "unresolvedReason": "scope_boundary",
        "meaning": meaning,
        "nulls": "skip",
    }


def _copied_id_relationships(props_by_table: Mapping[str, Mapping[str, Any]]) -> Iterator[dict[str, Any]]:
    """State ``_COPIED_ID_LINKS`` and ``_CATALOG_LINKS`` between the tables and columns that this release holds."""
    copied = (
        (child, ({"field": column},), parent, column, when, "many_to_one", meaning)
        for child, column, parent, when, meaning in _COPIED_ID_LINKS
    )
    for child, path, parent, parent_column, when, cardinality, meaning in (*copied, *_CATALOG_LINKS):
        needed = {path[0]["field"], *([when["field"]] if when else [])}
        if needed <= props_by_table.get(child, {}).keys() and parent_column in props_by_table.get(parent, {}):
            yield _catalog_link(child, path, parent, parent_column, when, cardinality, meaning)


#: Compares the first five digits of two ZIP Codes, with or without the last four. The DDK viewer runs this rule from
#: viewer/src/domain/link-rules.ts; an older viewer hides a link that names a rule it doesn't have.
_ZIP_RULE = {"id": "urn:ddk:rule:zip-first-five", "version": "1.0.0"}


def _extract_ddk_relationships(
    tables: Sequence[CollectedTable],
    *,
    joins_path: Path = odcs_contracts.DEFAULT_TABLE_JOINS_PATH,
) -> tuple[dict[str, Any], ...]:
    """Filter verified ``table_joins.json`` edges to DDK-valid same-release catalog relationships."""
    if not joins_path.is_file():
        return ()
    joins_doc = json.loads(joins_path.read_bytes())
    raw_joins = joins_doc.get("joins") if isinstance(joins_doc, Mapping) else None
    if not isinstance(raw_joins, list):
        return ()

    props_by_table: dict[str, dict[str, Mapping[str, Any]]] = {}
    pk_by_table: dict[str, tuple[str, ...]] = {}
    for table in tables:
        props_by_table[table.table_name] = {
            prop["name"]: prop
            for prop in table.schema_obj.get("properties", ())
            if isinstance(prop, Mapping) and isinstance(prop.get("name"), str)
        }
        pk_by_table[table.table_name] = _odcs_primary_key_columns(table.schema_obj)

    relationships: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    for join in raw_joins:
        if not isinstance(join, Mapping):
            continue
        child = join.get("child")
        parent = join.get("parent")
        if child not in props_by_table or parent not in props_by_table:
            continue
        child_cols = tuple(join.get("child_columns") or ())
        parent_cols = tuple(join.get("parent_columns") or ())
        if not child_cols or len(child_cols) != len(parent_cols):
            continue
        if not all(isinstance(c, str) and c in props_by_table[child] for c in child_cols):
            continue
        if not all(isinstance(p, str) and p in props_by_table[parent] for p in parent_cols):
            continue

        compatible = True
        for c_col, p_col in zip(child_cols, parent_cols):
            c_prop = props_by_table[child][c_col]
            p_prop = props_by_table[parent][p_col]
            c_type = _ddk_join_field_type(c_prop)
            p_type = _ddk_join_field_type(p_prop)
            if c_type is None or p_type is None or c_type != p_type:
                compatible = False
                break
            if c_prop.get("logicalType") == "string" and p_prop.get("logicalType") == "string":
                raw_c_opts = c_prop.get("logicalTypeOptions")
                raw_p_opts = p_prop.get("logicalTypeOptions")
                c_opts: Mapping[str, Any] = raw_c_opts if isinstance(raw_c_opts, Mapping) else {}
                p_opts: Mapping[str, Any] = raw_p_opts if isinstance(raw_p_opts, Mapping) else {}
                if (
                    ("pattern" in c_opts and "pattern" in p_opts and c_opts["pattern"] != p_opts["pattern"])
                    or ("format" in c_opts and "format" in p_opts and c_opts["format"] != p_opts["format"])
                ):
                    compatible = False
                    break
        if not compatible:
            continue

        if f"{child}.{'+'.join(child_cols)} -> {parent}.{'+'.join(parent_cols)}" in table_joins.NOT_IN_CATALOG:
            continue
        rel_id = f"urn:spicy-regs:rel:{child}:{'.'.join(child_cols)}:to:{parent}:{'.'.join(parent_cols)}"
        child_filter = sorted((join.get("child_filter") or {}).items())
        if any(field not in props_by_table[child] for field, _ in child_filter):
            continue  # Without its condition the link would also run on rows it isn't meant for.
        if child_filter:
            rel_id += ":when:" + ".".join(field for field, _ in child_filter)
        normalization = join.get("normalization") or {}
        by_zip = "zip5" in (*normalization.get("child_transforms", ()), *normalization.get("parent_transforms", ()))
        if by_zip:
            if len(child_cols) != 1:
                continue  # The rule compares one ZIP Code with another.
            rel_id += ":by:zip-first-five"
        if rel_id in seen_ids:
            continue
        seen_ids.add(rel_id)

        raw_card = str(join.get("expected_cardinality") or "unspecified")
        parent_pk = pk_by_table[parent]
        if raw_card == "one" and (not parent_pk or parent_cols == parent_pk):
            cardinality = "many_to_one"
        elif raw_card == "many":
            cardinality = "many_to_many"
        else:
            cardinality = "unknown"

        kind = str(join.get("kind") or "unmeasured")
        missing = int(join.get("baseline_missing") or 0)
        floor_pct = join.get("floor_pct")
        if kind == "complete" and missing == 0 and (floor_pct is None or float(floor_pct) >= 100.0):
            resolution = "required"
            unresolved_reason = None
        else:
            resolution = "unresolved_allowed"
            unresolved_reason = {
                "complete": "publisher_defect",
                "scope": "scope_boundary",
                "design": "design_optional",
                "empty": "unmeasured",
                "unmeasured": "unmeasured",
            }.get(kind, "unmeasured")

        reason_text = str(join.get("reason") or "").strip()
        meaning = reason_text or f"Join {child}({', '.join(child_cols)}) to {parent}({', '.join(parent_cols)})."
        source: dict[str, Any] = {
            "dataset": _normalize_dataset_alias(child),
            "paths": [[{"field": col}] for col in child_cols],
        }
        rel_doc: dict[str, Any] = {
            "id": rel_id,
            "source": source,
            "target": {
                "dataset": _normalize_dataset_alias(parent),
                "paths": [[{"field": col}] for col in parent_cols],
            },
            "match": "project_rule" if by_zip else "equal",
            **({"rule": dict(_ZIP_RULE)} if by_zip else {}),
            "cardinality": cardinality,
            "scope": "same_release",
            "resolution": resolution,
            "meaning": meaning,
            "nulls": "skip",
        }
        if child_filter:
            clauses = [{"field": field, "equals": value} for field, value in child_filter]
            source["when"] = clauses[0] if len(clauses) == 1 else {"all": clauses}
        if unresolved_reason is not None:
            rel_doc["unresolvedReason"] = unresolved_reason
        relationships.append(rel_doc)

    relationships.extend(rel for rel in _copied_id_relationships(props_by_table) if rel["id"] not in seen_ids)
    return tuple(sorted(relationships, key=lambda item: item["id"]))


def _build_odps_product(
    *,
    tables: Sequence[CollectedTable],
    public_base_url: str,
    bridge_prefix: str,
    observed_at: str,
    source_index_sha256: str | None,
    source_index_etag: str | None,
    rulemaking_snapshot_id: str | None,
    rulemaking_latest_sha256: str | None,
    rulemaking_manifest_sha256: str | None,
    odcs_manifest_sha256: str,
    family_generations: Mapping[str, str],
) -> dict[str, Any]:
    output_ports = [
        {
            "name": _normalize_dataset_alias(table.table_name),
            "version": str(table.contract.get("version") or DEFAULT_VERSION),
            "contractId": str(
                table.contract.get("id") or f"urn:ddk:contract:{_normalize_dataset_alias(table.table_name)}"
            ),
        }
        for table in tables
    ]
    custom_properties: list[dict[str, Any]] = [
        {"property": "zeroCopyBridge", "value": True},
        {"property": "publicSearchExcludedTables", "value": sorted(PUBLIC_SEARCH_EXCLUSIONS)},
        {"property": "publicSearchExcludedFields", "value": {
            table: sorted(fields) for table, fields in PRIVATE_SEARCH_FIELDS.items()
        }},
        {"property": "bridgePrefix", "value": bridge_prefix},
        {"property": "sourceIndexUrl", "value": f"{public_base_url}/{pub.INDEX_V2_KEY}"},
        {"property": "odcsManifestSha256", "value": odcs_manifest_sha256},
        {"property": "observedAt", "value": observed_at},
        {"property": "familyGenerations", "value": dict(sorted(family_generations.items()))},
    ]
    if source_index_sha256 is not None:
        custom_properties.append({"property": "sourceIndexSha256", "value": source_index_sha256})
    if source_index_etag is not None:
        custom_properties.append({"property": "sourceIndexEtag", "value": source_index_etag})
    if rulemaking_snapshot_id is not None:
        custom_properties.append({"property": "rulemakingSnapshotId", "value": rulemaking_snapshot_id})
    if rulemaking_latest_sha256 is not None:
        custom_properties.append({"property": "rulemakingLatestSha256", "value": rulemaking_latest_sha256})
    if rulemaking_manifest_sha256 is not None:
        custom_properties.append({"property": "rulemakingManifestSha256", "value": rulemaking_manifest_sha256})

    return {
        "apiVersion": "v1.1.0",
        "kind": "DataProduct",
        "id": DEFAULT_PRODUCT_ID,
        "name": "SpicyGov",
        "version": DEFAULT_VERSION,
        "status": "active",
        "domain": "spicygov",
        "description": {
            "purpose": (
                "Zero-copy SpicyGov DDK catalog and Iceberg v2 metadata bridge over immutable "
                "spicy-regs R2 generations and materialized rulemaking snapshots."
            ),
            "usage": (
                f"Discover tables, ODCS v3.2.0 contracts, relationships, and immutable Parquet URLs from "
                f"{public_base_url}/{bridge_prefix}/current.json."
            ),
            "limitations": (
                "Shadow bridge uploads zero Parquet bytes and leaves publication.v2.json, "
                "materialized/rulemaking/latest.json, and legacy pin pointers untouched. "
                "Wave 1 emits Iceberg v2 table metadata JSON descriptors."
            ),
        },
        "outputPorts": output_ports,
        "customProperties": custom_properties,
    }


def _regulatory_rollups() -> dict[str, tuple[str, ...]]:
    """Check the inputs declared by the scheduled producers and any selected approvals."""
    from spicy_regs.pipelines.rollups.agency_monthly_volume import AgencyMonthlyVolumeRollup
    from spicy_regs.pipelines.rollups.agency_stats import AgencyStatsRollup
    from spicy_regs.pipelines.rollups.discovery_signals import DiscoverySignalsRollup
    from spicy_regs.pipelines.rollups.feed_summary import FeedSummaryRollup
    from spicy_regs.pipelines.rollups.org_committee_links import OrgCommitteeLinksRollup
    from spicy_regs.pipelines.rollups.state_program_approvals import StateProgramApprovalsRollup

    producers = (AgencyMonthlyVolumeRollup, AgencyStatsRollup, DiscoverySignalsRollup,
                 FeedSummaryRollup, OrgCommitteeLinksRollup, StateProgramApprovalsRollup)
    return {p.name: (*p.inputs, *p.remote_inputs) for p in producers}


def _check_rollup_inputs(
    family: str, index: Mapping, required: Sequence[str], recorded: Any,
) -> dict[str, dict]:
    """Check file identity and generation, including remote and partitioned inputs."""
    if not isinstance(recorded, dict) or recorded.keys() != set(required):
        keys = set(recorded) if isinstance(recorded, dict) else set()
        raise BridgeError(f"{family}: unexpected or missing input evidence: {sorted(set(required) ^ keys)}")
    verified = {}
    for name in required:
        try:
            current = pub.table_pin(index, name)
        except pub.PublicationError as exc:
            raise BridgeError(f"{family}: missing selected input {name}") from exc
        if recorded[name] != current:
            raise BridgeError(f"{family}: stale or invalid input {name}; rebuild against {current['artifactDigest']}")
        verified[name] = current
    return verified


def _require_legacy_comments_generation(
    generation_digest: str, fetcher: AnonymousPublicFetcher, *, root_raw: bytes | None = None,
) -> None:
    """Only a pinned, pre-daily comments generation can omit the daily table."""
    from rulespec_artifacts import ArtifactVerificationError, expected_artifact_digest, parse_canonical_json

    digest = _strip_sha256_prefix(generation_digest, label="comments.artifactDigest")
    if root_raw is None:
        root_raw, _ = fetcher(f"generations/comments/{digest}/artifact.json")
    try:
        root = parse_canonical_json(root_raw)
    except ArtifactVerificationError as exc:
        raise BridgeError("Invalid historical comments generation") from exc
    spec = root.get("spec") if isinstance(root, dict) else None
    if (not isinstance(spec, dict) or spec.get("family") != "comments"
            or spec.get("publicationStatus") != "complete-family"
            or not isinstance(spec.get("tables"), dict)
            or set(spec["tables"]) != {name + ".parquet" for name in pub.COMMENTS_EXPORT_TABLES}
            or root.get("artifactDigest") != f"sha256:{digest}"
            or expected_artifact_digest(root) != root["artifactDigest"]):
        raise BridgeError("Missing daily table without a verified historical comments generation")


def collect_pilot_external_tables(
    *,
    families: Sequence[str] | None = None,
    public_base_url: str = DEFAULT_PUBLIC_BASE_URL,
    bridge_prefix: str = BRIDGE_PREFIX,
    fetcher: AnonymousPublicFetcher | None = None,
    contracts_dir: Path = odcs_contracts.DEFAULT_ODCS_DIR,
    joins_path: Path = odcs_contracts.DEFAULT_TABLE_JOINS_PATH,
    verify_artifact_roots: bool = True,
    observed_at: str | None = None,
    user_agent: str = BRIDGE_USER_AGENT,
    allow_insecure_http: bool = False,
) -> PilotCollection:
    """Collect pilot-wave tables from live R2 manifests and committed ODCS v3.2.0 contracts.

    Supports single-file tables, Hive-partitioned split tables (with automatic ``_part``
    tie-breaker when multiple part files share a partition tuple), and the materialized
    ``rulemaking`` snapshot (excluding internal ``etl_receipts.parquet``).

    Derives a deterministic ``observed_at`` from upstream index/manifest timestamps when not
    explicitly overridden so repeated runs over unchanged upstream state yield the exact same
    DDK ``release_id``.
    """
    clean_base = validate_public_base_url(public_base_url, allow_insecure_http=allow_insecure_http)
    clean_prefix = validate_bridge_prefix(bridge_prefix)
    active_fetcher = fetcher or AnonymousPublicFetcher(
        clean_base,
        user_agent=user_agent,
        allow_insecure_http=allow_insecure_http,
    )

    selected_families = tuple(dict.fromkeys(families if families is not None else odcs_contracts.PILOT_FAMILIES))
    all_scope = selected_families == ("all",)
    if all_scope:
        selected_families = tuple(sorted(odcs_contracts.FAMILY_TABLES))
    if not selected_families:
        raise BridgeError("collect_pilot_external_tables requires at least one family")

    manifest_path = contracts_dir / "manifest.json"
    if manifest_path.is_symlink() or not manifest_path.is_file():
        raise BridgeError(f"Committed ODCS manifest is missing or symlinked: {manifest_path}")
    odcs_manifest_sha256 = sha256(manifest_path.read_bytes()).hexdigest()

    standard_families = [fam for fam in selected_families if fam != "rulemaking"]
    include_rulemaking = "rulemaking" in selected_families

    pub_v2: Mapping[str, Any] | None = None
    source_index_sha256: str | None = None
    source_index_etag: str | None = None
    if standard_families or include_rulemaking:
        pub_raw, source_index_etag = active_fetcher(pub.INDEX_V2_KEY)
        source_index_sha256 = sha256(pub_raw).hexdigest()
        pub_v2 = json.loads(pub_raw)
        if not isinstance(pub_v2, Mapping) or not isinstance(pub_v2.get("families"), Mapping):
            raise BridgeError("publication.v2.json is not a valid publication index object")
        if set(selected_families) == odcs_contracts.FAMILY_TABLES.keys():
            # Pre-first-release declarations can precede their first publication. Only the automatic
            # selection can omit them, and only if there is no entry at all.
            if all_scope:
                pending = _PRE_RELEASE_FAMILIES.difference(pub_v2["families"])
                selected_families = tuple(f for f in selected_families if f not in pending)
                standard_families = [f for f in selected_families if f != "rulemaking"]
            live_families = odcs_contracts.published_family_tables(pub_v2).keys() | {"rulemaking"}
            if live_families != set(selected_families):
                raise BridgeError(
                    "Full cohort disagrees with live families "
                    f"(missing={sorted(live_families - set(selected_families))}, "
                    f"unpublished={sorted(set(selected_families) - live_families)})"
                )

    collected_tables: list[CollectedTable] = []
    declared_schemas: dict[str, pa.Schema] = {}
    family_generations: dict[str, str] = {}
    upstream_timestamps: list[datetime] = []

    rollups = _regulatory_rollups()
    rollup_inputs: dict[str, dict[str, dict]] = {}
    unpublished_tables: dict[str, list[str]] = {}
    for family in standard_families:
        loaded = odcs_contracts.load_enrolled_family_contract(family, contracts_dir=contracts_dir)
        if loaded is None:
            raise BridgeError(f"Family {family!r} is not enrolled in ODCS contracts at {contracts_dir}")
        contract, contract_path = loaded
        contract_sha256 = sha256(contract_path.read_bytes()).hexdigest()
        domain = str(contract.get("domain") or "spicycongress")

        assert pub_v2 is not None
        fam_entry = pub_v2["families"].get(family)
        if not isinstance(fam_entry, Mapping):
            raise BridgeError(f"Family {family!r} is missing from {pub.INDEX_V2_KEY}")

        artifact_digest = fam_entry.get("artifactDigest")
        gen_digest = _strip_sha256_prefix(artifact_digest, label=f"{family}.artifactDigest")
        expected_prefix = f"generations/{family}/{gen_digest}"
        gen_prefix = fam_entry.get("prefix")
        if gen_prefix != expected_prefix:
            raise BridgeError(
                f"Family {family!r} prefix {gen_prefix!r} disagrees with expected {expected_prefix!r}"
            )
        art_raw = None
        if verify_artifact_roots or family in rollups:
            art_raw, _ = active_fetcher(f"{gen_prefix}/artifact.json")
            if family in rollups:
                try:
                    spec = pub.family_root(art_raw, fam_entry).get("spec")
                except pub.PublicationError as exc:
                    raise BridgeError(f"{family}: invalid rollup root") from exc
                if not isinstance(spec, dict) or spec.get("family") != family:
                    raise BridgeError(f"{family}: wrong rollup root")
                rollup_inputs[family] = _check_rollup_inputs(family, pub_v2, rollups[family], spec.get("parents"))
            else:
                art_doc = json.loads(art_raw)
                if not isinstance(art_doc, Mapping) or art_doc.get("artifactDigest") != artifact_digest:
                    raise BridgeError(
                        f"Generation root {gen_prefix}/artifact.json digest disagrees with {pub.INDEX_V2_KEY}"
                    )

        fam_published_at: str | None = None
        if isinstance(fam_entry.get("publishedAt"), str) and fam_entry["publishedAt"].strip():
            fam_instant = _parse_utc_timestamp(fam_entry["publishedAt"], label=f"{family}.publishedAt")
            upstream_timestamps.append(fam_instant)
            fam_published_at = _format_utc_timestamp(fam_instant)
        family_generations[family] = gen_digest

        tables_map = fam_entry.get("tables")
        if not isinstance(tables_map, Mapping):
            raise BridgeError(f"Family {family!r} has invalid 'tables' mapping in {pub.INDEX_V2_KEY}")
        schemas = contract["schema"]
        contract_keys = {f"{schema['name']}.parquet" for schema in schemas}
        daily = "docket_daily_comment_volume.parquet"
        if family == "comments" and contract_keys - tables_map.keys() == {daily}:
            _require_legacy_comments_generation(gen_digest, active_fetcher, root_raw=art_raw)
            schemas = [schema for schema in schemas if schema["name"] != "docket_daily_comment_volume"]
            contract_keys.remove(daily)
        if all_scope and contract_keys & tables_map.keys() and (absent := contract_keys - tables_map.keys()):
            # A family can declare tables before the generation that holds them is published. Leave them
            # out and name them, so one family cannot hold back the rest. ``_bridge_prior`` still refuses
            # to drop a table that an earlier catalog release published.
            unpublished_tables[family] = sorted(key.removesuffix(".parquet") for key in absent)
            schemas = [schema for schema in schemas if f"{schema['name']}.parquet" not in absent]
            contract_keys -= absent
        if contract_keys != tables_map.keys():
            raise BridgeError(
                f"Family {family!r} ODCS tables disagree with {pub.INDEX_V2_KEY} "
                f"(missing={sorted(contract_keys - tables_map.keys())}, "
                f"extra={sorted(tables_map.keys() - contract_keys)})"
            )

        members_fallback_doc: Mapping[str, Any] | None = None
        manifest_raw_cache: dict[str, bytes] = {}
        for schema_obj in schemas:
            table_name = schema_obj["name"]
            table_key = f"{table_name}.parquet"
            table_meta = tables_map.get(table_key)
            if not isinstance(table_meta, Mapping):
                raise BridgeError(f"Table {table_key!r} from ODCS contract {family!r} is missing in {pub.INDEX_V2_KEY}")

            arrow_schema = odcs_contracts.odcs_schema_to_pyarrow(schema_obj)
            is_split = (
                ("members" in table_meta)
                or ("memberManifest" in table_meta)
                or (table_meta.get("layout") == "split")
            )
            if is_split:
                raw_part_cols = table_meta.get("partitionColumns")
                if not isinstance(raw_part_cols, list) or not raw_part_cols or not all(
                    isinstance(c, str) and c for c in raw_part_cols
                ):
                    raise BridgeError(f"Split table {family}/{table_name} missing valid partitionColumns")
                partition_cols = tuple(raw_part_cols)

                raw_members = table_meta.get("members")
                if raw_members is None and "memberManifest" in table_meta:
                    manifest_ref = table_meta["memberManifest"]
                    if not isinstance(manifest_ref, Mapping) or not isinstance(manifest_ref.get("key"), str):
                        raise BridgeError(f"Split table {family}/{table_name} has invalid memberManifest")
                    manifest_key = _safe_rel_path(manifest_ref["key"], label=f"{table_name}.memberManifest.key")
                    if manifest_key not in manifest_raw_cache:
                        mem_raw, _ = active_fetcher(f"{gen_prefix}/{manifest_key}")
                        manifest_raw_cache[manifest_key] = mem_raw
                    try:
                        raw_members = pub.parse_external_table_members(
                            table_key, table_meta, manifest_raw_cache[manifest_key]
                        )
                    except pub.PublicationError as exc:
                        raise BridgeError(str(exc)) from exc
                elif raw_members is None:
                    if members_fallback_doc is None:
                        mem_raw, _ = active_fetcher(f"{gen_prefix}/members.json")
                        expected_members_digest = fam_entry.get("membersDigest")
                        if expected_members_digest is not None:
                            expected_mem_sha = _strip_sha256_prefix(
                                expected_members_digest,
                                label=f"{family}.membersDigest",
                            )
                            actual_mem_sha = sha256(mem_raw).hexdigest()
                            if actual_mem_sha != expected_mem_sha:
                                raise BridgeError(
                                    f"Family {family!r} members.json SHA-256 {actual_mem_sha[:12]} "
                                    f"disagrees with expected {expected_mem_sha[:12]}"
                                )
                        members_fallback_doc = json.loads(mem_raw)
                    split_tbl = (members_fallback_doc.get("tables") or {}).get(table_key)
                    raw_members = split_tbl.get("members") if isinstance(split_tbl, Mapping) else None
                if not isinstance(raw_members, list) or not raw_members:
                    raise BridgeError(f"Split table {family}/{table_name} declares no members")

                parsed_members: list[tuple[str, dict[str, str], str, int, int]] = []
                for member in raw_members:
                    if not isinstance(member, Mapping):
                        raise BridgeError(f"Malformed split member in {family}/{table_name}")
                    rel_member_key = _safe_rel_path(str(member["key"]), label="member key", allow_equals=True)
                    raw_part = member.get("partition")
                    if isinstance(raw_part, Mapping):
                        pvals = {str(k): str(v) for k, v in raw_part.items()}
                    else:
                        pvals = _parse_hive_partition(rel_member_key)
                    if set(pvals) != set(partition_cols):
                        raise BridgeError(
                            f"Split member {rel_member_key!r} partitions {sorted(pvals)} disagree with {list(partition_cols)}"
                        )
                    m_sha = _strip_sha256_prefix(member.get("sha256"), label=f"{table_name}/{rel_member_key}.sha256")
                    m_size = _positive_byte_size(
                        member.get("byteSize"), label=f"{table_name}/{rel_member_key}.byteSize"
                    )
                    m_rows = int(member["rows"] if "rows" in member else member["rowCount"])
                    parsed_members.append((rel_member_key, pvals, m_sha, m_size, m_rows))

                expected_rows = int(table_meta["rows"] if "rows" in table_meta else table_meta["rowCount"])
                expected_size = _positive_byte_size(table_meta.get("byteSize"), label=f"{family}/{table_name}.byteSize")
                if sum(item[4] for item in parsed_members) != expected_rows:
                    raise BridgeError(f"Split table {family}/{table_name} member rows do not sum to table rows")
                if sum(item[3] for item in parsed_members) != expected_size:
                    raise BridgeError(f"Split table {family}/{table_name} member bytes do not sum to table byteSize")

                partition_tuples = [tuple((col, item[1][col]) for col in partition_cols) for item in parsed_members]
                needs_part_tiebreaker = len(set(partition_tuples)) < len(partition_tuples)
                if needs_part_tiebreaker:
                    if "_part" in partition_cols:
                        raise BridgeError(f"Split table {family}/{table_name} repeats partition tuples including _part")
                    eff_partition_keys: tuple[str, ...] = (*partition_cols, "_part")
                else:
                    eff_partition_keys = partition_cols

                member_specs: list[CollectedMember] = []
                seen_eff_tuples: set[tuple[tuple[str, str], ...]] = set()
                for idx, (rel_member_key, pvals, m_sha, m_size, m_rows) in enumerate(parsed_members):
                    eff_pvals = dict(pvals)
                    if needs_part_tiebreaker:
                        eff_pvals["_part"] = PurePosixPath(rel_member_key).stem
                    eff_tuple = tuple((col, eff_pvals[col]) for col in eff_partition_keys)
                    if eff_tuple in seen_eff_tuples:
                        raise BridgeError(
                            f"Duplicate partition tuple {eff_tuple!r} on split table {family}/{table_name}"
                        )
                    seen_eff_tuples.add(eff_tuple)
                    remote_key = f"{gen_prefix}/{rel_member_key}"
                    member_specs.append(
                        CollectedMember(
                            table_name=table_name,
                            remote_key=remote_key,
                            url=f"{clean_base}/{remote_key}",
                            sha256=m_sha,
                            size=m_size,
                            rows=m_rows,
                            partition_values=eff_pvals,
                            output_name=f"{table_name}__{idx}",
                        )
                    )
            else:
                eff_partition_keys = ()
                remote_key = f"{gen_prefix}/{table_key}"
                t_sha = _strip_sha256_prefix(table_meta.get("sha256"), label=f"{family}/{table_name}.sha256")
                t_size = _positive_byte_size(table_meta.get("byteSize"), label=f"{family}/{table_name}.byteSize")
                t_rows = int(table_meta["rows"] if "rows" in table_meta else table_meta["rowCount"])
                member_specs = [
                    CollectedMember(
                        table_name=table_name,
                        remote_key=remote_key,
                        url=f"{clean_base}/{remote_key}",
                        sha256=t_sha,
                        size=t_size,
                        rows=t_rows,
                        partition_values={},
                        output_name=table_name,
                    )
                ]

            if table_name in declared_schemas:
                raise BridgeError(f"Duplicate logical table {table_name!r} across families")
            declared_schemas[table_name] = arrow_schema
            collected_tables.append(
                CollectedTable(
                    family=family,
                    table_name=table_name,
                    domain=domain,
                    contract=contract,
                    contract_path=contract_path,
                    contract_sha256=contract_sha256,
                    schema_obj=schema_obj,
                    arrow_schema=arrow_schema,
                    partition_keys=eff_partition_keys,
                    members=tuple(member_specs),
                    generation_digest=gen_digest,
                    published_at=fam_published_at,
                )
            )

    rulemaking_snapshot_id: str | None = None
    rulemaking_latest_sha256: str | None = None
    rulemaking_manifest_sha256: str | None = None
    if include_rulemaking:
        loaded = odcs_contracts.load_enrolled_family_contract("rulemaking", contracts_dir=contracts_dir)
        if loaded is None:
            raise BridgeError(f"Family 'rulemaking' is not enrolled in ODCS contracts at {contracts_dir}")
        rm_contract, rm_contract_path = loaded
        rm_contract_sha256 = sha256(rm_contract_path.read_bytes()).hexdigest()
        rm_domain = str(rm_contract.get("domain") or "spicygov")

        rm_latest_raw, _ = active_fetcher(pub.SNAPSHOT_POINTER)
        rulemaking_latest_sha256 = sha256(rm_latest_raw).hexdigest()
        rm_latest = json.loads(rm_latest_raw)
        if not isinstance(rm_latest, Mapping):
            raise BridgeError(f"{pub.SNAPSHOT_POINTER} must be a JSON object")
        if rm_latest.get("dataset") is not None and rm_latest.get("dataset") != "rulemaking":
            raise BridgeError(f"Unexpected dataset in {pub.SNAPSHOT_POINTER}: {rm_latest.get('dataset')!r}")
        if (
            rm_latest.get("format_version") is not None
            and rm_latest.get("format_version") not in pub.SNAPSHOT_FORMAT_VERSIONS
        ):
            raise BridgeError(
                f"Unsupported format_version in {pub.SNAPSHOT_POINTER}: {rm_latest.get('format_version')!r}"
            )
        snapshot_id = rm_latest.get("snapshot_id")
        manifest_key = rm_latest.get("manifest_key")
        if not isinstance(snapshot_id, str) or not pub.SNAPSHOT_ID.fullmatch(snapshot_id):
            raise BridgeError(f"Invalid rulemaking snapshot_id in {pub.SNAPSHOT_POINTER}: {snapshot_id!r}")
        expected_manifest_key = f"materialized/rulemaking/snapshots/{snapshot_id}/manifest.json"
        if manifest_key != expected_manifest_key:
            raise BridgeError(
                f"Rulemaking manifest_key {manifest_key!r} disagrees with expected {expected_manifest_key!r}"
            )
        rulemaking_snapshot_id = snapshot_id

        rm_manifest_raw, _ = active_fetcher(manifest_key)
        rulemaking_manifest_sha256 = sha256(rm_manifest_raw).hexdigest()
        if rm_latest.get("manifest_sha256") is not None:
            expected_rm_sha = _strip_sha256_prefix(rm_latest["manifest_sha256"], label="rulemaking.manifest_sha256")
            if rulemaking_manifest_sha256 != expected_rm_sha:
                raise BridgeError("Rulemaking manifest.json SHA-256 disagrees with latest.json")
        rm_manifest = json.loads(rm_manifest_raw)
        if not isinstance(rm_manifest, Mapping) or rm_manifest.get("snapshot_id") != snapshot_id:
            raise BridgeError(f"Rulemaking manifest snapshot_id disagrees with {pub.SNAPSHOT_POINTER}")

        from spicy_regs.pipelines.rulemaking_dataset import RulemakingDatasetPipeline

        inputs = rm_manifest.get("inputs")
        native = inputs.get("native_inputs") if isinstance(inputs, dict) else None
        if not isinstance(native, dict):
            raise BridgeError("rulemaking: missing native input evidence")
        assert pub_v2 is not None
        rollup_inputs["rulemaking"] = _check_rollup_inputs(
            "rulemaking", pub_v2, RulemakingDatasetPipeline.source_inputs,
            {f"{k}.parquet": v.get("publication") if isinstance(v, dict) else None for k, v in native.items()},
        )

        rm_published_at: str | None = None
        for ts_field in ("asserted_at", "published_at"):
            ts_val = rm_manifest.get(ts_field)
            if isinstance(ts_val, str) and ts_val.strip():
                rm_instant = _parse_utc_timestamp(ts_val, label=f"rulemaking.{ts_field}")
                upstream_timestamps.append(rm_instant)
                rm_published_at = _format_utc_timestamp(rm_instant)
                break
        family_generations["rulemaking"] = snapshot_id

        try:
            public_rm_artifacts = odcs_contracts.public_rulemaking_tables(rm_manifest)
        except odcs_contracts.ODCSContractError as exc:
            raise BridgeError(str(exc)) from exc

        contract_rm_tables = {obj["name"]: obj for obj in rm_contract.get("schema") or ()}
        if set(public_rm_artifacts) != set(contract_rm_tables):
            missing_in_manifest = sorted(set(contract_rm_tables) - set(public_rm_artifacts))
            extra_in_manifest = sorted(set(public_rm_artifacts) - set(contract_rm_tables))
            raise BridgeError(
                f"Public rulemaking tables disagree with rulemaking.odcs.json "
                f"(missing={missing_in_manifest}, extra={extra_in_manifest})"
            )

        expected_rm_prefix = f"materialized/rulemaking/snapshots/{snapshot_id}/"
        for table_name in sorted(contract_rm_tables):
            schema_obj = contract_rm_tables[table_name]
            art = public_rm_artifacts[table_name]
            remote_key = _safe_rel_path(
                str(art.get("remote_key") or f"{expected_rm_prefix}{table_name}.parquet"),
                label="rulemaking remote_key",
                allow_equals=False,
            )
            if not remote_key.startswith(expected_rm_prefix):
                raise BridgeError(
                    f"Rulemaking artifact {table_name!r} remote_key {remote_key!r} outside {expected_rm_prefix!r}"
                )
            art_sha = _strip_sha256_prefix(art.get("sha256"), label=f"rulemaking/{table_name}.sha256")
            art_size = _positive_byte_size(
                art["bytes"] if "bytes" in art else art.get("byte_size"), label=f"rulemaking/{table_name}.bytes"
            )
            art_rows = int(art["rows"] if "rows" in art else art["row_count"])
            arrow_schema = odcs_contracts.odcs_schema_to_pyarrow(schema_obj)
            if table_name in declared_schemas:
                raise BridgeError(f"Duplicate logical table {table_name!r} across families")
            declared_schemas[table_name] = arrow_schema
            collected_tables.append(
                CollectedTable(
                    family="rulemaking",
                    table_name=table_name,
                    domain=rm_domain,
                    contract=rm_contract,
                    contract_path=rm_contract_path,
                    contract_sha256=rm_contract_sha256,
                    schema_obj=schema_obj,
                    arrow_schema=arrow_schema,
                    partition_keys=(),
                    members=(
                        CollectedMember(
                            table_name=table_name,
                            remote_key=remote_key,
                            url=f"{clean_base}/{remote_key}",
                            sha256=art_sha,
                            size=art_size,
                            rows=art_rows,
                            partition_values={},
                            output_name=table_name,
                        ),
                    ),
                    generation_digest=snapshot_id,
                    published_at=rm_published_at,
                )
            )

    if observed_at is not None:
        eff_observed_at = _format_utc_timestamp(_parse_utc_timestamp(observed_at, label="observed_at"))
    elif upstream_timestamps:
        eff_observed_at = _format_utc_timestamp(max(upstream_timestamps))
    else:
        raise BridgeError("Cannot derive deterministic observed_at: no upstream timestamps found and observed_at omitted")

    sorted_tables = tuple(sorted(collected_tables, key=lambda item: item.table_name))
    relationships = _extract_ddk_relationships(sorted_tables, joins_path=joins_path)
    product = _build_odps_product(
        tables=sorted_tables,
        public_base_url=clean_base,
        bridge_prefix=clean_prefix,
        observed_at=eff_observed_at,
        source_index_sha256=source_index_sha256,
        source_index_etag=source_index_etag,
        rulemaking_snapshot_id=rulemaking_snapshot_id,
        rulemaking_latest_sha256=rulemaking_latest_sha256,
        rulemaking_manifest_sha256=rulemaking_manifest_sha256,
        odcs_manifest_sha256=odcs_manifest_sha256,
        family_generations=family_generations,
    )

    return PilotCollection(
        families=selected_families,
        tables=sorted_tables,
        declared_schemas=declared_schemas,
        relationships=relationships,
        product=product,
        observed_at=eff_observed_at,
        public_base_url=clean_base,
        bridge_prefix=clean_prefix,
        source_index_sha256=source_index_sha256,
        source_index_etag=source_index_etag,
        rulemaking_snapshot_id=rulemaking_snapshot_id,
        rulemaking_latest_sha256=rulemaking_latest_sha256,
        rulemaking_manifest_sha256=rulemaking_manifest_sha256,
        odcs_manifest_sha256=odcs_manifest_sha256,
        family_generations=family_generations,
        rollup_inputs=rollup_inputs,
        unpublished_tables=unpublished_tables,
    )


def make_bridge_destination(
    *,
    bucket: str = DEFAULT_BUCKET,
    bridge_prefix: str = BRIDGE_PREFIX,
    public_base_url: str = DEFAULT_PUBLIC_BASE_URL,
    allow_insecure_http: bool = False,
) -> Any:
    """Create the DDK ``RemoteDestination`` targeting ``ddk-catalogs/spicy-regs/``."""
    dp = _load_ddk_publication()
    clean_prefix = validate_bridge_prefix(bridge_prefix)
    clean_base = validate_public_base_url(public_base_url, allow_insecure_http=allow_insecure_http)
    clean_bucket = bucket.strip()
    if not clean_bucket:
        raise ValueError(f"Invalid bucket: {bucket!r}")
    return dp.RemoteDestination(
        owned_prefix=f"s3://{clean_bucket}",
        release_prefix=f"{clean_prefix}/releases",
        pointer_key=f"{clean_prefix}/current.json",
        properties={"public_base_url": clean_base, "bucket": clean_bucket},
    )


def _to_ddk_external_tables(
    collection: PilotCollection,
    *,
    allow_insecure_http: bool = False,
) -> tuple[Any, ...]:
    dp = _load_ddk_publication()
    result: list[Any] = []
    for table in collection.tables:
        members = tuple(
            dp.ExternalParquetObjectSpec(
                table_name=member.table_name,
                remote_key=member.remote_key,
                sha256=member.sha256,
                size=member.size,
                rows=member.rows,
                url=member.url,
                partition_values=dict(member.partition_values),
                output_name=member.output_name,
                allow_insecure_http=allow_insecure_http,
            )
            for member in table.members
        )
        layer_cls = classify_table_layer(
            table.table_name,
            require_explicit=True,
        )
        row_meaning = table.schema_obj.get("dataGranularityDescription")
        if not row_meaning:
            raise BridgeError(f"Table {table.table_name!r} is missing a row meaning in its ODCS schema")
        model = None
        # Populated tables need the observed model configuration, since the builder
        # allows an override and can carry forward rows from earlier runs.
        if (prompt_hash := _EMPTY_MODEL_PROMPT_HASHES.get(table.table_name)) and not any(m.rows for m in members):
            model = {
                "id": "google/gemini",
                "version": "gemini-3.8-flash",
                "configurationSha256": prompt_hash,
                "review": "unreviewed",
            }
        result.append(
            dp.ExternalTableSpec(
                table_name=table.table_name,
                # DDK stages a separate document per selected object. Preserve the
                # family ID and metadata while avoiding repeated sibling schemas and
                # attaching domain scope guidance where boilerplate was emitted.
                contract=_table_contract_for_ddk(table),
                members=members,
                partition_keys=table.partition_keys,
                contract_object=table.table_name,
                catalog_id=f"urn:spicy-regs:dataset:{_normalize_dataset_alias(table.table_name)}",
                schema_profile=DDK_MANAGED_SCHEMA_V3,
                normalize_arrow_encodings=False,
                check_column_order=True,
                role=layer_cls.role,
                origin=layer_cls.origin,
                layer=layer_cls.layer,
                model=model,
                row_meaning=row_meaning,
                dates={"publishedAt": table.published_at} if table.published_at else None,
            )
        )
    return tuple(result)


def _odcs_column_kind(field: Mapping[str, Any], arrow_type: pa.DataType) -> str:
    try:
        cq = importlib.import_module("ddk.catalog_query")
        return str(cq.defined_column_kind(field))
    except ModuleNotFoundError:
        pass
    if pa.types.is_nested(arrow_type):
        return "composite"
    physical = str(field.get("physicalType") or "").strip()
    logical = field.get("logicalType")
    if re.match(r"(?i)^(?:struct|object|map|jsonb?)\b", physical) or logical == "object" or "properties" in field:
        return "composite"
    if (
        physical.endswith("[]")
        or re.match(r"(?i)^(?:list|array)\b", physical)
        or logical == "array"
        or "items" in field
    ):
        return "scalar-list"
    if logical in {"string", "integer", "number", "boolean", "date", "timestamp", "time", "binary"} or re.match(
        r"(?i)^(?:fixed\[|(?:fixed_size_)?binary\b)", physical
    ):
        return "scalar"
    return "unknown"


def _ddk_accepts_key_index_footer_sha256() -> bool:
    try:
        dp = _load_ddk_publication()
    except ImportError:
        return False
    validator = getattr(dp, "_validate_key_indexes", None)
    if validator is None:
        return False
    try:
        validator(
            {
                "schemaVersion": 1,
                "indexes": [
                    {
                        "dataset": "probe",
                        "columns": ["id"],
                        "url": "https://data.spicygov.ai/key-indexes/v1/" + "0" * 64 + ".parquet",
                        "sha256": "0" * 64,
                        "byteSize": 1,
                        "rows": 1,
                        "unique": True,
                        "footerSha256": "0" * 64,
                    }
                ],
            }
        )
        return True
    except Exception:
        return False


def _safe_index_id(table_name: str, entry: Any) -> str:
    if isinstance(entry, Mapping):
        ident = entry.get("identity")
        if isinstance(ident, (list, tuple)) and ident and all(isinstance(c, str) and c for c in ident):
            return key_index.index_id(table_name, ident)
    return table_name


def _validate_manifest_entry(
    section: str,
    key_id: str,
    table: CollectedTable,
    entry: Any,
    expected_columns: tuple[str, ...] | None,
    fetcher: AnonymousPublicFetcher,
    emit_footer_sha: bool,
) -> tuple[str, dict[str, Any] | None, str | None]:
    if entry is None:
        return "absent", None, None
    try:
        if not isinstance(entry, Mapping):
            raise ValueError("manifest entry must be an object")

        columns = entry.get("identity")
        if (
            not isinstance(columns, (list, tuple))
            or not (1 <= len(columns) <= KEY_INDEX_MAX_COLUMNS)
            or not all(isinstance(c, str) and c for c in columns)
            or len(set(columns)) != len(columns)
        ):
            raise ValueError(f"identity must list 1 to {KEY_INDEX_MAX_COLUMNS} distinct column names")
        if expected_columns is not None and list(columns) != list(expected_columns):
            raise ValueError(f"identity {list(columns)!r} disagrees with declared {list(expected_columns)!r}")

        raw_members = entry.get("members")
        if not isinstance(raw_members, list):
            raise ValueError("members must be a list")
        for m in raw_members:
            if (
                not isinstance(m, Mapping)
                or set(m) != {"sha256", "rows", "byteSize"}
                or not isinstance(m["sha256"], str)
                or not m["sha256"].startswith("sha256:")
                or not _HEX64_RE.fullmatch(m["sha256"].removeprefix("sha256:"))
                or type(m["rows"]) is not int
                or m["rows"] < 0
                or not pub.is_positive_byte_size(m["byteSize"])
            ):
                raise ValueError("malformed member binding")
        expected_members = [
            {"sha256": f"sha256:{member.sha256}", "rows": member.rows, "byteSize": member.size}
            for member in table.members
        ]
        if raw_members != expected_members:
            return "mismatched", None, None

        arrow_names = set(table.arrow_schema.names)
        props_by_name = {
            p["name"]: p
            for p in (table.schema_obj.get("properties") or ())
            if isinstance(p, Mapping) and isinstance(p.get("name"), str)
        }
        for col in columns:
            if col not in arrow_names or (props_by_name and col not in props_by_name):
                raise ValueError(f"column {col!r} is not disclosed on {table.table_name!r}")
            prop = props_by_name.get(col) or {}
            if _odcs_column_kind(prop, table.arrow_schema.field(col).type) != "scalar":
                raise ValueError(f"column {col!r} on {table.table_name!r} is not scalar")

        rows = entry.get("rows")
        expected_rows = sum(member.rows for member in table.members)
        if type(rows) is not int or rows <= 0 or rows != expected_rows:
            raise ValueError(f"rows {rows!r} != expected {expected_rows}")

        byte_size = entry.get("byteSize")
        if not pub.is_positive_byte_size(byte_size):
            raise ValueError(f"byteSize {byte_size!r} must be a positive integer")

        digest = _strip_sha256_prefix(entry.get("sha256"), label=f"{key_id} index sha256")
        expected_obj_key = f"{key_index.OBJECT_PREFIX}/{digest}.parquet"
        if "key" not in entry or entry["key"] != expected_obj_key:
            raise ValueError(f"key {entry.get('key')!r} disagrees with {expected_obj_key!r}")

        if section == key_index.SECOND_KEYS_SECTION:
            if "unique" not in entry or type(entry["unique"]) is not bool:
                raise ValueError("unique must be a boolean on secondKeys entries")
            unique_val = entry["unique"]
        elif "unique" in entry:
            if type(entry["unique"]) is not bool:
                raise ValueError("unique must be a boolean when provided")
            unique_val = entry["unique"]
        else:
            unique_val = False

        footer_sha = entry.get("footerSha256")
        if footer_sha is not None and (not isinstance(footer_sha, str) or not _HEX64_RE.fullmatch(footer_sha)):
            raise ValueError(f"footerSha256 must be 64-hex lowercase, got {footer_sha!r}")

        built: dict[str, Any] = {
            "dataset": _normalize_dataset_alias(table.table_name),
            "columns": list(columns),
            "url": fetcher.url_for_key(expected_obj_key),
            "sha256": digest,
            "byteSize": byte_size,
            "rows": rows,
            "unique": unique_val,
        }
        if footer_sha is not None and emit_footer_sha:
            built["footerSha256"] = footer_sha
        return "matched", built, None
    except Exception as exc:
        return "unlistable", None, f"{type(exc).__name__}: {exc}"


def _classify_absent_reason(section: str, table: CollectedTable) -> str:
    """Return a machine-readable reason why an expected table/key index is absent."""
    if table.family == "rulemaking":
        return "rulemaking_snapshot_not_in_publication_v2"
    if section == key_index.SECOND_KEYS_SECTION:
        return "missing_manifest_entry"
    ident = key_index.identity_columns(table.table_name, table.arrow_schema.names)
    if not ident:
        return "no_declared_identity"
    if len(ident) > KEY_INDEX_MAX_COLUMNS:
        return "identity_exceeds_max_columns"
    total_bytes = sum(member.size for member in table.members)
    if len(ident) >= len(table.arrow_schema.names) and total_bytes > 1_000_000_000:
        return "all_column_identity_over_1gb"
    props_by_name = {
        p["name"]: p
        for p in (table.schema_obj.get("properties") or ())
        if isinstance(p, Mapping) and isinstance(p.get("name"), str)
    }
    for col in ident:
        field_type = table.arrow_schema.field(col).type
        if pa.types.is_floating(field_type) or _odcs_column_kind(props_by_name.get(col) or {}, field_type) != "scalar":
            return "unsupported_identity_type"
    return "missing_manifest_entry"


def _select_key_indexes_with_reasons(
    collection: PilotCollection, manifest: Mapping[str, Any], fetcher: AnonymousPublicFetcher,
) -> tuple[list[dict[str, Any]], dict[str, list[str]], dict[str, str], dict[str, str]]:
    """Return extension entries for usable indexes, left-out buckets, unlistable reasons, and absent reasons."""
    if (
        not isinstance(manifest, Mapping)
        or manifest.get("format") != key_index.KEY_INDEX_FORMAT
        or manifest.get("version") != key_index.KEY_INDEX_VERSION
    ):
        raise BridgeError(f"unsupported {key_index.MANIFEST_KEY} format")
    tables_section = manifest.get("tables")
    if tables_section is None:
        tables_section = {}
    if not isinstance(tables_section, Mapping):
        raise BridgeError(f"invalid tables section in {key_index.MANIFEST_KEY}")
    second_keys = manifest.get(key_index.SECOND_KEYS_SECTION)
    if second_keys is None:
        second_keys = {}
    if not isinstance(second_keys, Mapping):
        raise BridgeError(f"invalid {key_index.SECOND_KEYS_SECTION} section in {key_index.MANIFEST_KEY}")

    tables = {table.table_name: table for table in collection.tables}
    # Keyed by (section, manifest_key) so a corrupted tables entry can never shadow secondKeys.
    wanted: dict[tuple[str, str], tuple[CollectedTable, Any, tuple[str, ...] | None]] = {}
    for name, table in tables.items():
        if sum(member.size for member in table.members) >= KEY_INDEX_IDENTITY_MIN_BYTES:
            wanted[("tables", name)] = (table, tables_section.get(name), None)
    for name, columns in key_index.SECOND_KEYS:
        if name in tables:
            sec_key_id = key_index.index_id(name, columns)
            wanted[(key_index.SECOND_KEYS_SECTION, sec_key_id)] = (
                tables[name],
                second_keys.get(sec_key_id),
                columns,
            )

    emit_footer_sha = _ddk_accepts_key_index_footer_sha256()
    indexes: dict[tuple[str, str], tuple[str, dict[str, Any]]] = {}
    left_out: dict[str, list[str]] = {"mismatched": [], "absent": [], "unlistable": []}
    unlistable_reasons: dict[str, str] = {}
    absent_reasons: dict[str, str] = {}
    seen_dataset_cols: set[tuple[str, tuple[str, ...]]] = set()

    ordered_wanted = sorted(
        wanted.items(),
        key=lambda kv: (0 if kv[0][0] == "tables" else 1, kv[0][1]),
    )
    for (section, raw_key), (table, entry, expected_columns) in ordered_wanted:
        key_id = _safe_index_id(raw_key, entry) if section == "tables" else raw_key
        bucket_name, built, reason = _validate_manifest_entry(
            section, key_id, table, entry, expected_columns, fetcher, emit_footer_sha
        )
        if bucket_name == "matched":
            assert built is not None
            ds_cols = (built["dataset"], tuple(built["columns"]))
            if ds_cols in seen_dataset_cols:
                left_out["unlistable"].append(key_id)
                dup_reason = f"duplicate index on {ds_cols!r}"
                unlistable_reasons[key_id] = dup_reason
                print(f"Key index {key_id} left out ({dup_reason})", file=sys.stderr)
                continue
            seen_dataset_cols.add(ds_cols)
            indexes[(section, raw_key)] = (key_id, built)
        else:
            left_out[bucket_name].append(key_id)
            if bucket_name == "unlistable" and reason is not None:
                unlistable_reasons[key_id] = reason
                print(f"Key index {key_id} left out ({reason})", file=sys.stderr)
            elif bucket_name == "absent":
                absent_reasons[key_id] = _classify_absent_reason(section, table)

    # The release is immutable, so name only files that are there. Retention never deletes index objects.
    def is_published(index: dict[str, Any]) -> bool:
        try:
            return fetcher.head_url(index["url"])["size"] == index["byteSize"]
        except Exception:
            return False

    with ThreadPoolExecutor(max_workers=8) as executor:
        for item_key, published in zip(
            list(indexes),
            executor.map(lambda pair: is_published(pair[1]), indexes.values()),
            strict=True,
        ):
            if not published:
                key_id, _ = indexes.pop(item_key)
                left_out["absent"].append(key_id)
                absent_reasons[key_id] = "missing_r2_object"
    return [built for _, built in indexes.values()], left_out, unlistable_reasons, absent_reasons


def _select_key_indexes(
    collection: PilotCollection, manifest: Mapping[str, Any], fetcher: AnonymousPublicFetcher,
) -> tuple[list[dict[str, Any]], dict[str, list[str]]]:
    """Return extension entries for the usable indexes, and the names of the wanted ones left out by reason."""
    indexes, left_out, _, _ = _select_key_indexes_with_reasons(collection, manifest, fetcher)
    return indexes, left_out


def collect_key_indexes(
    collection: PilotCollection,
    fetcher: AnonymousPublicFetcher,
    *,
    storage: Any | None = None,
) -> tuple[dict[str, Any] | None, dict[str, Any]]:
    """Build the key-index extension for exactly the files this release pins, and a report for the receipt.

    An index stores row positions, so it answers only for the same files in the same order. Any other
    index is left out, never listed as stale. Readers scan without one, so no index problem may stop
    the catalog: an unusable manifest yields no extension and says why.
    """
    try:
        raw = storage.get_bytes(key_index.MANIFEST_KEY) if storage is not None else fetcher(key_index.MANIFEST_KEY)[0]
        indexes, left_out, unlistable_reasons, absent_reasons = _select_key_indexes_with_reasons(
            collection, json.loads(raw), fetcher
        )
    except Exception as exc:
        reason = f"{type(exc).__name__}: {exc}"
        print(f"Key indexes left out of the catalog: {reason}", file=sys.stderr)
        return None, {"manifest": f"unavailable ({reason})", "matched": 0}
    extension = {"schemaVersion": 1, "indexes": indexes} if indexes else None
    report: dict[str, Any] = {"manifest": "read", "matched": len(indexes), **left_out}
    if absent_reasons:
        report["absent_reasons"] = absent_reasons
    if unlistable_reasons:
        report["unlistable_reasons"] = unlistable_reasons
    return extension, report


def build_pilot_bridge_bundle(
    collection: PilotCollection,
    *,
    output_dir: Path | str,
    bundle_dir: Path | str | None = None,
    bucket: str = DEFAULT_BUCKET,
    dataset: str = DEFAULT_DATASET,
    catalog_id: str = DEFAULT_CATALOG_ID,
    project_id: str = DEFAULT_PROJECT_ID,
    authority: str = DEFAULT_AUTHORITY_ID,
    purpose: str = DEFAULT_PURPOSE,
    audience: str = DEFAULT_AUDIENCE,
    version: str = DEFAULT_VERSION,
    expected_prior_release_id: Any = _SENTINEL,
    expected_pointer: Any | None = None,
    storage: Any | None = None,
    local_parquet_paths: Mapping[str, Path | str] | None = None,
    verify_schema_parity: bool = True,
    synthesize_iceberg: bool = True,
    indexed_collections: Sequence[str] | None = None,
    extra_search_mappings: Sequence[SearchSourceMapping] | None = None,
    key_indexes: Mapping[str, Any] | None = None,
    imports: Mapping[str, Mapping[str, Any]] | None = None,
    peer_catalogs: Mapping[str, Any] | None = None,
    user_agent: str = BRIDGE_USER_AGENT,
    allow_insecure_http: bool = False,
) -> Any:
    """Assemble a verified DDK catalog + Iceberg v2 + remote publication bundle from a ``PilotCollection``."""
    dp = _load_ddk_publication()
    destination = make_bridge_destination(
        bucket=bucket,
        bridge_prefix=collection.bridge_prefix,
        public_base_url=collection.public_base_url,
        allow_insecure_http=allow_insecure_http,
    )
    ddk_tables = _to_ddk_external_tables(collection, allow_insecure_http=allow_insecure_http)
    table_names = {table.table_name for table in ddk_tables}
    lookup_keys = [
        {**entry, "dataset": _normalize_dataset_alias(entry["dataset"])}
        for entry in _LOOKUP_KEYS
        if entry["dataset"] in table_names
    ]
    search_source_map = build_search_source_map(
        indexed_collections=indexed_collections,
        available_tables=table_names,
        extra_mappings=extra_search_mappings,
    )
    extensions_dict: dict[str, Any] = {}
    if lookup_keys:
        extensions_dict[_LOOKUP_KEYS_EXT] = lookup_keys
    if search_source_map:
        extensions_dict[SEARCH_SOURCE_MAP_EXT] = search_source_map
    if key_indexes:
        extensions_dict[KEY_INDEXES_EXT] = key_indexes
    discovery = _publisher_discovery(collection.tables)
    extensions_dict.update(publisher_terms.granted_extensions(discovery, project_id, version))
    cross_rels = _extract_cross_catalog_relationships(
        table_names,
        imports=imports,
        peer_catalogs=peer_catalogs,
    )
    all_relationships = (*collection.relationships, *cross_rels)
    eff_prior = ... if expected_prior_release_id is _SENTINEL else expected_prior_release_id
    # Discovery belongs to the public pointer. Never put it in the release identity
    # or advertise production membership on a preview, test or private catalog.
    advertise = (
        audience == "public"
        and catalog_id == DEFAULT_CATALOG_ID
        and collection.public_base_url.rstrip("/") == DEFAULT_PUBLIC_BASE_URL
        and collection.bridge_prefix == BRIDGE_PREFIX
    )
    bundle = dp.build_external_generation_bundle(
        federation_url=FEDERATION_URL if advertise else None,
        tables=ddk_tables,
        destination=destination,
        output_dir=output_dir,
        bundle_dir=bundle_dir,
        dataset=dataset,
        expected_pointer=expected_pointer,
        expected_prior_release_id=eff_prior,
        catalog_id=catalog_id,
        project_id=project_id,
        version=version,
        authority=authority,
        purpose=purpose,
        observed_at=collection.observed_at,
        audience=audience,
        relationships=all_relationships,
        imports=imports or None,
        peer_catalogs=peer_catalogs or None,
        derivations=[
            edge for edge in _all_derivations()
            if edge["upstream"] in table_names and edge["downstream"] in table_names
        ],
        read_presets=[preset for preset in _READ_PRESETS if preset["dataset"] in table_names],
        extensions=extensions_dict,
        product=collection.product,
        exports=("dcat", "graph"),
        verify_schema_parity=verify_schema_parity,
        schema_profile=DDK_MANAGED_SCHEMA_V3,
        normalize_arrow_encodings=False,
        check_column_order=True,
        synthesize_iceberg=synthesize_iceberg,
        storage=storage,
        local_parquet_paths=local_parquet_paths,
        base_url=collection.public_base_url,
        allow_insecure_http=allow_insecure_http,
        user_agent=user_agent,
    )
    if audience == "public":
        publisher_terms.check_disclosure(bundle.catalog_dir)
    return bundle


def _build_bundle_with_key_indexes(
    collection: PilotCollection, key_indexes: Mapping[str, Any] | None, report: dict[str, Any], **options: Any,
) -> Any:
    """Build the bundle, once more without the key indexes if DDK refuses them, and complete ``report``."""
    try:
        bundle = build_pilot_bridge_bundle(collection, key_indexes=key_indexes, **options)
    except _catalog_error_cls() as exc:
        if getattr(exc, "code", None) != KEY_INDEX_REFUSED:
            raise
        report["refused"] = f"{KEY_INDEX_REFUSED}: {exc}"
        print(f"Key indexes left out of the catalog. {report['refused']}", file=sys.stderr)
        bundle = build_pilot_bridge_bundle(collection, **options)
    # DDK drops an extension it does not know without an error, so count what the catalog holds.
    catalog = json.loads((bundle.catalog_dir / "catalog.ddk.json").read_bytes())
    extensions = catalog.get("extensions") or {}
    report["listed"] = len((extensions.get(KEY_INDEXES_EXT) or {}).get("indexes", ()))
    return bundle


def _check_iceberg_metadata_locations(bundle: Any, public_base_url: str) -> dict[str, int]:
    pub_base = public_base_url.rstrip("/")
    manifest_doc = json.loads(bundle.plan.manifest_bytes)
    snaps = manifest_doc.get("iceberg_snapshots") or ()
    uploaded_catalog_keys = {
        art["remote_key"]
        for art in (bundle.plan.publish_command.get("catalog_artifacts") or ())
        if isinstance(art, Mapping) and isinstance(art.get("remote_key"), str)
    }
    matched = 0
    for snap in snaps:
        remote_key = snap.get("remote_key")
        meta_loc = snap.get("metadata_location")
        expected = f"{pub_base}/{remote_key.lstrip('/')}" if remote_key else None
        if not expected or meta_loc != expected or remote_key not in uploaded_catalog_keys:
            raise BridgeError(
                f"Iceberg metadata_location {meta_loc!r} disagrees with uploaded remote_key URL {expected!r}"
            )
        matched += 1
    return {"iceberg_snapshots": len(snaps), "metadata_location_matches_remote_key": matched}


def _selected_tables(pointer: Mapping, pointer_key: str, read_bytes) -> dict[str, Any]:
    """Read only the manifest pinned by this pointer, including older inline manifests."""
    manifest = pointer
    if "release_manifest" in pointer:
        ref = pointer["release_manifest"]
        key = ref["remote_key"]
        prefix = pointer_key.removesuffix("/current.json")
        if key != f"{prefix}/releases/{pointer['release_id']}/catalog/release.manifest.json":
            raise BridgeError("Unexpected selected DDK release manifest path")
        raw = read_bytes(key)
        if sha256(raw).hexdigest() != ref["sha256"]:
            raise BridgeError("Selected DDK release manifest digest mismatch")
        manifest = json.loads(raw)
        if manifest["release_id"] != pointer["release_id"]:
            raise BridgeError("Selected DDK release ID mismatch")
    return {item["table_name"]: item for item in manifest["logical_tables"]}


def _bridge_prior(
    storage: Any, pointer_key: str, expected: Any, collection: PilotCollection,
) -> str | None:
    """A partial run must never remove tables from a previously selected release."""
    if expected == "none":
        return None  # DDK's conditional create requires an absent pointer.
    try:
        raw = storage.get_bytes(pointer_key)
    except Exception as exc:
        if getattr(exc, "code", None) == "CATALOG-OBJECT-MISSING":
            return None if expected == "auto" else expected
        raise
    pointer = json.loads(raw)
    if not isinstance(pointer, Mapping) or not isinstance(pointer.get("release_id"), str):
        raise BridgeError(f"Existing live pointer {pointer_key!r} is missing valid release_id")
    previous = _selected_tables(pointer, pointer_key, storage.get_bytes)
    removed = previous.keys() - collection.declared_schemas.keys()
    if removed:
        raise BridgeError(f"Refusing to remove previously published DDK tables: {sorted(removed)}")
    return pointer["release_id"] if expected == "auto" else expected


def dry_run_bridge(
    *,
    families: Sequence[str] | None = None,
    public_base_url: str = DEFAULT_PUBLIC_BASE_URL,
    bridge_prefix: str = BRIDGE_PREFIX,
    bucket: str = DEFAULT_BUCKET,
    storage: Any | None = None,
    fetcher: AnonymousPublicFetcher | None = None,
    contracts_dir: Path = odcs_contracts.DEFAULT_ODCS_DIR,
    joins_path: Path = odcs_contracts.DEFAULT_TABLE_JOINS_PATH,
    output_dir: Path | str | None = None,
    bundle_dir: Path | str | None = None,
    expected_prior_release_id: Any = "auto",
    verify_artifact_roots: bool = True,
    indexed_collections: Sequence[str] | None = None,
    extra_search_mappings: Sequence[SearchSourceMapping] | None = None,
    import_peers: Sequence[str] | Mapping[str, Path | str] | None = None,
    imports: Mapping[str, Mapping[str, Any]] | None = None,
    peer_catalogs: Mapping[str, Any] | None = None,
    observed_at: str | None = None,
    user_agent: str = BRIDGE_USER_AGENT,
    allow_insecure_http: bool = False,
) -> dict[str, Any]:
    """Run a read-only zero-write dry run against R2 or public HTTPS, verifying strict schema parity."""
    validated_collections = _validate_indexed_collections(
        indexed_collections, extra_mappings=extra_search_mappings
    )
    dp = _load_ddk_publication()
    active_fetcher = fetcher or AnonymousPublicFetcher(
        public_base_url,
        user_agent=user_agent,
        allow_insecure_http=allow_insecure_http,
    )
    active_storage = storage if storage is not None else PublicHttpReadOnlyStorage(active_fetcher)
    collection = collect_pilot_external_tables(
        families=families,
        public_base_url=public_base_url,
        bridge_prefix=bridge_prefix,
        fetcher=active_fetcher,
        contracts_dir=contracts_dir,
        joins_path=joins_path,
        verify_artifact_roots=verify_artifact_roots,
        observed_at=observed_at,
        user_agent=user_agent,
        allow_insecure_http=allow_insecure_http,
    )
    pointer_key = f"{collection.bridge_prefix}/current.json"
    eff_prior = _bridge_prior(active_storage, pointer_key, expected_prior_release_id, collection)
    key_indexes, key_index_report = collect_key_indexes(collection, active_fetcher)

    table_names = {t.table_name for t in collection.tables}
    with tempfile.TemporaryDirectory(prefix="spicy-regs-ddk-dryrun-") as tmp_dir:
        cat_out = Path(output_dir) if output_dir is not None else Path(tmp_dir) / "catalog"
        resolved_imports, resolved_peers = resolve_peer_catalog_imports(
            import_peers,
            stage_dir=Path(tmp_dir) / "peers",
            fetcher=active_fetcher,
            storage=active_storage,
            user_agent=user_agent,
            allow_insecure_http=allow_insecure_http,
        )
        eff_imports = {**resolved_imports, **(dict(imports) if imports else {})}
        eff_peers = {**resolved_peers, **(dict(peer_catalogs) if peer_catalogs else {})}
        cross_rels = _extract_cross_catalog_relationships(
            table_names,
            imports=eff_imports or None,
            peer_catalogs=eff_peers or None,
        )
        bundle = _build_bundle_with_key_indexes(
            collection,
            key_indexes,
            key_index_report,
            output_dir=cat_out,
            bundle_dir=bundle_dir,
            bucket=bucket,
            expected_prior_release_id=eff_prior,
            storage=active_storage,
            verify_schema_parity=True,
            synthesize_iceberg=True,
            indexed_collections=validated_collections or None,
            extra_search_mappings=extra_search_mappings,
            imports=eff_imports or None,
            peer_catalogs=eff_peers or None,
            user_agent=user_agent,
            allow_insecure_http=allow_insecure_http,
        )
        # Schema parity was already verified across every member during bundle assembly;
        # dry_run_remote_publication checks CAS pointer, HEAD size parity, and catalog upload plan.
        dry_receipt = dp.dry_run_remote_publication(
            bundle,
            storage=active_storage,
            expected_prior_release_id=eff_prior,
            verify_schema_parity=False,
            allow_insecure_http=allow_insecure_http,
        )
        iceberg_check = _check_iceberg_metadata_locations(bundle, collection.public_base_url)

    emitted_search_map = build_search_source_map(
        indexed_collections=validated_collections or None,
        available_tables=table_names,
        extra_mappings=extra_search_mappings,
    )
    return {
        **dry_receipt,
        "families": list(collection.families),
        "tables": len(collection.tables),
        "parquet_referenced_count": len(dry_receipt["parquet_referenced"]),
        "total_bytes": collection.total_bytes,
        "total_rows": collection.total_rows,
        "observed_at": collection.observed_at,
        "lock_sha256": bundle.lock_sha256,
        "catalog_sha256": bundle.catalog_sha256,
        "relationship_count": len(collection.relationships) + len(cross_rels),
        "cross_catalog_relationship_count": len(cross_rels),
        "import_count": len(eff_imports),
        "imported_catalogs": sorted(eff_imports),
        "schema_parity_passed": len(bundle.schema_parity),
        "schema_parity_total": collection.member_count,
        "catalog_upload_count": len(dry_receipt["catalog_uploads"]),
        "catalog_reused_count": len(dry_receipt["catalog_reused"]),
        "family_generations": dict(collection.family_generations),
        "rollup_inputs": collection.rollup_inputs,
        "unpublished_tables": dict(collection.unpublished_tables),
        "search_source_map_count": len(emitted_search_map),
        "search_collections": list(dict.fromkeys(v["searchCollection"] for v in emitted_search_map.values())),
        "key_indexes": key_index_report,
        **iceberg_check,
    }


class _SourceSelectionChanged(BridgeError):
    """The origin changed before any write to the public pointer."""

    def __init__(self, path: str, prior_release_id: str | None):
        super().__init__(f"{path} changed during DDK publication; rebuild before selecting the catalog")
        self.prior_release_id = prior_release_id


class _PointerCommitHookStorage:
    """Recheck the captured selection before the conditional PUT and purge only on success."""

    def __init__(
        self, inner: Any, *, pointer_key: str, collection: PilotCollection, purge: bool, prior_release_id: str | None,
    ) -> None:
        self._inner = inner
        self._prior_release_id = prior_release_id
        self._pointer_key = pointer_key
        self._collection = collection
        self._purge = purge

    def head_object(self, key: str) -> dict[str, Any]:
        return self._inner.head_object(key)

    def get_bytes(
        self,
        key: str,
        *,
        byte_range: tuple[int, int] | None = None,
        if_match: str | None = None,
    ) -> bytes:
        return self._inner.get_bytes(key, byte_range=byte_range, if_match=if_match)

    def put_bytes(
        self,
        key: str,
        data: bytes,
        *,
        content_type: str = "application/octet-stream",
        if_match: str | None = None,
        if_none_match: bool = False,
    ) -> dict[str, Any]:
        if key == self._pointer_key and self._collection.rollup_inputs:
            # Read origin, not the CDN. An old selection can remain cached during the build.
            for path, expected in (
                (pub.INDEX_V2_KEY, self._collection.source_index_sha256),
                (pub.SNAPSHOT_POINTER, self._collection.rulemaking_latest_sha256),
            ):
                if expected is not None and sha256(self._inner.get_bytes(path)).hexdigest() != expected:
                    raise _SourceSelectionChanged(path, self._prior_release_id)
        result = self._inner.put_bytes(
            key,
            data,
            content_type=content_type,
            if_match=if_match,
            if_none_match=if_none_match,
        )
        if key == self._pointer_key and self._purge:
            cloudflare.purge_urls([f"{self._collection.public_base_url}/{key}"])
        return result

    def delete_object(self, key: str) -> None:
        self._inner.delete_object(key)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


def publish_bridge(
    *,
    families: Sequence[str] | None = None,
    public_base_url: str = DEFAULT_PUBLIC_BASE_URL,
    bridge_prefix: str = BRIDGE_PREFIX,
    bucket: str | None = None,
    storage: Boto3BridgeStorageAdapter | Any | None = None,
    fetcher: AnonymousPublicFetcher | None = None,
    contracts_dir: Path = odcs_contracts.DEFAULT_ODCS_DIR,
    joins_path: Path = odcs_contracts.DEFAULT_TABLE_JOINS_PATH,
    output_dir: Path | str | None = None,
    bundle_dir: Path | str | None = None,
    expected_prior_release_id: Any = "auto",
    verify_member_bytes: bool = False,
    schema_readback_mode: str = "auto",
    verify_artifact_roots: bool = True,
    purge_pointer_cache: bool = True,
    indexed_collections: Sequence[str] | None = None,
    extra_search_mappings: Sequence[SearchSourceMapping] | None = None,
    import_peers: Sequence[str] | Mapping[str, Path | str] | None = None,
    imports: Mapping[str, Mapping[str, Any]] | None = None,
    peer_catalogs: Mapping[str, Any] | None = None,
    observed_at: str | None = None,
    user_agent: str = BRIDGE_USER_AGENT,
    allow_insecure_http: bool = False,
) -> dict[str, Any]:
    """Publish the zero-copy DDK catalog bridge with CAS preconditions and anonymous HTTP readback."""
    validated_collections = _validate_indexed_collections(
        indexed_collections, extra_mappings=extra_search_mappings
    )
    if schema_readback_mode not in {"auto", "full", "range"}:
        raise ValueError(
            f"schema_readback_mode must be 'auto', 'full', or 'range', got {schema_readback_mode!r}"
        )
    if not verify_member_bytes and schema_readback_mode == "full":
        raise ValueError("verify_member_bytes=True is required when schema_readback_mode='full'")
    dp = _load_ddk_publication()
    active_storage = (
        storage
        if storage is not None
        else Boto3BridgeStorageAdapter(bucket=bucket, bridge_prefix=bridge_prefix)
    )
    eff_bucket = getattr(active_storage, "bucket", bucket or DEFAULT_BUCKET)
    active_fetcher = fetcher or AnonymousPublicFetcher(
        public_base_url,
        user_agent=user_agent,
        allow_insecure_http=allow_insecure_http,
    )
    collection = collect_pilot_external_tables(
        families=families,
        public_base_url=public_base_url,
        bridge_prefix=bridge_prefix,
        fetcher=active_fetcher,
        contracts_dir=contracts_dir,
        joins_path=joins_path,
        verify_artifact_roots=verify_artifact_roots,
        observed_at=observed_at,
        user_agent=user_agent,
        allow_insecure_http=allow_insecure_http,
    )
    pointer_key = f"{collection.bridge_prefix}/current.json"
    eff_prior = _bridge_prior(active_storage, pointer_key, expected_prior_release_id, collection)
    key_indexes, key_index_report = collect_key_indexes(collection, active_fetcher, storage=active_storage)

    publish_storage = _PointerCommitHookStorage(
        active_storage, pointer_key=pointer_key, collection=collection, purge=purge_pointer_cache,
        prior_release_id=eff_prior,
    )

    table_names = {t.table_name for t in collection.tables}
    with tempfile.TemporaryDirectory(prefix="spicy-regs-ddk-publish-") as tmp_dir:
        cat_out = Path(output_dir) if output_dir is not None else Path(tmp_dir) / "catalog"
        resolved_imports, resolved_peers = resolve_peer_catalog_imports(
            import_peers,
            stage_dir=Path(tmp_dir) / "peers",
            fetcher=active_fetcher,
            storage=PublicHttpReadOnlyStorage(active_fetcher),
            user_agent=user_agent,
            allow_insecure_http=allow_insecure_http,
        )
        eff_imports = {**resolved_imports, **(dict(imports) if imports else {})}
        eff_peers = {**resolved_peers, **(dict(peer_catalogs) if peer_catalogs else {})}
        cross_rels = _extract_cross_catalog_relationships(
            table_names,
            imports=eff_imports or None,
            peer_catalogs=eff_peers or None,
        )
        bundle = _build_bundle_with_key_indexes(
            collection,
            key_indexes,
            key_index_report,
            output_dir=cat_out,
            bundle_dir=bundle_dir,
            bucket=eff_bucket,
            expected_prior_release_id=eff_prior,
            storage=PublicHttpReadOnlyStorage(active_fetcher),
            verify_schema_parity=True,
            synthesize_iceberg=True,
            indexed_collections=validated_collections or None,
            extra_search_mappings=extra_search_mappings,
            imports=eff_imports or None,
            peer_catalogs=eff_peers or None,
            user_agent=user_agent,
            allow_insecure_http=allow_insecure_http,
        )
        iceberg_check = _check_iceberg_metadata_locations(bundle, collection.public_base_url)
        pub_receipt = dp.publish_and_verify_remote_publication(
            bundle,
            storage=publish_storage,
            anonymous_fetch=active_fetcher,
            expected_prior_release_id=eff_prior,
            # Assembly already checks every public footer. Read back the release
            # metadata and member sizes without repeating the fixed-limit footer pass.
            declared_schemas=collection.declared_schemas if verify_member_bytes else None,
            schema_check_order=True,
            schema_check_nullability=False,
            schema_readback_mode=schema_readback_mode,
            verify_schema_parity=False,
            verify_member_bytes=verify_member_bytes,
            allow_insecure_http=allow_insecure_http,
            user_agent=active_fetcher.user_agent,
        )

    emitted_search_map = build_search_source_map(
        indexed_collections=validated_collections or None,
        available_tables=table_names,
        extra_mappings=extra_search_mappings,
    )
    return {
        **pub_receipt,
        "schema_parity": [
            {key: check[key] for key in ("table_name", "remote_key", "status", "byte_size", "footer_sha256")}
            for check in bundle.schema_parity
        ],
        "families": list(collection.families),
        "tables": len(collection.tables),
        "parquet_referenced_count": len(pub_receipt["parquet_referenced"]),
        "total_bytes": collection.total_bytes,
        "total_rows": collection.total_rows,
        "observed_at": collection.observed_at,
        "relationship_count": len(collection.relationships) + len(cross_rels),
        "cross_catalog_relationship_count": len(cross_rels),
        "import_count": len(eff_imports),
        "imported_catalogs": sorted(eff_imports),
        "family_generations": dict(collection.family_generations),
        "rollup_inputs": collection.rollup_inputs,
        "unpublished_tables": dict(collection.unpublished_tables),
        "search_source_map_count": len(emitted_search_map),
        "search_collections": list(dict.fromkeys(v["searchCollection"] for v in emitted_search_map.values())),
        "key_indexes": key_index_report,
        **iceberg_check,
    }


def load_pilot_declared_schemas(
    *,
    families: Sequence[str] | None = None,
    contracts_dir: Path = odcs_contracts.DEFAULT_ODCS_DIR,
) -> dict[str, pa.Schema]:
    """Load exact ``pa.Schema`` declarations for enrolled families from committed ODCS contracts."""
    selected = tuple(dict.fromkeys(families if families is not None else odcs_contracts.PILOT_FAMILIES))
    if selected == ("all",):
        selected = tuple(sorted(odcs_contracts.FAMILY_TABLES))
    schemas: dict[str, pa.Schema] = {}
    for family in selected:
        loaded = odcs_contracts.load_enrolled_family_contract(family, contracts_dir=contracts_dir)
        if loaded is None:
            raise BridgeError(f"Family {family!r} is not enrolled in ODCS contracts at {contracts_dir}")
        contract, _ = loaded
        for table_name, arrow_schema in odcs_contracts.contract_declared_schemas(contract).items():
            if table_name in schemas:
                raise BridgeError(f"Duplicate declared schema for table {table_name!r}")
            schemas[table_name] = arrow_schema
    return schemas


class _ReadbackSelection:
    """Use the selected DDK release to choose schemas, then let DDK verify those same bytes."""

    def __init__(self, fetcher: AnonymousPublicFetcher, pointer_key: str) -> None:
        self._fetcher = fetcher
        self._pinned = {pointer_key: fetcher(pointer_key)}

        def read_once(key: str) -> bytes:
            self._pinned[key] = fetcher(key)
            return self._pinned[key][0]

        self.tables = _selected_tables(json.loads(self._pinned[pointer_key][0]), pointer_key, read_once)

    def __call__(self, key: str) -> tuple[bytes, str | None]:
        return self._pinned[key] if key in self._pinned else self._fetcher(key)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._fetcher, name)


def verify_live_bridge_readback(
    *,
    public_base_url: str = DEFAULT_PUBLIC_BASE_URL,
    bridge_prefix: str = BRIDGE_PREFIX,
    bucket: str = DEFAULT_BUCKET,
    families: Sequence[str] | None = None,
    declared_schemas: Mapping[str, pa.Schema] | None = None,
    contracts_dir: Path = odcs_contracts.DEFAULT_ODCS_DIR,
    fetcher: AnonymousPublicFetcher | None = None,
    expected_release_id: str | None = None,
    expected_lock_sha256: str | None = None,
    verify_member_bytes: bool = False,
    schema_readback_mode: str = "auto",
    user_agent: str = BRIDGE_USER_AGENT,
    timeout: float = 30.0,
    allow_insecure_http: bool = False,
) -> dict[str, Any]:
    """Independently verify the live anonymous DDK catalog, Iceberg metadata, and Parquet schemas."""
    dp = _load_ddk_publication()
    active_fetcher = fetcher or AnonymousPublicFetcher(
        public_base_url,
        user_agent=user_agent,
        timeout=timeout,
        allow_insecure_http=allow_insecure_http,
    )
    destination = make_bridge_destination(
        bucket=bucket,
        bridge_prefix=bridge_prefix,
        public_base_url=public_base_url,
        allow_insecure_http=allow_insecure_http,
    )
    eff_schemas = (
        dict(declared_schemas)
        if declared_schemas is not None
        else load_pilot_declared_schemas(families=families, contracts_dir=contracts_dir)
    )
    if schema_readback_mode not in {"auto", "full", "range"}:
        raise ValueError(f"Invalid schema_readback_mode: {schema_readback_mode!r}")
    if not verify_member_bytes and schema_readback_mode == "full":
        raise ValueError("verify_member_bytes=True is required when schema_readback_mode='full'")
    # A DDK release may predate the first approvals publication even after the
    # source index moves. Explicit family requests and supplied schemas stay strict.
    selection = None
    all_scope = tuple(families or ()) == ("all",)
    daily = "docket_daily_comment_volume"
    if declared_schemas is None and (all_scope or daily in eff_schemas):
        selection = _ReadbackSelection(active_fetcher, destination.pointer_key)
        if all_scope and "state_program_approvals" not in selection.tables:
            eff_schemas.pop("state_program_approvals", None)
        if all_scope:
            for family in ("accountability-wave-b1", *epa_catalog.FAMILIES):
                tables = odcs_contracts.FAMILY_TABLES.get(family, ())
                if tables and selection.tables.keys().isdisjoint(tables):
                    for name in tables:
                        eff_schemas.pop(name, None)
        if all_scope and (absent := eff_schemas.keys() - selection.tables.keys() - {daily}):
            # Accept a missing table only while its live family has not published it either.
            index = json.loads(active_fetcher(pub.INDEX_V2_KEY)[0])
            live = odcs_contracts.published_family_tables(index)
            for table in absent:
                family = odcs_contracts.family_for_table(table)
                if family in _PRE_RELEASE_FAMILIES and family not in index["families"]:
                    del eff_schemas[table]
                elif family in live and table not in live[family]:
                    del eff_schemas[table]
        if daily in eff_schemas and daily not in selection.tables:
            # The prior release must pin the same historical comments generation for both files.
            digests = set()
            for name in pub.COMMENTS_EXPORT_TABLES:
                members = selection.tables.get(name, {}).get("members", [])
                if len(members) != 1:
                    raise BridgeError(f"Missing or ambiguous legacy {name} member")
                match = re.fullmatch(r"generations/comments/([0-9a-f]{64})/" + name + r"\.parquet", members[0]["remote_key"])
                if not match:
                    raise BridgeError(f"Invalid historical comments path for {name}")
                digests.add(match[1])
            if len(digests) != 1:
                raise BridgeError("Historical comments members disagree on generation")
            _require_legacy_comments_generation(digests.pop(), active_fetcher)
            del eff_schemas[daily]
    readback = dp.verify_http_consumer_readback(
        selection or active_fetcher,
        destination,
        expected_release_id=expected_release_id,
        expected_lock_sha256=expected_lock_sha256,
        verify_member_bytes=verify_member_bytes,
        allow_insecure_http=allow_insecure_http,
        declared_schemas=eff_schemas if verify_member_bytes else None,
        schema_check_order=True,
        schema_check_nullability=False,
        schema_readback_mode=schema_readback_mode,
        user_agent=active_fetcher.user_agent,
        timeout=timeout,
    )
    if verify_member_bytes:
        return readback

    storage = PublicHttpReadOnlyStorage(active_fetcher)

    def read_footer(member: dict[str, Any]) -> tuple[dict[str, Any], pa.Schema, int]:
        key = member["remote_key"]
        size = member["size"]
        header = storage.get_bytes(key, byte_range=(0, 3))
        trailer = storage.get_bytes(key, byte_range=(size - 8, size - 1))
        length = int.from_bytes(trailer[:4], "little")
        if header != b"PAR1" or trailer[4:] != b"PAR1" or not 0 < length <= size - 12:
            raise BridgeError(f"Invalid Parquet footer for {key!r}")
        footer = storage.get_bytes(key, byte_range=(size - 8 - length, size - 9))
        digest = sha256(footer).hexdigest()
        schema = pq.read_schema(pa.BufferReader(header + footer + trailer))
        return {**member, "verification": "range", "footer_sha256": digest}, schema, length + 12

    schemas_by_table: dict[str, list[pa.Schema]] = {}
    members = []
    tables = readback["manifest"]["logical_tables"]
    expected_footers = {
        member["remote_key"]: member.get("footer_sha256")
        for table in tables
        for member in table["members"]
    }
    with ThreadPoolExecutor(max_workers=8) as executor:
        for member, schema, bytes_read in executor.map(read_footer, readback["verified_members"]):
            key = member["remote_key"]
            if (expected := expected_footers[key]) and member["footer_sha256"] != expected:
                raise BridgeError(f"Parquet footer SHA-256 disagrees with the release manifest for {key!r}")
            schemas_by_table.setdefault(member["table_name"], []).append(schema)
            members.append(member)
            readback["public_bytes_read"] += bytes_read
    readback["verified_members"] = members
    readback["verified_schemas"] = dp.verify_parquet_schema_parity(
        eff_schemas,
        schemas_by_table,
        partition_keys_by_table={table["table_name"]: table["partition_keys"] for table in tables},
    )
    return readback


def _parse_families_arg(raw: Sequence[str] | None) -> tuple[str, ...]:
    if not raw:
        return odcs_contracts.PILOT_FAMILIES
    # Resolve the standalone "all" selector against the publication captured by the operation.
    if len(raw) == 1 and raw[0].strip() == "all":
        return ("all",)
    parsed: list[str] = []
    for item in raw:
        for part in item.split(","):
            slug = part.strip()
            if not slug:
                continue
            if slug == "pilot":
                parsed.extend(odcs_contracts.PILOT_FAMILIES)
            elif slug == "all":
                parsed.extend(sorted(odcs_contracts.FAMILY_TABLES))
            else:
                parsed.append(slug)
    return tuple(dict.fromkeys(parsed)) or odcs_contracts.PILOT_FAMILIES


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="publish-ddk-bridge",
        description="Zero-copy DDK catalog and Iceberg v2 bridge over immutable spicy-regs R2 generations.",
    )
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument(
        "--dry-run",
        action="store_true",
        help="Read-only dry run verifying strict ODCS Parquet schema parity and zero Parquet uploads.",
    )
    mode.add_argument(
        "--publish",
        action="store_true",
        help="Publish additive shadow DDK catalog and Iceberg v2 metadata with CAS preconditions.",
    )
    mode.add_argument(
        "--verify-live",
        action="store_true",
        help="Run standalone anonymous HTTP consumer readback against the live bridge pointer.",
    )
    parser.add_argument(
        "--families",
        action="append",
        default=None,
        help="Family set to bridge: 'pilot' (default), 'all', or comma-separated/repeatable slugs.",
    )
    parser.add_argument(
        "--indexed-collections",
        action="append",
        default=None,
        help=(
            "Search collections to advertise in urn:ddk:search:source-map: omitted/'none' (default, "
            "emit none), 'all' (all supported non-comment collections), or comma-separated/repeatable "
            f"slugs from: {', '.join(SEARCH_COLLECTIONS)}."
        ),
    )
    parser.add_argument(
        "--extra-search-sourcemap",
        action="append",
        type=Path,
        default=None,
        help=(
            "Repeatable path to a shard-builder receipt JSON declaring additional Wave collection "
            "ddk_sourcemap entries (e.g. accountability_disclosures, legislative_regulatory_spine)."
        ),
    )
    parser.add_argument(
        "--import-peers",
        action="append",
        default=None,
        help=(
            "Cross-catalog DDK peer imports (ss-k8lf): omitted/'none' (default), 'all', known peer "
            f"aliases ({', '.join(sorted(DEFAULT_PEER_CATALOG_IMPORTS))}), or '<alias>=<dir_or_prefix_or_url>'."
        ),
    )
    parser.add_argument(
        "--rebuild-on-input-change",
        action="store_true",
        help="Rebuild once if source selection changes before publishing. Requires --publish and temporary staging.",
    )
    parser.add_argument(
        "--expect-prior-release-id",
        default="auto",
        help="CAS prior release expectation: 'auto' (re-read live pointer), 'none' (bootstrap), or 64-hex release_id.",
    )
    parser.add_argument(
        "--public-base-url",
        default=DEFAULT_PUBLIC_BASE_URL,
        help=f"Public HTTPS origin for anonymous reads (default: {DEFAULT_PUBLIC_BASE_URL}).",
    )
    parser.add_argument(
        "--bridge-prefix",
        default=BRIDGE_PREFIX,
        help=f"Isolated R2 prefix owned by the bridge (default: {BRIDGE_PREFIX}).",
    )
    parser.add_argument(
        "--contracts-dir",
        type=Path,
        default=odcs_contracts.DEFAULT_ODCS_DIR,
        help="Directory holding committed ODCS v3.2.0 contracts and manifest.json.",
    )
    parser.add_argument(
        "--bundle-dir",
        type=Path,
        default=None,
        help="Optional directory to materialize staged current.json, release.manifest.json, and Iceberg metadata.",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=None,
        help="Optional path to write the JSON receipt/summary.",
    )
    parser.add_argument(
        "--observed-at",
        default=None,
        help="Optional ISO-8601 UTC timestamp override (defaults to deterministic max upstream timestamp).",
    )
    parser.add_argument(
        "--user-agent",
        default=BRIDGE_USER_AGENT,
        help=f"Explicit HTTP User-Agent header (default: {BRIDGE_USER_AGENT}).",
    )
    parser.add_argument(
        "--verify-member-bytes",
        action="store_true",
        help="Download full Parquet member bytes during readback.",
    )
    parser.add_argument(
        "--allow-insecure-http",
        action="store_true",
        help="Permit loopback http:// URLs for local tests only.",
    )
    return parser


def _json_safe(value: Any) -> Any:
    if isinstance(value, Mapping):
        return {str(k): _json_safe(v) for k, v in value.items()}
    if isinstance(value, (set, frozenset)):
        return sorted(_json_safe(item) for item in value)
    if isinstance(value, (list, tuple)):
        return [_json_safe(item) for item in value]
    if isinstance(value, Path):
        return str(value)
    return value


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.rebuild_on_input_change and (not args.publish or args.bundle_dir is not None):
        parser.error("--rebuild-on-input-change requires --publish without --bundle-dir")
    families = _parse_families_arg(args.families)
    try:
        extra_mappings_list: list[SearchSourceMapping] = []
        for path in args.extra_search_sourcemap or ():
            extra_mappings_list.extend(load_extra_search_source_mappings(path))
        extra_mappings = tuple(extra_mappings_list) or None
        indexed_collections = _parse_indexed_collections_arg(
            args.indexed_collections, extra_mappings=extra_mappings
        )
        if args.dry_run:
            result = dry_run_bridge(
                families=families,
                public_base_url=args.public_base_url,
                bridge_prefix=args.bridge_prefix,
                contracts_dir=args.contracts_dir,
                bundle_dir=args.bundle_dir,
                expected_prior_release_id=args.expect_prior_release_id,
                indexed_collections=indexed_collections,
                extra_search_mappings=extra_mappings,
                import_peers=args.import_peers,
                observed_at=args.observed_at,
                user_agent=args.user_agent,
                allow_insecure_http=args.allow_insecure_http,
            )
        elif args.publish:
            publish = partial(
                publish_bridge,
                families=families,
                public_base_url=args.public_base_url,
                bridge_prefix=args.bridge_prefix,
                contracts_dir=args.contracts_dir,
                bundle_dir=args.bundle_dir,
                verify_member_bytes=args.verify_member_bytes,
                indexed_collections=indexed_collections,
                extra_search_mappings=extra_mappings,
                import_peers=args.import_peers,
                observed_at=args.observed_at,
                user_agent=args.user_agent,
                allow_insecure_http=args.allow_insecure_http,
            )
            try:
                result = publish(expected_prior_release_id=args.expect_prior_release_id)
            except _SourceSelectionChanged as exc:
                if not args.rebuild_on_input_change:
                    raise
                # Start from new source reads and a new temporary directory. Keep the
                # original DDK precondition so a concurrent publisher still wins.
                print(f"{exc}. Rebuilding once.", file=sys.stderr)
                result = publish(expected_prior_release_id=exc.prior_release_id or "none")
        else:
            result = verify_live_bridge_readback(
                public_base_url=args.public_base_url,
                bridge_prefix=args.bridge_prefix,
                families=families,
                contracts_dir=args.contracts_dir,
                verify_member_bytes=args.verify_member_bytes,
                user_agent=args.user_agent,
                allow_insecure_http=args.allow_insecure_http,
            )
    except Exception as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    rendered = json.dumps(_json_safe(result), indent=2, sort_keys=True) + "\n"
    if args.output is not None:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(rendered, encoding="utf-8")
    sys.stdout.write(rendered)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
