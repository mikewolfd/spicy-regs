"""The published tables' cross-table joins: declared once, with the measured baseline each is held to.

A join names a child table and columns and the parent table and columns they
reference. It resolves when a distinct non-null child key occurs in the parent.
Each carries a measured rate (``BASELINE_RECEIPTS``, with later dates in each
reason or measurement); its floor is that rate truncated to four decimals, and
``scripts/check_table_joins.py`` fails a join that falls below it. Joins that
are low by design, or by a table's current selection, are declared with that
rate and the reason, so the check still covers them. ``spicy-regs-dict
generate`` bundles them as ``table_joins.json`` beside ``table_metadata.json``
and ``check`` refuses a stale copy. ``references`` is the measurement-free
shape; SpicyDocs 0.36.0 contracts state the joins onto a parent's identity as
``TableContract.references``, and ``tests/test_table_joins.py`` holds each of
those to a join declared here. Standard library only: the MCP image imports it.
"""

from __future__ import annotations

import json
import math
import re
from dataclasses import dataclass, replace
from pathlib import Path

from spicy_regs.subject_catalog import descriptors as _policy_descriptors

RECORD = Path(__file__).with_name("table_joins.json")
RECORD_FORMAT = "spicy-regs-table-joins"
#: Exclude paths rooted on a maintainer's machine from public join notes.
#: Repository-relative paths, URLs and tokens such as ``/002`` do not match.
_MAINTAINER_PATH = re.compile(r"(?<![\w/.~])(?:~|/[A-Za-z][\w.-]*)/[^`\s]*")
BASELINE_DATE = "2026-09-26"
BASELINE_RECEIPTS = (
    "src/spicy_regs/join_measurements.json",
    "docs/evidence/join-courtlistener-scdb-2026-12-03.json",
    "docs/evidence/statute-compilations-joins.json",
    "docs/evidence/join-fara-full-2026-12-03.json",
    "docs/evidence/join-missing-links-2026-12-26.json",
    "docs/evidence/join-cross-family-2026-12-03.json",
    "docs/evidence/join-scope-audit-2026-12-01.json",
    "docs/evidence/join-scope-audit-2026-11-28.json",
    "docs/evidence/column-navigation-2026-10-06.json",
    "docs/evidence/explorer-joins-2026-10-03.json",
    "docs/evidence/scorecard-navigation-2026-10-03.json",
    "docs/evidence/scorecard-source-joins-2026-10-04.json",
)

#: Links removed on purpose, by ``Join.name``, each with its reason. The public DDK federation keeps every link it
#: has published until its removal is reviewed; this list is that review. Removing or renaming a declared join
#: without an entry fails the changed-joins check, which would otherwise surface only as a stalled refresh.
REMOVED_JOINS = {
    "gsa_iolp_leases.state+congressional_district -> sam_entities.state+congressional_district": (
        "A district links every lease to every registered entity there. Compare separate district totals."
    ),
    "gsa_iolp_leases.zip_code -> sam_entities.zip_code": (
        "A shared ZIP does not identify a lease counterparty. Aggregate each table by ZIP before comparing."
    ),
    "senate_financial_summary_pages.package_id -> senate_disbursement_pages.package_id": (
        "A package identifies a report, so each summary page matches every ledger page. Compare report totals."
    ),
    "irs990_grants.recipient_ein -> irs990_filings.ein":
        "Each grant matched every filing year for its recipient (23.83 million pairs). Use irs_eo_bmf for "
        "recipient identity and match filing_id plus ein for the grant's own filing.",
    "sec_filings.cik -> sec_issuer_sources.cik":
        "An issuer has submissions, history pages and company facts. Its CIK cannot identify a filing's source.",
    "sec_insider_trades.issuer_cik -> sec_issuer_sources.cik":
        "Each trade matched every source page for its issuer. A CIK identifies the issuer only.",
    "sec_fact_scopes.cik -> sec_issuer_sources.cik":
        "Every concept also matched unrelated submissions and history pages. Only company facts describe the scope.",
    "rule_targets.cfr_title+cfr_part -> cfr_sections.title+part":
        "A part citation does not identify a section. This many-to-many match produced 56,400,498 edges, "
        "including 10,214,484 for 40 CFR Part 52 alone. Use refspec:cfr-parts for part lookups.",
    "usaspending_transactions.award_key -> usaspending_awards.award_key":
        "An award can recur across fiscal years. Match the archive digest and the award key together.",
    "state_program_approvals.document_number+publication_date -> "
    "federal_register_document_bodies.document_number+publication_date":
        "Matched 0 of 17,714 approvals: the bodies table holds significant rules since 2021, and no approval is one.",
    "fec_election_results.state+district+source_cycle -> house_district_members.state_abbr+election_district+election_year":
        "Led a special election's result to the next Congress's member. The link on contest_year and contest_term replaces it.",
    "house_district_members.bioguide_id+term_index -> member_vote_terms.bioguide_id+term_index":
        "Gave votes of Puerto Rico's four-year terms to two Congresses. The link that also matches congress replaces it.",
    "usaspending_subawards.parent_award_key+awarding_agency_code+fiscal_year -> "
    "usaspending_awards.award_key+awarding_agency_code+fiscal_year":
        "Constraining on fiscal_year dropped subawards whose prime award had activity only in a prior fiscal year. "
        "Replaced by the cross-year (parent_award_key, awarding_agency_code) join with many cardinality.",
    "sam_entities.state+congressional_district -> fec_election_results.state+district":
        "District-to-district join fanned out across every SAM entity and every FEC election row in the same "
        "district (205.1x average, 664x max; ~153M rows). Aggregate each table to district grain before comparing.",
    "sam_opportunity_observations.naics_code_raw -> sam_entities.primary_naics":
        "Industry-attribute M:N fanout bomb: joins every opportunity in a NAICS code to up to 23,477 registered "
        "vendors (measured 2026-12-03: 234,571,078 inner-join rows across 68,555 non-null child rows and 796,614 "
        "parent rows, 3,422x avg fanout; receipt docs/evidence/join-cross-family-2026-12-03.json). Aggregate each "
        "table to NAICS grain before comparing.",
    "senate_expenditures.package_id -> senate_disbursements.package_id":
        "Volume-level M:N fanout bomb: GovInfo package_id names a whole semiannual PDF report, pairing every ruled "
        "line with up to 60,309 disbursements (measured 2026-12-03: 140,862,120 inner-join rows across 3,195 child "
        "rows and 1,519,303 parent rows, 44,088x avg fanout; receipt docs/evidence/join-cross-family-2026-12-03.json). "
        "Aggregate each table to package_id grain before comparing.",
}

#: An exact catalog link would miss valid matches or pair missing identifiers. Keep the normalized joins
#: declared and checked. Counts are distinct values on the live tables on 2026-12-27 unless noted.
NOT_IN_CATALOG = {
    "sam_exclusion_observations.npi -> cms_open_payments_summaries.npi":
        "On 2026-12-31 exact equality produced 731,545,637 pairs, including matches between blank NPIs. "
        "The checked join excludes blank identifiers and matched 263 rows.",
    "gsa_iolp_leases.state+congressional_district -> fec_election_results.state+district":
        "Matched 0 of 433 districts: leases write AK 0200 where the other table writes AK 00.",
    "gsa_iolp_leases.state+congressional_district -> members.current_term_state+current_term_district":
        "Matched 0 of 433 districts: leases write VA 5108 where the other table writes VA 8.",
    "fec_election_results.state+district -> members.current_term_state+current_term_district":
        "Matched 156 of 449 districts: one table writes NH 01 and the other NH 1.",
    "fara_foreign_principals.country -> lobbying_foreign_entities.country_display":
        "Matched 0 of 137 countries: the two tables use capital letters differently.",
    "house_disclosure_filings.state_district -> census_acs_congressional_district_observations.district_geoid":
        "Matched 0 of 435 districts: filings write CA47 where the other table writes 0647.",
    "house_disclosure_filings.state_district -> gsa_iolp_leases.congressional_district":
        "Matched 0 of 433 districts: filings write CA47 where the other table writes 0647.",
    "person_identity_decisions.external_native_id -> lobbying_activity_lobbyists.lobbyist_id":
        "Matched 0 of 1,408 people: decisions write lda_lobbyist:778 where the other table writes 778.",
    "usaspending_awards.awarding_agency_code -> cbo_spending_detail.tin":
        "Matched 0 values: the agency code is only part of the other column.",
}

#: Links still declared, by ``Join.name``, that the catalog now publishes under a new id because what they match
#: changed. A published link can't be edited, so the refresh must be allowed to drop the old id.
REISSUED_JOINS = {
    name: "The catalog now states which rows the link is for." for name in (
        "fec_financial_profiles.entity_id -> fec_committees.committee_id",
        "fec_financial_profiles.entity_id+source_cycle -> fec_candidate_history.candidate_id+cycle",
        "fec_financial_profiles.entity_id+source_cycle -> fec_committee_history.committee_id+cycle",
        "cms_open_payments_summaries.native_id -> hospital_cost_reports.ccn",
        "epa_frs_crosswalk.registry_id+pgm_sys_id -> epa_tri_facilities.frs_id+tri_facility_id",
        "sector_classification_evidence.native_entity_id -> fec_committees.committee_id",
        "person_identity_decisions.external_native_id -> lobbying_activity_lobbyists.lobbyist_id",
    )
}

#: Specific prior DDK relationship IDs retired when a reissued join's ``when`` clause changed.
#: ``catalog_link_id()`` only names the bare unfiltered ID, so ``ddk_federation`` unions these in.
REISSUED_LINK_IDS = {
    "urn:spicy-regs:rel:cms_open_payments_summaries:native_id:to:hospital_cost_reports:ccn:when:recipient_type":
        "Replaced by :when:aggregation_level.recipient_type to exclude 124 state-aggregate rows.",
}


def catalog_link_id(name: str) -> str:
    """The id the DDK catalog gives the join with this ``Join.name``."""
    sides = [side.partition(".")[::2] for side in name.split(" -> ")]
    (child, child_columns), (parent, parent_columns) = sides
    return (f"urn:spicy-regs:rel:{child}:{child_columns.replace('+', '.')}"
            f":to:{parent}:{parent_columns.replace('+', '.')}")


def contract_link_id(name: str) -> str:
    """The id DDK gives a link it takes from the table contract's foreign key instead of from the catalog.

    A join in ``NOT_IN_CATALOG`` may have been published under either id.
    """
    child, parent = (side.replace(".", "-").replace("+", "_") for side in name.split(" -> "))
    return f"urn:spicy-regs:catalog:public:relationship:fk-{child}-to-{parent}"


#: What the declared joins in a description establish, bundled as the record's ``basis`` so the server states
#: the meaning beside the record it describes rather than holding a second copy.
BASIS = (
    "The dictionary lists declared joins. At each baseline, baseline_keys counts distinct non-null child keys "
    "and baseline_missing counts those absent from the parent. scripts/check_table_joins.py checks live match "
    "rates against floor_pct. A 'complete' join expects every non-null key to match a parent row, but it does "
    "not check that the publisher paired them correctly. A 'scope' or 'design' join can have gaps. Read its "
    "reason and check missing matches. Even with an empty list, column descriptions may explain other links, "
    "including JSON-array joins."
)

#: Expected resolution. ``complete``: every key should resolve and an orphan is
#: a defect. ``unmeasured``: native keys are declared but have no measured baseline. ``scope``: the parent holds a narrower selection than the child
#: references. ``design``: the columns deliberately hold values the parent does
#: not key. ``empty``: the child publishes no key yet.
KINDS = ("complete", "scope", "design", "empty", "unmeasured")

#: A join reports up to this many orphans beyond those its floor admits, or
#: this share of its keys if larger, as LAG instead of failing (see
#: ``Join.lag_allowance``).
LAG_MIN = 3
LAG_SHARE = 0.0001

#: Deterministic 2-letter US postal state/territory code -> 2-digit Census FIPS state code.
POSTAL_TO_FIPS: tuple[tuple[str, str], ...] = (
    ("AL", "01"), ("AK", "02"), ("AZ", "04"), ("AR", "05"), ("CA", "06"), ("CO", "08"), ("CT", "09"),
    ("DE", "10"), ("DC", "11"), ("FL", "12"), ("GA", "13"), ("HI", "15"), ("ID", "16"), ("IL", "17"),
    ("IN", "18"), ("IA", "19"), ("KS", "20"), ("KY", "21"), ("LA", "22"), ("ME", "23"), ("MD", "24"),
    ("MA", "25"), ("MI", "26"), ("MN", "27"), ("MS", "28"), ("MO", "29"), ("MT", "30"), ("NE", "31"),
    ("NV", "32"), ("NH", "33"), ("NJ", "34"), ("NM", "35"), ("NY", "36"), ("NC", "37"), ("ND", "38"),
    ("OH", "39"), ("OK", "40"), ("OR", "41"), ("PA", "42"), ("RI", "44"), ("SC", "45"), ("SD", "46"),
    ("TN", "47"), ("TX", "48"), ("UT", "49"), ("VT", "50"), ("VA", "51"), ("WA", "53"), ("WV", "54"),
    ("WI", "55"), ("WY", "56"), ("AS", "60"), ("GU", "66"), ("MP", "69"), ("PR", "72"), ("VI", "78"),
)
_WS = "E' \\t\\r\\n'"
_POSTAL_FIPS_CASE = (
    f"CASE UPPER(LEFT(TRIM(CAST({{col}} AS VARCHAR), {_WS}), 2)) "
    + " ".join(f"WHEN '{postal}' THEN '{fips}'" for postal, fips in POSTAL_TO_FIPS)
    + " END"
)

#: Allowlisted, deterministic SQL key-normalization transforms used when raw tables
#: preserve literal publisher formats that differ across families (never mutating raw columns).
KEY_TRANSFORMS: dict[str, str] = {
    "identity": "{col}",
    "cast_varchar": "CAST({col} AS VARCHAR)",
    "nonempty": f"NULLIF(TRIM(CAST({{col}} AS VARCHAR), {_WS}), '')",
    "upper": f"NULLIF(UPPER(TRIM(CAST({{col}} AS VARCHAR), {_WS})), '')",
    "hyphenless_ein": f"NULLIF(TRIM(REPLACE(CAST({{col}} AS VARCHAR), '-', ''), {_WS}), '')",
    "zip5": f"NULLIF(LEFT(TRIM(CAST({{col}} AS VARCHAR), {_WS}), 5), '')",
    "geoid_district2": (
        f"CASE WHEN length(TRIM(CAST({{col}} AS VARCHAR), {_WS})) = 4 "
        f"THEN RIGHT(TRIM(CAST({{col}} AS VARCHAR), {_WS}), 2) "
        f"ELSE NULLIF(TRIM(CAST({{col}} AS VARCHAR), {_WS}), '') END"
    ),
    "district_unpadded": (
        f"CASE WHEN NULLIF(TRIM(CAST({{col}} AS VARCHAR), {_WS}), '') IS NULL THEN NULL "
        f"WHEN LTRIM(TRIM(CAST({{col}} AS VARCHAR), {_WS}), '0') = '' THEN '0' "
        f"ELSE LTRIM(TRIM(CAST({{col}} AS VARCHAR), {_WS}), '0') END"
    ),
    "geoid_district_unpadded": (
        f"CASE WHEN length(TRIM(CAST({{col}} AS VARCHAR), {_WS})) < 2 THEN NULL "
        f"WHEN length(TRIM(CAST({{col}} AS VARCHAR), {_WS})) = 4 THEN "
        f"CASE WHEN LTRIM(RIGHT(TRIM(CAST({{col}} AS VARCHAR), {_WS}), 2), '0') = '' THEN '0' "
        f"ELSE LTRIM(RIGHT(TRIM(CAST({{col}} AS VARCHAR), {_WS}), 2), '0') END "
        f"WHEN LTRIM(TRIM(CAST({{col}} AS VARCHAR), {_WS}), '0') = '' THEN '0' "
        f"ELSE LTRIM(TRIM(CAST({{col}} AS VARCHAR), {_WS}), '0') END"
    ),
    "postal_district_to_geoid": (
        f"CASE WHEN length(TRIM(CAST({{col}} AS VARCHAR), {_WS})) = 4 AND ({_POSTAL_FIPS_CASE}) IS NOT NULL "
        f"THEN ({_POSTAL_FIPS_CASE}) || RIGHT(TRIM(CAST({{col}} AS VARCHAR), {_WS}), 2) END"
    ),
    "strip_prefix_colon": (
        f"CASE WHEN strpos(TRIM(CAST({{col}} AS VARCHAR), {_WS}), ':') > 0 "
        f"THEN NULLIF(TRIM(substr(TRIM(CAST({{col}} AS VARCHAR), {_WS}), "
        f"strpos(TRIM(CAST({{col}} AS VARCHAR), {_WS}), ':') + 1), {_WS}), '') "
        f"ELSE NULLIF(TRIM(CAST({{col}} AS VARCHAR), {_WS}), '') END"
    ),
    "lda_lobbyist_id": (
        f"CASE WHEN STARTS_WITH(TRIM(CAST({{col}} AS VARCHAR), {_WS}), 'lda_lobbyist:') "
        f"THEN NULLIF(TRIM(substr(TRIM(CAST({{col}} AS VARCHAR), {_WS}), 14), {_WS}), '') "
        "ELSE NULL END"
    ),
    "tin_agency3": f"NULLIF(TRIM(split_part(TRIM(CAST({{col}} AS VARCHAR), {_WS}), '-', 1), {_WS}), '')",
    "fr_doc_num_unpadded": (
        # Matches spicy_docs_citations.unpadded_federal_register_document_number (stdlib-only copy of DASH_SPELLINGS
        # plus NBSP chr(160), _FR_COLUMN_LETTER_FORMS, and unpadded-tail width bounds).
        "CASE WHEN NULLIF(TRIM(CAST({col} AS VARCHAR), " + _WS + " || chr(160)), '') IS NULL THEN NULL "
        "WHEN regexp_matches("
        "regexp_replace(regexp_replace(UPPER(translate(TRIM(CAST({col} AS VARCHAR), " + _WS + " || chr(160)), "
        "'\u2010\u2011\u2012\u2013\u2014\u2015\u2212' || chr(150) || chr(151) || chr(160), '--------- ')), "
        "'[[:space:]-]+', '-', 'g'), '^([A-Z])-([0-9])', '\\1\\2'), '-[0-9]+$') "
        "AND regexp_matches("
        "regexp_replace("
        "regexp_replace(regexp_replace(UPPER(translate(TRIM(CAST({col} AS VARCHAR), " + _WS + " || chr(160)), "
        "'\u2010\u2011\u2012\u2013\u2014\u2015\u2212' || chr(150) || chr(151) || chr(160), '--------- ')), "
        "'[[:space:]-]+', '-', 'g'), '^([A-Z])-([0-9])', '\\1\\2'), '-([0-9]+)$', '-') "
        "|| COALESCE(NULLIF(LTRIM(regexp_extract("
        "regexp_replace(regexp_replace(UPPER(translate(TRIM(CAST({col} AS VARCHAR), " + _WS + " || chr(160)), "
        "'\u2010\u2011\u2012\u2013\u2014\u2015\u2212' || chr(150) || chr(151) || chr(160), '--------- ')), "
        "'[[:space:]-]+', '-', 'g'), '^([A-Z])-([0-9])', '\\1\\2'), '-([0-9]+)$', 1), '0'), ''), '0'), "
        "'^(?:[0-9]{{4}}-[0-9]{{1,5}}|[0-9]{{2}}-[0-9]{{1,6}}|[A-Z][0-9]-[0-9]{{1,5}}"
        "|[A-Z][0-9]{{2}}-[0-9]{{1,6}}|[A-Z][0-9]-[0-9]{{4}}-[0-9]{{1,5}})$') "
        "THEN regexp_replace("
        "regexp_replace(regexp_replace(UPPER(translate(TRIM(CAST({col} AS VARCHAR), " + _WS + " || chr(160)), "
        "'\u2010\u2011\u2012\u2013\u2014\u2015\u2212' || chr(150) || chr(151) || chr(160), '--------- ')), "
        "'[[:space:]-]+', '-', 'g'), '^([A-Z])-([0-9])', '\\1\\2'), '-([0-9]+)$', '-') "
        "|| COALESCE(NULLIF(LTRIM(regexp_extract("
        "regexp_replace(regexp_replace(UPPER(translate(TRIM(CAST({col} AS VARCHAR), " + _WS + " || chr(160)), "
        "'\u2010\u2011\u2012\u2013\u2014\u2015\u2212' || chr(150) || chr(151) || chr(160), '--------- ')), "
        "'[[:space:]-]+', '-', 'g'), '^([A-Z])-([0-9])', '\\1\\2'), '-([0-9]+)$', 1), '0'), ''), '0') "
        "ELSE NULLIF("
        "regexp_replace(regexp_replace(UPPER(translate(TRIM(CAST({col} AS VARCHAR), " + _WS + " || chr(160)), "
        "'\u2010\u2011\u2012\u2013\u2014\u2015\u2212' || chr(150) || chr(151) || chr(160), '--------- ')), "
        "'[[:space:]-]+', '-', 'g'), '^([A-Z])-([0-9])', '\\1\\2'), '') END"
    ),
}


def key_expression(quoted_column: str, transform: str | None) -> str:
    """Render an allowlisted DuckDB SQL expression for ``quoted_column``.

    ``quoted_column`` must be a caller-quoted SQL column reference or trusted SQL
    expression (never untrusted user input). Statement delimiters and SQL comments
    are rejected defensively.
    """
    if (not isinstance(quoted_column, str) or not quoted_column.strip()
            or ";" in quoted_column or "--" in quoted_column or "/*" in quoted_column):
        raise ValueError(f"Invalid SQL column expression: {quoted_column!r}")
    if not transform or transform == "identity":
        return quoted_column
    template = KEY_TRANSFORMS.get(transform)
    if template is None:
        raise ValueError(f"Unknown key normalization transform: {transform!r}")
    return template.format(col=quoted_column)


@dataclass(frozen=True)
class Join:
    child: str
    child_columns: tuple[str, ...]
    parent: str
    parent_columns: tuple[str, ...]
    baseline_keys: int
    baseline_missing: int
    kind: str = "complete"
    reason: str = ""
    #: A table read in the child's place when it carries the same distinct keys
    #: more cheaply (the comments index for the 26M-row comments table).
    measured_via: str | None = None
    expected_cardinality: str = "unspecified"
    measurement: dict | None = None
    child_filter: tuple[tuple[str, str], ...] = ()
    child_transforms: tuple[str, ...] = ()
    parent_transforms: tuple[str, ...] = ()
    #: The child column states the newest of something (the latest law a compilation is current through), so its old
    #: keys leave as it moves on and neither its rate nor its matched count holds still. Read by the live check only.
    rolling: bool = False

    @property
    def name(self) -> str:
        return f"{self.child}.{'+'.join(self.child_columns)} -> {self.parent}.{'+'.join(self.parent_columns)}"

    @property
    def has_normalization(self) -> bool:
        return any(t != "identity" for t in (*self.child_transforms, *self.parent_transforms))

    @property
    def baseline_pct(self) -> float | None:
        if not self.baseline_keys:
            return None
        return 100 * (self.baseline_keys - self.baseline_missing) / self.baseline_keys

    @property
    def floor_pct(self) -> float | None:
        """The baseline truncated to four decimals; ``None`` when the child had no keys to resolve."""
        pct = self.baseline_pct
        return None if pct is None else math.floor(pct * 10_000) / 10_000

    def admitted_missing(self, keys: int) -> int:
        """The most orphans ``keys`` distinct keys can hold and still meet the floor."""
        floor = self.floor_pct
        return 0 if floor is None else keys - math.ceil(keys * floor / 100)

    def has_only_grown(self, keys: int, missing: int) -> bool:
        """Whether a partial join still matches as many keys as its baseline did, however many new ones it cannot.

        New keys miss far more often than old ones: a new law is not in Table III yet, nor a new RIN in the last
        Unified Agenda. The rate of a scope or design join therefore sinks as its child grows with nothing wrong,
        while a key that stops resolving, or leaves the child, takes the matched count down with it.
        """
        return self.kind in ("scope", "design") and keys - missing >= self.baseline_keys - self.baseline_missing > 0

    def lag_allowance(self, keys: int) -> int:
        """Orphans a join tolerates as lag, beyond those its floor admits, before it fails.

        A growing child can name a key its parent publishes a run later (a
        report citing a bill BILLSTATUS has not served yet, a document naming a
        docket before the gap fill reaches it, a new PACER docket whose opinion
        comes later), and failing on each such orphan trains people to ignore
        the check. The allowance sits on top of ``admitted_missing`` rather than
        the baseline count, so a scope or design join, whose missing count grows
        with the child by definition, gets the same few orphans of lag.
        """
        return max(LAG_MIN, math.ceil(keys * LAG_SHARE))


def _join(child: str, child_columns: str | tuple[str, ...], parent: str, parent_columns: str | tuple[str, ...],
          keys: int, missing: int, kind: str = "complete", reason: str = "", measured_via: str | None = None,
          expected_cardinality: str = "unspecified", measurement: dict | None = None,
          child_filter: tuple[tuple[str, str], ...] = (),
          child_transforms: str | tuple[str, ...] = (),
          parent_transforms: str | tuple[str, ...] = (), rolling: bool = False) -> Join:
    as_tuple = lambda columns: (columns,) if isinstance(columns, str) else columns  # noqa: E731
    return Join(child, as_tuple(child_columns), parent, as_tuple(parent_columns), keys, missing, kind, reason,
                measured_via, expected_cardinality, measurement, child_filter,
                as_tuple(child_transforms), as_tuple(parent_transforms), rolling)


#: Why the model-written bill tables publish no rows: an owner decision, not a missing key. The financial pairing has
#: its own reason below. Neither names a deployment setting: a join reason is public metadata.
_MODEL_OUTPUT = ("Kept empty by owner decision 34 (fork-delivery-decisions-2026-09-22): the model output that would fill "
                 "it is not produced; publishes no rows")
_DERIVED_SUMMARY = "Filled from the bill family's own tables on its next run; published empty until then."
_AMOUNT_PAIRING = "Disabled by design in spicy-docs (pair_amounts=False), owner decision 34; publishes no rows"
_BILL = "congress_bills"
#: Where the rulemaking dataset's joins were measured, twice independently (the pointer's snapshot, not a table pin).
_RULEMAKING = ("Measured 2026-09-27 on snapshot_f31a4045…; receipts rulemaking-exposure-2026-09-27/proposed-joins.json "
               "and join-map-2026-09-26/rulemaking-exposure-independent.json, -2.json.")


#: Where the round-6 FEC joins were measured: check_table_joins.measure over the full columns, 2026-10-03.
_FEC_R6 = ("Measured 2026-10-03 through check_table_joins on fec-query 81453ac6…, fec-observations 9c289dfe…, "
           "fec-committees ce80d98e… and fec-candidate-history d9e9c233…; receipt "
           "mcp-chaos-2026-10-02/round6/impl-B/joins-measured-2026-10-03.json.")
#: Distinct collection_id values per FEC typed table on that date (_FEC_R6), each naming exactly one fec_collections
#: row; fec_filing_definitions is the one typed table without the column. The joins carry no reason: a complete join
#: needs none, and fec_collections receives every one of them, so a reason each would repeat in its describe_table.
_FEC_COLLECTION_KEYS = {
    "fec_account_transfers": 20, "fec_agency_mapping_dispositions": 124, "fec_agency_report_documents": 98,
    "fec_agency_report_text": 60, "fec_agency_reports": 124, "fec_allocated_disbursements": 32,
    "fec_allocation_bases": 15, "fec_api_response_controls": 280, "fec_audit_findings": 2,
    "fec_bundled_contributions": 9, "fec_candidate_api_observations": 1, "fec_collection_selection": 19,
    "fec_committee_master_observations": 26, "fec_committee_observations": 277, "fec_communication_costs": 9,
    "fec_contribution_aggregates": 3, "fec_coordinated_party_expenditures": 4, "fec_debts": 174,
    "fec_disbursements": 657, "fec_electioneering_communications": 9, "fec_filing_definition_evidence": 14,
    "fec_filing_header_associations": 1_357, "fec_filing_links": 23, "fec_filing_report_observations": 1_357,
    "fec_filing_text_observations": 223, "fec_filings": 26, "fec_historical_ie_statistics": 4,
    "fec_inaugural_donations": 23, "fec_independent_expenditures": 54, "fec_intercommittee_transactions": 2,
    "fec_legal_documents": 25, "fec_legal_events": 25, "fec_legal_matters": 25, "fec_legal_parties": 25,
    "fec_loan_guarantors": 19, "fec_loan_terms": 9, "fec_loans": 127, "fec_lobbyist_registrations": 1,
    "fec_oversight_recommendations": 6, "fec_postgres_committee_history_observations": 1, "fec_quality_notices": 1,
    "fec_receipts": 824, "fec_record_evidence": 712, "fec_registration_statements": 4, "fec_report_metrics": 107,
    "fec_reported_financial_summaries": 14, "fec_research_meeting_observations": 1,
    # fec_record_evidence: 712 once rows targeting retired or rebuilt tables are dropped (live 784b23da: 1,181).
    # Rebuilt from their originals (ss-j4vz B7-B9): one collection per original, the first capture part, measured
    # 2026-10-31 on fec_original_tables.rebuild over the committed selection (live held 9 and 30).
    "fec_reference_filing_feed_items": 1, "fec_reference_source_pages": 14,
}
#: Why a summary's literal ids are a scope join: the file's ids are copied, never looked up (entity_reference_status).
_LITERAL_IDS = "The ids are copied as each summary file states them and are never looked up when a row is mapped. "


def _unlisted_rins(x_pattern: int, well_formed: int, placeholder: int, detail: str = "") -> str:
    """A RIN join's scope reason: the three kinds of RIN no Unified Agenda edition lists (receipt rin_orphans.json).

    Historical 2026-09-27 baseline note: ``dockets.rin`` now normalizes placeholder ``0000-AA00`` to NULL (ss-eyhu),
    but the 2026-09-27 rulemaking snapshot recorded here still carried it; re-baselining waits for post-repair
    ``materialize-rulemaking`` publication so ``changed-joins`` stays pinned to live snapshots.
    """
    return (f"unified_agenda holds every readable edition, Fall 1995 to the newest (202510). Of the RINs no edition "
            f"lists, {x_pattern:,} are X-pattern codes (NOAA's 0648-X in-season series and other agencies', never on "
            f"the agenda; decision 61), {well_formed:,} are well formed but unlisted{detail}, and {placeholder} is the "
            f"placeholder 0000-AA00. {_RULEMAKING}")


JOINS: tuple[Join, ...] = (
    _join("irs990_officers", ("filing_id", "ein"), "irs990_filings", ("filing_id", "ein"), 0, 0,
          "unmeasured", "Source-native selected filing membership; the local cohort was checked separately.",
          expected_cardinality="one"),
    _join("irs990_grants", ("filing_id", "ein"), "irs990_filings", ("filing_id", "ein"), 0, 0,
          "unmeasured", "Schedule I recipient entries belong to their source filing, not an inferred organization match.",
          expected_cardinality="one"),
    _join("irs990_schedule_c", ("filing_id", "ein"), "irs990_filings", ("filing_id", "ein"), 0, 0,
          "unmeasured", "Each Schedule C item belongs to its source filing. No recipient identity is inferred.",
          expected_cardinality="one"),
    _join("irs990_schedule_f", ("filing_id", "ein"), "irs990_filings", ("filing_id", "ein"), 0, 0,
          "unmeasured", "Each Schedule F item belongs to its source filing. No recipient identity is inferred.",
          expected_cardinality="one"),
    _join("irs990_schedule_j", ("filing_id", "ein"), "irs990_filings", ("filing_id", "ein"), 0, 0,
          "unmeasured", "Each Schedule J item belongs to its source filing. No recipient identity is inferred.",
          expected_cardinality="one"),
    _join("irs990_pf_grants", ("filing_id", "ein"), "irs990_filings", ("filing_id", "ein"), 0, 0,
          "unmeasured", "Each Form 990-PF grant item belongs to its source filing. Personal recipient fields are withheld.",
          expected_cardinality="one"),
    _join("irs990_schedule_r", ("filing_id", "ein"), "irs990_filings", ("filing_id", "ein"), 0, 0,
          "unmeasured", "Each Schedule R item belongs to its source filing. Related entities require corroborated EIN hygiene.",
          expected_cardinality="one"),
    # Wave 3 CMS ownership, SEC Form ADV, OpenStates, and EPA TRI joins (unmeasured until live generation build).
    _join("cms_provider_owners", ("provider_type", "enrollment_id"),
          "cms_provider_enrollments", ("provider_type", "enrollment_id"), 0, 0, "unmeasured",
          "Links PECOS ownership disclosures to enrolled healthcare facility metadata by composite (provider_type, enrollment_id); filter dataset_kind = 'owner' because historical 'chow_owner' rows overlap active enrollments and reference expired enrollments absent from the current snapshot.",
          expected_cardinality="one"),
    _join("cms_provider_enrollments", "npi", "cms_medicare_provider", "npi", 0, 0, "unmeasured",
          "Crosswalk from PECOS facility enrollments to Part B cms_medicare_provider (filter downstream to entity_type = 'O'; Part A-only facilities stay unjoined and multi-PAC NPIs require disambiguation). Facilities rarely bill Part B under their own NPI, so almost none match.",
          expected_cardinality="one", child_transforms="nonempty", parent_transforms="nonempty"),
    _join("cms_provider_chows", "buyer_pac_id", "cms_provider_enrollments", "pac_id", 0, 0, "unmeasured",
          "Links CHOW buyers to PECOS enrolled operators by 10-digit PAC ID (never join operators on facility CCN alone).",
          expected_cardinality="many"),
    _join("sec_adv_schedule_a", "crd_number", "sec_adv_firms", "crd_number", 0, 0, "unmeasured",
          "Direct owner disclosures belong to the filing adviser CRD number. A firm filing as both RIA and ERA has a "
          "sec_adv_firms row for each, so a join on crd_number alone repeats its owners.",
          expected_cardinality="many"),
    _join("sec_adv_schedule_b", "crd_number", "sec_adv_firms", "crd_number", 0, 0, "unmeasured",
          "Indirect owner disclosures belong to the filing adviser CRD number. A firm filing as both RIA and ERA has a "
          "sec_adv_firms row for each, so a join on crd_number alone repeats its owners.",
          expected_cardinality="many"),
    _join("openstates_roles", "ocd_person_id", "openstates_people", "ocd_person_id", 0, 0, "unmeasured",
          "OpenStates legislative and committee roles reference canonical ocd-person records from the same pinned snapshot.",
          expected_cardinality="one"),
    _join("openstates_roles", "ocd_organization_id", "openstates_organizations", "ocd_organization_id", 0, 0, "unmeasured",
          "OpenStates legislative chamber and committee roles reference canonical ocd-organization records when populated.",
          expected_cardinality="one"),
    _join("epa_tri_releases", ("reporting_year", "tri_facility_id"),
          "epa_tri_facilities", ("reporting_year", "tri_facility_id"), 0, 0, "unmeasured",
          "EPA TRI chemical release rows belong 1:1 to their (reporting_year, tri_facility_id) facility-year parent row.",
          expected_cardinality="one"),
    # Wave 4 state business charters corporate-manager joins (unmeasured until live generation build).
    _join("state_corporate_managers", "charter_id", "state_business_charters", "state_charter_id", 0, 0, "unmeasured",
          "Corporate manager rows reference the managed entity's composite state_charter_id from the same state-charters snapshot.",
          expected_cardinality="one"),
    _join("state_corporate_managers", "manager_charter_id_optional", "state_business_charters", "state_charter_id", 0, 0, "unmeasured",
          "When a state registry supplies an explicit corporate manager charter ID within covered states, it references state_business_charters.state_charter_id.",
          expected_cardinality="one"),
    # The bill family and the tables that name its bills.
    _join("bill_actions", "bill_id", _BILL, "bill_id", 38_559, 0),
    _join("bill_cosponsors", "bill_id", _BILL, "bill_id", 0, 0, "unmeasured",
          "Source-listed bill identity for the cosponsorship occurrence.", expected_cardinality="one"),
    _join("bill_cosponsors", "bioguide_id", "members", "bioguide_id", 0, 0, "unmeasured",
          "Source-listed member identifier for the cosponsorship occurrence.", expected_cardinality="one"),
    _join("amendment_cosponsors", "bioguide_id", "members", "bioguide_id", 0, 0, "unmeasured",
          "Source-listed member identifier for the cosponsorship entry.", expected_cardinality="one"),
    _join("amendment_cosponsors", "amendment_id", "amendments", "amendment_id", 0, 0, "unmeasured",
          "The amendment the entry is listed under. amendments keeps every version of an amendment, so select one "
          "before joining, and its Congresses may be fewer than this table's.",
          expected_cardinality="many"),
    _join("bill_committee_actions", "bill_id", _BILL, "bill_id", 2_956, 1,
          reason="1 (118-hr-14106) is the publisher's misprint. The 16 of 2026-09-26 are resolved: the "
                 "status-only bill-family backfill of the 108th-117th filled the list walk's 1,299-bill gap, the "
                 "print re-keys moved Senate reports to their covered Congress and subheaded bills to theirs. "
                 "Receipts join-gaps-2026-09-26/d/, congress-bills-backfill-2026-09-26/."),
    _join("bill_committees", "bill_id", _BILL, "bill_id", 37_473, 0),
    _join("bill_committee_activities", "bill_id", _BILL, "bill_id", 0, 0, "unmeasured",
          "Filled as each Congress's BILLSTATUS is re-read.", expected_cardinality="one"),
    _join("bill_committee_activities", ("bill_id", "system_code"), "bill_committees", ("bill_id", "system_code"),
          0, 0, "unmeasured", "Read from the same committee walk as bill_committees.", expected_cardinality="one"),
    _join("bill_publisher_summaries", "bill_id", _BILL, "bill_id", 17_839, 0),
    _join("bill_sections", "bill_id", _BILL, "bill_id", 1_849, 0),
    _join("bill_subjects", "bill_id", _BILL, "bill_id", 149_261, 0),
    _join("bill_summaries", "bill_id", _BILL, "bill_id", 0, 0, "unmeasured", _DERIVED_SUMMARY),
    _join("bill_versions", "bill_id", _BILL, "bill_id", 38_230, 0),
    _join("bill_vote_references", "bill_id", _BILL, "bill_id", 7_513, 0),
    _join("cbo_cost_estimates", "bill_id", _BILL, "bill_id", 2_488, 0),
    _join("cbo_estimate_cards", "publication_id", "cbo_feed_items", "publication_id", 0, 0, "unmeasured",
          "Each archived card comes from a CBO feed publication.",
          expected_cardinality="one"),
    _join("cbo_estimate_cards", "publication_id", "cbo_cost_estimates", "publication_id", 777, 1, "scope",
          "Join publication_id to cbo_cost_estimates for source-stated bill links (multiple rows per publication "
          "when a publication names several bills, or none when no bill link resolves). Feed item 62413 names "
          "Senate committee reconciliation legislation and has an empty bill_number.",
          expected_cardinality="many"),
    _join("committee_reports", "bill_id", _BILL, "bill_id", 137, 0),
    _join("diff_summaries", "bill_id", _BILL, "bill_id", 0, 0, "unmeasured", _DERIVED_SUMMARY),
    _join("financial_changes", "bill_id", _BILL, "bill_id", 0, 0, "empty", _AMOUNT_PAIRING),
    _join("hearing_bill_links", "bill_id", _BILL, "bill_id", 85, 0),
    _join("hearing_transcripts", "bill_id", _BILL, "bill_id", 0, 0, "design",
          "Always NULL: a hearing covers a list of bills, which hearing_bill_links hosts one row per bill."),
    _join("laws", "bill_id", _BILL, "bill_id", 113, 0),
    _join("press_releases", "bill_id", _BILL, "bill_id", 3, 0),
    _join("public_activity_events", "bill_id", _BILL, "bill_id", 38_564, 0),
    _join("roll_call_votes", "bill_id", _BILL, "bill_id", 7_515, 0),
    _join("section_classifications", "bill_id", _BILL, "bill_id", 0, 0, "empty", _MODEL_OUTPUT),
    _join("section_diff_items", "bill_id", _BILL, "bill_id", 223, 0),
    _join("section_diffs", "bill_id", _BILL, "bill_id", 223, 0),
    _join("bill_sections", ("bill_id", "version_code", "source"), "bill_versions", ("bill_id", "version_code", "source"), 2_397, 0),
    _join("section_diffs", ("bill_id", "from_version_code", "from_source"), "bill_versions", ("bill_id", "version_code", "source"), 548, 0),
    _join("section_diffs", ("bill_id", "to_version_code", "to_source"), "bill_versions", ("bill_id", "version_code", "source"), 548, 0),
    # People, votes and committees.
    _join("amendments", "sponsor_bioguide_id", "members", "bioguide_id", 187, 0),
    _join("congress_bills", "sponsor_bioguide_id", "members", "bioguide_id", 636, 0),
    _join("member_terms", "bioguide_id", "members", "bioguide_id", 12_770, 0),
    _join("member_party_affiliations", ("bioguide_id", "term_index"), "member_terms", ("bioguide_id", "term_index"),
          0, 0, "unmeasured", "Source-listed party interval for a historical member term.", expected_cardinality="one"),
    _join("member_votes", "bioguide_id", "members", "bioguide_id", 1_261, 1, "complete",
          "L000555 is Luke Letlow, elected in 2020, who died on 2020-12-29 before taking the seat. The Clerk's "
          "117-house-1-1 roll lists him Not Voting; Congress.gov lists only members who served. Measured after the "
          "108th-119th votes chain; receipt join-map-2026-09-26/vote-joins-after-votes-chain.json."),
    _join("committee_assignments", "bioguide_id", "members", "bioguide_id", 532, 0),
    _join("member_votes", "vote_id", "roll_call_votes", "vote_id", 23_358, 0),
    _join("committee_assignments", "system_code", "committees", "system_code", 163, 5, "design",
          "Seats on a body with no Congress.gov code join nothing and are never matched by name: jsik00, the 2024 "
          "inaugural committee, and hsba00-tf-terrorism-financing, a House task force of the 114th Congress. The "
          "2026-09-26 baseline predates the task force's rows and counts the Clerk's joint committees EC00, IT00, "
          "JL00 and JP00, which now have their Congress.gov codes. Receipt join-gaps-2026-09-26/e/."),
    _join("bill_committees", "system_code", "committees", "system_code", 255, 0,
          reason="Complete once committees lists every Congress: the 108th-117th backfill named 78 codes on no 119th "
                 "list. Measured on a local committee-rosters run over the live children (receipt "
                 "committee-fixes-2026-09-26/3-rosters-118/runs.json); the published table misses them until it runs."),
    _join("committee_meetings", "committee_system_code", "committees", "system_code", 217, 0,
          reason="Complete once committees lists every Congress: meetings keep the previous Congress, whose House "
                 "bodies hlfd00, hlvc00 and htzt00 are on no 119th list. Same local run and receipt."),
    _join("hearing_bill_links", "committee_system_code", "committees", "system_code", 4, 0),
    _join("hearing_bill_links", ("package_id", "last_modified"), "hearing_transcripts", ("package_id", "last_modified"), 0, 0, "unmeasured",
          "A link names its exact dated hearing revision; the rule digest and held date are not revision dates.",
          expected_cardinality="one"),
    _join("hearing_transcripts", ("congress", "chamber", "event_id"), "committee_meetings", ("congress", "chamber", "event_id"), 16, 0,
          reason="Complete since committee_meetings keeps the previous Congress: the 7 orphans of the first "
                 "baseline were 118th-Congress meetings it had not listed (join-gaps-2026-09-26/f/). Receipt "
                 "join-map-2026-09-26/live-check-after-fixes.json."),
    _join("hearing_transcripts", ("congress", "chamber", "mods_event_id"), "committee_meetings",
          ("congress", "chamber", "event_id"), 43, 1,
          reason="The meeting GovInfo's MODS names (spicy-docs 0.54.0), filled as each held hearing is read again. Baseline "
          "from the reader over the 185 retained MODS (round 5, implementer E, 2026-10-03): 42 of 43 keys name a held "
          "meeting; CHRG-119hhrg60746's 417109 names none. Where Congress.gov's event_id also names one they agree "
          "21 of 21."),
    _join("report_sections", ("package_id", "part_id", "last_modified"), "committee_reports", ("package_id", "part_id", "last_modified"), 0, 0, "unmeasured",
          "A section belongs to exactly one report part at its publisher revision.", expected_cardinality="one"),
    _join("committee_report_cbo_letters", ("package_id", "part_id", "last_modified"), "committee_reports", ("package_id", "part_id", "last_modified"),
          0, 0, "unmeasured", "Extracted CBO letter belongs to the exact publisher revision of the report part.",
          expected_cardinality="one"),
    _join("law_sections", "law_id", "laws", "law_id", 0, 0, "empty",
          "Sections from the law's own XML; public population not yet baselined."),
    _join("law_code_sections", "law_id", "laws", "law_id", 70, 0),
    # The contract's own sentence: both OLRC tables key the bare section, so they meet on title, key and place.
    _join("law_code_sections", ("law_number", "usc_title", "usc_section_key", "usc_place"),
          "table3_records", ("act_key", "usc_title", "usc_section_key", "usc_place"), 2_835, 614, "scope",
          "Table III lags enactment (release point 119-73 on 2026-10-03): 517 of the 557 lines are of laws it does not "
          "hold yet. The other 40 are lines of held acts the two tables state differently (119-65: 20, 119-60: 18). "
          "Without usc_place 569 note or preceding lines met a record of another place; with it, 9. Measured on the "
          "published rows of 2026-10-03, both keys and places derived as the laws build now derives them (receipt "
          "round6/impl-W/m7/measure.out). On 2026-11-28 the 40 held-act differences are unchanged; "
          "562 keys are from acts Table III does not yet hold. On 2026-12-01, 12 newly enacted 119th Congress keys "
          "(including Public Laws 119-74, 119-75, 119-100, 119-101, 119-103, and 119-111) account for the 12 "
          "additional missing keys (0 missing outside Congress 119).", expected_cardinality="many"),
    # Regulations.gov and the Federal Register.
    _join("documents", "docket_id", "dockets", "docket_id", 278_651, 114,
          reason="The mirror lacks these dockets' records, and fill-docket-gaps asked the Regulations.gov API for "
                 "each (docket_gap_outcomes.parquet, re-asked after 30 days): 47 answer 404, which the publisher "
                 "does not publish, and 67 answer 400 Invalid ID, legacy -RULEMAKING/-NONRULEMAKING ids whose "
                 "unsuffixed forms it does not serve either. It served 23 more, merged 2026-09-26. Receipt "
                 "join-map-2026-09-26/dockets-after-gap-fill.json."),
    _join("comments", "docket_id", "dockets", "docket_id", 60_221, 28, measured_via="comments_index",
          reason="Asked of the Regulations.gov API by fill-docket-gaps like documents' orphans: 6 answer 404 and 22 "
                 "answer 400 Invalid ID (legacy -RULEMAKING/-NONRULEMAKING ids)."),
    _join("fr_docket_links", "docket_id", "dockets", "docket_id", 612_342, 592_102, "design",
          "Printed rows carry raw publisher docket labels (many are agency docket numbers); the normalized bridge is "
          "rule_targets.docket_id -> dockets. A row whose link_source is regulations_dot_gov_info carries the "
          "Register's own regulations.gov docket id (from 2026-10-03), which names a regulations.gov docket; the "
          "baseline predates those rows."),
    _join("rule_targets", "docket_id", "dockets", "docket_id", 143_012, 83,
          reason="Normalized FR-to-Regulations.gov bridge from the materialized rulemaking snapshot. Each orphan "
                 "is one fill-docket-gaps asked for: 16 answer 404 and 67 answer 400 Invalid ID."),
    _join("fr_docket_links", ("document_number", "publication_date"),
          "federal_register", ("document_number", "publication_date"), 603_935, 0,
          reason="Measured 2026-09-27 on the live fork. A document number can occur on distinct publication dates; "
                 "both fields identify the referenced record. Receipt 01-fr-composite-baseline.json."),
    _join("state_program_approvals", ("document_number", "publication_date"),
          "federal_register", ("document_number", "publication_date"), 0, 0, "unmeasured",
          "Each candidate comes from a dated Register record. A number alone can recur across dates.",
          expected_cardinality="one",
          child_transforms=("identity", "cast_varchar"), parent_transforms=("identity", "cast_varchar")),
    _join("state_program_approvals", ("document_number", "publication_date"),
          "federal_register_documents", ("document_number", "publication_date"), 0, 0, "unmeasured",
          "Use the typed Register record for readers that require DATE on both sides of a relationship.",
          expected_cardinality="one"),
    _join("state_program_approvals", ("document_number", "publication_date", "cfr_position", "cfr_title", "cfr_part"),
          "federal_register_cfr_references", ("document_number", "publication_date", "position", "title", "part"),
          0, 0, "unmeasured", "Match the exact selected reference in publisher order on the same dated record.",
          expected_cardinality="one"),
    _join("federal_register_agencies", ("document_number", "publication_date"),
          "federal_register_documents", ("document_number", "publication_date"), 0, 0, "unmeasured",
          reason="Each typed agency child row belongs to exactly one dated Federal Register document in the same "
                 "federal-register-typed generation.",
          expected_cardinality="one"),
    _join("federal_register_cfr_references", ("document_number", "publication_date"),
          "federal_register_documents", ("document_number", "publication_date"), 0, 0, "unmeasured",
          reason="Each typed CFR-reference child row belongs to exactly one dated Federal Register document in the "
                 "same federal-register-typed generation.",
          expected_cardinality="one"),
    _join("federal_register_docket_candidates", ("document_number", "publication_date"),
          "federal_register_documents", ("document_number", "publication_date"), 0, 0, "unmeasured",
          reason="Each normalized docket-candidate row belongs to exactly one dated Federal Register document in the "
                 "same federal-register-typed generation.",
          expected_cardinality="one"),
    _join("documents", "fr_doc_num", "federal_register", "document_number", 454_231, 64_761, "design",
          "fr_doc_num is Regulations.gov's spelling, which zero-pads where the Register did not (every "
          "2010-2012 number: 2011-01234 is the Register's 2011-1234) and carries errata prefixes, en dashes "
          "and citations. Normalized via fr_doc_num_unpadded (matching spicy-docs' "
          "unpadded_federal_register_document_number key), 447,929 of the 454,231 values resolve (98.6%; "
          "raw baseline retained above until next live --record refresh); the rest are citations and "
          "placeholders ('91 FR 13845', 'none'), pre-1994 numbers the table does not reach and malformed "
          "values. Receipt join-map-2026-09-26/fr-link-classify.txt.",
          child_transforms="fr_doc_num_unpadded", parent_transforms="fr_doc_num_unpadded"),
    _join("dockets", "rin", "unified_agenda", "rin", 14_531, 1_018, "scope",
          "unified_agenda holds every readable edition, Fall 1995 to the newest (not Spring 1995 or Spring 2012, "
          "never published, nor the two 2004 editions SpicyDocs refuses). Of the 994 RINs no edition lists, 536 "
          "are NMFS's 0648-X series, which it assigns to in-season actions and never puts on the agenda, 115 name "
          "2026 dockets newer than the newest edition, and 9 are malformed. Receipt "
          "join-map-2026-09-26/unified-agenda-rin-after-backfill.json. On 2026-11-28 the newest edition is "
          "still 202510, behind the new 2026 docket cohort (14,531 keys, 1,018 unlisted).", expected_cardinality="many"),
    _join("federal_register", "rin", "unified_agenda", "rin", 35_859, 6_090, "scope",
          "unified_agenda holds every readable edition, Fall 1995 to the newest. Of the 6,090 RINs no edition "
          "lists, 2,211 are NMFS's 0648-X in-season series (every one), 1,409 first appear before Fall 1995, 179 "
          "first appear in 2026, after the newest edition, and 460 are malformed as printed (3206-XXXX, "
          "7100 AG80). Receipt join-map-2026-09-26/unified-agenda-rin-after-backfill.json."),
    # The materialized rulemaking dataset (rule_targets' docket join is above), read through its snapshot pointer.
    _join("agenda_item_proceedings", "proceeding_id", "proceedings", "proceeding_id", 80_688, 0, reason=_RULEMAKING),
    _join("agenda_item_proceedings", "agenda_item_id", "regulatory_agenda_items", "agenda_item_id", 35_451, 0,
          reason=_RULEMAKING),
    _join("rulemaking_lifecycles", "proceeding_id", "proceedings", "proceeding_id", 75_270, 0, reason=_RULEMAKING),
    _join("lifecycle_events", "proceeding_id", "rulemaking_lifecycles", "proceeding_id", 65_278, 0,
          reason=_RULEMAKING),
    *(_join("rulemaking_lifecycles", ("proceeding_id", f"{role}_document_id"), "lifecycle_events",
            ("proceeding_id", "document_id"), keys, 0,
            reason=f"The {role} anchor is one of its proceeding's events. {_RULEMAKING}")
      for role, keys in (("proposal", 36_697), ("final", 55_640), ("withdrawal", 721))),
    _join("lifecycle_events", "document_id", "documents", "document_id", 131_476, 105_768, "design",
          "Three id kinds, told apart by dated_by, each resolving 100% in its own table: regulations_gov a "
          "Regulations.gov document id (25,708 keys, all in documents), federal_register a dated Register record id "
          "number@YYYY-MM-DD (104,995, all in federal_register), unified_agenda an agenda item id (773, all in "
          "regulatory_agenda_items). source does not tell them apart: 72 events Regulations.gov typed are copies of "
          f"untyped Register rows and carry Register ids. {_RULEMAKING}"),
    _join("regulatory_agenda_items", ("rin", "latest_agenda_edition"), "unified_agenda", ("rin", "agenda_edition"),
          46_247, 0, reason=f"An item with no latest edition is one no edition lists. {_RULEMAKING}"),
    _join("rule_targets", "rin", "unified_agenda", "rin", 22_427, 2_328, "scope",
          _unlisted_rins(1_269, 1_058, 1) + " The 2026-11-28 check against the same agenda snapshot on both sides "
          "found 65 additional unlisted RINs first seen in 2026 and no removals from the child key set.",
          expected_cardinality="many"),
    _join("proceedings", "rin", "unified_agenda", "rin", 30_536, 3_833, "scope", _unlisted_rins(802, 3_030, 1)),
    _join("regulatory_agenda_items", "rin", "unified_agenda", "rin", 52_092, 5_845, "scope",
          _unlisted_rins(2_410, 3_434, 1, " (an item exists for every RIN any source states)")),
    # A rule target names a part. Resolve each (title, part) to one refspec:cfr-parts
    # record (1:1 for a distinct part key), never to every section of that part.
    # FEC.
    _join("org_committee_links", "committee_id", "fec_committees", "committee_id", 6_693, 0,
          reason="The committee's status is here, not copied into the links: filing_frequency T or A means "
          "terminated, and last_file_date is its latest filing. Measured 2026-10-03 on the rebuild of "
          "org-committee-links 8487b62e's inputs (fec-committees ce80d98e, fec-committee-history 4ed93047) after "
          "links to candidate committees and leadership PACs left: every committee resolves. Receipt "
          "mcp-chaos-2026-10-02/round6/impl-C2/m6/measure.out."),
    # The Regulations.gov attribute tables (decisions 65-67): every row is a record the thin tables also hold.
    # First measured on the published attribute families (document-attributes 30f9aa29, docket-attributes ba5aba75;
    # join check 36360197318, 2026-09-27): every attribute row names a thin-table row.
    _join("document_attributes", "document_id", "documents", "document_id", 2_002_888, 0),
    _join("docket_attributes", "docket_id", "dockets", "docket_id", 279_406, 0),
    _join("comment_attributes", "comment_id", "comments", "comment_id", 26_381_105, 0,
          reason="First public generation 46061b9d, measured 2026-09-30: every attribute identity resolves to "
          "the comments mirror, with no missing or extra identities. Receipt "
          "docs/evidence/new-source-publication-2026-09-30.json."),
    _join("fec_committee_history", "committee_id", "fec_committees", "committee_id", 89_710, 21, "scope",
          "fec_committees is OpenFEC's registry; the bulk committee master also names 21 committees, newest cycle "
          "2000-2020 (15 in 2014), that the API does not serve (C00428599 and C00317453 answer an empty result). "
          "Every registry committee appears in the history. Receipt join-map-2026-09-26/fec-committee-history-first-run.json."),
    _join("fec_source_records", "collection_id", "fec_collections", "collection_id", 647, 0),
    *(_join(table, "collection_id", "fec_collections", "collection_id", keys, 0, expected_cardinality="one")
      for table, keys in _FEC_COLLECTION_KEYS.items()),
    _join("fec_agency_report_documents", "report_id", "fec_agency_reports", "report_id", 98, 0,
          reason="Report edition explicitly named by this document reference. Repeated links remain separate "
                 "observations; a link does not establish that its body was captured or extracted.",
          expected_cardinality="one"),
    _join("fec_agency_report_text", "report_id", "fec_agency_reports", "report_id", 60, 0,
          reason="Report edition explicitly named by this text observation. Each retained passage keeps its "
                 "source location; report titles do not merge editions.",
          expected_cardinality="one"),
    _join("fec_report_metrics", "report_id", "fec_agency_reports", "report_id", 107, 0,
          reason="Report edition explicitly named by this metric observation. The relationship supplies "
                 "report context; it does not combine metric values or qualify financial totals.",
          expected_cardinality="one"),
    _join("fec_independent_expenditures", "collection_id", "fec_filing_report_observations", "collection_id", 54, 1,
          "scope", "An original-filing row's cover: each electronic collection holds one fec_filing_report_observations "
          "row, its report_record_role reported-form (F24N or F24A, F3XN or F3XA, F5N). The bulk file "
          "(bulk-independent-expenditure-2024) has no cover row. " + _FEC_R6),
    _join("fec_reported_financial_summaries", "committee_native_id", "fec_committees", "committee_id", 21_633, 331,
          "scope", _LITERAL_IDS + "Most of those OpenFEC's registry does not serve are filers of FEC's committee web "
          "summaries (2024 and 2026 cycles) that the bulk committee master does not list either; the rest are a few "
          "bundling, leadership and committee-summary filers and the empty string. " + _FEC_R6),
    _join("fec_reported_financial_summaries", "candidate_native_id", "fec_candidate_history", "candidate_id",
          10_405, 50, "scope", _LITERAL_IDS + "The 21 not in the bulk candidate master are FEC's aggregate codes "
          "P00000001-P00000003, committee ids the file puts in its candidate column, the empty string and ten "
          "candidate ids no cycle's master lists. A candidate has one row per cycle, so a key meets several. "
          + _FEC_R6 + " On 2026-11-28 the summary key set was unchanged, but the FEC's current 2024 and "
          "2026 candidate-master originals omit all 50 keys absent from the published master.",
          expected_cardinality="many"),
    _join("fec_contribution_aggregates", "candidate_native_id", "fec_candidate_history", "candidate_id", 27, 3,
          "scope", _LITERAL_IDS + "The 3 missing are FEC's aggregate codes P00000001 (all candidates), P00000002 "
          "(Democrats) and P00000003 (Republicans). " + _FEC_R6),
    _join("fec_loan_guarantors", ("collection_id", "back_reference_transaction_id"), "fec_loans",
          ("collection_id", "transaction_id"), 22, 0,
          reason="A Schedule C2 guarantor names its Schedule C loan by transaction id within one filing; each of the "
                 "22 met exactly one loan, though a few other loan keys repeat. " + _FEC_R6),
    _join("fec_legal_parties", "matter_record_id", "fec_legal_matters", "record_id", 184, 0,
          expected_cardinality="one"),
    _join("fec_legal_events", "matter_record_id", "fec_legal_matters", "record_id", 184, 0,
          expected_cardinality="one"),
    _join("fec_legal_documents", "matter_record_id", "fec_legal_matters", "record_id", 184, 0,
          expected_cardinality="one"),
    # FEC financial profiles (ss-5ss1): polymorphic entity_id scoped by entity_kind; cycle-keyed history joins use
    # (entity_id, source_cycle) so each profile matches its own cycle 1:1 instead of amplifying across cycles.
    _join("fec_financial_profiles", "entity_id", "fec_committees", "committee_id", 14_739, 0, "complete",
          "Committee profiles (entity_kind='committee') join OpenFEC's committee registry on committee_id. Candidate "
          "profiles use candidate identifiers and are excluded by child_filter. Full selected inputs checked on "
          "2026-11-26: every committee profile matched one fec_committees row (0 duplicates); CI enforces that "
          "cardinality.",
          expected_cardinality="one", child_filter=(("entity_kind", "committee"),)),
    _join("fec_financial_profiles", ("entity_id", "source_cycle"), "fec_candidate_history", ("candidate_id", "cycle"),
          4_545, 0, "complete",
          "Candidate profiles (entity_kind='candidate') join fec_candidate_history on both candidate_id and cycle so "
          "each profile matches its own election cycle rather than fanning out across historical cycles (joining on "
          "entity_id alone amplifies 4,545 profiles to 8,415 rows, up to 24 cycles per candidate). Committee rows are "
          "excluded by child_filter. Full selected inputs checked on 2026-11-26: every candidate profile matched one "
          "fec_candidate_history row (0 duplicates); CI enforces that cardinality.",
          expected_cardinality="one", child_filter=(("entity_kind", "candidate"),)),
    _join("fec_financial_profiles", ("entity_id", "source_cycle"), "fec_committee_history", ("committee_id", "cycle"),
          14_739, 0, "complete",
          "Committee profiles (entity_kind='committee') join fec_committee_history on both committee_id and cycle so "
          "each profile matches its own election cycle rather than fanning out across historical cycles (joining on "
          "entity_id alone amplifies 14,739 profiles to 82,401 rows, up to 24 cycles per committee). Candidate rows are "
          "excluded by child_filter. Full selected inputs checked on 2026-11-26: every committee profile matched one "
          "fec_committee_history row (0 duplicates); CI enforces that cardinality.",
          expected_cardinality="one", child_filter=(("entity_kind", "committee"),)),
    # GAO.
    _join("gao_recommendations", "report_id", "gao_reports", "report_id", 1_811, 0,
          reason="First public generation 14761739, measured 2026-09-30: every distinct report key resolves "
          "against gao_reports b9c9c974. Receipt docs/evidence/new-source-publication-2026-09-30.json."),
    # Courts.
    _join("court_opinions", "cluster_id", "court_opinion_clusters", "cluster_id", 10_069_107, 21, "scope",
          "The publisher cuts each export at a different hour, clusters first (2026-06-30: 08:16 UTC, opinions "
          "09:56), so 21 opinions name newer clusters. All 21 are RECAP trial-court opinions that opinion search, "
          "the clusters' catch-up, does not index, so they resolve only with the next export. Receipt "
          "join-gaps-2026-09-26/i/."),
    _join("court_citations", "cluster_id", "court_opinion_clusters", "cluster_id", 7_844_636, 63, "scope",
          "The publisher cuts citations hours after clusters (2026-06-30: 19:14 vs 08:16 UTC), so 63 name newer "
          "clusters. The clusters' id-keyed catch-up adds the 43 search indexes; the other 20 were merged away "
          "since or are not indexed. Re-record at 20 once that catch-up is published. Receipt "
          "join-gaps-2026-09-26/i/."),
    _join("court_dockets", "cl_docket_id", "court_opinion_clusters", "cl_docket_id", 11_475, 9_214, "design",
          "court_dockets is a PACER (RECAP) docket selection: most PACER dockets have no published opinion, and for "
          "an appellate case the publisher often keeps two docket objects, the court-website scraper's, which the "
          "cluster names, and RECAP's, which this table holds, so a decision of a case this table holds may not join "
          "by id (30 of the 100 cadc cases present on 2026-10-02 did not). The docket number, in "
          "court_opinions.download_url or court_dockets.docket_number, is the fallback key."),
    # Federal spending and registration.
    _join("usaspending_recipients", "uei", "sam_entities", "uei", 140_849, 20_417, "scope",
          "sam_entities holds SAM's public active registrations, every registration year from 1996. The recipients "
          "are every one funded in the trailing 12 months (decision 48; 231,700 rows on 2026-09-26), and a smaller "
          "recipient more often has no public active registration: the top 10,000 resolved 87.8%, all funded "
          "recipients 85.5%, with 120,432 UEIs resolving against 6,390 before. Of a 40-UEI sample of the orphans, "
          "the entity API held no public record for 38. Receipts join-map-2026-09-26/sam-entities-after-backfill.json "
          "and usaspending-unresolved-uei-sample-2026-09-26.txt.",
          expected_cardinality="many"),
    # Lobbying disclosure: the activity tables joined the family at run 36264742453 (added_tables). Receipt
    # join-map-2026-09-26/lobbying-activities-after-migration.json. Those first-migration populations (247, 522)
    # were served as baselines until join_measurements.json measured both in full (2026-10-03). A static count is a
    # population at its date: check_table_joins compares rates, so it never sees one go stale (recorded debt).
    _join("lobbying_activities", "filing_uuid", "lobbying_filings", "filing_uuid", 247, 0),
    _join("lobbying_activity_lobbyists", ("filing_uuid", "activity_index"),
          "lobbying_activities", ("filing_uuid", "activity_index"), 522, 0),
    _join("lobbying_activity_lobbyists", "filing_uuid", "lobbying_filings", "filing_uuid", 1_696_361, 0),
    # Profiles as last captured (ss-hqoi C3): a filing's registrant_id and client_id are the ids of the records it
    # embeds, and the rebuild keeps one profile per embedded id, so every key resolves by construction. Measured on
    # the no-upload rebuild of all 80,523 retained pages (2026-10-30, 1,965,568 filings; the live eb88eb81 holds
    # 129,462 client ids, the rebuild adds the 481 filings captured 10-19): distinct keys and missing below.
    _join("lobbying_filings", "registrant_id", "lobbying_registrants", "registrant_id", 14_881, 0,
          expected_cardinality="one"),
    _join("lobbying_filings", "client_id", "lobbying_clients", "client_id", 129_495, 0, expected_cardinality="one"),
    _join("lobbying_clients", "registrant_id", "lobbying_registrants", "registrant_id", 14_881, 0,
          expected_cardinality="one"),
    # The filing's other source lists (round 8 Q1): every entry is shaped from its filing's record. Distinct filings
    # holding one, counted over all 80,523 retained pages with the latest capture per filing (2026-10-31).
    _join("lobbying_foreign_entities", "filing_uuid", "lobbying_filings", "filing_uuid", 11_168, 0),
    _join("lobbying_affiliated_organizations", "filing_uuid", "lobbying_filings", "filing_uuid", 12_327, 0),
    _join("lobbying_conviction_disclosures", "filing_uuid", "lobbying_filings", "filing_uuid", 1_214, 0),
    # Native legal references: each observation names the complete read of its input (spicy-docs 0.52.0's
    # contract reference). Measured 2026-09-28 on native-legal-references 53755e3e…: both scopes resolve.
    _join("native_legal_references", "scope_id", "native_legal_reference_reads", "scope_id", 2, 0),
    # Scorecard source joins, measured over every selected input row.
    _join('scorecards', 'publisher_id',
          'scorecard_publishers', 'publisher_id',
          4, 0, 'complete',
          'Full selected-input measurement on 2026-10-04; every non-null key resolves to one parent row.',
          expected_cardinality="one"),
    _join('scorecards', 'snapshot_id',
          'scorecard_snapshots', 'snapshot_id',
          4, 0, 'complete',
          'Full selected-input measurement on 2026-10-04; every non-null key resolves to one parent row.',
          expected_cardinality="one"),
    _join('scorecard_snapshots', 'scorecard_id',
          'scorecards', 'scorecard_id',
          4, 0, 'complete',
          'Full selected-input measurement on 2026-10-04; every non-null key resolves to one parent row.',
          expected_cardinality="one"),
    _join('scorecard_methodologies', 'scorecard_id',
          'scorecards', 'scorecard_id',
          4, 0, 'complete',
          'Full selected-input measurement on 2026-10-04; every non-null key resolves to one parent row.',
          expected_cardinality="one"),
    _join('scorecard_methodologies', 'snapshot_id',
          'scorecard_snapshots', 'snapshot_id',
          4, 0, 'complete',
          'Full selected-input measurement on 2026-10-04; every non-null key resolves to one parent row.',
          expected_cardinality="one"),
    _join('scorecard_metrics', 'scorecard_id',
          'scorecards', 'scorecard_id',
          4, 0, 'complete',
          'Full selected-input measurement on 2026-10-04; every non-null key resolves to one parent row.',
          expected_cardinality="one"),
    _join('scorecard_metrics', 'snapshot_id',
          'scorecard_snapshots', 'snapshot_id',
          4, 0, 'complete',
          'Full selected-input measurement on 2026-10-04; every non-null key resolves to one parent row.',
          expected_cardinality="one"),
    _join('scorecard_metrics', ('scorecard_id', 'methodology_id'),
          'scorecard_methodologies', ('scorecard_id', 'methodology_id'),
          2, 0, 'complete',
          'Full selected-input measurement on 2026-10-04; every non-null key resolves to one parent row.',
          expected_cardinality="one"),
    _join('scorecard_items', 'scorecard_id',
          'scorecards', 'scorecard_id',
          4, 0, 'complete',
          'Full selected-input measurement on 2026-10-04; every non-null key resolves to one parent row.',
          expected_cardinality="one"),
    _join('scorecard_items', 'snapshot_id',
          'scorecard_snapshots', 'snapshot_id',
          4, 0, 'complete',
          'Full selected-input measurement on 2026-10-04; every non-null key resolves to one parent row.',
          expected_cardinality="one"),
    _join('scorecard_metric_items', 'scorecard_id',
          'scorecards', 'scorecard_id',
          3, 0, 'complete',
          'Full selected-input measurement on 2026-10-04; every non-null key resolves to one parent row.',
          expected_cardinality="one"),
    _join('scorecard_metric_items', 'snapshot_id',
          'scorecard_snapshots', 'snapshot_id',
          3, 0, 'complete',
          'Full selected-input measurement on 2026-10-04; every non-null key resolves to one parent row.',
          expected_cardinality="one"),
    _join('scorecard_metric_items', ('scorecard_id', 'metric_id'),
          'scorecard_metrics', ('scorecard_id', 'metric_id'),
          3, 0, 'complete',
          'Full selected-input measurement on 2026-10-04; every non-null key resolves to one parent row.',
          expected_cardinality="one"),
    _join('scorecard_metric_items', ('scorecard_id', 'item_id'),
          'scorecard_items', ('scorecard_id', 'item_id'),
          169, 0, 'complete',
          'Full selected-input measurement on 2026-10-04; every non-null key resolves to one parent row.',
          expected_cardinality="one"),
    _join('scorecard_metric_items', ('scorecard_id', 'methodology_id'),
          'scorecard_methodologies', ('scorecard_id', 'methodology_id'),
          0, 0, 'unmeasured', 'Source methodology of the item within the same scorecard.',
          expected_cardinality="one"),
    _join('scorecard_metric_components', 'scorecard_id',
          'scorecards', 'scorecard_id',
          0, 0, 'unmeasured', 'The scorecard defining the component.',
          expected_cardinality="one"),
    _join('scorecard_metric_components', 'snapshot_id',
          'scorecard_snapshots', 'snapshot_id',
          0, 0, 'empty',
          'Full selected-input measurement on 2026-10-04; child table contains no rows.',
          expected_cardinality="one"),
    _join('scorecard_metric_components', ('scorecard_id', 'parent_metric_id'),
          'scorecard_metrics', ('scorecard_id', 'metric_id'),
          0, 0, 'unmeasured', 'The composed metric within the same scorecard.',
          expected_cardinality="one"),
    _join('scorecard_metric_components', ('scorecard_id', 'component_metric_id'),
          'scorecard_metrics', ('scorecard_id', 'metric_id'),
          0, 0, 'unmeasured', 'The component metric within the same scorecard.',
          expected_cardinality="one"),
    _join('scorecard_members', 'scorecard_id',
          'scorecards', 'scorecard_id',
          4, 0, 'complete',
          'Full selected-input measurement on 2026-10-04; every non-null key resolves to one parent row.',
          expected_cardinality="one"),
    _join('scorecard_members', 'snapshot_id',
          'scorecard_snapshots', 'snapshot_id',
          4, 0, 'complete',
          'Full selected-input measurement on 2026-10-04; every non-null key resolves to one parent row.',
          expected_cardinality="one"),
    _join('scorecard_member_ratings', 'scorecard_id',
          'scorecards', 'scorecard_id',
          4, 0, 'complete',
          'Full selected-input measurement on 2026-10-04; every non-null key resolves to one parent row.',
          expected_cardinality="one"),
    _join('scorecard_member_ratings', 'snapshot_id',
          'scorecard_snapshots', 'snapshot_id',
          4, 0, 'complete',
          'Full selected-input measurement on 2026-10-04; every non-null key resolves to one parent row.',
          expected_cardinality="one"),
    _join('scorecard_member_ratings', ('scorecard_id', 'metric_id'),
          'scorecard_metrics', ('scorecard_id', 'metric_id'),
          16, 0, 'complete',
          'Full selected-input measurement on 2026-10-04; every non-null key resolves to one parent row.',
          expected_cardinality="one"),
    _join('scorecard_member_ratings', ('scorecard_id', 'publisher_member_key'),
          'scorecard_members', ('scorecard_id', 'publisher_member_key'),
          2_099, 0, 'complete',
          'Full selected-input measurement on 2026-10-04; every non-null key resolves to one parent row.',
          expected_cardinality="one"),
    _join('scorecard_member_item_results', 'scorecard_id',
          'scorecards', 'scorecard_id',
          4, 0, 'complete',
          'Full selected-input measurement on 2026-10-04; every non-null key resolves to one parent row.',
          expected_cardinality="one"),
    _join('scorecard_member_item_results', 'snapshot_id',
          'scorecard_snapshots', 'snapshot_id',
          4, 0, 'complete',
          'Full selected-input measurement on 2026-10-04; every non-null key resolves to one parent row.',
          expected_cardinality="one"),
    _join('scorecard_member_item_results', ('scorecard_id', 'publisher_member_key'),
          'scorecard_members', ('scorecard_id', 'publisher_member_key'),
          2_095, 0, 'complete',
          'Full selected-input measurement on 2026-10-04; every non-null key resolves to one parent row.',
          expected_cardinality="one"),
    _join('scorecard_member_item_results', ('scorecard_id', 'item_id'),
          'scorecard_items', ('scorecard_id', 'item_id'),
          196, 0, 'complete',
          'Full selected-input measurement on 2026-10-04; every non-null key resolves to one parent row.',
          expected_cardinality="one"),
    _join('scorecard_member_item_results', ('scorecard_id', 'metric_id', 'item_id', 'participation_id'),
          'scorecard_metric_items', ('scorecard_id', 'metric_id', 'item_id', 'participation_id'),
          140, 0, 'complete',
          'Full selected-input measurement on 2026-10-04; every non-null key resolves to one parent row.',
          expected_cardinality="one"),

    # Relationships measured across the complete published inputs on 2026-10-03.
    # These use the same coverage and parent-cardinality checks as every other join.
    _join('scorecard_member_links', ('scorecard_id', 'publisher_member_key', 'source_snapshot_id'),
          'scorecard_members', ('scorecard_id', 'publisher_member_key', 'snapshot_id'),
          2_102, 0, 'scope',
          'Matches the publisher identity and the exact source snapshot used for resolution. A newer source snapshot '
          'is not interchangeable.',
          expected_cardinality="one"),
    _join('scorecard_item_links', ('scorecard_id', 'item_id', 'source_snapshot_id'),
          'scorecard_items', ('scorecard_id', 'item_id', 'snapshot_id'),
          225, 0, 'scope',
          'Matches the publisher identity and the exact source snapshot used for resolution. A newer source snapshot '
          'is not interchangeable.',
          expected_cardinality="one"),
    *(_join(child, 'source_snapshot_id', 'scorecard_snapshots', 'snapshot_id',
            0, 0, 'unmeasured',
            'The resolver recorded this literal source snapshot. Main navigation also requires the same '
            'scorecard edition; this association remains separate from the current business entity and '
            'the recorded official-target resolution. No capture ID is interpreted as a snapshot ID.',
            expected_cardinality="one")
      for child in ('scorecard_member_links', 'scorecard_item_links')),
    _join('scorecard_member_links', 'bioguide_id',
          'members', 'bioguide_id',
          565, 0, 'scope',
          'Exact identifier emitted by the scorecard resolver. Unresolved or ambiguous identifiers remain NULL. The '
          'explorer follows current published records; generation-level artifact parents pin the historical input used by the '
          'resolver.',
          expected_cardinality="one"),
    _join('scorecard_item_links', 'bill_id',
          'congress_bills', 'bill_id',
          95, 0, 'scope',
          'Exact identifier emitted by the scorecard resolver. Unresolved or ambiguous identifiers remain NULL. The '
          'explorer follows current published records; generation-level artifact parents pin the historical input used by the '
          'resolver.',
          expected_cardinality="one"),
    _join('scorecard_item_links', 'vote_id',
          'roll_call_votes', 'vote_id',
          112, 0, 'scope',
          'Exact identifier emitted by the scorecard resolver. Unresolved or ambiguous identifiers remain NULL. The '
          'explorer follows current published records; generation-level artifact parents pin the historical input used by the '
          'resolver.',
          expected_cardinality="one"),
    _join('scorecard_item_links', 'amendment_id',
          'amendments', 'amendment_id',
          0, 0, 'empty',
          'Exact identifier emitted by the scorecard resolver. Unresolved or ambiguous identifiers remain NULL. The '
          'explorer follows current published records; generation-level artifact parents pin the historical input used by the '
          'resolver.',
          expected_cardinality="one"),
    _join('fec_account_transfers', 'definition_set_id',
          'fec_filing_definitions', 'record_id',
          10, 0, 'complete',
          'The normalized original-filing mapper supplies the exact source layout identity. Rows from other source '
          'formats can have no definition key; this does not prove filing conformance. Parent keys were unique in '
          'the complete selected inputs checked on 2026-10-03; CI enforces that cardinality.',
          expected_cardinality="one"),
    _join('fec_allocated_disbursements', 'definition_set_id',
          'fec_filing_definitions', 'record_id',
          10, 0, 'complete',
          'The normalized original-filing mapper supplies the exact source layout identity. Rows from other source '
          'formats can have no definition key; this does not prove filing conformance. Parent keys were unique in '
          'the complete selected inputs checked on 2026-10-03; CI enforces that cardinality.',
          expected_cardinality="one"),
    _join('fec_allocation_bases', 'definition_set_id',
          'fec_filing_definitions', 'record_id',
          8, 0, 'complete',
          'The normalized original-filing mapper supplies the exact source layout identity. Rows from other source '
          'formats can have no definition key; this does not prove filing conformance. Parent keys were unique in '
          'the complete selected inputs checked on 2026-10-03; CI enforces that cardinality.',
          expected_cardinality="one"),
    _join('fec_bundled_contributions', 'definition_set_id',
          'fec_filing_definitions', 'record_id',
          1, 0, 'complete',
          'The normalized original-filing mapper supplies the exact source layout identity. Rows from other source '
          'formats can have no definition key; this does not prove filing conformance. Parent keys were unique in '
          'the complete selected inputs checked on 2026-10-03; CI enforces that cardinality.',
          expected_cardinality="one"),
    _join('fec_coordinated_party_expenditures', 'definition_set_id',
          'fec_filing_definitions', 'record_id',
          3, 0, 'complete',
          'The normalized original-filing mapper supplies the exact source layout identity. Rows from other source '
          'formats can have no definition key; this does not prove filing conformance. Parent keys were unique in '
          'the complete selected inputs checked on 2026-10-03; CI enforces that cardinality.',
          expected_cardinality="one"),
    _join('fec_debts', 'definition_set_id',
          'fec_filing_definitions', 'record_id',
          11, 0, 'complete',
          'The normalized original-filing mapper supplies the exact source layout identity. Rows from other source '
          'formats can have no definition key; this does not prove filing conformance. Parent keys were unique in '
          'the complete selected inputs checked on 2026-10-03; CI enforces that cardinality.',
          expected_cardinality="one"),
    _join('fec_disbursements', 'definition_set_id',
          'fec_filing_definitions', 'record_id',
          13, 0, 'complete',
          'The normalized original-filing mapper supplies the exact source layout identity. Rows from other source '
          'formats can have no definition key; this does not prove filing conformance. Parent keys were unique in '
          'the complete selected inputs checked on 2026-10-03; CI enforces that cardinality.',
          expected_cardinality="one"),
    _join('fec_filing_report_observations', 'definition_set_id',
          'fec_filing_definitions', 'record_id',
          64, 0, 'complete',
          'The normalized original-filing mapper supplies the exact source layout identity. Rows from other source '
          'formats can have no definition key; this does not prove filing conformance. Parent keys were unique in '
          'the complete selected inputs checked on 2026-10-03; CI enforces that cardinality.',
          expected_cardinality="one"),
    _join('fec_filing_text_observations', 'definition_set_id',
          'fec_filing_definitions', 'record_id',
          9, 0, 'complete',
          'The normalized original-filing mapper supplies the exact source layout identity. Rows from other source '
          'formats can have no definition key; this does not prove filing conformance. Parent keys were unique in '
          'the complete selected inputs checked on 2026-10-03; CI enforces that cardinality.',
          expected_cardinality="one"),
    _join('fec_inaugural_donations', 'definition_set_id',
          'fec_filing_definitions', 'record_id',
          11, 0, 'complete',
          'The normalized original-filing mapper supplies the exact source layout identity. Rows from other source '
          'formats can have no definition key; this does not prove filing conformance. Parent keys were unique in '
          'the complete selected inputs checked on 2026-10-03; CI enforces that cardinality.',
          expected_cardinality="one"),
    _join('fec_independent_expenditures', 'definition_set_id',
          'fec_filing_definitions', 'record_id',
          2, 0, 'complete',
          'The normalized original-filing mapper supplies the exact source layout identity. Rows from other source '
          'formats can have no definition key; this does not prove filing conformance. Parent keys were unique in '
          'the complete selected inputs checked on 2026-10-03; CI enforces that cardinality.',
          expected_cardinality="one"),
    _join('fec_loan_guarantors', 'definition_set_id',
          'fec_filing_definitions', 'record_id',
          2, 0, 'complete',
          'The normalized original-filing mapper supplies the exact source layout identity. Rows from other source '
          'formats can have no definition key; this does not prove filing conformance. Parent keys were unique in '
          'the complete selected inputs checked on 2026-10-03; CI enforces that cardinality.',
          expected_cardinality="one"),
    _join('fec_loan_terms', 'definition_set_id',
          'fec_filing_definitions', 'record_id',
          2, 0, 'complete',
          'The normalized original-filing mapper supplies the exact source layout identity. Rows from other source '
          'formats can have no definition key; this does not prove filing conformance. Parent keys were unique in '
          'the complete selected inputs checked on 2026-10-03; CI enforces that cardinality.',
          expected_cardinality="one"),
    _join('fec_loans', 'definition_set_id',
          'fec_filing_definitions', 'record_id',
          8, 0, 'complete',
          'The normalized original-filing mapper supplies the exact source layout identity. Rows from other source '
          'formats can have no definition key; this does not prove filing conformance. Parent keys were unique in '
          'the complete selected inputs checked on 2026-10-03; CI enforces that cardinality.',
          expected_cardinality="one"),
    _join('fec_receipts', 'definition_set_id',
          'fec_filing_definitions', 'record_id',
          18, 0, 'complete',
          'The normalized original-filing mapper supplies the exact source layout identity. Rows from other source '
          'formats can have no definition key; this does not prove filing conformance. Parent keys were unique in '
          'the complete selected inputs checked on 2026-10-03; CI enforces that cardinality.',
          expected_cardinality="one"),
    _join('fec_collections', 'source_family',
          'fec_source_catalog', 'source_family',
          26, 0, 'complete',
          'The collection records the official FEC inventory family. A catalog route identifies available source '
          'paths, not acquired coverage. Parent keys were unique in the complete selected inputs checked on '
          '2026-10-03; CI enforces that cardinality.',
          expected_cardinality="one"),
    _join('feed_summary', 'docket_id',
          'dockets', 'docket_id',
          279_719, 0, 'complete',
          'The rollup retains each input docket identity. Input generations can advance independently. Parent keys '
          'were unique in the complete selected inputs checked on 2026-10-03; CI enforces that cardinality.',
          expected_cardinality="one"),
    _join('agency_monthly_volume', 'agency_code',
          'agency_stats', 'agency_code',
          316, 0, 'complete',
          'Both aggregates retain the Regulations.gov agency code; counts and date windows remain distinct. Parent '
          'keys were unique in the complete selected inputs checked on 2026-10-03; CI enforces that cardinality.',
          expected_cardinality="one"),
    _join('discovery_signals', 'agency_code',
          'agency_stats', 'agency_code',
          11, 0, 'complete',
          'Both aggregates retain the Regulations.gov agency code; counts and date windows remain distinct. Parent '
          'keys were unique in the complete selected inputs checked on 2026-10-03; CI enforces that cardinality.',
          expected_cardinality="one"),
    _join('cbo_cost_estimates', 'publication_id',
          'cbo_feed_items', 'publication_id',
          14_800, 3, 'scope',
          'CBO publication identity connects each estimate to its feed observation. A feed publication may name '
          'several bills or no bill. Three publication IDs were absent from the selected feed; the cause is not '
          'established by this join check. Parent keys were unique in the complete selected inputs checked on '
          '2026-10-03; CI enforces that cardinality.',
          expected_cardinality="one"),
    # Historical 2026-10-03 receipt-era lineage retained for docs/evidence/explorer-joins-2026-10-03.json;
    # committee_report_reads is receipt_only and lands in processing_joins, while the active joins below
    # target the published committee_report_read_outcomes checkpoint table.
    _join('committee_reports', 'package_id',
          'committee_report_reads', 'package_id',
          160, 0, 'complete',
          'Each report or hearing belongs to its GovInfo package read checkpoint. The checkpoint describes a read, '
          'not a positive bill relationship. Parent keys were unique in the complete selected inputs checked on '
          '2026-10-03; CI enforces that cardinality.',
          expected_cardinality="one"),
    _join('hearing_transcripts', 'package_id',
          'committee_report_reads', 'package_id',
          185, 0, 'complete',
          'Each report or hearing belongs to its GovInfo package read checkpoint. The checkpoint describes a read, '
          'not a positive bill relationship. Parent keys were unique in the complete selected inputs checked on '
          '2026-10-03; CI enforces that cardinality.',
          expected_cardinality="one"),
    _join('committee_reports', 'package_id',
          'committee_report_read_outcomes', 'package_id',
          244, 0, 'complete',
          'Each report part belongs to its GovInfo package read checkpoint in committee_report_read_outcomes '
          '(the published replacement for the receipt-only committee_report_reads table). The checkpoint records a '
          'package read outcome, not a positive bill relationship; dated report revisions share one current package '
          'checkpoint. Parent package_id keys were unique in the full selected inputs checked on 2026-11-26; CI '
          'enforces that cardinality.',
          expected_cardinality="one"),
    _join('hearing_transcripts', 'package_id',
          'committee_report_read_outcomes', 'package_id',
          1_126, 0, 'complete',
          'Each hearing transcript revision belongs to its GovInfo package read checkpoint in '
          'committee_report_read_outcomes (the published replacement for the receipt-only committee_report_reads '
          'table). The checkpoint records a package read outcome, not a positive bill relationship; dated hearing '
          'revisions share one current package checkpoint. Parent package_id keys were unique in the full selected '
          'inputs checked on 2026-11-26; CI enforces that cardinality.',
          expected_cardinality="one"),
    _join('court_docket_groups', 'cl_docket_id',
          'court_dockets', 'cl_docket_id',
          914, 0, 'complete',
          'This is an inferred, edition-scoped grouping of held docket IDs. The parent is a representative record, '
          'not a publisher-designated main case; independent publication changes can leave a missing docket. Parent '
          'keys were unique in the complete selected inputs checked on 2026-10-03; CI enforces that cardinality.',
          expected_cardinality="one"),
    _join('court_docket_groups', 'parent_cl_docket_id',
          'court_dockets', 'cl_docket_id',
          407, 0, 'complete',
          'This is an inferred, edition-scoped grouping of held docket IDs. The parent is a representative record, '
          'not a publisher-designated main case; independent publication changes can leave a missing docket. Parent '
          'keys were unique in the complete selected inputs checked on 2026-10-03; CI enforces that cardinality.',
          expected_cardinality="one"),
    *(_join('court_opinion_texts', key, parent, key,
            0, 0, 'unmeasured',
            'Both rows come from the same CourtListener opinions export; only a bounded build of its head exists, so '
            'the relationship has no complete baseline yet.', expected_cardinality='one')
      for key, parent in (('opinion_id', 'court_opinions'), ('cluster_id', 'court_opinion_clusters'))),
    _join('court_citation_map', ('citing_opinion_id', 'dump_date'),
          'court_opinions', ('opinion_id', 'dump_date'),
          7_511_929, 262, 'scope',
          'CourtListener opinion identity is matched within the same exported edition. Publisher exports can contain '
          'a small residue of absent opinion IDs; a newer independent export does not supply a same-edition match. '
          'Parent keys were unique in the complete selected inputs checked on 2026-10-03; CI enforces that '
          'cardinality.',
          expected_cardinality="one"),
    _join('court_citation_map', ('cited_opinion_id', 'dump_date'),
          'court_opinions', ('opinion_id', 'dump_date'),
          4_519_538, 1, 'scope',
          'CourtListener opinion identity is matched within the same exported edition. Publisher exports can contain '
          'a small residue of absent opinion IDs; a newer independent export does not supply a same-edition match. '
          'Parent keys were unique in the complete selected inputs checked on 2026-10-03; CI enforces that '
          'cardinality.',
          expected_cardinality="one"),
    _join('court_parentheticals', ('described_opinion_id', 'dump_date'),
          'court_opinions', ('opinion_id', 'dump_date'),
          1_203_305, 0, 'complete',
          'CourtListener opinion identity is matched within the same exported edition. Publisher exports can contain '
          'a small residue of absent opinion IDs; a newer independent export does not supply a same-edition match. '
          'Parent keys were unique in the complete selected inputs checked on 2026-10-03; CI enforces that '
          'cardinality.',
          expected_cardinality="one"),
    _join('court_parentheticals', ('describing_opinion_id', 'dump_date'),
          'court_opinions', ('opinion_id', 'dump_date'),
          1_852_737, 176, 'scope',
          'CourtListener opinion identity is matched within the same exported edition. Publisher exports can contain '
          'a small residue of absent opinion IDs; a newer independent export does not supply a same-edition match. '
          'Parent keys were unique in the complete selected inputs checked on 2026-10-03; CI enforces that '
          'cardinality.',
          expected_cardinality="one"),
    _join('member_vote_terms', ('vote_id', 'member_key'),
          'member_votes', ('vote_id', 'member_key'),
          10_561_417, 0, 'complete',
          'The derived term row retains the complete member-vote key; member_key alone identifies a row only within '
          'its roll call. Parent keys were unique in the complete selected inputs checked on 2026-10-03; CI enforces '
          'that cardinality.',
          expected_cardinality="one"),
    _join('member_vote_terms', ('bioguide_id', 'term_index'),
          'member_terms', ('bioguide_id', 'term_index'),
          5_884, 0, 'complete',
          'The builder selects one service term by the vote date and chamber. Unresolved or ambiguous terms remain '
          'NULL and are not joined. Parent keys were unique in the complete selected inputs checked on 2026-10-03; '
          'CI enforces that cardinality.',
          expected_cardinality="one"),
    _join('document_citations', ('document_kind', 'document_key', 'text_sha256'),
          'document_citation_reads', ('document_kind', 'document_key', 'text_sha256'),
          79, 67, 'scope',
          'The exact document kind, identity and text digest bind a citation to its held-field read. The reads table '
          'covers held-field extraction only; print-derived citations have separate package metadata. Parent keys '
          'were unique in the complete selected inputs checked on 2026-10-03; CI enforces that cardinality.',
          expected_cardinality="one"),
    _join('document_citations', ('document_key', 'text_sha256'),
          'budget_volumes', ('package_id', 'text_sha256'),
          0, 0, 'unmeasured',
          'A body can occur in several dated metadata revisions. Historical navigation returns each matching '
          'parent revision; current citation reads first select the latest package revision. This parent only '
          'contains BUDGET packages; the citations table also carries reports and other source bodies.',
          expected_cardinality="many"),
    _join('document_citations', ('document_key', 'text_sha256'),
          'house_activity_reports', ('package_id', 'text_sha256'),
          0, 0, 'unmeasured',
          'A body can occur in several dated metadata revisions. Historical navigation returns each matching '
          'parent revision; current citation reads first select the latest package revision.',
          expected_cardinality="many"),
    _join('house_activity_reports', 'committee_system_code',
          'committees', 'system_code',
          27, 0, 'complete',
          'The report carries Congress.gov committee identity. The committee table holds its history; a current name '
          'alone is not the historical name for the report. Parent keys were unique in the complete selected inputs '
          'checked on 2026-10-03; CI enforces that cardinality.',
          expected_cardinality="one"),
    _join('house_activity_reports', 'submitted_by_bioguide_id',
          'members', 'bioguide_id',
          33, 0, 'complete',
          'The publisher-supplied Bioguide ID identifies the member who submitted the report; it does not infer '
          'service dates. Parent keys were unique in the complete selected inputs checked on 2026-10-03; CI enforces '
          'that cardinality.',
          expected_cardinality="one"),
    _join('house_communications', 'referral_system_code',
          'committees', 'system_code',
          22, 0, 'complete',
          'The scalar referral is the first source-stated committee referral. Further referrals remain in '
          'committees_json and require array expansion. Parent keys were unique in the complete selected inputs '
          'checked on 2026-10-03; CI enforces that cardinality.',
          expected_cardinality="one"),
    _join('house_communications', 'record_package_id',
          'record_issues', 'package_id',
          0, 0, 'empty',
          'The communication reconstruction retains the exact Congressional Record package. Only held issues can '
          'resolve; a package ID does not imply article text was acquired. No non-null composite keys were present '
          'in the measured child; no successful traversal is claimed. Parent keys were unique in the complete '
          'selected inputs checked on 2026-10-03; CI enforces that cardinality.',
          expected_cardinality="one"),
    _join('bill_family_backfills', ('congress', 'bill_type', 'number'),
          'congress_bills', ('congress', 'bill_type', 'bill_number'),
          0, 0, 'empty',
          'A backfill attempt names a bill by Congress, type and number, including refused attempts. The currently '
          'published child is empty; this is a supported identity path, not proof that every future attempted bill '
          'will have an output. No non-null composite keys were present in the measured child; no successful '
          'traversal is claimed. Parent keys were unique in the complete selected inputs checked on 2026-10-03; CI '
          'enforces that cardinality.',
          expected_cardinality="one"),
    _join('fec_filing_definition_evidence', 'target_record_id',
          'fec_filing_definitions', 'record_id',
          174, 0, 'complete',
          'The definition binder writes these witnesses with target_table=fec_filing_definitions and the exact '
          'layout digest as target_record_id. Each definition may have several evidence rows. Parent keys were '
          'unique in the complete selected inputs checked on 2026-10-03; CI enforces that cardinality.',
          expected_cardinality="one"),
)


# Column inventory candidates checked against all selected key columns, not row samples.
JOINS += (
    _join('amendments', ('amended_bill_id',), 'congress_bills', ('bill_id',),
          203, 0, 'complete', 'Bill that the amendment targets. Full selected keys and unique parent keys checked on 2026-10-06; CI checks resolution and parent uniqueness.',
          expected_cardinality='one'),
    _join('amendments', ('amended_amendment_id',), 'amendments', ('amendment_id',),
          73, 0, 'complete', 'Amendment that this amendment modifies; null means no such target is supplied. Full selected keys and unique parent keys checked on 2026-10-06; CI checks resolution and parent uniqueness.',
          expected_cardinality='many'),
    _join('committees', ('parent_system_code',), 'committees', ('system_code',),
          40, 0, 'complete', 'Parent of this committee or subcommittee. Full selected keys and unique parent keys checked on 2026-10-06; CI checks resolution and parent uniqueness.',
          expected_cardinality='one'),
    _join('committee_assignments', ('parent_system_code',), 'committees', ('system_code',),
          19, 0, 'complete', 'Parent committee of the assigned committee. Full selected keys and unique parent keys checked on 2026-10-06; CI checks resolution and parent uniqueness.',
          expected_cardinality='one'),
    _join('bill_committee_activities', ('parent_system_code',), 'committees', ('system_code',),
          29, 0, 'complete', 'Parent committee of the committee recording activity. Full selected keys and unique parent keys checked on 2026-10-06; CI checks resolution and parent uniqueness.',
          expected_cardinality='one'),
    _join('bill_committee_activities', ('system_code',), 'committees', ('system_code',),
          255, 0, 'complete', 'Committee recording activity on the bill. Full selected keys and unique parent keys checked on 2026-10-06; CI checks resolution and parent uniqueness.',
          expected_cardinality='one'),
    _join('committee_reports', ('recital_bill_id',), 'congress_bills', ('bill_id',),
          153, 0, 'complete', 'Bill the report cover says it accompanies; retain the recital separately from other attachments. Full selected keys and unique parent keys checked on 2026-10-06; CI checks resolution and parent uniqueness.',
          expected_cardinality='one'),
    _join('cbo_cost_estimates', ('title_bill_id',), 'congress_bills', ('bill_id',),
          13128, 0, 'complete', 'Bill identified by the title reader; retain its documented extraction caveats. Full selected keys and unique parent keys checked on 2026-10-06; CI checks resolution and parent uniqueness.',
          expected_cardinality='one'),
    _join('bill_vote_references', ('congress', 'chamber', 'session', 'roll_number'), 'roll_call_votes', ('congress', 'chamber', 'session', 'roll_number'),
          11726, 0, 'complete', 'All four fields identify the vote. Congress alone is a filter. Full selected keys and unique parent keys checked on 2026-10-06; CI checks resolution and parent uniqueness.',
          expected_cardinality='one'),
    _join('agency_lifecycle_stats', ('agency_code',), 'agency_stats', ('agency_code',),
          163, 0, 'complete', 'Null agency codes represent all agencies together and are excluded. Full selected keys and unique parent keys checked on 2026-10-06; CI checks resolution and parent uniqueness.',
          expected_cardinality='one'),
    _join('rulemaking_lifecycles', ('agency_code',), 'agency_stats', ('agency_code',),
          170, 0, 'complete', 'Agency assigned to the proceeding; preserve mapping provenance. Full selected keys and unique parent keys checked on 2026-10-06; CI checks resolution and parent uniqueness.',
          expected_cardinality='one'),
    _join("docket_daily_comment_volume", "docket_id", "dockets", "docket_id", 0, 0, "unmeasured",
          "A posted comment can name a docket absent from the selected dockets. Use a left join to keep those counts.",
          expected_cardinality="one"),
    _join('comments_index', ('docket_id',), 'dockets', ('docket_id',),
          60296, 28, 'scope', 'Partial navigation: 28 selected docket IDs have no destination. Do not claim complete coverage. Full selected keys and unique parent keys checked on 2026-10-06; CI checks resolution and parent uniqueness.',
          expected_cardinality='one'),
    _join('comments_index', ('agency_code',), 'agency_stats', ('agency_code',),
          180, 0, 'complete', 'Receiving agency of the counted comments. Full selected keys and unique parent keys checked on 2026-10-06; CI checks resolution and parent uniqueness.',
          expected_cardinality='one'),
)

JOINS += tuple(
    _join(child, child_key, parent, parent_key, 0, 0, "unmeasured",
          "Version-bound House source identities; the local pilot resolution is checked by its consumer probe.",
          expected_cardinality="one")
    for child, child_key, parent, parent_key in (
        ("house_disclosure_reports", "filing_id", "house_disclosure_filings", "filing_id"),
        ("house_disclosure_pages", "report_id", "house_disclosure_reports", "report_id"),
        ("house_disclosure_transactions", "report_id", "house_disclosure_reports", "report_id"),
        ("house_disclosure_transactions", "filing_id", "house_disclosure_filings", "filing_id"),
        ("house_disclosure_amendment_links", "original_report_id", "house_disclosure_reports", "report_id"),
        ("house_disclosure_amendment_links", "amended_report_id", "house_disclosure_reports", "report_id"),
    )
)

JOINS += (
    _join(
        "executive_disclosure_facts",
        "filing_id",
        "executive_disclosure_filings",
        "filing_id",
        1,
        0,
        reason="Each executive disclosure fact row belongs to its parent filing_id in the same generation "
        "(live Harris-2024 pilot baseline: 1/1 filing_id = 100%).",
        expected_cardinality="one",
    ),
    _join(
        "executive_disclosure_transactions",
        "filing_id",
        "executive_disclosure_filings",
        "filing_id",
        1,
        0,
        "complete",
        "Each executive disclosure transaction row belongs to its parent filing_id in the same generation "
        "(live generation baseline recorded 2026-12-01 in docs/evidence/join-scope-audit-2026-12-01.json: "
        "1/1 filing_id, 103/103 rows = 100%).",
        expected_cardinality="one",
    ),
    _join(
        "executive_disclosure_pages",
        "filing_id",
        "executive_disclosure_filings",
        "filing_id",
        1,
        0,
        reason="Each executive disclosure page row belongs to its parent filing_id in the same generation "
        "(live Harris-2024 pilot baseline: 1/1 filing_id = 100%).",
        expected_cardinality="one",
    ),
)

# Local candidate counts in docs/evidence/join-disclosures-ofac-2026-12-31.json are not public baselines.
JOINS += (
    _join(
        "sec_company_tickers",
        "cik",
        "sec_filings",
        "cik",
        0,
        0,
        "unmeasured",
        "A company can have multiple symbols and multiple EDGAR filings in the selected window.",
        expected_cardinality="many",
    ),
    _join(
        "sec_company_tickers",
        "cik",
        "sec_dera_formd_issuers",
        "issuer_cik",
        0,
        0,
        "unmeasured",
        "Only issuers reporting a Form D offering in the selected quarters appear here.",
        expected_cardinality="many",
    ),
    _join(
        "sec_company_tickers",
        "cik",
        "sec_dera_form345_owners",
        "issuer_cik",
        0,
        0,
        "unmeasured",
        "Match the issuer on Forms 3, 4 and 5, not the reporting owner. Multiple ownership filings can match.",
        expected_cardinality="many",
    ),
    _join(
        "ofac_entity_feins",
        ("snapshot_id", "entity_id"),
        "ofac_entity_observations",
        ("snapshot_id", "entity_id"),
        0,
        0,
        "unmeasured",
        "Each employer number belongs to one OFAC entity observation in the same snapshot.",
        expected_cardinality="one",
    ),
)
JOINS += tuple(
    _join(
        "ofac_entity_feins",
        "ein",
        table,
        "ein",
        0,
        0,
        "unmeasured",
        "Compare nine-digit US FEINs to IRS filers. These populations need not overlap. "
        "Multiple filings can share an EIN and a match alone cannot establish identity.",
        expected_cardinality="many",
        parent_transforms="hyphenless_ein",
    )
    for table in ("irs990_filings", "irs527_form8871", "irs527_form8872")
)

# Verified cross-family joins across all 8 live-verified clusters (ss-1z3l, measured 2026-12-03;
# receipt docs/evidence/join-cross-family-2026-12-03.json). Literal raw columns are never mutated;
# normalized join expressions are declared explicitly in child_transforms and parent_transforms.
_SS1Z3L = "Measured 2026-12-03 against live published generations; receipt docs/evidence/join-cross-family-2026-12-03.json."
JOINS += (
    # Cluster 1: Sanctions, exclusions & contractor/provider vetting (sam-exclusions, sam-opportunities).
    _join("sam_exclusion_observations", "snapshot_id", "sam_exclusion_snapshots", "snapshot_id",
          1, 0, "complete",
          f"Each SAM exclusion observation belongs to its captured public snapshot. {_SS1Z3L}",
          expected_cardinality="one"),
    _join("sam_exclusion_observations", "uei", "sam_entities", "uei",
          38_450, 38_361, "scope",
          "Active public SAM entity registrations matched by literal 12-char UEI (89 excluded UEIs matched). "
          "Raw CSV exports encode absent UEIs as empty string; nonempty normalization excludes blank sentinels "
          f"without mutating literal columns. {_SS1Z3L}",
          expected_cardinality="many", child_transforms="nonempty", parent_transforms="nonempty"),
    _join("sam_exclusion_observations", "uei", "usaspending_recipients", "uei",
          38_450, 38_421, "scope",
          "Trailing-12-month USAspending recipients matched by literal UEI (29 excluded UEIs matched live). "
          "Most excluded entities have no recent federal award; nonempty normalization excludes blank raw strings. "
          + _SS1Z3L,
          expected_cardinality="many", child_transforms="nonempty", parent_transforms="nonempty"),
    _join("sam_exclusion_observations", "cage_code", "sam_entities", "cage_code",
          384, 327, "scope",
          "Active SAM registrations matched by 5-char CAGE code (57 of 384 excluded CAGE codes matched). "
          f"nonempty normalization excludes blank raw strings without mutating columns. {_SS1Z3L}",
          expected_cardinality="many", child_transforms="nonempty", parent_transforms="nonempty"),
    _join("sam_exclusion_observations", "npi", "cms_medicare_provider", "npi",
          5_109, 5_031, "scope",
          "CMS Medicare Part B physician and supplier summary matched by 10-digit NPI (78 of 5,109 excluded NPIs matched). "
          f"nonempty normalization excludes blank raw strings; parent NPI is unique in the published year. {_SS1Z3L}",
          expected_cardinality="one", child_transforms="nonempty", parent_transforms="nonempty"),
    _join("sam_exclusion_observations", "npi", "cms_open_payments_summaries", "npi",
          5_109, 4_919, "scope",
          "Match CMS Open Payments summaries by 10-digit NPI (190 of 5,109 excluded NPIs matched). "
          "Trim both columns and exclude blank NPIs before joining. An empty string on either side identifies "
          f"no provider. Non-empty parent NPIs are unique in the published summary. {_SS1Z3L}",
          expected_cardinality="one", child_transforms="nonempty", parent_transforms="nonempty"),
    _join("sam_opportunity_observations", "snapshot_id", "sam_opportunity_snapshots", "snapshot_id",
          1, 0, "complete",
          f"Each SAM contract opportunity observation belongs to its captured snapshot. {_SS1Z3L}",
          expected_cardinality="one"),

    # Cluster 2: Healthcare payments, providers, drugs & hospitals (all 6 cms-* families + hospital-cost-reports).
    _join("cms_part_b_manufacturer_associations", ("hcpcs_code", "benefit_year"),
          "cms_part_b_drug_spending", ("hcpcs_code", "benefit_year"),
          799, 0, "complete",
          "Every Part B manufacturer association resolves 100% to its HCPCS spending row for the same benefit year "
          f"(799 of 799 HCPCS-year keys, 1:1 parent). {_SS1Z3L}",
          expected_cardinality="one"),
    _join("cms_part_b_drug_use_information", ("hcpcs_code", "benefit_year"),
          "cms_part_b_drug_spending", ("hcpcs_code", "benefit_year"),
          799, 0, "complete",
          "Every Part B drug-use note resolves 100% to its HCPCS spending row for the same benefit year "
          f"(799 of 799 HCPCS-year keys, 1:1 parent). {_SS1Z3L}",
          expected_cardinality="one"),
    _join("cms_part_b_manufacturer_associations", ("brand_name", "generic_name", "manufacturer_name", "benefit_year"),
          "cms_part_d_drug_spending", ("brand_name", "generic_name", "manufacturer_name", "benefit_year"),
          3_268, 2_590, "scope",
          "Part B drug-manufacturer pairs also billed under Medicare Part D in the same benefit year (678 of 3,268 keys matched; "
          "inpatient or physician-administered Part B drugs without Part D claims remain unjoined). "
          f"nonempty excludes blank text sentinels while preserving literal names. {_SS1Z3L}",
          expected_cardinality="one",
          child_transforms=("nonempty", "nonempty", "nonempty", "identity"),
          parent_transforms=("nonempty", "nonempty", "nonempty", "identity")),
    _join("cms_part_b_manufacturer_associations", ("brand_name", "generic_name", "manufacturer_name", "benefit_year"),
          "cms_medicaid_drug_spending", ("brand_name", "generic_name", "manufacturer_name", "benefit_year"),
          3_268, 2_255, "scope",
          "Part B drug-manufacturer pairs also billed under Medicaid in the same benefit year (1,013 of 3,268 keys matched). "
          f"nonempty excludes blank text sentinels while preserving literal names. {_SS1Z3L}",
          expected_cardinality="one",
          child_transforms=("nonempty", "nonempty", "nonempty", "identity"),
          parent_transforms=("nonempty", "nonempty", "nonempty", "identity")),
    _join("cms_part_d_drug_spending", ("brand_name", "generic_name", "manufacturer_name", "benefit_year"),
          "cms_medicaid_drug_spending", ("brand_name", "generic_name", "manufacturer_name", "benefit_year"),
          14_536, 2_131, "scope",
          "Medicare Part D drug-manufacturer rows matched to Medicaid drug spending for the same benefit year "
          f"(12,405 of 14,536 keys = 85.34%, 1:1 parent). {_SS1Z3L}",
          expected_cardinality="one"),
    _join("cms_part_b_drug_spending", ("brand_name", "generic_name", "benefit_year"),
          "cms_part_d_drug_spending", ("brand_name", "generic_name", "benefit_year"),
          799, 587, "scope",
          "Direct Part B to Part D drug spending link on brand, generic, and benefit year (212 of 799 keys matched; "
          "Part B includes footnote asterisks on some brand names and many Part B infusions are absent from Part D). "
          f"Use cms_part_b_manufacturer_associations for manufacturer-qualified matching. {_SS1Z3L}",
          expected_cardinality="many"),
    _join("cms_open_payments_summaries", "npi", "cms_medicare_provider", "npi",
          991_167, 383_991, "scope",
          "CMS Open Payments recipients with a 10-digit NPI matched to Medicare Part B provider spending summaries "
          "(607,176 of 991,167 distinct non-empty NPIs = 61.26%, 1:1 parent; non-Medicare practitioners and non-participating "
          f"recipients stay unjoined). nonempty normalization excludes blank NPIs. {_SS1Z3L}",
          expected_cardinality="one", child_transforms="nonempty", parent_transforms="nonempty"),
    _join("cms_open_payments_summaries", "native_id", "hospital_cost_reports", "ccn",
          1_308, 804, "scope",
          "Teaching hospital rows in CMS Open Payments (scoped via child_filter aggregation_level='hospitals' and "
          "recipient_type='Covered Recipient Teaching Hospital', excluding the 124 state-aggregate rows) carry the "
          "6-digit CMS Certification Number (CCN) in native_id, matching 504 of 1,308 teaching hospitals (38.5321%) "
          "in the published hospital_cost_reports cohort without colliding with physician Profile IDs or state summaries. "
          "Measured 2026-12-30; receipt docs/evidence/join-usaspending-open-payments-2026-12-30.json.",
          expected_cardinality="many",
          child_filter=(
              ("aggregation_level", "hospitals"),
              ("recipient_type", "Covered Recipient Teaching Hospital"),
          )),
    _join("hospital_cost_report_measures", "report_id", "hospital_cost_reports", "report_id",
          2_325, 0, "complete",
          f"Each derived HCRIS hospital cost measure belongs to its parent cost report (2,325 of 2,325 reports, 1:1). {_SS1Z3L}",
          expected_cardinality="one"),
    _join("hospital_cost_report_cells", "report_id", "hospital_cost_reports", "report_id",
          2_325, 0, "complete",
          f"Each raw HCRIS worksheet cell belongs to its parent cost report (2,325 of 2,325 reports, 1:1). {_SS1Z3L}",
          expected_cardinality="one"),

    # Cluster 3: Nonprofit & political tax flow (irs-eo-bmf <-> irs-form990 <-> irs-527 + FEC via EAIN).
    _join("irs_eo_bmf", "source_region", "irs_eo_bmf_region_files", "source_region",
          4, 0, "complete",
          "Each IRS exempt organization roster row links 1:1 to its regional source file inventory record "
          "(ss-wwzr: live-verified 4 of 4 regions across 1,990,059 rows on R2, 2026-12-14; "
          "docs/evidence/join-irs-eo-bmf-2026-12-14.json).",
          expected_cardinality="one"),
    _join("irs_eo_bmf", "ein", "irs990_filings", "ein",
          1_990_059, 1_586_254, "scope",
          "Current IRS exempt organizations linked to their Form 990 filings by nine-digit EIN "
          "(ss-wwzr: live-verified 403,805 of 1,990,059 roster EINs and 91.38% of live Form 990 filer EINs "
          "on R2, 2026-12-14; Form 990-EZ, 990-PF, 990-N, and non-filing exempt entities stay unjoined; "
          "hyphenless_ein normalization keeps raw columns untouched; docs/evidence/join-irs-eo-bmf-2026-12-14.json).",
          expected_cardinality="many", child_transforms="hyphenless_ein", parent_transforms="hyphenless_ein"),
    _join("irs_eo_bmf", "ein", "irs990_grants", "recipient_ein",
          1_990_059, 1_597_616, "scope",
          "Current IRS exempt organizations linked to Form 990 Schedule I domestic grant receipts by EIN "
          "(ss-wwzr: live-verified 392,443 of 1,990,059 roster EINs and 59.51% of Schedule I grant recipient EINs "
          "on R2, 2026-12-14; hyphenless_ein normalization keeps raw columns untouched; "
          "docs/evidence/join-irs-eo-bmf-2026-12-14.json).",
          expected_cardinality="many", child_transforms="hyphenless_ein", parent_transforms="hyphenless_ein"),
    _join("irs_eo_bmf", "ein", "irs527_form8871", "ein",
          1_990_059, 1_989_799, "scope",
          "Current IRS exempt organizations that also registered as Section 527 political organizations on Form 8871 "
          "(ss-wwzr: live-verified 260 of 1,990,059 roster EINs on R2, 2026-12-14; hyphenless_ein "
          "normalization keeps raw columns untouched; docs/evidence/join-irs-eo-bmf-2026-12-14.json).",
          expected_cardinality="many", child_transforms="hyphenless_ein", parent_transforms="hyphenless_ein"),
    _join("irs527_form8871", "ein", "irs990_filings", "ein",
          59_746, 59_613, "scope",
          "IRS Section 527 political organizations (Form 8871) that also filed Form 990 (133 distinct EINs matched). "
          "Uses hyphenless_ein normalization (replace hyphens and trim whitespace) so literal raw columns stay unchanged "
          f"if any future edition formats EINs with hyphens. {_SS1Z3L}",
          expected_cardinality="many", child_transforms="hyphenless_ein", parent_transforms="hyphenless_ein"),
    _join("irs527_form8872", "ein", "irs990_filings", "ein",
          4_259, 4_250, "scope",
          "IRS Section 527 periodic filers (Form 8872) that also filed Form 990 (9 distinct EINs matched). "
          f"Uses hyphenless_ein normalization without mutating raw columns. {_SS1Z3L}",
          expected_cardinality="many", child_transforms="hyphenless_ein", parent_transforms="hyphenless_ein"),
    _join("irs527_form8871", "ein", "irs990_grants", "recipient_ein",
          59_746, 58_504, "scope",
          "IRS Section 527 political organizations that received Form 990 Schedule I grants (1,242 distinct EINs matched "
          "across 2,516 Form 8871 rows). Uses hyphenless_ein normalization without mutating raw columns. " + _SS1Z3L,
          expected_cardinality="many", child_transforms="hyphenless_ein", parent_transforms="hyphenless_ein"),
    _join("irs527_eains", "election_authority_id_number", "fec_committees", "committee_id",
          11_228, 10_334, "scope",
          "Federal Section 527 Election Authority IDs matched to OpenFEC committee_id (894 of 11,228 distinct non-empty "
          "EAINs matched, 1:1 parent; state-issued election IDs and free-text placeholders like 'not received yet' stay "
          f"unjoined). upper normalization trims ASCII whitespace (including tabs/newlines) and normalizes case without mutating raw text. {_SS1Z3L}",
          expected_cardinality="one", child_transforms="upper", parent_transforms="upper"),
    _join("irs527_contributions", "form_id_number", "irs527_form8872", "form_id_number",
          33_634, 0, "complete",
          f"Every IRS 527 Schedule A contribution belongs to its parent Form 8872 filing (33,634 of 33,634, 1:1). {_SS1Z3L}",
          expected_cardinality="one"),
    _join("irs527_expenditures", "form_id_number", "irs527_form8872", "form_id_number",
          41_407, 0, "complete",
          f"Every IRS 527 Schedule B expenditure belongs to its parent Form 8872 filing (41,407 of 41,407, 1:1). {_SS1Z3L}",
          expected_cardinality="one"),
    _join("irs527_directors", "form_id_number", "irs527_form8871", "form_id_number",
          78_790, 114, "scope",
          "IRS 527 Form 8871 director rows matched to their Form 8871 header (78,676 of 78,790 = 99.86%, 1:1; "
          f"114 orphan form IDs appear in the raw IRS flat file without a matching header line). {_SS1Z3L}",
          expected_cardinality="one"),
    _join("irs527_eains", "form_id_number", "irs527_form8871", "form_id_number",
          17_434, 13, "scope",
          "IRS 527 EAIN rows matched to their Form 8871 header (17,421 of 17,434 = 99.93%, 1:1; 13 raw flat-file "
          f"orphans lack a header row). {_SS1Z3L}",
          expected_cardinality="one"),
    _join("irs527_related_entities", "form_id_number", "irs527_form8871", "form_id_number",
          16_765, 16, "scope",
          "IRS 527 related-entity rows matched to their Form 8871 header (16,749 of 16,765 = 99.90%, 1:1; 16 raw "
          f"flat-file orphans lack a header row). {_SS1Z3L}",
          expected_cardinality="one"),
    _join("irs527_form8872", "ein", "irs527_form8871", "ein",
          4_259, 214, "scope",
          "IRS 527 Form 8872 periodic filers linked to Form 8871 registration notices by EIN (4,045 of 4,259 = 94.98%). "
          "Many-to-many fanout: irs527_form8871 retains historical notices and amendments with no latest-row flag "
          "(measured 2026-12-03: 9,947 duplicate EINs, max 34 matched notices per EIN, 185,235 inner-join rows); "
          "deduplicate irs527_form8871 per EIN and filter irs527_form8872 WHERE is_latest_amendment before joining. "
          f"Uses hyphenless_ein normalization without mutating raw columns. {_SS1Z3L}",
          expected_cardinality="many", child_transforms="hyphenless_ein", parent_transforms="hyphenless_ein"),

    # Cluster 4: Rulemaking, executive orders & CFR (oira-reviews, oira-meetings, executive-orders,
    # federal-register-typed, federal-register-bodies, cfr-sections, house-communications).
    _join("oira_reviews", "rin", "unified_agenda", "rin",
          26_134, 15_734, "scope",
          "OIRA regulatory reviews matched to Unified Agenda editions by RIN (10,400 of 26,134 RINs = 39.79%; "
          "historical pre-1995 reviews and Y-series or Z-series placeholder RINs do not appear in Unified Agenda editions). "
          + _SS1Z3L,
          expected_cardinality="many"),
    _join("oira_reviews", "rin", "federal_register", "rin",
          26_134, 15_921, "scope",
          "OIRA regulatory reviews matched to published Federal Register documents by RIN (10,213 of 26,134 RINs = 39.08%; "
          f"withdrawn, pre-1994, or unpublished rules have no Federal Register match). {_SS1Z3L}",
          expected_cardinality="many"),
    _join("oira_meetings", "rin", "oira_reviews", "rin",
          214, 0, "complete",
          f"Every EO 12866 OIRA stakeholder meeting resolves 100% to its reviewed RIN in oira_reviews (214 of 214). {_SS1Z3L}",
          expected_cardinality="many"),
    _join("oira_meetings", "rin", "unified_agenda", "rin",
          214, 12, "scope",
          "EO 12866 OIRA meetings matched to Unified Agenda editions by RIN (202 of 214 = 94.39%; 12 Z-series or newly "
          f"opened RINs are not yet in a published Unified Agenda edition). {_SS1Z3L}",
          expected_cardinality="many"),
    _join("oira_meetings", "rin", "federal_register", "rin",
          214, 26, "scope",
          "EO 12866 OIRA meetings matched to Federal Register publications by RIN (188 of 214 = 87.85%; pending or "
          f"withdrawn reviews have not yet published in the Federal Register). {_SS1Z3L}",
          expected_cardinality="many"),
    _join("house_communications", "rin", "unified_agenda", "rin",
          1_145, 112, "scope",
          "Congressional Review Act executive communications carrying a scalar RIN matched to Unified Agenda editions "
          f"(1,033 of 1,145 = 90.22%). {_SS1Z3L}",
          expected_cardinality="many"),
    _join("executive_order_observations", ("document_number", "publication_date"),
          "federal_register_documents", ("document_number", "publication_date"),
          1_575, 0, "complete",
          "Every published executive order observation resolves 100% to its dated Federal Register typed document "
          f"(1,575 of 1,575, 1:1). {_SS1Z3L}",
          expected_cardinality="one"),
    _join("executive_order_observations", ("document_number", "publication_date"),
          "federal_register", ("document_number", "publication_date"),
          1_575, 0, "complete",
          "Every executive order observation resolves 100% to its dated federal_register record (1,575 of 1,575, 1:1). "
          f"cast_varchar aligns DATE publication_date with ISO-8601 VARCHAR without mutating raw columns. {_SS1Z3L}",
          expected_cardinality="one",
          child_transforms=("identity", "cast_varchar"), parent_transforms=("identity", "cast_varchar")),
    _join("executive_order_observations", ("document_number", "publication_date"),
          "federal_register_agencies", ("document_number", "publication_date"),
          1_575, 3, "scope",
          "Executive order observations matched to Federal Register agency attribution rows on (document_number, "
          f"publication_date) (1,572 of 1,575 = 99.81%; 3 older orders carry no agency child entry). {_SS1Z3L}",
          expected_cardinality="many"),
    _join("federal_register_document_bodies", ("document_number", "publication_date"),
          "federal_register_documents", ("document_number", "publication_date"),
          3_011, 0, "complete",
          "Every captured Federal Register document body resolves 100% to its dated typed document metadata row "
          f"(3,011 of 3,011, 1:1). {_SS1Z3L}",
          expected_cardinality="one"),
    _join("federal_register_documents", ("document_number", "publication_date"),
          "federal_register", ("document_number", "publication_date"),
          1_013_885, 0, "complete",
          "Layer 1 typed Federal Register documents align 100% 1:1 with the legacy federal_register mirror on "
          f"(document_number, publication_date). cast_varchar aligns DATE and ISO-8601 VARCHAR cleanly. {_SS1Z3L}",
          expected_cardinality="one",
          child_transforms=("identity", "cast_varchar"), parent_transforms=("identity", "cast_varchar")),
    _join("federal_register_cfr_references", ("title", "part"), "cfr_sections", ("title", "part"),
          9_342, 2_063, "scope",
          "Federal Register CFR citations matched to cfr_sections on (title, part) (7,279 of 9,342 keys = 77.92%; "
          "removed, redesignated, or proposed parts absent from current 2025-2026 eCFR editions remain unjoined). "
          f"cast_varchar aligns BIGINT title with VARCHAR title without mutating raw columns. {_SS1Z3L}",
          expected_cardinality="many",
          child_transforms=("cast_varchar", "identity"), parent_transforms=("cast_varchar", "identity")),
    _join("federal_register_docket_candidates", "docket_id", "dockets", "docket_id",
          154_408, 72_180, "scope",
          "Normalized Federal Register docket candidates matched against Regulations.gov dockets (82,228 of 154,408 "
          f"distinct docket IDs = 53.25%, 1:1 parent; agency-internal non-Regulations.gov docket IDs stay unjoined). {_SS1Z3L}",
          expected_cardinality="one"),

    # Cluster 5: Federal footprint & district geography (gsa-iolp, sam-entities, census-acs, members, fec-election-results).
    _join("gsa_iolp_leases", ("snapshot_id", "location_code"), "gsa_iolp_properties", ("snapshot_id", "location_code"),
          6_078, 0, "complete",
          f"Every GSA IOLP lease resolves 100% to its same-snapshot property location (6,078 of 6,078, 1:1). {_SS1Z3L}",
          expected_cardinality="one"),
    _join("gsa_iolp_leases", "snapshot_id", "gsa_iolp_snapshots", "snapshot_id",
          1, 0, "complete",
          f"Each GSA IOLP lease belongs to its captured dataset snapshot. {_SS1Z3L}",
          expected_cardinality="one"),
    _join("gsa_iolp_properties", "snapshot_id", "gsa_iolp_snapshots", "snapshot_id",
          1, 0, "complete",
          f"Each GSA IOLP property belongs to its captured dataset snapshot. {_SS1Z3L}",
          expected_cardinality="one"),
    _join("gsa_iolp_leases", "congressional_district",
          "census_acs_congressional_district_observations", "district_geoid",
          439, 4, "scope",
          "GSA IOLP leases store 4-digit Census district GEOIDs (2-digit FIPS state + 2-digit district) matching "
          "census_acs_congressional_district_observations.district_geoid directly (435 of 439 = 99.09%; the 4 missing "
          f"GEOIDs 6098, 6698, 6998, 7898 are island territories outside the 52-jurisdiction ACS baseline). {_SS1Z3L}",
          expected_cardinality="many"),
    _join("gsa_iolp_properties", "congressional_district",
          "census_acs_congressional_district_observations", "district_geoid",
          439, 4, "scope",
          "GSA IOLP properties match Census ACS congressional districts directly on 4-digit district_geoid "
          f"(435 of 439 = 99.09%; 4 island territories outside the 52-jurisdiction ACS baseline). {_SS1Z3L}",
          expected_cardinality="many"),
    _join("gsa_iolp_leases", ("state", "congressional_district"), "fec_election_results", ("state", "district"),
          439, 6, "scope",
          "GSA IOLP lease districts matched to FEC federal election results on (state, 2-digit district) "
          "(433 of 439 = 98.63%; 6 non-voting territory or DC 98 delegate codes remain unjoined). "
          f"geoid_district2 extracts the 2-digit district from GSA GEOIDs without mutating raw columns. {_SS1Z3L}",
          expected_cardinality="many",
          child_transforms=("upper", "geoid_district2"), parent_transforms=("upper", "nonempty")),
    _join("gsa_iolp_leases", ("state", "congressional_district"),
          "members", ("current_term_state", "current_term_district"),
          439, 6, "scope",
          "GSA IOLP lease districts matched to Congressional member districts (433 of 439 = 98.63%; 6 territory or DC "
          "98 delegate codes remain unjoined). geoid_district_unpadded and district_unpadded align 4-digit GEOIDs with "
          f"members unpadded district integers without mutating raw columns. {_SS1Z3L}",
          expected_cardinality="many",
          child_transforms=("upper", "geoid_district_unpadded"), parent_transforms=("upper", "district_unpadded")),

    # Cluster 6: Lobbying & foreign influence (lobbying-filings, lobbying-quarterly-profiles, sector-comparisons, fara).
    _join("lobbying_quarterly_profiles", "selected_filing_uuid", "lobbying_filings", "filing_uuid",
          95_910, 0, "complete",
          f"Every quarterly lobbying profile points to its exact selected LDA filing (95,910 of 95,910, 1:1). {_SS1Z3L}",
          expected_cardinality="one"),
    _join("lobbying_quarterly_profiles", "registrant_id", "lobbying_registrants", "registrant_id",
          5_473, 0, "complete",
          f"Every quarterly lobbying profile resolves to its LDA registrant profile (5,473 of 5,473, 1:1). {_SS1Z3L}",
          expected_cardinality="one"),
    _join("lobbying_quarterly_profiles", "client_id", "lobbying_clients", "client_id",
          28_278, 0, "complete",
          f"Every quarterly lobbying profile resolves to its LDA client profile (28,278 of 28,278, 1:1). {_SS1Z3L}",
          expected_cardinality="one"),
    _join("lobbying_issue_financial_observations", "profile_id", "lobbying_quarterly_profiles", "profile_id",
          84_128, 0, "complete",
          "Every sector-comparison lobbying issue observation resolves to its parent quarterly profile "
          f"(84,128 of 84,128, 1:1). {_SS1Z3L}",
          expected_cardinality="one"),
    _join("lobbying_issue_financial_observations", "filing_uuid", "lobbying_filings", "filing_uuid",
          84_128, 0, "complete",
          "Every sector-comparison lobbying issue observation resolves directly to its underlying LDA filing "
          f"(84,128 of 84,128, 1:1). {_SS1Z3L}",
          expected_cardinality="one"),
    _join("sector_classification_evidence", "native_entity_id", "fec_committees", "committee_id",
          2, 0, "complete",
          "FEC committee rows in sector_classification_evidence (scoped via child_filter source_namespace='fec_committee') "
          f"resolve 100% to OpenFEC committee_id (2 of 2, 1:1). {_SS1Z3L}",
          expected_cardinality="one", child_filter=(("source_namespace", "fec_committee"),)),
    _join("fara_filings", "registration_number", "fara_registrants", "registration_number",
          3_906, 0, "complete",
          "Each filing links to its registrant by registration number. The Justice Department sometimes publishes "
          "multiple observations for the same registration.",
          expected_cardinality="many"),
    _join("fara_filings", "foreign_principal_observation_id", "fara_foreign_principals", "source_record_id",
          5_035, 0, "complete",
          "Each filing with a foreign principal attribution links to the exact foreign principal observation.",
          expected_cardinality="one"),
    _join("fara_foreign_principals", "registration_number", "fara_registrants", "registration_number",
          7_103, 0, "complete",
          "Each foreign principal links to its registrant by registration number. The Justice Department sometimes "
          "publishes multiple observations for the same registration.",
          expected_cardinality="many"),
    _join("fara_short_forms", "registration_number", "fara_registrants", "registration_number",
          5_287, 0, "complete",
          "Each short-form agent links to the registrant they represent. The Justice Department sometimes publishes "
          "multiple observations for the same registration.",
          expected_cardinality="many"),
    _join("fara_foreign_principals", "country", "lobbying_foreign_entities", "country_display",
          265, 128, "scope",
          "Match country names in Foreign Agents Registration Act records to foreign-entity disclosures under the "
          "Lobbying Disclosure Act. Use UPPER(TRIM(...)) on both columns and skip blanks. This many-to-many "
          "comparison groups records by country and does not identify a common principal or entity.",
          expected_cardinality="many", child_transforms="upper", parent_transforms="upper"),

    # Cluster 7: Campaign finance & election outcomes (fec-election-results, fec-research-profiles, fec-query,
    # fec-candidate-history, fec-committees, fec-committee-history, members).
    _join("fec_election_results", ("candidate_id", "source_cycle"), "fec_candidate_history", ("candidate_id", "cycle"),
          11_052, 196, "scope",
          "Cycle-scoped FEC election results matched 1:1 to fec_candidate_history on (candidate_id, cycle) "
          "(10,856 of 11,052 = 98.23%, 1:1 parent; 196 write-in or minor-ballot IDs absent from the bulk candidate "
          f"master for that cycle). {_SS1Z3L}",
          expected_cardinality="one"),
    _join("fec_election_results", "candidate_id", "fec_candidate_history", "candidate_id",
          8_825, 118, "scope",
          "FEC election results matched to candidate master history across all cycles (8,707 of 8,825 = 98.66%; "
          f"use the composite (candidate_id, source_cycle) join for 1:1 cycle lookup). {_SS1Z3L}",
          expected_cardinality="many"),
    _join("fec_election_results", ("state", "district"), "members", ("current_term_state", "current_term_district"),
          608, 159, "scope",
          "House district rows in FEC election results matched to member districts (449 of 608 keys = 73.85%; "
          "Senate, Presidential, and statewide H aggregate codes have no House district row). district_unpadded aligns "
          f"2-digit FEC districts with unpadded member district strings without mutating raw columns. {_SS1Z3L}",
          expected_cardinality="many",
          child_transforms=("upper", "district_unpadded"), parent_transforms=("upper", "district_unpadded")),
    _join("fec_committee_relationship_profiles", "committee_id", "fec_committees", "committee_id",
          27_763, 0, "complete",
          f"Every FEC committee relationship profile resolves 100% to OpenFEC fec_committees (27,763 of 27,763, 1:1). {_SS1Z3L}",
          expected_cardinality="one"),
    _join("fec_contribution_profiles", "committee_id", "fec_committees", "committee_id",
          9, 0, "complete",
          f"Every FEC contribution profile resolves 100% to OpenFEC fec_committees (9 of 9, 1:1). {_SS1Z3L}",
          expected_cardinality="one"),
    _join("fec_contribution_profiles", ("candidate_id", "source_cycle"),
          "fec_candidate_history", ("candidate_id", "cycle"),
          4, 0, "complete",
          f"Every candidate-linked FEC contribution profile resolves 100% 1:1 to fec_candidate_history (4 of 4). {_SS1Z3L}",
          expected_cardinality="one"),
    _join("fec_contribution_decisions", "profile_id", "fec_contribution_profiles", "profile_id",
          10, 0, "complete",
          f"Every FEC contribution decision belongs to its parent contribution profile (10 of 10, 1:1). {_SS1Z3L}",
          expected_cardinality="one"),
    _join("fec_contribution_decisions", "committee_id", "fec_committees", "committee_id",
          7, 0, "complete",
          f"Every FEC contribution decision resolves 100% to OpenFEC fec_committees (7 of 7, 1:1). {_SS1Z3L}",
          expected_cardinality="one"),
    _join("fec_outside_spending_profiles", ("candidate_id", "source_cycle"),
          "fec_candidate_history", ("candidate_id", "cycle"),
          50, 0, "complete",
          f"Every outside-spending profile resolves 100% 1:1 to fec_candidate_history on (candidate_id, cycle) (50 of 50). {_SS1Z3L}",
          expected_cardinality="one"),
    _join("fec_outside_spending_spenders", "profile_id", "fec_outside_spending_profiles", "profile_id",
          98, 0, "complete",
          f"Every outside-spending spender row belongs to its parent outside-spending profile (98 of 98, 1:1). {_SS1Z3L}",
          expected_cardinality="one"),
    _join("fec_outside_spending_spenders", "spender_id", "fec_committees", "committee_id",
          889, 0, "complete",
          f"Every outside-spending spender committee ID resolves 100% to OpenFEC fec_committees (889 of 889, 1:1). {_SS1Z3L}",
          expected_cardinality="one"),
    _join("fec_candidate_history", "principal_committee_id", "fec_committees", "committee_id",
          40_952, 141, "scope",
          "Candidate principal campaign committees matched to OpenFEC fec_committees (40,811 of 40,952 = 99.66%, 1:1; "
          f"141 older bulk-master committees are no longer served by the OpenFEC registry). {_SS1Z3L}",
          expected_cardinality="one"),
    _join("fec_committee_history", "candidate_id", "fec_candidate_history", "candidate_id",
          38_181, 38, "scope",
          "Committee master candidate links matched to fec_candidate_history (38,143 of 38,181 = 99.90%; 38 legacy "
          f"misplaced committee IDs or unlisted candidates remain unjoined). {_SS1Z3L}",
          expected_cardinality="many"),
    _join("fec_committee_observations", "committee_id", "fec_committees", "committee_id",
          27_554, 0, "complete",
          f"Every FEC committee observation in fec-query resolves 100% to OpenFEC fec_committees (27,554 of 27,554, 1:1). {_SS1Z3L}",
          expected_cardinality="one"),
    _join("fec_filings", "reporting_committee_id", "fec_committees", "committee_id",
          30, 2, "scope",
          "FEC filings matched to OpenFEC fec_committees by reporting_committee_id (28 of 30 = 93.33%, 1:1; "
          f"2 non-committee or unindexed filer IDs remain unjoined). {_SS1Z3L}",
          expected_cardinality="one"),
    _join("fec_independent_expenditures", "reporting_committee_id", "fec_committees", "committee_id",
          49, 0, "complete",
          f"Every independent expenditure reporting committee resolves 100% to OpenFEC fec_committees (49 of 49, 1:1). {_SS1Z3L}",
          expected_cardinality="one"),
    _join("fec_independent_expenditures", "candidate_id", "fec_candidate_history", "candidate_id",
          790, 41, "scope",
          "Independent expenditure target candidates matched to fec_candidate_history (749 of 790 = 94.81%; "
          "nonempty excludes blank-string candidate_id sentinels without mutating raw columns, leaving 41 state-level, "
          f"malformed, or unlisted candidate IDs unjoined). {_SS1Z3L}",
          expected_cardinality="many", child_transforms="nonempty", parent_transforms="nonempty"),

    # Cluster 8: Legislative, oversight, identity, disclosures & spending/grants bridges.
    _join("table3_records", ("act_key", "usc_title", "usc_section_key", "usc_place"),
          "table3_historical_records", ("act_key", "usc_title", "usc_section_key", "usc_place"),
          2_225, 0, "complete",
          "Every current OLRC Table III record resolves 100% into table3_historical_records on (act_key, usc_title, "
          f"usc_section_key, usc_place) (2,225 of 2,225 keys). {_SS1Z3L}",
          expected_cardinality="many"),
    _join("laws", "law_number", "table3_historical_records", "act_key",
          149, 109, "scope",
          "Published Public Laws matched to OLRC historical Table III classifications by law_number = act_key "
          "(40 of 149 = 26.85%; OLRC Table III lags recent 119th Congress enactments, matching all 40 held acts). "
          + _SS1Z3L,
          expected_cardinality="many"),
    _join("statute_compilation_sections", "compilation_id", "statute_compilations", "compilation_id",
          2_712, 0, "complete",
          "Each compiled statute section links to its parent compilation.",
          expected_cardinality="one"),
    _join("statute_compilations", "congress", "congress_sessions", "congress",
          71, 0, "complete",
          "Each compilation with a known enacting Congress links to that Congress's session records. The two tables "
          "store the Congress number in different types, so the join compares it as text.",
          expected_cardinality="many", child_transforms="cast_varchar", parent_transforms="cast_varchar"),
    _join("statute_compilations", "enacted_law_number", "table3_historical_records", "act_key",
          2_253, 242, "scope",
          "Match the public law that enacted each compilation to its U.S. Code classification records in Table III. "
          "Table III covers laws with classification records, and earlier chapter citations have no public law "
          "number here.",
          expected_cardinality="many"),
    _join("statute_compilations", "current_through_law_number", "table3_historical_records", "act_key",
          1_676, 260, "scope",
          "Match the latest amending public law recorded for each compilation to its U.S. Code classification "
          "records in Table III. Some amending laws have no classification in the published table.",
          expected_cardinality="many", rolling=True),
    _join("statute_compilations", "enacted_law_id", "laws", "law_id",
          2_253, 983, "scope",
          "Match the public law that enacted each compilation to the published laws table, which covers the 113th "
          "through 119th Congresses.",
          expected_cardinality="one"),
    _join("statute_compilations", "current_through_law_id", "laws", "law_id",
          1_676, 453, "scope",
          "Match the latest amending public law recorded for each compilation to the published laws table, which "
          "covers the 113th through 119th Congresses.",
          expected_cardinality="one", rolling=True),
    _join("table3_historical_records", "congress", "congress_sessions", "congress",
          119, 0, "complete",
          "All 119 Congresses in historical OLRC Table III resolve 100% to congress_sessions. cast_varchar aligns "
          f"VARCHAR congress with INTEGER congress without mutating raw columns. {_SS1Z3L}",
          expected_cardinality="many", child_transforms="cast_varchar", parent_transforms="cast_varchar"),
    _join("congress_party_control", "congress", "congress_sessions", "congress",
          119, 0, "complete",
          f"All 119 Congresses in congress_party_control resolve 100% to congress_sessions. {_SS1Z3L}",
          expected_cardinality="many"),
    _join("congress_bills", "congress", "congress_sessions", "congress",
          74, 0, "complete",
          "Every Congress represented in congress_bills resolves 100% to congress_sessions (74 of 74). "
          f"cast_varchar aligns VARCHAR and INTEGER congress without mutating raw columns. {_SS1Z3L}",
          expected_cardinality="many", child_transforms="cast_varchar", parent_transforms="cast_varchar"),
    _join("roll_call_votes", ("congress", "session"), "congress_sessions", ("congress", "session"),
          37, 0, "complete",
          "Every roll-call vote (congress, session) pair resolves 100% 1:1 to congress_sessions (37 of 37). "
          f"cast_varchar aligns VARCHAR and INTEGER congress without mutating raw columns. {_SS1Z3L}",
          expected_cardinality="one",
          child_transforms=("cast_varchar", "cast_varchar"), parent_transforms=("cast_varchar", "cast_varchar")),
    _join("administration_policy_bill_links", "statement_id", "administration_policy_statements", "statement_id",
          5_659, 0, "complete",
          f"Every Statement of Administration Policy bill link resolves 100% to its parent statement (5,659 of 5,659, 1:1). {_SS1Z3L}",
          expected_cardinality="one"),
    _join("administration_policy_bill_links", "bill_id", "congress_bills", "bill_id",
          5_065, 22, "scope",
          "Statements of Administration Policy bill links matched to congress_bills (5,043 of 5,065 = 99.57%, 1:1; "
          f"22 missing bills are older 100th-Congress pre-backfill bills). {_SS1Z3L}",
          expected_cardinality="one"),
    _join("administration_policy_statements", "congress", "congress_sessions", "congress",
          21, 0, "complete",
          f"Every Congress in administration_policy_statements resolves 100% to congress_sessions (21 of 21). {_SS1Z3L}",
          expected_cardinality="many"),
    _join("house_disclosure_filings", "state_district",
          "census_acs_congressional_district_observations", "district_geoid",
          492, 57, "scope",
          "House financial disclosure filings matched to Census ACS congressional districts via deterministic "
          "postal_district_to_geoid normalization (e.g. OH01 -> 3901; 435 of 492 = 88.41%; 57 missing are historical "
          f"pre-redistricting or territory codes like CA53 or 0600). Literal raw state_district is preserved. {_SS1Z3L}",
          expected_cardinality="many", child_transforms="postal_district_to_geoid", parent_transforms="nonempty"),
    _join("house_disclosure_filings", "state_district", "gsa_iolp_leases", "congressional_district",
          492, 59, "scope",
          "House financial disclosure districts matched to GSA leased federal facilities via postal_district_to_geoid "
          f"normalization (433 of 492 = 88.01%). Literal raw columns are preserved. {_SS1Z3L}",
          expected_cardinality="many", child_transforms="postal_district_to_geoid", parent_transforms="nonempty"),
    _join("senate_disclosure_transactions", "report_id", "senate_disclosure_reports", "report_id",
          146, 0, "complete",
          "Every Senate Periodic Transaction Report transaction resolves 100% to its parent report (146 of 146, 1:1). "
          "Case-insensitive ticker links to SEC EDGAR issuers are exposed via the senate_disclosure_sec_issuers "
          f"MCP relationship view without mutating raw columns. {_SS1Z3L}",
          expected_cardinality="one"),
    _join("sec_reported_facts", ("cik", "accession"), "sec_filings", ("cik", "accession"),
          27, 12, "scope",
          "SEC reported XBRL facts matched to captured sec_filings by (cik, accession) (15 of 27 = 55.56%, 1:1; "
          f"12 newer filings in companyfacts fall outside the bounded sec_filings capture window). {_SS1Z3L}",
          expected_cardinality="one"),
    _join("person_identity_decisions", "external_native_id", "lobbying_activity_lobbyists", "lobbyist_id",
          1_408, 0, "complete",
          "Accepted person_identity_decisions (scoped via child_filter decision='accepted') linking congressional "
          "witnesses to LDA lobbying_activity_lobbyists via 'lda_lobbyist:<id>'; lda_lobbyist_id extracts only "
          "non-empty LDA lobbyist IDs (ignoring any future non-LDA external namespaces) and matches 1,408 of 1,408 "
          f"distinct lobbyist IDs (100%) without mutating raw columns. {_SS1Z3L}",
          expected_cardinality="many", child_filter=(("decision", "accepted"),),
          child_transforms="lda_lobbyist_id", parent_transforms="nonempty"),
    _join("usaspending_transactions", ("archive_sha256", "award_key"),
          "usaspending_awards", ("archive_sha256", "award_key"), 227, 0, "complete",
          "Each prime action belongs to one award summary in the same fiscal-year archive "
          f"(227 of 227 = 100%). {_SS1Z3L}",
          expected_cardinality="one"),
    _join("usaspending_subawards", ("parent_award_key", "awarding_agency_code"),
          "usaspending_awards", ("award_key", "awarding_agency_code"), 938, 146, "scope",
          "Link first-tier subawards to prime award summaries across fiscal years on "
          "(parent_award_key, awarding_agency_code) so subawards reach primes whose activity occurred in "
          "an earlier year. A prime award can appear in multiple fiscal-year archives, so this join can "
          "fan out (max multiplicity 2 on 2026-12-30); never sum prime amounts after a detail join. "
          "Measured 2026-12-30: 792 of 938 (84.4350%); receipt docs/evidence/join-usaspending-open-payments-2026-12-30.json.",
          expected_cardinality="many"),
    _join("usaspending_awards", "recipient_uei", "sam_entities", "uei", 52_989, 5_948, "scope",
          "USAspending award summaries matched to active SAM entity registrations by recipient_uei. "
          "Multiple award or SAM rows can share a UEI (max multiplicity 82 on 2026-12-30), and blank UEIs are "
          "treated as missing. Measured 2026-12-30: 47,041 of 52,989 (88.7750%); receipt "
          "docs/evidence/join-usaspending-open-payments-2026-12-30.json.",
          expected_cardinality="many", child_transforms="nonempty", parent_transforms="nonempty"),
    _join("usaspending_subawards", "subawardee_uei", "sam_entities", "uei", 7_120, 895, "scope",
          "USAspending first-tier subawards matched to active SAM entity registrations by subawardee_uei. "
          "Multiple subaward or SAM rows can share a UEI (max multiplicity 82 on 2026-12-30), and blank UEIs are "
          "treated as missing. Measured 2026-12-30: 6,225 of 7,120 (87.4298%); receipt "
          "docs/evidence/join-usaspending-open-payments-2026-12-30.json.",
          expected_cardinality="many", child_transforms="nonempty", parent_transforms="nonempty"),
    _join("usaspending_awards", "archive_sha256", "usaspending_archive_members", "archive_sha256",
          1, 0, "complete",
          f"The first selected archive had one CSV member. An archive can contain several members. {_SS1Z3L}",
          expected_cardinality="many"),
    _join("usaspending_transactions", "recipient_uei", "sam_entities", "uei",
          130, 3, "scope",
          "USAspending award transactions matched to active SAM entity registrations by recipient_uei "
          f"(127 of 130 = 97.69%). {_SS1Z3L}",
          expected_cardinality="many"),
    _join("usaspending_transactions", "recipient_uei", "usaspending_recipients", "uei",
          130, 39, "scope",
          "USAspending award transactions matched to trailing-12-month USAspending recipient summaries by recipient_uei "
          f"(91 of 130 = 70.00%; recipients outside the trailing-12-month window stay unjoined). {_SS1Z3L}",
          expected_cardinality="many"),
    _join("usaspending_awards", "awarding_agency_code", "cbo_spending_detail", "tin",
          1, 0, "complete",
          "USAspending 3-digit Treasury awarding_agency_code matched to the 3-digit Treasury Agency Identifier prefix "
          "of cbo_spending_detail.tin via tin_agency3 normalization (e.g. '513' -> '513-...', 1 of 1 agency code "
          f"matched to 99 CBO spending rows without mutating raw columns). {_SS1Z3L}",
          expected_cardinality="many", child_transforms="nonempty", parent_transforms="tin_agency3"),
    _join("cbo_spending_detail", "publication_id", "cbo_data_snapshots", "publication_id",
          1, 0, "complete",
          f"CBO spending detail rows resolve 100% to their CBO data publication snapshot (1 of 1). {_SS1Z3L}",
          expected_cardinality="many"),
    _join("crs_report_files", "report_id", "crs_reports", "report_id",
          1, 0, "complete",
          f"Captured CRS report file observations resolve 100% to crs_reports on report_id (1 of 1). {_SS1Z3L}",
          expected_cardinality="many"),
    _join("house_financial_summary_pages", "source_file_id", "house_disbursement_pdf_pages", "source_file_id",
          68, 42, "scope",
          "House financial summary source PDFs matched to house_disbursement_pdf_pages by source_file_id "
          f"(26 of 68 = 38.24%; older or supplemental PDFs not parsed into disbursement pages stay unjoined). {_SS1Z3L}",
          expected_cardinality="many"),
    _join("house_mailing_summary_pages", "source_file_id", "house_disbursement_pdf_pages", "source_file_id",
          68, 42, "scope",
          "House mailing summary source PDFs matched to house_disbursement_pdf_pages by source_file_id "
          f"(26 of 68 = 38.24%). {_SS1Z3L}",
          expected_cardinality="many"),
    _join("house_allowance_summary_pages", "source_file_id", "house_disbursement_pdf_pages", "source_file_id",
          68, 42, "scope",
          "House allowance summary source PDFs matched to house_disbursement_pdf_pages by source_file_id "
          f"(26 of 68 = 38.24%). {_SS1Z3L}",
          expected_cardinality="many"),
    _join("house_allowance_formula_pages", "source_file_id", "house_disbursement_pdf_pages", "source_file_id",
          68, 42, "scope",
          "House allowance formula source PDFs matched to house_disbursement_pdf_pages by source_file_id "
          f"(26 of 68 = 38.24%). {_SS1Z3L}",
          expected_cardinality="many"),
    _join("treasury_statement_periods", "economic_fiscal_year", "cbo_eval_actuals", "fiscal_year",
          5, 1, "scope",
          "Monthly Treasury Statement fiscal years matched to CBO historical evaluation actuals (4 of 5 = 80.00%; "
          f"the latest in-progress fiscal year awaits CBO retrospective evaluation). {_SS1Z3L}",
          expected_cardinality="many"),
    # Intra-family FJC spine (cross-family fjc_judges <-> court_opinions preserved for T7 once judge IDs land).
    _join("fjc_appointments", "nid", "fjc_judges", "nid",
          4_077, 0, "complete",
          f"Every FJC judicial appointment resolves 100% to its judge profile on nid (4,077 of 4,077, 1:1). {_SS1Z3L}",
          expected_cardinality="one"),
    _join("fjc_service_terms", "nid", "fjc_judges", "nid",
          4_077, 0, "complete",
          f"Every FJC judicial service term resolves 100% to its judge profile on nid (4,077 of 4,077, 1:1). {_SS1Z3L}",
          expected_cardinality="one"),
    _join("fjc_appointments", "court_label_id", "fjc_courts", "court_label_id",
          159, 0, "complete",
          f"Every FJC appointment resolves 100% to its FJC court label (159 of 159, 1:1). {_SS1Z3L}",
          expected_cardinality="one"),
    _join("fjc_service_terms", "appointment_id", "fjc_appointments", "appointment_id",
          4_777, 0, "complete",
          f"Every FJC service term resolves 100% to its parent appointment (4,777 of 4,777, 1:1). {_SS1Z3L}",
          expected_cardinality="one"),
    # CourtListener 2026-09-30 small reference pack + Penn State / WashU SCDB (ss-balb).
    # All 34 joins (29 new-child + 5 existing-child -> new-parent) measured live against published R2 generations
    # on 2026-12-03 (receipt docs/evidence/join-courtlistener-scdb-2026-12-03.json).
    _join("court_people", "fjc_id", "fjc_judges", "jid_raw",
          3_711, 1, "scope",
          "Link CourtListener judges to the Federal Judicial Center's Article III judge records. Both sources use "
          "the same identifiers for older and newer appointments. Magistrate Judge Page Kelley is outside the "
          "Article III roster.",
          expected_cardinality="one"),
    _join("court_opinion_cluster_panels", "cluster_id", "court_opinion_clusters", "cluster_id",
          251_243, 0, "complete",
          "Each opinion panel membership links to its CourtListener opinion cluster.",
          expected_cardinality="one"),
    _join("court_courts", "parent_court_id", "court_courts", "court_id",
          128, 0, "complete",
          "Each court with a parent court identifier links to its parent in the CourtListener court directory.",
          expected_cardinality="one"),
    _join("court_courthouses", "court_id", "court_courts", "court_id",
          3_286, 0, "complete",
          "Each courthouse links to its court in the CourtListener directory.",
          expected_cardinality="one"),
    _join("court_people", "is_alias_of_id", "court_people", "person_id",
          361, 0, "complete",
          "Each judge alias links to the CourtListener person record it names.",
          expected_cardinality="one"),
    _join("court_people_positions", "person_id", "court_people", "person_id",
          15_613, 0, "complete",
          "Each judicial or career position links to the person who held it.",
          expected_cardinality="one"),
    _join("court_people_positions", "court_id", "court_courts", "court_id",
          1_033, 0, "complete",
          "Each position with a court identifier links to the CourtListener court directory.",
          expected_cardinality="one"),
    _join("court_people_positions", "school_id", "court_people_schools", "school_id",
          114, 0, "complete",
          "Each position with a school identifier links to the CourtListener school directory.",
          expected_cardinality="one"),
    _join("court_people_positions", "appointer_id", "court_people_positions", "position_id",
          152, 0, "complete",
          "Each position with an appointer identifier links to the position held by the person who made the "
          "appointment.",
          expected_cardinality="one"),
    _join("court_people_positions", "predecessor_id", "court_people", "person_id",
          139, 0, "complete",
          "Each position with a predecessor identifier links to the person who held the position before.",
          expected_cardinality="one"),
    _join("court_people_positions", "supervisor_id", "court_people", "person_id",
          130, 0, "complete",
          "Each position with a supervisor identifier links to that person's CourtListener record.",
          expected_cardinality="one"),
    _join("court_people_educations", "person_id", "court_people", "person_id",
          7_398, 0, "complete",
          "Each education record with a person identifier links to that person's CourtListener record.",
          expected_cardinality="one"),
    _join("court_people_educations", "school_id", "court_people_schools", "school_id",
          910, 0, "complete",
          "Each education record links to the CourtListener record for the school attended.",
          expected_cardinality="one"),
    _join("court_people_schools", "is_alias_of_id", "court_people_schools", "school_id",
          1_194, 0, "complete",
          "Each school alias links to the CourtListener school record it names.",
          expected_cardinality="one"),
    _join("court_people_political_affiliations", "person_id", "court_people", "person_id",
          7_226, 0, "complete",
          "Each political affiliation links to the person named in the record.",
          expected_cardinality="one"),
    _join("court_people_races", "person_id", "court_people", "person_id",
          6_521, 0, "complete",
          "Each race classification links to the person named in the record.",
          expected_cardinality="one"),
    _join("court_opinion_cluster_panels", "person_id", "court_people", "person_id",
          3_285, 0, "complete",
          "Each opinion panel membership links to the judge on the panel.",
          expected_cardinality="one"),
    _join("court_originating_court_information", "assigned_to_id", "court_people", "person_id",
          1_535, 0, "complete",
          "Each originating court record with an assigned judge identifier links to that judge.",
          expected_cardinality="one"),
    _join("court_originating_court_information", "ordering_judge_id", "court_people", "person_id",
          83, 0, "complete",
          "Each originating court record with an ordering judge identifier links to that judge.",
          expected_cardinality="one"),
    _join("court_financial_disclosures", "person_id", "court_people", "person_id",
          3_392, 0, "complete",
          "Each judicial financial disclosure links to the judge who filed it.",
          expected_cardinality="one"),
    _join("court_financial_disclosure_investments", "financial_disclosure_id", "court_financial_disclosures", "financial_disclosure_id",
          28_934, 0, "complete",
          "Each reported investment links to the judicial financial disclosure that lists it.",
          expected_cardinality="one"),
    _join("court_financial_disclosure_agreements", "financial_disclosure_id", "court_financial_disclosures", "financial_disclosure_id",
          6_854, 0, "complete",
          "Each reported agreement links to the judicial financial disclosure that lists it.",
          expected_cardinality="one"),
    _join("court_financial_disclosure_debts", "financial_disclosure_id", "court_financial_disclosures", "financial_disclosure_id",
          8_629, 0, "complete",
          "Each reported debt links to the judicial financial disclosure that lists it.",
          expected_cardinality="one"),
    _join("court_financial_disclosure_gifts", "financial_disclosure_id", "court_financial_disclosures", "financial_disclosure_id",
          1_432, 0, "complete",
          "Each reported gift links to the judicial financial disclosure that lists it.",
          expected_cardinality="one"),
    _join("court_financial_disclosure_non_investment_income", "financial_disclosure_id", "court_financial_disclosures", "financial_disclosure_id",
          9_836, 0, "complete",
          "Each reported item of non-investment income links to the judicial financial disclosure that lists it.",
          expected_cardinality="one"),
    _join("court_financial_disclosure_positions", "financial_disclosure_id", "court_financial_disclosures", "financial_disclosure_id",
          15_768, 0, "complete",
          "Each reported outside position links to the judicial financial disclosure that lists it.",
          expected_cardinality="one"),
    _join("court_financial_disclosure_reimbursements", "financial_disclosure_id", "court_financial_disclosures", "financial_disclosure_id",
          10_436, 0, "complete",
          "Each reported reimbursement links to the judicial financial disclosure that lists it.",
          expected_cardinality="one"),
    _join("court_financial_disclosure_spousal_income", "financial_disclosure_id", "court_financial_disclosures", "financial_disclosure_id",
          13_530, 0, "complete",
          "Each reported item of spousal income links to the judicial financial disclosure that lists it.",
          expected_cardinality="one"),
    _join("scdb_justice_votes", "case_id", "scdb_cases", "case_id",
          29_295, 25, "scope",
          "Link justice-level records to case-level records in the Supreme Court Database. All 25 unmatched case "
          "identifiers come from legacy records that mark the absence of a vote.",
          expected_cardinality="one"),
    _join("court_opinions", "author_id", "court_people", "person_id",
          6_583, 0, "complete",
          "Each CourtListener opinion with an author identifier links to that author's person record.",
          expected_cardinality="one"),
    _join("court_opinion_clusters", "scdb_id", "scdb_cases", "case_id",
          28_109, 0, "complete",
          "Link CourtListener Supreme Court opinion clusters to Supreme Court Database cases. Treat blank case "
          "identifiers as missing and preserve the published column values.",
          expected_cardinality="one", child_transforms="nonempty", parent_transforms="nonempty"),
    _join("court_opinion_clusters", "court_id", "court_courts", "court_id",
          2_213, 0, "complete",
          "Each opinion cluster with a court identifier links to the CourtListener court directory.",
          expected_cardinality="one"),
    _join("court_dockets", "court_id", "court_courts", "court_id",
          101, 0, "complete",
          "Each CourtListener docket links to the court that heard the case.",
          expected_cardinality="one"),
    _join("courtlistener_bankruptcy_dockets", "court_id", "court_courts", "court_id",
          99, 0, "complete",
          "Each archived CourtListener bankruptcy docket links to its court in the CourtListener court directory.",
          expected_cardinality="one"),
    # Offline tabular HUD-USPS and Census 119th CD geo-crosswalks joins (ss-5s7x, unmeasured until live R2 publish).
    _join("geo_cd119_ct_town_bridge", ("congress", "district_geoid", "county_geoid"),
          "geo_cd119_county", ("congress", "district_geoid", "county_geoid"), 0, 0, "unmeasured",
          "Connecticut town bridge rows aggregate into the corresponding (congress, district_geoid, county_geoid) 2022 Planning Region rows in geo_cd119_county.",
          expected_cardinality="one"),
    _join("geo_zip_cd119", "district_geoid", "geo_cd119_county", "district_geoid", 0, 0, "unmeasured",
          "Canonical RefSpec 119th congressional district GEOIDs in geo_zip_cd119 (after delegate 98 normalization; excluding null HUD unassigned or non-represented rows) match geo_cd119_county.district_geoid.",
          expected_cardinality="many"),
    _join("geo_zip_county", "county_geoid", "geo_cd119_county", "county_geoid", 0, 0, "unmeasured",
          "Canonical Census 2022 county and Connecticut Planning Region GEOIDs in geo_zip_county (excluding null HUD Pacific placeholder rows) match geo_cd119_county.county_geoid.",
          expected_cardinality="many"),
    _join("geo_cd119_county", "district_geoid",
          "census_acs_congressional_district_observations", "district_geoid", 0, 0, "unmeasured",
          "Census 119th congressional district GEOIDs join directly to census_acs_congressional_district_observations.district_geoid across the 50 states, DC, and PR; AS/GU/MP/VI territories in geo_cd119_county are outside the 52-jurisdiction ACS 5-year scope.",
          expected_cardinality="many"),
    _join("geo_cd119_county", "county_geoid",
          "census_acs_county_observations", "county_geoid", 0, 0, "unmeasured",
          "Census 2022 county and Connecticut Planning Region GEOIDs join directly to census_acs_county_observations.county_geoid across the 50 states, DC, and PR; AS/GU/MP/VI territories in geo_cd119_county are outside the 52-jurisdiction ACS 5-year scope.",
          expected_cardinality="many"),
    _join("fec_receipts", "contributor_zip", "geo_zip_cd119", "zip5", 0, 0, "unmeasured",
          "FEC receipt contributor postal codes truncated to 5 digits via zip5 join to HUD USPS 119th congressional district crosswalk rows (many-to-many for split ZIPs; weight by res_ratio or tot_ratio).",
          expected_cardinality="many", child_transforms=("zip5",)),
    _join("fec_receipts", "contributor_zip", "geo_zip_county", "zip5", 0, 0, "unmeasured",
          "FEC receipt contributor postal codes truncated to 5 digits via zip5 join to HUD USPS 2022 county crosswalk rows (many-to-many for split ZIPs; weight by res_ratio or tot_ratio).",
          expected_cardinality="many", child_transforms=("zip5",)),
    _join("fec_receipts", "contributor_zip", "geo_zip_cbsa", "zip5", 0, 0, "unmeasured",
          "FEC receipt contributor postal codes truncated to 5 digits via zip5 join to HUD USPS CBSA crosswalk rows (many-to-many for split ZIPs; weight by res_ratio or tot_ratio).",
          expected_cardinality="many", child_transforms=("zip5",)),
    _join("fec_disbursements", "payee_zip", "geo_zip_cd119", "zip5", 0, 0, "unmeasured",
          "FEC disbursement payee postal codes truncated to 5 digits via zip5 join to HUD USPS 119th congressional district crosswalk rows (weight split ZIPs by bus_ratio or tot_ratio).",
          expected_cardinality="many", child_transforms=("zip5",)),
    _join("fec_disbursements", "payee_zip", "geo_zip_county", "zip5", 0, 0, "unmeasured",
          "FEC disbursement payee postal codes truncated to 5 digits via zip5 join to HUD USPS 2022 county crosswalk rows (weight split ZIPs by bus_ratio or tot_ratio).",
          expected_cardinality="many", child_transforms=("zip5",)),
    _join("fec_committee_master_observations", "zip", "geo_zip_cd119", "zip5", 0, 0, "unmeasured",
          "FEC committee master postal codes truncated to 5 digits via zip5 join to HUD USPS 119th congressional district crosswalk rows.",
          expected_cardinality="many", child_transforms=("zip5",)),
    _join("fec_committee_master_observations", "zip", "geo_zip_county", "zip5", 0, 0, "unmeasured",
          "FEC committee master postal codes truncated to 5 digits via zip5 join to HUD USPS 2022 county crosswalk rows.",
          expected_cardinality="many", child_transforms=("zip5",)),
    _join("irs_eo_bmf", "zip_code", "geo_zip_cd119", "zip5", 0, 0, "unmeasured",
          "IRS Exempt Organizations Business Master File postal codes truncated to 5 digits via zip5 bridge irs990_filings (via ein) to 119th congressional districts using HUD USPS split-ZIP ratios.",
          expected_cardinality="many", child_transforms=("zip5",)),
    _join("irs_eo_bmf", "zip_code", "geo_zip_county", "zip5", 0, 0, "unmeasured",
          "IRS Exempt Organizations Business Master File postal codes truncated to 5 digits via zip5 bridge irs990_filings (via ein) to Census 2022 counties using HUD USPS split-ZIP ratios.",
          expected_cardinality="many", child_transforms=("zip5",)),
    _join("irs_eo_bmf", "zip_code", "geo_zip_cbsa", "zip5", 0, 0, "unmeasured",
          "IRS Exempt Organizations Business Master File postal codes truncated to 5 digits via zip5 bridge irs990_filings (via ein) to OMB CBSAs using HUD USPS split-ZIP ratios.",
          expected_cardinality="many", child_transforms=("zip5",)),
    _join("irs527_form8871", "mailing_address_zip_code", "geo_zip_cd119", "zip5", 0, 0, "unmeasured",
          "IRS Section 527 political organization mailing postal codes truncated to 5 digits via zip5 join to HUD USPS 119th congressional district crosswalk rows.",
          expected_cardinality="many", child_transforms=("zip5",)),
    _join("irs527_contributions", "contributor_address_zip_code", "geo_zip_cd119", "zip5", 0, 0, "unmeasured",
          "IRS Section 527 contributor postal codes truncated to 5 digits via zip5 join to HUD USPS 119th congressional district crosswalk rows.",
          expected_cardinality="many", child_transforms=("zip5",)),
    _join("sam_entities", "zip_code", "geo_zip_cd119", "zip5", 0, 0, "unmeasured",
          "SAM.gov entity registration postal codes truncated to 5 digits via zip5 bridge usaspending_recipients (via uei) to 119th congressional districts using HUD USPS split-ZIP ratios.",
          expected_cardinality="many", child_transforms=("zip5",)),
    _join("sam_entities", "zip_code", "geo_zip_county", "zip5", 0, 0, "unmeasured",
          "SAM.gov entity registration postal codes truncated to 5 digits via zip5 bridge usaspending_recipients (via uei) to Census 2022 counties using HUD USPS split-ZIP ratios.",
          expected_cardinality="many", child_transforms=("zip5",)),
    _join("sam_entities", "zip_code", "geo_zip_cbsa", "zip5", 0, 0, "unmeasured",
          "SAM.gov entity registration postal codes truncated to 5 digits via zip5 bridge usaspending_recipients (via uei) to OMB CBSAs using HUD USPS split-ZIP ratios.",
          expected_cardinality="many", child_transforms=("zip5",)),
    _join("lobbying_filings", "registrant_zip", "geo_zip_cd119", "zip5", 0, 0, "unmeasured",
          "Senate Lobbying Disclosure Act registrant postal codes truncated to 5 digits via zip5 join to HUD USPS 119th congressional district crosswalk rows.",
          expected_cardinality="many", child_transforms=("zip5",)),
    _join("lobbying_filings", "registrant_zip", "geo_zip_county", "zip5", 0, 0, "unmeasured",
          "Senate Lobbying Disclosure Act registrant postal codes truncated to 5 digits via zip5 join to HUD USPS 2022 county crosswalk rows.",
          expected_cardinality="many", child_transforms=("zip5",)),
    _join("gsa_iolp_leases", "zip_code", "geo_zip_cd119", "zip5", 0, 0, "unmeasured",
          "GSA leased building postal codes truncated to 5 digits via zip5 join to HUD USPS 119th congressional district crosswalk rows.",
          expected_cardinality="many", child_transforms=("zip5",)),
    _join("gsa_iolp_properties", "zip_code", "geo_zip_cd119", "zip5", 0, 0, "unmeasured",
          "GSA owned property postal codes truncated to 5 digits via zip5 join to HUD USPS 119th congressional district crosswalk rows.",
          expected_cardinality="many", child_transforms=("zip5",)),
)

#: Every ZIP link to the 119th Congress table, repeated for the table that holds each Congress.
JOINS += tuple(
    _join(join.child, join.child_columns, "geo_zip_congressional_districts", "zip5", 0, 0, "unmeasured",
          "The first five digits of the ZIP Code match. Pick one congress first, then weight by tot_ratio.",
          expected_cardinality="many", child_transforms=("zip5",))
    for join in JOINS if join.parent == "geo_zip_cd119"
)

#: From a district in one Congress to that Congress's member, votes and election, never to whoever holds it today.
JOINS += (
    _join("geo_zip_congressional_districts", ("congress", "district_geoid"),
          "house_district_members", ("congress", "district_geoid"), 0, 0, "unmeasured",
          "The members who held this district in that Congress. Districts of a Congress that hasn't started have none.",
          expected_cardinality="many"),
    _join("house_district_members", ("bioguide_id", "term_index"), "member_terms", ("bioguide_id", "term_index"),
          0, 0, "unmeasured", "The member's term in this seat.", expected_cardinality="one"),
    _join("house_district_members", ("congress", "bioguide_id", "term_index"),
          "member_vote_terms", ("congress", "bioguide_id", "term_index"), 0, 0, "unmeasured",
          "The member's votes in this Congress during this term. A few short terms, and most delegates' terms, have none.",
          expected_cardinality="many"),
    _join("house_district_members", "bioguide_id", "members", "bioguide_id", 0, 0, "unmeasured",
          "The member who held the seat.", expected_cardinality="one"),
    _join("fec_election_results", ("state", "district", "source_cycle", "seat_term"),
          "house_district_members", ("state_abbr", "election_district", "contest_year", "contest_term"), 0, 0, "unmeasured",
          "The member this House election sent. Presidential, Senate and statewide totals have none.",
          expected_cardinality="many"),
)

#: Links found missing from the catalog on 2026-12-26 (docs/evidence/join-missing-links-2026-12-26.json). Each reason is
#: the sentence readers see beside the link.
JOINS += (
    # Campaign finance.
    _join("fec_account_transfers", "reporting_committee_id", "fec_committees", "committee_id",
          11, 0, "complete",
          "The committee that filed the report.",
          expected_cardinality="one"),
    _join("fec_allocated_disbursements", "reporting_committee_id", "fec_committees", "committee_id",
          20, 0, "complete",
          "The committee that filed the report.",
          expected_cardinality="one"),
    _join("fec_allocation_bases", "reporting_committee_id", "fec_committees", "committee_id",
          11, 0, "complete",
          "The committee that filed the report.",
          expected_cardinality="one"),
    _join("fec_debts", "reporting_committee_id", "fec_committees", "committee_id",
          55, 0, "complete",
          "The committee that filed the report.",
          expected_cardinality="one"),
    _join("fec_disbursements", "reporting_committee_id", "fec_committees", "committee_id",
          9_060, 3, "scope",
          "The committee that reported the payment.",
          expected_cardinality="one"),
    _join("fec_disbursements", "beneficiary_committee_id", "fec_committees", "committee_id",
          629, 1, "scope",
          "The committee that the payment was for, where the filing names one.",
          expected_cardinality="one", child_transforms="nonempty", parent_transforms="nonempty"),
    _join("fec_filing_report_observations", "reporting_committee_id", "fec_committees", "committee_id",
          655, 3, "scope",
          "The committee that filed the report. Some IDs aren't in the committee register.",
          expected_cardinality="one", child_transforms="nonempty", parent_transforms="nonempty"),
    _join("fec_filing_text_observations", "reporting_committee_id", "fec_committees", "committee_id",
          67, 3, "scope",
          "The committee that filed the text. Some IDs aren't in the committee register.",
          expected_cardinality="one", child_transforms="nonempty", parent_transforms="nonempty"),
    _join("fec_inaugural_donations", "reporting_committee_id", "fec_committees", "committee_id",
          5, 0, "complete",
          "The inaugural committee that reported the donation.",
          expected_cardinality="one"),
    _join("fec_intercommittee_transactions", "reporting_committee_id", "fec_committees", "committee_id",
          9_573, 0, "complete",
          "The committee that reported the transaction.",
          expected_cardinality="one"),
    _join("fec_intercommittee_transactions", "other_native_id", "fec_committees", "committee_id",
          11_212, 2_507, "scope",
          "The other committee named in the transaction. Its role depends on the type of transaction, and some "
          "IDs aren't in the committee register.",
          expected_cardinality="one", child_transforms="nonempty", parent_transforms="nonempty"),
    _join("fec_intercommittee_transactions", "candidate_id", "fec_candidate_history", "candidate_id",
          2_028, 84, "scope",
          "The candidate named in the transaction, where there is one. A candidate has one row per two-year "
          "cycle, so one ID can match several rows.",
          expected_cardinality="many", child_transforms="nonempty", parent_transforms="nonempty"),
    _join("fec_receipts", "reporting_committee_id", "fec_committees", "committee_id",
          9_410, 1, "scope",
          "The committee that reported the money.",
          expected_cardinality="one"),
    _join("fec_receipts", "other_native_id", "fec_committees", "committee_id",
          5_660, 1_206, "scope",
          "The other committee named in the transaction. Its role depends on the type of transaction, and some "
          "IDs aren't in the committee register.",
          expected_cardinality="one", child_transforms="nonempty", parent_transforms="nonempty"),
    _join("fec_committee_master_observations", "committee_id", "fec_committees", "committee_id",
          89_710, 21, "scope",
          "The committee. A few older IDs aren't in the committee register.",
          expected_cardinality="one"),
    _join("fec_postgres_committee_history_observations", "committee_id", "fec_committees", "committee_id",
          76_277, 22, "scope",
          "The committee. A few older IDs aren't in the committee register.",
          expected_cardinality="one"),
    _join("fec_lobbyist_registrations", "committee_id", "fec_committees", "committee_id",
          2_762, 13, "scope",
          "The committee connected to the lobbyist or registrant.",
          expected_cardinality="one"),
    _join("fec_registration_statements", "committee_id", "fec_committees", "committee_id",
          12_311, 0, "complete",
          "The committee that registered. It is blank for candidates' statements.",
          expected_cardinality="one", child_transforms="nonempty", parent_transforms="nonempty"),
    _join("fec_registration_statements", "candidate_id", "fec_candidate_history", "candidate_id",
          8_261, 32, "scope",
          "The candidate who registered. It is blank for committees' statements. A candidate has one row per "
          "two-year cycle, so one ID can match several rows.",
          expected_cardinality="many", child_transforms="nonempty", parent_transforms="nonempty"),
    _join("fec_reference_filing_feed_items", "committee_id", "fec_committees", "committee_id",
          573, 0, "complete",
          "The committee that made the filing. It is blank for candidates' filings.",
          expected_cardinality="one", child_transforms="nonempty", parent_transforms="nonempty"),
    _join("fec_reference_filing_feed_items", "candidate_id", "fec_candidate_history", "candidate_id",
          33, 0, "complete",
          "The candidate who made the filing. It is blank for committees' filings. A candidate has one row per "
          "two-year cycle, so one ID can match several rows.",
          expected_cardinality="many", child_transforms="nonempty", parent_transforms="nonempty"),
    _join("fec_communication_costs", "candidate_id", "fec_candidate_history", "candidate_id",
          1_864, 0, "complete",
          "The candidate named in the report. A candidate has one row per two-year cycle, so one ID can match "
          "several rows.",
          expected_cardinality="many"),
    _join("fec_electioneering_communications", "candidate_id", "fec_candidate_history", "candidate_id",
          309, 3, "scope",
          "The candidate named in the report. A candidate has one row per two-year cycle, so one ID can match "
          "several rows.",
          expected_cardinality="many", child_transforms="nonempty", parent_transforms="nonempty"),
    _join("fec_historical_ie_statistics", "reporting_native_id", "fec_committees", "committee_id",
          429, 333, "scope",
          "The committee that reported the spending. Many of these older IDs aren't in the committee register.",
          expected_cardinality="one", child_transforms="nonempty", parent_transforms="nonempty"),
    _join("fec_historical_ie_statistics", "candidate_native_id", "fec_candidate_history", "candidate_id",
          313, 48, "scope",
          "The candidate named in the total. Some rows hold a code for a group of candidates. A candidate has "
          "one row per two-year cycle, so one ID can match several rows.",
          expected_cardinality="many", child_transforms="nonempty", parent_transforms="nonempty"),
    _join("fec_filing_links", "source_filing_record_id", "fec_filings", "record_id",
          159, 0, "complete",
          "The filing that points to another filing.",
          expected_cardinality="one"),
    _join("fec_filing_links", "target_filing_key", "fec_filings", "filing_key",
          78, 5, "scope",
          "The filing that is pointed to. The same filing can be listed more than once.",
          expected_cardinality="many", child_transforms="nonempty", parent_transforms="nonempty"),
    _join("fec_audit_findings", "matter_record_id", "fec_legal_matters", "record_id",
          2, 0, "complete",
          "The case that the audit finding belongs to.",
          expected_cardinality="one"),
    _join("fec_oversight_recommendations", "report_id", "fec_agency_reports", "report_id",
          6, 0, "complete",
          "The report that made the recommendation.",
          expected_cardinality="one"),
    _join("fec_election_results", ("source_sha256", "source_sheet", "source_row"),
          "fec_election_workbook_rows", ("source_sha256", "source_sheet", "source_row"),
          21_515, 0, "complete",
          "The line of the published spreadsheet that the result was read from.",
          expected_cardinality="one"),
    # Congressional Budget Office forecasts and what happened.
    _join("cbo_eval_baselines", ("component", "category", "subcategory", "projected_fiscal_year"),
          "cbo_eval_actuals", ("component", "category", "subcategory", "fiscal_year"),
          1_021, 231, "scope",
          "What was actually collected or spent in the year that was forecast. Years that haven't ended have no "
          "actual amount.",
          expected_cardinality="one"),
    _join("cbo_projection_errors", ("component", "category", "subcategory", "projected_fiscal_year"),
          "cbo_eval_actuals", ("component", "category", "subcategory", "fiscal_year"),
          772, 0, "complete",
          "What was actually collected or spent in the year that was forecast.",
          expected_cardinality="one"),
    _join("cbo_projection_errors", ("component", "category", "subcategory", "baseline_date", "projected_fiscal_year"),
          "cbo_eval_baselines", ("component", "category", "subcategory", "baseline_date", "projected_fiscal_year"),
          8_722, 0, "complete",
          "The forecast that the error was worked out from.",
          expected_cardinality="one"),
    _join("cbo_eval_baseline_changes", ("component", "category", "subcategory", "changes_baseline_date", "projected_fiscal_year"),
          "cbo_eval_baselines", ("component", "category", "subcategory", "baseline_date", "projected_fiscal_year"),
          18_537, 584, "scope",
          "The forecast in the budget report that included the change. Some changes have no matching forecast.",
          expected_cardinality="one"),
    _join("cbo_projection_error_summary_stats", ("component", "category", "subcategory", "projected_year_number"),
          "cbo_projection_errors", ("component", "category", "subcategory", "projected_year_number"),
          220, 0, "complete",
          "The errors that the summary is worked out from.",
          expected_cardinality="many"),
    # House and Senate spending reports.
    _join("house_allowance_formula_rows", ("source_sha256", "source_page"),
          "house_allowance_formula_pages", ("source_sha256", "source_page"),
          70, 0, "complete",
          "The page of the report that this line was read from.",
          expected_cardinality="one"),
    _join("house_allowance_formula_values", ("source_sha256", "source_page"),
          "house_allowance_formula_pages", ("source_sha256", "source_page"),
          70, 0, "complete",
          "The page of the report that this line was read from.",
          expected_cardinality="one"),
    _join("house_allowance_summary_rows", ("source_sha256", "source_page"),
          "house_allowance_summary_pages", ("source_sha256", "source_page"),
          1_000, 0, "complete",
          "The page of the report that this line was read from.",
          expected_cardinality="one"),
    _join("house_allowance_summary_values", ("source_sha256", "source_page"),
          "house_allowance_summary_pages", ("source_sha256", "source_page"),
          1_000, 0, "complete",
          "The page of the report that this line was read from.",
          expected_cardinality="one"),
    _join("house_financial_summary_rows", ("source_sha256", "source_page"),
          "house_financial_summary_pages", ("source_sha256", "source_page"),
          206, 0, "complete",
          "The page of the report that this line was read from.",
          expected_cardinality="one"),
    _join("house_financial_summary_values", ("source_sha256", "source_page"),
          "house_financial_summary_pages", ("source_sha256", "source_page"),
          206, 0, "complete",
          "The page of the report that this line was read from.",
          expected_cardinality="one"),
    _join("house_mailing_summary_rows", ("source_sha256", "source_page"),
          "house_mailing_summary_pages", ("source_sha256", "source_page"),
          1_844, 0, "complete",
          "The page of the report that this line was read from.",
          expected_cardinality="one"),
    _join("house_mailing_summary_values", ("source_sha256", "source_page"),
          "house_mailing_summary_pages", ("source_sha256", "source_page"),
          1_844, 0, "complete",
          "The page of the report that this line was read from.",
          expected_cardinality="one"),
    _join("house_disbursement_pdf_rows", ("source_sha256", "source_page"),
          "house_disbursement_pdf_pages", ("source_sha256", "source_page"),
          72_525, 0, "complete",
          "The page of the report that this line was read from.",
          expected_cardinality="one"),
    _join("senate_financial_summary_rows", ("source_sha256", "source_page"),
          "senate_financial_summary_pages", ("source_sha256", "source_page"),
          344, 0, "complete",
          "The page of the report that this line was read from.",
          expected_cardinality="one"),
    _join("house_allowance_formula_values", ("source_sha256", "source_page", "summary_row_index"),
          "house_allowance_formula_rows", ("source_sha256", "source_page", "summary_row_index"),
          1_232, 0, "complete",
          "The printed line that the amount belongs to.",
          expected_cardinality="one"),
    _join("house_allowance_summary_values", ("source_sha256", "source_page", "summary_row_index"),
          "house_allowance_summary_rows", ("source_sha256", "source_page", "summary_row_index"),
          30_495, 0, "complete",
          "The printed line that the amount belongs to.",
          expected_cardinality="one"),
    _join("house_financial_summary_values", ("source_sha256", "source_page", "summary_row_index"),
          "house_financial_summary_rows", ("source_sha256", "source_page", "summary_row_index"),
          4_567, 0, "complete",
          "The printed line that the amount belongs to.",
          expected_cardinality="one"),
    _join("house_mailing_summary_values", ("source_sha256", "source_page", "summary_row_index"),
          "house_mailing_summary_rows", ("source_sha256", "source_page", "summary_row_index"),
          57_786, 0, "complete",
          "The printed line that the amount belongs to.",
          expected_cardinality="one"),
    _join("senate_financial_summary_values", ("source_sha256", "source_page", "summary_row_index"),
          "senate_financial_summary_rows", ("source_sha256", "source_page", "summary_row_index"),
          4_106, 0, "complete",
          "The printed line that the amount belongs to.",
          expected_cardinality="one"),
    _join("house_disbursements", ("organization", "report_year", "report_quarter"),
          "house_disbursements_summary", ("organization", "report_year", "report_quarter"),
          44_388, 22_035, "scope",
          "The office's totals for the same quarter. The office's name is matched as printed, and the two files "
          "don't always print it the same way.",
          expected_cardinality="many"),
    # Congress. DDK leaves out the links whose Congress number is text in one table and a number in the other.
    _join("nominations", "congress", "congress_sessions", "congress",
          12, 0, "complete",
          "The sessions of the Congress that received the nomination. A Congress has more than one session, so "
          "it matches several rows.",
          expected_cardinality="many"),
    _join("record_issues", "congress", "congress_sessions", "congress",
          1, 0, "complete",
          "The sessions of the Congress that the issue belongs to. A Congress has more than one session, so it "
          "matches several rows.",
          expected_cardinality="many"),
    _join("committee_directory_entries", "congress", "congress_sessions", "congress",
          6, 0, "complete",
          "The sessions of the Congress that the directory covers. A Congress has more than one session, so it "
          "matches several rows.",
          expected_cardinality="many"),
    _join("treaties", "congress_received", "congress_sessions", "congress",
          1, 0, "complete",
          "The sessions of the Congress that received the treaty. A Congress has more than one session, so it "
          "matches several rows.",
          expected_cardinality="many"),
    _join("nominations_detail_reads", ("congress", "citation"), "nominations", ("congress", "citation"),
          5_792, 0, "complete",
          "The nomination whose details were asked for. A nomination can have several versions.",
          expected_cardinality="many"),
    _join("committee_meetings_detail_reads", ("chamber", "event_id"), "committee_meetings", ("chamber", "event_id"),
          283, 0, "complete",
          "The meeting whose details were asked for.",
          expected_cardinality="one"),
    _join("house_communications_detail_reads", "communication_id", "house_communications", "communication_id",
          5_698, 0, "complete",
          "The communication whose details were asked for.",
          expected_cardinality="one"),
    _join("house_record_enrichment_results", "communication_id", "house_communications", "communication_id",
          5_457, 0, "complete",
          "The communication that was looked for in the Congressional Record.",
          expected_cardinality="one"),
    # Scorecards.
    _join("scorecard_action_comparisons", ("scorecard_id", "item_id"), "scorecard_items", ("scorecard_id", "item_id"),
          1_414, 0, "complete",
          "The vote or action that was scored.",
          expected_cardinality="one"),
    _join("scorecard_action_comparisons", ("scorecard_id", "publisher_member_key"),
          "scorecard_members", ("scorecard_id", "publisher_member_key"),
          22_550, 0, "complete",
          "The member as the scorecard lists them.",
          expected_cardinality="one"),
    _join("scorecard_action_comparisons", ("scorecard_id", "item_id", "publisher_member_key", "result_id"),
          "scorecard_member_item_results", ("scorecard_id", "item_id", "publisher_member_key", "result_id"),
          418_119, 0, "complete",
          "The scorecard's own result for the member on this vote or action.",
          expected_cardinality="one"),
    _join("scorecard_action_comparisons", "vote_id", "roll_call_votes", "vote_id",
          573, 0, "complete",
          "The roll call vote that the result was compared with.",
          expected_cardinality="one", child_transforms="nonempty", parent_transforms="nonempty"),
    _join("scorecard_action_comparisons", "bioguide_id", "members", "bioguide_id",
          1_051, 0, "complete",
          "The member of Congress.",
          expected_cardinality="one", child_transforms="nonempty", parent_transforms="nonempty"),
    # Laws and rules.
    _join("failed_keys", "agency", "agency_stats", "agency_code",
          1, 0, "complete",
          "The agency whose file couldn't be downloaded or read.",
          expected_cardinality="one"),
    _join("document_citation_read_outcomes", ("document_key", "body_version_id"),
          "document_citations", ("document_key", "body_version_id"),
          13, 1, "scope",
          "The citations found in the document. A document with none has no match.",
          expected_cardinality="many"),
    _join("native_legal_references", ("cfr_title", "cfr_part"), "cfr_sections", ("title", "part"),
          28, 0, "complete",
          "The sections of the part of the Code of Federal Regulations that is cited.",
          expected_cardinality="many"),
    _join("native_legal_reference_reads", "source_record_key", "laws", "law_id",
          53, 28, "scope",
          "The law whose text was searched. Texts that aren't laws have no match.",
          expected_cardinality="one"),
    _join("uscode_edition_sections", "edition_id", "uscode_editions", "edition_id",
          164, 0, "complete",
          "The edition of the United States Code that the section is from.",
          expected_cardinality="one"),
    _join("uscode_edition_structure", "edition_id", "uscode_editions", "edition_id",
          170, 0, "complete",
          "The edition of the United States Code that the heading is from.",
          expected_cardinality="one"),
    # Company identifiers (LEIs).
    _join("gleif_crosswalk_bic", "lei", "gleif_lei_entities", "lei",
          19_519, 0, "complete",
          "The company or other organization that holds the LEI.",
          expected_cardinality="one"),
    _join("gleif_crosswalk_gem", "lei", "gleif_lei_entities", "lei",
          6_947, 0, "complete",
          "The company or other organization that holds the LEI.",
          expected_cardinality="one"),
    _join("gleif_crosswalk_isin", "lei", "gleif_lei_entities", "lei",
          99_211, 0, "complete",
          "The company or other organization that holds the LEI.",
          expected_cardinality="one"),
    _join("gleif_crosswalk_mic", "lei", "gleif_lei_entities", "lei",
          932, 0, "complete",
          "The company or other organization that holds the LEI.",
          expected_cardinality="one"),
    _join("gleif_crosswalk_oc", "lei", "gleif_lei_entities", "lei",
          1_738_015, 0, "complete",
          "The company or other organization that holds the LEI.",
          expected_cardinality="one"),
    _join("gleif_reporting_exceptions", "lei", "gleif_lei_entities", "lei",
          3_299_209, 0, "complete",
          "The company or other organization that holds the LEI.",
          expected_cardinality="one"),
    _join("gleif_relationships", "child_lei", "gleif_lei_entities", "lei",
          308_250, 0, "complete",
          "The company or fund that has the parent.",
          expected_cardinality="one"),
    _join("gleif_relationships", "parent_lei", "gleif_lei_entities", "lei",
          79_124, 4, "scope",
          "The parent company, directly above or at the top of the group.",
          expected_cardinality="one"),
    _join("sec_dera_ncen_funds", "registrant_lei", "gleif_lei_entities", "lei",
          760, 1, "scope",
          "The registered company that the fund belongs to.",
          expected_cardinality="one"),
    _join("sec_dera_ncen_funds", "series_lei", "gleif_lei_entities", "lei",
          4_422, 3, "scope",
          "The fund.",
          expected_cardinality="one", child_transforms="nonempty", parent_transforms="nonempty"),
    _join("sec_dera_ncen_funds", "provider_lei", "gleif_lei_entities", "lei",
          899, 14, "scope",
          "The company that provides a service to the fund.",
          expected_cardinality="one", child_transforms="nonempty", parent_transforms="nonempty"),
    # Wave 2B-1: USDA ERS context, RMA crop insurance, RD Section 515/514 housing, and FNS SNAP/nutrition joins.
    _join("usda_ers_county_typology_2025", "county_fips_2022",
          "census_acs_county_observations", "county_geoid", 0, 0, "unmeasured",
          "2022-modern ERS typology county rows (including 9 CT Planning Regions) join 2020-2024 Census ACS counties; legacy CT rows keep county_fips_2022=NULL.",
          expected_cardinality="many"),
    _join("usda_ers_ruca_2020_tracts", "county_fips_2023",
          "census_acs_county_observations", "county_geoid", 0, 0, "unmeasured",
          "2020 RUCA tracts link via CountyFIPS23 to 2020-2024 Census ACS county observations (literal N/A water tracts keep county_fips_2023=NULL).",
          expected_cardinality="many"),
    _join("usda_ers_poverty_area_2025", "county_fips_2022",
          "census_acs_county_observations", "county_geoid", 0, 0, "unmeasured",
          "Non-quarantined Sep 2025 ERS Poverty Area tracts link to Census ACS counties; corrupt CT tracts (upstream_erratum_flag=True) keep county_fips_2022=NULL.",
          expected_cardinality="many"),
    _join("usda_ers_sram_2025", "tract_fips_2020",
          "usda_ers_ruca_2020_tracts", "tract_fips_2020", 0, 0, "unmeasured",
          "2025 ERS SNAP Retailer Access Map tracts join 1:1 to 2020 ERS RUCA tracts on 11-digit tract_fips_2020.",
          expected_cardinality="one"),
    _join("usda_ers_far_2020_zips", "zcta5",
          "usda_ers_ruca_2020_zips", "zcta5", 0, 0, "unmeasured",
          "Match ERS ZIP areas by zcta5. Check RUCA zip_type. Postal points can lack a FAR area, and neither file establishes Census boundaries.",
          expected_cardinality="one"),
    _join("usda_rma_sob_county_crop", ("commodity_year", "county_fips"),
          "usda_rma_county_year_summary", ("commodity_year", "county_fips"), 0, 0, "unmeasured",
          "Every RMA Summary of Business county-crop policy row rolls up into its (commodity_year, county_fips) summary row.",
          expected_cardinality="one"),
    _join("usda_rma_cause_of_loss_monthly", ("commodity_year", "county_fips"),
          "usda_rma_county_year_summary", ("commodity_year", "county_fips"), 0, 0, "unmeasured",
          "Match monthly loss records by crop year and county. Use annual Summary of Business totals to avoid counting exposure across months or perils twice.",
          expected_cardinality="one"),
    _join("usda_rma_county_year_summary", "county_fips_2022",
          "census_acs_county_observations", "county_geoid", 0, 0, "unmeasured",
          "Match RMA county summaries from 2024 onward to the 2020–2024 American Community Survey. Earlier years use county_fips_2020. Residual counties have no join key.",
          expected_cardinality="many"),
    _join("usda_rd_mfh_program_exits", ("project_mfis_id", "snapshot_date"),
          "usda_rd_mfh_active_projects", ("project_mfis_id", "snapshot_date"), 0, 0, "unmeasured",
          "Each Section 515/514 exit-schedule property joins to its active project record on (project_mfis_id, snapshot_date) to inherit county FIPS and subsidy stacking.",
          expected_cardinality="one"),
    _join("usda_rd_mfh_transfers", "project_mfis_id",
          "usda_rd_mfh_active_projects", "project_mfis_id", 0, 0, "unmeasured",
          "Ownership transfer records reference their Section 515/514 property in usda_rd_mfh_active_projects (exited properties may remain unjoined).",
          expected_cardinality="many"),
    _join("usda_rd_mfh_tenant_summary", ("project_mfis_id", "snapshot_date"),
          "usda_rd_mfh_active_projects", ("project_mfis_id", "snapshot_date"), 0, 0, "unmeasured",
          "Each property-level k>=11 tenant summary joins 1:1 to its active project metadata on (project_mfis_id, snapshot_date).",
          expected_cardinality="one"),
    _join("usda_rd_mfh_active_projects", "county_fips_2022",
          "census_acs_county_observations", "county_geoid", 0, 0, "unmeasured",
          "2022-modern RD multifamily housing county assignments join Census ACS counties; legacy CT rows use county_fips_2020.",
          expected_cardinality="many"),
    _join("usda_fns_snap_state_monthly", "state_fips",
          "usda_ers_farm_income", "state_fips", 0, 0, "unmeasured",
          "State-level SNAP monthly series shares canonical 2-digit state_fips with ERS Farm Income (DC and territories outside Farm Income stay unjoined).",
          expected_cardinality="many"),
    _join("usda_fns_snap_state_monthly", ("state_fips", "calendar_year", "calendar_month"),
          "usda_ers_snap_policy", ("state_fips", "year", "month"), 0, 0, "unmeasured",
          "SNAP monthly caseloads join ERS SNAP Policy Database state-month rules through 202012 (post-2020 months stay unjoined; never extrapolate 2020 rules).",
          expected_cardinality="one"),
    _join("usda_fns_snap_retailers", "county_fips",
          "census_acs_county_observations", "county_geoid", 0, 0, "unmeasured",
          "Active SNAP retailers join Census ACS counties on 5-digit county_fips (unresolved '00000' rows stay unjoined).",
          expected_cardinality="many"),
    _join("usda_fns_cacfp_sfsp_eligibility", "tract_fips",
          "usda_ers_ruca_2020_tracts", "tract_fips_2020", 0, 0, "unmeasured",
          "CACFP/SFSP block-group eligibility rolls up via 11-digit tract_fips to 2020 ERS RUCA tracts (FY27 truncated erratum rows keep tract_fips=NULL).",
          expected_cardinality="many"),
    # Compare geographic context only. Neither TRI nor USAspending supplies a county FIPS here.
    _join("fsis_mpi_establishments", "county_fips_2022",
          "census_acs_county_observations", "county_geoid", 0, 0, "unmeasured",
          "Modern facility county to Census ACS county context. Missing and legacy Connecticut keys stay NULL.",
          expected_cardinality="many"),
    _join("fsis_mpi_establishments", ("state_abbr", "zip5"),
          "epa_tri_facilities", ("state", "zip5"), 0, 0, "unmeasured",
          "Filter TRI naics_primary to meatpacking (3116 prefix) and aggregate by year, state and ZIP. "
          "Shared ZIPs do not identify plants. Live-animal operations (NAICS 112) are outside ordinary TRI coverage.",
          expected_cardinality="many"),
    _join("fsis_mpi_establishments", "zip5",
          "usaspending_awards", "recipient_zip", 0, 0, "unmeasured",
          "Aggregate awards with NAICS 3116 prefixes by recipient ZIP first. A shared mailing ZIP does not "
          "identify the plant, its owner or the place of performance.",
          expected_cardinality="many", parent_transforms=("zip5",)),
    _join("afida_foreign_land_county", "county_fips_2020",
          "usda_coa_county_core", "county_fips_2020", 0, 0, "unmeasured",
          "Group AFIDA by county for one report year and select one Census vintage and metric first. "
          "Exclude modern Connecticut regions and non-county NASS areas. Land interests can overlap.",
          expected_cardinality="many"),
    # Program-qualified facilities. Only TRIS links can identify a TRI facility.
    _join("epa_frs_crosswalk", ("registry_id", "pgm_sys_id"), "epa_tri_facilities",
          ("frs_id", "tri_facility_id"), 0, 0, "unmeasured",
          "Verify the TRIS identifier and registry together. Select one TRI reporting year before aggregation.",
          expected_cardinality="many", child_filter=(("pgm_sys_acronym", "TRIS"),)),
    _join("epa_frs_crosswalk", ("pgm_sys_acronym", "pgm_sys_id"), "epa_frs",
          ("pgm_sys_acronym", "pgm_sys_id"), 0, 0, "unmeasured",
          "Inspect registry_count before using the resolved facility.", expected_cardinality="one"),
    _join("epa_echo_facilities", ("registry_id", "pgm_sys_acronym", "npdes_id"), "epa_frs_crosswalk",
          ("registry_id", "pgm_sys_acronym", "pgm_sys_id"), 0, 0, "unmeasured",
          "Check registry and permit together within the NPDES program.", expected_cardinality="many"),
    _join("epa_echo_cafo_permits", "npdes_id", "epa_echo_facilities", "npdes_id", 0, 0, "unmeasured",
          "Count distinct permits across facility interests. A permit component cannot prove discharge.",
          expected_cardinality="many"),
    _join("epa_echo_cafo_permits", "county_fips_2020", "usda_coa_county_core", "county_fips_2020",
          0, 0, "unmeasured", "Compare distinct permit counts with one county metric and vintage. "
          "USDA livestock tiers do not establish CAFO status.", expected_cardinality="many"),
    _join("epa_rfs_sre", ("compliance_year", "state_fips", "metric_code"), "usda_coa_state_series",
          ("census_year", "state_fips", "metric_code"), 0, 0, "unmeasured",
          "Compare national petitions with national cropland in Census years only. Avoid allocating petitions to farms.",
          expected_cardinality="many"),
    _join("epa_fifra_blt", ("county_fips_2020", "metric_code"), "usda_coa_county_core",
          ("county_fips_2020", "metric_code"), 0, 0, "unmeasured",
          "Only explicit county intersections support cropland context. Select one vintage and deduplicate counties.",
          expected_cardinality="many"),
    _join("epa_fifra_ppls", "base_epa_reg_no", "epa_fifra_products", "base_epa_reg_no", 0, 0, "unmeasured",
          "Count distinct primary products independently of distributor labels.", expected_cardinality="one"),
    _join("epa_fifra_blt", "base_epa_reg_no", "epa_fifra_products", "base_epa_reg_no", 0, 0, "unmeasured",
          "An area can constrain a product family. Verify the specific label in the dated bulletin.",
          expected_cardinality="one"),
    _join("epa_sdwis_violations", ("pwsid", "submission_quarter"), "epa_sdwis_systems",
          ("pwsid", "submission_quarter"), 0, 0, "unmeasured",
          "Match the reporting quarter. Deduplicate violation IDs across enforcement actions.",
          expected_cardinality="one"),
    _join("epa_ucmr5_results", "pwsid", "epa_sdwis_systems", "pwsid", 0, 0, "unmeasured",
          "Select a system inventory quarter independently. Monitoring cannot establish a violation.",
          expected_cardinality="many"),
    _join("epa_campd_emissions", ("pgm_sys_acronym", "orispl"), "epa_frs", ("pgm_sys_acronym", "pgm_sys_id"),
          0, 0, "unmeasured", "Resolve CAMDBS plant codes only where registry_count is one. Verify reporting year.",
          expected_cardinality="one"),
    _join("epa_ghgrp_facilities", ("pgm_sys_acronym", "ghgrp_id"), "epa_frs", ("pgm_sys_acronym", "pgm_sys_id"),
          0, 0, "unmeasured", "Resolve E-GGRT identifiers only where registry_count is one. Check historical splits.",
          expected_cardinality="one"),
    # Labor joins have no measured baselines until the matching releases are available.
    _join("dol_osha_violations", "activity_nr",
          "dol_osha_inspections", "activity_nr", 0, 0, "unmeasured",
          "Match citations to an inspection before comparing initial and current penalties. Count inspections separately.",
          expected_cardinality="one"),
    _join("dol_osha_inspections", "state",
          "dol_osha_state_plans", "state", 0, 0, "unmeasured",
          "Check federal severe injury coverage first. A comprehensive state plan can explain missing federal reports.",
          expected_cardinality="one"),
    _join("dol_osha_sir", "state",
          "dol_osha_state_plans", "state", 0, 0, "unmeasured",
          "Check federal severe injury coverage first. A comprehensive state plan can explain missing federal reports.",
          expected_cardinality="one"),
    _join("dol_osha_inspections", "naics_code",
          "usaspending_awards", "naics_code", 0, 0, "unmeasured",
          "Compare separately aggregated awards and cases by full industry code within NAICS 3116. Shared industry does not identify a contractor or plant.",
          expected_cardinality="many"),
    _join("dol_osha_inspections", ("naics_code", "state"),
          "epa_tri_facilities", ("naics_primary", "state"), 0, 0, "unmeasured",
          "Compare separate totals by state and full industry code within NAICS 3116. "
          "Live-animal agriculture (NAICS 112) is exempt from EPA TRI under the private-sector industry test. "
          "Confirm plant identity and reporting year before attributing releases.",
          expected_cardinality="many"),
    _join("dol_osha_inspections", ("estab_name", "state"),
          "usaspending_transactions", ("recipient_name", "recipient_state_code"), 0, 0, "unmeasured",
          "Exact institutional name and state give candidates only. Check recipient identifiers, worksite, year and subcontractors before attributing cases. Use a semi-join.",
          expected_cardinality="many"),
    _join("dol_whd_enforcement", "naics_code",
          "usaspending_awards", "naics_code", 0, 0, "unmeasured",
          "Compare separately aggregated awards and cases by full industry code within NAICS 3116. Shared industry does not identify a contractor or plant.",
          expected_cardinality="many"),
    _join("dol_whd_enforcement", ("naics_code", "state"),
          "epa_tri_facilities", ("naics_primary", "state"), 0, 0, "unmeasured",
          "Compare separate totals by state and full industry code within NAICS 3116. "
          "Live-animal agriculture (NAICS 112) is exempt from EPA TRI under the private-sector industry test. "
          "Confirm plant identity and reporting year before attributing releases.",
          expected_cardinality="many"),
    _join("dol_whd_enforcement", ("legal_name", "state"),
          "usaspending_transactions", ("recipient_name", "recipient_state_code"), 0, 0, "unmeasured",
          "Exact institutional name and state give candidates only. Check recipient identifiers, worksite, year and subcontractors before attributing cases. Use a semi-join.",
          expected_cardinality="many"),
    _join("dol_whd_debarments", "uei",
          "sam_exclusion_observations", "uei", 0, 0, "unmeasured",
          "Match supplied institutional identifiers only. Filter the SAM snapshot and check overlapping effective dates before counting.",
          expected_cardinality="many"),
    _join("dol_oflc_h2a", ("program", "employer_name"),
          "dol_whd_debarments", ("program", "employer_name"), 0, 0, "unmeasured",
          "Candidate only. Verify institution and debarment dates. Use a semi-join to keep certified slots on one case.",
          expected_cardinality="many"),
    _join("dol_oflc_worksites", ("program", "fiscal_year", "case_number"),
          "dol_oflc_h2a", ("program", "fiscal_year", "case_number"), 0, 0, "unmeasured",
          "Additional sites establish presence only. Never multiply certified job slots by location count.",
          expected_cardinality="one", child_filter=(("program", "h2a"),)),
    _join("dol_oflc_h2b", ("program", "employer_name"),
          "dol_whd_debarments", ("program", "employer_name"), 0, 0, "unmeasured",
          "Candidate only. Verify institution and debarment dates. Use a semi-join to keep certified slots on one case.",
          expected_cardinality="many"),
    _join("dol_oflc_worksites", ("program", "fiscal_year", "case_number"),
          "dol_oflc_h2b", ("program", "fiscal_year", "case_number"), 0, 0, "unmeasured",
          "Additional sites establish presence only. Never multiply certified job slots by location count.",
          expected_cardinality="one", child_filter=(("program", "h2b"),)),
    _join("dol_oflc_h2a", "county_fips",
          "usda_coa_county_core", "county_fips_2020", 0, 0, "unmeasured",
          "Choose one Census year and labor metric before comparing geography. Exclude non-county areas. Payroll jobs can repeat people and cannot supply average wages.",
          expected_cardinality="many"),
    _join("dol_oflc_h2b", "county_fips",
          "usda_coa_county_core", "county_fips_2020", 0, 0, "unmeasured",
          "Choose one Census year and labor metric before comparing geography. Exclude non-county areas. Payroll jobs can repeat people and cannot supply average wages.",
          expected_cardinality="many"),
    _join("dol_oflc_worksites", "county_fips",
          "usda_coa_county_core", "county_fips_2020", 0, 0, "unmeasured",
          "Choose one Census year and labor metric before comparing geography. Exclude non-county areas. Payroll jobs can repeat people and cannot supply average wages.",
          expected_cardinality="many"),
    _join("dol_olms_persuaders", "employer_name",
          "nlrb_cases", "employer_name", 0, 0, "unmeasured",
          "Institutional name gives a candidate only. Check filing dates, affiliates, election unit and docket stage before linking any payment.",
          expected_cardinality="many"),
    _join("nlrb_case_members", "lead_case_number",
          "nlrb_cases", "lead_case_number", 0, 0, "unmeasured",
          "Count each consolidated lead once. A filed allegation cannot establish merit.",
          expected_cardinality="one"),
    _join("nlrb_elections", "case_number",
          "nlrb_case_members", "case_number", 0, 0, "unmeasured",
          "Match each tally to its own docket. Select one version for a given voting unit.",
          expected_cardinality="one"),
    # Compare USDA sources only at the common geography and observation period.
    _join("usda_ers_rucc_2023", 'county_fips_2020',
          "usda_coa_county_core", 'county_fips_2020', 0, 0, "unmeasured",
          "Select a census year and metric before joining counties on legacy boundaries.",
          expected_cardinality="many"),
    _join("usda_ers_rucc_2023", 'county_fips_2022',
          "census_acs_county_observations", 'county_geoid', 0, 0, "unmeasured",
          "Select one ACS release and measure for counties on modern boundaries.",
          expected_cardinality="many"),
    _join("usda_ers_uic_2024", 'county_fips_2020',
          "usda_coa_county_core", 'county_fips_2020', 0, 0, "unmeasured",
          "Select a census year and metric before joining counties on legacy boundaries.",
          expected_cardinality="many"),
    _join("usda_ers_uic_2024", 'county_fips_2022',
          "census_acs_county_observations", 'county_geoid', 0, 0, "unmeasured",
          "Select one ACS release and measure for counties on modern boundaries.",
          expected_cardinality="many"),
    _join("usda_fsa_payments", ('county_fips', 'program_year'),
          "usda_rma_county_year_summary", ('county_fips', 'commodity_year'), 0, 0, "unmeasured",
          "Compare with insurance only after grouping payment categories by county and year. Recipient counts overlap.",
          expected_cardinality="many"),
    _join("usda_fsa_578", ('county_fips', 'program_year', 'rma_commodity_code'),
          "usda_rma_sob_county_crop", ('county_fips', 'commodity_year', 'commodity_code'), 0, 0, "unmeasured",
          "Use a reviewed crop crosswalk and aggregate each side before dividing insured acres by planted acres. Exclude supplemental plans.",
          expected_cardinality="many"),
    _join("usda_fsa_payments", ('county_fips', 'program_year'),
          "usda_coa_county_core", ('county_fips_2020', 'census_year'), 0, 0, "unmeasured",
          "Use one core metric per census vintage. NASS agricultural regions have no county key.",
          expected_cardinality="many"),
    _join("usda_fsa_payments", ('state_fips', 'program_year'),
          "usda_ers_farm_income", ('state_fips', 'year'), 0, 0, "unmeasured",
          "Aggregate the released payment cells to state level and choose one income series. Suppression limits comparability.",
          expected_cardinality="many"),
    _join("usda_fsa_578", 'county_fips',
          "usda_ers_rucc_2023", 'county_fips', 0, 0, "unmeasured",
          "Match county geography before comparing planted area across rural classes.",
          expected_cardinality="many"),
    _join("usda_fsa_crp", 'county_fips',
          "usda_ers_uic_2024", 'county_fips', 0, 0, "unmeasured",
          "Compare expiration schedules within compatible county boundaries.",
          expected_cardinality="many"),
    _join("usda_fsa_crp", ('county_fips', 'program_year'),
          "usda_fsa_crp_cap", ('county_fips', 'program_year'), 0, 0, "unmeasured",
          "A county stock may repeat across expiration years. Read its screen once.",
          expected_cardinality="many"),
    _join("usda_nrcs_practices", ('county_fips', 'fiscal_year'),
          "usda_coa_livestock_concentration", ('county_fips_2020', 'census_year'), 0, 0, "unmeasured",
          "Choose a livestock tier and practice first. Use matching years for county context only. Animal counts cannot identify permit holders.",
          expected_cardinality="many"),
    _join("usda_rd_community_facilities", 'ccn',
          "hospital_cost_reports", 'ccn', 0, 0, "unmeasured",
          "Use an explicitly supplied hospital certification number and select a reporting period. A loan face amount cannot establish outstanding debt.",
          expected_cardinality="many"),
    _join("usda_rd_community_facilities", 'county_fips',
          "usda_rd_mfh_program_exits", 'county_fips', 0, 0, "unmeasured",
          "Compare facility and housing conditions by county after separate aggregation. The county does not identify a common borrower.",
          expected_cardinality="many"),
    _join("usda_rus_electric_awards", 'borrower_id',
          "usda_rus_service_areas", 'borrower_id', 0, 0, "unmeasured",
          "Only explicit lender borrower IDs link to service counties. Do not sum financing across overlapping territories.",
          expected_cardinality="many"),
    _join("usda_rd_reconnect_pfsa", 'county_fips',
          "usda_ers_rucc_2023", 'county_fips', 0, 0, "unmeasured",
          "Use overlapping territory and match boundary versions. An approved polygon cannot establish a household connection.",
          expected_cardinality="many"),
    # Wave 2B-2: USDA NASS Census of Agriculture (usda-census-ag) joins (NEVER join county_geo_key to census_acs!).
    _join("usda_coa_county_core", ("census_year", "state_fips"),
          "usda_coa_state_series", ("census_year", "state_fips"), 0, 0, "unmeasured",
          "Every county/ag-area row rolls up to its (census_year, state_fips) state panel in usda_coa_state_series.",
          expected_cardinality="many"),
    _join("usda_coa_county_core", "county_fips_2020",
          "census_acs_county_observations", "county_geoid", 0, 0, "unmeasured",
          "Non-null county_fips_2020 rows join 48-state + DC + CT-legacy counties to Census ACS; AK NASS Ag Areas and PR NASS Ag Regions keep county_fips_2020=NULL to prevent FIPS collisions, and CT uses 2020 legacy counties requiring RefSpec county-succession when joining 2022+ Planning Regions.",
          expected_cardinality="many"),
    _join("usda_coa_cd118_profiles", "cd_geoid_118",
          "census_acs_congressional_district_observations", "district_geoid", 0, 0, "unmeasured",
          "118th Congress NASS profiles join Census ACS congressional districts on 4-char district_geoid; AL, GA, LA, NC, and NY underwent post-118th court-ordered redistricting (flagged via is_retrojected_boundary_state).",
          expected_cardinality="many"),
    _join("usda_coa_producer_demographics", ("census_year", "county_geo_key"),
          "usda_coa_county_core", ("census_year", "county_geo_key"), 0, 0, "unmeasured",
          "Producer demographic breakdowns link to the matching (census_year, county_geo_key) core farm profile.",
          expected_cardinality="many"),
    _join("usda_coa_livestock_concentration", ("census_year", "county_geo_key"),
          "usda_coa_county_core", ("census_year", "county_geo_key"), 0, 0, "unmeasured",
          "County livestock concentration rows link to the matching (census_year, county_geo_key) core farm profile.",
          expected_cardinality="many"),
    _join("usda_coa_suppression_ledger", ("census_year", "state_fips"),
          "usda_coa_state_series", ("census_year", "state_fips"), 0, 0, "unmeasured",
          "Each state-vintage (D) suppression ledger entry links to its parent (census_year, state_fips) state series.",
          expected_cardinality="many"),
)

# New full-key/attribute baselines include raw-row cardinality and immutable input
# URLs. Keep historical declarations above as lineage; replace their measured
# values only from the replayable complete-input receipt.
_MEASUREMENTS = json.loads(Path(__file__).with_name("join_measurements.json").read_text())
_MEASURED_BY_NAME = {item["join"]: item for item in _MEASUREMENTS["results"]}
# Explicit current rules survive a historical measurement when native keys change.
_DECLARED_CARDINALITIES = {join.name: join.expected_cardinality for join in JOINS
                           if join.expected_cardinality != "unspecified"}


def _measured(join, *, declared_cardinality=False):
    """Hold a join to the full selected-input measurement recorded under its current name.

    Source joins keep the cardinality used to check the receipt. Older
    measurements without an explicit rule expect one parent per key.
    Native joins keep their current declaration when it specifies cardinality.
    """
    measurement = _MEASURED_BY_NAME.get(join.name)
    if measurement is None:
        return join
    receipt = measurement.get("receipt")
    declared = _DECLARED_CARDINALITIES.get(join.name, join.expected_cardinality)
    recorded = "many" if receipt and measurement.get("expected_cardinality") == "many" else "one"
    return replace(
        join, baseline_keys=measurement["keys"], baseline_missing=measurement["missing"],
        kind=measurement.get("kind", join.kind) if receipt else "complete",
        expected_cardinality=(declared if declared_cardinality and declared != "unspecified"
                              else recorded),
        measurement=measurement,
        reason=join.reason if receipt else f"Full selected-input measurement on {measurement.get('measured_on', _MEASUREMENTS['measured_on'])}; "
               "immutable URLs, SQL and cardinality in join_measurements.json. "
               + measurement.get("reason", "Full-key hardening does not assert prior production amplification."))


JOINS = tuple(_measured(join) for join in JOINS)


# Source joins retain their measured keys, including processing observations.
# Public joins use only native subject keys; changed keys require a new baseline.
SOURCE_JOINS = JOINS
_PROCESSING_TABLES = {name for name, spec in _policy_descriptors().items() if spec["receipt_only"]}
_NATIVE_JOIN_FIELDS = {
    ("bill_sections", "source"): "printing_id", ("bill_versions", "source"): "printing_id",
    ("section_diffs", "from_source"): "from_printing_id", ("section_diffs", "to_source"): "to_printing_id",
    **{(name, "text_sha256"): "body_version_id" for name in
       ("document_citations", "budget_volumes", "house_activity_reports")},
}
# These tables now have one native row per logical subject. The captured source
# snapshot still qualifies the original relationship in the corresponding receipt.
_NATIVE_SCOPE_FIELDS = {
    ("scorecard_member_links", "source_snapshot_id"), ("scorecard_members", "snapshot_id"),
    ("scorecard_item_links", "source_snapshot_id"), ("scorecard_items", "snapshot_id"),
    ("court_citation_map", "dump_date"), ("court_parentheticals", "dump_date"), ("court_opinions", "dump_date"),
}
_PROCESSING_JOIN_FIELDS = {
    ("house_communications", "record_package_id"),
}


def _processing_join(join):
    # The original snapshot baselines describe receipt-era inputs. Portable
    # main recipes expose these associations only when both schemas publish them.
    if join.child == "scorecard_snapshots" or join.parent == "scorecard_snapshots":
        return True
    # Date evidence belongs to its dated_by namespace; bare ID equality would
    # route Register and agenda IDs into Regulations.gov documents.
    if join.child == "lifecycle_events" and join.parent == "documents":
        return True
    # Main read scopes use the maintained native_legal_read recipe. Keep the
    # historical scalar baseline as lineage instead of publishing a second route.
    if join.child == 'native_legal_references' and join.parent == 'native_legal_reference_reads':
        return True
    # The selected service term uses a guarded portable row recipe: processing
    # keeps the native index as text while native subjects keep it as BIGINT.
    if (join.child, join.child_columns, join.parent, join.parent_columns) == (
        'member_vote_terms', ('bioguide_id', 'term_index'), 'member_terms', ('bioguide_id', 'term_index')
    ):
        return True
    # Resolver outputs require the recorded resolution status, not bare equality.
    # The same declarations supply guarded main-row navigation recipes.
    if join.child in {'scorecard_member_links', 'scorecard_item_links'} and join.parent in {
        'members', 'congress_bills', 'roll_call_votes', 'amendments',
    }:
        return True
    if join.child in _PROCESSING_TABLES or join.parent in _PROCESSING_TABLES:
        return True
    if join.child == "hearing_transcripts" and join.child_columns == ("bill_id",):
        return True
    return any((table, column) in _PROCESSING_JOIN_FIELDS or
               (table.startswith("fec_") and column in {"collection_id", "definition_set_id"})
               for table, columns in ((join.child, join.child_columns), (join.parent, join.parent_columns))
               for column in columns)


def _native_join(join):
    def columns(table, names):
        return tuple(_NATIVE_JOIN_FIELDS.get((table, name), name) for name in names
                     if (table, name) not in _NATIVE_SCOPE_FIELDS or join.parent == "scorecard_snapshots")
    child, parent = columns(join.child, join.child_columns), columns(join.parent, join.parent_columns)
    if (child, parent) == (join.child_columns, join.parent_columns):
        return join
    if not child or len(child) != len(parent):
        raise ValueError(f"Native join loses its declared key: {join.name}")
    return replace(join, child_columns=child, parent_columns=parent,
                   baseline_keys=0, baseline_missing=0, kind="unmeasured", measurement=None,
                   expected_cardinality=_DECLARED_CARDINALITIES.get(join.name, join.expected_cardinality),
                   reason=(join.reason if join.parent in {"budget_volumes", "house_activity_reports"} else
                           "Native subject keys replace source capture keys. The original measured relationship "
                           "remains in processing_joins."))


# A native key change drops the source measurement; one recorded under the native name applies.
JOINS = tuple(_measured(_native_join(join), declared_cardinality=True)
              for join in SOURCE_JOINS if not _processing_join(join))
RETIRED_PROCESSING_JOINS = tuple(join for join in SOURCE_JOINS
                               if _processing_join(join) or _native_join(join) != join)

#: The catalog compared whole ZIP Codes until 2026-12-27, so 20001 missed 20001-1234. These links now name a rule.
REISSUED_JOINS |= {
    join.name: "The catalog now compares the first five digits of the ZIP Code."
    for join in JOINS if "zip5" in (*join.child_transforms, *join.parent_transforms)
}


def joins_for(table: str) -> dict[str, list[dict]]:
    """The declared joins where ``table`` is the child (``outgoing``) or the parent (``incoming``)."""
    return {
        "outgoing": [record(join) for join in JOINS if join.child == table],
        "incoming": [record(join) for join in JOINS if join.parent == table],
    }


def record(join: Join) -> dict:
    """One join as the bundled record states it."""
    payload = {
        "child": join.child,
        "child_columns": list(join.child_columns),
        "parent": join.parent,
        "parent_columns": list(join.parent_columns),
        "kind": join.kind,
        "reason": join.reason,
        "measured_via": join.measured_via,
        "baseline_keys": join.baseline_keys,
        "baseline_missing": join.baseline_missing,
        "floor_pct": join.floor_pct,
        "expected_cardinality": join.expected_cardinality,
        "measurement": join.measurement,
    }
    if join.child_filter:
        payload["child_filter"] = {column: value for column, value in join.child_filter}
    if join.has_normalization:
        n = len(join.child_columns)
        payload["normalization"] = {
            "child_transforms": list(join.child_transforms) if join.child_transforms else ["identity"] * n,
            "parent_transforms": list(join.parent_transforms) if join.parent_transforms else ["identity"] * n,
        }
    return payload


def references() -> dict[str, list[dict]]:
    """Per child table, ``(child_columns, parent_table, parent_columns)`` with no measurement: the contract shape."""
    shaped: dict[str, list[dict]] = {}
    for join in JOINS:
        shaped.setdefault(join.child, []).append({
            "child_columns": list(join.child_columns),
            "parent_table": join.parent,
            "parent_columns": list(join.parent_columns),
        })
    return shaped


def maintainer_path(text: str) -> str | None:
    """The first path on a maintainer's machine ``text`` names, or None; a served record must name none."""
    found = _MAINTAINER_PATH.search(text)
    return found.group(0) if found else None


def joins_record() -> dict:
    """The bundled ``table_joins.json`` document."""
    from spicy_regs.explorer_navigation import declarations
    return {
        "format": RECORD_FORMAT,
        "version": 1,
        "basis": BASIS,
        # The server ships this record to the public; receipts kept on a maintainer's machine
        # mean nothing there, so only repository-relative receipts are bundled.
        "baseline": {
            "date": BASELINE_DATE,
            "receipts": [receipt for receipt in BASELINE_RECEIPTS if not maintainer_path(receipt)],
        },
        "kinds": list(KINDS),
        "joins": [record(join) for join in JOINS],
        "processing_joins": [record(join) for join in RETIRED_PROCESSING_JOINS],
        "references": references(),
        "navigation": declarations(RETIRED_PROCESSING_JOINS),
    }


def declaration_errors(schemas: dict[str, list[tuple[str, str]]]) -> list[str]:
    """Each join names known tables and columns, a known kind, and no duplicate."""
    errors: list[str] = []
    seen: set[str] = set()
    for join in JOINS:
        if join.name in seen:
            errors.append(f"duplicate join declaration: {join.name}")
        seen.add(join.name)
        if join.kind not in KINDS:
            errors.append(f"{join.name}: unknown kind {join.kind!r}")
        if len(join.child_columns) != len(join.parent_columns):
            errors.append(f"{join.name}: child and parent column counts differ")
        if join.kind != "complete" and not join.reason:
            errors.append(f"{join.name}: a {join.kind} join must state its reason")
        if not 0 <= join.baseline_missing <= join.baseline_keys:
            errors.append(f"{join.name}: baseline missing count outside 0..keys")
        if (join.kind in {"empty", "unmeasured"}) != (join.baseline_keys == 0) and join.kind != "design":
            errors.append(f"{join.name}: an empty or unmeasured join must have no baseline keys")
        for table, columns in ((join.child, join.child_columns), (join.parent, join.parent_columns)):
            known = {name for name, _ in schemas.get(table, [])}
            if not known:
                errors.append(f"{join.name}: {table} is not a dictionary table")
            errors.extend(f"{join.name}: {table}.{column} is not a declared column"
                          for column in columns if known and column not in known)
        if join.child_filter:
            child_known = {name for name, _ in schemas.get(join.child, [])}
            for column, value in join.child_filter:
                if child_known and column not in child_known:
                    errors.append(f"{join.name}: child_filter {join.child}.{column} is not a declared column")
                if not isinstance(value, str) or not value:
                    errors.append(f"{join.name}: child_filter {join.child}.{column} must specify a non-empty value")
        if join.measured_via and join.measured_via not in schemas:
            errors.append(f"{join.name}: measured_via {join.measured_via} is not a dictionary table")
        for side, cols, transforms in (
            ("child", join.child_columns, join.child_transforms),
            ("parent", join.parent_columns, join.parent_transforms),
        ):
            if transforms:
                if len(transforms) != len(cols):
                    errors.append(f"{join.name}: {side}_transforms length differs from {side}_columns")
                for transform in transforms:
                    if transform not in KEY_TRANSFORMS:
                        errors.append(f"{join.name}: unknown {side} transform {transform!r}")
    return errors
