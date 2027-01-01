#!/usr/bin/env python3
"""Check published tables for stale watermarks and stalled growth.

Covers both the base tables the daily ETL publishes (``dockets``, ``documents``)
and the external-source rollups. Date-backed sources are checked against
source-appropriate age budgets. Sources without a meaningful update date are
tracked by row-count change (``usaspending_recipients``, ``sam_entities``) or checked against their
publication metadata without a date-age rule. The state file lets the daily
workflow remember when a row count last changed.

One publication snapshot selects all inputs. Remote column scans check managed
members against their declared schemas and row counts. This monitor does not
download or hash whole files: the publisher and CLI own byte-pin verification.
Tables outside the index keep the legacy remote column-read path.

The comment corpus gets a coverage check instead of a date watermark: per-agency
row counts from ``comments_index.parquet``, compared with the last known-good
counts in the state file (see :func:`evaluate_comment_coverage`).

Recent votes are held against ``member_terms``: someone who cast a vote and has no
term for that day means the member roster is behind (:func:`read_votes_without_a_term`).

Every family's age since its last publication is printed beside its declared
cadence (:data:`FAMILY_CADENCE`), so a finite or slow-moving family is not read
as stale, and one that missed its publisher's release is.
"""

from __future__ import annotations

import argparse
import calendar
from contextlib import nullcontext
import hashlib
import json
import os
import sys
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path

import duckdb
import httpx

from spicy_regs.duckdb_settings import PUBLIC_HTTP_RETRIES, load_public_http
from spicy_regs.public_url import resolve_r2_base_url
from spicy_regs.sources import publication

FreshnessRow = tuple[str, str, str | None, int]
FreshnessState = dict[str, dict]


@dataclass(frozen=True)
class DateCheck:
    table: str
    column: str
    budget_days: int
    label: str | None = None
    #: A SQL predicate narrowing the watermark (never the row count) to one slice, e.g. one chamber.
    where: str | None = None
    #: When True, only check during default full runs once the table is published in ``publication.v2.json``
    #: (explicit ``--table`` still checks it unconditionally). Prevents false 404s before a new family's first publish.
    managed_only: bool = False


# Base tables published by the daily ETL (etl-new-pipeline.yml). They are not
# external rollups, but they share this machinery — a max watermark over the
# published Parquet on R2 — and nothing else was watching them. A silently
# swallowed upload failure froze `dockets` at 2026-07-02 for ~8 weeks without a
# single alert, while `comments` (covered by check-comments-freshness.yml) and
# every external rollup stayed green.
#
# `modify_date` is the watermark for both, NOT `posted_date`: documents carry
# future effective dates (months ahead of today), so max(posted_date) reads as
# fresh forever and can never detect a stall.
#
# 4-day budget: enough slack to ride out a three-day federal holiday weekend
# without paging, tight enough that a real break surfaces the same week.
BASE_TABLE_CHECKS = (
    DateCheck("dockets", "modify_date", 4),
    DateCheck("documents", "modify_date", 4),
)

EXTERNAL_DATE_CHECKS = (
    DateCheck("federal_register", "publication_date", 3),
    DateCheck("lobbying_filings", "dt_posted", 3),
    # Both metrics matter: update_date alone can stay green while recent
    # legislative actions are missing from an incompletely seeded congress.
    DateCheck("congress_bills", "update_date", 7, "update watermark"),
    DateCheck("congress_bills", "latest_action_date", 7, "latest action"),
    DateCheck("cfr_sections", "last_modified", 45),
    DateCheck("fec_committees", "last_file_date", 14),
    DateCheck("court_dockets", "date_filed", 14),
    DateCheck("gao_reports", "published_date", 14),
    DateCheck("crs_reports", "published_date", 14),
    DateCheck("fcc_proceedings", "date_created", 14),
    DateCheck("fcc_filings", "date_received", 7),
    # Per chamber: one chamber's listing can refuse while the other publishes, and
    # the Senate's ladder can pass a run on Internet Archive copies of any age
    # (ss-bruk), so a stale Senate half would hide behind a fresh House max.
    # The Senate does not vote every day: over 2,662 vote days of 2003-2026
    # (the published 108th-119th) its longest gap is 56 days (2003-11-25 to
    # 2004-01-20), election-year October recesses run 46-55, August recesses
    # 30-47. 60 days rides out every one of them.
    DateCheck("roll_call_votes", "vote_day", 60, "senate vote day", where="chamber = 'senate'"),
    # Quarterly: each quarter's statement, and the House posted July-September in November in 2022-2025. The
    # newest quarter held may be one quarter (92 days) plus that posting (61) plus two weeks to refresh old.
    DateCheck("house_disbursements", "report_period_end", 167, "quarter end"),
    # Refreshed on weekdays, but a day without a new order publishes nothing, so no published value moves daily; a
    # failed run shows on its own workflow. Orders come irregularly: the longest gap between publication days in
    # 1994-2026 is 87 days (2009-07-06 to 2009-10-01, measured 2026-11-10), so a refresh that stopped shows here.
    DateCheck("executive_order_observations", "publication_date", 100, "newest order"),
    # Under-review list updates on weekdays; 14 days rides out federal holidays and quiet stretches.
    DateCheck("oira_reviews", "received_date", 14),
    # Weekly hosted bulk refresh (rollup-fara.yml, Sundays UTC). In 2023-2026 DOJ's longest gap
    # between stamped filing dates is 3 days (measured 2026-12-03); 14 days rides out a weekly
    # cadence plus federal holidays, while excluding future-dated DOJ stamps (`date_after_capture`).
    DateCheck("fara_filings", "stamped_date", 14, "stamped date", where="NOT COALESCE(date_after_capture, FALSE)"),
    # Weekly rebuild from the SEC bulk archives (refresh-sec-edgar.yml, Saturdays 07:23 UTC).
    DateCheck("sec_filings", "filing_date", 16, "newest filing", managed_only=True),
    # Weekly (refresh-house-disclosures.yml, Saturdays 09:41 UTC). House trade reports are filed at most 9 days apart
    # (2023-2026, measured 2026-12-28), so up to 16 days can pass between two saved ones. This reads when the newest
    # report was saved, not the filing dates, which move even when no report can be downloaded.
    DateCheck("house_disclosure_reports", "observed_at", 21, "newest report saved", managed_only=True),
    # Monthly IRS EO BMF regional extract polled weekly (refresh-irs-eo-bmf.yml, Sundays 08:19 UTC).
    # Observed 2026 IRS posting dates: 09/08, 10/13 (35d), 11/10 (28d), 12/08 (28d). A 50-day budget
    # covers a 35-day monthly interval plus 7-day weekly polling plus 8 days holiday/posting grace.
    # Keep managed_only=True because irs-eo-bmf is published solely as a managed generation (no legacy
    # flat Parquet fallback); publication.v2.json on data.spicygov.ai includes both tables automatically.
    DateCheck("irs_eo_bmf", "snapshot_date", 50, "snapshot date", managed_only=True),
    DateCheck("irs_eo_bmf_region_files", "snapshot_date", 50, "snapshot date", managed_only=True),
)

DATE_CHECKS = BASE_TABLE_CHECKS + EXTERNAL_DATE_CHECKS

RULEMAKING_BUDGET_DAYS = 4
#: How far back a cast vote must have a member term.
VOTE_TERM_WINDOW_DAYS = 30
COMMENTS_POINTER_BUDGET_DAYS = 4
ROW_CHANGE_BUDGETS = {"usaspending_recipients": 14, "sam_entities": 14}
SKIPPED = {
    "hearing_bill_links": "derived cover links; recall unmeasured, no daily watermark",
    "cbo_cost_estimates": "sparse publication index; no daily publication guarantee",
    "committee_report_reads": "processing receipts; no source-date age rule (integrity checked only with --all-tables)",
    "unified_agenda": "semiannual edition, not a daily date watermark",
    "oira_meetings": "reginfo.gov bulk meeting XML covers 2024 only; no daily watermark",
    # Derived from comments + fec_committees, so it carries no date watermark of
    # its own; both of its sources are already watched above. Its row count is a
    # better signal — promote it to ROW_CHANGE_BUDGETS once the first publish
    # lands and a steady-state row count is known.
    "org_committee_links": "derived link table; no date watermark of its own",
    # The two PDF-only families. None of the five is a daily-watermark table:
    # House activity reports are published once a Congress, budget volumes once
    # a fiscal year, and the Secretary of the Senate reports twice a year, so
    # any age budget a daily check could use would page for months at a time on
    # a source behaving normally. The three derived tables carry no watermark of
    # their own at all. Promote the two document tables to ROW_CHANGE_BUDGETS
    # once a first publish lands and a steady-state row count is known — a
    # stalled rollup shows there, where a date budget cannot show it.
    "house_activity_reports": "published once a Congress; no daily watermark",
    "budget_volumes": "published once a fiscal year; no daily watermark",
    "bill_committee_actions": "derived from house_activity_reports, which is watched with it",
    "document_citations": "derived link table; both of its source families are watched with it",
    "senate_expenditures": "semiannual report; no daily watermark",
}


def _installed_fec_catalog() -> str:
    from spicy_regs.transforms.build_fec_source_catalog import official_sources

    return hashlib.sha256(official_sources()).hexdigest()


@dataclass(frozen=True)
class Cadence:
    """When a family's age since its last publication (the index's ``publishedAt``) is staleness.

    Finite (neither ``months`` nor ``input_pin``): never, whatever its age. Periodic: the publisher releases
    once per ``months``-month period ending with a calendar quarter (3) or year (12), ``release_lag`` days
    after the period ends, and the release is due here ``grace`` days later. Once the newest release is due,
    the family must have been published on or after its release day. Input-pinned: stale when the table's one
    ``column`` value differs from the installed input's digest, whatever its age.

    ``publishedAt`` is a pointer move, not a source version: a republish of older data (a conversion, a
    repair) after the release day reads as current. Only a source-version comparison would see that.
    """

    reason: str
    months: int | None = None
    release_lag: int = 0
    grace: int = 0
    #: Calendar year whose Dec 31 anchors multi-year cadences (``months > 12``, e.g. 2022 for 5-year Census).
    anchor_year: int | None = None
    #: (table, column, installed digest): the input the family is rebuilt from, and nothing else.
    input_pin: tuple[str, str, Callable[[], str]] | None = None


#: CMS dated the 2024 benefit-year release 2026-06-25.
_CMS = Cadence("one CMS drug spending release a year, about June (docs/cms-part-d.md)", months=12,
               release_lag=170, grace=70)

#: Family age that is not staleness, and when it becomes staleness. A family absent here has no family-level
#: rule: its tables' date checks above, if it has any, decide; a source period in the rows (house-disbursements'
#: quarter end) sees what ``publishedAt`` cannot, so it is checked there, as executive-orders' newest order is.
#: uscode-editions and executive-orders are left out on purpose: both are meant to carry what their publisher
#: serves, so their age is a real gap.
FAMILY_CADENCE: dict[str, Cadence] = {
    "native-legal-references": Cadence("a pinned sample of retained U.S. Code and eCFR XML; no acquisition "
                                       "(docs/native-legal-references.md)"),
    "fec-source-catalog": Cadence("rebuilt only when the installed spicy-docs FEC inventory moves",
                                  input_pin=("fec_source_catalog", "catalog_sha256", _installed_fec_catalog)),
    "cms-part-d": _CMS,
    "cms-medicaid": _CMS,
    "cms-part-b": _CMS,
    "cms-part-b-associations": _CMS,
    # CourtListener cuts each bulk export on a quarter's last day and finishes it the next; the scheduled
    # court-citations run is on the 9th and 16th after.
    "court-citations": Cadence("quarterly export, scheduled run", months=3, release_lag=1, grace=22),
    "court-opinions": Cadence("quarterly export, run by hand where a copy is retained", months=3, release_lag=1,
                              grace=30),
    "court-opinion-texts": Cadence("quarterly export, run by hand where a copy is retained", months=3, release_lag=1,
                                   grace=30),
    "courtlistener-reference": Cadence(
        "quarterly export pinned to the same CourtListener cut as court-opinions/court-opinion-texts, run by hand "
        "(docs/courtlistener-reference-and-scdb.md)",
        months=3,
        release_lag=1,
        grace=30,
    ),
    "courtlistener-bankruptcy-dockets": Cadence("one-off archival 2022-09-19 CourtListener export, retained locally"),
    "person-identity-decisions": Cadence(
        "frozen archival snapshot at generation f6ca49bb (ss-kpea, owner decision 2026-12-04); "
        "superseded by spicyentities (urn:spicyentities:catalog)"
    ),
    # GovInfo COMPS.zip refreshes as the House Office of the Legislative Counsel compiles enacted amendments;
    # rollup-statute-compilations publishes only when COMPS.zip SHA-256 or parser/implementation changes (so
    # publishedAt does not move during quiet Congress transitions). A 60-day post-quarter grace rides out
    # adjournment/new-Congress lulls without false-paging (see docs/statute-compilations.md).
    "statute-compilations": Cadence("GovInfo COMPS bulk zip, refreshed when COMPS.zip or parser changes "
                                    "(docs/statute-compilations.md)",
                                    months=3, release_lag=1, grace=60),
    # Penn State / WashU SCDB publishes one Modern release per year after the Supreme Court Term closes (usually
    # September, ~270 days after calendar year-end); Legacy 07 covers 1791-1945 and changes rarely.
    "scdb-supreme-court": Cadence(
        "annual post-Term Penn State / WashU SCDB release, usually September (docs/courtlistener-reference-and-scdb.md)",
        months=12,
        release_lag=270,
        grace=90,
    ),
    # IRS EO BMF updates roughly once a month (2026 postings: 09/08, 10/13, 11/10, 12/08) and is polled weekly
    # by refresh-irs-eo-bmf.yml (Sundays 08:19 UTC). Unchanged weekly runs publish nothing; snapshot_date checks
    # above also guard against republishing an older extract.
    "irs-eo-bmf": Cadence(
        "monthly IRS EO BMF regional extract polled weekly (refresh-irs-eo-bmf.yml, Sundays 08:19 UTC; docs/irs-eo-bmf.md)",
        months=1,
        release_lag=1,
        grace=27,
    ),
    "dol-osha-safety": Cadence(
        "OSHA enforcement and injury extracts checked monthly (refresh-dol-osha-safety.yml)",
        months=1, release_lag=10, grace=30,
    ),
    "dol-whd-enforcement": Cadence(
        "WHD enforcement and registry extracts checked monthly (refresh-dol-whd-enforcement.yml)",
        months=1, release_lag=10, grace=30,
    ),
    "dol-oflc-labor": Cadence(
        "OFLC disclosure editions checked quarterly (refresh-dol-oflc-labor.yml)",
        months=3, release_lag=45, grace=30,
    ),
    "dol-olms-nlrb": Cadence(
        "OLMS reports and NLRB dockets and tallies checked monthly (refresh-dol-olms-nlrb.yml)",
        months=1, release_lag=10, grace=30,
    ),
    "usda-ers-context": Cadence(
        "USDA ERS Farm Income updates three times per year (Feb/Sep/Dec); geographic/poverty/RUCA/FAR/SRAM releases update annually or decennially (refresh-usda-ers-context.yml)",
        months=6,
        release_lag=15,
        grace=45,
    ),
    "usda-rma-insurance": Cadence(
        "USDA RMA Summary of Business and Cause of Loss weekly/monthly reinsurance-year files polled monthly (refresh-usda-rma-insurance.yml)",
        months=1,
        release_lag=10,
        grace=30,
    ),
    "usda-rd-housing": Cadence(
        "USDA Rural Development Section 515/514 multifamily housing quarterly workbooks refreshed via manual workflow_dispatch with pinned official URLs (refresh-usda-rd-housing.yml)",
        months=3,
        release_lag=15,
        grace=30,
    ),
    "usda-fns-nutrition": Cadence(
        "USDA FNS/FNA SNAP monthly participation ZIP and ArcGIS retailer/CACFP layers polled monthly (refresh-usda-fns-nutrition.yml)",
        months=1,
        release_lag=65,
        grace=30,
    ),
    "usda-fsis-afida": Cadence(
        "Monthly FSIS inspection directory and annual AFIDA holdings check (refresh-usda-fsis-afida.yml)",
        months=1,
        release_lag=7,
        grace=30,
    ),
    "epa-echo-water": Cadence("monthly review of EPA ECHO and Superfund captures", months=1, release_lag=7, grace=21),
    "epa-sdwis-pfas": Cadence("quarterly drinking water inventory and monitoring review", months=3, release_lag=45, grace=45),
    "epa-rfs-fifra": Cadence("monthly fuel credit and pesticide capture review", months=1, release_lag=30, grace=30),
    "epa-air-ghgrp": Cadence("quarterly air release review with annual greenhouse gas inputs", months=3, release_lag=30, grace=60),
    "usda-fsa-programs": Cadence(
        "Review retained usda-fsa-programs releases (refresh-usda-wave4-fsa-programs.yml)",
        months=1, release_lag=15, grace=30,
    ),
    "usda-ams-markets": Cadence(
        "Review retained usda-ams-markets releases (refresh-usda-wave4-ams-markets.yml)",
        months=1, release_lag=15, grace=30,
    ),
    "usda-nrcs-conservation": Cadence(
        "Review retained usda-nrcs-conservation releases (refresh-usda-wave4-nrcs-conservation.yml)",
        months=12, release_lag=15, grace=30,
    ),
    "usda-fas-trade": Cadence(
        "Review retained usda-fas-trade releases (refresh-usda-wave4-fas-trade.yml)",
        months=1, release_lag=15, grace=30,
    ),
    "usda-rd-infrastructure": Cadence(
        "Review retained usda-rd-infrastructure releases (refresh-usda-wave4-rd-infrastructure.yml)",
        months=3, release_lag=15, grace=30,
    ),
    "usda-census-ag": Cadence(
        "quinquennial USDA NASS Census of Agriculture retained archival releases refreshed via manual workflow_dispatch (refresh-usda-census-ag.yml)",
        months=60,
        release_lag=420,
        grace=180,
        anchor_year=2022,
    ),
}


def newest_release(cadence: Cadence, today: date) -> tuple[date, date]:
    """``(release day, due day)`` of the newest release due on or before ``today``."""
    assert cadence.months is not None
    if cadence.months > 12:
        if cadence.months % 12 != 0 or cadence.anchor_year is None:
            raise ValueError(
                f"Multi-year cadence (months={cadence.months}) requires months divisible by 12 and an anchor_year"
            )
        step_years = cadence.months // 12
        year = cadence.anchor_year + ((today.year - cadence.anchor_year) // step_years) * step_years
        while True:
            released = date(year, 12, 31) + timedelta(days=cadence.release_lag)
            due = released + timedelta(days=cadence.grace)
            if due <= today:
                return released, due
            year -= step_years
    year, month = today.year, today.month - today.month % cadence.months
    while True:
        if month <= 0:
            year, month = year - 1, month + 12
        released = date(year, month, calendar.monthrange(year, month)[1]) + timedelta(days=cadence.release_lag)
        if released + timedelta(days=cadence.grace) <= today:
            return released, released + timedelta(days=cadence.grace)
        month -= cadence.months


def _pinned_inputs() -> dict[str, str]:
    """Table to the input-digest column an input-pinned family is held to."""
    return {cadence.input_pin[0]: cadence.input_pin[1] for cadence in FAMILY_CADENCE.values() if cadence.input_pin}


def _query(sources: Mapping[str, list[str]]) -> str:
    branches = []
    checks_by_table: dict[str, list[DateCheck]] = {}
    for check in DATE_CHECKS:
        if check.table in sources:
            checks_by_table.setdefault(check.table, []).append(check)
    for table, checks in checks_by_table.items():
        target = publication.parquet_scan(sources[table])
        if len(checks) == 1:
            check = checks[0]
            label = check.label or check.column
            where = "" if check.where is None else f" FILTER (WHERE {check.where})"
            branches.append(
                f"""SELECT '{check.table}' AS table_name, '{label}' AS metric,
                       CAST(MAX(TRY_CAST({check.column} AS TIMESTAMP)){where} AS VARCHAR) AS latest,
                       COUNT(*)::BIGINT AS row_count
                FROM {target}"""
            )
            continue
        aggs = []
        cases = []
        values = []
        for idx, check in enumerate(checks):
            label = check.label or check.column
            where = "" if check.where is None else f" FILTER (WHERE {check.where})"
            aggs.append(f"CAST(MAX(TRY_CAST({check.column} AS TIMESTAMP)){where} AS VARCHAR) AS m{idx}")
            cases.append(f"WHEN {idx} THEN _stats.m{idx}")
            values.append(f"('{check.table}', '{label}', {idx})")
        branches.append(
            f"""SELECT _m.table_name, _m.metric,
                       CASE _m.idx {" ".join(cases)} END AS latest,
                       _stats.row_count
                FROM (SELECT COUNT(*)::BIGINT AS row_count, {", ".join(aggs)} FROM {target}) _stats
                CROSS JOIN (VALUES {", ".join(values)}) AS _m(table_name, metric, idx)"""
        )
    for table in ROW_CHANGE_BUDGETS:
        if table not in sources:
            continue
        target = publication.parquet_scan(sources[table])
        branches.append(
            f"""SELECT '{table}' AS table_name, 'row count' AS metric,
                       NULL::VARCHAR AS latest, COUNT(*)::BIGINT AS row_count
                FROM {target}"""
        )
    dated = {check.table for check in DATE_CHECKS}
    pinned = _pinned_inputs()
    for table in sorted(set(sources) - dated - set(ROW_CHANGE_BUDGETS)):
        target = publication.parquet_scan(sources[table])
        # An input-pinned table's one input digest is read in the same scan as its row count.
        latest = (f"CASE WHEN COUNT(DISTINCT {pinned[table]}) = 1 THEN CAST(MIN({pinned[table]}) AS VARCHAR) END"
                  if table in pinned else "NULL::VARCHAR")
        metric = f"input {pinned[table]}" if table in pinned else "publication rows"
        branches.append(
            f"SELECT '{table}' AS table_name, '{metric}' AS metric, "
            f"{latest} AS latest, COUNT(*)::BIGINT AS row_count FROM {target}"
        )
    return "\nUNION ALL\n".join(branches)


def _connect_public_duckdb() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(config={"custom_user_agent": "spicy-regs-freshness-check/1"})
    load_public_http(con, PUBLIC_HTTP_RETRIES)
    if ca_cert := (os.environ.get("SSL_CERT_FILE") or os.environ.get("CURL_CA_BUNDLE")):
        con.execute("SET ca_cert_file = ?", [ca_cert])
    return con


def _json_sha256(value: object) -> str:
    return hashlib.sha256(json.dumps(value, separators=(",", ":")).encode()).hexdigest()


def _select_freshness_tables(
    index: Mapping,
    selected_tables: Sequence[str] | None,
    *,
    include_unmonitored: bool,
) -> dict[str, None]:
    if selected_tables is not None:
        return dict.fromkeys(selected_tables)
    published = set(publication.parquet_tables(index))
    monitored = [
        *(check.table for check in DATE_CHECKS if not check.managed_only or check.table in published),
        *ROW_CHANGE_BUDGETS,
        *(table for table in _pinned_inputs() if table in published),
    ]
    tables = dict.fromkeys(monitored)
    if include_unmonitored:
        tables.update(dict.fromkeys(sorted(published)))
    return tables


def read_freshness_rows(
    base_url: str,
    selected_tables: Sequence[str] | None = None,
    *,
    index: Mapping | None = None,
    include_unmonitored: bool = False,
    verified_digests: dict[str, dict[str, str]] | None = None,
) -> list[FreshnessRow]:
    """Measure selected members; a broken managed target never falls back.

    Default mode scans only tables with declared date checks, row-count budgets, or
    input-pin checks (skipping unmonitored published tables before any footer read;
    periodic/finite ``FAMILY_CADENCE`` families still have ``publishedAt`` checked by
    :func:`evaluate_family_ages`). Pass ``include_unmonitored=True`` (CLI ``--all-tables``)
    to also scan schema and row counts for every published Parquet table.
    """
    rows: list[FreshnessRow] = []
    next_verified: dict[str, dict[str, str]] = {}
    ctx = publication.snapshot(base_url) if index is None else nullcontext(index)
    with ctx as active_index:
        tables = _select_freshness_tables(active_index, selected_tables, include_unmonitored=include_unmonitored)
        if not tables:
            return rows
        con = _connect_public_duckdb()
        try:
            normalized_base = base_url.rstrip("/")
            for table in tables:
                descriptor = publication.table_descriptor(active_index, f"{table}.parquet")
                keys = [
                    member.path
                    for member in publication.table_members(active_index, f"{table}.parquet", base_url=base_url)
                ]
                target = [f"{normalized_base}/{key}" for key in keys]
                cache_entry: dict[str, str] | None = None
                if descriptor is not None:
                    family = next(
                        entry for entry in active_index["families"].values() if f"{table}.parquet" in entry["tables"]
                    )
                    cache_entry = {
                        "baseUrl": normalized_base,
                        "artifactDigest": family["artifactDigest"],
                        "columnsSha256": _json_sha256(descriptor["columns"]),
                        "membersSha256": _json_sha256(keys),
                    }
                    if verified_digests is not None and verified_digests.get(table) == cache_entry:
                        print(
                            f"SOURCE: {table} managed artifact={family['artifactDigest']} members={','.join(keys)} "
                            "(schema cached; byte digest not rechecked)"
                        )
                    else:
                        actual = con.execute(f"DESCRIBE SELECT * FROM {publication.parquet_scan(target)}").fetchall()
                        if [[row[0], row[1]] for row in actual] != descriptor["columns"]:
                            raise publication.PublicationError(f"Published freshness schema differs from its pin: {table}")
                        print(
                            f"SOURCE: {table} managed artifact={family['artifactDigest']} members={','.join(keys)} "
                            "(byte digest not rechecked)"
                        )
                else:
                    print(f"SOURCE: {table} legacy url={target} (no publication pin)")
                measured = con.execute(_query({table: target})).fetchall()
                if descriptor is not None and any(row[3] != descriptor["rows"] for row in measured):
                    raise publication.PublicationError(f"Published freshness row count differs from its pin: {table}")
                if cache_entry is not None:
                    next_verified[table] = cache_entry
                rows.extend(measured)
        finally:
            con.close()
    if verified_digests is not None:
        verified_digests.update(next_verified)
    return rows


# Comment coverage. A dedupe swap that died mid-refill left `comments` with 103 of
# 179 agencies (#197), and nothing alerted for weeks: check-comments-freshness
# only compares agencies present in both the index and the rows, and the lost
# agencies were gone from both, so it stayed green. Knowing an agency *should*
# exist takes memory, which is what the state file is for. It holds the last
# known-good per-agency counts, and flags an agency that vanished, one that lost
# at least half its rows (and at least COVERAGE_MIN_AGENCY_DROP rows, so small
# agencies and the dedupe trickle don't page), or a corpus-wide drop beyond
# COVERAGE_MAX_TOTAL_DROP. On a failure the baseline is left alone, so the alert
# keeps firing until the rows come back or --accept-comment-coverage rebaselines.
COMMENTS_INDEX = "comments_index"
COVERAGE_STATE_KEY = "comments_coverage"
COVERAGE_MAX_AGENCY_DROP = 0.5
COVERAGE_MIN_AGENCY_DROP = 1_000
COVERAGE_MAX_TOTAL_DROP = 0.02


def read_votes_without_a_term(base_url: str, index: Mapping, today: date) -> list[tuple[str, str, str, int]]:
    """``(member, chamber, first day, votes)`` for recent cast votes with no row in ``member_vote_terms``.

    That table leaves out a vote it finds no term for, so a roster that stopped moving shows here and nowhere
    else: its own rows carry the run's date, and its families publish every night. A "Not Voting" row is not
    counted, since a roll can list someone for a day after they leave. From 2003 to October 2026 only two cast
    votes had no term; from 2026-11-09 to 12-21, with the roster held at 2026-10-05, 282 had none.
    """
    votes, casts, terms = (
        publication.parquet_scan([f"{base_url.rstrip('/')}/{member.path}"
                                  for member in publication.table_members(index, f"{table}.parquet")])
        for table in ("roll_call_votes", "member_votes", "member_vote_terms")
    )
    since = (today - timedelta(days=VOTE_TERM_WINDOW_DAYS)).isoformat()
    with _connect_public_duckdb() as con:
        recent = [row[0] for row in con.execute(
            f"SELECT DISTINCT vote_id FROM {votes} WHERE vote_day >= ?", [since]).fetchall()]
        if not recent:
            return []
        # A literal list, so both scans skip the row groups that hold only older votes.
        chosen = ", ".join("'" + vote.replace("'", "''") + "'" for vote in recent)
        return con.execute(f"""
            SELECT any_value(c.member_name), c.chamber, min(v.vote_day), count(*)
            FROM {casts} c JOIN {votes} v USING (vote_id)
            WHERE c.vote_id IN ({chosen}) AND c.position_normalized IN ('yea', 'nay', 'present')
              AND NOT EXISTS (SELECT 1 FROM {terms} t WHERE t.vote_id IN ({chosen})
                              AND t.vote_id = c.vote_id AND t.member_key = c.member_key)
            GROUP BY c.member_key, c.chamber ORDER BY 3, 1""").fetchall()


def evaluate_votes_without_a_term(rows: Sequence[tuple[str, str, str, int]]) -> list[str]:
    return [f"member_terms: {member} cast {count:,} {chamber} vote(s) from {first} with no term on record; "
            "the member roster is behind" for member, chamber, first, count in rows]


def read_comment_counts(base_url: str) -> dict[str, int]:
    """Per-agency comment rows from the published ``comments_index`` (small: one row per group)."""
    target = publication.parquet_scan([f"{base_url.rstrip('/')}/{COMMENTS_INDEX}.parquet"])
    with _connect_public_duckdb() as con:
        return dict(con.execute(f"""SELECT agency_code, CAST(SUM(row_count) AS BIGINT) FROM {target}
                                    WHERE agency_code IS NOT NULL GROUP BY agency_code""").fetchall())


def evaluate_comment_coverage(
    counts: dict[str, int],
    state: FreshnessState,
    today: date,
    accept: bool = False,
) -> list[str]:
    """Flag agencies that vanished or lost most of their comments since the baseline.

    Updates the baseline in ``state`` only when nothing is flagged, or when
    ``accept`` is set (a deliberate change being rebaselined).
    """
    baseline = state.get(COVERAGE_STATE_KEY, {}).get("agencies", {})
    failures: list[str] = []
    for agency, before in sorted(baseline.items(), key=lambda kv: -kv[1]):
        after = counts.get(agency)
        if after is None:
            failures.append(f"comments: agency {agency} vanished (had {before:,} rows)")
        elif before - after >= COVERAGE_MIN_AGENCY_DROP and after < before * (1 - COVERAGE_MAX_AGENCY_DROP):
            failures.append(f"comments: agency {agency} fell {before:,} -> {after:,} rows")
    before_total, after_total = sum(baseline.values()), sum(counts.values())
    if before_total and after_total < before_total * (1 - COVERAGE_MAX_TOTAL_DROP):
        failures.append(f"comments: total fell {before_total:,} -> {after_total:,} rows")

    if failures and not accept:
        print(f"FAIL: comments coverage — {len(failures)} problem(s); baseline kept")
    else:
        if failures:
            print(f"ACCEPTED: comments coverage rebaselined over {len(failures)} problem(s)")
            failures = []
        state[COVERAGE_STATE_KEY] = {"agencies": dict(counts), "as_of": today.isoformat()}
        print(f"OK: comments coverage agencies={len(counts)} rows={after_total:,}")
    return failures


def _parse_latest(raw: str | None) -> date | None:
    if not raw:
        return None
    try:
        return datetime.fromisoformat(raw.replace("Z", "+00:00")).date()
    except ValueError:
        try:
            return date.fromisoformat(raw[:10])
        except ValueError:
            return None


def evaluate_date_rows(rows: Sequence[FreshnessRow], today: date) -> list[str]:
    """Return human-readable failures for the date-backed result rows."""
    budgets = {(c.table, c.label or c.column): c.budget_days for c in DATE_CHECKS}
    failures: list[str] = []
    for table, metric, raw_latest, row_count in rows:
        budget = budgets.get((table, metric))
        if budget is None:
            continue
        latest = _parse_latest(raw_latest)
        if latest is None:
            failures.append(f"{table} ({metric}): no parseable watermark across {row_count:,} rows")
            continue
        age = (today - latest).days
        status = "OK" if age <= budget else "STALE"
        print(f"{status}: {table} ({metric}) latest={latest} age={age}d budget={budget}d rows={row_count:,}")
        if age > budget:
            failures.append(f"{table} ({metric}) is {age}d old (budget {budget}d)")
    return failures


def evaluate_row_changes(
    rows: Sequence[FreshnessRow],
    state: FreshnessState,
    today: date,
) -> list[str]:
    """Update row-count state and flag tables unchanged beyond their budget."""
    failures: list[str] = []
    for table, metric, _latest, row_count in rows:
        if metric != "row count" or table not in ROW_CHANGE_BUDGETS:
            continue
        previous = state.get(table, {})
        previous_count = previous.get("count")
        if previous_count != row_count:
            state[table] = {"count": row_count, "last_changed": today.isoformat()}
            print(f"OK: {table} row count changed {previous_count!r} -> {row_count:,}")
            continue
        raw_changed = str(previous.get("last_changed", today.isoformat()))
        try:
            last_changed = date.fromisoformat(raw_changed)
        except ValueError:
            last_changed = today
        age = (today - last_changed).days
        budget = ROW_CHANGE_BUDGETS[table]
        status = "OK" if age <= budget else "STALE"
        print(f"{status}: {table} rows={row_count:,} unchanged={age}d budget={budget}d")
        if age > budget:
            failures.append(f"{table} row count has not changed for {age}d (budget {budget}d)")
    return failures


def read_rulemaking_snapshot(base_url: str) -> dict | None:
    """Load and validate ``SNAPSHOT_POINTER`` (``materialized/rulemaking/latest.json``) and its manifest."""
    if base_url.startswith(("http://", "https://")):
        return publication.load_rulemaking_snapshot(base_url)

    root = Path(base_url)

    def read_local(url: str, *, allow_missing: bool = False, headers=None) -> bytes | None:
        del headers
        relative = url.removeprefix(str(root).rstrip("/") + "/")
        target = root / relative
        if not target.exists():
            if allow_missing:
                return None
            raise publication.PublicationError(f"Missing rulemaking snapshot object: {relative}")
        return target.read_bytes()

    return publication.load_rulemaking_snapshot(str(root), read=read_local)


def evaluate_rulemaking_freshness(
    snapshot: Mapping | None,
    today: date,
    *,
    budget_days: int = RULEMAKING_BUDGET_DAYS,
) -> list[str]:
    """Check ``materialized/rulemaking/latest.json`` presence and ``asserted_at`` lag."""
    if snapshot is None:
        print(f"STALE: rulemaking snapshot ({publication.SNAPSHOT_POINTER}) missing")
        return [f"rulemaking snapshot ({publication.SNAPSHOT_POINTER}): no published snapshot"]
    snapshot_id = snapshot.get("snapshot_id", "unknown")
    manifest = snapshot.get("manifest") or {}
    asserted = _parse_latest(manifest.get("asserted_at"))
    if asserted is None:
        print(f"STALE: rulemaking snapshot ({snapshot_id}) has no parseable asserted_at")
        return [f"rulemaking snapshot ({publication.SNAPSHOT_POINTER}): no parseable asserted_at"]
    age = (today - asserted).days
    status = "OK" if age <= budget_days else "STALE"
    print(f"{status}: rulemaking snapshot ({snapshot_id}) asserted_at={asserted} age={age}d budget={budget_days}d")
    if age > budget_days:
        return [f"rulemaking snapshot ({publication.SNAPSHOT_POINTER}) is {age}d old (budget {budget_days}d)"]
    return []


def evaluate_comments_pointer_freshness(
    families: Mapping[str, Mapping],
    today: date,
    *,
    budget_days: int = COMMENTS_POINTER_BUDGET_DAYS,
) -> list[str]:
    """Check ``publication.v2.json`` ``families.comments.publishedAt`` lag when managed."""
    entry = families.get("comments")
    if entry is None:
        return []
    published = _parse_latest(entry.get("publishedAt"))
    if published is None:
        print("STALE: comments pointer (publication.v2.json families.comments) has no parseable publishedAt")
        return ["comments pointer (publication.v2.json families.comments): no parseable publishedAt"]
    age = (today - published).days
    status = "OK" if age <= budget_days else "STALE"
    print(
        f"{status}: comments pointer (publication.v2.json families.comments) "
        f"published={published} age={age}d budget={budget_days}d"
    )
    if age > budget_days:
        return [f"comments pointer (publication.v2.json families.comments) is {age}d old (budget {budget_days}d)"]
    return []


def evaluate_family_ages(families: Mapping[str, Mapping], rows: Sequence[FreshnessRow], today: date) -> list[str]:
    """Print every family's age beside its declared cadence; return failures for declared families behind it.

    Age comes from ``publishedAt``, a pointer move: a republish of unchanged data resets it, so a periodic
    family reads current after any publication since its release day. An undeclared family is reported, not judged.
    """
    measured = {(table, metric): latest for table, metric, latest, _count in rows}
    watched = {check.table for check in DATE_CHECKS} | set(ROW_CHANGE_BUDGETS)
    failures: list[str] = []
    for family, entry in sorted(families.items()):
        published = _parse_latest(entry.get("publishedAt"))
        line = f"{family} published={published or 'unrecorded'} age={'?' if published is None else (today - published).days}d"
        cadence = FAMILY_CADENCE.get(family)
        if cadence is None:
            decides = ("its tables' checks above decide" if any(f"{table}.parquet" in entry["tables"] for table in watched)
                       else "no cadence declared")
            print(f"AGE: {line} ({decides})")
        elif cadence.input_pin is not None:
            table, column, installed = cadence.input_pin
            live, wanted = measured.get((table, f"input {column}")), installed()
            print(f"{'OK' if live == wanted else 'STALE'}: {line} {column}={live} installed={wanted} — {cadence.reason}")
            if live != wanted:
                failures.append(f"{family}: {table}.{column} is {live or 'not one value'}, the installed input is "
                                f"{wanted}; rebuild it")
        elif cadence.months is None:
            print(f"FINITE: {line} — {cadence.reason}")
        else:
            released, due = newest_release(cadence, today)
            current = published is not None and published >= released
            print(f"{'OK' if current else 'STALE'}: {line} release of {released} due {due} — {cadence.reason}")
            if not current:
                failures.append(f"{family} was last published {published or 'at an unrecorded time'}, before the "
                                f"release of {released} that fell due {due}")
    return failures


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url")
    parser.add_argument(
        "--table",
        action="append",
        choices=sorted({check.table for check in DATE_CHECKS} | set(ROW_CHANGE_BUDGETS)),
        help="Check only this monitored table; repeat to select several. Omits unrelated tables and comment coverage.",
    )
    parser.add_argument(
        "--all-tables",
        action="store_true",
        help="Also scan schema and row counts for published tables with no declared date, row-count, or input-pin check.",
    )
    parser.add_argument("--state-file", type=Path, default=Path(".rollup-freshness-state.json"))
    parser.add_argument("--today", type=date.fromisoformat, default=date.today(), help="Testing override (YYYY-MM-DD)")
    parser.add_argument(
        "--accept-comment-coverage",
        action="store_true",
        help="Rebaseline comment coverage to today's counts (after a deliberate removal)",
    )
    args = parser.parse_args()
    if args.table and args.accept_comment_coverage:
        parser.error("--accept-comment-coverage cannot be combined with --table")
    if args.table and args.all_tables:
        parser.error("--all-tables cannot be combined with --table")
    args.base_url = resolve_r2_base_url(args.base_url)

    try:
        state = json.loads(args.state_file.read_text()) if args.state_file.exists() else {}
    except (OSError, json.JSONDecodeError):
        state = {}
    raw_verified = state.get("_verified_digests")
    verified_digests: dict[str, dict[str, str]] = (
        dict(raw_verified) if isinstance(raw_verified, dict) else {}
    )

    try:
        # The family ages read the same pointer observation the table measurements are bound to.
        with publication.snapshot(args.base_url) as index:
            rows = read_freshness_rows(
                args.base_url,
                args.table,
                index=index,
                include_unmonitored=args.all_tables,
                verified_digests=verified_digests,
            )
            unplaced = read_votes_without_a_term(args.base_url, index, args.today) if args.table is None else []
        comment_counts = read_comment_counts(args.base_url) if args.table is None else None
        check_rulemaking = args.table is None and bool(index["families"])
        rulemaking_snapshot = read_rulemaking_snapshot(args.base_url) if check_rulemaking else None
    except (duckdb.Error, httpx.HTTPError, publication.PublicationError) as exc:
        print(f"Freshness inputs could not be verified: {exc}", file=sys.stderr)
        return 1

    failures = evaluate_date_rows(rows, args.today)
    failures.extend(evaluate_row_changes(rows, state, args.today))
    failures.extend(evaluate_votes_without_a_term(unplaced))
    if comment_counts is not None:
        failures.extend(evaluate_comment_coverage(comment_counts, state, args.today, args.accept_comment_coverage))
    if verified_digests:
        state["_verified_digests"] = verified_digests
    args.state_file.write_text(json.dumps(state, indent=2, sort_keys=True) + "\n")
    if args.table is None:
        failures.extend(evaluate_family_ages(index["families"], rows, args.today))
        failures.extend(evaluate_comments_pointer_freshness(index["families"], args.today))
        if check_rulemaking:
            failures.extend(evaluate_rulemaking_freshness(rulemaking_snapshot, args.today))

    if args.table is None:
        for table, reason in SKIPPED.items():
            print(f"NO DATE BUDGET: {table} — {reason}")
    if failures:
        print("\nFreshness failures:")
        for failure in failures:
            print(f"- {failure}")
        return 1
    if args.table:
        print("\nSelected monitored tables are within budget.")
    else:
        print("\nAll monitored base tables and external-source rollups are within budget.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
