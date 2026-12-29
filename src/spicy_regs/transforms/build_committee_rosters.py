"""Transform: build ``committees`` and ``committee_assignments`` from three publishers.

``committees`` is the Congress.gov ``committee`` list route walked whole with
no Congress, every committee of every Congress the publisher records (818
records in four pages, 2026-09-26), one row per ``systemCode``, with the
``committee/{chamber}/{system_code}`` detail folded on where captured under the
per-run cap; ``shape_committee`` refuses a detail whose ``systemCode`` is not
the row's, so a fold never lands on the wrong row. ``committee_assignments`` is
who sits where *today*, from the House Clerk's ``MemberData.xml`` and the
Senate's ``cvc_member_data.xml``: two keyless requests for the current Congress
only, because that is the only Congress those files describe. The House file
states its Congress and the reader proves it against the request; the Senate
file states none, so its rows carry the caller's Congress with
``congress_basis = caller``, once :func:`_senate_seats_unproved` finds that its
seats are that Congress's. It lists full committees only: once it is accepted,
each Senate committee's own file is read for its subcommittees
(:mod:`spicy_regs.transforms.senate_subcommittees`). A vacancy, and a seated
member whose only assignment is the file's ``<committee rank=""/>``
placeholder, have no row.
Needs an api.data.gov key for the two Congress.gov routes; the chamber files
are keyless.

**The route over-declares.** :func:`walk_route` reads past a single
terminal-page count mismatch (what was served is published, both numbers
logged); every other refusal fails the run.

**Incremental.** The list is re-walked whole every run; per listed committee, a
row already published with its detail and the same list ``update_date`` is left
standing (no request, no fresh row), anything else is asked for newest
``update_date`` first under :data:`MAX_DETAILS_PER_RUN`. When the cap or a
refusal stops the ask, a committee not yet published gets its list row with
``detail_captured = false``, and one already published keeps its prior row — a
fresh list-only row must never overwrite a held detail, because the merge
replaces rows whole. A ``401``/``403`` aborts the run.

**Assignments are snapshots.** Each file captured this run replaces every prior
row for its chamber and Congress (:func:`retire_prior_rows`), so a seat the
file no longer lists is gone on the next capture and an earlier Congress keeps
its last capture. The Senate's subcommittee seats are apart: a committee's file
replaces that committee's alone, and one refused, missing, emptied or not shown
to be this Congress's replaces nothing. A chamber whose file was not
established this run keeps its prior rows; a keyless ``401``/``403``
(``CommitteeRosterRefusedError``) from a chamber file aborts.
``senate_paid_ladder`` (the rollup's ``--senate-paid-ladder``) builds the
acquirer that reads today's Senate file through the shared walled-fetch ladder
(:mod:`spicy_regs.sources.senate_roster_ladder`; 3 prior rungs plus up to
``DEFAULT_SESSION_MAX_ATTEMPTS`` ``zyte_session`` retries, up to 6 requests and
~12.1 min worst-case wall time), which aborts the same way when every rung fails.

**Earlier Congresses come from the Congressional Directory** (ss-ehci): one
GovInfo edition per Congress, 113-117, and for the 118th a reviewed reading of its
PDF reconciled with Internet Archive captures of both chamber files
(:mod:`spicy_regs.transforms.directory_rosters`),
read once, when the published table holds no ``congress_basis = directory`` row
for that Congress, or again when named in ``COMMITTEE_ROSTERS_DIRECTORY_REREAD``
(comma-separated Congresses), which first retires that Congress's directory
rows. Every response is retained through the run's ``evidence``; every printed
entry that is not a seat is a ``committee_directory_entries`` row. An edition
that cannot be read is retried next run; a ``401``/``403`` aborts.
"""

from __future__ import annotations

import json
import os
from collections import Counter
from collections.abc import Callable, Mapping
from datetime import date, timedelta
from pathlib import Path
from typing import Any, NamedTuple, Protocol

import httpx
from loguru import logger
from spicy_docs.reading.paged_json import PagedJsonBudget, PagedJsonSourceError
from spicy_docs.schemas.roster_tables import shape_committee, shape_house_assignment, shape_senate_assignment
from spicy_docs.schemas.tables import TableContractError, text
from spicy_docs.sources.congress.committee_rosters import (
    CommitteeRosterAcquirer,
    CommitteeRosterBudget,
    CommitteeRosterError,
    CommitteeRosterRefusedError,
    SenateCvc,
)
from spicy_docs.sources.congress.listing import LIST_ROUTES, MAX_LIMIT, CongressListingReader, list_route_url
from spicy_docs.sources.govinfo.body_acquisition import GovInfoBodyBudget
from spicy_docs.sources.govinfo.directory_rosters import DirectoryRosterError
from spicy_docs.sources.walled_fetch import DEFAULT_SESSION_MAX_ATTEMPTS
from spicy_docs.transport.credentials import CredentialRefusedError, scrub_credential

from spicy_regs.phase_log import annotate
from spicy_regs.sources import r2
from spicy_regs.sources.congress_bills import API_KEY_ENV_VARS, _resolve_api_key
from spicy_regs.sources.senate_committee_files import SenateCommitteeFileAcquirer
from spicy_regs.transforms.build_geo_crosswalks import congress_dates
from spicy_regs.transforms.congress_scope import CONGRESS_BOUNDARY_OVERLAP_DAYS, current_congress, opening_congress
from spicy_regs.transforms.congress_walk import ListingSource, PerRunCap, walk_route
from spicy_regs.transforms.directory_rosters import (
    ARCHIVED_CHAMBER_FILES,
    DIRECTORY_EDITIONS,
    MANUAL_EDITIONS,
    DirectorySource,
    EditionSources,
    directory_congresses_pending,
    interpret_edition,
    read_rows,
    reconcile,
)
from spicy_regs.transforms.senate_subcommittees import CommitteeFiles, new_seats_unproved, subcommittee_seats
from spicy_regs.transforms.table_merge import merge_contract_table, published_table, retire_prior_rows


class RosterSource(Protocol):
    """What this transform needs of the chamber-file acquirer."""

    def acquire_house(
        self, *, congress: int, session: int | None = ..., max_bytes: int | None = ..., archived_at: str | None = ...
    ) -> Any: ...

    def acquire_senate(self, *, max_bytes: int | None = ..., archived_at: str | None = ...) -> Any: ...


LIST_BUDGET = PagedJsonBudget(
    max_requests=500,
    max_page_bytes=8 * 1024 * 1024,
    timeout_seconds=60.0,
    min_request_interval_seconds=0.2,
)

#: Up to ``3 + DEFAULT_SESSION_MAX_ATTEMPTS`` (6) requests per file, paced: the budget resets for each file,
#: the House file takes one, and the Senate file's walled ladder runs 3 prior rungs (direct, Zyte HTTP,
#: Firecrawl) plus up to ``DEFAULT_SESSION_MAX_ATTEMPTS`` (3) Zyte session retries.
#: Worst case on manual ``--senate-paid-ladder`` exhaustion: 6 total requests (5 paid: up to 4 Zyte + 1 Firecrawl)
#: and ~12.1 min wall time (3 x 120 s prior rungs + 360 s session retry deadline + ~11 s request pacing/backoff).
#: The House file is ~557 KB, the Senate file ~68 KB (measured 2026-09-19), well under the per-file defaults.
ROSTER_BUDGET = CommitteeRosterBudget(
    max_requests=3 + DEFAULT_SESSION_MAX_ATTEMPTS,
    max_bytes=4 * 1024 * 1024,
    timeout_seconds=120.0,
    min_request_interval_seconds=1.0,
)

#: One operation per Senate committee file: 27 of them, the largest 29 KB (2026-12-28), about half a minute a night.
#: The first two that get no answer in three attempts end it (``senate_subcommittees.MAX_UNANSWERED``).
COMMITTEE_FILE_BUDGET = CommitteeRosterBudget(
    max_requests=3,
    max_bytes=1024 * 1024,
    timeout_seconds=30.0,
    min_request_interval_seconds=1.0,
)

#: Pages of ``MAX_LIMIT`` for the whole route; its 818 records took four on 2026-09-26.
MAX_PAGES = 10

#: Detail records asked for per run: a whole Congress in one run (~1 minute
#: at the pacing above), bounding a backfill (the 581 committees the unscoped
#: route added to the 119th's 236 take two runs).
MAX_DETAILS_PER_RUN = 300

#: Package metadata (a CDIR package MODS is 2.8-3.0 MB, measured 2026-11-08), committee granules and one PDF.
DIRECTORY_BUDGET = GovInfoBodyBudget(
    max_requests=6,
    # Granules are 7-163 KB; the manual edition's PDF, retained beside its reading, is 11.2 MB.
    max_body_bytes=16 * 1024 * 1024,
    max_metadata_bytes=8 * 1024 * 1024,
    timeout_seconds=120.0,
    min_request_interval_seconds=1.0,
)
DIRECTORY_DISCOVERY_BUDGET = PagedJsonBudget(
    max_requests=10,
    max_page_bytes=8 * 1024 * 1024,
    timeout_seconds=60.0,
    min_request_interval_seconds=1.0,
)
DIRECTORY_REREAD_ENV = "COMMITTEE_ROSTERS_DIRECTORY_REREAD"

NAME = "committees"
ASSIGNMENTS = "committee_assignments"
ENTRIES = "committee_directory_entries"
TRUE = "true"


class SenateSeatsUnproved(RuntimeError):
    """The new Congress is past its first weeks and no Senate file has yet shown its seats.

    Raised once every output is written, carrying them (``outputs``): the rollup publishes them, then fails the run.
    """

    def __init__(self, congress: int, outputs: tuple[Path, Path, Path]) -> None:
        super().__init__(f"No Senate committee seats could be established for Congress {congress}; the rest was built")
        self.outputs = outputs


class HeldCommittee(NamedTuple):
    """The prior table's state for one ``system_code``: list ``update_date`` and whether a detail was captured."""

    update_date: str | None
    detail_captured: str | None


def _held_committees(prior_file: Path | None) -> dict[str, HeldCommittee]:
    if prior_file is None:
        return {}
    import duckdb

    rows = duckdb.sql(f"SELECT system_code, update_date, detail_captured FROM read_parquet('{prior_file}')").fetchall()
    return {str(code): HeldCommittee(update_date, captured) for code, update_date, captured in rows}


def _list_committees(reader: ListingSource) -> list[Mapping[str, Any]]:
    """Every committee the route lists, of every Congress, one record per ``systemCode``, newest first.

    Not scoped to a Congress, because the tables that name committees are not:
    ``committee_meetings`` keeps the previous Congress (its three 118th House
    bodies, such as ``hlvc00``, are on no 119th list) and ``bill_committees``
    reaches the 108th with the bill family's backfill (78 codes on no 119th
    list, all on the 108th-117th lists). The unscoped route lists all of them
    and every Congress's list besides, in four pages where the twelve lists of
    the 108th-119th take twelve; a record listed twice keeps the larger
    ``updateDate``, the row the merge would keep too.
    """
    route = LIST_ROUTES["committee"]
    walk = walk_route(reader, route, list_route_url(route, limit=MAX_LIMIT), max_pages=MAX_PAGES,
                      label="Committees: every Congress")
    by_code: dict[str, Mapping[str, Any]] = {}
    for record in walk.records:
        code = text(record.get("systemCode"))
        if not code:
            logger.warning("Committees: a list record states no systemCode; skipped")
            continue
        held = by_code.get(code)
        if held is None or (text(record.get("updateDate")) or "") > (text(held.get("updateDate")) or ""):
            by_code[code] = record
    return sorted(by_code.values(), key=lambda record: text(record.get("updateDate")) or "", reverse=True)


def _detail_url(record: Mapping[str, Any]) -> str | None:
    """The detail route's URL for one list record, or ``None`` when the reader's code grammar cannot spell it.

    SpicyDocs' grammar is the unscoped list's own (every one of its 817 codes, the
    95 Library of Congress name-authority ids such as ``n79043125`` and ``sp2k00``
    among them, whose details all answered, 2026-09-26). A code outside it stays a
    list-only row and spends no share of the per-run cap.
    """
    try:
        return list_route_url(LIST_ROUTES["committee-detail"], chamber=str(record.get("chamber") or "").lower(),
                              system_code=str(record.get("systemCode")))
    except PagedJsonSourceError:
        return None


def _detail(reader: ListingSource, url: str, code: str) -> Mapping[str, Any] | None:
    """One committee's detail record, or ``None`` when the route did not establish one.

    A ``401``/``403`` propagates and aborts the run; a refusal by the reader
    or a transport failure is this committee's gap, retried next run.
    """
    route = LIST_ROUTES["committee-detail"]
    try:
        for page in reader.records(route, url, max_pages=1):
            for detail in page.records:
                return detail
    except (PagedJsonSourceError, httpx.HTTPError, ConnectionError) as error:
        logger.warning("Committees: detail for {} not established: {}", code, scrub_credential(str(error), ""))
    return None


def _committee_rows(
    listed: list[Mapping[str, Any]], held: Mapping[str, HeldCommittee], reader: ListingSource, max_details: int
) -> list[dict]:
    rows: list[dict] = []
    unchanged = deferred = folded = unaddressable = 0
    cap = PerRunCap(max_details, "Committees: details")
    for record in listed:
        code = str(record.get("systemCode"))
        update_date = text(record.get("updateDate"))
        prior = held.get(code)
        if prior is not None and prior.detail_captured == TRUE and prior.update_date == update_date:
            unchanged += 1
            continue
        url = _detail_url(record)
        unaddressable += url is None
        detail = _detail(reader, url, code) if url is not None and cap.take() else None
        try:
            row = shape_committee(record, detail) if detail is not None else None
        except TableContractError as error:
            logger.warning("Committees: detail for {} refused by the contract: {}", code, error)
            row = None
        if row is None:
            if prior is not None:
                # The prior row — its detail included — stands until a run reaches this committee again.
                deferred += 1
                continue
            try:
                row = shape_committee(record)
            except TableContractError as error:
                logger.warning("Committees: list record {} refused by the contract: {}", code, error)
                continue
        else:
            folded += 1
        rows.append(row)
    logger.info(
        "Committees: {:,} listed — {:,} rows this run ({:,} with a detail), {:,} already folded and unchanged,"
        " {:,} held over, {:,} with a code the detail route cannot spell",
        len(listed),
        len(rows),
        folded,
        unchanged,
        deferred,
        unaddressable,
    )
    return rows


def _has_prior_chamber_rows(prior_file: Path | None, chamber: str, congress: int | None = None) -> bool:
    if prior_file is None or not prior_file.exists():
        return False
    import duckdb
    import pyarrow.parquet as pq

    if "chamber" not in pq.read_schema(prior_file).names:
        return False
    with duckdb.connect() as con:
        return con.execute(
            "SELECT 1 FROM read_parquet(?) WHERE chamber = ? AND congress = coalesce(?, congress) LIMIT 1",
            [str(prior_file), chamber, None if congress is None else str(congress)],
        ).fetchone() is not None


def _serving(terms: list[dict], congress: int) -> set[str]:
    """Who has one Senate term that overlaps the Congress.

    Two terms on either side of it are not enough: Dan Coats, out of the Senate from 1999 to 2011, was of the 112th and
    not the 111th.
    """
    opens, closes = (day.isoformat() for day in congress_dates(congress))
    return {
        term["bioguide_id"]
        for term in terms
        if term["term_type"] == "sen" and term["term_start"] < closes and term["term_end"] > opens
    }


def _term_missing(terms: list[dict]) -> set[str]:
    """Who has a term missing from ``member_terms``, which numbers each person's from 0.

    They may have served it in the last Congress, so one who looks new may not be. A seat of theirs is no proof of a new
    file, and their being without one still counts against it.
    """
    count = Counter(term["bioguide_id"] for term in terms)
    return {term["bioguide_id"] for term in terms if int(term["term_index"]) >= count[term["bioguide_id"]]}


def _new_senators(terms: list[dict], congress: int, today: date) -> dict[str, set[str]]:
    """The senators in office who came in with the Congress and, by these terms, were not in the last one, by party.

    An Independent sits through one of the two parties. A senator who joins after the first weeks says nothing: Mark
    Kelly waited weeks for a committee in December 2020. One appointed in the first weeks and since elected is still
    new, on a second term: Ashley Moody in the 119th.
    """
    first, _ = congress_dates(congress)
    opens, now = first.isoformat(), today.isoformat()
    joined_by = (first + timedelta(days=CONGRESS_BOUNDARY_OVERLAP_DAYS)).isoformat()
    senate = [term for term in terms if term["term_type"] == "sen"]
    in_office = {term["bioguide_id"] for term in senate if term["term_start"] <= now < term["term_end"]}
    new = in_office - _serving(terms, congress - 1)
    parties: dict[str, set[str]] = {}
    for term in senate:
        if term["bioguide_id"] in new and opens <= term["term_start"] <= joined_by:
            parties.setdefault(term["term_party"], set()).add(term["bioguide_id"])
    parties.pop("Independent", None)
    return parties


def _senate_seats_unproved(senators: Any, terms: list[dict], congress: int, today: date, held: bool) -> str | None:
    """Why the Senate file's seats are not shown to be ``congress``'s, or ``None`` when they are.

    The file is written again every morning whatever it holds, so its date and Last-Modified say nothing. Its
    members change before its seats do: on January 16, 2013 it listed all 13 new senators, none with a committee,
    beside the 112th's 391 seats of the other senators, unchanged. So the proof is the new senators' own seats, which
    only this Congress can have given them: more than half of each party's, since each party fills its seats in a
    resolution of its own and a senator sworn in late waits for one.

    Once this Congress's seats are published (``held``), one seated new senator is enough: a file gone back to the
    last Congress's has none, and a senator waiting for a committee no longer stops the others' updates.

    And everyone the file seats must have served in the Congress, as all did in 13 copies of the file from 2012 to
    2026. Anyone else's seat belongs to another Congress, and so may the rest of the file. ``member_terms`` can lack the
    next Congress's terms: on December 28, 2026 it had none that begins in 2027.
    """
    seated = {senator.bioguide_id for senator in senators if senator.committees}
    if terms and (others := sorted(seated - _serving(terms, congress))):
        return f"it seats {', '.join(others)}, without a Senate term in member_terms during it"
    new = _new_senators(terms, congress, today)
    if not new:
        return None if held else "member_terms names no new senator to tell by"
    unsure = _term_missing(terms) & set().union(*new.values())
    counts = new_seats_unproved(new, seated - unsure, held)
    lacking = f"; member_terms lacks a term of {', '.join(sorted(unsure))}" if unsure else ""
    return None if counts is None else f"new senators with a committee: {counts}{lacking}"


def _assignment_rows(
    rosters: RosterSource, congress: int, prior_file: Path | None, *, terms: list[dict], today: date,
    evidence: Any = None,
) -> tuple[list[dict], SenateCvc | None]:
    """Today's seats from both chamber files; a file not established (or a refused Senate read with prior Senate rows)
    leaves its chamber's prior rows, and so does a Senate file whose seats are not shown to be this Congress's.

    The Senate file comes back too once its seats are shown to be: it is what its committees' own files are read
    against.
    """
    rows: list[dict] = []
    try:
        house = rosters.acquire_house(congress=congress)
    except CommitteeRosterRefusedError:
        raise
    except (CommitteeRosterError, httpx.HTTPError, ConnectionError) as error:
        logger.warning("Committee assignments: House file not established: {}", scrub_credential(str(error), ""))
    else:
        roster = house.roster
        observed_at = house.capture.observed_at
        placeholders = sum(member.placeholder_assignments for member in roster.members)
        kinds: Counter[str] = Counter()
        for member in roster.members:
            if member.vacant:
                continue
            for assignment in member.assignments:
                kinds[assignment.kind] += 1
                rows.append(shape_house_assignment(member, assignment, roster=roster, observed_at=observed_at))
        if prior_file is not None:
            retire_prior_rows(prior_file, congress=str(congress), chamber="house")
        logger.info(
            "Committee assignments: House file states Congress {} session {}, published {} — {:,} seats, {:,} vacant,"
            " {:,} assignments {}, {:,} placeholders",
            roster.congress,
            roster.session,
            roster.publish_date,
            len(roster.members),
            roster.vacancies,
            sum(kinds.values()),
            dict(kinds),
            placeholders,
        )
    try:
        senate = rosters.acquire_senate()
    except CommitteeRosterRefusedError as error:
        if not _has_prior_chamber_rows(prior_file, "senate"):
            raise
        if evidence is not None:
            evidence.refusal(error, stage="committee-roster-senate")
        annotate(
            "warning",
            "committee_assignments",
            f"Senate roster refused access ({scrub_credential(str(error), '')}); "
            "House assignments and committees updated and prior Senate rows remain intact",
        )
    except (CommitteeRosterError, httpx.HTTPError, ConnectionError) as error:
        logger.warning("Committee assignments: Senate file not established: {}", scrub_credential(str(error), ""))
    else:
        roster = senate.roster
        observed_at = senate.capture.observed_at
        before = len(rows)
        held = _has_prior_chamber_rows(prior_file, "senate", congress)
        if unproved := _senate_seats_unproved(roster.senators, terms, congress, today, held):
            message = f"Senate file updated {roster.last_update_date} is not shown to hold Congress {congress}'s seats"
            annotate("warning", "committee_assignments", f"{message} ({unproved}); the published Senate rows stand")
            if evidence is not None:
                evidence.event("senate-seats-unproved", congress=str(congress), file_date=roster.last_update_date,
                               reason=unproved)
            return rows, None
        for senator in roster.senators:
            for assignment in senator.committees:
                rows.append(
                    shape_senate_assignment(
                        senator, assignment, congress=congress, roster=roster, observed_at=observed_at
                    )
                )
        if prior_file is not None:
            # Subcommittee seats come from the committees' own files, which replace their own.
            retire_prior_rows(prior_file, congress=str(congress), chamber="senate", is_subcommittee="false")
        logger.info(
            "Committee assignments: Senate file updated {} (states no Congress; rows carry {} from the caller) — {:,} senators, {:,} seats",
            roster.last_update_date,
            congress,
            len(roster.senators),
            len(rows) - before,
        )
        if terms:
            return rows, roster
        # Once published, the member file's own seats are updated even then; no other file can be held to it.
        annotate("warning", "committee_assignments", "member_terms is not available to show whose Congress the Senate "
                 "committees' own files are; their published subcommittee seats stand")  # fmt: skip
    return rows, None


def _directory_rows(
    output_dir: Path,
    directory: DirectorySource,
    rosters: RosterSource,
    pending: list[int],
    reread: set[int],
    committees: Mapping[str, dict],
    members: Mapping[str, dict],
    terms: list[dict],
    priors: Mapping[str, Path | None],
    evidence,
) -> tuple[list[dict], list[dict]]:
    """Seats and non-seat entries for each pending Congress; an edition not read keeps its prior rows."""
    if not members or not terms:
        logger.warning("Committee assignments: members or member_terms unavailable; directory editions wait a run")
        return [], []
    rows: list[dict] = []
    entries: list[dict] = []
    for congress in pending:
        manual = congress in MANUAL_EDITIONS
        package_id = MANUAL_EDITIONS[congress].package_id if manual else DIRECTORY_EDITIONS[congress]
        try:
            capture = directory.edition(package_id)
            archived = _archived_chamber_rows(rosters, congress, evidence) if manual else []
        except (CredentialRefusedError, CommitteeRosterRefusedError):
            raise
        except (DirectoryRosterError, CommitteeRosterError, PagedJsonSourceError, httpx.HTTPError, ConnectionError,
                ValueError) as error:  # fmt: skip
            logger.warning("Committee assignments: {} not read: {}", package_id, scrub_credential(str(error), ""))
            continue
        if capture.edition.congress != str(congress):
            raise DirectoryRosterError(f"{package_id} states Congress {capture.edition.congress}, not {congress}")
        result = interpret_edition(
            capture.edition, capture.granules, committees=committees.values(), terms=terms, members=members,
            observed_at=capture.observed_at, congress_basis="directory-manual" if manual else "directory",
        )  # fmt: skip
        seats = result.rows
        if manual:
            reconciled = reconcile(result.rows, archived)
            seats = reconciled.rows
            path = output_dir / f"directory-reconciliation-{congress}.json"
            path.write_text(json.dumps(reconciled.report, indent=1) + "\n")
            logger.info("Committee assignments: Congress {} reconciliation {}", congress,
                        {k: v for k, v in reconciled.report.items() if k.startswith("seats_")})  # fmt: skip
            if evidence is not None:
                evidence.event("directory-reconciliation", package_id=package_id, congress=str(congress),
                               report=reconciled.report)  # fmt: skip
        for name in (ASSIGNMENTS, ENTRIES):
            prior = priors.get(name)
            if congress in reread and prior is not None:
                retire_prior_rows(prior, congress=str(congress))
        kinds = Counter(d.kind for d in result.dispositions)
        logger.info(
            "Committee assignments: {} (Congress {}, issued {}) — {:,} seats, non-seat entries {}, {:,} corrected",
            package_id, congress, capture.edition.date_issued, len(seats), dict(kinds), len(result.corrections),
        )  # fmt: skip
        for (granule, line, side), (printed, reason) in result.corrections.items():
            logger.info("  corrected {}:{} {} {!r}: {}", granule, line, side, printed, reason)
        if evidence is not None:
            evidence.event(
                "directory-corrections", package_id=package_id, congress=str(congress),
                corrections=[{"granule": g, "line": line, "side": side, "printed": p, "reason": r}
                             for (g, line, side), (p, r) in result.corrections.items()],
                mappings=[{"granule": g, "title": t, "code": c, "how": h} for g, t, c, h in result.mappings],
            )  # fmt: skip
        rows.extend(seats)
        entries.extend(result.entries)
    return rows, entries


def _archived_chamber_rows(rosters: RosterSource, congress: int, evidence) -> list[dict]:
    """Both chamber files as the Internet Archive captured them during ``congress``, retained like any source."""
    stamps = ARCHIVED_CHAMBER_FILES[congress]
    house = rosters.acquire_house(congress=congress, archived_at=stamps["house"])
    senate = rosters.acquire_senate(archived_at=stamps["senate"])
    rows = []
    for acquisition in (house, senate):
        if evidence is not None:
            evidence.capture(acquisition.capture, stage="committee-roster-archive")
    for member in house.roster.members:
        if member.vacant:
            continue
        for assignment in member.assignments:
            row = shape_house_assignment(member, assignment, roster=house.roster, observed_at=house.capture.observed_at)
            rows.append(row | {"source_granule": house.capture.resolved_url})
    for senator in senate.roster.senators:
        for assignment in senator.committees:
            row = shape_senate_assignment(
                senator, assignment, congress=congress, roster=senate.roster, observed_at=senate.capture.observed_at
            )
            rows.append(row | {"source_granule": senate.capture.resolved_url})
    return rows


def _api_key() -> str:
    api_key = _resolve_api_key()
    if not api_key:
        raise RuntimeError(f"Committees need an api.data.gov key (set one of {', '.join(API_KEY_ENV_VARS)})")
    return api_key


def _directory_source(api_key: str, evidence) -> DirectorySource:
    from spicy_regs.sources.retained import RetainedGovInfoBodyAcquirer, RetainedGovInfoDiscoveryReader

    return EditionSources(
        RetainedGovInfoBodyAcquirer(evidence=evidence, budget=DIRECTORY_BUDGET, api_key=api_key),
        RetainedGovInfoDiscoveryReader(evidence=evidence, budget=DIRECTORY_DISCOVERY_BUDGET, api_key=api_key),
    )


def build_committee_rosters(
    output_dir: Path,
    *,
    reader: ListingSource | None = None,
    rosters: RosterSource | None = None,
    committee_files: CommitteeFiles | None = None,
    directory: DirectorySource | None = None,
    evidence=None,
    senate_paid_ladder: bool = False,
    max_details: int = MAX_DETAILS_PER_RUN,
    download_prior: Callable[[str, Path], bool] = r2.download,
    today: date | None = None,
) -> tuple[Path, Path, Path]:
    """Build ``committees.parquet``, ``committee_assignments.parquet`` and ``committee_directory_entries.parquet``.

    :class:`SenateSeatsUnproved` is raised with all three built when a Congress past its opening weeks has no Senate seat.
    """
    today = today or date.today()
    congress = current_congress(today)
    if reader is None:
        reader = CongressListingReader(budget=LIST_BUDGET, api_key=_api_key())
    if rosters is None and committee_files is None:
        # Always direct: ``senate_paid_ladder`` covers the member file alone.
        committee_files = SenateCommitteeFileAcquirer(budget=COMMITTEE_FILE_BUDGET)
    if rosters is None and senate_paid_ladder:
        from spicy_regs.sources.senate_roster_ladder import LadderCommitteeRosterAcquirer

        rosters = LadderCommitteeRosterAcquirer(budget=ROSTER_BUDGET, evidence=evidence)
    rosters = rosters or CommitteeRosterAcquirer(budget=ROSTER_BUDGET)

    priors = {name: published_table(output_dir, name, download_prior) for name in (NAME, ASSIGNMENTS, ENTRIES)}
    entry_rows: list[dict] = []

    # 1. The enumeration, whole, then the detail fold under its cap.
    listed = _list_committees(reader)
    committee_rows = _committee_rows(listed, _held_committees(priors[NAME]), reader, max_details)

    # 2. Today's seats, for the Congress the files describe.
    committees = {str(row["system_code"]): row for row in (*read_rows(priors[NAME]), *committee_rows)}
    members = {str(row["bioguide_id"]): row for row in read_rows(published_table(output_dir, "members", download_prior))}
    terms = read_rows(published_table(output_dir, "member_terms", download_prior))
    assignment_rows, senate = _assignment_rows(
        rosters, congress, priors[ASSIGNMENTS], terms=terms, today=today, evidence=evidence
    )
    replaced: set[tuple[str, str]] = set()
    if senate is not None and committee_files is not None:
        subcommittees = subcommittee_seats(
            committee_files, senate, congress=congress, members=members, committees=committees.values(),
            prior_file=priors[ASSIGNMENTS], evidence=evidence,
            new_senators=set().union(*_new_senators(terms, congress, today).values()) - _term_missing(terms),
        )  # fmt: skip
        assignment_rows += subcommittees.rows
        replaced = subcommittees.replaced
    senate_seats = any(row["chamber"] == "senate" for row in assignment_rows) or _has_prior_chamber_rows(
        priors[ASSIGNMENTS], "senate", congress
    )

    # 3. Earlier Congresses' seats, once each, from their directory editions.
    reread = {int(c) for c in os.environ.get(DIRECTORY_REREAD_ENV, "").split(",") if c.strip()}
    pending = directory_congresses_pending(priors[ASSIGNMENTS], reread)
    if pending and directory is None and evidence is None:
        logger.info("Committee assignments: no source evidence, so directory editions {} are not read", pending)
    elif pending:
        directory = directory or _directory_source(_api_key(), evidence)
        seats, entry_rows = _directory_rows(
            output_dir, directory, rosters, pending, reread, committees, members, terms, priors, evidence
        )
        assignment_rows += seats

    outputs = (
        merge_contract_table(output_dir, NAME, committee_rows, prior_present=priors[NAME] is not None),
        merge_contract_table(output_dir, ASSIGNMENTS, assignment_rows, prior_present=priors[ASSIGNMENTS] is not None,
                             replace_parents=(("congress", "parent_system_code"), replaced)),
        merge_contract_table(output_dir, ENTRIES, entry_rows, prior_present=priors[ENTRIES] is not None),
    )
    if not senate_seats and opening_congress(today) is None:
        raise SenateSeatsUnproved(congress, outputs)
    return outputs
