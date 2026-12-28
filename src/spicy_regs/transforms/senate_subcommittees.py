"""Senate subcommittee seats for ``committee_assignments``, from each committee's own membership file (#604).

The Senate's member file seats senators on full committees only. The committee files
(:mod:`spicy_regs.sources.senate_committee_files`) list the subcommittees but give no member id and state no Congress
or date; nearly all are written again every morning, so ``Last-Modified`` says nothing either. They are read only
once the member file is shown to hold this Congress's seats, and then each must answer two questions.

**Who is this?** A printed name seats someone only when exactly one senator in office has its state, its party and,
in ``members`` or the member file, that spelling of the name (:func:`_name_key`). Nothing nearer is tried: a name
that fits nobody, or two senators, seats no one and is counted and reported.

**Which Congress is this?** Every file is held to the member file's seats twice. Everyone on a subcommittee must sit
on the committee: that is so of all 2,523 entries in 59 files of 2024-26, while each of 11 committees' lists either
side of January 3, 2025 has one to eight people who were not on it in the other Congress. And the committee's new
members must hold subcommittee seats, which only this Congress can have given them: the proof the member file itself
gives (:func:`new_seats_unproved`).

**A file that seats nobody removes nothing.** In January 2025 the Senate emptied every subcommittee list within days
and filled each committee's again when it organized, in February to April (Internet Archive captures, read
2026-12-28). Only an accepted file replaces its committee's rows, and only for this Congress; every other committee
keeps what is published. Each file, subcommittee and name is accounted for in the ``senate-subcommittee-seats`` event.
"""

from __future__ import annotations

from collections import Counter, defaultdict
from collections.abc import Collection, Iterable, Mapping
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any, NamedTuple, Protocol

import httpx
from loguru import logger
from spicy_docs.schemas.roster_tables import shape_senate_assignment
from spicy_docs.sources.congress.committee_rosters import (
    CommitteeRosterError,
    CommitteeRosterRefusedError,
    CommitteeRosterUnavailableError,
    SenateCommitteeAssignment,
    SenateCvc,
    Senator,
)
from spicy_docs.sources.govinfo.directory_rosters import normalize_name
from spicy_docs.transport.credentials import scrub_credential

from spicy_regs.phase_log import annotate
from spicy_regs.sources.senate_committee_files import CommitteeFile, ListedSenator, ListedSubcommittee
from spicy_regs.transforms.build_geo_crosswalks import congress_dates

STAGE = "senate-committee-file"

#: What became of a committee's file. The first three are ordinary: a committee has no subcommittees, or has not
#: organized them yet. The rest are reported, and leave its published rows standing.
ACCEPTED, NO_SUBCOMMITTEES, ALL_EMPTY = "accepted", "no subcommittees", "all subcommittees empty"
UNPROVED, NO_FILE, UNREADABLE = "not shown to be this Congress's", "no file", "unreadable"
REFUSED, UNANSWERED, NOT_ASKED = "refused", "unanswered", "not asked"

#: Why a listed name seats no one.
NOBODY, SEVERAL = "matches no senator in office", "matches more than one senator in office"
TWICE, LEFT = "is listed twice on one subcommittee", "is no longer in office"
OFF_COMMITTEE, ELSEWHEN = "is not on the committee", "held no seat in this Congress"
#: One such name, and the whole list is another Congress's.
ANOTHER_CONGRESS = (OFF_COMMITTEE, ELSEWHEN)

#: Unanswered files (three attempts each) after which the server is taken to be down.
MAX_UNANSWERED = 2


class CommitteeFiles(Protocol):
    def acquire_committee_file(self, code: str) -> CommitteeFile: ...


@dataclass
class SubcommitteeSeats:
    """One night's rows, and an account of every file, subcommittee and name behind them."""

    rows: list[dict] = field(default_factory=list)
    #: The (Congress, committee) pairs whose published subcommittee rows these replace.
    replaced: set[tuple[str, str]] = field(default_factory=set)
    #: By file code: ``outcome``, and once read its ``subcommittees``, ``entries``, ``seats`` and any ``reason``.
    files: dict[str, dict[str, Any]] = field(default_factory=dict)
    empty: list[str] = field(default_factory=list)
    #: Current at Congress.gov, or published, but absent from the committee's file: not the same as empty.
    unlisted: list[str] = field(default_factory=list)
    withheld: list[dict[str, str]] = field(default_factory=list)


def new_seats_unproved(new: Mapping[str, Collection[str]], seated: Collection[str], held: bool) -> str | None:
    """Why seats are not shown to be this Congress's, by the people only it can have seated; ``None`` when they are.

    ``new`` is those people by party. More than half of each party's must be seated, since each party fills its
    seats on its own; once some of this Congress's seats are published (``held``), one is enough.
    """
    counts = {party: (len(set(people) & set(seated)), len(people)) for party, people in sorted(new.items()) if people}
    if not counts:
        return None if held else "nobody new to tell by"
    if any(n for n, _ in counts.values()) if held else all(2 * n > total for n, total in counts.values()):
        return None
    return ", ".join(f"{party} {n} of {total}" for party, (n, total) in counts.items())


def _name_key(name: str) -> tuple[str, str]:
    """A normalized name without its middle initials, and those initials."""
    first, *rest = normalize_name(name).split() or [""]
    return " ".join([first, *(word for word in rest if len(word) > 1)]), "".join(w for w in rest if len(w) == 1)


class _Known(NamedTuple):
    bioguide_id: str
    party: str | None
    spellings: set[tuple[str, str]]

    def fits(self, name: str, initials: str, party: str | None) -> bool:
        """Whether a printed name and party are this senator's.

        A middle initial may be missing on one side, never different. An Independent is printed under the party
        they sit with (Angus King and Bernie Sanders as ``D``).
        """
        return (party == self.party or self.party not in ("D", "R")) and any(
            name == known and (not initials or not theirs or initials == theirs) for known, theirs in self.spellings
        )


def _spellings(member: Mapping[str, Any]) -> set[tuple[str, str]]:
    """The names ``members`` gives: first name or nickname with the surname, and the official full name."""
    middle, last = (member.get("name_middle") or "")[:1], member.get("name_last")
    given = [name for name in (member.get("name_first"), member.get("name_nickname")) if name and last]
    names = [*(f"{first} {middle} {last}" for first in given), member.get("name_official_full")]
    return {_name_key(name) for name in names if name}


class _Senators:
    """Who a printed line can name: a senator in office, or one of the Congresses around it who seats no one."""

    def __init__(self, roster: SenateCvc, terms: Iterable[Mapping[str, Any]],
                 members: Mapping[str, Mapping[str, Any]], congress: int) -> None:  # fmt: skip
        opens, closes = (day.isoformat() for day in congress_dates(congress))
        recent = congress_dates(congress - 1)[0].isoformat()
        latest: dict[str, Mapping[str, Any]] = {}
        served: dict[str, bool] = {}
        for term in terms:
            if term["term_type"] == "sen" and term["term_end"] > recent:
                who = term["bioguide_id"]
                latest[who] = term
                served[who] = served.get(who, False) or (term["term_start"] < closes and term["term_end"] > opens)
        # The member file can still list a senator whose last term ended before this Congress.
        self.in_office = {s.bioguide_id: s for s in roster.senators if served.get(s.bioguide_id, True)}
        self.known: dict[tuple[str | None, str | None], list[_Known]] = defaultdict(list)
        for who, senator in self.in_office.items():
            spellings = _spellings(members.get(who, {})) | {_name_key(f"{senator.first} {senator.last}")}
            self.known[None, senator.state].append(_Known(who, senator.party, spellings))
        for who, term in latest.items():
            if who not in self.in_office:
                known = _Known(who, (term["term_party"] or "")[:1], _spellings(members.get(who, {})))
                self.known[LEFT if served[who] else ELSEWHEN, term["term_state"]].append(known)

    def find(self, listed: ListedSenator) -> tuple[Senator | None, str | None]:
        """The one senator in office this line names, or ``None`` and why it names none."""
        name, initials = _name_key(f"{listed.first or ''} {listed.last or ''}")
        for reason in (None, LEFT, ELSEWHEN):
            found = [k.bioguide_id for k in self.known[reason, listed.state] if k.fits(name, initials, listed.party)]
            if found:
                if reason is None and len(found) == 1:
                    return self.in_office[found[0]], None
                return None, reason or SEVERAL
        return None, NOBODY


def _published(prior_file: Path | None, congress: int) -> tuple[dict[str, set[str]], dict[str, set[str]]]:
    """This Congress's published subcommittees by committee, and who sat on each full committee in the last one."""
    subcommittees: dict[str, set[str]] = defaultdict(set)
    last: dict[str, set[str]] = defaultdict(set)
    if prior_file is not None:
        import duckdb

        with duckdb.connect() as con:
            seats = con.execute(
                "SELECT congress, system_code, parent_system_code, bioguide_id FROM read_parquet(?) "
                "WHERE chamber = 'senate' AND congress IN (?, ?)",
                [str(prior_file), str(congress), str(congress - 1)],
            ).fetchall()
        for of, code, parent, who in seats:
            if of == str(congress) and parent:
                subcommittees[parent].add(code)
            elif of != str(congress) and not parent:
                last[code].add(who)
    return subcommittees, last


def _row(sub: ListedSubcommittee, listed: ListedSenator, senator: Senator, *, roster: SenateCvc, congress: int,
         parent: str, observed_at: str) -> dict:  # fmt: skip
    """One seat, with the name, state and party as this file prints them and ``Member`` left out as the plain case."""
    printed = replace(senator, first=listed.first, last=listed.last, state=listed.state, party=listed.party)
    seat = SenateCommitteeAssignment(sub.code, sub.name, None if listed.position == "Member" else listed.position)
    # The shaper knows the member file, which lists only full committees and dates itself.
    return shape_senate_assignment(printed, seat, congress=congress, roster=roster, observed_at=observed_at) | {
        "system_code": sub.code.lower(), "is_subcommittee": "true", "parent_system_code": parent, "file_date": None,
    }  # fmt: skip


def _seated(
    file: CommitteeFile, senators: _Senators, on_committee: Collection[str]
) -> tuple[list[tuple[ListedSubcommittee, ListedSenator, Senator]], list[dict[str, str]]]:
    """Every entry of one file: the seats it gives, and the names that seat no one, with why."""
    seats: dict[tuple[str, str], tuple[ListedSubcommittee, ListedSenator, Senator]] = {}
    withheld: list[dict[str, str]] = []
    for sub in file.subcommittees:
        for listed in sub.members:
            senator, reason = senators.find(listed)
            if senator is not None and senator.bioguide_id not in on_committee:
                reason = OFF_COMMITTEE
            elif senator is not None and (sub.code, senator.bioguide_id) in seats:
                reason = TWICE
            if senator is None or reason is not None:
                withheld.append({"committee_code": sub.code, "name": str(listed), "reason": str(reason)})
            else:
                seats[sub.code, senator.bioguide_id] = (sub, listed, senator)
    return list(seats.values()), withheld


def _verdict(file: CommitteeFile, seated: Collection[str], withheld: Iterable[Mapping[str, str]],
             new: Mapping[str, Collection[str]], held: bool) -> tuple[str, str | None]:  # fmt: skip
    """What a file that was read is taken for, and why it is not this Congress's if it is not shown to be."""
    if not any(sub.members for sub in file.subcommittees):
        return ALL_EMPTY if file.subcommittees else NO_SUBCOMMITTEES, None
    if strangers := {f"{one['name']} {one['reason']}" for one in withheld if one["reason"] in ANOTHER_CONGRESS}:
        return UNPROVED, ", ".join(sorted(strangers))
    if not seated:
        return UNPROVED, "no listed name is a senator in office"
    counts = new_seats_unproved(new, seated, held)
    return (ACCEPTED, None) if counts is None else (UNPROVED, f"new members with a subcommittee seat: {counts}")


def _failure(error: Exception) -> str:
    if isinstance(error, CommitteeRosterUnavailableError):
        return NO_FILE
    if isinstance(error, CommitteeRosterRefusedError):
        return REFUSED
    if isinstance(error, httpx.HTTPStatusError):
        return REFUSED if error.response.status_code == 429 else UNREADABLE
    return UNREADABLE if isinstance(error, CommitteeRosterError) else UNANSWERED


def subcommittee_seats(
    source: CommitteeFiles,
    roster: SenateCvc,
    *,
    congress: int,
    terms: Iterable[Mapping[str, Any]],
    members: Mapping[str, Mapping[str, Any]],
    committees: Iterable[Mapping[str, Any]],
    prior_file: Path | None,
    evidence: Any = None,
) -> SubcommitteeSeats:
    """Read every committee's file once; ``roster`` is the member file, already shown to hold ``congress``'s seats.

    A refusal stops the asking, as do :data:`MAX_UNANSWERED` files without an answer; any other failed read is that
    committee's alone. None of them raises.
    """
    senators = _Senators(roster, terms, members, congress)
    held, last = _published(prior_file, congress)
    sitting: dict[str, dict[str, set[str]]] = defaultdict(lambda: defaultdict(set))
    for senator in roster.senators:
        for assignment in senator.committees:
            sitting[assignment.system_code][senator.party or ""].add(senator.bioguide_id)
    expected = {code: set(subs) for code, subs in held.items()}
    for row in committees:
        if row["parent_system_code"] and row["is_current"] == "true":
            expected.setdefault(str(row["parent_system_code"]), set()).add(str(row["system_code"]))

    found = SubcommitteeSeats()
    unanswered, stopped = 0, False
    for parent in sorted({*sitting, *held}):
        code = parent.removesuffix("00").upper()
        if stopped:
            found.files[code] = {"outcome": NOT_ASKED}
            continue
        try:
            file = source.acquire_committee_file(code)
        except (CommitteeRosterError, httpx.HTTPError, ConnectionError) as error:
            outcome = _failure(error)
            unanswered += outcome == UNANSWERED
            stopped = outcome == REFUSED or unanswered == MAX_UNANSWERED
            found.files[code] = {"outcome": outcome, "reason": scrub_credential(str(error), "")}
            if evidence is not None:
                evidence.refusal(error, stage=STAGE)
            continue
        if evidence is not None:
            evidence.capture(file.capture, stage=STAGE)
        parties = sitting[parent]
        seats, withheld = _seated(file, senators, set().union(*parties.values()))
        # Without the last Congress's seats there is no telling who is new.
        new = {party: people - last[parent] for party, people in parties.items() if last and party in ("D", "R")}
        seated = {senator.bioguide_id for _, _, senator in seats}
        outcome, reason = _verdict(file, seated, withheld, new, bool(held.get(parent)))
        if outcome == ACCEPTED:
            found.replaced.add((str(congress), parent))
            found.rows += [_row(*seat, roster=roster, congress=congress, parent=parent,
                                observed_at=file.capture.observed_at) for seat in seats]  # fmt: skip
        found.withheld += withheld
        found.empty += [sub.code for sub in file.subcommittees if not sub.members]
        found.unlisted += sorted(expected.get(parent, set()) - {sub.code.lower() for sub in file.subcommittees})
        found.files[code] = {
            "outcome": outcome,
            "subcommittees": len(file.subcommittees),
            "entries": sum(len(sub.members) for sub in file.subcommittees),
            "seats": len(seats) if outcome == ACCEPTED else 0,
            **({"reason": reason} if reason else {}),
        }
    _report(found, congress, evidence)
    return found


def _report(found: SubcommitteeSeats, congress: int, evidence: Any) -> None:
    """Log the account, keep it as evidence, and warn of whatever a person should look at."""
    by_outcome: dict[str, list[str]] = defaultdict(list)
    for code, file in found.files.items():
        by_outcome[file["outcome"]].append(f"{code} ({file['reason']})" if file.get("reason") else code)
    totals = {what: sum(file.get(what, 0) for file in found.files.values()) for what in ("subcommittees", "entries")}
    logger.info(
        "Committee assignments: Senate committee files, Congress {} — {}; {:,} subcommittees with {:,} entries, {:,} seats"
        " to publish; empty {}; not listed {}",
        congress, {outcome: len(codes) for outcome, codes in by_outcome.items()}, totals["subcommittees"],
        totals["entries"], len(found.rows), found.empty, found.unlisted,
    )  # fmt: skip
    if evidence is not None:
        evidence.event("senate-subcommittee-seats", congress=str(congress), files=found.files, seats=len(found.rows),
                       empty=found.empty, unlisted=found.unlisted, withheld=found.withheld, **totals)  # fmt: skip
    problems = [
        f"{outcome}: {', '.join(codes)}"
        for outcome, codes in by_outcome.items()
        if outcome not in (ACCEPTED, NO_SUBCOMMITTEES, ALL_EMPTY)
    ]
    # A name that condemns its whole file is already in that file's reason.
    names = Counter((one["name"], one["reason"]) for one in found.withheld if one["reason"] not in ANOTHER_CONGRESS)
    problems += [f"{name} {reason} ({n} of {totals['entries']} entries)" for (name, reason), n in names.items()]
    if problems:
        annotate(
            "warning",
            "committee_assignments",
            f"Senate subcommittees, Congress {congress} — {'; '.join(problems)}. A committee whose file was not "
            "accepted keeps its published subcommittee seats",
        )
