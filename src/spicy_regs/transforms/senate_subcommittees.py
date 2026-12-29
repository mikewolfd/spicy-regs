"""Senate subcommittee seats for ``committee_assignments``, from each committee's own membership file (#604).

The Senate's member file seats senators on full committees only. The committee files
(:mod:`spicy_regs.sources.senate_committee_files`) list the subcommittees but give no member id and state no Congress
or date; nearly all are written again every morning, so ``Last-Modified`` says nothing either. They are read only
once the member file is shown to hold this Congress's seats, and then each must answer two questions.

**Who is this?** A printed name seats someone only when exactly one senator in office has its state, its party and,
in ``members`` or the member file, that spelling of the name (:func:`_name_key`). Nothing nearer is tried.

**Which Congress is this?** All four of these must hold, and one that cannot be checked does not:

1. The file's own list of the committee is exactly who the member file seats there. Of the 12 committees with
   subcommittees, every pair of a committee file and a member file from either side of January 3, 2025 differs (70 of
   70), and 35 of 36 pairs within three weeks of each other in one Congress agree; in the other, Adam Schiff took
   Laphonza Butler's seat between the two (Internet Archive captures of 2024-25 and the Senate's files of 2026-12-28).
2. Everyone on its subcommittees is on the committee, as in all 2,523 entries of those files. A name that fits nobody
   counts against the file too: it can be another Congress's senator, and without it the list would be one short.
3. Its subcommittee lists are not the last Congress's. Where a published row of that Congress is missing, an old member
   looks new, so the proof is one that no missing row can feign. Where senators who came in with this Congress sit on
   the committee, one of them has a subcommittee seat. Where none does, someone who stayed on the committee is off a
   subcommittee that still seats others of their party. In the 72 changes of these committees from the 113th Congress to
   the 119th, the first held in 59 and the second in the other 13. A seat that moved after it was last published could
   feign the second, so there the last Congress's published members must also number at least three quarters of today's
   (they were at least seven eighths), and one of them must have left. Appropriations had the same 31 members in the
   115th's directory and the 116th's: such a committee's lists could be either Congress's, and are not used.
4. The committee's new members hold subcommittee seats, as the member file's do (:func:`new_seats_unproved`), so lists
   still being filled do not pass. New are those without a published seat on the committee or one of its subcommittees
   in the last Congress.

What this cannot see: old lists can still pass on a committee where nobody is new to the Senate and someone has left,
if a seat moved after it was last published and a member they seat has no published row from then.

**A file that is not accepted removes nothing.** In January 2025 the Senate emptied every subcommittee list within
days and filled each committee's again when it organized, in February to April. Only an accepted file replaces its
committee's rows, and only for this Congress; every other committee keeps what is published. Each file, subcommittee
and name is accounted for in the ``senate-subcommittee-seats`` event.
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

STAGE = "senate-committee-file"

#: What became of a committee's file. The first three are ordinary: a committee has no subcommittees, or has not
#: organized them yet. The rest are reported, and leave its published rows standing.
ACCEPTED, NO_SUBCOMMITTEES, ALL_EMPTY = "accepted", "no subcommittees", "all subcommittees empty"
UNPROVED, NO_FILE, UNREADABLE = "not shown to be this Congress's", "no file", "unreadable"
REFUSED, UNANSWERED, NOT_ASKED = "refused", "unanswered", "not asked"

#: Why a listed name seats no one. Any but the last counts against its whole file.
NOBODY, SEVERAL = "matches no senator in office", "matches more than one senator in office"
OFF_COMMITTEE, TWICE = "is not on the committee", "is listed twice on one subcommittee"

#: Independents by the party they sit with: Angus King and Bernie Sanders. The member file calls them ``I`` and the
#: committee files ``D``. One who is not here matches only ``I``, so if the committee files print a party instead,
#: their committees keep what is published, with a warning, until they are added.
CAUCUS = {"K000383": "D", "S000033": "D"}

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
    senator: Senator
    spellings: set[tuple[str, str]]

    def fits(self, name: str, initials: str, party: str | None) -> bool:
        """Whether a printed name and party are this senator's; a line without a party is nobody's.

        A middle initial may be missing on one side, never different.
        """
        parties = {self.senator.party, CAUCUS.get(self.senator.bioguide_id)} - {None}
        return party in parties and any(
            name == known and (not initials or not theirs or initials == theirs) for known, theirs in self.spellings
        )


def _spellings(member: Mapping[str, Any]) -> set[tuple[str, str]]:
    """The names ``members`` gives: first name or nickname with the surname, and the official full name."""
    middle, last = (member.get("name_middle") or "")[:1], member.get("name_last")
    given = [name for name in (member.get("name_first"), member.get("name_nickname")) if name and last]
    names = [*(f"{first} {middle} {last}" for first in given), member.get("name_official_full")]
    return {_name_key(name) for name in names if name}


class _Senators:
    """The senators in office, by every spelling of their names."""

    def __init__(self, senators: Iterable[Senator], members: Mapping[str, Mapping[str, Any]]) -> None:
        self.known: dict[str | None, list[_Known]] = defaultdict(list)
        for senator in senators:
            listed = _name_key(f"{senator.first} {senator.last}")
            spellings = _spellings(members.get(senator.bioguide_id, {})) | {listed}
            self.known[senator.state].append(_Known(senator, spellings))

    def find(self, listed: ListedSenator) -> tuple[Senator | None, str | None]:
        """The one senator in office this line names, or ``None`` and why it names none."""
        name, initials = _name_key(f"{listed.first or ''} {listed.last or ''}")
        found = [known.senator for known in self.known[listed.state] if known.fits(name, initials, listed.party)]
        return (found[0], None) if len(found) == 1 else (None, SEVERAL if found else NOBODY)


type _Seat = tuple[ListedSubcommittee, ListedSenator, Senator]


class _Published(NamedTuple):
    """What is published, by committee."""

    #: This Congress's subcommittees.
    subcommittees: dict[str, set[str]]
    #: The last Congress's members, and its subcommittee seats as (subcommittee, member).
    members: dict[str, set[str]]
    seats: dict[str, set[tuple[str, str]]]


def _published(prior_file: Path | None, congress: int) -> _Published:
    found = _Published(defaultdict(set), defaultdict(set), defaultdict(set))
    if prior_file is not None:
        import duckdb

        with duckdb.connect() as con:
            seats = con.execute(
                "SELECT congress, system_code, parent_system_code, bioguide_id FROM read_parquet(?) "
                "WHERE chamber = 'senate' AND congress IN (?, ?)",
                [str(prior_file), str(congress), str(congress - 1)],
            ).fetchall()
        for of, code, parent, who in seats:
            if of == str(congress):
                if parent:
                    found.subcommittees[parent].add(code)
            elif parent:
                found.seats[parent].add((code, who))
            else:
                found.members[code].add(who)
    return found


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
) -> tuple[list[_Seat], list[dict[str, str]]]:
    """Every entry of one file: the seats it gives, and the names that seat no one, with why."""
    seats: dict[tuple[str, str], _Seat] = {}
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


def _own_list_differs(file: CommitteeFile, senators: _Senators, sitting: Mapping[str, Senator]) -> str | None:
    """How the file's own list of the committee differs from who the member file seats there."""
    found = {listed: senators.find(listed)[0] for listed in file.members}
    own = {senator.bioguide_id for senator in found.values() if senator is not None}
    has = [str(listed) for listed, senator in found.items() if senator is None or senator.bioguide_id not in sitting]
    lacks = [str(ListedSenator(senator.first, senator.last, senator.state, senator.party, None))
             for who, senator in sitting.items() if who not in own]  # fmt: skip
    differences = [f"{verb} {', '.join(names)}" for verb, names in (("has", has), ("lacks", lacks)) if names]
    return f"its own list {' and '.join(differences)}" if differences else None


def _strangers(withheld: Iterable[Mapping[str, str]], entries: int) -> str | None:
    """The names on its subcommittees that are nobody's on the committee, each with its count."""
    names = Counter(f"{one['name']} {one['reason']}" for one in withheld if one["reason"] != TWICE)
    return ", ".join(f"{name} ({n} of {entries} entries)" for name, n in names.items()) or None


def _lists_unproved(
    committee: str,
    sitting: Mapping[str, Senator],
    seats: Iterable[_Seat],
    published: _Published,
    new_senators: set[str],
) -> str | None:
    """Why the subcommittee lists are not shown to be this Congress's, or ``None`` when they are."""
    before, seats_before = published.members[committee], published.seats[committee]
    seats_now = {(sub.code.lower(), senator.bioguide_id) for sub, _, senator in seats}
    seated, known = {who for _, who in seats_now}, before | {who for _, who in seats_before}
    new = {
        party: {who for who, senator in sitting.items() if senator.party == party and who not in known}
        for party in ("D", "R")
    }
    if came_in := new_senators & (new["D"] | new["R"]):
        if not came_in & seated:
            return "none of its members new to the Senate has a subcommittee seat"
    elif 4 * len(before) < 3 * len(sitting):
        return f"only {len(before)} of its members in the last Congress are published, against {len(sitting)} now"
    elif before <= sitting.keys():
        return "nobody has left it since the last Congress"
    else:
        parties = {(code, sitting[who].party) for code, who in seats_now}
        gone = seats_before - seats_now
        if not any(who in sitting and (code, sitting[who].party) in parties for code, who in gone):
            return "nobody on it is new to the Senate, and nobody who stayed has lost a subcommittee seat"
    if not any(new.values()):
        return "nobody on it is new since the last Congress"
    counts = new_seats_unproved(new, seated, committee in published.subcommittees)
    return f"new members with a subcommittee seat: {counts}" if counts else None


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
    members: Mapping[str, Mapping[str, Any]],
    committees: Iterable[Mapping[str, Any]],
    prior_file: Path | None,
    new_senators: set[str],
    evidence: Any = None,
) -> SubcommitteeSeats:
    """Read every committee's file once; ``roster`` is the member file, already shown to hold ``congress``'s seats, and
    ``new_senators`` came in with it.

    A refusal stops the asking, as do :data:`MAX_UNANSWERED` files without an answer; any other failed read is that
    committee's alone. None of them raises.
    """
    senators = _Senators(roster.senators, members)
    published = _published(prior_file, congress)
    sitting: dict[str, dict[str, Senator]] = defaultdict(dict)
    for senator in roster.senators:
        for assignment in senator.committees:
            sitting[assignment.system_code][senator.bioguide_id] = senator
    expected = {code: set(subs) for code, subs in published.subcommittees.items()}
    for row in committees:
        if row["parent_system_code"] and row["is_current"] == "true":
            expected.setdefault(str(row["parent_system_code"]), set()).add(str(row["system_code"]))

    found = SubcommitteeSeats()
    unanswered, stopped = 0, False
    for parent in sorted({*sitting, *published.subcommittees}):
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
        seats, withheld = _seated(file, senators, sitting[parent])
        entries = len(seats) + len(withheld)
        if not entries:
            outcome, reason = ALL_EMPTY if file.subcommittees else NO_SUBCOMMITTEES, None
        else:
            reason = (
                _own_list_differs(file, senators, sitting[parent])
                or _strangers(withheld, entries)
                or _lists_unproved(parent, sitting[parent], seats, published, new_senators)
            )
            outcome = UNPROVED if reason else ACCEPTED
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
            "entries": entries,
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
    # Any other name that seats no one is in the reason its file was not accepted.
    problems += [f"{one['name']} {TWICE} ({one['committee_code']})" for one in found.withheld if one["reason"] == TWICE]
    if problems:
        annotate(
            "warning",
            "committee_assignments",
            f"Senate subcommittees, Congress {congress} — {'; '.join(problems)}. A committee whose file was not "
            "accepted keeps its published subcommittee seats",
        )
