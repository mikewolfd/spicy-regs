"""Transform: build ``house_district_members.parquet``, who held each House seat in each Congress.

A district number means nothing without its Congress: the lines move, and so do the people. This table is
the step between a place in one Congress (``geo_zip_congressional_districts``) and what happened there: the
member who held the seat, that member's votes (through ``member_vote_terms``), and the election that filled
that Congress (``fec_election_results``).

One row per Congress, seat and House term in ``member_terms``. A term belongs to the Congress it starts in, and
to each later Congress it reaches by more than :data:`OVERHANG_DAYS` days: Puerto Rico's Resident Commissioner
serves four years, while some two-year terms are dated to the day the next Congress first met. A seat that
changed hands has a row for each member, with the days each one served.

Districts carry the Census codes the ZIP Code table uses: 00 for a state with one seat, 98 for a delegate or
the Resident Commissioner. The FEC writes 00 for both, so ``election_district`` keeps its spelling.
``member_terms`` writes 1 for Montana in the 103rd and 104th Congresses and for South Dakota in the 101st and
102nd, when each had one seat; :data:`ONE_SEAT` puts those back to 00.

``contest_year`` and ``contest_term`` name the contest that sent the member, as the FEC files it. A member seated
within :data:`SEATED_LATE_DAYS` days of the Congress opening won the full term, in the year before it. Anyone seated
later won what was left of the term, which the FEC files as unexpired under the cycle that ends with that Congress.

The table is written with the ``members`` family, whose votes and terms the nightly run needs. So a term this
cannot place, or two members on the same days in one seat, is logged and never stops that run.
"""

from __future__ import annotations

from collections import defaultdict
from datetime import date
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
from loguru import logger

from spicy_regs.table_joins import POSTAL_TO_FIPS
from spicy_regs.transforms.build_geo_crosswalks import congress_dates
from spicy_regs.transforms.parquet_rows import write_rows

TABLE = "house_district_members"
OUTPUT = TABLE + ".parquet"
INPUTS = ("members.parquet", "member_terms.parquet")
#: Recorded House votes start in 1990, in the 101st Congress.
FIRST_CONGRESS = 101
#: A term reaching into the next Congress by no more than this ended with the old one.
OVERHANG_DAYS = 30
#: Jurisdictions that send a delegate or a Resident Commissioner instead of a voting member.
DELEGATE_STATES = frozenset({"AS", "DC", "GU", "MP", "PR", "VI"})
#: The latest a full-term winner was seated is 39 days in (Claudia Tenney, February 11, 2021, after a recount), and
#: the earliest special-election winner of a seat empty from the start came 53 days in (Johnny Isakson, February 25, 1999).
SEATED_LATE_DAYS = 45
#: States with one voting seat, and the Congresses they had it in. The 2030 census can change this from the 123rd.
ONE_SEAT = {state: range(FIRST_CONGRESS, 123) for state in ("AK", "DE", "ND", "SD", "VT", "WY")}
ONE_SEAT["MT"] = range(103, 118)
_FIPS = dict(POSTAL_TO_FIPS)

SCHEMA = pa.schema(
    [
        ("congress", pa.int32()),
        ("district_geoid", pa.string()),
        ("state_abbr", pa.string()),
        ("state_fips", pa.string()),
        ("congressional_district", pa.string()),
        ("bioguide_id", pa.string()),
        ("term_index", pa.int64()),
        ("member_name", pa.string()),
        ("party", pa.string()),
        ("service_start", pa.date32()),
        ("service_end", pa.date32()),
        ("member_order", pa.int32()),
        ("seat_member_count", pa.int32()),
        ("election_year", pa.int32()),
        ("election_district", pa.string()),
        ("contest_year", pa.int32()),
        ("contest_term", pa.string()),
    ]
)


def congress_on(day: date) -> int:
    """The Congress sitting on ``day``; each one starts on January 3 of an odd year."""
    congress = (day.year - 1787) // 2
    return congress if day >= congress_dates(congress)[0] else congress - 1


def term_congresses(start: date, end: date) -> list[int]:
    """The Congresses a House term served in, first to last."""
    if end <= start:
        raise ValueError(f"Term ends on {end}, not after it starts on {start}")
    first = congress_on(start)
    return [first, *(c for c in range(first + 1, congress_on(end) + 1)
                     if (end - congress_dates(c)[0]).days > OVERHANG_DAYS)]


def _district(state: str, district: Any, congress: int) -> tuple[str, str]:
    """The Census district code and the FEC's, both two digits, from the crosswalk's unpadded number."""
    text = "" if district is None else str(district)
    if not text.isdecimal() or int(text) > 97:
        raise ValueError(f"Unreadable House district {district!r} in {state}")
    if state in DELEGATE_STATES:
        if int(text):
            raise ValueError(f"{state} has no numbered House district, but a term names {district!r}")
        return "98", "00"
    if int(text) == 1 and congress in ONE_SEAT.get(state, ()):
        return "00", "00"
    return text.zfill(2), text.zfill(2)


def _term_rows(term: dict, member_name: str | None) -> list[dict]:
    """One row for each Congress this House term served in, from :data:`FIRST_CONGRESS` on."""
    start, end = (date.fromisoformat(str(term[column])) for column in ("term_start", "term_end"))
    if end <= congress_dates(FIRST_CONGRESS)[0]:
        return []
    state = term["term_state"]
    fips = _FIPS.get(state)
    if fips is None:
        raise ValueError(f"No Census code for state {state!r}")
    rows = []
    for congress in term_congresses(start, end):
        if congress < FIRST_CONGRESS:
            continue
        opens, closes = congress_dates(congress)
        code, election_district = _district(state, term["term_district"], congress)
        elected = opens.year - 1
        if state == "PR":
            # It elects only in presidential years, and the member list sometimes splits its four-year terms in two.
            elected -= elected % 4
        seated_late = (start - opens).days > SEATED_LATE_DAYS
        rows.append(
            {
                "congress": congress,
                "district_geoid": fips + code,
                "state_abbr": state,
                "state_fips": fips,
                "congressional_district": code,
                "bioguide_id": term["bioguide_id"],
                "term_index": term["term_index"],
                "member_name": member_name,
                "party": term["term_party"],
                "service_start": max(start, opens),
                "service_end": min(end, closes),
                "election_year": elected,
                "election_district": election_district,
                "contest_year": opens.year + 1 if seated_late else elected,
                "contest_term": "unexpired" if seated_late else "full",
            }
        )
    return rows


def seat_rows(members: list[dict], terms: list[dict]) -> list[dict]:
    """The table's rows, by Congress, district and the order in which members served."""
    names = {
        row["bioguide_id"]: row["name_official_full"] or " ".join(filter(None, (row["name_first"], row["name_last"])))
        for row in members
    }
    seats: dict[tuple[int, str], list[dict]] = defaultdict(list)
    for term in terms:
        if term["term_type"] != "rep":
            continue
        try:
            placed = _term_rows(term, names.get(term["bioguide_id"]))
        except ValueError as error:
            logger.warning("House seats: {} term {} left out: {}", term["bioguide_id"], term["term_index"], error)
            continue
        for row in placed:
            seats[row["congress"], row["district_geoid"]].append(row)
    rows = []
    for _, held in sorted(seats.items()):
        held.sort(key=lambda row: (row["service_start"], row["service_end"], row["bioguide_id"]))
        for earlier, later in zip(held, held[1:], strict=False):
            if later["service_start"] < earlier["service_end"]:
                logger.warning(
                    "House seats: {} and {} both hold {} in Congress {} on {}",
                    earlier["bioguide_id"], later["bioguide_id"], later["district_geoid"], later["congress"],
                    later["service_start"],
                )
        order: dict[str, int] = {}
        for row in held:
            order.setdefault(row["bioguide_id"], len(order) + 1)
        rows += [{**row, "member_order": order[row["bioguide_id"]], "seat_member_count": len(order)} for row in held]
    return rows


def build_house_district_members(output_dir: Path) -> Path:
    """Write the table beside the ``members`` and ``member_terms`` it is read from."""
    members = pq.read_table(
        output_dir / "members.parquet", columns=["bioguide_id", "name_first", "name_last", "name_official_full"]
    ).to_pylist()
    terms = pq.read_table(
        output_dir / "member_terms.parquet",
        columns=["bioguide_id", "term_index", "term_type", "term_start", "term_end", "term_state", "term_district",
                 "term_party"],
    ).to_pylist()
    rows = seat_rows(members, terms)
    logger.info("House seats: {:,} rows", len(rows))
    return write_rows(rows, output_dir / OUTPUT, SCHEMA)
