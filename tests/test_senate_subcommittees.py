"""Senate subcommittee seats from the committees' own files: whose they are, which Congress's, and what a gap keeps.

No network: the builder runs over the real clients on a mock transport serving small made-up files. The people are
made up too, except the few whose printed names are the case being tested.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import date
from types import SimpleNamespace

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from spicy_docs.sources.congress.committee_rosters import (
    CommitteeRosterAcquirer,
    CommitteeRosterBudget,
    CommitteeRosterError,
    CommitteeRosterRefusedError,
    CommitteeRosterUnavailableError,
    Senator,
    parse_senate_cvc,
)

from spicy_regs.sources.senate_committee_files import (
    ListedSenator,
    SenateCommitteeFileAcquirer,
    parse_committee_file,
)
from spicy_regs.transforms import build_committee_rosters as bcr
from spicy_regs.transforms import senate_subcommittees as ss
from tests.test_committee_rosters import StubListingReader
from tests.test_incremental_rollups import no_download, seed
from tests.test_senate_seats_congress import numbered

BUDGET = CommitteeRosterBudget(
    max_requests=1, max_bytes=1024 * 1024, timeout_seconds=5.0, min_request_interval_seconds=0.0
)
#: What www.senate.gov answers for a file it does not have (2026-12-28).
NOT_FOUND = (b'<html><head><title>302 Found</title></head><body><p>The document has moved <a href="https://www.senate.gov'
             b'/pagelayout/general/one_item_and_teasers/file_not_found.htm">here</a>.</p></body></html>')  # fmt: skip


def member(person: str, position: str = "Member") -> str:
    """One ``<member>``; ``person`` reads ``First Last,ST,P``."""
    name, state, party = person.split(",")
    first, last = name.rsplit(" ", 1) if " " in name else ("", name)
    return (f"<member><name><first>{first}</first><last>{last}</last></name><state>{state}</state>"
            f"<party>{party}</party><position>{position}</position></member>")  # fmt: skip


def listing(people: list[str]) -> str:
    return f"<members>{''.join(people)}</members>" if people else "<members/>"


def subcommittee(code: str, members: str = "<members/>") -> str:
    return (f"<subcommittee><subcommittee_name>Subcommittee {code}</subcommittee_name><committee_code>{code}"
            f"</committee_code>{members}</subcommittee>")  # fmt: skip


def committee_file(code: str, lists: Mapping[str, list[str]], *, extra: str = "") -> bytes:
    """A committee's file: who is on the committee, under ``SSAF00``, and on each subcommittee, under its own code."""
    own = f"{code}00"
    listed = "".join(subcommittee(sub, listing(people)) for sub, people in lists.items() if sub != own)
    return (f"<committee_membership><committees><majority_party>R</majority_party><committee_name>{code}</committee_name>"
            f"<committee_code>{own}</committee_code>{listing(lists.get(own, []))}{listed}{extra}</committees>"
            "</committee_membership>").encode()  # fmt: skip


def answer(status: int, body: bytes, media_type: str = "text/xml") -> httpx.Response:
    return httpx.Response(status, stream=httpx.ByteStream(body), headers={"content-type": media_type})


# --------------------------------------------------------------------------- the file


def test_every_subcommittee_is_read_and_an_empty_one_is_not_a_missing_one():
    own, (empty, seated) = parse_committee_file(
        committee_file("SSAF", {"SSAF00": [member("Cy Fox,IA,D")], "SSAF14": [],
                                "SSAF13": [member("Ann Lee,AK,R", "Chairman"), member("Bo Ray,AL,D")]}),
        "SSAF",
    )  # fmt: skip
    assert own == (ListedSenator("Cy", "Fox", "IA", "D", "Member"),)
    assert (seated.code, seated.name, len(seated.members)) == ("SSAF13", "Subcommittee SSAF13", 2)
    assert seated.members[0] == ListedSenator("Ann", "Lee", "AK", "R", "Chairman")
    assert (empty.code, empty.members) == ("SSAF14", ())
    assert parse_committee_file(committee_file("SSVA", {}), "SSVA") == ((), ())


@pytest.mark.parametrize(
    ("body", "reason"),
    [
        (b"<html><body>Not found</body></html>", "root must be"),
        (committee_file("SSAP", {}), "states the code SSAP00"),
        (committee_file("SSAF", {"SSAP01": []}), "not its own"),
        (committee_file("SSAF", {}, extra=subcommittee("SSAF00")), "not its own"),
        (committee_file("SSAF", {"SSAF13": []}, extra=subcommittee("SSAF13")), "repeated"),
        (committee_file("SSAF", {}, extra=subcommittee("SSAF13", "")), "without <members>"),
        (committee_file("SSAF", {}).replace(b"<members/>", b""), "without <members>"),
        (committee_file("SSAF", {}, extra="<task_forces/>"), "unknown ['task_forces']"),
    ],
    ids=["a-page", "another-committee", "another-committees-sub", "the-committee-as-a-sub", "listed-twice", "no-list",
         "no-list-of-its-own", "unknown-list"],
)  # fmt: skip
def test_a_file_that_could_hide_a_seat_is_refused(body, reason):
    with pytest.raises(CommitteeRosterError) as refused:
        parse_committee_file(body, "SSAF")
    assert reason in str(refused.value)


@pytest.mark.parametrize(
    ("status", "body", "media_type", "error"),
    [
        (302, NOT_FOUND, "text/html", CommitteeRosterUnavailableError),
        (404, b"gone", "text/html", CommitteeRosterUnavailableError),
        (403, b"denied", "text/html", CommitteeRosterRefusedError),
        (302, b'<a href="https://www.senate.gov/committees/">here</a>', "text/html", CommitteeRosterError),
        (200, b"<html></html>", "text/html", CommitteeRosterError),
    ],
    ids=["redirect-to-not-found", "404", "403", "redirect-elsewhere", "a-page"],
)
def test_no_file_a_refusal_and_an_unreadable_answer_are_told_apart(status, body, media_type, error):
    asked = []

    def serve(request):
        asked.append((str(request.url), request.headers["user-agent"]))
        return answer(status, body, media_type)

    with pytest.raises(CommitteeRosterError) as failure:
        SenateCommitteeFileAcquirer(budget=BUDGET, transport=httpx.MockTransport(serve)).acquire_committee_file("SSAF")
    assert type(failure.value) is error
    [(url, agent)] = asked
    assert url == "https://www.senate.gov/general/committee_membership/committee_memberships_SSAF.xml" and agent


# --------------------------------------------------------------------------- the name


def named(bioguide, first, last, **other):
    return {"bioguide_id": bioguide, "name_first": first, "name_last": last, **other}


def term(bioguide, party, state, start, end, chamber="sen"):
    return {"bioguide_id": bioguide, "term_type": chamber, "term_party": party, "term_state": state,
            "term_start": start, "term_end": end}  # fmt: skip


NAMES = {
    row["bioguide_id"]: row
    for row in (
        named("G000608", "Darline", "Graham Nordone", name_official_full="Darline Graham"),
        named("G000359", "Lindsey", "Graham", name_middle="O.", name_official_full="Lindsey Graham"),
        named("K000383", "Angus", "King", name_middle="Stanley", name_official_full="Angus S. King, Jr."),
        named("S000033", "Bernard", "Sanders", name_nickname="Bernie", name_official_full="Bernard Sanders"),
        named("L000570", "Ben", "Luján", name_middle="Ray", name_official_full="Ben Ray Luján"),
        named("T000001", "John", "Smith", name_middle="Q."),
        named("T000002", "Sam", "Jones"),
        named("T000003", "Samuel", "Jones", name_nickname="Sam"),
        named("T000004", "Pat", "Lone"),
        named("T000005", "Kim", "Blank"),
    )
}
#: Pat Lone is an Independent who is not in ``CAUCUS``, and the member file gives Kim Blank no party.
IN_OFFICE = [("G000608", "SC", "R"), ("K000383", "ME", "I"), ("S000033", "VT", "I"), ("L000570", "NM", "D"),
             ("T000001", "OH", "D"), ("T000002", "TX", "R"), ("T000003", "TX", "R"), ("T000004", "AK", "I"),
             ("T000005", "HI", None)]  # fmt: skip


@pytest.mark.parametrize(
    ("printed", "bioguide", "reason"),
    [
        ("Darline Graham,SC,R", "G000608", None),
        ("Lindsey Graham,SC,R", None, ss.NOBODY),
        ("Angus S. King,ME,D", "K000383", None),
        ("Bernie Sanders,VT,D", "S000033", None),
        ("BERNARD SANDERS,VT,I", "S000033", None),
        ("Angus S. King,ME,I", "K000383", None),
        ("Angus S. King,ME,R", None, ss.NOBODY),
        ("Angus S. King,ME,unknown", None, ss.NOBODY),
        ("Angus S. King,ME,", None, ss.NOBODY),
        ("Bernie Sanders,VT,R", None, ss.NOBODY),
        ("Pat Lone,AK,I", "T000004", None),
        ("Pat Lone,AK,D", None, ss.NOBODY),
        ("Pat Lone,AK,R", None, ss.NOBODY),
        ("Kim Blank,HI,D", None, ss.NOBODY),
        ("Kim Blank,HI,", None, ss.NOBODY),
        ("Ben Ray Lujan,NM,D", "L000570", None),
        ("John Q. Smith,OH,D", "T000001", None),
        ("John Smith,OH,D", "T000001", None),
        ("John X. Smith,OH,D", None, ss.NOBODY),
        ("John Smith,OH,R", None, ss.NOBODY),
        ("John Smith,PA,D", None, ss.NOBODY),
        ("Jon Smith,OH,D", None, ss.NOBODY),
        ("J. Smith,OH,D", None, ss.NOBODY),
        ("Smith,OH,D", None, ss.NOBODY),
        ("Sam Jones,TX,R", None, ss.SEVERAL),
        ("Samuel Jones,TX,R", "T000003", None),
    ],
)
def test_a_name_seats_only_the_senator_it_spells(printed, bioguide, reason):
    """Darline Graham took Lindsey Graham's seat in July 2026: the name is hers, not a misprint of his."""
    senators = [Senator(f"L{who}", who, None, None, None, None, party, state, None, None, None, None, ())
                for who, state, party in IN_OFFICE]  # fmt: skip
    name, state, party = printed.split(",")
    first, _, last = name.rpartition(" ")
    senator, why = ss._Senators(senators, NAMES).find(ListedSenator(first or None, last, state, party or None, None))
    assert (senator and senator.bioguide_id, why) == (bioguide, reason)


# --------------------------------------------------------------------------- a night

#: Agriculture and Judiciary in two Congresses. Two senators stay on Agriculture, one leaves it for Judiciary, one
#: leaves both and the Senate; one of each party, new to the Senate, joins Agriculture. Judiciary gains nobody new to
#: the Senate: there JUDGE loses a subcommittee seat to MOVED.
PEOPLE = {
    "STAYR": "Ada Stay,AL,R", "STAYD": "Ben Stay,CA,D", "MOVED": "Cy Move,AK,R", "GONED": "Di Gone,CO,D",
    "NEWR1": "Ed New,FL,R", "NEWD1": "Flo New,GA,D", "JUDGE": "Gus Judge,IA,R", "LATER": "Hal Late,OK,R",
}  # fmt: skip
OLD_SEATS = {"SSAF": ["STAYR", "STAYD", "MOVED", "GONED"], "SSJU": ["JUDGE", "GONED"], "SSVA": ["STAYR"]}
NEW_SEATS = {"SSAF": ["STAYR", "STAYD", "NEWR1", "NEWD1"], "SSJU": ["JUDGE", "MOVED"], "SSVA": ["STAYR"]}
OLD_FILES = {
    "SSAF": {"SSAF00": OLD_SEATS["SSAF"], "SSAF13": ["STAYR", "GONED", "MOVED"], "SSAF14": ["STAYD"]},
    "SSJU": {"SSJU00": OLD_SEATS["SSJU"], "SSJU01": ["JUDGE"]},
    "SSVA": {"SSVA00": OLD_SEATS["SSVA"]},
}
NEW_FILES = {
    "SSAF": {"SSAF00": NEW_SEATS["SSAF"], "SSAF13": ["STAYR", "NEWD1"], "SSAF14": ["NEWR1", "STAYD"]},
    "SSJU": {"SSJU00": NEW_SEATS["SSJU"], "SSJU01": ["MOVED"]},
    "SSVA": {"SSVA00": NEW_SEATS["SSVA"]},
}
EMPTIED = {code: dict.fromkeys(lists, []) for code, lists in OLD_FILES.items()}
PARTIES = {"R": "Republican", "D": "Democrat"}
TERMS = [
    term(who, PARTIES[person.split(",")[2]], person.split(",")[1],
         "2027-01-03" if who.startswith("NEW") else "2021-01-03", "2027-01-03" if who == "GONED" else "2033-01-03")
    for who, person in PEOPLE.items() if who not in ("JUDGE", "LATER")
]  # fmt: skip
#: JUDGE is new in the 119th: appointed in its first weeks and since elected, as Ashley Moody was. NEWD1, new in the
#: 120th, comes from the House. LATER left it for the Senate near the end of the 119th, as Kevin Hern did.
TERMS += [term("JUDGE", "Republican", "IA", "2025-01-21", "2026-11-03"),
          term("JUDGE", "Republican", "IA", "2026-11-04", "2029-01-03"),
          term("NEWD1", "Democrat", "GA", "2025-01-03", "2027-01-03", "rep"),
          term("LATER", "Republican", "OK", "2025-01-03", "2026-11-30", "rep"),
          term("LATER", "Republican", "OK", "2026-11-30", "2027-01-03")]  # fmt: skip
#: What ``member_terms`` holds until someone adds the new senators: on December 28, 2026 it had none of them.
NOT_YET = [one for one in TERMS if one["term_start"] < "2027"]
#: An earlier term of the same two, who would then be back after skipping the 119th.
BEFORE = [term(who, PARTIES[party], state, "2019-01-03", "2025-01-03")
          for who, state, party in (("NEWR1", "FL", "R"), ("NEWD1", "GA", "D"))]  # fmt: skip
MEMBERS = [named(who, *person.split(",")[0].split(" ")) for who, person in PEOPLE.items()]


def tables(terms):
    """``download_prior`` for a run that finds ``members`` and, unless they are ``None``, these terms."""
    held = {"members.parquet": MEMBERS, **({} if terms is None else {"member_terms.parquet": numbered(terms)})}

    def download(key, path):
        if key not in held:
            return no_download(key, path)
        pq.write_table(pa.Table.from_pylist(held[key]), path)
        return True

    return download


def people(*listed: str) -> list[str]:
    return [member(PEOPLE.get(who, who)) for who in listed]


def member_file(seats: Mapping[str, list[str]]) -> bytes:
    """The Senate's member file: every senator seated somewhere, with their committees."""
    committees: dict[str, list[str]] = {}
    for code, seated in seats.items():
        for who in seated:
            committees.setdefault(who, []).append(code)
    senators = "".join(
        f'<senator lis_member_id="L{who}"><name><first>{PEOPLE[who].split(",")[0].split(" ")[0]}</first>'
        f'<last>{PEOPLE[who].split(",")[0].split(" ")[1]}</last></name><party>{PEOPLE[who].split(",")[2]}</party>'
        f'<state>{PEOPLE[who].split(",")[1]}</state><bioguideId>{who}</bioguideId><committees>'
        + "".join(f'<committee code="{code}00">{code}</committee>' for code in codes) + "</committees></senator>"
        for who, codes in committees.items()
    )  # fmt: skip
    return f"<senators><lastUpdate><date>Monday</date></lastUpdate>{senators}</senators>".encode()


def held(congress: str, who: str, code: str, **other) -> dict:
    """A published Senate row, of a subcommittee when ``code`` is one."""
    parent = None if code.endswith("00") else f"{code[:4]}00"
    return {"congress": congress, "congress_basis": "caller", "chamber": "senate", "system_code": code, "bioguide_id": who,
            "is_subcommittee": "true" if parent else "false", "parent_system_code": parent,
            "observed_at": "2026-12-01T00:00:00Z"} | other  # fmt: skip


def seated(files: Mapping[str, Mapping[str, list[str]]]) -> dict[str, set[str]]:
    """Every subcommittee's seats, without the committees' own lists."""
    return {sub: set(listed) for lists in files.values() for sub, listed in lists.items() if listed and sub[4:] != "00"}


def published(
    congress: str, seats: Mapping[str, list[str]], files: Mapping[str, Mapping[str, list[str]]] = {}
) -> list[dict]:
    full = [held(congress, who, f"{code}00".lower()) for code, seated in seats.items() for who in seated]
    return full + [held(congress, who, sub.lower()) for sub, listed in seated(files).items() for who in sorted(listed)]


#: Every earlier Congress's directory rows, so no edition is asked for, with the subcommittees the files name too.
EARLIER = [held(str(c), "STAYR", code, congress_basis="directory-manual" if c == 118 else "directory")
           for c in range(113, 119) for code in ("ssaf00", "ssaf13")]  # fmt: skip
#: The rest of the 118th's. Since then Agriculture has lost LEFTR and gained GONED, who has STAYD's seat on SSAF13;
#: Judiciary has lost LEFTR and gained JUDGE.
LAST = published("118", {"SSAF": ["MOVED", "STAYD", "LEFTR"], "SSJU": ["GONED", "LEFTR"], "SSVA": ["STAYR"]},
                 {"SSAF": {"SSAF13": ["MOVED", "STAYD"]}})  # fmt: skip


class Night:
    """One night's build: what was asked for, what was reported, and the Senate seats published after it."""

    def __init__(self, tmp_path, capsys, day, *, seats, files, prior, terms=TERMS, member_status=200):
        self.asked: list[str] = []
        self.events: dict[str, dict] = {}
        self.refused: list[tuple[str, str]] = []
        self.kept: list[str] = []

        def serve(request):
            name = request.url.path.rsplit("/", 1)[-1]
            if name == "cvc_member_data.xml":
                return answer(member_status, member_file(seats))
            if name == "MemberData.xml":
                return answer(200, b"<html></html>", "text/html")
            code = name.removeprefix("committee_memberships_").removesuffix(".xml")
            self.asked.append(code)
            got = files.get(code, (302, NOT_FOUND))
            if isinstance(got, Exception):
                raise got
            if isinstance(got, tuple):
                return answer(got[0], got[1], "text/html")
            return answer(200, committee_file(code, {sub: people(*listed) for sub, listed in got.items()}))

        seed(tmp_path, "committee_assignments", prior)
        seed(tmp_path, "committees", [
            {"system_code": code, "parent_system_code": f"{code[:4]}00", "is_current": current}
            for code, current in (("ssaf13", "true"), ("ssaf14", "true"), ("ssaf19", "true"), ("ssaf99", "false"))
        ])  # fmt: skip
        transport = httpx.MockTransport(serve)
        evidence = SimpleNamespace(
            capture=lambda capture, *, stage: self.kept.append(stage),
            refusal=lambda error, *, stage: self.refused.append((type(error).__name__, stage)),
            event=lambda name, **fields: self.events.__setitem__(name, fields),
        )
        _, assignments, _ = bcr.build_committee_rosters(
            tmp_path, reader=StubListingReader(listed=[]), rosters=CommitteeRosterAcquirer(budget=BUDGET, transport=transport),
            committee_files=SenateCommitteeFileAcquirer(budget=BUDGET, transport=transport), evidence=evidence,
            download_prior=tables(terms), today=day,
        )  # fmt: skip
        self.rows = pq.read_table(assignments).to_pylist()
        self.warnings = [line for line in capsys.readouterr().out.splitlines() if line.startswith("::warning")]

    def subcommittees(self, congress: str) -> dict[str, set[str]]:
        found: dict[str, set[str]] = {}
        for row in self.rows:
            if row["congress"] == congress and row["is_subcommittee"] == "true":
                found.setdefault(row["system_code"].upper(), set()).add(row["bioguide_id"])
        return found

    @property
    def outcomes(self) -> dict[str, str]:
        return {code: file["outcome"] for code, file in self.events["senate-subcommittee-seats"]["files"].items()}


@pytest.fixture
def night(tmp_path, capsys):
    return lambda day, **options: Night(tmp_path, capsys, day, **options)


OLD_DAY, NEW_DAY = date(2026, 12, 29), date(2027, 3, 1)
PRIOR_119 = [*EARLIER, *LAST, *published("119", OLD_SEATS)]
HELD_119 = [*EARLIER, *LAST, *published("119", OLD_SEATS, OLD_FILES)]


def test_the_seats_are_published_beside_the_full_committees_and_no_earlier_congress_moves(night):
    done = night(OLD_DAY, seats=OLD_SEATS, files=OLD_FILES, prior=PRIOR_119)
    assert done.subcommittees("119") == seated(OLD_FILES)
    row = next(
        r for r in done.rows if (r["congress"], r["system_code"], r["bioguide_id"]) == ("119", "ssaf13", "GONED")
    )
    assert {name: row[name] for name in ("congress_basis", "chamber", "committee_code", "parent_system_code", "committee_name",
                                         "lis_id", "name_first", "name_last", "party", "state", "position", "rank", "file_date")} == {
        "congress_basis": "caller", "chamber": "senate", "committee_code": "SSAF13", "parent_system_code": "ssaf00",
        "committee_name": "Subcommittee SSAF13", "lis_id": "LGONED", "name_first": "Di", "name_last": "Gone", "party": "D",
        "state": "CO", "position": None, "rank": None, "file_date": None,
    }  # fmt: skip
    earlier = [r for r in done.rows if int(r["congress"]) < 119]
    keys = [{name: row[name] for name in held("", "", "ssaf13")} for row in earlier]
    assert sorted(keys, key=repr) == sorted([*EARLIER, *LAST], key=repr)
    assert done.outcomes == {"SSAF": ss.ACCEPTED, "SSJU": ss.ACCEPTED, "SSVA": ss.NO_SUBCOMMITTEES}
    assert done.kept == [ss.STAGE] * 3 and done.warnings == []


def test_what_is_empty_missing_unlisted_and_without_subcommittees_is_told_apart(night):
    files = {"SSAF": OLD_FILES["SSAF"] | {"SSAF14": []}, "SSVA": OLD_FILES["SSVA"]}
    done = night(OLD_DAY, seats=OLD_SEATS, files=files, prior=HELD_119)
    account = done.events["senate-subcommittee-seats"]
    assert done.outcomes == {"SSAF": ss.ACCEPTED, "SSJU": ss.NO_FILE, "SSVA": ss.NO_SUBCOMMITTEES}
    assert (account["empty"], account["unlisted"]) == (["SSAF14"], ["ssaf19"])
    assert (account["subcommittees"], account["entries"], account["seats"], account["withheld"]) == (2, 3, 3, [])
    # An emptied subcommittee of an accepted file loses its seats; a committee without a file keeps them.
    assert done.subcommittees("119") == {"SSAF13": {"STAYR", "GONED", "MOVED"}, "SSJU01": {"JUDGE"}}
    assert done.refused == [("CommitteeRosterUnavailableError", ss.STAGE)]
    assert len(done.warnings) == 1 and "no file: SSJU" in done.warnings[0]


def test_a_name_that_fits_nobody_is_counted_and_reported_and_its_committees_seats_stand(night):
    """Without her, two of its lists would be published one short."""
    stranger = "Darlene Graham,SC,R"
    changed = OLD_FILES["SSAF"] | {"SSAF13": ["STAYR", "MOVED", stranger], "SSAF14": ["STAYD", stranger]}
    done = night(OLD_DAY, seats=OLD_SEATS, files=OLD_FILES | {"SSAF": changed}, prior=HELD_119)
    assert done.subcommittees("119") == seated(OLD_FILES)
    account = done.events["senate-subcommittee-seats"]
    assert account["withheld"] == [
        {"committee_code": sub, "name": "Darlene Graham (R-SC)", "reason": ss.NOBODY} for sub in ("SSAF13", "SSAF14")
    ]
    assert (account["files"]["SSAF"]["entries"], account["files"]["SSAF"]["seats"]) == (5, 0)
    [warning] = done.warnings
    assert "SSAF (Darlene Graham (R-SC) matches no senator in office (2 of 5 entries))" in warning


def test_a_name_listed_twice_is_reported_and_seated_once(night):
    files = OLD_FILES | {"SSAF": OLD_FILES["SSAF"] | {"SSAF14": ["STAYD", "STAYD"]}}
    done = night(OLD_DAY, seats=OLD_SEATS, files=files, prior=PRIOR_119)
    assert done.subcommittees("119") == seated(OLD_FILES)
    account = done.events["senate-subcommittee-seats"]
    assert account["entries"] == account["seats"] + len(account["withheld"]) == 6
    [warning] = done.warnings
    assert "Ben Stay (D-CA) is listed twice on one subcommittee (SSAF14)" in warning


def test_a_senator_who_joined_late_and_waits_for_a_subcommittee_does_not_hold_the_others_back(night):
    seats = OLD_SEATS | {"SSAF": [*OLD_SEATS["SSAF"], "LATER"]}
    files = OLD_FILES | {"SSAF": {"SSAF00": seats["SSAF"], "SSAF13": ["STAYR", "GONED"], "SSAF14": ["STAYD", "MOVED"]}}
    assert night(OLD_DAY, seats=seats, files=files, prior=HELD_119).subcommittees("119") == seated(files)


# --------------------------------------------------------------------------- the Congress


@pytest.mark.parametrize("known", [False, True], ids=["first-files", "seats-already-published"])
def test_the_last_congresss_lists_are_never_the_new_ones(night, known):
    """The member file shows the 120th's seats; the committees' files still hold the 119th's."""
    prior = [*HELD_119, *published("120", NEW_SEATS, NEW_FILES if known else {})]
    done = night(NEW_DAY, seats=NEW_SEATS, files=OLD_FILES, prior=prior)
    assert done.subcommittees("120") == (seated(NEW_FILES) if known else {})
    assert done.subcommittees("119") == seated(OLD_FILES)
    assert done.outcomes["SSAF"] == ss.UNPROVED
    [warning] = done.warnings
    assert "SSAF (its own list has Cy Move (R-AK), Di Gone (D-CO) and lacks Ed New (R-FL), Flo New (D-GA))" in warning


@pytest.mark.parametrize(
    "terms",
    [TERMS, NOT_YET, [*TERMS, *BEFORE], [*NOT_YET, *BEFORE]],
    ids=["terms-known", "new-terms-missing", "senators-until-2025", "senators-until-2025-new-terms-missing"],
)
@pytest.mark.parametrize("arrived", ["committee-files", "member-file-too"])
def test_the_new_congresss_files_never_replace_the_old_ones_seats(night, arrived, terms):
    """January 2: the 120th's Agriculture file names two who stay and two who join, new or back from before the 119th."""
    seats = OLD_SEATS if arrived == "committee-files" else NEW_SEATS
    done = night(date(2027, 1, 2), seats=seats, files=NEW_FILES, prior=HELD_119, terms=terms)
    assert done.subcommittees("119") == seated(OLD_FILES) and done.subcommittees("120") == {}
    full = {(row["system_code"], row["bioguide_id"]) for row in done.rows
            if row["congress"] == "119" and row["is_subcommittee"] == "false"}  # fmt: skip
    assert full == {(f"{code}00".lower(), who) for code, listed in OLD_SEATS.items() for who in listed}
    [warning] = done.warnings
    if arrived == "committee-files":
        assert (
            "SSAF (its own list has Ed New (R-FL), Flo New (D-GA) and lacks Cy Move (R-AK), Di Gone (D-CO))" in warning
        )
    else:
        assert done.asked == [] and "it seats NEWD1, NEWR1, without a Senate term in member_terms during it" in warning


@pytest.mark.parametrize(
    ("own", "reason"),
    [(["STAYR", "STAYD", "MOVED"], "lacks Di Gone (D-CO))"), ([*OLD_SEATS["SSAF"], "JUDGE"], "has Gus Judge (R-IA))")],
    ids=["one-short", "one-over"],
)
def test_a_committees_own_list_must_be_exactly_the_member_files(night, own, reason):
    """December 2024: Judiciary's file had Adam Schiff where the member file still had Laphonza Butler."""
    files = OLD_FILES | {"SSAF": {"SSAF00": own, "SSAF13": ["STAYR", "MOVED"], "SSAF14": ["STAYD"]}}
    done = night(OLD_DAY, seats=OLD_SEATS, files=files, prior=HELD_119)
    assert done.outcomes["SSAF"] == ss.UNPROVED and done.subcommittees("119") == seated(OLD_FILES)
    assert f"SSAF (its own list {reason}" in done.warnings[0]


def test_someone_who_is_not_on_the_committee_counts_against_the_whole_file(night):
    files = OLD_FILES | {"SSAF": OLD_FILES["SSAF"] | {"SSAF13": ["STAYR", "JUDGE"]}}
    done = night(OLD_DAY, seats=OLD_SEATS, files=files, prior=HELD_119)
    assert done.outcomes["SSAF"] == ss.UNPROVED and done.subcommittees("119") == seated(OLD_FILES)
    assert "Gus Judge (R-IA) is not on the committee (1 of 3 entries)" in done.warnings[0]


@pytest.mark.parametrize("prior", [HELD_119, PRIOR_119], ids=["seats-published", "none-published"])
def test_without_any_terms_no_committees_file_is_read(night, prior):
    done = night(OLD_DAY, seats=OLD_SEATS, files=OLD_FILES, prior=prior, terms=None)
    assert done.asked == [] and done.subcommittees("119") == (seated(OLD_FILES) if prior is HELD_119 else {})
    [warning] = done.warnings
    assert "member_terms is not available" in warning


def test_each_committees_new_seats_are_published_when_its_new_members_have_them(night):
    """Judiciary has organized and Agriculture has not; the 119th's seats stay beside the 120th's."""
    prior = [*HELD_119, *published("120", NEW_SEATS)]
    emptied = {"SSAF": NEW_FILES["SSAF"] | {"SSAF13": [], "SSAF14": []}}
    done = night(NEW_DAY, seats=NEW_SEATS, files=NEW_FILES | emptied, prior=prior)
    assert done.subcommittees("120") == {"SSJU01": {"MOVED"}}
    assert done.subcommittees("119") == seated(OLD_FILES)
    assert done.outcomes == {"SSAF": ss.ALL_EMPTY, "SSJU": ss.ACCEPTED, "SSVA": ss.NO_SUBCOMMITTEES}
    assert done.warnings == [], "a committee that has not organized is ordinary"
    assert night(NEW_DAY, seats=NEW_SEATS, files=NEW_FILES, prior=prior).subcommittees("120") == seated(NEW_FILES)


@pytest.mark.parametrize(
    ("lists", "reason"),
    [
        ({"SSAF13": ["STAYR", "STAYD", "NEWR1"]}, "D 0 of 1, R 1 of 1"),
        ({"SSAF13": ["STAYR"]}, "none of its members new to the Senate has a subcommittee seat"),
        ({"SSAF13": ["STAYR", "GONED", "MOVED"]}, "Di Gone (D-CO) matches no senator in office (1 of 4 entries)"),
    ],
    ids=["one-party-seated", "nobody-new-seated", "the-last-congresss"],
)
def test_a_new_list_of_the_committee_does_not_vouch_for_its_subcommittees(night, lists, reason):
    prior = [*HELD_119, *published("120", NEW_SEATS)]
    files = NEW_FILES | {"SSAF": NEW_FILES["SSAF"] | {"SSAF14": ["STAYD"]} | lists}
    done = night(NEW_DAY, seats=NEW_SEATS, files=files, prior=prior)
    assert done.outcomes["SSAF"] == ss.UNPROVED and reason in done.warnings[0]
    assert "SSAF13" not in done.subcommittees("120")


def lacking(who: list[str], of: str, rows: list[dict]) -> list[dict]:
    """These rows without some members' in the 119th, on the committee or subcommittees whose codes start so."""
    return [
        row
        for row in rows
        if (row["congress"], row["system_code"][: len(of)]) != ("119", of) or row["bioguide_id"] not in who
    ]


#: Judiciary with the same four members in both Congresses, and so the same file.
SAME = ["JUDGE", "STAYR", "STAYD", "MOVED"]
UNCHANGED = {"SSJU": {"SSJU00": SAME, "SSJU01": SAME, "SSJU02": ["STAYR"]}}


@pytest.mark.parametrize("known", [False, True], ids=["first-files", "seats-already-published"])
@pytest.mark.parametrize(
    ("kept", "reason"),
    [
        ([], "only 0 of its members in the last Congress are published, against 4 now"),
        ([held("119", "JUDGE", "ssju01")], "only 0 of its members in the last Congress are published, against 4 now"),
        ([held("119", "JUDGE", "ssju00")], "only 1 of its members in the last Congress are published, against 4 now"),
        ([held("119", who, "ssju00") for who in SAME[:3]], "nobody has left it since the last Congress"),
        (
            [*(held("119", who, "ssju00") for who in SAME[:3]), held("119", "JUDGE", "ssju02")],
            "nobody has left it since the last Congress",
        ),
        (published("119", {"SSJU": SAME}, UNCHANGED), "nobody has left it since the last Congress"),
    ],
    ids=["no-row", "one-subcommittee-row", "one-committee-row", "one-member-missing", "and-a-seat-since-moved", "every-row"],
)  # fmt: skip
def test_an_unchanged_committees_old_file_is_never_the_new_ones(night, kept, reason, known):
    """January 3 and after: Judiciary's file is still the 119th's. The fewer of its 119th rows are published, the more
    of the members who stayed look new, and a seat that moved after it was last published looks lost."""
    seats, held_120 = NEW_SEATS | {"SSJU": SAME}, {"SSJU": {"SSJU02": ["JUDGE"]}} if known else {}
    others = lacking(OLD_SEATS["SSJU"], "ssju", HELD_119)
    done = night(NEW_DAY, seats=seats, files=NEW_FILES | UNCHANGED,
                 prior=[*others, *kept, *published("120", seats, held_120)])  # fmt: skip
    assert done.subcommittees("120") == seated({"SSAF": NEW_FILES["SSAF"]} | held_120)
    assert done.outcomes == {"SSAF": ss.ACCEPTED, "SSJU": ss.UNPROVED, "SSVA": ss.NO_SUBCOMMITTEES}
    [warning] = done.warnings
    assert f"SSJU ({reason})" in warning


def stayd(number: str) -> list[dict]:
    """``TERMS``, but STAYD's only one there begins in 2027. Numbered 1, it says that another came before it."""
    return [*(one for one in TERMS if one["bioguide_id"] != "STAYD"),
            term("STAYD", "Democrat", "CA", "2027-01-03", "2033-01-03") | {"term_index": number}]  # fmt: skip


@pytest.mark.parametrize("known", [False, True], ids=["first-files", "seats-already-published"])
@pytest.mark.parametrize(
    ("missing", "terms"),
    [(["STAYD"], TERMS), (OLD_SEATS["SSAF"], TERMS),
     (["STAYD"], [term("STAYD", "Democrat", "CA", "2021-01-03", "2027-01-03"), *stayd("1")]), (["STAYD"], stayd("1")),
     (["STAYR"], stayd("0"))],
    ids=["one-of-four", "all-four", "one-of-four-re-elected", "one-of-four-and-their-first-term",
         "one-of-four-and-anothers-term-misdated"],
)  # fmt: skip
def test_a_member_whose_last_seats_are_missing_vouches_for_no_old_list(night, missing, terms, known):
    """MOVED and GONED have left Agriculture. Its file lists the new members of the committee over the 119th's
    subcommittees less those two, and whoever stayed without a published row in the 119th looks new there."""
    held_120 = NEW_FILES if known else {}
    prior = [*lacking(missing, "ssaf", HELD_119), *published("120", NEW_SEATS, held_120)]
    files = NEW_FILES | {"SSAF": NEW_FILES["SSAF"] | {"SSAF13": ["STAYR"], "SSAF14": ["STAYD"]}}
    done = night(NEW_DAY, seats=NEW_SEATS, files=files, prior=prior, terms=terms)
    assert done.outcomes["SSAF"] == ss.UNPROVED
    assert done.subcommittees("120") == seated(held_120 or {"SSJU": NEW_FILES["SSJU"]})
    [warning] = done.warnings
    assert "SSAF (none of its members new to the Senate has a subcommittee seat)" in warning


def test_a_seat_of_someone_new_to_the_senate_is_proof_without_the_last_congresss_rows(night):
    prior = [*lacking(OLD_SEATS["SSAF"], "ssaf", HELD_119), *published("120", NEW_SEATS)]
    assert night(NEW_DAY, seats=NEW_SEATS, files=NEW_FILES, prior=prior).subcommittees("120") == seated(NEW_FILES)


#: Judiciary when it gains nobody new to the Senate. GONED has left it, and in ``LOST`` JUDGE has left SSJU01.
STAYED = ["JUDGE", "STAYR", "STAYD"]
WAS = {"SSJU": {"SSJU00": [*STAYED, "GONED"], "SSJU01": STAYED, "SSJU02": ["STAYD", "GONED"]}}
LOST = {"SSJU01": ["STAYR", "STAYD"], "SSJU02": ["STAYD"]}
NO_LOSS = "nobody on it is new to the Senate, and nobody who stayed has lost a subcommittee seat"


@pytest.mark.parametrize("known", [False, True], ids=["first-files", "seats-already-published"])
@pytest.mark.parametrize(
    ("lists", "now", "missing", "of", "reason"),
    [
        (LOST, STAYED, ["STAYD"], "ssju", None),
        ({"SSJU01": STAYED, "SSJU02": ["STAYD"]}, STAYED, ["STAYD"], "ssju", NO_LOSS),
        ({"SSJU01": [], "SSJU02": ["STAYD"]}, STAYED, ["STAYD"], "ssju", NO_LOSS),
        ({"SSJU01": ["STAYD"], "SSJU02": ["STAYD"]}, STAYED, ["STAYD"], "ssju", NO_LOSS),
        (LOST, STAYED, ["STAYD"], "ssju00", "nobody on it is new since the last Congress"),
        (LOST, STAYED, ["STAYD", "STAYR"], "ssju", "only 2 of its members in the last Congress are published, against 3 now"),
        (LOST, [*STAYED, "NEWD1"], ["STAYD"], "ssju", "none of its members new to the Senate has a subcommittee seat"),
    ],
    ids=["a-seat-lost", "the-old-lists", "one-of-them-emptied", "one-emptied-of-a-party", "known-by-a-subcommittee-row",
         "too-few-rows", "someone-new-unseated"],
)  # fmt: skip
def test_where_nobody_is_new_to_the_senate_a_lost_seat_is_the_proof(night, lists, now, missing, of, reason, known):
    """STAYD's rows are missing, so STAYD looks new and would vouch for the 119th's lists."""
    seats, held_120 = NEW_SEATS | {"SSJU": now}, {"SSJU": {"SSJU02": ["JUDGE"]}} if known else {}
    prior = [*lacking(OLD_SEATS["SSJU"], "ssju", HELD_119),
             *lacking(missing, of, published("119", {"SSJU": WAS["SSJU"]["SSJU00"]}, WAS)),
             *published("120", seats, held_120)]  # fmt: skip
    done = night(NEW_DAY, seats=seats, files=NEW_FILES | {"SSJU": {"SSJU00": now} | lists}, prior=prior)
    assert done.outcomes["SSJU"] == (ss.UNPROVED if reason else ss.ACCEPTED)
    assert done.subcommittees("120") == seated({"SSAF": NEW_FILES["SSAF"]} | (held_120 if reason else {"SSJU": lists}))
    assert [f"SSJU ({reason})" in warning for warning in done.warnings] == ([True] if reason else [])


def test_once_published_one_seated_new_member_is_enough(night):
    prior = [*HELD_119, *published("120", NEW_SEATS, NEW_FILES)]
    files = NEW_FILES | {"SSAF": NEW_FILES["SSAF"] | {"SSAF13": ["STAYR", "NEWR1"], "SSAF14": ["STAYD"]}}
    assert night(NEW_DAY, seats=NEW_SEATS, files=files, prior=prior).subcommittees("120") == seated(files)


# --------------------------------------------------------------------------- a gap keeps what is published


def test_lists_emptied_all_at_once_remove_nothing(night):
    done = night(OLD_DAY, seats=OLD_SEATS, files=EMPTIED, prior=HELD_119)
    assert done.subcommittees("119") == seated(OLD_FILES)
    assert done.outcomes == {"SSAF": ss.ALL_EMPTY, "SSJU": ss.ALL_EMPTY, "SSVA": ss.NO_SUBCOMMITTEES}


@pytest.mark.parametrize("prior", [HELD_119, PRIOR_119], ids=["seats-published", "none-published"])
def test_a_403_stops_the_asking_and_the_run_goes_on(night, prior):
    denied = dict.fromkeys(OLD_FILES, (403, b"denied"))
    done = night(OLD_DAY, seats=OLD_SEATS, files=denied, prior=prior)
    assert done.asked == ["SSAF"], "refused once, the Senate is not asked again"
    assert done.outcomes == {"SSAF": ss.REFUSED, "SSJU": ss.NOT_ASKED, "SSVA": ss.NOT_ASKED}
    assert done.subcommittees("119") == (seated(OLD_FILES) if prior is HELD_119 else {})
    full = {r["bioguide_id"] for r in done.rows if r["congress"] == "119" and r["system_code"] == "ssaf00"}
    assert full == set(OLD_SEATS["SSAF"]), "the member file's own seats are still refreshed"
    assert done.refused == [("CommitteeRosterRefusedError", ss.STAGE)]
    [warning] = done.warnings
    assert "refused: SSAF" in warning and "keeps its published subcommittee seats" in warning


def test_a_403_part_way_keeps_the_committees_not_reached(night):
    files = OLD_FILES | {"SSAF": OLD_FILES["SSAF"] | {"SSAF13": ["STAYR", "GONED"]}, "SSJU": (403, b"denied")}
    done = night(OLD_DAY, seats=OLD_SEATS, files=files, prior=HELD_119)
    assert done.subcommittees("119") == {"SSAF13": {"STAYR", "GONED"}, "SSAF14": {"STAYD"}, "SSJU01": {"JUDGE"}}


def test_a_member_file_refused_or_unproved_leaves_the_committees_unasked(night):
    refused = night(OLD_DAY, seats=OLD_SEATS, files=OLD_FILES, prior=HELD_119, member_status=403)
    old_seats = night(date(2027, 1, 4), seats=OLD_SEATS, files=OLD_FILES, prior=HELD_119)
    for done in (refused, old_seats):
        assert done.asked == [] and done.subcommittees("119") == seated(OLD_FILES)
    assert old_seats.subcommittees("120") == {}


def test_a_server_that_stops_answering_is_not_waited_on_for_every_file(night):
    down = {**dict.fromkeys(OLD_FILES, httpx.ConnectTimeout("no answer")), "SSVA": OLD_FILES["SSVA"]}
    done = night(OLD_DAY, seats=OLD_SEATS, files=down, prior=HELD_119)
    assert done.asked == ["SSAF", "SSJU"] and done.subcommittees("119") == seated(OLD_FILES)
    assert done.outcomes == {"SSAF": ss.UNANSWERED, "SSJU": ss.UNANSWERED, "SSVA": ss.NOT_ASKED}


def test_an_unreadable_file_is_its_own_committees_gap(night):
    files = OLD_FILES | {"SSAF": (200, b"<html></html>"), "SSJU": OLD_FILES["SSJU"] | {"SSJU02": ["JUDGE"]}}
    done = night(OLD_DAY, seats=OLD_SEATS, files=files, prior=HELD_119)
    assert done.outcomes == {"SSAF": ss.UNREADABLE, "SSJU": ss.ACCEPTED, "SSVA": ss.NO_SUBCOMMITTEES}
    assert done.subcommittees("119") == seated(OLD_FILES) | {"SSJU02": {"JUDGE"}}


def test_the_committee_files_are_asked_for_directly_even_with_the_paid_ladder_on(tmp_path, monkeypatch):
    """``--senate-paid-ladder`` is for the member file: no committee file is ever asked for through a proxy."""
    asked = []

    class Direct:
        def __init__(self, *, budget):
            assert budget.min_request_interval_seconds >= 1

        def acquire_committee_file(self, code):
            asked.append(code)
            raise CommitteeRosterRefusedError(code)

    class Ladder:
        def __init__(self, **_):
            pass

        def acquire_house(self, **_):
            raise CommitteeRosterError("not this test's")

        def acquire_senate(self, **_):
            return SimpleNamespace(roster=parse_senate_cvc(member_file(OLD_SEATS)),
                                   capture=SimpleNamespace(observed_at="2026-12-29T04:00:00Z"))  # fmt: skip

    monkeypatch.setattr(bcr, "SenateCommitteeFileAcquirer", Direct)
    monkeypatch.setattr("spicy_regs.sources.senate_roster_ladder.LadderCommitteeRosterAcquirer", Ladder)
    seed(tmp_path, "committee_assignments", PRIOR_119)
    bcr.build_committee_rosters(tmp_path, reader=StubListingReader(), download_prior=tables(TERMS), senate_paid_ladder=True,
                                today=OLD_DAY)  # fmt: skip
    assert asked == ["SSAF"]
