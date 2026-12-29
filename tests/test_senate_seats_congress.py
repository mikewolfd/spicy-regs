"""Which Congress the Senate's committee file is published under: the file states none, and is redated every morning."""

from __future__ import annotations

from collections import Counter
from datetime import date
from operator import itemgetter
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from spicy_docs.sources.congress.committee_rosters import parse_house_member_data, parse_senate_cvc

from spicy_regs.transforms import build_committee_rosters as bcr
from tests.test_committee_rosters import HOUSE_XML, StubListingReader
from tests.test_incremental_rollups import no_download, seed

OLD, MIDDLE, NEW = ("2021-01-03", "2027-01-03"), ("2023-01-03", "2029-01-03"), ("2027-01-03", "2033-01-03")
#: Three senators who stay, one of them new in the 119th; two who leave; one re-elected; four new ones, the last late.
TERMS = [
    ("STAYN", "Democrat", "2025-01-03", "2031-01-03"),
    ("STAYD", "Democrat", *MIDDLE), ("STAYR", "Republican", *MIDDLE), ("GONED", "Democrat", *OLD),
    ("GONER", "Republican", *OLD), ("BACKR", "Republican", *OLD), ("BACKR", "Republican", *NEW),
    ("NEWD", "Democrat", *NEW), ("NEWR1", "Republican", *NEW), ("NEWR2", "Republican", *NEW),
    ("LATER", "Republican", "2027-01-14", "2033-01-03"),
]  # fmt: skip
OLD_FILE = {"STAYD": "SSAF00", "STAYR": "SSAF00", "STAYN": "SSJU00", "GONED": "SSJU00", "GONER": "SSJU00", "BACKR": "SSFI00"}
#: January 16, 2013: the new senators are listed, without a committee, beside the old seats of the others.
MEMBERS_ONLY = {"STAYD": "SSAF00", "STAYR": "SSAF00", "STAYN": "SSJU00", "BACKR": "SSFI00",
                "NEWD": None, "NEWR1": None, "NEWR2": None}  # fmt: skip
ONE_PARTY = MEMBERS_ONLY | {"NEWR1": "SSJU00", "NEWR2": "SSJU00"}
NEW_FILE = ONE_PARTY | {"STAYD": "SSFI00", "NEWD": "SSJU00", "LATER": None}


def senate_file(seats, stamp):
    senators = "".join(
        f'<senator lis_member_id="L{person}"><bioguideId>{person}</bioguideId><committees>'
        + (f'<committee code="{code}">Committee {code}</committee>' if code else "") + "</committees></senator>"
        for person, code in seats.items()
    )  # fmt: skip
    return f"<senators><lastUpdate><date>{stamp:%A, %B %d, %Y}</date></lastUpdate>{senators}</senators>".encode()


def numbered(terms):
    """Each person's terms numbered from 0 in order, as ``member_terms`` has them; one with a number keeps it."""
    rows, count = [], Counter()
    for term in sorted(terms, key=itemgetter("term_start")):
        rows.append({"term_index": str(count[term["bioguide_id"]])} | term)
        count[term["bioguide_id"]] += 1
    return rows


def held(congress, person, code):
    return {"congress": congress, "congress_basis": "caller", "chamber": "senate", "system_code": code.lower(),
            "is_subcommittee": "false", "bioguide_id": person, "observed_at": "2026-12-31T00:00:00Z"}  # fmt: skip


PRIOR = [held("119", person, code) for person, code in OLD_FILE.items()]


def run(tmp_path, day, seats, *, prior=PRIOR, terms=TERMS):
    """One night on ``day``; the House file still states the 119th, and the Senate's is stamped that morning."""

    class Files:
        def acquire_house(self, *, congress, **_):
            return SimpleNamespace(roster=parse_house_member_data(HOUSE_XML, congress=congress),
                                   capture=SimpleNamespace(observed_at=f"{day}T04:00:00Z"))  # fmt: skip

        def acquire_senate(self, **_):
            return SimpleNamespace(roster=parse_senate_cvc(senate_file(seats, day)),
                                   capture=SimpleNamespace(observed_at=f"{day}T04:00:00Z"))  # fmt: skip

    def download(key, path):
        if key != "member_terms.parquet" or terms is None:
            return no_download(key, path)
        pq.write_table(pa.Table.from_pylist(numbered([
            {"bioguide_id": who, "term_type": "sen", "term_party": party, "term_start": start, "term_end": end,
             **({"term_index": number[0]} if number else {})}
            for who, party, start, end, *number in terms
        ])), path)  # fmt: skip
        return True

    seed(tmp_path, "committee_assignments", prior)
    return bcr.build_committee_rosters(
        tmp_path, reader=StubListingReader(), rosters=Files(), download_prior=download, today=day
    )


def senate(outputs):
    """Each Congress's Senate seats, with the day they were read."""
    seats: dict[str, dict] = {}
    for row in pq.read_table(outputs[1]).to_pylist():
        if row["chamber"] == "senate":
            seats.setdefault(row["congress"], {})[row["bioguide_id"]] = (row["system_code"].upper(), row["observed_at"][:10])
    return seats


HELD_119 = {person: (code, "2026-12-31") for person, code in OLD_FILE.items()}


def test_the_old_congress_is_refreshed_to_its_last_day(tmp_path):
    assert senate(run(tmp_path, date(2027, 1, 2), OLD_FILE)) == {
        "119": {person: (code, "2027-01-02") for person, code in OLD_FILE.items()}
    }


#: What ``member_terms`` holds until someone adds the new senators.
NOT_YET = [term for term in TERMS if term[2] < "2027"]



def lacking(*people):
    """``TERMS`` without an earlier term of these senators': the one they have begins in 2027 and is numbered 1."""
    return [(*term, "1") if term[0] in people else term
            for term in TERMS if term[0] not in people or term[2] > "2027"]  # fmt: skip


#: One senator's terms on either side of the 119th.
AWAY, BACK = ("AWAY", "Republican", "2019-01-03", "2025-01-03"), ("AWAY", "Republican", *NEW)


@pytest.mark.parametrize("terms", [TERMS, NOT_YET], ids=["terms-known", "new-senators-terms-missing"])
def test_the_next_congresss_seats_do_not_replace_the_old_ones_early(tmp_path, capsys, terms):
    assert senate(run(tmp_path, date(2027, 1, 2), NEW_FILE, terms=terms)) == {"119": HELD_119}
    assert "Congress 119's seats (it seats NEWD, NEWR1, NEWR2, without a Senate term" in capsys.readouterr().out


@pytest.mark.parametrize("terms", [[AWAY, BACK], [AWAY]], ids=["terms-known", "new-term-missing"])
def test_a_senator_back_after_skipping_a_congress_has_no_seat_in_it(tmp_path, capsys, terms):
    """In office until 2025 and again from 2027. The file that seats them is the 120th's, whoever else it seats."""
    back = OLD_FILE | {"AWAY": "SSJU00"}
    assert senate(run(tmp_path, date(2027, 1, 2), back, terms=[*TERMS, *terms])) == {"119": HELD_119}
    assert "seats (it seats AWAY, without a Senate term in member_terms during it)" in capsys.readouterr().out


def test_a_senator_back_after_skipping_a_congress_has_a_seat_in_the_next(tmp_path):
    seats = senate(run(tmp_path, date(2027, 1, 20), NEW_FILE | {"AWAY": "SSJU00"}, terms=[*TERMS, AWAY, BACK]))
    assert seats["120"]["AWAY"] == ("SSJU00", "2027-01-20") and seats["119"] == HELD_119


@pytest.mark.parametrize(
    ("day", "seats"),
    [(date(2027, 1, 3), OLD_FILE), (date(2027, 1, 4), OLD_FILE), (date(2027, 1, 17), MEMBERS_ONLY),
     (date(2027, 1, 20), ONE_PARTY), (date(2027, 1, 20), NEW_FILE | {"GONED": "SSJU00"})],
    ids=["january-3", "january-4", "members-before-seats", "one-party-seated", "someone-who-left-still-seated"],
)  # fmt: skip
def test_a_file_dated_today_with_old_seats_is_not_the_new_congress(tmp_path, capsys, day, seats):
    assert senate(run(tmp_path, day, seats)) == {"119": HELD_119}
    assert "is not shown to hold Congress 120's seats" in capsys.readouterr().out


def test_a_new_senator_with_a_term_missing_still_counts_against_a_file_that_seats_one_party(tmp_path, capsys):
    """NEWD, the Democrats' only new senator, may have served the missing term in the 119th, or not."""
    assert senate(run(tmp_path, date(2027, 1, 20), ONE_PARTY, terms=lacking("NEWD"))) == {"119": HELD_119}
    assert "Democrat 0 of 1, Republican 2 of 3; member_terms lacks a term of NEWD)" in capsys.readouterr().out


def test_the_new_seats_are_published_once_new_senators_have_them_and_the_old_ones_stay(tmp_path):
    """A senator sworn in late, still without a committee, does not hold the file back."""
    seats = senate(run(tmp_path, date(2027, 1, 20), NEW_FILE))
    assert seats["119"] == HELD_119
    assert seats["120"] == {person: (code, "2027-01-20") for person, code in NEW_FILE.items() if code}


@pytest.mark.parametrize("terms", [None, NOT_YET], ids=["absent", "not-updated"])
def test_without_the_new_senators_terms_nothing_is_relabelled(tmp_path, terms):
    assert senate(run(tmp_path, date(2027, 1, 20), NEW_FILE, terms=terms)) == {"119": HELD_119}


def test_a_congress_still_without_senate_seats_after_its_first_weeks_fails_with_the_rest_built(tmp_path):
    assert senate(run(tmp_path, date(2027, 2, 16), MEMBERS_ONLY)) == {"119": HELD_119}
    with pytest.raises(bcr.SenateSeatsUnproved) as failure:
        run(tmp_path, date(2027, 2, 17), MEMBERS_ONLY)
    assert senate(failure.value.outputs) == {"119": HELD_119}


def test_a_senator_who_joins_or_leaves_later_does_not_hold_the_file_back(tmp_path):
    """JOIN0 is back in the Senate after some years."""
    joined = [("JOIN0", "Democrat", "2019-01-03", "2025-01-03"),
              *((f"JOIN{n}", "Democrat", "2027-05-20", "2033-01-03") for n in range(3))]  # fmt: skip
    left = [(f"LEFT{n}", "Republican", "2027-01-03", "2027-05-01") for n in range(3)]
    seats = senate(run(tmp_path, date(2027, 6, 1), NEW_FILE | {"JOIN0": None}, terms=[*TERMS, *joined, *left]))
    assert seats["120"]["NEWD"] == ("SSJU00", "2027-06-01")


PUBLISHED = [*PRIOR, *(held("120", person, code) for person, code in NEW_FILE.items() if code)]


@pytest.mark.parametrize(
    ("seats", "terms"),
    [(NEW_FILE | {"APPT": None}, [*TERMS, ("APPT", "Democrat", "2027-05-20", "2029-01-03")]),
     (NEW_FILE | {"APPT": None}, TERMS), (NEW_FILE | {"NEWD": None}, TERMS), (NEW_FILE, lacking("NEWD")),
     (NEW_FILE, None)],
    ids=["appointee-without-a-committee", "or-a-term-yet", "a-partys-only-new-senator-unassigned",
         "or-with-a-term-missing", "no-terms"],
)  # fmt: skip
def test_once_published_the_new_seats_keep_updating(tmp_path, seats, terms):
    updated = seats | {"STAYR": "SSBU00"}
    after = senate(run(tmp_path, date(2027, 6, 1), updated, prior=PUBLISHED, terms=terms))
    assert after == {
        "119": HELD_119, "120": {person: (code, "2027-06-01") for person, code in updated.items() if code}
    }  # fmt: skip


@pytest.mark.parametrize("seats", [OLD_FILE, MEMBERS_ONLY], ids=["old-file", "new-members-old-seats"])
def test_a_file_gone_back_to_the_old_seats_leaves_the_published_new_ones(tmp_path, capsys, seats):
    before = senate(run(tmp_path, date(2027, 6, 1), NEW_FILE, prior=PUBLISHED))
    prior = [row | {"observed_at": "2027-06-01T04:00:00Z"} if row["congress"] == "120" else row for row in PUBLISHED]
    assert senate(run(tmp_path, date(2027, 6, 2), seats, prior=prior)) == before
    assert "is not shown to hold Congress 120's seats" in capsys.readouterr().out


@pytest.mark.parametrize(
    "people", [("NEWD", "NEWR1", "NEWR2", "LATER"), ("BACKR",)], ids=["every-new-senator", "one-re-elected"]
)
def test_old_seats_replace_no_new_ones_when_terms_are_missing(tmp_path, capsys, people):
    """The new senators, none of them seated, still count. BACKR, seated in both Congresses, now looks new."""
    after = senate(run(tmp_path, date(2027, 6, 2), MEMBERS_ONLY, prior=PUBLISHED, terms=lacking(*people)))
    assert after["120"] == {person: (code, "2026-12-31") for person, code in NEW_FILE.items() if code}
    assert len(after["120"]) == 7 and after["119"] == HELD_119
    assert f"member_terms lacks a term of {', '.join(sorted(people))})" in capsys.readouterr().out


def test_the_rollup_publishes_the_rest_before_it_fails(tmp_path, monkeypatch):
    from spicy_regs.pipelines.rollups import committee_rosters as rollup

    outputs = (tmp_path / "a", tmp_path / "b", tmp_path / "c")

    def build(work, **_):
        raise bcr.SenateSeatsUnproved(120, outputs)

    monkeypatch.setattr(rollup, "build_committee_rosters", build)
    monkeypatch.setattr(rollup.CommitteeRostersRollup, "build_tables", lambda self, out, builder, **_: builder(out))
    pipeline = rollup.CommitteeRostersRollup(output_dir=tmp_path)
    pipeline.source_evidence = None
    assert pipeline.build(tmp_path) == outputs
    assert isinstance(pipeline.deferred_failure, bcr.SenateSeatsUnproved)
