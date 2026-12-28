"""Who held each House seat in each Congress, and the links it makes to ZIP Codes, votes and elections."""

from datetime import date

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs.pipelines.rollups.members import MembersRollup
from spicy_regs.transforms.build_house_district_members import (
    OUTPUT,
    SCHEMA,
    build_house_district_members,
    congress_on,
    seat_rows,
    term_congresses,
)


def _term(bioguide, start, end, state="TN", district="7", *, index=0, chamber="rep", party="Republican"):
    return {"bioguide_id": bioguide, "term_index": index, "term_type": chamber, "term_start": start, "term_end": end,
            "term_state": state, "term_district": district, "term_party": party}


def _member(bioguide, full=None, first="Ann", last="Lee"):
    return {"bioguide_id": bioguide, "name_official_full": full, "name_first": first, "name_last": last}


@pytest.mark.parametrize("day, congress", [
    ("1989-01-03", 101), ("2025-01-02", 118), ("2025-01-03", 119), ("2026-12-31", 119), ("2027-01-03", 120),
])
def test_a_congress_starts_on_january_3(day, congress):
    assert congress_on(date.fromisoformat(day)) == congress


def test_a_term_belongs_to_the_congress_it_serves_not_the_one_its_last_days_touch():
    def served(start, end):
        return term_congresses(date.fromisoformat(start), date.fromisoformat(end))

    assert served("2023-01-03", "2025-01-03") == [118]
    assert served("1991-01-03", "1993-01-05") == [102]
    assert served("2025-01-03", "2029-01-03") == [119, 120]
    # Sworn in for the last days of a Congress after a special election.
    assert served("2022-12-13", "2023-01-03") == [117]
    with pytest.raises(ValueError, match="not after"):
        served("2023-01-03", "2023-01-03")


def test_a_seat_that_changed_hands_names_each_member_and_the_days_they_served():
    rows = seat_rows(
        [_member("G1", "Mark Green"), _member("V1", "Matt Van Epps"), _member("G0")],
        [_term("V1", "2025-12-04", "2027-01-03"), _term("G1", "2025-01-03", "2025-07-20", index=3),
         _term("G0", "2023-01-03", "2025-01-03")],
    )
    assert [(r["congress"], r["member_name"], r["member_order"], r["seat_member_count"], r["service_start"],
             r["service_end"]) for r in rows] == [
        (118, "Ann Lee", 1, 1, date(2023, 1, 3), date(2025, 1, 3)),
        (119, "Mark Green", 1, 2, date(2025, 1, 3), date(2025, 7, 20)),
        (119, "Matt Van Epps", 2, 2, date(2025, 12, 4), date(2027, 1, 3)),
    ]
    assert {r["district_geoid"] for r in rows} == {"4707"}
    assert [r["election_year"] for r in rows] == [2022, 2024, 2024]
    assert rows[1]["term_index"] == 3


def test_a_member_who_returns_to_the_seat_is_still_one_member():
    rows = seat_rows([_member("A")], [_term("A", "2023-01-03", "2023-04-06"),
                                      _term("A", "2023-08-01", "2025-01-03", index=1)])
    assert [(r["term_index"], r["member_order"], r["seat_member_count"]) for r in rows] == [(0, 1, 1), (1, 1, 1)]


def test_one_seat_states_and_delegates_use_the_codes_of_each_table_they_join():
    rows = seat_rows([], [_term("W", "2023-01-03", "2025-01-03", "WY", "0"),
                          _term("D", "2023-01-03", "2025-01-03", "DC", "0"),
                          _term("P", "2025-01-03", "2029-01-03", "PR", "0")])
    assert [(r["congress"], r["district_geoid"], r["congressional_district"], r["election_district"],
             r["service_start"], r["service_end"]) for r in rows] == [
        (118, "1198", "98", "00", date(2023, 1, 3), date(2025, 1, 3)),
        (118, "5600", "00", "00", date(2023, 1, 3), date(2025, 1, 3)),
        (119, "7298", "98", "00", date(2025, 1, 3), date(2027, 1, 3)),
        (120, "7298", "98", "00", date(2027, 1, 3), date(2029, 1, 3)),
    ]


def test_states_with_one_seat_are_00_where_the_member_list_says_1():
    rows = seat_rows([], [_term("A", "1993-01-05", "1995-01-03", "MT", "1"), _term("B", "1989-01-03", "1991-01-03", "SD", "1"),
                          _term("C", "1991-01-03", "1993-01-03", "MT", "1"), _term("D", "2023-01-03", "2025-01-03", "MT", "1")])
    assert [(r["congress"], r["district_geoid"], r["election_district"]) for r in rows] == [
        (101, "4600", "00"), (102, "3001", "01"), (103, "3000", "00"), (118, "3001", "01")]


def test_a_special_election_winner_leads_to_the_contest_they_won():
    """MI-13 in 2018: Brenda Jones won what was left of the 115th, Rashida Tlaib the full 116th, on one day."""
    rows = seat_rows([], [_term("Conyers", "2017-01-03", "2017-12-05", "MI", "13"),
                          _term("Jones", "2018-11-29", "2019-01-03", "MI", "13"),
                          _term("Tlaib", "2019-01-03", "2021-01-03", "MI", "13"),
                          # Seated late after a recount, on a full-term win.
                          _term("Tenney", "2021-02-11", "2023-01-03", "NY", "22"),
                          # The 2018 result was thrown out, so nobody won the full term.
                          _term("Bishop", "2019-09-10", "2021-01-03", "NC", "9")])
    assert {r["bioguide_id"]: (r["congress"], r["contest_year"], r["contest_term"]) for r in rows} == {
        "Conyers": (115, 2016, "full"), "Jones": (115, 2018, "unexpired"), "Tlaib": (116, 2018, "full"),
        "Tenney": (117, 2020, "full"), "Bishop": (116, 2020, "unexpired")}


def test_senators_and_terms_before_recorded_votes_are_left_out():
    assert seat_rows([], [_term("S", "2023-01-03", "2029-01-03", chamber="sen", district=None),
                          _term("O", "1987-01-06", "1989-01-03"),
                          _term("T", "1901-12-02", "1903-03-03", "PI", "0")]) == []


@pytest.mark.parametrize("change", [{"state": "ZZ"}, {"district": "-1"}, {"district": None}, {"state": "DC", "district": "2"}])
def test_a_term_that_cannot_be_placed_never_stops_the_nightly_member_run(change):
    rows = seat_rows([], [_term("X", "2023-01-03", "2025-01-03", **change), _term("Y", "2023-01-03", "2025-01-03")])
    assert [r["bioguide_id"] for r in rows] == ["Y"]


def test_the_built_table_joins_zip_districts_votes_and_that_years_election(tmp_path):
    import duckdb

    pq.write_table(pa.Table.from_pylist([_member("OLD", "Old Member"), _member("NEW", "New Member")]),
                   tmp_path / "members.parquet")
    pq.write_table(pa.Table.from_pylist([_term("OLD", "2021-01-03", "2023-01-03", index=4),
                                         _term("NEW", "2023-01-03", "2025-01-03")]), tmp_path / "member_terms.parquet")
    built = build_house_district_members(tmp_path)
    assert built.name == OUTPUT
    assert pq.read_schema(built).equals(SCHEMA)
    con = duckdb.connect()
    con.execute(f"CREATE VIEW seats AS FROM read_parquet('{built}')")
    con.execute("""
        CREATE TABLE zips AS FROM (VALUES (117, '37203', '4707'), (118, '37203', '4707')) z(congress, zip5, district_geoid);
        CREATE TABLE votes AS FROM (VALUES ('OLD', 4, 'nay'), ('NEW', 0, 'yea')) v(bioguide_id, term_index, position);
        CREATE TABLE results AS FROM (VALUES ('TN', '07', 2020, 'OLD MEMBER'), ('TN', '07', 2022, 'NEW MEMBER'))
            r(state, district, source_cycle, winner);
    """)
    assert con.execute("""
        SELECT z.congress, s.member_name, v.position, r.winner
        FROM zips z JOIN seats s USING (congress, district_geoid) JOIN votes v USING (bioguide_id, term_index)
        JOIN results r ON (r.state, r.district, r.source_cycle) = (s.state_abbr, s.election_district, s.election_year)
        ORDER BY 1
    """).fetchall() == [(117, "Old Member", "nay", "OLD MEMBER"), (118, "New Member", "yea", "NEW MEMBER")]


def test_the_members_family_writes_the_table_without_a_receipt_policy():
    assert OUTPUT in MembersRollup.outputs
    assert OUTPUT in MembersRollup.added_tables
    assert OUTPUT not in MembersRollup.source_outputs
    assert set(MembersRollup.source_outputs) | {OUTPUT} == set(MembersRollup.outputs)


def test_both_congresses_of_a_puerto_rico_term_lead_to_the_one_election():
    rows = seat_rows([], [_term("P", "2017-01-03", "2021-01-03", "PR", "0"), _term("Q", "2025-01-03", "2029-01-03", "PR", "0")])
    assert [(r["congress"], r["election_year"], r["contest_year"], r["contest_term"]) for r in rows] == [
        (115, 2016, 2016, "full"), (116, 2016, 2016, "full"), (119, 2024, 2024, "full"), (120, 2024, 2024, "full")]


def test_a_puerto_rico_term_split_in_two_keeps_its_one_election():
    rows = seat_rows([], [_term("P", "2021-01-03", "2023-01-03", "PR", "0"), _term("P", "2023-01-03", "2025-01-03", "PR", "0"),
                          _term("F", "1991-01-03", "1992-03-03", "PR", "0")])
    assert sorted((r["congress"], r["election_year"], r["contest_year"]) for r in rows) == [
        (102, 1988, 1988), (117, 2020, 2020), (118, 2020, 2020)]
