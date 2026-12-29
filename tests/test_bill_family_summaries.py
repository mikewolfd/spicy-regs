"""CRS text and counted changes fill ``bill_summaries`` and ``diff_summaries`` with no model."""

from __future__ import annotations

import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from spicy_docs.schemas import TABLE_CONTRACTS
from spicy_docs.schemas.tables import digest

from spicy_regs.legislative_documents import LegislativeShapeError, map_subject, subject_schema
from spicy_regs.legislative_tables import as_builder_input, to_public
from spicy_regs.pipelines.rollups import bill_family
from spicy_regs.summary_provenance import CRS_METHOD, STRUCTURE_METHOD
from spicy_regs.transforms.bill_family_summaries import complete_summaries, held_official_printings
from tests.test_bill_family import StubBodyAcquirer, StubBulkAcquirer, StubChangedBodyAcquirer, _no_prior

HTML = "<p><b>Water Act</b></p><p>This bill funds wells &amp; pipes.</p>"
BILL = "119-hr-1"
MODEL = "gemini-3.8-flash"


def _write(path: Path, table: str, rows: list[dict]) -> Path:
    schema = pa.schema([(column, pa.string()) for column in TABLE_CONTRACTS[table].columns])
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), path / f"{table}.parquet")
    return path / f"{table}.parquet"


def crs(desc="Introduced in House", html=HTML, updated="2025-02-01T00:00:00Z", **values) -> dict:
    return {"bill_id": BILL, "action_desc": desc, "action_date": "2025-01-03", "summary_html": html,
            "update_date": updated, "source_schema_version": "3.0.0", **values}


def printing(code="introduced-in-house", source="govinfo", kind="full_text", sections="3", **values) -> dict:
    return {"bill_id": BILL, "version_code": code, "source": source, "kind": kind, "section_count": sections, **values}


PAIR = {"bill_id": BILL, "from_version_code": "introduced-in-house", "from_source": "govinfo",
        "to_version_code": "engrossed-in-house", "to_source": "govinfo"}


def item(seq: int, op: str, heading="Wells", number="Sec. 2", path='["sec. 2"]', **values) -> dict:
    return {**PAIR, "seq": str(seq), "op": op, "heading": heading, "section_number": number,
            "match_path_json": path, **values}


def model_row(code="introduced-in-house", **values) -> dict:
    return {"bill_id": BILL, "version_code": code, "source": "govinfo", "summary": "A model wrote this.",
            "audience": "readers", "top_provisions_json": "[]", "model": MODEL, "prompt_version": "v2",
            "content_hash": digest("x"), "completed_at": "2026-01-01T00:00:00Z", **values}


def _family(tmp_path, *, summaries=(), versions=(), diffs=None, items=(), held=(), held_diffs=()) -> dict[str, Path]:
    diffs = [{**PAIR, "item_count": str(len(items)), "computed_at": "2025-03-01T00:00:00Z"}] if diffs is None else diffs
    tables = {"bill_publisher_summaries": summaries, "bill_versions": versions, "section_diffs": diffs if items else [],
              "section_diff_items": items, "bill_summaries": held, "diff_summaries": held_diffs}
    return {name: _write(tmp_path, name, list(rows)) for name, rows in tables.items()}


def _rows(path: Path) -> list[dict]:
    return pq.read_table(path).to_pylist()


BOTH = (printing(), printing("engrossed-in-house"))


# --- Official CRS text ------------------------------------------------------


def test_a_crs_summary_lands_on_the_printing_its_stage_names(tmp_path):
    merged = _family(tmp_path, summaries=[crs(), crs("Passed House", "<p>As passed.</p>")], versions=BOTH)
    counts = complete_summaries(merged)["bill_summaries"]
    rows = {row["version_code"]: row for row in _rows(merged["bill_summaries"])}
    assert counts == {"derived": 2, "kept": 0, "displaced": 0, "unplaced": 0}
    assert rows["introduced-in-house"]["summary"] == "Water Act\nThis bill funds wells & pipes."
    assert rows["engrossed-in-house"]["summary"] == "As passed."
    row = rows["introduced-in-house"]
    assert (row["model"], row["content_hash"], row["completed_at"]) == (CRS_METHOD, digest(HTML), "2025-02-01T00:00:00Z")
    assert row["audience"] is None and row["top_provisions_json"] is None, "CRS states neither, so neither is invented"


@pytest.mark.parametrize("desc", ["Passed House amended", "Passed House without amendment"])
def test_an_older_congress_spelling_names_the_same_printing(tmp_path, desc):
    merged = _family(tmp_path, summaries=[crs(desc)], versions=BOTH)
    complete_summaries(merged)
    assert [row["version_code"] for row in _rows(merged["bill_summaries"])] == ["engrossed-in-house"]


@pytest.mark.parametrize("summary, versions", [
    (crs("Passed Senate"), BOTH),  # A House bill the Senate passed unamended has no Senate engrossment.
    (crs("House agreed to Senate amendment"), BOTH),  # Names an event, not one printing.
    (crs("Reported to House, Part I"), (printing("reported-in-house"),)),
    (crs(html="<p> </p>"), BOTH),
])
def test_a_summary_with_no_printing_of_its_own_is_counted_and_not_guessed(tmp_path, summary, versions):
    merged = _family(tmp_path, summaries=[summary], versions=versions)
    assert complete_summaries(merged)["bill_summaries"]["unplaced"] == 1
    assert _rows(merged["bill_summaries"]) == []


def test_the_latest_revision_wins_and_one_printing_gets_one_row(tmp_path):
    revisions = [crs(html=f"<p>{day}</p>", updated=f"2025-02-0{day}T00:00:00Z") for day in (2, 3, 1)]
    listed = (printing(source="congress", sections=None), printing())
    merged = _family(tmp_path, summaries=revisions, versions=listed)
    complete_summaries(merged)
    (row,) = _rows(merged["bill_summaries"])
    assert (row["summary"], row["source"]) == ("3", "govinfo"), "the printing whose body was read is preferred"


def _legacy(html: str, *, item: str, own: str | None) -> dict:
    """A BILLSTATUS 1.0.0 summary: ``update_date`` is its list item's clock, not the summary's."""
    return crs(html=html, updated=item, last_summary_update_date=own, source_schema_version="1.0.0")


@pytest.mark.parametrize("newer, older", [
    # The item clocks run the other way in every pair.
    (_legacy("<p>newer</p>", item="2014-03-11T04:00:00Z", own="2014-09-08T21:32:48Z"),
     _legacy("<p>older</p>", item="2014-05-01T04:00:00Z", own="2014-05-02T00:00:00Z")),
    (crs(html="<p>newer</p>", updated="2014-06-01T00:00:00Z", source_schema_version="3.0.0"),
     _legacy("<p>older</p>", item="2014-07-01T04:00:00Z", own="2014-05-02T00:00:00Z")),
    # A summary stating no clock of its own is never taken for the latest.
    (crs(html="<p>newer</p>", updated="2014-06-01", source_schema_version="BILLSUM"),
     _legacy("<p>older</p>", item="2014-07-01T04:00:00Z", own=None)),
    (crs(html="<p>newer</p>", updated="2014-06-01T00:00:00Z", source_schema_version="congress-api-v3"),
     _legacy("<p>older</p>", item="2014-07-01T04:00:00Z", own="")),
    # Nor does a later action date make up for it.
    (crs(html="<p>newer</p>", updated="2014-06-01T00:00:00Z"),
     _legacy("<p>older</p>", item="2014-07-01T04:00:00Z", own=None) | {"action_date": "2025-02-03"}),
    (crs(html="<p>newer</p>", updated="2014-06-02T00:00:00Z"),
     crs(html="<p>older</p>", updated="2014-06-01T00:00:00Z", action_date="2025-02-03")),
    # 09:00 five hours behind UTC is 14:00Z.
    (crs(html="<p>newer</p>", updated="2014-06-01T09:00:00-05:00"),
     crs(html="<p>older</p>", updated="2014-06-01T12:00:00Z")),
    # BILLSUM states a day and no time, so a time stated that day is the later one, on a machine in any zone.
    (crs(html="<p>newer</p>", updated="2014-06-01T02:00:00Z"),
     crs(html="<p>older</p>", updated="2014-06-01", source_schema_version="BILLSUM")),
    # A time that states no zone places no instant.
    (crs(html="<p>newer</p>", updated="2014-06-01T00:00:00Z"),
     crs(html="<p>older</p>", updated="2015-06-01T00:00:00")),
])
def test_the_latest_revision_is_told_by_the_summarys_own_clock(tmp_path, newer, older):
    for order in ([newer, older], [older, newer]):
        merged = _family(tmp_path, summaries=order, versions=BOTH)
        complete_summaries(merged)
        (row,) = _rows(merged["bill_summaries"])
        assert row["summary"] == "newer"
        assert row["completed_at"] == (newer.get("last_summary_update_date") or newer["update_date"])


@pytest.mark.parametrize("own", [None, "", "not-a-date", "2014-13-45T00:00:00Z"])
def test_a_legacy_summary_with_no_clock_of_its_own_is_dated_by_nothing(tmp_path, own):
    merged = _family(tmp_path, summaries=[_legacy(HTML, item="2014-03-11T04:00:00Z", own=own)], versions=BOTH)
    complete_summaries(merged)
    (row,) = _rows(merged["bill_summaries"])
    assert row["summary"].startswith("Water Act") and row["completed_at"] is None


#: 108 H.R. 2122 was reported on June 10, 2003 unamended and on July 8 amended: two CRS summaries, not two revisions
#: of one. CRS updated the first one last.
REPORTED_TWICE = (
    crs("Reported to House without amendment", "<p>June</p>", "2003-07-31T15:43:11Z",
        summary_version_code="79", action_date="2003-06-10"),
    crs("Reported to House with amendment(s)", "<p>July</p>", "2003-07-31T15:40:01Z",
        summary_version_code="17", action_date="2003-07-08"),
)


@pytest.mark.parametrize("printed, expected", [
    ("2003-07-08T04:00:00Z", "July"), ("2003-06-10T04:00:00Z", "June"),
    (None, "June"), ("2003-07-09T04:00:00Z", "June"),  # No day to match, so the clock alone decides.
])
def test_a_bill_reported_twice_takes_the_summary_of_its_printings_own_day(tmp_path, printed, expected):
    for order in (REPORTED_TWICE, REPORTED_TWICE[::-1]):
        merged = _family(tmp_path, summaries=order, versions=[printing("reported-in-house", version_date=printed)])
        complete_summaries(merged)
        assert [row["summary"] for row in _rows(merged["bill_summaries"])] == [expected]


def test_a_revision_that_corrects_its_action_date_is_still_a_revision(tmp_path):
    """119 H.R. 185: CRS moved the action from January 3, the printing's day, to January 4."""
    revisions = [crs(html="<p>first</p>", updated="2026-12-01T15:40:42Z", summary_version_code="00"),
                 crs(html="<p>redated</p>", updated="2026-12-17T16:34:01Z", summary_version_code="00",
                     action_date="2025-01-04")]
    merged = _family(tmp_path, summaries=revisions, versions=[printing(version_date="2025-01-03T05:00:00Z")])
    complete_summaries(merged)
    assert [row["summary"] for row in _rows(merged["bill_summaries"])] == ["redated"]


def test_official_text_displaces_a_model_row_and_is_never_overwritten_by_one(tmp_path):
    held = [model_row(source="congress"), model_row("engrossed-in-house")]
    merged = _family(tmp_path, summaries=[crs()], versions=BOTH, held=held)
    counts = complete_summaries(merged)["bill_summaries"]
    rows = {row["version_code"]: row for row in _rows(merged["bill_summaries"])}
    assert counts == {"derived": 1, "kept": 1, "displaced": 1, "unplaced": 0}
    assert rows["introduced-in-house"]["model"] == CRS_METHOD
    assert rows["engrossed-in-house"]["model"] == MODEL, "no official text for it, so the paid answer is kept"


def test_a_second_run_changes_nothing_and_a_withdrawn_summary_takes_its_row(tmp_path):
    merged = _family(tmp_path, summaries=[crs()], versions=BOTH, items=[item(0, "added")])
    complete_summaries(merged)
    first = {name: _rows(merged[name]) for name in ("bill_summaries", "diff_summaries")}
    complete_summaries(merged)
    assert {name: _rows(merged[name]) for name in first} == first
    _write(tmp_path, "bill_publisher_summaries", [])
    _write(tmp_path, "section_diffs", [])
    complete_summaries(merged)
    assert _rows(merged["bill_summaries"]) == _rows(merged["diff_summaries"]) == []


# --- Counted changes --------------------------------------------------------


def test_a_changed_pair_states_exactly_what_changed(tmp_path):
    items = [
        item(0, "unchanged", "Short title", "Sec. 1"),
        item(1, "added", "Wells"),
        item(2, "added", "Pipes", "Sec. 3"),
        item(3, "removed", "", "", '["sec. 4","(a)"]'),
        item(4, "modified", "Funding", "Sec. 5", financial_from_amounts_json="[1000,50]",
             financial_to_amounts_json="[2500000,50]"),
        item(5, "modified", "Reports", "Sec. 6", financial_from_amounts_json="[7]", financial_to_amounts_json="[7]"),
        item(6, "moved", "Terms", "Sec. 7"),
    ]
    merged = _family(tmp_path, versions=BOTH, items=items)
    assert complete_summaries(merged)["diff_summaries"]["derived"] == 1
    (row,) = _rows(merged["diff_summaries"])
    assert row["headline"] == ("2 sections added, 1 section removed, 2 sections modified, 1 section moved "
                               "from introduced-in-house to engrossed-in-house.")
    assert json.loads(row["sections_added_json"]) == ["Sec. 2 Wells", "Sec. 3 Pipes"]
    assert json.loads(row["sections_removed_json"]) == ["(a)"]
    assert json.loads(row["key_changes_json"]) == ["Modified: Sec. 5 Funding", "Modified: Sec. 6 Reports",
                                                   "Moved: Sec. 7 Terms"]
    assert json.loads(row["dollar_changes_json"]) == ["Sec. 5 Funding: from $1,000, $50 to $2,500,000, $50"]
    assert (row["model"], row["completed_at"]) == (STRUCTURE_METHOD, "2025-03-01T00:00:00Z")


@pytest.mark.parametrize("versions, items, declared", [
    (BOTH, [item(0, "unchanged")], 1),
    (BOTH, [item(0, "modified", "", "", '["front matter","masthead"]')], 1),
    (BOTH, [item(0, "added")], 2),  # An item the table lost: the count would be wrong, so no row is stated.
    ((printing(), printing("engrossed-in-house", kind="procedural_amendments")), [item(0, "added")], 1),
    ((printing(),), [item(0, "added")], 1),  # The later printing's kind is unknown.
])
def test_a_pair_that_cannot_be_counted_truthfully_has_no_row(tmp_path, versions, items, declared):
    diffs = [{**PAIR, "item_count": str(declared), "computed_at": "2025-03-01T00:00:00Z"}]
    merged = _family(tmp_path, versions=versions, items=items, diffs=diffs)
    assert complete_summaries(merged)["diff_summaries"]["unplaced"] == 1
    assert _rows(merged["diff_summaries"]) == []


def test_a_model_diff_keeps_its_pair(tmp_path):
    held = {**PAIR, "headline": "A model wrote this.", "model": MODEL}
    merged = _family(tmp_path, versions=BOTH, items=[item(0, "added")], held_diffs=[held])
    assert complete_summaries(merged)["diff_summaries"] == {"derived": 0, "kept": 1, "displaced": 0, "unplaced": 0}
    assert [row["headline"] for row in _rows(merged["diff_summaries"])] == ["A model wrote this."]


# --- What the public table says ---------------------------------------------


def test_the_public_tables_state_who_wrote_each_row_and_read_back(tmp_path):
    merged = _family(tmp_path, summaries=[crs()], versions=BOTH, items=[item(0, "added")],
                     held=[model_row("engrossed-in-house")])
    complete_summaries(merged)
    for name, expected in (("bill_summaries", {"official_crs", "ai_generated"}), ("diff_summaries", {"structural_diff"})):
        public = tmp_path / "public" / f"{name}.parquet"
        to_public(name, merged[name], public)
        assert pq.read_schema(public).equals(subject_schema(name))
        assert {row["source_type"] for row in _rows(public)} == expected
        assert _rows(as_builder_input(name, [public], tmp_path / "back" / public.name)) == _rows(merged[name])


@pytest.mark.parametrize("model, expected", [(CRS_METHOD, "official_crs"), (MODEL, "ai_generated"),
                                             ("CRS", "ai_generated"), ("crs-official-summary ", "ai_generated")])
def test_only_the_declared_method_reads_as_official(model, expected):
    subject = map_subject("bill_summaries", model_row(model=model))
    assert subject is not None and subject["source_type"] == expected


@pytest.mark.parametrize("model", [None, "", "  "])
def test_a_row_naming_no_producer_is_not_published(model):
    with pytest.raises(LegislativeShapeError, match="must name the method or model"):
        map_subject("bill_summaries", model_row(model=model))


# --- Through the rollup's own build -----------------------------------------


def test_the_rollup_fills_both_tables_with_no_key(tmp_path, monkeypatch):
    monkeypatch.setenv("BILL_FAMILY_CONGRESSES", "119")
    monkeypatch.setenv("BILL_FAMILY_BILL_TYPES", "hr")
    for name in ("GEMINI_API_KEY", "GOOGLE_API_KEY"):
        monkeypatch.delenv(name, raising=False)
    built = bill_family.build_with_summaries(
        tmp_path, download_prior=_no_prior, download_members=lambda key, target: (),
        bulk_acquirer=StubBulkAcquirer(), body_acquirer=StubChangedBodyAcquirer(),
    )
    tables = {path.stem: path for path in built}
    summaries, diffs = _rows(tables["bill_summaries"]), _rows(tables["diff_summaries"])
    assert {(row["bill_id"], row["model"]) for row in summaries} == {("119-hr-6028", CRS_METHOD)}
    assert held_official_printings(tables["bill_publisher_summaries"]) >= {
        (row["bill_id"], row["version_code"]) for row in summaries}
    (diff,) = diffs
    assert diff["model"] == STRUCTURE_METHOD and "Funding" in diff["sections_added_json"]
    assert not any(row["event_type"] == "summary_generated" for row in _rows(tables["public_activity_events"])), (
        "that event reports a model's answer, and there was none"
    )


def test_a_key_alone_asks_no_model(tmp_path, monkeypatch):
    from spicy_docs.extraction import gemini

    def refuse(**_arguments):
        raise AssertionError("a key without the budget switch must not even build a client")

    monkeypatch.setenv("BILL_FAMILY_CONGRESSES", "119")
    monkeypatch.setenv("BILL_FAMILY_BILL_TYPES", "hr")
    monkeypatch.setenv("GEMINI_API_KEY", "stub")
    monkeypatch.setattr(gemini, "GeminiClient", refuse)
    built = bill_family.build_with_summaries(
        tmp_path, download_prior=_no_prior, download_members=lambda key, target: (),
        bulk_acquirer=StubBulkAcquirer(), body_acquirer=StubBodyAcquirer(),
    )
    assert {row["model"] for path in built if path.stem == "bill_summaries" for row in _rows(path)} == {CRS_METHOD}
