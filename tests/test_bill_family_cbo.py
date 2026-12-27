"""The bill family's host rules for spicy-docs 0.51.0 and 0.52.0: CBO's feed merged through the host, and stages.

``cbo_cost_estimates`` takes feed rows for each scoped Congress, merged so a BILLSTATUS row keeps its identity (this
run's or a prior one), a feed row carries its bill's own report citations (this run's status, else its published
rows), a law title reads through the published ``laws``, and a feed read replaces its Congress's prior feed rows.
A prior stage is re-derived under the running rule, so a rule change emits no ``stage_changed`` event.
"""

import gzip
import importlib
import io
import json
import shutil
from collections import Counter
from pathlib import Path
from types import SimpleNamespace

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from spicy_docs.schemas import TABLE_CONTRACTS
from spicy_docs.sources.cbo import CboEstimateItem, parse_cbo_cost_estimates_feed
from spicy_docs.sources.congress.bill_status import BillIdentity, parse_bill_status
from spicy_docs.sources.web_archive import ArchiveCandidate, WebArchiveAcquirer, payload_sha1
from spicy_docs.storage.raw_archive import iter_acquisition_receipts
from warcio.statusandheaders import StatusAndHeaders
from warcio.warcwriter import WARCWriter

from spicy_regs.pipelines.prior_repairs import stage_suppression
from spicy_regs.source_evidence import CaptureEvidence
from tests.test_bill_family import (
    FIXTURES,
    StubBodyAcquirer,
    StubBulkAcquirer,
    _Archive,
    _Member,
    _priors,
    write_output,
    zip_entry,
)

build = importlib.import_module("spicy_regs.transforms.build_bill_family")
cbo = importlib.import_module("spicy_regs.transforms.bill_family_cbo")

H7643 = BillIdentity(118, "hr", 7643)


class Bill7643(StubBulkAcquirer):
    """Serves 118 H.R. 7643, whose BILLSTATUS lists CBO publication 60249 and two committee reports."""

    def acquire(self, congress, bill_type, **kwargs):
        result = super().acquire(congress, bill_type, **kwargs)
        if result.archive is not None and (congress, bill_type) == (118, "hr"):
            body = (FIXTURES / "status-118hr7643.xml").read_bytes()
            result.archive = _Archive([_Member(parse_bill_status(body, identity=H7643))])
        return result


def _item(key, title, publication, bill_number, date="Wed, 08 May 2024 16:00:00 -0400"):
    number = "<Bill_Number/>" if bill_number is None else f"<Bill_Number>{bill_number}</Bill_Number>"
    return (
        f'<item key="{key}"><Title>{title}</Title><Date>{date}</Date>'
        f"<Link>https://www.cbo.gov/publication/{publication}</Link><Description>As ordered reported</Description>"
        f"{number}</item>"
    )


#: The BILLSTATUS estimate again (60249), one BILLSTATUS does not list (60300), a blank item titled by a law, and
#: an estimate of a bill this run does not read.
ITEMS = {
    "billstatus": _item(0, "H.R. 7643, Veterans Congressional Work Study Act of 2024", 60249, "H.R. 7643"),
    "feed_only": _item(1, "H.R. 7643, Veterans Congressional Work Study Act of 2024", 60300, "H.R. 7643",
                       date="Thu, 09 May 2024 16:00:00 -0400"),
    "law": _item(2, "Public Law 118-5, An act to extend a program", 60400, None),
    "other_bill": _item(3, "H.R. 12, An act about something else", 60500, "H.R. 12"),
}


class StubCbo:
    """Serves one Congress's feed from ``items``; ``requested`` records each Congress asked for."""

    def __init__(self, *items):
        self.items = items
        self.requested: list[int] = []

    def acquire_per_congress_feed(self, congress, **_arguments):
        self.requested.append(congress)
        body = ("<?xml version='1.0'?><response>" + "".join(self.items) + "</response>").encode()
        return SimpleNamespace(feed=parse_cbo_cost_estimates_feed(body))


@pytest.fixture
def scoped_118(monkeypatch):
    monkeypatch.setenv("BILL_FAMILY_CONGRESSES", "118")
    monkeypatch.setenv("BILL_FAMILY_BILL_TYPES", "hr")
    monkeypatch.delenv("GEMINI_API_KEY", raising=False)
    monkeypatch.delenv("GOOGLE_API_KEY", raising=False)


def _laws(directory: Path) -> None:
    """A published ``laws`` naming 118 H.R. 9999 as the bill that became P.L. 118-5."""
    directory.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.table({"law_id": ["118-public-5"], "bill_id": ["118-hr-9999"]}), directory / "laws.parquet")


def run(directory: Path, *, prior: Path | None, feed, bulk=None) -> dict[str, Path]:
    directory.mkdir()
    paths = build.build_bill_family(
        directory,
        bulk_acquirer=bulk or Bill7643(),
        body_acquirer=StubBodyAcquirer(),
        cbo_acquirer=feed,
        max_version_fetches=0,
        **_priors(prior),
    )
    return {path.stem: path for path in paths}


def estimates(paths):
    return {(row["bill_id"], row["publication_id"]): row for row in pq.read_table(paths["cbo_cost_estimates"]).to_pylist()}


def test_feed_rows_merge_through_the_host(tmp_path, scoped_118):
    """BILLSTATUS keeps its identity; the feed adds what it alone states, with the bill's citations and the law map."""
    _laws(tmp_path / "prior")
    feed = StubCbo(*ITEMS.values())
    rows = estimates(run(tmp_path / "first", prior=tmp_path / "prior", feed=feed))
    assert feed.requested == [118], "each scoped Congress's feed is read once"
    assert set(rows) == {
        ("118-hr-7643", "60249"),
        ("118-hr-7643", "60300"),
        ("118-hr-9999", "60400"),
        ("118-hr-12", "60500"),
    }
    listed = rows[("118-hr-7643", "60249")]
    assert (listed["source"], listed["found_by"], listed["title_bill_id"]) == ("billstatus_bulk", "billstatus", "118-hr-7643")
    added = rows[("118-hr-7643", "60300")]
    assert (added["source"], added["found_by"]) == ("cbo_feed", "bill_number")
    assert added["report_citations_json"] == listed["report_citations_json"] and added["report_citation_count"] == "2"
    law = rows[("118-hr-9999", "60400")]
    assert (law["found_by"], law["title_bill_id"]) == ("title_law", "118-hr-9999"), "the published laws name the bill"
    unread = rows[("118-hr-12", "60500")]
    assert unread["report_citation_count"] is None, "a bill no status and no published row names has no citations"
    assert {row["title_bill_id_rule"] for row in rows.values()} == {"cbo_title_citation/1"}


def test_a_later_feed_read_keeps_billstatus_precedence_citations_and_withdraws(tmp_path, scoped_118):
    """No status is read: the prior BILLSTATUS row still wins, a feed row keeps its citations, a withdrawn item leaves."""
    _laws(tmp_path / "prior")
    run(tmp_path / "first", prior=tmp_path / "prior", feed=StubCbo(*ITEMS.values()))
    later = StubCbo(ITEMS["billstatus"], ITEMS["feed_only"], ITEMS["law"])
    rows = estimates(run(tmp_path / "second", prior=tmp_path / "first", feed=later))
    assert rows[("118-hr-7643", "60249")]["source"] == "billstatus_bulk", "a prior BILLSTATUS row keeps its identity"
    assert rows[("118-hr-7643", "60300")]["report_citation_count"] == "2", "citations from the bill's published rows"
    assert ("118-hr-12", "60500") not in rows, "an item the feed no longer lists leaves with the feed read"


def test_an_unread_feed_keeps_its_prior_feed_rows(tmp_path, scoped_118):
    _laws(tmp_path / "prior")
    run(tmp_path / "first", prior=tmp_path / "prior", feed=StubCbo(*ITEMS.values()))
    unavailable = importlib.import_module("tests.conftest")._NoCboFeed()
    rows = estimates(run(tmp_path / "second", prior=tmp_path / "first", feed=unavailable))
    assert ("118-hr-12", "60500") in rows and rows[("118-hr-12", "60500")]["source"] == "cbo_feed"


def _suspension(key: int) -> str:
    """CBO's weekly suspension notice: an empty Bill_Number and no bill in its title (62589, 2026-09-08).

    A feed item's key is its position in the document, so the caller places it.
    """
    return _item(key, "Legislation Considered Under Suspension of the Rules, September 8, 2026", 62589, "",
                 date="Tue, 08 Sep 2026 10:00:00 -0400")


def _items(paths):
    return {row["publication_id"]: row for row in pq.read_table(paths["cbo_feed_items"]).to_pylist()}


def test_every_item_of_a_read_feed_is_a_cbo_feed_items_row_whether_or_not_it_names_a_bill(tmp_path, scoped_118):
    """spicy-docs 0.54.0's cbo_feed_items: the feed as CBO lists it, published beside the estimates it yields.

    An item naming no bill (a suspension-calendar notice) has no cbo_cost_estimates row, so before this table it
    left no trace; the anti-join on publication_id now finds it.
    """
    _laws(tmp_path / "prior")
    paths = run(tmp_path / "first", prior=tmp_path / "prior", feed=StubCbo(*ITEMS.values(), _suspension(4)))
    items = _items(paths)
    assert set(items) == {"60249", "60300", "60400", "60500", "62589"}
    assert pq.read_schema(paths["cbo_feed_items"]).names == list(TABLE_CONTRACTS["cbo_feed_items"].columns)
    assert (items["62589"]["bill_number"], items["62589"]["congress"]) == ("", "118")
    named = {row["publication_id"] for row in pq.read_table(paths["cbo_cost_estimates"]).to_pylist()}
    assert set(items) - named == {"62589"}, "the anti-join gives exactly the bill-less item"


def test_a_later_feed_read_replaces_its_congresss_items_and_an_unread_feed_keeps_them(tmp_path, scoped_118):
    _laws(tmp_path / "prior")
    run(tmp_path / "first", prior=tmp_path / "prior", feed=StubCbo(*ITEMS.values(), _suspension(4)))
    later = run(tmp_path / "second", prior=tmp_path / "first", feed=StubCbo(ITEMS["billstatus"], _suspension(1)))
    assert set(_items(later)) == {"60249", "62589"}, "an item the feed no longer lists leaves with the feed read"
    unavailable = importlib.import_module("tests.conftest")._NoCboFeed()
    kept = run(tmp_path / "third", prior=tmp_path / "second", feed=unavailable)
    assert _items(kept) == _items(later)


def test_law_bills_reads_the_published_laws(tmp_path):
    _laws(tmp_path)
    assert cbo.law_bills_from(tmp_path / "laws.parquet") == {"118-public-5": "118-hr-9999"}
    assert cbo.law_bills_from(None) is None


# --------------------------------------------------------------------------- #
# Stage: a prior stage is read under the running rule before events compare.
# --------------------------------------------------------------------------- #


def _events(paths):
    return [row for row in pq.read_table(paths["public_activity_events"]).to_pylist() if row["event_type"] == "stage_changed"]


def _reread(prior: Path, *, stage: str | None = None, drop_first_action: bool = False) -> None:
    """Make the prior's 119 H.R. 6028 due for a status read, as a rule change or a new action would leave it."""
    bills = pq.read_table(prior / "congress_bills.parquet").to_pylist()
    for row in bills:
        row["update_date_including_text"] = "1999-01-01T00:00:00Z"
        if stage is not None:
            row["stage"] = stage
    write_output(prior / "congress_bills.parquet", pa.Table.from_pylist(bills, schema=pq.read_schema(prior / "congress_bills.parquet")))
    if drop_first_action:
        path = prior / "bill_actions.parquet"
        actions = [row for row in pq.read_table(path).to_pylist() if row["action_index"] != "0"]
        write_output(path, pa.Table.from_pylist(actions, schema=pq.read_schema(path)))


def moved() -> StubBulkAcquirer:
    """The folder's zip, moved since the last run, so its bills' stamps are compared and a changed one re-read."""
    return StubBulkAcquirer(entry=lambda c, t: zip_entry(c, t, size=31_658_670))


@pytest.fixture
def scoped_119(monkeypatch):
    monkeypatch.setenv("BILL_FAMILY_CONGRESSES", "119")
    monkeypatch.setenv("BILL_FAMILY_BILL_TYPES", "hr")
    monkeypatch.delenv("GEMINI_API_KEY", raising=False)
    monkeypatch.delenv("GOOGLE_API_KEY", raising=False)


def test_a_rule_only_stage_move_emits_no_event(tmp_path, scoped_119):
    first = run(tmp_path / "first", prior=None, feed=None, bulk=StubBulkAcquirer())
    published = pq.read_table(first["congress_bills"]).to_pylist()[0]["stage"]
    assert published != "passed_chamber"
    _reread(tmp_path / "first", stage="passed_chamber")
    second = run(tmp_path / "second", prior=tmp_path / "first", feed=None, bulk=moved())
    assert pq.read_table(second["congress_bills"]).to_pylist()[0]["stage"] == published
    assert _events(second) == [], "the running rule reads the same actions as the same stage"


def test_a_real_stage_move_emits_one_event_from_the_running_rules_prior_stage(tmp_path, scoped_119):
    first = run(tmp_path / "first", prior=None, feed=None, bulk=StubBulkAcquirer())
    now = pq.read_table(first["congress_bills"]).to_pylist()[0]["stage"]
    before = build.infer_stage(
        [{"text": "Motion to reconsider laid on the table Agreed to without objection.", "actionCode": "H38310",
          "type": "Floor", "actionDate": "2026-06-08"}],
        newest_first=True,
    ).stage
    assert before != now, "the fixture's newest action moves its stage"
    _reread(tmp_path / "first", stage="passed_chamber", drop_first_action=True)
    events = _events(run(tmp_path / "second", prior=tmp_path / "first", feed=None, bulk=moved()))
    assert [json.loads(event["event_data_json"])["from"] for event in events] == [before]
    assert [json.loads(event["event_data_json"])["to"] for event in events] == [now]


SCONRES29 = BillIdentity(119, "sconres", 29)


class Enrolled29(StubBulkAcquirer):
    """Serves 119 S.Con.Res. 29, whose BILLSTATUS lists an enrolled text and whose actions read `passed_both`."""

    def acquire(self, congress, bill_type, **kwargs):
        result = super().acquire(congress, bill_type, **kwargs)
        if result.archive is not None and (congress, bill_type) == (119, "sconres"):
            body = (FIXTURES / "status-119sconres29.xml").read_bytes()
            result.archive = _Archive([_Member(parse_bill_status(body, identity=SCONRES29))])
        return result


@pytest.fixture
def restaged(monkeypatch):
    """What each run's re-stage pass moved: ``(bill rows, action rows)``, one entry per run."""
    monkeypatch.setenv("BILL_FAMILY_CONGRESSES", "119")
    monkeypatch.setenv("BILL_FAMILY_BILL_TYPES", "sconres")
    moved: list[tuple[int, int]] = []
    restage = build.restage_held_rows
    monkeypatch.setattr(build, "restage_held_rows", lambda *tables: moved.append(restage(*tables)) or moved[-1])
    return moved


def _stage(paths):
    (row,) = pq.read_table(paths["congress_bills"]).to_pylist()
    return row["stage"], row["stage_rule"], row["stage_action_index"]


CLEARED_BY_ITS_TEXT = ("cleared", "enrolled_text_listed", None)


def test_a_bill_cleared_by_its_enrolled_text_is_not_put_back_and_emits_no_event(tmp_path, restaged):
    """spicy-docs 0.57.0 reads `cleared` from the enrolled text a BILLSTATUS document lists, so both of the host's
    re-readings of published rows take the bill's published ``bill_versions`` as that listing.

    The House agreed to 119 S.Con.Res. 29 "without objection", naming no amendment, so its actions alone read
    `passed_both`. Re-read from them alone, the run that rebuilt the bill put it back to `passed_both` in its own
    re-stage pass, and its next read emitted `stage_changed` for a move the rule made.
    """
    first = run(tmp_path / "first", prior=None, feed=None, bulk=Enrolled29())
    assert build.rederived_stages(first["bill_actions"]) == {"119-sconres-29": "passed_both"}, "the actions alone"
    assert _stage(first) == CLEARED_BY_ITS_TEXT
    # The next run does not read the bill: its held row is re-staged from its stored actions and versions.
    held = run(tmp_path / "held", prior=tmp_path / "first", feed=None, bulk=Enrolled29())
    assert _stage(held) == CLEARED_BY_ITS_TEXT and _events(held) == []
    # Or it reads the bill again, against a prior that still says `passed_both`, as bill family 6afdbce3 does:
    # the measurement counts that as the rule's move, and the run emits no event for it.
    _reread(tmp_path / "first", stage="passed_both")
    prior = (tmp_path / "first" / f"{table}.parquet" for table in ("congress_bills", "bill_actions", "bill_versions"))
    assert stage_suppression(*prior)["largest_moves"] == [{"from": "passed_both", "to": "cleared", "bills": 1}]
    again = run(tmp_path / "again", prior=tmp_path / "first", feed=None,
                bulk=Enrolled29(entry=lambda c, t: zip_entry(c, t, size=31_658_670)))
    assert _stage(again) == CLEARED_BY_ITS_TEXT and _events(again) == [], "the rule moved it, not Congress"
    assert restaged == [(0, 0)] * 3, "no run's re-stage pass moves a row the build just read, or a held one"


def _versions(path: Path, *rows: dict, native: bool = False) -> Path:
    """``bill_versions`` rows as published: every contract column, or the native layout the host's mapper writes."""
    from spicy_regs.legislative_documents import map_subject, subject_schema

    whole = [dict.fromkeys(TABLE_CONTRACTS["bill_versions"].columns) | row for row in rows]
    if native:
        table = pa.Table.from_pylist([map_subject("bill_versions", row) for row in whole],
                                     schema=subject_schema("bill_versions"))
    else:
        table = pa.Table.from_pylist(whole, schema=pa.schema([(c, pa.string()) for c in whole[0]]))
    pq.write_table(table, path)
    return path


#: An enrolled text listed with its body read, one listed only, a PDF twin of one (no listing), and another printing.
PRINTINGS = (
    {"bill_id": "119-sconres-29", "version_code": "enrolled-bill", "source": "govinfo", "label": "Enrolled Bill"},
    {"bill_id": "119-sconres-33", "version_code": "enrolled-bill", "source": "congress", "label": "Enrolled Bill"},
    {"bill_id": "119-hr-1", "version_code": "enrolled-bill", "source": "govinfo-pdf", "label": "Enrolled Bill"},
    {"bill_id": "119-sconres-29", "version_code": "engrossed-in-senate", "source": "govinfo",
     "label": "Engrossed in Senate"},
)


@pytest.mark.parametrize("native", [False, True])
def test_listed_versions_read_each_rows_source_in_both_layouts(tmp_path, native):
    """The native layout states no source: ``printing_id`` is a digest of the bill, the version code and the source,
    the row's key, so it is matched against each source's key. A PDF twin is no listing in either layout."""
    path = _versions(tmp_path / "bill_versions.parquet", *PRINTINGS, native=native)
    assert ("printing_id" in pq.read_schema(path).names) is native
    listed = build._listed_versions(path)
    assert {bill: [row["source"] for row in rows] for bill, rows in listed.items()} == {
        "119-sconres-29": ["govinfo"], "119-sconres-33": ["congress"]}
    assert set(build._listed_versions(path, ["119-sconres-33", "119-hr-1"])) == {"119-sconres-33"}
    assert build._listed_versions(None) == {}, "a cold start lists nothing"


def test_a_version_row_that_states_none_of_the_contracts_sources_refuses_the_reading(tmp_path):
    """spicy-docs' ``ValueError`` is the tripwire, in either layout: a listing is never read as absent. It fires for
    a ``printing_id`` named ``source`` too, which once read every row as unlisted and raised nothing."""
    import duckdb

    unsourced = _versions(tmp_path / "contract.parquet", PRINTINGS[0] | {"source": None})
    with pytest.raises(ValueError, match="must state its source"):
        build._listed_versions(unsourced)
    native = _versions(tmp_path / "native.parquet", *PRINTINGS, native=True)
    for name, select in (("unkeyed", "* REPLACE ('printing:' || repeat('0', 64) AS printing_id)"),
                         ("renamed", "* EXCLUDE (printing_id), printing_id AS source")):
        path = tmp_path / f"{name}.parquet"
        duckdb.sql(f"COPY (SELECT {select} FROM read_parquet('{native}')) TO '{path}' (FORMAT parquet)")
        with pytest.raises(ValueError, match="must state its source"):
            build._listed_versions(path)


#: Bill family 6afdbce3's own rows, where the enrolled-text rule was measured (``fixtures/bill_family_enrolled``).
ENROLLED = Path(__file__).parent / "fixtures" / "bill_family_enrolled"


def _generation_versions(directory: Path, layout: str) -> Path:
    """All 226,033 ``bill_versions`` rows of 6afdbce3, the columns the host reads: as published (``contract``), each
    ``source`` replaced by the row's native ``printing_id`` (``native``), or that key named ``source`` (``renamed``)."""
    from spicy_regs.legislative_documents import printing_id

    published = ENROLLED / "6afdbce3-bill_versions.parquet"
    if layout == "contract":
        return published
    table = pq.read_table(published)
    keys = [printing_id(*row) for row in zip(*(table[c].to_pylist() for c in ("bill_id", "version_code", "source")))]
    column = "printing_id" if layout == "native" else "source"
    path = directory / f"bill_versions.{layout}.parquet"
    pq.write_table(table.drop_columns(["source"]).append_column(column, pa.array(keys, pa.string())), path)
    return path


@pytest.mark.parametrize("layout", ["contract", "native"])
def test_the_measured_generations_enrolled_texts_are_listed_and_its_134_bills_move(tmp_path, layout):
    """The witness is bill family 6afdbce3's own row counts, in the layout it publishes and in the native one.

    4,990 of its 226,033 ``bill_versions`` rows list an enrolled text, and of the 233 bills it publishes
    `passed_both` the re-stage pass moves 134 to `cleared` and no action row; read from their actions alone, none
    moves. Zero on either count is the failure this guards, and nothing raises for it: a reading that lists no row
    leaves every bill where its actions put it.
    """
    versions = _generation_versions(tmp_path, layout)
    assert pq.read_metadata(versions).num_rows == 226_033
    listed = build._listed_versions(versions)
    assert (len(listed), sum(map(len, listed.values()))) == (4_990, 4_990)
    bills, actions = (
        Path(shutil.copyfile(ENROLLED / f"6afdbce3-passed_both-{table}.parquet", tmp_path / f"{table}.parquet"))
        for table in ("congress_bills", "bill_actions")
    )
    assert build.restage_held_rows(bills, actions) == (0, 0), "as published: the actions' own reading"
    assert build.restage_held_rows(bills, actions, versions) == (134, 0)
    stages = pq.read_table(bills, columns=["stage", "stage_rule"]).to_pylist()
    assert Counter((row["stage"], row["stage_rule"]) for row in stages) == {
        ("cleared", "enrolled_text_listed"): 134, ("passed_both", "passed_both"): 99}
    assert build.restage_held_rows(bills, actions, versions) == (0, 0), "a second pass moves nothing"


def test_a_printing_id_named_source_refuses_the_measured_generation(tmp_path):
    """Read as unlisted, it listed none of the 4,990 and moved none of the 134, and nothing was raised."""
    with pytest.raises(ValueError, match="must state its source"):
        build._listed_versions(_generation_versions(tmp_path, "renamed"))


#: Two bills' rows as bill family e264e62b published them under the round-5 rule (``fixtures/bill_family_held``).
HELD = Path(__file__).parent / "fixtures" / "bill_family_held" / "e264e62b-rows.json"


def test_held_rows_take_the_running_rules_stage_and_signing_date_without_a_read(tmp_path, monkeypatch):
    """Round 6 (M3): a held row is re-read from its stored actions every run, not when its Congress is read again.

    The run reads 119 H.J.Res. only, so neither bill's status is read. S. 240 was published `conference` from the
    "Resolving differences" category, no conference matcher since round 6; the Senate's agreement to the House
    amendment above it clears it. H.R. 3377 became Private Law 119-1, which round 6 dates from its coded action.
    """
    monkeypatch.setenv("BILL_FAMILY_CONGRESSES", "119")
    monkeypatch.setenv("BILL_FAMILY_BILL_TYPES", "hjres")
    held = json.loads(HELD.read_text())
    prior = tmp_path / "prior"
    prior.mkdir()
    for table in ("congress_bills", "bill_actions"):
        pq.write_table(pa.Table.from_pylist(held[table]), prior / f"{table}.parquet")
    paths = run(tmp_path / "next", prior=prior, feed=None, bulk=StubBulkAcquirer())
    bills = {row["bill_id"]: row for row in pq.read_table(paths["congress_bills"]).to_pylist()}
    stage = ("stage", "stage_rule", "stage_matcher", "stage_action_index", "stage_action_date")
    assert tuple(bills["119-s-240"][c] for c in stage) == (
        "cleared", "cleared", "agreed to the other chamber's amendment", "1", "2026-09-24")
    assert bills["119-s-240"]["stage_source_text"].startswith("Senate agreed to the House amendment to S. 240")
    signing = ("signed_date", "signed_date_rule", "signed_date_action_index", "signed_date_action_code")
    assert tuple(bills["119-hr-3377"][c] for c in signing) == (
        "2026-03-26", "private_law_and_became_law_action", "0", "E40000")
    assert bills["119-hr-3377"]["public_law_number"] is None, "a private law states no public law number"
    actions = {(row["bill_id"], row["action_index"]): (row["stage"], row["stage_rule"], row["stage_matcher"])
               for row in pq.read_table(paths["bill_actions"]).to_pylist()}
    assert actions[("119-s-240", "2")] == ("cleared", "cleared", "agreed to the other chamber's amendment")
    assert actions[("119-hr-3377", "8")] == ("cleared", "cleared", "passed senate without amendment")
    published = {(row["bill_id"], row["action_index"]): (row["stage"], row["stage_rule"], row["stage_matcher"])
                 for row in held["bill_actions"]}
    assert {key for key in published if actions[key] != published[key]} == {
        ("119-s-240", "1"), ("119-s-240", "2"), ("119-hr-3377", "7"), ("119-hr-3377", "8")}


def test_restaging_moves_each_held_row_once_and_leaves_a_bill_no_rule_read(tmp_path):
    """A second pass moves nothing and rewrites nothing; 104 H.R. 517 (Public Law 104-11), a detail-route row with no
    stored action, keeps its NULL stage and signing rule rather than gaining a rule that never read it."""
    held = json.loads(HELD.read_text())
    bills, actions = tmp_path / "congress_bills.parquet", tmp_path / "bill_actions.parquet"
    pq.write_table(pa.Table.from_pylist(held["congress_bills"]), bills)
    pq.write_table(pa.Table.from_pylist(held["bill_actions"]), actions)
    assert build.restage_held_rows(bills, actions) == (2, 4)
    written = (bills.stat().st_mtime_ns, actions.stat().st_mtime_ns)
    assert build.restage_held_rows(bills, actions) == (0, 0)
    assert (bills.stat().st_mtime_ns, actions.stat().st_mtime_ns) == written, "nothing moved, so nothing is rewritten"
    detail = next(row for row in pq.read_table(bills).to_pylist() if row["bill_id"] == "104-hr-517")
    assert detail == next(row for row in held["congress_bills"] if row["bill_id"] == "104-hr-517")
    assert pq.read_table(bills).column_names == list(held["congress_bills"][0]), "columns keep their order"


@pytest.mark.parametrize("bill, stated, own", [
    ("110-s-2499", "108-173", "110-173"),
    ("109-hr-5441", "107-295", "109-295"),
    ("110-hr-6124", "106-246", "110-246"),
    ("119-hr-1", "119-21", "119-21"),
    ("119-hr-3377", None, None),
])
def test_a_law_number_takes_the_bills_own_congress(bill, stated, own):
    assert build.own_congress_law(bill, stated) == own


def test_a_held_row_with_another_congresss_law_number_is_corrected_once(tmp_path):
    held = json.loads(HELD.read_text())
    bills, actions = (tmp_path / f"{table}.parquet" for table in ("congress_bills", "bill_actions"))
    row = next(row for row in held["congress_bills"] if row["bill_id"] == "119-s-240")
    pq.write_table(pa.Table.from_pylist([{**row, "law_type": "Public Law", "public_law_number": "117-9"}]), bills)
    pq.write_table(pa.Table.from_pylist(held["bill_actions"]), actions)
    assert build.restage_held_rows(bills, actions)[0] == 1
    assert pq.read_table(bills)["public_law_number"].to_pylist() == ["119-9"]
    assert build.restage_held_rows(bills, actions) == (0, 0)


def test_rederived_stages_fold_published_actions_in_publisher_order(tmp_path):
    rows = [
        {"bill_id": "119-hr-1", "action_index": "1", "action_text": "Referred to the House Committee on Rules.",
         "action_code": "H11100", "action_type": "IntroReferral", "action_date": "2026-01-01", "action_time": None},
        {"bill_id": "119-hr-1", "action_index": "0", "action_text": "Passed/agreed to in House: On passage Passed by voice vote.",
         "action_code": "8000", "action_type": "Floor", "action_date": "2026-01-01", "action_time": None},
    ]
    path = tmp_path / "bill_actions.parquet"
    pq.write_table(pa.Table.from_pylist(rows), path)
    assert build.rederived_stages(path) == {"119-hr-1": "passed_chamber"}, "index 0 is the newest of one day"
    assert build.rederived_stages(path, {"119-hr-2"}) == {}
    assert build.rederived_stages(None) == {}


def test_rederived_stages_read_published_rows_as_the_build_reads_bills(tmp_path):
    """A published row passes as it is: its chamber's system and the bill's own type reach the stage rule (DRY A1).

    A Senate bill the House holds at the desk is in the other chamber only when the rule knows the bill is a
    Senate bill and that the House's system entered "Held at the desk." (it names neither chamber). Renaming the
    rows into BILLSTATUS keys and dropping both read it ``passed_chamber``, so every such bill raised a false
    ``stage_changed`` event against the stage the build publishes.
    """
    from spicy_docs.interpretation.bill_stage import infer_stage

    rows = [
        {"bill_id": "119-s-12", "action_index": "0", "action_text": "Held at the desk.", "action_code": None,
         "action_type": "Floor", "action_date": "2026-03-05", "action_time": None,
         "source_system_name": "House floor actions"},
        {"bill_id": "119-s-12", "action_index": "1",
         "action_text": "Passed Senate without amendment by Unanimous Consent.", "action_code": "17000",
         "action_type": "Floor", "action_date": "2026-03-04", "action_time": None,
         "source_system_name": "Library of Congress"},
        {"bill_id": "119-s-12", "action_index": "2", "action_text": "Introduced in Senate", "action_code": "10000",
         "action_type": "IntroReferral", "action_date": "2026-03-01", "action_time": None,
         "source_system_name": "Library of Congress"},
    ]
    path = tmp_path / "bill_actions.parquet"
    pq.write_table(pa.Table.from_pylist(rows), path)
    published = infer_stage([{k: v for k, v in row.items() if k != "bill_id"} for row in rows], newest_first=True,
                            bill_type="s").stage
    assert published == "other_chamber"
    assert build.rederived_stages(path) == {"119-s-12": published}


def test_a_bare_summary_digest_refuses_the_run_before_any_compare(tmp_path, scoped_119):
    first = run(tmp_path / "first", prior=None, feed=None, bulk=StubBulkAcquirer())
    schema = pq.read_schema(first["bill_summaries"])
    row = {name: None for name in schema.names} | {"bill_id": "119-hr-6028", "content_hash": "a" * 64}
    pq.write_table(pa.Table.from_pylist([row], schema=schema), tmp_path / "first" / "bill_summaries.parquet")
    with pytest.raises(ValueError, match="bare-hex content_hash"):
        run(tmp_path / "second", prior=tmp_path / "first", feed=None, bulk=StubBulkAcquirer())



# --- the archive route (ss-7ovu): Common Crawl captures retained through CaptureEvidence ---------------------------


CRAWL = "CC-MAIN-2026-43"
WARC = "crawl-data/CC-MAIN-2026-43/segments/1/warc/CC-MAIN-20261017050455-20261017080455-00576.warc.gz"
CARD = (
    b'<html><head><link rel="canonical" href="https://www.cbo.gov/publication/62720" /></head><body>'
    b'<a href="/system/files/2026-09/s4429.pdf">View Document</a>'
    b'<table data-cbo-region="estimate-table"><caption><span data-cbo-field="at-a-glance-title">S. 4429</span>'
    b'</caption><thead><tr><th data-cbo-cell-type="column-heading">2026</th>'
    b'<th data-cbo-cell-type="column-heading">2026-2031</th><th data-cbo-cell-type="column-heading">2026-2036</th>'
    b'</tr></thead><tbody><tr data-cbo-unit="millions-usd" data-cbo-field="revenues">'
    b'<td data-cbo-cell-type="value" data-cbo-period="2026">-5</td>'
    b'<td data-cbo-cell-type="value" data-cbo-period="2026-2031">*</td>'
    b'<td data-cbo-cell-type="value" data-cbo-period="2026-2036">1,234</td></tr></tbody></table></body></html>'
)
NOTICE = b'<html><head><link rel="canonical" href="https://www.cbo.gov/publication/62589" /></head></html>'
PDF_BYTES = b"%PDF-1.4\n1 0 obj\n<< /Type /Catalog >>\nendobj\ntrailer\n<< /Root 1 0 R >>\n%%EOF\n"


def _member(url, payload, mime):
    stream = io.BytesIO()
    writer = WARCWriter(stream, gzip=True)
    http = StatusAndHeaders("200 OK", [("Content-Type", mime), ("x-datadome", "protected")], protocol="HTTP/1.1")
    writer.write_record(writer.create_warc_record(url, "response", payload=io.BytesIO(payload), http_headers=http))
    return stream.getvalue()


def _archive(pdf=PDF_BYTES, *, card=CARD, pdf_url="https://www.cbo.gov/system/files/2026-09/s4429.pdf"):
    """A tiny Common Crawl: one WARC file holding a card page, a notice page and a PDF; its index; its pages."""
    warc, rows = b"", []
    for url, payload, mime in (
        ("https://www.cbo.gov/publication/62720", card, "text/html"),
        ("https://www.cbo.gov/publication/62589", NOTICE, "text/html"),
        (pdf_url, pdf, "application/pdf"),
    ):
        member = _member(url, payload, mime)
        rows.append({"url": url, "timestamp": "20261017051839", "status": "200", "mime": mime,
                     "digest": payload_sha1(payload), "offset": str(len(warc)), "length": str(len(member)),
                     "filename": WARC, "recordid": url})
        warc += member
    return warc, rows


def _transport(warc, rows, calls):
    def handle(request):
        calls.append(request)
        url = str(request.url)
        if request.url.host == "index.commoncrawl.org":
            if "showNumPages" in url:
                return httpx.Response(200, stream=httpx.ByteStream(b'{"pages": 1}'),
                                      headers={"content-type": "text/x-ndjson"})
            pattern = request.url.params["url"].removesuffix("*")
            body = b"".join(json.dumps(row).encode() + b"\n" for row in rows if pattern in row["url"])
            return httpx.Response(200, stream=httpx.ByteStream(body), headers={"content-type": "text/x-ndjson"})
        first, last = map(int, request.headers["Range"].removeprefix("bytes=").split("-"))
        return httpx.Response(206, stream=httpx.ByteStream(warc[first:last + 1]),
                              headers={"content-type": "application/octet-stream",
                                       "content-range": f"bytes {first}-{last}/{len(warc)}"})
    return httpx.MockTransport(handle)


def test_archived_cards_are_gated_and_every_capture_receipt_names_its_archive_coordinates(tmp_path):
    warc, rows = _archive()
    rows.append({**rows[0], "timestamp": "20250105000000"})  # an earlier crawl of the card page: counted, not read
    calls = []
    evidence = CaptureEvidence(tmp_path / "run", "bill-family")
    bound = cbo.cbo_archive_evidence(evidence)
    items = [CboEstimateItem(0, "62720", "S. 4429", "Wed, 16 Sep 2026 17:00:00 -0400",
                             "https://www.cbo.gov/publication/62720", None, "S. 4429"),
             CboEstimateItem(1, "62589", "Suspension", "Fri, 11 Sep 2026 17:00:00 -0400",
                             "https://www.cbo.gov/publication/62589", None, None),
             CboEstimateItem(2, "1", "Never crawled", "Fri, 11 Sep 2026 17:00:00 -0400",
                             "https://www.cbo.gov/publication/1", None, None),
             CboEstimateItem(3, "62999", "S. 4429 page uncrawled", "Fri, 11 Sep 2026 17:00:00 -0400",
                             "https://www.cbo.gov/publication/62999", None, "S. 4429")]
    with WebArchiveAcquirer(max_requests=12, min_request_interval_seconds=0,
                            transport=_transport(warc, rows, calls)) as acquirer:
        sweep = cbo.sweep_cbo_archive_index([CRAWL], acquirer=acquirer, evidence=bound, reserve=3)
        cards = cbo.read_cbo_archive_cards(items, 119, sweep, acquirer=acquirer, evidence=bound)
        assert acquirer.request_count == len(calls) == 7  # 2 page counts + 2 index pages + 2 pages + 1 PDF
    evidence.finish()
    assert all(call.url.host in {"index.commoncrawl.org", "data.commoncrawl.org"} for call in calls)
    # A PDF without an archived page is omitted and counted as its own gap (owner Q4): no request, no card.
    assert [(card.publication_id, card.outcome) for card in cards] == [
        ("62720", "card"), ("62589", "absent"), ("1", "unarchived"), ("62999", "pdf-only")]
    # The latest capture is read; the count and the earliest timestamp are kept (owner Q3).
    assert (cards[0].captures, cards[0].earliest_timestamp) == (2, "20250105000000")
    assert (cards[1].captures, cards[1].earliest_timestamp) == (1, "20261017051839")
    assert cards[0].card.measures == {"revenues": ("-5", "*", "1,234")}
    assert cards[0].card.periods == ("2026", "2026-2031", "2026-2036")
    assert (cards[0].pdf_path, cards[0].match_rule) == ("/system/files/2026-09/s4429.pdf", "page_pdf")
    assert cards[0].pdf.response.payload == PDF_BYTES
    receipts = [document["receipt"] for _, document in iter_acquisition_receipts(tmp_path / "central-raw")]
    records = [r for r in receipts if r.get("stage") in {"cbo-archive-page", "cbo-archive-pdf"}]
    assert len(records) == 3 and len([r for r in receipts if r.get("stage") == "cbo-archive-index"]) == 4
    for receipt in records:
        assert receipt["authority"] == "archive" and receipt["archive_operator"] == "Common Crawl"
        assert receipt["requested_url"] == receipt["resolved_url"] == "https://data.commoncrawl.org/" + WARC
        assert receipt["original_publisher_url"].startswith("https://www.cbo.gov/")
        assert receipt["archive_timestamp"] == "20261017051839" and receipt["crawl_id"] == CRAWL
        assert receipt["index_sha256"].startswith("sha256:") and receipt["index_digest"] == receipt["payload_sha1"]
        assert receipt["warc_filename"] == WARC and receipt["warc_length"] > 0
        assert receipt["warc_record_id"] and ["x-datadome", "protected"] in receipt["archived_publisher_headers"]
        assert receipt["publisher_id"] == "cbo-web-archive" and receipt["policy_decision_id"] == "cbo-archive-route-q21/1"
    assert {r["native_id"] for r in records} == {"62720", "62589"}
    assert gzip.decompress(warc).count(b"WARC/1.0") == 3


def test_an_indexed_supporting_pdf_does_not_replace_the_missing_primary_estimate(tmp_path):
    card = CARD + b'<a href="/system/files/2026-09/supporting.pdf">Supporting baseline</a>'
    warc, rows = _archive(card=card, pdf_url="https://www.cbo.gov/system/files/2026-09/supporting.pdf")
    calls = []
    evidence = CaptureEvidence(tmp_path / "run", "bill-family")
    bound = cbo.cbo_archive_evidence(evidence)
    item = CboEstimateItem(0, "62720", "S. 4429", "Fri, 11 Sep 2026 17:00:00 -0400",
                           "https://www.cbo.gov/publication/62720", None, "S. 4429")
    with WebArchiveAcquirer(max_requests=12, min_request_interval_seconds=0,
                            transport=_transport(warc, rows, calls)) as acquirer:
        sweep = cbo.sweep_cbo_archive_index([CRAWL], acquirer=acquirer, evidence=bound, reserve=3)
        result, = cbo.read_cbo_archive_cards([item],119,sweep,acquirer=acquirer,evidence=bound)
    evidence.finish()
    assert result.card is not None and result.outcome == "card"
    assert result.pdf is None and result.pdf_path is None
    assert len(calls) == 5  # Index reads and the genuine page; no supporting-PDF request.


def test_an_archived_pdf_that_is_not_a_pdf_is_retained_and_refused_and_a_spent_budget_is_named(tmp_path):
    warc, rows = _archive(pdf=b"<html><body>Access denied</body></html>")
    calls = []
    evidence = CaptureEvidence(tmp_path / "run", "bill-family")
    bound = cbo.cbo_archive_evidence(evidence)
    items = [CboEstimateItem(0, "62720", "S. 4429", "Wed, 16 Sep 2026 17:00:00 -0400",
                             "https://www.cbo.gov/publication/62720", None, "S. 4429"),
             CboEstimateItem(1, "62589", "Suspension", "Fri, 11 Sep 2026 17:00:00 -0400",
                             "https://www.cbo.gov/publication/62589", None, None)]
    with WebArchiveAcquirer(max_requests=12, min_request_interval_seconds=0,
                            transport=_transport(warc, rows, calls)) as acquirer:
        sweep = cbo.sweep_cbo_archive_index([CRAWL], acquirer=acquirer, evidence=bound, reserve=3)
        cards = cbo.read_cbo_archive_cards(items, 119, sweep, acquirer=acquirer, evidence=bound, max_pages=1)
    evidence.finish()
    assert [(card.publication_id, card.outcome) for card in cards] == [("62720", "card"), ("62589", "not-fetched")]
    assert cards[0].pdf is None and cards[0].match_rule == "page_pdf"
    receipts = [document["receipt"] for _, document in iter_acquisition_receipts(tmp_path / "central-raw")]
    # The spent request's bytes are kept: the refused "PDF" is retained beside the page.
    assert sorted(r["stage"] for r in receipts if r.get("stage") in {"cbo-archive-page", "cbo-archive-pdf"}) == [
        "cbo-archive-page", "cbo-archive-pdf"]
    journal = [json.loads(line) for line in (evidence.artifact_dir / "journal.jsonl").read_text().splitlines()]
    refused = [event for event in journal if event["event"] == "source-validation"]
    assert [(e["stage"], e["native_id"], e["outcome"]) for e in refused] == [("cbo-archive-pdf", "62720", "refused")]
    assert "archived CBO estimate PDF" in refused[0]["message"]


def test_the_sweep_keeps_its_reserve_and_lists_what_it_left_unread(tmp_path):
    warc, rows = _archive()
    calls = []
    evidence = CaptureEvidence(tmp_path / "run", "bill-family")
    with WebArchiveAcquirer(max_requests=5, min_request_interval_seconds=0,
                            transport=_transport(warc, rows, calls)) as acquirer:
        sweep = cbo.sweep_cbo_archive_index([CRAWL, "CC-MAIN-2026-38"], acquirer=acquirer,
                                            evidence=cbo.cbo_archive_evidence(evidence), reserve=3)
        assert acquirer.remaining_requests == 3
    evidence.finish()
    assert len(calls) == 2
    assert sweep.unread == ((CRAWL, "www.cbo.gov/system/files/*", "budget"),
                            ("CC-MAIN-2026-38", "www.cbo.gov/publication/*", "budget"),
                            ("CC-MAIN-2026-38", "www.cbo.gov/system/files/*", "budget"))


def test_latest_capture_is_the_newest_200_and_a_query_only_breaks_a_tie():
    def row(url, timestamp, status=200):
        return ArchiveCandidate("Common Crawl", url, timestamp, status, "text/html", "A" * 32)

    plain, query, newer_403 = (row("https://www.cbo.gov/publication/1", "20260101000000"),
                               row("https://www.cbo.gov/publication/1?utm_source=x", "20260301000000"),
                               row("https://www.cbo.gov/publication/1", "20260401000000", 403))
    tied = row("https://www.cbo.gov/publication/1", "20260301000000")
    assert cbo.latest_capture([plain, query, newer_403]) is query
    assert cbo.latest_capture([plain, query, tied]) is tied
    assert cbo.latest_capture([newer_403]) is None


def test_an_index_that_answers_5xx_is_a_recorded_gap_not_a_stopped_sweep(tmp_path):
    warc, rows = _archive()
    calls = []
    inner = _transport(warc, rows, [])

    def handle(request):
        calls.append(request)
        if "system/files" in str(request.url) and "showNumPages" not in str(request.url):
            return httpx.Response(502, stream=httpx.ByteStream(b"bad gateway"))
        return inner.handle_request(request)

    evidence = CaptureEvidence(tmp_path / "run", "bill-family")
    with WebArchiveAcquirer(max_requests=10, min_request_interval_seconds=0,
                            transport=httpx.MockTransport(handle)) as acquirer:
        sweep = cbo.sweep_cbo_archive_index([CRAWL], acquirer=acquirer, evidence=cbo.cbo_archive_evidence(evidence),
                                            reserve=0)
    evidence.finish()
    assert sweep.unread == ((CRAWL, "www.cbo.gov/system/files/*", "RetryableHTTPStatusError"),)
    assert len(sweep.candidates) == 2 and len(calls) == 5  # 2 page counts, 1 index, 2 attempts at the 502
