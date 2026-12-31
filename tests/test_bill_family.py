"""Hermetic end-to-end test for the bill-family transform.

No network and no model: the two acquirers are stubbed with the fixture bytes
copied from spicy-docs (see ``tests/fixtures/govinfo_bills/README.md``), and
both model seams stay unwired because no key is set. What this establishes is
that the transform drives ``build_bill_family`` correctly and publishes all
thirteen tables plus its own archive state — not that any rule inside it is
right, which is spicy-docs' own test's job.

119 HR 6028 is used because it offers two consecutive printings, which is the
smallest input that reaches the section and diff tables as well as the
status-derived ones.

``StubBulkAcquirer`` reproduces ``BulkStatusAcquirer``'s ``unchanged_since``
contract rather than just recording the argument: reading the listing only when
given something to compare against, refusing an entry that names a different
file, and returning ``skipped_unchanged`` with no archive and no zip capture.
A stub that always served the zip could not tell a wired skip from an unwired
one, which is the whole point of the second-run test below.
"""

from __future__ import annotations

import json
import re
import shutil
from collections.abc import Callable, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import TypedDict

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from loguru import logger
from spicy_docs.extraction import gemini
from spicy_docs.interpretation.bill_summaries import DIFF_SUMMARY_ANSWER_SCHEMA, SUMMARY_ANSWER_SCHEMA
from spicy_docs.interpretation.section_classification import CLASSIFICATION_ANSWER_SCHEMA, LABEL_NAMES
from spicy_docs.schemas import TABLE_CONTRACTS
from spicy_docs.sources.congress.bill_status import BillIdentity, parse_bill_status
from spicy_docs.sources.congress.bill_status import BillSourceError
from spicy_docs.sources.congress.bulk_status import BulkListingEntry
from spicy_docs.transport.captured import CapturedBodyResponse
from spicy_docs.transport.credentials import CredentialRefusedError

from spicy_regs.transforms.build_bill_family import (
    ARCHIVE_COLUMNS,
    ARCHIVES_TABLE,
    BACKFILL_COLUMNS,
    BACKFILL_WALK_COLUMNS,
    BACKFILL_WALKS_TABLE,
    BACKFILLS_TABLE,
    BACKFILL_UNSUBSTANTIATED,
    FAMILY_TABLES,
    VOTE_REFERENCE_COLUMNS,
    VOTE_REFERENCES_TABLE,
    build_bill_family,
    engine_stamp,
)
from spicy_regs.sources.publication import PublicationError
from spicy_regs.transforms.table_merge import prior_members_path, prior_scratch_path
from tests.pdf_fixtures import make_multiline_pdf

FIXTURES = Path(__file__).parent / "fixtures" / "govinfo_bills"
IDENTITY = BillIdentity(congress=119, bill_type="hr", number=6028)
OBSERVED_AT = "2026-09-19T00:00:00Z"
BULKDATA = "https://www.govinfo.gov/bulkdata/BILLSTATUS"

#: The printings the fixture bill offers, by the package id each resolves to.
TEXT_FIXTURES = {
    "BILLS-119hr6028ih": "text-119hr6028ih.xml",
    "BILLS-119hr6028eh": "text-119hr6028eh.xml",
}


def _capture(url: str, body: bytes) -> CapturedBodyResponse:
    return CapturedBodyResponse(
        requested_url=url,
        resolved_url=url,
        status_code=200,
        content_type="text/xml",
        observed_at=OBSERVED_AT,
        body=body,
    )


class _Member:
    def __init__(self, status):
        self.status = status
        self.identity = status.identity
        self.refusal = None


class _Archive:
    def __init__(self, members):
        self.members = tuple(members)
        self.parsed_count = len(self.members)
        self.refused_count = 0


class _Acquisition:
    def __init__(self, archive, capture, *, skipped_unchanged=False, listing_capture=None, listing_entry=None):
        self.archive = archive
        self.capture = capture
        self.skipped_unchanged = skipped_unchanged
        self.listing_capture = listing_capture
        self.listing_entry = listing_entry


class _Listing:
    def __init__(self, zip_entry):
        self.zip_entry = zip_entry


class _ListingAcquisition:
    def __init__(self, listing, capture):
        self.listing = listing
        self.capture = capture


def zip_entry(congress: int, bill_type: str, *, size: int = 31_656_886) -> BulkListingEntry:
    """The folder's own zip entry as GovInfo's bulkdata listing states it."""
    name = f"BILLSTATUS-{congress}-{bill_type}.zip"
    return BulkListingEntry(
        name=name,
        display_label=name,
        just_file_name=name,
        link=f"{BULKDATA}/{congress}/{bill_type}/{name}",
        folder=False,
        formatted_last_modified_time="18-Sep-2026 20:26",
        modified_at=datetime(2026, 9, 18, 20, 26, tzinfo=UTC),
        mime_type="application/zip",
        file_extension="zip",
        formatted_size="30 MB",
        size=size,
    )


class StubBulkAcquirer:
    """Serves the one fixture bill for (119, hr) and an empty archive otherwise.

    Honors ``unchanged_since`` the way ``BulkStatusAcquirer`` does, so
    ``zip_downloads`` records only the folders whose zip bytes were really
    read and ``listings`` records the small listing requests.
    """

    def __init__(self, entry=zip_entry, status: bytes | None = None):
        self.calls: list[tuple[int, str]] = []
        self.zip_downloads: list[tuple[int, str]] = []
        self.listings: list[tuple[int, str]] = []
        self._entry = entry
        self._status = status

    def _listing_capture(self, congress: int, bill_type: str) -> CapturedBodyResponse:
        return _capture(f"{BULKDATA.replace('/bulkdata/', '/bulkdata/json/')}/{congress}/{bill_type}", b"{}")

    def list_archives(self, congress: int, bill_type: str):
        self.listings.append((congress, bill_type))
        return _ListingAcquisition(
            _Listing(self._entry(congress, bill_type)), self._listing_capture(congress, bill_type)
        )

    def acquire(self, congress: int, bill_type: str, *, unchanged_since: BulkListingEntry | None = None):
        self.calls.append((congress, bill_type))
        entry = self._entry(congress, bill_type)
        listing_capture = None
        if unchanged_since is not None:
            self.listings.append((congress, bill_type))
            listing_capture = self._listing_capture(congress, bill_type)
            if (unchanged_since.name, unchanged_since.link) != (entry.name, entry.link):
                raise BillSourceError("unchanged_since names a different file than this folder's own zip entry")
            if (unchanged_since.modified_at, unchanged_since.size) == (entry.modified_at, entry.size):
                return _Acquisition(
                    None, None, skipped_unchanged=True, listing_capture=listing_capture, listing_entry=entry
                )

        self.zip_downloads.append((congress, bill_type))
        body = self._status if self._status is not None else (FIXTURES / "status-119hr6028.xml").read_bytes()
        capture = _capture(entry.link, body)
        members = [_Member(parse_bill_status(body, identity=IDENTITY))] if (congress, bill_type) == (119, "hr") else []
        return _Acquisition(
            _Archive(members),
            capture,
            listing_capture=listing_capture,
            listing_entry=entry if unchanged_since is not None else None,
        )


class _BodyIdentity:
    def __init__(self, media_type: str, byte_size: int):
        self.media_type = media_type
        self.byte_size = byte_size


class _Package:
    """The three facts `body_text` reads off a fetched body, plus the capture."""

    def __init__(self, fmt: str, capture: CapturedBodyResponse, *, media_type: str = "text/xml"):
        self.format = fmt
        self.body_capture = capture
        self.body = _BodyIdentity(media_type, len(capture.body))


class StubBodyAcquirer:
    """Serves a printing's XML from the fixtures; refuses a package it has none for."""

    def __init__(self):
        self.requested: list[str] = []

    def acquire(self, package_id: str, *, max_bytes=None):
        self.requested.append(package_id)
        name = TEXT_FIXTURES.get(package_id)
        if name is None:
            raise LookupError(f"no fixture for {package_id}")
        url = f"https://www.govinfo.gov/content/pkg/{package_id}/xml/{package_id}.xml"
        return _Package("xml", _capture(url, (FIXTURES / name).read_bytes()))


def _no_prior(remote_key: str, local_path: Path) -> bool:
    return False


def test_printing_403_aborts_run_before_any_further_capture(tmp_path, monkeypatch):
    monkeypatch.setenv("BILL_FAMILY_CONGRESSES", "119")
    monkeypatch.setenv("BILL_FAMILY_BILL_TYPES", "hr")
    monkeypatch.setattr("spicy_regs.transforms.build_bill_family.resolve_gemini_key", lambda: None)

    class Refused(StubBodyAcquirer):
        def acquire(self, package_id, *, max_bytes=None):
            self.requested.append(package_id)
            raise CredentialRefusedError("stub: HTTP 403")

    bodies = Refused()
    with pytest.raises(CredentialRefusedError, match="403"):
        build_bill_family(
            tmp_path,
            bulk_acquirer=StubBulkAcquirer(),
            body_acquirer=bodies,
            max_version_fetches=10,
            download_prior=_no_prior,
        )
    assert len(bodies.requested) == 1, "the fixture offers two printings; the second must never be attempted"
    assert not list(tmp_path.glob("*.parquet")), "an aborted run must produce no capture tables or checkpoints"


def _prior_from(published: Path):
    """A ``download_prior`` that serves an earlier run's published files."""

    def download(remote_key: str, local_path: Path) -> bool:
        source = published / remote_key
        if not source.exists():
            return False
        shutil.copyfile(source, local_path)
        return True

    return download


def _members_from(published: Path):
    """A ``download_members`` that serves an earlier run's split table member for member, as ``r2.download_members``
    lays them out; a table that run published as one file comes back as that one file."""

    def download(remote_key: str, directory: Path) -> list[Path]:
        split, single = published / remote_key.removesuffix(".parquet"), published / remote_key
        if split.is_dir():
            shutil.copytree(split, directory / split.name, dirs_exist_ok=True)
            return sorted((directory / split.name).rglob("*.parquet"))
        if single.exists():
            shutil.copyfile(single, directory / remote_key)
            return [directory / remote_key]
        return []

    return download


class Priors(TypedDict, total=False):
    """The prior seams of ``build_bill_family``."""

    download_prior: Callable[[str, Path], bool]
    download_members: Callable[[str, Path], Sequence[Path]]


def _priors(published: Path | None) -> Priors:
    """Both prior seams, serving an earlier run's published outputs; ``None`` is a cold start with no prior at all."""
    if published is None:
        return Priors(download_prior=_no_prior)
    return Priors(download_prior=_prior_from(published), download_members=_members_from(published))


def read_output(path: Path) -> pa.Table:
    """One published output as a table: a file, or a split table's members in key order, Hive partitioning off.

    A split table with no rows has no member, and reads as an empty table with no columns.
    """
    if not path.is_dir():
        return pq.read_table(path)
    parts = sorted(path.rglob("*.parquet"))
    return pa.concat_tables(pq.ParquetFile(part).read() for part in parts) if parts else pa.table({})


def write_output(path: Path, table: pa.Table) -> None:
    """Replace one published output: a split table is rewritten one ``congress=<N>/part-000000.parquet`` per value."""
    if not path.is_dir():
        pq.write_table(table, path)
        return
    shutil.rmtree(path)
    path.mkdir()
    rows = table.to_pylist()
    for congress in sorted({row["congress"] for row in rows}):
        member = path / f"congress={congress}" / "part-000000.parquet"
        member.parent.mkdir()
        pq.write_table(
            pa.Table.from_pylist([row for row in rows if row["congress"] == congress], schema=table.schema), member
        )


@pytest.fixture
def family(tmp_path, monkeypatch):
    """One bill-family run over the fixture bill, keyless and offline."""
    monkeypatch.setenv("BILL_FAMILY_CONGRESSES", "119")
    monkeypatch.setenv("BILL_FAMILY_BILL_TYPES", "hr")
    # No model key: the three model-backed tables must come back empty.
    for name in ("GEMINI_API_KEY", "GOOGLE_API_KEY"):
        monkeypatch.delenv(name, raising=False)

    paths = build_bill_family(
        tmp_path,
        bulk_acquirer=StubBulkAcquirer(),
        body_acquirer=StubBodyAcquirer(),
        download_prior=_no_prior,
    )
    return {path.stem: path for path in paths}


OWN_TABLES = {
    ARCHIVES_TABLE: ARCHIVE_COLUMNS,
    VOTE_REFERENCES_TABLE: VOTE_REFERENCE_COLUMNS,
    BACKFILLS_TABLE: BACKFILL_COLUMNS,
    BACKFILL_WALKS_TABLE: BACKFILL_WALK_COLUMNS,
}


def test_every_family_table_is_published(family):
    expected = {contract for contract, _ in FAMILY_TABLES} | {"public_activity_events", *OWN_TABLES}
    assert set(family) == expected


def test_each_published_table_matches_its_contract_schema_or_its_own(family):
    """The thirteen contracts are spicy-docs'; the last four are this transform's."""
    for name, columns in OWN_TABLES.items():
        assert pq.read_table(family[name]).schema.names == list(columns), name


def test_each_published_table_matches_its_contract_schema(family):
    for name, path in family.items():
        if name in OWN_TABLES:
            continue
        contract = TABLE_CONTRACTS[name]
        assert read_output(path).schema.names == list(contract.columns), name


#: S. 3062's top-level committee list, verbatim from spicy-docs' ``tests/fixtures/bill_stage/BILLSTATUS-119s3062.xml``
#: (the round-4 B4 fixture): four activities, the referral listed twice.
S3062_COMMITTEES = b"""<committees>
      <item>
        <systemCode>ssju00</systemCode>
        <name>Judiciary Committee</name>
        <chamber>Senate</chamber>
        <type>Standing</type>
        <activities>
          <item>
            <name>Reported By</name>
            <date>2026-05-11T20:30:49Z</date>
          </item>
          <item>
            <name>Markup By</name>
            <date>2026-04-30T14:15:02Z</date>
          </item>
          <item>
            <name>Referred To</name>
            <date>2025-10-28T19:35:34Z</date>
          </item>
          <item>
            <name>Referred To</name>
            <date>2025-10-28T19:35:34Z</date>
          </item>
        </activities>
      </item>
    </committees>
    """


def test_a_bills_committee_activities_are_published_with_repeats_kept_apart(tmp_path, monkeypatch):
    """spicy-docs 0.54.0's bill_committee_activities is a family output, filled from the same committee walk.

    The committee list is spliced into the fixture bill: what this repository owns is that the reader's rows reach
    the published table under its contract, an exact repeat kept as occurrence 2 rather than merged away.
    """
    monkeypatch.setenv("BILL_FAMILY_CONGRESSES", "119")
    monkeypatch.setenv("BILL_FAMILY_BILL_TYPES", "hr")
    body = (FIXTURES / "status-119hr6028.xml").read_bytes().replace(b"<sponsors>", S3062_COMMITTEES + b"<sponsors>", 1)
    paths = build_bill_family(tmp_path, bulk_acquirer=StubBulkAcquirer(status=body),
                              body_acquirer=StubBodyAcquirer(), download_prior=_no_prior)
    published = {path.stem: path for path in paths}["bill_committee_activities"]
    rows = pq.read_table(published).to_pylist()
    assert pq.read_schema(published).names == list(TABLE_CONTRACTS["bill_committee_activities"].columns)
    assert sorted((row["activity_name"], row["activity_date"], row["occurrence"]) for row in rows) == [
        ("Markup By", "2026-04-30T14:15:02Z", "1"),
        ("Referred To", "2025-10-28T19:35:34Z", "1"),
        ("Referred To", "2025-10-28T19:35:34Z", "2"),
        ("Reported By", "2026-05-11T20:30:49Z", "1"),
    ]
    assert {(row["bill_id"], row["system_code"]) for row in rows} == {("119-hr-6028", "ssju00")}


def test_a_bill_with_no_recorded_votes_publishes_no_references(family):
    """The fixture bill's two actions record no roll call, so the table is empty rather than absent."""
    assert pq.read_table(family[VOTE_REFERENCES_TABLE]).to_pylist() == []


def test_the_bill_and_its_printings_are_there(family):
    bills = pq.read_table(family["congress_bills"]).to_pylist()
    assert [row["bill_id"] for row in bills] == ["119-hr-6028"]
    # The frozen prefix is filled from the same status as the appended columns.
    assert bills[0]["congress"] == "119"
    assert bills[0]["bill_type"] == "hr"

    versions = pq.read_table(family["bill_versions"]).to_pylist()
    # version_slug yields the full slug; the GovInfo suffix is what the
    # package id uses, which is why TEXT_FIXTURES is keyed the other way.
    assert {row["version_code"] for row in versions} == {"introduced-in-house", "engrossed-in-house"}
    assert all(row["bill_id"] == "119-hr-6028" for row in versions)
    # Bodies were fetched, so the capture columns are real rather than NULL.
    assert all(row["sha256"] and row["byte_size"] for row in versions)


def test_sections_are_parsed_and_every_parent_exists(family):
    sections = read_output(family["bill_sections"]).to_pylist()
    assert sections, "the XML printings must yield sections"
    parents = {
        (row["bill_id"], row["version_code"], row["source"])
        for row in pq.read_table(family["bill_versions"]).to_pylist()
    }
    for row in sections:
        assert (row["bill_id"], row["version_code"], row["source"]) in parents


def test_the_consecutive_pair_is_actually_compared(family):
    """The reason the fixture is a pair: the diff tables must be non-empty.

    ``financial_changes`` is deliberately not asserted here — this pair changes
    no dollar figure, so it yields none, and asserting it would be asserting
    the fixture rather than the transform.
    """
    diffs = pq.read_table(family["section_diffs"]).to_pylist()
    assert len(diffs) == 1, "one consecutive pair means one comparison"
    assert diffs[0]["bill_id"] == "119-hr-6028"
    assert diffs[0]["engine_revision"], "every diff row names the engine that produced it"
    assert pq.read_table(family["section_diff_items"]).to_pylist(), "the comparison must settle items"


def test_the_model_tables_are_empty_without_a_key(family):
    for name in ("section_classifications", "bill_summaries", "diff_summaries"):
        assert pq.read_table(family[name]).to_pylist() == [], name


# --- The model seams, stubbed at the client -------------------------------
#
# ``build_bill_family`` builds its own ``GeminiClient`` from the environment,
# so the seam a test reaches is the client: a stub in its place sits behind
# spicy-docs' ``gemini_call.model_call``, all three readers and every check
# they make, which is the whole path a live answer takes.
#
# **Which prompt arrived is decided by ``response_schema``** — the request's
# own copy of the answer declaration, which spicy-docs 0.22.0 derives from the
# same ``AnswerField`` tuple as the prompt and the reader — compared against
# the three constants the generators send. That is exact where matching a
# substring of the prompt was not, and it fails if the schema stops reaching
# the request at all.
#
# **The answer keys are literal spellings on purpose.** Deriving them from
# ``field.key for field in SUMMARY_FIELDS`` would make a stub that silently
# follows a key rename, and a test asking whether a real answer is read would
# then be asking whether this file agrees with itself. Spelled out, a
# divergence fails here loudly, which is the whole lesson of C1.

LABEL = LABEL_NAMES[0]
#: Long enough for the reader's 60-character floor and short of its 1200 cap.
GOOD_SUMMARY = (
    "This bill directs the named agency to carry out the program it describes, "
    "and says who is covered, for how long, and what has to be reported back."
)
GOOD_ANSWER = {"summary": GOOD_SUMMARY, "audience": "people the program serves", "topThreeProvisions": ["one"]}
#: What the first live call actually answered (spicy-docs receipt
#: ``c1-provenance.json``, 2026-09-19): the summary key right and the other
#: two invented. Not a hypothetical — it is the measured answer the declared
#: key set exists to refuse.
V1_ERA_ANSWER = {
    "summary": GOOD_SUMMARY,
    "most_affected_audience": "people the program serves",
    "notable_provisions": ["the first one", "the second one"],
}
GOOD_DIFF_ANSWER = {
    "headline": "the later printing rewrites the program section and adds a funding section",
    "keyChanges": ["the program section is rewritten", "a funding section is added"],
    "sectionsAdded": ["Funding"],
    "sectionsRemoved": [],
    "dollarChanges": ["$1,400,000 authorized"],
}


def _section_ids(prompt: str) -> list[str]:
    """The section ids the classification prompt itself lists, in its order.

    Read off the prompt rather than recomputed here: ``_read_row`` refuses a
    row naming a section outside the batch it was sent, so answering from the
    request is what a stub must do to reach the row shapers at all. Stripping
    the brackets is what the ``v3`` field asks for in so many words — under
    ``v2`` it said "copied exactly as given below", and the live model
    returned the brackets too and was refused, twice.
    """
    body = prompt.split("Sections:\n", 1)[1]
    return [chunk.split("]", 1)[0].removeprefix("[") for chunk in body.split("\n\n---\n\n")]


class StubGemini:
    """A ``GenerationClient`` answering in the shape the request it was handed states.

    One client serves every prompt, as the real one does. ``summary_answer``
    replaces the summary answer alone, which is how a refusal is fed to one
    table without disturbing the others.
    """

    def __init__(self, *, summary_answer: dict | None = None):
        self.summary_answer = summary_answer
        self.calls: list[tuple[str, object]] = []

    def generate(self, model: str, body: dict) -> dict:
        prompt = body["contents"][0]["parts"][0]["text"]
        config = body["generationConfig"]
        assert config["responseMimeType"] == "application/json"
        schema = config.get("responseJsonSchema")
        assert schema is not None, "since 0.22.0 every generator states its answer's shape on the request"
        self.calls.append((prompt, schema))
        return {"candidates": [{"content": {"parts": [{"text": json.dumps(self._answer(prompt, schema))}]}}]}

    def _answer(self, prompt: str, schema: object):
        if schema == CLASSIFICATION_ANSWER_SCHEMA:
            return [{"sectionId": ref, "label": LABEL, "confidence": 0.9} for ref in _section_ids(prompt)]
        if schema == DIFF_SUMMARY_ANSWER_SCHEMA:
            return dict(GOOD_DIFF_ANSWER)
        assert schema == SUMMARY_ANSWER_SCHEMA, "a fourth request schema is a prompt this stub does not answer"
        return dict(self.summary_answer) if self.summary_answer is not None else dict(GOOD_ANSWER)


def _changed_eh() -> bytes:
    """The engrossed fixture with its one section rewritten and a second added.

    The committed pair settles as entirely ``unchanged``, so ``summarize_diff``
    declines before asking anything and the diff reader is never reached — the
    gap this exists to close. Derived from the fixture bytes rather than
    committed as a third file, so what differs from the real printing is
    stated in one place and cannot drift from it.
    """
    fixture = (FIXTURES / TEXT_FIXTURES["BILLS-119hr6028eh"]).read_text()
    rewritten = fixture.replace(
        "<header>Short title</header>",
        "<header>Short title and purpose</header>",
    ).replace(
        "</legis-body>",
        '    <section id="HADDEDSECTION0000000000000000001">\n'
        "      <enum>2.</enum>\n"
        "      <header>Funding</header>\n"
        '      <text display-inline="no-display-inline">There is authorized to be appropriated '
        "$1,400,000 to carry out this Act.</text>\n"
        "    </section>\n"
        "  </legis-body>",
    )
    assert rewritten != fixture, "the changed printing must actually differ from the fixture"
    return rewritten.encode()


class StubChangedBodyAcquirer(StubBodyAcquirer):
    """``StubBodyAcquirer`` serving a changed engrossed printing, so the pair has a diff."""

    def acquire(self, package_id: str, *, max_bytes=None):
        package = super().acquire(package_id, max_bytes=max_bytes)
        if package_id != "BILLS-119hr6028eh":
            return package
        url = package.body_capture.requested_url
        return _Package("xml", _capture(url, _changed_eh()))


def _modelled_run(tmp_path, monkeypatch, *, summary_answer: dict | None = None, body_acquirer=None):
    """One run with the model seams wired to ``StubGemini``; returns tables, warnings and the client."""
    monkeypatch.setenv("BILL_FAMILY_CONGRESSES", "119")
    monkeypatch.setenv("BILL_FAMILY_BILL_TYPES", "hr")
    # Not a credential: `GeminiClient` is replaced below and never sends it.
    # It is only what `resolve_gemini_key` reads to decide the seams are wired.
    monkeypatch.setenv("GEMINI_API_KEY", "stub")
    monkeypatch.delenv("GOOGLE_API_KEY", raising=False)

    client = StubGemini(summary_answer=summary_answer)
    monkeypatch.setattr(gemini, "GeminiClient", lambda *, api_key: client)

    messages: list[str] = []
    sink = logger.add(messages.append, level="WARNING", format="{message}")
    try:
        paths = build_bill_family(
            tmp_path,
            bulk_acquirer=StubBulkAcquirer(),
            body_acquirer=body_acquirer or StubBodyAcquirer(),
            download_prior=_no_prior,
        )
    finally:
        logger.remove(sink)
    return {path.stem: path for path in paths}, messages, client


def test_a_produced_row_is_stamped_with_the_prompt_version_that_asked_for_it(tmp_path, monkeypatch):
    """A row must say which prompt produced it: summaries ``v2``, labels ``v3``.

    Asserted as literals, not against each module's ``PROMPT_VERSION``:
    reading back the constant the column is filled from would agree with
    itself whatever it said, and this column is how a stored row is told apart
    from one an earlier prompt produced (``needs_regeneration`` reads it).
    """
    tables, _messages, _client = _modelled_run(tmp_path, monkeypatch)

    summaries = pq.read_table(tables["bill_summaries"]).to_pylist()
    assert summaries, "a wired seam over two text printings must produce summary rows"
    assert {row["prompt_version"] for row in summaries} == {"v2"}
    assert all(row["bill_id"] == "119-hr-6028" for row in summaries)
    assert all(row["summary"] == GOOD_SUMMARY for row in summaries)

    classifications = pq.read_table(tables["section_classifications"]).to_pylist()
    assert classifications, "the classifier answered every section it was sent"
    assert {row["prompt_version"] for row in classifications} == {"v3"}
    assert {row["label"] for row in classifications} == {LABEL}


def test_a_v1_era_answer_is_refused_by_name_and_the_run_completes(tmp_path, monkeypatch):
    """The measured failure, end to end: one refusal record, and the rest of the run.

    ``most_affected_audience`` and ``notable_provisions`` are what the first
    live call answered. The reader refuses it naming **both** absent keys at
    once — ``v1`` refused the same answer but stopped at the first — and since
    spicy-docs 0.22.0 that refusal is a ``FamilyRefusal`` filed against the
    printing, not an exception out of the rollup. It must cost the summary
    rows only: the status-derived tables, the diff and the classifications
    this same client answered correctly are all still published.
    """
    tables, warnings, client = _modelled_run(tmp_path, monkeypatch, summary_answer=V1_ERA_ANSWER)

    assert pq.read_table(tables["bill_summaries"]).to_pylist() == [], "a refused answer must not be stored"
    # The wording is the family's own refusal reason, not this rollup's prose.
    refusals = [line for line in warnings if "bill_summaries" in line and "the model's answer was refused" in line]
    assert refusals, f"the refusal record must reach the run log: {warnings}"
    for line in refusals:
        assert "audience" in line and "topThreeProvisions" in line, line
        assert "most_affected_audience" not in line, "the answer's own spellings are not the reader's to offer"

    # The run completed: everything that does not depend on that answer is here.
    assert [row["bill_id"] for row in pq.read_table(tables["congress_bills"]).to_pylist()] == ["119-hr-6028"]
    assert pq.read_table(tables["bill_versions"]).to_pylist()
    assert pq.read_table(tables["section_diffs"]).to_pylist()
    classifications = pq.read_table(tables["section_classifications"]).to_pylist()
    assert classifications, "the classifier's own answers were fine and must still be stored"
    assert {row["prompt_version"] for row in classifications} == {"v3"}
    assert len(client.calls) > 1, "the run kept asking after the first refusal"


def test_a_changed_pair_runs_the_diff_reader_and_publishes_its_row(tmp_path, monkeypatch):
    """``summarize_diff`` and ``_read_diff_answer`` on a pair that actually changed.

    On the committed fixtures every settled correspondence is ``unchanged``,
    so the generator declines before asking and this reader is never reached —
    which is why `diff_summaries` had no coverage here at all. With one
    section rewritten and one added, the diff text is non-empty, the call is
    made, and the five-key answer is read into a row.
    """
    tables, _messages, client = _modelled_run(tmp_path, monkeypatch, body_acquirer=StubChangedBodyAcquirer())

    assert any(schema == DIFF_SUMMARY_ANSWER_SCHEMA for _prompt, schema in client.calls), (
        "a changed pair must reach the diff-summary generator"
    )
    rows = pq.read_table(tables["diff_summaries"]).to_pylist()
    assert len(rows) == 1, "one compared pair, one diff summary"
    row = rows[0]
    assert row["bill_id"] == "119-hr-6028"
    assert (row["from_version_code"], row["to_version_code"]) == ("introduced-in-house", "engrossed-in-house")
    assert row["headline"] == GOOD_DIFF_ANSWER["headline"]
    assert row["prompt_version"] == "v2"
    # The four list-valued keys survive the reader and the shaper as JSON.
    assert json.loads(row["key_changes_json"]) == GOOD_DIFF_ANSWER["keyChanges"]
    assert json.loads(row["sections_added_json"]) == GOOD_DIFF_ANSWER["sectionsAdded"]
    assert json.loads(row["sections_removed_json"]) == [], "an empty array is a stated answer, not a NULL"
    assert json.loads(row["dollar_changes_json"]) == GOOD_DIFF_ANSWER["dollarChanges"]


def test_the_first_run_reports_every_bill_as_added(family):
    """With no prior table, every bill is new — and that is what the events say."""
    events = pq.read_table(family["public_activity_events"]).to_pylist()
    assert events, "a first run over one bill must detect it"
    kinds = {row["event_type"] for row in events}
    assert "bill_added" in kinds
    assert all(row["bill_id"] == "119-hr-6028" for row in events)
    assert all(row["detected_at"] for row in events)


def test_only_the_scoped_archive_is_fetched(tmp_path, monkeypatch):
    """The scope env vars bound the walk; nothing outside them is requested."""
    monkeypatch.setenv("BILL_FAMILY_CONGRESSES", "119")
    monkeypatch.setenv("BILL_FAMILY_BILL_TYPES", "hr,s")
    monkeypatch.delenv("GEMINI_API_KEY", raising=False)
    bulk = StubBulkAcquirer()
    build_bill_family(tmp_path, bulk_acquirer=bulk, body_acquirer=StubBodyAcquirer(), download_prior=_no_prior)
    assert bulk.calls == [(119, "hr"), (119, "s")]


def test_the_version_fetch_cap_is_honored(tmp_path, monkeypatch):
    """Past the cap a printing still gets a row, with its body columns NULL."""
    monkeypatch.setenv("BILL_FAMILY_CONGRESSES", "119")
    monkeypatch.setenv("BILL_FAMILY_BILL_TYPES", "hr")
    monkeypatch.delenv("GEMINI_API_KEY", raising=False)
    body = StubBodyAcquirer()
    paths = {
        p.stem: p
        for p in build_bill_family(
            tmp_path,
            bulk_acquirer=StubBulkAcquirer(),
            body_acquirer=body,
            max_version_fetches=1,
            download_prior=_no_prior,
        )
    }
    assert len(body.requested) == 1
    versions = pq.read_table(paths["bill_versions"]).to_pylist()
    assert len(versions) == 2, "both printings are still published"
    assert sum(1 for row in versions if row["sha256"]) == 1
    assert sum(1 for row in versions if row["sha256"] is None) == 1


def test_the_engine_stamp_carries_the_vendored_revision():
    """A wheel install states no commit, so the vendored one must be supplied."""
    stamp = engine_stamp()
    assert stamp.name == "deltatrack"
    assert stamp.version
    assert len(stamp.revision) == 40, "the pinned DeltaTrack commit belongs in every diff row"


# --------------------------------------------------------------------------- #
# Incremental behavior: a steady-state run must not re-fetch what it holds.
# --------------------------------------------------------------------------- #
def _seed_prior(output_dir: Path, table: str, rows: list[dict]) -> None:
    """Write a prior published table where the merge and the index will find it."""
    contract = TABLE_CONTRACTS[table]
    filled = [{c: None for c in contract.columns} | row for row in rows]
    pq.write_table(
        pa.Table.from_pylist(filled, schema=pa.schema([(c, pa.string()) for c in contract.columns])),
        prior_scratch_path(output_dir, table),
    )


def _status_text_date() -> str | None:
    from spicy_docs.sources.congress.bill_status import parse_bill_status

    body = (FIXTURES / "status-119hr6028.xml").read_bytes()
    return parse_bill_status(body, identity=IDENTITY).update_date_including_text


@pytest.fixture
def scoped(monkeypatch):
    monkeypatch.setenv("BILL_FAMILY_CONGRESSES", "119")
    monkeypatch.setenv("BILL_FAMILY_BILL_TYPES", "hr")
    monkeypatch.delenv("GEMINI_API_KEY", raising=False)
    monkeypatch.delenv("GOOGLE_API_KEY", raising=False)


def test_an_unchanged_bill_costs_no_requests(tmp_path, scoped):
    """A completed bill skips bodies even when its folder's listing has moved."""
    first = tmp_path / "first"
    _run(first, StubBulkAcquirer())
    second = tmp_path / "second"
    second.mkdir()
    body = StubBodyAcquirer()
    bulk = StubBulkAcquirer(entry=lambda c, t: zip_entry(c, t, size=31_658_670))
    build_bill_family(second, bulk_acquirer=bulk, body_acquirer=body, **_priors(first))
    assert bulk.zip_downloads == [(119, "hr")]
    assert body.requested == [], "completed status, bodies and diffs need no repeated body fetch"


def test_a_changed_bill_is_rebuilt(tmp_path, scoped):
    """A different text stamp means the publisher changed something; re-read it."""
    _seed_prior(
        tmp_path,
        "congress_bills",
        [{"bill_id": "119-hr-6028", "update_date_including_text": "1999-01-01T00:00:00Z"}],
    )
    body = StubBodyAcquirer()
    build_bill_family(tmp_path, bulk_acquirer=StubBulkAcquirer(), body_acquirer=body, download_prior=_no_prior)
    assert len(body.requested) == 2


def test_a_split_prior_is_read_through_its_members_never_as_one_file(tmp_path, scoped):
    """Once split, ``r2.download`` refuses ``bill_sections.parquet``; the family reads it through its members."""
    first = tmp_path / "first"
    _run(first, StubBulkAcquirer())
    single_files = _prior_from(first)

    def download(remote_key: str, local_path: Path) -> bool:
        if remote_key == "bill_sections.parquet":
            raise PublicationError("bill_sections.parquet is published as 7 files; read it through table_members")
        return single_files(remote_key, local_path)

    body = StubBodyAcquirer()
    bulk = StubBulkAcquirer(entry=lambda c, t: zip_entry(c, t, size=31_658_670))
    second = tmp_path / "second"
    second.mkdir()
    build_bill_family(
        second, bulk_acquirer=bulk, body_acquirer=body, download_prior=download, download_members=_members_from(first)
    )
    assert body.requested == [], "the held sections were read from the members"


def test_the_prior_index_reads_every_members_sections_with_their_stored_congress(tmp_path):
    """Section counts come from each Congress's file; a member's ``congress=<N>`` directory adds no column."""
    from spicy_regs.transforms import build_bill_family as build

    printings = {"118-hr-1": 2, "119-hr-2": 1}
    _seed_prior(
        tmp_path,
        "bill_versions",
        [
            {
                "bill_id": bill,
                "version_code": "introduced-in-house",
                "source": "govinfo",
                "sha256": "sha256:x",
                "byte_size": "1",
                "format_name": "xml",
                "content_type": "text/xml",
                "section_count": str(count),
            }
            for bill, count in printings.items()
        ],
    )
    columns = TABLE_CONTRACTS["bill_sections"].columns
    sections = pa.Table.from_pylist(
        [
            {c: None for c in columns}
            | {
                "bill_id": bill,
                "version_code": "introduced-in-house",
                "source": "govinfo",
                "seq": str(seq),
                "congress": bill[:3],
            }
            for bill, count in printings.items()
            for seq in range(count)
        ],
        schema=pa.schema([(c, pa.string()) for c in columns]),
    )
    table = prior_members_path(tmp_path, "bill_sections") / "bill_sections"
    table.mkdir(parents=True)
    write_output(table, sections)
    members = sorted(table.rglob("*.parquet"))
    assert len(members) == 2

    index = build._prior_index({"bill_versions": prior_scratch_path(tmp_path, "bill_versions")}, members)

    assert {bill: index.xml_codes(bill) for bill in printings} == {bill: {"introduced-in-house"} for bill in printings}
    import duckdb

    assert ("congress", "VARCHAR") in [
        row[:2] for row in duckdb.sql(f"DESCRIBE SELECT * FROM {build._scan(members)}").fetchall()
    ]


def test_printings_already_held_are_not_refetched(tmp_path, scoped):
    """Both processed printings published: changed metadata keeps their acquired facts."""
    first = tmp_path / "first"
    prior = _run(first, StubBulkAcquirer())
    held = pq.read_table(prior["bill_versions"]).to_pylist()
    stamp = _status_text_date()
    assert stamp is not None
    changed_status = (FIXTURES / "status-119hr6028.xml").read_bytes().replace(stamp.encode(), b"2026-09-20T00:00:00Z")
    body = StubBodyAcquirer()
    second = tmp_path / "second"
    second.mkdir()
    bulk = StubBulkAcquirer(entry=lambda c, t: zip_entry(c, t, size=31_658_670), status=changed_status)
    paths = {p.stem: p for p in build_bill_family(second, bulk_acquirer=bulk, body_acquirer=body, **_priors(first))}
    assert body.requested == [], "a completed printing needs no second fetch"
    assert pq.read_table(paths["bill_versions"]).to_pylist() == held


def test_a_new_printing_pulls_its_neighbour_so_the_diff_still_happens(tmp_path, scoped):
    """Only the predecessor is held; a diff needs both sides, so both are fetched."""
    _seed_prior(
        tmp_path,
        "congress_bills",
        [{"bill_id": "119-hr-6028", "update_date_including_text": "1999-01-01T00:00:00Z"}],
    )
    _seed_prior(
        tmp_path,
        "bill_versions",
        [{"bill_id": "119-hr-6028", "version_code": "introduced-in-house", "source": "govinfo"}],
    )
    body = StubBodyAcquirer()
    paths = {
        p.stem: p
        for p in build_bill_family(
            tmp_path, bulk_acquirer=StubBulkAcquirer(), body_acquirer=body, download_prior=_no_prior
        )
    }
    assert set(body.requested) == {"BILLS-119hr6028ih", "BILLS-119hr6028eh"}
    assert pq.read_table(paths["section_diffs"]).to_pylist(), "the new pair must still be compared"


def _listed_row(code: str, label: str, date: str, suffix: str | None, *, source: str = "congress") -> dict:
    """One ``bill_versions`` row of 119 HR 6028 as the status pass lists it."""
    return {
        "bill_id": "119-hr-6028",
        "version_code": code,
        "source": source,
        "label": label,
        "version_date": date,
        "package_id": f"BILLS-119hr6028{suffix}" if suffix else None,
        "offered_formats_json": None,
        "sha256": "sha256:held" if source == "govinfo" else None,
    }


FOUR_PRINTINGS = (
    ("introduced-in-house", "Introduced in House", "2025-01-01T05:00:00Z", "ih"),
    ("reported-in-house", "Reported in House", "2025-02-01T05:00:00Z", "rh"),
    ("engrossed-in-house", "Engrossed in House", "2025-03-01T05:00:00Z", "eh"),
    ("rfs", "Referred in Senate", "2025-04-01T04:00:00Z", "rfs"),
)


def test_the_body_plan_reads_what_is_pending_and_the_neighbours_its_comparisons_need():
    """Two held XML printings, one compared; two listed without a body, and a comparison that skips one."""
    from spicy_regs.transforms.bill_family_bodies import plan_work

    rows = [_listed_row(*printing) for printing in FOUR_PRINTINGS]
    rows += [_listed_row(*printing, source="govinfo") for printing in FOUR_PRINTINGS[:2]]
    held = {"introduced-in-house", "reported-in-house"}
    skipping = ("introduced-in-house", "govinfo", "engrossed-in-house", "govinfo")
    [work], retired, redundant = plan_work(
        rows,
        held=lambda bill: held,
        xml=lambda bill: held,
        complete_pairs={("119-hr-6028", "introduced-in-house", "reported-in-house")},
        published_pairs={"119-hr-6028": {skipping}},
        shadowed={("119-hr-6028", "introduced-in-house")},
    )
    assert [printing.code for printing in work.printings] == [code for code, *_ in FOUR_PRINTINGS]
    assert work.pending == {"engrossed-in-house", "rfs"}
    assert work.open_pairs == [("reported-in-house", "engrossed-in-house"), ("engrossed-in-house", "rfs")]
    # A comparison is read for only when both of its sides will be in hand.
    assert work.needed({"engrossed-in-house", "rfs"}) == {"reported-in-house", "engrossed-in-house", "rfs"}
    assert work.needed({"rfs"}) == {"rfs"}
    assert work.needed(()) == set()
    assert retired == {("119-hr-6028", *skipping)}, "a comparison skipping a printing is retired"
    assert redundant == {("119-hr-6028", "introduced-in-house", "congress")}

    every = {code for code, *_ in FOUR_PRINTINGS}
    complete = {
        ("119-hr-6028", older, newer)
        for (older, *_), (newer, *_) in zip(FOUR_PRINTINGS, FOUR_PRINTINGS[1:], strict=False)
    }
    work, _, _ = plan_work(
        rows, held=lambda bill: every, xml=lambda bill: every, complete_pairs=complete, published_pairs={}
    )
    assert work == [], "a bill whose printings and comparisons are all published has no body work"


# --------------------------------------------------------------------------- #
# The bulk-listing skip: a folder whose zip has not moved is not downloaded.
# --------------------------------------------------------------------------- #
def _run(output_dir: Path, bulk: StubBulkAcquirer, priors: Priors | None = None) -> dict[str, Path]:
    output_dir.mkdir(exist_ok=True)
    paths = build_bill_family(
        output_dir, bulk_acquirer=bulk, body_acquirer=StubBodyAcquirer(), **(priors or _priors(None))
    )
    return {path.stem: path for path in paths}


def test_a_cold_folder_retains_the_listing_entry_it_did_not_need(tmp_path, scoped):
    """`acquire` reads no listing with nothing to compare, so the run asks for one itself.

    Without this, the retained table would stay empty and the skip could never
    fire on any later run — the failure would look exactly like a working
    pipeline that just never saves anything.
    """
    bulk = StubBulkAcquirer()
    paths = _run(tmp_path / "run", bulk)

    assert bulk.zip_downloads == [(119, "hr")], "a cold folder downloads its zip"
    assert bulk.listings == [(119, "hr")], "and asks for the listing once, to retain the entry"
    rows = pq.read_table(paths[ARCHIVES_TABLE]).to_pylist()
    assert len(rows) == 1
    expected = zip_entry(119, "hr")
    assert rows[0]["name"] == expected.name
    assert rows[0]["link"] == expected.link
    assert rows[0]["size"] == str(expected.size)
    assert rows[0]["modified_at"] == expected.modified_at.isoformat()
    assert rows[0]["congress"] == "119"
    assert rows[0]["bill_type"] == "hr"


def test_a_second_run_over_an_unchanged_listing_makes_no_zip_request(tmp_path, scoped):
    """The whole point of the retained entry: the zip is proved unchanged, not re-read."""
    first = tmp_path / "run1"
    _run(first, StubBulkAcquirer())

    second = StubBulkAcquirer()
    paths = _run(tmp_path / "run2", second, _priors(first))

    assert second.calls == [(119, "hr")], "the folder is still visited"
    assert second.listings == [(119, "hr")], "through its listing, which is the cheap half"
    assert second.zip_downloads == [], "and the zip itself is never requested"
    # The entry is retained again, so a third run can skip on the same evidence.
    assert len(pq.read_table(paths[ARCHIVES_TABLE]).to_pylist()) == 1


def test_a_list_era_row_the_zip_does_not_hold_does_not_reopen_its_folder(tmp_path, scoped):
    """119 HR 11 is reserved for the Minority Leader: listed by the old list writer, absent from BILLSTATUS."""
    first = tmp_path / "run1"
    paths = _run(first, StubBulkAcquirer())
    bills = pq.read_table(paths["congress_bills"])
    reserved = {column: None for column in bills.schema.names} | {
        "bill_id": "119-hr-11",
        "congress": "119",
        "bill_type": "hr",
        "number": "11",
        "title": "Reserved for the Minority Leader.",
        # The retired list writer's API URL with no provenance label, which
        # alone reopens a bill the zip holds (see ``RETIRED_LIST_URL_SOURCE``).
        "url": "https://api.congress.gov/v3/bill/119/hr/11?format=json",
    }
    pq.write_table(pa.Table.from_pylist([*bills.to_pylist(), reserved], schema=bills.schema), paths["congress_bills"])
    second = StubBulkAcquirer()
    _run(tmp_path / "run2", second, _priors(first))
    assert second.zip_downloads == [], "no read of the zip can qualify a row it does not hold"

    legacy = reserved | {"schema_version": "3.0.0"}
    pq.write_table(pa.Table.from_pylist([*bills.to_pylist(), legacy], schema=bills.schema), paths["congress_bills"])
    third = StubBulkAcquirer()
    _run(tmp_path / "run3", third, _priors(first))
    assert third.zip_downloads == [(119, "hr")], "a row a BILLSTATUS read wrote without an outcome is re-read"


def test_a_moved_zip_is_downloaded_again(tmp_path, scoped):
    """The comparison has to be able to say no, or the skip is just a cache that never expires."""
    first = tmp_path / "run1"
    _run(first, StubBulkAcquirer())

    # The publisher rebuilt the zip: same name and link, different size.
    moved = StubBulkAcquirer(entry=lambda c, t: zip_entry(c, t, size=31_658_670))
    _run(tmp_path / "run2", moved, _priors(first))

    assert moved.zip_downloads == [(119, "hr")]
    assert moved.listings == [(119, "hr")], "the listing is read once, inside acquire"


def test_a_retained_entry_naming_another_file_does_not_wedge_the_rollup(tmp_path, scoped):
    """A stale row is recognised before a request, so the fallback costs one listing read.

    ``acquire`` would refuse this entry by name — but only after reading the
    folder listing, and its refusal carries no listing to reuse, so passing it
    anyway would buy the same cold download for two reads instead of one.
    """
    first = tmp_path / "run1"
    _run(first, StubBulkAcquirer(entry=lambda c, t: zip_entry(c, "sres")))

    renamed = StubBulkAcquirer()
    paths = _run(tmp_path / "run2", renamed, _priors(first))

    assert renamed.zip_downloads == [(119, "hr")], "the zip is fetched rather than the run failing"
    assert renamed.listings == [(119, "hr")], "and the folder listing is read exactly once"
    rows = pq.read_table(paths[ARCHIVES_TABLE]).to_pylist()
    assert {row["name"] for row in rows} == {"BILLSTATUS-119-hr.zip"}, "and the bad row is replaced"


@pytest.mark.parametrize("prior_url_source", ["congress_api_list", None])
@pytest.mark.parametrize("native_url_present", [True, False])
def test_a_legacy_list_url_is_re_read_not_skipped(tmp_path, scoped, prior_url_source, native_url_present):
    """Plan A1's repair: the list writer's damage heals on the family's next run over the Congress.

    Its run of 2026-09-23 replaced BILLSTATUS instants with the list route's
    same-day dates and congress.gov page URLs with API resource URLs, labelled
    ``congress_api_list`` (or NULL before labels existed), and left ``update_date_including_text`` — the stamp
    the skip compares — alone. Without the label's re-read this bill is
    complete and its zip unchanged, so the run downloads nothing and the
    damaged cells stay (``test_a_second_run_over_an_unchanged_listing_makes_no_zip_request``).
    """
    first = tmp_path / "run1"
    held = _run(first, StubBulkAcquirer())
    bills = pq.read_table(held["congress_bills"])
    stated = bills.to_pylist()[0]
    assert stated["url"].startswith("https://www.congress.gov/bill/") and "T" in stated["update_date"]
    damaged = {
        "update_date": stated["update_date"][:10],
        "url": "https://api.congress.gov/v3/bill/119/hr/6028?format=json",
        "url_source": prior_url_source,
    }
    pq.write_table(pa.Table.from_pylist([stated | damaged], schema=bills.schema), held["congress_bills"])

    source = (FIXTURES / "status-119hr6028.xml").read_bytes()
    if not native_url_present:
        source, removed = re.subn(rb"<legislationUrl>.*?</legislationUrl>", b"", source)
        assert removed == 1
    second = StubBulkAcquirer(status=source)
    body = StubBodyAcquirer()
    (tmp_path / "run2").mkdir()
    paths = build_bill_family(tmp_path / "run2", bulk_acquirer=second, body_acquirer=body, **_priors(first))
    assert second.zip_downloads == [(119, "hr")], "the legacy URL's folder is read despite an unchanged zip"
    assert body.requested == [], "and its held printings are not fetched again"
    healed = next(p for p in paths if p.stem == "congress_bills")
    row = pq.read_table(healed).to_pylist()[0]
    expected = {k: stated[k] for k in damaged}
    if not native_url_present:
        expected.update(url=damaged["url"], url_source="inherited")
    assert {k: row[k] for k in damaged} == expected

    third = StubBulkAcquirer(status=source)
    _run(tmp_path / "run3", third, _priors(tmp_path / "run2"))
    assert third.zip_downloads == [], "proven inherited URLs do not force repeated status reads"


# --------------------------------------------------------------------------- #
# Recorded votes: the fifteenth output, read off the bill's own actions.
# --------------------------------------------------------------------------- #
#: chamber, session, roll number, date, url, and the optional seventh field.
#: The Senate entry carries a `<fullActionName>`; the House one does not, which
#: is the pair the publisher's own measurement found (absent on 58 of 58 JSON
#: entries, documented by the BILLSTATUS guide, so both states are real).
RECORDED_VOTES = {
    # The Senate action (index 0 in the fixture) and the House floor action (index 1).
    "Received in the Senate.": (
        "Senate",
        "2",
        "00312",
        "2026-06-09T20:14:02Z",
        "https://www.senate.gov/legislative/LIS/roll_call_votes/vote1192/vote_119_2_00312.xml",
        "MOTION TO CONSIDER",
    ),
    "Motion to reconsider laid on the table Agreed to without objection.": (
        "House",
        "2",
        "306",
        "2026-06-08T19:48:09Z",
        "https://clerk.house.gov/evs/2026/roll306.xml",
        None,
    ),
}


def _voted_status() -> bytes:
    """The fixture bill with one recorded vote on each of its two actions.

    Derived from the fixture rather than committed beside it, the way the
    PDF-only status is: only a `<recordedVotes>` block is added under each
    action's `<text>`, in the guide's own element spelling, so the parser
    reads it exactly as it reads a real BILLSTATUS. One vote per chamber, so
    both URL grammars and both chamber spellings are exercised.
    """
    raw = (FIXTURES / "status-119hr6028.xml").read_text()
    for action_text, (chamber, session, roll, date, url, full_name) in RECORDED_VOTES.items():
        named = "" if full_name is None else f"<fullActionName>{full_name}</fullActionName>"
        block = (
            f"<text>{action_text}</text>\n        <recordedVotes><recordedVote>"
            f"<chamber>{chamber}</chamber><congress>119</congress><date>{date}</date>{named}"
            f"<rollNumber>{roll}</rollNumber><sessionNumber>{session}</sessionNumber><url>{url}</url>"
            f"</recordedVote></recordedVotes>"
        )
        assert f"<text>{action_text}</text>" in raw
        raw = raw.replace(f"<text>{action_text}</text>", block, 1)
    return raw.encode()


def test_recorded_votes_on_a_bills_actions_are_published_as_references(tmp_path, scoped):
    """Each `recordedVotes` entry becomes one row naming the bill, the roll call and the action it sat on."""
    paths = {
        p.stem: p
        for p in build_bill_family(
            tmp_path,
            bulk_acquirer=StubBulkAcquirer(status=_voted_status()),
            body_acquirer=StubBodyAcquirer(),
            download_prior=_no_prior,
        )
    }
    rows = pq.read_table(paths[VOTE_REFERENCES_TABLE]).to_pylist()
    # Keyed by the action each entry sat on, because the merge publishes in
    # identity order (chamber sorts before session), not publisher order.
    by_action = {row["action_index"]: row for row in rows}
    assert [
        (by_action[i]["chamber"], by_action[i]["congress"], by_action[i]["session"], by_action[i]["roll_number"])
        for i in ("0", "1")
    ] == [
        ("senate", "119", "2", "312"),
        ("house", "119", "2", "306"),
    ], "chamber lowercased, numbers read as integers (the Senate's leading zeros go)"
    for row in rows:
        assert row["bill_id"] == "119-hr-6028"
        assert row["url"] and row["date"] and row["observed_at"] == OBSERVED_AT

    # The optional seventh field, both ways: `_full_action_name` finds the entry
    # again on its action by the key the reference states, so a publisher that
    # resumes sending it is carried rather than silently dropped, and one that
    # does not send it yields NULL rather than a guess.
    assert by_action["0"]["full_action_name"] == "MOTION TO CONSIDER"
    assert by_action["1"]["full_action_name"] is None


def test_references_are_keyed_by_action_so_one_roll_call_on_two_actions_is_two_rows(tmp_path, scoped):
    """The publisher attaches a passage vote to every floor action it settled; both are kept."""
    house = RECORDED_VOTES["Motion to reconsider laid on the table Agreed to without objection."]
    same_on_both = {text: house for text in RECORDED_VOTES}
    raw = (FIXTURES / "status-119hr6028.xml").read_text()
    for action_text, (chamber, session, roll, date, url, _full_name) in same_on_both.items():
        block = (
            f"<text>{action_text}</text><recordedVotes><recordedVote><chamber>{chamber}</chamber>"
            f"<congress>119</congress><date>{date}</date><rollNumber>{roll}</rollNumber>"
            f"<sessionNumber>{session}</sessionNumber><url>{url}</url></recordedVote></recordedVotes>"
        )
        raw = raw.replace(f"<text>{action_text}</text>", block, 1)
    paths = {
        p.stem: p
        for p in build_bill_family(
            tmp_path,
            bulk_acquirer=StubBulkAcquirer(status=raw.encode()),
            body_acquirer=StubBodyAcquirer(),
            download_prior=_no_prior,
        )
    }
    rows = pq.read_table(paths[VOTE_REFERENCES_TABLE]).to_pylist()
    assert sorted(r["action_index"] for r in rows) == ["0", "1"]
    assert {r["roll_number"] for r in rows} == {"306"}


def _shifted_status(status: bytes, *, votes: bool) -> bytes:
    """``status`` as a later capture: one more action at the head of the newest-first list, so every recorded vote
    sits one position later, and a moved text stamp so the family reads the bill again."""
    raw = (status if votes else (FIXTURES / "status-119hr6028.xml").read_bytes()).decode()
    stamp = "<updateDateIncludingText>2026-09-09T17:31:22Z</updateDateIncludingText>"
    assert stamp in raw
    return (
        raw.replace("<actions>", "<actions><item><actionDate>2026-06-10</actionDate><text>Held at the desk.</text>"
                    "<type>Floor</type></item>", 1)
        .replace(stamp, "<updateDateIncludingText>2026-09-10T00:00:00Z</updateDateIncludingText>", 1)
        .encode()
    )


def _reread(first: Path, status: bytes) -> dict[str, Path]:
    """A second run over ``first``'s outputs whose bulk zip changed and whose status is ``status``."""
    second = first.parent / "second"
    return _run(second, StubBulkAcquirer(entry=lambda c, t: zip_entry(c, t, size=31_658_670), status=status),
                _priors(first))


def test_a_shorter_status_retires_trailing_positions_and_duplicate_votes(tmp_path, scoped):
    first = tmp_path / "first"
    raw = _voted_status()
    _run(first, StubBulkAcquirer(status=_shifted_status(raw, votes=True)))
    # The replacement list repeats just the first vote. No action from
    # the longer prior survives at position 2, even if its text differs.
    prefix, actions = raw.split(b"<actions>", 1)
    items, suffix = actions.split(b"</actions>", 1)
    first_item = items.split(b"</item>", 1)[0] + b"</item>"
    paths = _reread(first, prefix + b"<actions>" + first_item * 2 + b"</actions>" + suffix)
    # The reader links latestAction to the last matching source occurrence.
    kept = pq.read_table(paths["bill_actions"])
    assert kept["action_index"].to_pylist() == ["1"] and kept["is_latest_action"].to_pylist() == ["true"]
    assert pq.read_table(paths["congress_bills"])["action_count"].to_pylist() == ["1"]
    assert pq.read_table(paths[VOTE_REFERENCES_TABLE])["action_index"].to_pylist() == ["1"]


def test_a_re_read_bill_replaces_its_recorded_vote_references(tmp_path, scoped):
    """The publisher's action list is newest-first, so a position moves with every action added; a read status is
    the complete statement of its recorded votes, and the positions an earlier capture stated go with it. The votes
    rollup, which takes the lowest position, then points at the action that recorded the vote today."""
    from spicy_docs.interpretation.vote_matching import VoteKey

    from spicy_regs.transforms.build_roll_call_votes import _link_columns, _recorded_vote_references

    first = tmp_path / "first"
    _run(first, StubBulkAcquirer(status=_voted_status()))
    paths = _reread(first, _shifted_status(_voted_status(), votes=True))
    rows = pq.read_table(paths[VOTE_REFERENCES_TABLE]).to_pylist()
    assert sorted(row["action_index"] for row in rows) == ["1", "2"], "only the latest capture's positions survive"
    assert {row["observed_at"] for row in rows} == {OBSERVED_AT}

    key = VoteKey(119, "senate", 2, 312)
    votes = tmp_path / "votes"
    votes.mkdir()
    published = _prior_from(paths[VOTE_REFERENCES_TABLE].parent)
    references = [r for r in _recorded_vote_references(votes, (119,), published) or () if r.vote == key]
    assert _link_columns(key, references, None)["match_action_index"] == "1"


def test_an_unread_bill_keeps_its_recorded_vote_references(tmp_path, scoped):
    first = tmp_path / "first"
    before = pq.read_table(_run(first, StubBulkAcquirer(status=_voted_status()))[VOTE_REFERENCES_TABLE]).to_pylist()
    second = tmp_path / "second"
    after = pq.read_table(_run(second, StubBulkAcquirer(), _priors(first))[VOTE_REFERENCES_TABLE]).to_pylist()
    assert after == before, "an unchanged zip is not read, so the bill's references stand"


def test_a_bill_not_read_again_keeps_only_its_newest_captures_references(tmp_path, scoped):
    """The sweep for rows two captures left behind before re-read bills replaced theirs: the newest capture stands."""
    held = [
        {"bill_id": "119-hr-1", "chamber": "senate", "congress": "119", "session": "2", "roll_number": "235",
         "action_index": index, "url": "https://www.senate.gov/x.xml", "date": "2026-09-15T22:25:00Z",
         "full_action_name": None, "observed_at": observed}
        for index, observed in (("8", "2026-09-23T00:00:00Z"), ("9", "2026-09-25T00:00:00Z"), ("16", "2026-10-03T00:00:00Z"))
    ] + [
        {"bill_id": "119-hr-2", "chamber": "house", "congress": "119", "session": "2", "roll_number": "7",
         "action_index": index, "url": "https://clerk.house.gov/evs/2026/roll007.xml", "date": "2026-09-15T00:00:00Z",
         "full_action_name": None, "observed_at": "2026-09-23T00:00:00Z"}
        for index in ("0", "1")
    ]
    pq.write_table(
        pa.Table.from_pylist(held, schema=pa.schema([(c, pa.string()) for c in VOTE_REFERENCE_COLUMNS])),
        prior_scratch_path(tmp_path, VOTE_REFERENCES_TABLE),
    )
    paths = _run(tmp_path, StubBulkAcquirer(status=_voted_status()))
    rows = pq.read_table(paths[VOTE_REFERENCES_TABLE]).to_pylist()
    assert sorted((r["bill_id"], r["action_index"]) for r in rows) == [
        ("119-hr-1", "16"), ("119-hr-2", "0"), ("119-hr-2", "1"), ("119-hr-6028", "0"), ("119-hr-6028", "1"),
    ], "one capture per held bill, both of a same-capture pair kept, the read bill's own rows beside them"


def test_a_re_read_status_recording_no_vote_empties_the_bills_references(tmp_path, scoped):
    first = tmp_path / "first"
    _run(first, StubBulkAcquirer(status=_voted_status()))
    paths = _reread(first, _shifted_status(b"", votes=False))
    assert pq.read_table(paths[VOTE_REFERENCES_TABLE]).num_rows == 0


# --------------------------------------------------------------------------- #
# The PDF rendition: reachable since 0.21.1 put PDF last in the preference
# rather than outside it, and the one branch that fills the cleanup_* columns.
# --------------------------------------------------------------------------- #
def _pdf_only_status() -> bytes:
    """The fixture bill with every printing offered only as PDF.

    The real case this stands in for is the pre-113th corpus, which offers no
    XML (spicy-docs `docs/research/pdf-only-corpus-2026-09-19.md`). Derived
    from the fixture rather than committed beside it so the two cannot drift:
    only the format URLs move, and `format_name` reads the rendition from the
    URL folder exactly as it does for the XML original.
    """
    raw = (FIXTURES / "status-119hr6028.xml").read_text()
    return re.sub(r"<url>(\S+?)/xml/(\S+?)\.xml</url>", r"<url>\1/pdf/\2.pdf</url>", raw).encode()


#: Two pages, each three real physical lines with its own gutter number
#: (1-3, a consecutive run starting at 1) and a genuine hyphen-wrap on the
#: first line, corroborated by its gutter number — the shape a real GPO
#: gutter-numbered page has under PyMuPDF's line-grouped extraction (a
#: content line immediately followed by its own bare digit line; see
#: ``spicy_docs.extraction.gpo_normalize``'s module docstring). No real fixture
#: from ``spicy-docs``' own ``tests/fixtures/gpo_pdf_text/README.md``
#: provenance is both under 200 KB and gutter-numbered — its two documents
#: under 200 KB (the ENR bill at 196,785 bytes, the committee report at
#: 199,803 bytes) are never GPO line-numbered by GPO's own print convention,
#: and its two gutter-numbered documents (223,439 and 206,513 bytes) both
#: exceed 200 KB — so this synthetic PDF stands in, built to exercise
#: ``is_gpo_layout`` for real rather than merely asserting its output is not
#: None.
PDF_GPO_PAGES = [
    [
        "Introduc-",
        "1",
        "ing this measure to amend the Act.",
        "2",
        "Additional provision text follows here today.",
        "3",
    ],
    [
        "Further findings support the measure describ-",
        "1",
        "ed in section one, presented here today now.",
        "2",
        "Enacted this day pursuant to the authority granted.",
        "3",
    ],
]


class StubPdfBodyAcquirer:
    """Serves each printing as a real, minimal, genuinely GPO-gutter-numbered PDF."""

    def __init__(self):
        self.requested: list[str] = []

    def acquire(self, package_id: str, *, max_bytes=None):
        self.requested.append(package_id)
        url = f"https://www.govinfo.gov/content/pkg/{package_id}/pdf/{package_id}.pdf"
        body = make_multiline_pdf(PDF_GPO_PAGES)
        capture = CapturedBodyResponse(
            requested_url=url,
            resolved_url=url,
            status_code=200,
            content_type="application/pdf",
            observed_at=OBSERVED_AT,
            body=body,
        )
        return _Package("pdf", capture, media_type="application/pdf")


@pytest.fixture
def pdf_family(tmp_path, scoped):
    """One run over a bill whose printings are offered only as PDF, with the warnings it logged."""
    messages: list[str] = []
    sink = logger.add(messages.append, level="WARNING", format="{message}")
    try:
        paths = build_bill_family(
            tmp_path,
            bulk_acquirer=StubBulkAcquirer(status=_pdf_only_status()),
            body_acquirer=StubPdfBodyAcquirer(),
            download_prior=_no_prior,
        )
    finally:
        logger.remove(sink)
    return {path.stem: path for path in paths}, messages


def test_a_pdf_printing_is_fetched_and_published_as_one(pdf_family):
    """PDF is last in the preference, not outside it: the body columns are real."""
    paths, _ = pdf_family
    versions = pq.read_table(paths["bill_versions"]).to_pylist()
    assert len(versions) == 2
    assert {row["format_name"] for row in versions} == {"pdf"}
    for row in versions:
        assert row["source"] == "govinfo"
        assert row["sha256"] and row["byte_size"] and row["observed_at"] and row["resolved_url"]


def test_the_pdf_cleanup_record_reaches_the_cleanup_columns(pdf_family):
    """`body_text`'s PDF branch is the GPO normalizer, and its record is what these columns are.

    They were NULL on every row before the 0.21.1 adoption: the transform
    never ran `body_text` at all. They went silently null again, in a
    different way, when this repository's PDF branch ran through
    `PypdfPageExtractor` instead of `body_text`'s default PyMuPDF extractor:
    pypdf glues a GPO gutter number onto the end of its content line
    ("Representa-1") rather than emitting it as PyMuPDF does — its own
    physical line immediately after — so `is_gpo_layout`'s adjacency
    detector never fires on a pypdf-read page, `cleanup_line_numbers` stays
    `False` on a genuinely numbered document, and `hyphen_rejoin_count` stays
    `0` since rejoin is gated on the layout verdict (measured
    `docs/research/gpo-normalizer-vs-upstream-2026-09-19.md` in spicy-docs:
    0 of 6, then 0 of 12, real gutter numbers rejoined under pypdf, vs 6 of 6
    and 12 of 12 under PyMuPDF). `PDF_GPO_PAGES` is genuinely gutter-numbered
    (see its own docstring), so asserting the layout verdict and the rejoin
    count here — not just that the columns are non-null — is what would catch
    a regression back to an extractor that defeats the normalizer.
    """
    paths, _ = pdf_family
    versions = pq.read_table(paths["bill_versions"]).to_pylist()
    for row in versions:
        assert row["cleanup_line_numbers"] == "true", "PDF_GPO_PAGES is gutter-numbered; the layout must be detected"
        assert row["cleanup_gpo_footers"] is not None
        assert row["cleanup_spacing_normalized"] is not None
        assert row["cleanup_hyphen_rejoins"] == "2", "one gutter-corroborated hyphen wrap per page, two pages"
        pages = json.loads(row["cleanup_json"])
        assert [page["page"] for page in pages] == [1, 2], "one entry per PDF page, one-based"
        # The two fields 0.21.1 added to GpoPageCleanup, serialized upstream.
        assert all("running_footer_lines" in page and "content_lines" in page for page in pages)


def test_a_pdf_only_pair_is_refused_by_name_not_silently_skipped(pdf_family):
    """No XML means no section tree, so the pair cannot be diffed — and says so."""
    paths, messages = pdf_family
    assert read_output(paths["bill_sections"]).to_pylist() == [], "a PDF printing has no section tree"
    assert pq.read_table(paths["section_diffs"]).to_pylist() == [], "so the consecutive pair yields no diff"
    refusals = [line for line in messages if "refusals by table" in line]
    assert refusals, "the refusal must be reported, not left as an empty table"
    assert "section_diffs" in refusals[0]


# --------------------------------------------------------------------------- #
# The pre-BILLSTATUS backfill (gap A11): the 82nd-107th Congresses from the
# API ``bill`` route, hermetically — a stubbed walk, no key, no network.
# --------------------------------------------------------------------------- #

#: A detail record shaped like the retained 92nd-Congress response the A11
#: receipt kept (``detail-bill-92-hr-2185.json``): laws and the latest action
#: inline, every other BILLSTATUS-rich field a sub-route count with no items,
#: and no ``sponsors`` or ``cosponsors`` at all.
_DETAIL_92_HR_2185 = {
    "actions": {"count": 7, "url": "https://api.congress.gov/v3/bill/92/hr/2185/actions?format=json"},
    "committees": {"count": 2, "url": "https://api.congress.gov/v3/bill/92/hr/2185/committees?format=json"},
    "congress": 92,
    "introducedDate": "1971-01-25",
    "latestAction": {"actionDate": "1972-09-29", "text": "Became Public Law No. 92-441"},
    "laws": [{"number": "92-441", "type": "Public Law"}],
    "legislationUrl": "https://www.congress.gov/bill/92th-congress/house-bill/2185",
    "number": "2185",
    "originChamber": "House",
    "originChamberCode": "H",
    "textVersions": {"count": 1, "url": "https://api.congress.gov/v3/bill/92/hr/2185/text?format=json"},
    "title": "An Act to declare that certain federally owned land is held by the United States in trust",
    "titles": {"count": 3, "url": "https://api.congress.gov/v3/bill/92/hr/2185/titles?format=json"},
    "type": "HR",
    "updateDate": "2026-09-08T18:09:59Z",
    "updateDateIncludingText": "2026-09-08T18:09:59Z",
}

#: The richer shape the receipt's ``detail-bill-107-hr-3162.json`` has: one
#: sponsor in ``sponsors`` and a separate ``cosponsors`` sub-route declaring 1.
_DETAIL_107_HR_3162 = {
    **_DETAIL_92_HR_2185,
    "congress": 107,
    "number": "3162",
    "title": "USA PATRIOT Act",
    "sponsors": [{"bioguideId": "S000244", "fullName": "Rep. Sensenbrenner, F. James, Jr."}],
    "cosponsors": {"count": 1, "url": "https://api.congress.gov/v3/bill/107/hr/3162/cosponsors?format=json"},
    "policyArea": {"name": "Crime and Law Enforcement"},
}


class _Page:
    """One list page: its records, the route's declared total, a capture."""

    def __init__(self, records, declared_count):
        self.records = tuple(records)
        self.declared_count = declared_count
        self.capture = _capture("https://api.congress.gov/v3/bill/92/hr?format=json", b"{}")


class StubListSource:
    """Pages and details from fixtures, recording everything the walk asked for.

    A unit with no pages given answers one empty page declaring 0 — what the
    route does for a bill type a Congress has none of. ``detail_error`` is a
    callable consulted before every detail: the exception it returns is
    raised for that bill, so a test can refuse one bill and let the rest
    through.
    """

    def __init__(self, pages_by_unit, details_by_key, *, detail_error=None):
        self._pages = pages_by_unit
        self._details = details_by_key
        self._detail_error = detail_error
        self.paged: list[tuple[int, str]] = []
        self.requested: list[BillIdentity] = []

    def __enter__(self) -> "StubListSource":
        return self

    def __exit__(self, *_error: object) -> None:
        return None

    def pages(self, congress: int, bill_type: str):
        self.paged.append((congress, bill_type))
        return iter(self._pages.get((congress, bill_type), [_Page([], 0)]))

    def detail(self, identity: BillIdentity):
        self.requested.append(identity)
        if self._detail_error is not None:
            error = self._detail_error(identity)
            if error is not None:
                raise error
        return self._details[(identity.congress, identity.bill_type, identity.number)], OBSERVED_AT


def _stub_source(records: list[dict], *, detail_error=None, congress: int = 92) -> StubListSource:
    """One page per bill type declaring that type's records, one detail per record."""
    by_type: dict[str, list[dict]] = {}
    details = {}
    for record in records:
        bill_type = str(record["type"]).lower()
        by_type.setdefault(bill_type, []).append(record)
        details[(congress, bill_type, int(str(record["number"])))] = record
    return StubListSource(
        {(congress, bill_type): [_Page(rows, len(rows))] for bill_type, rows in by_type.items()},
        details,
        detail_error=detail_error,
    )


def _two_bills() -> list[dict]:
    second = {**_DETAIL_92_HR_2185, "number": "2190", "title": "A second act"}
    return [dict(_DETAIL_92_HR_2185), second]


def _numbers(identities) -> list[int]:
    return [identity.number for identity in identities]


def _walk_row(tmp_path: Path, bill_type: str = "hr") -> dict:
    rows = pq.read_table(tmp_path / f"{BACKFILL_WALKS_TABLE}.parquet").to_pylist()
    return next(row for row in rows if row["bill_type"] == bill_type)


def _unsettle(tmp_path: Path) -> None:
    """Rewrite the published walks table so its one unit reads as never having reached its terminal page."""
    import pyarrow as pa

    path = tmp_path / f"{BACKFILL_WALKS_TABLE}.parquet"
    rows = [{**row, "list_completed": "false"} for row in pq.read_table(path).to_pylist()]
    pq.write_table(
        pa.Table.from_pylist(rows, schema=pa.schema([(c, pa.string()) for c in BACKFILL_WALK_COLUMNS])), path
    )


def _state(tmp_path: Path) -> list[dict]:
    return sorted(pq.read_table(tmp_path / f"{BACKFILLS_TABLE}.parquet").to_pylist(), key=lambda r: int(r["number"]))


@pytest.fixture
def scoped_92(monkeypatch):
    monkeypatch.setenv("BILL_FAMILY_CONGRESSES", "92")
    monkeypatch.setenv("BILL_FAMILY_BILL_TYPES", "hr")


def test_a_backfilled_bill_publishes_what_the_detail_record_states(tmp_path, scoped_92):
    paths = build_bill_family(tmp_path, list_source=_stub_source([dict(_DETAIL_92_HR_2185)]), download_prior=_no_prior)
    assert {path.stem for path in paths} >= {BACKFILLS_TABLE, BACKFILL_WALKS_TABLE}
    row = pq.read_table(tmp_path / "congress_bills.parquet").to_pylist()[0]
    assert row["bill_id"] == "92-hr-2185"
    assert row["title"] == _DETAIL_92_HR_2185["title"]
    assert row["latest_action_text"] == "Became Public Law No. 92-441"
    assert row["public_law_number"] == "92-441"
    assert row["law_type"] == "Public Law"
    assert row["update_date_including_text"] == "2026-09-08T18:09:59Z"
    assert row["url"] == _DETAIL_92_HR_2185["legislationUrl"]
    # No actions are in the record, so nothing about the bill's stage or its
    # signing action was examined: neither is stated, not even as a default.
    # The sample row in the A11 receipt became public law; "introduced" would
    # have been a false statement, and so would a signing rule that claims to
    # have looked for a became-law action.
    assert row["stage"] is None and row["stage_rule"] is None
    assert row["signed_date"] is None and row["signed_date_rule"] is None
    # A count the record states only as a sub-route count is NULL, not zero —
    # the route declared seven actions, and a published zero would deny that.
    for column in BACKFILL_UNSUBSTANTIATED:
        assert row[column] is None, column
    assert row["cosponsor_count"] is None  # the record states no cosponsors sub-route
    assert _state(tmp_path) == [
        {
            "congress": "92",
            "bill_type": "hr",
            "number": "2185",
            "list_update_date_including_text": "2026-09-08T18:09:59Z",
            "refusal": None,
            "observed_at": OBSERVED_AT,
        }
    ]
    assert _walk_row(tmp_path) == {
        "congress": "92",
        "bill_type": "hr",
        "declared_count": "1",
        "records_walked": "1",
        "pages_walked": "1",
        "list_completed": "true",
        "unwalkable_count": "0",
        "repeated_count": "0",
        "backfilled_count": "1",
        "observed_at": OBSERVED_AT,
    }


def test_cosponsor_count_is_the_sub_routes_own_count_never_the_sponsor_arithmetic(tmp_path, monkeypatch):
    """The receipt's 107/hr/3162: one sponsor, ``cosponsors.count`` 1 — the shaper's ``len(sponsors) - 1`` says 0."""
    monkeypatch.setenv("BILL_FAMILY_CONGRESSES", "107")
    monkeypatch.setenv("BILL_FAMILY_BILL_TYPES", "hr")
    build_bill_family(
        tmp_path, list_source=_stub_source([dict(_DETAIL_107_HR_3162)], congress=107), download_prior=_no_prior
    )
    row = pq.read_table(tmp_path / "congress_bills.parquet").to_pylist()[0]
    assert row["sponsor_bioguide_id"] == "S000244"
    assert row["cosponsor_count"] == "1"
    assert row["policy_area"] == "Crime and Law Enforcement"


def test_the_cap_charges_pages_and_details_and_the_next_run_fills_the_rest(tmp_path, scoped_92):
    first = _stub_source(_two_bills())
    # One page and one detail fit; the second detail does not.
    build_bill_family(tmp_path, list_source=first, max_version_fetches=2, download_prior=_no_prior)
    assert _numbers(first.requested) == [2185]
    walk = _walk_row(tmp_path)
    assert walk["records_walked"] == "2" and walk["backfilled_count"] == "1" and walk["list_completed"] == "false"

    # Not settled, so the unit is walked again (its page charged again) and
    # only the bill without a matching state row is requested.
    second = _stub_source(_two_bills())
    build_bill_family(tmp_path, list_source=second, **_priors(tmp_path))
    assert second.paged == [(92, "hr")]
    assert _numbers(second.requested) == [2190]
    bills = pq.read_table(tmp_path / "congress_bills.parquet").to_pylist()
    assert sorted(row["bill_id"] for row in bills) == ["92-hr-2185", "92-hr-2190"]
    walk = _walk_row(tmp_path)
    assert walk["backfilled_count"] == "2" and walk["list_completed"] == "true"


def test_a_capped_run_records_declared_versus_walked(tmp_path, scoped_92):
    """A cap that stops the walk after its first page must not let it read as an empty unit."""
    build_bill_family(tmp_path, list_source=_stub_source(_two_bills()), max_version_fetches=1, download_prior=_no_prior)
    assert _state(tmp_path) == []
    walk = _walk_row(tmp_path)
    assert walk["declared_count"] == "2"
    assert walk["records_walked"] == "1"  # the cap stopped the walk on the first record needing a detail
    assert walk["list_completed"] == "false"
    assert walk["backfilled_count"] == "0"


def test_a_credential_refusal_aborts_the_run(tmp_path, scoped_92):
    with pytest.raises(CredentialRefusedError):
        build_bill_family(
            tmp_path,
            list_source=_stub_source(
                [dict(_DETAIL_92_HR_2185)], detail_error=lambda _identity: CredentialRefusedError("401")
            ),
            download_prior=_no_prior,
        )


def _respond_92_hr(records: list[dict], *, fail: set[int]):
    """A Congress.gov stand-in: the hr list page for the 92nd, and each bill's detail unless it is in ``fail``."""

    def respond(request: httpx.Request) -> httpx.Response:
        assert request.headers["X-Api-Key"] == "test-key"
        assert "api_key" not in request.url.params
        path = request.url.path
        if path == "/v3/bill/92/hr":
            body = {"bills": records, "pagination": {"count": len(records)}}
        else:
            number = int(path.rsplit("/", 1)[1])
            if number in fail:
                raise httpx.ConnectError("connection reset")
            body = {"bill": next(record for record in records if int(record["number"]) == number)}
        return httpx.Response(
            200, stream=httpx.ByteStream(json.dumps(body).encode()), headers={"content-type": "application/json"}
        )

    return respond


@pytest.fixture
def one_attempt(monkeypatch):
    """spicy-docs' reader retries a transport failure up to the budget's ``max_requests``, with jitter
    that climbs to a minute; one attempt and no pacing is what a hermetic test can afford."""
    from spicy_regs.sources import congress_bills

    monkeypatch.setattr(congress_bills, "_MAX_REQUESTS_PER_PAGE", 1)
    monkeypatch.setattr(congress_bills, "_MIN_REQUEST_INTERVAL_SECONDS", 0.0)


def test_a_transport_failure_is_not_a_record(tmp_path, scoped_92, one_attempt):
    """Through the real seam: a connection that fails after the reader's retries fills nothing.

    spicy-docs raises its own ``ConnectionError`` subclass then — not an
    ``httpx`` error — and it must be that one bill's gap, recorded as refused
    and retried next run, never the whole run's failure.
    """
    from spicy_regs.transforms.build_bill_family import CongressListBackfill

    transport = httpx.MockTransport(_respond_92_hr(_two_bills(), fail={2185}))
    build_bill_family(tmp_path, list_source=CongressListBackfill("test-key", transport), download_prior=_no_prior)
    bills = pq.read_table(tmp_path / "congress_bills.parquet").to_pylist()
    assert [row["bill_id"] for row in bills] == ["92-hr-2190"]
    state = _state(tmp_path)
    assert [(row["number"], row["refusal"]) for row in state] == [("2185", "_RetryableTransportError"), ("2190", None)]
    assert _walk_row(tmp_path)["list_completed"] == "true"


def test_a_refused_bill_is_retried_first_and_a_settled_unit_is_not_walked_again(tmp_path, scoped_92, one_attempt):
    from spicy_regs.transforms.build_bill_family import CongressListBackfill

    transport = httpx.MockTransport(_respond_92_hr(_two_bills(), fail={2185}))
    build_bill_family(tmp_path, list_source=CongressListBackfill("test-key", transport), download_prior=_no_prior)

    # Every record is accounted for (one filled, one refused), so the next run
    # makes no list request at all: the refusal is retried directly.
    second = _stub_source(_two_bills())
    build_bill_family(tmp_path, list_source=second, **_priors(tmp_path))
    assert second.paged == []
    assert _numbers(second.requested) == [2185]
    assert [(row["number"], row["refusal"]) for row in _state(tmp_path)] == [("2185", None), ("2190", None)]
    bills = pq.read_table(tmp_path / "congress_bills.parquet").to_pylist()
    assert sorted(row["bill_id"] for row in bills) == ["92-hr-2185", "92-hr-2190"]


def test_a_permanent_gap_costs_one_request_a_run_not_a_walk(tmp_path, scoped_92):
    always = lambda identity: ConnectionError("still down") if identity.number == 2185 else None  # noqa: E731
    build_bill_family(tmp_path, list_source=_stub_source(_two_bills(), detail_error=always), download_prior=_no_prior)
    third = _stub_source(_two_bills(), detail_error=always)
    build_bill_family(tmp_path, list_source=third, **_priors(tmp_path))
    assert third.paged == [] and _numbers(third.requested) == [2185]
    assert [(row["number"], row["refusal"]) for row in _state(tmp_path)] == [
        ("2185", "ConnectionError"),
        ("2190", None),
    ]


def test_a_moved_stamp_is_refetched_once_and_counted_once(tmp_path, scoped_92):
    build_bill_family(tmp_path, list_source=_stub_source([dict(_DETAIL_92_HR_2185)]), download_prior=_no_prior)
    moved = {**_DETAIL_92_HR_2185, "updateDateIncludingText": "2026-09-10T00:00:00Z", "title": "Retitled"}
    # The unit was settled, but a stamp only moves when the publisher edits
    # the bill; naming the Congress again with a widened scope walks it.
    second = _stub_source([moved])
    build_bill_family(tmp_path, list_source=second, **_priors(tmp_path))
    assert _numbers(second.requested) == []  # settled: the moved stamp is not seen without a walk
    # Force the walk by leaving the unit unsettled: a prior walk row that never completed.
    _unsettle(tmp_path)
    third = _stub_source([moved])
    build_bill_family(tmp_path, list_source=third, **_priors(tmp_path))
    assert _numbers(third.requested) == [2185]
    assert [row["list_update_date_including_text"] for row in _state(tmp_path)] == ["2026-09-10T00:00:00Z"]
    assert _walk_row(tmp_path)["backfilled_count"] == "1"
    bills = pq.read_table(tmp_path / "congress_bills.parquet").to_pylist()
    assert [(row["bill_id"], row["title"]) for row in bills] == [("92-hr-2185", "Retitled")]


def test_an_unwalkable_record_is_counted_and_settles_the_unit(tmp_path, scoped_92):
    stray = {**_DETAIL_92_HR_2185, "type": "S", "number": "9"}  # a Senate bill on the hr walk
    source = StubListSource(
        {(92, "hr"): [_Page([dict(_DETAIL_92_HR_2185), stray], 2)]}, {(92, "hr", 2185): _DETAIL_92_HR_2185}
    )
    build_bill_family(tmp_path, list_source=source, download_prior=_no_prior)
    walk = _walk_row(tmp_path)
    assert walk["unwalkable_count"] == "1" and walk["backfilled_count"] == "1" and walk["declared_count"] == "2"
    second = _stub_source([dict(_DETAIL_92_HR_2185)])
    build_bill_family(tmp_path, list_source=second, **_priors(tmp_path))
    assert second.paged == [] and second.requested == []


def test_a_repeated_list_entry_is_requested_once_and_counted_so_the_unit_settles(tmp_path, scoped_92):
    """The route repeats a bill across a page boundary when its stamp ties (the 92nd's hr 4634, live)."""
    record = dict(_DETAIL_92_HR_2185)
    source = StubListSource({(92, "hr"): [_Page([record], 2), _Page([record], 2)]}, {(92, "hr", 2185): record})
    build_bill_family(tmp_path, list_source=source, download_prior=_no_prior)
    assert _numbers(source.requested) == [2185]
    walk = _walk_row(tmp_path)
    assert (walk["declared_count"], walk["records_walked"], walk["repeated_count"], walk["backfilled_count"]) == (
        "2",
        "2",
        "1",
        "1",
    )
    assert len(_state(tmp_path)) == 1
    second = _stub_source([record])
    build_bill_family(tmp_path, list_source=second, **_priors(tmp_path))
    assert second.paged == [] and second.requested == []


def test_a_backfilled_bill_another_reader_filled_is_read_again_within_the_cap(tmp_path, scoped_92, monkeypatch):
    """Pre-108th bills get the reader check too: a release re-reads each once, the cap spreading it over runs."""
    import spicy_regs.transforms.build_bill_family as build

    build_bill_family(tmp_path, list_source=_stub_source(_two_bills()), download_prior=_no_prior)
    readers = build._held_readers(tmp_path / f"{build.ARCHIVES_TABLE}.parquet")
    assert readers == {"92-hr-2185": build.status_reader(), "92-hr-2190": build.status_reader()}
    monkeypatch.setattr(build, "status_reader", lambda: "status-v1;code=another")
    second = _stub_source(_two_bills())
    build_bill_family(tmp_path, list_source=second, max_version_fetches=1, **_priors(tmp_path))
    assert second.paged == [] and _numbers(second.requested) == [2185], "one re-read, the cap's worth"
    third = _stub_source(_two_bills())
    build_bill_family(tmp_path, list_source=third, **_priors(tmp_path))
    assert _numbers(third.requested) == [2190], "the next run resumes where the cap stopped"
    fourth = _stub_source(_two_bills())
    build_bill_family(tmp_path, list_source=fourth, **_priors(tmp_path))
    assert fourth.requested == [], "each bill is read once under the new reader"


def test_a_detail_refused_after_it_was_shaped_is_not_asked_for_every_run(tmp_path, scoped_92, monkeypatch):
    """A record the route answered and the reader refused refuses again under the same reader and list stamp."""
    import spicy_regs.transforms.build_bill_family as build

    untitled = [{**_DETAIL_92_HR_2185, "title": None}, _two_bills()[1]]
    build_bill_family(tmp_path, list_source=_stub_source(untitled), download_prior=_no_prior)
    assert [(row["number"], row["refusal"]) for row in _state(tmp_path)] == [("2185", "ValueError"), ("2190", None)]
    second = _stub_source(untitled)
    build_bill_family(tmp_path, list_source=second, **_priors(tmp_path))
    assert second.requested == [], "the same record under the same reader is not asked for again"
    monkeypatch.setattr(build, "status_reader", lambda: "status-v1;code=another")
    third = _stub_source(untitled)
    build_bill_family(tmp_path, list_source=third, max_version_fetches=1, **_priors(tmp_path))
    assert _numbers(third.requested) == [2185], "another reader asks for it again"


def test_a_refusal_retried_at_the_start_is_not_asked_for_again_by_the_walk(tmp_path, scoped_92):
    """One attempt per bill per run: an unsettled unit's walk reaches a bill the retry pass already tried."""
    always = lambda identity: ConnectionError("still down") if identity.number == 2185 else None  # noqa: E731
    # A cap of 2 (one page, one detail) leaves the unit unsettled with 2185 refused.
    build_bill_family(
        tmp_path,
        list_source=_stub_source(_two_bills(), detail_error=always),
        max_version_fetches=2,
        download_prior=_no_prior,
    )
    second = _stub_source(_two_bills(), detail_error=always)
    build_bill_family(tmp_path, list_source=second, **_priors(tmp_path))
    assert second.paged == [(92, "hr")]
    assert _numbers(second.requested) == [2185, 2190]  # the retry first, then the walk fills the rest, 2185 once


def test_the_walk_is_narrowed_by_the_scoped_bill_types(tmp_path, monkeypatch):
    monkeypatch.setenv("BILL_FAMILY_CONGRESSES", "92")
    monkeypatch.setenv("BILL_FAMILY_BILL_TYPES", "s,hjres")
    source = _stub_source([{**_DETAIL_92_HR_2185, "type": "S", "number": "493"}])
    build_bill_family(tmp_path, list_source=source, download_prior=_no_prior)
    assert source.paged == [(92, "s"), (92, "hjres")]
    rows = pq.read_table(tmp_path / f"{BACKFILL_WALKS_TABLE}.parquet").to_pylist()
    assert {(row["bill_type"], row["declared_count"]) for row in rows} == {("s", "1"), ("hjres", "0")}


def test_a_pre_floor_congress_never_reaches_the_bulk_acquirer(tmp_path, monkeypatch):
    """One scope input, two routes: the split is on the publisher's floor."""
    monkeypatch.setenv("BILL_FAMILY_CONGRESSES", "92,119")
    monkeypatch.setenv("BILL_FAMILY_BILL_TYPES", "hr")
    bulk = StubBulkAcquirer()
    build_bill_family(
        tmp_path,
        bulk_acquirer=bulk,
        list_source=_stub_source([dict(_DETAIL_92_HR_2185)]),
        download_prior=_no_prior,
    )
    # The bulk half is asked for the 119th only — never for a Congress below the floor.
    assert bulk.calls == [(119, "hr")]
    assert bulk.zip_downloads == [(119, "hr")]
    bills = pq.read_table(tmp_path / "congress_bills.parquet").to_pylist()
    assert {row["bill_id"] for row in bills} == {"92-hr-2185", "119-hr-6028"}  # both routes, one table


def test_a_congress_below_the_route_floor_is_refused(tmp_path, monkeypatch):
    """The route reaches the 82nd and nothing older; an empty walk would read as absence."""
    monkeypatch.setenv("BILL_FAMILY_CONGRESSES", "81")
    with pytest.raises(ValueError, match="82nd"):
        build_bill_family(tmp_path, list_source=StubListSource({}, {}), download_prior=_no_prior)


def test_a_printing_with_no_govinfo_suffix_is_a_row_not_a_dead_run():
    """`Private Law` resolves as a slug and has no GovInfo package; that is one printing's problem.

    Measured on the first cold-start walk of the 119th
    (`~/Work/corpora/supply-2026-09-02/receipts/d1-measured-run-2026-09-19/`,
    attempt 1): `bill_version_package_id` raised `VersionCodeError` for
    `private-law` from outside any refusal boundary, and all seventeen outputs
    were lost to it after 532 seconds and 1,802 requests. The wheel answers the
    same refusal in `version_code_is_reprint_ambiguous` and `_sorted_versions`
    for exactly this reason; this holds the third place to the same rule.

    Without the fix this raises instead of returning, so the assertion below is
    reached only when the refusal is caught.
    """
    from spicy_docs.sources.congress.bill_versions import VersionCodeError, govinfo_suffix, version_slug

    from spicy_regs.transforms.build_bill_family import _listed_captures

    # The premise the test rests on, re-derived rather than assumed: the slug
    # resolves and its GovInfo suffix does not.
    assert version_slug("Private Law") == "private-law"
    with pytest.raises(VersionCodeError):
        govinfo_suffix("private-law")

    from spicy_docs.sources.congress.bill_status import BillTextVersion

    class _Status:
        identity = IDENTITY
        text_versions = (BillTextVersion(type="Private Law", date=None, formats=(), package_id=None),)

    captures = _listed_captures(_Status())

    assert [c.version_code for c in captures] == ["private-law"]
    assert captures[0].package_id is None, "unaddressable, and the row says so rather than guessing"
    assert captures[0].body is None and captures[0].document is None


def test_an_unaddressable_printing_is_never_fetched_and_spends_no_budget():
    """A printing with no package id is not pending, and the fetch guard holds even if one were asked for.

    The printing offers a real format -- a Congress.gov link, which
    `bill_package_id_from_url` declines, and `private-law` has no GovInfo suffix
    to derive one from -- so `chosen` is not None and an acquirer is present:
    only the package-id guard stands between the run and `acquire(None)`.
    """
    from spicy_docs.sources.congress.bill_status import BillTextFormat, BillTextVersion
    from spicy_docs.sources.congress.bill_versions import DEFAULT_FORMAT_PREFERENCE, choose_format

    from spicy_regs.transforms.bill_family_bodies import BillWork, BodyPass, Printing, plan_work

    class _RecordingAcquirer:
        def __init__(self) -> None:
            self.requested: list[str | None] = []

        def acquire(self, package_id, *, max_bytes=None):
            self.requested.append(package_id)
            raise AssertionError(f"acquire must not be called for an unaddressable printing: {package_id!r}")

    formats = (
        BillTextFormat(
            url="https://www.congress.gov/119/bills/hr6028/BILLS-119hr6028.htm", type="HTML", package_id=None
        ),
    )
    version = BillTextVersion(type="Private Law", date="2026-09-01", formats=formats, package_id=None)
    assert choose_format(version.formats, prefer=DEFAULT_FORMAT_PREFERENCE) is not None

    row = _listed_row("private-law", "Private Law", "2026-09-01", None) | {
        "offered_formats_json": json.dumps([{"url": formats[0].url, "type": "HTML", "package_id": None}])
    }
    work, _, _ = plan_work([row], held=lambda bill: (), xml=lambda bill: (), complete_pairs=(), published_pairs={})
    assert work == [], "an unaddressable printing is not pending"

    acquirer = _RecordingAcquirer()
    budget = [10]
    forced = BillWork(
        "119-hr-6028", IDENTITY, [Printing("private-law", version, None, False, False, None, True)], {"private-law"}, []
    )
    outcome = BodyPass(
        bills_source=None,
        body_source=acquirer,
        remaining=budget,
        engine=engine_stamp(),
        classify=None,
        summarize_diff=None,
        refusals={},
    ).run([forced])
    assert acquirer.requested == [], "an unaddressable printing must not be handed to the acquirer"
    assert budget == [10], "and must not spend the run's per-run fetch budget"
    assert outcome.families == [], "nothing was read, so nothing is built"


# --------------------------------------------------------------------------- #
# Source evidence (retention is off in the scheduled rollup until evidence
# storage is content-addressed; these runs pass an explicit CaptureEvidence).
# --------------------------------------------------------------------------- #
def _journal(evidence) -> list[dict]:
    return [json.loads(line) for line in (evidence.artifact_dir / "journal.jsonl").read_text().splitlines()]


def _retained(evidence, event: dict) -> bytes:
    from spicy_regs.source_evidence import EvidenceMemberSource

    with EvidenceMemberSource(evidence.artifact_dir).open(event["blob_member"]) as stream:
        return stream.read()


def _no_secret(evidence, secret: str) -> bool:
    return all(secret.encode() not in path.read_bytes() for root in (evidence.directory, evidence.store.root)
               for path in root.rglob("*") if path.is_file())


@pytest.mark.parametrize("where", ["body", "listing"])
def test_a_retention_failure_is_never_one_printings_refusal(tmp_path, monkeypatch, where):
    """Both broad ``except`` blocks around acquisition re-raise a retention failure instead of logging a refusal."""
    from spicy_regs.source_evidence import SourceEvidenceError

    monkeypatch.setenv("BILL_FAMILY_CONGRESSES", "119")
    monkeypatch.setenv("BILL_FAMILY_BILL_TYPES", "hr")
    monkeypatch.setattr("spicy_regs.transforms.build_bill_family.resolve_gemini_key", lambda: None)

    class FailingBodies(StubBodyAcquirer):
        def acquire(self, package_id, *, max_bytes=None):
            raise SourceEvidenceError("Cannot retain source file bytes")

    class FailingListing(StubBulkAcquirer):
        def list_archives(self, congress, bill_type):
            raise SourceEvidenceError("Cannot retain source file bytes")

    with pytest.raises(SourceEvidenceError):
        build_bill_family(
            tmp_path,
            bulk_acquirer=FailingListing() if where == "listing" else StubBulkAcquirer(),
            body_acquirer=FailingBodies() if where == "body" else StubBodyAcquirer(),
            max_version_fetches=10,
            download_prior=_no_prior,
        )
    assert not list(tmp_path.glob("*.parquet"))


def test_backfill_details_and_their_refusals_are_retained_beside_the_list_pages(tmp_path, scoped_92, one_attempt):
    from spicy_regs.source_evidence import CaptureEvidence
    from spicy_regs.transforms.build_bill_family import CongressListBackfill

    evidence = CaptureEvidence(tmp_path / "audit", "bill-family", policy="full")
    transport = httpx.MockTransport(_respond_92_hr(_two_bills(), fail={2185}))
    build_bill_family(
        tmp_path, list_source=CongressListBackfill("test-key", transport, evidence=evidence), download_prior=_no_prior
    )
    journal = _journal(evidence)
    [detail] = [event for event in journal if event["event"] == "capture" and event["stage"] == "bill-detail"]
    assert detail["requested_url"].endswith("/bill/92/hr/2190?format=json")
    assert json.loads(_retained(evidence, detail))["bill"]["number"] == "2190"
    assert any(event.get("stage") == "congress-listing-response" for event in journal)
    [refusal] = [event for event in journal if event["event"] == "refusal"]
    assert refusal["stage"] == "bill-detail" and refusal["error_type"] == "_RetryableTransportError"
    assert _no_secret(evidence, "test-key")


def test_the_billstatus_zip_the_family_builds_from_is_retained_whole(tmp_path, monkeypatch):
    """The production bulk acquirer, observed by the evidence tee, keeps the exact zip before parsing it."""
    import io
    import zipfile

    from spicy_regs.source_evidence import CaptureEvidence

    monkeypatch.setenv("BILL_FAMILY_CONGRESSES", "119")
    monkeypatch.setenv("BILL_FAMILY_BILL_TYPES", "hr")
    monkeypatch.setenv("API_GOV", "fixture-key-0123456789")
    monkeypatch.setattr("spicy_regs.transforms.build_bill_family.resolve_gemini_key", lambda: None)
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr("BILLSTATUS-119hr6028.xml", (FIXTURES / "status-119hr6028.xml").read_bytes())
    raw = buffer.getvalue()

    def respond(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith(".zip"):
            return httpx.Response(200, stream=httpx.ByteStream(raw), headers={"content-type": "application/zip"})
        return httpx.Response(404, stream=httpx.ByteStream(b"{}"), headers={"content-type": "application/json"})

    evidence = CaptureEvidence(tmp_path / "audit", "bill-family", policy="full")
    original = evidence.transport
    monkeypatch.setattr(evidence, "transport", lambda *a, **kw: original(httpx.MockTransport(respond), **kw))
    build_bill_family(tmp_path, max_version_fetches=0, download_prior=_no_prior, evidence=evidence)
    bills = pq.read_table(tmp_path / "congress_bills.parquet").to_pylist()
    assert [row["bill_id"] for row in bills] == ["119-hr-6028"]
    journal = _journal(evidence)
    [zipped] = [event for event in journal if event["event"] == "capture" and event["requested_url"].endswith(".zip")]
    assert zipped["stage"] == "bill-status-bulk" and _retained(evidence, zipped) == raw
    assert any(event["event"] == "bill-family-selection" for event in journal)
    assert _no_secret(evidence, "fixture-key-0123456789")


def _with_cosponsor(bioguide_id: str = "A000001", stamp: str | None = None) -> bytes:
    """The fixture status listing one cosponsor, optionally under another publisher stamp."""
    raw = (FIXTURES / "status-119hr6028.xml").read_bytes()
    if stamp is not None:
        raw = re.sub(
            rb"<updateDateIncludingText>[^<]*</updateDateIncludingText>",
            f"<updateDateIncludingText>{stamp}</updateDateIncludingText>".encode(),
            raw,
            count=1,
        )
    item = f"<item><bioguideId>{bioguide_id}</bioguideId><sponsorshipDate>2025-01-03</sponsorshipDate></item>"
    return raw.replace(b"</bill>", f"<cosponsors>{item}</cosponsors></bill>".encode())


def test_cosponsor_refresh_clears_prior_occurrences(tmp_path, scoped):
    populated = _with_cosponsor()
    first = _run(tmp_path / "first", StubBulkAcquirer(status=populated))
    assert len(pq.read_table(first["bill_cosponsors"])) == 1
    empty = re.sub(rb"<cosponsors>.*?</cosponsors>", b"<cosponsors/>", populated, flags=re.S)
    # A rule change invalidates old checkpoints even with unchanged publisher dates.
    bills = pq.read_table(first["congress_bills"])
    bills = bills.drop(["cosponsors_outcome"])
    pq.write_table(bills, first["congress_bills"])
    second = _run(tmp_path / "second", StubBulkAcquirer(status=empty), _priors(tmp_path / "first"))
    assert pq.read_table(second["bill_cosponsors"]).num_rows == 0


def test_an_unchanged_stamp_on_a_qualified_prior_keeps_its_cosponsor_rows(tmp_path, scoped):
    """The occurrence reader wrote the prior row, so an unchanged stamp skips the bill and its rows stand."""
    first = _run(tmp_path / "first", StubBulkAcquirer(status=_with_cosponsor()))
    held = pq.read_table(first["bill_cosponsors"]).to_pylist()
    assert [row["bioguide_id"] for row in held] == ["A000001"]
    # The folder's zip moved and now lists another cosponsor under the same publisher stamp: the
    # zip is read, but the stamp skips the bill, so the listing change is not taken up.
    bulk = StubBulkAcquirer(entry=lambda c, t: zip_entry(c, t, size=31_658_670), status=_with_cosponsor("B000002"))
    second = _run(tmp_path / "second", bulk, _priors(tmp_path / "first"))
    assert bulk.zip_downloads == [(119, "hr")]
    assert pq.read_table(second["bill_cosponsors"]).to_pylist() == held


def test_a_refused_cosponsor_read_keeps_the_prior_rows(tmp_path, scoped, monkeypatch):
    """A re-read bill whose cosponsor rows the provider refused replaces nothing: its prior occurrences stand."""
    first = _run(tmp_path / "first", StubBulkAcquirer(status=_with_cosponsor()))
    held = pq.read_table(first["bill_cosponsors"]).to_pylist()
    assert [row["bioguide_id"] for row in held] == ["A000001"]

    def refuse(*_args, **_kwargs):
        raise TypeError("stub: cosponsor shaper refused")

    monkeypatch.setattr("spicy_docs.interpretation.bill_family.shape_bill_cosponsor", refuse)
    # A moved zip and a new stamp re-read the bill; its status row carries a list outcome, but every
    # cosponsor row is refused.
    status = _with_cosponsor("B000002", stamp="2026-09-20T00:00:00Z")
    bulk = StubBulkAcquirer(entry=lambda c, t: zip_entry(c, t, size=31_658_670), status=status)
    second = _run(tmp_path / "second", bulk, _priors(tmp_path / "first"))
    assert bulk.zip_downloads == [(119, "hr")]
    [bill] = pq.read_table(second["congress_bills"]).to_pylist()
    assert (bill["update_date_including_text"], bill["cosponsors_outcome"]) == ("2026-09-20T00:00:00Z", "populated")
    assert pq.read_table(second["bill_cosponsors"]).to_pylist() == held


# --------------------------------------------------------------------------- #
# Held-row reclassification & empty-string cleanup (ss-kj95)
# --------------------------------------------------------------------------- #


def test_held_bill_versions_reclassify_short_bills_and_clean_empty_dates_without_refetch(tmp_path):
    """Short full-text bills, newly covered slugs, and empty version_date clean deterministically with body_bytes=None."""
    from spicy_regs.transforms.build_bill_family import reclassify_held_bill_versions

    columns = TABLE_CONTRACTS["bill_versions"].columns
    rows = [
        # Short bill previously demoted to kind_uncertain (full_text_slug_thin); body_bytes absent (None)
        {
            "bill_id": "119-hr-10",
            "version_code": "introduced-in-house",
            "source": "govinfo",
            "label": "Introduced in House",
            "version_date": "",
            "package_id": "BILLS-119hr10ih",
            "section_count": "3",
            "kind": "kind_uncertain",
            "kind_rule": "full_text_slug_thin",
            "kind_label": "Full bill text (short — verify)",
            "kind_warning": "unusually short — may be incomplete",
            "kind_section_count": "3",
            "kind_body_bytes": None,
        },
        # Truly empty parsed body stays kind_uncertain with full_text_slug_empty_body
        {
            "bill_id": "119-hr-11",
            "version_code": "introduced-in-house",
            "source": "govinfo",
            "label": "Introduced in House",
            "version_date": "2025-01-03T05:00:00Z",
            "package_id": "BILLS-119hr11ih",
            "section_count": "0",
            "kind": "kind_uncertain",
            "kind_rule": "full_text_slug_thin",
            "kind_label": "Full bill text (short — verify)",
            "kind_warning": "unusually short — may be incomplete",
            "kind_section_count": "0",
            "kind_body_bytes": None,
        },
        # Previously unknown slugs now covered exhaustively
        *[
            {
                "bill_id": f"119-s-{idx}",
                "version_code": code,
                "source": "govinfo",
                "label": label,
                "version_date": "2025-02-01T05:00:00Z",
                "package_id": pkg,
                "section_count": "2",
                "kind": "unknown",
                "kind_rule": "unknown",
                "kind_label": "Unknown format",
                "kind_warning": None,
                "kind_section_count": "2",
                "kind_body_bytes": None,
            }
            for idx, (code, label, pkg) in enumerate(
                (
                    ("private-law", "Private Law", None),
                    ("rfs", "Referred in Senate", "BILLS-119s2rfs"),
                    ("ats", "Agreed to Senate", "BILLS-119s3ats"),
                    ("reported-in-senate", "Reported to Senate", "BILLS-119s4rs"),
                ),
                start=1,
            )
        ],
    ]
    path = tmp_path / "bill_versions.parquet"
    filled = [{c: None for c in columns} | row for row in rows]
    pq.write_table(pa.Table.from_pylist(filled, schema=pa.schema([(c, pa.string()) for c in columns])), path)

    counts = reclassify_held_bill_versions(path)
    assert counts == {"rows": 6, "kind_moved": 5, "version_date_cleaned": 1, "rows_moved": 6}
    after = {row["bill_id"]: row for row in pq.read_table(path).to_pylist()}
    assert (after["119-hr-10"]["kind"], after["119-hr-10"]["kind_rule"], after["119-hr-10"]["kind_warning"]) == (
        "full_text",
        "full_text_slug",
        None,
    )
    assert after["119-hr-10"]["kind_label"] == "Full bill text"
    assert after["119-hr-10"]["version_date"] is None
    assert (after["119-hr-11"]["kind"], after["119-hr-11"]["kind_rule"]) == (
        "kind_uncertain",
        "full_text_slug_empty_body",
    )
    assert after["119-hr-11"]["version_date"] == "2025-01-03T05:00:00Z"
    for bill_id in ("119-s-1", "119-s-2", "119-s-3", "119-s-4"):
        assert (after[bill_id]["kind"], after[bill_id]["kind_rule"], after[bill_id]["kind_warning"]) == (
            "full_text",
            "full_text_slug",
            None,
        )

    mtime = path.stat().st_mtime_ns
    again = reclassify_held_bill_versions(path)
    assert again == {"rows": 6, "kind_moved": 0, "version_date_cleaned": 0, "rows_moved": 0}
    assert path.stat().st_mtime_ns == mtime, "second pass changes nothing and does not rewrite the file"


def test_held_bill_versions_reclassify_works_on_native_schema_without_kind_body_bytes(tmp_path):
    """Native subject bill_versions lacks kind_rule and kind_body_bytes; reclassification stays deterministic."""
    from spicy_regs.legislative_documents import map_subject, subject_schema
    from spicy_regs.transforms.build_bill_family import reclassify_held_bill_versions

    columns = TABLE_CONTRACTS["bill_versions"].columns
    raw_rows = [
        dict.fromkeys(columns)
        | {
            "bill_id": "119-hr-50",
            "version_code": "introduced-in-house",
            "source": "govinfo",
            "label": "Introduced in House",
            "version_date": "",
            "package_id": "BILLS-119hr50ih",
            "section_count": "4",
            "kind": "kind_uncertain",
            "kind_label": "Full bill text (short — verify)",
            "kind_warning": "unusually short — may be incomplete",
        },
        dict.fromkeys(columns)
        | {
            "bill_id": "119-s-51",
            "version_code": "rfs",
            "source": "govinfo",
            "label": "Referred in Senate",
            "version_date": "2025-03-01T05:00:00Z",
            "package_id": "BILLS-119s51rfs",
            "section_count": "2",
            "kind": "unknown",
            "kind_label": "Unknown format",
            "kind_warning": None,
        },
    ]
    native_schema = subject_schema("bill_versions")
    assert "kind_body_bytes" not in native_schema.names and "kind_rule" not in native_schema.names
    path = tmp_path / "bill_versions.native.parquet"
    pq.write_table(
        pa.Table.from_pylist([map_subject("bill_versions", r) for r in raw_rows], schema=native_schema),
        path,
    )
    counts = reclassify_held_bill_versions(path)
    assert counts == {"rows": 2, "kind_moved": 2, "version_date_cleaned": 1, "rows_moved": 2}
    repaired = pq.read_table(path)
    assert repaired.schema.equals(native_schema), "native Arrow column types stay intact"
    rows = {r["bill_id"]: r for r in repaired.to_pylist()}
    assert rows["119-hr-50"]["kind"] == "full_text" and rows["119-hr-50"]["version_date"] is None
    assert rows["119-s-51"]["kind"] == "full_text" and rows["119-s-51"]["section_count"] == 2


def test_held_section_diffs_and_cosponsors_clean_empty_strings_preserving_provenance(tmp_path):
    """Empty date and district strings normalize to None while raw status and XML provenance stay verbatim."""
    from spicy_regs.transforms.build_bill_family import HELD_EMPTY_STRING_COLUMNS, clean_held_empty_strings

    diff_cols = TABLE_CONTRACTS["section_diffs"].columns
    diff_path = tmp_path / "section_diffs.parquet"
    diff_rows = [
        dict.fromkeys(diff_cols)
        | {
            "bill_id": "119-hr-1",
            "from_version_code": "ih",
            "from_source": "govinfo",
            "to_version_code": "enr",
            "to_source": "govinfo",
            "from_version_date": "",
            "to_version_date": "",
        },
        dict.fromkeys(diff_cols)
        | {
            "bill_id": "119-hr-2",
            "from_version_code": "ih",
            "from_source": "govinfo",
            "to_version_code": "eh",
            "to_source": "govinfo",
            "from_version_date": "2025-01-03T05:00:00Z",
            "to_version_date": "2025-02-01T05:00:00Z",
        },
    ]
    pq.write_table(pa.Table.from_pylist(diff_rows, schema=pa.schema([(c, pa.string()) for c in diff_cols])), diff_path)
    diff_counts = clean_held_empty_strings(diff_path, HELD_EMPTY_STRING_COLUMNS["section_diffs"])
    assert diff_counts == {"rows": 2, "from_version_date_cleaned": 1, "to_version_date_cleaned": 1, "rows_moved": 1}
    repaired_diffs = {r["bill_id"]: r for r in pq.read_table(diff_path).to_pylist()}
    assert repaired_diffs["119-hr-1"]["from_version_date"] is None
    assert repaired_diffs["119-hr-1"]["to_version_date"] is None
    assert repaired_diffs["119-hr-2"]["to_version_date"] == "2025-02-01T05:00:00Z"
    assert clean_held_empty_strings(diff_path, HELD_EMPTY_STRING_COLUMNS["section_diffs"])["rows_moved"] == 0

    cosp_cols = TABLE_CONTRACTS["bill_cosponsors"].columns
    cosp_path = tmp_path / "bill_cosponsors.parquet"
    xml = "<item><bioguideId>A000001</bioguideId><sponsorshipWithdrawnDate/><district/></item>"
    cosp_rows = [
        dict.fromkeys(cosp_cols)
        | {
            "bill_id": "119-hr-1",
            "input_sha256": "sha256:" + "a" * 64,
            "cosponsor_index": "0",
            "bioguide_id": "A000001",
            "sponsorship_date": "2025-01-03",
            "sponsorship_date_status": "valid",
            "sponsorship_withdrawn_date": "",
            "sponsorship_withdrawn_date_status": "empty",
            "district": "",
            "source_xml": xml,
        },
        dict.fromkeys(cosp_cols)
        | {
            "bill_id": "119-hr-1",
            "input_sha256": "sha256:" + "a" * 64,
            "cosponsor_index": "1",
            "bioguide_id": "B000002",
            "sponsorship_date": "2025-01-03",
            "sponsorship_date_status": "valid",
            "sponsorship_withdrawn_date": "2025-02-01",
            "sponsorship_withdrawn_date_status": "valid",
            "district": "12",
            "source_xml": "<item><bioguideId>B000002</bioguideId></item>",
        },
    ]
    pq.write_table(pa.Table.from_pylist(cosp_rows, schema=pa.schema([(c, pa.string()) for c in cosp_cols])), cosp_path)
    cosp_counts = clean_held_empty_strings(cosp_path, HELD_EMPTY_STRING_COLUMNS["bill_cosponsors"])
    assert cosp_counts == {
        "rows": 2,
        "sponsorship_date_cleaned": 0,
        "sponsorship_withdrawn_date_cleaned": 1,
        "district_cleaned": 1,
        "rows_moved": 1,
    }
    repaired_cosp = {r["bioguide_id"]: r for r in pq.read_table(cosp_path).to_pylist()}
    assert repaired_cosp["A000001"]["sponsorship_withdrawn_date"] is None
    assert repaired_cosp["A000001"]["district"] is None
    assert repaired_cosp["A000001"]["sponsorship_withdrawn_date_status"] == "empty"
    assert repaired_cosp["A000001"]["source_xml"] == xml
    assert repaired_cosp["B000002"]["sponsorship_withdrawn_date"] == "2025-02-01"
    assert repaired_cosp["B000002"]["district"] == "12"


def test_build_bill_family_cleans_held_rows_without_refetching_bodies(tmp_path, scoped):
    """Out-of-scope held rows from an earlier Congress reclassify and clean empty strings during a 119th run."""
    prior = tmp_path / "prior"
    prior.mkdir()
    _seed_prior(
        prior,
        "bill_versions",
        [
            {
                "bill_id": "118-hr-99",
                "version_code": "introduced-in-house",
                "source": "govinfo",
                "label": "Introduced in House",
                "version_date": "",
                "package_id": "BILLS-118hr99ih",
                "section_count": "2",
                "kind": "kind_uncertain",
                "kind_rule": "full_text_slug_thin",
                "kind_label": "Full bill text (short — verify)",
                "kind_warning": "unusually short — may be incomplete",
            },
            {
                "bill_id": "118-s-42",
                "version_code": "private-law",
                "source": "congress",
                "label": "Private Law",
                "version_date": "",
                "kind": "unknown",
                "kind_rule": "unknown",
                "kind_label": "Unknown format",
            },
        ],
    )
    _seed_prior(
        prior,
        "section_diffs",
        [
            {
                "bill_id": "118-hr-99",
                "from_version_code": "introduced-in-house",
                "from_source": "govinfo",
                "to_version_code": "enrolled-bill",
                "to_source": "govinfo",
                "from_version_date": "",
                "to_version_date": "",
                "item_count": "0",
            }
        ],
    )
    _seed_prior(
        prior,
        "bill_cosponsors",
        [
            {
                "bill_id": "118-hr-99",
                "input_sha256": "sha256:" + "b" * 64,
                "cosponsor_index": "0",
                "bioguide_id": "C000003",
                "sponsorship_date": "2023-01-05",
                "sponsorship_date_status": "valid",
                "sponsorship_withdrawn_date": "",
                "sponsorship_withdrawn_date_status": "empty",
                "district": "",
                "source_xml": "<item><sponsorshipWithdrawnDate/><district/></item>",
            }
        ],
    )
    # Seeded prior files live at _<table>_prior.parquet; expose them under <table>.parquet for _priors().
    for name in ("bill_versions", "section_diffs", "bill_cosponsors"):
        prior_scratch_path(prior, name).replace(prior / f"{name}.parquet")

    body = StubBodyAcquirer()
    run_dir = tmp_path / "run"
    run_dir.mkdir()
    out = {
        path.stem: path
        for path in build_bill_family(
            run_dir,
            bulk_acquirer=StubBulkAcquirer(),
            body_acquirer=body,
            max_version_fetches=0,
            **_priors(prior),
        )
    }
    assert body.requested == [], "no bodies may be fetched when cleaning held rows"
    versions = {(row["bill_id"], row["version_code"]): row for row in pq.read_table(out["bill_versions"]).to_pylist()}
    assert versions[("118-hr-99", "introduced-in-house")]["kind"] == "full_text"
    assert versions[("118-hr-99", "introduced-in-house")]["version_date"] is None
    assert versions[("118-s-42", "private-law")]["kind"] == "full_text"
    assert versions[("118-s-42", "private-law")]["version_date"] is None
    [diff] = pq.read_table(out["section_diffs"]).to_pylist()
    assert diff["from_version_date"] is None and diff["to_version_date"] is None
    [cosponsor] = pq.read_table(out["bill_cosponsors"]).to_pylist()
    assert cosponsor["sponsorship_withdrawn_date"] is None and cosponsor["district"] is None
    assert cosponsor["sponsorship_withdrawn_date_status"] == "empty"
    assert cosponsor["source_xml"] == "<item><sponsorshipWithdrawnDate/><district/></item>"


@pytest.mark.parametrize(("message", "failures", "calls"), [
    ("BILLSTATUS archive is malformed", 1, 2),
    ("BILLSTATUS archive is malformed", 2, 2),
    ("source Content-Type differs", 1, 1),
])
def test_a_malformed_status_archive_is_asked_for_once_more(monkeypatch, message, failures, calls):
    from spicy_docs.sources.congress.bill_status import BillSourceError

    from spicy_regs.transforms import build_bill_family as module

    asked = []

    class Acquirer(StubBulkAcquirer):
        def __init__(self):
            pass

        def acquire(self, congress, bill_type, *, unchanged_since=None):
            asked.append((congress, bill_type))
            if len(asked) <= failures:
                raise BillSourceError(message)
            return "archive"

    monkeypatch.setattr(module, "MALFORMED_ARCHIVE_WAIT_SECONDS", 0)
    if failures < calls:
        assert module._acquire_archive(Acquirer(), 119, "hr", None) == "archive"
    else:
        with pytest.raises(BillSourceError, match=message):
            module._acquire_archive(Acquirer(), 119, "hr", None)
    assert len(asked) == calls


@pytest.mark.parametrize("error_factory", [
    lambda: ConnectionResetError("connection reset"),
    lambda: TimeoutError("timed out"),
    lambda: httpx.ConnectError("refused"),
    lambda: httpx.ReadTimeout("read timed out"),
    lambda: httpx.HTTPStatusError(
        "503", request=httpx.Request("GET", BULKDATA), response=httpx.Response(503)
    ),
], ids=["connection-reset", "timeout", "connect-error", "read-timeout", "http-503"])
def test_acquire_archive_retries_transient_transport_errors_with_injected_delay(error_factory):
    """Transient GovInfo transport errors recover after bounded delayed retries (#610)."""
    from spicy_regs.transforms import build_bill_family as module
    from spicy_regs.transforms.congress_scope import GOVINFO_TRANSIENT_RETRY_DELAYS_SECONDS

    asked = []
    waits: list[float] = []

    class Acquirer(StubBulkAcquirer):
        def __init__(self):
            pass

        def acquire(self, congress, bill_type, *, unchanged_since=None):
            asked.append((congress, bill_type))
            if len(asked) == 1:
                raise error_factory()
            return "archive"

    assert module._acquire_archive(Acquirer(), 119, "hr", None, sleep=waits.append) == "archive"
    assert len(asked) == 2
    assert waits == [GOVINFO_TRANSIENT_RETRY_DELAYS_SECONDS[0]]


def test_acquire_archive_stops_after_bounded_transient_retries():
    """Persistent transient transport errors fail after the finite delay schedule (#610)."""
    from spicy_docs.transport.capture import _RetryableTransportError

    from spicy_regs.transforms import build_bill_family as module
    from spicy_regs.transforms.congress_scope import GOVINFO_TRANSIENT_RETRY_DELAYS_SECONDS

    asked = []
    waits: list[float] = []

    class Acquirer(StubBulkAcquirer):
        def __init__(self):
            pass

        def acquire(self, congress, bill_type, *, unchanged_since=None):
            asked.append((congress, bill_type))
            raise _RetryableTransportError("Body source transport failed while acquiring a response")

    with pytest.raises(_RetryableTransportError):
        module._acquire_archive(Acquirer(), 119, "hr", None, sleep=waits.append)
    assert len(asked) == 1 + len(GOVINFO_TRANSIENT_RETRY_DELAYS_SECONDS)
    assert waits == list(GOVINFO_TRANSIENT_RETRY_DELAYS_SECONDS)


@pytest.mark.parametrize("status", [401, 403, 404])
def test_acquire_archive_never_retries_terminal_http_refusals(status):
    """HTTP 401, 403, and 404 fail immediately with zero retries and zero sleeps (#610)."""
    from spicy_docs.sources.congress.bill_acquisition import BillSourceUnavailableError
    from spicy_docs.sources.congress.bill_status import BillSourceError
    from spicy_docs.transport.credentials import CredentialRefusedError

    from spicy_regs.transforms import build_bill_family as module

    url = f"{BULKDATA}/119/hr/BILLSTATUS-119-hr.zip"
    candidates: list[Exception] = [
        httpx.HTTPStatusError(str(status), request=httpx.Request("GET", url), response=httpx.Response(status))
    ]
    if status in (401, 403):
        candidates.append(CredentialRefusedError(f"HTTP {status}"))
        candidates.append(BillSourceError(url))
    else:
        candidates.append(BillSourceUnavailableError(
            CapturedBodyResponse(url, url, 404, "text/html", "2026-12-28T00:00:00Z", b"")
        ))

    for error in candidates:
        asked = []
        waits: list[float] = []

        class Acquirer(StubBulkAcquirer):
            def __init__(self):
                pass

            def acquire(self, congress, bill_type, *, unchanged_since=None):
                asked.append((congress, bill_type))
                raise error

        with pytest.raises(type(error)):
            module._acquire_archive(Acquirer(), 119, "hr", None, sleep=waits.append)
        assert len(asked) == 1
        assert waits == []


class MissingFolders(StubBulkAcquirer):
    """GovInfo without the folders in ``missing``, which answer 404."""

    def __init__(self, *missing: tuple[int, str]):
        super().__init__()
        self.missing = missing

    def acquire(self, congress, bill_type, *, unchanged_since=None):
        if (congress, bill_type) in self.missing:
            from spicy_docs.sources.congress.bill_acquisition import BillSourceUnavailableError

            url = f"{BULKDATA}/{congress}/{bill_type}"
            raise BillSourceUnavailableError(CapturedBodyResponse(url, url, 404, "text/html", "2027-01-03T02:00:00Z", b""))
        return super().acquire(congress, bill_type, unchanged_since=unchanged_since)


@pytest.mark.parametrize(
    ("day", "missing", "refused"),
    [((2027, 1, 3), (120, "hr"), False), ((2027, 1, 4), (120, "hr"), False),
     ((2027, 1, 3), (119, "hr"), True), ((2027, 2, 17), (120, "hr"), True)],
)
def test_only_an_opening_congress_may_lack_its_govinfo_folder(tmp_path, scoped, monkeypatch, day, missing, refused):
    """The 120th's folders answered 404 on 2026-12-27; the 119th's bills must still be read on January 3."""
    from datetime import date

    from spicy_docs.sources.congress.bill_acquisition import BillSourceUnavailableError

    from spicy_regs.transforms import congress_scope

    class Today(date):
        @classmethod
        def today(cls):
            return cls(*day)

    monkeypatch.setattr(congress_scope, "date", Today)
    monkeypatch.setenv("BILL_FAMILY_CONGRESSES", "120,119")
    if refused:
        with pytest.raises(BillSourceUnavailableError):
            _run(tmp_path / "run", MissingFolders(missing))
    else:
        bills = pq.read_table(_run(tmp_path / "run", MissingFolders(missing))["congress_bills"]).to_pylist()
        assert [row["bill_id"] for row in bills] == ["119-hr-6028"]
