"""Real retained House source rows through candidate, generation, replay and refusal paths."""

from copy import deepcopy
from datetime import date
import hashlib
from io import BytesIO
import json
from pathlib import Path
import shutil
from zipfile import ZIP_DEFLATED, ZipFile

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from spicy_docs.sources.house_disclosures import HouseDisclosureError
from spicy_docs.transport.credentials import CredentialRefusedError

from spicy_regs.generations import verify_generation_metadata
from spicy_regs.pipelines import house_disclosures as house
from spicy_regs.source_evidence import CaptureEvidence
from spicy_regs.sources import publication

FIXTURES = Path(__file__).parent / "fixtures" / "house_disclosures"


@pytest.fixture
def selected(tmp_path, monkeypatch):
    root = tmp_path / "raw"
    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(root))
    manifest = json.loads((FIXTURES / "manifest.json").read_text())
    evidence = CaptureEvidence(tmp_path / "inputs", house.FAMILY, archive_root=root)
    for name, source in manifest.items():
        receipt = evidence.retain_file(FIXTURES / name, stage="original-test-input", raw_source=True,
                                      original_location=source["url"])
        assert receipt["sha256"] == source["sha256"]
    evidence.finish()
    index = {**manifest["2025FD.zip"], "year": 2025}
    reports = [{**manifest[doc + ".pdf"], "doc_id": doc, "year": 2025}
               for doc in ["20030591", "20030594", "8220747"]]
    return {"format": "house-disclosures-captures", "version": 1, "index": index,
            "reports": reports, "scope": "Exact retained fixture originals; source-wide coverage is not inferred."}


def rows(path, table):
    return pq.read_table(path / "generation" / (table + ".parquet")).to_pylist()


class Clerk(httpx.MockTransport):
    """The Clerk's server: an index ZIP for each year, a PDF for each ``(year, DocID)``, and 404 for anything else.

    A value that is a response answers as it is, so a test can also be refused or served a broken file.
    """

    def __init__(self, indexes, reports=()):
        from spicy_docs.sources.house_disclosures import index_url, report_url

        self.asked = []
        files = {index_url(year): (body, "application/zip") for year, body in indexes.items()}
        files |= {report_url(*key, ptr=True): (body, "application/pdf") for key, body in dict(reports).items()}

        def answer(request):
            self.asked.append(str(request.url).rsplit("/", 1)[1])
            body, media_type = files.get(str(request.url), (httpx.Response(404, html="<h1>404</h1>"), ""))
            if isinstance(body, httpx.Response):
                return httpx.Response(body.status_code, headers=body.headers, stream=httpx.ByteStream(body.content))
            return httpx.Response(200, headers={"content-type": media_type}, stream=httpx.ByteStream(body))

        super().__init__(answer)


def planted_name(replacement, *, change_signature=False):
    """Change only identity text on a real original; keep the result derived."""
    import pymupdf

    old = "Hon. Bradley S. Schneider"
    with pymupdf.open(stream=(FIXTURES / "20030591.pdf").read_bytes(), filetype="pdf") as document:
        page = document[0]
        spans = [span for block in page.get_text("dict")["blocks"]
                 for line in block.get("lines", []) for span in line["spans"]
                 if old in span["text"] and (span["text"] == old or change_signature)]
        for span in spans:
            page.add_redact_annot(span["bbox"])
        page.apply_redactions()
        if replacement is not None:
            for span in spans:
                page.insert_text(span["origin"], span["text"].replace(old, replacement),
                                 fontname="tiro", fontsize=span["size"])
        return document.tobytes()


class DerivedInputs:
    """A test-only reader/evidence sink, never the central original archive."""

    def __init__(self, selected, body):
        self.selected, self.body, self.retained = selected, body, []

    def open(self, digest):
        source = self.selected["index"]
        return BytesIO((FIXTURES / "2025FD.zip").read_bytes() if digest == source["sha256"] else self.body)

    def retain_bytes(self, body, **fields):
        self.retained.append((body, fields))

    def event(self, *args, **fields):
        pass


@pytest.mark.parametrize("replacement,reason", [
    (None, "native_filer_name_missing_or_ambiguous"),
    ("Hon. Other Person", "native_header_signature_name_mismatch"),
])
def test_real_original_missing_or_wrong_name_cannot_qualify_consumer_transactions(selected, tmp_path, replacement, reason):
    changed = deepcopy(selected)
    changed["reports"] = [changed["reports"][0]]
    body = planted_name(replacement)
    changed["reports"][0].update(sha256="sha256:" + hashlib.sha256(body).hexdigest(), bytes=len(body))
    inputs = DerivedInputs(changed, body)
    house.candidate(changed, tmp_path / "refused-name", inputs, store=inputs)
    report = pq.read_table(tmp_path / "refused-name" / (house.REPORTS + ".parquet")).to_pylist()[0]
    assert report["extraction_status"] == "refused" and reason in report["refusal_reason"]
    assert report["filer_name_raw"] == replacement and report["transaction_count"] == 0
    assert pq.read_table(tmp_path / "refused-name" / (house.TRANSACTIONS + ".parquet")).num_rows == 0
    assert any(kept == body for kept, _fields in inputs.retained)


@pytest.mark.parametrize("name", ["Hon. Other Person", "Hon. Bradley Scott Schneider", "Hon. Bradley S. SCHNEIDER"])
def test_coherent_native_name_must_match_literal_selected_index_name(selected, tmp_path, name):
    from spicy_docs.reading.house_ptr import read_ptr_pdf

    changed = deepcopy(selected)
    changed["reports"] = [changed["reports"][0]]
    body = planted_name(name, change_signature=True)
    changed["reports"][0].update(sha256="sha256:" + hashlib.sha256(body).hexdigest(), bytes=len(body))
    reading = read_ptr_pdf(body, doc_id="20030591")
    assert reading["status"] == "native_layout" and reading["filer_name_raw"] == name
    inputs = DerivedInputs(changed, body)
    with pytest.raises(ValueError, match="native filer name differs"):
        house.candidate(changed, tmp_path / "index-name-mismatch", inputs, store=inputs)
    assert not (tmp_path / "index-name-mismatch").exists()
    assert any(kept == body for kept, _fields in inputs.retained)


def test_build_and_bounded_replay_preserve_amendments_blanks_ranges_and_refusals(selected, tmp_path):
    artifact, evidence, summary = house.build(selected, tmp_path / "first")
    assert summary["rows"] == {house.INDEX: 2935, house.REPORTS: 3, house.PAGES: 4,
                               house.TRANSACTIONS: 2, house.LINKS: 0}
    transactions = rows(tmp_path / "first", house.TRANSACTIONS)
    assert [row["owner_raw"] for row in transactions] == ["", ""]
    assert [row["filing_status_raw"] for row in transactions] == ["New", "Amended"]
    # The Clerk's small caps decode in readable text, details, and indexed fragment words (house-ptr-native-v5).
    pages = {page["page_locator"]: page["native_text"] for page in rows(tmp_path / "first", house.PAGES)}
    for row in transactions:
        label = f"Filing Status: {row['filing_status_raw']}"
        assert label in pages[row["page_locator"]]
        assert row["details_raw"].splitlines()[0] == label
        fragments = json.loads(row["fragments_json"])
        words = [word["text"] for fragment in fragments for word in fragment["words"]]
        assert "Filing" in words and "Status:" in words
        assert "Fʋʎʋʐʉ" not in words
    assert [row["transaction_date"].year for row in transactions] == [2024, 2025]
    assert all((row["amount_lower_usd"], row["amount_upper_usd"]) == (1001, 15000) for row in transactions)
    report = next(row for row in rows(tmp_path / "first", house.REPORTS) if row["doc_id"] == "8220747")
    assert report["extraction_status"] == "refused" and "image_page" in report["refusal_reason"]
    assert report["transaction_count"] == 0  # The refusal remains a different fact from a valid empty report.
    assert len([r for r in rows(tmp_path / "first", house.INDEX) if r["doc_id"] == "10078188"]) == 2
    assert artifact.root["spec"]["family"] == house.FAMILY
    assert artifact.root["inputs"]
    journal = [json.loads(line) for line in (evidence / "journal.jsonl").read_text().splitlines()]
    assert any(event["event"] == "house-report-reading" and event["status"] == "refused" for event in journal)
    house.build(selected, tmp_path / "replay")
    for table in house.SCHEMAS:
        first = (tmp_path / "first/generation" / (table + ".parquet")).read_bytes()
        assert first == (tmp_path / "replay/generation" / (table + ".parquet")).read_bytes()


def test_corrupt_pin_and_non_ptr_selection_cannot_make_a_generation(selected, tmp_path):
    changed = deepcopy(selected)
    changed["reports"][0]["bytes"] += 1
    with pytest.raises(ValueError, match="selected size or SHA"):
        house.build(changed, tmp_path / "corrupt")
    assert not (tmp_path / "corrupt/generation").exists()
    changed = deepcopy(selected)
    changed["reports"][0]["doc_id"] = "10077643"
    with pytest.raises(ValueError, match="not P"):
        house.build(changed, tmp_path / "annual")
    assert not (tmp_path / "annual/generation").exists()


def test_acquisition_reuses_exact_originals_and_preserves_access_refusal(selected, tmp_path):
    requests = []

    def no_network(request):
        requests.append(str(request.url))
        raise AssertionError("Exact selected originals should replay without network")

    replay = house.acquire(selected, ["20030591"], tmp_path / "reuse", transport=httpx.MockTransport(no_network))
    assert replay["reports"] == sorted(selected["reports"], key=lambda row: row["doc_id"])
    assert not requests
    with pytest.raises(ValueError, match="P filings"):
        house.acquire(selected, ["10077643"], tmp_path / "not-p", transport=httpx.MockTransport(no_network))
    refused = deepcopy(selected)
    refused["reports"] = []
    from spicy_docs.transport.credentials import CredentialRefusedError

    with pytest.raises(CredentialRefusedError):
        house.acquire(refused, ["20030591"], tmp_path / "denied", transport=httpx.MockTransport(
            lambda request: httpx.Response(403, stream=httpx.ByteStream(b"access denied"),
                                           headers={"content-type": "text/html"})))
    journals = list((tmp_path / "denied").glob("source-evidence/*/artifact/journal.jsonl"))
    events = [json.loads(line) for line in journals[0].read_text().splitlines()]
    assert any(event["event"] == "refusal" for event in events)


def test_unreadable_and_open_ended_amounts_never_become_exact_values():
    assert house.amount_range("$1,001 -\n$15,000") == (1001, 15000, "reported_range", "USD")
    assert house.amount_range("Spouse/DC $1,001 - $15,000") == (1001, 15000, "reported_range", "USD")
    assert house.amount_range("$1,001.00 \u2013 $15,000.00") == (1001, 15000, "reported_range", "USD")
    assert house.amount_range("Over $50,000,000") == (50000000, None, "reported_exclusive_lower_bound", "USD")
    assert house.amount_range("Over $1,000,000") == (1000000, None, "reported_exclusive_lower_bound", "USD")
    assert house.amount_range("Spouse/DC Over $1,000,000") == (1000000, None, "reported_exclusive_lower_bound", "USD")
    assert house.amount_range("Spouse/DC Over $1M") == (1000000, None, "reported_exclusive_lower_bound", "USD")
    assert house.amount_range("spouse/dc over $50m") == (50000000, None, "reported_exclusive_lower_bound", "USD")
    assert house.amount_range("Over $1.5M") == (1500000, None, "reported_exclusive_lower_bound", "USD")
    assert house.amount_range("Over $500K") == (500000, None, "reported_exclusive_lower_bound", "USD")
    assert house.amount_range("Over $1.234K") == (1234, None, "reported_exclusive_lower_bound", "USD")
    assert house.amount_range("$250,000") == (250000, 250000, "reported_exact", "USD")
    assert house.amount_range("$250,000.00") == (250000, 250000, "reported_exact", "USD")
    assert house.amount_range("$1,234.56") == (1234, 1235, "reported_exact_subdollar_bounds", "USD")
    assert house.amount_range("$0") == (0, 0, "reported_exact", "USD")
    assert house.amount_range("") == (None, None, "blank", None)
    # Planted negative controls: invalid, reversed, malformed-comma, or non-money literals remain unparsed.
    for bad in (
        "not disclosed",
        "$15,000 - $1,001",
        "Over $0",
        "Over $1,2",
        "Over $1.2345K",
        "Over $1.5.2M",
        "$1,23",
        "-$500",
        "foo $250,000",
        "$1,234.5",
        "$00,001",
        "$000,000",
        "$9,223,372,036,854,775,808",
        "$9,223,372,036,854,775,807.50",
        "Over $9,999,999,999,999,999,999",
        "Over $10,000,000,000B",
        "$1,000 - $9,223,372,036,854,775,808",
    ):
        assert house.amount_range(bad) == (None, None, "unparsed", None), bad


def test_index_refresh_retains_all_categories_in_the_requested_archive(tmp_path):
    body = (FIXTURES / "2025FD.zip").read_bytes()
    raw = tmp_path / "explicit-archive"
    selection = house.acquire_indexes([2025], tmp_path / "refresh", archive_root=raw, transport=Clerk({2025: body}))
    assert selection["reports"] == [] and selection["indexes"][0]["bytes"] == len(body)
    ((index, kept),), rows = house._indexes(house.open_raw(raw), selection)
    assert index["year"] == 2025 and kept == body and len(rows) == 2935
    assert {row.filing_type for row in rows} >= {"A", "P", "O"}


def test_reviewed_reference_is_bound_to_source_versions_and_review_bytes(selected, tmp_path):
    changed = _reviewed(deepcopy(selected), tmp_path)
    house.build(changed, tmp_path / "reviewed")
    link = rows(tmp_path / "reviewed", house.LINKS)[0]
    assert link["original_doc_id"] == "20030591" and link["review_sha256"] == changed["review"]["sha256"]
    changed["reviewed_amendment_links"][0]["amended_source_sha256"] = changed["reports"][0]["sha256"]
    with pytest.raises(ValueError, match="different original version"):
        house.build(changed, tmp_path / "changed-source")
    Path(changed["review"]["path"]).write_text("changed")
    with pytest.raises(ValueError, match="review differs"):
        house.build(changed, tmp_path / "changed-review")


def _index_zip(year: int, body: bytes) -> bytes:
    buf = BytesIO()
    with ZipFile(buf, "w", compression=ZIP_DEFLATED) as zf:
        zf.writestr(f"{year}FD.txt", body)
    return buf.getvalue()


def _synthetic_index_zip(year: int, entries: list[tuple[str, str, str, str, str, str]]) -> bytes:
    header = "Prefix\tLast\tFirst\tSuffix\tFilingType\tStateDst\tYear\tFilingDate\tDocID\n"
    body_lines = [
        f"Hon.\t{last}\t{first}\t\t{ftype}\t{sd}\t{year}\t{fdate}\t{doc_id}"
        for first, last, ftype, sd, fdate, doc_id in entries
    ]
    return _index_zip(year, (header + "\n".join(body_lines) + "\n").encode("utf-8"))


def test_multi_year_indexes_and_configurable_ptr_batch_preserve_guards(tmp_path, monkeypatch):
    from spicy_docs.sources.house_disclosures import HouseDisclosureError, index_url, report_url

    raw = tmp_path / "raw"
    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(raw))
    zip_2024 = _synthetic_index_zip(
        2024,
        [
            ("Alice", "Tester", "P", "DE00", "05/10/2024", "20240001"),
            ("Bob", "Annual", "A", "CA12", "05/15/2024", "10240001"),
            ("Cara", "Blank", "B", "NY01", "05/16/2024", "10240002"),
        ],
    )
    zip_2025 = (FIXTURES / "2025FD.zip").read_bytes()
    pdf_2024 = (FIXTURES / "8220747.pdf").read_bytes()
    pdf_2025 = (FIXTURES / "20030591.pdf").read_bytes()

    url_2024 = index_url(2024)
    url_2025 = index_url(2025)

    def idx_handler(request):
        url = str(request.url)
        if url == url_2024:
            body = zip_2024
        elif url == url_2025:
            body = zip_2025
        else:
            raise AssertionError(f"Unexpected index URL: {url}")
        return httpx.Response(200, stream=httpx.ByteStream(body), headers={"content-type": "application/zip"})

    selection = house.acquire_indexes(
        [2024, 2025],
        tmp_path / "multi-idx",
        max_requests=4,
        archive_root=raw,
        transport=httpx.MockTransport(idx_handler),
    )
    assert [item["year"] for item in selection["indexes"]] == [2024, 2025]

    # Forms A and B are strictly refused even in multi-year batches.
    with pytest.raises(ValueError, match="P filings"):
        house.acquire(selection, [(2024, "10240001")], tmp_path / "refuse-a", archive_root=raw)
    with pytest.raises(ValueError, match="P filings"):
        house.acquire(selection, [(2024, "10240002")], tmp_path / "refuse-b", archive_root=raw)

    # max_requests=1 refuses when 2 PTRs are requested uncached.
    with pytest.raises(HouseDisclosureError, match="budget|request"):
        house.acquire(
            selection,
            [(2024, "20240001"), (2025, "20030591")],
            tmp_path / "budget-too-small",
            max_requests=1,
            archive_root=raw,
            transport=httpx.MockTransport(
                lambda request: httpx.Response(
                    200,
                    stream=httpx.ByteStream(pdf_2024 if "2024" in str(request.url) else pdf_2025),
                    headers={"content-type": "application/pdf"},
                )
            ),
        )

    # Configurable max_requests allows batch acquisition across years.
    ptr_urls = {
        report_url(2024, "20240001", ptr=True): pdf_2024,
        report_url(2025, "20030591", ptr=True): pdf_2025,
    }
    acquired = house.acquire(
        selection,
        [(2024, "20240001"), (2025, "20030591")],
        tmp_path / "multi-ptr",
        max_requests=4,
        archive_root=raw,
        transport=httpx.MockTransport(
            lambda request: httpx.Response(
                200,
                stream=httpx.ByteStream(ptr_urls[str(request.url)]),
                headers={"content-type": "application/pdf"},
            )
        ),
    )
    assert {(r["year"], r["doc_id"]) for r in acquired["reports"]} == {(2024, "20240001"), (2025, "20030591")}

    artifact, _evidence, summary = house.build(acquired, tmp_path / "multi-build", archive_root=raw)
    assert artifact.pin.artifact_digest
    assert summary["rows"][house.INDEX] == 2938
    assert summary["rows"][house.REPORTS] == 2
    txs = rows(tmp_path / "multi-build", house.TRANSACTIONS)
    assert txs and all(row["owner_raw"] == "" for row in txs)


SCHNEIDER = ("Bradley S.", "Schneider", "P", "IL10")
READABLE, LATER, SCANNED = ((FIXTURES / f"{doc}.pdf").read_bytes() for doc in ("20030591", "20030594", "8220747"))


class Refresh:
    """A House family that is published once and then refreshed, as the weekly workflow does it."""

    def __init__(self, root):
        self.root, self.raw, self.read_index, self.runs = root, root / "raw", None, 0

    def capture(self, clerk, *, today=date(2027, 1, 5), newest=60, doc_ids=()):
        self.runs += 1
        run = self.root / f"run-{self.runs}"
        selection = house.acquire_indexes(None, run / "indexes", archive_root=self.raw, transport=clerk, today=today)
        return run, house.acquire(selection, doc_ids, run / "reports", newest=None if doc_ids else newest,
                                  read_index=self.read_index, archive_root=self.raw, transport=clerk)

    def __call__(self, clerk, **options):
        run, captures = self.capture(clerk, **options)
        _, _, summary = house.build(captures, run / "build", archive_root=self.raw, read_index=self.read_index)
        return run / "build", summary

    def publish(self, build):
        """Lay the build out as ``spicy-regs mirror`` saves a published generation."""
        artifact, members = verify_generation_metadata(build / "generation")
        entry = publication.generation_entry(artifact, members)
        mirror = self.root / f"live-{self.runs}"
        shutil.copytree(build / "generation", mirror / entry["prefix"])
        self.read_index = mirror / publication.SNAPSHOT_DIRECTORY / "index.json"
        self.read_index.parent.mkdir()
        self.read_index.write_text(json.dumps({**publication.empty_index(), "families": {house.FAMILY: entry}}))


@pytest.fixture
def refresh(tmp_path):
    """The family as published in December 2026: two reports, one readable and one scanned, and one other filing."""
    refresh = Refresh(tmp_path)
    index = _synthetic_index_zip(2026, [("Ada", "Annual", "C", "NY01", "3/3/2026", "10000001"),
                                        (*SCHNEIDER, "7/1/2026", "20030591"),
                                        ("Zed", "Paper", "P", "CA01", "6/1/2026", "8220747")])
    build, summary = refresh(Clerk({2025: _synthetic_index_zip(2025, []), 2026: index},
                                   {(2026, "20030591"): READABLE, (2026, "8220747"): SCANNED}), today=date(2026, 12, 26))
    assert summary["rows"][house.REPORTS] == summary["new_filings"] - 1 == 2
    refresh.publish(build)
    return refresh


@pytest.mark.parametrize("today,years", [
    (date(2026, 12, 31), (2025, 2026)), (date(2027, 1, 1), (2026, 2027)), (date(2031, 6, 1), (2030, 2031))])
def test_a_refresh_follows_the_calendar_and_still_reads_last_year(today, years):
    assert house.refresh_years(today) == years


def test_a_refresh_adds_the_2027_reports_and_changes_no_published_row(refresh):
    published = house.published_rows(refresh.read_index)
    # The House re-sorts an index as it adds to it, so every published line sits on another line of another file.
    clerk = Clerk({2026: _synthetic_index_zip(2026, [("Aaron", "Aardvark", "C", "TX01", "12/30/2026", "10000002"),
                                                     ("Ada", "Annual", "C", "NY01", "3/3/2026", "10000001"),
                                                     ("Zed", "Paper", "P", "CA01", "6/1/2026", "8220747"),
                                                     (*SCHNEIDER, "7/1/2026", "20030591")]),
                   2027: _synthetic_index_zip(2027, [(*SCHNEIDER, "1/4/2027", "20030594")])},
                  {(2027, "20030594"): LATER})
    build, summary = refresh(clerk)
    assert clerk.asked == ["2026FD.zip", "2027FD.zip", "20030594.pdf"]
    for name in house.SCHEMAS:
        assert all(rows(build, name).count(row) == 1 for row in published[name])
    assert [row["doc_id"] for row in rows(build, house.REPORTS)] == ["20030591", "8220747", "20030594"]
    (trade,) = [row for row in rows(build, house.TRANSACTIONS) if row["doc_id"] == "20030594"]
    assert trade["source_uri"].endswith("/ptr-pdfs/2027/20030594.pdf")
    assert (summary["new_filings"], summary["unlisted_filings"], len(summary["reports"])) == (2, 0, 1)

    # With nothing new, a refresh asks for no report and writes the same tables again.
    refresh.publish(build)
    clerk.asked.clear()
    again, summary = refresh(clerk)
    assert clerk.asked == ["2026FD.zip", "2027FD.zip"] and summary["new_filings"] == 0
    for name in house.SCHEMAS:
        assert (again / "generation" / f"{name}.parquet").read_bytes() == (
            build / "generation" / f"{name}.parquet").read_bytes()


def test_a_corrected_entry_replaces_the_old_one_and_a_withdrawn_one_stays(refresh):
    published = {name: {row["doc_id"]: row for row in kept}
                 for name, kept in house.published_rows(refresh.read_index).items()}
    corrected = _synthetic_index_zip(2026, [("Ada", "Annual", "C", "NY02", "3/3/2026", "10000001"),
                                            (*SCHNEIDER, "7/2/2026", "20030591")])
    empty = _synthetic_index_zip(2027, [])

    # Until the corrected entry's report can be read again, the published one stays beside it.
    build, summary = refresh(Clerk({2026: corrected, 2027: empty}))
    assert [item["doc_id"] for item in summary["left_out"]] == ["20030591"]
    entries = [(row["doc_id"], row["state_district"], row["filing_date_raw"]) for row in rows(build, house.INDEX)]
    assert sorted(entries) == [("10000001", "NY02", "3/3/2026"), ("20030591", "IL10", "7/1/2026"),
                               ("20030591", "IL10", "7/2/2026"), ("8220747", "CA01", "6/1/2026")]
    assert {row["doc_id"]: row for row in rows(build, house.REPORTS)} == published[house.REPORTS]
    refresh.publish(build)

    build, summary = refresh(Clerk({2026: corrected, 2027: empty}, {(2026, "20030591"): READABLE}))
    filings = {row["doc_id"]: row for row in rows(build, house.INDEX)}
    assert len(filings) == len(rows(build, house.INDEX)) == 3 and summary["unlisted_filings"] == 1
    assert filings["20030591"]["filing_date"] == date(2026, 7, 2)
    assert filings["8220747"] == published[house.INDEX]["8220747"]
    reports = {row["doc_id"]: row for row in rows(build, house.REPORTS)}
    assert reports["8220747"] == published[house.REPORTS]["8220747"]
    assert reports["20030591"]["filing_id"] == filings["20030591"]["filing_id"]
    assert [row["report_id"] for row in rows(build, house.TRANSACTIONS)] == [reports["20030591"]["report_id"]]


@pytest.mark.parametrize("served,reason", [(LATER, "is for filing 20030594, not 20030591"),
                                           (SCANNED, "can't be read (image_page:1;")], ids=["another-filing", "scan"])
def test_a_wrong_or_unreadable_file_never_replaces_a_published_reading(refresh, served, reason):
    """The House corrects 20030591's entry, but its server answers with 20030594.pdf, or with a file nobody can read."""
    published = house.published_rows(refresh.read_index)
    assert [row["doc_id"] for row in published[house.TRANSACTIONS]] == ["20030591"]
    indexes = {2026: _synthetic_index_zip(2026, [("Ada", "Annual", "C", "NY01", "3/3/2026", "10000001"),
                                                 (*SCHNEIDER, "7/2/2026", "20030591"),
                                                 ("Zed", "Paper", "P", "CA01", "6/1/2026", "8220747")]),
               2027: _synthetic_index_zip(2027, [])}
    for _week in range(2):
        clerk = Clerk(indexes, {(2026, "20030591"): served})
        build, summary = refresh(clerk)
        assert clerk.asked == ["2026FD.zip", "2027FD.zip", "20030591.pdf"]
        ((left_out, why),) = [(item["doc_id"], item["reason"]) for item in summary["left_out"]]
        assert left_out == "20030591" and reason in why
        for name in (house.REPORTS, house.PAGES, house.TRANSACTIONS):
            assert rows(build, name) == published[name]
        dates = [row["filing_date_raw"] for row in rows(build, house.INDEX) if row["doc_id"] == "20030591"]
        assert sorted(dates) == ["7/1/2026", "7/2/2026"]
        refresh.publish(build)

    build, summary = refresh(Clerk(indexes, {(2026, "20030591"): READABLE}))
    (entry,) = [row for row in rows(build, house.INDEX) if row["doc_id"] == "20030591"]
    (trade,) = rows(build, house.TRANSACTIONS)
    assert summary["left_out"] == [] and entry["filing_date_raw"] == "7/2/2026" and trade["filing_id"] == entry["filing_id"]


def test_reading_a_report_again_by_name_cannot_lose_its_reading_either(refresh):
    published = house.published_rows(refresh.read_index)
    indexes = {2026: _synthetic_index_zip(2026, [(*SCHNEIDER, "7/1/2026", "20030591")]), 2027: _synthetic_index_zip(2027, [])}
    build, summary = refresh(Clerk(indexes, {(2026, "20030591"): SCANNED}), doc_ids=[(2026, "20030591")])
    assert [item["doc_id"] for item in summary["left_out"]] == ["20030591"] and summary["reports"] == []
    for name in house.SCHEMAS:  # An entry the list no longer has comes after the ones it has.
        assert sorted(rows(build, name), key=str) == sorted(published[name], key=str)
    # Someone asked for this one, so another filing's file stops the run instead.
    with pytest.raises(ValueError, match="is for filing 20030594, not 20030591"):
        refresh(Clerk(indexes, {(2026, "20030591"): LATER}), doc_ids=[(2026, "20030591")])


def test_a_new_report_is_not_saved_from_another_filings_file(refresh):
    indexes = {2026: _synthetic_index_zip(2026, []), 2027: _synthetic_index_zip(2027, [(*SCHNEIDER, "1/4/2027", "20030594")])}
    build, summary = refresh(Clerk(indexes, {(2027, "20030594"): READABLE}))
    assert [item["doc_id"] for item in summary["left_out"]] == ["20030594"]
    assert "20030594" not in {row["doc_id"] for row in rows(build, house.REPORTS)}
    refresh.publish(build)
    build, summary = refresh(Clerk(indexes, {(2027, "20030594"): LATER}))
    assert [(item["doc_id"], item["extraction_status"]) for item in summary["reports"]] == [("20030594", "native_layout")]


def test_a_repeated_docid_keeps_every_filing_when_the_house_drops_one(tmp_path):
    """The House's 2025 list names 10078188 twice, word for word. Then it names it once, then not at all."""
    with ZipFile(FIXTURES / "2025FD.zip") as archive:
        lines = archive.read("2025FD.txt").splitlines(keepends=True)
    repeated = [number for number, line in enumerate(lines) if b"10078188" in line]
    assert len(repeated) == 2 and lines[repeated[0]] == lines[repeated[1]]
    refresh, lists_only = Refresh(tmp_path), {"today": date(2026, 1, 3), "newest": 0}
    after = _synthetic_index_zip(2026, [])
    build, _ = refresh(Clerk({2025: (FIXTURES / "2025FD.zip").read_bytes(), 2026: after}), **lists_only)
    published = rows(build, house.INDEX)
    for dropped in (1, 2):
        refresh.publish(build)
        gone = set(repeated[:dropped])
        body = b"".join(line for number, line in enumerate(lines) if number not in gone)
        build, summary = refresh(Clerk({2025: _index_zip(2025, body), 2026: after}), **lists_only)
        kept = rows(build, house.INDEX)
        assert len(kept) == 2935 and [row["doc_id"] for row in kept].count("10078188") == 2
        assert sorted(kept, key=str) == sorted(published, key=str)
        assert (summary["new_filings"], summary["unlisted_filings"]) == (0, dropped)

    # The written tables are refused if one of the two goes missing in some other way.
    filings = build / "candidate" / f"{house.INDEX}.parquet"
    one = next(number for number, row in enumerate(kept) if row["doc_id"] == "10078188")
    pq.write_table(pa.Table.from_pylist(kept[:one] + kept[one + 1:], house.SCHEMAS[house.INDEX]), filings)
    with pytest.raises(ValueError, match=r"publish: 1 published filings lost, such as \(2025, '10078188'\)$"):
        house.check_tables(build / "candidate", refresh.read_index)


@pytest.mark.parametrize("before,now,after", [
    # One of the two is corrected, or both are.
    (["NY01", "NY01"], ["NY01", "NY02"], ["NY01", "NY02"]), (["NY01", "NY02"], ["NY03", "NY04"], ["NY03", "NY04"]),
    # Two are gone and one is new, so one was withdrawn, but nothing says which.
    (["NY01", "NY02"], ["NY03"], ["NY01", "NY02", "NY03"]), (["NY01", "NY01"], ["NY03"], ["NY01", "NY01", "NY03"]),
    # One is corrected and the House lists it once more.
    (["NY01"], ["NY02", "NY02"], ["NY02", "NY02"])])
def test_an_entry_gives_way_only_to_a_new_one_for_the_same_docid(tmp_path, before, now, after):
    def clerk(districts):
        entries = [("Ada", "Annual", "C", district, "3/3/2026", "10000001") for district in districts]
        return Clerk({2026: _synthetic_index_zip(2026, entries), 2027: _synthetic_index_zip(2027, [])})

    refresh = Refresh(tmp_path)
    build, _ = refresh(clerk(before))
    refresh.publish(build)
    build, _ = refresh(clerk(now))
    assert sorted(row["state_district"] for row in rows(build, house.INDEX)) == after


@pytest.mark.parametrize("held", [False, True], ids=["corrected-now", "corrected-earlier"])
def test_a_report_that_moves_to_a_corrected_entry_takes_no_repeated_entry_with_it(refresh, held):
    """The House lists 20030591 a second time, then corrects one of the two entries and drops the other."""
    def clerk(*dates, reports=()):
        entries = [(*SCHNEIDER, date, "20030591") for date in dates]
        return Clerk({2026: _synthetic_index_zip(2026, entries), 2027: _synthetic_index_zip(2027, [])}, reports)

    dates = ["7/1/2026", "7/9/2026", *(["7/2/2026"] if held else [])]
    build, _ = refresh(clerk(*dates))
    refresh.publish(build)
    build, _ = refresh(clerk("7/2/2026", reports={(2026, "20030591"): READABLE}))
    entries = {row["filing_date_raw"]: row["filing_id"] for row in rows(build, house.INDEX) if row["doc_id"] == "20030591"}
    assert sorted(entries) == ["7/2/2026", "7/9/2026"]
    assert [row["filing_id"] for row in rows(build, house.TRANSACTIONS)] == [entries["7/2/2026"]]

    filings = build / "candidate" / f"{house.INDEX}.parquet"
    left = [row for row in pq.read_table(filings).to_pylist() if row["filing_id"] != entries["7/9/2026"]]
    pq.write_table(pa.Table.from_pylist(left, house.SCHEMAS[house.INDEX]), filings)
    with pytest.raises(ValueError, match=r"publish: 1 published filings lost, such as \(2026, '20030591'\)$"):
        house.check_tables(build / "candidate", refresh.read_index)


def _reviewed(selection, folder, *, original="20030591", amended="20030594", filed="07/01/2025"):
    """The selection with a review that ties two of its reports together."""
    review, reports = folder / "review.md", {report["doc_id"]: report for report in selection["reports"]}
    review.write_text(f"Independent original review of an explicit previous filing date in {folder.name}.\n")
    return {**selection, "review": {"path": str(review),
                                    "sha256": "sha256:" + hashlib.sha256(review.read_bytes()).hexdigest()},
            "reviewed_amendment_links": [{
                "original_doc_id": original, "amended_doc_id": amended,
                "original_source_sha256": reports[original]["sha256"], "amended_source_sha256": reports[amended]["sha256"],
                "original_page_number": 1, "amended_page_number": 1, "prior_filing_date_raw": filed,
                "link_status": "reviewed_date_reference", "source_statement": "Fixture reviewed reference",
                "basis": "Fixture only; no live relationship assertion.", "uncertainty": "Fixture relationship control."}]}


def test_a_new_review_replaces_the_one_of_a_report_that_the_house_replaced(tmp_path):
    refresh, both = Refresh(tmp_path), [(2026, "20030591"), (2026, "20030594")]
    indexes = {2026: _synthetic_index_zip(2026, [(*SCHNEIDER, "7/1/2026", "20030591"), (*SCHNEIDER, "8/1/2026", "20030594")]),
               2027: _synthetic_index_zip(2027, [])}

    def build(original, *, reviewed=True):
        run, captures = refresh.capture(Clerk(indexes, dict(zip(both, (original, LATER)))), doc_ids=both)
        selection = _reviewed(captures, run, filed="07/01/2026") if reviewed else captures
        house.build(selection, run / "build", archive_root=refresh.raw, read_index=refresh.read_index)
        return run / "build"

    first = build(READABLE)
    refresh.publish(first)
    with pytest.raises(ValueError, match="names a report the House has replaced; select a new review"):
        build(READABLE + b"\n", reviewed=False)
    again = build(READABLE + b"\n")
    ((old,), (new,)) = rows(first, house.LINKS), rows(again, house.LINKS)
    assert new["original_report_id"] in {row["report_id"] for row in rows(again, house.REPORTS)}
    assert new["original_report_id"] != old["original_report_id"] and new["review_sha256"] != old["review_sha256"]


@pytest.mark.parametrize("years", [(2026, 2026), (2026, 2025), (2025, 2026)], ids=["both", "original", "amendment"])
def test_a_review_of_reused_docids_leaves_the_other_years_link(tmp_path, years):
    """The House lists two DocIDs in 2025 and again in 2026. The link between 2025's two filings is published. A new
    review links 2026's two, or one of them and the other DocID's filing of 2025."""
    refresh, documents = Refresh(tmp_path), {"20030591": READABLE, "20030594": LATER}
    filed = {2025: ("7/1/2025", "8/1/2025"), 2026: ("1/2/2026", "1/3/2026")}
    clerk = Clerk({year: _synthetic_index_zip(year, [(*SCHNEIDER, *line) for line in zip(dates, documents)])
                   for year, dates in filed.items()},
                  {(year, doc): body for year in filed for doc, body in documents.items()})

    def review(*years):
        run, captures = refresh.capture(clerk, today=date(2026, 1, 5), doc_ids=[*zip(years, documents)])
        house.build(_reviewed(captures, run, filed=filed[years[0]][0]), run / "build", archive_root=refresh.raw,
                    read_index=refresh.read_index)  # fmt: skip
        return run / "build"

    def links(build):
        of, found = {report["report_id"]: report["index_year"] for report in rows(build, house.REPORTS)}, rows(build, house.LINKS)
        by_years = {(of[link["original_report_id"]], of[link["amended_report_id"]]): link for link in found}
        assert len(by_years) == len(found)
        return by_years

    first = review(2025, 2025)
    refresh.publish(first)
    second = review(*years)
    old, both = links(first)[2025, 2025], links(second)
    assert both.keys() == {(2025, 2025), years} and both[2025, 2025] == old

    refresh.publish(second)
    third = review(2025, 2025)
    again = links(third)
    assert again.keys() == both.keys() and again[years] == both[years]
    assert again[2025, 2025]["review_sha256"] != old["review_sha256"]

    pq.write_table(pa.Table.from_pylist([again[years]], house.SCHEMAS[house.LINKS]), third / "candidate" / f"{house.LINKS}.parquet")
    with pytest.raises(ValueError, match=r"publish: 1 published amendment links lost, such as \(2025, '20030591', 2025, '20030594'\)$"):
        house.check_tables(third / "candidate", refresh.read_index)


def test_a_named_report_is_read_again_and_a_reviewed_link_holds_it_to_its_version(refresh, monkeypatch):
    """Naming a saved report replaces its rows, and its IDs change only if the House replaced the file."""
    published = house.published_rows(refresh.read_index)
    index = _synthetic_index_zip(2026, [(*SCHNEIDER, "7/1/2026", "20030591"), ("Zed", "Paper", "P", "CA01", "6/1/2026", "8220747")])
    clerk = Clerk({2026: index, 2027: _synthetic_index_zip(2027, [])}, {(2026, "20030591"): READABLE})
    build, summary = refresh(clerk, doc_ids=[(2026, "20030591")])
    assert clerk.asked[-1] == "20030591.pdf" and [report["doc_id"] for report in summary["reports"]] == ["20030591"]
    ids = {report["doc_id"]: report["report_id"] for report in rows(build, house.REPORTS)}
    assert ids == {report["doc_id"]: report["report_id"] for report in published[house.REPORTS]}
    assert rows(build, house.TRANSACTIONS) == published[house.TRANSACTIONS]

    link = dict.fromkeys(house.SCHEMAS[house.LINKS].names, "x") | {
        "original_report_id": ids["8220747"], "amended_report_id": ids["20030591"], "original_page_number": 1,
        "amended_page_number": 1}
    monkeypatch.setattr(house, "published_rows", lambda read_index: {**published, house.LINKS: [link]})
    build, _ = refresh(clerk, doc_ids=[(2026, "20030591")])
    assert rows(build, house.LINKS) == [link]
    replaced = Clerk({2026: index, 2027: _synthetic_index_zip(2027, [])}, {(2026, "20030591"): READABLE + b"\n"})
    with pytest.raises(ValueError, match="names a report the House has replaced"):
        refresh(replaced, doc_ids=[(2026, "20030591")])


def test_unusable_reports_are_left_out_but_a_refusal_stops_the_run(refresh):
    entries = [(*SCHNEIDER, "1/8/2027", "20030594"), ("Someone", "Else", "P", "IL10", "1/9/2027", "20030591"),
               ("Not", "Posted", "P", "OH01", "1/10/2027", "20039998"), ("Cut", "Short", "P", "OH02", "1/11/2027", "20039999")]
    indexes = {2026: _synthetic_index_zip(2026, []), 2027: _synthetic_index_zip(2027, entries)}
    reports = {(2027, "20030594"): LATER, (2027, "20030591"): READABLE, (2027, "20039999"): READABLE[:-600]}
    _, captures = refresh.capture(Clerk(indexes, reports))
    assert [report["doc_id"] for report in captures["reports"]] == ["20030594"]
    reasons = {item["doc_id"]: item["reason"] for item in captures["left_out"]}
    assert set(reasons) == {"20030591", "20039998", "20039999"} and "HTTP 404" in reasons["20039998"]
    assert "'Hon. Bradley S. Schneider', not 'Hon. Someone Else'" in reasons["20030591"]

    # The newest come first, so a report that is never usable cannot hold back later ones.
    _, captures = refresh.capture(Clerk(indexes, reports), newest=2)
    assert {item["doc_id"] for item in captures["left_out"]} == {"20039998", "20039999"} and captures["waiting"] == 2

    for answer, error in ((httpx.Response(403, html="denied"), CredentialRefusedError),
                          (httpx.Response(200, html="<h1>Please wait</h1>"), HouseDisclosureError)):
        clerk = Clerk(indexes, {key: answer for key in reports})
        with pytest.raises(error):
            refresh.capture(clerk)
        assert len(clerk.asked) == 3  # Both indexes and one report: nothing more is asked for after a refusal.


def test_only_januarys_missing_index_is_expected(tmp_path):
    def capture(name, day, answer, years=None):
        clerk = Clerk({2026: _synthetic_index_zip(2026, []), 2027: httpx.Response(answer, html="no")})
        return house.acquire_indexes(years, tmp_path / name, archive_root=tmp_path / "raw", transport=clerk, today=day)

    new_year, february = date(2027, 1, 1), date(2027, 2, 1)
    assert [index["year"] for index in capture("new-year", new_year, 404)["indexes"]] == [2026]
    with pytest.raises(ValueError, match="none of the selected indexes"):
        capture("alone", new_year, 404, years=[2027])
    with pytest.raises(CredentialRefusedError):
        capture("refused", new_year, 403)
    with pytest.raises(HouseDisclosureError, match="HTTP 404"):
        capture("february", february, 404)


def test_a_new_report_form_stops_the_run_instead_of_saving_unread_reports(refresh, monkeypatch):
    monkeypatch.setattr(house, "LAYOUT_SAMPLE", 1)
    clerk = Clerk({2026: _synthetic_index_zip(2026, []),
                   2027: _synthetic_index_zip(2027, [("Zed", "Paper", "P", "CA01", "1/9/2027", "8220748")])},
                  {(2027, "8220748"): SCANNED})
    with pytest.raises(ValueError, match="Only 0 of 1 new House reports could be read"):
        refresh.capture(clerk)


def test_a_build_that_lost_published_rows_is_refused(refresh, monkeypatch):
    clerk = Clerk({2026: _synthetic_index_zip(2026, [(*SCHNEIDER, "7/1/2026", "20030591")]),
                   2027: _synthetic_index_zip(2027, [])})
    with monkeypatch.context() as patched:
        patched.setattr(house, "_keep_published", lambda *tables: None)
        with pytest.raises(ValueError, match="2 published filings lost.*2 published reports lost.*1 published readings lost"):
            refresh(clerk)
    build, _ = refresh(clerk)
    trades, reports = (build / "candidate" / f"{name}.parquet" for name in (house.TRANSACTIONS, house.REPORTS))
    pq.write_table(pq.read_table(trades).slice(1), trades)
    with pytest.raises(ValueError, match="1 reports without their filing, pages or transactions"):
        house.check_tables(build / "candidate", refresh.read_index)
    # The same loss with the report's own count to match: a refused reading in place of a readable one.
    refused = [{**row, "extraction_status": "refused", "transaction_count": 0} for row in pq.read_table(reports).to_pylist()]
    pq.write_table(pa.Table.from_pylist(refused, house.SCHEMAS[house.REPORTS]), reports)
    with pytest.raises(ValueError, match=r"publish: 1 published readings lost, such as \(2026, '20030591'\)$"):
        house.check_tables(build / "candidate", refresh.read_index)


def test_carried_trades_are_masked_deduplicated_and_date_qualified():
    row = dict(report_id="r", filing_id="f", page_number=1, page_end=1, owner_raw="SP",
               asset_raw="Brokerage Account # X00-000000", transaction_date_raw="05/02/2025",
               notification_date_raw="05/01/2025", details_raw="Acct. No. 00000001", fragments_json="[]")
    child = dict(row, page_number=2, page_end=2, owner_raw="DC", asset_raw="Fixture Minor Name",
                 details_raw="Fixture Minor Name", fragments_json='["Fixture Minor Name"]',
                 transaction_date_raw="04/01/1901", notification_date_raw="01/01/2999")
    late = dict(row, transaction_date_raw="01/01/2026", notification_date_raw="01/03/2026")
    tables = {
        house.INDEX: [dict(filing_id="f", filing_date=date(2025, 6, 1))],
        house.REPORTS: [dict(report_id="r", transaction_count=4)],
        house.PAGES: [dict(report_id="r", page_number=1, native_text=row["asset_raw"]),
                      dict(report_id="r", page_number=2, native_text=child["details_raw"])],
        house.TRANSACTIONS: [row, dict(row, row_number=2), child, late],
    }
    house._protect_readings(tables)
    assert len(tables[house.TRANSACTIONS]) == tables[house.REPORTS][0]["transaction_count"] == 3
    assert row["transaction_date"] is None and row["transaction_date_status"] == "after_notification"
    assert row["transaction_date_raw"] == "05/02/2025"
    assert child["transaction_date_status"] == child["notification_date_status"] == "out_of_range"
    assert late["transaction_date_status"] == "after_filing"
    assert all(value not in str(tables) for value in ("Fixture Minor Name", "X00-000000", "00000001"))
    assert house._mask_text("Dependent child: Fixture Name") == "[redacted]"


def test_uncapped_refresh_replaces_stale_reading_and_only_emits_digests(refresh, monkeypatch):
    published = house.published_rows(refresh.read_index)
    stale = next(row for row in published[house.REPORTS] if row["doc_id"] == "20030591")
    stale["parser_version"] = "house-ptr-native-v4"
    monkeypatch.setattr(house, "published_rows", lambda _: published)
    index = _synthetic_index_zip(2026, [(*SCHNEIDER, "7/1/2026", "20030591"),
                                        ("Zed", "Paper", "P", "CA01", "6/1/2026", "8220747")])
    clerk = Clerk({2026: index}, {(2026, "20030591"): READABLE})
    run = refresh.root / "backfill"
    selection = house.acquire_indexes([2026], run / "indexes", archive_root=refresh.raw, transport=clerk)
    selection = house.acquire(selection, [], run / "ptr", all_unsaved=True, read_index=refresh.read_index,
                              archive_root=refresh.raw, transport=clerk)
    assert clerk.asked == ["2026FD.zip", "20030591.pdf"]
    house.build(selection, run / "build", archive_root=refresh.raw, read_index=refresh.read_index)
    refreshed = rows(run / "build", house.REPORTS)
    assert len(refreshed) == 2 and all(row["parser_version"] == "house-ptr-native-v5" for row in refreshed)
    journals = list(run.glob("*/source-evidence/*/artifact/journal.jsonl"))
    assert len(journals) == 3
    assert all("blob_member" not in path.read_text() for path in journals)


@pytest.mark.parametrize("text", [
    "DC Rev NPR MAY13 4.0% APR01\n2037 [GS]",
    "DC Ser A DEC13 5.0% JUN01 2030\n[GS] [GS]",
    "Metro Wash DC Arpts Auth Dulles\nToll Rd 7.85%CI B 0% 10/01/2038",
    "DC GO BOND 4.0% JUN01 2036 [GS]",
    "Spouse/DC over $1,000,000",
    "529 Plan fees",
    "DC Rev Issues Prior to 5/20/10 NPR",
    "US Treasury Note 4.5% 2024-2028",
    "Minor stake in Acme Corp",
    "Clerk of the House, Washington, DC - Legislative Resource Center",
    "Clerk of the House: 202-226-5200",
    "202-224-0100 202-225-0100 202-228-0100",
])
def test_mask_keeps_public_issuers_years_and_capitol_numbers(text):
    assert house._mask_text(text) == text


@pytest.mark.parametrize("text", [
    "Brokerage account # X00-000000", "Acct. No. 00000001", "000-000-0000",
    "Dependent Child: Fixture Child", "Minor child (Fixture Child)",
    "529 Plan Beneficiary: Fixture Child", "529 Plan - Fixture Child",
    "529 College Savings Plan (NY) - Beneficiary: Fixture Child",
    "UTMA for Fixture Child",
    "UGMA FBO Fixture Child", "Custodial account beneficiary: Fixture Child",
])
def test_mask_protects_brokerage_and_explicit_child_identifiers(text):
    masked = house._mask_text(text)
    assert "[redacted]" in masked
    assert "Fixture" not in masked and "0000" not in masked


def _synthetic_ptr_pdf(rows_spec: list[tuple[str, str, str, list[str]]], *, doc_id: str = "20099901") -> bytes:
    """Build a synthetic native House PTR PDF for verifying end-to-end v5 redaction through house_disclosures."""
    import pymupdf

    xs = (25, 55, 95, 315, 360, 420, 485, 555)
    headers = ("ID", "Owner", "Asset", "Transaction", "Date", "Notification", "Amount", "Cap.")
    with pymupdf.open() as document:
        page = document.new_page(width=612, height=792)
        page.insert_text((25, 35), f"Filing ID #{doc_id}", fontsize=9)
        page.insert_text((25, 55), "Name: Hon. Pat Example", fontsize=9)
        page.insert_text((25, 70), "Status: Member", fontsize=9)
        page.insert_text((25, 85), "State/District: VA01", fontsize=9)
        for col, label in enumerate(headers):
            page.insert_text((xs[col], 115), label, fontsize=8)
        y = 140
        for row_id, owner, asset, detail_lines in rows_spec:
            page.insert_text((xs[0], y), row_id, fontsize=7.5)
            if owner:
                page.insert_text((xs[1], y), owner, fontsize=7.5)
            page.insert_text((xs[2], y), asset, fontsize=7.5)
            page.insert_text((xs[3], y), "P", fontsize=7.5)
            page.insert_text((xs[4], y), "05/01/2025", fontsize=7.5)
            page.insert_text((xs[5], y), "05/05/2025", fontsize=7.5)
            page.insert_text((xs[6], y), "$1,001 - $15,000", fontsize=7.5)
            y += 12
            page.insert_text((xs[2], y), "Filing Status: New", fontsize=7.5)
            for line in detail_lines:
                y += 12
                page.insert_text((xs[2], y), line, fontsize=7.5)
            y += 20
        page.insert_text((25, y + 10), "* For the complete list of asset type abbreviations", fontsize=8)
        page.insert_text((25, y + 35), "Digitally Signed: Hon. Pat Example , 05/06/2025", fontsize=9)
        return document.tobytes()


def test_v5_house_ptr_masks_529_beneficiary_and_fbo_minor_names_end_to_end(tmp_path):
    """V3-3-B1: spicy-docs 20261231.5 masks 529 Plan / Beneficiary / FBO names across cells, pages, and fragments."""
    pdf_bytes = _synthetic_ptr_pdf([
        ("1", "", "529 Plan (VA) - Jane Example", ["Description: 529 Plan Beneficiary: Bobby Example"]),
        ("2", "", "529 Plan (VA) FBO Alice Example", ["Description: 529 Plan (VA) - Vanguard Target 2035 Portfolio - Sam Example"]),
    ])
    index_bytes = _synthetic_index_zip(2025, [("Pat", "Example", "P", "VA01", "05/06/2025", "20099901")])
    refresh = Refresh(tmp_path)
    clerk = Clerk({2024: _synthetic_index_zip(2024, []), 2025: index_bytes}, {(2025, "20099901"): pdf_bytes})
    build, summary = refresh(clerk, today=date(2025, 6, 1))
    assert summary["rows"][house.TRANSACTIONS] == 2
    txs = rows(build, house.TRANSACTIONS)
    pages = rows(build, house.PAGES)
    reports = rows(build, house.REPORTS)
    assert reports[0]["parser_version"] == "house-ptr-native-v5"
    # No leaked minor names anywhere in transactions, fragments, or page text.
    serialized = json.dumps({"txs": txs, "pages": pages}, default=str)
    for leaked in ("Jane", "Bobby", "Alice", "Sam"):
        assert leaked not in serialized
    assert "529 Plan (VA) - [minor redacted]" in txs[0]["asset_raw"]
    assert "[minor redacted]" in txs[0]["details_raw"]
    assert "529 Plan (VA) FBO [minor redacted]" in txs[1]["asset_raw"]
    assert "Vanguard Target 2035 Portfolio" in txs[1]["details_raw"]
    assert "[minor redacted]" in txs[1]["details_raw"]
    # Surgical v5 masking preserves masked fragments rather than wiping them.
    assert all(json.loads(tx["fragments_json"]) for tx in txs)
    assert "[minor redacted]" in pages[0]["native_text"]
