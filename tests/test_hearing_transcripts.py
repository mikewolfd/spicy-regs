"""Publication checks for transcript privacy and dated hearing records."""

import json
from hashlib import sha256

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from spicy_docs.schemas.committee_report_tables import HEARING_TRANSCRIPTS
from spicy_docs.schemas.hearing_bill_link_tables import HEARING_BILL_LINKS

from spicy_regs.transforms.build_committee_reports import _clean_hearings, _hearing_prose

NUMBER = "-".join(("000", "00", "0000"))
PERSONAL = "fixture+tag" + "@gmail.com"


@pytest.mark.parametrize("label", ["Docket No.", "hearing #", "Report Number", "Bill", "H.R.", "S. Rept."])
def test_numbers_need_a_document_label_and_contacts_need_a_consumer_domain(label):
    official = " ".join(f"fixture@{domain}" for domain in ("house.gov", "senate.gov", "agency.mil", "committee.example"))
    source = f"{label} {NUMBER}. SSN: {NUMBER}. {PERSONAL}. {official}"
    assert _hearing_prose(source) == f"{label} {NUMBER}. SSN: [REDACTED]. [REDACTED]. {official}"
    boundary = f"X{NUMBER} {NUMBER}X {PERSONAL}.gov " + "a" * 100_000 + "@notmail.example"
    assert _hearing_prose(boundary) == boundary


def test_privacy_scrub_preserves_longer_codes_and_labeled_senate_numbers():
    number = "-".join(("123", "45", "6789"))
    document = "-".join(("118", "01", "1234"))
    isbn = "-".join(("978", "01", "2345", "678", "9"))
    codes = f"Code {number}-01, Part 12-{number}, {isbn}, S. Prt. {document}, S. Hrg. {document}"
    assert _hearing_prose(f"{codes}. SSN: {number} ({number})") == f"{codes}. SSN: [REDACTED] ([REDACTED])"


def test_identical_text_keeps_newest_equivalent_revision_and_distinct_facts_and_links(tmp_path):
    def digest(text):
        return "sha256:" + sha256(text.encode()).hexdigest()

    def write(name, contract, rows):
        path = tmp_path / f"{name}.parquet"
        schema = pa.schema([(key, pa.string()) for key in contract.columns])
        pq.write_table(pa.Table.from_pylist(rows, schema=schema.with_metadata({b"checkpoint": b"retained"})), path)
        return path

    stamps = [f"2025-01-0{i}T00:00:00Z" for i in range(1, 10)]
    text = f"SSN: {NUMBER}. Contact {PERSONAL}"
    common = dict(package_id="pkg", title="A\xa0hearing", body_text=text, text_sha256=digest(text))
    rows = [
        common | {"last_modified": stamp, "hearing_detail_json": json.dumps({"observed_at": stamp, "sha256": digest("detail")})}
        for stamp in stamps
    ]
    rows[2].update(title="Amended")
    rows[3].update(body_text="Revision", text_sha256=digest("Revision"))
    rows[4].update(body_text="Same declared digest but different text")
    rows[6].update(hearing_detail_json=json.dumps({"sha256": digest("new capture"), "event_id": "event"}))
    for row in rows[7:]:
        row.update(body_text=None, text_sha256=None)
    path = write("hearing_transcripts", HEARING_TRANSCRIPTS, rows[::-1])
    links = write("hearing_bill_links", HEARING_BILL_LINKS, [
        dict(package_id="pkg", last_modified=stamp, bill_id="119-hr-1") for stamp in stamps[:2]
    ])
    for _ in range(2):
        _clean_hearings(path, links)
        kept = {row["last_modified"]: row for row in pq.read_table(path).to_pylist()}
        assert set(kept) == set(stamps[1:7])
        assert pq.read_table(links)["last_modified"].to_pylist() == [stamps[1]]
        assert kept[stamps[1]]["title"] == "A hearing"
        assert kept[stamps[1]]["body_text"] == "SSN: [REDACTED]. Contact [REDACTED]"
        assert kept[stamps[1]]["text_sha256"] == digest(kept[stamps[1]]["body_text"])
        assert kept[stamps[4]]["body_text"] == rows[4]["body_text"]
        assert pq.read_metadata(path).metadata[b"checkpoint"] == b"retained"


def test_detail_digest_is_capture_evidence_and_only_superseded_placeholders_go(tmp_path):
    older, newer = "2025-03-01T00:00:00Z", "2025-03-02T00:00:00Z"
    body = dict(package_id="captured", body_text="Testimony", text_sha256="digest")
    old = body | dict(last_modified=older, hearing_detail_json='{"sha256":"old","state":"missing"}')
    new = body | dict(last_modified=newer, hearing_detail_json='{"state":"missing","sha256":"new"}')
    stub = dict(body_text=None, text_sha256=None, last_modified=older)
    rows = [new, old, stub | dict(package_id="pending"), stub | dict(package_id="other"),
            body | dict(package_id="other", last_modified=newer)]
    transcripts = tmp_path / "hearing_transcripts.parquet"
    links = tmp_path / "hearing_bill_links.parquet"
    for path, contract, records in (
        (transcripts, HEARING_TRANSCRIPTS, rows),
        (links, HEARING_BILL_LINKS, [dict(package_id=key, last_modified=older) for key in ("pending", "other")]),
    ):
        schema = pa.schema([(key, pa.string()) for key in contract.columns])
        pq.write_table(pa.Table.from_pylist(records, schema=schema), path)
    _clean_hearings(transcripts, links)
    kept = pq.read_table(transcripts).to_pylist()
    assert [(r["package_id"], r["last_modified"]) for r in kept] == [
        ("captured", newer), ("pending", older), ("other", newer)
    ]
    assert kept[0]["hearing_detail_json"] == new["hearing_detail_json"]
    assert pq.read_table(links)["package_id"].to_pylist() == ["pending"]
