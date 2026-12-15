"""Exercise the local comparison with saved Parquets and retained source bytes."""

from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from hashlib import sha256
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs.transforms.build_oira import MEETING_SCHEMA
from spicy_regs.transforms.civic_oira_meetings import SourceCheck, verify_meetings

pytest.importorskip("ddk.serenedb_policy")

MONDAY = date(2024, 3, 4)
REPORT = "XMLReportList.html"
AGENCIES = "AGY_AGENCY_LIST.xml"
FILE = "EO_12866_Meeting_Data_First_Half_2024.xml"
SECOND = "EO_12866_Meeting_Data_Second_Half_2024.xml"
URL = "https://www.reginfo.gov/public/do/viewEO12866Meeting?viewRule=true&rin=2060-AV50&meetingId=42"
ROW = b"""<ROW><RIN>2060-AV50</RIN><TITLE>Air</TITLE>
<AGENCYSUBAGENCYACRONYM>2060-EPA/OAR</AGENCYSUBAGENCYACRONYM>
<MEETINGDATETIME>12-FEB-24</MEETINGDATETIME>
<REQUESTOR>Clean Air</REQUESTOR>"""


def _digest(path: Path) -> str:
    return sha256(path.read_bytes()).hexdigest()


@pytest.fixture
def inputs(tmp_path):
    return _inputs(tmp_path)


def _inputs(tmp_path, *, contact="Jane", second_count=None):
    name_tag = f"<REQUESTOR_NAME>{contact}</REQUESTOR_NAME>".encode() if contact is not None else b""
    meeting = ROW + name_tag + b"</ROW>"
    files = {
        REPORT: f'<a href="XMLViewFileAction?f={FILE}">Meetings</a>'.encode(),
        AGENCIES: b"""<OIRA_DATA><AGENCY><AGENCY_CODE>2060</AGENCY_CODE>
            <ACRONYM>EPA</ACRONYM><NAME>Environmental Protection Agency</NAME></AGENCY></OIRA_DATA>""",
        FILE: b"<RESULTS><ROW><TITLE>No RIN</TITLE></ROW>"
        + meeting * 2
        + ROW
        + b"<REQUESTOR_NAME>Jim</REQUESTOR_NAME><MEETING_ID>42</MEETING_ID></ROW>"
        + b"</RESULTS>",
    }
    if second_count is not None:
        files[REPORT] += f'<a href="XMLViewFileAction?f={SECOND}">Meetings</a>'.encode()
        files[SECOND] = b"<RESULTS>" + meeting * second_count + b"</RESULTS>"
    manifest = []
    for name, data in files.items():
        path = tmp_path / name
        path.write_bytes(data)
        manifest.append({"file": name, "path": str(path), "sha256": "sha256:" + _digest(path)})

    row = {
        "rin": "2060-AV50",
        "agency_code": "EPA",
        "agency_name": "Environmental Protection Agency",
        "meeting_date": "2024-02-12",
        "title": "Air",
        "requestor_name": contact,
        "requestor_organization": "Clean Air",
        "source_file": FILE,
        "source_sha256": "sha256:" + _digest(tmp_path / FILE),
    }
    other = dict(row, meeting_id="42", url=URL, requestor_name="Jim")
    extra = []
    if second_count is not None:
        extra = [dict(row, source_file=SECOND, source_sha256="sha256:" + _digest(tmp_path / SECOND))] * second_count
    bridge = tmp_path / "bridge.parquet"
    baseline = tmp_path / "fork.parquet"
    pq.write_table(
        pa.Table.from_pylist([other, row, row, *extra], schema=MEETING_SCHEMA).drop(["source_sha256"]), bridge
    )
    pq.write_table(pa.Table.from_pylist([row, other, row, *extra], schema=MEETING_SCHEMA), baseline)
    return dict(
        bridge=bridge,
        baseline=baseline,
        originals=manifest,
        expected_monday=MONDAY,
        bridge_sha256=_digest(bridge),
        baseline_sha256=_digest(baseline),
    )


def test_match_each_occurrence_including_missing_ids_and_null_urls(inputs):
    report = verify_meetings(**inputs)
    assert report["structural_match"] and report["freshness"] == "unknown"
    assert report["row_count"] == 3
    assert report["distinct_search_keys"] == 2
    assert report["missing_meeting_ids"] == 2
    assert report["urls_present"] == 1
    rows = report["occurrences"]
    assert [(r["xml_row"], r["bridge_row"], r["baseline_row"]) for r in rows] == [(2, 2, 1), (3, 3, 3), (4, 1, 2)]
    assert rows[0]["source_file"] == FILE
    assert rows[0]["source_sha256"] == inputs["originals"][-1]["sha256"]
    assert rows[0]["search_key"] == "2060-AV50@2024-02-12@Clean Air@Jane"
    assert [r["url"] for r in rows] == [None, None, URL]


@pytest.mark.parametrize("name", [REPORT, AGENCIES, FILE])
def test_missing_original(inputs, tmp_path, name):
    (tmp_path / name).unlink()
    with pytest.raises(ValueError, match=name):
        verify_meetings(**inputs)


def test_report_list_requires_all_meeting_files(inputs):
    inputs["originals"].pop()
    with pytest.raises(ValueError, match=FILE):
        verify_meetings(**inputs)


def test_duplicate_original_name_is_ambiguous(inputs):
    inputs["originals"].append(inputs["originals"][-1])
    with pytest.raises(ValueError, match="Multiple originals"):
        verify_meetings(**inputs)


def test_wrong_agency_directory_fails_even_when_both_parquets_agree(inputs, tmp_path):
    path = tmp_path / AGENCIES
    path.write_bytes(path.read_bytes().replace(b"Environmental Protection Agency", b"Different Agency"))
    inputs["originals"][1]["sha256"] = _digest(path)
    with pytest.raises(ValueError, match="bridge"):
        verify_meetings(**inputs)


def test_replaced_xml_fails_even_when_its_parsed_values_stay_the_same(inputs, tmp_path):
    path = tmp_path / FILE
    path.write_bytes(path.read_bytes() + b"\n")
    with pytest.raises(ValueError, match="checksum"):
        verify_meetings(**inputs)
    inputs["originals"][-1]["sha256"] = _digest(path)
    with pytest.raises(ValueError, match="baseline"):
        verify_meetings(**inputs)


@pytest.mark.parametrize("side", ["bridge", "baseline"])
@pytest.mark.parametrize(
    "change", ["missing", "extra", "substitution", "url", "agency_name", "summary", "requestor_name"]
)
def test_changed_or_missing_rows_fail_even_with_updated_file_hash(inputs, side, change):
    path = inputs[side]
    table = pq.read_table(path)
    rows = table.to_pylist()
    if change == "missing":
        rows.pop()
    elif change == "extra":
        rows.append(rows[-1])
    elif change == "substitution":
        rows[2] = next(r for r in rows if r["meeting_id"])
    else:
        rows[0][change] = "altered"
    pq.write_table(pa.Table.from_pylist(rows, schema=table.schema), path)
    with pytest.raises(ValueError, match="checksum"):
        verify_meetings(**inputs)
    inputs[side + "_sha256"] = _digest(path)
    with pytest.raises(ValueError, match=side):
        verify_meetings(**inputs)


def _source_check(inputs):
    return SourceCheck(
        run_id="run-1",
        scheduled_monday=MONDAY,
        checked_at=datetime(2024, 3, 4, 20, 46, tzinfo=UTC),
        success=True,
        original_sha256={o["file"]: o["sha256"] for o in inputs["originals"]},
        bridge_sha256=inputs["bridge_sha256"],
    )


def test_only_a_successful_check_in_the_requested_week_can_reuse_identical_bytes(inputs):
    check = _source_check(inputs)
    digests = check.original_sha256
    assert verify_meetings(**inputs, source_check=check)["freshness"] == "verified"
    week = timedelta(weeks=1)
    inputs["expected_monday"] += week
    next_run = replace(check, run_id="run-2", scheduled_monday=MONDAY + week, checked_at=check.checked_at + week)
    for invalid in (
        check,
        replace(next_run, checked_at=check.checked_at),
        replace(next_run, checked_at=next_run.checked_at + week),
        replace(next_run, checked_at=next_run.checked_at.replace(tzinfo=None)),
        replace(next_run, success=False),
        replace(next_run, run_id=""),
        replace(next_run, bridge_sha256="0" * 64),
        replace(next_run, original_sha256={**digests, FILE: "1" * 64}),
        replace(next_run, original_sha256={**digests, AGENCIES: "2" * 64}),
        replace(next_run, original_sha256={FILE: digests[FILE], AGENCIES: digests[AGENCIES]}),
    ):
        result = verify_meetings(**inputs, source_check=invalid)
        assert result["structural_match"] and result["freshness"] == "failed"
    assert verify_meetings(**inputs, source_check=next_run)["freshness"] == "verified"


def test_missing_contact_round_trips_as_null(tmp_path):
    report = verify_meetings(**_inputs(tmp_path, contact=None))
    assert report["occurrences"][0]["search_key"] == "2060-AV50@2024-02-12@Clean Air@"


def test_ambiguous_contact_still_fails(tmp_path):
    with pytest.raises(ValueError, match="Cannot decode search key"):
        verify_meetings(**_inputs(tmp_path, contact="Jane@Work"))


@pytest.mark.parametrize("remaining", [None, 0, 1])
def test_prior_count_check_detects_loss_even_when_both_outputs_and_receipt_match(tmp_path, remaining):
    prior = verify_meetings(**_inputs(tmp_path, second_count=2))
    assert prior["source_row_counts"] == {FILE: 3, SECOND: 2}
    current = _inputs(tmp_path, second_count=remaining)
    report = verify_meetings(**current, source_check=_source_check(current), prior_counts=prior["source_row_counts"])
    assert report["structural_match"] and report["freshness"] == "verified"
    assert report["prior_count_check"] == "decreased"
    assert report["prior_count_losses"] == {SECOND: {"prior": 2, "current": remaining}}


@pytest.mark.parametrize("prior", [None, {}])
def test_missing_prior_evidence_is_unknown(inputs, prior):
    report = verify_meetings(**inputs, prior_counts=prior)
    assert report["prior_count_check"] == "unknown"
    assert report["prior_count_losses"] == {}


@pytest.mark.parametrize("count", [2, 3])
def test_matching_or_growing_counts_do_not_establish_freshness(inputs, count):
    report = verify_meetings(**inputs, prior_counts={FILE: count})
    assert report["prior_count_check"] == "no_decrease"
    assert report["prior_count_losses"] == {}
    assert report["freshness"] == "unknown"


def test_growth_in_another_file_cannot_hide_a_loss(tmp_path):
    report = verify_meetings(**_inputs(tmp_path, second_count=1), prior_counts={FILE: 2, SECOND: 2})
    assert report["prior_count_check"] == "decreased"
    assert report["prior_count_losses"] == {SECOND: {"prior": 2, "current": 1}}


@pytest.mark.parametrize("count", [-1, True, "3"])
def test_invalid_prior_count_fails(inputs, count):
    with pytest.raises(ValueError, match="Invalid prior meeting count"):
        verify_meetings(**inputs, prior_counts={FILE: count})
