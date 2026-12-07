import hashlib
import json
from datetime import date
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs.generations import verify_generation
from spicy_regs.transforms.build_member_mentions import (
    INPUTS,
    OCCURRENCES,
    OCCURRENCE_SCHEMA,
    build_member_mentions,
    main,
)

pytest.importorskip("spicy_docs_members")


def _legislator(bioguide, first, last, *, chamber="rep", state="CA"):
    return {
        "id": {"bioguide": bioguide},
        "name": {"first": first, "last": last},
        "terms": [{"type": chamber, "state": state, "start": "2023-01-03", "end": "2025-01-03", "district": 1}],
    }


@pytest.fixture
def roster(tmp_path):
    current = tmp_path / "legislators-current.json"
    historical = tmp_path / "legislators-historical.json"
    current.write_text(
        json.dumps(
            [
                _legislator("E000001", "Jane", "Example"),
                _legislator("S000001", "John", "Smith", chamber="sen", state="CA"),
            ]
        )
    )
    historical.write_text(json.dumps([_legislator("S000002", "Alex", "Smith", chamber="sen", state="NY")]))
    return current, historical


def _source(directory, table, rows, *, schema=None):
    directory.mkdir(exist_ok=True)
    path = directory / (table + ".parquet")
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), path)
    return path


def _sha(path):
    with path.open("rb") as stream:
        return "sha256:" + hashlib.file_digest(stream, "sha256").hexdigest()


def test_expanded_fields_keep_nested_positions_exact_and_ignore_approximate_dates(tmp_path, roster):
    inputs = tmp_path / "inputs"
    nested = "Representative Jane Example submitted the amendment."
    _source(
        inputs,
        "senate_expenditures",
        [{"package_id": "part-i", "amounts": [[{"text": nested}], [], [{"text": nested}]]}],
    )
    _source(
        inputs,
        "congress_bills",
        [
            {
                "bill_id": "118-hr-1",
                "introduced_date": "2024-03-02",
                "related_bills": [
                    {
                        "title": "Legislation by Rep. Example",
                        "latest_action_text": "Rep. Example presented the bill.",
                        "latest_action_date": "2024-09-17",
                    },
                ],
            }
        ],
    )
    _source(
        inputs,
        "court_opinion_clusters",
        [
            {
                "cluster_id": "exact",
                "date_filed": "2024-03-01",
                "date_filed_is_approximate": "false",
                "summary": "Rep. Example spoke.",
            },
            {
                "cluster_id": "approximate",
                "date_filed": "2024-03-01",
                "date_filed_is_approximate": "true",
                "summary": "Rep. Example spoke.",
            },
        ],
    )
    built = build_member_mentions(tmp_path / "build", input_dir=inputs, roster=roster, roster_as_of=date(2024, 9, 30))
    rows = pq.read_table(built / OCCURRENCES).to_pylist()
    senate_rows = [row for row in rows if row["source_table"] == "senate_expenditures"]
    assert [row["source_path"] for row in senate_rows] == ["amounts[0][0].text", "amounts[2][0].text"]
    assert all(
        row["quote"] == "Representative Jane Example" and row["source_field"] == "amounts[][].text"
        for row in senate_rows
    )
    title = next(row for row in rows if row["source_field"] == "related_bills[].title")
    action = next(row for row in rows if row["source_field"] == "related_bills[].latest_action_text")
    assert title["bioguide"] is None and title["source_date"] is None
    assert action["bioguide"] == "E000001" and action["source_date"] == date(2024, 9, 17)
    assert action["source_date_field"] == "congress_bills.related_bills[0].latest_action_date"
    exact, approximate = [row for row in rows if row["source_table"] == "court_opinion_clusters"]
    assert json.loads(exact["source_key"]) == {"cluster_id": "exact"}
    assert exact["bioguide"] == "E000001" and exact["source_date"] == date(2024, 3, 1)
    assert approximate["bioguide"] is None and approximate["source_date"] is None


def test_native_prose_uses_original_field_locator_and_visible_markup(tmp_path, roster):
    inputs = tmp_path / "inputs"
    body = '<p title="Representative Jane Example">Representative Jane Example voted.</p>'
    scalar = '<escaped-policy requirement="Representative Jane Example">'
    base = {
        "original_sha256": "sha256:" + "a" * 64,
        "native_collection": "court fixture",
        "effective_date": "2024-01-03",
    }
    source = _source(
        inputs,
        "retained_native_prose",
        [
            {**base, "locator": "line 15 html field", "native_field": "html_with_citations", "text": body},
            {**base, "locator": "article node 16", "native_field": "/root/desc/text()", "text": scalar},
        ],
    )
    split = inputs / "press_releases"
    split.mkdir()
    release = _source(split, "source", [{"release_id": "stable", "title": "Representative Jane Example voted."}])
    (split / "symlink.parquet").symlink_to(release)
    output = build_member_mentions(tmp_path / "build", input_dir=inputs, roster=roster, roster_as_of=date(2024, 4, 3))
    rows = pq.read_table(output / OCCURRENCES).to_pylist()
    assert [row["source_table"] for row in rows] == ["press_releases", "retained_native_prose", "retained_native_prose"]
    for row, field, locator, pos in (
        (rows[1], "html_with_citations", "line 15 html field", body.rindex("Representative")),
        (rows[2], "/root/desc/text()", "article node 16", scalar.index("Representative")),
    ):
        assert (row["source_field"], row["source_path"], row["start"]) == (field, locator, pos)
        assert row["source_date_field"] == "retained_native_prose.effective_date"
        assert row["source_member_sha256"] == _sha(source)
        assert json.loads(row["source_key"]) == {
            "original_sha256": base["original_sha256"],
            "native_collection": "court fixture",
            "native_field": field,
            "locator": locator,
        }


def test_bare_court_names_are_unresolved_in_published_and_original_text(tmp_path, roster):
    inputs = tmp_path / "inputs"
    text = "My name is Jane Example. Representative Jane Example spoke."
    _source(
        inputs,
        "court_opinion_clusters",
        [
            {
                "cluster_id": "trial",
                "date_filed": "2024-01-03",
                "date_filed_is_approximate": False,
                "headmatter": text,
            }
        ],
    )
    _source(
        inputs,
        "retained_native_prose",
        [
            {
                "original_sha256": "sha256:" + "a" * 64,
                "locator": "line 30",
                "native_collection": "CourtListener/oral-arguments",
                "native_field": "stt_transcript",
                "effective_date": "2024-01-03",
                "text": text,
            }
        ],
    )
    output = build_member_mentions(tmp_path / "build", input_dir=inputs, roster=roster, roster_as_of=date(2024, 4, 3))
    rows = pq.read_table(output / OCCURRENCES).to_pylist()
    assert len(rows) == 4
    for table in ("court_opinion_clusters", "retained_native_prose"):
        bare, titled = [row for row in rows if row["source_table"] == table]
        assert bare["quote"] == "Jane Example" and bare["bioguide"] is None and bare["rule"] == "unqualified_name"
        assert titled["quote"] == "Representative Jane Example" and titled["bioguide"] == "E000001"
        assert bare["source_date"] == titled["source_date"] == date(2024, 1, 3)


def test_html_entities_preserve_contiguous_clause_context_and_raw_offsets(tmp_path, roster):
    inputs = tmp_path / "inputs"
    text = (
        '<p subtitle="Representative Jane Example">In recognition of Representative Jane Example, '
        "the Secretary of Edu<!-- PDFPage:1014 -->cation (hereafter referred to as the "
        "&quot;Secretary&#34;) shall make grants.</p>"
    )
    _source(
        inputs,
        "bill_publisher_summaries",
        [
            {
                "bill_id": "118-xr-1",
                "summary_version_code": "00",
                "action_date": "2024-01-03",
                "summary_html": text,
            }
        ],
    )
    built = build_member_mentions(tmp_path / "build", input_dir=inputs, roster=roster, roster_as_of=date(2024, 4, 3))
    [mention] = pq.read_table(built / OCCURRENCES).to_pylist()
    assert mention["start"] == text.rindex("Representative Jane Example")
    assert text[mention["start"] : mention["end"]] == "Representative Jane Example"
    assert mention["bioguide"] == "E000001"


def test_generation_preserves_native_fields_exact_offsets_and_unresolved_rows(tmp_path, roster):
    source_dir = tmp_path / "input"
    body = "Résumé 📄 — Representative Jane Example spoke. Senator Smith testified. Representative Jane Example voted."
    label = "Amendment (filed by Rep. Jane Example)"
    html = (
        '<a title="Rep. Jane Example">Introduced</a>\n<p>Rep. Jane Example spoke.</p><script>Rep. Jane Example</script>'
    )
    _source(
        source_dir,
        "hearing_transcripts",
        [
            {
                "package_id": "CHRG-118-test",
                "body_version_id": "v1",
                "held_date": "2024-06-01",
                "date_issued": "2025-01-04",
                "title": "Rep. Jane Example on the panel",
                "body_text": body,
            },
        ],
    )
    _source(
        source_dir,
        "committee_meetings",
        [
            {
                "congress": "118",
                "chamber": "house",
                "event_id": "1",
                "meeting_date": "2024-06-01T12:00:00Z",
                "title": "Meeting agenda",
                "meeting_documents": [{"name": label}, {"name": label}],
            },
        ],
    )
    _source(
        source_dir,
        "bill_publisher_summaries",
        [
            {"bill_id": "118-hr-1", "summary_version_code": "08", "action_date": "2024-06-01", "summary_html": html},
        ],
    )
    _source(source_dir, "comments", [{"comment_id": "out-of-scope", "comment": body}])

    result = build_member_mentions(
        tmp_path / "build", roster=roster, input_dir=source_dir, roster_as_of=date(2024, 6, 2)
    )
    checked = verify_generation(result)
    assert checked.root["spec"]["family"] == "member-mentions"
    rows = pq.read_table(result / OCCURRENCES).to_pylist()
    assert {row["source_table"] for row in rows} == {
        "hearing_transcripts",
        "committee_meetings",
        "bill_publisher_summaries",
    }
    assert {
        (row["source_field"], row["source_path"], row["bioguide"])
        for row in rows
        if row["source_table"] == "committee_meetings"
    } == {
        ("meeting_documents[].name", "meeting_documents[0].name", "E000001"),
        ("meeting_documents[].name", "meeting_documents[1].name", "E000001"),
    }
    transcript = [row for row in rows if row["source_field"] == "body_text"]
    assert [row["bioguide"] for row in transcript] == ["E000001", None, "E000001"]
    assert [row["start"] for row in transcript] == [
        body.index("Representative"),
        body.index("Senator"),
        body.rindex("Representative"),
    ]
    assert all(row["source_date_field"] == "hearing_transcripts.held_date" for row in transcript)
    assert all(row["source_date"] == date(2024, 6, 1) for row in transcript)
    assert all(body[row["start"] : row["end"]] == row["quote"] for row in transcript)
    html_rows = [row for row in rows if row["source_field"] == "summary_html"]
    assert len(html_rows) == 1 and html_rows[0]["start"] == html.index("<p>") + 3
    assert html[html_rows[0]["start"] : html_rows[0]["end"]] == html_rows[0]["quote"]
    checksum = _sha(result / OCCURRENCES)
    repeated = build_member_mentions(
        tmp_path / "build", roster=roster[::-1], input_dir=source_dir, roster_as_of=date(2024, 6, 2)
    )
    assert repeated == result and _sha(repeated / OCCURRENCES) == checksum


def test_lobbying_reports_use_quarter_instead_of_late_posting_and_abstain_on_conflict(tmp_path, roster):
    source_dir = tmp_path / "input"
    _source(
        source_dir,
        "lobbying_activities",
        [
            {"filing_uuid": "f1", "activity_index": 4, "description": "Rep. Example discussed broadband policy."},
            {"filing_uuid": "f2", "activity_index": 1, "description": "Rep. Example discussed broadband policy."},
        ],
    )
    date_source = _source(
        source_dir,
        "lobbying_filings",
        [
            {
                "filing_uuid": "f1",
                "dt_posted": "2025-03-01T12:00:00Z",
                "filing_year": 2024,
                "filing_period": "second_quarter",
                "filing_type": "2A",
            },
            {
                "filing_uuid": "f2",
                "dt_posted": "2024-06-01T12:00:00Z",
                "filing_year": 2024,
                "filing_period": "first_quarter",
                "filing_type": "Q1",
            },
            {
                "filing_uuid": "f2",
                "dt_posted": "2024-06-02T12:00:00Z",
                "filing_year": 2024,
                "filing_period": "second_quarter",
                "filing_type": "Q2",
            },
        ],
    )
    result = build_member_mentions(
        tmp_path / "build",
        roster=roster,
        input_dir=source_dir,
        tables=("lobbying_activities",),
        roster_as_of=date(2024, 7, 1),
    )
    exact, unresolved = pq.read_table(result / OCCURRENCES).to_pylist()
    assert exact["bioguide"] == "E000001"
    assert exact["source_date"] is None
    assert exact["source_period_start"] == date(2024, 4, 1)
    assert exact["source_period_end_exclusive"] == date(2024, 7, 1)
    assert exact["period_source_member_sha256"] == _sha(date_source)
    assert exact["period_source_row"] == 0
    assert exact["source_observation_date"] == "2025-03-01T12:00:00Z"
    assert exact["source_observation_date_field"] == "lobbying_filings.dt_posted"
    assert unresolved["source_date"] is unresolved["bioguide"] is None
    assert {row["input_kind"] for row in pq.read_table(result / INPUTS).to_pylist()} >= {
        "date-parent",
        "table",
        "roster",
    }


def test_lobbying_role_stays_unresolved_through_midquarter_turnover(tmp_path):
    source_dir = tmp_path / "input"
    first = _legislator("T000001", "Anna", "Turner", chamber="sen")
    second = _legislator("T000002", "Beth", "Turner", chamber="sen")
    first["terms"][0]["end"] = "2024-05-15"
    second["terms"][0]["start"] = "2024-05-15"
    path = tmp_path / "roster.json"
    path.write_text(json.dumps([first, second]))
    _source(
        source_dir,
        "lobbying_filings",
        [
            {
                "filing_uuid": "q2",
                "filing_year": 2024,
                "filing_period": "second_quarter",
                "filing_type": "2A",
                "dt_posted": "2024-09-01",
                "lobbying_activities": [{"description": "Senator Turner discussed the measure."}],
            },
        ],
    )
    built = build_member_mentions(
        tmp_path / "build", roster=(path,), input_dir=source_dir, roster_as_of=date(2024, 7, 1)
    )
    (mention,) = pq.read_table(built / OCCURRENCES).to_pylist()
    assert mention["quote"] == "Senator Turner"
    assert mention["source_period_start"] == date(2024, 4, 1)
    assert mention["bioguide"] is None


def test_qualified_crs_revision_and_edition_periods_have_distinct_date_roles(tmp_path, roster):
    directory = tmp_path / "input"
    _source(
        directory,
        "crs_reports",
        [
            {
                "report_id": "R1",
                "version": 2,
                "update_date": "2024-06-05T07:00:00-05:00",
                "published_date": "2024-05-30",
                "title": "Report",
            },
        ],
    )
    report = {
        "report_id": "R1",
        "metadata_update_date": "2024-06-05T12:00:00Z",
        "text_content": "Rep. Example discussed the measure.",
        "captured_at": "2024-06-15",
    }
    _source(
        directory,
        "crs_report_files",
        [
            {**report, "rendition": "pdf", "publisher_version": "2", "qualified_publisher_version": "2"},
            {**report, "rendition": "html", "publisher_version": None, "qualified_publisher_version": None},
        ],
    )
    _source(
        directory,
        "unified_agenda",
        [
            {
                "rin": "TEST",
                "agenda_edition": "202404",
                "first_action_date": "2024-04-15",
                "abstract": "Rep. Example discussed the measure.",
            },
        ],
    )
    _source(
        directory,
        "uscode_editions",
        [
            {"edition_id": "usc", "native_publication_year": "2019", "requested_year": "2024", "title": "Title"},
        ],
    )
    _source(
        directory,
        "uscode_edition_sections",
        [
            {"edition_id": "usc", "observation_id": "usc-1", "body_text": "Rep. Example discussed the measure."},
        ],
    )
    output = build_member_mentions(
        tmp_path / "build", roster=roster, input_dir=directory, roster_as_of=date(2024, 7, 1)
    )
    notes = pq.read_table(output / OCCURRENCES).to_pylist()
    pdf, html = [item for item in notes if item["source_table"] == "crs_report_files"]
    assert pdf["source_date"] == date(2024, 5, 30)
    assert pdf["source_date_field"] == "crs_reports.published_date" and pdf["bioguide"] == "E000001"
    assert html["source_date"] is html["bioguide"] is None
    agenda = next(r for r in notes if r["source_table"] == "unified_agenda")
    code = next(r for r in notes if r["source_table"] == "uscode_edition_sections")
    assert (agenda["source_period"], code["source_period"]) == ("202404", "2019")
    assert agenda["source_date"] is code["source_date"] is agenda["bioguide"] is code["bioguide"] is None


def test_empty_cli_generation_and_nested_legacy_input_are_repeatable(tmp_path, roster, capsys):
    source_dir = tmp_path / "input"
    fields = [
        ("congress", pa.string()),
        ("chamber", pa.string()),
        ("event_id", pa.string()),
        ("videos_json", pa.string()),
    ]
    source = _source(source_dir, "committee_meetings", [], schema=pa.schema(fields))
    output = tmp_path / "build"
    args = ["--source", f"committee_meetings={source}", "--output-dir", str(output)]
    for item in roster:
        args += ["--roster", str(item)]
    assert main(args) == 0
    line = capsys.readouterr().out.strip().splitlines()[-1]
    empty = Path(json.loads(line)["generation"])
    assert pq.read_table(empty / OCCURRENCES).schema == OCCURRENCE_SCHEMA
    assert pq.read_table(empty / OCCURRENCES).num_rows == 0
    assert main(args) == 0
    assert capsys.readouterr().out.strip().splitlines()[-1] == line

    _source(
        source_dir,
        "committee_meetings",
        [
            {
                "congress": "118",
                "chamber": "house",
                "event_id": "1",
                "videos_json": '[{"name":"Rep. Jane Example on the panel"}]',
            },
        ],
        schema=pa.schema(fields),
    )
    assert main(args) == 0
    changed = Path(json.loads(capsys.readouterr().out.strip().splitlines()[-1])["generation"])
    assert changed != empty
    assert pq.read_table(empty / OCCURRENCES).num_rows == 0
    assert pq.read_table(changed / OCCURRENCES).to_pylist()[0]["source_path"] == "videos_json[0].name"


def test_fcc_publisher_roles_leave_public_comments_out_of_bulk_mention_input(tmp_path, roster):
    text = "Rep. Jane Example provided a statement."
    source_dir = tmp_path / "input"
    base = {"date_submission": "2024-06-01", "text_data": text, "documents": [{"description": text}]}
    source = _source(
        source_dir,
        "fcc_filings",
        [
            {**base, "id_submission": "public-comment", "submission_type": "COMMENT", "express_comment": False},
            {**base, "id_submission": "express", "submission_type": "NOTICE OF EXPARTE", "express_comment": True},
            {**base, "id_submission": "ambiguous", "submission_type": "REPLY", "express_comment": False},
            {**base, "id_submission": "qualified", "submission_type": "NOTICE OF EXPARTE", "express_comment": False},
        ],
    )
    result = build_member_mentions(
        tmp_path / "build", roster=roster, sources={"fcc_filings": source}, roster_as_of=date(2024, 6, 2)
    )
    found = pq.read_table(result / OCCURRENCES).to_pylist()
    assert {r["source_row"] for r in found} == {3}
    assert {r["source_path"] for r in found} == {"text_data", "documents[0].description"}
    receipt = next(r for r in pq.read_table(result / INPUTS).to_pylist() if r["table"] == "fcc_filings")
    assert json.loads(receipt["scope"])["comment_or_unqualified_fcc_rows"] == 3
