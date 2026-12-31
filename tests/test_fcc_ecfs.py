"""FCC output field mapping and credential resolution; window and refusal tests are in test_reference_source_failures."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from spicy_regs.transforms.build_fcc_ecfs import (
    API_KEY_ENV_VARS,
    FILING_COLUMNS,
    PROCEEDING_COLUMNS,
    _resolve_api_key,
    _shape_filing,
    _shape_proceeding,
)

_RAW_PROCEEDING = {
    "name": "17-108",
    "id_proceeding": 301759,
    "description": "Restoring Internet Freedom",
    "description_display": "Restoring Internet Freedom (display)",
    "bureau": {"code": "WC", "name": "Wireline Competition Bureau", "edocs_bureau_code": "WCB"},
    "flag_rulemaking_or_docket": "D",
    "filingStatus": "OPENALL",
    "date_proceeding_created": "2017-04-26T14:49:35.900Z",
    "date_closed": "2099-12-31T23:59:59.999Z",
    "filed_by": "Some.User",
    "date_nprm": "2017-05-23T00:00:00.000-04:00",
    "date_reporting_and_order": None,
    "rule_section": " Part 8",
    # Present in the payload but intentionally not published (ECFS never fills the comment windows):
    "comment_start_date": None,
    "comment_reply_end_date": None,
    "applicant_name": "",
    "flag_internet_file": "Y",
}

_RAW_FILING = {
    "id_submission": "26109947027",
    "proceedings": [
        {"name": "17-108", "bureau_code": "WC", "bureau_name": "Wireline Competition Bureau"},
        {"name": "23-320"},
    ],
    "submissiontype": {"description": "COMMENT", "short": "COMMENT", "id": 7, "type": "CO"},
    "express_comment": 1,
    "date_received": "2026-06-29T12:00:00.000Z",
    "date_submission": "2026-06-28T09:23:59.264Z",
    "date_disseminated": "2026-06-29T15:00:32.590Z",
    "filingstatus": {"description": "DISSEMINATED", "id": 30},
    "viewingstatus": {"description": "Unrestricted", "id": 10},
    "exparte_or_late_filed": "N",
    "filers": [{"name": "King"}],
    "authors": [],
    "lawfirms": [{"name": "Firm LLP"}],
    "bureaus": [],
    "text_data": "I support this rule.",
    "total_page_count": 3,
    "documents": [{"filename": "comment.pdf", "src": "https://www.fcc.gov/ecfs/document/1/x.pdf"}],
    # Present in the payload but intentionally not published:
    "_index": "filings.2026.6",
    "created": True,
}


# -- shaping: proceedings ------------------------------------------------------


def test_shape_proceeding_produces_exact_schema():
    row = _shape_proceeding(_RAW_PROCEEDING)
    assert set(row) == set(PROCEEDING_COLUMNS)
    assert len(PROCEEDING_COLUMNS) == 13
    assert not {"comment_start_date", "comment_end_date", "reply_comment_start_date", "reply_comment_end_date"} & set(row)


def test_shape_proceeding_maps_fields():
    row = _shape_proceeding(_RAW_PROCEEDING)
    assert row["name"] == "17-108"
    # Integer id stringifies (schema is all-VARCHAR).
    assert row["id_proceeding"] == "301759"
    # description_display wins over description.
    assert row["description"] == "Restoring Internet Freedom (display)"
    # Nested bureau object flattens.
    assert row["bureau_code"] == "WC"
    assert row["bureau_name"] == "Wireline Competition Bureau"
    assert row["rulemaking_or_docket"] == "D"
    assert row["filing_status"] == "OPENALL"
    assert row["date_created"] == "2017-04-26T14:49:35.900Z"
    assert row["filed_by"] == "Some.User"


def test_shape_proceeding_accepts_flat_bureau_fields():
    # Filings embed proceedings with flat bureau_code/bureau_name instead of a
    # nested bureau object; the shaper accepts both.
    row = _shape_proceeding({"name": "23-320", "bureau_code": "WC", "bureau_name": "Wireline"})
    assert row["bureau_code"] == "WC"
    assert row["bureau_name"] == "Wireline"


def test_shape_proceeding_handles_missing_fields():
    row = _shape_proceeding({"name": "96-45"})
    assert row["name"] == "96-45"
    assert row["id_proceeding"] is None
    assert row["bureau_code"] is None
    assert row["date_closed"] is None


# -- shaping: filings ----------------------------------------------------------


def test_shape_filing_produces_exact_schema():
    row = _shape_filing(_RAW_FILING)
    assert set(row) == set(FILING_COLUMNS)
    assert len(FILING_COLUMNS) == 21


def test_shape_filing_maps_and_serializes_fields():
    row = _shape_filing(_RAW_FILING)
    assert row["id_submission"] == "26109947027"
    # Nested description objects flatten to their descriptions.
    assert row["submission_type"] == "COMMENT"
    assert row["filing_status"] == "DISSEMINATED"
    assert row["viewing_status"] == "Unrestricted"
    # Integer flags/counts stringify (schema is all-VARCHAR).
    assert row["express_comment"] == "1"
    assert row["total_page_count"] == "3"
    # Array fields serialize to JSON strings of names.
    assert json.loads(row["proceeding_names_json"]) == ["17-108", "23-320"]
    assert json.loads(row["filers_json"]) == ["King"]
    assert json.loads(row["authors_json"]) == []
    assert json.loads(row["lawfirms_json"]) == ["Firm LLP"]
    # Documents keep only filename + src.
    docs = json.loads(row["documents_json"])
    assert docs == [{"filename": "comment.pdf", "src": "https://www.fcc.gov/ecfs/document/1/x.pdf"}]
    assert row["text_data"] == "I support this rule."
    assert row["filing_url"] == "https://www.fcc.gov/ecfs/filing/26109947027"


def test_shape_filing_handles_missing_fields():
    row = _shape_filing({"id_submission": 123})
    assert row["id_submission"] == "123"
    assert row["submission_type"] is None
    assert row["proceeding_names_json"] == "[]"
    assert row["documents_json"] == "[]"
    assert row["filing_url"] == "https://www.fcc.gov/ecfs/filing/123"


def test_shape_filing_without_id_has_no_url():
    row = _shape_filing({})
    assert row["id_submission"] is None
    assert row["filing_url"] is None


# -- API-key resolution --------------------------------------------------------


def test_resolve_api_key_prefers_first_env_var(monkeypatch):
    for name in API_KEY_ENV_VARS:
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("DATA_GOV_API_KEY", "data-gov-key")
    monkeypatch.setenv("FCC_API_KEY", "fcc-key")
    assert _resolve_api_key() == "data-gov-key"


def test_resolve_api_key_falls_back_and_skips_blank(monkeypatch):
    for name in API_KEY_ENV_VARS:
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("DATA_GOV_API_KEY", "   ")
    monkeypatch.setenv("FCC_API_KEY", "fcc-key")
    assert _resolve_api_key() == "fcc-key"


def test_resolve_api_key_returns_none_when_unset(monkeypatch):
    for name in API_KEY_ENV_VARS:
        monkeypatch.delenv(name, raising=False)
    assert _resolve_api_key() is None


_FIXTURES = Path(__file__).parent / "fixtures" / "fcc_native"


def test_shape_proceeding_keeps_nprm_order_and_rule_section_as_ecfs_writes_them():
    """Proceeding 96-82, copied verbatim from the retained ECFS /proceeding page whose decompressed sha256 is
    cf5ef628c7c6935523e9ca9b2b740d5b5e954ec1d822ed9bd7bf34413467d7d8, publishes its three ECFS fields as written."""
    from spicy_regs.transforms.government_source_shapes import map_subject

    fixture = json.loads((_FIXTURES / "proceeding_96_82.json").read_text())
    assert fixture["source"]["sha256"].startswith("cf5ef628")
    row = _shape_proceeding(fixture["record"])
    assert row["date_nprm"] == "1996-04-01T00:00:00.000-05:00"
    assert row["date_reporting_and_order"] == "1996-10-18T00:00:00.000-04:00"
    assert row["rule_section"] == "PART 80 AND 87"
    assert tuple(row) == PROCEEDING_COLUMNS
    map_subject("fcc_proceedings", row)


@pytest.mark.parametrize(("written", "published"), [(" Part 8", "Part 8"), (" ", None), ("", None), (None, None),
                                                     ("73.202(B)", "73.202(B)")])
def test_rule_section_is_published_stripped_and_the_receipt_input_keeps_it_as_written(written, published):
    """Owner, 2026-10-31: edges stripped, blank as NULL; the producer row (the receipt's raw_record) is as written."""
    from spicy_regs.transforms.government_source_shapes import map_subject

    row = _shape_proceeding({**_RAW_PROCEEDING, "rule_section": written})
    assert row["rule_section"] == written
    assert map_subject("fcc_proceedings", row)["rule_section"] == published


def test_fcc_proceedings_admits_exactly_the_published_government_sources_1_policy():
    """gs/1 is the frozen descriptor fcc-proceedings published until ss-17vd (etl_policies/fcc_proceedings.json at
    028736f3, recorded in policy_migrations.json). gs/2 adds three ECFS columns and drops the four comment-window
    columns ECFS never filled (owner, 2026-10-31); every other column keeps its place and type."""
    from spicy_regs.policy_migrations import earlier_policy
    from spicy_regs.transforms.government_receipts import EARLIER_POLICIES, POLICIES

    frozen = earlier_policy("fcc_proceedings", "government-sources/1").descriptor()
    current = POLICIES["fcc_proceedings"]
    assert current.policy_version == "government-sources/2"
    assert [policy.descriptor() for policy in EARLIER_POLICIES["fcc_proceedings"]] == [frozen]
    (earlier,) = EARLIER_POLICIES["fcc_proceedings"]
    assert earlier.policy_version == "government-sources/1"
    added = ("date_nprm", "date_reporting_and_order", "rule_section")
    dropped = ("comment_start_date", "comment_end_date", "reply_comment_start_date", "reply_comment_end_date")
    kept = [field for field in earlier.subject_schema if field.name not in dropped]
    assert [field.name for field in earlier.subject_schema if field.name in dropped] == list(dropped)
    assert kept == [field for field in current.subject_schema if field.name not in added]
    assert current.subject_schema.names[-3:] == list(added)


@pytest.mark.parametrize("columns", ["PROCEEDING_COLUMNS", "FILING_COLUMNS"])
def test_fcc_columns_have_one_owner(columns):
    from spicy_regs.transforms import build_fcc_ecfs
    from spicy_regs.transforms.government_source_shapes import LEGACY_COLUMNS

    dataset = {"PROCEEDING_COLUMNS": "fcc_proceedings", "FILING_COLUMNS": "fcc_filings"}[columns]
    assert getattr(build_fcc_ecfs, columns) is LEGACY_COLUMNS[dataset]


@pytest.mark.parametrize("state,value", [("missing", None), ("null", None), ("value", 0), ("value", False), ("value", 1), ("value", True)])
def test_native_filing_receipt_preserves_flag_presence_and_literal_type(state, value):
    raw = dict(_RAW_FILING)
    if state == "missing":
        raw.pop("express_comment")
    else:
        raw["express_comment"] = value
    shaped = _shape_filing(raw)
    native = json.loads(shaped["native_fields_json"])
    assert ("express_comment" in native) == (state != "missing")
    if state != "missing":
        assert native["express_comment"] == value
        assert type(native["express_comment"]) is type(value)


def test_build_fcc_proceedings_matches_receipt_route_without_writing_receipts(tmp_path, monkeypatch):
    import duckdb
    import pyarrow as pa
    import pyarrow.parquet as pq

    from spicy_regs.pipelines.rollups.fcc_proceedings import FccProceedingsRollup
    from spicy_regs.pipelines.rollups.government import GovernmentTableRollup
    from spicy_regs.transforms import build_fcc_ecfs as fcc
    from tests.government_receipt_fixtures import migrate_outputs

    assert issubclass(FccProceedingsRollup, GovernmentTableRollup)

    fixture = json.loads((_FIXTURES / "proceeding_96_82.json").read_text())["record"]
    documents = [
        _RAW_PROCEEDING,
        fixture,
        {**_RAW_PROCEEDING, "name": "23-320", "id_proceeding": 9001, "rule_section": " "},
        {"name": "17-108", "id_proceeding": 999999, "date_proceeding_created": "2026-09-21T13:00:56.032Z"},
        {"id_proceeding": 404, "date_proceeding_created": "2024-01-01T00:00:00Z"},
    ]
    monkeypatch.setattr(fcc, "_fetch_fcc", lambda *args, **kwargs: iter(documents))

    new_dir = tmp_path / "new"
    new_dir.mkdir()
    built = fcc.build_fcc_proceedings(new_dir)
    assert [p.relative_to(new_dir) for p in new_dir.rglob("*") if p.is_file()] == [Path(fcc.PROCEEDINGS_OUTPUT)]

    old_dir = tmp_path / "old"
    old_dir.mkdir()
    expected_path = old_dir / fcc.PROCEEDINGS_OUTPUT
    rows, _, _ = fcc.proceeding_rows(documents)
    pq.write_table(pa.Table.from_pylist(rows, schema=fcc._PROCEEDING_SCHEMA), expected_path, compression="zstd")
    migrate_outputs((expected_path,), generation_id="receipt-route")

    actual, expected = pq.read_table(built), pq.read_table(expected_path)
    assert actual.schema.equals(expected.schema, check_metadata=True)
    assert actual.equals(expected)
    with duckdb.connect() as con:
        assert con.execute("SELECT * FROM read_parquet(?) EXCEPT ALL SELECT * FROM read_parquet(?)",
                           [str(built), str(expected_path)]).fetchall() == []
        assert con.execute("SELECT * FROM read_parquet(?) EXCEPT ALL SELECT * FROM read_parquet(?)",
                           [str(expected_path), str(built)]).fetchall() == []
    # One row per docket name, the original document over a re-created one, staff spacing stripped, blank as NULL.
    assert [(row["name"], row["id_proceeding"], row["rule_section"]) for row in actual.to_pylist()] == [
        ("17-108", "301759", "Part 8"), ("23-320", "9001", None), ("96-82", "308877", "PART 80 AND 87")]


def test_filings_first_run_days_covers_prior_backfill_gap_and_validates_params(tmp_path, monkeypatch):
    from datetime import date, timedelta

    from spicy_regs.sources import r2
    from spicy_regs.transforms import build_fcc_ecfs as fcc

    assert fcc.FILINGS_FIRST_RUN_DAYS >= 180
    monkeypatch.setattr(r2, "download", lambda *args, **kwargs: False)

    seen_calls: list[dict] = []

    def fake_fetch(endpoint, *, since=None, until=None, proceedings=(), transport=None):
        seen_calls.append({"endpoint": endpoint, "since": since, "until": until, "proceedings": proceedings})
        yield _RAW_FILING

    monkeypatch.setattr(fcc, "_fetch_fcc", fake_fetch)
    default_dir = tmp_path / "default_run"
    default_dir.mkdir()
    fcc.build_fcc_filings(default_dir)
    assert seen_calls[-1]["since"] == date.today() - timedelta(days=fcc.FILINGS_FIRST_RUN_DAYS)
    assert seen_calls[-1]["until"] is None

    bounded_dir = tmp_path / "bounded_run"
    bounded_dir.mkdir()
    fcc.build_fcc_filings(
        bounded_dir,
        since=date(2026, 6, 30),
        until=date(2026, 8, 24),
        first_run_days=90,
    )
    assert seen_calls[-1]["since"] == date(2026, 6, 30)
    assert seen_calls[-1]["until"] == date(2026, 8, 24)

    for bad_days in (0, -5, False, "90"):
        with pytest.raises(ValueError, match="first_run_days must be a positive integer"):
            fcc.build_fcc_filings(tmp_path / "bad_run", first_run_days=bad_days)  # type: ignore[arg-type]  # ty: ignore[invalid-argument-type]


def test_build_fcc_filings_validates_since_and_until_before_download_and_evidence(tmp_path, monkeypatch):
    from datetime import date, datetime
    from types import SimpleNamespace

    from spicy_regs.sources import r2
    from spicy_regs.transforms import build_fcc_ecfs as fcc

    downloads: list[str] = []
    events: list[tuple[str, dict]] = []
    evidence = SimpleNamespace(
        credential="",
        event=lambda name, **fields: events.append((name, fields)),
        transport=lambda **kwargs: None,
    )

    def fail_download(key, path):
        downloads.append(key)
        raise AssertionError("r2.download must not run when date arguments are invalid")

    monkeypatch.setattr(r2, "download", fail_download)
    for kwargs in (
        {"until": "2026-08-24"},
        {"until": datetime(2026, 8, 24, 12, 0)},
        {"since": "2026-06-30"},
        {"since": datetime(2026, 6, 30, 12, 0)},
        {"since": date(2026, 9, 1), "until": date(2026, 8, 24)},
    ):
        with pytest.raises(ValueError, match="datetime\\.date|must not follow until"):
            fcc.build_fcc_filings(tmp_path / "bad_dates", evidence=evidence, **kwargs)  # type: ignore[arg-type]  # ty: ignore[invalid-argument-type]
    assert downloads == []
    assert events == []

    # Inferred since from prior max date > explicit until raises BEFORE emitting selection event or fetching.
    import pyarrow as pa
    import pyarrow.parquet as pq

    inferred_dir = tmp_path / "inferred_gt_until"
    inferred_dir.mkdir()
    prior_path = inferred_dir / "_fcc_filings_prior.parquet"
    prior_row = _shape_filing({**_RAW_FILING, "date_received": "2026-09-20T12:00:00.000Z"})
    pq.write_table(pa.Table.from_pylist([prior_row], schema=fcc._FILING_SCHEMA), prior_path)
    monkeypatch.setattr(fcc, "_fetch_fcc", lambda *a, **kw: pytest.fail("_fetch_fcc must not run"))
    with pytest.raises(ValueError, match="must not follow until"):
        fcc.build_fcc_filings(inferred_dir, evidence=evidence, until=date(2026, 9, 1))  # type: ignore[arg-type]  # ty: ignore[invalid-argument-type]
    assert events == []


def test_fcc_date_closed_sentinel_scrubbed_in_structured_fields_and_kept_in_raw_json():
    from spicy_regs.transforms.government_source_shapes import map_subject

    # 1. fcc_proceedings keeps raw sentinel verbatim in _shape_proceeding, normalizes to None in map_subject
    #    (including leading/trailing whitespace).
    for sentinel in ("2099-12-31T23:59:59.999Z", " 2099-12-31T23:59:59.999Z "):
        proc_row = _shape_proceeding({**_RAW_PROCEEDING, "date_closed": sentinel})
        assert proc_row["date_closed"] == sentinel
        assert map_subject("fcc_proceedings", proc_row)["date_closed"] is None

    real_proc = _shape_proceeding({**_RAW_PROCEEDING, "date_closed": "2026-09-09T00:00:00Z"})
    assert map_subject("fcc_proceedings", real_proc)["date_closed"] == "2026-09-09T00:00:00Z"

    # 2. fcc_filings preserves raw sentinel verbatim in native_fields_json while scrubbing proceedings[].date_closed.
    raw_filing = {
        **_RAW_FILING,
        "proceedings": [
            {"name": "17-108", "id_proceeding": 301759, "date_closed": "2099-12-31T23:59:59.999Z"},
            {"name": "23-320", "id_proceeding": 9001, "date_closed": "2026-09-09T00:00:00Z"},
            None,
        ],
    }
    shaped_filing = _shape_filing(raw_filing)
    raw_native = json.loads(shaped_filing["native_fields_json"])
    assert raw_native["proceedings"][0]["date_closed"] == "2099-12-31T23:59:59.999Z"
    subject_filing = map_subject("fcc_filings", shaped_filing)
    assert subject_filing["proceedings"][0]["date_closed"] is None
    assert subject_filing["proceedings"][1]["date_closed"] == "2026-09-09T00:00:00Z"
    assert subject_filing["proceedings"][2] is None


@pytest.mark.parametrize("flag", [1, True, "1", "true", "True"])
def test_only_express_text_redacts_contacts_and_preserves_public_agency_details(flag):
    official = "45 L Street NE, 445 12th Street SW, public@fcc.gov and contact@agency.gov"
    text = ("I support 47 CFR § 1.2. Email sample+tag@example.invalid or call +1 (202) 555-0101. "
            "Mail to 123 Example Avenue, Apt 6. " + official)
    assert _shape_filing({"express_comment": flag, "text_data": text})["text_data"] == (
        "I support 47 CFR § 1.2. Email [redacted] or call [redacted]. Mail to [redacted]. " + official
    )
    for other in (0, False, "0", "false", None):
        assert _shape_filing({"express_comment": other, "text_data": text})["text_data"] == text


def test_a_nearby_number_cannot_swallow_prose_or_fcc_headquarters():
    prefix = "I use 5G in a different way. Cite 47 CFR 1.2 at 45 L St. N.E. or 445 12th Street, SW. "
    text = prefix + "I have 5 devices. I live at 123-45 West 10th St, Apt #6."
    assert _shape_filing({"express_comment": True, "text_data": text})["text_data"] == (
        prefix + "I have 5 devices. I live at [redacted]."
    )


@pytest.mark.parametrize("text", [
    "1000000000 dollars",
    "Filing ID 1012345678",
    "In 2024 the Supreme Court ruled on Chevron",
    "In 1996 the Telecommunications Act paved the way for broadband",
    "FCC 20-123 Order took place yesterday",
    "2026 when the Court",
    "2021 federal court",
    "1996 telecom act is way",
    "23 recognizes that any activity that takes place",
    "40 years because there is no other way",
    "5G on a lightpole across the street",
    "500 feet from the road",
    "8 mile up the road",
    "10 people on my road",
    "2 mile off the main rd",
])
def test_express_text_preserves_prose_amounts_and_filing_ids(text):
    assert _shape_filing({"express_comment": True, "text_data": text})["text_data"] == text


@pytest.mark.parametrize("contact", [
    "123 Main St", "742 Evergreen Terrace", "4500 Oakwood Drive", "1600 Oak Lane",
    "(202)555-0101", "202-555-0101", "+1 202 555 0101 ext. 12",
])
def test_express_text_still_masks_formatted_contacts(contact):
    text = f"Contact me at {contact}."
    assert _shape_filing({"express_comment": True, "text_data": text})["text_data"] == "Contact me at [redacted]."


def test_long_express_text_without_contact_matches_is_unchanged():
    text = "a" * 250_000 + "@" + "b" * 250_000 + " 123 Example" * 10_000
    assert _shape_filing({"express_comment": 1, "text_data": text})["text_data"] == text


def test_fcc_existing_express_filings_are_redacted_even_without_fresh_rows(tmp_path, monkeypatch):
    import importlib
    import pyarrow as pa
    import pyarrow.parquet as pq

    fcc = importlib.import_module("spicy_regs.transforms.build_fcc_ecfs")
    text = "Call 202.555.0123 or write sample@example.invalid and fixture+fcc@hot\x00mail.com"
    rows = [
        fcc.map_subject("fcc_filings", _shape_filing({"id_submission": str(i), "express_comment": i}),
                        generation_id="old") | {"text_data": text}
        for i in (0, 1)
    ]
    prior = tmp_path / "_fcc_filings_prior.parquet"
    pq.write_table(pa.Table.from_pylist(rows, schema=fcc.SUBJECT_SCHEMAS["fcc_filings"]), prior)
    monkeypatch.setattr(fcc, "_fetch_fcc", lambda *args, **kwargs: (row for row in ()))
    result = pq.read_table(fcc.build_fcc_filings(tmp_path)).to_pylist()
    assert [row["text_data"] for row in result] == [
        "Call 202.555.0123 or write sample@example.invalid and [redacted]",
        "Call [redacted] or write [redacted] and [redacted]",
    ]


def test_fcc_proceedings_null_out_of_range_years_only_in_public_dates():
    from spicy_regs.transforms.government_source_shapes import map_subject

    raw = _shape_proceeding({**_RAW_PROCEEDING, "date_closed": "3000-04-21", "date_nprm": "2098-12-31",
                             "date_proceeding_created": "0000-12-30", "date_reporting_and_order": "1008-07-14"})
    result = map_subject("fcc_proceedings", raw)
    assert result["date_closed"] is None and result["date_nprm"] == "2098-12-31"
    assert result["date_created"] is result["date_reporting_and_order"] is None
    assert raw["date_closed"] == "3000-04-21"



def test_fcc_prior_proceedings_keep_nested_values_except_invalid_close_dates(tmp_path, monkeypatch):
    import importlib
    import pyarrow as pa
    import pyarrow.parquet as pq

    fcc = importlib.import_module("spicy_regs.transforms.build_fcc_ecfs")
    schema = fcc.SUBJECT_SCHEMAS["fcc_filings"]
    fields = schema.field("proceedings").type.value_type
    record = {field.name: f"kept-{field.name}" for field in fields}
    valid = [{"date_closed": "1900-01-01"}, None, {"date_closed": "2098-12-31T23:59:59Z"}]
    dates = ["2099-12-31", "2100-01-31", "0000-12-30", "1008-07-14", "2099 "]
    proceedings = [record | {"date_closed": value} for value in dates] + valid
    raw = [dict(id_submission=str(i), express_comment=False, proceedings=value, generation_id="prior")
           for i, value in enumerate((None, [], proceedings))]
    prior = tmp_path / "_fcc_filings_prior.parquet"
    held = pa.Table.from_pylist(raw, schema=schema)
    pq.write_table(held, prior)
    monkeypatch.setattr(fcc, "_fetch_fcc", lambda *args, **kwargs: (row for row in ()))
    merged = pq.read_table(fcc.build_fcc_filings(tmp_path, generation_id="new"))
    expected = [row | {"generation_id": "new"} for row in held.to_pylist()]
    for i in range(len(dates)):
        expected[2]["proceedings"][i]["date_closed"] = None
    assert merged.to_pylist() == expected


@pytest.mark.parametrize("express", [True, False, None])
def test_fcc_masks_consumer_mail_and_removes_nuls_for_all_filings(express):
    text = "Re\x00ply fixture+fcc@gma\x00il.com or public@fcc.gov"
    row = _shape_filing({"express_comment": express, "text_data": text})
    assert row["text_data"] == "Reply [redacted] or public@fcc.gov"
