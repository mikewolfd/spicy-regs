"""Hermetic tests for the SAM.gov entity ingest (no network).

Covers the pieces with real logic: the raw-entity -> published-schema mapping
(``_shape``), the API-key resolution fallback chain, missing-credential refusal, the bulk
*extract* path (trigger -> download-URL discovery -> defensive file parse, with
``registrationDate`` year-windowing and ``max_records`` bounding), and the
*partition* path's adaptive date-window subdivision + paginated walk. The fixture
below is a trimmed but faithful copy of a real ``entityData[]`` record from the v4
``/entities`` response.
"""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pytest

from spicy_docs.sources.sam_extract import SamExtractError
from spicy_regs.transforms.build_sam_entities import (
    COLUMNS,
    SAM_API_KEY_ENV_VARS,
    _iter_sam_entities,
    _resolve_sam_api_key,
    _shape,
)

_RAW_ENTITY = {
    "entityRegistration": {
        "samRegistered": "Yes",
        "ueiSAM": "TXBDHEGXWKD6",
        "cageCode": "9ABC1",
        "legalBusinessName": "Imperial Law Associates Pvt. Ltd.",
        "dbaName": "Imperial Law",
        "purposeOfRegistrationDesc": "Federal Assistance Awards",
        "registrationStatus": "Active",
        "registrationDate": "2026-07-17",
        "registrationExpirationDate": "2027-07-17",
        "exclusionStatusFlag": "N",
    },
    "coreData": {
        "entityInformation": {"entityURL": "www.lawimperial.com"},
        "physicalAddress": {
            "city": "Kathmandu",
            "stateOrProvinceCode": "NY",
            "zipCode": "44600",
            "countryCode": "NPL",
        },
        "congressionalDistrict": "12",
        "generalInformation": {
            "entityStructureDesc": "Corporate Entity (Not Tax Exempt)",
            "entityTypeDesc": "Business or Organization",
            "profitStructureDesc": "For Profit Organization",
        },
    },
    "assertions": {"goodsAndServices": {"primaryNaics": "541110"}},
}


def test_shape_produces_exact_schema():
    row = _shape(_RAW_ENTITY)
    # Every published column present, and nothing extra (19-column schema).
    assert set(row) == set(COLUMNS)
    assert len(COLUMNS) == 19


def test_the_merge_keeps_every_registration_of_one_entity(tmp_path):
    """An entity registers once per EFT indicator; the merge keys on both, the fresh row winning."""
    import duckdb
    import pyarrow as pa
    import pyarrow.parquet as pq

    from spicy_regs.transforms.table_merge import merge_local_prior

    def rows(*specs):
        return pa.Table.from_pylist(
            [
                {c: None for c in COLUMNS} | {"uei": u, "entity_eft_indicator": e, "legal_business_name": n}
                for u, e, n in specs
            ],
            schema=pa.schema([(c, pa.string()) for c in COLUMNS]),
        )

    pq.write_table(
        rows(("A", None, "old"), ("A", "0001", "kept"), ("B", None, "prior only")), tmp_path / "prior.parquet"
    )
    pq.write_table(rows(("A", None, "new"), ("A", "0002", "added")), tmp_path / "new.parquet")
    merge_local_prior(
        duckdb.connect(),
        columns=COLUMNS,
        identity=("uei", "entity_eft_indicator"),
        order_by="uei, entity_eft_indicator",
        prior_file=tmp_path / "prior.parquet",
        new_file=tmp_path / "new.parquet",
        out_file=tmp_path / "out.parquet",
    )
    got = [
        (r["uei"], r["entity_eft_indicator"], r["legal_business_name"])
        for r in pq.read_table(tmp_path / "out.parquet").to_pylist()
    ]
    assert sorted(got, key=str) == sorted(
        [("A", None, "new"), ("A", "0001", "kept"), ("A", "0002", "added"), ("B", None, "prior only")], key=str
    )



def _registration(uei: str, registered: str | None) -> dict:
    return {"entityRegistration": {**_RAW_ENTITY["entityRegistration"], "ueiSAM": uei, "entityEFTIndicator": None,
                                   "registrationDate": registered}}


def _published(tmp_path, *registrations) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq

    table = pa.Table.from_pylist([_shape(r) for r in registrations], schema=pa.schema([(c, pa.string()) for c in COLUMNS]))
    pq.write_table(table, tmp_path / "_sam_prior.parquet")


@pytest.mark.parametrize("max_records", [None, 5])
def test_a_completed_extract_year_retires_what_it_no_longer_holds(tmp_path, monkeypatch, max_records):
    """2002 no longer holds B (expired); 2010 was not re-read and a dateless row is outside every year."""
    import json

    import pyarrow.parquet as pq
    from spicy_docs.sources import sam_extract

    from spicy_regs.source_evidence import CaptureEvidence
    from spicy_regs.transforms.build_sam_entities import build_sam_entities

    class Extract:
        superseded: list[dict] = []
        abandoned: list[dict] = []

        def __init__(self, **kwargs):
            assert kwargs["year"] == 2002

        def records(self):
            yield _registration("A", "2002-03-04")

    monkeypatch.setattr(sam_extract, "SamBulkExtract", Extract)
    monkeypatch.setenv("SAM_API_KEY", "sam-test-credential-which-is-not-source-data")
    _published(tmp_path, _registration("A", "2002-03-04"), _registration("B", "2002-05-06"),
               _registration("C", "2010-01-02"), _registration("D", None))
    evidence = CaptureEvidence(tmp_path / "audit", "sam-entities")
    out = build_sam_entities(tmp_path, evidence=evidence, since_year=2002, until_year=2002, max_records=max_records)

    held = sorted(row["uei"] for row in pq.read_table(out).to_pylist())
    journal = [json.loads(line) for line in (evidence.artifact_dir / "journal.jsonl").read_text().splitlines()]
    retired = [event for event in journal if event["event"] == "rows-retired"]
    if max_records is None:
        assert held == ["A", "C", "D"]
        [event] = retired
        assert (event["table"], event["key"], event["rows"]) == ("sam_entities", ["uei", "entity_eft_indicator"],
                                                                 [["B", None]])
        assert event["scope"] == {"registration_date_years": [2002]} and event["reason"]
    else:  # a bounded run may have stopped inside the year, so it retires nothing
        assert held == ["A", "B", "C", "D"] and retired == []

def test_shape_maps_nested_fields():
    row = _shape(_RAW_ENTITY)
    assert row["uei"] == "TXBDHEGXWKD6"
    assert row["cage_code"] == "9ABC1"
    assert row["legal_business_name"] == "Imperial Law Associates Pvt. Ltd."
    assert row["dba_name"] == "Imperial Law"
    # coreData.generalInformation.*
    assert row["entity_structure_desc"] == "Corporate Entity (Not Tax Exempt)"
    assert row["entity_type_desc"] == "Business or Organization"
    assert row["profit_structure_desc"] == "For Profit Organization"
    # coreData.physicalAddress.*
    assert row["state"] == "NY"
    assert row["city"] == "Kathmandu"
    assert row["zip_code"] == "44600"
    # scalars coerced to str
    assert row["congressional_district"] == "12"
    assert row["primary_naics"] == "541110"
    # entityRegistration.*
    assert row["registration_status"] == "Active"
    assert row["registration_date"] == "2026-07-17"
    assert row["registration_expiration_date"] == "2027-07-17"
    assert row["exclusion_status_flag"] == "N"
    assert row["purpose_of_registration_desc"] == "Federal Assistance Awards"
    # coreData.entityInformation.entityURL
    assert row["entity_url"] == "www.lawimperial.com"


@pytest.mark.parametrize(
    "country, zipcode, expected",
    [
        ("USA", "2110", "02110"),
        (" usa ", " 2110 ", "02110"),
        ("USA", "02110", "02110"),
        ("USA", "A123", "A123"),
        ("AUS", "2110", "2110"),
        (840, "2110", "2110"),
        (None, "2110", "2110"),
        ("USA", None, None),
    ],
)
def test_zip_padding_requires_four_digits_and_us_country(country, zipcode, expected):
    address = {"zipCode": zipcode, "countryCode": country}
    doc = {**_RAW_ENTITY, "coreData": {"physicalAddress": address}}
    assert _shape(doc)["zip_code"] == expected
    assert address["zipCode"] == zipcode


def test_public_v2_keeps_country_for_zip_normalization():
    from spicy_regs.transforms import sam_public_v2 as public

    fields = [""] * public._MIN_COLUMNS
    fields[0], fields[5], fields[19], fields[21] = "PUBV2TEST001", "A", "2110", "USA"
    doc, _ = public._parse_record_line("|".join(fields) + "|!end", expected_columns=None)
    assert _shape(doc)["zip_code"] == "02110"


def test_shape_handles_missing_nested_objects():
    # A registration with no coreData / assertions still yields a UEI-keyed row.
    row = _shape({"entityRegistration": {"ueiSAM": "ABC123456789"}})
    assert row["uei"] == "ABC123456789"
    assert row["state"] is None
    assert row["primary_naics"] is None
    assert row["entity_url"] is None
    assert row["entity_structure_desc"] is None
    with pytest.raises(SamExtractError, match="ueiSAM"):
        _shape({})


def test_shape_coerces_int_scalars_to_str():
    row = _shape(
        {
            **{"entityRegistration": {"ueiSAM": "A"}},
            "assertions": {"goodsAndServices": {"primaryNaics": 541110}},
            "coreData": {"congressionalDistrict": 3},
        }
    )
    assert row["primary_naics"] == "541110"
    assert row["congressional_district"] == "3"


# -- API-key resolution ------------------------------------------------------


def test_resolve_api_key_prefers_sam_specific_key(monkeypatch):
    # SAM.gov needs a SAM-authorized key, so SAM_API_KEY must win over the
    # generic api.data.gov key (which 404s on SAM) when both are set.
    for var in SAM_API_KEY_ENV_VARS:
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv("DATA_GOV_API_KEY", "data-gov-key")
    monkeypatch.setenv("SAM_API_KEY", "sam-key")
    assert _resolve_sam_api_key() == "sam-key"


def test_api_key_env_var_precedence_order():
    # Explicit contract: SAM-specific first, generic data.gov next, regs last.
    assert SAM_API_KEY_ENV_VARS == ("SAM_API_KEY", "API_GOV", "DATA_GOV_API_KEY", "REGULATIONS_GOV_API_KEY")


def test_resolve_api_key_falls_back_in_order(monkeypatch):
    for var in SAM_API_KEY_ENV_VARS:
        monkeypatch.delenv(var, raising=False)
    # Only the last one set — the fallback chain should still find it.
    monkeypatch.setenv("REGULATIONS_GOV_API_KEY", "regs-key")
    assert _resolve_sam_api_key() == "regs-key"


def test_resolve_api_key_refuses_when_unset(monkeypatch):
    for var in SAM_API_KEY_ENV_VARS:
        monkeypatch.delenv(var, raising=False)
    with pytest.raises(SamExtractError, match="SAM-authorized"):
        _resolve_sam_api_key()


def test_fetch_refuses_without_key(monkeypatch):
    for var in SAM_API_KEY_ENV_VARS:
        monkeypatch.delenv(var, raising=False)
    with pytest.raises(SamExtractError, match="SAM-authorized"):
        list(
            _iter_sam_entities(
                mode="extract",
                registration_status="A",
                since_year=2026,
                until_year=2026,
                year_windows=True,
                max_records=1,
            )
        )


def test_fetch_rejects_unknown_mode(monkeypatch):
    for var in SAM_API_KEY_ENV_VARS:
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv("SAM_API_KEY", "k")
    with pytest.raises(ValueError, match="mode must be"):
        list(
            _iter_sam_entities(
                mode="bogus",
                registration_status="A",
                since_year=2026,
                until_year=2026,
                year_windows=True,
                max_records=1,
            )
        )


def test_the_extract_waits_past_the_measured_generation_and_inside_the_job(monkeypatch):
    """Room for two stalled 50-minute triggers and the slowest file; the reader must refuse before the job is cancelled."""
    import yaml
    from spicy_docs.sources import sam_extract

    from spicy_regs.transforms.build_sam_entities import EXTRACT_MAX_WAIT

    made = []

    class Recorded:
        superseded: list[dict] = []
        abandoned: list[dict] = []

        def __init__(self, **kwargs):
            made.append(kwargs)

        def records(self):
            return iter(())

    monkeypatch.setattr(sam_extract, "SamBulkExtract", Recorded)
    monkeypatch.setenv("SAM_API_KEY", "k")
    list(
        _iter_sam_entities(
            mode="extract",
            registration_status="A",
            since_year=2026,
            until_year=2026,
            year_windows=True,
            max_records=None,
        )
    )
    [wait] = [kwargs["max_wait"] for kwargs in made]
    assert EXTRACT_MAX_WAIT - 1 < wait <= EXTRACT_MAX_WAIT
    workflow = Path(__file__).resolve().parents[1] / ".github/workflows/rollup-sam-entities.yml"
    job_minutes = yaml.safe_load(workflow.read_text())["jobs"]["run"]["with"]["timeout_minutes"]
    assert 2 * sam_extract.EXTRACT_ATTEMPT_WAIT + 46 * 60 < EXTRACT_MAX_WAIT <= (job_minutes - 10) * 60


def test_each_abandoned_trigger_is_journaled_even_when_the_year_is_then_refused(monkeypatch, tmp_path):
    """A stalled job and a slow file look alike in a CI log; the journal keeps the abandoned tokens."""
    import json

    from spicy_docs.sources import sam_extract

    from spicy_regs.source_evidence import CaptureEvidence

    stalled = {"attempt": 1, "token": "Tok1", "triggered_at": "2026-09-26T07:32:40+00:00",
               "last_poll": "HTTP 400", "waited_seconds": 3000}

    class Stalls:
        superseded: list[dict] = []

        def __init__(self, **kwargs):
            self.abandoned: list[dict] = []

        def records(self):
            self.abandoned.append(stalled)
            raise SamExtractError("SAM extract did not finish within its 9000 s wait; last poll: HTTP 400")
            yield  # a generator, like the reader

    monkeypatch.setattr(sam_extract, "SamBulkExtract", Stalls)
    monkeypatch.setenv("SAM_API_KEY", "fixture-key-0123456789")  # the journal scrubs the key
    evidence = CaptureEvidence(tmp_path, "sam-entities")
    with pytest.raises(SamExtractError, match="did not finish"):
        list(_iter_sam_entities(mode="extract", registration_status="A", since_year=2026, until_year=2026,
                                year_windows=True, max_records=None, evidence=evidence))
    journal = [json.loads(line) for line in (evidence.artifact_dir / "journal.jsonl").read_text().splitlines()]
    [event] = [e for e in journal if e["event"] == "sam-extract-abandoned"]
    assert event["stage"] == "sam-extract:2026" and {k: event[k] for k in stalled} == stalled

def test_a_multi_year_run_shares_one_wait_and_refuses_the_year_it_cannot_reach(monkeypatch, tmp_path):
    """The years share the run's wait: a year with none left is refused before its trigger, and nothing is published.

    The refusal escapes the rollup CLI, so ``run-rollup-sam-entities`` exits 1.
    """
    import importlib
    import time

    from spicy_docs.sources import sam_extract

    from spicy_regs.pipelines.rollups import base
    from spicy_regs.pipelines.rollups import sam_entities as rollup
    from spicy_regs.sources import publication

    build = importlib.import_module("spicy_regs.transforms.build_sam_entities")
    triggered = []

    class SpendsTheWait:
        superseded: list[dict] = []
        abandoned: list[dict] = []

        def __init__(self, **kwargs):
            triggered.append(kwargs)

        def records(self):
            time.sleep(0.2)  # the first year outlasts the whole budget below
            yield _RAW_ENTITY

    published = []
    monkeypatch.setattr(sam_extract, "SamBulkExtract", SpendsTheWait)
    monkeypatch.setattr(build, "EXTRACT_MAX_WAIT", 0.1)
    monkeypatch.setattr(build.r2, "download", lambda *_: False)
    monkeypatch.setattr(publication, "publish_generation", lambda *args, **kwargs: published.append(args))
    monkeypatch.setattr(base, "load_dotenv", lambda *args, **kwargs: None)
    monkeypatch.setenv("SAM_API_KEY", "k")
    monkeypatch.setenv("SAM_SINCE_YEAR", "2025")
    monkeypatch.setenv("SAM_UNTIL_YEAR", "2026")

    with pytest.raises(SamExtractError, match="spent before year 2026"):
        rollup.app(["--output-dir", str(tmp_path), "--no-skip-upload"])

    assert [kwargs["year"] for kwargs in triggered] == [2025]
    assert 0 < triggered[0]["max_wait"] <= 0.1
    assert published == []
    assert not (tmp_path / build.OUTPUT).exists() and not (tmp_path / "generations").exists()


# -- date literals -----------------------------------------------------------


# -- rollup: bounded rotation + env overrides --------------------------------


def test_the_rotation_rereads_the_current_year_every_other_day_and_cycles_the_older_years():
    from spicy_regs.pipelines.rollups.sam_entities import _MIN_REGISTRATION_YEAR, _rotating_year

    today = date(2026, 7, 18)
    days = [date.fromordinal(today.toordinal() + d) for d in range(2 * (today.year - _MIN_REGISTRATION_YEAR))]
    picked = [_rotating_year(day) for day in days]
    assert all(year == today.year for day, year in zip(days, picked) if day.toordinal() % 2 == 0)
    older = [year for day, year in zip(days, picked) if day.toordinal() % 2]
    assert sorted(older) == list(range(_MIN_REGISTRATION_YEAR, today.year))  # each older year exactly once


def test_int_env_parses_blank_and_bad_values(monkeypatch):
    from spicy_regs.env_values import int_env as _int_env

    monkeypatch.delenv("SAM_MAX_RECORDS", raising=False)
    assert _int_env("SAM_MAX_RECORDS") is None
    monkeypatch.setenv("SAM_MAX_RECORDS", "  ")
    assert _int_env("SAM_MAX_RECORDS") is None
    monkeypatch.setenv("SAM_MAX_RECORDS", "not-a-number")
    with pytest.raises(ValueError, match="SAM_MAX_RECORDS"):
        _int_env("SAM_MAX_RECORDS")
    monkeypatch.setenv("SAM_MAX_RECORDS", "25000")
    assert _int_env("SAM_MAX_RECORDS") == 25000


def test_rollup_build_defaults_to_rotating_single_year(monkeypatch):
    """With no env overrides the scheduled build fetches one rotating year window."""
    from spicy_regs.pipelines.rollups import sam_entities as rollup

    for var in ("SAM_INGEST_MODE", "SAM_SINCE_YEAR", "SAM_UNTIL_YEAR", "SAM_MAX_RECORDS"):
        monkeypatch.delenv(var, raising=False)
    captured: dict = {}

    def fake_build(output_dir, **kwargs):
        captured.update(kwargs)
        return output_dir / "sam_entities.parquet"

    monkeypatch.setattr(rollup, "build_sam_entities", fake_build)
    rollup.SamEntitiesRollup().build(Path("/tmp/out"))
    assert captured["mode"] == "extract"
    assert captured["since_year"] == captured["until_year"]  # a single year window
    assert captured["max_records"] is None


def test_rollup_build_honours_explicit_range(monkeypatch, tmp_path):
    from spicy_regs.pipelines.rollups import sam_entities as rollup

    monkeypatch.setenv("SAM_SINCE_YEAR", "2000")
    monkeypatch.setenv("SAM_UNTIL_YEAR", "2026")
    monkeypatch.setenv("SAM_MAX_RECORDS", "0")  # blank/0 -> unbounded
    monkeypatch.setenv("SAM_INGEST_MODE", "partition")
    captured: dict = {}

    def fake_build(output_dir, **kwargs):
        captured.update(kwargs)
        return output_dir / "sam_entities.parquet"

    monkeypatch.setattr(rollup, "build_sam_entities", fake_build)
    pipeline = rollup.SamEntitiesRollup()
    pipeline.build(tmp_path)
    assert captured == {"mode": "partition", "since_year": 2000, "until_year": 2026, "max_records": None, "evidence": None}


@pytest.mark.parametrize(
    ("raw_url", "expected"),
    [
        ("https://www.acme.com", "https://www.acme.com"),
        ("http://acme.gov/about", "http://acme.gov/about"),
        ("www.lawimperial.com", "www.lawimperial.com"),
        ("https://www.youtube.com/@acme", "https://www.youtube.com/@acme"),
        ("  https://www.youtube.com/@acme  ", "https://www.youtube.com/@acme"),
        ("\thttps://www.acme.com\t", "https://www.acme.com"),
        ("http://[none]", "http://[none]"),
        ("https://[www.acme.com]", "https://[www.acme.com]"),
        ("http://[N/A]", "http://[N/A]"),
        ("http://www.acme.com]", "http://www.acme.com]"),
        ("https://acme[.com]", "https://acme[.com]"),
        ("mailto:contact@example.com", None),
        ("MAILTO:USER@EXAMPLE.ORG", None),
        ("\tmailto:localuser", None),
        ("://foo@bar", None),
        ("foo@bar://baz", None),
        ("alice@example.com", None),
        ("  bob.smith@agency.gov  ", None),
        ("https://user@example.com", None),
        ("https://user:pass@example.com/login", None),
        ("https://example.com/?email=info@example.com", None),
        ("www.info@example.com", None),
        ("", None),
        ("   ", None),
        ("\t", None),
        ("\n", None),
        (None, None),
    ],
)
def test_clean_entity_url_scrubs_emails_and_matches_duckdb_sql(raw_url, expected):
    import duckdb

    from spicy_regs.transforms.build_sam_entities import clean_entity_url, clean_entity_url_sql

    assert clean_entity_url(raw_url) == expected
    shaped = _shape(
        {
            "entityRegistration": {"ueiSAM": "TXBDHEGXWKD6"},
            "coreData": {"entityInformation": {"entityURL": raw_url}},
        }
    )
    assert shaped["entity_url"] == expected
    con = duckdb.connect()
    try:
        sql_row = con.execute(
            f"SELECT {clean_entity_url_sql('v')} FROM (SELECT CAST(? AS VARCHAR) AS v)", [raw_url]
        ).fetchone()
    finally:
        con.close()
    assert sql_row is not None
    assert sql_row[0] == expected


def test_build_sam_entities_merge_scrubs_prior_entity_url_emails(tmp_path, monkeypatch):
    import pyarrow.parquet as pq
    from spicy_docs.sources import sam_extract

    from spicy_regs.transforms.build_sam_entities import build_sam_entities

    class Extract:
        superseded: list[dict] = []
        abandoned: list[dict] = []

        def __init__(self, **kwargs):
            pass

        def records(self):
            yield _registration("FRESH0000001", "2026-03-01")

    monkeypatch.setattr(sam_extract, "SamBulkExtract", Extract)
    monkeypatch.setenv("SAM_API_KEY", "sam-test-key")
    prior_rows = [
        {
            **{c: None for c in COLUMNS},
            "uei": uei,
            "registration_date": "1949-01-01" if uei == "EMAIL0000001" else "2020-01-01",
            "entity_url": url,
        }
        for uei, url in (
            ("EMAIL0000001", "contact@example.com"),
            ("MAILTO000001", "mailto:ops@example.org"),
            ("USERINFO0001", "https://user@example.com"),
            ("VALID0000001", "https://www.acme.com"),
            ("HANDLE000001", "https://www.youtube.com/@acme"),
        )
    ]
    import pyarrow as pa

    pq.write_table(
        pa.Table.from_pylist(prior_rows, schema=pa.schema([(c, pa.string()) for c in COLUMNS])),
        tmp_path / "_sam_prior.parquet",
    )
    out = build_sam_entities(tmp_path, since_year=2026, until_year=2026, max_records=None)
    got = {row["uei"]: row["entity_url"] for row in pq.read_table(out).to_pylist()}
    dates = {row["uei"]: row["registration_date"] for row in pq.read_table(out).to_pylist()}
    assert dates["EMAIL0000001"] is None and dates["VALID0000001"] == date(2020, 1, 1)
    assert got["EMAIL0000001"] is None
    assert got["MAILTO000001"] is None
    assert got["USERINFO0001"] is None
    assert got["VALID0000001"] == "https://www.acme.com"
    assert got["HANDLE000001"] == "https://www.youtube.com/@acme"


def test_sam_public_v2_parse_record_line_scrubs_entity_url_emails():
    from spicy_regs.transforms.sam_public_v2 import _COL_ENTITY_URL, _COL_EXTRACT_CODE, _COL_UEI, _MIN_COLUMNS, _parse_record_line

    def make_line(entity_url: str) -> str:
        fields = [""] * _MIN_COLUMNS
        fields[_COL_UEI] = "PUBV2TEST001"
        fields[_COL_EXTRACT_CODE] = "A"
        fields[_COL_ENTITY_URL] = entity_url
        return "|".join(fields) + "|!end"

    entity_email, _ = _parse_record_line(make_line("contact@example.org"), expected_columns=None)
    assert entity_email["coreData"]["entityInformation"]["entityURL"] is None
    entity_mailto, _ = _parse_record_line(make_line("mailto:contact@example.org"), expected_columns=None)
    assert entity_mailto["coreData"]["entityInformation"]["entityURL"] is None
    entity_valid, _ = _parse_record_line(make_line("https://www.acme.org"), expected_columns=None)
    assert entity_valid["coreData"]["entityInformation"]["entityURL"] == "https://www.acme.org"


@pytest.mark.parametrize("day", ["1949-01-01", "1968-01-01", "1996-01-01"])
def test_registration_history_floor_applies_to_dedup_and_output(day):
    from spicy_regs.transforms.build_sam_entities import _version_rank

    record = {"entityRegistration": {**_RAW_ENTITY["entityRegistration"], "registrationDate": day, "activationDate": day}}
    expected = day if day.startswith("1996") else None
    assert _shape(record)["registration_date"] == expected
    assert _version_rank(record)[1] == (expected or "")
    assert record["entityRegistration"]["registrationDate"] == day
