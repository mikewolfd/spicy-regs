"""Verify Census-canonical 4-character ``cd_geoid`` exposure in ``member_terms.parquet`` (ss-u1aa Part 2)."""

from __future__ import annotations

import json
from pathlib import Path

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from spicy_docs.sources.legislators import (
    LEGISLATORS_CURRENT_URL,
    LEGISLATORS_HISTORICAL_URL,
    LegislatorsAcquirer,
    LegislatorsBudget,
)

from spicy_regs.congress_subjects import subject_schema
from spicy_regs.congress_tables import as_builder_input, to_public
from spicy_regs.transforms.build_members import build_members


def _legislator(bioguide: str, first: str, last: str, terms: list[dict], *, lis: str | None = None) -> dict:
    ids: dict[str, str] = {"bioguide": bioguide}
    if lis is not None:
        ids["lis"] = lis
    return {
        "id": ids,
        "name": {"first": first, "last": last},
        "terms": terms,
    }


def _mock_acquirer(current: list[dict], historical: list[dict]) -> LegislatorsAcquirer:
    payloads = {
        LEGISLATORS_CURRENT_URL: json.dumps(current).encode("utf-8"),
        LEGISLATORS_HISTORICAL_URL: json.dumps(historical).encode("utf-8"),
    }

    def handler(request: httpx.Request) -> httpx.Response:
        body = payloads[str(request.url)]
        return httpx.Response(200, headers={"content-type": "application/json"}, stream=httpx.ByteStream(body))

    budget = LegislatorsBudget(
        max_requests=4, max_bytes=1024 * 1024, timeout_seconds=10.0, min_request_interval_seconds=0.0
    )
    return LegislatorsAcquirer(budget=budget, transport=httpx.MockTransport(handler))


def test_member_terms_emits_census_canonical_cd_geoid_and_null_for_senate(tmp_path: Path):
    """End-to-end build_members -> to_public emits SSDD (00 at-large, 98 nonvoting) and NULL for Senate."""
    current = [
        _legislator(
            "A000001", "AtLarge", "Alaska",
            [{"type": "rep", "start": "2025-01-03", "end": "2027-01-03", "state": "AK", "district": 0, "party": "Republican"}],
        ),
        _legislator(
            "W000001", "AtLarge", "Wyoming",
            [{"type": "rep", "start": "2025-01-03", "end": "2027-01-03", "state": "WY", "district": 0, "party": "Republican"}],
        ),
        _legislator(
            "C000012", "Standard", "California",
            [{"type": "rep", "start": "2025-01-03", "end": "2027-01-03", "state": "CA", "district": 12, "party": "Democrat"}],
        ),
        _legislator(
            "D000098", "Delegate", "District",
            [{"type": "rep", "start": "2025-01-03", "end": "2027-01-03", "state": "DC", "district": 0, "party": "Democrat"}],
        ),
        _legislator(
            "P000098", "Resident", "PuertoRico",
            [{"type": "rep", "start": "2025-01-03", "end": "2029-01-03", "state": "PR", "district": 0, "party": "Republican"}],
        ),
        _legislator(
            "S000001", "Senator", "California",
            [{"type": "sen", "start": "2025-01-03", "end": "2031-01-03", "state": "CA", "party": "Democrat"}],
            lis="S999",
        ),
    ]
    historical = [
        _legislator(
            "M000001", "Historical", "Montana",
            [{"type": "rep", "start": "2011-01-05", "end": "2013-01-03", "state": "MT", "district": 0, "party": "Republican"}],
        ),
    ]
    acquirer = _mock_acquirer(current, historical)
    builder_dir = tmp_path / "builder"
    builder_dir.mkdir()
    build_members(builder_dir, acquirer=acquirer, download_prior=lambda *_: False)

    public_terms = tmp_path / "public" / "member_terms.parquet"
    left_out, shown = to_public("member_terms", builder_dir / "member_terms.parquet", public_terms)
    assert (left_out, shown) == (0, [])

    table = pq.read_table(public_terms)
    assert table.schema.equals(subject_schema("member_terms"))
    cd_field = table.schema.field("cd_geoid")
    assert cd_field.type == pa.string() and cd_field.nullable is True

    by_bioguide = {row["bioguide_id"]: row["cd_geoid"] for row in table.to_pylist()}
    assert by_bioguide == {
        "A000001": "0200",  # AK at-large -> 02 + 00
        "W000001": "5600",  # WY at-large -> 56 + 00
        "C000012": "0612",  # CA-12 -> 06 + 12
        "D000098": "1198",  # DC nonvoting delegate -> 11 + 98
        "P000098": "7298",  # PR resident commissioner -> 72 + 98
        "S000001": None,    # Senate -> NULL
        "M000001": "3000",  # MT at-large (112th Congress) -> 30 + 00
    }


def test_pre_cd_geoid_published_member_terms_reads_back_cleanly(tmp_path: Path):
    """A published member_terms.parquet predating cd_geoid still restores as builder input with cd_geoid=NULL."""
    full_schema = subject_schema("member_terms")
    prior_schema = full_schema.remove(full_schema.get_field_index("cd_geoid"))
    prior_path = tmp_path / "prior_member_terms.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "bioguide_id": "A000001",
                    "term_index": 0,
                    "term_type": "rep",
                    "term_start": "2023-01-03",
                    "term_end": "2025-01-03",
                    "term_state": "AK",
                    "term_party": "Republican",
                    "term_district": "0",
                    "observed_at": "2026-11-11T00:00:00Z",
                    "party_affiliations_state": "absent",
                }
            ],
            schema=prior_schema,
        ),
        prior_path,
    )
    restored = as_builder_input("member_terms", [prior_path], tmp_path / "restored.parquet")
    rows = pq.read_table(restored).to_pylist()
    assert len(rows) == 1
    assert rows[0]["bioguide_id"] == "A000001"
    assert rows[0]["cd_geoid"] is None


@pytest.mark.parametrize("path", ["data_dictionary/catalog.json", "data_dictionary/odcs/families/members.odcs.json"])
def test_member_terms_cd_geoid_documented_accurately(path: str):
    root = Path(__file__).parents[1]
    text = (root / path).read_text(encoding="utf-8")
    assert '"cd_geoid"' in text
    assert "Always NULL" not in text
