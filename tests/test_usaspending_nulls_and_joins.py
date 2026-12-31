"""Targeted regressions and planted negative controls for USAspending NULLs, ZIPs, FY bounds, and joins."""

from __future__ import annotations

import csv
import io
import json
import zipfile
from datetime import date
from pathlib import Path
from types import SimpleNamespace

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from scripts import check_table_joins as checker
from spicy_docs.sources.usaspending_awards import digest
from spicy_regs import table_joins
from spicy_regs.pipelines.usaspending_awards import discover
from spicy_regs.transforms.build_usaspending_awards import (
    MIN_FISCAL_YEAR,
    REDACTED_RECIPIENT_NAME,
    ArchiveStream,
    _normalize_place_of_performance_cd,
    _normalize_postal_code,
    build_year,
    max_fiscal_year,
)


def _zip_csv(rows: list[dict[str, str]]) -> bytes:
    buf = io.StringIO(newline="")
    writer = csv.DictWriter(buf, fieldnames=list(rows[0]))
    writer.writeheader()
    writer.writerows(rows)
    out = io.BytesIO()
    with zipfile.ZipFile(out, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("records.csv", buf.getvalue())
    return out.getvalue()


def _selection(body: bytes, *, family: str, fiscal_year: int, agency_code: str = "073", agency_id: int = 73) -> dict:
    return {
        "schema": "usaspending-full-transactions/1",
        "snapshot_kind": "full",
        "agency_id": agency_id,
        "agency_code": agency_code,
        "fiscal_year": fiscal_year,
        "award_family": family,
        "archive": {
            "sha256": digest(body),
            "url": f"https://files.usaspending.gov/award_data_archive/FY{fiscal_year}_{agency_code}_{family}.zip",
            "updated_date": "2026-12-30",
        },
    }


def _assistance_row(**overrides: str) -> dict[str, str]:
    base = {
        "assistance_transaction_unique_key": "T1",
        "assistance_award_unique_key": "A1",
        "award_id_fain": "FAIN-1",
        "action_date": "2025-11-01",
        "action_date_fiscal_year": "2026",
        "federal_action_obligation": "100.00",
        "total_obligated_amount": "100.00",
        "total_outlayed_amount_for_overall_award": "",
        "awarding_agency_code": "073",
        "funding_agency_code": "",
        "last_modified_date": "2026-12-01",
        "recipient_uei": "",
        "recipient_name": "ACME CORP",
        "recipient_state_code": "MA",
        "recipient_country_code": "USA",
        "recipient_zip_code": "",
        "primary_place_of_performance_state_name": "MASSACHUSETTS",
        "prime_award_transaction_place_of_performance_cd_current": "",
        "naics_code": "",
        "modification_number": "0",
        "correction_delete_indicator_code": "",
        "record_type_code": "2",
        "assistance_type_code": "04",
        "business_types_code": "Q",
        "business_types_description": "FOR-PROFIT ORGANIZATION",
    }
    return {**base, **overrides}


def _subaward_row(**overrides: str) -> dict[str, str]:
    base = {
        "prime_award_unique_key": "A1",
        "prime_award_fain": "FAIN-1",
        "prime_award_awarding_agency_code": "073",
        "prime_award_funding_agency_code": "   ",
        "prime_awardee_uei": "",
        "prime_award_naics_code": "",
        "prime_award_amount": "100.00",
        "prime_award_total_outlayed_amount": "",
        "subaward_sam_report_id": "R-1",
        "subaward_number": "0001",
        "subaward_action_date": "2025-11-05",
        "subaward_action_date_fiscal_year": "2026",
        "subaward_amount": "25.00",
        "subawardee_uei": "   ",
        "subawardee_name": "SUB CORP",
        "subawardee_state_code": "NJ",
        "subawardee_country_code": "USA",
        "subawardee_zip_code": "7030",
        "subawardee_business_types": "For-Profit",
        "subaward_place_of_performance_cd_current": "",
    }
    return {**base, **overrides}


def test_blank_and_whitespace_csv_values_emit_sql_null_and_preserve_raw_cells(tmp_path: Path) -> None:
    tx_body = _zip_csv(
        [
            _assistance_row(
                recipient_uei="",
                recipient_zip_code="   ",
                naics_code="",
                correction_delete_indicator_code=" ",
                funding_agency_code="  ",
                prime_award_transaction_place_of_performance_cd_current="  ",
            ),
        ]
    )
    sub_body = _zip_csv([_subaward_row()])
    tx_sel = _selection(tx_body, family="assistance", fiscal_year=2026)
    sub_sel = _selection(sub_body, family="sub_assistance", fiscal_year=2026)
    streams = {tx_sel["archive"]["sha256"]: tx_body, sub_sel["archive"]["sha256"]: sub_body}

    def open_archive(sel: dict):
        from contextlib import nullcontext

        body = streams[sel["archive"]["sha256"]]
        return nullcontext(ArchiveStream(io.BytesIO(body), sel["archive"]["sha256"], sel["award_family"]))

    tx_path, awards_path, _, sub_path = build_year([tx_sel, sub_sel], tmp_path, open_archive=open_archive)
    tx = pq.read_table(tx_path).to_pylist()[0]
    for col in (
        "recipient_uei",
        "recipient_zip",
        "naics_code",
        "correction_delete_indicator_code",
        "funding_agency_code",
        "place_of_performance_cd",
    ):
        assert tx[col] is None, f"expected SQL NULL for {col}, got {tx[col]!r}"
    # Verbatim source JSON remains unmodified.
    assert json.loads(tx["raw_cells_json"])["recipient_uei"] == ""

    sub = pq.read_table(sub_path).to_pylist()[0]
    for col in (
        "subawardee_uei",
        "prime_awardee_uei",
        "funding_agency_code",
        "prime_award_naics_code",
        "place_of_performance_cd",
    ):
        assert sub[col] is None, f"expected SQL NULL for {col}, got {sub[col]!r}"
    assert sub["subawardee_zip"] == "07030"

    # Negative control via DuckDB: SQL COUNT(col) excludes NULLs (would count 1 if stored as "").
    with duckdb.connect() as db:
        assert db.execute(
            "SELECT count(recipient_uei), count(recipient_zip), count(naics_code) FROM read_parquet(?)",
            [str(tx_path)],
        ).fetchone() == (0, 0, 0)
        assert db.execute(
            "SELECT count(subawardee_uei) FROM read_parquet(?)",
            [str(sub_path)],
        ).fetchone() == (0,)
    assert pq.read_table(awards_path).to_pylist()[0]["recipient_uei"] is None


def test_summarize_distinguishes_missing_from_conflict_and_guards_redacted_zip(tmp_path: Path) -> None:
    rows = [
        # Award A1: T1 reports UEI + ZIP + NAICS; T2 has blanks (NULL) -> preserve valid values!
        _assistance_row(
            assistance_transaction_unique_key="T1",
            assistance_award_unique_key="A1",
            recipient_uei="UEI000000001",
            recipient_zip_code="2048",
            naics_code="541330",
            funding_agency_code="073",
        ),
        _assistance_row(
            assistance_transaction_unique_key="T2",
            assistance_award_unique_key="A1",
            recipient_uei="",
            recipient_zip_code="  ",
            naics_code="",
            funding_agency_code="",
            modification_number="1",
        ),
        # Award A2: genuine intra-award conflict on UEI and ZIP -> NULL on award summary!
        _assistance_row(
            assistance_transaction_unique_key="T3",
            assistance_award_unique_key="A2",
            award_id_fain="FAIN-2",
            recipient_uei="UEI000000002",
            recipient_zip_code="02048",
            naics_code="541511",
        ),
        _assistance_row(
            assistance_transaction_unique_key="T4",
            assistance_award_unique_key="A2",
            award_id_fain="FAIN-2",
            recipient_uei="UEI000000003",
            recipient_zip_code="02139",
            naics_code="541512",
            modification_number="1",
        ),
        # Award A3: mixed redacted + unredacted sibling -> fail-closed NULL recipient_zip on award summary!
        _assistance_row(
            assistance_transaction_unique_key="T5",
            assistance_award_unique_key="A3",
            award_id_fain="FAIN-3",
            recipient_name="EXAMPLE LLC",
            recipient_zip_code="02048",
        ),
        _assistance_row(
            assistance_transaction_unique_key="T6",
            assistance_award_unique_key="A3",
            award_id_fain="FAIN-3",
            recipient_name=REDACTED_RECIPIENT_NAME,
            recipient_zip_code="02048",
            modification_number="1",
        ),
        # Award A4: blank recipient_name (SQL NULL) + redacted sibling -> fail-closed NULL recipient_zip!
        _assistance_row(
            assistance_transaction_unique_key="T7",
            assistance_award_unique_key="A4",
            award_id_fain="FAIN-4",
            recipient_name="",
            recipient_zip_code="02048",
        ),
        _assistance_row(
            assistance_transaction_unique_key="T8",
            assistance_award_unique_key="A4",
            award_id_fain="FAIN-4",
            recipient_name=REDACTED_RECIPIENT_NAME,
            recipient_zip_code="02048",
            modification_number="1",
        ),
        # Award A5: business_types_code="P" triggers redaction on one sibling -> fail-closed NULL recipient_zip!
        _assistance_row(
            assistance_transaction_unique_key="T9",
            assistance_award_unique_key="A5",
            award_id_fain="FAIN-5",
            recipient_name="PERSON BORROWER",
            recipient_zip_code="02048",
            business_types_code="P",
            business_types_description="",
        ),
        _assistance_row(
            assistance_transaction_unique_key="T10",
            assistance_award_unique_key="A5",
            award_id_fain="FAIN-5",
            recipient_name="EXAMPLE LLC",
            recipient_zip_code="02048",
            business_types_code="Q",
            business_types_description="FOR-PROFIT ORGANIZATION",
            modification_number="1",
        ),
    ]
    body = _zip_csv(rows)
    sel = _selection(body, family="assistance", fiscal_year=2026)
    from contextlib import nullcontext

    _, awards_path, *_ = build_year(
        [sel],
        tmp_path,
        open_archive=lambda s: nullcontext(ArchiveStream(io.BytesIO(body), s["archive"]["sha256"], "assistance")),
    )
    by_award = {r["award_key"]: r for r in pq.read_table(awards_path).to_pylist()}
    assert by_award["A1"]["recipient_uei"] == "UEI000000001"
    assert by_award["A1"]["recipient_zip"] == "02048"
    assert by_award["A1"]["naics_code"] == "541330"
    assert by_award["A1"]["funding_agency_code"] == "073"

    assert by_award["A2"]["recipient_uei"] is None
    assert by_award["A2"]["recipient_zip"] is None
    assert by_award["A2"]["naics_code"] is None

    assert by_award["A3"]["recipient_zip"] is None
    assert by_award["A4"]["recipient_zip"] is None
    assert by_award["A5"]["recipient_zip"] is None


@pytest.mark.parametrize(
    ("raw_zip", "country", "state", "expected"),
    [
        ("02048", "USA", "MA", "02048"),
        ("020481234", "USA", "MA", "020481234"),
        ("2048", "USA", "MA", "02048"),
        ("2048", "", "MA", "02048"),
        (" 2048 ", "US", "MA", "02048"),
        ("501", "USA", "NY", "00501"),
        ("601", "PRI", "PR", "00601"),
        ("20481234", "USA", "MA", "020481234"),
        ("5011234", "USA", "NY", "005011234"),
        ("2048-1234", "USA", "MA", "02048-1234"),
        ("501-1234", "USA", "NY", "00501-1234"),
        # Truncated / leading-zero / invalid-prefix / Unicode-digit negative controls remain untouched!
        ("07030123", "USA", "NJ", "07030123"),
        ("02048123", "USA", "MA", "02048123"),
        ("0703", "USA", "NJ", "0703"),
        ("0703-1234", "USA", "NJ", "0703-1234"),
        ("2000112", "USA", "DC", "2000112"),
        ("100", "USA", "NY", "100"),
        ("100-1234", "USA", "NY", "100-1234"),
        ("000", "USA", "NY", "000"),
        ("²⁰⁴⁸", "USA", "MA", "²⁰⁴⁸"),
        # Foreign postal codes and ambiguous blank-country/blank-state codes remain untouched!
        ("8001", "CHE", "", "8001"),
        ("2000", "AUS", "", "2000"),
        ("8001", "CAN", "CA", "8001"),
        ("M5V 3L9", "CAN", "ON", "M5V 3L9"),
        ("8001", "", "", "8001"),
        ("", "USA", "MA", None),
        ("   ", "USA", "MA", None),
    ],
)
def test_normalize_postal_code_restores_us_leading_zeros_only(
    raw_zip: str, country: str, state: str, expected: str | None
) -> None:
    assert _normalize_postal_code(raw_zip, country=country, state=state) == expected


def test_whitespace_country_code_does_not_mask_foreign_country_name(tmp_path: Path) -> None:
    tx_body = _zip_csv(
        [
            _assistance_row(
                recipient_country_code="   ",
                recipient_country_name="AUSTRALIA",
                recipient_state_code="WA",
                recipient_zip_code="6000",
            )
        ]
    )
    sub_body = _zip_csv(
        [
            _subaward_row(
                subawardee_country_code="   ",
                subawardee_country_name="AUSTRALIA",
                subawardee_state_code="WA",
                subawardee_zip_code="6000",
            )
        ]
    )
    tx_sel = _selection(tx_body, family="assistance", fiscal_year=2026)
    sub_sel = _selection(sub_body, family="sub_assistance", fiscal_year=2026)
    streams = {tx_sel["archive"]["sha256"]: tx_body, sub_sel["archive"]["sha256"]: sub_body}
    from contextlib import nullcontext

    tx_path, _, _, sub_path = build_year(
        [tx_sel, sub_sel],
        tmp_path,
        open_archive=lambda s: nullcontext(
            ArchiveStream(io.BytesIO(streams[s["archive"]["sha256"]]), s["archive"]["sha256"], s["award_family"])
        ),
    )
    assert pq.read_table(tx_path).to_pylist()[0]["recipient_zip"] == "6000"
    assert pq.read_table(sub_path).to_pylist()[0]["subawardee_zip"] == "6000"


def test_fiscal_year_bounds_accept_fy2008_through_fy2027_and_reject_out_of_range(tmp_path: Path) -> None:
    assert MIN_FISCAL_YEAR == 2008
    assert max_fiscal_year(date(2026, 12, 30)) == 2027
    assert max_fiscal_year(date(2028, 1, 1)) == 2029

    # Build succeeds for FY2008 and FY2027.
    from contextlib import nullcontext

    for year, action_date in ((2008, "2007-10-15"), (2027, "2026-10-15")):
        body = _zip_csv([_assistance_row(action_date=action_date, action_date_fiscal_year=str(year))])
        sel = _selection(body, family="assistance", fiscal_year=year)
        out = tmp_path / f"fy{year}"
        paths = build_year(
            [sel],
            out,
            open_archive=lambda s, b=body: nullcontext(
                ArchiveStream(io.BytesIO(b), s["archive"]["sha256"], "assistance")
            ),
        )
        assert pq.read_table(paths[1]).to_pylist()[0]["fiscal_year"] == year

    # Out-of-range years fail closed in build_year.
    for bad_year in (1999, 2007, max_fiscal_year() + 1, 2099):
        body = _zip_csv([_assistance_row(action_date="2025-11-01", action_date_fiscal_year="2026")])
        sel = _selection(body, family="assistance", fiscal_year=bad_year)
        with pytest.raises(ValueError, match="fiscal year"):
            build_year(
                [sel],
                tmp_path / f"bad-{bad_year}",
                open_archive=lambda s, b=body: nullcontext(
                    ArchiveStream(io.BytesIO(b), s["archive"]["sha256"], "assistance")
                ),
            )

    # discover() accepts FY2008 and FY2027 and rejects 1999 / 2099 with a stub reader.
    class StubReader:
        def discover(self, *, agency, fiscal_year, award_type):
            return SimpleNamespace(
                capture=SimpleNamespace(sha256="sha256:" + "0" * 64),
                status="requested-empty",
                archives=(),
            )

    cells = list(discover(StubReader(), agency_codes=["all"], fiscal_years=[2008, 2027], award_families=["assistance"]))
    assert [c.fiscal_year for c in cells] == [2008, 2027]
    for bad_year in (1999, 2099):
        with pytest.raises(ValueError, match="fiscal years"):
            list(discover(StubReader(), agency_codes=["all"], fiscal_years=[bad_year], award_families=["assistance"]))


def test_subaward_cross_year_join_and_high_match_sam_joins(tmp_path: Path) -> None:
    by_name = {j.name: j for j in table_joins.JOINS}
    sub_name = "usaspending_subawards.parent_award_key+awarding_agency_code -> usaspending_awards.award_key+awarding_agency_code"
    old_name = (
        "usaspending_subawards.parent_award_key+awarding_agency_code+fiscal_year -> "
        "usaspending_awards.award_key+awarding_agency_code+fiscal_year"
    )
    assert sub_name in by_name
    assert old_name not in by_name
    assert old_name in table_joins.REMOVED_JOINS
    sub_join = by_name[sub_name]
    assert sub_join.expected_cardinality == "many"

    awards_sam_name = "usaspending_awards.recipient_uei -> sam_entities.uei"
    sub_sam_name = "usaspending_subawards.subawardee_uei -> sam_entities.uei"
    assert by_name[awards_sam_name].expected_cardinality == "many"
    assert by_name[sub_sam_name].expected_cardinality == "many"

    # Cross-year planted verification: FY26 subaward joins cleanly to FY25 prime award;
    # multi-year prime (FY25 + FY26) does NOT trigger MULTIPLICITY under expected_cardinality="many".
    sub_path = tmp_path / "usaspending_subawards.parquet"
    awards_path = tmp_path / "usaspending_awards.parquet"
    sam_path = tmp_path / "sam_entities.parquet"
    pq.write_table(
        pa.table(
            {
                "parent_award_key": ["PRIME-FY25", "PRIME-MULTI"],
                "awarding_agency_code": ["073", "073"],
                "fiscal_year": [2026, 2026],
                "subawardee_uei": ["SUBUEI000001", None],
            }
        ),
        sub_path,
    )
    pq.write_table(
        pa.table(
            {
                "award_key": ["PRIME-FY25", "PRIME-MULTI", "PRIME-MULTI"],
                "awarding_agency_code": ["073", "073", "073"],
                "fiscal_year": [2025, 2025, 2026],
                "recipient_uei": ["PRIMEUEI0001", "PRIMEUEI0002", None],
            }
        ),
        awards_path,
    )
    pq.write_table(
        pa.table({"uei": ["PRIMEUEI0001", "PRIMEUEI0002", "SUBUEI000001", "SUBUEI000001"]}),
        sam_path,
    )
    paths = {
        "usaspending_subawards": [str(sub_path)],
        "usaspending_awards": [str(awards_path)],
        "sam_entities": [str(sam_path)],
    }
    with duckdb.connect() as con:
        res = checker.measure(con, sub_join, paths.__getitem__)
        assert res["keys"] == 2 and res["missing"] == 0
        assert res["max_parent_multiplicity"] == 2
        assert res["status"] == "OK"

        # Negative control: declaring expected_cardinality="one" fails closed as MULTIPLICITY.
        from dataclasses import replace

        bad = checker.measure(con, replace(sub_join, expected_cardinality="one"), paths.__getitem__)
        assert bad["status"] == "MULTIPLICITY"

        for name, expected_keys in ((awards_sam_name, 2), (sub_sam_name, 1)):
            sam_res = checker.measure(con, by_name[name], paths.__getitem__)
            assert sam_res["keys"] == expected_keys and sam_res["missing"] == 0
            assert sam_res["status"] == "OK"


def test_open_payments_hospital_filter_and_sam_fec_fanout_removed(tmp_path: Path) -> None:
    by_name = {j.name: j for j in table_joins.JOINS}
    op_name = "cms_open_payments_summaries.native_id -> hospital_cost_reports.ccn"
    op_join = by_name[op_name]
    assert dict(op_join.child_filter) == {
        "aggregation_level": "hospitals",
        "recipient_type": "Covered Recipient Teaching Hospital",
    }
    assert op_name in table_joins.REISSUED_JOINS

    fanout_name = "sam_entities.state+congressional_district -> fec_election_results.state+district"
    assert fanout_name not in by_name
    assert fanout_name in table_joins.REMOVED_JOINS

    # Planted negative control: state-aggregate row carrying Covered Recipient Teaching Hospital is excluded.
    op_path = tmp_path / "cms_open_payments_summaries.parquet"
    hcr_path = tmp_path / "hospital_cost_reports.parquet"
    pq.write_table(
        pa.table(
            {
                "aggregation_level": ["hospitals", "states"],
                "recipient_type": [
                    "Covered Recipient Teaching Hospital",
                    "Covered Recipient Teaching Hospital",
                ],
                "native_id": ["010001", "STATE_AGG"],
            }
        ),
        op_path,
    )
    pq.write_table(pa.table({"ccn": ["010001"]}), hcr_path)
    paths = {
        "cms_open_payments_summaries": [str(op_path)],
        "hospital_cost_reports": [str(hcr_path)],
    }
    with duckdb.connect() as con:
        res = checker.measure(con, op_join, paths.__getitem__)
    assert res["keys"] == 1 and res["missing"] == 0 and res["child_input_rows"] == 1
    assert res["status"] == "OK"


def test_ddk_federation_authorizes_prior_open_payments_when_recipient_type_link_id(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    import types

    from spicy_regs import ddk_federation

    old_link = (
        "urn:spicy-regs:rel:cms_open_payments_summaries:native_id:to:hospital_cost_reports:ccn:when:recipient_type"
    )
    assert old_link in table_joins.REISSUED_LINK_IDS
    calls: list[set[str] | None] = []

    def fake_refresh(_url, _out, *, storage=None, allowed_origins=None, allow_removed_joins=None):
        calls.append(set(allow_removed_joins) if allow_removed_joins is not None else None)
        if allow_removed_joins is None:
            raise ValueError(f"Unreviewed removal of published relationship {old_link!r}")
        return {"status": "updated"}

    monkeypatch.setattr(
        ddk_federation,
        "import_module",
        lambda _name: types.SimpleNamespace(refresh_published_federation=fake_refresh),
    )
    ddk_federation.main(["--output", str(tmp_path / "fed")])
    assert calls == [None, {old_link}]

    # Negative control: an unreviewed link ID still refuses on the first attempt without retry.
    unreviewed_calls: list[set[str] | None] = []

    def fake_unreviewed(_url, _out, *, storage=None, allowed_origins=None, allow_removed_joins=None):
        unreviewed_calls.append(allow_removed_joins)
        raise ValueError("Unreviewed removal of published relationship 'urn:spicy-regs:rel:bogus:a:to:b:c'")

    monkeypatch.setattr(
        ddk_federation,
        "import_module",
        lambda _name: types.SimpleNamespace(refresh_published_federation=fake_unreviewed),
    )
    with pytest.raises(ValueError, match="bogus"):
        ddk_federation.main(["--output", str(tmp_path / "fed-bad")])
    assert unreviewed_calls == [None]


@pytest.mark.parametrize(
    ("raw_cd", "state", "country", "expected"),
    [
        ("02", "AK", "USA", "AK-02"),
        ("00", "DE", "USA", "DE-00"),
        ("2", "VA", "", "VA-02"),
        (" 08 ", "va", "US", "VA-08"),
        ("98", "DC", "USA", "DC-98"),
        ("98", "PR", "PRI", "PR-98"),
        ("WA-07", "WA", "USA", "WA-07"),
        ("de-00", "DE", "USA", "DE-00"),
        ("va-2", "VA", "USA", "VA-02"),
        ("VA-2", "VA", "USA", "VA-02"),
        ("VA-03", "", "", "VA-03"),
        ("", "VA", "USA", None),
        ("   ", "VA", "USA", None),
        (None, "VA", "USA", None),
        # Fail closed on missing state, military postal code, foreign country, or non-numeric literal.
        ("02", "", "USA", "02"),
        ("02", "  ", "", "02"),
        ("02", "AE", "USA", "02"),
        ("02", "CA", "CAN", "02"),
        ("02", "ON", "CAN", "02"),
        ("zz-99", "ZZ", "CAN", "zz-99"),
        ("ae-02", "AE", "USA", "ae-02"),
        ("ZZ", "VA", "USA", "ZZ"),
    ],
)
def test_normalize_subaward_place_of_performance_cd(
    raw_cd: str | None, state: str, country: str, expected: str | None
) -> None:
    assert _normalize_place_of_performance_cd(raw_cd, state=state, country=country) == expected


def test_subaward_build_normalizes_bare_cd_and_fails_closed_for_foreign_country_name(tmp_path: Path) -> None:
    from contextlib import nullcontext

    sub_body = _zip_csv(
        [
            _subaward_row(
                subaward_number="0001",
                subaward_place_of_performance_cd_current="08",
                subaward_primary_place_of_performance_state_code="VA",
                subaward_primary_place_of_performance_country_code="USA",
                subaward_primary_place_of_performance_country_name="UNITED STATES",
            ),
            _subaward_row(
                subaward_number="0002",
                subaward_place_of_performance_cd_current="00",
                subaward_primary_place_of_performance_state_code="DE",
                subaward_primary_place_of_performance_country_code="",
                subaward_primary_place_of_performance_country_name="",
            ),
            _subaward_row(
                subaward_number="0003",
                subaward_place_of_performance_cd_current="02",
                subaward_primary_place_of_performance_state_code="",
                subaward_primary_place_of_performance_country_code="USA",
                subaward_primary_place_of_performance_country_name="UNITED STATES",
            ),
            _subaward_row(
                subaward_number="0004",
                subaward_place_of_performance_cd_current="02",
                subaward_primary_place_of_performance_state_code="WA",
                subaward_primary_place_of_performance_country_code="   ",
                subaward_primary_place_of_performance_country_name="AUSTRALIA",
            ),
            _subaward_row(
                subaward_number="0005",
                subaward_place_of_performance_cd_current="AK-00",
                subaward_primary_place_of_performance_state_code="AK",
                subaward_primary_place_of_performance_country_code="USA",
                subaward_primary_place_of_performance_country_name="UNITED STATES",
            ),
        ]
    )
    sub_sel = _selection(sub_body, family="sub_assistance", fiscal_year=2026)
    *_, sub_path = build_year(
        [sub_sel],
        tmp_path,
        open_archive=lambda s: nullcontext(ArchiveStream(io.BytesIO(sub_body), s["archive"]["sha256"], "sub_assistance")),
    )
    by_num = {r["subaward_number"]: r["place_of_performance_cd"] for r in pq.read_table(sub_path).to_pylist()}
    assert by_num == {
        "0001": "VA-08",
        "0002": "DE-00",
        "0003": "02",
        "0004": "02",
        "0005": "AK-00",
    }
