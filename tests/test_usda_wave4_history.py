"""Exercise historical and optional source fields all the way to the published Arrow types."""

from datetime import date
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from spicy_docs.sources.usda_rma import SOB_COLUMNS

from spicy_regs.pipelines import usda_census_ag, usda_rma_insurance
from spicy_regs.transforms import build_usda_census_ag, build_usda_rd_housing, build_usda_rma_insurance
from spicy_regs.transforms.usda_parquet import verify_source_blocks_layout
from tests.test_usda_census_ag import _build_synthetic_cdp_csv, _build_synthetic_quickstats_gz
from tests.test_usda_transforms import _make_xlsx_bytes, _make_zip_bytes


def test_rma_real_layout_history_never_borrows_plan_or_policy_counts(tmp_path: Path):
    old = b"1989|01|AL|000|All Other Counties|9999|All Other Crops|90|APH|E|RBUP|.0000|12|0|0|0|0|Acres|0|0|0|0|0|0|0|0|0|.00"
    new = b"2026|01|AL|003|Baldwin|0041|Corn|77|CLIP|A|RBUP|.8500|\x00|\x00|\x00|\x00|\x00|Acres|0|226|16729|2975|1666|0|0|0|0|.00"
    names = "|".join((*SOB_COLUMNS, "A&O Subsidy USD")).encode()
    contract = names + b"\n2012|01|AL|001|Autauga|0041|Corn|02|RP|A|RBUP|.7500|1|1|1|1|1|Acres|30|0|442|138|81|0|0|0|603|4.36|24.15"
    losses = {
        1989: b"1989|01|AL|001|Autauga|0021|COTTON|90|| |UH|10||10|OCT|\x00|0|0|0|0|0|0|0|0|0|0|0|0|0|.00",
        2012: b"2012|01|AL|001|Autauga|0041|CORN|02|RP|A|UH|11|Drought|07|JUL|2012|1|1|2.45|0|442.47|138.18|56.84|81.34|0|0|0|2.45|602.70|4.36",
        2026: b"2026|01|AL|003|Baldwin|0041|Corn|77|CLIP|A|UH|11|Drought|09|SEP|2025|1|1|1|0|1|1|1|0|0|0|0|1|0|0",
    }

    def annual(label, rows):
        paths = []
        for year, row in rows.items():
            path = tmp_path / f"{label}_{year}.zip"
            path.write_bytes(_make_zip_bytes({f"{label}{year%100:02}.txt": row}))
            paths.append(path)
        return paths

    sob = annual("sobcov", {1989: old, 2012: contract, 2026: new})
    col = annual("colsom", losses)
    output = tmp_path / "history"
    usda_rma_insurance.build(sobcov_paths=sob, colsom_paths=col, output_dir=output)

    def by_year(table):
        path = output / "generation" / f"{table}.parquet"
        assert verify_source_blocks_layout(path, "county_fips")["rows"] == 3
        return {row["commodity_year"]: row for row in pq.read_table(path).to_pylist()}

    payments = by_year(build_usda_rma_insurance.SOB_TABLE)
    assert payments[1989]["county_fips_2020"] is None
    assert payments[1989]["is_residual_all_other_county"]
    assert payments[2012]["coverage_level_pct"] == 0.75
    assert payments[2012]["delivery_type"] == "RBUP"
    assert payments[2012]["a_and_o_subsidy_usd"] == Decimal("24.15")
    assert payments[2026]["a_and_o_subsidy_usd"] is None
    hazards = by_year(build_usda_rma_insurance.COL_TABLE)
    assert hazards[1989]["year_of_loss"] is None
    assert hazards[2012]["insurance_plan_code"] == "02"
    assert hazards[2012]["cause_of_loss_desc"] == "Drought"
    assert hazards[2026]["year_of_loss"] == 2025
    summary = by_year(build_usda_rma_insurance.SUMMARY_TABLE)
    assert summary[2012]["years_in_10yr_window"] == 1
    assert summary[2012]["is_settled_crop_year"]
    assert not summary[2026]["is_settled_crop_year"]
    assert summary[2026]["policies_indemnified_count"] is None
    with pytest.raises(ValueError, match="Repeated"):
        usda_rma_insurance.build(sobcov_paths=sob + sob, colsom_paths=col, output_dir=tmp_path / "duplicate")
    with pytest.raises(ValueError, match="archive year mismatch"):
        usda_rma_insurance.build(
            sobcov_paths=annual("sobcov", {2009: old}), colsom_paths=col, output_dir=tmp_path / "mismatch"
        )


def test_rma_rolling_ratios_require_consecutive_settled_years_and_positive_premiums(tmp_path):
    rma = build_usda_rma_insurance
    digest = "a" * 64
    records = [
        {
            "commodity_year": year,
            "state_code": "19",
            "county_code": county,
            "total_premium": Decimal(0 if county == "005" else year - 2014),
            "indemnity_amount": Decimal(4),
        }
        for county in ("001", "003", "005", "007")
        for year in range(2015, 2027)
        if (county, year) != ("003", 2021)
    ]
    rows = list(rma.iter_sob_rows(records, source_archive_sha256=digest))
    # The last observation is settled but a year inside both windows is not.
    for row in rows:
        if (row["county_fips"], row["commodity_year"]) == ("19007", 2022):
            row["is_settled_crop_year"] = False
    sob, col = tmp_path / "sob.parquet", tmp_path / "col.parquet"
    pq.write_table(pa.Table.from_pylist(rows, schema=rma.SCHEMAS[rma.SOB_TABLE]), sob)
    pq.write_table(pa.Table.from_pylist([], schema=rma.SCHEMAS[rma.COL_TABLE]), col)
    result = rma.build_county_year_summary(sob, col, tmp_path / "summary.parquet", source_archive_sha256=digest)
    summary = {(r["county_fips"], r["commodity_year"]): r for r in pq.read_table(result).to_pylist()}
    early = summary["19001", 2019]
    assert early["loss_ratio_5yr_rolling"] == pytest.approx(20 / 15)
    assert early["loss_ratio_10yr_rolling"] is None
    full = summary["19001", 2024]
    assert full["loss_ratio_5yr_rolling"] == pytest.approx(20 / 40)
    assert full["loss_ratio_10yr_rolling"] == pytest.approx(40 / 55)
    assert summary["19003", 2024]["years_in_5yr_window"] == 4
    assert summary["19003", 2024]["years_in_10yr_window"] == 9
    assert summary["19007", 2022]["settlement_status"] == "preliminary"
    assert summary["19007", 2024]["n_years_in_window"] == 9
    for key in [("19003", 2024), ("19005", 2024), ("19007", 2024), ("19001", 2025), ("19001", 2026)]:
        assert summary[key]["loss_ratio_5yr_rolling"] is None
        assert summary[key]["loss_ratio_10yr_rolling"] is None


def test_panel_by_archive_from_retained_quickstats(tmp_path: Path):
    vintages = (2002, 2007, 2012, 2017, 2022)
    paths = []
    for year in vintages:
        path = tmp_path / f"qs.census{year}.txt.gz"
        path.write_bytes(_build_synthetic_quickstats_gz(year=year))
        paths.append(path)
    cdp = tmp_path / "cdp_2022.csv"
    cdp.write_bytes(_build_synthetic_cdp_csv())
    output = tmp_path / "panel"
    usda_census_ag.build(
        quickstats_paths=paths,
        cdp_path=cdp,
        output_dir=output,
        source_url="r2://retained/nass/",
        archive_root=tmp_path / "retained",
    )
    for table in (build_usda_census_ag.COUNTY_CORE_TABLE, build_usda_census_ag.STATE_SERIES_TABLE):
        rows = pq.read_table(output / "generation" / f"{table}.parquet").to_pylist()
        assert {r["census_year"] for r in rows} == set(vintages)
        assert len({r["source_archive_sha256"] for r in rows}) == len(vintages)
        assert {r["census_year"] for r in rows if r["migrant_worker_contract_labor_break"]} == {2017}
        assert {r["census_year"] for r in rows if r["wetlands_program_era"] == "ACEP-WRE"} == {2017, 2022}


def test_rd_loan_maturity_and_restrictions_have_distinct_dates():
    from spicy_docs.sources.usda_rd_housing import iter_active_projects, iter_program_exit

    active = _make_xlsx_bytes({
        "Active": [
            ["Borrower ID", "Project ID", "Project Mfis ID Key", "State County Fips Code", "Project Name",
             "Date Restrictive Clause Expires", "Section 521 Rental Assistance Units", "Rental Assistance Units"],
            [3, "01", 1001, "01001", "Apartments", "2031-05-11", 7, 9],
        ]
    })
    exits = _make_xlsx_bytes({
        "Exit": [
            ["Borrower ID", "Project ID", "Project Mfis ID Key", "RUP Expiration Date",
             "Section 521 RA Units", "Estimated Property Exit Date"],
            [3, "01", 1001, "2031-05-11", 0, "2029-05-31"],
        ]
    })
    rows, active_by_id = build_usda_rd_housing.transform_active_projects(
        iter_active_projects(active), source_sha256="a" * 64, default_snapshot_date=date(2026, 12, 17)
    )
    assert rows[0]["section_521_ra_units"] == 7 and rows[0]["rental_assistance_units"] == 9
    assert rows[0]["rup_expiration_date"] == date(2031, 5, 11)
    row, = build_usda_rd_housing.transform_program_exits(
        iter_program_exit(exits), active_by_mfis=active_by_id, source_sha256="b" * 64,
        default_snapshot_date=date(2026, 9, 30),
    )
    assert row["section_521_ra_units"] == 0 and row["rental_assistance_units"] == 0
    assert row["estimated_exit_date"] == date(2029, 5, 31)
    assert row["rup_expiration_date"] == date(2031, 5, 11)
    assert row["restrictive_clause_expiry_year"] == 2031
