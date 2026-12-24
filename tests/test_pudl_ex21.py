"""Tests for spicy_regs Catalyst PUDL SEC Exhibit 21 pipeline and transform."""

from __future__ import annotations

import hashlib
import json
from datetime import date
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs.pipelines.pudl_ex21 import build


def test_pudl_ex21_pipeline_quarantines_eia_bleed_and_writes_filter_stats(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw_root = tmp_path / "raw-archive"
    raw_root.mkdir()
    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(raw_root))

    in_path = tmp_path / "inputs" / "core_sec10k__assn_exhibit_21.parquet"
    in_path.parent.mkdir(parents=True)
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "filename_sec10k": "0001326801-23-000013.txt",
                    "report_date": date(2023, 12, 31),
                    "parent_company_cik": "1326801",
                    "parent_company_name": "Meta Platforms, Inc.",
                    "subsidiary_company_name": "meta group inc",
                    "subsidiary_company_location": "Delaware",
                    "fraction_owned": 1.0,
                    "subsidiary_cik": None,
                    "company_id_eia": "64899",
                    "utility_id_eia": "64899",
                    "plant_id_eia": "12345",
                    "eia_utility_name": "Cubico USA",
                    "ferc_utility_id": "999",
                },
                {
                    "filename_sec10k": "0001326801-23-000013.txt",
                    "report_date": date(2023, 12, 31),
                    "parent_company_cik": "1326801",
                    "parent_company_name": "Meta Platforms, Inc.",
                    "subsidiary_company_name": "bermuda) ltd",
                    "subsidiary_company_location": "Bermuda",
                    "fraction_owned": 1.0,
                    "subsidiary_cik": None,
                    "company_id_eia": None,
                    "utility_id_eia": None,
                    "plant_id_eia": None,
                    "eia_utility_name": None,
                    "ferc_utility_id": None,
                },
                {
                    "filename_sec10k": "0001326801-23-000013.txt",
                    "report_date": date(2023, 12, 31),
                    "parent_company_cik": "1326801",
                    "parent_company_name": "Meta Platforms, Inc.",
                    "subsidiary_company_name": "mg",
                    "subsidiary_company_location": "Delaware",
                    "fraction_owned": None,
                    "subsidiary_cik": None,
                    "company_id_eia": None,
                    "utility_id_eia": None,
                    "plant_id_eia": None,
                    "eia_utility_name": None,
                    "ferc_utility_id": None,
                },
                {
                    "filename_sec10k": "0000019617-23-000231.txt",
                    "report_date": date(2023, 12, 31),
                    "parent_company_cik": "19617",
                    "parent_company_name": "JPMORGAN CHASE & CO",
                    "subsidiary_company_name": "JPMorgan Chase Bank, N.A.",
                    "subsidiary_company_location": "Ohio",
                    "fraction_owned": 1.0,
                    "subsidiary_cik": "835271",
                    "company_id_eia": None,
                    "utility_id_eia": None,
                    "plant_id_eia": None,
                    "eia_utility_name": None,
                    "ferc_utility_id": None,
                },
            ]
        ),
        in_path,
    )
    digest = hashlib.sha256(in_path.read_bytes()).hexdigest()

    out_dir = tmp_path / "out-pudl"
    artifact, evidence_dir, stats = build(
        in_path,
        out_dir,
        expected_sha256=digest,
        source_url="https://data.catalyst.coop/pudl/core_sec10k__assn_exhibit_21.parquet",
    )

    assert evidence_dir.is_dir()
    assert artifact.pin.logical_id
    tbl = pq.read_table(out_dir / "generation" / "pudl_ex21_subsidiaries.parquet")
    assert all("eia" not in col.lower() and "ferc" not in col.lower() for col in tbl.column_names)
    rows = tbl.to_pylist()
    assert len(rows) == 2
    assert "Cubico" not in str(rows)
    assert all(r["validity_basis"] == "filing_period" for r in rows)
    assert all(r["valid_from"] == date(2023, 1, 1) and r["valid_through"] == date(2023, 12, 31) for r in rows)

    stats_file = json.loads((out_dir / "pudl_ex21_filter_stats.json").read_text(encoding="utf-8"))
    assert stats_file == stats
    assert stats_file["rejected_rows"] == 2
    assert stats_file["rejected_by_reason"] == {
        "too_short_or_few_letters": 1,
        "unbalanced_parentheses": 1,
    }
    assert set(stats_file["quarantined_columns"]) == {
        "company_id_eia",
        "utility_id_eia",
        "plant_id_eia",
        "eia_utility_name",
        "ferc_utility_id",
    }
