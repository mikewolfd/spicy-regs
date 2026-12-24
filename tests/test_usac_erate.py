"""Tests for USAC E-Rate spicy-regs transform and pipeline (10-digit TEXT FRN contract)."""

from __future__ import annotations

import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs.pipelines.usac_erate import build as build_usac_pipeline
from spicy_regs.transforms.build_usac_erate import (
    ENTITIES_TABLE,
    PROVIDERS_TABLE,
    build_usac_erate,
)

PROVIDERS_URL = "https://opendata.usac.org/resource/x5px-esft.json"
ENTITIES_URL = "https://opendata.usac.org/resource/7i5i-83qf.json"
OBSERVED_AT = "2026-12-23T12:00:00Z"


def test_usac_erate_pipeline_preserves_leading_zero_text_frns(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(tmp_path / "raw"))
    prov_path = tmp_path / "providers.json"
    ben_path = tmp_path / "entities.json"
    prov_path.write_text(
        json.dumps(
            [
                {
                    "spin": "143001197",
                    "service_provider_name": "Fiber Net LLC",
                    "spin_frn": "0001234567",
                    "city": "Denver",
                    "state": "CO",
                    "zip": "80202",
                },
                {
                    "spin": "143009999",
                    "service_provider_name": "Padded Net Inc",
                    "spin_frn": "987654",
                    "city": "Austin",
                    "state": "TX",
                    "zip": "78701",
                },
                {
                    "spin": "143000000",
                    "service_provider_name": "Zero Sentinel",
                    "spin_frn": "0000000000",
                    "state": "FL",
                },
            ]
        ),
        encoding="utf-8",
    )
    ben_path.write_text(
        json.dumps(
            [
                {
                    "ben": "120001",
                    "billed_entity_name": "Springfield Public Library",
                    "entity_type": "Library",
                    "billed_entity_frn": "0018432109",
                    "city": "Springfield",
                    "state": "IL",
                    "zip": "62701",
                }
            ]
        ),
        encoding="utf-8",
    )

    out_dir = tmp_path / "out"
    artifact, _ = build_usac_pipeline(
        prov_path,
        ben_path,
        out_dir,
        providers_url=PROVIDERS_URL,
        billed_entities_url=ENTITIES_URL,
        observed_at=OBSERVED_AT,
    )
    assert artifact.pin.artifact_digest

    prov_tbl = pq.read_table(out_dir / "generation" / f"{PROVIDERS_TABLE}.parquet")
    ben_tbl = pq.read_table(out_dir / "generation" / f"{ENTITIES_TABLE}.parquet")
    # Strictly pa.string() — NEVER int64!
    assert prov_tbl.schema.field("fcc_frn").type == pa.string()
    assert ben_tbl.schema.field("fcc_frn").type == pa.string()

    by_spin = {r["spin"]: r for r in prov_tbl.to_pylist()}
    assert by_spin["143001197"]["fcc_frn"] == "0001234567"
    assert by_spin["143009999"]["fcc_frn"] == "0000987654"
    assert json.loads(by_spin["143009999"]["source_locator_json"])["raw_frn"] == "987654"
    assert by_spin["143000000"]["fcc_frn"] is None
    assert by_spin["143000000"]["frn_status"] == "all_zero_rejected"


def test_usac_transform_rejects_int_and_all_zero_frn(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="leading-zero-preserving str"):
        build_usac_erate([{"native_id": "1", "organization_name": "Bad Int", "fcc_frn": 1234567}], [], tmp_path)
    with pytest.raises(ValueError, match="Invalid 10-digit fcc_frn"):
        build_usac_erate([{"native_id": "1", "organization_name": "Bad Zero", "fcc_frn": "0000000000"}], [], tmp_path)
