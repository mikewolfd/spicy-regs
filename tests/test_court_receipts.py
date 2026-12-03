"""Court policy declarations, file witnesses, and native cluster export watermarks."""

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs.court_receipts import POLICIES, file_witness
from spicy_regs.court_subjects import SUBJECT_SCHEMAS
from spicy_regs.etl_policy_registry import installed_policies
from spicy_regs.generations import build_generation
from spicy_regs.transforms.build_court_opinion_clusters import held_export


def test_cluster_incremental_watermark_reads_native_and_rejects_missing_export_columns(tmp_path):
    native = tmp_path / "court_opinion_clusters.parquet"
    schema = SUBJECT_SCHEMAS["court_opinion_clusters"]
    row_defaults = {name: (False if pa.types.is_boolean(schema.field(name).type) else None) for name in schema.names}
    pq.write_table(
        pa.Table.from_pylist(
            [
                {**row_defaults, "cluster_id": "10", "date_created": "2026-06-30T08:00:00Z", "ingest_source": "bulk"},
                {**row_defaults, "cluster_id": "20", "date_created": "2026-07-01T08:00:00Z", "ingest_source": "search"},
            ],
            schema=schema,
        ),
        native,
    )
    assert "ingest_source" in pq.read_schema(native).names
    assert held_export(native) == (10, "2026-06-30")
    incomplete = tmp_path / "incomplete.parquet"
    pq.write_table(pa.Table.from_pylist([{"cluster_id": "1"}]), incomplete)
    with pytest.raises(ValueError, match="retired export columns"):
        held_export(incomplete)


def test_installed_court_policies_keep_historical_descriptors_and_file_witness(tmp_path):
    installed = installed_policies()
    for name, policy in POLICIES.items():
        assert installed[name].descriptor() == policy.descriptor()
    path = tmp_path / "court_dockets.parquet"
    schema = SUBJECT_SCHEMAS["court_dockets"]
    pq.write_table(schema.empty_table(), path)
    witness = file_witness(path)
    assert witness["source_id"] == "court_dockets.parquet"
    assert witness["source_uri"] is None
    assert witness["sha256"].startswith("sha256:")
    build_generation(tmp_path / "plain", family="courtlistener", files=[path], expected_keys=[path.name])
