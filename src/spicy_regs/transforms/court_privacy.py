"""Require a known, unblocked CourtListener parent for public opinion text."""

import pyarrow as pa
import pyarrow.parquet as pq


def require_cluster_flags(schema: pa.Schema) -> None:
    if not {"cluster_id", "blocked"}.issubset(schema.names) or schema.field("blocked").type != pa.bool_():
        raise ValueError("Opinion search requires court_opinion_clusters with cluster_id and Boolean blocked")


def read_cluster_flags(clusters: pq.ParquetFile) -> dict[str, bool | None]:
    require_cluster_flags(clusters.schema_arrow)
    flags: dict[str, bool | None] = {}
    for batch in clusters.iter_batches(columns=["cluster_id", "blocked"]):
        for key, blocked in zip(batch.column(0).to_pylist(), batch.column(1).to_pylist(), strict=True):
            if not isinstance(key, str) or not key or key in flags:
                raise ValueError("Missing or duplicate court_opinion_clusters.cluster_id")
            flags[key] = blocked
    if not flags:
        raise ValueError("Empty court_opinion_clusters snapshot")
    return flags
