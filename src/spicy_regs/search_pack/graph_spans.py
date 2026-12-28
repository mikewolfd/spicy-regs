"""Streaming Parquet staging builders for ``fr_docket_links`` and ``document_citations``.

Covers the two stranded high-value ``ddk-9l6v`` feeder tables with honest staging schemas
(never stamping binary container magics ``FSGX0001`` / ``FSTX0001`` onto Parquet/JSON outputs):
- ``fr_docket_links`` -> ``graph_staging_manifest.json`` targeting ``FSGX0001`` / ``csr-v2``
  (``audienceScope: "public"``), distinguishing ``bipartiteVerified``, ``forwardSubgraphDagVerified``,
  and ``emittedGraphDagVerified`` (``False`` when reverse edges create 2-cycles).
- ``document_citations`` -> ``citation_spans_manifest.json`` targeting ``FSTX0001``
  (``audienceScope: "public"``), accepting published all-``VARCHAR`` schemas strictly, sorting
  disk-spilled by ``(doc_key_at, span_start, ...)`` first, and walking incremental UTF-8 byte
  offsets in ``O(L + sum|span_i|)`` time per document with ``O(L)`` peak text memory.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from spicy_regs.parquet_layout import BufferedParquetWriter
from spicy_regs.search_pack.specs import GRAPH_FORMAT_MAGIC, GRAPH_LAYOUT_VERSION, SPAN_SIDECAR_FORMAT_MAGIC

GRAPH_STAGING_SCHEMA = "spicy-regs.graph-staging.v1"
CITATION_SPANS_STAGING_SCHEMA = "spicy-regs.citation-spans-staging.v1"
FR_DOC_NODE_PREFIX = "fr_doc:"
DOCKET_NODE_PREFIX = "docket:"
DEFAULT_MAX_HUB_DEGREE = 50_000
DEFAULT_TOP_HUBS = 20

_ASCII_INT_RE = re.compile(r"\A-?[0-9]+\Z")

NODES_SCHEMA = pa.schema(
    [
        pa.field("node_idx", pa.uint32(), nullable=False),
        pa.field("node_id", pa.string(), nullable=False),
        pa.field("node_kind", pa.string(), nullable=False),
    ]
)

EDGES_SCHEMA = pa.schema(
    [
        pa.field("src_idx", pa.uint32(), nullable=False),
        pa.field("dst_idx", pa.uint32(), nullable=False),
        pa.field("src_id", pa.string(), nullable=False),
        pa.field("dst_id", pa.string(), nullable=False),
        pa.field("direction", pa.string(), nullable=False),
        pa.field("edge_kind", pa.string(), nullable=False),
        pa.field("link_source", pa.string(), nullable=False),
        pa.field("docket_source_ordinal", pa.int64(), nullable=True),
        pa.field("document_number", pa.string(), nullable=False),
        pa.field("publication_date", pa.string(), nullable=False),
        pa.field("docket_id", pa.string(), nullable=False),
    ]
)

CSR_INDPTR_SCHEMA = pa.schema(
    [
        pa.field("node_idx", pa.uint32(), nullable=False),
        pa.field("node_id", pa.string(), nullable=False),
        pa.field("node_kind", pa.string(), nullable=False),
        pa.field("offset_start", pa.uint64(), nullable=False),
        pa.field("offset_end", pa.uint64(), nullable=False),
        pa.field("degree", pa.uint32(), nullable=False),
    ]
)

_PRE_SPANS_SCHEMA = pa.schema(
    [
        pa.field("doc_key_at", pa.string(), nullable=False),
        pa.field("document_kind", pa.string(), nullable=False),
        pa.field("document_key", pa.string(), nullable=False),
        pa.field("body_version_id", pa.string(), nullable=False),
        pa.field("cite_kind", pa.string(), nullable=False),
        pa.field("target_key", pa.string(), nullable=False),
        pa.field("target_table", pa.string(), nullable=True),
        pa.field("target_resolved", pa.bool_(), nullable=True),
        pa.field("target_rule", pa.string(), nullable=True),
        pa.field("stated_by_index", pa.bool_(), nullable=True),
        pa.field("span_start", pa.int64(), nullable=False),
        pa.field("span_end", pa.int64(), nullable=False),
        pa.field("codepoint_len", pa.int64(), nullable=False),
        pa.field("utf8_byte_len", pa.int64(), nullable=False),
        pa.field("matched_text", pa.string(), nullable=False),
    ]
)

SPANS_SCHEMA = pa.schema(
    [
        pa.field("doc_key_at", pa.string(), nullable=False),
        pa.field("document_kind", pa.string(), nullable=False),
        pa.field("document_key", pa.string(), nullable=False),
        pa.field("body_version_id", pa.string(), nullable=False),
        pa.field("cite_kind", pa.string(), nullable=False),
        pa.field("target_key", pa.string(), nullable=False),
        pa.field("target_table", pa.string(), nullable=True),
        pa.field("target_resolved", pa.bool_(), nullable=True),
        pa.field("target_rule", pa.string(), nullable=True),
        pa.field("stated_by_index", pa.bool_(), nullable=True),
        pa.field("span_start", pa.int64(), nullable=False),
        pa.field("span_end", pa.int64(), nullable=False),
        pa.field("codepoint_len", pa.int64(), nullable=False),
        pa.field("byte_start", pa.int64(), nullable=True),
        pa.field("byte_end", pa.int64(), nullable=True),
        pa.field("utf8_byte_len", pa.int64(), nullable=False),
        pa.field("offset_unit", pa.string(), nullable=False),
        pa.field("alignment_status", pa.string(), nullable=False),
        pa.field("matched_text", pa.string(), nullable=False),
    ]
)


@dataclass(frozen=True, slots=True)
class GraphBuildResult:
    """Receipt returned by :func:`build_fr_docket_graph`."""

    output_dir: Path
    nodes_path: Path
    edges_path: Path
    csr_indptr_path: Path
    manifest_path: Path
    node_count: int
    edge_count: int
    self_loops: int
    duplicate_pairs: int
    bipartite_verified: bool
    forward_subgraph_dag_verified: bool
    emitted_graph_dag_verified: bool
    hub_guard_exceeded_count: int


@dataclass(frozen=True, slots=True)
class CitationSpanBuildResult:
    """Receipt returned by :func:`build_citation_spans`."""

    output_dir: Path
    spans_path: Path
    manifest_path: Path
    row_count: int
    verified_count: int
    length_only_count: int
    multibyte_span_count: int


def _sha256_file(path: Path) -> str:
    with path.open("rb") as fh:
        return hashlib.file_digest(fh, "sha256").hexdigest()


def _write_json_atomic(path: Path, payload: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.tmp")
    tmp.write_text(json.dumps(payload, indent=2, ensure_ascii=False, allow_nan=False) + "\n", encoding="utf-8")
    tmp.replace(path)


def _expand_parquet_files(input_paths: Path | Sequence[Path]) -> list[Path]:
    raw_items = [input_paths] if isinstance(input_paths, (str, Path)) else list(input_paths)
    files: list[Path] = []
    for item in raw_items:
        p = Path(item)
        if not p.exists():
            raise FileNotFoundError(f"Input path does not exist: {p}")
        if p.is_file():
            files.append(p)
        else:
            found = sorted(c for c in p.rglob("*.parquet") if c.is_file() and not c.name.startswith("."))
            if not found:
                raise ValueError(f"No Parquet files found under {p}")
            files.extend(found)
    if not files:
        raise ValueError("At least one Parquet file is required")
    return files


def _sql_lit(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _build_fr_docket_graph_sql(
    paths_sql: str,
    *,
    include_reverse: bool,
) -> str:
    forward_sql = f"""
        SELECT
            '{FR_DOC_NODE_PREFIX}' || CAST(document_number AS VARCHAR) || '@'
                || CAST(publication_date AS VARCHAR) AS src_id,
            '{DOCKET_NODE_PREFIX}' || CAST(docket_id AS VARCHAR) AS dst_id,
            'fr_to_docket' AS direction,
            'references_docket' AS edge_kind,
            COALESCE(NULLIF(TRIM(CAST(link_source AS VARCHAR)), ''), 'unknown') AS link_source,
            CAST(docket_source_ordinal AS BIGINT) AS docket_source_ordinal,
            CAST(document_number AS VARCHAR) AS document_number,
            CAST(publication_date AS VARCHAR) AS publication_date,
            CAST(docket_id AS VARCHAR) AS docket_id
        FROM read_parquet([{paths_sql}], hive_partitioning=false)
        WHERE document_number IS NOT NULL AND TRIM(CAST(document_number AS VARCHAR)) <> ''
          AND publication_date IS NOT NULL AND TRIM(CAST(publication_date AS VARCHAR)) <> ''
          AND docket_id IS NOT NULL AND TRIM(CAST(docket_id AS VARCHAR)) <> ''
    """
    if not include_reverse:
        return forward_sql
    return f"""
        {forward_sql}
        UNION ALL
        SELECT
            '{DOCKET_NODE_PREFIX}' || CAST(docket_id AS VARCHAR) AS src_id,
            '{FR_DOC_NODE_PREFIX}' || CAST(document_number AS VARCHAR) || '@'
                || CAST(publication_date AS VARCHAR) AS dst_id,
            'docket_to_fr' AS direction,
            'referenced_by_fr' AS edge_kind,
            COALESCE(NULLIF(TRIM(CAST(link_source AS VARCHAR)), ''), 'unknown') AS link_source,
            CAST(docket_source_ordinal AS BIGINT) AS docket_source_ordinal,
            CAST(document_number AS VARCHAR) AS document_number,
            CAST(publication_date AS VARCHAR) AS publication_date,
            CAST(docket_id AS VARCHAR) AS docket_id
        FROM read_parquet([{paths_sql}], hive_partitioning=false)
        WHERE document_number IS NOT NULL AND TRIM(CAST(document_number AS VARCHAR)) <> ''
          AND publication_date IS NOT NULL AND TRIM(CAST(publication_date AS VARCHAR)) <> ''
          AND docket_id IS NOT NULL AND TRIM(CAST(docket_id AS VARCHAR)) <> ''
    """


def build_fr_docket_graph(
    input_paths: Path | Sequence[Path],
    output_dir: Path,
    *,
    include_reverse: bool = True,
    max_hub_degree: int = DEFAULT_MAX_HUB_DEGREE,
    fail_on_self_loop: bool = True,
    fail_on_hub: bool = False,
    memory_limit: str = "1GB",
    batch_size: int = 16_384,
    release_id: str | None = None,
) -> GraphBuildResult:
    """Stream ``fr_docket_links`` Parquet into CSR-v2 staging artifacts targeting ``FSGX0001``."""
    if max_hub_degree <= 0:
        raise ValueError(f"max_hub_degree must be positive, got {max_hub_degree!r}")
    if batch_size <= 0:
        raise ValueError(f"batch_size must be positive, got {batch_size!r}")

    files = _expand_parquet_files(input_paths)
    required_cols = {"document_number", "publication_date", "docket_id", "link_source", "docket_source_ordinal"}
    for fp in files:
        avail = set(pq.read_schema(fp).names)
        missing = sorted(required_cols - avail)
        if missing:
            raise ValueError(f"{fp}: fr_docket_links input missing required columns {missing}")

    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    nodes_path = output_dir / "nodes.parquet"
    edges_path = output_dir / "edges.parquet"
    csr_indptr_path = output_dir / "csr_indptr.parquet"
    manifest_path = output_dir / "graph_staging_manifest.json"
    paths_sql = ", ".join(_sql_lit(str(fp)) for fp in files)

    with TemporaryDirectory(prefix=".fsgx-tmp-", dir=output_dir) as tmp_str:
        tmp_dir = Path(tmp_str)
        with duckdb.connect() as con:
            con.execute("SET threads = 1")
            con.execute(f"SET memory_limit = {_sql_lit(memory_limit)}")
            con.execute("SET preserve_insertion_order = false")
            con.execute(f"SET temp_directory = {_sql_lit(str(tmp_dir))}")

            raw_edges_sql = _build_fr_docket_graph_sql(paths_sql, include_reverse=include_reverse)
            con.execute(f"CREATE TEMP TABLE raw_edges AS {raw_edges_sql}")

            bad_delim_row = con.execute(
                "SELECT count(*) FROM raw_edges WHERE contains(document_number, '@') OR contains(publication_date, '@')"
            ).fetchone()
            bad_delim = int(bad_delim_row[0]) if bad_delim_row else 0
            if bad_delim > 0:
                raise ValueError(
                    f"GRAPH-STAGING: {bad_delim} fr_docket_links rows contain '@' inside document_number/publication_date"
                )

            self_loop_row = con.execute("SELECT count(*) FROM raw_edges WHERE src_id = dst_id").fetchone()
            self_loops = int(self_loop_row[0]) if self_loop_row else 0
            if self_loops > 0 and fail_on_self_loop:
                raise ValueError(f"FSGX0001-CYCLE-GUARD: detected {self_loops} self-loop edge(s)")

            bad_bipartite_row = con.execute(
                f"""
                SELECT count(*) FROM raw_edges
                WHERE (direction = 'fr_to_docket'
                       AND (NOT starts_with(src_id, '{FR_DOC_NODE_PREFIX}')
                            OR NOT starts_with(dst_id, '{DOCKET_NODE_PREFIX}')))
                   OR (direction = 'docket_to_fr'
                       AND (NOT starts_with(src_id, '{DOCKET_NODE_PREFIX}')
                            OR NOT starts_with(dst_id, '{FR_DOC_NODE_PREFIX}')))
                """
            ).fetchone()
            bad_bipartite = int(bad_bipartite_row[0]) if bad_bipartite_row else 0
            bipartite_verified = self_loops == 0 and bad_bipartite == 0
            forward_subgraph_dag_verified = bipartite_verified
            # Reverse edges introduce directed 2-cycles (fr_doc -> docket -> fr_doc).
            emitted_graph_dag_verified = bipartite_verified and not include_reverse

            dup_row = con.execute(
                """
                SELECT COALESCE(SUM(cnt - 1), 0)
                FROM (
                    SELECT src_id, dst_id, count(*) AS cnt
                    FROM raw_edges
                    WHERE direction = 'fr_to_docket'
                    GROUP BY src_id, dst_id
                    HAVING count(*) > 1
                )
                """
            ).fetchone()
            duplicate_pairs = int(dup_row[0]) if dup_row else 0

            con.execute(
                f"""
                CREATE TEMP TABLE nodes AS
                SELECT
                    CAST(row_number() OVER (ORDER BY node_id ASC) - 1 AS UINTEGER) AS node_idx,
                    node_id,
                    CASE
                        WHEN starts_with(node_id, '{FR_DOC_NODE_PREFIX}') THEN 'fr_document'
                        ELSE 'docket'
                    END AS node_kind
                FROM (
                    SELECT src_id AS node_id FROM raw_edges
                    UNION
                    SELECT dst_id AS node_id FROM raw_edges
                )
                ORDER BY node_id ASC
                """
            )
            node_count_row = con.execute("SELECT count(*) FROM nodes").fetchone()
            node_count = int(node_count_row[0]) if node_count_row else 0

            with BufferedParquetWriter(nodes_path, NODES_SCHEMA, compression="zstd", compression_level=3) as nw:
                reader = con.execute(
                    "SELECT node_idx, node_id, node_kind FROM nodes ORDER BY node_idx"
                ).to_arrow_reader(batch_size=batch_size)
                try:
                    wrote = False
                    for batch in reader:
                        if batch.num_rows:
                            nw.write_table(pa.Table.from_batches([batch]).cast(NODES_SCHEMA))
                            wrote = True
                    if not wrote:
                        nw.write_table(NODES_SCHEMA.empty_table())
                finally:
                    reader.close()

            con.execute(
                """
                CREATE TEMP TABLE edges_sorted AS
                SELECT
                    s.node_idx AS src_idx,
                    d.node_idx AS dst_idx,
                    e.src_id,
                    e.dst_id,
                    e.direction,
                    e.edge_kind,
                    e.link_source,
                    e.docket_source_ordinal,
                    e.document_number,
                    e.publication_date,
                    e.docket_id
                FROM raw_edges e
                JOIN nodes s ON s.node_id = e.src_id
                JOIN nodes d ON d.node_id = e.dst_id
                ORDER BY s.node_idx ASC, d.node_idx ASC, e.direction ASC, e.link_source ASC,
                         e.docket_source_ordinal ASC NULLS LAST
                """
            )
            edge_count_row = con.execute("SELECT count(*) FROM edges_sorted").fetchone()
            edge_count = int(edge_count_row[0]) if edge_count_row else 0

            with BufferedParquetWriter(edges_path, EDGES_SCHEMA, compression="zstd", compression_level=3) as ew:
                reader = con.execute("SELECT * FROM edges_sorted").to_arrow_reader(batch_size=batch_size)
                try:
                    wrote = False
                    for batch in reader:
                        if batch.num_rows:
                            ew.write_table(pa.Table.from_batches([batch]).cast(EDGES_SCHEMA))
                            wrote = True
                    if not wrote:
                        ew.write_table(EDGES_SCHEMA.empty_table())
                finally:
                    reader.close()

            con.execute(
                """
                CREATE TEMP TABLE csr_indptr AS
                WITH deg AS (
                    SELECT src_idx AS node_idx, CAST(count(*) AS UINTEGER) AS degree
                    FROM edges_sorted
                    GROUP BY src_idx
                ),
                joined AS (
                    SELECT
                        n.node_idx,
                        n.node_id,
                        n.node_kind,
                        COALESCE(d.degree, CAST(0 AS UINTEGER)) AS degree
                    FROM nodes n
                    LEFT JOIN deg d ON d.node_idx = n.node_idx
                )
                SELECT
                    node_idx,
                    node_id,
                    node_kind,
                    CAST(COALESCE(SUM(CAST(degree AS UBIGINT)) OVER (
                        ORDER BY node_idx ASC ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
                    ), 0) AS UBIGINT) AS offset_start,
                    CAST(SUM(CAST(degree AS UBIGINT)) OVER (
                        ORDER BY node_idx ASC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                    ) AS UBIGINT) AS offset_end,
                    degree
                FROM joined
                ORDER BY node_idx ASC
                """
            )
            with BufferedParquetWriter(
                csr_indptr_path, CSR_INDPTR_SCHEMA, compression="zstd", compression_level=3
            ) as cw:
                reader = con.execute("SELECT * FROM csr_indptr ORDER BY node_idx").to_arrow_reader(
                    batch_size=batch_size
                )
                try:
                    wrote = False
                    for batch in reader:
                        if batch.num_rows:
                            cw.write_table(pa.Table.from_batches([batch]).cast(CSR_INDPTR_SCHEMA))
                            wrote = True
                    if not wrote:
                        cw.write_table(CSR_INDPTR_SCHEMA.empty_table())
                finally:
                    reader.close()

            prov_rows = con.execute(
                "SELECT link_source, count(*) FROM raw_edges WHERE direction = 'fr_to_docket' "
                "GROUP BY link_source ORDER BY link_source"
            ).fetchall()
            provenance_counts = {str(k): int(v) for k, v in prov_rows}

            exceeded_rows = con.execute(
                "SELECT node_id, node_kind, degree FROM csr_indptr "
                f"WHERE degree > {int(max_hub_degree)} ORDER BY degree DESC, node_id ASC"
            ).fetchall()
            hub_exceeded = [
                {"nodeId": str(nid), "nodeKind": str(nkind), "degree": int(deg)} for nid, nkind, deg in exceeded_rows
            ]
            top_hub_rows = con.execute(
                "SELECT node_id, node_kind, degree FROM csr_indptr "
                f"ORDER BY degree DESC, node_id ASC LIMIT {DEFAULT_TOP_HUBS}"
            ).fetchall()
            top_hubs = [
                {"nodeId": str(nid), "nodeKind": str(nkind), "degree": int(deg)} for nid, nkind, deg in top_hub_rows
            ]
            max_deg_row = con.execute("SELECT COALESCE(MAX(degree), 0) FROM csr_indptr").fetchone()
            max_degree = int(max_deg_row[0]) if max_deg_row else 0

    if hub_exceeded and fail_on_hub:
        raise ValueError(
            f"FSGX0001-HUB-GUARD: {len(hub_exceeded)} node(s) exceed max_hub_degree={max_hub_degree}; "
            f"top={hub_exceeded[0]}"
        )

    manifest: dict[str, Any] = {
        "format": GRAPH_STAGING_SCHEMA,
        "targetFormat": GRAPH_FORMAT_MAGIC,
        "targetLayout": GRAPH_LAYOUT_VERSION,
        "audienceScope": "public",
        "sourceTable": "fr_docket_links",
        "release_id": release_id,
        "generatedAt": datetime.now(UTC).replace(microsecond=0).isoformat().replace("+00:00", "Z"),
        "directed": True,
        "includeReverse": include_reverse,
        "nodeNamespaces": {
            "fr_document": FR_DOC_NODE_PREFIX,
            "docket": DOCKET_NODE_PREFIX,
        },
        "nodeCount": node_count,
        "edgeCount": edge_count,
        "forwardEdgeCount": sum(provenance_counts.values()),
        "provenanceCounts": provenance_counts,
        "cycleGuard": {
            "selfLoops": self_loops,
            "badBipartiteEdges": bad_bipartite,
            "bipartiteVerified": bipartite_verified,
            "forwardSubgraphDagVerified": forward_subgraph_dag_verified,
            "emittedGraphDagVerified": emitted_graph_dag_verified,
            "duplicateForwardPairs": duplicate_pairs,
        },
        "hubGuard": {
            "maxHubDegreeThreshold": max_hub_degree,
            "observedMaxDegree": max_degree,
            "exceededCount": len(hub_exceeded),
            "exceededNodes": hub_exceeded[:DEFAULT_TOP_HUBS],
            "topHubs": top_hubs,
        },
        "warnings": (
            [f"{len(hub_exceeded)} node(s) exceed hub-degree threshold {max_hub_degree}"] if hub_exceeded else []
        ),
        "files": {
            "nodes": {"path": nodes_path.name, "sha256": _sha256_file(nodes_path)},
            "edges": {"path": edges_path.name, "sha256": _sha256_file(edges_path)},
            "csrIndptr": {"path": csr_indptr_path.name, "sha256": _sha256_file(csr_indptr_path)},
        },
    }
    _write_json_atomic(manifest_path, manifest)

    return GraphBuildResult(
        output_dir=output_dir,
        nodes_path=nodes_path,
        edges_path=edges_path,
        csr_indptr_path=csr_indptr_path,
        manifest_path=manifest_path,
        node_count=node_count,
        edge_count=edge_count,
        self_loops=self_loops,
        duplicate_pairs=duplicate_pairs,
        bipartite_verified=bipartite_verified,
        forward_subgraph_dag_verified=forward_subgraph_dag_verified,
        emitted_graph_dag_verified=emitted_graph_dag_verified,
        hub_guard_exceeded_count=len(hub_exceeded),
    )


def _validate_non_empty_str(value: Any, *, field_name: str, row_desc: str) -> str:
    if not isinstance(value, str) or not value:
        raise ValueError(f"FSTX0001: {row_desc}: {field_name} must be a non-empty string, got {value!r}")
    return value


def _parse_strict_int(value: Any, *, field_name: str, row_desc: str) -> int:
    """Accept ``int`` (non-``bool``) or ASCII decimal ``str`` (published ``VARCHAR`` Parquet)."""
    if type(value) is int:
        return value
    if isinstance(value, str) and _ASCII_INT_RE.fullmatch(value):
        return int(value)
    raise ValueError(f"FSTX0001: {row_desc}: {field_name} must be an integer or ASCII decimal string, got {value!r}")


def _parse_strict_optional_bool(value: Any, *, field_name: str, row_desc: str) -> bool | None:
    """Accept ``None``, ``bool``, or exact ``"true"``/``"false"`` (never ``bool("false") == True``)."""
    if value is None:
        return None
    if type(value) is bool:
        return value
    if value == "true":
        return True
    if value == "false":
        return False
    raise ValueError(f"FSTX0001: {row_desc}: {field_name} must be bool, 'true', 'false', or null, got {value!r}")


def _encode_doc_key_at(document_kind: str, document_key: str, body_version_id: str) -> str:
    for label, val in (
        ("document_kind", document_kind),
        ("document_key", document_key),
        ("body_version_id", body_version_id),
    ):
        if "@" in val or "\x00" in val:
            raise ValueError(f"FSTX0001: {label} contains invalid delimiter/NUL under keyEncoding='at': {val!r}")
    return f"{document_kind}@{document_key}@{body_version_id}"


def _parse_and_validate_span_row(row: Mapping[str, Any], *, version_col: str) -> dict[str, Any]:
    doc_kind = _validate_non_empty_str(row.get("document_kind"), field_name="document_kind", row_desc="row")
    doc_key = _validate_non_empty_str(row.get("document_key"), field_name="document_key", row_desc=doc_kind)
    row_desc = f"{doc_kind}@{doc_key}"
    body_ver = _validate_non_empty_str(row.get(version_col), field_name=version_col, row_desc=row_desc)
    cite_kind = _validate_non_empty_str(row.get("cite_kind"), field_name="cite_kind", row_desc=row_desc)
    target_key = _validate_non_empty_str(row.get("target_key"), field_name="target_key", row_desc=row_desc)
    matched_text = _validate_non_empty_str(row.get("matched_text"), field_name="matched_text", row_desc=row_desc)

    span_start = _parse_strict_int(row.get("span_start"), field_name="span_start", row_desc=row_desc)
    span_end = _parse_strict_int(row.get("span_end"), field_name="span_end", row_desc=row_desc)
    if span_start < 0 or span_end <= span_start:
        raise ValueError(f"FSTX0001: {row_desc}: invalid span bounds [{span_start}, {span_end})")

    cp_len = span_end - span_start
    if len(matched_text) != cp_len:
        raise ValueError(
            f"FSTX0001-OFFSET-MISMATCH: {row_desc}: span length {cp_len} ({span_start}..{span_end}) "
            f"!= len(matched_text) {len(matched_text)} for {matched_text!r}"
        )
    try:
        utf8_bytes = matched_text.encode("utf-8", errors="strict")
    except UnicodeEncodeError as exc:
        raise ValueError(f"FSTX0001-UTF8-ERROR: {row_desc}: matched_text is not valid UTF-8") from exc

    target_resolved = _parse_strict_optional_bool(
        row.get("target_resolved"),
        field_name="target_resolved",
        row_desc=row_desc,
    )
    stated_by_index = _parse_strict_optional_bool(
        row.get("stated_by_index"),
        field_name="stated_by_index",
        row_desc=row_desc,
    )
    return {
        "doc_key_at": _encode_doc_key_at(doc_kind, doc_key, body_ver),
        "document_kind": doc_kind,
        "document_key": doc_key,
        "body_version_id": body_ver,
        "cite_kind": cite_kind,
        "target_key": target_key,
        "target_table": str(row["target_table"]) if row.get("target_table") is not None else None,
        "target_resolved": target_resolved,
        "target_rule": str(row["target_rule"]) if row.get("target_rule") is not None else None,
        "stated_by_index": stated_by_index,
        "span_start": span_start,
        "span_end": span_end,
        "codepoint_len": cp_len,
        "utf8_byte_len": len(utf8_bytes),
        "matched_text": matched_text,
    }


def build_citation_spans(
    input_paths: Path | Sequence[Path],
    output_dir: Path,
    *,
    texts_by_doc: Mapping[tuple[str, str, str], str] | None = None,
    text_lookup: Callable[[str, str, str], str | None] | None = None,
    allow_unverified_length_only: bool = True,
    batch_size: int = 16_384,
    memory_limit: str = "1GB",
    release_id: str | None = None,
) -> CitationSpanBuildResult:
    """Stream ``document_citations`` into sorted staging Parquet targeting ``FSTX0001``.

    Pass 1 validates row shapes (including published all-``VARCHAR`` schemas) and writes a
    temporary Parquet file; DuckDB sorts disk-spilled by ``(doc_key_at, span_start, ...)``;
    Pass 2 walks each document's text **once** with an incremental UTF-8 byte cursor so
    offset verification runs in ``O(L + sum|span_i|)`` time and ``O(L)`` peak text memory.
    """
    if texts_by_doc is not None and text_lookup is not None:
        raise ValueError("Supply at most one of texts_by_doc or text_lookup")
    if batch_size <= 0:
        raise ValueError(f"batch_size must be positive, got {batch_size!r}")

    resolver: Callable[[str, str, str], str | None] | None = (
        text_lookup
        if text_lookup is not None
        else ((lambda k, d, v: texts_by_doc.get((k, d, v))) if texts_by_doc is not None else None)
    )

    files = _expand_parquet_files(input_paths)
    first_cols = set(pq.read_schema(files[0]).names)
    version_col = "body_version_id" if "body_version_id" in first_cols else "text_sha256"
    required_cols = {
        "document_kind",
        "document_key",
        version_col,
        "cite_kind",
        "target_key",
        "span_start",
        "span_end",
        "matched_text",
    }
    for fp in files:
        avail = set(pq.read_schema(fp).names)
        missing = sorted(required_cols - avail)
        if missing:
            raise ValueError(f"{fp}: document_citations input missing required columns {missing}")

    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    spans_path = output_dir / "spans.parquet"
    manifest_path = output_dir / "citation_spans_manifest.json"

    row_count = 0
    verified_count = 0
    length_only_count = 0
    multibyte_span_count = 0
    resolved_count = 0

    with TemporaryDirectory(prefix=".fstx-tmp-", dir=output_dir) as tmp_str:
        tmp_unsorted = Path(tmp_str) / "spans_unsorted.parquet"
        batch_rows: list[dict[str, Any]] = []
        with BufferedParquetWriter(tmp_unsorted, _PRE_SPANS_SCHEMA, compression="zstd", compression_level=3) as writer:
            for fp in files:
                pf = pq.ParquetFile(fp)
                avail = set(pf.schema_arrow.names)
                optional = [
                    c for c in ("target_table", "target_resolved", "target_rule", "stated_by_index") if c in avail
                ]
                cols = [*sorted(required_cols), *optional]
                for batch in pf.iter_batches(batch_size=batch_size, columns=cols):
                    for raw in batch.to_pylist():
                        shaped = _parse_and_validate_span_row(raw, version_col=version_col)
                        batch_rows.append(shaped)
                        row_count += 1
                        if len(batch_rows) >= batch_size:
                            writer.write_table(pa.Table.from_pylist(batch_rows, schema=_PRE_SPANS_SCHEMA))
                            batch_rows.clear()
            if batch_rows:
                writer.write_table(pa.Table.from_pylist(batch_rows, schema=_PRE_SPANS_SCHEMA))
                batch_rows.clear()
            elif row_count == 0:
                writer.write_table(_PRE_SPANS_SCHEMA.empty_table())

        # Pass 2: stream sorted by (doc_key_at, span_start) so each doc's text is validated
        # and encoded ONCE, with incremental UTF-8 byte offsets in O(L + sum|span_i|).
        cur_doc_key: str | None = None
        cur_doc_text: str | None = None
        cur_doc_bytes: bytes | None = None
        cur_cp = 0
        cur_byte = 0
        out_rows: list[dict[str, Any]] = []

        with duckdb.connect() as con:
            con.execute("SET threads = 1")
            con.execute(f"SET memory_limit = {_sql_lit(memory_limit)}")
            con.execute("SET preserve_insertion_order = false")
            con.execute(f"SET temp_directory = {_sql_lit(tmp_str)}")
            with BufferedParquetWriter(spans_path, SPANS_SCHEMA, compression="zstd", compression_level=3) as out_writer:
                reader = con.execute(
                    f"SELECT * FROM read_parquet({_sql_lit(str(tmp_unsorted))}) "
                    "ORDER BY doc_key_at ASC, span_start ASC, span_end ASC, cite_kind ASC, target_key ASC"
                ).to_arrow_reader(batch_size=batch_size)
                try:
                    for batch in reader:
                        for row in batch.to_pylist():
                            dkey = row["doc_key_at"]
                            if dkey != cur_doc_key:
                                cur_doc_key = dkey
                                cur_cp = 0
                                cur_byte = 0
                                cur_doc_text = (
                                    resolver(row["document_kind"], row["document_key"], row["body_version_id"])
                                    if resolver is not None
                                    else None
                                )
                                if cur_doc_text is not None:
                                    try:
                                        cur_doc_bytes = cur_doc_text.encode("utf-8", errors="strict")
                                    except UnicodeEncodeError as exc:
                                        raise ValueError(
                                            f"FSTX0001-UTF8-ERROR: {dkey}: document text is not valid UTF-8"
                                        ) from exc
                                else:
                                    cur_doc_bytes = None

                            span_start = row["span_start"]
                            span_end = row["span_end"]
                            matched_text = row["matched_text"]
                            utf8_byte_len = row["utf8_byte_len"]

                            if cur_doc_text is not None and cur_doc_bytes is not None:
                                if span_end > len(cur_doc_text):
                                    raise ValueError(
                                        f"FSTX0001-OFFSET-OOB: {dkey}: span_end={span_end} "
                                        f"exceeds text length {len(cur_doc_text)}"
                                    )
                                sliced = cur_doc_text[span_start:span_end]
                                if sliced != matched_text:
                                    raise ValueError(
                                        f"FSTX0001-TEXT-MISMATCH: {dkey}: text[{span_start}:{span_end}]="
                                        f"{sliced!r} != {matched_text!r}"
                                    )
                                # Because rows for dkey are sorted ascending by span_start, cur_cp <= span_start always holds.
                                if span_start > cur_cp:
                                    cur_byte += len(cur_doc_text[cur_cp:span_start].encode("utf-8", errors="strict"))
                                    cur_cp = span_start
                                byte_start = cur_byte
                                byte_end = byte_start + utf8_byte_len
                                if cur_doc_bytes[byte_start:byte_end] != matched_text.encode("utf-8", errors="strict"):
                                    raise ValueError(
                                        f"FSTX0001-BYTE-MISMATCH: {dkey}: UTF-8 slice [{byte_start}:{byte_end}] "
                                        "disagrees with matched_text"
                                    )
                                alignment_status = "verified"
                                verified_count += 1
                            else:
                                if not allow_unverified_length_only:
                                    raise ValueError(
                                        f"FSTX0001-MISSING-TEXT: {dkey} missing normalized source text for offset verification"
                                    )
                                byte_start = None
                                byte_end = None
                                alignment_status = "length_only"
                                length_only_count += 1

                            if utf8_byte_len != row["codepoint_len"]:
                                multibyte_span_count += 1
                            if row["target_resolved"] is True:
                                resolved_count += 1

                            out_rows.append(
                                {
                                    **row,
                                    "byte_start": byte_start,
                                    "byte_end": byte_end,
                                    "offset_unit": "unicode_codepoint",
                                    "alignment_status": alignment_status,
                                }
                            )
                            if len(out_rows) >= batch_size:
                                out_writer.write_table(pa.Table.from_pylist(out_rows, schema=SPANS_SCHEMA))
                                out_rows.clear()
                finally:
                    reader.close()
                if out_rows:
                    out_writer.write_table(pa.Table.from_pylist(out_rows, schema=SPANS_SCHEMA))
                    out_rows.clear()
                elif row_count == 0:
                    out_writer.write_table(SPANS_SCHEMA.empty_table())

    manifest: dict[str, Any] = {
        "format": CITATION_SPANS_STAGING_SCHEMA,
        "targetFormat": SPAN_SIDECAR_FORMAT_MAGIC,
        "audienceScope": "public",
        "sourceTable": "document_citations",
        "release_id": release_id,
        "generatedAt": datetime.now(UTC).replace(microsecond=0).isoformat().replace("+00:00", "Z"),
        "versionColumn": version_col,
        "offsetUnit": "unicode_codepoint",
        "byteOffsetEncoding": "utf-8",
        "rowCount": row_count,
        "verifiedCount": verified_count,
        "lengthOnlyCount": length_only_count,
        "multibyteSpanCount": multibyte_span_count,
        "resolvedCount": resolved_count,
        "files": {
            "spans": {"path": spans_path.name, "sha256": _sha256_file(spans_path)},
        },
    }
    _write_json_atomic(manifest_path, manifest)

    return CitationSpanBuildResult(
        output_dir=output_dir,
        spans_path=spans_path,
        manifest_path=manifest_path,
        row_count=row_count,
        verified_count=verified_count,
        length_only_count=length_only_count,
        multibyte_span_count=multibyte_span_count,
    )
