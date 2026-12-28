"""Off-VM streaming ``fast-search`` pack builder and manifest specs for core SpicyRegs collections.

Exports engine-agnostic DDK search/graph manifests, ``migrate_to_fast_search.py``-ready
``dataset.json`` files, and pack-ready streaming Parquet artifacts covering the five core
regulatory/court collections (``comments_search``, ``federal_register_documents``, ``legislation``,
``rulemaking_dockets``, ``court_opinions``), plus Parquet staging exporters for
``fr_docket_links`` (targeting ``FSGX0001`` / ``csr-v2``) and ``document_citations`` (targeting
``FSTX0001``).

Staging manifests are labeled honestly as staging schemas rather than stamping binary container
magics onto Parquet/JSON outputs. Existing SereneDB builders (``build_engine_citations.py``,
``build_comments_search.py``, ``search_views.py``) and ``spicy_regs.key_index`` (sorted range/ZIP
Parquet key indexes) remain untouched.
"""

from spicy_regs.search_pack.bm25_stats import (
    BM25_FORMAT_MAGIC,
    DEFAULT_TOKENIZER,
    FORBIDDEN_BM25_FORMATS,
    LEAN4_T4_RULE,
    GlobalBm25Accumulator,
    GlobalBm25Stats,
    ShardBm25Stats,
    bm25_idf,
    bm25_score,
    merge_shard_stats,
    tokenize_text,
    validate_bm25_manifest,
)
from spicy_regs.search_pack.builder import (
    CollectionBuildResult,
    ShardBuildResult,
    build_collection_pack,
    build_core_pack_plan,
    encode_exact_key,
    encode_exact_key_with_mode,
)
from spicy_regs.search_pack.graph_spans import (
    CITATION_SPANS_STAGING_SCHEMA,
    GRAPH_STAGING_SCHEMA,
    CitationSpanBuildResult,
    GraphBuildResult,
    build_citation_spans,
    build_fr_docket_graph,
)
from spicy_regs.search_pack.specs import (
    CORE_COLLECTION_NAMES,
    EXACT_KEY_FORMAT_MAGIC,
    FACET_BITMAP_FORMAT_MAGIC,
    GRAPH_FORMAT_MAGIC,
    GRAPH_LAYOUT_VERSION,
    KEY_INDEX_PRESERVATION_NOTE,
    PACK_MANIFEST_SCHEMA,
    SPAN_SIDECAR_FORMAT_MAGIC,
    CoreCollectionSpec,
    SourcePackSpec,
    build_core_collection_specs,
    get_core_collection_spec,
)

__all__ = [
    "BM25_FORMAT_MAGIC",
    "CITATION_SPANS_STAGING_SCHEMA",
    "CORE_COLLECTION_NAMES",
    "DEFAULT_TOKENIZER",
    "EXACT_KEY_FORMAT_MAGIC",
    "FACET_BITMAP_FORMAT_MAGIC",
    "FORBIDDEN_BM25_FORMATS",
    "GRAPH_FORMAT_MAGIC",
    "GRAPH_LAYOUT_VERSION",
    "GRAPH_STAGING_SCHEMA",
    "KEY_INDEX_PRESERVATION_NOTE",
    "LEAN4_T4_RULE",
    "PACK_MANIFEST_SCHEMA",
    "SPAN_SIDECAR_FORMAT_MAGIC",
    "CitationSpanBuildResult",
    "CollectionBuildResult",
    "CoreCollectionSpec",
    "GlobalBm25Accumulator",
    "GlobalBm25Stats",
    "GraphBuildResult",
    "ShardBm25Stats",
    "ShardBuildResult",
    "SourcePackSpec",
    "bm25_idf",
    "bm25_score",
    "build_citation_spans",
    "build_collection_pack",
    "build_core_collection_specs",
    "build_core_pack_plan",
    "build_fr_docket_graph",
    "encode_exact_key",
    "encode_exact_key_with_mode",
    "get_core_collection_spec",
    "merge_shard_stats",
    "tokenize_text",
    "validate_bm25_manifest",
]
