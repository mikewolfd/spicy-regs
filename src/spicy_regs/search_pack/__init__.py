"""Off-VM streaming ``fast-search`` pack builder and manifest specs for the SpicyRegs search collections.

Exports engine-agnostic DDK search/graph manifests, ``migrate_to_fast_search.py``-ready
``dataset.json`` files, and pack-ready streaming Parquet artifacts covering all 23 collections: the five
core regulatory/court ones (``comments_search``, ``federal_register_documents``, ``legislation``,
``rulemaking_dockets``, ``court_opinions``) and the eighteen derived from ``ddk_bridge`` and
``search_views``, the largest split across archives. Also Parquet staging exporters for
``fr_docket_links`` (targeting ``FSGX0001`` / ``csr-v2``) and ``document_citations`` (targeting
``FSTX0001``). ``comment_uniqueness`` holds the docket and agency tables on mass form-letter campaigns
vs. unique submissions.

Graph and span staging manifests are labeled honestly as staging schemas rather than stamping binary
container magics onto Parquet/JSON outputs. The ``multi_shard_manifest_staging.json`` of a split pack is in
``fast-search``'s own format: it states the archive to come, under a name that no reader takes for one.

Existing SereneDB builders (``build_engine_citations.py``, ``build_comments_search.py``,
``search_views.py``) and ``spicy_regs.key_index`` (sorted range/ZIP Parquet key indexes) remain untouched.
"""

from spicy_regs.search_pack.bm25_stats import (
    BM25_FORMAT_MAGIC,
    DEFAULT_TOKENIZER,
    FORBIDDEN_BM25_FORMATS,
    LEAN4_T4_RULE,
    SINGLE_ARCHIVE_FORMAT_MAGIC,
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
    CORPUS_STATS_FILE,
    MULTI_SHARD_SCHEMA,
    SHARD_COLUMN,
    CollectionBuildResult,
    ShardBuildResult,
    build_all_pack_plan,
    build_collection_pack,
    build_core_pack_plan,
    encode_exact_key,
    encode_exact_key_with_mode,
    shard_index,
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
    ALL_COLLECTION_NAMES,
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
    build_all_collection_specs,
    build_core_collection_specs,
    get_collection_spec,
    get_core_collection_spec,
)

__all__ = [
    "ALL_COLLECTION_NAMES",
    "BM25_FORMAT_MAGIC",
    "CITATION_SPANS_STAGING_SCHEMA",
    "CORE_COLLECTION_NAMES",
    "CORPUS_STATS_FILE",
    "DEFAULT_TOKENIZER",
    "EXACT_KEY_FORMAT_MAGIC",
    "FACET_BITMAP_FORMAT_MAGIC",
    "FORBIDDEN_BM25_FORMATS",
    "GRAPH_FORMAT_MAGIC",
    "GRAPH_LAYOUT_VERSION",
    "GRAPH_STAGING_SCHEMA",
    "KEY_INDEX_PRESERVATION_NOTE",
    "LEAN4_T4_RULE",
    "MULTI_SHARD_SCHEMA",
    "PACK_MANIFEST_SCHEMA",
    "SHARD_COLUMN",
    "SINGLE_ARCHIVE_FORMAT_MAGIC",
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
    "build_all_collection_specs",
    "build_all_pack_plan",
    "build_citation_spans",
    "build_collection_pack",
    "build_core_collection_specs",
    "build_core_pack_plan",
    "build_fr_docket_graph",
    "encode_exact_key",
    "encode_exact_key_with_mode",
    "get_collection_spec",
    "get_core_collection_spec",
    "merge_shard_stats",
    "shard_index",
    "tokenize_text",
    "validate_bm25_manifest",
]
