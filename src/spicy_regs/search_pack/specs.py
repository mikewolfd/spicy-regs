"""Declarative ``fast-search`` collection specs derived from existing SpicyRegs registries.

Decouples DDK provenance metadata (``to_ddk_source_map_target()``) from physical extraction bindings
(``text_source_columns``, ``facet_column_map``, ``date_column``, ``join_spec``,
``nullable_key_fields``, ``allow_at_in_free_text_keys``, ``allow_duplicate_keys``) so FK/prose
provenance columns are never copied as literal facets or dates, and ``court_opinions`` joins
``court_opinion_texts`` + ``court_opinion_clusters`` + ``court_opinions``.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass, field
from functools import lru_cache
from pathlib import Path
from typing import Any

from spicy_regs import ddk_bridge, key_index
from spicy_regs.search_pack.bm25_stats import (
    BM25_FORMAT_MAGIC,
    DEFAULT_TOKENIZER,
    FORBIDDEN_BM25_FORMATS,
    LEAN4_T4_RULE,
)
from spicy_regs.transforms import build_comments_search, search_views

PACK_MANIFEST_SCHEMA = "spicy-regs.fast-search-pack.v1"
EXACT_KEY_FORMAT_MAGIC = "FSEK0002"
FACET_BITMAP_FORMAT_MAGIC = "FSROAR01"
GRAPH_FORMAT_MAGIC = "FSGX0001"
GRAPH_LAYOUT_VERSION = "csr-v2"
SPAN_SIDECAR_FORMAT_MAGIC = "FSTX0001"

CORE_COLLECTION_NAMES: tuple[str, ...] = (
    "comments_search",
    "federal_register_documents",
    "legislation",
    "rulemaking_dockets",
    "court_opinions",
)

KEY_INDEX_PRESERVATION_NOTE = (
    "spicy_regs.key_index remains 100% intact for sorted range and ZIP-prefix Parquet scans "
    "across declared record identities and SECOND_KEYS that hash-sharded FSEK0002 exact-key "
    "indexes do not cover."
)

_WAVE_SOURCEMAP_PATH = Path(__file__).resolve().parent.parent / "ddk_search_wave_sourcemap.json"


@dataclass(frozen=True, slots=True)
class SourceExtractionBinding:
    """Physical column, join, key-nullability, and hygiene contract for one source table."""

    default_source_id: str
    title_column: str | None
    text_source_columns: tuple[str, ...]
    facet_column_map: Mapping[str, tuple[str, ...]]
    date_column: str | None
    identifiers_columns: tuple[str, ...] = ()
    html_clean_columns: Mapping[str, str] = field(default_factory=dict)
    nullable_key_fields: frozenset[str] = frozenset()
    allow_at_in_free_text_keys: frozenset[str] = frozenset()
    allow_duplicate_keys: bool = False
    join_spec: Mapping[str, Any] | None = None


@dataclass(frozen=True, slots=True)
class SourcePackSpec:
    """Normalized ``FSEK0002`` / ``FSBM0003`` / ``FSROAR01`` packing spec for one source table."""

    source_id: str
    default_source_id: str
    table_name: str
    search_collection: str
    key_fields: tuple[str, ...]
    key_encoding: str | None
    # Physical extraction bindings (decoupled from DDK provenance below):
    title_column: str | None
    text_source_columns: tuple[str, ...]
    facet_column_map: Mapping[str, tuple[str, ...]]
    date_column: str | None
    identifiers_columns: tuple[str, ...]
    html_clean_columns: Mapping[str, str]
    nullable_key_fields: frozenset[str]
    allow_at_in_free_text_keys: frozenset[str]
    allow_duplicate_keys: bool
    join_spec: Mapping[str, Any] | None
    # DDK provenance metadata (verbatim from ddk_bridge / wave sourcemap):
    snippet_source_fields: Mapping[str, tuple[str, ...]]
    derived_field_sources: Mapping[str, tuple[str, ...]]
    source_url_field: str | None = None

    @property
    def facet_fields(self) -> tuple[str, ...]:
        return tuple(self.facet_column_map.keys())

    def exact_key_spec(self) -> dict[str, Any]:
        """Return the ``FSEK0002`` exact-key descriptor for this source."""
        return {
            "format": EXACT_KEY_FORMAT_MAGIC,
            "table": self.table_name,
            "keyFields": list(self.key_fields),
            "keyEncoding": self.key_encoding,
            "nullableKeyFields": sorted(self.nullable_key_fields),
            "allowAtInFreeTextKeys": sorted(self.allow_at_in_free_text_keys),
            "allowDuplicateKeys": self.allow_duplicate_keys,
            "hashSharded": True,
            "composite": len(self.key_fields) > 1,
        }

    def to_ddk_source_map_target(self) -> dict[str, Any]:
        """Return an engine-agnostic ``urn:ddk:search:source-map`` entry."""
        target: dict[str, Any] = {
            "dataset": self.table_name.replace("_", "-"),
            "searchCollection": self.search_collection,
        }
        if self.key_fields:
            target["keyFields"] = list(self.key_fields)
            if self.key_encoding is not None:
                target["keyEncoding"] = self.key_encoding
        if self.source_url_field is not None:
            target["sourceUrlField"] = self.source_url_field
        target["snippetSourceFields"] = {k: list(v) for k, v in self.snippet_source_fields.items()}
        if self.derived_field_sources:
            target["derivedFieldSources"] = {k: list(v) for k, v in self.derived_field_sources.items()}
        return target


@dataclass(frozen=True, slots=True)
class CoreCollectionSpec:
    """Declarative pack contract for one core regulatory/court collection."""

    name: str
    label: str
    sources: tuple[SourcePackSpec, ...]
    facet_fields: tuple[str, ...]
    preserved_second_keys: tuple[tuple[str, tuple[str, ...]], ...]

    def to_plan_dict(self, *, release_id: str | None = None) -> dict[str, Any]:
        """Render an engine-agnostic collection pack plan without reading Parquet payloads."""
        join_specs = {src.source_id: dict(src.join_spec) for src in self.sources if src.join_spec is not None}
        return {
            "schema_version": PACK_MANIFEST_SCHEMA,
            "collection": self.name,
            "label": self.label,
            "release_id": release_id,
            "bm25": {
                "format": BM25_FORMAT_MAGIC,
                "scope": "global_additive",
                "tokenizer": DEFAULT_TOKENIZER,
                "forbiddenFormats": sorted(FORBIDDEN_BM25_FORMATS),
                "calibrationRule": LEAN4_T4_RULE,
            },
            "exactKey": {
                "format": EXACT_KEY_FORMAT_MAGIC,
                "sources": {src.source_id: src.exact_key_spec() for src in self.sources},
            },
            "facets": {
                "format": FACET_BITMAP_FORMAT_MAGIC,
                "fields": list(self.facet_fields),
            },
            **({"joins": join_specs} if join_specs else {}),
            "keyIndexesPreserved": {
                "module": "spicy_regs.key_index",
                "secondKeysCount": len(key_index.SECOND_KEYS),
                "reason": KEY_INDEX_PRESERVATION_NOTE,
                "preservedSecondKeys": [
                    {"table": table, "columns": list(cols)} for table, cols in self.preserved_second_keys
                ],
            },
            "ddkSourceMap": {
                "extension": ddk_bridge.SEARCH_SOURCE_MAP_EXT,
                "targets": {src.source_id: src.to_ddk_source_map_target() for src in self.sources},
            },
        }


# Explicit physical extraction bindings for every source in the 5 core collections.
# Zero FK/prose provenance columns are copied into literal facet or date slots.
_PHYSICAL_BINDINGS: dict[str, SourceExtractionBinding] = {
    "federal_register_documents": SourceExtractionBinding(
        default_source_id="federal_register_documents",
        title_column="title",
        text_source_columns=("title", "abstract", "action", "disposition_notes", "executive_order_notes"),
        facet_column_map={
            "agencies": ("agency_names",),
            "document_type": ("type",),
            "subtype": ("subtype",),
            "docket_ids": ("docket_ids",),
            "regulation_id_numbers": ("regulation_id_numbers",),
            "cfr_references": ("cfr_references",),
            "topics": ("topics",),
        },
        date_column="publication_date",
        identifiers_columns=("document_number", "docket_ids", "regulation_id_numbers"),
    ),
    "congress_bills": SourceExtractionBinding(
        default_source_id="congress_bills",
        title_column="title",
        text_source_columns=(
            "title",
            "short_title",
            "policy_area",
            "sponsor_full_name",
            "latest_action_text",
            "constitutional_authority_statement_text",
        ),
        facet_column_map={
            "origin_chamber": ("origin_chamber",),
            "bill_type": ("bill_type",),
            "stage": ("stage",),
            "policy_area": ("policy_area",),
            "congress": ("congress",),
        },
        date_column="introduced_date",
        identifiers_columns=("bill_id", "public_law_number", "statutes_at_large_cite", "sponsor_bioguide_id"),
        html_clean_columns={"constitutional_authority_statement_text": "constitutional_authority"},
    ),
    "bill_publisher_summaries": SourceExtractionBinding(
        default_source_id="bill_publisher_summaries",
        title_column="action_desc",
        text_source_columns=("action_desc", "summary_html"),
        facet_column_map={
            "summary_version_code": ("summary_version_code",),
            "action_desc": ("action_desc",),
        },
        date_column="action_date",
        identifiers_columns=("bill_id", "summary_version_code"),
        html_clean_columns={"summary_html": "bill_summary_html"},
    ),
    "uscode_edition_sections": SourceExtractionBinding(
        default_source_id="uscode_edition_sections",
        title_column="native_identifier",
        text_source_columns=("native_identifier", "source_context", "body_text"),
        facet_column_map={
            "source_kind": ("source_kind",),
            "edition_id": ("edition_id",),
        },
        date_column=None,  # edition_id is not an ISO date
        identifiers_columns=("observation_id", "native_identifier", "edition_id"),
    ),
    "statute_compilation_sections": SourceExtractionBinding(
        default_source_id="statute_compilation_sections",
        title_column="heading",
        text_source_columns=("heading", "section_number", "body"),
        facet_column_map={
            "section_namespace": ("section_namespace",),
        },
        date_column="observed_at",
        identifiers_columns=("compilation_id", "publisher_identifier", "section_number"),
    ),
    "law_sections": SourceExtractionBinding(
        default_source_id="law_sections",
        title_column="heading",
        text_source_columns=("heading", "section_number", "body"),
        facet_column_map={
            "section_number": ("section_number",),
        },
        date_column=None,  # law_id is not an ISO date
        identifiers_columns=("law_id", "publisher_identifier", "section_number"),
    ),
    "amendments": SourceExtractionBinding(
        default_source_id="amendments",
        title_column="purpose",
        text_source_columns=("purpose", "description", "latest_action_text"),
        facet_column_map={
            "chamber": ("chamber",),
            "amendment_type": ("amendment_type",),
            "congress": ("congress",),
        },
        date_column="proposed_date",
        identifiers_columns=("amendment_id", "amended_bill_id", "amended_amendment_id", "sponsor_bioguide_id"),
    ),
    "cbo_cost_estimates": SourceExtractionBinding(
        default_source_id="cbo_cost_estimates",
        title_column="title",
        text_source_columns=("title", "description"),
        facet_column_map={
            "bill_type": ("bill_type",),
            "congress": ("congress",),
        },
        date_column="pub_date",
        identifiers_columns=("bill_id", "publication_id", "title_bill_id"),
    ),
    "executive_order_observations": SourceExtractionBinding(
        default_source_id="executive_order_observations",
        title_column="title",
        text_source_columns=("title", "president_name", "disposition_notes", "executive_order_notes", "body_text"),
        facet_column_map={
            "president_identifier": ("president_identifier",),
            "publication_year": ("publication_year",),
        },
        date_column="signing_date",
        identifiers_columns=("executive_order_number", "document_number", "source_record_id"),
    ),
    "unified_agenda": SourceExtractionBinding(
        default_source_id="unified_agenda",
        title_column="title",
        text_source_columns=("title", "agency_name", "rule_stage", "abstract"),
        facet_column_map={
            "agency_code": ("agency_code",),
            "rule_stage": ("rule_stage",),
            "rin_status": ("rin_status",),
            "priority_category": ("priority_category",),
            "agenda_edition": ("agenda_edition",),
        },
        date_column="first_action_date",
        identifiers_columns=("rin", "agenda_edition", "parent_rin", "child_rins"),
        html_clean_columns={"abstract": "unified_agenda_abstract"},
    ),
    "dockets": SourceExtractionBinding(
        default_source_id="dockets",
        title_column="title",
        text_source_columns=("title", "docket_type", "agency_code", "abstract"),
        facet_column_map={
            "agency_code": ("agency_code",),
            "docket_type": ("docket_type",),
        },
        date_column="modify_date",
        identifiers_columns=("docket_id", "rin"),
    ),
    "proceedings": SourceExtractionBinding(
        default_source_id="proceedings",
        title_column="title",
        text_source_columns=("title", "agency_code", "current_stage"),
        facet_column_map={
            "agency_code": ("agency_code",),
            "current_stage": ("current_stage",),
            "docket_ids": ("docket_ids",),
            "rins": ("rins",),
        },
        date_column=None,  # proceeding_id is not an ISO date
        identifiers_columns=("proceeding_id", "rin", "rins", "docket_ids", "fr_document_numbers"),
    ),
    "oira_reviews": SourceExtractionBinding(
        default_source_id="oira_reviews",
        title_column="title",
        text_source_columns=("title", "agency_name", "stage", "review_status", "review_outcome"),
        facet_column_map={
            "agency_code": ("agency_code",),
            "stage": ("stage",),
            "review_status": ("review_status",),
            "review_outcome": ("review_outcome",),
        },
        date_column="received_date",
        identifiers_columns=("rin",),
        nullable_key_fields=frozenset(
            {"agency_code", "stage", "received_date", "concluded_date", "title", "source_sha256"}
        ),
        allow_at_in_free_text_keys=frozenset({"title"}),
        allow_duplicate_keys=False,
    ),
    "oira_meetings": SourceExtractionBinding(
        default_source_id="oira_meetings",
        title_column="title",
        text_source_columns=(
            "title",
            "summary",
            "requestor_organization",
            "requestor_name",
            "agency_name",
            "rule_stage",
        ),
        facet_column_map={
            "agency_code": ("agency_code",),
            "rule_stage": ("rule_stage",),
            "meeting_status": ("meeting_status",),
        },
        date_column="meeting_date",
        identifiers_columns=("rin", "meeting_id"),
        nullable_key_fields=frozenset({"rin", "meeting_date", "requestor_organization", "requestor_name"}),
        allow_at_in_free_text_keys=frozenset({"requestor_organization", "requestor_name"}),
        allow_duplicate_keys=True,  # civic_oira_meetings.py: "Search keys can repeat"
    ),
}

COURT_OPINIONS_JOIN_SPEC: dict[str, Any] = {
    "primaryTable": "court_opinion_texts",
    "joins": [
        {"table": "court_opinion_clusters", "type": "left", "on": ["cluster_id"]},
        {"table": "court_opinions", "type": "left", "on": ["opinion_id"]},
    ],
    "bodyColumns": ["markdown"],
    "clusterColumns": [
        "case_name",
        "case_name_full",
        "court_id",
        "court_jurisdiction",
        "date_filed",
        "precedential_status",
        "cl_docket_id",
        "syllabus",
        "headnotes",
        "summary",
        "headmatter",
        "absolute_url",
    ],
    "opinionColumns": ["opinion_type", "author_str", "per_curiam"],
}


def _spec_from_ddk_mapping(mapping: ddk_bridge.SearchSourceMapping) -> SourcePackSpec:
    binding = _PHYSICAL_BINDINGS[mapping.source_id]
    return SourcePackSpec(
        source_id=mapping.source_id,
        default_source_id=binding.default_source_id,
        table_name=mapping.table_name,
        search_collection=mapping.search_collection,
        key_fields=tuple(mapping.key_fields),
        key_encoding=mapping.key_encoding,
        title_column=binding.title_column,
        text_source_columns=binding.text_source_columns,
        facet_column_map=dict(binding.facet_column_map),
        date_column=binding.date_column,
        identifiers_columns=binding.identifiers_columns,
        html_clean_columns=dict(binding.html_clean_columns),
        nullable_key_fields=binding.nullable_key_fields,
        allow_at_in_free_text_keys=binding.allow_at_in_free_text_keys,
        allow_duplicate_keys=binding.allow_duplicate_keys,
        join_spec=binding.join_spec,
        snippet_source_fields={k: tuple(v) for k, v in mapping.snippet_source_fields.items()},
        derived_field_sources={k: tuple(v) for k, v in mapping.derived_field_sources.items()},
        source_url_field=mapping.source_url_field,
    )


def _build_comments_search_source_spec() -> SourcePackSpec:
    manifest = search_views.build_comments_search_manifest()
    schema_cols = set(build_comments_search.COMMENTS_SEARCH_SCHEMA.names)
    labels = tuple(manifest["fields"]["labels"].keys())
    for col in ("title", "comment_text", "organization", *labels, "comment_id", "identifiers", "source_url"):
        if col not in schema_cols:
            raise ValueError(f"comments_search schema drift: missing expected column {col!r}")
    return SourcePackSpec(
        source_id="comments_search",
        default_source_id="regulations_comments",  # matches build_comments_search.py & ddk/serenedb_policy.py
        table_name="comments_search",
        search_collection="comments_search",
        key_fields=("comment_id",),
        key_encoding="raw",
        title_column="title",
        text_source_columns=("title", "comment_text", "organization"),
        facet_column_map={
            "agency_code": ("agency_code",),
            "docket_id": ("docket_id",),
            "document_type": ("document_type",),
            "has_attachments": ("has_attachments",),
        },
        date_column="posted_date",
        identifiers_columns=("identifiers",),
        html_clean_columns={},
        nullable_key_fields=frozenset(),
        allow_at_in_free_text_keys=frozenset(),
        allow_duplicate_keys=False,
        join_spec=None,
        snippet_source_fields={
            "title": ("title",),
            "summary": ("organization",),
            "body": ("comment_text",),
        },
        derived_field_sources={
            "agency_code": ("agency_code",),
            "docket_id": ("docket_id",),
            "document_type": ("document_type",),
            "has_attachments": ("has_attachments",),
            "posted_date": ("posted_date",),
            "identifiers": ("identifiers",),
            "source_url": ("source_url",),
        },
        source_url_field="source_url",
    )


def _load_wave_mapping(source_id: str) -> ddk_bridge.SearchSourceMapping:
    doc = json.loads(_WAVE_SOURCEMAP_PATH.read_text(encoding="utf-8"))
    raw = doc.get("ddk_sourcemap", {}).get(source_id)
    if not isinstance(raw, dict):
        raise ValueError(f"Missing {source_id!r} in {_WAVE_SOURCEMAP_PATH}")
    return ddk_bridge.search_source_mapping_from_dict(source_id, raw)


def _preserved_keys_for_tables(tables: set[str]) -> tuple[tuple[str, tuple[str, ...]], ...]:
    return tuple((tbl, cols) for tbl, cols in key_index.SECOND_KEYS if tbl in tables)


@lru_cache(maxsize=1)
def build_core_collection_specs() -> dict[str, CoreCollectionSpec]:
    """Build specs for all five core regulatory/court collections."""
    specs: dict[str, CoreCollectionSpec] = {}

    comments_src = _build_comments_search_source_spec()
    specs["comments_search"] = CoreCollectionSpec(
        name="comments_search",
        label="Federal Public Comments",
        sources=(comments_src,),
        facet_fields=comments_src.facet_fields,
        preserved_second_keys=_preserved_keys_for_tables({"comments", "documents"}),
    )

    collection_meta = {
        "federal_register_documents": (
            "Federal Register Documents",
            {"federal_register_documents", "federal_register"},
        ),
        "legislation": ("Legislation & Statutes", set()),
        "rulemaking_dockets": ("Rulemaking Dockets & Reviews", set()),
    }
    for col_name, (label, extra_tables) in collection_meta.items():
        mappings = ddk_bridge.SEARCH_SOURCES_BY_COLLECTION[col_name]
        sources = tuple(_spec_from_ddk_mapping(m) for m in mappings)
        facet_union = tuple(
            dict.fromkeys(
                [
                    *(("source_id",) if len(sources) > 1 else ()),
                    *(f for src in sources for f in src.facet_fields),
                ]
            )
        )
        tables = {src.table_name for src in sources} | extra_tables
        specs[col_name] = CoreCollectionSpec(
            name=col_name,
            label=label,
            sources=sources,
            facet_fields=facet_union,
            preserved_second_keys=_preserved_keys_for_tables(tables),
        )

    court_mapping = _load_wave_mapping("court_opinions")
    court_src = SourcePackSpec(
        source_id=court_mapping.source_id,
        default_source_id=court_mapping.source_id,
        table_name=court_mapping.table_name,
        search_collection=court_mapping.search_collection,
        key_fields=tuple(court_mapping.key_fields),
        key_encoding=court_mapping.key_encoding,
        title_column="case_name",
        text_source_columns=(
            "case_name",
            "case_name_full",
            "syllabus",
            "headnotes",
            "summary",
            "headmatter",
            "markdown",
            "author_str",
        ),
        facet_column_map={
            "court_id": ("court_id",),
            "court_jurisdiction": ("court_jurisdiction",),
            "opinion_type": ("opinion_type",),
            "precedential_status": ("precedential_status",),
        },
        date_column="date_filed",
        identifiers_columns=("opinion_id", "cluster_id", "cl_docket_id"),
        html_clean_columns={
            "syllabus": "court_cluster_html",
            "headnotes": "court_cluster_html",
            "summary": "court_cluster_html",
            "headmatter": "court_cluster_html",
            "markdown": "court_opinion_markdown",
        },
        nullable_key_fields=frozenset(),
        allow_at_in_free_text_keys=frozenset(),
        allow_duplicate_keys=False,
        join_spec=COURT_OPINIONS_JOIN_SPEC,
        snippet_source_fields={k: tuple(v) for k, v in court_mapping.snippet_source_fields.items()},
        derived_field_sources={k: tuple(v) for k, v in court_mapping.derived_field_sources.items()},
        source_url_field="absolute_url",
    )
    specs["court_opinions"] = CoreCollectionSpec(
        name="court_opinions",
        label="Court Opinions",
        sources=(court_src,),
        facet_fields=court_src.facet_fields,
        preserved_second_keys=_preserved_keys_for_tables(
            {"court_opinions", "court_opinion_texts", "court_opinion_clusters"}
        ),
    )

    if tuple(specs.keys()) != CORE_COLLECTION_NAMES:
        raise RuntimeError(f"Core collection spec order drift: {tuple(specs.keys())} != {CORE_COLLECTION_NAMES}")
    return specs


def get_core_collection_spec(name: str) -> CoreCollectionSpec:
    """Look up a single core collection spec by name."""
    specs = build_core_collection_specs()
    if name not in specs:
        raise ValueError(f"Unknown core collection {name!r}; expected one of {CORE_COLLECTION_NAMES}")
    return specs[name]
