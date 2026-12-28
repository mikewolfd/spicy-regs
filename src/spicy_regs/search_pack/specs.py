"""Declarative ``fast-search`` collection specs derived from existing SpicyRegs registries.

Single source of truth:
- ``federal_register_documents``, ``legislation``, and ``rulemaking_dockets`` are derived directly
  from ``spicy_regs.ddk_bridge.SEARCH_SOURCES_BY_COLLECTION``.
- ``court_opinions`` is derived directly from ``ddk_search_wave_sourcemap.json`` via
  ``spicy_regs.ddk_bridge.search_source_mapping_from_dict``.
- ``comments_search`` is derived directly from
  ``spicy_regs.transforms.build_comments_search.COMMENTS_SEARCH_SCHEMA`` and
  ``spicy_regs.transforms.search_views.build_comments_search_manifest``.
- Preserved sorted range/ZIP indexes are derived directly from ``spicy_regs.key_index.SECOND_KEYS``.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import Any

from spicy_regs import ddk_bridge, key_index
from spicy_regs.search_pack.bm25_stats import (
    BM25_FORMAT_MAGIC,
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
_COMMENTS_TEXT_COLUMNS: tuple[str, ...] = ("title", "comment_text", "organization")
_COMMENTS_FACET_COLUMNS: tuple[str, ...] = (
    "agency_code",
    "docket_id",
    "document_type",
    "has_attachments",
    "posted_date",
)
_EXCLUDED_NON_FACET_DERIVED: frozenset[str] = frozenset({"source_url"})
_DEFAULT_DATE_FIELDS: tuple[str, ...] = ("posted_date", "document_date")


@dataclass(frozen=True, slots=True)
class SourcePackSpec:
    """Normalized ``FSEK0002`` / ``FSBM0003`` / ``FSROAR01`` packing spec for one source table."""

    source_id: str
    table_name: str
    search_collection: str
    key_fields: tuple[str, ...]
    key_encoding: str | None
    text_source_columns: tuple[str, ...]
    snippet_source_fields: Mapping[str, tuple[str, ...]]
    facet_fields: tuple[str, ...]
    derived_field_sources: Mapping[str, tuple[str, ...]]
    source_url_field: str | None = None
    date_field: str | None = None

    def exact_key_spec(self) -> dict[str, Any]:
        """Return the ``FSEK0002`` exact-key descriptor for this source."""
        return {
            "format": EXACT_KEY_FORMAT_MAGIC,
            "table": self.table_name,
            "keyFields": list(self.key_fields),
            "keyEncoding": self.key_encoding,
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
        return {
            "schema_version": PACK_MANIFEST_SCHEMA,
            "collection": self.name,
            "label": self.label,
            "release_id": release_id,
            "bm25": {
                "format": BM25_FORMAT_MAGIC,
                "scope": "global_additive",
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


def _dedupe_columns(groups: list[tuple[str, ...]]) -> tuple[str, ...]:
    """Flatten column tuples preserving first-seen order so repeated snippet refs aren't double-counted."""
    return tuple(dict.fromkeys(col for group in groups for col in group))


def _derive_facet_fields(derived_field_sources: Mapping[str, tuple[str, ...]]) -> tuple[str, ...]:
    facets = [name for name in sorted(derived_field_sources) if name not in _EXCLUDED_NON_FACET_DERIVED]
    return tuple(facets)


def _spec_from_ddk_mapping(mapping: ddk_bridge.SearchSourceMapping) -> SourcePackSpec:
    snippets = {k: tuple(v) for k, v in mapping.snippet_source_fields.items()}
    derived = {k: tuple(v) for k, v in mapping.derived_field_sources.items()}
    text_cols = _dedupe_columns(list(snippets.values()))
    facets = _derive_facet_fields(derived)
    date_candidates = derived.get("document_date", ())
    date_field = date_candidates[0] if date_candidates else None
    return SourcePackSpec(
        source_id=mapping.source_id,
        table_name=mapping.table_name,
        search_collection=mapping.search_collection,
        key_fields=tuple(mapping.key_fields),
        key_encoding=mapping.key_encoding,
        text_source_columns=text_cols,
        snippet_source_fields=snippets,
        facet_fields=facets,
        derived_field_sources=derived,
        source_url_field=mapping.source_url_field,
        date_field=date_field,
    )


def _build_comments_search_source_spec() -> SourcePackSpec:
    manifest = search_views.build_comments_search_manifest()
    schema_cols = set(build_comments_search.COMMENTS_SEARCH_SCHEMA.names)
    fields = manifest["fields"]
    labels = tuple(fields["labels"].keys())
    for col in (*_COMMENTS_TEXT_COLUMNS, *labels, "comment_id", "identifiers", "source_url"):
        if col not in schema_cols:
            raise ValueError(f"comments_search schema drift: missing expected column {col!r}")
    snippets = {
        "title": ("title",),
        "summary": ("organization",),
        "body": ("comment_text",),
    }
    derived = {
        "agency_code": ("agency_code",),
        "docket_id": ("docket_id",),
        "document_type": ("document_type",),
        "has_attachments": ("has_attachments",),
        "posted_date": ("posted_date",),
        "identifiers": ("identifiers",),
        "source_url": ("source_url",),
    }
    facets = tuple(dict.fromkeys((*_COMMENTS_FACET_COLUMNS, "identifiers")))
    return SourcePackSpec(
        source_id="comments_search",
        table_name="comments_search",
        search_collection="comments_search",
        key_fields=("comment_id",),
        key_encoding="raw",
        text_source_columns=_COMMENTS_TEXT_COLUMNS,
        snippet_source_fields=snippets,
        facet_fields=facets,
        derived_field_sources=derived,
        source_url_field="source_url",
        date_field=next((f for f in _DEFAULT_DATE_FIELDS if f in schema_cols), None),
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

    collection_labels = {
        "federal_register_documents": "Federal Register Documents",
        "legislation": "Legislation & Statutes",
        "rulemaking_dockets": "Rulemaking Dockets & Reviews",
    }
    for col_name, label in collection_labels.items():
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
        tables = {src.table_name for src in sources}
        specs[col_name] = CoreCollectionSpec(
            name=col_name,
            label=label,
            sources=sources,
            facet_fields=facet_union,
            preserved_second_keys=_preserved_keys_for_tables(tables),
        )

    court_src = _spec_from_ddk_mapping(_load_wave_mapping("court_opinions"))
    specs["court_opinions"] = CoreCollectionSpec(
        name="court_opinions",
        label="Court Opinions",
        sources=(court_src,),
        facet_fields=court_src.facet_fields,
        preserved_second_keys=_preserved_keys_for_tables({"court_opinions", "court_opinion_texts"}),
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
