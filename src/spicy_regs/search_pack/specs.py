"""Declarative ``fast-search`` collection specs derived from existing SpicyRegs registries.

A source's extraction bindings (``text_source_columns``, ``facet_column_map``, ``date_column``, ``join_spec``,
``nullable_key_fields``, ``allow_at_in_free_text_keys``, ``allow_duplicate_keys``) decide what its documents hold,
and ``to_ddk_source_map_target()`` tells DDK from them which columns each part came from. The ``ddk_bridge`` map
describes another engine's index: some of its columns are provenance, never to be copied as literal facets or
dates. ``court_opinions`` joins ``court_opinion_texts`` + ``court_opinion_clusters`` + ``court_opinions``. DDK checks
only the last, so it withholds what the other two add unless the map is made for a catalog that shows it.

The five core collections bind their columns by hand (``_PHYSICAL_BINDINGS``). The other eighteen are
derived: :func:`_derive_binding` reads 120 tables from the ``ddk_bridge`` source map, and
:func:`_manifest_mapping` reads the five it leaves out from the ``search_views`` manifests.
"""

from __future__ import annotations

import importlib
import re
from collections.abc import Callable, Container, Iterable, Mapping
from dataclasses import dataclass, fields, replace
from functools import lru_cache
from types import MappingProxyType
from typing import Any

from spicy_regs import ddk_bridge, key_index
from spicy_regs.search_pack.bm25_stats import (
    BM25_FORMAT_MAGIC,
    DEFAULT_TOKENIZER,
    FORBIDDEN_BM25_FORMATS,
    LEAN4_T4_RULE,
    SINGLE_ARCHIVE_FORMAT_MAGIC,
)
from spicy_regs.transforms import build_comments_search, search_views
from spicy_regs.transforms.search_hygiene import TABLE_FIELD_CLEANERS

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

#: Column with every URL of a document. Only a collection that merges repeated records has it.
SOURCE_URLS_COLUMN = "source_urls"

KEY_INDEX_PRESERVATION_NOTE = (
    "spicy_regs.key_index remains 100% intact for sorted range and ZIP-prefix Parquet scans "
    "across declared record identities and SECOND_KEYS that hash-sharded FSEK0002 exact-key "
    "indexes do not cover."
)

_YEAR = re.compile(r"(?<!\d)(?:1[6-9]\d\d|20\d\d)(?!\d)")
#: Facets whose value sits inside a longer one, as the pattern to read out: a year in a date or a period, a
#: Congress before a bill (``119-hr-1``). The builder takes the first bound column that states any; later
#: columns are fallbacks, not further values.
FACET_PATTERNS: Mapping[str, re.Pattern[str]] = MappingProxyType(
    {
        "congresses": re.compile(r"^\d{1,3}(?=-|$)"),
        "election_cycles": _YEAR,
        "report_years": _YEAR,
        "tax_years": _YEAR,
    }
)


@dataclass(frozen=True, slots=True, kw_only=True)
class SourceExtractionBinding:
    """Physical column, join, key-nullability, and row-filter contract for one source table.

    Column types are the file's own, read by the builder: only text columns add BM25 terms, so a
    binding may name an amount or a count without putting ``000000000`` in every document.
    """

    title_columns: tuple[str, ...]
    text_source_columns: tuple[str, ...]
    facet_column_map: Mapping[str, tuple[str, ...]]
    date_column: str | None
    identifiers_columns: tuple[str, ...] = ()
    source_url_field: str | None = None
    nullable_key_fields: frozenset[str] = frozenset()
    #: Key columns of free text, whose values may hold the ``@`` that joins a composite key.
    allow_at_in_free_text_keys: frozenset[str] = frozenset()
    #: The publisher repeats records, so rows that share a key become one document. Elsewhere a repeat is an error.
    allow_duplicate_keys: bool = False
    #: ``search_views`` view filters a row must pass to become a document. An entry with ``sql`` states what that
    #: vocabulary cannot, and an ``optional`` one applies only to a file that has its column.
    row_filters: tuple[Mapping[str, Any], ...] = ()
    join_spec: Mapping[str, Any] | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class SourcePackSpec(SourceExtractionBinding):
    """Normalized packing spec for one source table."""

    #: Names the input, in a build's arguments and its counts.
    source_id: str
    #: What the documents publish as ``source_id``, so what DDK looks a search hit up by.
    default_source_id: str
    table_name: str
    search_collection: str
    key_fields: tuple[str, ...]
    key_encoding: str | None

    @property
    def facet_fields(self) -> tuple[str, ...]:
        return tuple(self.facet_column_map.keys())

    @property
    def source_tables(self) -> frozenset[str]:
        """Tables whose columns reach this source's rows: its own, and any it joins."""
        join = self.join_spec
        joined = (join["primaryTable"], *(entry["table"] for entry in join["joins"])) if join else ()
        return frozenset({self.table_name, *joined})

    def filter_sql(self, columns: Container[str]) -> str:
        """Compile the filters for a file that has these columns, or return ``""`` where none applies."""
        clauses = []
        for entry in self.row_filters:
            if "optional" in entry and entry["column"] not in columns:
                continue
            shared = {key: value for key, value in entry.items() if key != "optional"}
            clauses.append(entry["sql"] if "sql" in entry else search_views.compile_view_filters_sql([shared]))
        return " AND ".join(clauses)

    @property
    def text_cleaners(self) -> dict[str, Callable[[str | None], str | None]]:
        """``search_hygiene`` cleaners for the columns that hold markup or JSON, by column."""
        return {column: clean for (table, column), clean in TABLE_FIELD_CLEANERS.items() if table in self.source_tables}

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

    def _joined_columns(self, catalog: Mapping[str, Any] | None) -> dict[str, tuple[str, ...]]:
        """What the source's map entry names for each column that a join adds: see ``to_ddk_source_map_target()``."""
        if self.join_spec is None:
            return {}
        keys = tuple(key for entry in self.join_spec["joins"] for key in entry["on"])
        named: dict[str, tuple[str, ...]] = {}
        for table, group in (("court_opinion_texts", "bodyColumns"), ("court_opinion_clusters", "clusterColumns")):
            alias = ddk_bridge._normalize_dataset_alias(table)
            public = _public_columns(catalog, alias) if catalog else ()
            named |= {column: keys if column in public else (f"{alias}.{column}",) for column in self.join_spec[group]}
        return named

    def to_ddk_source_map_target(
        self, *, lists_source_urls: bool = False, catalog: Mapping[str, Any] | None = None
    ) -> dict[str, Any]:
        """Return the source's ``urn:ddk:search:source-map`` entry: the table columns behind each column of the pack.

        DDK searches, filters by, sorts by or shows a pack column only where every column named for it is public. One
        that the entry leaves out it takes for withheld, and the search goes on without it.

        DDK looks in the source's own table alone. So a joined column goes by its table too, as
        ``court-opinion-texts.markdown``: DDK finds no such column, and withholds whatever holds one. Leaving it out
        would not do, because DDK adds the bridge's entry for the source to this one, and that cites the join's keys.

        Where ``catalog`` shows the public a joined column in the table it is from, the entry names the join's keys for
        it instead, which DDK does find. Such an entry is not safe under another catalog that withholds more.
        """
        joined = self._joined_columns(catalog)

        def behind(columns: Iterable[str | None]) -> tuple[str, ...]:
            return tuple(dict.fromkeys(name for c in columns if c for name in joined.get(c, (c,))))

        url = behind([self.source_url_field])
        snippets = {
            "title": self.title_columns,
            # A packer indexes the title of a document that has no text as its text.
            "text": (*self.text_source_columns, *self.title_columns),
        }
        derived = {
            "identifiers": self.identifiers_columns,
            "date_value": (self.date_column,),
            "source_url": url,
            SOURCE_URLS_COLUMN: url if lists_source_urls else (),
            **self.facet_column_map,
        }
        return ddk_bridge.SearchSourceMapping(
            source_id=self.default_source_id,
            table_name=self.table_name,
            search_collection=self.search_collection,
            key_fields=self.key_fields,
            key_encoding=self.key_encoding,
            source_url_field=self.source_url_field if self.source_url_field in url else None,
            snippet_source_fields={name: held for name, c in snippets.items() if (held := behind(c))},
            derived_field_sources={name: held for name, c in derived.items() if (held := behind(c))},
        ).to_ddk_target()


def _public_columns(catalog: Mapping[str, Any], alias: str) -> list[str]:
    """The columns of a dataset that ``catalog`` shows the public whole, by DDK's own rule."""
    query = importlib.import_module("ddk.catalog_query")
    for dataset in catalog["datasets"]:
        if dataset["alias"] == alias:
            try:
                return query.disclosed_dataset_columns({**catalog, "audience": "public"}, dataset) or []
            except query.CatalogError:  # DDK's answer for a dataset that is withheld.
                break
    return []


@dataclass(frozen=True, slots=True)
class CoreCollectionSpec:
    """Declarative pack contract for one search collection, core or derived."""

    name: str
    label: str
    sources: tuple[SourcePackSpec, ...]
    facet_fields: tuple[str, ...]
    preserved_second_keys: tuple[tuple[str, tuple[str, ...]], ...]
    #: Archive shards to pack by default. A build may ask for one archive whatever this says.
    recommended_shards: int = 1

    @property
    def lists_source_urls(self) -> bool:
        """Whether a document may stand for several records, each with a page of its own."""
        return any(source.allow_duplicate_keys and source.source_url_field for source in self.sources)

    def ddk_source_map(self, catalog: Mapping[str, Any] | None = None) -> dict[str, dict[str, Any]]:
        """Return every source's ``to_ddk_source_map_target()``, by the ``source_id`` that its documents publish.

        To publish it in a catalog, make it for that catalog: DDK's publisher refuses a column that goes by its table.
        """
        urls = self.lists_source_urls
        return {
            src.default_source_id: src.to_ddk_source_map_target(lists_source_urls=urls, catalog=catalog)
            for src in self.sources
        }

    def to_plan_dict(self, *, release_id: str | None = None, single_archive: bool | None = None) -> dict[str, Any]:
        """Render an engine-agnostic collection pack plan without reading Parquet payloads.

        ``single_archive`` decides the BM25 format, and follows ``recommended_shards`` unless a build says otherwise.
        """
        if single_archive is None:
            single_archive = self.recommended_shards == 1
        join_specs = {src.source_id: dict(src.join_spec) for src in self.sources if src.join_spec is not None}
        row_filters = {src.source_id: [dict(f) for f in src.row_filters] for src in self.sources if src.row_filters}
        return {
            "schema_version": PACK_MANIFEST_SCHEMA,
            "collection": self.name,
            "label": self.label,
            "release_id": release_id,
            "recommendedShards": self.recommended_shards,
            "bm25": {
                "format": SINGLE_ARCHIVE_FORMAT_MAGIC if single_archive else BM25_FORMAT_MAGIC,
                "singleArchive": single_archive,
                "scope": "global_additive",
                "tokenizer": DEFAULT_TOKENIZER,
                "forbiddenFormats": sorted(FORBIDDEN_BM25_FORMATS),
                "calibrationRule": LEAN4_T4_RULE,
            },
            "exactKey": {
                "format": EXACT_KEY_FORMAT_MAGIC,
                "sources": {src.default_source_id: src.exact_key_spec() for src in self.sources},
            },
            "facets": {
                "format": FACET_BITMAP_FORMAT_MAGIC,
                "fields": list(self.facet_fields),
            },
            **({"joins": join_specs} if join_specs else {}),
            **({"rowFilters": row_filters} if row_filters else {}),
            "keyIndexesPreserved": {
                "module": "spicy_regs.key_index",
                "secondKeysCount": len(key_index.SECOND_KEYS),
                "reason": KEY_INDEX_PRESERVATION_NOTE,
                "preservedSecondKeys": [
                    {"table": table, "columns": list(cols)} for table, cols in self.preserved_second_keys
                ],
            },
            # Made for no catalog, so that it is safe under any.
            "ddkSourceMap": {"extension": ddk_bridge.SEARCH_SOURCE_MAP_EXT, "targets": self.ddk_source_map()},
        }


COURT_OPINIONS_JOIN_SPEC: dict[str, Any] = {
    "primaryTable": "court_opinion_texts",
    "joins": [
        {"table": "court_opinion_clusters", "type": "left", "on": ["cluster_id"]},
        {"table": "court_opinions", "type": "inner", "on": ["opinion_id", "cluster_id"]},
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

# Explicit physical extraction bindings for every source in the 5 core collections.
# Zero FK/prose provenance columns are copied into literal facet or date slots.
_PHYSICAL_BINDINGS: dict[str, SourceExtractionBinding] = {
    "federal_register_documents": SourceExtractionBinding(
        title_columns=("title",),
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
        title_columns=("title",),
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
    ),
    "bill_publisher_summaries": SourceExtractionBinding(
        title_columns=("action_desc",),
        text_source_columns=("action_desc", "summary_html"),
        facet_column_map={
            "summary_version_code": ("summary_version_code",),
            "action_desc": ("action_desc",),
        },
        date_column="action_date",
        identifiers_columns=("bill_id", "summary_version_code"),
    ),
    "uscode_edition_sections": SourceExtractionBinding(
        title_columns=("native_identifier",),
        text_source_columns=("native_identifier", "source_context", "body_text"),
        facet_column_map={
            "source_kind": ("source_kind",),
            "edition_id": ("edition_id",),
        },
        date_column=None,  # edition_id is not an ISO date
        identifiers_columns=("observation_id", "native_identifier", "edition_id"),
    ),
    "statute_compilation_sections": SourceExtractionBinding(
        title_columns=("heading",),
        text_source_columns=("heading", "section_number", "body"),
        facet_column_map={
            "section_namespace": ("section_namespace",),
        },
        date_column="observed_at",
        identifiers_columns=("compilation_id", "publisher_identifier", "section_number"),
    ),
    "law_sections": SourceExtractionBinding(
        title_columns=("heading",),
        text_source_columns=("heading", "section_number", "body"),
        facet_column_map={
            "section_number": ("section_number",),
        },
        date_column=None,  # law_id is not an ISO date
        identifiers_columns=("law_id", "publisher_identifier", "section_number"),
    ),
    "amendments": SourceExtractionBinding(
        title_columns=("purpose",),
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
        title_columns=("title",),
        text_source_columns=("title", "description"),
        facet_column_map={
            "bill_type": ("bill_type",),
            "congress": ("congress",),
        },
        date_column="pub_date",
        identifiers_columns=("bill_id", "publication_id", "title_bill_id"),
    ),
    "executive_order_observations": SourceExtractionBinding(
        title_columns=("title",),
        text_source_columns=("title", "president_name", "disposition_notes", "executive_order_notes", "body_text"),
        facet_column_map={
            "president_identifier": ("president_identifier",),
            "publication_year": ("publication_year",),
        },
        date_column="signing_date",
        identifiers_columns=("executive_order_number", "document_number", "source_record_id"),
    ),
    "unified_agenda": SourceExtractionBinding(
        title_columns=("title",),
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
    ),
    "dockets": SourceExtractionBinding(
        title_columns=("title",),
        text_source_columns=("title", "docket_type", "agency_code", "abstract"),
        facet_column_map={
            "agency_code": ("agency_code",),
            "docket_type": ("docket_type",),
        },
        date_column="modify_date",
        identifiers_columns=("docket_id", "rin"),
    ),
    "proceedings": SourceExtractionBinding(
        title_columns=("title",),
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
        title_columns=("title",),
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
            {"rin", "agency_code", "stage", "received_date", "concluded_date", "title", "source_sha256"}
        ),
        allow_at_in_free_text_keys=frozenset({"title"}),
        allow_duplicate_keys=True,  # seven of 49,274 rows on 2026-12-27, each a copy but for an unindexed date
    ),
    "oira_meetings": SourceExtractionBinding(
        title_columns=("title",),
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
    "court_opinions": SourceExtractionBinding(
        title_columns=("case_name",),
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
        source_url_field="absolute_url",
        join_spec=COURT_OPINIONS_JOIN_SPEC,
    ),
}

# --------------------------------------------------------------------------- #
# Derived collections: the eighteen beyond the core five
# --------------------------------------------------------------------------- #

#: Labels of the collections beyond the core five, in the order of the Wave 2 packing matrix.
_DERIVED_COLLECTIONS: dict[str, str] = {
    "fec_campaign_finance": "FEC Campaign Finance",
    "courtlistener_bankruptcy": "Bankruptcy Dockets",
    "nonprofit_irs990": "Nonprofit Tax Returns",
    "political_irs527": "Section 527 Political Organizations",
    "lobbying_and_cms_directories": "Lobbyist & Medicare Provider Directories",
    "court_parentheticals": "Court Parentheticals",
    "congress_disbursements": "Congressional Disbursements",
    "spicy_entities": "People & Organizations",
    "lobbying": "Lobbying Activities",
    "bill_sections": "Bill Sections",
    "accountability_disclosures": "Accountability & Disclosures",
    "documents_and_attributes": "Regulations.gov Documents",
    "legislative_regulatory_spine": "Legislative & Regulatory Records",
    "sam_ofac_usaspending_dirs": "SAM, OFAC & USAspending Directories",
    "oversight_and_spending": "Oversight & Spending",
    "state_comments": "State Regulatory Public Comments",
    "fcc_filings": "FCC ECFS Filings",
    "federal_register": "Federal Register Full Text",
}
ALL_COLLECTION_NAMES: tuple[str, ...] = (*CORE_COLLECTION_NAMES, *_DERIVED_COLLECTIONS)

#: Collections that need more than one archive. One holds up to about 5M live documents; past that, about 3M to
#: a shard keep a packer's vocabulary and postings within its memory.
_RECOMMENDED_SHARDS: dict[str, int] = {
    "fec_campaign_finance": 16,  # 47.1M documents
    "spicy_entities": 16,  # 46.1M rows in release seed-v73, half of them labels
    "courtlistener_bankruptcy": 10,  # 34.7M
    "nonprofit_irs990": 10,  # 34.6M
    "comments_search": 8,  # 27.3M
    "political_irs527": 6,  # 18.9M
    "lobbying_and_cms_directories": 4,  # 12.8M
    "court_opinions": 4,  # 10.9M
    "court_parentheticals": 2,  # 6.6M
    "congress_disbursements": 2,  # 6.2M
}

#: Tables the bridge leaves out, as ``(collection, search_views manifest, key columns, key encoding)``.
_MANIFEST_SOURCES: dict[str, tuple[str, str, tuple[str, ...], str]] = {
    "organizations": ("spicy_entities", "spicy_entities_organizations", ("org_id",), "raw"),
    "entity_labels": (
        "spicy_entities",
        "spicy_entities_entity_labels",
        ("entity_id", "label_kind", "label", "tenure"),
        "at",
    ),
    "people": ("spicy_entities", "spicy_entities_people", ("person_id",), "raw"),
    "state_comments": ("state_comments", "state_comments", ("jurisdiction", "comment_id"), "colon"),
    "fcc_filings": ("fcc_filings", "fcc_filings", ("id_submission",), "raw"),
}

_PUBLISHABLE_ONLY = ({"column": "audience", "op": "=", "value": "publishable"},)

#: Bindings that neither a source map nor a manifest states, by source id.
_BINDING_OVERRIDES: dict[str, dict[str, Any]] = {
    # Every table here has ``correction_operation``, and in each a deletion names a record the FEC withdrew.
    **{
        mapping.source_id: {"row_filters": search_views.FEC_RECEIPTS_VIEW_FILTERS}
        for mapping in ddk_bridge.SEARCH_SOURCES_BY_COLLECTION["fec_campaign_finance"]
    },
    "house_disbursements": {"row_filters": search_views.HOUSE_DISBURSEMENTS_VIEW_FILTERS},
    # The map also cites the dump's own date, the same in every row, and ``docket_number_core``, millions of
    # distinct numbers that ``identifiers`` already matches.
    "courtlistener_bankruptcy_dockets": {
        "text_source_columns": (
            "case_name",
            "case_name_full",
            "case_name_short",
            "docket_number",
            "assigned_to_str",
            "referred_to_str",
        )
    },
    # The map's title falls through to the section's text; an opinion id is no title.
    "bill_sections": {"title_columns": ("heading", "section_number", "bill_id")},
    "court_parentheticals": {"title_columns": ("text",)},
    # ``names_json`` adds every alias with its quality flags; a title shows the primary names alone.
    "ofac_entity_observations": {"title_columns": ("primary_names_json",)},
    "sam_entities": {"nullable_key_fields": frozenset({"entity_eft_indicator"})},  # NULL: sole registration
    "organizations": {"row_filters": _PUBLISHABLE_ONLY},
    "people": {"row_filters": _PUBLISHABLE_ONLY},
    "entity_labels": {
        "nullable_key_fields": frozenset({"tenure"}),
        "allow_at_in_free_text_keys": frozenset({"label"}),
        # What every reader in ``spicyentities_power_tools`` hides: rows for internal use, where a release says
        # which those are, and match tokens, however their kind is spelled.
        "row_filters": (
            {**_PUBLISHABLE_ONLY[0], "optional": True},
            {"column": "label_kind", "sql": "lower(label_kind) IS DISTINCT FROM 'matching_alias'"},
        ),
    },
    # The manifest names no facet; the first half of the key is the state a reader narrows by.
    "state_comments": {"facet_column_map": {"jurisdiction": ("jurisdiction",)}},
}

_DATE_WORDS = "date|datetime|day|modified|updated|at|period_start|period_begin|period_end"
#: A column stating the record's own date: not a person's birth date, and not when it was captured.
_DATE_COLUMN = re.compile(rf"(?!date_dob|observed_)(?:\w+_)?(?:{_DATE_WORDS})(?:_\w+)?")

#: Columns each facet may publish. ``derivedFieldSources`` is provenance: it names *some* disclosed column
#: for every normalized field, so ``states`` can cite ``record_id`` and ``countries`` can cite ``state``.
#: A facet takes only declared columns whose name says they hold it. One the live builder works out from
#: another table or from prose (``courts`` of an opinion id, ``cited_reference``) is left out, not guessed.
_FACET_COLUMNS: dict[str, re.Pattern[str]] = {
    facet: re.compile(columns)
    for facet, columns in {
        "agency_codes": r"(?:\w+_)?(?:agency|agencies|department)(?:_code)?(?:_raw)?",
        "audience": "audience",
        "congresses": "congress|bill_id",
        "courts": "court_id",
        "document_type": "document_type",
        "document_types": r"\w*(?:type|kind|category|classification|status|outcome|chamber|set_aside)(?:_raw)?",
        "election_cycles": r"\w+_cycle",
        "entity_kind": "entity_kind",
        "entity_types": r"entity_type_\w+|recipient_level",
        "issue_code": "general_issue_code",
        "issue_codes": "general_issue_code",
        "label_kind": "label_kind",
        "offices": "office|organization",
        "org_kind": "org_kind",
        "report_years": (
            r"(?!date_dob|observed_|birth_|candidate_)"
            rf"(?:\w+_)?(?:{_DATE_WORDS}|year|cycles?|term|period)(?:_\w+)?"
        ),
        "states": r"(?:\w+_)?state(?:_issued)?",
        "tax_years": "tax_year",
        "version_codes": "version_code",
    }.items()
}

#: Declared identifier columns that identify nothing on their own: a bare CFR ``part``, a printed page number,
#: a category, or prose the live builder reads a ticker out of.
_NOT_AN_IDENTIFIER = re.compile(
    r"\w+_(?:json|index)|title|part|section|printed_page|page_type|aggregation_level|asset_(?:name|raw)"
)

#: Identifier columns kept out of BM25 text. ``identifiers`` already matches them, and each would add a term
#: nearly unique to its document: the vocabulary would grow with the corpus (two terms per docket across 34.7M
#: bankruptcy dockets) and not with its language.
_KEY_COLUMN = re.compile(r"(?:\w+_)?(?:ids?|id_number|uuid|key|ein|npi|uei|duns|nid)")


def _derive_binding(mapping: ddk_bridge.SearchSourceMapping) -> SourceExtractionBinding:
    """Bind a source's physical columns from the names its source map discloses.

    Titles and text come from the snippet fields, facets through ``_FACET_COLUMNS``, and the date from the
    ``native_publication_fields`` registry before the map's own order. A JSON column is bound only where
    ``search_hygiene`` can read it: ``raw_row_json`` repeats columns the row already has.
    """
    snippet, declared = mapping.snippet_source_fields, mapping.derived_field_sources

    def readable(column: str) -> bool:
        return not column.endswith("_json") or (mapping.table_name, column) in TABLE_FIELD_CLEANERS

    identifiers = tuple(c for c in declared.get("identifiers", ()) if not _NOT_AN_IDENTIFIER.fullmatch(c))
    keys = {c for c in identifiers if _KEY_COLUMN.fullmatch(c)}
    dates = declared.get("document_date", ())
    registered = search_views.source_date_column(mapping.table_name)
    facets = {
        facet: held
        for facet, columns in declared.items()
        if (allowed := _FACET_COLUMNS.get(facet)) and (held := tuple(c for c in columns if allowed.fullmatch(c)))
    }
    binding = SourceExtractionBinding(
        title_columns=tuple(c for c in snippet.get("title", ()) if readable(c)),
        text_source_columns=tuple(
            dict.fromkeys(c for columns in snippet.values() for c in columns if readable(c) and c not in keys)
        ),
        facet_column_map=facets,
        date_column=registered if registered in dates else next(filter(_DATE_COLUMN.fullmatch, dates), None),
        identifiers_columns=identifiers,
    )
    return replace(binding, **_BINDING_OVERRIDES.get(mapping.source_id, {}))


def _manifest_mapping(table: str) -> ddk_bridge.SearchSourceMapping:
    """Express a ``search_views`` manifest as the source map the bridge does not have."""
    collection, manifest, key_fields, key_encoding = _MANIFEST_SOURCES[table]
    named = search_views.build_collection_manifest(manifest)["fields"]
    title = (named["title"],) if "title" in named else ()
    published = search_views.source_date_column(table)
    return ddk_bridge.SearchSourceMapping(
        source_id=table,
        table_name=table,
        search_collection=collection,
        key_fields=key_fields,
        key_encoding=key_encoding,
        source_url_field=named.get("url"),
        snippet_source_fields={**({"title": title} if title else {}), "body": (*title, *named.get("text", ()))},
        derived_field_sources={
            **{label: (label,) for label in named.get("labels", ())},
            "identifiers": (named["identifiers"],),
            **({"document_date": (published,)} if published else {}),
        },
    )


# --------------------------------------------------------------------------- #
# Registry
# --------------------------------------------------------------------------- #


def _pack_source(mapping: ddk_bridge.SearchSourceMapping, binding: SourceExtractionBinding) -> SourcePackSpec:
    bound = {f.name: getattr(binding, f.name) for f in fields(binding)}
    bound["source_url_field"] = binding.source_url_field or mapping.source_url_field
    return SourcePackSpec(
        **bound,
        source_id=mapping.source_id,
        default_source_id=mapping.source_id,
        table_name=mapping.table_name,
        search_collection=mapping.search_collection,
        key_fields=mapping.key_fields,
        key_encoding=mapping.key_encoding,
    )


def _collection(
    name: str,
    label: str,
    sources: tuple[SourcePackSpec, ...],
    *,
    related_tables: Iterable[str] = (),
) -> CoreCollectionSpec:
    facets = dict.fromkeys(facet for source in sources for facet in source.facet_fields)
    tables = {table for source in sources for table in source.source_tables} | set(related_tables)
    return CoreCollectionSpec(
        name=name,
        label=label,
        sources=sources,
        facet_fields=("source_id", *facets) if len(sources) > 1 else tuple(facets),
        preserved_second_keys=tuple((table, cols) for table, cols in key_index.SECOND_KEYS if table in tables),
        recommended_shards=_RECOMMENDED_SHARDS.get(name, 1),
    )


def _build_comments_search_source_spec() -> SourcePackSpec:
    manifest = search_views.build_comments_search_manifest()
    schema_cols = set(build_comments_search.COMMENTS_SEARCH_SCHEMA.names)
    labels = tuple(manifest["fields"]["labels"].keys())
    for col in ("title", "comment_text", "organization", *labels, "member_key", "identifiers", "source_url"):
        if col not in schema_cols:
            raise ValueError(f"comments_search schema drift: missing expected column {col!r}")
    return SourcePackSpec(
        source_id="comments_search",
        default_source_id="regulations_comments",  # what build_comments_search.py writes in every row
        table_name="comments_search",
        search_collection="comments_search",
        # The same value as comment_id. Of a table that has this column, DDK discloses no key by another name.
        key_fields=("member_key",),
        key_encoding="raw",
        title_columns=("title",),
        text_source_columns=("title", "comment_text", "organization"),
        facet_column_map={
            "agency_code": ("agency_code",),
            "docket_id": ("docket_id",),
            "document_type": ("document_type",),
            "has_attachments": ("has_attachments",),
        },
        date_column="posted_date",
        identifiers_columns=("identifiers",),
        source_url_field="source_url",
    )


@lru_cache(maxsize=1)
def build_core_collection_specs() -> dict[str, CoreCollectionSpec]:
    """Build specs for all five core regulatory/court collections."""
    specs = {
        "comments_search": _collection(
            "comments_search",
            "Federal Public Comments",
            (_build_comments_search_source_spec(),),
            related_tables=("comments", "documents"),
        )
    }
    for name, label, related_tables in (
        ("federal_register_documents", "Federal Register Documents", ("federal_register",)),
        ("legislation", "Legislation & Statutes", ()),
        ("rulemaking_dockets", "Rulemaking Dockets & Reviews", ()),
        ("court_opinions", "Court Opinions", ()),
    ):
        mappings = ddk_bridge.SEARCH_SOURCES_BY_COLLECTION[name]
        sources = tuple(_pack_source(mapping, _PHYSICAL_BINDINGS[mapping.source_id]) for mapping in mappings)
        specs[name] = _collection(name, label, sources, related_tables=related_tables)

    if tuple(specs.keys()) != CORE_COLLECTION_NAMES:
        raise RuntimeError(f"Core collection spec order drift: {tuple(specs.keys())} != {CORE_COLLECTION_NAMES}")
    return specs


def get_core_collection_spec(name: str) -> CoreCollectionSpec:
    """Look up a single core collection spec by name."""
    specs = build_core_collection_specs()
    if name not in specs:
        raise ValueError(f"Unknown core collection {name!r}; expected one of {CORE_COLLECTION_NAMES}")
    return specs[name]


@lru_cache(maxsize=1)
def build_all_collection_specs() -> dict[str, CoreCollectionSpec]:
    """Build specs for all 23 collections: the core five, then the derived eighteen."""
    specs = dict(build_core_collection_specs())
    for name, label in _DERIVED_COLLECTIONS.items():
        mappings = ddk_bridge.SEARCH_SOURCES_BY_COLLECTION.get(name) or tuple(
            _manifest_mapping(table) for table, (collection, *_) in _MANIFEST_SOURCES.items() if collection == name
        )
        sources = tuple(_pack_source(mapping, _derive_binding(mapping)) for mapping in mappings)
        specs[name] = _collection(name, label, sources)
    return specs


def get_collection_spec(name: str) -> CoreCollectionSpec:
    """Look up any of the 23 collection specs by name."""
    specs = build_all_collection_specs()
    if name not in specs:
        raise ValueError(f"Unknown search collection {name!r}; expected one of {ALL_COLLECTION_NAMES}")
    return specs[name]
