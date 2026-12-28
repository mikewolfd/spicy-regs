"""Strictly read-only remote client for public SpicyEntities releases.

Consumes the published public HTTPS pointer
(``https://data.spicygov.ai/spicyentities/publication.v2.json`` by default,
optionally overridden via ``SPICYENTITIES_PUBLICATION_URL`` within the strict
HTTPS origin allowlist, with full backward compatibility when a caller passes
``publication.v1.json``) through its cryptographic verification chain:

1. ``publication.v2.json`` (``spicyentities.publication.v2``) or
   ``publication.v1.json`` (``spicyentities.publication.v1``) — verified against
   the HTTPS origin allowlist (``https://data.spicygov.ai``), with
   ``privacyAudit.passed == true`` and every required table entry declaring
   ``audience == "publishable"``, exact 64-hex SHA-256, byte size, and
   same-origin immutable ``releases/.../*.parquet`` path.
2. Verified local Parquet cache — downloaded with explicit ``User-Agent`` and
   ``follow_redirects=False``, checked for exact byte size + SHA-256, and
   pre-commit verified inside a locked-down DuckDB sandbox
   (``enable_external_access=false``, ``lock_configuration=true``) to confirm
   zero non-``publishable`` rows before atomic promotion via ``os.replace``.

Privacy & runtime boundary:
- Strictly ``audience="publishable"`` entities, identifiers, and standing
  relationships (private individuals, internal review records, campaign
  contribution edges under 52 U.S.C. 30111(a)(4), and financial-disclosure
  edges under 5 U.S.C. 13107 are excluded fail-closed).
- Uses stdlib + ``httpx`` + ``duckdb`` only (no ``pyarrow``, ``polars``,
  ``pandas``, or private enclave dependencies).
"""

from __future__ import annotations

from collections import OrderedDict
from collections.abc import Callable, Collection, Iterable, Iterator, Mapping, Sequence
from concurrent.futures import Future, ThreadPoolExecutor, as_completed
from contextlib import contextmanager
import contextvars
from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import Decimal
import fnmatch
import hashlib
import http.cookiejar
import json
import logging
import math
import os
from pathlib import Path
import re
import stat
import sys
import tempfile
import threading
from time import monotonic
from types import MappingProxyType
from typing import Any, Literal, get_args
from urllib.parse import urljoin, urlsplit

import duckdb
import httpx

from spicy_regs.runtime_bounds import RequestBound, bounded_connection, checkpoint, remaining_timeout

logger = logging.getLogger(__name__)

DEFAULT_SPICYENTITIES_PUBLICATION_URL = "https://data.spicygov.ai/spicyentities/publication.v2.json"
LEGACY_V1_SPICYENTITIES_PUBLICATION_URL = "https://data.spicygov.ai/spicyentities/publication.v1.json"
ALLOWED_HTTPS_ORIGINS: frozenset[str] = frozenset({"https://data.spicygov.ai"})
EXPECTED_SCHEMA_VERSION = "spicyentities.publication.v1"
DEFAULT_SCHEMA_VERSION = "spicyentities.publication.v2"
SUPPORTED_SCHEMA_VERSIONS: frozenset[str] = frozenset(
    {
        "spicyentities.publication.v1",
        "spicyentities.publication.v2",
    }
)
REQUIRED_AUDIENCE = "publishable"
MAX_TABLE_PARTS = 2048
MAX_POWER_DIFF_HISTORY = 256

REQUIRED_PUBLICATION_TABLES: tuple[str, ...] = (
    "projected_relationships",
    "people",
    "organizations",
    "entity_identifiers",
    "entity_resolution",
)

#: Optional publishable tables that may be declared in ``publication.v1.json`` or ``publication.v2.json``.
OPTIONAL_PUBLICATION_TABLES: tuple[str, ...] = (
    "relationship_episodes",
    "entity_labels",
    "entity_redirects",
    "entity_lifecycle_events",
    "organization_crosswalk",
    "person_crosswalk",
    "government_units",
    "government_unit_codes",
    "government_unit_events",
    "witness_appearance_decisions",
    "entity_judgements",
)

#: Forbidden internal table names refused fail-closed if declared in any public manifest.
_FORBIDDEN_INTERNAL_TABLES: frozenset[str] = frozenset(
    {
        "identity_review_events",
        "identity-review-events",
        "ct_witness_appearances",
        "ct-witness-appearances",
        "review_queue",
        "review-queue",
        "bundle_identifier_claims",
        "bundle-identifier-claims",
        "relationship_mentions",
        "relationship-mentions",
        "entity_overrides",
        "entity-overrides",
        "entity_matches",
        "entity-matches",
        "ct_meetings",
        "ct-meetings",
        "witness_public_mint_admissions",
        "witness-public-mint-admissions",
        "entity_relationships",
        "entity-relationships",
        "identifier_attributes",
        "identifier-attributes",
        "acquisitions",
        "originals",
        "normalized_entity_names",
        "normalized-entity-names",
    }
)
_FORBIDDEN_TABLE_PREFIXES: tuple[str, ...] = ("quarantine",)

#: Tables whose Parquet files MUST carry a VARCHAR ``audience`` column with every row == 'publishable'.
AUDIENCE_COLUMN_TABLES: frozenset[str] = frozenset(
    {
        "projected_relationships",
        "people",
        "organizations",
        "entity_resolution",
        "witness_appearance_decisions",
        "relationship_episodes",
        "organization_crosswalk",
        "person_crosswalk",
        "government_units",
        "government_unit_codes",
        "government_unit_events",
        "entity_judgements",
    }
)

#: Optional-audience publishable tables validated for required key columns and publishable audience when present.
_OPTIONAL_AUDIENCE_TABLE_REQUIRED_COLS: Mapping[str, frozenset[str]] = {
    "entity_identifiers": frozenset({"entity_kind", "source_system", "source_identifier", "person_id", "org_id"}),
    "entity_labels": frozenset({"entity_id", "label_kind", "label"}),
    "entity_redirects": frozenset({"entity_kind", "superseded_id", "current_id"}),
    "entity_lifecycle_events": frozenset({"event_id", "entity_id", "event_kind"}),
    "search_entities": frozenset({"source_id", "member_key", "entity_id"}),
}

#: Statutorily prohibited predicate patterns (52 U.S.C. 30111(a)(4), 5 U.S.C. 13107).
_FORBIDDEN_PREDICATE_PATTERNS: tuple[str, ...] = (
    "*contribut*",
    "*donor*",
    "*donation*",
    "*financial_disclosure*",
    "*disclosure*",
    "*receipt*",
    "*itcont*",
    "*small_donor*",
    "*campaign_gift*",
)
_RELATIONSHIP_TYPE_RE = re.compile(r"^[a-z][a-z0-9_]{1,63}$")

#: Allowed ``derivedTables`` keys in ``publication.v2.json``.
ALLOWED_DERIVED_TABLES: frozenset[str] = frozenset({"ultimate_controllers"})

#: Valid ``control_status`` values inside ``derived_ultimate_controllers.parquet``.
DERIVED_ULTIMATE_CONTROLLERS_STATUSES: frozenset[str] = frozenset(
    {
        "sole_majority",
        "blocking_minority_25",
        "cycle_solved_majority",
        "dispersed_or_cycle_unresolved",
    }
)

#: Allowed ``graphArtifacts`` top-level keys in ``publication.v2.json``.
ALLOWED_GRAPH_ARTIFACTS_KEYS: frozenset[str] = frozenset(
    {"audience", "topology", "nodes", "familyShards", "active"}
)

#: Allowed ``graphArtifacts.active`` keys in ``publication.v2.json``.
ALLOWED_GRAPH_ARTIFACTS_ACTIVE_KEYS: frozenset[str] = frozenset({"audience", "topology", "nodes"})

#: Canonical relationship families supported by Six Degrees & family CSR shards.
RelationshipFamily = Literal[
    "lobbying_fara",
    "boards_leadership",
    "ownership_control",
    "grants_payments",
    "sanctions_exclusions",
    "revolving_door_hearings",
]
VALID_RELATIONSHIP_FAMILIES: tuple[RelationshipFamily, ...] = get_args(RelationshipFamily)

#: Public DuckDB SQL views exposed lazily from this verified publication.
SPICYENTITIES_PUBLIC_VIEWS: tuple[str, ...] = ("spicyentities_projected_relationships",)

#: Canonical SpicyEntities standing relationship predicates (parity with spicyentities/guards.py + Wave C + seed-v73).
RelationshipType = Literal[
    "principal_campaign_committee",
    "authorized_committee",
    "joint_fundraising_participant",
    "leadership_pac_sponsor",
    "linked_candidate_committee",
    "connected_organization",
    "lobbies_for",
    "lobbyist_at",
    "lobbied_for",
    "affiliated_organization",
    "foreign_entity_interest",
    "committee_member",
    "judge_of",
    "appointed_by",
    "director_of",
    "officer_of",
    "ten_percent_owner_of",
    "insider_other_role_of",
    "former_insider_role_of",
    "ultimate_parent",
    "appointed_to",
    "former_official_of",
    "testified_representing",
    "nonprofit_officer_or_director_of",
    "political_org_director_of",
    "fara_represents_principal",
    "fara_agent_at",
    "ofac_related_to",
    "excluded_by_agency",
    "oira_meeting_with",
    "affiliated_committee",
    "leases_facility_from",
    "ror_parent_of",
    "ror_successor_of",
    "listed_affiliation_at_hearing",
    "employed_by",
    "fiduciary_of",
    "affiliated_exempt_org",
    "controlled_by_exempt_org",
    "fiscally_sponsored_by",
    "related_taxable_org",
    "cms_direct_owner_of",
    "cms_indirect_owner_of",
    "cms_managing_control_of",
    "cms_chow_successor_of",
    "cms_ma_parent_of",
    "gleif_direct_parent",
    "gleif_ultimate_parent",
    "gleif_fund_managed_by",
    "gleif_subfund_of",
    "pudl_ex21_subsidiary_of",
    "sec_adv_direct_owner_of",
    "sec_adv_indirect_owner_of",
    "sec_13f_manager_of",
    "sec_ncen_adviser_of",
    "state_legislator_in",
    "state_chamber_of",
    "epa_tri_parent_of",
    "state_corporate_manager_of",
    "state_charter_merged_into",
    # Wave C institutional predicates
    "granted_to",
    "paid_vendor",
    "pharma_payment_to_hospital",
    "manufactures_covered_drug",
    "election_vendor_paid_by",
    "supports_candidate",
    "opposes_candidate",
    "electioneering_about_candidate",
    "lobbied_agency",
    "lobbyist_conviction_recorded",
    "commented_on_agency",
    "represented_commenter",
    "filed_at_fcc",
    "represented_before_fcc",
    "lobbyist_connected_pac",
    "state_lobbies_for",
    "state_lobbyist_at",
    "state_lobbied_bill",
    "lobbied_bill_sponsored_by",
    "sponsored_official_travel",
    "educated_at",
    "panel_colleague_of",
    "litigated_in_court",
    "law_firm_appeared_in_court",
    "state_official_dual_employment",
    "fec_enforcement_respondent",
    "protested_procurement_at",
    # seed-v73 institutional predicates
    "bank_holding_subsidiary_of",
    "telecom_holding_subsidiary_of",
    "broadcast_licensee_of",
    "nuclear_licensee_of",
    "utility_interlock_director_of",
    "fed_reserve_director_of",
    "university_president_of",
    "audited_by",
    "plan_service_provider_for",
    "union_persuader_for",
    "faca_committee_member_of",
    "enforcement_action_against",
]

STANDING_RELATIONSHIP_TYPES: tuple[RelationshipType, ...] = get_args(RelationshipType)
STANDING_RELATIONSHIP_TYPE_SET: frozenset[str] = frozenset(STANDING_RELATIONSHIP_TYPES)

Direction = Literal["both", "outgoing", "incoming"]
VALID_DIRECTIONS: frozenset[str] = frozenset({"both", "outgoing", "incoming"})

PROJECTED_RELATIONSHIPS_COLUMNS: tuple[dict[str, Any], ...] = (
    {"column_name": "relationship_key", "column_type": "VARCHAR", "description": "Stable composite standing relationship key."},
    {"column_name": "as_of", "column_type": "DATE", "description": "Publication snapshot effective date."},
    {"column_name": "relationship_type", "column_type": "VARCHAR", "description": "Standing relationship predicate (e.g. testified_representing, former_official_of, appointed_to, connected_organization, ultimate_parent)."},
    {"column_name": "subject_kind", "column_type": "VARCHAR", "description": "Entity kind of subject ('person' or 'organization')."},
    {"column_name": "subject_system", "column_type": "VARCHAR", "description": "Source identifier system for subject."},
    {"column_name": "subject_identifier", "column_type": "VARCHAR", "description": "Native source identifier for subject."},
    {"column_name": "subject_entity_id", "column_type": "VARCHAR", "description": "Canonical SpicyEntities ID of subject (person:... or org:...)."},
    {"column_name": "object_kind", "column_type": "VARCHAR", "description": "Entity kind of object ('organization' or 'person')."},
    {"column_name": "object_system", "column_type": "VARCHAR", "description": "Source identifier system for object."},
    {"column_name": "object_identifier", "column_type": "VARCHAR", "description": "Native source identifier for object."},
    {"column_name": "object_entity_id", "column_type": "VARCHAR", "description": "Canonical SpicyEntities ID of object (org:... or person:...)."},
    {"column_name": "role_detail", "column_type": "VARCHAR", "description": "Observed title or role detail for the standing relationship."},
    {"column_name": "valid_from", "column_type": "DATE", "description": "Start bound. Check date_precision before treating it as an exact day."},
    {"column_name": "valid_through", "column_type": "DATE", "description": "End bound, null if open. Bounds can span gaps."},
    {"column_name": "is_current", "column_type": "BOOLEAN", "description": "Source interval flag. Confirmations and prior-role filings cannot establish ongoing employment."},
    {"column_name": "assumed_open", "column_type": "BOOLEAN", "description": "Whether current status is assumed open without explicit end date."},
    {"column_name": "asserted_by", "column_type": "VARCHAR", "description": "Source dataset/assertion provenance for the relationship."},
    {"column_name": "episode_count", "column_type": "BIGINT", "description": "Count of corroborating episodes supporting this standing edge."},
    {
        "column_name": "date_precision", "column_type": "VARCHAR",
        "description": "Only exact_day establishes day precision. Hearing years can be Congress or URL proxies. Null for legacy releases.",
    },
    {
        "column_name": "episode_evidence", "column_type": "VARCHAR",
        "description": "Public intervals split by chr(30). Fields split by chr(31) are start and end bounds, "
                       "precision, basis, source and evidence locator. Null for legacy releases.",
    },
    {"column_name": "conflict", "column_type": "BOOLEAN", "description": "Whether conflicting assertions were recorded for this edge."},
    {"column_name": "audience", "column_type": "VARCHAR", "description": "Visibility audience (strictly 'publishable')."},
)

USER_AGENT = "spicy-regs-spicyentities/1.0 (+https://spicygov.ai)"
MAX_CONTROL_BYTES = 16 * 1024 * 1024
MAX_PARQUET_BYTES = 128 * 1024 * 1024
MAX_RESOLVER_BYTES = 2 * 1024 * 1024 * 1024
DEFAULT_MAX_SEARCH_DOWNLOAD_BYTES = 128 * 1024 * 1024
DEFAULT_CONTROL_TIMEOUT_SECONDS = 10.0
DEFAULT_PARQUET_TIMEOUT_SECONDS = 45.0
DEFAULT_RESOLVER_TIMEOUT_SECONDS = 120.0
DEFAULT_POINTER_TTL_SECONDS = 300.0
DEFAULT_DUCKDB_MEMORY_LIMIT = "512MB"
_READ_CHUNK_BYTES = 64 * 1024

DEFAULT_STATUTORY_NOTICE = (
    "Public SpicyEntities export containing strictly audience='publishable' entities, "
    "identifiers, and eligible standing relationships. Private individuals, internal review "
    "records, campaign contribution edges (52 U.S.C. 30111(a)(4)), and financial-disclosure "
    "edges (5 U.S.C. 13107) are excluded fail-closed."
)

_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
_PREFIX_RE = re.compile(r"^releases/[A-Za-z0-9._-]+$")
_REMOTE_PATH_RE = re.compile(r"^[A-Za-z0-9._/=-]+$")
_PART_ID_RE = re.compile(r"^[A-Za-z0-9._/=-]+$")
_PARTITION_KEY_RE = re.compile(r"^[A-Za-z0-9_]+$")
_ENTITY_ID_RE = re.compile(r"^(?:person|org|gov_unit|ref_person|ref_org):[A-Za-z0-9._-]{1,64}$")
_PERSON_ID_RE = re.compile(r"^person:[A-Za-z0-9._-]{1,64}$")
_ENTITY_ID_SQL_PATTERN = "^(person|org|gov_unit|ref_person|ref_org):[A-Za-z0-9._-]{1,64}$"
_LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})


class SpicyEntitiesRemoteError(RuntimeError):
    """Base error for remote public SpicyEntities resolution, verification, or reads."""


class SpicyEntitiesAudienceError(SpicyEntitiesRemoteError):
    """Fail-closed refusal when a publication or Parquet is not strictly ``audience='publishable'``."""


class SpicyEntitiesIntegrityError(SpicyEntitiesRemoteError):
    """Fail-closed refusal on origin allowlist, pointer, hash, size, or schema mismatch."""


class SpicyEntitiesUnavailableError(SpicyEntitiesRemoteError):
    """Transient or upstream network/HTTP unavailability for the public publication."""


class SpicyEntitiesBudgetExceededError(SpicyEntitiesUnavailableError):
    """Refusal when a remote shard download would exceed the configured byte budget."""

    def __init__(self, message: str, *, required_bytes: int, budget_bytes: int) -> None:
        super().__init__(message)
        self.required_bytes = required_bytes
        self.budget_bytes = budget_bytes


@dataclass(frozen=True)
class SpicyEntitiesTablePartPin:
    """One immutable Parquet part pinned inside a SpicyEntities publication table."""

    part_id: str
    path: str
    url: str
    sha256: str
    size: int
    rows: int
    partition_values: Mapping[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        object.__setattr__(self, "partition_values", MappingProxyType(dict(self.partition_values)))


@dataclass(frozen=True)
class SpicyEntitiesTablePin:
    """One immutable Parquet table pinned in ``publication.v1.json`` or ``publication.v2.json``."""

    table_name: str
    path: str
    url: str
    sha256: str
    size: int
    rows: int
    audience: str
    parts: tuple[SpicyEntitiesTablePartPin, ...] = ()
    partition_keys: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if not self.parts:
            object.__setattr__(
                self,
                "parts",
                (
                    SpicyEntitiesTablePartPin(
                        part_id="single",
                        path=self.path,
                        url=self.url,
                        sha256=self.sha256,
                        size=self.size,
                        rows=self.rows,
                        partition_values={},
                    ),
                ),
            )
        else:
            object.__setattr__(self, "parts", tuple(self.parts))
        object.__setattr__(self, "partition_keys", tuple(self.partition_keys))


@dataclass(frozen=True)
class SpicyEntitiesGraphActiveArtifactsPin:
    """Verified active-subgraph CSR pins declared under ``graphArtifacts.active``."""

    topology: SpicyEntitiesTablePin
    nodes: SpicyEntitiesTablePin


@dataclass(frozen=True)
class SpicyEntitiesGraphArtifactsPin:
    """Verified CSR graph artifact pins declared under ``graphArtifacts`` in ``publication.v2.json``."""

    topology: SpicyEntitiesTablePin
    nodes: SpicyEntitiesTablePin
    family_shards: Mapping[str, SpicyEntitiesTablePin] = field(default_factory=dict)
    active: SpicyEntitiesGraphActiveArtifactsPin | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "family_shards", MappingProxyType(dict(self.family_shards)))


@dataclass(frozen=True)
class SpicyEntitiesDerivedTablePin:
    """Verified derived table pin declared under ``derivedTables`` in ``publication.v2.json``."""

    table_name: str
    path: str
    url: str
    sha256: str
    size: int
    rows: int
    audience: str
    assertion_basis: str
    method_version: str


@dataclass(frozen=True)
class SpicyEntitiesJsonArtifactPin:
    """Verified static JSON artifact pin (e.g. ``powerDiff.latest`` or ``powerDiff.index``)."""

    path: str
    url: str
    sha256: str
    size: int
    prev_release_id: str | None = None
    curr_release_id: str | None = None


@dataclass(frozen=True)
class SpicyEntitiesPowerDiffPin:
    """Verified ``powerDiff`` block pinned in ``publication.v2.json``."""

    latest: SpicyEntitiesJsonArtifactPin | None = None
    index: SpicyEntitiesJsonArtifactPin | None = None
    history: tuple[SpicyEntitiesJsonArtifactPin, ...] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, "history", tuple(self.history))


@dataclass(frozen=True)
class SpicyEntitiesPublication:
    """Verified, immutable ``audience='publishable'`` SpicyEntities publication."""

    pointer_url: str
    base_url: str
    prefix: str
    release_id: str
    lock_sha256: str
    published_at: str | None
    statutory_notice: str
    privacy_audit: dict[str, Any]
    tables: dict[str, SpicyEntitiesTablePin]
    fetched_at: float
    schema_version: str = EXPECTED_SCHEMA_VERSION
    search_entities: SpicyEntitiesTablePin | None = None
    graph_artifacts: SpicyEntitiesGraphArtifactsPin | None = None
    derived_tables: Mapping[str, SpicyEntitiesDerivedTablePin] = field(default_factory=dict)
    power_diff: SpicyEntitiesPowerDiffPin | None = None
    resolver_zst_url: str | None = None
    resolver_zst_bytes: int | None = None
    resolver_zst_sha256: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "derived_tables", MappingProxyType(dict(self.derived_tables)))

    def privacy_metadata(self) -> dict[str, Any]:
        return {
            "audience": REQUIRED_AUDIENCE,
            "privacy_audit_passed": bool(self.privacy_audit.get("passed", False)),
            "internal_rows_dropped": self.privacy_audit.get("internalRowsDropped"),
            "contains_private_individuals": False,
            "statutory_notice": self.statutory_notice,
        }

    def provenance(self, table_names: Iterable[str] | None = None) -> dict[str, Any]:
        selected = tuple(table_names) if table_names is not None else tuple(self.tables)
        table_pins: dict[str, Any] = {}
        for name in selected:
            pin = self.tables.get(name)
            if pin is None:
                continue
            entry: dict[str, Any] = {
                "rows": pin.rows,
                "sha256": pin.sha256,
                "size": pin.size,
                "path": pin.path,
                "audience": pin.audience,
            }
            if self.schema_version != EXPECTED_SCHEMA_VERSION or len(pin.parts) > 1 or pin.partition_keys:
                entry["partition_keys"] = list(pin.partition_keys)
                entry["part_count"] = len(pin.parts)
                entry["parts"] = [
                    {
                        "part_id": part.part_id,
                        "path": part.path,
                        "sha256": part.sha256,
                        "size": part.size,
                        "rows": part.rows,
                        "partition_values": dict(part.partition_values),
                    }
                    for part in pin.parts
                ]
            table_pins[name] = entry
        return {
            "schema_version": self.schema_version,
            "release_id": self.release_id,
            "lock_sha256": self.lock_sha256,
            "published_at": self.published_at,
            "audience": REQUIRED_AUDIENCE,
            "pointer_url": self.pointer_url,
            "tables": table_pins,
        }

    def mcp_description(self) -> dict[str, Any]:
        """JSON-serializable publication snapshot pinned inside MCP DuckDB connections."""
        rel_pin = self.tables["projected_relationships"]
        rel_desc: dict[str, Any] = {
            "table_name": "spicyentities_projected_relationships",
            "source_table": "projected_relationships",
            "description": (
                "Publishable SpicyEntities standing relationships across people and organizations "
                "(testified_representing, former_official_of, appointed_to, connected_organization, "
                "principal_campaign_committee, ultimate_parent, etc.)."
            ),
            "row_meaning": "One publishable standing relationship edge between canonical SpicyEntities IDs.",
            "purpose": self.statutory_notice,
            "rows": rel_pin.rows,
            "sha256": rel_pin.sha256,
            "size": rel_pin.size,
            "path": rel_pin.path,
            "columns": [dict(c) for c in PROJECTED_RELATIONSHIPS_COLUMNS],
        }
        if self.schema_version != EXPECTED_SCHEMA_VERSION or len(rel_pin.parts) > 1 or rel_pin.partition_keys:
            rel_desc["partition_keys"] = list(rel_pin.partition_keys)
            rel_desc["part_count"] = len(rel_pin.parts)
            rel_desc["parts"] = [
                {
                    "part_id": part.part_id,
                    "path": part.path,
                    "sha256": part.sha256,
                    "size": part.size,
                    "rows": part.rows,
                    "partition_values": dict(part.partition_values),
                }
                for part in rel_pin.parts
            ]
        return {
            "status": "bound",
            "schema_version": self.schema_version,
            "release_id": self.release_id,
            "lock_sha256": self.lock_sha256,
            "published_at": self.published_at,
            "audience": REQUIRED_AUDIENCE,
            "pointer_url": self.pointer_url,
            "privacy": self.privacy_metadata(),
            "tables": {
                "spicyentities_projected_relationships": rel_desc,
            },
        }


MAX_RANGE_PREFLIGHT_CACHE_ENTRIES = 4096
MAX_RANGE_PREFLIGHT_WORKERS = 8


@dataclass
class _PooledRangeHeadClient:
    client: httpx.Client
    active: int = 0
    retired: bool = False


_cache_lock = threading.Lock()
_publication_cache: dict[str, SpicyEntitiesPublication] = {}
_verified_parquet_audience: set[tuple[str, str]] = set()
_range_head_preflight_cache: OrderedDict[tuple[str, str, int], None] = OrderedDict()
_range_preflight_cache_generation = 0
_range_head_clients: dict[bool, _PooledRangeHeadClient] = {}
_cache_clear_hooks: list[Callable[[], None]] = []


class _RejectAllCookiePolicy(http.cookiejar.DefaultCookiePolicy):
    """Refuse to retain or replay cookies on pooled stateless HEAD clients."""

    def set_ok(self, cookie: Any, request: Any) -> bool:
        return False

    def return_ok(self, cookie: Any, request: Any) -> bool:
        return False


def register_cache_clear_hook(hook: Callable[[], None]) -> None:
    """Register a callback invoked by :func:`clear_spicyentities_remote_cache`."""
    with _cache_lock:
        if hook not in _cache_clear_hooks:
            _cache_clear_hooks.append(hook)


def clear_spicyentities_remote_cache() -> None:
    """Clear in-process publication pointer, verified-Parquet, and Range HEAD caches."""
    global _range_preflight_cache_generation
    clients_to_close: list[httpx.Client] = []
    with _cache_lock:
        _publication_cache.clear()
        _verified_parquet_audience.clear()
        _range_head_preflight_cache.clear()
        _range_preflight_cache_generation += 1
        for entry in _range_head_clients.values():
            entry.retired = True
            if entry.active == 0:
                clients_to_close.append(entry.client)
        _range_head_clients.clear()
        hooks = tuple(_cache_clear_hooks)
    for client in clients_to_close:
        try:
            client.close()
        except Exception as exc:
            logger.debug("Error closing pooled Range HEAD client (%s)", type(exc).__name__)
    for hook in hooks:
        hook()


def _pointer_ttl_seconds() -> float:
    raw = os.environ.get("SPICYENTITIES_PUBLICATION_TTL", "").strip()
    if not raw:
        return DEFAULT_POINTER_TTL_SECONDS
    try:
        ttl = float(raw)
    except ValueError:
        return DEFAULT_POINTER_TTL_SECONDS
    return max(0.0, ttl)


def _loopback_http_allowed(allow_loopback_http: bool | None) -> bool:
    if allow_loopback_http is not None:
        return allow_loopback_http
    return os.environ.get("SPICYENTITIES_ALLOW_LOOPBACK_HTTP", "").strip() == "1"


def _origin_of(parsed_url: Any) -> str:
    return f"{parsed_url.scheme.lower()}://{parsed_url.netloc.lower()}"


def _validate_pointer_url(url: str, *, allow_loopback_http: bool | None = None) -> str:
    cleaned = url.strip()
    if not cleaned:
        raise SpicyEntitiesIntegrityError("SpicyEntities publication URL must not be empty.")
    if any(ch in cleaned for ch in ("'", "\\", "\x00", "\n", "\r", " ", "\t")):
        raise SpicyEntitiesIntegrityError("SpicyEntities publication URL contains illegal characters.")
    parsed = urlsplit(cleaned)
    host = (parsed.hostname or "").lower()
    if (
        not host
        or parsed.username is not None
        or parsed.password is not None
        or "@" in parsed.netloc
        or parsed.fragment
        or parsed.query
    ):
        raise SpicyEntitiesIntegrityError(
            "SpicyEntities publication URL must be a clean URL without credentials, query string, or fragment."
        )
    if parsed.scheme == "https":
        origin = _origin_of(parsed)
        if origin not in ALLOWED_HTTPS_ORIGINS:
            allowed = ", ".join(sorted(ALLOWED_HTTPS_ORIGINS))
            raise SpicyEntitiesIntegrityError(
                f"SpicyEntities publication URL origin {origin!r} is not in the HTTPS allowlist ({allowed})."
            )
    elif parsed.scheme == "http" and host in _LOOPBACK_HOSTS and _loopback_http_allowed(allow_loopback_http):
        pass
    else:
        raise SpicyEntitiesIntegrityError(
            "SpicyEntities publication URL must use an allowlisted https:// origin "
            "(loopback http:// requires explicit opt-in)."
        )
    path_parts = parsed.path.split("/")
    if (
        not parsed.path
        or not parsed.path.endswith(".json")
        or "/" not in parsed.path.lstrip("/")
        or "%" in parsed.path
        or any(part in (".", "..") for part in path_parts)
    ):
        raise SpicyEntitiesIntegrityError(
            "SpicyEntities publication URL must point to a clean JSON pointer path without traversal segments."
        )
    return cleaned


def resolve_spicyentities_publication_url(
    pointer_url: str | None = None,
    *,
    allow_loopback_http: bool | None = None,
) -> str:
    """Resolve and allowlist-validate the public SpicyEntities publication pointer URL.

    Precedence:
    1. Explicit ``pointer_url`` argument.
    2. ``SPICYENTITIES_PUBLICATION_URL`` environment variable.
    3. Default ``https://data.spicygov.ai/spicyentities/publication.v2.json``.
    """
    if pointer_url is not None and pointer_url.strip():
        return _validate_pointer_url(pointer_url, allow_loopback_http=allow_loopback_http)
    env_url = os.environ.get("SPICYENTITIES_PUBLICATION_URL", "").strip()
    if env_url:
        return _validate_pointer_url(env_url, allow_loopback_http=allow_loopback_http)
    return DEFAULT_SPICYENTITIES_PUBLICATION_URL


def resolve_cache_dir(cache_dir: Path | str | None = None) -> Path:
    """Resolve the local cache directory without hardcoded user paths."""
    if cache_dir is not None:
        return Path(cache_dir)
    env_dir = os.environ.get("SPICYENTITIES_CACHE_DIR", "").strip()
    if env_dir:
        return Path(env_dir)
    return Path(tempfile.gettempdir()) / "spicy-regs-spicyentities"


def resolve_max_search_download_bytes(max_total_bytes: int | None = None) -> int:
    """Resolve the hard cumulative byte budget for remote search/fallback shard downloads."""
    if max_total_bytes is not None:
        if isinstance(max_total_bytes, bool) or not isinstance(max_total_bytes, int) or max_total_bytes < 1:
            raise ValueError(f"Invalid max_total_bytes {max_total_bytes!r}; expected a positive integer.")
        return max_total_bytes
    raw = os.environ.get("SPICYENTITIES_MAX_SEARCH_BYTES", "").strip()
    if raw:
        try:
            parsed = int(raw)
        except ValueError:
            return DEFAULT_MAX_SEARCH_DOWNLOAD_BYTES
        if parsed >= 1:
            return parsed
    return DEFAULT_MAX_SEARCH_DOWNLOAD_BYTES


def normalize_entity_id(entity_id: str) -> str:
    """Validate a canonical SpicyEntities entity identifier (``person:``, ``org:``, ``gov_unit:``, ``ref_person:``, or ``ref_org:``)."""
    cleaned = entity_id.strip()
    if not _ENTITY_ID_RE.fullmatch(cleaned):
        raise ValueError(
            f"Invalid entity_id {entity_id!r}; expected 'person:<id>', 'org:<id>', 'gov_unit:<id>', "
            "'ref_person:<id>', or 'ref_org:<id>' (e.g. 'person:0edded22acec60f3' or 'org:98a53980b128d093')."
        )
    return cleaned


def normalize_person_id(person_id: str) -> str:
    """Validate a canonical SpicyEntities person identifier (``person:...``)."""
    cleaned = person_id.strip()
    if not _PERSON_ID_RE.fullmatch(cleaned):
        raise ValueError(
            f"Invalid person_id {person_id!r}; expected 'person:<id>' (e.g. 'person:0edded22acec60f3')."
        )
    return cleaned


def is_forbidden_relationship_type(relationship_type: str) -> bool:
    """Return True if ``relationship_type`` matches a statutorily forbidden predicate pattern."""
    cleaned = relationship_type.strip().lower()
    return any(fnmatch.fnmatchcase(cleaned, pat) for pat in _FORBIDDEN_PREDICATE_PATTERNS)


def publication_relationship_types(publication: SpicyEntitiesPublication) -> frozenset[str]:
    """Return relationship_type partition values advertised by a verified publication (excluding forbidden patterns)."""
    pin = publication.tables.get("projected_relationships")
    if pin is None or "relationship_type" not in pin.partition_keys:
        return frozenset()
    advertised: set[str] = set()
    for part in pin.parts:
        raw_val = part.partition_values.get("relationship_type")
        if not isinstance(raw_val, str):
            continue
        cleaned = raw_val.strip().lower()
        if _RELATIONSHIP_TYPE_RE.fullmatch(cleaned) and not is_forbidden_relationship_type(cleaned):
            advertised.add(cleaned)
    return frozenset(advertised)


def normalize_relationship_type(
    relationship_type: str,
    *,
    allowed_types: Collection[str] | None = None,
    allow_unknown: bool = False,
) -> str:
    """Normalize and validate a standing relationship predicate.

    Supports all canonical SpicyEntities predicates in ``STANDING_RELATIONSHIP_TYPES``
    plus any non-forbidden predicates advertised by a verified ``publication.v2`` release
    (via ``allowed_types``), while rejecting statutorily forbidden predicates fail-closed.
    """
    cleaned = relationship_type.strip().lower()
    if not _RELATIONSHIP_TYPE_RE.fullmatch(cleaned):
        raise ValueError(
            f"Invalid relationship_type {relationship_type!r}; expected lowercase snake_case predicate identifier."
        )
    if is_forbidden_relationship_type(cleaned):
        raise ValueError(
            f"Forbidden relationship_type {relationship_type!r}; campaign contribution and financial-disclosure "
            "predicates are excluded fail-closed."
        )
    if cleaned in STANDING_RELATIONSHIP_TYPE_SET:
        return cleaned
    if allowed_types is not None and cleaned in allowed_types:
        return cleaned
    if allow_unknown:
        return cleaned
    allowed = ", ".join(STANDING_RELATIONSHIP_TYPES)
    raise ValueError(
        f"Unsupported relationship_type {relationship_type!r}; expected one of: {allowed}."
    )


def _escape_like(value: str) -> str:
    return value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def _validate_hex64(value: Any, label: str) -> str:
    if not isinstance(value, str) or not _HEX64_RE.fullmatch(value):
        raise SpicyEntitiesIntegrityError(f"Invalid {label}: expected 64-character lowercase hex digest.")
    return value


def _validate_non_negative_int(value: Any, label: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise SpicyEntitiesIntegrityError(f"Invalid {label}: expected non-negative integer.")
    return value


def _validate_prefix(value: Any) -> str:
    if not isinstance(value, str) or not _PREFIX_RE.fullmatch(value):
        raise SpicyEntitiesIntegrityError(
            f"Invalid publication prefix {value!r}: expected 'releases/<release-slug>' without traversal."
        )
    parts = value.split("/")
    if any(part in ("", ".", "..") for part in parts):
        raise SpicyEntitiesIntegrityError(f"Invalid publication prefix {value!r}.")
    return value


def _is_forbidden_table_name(name: str) -> bool:
    low = name.strip().lower()
    alt = low.replace("-", "_")
    if low in _FORBIDDEN_INTERNAL_TABLES or alt in _FORBIDDEN_INTERNAL_TABLES:
        return True
    return any(low.startswith(pref) or alt.startswith(pref) for pref in _FORBIDDEN_TABLE_PREFIXES)


def _validate_table_path(value: Any, *, prefix: str, label: str) -> str:
    if not isinstance(value, str) or not value:
        raise SpicyEntitiesIntegrityError(f"Invalid {label}: expected non-empty relative path.")
    if value.startswith("/") or not _REMOTE_PATH_RE.fullmatch(value):
        raise SpicyEntitiesIntegrityError(
            f"Invalid {label}: path must match ^[A-Za-z0-9._/=-]+$ without leading slash."
        )
    parts = value.split("/")
    if any(part in ("", ".", "..") for part in parts):
        raise SpicyEntitiesIntegrityError(f"Invalid {label}: path contains traversal segments.")
    expected_prefix = f"{prefix}/"
    if not value.startswith(expected_prefix) or not value.endswith(".parquet"):
        raise SpicyEntitiesIntegrityError(
            f"Invalid {label}: path must stay inside {expected_prefix!r} and end with '.parquet'."
        )
    return value


def _validate_json_artifact_path(value: Any, *, prefix: str, label: str) -> str:
    if not isinstance(value, str) or not value:
        raise SpicyEntitiesIntegrityError(f"Invalid {label}: expected non-empty relative path.")
    if value.startswith("/") or not _REMOTE_PATH_RE.fullmatch(value):
        raise SpicyEntitiesIntegrityError(
            f"Invalid {label}: path must match ^[A-Za-z0-9._/=-]+$ without leading slash."
        )
    parts = value.split("/")
    if any(part in ("", ".", "..") for part in parts):
        raise SpicyEntitiesIntegrityError(f"Invalid {label}: path contains traversal segments.")
    allowed_prefixes = (f"{prefix}/", "power_diff/")
    if not value.startswith(allowed_prefixes) or not value.endswith(".json"):
        raise SpicyEntitiesIntegrityError(
            f"Invalid {label}: path must stay inside {prefix + '/'!r} or 'power_diff/' and end with '.json'."
        )
    return value


def _validate_part_id(value: Any, *, label: str) -> str:
    if not isinstance(value, str) or not value:
        raise SpicyEntitiesIntegrityError(f"Invalid {label}: expected non-empty partId.")
    if value.startswith("/") or not _PART_ID_RE.fullmatch(value):
        raise SpicyEntitiesIntegrityError(f"Invalid {label}: partId {value!r} contains illegal characters.")
    if any(segment in ("", ".", "..") for segment in value.split("/")):
        raise SpicyEntitiesIntegrityError(f"Invalid {label}: partId {value!r} contains traversal segments.")
    return value


def _validate_partition_keys(value: Any, *, label: str) -> tuple[str, ...]:
    if not isinstance(value, (list, tuple)):
        raise SpicyEntitiesIntegrityError(f"Invalid {label}: expected list of partition key names.")
    seen: set[str] = set()
    keys: list[str] = []
    for raw_key in value:
        if not isinstance(raw_key, str) or not _PARTITION_KEY_RE.fullmatch(raw_key):
            raise SpicyEntitiesIntegrityError(f"Invalid {label}: invalid partition key {raw_key!r}.")
        if raw_key in seen:
            raise SpicyEntitiesIntegrityError(f"Invalid {label}: duplicate partition key {raw_key!r}.")
        seen.add(raw_key)
        keys.append(raw_key)
    return tuple(keys)


def _validate_partition_values(
    value: Any,
    *,
    expected_keys: frozenset[str] | None,
    label: str,
) -> dict[str, str]:
    if not isinstance(value, Mapping):
        raise SpicyEntitiesIntegrityError(f"Invalid {label}: expected mapping of partitionValues.")
    cleaned: dict[str, str] = {}
    for k, v in value.items():
        if not isinstance(k, str) or not _PARTITION_KEY_RE.fullmatch(k):
            raise SpicyEntitiesIntegrityError(f"Invalid {label}: invalid partition key {k!r}.")
        if not isinstance(v, str):
            raise SpicyEntitiesIntegrityError(f"Invalid {label}: partition value for {k!r} must be a string.")
        cleaned[k] = v
    if expected_keys is not None and set(cleaned) != expected_keys:
        raise SpicyEntitiesIntegrityError(
            f"Invalid {label}: partitionValues keys {sorted(cleaned)} do not match "
            f"declared partitionKeys {sorted(expected_keys)}."
        )
    return cleaned


def _aggregate_parts_sha256(parts: Sequence[SpicyEntitiesTablePartPin]) -> str:
    payload = [
        [
            part.part_id,
            part.path,
            part.sha256,
            part.size,
            part.rows,
            sorted(part.partition_values.items()),
        ]
        for part in parts
    ]
    return hashlib.sha256(json.dumps(payload, separators=(",", ":")).encode("utf-8")).hexdigest()


def _join_same_origin(base_url: str, rel_path: str, *, label: str) -> str:
    """Join ``base_url`` and validated ``rel_path`` and re-verify exact same-origin invariants."""
    normalized_base = base_url.rstrip("/")
    candidate = urljoin(f"{normalized_base}/", rel_path)
    base_parsed = urlsplit(normalized_base)
    cand_parsed = urlsplit(candidate)
    expected_path_prefix = f"{base_parsed.path.rstrip('/')}/"
    if (
        (cand_parsed.scheme, cand_parsed.netloc) != (base_parsed.scheme, base_parsed.netloc)
        or cand_parsed.username is not None
        or cand_parsed.password is not None
        or "@" in cand_parsed.netloc
        or cand_parsed.query
        or cand_parsed.fragment
        or not cand_parsed.path.startswith(expected_path_prefix)
    ):
        raise SpicyEntitiesIntegrityError(f"Derived URL for {label} violated same-origin invariants.")
    return candidate


def _ensure_private_dir(path: Path) -> None:
    try:
        path.mkdir(parents=True, mode=0o700, exist_ok=True)
        fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    except OSError as exc:
        raise SpicyEntitiesIntegrityError(f"Cache directory {path} is not a safe private directory: {exc}") from exc
    try:
        info = os.fstat(fd)
        if info.st_uid != os.geteuid():
            raise SpicyEntitiesIntegrityError(f"Cache directory {path} is not owned by the current user.")
        if stat.S_IMODE(info.st_mode) & 0o077:
            os.fchmod(fd, 0o700)
    except OSError as exc:
        raise SpicyEntitiesIntegrityError(f"Cannot verify permissions on cache directory {path}: {exc}") from exc
    finally:
        os.close(fd)


def _http_timeout(default_seconds: float) -> httpx.Timeout:
    bounded = remaining_timeout(default_seconds)
    read_timeout = max(0.5, bounded)
    connect_timeout = min(5.0, read_timeout)
    return httpx.Timeout(read_timeout, connect=connect_timeout)


def _client_trust_env(url: str) -> bool:
    host = (urlsplit(url).hostname or "").lower()
    return host not in _LOOPBACK_HOSTS


def _stream_bytes(url: str, *, max_bytes: int, timeout: float) -> Iterator[bytes]:
    checkpoint()
    headers = {"User-Agent": USER_AGENT, "Accept-Encoding": "identity"}
    received = 0
    try:
        with (
            httpx.Client(
                headers=headers,
                timeout=_http_timeout(timeout),
                follow_redirects=False,
                trust_env=_client_trust_env(url),
            ) as client,
            client.stream("GET", url) as response,
        ):
            if response.status_code != 200:
                raise SpicyEntitiesUnavailableError(
                    f"HTTP {response.status_code} fetching public SpicyEntities resource: {url}"
                )
            for chunk in response.iter_raw():
                checkpoint()
                if not chunk:
                    continue
                received += len(chunk)
                if received > max_bytes:
                    raise SpicyEntitiesIntegrityError(f"Resource exceeds {max_bytes}-byte safety cap: {url}")
                yield chunk
    except (SpicyEntitiesRemoteError, TimeoutError):
        raise
    except (httpx.HTTPError, httpx.InvalidURL, OSError) as exc:
        raise SpicyEntitiesUnavailableError(f"Could not fetch public SpicyEntities resource {url}: {exc}") from exc


def _fetch_bytes(url: str, *, max_bytes: int, timeout: float = DEFAULT_CONTROL_TIMEOUT_SECONDS) -> bytes:
    buf = bytearray()
    for chunk in _stream_bytes(url, max_bytes=max_bytes, timeout=timeout):
        buf.extend(chunk)
    return bytes(buf)


def _parse_json_bytes(raw: bytes, label: str) -> dict[str, Any]:
    try:
        parsed = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise SpicyEntitiesIntegrityError(f"Malformed JSON in {label}: {exc}") from exc
    if not isinstance(parsed, dict):
        raise SpicyEntitiesIntegrityError(f"Expected JSON object in {label}.")
    return parsed


def _parse_single_parquet_pin(
    entry: Any,
    *,
    table_name: str,
    prefix: str,
    base_url: str,
    label: str,
    require_entry_audience: bool = False,
) -> SpicyEntitiesTablePin:
    if not isinstance(entry, Mapping):
        raise SpicyEntitiesIntegrityError(f"Invalid {label}: expected JSON object.")
    if require_entry_audience or "audience" in entry:
        entry_audience = entry.get("audience")
        if entry_audience != REQUIRED_AUDIENCE:
            raise SpicyEntitiesAudienceError(
                f"Refusing {label}: expected audience={REQUIRED_AUDIENCE!r}, got {entry_audience!r}."
            )
    rel_path = _validate_table_path(entry.get("path"), prefix=prefix, label=f"{label}.path")
    derived_url = _join_same_origin(base_url, rel_path, label=label)
    if "url" in entry:
        declared_url = entry["url"]
        if declared_url != derived_url:
            raise SpicyEntitiesIntegrityError(
                f"{label} URL {declared_url!r} does not match verified same-origin URL {derived_url!r}."
            )
    sha = _validate_hex64(entry.get("sha256"), f"{label}.sha256")
    size = _validate_non_negative_int(entry.get("bytes"), f"{label}.bytes")
    if size > MAX_PARQUET_BYTES:
        raise SpicyEntitiesIntegrityError(f"{label} declared size {size} exceeds {MAX_PARQUET_BYTES}-byte limit.")
    rows = _validate_non_negative_int(entry.get("rows"), f"{label}.rows")
    return SpicyEntitiesTablePin(
        table_name=table_name,
        path=rel_path,
        url=derived_url,
        sha256=sha,
        size=size,
        rows=rows,
        audience=REQUIRED_AUDIENCE,
    )


def _parse_table_entry(
    table_name: str,
    entry: Any,
    *,
    schema_version: str,
    prefix: str,
    base_url: str,
) -> SpicyEntitiesTablePin:
    if not isinstance(entry, Mapping):
        raise SpicyEntitiesIntegrityError(f"{schema_version} table {table_name!r} must be a JSON object.")
    table_audience = entry.get("audience")
    if table_audience != REQUIRED_AUDIENCE:
        raise SpicyEntitiesAudienceError(
            f"Refusing SpicyEntities table {table_name!r}: expected audience={REQUIRED_AUDIENCE!r}, "
            f"got {table_audience!r}."
        )

    if schema_version == "spicyentities.publication.v1":
        return _parse_single_parquet_pin(
            entry,
            table_name=table_name,
            prefix=prefix,
            base_url=base_url,
            label=f"tables.{table_name}",
            require_entry_audience=True,
        )

    raw_parts = entry.get("parts")
    if not isinstance(raw_parts, (list, tuple)) or not raw_parts:
        raise SpicyEntitiesIntegrityError(
            f"Table {table_name!r} in {schema_version} requires a non-empty 'parts' list."
        )
    if len(raw_parts) > MAX_TABLE_PARTS:
        raise SpicyEntitiesIntegrityError(
            f"Table {table_name!r} declares {len(raw_parts)} parts, exceeding safety cap {MAX_TABLE_PARTS}."
        )

    raw_pkeys = entry.get("partitionKeys")
    declared_pkeys: tuple[str, ...] | None = (
        _validate_partition_keys(raw_pkeys, label=f"tables.{table_name}.partitionKeys")
        if raw_pkeys is not None
        else None
    )
    expected_pkey_set: frozenset[str] | None = frozenset(declared_pkeys) if declared_pkeys is not None else None

    parts_list: list[SpicyEntitiesTablePartPin] = []
    seen_part_ids: set[str] = set()
    seen_part_paths: set[str] = set()
    seen_partition_tuples: set[tuple[tuple[str, str], ...]] = set()
    for idx, part_entry in enumerate(raw_parts):
        part_label = f"tables.{table_name}.parts[{idx}]"
        if not isinstance(part_entry, Mapping):
            raise SpicyEntitiesIntegrityError(f"Invalid {part_label}: expected JSON object.")
        part_id = _validate_part_id(part_entry.get("partId"), label=f"{part_label}.partId")
        if part_id in seen_part_ids:
            raise SpicyEntitiesIntegrityError(f"Duplicate partId {part_id!r} in table {table_name!r}.")
        seen_part_ids.add(part_id)

        raw_pv = part_entry.get("partitionValues")
        if raw_pv is None:
            raise SpicyEntitiesIntegrityError(f"Missing {part_label}.partitionValues.")
        pv = _validate_partition_values(
            raw_pv,
            expected_keys=expected_pkey_set,
            label=f"{part_label}.partitionValues",
        )
        if "relationship_type" in pv and is_forbidden_relationship_type(pv["relationship_type"]):
            raise SpicyEntitiesAudienceError(
                f"Refusing {part_label}: statutorily forbidden relationship_type partition "
                f"{pv['relationship_type']!r}."
            )
        if expected_pkey_set is None:
            expected_pkey_set = frozenset(pv)
            declared_pkeys = tuple(sorted(pv))
        pv_tuple = tuple(sorted(pv.items()))
        if pv_tuple in seen_partition_tuples:
            raise SpicyEntitiesIntegrityError(f"Duplicate partitionValues {dict(pv_tuple)!r} in table {table_name!r}.")
        seen_partition_tuples.add(pv_tuple)

        part_path = _validate_table_path(
            part_entry.get("path"),
            prefix=prefix,
            label=f"{part_label}.path",
        )
        if part_path in seen_part_paths:
            raise SpicyEntitiesIntegrityError(f"Duplicate part path {part_path!r} in table {table_name!r}.")
        seen_part_paths.add(part_path)

        part_url = _join_same_origin(base_url, part_path, label=part_label)
        declared_part_url = part_entry.get("url")
        if declared_part_url is not None and declared_part_url != part_url:
            raise SpicyEntitiesIntegrityError(
                f"Part {part_label} URL {declared_part_url!r} does not match verified same-origin URL {part_url!r}."
            )
        part_sha = _validate_hex64(part_entry.get("sha256"), f"{part_label}.sha256")
        part_size = _validate_non_negative_int(part_entry.get("bytes"), f"{part_label}.bytes")
        if part_size > MAX_PARQUET_BYTES:
            raise SpicyEntitiesIntegrityError(
                f"Part {part_label} declared size {part_size} exceeds {MAX_PARQUET_BYTES}-byte limit."
            )
        part_rows = _validate_non_negative_int(part_entry.get("rows"), f"{part_label}.rows")
        parts_list.append(
            SpicyEntitiesTablePartPin(
                part_id=part_id,
                path=part_path,
                url=part_url,
                sha256=part_sha,
                size=part_size,
                rows=part_rows,
                partition_values=pv,
            )
        )

    total_size = _validate_non_negative_int(entry.get("bytes"), f"tables.{table_name}.bytes")
    total_rows = _validate_non_negative_int(entry.get("rows"), f"tables.{table_name}.rows")
    sum_size = sum(p.size for p in parts_list)
    sum_rows = sum(p.rows for p in parts_list)
    if sum_size != total_size:
        raise SpicyEntitiesIntegrityError(
            f"Table {table_name!r} sum(part.bytes)={sum_size} does not match declared bytes={total_size}."
        )
    if sum_rows != total_rows:
        raise SpicyEntitiesIntegrityError(
            f"Table {table_name!r} sum(part.rows)={sum_rows} does not match declared rows={total_rows}."
        )

    if len(parts_list) == 1:
        only = parts_list[0]
        if entry.get("path") is not None and entry.get("path") != only.path:
            raise SpicyEntitiesIntegrityError(f"Table {table_name!r} top-level path does not match single part path.")
        if entry.get("url") is not None and entry.get("url") != only.url:
            raise SpicyEntitiesIntegrityError(
                f"Table {table_name!r} top-level URL does not match verified same-origin URL {only.url!r}."
            )
        if entry.get("sha256") is not None and entry.get("sha256") != only.sha256:
            raise SpicyEntitiesIntegrityError(
                f"Table {table_name!r} top-level sha256 does not match single part sha256."
            )
        table_path, table_url, table_sha = only.path, only.url, only.sha256
    else:
        table_path = f"{prefix}/{table_name}"
        table_url = _join_same_origin(base_url, table_path, label=f"tables.{table_name}")
        table_sha = _aggregate_parts_sha256(parts_list)

    return SpicyEntitiesTablePin(
        table_name=table_name,
        path=table_path,
        url=table_url,
        sha256=table_sha,
        size=total_size,
        rows=total_rows,
        audience=REQUIRED_AUDIENCE,
        parts=tuple(parts_list),
        partition_keys=declared_pkeys or (),
    )


def _parse_graph_artifacts(
    raw: Any,
    *,
    prefix: str,
    base_url: str,
) -> SpicyEntitiesGraphArtifactsPin:
    if not isinstance(raw, Mapping):
        raise SpicyEntitiesIntegrityError("Invalid graphArtifacts: expected JSON object.")
    unknown_keys = sorted(str(k) for k in raw if not isinstance(k, str) or k not in ALLOWED_GRAPH_ARTIFACTS_KEYS)
    if unknown_keys:
        raise SpicyEntitiesIntegrityError(
            f"Refusing disallowed graphArtifacts key(s): {', '.join(unknown_keys)}."
        )
    if raw.get("audience") != REQUIRED_AUDIENCE:
        raise SpicyEntitiesAudienceError(
            f"Refusing graphArtifacts: expected audience={REQUIRED_AUDIENCE!r}, got {raw.get('audience')!r}."
        )
    topology = _parse_single_parquet_pin(
        raw.get("topology"),
        table_name="graph_topology",
        prefix=prefix,
        base_url=base_url,
        label="graphArtifacts.topology",
    )
    nodes = _parse_single_parquet_pin(
        raw.get("nodes"),
        table_name="graph_nodes",
        prefix=prefix,
        base_url=base_url,
        label="graphArtifacts.nodes",
    )
    family_shards: dict[str, SpicyEntitiesTablePin] = {}
    if "familyShards" in raw:
        raw_shards = raw["familyShards"]
        if not isinstance(raw_shards, Mapping) or not raw_shards:
            raise SpicyEntitiesIntegrityError("Invalid graphArtifacts.familyShards: expected non-empty JSON object.")
        valid_families = frozenset(VALID_RELATIONSHIP_FAMILIES)
        for family_name, shard_entry in raw_shards.items():
            if not isinstance(family_name, str) or family_name not in valid_families:
                raise SpicyEntitiesIntegrityError(
                    f"Unsupported graphArtifacts.familyShards key {family_name!r}; "
                    f"expected one of: {', '.join(VALID_RELATIONSHIP_FAMILIES)}."
                )
            family_shards[family_name] = _parse_single_parquet_pin(
                shard_entry,
                table_name="graph_topology",
                prefix=prefix,
                base_url=base_url,
                label=f"graphArtifacts.familyShards.{family_name}",
            )
    active_pin: SpicyEntitiesGraphActiveArtifactsPin | None = None
    if "active" in raw:
        raw_active = raw["active"]
        if not isinstance(raw_active, Mapping):
            raise SpicyEntitiesIntegrityError("Invalid graphArtifacts.active: expected JSON object.")
        unknown_active = sorted(
            str(k) for k in raw_active if not isinstance(k, str) or k not in ALLOWED_GRAPH_ARTIFACTS_ACTIVE_KEYS
        )
        if unknown_active:
            raise SpicyEntitiesIntegrityError(
                f"Refusing disallowed graphArtifacts.active key(s): {', '.join(unknown_active)}."
            )
        if "audience" in raw_active and raw_active["audience"] != REQUIRED_AUDIENCE:
            raise SpicyEntitiesAudienceError(
                f"Refusing graphArtifacts.active: expected audience={REQUIRED_AUDIENCE!r}, "
                f"got {raw_active['audience']!r}."
            )
        active_topology = _parse_single_parquet_pin(
            raw_active.get("topology"),
            table_name="graph_topology",
            prefix=prefix,
            base_url=base_url,
            label="graphArtifacts.active.topology",
        )
        active_nodes = _parse_single_parquet_pin(
            raw_active.get("nodes"),
            table_name="graph_nodes",
            prefix=prefix,
            base_url=base_url,
            label="graphArtifacts.active.nodes",
        )
        active_pin = SpicyEntitiesGraphActiveArtifactsPin(
            topology=active_topology,
            nodes=active_nodes,
        )
    return SpicyEntitiesGraphArtifactsPin(
        topology=topology,
        nodes=nodes,
        family_shards=family_shards,
        active=active_pin,
    )


def _parse_derived_tables(
    raw: Any,
    *,
    prefix: str,
    base_url: str,
) -> dict[str, SpicyEntitiesDerivedTablePin]:
    if not isinstance(raw, Mapping):
        raise SpicyEntitiesIntegrityError("Invalid derivedTables: expected JSON object.")
    if raw.get("audience") != REQUIRED_AUDIENCE:
        raise SpicyEntitiesAudienceError(
            f"Refusing derivedTables: expected audience={REQUIRED_AUDIENCE!r}, got {raw.get('audience')!r}."
        )
    table_keys = [k for k in raw if k != "audience"]
    if not table_keys:
        raise SpicyEntitiesIntegrityError("derivedTables must declare at least one derived table.")
    unknown = sorted(k for k in table_keys if k not in ALLOWED_DERIVED_TABLES)
    if unknown:
        raise SpicyEntitiesIntegrityError(f"Refusing disallowed derivedTables key(s): {', '.join(unknown)}.")
    parsed: dict[str, SpicyEntitiesDerivedTablePin] = {}
    for dkey in table_keys:
        entry = raw[dkey]
        if not isinstance(entry, Mapping):
            raise SpicyEntitiesIntegrityError(f"Invalid derivedTables.{dkey}: expected JSON object.")
        assertion_basis = entry.get("assertionBasis")
        if assertion_basis != "derived":
            raise SpicyEntitiesIntegrityError(
                f"Refusing derivedTables.{dkey}: assertionBasis must be 'derived', got {assertion_basis!r}."
            )
        method_version = entry.get("methodVersion")
        if not isinstance(method_version, str) or not method_version.strip():
            raise SpicyEntitiesIntegrityError(f"Refusing derivedTables.{dkey}: missing non-empty methodVersion.")
        pin = _parse_single_parquet_pin(
            entry,
            table_name=f"derived_{dkey}",
            prefix=prefix,
            base_url=base_url,
            label=f"derivedTables.{dkey}",
        )
        parsed[dkey] = SpicyEntitiesDerivedTablePin(
            table_name=f"derived_{dkey}",
            path=pin.path,
            url=pin.url,
            sha256=pin.sha256,
            size=pin.size,
            rows=pin.rows,
            audience=REQUIRED_AUDIENCE,
            assertion_basis="derived",
            method_version=method_version.strip(),
        )
    return parsed


def _extract_optional_release_id(
    entry: Mapping[str, Any],
    *,
    camel_key: str,
    snake_key: str,
    label: str,
) -> str | None:
    has_camel = camel_key in entry
    has_snake = snake_key in entry
    if not has_camel and not has_snake:
        return None
    values: list[str] = []
    for key in (camel_key, snake_key):
        if key not in entry:
            continue
        raw_val = entry[key]
        if not isinstance(raw_val, str) or not raw_val.strip() or any(ord(ch) < 32 or ch.isspace() for ch in raw_val):
            raise SpicyEntitiesIntegrityError(f"Invalid {label}.{key}.")
        values.append(raw_val.strip())
    if len(values) == 2 and values[0] != values[1]:
        raise SpicyEntitiesIntegrityError(f"Conflicting {label}.{camel_key} and {label}.{snake_key} values.")
    return values[0]


def _parse_json_artifact_pin(
    entry: Any,
    *,
    prefix: str,
    base_url: str,
    label: str,
) -> SpicyEntitiesJsonArtifactPin:
    if not isinstance(entry, Mapping):
        raise SpicyEntitiesIntegrityError(f"Invalid {label}: expected JSON object.")
    if "audience" in entry:
        entry_audience = entry["audience"]
        if entry_audience != REQUIRED_AUDIENCE:
            raise SpicyEntitiesAudienceError(
                f"Refusing {label}: expected audience={REQUIRED_AUDIENCE!r}, got {entry_audience!r}."
            )
    rel_path = _validate_json_artifact_path(entry.get("path"), prefix=prefix, label=f"{label}.path")
    derived_url = _join_same_origin(base_url, rel_path, label=label)
    if "url" in entry:
        declared_url = entry["url"]
        if declared_url != derived_url:
            raise SpicyEntitiesIntegrityError(
                f"{label} URL {declared_url!r} does not match verified same-origin URL {derived_url!r}."
            )
    sha = _validate_hex64(entry.get("sha256"), f"{label}.sha256")
    size = _validate_non_negative_int(entry.get("bytes"), f"{label}.bytes")
    if size > MAX_CONTROL_BYTES:
        raise SpicyEntitiesIntegrityError(f"{label} declared size {size} exceeds {MAX_CONTROL_BYTES}-byte limit.")
    prev_rel = _extract_optional_release_id(
        entry,
        camel_key="prevReleaseId",
        snake_key="prev_release_id",
        label=label,
    )
    curr_rel = _extract_optional_release_id(
        entry,
        camel_key="currReleaseId",
        snake_key="curr_release_id",
        label=label,
    )
    return SpicyEntitiesJsonArtifactPin(
        path=rel_path,
        url=derived_url,
        sha256=sha,
        size=size,
        prev_release_id=prev_rel,
        curr_release_id=curr_rel,
    )


def _parse_power_diff(
    raw: Any,
    *,
    prefix: str,
    base_url: str,
) -> SpicyEntitiesPowerDiffPin:
    if not isinstance(raw, Mapping):
        raise SpicyEntitiesIntegrityError("Invalid powerDiff: expected JSON object.")
    if raw.get("audience") != REQUIRED_AUDIENCE:
        raise SpicyEntitiesAudienceError(
            f"Refusing powerDiff: expected audience={REQUIRED_AUDIENCE!r}, got {raw.get('audience')!r}."
        )
    latest_pin = (
        _parse_json_artifact_pin(raw["latest"], prefix=prefix, base_url=base_url, label="powerDiff.latest")
        if "latest" in raw
        else None
    )
    index_pin = (
        _parse_json_artifact_pin(raw["index"], prefix=prefix, base_url=base_url, label="powerDiff.index")
        if "index" in raw
        else None
    )
    history_pins: list[SpicyEntitiesJsonArtifactPin] = []
    if "history" in raw:
        raw_history = raw["history"]
        if isinstance(raw_history, (list, tuple)):
            if len(raw_history) > MAX_POWER_DIFF_HISTORY:
                raise SpicyEntitiesIntegrityError(
                    f"powerDiff.history declares {len(raw_history)} entries, exceeding cap {MAX_POWER_DIFF_HISTORY}."
                )
            for idx, item in enumerate(raw_history):
                history_pins.append(
                    _parse_json_artifact_pin(
                        item,
                        prefix=prefix,
                        base_url=base_url,
                        label=f"powerDiff.history[{idx}]",
                    )
                )
        elif isinstance(raw_history, Mapping):
            if len(raw_history) > MAX_POWER_DIFF_HISTORY:
                raise SpicyEntitiesIntegrityError(
                    f"powerDiff.history declares {len(raw_history)} entries, exceeding cap {MAX_POWER_DIFF_HISTORY}."
                )
            for key, item in raw_history.items():
                history_pins.append(
                    _parse_json_artifact_pin(
                        item,
                        prefix=prefix,
                        base_url=base_url,
                        label=f"powerDiff.history[{key!r}]",
                    )
                )
        else:
            raise SpicyEntitiesIntegrityError("Invalid powerDiff.history: expected list or object.")

    if latest_pin is None and index_pin is None and not history_pins:
        raise SpicyEntitiesIntegrityError("powerDiff must declare at least one of latest, index, or history.")
    return SpicyEntitiesPowerDiffPin(
        latest=latest_pin,
        index=index_pin,
        history=tuple(history_pins),
    )


def parse_power_diff_index_pin(
    entry: Mapping[str, Any],
    *,
    publication: SpicyEntitiesPublication,
    label: str = "powerDiff.index.entry",
) -> SpicyEntitiesJsonArtifactPin:
    """Validate a candidate diff entry inside a verified ``powerDiff.index`` document."""
    return _parse_json_artifact_pin(
        entry,
        prefix=publication.prefix,
        base_url=publication.base_url,
        label=label,
    )


def _parse_and_verify_publication(pointer_url: str, *, expected_sha256: str | None = None) -> SpicyEntitiesPublication:
    pointer_base_url = pointer_url.rsplit("/", 1)[0]
    pointer_parsed = urlsplit(pointer_url)

    raw = _fetch_bytes(pointer_url, max_bytes=MAX_CONTROL_BYTES)
    if expected_sha256 is not None and hashlib.sha256(raw).hexdigest() != expected_sha256:
        raise SpicyEntitiesIntegrityError("Selected SpicyEntities publication differs from the approved snapshot")
    doc = _parse_json_bytes(raw, "SpicyEntities publication")

    schema_version = doc.get("schemaVersion")
    if not isinstance(schema_version, str) or schema_version not in SUPPORTED_SCHEMA_VERSIONS:
        raise SpicyEntitiesIntegrityError(f"Unexpected SpicyEntities publication schemaVersion: {schema_version!r}")

    release_id = doc.get("releaseId")
    if not isinstance(release_id, str) or not release_id.strip():
        raise SpicyEntitiesIntegrityError(f"{schema_version} is missing releaseId.")
    lock_sha256 = _validate_hex64(doc.get("lockSha256"), "publication.lockSha256")
    prefix = _validate_prefix(doc.get("prefix"))

    privacy_audit = doc.get("privacyAudit")
    if not isinstance(privacy_audit, Mapping) or privacy_audit.get("passed") is not True:
        raise SpicyEntitiesAudienceError("Refusing SpicyEntities publication: privacyAudit.passed is not true.")

    declared_base = doc.get("baseUrl")
    if isinstance(declared_base, str) and declared_base.strip():
        cleaned_base = declared_base.strip().rstrip("/")
        if any(ch in cleaned_base for ch in ("'", "\\", "\x00", "\n", "\r", " ", "\t")):
            raise SpicyEntitiesIntegrityError("publication.baseUrl contains illegal characters.")
        base_parsed = urlsplit(cleaned_base)
        if (
            (base_parsed.scheme, base_parsed.netloc) != (pointer_parsed.scheme, pointer_parsed.netloc)
            or base_parsed.username is not None
            or base_parsed.password is not None
            or "@" in base_parsed.netloc
            or base_parsed.query
            or base_parsed.fragment
            or "%" in base_parsed.path
            or any(part in (".", "..") for part in base_parsed.path.split("/"))
            or cleaned_base != pointer_base_url
        ):
            raise SpicyEntitiesIntegrityError(
                f"publication.baseUrl {cleaned_base!r} does not match pointer origin/prefix {pointer_base_url!r}."
            )
        base_url = cleaned_base
    else:
        base_url = pointer_base_url

    raw_tables = doc.get("tables")
    if not isinstance(raw_tables, Mapping):
        raise SpicyEntitiesIntegrityError(f"{schema_version} is missing 'tables' object.")

    for declared_name in raw_tables:
        if isinstance(declared_name, str) and _is_forbidden_table_name(declared_name):
            raise SpicyEntitiesAudienceError(
                f"Refusing SpicyEntities publication: forbidden internal table {declared_name!r}."
            )

    tables: dict[str, SpicyEntitiesTablePin] = {}
    for table_name in REQUIRED_PUBLICATION_TABLES:
        entry = raw_tables.get(table_name)
        if not isinstance(entry, Mapping):
            raise SpicyEntitiesIntegrityError(f"{schema_version} is missing required table {table_name!r}.")
        tables[table_name] = _parse_table_entry(
            table_name,
            entry,
            schema_version=schema_version,
            prefix=prefix,
            base_url=base_url,
        )

    for table_name in OPTIONAL_PUBLICATION_TABLES:
        if table_name not in raw_tables:
            continue
        tables[table_name] = _parse_table_entry(
            table_name,
            raw_tables[table_name],
            schema_version=schema_version,
            prefix=prefix,
            base_url=base_url,
        )

    search_entities = (
        _parse_table_entry(
            "search_entities",
            doc["searchEntities"],
            schema_version=schema_version,
            prefix=prefix,
            base_url=base_url,
        )
        if "searchEntities" in doc
        else None
    )
    graph_artifacts = (
        _parse_graph_artifacts(doc["graphArtifacts"], prefix=prefix, base_url=base_url)
        if "graphArtifacts" in doc
        else None
    )
    derived_tables = (
        _parse_derived_tables(doc["derivedTables"], prefix=prefix, base_url=base_url) if "derivedTables" in doc else {}
    )
    power_diff = _parse_power_diff(doc["powerDiff"], prefix=prefix, base_url=base_url) if "powerDiff" in doc else None
    resolver_zst_url: str | None = None
    resolver_zst_bytes: int | None = None
    resolver_zst_sha256: str | None = None
    if "resolver" in doc:
        raw_res = doc["resolver"]
        if not isinstance(raw_res, Mapping):
            raise SpicyEntitiesIntegrityError("Invalid resolver: expected JSON object.")
        if "audience" in raw_res and raw_res["audience"] != REQUIRED_AUDIENCE:
            raise SpicyEntitiesAudienceError(
                f"Refusing resolver: expected audience={REQUIRED_AUDIENCE!r}, got {raw_res['audience']!r}."
            )
        zst_info = _extract_zst_pin_from_mapping(
            raw_res,
            base_url=base_url,
            prefix=prefix,
            resolver_base=None,
            label="resolver",
            top_level_bounds_are_compressed=True,
            require_compressed_bounds=True,
        )
        if zst_info is not None:
            resolver_zst_url, _, resolver_zst_bytes, resolver_zst_sha256 = zst_info

    published_at = doc.get("publishedAt")
    statutory_notice = (
        doc["statutoryNotice"]
        if isinstance(doc.get("statutoryNotice"), str) and doc["statutoryNotice"].strip()
        else DEFAULT_STATUTORY_NOTICE
    )

    return SpicyEntitiesPublication(
        pointer_url=pointer_url,
        base_url=base_url,
        prefix=prefix,
        release_id=release_id.strip(),
        lock_sha256=lock_sha256,
        published_at=published_at if isinstance(published_at, str) else None,
        statutory_notice=statutory_notice,
        privacy_audit=dict(privacy_audit),
        tables=tables,
        fetched_at=monotonic(),
        schema_version=schema_version,
        search_entities=search_entities,
        graph_artifacts=graph_artifacts,
        derived_tables=derived_tables,
        power_diff=power_diff,
        resolver_zst_url=resolver_zst_url,
        resolver_zst_bytes=resolver_zst_bytes,
        resolver_zst_sha256=resolver_zst_sha256,
    )


def _import_zstandard() -> Any | None:
    """Import optional ``zstandard`` codec for bounded streaming ``.zst`` resolver downloads."""
    try:
        import zstandard
    except ImportError:
        return None
    return zstandard


def _validate_resolver_zst_url(
    raw_value: Any,
    *,
    base_url: str,
    prefix: str,
    resolver_base: str | None,
    label: str,
) -> str:
    if not isinstance(raw_value, str) or not raw_value.strip():
        raise SpicyEntitiesIntegrityError(f"Invalid {label}: expected non-empty .zst path or URL.")
    cleaned = raw_value.strip()
    if any(ch in cleaned for ch in ("'", "\\", "\x00", "\n", "\r", " ", "\t")):
        raise SpicyEntitiesIntegrityError(f"Invalid {label}: contains illegal characters.")
    if not cleaned.endswith(".zst"):
        raise SpicyEntitiesIntegrityError(f"Invalid {label}: expected '.zst' suffix.")
    if cleaned.startswith(("https://", "http://")):
        parsed = urlsplit(cleaned)
        base_parsed = urlsplit(base_url.rstrip("/"))
        expected_prefix_path = f"{base_parsed.path.rstrip('/')}/{prefix}/"
        if (
            (parsed.scheme, parsed.netloc) != (base_parsed.scheme, base_parsed.netloc)
            or parsed.username is not None
            or parsed.password is not None
            or "@" in parsed.netloc
            or parsed.query
            or parsed.fragment
            or "%" in parsed.path
            or any(seg in ("", ".", "..") for seg in parsed.path.lstrip("/").split("/"))
            or not parsed.path.startswith(expected_prefix_path)
        ):
            raise SpicyEntitiesIntegrityError(f"Derived URL for {label} violated same-origin or prefix invariants.")
        return cleaned
    if cleaned.startswith("/") or not _REMOTE_PATH_RE.fullmatch(cleaned):
        raise SpicyEntitiesIntegrityError(f"Invalid {label}: relative path contains illegal characters.")
    parts = cleaned.split("/")
    if any(part in ("", ".", "..") for part in parts):
        raise SpicyEntitiesIntegrityError(f"Invalid {label}: relative path contains traversal segments.")
    if cleaned.startswith(f"{prefix}/"):
        return _join_same_origin(base_url, cleaned, label=label)
    if resolver_base is not None and "/" not in cleaned:
        return _join_same_origin(resolver_base, cleaned, label=label)
    raise SpicyEntitiesIntegrityError(f"Invalid {label}: relative path must stay inside {prefix + '/'!r}.")


def _extract_zst_pin_from_mapping(
    entry: Mapping[str, Any],
    *,
    base_url: str,
    prefix: str,
    resolver_base: str | None,
    label: str,
    top_level_bounds_are_compressed: bool = False,
    require_compressed_bounds: bool = False,
) -> tuple[str, int, int | None, str | None] | None:
    """Inspect a seal or manifest mapping for an optional ``.zst`` resolver advertisement.

    When ``top_level_bounds_are_compressed`` is True (``publication.v2.json`` ``resolver`` block),
    flat top-level ``bytes``/``sha256`` are honored as the compressed artifact bounds; on a
    ``resolver.json`` seal, top-level ``bytes``/``sha256`` describe the uncompressed SQLite file.

    Returns ``(zst_url, compressed_cap, compressed_exact_bytes, compressed_sha256)`` or ``None``.
    """
    nested: Mapping[str, Any] | None = None
    nested_key: str | None = None
    for key in ("compressed", "zst"):
        if key in entry and entry[key] is not None:
            raw_nested = entry[key]
            if not isinstance(raw_nested, Mapping):
                raise SpicyEntitiesIntegrityError(f"Invalid {label}.{key}: expected JSON object.")
            nested = raw_nested
            nested_key = key
            break

    url_val: Any = None
    path_val: Any = None
    bytes_val: Any = None
    sha_val: Any = None
    pin_label = f"{label}.{nested_key}" if nested_key is not None else label

    if nested is not None:
        for ckey in ("codec", "compression", "encoding"):
            if ckey in nested and nested[ckey] is not None:
                cval = nested[ckey]
                if not isinstance(cval, str) or cval.strip().lower() not in ("zstd", "zst"):
                    raise SpicyEntitiesIntegrityError(
                        f"Unsupported {pin_label}.{ckey} {cval!r}; expected 'zstd'."
                    )
        url_val = nested.get("url")
        path_val = nested.get("path")
        bytes_val = nested.get("bytes") if "bytes" in nested else nested.get("compressedBytes")
        sha_val = nested.get("sha256") if "sha256" in nested else nested.get("compressedSha256")
        if url_val is None and path_val is None:
            raise SpicyEntitiesIntegrityError(f"Invalid {pin_label}: expected 'url' or 'path'.")
    else:
        for key in ("compressedUrl", "zstUrl", "databaseZstUrl"):
            if entry.get(key) is not None:
                url_val = entry[key]
                break
        if url_val is None:
            for key in ("databaseUrl", "url"):
                cand = entry.get(key)
                if isinstance(cand, str) and cand.strip().endswith(".zst"):
                    url_val = cand
                    break
        for key in ("compressedPath", "zstPath", "databaseZstPath"):
            if entry.get(key) is not None:
                path_val = entry[key]
                break
        if path_val is None:
            for key in ("databasePath", "path"):
                cand = entry.get(key)
                if isinstance(cand, str) and cand.strip().endswith(".zst"):
                    path_val = cand
                    break
        if url_val is None and path_val is None:
            return None
        bytes_keys = ("compressedBytes", "zstBytes", "bytes") if top_level_bounds_are_compressed else ("compressedBytes", "zstBytes")
        sha_keys = ("compressedSha256", "zstSha256", "sha256") if top_level_bounds_are_compressed else ("compressedSha256", "zstSha256")
        for key in bytes_keys:
            if entry.get(key) is not None:
                bytes_val = entry[key]
                break
        for key in sha_keys:
            if entry.get(key) is not None:
                sha_val = entry[key]
                break

    validated_url: str | None = None
    if path_val is not None:
        validated_url = _validate_resolver_zst_url(
            path_val,
            base_url=base_url,
            prefix=prefix,
            resolver_base=resolver_base,
            label=f"{pin_label}.path",
        )
    if url_val is not None:
        explicit_url = _validate_resolver_zst_url(
            url_val,
            base_url=base_url,
            prefix=prefix,
            resolver_base=resolver_base,
            label=f"{pin_label}.url",
        )
        if validated_url is not None and explicit_url != validated_url:
            raise SpicyEntitiesIntegrityError(
                f"{pin_label} URL {explicit_url!r} does not match verified path URL {validated_url!r}."
            )
        validated_url = explicit_url
    assert validated_url is not None

    if require_compressed_bounds and (bytes_val is None or sha_val is None):
        raise SpicyEntitiesIntegrityError(
            f"Refusing {pin_label}: .zst resolver pin must declare both compressed bytes and sha256."
        )

    compressed_exact_bytes: int | None = None
    compressed_cap = MAX_RESOLVER_BYTES
    if bytes_val is not None:
        compressed_exact_bytes = _validate_non_negative_int(bytes_val, f"{pin_label}.bytes")
        if not 0 < compressed_exact_bytes <= MAX_RESOLVER_BYTES:
            raise SpicyEntitiesIntegrityError(
                f"{pin_label} compressed size {compressed_exact_bytes} exceeds MAX_RESOLVER_BYTES ({MAX_RESOLVER_BYTES})."
            )
        compressed_cap = compressed_exact_bytes

    compressed_sha256: str | None = None
    if sha_val is not None:
        compressed_sha256 = _validate_hex64(sha_val, f"{pin_label}.sha256")

    return validated_url, compressed_cap, compressed_exact_bytes, compressed_sha256


class _BoundedChunkReader:
    """File-like adapter over a byte-chunk iterator with hard byte cap and SHA-256 accounting."""

    def __init__(self, chunks: Iterator[bytes], *, max_bytes: int) -> None:
        self._chunks = iter(chunks)
        self._max_bytes = max_bytes
        self._buf = bytearray()
        self._eof = False
        self._digest = hashlib.sha256()
        self.bytes_read = 0

    def readable(self) -> bool:
        return True

    def close(self) -> None:
        return None

    @property
    def digest_hex(self) -> str:
        return self._digest.hexdigest()

    def read(self, size: int = -1) -> bytes:
        checkpoint()
        if size == 0:
            return b""
        while not self._eof and (size < 0 or len(self._buf) < size):
            try:
                chunk = next(self._chunks)
            except StopIteration:
                self._eof = True
                break
            checkpoint()
            if not chunk:
                continue
            self.bytes_read += len(chunk)
            if self.bytes_read > self._max_bytes:
                raise SpicyEntitiesIntegrityError(
                    f"Compressed resolver stream exceeds {self._max_bytes}-byte safety cap."
                )
            self._digest.update(chunk)
            self._buf.extend(chunk)
        if size < 0 or size >= len(self._buf):
            out = bytes(self._buf)
            self._buf.clear()
            return out
        out = bytes(self._buf[:size])
        del self._buf[:size]
        return out


def _stream_decompress_zst_to_file(
    chunks: Iterator[bytes],
    dest: Any,
    *,
    expected_uncompressed_bytes: int,
    max_compressed_bytes: int,
    expected_compressed_bytes: int | None = None,
    expected_compressed_sha256: str | None = None,
    expected_uncompressed_sha256: str | None = None,
    zstd_module: Any | None = None,
) -> int:
    """Safely stream-decompress a ``.zst`` resolver into ``dest`` with strict uncompressed bounds."""
    if (
        isinstance(expected_uncompressed_bytes, bool)
        or not isinstance(expected_uncompressed_bytes, int)
        or not 0 < expected_uncompressed_bytes <= MAX_RESOLVER_BYTES
    ):
        raise SpicyEntitiesIntegrityError(
            f"Resolver uncompressed size {expected_uncompressed_bytes!r} exceeds MAX_RESOLVER_BYTES ({MAX_RESOLVER_BYTES})."
        )
    if (
        isinstance(max_compressed_bytes, bool)
        or not isinstance(max_compressed_bytes, int)
        or not 0 < max_compressed_bytes <= MAX_RESOLVER_BYTES
    ):
        raise SpicyEntitiesIntegrityError(
            f"Resolver compressed cap {max_compressed_bytes!r} exceeds MAX_RESOLVER_BYTES ({MAX_RESOLVER_BYTES})."
        )
    if expected_uncompressed_sha256 is not None:
        expected_uncompressed_sha256 = _validate_hex64(expected_uncompressed_sha256, "resolver.sha256")
    zstd = zstd_module if zstd_module is not None else _import_zstandard()
    if zstd is None:
        raise SpicyEntitiesUnavailableError("zstandard is required to decode .zst resolver archives.")

    uncompressed_cap = min(expected_uncompressed_bytes, MAX_RESOLVER_BYTES)
    reader_src = _BoundedChunkReader(chunks, max_bytes=max_compressed_bytes)
    uncompressed_digest = hashlib.sha256()
    zstd_error_cls = getattr(zstd, "ZstdError", None)
    written = 0
    try:
        dctx = zstd.ZstdDecompressor()
        with dctx.stream_reader(reader_src, read_size=_READ_CHUNK_BYTES, read_across_frames=True) as stream:
            while True:
                checkpoint()
                read_limit = min(_READ_CHUNK_BYTES, uncompressed_cap - written + 1)
                out = stream.read(read_limit)
                if not out:
                    break
                if written + len(out) > uncompressed_cap:
                    raise SpicyEntitiesIntegrityError(
                        f"Decompressed resolver exceeds {uncompressed_cap}-byte safety cap (refusing decompression bomb)."
                    )
                uncompressed_digest.update(out)
                dest.write(out)
                written += len(out)
        # Drain any trailing unread bytes so compressed size / SHA-256 checks reflect the full stream.
        while reader_src.read(_READ_CHUNK_BYTES):
            pass
    except (SpicyEntitiesRemoteError, TimeoutError):
        raise
    except Exception as exc:
        if zstd_error_cls is not None and isinstance(exc, zstd_error_cls):
            raise SpicyEntitiesIntegrityError(f"Malformed .zst resolver stream: {exc}") from exc
        raise

    if expected_compressed_bytes is not None and reader_src.bytes_read != expected_compressed_bytes:
        raise SpicyEntitiesIntegrityError(
            f"Compressed resolver size mismatch: expected {expected_compressed_bytes}, got {reader_src.bytes_read}."
        )
    if expected_compressed_sha256 is not None and reader_src.digest_hex != expected_compressed_sha256:
        raise SpicyEntitiesIntegrityError(
            f"Compressed resolver SHA-256 mismatch: expected {expected_compressed_sha256}, got {reader_src.digest_hex}."
        )
    if written != expected_uncompressed_bytes:
        raise SpicyEntitiesIntegrityError(
            f"Decompressed resolver size mismatch: expected {expected_uncompressed_bytes}, got {written}."
        )
    if expected_uncompressed_sha256 is not None and uncompressed_digest.hexdigest() != expected_uncompressed_sha256:
        raise SpicyEntitiesIntegrityError(
            f"Decompressed resolver SHA-256 mismatch: expected {expected_uncompressed_sha256}, "
            f"got {uncompressed_digest.hexdigest()}."
        )
    return written


def _install_resolver(directory: Path, publication_sha256: str, seal_sha256: str):
    """Admit one approved pack in a new, process-private directory, outside the SQL cache."""
    # Supplied by the image or by the host when this optional feature is enabled.
    from spicyentities.resolver import DATABASE, FORMAT, RUNTIME, SEAL, Resolver  # ty: ignore[unresolved-import]

    resolver_mod = sys.modules.get("spicyentities.resolver")
    supported_formats = tuple(getattr(resolver_mod, "SUPPORTED_FORMATS", (FORMAT,)))

    if directory.is_symlink():
        raise SpicyEntitiesIntegrityError(f"Resolver directory must not be a symlink: {directory}")
    _ensure_private_dir(directory)

    pointer = resolve_spicyentities_publication_url(allow_loopback_http=False)
    pub = _parse_and_verify_publication(pointer, expected_sha256=publication_sha256)
    base = _join_same_origin(pub.base_url, f"{pub.prefix}/resolver/{seal_sha256}", label="resolver")
    raw = _fetch_bytes(f"{base}/{SEAL}", max_bytes=64 * 1024)
    if hashlib.sha256(raw).hexdigest() != seal_sha256:
        raise SpicyEntitiesIntegrityError("Unexpected resolver seal")
    seal = _parse_json_bytes(raw, SEAL)
    size = _validate_non_negative_int(seal.get("bytes"), "resolver.bytes")
    expected_db_sha256 = _validate_hex64(seal.get("sha256"), "resolver.sha256")
    if not 0 < size <= MAX_RESOLVER_BYTES or (
        seal.get("format") not in supported_formats
        or seal.get("runtime") != RUNTIME
        or seal.get("privacy") != REQUIRED_AUDIENCE
        or seal.get("releaseId") != pub.release_id
        or seal.get("publicationSha256") != publication_sha256
    ):
        raise SpicyEntitiesIntegrityError("Resolver seal does not match the approved public release or reader")

    zst_spec = _extract_zst_pin_from_mapping(
        seal,
        base_url=pub.base_url,
        prefix=pub.prefix,
        resolver_base=base,
        label="resolver",
    )
    if zst_spec is None and pub.resolver_zst_url is not None and pub.resolver_zst_url.startswith(f"{base}/"):
        zst_cap = pub.resolver_zst_bytes if pub.resolver_zst_bytes is not None else MAX_RESOLVER_BYTES
        zst_spec = (pub.resolver_zst_url, zst_cap, pub.resolver_zst_bytes, pub.resolver_zst_sha256)

    zstd_mod = _import_zstandard() if zst_spec is not None else None
    if zst_spec is not None and zstd_mod is None:
        logger.info("zstandard is not installed; falling back to uncompressed resolver download.")

    seal_path = directory / SEAL
    db_path = directory / DATABASE
    try:
        with seal_path.open("xb") as file:
            file.write(raw)
            os.fchmod(file.fileno(), 0o400)
        with db_path.open("xb") as file:
            if zst_spec is not None and zstd_mod is not None:
                zst_url, compressed_cap, compressed_exact_bytes, compressed_sha256 = zst_spec
                _stream_decompress_zst_to_file(
                    _stream_bytes(
                        zst_url,
                        max_bytes=compressed_cap,
                        timeout=DEFAULT_RESOLVER_TIMEOUT_SECONDS,
                    ),
                    file,
                    expected_uncompressed_bytes=size,
                    max_compressed_bytes=compressed_cap,
                    expected_compressed_bytes=compressed_exact_bytes,
                    expected_compressed_sha256=compressed_sha256,
                    expected_uncompressed_sha256=expected_db_sha256,
                    zstd_module=zstd_mod,
                )
            else:
                for chunk in _stream_bytes(
                    f"{base}/{DATABASE}",
                    max_bytes=size,
                    timeout=DEFAULT_RESOLVER_TIMEOUT_SECONDS,
                ):
                    file.write(chunk)
            os.fchmod(file.fileno(), 0o400)
        # The owner verifies the final file size, digest, SQLite snapshot and runtime. A
        # pointer change during download must not install the previous generation.
        _parse_and_verify_publication(pointer, expected_sha256=publication_sha256)
        return Resolver(directory, seal_sha256=seal_sha256)
    except BaseException:
        for artifact_path in (db_path, seal_path):
            try:
                artifact_path.unlink(missing_ok=True)
            except OSError:
                pass
        raise


class HostedResolver:
    """Prepare once off the request path. No tool invocation starts a download or waits for one."""

    def __init__(self, publication_sha256: str, seal_sha256: str):
        self.publication_sha256 = _validate_hex64(publication_sha256, "publication digest")
        self.seal_sha256 = _validate_hex64(seal_sha256, "resolver seal digest")
        self._storage: tempfile.TemporaryDirectory[str] | None = None
        self._state = (None, "Preparing the approved public resolver pack")
        self._ready_event = threading.Event()
        self._worker = threading.Thread(target=self._prepare, name="spicyentities-resolver", daemon=True)
        self._worker.start()

    @property
    def is_ready(self) -> bool:
        reader, _ = self._state
        return reader is not None

    @property
    def is_preparing(self) -> bool:
        return not self._ready_event.is_set() and self._worker.is_alive()

    def wait_ready(
        self,
        timeout_seconds: float,
        *,
        cancel: threading.Event | None = None,
    ) -> bool:
        """Wait briefly for active background preparation to finish; never blocks if finished or failed."""
        if self.is_ready:
            return True
        if (
            self._ready_event.is_set()
            or isinstance(timeout_seconds, bool)
            or not isinstance(timeout_seconds, (int, float))
            or not math.isfinite(timeout_seconds)
            or timeout_seconds <= 0
        ):
            return self.is_ready
        end = monotonic() + timeout_seconds
        while not self._ready_event.is_set() and self._worker.is_alive():
            if cancel is not None and cancel.is_set():
                return self.is_ready
            checkpoint()
            left = end - monotonic()
            if left <= 0:
                break
            self._ready_event.wait(timeout=min(0.025, left))
        if cancel is not None and cancel.is_set():
            return self.is_ready
        checkpoint()
        return self.is_ready

    def _prepare(self):
        # This process also serves qualified FEC views. A failed pack must disable
        # candidate lookups without blocking port readiness or those unrelated tools.
        try:
            try:
                with RequestBound(120, "Resolver preparation deadline").scope():
                    self._storage = tempfile.TemporaryDirectory(prefix="spicyentities-resolver-")
                    reader = _install_resolver(Path(self._storage.name), self.publication_sha256, self.seal_sha256)
            except Exception as exc:
                self._state = (None, "Public resolver pack verification failed")
                logger.warning("Public resolver unavailable (%s)", type(exc).__name__)
                if self._storage is not None:
                    self._storage.cleanup()
                return
            self._state = (reader, None)
        finally:
            self._ready_event.set()

    def resolve(self, **kwargs):
        reader, reason = self._state
        if reader is None:
            return {"status": "unavailable", "reason": reason}
        return {
            **reader.resolve(**kwargs),
            "publication_sha256": self.publication_sha256,
            "seal_sha256": self.seal_sha256,
        }

    def search(self, **kwargs):
        reader, reason = self._state
        if reader is None:
            return {"status": "unavailable", "reason": reason}
        search_fn = getattr(reader, "search", None)
        if not callable(search_fn):
            return {"status": "unavailable", "reason": "Public resolver pack does not support search"}
        return {
            **search_fn(**kwargs),
            "publication_sha256": self.publication_sha256,
            "seal_sha256": self.seal_sha256,
        }


def load_spicyentities_publication(
    *,
    pointer_url: str | None = None,
    force_refresh: bool = False,
    allow_loopback_http: bool | None = None,
    expected_lock_sha256: str | None = None,
) -> SpicyEntitiesPublication:
    """Resolve and cryptographically verify the current public SpicyEntities publication."""
    raw_pin = (
        expected_lock_sha256
        if expected_lock_sha256 is not None
        else (os.environ.get("SPICYENTITIES_LOCK_SHA256", "").strip() or None)
    )
    pinned_lock: str | None = None
    if raw_pin is not None:
        cleaned_pin = raw_pin.strip() if isinstance(raw_pin, str) else raw_pin
        pinned_lock = _validate_hex64(cleaned_pin, "SPICYENTITIES_LOCK_SHA256")

    resolved_url = resolve_spicyentities_publication_url(pointer_url, allow_loopback_http=allow_loopback_http)
    ttl = _pointer_ttl_seconds()
    now = monotonic()
    with _cache_lock:
        cached = _publication_cache.get(resolved_url)
        if (
            cached is not None
            and not force_refresh
            and (ttl > 0 and (now - cached.fetched_at) < ttl)
            and (pinned_lock is None or cached.lock_sha256 == pinned_lock)
        ):
            return cached

    try:
        fresh = _parse_and_verify_publication(resolved_url)
    except SpicyEntitiesUnavailableError:
        if cached is not None and not force_refresh:
            if pinned_lock is not None and cached.lock_sha256 != pinned_lock:
                raise SpicyEntitiesIntegrityError(
                    f"SpicyEntities publication lock {cached.lock_sha256} does not match pinned {pinned_lock}."
                ) from None
            logger.warning(
                "SpicyEntities publication refresh failed for %s; serving previously verified lock %s",
                resolved_url,
                cached.lock_sha256[:12],
            )
            return cached
        raise

    with _cache_lock:
        if len(_publication_cache) >= 16:
            _publication_cache.clear()
        _publication_cache[resolved_url] = fresh
    if pinned_lock is not None and fresh.lock_sha256 != pinned_lock:
        raise SpicyEntitiesIntegrityError(
            f"SpicyEntities publication lock {fresh.lock_sha256} does not match pinned {pinned_lock}."
        )
    return fresh


@contextmanager
def _open_hardened_duckdb(allowed_paths: Sequence[Path]) -> Iterator[duckdb.DuckDBPyConnection]:
    """Open a locked-down read-only DuckDB connection restricted strictly to ``allowed_paths``."""
    temp_root = os.environ.get("SPICY_REGS_TEMP_DIR") or tempfile.gettempdir()
    with tempfile.TemporaryDirectory(prefix="spicy-entities-duckdb-", dir=temp_root) as spill_dir:
        con = duckdb.connect(":memory:")
        try:
            with bounded_connection(con):
                con.execute("SET preserve_insertion_order=false")
                con.execute("SET autoinstall_known_extensions=false")
                con.execute("SET autoload_known_extensions=false")
                con.execute("SET allow_unsigned_extensions=false")
                if con.execute("SELECT current_setting('allow_persistent_secrets')").fetchone() != (False,):
                    con.execute("SET allow_persistent_secrets=false")
                escaped_spill = spill_dir.replace("'", "''")
                con.execute(f"SET temp_directory='{escaped_spill}'")
                con.execute(f"SET memory_limit='{DEFAULT_DUCKDB_MEMORY_LIMIT}'")
                allowed_list = list(
                    dict.fromkeys(
                        entry for path in allowed_paths for entry in (str(path), _escape_duckdb_glob(str(path)))
                    )
                )
                con.execute("SET allowed_paths=?", [allowed_list])
                con.execute("SET enable_external_access=false")
                con.execute("SET lock_configuration=true")
                yield con
        except duckdb.Error as exc:
            raise SpicyEntitiesIntegrityError(f"DuckDB read over public SpicyEntities Parquet failed: {exc}") from exc
        finally:
            con.close()


def _verify_cached_file(path: Path, *, expected_sha256: str, expected_size: int) -> bool:
    """Verify an existing cached Parquet file safely (no symlinks, owner-only, exact size & SHA-256)."""
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError:
        return False
    except OSError as exc:
        raise SpicyEntitiesIntegrityError(f"Cannot safely inspect cached SpicyEntities file {path}: {exc}") from exc
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_uid != os.geteuid():
            raise SpicyEntitiesIntegrityError(f"Cached SpicyEntities entry is not an owned regular file: {path}")
        if info.st_size != expected_size:
            return False
        digest = hashlib.sha256()
        while chunk := os.read(fd, _READ_CHUNK_BYTES):
            checkpoint()
            digest.update(chunk)
        return digest.hexdigest() == expected_sha256
    finally:
        os.close(fd)


def _escape_duckdb_glob(path_str: str) -> str:
    """Escape DuckDB glob metacharacters so literal local cache paths never expand as globs."""
    return "".join(f"[{ch}]" if ch in "*?[" else ch for ch in path_str)


def _normalize_parquet_paths(paths: Path | Sequence[Path]) -> tuple[Path, ...]:
    if isinstance(paths, Path):
        normalized = (paths,)
    elif isinstance(paths, (str, bytes)):
        raise SpicyEntitiesIntegrityError("Expected Path or sequence of Paths for Parquet scan.")
    else:
        normalized = tuple(Path(p) for p in paths)
    if not normalized:
        raise SpicyEntitiesIntegrityError("Expected at least one Parquet path.")
    return normalized


def _sql_parquet_literal(path: Path) -> str:
    """Return a single-quoted SQL string literal for ``path`` with glob metacharacters escaped."""
    return "'" + _escape_duckdb_glob(str(path)).replace("'", "''") + "'"


def _validate_range_parquet_url(url: str, *, allow_loopback_http: bool | None = None) -> str:
    cleaned = url.strip() if isinstance(url, str) else ""
    if not cleaned or any(
        ord(ch) < 32 or ord(ch) == 127 or ch in ("'", "\\", " ", "*", "?", "[", "]") for ch in cleaned
    ):
        raise SpicyEntitiesIntegrityError("Invalid Parquet Range URL.")
    parsed = urlsplit(cleaned)
    host = (parsed.hostname or "").lower()
    rel_path = parsed.path.lstrip("/")
    if (
        not host
        or parsed.username is not None
        or parsed.password is not None
        or "@" in parsed.netloc
        or parsed.query
        or parsed.fragment
        or "%" in parsed.path
        or not parsed.path.endswith(".parquet")
        or not _REMOTE_PATH_RE.fullmatch(rel_path)
        or any(seg in ("", ".", "..") for seg in rel_path.split("/"))
    ):
        raise SpicyEntitiesIntegrityError("Invalid Parquet Range URL.")
    if parsed.scheme == "https":
        if _origin_of(parsed) not in ALLOWED_HTTPS_ORIGINS:
            raise SpicyEntitiesIntegrityError(f"Range URL origin {_origin_of(parsed)!r} is not allowlisted.")
    elif parsed.scheme == "http" and host in _LOOPBACK_HOSTS and _loopback_http_allowed(allow_loopback_http):
        pass
    else:
        raise SpicyEntitiesIntegrityError("Range URL must use an allowlisted https:// origin.")
    return cleaned


@contextmanager
def _borrow_range_head_client(url: str) -> Iterator[httpx.Client]:
    """Borrow a reusable stateless thread-safe ``httpx.Client`` keyed by ``trust_env``."""
    trust_env = _client_trust_env(url)
    with _cache_lock:
        entry = _range_head_clients.get(trust_env)
        if entry is None:
            entry = _PooledRangeHeadClient(
                client=httpx.Client(
                    headers={"User-Agent": USER_AGENT, "Accept-Encoding": "identity"},
                    cookies=http.cookiejar.CookieJar(policy=_RejectAllCookiePolicy()),
                    follow_redirects=False,
                    trust_env=trust_env,
                    limits=httpx.Limits(
                        max_keepalive_connections=32,
                        max_connections=64,
                        keepalive_expiry=30.0,
                    ),
                )
            )
            _range_head_clients[trust_env] = entry
        entry.active += 1
    try:
        yield entry.client
    finally:
        close_now = False
        with _cache_lock:
            entry.active -= 1
            if entry.retired and entry.active == 0:
                close_now = True
        if close_now:
            try:
                entry.client.close()
            except Exception as exc:
                logger.debug("Error closing retired Range HEAD client (%s)", type(exc).__name__)


def _range_preflight_cache_key(
    url: str,
    *,
    expected_size: int | None,
    lock_sha256: str | None,
) -> tuple[str, str, int] | None:
    """Return a cache key strictly for immutable ``/releases/.../*.parquet`` pins."""
    if not isinstance(lock_sha256, str):
        return None
    cleaned_lock = lock_sha256.strip()
    if not cleaned_lock or cleaned_lock != lock_sha256:
        return None
    if (
        expected_size is None
        or isinstance(expected_size, bool)
        or not isinstance(expected_size, int)
        or expected_size < 0
    ):
        return None
    if not isinstance(url, str) or not url or url != url.strip():
        return None
    if any(ord(ch) < 32 or ord(ch) == 127 or ch in ("?", "#", "%", "\\", " ") for ch in url):
        return None
    parsed = urlsplit(url)
    if (
        parsed.scheme not in ("https", "http")
        or not parsed.hostname
        or parsed.username is not None
        or parsed.password is not None
        or "@" in parsed.netloc
        or parsed.query
        or parsed.fragment
    ):
        return None
    if not parsed.path.startswith("/"):
        return None
    rel_path = parsed.path[1:]
    if not rel_path or not _REMOTE_PATH_RE.fullmatch(rel_path):
        return None
    segments = rel_path.split("/")
    if any(seg in ("", ".", "..") for seg in segments):
        return None
    filename = segments[-1]
    if not filename.endswith(".parquet") or len(filename) <= len(".parquet"):
        return None
    has_release_root = (len(segments) >= 3 and segments[0] == "releases") or (
        len(segments) >= 4 and segments[0] in ("spicyentities", "spicyentities-v2") and segments[1] == "releases"
    )
    if not has_release_root:
        return None
    return (cleaned_lock, url, expected_size)


def _preflight_range_url(
    url: str,
    *,
    expected_size: int | None = None,
    timeout_seconds: float = 10.0,
    lock_sha256: str | None = None,
) -> None:
    """HEAD-preflight a Range Parquet URL with ``follow_redirects=False``.

    Fails closed on redirects (closing initial 302 origin escape in DuckDB 1.5.5 ``httpfs``),
    missing byte-range support, and declared ``Content-Length`` mismatches. Reuses a pooled
    stateless thread-safe ``httpx.Client`` and memoizes verified immutable
    ``/releases/.../*.parquet`` pins keyed by ``(lock_sha256, url, expected_size)`` only when
    ``Content-Length`` was returned and matched.
    """
    checkpoint()
    cache_key = _range_preflight_cache_key(url, expected_size=expected_size, lock_sha256=lock_sha256)
    with _cache_lock:
        cache_gen = _range_preflight_cache_generation
        if cache_key is not None and cache_key in _range_head_preflight_cache:
            _range_head_preflight_cache.move_to_end(cache_key)
            return
    try:
        with _borrow_range_head_client(url) as client:
            resp = client.head(url, timeout=_http_timeout(timeout_seconds))
    except TimeoutError:
        raise
    except (httpx.HTTPError, httpx.InvalidURL, OSError) as exc:
        raise SpicyEntitiesUnavailableError(f"HEAD preflight failed for Range URL {url}: {exc}") from exc
    if 300 <= resp.status_code < 400:
        raise SpicyEntitiesIntegrityError(
            f"Refusing HTTP {resp.status_code} redirect on Parquet Range URL: {url}"
        )
    if resp.status_code != 200:
        raise SpicyEntitiesUnavailableError(
            f"HTTP {resp.status_code} on HEAD preflight for Parquet Range URL: {url}"
        )
    accept_ranges = resp.headers.get("accept-ranges", "").strip().lower()
    if accept_ranges != "bytes":
        raise SpicyEntitiesUnavailableError(
            f"Parquet Range URL does not advertise Accept-Ranges: bytes: {url}"
        )
    raw_len = resp.headers.get("content-length")
    if expected_size is not None and raw_len is not None:
        try:
            actual_len = int(raw_len.strip())
        except ValueError as exc:
            raise SpicyEntitiesIntegrityError(
                f"Malformed Content-Length {raw_len!r} for Parquet Range URL: {url}"
            ) from exc
        if actual_len != expected_size:
            raise SpicyEntitiesIntegrityError(
                f"Content-Length mismatch for Parquet Range URL {url}: expected {expected_size}, got {actual_len}."
            )
    if cache_key is not None and raw_len is not None:
        with _cache_lock:
            if _range_preflight_cache_generation == cache_gen:
                _range_head_preflight_cache[cache_key] = None
                _range_head_preflight_cache.move_to_end(cache_key)
                while len(_range_head_preflight_cache) > MAX_RANGE_PREFLIGHT_CACHE_ENTRIES:
                    _range_head_preflight_cache.popitem(last=False)


def _preflight_range_urls_parallel(
    urls: Sequence[str],
    *,
    expected_sizes: Mapping[str, int] | None,
    lock_sha256: str | None,
    timeout_seconds: float,
) -> None:
    """HEAD-preflight uncached Range Parquet URLs concurrently with contextvars propagation."""
    uncached: list[str] = []
    for url in urls:
        checkpoint()
        expected_size = expected_sizes.get(url) if expected_sizes is not None else None
        cache_key = _range_preflight_cache_key(url, expected_size=expected_size, lock_sha256=lock_sha256)
        if cache_key is not None:
            with _cache_lock:
                if cache_key in _range_head_preflight_cache:
                    _range_head_preflight_cache.move_to_end(cache_key)
                    continue
        uncached.append(url)
    if not uncached:
        return
    if len(uncached) == 1:
        only = uncached[0]
        _preflight_range_url(
            only,
            expected_size=expected_sizes.get(only) if expected_sizes is not None else None,
            timeout_seconds=timeout_seconds,
            lock_sha256=lock_sha256,
        )
        return
    max_workers = min(MAX_RANGE_PREFLIGHT_WORKERS, len(uncached))
    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        futures: list[Future[None]] = []
        for url in uncached:
            ctx = contextvars.copy_context()
            exp = expected_sizes.get(url) if expected_sizes is not None else None

            def _run(
                target_url: str = url,
                target_size: int | None = exp,
                target_ctx: contextvars.Context = ctx,
            ) -> None:
                target_ctx.run(
                    _preflight_range_url,
                    target_url,
                    expected_size=target_size,
                    timeout_seconds=timeout_seconds,
                    lock_sha256=lock_sha256,
                )

            futures.append(pool.submit(_run))
        errors: list[BaseException] = []
        for fut in as_completed(futures):
            try:
                fut.result()
            except BaseException as exc:
                if not errors:
                    for pending in futures:
                        pending.cancel()
                errors.append(exc)
        if errors:
            for err in errors:
                if isinstance(err, SpicyEntitiesIntegrityError):
                    raise err
            for err in errors:
                if isinstance(err, TimeoutError):
                    raise err
            raise errors[0]


def _is_safe_existing_private_dir(path: Path) -> bool:
    """Return True only when ``path`` exists, is not a symlink, is a directory, and is owned by euid."""
    try:
        info = os.lstat(path)
    except OSError:
        return False
    if not stat.S_ISDIR(info.st_mode):
        return False
    if info.st_uid != os.geteuid():
        return False
    return True


def http_range_enabled(
    publication: SpicyEntitiesPublication,
    *,
    enable_http_range: bool | None = None,
    allow_loopback_http: bool | None = None,
) -> bool:
    """Return True when DuckDB HTTP Range point lookups should be attempted for ``publication``."""
    if enable_http_range is False:
        return False
    if os.environ.get("SPICYENTITIES_DISABLE_HTTP_RANGE", "").strip() == "1":
        return False
    parsed = urlsplit(publication.base_url)
    host = (parsed.hostname or "").lower()
    is_allowed_https = parsed.scheme == "https" and _origin_of(parsed) in ALLOWED_HTTPS_ORIGINS
    if enable_http_range is True:
        return is_allowed_https or (
            parsed.scheme == "http" and host in _LOOPBACK_HOSTS and _loopback_http_allowed(allow_loopback_http)
        )
    return is_allowed_https


def _sql_parquet_urls(urls: Sequence[str]) -> str:
    if not urls:
        raise SpicyEntitiesIntegrityError("Expected at least one Parquet URL.")
    escaped_items = ["'" + _escape_duckdb_glob(u).replace("'", "''") + "'" for u in urls]
    return f"read_parquet([{', '.join(escaped_items)}], hive_partitioning=false)"


@contextmanager
def _open_range_duckdb(
    allowed_urls: Sequence[str],
    *,
    expected_sizes: Mapping[str, int] | None = None,
    lock_sha256: str | None = None,
    allow_loopback_http: bool | None = None,
    memory_limit: str = DEFAULT_DUCKDB_MEMORY_LIMIT,
    threads: int = 1,
) -> Iterator[duckdb.DuckDBPyConnection]:
    """Open a locked-down DuckDB connection restricted strictly to allowlisted Parquet URLs.

    Trust boundary: HTTP Range skips full-file SHA-256 verification and relies on TLS + origin
    allowlisting (plus ``HEAD`` preflight with ``follow_redirects=False``, ``Accept-Ranges: bytes``,
    and ``Content-Length`` verification). DuckDB 1.5.5 ``httpfs`` exposes no redirect-disable knob
    for subsequent GETs; callers requiring strict per-byte SHA-256 verification on every read
    should set ``SPICYENTITIES_DISABLE_HTTP_RANGE=1`` (or ``enable_http_range=False``).
    """
    validated_urls = list(
        dict.fromkeys(_validate_range_parquet_url(u, allow_loopback_http=allow_loopback_http) for u in allowed_urls)
    )
    if not validated_urls:
        raise SpicyEntitiesIntegrityError("Expected at least one allowlisted Parquet URL.")
    if isinstance(threads, bool) or not isinstance(threads, int) or threads < 1:
        raise ValueError(f"Invalid threads {threads!r}; expected positive integer.")
    http_timeout_f = max(1.0, remaining_timeout(30.0))
    _preflight_range_urls_parallel(
        validated_urls,
        expected_sizes=expected_sizes,
        lock_sha256=lock_sha256,
        timeout_seconds=min(10.0, http_timeout_f),
    )
    allowed_list = list(
        dict.fromkeys(entry for url in validated_urls for entry in (url, _escape_duckdb_glob(url)))
    )
    temp_root = os.environ.get("SPICY_REGS_TEMP_DIR") or tempfile.gettempdir()
    with tempfile.TemporaryDirectory(prefix="spicy-entities-range-", dir=temp_root) as spill_dir:
        con = duckdb.connect(":memory:", config={"custom_user_agent": USER_AGENT})
        try:
            with bounded_connection(con):
                con.execute("SET preserve_insertion_order=false")
                con.execute("SET enable_progress_bar=false")
                con.execute("SET enable_http_logging=false")
                con.execute("SET autoinstall_known_extensions=false")
                con.execute("SET autoload_known_extensions=false")
                con.execute("SET allow_unsigned_extensions=false")
                con.execute("LOAD httpfs")
                con.execute(f"SET threads={threads}")
                con.execute(f"SET http_timeout={max(1, int(math.ceil(http_timeout_f)))}")
                con.execute("SET http_retries=4")
                con.execute("SET http_retry_wait_ms=1000")
                con.execute("SET http_retry_backoff=2")
                if con.execute("SELECT current_setting('allow_persistent_secrets')").fetchone() != (False,):
                    con.execute("SET allow_persistent_secrets=false")
                escaped_spill = spill_dir.replace("'", "''")
                con.execute(f"SET temp_directory='{escaped_spill}'")
                con.execute(f"SET memory_limit='{memory_limit}'")
                con.execute("SET allowed_paths=?", [allowed_list])
                con.execute("SET enable_external_access=false")
                con.execute("SET lock_configuration=true")
                yield con
        except duckdb.Error as exc:
            raise SpicyEntitiesUnavailableError(f"DuckDB HTTP Range read failed: {exc}") from exc
        finally:
            con.close()


def _cached_table_parts_if_present(
    publication: SpicyEntitiesPublication,
    table_name: str,
    *,
    partition_filter: Mapping[str, str | Iterable[str]] | None = None,
    cache_dir: Path | str | None = None,
) -> tuple[Path, ...] | None:
    """Return verified local paths only if every matching part is already cached on disk (no downloads)."""
    if publication.privacy_audit.get("passed") is not True:
        raise SpicyEntitiesAudienceError("Refusing SpicyEntities publication whose privacyAudit did not pass.")
    pin = publication.tables.get(table_name)
    if pin is None:
        return ()
    if pin.audience != REQUIRED_AUDIENCE:
        raise SpicyEntitiesAudienceError(
            f"Refusing non-publishable SpicyEntities table {table_name!r} (audience={pin.audience!r})."
        )
    selected_parts = select_table_parts(publication, table_name, partition_filter=partition_filter)
    if not selected_parts:
        return ()
    root = resolve_cache_dir(cache_dir)
    lock_dir = root / publication.lock_sha256
    if not _is_safe_existing_private_dir(lock_dir):
        return None
    single_legacy = len(pin.parts) == 1 and not pin.partition_keys and pin.parts[0].part_id == "single"
    out: list[Path] = []
    for part in selected_parts:
        if single_legacy:
            dest = lock_dir / f"{table_name}-{part.sha256[:16]}.parquet"
        else:
            part_key = hashlib.sha256(part.part_id.encode("utf-8")).hexdigest()[:12]
            dest = lock_dir / f"{table_name}-{part_key}-{part.sha256[:16]}.parquet"
        if not dest.is_file():
            return None
        if not _verify_cached_file(dest, expected_sha256=part.sha256, expected_size=part.size):
            return None
        cache_key = (str(dest), part.sha256)
        with _cache_lock:
            already_verified = cache_key in _verified_parquet_audience
        if not already_verified:
            _verify_single_parquet_publishable_audience(dest, table_name)
            with _cache_lock:
                if len(_verified_parquet_audience) >= 256:
                    _verified_parquet_audience.clear()
                _verified_parquet_audience.add(cache_key)
        out.append(dest)
    return tuple(out)


def _cached_graph_artifacts_if_present(
    publication: SpicyEntitiesPublication,
    *,
    cache_dir: Path | str | None = None,
) -> tuple[Path, Path] | None:
    """Return verified local ``(graph_nodes, graph_topology)`` paths if both are already cached."""
    if publication.privacy_audit.get("passed") is not True:
        raise SpicyEntitiesAudienceError("Refusing SpicyEntities publication whose privacyAudit did not pass.")
    ga = publication.graph_artifacts
    if ga is None:
        return None
    root = resolve_cache_dir(cache_dir)
    lock_dir = root / publication.lock_sha256
    if not _is_safe_existing_private_dir(lock_dir):
        return None
    nodes_dest = lock_dir / f"graph_nodes-{ga.nodes.sha256[:16]}.parquet"
    topo_dest = lock_dir / f"graph_topology-{ga.topology.sha256[:16]}.parquet"
    if not (nodes_dest.is_file() and topo_dest.is_file()):
        return None
    if not (
        _verify_cached_file(nodes_dest, expected_sha256=ga.nodes.sha256, expected_size=ga.nodes.size)
        and _verify_cached_file(topo_dest, expected_sha256=ga.topology.sha256, expected_size=ga.topology.size)
    ):
        return None
    for dest, pin, table_name in (
        (nodes_dest, ga.nodes, "graph_nodes"),
        (topo_dest, ga.topology, "graph_topology"),
    ):
        cache_key = (str(dest), pin.sha256)
        with _cache_lock:
            already_verified = cache_key in _verified_parquet_audience
        if not already_verified:
            _verify_single_parquet_publishable_audience(dest, table_name)
            with _cache_lock:
                if len(_verified_parquet_audience) >= 256:
                    _verified_parquet_audience.clear()
                _verified_parquet_audience.add(cache_key)
    return nodes_dest, topo_dest


def _cached_derived_uc_if_present(
    publication: SpicyEntitiesPublication,
    *,
    cache_dir: Path | str | None = None,
) -> Path | None:
    """Return verified local ``derived_ultimate_controllers`` path if already cached."""
    if publication.privacy_audit.get("passed") is not True:
        raise SpicyEntitiesAudienceError("Refusing SpicyEntities publication whose privacyAudit did not pass.")
    pin = publication.derived_tables.get("ultimate_controllers")
    if pin is None:
        return None
    if pin.audience != REQUIRED_AUDIENCE:
        raise SpicyEntitiesAudienceError(
            f"Refusing non-publishable derived table 'ultimate_controllers' (audience={pin.audience!r})."
        )
    if pin.assertion_basis != "derived":
        raise SpicyEntitiesIntegrityError(
            f"Refusing derived table 'ultimate_controllers' with assertion_basis={pin.assertion_basis!r}."
        )
    root = resolve_cache_dir(cache_dir)
    lock_dir = root / publication.lock_sha256
    if not _is_safe_existing_private_dir(lock_dir):
        return None
    dest = lock_dir / f"{pin.table_name}-{pin.sha256[:16]}.parquet"
    if not dest.is_file():
        return None
    if not _verify_cached_file(dest, expected_sha256=pin.sha256, expected_size=pin.size):
        return None
    cache_key = (str(dest), pin.sha256)
    with _cache_lock:
        already_verified = cache_key in _verified_parquet_audience
    if not already_verified:
        _verify_single_parquet_publishable_audience(dest, pin.table_name)
        with _cache_lock:
            if len(_verified_parquet_audience) >= 256:
                _verified_parquet_audience.clear()
            _verified_parquet_audience.add(cache_key)
    return dest


def _sql_parquet(paths: Path | Sequence[Path]) -> str:
    normalized = _normalize_parquet_paths(paths)
    escaped_items = [_sql_parquet_literal(path) for path in normalized]
    return f"read_parquet([{', '.join(escaped_items)}], hive_partitioning=false)"


def _verify_graph_topology_parquet(
    con: duckdb.DuckDBPyConnection,
    path: Path,
    scan: str,
    column_types: Mapping[str, str],
) -> None:
    required_cols = {"edge_idx", "src_idx", "dst_idx", "rel_type_id", "flags", "episode_count"}
    missing = sorted(required_cols - set(column_types))
    if missing:
        raise SpicyEntitiesIntegrityError(
            f"Refusing SpicyEntities 'graph_topology': missing required column(s): {', '.join(missing)}."
        )
    row = con.execute(
        f"""
        SELECT
            COUNT(*),
            COALESCE(SUM(CASE WHEN flags IS NULL OR edge_idx IS NULL OR src_idx IS NULL
                               OR dst_idx IS NULL OR rel_type_id IS NULL
                               OR episode_count IS NULL OR episode_count < 1 THEN 1 ELSE 0 END), 0),
            COALESCE(SUM(CASE WHEN (CAST(flags AS UINTEGER) & 128) <> 0 THEN 1 ELSE 0 END), 0),
            COALESCE(SUM(CASE WHEN ((CAST(flags AS UINTEGER) & 16) <> 0)
                                <> ((CAST(flags AS UINTEGER) & 12) <> 0) THEN 1 ELSE 0 END), 0),
            COALESCE(SUM(CASE WHEN ((CAST(flags AS UINTEGER) & 32) <> 0)
                                <> (((CAST(flags AS UINTEGER) & 1) <> 0)
                                    AND ((CAST(flags AS UINTEGER) & 16) = 0)) THEN 1 ELSE 0 END), 0),
            COALESCE(SUM(CASE WHEN ((CAST(flags AS UINTEGER) & 64) <> 0)
                                <> (((CAST(flags AS UINTEGER) & 32) <> 0)
                                    AND ((CAST(flags AS UINTEGER) & 2) = 0)) THEN 1 ELSE 0 END), 0),
            MIN(rel_type_id),
            MAX(rel_type_id)
        FROM {scan}
        """
    ).fetchone()
    if row is None:
        raise SpicyEntitiesIntegrityError("Failed to inspect graph_topology bitmask invariants.")
    total_rows, null_bad, bit7_bad, conflict_bad, link_bad, strict_bad = (int(x) for x in row[:6])
    min_rtid, max_rtid = row[6], row[7]
    if null_bad > 0:
        raise SpicyEntitiesIntegrityError(f"Refusing graph_topology: found {null_bad} row(s) with NULL key/flag.")
    if bit7_bad > 0:
        raise SpicyEntitiesIntegrityError(
            f"Refusing graph_topology: found {bit7_bad} row(s) with reserved bit7 set in flags."
        )
    if conflict_bad > 0 or link_bad > 0 or strict_bad > 0:
        raise SpicyEntitiesIntegrityError(
            "Refusing graph_topology: bitmask invariant violated "
            f"(conflict={conflict_bad}, link={link_bad}, strict={strict_bad})."
        )
    if total_rows > 0:
        lit = _sql_parquet_literal(path)
        kv_rows = con.execute(
            f"SELECT decode(value) FROM parquet_kv_metadata({lit}) "
            "WHERE decode(key) = 'spicyentities.rel_type_vocab' LIMIT 1"
        ).fetchall()
        if not kv_rows:
            raise SpicyEntitiesIntegrityError(
                "Refusing graph_topology: non-empty topology is missing required "
                "'spicyentities.rel_type_vocab' Parquet metadata."
            )
        try:
            vocab = json.loads(kv_rows[0][0])
        except (TypeError, json.JSONDecodeError) as exc:
            raise SpicyEntitiesIntegrityError(
                f"Refusing graph_topology: malformed 'spicyentities.rel_type_vocab' metadata: {exc}"
            ) from exc
        if not isinstance(vocab, list) or not vocab or not all(isinstance(v, str) and v.strip() for v in vocab):
            raise SpicyEntitiesIntegrityError(
                "Refusing graph_topology: 'spicyentities.rel_type_vocab' must be a non-empty list of strings."
            )
        forbidden_vocab = [v for v in vocab if is_forbidden_relationship_type(v)]
        if forbidden_vocab:
            raise SpicyEntitiesAudienceError(
                f"Refusing graph_topology: statutorily forbidden predicate(s) in "
                f"'spicyentities.rel_type_vocab': {', '.join(forbidden_vocab)}."
            )
        if min_rtid is None or max_rtid is None or int(min_rtid) < 0 or int(max_rtid) >= len(vocab):
            raise SpicyEntitiesIntegrityError(
                f"Refusing graph_topology: rel_type_id range [{min_rtid}, {max_rtid}] exceeds "
                f"rel_type_vocab size {len(vocab)}."
            )


def _verify_graph_nodes_parquet(con: duckdb.DuckDBPyConnection, scan: str, column_types: Mapping[str, str]) -> None:
    required_cols = {"node_idx", "entity_id", "entity_kind", "link_degree", "strict_degree", "canonical_name"}
    missing = sorted(required_cols - set(column_types))
    if missing:
        raise SpicyEntitiesIntegrityError(
            f"Refusing SpicyEntities 'graph_nodes': missing required column(s): {', '.join(missing)}."
        )
    row = con.execute(
        f"""
        SELECT
            COALESCE(SUM(CASE WHEN node_idx IS NULL OR entity_id IS NULL OR link_degree IS NULL
                               OR strict_degree IS NULL OR link_degree < 0 OR strict_degree < 0
                         THEN 1 ELSE 0 END), 0),
            COALESCE(SUM(CASE WHEN NOT regexp_full_match(CAST(entity_id AS VARCHAR), ?) THEN 1 ELSE 0 END), 0)
        FROM {scan}
        """,
        [_ENTITY_ID_SQL_PATTERN],
    ).fetchone()
    if row is None:
        raise SpicyEntitiesIntegrityError("Failed to inspect graph_nodes invariants.")
    bad_fields, bad_ids = int(row[0]), int(row[1])
    if bad_fields > 0:
        raise SpicyEntitiesIntegrityError(f"Refusing graph_nodes: found {bad_fields} row(s) with invalid degrees/keys.")
    if bad_ids > 0:
        raise SpicyEntitiesIntegrityError(f"Refusing graph_nodes: found {bad_ids} row(s) with invalid entity_id.")


def _verify_derived_ultimate_controllers_parquet(
    con: duckdb.DuckDBPyConnection,
    scan: str,
    column_types: Mapping[str, str],
) -> None:
    required_cols = {
        "subject_entity_id",
        "ultimate_controller_entity_id",
        "assertion_basis",
        "method_version",
        "alpha_threshold",
        "integrated_ownership_share",
        "control_status",
        "hop_count",
        "crossed_cycle_scc",
        "weights_normalized",
        "conduit_entity_ids",
        "supporting_relationship_keys",
        "as_of",
        "audience",
    }
    missing = sorted(required_cols - set(column_types))
    if missing:
        raise SpicyEntitiesIntegrityError(
            f"Refusing derived_ultimate_controllers: missing required column(s): {', '.join(missing)}."
        )
    if column_types["audience"] != "VARCHAR":
        raise SpicyEntitiesAudienceError(
            f"Refusing derived_ultimate_controllers: expected VARCHAR 'audience', got {column_types['audience']!r}."
        )
    if column_types["assertion_basis"] != "VARCHAR":
        raise SpicyEntitiesIntegrityError("Refusing derived_ultimate_controllers: expected VARCHAR 'assertion_basis'.")
    valid_statuses = sorted(DERIVED_ULTIMATE_CONTROLLERS_STATUSES)
    status_ph = ", ".join("?" for _ in valid_statuses)
    row = con.execute(
        f"""
        SELECT
            COALESCE(SUM(CASE WHEN audience IS DISTINCT FROM 'publishable' THEN 1 ELSE 0 END), 0),
            COALESCE(SUM(CASE WHEN assertion_basis IS DISTINCT FROM 'derived' THEN 1 ELSE 0 END), 0),
            COALESCE(SUM(CASE WHEN method_version IS NULL OR TRIM(CAST(method_version AS VARCHAR)) = ''
                         THEN 1 ELSE 0 END), 0),
            COALESCE(SUM(CASE WHEN control_status IS NULL OR control_status NOT IN ({status_ph})
                         THEN 1 ELSE 0 END), 0),
            COALESCE(SUM(CASE WHEN subject_entity_id IS NULL
                               OR NOT regexp_full_match(CAST(subject_entity_id AS VARCHAR), ?)
                         THEN 1 ELSE 0 END), 0),
            COALESCE(SUM(CASE WHEN ultimate_controller_entity_id IS NOT NULL
                               AND NOT regexp_full_match(CAST(ultimate_controller_entity_id AS VARCHAR), ?)
                         THEN 1 ELSE 0 END), 0),
            COALESCE(SUM(CASE WHEN ultimate_controller_entity_id IS NOT NULL
                               AND ultimate_controller_entity_id = subject_entity_id THEN 1 ELSE 0 END), 0),
            COALESCE(SUM(CASE WHEN conduit_entity_ids IS NULL OR supporting_relationship_keys IS NULL
                         THEN 1 ELSE 0 END), 0),
            COALESCE(SUM(CASE WHEN conduit_entity_ids IS NOT NULL
                               AND len(list_filter(
                                   conduit_entity_ids,
                                   x -> x IS NULL OR NOT regexp_full_match(CAST(x AS VARCHAR), ?)
                               )) > 0
                         THEN 1 ELSE 0 END), 0),
            COALESCE(SUM(CASE WHEN supporting_relationship_keys IS NOT NULL
                               AND len(list_filter(
                                   supporting_relationship_keys,
                                   x -> x IS NULL OR TRIM(CAST(x AS VARCHAR)) = ''
                               )) > 0
                         THEN 1 ELSE 0 END), 0),
            COALESCE(SUM(CASE WHEN conduit_entity_ids IS NOT NULL AND subject_entity_id IS NOT NULL
                               AND COALESCE(list_contains(conduit_entity_ids, subject_entity_id), FALSE)
                         THEN 1 ELSE 0 END), 0),
            COALESCE(SUM(CASE WHEN ultimate_controller_entity_id IS NOT NULL
                               AND len(supporting_relationship_keys) = 0 THEN 1 ELSE 0 END), 0)
        FROM {scan}
        """,
        [*valid_statuses, _ENTITY_ID_SQL_PATTERN, _ENTITY_ID_SQL_PATTERN, _ENTITY_ID_SQL_PATTERN],
    ).fetchone()
    if row is None:
        raise SpicyEntitiesIntegrityError("Failed to inspect derived_ultimate_controllers invariants.")
    (
        non_pub,
        non_derived,
        bad_method,
        bad_status,
        bad_subject,
        bad_uc_id,
        self_ctrl,
        null_lists,
        bad_conduit_el,
        bad_supp_el,
        self_conduit,
        empty_supp,
    ) = (int(x) for x in row)
    if non_pub > 0:
        raise SpicyEntitiesAudienceError(
            f"Refusing derived_ultimate_controllers: found {non_pub} row(s) with audience != 'publishable'."
        )
    if non_derived > 0:
        raise SpicyEntitiesIntegrityError(
            f"Refusing derived_ultimate_controllers: found {non_derived} row(s) with assertion_basis != 'derived'."
        )
    if (
        bad_method > 0
        or bad_status > 0
        or bad_subject > 0
        or bad_uc_id > 0
        or self_ctrl > 0
        or null_lists > 0
        or bad_conduit_el > 0
        or bad_supp_el > 0
        or self_conduit > 0
        or empty_supp > 0
    ):
        raise SpicyEntitiesIntegrityError(
            "Refusing derived_ultimate_controllers: invariant violated "
            f"(method={bad_method}, status={bad_status}, subject={bad_subject}, controller_id={bad_uc_id}, "
            f"self={self_ctrl}, null_lists={null_lists}, bad_conduit_elements={bad_conduit_el}, "
            f"bad_supporting_elements={bad_supp_el}, self_conduit={self_conduit}, "
            f"empty_supporting_keys={empty_supp})."
        )


def _verify_single_parquet_publishable_audience(path: Path, table_name: str) -> None:
    """Fail-closed check that ``path`` has valid schema and strictly ``audience='publishable'`` rows."""
    scan = _sql_parquet(path)
    with _open_hardened_duckdb((path,)) as con:
        described = con.execute(f"DESCRIBE SELECT * FROM {scan}").fetchall()
        column_types = {row[0]: str(row[1]).upper() for row in described}
        if table_name == "graph_topology":
            _verify_graph_topology_parquet(con, path, scan, column_types)
            return
        if table_name == "graph_nodes":
            _verify_graph_nodes_parquet(con, scan, column_types)
            return
        if table_name == "derived_ultimate_controllers":
            _verify_derived_ultimate_controllers_parquet(con, scan, column_types)
            return
        if table_name in AUDIENCE_COLUMN_TABLES:
            if "audience" not in column_types:
                raise SpicyEntitiesAudienceError(
                    f"Refusing SpicyEntities table {table_name!r}: missing required 'audience' column."
                )
            if column_types["audience"] != "VARCHAR":
                raise SpicyEntitiesAudienceError(
                    f"Refusing SpicyEntities table {table_name!r}: expected VARCHAR 'audience' column, "
                    f"got {column_types['audience']!r}."
                )
            row = con.execute(f"SELECT COUNT(*) FROM {scan} WHERE audience IS DISTINCT FROM 'publishable'").fetchone()
            non_pub = int(row[0]) if row is not None else 0
            if non_pub > 0:
                raise SpicyEntitiesAudienceError(
                    f"Refusing SpicyEntities table {table_name!r}: found {non_pub} row(s) with audience != 'publishable'."
                )
            if table_name in ("projected_relationships", "relationship_episodes"):
                if "relationship_type" not in column_types or column_types["relationship_type"] != "VARCHAR":
                    raise SpicyEntitiesIntegrityError(
                        f"Refusing SpicyEntities table {table_name!r}: missing required VARCHAR 'relationship_type' column."
                    )
                rt_rows = con.execute(
                    f"SELECT DISTINCT CAST(relationship_type AS VARCHAR) FROM {scan} WHERE relationship_type IS NOT NULL"
                ).fetchall()
                forbidden_rts = sorted(str(r[0]) for r in rt_rows if is_forbidden_relationship_type(str(r[0])))
                if forbidden_rts:
                    raise SpicyEntitiesAudienceError(
                        f"Refusing SpicyEntities table {table_name!r}: statutorily forbidden relationship_type(s): "
                        f"{', '.join(forbidden_rts)}."
                    )
            if table_name == "entity_judgements":
                if "judgement" not in column_types or column_types["judgement"] != "VARCHAR":
                    raise SpicyEntitiesAudienceError(
                        "Refusing SpicyEntities table 'entity_judgements': missing required VARCHAR 'judgement' column."
                    )
                jrow = con.execute(
                    f"""
                    SELECT COUNT(*) FROM {scan}
                    WHERE judgement IS NULL OR LOWER(TRIM(CAST(judgement AS VARCHAR))) <> 'positive'
                    """
                ).fetchone()
                if jrow is not None and int(jrow[0]) > 0:
                    raise SpicyEntitiesAudienceError(
                        f"Refusing SpicyEntities table 'entity_judgements': found {int(jrow[0])} non-positive, null, or empty judgement(s)."
                    )
                if "retracted_at" in column_types:
                    rrow = con.execute(
                        f"""
                        SELECT COUNT(*) FROM {scan}
                        WHERE retracted_at IS NOT NULL AND TRIM(CAST(retracted_at AS VARCHAR)) <> ''
                        """
                    ).fetchone()
                    if rrow is not None and int(rrow[0]) > 0:
                        raise SpicyEntitiesAudienceError(
                            f"Refusing SpicyEntities table 'entity_judgements': found {int(rrow[0])} retracted judgement(s)."
                        )
                for side_col in ("left_source_system", "right_source_system"):
                    if side_col not in column_types or column_types[side_col] != "VARCHAR":
                        raise SpicyEntitiesAudienceError(
                            f"Refusing SpicyEntities table 'entity_judgements': missing required VARCHAR {side_col!r} column."
                        )
                    mrow = con.execute(
                        f"""
                        SELECT COUNT(*) FROM {scan}
                        WHERE LOWER(COALESCE(CAST({side_col} AS VARCHAR), '')) IN ('org_mention', 'person_mention')
                        """
                    ).fetchone()
                    if mrow is not None and int(mrow[0]) > 0:
                        raise SpicyEntitiesAudienceError(
                            f"Refusing SpicyEntities table 'entity_judgements': found {int(mrow[0])} mention-system judgement(s) in {side_col}."
                        )
        elif table_name in _OPTIONAL_AUDIENCE_TABLE_REQUIRED_COLS:
            required_cols = _OPTIONAL_AUDIENCE_TABLE_REQUIRED_COLS[table_name]
            missing = sorted(required_cols - set(column_types))
            if missing:
                raise SpicyEntitiesIntegrityError(
                    f"Refusing SpicyEntities table {table_name!r}: missing required column(s): {', '.join(missing)}."
                )
            if "audience" in column_types:
                if column_types["audience"] != "VARCHAR":
                    raise SpicyEntitiesAudienceError(
                        f"Refusing SpicyEntities table {table_name!r}: expected VARCHAR 'audience' column, "
                        f"got {column_types['audience']!r}."
                    )
                row = con.execute(
                    f"SELECT COUNT(*) FROM {scan} WHERE audience IS DISTINCT FROM 'publishable'"
                ).fetchone()
                non_pub = int(row[0]) if row is not None else 0
                if non_pub > 0:
                    raise SpicyEntitiesAudienceError(
                        f"Refusing SpicyEntities table {table_name!r}: found {non_pub} row(s) with audience != 'publishable'."
                    )
            if table_name == "search_entities":
                bad_row = con.execute(
                    f"""
                    SELECT COUNT(*) FROM {scan}
                    WHERE entity_id IS NULL
                       OR NOT regexp_full_match(CAST(entity_id AS VARCHAR), ?)
                    """,
                    [_ENTITY_ID_SQL_PATTERN],
                ).fetchone()
                if bad_row is not None and int(bad_row[0]) > 0:
                    raise SpicyEntitiesIntegrityError(
                        f"Refusing SpicyEntities 'search_entities': found {int(bad_row[0])} row(s) with invalid entity_id."
                    )


def _download_verified_parquet(
    pin: SpicyEntitiesTablePin | SpicyEntitiesTablePartPin,
    dest: Path,
    *,
    table_name: str | None = None,
    timeout: float = DEFAULT_PARQUET_TIMEOUT_SECONDS,
) -> Path:
    resolved_table_name = pin.table_name if isinstance(pin, SpicyEntitiesTablePin) else table_name
    if not resolved_table_name:
        raise SpicyEntitiesIntegrityError("table_name is required when downloading a Parquet part.")
    _ensure_private_dir(dest.parent)
    cache_key = (str(dest), pin.sha256)
    if _verify_cached_file(dest, expected_sha256=pin.sha256, expected_size=pin.size):
        with _cache_lock:
            already_verified = cache_key in _verified_parquet_audience
        if not already_verified:
            try:
                _verify_single_parquet_publishable_audience(dest, resolved_table_name)
            except (SpicyEntitiesAudienceError, SpicyEntitiesIntegrityError):
                try:
                    dest.unlink(missing_ok=True)
                except OSError:
                    pass
                raise
            with _cache_lock:
                if len(_verified_parquet_audience) >= 256:
                    _verified_parquet_audience.clear()
                _verified_parquet_audience.add(cache_key)
        return dest

    headers = {"User-Agent": USER_AGENT, "Accept-Encoding": "identity"}
    tmp_path: Path | None = None
    digest = hashlib.sha256()
    written = 0
    try:
        with tempfile.NamedTemporaryFile(dir=dest.parent, prefix=".incoming-", suffix=".parquet", delete=False) as tmp:
            tmp_path = Path(tmp.name)
            with (
                httpx.Client(
                    headers=headers,
                    timeout=_http_timeout(timeout),
                    follow_redirects=False,
                    trust_env=_client_trust_env(pin.url),
                ) as client,
                client.stream("GET", pin.url) as response,
            ):
                if response.status_code != 200:
                    raise SpicyEntitiesUnavailableError(
                        f"HTTP {response.status_code} downloading SpicyEntities Parquet: {pin.url}"
                    )
                for chunk in response.iter_raw():
                    checkpoint()
                    if not chunk:
                        continue
                    written += len(chunk)
                    if written > MAX_PARQUET_BYTES:
                        raise SpicyEntitiesIntegrityError(
                            f"SpicyEntities Parquet exceeds {MAX_PARQUET_BYTES}-byte limit: {pin.url}"
                        )
                    digest.update(chunk)
                    tmp.write(chunk)
            tmp.flush()
            os.fchmod(tmp.fileno(), 0o400)
        if written != pin.size:
            raise SpicyEntitiesIntegrityError(
                f"Parquet size mismatch for {pin.path}: expected {pin.size}, got {written}."
            )
        actual_sha256 = digest.hexdigest()
        if actual_sha256 != pin.sha256:
            raise SpicyEntitiesIntegrityError(
                f"Parquet SHA-256 mismatch for {pin.path}: expected {pin.sha256}, got {actual_sha256}."
            )
        # Validate schema and publishable audience BEFORE promoting to dest.
        _verify_single_parquet_publishable_audience(tmp_path, resolved_table_name)
        os.replace(tmp_path, dest)
        tmp_path = None
        with _cache_lock:
            if len(_verified_parquet_audience) >= 256:
                _verified_parquet_audience.clear()
            _verified_parquet_audience.add(cache_key)
    except (SpicyEntitiesRemoteError, TimeoutError):
        raise
    except (httpx.HTTPError, httpx.InvalidURL, OSError) as exc:
        raise SpicyEntitiesUnavailableError(f"Could not download SpicyEntities Parquet {pin.url}: {exc}") from exc
    finally:
        if tmp_path is not None:
            try:
                tmp_path.unlink(missing_ok=True)
            except OSError:
                pass
    return dest


def ensure_spicyentities_table_parts_cached(
    publication: SpicyEntitiesPublication,
    table_name: str,
    *,
    partition_filter: Mapping[str, str | Iterable[str]] | None = None,
    cache_dir: Path | str | None = None,
) -> tuple[Path, ...]:
    """Download (if needed), SHA-256-verify, and pre-commit audience-verify matching parts of a table.

    When ``partition_filter`` specifies keys declared in ``pin.partition_keys`` (for example
    ``{"relationship_type": "testified_representing"}`` or a set of types on a ``publication.v2``
    release), only matching parts are fetched and verified. Keys not present in ``pin.partition_keys``
    (such as on unpartitioned ``v1`` tables) do not prune parts.
    """
    if publication.privacy_audit.get("passed") is not True:
        raise SpicyEntitiesAudienceError("Refusing SpicyEntities publication whose privacyAudit did not pass.")
    pin = publication.tables.get(table_name)
    if pin is None:
        raise SpicyEntitiesIntegrityError(f"Unknown SpicyEntities table: {table_name!r}")
    if pin.audience != REQUIRED_AUDIENCE:
        raise SpicyEntitiesAudienceError(
            f"Refusing non-publishable SpicyEntities table {table_name!r} (audience={pin.audience!r})."
        )

    active_filters: list[tuple[str, frozenset[str]]] = []
    if partition_filter is not None:
        pkey_set = set(pin.partition_keys)
        for key, raw_value in partition_filter.items():
            if not isinstance(key, str):
                raise ValueError("partition_filter keys must be strings.")
            if isinstance(raw_value, str):
                allowed_vals = frozenset({raw_value})
            elif isinstance(raw_value, Iterable) and not isinstance(raw_value, (bytes, bytearray)):
                vals = list(raw_value)
                if not all(isinstance(item, str) for item in vals):
                    raise ValueError("partition_filter collections must contain only strings.")
                allowed_vals = frozenset(vals)
            else:
                raise ValueError("partition_filter must map string partition keys to string(s).")
            if key in pkey_set:
                active_filters.append((key, allowed_vals))

    selected_parts = tuple(
        part for part in pin.parts if all(part.partition_values.get(k) in allowed for k, allowed in active_filters)
    )
    if not selected_parts:
        return ()

    root = resolve_cache_dir(cache_dir)
    _ensure_private_dir(root)
    lock_dir = root / publication.lock_sha256
    _ensure_private_dir(lock_dir)

    single_legacy = len(pin.parts) == 1 and not pin.partition_keys and pin.parts[0].part_id == "single"
    cached_paths: list[Path] = []
    for part in selected_parts:
        if single_legacy:
            dest = lock_dir / f"{table_name}-{part.sha256[:16]}.parquet"
        else:
            part_key = hashlib.sha256(part.part_id.encode("utf-8")).hexdigest()[:12]
            dest = lock_dir / f"{table_name}-{part_key}-{part.sha256[:16]}.parquet"
        cached_paths.append(_download_verified_parquet(part, dest, table_name=table_name))
    return tuple(cached_paths)


def select_table_parts(
    publication: SpicyEntitiesPublication,
    table_name: str,
    *,
    partition_filter: Mapping[str, str | Iterable[str]] | None = None,
) -> tuple[SpicyEntitiesTablePartPin, ...]:
    """Select verified table parts matching ``partition_filter`` without downloading any bytes."""
    pin = publication.tables.get(table_name)
    if pin is None:
        return ()
    active_filters: list[tuple[str, frozenset[str]]] = []
    if partition_filter is not None:
        pkey_set = set(pin.partition_keys)
        for key, raw_value in partition_filter.items():
            if not isinstance(key, str):
                raise ValueError("partition_filter keys must be strings.")
            if isinstance(raw_value, str):
                allowed_vals = frozenset({raw_value})
            elif isinstance(raw_value, Iterable) and not isinstance(raw_value, (bytes, bytearray)):
                vals = list(raw_value)
                if not all(isinstance(item, str) for item in vals):
                    raise ValueError("partition_filter collections must contain only strings.")
                allowed_vals = frozenset(vals)
            else:
                raise ValueError("partition_filter must map string partition keys to string(s).")
            if key in pkey_set:
                active_filters.append((key, allowed_vals))
    return tuple(
        part for part in pin.parts if all(part.partition_values.get(k) in allowed for k, allowed in active_filters)
    )


def table_parts_total_bytes(
    publication: SpicyEntitiesPublication,
    table_name: str,
    *,
    partition_filter: Mapping[str, str | Iterable[str]] | None = None,
) -> int:
    """Return the cumulative byte size declared for matching parts of ``table_name``."""
    return sum(part.size for part in select_table_parts(publication, table_name, partition_filter=partition_filter))


def ensure_spicyentities_search_entities_cached(
    publication: SpicyEntitiesPublication,
    *,
    source_ids: Iterable[str] | None = None,
    cache_dir: Path | str | None = None,
    max_total_bytes: int | None = None,
) -> tuple[Path, ...]:
    """Download (if needed), SHA-256-verify, and schema-verify matching ``searchEntities`` Parquet shards.

    Enforces a hard cumulative byte budget (``max_total_bytes``, default 128 MiB via
    ``DEFAULT_MAX_SEARCH_DOWNLOAD_BYTES`` / ``SPICYENTITIES_MAX_SEARCH_BYTES``) BEFORE
    downloading any shard so multi-GB search packs are never pulled synchronously into ``/tmp``.
    """
    if publication.privacy_audit.get("passed") is not True:
        raise SpicyEntitiesAudienceError("Refusing SpicyEntities publication whose privacyAudit did not pass.")
    pin = publication.search_entities
    if pin is None:
        return ()
    if pin.audience != REQUIRED_AUDIENCE:
        raise SpicyEntitiesAudienceError(
            f"Refusing non-publishable SpicyEntities searchEntities (audience={pin.audience!r})."
        )

    allowed_sources: frozenset[str] | None = None
    if source_ids is not None and "source_id" in pin.partition_keys:
        allowed_sources = frozenset(str(s).strip() for s in source_ids if str(s).strip())

    selected_parts = tuple(
        part
        for part in pin.parts
        if allowed_sources is None or part.partition_values.get("source_id") in allowed_sources
    )
    if not selected_parts:
        return ()

    budget = resolve_max_search_download_bytes(max_total_bytes)
    total_bytes = sum(part.size for part in selected_parts)
    if total_bytes > budget:
        raise SpicyEntitiesBudgetExceededError(
            f"Requested SpicyEntities searchEntities shards require {total_bytes:,} bytes, "
            f"exceeding the {budget:,}-byte download budget. Narrow the query by entity kind or "
            "identifier scheme, use candidate mode for full-corpus name lookup, or raise "
            "SPICYENTITIES_MAX_SEARCH_BYTES.",
            required_bytes=total_bytes,
            budget_bytes=budget,
        )

    root = resolve_cache_dir(cache_dir)
    _ensure_private_dir(root)
    lock_dir = root / publication.lock_sha256
    _ensure_private_dir(lock_dir)

    single_legacy = len(pin.parts) == 1 and not pin.partition_keys and pin.parts[0].part_id == "single"
    cached_paths: list[Path] = []
    for part in selected_parts:
        if single_legacy:
            dest = lock_dir / f"search_entities-{part.sha256[:16]}.parquet"
        else:
            part_key = hashlib.sha256(part.part_id.encode("utf-8")).hexdigest()[:12]
            dest = lock_dir / f"search_entities-{part_key}-{part.sha256[:16]}.parquet"
        cached_paths.append(_download_verified_parquet(part, dest, table_name="search_entities"))
    return tuple(cached_paths)


def ensure_spicyentities_graph_artifacts_cached(
    publication: SpicyEntitiesPublication,
    *,
    family_shard: str | None = None,
    prefer_active: bool = False,
    cache_dir: Path | str | None = None,
) -> tuple[Path, Path, str]:
    """Download, SHA-256-verify, and bitmask-verify cached ``graph_nodes`` + ``graph_topology`` Parquet files."""
    if publication.privacy_audit.get("passed") is not True:
        raise SpicyEntitiesAudienceError("Refusing SpicyEntities publication whose privacyAudit did not pass.")
    ga = publication.graph_artifacts
    if ga is None:
        raise SpicyEntitiesUnavailableError("Current SpicyEntities publication does not publish graphArtifacts.")
    nodes_pin = ga.nodes
    topo_pin = ga.topology
    shard_label = "full"
    if family_shard is not None and family_shard in ga.family_shards:
        topo_pin = ga.family_shards[family_shard]
        shard_label = family_shard
    elif prefer_active and ga.active is not None:
        nodes_pin = ga.active.nodes
        topo_pin = ga.active.topology
        shard_label = "active"

    root = resolve_cache_dir(cache_dir)
    _ensure_private_dir(root)
    lock_dir = root / publication.lock_sha256
    _ensure_private_dir(lock_dir)

    nodes_prefix = "graph_nodes_active" if shard_label == "active" else "graph_nodes"
    nodes_dest = lock_dir / f"{nodes_prefix}-{nodes_pin.sha256[:16]}.parquet"
    topo_suffix = (
        "graph_topology"
        if shard_label == "full"
        else ("graph_topology_active" if shard_label == "active" else f"graph_topology_{shard_label}")
    )
    topo_dest = lock_dir / f"{topo_suffix}-{topo_pin.sha256[:16]}.parquet"

    nodes_path = _download_verified_parquet(nodes_pin, nodes_dest, table_name="graph_nodes")
    topo_path = _download_verified_parquet(topo_pin, topo_dest, table_name="graph_topology")
    return nodes_path, topo_path, shard_label


def ensure_spicyentities_derived_table_cached(
    publication: SpicyEntitiesPublication,
    table_key: str = "ultimate_controllers",
    *,
    cache_dir: Path | str | None = None,
) -> Path | None:
    """Download, SHA-256-verify, and invariant-verify a derived table pinned in ``derivedTables``."""
    if publication.privacy_audit.get("passed") is not True:
        raise SpicyEntitiesAudienceError("Refusing SpicyEntities publication whose privacyAudit did not pass.")
    pin = publication.derived_tables.get(table_key)
    if pin is None:
        return None
    if pin.audience != REQUIRED_AUDIENCE:
        raise SpicyEntitiesAudienceError(
            f"Refusing non-publishable derived table {table_key!r} (audience={pin.audience!r})."
        )
    if pin.assertion_basis != "derived":
        raise SpicyEntitiesIntegrityError(
            f"Refusing derived table {table_key!r} with assertion_basis={pin.assertion_basis!r}."
        )
    root = resolve_cache_dir(cache_dir)
    _ensure_private_dir(root)
    lock_dir = root / publication.lock_sha256
    _ensure_private_dir(lock_dir)
    dest = lock_dir / f"{pin.table_name}-{pin.sha256[:16]}.parquet"
    table_pin = SpicyEntitiesTablePin(
        table_name=pin.table_name,
        path=pin.path,
        url=pin.url,
        sha256=pin.sha256,
        size=pin.size,
        rows=pin.rows,
        audience=pin.audience,
    )
    return _download_verified_parquet(table_pin, dest, table_name=pin.table_name)


def fetch_verified_json_artifact(
    pin: SpicyEntitiesJsonArtifactPin,
    *,
    label: str = "SpicyEntities JSON artifact",
    timeout: float = DEFAULT_CONTROL_TIMEOUT_SECONDS,
) -> dict[str, Any]:
    """Fetch a pinned static JSON artifact with strict byte-size and SHA-256 verification."""
    cap = min(pin.size, MAX_CONTROL_BYTES)
    raw = _fetch_bytes(pin.url, max_bytes=cap, timeout=timeout)
    if len(raw) != pin.size:
        raise SpicyEntitiesIntegrityError(f"{label} size mismatch for {pin.path}: expected {pin.size}, got {len(raw)}.")
    actual_sha = hashlib.sha256(raw).hexdigest()
    if actual_sha != pin.sha256:
        raise SpicyEntitiesIntegrityError(
            f"{label} SHA-256 mismatch for {pin.path}: expected {pin.sha256}, got {actual_sha}."
        )
    return _parse_json_bytes(raw, label)


def ensure_spicyentities_table_cached(
    publication: SpicyEntitiesPublication,
    table_name: str,
    *,
    cache_dir: Path | str | None = None,
) -> Path:
    """Download (if needed), SHA-256-verify, and pre-commit audience-verify a single-part public table.

    For multi-part ``spicyentities.publication.v2`` tables, call
    :func:`ensure_spicyentities_table_parts_cached` instead.
    """
    pin = publication.tables.get(table_name)
    if pin is not None and len(pin.parts) != 1:
        raise SpicyEntitiesIntegrityError(
            f"SpicyEntities table {table_name!r} has {len(pin.parts)} part(s); "
            "use ensure_spicyentities_table_parts_cached() for multi-part tables."
        )
    paths = ensure_spicyentities_table_parts_cached(publication, table_name, cache_dir=cache_dir)
    if len(paths) != 1:
        raise SpicyEntitiesIntegrityError(
            f"SpicyEntities table {table_name!r} has {len(paths)} part(s); "
            "use ensure_spicyentities_table_parts_cached() for multi-part tables."
        )
    return paths[0]


def _relationship_scan(paths: Path | Sequence[Path]) -> str:
    # Pre-v54 publications lack both columns. Add only their types, never a synthetic row.
    return (
        f"(SELECT * FROM {_sql_parquet(paths)} UNION ALL BY NAME "
        "SELECT NULL::VARCHAR AS date_precision, NULL::VARCHAR AS episode_evidence WHERE FALSE)"
    )


def _qualified_relationships(scan: str) -> str:
    """Qualify the publication flag before counting, filtering, ranking and display."""
    return f"""(SELECT *, CASE
        WHEN relationship_type = 'testified_representing' AND date_precision IN ('unknown', 'year') THEN NULL
        WHEN is_current AND relationship_type = 'appointed_to' AND asserted_by = 'congress:nominations'
             AND valid_through IS NULL AND valid_from < as_of THEN NULL
        WHEN is_current AND relationship_type = 'former_official_of' THEN NULL
        ELSE is_current END AS effective_current
        FROM {scan})"""


def _supported_precision(precision: str | None, *, hearing: bool) -> str | None:
    # The legacy publisher supplied the first year of a Congress or a URL year
    # when no hearing day was available. Neither is a dated appearance.
    return "unknown" if hearing and precision == "year" else precision


def _relationship_date(value: str | None, precision: str | None) -> str | None:
    """Render only supported precision. Preserve legacy bounds without claiming a precision."""
    if not value:
        return None
    if precision in (None, "exact_day"):
        return value
    if precision == "month":
        return value[:7]
    if precision in ("year", "congress"):
        return value[:4]
    return None


def _relationship_episodes(
    evidence: str | None,
    count: int,
    *,
    hearing: bool = False,
) -> list[dict[str, str | None]]:
    if evidence is None:
        return []
    episodes = []
    for record in evidence.split("\x1e"):
        fields = record.split("\x1f")
        if len(fields) != 6:
            raise SpicyEntitiesIntegrityError("Malformed public relationship episode.")
        start, end, recorded, basis, source, locator = fields
        precision = _supported_precision(recorded, hearing=hearing)
        episodes.append(
            {
                "valid_from": _relationship_date(start, precision),
                "valid_through": _relationship_date(end, precision),
                "date_precision": precision,
                "validity_basis": basis,
                "asserted_by": source,
                "evidence_locator": locator,
            }
        )
    if len(episodes) != count:
        raise SpicyEntitiesIntegrityError("Public relationship episode count mismatch.")
    return episodes


def view_sql_for_projected_relationships(paths: Path | Sequence[Path]) -> str:
    """Build a read-only DuckDB SELECT body projecting declared columns with ``audience = 'publishable'``."""
    scan = _relationship_scan(paths)
    projected = ", ".join('"' + col["column_name"].replace('"', '""') + '"' for col in PROJECTED_RELATIONSHIPS_COLUMNS)
    return f"SELECT {projected} FROM {scan} WHERE audience = 'publishable'"


def _json_scalar(value: Any) -> Any:
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, Decimal):
        return round(float(value), 2)
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    return str(value)


def _format_endpoint(
    *,
    entity_id: str | None,
    entity_kind: str | None,
    canonical_name: str | None,
    role_or_kind: str | None,
    state: str | None,
    country: str | None,
    source_system: str | None,
    source_identifier: str | None,
) -> dict[str, Any]:
    endpoint: dict[str, Any] = {
        "entity_id": entity_id,
        "entity_kind": entity_kind,
        "canonical_name": canonical_name,
        "source_system": source_system,
        "source_identifier": source_identifier,
    }
    if entity_kind == "person":
        endpoint["primary_role"] = role_or_kind
    else:
        endpoint["org_kind"] = role_or_kind
        if state is not None:
            endpoint["state"] = state
        if country is not None:
            endpoint["country"] = country
    return endpoint


def query_entity_relationships(
    *,
    entity_id: str | None = None,
    relationship_type: str | None = None,
    direction: Direction | str = "both",
    counterparty_name: str | None = None,
    current_only: bool = False,
    limit: int = 25,
    pointer_url: str | None = None,
    cache_dir: Path | str | None = None,
    allow_loopback_http: bool | None = None,
) -> dict[str, Any]:
    """Query publishable SpicyEntities standing relationships with counterparty metadata and date spans."""
    normalized_entity = normalize_entity_id(entity_id) if entity_id is not None else None
    prevalidated_rel_type: str | None = None
    if relationship_type is not None:
        prevalidated_rel_type = normalize_relationship_type(relationship_type, allow_unknown=True)
    normalized_dir = direction.strip().lower() if isinstance(direction, str) else ""
    if normalized_dir not in VALID_DIRECTIONS:
        raise ValueError(f"Invalid direction {direction!r}; expected one of: both, outgoing, incoming.")
    cleaned_counterparty = counterparty_name.strip() if counterparty_name is not None else None
    if cleaned_counterparty == "":
        cleaned_counterparty = None
    if not isinstance(current_only, bool):
        raise ValueError("Invalid current_only; expected a boolean.")
    if isinstance(limit, bool) or not isinstance(limit, int) or not (1 <= limit <= 100):
        raise ValueError(f"Invalid limit {limit!r}; expected an integer between 1 and 100.")
    if normalized_entity is None and prevalidated_rel_type is None and cleaned_counterparty is None:
        raise ValueError(
            "Provide at least one filter: entity_id (person:... or org:...), relationship_type, or counterparty_name."
        )

    pub = load_spicyentities_publication(pointer_url=pointer_url, allow_loopback_http=allow_loopback_http)
    normalized_rel_type: str | None = None
    if prevalidated_rel_type is not None:
        normalized_rel_type = normalize_relationship_type(
            prevalidated_rel_type,
            allowed_types=publication_relationship_types(pub),
        )
    rel_filter = {"relationship_type": normalized_rel_type} if normalized_rel_type is not None else None
    rel_paths = ensure_spicyentities_table_parts_cached(
        pub,
        "projected_relationships",
        partition_filter=rel_filter,
        cache_dir=cache_dir,
    )
    if not rel_paths and normalized_entity is None:
        used_tables = ("projected_relationships", "people", "organizations")
        return {
            "status": "ok",
            "found": False,
            "entity": None,
            "filters": {
                "entity_id": normalized_entity,
                "relationship_type": normalized_rel_type,
                "direction": None,
                "counterparty_name": cleaned_counterparty,
                "current_only": current_only,
                "limit": limit,
            },
            "total_matching_relationships": 0,
            "relationship_type_counts": {},
            "count": 0,
            "truncated": False,
            "relationships": [],
            "privacy": pub.privacy_metadata(),
            "provenance": pub.provenance(used_tables),
        }

    people_paths = ensure_spicyentities_table_parts_cached(pub, "people", cache_dir=cache_dir)
    orgs_paths = ensure_spicyentities_table_parts_cached(pub, "organizations", cache_dir=cache_dir)
    gov_paths: tuple[Path, ...] = ()
    if "government_units" in pub.tables and (
        normalized_entity is not None and normalized_entity.startswith("gov_unit:")
    ):
        gov_paths = ensure_spicyentities_table_parts_cached(pub, "government_units", cache_dir=cache_dir)
    allowed_paths: list[Path] = [*rel_paths, *people_paths, *orgs_paths, *gov_paths]
    res_paths: tuple[Path, ...] = ()
    if normalized_entity is not None:
        res_paths = ensure_spicyentities_table_parts_cached(pub, "entity_resolution", cache_dir=cache_dir)
        allowed_paths.extend(res_paths)

    people_scan = _sql_parquet(people_paths)
    orgs_scan = _sql_parquet(orgs_paths)
    gov_scan = _sql_parquet(gov_paths) if gov_paths else None

    with _open_hardened_duckdb(allowed_paths) as con:
        focus_entity: dict[str, Any] | None = None
        match_entity_ids: list[str] = []

        if normalized_entity is not None:
            res_scan = _sql_parquet(res_paths)
            res_row = con.execute(
                f"""
                SELECT entity_id, entity_kind, status, resolution_status, current_entity_id,
                       audience, CAST(as_of AS VARCHAR)
                FROM {res_scan}
                WHERE entity_id = ? AND audience = 'publishable'
                LIMIT 1
                """,
                [normalized_entity],
            ).fetchone()
            resolved_id = normalized_entity
            if res_row is not None:
                eid, ekind, status, res_status, cur_id, row_aud, as_of = res_row
                resolved_id = str(cur_id) if cur_id else str(eid)
                match_entity_ids = list(dict.fromkeys([normalized_entity, resolved_id]))
                if ekind == "person" or resolved_id.startswith(("person:", "ref_person:")):
                    p_row = con.execute(
                        f"SELECT canonical_name, primary_role, birth_year, status "
                        f"FROM {people_scan} WHERE person_id = ? AND audience = 'publishable' LIMIT 1",
                        [resolved_id],
                    ).fetchone()
                    focus_entity = {
                        "requested_entity_id": normalized_entity,
                        "entity_id": resolved_id,
                        "entity_kind": "person",
                        "canonical_name": p_row[0] if p_row else None,
                        "primary_role": p_row[1] if p_row else None,
                        "birth_year": int(p_row[2]) if p_row and p_row[2] is not None else None,
                        "status": p_row[3] if p_row else status,
                        "resolution_status": res_status,
                        "audience": row_aud,
                        "as_of": as_of,
                    }
                elif ekind in ("gov_unit", "government_unit") or resolved_id.startswith("gov_unit:"):
                    g_row = (
                        con.execute(
                            f"SELECT canonical_name, unit_kind, parent_gov_unit_id "
                            f"FROM {gov_scan} WHERE gov_unit_id = ? AND audience = 'publishable' LIMIT 1",
                            [resolved_id],
                        ).fetchone()
                        if gov_scan is not None
                        else None
                    )
                    focus_entity = {
                        "requested_entity_id": normalized_entity,
                        "entity_id": resolved_id,
                        "entity_kind": "government_unit",
                        "canonical_name": g_row[0] if g_row else None,
                        "unit_kind": g_row[1] if g_row else None,
                        "parent_gov_unit_id": g_row[2] if g_row else None,
                        "status": status,
                        "resolution_status": res_status,
                        "audience": row_aud,
                        "as_of": as_of,
                    }
                else:
                    o_row = con.execute(
                        f"SELECT canonical_name, org_kind, parent_org_id, state, country, status "
                        f"FROM {orgs_scan} WHERE org_id = ? AND audience = 'publishable' LIMIT 1",
                        [resolved_id],
                    ).fetchone()
                    focus_entity = {
                        "requested_entity_id": normalized_entity,
                        "entity_id": resolved_id,
                        "entity_kind": "organization",
                        "canonical_name": o_row[0] if o_row else None,
                        "org_kind": o_row[1] if o_row else None,
                        "parent_org_id": o_row[2] if o_row else None,
                        "state": o_row[3] if o_row else None,
                        "country": o_row[4] if o_row else None,
                        "status": o_row[5] if o_row else status,
                        "resolution_status": res_status,
                        "audience": row_aud,
                        "as_of": as_of,
                    }
            else:
                match_entity_ids = [normalized_entity]

        if not rel_paths:
            type_counts: dict[str, int] = {}
            total_matching = 0
            rows: list[Any] = []
        else:
            rel_scan = _qualified_relationships(_relationship_scan(rel_paths))
            where_clauses = ["r.audience = 'publishable'"]
            params: list[Any] = []

            if match_entity_ids:
                ph = ", ".join("?" for _ in match_entity_ids)
                if normalized_dir == "outgoing":
                    where_clauses.append(f"r.subject_entity_id IN ({ph})")
                    params.extend(match_entity_ids)
                elif normalized_dir == "incoming":
                    where_clauses.append(f"r.object_entity_id IN ({ph})")
                    params.extend(match_entity_ids)
                else:
                    where_clauses.append(f"(r.subject_entity_id IN ({ph}) OR r.object_entity_id IN ({ph}))")
                    params.extend(match_entity_ids)
                    params.extend(match_entity_ids)

            if normalized_rel_type is not None:
                where_clauses.append("r.relationship_type = ?")
                params.append(normalized_rel_type)

            if current_only:
                where_clauses.append("COALESCE(r.effective_current, FALSE) = TRUE")

            if cleaned_counterparty is not None:
                pattern = f"%{_escape_like(cleaned_counterparty)}%"
                if match_entity_ids:
                    ph = ", ".join("?" for _ in match_entity_ids)
                    # Filter the counterparty side (the side that is NOT the focus entity)
                    where_clauses.append(
                        f"((r.subject_entity_id IN ({ph}) AND COALESCE(op.canonical_name, oo.canonical_name, '') ILIKE ? ESCAPE '\\') "
                        f"OR (r.object_entity_id IN ({ph}) AND COALESCE(sp.canonical_name, so.canonical_name, '') ILIKE ? ESCAPE '\\'))"
                    )
                    params.extend(match_entity_ids)
                    params.append(pattern)
                    params.extend(match_entity_ids)
                    params.append(pattern)
                else:
                    where_clauses.append(
                        "(COALESCE(sp.canonical_name, so.canonical_name, '') ILIKE ? ESCAPE '\\' "
                        "OR COALESCE(op.canonical_name, oo.canonical_name, '') ILIKE ? ESCAPE '\\')"
                    )
                    params.append(pattern)
                    params.append(pattern)

            gov_join_sql = (
                f"LEFT JOIN {gov_scan} sg ON sg.gov_unit_id = r.subject_entity_id AND sg.audience = 'publishable' "
                f"LEFT JOIN {gov_scan} og ON og.gov_unit_id = r.object_entity_id AND og.audience = 'publishable' "
                if gov_scan is not None
                else ""
            )
            subj_name_expr = (
                "COALESCE(sp.canonical_name, so.canonical_name, sg.canonical_name)"
                if gov_scan is not None
                else "COALESCE(sp.canonical_name, so.canonical_name)"
            )
            obj_name_expr = (
                "COALESCE(op.canonical_name, oo.canonical_name, og.canonical_name)"
                if gov_scan is not None
                else "COALESCE(op.canonical_name, oo.canonical_name)"
            )
            subj_role_expr = (
                "COALESCE(sp.primary_role, so.org_kind, sg.unit_kind)"
                if gov_scan is not None
                else "COALESCE(sp.primary_role, so.org_kind)"
            )
            obj_role_expr = (
                "COALESCE(op.primary_role, oo.org_kind, og.unit_kind)"
                if gov_scan is not None
                else "COALESCE(op.primary_role, oo.org_kind)"
            )
            joins_sql = (
                f"FROM {rel_scan} r "
                f"LEFT JOIN {people_scan} sp ON sp.person_id = r.subject_entity_id AND sp.audience = 'publishable' "
                f"LEFT JOIN {orgs_scan} so ON so.org_id = r.subject_entity_id AND so.audience = 'publishable' "
                f"LEFT JOIN {people_scan} op ON op.person_id = r.object_entity_id AND op.audience = 'publishable' "
                f"LEFT JOIN {orgs_scan} oo ON oo.org_id = r.object_entity_id AND oo.audience = 'publishable' "
                f"{gov_join_sql}"
            )
            where_sql = " AND ".join(where_clauses)

            type_rows = con.execute(
                f"SELECT r.relationship_type, COUNT(*) {joins_sql} WHERE {where_sql} "
                "GROUP BY r.relationship_type ORDER BY COUNT(*) DESC, r.relationship_type ASC",
                params,
            ).fetchall()
            type_counts = {str(row[0]): int(row[1]) for row in type_rows}
            total_matching = sum(type_counts.values())

            rows = con.execute(
                "SELECT "
                "  r.relationship_key, "
                "  r.relationship_type, "
                "  r.subject_kind, "
                "  r.subject_system, "
                "  r.subject_identifier, "
                "  r.subject_entity_id, "
                f"  {subj_name_expr} AS subject_name, "
                f"  {subj_role_expr} AS subject_role_or_kind, "
                "  so.state AS subject_state, "
                "  so.country AS subject_country, "
                "  r.object_kind, "
                "  r.object_system, "
                "  r.object_identifier, "
                "  r.object_entity_id, "
                f"  {obj_name_expr} AS object_name, "
                f"  {obj_role_expr} AS object_role_or_kind, "
                "  oo.state AS object_state, "
                "  oo.country AS object_country, "
                "  r.role_detail, "
                "  CAST(r.valid_from AS VARCHAR) AS valid_from, "
                "  CAST(r.valid_through AS VARCHAR) AS valid_through, "
                "  r.effective_current, r.is_current, "
                "  r.assumed_open, "
                "  r.asserted_by, "
                "  r.episode_count, r.date_precision, r.episode_evidence, "
                "  r.conflict, "
                "  CAST(r.as_of AS VARCHAR) AS as_of, "
                "  r.audience "
                f"{joins_sql} "
                f"WHERE {where_sql} "
                "ORDER BY COALESCE(r.effective_current, FALSE) DESC, r.valid_from DESC NULLS LAST, "
                "         COALESCE(r.episode_count, 1) DESC, r.relationship_type ASC, r.relationship_key ASC "
                "LIMIT ?",
                [*params, limit],
            ).fetchall()

    focus_id_set = set(match_entity_ids)
    edges: list[dict[str, Any]] = []
    for row in rows:
        (
            rel_key,
            rel_type,
            subj_kind,
            subj_sys,
            subj_ident,
            subj_eid,
            subj_name,
            subj_role,
            subj_state,
            subj_country,
            obj_kind,
            obj_sys,
            obj_ident,
            obj_eid,
            obj_name,
            obj_role,
            obj_state,
            obj_country,
            role_detail,
            valid_from,
            valid_through,
            is_current,
            source_is_current,
            assumed_open,
            asserted_by,
            episode_count,
            date_precision,
            episode_evidence,
            conflict,
            as_of,
            audience,
        ) = row

        subject_obj = _format_endpoint(
            entity_id=subj_eid,
            entity_kind=subj_kind,
            canonical_name=subj_name,
            role_or_kind=subj_role,
            state=subj_state,
            country=subj_country,
            source_system=subj_sys,
            source_identifier=subj_ident,
        )
        object_obj = _format_endpoint(
            entity_id=obj_eid,
            entity_kind=obj_kind,
            canonical_name=obj_name,
            role_or_kind=obj_role,
            state=obj_state,
            country=obj_country,
            source_system=obj_sys,
            source_identifier=obj_ident,
        )

        if focus_id_set:
            if subj_eid in focus_id_set and obj_eid not in focus_id_set:
                edge_dir = "outgoing"
                counterparty = object_obj
            elif obj_eid in focus_id_set and subj_eid not in focus_id_set:
                edge_dir = "incoming"
                counterparty = subject_obj
            else:
                edge_dir = "self"
                counterparty = object_obj
        else:
            edge_dir = "edge"
            counterparty = None

        hearing = rel_type == "testified_representing"
        date_precision = _supported_precision(date_precision, hearing=hearing)
        edge_payload: dict[str, Any] = {
            "relationship_key": rel_key,
            "relationship_type": rel_type,
            "direction": edge_dir,
            "subject": subject_obj,
            "object": object_obj,
            "role_detail": role_detail,
            "valid_from": _relationship_date(valid_from, date_precision),
            "valid_through": _relationship_date(valid_through, date_precision),
            "date_precision": date_precision,
            "episodes": _relationship_episodes(episode_evidence, episode_count, hearing=hearing),
            "is_current": is_current,
            "source_is_current": source_is_current,
            "assumed_open": bool(assumed_open) if assumed_open is not None else False,
            "asserted_by": asserted_by,
            "episode_count": int(episode_count) if episode_count is not None else 1,
            "conflict": bool(conflict) if conflict is not None else False,
            "as_of": as_of,
            "audience": audience,
        }
        if counterparty is not None:
            edge_payload["counterparty"] = counterparty
        edges.append(edge_payload)

    used_tables = (
        ("projected_relationships", "people", "organizations")
        + (("government_units",) if gov_paths else ())
        + (("entity_resolution",) if normalized_entity is not None else ())
    )
    found = bool(edges) or (focus_entity is not None)
    return {
        "status": "ok",
        "found": found,
        "entity": focus_entity,
        "filters": {
            "entity_id": normalized_entity,
            "relationship_type": normalized_rel_type,
            "direction": normalized_dir if normalized_entity is not None else None,
            "counterparty_name": cleaned_counterparty,
            "current_only": current_only,
            "limit": limit,
        },
        "total_matching_relationships": total_matching,
        "relationship_type_counts": type_counts,
        "count": len(edges),
        "truncated": total_matching > len(edges),
        "relationships": edges,
        "privacy": pub.privacy_metadata(),
        "provenance": pub.provenance(used_tables),
    }


def resolve_person_witness_keys(
    person_id: str,
    *,
    pointer_url: str | None = None,
    cache_dir: Path | str | None = None,
    allow_loopback_http: bool | None = None,
) -> dict[str, Any]:
    """Resolve a canonical ``person:...`` ID to its publishable ``ct_witness_appearance`` witness keys."""
    normalized = normalize_person_id(person_id)
    pub = load_spicyentities_publication(pointer_url=pointer_url, allow_loopback_http=allow_loopback_http)
    res_paths = ensure_spicyentities_table_parts_cached(pub, "entity_resolution", cache_dir=cache_dir)
    people_paths = ensure_spicyentities_table_parts_cached(pub, "people", cache_dir=cache_dir)
    ids_paths = ensure_spicyentities_table_parts_cached(
        pub,
        "entity_identifiers",
        partition_filter={"entity_kind": "person"},
        cache_dir=cache_dir,
    )

    res_scan = _sql_parquet(res_paths)
    people_scan = _sql_parquet(people_paths)

    with _open_hardened_duckdb((*res_paths, *people_paths, *ids_paths)) as con:
        res_row = con.execute(
            f"""
            SELECT entity_id, entity_kind, status, resolution_status, current_entity_id
            FROM {res_scan}
            WHERE entity_id = ? AND audience = 'publishable'
            LIMIT 1
            """,
            [normalized],
        ).fetchone()
        if res_row is None:
            return {
                "found": False,
                "requested_person_id": normalized,
                "person": None,
                "witness_keys": [],
                "provenance": pub.provenance(("entity_resolution", "people", "entity_identifiers")),
            }

        eid, ekind, status, res_status, cur_id = res_row
        resolved_id = str(cur_id) if cur_id else str(eid)
        if ekind != "person" or not resolved_id.startswith("person:"):
            return {
                "found": False,
                "requested_person_id": normalized,
                "person": None,
                "witness_keys": [],
                "provenance": pub.provenance(("entity_resolution", "people", "entity_identifiers")),
            }

        p_row = con.execute(
            f"""
            SELECT person_id, canonical_name, primary_role, birth_year, status, audience
            FROM {people_scan}
            WHERE person_id = ? AND audience = 'publishable'
            LIMIT 1
            """,
            [resolved_id],
        ).fetchone()
        if p_row is None:
            return {
                "found": False,
                "requested_person_id": normalized,
                "person": None,
                "witness_keys": [],
                "provenance": pub.provenance(("entity_resolution", "people", "entity_identifiers")),
            }

        # Include identifiers attached to the current person_id or any superseded publishable ID resolving to it.
        if not ids_paths:
            witness_keys: list[str] = []
        else:
            ids_scan = _sql_parquet(ids_paths)
            wit_rows = con.execute(
                f"""
                WITH member_ids AS (
                    SELECT ?::VARCHAR AS pid
                    UNION
                    SELECT entity_id AS pid
                    FROM {res_scan}
                    WHERE current_entity_id = ? AND audience = 'publishable'
                )
                SELECT DISTINCT LOWER(TRIM(i.source_identifier)) AS witness_key
                FROM {ids_scan} i
                JOIN member_ids m ON m.pid = i.person_id
                WHERE i.source_system = 'ct_witness_appearance'
                  AND i.source_identifier IS NOT NULL
                  AND TRIM(i.source_identifier) <> ''
                ORDER BY witness_key ASC
                """,
                [resolved_id, resolved_id],
            ).fetchall()
            witness_keys = [str(row[0]) for row in wit_rows]

    return {
        "found": True,
        "requested_person_id": normalized,
        "person": {
            "requested_person_id": normalized,
            "person_id": str(p_row[0]),
            "canonical_name": p_row[1],
            "primary_role": p_row[2],
            "birth_year": int(p_row[3]) if p_row[3] is not None else None,
            "status": p_row[4],
            "resolution_status": res_status,
            "audience": p_row[5],
            "witness_keys": witness_keys,
        },
        "witness_keys": witness_keys,
        "provenance": pub.provenance(("entity_resolution", "people", "entity_identifiers")),
    }


def resolve_witness_key_identities(
    witness_keys: Sequence[str],
    *,
    pointer_url: str | None = None,
    cache_dir: Path | str | None = None,
    allow_loopback_http: bool | None = None,
) -> tuple[dict[str, dict[str, Any]], dict[str, Any]]:
    """Map ``ct_witness_appearance`` witness keys to publishable SpicyEntities person summaries."""
    cleaned_keys = list(dict.fromkeys(k.strip().lower() for k in witness_keys if isinstance(k, str) and k.strip()))
    if not cleaned_keys:
        return {}, {}

    pub = load_spicyentities_publication(pointer_url=pointer_url, allow_loopback_http=allow_loopback_http)
    ids_paths = ensure_spicyentities_table_parts_cached(
        pub,
        "entity_identifiers",
        partition_filter={"entity_kind": "person"},
        cache_dir=cache_dir,
    )
    if not ids_paths:
        return {}, pub.provenance(("entity_identifiers", "entity_resolution", "people"))
    res_paths = ensure_spicyentities_table_parts_cached(pub, "entity_resolution", cache_dir=cache_dir)
    people_paths = ensure_spicyentities_table_parts_cached(pub, "people", cache_dir=cache_dir)

    ids_scan = _sql_parquet(ids_paths)
    res_scan = _sql_parquet(res_paths)
    people_scan = _sql_parquet(people_paths)

    ph = ", ".join("?" for _ in cleaned_keys)
    with _open_hardened_duckdb((*ids_paths, *res_paths, *people_paths)) as con:
        rows = con.execute(
            f"""
            SELECT LOWER(TRIM(i.source_identifier)) AS witness_key,
                   p.person_id,
                   p.canonical_name,
                   p.primary_role,
                   p.status,
                   p.audience
            FROM {ids_scan} i
            LEFT JOIN {res_scan} er
              ON er.entity_id = i.person_id AND er.audience = 'publishable'
            JOIN {people_scan} p
              ON p.person_id = COALESCE(er.current_entity_id, i.person_id)
             AND p.audience = 'publishable'
            WHERE i.source_system = 'ct_witness_appearance'
              AND LOWER(TRIM(i.source_identifier)) IN ({ph})
            ORDER BY witness_key ASC, i.is_primary DESC NULLS LAST, p.person_id ASC
            """,
            cleaned_keys,
        ).fetchall()

    identities: dict[str, dict[str, Any]] = {}
    for wkey, pid, cname, role, status, aud in rows:
        key_str = str(wkey)
        if key_str in identities:
            continue
        identities[key_str] = {
            "person_id": str(pid),
            "canonical_name": cname,
            "primary_role": role,
            "status": status,
            "audience": aud,
        }
    return identities, pub.provenance(("entity_identifiers", "entity_resolution", "people"))
