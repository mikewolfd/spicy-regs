"""Strictly ``pyarrow``-free DuckDB power tools for SpicyEntities public releases.

Implements the additive MCP product tools over cryptographically verified
public SpicyEntities ``publication.v1`` / ``publication.v2`` artifacts:

1. :func:`query_entity_six_degrees` — Two-Tier Progressive Hub-Capped Balanced
   Bidirectional BFS over cached ``graph_nodes.parquet`` + ``graph_topology.parquet``
   (matching ``spicyentities/sql/six_degrees.sql``), with relationship-family
   filtering via Parquet KV metadata ``spicyentities.rel_type_vocab`` and
   verbatim ``relationship_episodes.evidence_locator`` enrichment.
2. :func:`query_entity_dossier` — Pure-DuckDB port of ``spicyentities.dossier.v1``
   over verified ``publication.v2`` shards (supporting ``org:*``, ``person:*``,
   ``gov_unit:*``, ``ref_org:*``, ``ref_person:*``, 1-hop redirects, cycle-safe
   ownership walk, positive non-retracted ``entity_judgements`` with REF-035
   evidence grades ``E1``–``E5``, and ``derived_ultimate_controller`` from
   ``derived_ultimate_controllers.parquet`` explicitly badged
   ``assertion_basis="derived"``).
3. :func:`query_entity_power_diff` — Deterministic reader/filter over
   SHA-256-verified static ``spicyentities.power_diff.v1`` JSON snapshots pinned
   by ``publication.v2.json`` (``powerDiff.latest`` / ``history`` / ``index``).
4. :func:`query_entity_search` — Pure-DuckDB search over verified sharded
   ``searchEntities`` packs (with clean fallback to core publishable tables)
   across organizations, people, government units, identifiers, and aliases.
5. :func:`query_entity_shared_neighbors` — Bounded CSR graph traversal over
   ``graph_nodes.parquet`` + ``graph_topology.parquet`` (+ optional derived
   ultimate controllers) answering shared connectors between two entities or
   sibling/peer discovery for one entity.
6. :func:`query_remote_resolve_entity` — Stateless hosted ``resolve_entity``
   backend over verified remote ``publication.v2`` / ``publication.v1`` shards.

Runtime boundary: stdlib + ``duckdb`` (+ ``spicy_regs.spicyentities_remote_client``
and ``spicy_regs.spicyentities_client`` metadata helpers) ONLY — NEVER import
``pyarrow``, ``polars``, ``pandas``, or ``spicyentities``.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from concurrent.futures import Future, ThreadPoolExecutor
import contextvars
from datetime import date, datetime
import inspect
import json
import math
import os
from pathlib import Path
import re
import threading
from typing import Any, Literal, TypeVar, cast

from urllib.parse import quote

import duckdb

from spicy_regs.runtime_bounds import remaining_timeout
from spicy_regs.spicyentities_client import (
    SCHEME_METADATA,
    infer_entity_kind_for_scheme,
    normalize_scheme,
    resolve_external_url,
)
from spicy_regs.spicyentities_remote_client import (
    DERIVED_ULTIMATE_CONTROLLERS_STATUSES,
    MAX_POWER_DIFF_HISTORY,
    REQUIRED_AUDIENCE,
    VALID_RELATIONSHIP_FAMILIES,
    RelationshipFamily,
    SpicyEntitiesAudienceError,
    SpicyEntitiesBudgetExceededError,
    SpicyEntitiesIntegrityError,
    SpicyEntitiesJsonArtifactPin,
    SpicyEntitiesPublication,
    SpicyEntitiesUnavailableError,
    _cached_derived_uc_if_present,
    _cached_graph_artifacts_if_present,
    _cached_table_parts_if_present,
    _escape_duckdb_glob,
    _escape_like,
    _open_hardened_duckdb,
    _open_range_duckdb,
    _relationship_episodes,
    _relationship_scan,
    _sql_parquet,
    _sql_parquet_literal,
    _sql_parquet_urls,
    ensure_spicyentities_derived_table_cached,
    ensure_spicyentities_graph_artifacts_cached,
    ensure_spicyentities_search_entities_cached,
    ensure_spicyentities_table_parts_cached,
    fetch_verified_json_artifact,
    http_range_enabled,
    is_forbidden_relationship_type,
    load_spicyentities_publication,
    normalize_entity_id,
    parse_power_diff_index_pin,
    register_cache_clear_hook,
    resolve_max_search_download_bytes,
    select_table_parts,
    table_parts_total_bytes,
)

_T = TypeVar("_T")


def _submit_in_context(pool: ThreadPoolExecutor, step: Callable[[], _T]) -> Future[_T]:
    """Run ``step`` on ``pool`` with a copy of the caller's context, keeping its result type."""
    context = contextvars.copy_context()

    def run() -> _T:
        return context.run(step)

    return pool.submit(run)


SIX_DEGREES_SCHEMA_VERSION = "spicyentities.six_degrees.v1"
DOSSIER_SCHEMA_VERSION = "spicyentities.dossier.v1"
POWER_DIFF_SCHEMA_VERSION = "spicyentities.power_diff.v1"
SEARCH_SCHEMA_VERSION = "spicyentities.search.v1"
SHARED_NEIGHBORS_SCHEMA_VERSION = "spicyentities.shared_neighbors.v1"

#: RefSpec REF-035 two-axis epistemic classifications for entity_judgements evidence grades (E1..E5).
EVIDENCE_GRADE_RANK: Mapping[str, int] = {"E1": 1, "E2": 2, "E3": 3, "E4": 4, "E5": 5}
EVIDENCE_GRADE_STANDING: Mapping[str, str] = {
    "E1": "both_endpoints",
    "E2": "one_endpoint",
    "E3": "none",
    "E4": "operator_adjudication",
    "E5": "derived_closure",
}
EVIDENCE_GRADE_RECOVERABILITY: Mapping[str, str] = {
    "E1": "publisher_authoritative",
    "E2": "publisher_unilateral",
    "E3": "third_party_pinned",
    "E4": "operator_record_only",
    "E5": "derived_graph_only",
}
_STATE_CODE_RE = re.compile(r"^[A-Z]{2}$")
_MAX_SHARED_CONNECTOR_SCAN = 200
_MAX_SHARED_CONNECTORS_PER_PEER = 5

PowerDiffBucket = Literal["all", "ownership", "leadership", "lobbying", "sanctions_exclusions"]
VALID_POWER_DIFF_BUCKETS: tuple[PowerDiffBucket, ...] = (
    "all",
    "ownership",
    "leadership",
    "lobbying",
    "sanctions_exclusions",
)
MAX_POWER_DIFF_ENTITY_IDS = 25

# Canonical CSR edge flag bitmask & hub class constants (parity with schema_contract.v1.json)
EDGE_FLAG_IS_CURRENT = 1
EDGE_FLAG_ASSUMED_OPEN = 2
EDGE_FLAG_SOURCE_CONFLICT = 4
EDGE_FLAG_CYCLE_QUARANTINED = 8
EDGE_FLAG_CONFLICT = 16
EDGE_FLAG_IS_LINK = 32
EDGE_FLAG_IS_STRICT_LINK = 64
EDGE_FLAG_RESERVED_BIT7 = 128
CONFLICT_MASK = EDGE_FLAG_SOURCE_CONFLICT | EDGE_FLAG_CYCLE_QUARANTINED | EDGE_FLAG_CONFLICT
RESERVED_BIT7_MASK = EDGE_FLAG_RESERVED_BIT7
HARD_NEVER_TRAVERSE_MASK = CONFLICT_MASK | RESERVED_BIT7_MASK

CANONICAL_HUB_CLASSES: tuple[str, ...] = (
    "none",
    "daf_conduit",
    "gov_chamber",
    "registered_agent",
    "fund_custodian",
)
CONDUIT_HUB_CLASSES: tuple[str, ...] = (
    "daf_conduit",
    "gov_chamber",
    "registered_agent",
    "fund_custodian",
)

_ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")

# ---------------------------------------------------------------------------
# Relationship family & dossier / power_diff bucket classifiers
# ---------------------------------------------------------------------------

RELATIONSHIP_FAMILY_PREDICATES: Mapping[RelationshipFamily, frozenset[str]] = {
    "lobbying_fara": frozenset(
        {
            "lobbies_for",
            "lobbyist_at",
            "lobbied_for",
            "affiliated_organization",
            "foreign_entity_interest",
            "fara_represents_principal",
            "fara_agent_at",
            "fara_agent_for",
            "fara_foreign_principal",
            "fara_registered_for",
            "represents_foreign_principal",
            "oira_meeting_with",
            # Wave C lobbying_fara predicates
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
            # seed-v73 lobbying_fara predicates
            "union_persuader_for",
        }
    ),
    "boards_leadership": frozenset(
        {
            "director_of",
            "officer_of",
            "insider_other_role_of",
            "former_insider_role_of",
            "nonprofit_officer_or_director_of",
            "political_org_director_of",
            "fiduciary_of",
            "employed_by",
            "executive_of",
            "board_member_of",
            "trustee_of",
            "chair_of",
            "member_of",
            "state_corporate_manager_of",
            "cms_managing_control_of",
            "sec_13f_manager_of",
            "sec_ncen_adviser_of",
            "principal_campaign_committee",
            "authorized_committee",
            "joint_fundraising_participant",
            "leadership_pac_sponsor",
            "linked_candidate_committee",
            "connected_organization",
            "affiliated_committee",
            # Wave C boards_leadership predicates
            "supports_candidate",
            "opposes_candidate",
            "electioneering_about_candidate",
            # seed-v73 boards_leadership predicates
            "utility_interlock_director_of",
            "fed_reserve_director_of",
            "university_president_of",
            "audited_by",
            "plan_service_provider_for",
        }
    ),
    "ownership_control": frozenset(
        {
            "ultimate_parent",
            "gleif_direct_parent",
            "gleif_ultimate_parent",
            "gleif_fund_managed_by",
            "gleif_subfund_of",
            "pudl_ex21_subsidiary_of",
            "ror_parent_of",
            "ror_successor_of",
            "subsidiary_of",
            "owned_by",
            "majority_owned_by",
            "parent_of",
            "ten_percent_owner_of",
            "beneficial_owner_of",
            "controlled_by_exempt_org",
            "affiliated_exempt_org",
            "fiscally_sponsored_by",
            "related_taxable_org",
            "cms_direct_owner_of",
            "cms_indirect_owner_of",
            "cms_chow_successor_of",
            "cms_ma_parent_of",
            "sec_adv_direct_owner_of",
            "sec_adv_indirect_owner_of",
            "epa_tri_parent_of",
            "state_charter_merged_into",
            # seed-v73 ownership_control predicates
            "bank_holding_subsidiary_of",
            "telecom_holding_subsidiary_of",
            "broadcast_licensee_of",
            "nuclear_licensee_of",
        }
    ),
    "grants_payments": frozenset(
        {
            "granted_to",
            "paid_vendor",
            "pharma_payment_to_hospital",
            "manufactures_covered_drug",
            "election_vendor_paid_by",
        }
    ),
    "sanctions_exclusions": frozenset(
        {
            "ofac_related_to",
            "excluded_by_agency",
            "sanctioned_by",
            "excluded_by",
            "debarred_by",
            "ofac_sdn",
            "sam_exclusion",
            "blocked_by",
            "designated_by",
            # Wave C sanctions_exclusions predicates
            "fec_enforcement_respondent",
            "protested_procurement_at",
            # seed-v73 sanctions_exclusions predicates
            "enforcement_action_against",
        }
    ),
    "revolving_door_hearings": frozenset(
        {
            "former_official_of",
            "appointed_to",
            "appointed_by",
            "judge_of",
            "committee_member",
            "testified_representing",
            "listed_affiliation_at_hearing",
            "state_legislator_in",
            "state_chamber_of",
            "leases_facility_from",
            # Wave C revolving_door_hearings predicates
            "educated_at",
            "panel_colleague_of",
            "litigated_in_court",
            "law_firm_appeared_in_court",
            "state_official_dual_employment",
            # seed-v73 revolving_door_hearings predicates
            "faca_committee_member_of",
        }
    ),
}

CHILD_TO_PARENT_PREDICATES: frozenset[str] = frozenset(
    {
        "ultimate_parent",
        "gleif_direct_parent",
        "gleif_ultimate_parent",
        "gleif_subfund_of",
        "pudl_ex21_subsidiary_of",
        "ror_parent_of",
        "controlled_by_exempt_org",
        "cms_ma_parent_of",
        "epa_tri_parent_of",
        "bank_holding_subsidiary_of",
        "telecom_holding_subsidiary_of",
        "subsidiary_of",
        "owned_by",
        "majority_owned_by",
    }
)
PARENT_TO_CHILD_PREDICATES: frozenset[str] = frozenset(
    {
        "parent_of",
        "cms_direct_owner_of",
        "cms_indirect_owner_of",
        "sec_adv_direct_owner_of",
        "sec_adv_indirect_owner_of",
    }
)
PREDECESSOR_TO_SUCCESSOR_PREDICATES: frozenset[str] = frozenset(
    {
        "ror_successor_of",
        "state_charter_merged_into",
    }
)
SUCCESSOR_TO_PREDECESSOR_PREDICATES: frozenset[str] = frozenset(
    {
        "cms_chow_successor_of",
    }
)
OWNERSHIP_TREE_PREDICATES: frozenset[str] = CHILD_TO_PARENT_PREDICATES | PARENT_TO_CHILD_PREDICATES
OWNERSHIP_BUCKET_PREDICATES: frozenset[str] = OWNERSHIP_TREE_PREDICATES | frozenset(
    {
        "ten_percent_owner_of",
        "beneficial_owner_of",
        "cms_chow_successor_of",
        "affiliated_exempt_org",
        "fiscally_sponsored_by",
        "related_taxable_org",
        "gleif_fund_managed_by",
        "state_charter_merged_into",
        "ror_successor_of",
        "broadcast_licensee_of",
        "nuclear_licensee_of",
    }
)
LEADERSHIP_PREDICATES: frozenset[str] = frozenset(
    {
        "director_of",
        "officer_of",
        "insider_other_role_of",
        "former_insider_role_of",
        "nonprofit_officer_or_director_of",
        "political_org_director_of",
        "fiduciary_of",
        "cms_managing_control_of",
        "committee_member",
        "judge_of",
        "appointed_by",
        "appointed_to",
        "former_official_of",
        "executive_of",
        "board_member_of",
        "trustee_of",
        "chair_of",
        "member_of",
        "state_corporate_manager_of",
        "state_legislator_in",
        "state_official_dual_employment",
        "utility_interlock_director_of",
        "fed_reserve_director_of",
        "university_president_of",
        "audited_by",
        "plan_service_provider_for",
        "faca_committee_member_of",
    }
)
LOBBYING_AND_FARA_PREDICATES: frozenset[str] = RELATIONSHIP_FAMILY_PREDICATES["lobbying_fara"]
SANCTIONS_AND_EXCLUSIONS_PREDICATES: frozenset[str] = RELATIONSHIP_FAMILY_PREDICATES["sanctions_exclusions"]


def classify_relationship_family(relationship_type: str) -> str:
    """Classify a SpicyEntities relationship predicate into one of the six graph families."""
    rtype = relationship_type.strip().lower()
    for family, members in RELATIONSHIP_FAMILY_PREDICATES.items():
        if rtype in members:
            return family
    if rtype.startswith(("fara_", "lobby")) or "persuader" in rtype:
        return "lobbying_fara"
    if any(tok in rtype for tok in ("sanction", "exclusion", "excluded", "debar", "ofac", "enforcement")):
        return "sanctions_exclusions"
    if any(tok in rtype for tok in ("owner", "parent", "subsidiary", "chow", "licensee")):
        return "ownership_control"
    if any(tok in rtype for tok in ("director", "officer", "manager", "fiduciary", "trustee", "chair", "president")):
        return "boards_leadership"
    return "other"


def predicate_in_families(relationship_type: str, families: Collection[str]) -> bool:
    """Return True if ``relationship_type`` belongs to any of the requested ``families``."""
    return classify_relationship_family(relationship_type) in families


def classify_dossier_bucket(relationship_type: str) -> str:
    """Classify a non-ownership relationship_type into a ``spicyentities.dossier.v1`` bucket."""
    rtype = relationship_type.strip().lower()
    if rtype in LEADERSHIP_PREDICATES:
        return "leadership_and_roles"
    if rtype in LOBBYING_AND_FARA_PREDICATES or rtype.startswith(("fara_", "lobby")) or "persuader" in rtype:
        return "lobbying_and_fara"
    if rtype in SANCTIONS_AND_EXCLUSIONS_PREDICATES or any(
        tok in rtype for tok in ("sanction", "exclusion", "excluded", "debar", "ofac", "enforcement")
    ):
        return "sanctions_and_exclusions"
    return "other_relationships"


def classify_power_diff_bucket(relationship_type: str) -> str | None:
    """Classify a relationship_type into one of the four ``power_diff`` summary buckets."""
    rtype = relationship_type.strip().lower()
    if rtype in OWNERSHIP_BUCKET_PREDICATES:
        return "ownership"
    if rtype in LEADERSHIP_PREDICATES:
        return "leadership"
    if rtype in LOBBYING_AND_FARA_PREDICATES or rtype.startswith(("fara_", "lobby")) or "persuader" in rtype:
        return "lobbying"
    if rtype in SANCTIONS_AND_EXCLUSIONS_PREDICATES or any(
        tok in rtype for tok in ("sanction", "exclusion", "excluded", "debar", "ofac", "enforcement")
    ):
        return "sanctions_exclusions"
    return None


def _validate_int_range(value: Any, *, name: str, lo: int, hi: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or not (lo <= value <= hi):
        raise ValueError(f"Invalid {name} {value!r}; expected an integer between {lo} and {hi}.")
    return value


def _validate_relationship_families(
    families: Sequence[str] | None,
) -> tuple[RelationshipFamily, ...] | None:
    if families is None:
        return None
    if isinstance(families, (str, bytes)) or not isinstance(families, Sequence):
        raise ValueError("relationship_families must be a list of valid family names.")
    valid_set = frozenset(VALID_RELATIONSHIP_FAMILIES)
    normalized: list[RelationshipFamily] = []
    seen: set[str] = set()
    for raw in families:
        if not isinstance(raw, str):
            raise ValueError(f"Invalid relationship_family {raw!r}; expected a string.")
        cleaned = raw.strip().lower()
        if cleaned not in valid_set:
            allowed = ", ".join(VALID_RELATIONSHIP_FAMILIES)
            raise ValueError(f"Unsupported relationship_family {raw!r}; expected one of: {allowed}.")
        if cleaned not in seen:
            seen.add(cleaned)
            normalized.append(cast(RelationshipFamily, cleaned))
    return tuple(normalized) if normalized else None


def _to_iso_date(val: Any) -> str | None:
    if val is None:
        return None
    if isinstance(val, datetime):
        return val.date().isoformat()
    if isinstance(val, date):
        return val.isoformat()
    text = str(val).strip()
    return text or None


def _parse_date_opt(val: Any) -> date | None:
    if val is None:
        return None
    if isinstance(val, datetime):
        return val.date()
    if isinstance(val, date):
        return val
    text = str(val).strip()
    if not text:
        return None
    try:
        return date.fromisoformat(text[:10])
    except ValueError:
        return None


def normalize_iso_date(as_of: str | None) -> date | None:
    """Validate an optional ``YYYY-MM-DD`` ISO date string."""
    if as_of is None:
        return None
    if not isinstance(as_of, str):
        raise ValueError(f"Invalid as_of {as_of!r}; expected YYYY-MM-DD string.")
    cleaned = as_of.strip()
    if not cleaned:
        return None
    if not _ISO_DATE_RE.fullmatch(cleaned):
        raise ValueError(f"Invalid as_of {as_of!r}; expected YYYY-MM-DD (e.g. '2026-12-23').")
    try:
        return date.fromisoformat(cleaned)
    except ValueError as exc:
        raise ValueError(f"Invalid calendar date in as_of {as_of!r}: {exc}") from exc


def _parse_split_ids(raw: Any) -> list[str]:
    if raw is None:
        return []
    if isinstance(raw, (list, tuple)):
        items = [str(item).strip() for item in raw if str(item).strip()]
    else:
        items = [tok.strip() for tok in re.split(r"[\s,]+", str(raw)) if tok.strip()]
    return sorted(set(items))


def _is_edge_active_at(
    *,
    valid_from: date | None,
    valid_through: date | None,
    is_current: bool,
    assumed_open: bool,
    target_date: date | None,
    release_as_of: date | None,
    include_assumed_open: bool,
) -> bool:
    if target_date is None or (release_as_of is not None and target_date == release_as_of):
        return bool(is_current)
    if valid_from is not None and valid_from > target_date:
        return False
    if valid_through is None or valid_through >= target_date:
        return True
    if assumed_open and include_assumed_open and is_current:
        if release_as_of is None or target_date <= release_as_of:
            return True
    return False


def _node_kind_label(kind_code: Any, entity_id: str) -> str:
    if kind_code == 0 or entity_id.startswith(("person:", "ref_person:")):
        return "person"
    if kind_code == 2 or entity_id.startswith("gov_unit:"):
        return "gov_unit"
    return "organization"


def _identity_tier(entity_id: str | None) -> str | None:
    if not entity_id:
        return None
    if entity_id.startswith(("ref_org:", "ref_person:")):
        return "tier2_ref"
    return "tier1"


def _table_columns(con: duckdb.DuckDBPyConnection, scan: str) -> frozenset[str]:
    return frozenset(str(row[0]) for row in con.execute(f"DESCRIBE SELECT * FROM {scan}").fetchall())


def _extract_episode_evidence_locators(episode_evidence: str | None, episode_count: Any) -> list[str]:
    if not episode_evidence:
        return []
    try:
        count = int(episode_count) if episode_count is not None else len(episode_evidence.split("\x1e"))
        episodes = _relationship_episodes(episode_evidence, count)
    except (SpicyEntitiesIntegrityError, ValueError, TypeError):
        locators: set[str] = set()
        for record in episode_evidence.split("\x1e"):
            fields = record.split("\x1f")
            if len(fields) == 6 and fields[5].strip():
                locators.add(fields[5].strip())
        return sorted(locators)
    return sorted(
        {
            str(ep["evidence_locator"]).strip()
            for ep in episodes
            if ep.get("evidence_locator") and str(ep["evidence_locator"]).strip()
        }
    )


def _fetch_episode_locators_duckdb(
    con: duckdb.DuckDBPyConnection,
    episodes_paths: Sequence[Path],
    relationship_keys: Collection[str],
) -> dict[str, list[str]]:
    keys = sorted({k for k in relationship_keys if k})
    if not keys or not episodes_paths:
        return {}
    scan = _sql_parquet(episodes_paths)
    ph = ", ".join("?" for _ in keys)
    rows = con.execute(
        f"""
        SELECT relationship_key, evidence_locator
        FROM {scan}
        WHERE relationship_key >= ? AND relationship_key <= ?
          AND relationship_key IN ({ph})
          AND audience = 'publishable'
        """,
        [keys[0], keys[-1], *keys],
    ).fetchall()
    by_key: dict[str, set[str]] = defaultdict(set)
    for rkey, loc in rows:
        if loc is not None and str(loc).strip():
            by_key[str(rkey)].add(str(loc).strip())
    return {k: sorted(v) for k, v in by_key.items()}


def _read_topology_rel_type_vocab(
    con: duckdb.DuckDBPyConnection,
    topology_path: Path,
    *,
    topo_scan: str,
) -> list[str]:
    """Read ``spicyentities.rel_type_vocab`` from Parquet KV metadata using DuckDB (zero pyarrow)."""
    lit = _sql_parquet_literal(topology_path)
    rows = con.execute(
        f"SELECT decode(key), decode(value) FROM parquet_kv_metadata({lit}) "
        "WHERE decode(key) = 'spicyentities.rel_type_vocab' LIMIT 1"
    ).fetchall()
    if not rows:
        cnt_row = con.execute(f"SELECT COUNT(*) FROM {topo_scan}").fetchone()
        if cnt_row is not None and int(cnt_row[0]) > 0:
            raise SpicyEntitiesIntegrityError(
                f"Missing required spicyentities.rel_type_vocab metadata in non-empty {topology_path.name}."
            )
        return []
    raw_val = rows[0][1]
    try:
        parsed = json.loads(raw_val)
    except (TypeError, json.JSONDecodeError) as exc:
        raise SpicyEntitiesIntegrityError(
            f"Malformed spicyentities.rel_type_vocab metadata in {topology_path.name}: {exc}"
        ) from exc
    if not isinstance(parsed, list) or not all(isinstance(item, str) for item in parsed):
        raise SpicyEntitiesIntegrityError(
            f"Expected JSON string list in spicyentities.rel_type_vocab metadata of {topology_path.name}."
        )
    return parsed


# ---------------------------------------------------------------------------
# Tool 1: entity_six_degrees
# ---------------------------------------------------------------------------


def query_entity_six_degrees(
    *,
    src_entity_id: str,
    dst_entity_id: str,
    max_hops: int = 6,
    relationship_families: Sequence[str] | None = None,
    include_assumed_open: bool = False,
    tier1_hub_cap: int = 250,
    tier2_hub_cap: int = 5000,
    max_paths: int = 5,
    pointer_url: str | None = None,
    cache_dir: Path | str | None = None,
    allow_loopback_http: bool | None = None,
) -> dict[str, Any]:
    """Find shortest publishable relationship paths via Two-Tier Progressive Hub-Capped BiBFS."""
    req_src = normalize_entity_id(src_entity_id)
    req_dst = normalize_entity_id(dst_entity_id)
    hops_limit = _validate_int_range(max_hops, name="max_hops", lo=1, hi=6)
    families = _validate_relationship_families(relationship_families)
    if not isinstance(include_assumed_open, bool):
        raise ValueError("Invalid include_assumed_open; expected a boolean.")
    t1_cap = _validate_int_range(tier1_hub_cap, name="tier1_hub_cap", lo=10, hi=1000)
    t2_cap = _validate_int_range(tier2_hub_cap, name="tier2_hub_cap", lo=100, hi=25000)
    if t2_cap < t1_cap:
        raise ValueError(f"Invalid tier2_hub_cap {t2_cap}; must be >= tier1_hub_cap ({t1_cap}).")
    paths_limit = _validate_int_range(max_paths, name="max_paths", lo=1, hi=10)

    pub = load_spicyentities_publication(pointer_url=pointer_url, allow_loopback_http=allow_loopback_http)
    if pub.graph_artifacts is None:
        return {
            "status": "unavailable",
            "schema_version": SIX_DEGREES_SCHEMA_VERSION,
            "audience": REQUIRED_AUDIENCE,
            "reason": (
                "Current SpicyEntities publication does not publish graphArtifacts "
                "(graph_nodes.parquet / graph_topology.parquet)."
            ),
            "src_entity_id": req_src,
            "dst_entity_id": req_dst,
            "privacy": pub.privacy_metadata(),
            "provenance": pub.provenance(()),
        }

    preferred_shard = families[0] if families is not None and len(families) == 1 else None
    nodes_path, topo_path, shard_label = ensure_spicyentities_graph_artifacts_cached(
        pub,
        family_shard=preferred_shard,
        prefer_active=(preferred_shard is None),
        cache_dir=cache_dir,
    )
    res_paths = ensure_spicyentities_table_parts_cached(pub, "entity_resolution", cache_dir=cache_dir)
    redir_paths = (
        ensure_spicyentities_table_parts_cached(pub, "entity_redirects", cache_dir=cache_dir)
        if "entity_redirects" in pub.tables
        else ()
    )

    nodes_scan = _sql_parquet(nodes_path)
    topo_scan = _sql_parquet(topo_path)
    res_scan = _sql_parquet(res_paths) if res_paths else None
    redir_scan = _sql_parquet(redir_paths) if redir_paths else None

    with _open_hardened_duckdb((nodes_path, topo_path, *res_paths, *redir_paths)) as con:
        vocab = _read_topology_rel_type_vocab(con, topo_path, topo_scan=topo_scan)
        nodes_cols = _table_columns(con, nodes_scan)
        hub_class_expr = "hub_class" if "hub_class" in nodes_cols else "NULL"
        redir_has_audience = bool(redir_scan is not None and "audience" in _table_columns(con, redir_scan))

        # Resolve src/dst nodes in graph_nodes, falling back to 1-hop publishable redirect
        # via entity_resolution or entity_redirects (matching entity_dossier).
        def _resolve_graph_node(eid: str) -> tuple[str, tuple[Any, ...] | None]:
            row = con.execute(
                f"SELECT node_idx, entity_id, entity_kind, canonical_name, link_degree, strict_degree, "
                f"{hub_class_expr} AS hub_class "
                f"FROM {nodes_scan} WHERE entity_id = ? LIMIT 1",
                [eid],
            ).fetchone()
            if row is not None:
                return eid, row
            target: str | None = None
            if res_scan is not None:
                rrow = con.execute(
                    f"SELECT current_entity_id FROM {res_scan} "
                    "WHERE entity_id = ? AND resolution_status = 'redirected' "
                    "  AND current_entity_id IS NOT NULL AND audience = 'publishable' LIMIT 1",
                    [eid],
                ).fetchone()
                if rrow is not None and rrow[0]:
                    target = str(rrow[0])
            if target is None and redir_scan is not None and redir_has_audience:
                drow = con.execute(
                    f"SELECT current_id FROM {redir_scan} "
                    "WHERE superseded_id = ? AND current_id IS NOT NULL AND audience = 'publishable' LIMIT 1",
                    [eid],
                ).fetchone()
                if drow is not None and drow[0]:
                    target = str(drow[0])
            if not target:
                return eid, None
            trow = con.execute(
                f"SELECT node_idx, entity_id, entity_kind, canonical_name, link_degree, strict_degree, "
                f"{hub_class_expr} AS hub_class "
                f"FROM {nodes_scan} WHERE entity_id = ? LIMIT 1",
                [target],
            ).fetchone()
            return (target, trow) if trow is not None else (eid, None)

        resolved_src, src_row = _resolve_graph_node(req_src)
        resolved_dst, dst_row = _resolve_graph_node(req_dst)

        def _node_summary(row: tuple[Any, ...] | None, fallback_id: str) -> dict[str, Any] | None:
            if row is None:
                return None
            nidx, eid, ekind, cname, ldeg, sdeg = row[:6]
            hub_cls = row[6] if len(row) > 6 else None
            eid_str = str(eid)
            summary: dict[str, Any] = {
                "node_idx": int(nidx),
                "entity_id": eid_str,
                "entity_kind": _node_kind_label(ekind, eid_str),
                "identity_tier": _identity_tier(eid_str),
                "canonical_name": str(cname) if cname is not None else "",
                "link_degree": int(ldeg),
                "strict_degree": int(sdeg),
                "degree": int(ldeg if include_assumed_open else sdeg),
            }
            if hub_cls is not None:
                summary["hub_class"] = str(hub_cls) if isinstance(hub_cls, str) else hub_cls
            return summary

        src_summary = _node_summary(src_row, resolved_src)
        dst_summary = _node_summary(dst_row, resolved_dst)

        allowed_rel_type_ids: list[int] | None = None
        if families is not None:
            allowed_rel_type_ids = [idx for idx, pred in enumerate(vocab) if predicate_in_families(pred, families)]

        raw_paths: list[tuple[Any, ...]] = []
        if src_row is not None and dst_row is not None:
            s_idx = int(src_row[0])
            t_idx = int(dst_row[0])
            flag_filter = (
                "((CAST(flags AS UINTEGER) & 32) <> 0 "
                "AND (CAST(flags AS UINTEGER) & 16) = 0 "
                "AND (CAST(flags AS UINTEGER) & 8) = 0 "
                "AND (CAST(flags AS UINTEGER) & 4) = 0 "
                "AND (CAST(flags AS UINTEGER) & 128) = 0)"
                if include_assumed_open
                else "((CAST(flags AS UINTEGER) & 64) <> 0 "
                "AND (CAST(flags AS UINTEGER) & 16) = 0 "
                "AND (CAST(flags AS UINTEGER) & 8) = 0 "
                "AND (CAST(flags AS UINTEGER) & 4) = 0 "
                "AND (CAST(flags AS UINTEGER) & 128) = 0)"
            )
            rel_filter_sql = ""
            rel_params: list[Any] = []
            if allowed_rel_type_ids is not None:
                if allowed_rel_type_ids:
                    rel_ph = ", ".join("?" for _ in allowed_rel_type_ids)
                    rel_filter_sql = f" AND rel_type_id IN ({rel_ph})"
                    rel_params = list(allowed_rel_type_ids)
                else:
                    rel_filter_sql = " AND FALSE"

            deg_col = "link_degree" if include_assumed_open else "strict_degree"
            fwd_depth_limit = hops_limit // 2
            bwd_depth_limit = hops_limit - fwd_depth_limit

            # Exact port of spicyentities/sql/six_degrees.sql Two-Tier Progressive Hub-Capped BiBFS.
            bibfs_sql = f"""
            WITH RECURSIVE
            deg AS (
                SELECT node_idx, {deg_col} AS d
                FROM {nodes_scan}
            ),
            undirected AS (
                SELECT u, v, edge_idx, rel_type_id, dir
                FROM (
                    SELECT src_idx AS u, dst_idx AS v, edge_idx, rel_type_id, 1::TINYINT AS dir
                    FROM {topo_scan}
                    WHERE {flag_filter}{rel_filter_sql}
                    UNION ALL
                    SELECT dst_idx AS u, src_idx AS v, edge_idx, rel_type_id, -1::TINYINT AS dir
                    FROM {topo_scan}
                    WHERE {flag_filter}{rel_filter_sql}
                )
                WHERE u <> v
                QUALIFY row_number() OVER (PARTITION BY u, v ORDER BY edge_idx ASC) = 1
            ),
            tiers(tier, hub_cap) AS (VALUES (1, ?::INT), (2, ?::INT)),
            fwd(tier, hub_cap, node, target_node, depth, path_nodes, path_edges, path_dirs, hub_cost) AS (
                SELECT t.tier, t.hub_cap, ?::INT, ?::INT, 0, [?::INT], []::INT[], []::TINYINT[], 0.0::DOUBLE
                FROM tiers t
                UNION ALL
                SELECT f.tier, f.hub_cap, a.v, f.target_node, f.depth + 1,
                       list_append(f.path_nodes, a.v),
                       list_append(f.path_edges, a.edge_idx),
                       list_append(f.path_dirs, a.dir),
                       f.hub_cost + CASE WHEN f.depth > 0 THEN log2(greatest(du.d, 2)) ELSE 0.0 END
                FROM fwd f
                JOIN deg du ON du.node_idx = f.node
                JOIN undirected a ON a.u = f.node
                WHERE f.depth < ?::INT
                  AND f.node <> f.target_node
                  AND (f.depth = 0 OR du.d <= f.hub_cap)
                  AND NOT list_contains(f.path_nodes, a.v)
            ),
            bwd(tier, hub_cap, node, source_node, depth, path_nodes, path_edges, path_dirs, hub_cost) AS (
                SELECT t.tier, t.hub_cap, ?::INT, ?::INT, 0, [?::INT], []::INT[], []::TINYINT[], 0.0::DOUBLE
                FROM tiers t
                UNION ALL
                SELECT b.tier, b.hub_cap, a.v, b.source_node, b.depth + 1,
                       list_append(b.path_nodes, a.v),
                       list_append(b.path_edges, a.edge_idx),
                       list_append(b.path_dirs, (-a.dir)::TINYINT),
                       b.hub_cost + CASE WHEN b.depth > 0 THEN log2(greatest(du.d, 2)) ELSE 0.0 END
                FROM bwd b
                JOIN deg du ON du.node_idx = b.node
                JOIN undirected a ON a.u = b.node
                WHERE b.depth < ?::INT
                  AND b.node <> b.source_node
                  AND (b.depth = 0 OR du.d <= b.hub_cap)
                  AND NOT list_contains(b.path_nodes, a.v)
            ),
            meets AS (
                SELECT
                    f.tier,
                    f.depth + b.depth AS hops,
                    f.hub_cost + b.hub_cost
                        + CASE WHEN f.depth > 0 AND b.depth > 0 THEN log2(greatest(dm.d, 2)) ELSE 0.0 END AS path_weight,
                    list_concat(f.path_nodes, list_reverse(b.path_nodes)[2:]) AS node_indices,
                    list_concat(f.path_edges, list_reverse(b.path_edges)) AS edge_indices,
                    list_concat(f.path_dirs, list_reverse(b.path_dirs)) AS edge_dirs
                FROM fwd f
                JOIN bwd b ON b.tier = f.tier AND b.node = f.node
                JOIN deg dm ON dm.node_idx = f.node
                WHERE f.depth + b.depth <= ?::INT
                  AND (f.depth = 0 OR b.depth = 0 OR dm.d <= f.hub_cap)
                  AND len(list_intersect(f.path_nodes[:-2], b.path_nodes[:-2])) = 0
            ),
            best_tier AS (SELECT min(tier) AS chosen_tier FROM meets)
            SELECT tier, hops, path_weight, node_indices, edge_indices, edge_dirs
            FROM meets, best_tier
            WHERE tier = chosen_tier
            QUALIFY row_number() OVER (PARTITION BY node_indices ORDER BY edge_indices ASC) = 1
            ORDER BY hops ASC, round(path_weight, 12) ASC, node_indices ASC
            LIMIT ?::INT
            """
            params = [
                *rel_params,
                *rel_params,
                t1_cap,
                t2_cap,
                s_idx,
                t_idx,
                s_idx,
                fwd_depth_limit,
                t_idx,
                s_idx,
                t_idx,
                bwd_depth_limit,
                hops_limit,
                paths_limit,
            ]
            raw_paths = con.execute(bibfs_sql, params).fetchall()

        needed_nodes: set[int] = set()
        needed_edges: set[int] = set()
        for _tier, _hops, _weight, n_indices, e_indices, _e_dirs in raw_paths:
            needed_nodes.update(int(x) for x in (n_indices or ()))
            needed_edges.update(int(x) for x in (e_indices or ()))

        node_map: dict[int, dict[str, Any]] = {}
        if needed_nodes:
            n_list = sorted(needed_nodes)
            n_ph = ", ".join("?" for _ in n_list)
            for nrow in con.execute(
                f"SELECT node_idx, entity_id, entity_kind, canonical_name, link_degree, strict_degree, "
                f"{hub_class_expr} AS hub_class "
                f"FROM {nodes_scan} WHERE node_idx IN ({n_ph})",
                n_list,
            ).fetchall():
                summary = _node_summary(nrow, str(nrow[1]))
                assert summary is not None
                node_map[int(nrow[0])] = summary

        edge_map: dict[int, dict[str, Any]] = {}
        touched_rel_types: set[str] = set()
        if needed_edges:
            e_list = sorted(needed_edges)
            e_ph = ", ".join("?" for _ in e_list)
            for erow in con.execute(
                f"SELECT edge_idx, src_idx, dst_idx, rel_type_id, flags, "
                f"       CAST(valid_from AS VARCHAR), CAST(valid_through AS VARCHAR), episode_count "
                f"FROM {topo_scan} WHERE edge_idx IN ({e_ph})",
                e_list,
            ).fetchall():
                eidx, esrc, edst, rtid, flags_val, vfrom, vthru, ep_cnt = erow
                rtid_int = int(rtid)
                pred = vocab[rtid_int] if 0 <= rtid_int < len(vocab) else f"rel_type_{rtid_int}"
                flags_int = int(flags_val)
                touched_rel_types.add(pred)
                edge_map[int(eidx)] = {
                    "edge_idx": int(eidx),
                    "src_idx": int(esrc),
                    "dst_idx": int(edst),
                    "relationship_type": pred,
                    "relationship_family": classify_relationship_family(pred),
                    "flags": flags_int,
                    "valid_from": _to_iso_date(vfrom),
                    "valid_through": _to_iso_date(vthru),
                    "episode_count": int(ep_cnt),
                    "is_current": bool(flags_int & 1),
                    "assumed_open": bool(flags_int & 2),
                    "certainty": "assumed_open" if (flags_int & 2) else "verified_current",
                }

    # Enrich returned hop edges with projected_relationships details + verbatim episode locators.
    # Strictly filter to current, non-conflicted edges (and match assumed_open certainty per hop)
    # so historical or conflicted rows on the same (subject, object, relationship_type) never leak.
    hop_evidence: dict[tuple[str, str, str, bool], dict[str, Any]] = {}
    all_locators: set[str] = set()
    used_tables: list[str] = []
    if edge_map and touched_rel_types:
        rel_paths = ensure_spicyentities_table_parts_cached(
            pub,
            "projected_relationships",
            partition_filter={"relationship_type": touched_rel_types},
            cache_dir=cache_dir,
        )
        ep_paths: tuple[Path, ...] = ()
        if "relationship_episodes" in pub.tables:
            ep_paths = ensure_spicyentities_table_parts_cached(
                pub,
                "relationship_episodes",
                partition_filter={"relationship_type": touched_rel_types},
                cache_dir=cache_dir,
            )
        if rel_paths:
            used_tables.append("projected_relationships")
            if ep_paths:
                used_tables.append("relationship_episodes")
            endpoint_ids = sorted(
                {node_map[e["src_idx"]]["entity_id"] for e in edge_map.values() if e["src_idx"] in node_map}
                | {node_map[e["dst_idx"]]["entity_id"] for e in edge_map.values() if e["dst_idx"] in node_map}
            )
            rt_sorted = sorted(touched_rel_types)
            if endpoint_ids:
                with _open_hardened_duckdb((*rel_paths, *ep_paths)) as con:
                    rel_scan = _relationship_scan(rel_paths)
                    ep_ph = ", ".join("?" for _ in endpoint_ids)
                    rt_ph = ", ".join("?" for _ in rt_sorted)
                    assumed_clause = "" if include_assumed_open else " AND COALESCE(assumed_open, FALSE) = FALSE"
                    rel_rows = con.execute(
                        f"""
                        SELECT relationship_key, relationship_type, subject_entity_id, object_entity_id,
                               role_detail, asserted_by, episode_count, episode_evidence,
                               COALESCE(assumed_open, FALSE) AS assumed_open
                        FROM {rel_scan}
                        WHERE audience = 'publishable'
                          AND COALESCE(is_current, FALSE) = TRUE
                          AND COALESCE(conflict, FALSE) = FALSE{assumed_clause}
                          AND relationship_type IN ({rt_ph})
                          AND subject_entity_id IN ({ep_ph})
                          AND object_entity_id IN ({ep_ph})
                        ORDER BY relationship_key ASC
                        """,
                        [*rt_sorted, *endpoint_ids, *endpoint_ids],
                    ).fetchall()
                    rkeys_all: set[str] = set()
                    grouped_rels: dict[tuple[str, str, str, bool], list[tuple[Any, ...]]] = defaultdict(list)
                    for rrow in rel_rows:
                        rk = str(rrow[0])
                        rkeys_all.add(rk)
                        grouped_rels[(str(rrow[2]), str(rrow[3]), str(rrow[1]), bool(rrow[8]))].append(rrow)
                    locs_by_rkey = _fetch_episode_locators_duckdb(con, ep_paths, rkeys_all)

                    for hop_key, rows_for_hop in grouped_rels.items():
                        rkeys: list[str] = []
                        locs: set[str] = set()
                        role_detail: str | None = None
                        asserted_by: str | None = None
                        for rk, _rt, _sid, _oid, rdet, ab, ecnt, eev, _aopen in rows_for_hop:
                            rk_str = str(rk)
                            rkeys.append(rk_str)
                            if role_detail is None and rdet is not None:
                                role_detail = str(rdet)
                            if asserted_by is None and ab is not None:
                                asserted_by = str(ab)
                            locs.update(locs_by_rkey.get(rk_str, ()))
                            locs.update(_extract_episode_evidence_locators(eev, ecnt))
                        hop_evidence[hop_key] = {
                            "relationship_keys": sorted(set(rkeys)),
                            "role_detail": role_detail,
                            "asserted_by": asserted_by,
                            "locators": sorted(locs),
                        }

    paths_out: list[dict[str, Any]] = []
    chosen_tier: int | None = None
    for rank, (tier_val, hops_val, weight_val, n_indices, e_indices, e_dirs) in enumerate(raw_paths, start=1):
        tier_int = int(tier_val)
        if chosen_tier is None:
            chosen_tier = tier_int
        path_nodes_out = [node_map[int(ni)] for ni in (n_indices or ()) if int(ni) in node_map]
        path_edges_out: list[dict[str, Any]] = []
        for eidx_raw, edir_raw in zip(e_indices or (), e_dirs or (), strict=True):
            edata = edge_map[int(eidx_raw)]
            subj = node_map.get(edata["src_idx"])
            obj = node_map.get(edata["dst_idx"])
            subj_id = subj["entity_id"] if subj else ""
            obj_id = obj["entity_id"] if obj else ""
            ev = hop_evidence.get((subj_id, obj_id, edata["relationship_type"], edata["assumed_open"]), {})
            hop_locs = list(ev.get("locators") or ())
            all_locators.update(hop_locs)
            path_edges_out.append(
                {
                    "edge_idx": edata["edge_idx"],
                    "direction": "outgoing" if int(edir_raw) >= 0 else "incoming",
                    "relationship_type": edata["relationship_type"],
                    "relationship_family": edata["relationship_family"],
                    "subject_entity_id": subj_id,
                    "subject_name": subj["canonical_name"] if subj else None,
                    "object_entity_id": obj_id,
                    "object_name": obj["canonical_name"] if obj else None,
                    "role_detail": ev.get("role_detail"),
                    "valid_from": edata["valid_from"],
                    "valid_through": edata["valid_through"],
                    "is_current": edata["is_current"],
                    "assumed_open": edata["assumed_open"],
                    "certainty": edata["certainty"],
                    "asserted_by": ev.get("asserted_by"),
                    "episode_count": edata["episode_count"],
                    "relationship_keys": list(ev.get("relationship_keys") or ()),
                    "locators": hop_locs,
                }
            )
        paths_out.append(
            {
                "rank": rank,
                "tier": tier_int,
                "hops": int(hops_val),
                "path_weight": round(float(weight_val), 6),
                "nodes": path_nodes_out,
                "edges": path_edges_out,
            }
        )

    hub_cap_used = (t1_cap if chosen_tier == 1 else t2_cap) if chosen_tier is not None else None
    if shard_label == "active" and pub.graph_artifacts.active is not None:
        nodes_pin = pub.graph_artifacts.active.nodes
        topo_pin = pub.graph_artifacts.active.topology
    else:
        nodes_pin = pub.graph_artifacts.nodes
        topo_pin = (
            pub.graph_artifacts.family_shards[shard_label]
            if shard_label != "full" and shard_label in pub.graph_artifacts.family_shards
            else pub.graph_artifacts.topology
        )
    provenance = pub.provenance(used_tables)
    provenance["graph_artifacts"] = {
        "shard": shard_label,
        "nodes": {
            "path": nodes_pin.path,
            "sha256": nodes_pin.sha256,
            "rows": nodes_pin.rows,
        },
        "topology": {
            "path": topo_pin.path,
            "sha256": topo_pin.sha256,
            "rows": topo_pin.rows,
        },
    }

    return {
        "status": "ok",
        "schema_version": SIX_DEGREES_SCHEMA_VERSION,
        "found": bool(paths_out),
        "requested_src_entity_id": req_src,
        "requested_dst_entity_id": req_dst,
        "src_entity": src_summary,
        "dst_entity": dst_summary,
        "filters": {
            "src_entity_id": resolved_src,
            "dst_entity_id": resolved_dst,
            "max_hops": hops_limit,
            "relationship_families": list(families) if families is not None else None,
            "include_assumed_open": include_assumed_open,
            "tier1_hub_cap": t1_cap,
            "tier2_hub_cap": t2_cap,
            "max_paths": paths_limit,
        },
        "tier_used": chosen_tier,
        "hub_cap_used": hub_cap_used,
        "path_count": len(paths_out),
        "paths": paths_out,
        "locators": sorted(all_locators),
        "privacy": pub.privacy_metadata(),
        "provenance": provenance,
    }


# ---------------------------------------------------------------------------
# Tool 2: entity_dossier (pure-DuckDB port of spicyentities.dossier.v1 + derived UC)
# ---------------------------------------------------------------------------


def _empty_dossier(
    *,
    requested_entity_id: str,
    pub: SpicyEntitiesPublication,
    as_of_iso: str | None,
    resolution_status: str = "not_found",
) -> dict[str, Any]:
    return {
        "status": "ok",
        "schema_version": DOSSIER_SCHEMA_VERSION,
        "found": False,
        "requested_entity_id": requested_entity_id,
        "resolved_entity_id": None,
        "entity_kind": None,
        "identity_tier": None,
        "as_of": as_of_iso,
        "entity": None,
        "resolution": {
            "resolution_status": resolution_status,
            "redirected_from": [],
            "split_successors": [],
        },
        "crosswalk": {},
        "identifiers": [],
        "labels": [],
        "judgements": [],
        "ownership_tree": {"parents": [], "subsidiaries": []},
        "derived_ultimate_controller": None,
        "leadership_and_roles": [],
        "lobbying_and_fara": [],
        "sanctions_and_exclusions": [],
        "other_relationships": [],
        "lifecycle_events": [],
        "locators": [],
        "privacy": pub.privacy_metadata(),
        "provenance": pub.provenance(("entity_resolution",)),
    }


def _filter_publishable_ids_duckdb(
    con: duckdb.DuckDBPyConnection,
    *,
    res_scan: str | None,
    orgs_scan: str | None,
    people_scan: str | None,
    gov_scan: str | None,
    candidate_ids: Sequence[str],
) -> set[str]:
    unique = sorted({cid for cid in candidate_ids if cid})
    if not unique:
        return set()
    ph = ", ".join("?" for _ in unique)
    if res_scan is not None:
        rows = con.execute(
            f"SELECT entity_id FROM {res_scan} WHERE entity_id IN ({ph}) AND audience = 'publishable'",
            unique,
        ).fetchall()
        return {str(r[0]) for r in rows}
    verified: set[str] = set()
    for scan, col in ((orgs_scan, "org_id"), (people_scan, "person_id"), (gov_scan, "gov_unit_id")):
        if scan is None:
            continue
        rows = con.execute(
            f"SELECT {col} FROM {scan} WHERE {col} IN ({ph}) AND audience = 'publishable'",
            unique,
        ).fetchall()
        verified.update(str(r[0]) for r in rows)
    return verified


def _fetch_publishable_summary_map_duckdb(
    con: duckdb.DuckDBPyConnection,
    *,
    orgs_scan: str | None,
    people_scan: str | None,
    gov_scan: str | None,
    entity_ids_by_kind: Mapping[str, set[str]],
) -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    org_ids = sorted(entity_ids_by_kind.get("organization", set()))
    if org_ids and orgs_scan is not None:
        ph = ", ".join("?" for _ in org_ids)
        for org_id, cname, okind, status in con.execute(
            f"SELECT org_id, canonical_name, org_kind, status FROM {orgs_scan} "
            f"WHERE org_id IN ({ph}) AND audience = 'publishable'",
            org_ids,
        ).fetchall():
            eid = str(org_id)
            out[eid] = {
                "entity_id": eid,
                "entity_kind": "organization",
                "identity_tier": _identity_tier(eid),
                "canonical_name": cname,
                "role_or_kind": okind,
                "status": status,
            }

    person_ids = sorted(entity_ids_by_kind.get("person", set()))
    if person_ids and people_scan is not None:
        ph = ", ".join("?" for _ in person_ids)
        for pid, cname, prole, status in con.execute(
            f"SELECT person_id, canonical_name, primary_role, status FROM {people_scan} "
            f"WHERE person_id IN ({ph}) AND audience = 'publishable'",
            person_ids,
        ).fetchall():
            eid = str(pid)
            out[eid] = {
                "entity_id": eid,
                "entity_kind": "person",
                "identity_tier": _identity_tier(eid),
                "canonical_name": cname,
                "role_or_kind": prole,
                "status": status,
            }

    gov_ids = sorted(entity_ids_by_kind.get("gov_unit", set()))
    if gov_ids and gov_scan is not None:
        ph = ", ".join("?" for _ in gov_ids)
        for gid, cname, ukind in con.execute(
            f"SELECT gov_unit_id, canonical_name, unit_kind FROM {gov_scan} "
            f"WHERE gov_unit_id IN ({ph}) AND audience = 'publishable'",
            gov_ids,
        ).fetchall():
            eid = str(gid)
            out[eid] = {
                "entity_id": eid,
                "entity_kind": "gov_unit",
                "identity_tier": _identity_tier(eid),
                "canonical_name": cname,
                "role_or_kind": ukind,
                "status": "active",
            }
    return out


def _infer_kind_for_id(entity_id: str) -> str:
    if entity_id.startswith(("person:", "ref_person:")):
        return "person"
    if entity_id.startswith("gov_unit:"):
        return "gov_unit"
    return "organization"


_MAX_RESOLVER_ORG_KIND_PROBES = 200
DEFAULT_RESOLVER_COLD_WAIT_SECONDS = 2.0


_RANGE_WORKER_MEMORY_LIMIT = "128MB"


def _resolver_timeout(default: float = 1.0) -> float:
    return remaining_timeout(default)


def _resolver_cold_wait_seconds() -> float:
    raw = os.environ.get("SPICYENTITIES_RESOLVER_COLD_WAIT_SECONDS", "").strip()
    if not raw:
        return DEFAULT_RESOLVER_COLD_WAIT_SECONDS
    try:
        val = float(raw)
    except ValueError:
        return 0.0
    if not math.isfinite(val) or val <= 0:
        return 0.0
    return val


def _resolver_is_preparing(resolver: Any) -> bool:
    if resolver is None or not callable(getattr(resolver, "wait_ready", None)):
        return False
    is_prep = getattr(resolver, "is_preparing", None)
    if is_prep is not None:
        return bool(is_prep)
    return not bool(getattr(resolver, "is_ready", True))


def _wait_for_resolver_if_preparing(
    resolver: Any,
    timeout_seconds: float,
    *,
    cancel: threading.Event | None = None,
) -> bool:
    """Wait briefly for active background resolver hydration; never blocks when idle, failed, or disabled."""
    if cancel is not None and cancel.is_set():
        return bool(getattr(resolver, "is_ready", False))
    if (
        isinstance(timeout_seconds, bool)
        or not isinstance(timeout_seconds, (int, float))
        or not math.isfinite(timeout_seconds)
        or timeout_seconds <= 0
        or not _resolver_is_preparing(resolver)
    ):
        return bool(getattr(resolver, "is_ready", False))
    wait_fn = getattr(resolver, "wait_ready", None)
    if not callable(wait_fn):
        return False
    budget = remaining_timeout(timeout_seconds)
    try:
        sig = inspect.signature(wait_fn)
        accepts_cancel = "cancel" in sig.parameters or any(
            p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()
        )
    except (TypeError, ValueError):
        accepts_cancel = False
    try:
        if accepts_cancel:
            return bool(wait_fn(budget, cancel=cancel))
        return bool(wait_fn(budget))
    except (SpicyEntitiesAudienceError, TimeoutError):
        raise
    except Exception:
        return False


def _is_resolver_unavailable_reply(reply: Any) -> bool:
    return not isinstance(reply, Mapping) or reply.get("status") == "unavailable"


def _resolver_matches_publication(reply: Mapping[str, Any], pub: SpicyEntitiesPublication) -> bool:
    rid = reply.get("release_id")
    return isinstance(rid, str) and bool(rid.strip()) and rid.strip() == pub.release_id


def _assert_resolver_publishable_audience(obj: Mapping[str, Any]) -> None:
    if "audience" in obj and obj["audience"] is not None and obj["audience"] != REQUIRED_AUDIENCE:
        raise SpicyEntitiesAudienceError(
            f"Refusing non-publishable resolver result (audience={obj['audience']!r})."
        )


def _probe_resolver_entity_hint(
    resolver: Any,
    entity_id: str,
    pub: SpicyEntitiesPublication,
) -> tuple[str | None, str | None, str | None]:
    """Return ``(entity_kind, org_kind, current_entity_id)`` from a hydrated resolver as a pruning hint."""
    if resolver is None:
        return None, None, None
    resolve_fn = getattr(resolver, "resolve", None)
    if not callable(resolve_fn):
        return None, None, None
    try:
        reply = resolve_fn(
            source_system="entity_id",
            source_identifier=entity_id,
            limit=1,
            timeout=_resolver_timeout(1.0),
        )
    except (SpicyEntitiesAudienceError, TimeoutError):
        raise
    except Exception:
        return None, None, None
    if _is_resolver_unavailable_reply(reply) or not _resolver_matches_publication(reply, pub):
        return None, None, None
    _assert_resolver_publishable_audience(reply)
    if reply.get("verdict") != "MATCH":
        return None, None, None
    curr_id = str(reply.get("current_entity_id") or entity_id).strip()
    if curr_id and curr_id != entity_id:
        try:
            target_reply = resolve_fn(
                source_system="entity_id",
                source_identifier=curr_id,
                limit=1,
                timeout=_resolver_timeout(1.0),
            )
        except (SpicyEntitiesAudienceError, TimeoutError):
            raise
        except Exception:
            target_reply = None
        if (
            target_reply is not None
            and not _is_resolver_unavailable_reply(target_reply)
            and _resolver_matches_publication(target_reply, pub)
        ):
            _assert_resolver_publishable_audience(target_reply)
            if target_reply.get("verdict") == "MATCH":
                reply = target_reply
                curr_id = str(reply.get("current_entity_id") or curr_id).strip()
    ekind = reply.get("entity_kind")
    okind = reply.get("org_kind")
    return (
        str(ekind).strip() if isinstance(ekind, str) and ekind.strip() else None,
        str(okind).strip() if isinstance(okind, str) and okind.strip() else None,
        curr_id or None,
    )


def _probe_resolver_org_kinds(
    resolver: Any,
    org_ids: Collection[str],
    pub: SpicyEntitiesPublication,
) -> dict[str, str] | None:
    """Resolve ``org_kind`` for every org ID in ``org_ids`` via a hydrated resolver, or None if incomplete."""
    unique = sorted({oid for oid in org_ids if oid})
    if not unique or resolver is None or len(unique) > _MAX_RESOLVER_ORG_KIND_PROBES:
        return None
    resolve_fn = getattr(resolver, "resolve", None)
    if not callable(resolve_fn):
        return None
    out: dict[str, str] = {}
    for oid in unique:
        ekind, okind, _ = _probe_resolver_entity_hint(resolver, oid, pub)
        if ekind != "organization" or not okind:
            return None
        out[oid] = okind
    return out


def _relationship_scan_expr(source_scan: str) -> str:
    return (
        f"(SELECT * FROM {source_scan} UNION ALL BY NAME "
        "SELECT NULL::VARCHAR AS date_precision, NULL::VARCHAR AS episode_evidence WHERE FALSE)"
    )


def _read_table_with_strategy(
    pub: SpicyEntitiesPublication,
    table_name: str,
    *,
    partition_filter: Mapping[str, str | Iterable[str]] | None = None,
    cache_dir: Path | str | None,
    use_range: bool,
    allow_loopback_http: bool | None,
    query_fn: Callable[[duckdb.DuckDBPyConnection, str], _T],
) -> tuple[bool, _T | None]:
    """Query verified parts of ``table_name`` via local cache (if present or range off) or allowlisted HTTP Range.

    Returns ``(queried_any_part, result)``.
    """
    if pub.privacy_audit.get("passed") is not True:
        raise SpicyEntitiesAudienceError("Refusing SpicyEntities publication whose privacyAudit did not pass.")
    pin = pub.tables.get(table_name)
    if pin is None:
        return False, None
    if pin.audience != REQUIRED_AUDIENCE:
        raise SpicyEntitiesAudienceError(
            f"Refusing non-publishable SpicyEntities table {table_name!r} (audience={pin.audience!r})."
        )
    if use_range:
        cached = _cached_table_parts_if_present(
            pub, table_name, partition_filter=partition_filter, cache_dir=cache_dir
        )
        if cached is not None:
            if not cached:
                return False, None
            with _open_hardened_duckdb(cached) as con:
                return True, query_fn(con, _sql_parquet(cached))
        parts = select_table_parts(pub, table_name, partition_filter=partition_filter)
        if not parts:
            return False, None
        urls = [part.url for part in parts]
        expected_sizes = {part.url: part.size for part in parts}
        with _open_range_duckdb(
            urls,
            expected_sizes=expected_sizes,
            lock_sha256=pub.lock_sha256,
            allow_loopback_http=allow_loopback_http,
            memory_limit=_RANGE_WORKER_MEMORY_LIMIT,
            threads=1,
        ) as con:
            return True, query_fn(con, _sql_parquet_urls(urls))
    paths = ensure_spicyentities_table_parts_cached(
        pub, table_name, partition_filter=partition_filter, cache_dir=cache_dir
    )
    if not paths:
        return False, None
    with _open_hardened_duckdb(paths) as con:
        return True, query_fn(con, _sql_parquet(paths))


def _validate_derived_uc_row(row: tuple[Any, ...] | None) -> tuple[Any, ...] | None:
    """Enforce row-level ``derived_ultimate_controllers`` invariants on Range reads."""
    if row is None:
        return None
    subj_id, uc_id, basis, method_ver, _alpha, _share, ctrl_status, _hops, _cyc, _wn, conduits, supp, _as_of, aud = row
    if aud != REQUIRED_AUDIENCE:
        raise SpicyEntitiesAudienceError(
            f"Refusing derived_ultimate_controllers row with audience={aud!r}."
        )
    if basis != "derived":
        raise SpicyEntitiesIntegrityError(
            f"Refusing derived_ultimate_controllers row with assertion_basis={basis!r}."
        )
    if not isinstance(method_ver, str) or not method_ver.strip():
        raise SpicyEntitiesIntegrityError("Refusing derived_ultimate_controllers row with empty method_version.")
    if ctrl_status not in DERIVED_ULTIMATE_CONTROLLERS_STATUSES:
        raise SpicyEntitiesIntegrityError(
            f"Refusing derived_ultimate_controllers row with invalid control_status={ctrl_status!r}."
        )
    if uc_id is not None and uc_id == subj_id:
        raise SpicyEntitiesIntegrityError("Refusing derived_ultimate_controllers self-controller row.")
    if conduits is None or supp is None:
        raise SpicyEntitiesIntegrityError("Refusing derived_ultimate_controllers row with NULL list fields.")
    if subj_id in conduits:
        raise SpicyEntitiesIntegrityError("Refusing derived_ultimate_controllers self-conduit row.")
    if uc_id is not None and len(supp) == 0:
        raise SpicyEntitiesIntegrityError("Refusing derived_ultimate_controllers row with empty supporting_relationship_keys.")
    return row


def _read_derived_uc_with_strategy(
    pub: SpicyEntitiesPublication,
    *,
    cache_dir: Path | str | None,
    use_range: bool,
    allow_loopback_http: bool | None,
    resolved_id: str,
) -> tuple[Any, ...] | None:
    if pub.privacy_audit.get("passed") is not True:
        raise SpicyEntitiesAudienceError("Refusing SpicyEntities publication whose privacyAudit did not pass.")
    pin = pub.derived_tables.get("ultimate_controllers")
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
    sql_template = """
        SELECT subject_entity_id, ultimate_controller_entity_id, assertion_basis,
               method_version, alpha_threshold, integrated_ownership_share,
               control_status, hop_count, crossed_cycle_scc, weights_normalized,
               conduit_entity_ids, supporting_relationship_keys, CAST(as_of AS VARCHAR), audience
        FROM {scan}
        WHERE subject_entity_id = ?
          AND assertion_basis = 'derived'
          AND audience = 'publishable'
        LIMIT 1
    """
    if use_range:
        cached = _cached_derived_uc_if_present(pub, cache_dir=cache_dir)
        if cached is not None:
            with _open_hardened_duckdb((cached,)) as con:
                return _validate_derived_uc_row(
                    con.execute(sql_template.format(scan=_sql_parquet(cached)), [resolved_id]).fetchone()
                )
        with _open_range_duckdb(
            (pin.url,),
            expected_sizes={pin.url: pin.size},
            lock_sha256=pub.lock_sha256,
            allow_loopback_http=allow_loopback_http,
            memory_limit=_RANGE_WORKER_MEMORY_LIMIT,
            threads=1,
        ) as con:
            return _validate_derived_uc_row(
                con.execute(sql_template.format(scan=_sql_parquet_urls((pin.url,))), [resolved_id]).fetchone()
            )
    derived_uc_path = ensure_spicyentities_derived_table_cached(pub, "ultimate_controllers", cache_dir=cache_dir)
    if derived_uc_path is None:
        return None
    with _open_hardened_duckdb((derived_uc_path,)) as con:
        return con.execute(sql_template.format(scan=_sql_parquet(derived_uc_path)), [resolved_id]).fetchone()


_graph_mismatch_cache_lock = threading.Lock()
_graph_mismatch_cache: dict[str, frozenset[str] | None] = {}


def _clear_graph_mismatch_cache() -> None:
    with _graph_mismatch_cache_lock:
        _graph_mismatch_cache.clear()


register_cache_clear_hook(_clear_graph_mismatch_cache)


def _graph_topology_mismatched_rel_types(
    con: duckdb.DuckDBPyConnection,
    pub: SpicyEntitiesPublication,
    topo_scan: str,
    vocab: Sequence[str],
) -> frozenset[str] | None:
    """Return ``relationship_type`` values whose ``graph_topology`` row count differs from the manifest.

    Guarantees zero dropped self-loops (such as ``lobbies_for`` self-edges omitted from CSR topology)
    and zero dropped edges when a synthetic or lagged ``graph_topology`` misses partitions.
    Returns ``None`` if coverage cannot be verified safely (forcing an unpruned scan).
    """
    pr_pin = pub.tables.get("projected_relationships")
    if pr_pin is None or "relationship_type" not in pr_pin.partition_keys:
        return None
    pr_counts: dict[str, int] = defaultdict(int)
    for part in pr_pin.parts:
        rt = part.partition_values.get("relationship_type")
        if rt:
            pr_counts[rt] += int(part.rows)
    pr_sig = json.dumps(sorted(pr_counts.items()), separators=(",", ":"))
    cache_key = (
        f"{pub.lock_sha256}:{pub.graph_artifacts.topology.sha256}:{pr_sig}" if pub.graph_artifacts else ""
    )
    if cache_key:
        with _graph_mismatch_cache_lock:
            if cache_key in _graph_mismatch_cache:
                return _graph_mismatch_cache[cache_key]
    gt_counts: dict[str, int] = defaultdict(int)
    for rtid, cnt in con.execute(f"SELECT rel_type_id, COUNT(*) FROM {topo_scan} GROUP BY 1").fetchall():
        idx = int(rtid)
        if not (0 <= idx < len(vocab)):
            return None
        gt_counts[vocab[idx]] += int(cnt)
    mismatched: set[str] = set()
    for rt in set(pr_counts) | set(gt_counts):
        gt_cnt = gt_counts.get(rt, 0)
        pr_cnt = pr_counts.get(rt, 0)
        if gt_cnt > pr_cnt:
            return None
        if gt_cnt < pr_cnt:
            mismatched.add(rt)
    result = frozenset(rt for rt in mismatched if not is_forbidden_relationship_type(rt))
    if cache_key:
        with _graph_mismatch_cache_lock:
            if len(_graph_mismatch_cache) >= 32:
                _graph_mismatch_cache.clear()
            _graph_mismatch_cache[cache_key] = result
    return result


def _discover_rel_types_via_graph(
    pub: SpicyEntitiesPublication,
    entity_id: str,
    *,
    cache_dir: Path | str | None,
    use_range: bool,
    allow_loopback_http: bool | None,
) -> frozenset[str] | None:
    """Use ``graph_nodes`` + ``graph_topology`` to find exact ``relationship_type`` shards for ``entity_id``.

    Unions any ``relationship_type`` whose ``graph_topology`` count is smaller than its manifest
    ``projected_relationships`` row count (e.g. ``lobbies_for`` self-loops on live ``seed-v73``),
    so pruning never drops a single publishable relationship. Returns ``None`` when graph artifacts
    are absent, entity is absent from ``graph_nodes``, or caching graph artifacts would exceed the
    size of downloading ``projected_relationships`` itself.
    """
    ga = pub.graph_artifacts
    pr_pin = pub.tables.get("projected_relationships")
    if ga is None or pr_pin is None or "relationship_type" not in pr_pin.partition_keys:
        return None
    if pub.privacy_audit.get("passed") is not True:
        raise SpicyEntitiesAudienceError("Refusing SpicyEntities publication whose privacyAudit did not pass.")

    def _query_graph(
        con: duckdb.DuckDBPyConnection,
        nodes_scan: str,
        topo_scan: str,
        topo_kv_lit: str,
    ) -> frozenset[str] | None:
        kv_rows = con.execute(
            f"SELECT decode(value) FROM parquet_kv_metadata({topo_kv_lit}) "
            "WHERE decode(key) = 'spicyentities.rel_type_vocab' LIMIT 1"
        ).fetchall()
        if not kv_rows:
            return None
        try:
            vocab = json.loads(kv_rows[0][0])
        except (TypeError, json.JSONDecodeError) as exc:
            raise SpicyEntitiesIntegrityError(
                f"Malformed spicyentities.rel_type_vocab metadata in graph_topology: {exc}"
            ) from exc
        if not isinstance(vocab, list) or not all(isinstance(item, str) for item in vocab):
            raise SpicyEntitiesIntegrityError(
                "Expected JSON string list in spicyentities.rel_type_vocab metadata of graph_topology."
            )
        forbidden_vocab = [v for v in vocab if is_forbidden_relationship_type(v)]
        if forbidden_vocab:
            raise SpicyEntitiesAudienceError(
                f"Refusing graph_topology: statutorily forbidden predicate(s) in "
                f"'spicyentities.rel_type_vocab': {', '.join(forbidden_vocab)}."
            )
        mismatched = _graph_topology_mismatched_rel_types(con, pub, topo_scan, vocab)
        if mismatched is None:
            return None
        nrow = con.execute(
            f"SELECT node_idx FROM {nodes_scan} WHERE entity_id = ? LIMIT 1",
            [entity_id],
        ).fetchone()
        if nrow is None:
            return mismatched
        node_idx = int(nrow[0])
        rt_rows = con.execute(
            f"SELECT DISTINCT rel_type_id FROM {topo_scan} WHERE src_idx = ? OR dst_idx = ?",
            [node_idx, node_idx],
        ).fetchall()
        discovered: set[str] = set(mismatched)
        for (rtid,) in rt_rows:
            idx = int(rtid)
            if 0 <= idx < len(vocab):
                discovered.add(vocab[idx])
        return frozenset(discovered)

    cached_graph = _cached_graph_artifacts_if_present(pub, cache_dir=cache_dir)
    if cached_graph is not None:
        nodes_path, topo_path = cached_graph
        with _open_hardened_duckdb((nodes_path, topo_path)) as con:
            return _query_graph(
                con,
                _sql_parquet(nodes_path),
                _sql_parquet(topo_path),
                _sql_parquet_literal(topo_path),
            )
    if use_range:
        nodes_url = ga.nodes.url
        topo_url = ga.topology.url
        topo_lit = "'" + _escape_duckdb_glob(topo_url).replace("'", "''") + "'"
        with _open_range_duckdb(
            (nodes_url, topo_url),
            expected_sizes={nodes_url: ga.nodes.size, topo_url: ga.topology.size},
            lock_sha256=pub.lock_sha256,
            allow_loopback_http=allow_loopback_http,
            memory_limit=_RANGE_WORKER_MEMORY_LIMIT,
            threads=1,
        ) as con:
            return _query_graph(
                con,
                _sql_parquet_urls((nodes_url,)),
                _sql_parquet_urls((topo_url,)),
                topo_lit,
            )
    if ga.nodes.size + ga.topology.size >= pr_pin.size:
        return None
    nodes_path, topo_path, _ = ensure_spicyentities_graph_artifacts_cached(pub, cache_dir=cache_dir)
    with _open_hardened_duckdb((nodes_path, topo_path)) as con:
        return _query_graph(
            con,
            _sql_parquet(nodes_path),
            _sql_parquet(topo_path),
            _sql_parquet_literal(topo_path),
        )


def query_entity_dossier(
    *,
    entity_id: str,
    as_of: str | None = None,
    include_assumed_open: bool = False,
    include_historical: bool = False,
    max_relationships_per_type: int = 50,
    max_ownership_depth: int = 5,
    expected_lock_sha256: str | None = None,
    pointer_url: str | None = None,
    cache_dir: Path | str | None = None,
    allow_loopback_http: bool | None = None,
    resolver: Any | None = None,
    enable_http_range: bool | None = None,
    _publication: SpicyEntitiesPublication | None = None,
) -> dict[str, Any]:
    """Assemble a complete publishable ``spicyentities.dossier.v1`` record using DuckDB only."""
    requested_id = normalize_entity_id(entity_id)
    explicit_as_of = normalize_iso_date(as_of)
    if not isinstance(include_assumed_open, bool):
        raise ValueError("Invalid include_assumed_open; expected a boolean.")
    if not isinstance(include_historical, bool):
        raise ValueError("Invalid include_historical; expected a boolean.")
    max_per_type = _validate_int_range(max_relationships_per_type, name="max_relationships_per_type", lo=1, hi=200)
    ownership_depth = _validate_int_range(max_ownership_depth, name="max_ownership_depth", lo=0, hi=8)

    pub = (
        _publication
        if _publication is not None
        else load_spicyentities_publication(
            pointer_url=pointer_url,
            allow_loopback_http=allow_loopback_http,
            expected_lock_sha256=expected_lock_sha256,
        )
    )
    if pub.privacy_audit.get("passed") is not True:
        raise SpicyEntitiesAudienceError("Refusing SpicyEntities publication whose privacyAudit did not pass.")

    use_range = http_range_enabled(
        pub,
        enable_http_range=enable_http_range,
        allow_loopback_http=allow_loopback_http,
    )
    wait_state: dict[str, bool] = {"waited": False}
    try:
        return _query_entity_dossier_impl(
            pub=pub,
            requested_id=requested_id,
            explicit_as_of=explicit_as_of,
            include_assumed_open=include_assumed_open,
            include_historical=include_historical,
            max_per_type=max_per_type,
            ownership_depth=ownership_depth,
            cache_dir=cache_dir,
            allow_loopback_http=allow_loopback_http,
            resolver=resolver,
            use_range=use_range,
            _wait_state=wait_state,
        )
    except SpicyEntitiesUnavailableError:
        if not use_range:
            raise
        return _query_entity_dossier_impl(
            pub=pub,
            requested_id=requested_id,
            explicit_as_of=explicit_as_of,
            include_assumed_open=include_assumed_open,
            include_historical=include_historical,
            max_per_type=max_per_type,
            ownership_depth=ownership_depth,
            cache_dir=cache_dir,
            allow_loopback_http=allow_loopback_http,
            resolver=resolver,
            use_range=False,
            _wait_state=wait_state,
        )


def _query_entity_dossier_impl(
    *,
    pub: SpicyEntitiesPublication,
    requested_id: str,
    explicit_as_of: date | None,
    include_assumed_open: bool,
    include_historical: bool,
    max_per_type: int,
    ownership_depth: int,
    cache_dir: Path | str | None,
    allow_loopback_http: bool | None,
    resolver: Any | None,
    use_range: bool,
    _wait_state: dict[str, bool] | None = None,
) -> dict[str, Any]:
    used_tables: list[str] = []
    used_tables_lock = threading.Lock()

    def _mark_used(tname: str | None) -> None:
        if not tname:
            return
        with used_tables_lock:
            if tname not in used_tables:
                used_tables.append(tname)

    def _read_table(
        tname: str,
        *,
        partition_filter: Mapping[str, str | Iterable[str]] | None = None,
        query_fn: Callable[[duckdb.DuckDBPyConnection, str], _T],
    ) -> _T | None:
        queried, result = _read_table_with_strategy(
            pub,
            tname,
            partition_filter=partition_filter,
            cache_dir=cache_dir,
            use_range=use_range,
            allow_loopback_http=allow_loopback_http,
            query_fn=query_fn,
        )
        if queried:
            _mark_used(tname)
        return result

    def _filter_publishable_ids(
        candidate_ids: Sequence[str],
        *,
        extra_kinds: Collection[str] | None = None,
    ) -> set[str]:
        unique = sorted({cid for cid in candidate_ids if cid})
        if not unique:
            return set()
        ph = ", ".join("?" for _ in unique)
        if "entity_resolution" in pub.tables:
            cand_kinds = {_infer_kind_for_id(cid) for cid in unique}
            if extra_kinds:
                cand_kinds.update(k for k in extra_kinds if k in ("organization", "person", "gov_unit"))
            er_pin = pub.tables["entity_resolution"]
            er_filter = {"entity_kind": cand_kinds} if "entity_kind" in er_pin.partition_keys else None
            rows = _read_table(
                "entity_resolution",
                partition_filter=er_filter,
                query_fn=lambda con, scan: con.execute(
                    f"SELECT entity_id FROM {scan} WHERE entity_id IN ({ph}) AND audience = 'publishable'",
                    unique,
                ).fetchall(),
            )
            return {str(r[0]) for r in (rows or ())}
        by_kind: dict[str, list[str]] = defaultdict(list)
        for cid in unique:
            by_kind[_infer_kind_for_id(cid)].append(cid)
        verified: set[str] = set()
        for kind, tname, col in (
            ("organization", "organizations", "org_id"),
            ("person", "people", "person_id"),
            ("gov_unit", "government_units", "gov_unit_id"),
        ):
            ids = by_kind.get(kind)
            if not ids or tname not in pub.tables:
                continue
            kph = ", ".join("?" for _ in ids)
            rows = _read_table(
                tname,
                query_fn=lambda con, scan, c=col, p=kph, vals=ids: con.execute(
                    f"SELECT {c} FROM {scan} WHERE {c} IN ({p}) AND audience = 'publishable'",
                    vals,
                ).fetchall(),
            )
            verified.update(str(r[0]) for r in (rows or ()))
        return verified

    def _fetch_summaries(needed: Mapping[str, set[str]]) -> dict[str, dict[str, Any]]:
        org_ids = sorted(needed.get("organization", set()))
        person_ids = sorted(needed.get("person", set()))
        gov_ids = sorted(needed.get("gov_unit", set()))

        def _load_org_summaries() -> dict[str, dict[str, Any]]:
            part: dict[str, dict[str, Any]] = {}
            if not (org_ids and "organizations" in pub.tables):
                return part
            orgs_pin = pub.tables["organizations"]
            org_filter: dict[str, str | Iterable[str]] | None = None
            if "org_kind" in orgs_pin.partition_keys and resolver is not None:
                kind_map = _probe_resolver_org_kinds(resolver, org_ids, pub)
                if kind_map is not None:
                    org_filter = {"org_kind": set(kind_map.values())}
            o_ph = ", ".join("?" for _ in org_ids)
            orows = _read_table(
                "organizations",
                partition_filter=org_filter,
                query_fn=lambda con, scan: con.execute(
                    f"SELECT org_id, canonical_name, org_kind, status FROM {scan} "
                    f"WHERE org_id IN ({o_ph}) AND audience = 'publishable'",
                    org_ids,
                ).fetchall(),
            )
            for org_id, cname, okind, status in orows or ():
                eid = str(org_id)
                part[eid] = {
                    "entity_id": eid,
                    "entity_kind": "organization",
                    "identity_tier": _identity_tier(eid),
                    "canonical_name": cname,
                    "role_or_kind": okind,
                    "status": status,
                }
            if org_filter is not None:
                missing_orgs = [oid for oid in org_ids if oid not in part]
                if missing_orgs:
                    m_ph = ", ".join("?" for _ in missing_orgs)
                    extra_orows = _read_table(
                        "organizations",
                        partition_filter=None,
                        query_fn=lambda con, scan: con.execute(
                            f"SELECT org_id, canonical_name, org_kind, status FROM {scan} "
                            f"WHERE org_id IN ({m_ph}) AND audience = 'publishable'",
                            missing_orgs,
                        ).fetchall(),
                    )
                    for org_id, cname, okind, status in extra_orows or ():
                        eid = str(org_id)
                        part[eid] = {
                            "entity_id": eid,
                            "entity_kind": "organization",
                            "identity_tier": _identity_tier(eid),
                            "canonical_name": cname,
                            "role_or_kind": okind,
                            "status": status,
                        }
            return part

        def _load_person_summaries() -> dict[str, dict[str, Any]]:
            part: dict[str, dict[str, Any]] = {}
            if not (person_ids and "people" in pub.tables):
                return part
            p_ph = ", ".join("?" for _ in person_ids)
            prows = _read_table(
                "people",
                query_fn=lambda con, scan: con.execute(
                    f"SELECT person_id, canonical_name, primary_role, status FROM {scan} "
                    f"WHERE person_id IN ({p_ph}) AND audience = 'publishable'",
                    person_ids,
                ).fetchall(),
            )
            for pid, cname, prole, status in prows or ():
                eid = str(pid)
                part[eid] = {
                    "entity_id": eid,
                    "entity_kind": "person",
                    "identity_tier": _identity_tier(eid),
                    "canonical_name": cname,
                    "role_or_kind": prole,
                    "status": status,
                }
            return part

        def _load_gov_summaries() -> dict[str, dict[str, Any]]:
            part: dict[str, dict[str, Any]] = {}
            if not (gov_ids and "government_units" in pub.tables):
                return part
            g_ph = ", ".join("?" for _ in gov_ids)
            grows = _read_table(
                "government_units",
                query_fn=lambda con, scan: con.execute(
                    f"SELECT gov_unit_id, canonical_name, unit_kind FROM {scan} "
                    f"WHERE gov_unit_id IN ({g_ph}) AND audience = 'publishable'",
                    gov_ids,
                ).fetchall(),
            )
            for gid, cname, ukind in grows or ():
                eid = str(gid)
                part[eid] = {
                    "entity_id": eid,
                    "entity_kind": "gov_unit",
                    "identity_tier": _identity_tier(eid),
                    "canonical_name": cname,
                    "role_or_kind": ukind,
                    "status": "active",
                }
            return part

        loaders: list[Callable[[], dict[str, dict[str, Any]]]] = []
        if org_ids and "organizations" in pub.tables:
            loaders.append(_load_org_summaries)
        if person_ids and "people" in pub.tables:
            loaders.append(_load_person_summaries)
        if gov_ids and "government_units" in pub.tables:
            loaders.append(_load_gov_summaries)
        if not loaders:
            return {}
        out: dict[str, dict[str, Any]] = {}
        if use_range and len(loaders) > 1:
            results: list[dict[str, dict[str, Any]] | None] = [None] * len(loaders)
            errors: list[BaseException] = []
            with ThreadPoolExecutor(max_workers=len(loaders)) as pool:
                futs = [_submit_in_context(pool, fn) for fn in loaders]
                for idx, fut in enumerate(futs):
                    try:
                        results[idx] = fut.result()
                    except BaseException as exc:
                        errors.append(exc)
            if errors:
                for exc_cls in (SpicyEntitiesAudienceError, SpicyEntitiesIntegrityError, TimeoutError):
                    for err in errors:
                        if isinstance(err, exc_cls):
                            raise err
                raise errors[0]
            for partial in results:
                if partial is not None:
                    out.update(partial)
            return out
        for fn in loaders:
            out.update(fn())
        return out

    # Use ``enable_http_range=False`` inside test fixtures or when disabled; on live HTTPS,
    # HTTP Range reads only the relevant row groups without caching whole multi-hundred-MiB shards.
    req_kind = _infer_kind_for_id(requested_id)
    initial_resolver_ready = bool(getattr(resolver, "is_ready", False)) if resolver is not None else False
    hint_kind, hint_org_kind, _hint_curr_id = _probe_resolver_entity_hint(resolver, requested_id, pub)
    initial_res_kinds: set[str] = {req_kind}
    if hint_kind:
        initial_res_kinds.add(hint_kind)

    release_as_of: date | None = None
    resolution_status = "not_found"
    resolved_id: str | None = None
    entity_kind: str | None = None
    split_successors: list[str] = []
    redirected_from: set[str] = set()
    entity_record: dict[str, Any] | None = None

    def _query_res_row(con: duckdb.DuckDBPyConnection, scan: str) -> tuple[Any, ...] | None:
        res_cols = _table_columns(con, scan)
        succ_col = "successor_entity_ids" if "successor_entity_ids" in res_cols else "NULL"
        cur_succ_col = "current_successor_entity_ids" if "current_successor_entity_ids" in res_cols else "NULL"
        as_of_col = "as_of" if "as_of" in res_cols else "NULL"
        return con.execute(
            f"SELECT entity_id, entity_kind, status, resolution_status, current_entity_id, "
            f"       {succ_col}, {cur_succ_col}, {as_of_col} "
            f"FROM {scan} WHERE entity_id = ? AND audience = 'publishable' LIMIT 1",
            [requested_id],
        ).fetchone()

    cold_wait = _resolver_cold_wait_seconds()
    wait_state = _wait_state if _wait_state is not None else {"waited": False}
    waited_for_resolver = False
    resolver_became_ready = False
    orgs_partitioned_by_kind = (
        "organizations" in pub.tables and "org_kind" in pub.tables["organizations"].partition_keys
    )
    should_overlap_wait = (
        use_range
        and req_kind == "organization"
        and orgs_partitioned_by_kind
        and hint_org_kind is None
        and not wait_state["waited"]
        and cold_wait > 0
        and _resolver_is_preparing(resolver)
    )
    wait_cancel = threading.Event() if should_overlap_wait else None
    wait_pool: ThreadPoolExecutor | None = ThreadPoolExecutor(max_workers=1) if should_overlap_wait else None
    wait_future: Future[bool] | None = (
        _submit_in_context(
            wait_pool,
            lambda: _wait_for_resolver_if_preparing(resolver, cold_wait, cancel=wait_cancel),
        )
        if wait_pool is not None
        else None
    )
    body_exc: BaseException | None = None
    try:
        er_pin = pub.tables.get("entity_resolution")
        er_initial_filter = (
            {"entity_kind": initial_res_kinds}
            if er_pin is not None and "entity_kind" in er_pin.partition_keys
            else None
        )
        res_row = _read_table("entity_resolution", partition_filter=er_initial_filter, query_fn=_query_res_row)
        if res_row is None and er_initial_filter is not None and len(initial_res_kinds) < 3:
            res_row = _read_table("entity_resolution", partition_filter=None, query_fn=_query_res_row)

        if res_row is not None:
            entity_kind = str(res_row[1])
            resolution_status = str(res_row[3] or "current")
            curr_eid = str(res_row[4]) if res_row[4] is not None else None
            release_as_of = _parse_date_opt(res_row[7])
            raw_succ = res_row[6] if res_row[6] is not None else res_row[5]

            if resolution_status == "redirected" and curr_eid and curr_eid != requested_id:
                if curr_eid not in _filter_publishable_ids([curr_eid]):
                    return _empty_dossier(
                        requested_entity_id=requested_id,
                        pub=pub,
                        as_of_iso=_to_iso_date(explicit_as_of or release_as_of),
                    )
                resolved_id = curr_eid
                redirected_from.add(requested_id)
                target_kind = _infer_kind_for_id(curr_eid)
                if target_kind != entity_kind:
                    entity_kind = target_kind
            elif resolution_status == "split":
                resolved_id = requested_id
                cand_succ = _parse_split_ids(raw_succ)
                if cand_succ:
                    pub_succ = _filter_publishable_ids(cand_succ)
                    split_successors = sorted(s for s in cand_succ if s in pub_succ)
            else:
                resolved_id = curr_eid or requested_id
        elif "entity_redirects" in pub.tables:
            def _query_redir_target(con: duckdb.DuckDBPyConnection, scan: str) -> tuple[Any, ...] | None:
                redir_cols = _table_columns(con, scan)
                if "audience" not in redir_cols:
                    return None
                return con.execute(
                    f"SELECT entity_kind, current_id FROM {scan} "
                    "WHERE superseded_id = ? AND audience = 'publishable' LIMIT 1",
                    [requested_id],
                ).fetchone()

            rrow = _read_table("entity_redirects", query_fn=_query_redir_target)
            if rrow is not None and rrow[1]:
                target_id = str(rrow[1])
                if target_id in _filter_publishable_ids([target_id]):
                    entity_kind = str(rrow[0])
                    resolved_id = target_id
                    resolution_status = "redirected"
                    redirected_from.add(requested_id)

        if resolved_id is None or entity_kind is None:
            fallback_as_of = _to_iso_date(explicit_as_of or release_as_of) or (
                pub.published_at[:10] if pub.published_at else None
            )
            return _empty_dossier(requested_entity_id=requested_id, pub=pub, as_of_iso=fallback_as_of)

        if entity_kind == "organization" and orgs_partitioned_by_kind and hint_org_kind is None:
            if wait_future is not None:
                waited_for_resolver = True
                wait_state["waited"] = True
                resolver_became_ready = wait_future.result()
            elif not wait_state["waited"] and cold_wait > 0 and _resolver_is_preparing(resolver):
                waited_for_resolver = True
                wait_state["waited"] = True
                resolver_became_ready = _wait_for_resolver_if_preparing(resolver, cold_wait)
    except BaseException as exc:
        body_exc = exc
        raise
    finally:
        if wait_cancel is not None:
            wait_cancel.set()
        if wait_pool is not None:
            wait_pool.shutdown(wait=True)
        if wait_future is not None and not waited_for_resolver:
            wait_exc = wait_future.exception()
            if isinstance(wait_exc, SpicyEntitiesAudienceError):
                raise wait_exc
            if isinstance(wait_exc, TimeoutError) and not isinstance(
                body_exc,
                (SpicyEntitiesAudienceError, SpicyEntitiesIntegrityError, TimeoutError),
            ):
                raise wait_exc

    # Load ONLY the target entity's own kind table (pruned by org_kind when HostedResolver knows it).
    if entity_kind == "organization" and "organizations" in pub.tables:
        org_pin = pub.tables["organizations"]
        target_org_kind = hint_org_kind
        if (
            target_org_kind is None
            and resolver is not None
            and (
                resolver_became_ready
                or resolved_id != requested_id
                or (not initial_resolver_ready and bool(getattr(resolver, "is_ready", False)))
            )
        ):
            _, target_org_kind, _ = _probe_resolver_entity_hint(resolver, resolved_id, pub)
        org_filter = (
            {"org_kind": target_org_kind}
            if target_org_kind and "org_kind" in org_pin.partition_keys
            else None
        )
        def _query_org(con: duckdb.DuckDBPyConnection, scan: str) -> tuple[Any, ...] | None:
            return con.execute(
                f"SELECT org_id, canonical_name, org_kind, parent_org_id, state, country, status "
                f"FROM {scan} WHERE org_id = ? AND audience = 'publishable' LIMIT 1",
                [resolved_id],
            ).fetchone()

        row = _read_table("organizations", partition_filter=org_filter, query_fn=_query_org)
        if row is None and org_filter is not None:
            row = _read_table("organizations", partition_filter=None, query_fn=_query_org)
        if row is not None:
            parent_org = str(row[3]).strip() if row[3] is not None and str(row[3]).strip() else None
            if parent_org is not None and parent_org not in _filter_publishable_ids([parent_org]):
                parent_org = None
            entity_record = {
                "entity_id": str(row[0]),
                "canonical_name": row[1],
                "org_kind": row[2],
                "parent_org_id": parent_org,
                "state": row[4],
                "country": row[5],
                "status": row[6],
                "audience": REQUIRED_AUDIENCE,
            }
    elif entity_kind == "person" and "people" in pub.tables:
        def _query_person(con: duckdb.DuckDBPyConnection, scan: str) -> tuple[Any, ...] | None:
            pcols = _table_columns(con, scan)
            norm_col = "normalized_name" if "normalized_name" in pcols else "NULL"
            birth_col = "birth_year" if "birth_year" in pcols else "NULL"
            return con.execute(
                f"SELECT person_id, canonical_name, {norm_col}, {birth_col}, primary_role, status "
                f"FROM {scan} WHERE person_id = ? AND audience = 'publishable' LIMIT 1",
                [resolved_id],
            ).fetchone()

        row = _read_table("people", query_fn=_query_person)
        if row is not None:
            entity_record = {
                "entity_id": str(row[0]),
                "canonical_name": row[1],
                "normalized_name": row[2],
                "birth_year": int(row[3]) if row[3] is not None else None,
                "primary_role": row[4],
                "status": row[5],
                "audience": REQUIRED_AUDIENCE,
            }
    elif entity_kind == "gov_unit" and "government_units" in pub.tables:
        def _query_gov(con: duckdb.DuckDBPyConnection, scan: str) -> tuple[Any, ...] | None:
            return con.execute(
                f"SELECT gov_unit_id, canonical_name, unit_kind, parent_gov_unit_id, valid_from, valid_through "
                f"FROM {scan} WHERE gov_unit_id = ? AND audience = 'publishable' LIMIT 1",
                [resolved_id],
            ).fetchone()

        row = _read_table("government_units", query_fn=_query_gov)
        if row is not None:
            parent_gov = str(row[3]).strip() if row[3] is not None and str(row[3]).strip() else None
            if parent_gov is not None and parent_gov not in _filter_publishable_ids([parent_gov]):
                parent_gov = None
            entity_record = {
                "entity_id": str(row[0]),
                "canonical_name": row[1],
                "unit_kind": row[2],
                "parent_gov_unit_id": parent_gov,
                "valid_from": _to_iso_date(row[4]),
                "valid_through": _to_iso_date(row[5]),
                "status": "active",
                "audience": REQUIRED_AUDIENCE,
            }

    if entity_record is None:
        fallback_as_of = _to_iso_date(explicit_as_of or release_as_of) or (
            pub.published_at[:10] if pub.published_at else None
        )
        return _empty_dossier(requested_entity_id=requested_id, pub=pub, as_of_iso=fallback_as_of)

    # Collect verified publishable superseded IDs redirecting to resolved_id.
    def _step_redirects() -> list[str]:
        if "entity_redirects" not in pub.tables:
            return []

        def _query_preds(con: duckdb.DuckDBPyConnection, scan: str) -> list[tuple[Any, ...]]:
            redir_cols = _table_columns(con, scan)
            aud_clause = "AND audience = 'publishable'" if "audience" in redir_cols else ""
            return con.execute(
                f"SELECT superseded_id, entity_kind FROM {scan} WHERE current_id = ? {aud_clause}",
                [resolved_id],
            ).fetchall()

        rrows = _read_table("entity_redirects", query_fn=_query_preds) or []
        raw_preds = [str(r[0]) for r in rrows if r[0]]
        if not raw_preds:
            return []
        redir_kinds = {str(r[1]) for r in rrows if len(r) > 1 and r[1]}
        pub_preds = _filter_publishable_ids(raw_preds, extra_kinds=redir_kinds)
        return [p for p in raw_preds if p in pub_preds]

    # 1. Crosswalk (pruned by resolved entity's org_kind even without HostedResolver!).
    cw_table = (
        "organization_crosswalk"
        if entity_kind == "organization"
        else ("person_crosswalk" if entity_kind == "person" else None)
    )

    def _step_crosswalk() -> dict[str, Any]:
        if not cw_table or cw_table not in pub.tables:
            return {}
        cw_pin = pub.tables[cw_table]
        resolved_org_kind = entity_record.get("org_kind")
        cw_filter = (
            {"org_kind": str(resolved_org_kind)}
            if cw_table == "organization_crosswalk"
            and isinstance(resolved_org_kind, str)
            and resolved_org_kind
            and "org_kind" in cw_pin.partition_keys
            else None
        )
        desired = (
            [
                "uei",
                "sec_cik",
                "ein",
                "lei",
                "cms_pac_id",
                "state_charter_id",
                "fec_committee_id",
                "agency_code",
                "agency_id",
                "lda_registrant_id",
                "lda_client_id",
                "fara_reg_num",
                "regulations_gov_agency_codes",
            ]
            if entity_kind == "organization"
            else [
                "bioguide_id",
                "fjc_nid",
                "courtlistener_person_id",
                "scdb_justice_id",
                "fec_candidate_id",
                "fec_candidate_ids",
                "npi",
                "icpsr_id",
                "icpsr_ids",
            ]
        )
        key_col = "org_id" if entity_kind == "organization" else "person_id"

        def _query_cw(con: duckdb.DuckDBPyConnection, scan: str) -> dict[str, Any]:
            cw_cols = _table_columns(con, scan)
            present = [c for c in desired if c in cw_cols]
            if not present or key_col not in cw_cols:
                return {}
            crow = con.execute(
                f"SELECT {', '.join(present)} FROM {scan} "
                f"WHERE {key_col} = ? AND audience = 'publishable' LIMIT 1",
                [resolved_id],
            ).fetchone()
            if crow is None:
                return {}
            out_cw: dict[str, Any] = {}
            for col, val in zip(present, crow, strict=True):
                out_cw[col] = sorted(str(x) for x in val if x is not None) if isinstance(val, list) else val
            return out_cw

        return _read_table(cw_table, partition_filter=cw_filter, query_fn=_query_cw) or {}

    # 2. Identifiers (pruned by entity_kind; also captures unfiltered resolved_id pairs for judgements).
    id_table = "government_unit_codes" if entity_kind == "gov_unit" else "entity_identifiers"
    id_filter = {"entity_kind": entity_kind} if id_table == "entity_identifiers" else None

    def _step_identifiers() -> tuple[list[dict[str, Any]], set[tuple[str, str]]]:
        out_ids: list[dict[str, Any]] = []
        raw_pairs: set[tuple[str, str]] = set()
        if id_table not in pub.tables:
            return out_ids, raw_pairs
        if entity_kind == "gov_unit":
            def _query_gov_codes(con: duckdb.DuckDBPyConnection, scan: str) -> list[tuple[Any, ...]]:
                id_cols = _table_columns(con, scan)
                if "audience" not in id_cols:
                    raise SpicyEntitiesAudienceError(
                        "Refusing SpicyEntities table 'government_unit_codes': missing required 'audience' column."
                    )
                return con.execute(
                    f"SELECT source_system, source_identifier, valid_from, valid_through "
                    f"FROM {scan} WHERE gov_unit_id = ? AND audience = 'publishable'",
                    [resolved_id],
                ).fetchall()

            for ssys, sid, vfrom, vthru in _read_table(id_table, query_fn=_query_gov_codes) or []:
                if explicit_as_of is not None and not include_historical:
                    vf, vt = _parse_date_opt(vfrom), _parse_date_opt(vthru)
                    if (vf is not None and vf > explicit_as_of) or (vt is not None and vt < explicit_as_of):
                        continue
                out_ids.append(
                    {
                        "source_system": str(ssys),
                        "source_identifier": str(sid),
                        "is_primary": False,
                        "valid_from": _to_iso_date(vfrom),
                        "valid_through": _to_iso_date(vthru),
                    }
                )
            out_ids.sort(key=lambda r: (r["source_system"], r["source_identifier"], r["valid_from"] or ""))
            return out_ids, raw_pairs

        id_col = "org_id" if entity_kind == "organization" else "person_id"

        def _query_ids(con: duckdb.DuckDBPyConnection, scan: str) -> list[tuple[Any, ...]]:
            id_cols = _table_columns(con, scan)
            aud_clause = "AND audience = 'publishable'" if "audience" in id_cols else ""
            is_prim_expr = "is_primary" if "is_primary" in id_cols else "FALSE::BOOLEAN"
            vfrom_expr = "valid_from" if "valid_from" in id_cols else "NULL::DATE"
            vthru_expr = "valid_through" if "valid_through" in id_cols else "NULL::DATE"
            return con.execute(
                f"SELECT source_system, source_identifier, {is_prim_expr}, {vfrom_expr}, {vthru_expr} "
                f"FROM {scan} WHERE entity_kind = ? AND {id_col} = ? {aud_clause}",
                [entity_kind, resolved_id],
            ).fetchall()

        for ssys, sid, is_prim, vfrom, vthru in (
            _read_table(id_table, partition_filter=id_filter, query_fn=_query_ids) or []
        ):
            ssys_str = str(ssys)
            sid_str = str(sid)
            raw_pairs.add((ssys_str, sid_str))
            if explicit_as_of is not None and not include_historical:
                vf, vt = _parse_date_opt(vfrom), _parse_date_opt(vthru)
                if (vf is not None and vf > explicit_as_of) or (vt is not None and vt < explicit_as_of):
                    continue
            meta = SCHEME_METADATA.get(ssys_str) or {}
            out_ids.append(
                {
                    "source_system": ssys_str,
                    "label": meta.get("label", ssys_str),
                    "source_identifier": sid_str,
                    "concept": meta.get("concept"),
                    "multiplicity": meta.get("multiplicity"),
                    "is_primary": bool(is_prim),
                    "valid_from": _to_iso_date(vfrom),
                    "valid_through": _to_iso_date(vthru),
                    "external_url": resolve_external_url(ssys_str, sid_str),
                }
            )
        out_ids.sort(
            key=lambda r: (
                not r["is_primary"],
                r["source_system"],
                r["source_identifier"],
                r["valid_from"] or "",
            )
        )
        return out_ids, raw_pairs

    # 3. Labels (pruned by entity_kind; Range point read on live HTTPS).
    def _step_labels() -> list[dict[str, Any]]:
        out_labels: list[dict[str, Any]] = []
        if "entity_labels" not in pub.tables:
            return out_labels

        def _query_labels(con: duckdb.DuckDBPyConnection, scan: str) -> list[tuple[Any, ...]]:
            lbl_cols = _table_columns(con, scan)
            aud_clause = "AND audience = 'publishable'" if "audience" in lbl_cols else ""
            tenure_col = "tenure" if "tenure" in lbl_cols else "0"
            vfrom_col = "valid_from" if "valid_from" in lbl_cols else "NULL"
            vthru_col = "valid_through" if "valid_through" in lbl_cols else "NULL"
            return con.execute(
                f"SELECT label_kind, label, {tenure_col}, {vfrom_col}, {vthru_col} "
                f"FROM {scan} WHERE entity_id = ? AND LOWER(COALESCE(label_kind, '')) <> 'matching_alias' {aud_clause}",
                [resolved_id],
            ).fetchall()

        for lkind, label_val, tenure, vfrom, vthru in (
            _read_table("entity_labels", partition_filter={"entity_kind": entity_kind}, query_fn=_query_labels) or []
        ):
            if explicit_as_of is not None and not include_historical:
                vf, vt = _parse_date_opt(vfrom), _parse_date_opt(vthru)
                if (vf is not None and vf > explicit_as_of) or (vt is not None and vt < explicit_as_of):
                    continue
            out_labels.append(
                {
                    "label_kind": str(lkind),
                    "label": str(label_val),
                    "tenure": int(tenure) if tenure is not None else 0,
                    "valid_from": _to_iso_date(vfrom),
                    "valid_through": _to_iso_date(vthru),
                }
            )
        out_labels.sort(key=lambda r: (r["label_kind"], r["tenure"], r["label"], r["valid_from"] or ""))
        return out_labels

    # 4. Lifecycle events
    event_table = "government_unit_events" if entity_kind == "gov_unit" else "entity_lifecycle_events"

    def _step_events() -> list[dict[str, Any]]:
        out_events: list[dict[str, Any]] = []
        if event_table not in pub.tables:
            return out_events
        if entity_kind == "gov_unit":
            def _query_gov_events(con: duckdb.DuckDBPyConnection, scan: str) -> list[tuple[Any, ...]]:
                ev_cols = _table_columns(con, scan)
                if "audience" not in ev_cols:
                    raise SpicyEntitiesAudienceError(
                        "Refusing SpicyEntities table 'government_unit_events': missing required 'audience' column."
                    )
                return con.execute(
                    f"SELECT event_kind, effective_on, successor_id, evidence_locator "
                    f"FROM {scan} WHERE gov_unit_id = ? AND audience = 'publishable'",
                    [resolved_id],
                ).fetchall()

            ev_rows = _read_table(event_table, query_fn=_query_gov_events) or []
            pub_rel = _filter_publishable_ids([str(r[2]) for r in ev_rows if r[2]])
            for idx, (ekind, eff_on, succ_id, ev) in enumerate(ev_rows):
                if explicit_as_of is not None:
                    ed = _parse_date_opt(eff_on)
                    if ed is not None and ed > explicit_as_of:
                        continue
                out_events.append(
                    {
                        "event_id": f"{resolved_id}:{ekind}:{_to_iso_date(eff_on) or idx}",
                        "event_kind": str(ekind),
                        "effective_on": _to_iso_date(eff_on),
                        "related_entity_id": str(succ_id) if succ_id and str(succ_id) in pub_rel else None,
                        "evidence": str(ev) if ev is not None else None,
                    }
                )
        else:
            def _query_events(con: duckdb.DuckDBPyConnection, scan: str) -> list[tuple[Any, ...]]:
                ev_cols = _table_columns(con, scan)
                aud_clause = "AND audience = 'publishable'" if "audience" in ev_cols else ""
                return con.execute(
                    f"SELECT event_id, event_kind, effective_on, related_entity_id, evidence "
                    f"FROM {scan} WHERE entity_id = ? {aud_clause}",
                    [resolved_id],
                ).fetchall()

            ev_rows = _read_table(event_table, query_fn=_query_events) or []
            pub_rel = _filter_publishable_ids([str(r[3]) for r in ev_rows if r[3]])
            for eid_ev, ekind, eff_on, rel_id, ev in ev_rows:
                if explicit_as_of is not None:
                    ed = _parse_date_opt(eff_on)
                    if ed is not None and ed > explicit_as_of:
                        continue
                out_events.append(
                    {
                        "event_id": str(eid_ev),
                        "event_kind": str(ekind),
                        "effective_on": _to_iso_date(eff_on),
                        "related_entity_id": str(rel_id) if rel_id and str(rel_id) in pub_rel else None,
                        "evidence": str(ev) if ev is not None else None,
                    }
                )
        out_events.sort(key=lambda r: (r["effective_on"] or "", r["event_kind"], r["event_id"]))
        return out_events

    def _step_graph_rel_types() -> frozenset[str] | None:
        return _discover_rel_types_via_graph(
            pub,
            resolved_id,
            cache_dir=cache_dir,
            use_range=use_range,
            allow_loopback_http=allow_loopback_http,
        )

    def _step_derived_uc() -> tuple[Any, ...] | None:
        return _read_derived_uc_with_strategy(
            pub,
            cache_dir=cache_dir,
            use_range=use_range,
            allow_loopback_http=allow_loopback_http,
            resolved_id=resolved_id,
        )

    if use_range:
        with ThreadPoolExecutor(max_workers=4) as pool:
            f_redir = _submit_in_context(pool, _step_redirects)
            f_cw = _submit_in_context(pool, _step_crosswalk)
            f_ids = _submit_in_context(pool, _step_identifiers)
            f_lbls = _submit_in_context(pool, _step_labels)
            f_ev = _submit_in_context(pool, _step_events)
            f_grt = _submit_in_context(pool, _step_graph_rel_types)
            f_duc = _submit_in_context(pool, _step_derived_uc)
            redirected_from.update(f_redir.result())
            crosswalk = f_cw.result()
            identifiers, resolved_id_pairs = f_ids.result()
            labels = f_lbls.result()
            lifecycle_events = f_ev.result()
            graph_rel_types = f_grt.result()
            derived_uc_raw = f_duc.result()
    else:
        redirected_from.update(_step_redirects())
        crosswalk = _step_crosswalk()
        identifiers, resolved_id_pairs = _step_identifiers()
        labels = _step_labels()
        lifecycle_events = _step_events()
        graph_rel_types = _step_graph_rel_types()
        derived_uc_raw = _step_derived_uc()

    # 2b. Positive non-retracted entity judgements (reuses resolved_id_pairs from Step 2!).
    def _step_judgements() -> list[dict[str, Any]]:
        out_j: list[dict[str, Any]] = []
        if not (
            entity_kind in ("person", "organization")
            and "entity_judgements" in pub.tables
            and "entity_identifiers" in pub.tables
        ):
            return out_j
        id_col = "org_id" if entity_kind == "organization" else "person_id"
        my_pair_set = set(resolved_id_pairs)
        extra_member_ids = sorted(redirected_from - {resolved_id})
        if extra_member_ids:
            em_ph = ", ".join("?" for _ in extra_member_ids)

            def _query_extra_ids(con: duckdb.DuckDBPyConnection, scan: str) -> list[tuple[str, str]]:
                id_cols = _table_columns(con, scan)
                id_aud = "AND audience = 'publishable'" if "audience" in id_cols else ""
                rows = con.execute(
                    f"SELECT DISTINCT source_system, source_identifier FROM {scan} "
                    f"WHERE entity_kind = ? AND {id_col} IN ({em_ph}) {id_aud}",
                    [entity_kind, *extra_member_ids],
                ).fetchall()
                return [(str(r[0]), str(r[1])) for r in rows if r[0] is not None and r[1] is not None]

            my_pair_set.update(
                _read_table("entity_identifiers", partition_filter=id_filter, query_fn=_query_extra_ids) or []
            )
        my_pairs = sorted(my_pair_set)
        if not my_pairs:
            return out_j
        pair_tuples = ", ".join("(?, ?)" for _ in my_pairs)
        pair_params: list[Any] = [val for pair in my_pairs for val in pair]
        my_params: list[Any] = [entity_kind, *pair_params, *pair_params]
        j_filter = {"entity_kind": entity_kind}
        required_j = {
            "judgement_id",
            "entity_kind",
            "left_source_system",
            "left_source_identifier",
            "right_source_system",
            "right_source_identifier",
            "judgement",
            "evidence_grade",
            "method_version",
            "rationale",
            "audience",
        }

        def _query_judgements(con: duckdb.DuckDBPyConnection, scan: str) -> list[tuple[Any, ...]]:
            j_cols = _table_columns(con, scan)
            if not (required_j <= j_cols):
                return []
            j_ret_clause = (
                "AND (j.retracted_at IS NULL OR TRIM(CAST(j.retracted_at AS VARCHAR)) = '')"
                if "retracted_at" in j_cols
                else ""
            )
            j_created_expr = "CAST(j.created_at AS VARCHAR)" if "created_at" in j_cols else "NULL::VARCHAR"
            return con.execute(
                f"""
                SELECT j.judgement_id,
                       j.left_source_system, j.left_source_identifier,
                       j.right_source_system, j.right_source_identifier,
                       j.judgement,
                       j.evidence_grade, j.method_version, j.rationale, {j_created_expr} AS created_at
                FROM {scan} j
                WHERE j.audience = 'publishable'
                  AND j.entity_kind = ?
                  AND j.judgement IS NOT NULL
                  AND LOWER(TRIM(CAST(j.judgement AS VARCHAR))) = 'positive'
                  AND LOWER(COALESCE(j.left_source_system, '')) NOT IN ('org_mention', 'person_mention')
                  AND LOWER(COALESCE(j.right_source_system, '')) NOT IN ('org_mention', 'person_mention')
                  {j_ret_clause}
                  AND (
                      (j.left_source_system, j.left_source_identifier) IN (VALUES {pair_tuples})
                      OR (j.right_source_system, j.right_source_identifier) IN (VALUES {pair_tuples})
                  )
                ORDER BY
                    CASE j.evidence_grade
                        WHEN 'E1' THEN 1
                        WHEN 'E2' THEN 2
                        WHEN 'E3' THEN 3
                        WHEN 'E4' THEN 4
                        WHEN 'E5' THEN 5
                        ELSE 99
                    END ASC,
                    j.judgement_id ASC
                LIMIT 2000
                """,
                my_params,
            ).fetchall()

        cand_j_rows = _read_table("entity_judgements", partition_filter=j_filter, query_fn=_query_judgements) or []
        if not cand_j_rows:
            return out_j
        counter_pairs = sorted(
            {
                pair
                for row in cand_j_rows
                for pair in ((str(row[1]), str(row[2])), (str(row[3]), str(row[4])))
                if pair not in my_pair_set
            }
        )
        verified_pairs = set(my_pair_set)
        if counter_pairs:
            cp_tuples = ", ".join("(?, ?)" for _ in counter_pairs)
            cp_params: list[Any] = [entity_kind, *(val for pair in counter_pairs for val in pair)]

            def _verify_counter_pairs(con: duckdb.DuckDBPyConnection, scan: str) -> list[tuple[Any, ...]]:
                id_cols = _table_columns(con, scan)
                id_aud = "AND audience = 'publishable'" if "audience" in id_cols else ""
                return con.execute(
                    f"SELECT DISTINCT source_system, source_identifier FROM {scan} "
                    f"WHERE entity_kind = ? {id_aud} AND (source_system, source_identifier) IN (VALUES {cp_tuples})",
                    cp_params,
                ).fetchall()

            for ssys, sid in (
                _read_table("entity_identifiers", partition_filter=id_filter, query_fn=_verify_counter_pairs) or []
            ):
                verified_pairs.add((str(ssys), str(sid)))

        for jid, lsys, lid, rsys, rid, jval, grade, mver, rat, created_at in cand_j_rows:
            if (str(lsys), str(lid)) not in verified_pairs or (str(rsys), str(rid)) not in verified_pairs:
                continue
            grade_str = str(grade) if grade is not None else None
            out_j.append(
                {
                    "judgement_id": str(jid),
                    "left": {"source_system": str(lsys), "source_identifier": str(lid)},
                    "right": {"source_system": str(rsys), "source_identifier": str(rid)},
                    "judgement": str(jval) if jval is not None else "positive",
                    "evidence_grade": grade_str,
                    "evidence_standing": EVIDENCE_GRADE_STANDING.get(grade_str or ""),
                    "evidence_recoverability": EVIDENCE_GRADE_RECOVERABILITY.get(grade_str or ""),
                    "method_version": str(mver) if mver is not None else None,
                    "rationale": str(rat) if rat is not None else None,
                    "created_at": _to_iso_date(created_at),
                }
            )
            if len(out_j) >= 50:
                break
        return out_j

    # 5. Direct relationships (Part B: graph-pruned relationship_type shards + Range point lookup).
    pr_filter: dict[str, set[str]] | None = None
    if graph_rel_types is not None and "relationship_type" in pub.tables["projected_relationships"].partition_keys:
        pr_filter = {"relationship_type": set(graph_rel_types)}

    def _step_direct_rels() -> list[tuple[Any, ...]]:
        if pr_filter is not None and not pr_filter["relationship_type"]:
            _mark_used("projected_relationships")
            return []

        def _query_direct_rels(con: duckdb.DuckDBPyConnection, scan: str) -> list[tuple[Any, ...]]:
            pr_scan = _relationship_scan_expr(scan)
            return con.execute(
                f"""
                SELECT 'outgoing' AS dir, relationship_key, relationship_type,
                       object_kind, object_entity_id, role_detail, valid_from, valid_through,
                       is_current, assumed_open, conflict, asserted_by, as_of,
                       episode_count, episode_evidence
                FROM {pr_scan} WHERE subject_entity_id = ? AND audience = 'publishable'
                UNION ALL
                SELECT 'incoming' AS dir, relationship_key, relationship_type,
                       subject_kind, subject_entity_id, role_detail, valid_from, valid_through,
                       is_current, assumed_open, conflict, asserted_by, as_of,
                       episode_count, episode_evidence
                FROM {pr_scan} WHERE object_entity_id = ? AND audience = 'publishable'
                """,
                [resolved_id, resolved_id],
            ).fetchall()

        return _read_table("projected_relationships", partition_filter=pr_filter, query_fn=_query_direct_rels) or []

    if use_range:
        with ThreadPoolExecutor(max_workers=2) as pool:
            f_j = _submit_in_context(pool, _step_judgements)
            f_r = _submit_in_context(pool, _step_direct_rels)
            judgements = f_j.result()
            raw_rels = f_r.result()
    else:
        judgements = _step_judgements()
        raw_rels = _step_direct_rels()

    direct_rels: list[dict[str, Any]] = []
    direct_ownership_rows: list[dict[str, Any]] = []
    inline_locators_by_rkey: dict[str, set[str]] = defaultdict(set)
    for (
        direction,
        rkey,
        rtype,
        cp_kind,
        cp_id,
        role_detail,
        vf_raw,
        vt_raw,
        is_cur,
        aopen,
        confl,
        asserted_by,
        row_as_of,
        ep_cnt,
        ep_ev,
    ) in raw_rels:
        rt_str = str(rtype)
        if is_forbidden_relationship_type(rt_str):
            continue
        if release_as_of is None and row_as_of is not None:
            release_as_of = _parse_date_opt(row_as_of)
        if not include_assumed_open and bool(aopen):
            continue
        vf = _parse_date_opt(vf_raw)
        vt = _parse_date_opt(vt_raw)
        eff_cur = _is_edge_active_at(
            valid_from=vf,
            valid_through=vt,
            is_current=bool(is_cur),
            assumed_open=bool(aopen),
            target_date=explicit_as_of,
            release_as_of=release_as_of,
            include_assumed_open=include_assumed_open,
        )
        if not include_historical and not eff_cur:
            continue
        if include_historical and explicit_as_of is not None and vf is not None and vf > explicit_as_of:
            continue
        rk_str = str(rkey)
        if ep_ev:
            inline_locators_by_rkey[rk_str].update(_extract_episode_evidence_locators(ep_ev, ep_cnt))
        rec = {
            "direction": str(direction),
            "relationship_key": rk_str,
            "relationship_type": rt_str,
            "counterparty_kind": str(cp_kind),
            "counterparty_id": str(cp_id),
            "role_detail": role_detail,
            "valid_from": vf,
            "valid_through": vt,
            "effective_is_current": eff_cur,
            "assumed_open": bool(aopen),
            "conflict": bool(confl),
            "asserted_by": str(asserted_by) if asserted_by is not None else None,
        }
        if rt_str in OWNERSHIP_TREE_PREDICATES:
            direct_ownership_rows.append(rec)
        else:
            direct_rels.append(rec)

    # 6. Cycle-safe bounded ownership walk
    parents: list[dict[str, Any]] = []
    subsidiaries: list[dict[str, Any]] = []
    needed_entities: dict[str, set[str]] = defaultdict(set)
    visited_owners: set[str] = {resolved_id}
    depth1_parents: list[dict[str, Any]] = []
    raw_subsidiaries: list[dict[str, Any]] = []

    for row in direct_ownership_rows:
        rtype = row["relationship_type"]
        if (row["direction"] == "outgoing" and rtype in CHILD_TO_PARENT_PREDICATES) or (
            row["direction"] == "incoming" and rtype in PARENT_TO_CHILD_PREDICATES
        ):
            if row["counterparty_id"] != resolved_id:
                depth1_parents.append(row)
        elif (row["direction"] == "incoming" and rtype in CHILD_TO_PARENT_PREDICATES) or (
            row["direction"] == "outgoing" and rtype in PARENT_TO_CHILD_PREDICATES
        ):
            if row["counterparty_id"] != resolved_id:
                raw_subsidiaries.append(
                    {
                        "depth": 1,
                        "entity_id": row["counterparty_id"],
                        "_entity_kind": row["counterparty_kind"],
                        "relationship_type": rtype,
                        "valid_from": _to_iso_date(row["valid_from"]),
                        "valid_through": _to_iso_date(row["valid_through"]),
                        "is_current": row["effective_is_current"],
                        "assumed_open": row["assumed_open"],
                        "conflict": row["conflict"],
                        "_relationship_keys": [row["relationship_key"]],
                    }
                )

    if raw_subsidiaries:
        pub_sub_ids = _filter_publishable_ids([s["entity_id"] for s in raw_subsidiaries])
        subsidiaries = [s for s in raw_subsidiaries if s["entity_id"] in pub_sub_ids]
        subsidiaries.sort(
            key=lambda r: (
                not r["is_current"],
                r["conflict"],
                r["entity_id"],
                r["relationship_type"],
                r["valid_from"] or "",
                r["_relationship_keys"][0],
            )
        )
        subsidiaries = subsidiaries[:max_per_type]
        for sub in subsidiaries:
            needed_entities[sub["_entity_kind"]].add(sub["entity_id"])

    def _emit_hop_parents(
        *,
        depth: int,
        candidates: Sequence[dict[str, Any]],
        id_field: str,
        kind_field: str,
    ) -> list[str]:
        if not candidates:
            return []
        pub_ids = _filter_publishable_ids([c[id_field] for c in candidates if c[id_field] not in visited_owners])
        grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for cand in candidates:
            pid = cand[id_field]
            if pid in visited_owners or pid not in pub_ids:
                continue
            grouped[pid].append(cand)

        ordered: list[tuple[tuple[Any, ...], str, dict[str, Any], bool, list[str]]] = []
        for pid, grp in grouped.items():
            grp.sort(
                key=lambda r: (
                    not r["effective_is_current"],
                    not r["conflict"],
                    r["relationship_type"],
                    _to_iso_date(r["valid_from"]) or "",
                    r["relationship_key"],
                )
            )
            rep = grp[0]
            any_conflict = any(r["conflict"] for r in grp)
            grp_keys = sorted({r["relationship_key"] for r in grp})
            sort_k = (
                not rep["effective_is_current"],
                any_conflict,
                pid,
                rep["relationship_type"],
                _to_iso_date(rep["valid_from"]) or "",
                grp_keys[0],
            )
            ordered.append((sort_k, pid, rep, any_conflict, grp_keys))
        ordered.sort(key=lambda item: item[0])

        frontier_out: list[str] = []
        for _, pid, rep, any_conflict, grp_keys in ordered:
            visited_owners.add(pid)
            parents.append(
                {
                    "depth": depth,
                    "entity_id": pid,
                    "_entity_kind": rep[kind_field],
                    "relationship_type": rep["relationship_type"],
                    "valid_from": _to_iso_date(rep["valid_from"]),
                    "valid_through": _to_iso_date(rep["valid_through"]),
                    "is_current": rep["effective_is_current"],
                    "assumed_open": rep["assumed_open"],
                    "conflict": any_conflict,
                    "_relationship_keys": grp_keys,
                }
            )
            needed_entities[rep[kind_field]].add(pid)
            if not any_conflict:
                frontier_out.append(pid)
        return frontier_out

    if ownership_depth > 0:
        next_frontier = _emit_hop_parents(
            depth=1,
            candidates=depth1_parents,
            id_field="counterparty_id",
            kind_field="counterparty_kind",
        )
        if next_frontier and ownership_depth > 1 and "projected_relationships" in pub.tables:
            child_preds = sorted(CHILD_TO_PARENT_PREDICATES)
            parent_preds = sorted(PARENT_TO_CHILD_PREDICATES)
            c_ph = ", ".join("?" for _ in child_preds)
            p_ph = ", ".join("?" for _ in parent_preds)
            own_filter = {"relationship_type": OWNERSHIP_TREE_PREDICATES}
            for depth in range(2, ownership_depth + 1):
                if not next_frontier:
                    break
                frontier = sorted(set(next_frontier))
                f_ph = ", ".join("?" for _ in frontier)

                def _query_hop(
                    con: duckdb.DuckDBPyConnection,
                    scan: str,
                    fr: list[str] = frontier,
                    fp: str = f_ph,
                ) -> list[tuple[Any, ...]]:
                    own_scan = _relationship_scan_expr(scan)
                    return con.execute(
                        f"""
                        SELECT relationship_key, relationship_type, object_kind, object_entity_id,
                               valid_from, valid_through, is_current, assumed_open, conflict,
                               episode_count, episode_evidence
                        FROM {own_scan}
                        WHERE subject_entity_id IN ({fp})
                          AND relationship_type IN ({c_ph}) AND audience = 'publishable'
                        UNION ALL
                        SELECT relationship_key, relationship_type, subject_kind, subject_entity_id,
                               valid_from, valid_through, is_current, assumed_open, conflict,
                               episode_count, episode_evidence
                        FROM {own_scan}
                        WHERE object_entity_id IN ({fp})
                          AND relationship_type IN ({p_ph}) AND audience = 'publishable'
                        """,
                        [*fr, *child_preds, *fr, *parent_preds],
                    ).fetchall()

                hop_rows = (
                    _read_table("projected_relationships", partition_filter=own_filter, query_fn=_query_hop) or []
                )
                hop_cands: list[dict[str, Any]] = []
                for rk, rtype, pkind, pid, vf_raw, vt_raw, is_cur, aopen, confl, ecnt, eev in hop_rows:
                    rt_str = str(rtype)
                    if is_forbidden_relationship_type(rt_str):
                        continue
                    if not include_assumed_open and bool(aopen):
                        continue
                    vf, vt = _parse_date_opt(vf_raw), _parse_date_opt(vt_raw)
                    eff_cur = _is_edge_active_at(
                        valid_from=vf,
                        valid_through=vt,
                        is_current=bool(is_cur),
                        assumed_open=bool(aopen),
                        target_date=explicit_as_of,
                        release_as_of=release_as_of,
                        include_assumed_open=include_assumed_open,
                    )
                    if not include_historical and not eff_cur:
                        continue
                    if include_historical and explicit_as_of is not None and vf is not None and vf > explicit_as_of:
                        continue
                    rk_str = str(rk)
                    if eev:
                        inline_locators_by_rkey[rk_str].update(_extract_episode_evidence_locators(eev, ecnt))
                    hop_cands.append(
                        {
                            "relationship_key": rk_str,
                            "relationship_type": rt_str,
                            "parent_kind": str(pkind),
                            "parent_id": str(pid),
                            "valid_from": vf,
                            "valid_through": vt,
                            "effective_is_current": eff_cur,
                            "assumed_open": bool(aopen),
                            "conflict": bool(confl),
                        }
                    )
                next_frontier = _emit_hop_parents(
                    depth=depth,
                    candidates=hop_cands,
                    id_field="parent_id",
                    kind_field="parent_kind",
                )

    # 7. Derived alpha-ICON ultimate controller (loaded in wave 1).
    if derived_uc_raw is not None:
        uc_id = str(derived_uc_raw[1]) if derived_uc_raw[1] is not None else None
        if uc_id:
            needed_entities[_infer_kind_for_id(uc_id)].add(uc_id)
        for cid in derived_uc_raw[10] or ():
            if cid:
                cid_str = str(cid)
                needed_entities[_infer_kind_for_id(cid_str)].add(cid_str)

    # 8. Resolve publishable summaries ONLY for counterparty kinds actually referenced.
    for rec in direct_rels:
        needed_entities[rec["counterparty_kind"]].add(rec["counterparty_id"])
    pub_summaries = _fetch_summaries(needed_entities)

    # Positively verify ALL derived_ultimate_controller supporting_relationship_keys against
    # publishable projected_relationships (pruned to ownership predicates first).
    verified_supp_rkeys: list[str] = []
    supp_rel_types: set[str] = set()
    if derived_uc_raw is not None:
        raw_supp_rkeys = sorted(
            {str(k).strip() for k in (derived_uc_raw[11] or ()) if isinstance(k, str) and k.strip()}
        )
        if raw_supp_rkeys and "projected_relationships" in pub.tables:
            sk_ph = ", ".join("?" for _ in raw_supp_rkeys)

            def _verify_supp_keys(con: duckdb.DuckDBPyConnection, scan: str) -> list[tuple[Any, ...]]:
                pr_scan = _relationship_scan_expr(scan)
                return con.execute(
                    f"SELECT relationship_key, relationship_type, episode_count, episode_evidence FROM {pr_scan} "
                    f"WHERE relationship_key IN ({sk_ph}) AND audience = 'publishable'",
                    raw_supp_rkeys,
                ).fetchall()

            supp_filter = (
                {"relationship_type": OWNERSHIP_TREE_PREDICATES}
                if "relationship_type" in pub.tables["projected_relationships"].partition_keys
                else None
            )
            supp_rows = (
                _read_table("projected_relationships", partition_filter=supp_filter, query_fn=_verify_supp_keys) or []
            )
            verified_set: set[str] = set()
            for rk, rtype, ecnt, eev in supp_rows:
                rt_str = str(rtype)
                if is_forbidden_relationship_type(rt_str):
                    continue
                rk_str = str(rk)
                verified_set.add(rk_str)
                supp_rel_types.add(rt_str)
                if eev:
                    inline_locators_by_rkey[rk_str].update(_extract_episode_evidence_locators(eev, ecnt))
            missing_supp = [k for k in raw_supp_rkeys if k not in verified_set]
            if missing_supp and supp_filter is not None:
                m_ph = ", ".join("?" for _ in missing_supp)

                def _verify_missing_supp(con: duckdb.DuckDBPyConnection, scan: str) -> list[tuple[Any, ...]]:
                    pr_scan = _relationship_scan_expr(scan)
                    return con.execute(
                        f"SELECT relationship_key, relationship_type, episode_count, episode_evidence FROM {pr_scan} "
                        f"WHERE relationship_key IN ({m_ph}) AND audience = 'publishable'",
                        missing_supp,
                    ).fetchall()

                for rk, rtype, ecnt, eev in (
                    _read_table("projected_relationships", partition_filter=None, query_fn=_verify_missing_supp) or []
                ):
                    rt_str = str(rtype)
                    if is_forbidden_relationship_type(rt_str):
                        continue
                    rk_str = str(rk)
                    verified_set.add(rk_str)
                    supp_rel_types.add(rt_str)
                    if eev:
                        inline_locators_by_rkey[rk_str].update(_extract_episode_evidence_locators(eev, ecnt))
            verified_supp_rkeys = sorted(verified_set)

    # Apply per-type limits on publishable counterparties and collect all relationship keys.
    direct_rels_pub = [rec for rec in direct_rels if rec["counterparty_id"] in pub_summaries]
    direct_rels_pub.sort(
        key=lambda r: (
            not r["effective_is_current"],
            r["conflict"],
            r["relationship_type"],
            r["direction"],
            r["counterparty_id"],
            _to_iso_date(r["valid_from"]) or "",
            r["relationship_key"],
        )
    )
    per_type_counts: dict[str, int] = defaultdict(int)
    safe_rels: list[dict[str, Any]] = []
    rel_types_touched: set[str] = set()
    for rec in direct_rels_pub:
        rt = rec["relationship_type"]
        if per_type_counts[rt] >= max_per_type:
            continue
        per_type_counts[rt] += 1
        safe_rels.append(rec)
        rel_types_touched.add(rt)

    all_rkeys: set[str] = set(verified_supp_rkeys)
    safe_parents: list[dict[str, Any]] = []
    for item in parents:
        if item["entity_id"] not in pub_summaries:
            continue
        all_rkeys.update(item["_relationship_keys"])
        rel_types_touched.add(item["relationship_type"])
        safe_parents.append(item)

    safe_subsidiaries: list[dict[str, Any]] = []
    for item in subsidiaries:
        if item["entity_id"] not in pub_summaries:
            continue
        all_rkeys.update(item["_relationship_keys"])
        rel_types_touched.add(item["relationship_type"])
        safe_subsidiaries.append(item)

    for rec in safe_rels:
        all_rkeys.add(rec["relationship_key"])

    # Fetch verbatim primary locators from relationship_episodes (ALWAYS partition-pruned!).
    episode_locators_by_rkey: dict[str, list[str]] = {}
    ep_rel_types = rel_types_touched | supp_rel_types
    if all_rkeys and "relationship_episodes" in pub.tables:
        ep_filter = {"relationship_type": ep_rel_types} if ep_rel_types else None
        keys_sorted = sorted(k for k in all_rkeys if k)
        k_ph = ", ".join("?" for _ in keys_sorted)

        def _query_episodes(con: duckdb.DuckDBPyConnection, scan: str) -> dict[str, list[str]]:
            rows = con.execute(
                f"""
                SELECT relationship_key, evidence_locator
                FROM {scan}
                WHERE relationship_key >= ? AND relationship_key <= ?
                  AND relationship_key IN ({k_ph})
                  AND audience = 'publishable'
                """,
                [keys_sorted[0], keys_sorted[-1], *keys_sorted],
            ).fetchall()
            by_key: dict[str, set[str]] = defaultdict(set)
            for rkey, loc in rows:
                if loc is not None and str(loc).strip():
                    by_key[str(rkey)].add(str(loc).strip())
            return {k: sorted(v) for k, v in by_key.items()}

        episode_locators_by_rkey = (
            _read_table("relationship_episodes", partition_filter=ep_filter, query_fn=_query_episodes) or {}
        )

    def _locators_for_keys(keys: Iterable[str]) -> list[str]:
        merged: set[str] = set()
        for rk in keys:
            merged.update(episode_locators_by_rkey.get(rk, ()))
            merged.update(inline_locators_by_rkey.get(rk, ()))
        return sorted(merged)

    all_locators: set[str] = set()

    final_parents: list[dict[str, Any]] = []
    for item in safe_parents:
        locs = _locators_for_keys(item["_relationship_keys"])
        all_locators.update(locs)
        final_parents.append(
            {
                "depth": item["depth"],
                "entity_id": item["entity_id"],
                "canonical_name": pub_summaries[item["entity_id"]]["canonical_name"],
                "relationship_type": item["relationship_type"],
                "valid_from": item["valid_from"],
                "valid_through": item["valid_through"],
                "is_current": item["is_current"],
                "assumed_open": item["assumed_open"],
                "conflict": item["conflict"],
                "locators": locs,
            }
        )

    final_subsidiaries: list[dict[str, Any]] = []
    for item in safe_subsidiaries:
        locs = _locators_for_keys(item["_relationship_keys"])
        all_locators.update(locs)
        final_subsidiaries.append(
            {
                "depth": item["depth"],
                "entity_id": item["entity_id"],
                "canonical_name": pub_summaries[item["entity_id"]]["canonical_name"],
                "relationship_type": item["relationship_type"],
                "valid_from": item["valid_from"],
                "valid_through": item["valid_through"],
                "is_current": item["is_current"],
                "assumed_open": item["assumed_open"],
                "conflict": item["conflict"],
                "locators": locs,
            }
        )

    buckets: dict[str, list[dict[str, Any]]] = {
        "leadership_and_roles": [],
        "lobbying_and_fara": [],
        "sanctions_and_exclusions": [],
        "other_relationships": [],
    }
    for rec in safe_rels:
        rk = rec["relationship_key"]
        locs = _locators_for_keys((rk,))
        all_locators.update(locs)
        bucket_name = classify_dossier_bucket(rec["relationship_type"])
        buckets[bucket_name].append(
            {
                "direction": rec["direction"],
                "relationship_type": rec["relationship_type"],
                "counterparty": dict(pub_summaries[rec["counterparty_id"]]),
                "role_detail": rec["role_detail"],
                "valid_from": _to_iso_date(rec["valid_from"]),
                "valid_through": _to_iso_date(rec["valid_through"]),
                "is_current": rec["effective_is_current"],
                "assumed_open": rec["assumed_open"],
                "conflict": rec["conflict"],
                "asserted_by": rec["asserted_by"],
                "relationship_key": rk,
                "locators": locs,
            }
        )

    derived_uc_out: dict[str, Any] | None = None
    if derived_uc_raw is not None:
        (
            _subj_id,
            raw_uc_id,
            basis,
            method_ver,
            alpha_thr,
            share,
            ctrl_status,
            hop_cnt,
            crossed_cycle,
            weights_norm,
            raw_conduits,
            _raw_supp,
            duc_as_of,
            _duc_aud,
        ) = derived_uc_raw
        uc_id_str = str(raw_uc_id) if raw_uc_id is not None else None
        if uc_id_str is None or (uc_id_str in pub_summaries and verified_supp_rkeys):
            safe_conduits = [str(cid) for cid in (raw_conduits or ()) if cid and str(cid) in pub_summaries]
            supp_locs = _locators_for_keys(verified_supp_rkeys)
            all_locators.update(supp_locs)
            derived_uc_out = {
                "assertion_basis": str(basis),
                "method_version": str(method_ver),
                "alpha_threshold": float(alpha_thr),
                "ultimate_controller_entity_id": uc_id_str,
                "ultimate_controller": dict(pub_summaries[uc_id_str]) if uc_id_str else None,
                "integrated_ownership_share": round(float(share), 6),
                "control_status": str(ctrl_status),
                "hop_count": int(hop_cnt),
                "crossed_cycle_scc": bool(crossed_cycle),
                "weights_normalized": bool(weights_norm),
                "conduit_entity_ids": safe_conduits,
                "conduits": [dict(pub_summaries[cid]) for cid in safe_conduits],
                "supporting_relationship_keys": verified_supp_rkeys,
                "locators": supp_locs,
                "as_of": _to_iso_date(duc_as_of),
                "audience": REQUIRED_AUDIENCE,
            }

    final_as_of = _to_iso_date(explicit_as_of or release_as_of) or (pub.published_at[:10] if pub.published_at else None)
    provenance = pub.provenance(used_tables)
    if "ultimate_controllers" in pub.derived_tables:
        dpin = pub.derived_tables["ultimate_controllers"]
        provenance["derived_tables"] = {
            "ultimate_controllers": {
                "path": dpin.path,
                "sha256": dpin.sha256,
                "rows": dpin.rows,
                "assertion_basis": dpin.assertion_basis,
                "method_version": dpin.method_version,
            }
        }

    return {
        "status": "ok",
        "schema_version": DOSSIER_SCHEMA_VERSION,
        "found": True,
        "requested_entity_id": requested_id,
        "resolved_entity_id": resolved_id,
        "entity_kind": entity_kind,
        "identity_tier": _identity_tier(resolved_id),
        "as_of": final_as_of,
        "entity": entity_record,
        "resolution": {
            "resolution_status": resolution_status,
            "redirected_from": sorted(redirected_from),
            "split_successors": split_successors,
        },
        "crosswalk": crosswalk,
        "identifiers": identifiers,
        "labels": labels,
        "judgements": judgements,
        "ownership_tree": {
            "parents": final_parents,
            "subsidiaries": final_subsidiaries,
        },
        "derived_ultimate_controller": derived_uc_out,
        "leadership_and_roles": buckets["leadership_and_roles"],
        "lobbying_and_fara": buckets["lobbying_and_fara"],
        "sanctions_and_exclusions": buckets["sanctions_and_exclusions"],
        "other_relationships": buckets["other_relationships"],
        "lifecycle_events": lifecycle_events,
        "locators": sorted(all_locators),
        "privacy": pub.privacy_metadata(),
        "provenance": provenance,
    }


# ---------------------------------------------------------------------------
# Tool 3: entity_power_diff (SHA-256-verified static power_diff.v1.json reader)
# ---------------------------------------------------------------------------


def _release_id_matches(pin_value: str | None, requested: str | None) -> bool:
    if requested is None:
        return True
    if not pin_value:
        return False
    return pin_value == requested or pin_value.endswith(f":{requested}") or requested.endswith(f":{pin_value}")


def _select_power_diff_pin(
    pub: SpicyEntitiesPublication,
    *,
    prev_release_id: str | None,
    curr_release_id: str | None,
) -> SpicyEntitiesJsonArtifactPin | None:
    pd = pub.power_diff
    if pd is None:
        return None
    if prev_release_id is None and curr_release_id is None:
        if pd.latest is not None:
            return pd.latest
        if pd.history:
            return pd.history[0]
        if pd.index is not None:
            idx_doc = fetch_verified_json_artifact(pd.index, label="powerDiff.index")
            latest_entry = idx_doc.get("latest")
            if isinstance(latest_entry, Mapping):
                return parse_power_diff_index_pin(latest_entry, publication=pub, label="powerDiff.index.latest")
            diffs = idx_doc.get("diffs")
            if isinstance(diffs, list) and diffs and isinstance(diffs[0], Mapping):
                return parse_power_diff_index_pin(diffs[0], publication=pub, label="powerDiff.index.diffs[0]")
        return None

    candidates: list[SpicyEntitiesJsonArtifactPin] = []
    if pd.latest is not None:
        candidates.append(pd.latest)
    candidates.extend(pd.history)
    for cand in candidates:
        if _release_id_matches(cand.prev_release_id, prev_release_id) and _release_id_matches(
            cand.curr_release_id, curr_release_id
        ):
            return cand

    if pd.index is not None:
        idx_doc = fetch_verified_json_artifact(pd.index, label="powerDiff.index")
        raw_entries: list[Any] = []
        if isinstance(idx_doc.get("latest"), Mapping):
            raw_entries.append(idx_doc["latest"])
        for list_key in ("diffs", "history"):
            raw_list = idx_doc.get(list_key)
            if isinstance(raw_list, list):
                if len(raw_list) > MAX_POWER_DIFF_HISTORY:
                    raise SpicyEntitiesIntegrityError(
                        f"powerDiff.index.{list_key} declares {len(raw_list)} entries, "
                        f"exceeding cap {MAX_POWER_DIFF_HISTORY}."
                    )
                raw_entries.extend(raw_list)
                break
        for idx, raw_entry in enumerate(raw_entries):
            if not isinstance(raw_entry, Mapping):
                continue
            pin = parse_power_diff_index_pin(raw_entry, publication=pub, label=f"powerDiff.index.entries[{idx}]")
            if _release_id_matches(pin.prev_release_id, prev_release_id) and _release_id_matches(
                pin.curr_release_id, curr_release_id
            ):
                return pin
    return None


def _edge_matches_entities(item: Mapping[str, Any], entity_id_set: frozenset[str] | None) -> bool:
    if entity_id_set is None:
        return True
    subj = item.get("subject")
    obj = item.get("object")
    subj_id = subj.get("entity_id") if isinstance(subj, Mapping) else None
    obj_id = obj.get("entity_id") if isinstance(obj, Mapping) else None
    return subj_id in entity_id_set or obj_id in entity_id_set


def _edge_matches_bucket(item: Mapping[str, Any], bucket: PowerDiffBucket) -> bool:
    if bucket == "all":
        return True
    rtype = item.get("relationship_type")
    if not isinstance(rtype, str):
        return False
    return classify_power_diff_bucket(rtype) == bucket


def _collect_item_locators(items: Iterable[Mapping[str, Any]]) -> set[str]:
    locs: set[str] = set()
    for item in items:
        raw_locs = item.get("locators")
        if isinstance(raw_locs, list):
            for loc in raw_locs:
                if isinstance(loc, str) and loc.strip():
                    locs.add(loc.strip())
    return locs


def query_entity_power_diff(
    *,
    prev_release_id: str | None = None,
    curr_release_id: str | None = None,
    entity_ids: Sequence[str] | None = None,
    bucket: PowerDiffBucket | str = "all",
    limit_per_category: int = 50,
    pointer_url: str | None = None,
    cache_dir: Path | str | None = None,
    allow_loopback_http: bool | None = None,
) -> dict[str, Any]:
    """Read and deterministically filter a SHA-256-verified ``spicyentities.power_diff.v1`` snapshot."""
    del cache_dir  # Static JSON snapshots are streamed and SHA-256-verified directly in memory.

    cleaned_prev: str | None = None
    cleaned_curr: str | None = None
    for label, raw_val in (("prev_release_id", prev_release_id), ("curr_release_id", curr_release_id)):
        if raw_val is None:
            continue
        if (
            not isinstance(raw_val, str)
            or not raw_val.strip()
            or any(ord(ch) < 32 or ch.isspace() for ch in raw_val.strip())
        ):
            raise ValueError(f"Invalid {label}: must be a non-empty string without whitespace or control characters.")
        if label == "prev_release_id":
            cleaned_prev = raw_val.strip()
        else:
            cleaned_curr = raw_val.strip()

    normalized_eids: list[str] | None = None
    if entity_ids is not None:
        if isinstance(entity_ids, (str, bytes)) or not isinstance(entity_ids, Sequence):
            raise ValueError("entity_ids must be a list of canonical SpicyEntities IDs.")
        if len(entity_ids) > MAX_POWER_DIFF_ENTITY_IDS:
            raise ValueError(f"entity_ids may contain at most {MAX_POWER_DIFF_ENTITY_IDS} IDs (got {len(entity_ids)}).")
        if not all(isinstance(eid, str) for eid in entity_ids):
            raise ValueError("Each entity_ids entry must be a string SpicyEntities ID.")
        normalized_eids = sorted({normalize_entity_id(eid) for eid in entity_ids})

    cleaned_bucket = bucket.strip().lower() if isinstance(bucket, str) else ""
    if cleaned_bucket not in VALID_POWER_DIFF_BUCKETS:
        allowed = ", ".join(VALID_POWER_DIFF_BUCKETS)
        raise ValueError(f"Invalid bucket {bucket!r}; expected one of: {allowed}.")
    typed_bucket = cast(PowerDiffBucket, cleaned_bucket)
    limit = _validate_int_range(limit_per_category, name="limit_per_category", lo=1, hi=200)

    pub = load_spicyentities_publication(pointer_url=pointer_url, allow_loopback_http=allow_loopback_http)
    if pub.power_diff is None:
        return {
            "status": "unavailable",
            "schema_version": POWER_DIFF_SCHEMA_VERSION,
            "audience": REQUIRED_AUDIENCE,
            "reason": "Current SpicyEntities publication does not publish a powerDiff block.",
            "prev_release_id": cleaned_prev,
            "curr_release_id": cleaned_curr,
            "privacy": pub.privacy_metadata(),
            "provenance": pub.provenance(()),
        }

    pin = _select_power_diff_pin(pub, prev_release_id=cleaned_prev, curr_release_id=cleaned_curr)
    if pin is None:
        return {
            "status": "unavailable",
            "schema_version": POWER_DIFF_SCHEMA_VERSION,
            "audience": REQUIRED_AUDIENCE,
            "reason": (
                "No published powerDiff snapshot matches the requested release pair "
                f"(prev_release_id={cleaned_prev!r}, curr_release_id={cleaned_curr!r})."
            ),
            "prev_release_id": cleaned_prev,
            "curr_release_id": cleaned_curr,
            "privacy": pub.privacy_metadata(),
            "provenance": pub.provenance(()),
        }

    doc = fetch_verified_json_artifact(pin, label="power_diff")
    if doc.get("schema_version") != POWER_DIFF_SCHEMA_VERSION:
        raise SpicyEntitiesIntegrityError(
            f"Unexpected power_diff schema_version {doc.get('schema_version')!r}; "
            f"expected {POWER_DIFF_SCHEMA_VERSION!r}."
        )
    privacy = doc.get("privacy")
    if (
        not isinstance(privacy, Mapping)
        or privacy.get("audience") != REQUIRED_AUDIENCE
        or privacy.get("contains_private_individuals") is not False
    ):
        raise SpicyEntitiesAudienceError(
            "Refusing power_diff artifact: privacy.audience must be 'publishable' with contains_private_individuals=false."
        )

    eid_set = frozenset(normalized_eids) if normalized_eids is not None else None

    def _safe_list(key: str) -> list[dict[str, Any]]:
        val = doc.get(key)
        return [dict(item) for item in val if isinstance(item, Mapping)] if isinstance(val, list) else []

    raw_entities_added = [
        item for item in _safe_list("entities_added") if eid_set is None or item.get("entity_id") in eid_set
    ]
    raw_entities_redirected = [
        item
        for item in _safe_list("entities_redirected")
        if eid_set is None or item.get("superseded_id") in eid_set or item.get("current_id") in eid_set
    ]
    raw_entities_split = [
        item
        for item in _safe_list("entities_split")
        if eid_set is None
        or item.get("entity_id") in eid_set
        or any(s in eid_set for s in (item.get("split_successors") or ()))
    ]

    raw_edges_added = [
        item
        for item in _safe_list("edges_added")
        if _edge_matches_entities(item, eid_set) and _edge_matches_bucket(item, typed_bucket)
    ]
    raw_edges_ended = [
        item
        for item in _safe_list("edges_ended")
        if _edge_matches_entities(item, eid_set) and _edge_matches_bucket(item, typed_bucket)
    ]
    raw_edges_reopened = [
        item
        for item in _safe_list("edges_reopened")
        if _edge_matches_entities(item, eid_set) and _edge_matches_bucket(item, typed_bucket)
    ]
    raw_edges_conflicted = [
        item
        for item in _safe_list("edges_newly_conflicted")
        if _edge_matches_entities(item, eid_set) and _edge_matches_bucket(item, typed_bucket)
    ]

    raw_buckets_obj = doc.get("buckets")
    raw_buckets: Mapping[str, Any] = raw_buckets_obj if isinstance(raw_buckets_obj, Mapping) else {}
    filtered_buckets: dict[str, list[dict[str, Any]]] = {}
    bucket_totals: dict[str, int] = {}
    for bname in ("ownership", "leadership", "lobbying", "sanctions_exclusions"):
        if typed_bucket != "all" and typed_bucket != bname:
            filtered_buckets[bname] = []
            bucket_totals[bname] = 0
            continue
        entries = raw_buckets.get(bname)
        matched = [
            dict(item)
            for item in (entries if isinstance(entries, list) else ())
            if isinstance(item, Mapping) and _edge_matches_entities(item, eid_set)
        ]
        bucket_totals[bname] = len(matched)
        filtered_buckets[bname] = matched[:limit]

    entities_added = raw_entities_added[:limit]
    entities_redirected = raw_entities_redirected[:limit]
    entities_split = raw_entities_split[:limit]
    edges_added = raw_edges_added[:limit]
    edges_ended = raw_edges_ended[:limit]
    edges_reopened = raw_edges_reopened[:limit]
    edges_conflicted = raw_edges_conflicted[:limit]

    all_locators: set[str] = set()
    for group in (
        edges_added,
        edges_ended,
        edges_reopened,
        edges_conflicted,
        *filtered_buckets.values(),
    ):
        all_locators.update(_collect_item_locators(group))

    unfiltered = eid_set is None and typed_bucket == "all"
    orig_summary = doc.get("summary") if isinstance(doc.get("summary"), Mapping) else {}
    summary = (
        dict(orig_summary)
        if unfiltered and orig_summary
        else {
            "entities_added": len(raw_entities_added),
            "entities_redirected": len(raw_entities_redirected),
            "entities_split": len(raw_entities_split),
            "edges_added": len(raw_edges_added),
            "edges_ended": len(raw_edges_ended),
            "edges_reopened": len(raw_edges_reopened),
            "edges_newly_conflicted": len(raw_edges_conflicted),
            "ownership_changes": bucket_totals["ownership"],
            "leadership_changes": bucket_totals["leadership"],
            "lobbying_changes": bucket_totals["lobbying"],
            "sanctions_exclusions_changes": bucket_totals["sanctions_exclusions"],
        }
    )

    provenance = pub.provenance(())
    provenance["power_diff"] = {
        "path": pin.path,
        "sha256": pin.sha256,
        "size": pin.size,
        "prev_release_id": pin.prev_release_id,
        "curr_release_id": pin.curr_release_id,
    }

    return {
        "status": "ok",
        "schema_version": POWER_DIFF_SCHEMA_VERSION,
        "diff_id": doc.get("diff_id"),
        "rollup_granularity": doc.get("rollup_granularity", "release"),
        "prev_release": doc.get("prev_release"),
        "curr_release": doc.get("curr_release"),
        "filters": {
            "prev_release_id": cleaned_prev,
            "curr_release_id": cleaned_curr,
            "entity_ids": normalized_eids,
            "bucket": typed_bucket,
            "limit_per_category": limit,
        },
        "summary": summary,
        "entities_added": entities_added,
        "entities_redirected": entities_redirected,
        "entities_split": entities_split,
        "edges_added": edges_added,
        "edges_ended": edges_ended,
        "edges_reopened": edges_reopened,
        "edges_newly_conflicted": edges_conflicted,
        "buckets": filtered_buckets,
        "locators": sorted(all_locators),
        "privacy": {
            "audience": REQUIRED_AUDIENCE,
            "privacy_audit_passed": bool(pub.privacy_audit.get("passed", False)),
            "contains_private_individuals": False,
            "statutory_notice": str(privacy.get("statutory_notice") or pub.statutory_notice),
        },
        "provenance": provenance,
    }


# ---------------------------------------------------------------------------
# Tool 4: entity_search (sharded searchEntities + core publishable fallback)
# ---------------------------------------------------------------------------


def _normalize_optional_state(state: str | None) -> str | None:
    if state is None:
        return None
    if not isinstance(state, str):
        raise ValueError(f"Invalid state {state!r}; expected a 2-letter U.S. state code.")
    cleaned = state.strip().upper()
    if not cleaned:
        return None
    if not _STATE_CODE_RE.fullmatch(cleaned):
        raise ValueError(f"Invalid state {state!r}; expected a 2-letter U.S. state code (e.g. 'DE', 'CT', 'NY').")
    return cleaned


def _system_candidates(system: str, entity_kind: str | None) -> tuple[str, ...]:
    if system == "npi":
        if entity_kind == "person":
            return ("nppes",)
        if entity_kind is None:
            return ("npi", "nppes")
    return (system,)


def _format_resolver_search_entry(
    row: Mapping[str, Any],
    *,
    exact_id_lookup: bool = False,
    source_system: str | None = None,
    source_identifier: str | None = None,
) -> dict[str, Any] | None:
    _assert_resolver_publishable_audience(row)
    eid_raw = row.get("current_entity_id") or row.get("entity_id")
    if not eid_raw:
        return None
    eid_str = str(eid_raw)
    ekind_raw = row.get("entity_kind")
    ekind_str = str(ekind_raw) if isinstance(ekind_raw, str) and ekind_raw.strip() else _infer_kind_for_id(eid_str)
    cname = row.get("canonical_name")
    stage = row.get("match_stage")
    stage_str = str(stage) if isinstance(stage, str) and stage.strip() else None
    matched_lbl = row.get("label") or row.get("matched_label")
    label_kind = row.get("label_kind")

    if source_system and source_identifier and source_system != "entity_id":
        basis = f"identifier:{source_system}"
        mtext = source_identifier
    elif exact_id_lookup:
        basis = "exact_entity_id"
        mtext = eid_str
    elif stage_str == "person_mention":
        basis = "person_mention"
        mtext = str(matched_lbl or cname or eid_str)
    elif stage_str and stage_str.startswith("bm25_"):
        basis = f"fts5:{stage_str}"
        mtext = str(matched_lbl or cname or eid_str)
    elif (
        matched_lbl
        and cname
        and str(matched_lbl).strip().lower() != str(cname).strip().lower()
    ):
        basis = f"label:{label_kind or 'alias'}"
        mtext = str(matched_lbl)
    else:
        basis = "canonical_name"
        mtext = str(cname or matched_lbl or eid_str)

    entry: dict[str, Any] = {
        "entity_id": eid_str,
        "entity_kind": ekind_str,
        "identity_tier": _identity_tier(eid_str),
        "canonical_name": cname,
        "state": row.get("state"),
        "status": row.get("entity_status") or row.get("status"),
        "match_basis": basis,
        "matched_source": "resolver_v2_sqlite",
        "matched_text": mtext,
        "audience": REQUIRED_AUDIENCE,
    }
    if ekind_str == "person":
        entry["primary_role"] = row.get("role") if "role" in row else row.get("primary_role")
    elif ekind_str == "gov_unit":
        entry["unit_kind"] = row.get("unit_kind") if "unit_kind" in row else row.get("role")
    else:
        entry["org_kind"] = row.get("org_kind") if "org_kind" in row else row.get("role")
    if source_system and source_identifier and source_system != "entity_id":
        entry["matched_identifier"] = {
            "source_system": source_system,
            "source_identifier": source_identifier,
            "external_url": resolve_external_url(source_system, source_identifier),
        }
    for meta_key in ("match_stage", "raw_bm25", "authority_rank", "combined_score"):
        if meta_key in row:
            entry[meta_key] = row[meta_key]
    return entry


def _rehydrate_redirected_resolver_match(
    resolve_fn: Callable[..., Any],
    row: Mapping[str, Any],
    *,
    pub: SpicyEntitiesPublication,
    timeout: float,
) -> Mapping[str, Any] | None:
    """Follow ``current_entity_id`` on exact-ID/identifier matches because ``Resolver._lookup`` keeps old owner metadata."""
    eid = str(row.get("entity_id") or "").strip()
    curr_id = str(row.get("current_entity_id") or eid).strip()
    if not curr_id or curr_id == eid:
        return row
    target_reply = resolve_fn(
        source_system="entity_id",
        source_identifier=curr_id,
        limit=1,
        timeout=timeout,
    )
    if _is_resolver_unavailable_reply(target_reply) or not _resolver_matches_publication(target_reply, pub):
        return None
    _assert_resolver_publishable_audience(target_reply)
    if target_reply.get("verdict") != "MATCH":
        return None
    return target_reply


def _query_entity_search_via_resolver(
    *,
    resolver: Any,
    pub: SpicyEntitiesPublication,
    cleaned_query: str,
    entity_kind: Literal["person", "organization", "gov_unit"] | None,
    normalized_system: str | None,
    normalized_state: str | None,
    result_limit: int,
) -> dict[str, Any] | None:
    """Serve ``entity_search`` from a hydrated Ring-1 Resolver v2 SQLite FTS5 pack when ready."""
    if resolver is None:
        return None
    is_exact_eid = False
    if normalized_system is None:
        try:
            normalize_entity_id(cleaned_query)
            is_exact_eid = True
        except ValueError:
            is_exact_eid = False

    timeout = _resolver_timeout(1.0)
    resolve_limit = min(result_limit, 25)
    reply: Any = None
    exact_lookup = False
    matched_system_used = normalized_system
    merged_exact_rows: list[Mapping[str, Any]] | None = None
    merged_exact_total: int | None = None
    merged_exact_verdict: str | None = None
    try:
        if normalized_system is not None:
            resolve_fn = getattr(resolver, "resolve", None)
            if not callable(resolve_fn):
                return None
            exact_lookup = True
            sys_cands = _system_candidates(normalized_system, entity_kind)
            if len(sys_cands) == 1:
                matched_system_used = sys_cands[0]
                reply = resolve_fn(
                    source_system=matched_system_used,
                    source_identifier=cleaned_query,
                    entity_kind=entity_kind,
                    state=normalized_state,
                    limit=resolve_limit,
                    timeout=timeout,
                )
            else:
                # Multi-scheme alias (e.g. unfiltered source_system='npi' -> ('npi', 'nppes')).
                combined: dict[str, tuple[str, Mapping[str, Any]]] = {}
                last_reply: Mapping[str, Any] | None = None
                total_candidates = 0
                for cand_sys in sys_cands:
                    sub_reply = resolve_fn(
                        source_system=cand_sys,
                        source_identifier=cleaned_query,
                        entity_kind=entity_kind,
                        state=normalized_state,
                        limit=resolve_limit,
                        timeout=timeout,
                    )
                    if _is_resolver_unavailable_reply(sub_reply) or not _resolver_matches_publication(sub_reply, pub):
                        return None
                    _assert_resolver_publishable_audience(sub_reply)
                    sub_verdict = sub_reply.get("verdict")
                    if sub_verdict not in ("MATCH", "AMBIGUOUS", "ABSTAIN"):
                        return None
                    last_reply = sub_reply
                    if sub_verdict == "ABSTAIN":
                        continue
                    sub_rows = (
                        [sub_reply]
                        if sub_verdict == "MATCH"
                        else [c for c in (sub_reply.get("candidates") or []) if isinstance(c, Mapping)]
                    )
                    sub_count = sub_reply.get("candidate_count", len(sub_rows))
                    if isinstance(sub_count, int) and not isinstance(sub_count, bool):
                        total_candidates += sub_count
                    for sr in sub_rows:
                        rehydrated = _rehydrate_redirected_resolver_match(resolve_fn, sr, pub=pub, timeout=timeout)
                        if rehydrated is None:
                            return None
                        cid = str(rehydrated.get("current_entity_id") or rehydrated.get("entity_id") or "").strip()
                        if cid and cid not in combined:
                            combined[cid] = (cand_sys, rehydrated)
                if not combined:
                    return None
                if last_reply is None:
                    return None
                reply = last_reply
                merged_exact_total = max(total_candidates, len(combined))
                if result_limit > 25 and merged_exact_total > 25:
                    return None
                merged_exact_verdict = "AMBIGUOUS" if len(combined) >= 2 else "MATCH"
                merged_exact_rows = [
                    {**r_obj, "_matched_system": m_sys} for m_sys, r_obj in combined.values()
                ]
        elif is_exact_eid:
            resolve_fn = getattr(resolver, "resolve", None)
            if not callable(resolve_fn):
                return None
            exact_lookup = True
            reply = resolve_fn(
                source_system="entity_id",
                source_identifier=cleaned_query,
                entity_kind=entity_kind,
                state=normalized_state,
                limit=resolve_limit,
                timeout=timeout,
            )
        else:
            search_fn = getattr(resolver, "search", None)
            if not callable(search_fn):
                return None
            reply = search_fn(
                query_text=cleaned_query,
                entity_kind=entity_kind,
                state=normalized_state,
                limit=result_limit,
                timeout=timeout,
            )
    except (SpicyEntitiesAudienceError, TimeoutError):
        raise
    except Exception:
        return None

    if _is_resolver_unavailable_reply(reply) or not _resolver_matches_publication(reply, pub):
        return None
    _assert_resolver_publishable_audience(reply)
    verdict = merged_exact_verdict if merged_exact_verdict is not None else reply.get("verdict")
    if verdict not in ("MATCH", "AMBIGUOUS", "ABSTAIN"):
        return None
    # On ABSTAIN, fall back to Parquet for substring source_system, Ring-2 entity_id,
    # gov_unit (Resolver only checks exact label), and person (Resolver requires first+last).
    if verdict == "ABSTAIN" and (
        normalized_system is not None or is_exact_eid or entity_kind in ("gov_unit", "person")
    ):
        return None

    raw_rows: list[Mapping[str, Any]] = []
    if merged_exact_rows is not None:
        raw_rows = merged_exact_rows
    elif verdict == "ABSTAIN":
        raw_rows = []
    elif exact_lookup:
        resolve_fn = getattr(resolver, "resolve", None)
        if not callable(resolve_fn):
            return None
        cand_count = reply.get("candidate_count")
        if (
            result_limit > 25
            and verdict == "AMBIGUOUS"
            and isinstance(cand_count, int)
            and not isinstance(cand_count, bool)
            and cand_count > 25
        ):
            return None
        base_rows = (
            [reply]
            if verdict == "MATCH"
            else [c for c in (reply.get("candidates") or []) if isinstance(c, Mapping)]
        )
        try:
            for br in base_rows:
                rehydrated = _rehydrate_redirected_resolver_match(resolve_fn, br, pub=pub, timeout=timeout)
                if rehydrated is None:
                    return None
                raw_rows.append(rehydrated)
        except (SpicyEntitiesAudienceError, TimeoutError):
            raise
        except Exception:
            return None
    else:
        rows_obj = reply.get("results")
        raw_rows = [r for r in rows_obj if isinstance(r, Mapping)] if isinstance(rows_obj, list) else []

    deduped: list[dict[str, Any]] = []
    seen_eids: set[str] = set()
    for row in raw_rows:
        row_sys = str(row["_matched_system"]) if "_matched_system" in row else matched_system_used
        formatted = _format_resolver_search_entry(
            row,
            exact_id_lookup=is_exact_eid,
            source_system=row_sys,
            source_identifier=cleaned_query if normalized_system is not None else None,
        )
        if formatted is None:
            continue
        eid = formatted["entity_id"]
        if eid in seen_eids:
            continue
        seen_eids.add(eid)
        deduped.append(formatted)

    reported_total = (
        merged_exact_total
        if merged_exact_total is not None
        else (reply.get("result_count") if reply.get("result_count") is not None else reply.get("candidate_count", len(deduped)))
    )
    truncated = len(deduped) > result_limit or (
        isinstance(reported_total, int) and not isinstance(reported_total, bool) and reported_total > result_limit
    )
    final_results = deduped[:result_limit]
    ambiguous = bool(verdict == "AMBIGUOUS" or (merged_exact_verdict is None and reply.get("ambiguous", False)))

    provenance = pub.provenance(())
    resolver_meta: dict[str, Any] = {}
    for key in ("release_id", "as_of_date", "publication_sha256", "seal_sha256"):
        if reply.get(key) is not None:
            resolver_meta[key] = reply[key]
    if resolver_meta:
        provenance["resolver_v2"] = resolver_meta

    return {
        "status": "ok",
        "schema_version": SEARCH_SCHEMA_VERSION,
        "query": cleaned_query,
        "search_backend": "resolver_v2_sqlite",
        "verdict": verdict,
        "ambiguous": ambiguous,
        "filters": {
            "entity_kind": entity_kind,
            "source_system": normalized_system,
            "state": normalized_state,
            "limit": result_limit,
        },
        "count": len(final_results),
        "truncated": truncated,
        "results": final_results,
        "privacy": pub.privacy_metadata(),
        "provenance": provenance,
    }


def query_entity_search(
    *,
    query: str,
    entity_kind: Literal["person", "organization", "gov_unit"] | None = None,
    source_system: str | None = None,
    state: str | None = None,
    limit: int = 10,
    max_search_bytes: int | None = None,
    expected_lock_sha256: str | None = None,
    pointer_url: str | None = None,
    cache_dir: Path | str | None = None,
    allow_loopback_http: bool | None = None,
    resolver: Any | None = None,
    _publication: SpicyEntitiesPublication | None = None,
) -> dict[str, Any]:
    """Search publishable SpicyEntities records via hydrated Resolver v2 SQLite FTS5 or verified ``searchEntities`` shards."""
    if not isinstance(query, str) or not query.strip():
        raise ValueError("Invalid query; expected a non-empty search string.")
    cleaned_query = query.strip()
    if len(cleaned_query) > 200:
        raise ValueError("Invalid query; maximum length is 200 characters.")
    if entity_kind is not None and entity_kind not in {"person", "organization", "gov_unit"}:
        raise ValueError(
            f"Invalid entity_kind {entity_kind!r}; expected 'person', 'organization', or 'gov_unit'."
        )
    normalized_system: str | None = None
    if source_system is not None:
        if not isinstance(source_system, str) or not source_system.strip():
            raise ValueError("Invalid source_system; expected a non-empty identifier scheme name.")
        normalized_system = normalize_scheme(source_system)
    normalized_state = _normalize_optional_state(state)
    result_limit = _validate_int_range(limit, name="limit", lo=1, hi=50)
    byte_budget = resolve_max_search_download_bytes(max_search_bytes)

    pub = (
        _publication
        if _publication is not None
        else load_spicyentities_publication(
            pointer_url=pointer_url,
            allow_loopback_http=allow_loopback_http,
            expected_lock_sha256=expected_lock_sha256,
        )
    )
    if pub.privacy_audit.get("passed") is not True:
        raise SpicyEntitiesAudienceError("Refusing SpicyEntities publication whose privacyAudit did not pass.")

    # Fast path (ss-dnh4 Part C): serve sub-ms from hydrated Ring-1 Resolver v2 SQLite FTS5 pack.
    resolver_answer = _query_entity_search_via_resolver(
        resolver=resolver,
        pub=pub,
        cleaned_query=cleaned_query,
        entity_kind=entity_kind,
        normalized_system=normalized_system,
        normalized_state=normalized_state,
        result_limit=result_limit,
    )
    if resolver_answer is not None:
        return resolver_answer

    q_lower = cleaned_query.lower()
    like_prefix = f"{_escape_like(q_lower)}%"
    like_sub = f"%{_escape_like(q_lower)}%"

    used_tables: list[str] = []
    search_backend = "core_tables_fallback"
    raw_candidates: list[dict[str, Any]] = []
    budget_notes: list[str] = []
    search_entities_budget_err: SpicyEntitiesBudgetExceededError | None = None

    use_search_shards = pub.search_entities is not None and entity_kind != "gov_unit"
    se_paths: tuple[Path, ...] = ()
    if use_search_shards:
        desired_sources: set[str] | None
        if normalized_system is not None:
            inferred_kind = entity_kind or infer_entity_kind_for_scheme(normalized_system)
            if inferred_kind == "person":
                desired_sources = {"entity_identifiers", "people"}
            elif inferred_kind == "organization":
                desired_sources = {"entity_identifiers", "organizations"}
            else:
                desired_sources = {"entity_identifiers", "organizations", "people"}
        elif normalized_state is not None:
            desired_sources = {"organizations", "entity_labels", "entity_identifiers", "entity_redirects"}
        elif entity_kind == "person":
            desired_sources = {"people", "entity_labels", "entity_identifiers", "entity_redirects"}
        elif entity_kind == "organization":
            desired_sources = {"organizations", "entity_labels", "entity_identifiers", "entity_redirects"}
        else:
            desired_sources = None
        try:
            se_paths = ensure_spicyentities_search_entities_cached(
                pub,
                source_ids=desired_sources,
                cache_dir=cache_dir,
                max_total_bytes=byte_budget,
            )
            if se_paths:
                search_backend = "search_entities_shards"
        except SpicyEntitiesBudgetExceededError as exc:
            search_entities_budget_err = exc
            budget_notes.append(
                f"Skipped searchEntities shards ({exc.required_bytes:,} bytes > {exc.budget_bytes:,}-byte budget); "
                "using budget-bounded core table fallback."
            )

    gov_paths = (
        ensure_spicyentities_table_parts_cached(pub, "government_units", cache_dir=cache_dir)
        if entity_kind in (None, "gov_unit")
        and "government_units" in pub.tables
        and table_parts_total_bytes(pub, "government_units") <= byte_budget
        else ()
    )
    gov_codes_paths = (
        ensure_spicyentities_table_parts_cached(pub, "government_unit_codes", cache_dir=cache_dir)
        if entity_kind in (None, "gov_unit")
        and "government_unit_codes" in pub.tables
        and table_parts_total_bytes(pub, "government_unit_codes") <= byte_budget
        else ()
    )

    if se_paths:
        # Path 1: Query verified sharded searchEntities Parquet files (+ optional government_units).
        allowed_paths: list[Path] = [*se_paths, *gov_paths, *gov_codes_paths]
        if gov_paths:
            used_tables.append("government_units")
        if gov_codes_paths:
            used_tables.append("government_unit_codes")
        with _open_hardened_duckdb(allowed_paths) as con:
            se_scan = _sql_parquet(se_paths)
            se_cols = _table_columns(con, se_scan)
            aud_clause = "AND audience = 'publishable'" if "audience" in se_cols else ""
            title_col = "title" if "title" in se_cols else "NULL::VARCHAR"
            cname_col = "canonical_name" if "canonical_name" in se_cols else "NULL::VARCHAR"
            ekind_col = "entity_kind" if "entity_kind" in se_cols else "NULL::VARCHAR"
            okind_col = "org_kind" if "org_kind" in se_cols else "NULL::VARCHAR"
            prole_col = "primary_role" if "primary_role" in se_cols else "NULL::VARCHAR"
            state_col = "state" if "state" in se_cols else "NULL::VARCHAR"
            status_col = "status" if "status" in se_cols else "NULL::VARCHAR"
            label_col = "label" if "label" in se_cols else "NULL::VARCHAR"
            lkind_col = "label_kind" if "label_kind" in se_cols else "NULL::VARCHAR"
            ssys_col = "source_system" if "source_system" in se_cols else "NULL::VARCHAR"
            sid_col = "source_identifier" if "source_identifier" in se_cols else "NULL::VARCHAR"
            summary_col = "summary" if "summary" in se_cols else "NULL::VARCHAR"
            body_col = "body" if "body" in se_cols else "NULL::VARCHAR"
            sup_id_col = "superseded_id" if "superseded_id" in se_cols else "NULL::VARCHAR"
            cur_id_col = "current_id" if "current_id" in se_cols else "NULL::VARCHAR"
            ids_list_col = "identifiers" if "identifiers" in se_cols else "NULL::VARCHAR[]"
            schemes_list_col = "identifier_schemes" if "identifier_schemes" in se_cols else "NULL::VARCHAR[]"

            where_parts: list[str] = ["1 = 1"]
            params: list[Any] = []
            if aud_clause:
                where_parts.append("audience = 'publishable'")
            if "label_kind" in se_cols:
                where_parts.append("LOWER(COALESCE(label_kind, '')) <> 'matching_alias'")
            if entity_kind is not None:
                where_parts.append(
                    f"(COALESCE({ekind_col}, CASE "
                    "WHEN source_id = 'people' OR entity_id LIKE 'person:%' OR entity_id LIKE 'ref_person:%' THEN 'person' "
                    "WHEN entity_id LIKE 'gov_unit:%' THEN 'gov_unit' "
                    "ELSE 'organization' END) = ?)"
                )
                params.append(entity_kind)
            if normalized_system is not None:
                sys_cands = _system_candidates(normalized_system, entity_kind)
                sys_ph = ", ".join("?" for _ in sys_cands)
                if "identifier_schemes" in se_cols:
                    scheme_checks = " OR ".join(f"list_contains({schemes_list_col}, ?)" for _ in sys_cands)
                    where_parts.append(f"({ssys_col} IN ({sys_ph}) OR ({scheme_checks}))")
                    params.extend(sys_cands)
                    params.extend(sys_cands)
                else:
                    where_parts.append(f"{ssys_col} IN ({sys_ph})")
                    params.extend(sys_cands)
            if normalized_state is not None:
                # People carry no org state; organizations filter directly, while aliases/identifiers/redirects
                # match when their resolved organization carries the requested state inside the loaded search shards.
                where_parts.append("se.source_id <> 'people'")
                se_cur_expr = "se.current_id" if "current_id" in se_cols else "NULL::VARCHAR"
                se_state_expr = "se.state" if "state" in se_cols else "NULL::VARCHAR"
                org_state_expr = "org_st.state" if "state" in se_cols else "NULL::VARCHAR"
                if "states" in se_cols:
                    org_state_cond = f"(UPPER(COALESCE({se_state_expr}, '')) = ? OR list_contains(se.states, ?))"
                    sub_state_cond = (
                        f"(UPPER(COALESCE({org_state_expr}, '')) = ? OR list_contains(org_st.states, ?))"
                    )
                    state_params = [normalized_state, normalized_state, normalized_state, normalized_state]
                else:
                    org_state_cond = f"UPPER(COALESCE({se_state_expr}, '')) = ?"
                    sub_state_cond = f"UPPER(COALESCE({org_state_expr}, '')) = ?"
                    state_params = [normalized_state, normalized_state]
                where_parts.append(
                    f"((se.source_id = 'organizations' AND {org_state_cond}) OR ("
                    f"se.source_id <> 'organizations' AND EXISTS ("
                    f"SELECT 1 FROM {se_scan} org_st "
                    f"WHERE org_st.source_id = 'organizations' "
                    f"  AND org_st.entity_id = COALESCE(NULLIF({se_cur_expr}, ''), se.entity_id) "
                    f"  AND {sub_state_cond})))"
                )
                params.extend(state_params)

            id_list_exact_expr = (
                f"(len(list_filter(COALESCE({ids_list_col}, []::VARCHAR[]), x -> LOWER(COALESCE(x, '')) = ?)) > 0)"
                if "identifiers" in se_cols
                else "FALSE"
            )
            match_clauses = [
                "LOWER(entity_id) = ?",
                f"LOWER(COALESCE({sup_id_col}, '')) = ?",
                f"LOWER(COALESCE({sid_col}, '')) = ?",
                f"LOWER(COALESCE({cname_col}, '')) LIKE ? ESCAPE '\\'",
                f"LOWER(COALESCE({title_col}, '')) LIKE ? ESCAPE '\\'",
                f"LOWER(COALESCE({label_col}, '')) LIKE ? ESCAPE '\\'",
                f"LOWER(COALESCE({sid_col}, '')) LIKE ? ESCAPE '\\'",
                f"LOWER(COALESCE({summary_col}, '')) LIKE ? ESCAPE '\\'",
                f"LOWER(COALESCE({body_col}, '')) LIKE ? ESCAPE '\\'",
            ]
            params.extend([q_lower, q_lower, q_lower, like_sub, like_sub, like_sub, like_sub, like_sub, like_sub])
            if "identifiers" in se_cols:
                match_clauses.append(id_list_exact_expr)
                params.append(q_lower)
            where_parts.append("(" + " OR ".join(match_clauses) + ")")

            rank_expr = (
                "CASE "
                f"WHEN LOWER(entity_id) = ? OR LOWER(COALESCE({sup_id_col}, '')) = ? THEN 0 "
                f"WHEN LOWER(COALESCE({sid_col}, '')) = ? OR {id_list_exact_expr} THEN 1 "
                f"WHEN LOWER(COALESCE({cname_col}, {title_col}, '')) = ? THEN 2 "
                f"WHEN LOWER(COALESCE({cname_col}, {title_col}, '')) LIKE ? ESCAPE '\\' "
                f"  OR LOWER(COALESCE({label_col}, '')) LIKE ? ESCAPE '\\' THEN 3 "
                "ELSE 4 END"
            )
            rank_params: list[Any] = [q_lower, q_lower, q_lower]
            if "identifiers" in se_cols:
                rank_params.append(q_lower)
            rank_params.extend([q_lower, like_prefix, like_prefix])
            select_id_exact_params: list[Any] = [q_lower] if "identifiers" in se_cols else []
            fetch_cap = min(result_limit * 6, 300)
            rows = con.execute(
                f"""
                SELECT
                    source_id,
                    COALESCE(NULLIF({cur_id_col}, ''), entity_id) AS resolved_eid,
                    COALESCE({ekind_col}, CASE
                        WHEN source_id = 'people' OR entity_id LIKE 'person:%' OR entity_id LIKE 'ref_person:%' THEN 'person'
                        WHEN entity_id LIKE 'gov_unit:%' THEN 'gov_unit'
                        ELSE 'organization' END) AS ekind,
                    {cname_col} AS canonical_name,
                    {title_col} AS title,
                    {okind_col} AS org_kind,
                    {prole_col} AS primary_role,
                    {state_col} AS state,
                    {status_col} AS status,
                    {lkind_col} AS label_kind,
                    {label_col} AS label,
                    {ssys_col} AS source_system,
                    {sid_col} AS source_identifier,
                    {ids_list_col} AS identifiers_list,
                    {id_list_exact_expr} AS id_list_exact,
                    {rank_expr} AS match_rank
                FROM {se_scan} se
                WHERE {' AND '.join(where_parts)}
                ORDER BY match_rank ASC,
                         CASE source_id
                             WHEN 'organizations' THEN 0
                             WHEN 'people' THEN 0
                             WHEN 'entity_identifiers' THEN 1
                             WHEN 'entity_labels' THEN 2
                             ELSE 3
                         END ASC,
                         LENGTH(COALESCE({cname_col}, {title_col}, '')) ASC,
                         resolved_eid ASC
                LIMIT ?
                """,
                [*select_id_exact_params, *rank_params, *params, fetch_cap],
            ).fetchall()

            # Hydrate canonical_name / role / state for hits from entity_identifiers, entity_labels, or entity_redirects.
            hydrate_ids = sorted(
                {str(row[1]) for row in rows if row[3] is None and row[1] is not None}
            )
            hydrated: dict[str, tuple[Any, ...]] = {}
            if hydrate_ids:
                h_ph = ", ".join("?" for _ in hydrate_ids)
                for hrow in con.execute(
                    f"""
                    SELECT entity_id, {cname_col}, {okind_col}, {prole_col}, {state_col}, {status_col}
                    FROM {se_scan}
                    WHERE source_id IN ('organizations', 'people')
                      AND entity_id IN ({h_ph})
                    """,
                    hydrate_ids,
                ).fetchall():
                    hydrated[str(hrow[0])] = hrow

            for (
                src_id,
                eid,
                ekind,
                cname_raw,
                title_raw,
                okind,
                prole,
                st,
                status,
                lkind,
                lbl,
                ssys,
                sident,
                ids_list,
                id_list_exact,
                mrank,
            ) in rows:
                eid_str = str(eid)
                ekind_str = str(ekind)
                h = hydrated.get(eid_str)
                dname = cname_raw if cname_raw is not None else (h[1] if h and h[1] is not None else title_raw)
                eff_okind = okind if okind is not None else (h[2] if h else None)
                eff_prole = prole if prole is not None else (h[3] if h else None)
                eff_st = st if st is not None else (h[4] if h else None)
                eff_status = status if status is not None else (h[5] if h else None)
                if mrank == 0:
                    basis = "redirect" if str(src_id) == "entity_redirects" else "exact_entity_id"
                    mtext = eid_str
                elif ssys and sident and (mrank == 1 or str(src_id) == "entity_identifiers"):
                    basis = f"identifier:{ssys}"
                    mtext = str(sident)
                elif bool(id_list_exact) and mrank == 1:
                    basis = "identifier"
                    mtext = cleaned_query
                elif lbl and str(src_id) == "entity_labels":
                    basis = f"label:{lkind or 'alias'}"
                    mtext = str(lbl)
                elif str(src_id) == "entity_redirects":
                    basis = "redirect"
                    mtext = str(dname or eid_str)
                else:
                    basis = "canonical_name"
                    mtext = str(dname or "")

                entry: dict[str, Any] = {
                    "_rank": int(mrank),
                    "entity_id": eid_str,
                    "entity_kind": ekind_str,
                    "identity_tier": _identity_tier(eid_str),
                    "canonical_name": dname,
                    "state": eff_st,
                    "status": eff_status,
                    "match_basis": basis,
                    "matched_source": str(src_id),
                    "matched_text": mtext,
                    "audience": REQUIRED_AUDIENCE,
                }
                if ekind_str == "person":
                    entry["primary_role"] = eff_prole
                else:
                    entry["org_kind"] = eff_okind
                if ssys and sident:
                    entry["matched_identifier"] = {
                        "source_system": str(ssys),
                        "source_identifier": str(sident),
                        "external_url": resolve_external_url(str(ssys), str(sident)),
                    }
                elif isinstance(ids_list, list) and ids_list:
                    entry["identifiers_preview"] = [str(x) for x in ids_list[:5] if x is not None]
                raw_candidates.append(entry)

            # Also search government_units / government_unit_codes when unfiltered by kind
            if gov_paths and normalized_state is None:
                _append_gov_unit_search_candidates(
                    con,
                    gov_scan=_sql_parquet(gov_paths),
                    gov_codes_scan=_sql_parquet(gov_codes_paths) if gov_codes_paths else None,
                    q_lower=q_lower,
                    like_prefix=like_prefix,
                    like_sub=like_sub,
                    normalized_system=normalized_system,
                    limit=result_limit,
                    out=raw_candidates,
                )
    else:
        # Path 2: Budget-bounded fallback to core publishable tables (never downloads multi-GB shards into /tmp).
        # Reject overly broad <3-char non-ID queries when searchEntities already exceeded budget.
        is_exact_eid_query = bool(
            cleaned_query.startswith(("person:", "org:", "gov_unit:", "ref_person:", "ref_org:"))
        )
        if (
            search_entities_budget_err is not None
            and normalized_system is None
            and entity_kind != "gov_unit"
            and not is_exact_eid_query
            and len(cleaned_query) < 3
        ):
            raise SpicyEntitiesBudgetExceededError(
                f"Query {cleaned_query!r} is too broad (<3 characters) for a budget-bounded remote scan "
                f"(searchEntities requires {search_entities_budget_err.required_bytes:,} bytes vs "
                f"{byte_budget:,}-byte budget). Provide at least 3 characters, filter by entity_kind or "
                "source_system, or use resolve_entity(mode='candidate').",
                required_bytes=search_entities_budget_err.required_bytes,
                budget_bytes=byte_budget,
            )

        effective_kind = entity_kind or (
            infer_entity_kind_for_scheme(normalized_system) if normalized_system is not None else None
        )
        spent_bytes = sum(p.stat().st_size for p in (*gov_paths, *gov_codes_paths) if p.is_file())

        def _try_cache_within_budget(
            tname: str,
            *,
            pfilter: Mapping[str, str | Iterable[str]] | None = None,
        ) -> tuple[Path, ...]:
            nonlocal spent_bytes
            if tname not in pub.tables:
                return ()
            need = table_parts_total_bytes(pub, tname, partition_filter=pfilter)
            if spent_bytes + need > byte_budget:
                budget_notes.append(
                    f"Skipped {tname} ({need:,} bytes) to stay within {byte_budget:,}-byte download budget."
                )
                return ()
            paths = ensure_spicyentities_table_parts_cached(pub, tname, partition_filter=pfilter, cache_dir=cache_dir)
            spent_bytes += need
            return paths

        id_paths: tuple[Path, ...] = ()
        people_paths: tuple[Path, ...] = ()
        orgs_paths: tuple[Path, ...] = ()
        label_paths: tuple[Path, ...] = ()
        res_paths: tuple[Path, ...] = ()

        if normalized_system is not None and entity_kind != "gov_unit":
            # Identifier-first path: prune entity_identifiers by inferred kind first, then hydrate matched kinds only.
            id_pfilter = {"entity_kind": effective_kind} if effective_kind in ("person", "organization") else None
            id_paths = _try_cache_within_budget("entity_identifiers", pfilter=id_pfilter)
            if effective_kind in (None, "person") and normalized_state is None:
                people_paths = _try_cache_within_budget("people")
            if effective_kind in (None, "organization"):
                orgs_paths = _try_cache_within_budget("organizations")
            res_paths = _try_cache_within_budget("entity_resolution")
        elif entity_kind != "gov_unit":
            # Prioritize lightweight entity tables first (people ~7.7 MB) so entity_resolution never starves them.
            if effective_kind in (None, "person") and normalized_state is None:
                people_paths = _try_cache_within_budget("people")
            if effective_kind in (None, "organization"):
                orgs_paths = _try_cache_within_budget("organizations")
            res_paths = _try_cache_within_budget("entity_resolution")
            id_pfilter = {"entity_kind": effective_kind} if effective_kind in ("person", "organization") else None
            id_paths = _try_cache_within_budget("entity_identifiers", pfilter=id_pfilter)
            lbl_pfilter = {"entity_kind": effective_kind} if effective_kind in ("person", "organization") else None
            label_paths = _try_cache_within_budget("entity_labels", pfilter=lbl_pfilter)

        searchable_paths = (*id_paths, *people_paths, *orgs_paths, *label_paths, *gov_paths, *gov_codes_paths)
        if not searchable_paths:
            req_bytes = (
                search_entities_budget_err.required_bytes
                if search_entities_budget_err is not None
                else sum(
                    table_parts_total_bytes(pub, t)
                    for t in ("people", "organizations", "entity_identifiers")
                    if t in pub.tables
                )
            )
            raise SpicyEntitiesBudgetExceededError(
                f"No requested SpicyEntities search tables fit within the {byte_budget:,}-byte download budget "
                f"(smallest required shard set needs {req_bytes:,} bytes). Narrow by entity_kind='person' or "
                "entity_kind='gov_unit', pass a specific entity_id to entity_dossier, use resolve_entity(mode='candidate'), "
                "or raise SPICYENTITIES_MAX_SEARCH_BYTES.",
                required_bytes=req_bytes,
                budget_bytes=byte_budget,
            )

        for tname, tpaths in (
            ("entity_resolution", res_paths),
            ("entity_identifiers", id_paths),
            ("people", people_paths),
            ("organizations", orgs_paths),
            ("entity_labels", label_paths),
            ("government_units", gov_paths),
            ("government_unit_codes", gov_codes_paths),
        ):
            if tpaths:
                used_tables.append(tname)

        allowed_paths = [
            *res_paths,
            *id_paths,
            *people_paths,
            *orgs_paths,
            *label_paths,
            *gov_paths,
            *gov_codes_paths,
        ]
        with _open_hardened_duckdb(allowed_paths) as con:
            res_scan = _sql_parquet(res_paths) if res_paths else None
            people_scan = _sql_parquet(people_paths) if people_paths else None
            orgs_scan = _sql_parquet(orgs_paths) if orgs_paths else None
            gov_scan = _sql_parquet(gov_paths) if gov_paths else None

            # 1. Exact/substring identifier hits
            if id_paths:
                id_scan = _sql_parquet(id_paths)
                id_cols = _table_columns(con, id_scan)
                id_aud = "AND i.audience = 'publishable'" if "audience" in id_cols else ""
                id_prim_order = "i.is_primary DESC NULLS LAST, " if "is_primary" in id_cols else ""
                id_where = ["LOWER(i.source_identifier) LIKE ? ESCAPE '\\'"]
                id_params: list[Any] = [like_sub]
                if effective_kind in ("person", "organization"):
                    id_where.append("i.entity_kind = ?")
                    id_params.append(effective_kind)
                if normalized_system is not None:
                    sys_cands = _system_candidates(normalized_system, entity_kind)
                    sys_ph = ", ".join("?" for _ in sys_cands)
                    id_where.append(f"i.source_system IN ({sys_ph})")
                    id_params.extend(sys_cands)
                if res_scan is not None:
                    id_rows = con.execute(
                        f"""
                        SELECT i.entity_kind, i.source_system, i.source_identifier,
                               COALESCE(er.current_entity_id, COALESCE(i.person_id, i.org_id)) AS eid,
                               CASE WHEN LOWER(i.source_identifier) = ? THEN 1 ELSE 4 END AS mrank
                        FROM {id_scan} i
                        JOIN {res_scan} er
                          ON er.entity_id = COALESCE(i.person_id, i.org_id)
                         AND er.audience = 'publishable'
                        WHERE {' AND '.join(id_where)} {id_aud}
                        ORDER BY mrank ASC, {id_prim_order}eid ASC
                        LIMIT ?
                        """,
                        [q_lower, *id_params, result_limit * 3],
                    ).fetchall()
                else:
                    id_rows = con.execute(
                        f"""
                        SELECT i.entity_kind, i.source_system, i.source_identifier,
                               COALESCE(i.person_id, i.org_id) AS eid,
                               CASE WHEN LOWER(i.source_identifier) = ? THEN 1 ELSE 4 END AS mrank
                        FROM {id_scan} i
                        WHERE {' AND '.join(id_where)} {id_aud}
                        ORDER BY mrank ASC, {id_prim_order}eid ASC
                        LIMIT ?
                        """,
                        [q_lower, *id_params, result_limit * 3],
                    ).fetchall()
                by_kind: dict[str, set[str]] = defaultdict(set)
                for _ekind, _ssys, _sid, eid, _mr in id_rows:
                    if eid:
                        eid_s = str(eid)
                        by_kind[_infer_kind_for_id(eid_s)].add(eid_s)
                summaries = _fetch_publishable_summary_map_duckdb(
                    con,
                    orgs_scan=orgs_scan,
                    people_scan=people_scan,
                    gov_scan=gov_scan,
                    entity_ids_by_kind=by_kind,
                )
                org_states: dict[str, str | None] = {}
                if normalized_state is not None and orgs_scan is not None and by_kind.get("organization"):
                    oids = sorted(by_kind["organization"])
                    o_ph = ", ".join("?" for _ in oids)
                    for oid, st in con.execute(
                        f"SELECT org_id, state FROM {orgs_scan} WHERE org_id IN ({o_ph}) AND audience = 'publishable'",
                        oids,
                    ).fetchall():
                        org_states[str(oid)] = str(st).upper() if st else None
                for ekind, ssys, sident, eid, mrank in id_rows:
                    eid_str = str(eid)
                    target_kind = _infer_kind_for_id(eid_str)
                    summ = summaries.get(eid_str)
                    if summ is None:
                        # If target entity table was skipped for budget, still surface verified entity_id when no state filter
                        if (target_kind == "organization" and orgs_scan is None) or (
                            target_kind == "person" and people_scan is None
                        ):
                            if normalized_state is not None:
                                continue
                            summ = {
                                "entity_id": eid_str,
                                "entity_kind": target_kind,
                                "identity_tier": _identity_tier(eid_str),
                                "canonical_name": None,
                                "role_or_kind": None,
                                "status": None,
                            }
                        else:
                            continue
                    if normalized_state is not None and org_states.get(eid_str) != normalized_state:
                        continue
                    raw_candidates.append(
                        {
                            "_rank": int(mrank),
                            "entity_id": eid_str,
                            "entity_kind": summ["entity_kind"],
                            "identity_tier": summ["identity_tier"],
                            "canonical_name": summ["canonical_name"],
                            **(
                                {"primary_role": summ["role_or_kind"]}
                                if summ["entity_kind"] == "person"
                                else {"org_kind": summ["role_or_kind"]}
                            ),
                            "state": org_states.get(eid_str),
                            "status": summ["status"],
                            "match_basis": f"identifier:{ssys}",
                            "matched_source": "entity_identifiers",
                            "matched_text": str(sident),
                            "matched_identifier": {
                                "source_system": str(ssys),
                                "source_identifier": str(sident),
                                "external_url": resolve_external_url(str(ssys), str(sident)),
                            },
                            "audience": REQUIRED_AUDIENCE,
                        }
                    )

            # 2. People name hits (only when no source_system and no state filter)
            if people_scan is not None and normalized_system is None and normalized_state is None:
                pcols = _table_columns(con, people_scan)
                norm_clause = (
                    "OR LOWER(COALESCE(normalized_name, '')) LIKE ? ESCAPE '\\'"
                    if "normalized_name" in pcols
                    else ""
                )
                pparams: list[Any] = [q_lower, q_lower, like_prefix, q_lower, like_sub]
                if "normalized_name" in pcols:
                    pparams.append(like_sub)
                pparams.append(result_limit * 2)
                for pid, cname, prole, status, mrank in con.execute(
                    f"""
                    SELECT person_id, canonical_name, primary_role, status,
                           CASE
                               WHEN LOWER(person_id) = ? THEN 0
                               WHEN LOWER(canonical_name) = ? THEN 2
                               WHEN LOWER(canonical_name) LIKE ? ESCAPE '\\' THEN 3
                               ELSE 4
                           END AS mrank
                    FROM {people_scan}
                    WHERE audience = 'publishable'
                      AND (LOWER(person_id) = ? OR LOWER(canonical_name) LIKE ? ESCAPE '\\' {norm_clause})
                    ORDER BY mrank ASC, LENGTH(canonical_name) ASC, person_id ASC
                    LIMIT ?
                    """,
                    pparams,
                ).fetchall():
                    pid_str = str(pid)
                    raw_candidates.append(
                        {
                            "_rank": int(mrank),
                            "entity_id": pid_str,
                            "entity_kind": "person",
                            "identity_tier": _identity_tier(pid_str),
                            "canonical_name": cname,
                            "primary_role": prole,
                            "state": None,
                            "status": status,
                            "match_basis": "exact_entity_id" if mrank == 0 else "canonical_name",
                            "matched_source": "people",
                            "matched_text": str(cname or pid_str),
                            "audience": REQUIRED_AUDIENCE,
                        }
                    )

            # 3. Organization name hits
            if orgs_scan is not None and normalized_system is None:
                o_where = [
                    "audience = 'publishable'",
                    "(LOWER(org_id) = ? OR LOWER(canonical_name) LIKE ? ESCAPE '\\')",
                ]
                o_params: list[Any] = [q_lower, q_lower, like_prefix, q_lower, like_sub]
                if normalized_state is not None:
                    o_where.append("UPPER(COALESCE(state, '')) = ?")
                    o_params.append(normalized_state)
                o_params.append(result_limit * 2)
                for oid, cname, okind, st, status, mrank in con.execute(
                    f"""
                    SELECT org_id, canonical_name, org_kind, state, status,
                           CASE
                               WHEN LOWER(org_id) = ? THEN 0
                               WHEN LOWER(canonical_name) = ? THEN 2
                               WHEN LOWER(canonical_name) LIKE ? ESCAPE '\\' THEN 3
                               ELSE 4
                           END AS mrank
                    FROM {orgs_scan}
                    WHERE {' AND '.join(o_where)}
                    ORDER BY mrank ASC, LENGTH(canonical_name) ASC, org_id ASC
                    LIMIT ?
                    """,
                    o_params,
                ).fetchall():
                    oid_str = str(oid)
                    raw_candidates.append(
                        {
                            "_rank": int(mrank),
                            "entity_id": oid_str,
                            "entity_kind": "organization",
                            "identity_tier": _identity_tier(oid_str),
                            "canonical_name": cname,
                            "org_kind": okind,
                            "state": st,
                            "status": status,
                            "match_basis": "exact_entity_id" if mrank == 0 else "canonical_name",
                            "matched_source": "organizations",
                            "matched_text": str(cname or oid_str),
                            "audience": REQUIRED_AUDIENCE,
                        }
                    )

            # 4. Label / alias hits
            if label_paths and normalized_system is None and res_scan is not None:
                lbl_scan = _sql_parquet(label_paths)
                lbl_cols = _table_columns(con, lbl_scan)
                lbl_aud = "AND l.audience = 'publishable'" if "audience" in lbl_cols else ""
                l_where = [
                    "LOWER(l.label) LIKE ? ESCAPE '\\'",
                    "LOWER(COALESCE(l.label_kind, '')) <> 'matching_alias'",
                ]
                l_params: list[Any] = [like_prefix, like_sub]
                if entity_kind in ("person", "organization"):
                    l_where.append("er.entity_kind = ?")
                    l_params.append(entity_kind)
                l_params.append(result_limit * 3)
                l_rows = con.execute(
                    f"""
                    SELECT COALESCE(er.current_entity_id, l.entity_id) AS eid,
                           er.entity_kind, l.label_kind, l.label,
                           CASE WHEN LOWER(l.label) LIKE ? ESCAPE '\\' THEN 3 ELSE 4 END AS mrank
                    FROM {lbl_scan} l
                    JOIN {res_scan} er ON er.entity_id = l.entity_id AND er.audience = 'publishable'
                    WHERE {' AND '.join(l_where)} {lbl_aud}
                    ORDER BY mrank ASC, LENGTH(l.label) ASC, eid ASC
                    LIMIT ?
                    """,
                    l_params,
                ).fetchall()
                l_by_kind: dict[str, set[str]] = defaultdict(set)
                for eid, _ekind, _lk, _lbl, _mr in l_rows:
                    if eid:
                        eid_s = str(eid)
                        l_by_kind[_infer_kind_for_id(eid_s)].add(eid_s)
                l_summaries = _fetch_publishable_summary_map_duckdb(
                    con,
                    orgs_scan=orgs_scan,
                    people_scan=people_scan,
                    gov_scan=gov_scan,
                    entity_ids_by_kind=l_by_kind,
                )
                l_states: dict[str, str | None] = {}
                if normalized_state is not None and orgs_scan is not None and l_by_kind.get("organization"):
                    oids = sorted(l_by_kind["organization"])
                    o_ph = ", ".join("?" for _ in oids)
                    for oid, st in con.execute(
                        f"SELECT org_id, state FROM {orgs_scan} WHERE org_id IN ({o_ph}) AND audience = 'publishable'",
                        oids,
                    ).fetchall():
                        l_states[str(oid)] = str(st).upper() if st else None
                for eid, _ekind, lkind, lbl, mrank in l_rows:
                    eid_str = str(eid)
                    if eid_str not in l_summaries:
                        continue
                    if normalized_state is not None and l_states.get(eid_str) != normalized_state:
                        continue
                    summ = l_summaries[eid_str]
                    raw_candidates.append(
                        {
                            "_rank": int(mrank),
                            "entity_id": eid_str,
                            "entity_kind": summ["entity_kind"],
                            "identity_tier": summ["identity_tier"],
                            "canonical_name": summ["canonical_name"],
                            **(
                                {"primary_role": summ["role_or_kind"]}
                                if summ["entity_kind"] == "person"
                                else {"org_kind": summ["role_or_kind"]}
                            ),
                            "state": l_states.get(eid_str),
                            "status": summ["status"],
                            "match_basis": f"label:{lkind or 'alias'}",
                            "matched_source": "entity_labels",
                            "matched_text": str(lbl),
                            "audience": REQUIRED_AUDIENCE,
                        }
                    )

            # 5. Government units
            if gov_scan is not None and normalized_state is None:
                _append_gov_unit_search_candidates(
                    con,
                    gov_scan=gov_scan,
                    gov_codes_scan=_sql_parquet(gov_codes_paths) if gov_codes_paths else None,
                    q_lower=q_lower,
                    like_prefix=like_prefix,
                    like_sub=like_sub,
                    normalized_system=normalized_system,
                    limit=result_limit,
                    out=raw_candidates,
                )

    raw_candidates.sort(
        key=lambda item: (
            item["_rank"],
            len(str(item.get("canonical_name") or "")),
            str(item.get("entity_id") or ""),
        )
    )
    deduped: list[dict[str, Any]] = []
    seen_eids: set[str] = set()
    for item in raw_candidates:
        eid = item["entity_id"]
        if eid in seen_eids:
            continue
        seen_eids.add(eid)
        cleaned = {k: v for k, v in item.items() if k != "_rank"}
        deduped.append(cleaned)

    truncated = len(deduped) > result_limit
    final_results = deduped[:result_limit]

    provenance = pub.provenance(used_tables)
    if se_paths and pub.search_entities is not None:
        spin = pub.search_entities
        provenance["search_entities"] = {
            "rows": spin.rows,
            "bytes": spin.size,
            "sha256": spin.sha256,
            "partition_keys": list(spin.partition_keys),
            "part_count": len(spin.parts),
            "queried_part_count": len(se_paths),
        }

    return {
        "status": "ok",
        "schema_version": SEARCH_SCHEMA_VERSION,
        "query": cleaned_query,
        "search_backend": search_backend,
        "filters": {
            "entity_kind": entity_kind,
            "source_system": normalized_system,
            "state": normalized_state,
            "limit": result_limit,
        },
        "count": len(final_results),
        "truncated": truncated,
        "results": final_results,
        **({"budget_notes": budget_notes} if budget_notes else {}),
        "privacy": pub.privacy_metadata(),
        "provenance": provenance,
    }


def _append_gov_unit_search_candidates(
    con: duckdb.DuckDBPyConnection,
    *,
    gov_scan: str,
    gov_codes_scan: str | None,
    q_lower: str,
    like_prefix: str,
    like_sub: str,
    normalized_system: str | None,
    limit: int,
    out: list[dict[str, Any]],
) -> None:
    if normalized_system is None:
        for gid, cname, ukind, mrank in con.execute(
            f"""
            SELECT gov_unit_id, canonical_name, unit_kind,
                   CASE
                       WHEN LOWER(gov_unit_id) = ? THEN 0
                       WHEN LOWER(canonical_name) = ? THEN 2
                       WHEN LOWER(canonical_name) LIKE ? ESCAPE '\\' THEN 3
                       ELSE 4
                   END AS mrank
            FROM {gov_scan}
            WHERE audience = 'publishable'
              AND (LOWER(gov_unit_id) = ? OR LOWER(canonical_name) LIKE ? ESCAPE '\\')
            ORDER BY mrank ASC, LENGTH(canonical_name) ASC, gov_unit_id ASC
            LIMIT ?
            """,
            [q_lower, q_lower, like_prefix, q_lower, like_sub, limit],
        ).fetchall():
            gid_str = str(gid)
            out.append(
                {
                    "_rank": int(mrank),
                    "entity_id": gid_str,
                    "entity_kind": "gov_unit",
                    "identity_tier": _identity_tier(gid_str),
                    "canonical_name": cname,
                    "unit_kind": ukind,
                    "state": None,
                    "status": "active",
                    "match_basis": "exact_entity_id" if mrank == 0 else "canonical_name",
                    "matched_source": "government_units",
                    "matched_text": str(cname or gid_str),
                    "audience": REQUIRED_AUDIENCE,
                }
            )
    if gov_codes_scan is not None:
        gc_cols = _table_columns(con, gov_codes_scan)
        gc_aud = "AND gc.audience = 'publishable'" if "audience" in gc_cols else ""
        gc_where = ["LOWER(gc.source_identifier) LIKE ? ESCAPE '\\'"]
        gc_params: list[Any] = [q_lower, like_sub]
        if normalized_system is not None:
            gc_where.append("gc.source_system = ?")
            gc_params.append(normalized_system)
        gc_params.append(limit)
        for gid, cname, ukind, ssys, sident, mrank in con.execute(
            f"""
            SELECT g.gov_unit_id, g.canonical_name, g.unit_kind,
                   gc.source_system, gc.source_identifier,
                   CASE WHEN LOWER(gc.source_identifier) = ? THEN 1 ELSE 4 END AS mrank
            FROM {gov_codes_scan} gc
            JOIN {gov_scan} g ON g.gov_unit_id = gc.gov_unit_id AND g.audience = 'publishable'
            WHERE {' AND '.join(gc_where)} {gc_aud}
            ORDER BY mrank ASC, g.gov_unit_id ASC
            LIMIT ?
            """,
            gc_params,
        ).fetchall():
            gid_str = str(gid)
            out.append(
                {
                    "_rank": int(mrank),
                    "entity_id": gid_str,
                    "entity_kind": "gov_unit",
                    "identity_tier": _identity_tier(gid_str),
                    "canonical_name": cname,
                    "unit_kind": ukind,
                    "state": None,
                    "status": "active",
                    "match_basis": f"identifier:{ssys}",
                    "matched_source": "government_unit_codes",
                    "matched_text": str(sident),
                    "matched_identifier": {
                        "source_system": str(ssys),
                        "source_identifier": str(sident),
                        "external_url": resolve_external_url(str(ssys), str(sident)),
                    },
                    "audience": REQUIRED_AUDIENCE,
                }
            )


# ---------------------------------------------------------------------------
# Tool 5: entity_shared_neighbors (bounded CSR graph traversal)
# ---------------------------------------------------------------------------


def _resolve_graph_node_with_redirect(
    con: duckdb.DuckDBPyConnection,
    *,
    eid: str,
    nodes_scan: str,
    res_scan: str | None,
    redir_scan: str | None,
    redir_has_audience: bool,
    hub_class_expr: str = "NULL",
) -> tuple[str, tuple[Any, ...] | None]:
    row = con.execute(
        f"SELECT node_idx, entity_id, entity_kind, canonical_name, link_degree, strict_degree, "
        f"{hub_class_expr} AS hub_class "
        f"FROM {nodes_scan} WHERE entity_id = ? LIMIT 1",
        [eid],
    ).fetchone()
    if row is not None:
        return eid, row
    target: str | None = None
    if res_scan is not None:
        rrow = con.execute(
            f"SELECT current_entity_id FROM {res_scan} "
            "WHERE entity_id = ? AND resolution_status = 'redirected' "
            "  AND current_entity_id IS NOT NULL AND audience = 'publishable' LIMIT 1",
            [eid],
        ).fetchone()
        if rrow is not None and rrow[0]:
            target = str(rrow[0])
    if target is None and redir_scan is not None and redir_has_audience:
        drow = con.execute(
            f"SELECT current_id FROM {redir_scan} "
            "WHERE superseded_id = ? AND current_id IS NOT NULL AND audience = 'publishable' LIMIT 1",
            [eid],
        ).fetchone()
        if drow is not None and drow[0]:
            target = str(drow[0])
    if not target:
        return eid, None
    trow = con.execute(
        f"SELECT node_idx, entity_id, entity_kind, canonical_name, link_degree, strict_degree, "
        f"{hub_class_expr} AS hub_class "
        f"FROM {nodes_scan} WHERE entity_id = ? LIMIT 1",
        [target],
    ).fetchone()
    return (target, trow) if trow is not None else (eid, None)


def _format_graph_node(row: tuple[Any, ...] | None, *, include_assumed_open: bool) -> dict[str, Any] | None:
    if row is None:
        return None
    nidx, eid, ekind, cname, ldeg, sdeg = row[:6]
    hub_cls = row[6] if len(row) > 6 else None
    eid_str = str(eid)
    summary: dict[str, Any] = {
        "node_idx": int(nidx),
        "entity_id": eid_str,
        "entity_kind": _node_kind_label(ekind, eid_str),
        "identity_tier": _identity_tier(eid_str),
        "canonical_name": str(cname) if cname is not None else "",
        "link_degree": int(ldeg),
        "strict_degree": int(sdeg),
        "degree": int(ldeg if include_assumed_open else sdeg),
    }
    if hub_cls is not None:
        summary["hub_class"] = str(hub_cls) if isinstance(hub_cls, str) else hub_cls
    return summary


def _enrich_csr_edges_with_locators(
    *,
    pub: SpicyEntitiesPublication,
    edge_map: Mapping[int, dict[str, Any]],
    node_map: Mapping[int, dict[str, Any]],
    touched_rel_types: set[str],
    include_assumed_open: bool,
    cache_dir: Path | str | None,
) -> tuple[dict[tuple[str, str, str, bool], dict[str, Any]], list[str]]:
    hop_evidence: dict[tuple[str, str, str, bool], dict[str, Any]] = {}
    used_tables: list[str] = []
    if not edge_map or not touched_rel_types:
        return hop_evidence, used_tables
    rel_paths = ensure_spicyentities_table_parts_cached(
        pub,
        "projected_relationships",
        partition_filter={"relationship_type": touched_rel_types},
        cache_dir=cache_dir,
    )
    ep_paths: tuple[Path, ...] = ()
    if "relationship_episodes" in pub.tables:
        ep_paths = ensure_spicyentities_table_parts_cached(
            pub,
            "relationship_episodes",
            partition_filter={"relationship_type": touched_rel_types},
            cache_dir=cache_dir,
        )
    if not rel_paths:
        return hop_evidence, used_tables
    used_tables.append("projected_relationships")
    if ep_paths:
        used_tables.append("relationship_episodes")
    endpoint_ids = sorted(
        {node_map[e["src_idx"]]["entity_id"] for e in edge_map.values() if e["src_idx"] in node_map}
        | {node_map[e["dst_idx"]]["entity_id"] for e in edge_map.values() if e["dst_idx"] in node_map}
    )
    rt_sorted = sorted(touched_rel_types)
    if not endpoint_ids:
        return hop_evidence, used_tables

    with _open_hardened_duckdb((*rel_paths, *ep_paths)) as con:
        rel_scan = _relationship_scan(rel_paths)
        ep_ph = ", ".join("?" for _ in endpoint_ids)
        rt_ph = ", ".join("?" for _ in rt_sorted)
        assumed_clause = "" if include_assumed_open else " AND COALESCE(assumed_open, FALSE) = FALSE"
        rel_rows = con.execute(
            f"""
            SELECT relationship_key, relationship_type, subject_entity_id, object_entity_id,
                   role_detail, asserted_by, episode_count, episode_evidence,
                   COALESCE(assumed_open, FALSE) AS assumed_open
            FROM {rel_scan}
            WHERE audience = 'publishable'
              AND COALESCE(is_current, FALSE) = TRUE
              AND COALESCE(conflict, FALSE) = FALSE{assumed_clause}
              AND relationship_type IN ({rt_ph})
              AND subject_entity_id IN ({ep_ph})
              AND object_entity_id IN ({ep_ph})
            ORDER BY relationship_key ASC
            """,
            [*rt_sorted, *endpoint_ids, *endpoint_ids],
        ).fetchall()
        rkeys_all: set[str] = set()
        grouped_rels: dict[tuple[str, str, str, bool], list[tuple[Any, ...]]] = defaultdict(list)
        for rrow in rel_rows:
            rk = str(rrow[0])
            rkeys_all.add(rk)
            grouped_rels[(str(rrow[2]), str(rrow[3]), str(rrow[1]), bool(rrow[8]))].append(rrow)
        locs_by_rkey = _fetch_episode_locators_duckdb(con, ep_paths, rkeys_all)

        for hop_key, rows_for_hop in grouped_rels.items():
            rkeys: list[str] = []
            locs: set[str] = set()
            role_detail: str | None = None
            asserted_by: str | None = None
            for rk, _rt, _sid, _oid, rdet, ab, ecnt, eev, _aopen in rows_for_hop:
                rk_str = str(rk)
                rkeys.append(rk_str)
                if role_detail is None and rdet is not None:
                    role_detail = str(rdet)
                if asserted_by is None and ab is not None:
                    asserted_by = str(ab)
                locs.update(locs_by_rkey.get(rk_str, ()))
                locs.update(_extract_episode_evidence_locators(eev, ecnt))
            hop_evidence[hop_key] = {
                "relationship_keys": sorted(set(rkeys)),
                "role_detail": role_detail,
                "asserted_by": asserted_by,
                "locators": sorted(locs),
            }
    return hop_evidence, used_tables


def query_entity_shared_neighbors(
    *,
    entity_id_a: str,
    entity_id_b: str | None = None,
    relationship_families: Sequence[str] | None = None,
    include_assumed_open: bool = False,
    max_connector_degree: int = 250,
    limit: int = 20,
    pointer_url: str | None = None,
    cache_dir: Path | str | None = None,
    allow_loopback_http: bool | None = None,
) -> dict[str, Any]:
    """Traverse verified CSR graph artifacts to find shared connectors (pairwise) or shared-connector peers (single entity)."""
    req_a = normalize_entity_id(entity_id_a)
    req_b = normalize_entity_id(entity_id_b) if entity_id_b is not None else None
    if req_b is not None and req_a == req_b:
        raise ValueError("entity_id_a and entity_id_b must be distinct entities.")
    families = _validate_relationship_families(relationship_families)
    if not isinstance(include_assumed_open, bool):
        raise ValueError("Invalid include_assumed_open; expected a boolean.")
    deg_cap = _validate_int_range(max_connector_degree, name="max_connector_degree", lo=10, hi=5000)
    result_limit = _validate_int_range(limit, name="limit", lo=1, hi=50)

    pub = load_spicyentities_publication(pointer_url=pointer_url, allow_loopback_http=allow_loopback_http)
    if pub.graph_artifacts is None:
        return {
            "status": "unavailable",
            "schema_version": SHARED_NEIGHBORS_SCHEMA_VERSION,
            "audience": REQUIRED_AUDIENCE,
            "mode": "pairwise" if req_b is not None else "peers",
            "reason": (
                "Current SpicyEntities publication does not publish graphArtifacts "
                "(graph_nodes.parquet / graph_topology.parquet)."
            ),
            "entity_id_a": req_a,
            "entity_id_b": req_b,
            "privacy": pub.privacy_metadata(),
            "provenance": pub.provenance(()),
        }

    preferred_shard = families[0] if families is not None and len(families) == 1 else None
    nodes_path, topo_path, shard_label = ensure_spicyentities_graph_artifacts_cached(
        pub,
        family_shard=preferred_shard,
        prefer_active=(preferred_shard is None),
        cache_dir=cache_dir,
    )
    res_paths = ensure_spicyentities_table_parts_cached(pub, "entity_resolution", cache_dir=cache_dir)
    redir_paths = (
        ensure_spicyentities_table_parts_cached(pub, "entity_redirects", cache_dir=cache_dir)
        if "entity_redirects" in pub.tables
        else ()
    )
    derived_uc_path = ensure_spicyentities_derived_table_cached(pub, "ultimate_controllers", cache_dir=cache_dir)

    nodes_scan = _sql_parquet(nodes_path)
    topo_scan = _sql_parquet(topo_path)
    res_scan = _sql_parquet(res_paths) if res_paths else None
    redir_scan = _sql_parquet(redir_paths) if redir_paths else None

    graph_paths: list[Path] = [nodes_path, topo_path, *res_paths, *redir_paths]
    if derived_uc_path is not None:
        graph_paths.append(derived_uc_path)

    mode = "pairwise" if req_b is not None else "peers"
    pairwise_rows: list[tuple[Any, ...]] = []
    peer_rows: list[tuple[Any, ...]] = []
    derived_shared_uc: dict[str, Any] | None = None
    node_map: dict[int, dict[str, Any]] = {}
    edge_map: dict[int, dict[str, Any]] = {}
    touched_rel_types: set[str] = set()

    with _open_hardened_duckdb(graph_paths) as con:
        vocab = _read_topology_rel_type_vocab(con, topo_path, topo_scan=topo_scan)
        nodes_cols = _table_columns(con, nodes_scan)
        hub_class_expr = "hub_class" if "hub_class" in nodes_cols else "NULL"
        redir_has_audience = bool(redir_scan is not None and "audience" in _table_columns(con, redir_scan))

        resolved_a, row_a = _resolve_graph_node_with_redirect(
            con,
            eid=req_a,
            nodes_scan=nodes_scan,
            res_scan=res_scan,
            redir_scan=redir_scan,
            redir_has_audience=redir_has_audience,
            hub_class_expr=hub_class_expr,
        )
        resolved_b: str | None = None
        row_b: tuple[Any, ...] | None = None
        if req_b is not None:
            resolved_b, row_b = _resolve_graph_node_with_redirect(
                con,
                eid=req_b,
                nodes_scan=nodes_scan,
                res_scan=res_scan,
                redir_scan=redir_scan,
                redir_has_audience=redir_has_audience,
                hub_class_expr=hub_class_expr,
            )

        summary_a = _format_graph_node(row_a, include_assumed_open=include_assumed_open)
        summary_b = _format_graph_node(row_b, include_assumed_open=include_assumed_open)

        allowed_rel_type_ids: list[int] | None = None
        if families is not None:
            allowed_rel_type_ids = [idx for idx, pred in enumerate(vocab) if predicate_in_families(pred, families)]

        flag_filter = (
            "((CAST(flags AS UINTEGER) & 32) <> 0 "
            "AND (CAST(flags AS UINTEGER) & 16) = 0 "
            "AND (CAST(flags AS UINTEGER) & 8) = 0 "
            "AND (CAST(flags AS UINTEGER) & 4) = 0 "
            "AND (CAST(flags AS UINTEGER) & 128) = 0)"
            if include_assumed_open
            else "((CAST(flags AS UINTEGER) & 64) <> 0 "
            "AND (CAST(flags AS UINTEGER) & 16) = 0 "
            "AND (CAST(flags AS UINTEGER) & 8) = 0 "
            "AND (CAST(flags AS UINTEGER) & 4) = 0 "
            "AND (CAST(flags AS UINTEGER) & 128) = 0)"
        )
        rel_filter_sql = ""
        rel_params: list[Any] = []
        if allowed_rel_type_ids is not None:
            if allowed_rel_type_ids:
                rel_ph = ", ".join("?" for _ in allowed_rel_type_ids)
                rel_filter_sql = f" AND rel_type_id IN ({rel_ph})"
                rel_params = list(allowed_rel_type_ids)
            else:
                rel_filter_sql = " AND FALSE"
        deg_col = "link_degree" if include_assumed_open else "strict_degree"

        needed_nodes: set[int] = set()
        needed_edges: set[int] = set()
        if row_a is not None:
            a_idx = int(row_a[0])
            needed_nodes.add(a_idx)
            if mode == "pairwise":
                if row_b is not None and int(row_b[0]) != a_idx:
                    b_idx = int(row_b[0])
                    needed_nodes.add(b_idx)
                    # Push endpoint filter BEFORE (u, v) deduplication so DuckDB never sorts the full CSR graph.
                    pairwise_sql = f"""
                    WITH incident AS (
                        SELECT src_idx, dst_idx, edge_idx
                        FROM {topo_scan}
                        WHERE {flag_filter}{rel_filter_sql}
                          AND src_idx <> dst_idx
                          AND (src_idx IN (?::INT, ?::INT) OR dst_idx IN (?::INT, ?::INT))
                    ),
                    undirected AS (
                        SELECT u, v, edge_idx, dir
                        FROM (
                            SELECT src_idx AS u, dst_idx AS v, edge_idx, 1::TINYINT AS dir
                            FROM incident
                            WHERE src_idx IN (?::INT, ?::INT)
                            UNION ALL
                            SELECT dst_idx AS u, src_idx AS v, edge_idx, -1::TINYINT AS dir
                            FROM incident
                            WHERE dst_idx IN (?::INT, ?::INT)
                        )
                        WHERE u <> v
                        QUALIFY row_number() OVER (PARTITION BY u, v ORDER BY edge_idx ASC) = 1
                    )
                    SELECT m.node_idx AS conn_idx,
                           m.{deg_col} AS conn_deg,
                           ea.edge_idx AS edge_a,
                           ea.dir AS dir_a,
                           eb.edge_idx AS edge_b,
                           eb.dir AS dir_b
                    FROM undirected ea
                    JOIN undirected eb ON eb.v = ea.v AND eb.u = ?::INT
                    JOIN {nodes_scan} m ON m.node_idx = ea.v
                    WHERE ea.u = ?::INT
                      AND ea.v <> ?::INT
                      AND ea.v <> ?::INT
                      AND m.{deg_col} >= 2
                      AND m.{deg_col} <= ?::INT
                    ORDER BY conn_deg ASC, conn_idx ASC
                    LIMIT ?::INT
                    """
                    pairwise_rows = con.execute(
                        pairwise_sql,
                        [
                            *rel_params,
                            a_idx,
                            b_idx,
                            a_idx,
                            b_idx,
                            a_idx,
                            b_idx,
                            a_idx,
                            b_idx,
                            b_idx,
                            a_idx,
                            a_idx,
                            b_idx,
                            deg_cap,
                            result_limit,
                        ],
                    ).fetchall()
                    for conn_idx, _cdeg, edge_a, _dir_a, edge_b, _dir_b in pairwise_rows:
                        needed_nodes.add(int(conn_idx))
                        needed_edges.add(int(edge_a))
                        needed_edges.add(int(edge_b))
            else:
                connector_scan_cap = min(_MAX_SHARED_CONNECTOR_SCAN, max(20, 50_000 // max(1, deg_cap)))
                # Push endpoint filters BEFORE deduplication & skip degree-1 leaves (deg >= 2) to prevent starvation.
                peers_sql = f"""
                WITH a_incident AS (
                    SELECT u, v, edge_idx, dir
                    FROM (
                        SELECT src_idx AS u, dst_idx AS v, edge_idx, 1::TINYINT AS dir
                        FROM {topo_scan}
                        WHERE {flag_filter}{rel_filter_sql}
                          AND src_idx = ?::INT AND dst_idx <> ?::INT
                        UNION ALL
                        SELECT dst_idx AS u, src_idx AS v, edge_idx, -1::TINYINT AS dir
                        FROM {topo_scan}
                        WHERE {flag_filter}{rel_filter_sql}
                          AND dst_idx = ?::INT AND src_idx <> ?::INT
                    )
                    QUALIFY row_number() OVER (PARTITION BY u, v ORDER BY edge_idx ASC) = 1
                ),
                my_connectors AS (
                    SELECT ea.v AS conn_idx, m.{deg_col} AS conn_deg, ea.edge_idx AS edge_a, ea.dir AS dir_a
                    FROM a_incident ea
                    JOIN {nodes_scan} m ON m.node_idx = ea.v
                    WHERE m.{deg_col} >= 2
                      AND m.{deg_col} <= ?::INT
                    ORDER BY conn_deg ASC, conn_idx ASC
                    LIMIT ?::INT
                ),
                conn_ids AS (
                    SELECT conn_idx FROM my_connectors
                ),
                conn_incident AS (
                    SELECT u, v, edge_idx, dir
                    FROM (
                        SELECT src_idx AS u, dst_idx AS v, edge_idx, 1::TINYINT AS dir
                        FROM {topo_scan}
                        WHERE {flag_filter}{rel_filter_sql}
                          AND src_idx <> dst_idx
                          AND src_idx IN (SELECT conn_idx FROM conn_ids)
                          AND dst_idx <> ?::INT
                        UNION ALL
                        SELECT dst_idx AS u, src_idx AS v, edge_idx, -1::TINYINT AS dir
                        FROM {topo_scan}
                        WHERE {flag_filter}{rel_filter_sql}
                          AND src_idx <> dst_idx
                          AND dst_idx IN (SELECT conn_idx FROM conn_ids)
                          AND src_idx <> ?::INT
                    )
                    WHERE u <> v
                    QUALIFY row_number() OVER (PARTITION BY u, v ORDER BY edge_idx ASC) = 1
                ),
                two_hop AS (
                    SELECT ep.v AS peer_idx,
                           c.conn_idx,
                           c.conn_deg,
                           c.edge_a,
                           c.dir_a,
                           ep.edge_idx AS edge_p,
                           (-ep.dir)::TINYINT AS dir_p
                    FROM my_connectors c
                    JOIN conn_incident ep ON ep.u = c.conn_idx
                    WHERE ep.v <> ?::INT AND ep.v <> c.conn_idx
                ),
                ranked_peers AS (
                    SELECT peer_idx,
                           COUNT(DISTINCT conn_idx)::BIGINT AS shared_connector_count,
                           SUM(1.0 / log2(greatest(conn_deg, 2))) AS rarity_score
                    FROM two_hop
                    GROUP BY peer_idx
                    ORDER BY shared_connector_count DESC, round(rarity_score, 9) DESC, peer_idx ASC
                    LIMIT ?::INT
                ),
                top_connectors AS (
                    SELECT th.peer_idx,
                           rp.shared_connector_count,
                           rp.rarity_score,
                           th.conn_idx,
                           th.conn_deg,
                           th.edge_a,
                           th.dir_a,
                           th.edge_p,
                           th.dir_p
                    FROM two_hop th
                    JOIN ranked_peers rp ON rp.peer_idx = th.peer_idx
                    QUALIFY row_number() OVER (
                        PARTITION BY th.peer_idx ORDER BY th.conn_deg ASC, th.conn_idx ASC
                    ) <= ?::INT
                )
                SELECT peer_idx, shared_connector_count, rarity_score,
                       conn_idx, conn_deg, edge_a, dir_a, edge_p, dir_p
                FROM top_connectors
                ORDER BY shared_connector_count DESC, round(rarity_score, 9) DESC, peer_idx ASC, conn_deg ASC, conn_idx ASC
                """
                peer_rows = con.execute(
                    peers_sql,
                    [
                        *rel_params,
                        a_idx,
                        a_idx,
                        *rel_params,
                        a_idx,
                        a_idx,
                        deg_cap,
                        connector_scan_cap,
                        *rel_params,
                        a_idx,
                        *rel_params,
                        a_idx,
                        a_idx,
                        result_limit,
                        _MAX_SHARED_CONNECTORS_PER_PEER,
                    ],
                ).fetchall()
                for p_idx, _scnt, _rscore, conn_idx, _cdeg, edge_a, _da, edge_p, _dp in peer_rows:
                    needed_nodes.add(int(p_idx))
                    needed_nodes.add(int(conn_idx))
                    needed_edges.add(int(edge_a))
                    needed_edges.add(int(edge_p))

        # Check optional derived_ultimate_controllers.parquet for shared ultimate controller context
        if derived_uc_path is not None and (families is None or "ownership_control" in families):
            duc_scan = _sql_parquet(derived_uc_path)
            uc_a = con.execute(
                f"""
                SELECT ultimate_controller_entity_id, method_version, control_status, integrated_ownership_share
                FROM {duc_scan}
                WHERE subject_entity_id = ? AND assertion_basis = 'derived' AND audience = 'publishable'
                  AND ultimate_controller_entity_id IS NOT NULL
                LIMIT 1
                """,
                [resolved_a],
            ).fetchone()
            if uc_a is not None:
                uc_id = str(uc_a[0])
                pub_uc = _filter_publishable_ids_duckdb(
                    con,
                    res_scan=res_scan,
                    orgs_scan=None,
                    people_scan=None,
                    gov_scan=None,
                    candidate_ids=[uc_id],
                )
                if uc_id in pub_uc:
                    uc_node_row = con.execute(
                        f"SELECT node_idx, entity_id, entity_kind, canonical_name, link_degree, strict_degree, "
                        f"{hub_class_expr} AS hub_class "
                        f"FROM {nodes_scan} WHERE entity_id = ? LIMIT 1",
                        [uc_id],
                    ).fetchone()
                    uc_info = (
                        _format_graph_node(uc_node_row, include_assumed_open=include_assumed_open)
                        if uc_node_row is not None
                        else {
                            "entity_id": uc_id,
                            "entity_kind": _infer_kind_for_id(uc_id),
                            "identity_tier": _identity_tier(uc_id),
                        }
                    )
                    if mode == "pairwise" and resolved_b is not None and resolved_b != resolved_a:
                        uc_b = con.execute(
                            f"""
                            SELECT ultimate_controller_entity_id, method_version, control_status, integrated_ownership_share
                            FROM {duc_scan}
                            WHERE subject_entity_id = ? AND assertion_basis = 'derived' AND audience = 'publishable'
                              AND ultimate_controller_entity_id = ?
                            LIMIT 1
                            """,
                            [resolved_b, uc_id],
                        ).fetchone()
                        if uc_b is not None:
                            derived_shared_uc = {
                                "assertion_basis": "derived",
                                "method_version": str(uc_a[1]),
                                "ultimate_controller_entity_id": uc_id,
                                "ultimate_controller": uc_info,
                                "entity_a_share": round(float(uc_a[3]), 6),
                                "entity_b_share": round(float(uc_b[3]), 6),
                                "entity_a_control_status": str(uc_a[2]),
                                "entity_b_control_status": str(uc_b[2]),
                            }
                    elif mode == "peers":
                        sib_rows = con.execute(
                            f"""
                            SELECT d.subject_entity_id, d.control_status, d.integrated_ownership_share,
                                   n.node_idx, n.entity_kind, n.canonical_name, n.link_degree, n.strict_degree
                            FROM {duc_scan} d
                            LEFT JOIN {nodes_scan} n ON n.entity_id = d.subject_entity_id
                            WHERE d.ultimate_controller_entity_id = ?
                              AND d.subject_entity_id <> ?
                              AND d.assertion_basis = 'derived'
                              AND d.audience = 'publishable'
                            ORDER BY d.integrated_ownership_share DESC, d.subject_entity_id ASC
                            LIMIT ?
                            """,
                            [uc_id, resolved_a, result_limit],
                        ).fetchall()
                        sib_ids = [str(r[0]) for r in sib_rows]
                        pub_sibs = _filter_publishable_ids_duckdb(
                            con,
                            res_scan=res_scan,
                            orgs_scan=None,
                            people_scan=None,
                            gov_scan=None,
                            candidate_ids=sib_ids,
                        )
                        siblings_out = []
                        for sid, cstat, share, nidx, ekind, cname, ldeg, sdeg in sib_rows:
                            sid_str = str(sid)
                            if sid_str not in pub_sibs:
                                continue
                            siblings_out.append(
                                {
                                    "entity_id": sid_str,
                                    "entity_kind": _node_kind_label(ekind, sid_str)
                                    if ekind is not None
                                    else _infer_kind_for_id(sid_str),
                                    "identity_tier": _identity_tier(sid_str),
                                    "canonical_name": str(cname) if cname is not None else None,
                                    "control_status": str(cstat),
                                    "integrated_ownership_share": round(float(share), 6),
                                }
                            )
                        if siblings_out:
                            derived_shared_uc = {
                                "assertion_basis": "derived",
                                "method_version": str(uc_a[1]),
                                "ultimate_controller_entity_id": uc_id,
                                "ultimate_controller": uc_info,
                                "entity_a_share": round(float(uc_a[3]), 6),
                                "sibling_count": len(siblings_out),
                                "siblings": siblings_out,
                            }

        if needed_nodes:
            n_list = sorted(needed_nodes)
            n_ph = ", ".join("?" for _ in n_list)
            for nrow in con.execute(
                f"SELECT node_idx, entity_id, entity_kind, canonical_name, link_degree, strict_degree, "
                f"{hub_class_expr} AS hub_class "
                f"FROM {nodes_scan} WHERE node_idx IN ({n_ph})",
                n_list,
            ).fetchall():
                nsum = _format_graph_node(nrow, include_assumed_open=include_assumed_open)
                assert nsum is not None
                node_map[int(nrow[0])] = nsum

        if needed_edges:
            e_list = sorted(needed_edges)
            e_ph = ", ".join("?" for _ in e_list)
            for erow in con.execute(
                f"SELECT edge_idx, src_idx, dst_idx, rel_type_id, flags, "
                f"       CAST(valid_from AS VARCHAR), CAST(valid_through AS VARCHAR), episode_count "
                f"FROM {topo_scan} WHERE edge_idx IN ({e_ph})",
                e_list,
            ).fetchall():
                eidx, esrc, edst, rtid, flags_val, vfrom, vthru, ep_cnt = erow
                rtid_int = int(rtid)
                pred = vocab[rtid_int] if 0 <= rtid_int < len(vocab) else f"rel_type_{rtid_int}"
                flags_int = int(flags_val)
                touched_rel_types.add(pred)
                edge_map[int(eidx)] = {
                    "edge_idx": int(eidx),
                    "src_idx": int(esrc),
                    "dst_idx": int(edst),
                    "relationship_type": pred,
                    "relationship_family": classify_relationship_family(pred),
                    "flags": flags_int,
                    "valid_from": _to_iso_date(vfrom),
                    "valid_through": _to_iso_date(vthru),
                    "episode_count": int(ep_cnt),
                    "is_current": bool(flags_int & 1),
                    "assumed_open": bool(flags_int & 2),
                    "certainty": "assumed_open" if (flags_int & 2) else "verified_current",
                }

    hop_evidence, used_tables = _enrich_csr_edges_with_locators(
        pub=pub,
        edge_map=edge_map,
        node_map=node_map,
        touched_rel_types=touched_rel_types,
        include_assumed_open=include_assumed_open,
        cache_dir=cache_dir,
    )

    all_locators: set[str] = set()

    def _format_edge(edge_idx: int, edir: int) -> dict[str, Any]:
        edata = edge_map[edge_idx]
        subj = node_map.get(edata["src_idx"])
        obj = node_map.get(edata["dst_idx"])
        subj_id = subj["entity_id"] if subj else ""
        obj_id = obj["entity_id"] if obj else ""
        ev = hop_evidence.get((subj_id, obj_id, edata["relationship_type"], edata["assumed_open"]), {})
        locs = list(ev.get("locators") or ())
        all_locators.update(locs)
        return {
            "edge_idx": edata["edge_idx"],
            "direction": "outgoing" if edir >= 0 else "incoming",
            "relationship_type": edata["relationship_type"],
            "relationship_family": edata["relationship_family"],
            "subject_entity_id": subj_id,
            "subject_name": subj["canonical_name"] if subj else None,
            "object_entity_id": obj_id,
            "object_name": obj["canonical_name"] if obj else None,
            "role_detail": ev.get("role_detail"),
            "valid_from": edata["valid_from"],
            "valid_through": edata["valid_through"],
            "is_current": edata["is_current"],
            "assumed_open": edata["assumed_open"],
            "certainty": edata["certainty"],
            "asserted_by": ev.get("asserted_by"),
            "episode_count": edata["episode_count"],
            "relationship_keys": list(ev.get("relationship_keys") or ()),
            "locators": locs,
        }

    shared_connectors_out: list[dict[str, Any]] = []
    peers_out: list[dict[str, Any]] = []

    if mode == "pairwise":
        for conn_idx, _cdeg, edge_a, dir_a, edge_b, dir_b in pairwise_rows:
            shared_connectors_out.append(
                {
                    "connector": node_map[int(conn_idx)],
                    "edge_from_a": _format_edge(int(edge_a), int(dir_a)),
                    "edge_from_b": _format_edge(int(edge_b), int(dir_b)),
                }
            )
    else:
        peers_grouped: dict[int, dict[str, Any]] = {}
        peer_order: list[int] = []
        for p_idx, scnt, rscore, conn_idx, _cdeg, edge_a, dir_a, edge_p, dir_p in peer_rows:
            pi = int(p_idx)
            if pi not in peers_grouped:
                peer_order.append(pi)
                peers_grouped[pi] = {
                    "peer": node_map[pi],
                    "shared_connector_count": int(scnt),
                    "rarity_score": round(float(rscore), 6),
                    "shared_connectors": [],
                }
            peers_grouped[pi]["shared_connectors"].append(
                {
                    "connector": node_map[int(conn_idx)],
                    "edge_from_a": _format_edge(int(edge_a), int(dir_a)),
                    "edge_from_peer": _format_edge(int(edge_p), int(dir_p)),
                }
            )
        peers_out = [peers_grouped[pi] for pi in peer_order]

    if shard_label == "active" and pub.graph_artifacts.active is not None:
        nodes_pin = pub.graph_artifacts.active.nodes
        topo_pin = pub.graph_artifacts.active.topology
    else:
        nodes_pin = pub.graph_artifacts.nodes
        topo_pin = (
            pub.graph_artifacts.family_shards[shard_label]
            if shard_label != "full" and shard_label in pub.graph_artifacts.family_shards
            else pub.graph_artifacts.topology
        )
    provenance = pub.provenance(used_tables)
    provenance["graph_artifacts"] = {
        "shard": shard_label,
        "nodes": {
            "path": nodes_pin.path,
            "sha256": nodes_pin.sha256,
            "rows": nodes_pin.rows,
        },
        "topology": {
            "path": topo_pin.path,
            "sha256": topo_pin.sha256,
            "rows": topo_pin.rows,
        },
    }
    if derived_uc_path is not None and "ultimate_controllers" in pub.derived_tables:
        dpin = pub.derived_tables["ultimate_controllers"]
        provenance["derived_tables"] = {
            "ultimate_controllers": {
                "path": dpin.path,
                "sha256": dpin.sha256,
                "rows": dpin.rows,
                "assertion_basis": dpin.assertion_basis,
                "method_version": dpin.method_version,
            }
        }

    found = bool(shared_connectors_out or peers_out or derived_shared_uc is not None)
    return {
        "status": "ok",
        "schema_version": SHARED_NEIGHBORS_SCHEMA_VERSION,
        "mode": mode,
        "found": found,
        "requested_entity_id_a": req_a,
        "requested_entity_id_b": req_b,
        "entity_a": summary_a,
        "entity_b": summary_b,
        "filters": {
            "entity_id_a": resolved_a,
            "entity_id_b": resolved_b,
            "relationship_families": list(families) if families is not None else None,
            "include_assumed_open": include_assumed_open,
            "max_connector_degree": deg_cap,
            "limit": result_limit,
        },
        **(
            {
                "shared_connector_count": len(shared_connectors_out),
                "shared_connectors": shared_connectors_out,
                "shared_ultimate_controller": derived_shared_uc,
            }
            if mode == "pairwise"
            else {
                "peer_count": len(peers_out),
                "peers": peers_out,
                "derived_ultimate_controller_peers": derived_shared_uc,
            }
        ),
        "locators": sorted(all_locators),
        "privacy": pub.privacy_metadata(),
        "provenance": provenance,
    }


# ---------------------------------------------------------------------------
# Tool 6: Remote resolve_entity backend (stateless hosted MCP mode)
# ---------------------------------------------------------------------------


def query_remote_resolve_entity(
    *,
    system: str,
    identifier: str,
    entity_kind: Literal["person", "organization", "gov_unit"] | None = None,
    limit: int = 5,
    expected_lock_sha256: str | None = None,
    pointer_url: str | None = None,
    cache_dir: Path | str | None = None,
    allow_loopback_http: bool | None = None,
) -> dict[str, Any]:
    """Resolve an entity by native identifier, entity ID, or name using remote verified ``publication.v2`` shards."""
    norm = normalize_scheme(system)
    ident = identifier.strip()
    result_limit = _validate_int_range(limit, name="limit", lo=1, hi=25)
    if not ident:
        return {
            "status": "ok",
            "source": "remote_publication",
            "resolved": False,
            "reason": "empty_identifier",
            "source_system": norm,
        }

    # Load and pin-verify publication ONCE so downstream calls have zero TOCTOU flip.
    pub = load_spicyentities_publication(
        pointer_url=pointer_url,
        allow_loopback_http=allow_loopback_http,
        expected_lock_sha256=expected_lock_sha256,
    )

    if norm == "name":
        search_res = query_entity_search(
            query=ident,
            entity_kind=entity_kind,
            limit=result_limit,
            expected_lock_sha256=pub.lock_sha256,
            pointer_url=pointer_url,
            cache_dir=cache_dir,
            allow_loopback_http=allow_loopback_http,
            _publication=pub,
        )
        return {
            "status": "ok",
            "source": "remote_publication",
            "resolved": search_res["count"] > 0,
            **{k: v for k, v in search_res.items() if k != "status"},
        }

    if norm == "entity_id":
        try:
            eid = normalize_entity_id(ident)
        except ValueError:
            return {
                "status": "ok",
                "source": "remote_publication",
                "resolved": False,
                "reason": "not_found",
                "entity_id": ident,
                "privacy": pub.privacy_metadata(),
                "provenance": pub.provenance(()),
            }
        dossier = query_entity_dossier(
            entity_id=eid,
            expected_lock_sha256=pub.lock_sha256,
            pointer_url=pointer_url,
            cache_dir=cache_dir,
            allow_loopback_http=allow_loopback_http,
            _publication=pub,
        )
        return {
            "status": "ok",
            "source": "remote_publication",
            "resolved": bool(dossier.get("found")),
            **{k: v for k, v in dossier.items() if k != "status"},
        }

    # Infer single-kind scheme before caching so person lookups never download organizations.parquet (~222 MB)!
    lookup_kind = entity_kind or infer_entity_kind_for_scheme(norm)

    res_paths = ensure_spicyentities_table_parts_cached(pub, "entity_resolution", cache_dir=cache_dir)
    id_paths = (
        ensure_spicyentities_table_parts_cached(
            pub,
            "entity_identifiers",
            partition_filter={"entity_kind": lookup_kind} if lookup_kind in ("person", "organization") else None,
            cache_dir=cache_dir,
        )
        if lookup_kind != "gov_unit"
        else ()
    )
    gov_paths = (
        ensure_spicyentities_table_parts_cached(pub, "government_units", cache_dir=cache_dir)
        if lookup_kind == "gov_unit" and "government_units" in pub.tables
        else ()
    )
    gov_codes_paths = (
        ensure_spicyentities_table_parts_cached(pub, "government_unit_codes", cache_dir=cache_dir)
        if lookup_kind == "gov_unit" and "government_unit_codes" in pub.tables
        else ()
    )
    wit_paths = (
        ensure_spicyentities_table_parts_cached(pub, "witness_appearance_decisions", cache_dir=cache_dir)
        if norm == "ct_witness_appearance" and "witness_appearance_decisions" in pub.tables
        else ()
    )

    used_tables: list[str] = ["entity_resolution"]
    for tname, tpaths in (
        ("entity_identifiers", id_paths),
        ("government_units", gov_paths),
        ("government_unit_codes", gov_codes_paths),
        ("witness_appearance_decisions", wit_paths),
    ):
        if tpaths:
            used_tables.append(tname)

    matches: list[dict[str, Any]] = []
    witness_decisions: list[dict[str, Any]] = []

    if lookup_kind == "gov_unit" and gov_codes_paths and gov_paths:
        with _open_hardened_duckdb((*gov_paths, *gov_codes_paths)) as con:
            gov_scan = _sql_parquet(gov_paths)
            gc_scan = _sql_parquet(gov_codes_paths)
            gc_cols = _table_columns(con, gc_scan)
            gc_aud = "AND gc.audience = 'publishable'" if "audience" in gc_cols else ""
            gc_vf = "CAST(gc.valid_from AS VARCHAR)" if "valid_from" in gc_cols else "NULL::VARCHAR"
            gc_vt = "CAST(gc.valid_through AS VARCHAR)" if "valid_through" in gc_cols else "NULL::VARCHAR"
            rows = con.execute(
                f"""
                SELECT gc.source_system, gc.source_identifier, g.gov_unit_id, g.canonical_name, g.unit_kind,
                       {gc_vf}, {gc_vt}
                FROM {gc_scan} gc
                JOIN {gov_scan} g ON g.gov_unit_id = gc.gov_unit_id AND g.audience = 'publishable'
                WHERE gc.source_system = ? AND gc.source_identifier = ? {gc_aud}
                ORDER BY g.gov_unit_id ASC
                LIMIT ?
                """,
                [norm, ident, result_limit],
            ).fetchall()
            for ssys, sid, gid, cname, ukind, vf, vt in rows:
                gid_str = str(gid)
                matches.append(
                    {
                        "matched_identifier": {
                            "source_system": str(ssys),
                            "source_identifier": str(sid),
                            "entity_kind": "gov_unit",
                            "is_primary": False,
                            "valid_from": vf,
                            "valid_through": vt,
                            "multiplicity": (SCHEME_METADATA.get(str(ssys)) or {}).get("multiplicity"),
                            "external_url": resolve_external_url(str(ssys), str(sid)),
                        },
                        "entity": {
                            "resolved": True,
                            "entity_id": gid_str,
                            "entity_kind": "gov_unit",
                            "identity_tier": _identity_tier(gid_str),
                            "canonical_name": cname,
                            "unit_kind": ukind,
                            "status": "active",
                            "audience": REQUIRED_AUDIENCE,
                        },
                    }
                )
    elif id_paths:
        # Phase 1: Look up matched identifier rows + 1-hop entity_resolution without downloading people/orgs yet.
        with _open_hardened_duckdb((*res_paths, *id_paths, *wit_paths)) as con:
            res_scan = _sql_parquet(res_paths)
            id_scan = _sql_parquet(id_paths)
            id_cols = _table_columns(con, id_scan)
            id_aud = "AND i.audience = 'publishable'" if "audience" in id_cols else ""
            id_prim_sel = "i.is_primary" if "is_primary" in id_cols else "FALSE::BOOLEAN"
            id_vf_sel = "CAST(i.valid_from AS VARCHAR)" if "valid_from" in id_cols else "NULL::VARCHAR"
            id_vt_sel = "CAST(i.valid_through AS VARCHAR)" if "valid_through" in id_cols else "NULL::VARCHAR"
            order_parts: list[str] = []
            if "valid_through" in id_cols:
                order_parts.append("i.valid_through IS NOT NULL")
            if "is_primary" in id_cols:
                order_parts.append("i.is_primary DESC NULLS LAST")
            order_parts.append("resolved_eid ASC")

            sys_cands = _system_candidates(norm, entity_kind)
            sys_ph = ", ".join("?" for _ in sys_cands)
            kind_sql = "AND i.entity_kind = ?" if lookup_kind in ("person", "organization") else ""
            params: list[Any] = [*sys_cands, ident]
            if lookup_kind in ("person", "organization"):
                params.append(lookup_kind)
            params.append(result_limit)

            res_cols = _table_columns(con, res_scan)
            succ_col = "er.successor_entity_ids" if "successor_entity_ids" in res_cols else "NULL::VARCHAR"
            cur_succ_col = (
                "er.current_successor_entity_ids" if "current_successor_entity_ids" in res_cols else "NULL::VARCHAR"
            )
            as_of_col = "CAST(er.as_of AS VARCHAR)" if "as_of" in res_cols else "NULL::VARCHAR"

            id_rows = con.execute(
                f"""
                SELECT i.entity_kind, i.source_system, i.source_identifier,
                       COALESCE(i.person_id, i.org_id) AS raw_eid,
                       {id_prim_sel}, {id_vf_sel}, {id_vt_sel},
                       er.status, er.resolution_status,
                       COALESCE(er.current_entity_id, COALESCE(i.person_id, i.org_id)) AS resolved_eid,
                       {succ_col}, {cur_succ_col}, {as_of_col}
                FROM {id_scan} i
                JOIN {res_scan} er
                  ON er.entity_id = COALESCE(i.person_id, i.org_id)
                 AND er.audience = 'publishable'
                WHERE i.source_system IN ({sys_ph})
                  AND i.source_identifier = ?
                  {kind_sql}
                  {id_aud}
                ORDER BY {', '.join(order_parts)}
                LIMIT ?
                """,
                params,
            ).fetchall()

            if wit_paths:
                wit_scan = _sql_parquet(wit_paths)
                w_rows = con.execute(
                    f"""
                    SELECT decision_event_id, CAST(as_of AS VARCHAR), decision, rule,
                           witness_key, lda_lobbyist_id, meeting_event_id, chamber,
                           ct_person_key_display, disposition, ruling, audience
                    FROM {wit_scan}
                    WHERE audience = 'publishable' AND LOWER(TRIM(witness_key)) = LOWER(?)
                    ORDER BY decision_event_id ASC
                    LIMIT ?
                    """,
                    [ident, result_limit],
                ).fetchall()
                for r in w_rows:
                    witness_decisions.append(
                        {
                            "decision_event_id": r[0],
                            "as_of": r[1],
                            "decision": r[2],
                            "rule": r[3],
                            "witness_key": r[4],
                            "lda_lobbyist_id": r[5],
                            "meeting_event_id": r[6],
                            "chamber": r[7],
                            "ct_person_key_display": r[8],
                            "disposition": r[9],
                            "ruling": r[10],
                            "audience": r[11],
                        }
                    )

        # Phase 2: Infer surviving entity kind AFTER redirect resolution (handles rekinded person <-> org!)
        # and cache ONLY the entity tables actually needed for the matched entities.
        needed_target_kinds = {_infer_kind_for_id(str(row[9])) for row in id_rows if row[9]}
        people_paths = (
            ensure_spicyentities_table_parts_cached(pub, "people", cache_dir=cache_dir)
            if "person" in needed_target_kinds and "people" in pub.tables
            else ()
        )
        orgs_paths = (
            ensure_spicyentities_table_parts_cached(pub, "organizations", cache_dir=cache_dir)
            if "organization" in needed_target_kinds and "organizations" in pub.tables
            else ()
        )
        target_gov_paths = (
            ensure_spicyentities_table_parts_cached(pub, "government_units", cache_dir=cache_dir)
            if "gov_unit" in needed_target_kinds and "government_units" in pub.tables
            else ()
        )
        # If a rekinded redirect crossed kinds, ensure the target kind's entity_identifiers partition is cached too.
        extra_id_paths: list[Path] = list(id_paths)
        for tk in sorted(needed_target_kinds):
            if tk in ("person", "organization") and tk != lookup_kind:
                for p in ensure_spicyentities_table_parts_cached(
                    pub,
                    "entity_identifiers",
                    partition_filter={"entity_kind": tk},
                    cache_dir=cache_dir,
                ):
                    if p not in extra_id_paths:
                        extra_id_paths.append(p)

        for tname, tpaths in (
            ("people", people_paths),
            ("organizations", orgs_paths),
            ("government_units", target_gov_paths),
        ):
            if tpaths and tname not in used_tables:
                used_tables.append(tname)

        if id_rows and (people_paths or orgs_paths or target_gov_paths):
            hydrate_paths = [*extra_id_paths, *people_paths, *orgs_paths, *target_gov_paths]
            with _open_hardened_duckdb(hydrate_paths) as con:
                people_scan = _sql_parquet(people_paths) if people_paths else None
                orgs_scan = _sql_parquet(orgs_paths) if orgs_paths else None
                tgov_scan = _sql_parquet(target_gov_paths) if target_gov_paths else None
                all_id_scan = _sql_parquet(extra_id_paths)
                all_id_cols = _table_columns(con, all_id_scan)
                all_id_aud = "AND audience = 'publishable'" if "audience" in all_id_cols else ""
                all_prim_sel = "is_primary" if "is_primary" in all_id_cols else "FALSE::BOOLEAN"
                all_vf_sel = "CAST(valid_from AS VARCHAR)" if "valid_from" in all_id_cols else "NULL::VARCHAR"
                all_vt_sel = "CAST(valid_through AS VARCHAR)" if "valid_through" in all_id_cols else "NULL::VARCHAR"
                all_prim_order = "is_primary DESC NULLS LAST, " if "is_primary" in all_id_cols else ""

                seen_eids: set[str] = set()
                for (
                    orig_ekind,
                    src_sys,
                    src_id,
                    _raw_eid,
                    is_prim,
                    vf,
                    vt,
                    status,
                    res_status,
                    resolved_eid,
                    succ_ids,
                    cur_succ_ids,
                    as_of_val,
                ) in id_rows:
                    eid_str = str(resolved_eid)
                    if eid_str in seen_eids:
                        continue
                    target_kind = _infer_kind_for_id(eid_str)
                    detail: dict[str, Any] | None = None
                    if target_kind == "person" and people_scan is not None:
                        prow = con.execute(
                            f"SELECT canonical_name, primary_role, birth_year, status "
                            f"FROM {people_scan} WHERE person_id = ? AND audience = 'publishable' LIMIT 1",
                            [eid_str],
                        ).fetchone()
                        if prow is not None:
                            detail = {
                                "canonical_name": prow[0],
                                "primary_role": prow[1],
                                "birth_year": int(prow[2]) if prow[2] is not None else None,
                                "status": prow[3] or status,
                            }
                    elif target_kind == "organization" and orgs_scan is not None:
                        orow = con.execute(
                            f"SELECT canonical_name, org_kind, parent_org_id, state, country, status "
                            f"FROM {orgs_scan} WHERE org_id = ? AND audience = 'publishable' LIMIT 1",
                            [eid_str],
                        ).fetchone()
                        if orow is not None:
                            detail = {
                                "canonical_name": orow[0],
                                "org_kind": orow[1],
                                "parent_org_id": orow[2],
                                "state": orow[3],
                                "country": orow[4],
                                "status": orow[5] or status,
                            }
                    elif target_kind == "gov_unit" and tgov_scan is not None:
                        grow = con.execute(
                            f"SELECT canonical_name, unit_kind, parent_gov_unit_id "
                            f"FROM {tgov_scan} WHERE gov_unit_id = ? AND audience = 'publishable' LIMIT 1",
                            [eid_str],
                        ).fetchone()
                        if grow is not None:
                            detail = {
                                "canonical_name": grow[0],
                                "unit_kind": grow[1],
                                "parent_gov_unit_id": grow[2],
                                "status": "active",
                            }
                    if detail is None:
                        continue
                    seen_eids.add(eid_str)

                    ent_identifiers: list[dict[str, Any]] = []
                    spicygov_links: list[dict[str, str]] = []
                    ct_links: list[dict[str, str]] = []
                    if target_kind in ("person", "organization"):
                        id_col = "person_id" if target_kind == "person" else "org_id"
                        all_id_rows = con.execute(
                            f"""
                            SELECT source_system, source_identifier, {all_prim_sel}, {all_vf_sel}, {all_vt_sel}
                            FROM {all_id_scan}
                            WHERE entity_kind = ? AND {id_col} = ? {all_id_aud}
                            ORDER BY {all_prim_order}source_system ASC, source_identifier ASC
                            LIMIT 100
                            """,
                            [target_kind, eid_str],
                        ).fetchall()
                        for s_name, s_val, s_prim, s_vf, s_vt in all_id_rows:
                            s_name_str, s_val_str = str(s_name), str(s_val)
                            meta = SCHEME_METADATA.get(s_name_str) or {}
                            ent_identifiers.append(
                                {
                                    "source_system": s_name_str,
                                    "label": meta.get("label", s_name_str),
                                    "source_identifier": s_val_str,
                                    "concept": meta.get("concept"),
                                    "multiplicity": meta.get("multiplicity"),
                                    "is_primary": bool(s_prim),
                                    "valid_from": s_vf,
                                    "valid_through": s_vt,
                                    "external_url": resolve_external_url(s_name_str, s_val_str),
                                }
                            )
                            for tbl, col in meta.get("spicygov_tables", ()):
                                spicygov_links.append(
                                    {"table": tbl, "column": col, "value": s_val_str, "source_system": s_name_str}
                                )
                            if meta.get("ct_path"):
                                ct_links.append(
                                    {
                                        "path": meta["ct_path"].replace("$1", quote(s_val_str, safe="")),
                                        "source_system": s_name_str,
                                        "value": s_val_str,
                                    }
                                )

                    src_sys_str = str(src_sys)
                    src_id_str = str(src_id)
                    matches.append(
                        {
                            "matched_identifier": {
                                "source_system": src_sys_str,
                                "source_identifier": src_id_str,
                                "entity_kind": str(orig_ekind),
                                "is_primary": bool(is_prim),
                                "valid_from": vf,
                                "valid_through": vt,
                                "multiplicity": (SCHEME_METADATA.get(src_sys_str) or {}).get("multiplicity"),
                                "external_url": resolve_external_url(src_sys_str, src_id_str),
                            },
                            "entity": {
                                "resolved": True,
                                "entity_id": eid_str,
                                "entity_kind": target_kind,
                                "identity_tier": _identity_tier(eid_str),
                                "resolution_status": res_status,
                                "current_entity_id": eid_str,
                                "successor_entity_ids": _parse_split_ids(succ_ids),
                                "current_successor_entity_ids": _parse_split_ids(cur_succ_ids),
                                "audience": REQUIRED_AUDIENCE,
                                "as_of": as_of_val,
                                **detail,
                                "identifiers": ent_identifiers,
                                "cross_stack_links": {
                                    "spicygov_tables": spicygov_links,
                                    "congressional_tech": ct_links,
                                },
                            },
                        }
                    )

    payload: dict[str, Any] = {
        "status": "ok",
        "source": "remote_publication",
        "resolved": bool(matches),
        "source_system": norm,
        "source_identifier": ident,
        "match_count": len(matches),
        "matches": matches,
        "privacy": pub.privacy_metadata(),
        "provenance": pub.provenance(used_tables),
    }
    if not matches:
        payload["reason"] = "not_found"
    if norm == "ct_witness_appearance":
        payload["witness_decisions"] = witness_decisions
    return payload
