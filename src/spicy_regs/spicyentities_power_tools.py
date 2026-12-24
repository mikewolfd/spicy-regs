"""Strictly ``pyarrow``-free DuckDB power tools for SpicyEntities public releases.

Implements the three additive MCP product tools over cryptographically verified
public SpicyEntities ``publication.v1`` / ``publication.v2`` artifacts:

1. :func:`query_entity_six_degrees` — Two-Tier Progressive Hub-Capped Balanced
   Bidirectional BFS over cached ``graph_nodes.parquet`` + ``graph_topology.parquet``
   (matching ``spicyentities/sql/six_degrees.sql``), with relationship-family
   filtering via Parquet KV metadata ``spicyentities.rel_type_vocab`` and
   verbatim ``relationship_episodes.evidence_locator`` enrichment.
2. :func:`query_entity_dossier` — Pure-DuckDB port of ``spicyentities.dossier.v1``
   over verified ``publication.v2`` shards (supporting ``org:*``, ``person:*``,
   ``gov_unit:*``, ``ref_org:*``, ``ref_person:*``, 1-hop redirects, cycle-safe
   ownership walk, and ``derived_ultimate_controller`` from
   ``derived_ultimate_controllers.parquet`` explicitly badged
   ``assertion_basis="derived"``).
3. :func:`query_entity_power_diff` — Deterministic reader/filter over
   SHA-256-verified static ``spicyentities.power_diff.v1`` JSON snapshots pinned
   by ``publication.v2.json`` (``powerDiff.latest`` / ``history`` / ``index``).

Runtime boundary: stdlib + ``duckdb`` (+ ``spicy_regs.spicyentities_remote_client``)
ONLY — NEVER import ``pyarrow``, ``polars``, ``pandas``, or ``spicyentities``.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Collection, Iterable, Mapping, Sequence
from datetime import date, datetime
import json
from pathlib import Path
import re
from typing import Any, Literal, cast

import duckdb

from spicy_regs.spicyentities_remote_client import (
    MAX_POWER_DIFF_HISTORY,
    REQUIRED_AUDIENCE,
    VALID_RELATIONSHIP_FAMILIES,
    RelationshipFamily,
    SpicyEntitiesAudienceError,
    SpicyEntitiesIntegrityError,
    SpicyEntitiesJsonArtifactPin,
    SpicyEntitiesPublication,
    _open_hardened_duckdb,
    _relationship_episodes,
    _relationship_scan,
    _sql_parquet,
    _sql_parquet_literal,
    ensure_spicyentities_derived_table_cached,
    ensure_spicyentities_graph_artifacts_cached,
    ensure_spicyentities_table_parts_cached,
    fetch_verified_json_artifact,
    load_spicyentities_publication,
    normalize_entity_id,
    parse_power_diff_index_pin,
)

SIX_DEGREES_SCHEMA_VERSION = "spicyentities.six_degrees.v1"
DOSSIER_SCHEMA_VERSION = "spicyentities.dossier.v1"
POWER_DIFF_SCHEMA_VERSION = "spicyentities.power_diff.v1"

PowerDiffBucket = Literal["all", "ownership", "leadership", "lobbying", "sanctions_exclusions"]
VALID_POWER_DIFF_BUCKETS: tuple[PowerDiffBucket, ...] = (
    "all",
    "ownership",
    "leadership",
    "lobbying",
    "sanctions_exclusions",
)
MAX_POWER_DIFF_ENTITY_IDS = 25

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
        }
    ),
    "ownership_control": frozenset(
        {
            "ultimate_parent",
            "gleif_direct_parent",
            "gleif_ultimate_parent",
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
        }
    ),
}

CHILD_TO_PARENT_PREDICATES: frozenset[str] = frozenset(
    {
        "ultimate_parent",
        "gleif_direct_parent",
        "gleif_ultimate_parent",
        "pudl_ex21_subsidiary_of",
        "ror_parent_of",
        "controlled_by_exempt_org",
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
        "cms_ma_parent_of",
        "sec_adv_direct_owner_of",
        "sec_adv_indirect_owner_of",
        "epa_tri_parent_of",
    }
)
OWNERSHIP_TREE_PREDICATES: frozenset[str] = CHILD_TO_PARENT_PREDICATES | PARENT_TO_CHILD_PREDICATES
OWNERSHIP_BUCKET_PREDICATES: frozenset[str] = OWNERSHIP_TREE_PREDICATES | frozenset(
    {
        "ten_percent_owner_of",
        "beneficial_owner_of",
        "cms_chow_successor_of",
        "cms_managing_control_of",
        "affiliated_exempt_org",
        "fiscally_sponsored_by",
        "related_taxable_org",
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
    }
)
LOBBYING_AND_FARA_PREDICATES: frozenset[str] = RELATIONSHIP_FAMILY_PREDICATES["lobbying_fara"]
SANCTIONS_AND_EXCLUSIONS_PREDICATES: frozenset[str] = RELATIONSHIP_FAMILY_PREDICATES["sanctions_exclusions"]


def classify_relationship_family(relationship_type: str) -> str:
    """Classify a SpicyEntities relationship predicate into one of the five graph families."""
    rtype = relationship_type.strip().lower()
    for family, members in RELATIONSHIP_FAMILY_PREDICATES.items():
        if rtype in members:
            return family
    if rtype.startswith(("fara_", "lobby")):
        return "lobbying_fara"
    if any(tok in rtype for tok in ("sanction", "exclusion", "excluded", "debar", "ofac")):
        return "sanctions_exclusions"
    if any(tok in rtype for tok in ("owner", "parent", "subsidiary", "chow")):
        return "ownership_control"
    if any(tok in rtype for tok in ("director", "officer", "manager", "fiduciary", "trustee", "chair")):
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
    if rtype in LOBBYING_AND_FARA_PREDICATES or rtype.startswith(("fara_", "lobby")):
        return "lobbying_and_fara"
    if rtype in SANCTIONS_AND_EXCLUSIONS_PREDICATES or any(
        tok in rtype for tok in ("sanction", "exclusion", "excluded", "debar", "ofac")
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
    if rtype in LOBBYING_AND_FARA_PREDICATES or rtype.startswith(("fara_", "lobby")):
        return "lobbying"
    if rtype in SANCTIONS_AND_EXCLUSIONS_PREDICATES or any(
        tok in rtype for tok in ("sanction", "exclusion", "excluded", "debar", "ofac")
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
        redir_has_audience = bool(redir_scan is not None and "audience" in _table_columns(con, redir_scan))

        # Resolve src/dst nodes in graph_nodes, falling back to 1-hop publishable redirect
        # via entity_resolution or entity_redirects (matching entity_dossier).
        def _resolve_graph_node(eid: str) -> tuple[str, tuple[Any, ...] | None]:
            row = con.execute(
                f"SELECT node_idx, entity_id, entity_kind, canonical_name, link_degree, strict_degree "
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
                f"SELECT node_idx, entity_id, entity_kind, canonical_name, link_degree, strict_degree "
                f"FROM {nodes_scan} WHERE entity_id = ? LIMIT 1",
                [target],
            ).fetchone()
            return (target, trow) if trow is not None else (eid, None)

        resolved_src, src_row = _resolve_graph_node(req_src)
        resolved_dst, dst_row = _resolve_graph_node(req_dst)

        def _node_summary(row: tuple[Any, ...] | None, fallback_id: str) -> dict[str, Any] | None:
            if row is None:
                return None
            nidx, eid, ekind, cname, ldeg, sdeg = row
            eid_str = str(eid)
            return {
                "node_idx": int(nidx),
                "entity_id": eid_str,
                "entity_kind": _node_kind_label(ekind, eid_str),
                "identity_tier": _identity_tier(eid_str),
                "canonical_name": str(cname) if cname is not None else "",
                "link_degree": int(ldeg),
                "strict_degree": int(sdeg),
                "degree": int(ldeg if include_assumed_open else sdeg),
            }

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
                f"SELECT node_idx, entity_id, entity_kind, canonical_name, link_degree, strict_degree "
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
    topo_pin = (
        pub.graph_artifacts.family_shards[shard_label]
        if shard_label != "full" and shard_label in pub.graph_artifacts.family_shards
        else pub.graph_artifacts.topology
    )
    provenance = pub.provenance(used_tables)
    provenance["graph_artifacts"] = {
        "shard": shard_label,
        "nodes": {
            "path": pub.graph_artifacts.nodes.path,
            "sha256": pub.graph_artifacts.nodes.sha256,
            "rows": pub.graph_artifacts.nodes.rows,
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


def query_entity_dossier(
    *,
    entity_id: str,
    as_of: str | None = None,
    include_assumed_open: bool = False,
    include_historical: bool = False,
    max_relationships_per_type: int = 50,
    max_ownership_depth: int = 5,
    pointer_url: str | None = None,
    cache_dir: Path | str | None = None,
    allow_loopback_http: bool | None = None,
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

    pub = load_spicyentities_publication(pointer_url=pointer_url, allow_loopback_http=allow_loopback_http)

    # Cache core identity tables first (strictly SHA-256 + audience verified).
    res_paths = ensure_spicyentities_table_parts_cached(pub, "entity_resolution", cache_dir=cache_dir)
    orgs_paths = ensure_spicyentities_table_parts_cached(pub, "organizations", cache_dir=cache_dir)
    people_paths = ensure_spicyentities_table_parts_cached(pub, "people", cache_dir=cache_dir)
    gov_paths = (
        ensure_spicyentities_table_parts_cached(pub, "government_units", cache_dir=cache_dir)
        if "government_units" in pub.tables
        else ()
    )
    redir_paths = (
        ensure_spicyentities_table_parts_cached(pub, "entity_redirects", cache_dir=cache_dir)
        if "entity_redirects" in pub.tables
        else ()
    )

    used_tables: list[str] = ["entity_resolution", "organizations", "people"]
    if gov_paths:
        used_tables.append("government_units")
    if redir_paths:
        used_tables.append("entity_redirects")

    res_scan = _sql_parquet(res_paths) if res_paths else None
    orgs_scan = _sql_parquet(orgs_paths) if orgs_paths else None
    people_scan = _sql_parquet(people_paths) if people_paths else None
    gov_scan = _sql_parquet(gov_paths) if gov_paths else None
    redir_scan = _sql_parquet(redir_paths) if redir_paths else None

    release_as_of: date | None = None
    resolution_status = "not_found"
    resolved_id: str | None = None
    entity_kind: str | None = None
    split_successors: list[str] = []
    redirected_from: set[str] = set()
    entity_record: dict[str, Any] | None = None

    with _open_hardened_duckdb((*res_paths, *orgs_paths, *people_paths, *gov_paths, *redir_paths)) as con:
        res_row = None
        if res_scan is not None:
            res_cols = _table_columns(con, res_scan)
            succ_col = "successor_entity_ids" if "successor_entity_ids" in res_cols else "NULL"
            cur_succ_col = "current_successor_entity_ids" if "current_successor_entity_ids" in res_cols else "NULL"
            as_of_col = "as_of" if "as_of" in res_cols else "NULL"
            res_row = con.execute(
                f"SELECT entity_id, entity_kind, status, resolution_status, current_entity_id, "
                f"       {succ_col}, {cur_succ_col}, {as_of_col} "
                f"FROM {res_scan} WHERE entity_id = ? AND audience = 'publishable' LIMIT 1",
                [requested_id],
            ).fetchone()

        if res_row is not None:
            entity_kind = str(res_row[1])
            resolution_status = str(res_row[3] or "current")
            curr_eid = str(res_row[4]) if res_row[4] is not None else None
            release_as_of = _parse_date_opt(res_row[7])
            raw_succ = res_row[6] if res_row[6] is not None else res_row[5]

            if resolution_status == "redirected" and curr_eid and curr_eid != requested_id:
                pub_targets = _filter_publishable_ids_duckdb(
                    con,
                    res_scan=res_scan,
                    orgs_scan=orgs_scan,
                    people_scan=people_scan,
                    gov_scan=gov_scan,
                    candidate_ids=[curr_eid],
                )
                if curr_eid not in pub_targets:
                    return _empty_dossier(
                        requested_entity_id=requested_id,
                        pub=pub,
                        as_of_iso=_to_iso_date(explicit_as_of or release_as_of),
                    )
                resolved_id = curr_eid
                redirected_from.add(requested_id)
            elif resolution_status == "split":
                resolved_id = requested_id
                cand_succ = _parse_split_ids(raw_succ)
                if cand_succ:
                    pub_succ = _filter_publishable_ids_duckdb(
                        con,
                        res_scan=res_scan,
                        orgs_scan=orgs_scan,
                        people_scan=people_scan,
                        gov_scan=gov_scan,
                        candidate_ids=cand_succ,
                    )
                    split_successors = sorted(s for s in cand_succ if s in pub_succ)
            else:
                resolved_id = curr_eid or requested_id
        elif redir_scan is not None:
            # 1-hop redirect fallback ONLY when entity_redirects carries audience='publishable'
            # and the target current_id is positively verified publishable.
            redir_cols = _table_columns(con, redir_scan)
            if "audience" in redir_cols:
                rrow = con.execute(
                    f"SELECT entity_kind, current_id FROM {redir_scan} "
                    "WHERE superseded_id = ? AND audience = 'publishable' LIMIT 1",
                    [requested_id],
                ).fetchone()
                if rrow is not None and rrow[1]:
                    target_id = str(rrow[1])
                    pub_targets = _filter_publishable_ids_duckdb(
                        con,
                        res_scan=res_scan,
                        orgs_scan=orgs_scan,
                        people_scan=people_scan,
                        gov_scan=gov_scan,
                        candidate_ids=[target_id],
                    )
                    if target_id in pub_targets:
                        entity_kind = str(rrow[0])
                        resolved_id = target_id
                        resolution_status = "redirected"
                        redirected_from.add(requested_id)

        if resolved_id is None or entity_kind is None:
            fallback_as_of = _to_iso_date(explicit_as_of or release_as_of) or (
                pub.published_at[:10] if pub.published_at else None
            )
            return _empty_dossier(requested_entity_id=requested_id, pub=pub, as_of_iso=fallback_as_of)

        # Load entity record strictly with audience = 'publishable'.
        if entity_kind == "organization" and orgs_scan is not None:
            row = con.execute(
                f"SELECT org_id, canonical_name, org_kind, parent_org_id, state, country, status "
                f"FROM {orgs_scan} WHERE org_id = ? AND audience = 'publishable' LIMIT 1",
                [resolved_id],
            ).fetchone()
            if row is not None:
                parent_org = str(row[3]).strip() if row[3] is not None and str(row[3]).strip() else None
                if parent_org is not None:
                    pub_parents = _filter_publishable_ids_duckdb(
                        con,
                        res_scan=res_scan,
                        orgs_scan=orgs_scan,
                        people_scan=people_scan,
                        gov_scan=gov_scan,
                        candidate_ids=[parent_org],
                    )
                    if parent_org not in pub_parents:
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
        elif entity_kind == "person" and people_scan is not None:
            pcols = _table_columns(con, people_scan)
            norm_col = "normalized_name" if "normalized_name" in pcols else "NULL"
            birth_col = "birth_year" if "birth_year" in pcols else "NULL"
            row = con.execute(
                f"SELECT person_id, canonical_name, {norm_col}, {birth_col}, primary_role, status "
                f"FROM {people_scan} WHERE person_id = ? AND audience = 'publishable' LIMIT 1",
                [resolved_id],
            ).fetchone()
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
        elif entity_kind == "gov_unit" and gov_scan is not None:
            row = con.execute(
                f"SELECT gov_unit_id, canonical_name, unit_kind, parent_gov_unit_id, valid_from, valid_through "
                f"FROM {gov_scan} WHERE gov_unit_id = ? AND audience = 'publishable' LIMIT 1",
                [resolved_id],
            ).fetchone()
            if row is not None:
                parent_gov = str(row[3]).strip() if row[3] is not None and str(row[3]).strip() else None
                if parent_gov is not None:
                    pub_parents = _filter_publishable_ids_duckdb(
                        con,
                        res_scan=res_scan,
                        orgs_scan=orgs_scan,
                        people_scan=people_scan,
                        gov_scan=gov_scan,
                        candidate_ids=[parent_gov],
                    )
                    if parent_gov not in pub_parents:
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
        if redir_scan is not None:
            redir_cols = _table_columns(con, redir_scan)
            aud_clause = "AND audience = 'publishable'" if "audience" in redir_cols else ""
            rrows = con.execute(
                f"SELECT superseded_id FROM {redir_scan} WHERE current_id = ? {aud_clause}",
                [resolved_id],
            ).fetchall()
            raw_preds = [str(r[0]) for r in rrows if r[0]]
            if raw_preds:
                pub_preds = _filter_publishable_ids_duckdb(
                    con,
                    res_scan=res_scan,
                    orgs_scan=orgs_scan,
                    people_scan=people_scan,
                    gov_scan=gov_scan,
                    candidate_ids=raw_preds,
                )
                redirected_from.update(p for p in raw_preds if p in pub_preds)

    # Cache secondary tables (partition-pruned where partitioned).
    cw_table = (
        "organization_crosswalk"
        if entity_kind == "organization"
        else ("person_crosswalk" if entity_kind == "person" else None)
    )
    cw_paths = (
        ensure_spicyentities_table_parts_cached(pub, cw_table, cache_dir=cache_dir)
        if cw_table and cw_table in pub.tables
        else ()
    )
    id_table = "government_unit_codes" if entity_kind == "gov_unit" else "entity_identifiers"
    id_paths = (
        ensure_spicyentities_table_parts_cached(
            pub,
            id_table,
            partition_filter={"entity_kind": entity_kind} if id_table == "entity_identifiers" else None,
            cache_dir=cache_dir,
        )
        if id_table in pub.tables
        else ()
    )
    label_paths = (
        ensure_spicyentities_table_parts_cached(
            pub,
            "entity_labels",
            partition_filter={"entity_kind": entity_kind},
            cache_dir=cache_dir,
        )
        if "entity_labels" in pub.tables
        else ()
    )
    event_table = "government_unit_events" if entity_kind == "gov_unit" else "entity_lifecycle_events"
    event_paths = (
        ensure_spicyentities_table_parts_cached(pub, event_table, cache_dir=cache_dir)
        if event_table in pub.tables
        else ()
    )
    rel_paths = ensure_spicyentities_table_parts_cached(pub, "projected_relationships", cache_dir=cache_dir)
    ownership_rel_paths = (
        ensure_spicyentities_table_parts_cached(
            pub,
            "projected_relationships",
            partition_filter={"relationship_type": OWNERSHIP_TREE_PREDICATES},
            cache_dir=cache_dir,
        )
        if ownership_depth > 1
        else ()
    )
    derived_uc_path = ensure_spicyentities_derived_table_cached(pub, "ultimate_controllers", cache_dir=cache_dir)

    for tname, tpaths in (
        (cw_table, cw_paths),
        (id_table, id_paths),
        ("entity_labels", label_paths),
        (event_table, event_paths),
        ("projected_relationships", rel_paths),
    ):
        if tname and tpaths and tname not in used_tables:
            used_tables.append(tname)

    extra_paths: list[Path] = [
        *res_paths,
        *orgs_paths,
        *people_paths,
        *gov_paths,
        *cw_paths,
        *id_paths,
        *label_paths,
        *event_paths,
        *rel_paths,
        *ownership_rel_paths,
    ]
    if derived_uc_path is not None:
        extra_paths.append(derived_uc_path)

    crosswalk: dict[str, Any] = {}
    identifiers: list[dict[str, Any]] = []
    labels: list[dict[str, Any]] = []
    lifecycle_events: list[dict[str, Any]] = []
    direct_rels: list[dict[str, Any]] = []
    direct_ownership_rows: list[dict[str, Any]] = []
    derived_uc_raw: tuple[Any, ...] | None = None
    inline_locators_by_rkey: dict[str, set[str]] = defaultdict(set)

    with _open_hardened_duckdb(extra_paths) as con:
        # 1. Crosswalk
        if cw_paths and cw_table is not None:
            cw_scan = _sql_parquet(cw_paths)
            cw_cols = _table_columns(con, cw_scan)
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
            present = [c for c in desired if c in cw_cols]
            key_col = "org_id" if entity_kind == "organization" else "person_id"
            if present and key_col in cw_cols:
                crow = con.execute(
                    f"SELECT {', '.join(present)} FROM {cw_scan} "
                    f"WHERE {key_col} = ? AND audience = 'publishable' LIMIT 1",
                    [resolved_id],
                ).fetchone()
                if crow is not None:
                    for col, val in zip(present, crow, strict=True):
                        crosswalk[col] = sorted(str(x) for x in val if x is not None) if isinstance(val, list) else val

        # 2. Identifiers
        if id_paths:
            id_scan = _sql_parquet(id_paths)
            id_cols = _table_columns(con, id_scan)
            aud_clause = "AND audience = 'publishable'" if "audience" in id_cols else ""
            if entity_kind == "gov_unit":
                for ssys, sid, vfrom, vthru in con.execute(
                    f"SELECT source_system, source_identifier, valid_from, valid_through "
                    f"FROM {id_scan} WHERE gov_unit_id = ? {aud_clause}",
                    [resolved_id],
                ).fetchall():
                    if explicit_as_of is not None and not include_historical:
                        vf, vt = _parse_date_opt(vfrom), _parse_date_opt(vthru)
                        if (vf is not None and vf > explicit_as_of) or (vt is not None and vt < explicit_as_of):
                            continue
                    identifiers.append(
                        {
                            "source_system": str(ssys),
                            "source_identifier": str(sid),
                            "is_primary": False,
                            "valid_from": _to_iso_date(vfrom),
                            "valid_through": _to_iso_date(vthru),
                        }
                    )
                identifiers.sort(key=lambda r: (r["source_system"], r["source_identifier"], r["valid_from"] or ""))
            else:
                id_col = "org_id" if entity_kind == "organization" else "person_id"
                for ssys, sid, is_prim, vfrom, vthru in con.execute(
                    f"SELECT source_system, source_identifier, is_primary, valid_from, valid_through "
                    f"FROM {id_scan} WHERE entity_kind = ? AND {id_col} = ? {aud_clause}",
                    [entity_kind, resolved_id],
                ).fetchall():
                    if explicit_as_of is not None and not include_historical:
                        vf, vt = _parse_date_opt(vfrom), _parse_date_opt(vthru)
                        if (vf is not None and vf > explicit_as_of) or (vt is not None and vt < explicit_as_of):
                            continue
                    identifiers.append(
                        {
                            "source_system": str(ssys),
                            "source_identifier": str(sid),
                            "is_primary": bool(is_prim),
                            "valid_from": _to_iso_date(vfrom),
                            "valid_through": _to_iso_date(vthru),
                        }
                    )
                identifiers.sort(
                    key=lambda r: (
                        not r["is_primary"],
                        r["source_system"],
                        r["source_identifier"],
                        r["valid_from"] or "",
                    )
                )

        # 3. Labels
        if label_paths:
            lbl_scan = _sql_parquet(label_paths)
            lbl_cols = _table_columns(con, lbl_scan)
            aud_clause = "AND audience = 'publishable'" if "audience" in lbl_cols else ""
            tenure_col = "tenure" if "tenure" in lbl_cols else "0"
            vfrom_col = "valid_from" if "valid_from" in lbl_cols else "NULL"
            vthru_col = "valid_through" if "valid_through" in lbl_cols else "NULL"
            for lkind, label_val, tenure, vfrom, vthru in con.execute(
                f"SELECT label_kind, label, {tenure_col}, {vfrom_col}, {vthru_col} "
                f"FROM {lbl_scan} WHERE entity_id = ? {aud_clause}",
                [resolved_id],
            ).fetchall():
                if explicit_as_of is not None and not include_historical:
                    vf, vt = _parse_date_opt(vfrom), _parse_date_opt(vthru)
                    if (vf is not None and vf > explicit_as_of) or (vt is not None and vt < explicit_as_of):
                        continue
                labels.append(
                    {
                        "label_kind": str(lkind),
                        "label": str(label_val),
                        "tenure": int(tenure) if tenure is not None else 0,
                        "valid_from": _to_iso_date(vfrom),
                        "valid_through": _to_iso_date(vthru),
                    }
                )
            labels.sort(key=lambda r: (r["label_kind"], r["tenure"], r["label"], r["valid_from"] or ""))

        # 4. Lifecycle events
        if event_paths:
            ev_scan = _sql_parquet(event_paths)
            ev_cols = _table_columns(con, ev_scan)
            aud_clause = "AND audience = 'publishable'" if "audience" in ev_cols else ""
            if entity_kind == "gov_unit":
                ev_rows = con.execute(
                    f"SELECT event_kind, effective_on, successor_id, evidence_locator "
                    f"FROM {ev_scan} WHERE gov_unit_id = ? {aud_clause}",
                    [resolved_id],
                ).fetchall()
                rel_cands = [str(r[2]) for r in ev_rows if r[2]]
                pub_rel = _filter_publishable_ids_duckdb(
                    con,
                    res_scan=res_scan,
                    orgs_scan=orgs_scan,
                    people_scan=people_scan,
                    gov_scan=gov_scan,
                    candidate_ids=rel_cands,
                )
                for idx, (ekind, eff_on, succ_id, ev) in enumerate(ev_rows):
                    if explicit_as_of is not None:
                        ed = _parse_date_opt(eff_on)
                        if ed is not None and ed > explicit_as_of:
                            continue
                    lifecycle_events.append(
                        {
                            "event_id": f"{resolved_id}:{ekind}:{_to_iso_date(eff_on) or idx}",
                            "event_kind": str(ekind),
                            "effective_on": _to_iso_date(eff_on),
                            "related_entity_id": str(succ_id) if succ_id and str(succ_id) in pub_rel else None,
                            "evidence": str(ev) if ev is not None else None,
                        }
                    )
            else:
                ev_rows = con.execute(
                    f"SELECT event_id, event_kind, effective_on, related_entity_id, evidence "
                    f"FROM {ev_scan} WHERE entity_id = ? {aud_clause}",
                    [resolved_id],
                ).fetchall()
                rel_cands = [str(r[3]) for r in ev_rows if r[3]]
                pub_rel = _filter_publishable_ids_duckdb(
                    con,
                    res_scan=res_scan,
                    orgs_scan=orgs_scan,
                    people_scan=people_scan,
                    gov_scan=gov_scan,
                    candidate_ids=rel_cands,
                )
                for eid_ev, ekind, eff_on, rel_id, ev in ev_rows:
                    if explicit_as_of is not None:
                        ed = _parse_date_opt(eff_on)
                        if ed is not None and ed > explicit_as_of:
                            continue
                    lifecycle_events.append(
                        {
                            "event_id": str(eid_ev),
                            "event_kind": str(ekind),
                            "effective_on": _to_iso_date(eff_on),
                            "related_entity_id": str(rel_id) if rel_id and str(rel_id) in pub_rel else None,
                            "evidence": str(ev) if ev is not None else None,
                        }
                    )
            lifecycle_events.sort(key=lambda r: (r["effective_on"] or "", r["event_kind"], r["event_id"]))

        # 5. Direct relationships (UNION ALL for row-group min/max pruning on subject/object).
        if rel_paths:
            pr_scan = _relationship_scan(rel_paths)
            raw_rels = con.execute(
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
                    "relationship_type": str(rtype),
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
                if str(rtype) in OWNERSHIP_TREE_PREDICATES:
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
            pub_sub_ids = _filter_publishable_ids_duckdb(
                con,
                res_scan=res_scan,
                orgs_scan=orgs_scan,
                people_scan=people_scan,
                gov_scan=gov_scan,
                candidate_ids=[s["entity_id"] for s in raw_subsidiaries],
            )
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
            pub_ids = _filter_publishable_ids_duckdb(
                con,
                res_scan=res_scan,
                orgs_scan=orgs_scan,
                people_scan=people_scan,
                gov_scan=gov_scan,
                candidate_ids=[c[id_field] for c in candidates if c[id_field] not in visited_owners],
            )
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
            if next_frontier and ownership_depth > 1 and ownership_rel_paths:
                own_scan = _relationship_scan(ownership_rel_paths)
                child_preds = sorted(CHILD_TO_PARENT_PREDICATES)
                parent_preds = sorted(PARENT_TO_CHILD_PREDICATES)
                c_ph = ", ".join("?" for _ in child_preds)
                p_ph = ", ".join("?" for _ in parent_preds)
                for depth in range(2, ownership_depth + 1):
                    if not next_frontier:
                        break
                    frontier = sorted(set(next_frontier))
                    f_ph = ", ".join("?" for _ in frontier)
                    hop_rows = con.execute(
                        f"""
                        SELECT relationship_key, relationship_type, object_kind, object_entity_id,
                               valid_from, valid_through, is_current, assumed_open, conflict,
                               episode_count, episode_evidence
                        FROM {own_scan}
                        WHERE subject_entity_id IN ({f_ph})
                          AND relationship_type IN ({c_ph}) AND audience = 'publishable'
                        UNION ALL
                        SELECT relationship_key, relationship_type, subject_kind, subject_entity_id,
                               valid_from, valid_through, is_current, assumed_open, conflict,
                               episode_count, episode_evidence
                        FROM {own_scan}
                        WHERE object_entity_id IN ({f_ph})
                          AND relationship_type IN ({p_ph}) AND audience = 'publishable'
                        """,
                        [*frontier, *child_preds, *frontier, *parent_preds],
                    ).fetchall()
                    hop_cands: list[dict[str, Any]] = []
                    for rk, rtype, pkind, pid, vf_raw, vt_raw, is_cur, aopen, confl, ecnt, eev in hop_rows:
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
                                "relationship_type": str(rtype),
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

        # 7. Derived alpha-ICON ultimate controller (strictly isolated derived table).
        if derived_uc_path is not None:
            duc_scan = _sql_parquet(derived_uc_path)
            derived_uc_raw = con.execute(
                f"""
                SELECT subject_entity_id, ultimate_controller_entity_id, assertion_basis,
                       method_version, alpha_threshold, integrated_ownership_share,
                       control_status, hop_count, crossed_cycle_scc, weights_normalized,
                       conduit_entity_ids, supporting_relationship_keys, CAST(as_of AS VARCHAR), audience
                FROM {duc_scan}
                WHERE subject_entity_id = ?
                  AND assertion_basis = 'derived'
                  AND audience = 'publishable'
                LIMIT 1
                """,
                [resolved_id],
            ).fetchone()
            if derived_uc_raw is not None:
                uc_id = str(derived_uc_raw[1]) if derived_uc_raw[1] is not None else None
                if uc_id:
                    needed_entities[_infer_kind_for_id(uc_id)].add(uc_id)
                for cid in derived_uc_raw[10] or ():
                    if cid:
                        cid_str = str(cid)
                        needed_entities[_infer_kind_for_id(cid_str)].add(cid_str)

        # 8. Resolve publishable summaries for ALL candidate counterparties BEFORE applying max_per_type!
        for rec in direct_rels:
            needed_entities[rec["counterparty_kind"]].add(rec["counterparty_id"])
        pub_summaries = _fetch_publishable_summary_map_duckdb(
            con,
            orgs_scan=orgs_scan,
            people_scan=people_scan,
            gov_scan=gov_scan,
            entity_ids_by_kind=needed_entities,
        )

        # Positively verify ALL derived_ultimate_controller supporting_relationship_keys against
        # publishable projected_relationships so unverified or internal keys are never surfaced
        # or expanded against relationship_episodes.
        verified_supp_rkeys: list[str] = []
        if derived_uc_raw is not None:
            raw_supp_rkeys = sorted(
                {str(k).strip() for k in (derived_uc_raw[11] or ()) if isinstance(k, str) and k.strip()}
            )
            if raw_supp_rkeys and rel_paths:
                pr_scan = _relationship_scan(rel_paths)
                sk_ph = ", ".join("?" for _ in raw_supp_rkeys)
                verified_set: set[str] = set()
                for rk, ecnt, eev in con.execute(
                    f"SELECT relationship_key, episode_count, episode_evidence FROM {pr_scan} "
                    f"WHERE relationship_key IN ({sk_ph}) AND audience = 'publishable'",
                    raw_supp_rkeys,
                ).fetchall():
                    rk_str = str(rk)
                    verified_set.add(rk_str)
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

    # Fetch verbatim primary locators from relationship_episodes (partition-pruned if no derived keys force full scan).
    episode_locators_by_rkey: dict[str, list[str]] = {}
    if all_rkeys and "relationship_episodes" in pub.tables:
        ep_filter = {"relationship_type": rel_types_touched} if rel_types_touched and not verified_supp_rkeys else None
        ep_paths = ensure_spicyentities_table_parts_cached(
            pub,
            "relationship_episodes",
            partition_filter=ep_filter,
            cache_dir=cache_dir,
        )
        if ep_paths:
            if "relationship_episodes" not in used_tables:
                used_tables.append("relationship_episodes")
            with _open_hardened_duckdb(ep_paths) as con:
                episode_locators_by_rkey = _fetch_episode_locators_duckdb(con, ep_paths, all_rkeys)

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
