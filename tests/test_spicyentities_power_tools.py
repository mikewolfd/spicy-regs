"""Tests for Wave 4C pyarrow-free SpicyEntities MCP power tools.

Covers:
1. ``entity_six_degrees``: Two-Tier Progressive Hub-Capped BiBFS, strict_links
   default vs opt-in ``include_assumed_open``, never traversing ``conflict``
   (bit4) or ``cycle_quarantined`` (bit3), relationship-family filtering via
   Parquet KV metadata ``spicyentities.rel_type_vocab`` and ``familyShards``,
   verbatim ``relationship_episodes.evidence_locator`` enrichment, 1-hop
   redirect resolution, and graceful degradation when ``graphArtifacts`` absent.
2. ``entity_dossier``: ``org:*``, ``person:*``, ``gov_unit:*``, ``ref_org:*``,
   ``ref_person:*``, 1-hop ``entity_redirects``, bounded cycle-safe ownership
   walk, ``derived_ultimate_controller`` badged ``assertion_basis='derived'``
   with resolved primary ``locators[]``, crosswalks/identifiers/labels/events,
   and strict ``audience='publishable'`` enforcement.
3. ``entity_power_diff``: SHA-256-verified static ``power_diff.v1.json`` via
   ``latest``, ``history``, and ``index``, deterministic filtering by
   ``entity_ids`` (<= 25) and ``bucket``, fail-closed privacy/hash checks, and
   graceful degradation when absent.
4. Glob-metacharacter cache directory ``cache[1]`` with poisoned sibling
   ``cache1`` across all three tools.
5. Subprocess execution with BOTH ``pyarrow`` and ``spicyentities`` blocked via
   ``sys.meta_path``.
"""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from contextlib import contextmanager
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import sys
import textwrap
from typing import Any

import duckdb
from mcp.client import Client
from mcp.client._memory import InMemoryTransport
import pytest

from spicy_regs import mcp_server as server
from spicy_regs import spicyentities_power_tools as power
from spicy_regs import spicyentities_remote_client as remote
from tests.test_relationships_and_witness_profiles_mcp import _call_mcp_dict, _serve_root

ROOT = Path(__file__).parents[1]

# Bitmask constants matching spicyentities.entity_graph
FLAG_STRICT = 1 | 32 | 64  # 97: current, link, strict_link
FLAG_ASSUMED_OPEN = 1 | 2 | 32  # 35: current, assumed_open, link (NOT strict)
FLAG_CONFLICT = 1 | 4 | 16  # 21: current, source_conflict, conflict (NEVER traverse)
FLAG_CYCLE_QUAR = 1 | 8 | 16  # 25: current, cycle_quarantined, conflict (NEVER traverse)


def _scalar(con: duckdb.DuckDBPyConnection, sql: str) -> Any:
    """The one value of a query that must return a row."""
    row = con.execute(sql).fetchone()
    assert row is not None, sql
    return row[0]


def _write_rich_v2_publication(
    root: Path,
    *,
    base_url: str,
    release_slug: str = "seed-v71-test",
    lock_sha256: str = "e" * 64,
    include_graph: bool = True,
    include_derived: bool = True,
    include_power_diff: bool = True,
    power_diff_privacy_audience: str = "publishable",
    power_diff_contains_private: bool = False,
    tamper_power_diff: bool = False,
) -> tuple[str, Path]:
    """Build a complete multi-part ``publication.v2.json`` fixture using DuckDB only (zero pyarrow)."""
    se_root = root / "spicyentities"
    prefix = f"releases/{release_slug}"
    rel_dir = se_root / prefix
    rel_dir.mkdir(parents=True, exist_ok=True)
    pub_base = f"{base_url.rstrip('/')}/spicyentities"

    def _part_entry(part_id: str, rel_subpath: str, pv: dict[str, str], rows: int) -> dict[str, Any]:
        fpath = rel_dir / rel_subpath
        raw = fpath.read_bytes()
        rel_path = f"{prefix}/{rel_subpath}"
        return {
            "partId": part_id,
            "partitionValues": pv,
            "path": rel_path,
            "url": f"{pub_base}/{rel_path}",
            "sha256": sha256(raw).hexdigest(),
            "bytes": len(raw),
            "rows": rows,
            "rowGroups": 1,
        }

    def _single_table(rel_subpath: str, rows: int) -> dict[str, Any]:
        part = _part_entry("single", rel_subpath, {}, rows)
        return {
            "audience": "publishable",
            "rows": rows,
            "bytes": part["bytes"],
            "partitionKeys": [],
            "path": part["path"],
            "url": part["url"],
            "sha256": part["sha256"],
            "parts": [part],
        }

    people_p = rel_dir / "people.parquet"
    orgs_p = rel_dir / "organizations.parquet"
    gov_p = rel_dir / "government_units.parquet"
    gov_codes_p = rel_dir / "government_unit_codes.parquet"
    gov_events_p = rel_dir / "government_unit_events.parquet"
    res_p = rel_dir / "entity_resolution.parquet"
    redir_p = rel_dir / "entity_redirects.parquet"
    org_cw_p = rel_dir / "organization_crosswalk.parquet"
    person_cw_p = rel_dir / "person_crosswalk.parquet"
    lbl_o_p = rel_dir / "entity_labels" / "entity_kind=organization" / "part-00.parquet"
    lbl_p_p = rel_dir / "entity_labels" / "entity_kind=person" / "part-00.parquet"
    ev_p = rel_dir / "entity_lifecycle_events.parquet"
    id_o_p = rel_dir / "entity_identifiers" / "entity_kind=organization" / "part-00.parquet"
    id_p_p = rel_dir / "entity_identifiers" / "entity_kind=person" / "part-00.parquet"

    pr_lob_p = rel_dir / "projected_relationships" / "relationship_type=lobbies_for" / "part-00.parquet"
    pr_own_p = rel_dir / "projected_relationships" / "relationship_type=gleif_direct_parent" / "part-00.parquet"
    pr_dir_p = rel_dir / "projected_relationships" / "relationship_type=director_of" / "part-00.parquet"
    pr_sanc_p = rel_dir / "projected_relationships" / "relationship_type=excluded_by_agency" / "part-00.parquet"
    pr_rev_p = rel_dir / "projected_relationships" / "relationship_type=former_official_of" / "part-00.parquet"

    ep_lob_p = rel_dir / "relationship_episodes" / "relationship_type=lobbies_for" / "part-00.parquet"
    ep_own_p = rel_dir / "relationship_episodes" / "relationship_type=gleif_direct_parent" / "part-00.parquet"
    ep_dir_p = rel_dir / "relationship_episodes" / "relationship_type=director_of" / "part-00.parquet"
    ep_sanc_p = rel_dir / "relationship_episodes" / "relationship_type=excluded_by_agency" / "part-00.parquet"
    ep_rev_p = rel_dir / "relationship_episodes" / "relationship_type=former_official_of" / "part-00.parquet"

    for path in (
        lbl_o_p,
        lbl_p_p,
        id_o_p,
        id_p_p,
        pr_lob_p,
        pr_own_p,
        pr_dir_p,
        pr_sanc_p,
        pr_rev_p,
        ep_lob_p,
        ep_own_p,
        ep_dir_p,
        ep_sanc_p,
        ep_rev_p,
    ):
        path.parent.mkdir(parents=True, exist_ok=True)

    rel_cols = (
        "relationship_key, as_of, relationship_type, "
        "subject_kind, subject_system, subject_identifier, subject_entity_id, "
        "object_kind, object_system, object_identifier, object_entity_id, "
        "role_detail, valid_from, valid_through, "
        "is_current, assumed_open, asserted_by, episode_count, conflict, audience"
    )

    with duckdb.connect() as con:
        con.execute(
            f"""
            COPY (
                SELECT * FROM (VALUES
                    ('person:p1'::VARCHAR, 'Alice Lobbyist'::VARCHAR, 'alice lobbyist'::VARCHAR, 1974::BIGINT, 'lobbyist'::VARCHAR, 'active'::VARCHAR, 'publishable'::VARCHAR),
                    ('person:p2'::VARCHAR, 'Bob Executive'::VARCHAR, 'bob executive'::VARCHAR, 1969::BIGINT, 'corporate_officer'::VARCHAR, 'active'::VARCHAR, 'publishable'::VARCHAR),
                    ('person:p3'::VARCHAR, 'Carol Hub Neighbor'::VARCHAR, 'carol hub neighbor'::VARCHAR, 1980::BIGINT, 'federal_official'::VARCHAR, 'active'::VARCHAR, 'publishable'::VARCHAR),
                    ('ref_person:rp1'::VARCHAR, 'Dana Reference Person'::VARCHAR, 'dana reference person'::VARCHAR, NULL::BIGINT, 'reference_official'::VARCHAR, 'active'::VARCHAR, 'publishable'::VARCHAR)
                ) AS t(person_id, canonical_name, normalized_name, birth_year, primary_role, status, audience)
            ) TO '{people_p}' (FORMAT PARQUET)
            """
        )
        con.execute(
            f"""
            COPY (
                SELECT * FROM (VALUES
                    ('org:sub1'::VARCHAR, 'Acme Operating Sub LLC'::VARCHAR, 'corporation'::VARCHAR, 'org:mid1'::VARCHAR, 'DE'::VARCHAR, 'US'::VARCHAR, 'active'::VARCHAR, 'publishable'::VARCHAR),
                    ('org:mid1'::VARCHAR, 'Acme Intermediate Holdings'::VARCHAR, 'corporation'::VARCHAR, 'org:top1'::VARCHAR, 'DE'::VARCHAR, 'US'::VARCHAR, 'active'::VARCHAR, 'publishable'::VARCHAR),
                    ('org:top1'::VARCHAR, 'Apex Sovereign Capital'::VARCHAR, 'corporation'::VARCHAR, NULL::VARCHAR, 'NY'::VARCHAR, 'US'::VARCHAR, 'active'::VARCHAR, 'publishable'::VARCHAR),
                    ('org:megahub'::VARCHAR, 'Federal Mega Agency'::VARCHAR, 'federal_agency'::VARCHAR, NULL::VARCHAR, 'DC'::VARCHAR, 'US'::VARCHAR, 'active'::VARCHAR, 'publishable'::VARCHAR),
                    ('org:conf_parent'::VARCHAR, 'Disputed Parent Corp'::VARCHAR, 'corporation'::VARCHAR, 'org:hidden_grand'::VARCHAR, 'DE'::VARCHAR, 'US'::VARCHAR, 'active'::VARCHAR, 'publishable'::VARCHAR),
                    ('org:hidden_grand'::VARCHAR, 'Beyond Conflict Grandparent'::VARCHAR, 'corporation'::VARCHAR, NULL::VARCHAR, 'DE'::VARCHAR, 'US'::VARCHAR, 'active'::VARCHAR, 'publishable'::VARCHAR),
                    ('ref_org:ct0001234'::VARCHAR, 'Nutmeg Charter LLC'::VARCHAR, 'state_registered_entity'::VARCHAR, NULL::VARCHAR, 'CT'::VARCHAR, 'US'::VARCHAR, 'active'::VARCHAR, 'publishable'::VARCHAR)
                ) AS t(org_id, canonical_name, org_kind, parent_org_id, state, country, status, audience)
            ) TO '{orgs_p}' (FORMAT PARQUET)
            """
        )
        con.execute(
            f"""
            COPY (
                SELECT * FROM (VALUES
                    ('gov_unit:us_epa'::VARCHAR, 'Environmental Protection Agency'::VARCHAR, 'federal_agency'::VARCHAR, NULL::VARCHAR, DATE '1970-12-02', NULL::DATE, 'publishable'::VARCHAR)
                ) AS t(gov_unit_id, canonical_name, unit_kind, parent_gov_unit_id, valid_from, valid_through, audience)
            ) TO '{gov_p}' (FORMAT PARQUET)
            """
        )
        con.execute(
            f"""
            COPY (
                SELECT * FROM (VALUES
                    ('gov_unit:us_epa'::VARCHAR, 'federal_agencies'::VARCHAR, 'environmental-protection-agency'::VARCHAR, DATE '1970-12-02', NULL::DATE, 'publishable'::VARCHAR)
                ) AS t(gov_unit_id, source_system, source_identifier, valid_from, valid_through, audience)
            ) TO '{gov_codes_p}' (FORMAT PARQUET)
            """
        )
        con.execute(
            f"""
            COPY (
                SELECT * FROM (VALUES
                    ('gov_unit:us_epa'::VARCHAR, 'established'::VARCHAR, DATE '1970-12-02', NULL::VARCHAR, 'reorg-plan-3-1970'::VARCHAR, 'publishable'::VARCHAR)
                ) AS t(gov_unit_id, event_kind, effective_on, successor_id, evidence_locator, audience)
            ) TO '{gov_events_p}' (FORMAT PARQUET)
            """
        )
        con.execute(
            f"""
            COPY (
                SELECT * FROM (VALUES
                    ('person:p1'::VARCHAR, 'person'::VARCHAR, 'active'::VARCHAR, 'current'::VARCHAR, 'person:p1'::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, 'publishable'::VARCHAR, DATE '2026-12-23'),
                    ('person:p1_old'::VARCHAR, 'person'::VARCHAR, 'merged'::VARCHAR, 'redirected'::VARCHAR, 'person:p1'::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, 'publishable'::VARCHAR, DATE '2026-12-23'),
                    ('person:p2'::VARCHAR, 'person'::VARCHAR, 'active'::VARCHAR, 'current'::VARCHAR, 'person:p2'::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, 'publishable'::VARCHAR, DATE '2026-12-23'),
                    ('person:p3'::VARCHAR, 'person'::VARCHAR, 'active'::VARCHAR, 'current'::VARCHAR, 'person:p3'::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, 'publishable'::VARCHAR, DATE '2026-12-23'),
                    ('ref_person:rp1'::VARCHAR, 'person'::VARCHAR, 'active'::VARCHAR, 'current'::VARCHAR, 'ref_person:rp1'::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, 'publishable'::VARCHAR, DATE '2026-12-23'),
                    ('org:sub1'::VARCHAR, 'organization'::VARCHAR, 'active'::VARCHAR, 'current'::VARCHAR, 'org:sub1'::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, 'publishable'::VARCHAR, DATE '2026-12-23'),
                    ('org:mid1'::VARCHAR, 'organization'::VARCHAR, 'active'::VARCHAR, 'current'::VARCHAR, 'org:mid1'::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, 'publishable'::VARCHAR, DATE '2026-12-23'),
                    ('org:top1'::VARCHAR, 'organization'::VARCHAR, 'active'::VARCHAR, 'current'::VARCHAR, 'org:top1'::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, 'publishable'::VARCHAR, DATE '2026-12-23'),
                    ('org:megahub'::VARCHAR, 'organization'::VARCHAR, 'active'::VARCHAR, 'current'::VARCHAR, 'org:megahub'::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, 'publishable'::VARCHAR, DATE '2026-12-23'),
                    ('org:conf_parent'::VARCHAR, 'organization'::VARCHAR, 'active'::VARCHAR, 'current'::VARCHAR, 'org:conf_parent'::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, 'publishable'::VARCHAR, DATE '2026-12-23'),
                    ('org:hidden_grand'::VARCHAR, 'organization'::VARCHAR, 'active'::VARCHAR, 'current'::VARCHAR, 'org:hidden_grand'::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, 'publishable'::VARCHAR, DATE '2026-12-23'),
                    ('ref_org:ct0001234'::VARCHAR, 'organization'::VARCHAR, 'active'::VARCHAR, 'current'::VARCHAR, 'ref_org:ct0001234'::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, 'publishable'::VARCHAR, DATE '2026-12-23'),
                    ('gov_unit:us_epa'::VARCHAR, 'gov_unit'::VARCHAR, 'active'::VARCHAR, 'current'::VARCHAR, 'gov_unit:us_epa'::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, 'publishable'::VARCHAR, DATE '2026-12-23')
                ) AS t(entity_id, entity_kind, status, resolution_status, current_entity_id, successor_entity_ids, current_successor_entity_ids, audience, as_of)
            ) TO '{res_p}' (FORMAT PARQUET)
            """
        )
        # org:old_sub lives only in entity_redirects (audience='publishable') -> tests 1-hop redirect fallback!
        con.execute(
            f"""
            COPY (
                SELECT * FROM (VALUES
                    ('organization'::VARCHAR, 'org:old_sub'::VARCHAR, 'org:sub1'::VARCHAR, 'publishable'::VARCHAR),
                    ('person'::VARCHAR, 'person:p1_old'::VARCHAR, 'person:p1'::VARCHAR, 'publishable'::VARCHAR)
                ) AS t(entity_kind, superseded_id, current_id, audience)
            ) TO '{redir_p}' (FORMAT PARQUET)
            """
        )
        con.execute(
            f"""
            COPY (
                SELECT * FROM (VALUES
                    ('org:sub1'::VARCHAR, 'UEISUB000001'::VARCHAR, '0000123456'::VARCHAR, '549300SUB1LEI0000001'::VARCHAR, NULL::VARCHAR, 'publishable'::VARCHAR),
                    ('ref_org:ct0001234'::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, 'US-CT|0001234'::VARCHAR, 'publishable'::VARCHAR)
                ) AS t(org_id, uei, sec_cik, lei, state_charter_id, audience)
            ) TO '{org_cw_p}' (FORMAT PARQUET)
            """
        )
        con.execute(
            f"""
            COPY (
                SELECT * FROM (VALUES
                    ('person:p1'::VARCHAR, 'P000001'::VARCHAR, 'publishable'::VARCHAR)
                ) AS t(person_id, bioguide_id, audience)
            ) TO '{person_cw_p}' (FORMAT PARQUET)
            """
        )
        con.execute(
            f"""
            COPY (
                SELECT * FROM (VALUES
                    ('org:sub1'::VARCHAR, 'dba'::VARCHAR, 'Acme Sub'::VARCHAR, 1::INT, DATE '2022-01-01', NULL::DATE, 'publishable'::VARCHAR)
                ) AS t(entity_id, label_kind, label, tenure, valid_from, valid_through, audience)
            ) TO '{lbl_o_p}' (FORMAT PARQUET)
            """
        )
        con.execute(
            f"""
            COPY (
                SELECT * FROM (VALUES
                    ('person:p1'::VARCHAR, 'alias'::VARCHAR, 'A. Lobbyist'::VARCHAR, 1::INT, DATE '2021-01-01', NULL::DATE, 'publishable'::VARCHAR)
                ) AS t(entity_id, label_kind, label, tenure, valid_from, valid_through, audience)
            ) TO '{lbl_p_p}' (FORMAT PARQUET)
            """
        )
        con.execute(
            f"""
            COPY (
                SELECT * FROM (VALUES
                    ('ev:sub1:formed'::VARCHAR, 'org:sub1'::VARCHAR, 'formed'::VARCHAR, DATE '2018-05-01', NULL::VARCHAR, 'de-charter:123'::VARCHAR, 'publishable'::VARCHAR)
                ) AS t(event_id, entity_id, event_kind, effective_on, related_entity_id, evidence, audience)
            ) TO '{ev_p}' (FORMAT PARQUET)
            """
        )
        con.execute(
            f"""
            COPY (
                SELECT * FROM (VALUES
                    ('organization'::VARCHAR, 'sam'::VARCHAR, 'UEISUB000001'::VARCHAR, NULL::VARCHAR, 'org:sub1'::VARCHAR, TRUE::BOOLEAN, DATE '2020-01-01', NULL::DATE, 'publishable'::VARCHAR),
                    ('organization'::VARCHAR, 'state_charter'::VARCHAR, 'US-CT|0001234'::VARCHAR, NULL::VARCHAR, 'ref_org:ct0001234'::VARCHAR, TRUE::BOOLEAN, DATE '2019-03-04', NULL::DATE, 'publishable'::VARCHAR)
                ) AS t(entity_kind, source_system, source_identifier, person_id, org_id, is_primary, valid_from, valid_through, audience)
            ) TO '{id_o_p}' (FORMAT PARQUET)
            """
        )
        con.execute(
            f"""
            COPY (
                SELECT * FROM (VALUES
                    ('person'::VARCHAR, 'lda_lobbyist'::VARCHAR, 'LOB-100'::VARCHAR, 'person:p1'::VARCHAR, NULL::VARCHAR, TRUE::BOOLEAN, DATE '2021-01-01', NULL::DATE, 'publishable'::VARCHAR),
                    ('person'::VARCHAR, 'reference_roster'::VARCHAR, 'REF-P1'::VARCHAR, 'ref_person:rp1'::VARCHAR, NULL::VARCHAR, TRUE::BOOLEAN, DATE '2024-01-01', NULL::DATE, 'publishable'::VARCHAR)
                ) AS t(entity_kind, source_system, source_identifier, person_id, org_id, is_primary, valid_from, valid_through, audience)
            ) TO '{id_p_p}' (FORMAT PARQUET)
            """
        )

        # Relationships across 5 predicates / families
        con.execute(
            f"""
            COPY (
                SELECT * FROM (VALUES (
                    'k_lob_1'::VARCHAR, DATE '2026-12-23', 'lobbies_for'::VARCHAR,
                    'person'::VARCHAR, 'lda_lobbyist'::VARCHAR, 'LOB-100'::VARCHAR, 'person:p1'::VARCHAR,
                    'organization'::VARCHAR, 'sam'::VARCHAR, 'UEISUB000001'::VARCHAR, 'org:sub1'::VARCHAR,
                    'Registered Lobbyist'::VARCHAR, DATE '2024-01-01', NULL::DATE,
                    TRUE::BOOLEAN, FALSE::BOOLEAN, 'lda:filings'::VARCHAR, 2::BIGINT, FALSE::BOOLEAN, 'publishable'::VARCHAR
                )) AS t({rel_cols})
            ) TO '{pr_lob_p}' (FORMAT PARQUET)
            """
        )
        con.execute(
            f"""
            COPY (
                SELECT * FROM (VALUES
                    ('k_own_1'::VARCHAR, DATE '2026-12-23', 'gleif_direct_parent'::VARCHAR,
                     'organization'::VARCHAR, 'lei'::VARCHAR, 'LEISUB'::VARCHAR, 'org:sub1'::VARCHAR,
                     'organization'::VARCHAR, 'lei'::VARCHAR, 'LEIMID'::VARCHAR, 'org:mid1'::VARCHAR,
                     '100% direct ownership'::VARCHAR, DATE '2023-01-01', NULL::DATE,
                     TRUE::BOOLEAN, FALSE::BOOLEAN, 'gleif:rr-cdf'::VARCHAR, 1::BIGINT, FALSE::BOOLEAN, 'publishable'::VARCHAR),
                    ('k_own_2'::VARCHAR, DATE '2026-12-23', 'gleif_direct_parent'::VARCHAR,
                     'organization'::VARCHAR, 'lei'::VARCHAR, 'LEIMID'::VARCHAR, 'org:mid1'::VARCHAR,
                     'organization'::VARCHAR, 'lei'::VARCHAR, 'LEITOP'::VARCHAR, 'org:top1'::VARCHAR,
                     '82% direct ownership'::VARCHAR, DATE '2023-01-01', NULL::DATE,
                     TRUE::BOOLEAN, FALSE::BOOLEAN, 'gleif:rr-cdf'::VARCHAR, 1::BIGINT, FALSE::BOOLEAN, 'publishable'::VARCHAR),
                    ('k_own_conf'::VARCHAR, DATE '2026-12-23', 'gleif_direct_parent'::VARCHAR,
                     'organization'::VARCHAR, 'lei'::VARCHAR, 'LEISUB'::VARCHAR, 'org:sub1'::VARCHAR,
                     'organization'::VARCHAR, 'lei'::VARCHAR, 'LEICONF'::VARCHAR, 'org:conf_parent'::VARCHAR,
                     'Conflicting parent claim'::VARCHAR, DATE '2024-06-01', NULL::DATE,
                     TRUE::BOOLEAN, FALSE::BOOLEAN, 'gleif:rr-cdf'::VARCHAR, 1::BIGINT, TRUE::BOOLEAN, 'publishable'::VARCHAR),
                    ('k_own_beyond'::VARCHAR, DATE '2026-12-23', 'gleif_direct_parent'::VARCHAR,
                     'organization'::VARCHAR, 'lei'::VARCHAR, 'LEICONF'::VARCHAR, 'org:conf_parent'::VARCHAR,
                     'organization'::VARCHAR, 'lei'::VARCHAR, 'LEIGRAND'::VARCHAR, 'org:hidden_grand'::VARCHAR,
                     'Should not traverse past conflicted parent'::VARCHAR, DATE '2024-06-01', NULL::DATE,
                     TRUE::BOOLEAN, FALSE::BOOLEAN, 'gleif:rr-cdf'::VARCHAR, 1::BIGINT, FALSE::BOOLEAN, 'publishable'::VARCHAR)
                ) AS t({rel_cols})
            ) TO '{pr_own_p}' (FORMAT PARQUET)
            """
        )
        con.execute(
            f"""
            COPY (
                SELECT * FROM (VALUES
                    ('k_dir_1'::VARCHAR, DATE '2026-12-23', 'director_of'::VARCHAR,
                     'person'::VARCHAR, 'sec'::VARCHAR, 'DIR-2'::VARCHAR, 'person:p2'::VARCHAR,
                     'organization'::VARCHAR, 'lei'::VARCHAR, 'LEIMID'::VARCHAR, 'org:mid1'::VARCHAR,
                     'Board Director'::VARCHAR, DATE '2024-02-01', NULL::DATE,
                     TRUE::BOOLEAN, FALSE::BOOLEAN, 'sec:form4'::VARCHAR, 1::BIGINT, FALSE::BOOLEAN, 'publishable'::VARCHAR),
                    ('k_dir_assumed'::VARCHAR, DATE '2026-12-23', 'director_of'::VARCHAR,
                     'person'::VARCHAR, 'sec'::VARCHAR, 'DIR-1'::VARCHAR, 'person:p1'::VARCHAR,
                     'organization'::VARCHAR, 'lei'::VARCHAR, 'LEIMID'::VARCHAR, 'org:mid1'::VARCHAR,
                     'Assumed Open Board Seat'::VARCHAR, DATE '2021-02-01', NULL::DATE,
                     TRUE::BOOLEAN, TRUE::BOOLEAN, 'sec:form4'::VARCHAR, 1::BIGINT, FALSE::BOOLEAN, 'publishable'::VARCHAR),
                    ('k_dir_hist'::VARCHAR, DATE '2026-12-23', 'director_of'::VARCHAR,
                     'person'::VARCHAR, 'sec'::VARCHAR, 'DIR-H'::VARCHAR, 'person:p2'::VARCHAR,
                     'organization'::VARCHAR, 'sam'::VARCHAR, 'UEISUB000001'::VARCHAR, 'org:sub1'::VARCHAR,
                     'Past Director'::VARCHAR, DATE '2019-01-01', DATE '2021-12-31',
                     FALSE::BOOLEAN, FALSE::BOOLEAN, 'sec:form4'::VARCHAR, 1::BIGINT, FALSE::BOOLEAN, 'publishable'::VARCHAR)
                ) AS t({rel_cols})
            ) TO '{pr_dir_p}' (FORMAT PARQUET)
            """
        )
        con.execute(
            f"""
            COPY (
                SELECT * FROM (VALUES (
                    'k_sanc_1'::VARCHAR, DATE '2026-12-23', 'excluded_by_agency'::VARCHAR,
                    'organization'::VARCHAR, 'sam'::VARCHAR, 'UEISUB000001'::VARCHAR, 'org:sub1'::VARCHAR,
                    'gov_unit'::VARCHAR, 'federal_agencies'::VARCHAR, 'environmental-protection-agency'::VARCHAR, 'gov_unit:us_epa'::VARCHAR,
                    'Debarment'::VARCHAR, DATE '2025-03-01', NULL::DATE,
                    TRUE::BOOLEAN, FALSE::BOOLEAN, 'sam:exclusions'::VARCHAR, 1::BIGINT, FALSE::BOOLEAN, 'publishable'::VARCHAR
                )) AS t({rel_cols})
            ) TO '{pr_sanc_p}' (FORMAT PARQUET)
            """
        )
        con.execute(
            f"""
            COPY (
                SELECT * FROM (VALUES
                    ('k_rev_1'::VARCHAR, DATE '2026-12-23', 'former_official_of'::VARCHAR,
                     'person'::VARCHAR, 'lda_lobbyist'::VARCHAR, 'LOB-100'::VARCHAR, 'person:p1'::VARCHAR,
                     'organization'::VARCHAR, 'federal_agencies'::VARCHAR, 'mega'::VARCHAR, 'org:megahub'::VARCHAR,
                     'Deputy Director'::VARCHAR, DATE '2020-01-01', NULL::DATE,
                     TRUE::BOOLEAN, FALSE::BOOLEAN, 'lda:covered-positions'::VARCHAR, 1::BIGINT, FALSE::BOOLEAN, 'publishable'::VARCHAR),
                    ('k_rev_2'::VARCHAR, DATE '2026-12-23', 'former_official_of'::VARCHAR,
                     'person'::VARCHAR, 'lda_lobbyist'::VARCHAR, 'LOB-300'::VARCHAR, 'person:p3'::VARCHAR,
                     'organization'::VARCHAR, 'federal_agencies'::VARCHAR, 'mega'::VARCHAR, 'org:megahub'::VARCHAR,
                     'Counsel'::VARCHAR, DATE '2020-01-01', NULL::DATE,
                     TRUE::BOOLEAN, FALSE::BOOLEAN, 'lda:covered-positions'::VARCHAR, 1::BIGINT, FALSE::BOOLEAN, 'publishable'::VARCHAR)
                ) AS t({rel_cols})
            ) TO '{pr_rev_p}' (FORMAT PARQUET)
            """
        )

        # Verbatim primary-source relationship_episodes
        ep_cols = "relationship_key, relationship_type, evidence_locator, audience"
        con.execute(
            f"COPY (SELECT * FROM (VALUES ('k_lob_1', 'lobbies_for', 'lda:filing:2024-Q1-99001', 'publishable')) AS t({ep_cols})) TO '{ep_lob_p}' (FORMAT PARQUET)"
        )
        con.execute(
            f"""
            COPY (
                SELECT * FROM (VALUES
                    ('k_own_1', 'gleif_direct_parent', 'gleif:rr:sub1->mid1:2025-12-01', 'publishable'),
                    ('k_own_2', 'gleif_direct_parent', 'gleif:rr:mid1->top1:2025-12-01', 'publishable'),
                    ('k_own_conf', 'gleif_direct_parent', 'gleif:rr:sub1->conf:2024-06-01', 'publishable')
                ) AS t({ep_cols})
            ) TO '{ep_own_p}' (FORMAT PARQUET)
            """
        )
        con.execute(
            f"""
            COPY (
                SELECT * FROM (VALUES
                    ('k_dir_1', 'director_of', 'sec:edgar:0000123456-24-000111', 'publishable'),
                    ('k_dir_assumed', 'director_of', 'sec:edgar:0000123456-21-000222', 'publishable'),
                    ('k_dir_hist', 'director_of', 'sec:edgar:0000123456-19-000333', 'publishable')
                ) AS t({ep_cols})
            ) TO '{ep_dir_p}' (FORMAT PARQUET)
            """
        )
        con.execute(
            f"COPY (SELECT * FROM (VALUES ('k_sanc_1', 'excluded_by_agency', 'sam:excl:EX-2025-0042', 'publishable')) AS t({ep_cols})) TO '{ep_sanc_p}' (FORMAT PARQUET)"
        )
        con.execute(
            f"""
            COPY (
                SELECT * FROM (VALUES
                    ('k_rev_1', 'former_official_of', 'lda:covered:p1-mega-2020', 'publishable'),
                    ('k_rev_2', 'former_official_of', 'lda:covered:p3-mega-2020', 'publishable')
                ) AS t({ep_cols})
            ) TO '{ep_rev_p}' (FORMAT PARQUET)
            """
        )

    pr_parts = [
        _part_entry(
            "relationship_type=lobbies_for",
            "projected_relationships/relationship_type=lobbies_for/part-00.parquet",
            {"relationship_type": "lobbies_for"},
            1,
        ),
        _part_entry(
            "relationship_type=gleif_direct_parent",
            "projected_relationships/relationship_type=gleif_direct_parent/part-00.parquet",
            {"relationship_type": "gleif_direct_parent"},
            4,
        ),
        _part_entry(
            "relationship_type=director_of",
            "projected_relationships/relationship_type=director_of/part-00.parquet",
            {"relationship_type": "director_of"},
            3,
        ),
        _part_entry(
            "relationship_type=excluded_by_agency",
            "projected_relationships/relationship_type=excluded_by_agency/part-00.parquet",
            {"relationship_type": "excluded_by_agency"},
            1,
        ),
        _part_entry(
            "relationship_type=former_official_of",
            "projected_relationships/relationship_type=former_official_of/part-00.parquet",
            {"relationship_type": "former_official_of"},
            2,
        ),
    ]
    ep_parts = [
        _part_entry(
            "relationship_type=lobbies_for",
            "relationship_episodes/relationship_type=lobbies_for/part-00.parquet",
            {"relationship_type": "lobbies_for"},
            1,
        ),
        _part_entry(
            "relationship_type=gleif_direct_parent",
            "relationship_episodes/relationship_type=gleif_direct_parent/part-00.parquet",
            {"relationship_type": "gleif_direct_parent"},
            3,
        ),
        _part_entry(
            "relationship_type=director_of",
            "relationship_episodes/relationship_type=director_of/part-00.parquet",
            {"relationship_type": "director_of"},
            3,
        ),
        _part_entry(
            "relationship_type=excluded_by_agency",
            "relationship_episodes/relationship_type=excluded_by_agency/part-00.parquet",
            {"relationship_type": "excluded_by_agency"},
            1,
        ),
        _part_entry(
            "relationship_type=former_official_of",
            "relationship_episodes/relationship_type=former_official_of/part-00.parquet",
            {"relationship_type": "former_official_of"},
            2,
        ),
    ]
    id_parts = [
        _part_entry(
            "entity_kind=organization",
            "entity_identifiers/entity_kind=organization/part-00.parquet",
            {"entity_kind": "organization"},
            2,
        ),
        _part_entry(
            "entity_kind=person", "entity_identifiers/entity_kind=person/part-00.parquet", {"entity_kind": "person"}, 2
        ),
    ]
    lbl_parts = [
        _part_entry(
            "entity_kind=organization",
            "entity_labels/entity_kind=organization/part-00.parquet",
            {"entity_kind": "organization"},
            1,
        ),
        _part_entry(
            "entity_kind=person", "entity_labels/entity_kind=person/part-00.parquet", {"entity_kind": "person"}, 1
        ),
    ]

    pub_doc: dict[str, Any] = {
        "schemaVersion": "spicyentities.publication.v2",
        "releaseId": f"urn:spicyentities:release:{release_slug}",
        "lockSha256": lock_sha256,
        "publishedAt": "2026-12-23T00:00:00Z",
        "baseUrl": pub_base,
        "prefix": prefix,
        "statutoryNotice": "Public SpicyEntities v2 test export (strictly publishable).",
        "privacyAudit": {"passed": True, "internalRowsDropped": 42},
        "tables": {
            "people": _single_table("people.parquet", 4),
            "organizations": _single_table("organizations.parquet", 7),
            "government_units": _single_table("government_units.parquet", 1),
            "government_unit_codes": _single_table("government_unit_codes.parquet", 1),
            "government_unit_events": _single_table("government_unit_events.parquet", 1),
            "entity_resolution": _single_table("entity_resolution.parquet", 13),
            "entity_redirects": _single_table("entity_redirects.parquet", 2),
            "organization_crosswalk": _single_table("organization_crosswalk.parquet", 2),
            "person_crosswalk": _single_table("person_crosswalk.parquet", 1),
            "entity_lifecycle_events": _single_table("entity_lifecycle_events.parquet", 1),
            "entity_identifiers": {
                "audience": "publishable",
                "rows": sum(p["rows"] for p in id_parts),
                "bytes": sum(p["bytes"] for p in id_parts),
                "partitionKeys": ["entity_kind"],
                "parts": id_parts,
            },
            "entity_labels": {
                "audience": "publishable",
                "rows": sum(p["rows"] for p in lbl_parts),
                "bytes": sum(p["bytes"] for p in lbl_parts),
                "partitionKeys": ["entity_kind"],
                "parts": lbl_parts,
            },
            "projected_relationships": {
                "audience": "publishable",
                "rows": sum(p["rows"] for p in pr_parts),
                "bytes": sum(p["bytes"] for p in pr_parts),
                "partitionKeys": ["relationship_type"],
                "parts": pr_parts,
            },
            "relationship_episodes": {
                "audience": "publishable",
                "rows": sum(p["rows"] for p in ep_parts),
                "bytes": sum(p["bytes"] for p in ep_parts),
                "partitionKeys": ["relationship_type"],
                "parts": ep_parts,
            },
        },
    }

    if include_graph:
        nodes_p = rel_dir / "graph_nodes.parquet"
        topo_p = rel_dir / "graph_topology.parquet"
        lob_shard_p = rel_dir / "graph_topology_lobbying_fara.parquet"
        # Vocab indices: 0=director_of, 1=former_official_of, 2=gleif_direct_parent, 3=lobbies_for
        vocab_json = json.dumps(["director_of", "former_official_of", "gleif_direct_parent", "lobbies_for"])
        with duckdb.connect() as con:
            # Node 5 (org:megahub) has strict_degree=500 so Tier 1 (250) skips it and Tier 2 (5000) crosses it!
            con.execute(
                f"""
                COPY (
                    SELECT * FROM (VALUES
                        (0::INT, 'person:person:p1', 'person:p1', 0::TINYINT, 0::INT, 3::INT, 0::INT, 4::INT, 3::INT, 'Alice Lobbyist'),
                        (1::INT, 'organization:org:sub1', 'org:sub1', 1::TINYINT, 3::INT, 1::INT, 1::INT, 2::INT, 2::INT, 'Acme Operating Sub LLC'),
                        (2::INT, 'organization:org:mid1', 'org:mid1', 1::TINYINT, 4::INT, 1::INT, 2::INT, 4::INT, 3::INT, 'Acme Intermediate Holdings'),
                        (3::INT, 'person:person:p2', 'person:p2', 0::TINYINT, 5::INT, 1::INT, 1::INT, 2::INT, 2::INT, 'Bob Executive'),
                        (4::INT, 'organization:org:top1', 'org:top1', 1::TINYINT, 6::INT, 0::INT, 1::INT, 1::INT, 1::INT, 'Apex Sovereign Capital'),
                        (5::INT, 'organization:org:megahub', 'org:megahub', 1::TINYINT, 6::INT, 0::INT, 2::INT, 500::INT, 500::INT, 'Federal Mega Agency'),
                        (6::INT, 'person:person:p3', 'person:p3', 0::TINYINT, 6::INT, 1::INT, 0::INT, 1::INT, 1::INT, 'Carol Hub Neighbor')
                    ) AS t(node_idx, node, entity_id, entity_kind, out_offset, out_degree, in_degree, link_degree, strict_degree, canonical_name)
                ) TO '{nodes_p}' (FORMAT PARQUET)
                """
            )
            # Edges:
            # 0: p1 -> sub1 (lobbies_for, strict=97)
            # 1: p1 -> mid1 (director_of, assumed_open=35) -- 2-hop shortcut ONLY when include_assumed_open=True!
            # 2: p1 -> p2   (director_of, conflict=21)     -- 1-hop shortcut NEVER traversed!
            # 3: p1 -> p2   (gleif_direct_parent, cycle_quarantined=25) -- 1-hop shortcut NEVER traversed!
            # 4: sub1 -> mid1 (gleif_direct_parent, strict=97)
            # 5: p2 -> mid1 (director_of, strict=97)
            # 6: mid1 -> top1 (gleif_direct_parent, strict=97)
            # 7: p1 -> megahub (former_official_of, strict=97)
            # 8: p3 -> megahub (former_official_of, strict=97)
            con.execute(
                f"""
                COPY (
                    SELECT * FROM (VALUES
                        (0::INT, 0::INT, 1::INT, 3::SMALLINT, {FLAG_STRICT}::UTINYINT, DATE '2024-01-01', NULL::DATE, 2::INT),
                        (1::INT, 0::INT, 2::INT, 0::SMALLINT, {FLAG_ASSUMED_OPEN}::UTINYINT, DATE '2021-02-01', NULL::DATE, 1::INT),
                        (2::INT, 0::INT, 3::INT, 0::SMALLINT, {FLAG_CONFLICT}::UTINYINT, DATE '2024-01-01', NULL::DATE, 1::INT),
                        (3::INT, 0::INT, 3::INT, 2::SMALLINT, {FLAG_CYCLE_QUAR}::UTINYINT, DATE '2024-01-01', NULL::DATE, 1::INT),
                        (4::INT, 1::INT, 2::INT, 2::SMALLINT, {FLAG_STRICT}::UTINYINT, DATE '2023-01-01', NULL::DATE, 1::INT),
                        (5::INT, 3::INT, 2::INT, 0::SMALLINT, {FLAG_STRICT}::UTINYINT, DATE '2024-02-01', NULL::DATE, 1::INT),
                        (6::INT, 2::INT, 4::INT, 2::SMALLINT, {FLAG_STRICT}::UTINYINT, DATE '2023-01-01', NULL::DATE, 1::INT),
                        (7::INT, 0::INT, 5::INT, 1::SMALLINT, {FLAG_STRICT}::UTINYINT, DATE '2020-01-01', NULL::DATE, 1::INT),
                        (8::INT, 6::INT, 5::INT, 1::SMALLINT, {FLAG_STRICT}::UTINYINT, DATE '2020-01-01', NULL::DATE, 1::INT),
                        (9::INT, 3::INT, 1::INT, 0::SMALLINT, 0::UTINYINT, DATE '2019-01-01', DATE '2021-12-31', 1::INT)
                    ) AS t(edge_idx, src_idx, dst_idx, rel_type_id, flags, valid_from, valid_through, episode_count)
                ) TO '{topo_p}' (FORMAT PARQUET, KV_METADATA {{'spicyentities.rel_type_vocab': '{vocab_json}'}})
                """
            )
            con.execute(
                f"""
                COPY (
                    SELECT 0::INT AS edge_idx, 0::INT AS src_idx, 1::INT AS dst_idx,
                           3::SMALLINT AS rel_type_id, {FLAG_STRICT}::UTINYINT AS flags,
                           DATE '2024-01-01' AS valid_from, NULL::DATE AS valid_through, 2::INT AS episode_count
                ) TO '{lob_shard_p}' (FORMAT PARQUET, KV_METADATA {{'spicyentities.rel_type_vocab': '{vocab_json}'}})
                """
            )

        def _gpin(fpath: Path, rel: str, rows: int) -> dict[str, Any]:
            raw = fpath.read_bytes()
            return {
                "path": rel,
                "url": f"{pub_base}/{rel}",
                "sha256": sha256(raw).hexdigest(),
                "bytes": len(raw),
                "rows": rows,
            }

        pub_doc["graphArtifacts"] = {
            "audience": "publishable",
            "topology": _gpin(topo_p, f"{prefix}/graph_topology.parquet", 10),
            "nodes": _gpin(nodes_p, f"{prefix}/graph_nodes.parquet", 7),
            "familyShards": {
                "lobbying_fara": _gpin(lob_shard_p, f"{prefix}/graph_topology_lobbying_fara.parquet", 1),
            },
        }

    if include_derived:
        duc_p = rel_dir / "derived_ultimate_controllers.parquet"
        with duckdb.connect() as con:
            con.execute(
                f"""
                COPY (
                    SELECT
                        'org:sub1'::VARCHAR AS subject_entity_id,
                        'org:top1'::VARCHAR AS ultimate_controller_entity_id,
                        'derived'::VARCHAR AS assertion_basis,
                        'alpha-icon@v1'::VARCHAR AS method_version,
                        0.50::DOUBLE AS alpha_threshold,
                        0.82::DOUBLE AS integrated_ownership_share,
                        'sole_majority'::VARCHAR AS control_status,
                        2::INT AS hop_count,
                        FALSE::BOOLEAN AS crossed_cycle_scc,
                        FALSE::BOOLEAN AS weights_normalized,
                        ['org:mid1']::VARCHAR[] AS conduit_entity_ids,
                        ['k_own_1', 'k_own_2']::VARCHAR[] AS supporting_relationship_keys,
                        DATE '2026-12-23' AS as_of,
                        'publishable'::VARCHAR AS audience
                ) TO '{duc_p}' (FORMAT PARQUET)
                """
            )
        raw_duc = duc_p.read_bytes()
        pub_doc["derivedTables"] = {
            "audience": "publishable",
            "ultimate_controllers": {
                "assertionBasis": "derived",
                "methodVersion": "alpha-icon@v1",
                "path": f"{prefix}/derived_ultimate_controllers.parquet",
                "url": f"{pub_base}/{prefix}/derived_ultimate_controllers.parquet",
                "sha256": sha256(raw_duc).hexdigest(),
                "bytes": len(raw_duc),
                "rows": 1,
            },
        }

    if include_power_diff:
        pd_dir = se_root / "power_diff"
        pd_dir.mkdir(parents=True, exist_ok=True)
        own_edge = {
            "relationship_key": "k_own_1",
            "relationship_type": "gleif_direct_parent",
            "subject": {
                "entity_id": "org:sub1",
                "entity_kind": "organization",
                "canonical_name": "Acme Operating Sub LLC",
            },
            "object": {
                "entity_id": "org:mid1",
                "entity_kind": "organization",
                "canonical_name": "Acme Intermediate Holdings",
            },
            "locators": ["gleif:rr:sub1->mid1:2025-12-01"],
        }
        lob_edge = {
            "relationship_key": "k_lob_1",
            "relationship_type": "lobbies_for",
            "subject": {"entity_id": "person:p1", "entity_kind": "person", "canonical_name": "Alice Lobbyist"},
            "object": {
                "entity_id": "org:sub1",
                "entity_kind": "organization",
                "canonical_name": "Acme Operating Sub LLC",
            },
            "locators": ["lda:filing:2024-Q1-99001"],
        }
        sanc_edge = {
            "relationship_key": "k_sanc_1",
            "relationship_type": "excluded_by_agency",
            "subject": {
                "entity_id": "org:sub1",
                "entity_kind": "organization",
                "canonical_name": "Acme Operating Sub LLC",
            },
            "object": {
                "entity_id": "gov_unit:us_epa",
                "entity_kind": "gov_unit",
                "canonical_name": "Environmental Protection Agency",
            },
            "locators": ["sam:excl:EX-2025-0042"],
        }
        latest_doc = {
            "schema_version": "spicyentities.power_diff.v1",
            "diff_id": "diff70to71abcdef",
            "rollup_granularity": "release",
            "prev_release": {"release_id": "seed-v70", "lock_sha256": "a" * 64, "as_of": "2026-12-16"},
            "curr_release": {"release_id": "seed-v71", "lock_sha256": lock_sha256, "as_of": "2026-12-23"},
            "summary": {
                "entities_added": 2,
                "entities_redirected": 1,
                "entities_split": 0,
                "edges_added": 3,
                "edges_ended": 0,
                "edges_reopened": 0,
                "edges_newly_conflicted": 0,
                "ownership_changes": 1,
                "leadership_changes": 0,
                "lobbying_changes": 1,
                "sanctions_exclusions_changes": 1,
            },
            "entities_added": [
                {
                    "entity_id": "ref_org:ct0001234",
                    "entity_kind": "organization",
                    "canonical_name": "Nutmeg Charter LLC",
                },
                {"entity_id": "person:p3", "entity_kind": "person", "canonical_name": "Carol Hub Neighbor"},
            ],
            "entities_redirected": [
                {"superseded_id": "org:old_sub", "current_id": "org:sub1", "entity_kind": "organization"},
            ],
            "entities_split": [],
            "edges_added": [own_edge, lob_edge, sanc_edge],
            "edges_ended": [],
            "edges_reopened": [],
            "edges_newly_conflicted": [],
            "buckets": {
                "ownership": [{"change_kind": "added", **own_edge}],
                "leadership": [],
                "lobbying": [{"change_kind": "added", **lob_edge}],
                "sanctions_exclusions": [{"change_kind": "added", **sanc_edge}],
            },
            "locators": [
                "gleif:rr:sub1->mid1:2025-12-01",
                "lda:filing:2024-Q1-99001",
                "sam:excl:EX-2025-0042",
            ],
            "privacy": {
                "audience": power_diff_privacy_audience,
                "contains_private_individuals": power_diff_contains_private,
                "statutory_notice": "Public power diff notice.",
            },
        }
        hist_doc = {
            **latest_doc,
            "diff_id": "diff69to70abcdef",
            "prev_release": {"release_id": "seed-v69", "lock_sha256": "b" * 64, "as_of": "2026-12-09"},
            "curr_release": {"release_id": "seed-v70", "lock_sha256": "a" * 64, "as_of": "2026-12-16"},
            "edges_added": [lob_edge],
            "buckets": {
                "ownership": [],
                "leadership": [],
                "lobbying": [{"change_kind": "added", **lob_edge}],
                "sanctions_exclusions": [],
            },
            "locators": ["lda:filing:2024-Q1-99001"],
            "privacy": {
                "audience": "publishable",
                "contains_private_individuals": False,
                "statutory_notice": "Public.",
            },
        }
        latest_bytes = json.dumps(latest_doc, sort_keys=True).encode("utf-8")
        hist_bytes = json.dumps(hist_doc, sort_keys=True).encode("utf-8")
        latest_rel = "power_diff/seed-v70__to__seed-v71.v1.json"
        hist_rel = "power_diff/seed-v69__to__seed-v70.v1.json"
        (se_root / latest_rel).write_bytes(latest_bytes)
        (se_root / hist_rel).write_bytes(hist_bytes)
        latest_sha = sha256(latest_bytes).hexdigest()
        hist_sha = sha256(hist_bytes).hexdigest()
        if tamper_power_diff:
            (se_root / latest_rel).write_bytes(latest_bytes[:-1] + b" ")

        index_doc = {
            "schema_version": "spicyentities.power_diff_index.v1",
            "latest": {
                "prevReleaseId": "seed-v70",
                "currReleaseId": "seed-v71",
                "path": latest_rel,
                "url": f"{pub_base}/{latest_rel}",
                "sha256": latest_sha,
                "bytes": len(latest_bytes),
            },
            "diffs": [
                {
                    "prevReleaseId": "seed-v69",
                    "currReleaseId": "seed-v70",
                    "path": hist_rel,
                    "url": f"{pub_base}/{hist_rel}",
                    "sha256": hist_sha,
                    "bytes": len(hist_bytes),
                },
            ],
        }
        index_bytes = json.dumps(index_doc, sort_keys=True).encode("utf-8")
        index_rel = "power_diff/index.json"
        (se_root / index_rel).write_bytes(index_bytes)

        pub_doc["powerDiff"] = {
            "audience": "publishable",
            "latest": {
                "prevReleaseId": "seed-v70",
                "currReleaseId": "seed-v71",
                "path": latest_rel,
                "url": f"{pub_base}/{latest_rel}",
                "sha256": latest_sha,
                "bytes": len(latest_bytes),
            },
            "index": {
                "path": index_rel,
                "url": f"{pub_base}/{index_rel}",
                "sha256": sha256(index_bytes).hexdigest(),
                "bytes": len(index_bytes),
            },
        }

    (se_root / "publication.v2.json").write_bytes(json.dumps(pub_doc, indent=2).encode("utf-8"))
    return f"{pub_base}/publication.v2.json", root


def test_entity_six_degrees_strict_assumed_open_hub_caps_families_and_graceful_degradation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    monkeypatch.setenv("SPICYENTITIES_ALLOW_LOOPBACK_HTTP", "1")
    remote.clear_spicyentities_remote_cache()

    srv_root = tmp_path / "srv"
    cache_dir = tmp_path / "cache"
    with _serve_root(srv_root) as (origin, _):
        ptr, _ = _write_rich_v2_publication(srv_root, base_url=origin)

        # 1. Strict default (flags & 64): skips assumed_open (2-hop), conflict (1-hop), cycle_quarantined (1-hop)
        #    and returns exact 3-hop path p1 -> sub1 -> mid1 <- p2 with verbatim primary locators!
        strict_res = power.query_entity_six_degrees(
            src_entity_id="person:p1",
            dst_entity_id="person:p2",
            pointer_url=ptr,
            cache_dir=cache_dir,
        )
        assert strict_res["status"] == "ok"
        assert strict_res["found"] is True
        assert strict_res["tier_used"] == 1
        assert strict_res["path_count"] == 1
        path = strict_res["paths"][0]
        assert path["hops"] == 3
        assert [n["entity_id"] for n in path["nodes"]] == ["person:p1", "org:sub1", "org:mid1", "person:p2"]
        assert [n["canonical_name"] for n in path["nodes"]] == [
            "Alice Lobbyist",
            "Acme Operating Sub LLC",
            "Acme Intermediate Holdings",
            "Bob Executive",
        ]
        assert all(e["certainty"] == "verified_current" for e in path["edges"])
        assert set(strict_res["locators"]) == {
            "lda:filing:2024-Q1-99001",
            "gleif:rr:sub1->mid1:2025-12-01",
            "sec:edgar:0000123456-24-000111",
        }

        # 2. Opt-in include_assumed_open=True traverses assumed_open 2-hop shortcut p1 -> mid1 <- p2
        #    while STILL NEVER traversing conflict (bit4) or cycle_quarantined (bit3) 1-hop shortcuts!
        open_res = power.query_entity_six_degrees(
            src_entity_id="person:p1",
            dst_entity_id="person:p2",
            include_assumed_open=True,
            pointer_url=ptr,
            cache_dir=cache_dir,
        )
        assert open_res["found"] is True
        best_open = open_res["paths"][0]
        assert best_open["hops"] == 2
        assert [n["entity_id"] for n in best_open["nodes"]] == ["person:p1", "org:mid1", "person:p2"]
        assert best_open["edges"][0]["assumed_open"] is True
        assert best_open["edges"][0]["certainty"] == "assumed_open"
        assert "sec:edgar:0000123456-21-000222" in best_open["edges"][0]["locators"]

        # 3. Two-Tier progressive hub-cap: p1 <-> p3 only connects via org:megahub (degree=500)
        #    -> Tier 1 (250) skips megahub, Tier 2 (5000) finds 2-hop path!
        hub_res = power.query_entity_six_degrees(
            src_entity_id="person:p1",
            dst_entity_id="person:p3",
            tier1_hub_cap=250,
            tier2_hub_cap=5000,
            pointer_url=ptr,
            cache_dir=cache_dir,
        )
        assert hub_res["found"] is True
        assert hub_res["tier_used"] == 2
        assert hub_res["hub_cap_used"] == 5000
        assert [n["entity_id"] for n in hub_res["paths"][0]["nodes"]] == ["person:p1", "org:megahub", "person:p3"]
        assert "lda:covered:p1-mega-2020" in hub_res["locators"]
        assert "lda:covered:p3-mega-2020" in hub_res["locators"]

        # 4. Relationship family filter via familyShards + rel_type_vocab metadata
        lob_only = power.query_entity_six_degrees(
            src_entity_id="person:p1",
            dst_entity_id="org:sub1",
            relationship_families=["lobbying_fara"],
            pointer_url=ptr,
            cache_dir=cache_dir,
        )
        assert lob_only["found"] is True
        assert lob_only["provenance"]["graph_artifacts"]["shard"] == "lobbying_fara"
        assert lob_only["paths"][0]["edges"][0]["relationship_family"] == "lobbying_fara"

        lob_blocked = power.query_entity_six_degrees(
            src_entity_id="person:p1",
            dst_entity_id="person:p2",
            relationship_families=["lobbying_fara"],
            pointer_url=ptr,
            cache_dir=cache_dir,
        )
        assert lob_blocked["found"] is False
        assert lob_blocked["paths"] == []

        # 5. 1-hop redirect on src_entity_id (person:p1_old -> person:p1)
        redir_res = power.query_entity_six_degrees(
            src_entity_id="person:p1_old",
            dst_entity_id="org:sub1",
            pointer_url=ptr,
            cache_dir=cache_dir,
        )
        assert redir_res["found"] is True
        assert redir_res["requested_src_entity_id"] == "person:p1_old"
        assert redir_res["filters"]["src_entity_id"] == "person:p1"

    # 6. Graceful degradation when graphArtifacts absent
    remote.clear_spicyentities_remote_cache()
    no_graph_root = tmp_path / "no-graph"
    with _serve_root(no_graph_root) as (origin, _):
        ptr_ng, _ = _write_rich_v2_publication(no_graph_root, base_url=origin, include_graph=False)
        unavail = power.query_entity_six_degrees(
            src_entity_id="person:p1",
            dst_entity_id="person:p2",
            pointer_url=ptr_ng,
            cache_dir=cache_dir,
        )
        assert unavail["status"] == "unavailable"
        assert "graphArtifacts" in unavail["reason"]


def test_entity_dossier_all_five_id_kinds_redirects_ownership_and_derived_ultimate_controller(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    monkeypatch.setenv("SPICYENTITIES_ALLOW_LOOPBACK_HTTP", "1")
    remote.clear_spicyentities_remote_cache()

    srv_root = tmp_path / "srv"
    cache_dir = tmp_path / "cache"
    with _serve_root(srv_root) as (origin, _):
        ptr, _ = _write_rich_v2_publication(srv_root, base_url=origin)

        # 1. Org dossier via 1-hop entity_redirects (org:old_sub -> org:sub1) + bounded ownership + derived UC!
        org_doc = power.query_entity_dossier(
            entity_id="org:old_sub",
            max_ownership_depth=5,
            pointer_url=ptr,
            cache_dir=cache_dir,
        )
        assert org_doc["status"] == "ok"
        assert org_doc["schema_version"] == "spicyentities.dossier.v1"
        assert org_doc["found"] is True
        assert org_doc["requested_entity_id"] == "org:old_sub"
        assert org_doc["resolved_entity_id"] == "org:sub1"
        assert org_doc["resolution"]["resolution_status"] == "redirected"
        assert "org:old_sub" in org_doc["resolution"]["redirected_from"]
        assert org_doc["crosswalk"]["uei"] == "UEISUB000001"
        assert org_doc["identifiers"][0]["source_identifier"] == "UEISUB000001"
        assert org_doc["labels"][0]["label"] == "Acme Sub"
        assert org_doc["lifecycle_events"][0]["event_kind"] == "formed"

        # Ownership tree: mid1 (depth 1), conf_parent (depth 1, conflict=True), top1 (depth 2 via mid1),
        # and hidden_grand MUST NOT appear because traversal stops at conflicted parent!
        parent_ids = [p["entity_id"] for p in org_doc["ownership_tree"]["parents"]]
        assert "org:mid1" in parent_ids
        assert "org:top1" in parent_ids
        assert "org:conf_parent" in parent_ids
        assert "org:hidden_grand" not in parent_ids

        # Depth bound check: max_ownership_depth=1 omits org:top1
        depth1_doc = power.query_entity_dossier(
            entity_id="org:sub1",
            max_ownership_depth=1,
            pointer_url=ptr,
            cache_dir=cache_dir,
        )
        assert "org:top1" not in [p["entity_id"] for p in depth1_doc["ownership_tree"]["parents"]]

        # Derived alpha-ICON ultimate controller badge + primary locators!
        duc = org_doc["derived_ultimate_controller"]
        assert duc is not None
        assert duc["assertion_basis"] == "derived"
        assert duc["method_version"] == "alpha-icon@v1"
        assert duc["ultimate_controller_entity_id"] == "org:top1"
        assert duc["ultimate_controller"]["canonical_name"] == "Apex Sovereign Capital"
        assert duc["integrated_ownership_share"] == pytest.approx(0.82)
        assert duc["conduit_entity_ids"] == ["org:mid1"]
        assert duc["supporting_relationship_keys"] == ["k_own_1", "k_own_2"]
        assert duc["locators"] == [
            "gleif:rr:mid1->top1:2025-12-01",
            "gleif:rr:sub1->mid1:2025-12-01",
        ]

        # Buckets: lobbying + sanctions present; historical director excluded by default, included on opt-in
        assert len(org_doc["lobbying_and_fara"]) == 1
        assert len(org_doc["sanctions_and_exclusions"]) == 1
        assert len(org_doc["leadership_and_roles"]) == 0
        hist_doc = power.query_entity_dossier(
            entity_id="org:sub1",
            include_historical=True,
            pointer_url=ptr,
            cache_dir=cache_dir,
        )
        assert len(hist_doc["leadership_and_roles"]) == 1
        assert hist_doc["leadership_and_roles"][0]["locators"] == ["sec:edgar:0000123456-19-000333"]

        # 2. Tier-2 ref_org:*
        ref_org = power.query_entity_dossier(entity_id="ref_org:ct0001234", pointer_url=ptr, cache_dir=cache_dir)
        assert ref_org["found"] is True
        assert ref_org["entity_kind"] == "organization"
        assert ref_org["identity_tier"] == "tier2_ref"
        assert ref_org["crosswalk"]["state_charter_id"] == "US-CT|0001234"

        # 3. Tier-2 ref_person:*
        ref_person = power.query_entity_dossier(entity_id="ref_person:rp1", pointer_url=ptr, cache_dir=cache_dir)
        assert ref_person["found"] is True
        assert ref_person["entity_kind"] == "person"
        assert ref_person["identity_tier"] == "tier2_ref"

        # 4. gov_unit:*
        gov_doc = power.query_entity_dossier(entity_id="gov_unit:us_epa", pointer_url=ptr, cache_dir=cache_dir)
        assert gov_doc["found"] is True
        assert gov_doc["entity_kind"] == "gov_unit"
        assert gov_doc["identifiers"][0]["source_identifier"] == "environmental-protection-agency"
        assert gov_doc["lifecycle_events"][0]["event_kind"] == "established"
        assert len(gov_doc["sanctions_and_exclusions"]) == 1

        # 5. person:* with assumed_open toggle
        p1_strict = power.query_entity_dossier(entity_id="person:p1", pointer_url=ptr, cache_dir=cache_dir)
        p1_open = power.query_entity_dossier(
            entity_id="person:p1",
            include_assumed_open=True,
            pointer_url=ptr,
            cache_dir=cache_dir,
        )
        assert len(p1_open["leadership_and_roles"]) == len(p1_strict["leadership_and_roles"]) + 1

        # 6. Unknown entity returns clean found=False
        missing = power.query_entity_dossier(entity_id="org:does_not_exist", pointer_url=ptr, cache_dir=cache_dir)
        assert missing["status"] == "ok" and missing["found"] is False


def test_entity_power_diff_filters_index_privacy_tamper_and_graceful_degradation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    monkeypatch.setenv("SPICYENTITIES_ALLOW_LOOPBACK_HTTP", "1")
    remote.clear_spicyentities_remote_cache()

    srv_root = tmp_path / "srv"
    with _serve_root(srv_root) as (origin, _):
        ptr, _ = _write_rich_v2_publication(srv_root, base_url=origin)

        # 1. Latest unfiltered
        latest = power.query_entity_power_diff(pointer_url=ptr)
        assert latest["status"] == "ok"
        assert latest["schema_version"] == "spicyentities.power_diff.v1"
        assert latest["diff_id"] == "diff70to71abcdef"
        assert latest["privacy"]["audience"] == "publishable"
        assert latest["summary"]["edges_added"] == 3
        assert len(latest["locators"]) == 3

        # 2. Bucket + entity_ids filter
        filtered = power.query_entity_power_diff(
            entity_ids=["person:p1", "ref_org:ct0001234"],
            bucket="lobbying",
            pointer_url=ptr,
        )
        assert filtered["summary"]["edges_added"] == 1
        assert filtered["summary"]["lobbying_changes"] == 1
        assert filtered["summary"]["ownership_changes"] == 0
        assert [e["entity_id"] for e in filtered["entities_added"]] == ["ref_org:ct0001234"]
        assert filtered["locators"] == ["lda:filing:2024-Q1-99001"]

        # 3. Historical diff resolved dynamically through verified powerDiff.index!
        hist = power.query_entity_power_diff(
            prev_release_id="seed-v69",
            curr_release_id="seed-v70",
            pointer_url=ptr,
        )
        assert hist["status"] == "ok"
        assert hist["diff_id"] == "diff69to70abcdef"
        assert hist["locators"] == ["lda:filing:2024-Q1-99001"]

        # 4. Missing release pair degrades gracefully
        missing_pair = power.query_entity_power_diff(
            prev_release_id="seed-v01",
            curr_release_id="seed-v02",
            pointer_url=ptr,
        )
        assert missing_pair["status"] == "unavailable"

        # 5. > 25 entity_ids rejected
        with pytest.raises(ValueError, match="at most 25"):
            power.query_entity_power_diff(
                entity_ids=[f"org:id{i:02d}" for i in range(26)],
                pointer_url=ptr,
            )

    # 6. Tampered SHA-256 fails closed!
    remote.clear_spicyentities_remote_cache()
    tamper_root = tmp_path / "tamper"
    with _serve_root(tamper_root) as (origin, _):
        ptr_t, _ = _write_rich_v2_publication(tamper_root, base_url=origin, tamper_power_diff=True)
        with pytest.raises(remote.SpicyEntitiesIntegrityError, match="SHA-256 mismatch"):
            power.query_entity_power_diff(pointer_url=ptr_t)

    # 7. Non-publishable privacy block inside JSON fails closed!
    remote.clear_spicyentities_remote_cache()
    bad_priv_root = tmp_path / "bad-priv"
    with _serve_root(bad_priv_root) as (origin, _):
        ptr_p, _ = _write_rich_v2_publication(
            bad_priv_root,
            base_url=origin,
            power_diff_privacy_audience="internal_evidence_only",
        )
        with pytest.raises(remote.SpicyEntitiesAudienceError, match="publishable"):
            power.query_entity_power_diff(pointer_url=ptr_p)

    # 8. Graceful degradation when powerDiff absent
    remote.clear_spicyentities_remote_cache()
    no_pd_root = tmp_path / "no-pd"
    with _serve_root(no_pd_root) as (origin, _):
        ptr_np, _ = _write_rich_v2_publication(no_pd_root, base_url=origin, include_power_diff=False)
        unavail = power.query_entity_power_diff(pointer_url=ptr_np)
        assert unavail["status"] == "unavailable"


def test_mcp_power_tools_glob_cache_dir_budget_hints_and_503_degradation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """End-to-end MCP invocation using glob-metacharacter cache dir ``cache[1]`` + sibling ``cache1``."""
    monkeypatch.setenv("SPICYENTITIES_ALLOW_LOOPBACK_HTTP", "1")
    remote.clear_spicyentities_remote_cache()

    srv_root = tmp_path / "srv"
    cache_bracket = tmp_path / "cache[1]"
    cache_sibling = tmp_path / "cache1"
    cache_sibling.mkdir(parents=True)
    # Place a decoy file in sibling cache1 to ensure glob escaping never resolves to cache1!
    (cache_sibling / "decoy.parquet").write_bytes(b"NOT_A_PARQUET")

    with _serve_root(srv_root) as (origin, _):
        ptr, _ = _write_rich_v2_publication(srv_root, base_url=origin)
        monkeypatch.setenv("SPICYENTITIES_PUBLICATION_URL", ptr)
        monkeypatch.setenv("SPICYENTITIES_CACHE_DIR", str(cache_bracket))

        async def _exercise() -> None:
            mcp = server.build_server()
            transport = InMemoryTransport(mcp)
            async with Client(transport, mode="legacy") as client:
                tools = {t.name: t for t in (await client.list_tools()).tools}
                for tname in ("entity_six_degrees", "entity_dossier", "entity_power_diff"):
                    assert tname in tools
                    desc = tools[tname].description or ""
                    sent = len(desc) + len(json.dumps(tools[tname].input_schema, separators=(",", ":")))
                    assert sent <= 2008, (tname, len(desc), sent)
                    assert not any(line[:1].isspace() for line in desc.splitlines()), tname

                # 1. Six degrees via MCP with cache[1]
                r6 = await client.call_tool(
                    "entity_six_degrees",
                    {"src_entity_id": "person:p1", "dst_entity_id": "person:p2"},
                )
                assert not r6.is_error and isinstance(r6.structured_content, dict)
                assert r6.structured_content["found"] is True
                assert r6.structured_content["paths"][0]["hops"] == 3

                # 2. Dossier via MCP with cache[1]
                rd = await client.call_tool("entity_dossier", {"entity_id": "org:old_sub"})
                assert not rd.is_error and isinstance(rd.structured_content, dict)
                assert rd.structured_content["resolved_entity_id"] == "org:sub1"
                assert rd.structured_content["derived_ultimate_controller"]["assertion_basis"] == "derived"

                # 3. Power diff via MCP
                rp = await client.call_tool(
                    "entity_power_diff",
                    {"entity_ids": ["org:sub1"], "bucket": "ownership"},
                )
                assert not rp.is_error and isinstance(rp.structured_content, dict)
                assert rp.structured_content["summary"]["ownership_changes"] == 1

                # 4. Structured parameter hints on invalid arguments
                bad_src = await client.call_tool(
                    "entity_six_degrees",
                    {"src_entity_id": "bad_id", "dst_entity_id": "person:p2"},
                )
                assert bad_src.is_error and bad_src.structured_content["hints"][0]["kind"] == "invalid_entity_id"

                bad_date = await client.call_tool(
                    "entity_dossier",
                    {"entity_id": "org:sub1", "as_of": "2026-99-99"},
                )
                assert bad_date.is_error and bad_date.structured_content["hints"][0]["kind"] == "invalid_date"

                bad_pd_eid = await client.call_tool(
                    "entity_power_diff",
                    {"entity_ids": ["invalid_entity"]},
                )
                assert bad_pd_eid.is_error and bad_pd_eid.structured_content["hints"][0]["kind"] == "invalid_entity_id"

                # P1-4 regressions: invalid release IDs produce structured ParameterHint; strict bool rejects strings/ints
                bad_pd_rel = await client.call_tool(
                    "entity_power_diff",
                    {"prev_release_id": "seed v70"},
                )
                assert bad_pd_rel.is_error and isinstance(bad_pd_rel.structured_content, dict)
                assert bad_pd_rel.structured_content["hints"][0]["kind"] == "invalid_release_id"

                bad_bool_6d = await client.call_tool(
                    "entity_six_degrees",
                    {"src_entity_id": "person:p1", "dst_entity_id": "person:p2", "include_assumed_open": "yes"},
                )
                assert bad_bool_6d.is_error is True

                bad_bool_hist = await client.call_tool(
                    "entity_dossier",
                    {"entity_id": "org:sub1", "include_historical": 1},
                )
                assert bad_bool_hist.is_error is True

                bad_bool_open = await client.call_tool(
                    "entity_dossier",
                    {"entity_id": "org:sub1", "include_assumed_open": "true"},
                )
                assert bad_bool_open.is_error is True

        asyncio.run(_exercise())

    # 5. Graceful 503 degradation for all three MCP tools
    remote.clear_spicyentities_remote_cache()
    with _serve_root(srv_root, status_override=503) as (down_origin, _):
        monkeypatch.setenv("SPICYENTITIES_PUBLICATION_URL", f"{down_origin}/spicyentities/publication.v2.json")
        mcp = server.build_server()
        for tname, args in (
            ("entity_six_degrees", {"src_entity_id": "person:p1", "dst_entity_id": "person:p2"}),
            ("entity_dossier", {"entity_id": "org:sub1"}),
            ("entity_power_diff", {}),
        ):
            reply = _call_mcp_dict(mcp, tname, args)
            assert reply["status"] == "unavailable"
            assert reply["error_kind"] == remote.SpicyEntitiesUnavailableError.__name__


def test_power_tools_execute_end_to_end_with_pyarrow_and_spicyentities_blocked(tmp_path: Path):
    """Hard invariant: all 3 power tools run end-to-end with pyarrow AND spicyentities blocked at import time."""
    srv_root = tmp_path / "srv"
    cache_dir = tmp_path / "cache[pyarrow_free]"
    with _serve_root(srv_root) as (origin, _):
        ptr, _ = _write_rich_v2_publication(srv_root, base_url=origin)
        script = textwrap.dedent(
            f"""
            import importlib.abc
            import os
            import sys

            class BlockForbiddenDeps(importlib.abc.MetaPathFinder):
                def find_spec(self, fullname, path, target=None):
                    root_pkg = fullname.split(".")[0]
                    if root_pkg in {{"pyarrow", "spicyentities"}}:
                        raise ModuleNotFoundError(f"Blocked {{fullname}} in pyarrow-free power tools test")
                    return None

            sys.meta_path.insert(0, BlockForbiddenDeps())
            os.environ["SPICYENTITIES_ALLOW_LOOPBACK_HTTP"] = "1"
            os.environ["SPICYENTITIES_PUBLICATION_URL"] = {ptr!r}
            os.environ["SPICYENTITIES_CACHE_DIR"] = {str(cache_dir)!r}

            import asyncio
            from spicy_regs import mcp_server

            mcp = mcp_server.build_server()
            r6 = asyncio.run(mcp.call_tool("entity_six_degrees", {{"src_entity_id": "person:p1", "dst_entity_id": "person:p2"}}))
            assert not r6.is_error and r6.structured_content["found"] is True

            rd = asyncio.run(mcp.call_tool("entity_dossier", {{"entity_id": "org:sub1"}}))
            assert not rd.is_error and rd.structured_content["derived_ultimate_controller"]["assertion_basis"] == "derived"

            rp = asyncio.run(mcp.call_tool("entity_power_diff", {{"bucket": "all"}}))
            assert not rp.is_error and rp.structured_content["summary"]["edges_added"] == 3

            assert "pyarrow" not in sys.modules
            assert "spicyentities" not in sys.modules
            """
        )
        env = {**os.environ, "PYTHONPATH": str(ROOT / "src")}
        result = subprocess.run(
            [sys.executable, "-c", script],
            capture_output=True,
            text=True,
            env=env,
            timeout=60,
            check=False,
        )
        assert result.returncode == 0, f"STDOUT:\n{result.stdout}\nSTDERR:\n{result.stderr}"


def test_dossier_drops_unverified_supporting_keys_and_omits_unverified_derived_controller(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """P1-1 regression: derived_ultimate_controller supporting_relationship_keys are verified against projected_relationships."""
    monkeypatch.setenv("SPICYENTITIES_ALLOW_LOOPBACK_HTTP", "1")

    def _run_with_keys(subdir: str, supp_keys_sql: str) -> dict[str, Any]:
        remote.clear_spicyentities_remote_cache()
        srv_root = tmp_path / subdir
        cache_dir = tmp_path / f"{subdir}-cache"
        with _serve_root(srv_root) as (origin, _):
            ptr, _ = _write_rich_v2_publication(srv_root, base_url=origin)
            se_root = srv_root / "spicyentities"
            pub_path = se_root / "publication.v2.json"
            doc = json.loads(pub_path.read_text(encoding="utf-8"))
            prefix = doc["prefix"]
            rel_dir = se_root / prefix

            # Rewrite derived_ultimate_controllers.parquet with test supporting_relationship_keys
            duc_p = rel_dir / "derived_ultimate_controllers.parquet"
            ep_own_p = rel_dir / "relationship_episodes" / "relationship_type=gleif_direct_parent" / "part-00.parquet"
            with duckdb.connect() as con:
                con.execute(
                    f"""
                    COPY (
                        SELECT
                            'org:sub1'::VARCHAR AS subject_entity_id,
                            'org:top1'::VARCHAR AS ultimate_controller_entity_id,
                            'derived'::VARCHAR AS assertion_basis,
                            'alpha-icon@v1'::VARCHAR AS method_version,
                            0.50::DOUBLE AS alpha_threshold,
                            0.82::DOUBLE AS integrated_ownership_share,
                            'sole_majority'::VARCHAR AS control_status,
                            2::INT AS hop_count,
                            FALSE::BOOLEAN AS crossed_cycle_scc,
                            FALSE::BOOLEAN AS weights_normalized,
                            ['org:mid1']::VARCHAR[] AS conduit_entity_ids,
                            {supp_keys_sql} AS supporting_relationship_keys,
                            DATE '2026-12-23' AS as_of,
                            'publishable'::VARCHAR AS audience
                    ) TO '{duc_p}' (FORMAT PARQUET)
                    """
                )
                # Inject a decoy episode for the unverified key so any unverified lookup would leak it!
                con.execute(
                    f"""
                    COPY (
                        SELECT * FROM (VALUES
                            ('k_own_1', 'gleif_direct_parent', 'gleif:rr:sub1->mid1:2025-12-01', 'publishable'),
                            ('k_own_2', 'gleif_direct_parent', 'gleif:rr:mid1->top1:2025-12-01', 'publishable'),
                            ('k_own_conf', 'gleif_direct_parent', 'gleif:rr:sub1->conf:2024-06-01', 'publishable'),
                            ('k_INTERNAL_UNVERIFIED_KEY', 'gleif_direct_parent', 'internal:secret:locator', 'publishable')
                        ) AS t(relationship_key, relationship_type, evidence_locator, audience)
                    ) TO '{ep_own_p}' (FORMAT PARQUET)
                    """
                )
            raw_duc = duc_p.read_bytes()
            doc["derivedTables"]["ultimate_controllers"]["sha256"] = sha256(raw_duc).hexdigest()
            doc["derivedTables"]["ultimate_controllers"]["bytes"] = len(raw_duc)
            raw_ep = ep_own_p.read_bytes()
            for part in doc["tables"]["relationship_episodes"]["parts"]:
                if part["partId"] == "relationship_type=gleif_direct_parent":
                    part["sha256"] = sha256(raw_ep).hexdigest()
                    part["bytes"] = len(raw_ep)
                    part["rows"] = 4
            doc["tables"]["relationship_episodes"]["bytes"] = sum(
                p["bytes"] for p in doc["tables"]["relationship_episodes"]["parts"]
            )
            doc["tables"]["relationship_episodes"]["rows"] = sum(
                p["rows"] for p in doc["tables"]["relationship_episodes"]["parts"]
            )
            pub_path.write_bytes(json.dumps(doc, indent=2).encode("utf-8"))
            return power.query_entity_dossier(entity_id="org:sub1", pointer_url=ptr, cache_dir=cache_dir)

    # Case 1: Mixed verified + unverified key -> drops unverified key and never expands its decoy episode!
    mixed = _run_with_keys("duc-mixed", "['k_own_1', 'k_INTERNAL_UNVERIFIED_KEY']::VARCHAR[]")
    duc = mixed["derived_ultimate_controller"]
    assert duc is not None
    assert duc["supporting_relationship_keys"] == ["k_own_1"]
    assert duc["locators"] == ["gleif:rr:sub1->mid1:2025-12-01"]
    assert "internal:secret:locator" not in mixed["locators"]

    # Case 2: Only unverified key -> omits derived_ultimate_controller fail-closed!
    only_unverified = _run_with_keys("duc-unverified", "['k_INTERNAL_UNVERIFIED_KEY']::VARCHAR[]")
    assert only_unverified["derived_ultimate_controller"] is None
    assert "internal:secret:locator" not in only_unverified["locators"]


def test_six_degrees_hop_enrichment_excludes_conflicted_historical_and_mismatched_assumed_open(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """P1-2 + P2-1 regressions: hop enrichment excludes conflicted/historical/mismatched rows and supports entity_redirects."""
    monkeypatch.setenv("SPICYENTITIES_ALLOW_LOOPBACK_HTTP", "1")
    remote.clear_spicyentities_remote_cache()

    srv_root = tmp_path / "srv"
    cache_dir = tmp_path / "cache"
    with _serve_root(srv_root) as (origin, _):
        ptr, _ = _write_rich_v2_publication(srv_root, base_url=origin)
        se_root = srv_root / "spicyentities"
        pub_path = se_root / "publication.v2.json"
        doc = json.loads(pub_path.read_text(encoding="utf-8"))
        prefix = doc["prefix"]
        rel_dir = se_root / prefix

        pr_lob_p = rel_dir / "projected_relationships" / "relationship_type=lobbies_for" / "part-00.parquet"
        ep_lob_p = rel_dir / "relationship_episodes" / "relationship_type=lobbies_for" / "part-00.parquet"
        pr_dir_p = rel_dir / "projected_relationships" / "relationship_type=director_of" / "part-00.parquet"
        ep_dir_p = rel_dir / "relationship_episodes" / "relationship_type=director_of" / "part-00.parquet"
        rel_cols = (
            "relationship_key, as_of, relationship_type, "
            "subject_kind, subject_system, subject_identifier, subject_entity_id, "
            "object_kind, object_system, object_identifier, object_entity_id, "
            "role_detail, valid_from, valid_through, "
            "is_current, assumed_open, asserted_by, episode_count, conflict, audience"
        )
        with duckdb.connect() as con:
            # Add conflicted + historical rows on the exact same (person:p1, org:sub1, lobbies_for) triple!
            con.execute(
                f"""
                COPY (
                    SELECT * FROM (VALUES
                        ('k_lob_1'::VARCHAR, DATE '2026-12-23', 'lobbies_for'::VARCHAR,
                         'person'::VARCHAR, 'lda_lobbyist'::VARCHAR, 'LOB-100'::VARCHAR, 'person:p1'::VARCHAR,
                         'organization'::VARCHAR, 'sam'::VARCHAR, 'UEISUB000001'::VARCHAR, 'org:sub1'::VARCHAR,
                         'Registered Lobbyist'::VARCHAR, DATE '2024-01-01', NULL::DATE,
                         TRUE::BOOLEAN, FALSE::BOOLEAN, 'lda:filings'::VARCHAR, 2::BIGINT, FALSE::BOOLEAN, 'publishable'::VARCHAR),
                        ('k_lob_conf'::VARCHAR, DATE '2026-12-23', 'lobbies_for'::VARCHAR,
                         'person'::VARCHAR, 'lda_lobbyist'::VARCHAR, 'LOB-100'::VARCHAR, 'person:p1'::VARCHAR,
                         'organization'::VARCHAR, 'sam'::VARCHAR, 'UEISUB000001'::VARCHAR, 'org:sub1'::VARCHAR,
                         'CONFLICTED_ROLE'::VARCHAR, DATE '2024-01-01', NULL::DATE,
                         TRUE::BOOLEAN, FALSE::BOOLEAN, 'lda:filings'::VARCHAR, 1::BIGINT, TRUE::BOOLEAN, 'publishable'::VARCHAR),
                        ('k_lob_hist'::VARCHAR, DATE '2026-12-23', 'lobbies_for'::VARCHAR,
                         'person'::VARCHAR, 'lda_lobbyist'::VARCHAR, 'LOB-100'::VARCHAR, 'person:p1'::VARCHAR,
                         'organization'::VARCHAR, 'sam'::VARCHAR, 'UEISUB000001'::VARCHAR, 'org:sub1'::VARCHAR,
                         'HISTORICAL_ROLE'::VARCHAR, DATE '2018-01-01', DATE '2019-12-31',
                         FALSE::BOOLEAN, FALSE::BOOLEAN, 'lda:filings'::VARCHAR, 1::BIGINT, FALSE::BOOLEAN, 'publishable'::VARCHAR)
                    ) AS t({rel_cols})
                ) TO '{pr_lob_p}' (FORMAT PARQUET)
                """
            )
            con.execute(
                f"""
                COPY (
                    SELECT * FROM (VALUES
                        ('k_lob_1', 'lobbies_for', 'lda:filing:2024-Q1-99001', 'publishable'),
                        ('k_lob_conf', 'lobbies_for', 'conflicted:leak:loc', 'publishable'),
                        ('k_lob_hist', 'lobbies_for', 'historical:leak:loc', 'publishable')
                    ) AS t(relationship_key, relationship_type, evidence_locator, audience)
                ) TO '{ep_lob_p}' (FORMAT PARQUET)
                """
            )
            # Add an assumed_open row on the exact same (person:p2, org:mid1, director_of) triple!
            con.execute(
                f"""
                COPY (
                    SELECT * FROM (VALUES
                        ('k_dir_1'::VARCHAR, DATE '2026-12-23', 'director_of'::VARCHAR,
                         'person'::VARCHAR, 'sec'::VARCHAR, 'DIR-2'::VARCHAR, 'person:p2'::VARCHAR,
                         'organization'::VARCHAR, 'lei'::VARCHAR, 'LEIMID'::VARCHAR, 'org:mid1'::VARCHAR,
                         'Board Director'::VARCHAR, DATE '2024-02-01', NULL::DATE,
                         TRUE::BOOLEAN, FALSE::BOOLEAN, 'sec:form4'::VARCHAR, 1::BIGINT, FALSE::BOOLEAN, 'publishable'::VARCHAR),
                        ('k_dir_2_assumed'::VARCHAR, DATE '2026-12-23', 'director_of'::VARCHAR,
                         'person'::VARCHAR, 'sec'::VARCHAR, 'DIR-2'::VARCHAR, 'person:p2'::VARCHAR,
                         'organization'::VARCHAR, 'lei'::VARCHAR, 'LEIMID'::VARCHAR, 'org:mid1'::VARCHAR,
                         'Assumed Duplicate'::VARCHAR, DATE '2020-02-01', NULL::DATE,
                         TRUE::BOOLEAN, TRUE::BOOLEAN, 'sec:form4'::VARCHAR, 1::BIGINT, FALSE::BOOLEAN, 'publishable'::VARCHAR),
                        ('k_dir_assumed'::VARCHAR, DATE '2026-12-23', 'director_of'::VARCHAR,
                         'person'::VARCHAR, 'sec'::VARCHAR, 'DIR-1'::VARCHAR, 'person:p1'::VARCHAR,
                         'organization'::VARCHAR, 'lei'::VARCHAR, 'LEIMID'::VARCHAR, 'org:mid1'::VARCHAR,
                         'Assumed Open Board Seat'::VARCHAR, DATE '2021-02-01', NULL::DATE,
                         TRUE::BOOLEAN, TRUE::BOOLEAN, 'sec:form4'::VARCHAR, 1::BIGINT, FALSE::BOOLEAN, 'publishable'::VARCHAR)
                    ) AS t({rel_cols})
                ) TO '{pr_dir_p}' (FORMAT PARQUET)
                """
            )
            con.execute(
                f"""
                COPY (
                    SELECT * FROM (VALUES
                        ('k_dir_1', 'director_of', 'sec:edgar:0000123456-24-000111', 'publishable'),
                        ('k_dir_2_assumed', 'director_of', 'assumed_open:leak:loc', 'publishable'),
                        ('k_dir_assumed', 'director_of', 'sec:edgar:0000123456-21-000222', 'publishable')
                    ) AS t(relationship_key, relationship_type, evidence_locator, audience)
                ) TO '{ep_dir_p}' (FORMAT PARQUET)
                """
            )

        for tbl_name, part_id, fpath, nrows in (
            ("projected_relationships", "relationship_type=lobbies_for", pr_lob_p, 3),
            ("relationship_episodes", "relationship_type=lobbies_for", ep_lob_p, 3),
            ("projected_relationships", "relationship_type=director_of", pr_dir_p, 3),
            ("relationship_episodes", "relationship_type=director_of", ep_dir_p, 3),
        ):
            raw = fpath.read_bytes()
            for part in doc["tables"][tbl_name]["parts"]:
                if part["partId"] == part_id:
                    part["sha256"] = sha256(raw).hexdigest()
                    part["bytes"] = len(raw)
                    part["rows"] = nrows
            doc["tables"][tbl_name]["bytes"] = sum(p["bytes"] for p in doc["tables"][tbl_name]["parts"])
            doc["tables"][tbl_name]["rows"] = sum(p["rows"] for p in doc["tables"][tbl_name]["parts"])
        pub_path.write_bytes(json.dumps(doc, indent=2).encode("utf-8"))

        # Strict mode: zero conflicted, historical, or assumed_open locators leak!
        strict = power.query_entity_six_degrees(
            src_entity_id="person:p1",
            dst_entity_id="person:p2",
            pointer_url=ptr,
            cache_dir=cache_dir,
        )
        assert strict["found"] is True
        assert "conflicted:leak:loc" not in strict["locators"]
        assert "historical:leak:loc" not in strict["locators"]
        assert "assumed_open:leak:loc" not in strict["locators"]
        assert strict["paths"][0]["edges"][0]["relationship_keys"] == ["k_lob_1"]

        # Opt-in assumed_open mode: strict hop p2->mid1 STILL does not absorb assumed_open:leak:loc!
        opened = power.query_entity_six_degrees(
            src_entity_id="person:p1",
            dst_entity_id="person:p2",
            include_assumed_open=True,
            pointer_url=ptr,
            cache_dir=cache_dir,
        )
        assert opened["found"] is True
        assert "assumed_open:leak:loc" not in opened["locators"]
        assert opened["paths"][0]["edges"][1]["relationship_keys"] == ["k_dir_1"]

        # P2-1 regression: org:old_sub lives ONLY in entity_redirects (not entity_resolution) -> resolves cleanly!
        via_redir = power.query_entity_six_degrees(
            src_entity_id="org:old_sub",
            dst_entity_id="org:mid1",
            pointer_url=ptr,
            cache_dir=cache_dir,
        )
        assert via_redir["found"] is True
        assert via_redir["requested_src_entity_id"] == "org:old_sub"
        assert via_redir["filters"]["src_entity_id"] == "org:sub1"
        assert via_redir["paths"][0]["hops"] == 1


def test_power_diff_index_enforces_max_history_cap_and_gov_unit_relationships(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """P2-2 & P2-3 regressions: bound powerDiff.index iteration and handle gov_unit:* in query_entity_relationships."""
    monkeypatch.setenv("SPICYENTITIES_ALLOW_LOOPBACK_HTTP", "1")
    remote.clear_spicyentities_remote_cache()

    srv_root = tmp_path / "srv"
    cache_dir = tmp_path / "cache"
    with _serve_root(srv_root) as (origin, _):
        ptr, _ = _write_rich_v2_publication(srv_root, base_url=origin)

        # P2-3: query_entity_relationships resolves gov_unit:us_epa from government_units as entity_kind='government_unit'
        gov_rels = remote.query_entity_relationships(
            entity_id="gov_unit:us_epa",
            pointer_url=ptr,
            cache_dir=cache_dir,
        )
        assert gov_rels["status"] == "ok"
        assert gov_rels["found"] is True
        assert gov_rels["entity"]["entity_kind"] == "government_unit"
        assert gov_rels["entity"]["canonical_name"] == "Environmental Protection Agency"
        assert gov_rels["entity"]["unit_kind"] == "federal_agency"
        assert gov_rels["count"] == 1
        assert gov_rels["relationships"][0]["object"]["canonical_name"] == "Environmental Protection Agency"

        # P2-2: oversized powerDiff.index diffs list (> MAX_POWER_DIFF_HISTORY) fails closed!
        se_root = srv_root / "spicyentities"
        pub_path = se_root / "publication.v2.json"
        doc = json.loads(pub_path.read_text(encoding="utf-8"))
        index_p = se_root / "power_diff" / "index.json"
        idx_doc = json.loads(index_p.read_text(encoding="utf-8"))
        template = idx_doc["diffs"][0]
        idx_doc["diffs"] = [dict(template) for _ in range(remote.MAX_POWER_DIFF_HISTORY + 1)]
        idx_bytes = json.dumps(idx_doc, sort_keys=True).encode("utf-8")
        index_p.write_bytes(idx_bytes)
        doc["powerDiff"]["index"]["sha256"] = sha256(idx_bytes).hexdigest()
        doc["powerDiff"]["index"]["bytes"] = len(idx_bytes)
        pub_path.write_bytes(json.dumps(doc, indent=2).encode("utf-8"))

        remote.clear_spicyentities_remote_cache()
        with pytest.raises(remote.SpicyEntitiesIntegrityError, match="exceeding cap"):
            power.query_entity_power_diff(
                prev_release_id="seed-v01",
                curr_release_id="seed-v02",
                pointer_url=ptr,
            )


# ---------------------------------------------------------------------------
# Wave A Consumer MCP wiring: v2 default, 57 predicates, judgements,
# remote resolve_entity, sharded entity_search, and entity_shared_neighbors
# ---------------------------------------------------------------------------


def _attach_wavea_artifacts(
    srv_root: Path,
    *,
    base_url: str,
    include_search_entities: bool = True,
    include_judgements: bool = True,
    include_future_predicate: str | None = None,
    include_sibling_sub2: bool = False,
) -> str:
    """Extend a rich v2 fixture in place with entity_judgements, sharded searchEntities, and optional sibling/future edges."""
    se_root = srv_root / "spicyentities"
    pub_path = se_root / "publication.v2.json"
    doc = json.loads(pub_path.read_text(encoding="utf-8"))
    prefix = doc["prefix"]
    rel_dir = se_root / prefix
    pub_base = f"{base_url.rstrip('/')}/spicyentities"

    def _part_entry(part_id: str, rel_subpath: str, pv: dict[str, str], rows: int) -> dict[str, Any]:
        fpath = rel_dir / rel_subpath
        raw = fpath.read_bytes()
        rel_path = f"{prefix}/{rel_subpath}"
        return {
            "partId": part_id,
            "partitionValues": pv,
            "path": rel_path,
            "url": f"{pub_base}/{rel_path}",
            "sha256": sha256(raw).hexdigest(),
            "bytes": len(raw),
            "rows": rows,
            "rowGroups": 1,
        }

    with duckdb.connect() as con:
        if include_judgements:
            # Add an extra identifier on org:sub1 so the judgement links sam <-> lei cleanly!
            id_o_p = rel_dir / "entity_identifiers" / "entity_kind=organization" / "part-00.parquet"
            con.execute(
                f"""
                COPY (
                    SELECT * FROM (VALUES
                        ('organization'::VARCHAR, 'sam'::VARCHAR, 'UEISUB000001'::VARCHAR, NULL::VARCHAR, 'org:sub1'::VARCHAR, TRUE::BOOLEAN, DATE '2020-01-01', NULL::DATE, 'publishable'::VARCHAR),
                        ('organization'::VARCHAR, 'lei'::VARCHAR, '549300SUB1LEI0000001'::VARCHAR, NULL::VARCHAR, 'org:sub1'::VARCHAR, FALSE::BOOLEAN, DATE '2020-01-01', NULL::DATE, 'publishable'::VARCHAR),
                        ('organization'::VARCHAR, 'state_charter'::VARCHAR, 'US-CT|0001234'::VARCHAR, NULL::VARCHAR, 'ref_org:ct0001234'::VARCHAR, TRUE::BOOLEAN, DATE '2019-03-04', NULL::DATE, 'publishable'::VARCHAR)
                    ) AS t(entity_kind, source_system, source_identifier, person_id, org_id, is_primary, valid_from, valid_through, audience)
                ) TO '{id_o_p}' (FORMAT PARQUET)
                """
            )
            raw_id_o = id_o_p.read_bytes()
            for part in doc["tables"]["entity_identifiers"]["parts"]:
                if part["partId"] == "entity_kind=organization":
                    part["sha256"] = sha256(raw_id_o).hexdigest()
                    part["bytes"] = len(raw_id_o)
                    part["rows"] = 3
            doc["tables"]["entity_identifiers"]["bytes"] = sum(
                p["bytes"] for p in doc["tables"]["entity_identifiers"]["parts"]
            )
            doc["tables"]["entity_identifiers"]["rows"] = sum(
                p["rows"] for p in doc["tables"]["entity_identifiers"]["parts"]
            )

            ej_o_p = rel_dir / "entity_judgements" / "entity_kind=organization" / "part-00.parquet"
            ej_o_p.parent.mkdir(parents=True, exist_ok=True)
            con.execute(
                f"""
                COPY (
                    SELECT * FROM (VALUES
                        ('j_e3_sec'::VARCHAR, 'organization'::VARCHAR, 'sam'::VARCHAR, 'UEISUB000001'::VARCHAR, 'lei'::VARCHAR, '549300SUB1LEI0000001'::VARCHAR, 'positive'::VARCHAR, 'E3'::VARCHAR, 'crosswalk:gleif-sam@v2'::VARCHAR, 'pipeline'::VARCHAR, DATE '2026-11-01', NULL::DATE, 'Matched GLEIF LEI to SAM UEI via verified filing'::VARCHAR, 'publishable'::VARCHAR),
                        ('j_e1_direct'::VARCHAR, 'organization'::VARCHAR, 'sam'::VARCHAR, 'UEISUB000001'::VARCHAR, 'lei'::VARCHAR, '549300SUB1LEI0000001'::VARCHAR, 'positive'::VARCHAR, 'E1'::VARCHAR, 'anchor:direct@v1'::VARCHAR, 'publisher'::VARCHAR, DATE '2026-12-01', NULL::DATE, 'Authoritative publisher mapping'::VARCHAR, 'publishable'::VARCHAR)
                    ) AS t(judgement_id, entity_kind, left_source_system, left_source_identifier, right_source_system, right_source_identifier, judgement, evidence_grade, method_version, actor, created_at, retracted_at, rationale, audience)
                ) TO '{ej_o_p}' (FORMAT PARQUET)
                """
            )
            ej_part = _part_entry(
                "entity_kind=organization",
                "entity_judgements/entity_kind=organization/part-00.parquet",
                {"entity_kind": "organization"},
                2,
            )
            doc["tables"]["entity_judgements"] = {
                "audience": "publishable",
                "rows": 2,
                "bytes": ej_part["bytes"],
                "partitionKeys": ["entity_kind"],
                "parts": [ej_part],
            }

        if include_search_entities:
            se_orgs_p = rel_dir / "search_entities" / "source_id=organizations" / "part-00.parquet"
            se_ppl_p = rel_dir / "search_entities" / "source_id=people" / "part-00.parquet"
            se_ids_p = rel_dir / "search_entities" / "source_id=entity_identifiers" / "part-00.parquet"
            se_lbl_p = rel_dir / "search_entities" / "source_id=entity_labels" / "part-00.parquet"
            se_red_p = rel_dir / "search_entities" / "source_id=entity_redirects" / "part-00.parquet"
            for sp in (se_orgs_p, se_ppl_p, se_ids_p, se_lbl_p, se_red_p):
                sp.parent.mkdir(parents=True, exist_ok=True)

            se_cols = (
                "source_id, member_key, title, summary, body, entity_kinds, org_kinds, states, "
                "identifier_schemes, identifiers, entity_id, org_id, person_id, canonical_name, "
                "org_kind, state, primary_role, status, entity_kind, label_kind, label, tenure, "
                "source_system, source_identifier, superseded_id, current_id, reason"
            )
            con.execute(
                f"""
                COPY (
                    SELECT * FROM (VALUES
                        ('organizations', 'org:sub1', 'Acme Operating Sub LLC', 'Delaware corporation', 'Acme Operating Sub LLC Delaware', ['organization'], ['corporation'], ['DE'], ['sam', 'lei'], ['org:sub1', 'UEISUB000001', '549300SUB1LEI0000001'], 'org:sub1', 'org:sub1', NULL::VARCHAR, 'Acme Operating Sub LLC', 'corporation', 'DE', NULL::VARCHAR, 'active', 'organization', NULL::VARCHAR, NULL::VARCHAR, NULL::BIGINT, NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR),
                        ('organizations', 'org:top1', 'Apex Sovereign Capital', 'New York fund', 'Apex Sovereign Capital NY', ['organization'], ['corporation'], ['NY'], ['lei'], ['org:top1'], 'org:top1', 'org:top1', NULL::VARCHAR, 'Apex Sovereign Capital', 'corporation', 'NY', NULL::VARCHAR, 'active', 'organization', NULL::VARCHAR, NULL::VARCHAR, NULL::BIGINT, NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR),
                        ('organizations', 'ref_org:ct0001234', 'Nutmeg Charter LLC', 'Connecticut charter', 'Nutmeg Charter LLC CT', ['organization'], ['state_registered_entity'], ['CT'], ['state_charter'], ['ref_org:ct0001234', 'US-CT|0001234'], 'ref_org:ct0001234', 'ref_org:ct0001234', NULL::VARCHAR, 'Nutmeg Charter LLC', 'state_registered_entity', 'CT', NULL::VARCHAR, 'active', 'organization', NULL::VARCHAR, NULL::VARCHAR, NULL::BIGINT, NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR)
                    ) AS t({se_cols})
                ) TO '{se_orgs_p}' (FORMAT PARQUET)
                """
            )
            con.execute(
                f"""
                COPY (
                    SELECT * FROM (VALUES
                        ('people', 'person:p1', 'Alice Lobbyist', 'Registered lobbyist', 'Alice Lobbyist DC', ['person'], []::VARCHAR[], []::VARCHAR[], ['lda_lobbyist'], ['person:p1', 'LOB-100'], 'person:p1', NULL::VARCHAR, 'person:p1', 'Alice Lobbyist', NULL::VARCHAR, NULL::VARCHAR, 'lobbyist', 'active', 'person', NULL::VARCHAR, NULL::VARCHAR, NULL::BIGINT, NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR)
                    ) AS t({se_cols})
                ) TO '{se_ppl_p}' (FORMAT PARQUET)
                """
            )
            con.execute(
                f"""
                COPY (
                    SELECT * FROM (VALUES
                        ('entity_identifiers', 'org@state_charter@US-CT|0001234', 'state_charter:US-CT|0001234', 'state_charter identifier US-CT|0001234', 'state_charter US-CT|0001234', ['identifier'], []::VARCHAR[], []::VARCHAR[], ['state_charter'], ['ref_org:ct0001234', 'US-CT|0001234'], 'ref_org:ct0001234', 'ref_org:ct0001234', NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, 'organization', NULL::VARCHAR, NULL::VARCHAR, NULL::BIGINT, 'state_charter', 'US-CT|0001234', NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR),
                        ('entity_identifiers', 'org@sam@UEISUB000001', 'sam:UEISUB000001', 'sam identifier UEISUB000001', 'sam UEISUB000001', ['identifier'], []::VARCHAR[], []::VARCHAR[], ['sam'], ['org:sub1', 'UEISUB000001'], 'org:sub1', 'org:sub1', NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, 'organization', NULL::VARCHAR, NULL::VARCHAR, NULL::BIGINT, 'sam', 'UEISUB000001', NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR)
                    ) AS t({se_cols})
                ) TO '{se_ids_p}' (FORMAT PARQUET)
                """
            )
            con.execute(
                f"""
                COPY (
                    SELECT * FROM (VALUES
                        ('entity_labels', 'org:sub1@dba@Acme Sub@1', 'Acme Sub (dba label)', 'dba label for org:sub1', 'Acme Sub dba', ['label'], ['dba'], []::VARCHAR[], []::VARCHAR[], ['org:sub1'], 'org:sub1', NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, 'organization', 'dba', 'Acme Sub', 1::BIGINT, NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR),
                        ('entity_labels', 'org:sub1@matching_alias@SECRET_MATCH_TOKEN@1', 'SECRET_MATCH_TOKEN (matching_alias label)', 'internal match token', 'SECRET_MATCH_TOKEN', ['label'], ['matching_alias'], []::VARCHAR[], []::VARCHAR[], ['org:sub1'], 'org:sub1', NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, 'organization', 'matching_alias', 'SECRET_MATCH_TOKEN', 1::BIGINT, NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR)
                    ) AS t({se_cols})
                ) TO '{se_lbl_p}' (FORMAT PARQUET)
                """
            )
            con.execute(
                f"""
                COPY (
                    SELECT * FROM (VALUES
                        ('entity_redirects', 'org:old_sub', 'org:old_sub -> org:sub1', 'Superseded organization -> org:sub1', 'org:old_sub superseded by org:sub1', ['redirect'], []::VARCHAR[], []::VARCHAR[], []::VARCHAR[], ['org:old_sub', 'org:sub1'], 'org:old_sub', NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, 'organization', NULL::VARCHAR, NULL::VARCHAR, NULL::BIGINT, NULL::VARCHAR, NULL::VARCHAR, 'org:old_sub', 'org:sub1', 'merged')
                    ) AS t({se_cols})
                ) TO '{se_red_p}' (FORMAT PARQUET)
                """
            )
            se_parts = [
                _part_entry("source_id=organizations", "search_entities/source_id=organizations/part-00.parquet", {"source_id": "organizations"}, 3),
                _part_entry("source_id=people", "search_entities/source_id=people/part-00.parquet", {"source_id": "people"}, 1),
                _part_entry("source_id=entity_identifiers", "search_entities/source_id=entity_identifiers/part-00.parquet", {"source_id": "entity_identifiers"}, 2),
                _part_entry("source_id=entity_labels", "search_entities/source_id=entity_labels/part-00.parquet", {"source_id": "entity_labels"}, 2),
                _part_entry("source_id=entity_redirects", "search_entities/source_id=entity_redirects/part-00.parquet", {"source_id": "entity_redirects"}, 1),
            ]
            doc["searchEntities"] = {
                "collection": "spicy_entities",
                "audience": "publishable",
                "rows": sum(p["rows"] for p in se_parts),
                "bytes": sum(p["bytes"] for p in se_parts),
                "partitionKeys": ["source_id"],
                "parts": se_parts,
            }

        if include_future_predicate:
            pr_fut_p = rel_dir / "projected_relationships" / f"relationship_type={include_future_predicate}" / "part-00.parquet"
            pr_fut_p.parent.mkdir(parents=True, exist_ok=True)
            rel_cols = (
                "relationship_key, as_of, relationship_type, "
                "subject_kind, subject_system, subject_identifier, subject_entity_id, "
                "object_kind, object_system, object_identifier, object_entity_id, "
                "role_detail, valid_from, valid_through, "
                "is_current, assumed_open, asserted_by, episode_count, conflict, audience"
            )
            con.execute(
                f"""
                COPY (
                    SELECT * FROM (VALUES (
                        'k_future_1'::VARCHAR, DATE '2026-12-23', '{include_future_predicate}'::VARCHAR,
                        'organization'::VARCHAR, 'sam'::VARCHAR, 'UEISUB000001'::VARCHAR, 'org:sub1'::VARCHAR,
                        'organization'::VARCHAR, 'dotgov_domain'::VARCHAR, 'acme.gov'::VARCHAR, 'org:mid1'::VARCHAR,
                        'Primary Domain Holder'::VARCHAR, DATE '2026-01-01', NULL::DATE,
                        TRUE::BOOLEAN, FALSE::BOOLEAN, 'cisa:dotgov'::VARCHAR, 1::BIGINT, FALSE::BOOLEAN, 'publishable'::VARCHAR
                    )) AS t({rel_cols})
                ) TO '{pr_fut_p}' (FORMAT PARQUET)
                """
            )
            fpart = _part_entry(
                f"relationship_type={include_future_predicate}",
                f"projected_relationships/relationship_type={include_future_predicate}/part-00.parquet",
                {"relationship_type": include_future_predicate},
                1,
            )
            doc["tables"]["projected_relationships"]["parts"].append(fpart)
            doc["tables"]["projected_relationships"]["bytes"] = sum(
                p["bytes"] for p in doc["tables"]["projected_relationships"]["parts"]
            )
            doc["tables"]["projected_relationships"]["rows"] = sum(
                p["rows"] for p in doc["tables"]["projected_relationships"]["parts"]
            )

        if include_sibling_sub2:
            # Add sibling org:sub2 sharing org:mid1 (CSR edge) AND sharing derived ultimate controller org:top1!
            orgs_p = rel_dir / "organizations.parquet"
            res_p = rel_dir / "entity_resolution.parquet"
            nodes_p = rel_dir / "graph_nodes.parquet"
            topo_p = rel_dir / "graph_topology.parquet"
            duc_p = rel_dir / "derived_ultimate_controllers.parquet"

            con.execute(
                f"""
                COPY (
                    SELECT * FROM read_parquet('{orgs_p}')
                    UNION ALL
                    SELECT 'org:sub2'::VARCHAR, 'Acme Sister Sub LLC'::VARCHAR, 'corporation'::VARCHAR,
                           'org:mid1'::VARCHAR, 'DE'::VARCHAR, 'US'::VARCHAR, 'active'::VARCHAR, 'publishable'::VARCHAR
                ) TO '{orgs_p}.new' (FORMAT PARQUET)
                """
            )
            os.replace(f"{orgs_p}.new", orgs_p)
            con.execute(
                f"""
                COPY (
                    SELECT * FROM read_parquet('{res_p}')
                    UNION ALL
                    SELECT 'org:sub2'::VARCHAR, 'organization'::VARCHAR, 'active'::VARCHAR, 'current'::VARCHAR,
                           'org:sub2'::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, 'publishable'::VARCHAR, DATE '2026-12-23'
                ) TO '{res_p}.new' (FORMAT PARQUET)
                """
            )
            os.replace(f"{res_p}.new", res_p)
            max_nidx = _scalar(con, f"SELECT MAX(node_idx) FROM read_parquet('{nodes_p}')")
            sub2_idx = int(max_nidx) + 1
            mid1_idx = int(
                _scalar(con, f"SELECT node_idx FROM read_parquet('{nodes_p}') WHERE entity_id = 'org:mid1'")
            )
            con.execute(
                f"""
                COPY (
                    SELECT * FROM read_parquet('{nodes_p}')
                    UNION ALL
                    SELECT {sub2_idx}::INT, 'organization:org:sub2'::VARCHAR, 'org:sub2'::VARCHAR,
                           1::TINYINT, 7::INT, 1::INT, 0::INT, 1::INT, 1::INT, 'Acme Sister Sub LLC'::VARCHAR
                ) TO '{nodes_p}.new' (FORMAT PARQUET)
                """
            )
            os.replace(f"{nodes_p}.new", nodes_p)

            vocab_json = str(_scalar(
                con,
                f"SELECT decode(value) FROM parquet_kv_metadata('{topo_p}') "
                "WHERE decode(key) = 'spicyentities.rel_type_vocab' LIMIT 1"
            ))
            vocab = json.loads(vocab_json)
            gleif_rtid = vocab.index("gleif_direct_parent")
            max_eidx = int(_scalar(con, f"SELECT MAX(edge_idx) FROM read_parquet('{topo_p}')"))
            con.execute(
                f"""
                COPY (
                    SELECT * FROM read_parquet('{topo_p}')
                    UNION ALL
                    SELECT {max_eidx + 1}::INT, {sub2_idx}::INT, {mid1_idx}::INT, {gleif_rtid}::SMALLINT,
                           {FLAG_STRICT}::UTINYINT, DATE '2023-06-01', NULL::DATE, 1::INT
                ) TO '{topo_p}.new' (FORMAT PARQUET, KV_METADATA {{'spicyentities.rel_type_vocab': '{vocab_json}'}})
                """
            )
            os.replace(f"{topo_p}.new", topo_p)

            # Also add ownership shard update so family_shards['ownership_control'] stays consistent if queried
            own_shard_p = rel_dir / "graph" / "graph_topology_ownership_control.parquet"
            if own_shard_p.is_file():
                con.execute(
                    f"""
                    COPY (
                        SELECT * FROM read_parquet('{own_shard_p}')
                        UNION ALL
                        SELECT {max_eidx + 1}::INT, {sub2_idx}::INT, {mid1_idx}::INT, {gleif_rtid}::SMALLINT,
                               {FLAG_STRICT}::UTINYINT, DATE '2023-06-01', NULL::DATE, 1::INT
                    ) TO '{own_shard_p}.new' (FORMAT PARQUET, KV_METADATA {{'spicyentities.rel_type_vocab': '{vocab_json}'}})
                    """
                )
                os.replace(f"{own_shard_p}.new", own_shard_p)
                raw_os = own_shard_p.read_bytes()
                doc["graphArtifacts"]["familyShards"]["ownership_control"]["sha256"] = sha256(raw_os).hexdigest()
                doc["graphArtifacts"]["familyShards"]["ownership_control"]["bytes"] = len(raw_os)
                doc["graphArtifacts"]["familyShards"]["ownership_control"]["rows"] += 1

            con.execute(
                f"""
                COPY (
                    SELECT * FROM read_parquet('{duc_p}')
                    UNION ALL
                    SELECT
                        'org:sub2'::VARCHAR AS subject_entity_id,
                        'org:top1'::VARCHAR AS ultimate_controller_entity_id,
                        'derived'::VARCHAR AS assertion_basis,
                        'alpha-icon@v1'::VARCHAR AS method_version,
                        0.50::DOUBLE AS alpha_threshold,
                        0.76::DOUBLE AS integrated_ownership_share,
                        'sole_majority'::VARCHAR AS control_status,
                        2::INT AS hop_count,
                        FALSE::BOOLEAN AS crossed_cycle_scc,
                        FALSE::BOOLEAN AS weights_normalized,
                        ['org:mid1']::VARCHAR[] AS conduit_entity_ids,
                        ['k_own_2']::VARCHAR[] AS supporting_relationship_keys,
                        DATE '2026-12-23' AS as_of,
                        'publishable'::VARCHAR AS audience
                ) TO '{duc_p}.new' (FORMAT PARQUET)
                """
            )
            os.replace(f"{duc_p}.new", duc_p)

            # Refresh manifest digests/sizes/row counts for updated single-part files
            for tbl, fpath in (("organizations", orgs_p), ("entity_resolution", res_p)):
                raw = fpath.read_bytes()
                cnt = int(_scalar(con, f"SELECT COUNT(*) FROM read_parquet('{fpath}')"))
                doc["tables"][tbl]["sha256"] = sha256(raw).hexdigest()
                doc["tables"][tbl]["bytes"] = len(raw)
                doc["tables"][tbl]["rows"] = cnt
                doc["tables"][tbl]["parts"][0]["sha256"] = sha256(raw).hexdigest()
                doc["tables"][tbl]["parts"][0]["bytes"] = len(raw)
                doc["tables"][tbl]["parts"][0]["rows"] = cnt

            for gkey, fpath in (("nodes", nodes_p), ("topology", topo_p)):
                raw = fpath.read_bytes()
                cnt = int(_scalar(con, f"SELECT COUNT(*) FROM read_parquet('{fpath}')"))
                doc["graphArtifacts"][gkey]["sha256"] = sha256(raw).hexdigest()
                doc["graphArtifacts"][gkey]["bytes"] = len(raw)
                doc["graphArtifacts"][gkey]["rows"] = cnt

            raw_duc = duc_p.read_bytes()
            doc["derivedTables"]["ultimate_controllers"]["sha256"] = sha256(raw_duc).hexdigest()
            doc["derivedTables"]["ultimate_controllers"]["bytes"] = len(raw_duc)
            doc["derivedTables"]["ultimate_controllers"]["rows"] = int(
                _scalar(con, f"SELECT COUNT(*) FROM read_parquet('{duc_p}')")
            )

    pub_path.write_bytes(json.dumps(doc, indent=2).encode("utf-8"))
    return f"{pub_base}/publication.v2.json"


def test_default_publication_v2_url_and_57_predicates_with_forward_compat(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """Tasks 1 & 2: default v2 URL, explicit v1 fallback, all 57 predicates, forward-compat & statutory blocks."""
    monkeypatch.delenv("SPICYENTITIES_PUBLICATION_URL", raising=False)
    assert remote.DEFAULT_SPICYENTITIES_PUBLICATION_URL == "https://data.spicygov.ai/spicyentities/publication.v2.json"
    assert remote.resolve_spicyentities_publication_url() == "https://data.spicygov.ai/spicyentities/publication.v2.json"
    # Explicit v1 URL remains accepted for backward compatibility
    assert (
        remote.resolve_spicyentities_publication_url("https://data.spicygov.ai/spicyentities/publication.v1.json")
        == "https://data.spicygov.ai/spicyentities/publication.v1.json"
    )

    # All 99 canonical relationship types (57 seed-v71 + 3 Wave 3B/4A + 27 Wave C + 12 seed-v73)
    # are present and 100% mapped to the 6 canonical graph families.
    assert len(remote.STANDING_RELATIONSHIP_TYPES) == 99
    expected_wave234 = {
        "pudl_ex21_subsidiary_of",
        "lobbied_for",
        "lobbies_for",
        "lobbyist_at",
        "cms_indirect_owner_of",
        "gleif_ultimate_parent",
        "cms_managing_control_of",
        "gleif_direct_parent",
        "excluded_by_agency",
        "cms_direct_owner_of",
        "state_corporate_manager_of",
        "cms_chow_successor_of",
        "ofac_related_to",
        "fara_agent_at",
        "sec_ncen_adviser_of",
        "sec_13f_manager_of",
        "epa_tri_parent_of",
        "sec_adv_direct_owner_of",
        "ror_parent_of",
        "sec_adv_indirect_owner_of",
        "cms_ma_parent_of",
        "affiliated_exempt_org",
        "appointed_to",
        "state_legislator_in",
        "state_chamber_of",
    }
    assert expected_wave234 <= set(remote.STANDING_RELATIONSHIP_TYPES)
    all_family_preds = set().union(*power.RELATIONSHIP_FAMILY_PREDICATES.values())
    assert set(remote.STANDING_RELATIONSHIP_TYPES) <= all_family_preds

    # Statutorily forbidden predicates are rejected fail-closed even with allow_unknown=True
    for bad_pred in ("campaign_contribution_to", "financial_disclosure_of", "small_donor_to"):
        with pytest.raises(ValueError, match="Forbidden relationship_type"):
            remote.normalize_relationship_type(bad_pred, allow_unknown=True)

    # Forward-compatible Wave B/C predicate advertised in publication.v2.json passes transparently via MCP!
    monkeypatch.setenv("SPICYENTITIES_ALLOW_LOOPBACK_HTTP", "1")
    remote.clear_spicyentities_remote_cache()
    srv_root = tmp_path / "srv"
    cache_dir = tmp_path / "cache"
    with _serve_root(srv_root) as (origin, seen):
        _write_rich_v2_publication(srv_root, base_url=origin)
        ptr = _attach_wavea_artifacts(srv_root, base_url=origin, include_future_predicate="holds_domain")
        monkeypatch.setenv("SPICYENTITIES_PUBLICATION_URL", ptr)
        monkeypatch.setenv("SPICYENTITIES_CACHE_DIR", str(cache_dir))

        mcp = server.build_server()
        # Wave 3 predicate (was broken under old 16-predicate list!) now works cleanly via MCP
        gleif_res = _call_mcp_dict(mcp, "entity_relationships", {"relationship_type": "gleif_direct_parent"})
        assert gleif_res["status"] == "ok" and gleif_res["count"] >= 2

        # Forward-compatible Wave B predicate 'holds_domain' advertised in v2 parts passes cleanly!
        fut_res = _call_mcp_dict(mcp, "entity_relationships", {"relationship_type": "holds_domain"})
        assert fut_res["status"] == "ok" and fut_res["count"] == 1
        assert fut_res["relationships"][0]["relationship_type"] == "holds_domain"

        # Every HTTP fetch sent explicit User-Agent header
        assert seen and all(ua == remote.USER_AGENT for _, ua in seen)


def test_dossier_surfaces_entity_judgements_and_rejects_nonpositive_or_review_queue(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """Task 4A: entity_dossier surfaces positive E1-E5 entity_judgements and refuses non-positive / review_queue."""
    monkeypatch.setenv("SPICYENTITIES_ALLOW_LOOPBACK_HTTP", "1")
    remote.clear_spicyentities_remote_cache()

    srv_root = tmp_path / "srv"
    cache_dir = tmp_path / "cache"
    with _serve_root(srv_root) as (origin, _):
        _write_rich_v2_publication(srv_root, base_url=origin)
        ptr = _attach_wavea_artifacts(srv_root, base_url=origin, include_judgements=True, include_search_entities=False)

        dossier = power.query_entity_dossier(entity_id="org:sub1", pointer_url=ptr, cache_dir=cache_dir)
        assert dossier["found"] is True
        judgements = dossier["judgements"]
        assert len(judgements) == 2
        # Ordered by REF-035 evidence grade E1 before E3!
        assert judgements[0]["judgement_id"] == "j_e1_direct"
        assert judgements[0]["evidence_grade"] == "E1"
        assert judgements[0]["evidence_standing"] == "both_endpoints"
        assert judgements[0]["evidence_recoverability"] == "publisher_authoritative"
        assert judgements[0]["method_version"] == "anchor:direct@v1"
        assert judgements[0]["rationale"] == "Authoritative publisher mapping"
        assert judgements[1]["judgement_id"] == "j_e3_sec"
        assert judgements[1]["evidence_grade"] == "E3"
        assert "entity_judgements" in dossier["provenance"]["tables"]

        # Fail-closed: non-positive judgement inside entity_judgements.parquet is refused!
        se_root = srv_root / "spicyentities"
        pub_path = se_root / "publication.v2.json"
        doc = json.loads(pub_path.read_text(encoding="utf-8"))
        ej_o_p = se_root / doc["prefix"] / "entity_judgements" / "entity_kind=organization" / "part-00.parquet"
        with duckdb.connect() as con:
            con.execute(
                f"""
                COPY (
                    SELECT 'j_neg'::VARCHAR AS judgement_id, 'organization'::VARCHAR AS entity_kind,
                           'sam'::VARCHAR AS left_source_system, 'UEISUB000001'::VARCHAR AS left_source_identifier,
                           'lei'::VARCHAR AS right_source_system, '549300SUB1LEI0000001'::VARCHAR AS right_source_identifier,
                           'negative'::VARCHAR AS judgement, 'E4'::VARCHAR AS evidence_grade,
                           'manual@v1'::VARCHAR AS method_version, 'operator'::VARCHAR AS actor,
                           DATE '2026-12-01' AS created_at, NULL::DATE AS retracted_at,
                           'Conflicting entity'::VARCHAR AS rationale, 'publishable'::VARCHAR AS audience
                ) TO '{ej_o_p}' (FORMAT PARQUET)
                """
            )
        raw_ej = ej_o_p.read_bytes()
        doc["tables"]["entity_judgements"]["parts"][0]["sha256"] = sha256(raw_ej).hexdigest()
        doc["tables"]["entity_judgements"]["parts"][0]["bytes"] = len(raw_ej)
        doc["tables"]["entity_judgements"]["parts"][0]["rows"] = 1
        doc["tables"]["entity_judgements"]["bytes"] = len(raw_ej)
        doc["tables"]["entity_judgements"]["rows"] = 1
        pub_path.write_bytes(json.dumps(doc, indent=2).encode("utf-8"))

        remote.clear_spicyentities_remote_cache()
        with pytest.raises(remote.SpicyEntitiesAudienceError, match="non-positive"):
            power.query_entity_dossier(entity_id="org:sub1", pointer_url=ptr, cache_dir=tmp_path / "cache-neg")

        # Fail-closed: review_queue declared in manifest is refused!
        doc["tables"]["review_queue"] = dict(doc["tables"]["entity_judgements"])
        pub_path.write_bytes(json.dumps(doc, indent=2).encode("utf-8"))
        remote.clear_spicyentities_remote_cache()
        with pytest.raises(remote.SpicyEntitiesAudienceError, match="review_queue"):
            remote.load_spicyentities_publication(pointer_url=ptr)


def test_remote_resolve_entity_and_sharded_entity_search_via_mcp(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """Tasks 3 & 4B: stateless hosted resolve_entity fallback + sharded searchEntities + core fallback."""
    from spicy_regs.spicyentities_client import SpicyEntitiesCatalog, SpicyEntitiesCatalogError

    monkeypatch.setenv("SPICYENTITIES_ALLOW_LOOPBACK_HTTP", "1")
    monkeypatch.delenv("SPICYENTITIES_LOCK_SHA256", raising=False)
    monkeypatch.delenv("SPICYENTITIES_MCP_AUDIENCE", raising=False)
    remote.clear_spicyentities_remote_cache()

    # Force stateless hosted MCP mode (no local DDK catalog mounted)
    monkeypatch.setattr(
        SpicyEntitiesCatalog,
        "open",
        classmethod(lambda cls, **kw: (_ for _ in ()).throw(SpicyEntitiesCatalogError("no local catalog mounted"))),
    )

    srv_root = tmp_path / "srv"
    cache_dir = tmp_path / "cache"
    with _serve_root(srv_root) as (origin, seen):
        _write_rich_v2_publication(srv_root, base_url=origin)
        ptr = _attach_wavea_artifacts(srv_root, base_url=origin, include_search_entities=True, include_judgements=True)
        monkeypatch.setenv("SPICYENTITIES_PUBLICATION_URL", ptr)
        monkeypatch.setenv("SPICYENTITIES_CACHE_DIR", str(cache_dir))

        mcp = server.build_server()

        # 1. resolve_entity by native scheme alias (uei -> sam) works without local catalog!
        res_uei = _call_mcp_dict(mcp, "resolve_entity", {"system": "uei", "identifier": "UEISUB000001"})
        assert res_uei["status"] == "ok"
        assert res_uei["source"] == "remote_publication"
        assert res_uei["resolved"] is True
        assert res_uei["matches"][0]["entity"]["entity_id"] == "org:sub1"
        assert res_uei["matches"][0]["entity"]["canonical_name"] == "Acme Operating Sub LLC"

        # 2. resolve_entity by Wave 4A state_charter scheme works without local catalog!
        res_sc = _call_mcp_dict(mcp, "resolve_entity", {"system": "charter", "identifier": "US-CT|0001234"})
        assert res_sc["status"] == "ok" and res_sc["resolved"] is True
        assert res_sc["matches"][0]["entity"]["entity_id"] == "ref_org:ct0001234"

        # 3. resolve_entity by system='name' queries sharded searchEntities!
        res_name = _call_mcp_dict(mcp, "resolve_entity", {"system": "name", "identifier": "Acme Operating"})
        assert res_name["status"] == "ok" and res_name["resolved"] is True
        assert res_name["search_backend"] == "search_entities_shards"
        assert res_name["results"][0]["entity_id"] == "org:sub1"

        # 4. resolve_entity by system='entity_id' follows 1-hop redirect and returns judgements!
        res_eid = _call_mcp_dict(mcp, "resolve_entity", {"system": "entity_id", "identifier": "org:old_sub"})
        assert res_eid["status"] == "ok" and res_eid["resolved"] is True
        assert res_eid["resolved_entity_id"] == "org:sub1"
        assert len(res_eid["judgements"]) == 2

        # 5. entity_search over sharded searchEntities: state filter, alias hydration, redirect, matching_alias excluded
        s_state = _call_mcp_dict(mcp, "entity_search", {"query": "Acme", "entity_kind": "organization", "state": "DE"})
        assert s_state["status"] == "ok"
        assert s_state["search_backend"] == "search_entities_shards"
        assert [r["entity_id"] for r in s_state["results"]] == ["org:sub1"]

        s_id = _call_mcp_dict(mcp, "entity_search", {"query": "US-CT|0001234", "source_system": "state_charter"})
        assert s_id["count"] == 1
        assert s_id["results"][0]["entity_id"] == "ref_org:ct0001234"
        assert s_id["results"][0]["canonical_name"] == "Nutmeg Charter LLC"

        s_redir = _call_mcp_dict(mcp, "entity_search", {"query": "org:old_sub"})
        assert s_redir["count"] >= 1
        assert s_redir["results"][0]["entity_id"] == "org:sub1"
        assert s_redir["results"][0]["canonical_name"] == "Acme Operating Sub LLC"

        # Internal matching_alias tokens must NEVER be surfaced!
        s_secret = _call_mcp_dict(mcp, "entity_search", {"query": "SECRET_MATCH_TOKEN"})
        assert s_secret["count"] == 0

        # Government units searchable via entity_kind='gov_unit'
        s_gov = _call_mcp_dict(mcp, "entity_search", {"query": "Environmental Protection", "entity_kind": "gov_unit"})
        assert s_gov["count"] == 1
        assert s_gov["results"][0]["entity_id"] == "gov_unit:us_epa"

        # Lock pin mismatch refuses fail-closed -> status='unavailable'
        monkeypatch.setenv("SPICYENTITIES_LOCK_SHA256", "0" * 64)
        res_bad_pin = _call_mcp_dict(mcp, "resolve_entity", {"system": "uei", "identifier": "UEISUB000001"})
        assert res_bad_pin["status"] == "unavailable"
        monkeypatch.delenv("SPICYENTITIES_LOCK_SHA256", raising=False)

    # 6. Core-table fallback when searchEntities is absent from publication
    remote.clear_spicyentities_remote_cache()
    fb_root = tmp_path / "srv-nosearch"
    with _serve_root(fb_root) as (fb_origin, _):
        fb_ptr, _ = _write_rich_v2_publication(fb_root, base_url=fb_origin)
        fb_res = power.query_entity_search(query="Acme Sub", pointer_url=fb_ptr, cache_dir=tmp_path / "cache-fb")
        assert fb_res["status"] == "ok"
        assert fb_res["search_backend"] == "core_tables_fallback"
        assert fb_res["count"] >= 1
        assert fb_res["results"][0]["entity_id"] == "org:sub1"


def test_entity_shared_neighbors_pairwise_peers_hub_cap_and_derived_uc(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """Task 4C: CSR entity_shared_neighbors pairwise & peer discovery, hub caps, derived UC, and PR #507 descriptions."""
    monkeypatch.setenv("SPICYENTITIES_ALLOW_LOOPBACK_HTTP", "1")
    remote.clear_spicyentities_remote_cache()

    srv_root = tmp_path / "srv"
    cache_dir = tmp_path / "cache"
    with _serve_root(srv_root) as (origin, _):
        _write_rich_v2_publication(srv_root, base_url=origin)
        ptr = _attach_wavea_artifacts(srv_root, base_url=origin, include_sibling_sub2=True)
        monkeypatch.setenv("SPICYENTITIES_PUBLICATION_URL", ptr)
        monkeypatch.setenv("SPICYENTITIES_CACHE_DIR", str(cache_dir))

        # 1. Pairwise mode: org:sub1 & org:sub2 share org:mid1 AND derived ultimate controller org:top1!
        pair = power.query_entity_shared_neighbors(
            entity_id_a="org:old_sub",  # tests 1-hop redirect -> org:sub1
            entity_id_b="org:sub2",
            relationship_families=["ownership_control"],
            pointer_url=ptr,
            cache_dir=cache_dir,
        )
        assert pair["status"] == "ok"
        assert pair["mode"] == "pairwise"
        assert pair["found"] is True
        assert pair["filters"]["entity_id_a"] == "org:sub1"
        assert pair["shared_connector_count"] == 1
        assert pair["shared_connectors"][0]["connector"]["entity_id"] == "org:mid1"
        assert pair["shared_connectors"][0]["edge_from_a"]["relationship_type"] == "gleif_direct_parent"
        assert "gleif:rr:sub1->mid1:2025-12-01" in pair["locators"]
        assert pair["shared_ultimate_controller"] is not None
        assert pair["shared_ultimate_controller"]["assertion_basis"] == "derived"
        assert pair["shared_ultimate_controller"]["ultimate_controller_entity_id"] == "org:top1"

        # 2. Hub-cap enforcement: person:p1 and person:p3 share org:megahub (degree 1000)
        capped = power.query_entity_shared_neighbors(
            entity_id_a="person:p1",
            entity_id_b="person:p3",
            max_connector_degree=250,
            pointer_url=ptr,
            cache_dir=cache_dir,
        )
        assert capped["shared_connector_count"] == 0

        uncapped = power.query_entity_shared_neighbors(
            entity_id_a="person:p1",
            entity_id_b="person:p3",
            max_connector_degree=2000,
            pointer_url=ptr,
            cache_dir=cache_dir,
        )
        assert uncapped["shared_connector_count"] == 1
        assert uncapped["shared_connectors"][0]["connector"]["entity_id"] == "org:megahub"

        # 3. Single-entity peer discovery mode: org:sub1 finds org:sub2 via org:mid1 + derived UC siblings!
        peers = power.query_entity_shared_neighbors(
            entity_id_a="org:sub1",
            relationship_families=["ownership_control"],
            pointer_url=ptr,
            cache_dir=cache_dir,
        )
        assert peers["status"] == "ok"
        assert peers["mode"] == "peers"
        assert peers["found"] is True
        peer_ids = [p["peer"]["entity_id"] for p in peers["peers"]]
        assert "org:sub2" in peer_ids
        assert peers["derived_ultimate_controller_peers"] is not None
        assert peers["derived_ultimate_controller_peers"]["assertion_basis"] == "derived"
        assert any(s["entity_id"] == "org:sub2" for s in peers["derived_ultimate_controller_peers"]["siblings"])

        # 4. MCP wire check + PR #507 zero-underscore plain-English description check + parameter hints
        async def _check_mcp() -> None:
            mcp = server.build_server()
            transport = InMemoryTransport(mcp)
            async with Client(transport, mode="legacy") as client:
                tools = {t.name: t for t in (await client.list_tools()).tools}
                for tname in ("entity_search", "entity_shared_neighbors"):
                    assert tname in tools
                    desc = tools[tname].description or ""
                    assert "_" not in desc, f"Raw underscore found in {tname} description: {desc!r}"
                    sent = len(desc) + len(json.dumps(tools[tname].input_schema, separators=(",", ":")))
                    assert sent <= 2008, (tname, len(desc), sent)

                # Same entity_id_a and entity_id_b rejected with structured hint
                same = await client.call_tool(
                    "entity_shared_neighbors",
                    {"entity_id_a": "org:sub1", "entity_id_b": "org:sub1"},
                )
                assert same.is_error is True
                assert same.structured_content["hints"][0]["kind"] == "invalid_entity_id"

                # Invalid state in entity_search rejected with structured hint
                bad_st = await client.call_tool("entity_search", {"query": "Acme", "state": "12"})
                assert bad_st.is_error is True
                assert bad_st.structured_content["hints"][0]["kind"] == "invalid_state"

                # Live shared neighbors via MCP
                live_sn = await client.call_tool(
                    "entity_shared_neighbors",
                    {"entity_id_a": "org:sub1", "entity_id_b": "org:sub2"},
                )
                assert not live_sn.is_error and live_sn.structured_content["shared_connector_count"] == 1

        asyncio.run(_check_mcp())


def test_wavea_tools_execute_with_pyarrow_and_spicyentities_blocked(tmp_path: Path):
    """Hard invariant: resolve_entity (remote v2), entity_dossier (judgements), entity_search, and entity_shared_neighbors need zero pyarrow."""
    srv_root = tmp_path / "srv"
    cache_dir = tmp_path / "cache[wavea]"
    with _serve_root(srv_root) as (origin, _):
        _write_rich_v2_publication(srv_root, base_url=origin)
        ptr = _attach_wavea_artifacts(srv_root, base_url=origin, include_sibling_sub2=True)
        script = textwrap.dedent(
            f"""
            import importlib.abc
            import os
            import sys

            class BlockForbiddenDeps(importlib.abc.MetaPathFinder):
                def find_spec(self, fullname, path, target=None):
                    root_pkg = fullname.split(".")[0]
                    if root_pkg in {{"pyarrow", "spicyentities"}}:
                        raise ModuleNotFoundError(f"Blocked {{fullname}} in Wave A pyarrow-free test")
                    return None

            sys.meta_path.insert(0, BlockForbiddenDeps())
            os.environ["SPICYENTITIES_ALLOW_LOOPBACK_HTTP"] = "1"
            os.environ["SPICYENTITIES_PUBLICATION_URL"] = {ptr!r}
            os.environ["SPICYENTITIES_CACHE_DIR"] = {str(cache_dir)!r}
            os.environ["SPICYENTITIES_CATALOG_DIR"] = {str(tmp_path / "nonexistent-catalog")!r}

            import asyncio
            from spicy_regs import mcp_server
            from spicy_regs.spicyentities_client import SpicyEntitiesCatalog, SpicyEntitiesCatalogError

            # Force stateless hosted MCP mode regardless of any local catalog on developer hosts
            SpicyEntitiesCatalog.open = classmethod(
                lambda cls, **kw: (_ for _ in ()).throw(SpicyEntitiesCatalogError("stateless hosted mode"))
            )

            mcp = mcp_server.build_server()

            r_res = asyncio.run(mcp.call_tool("resolve_entity", {{"system": "uei", "identifier": "UEISUB000001"}}))
            assert not r_res.is_error and r_res.structured_content["resolved"] is True
            assert r_res.structured_content["source"] == "remote_publication"

            r_dos = asyncio.run(mcp.call_tool("entity_dossier", {{"entity_id": "org:sub1"}}))
            assert not r_dos.is_error and len(r_dos.structured_content["judgements"]) == 2

            r_srch = asyncio.run(mcp.call_tool("entity_search", {{"query": "Acme", "state": "DE"}}))
            assert not r_srch.is_error and r_srch.structured_content["count"] == 1

            r_sn = asyncio.run(mcp.call_tool("entity_shared_neighbors", {{"entity_id_a": "org:sub1", "entity_id_b": "org:sub2"}}))
            assert not r_sn.is_error and r_sn.structured_content["shared_connector_count"] == 1

            assert "pyarrow" not in sys.modules
            assert "spicyentities" not in sys.modules
            """
        )
        env = {**os.environ, "PYTHONPATH": str(ROOT / "src")}
        result = subprocess.run(
            [sys.executable, "-c", script],
            capture_output=True,
            text=True,
            env=env,
            timeout=60,
            check=False,
        )
        assert result.returncode == 0, f"STDOUT:\n{result.stdout}\nSTDERR:\n{result.stderr}"


def test_ownership_direction_epa_tri_and_cms_ma_parent_of_are_child_to_parent(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """Cross-repo blind review regression: epa_tri_parent_of and cms_ma_parent_of are child->parent edges."""
    assert "epa_tri_parent_of" in power.CHILD_TO_PARENT_PREDICATES
    assert "cms_ma_parent_of" in power.CHILD_TO_PARENT_PREDICATES
    assert "epa_tri_parent_of" not in power.PARENT_TO_CHILD_PREDICATES
    assert "cms_ma_parent_of" not in power.PARENT_TO_CHILD_PREDICATES

    monkeypatch.setenv("SPICYENTITIES_ALLOW_LOOPBACK_HTTP", "1")
    remote.clear_spicyentities_remote_cache()

    srv_root = tmp_path / "srv"
    cache_dir = tmp_path / "cache"
    with _serve_root(srv_root) as (origin, _):
        ptr, _ = _write_rich_v2_publication(srv_root, base_url=origin)
        se_root = srv_root / "spicyentities"
        pub_path = se_root / "publication.v2.json"
        doc = json.loads(pub_path.read_text(encoding="utf-8"))
        prefix = doc["prefix"]
        rel_dir = se_root / prefix
        pub_base = f"{origin.rstrip('/')}/spicyentities"

        rel_cols = (
            "relationship_key, as_of, relationship_type, "
            "subject_kind, subject_system, subject_identifier, subject_entity_id, "
            "object_kind, object_system, object_identifier, object_entity_id, "
            "role_detail, valid_from, valid_through, "
            "is_current, assumed_open, asserted_by, episode_count, conflict, audience"
        )
        pr_epa_p = rel_dir / "projected_relationships" / "relationship_type=epa_tri_parent_of" / "part-00.parquet"
        pr_cma_p = rel_dir / "projected_relationships" / "relationship_type=cms_ma_parent_of" / "part-00.parquet"
        pr_epa_p.parent.mkdir(parents=True, exist_ok=True)
        pr_cma_p.parent.mkdir(parents=True, exist_ok=True)

        with duckdb.connect() as con:
            # Canonical spicyentities direction: subject = child (facility / MA plan), object = parent org!
            con.execute(
                f"""
                COPY (
                    SELECT * FROM (VALUES (
                        'k_epa_1'::VARCHAR, DATE '2026-12-23', 'epa_tri_parent_of'::VARCHAR,
                        'organization'::VARCHAR, 'epa_tri_org'::VARCHAR, 'tri-fac:202500001'::VARCHAR, 'ref_org:ct0001234'::VARCHAR,
                        'organization'::VARCHAR, 'sec'::VARCHAR, '0000999999'::VARCHAR, 'org:top1'::VARCHAR,
                        'corroboration=exact_name'::VARCHAR, DATE '2025-01-01', NULL::DATE,
                        TRUE::BOOLEAN, FALSE::BOOLEAN, 'epa:tri-basic'::VARCHAR, 1::BIGINT, FALSE::BOOLEAN, 'publishable'::VARCHAR
                    )) AS t({rel_cols})
                ) TO '{pr_epa_p}' (FORMAT PARQUET)
                """
            )
            con.execute(
                f"""
                COPY (
                    SELECT * FROM (VALUES (
                        'k_cma_1'::VARCHAR, DATE '2026-12-23', 'cms_ma_parent_of'::VARCHAR,
                        'organization'::VARCHAR, 'cms_pac_id'::VARCHAR, '0000123456'::VARCHAR, 'org:sub1'::VARCHAR,
                        'organization'::VARCHAR, 'sam'::VARCHAR, 'UEITOP000001'::VARCHAR, 'org:top1'::VARCHAR,
                        'contract=H0001'::VARCHAR, DATE '2025-01-01', NULL::DATE,
                        TRUE::BOOLEAN, FALSE::BOOLEAN, 'cms:ma-plan-parents'::VARCHAR, 1::BIGINT, FALSE::BOOLEAN, 'publishable'::VARCHAR
                    )) AS t({rel_cols})
                ) TO '{pr_cma_p}' (FORMAT PARQUET)
                """
            )

        for pred, fpath in (("epa_tri_parent_of", pr_epa_p), ("cms_ma_parent_of", pr_cma_p)):
            raw = fpath.read_bytes()
            rel_path = f"{prefix}/projected_relationships/relationship_type={pred}/part-00.parquet"
            doc["tables"]["projected_relationships"]["parts"].append(
                {
                    "partId": f"relationship_type={pred}",
                    "partitionValues": {"relationship_type": pred},
                    "path": rel_path,
                    "url": f"{pub_base}/{rel_path}",
                    "sha256": sha256(raw).hexdigest(),
                    "bytes": len(raw),
                    "rows": 1,
                    "rowGroups": 1,
                }
            )
        doc["tables"]["projected_relationships"]["bytes"] = sum(
            p["bytes"] for p in doc["tables"]["projected_relationships"]["parts"]
        )
        doc["tables"]["projected_relationships"]["rows"] = sum(
            p["rows"] for p in doc["tables"]["projected_relationships"]["parts"]
        )
        pub_path.write_bytes(json.dumps(doc, indent=2).encode("utf-8"))

        # 1. Facility child dossier lists parent org:top1 under parents (NOT subsidiaries)!
        fac_doc = power.query_entity_dossier(entity_id="ref_org:ct0001234", pointer_url=ptr, cache_dir=cache_dir)
        assert any(
            p["entity_id"] == "org:top1" and p["relationship_type"] == "epa_tri_parent_of"
            for p in fac_doc["ownership_tree"]["parents"]
        )
        assert not any(s["entity_id"] == "org:top1" for s in fac_doc["ownership_tree"]["subsidiaries"])

        # 2. MA plan child dossier lists parent org:top1 under parents (at depth 1 via cms_ma_parent_of)!
        ma_doc = power.query_entity_dossier(
            entity_id="org:sub1",
            max_ownership_depth=1,
            pointer_url=ptr,
            cache_dir=cache_dir,
        )
        assert any(
            p["entity_id"] == "org:top1" and p["relationship_type"] == "cms_ma_parent_of" and p["depth"] == 1
            for p in ma_doc["ownership_tree"]["parents"]
        )

        # 3. Parent org:top1 dossier lists BOTH children under subsidiaries (NOT parents)!
        top_doc = power.query_entity_dossier(entity_id="org:top1", pointer_url=ptr, cache_dir=cache_dir)
        sub_pairs = {(s["entity_id"], s["relationship_type"]) for s in top_doc["ownership_tree"]["subsidiaries"]}
        assert ("ref_org:ct0001234", "epa_tri_parent_of") in sub_pairs
        assert ("org:sub1", "cms_ma_parent_of") in sub_pairs
        assert top_doc["ownership_tree"]["parents"] == []


def test_matching_alias_excluded_everywhere_and_judgements_fail_closed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """Cross-repo blind review regression: exclude matching_alias in dossier & fallback search, and harden entity_judgements."""
    monkeypatch.setenv("SPICYENTITIES_ALLOW_LOOPBACK_HTTP", "1")
    remote.clear_spicyentities_remote_cache()

    srv_root = tmp_path / "srv"
    with _serve_root(srv_root) as (origin, _):
        _write_rich_v2_publication(srv_root, base_url=origin)
        ptr = _attach_wavea_artifacts(srv_root, base_url=origin, include_search_entities=False, include_judgements=True)
        se_root = srv_root / "spicyentities"
        pub_path = se_root / "publication.v2.json"
        doc = json.loads(pub_path.read_text(encoding="utf-8"))
        prefix = doc["prefix"]
        rel_dir = se_root / prefix

        # Plant a matching_alias row in entity_labels alongside the public dba label
        lbl_o_p = rel_dir / "entity_labels" / "entity_kind=organization" / "part-00.parquet"
        with duckdb.connect() as con:
            con.execute(
                f"""
                COPY (
                    SELECT * FROM (VALUES
                        ('org:sub1'::VARCHAR, 'dba'::VARCHAR, 'Acme Sub'::VARCHAR, 1::INT, DATE '2022-01-01', NULL::DATE, 'publishable'::VARCHAR),
                        ('org:sub1'::VARCHAR, 'matching_alias'::VARCHAR, 'HIDDEN_MATCH_ONLY'::VARCHAR, 1::INT, DATE '2022-01-01', NULL::DATE, 'publishable'::VARCHAR)
                    ) AS t(entity_id, label_kind, label, tenure, valid_from, valid_through, audience)
                ) TO '{lbl_o_p}' (FORMAT PARQUET)
                """
            )
        raw_lbl = lbl_o_p.read_bytes()
        for part in doc["tables"]["entity_labels"]["parts"]:
            if part["partId"] == "entity_kind=organization":
                part["sha256"] = sha256(raw_lbl).hexdigest()
                part["bytes"] = len(raw_lbl)
                part["rows"] = 2
        doc["tables"]["entity_labels"]["bytes"] = sum(p["bytes"] for p in doc["tables"]["entity_labels"]["parts"])
        doc["tables"]["entity_labels"]["rows"] = sum(p["rows"] for p in doc["tables"]["entity_labels"]["parts"])
        pub_path.write_bytes(json.dumps(doc, indent=2).encode("utf-8"))

        # 1. Core-table fallback entity_search never returns matching_alias; public dba still matches
        fb_hidden = power.query_entity_search(query="HIDDEN_MATCH_ONLY", pointer_url=ptr, cache_dir=tmp_path / "c1")
        assert fb_hidden["search_backend"] == "core_tables_fallback"
        assert fb_hidden["count"] == 0
        fb_visible = power.query_entity_search(query="Acme Sub", pointer_url=ptr, cache_dir=tmp_path / "c1")
        assert fb_visible["count"] == 1

        # 2. entity_dossier labels never display matching_alias
        dos = power.query_entity_dossier(entity_id="org:sub1", pointer_url=ptr, cache_dir=tmp_path / "c1")
        assert [lbl["label"] for lbl in dos["labels"]] == ["Acme Sub"]

        # 3. entity_judgements fails closed on NULL judgement, empty judgement, unsure, retracted, and mention systems
        ej_o_p = rel_dir / "entity_judgements" / "entity_kind=organization" / "part-00.parquet"
        bad_cases = [
            ("null_judgement", "NULL::VARCHAR", "'sam'::VARCHAR", "NULL::DATE", "'publishable'::VARCHAR", "non-positive, null, or empty"),
            ("empty_judgement", "''::VARCHAR", "'sam'::VARCHAR", "NULL::DATE", "'publishable'::VARCHAR", "non-positive, null, or empty"),
            ("unsure_judgement", "'unsure'::VARCHAR", "'sam'::VARCHAR", "NULL::DATE", "'publishable'::VARCHAR", "non-positive, null, or empty"),
            ("retracted", "'positive'::VARCHAR", "'sam'::VARCHAR", "DATE '2026-12-10'", "'publishable'::VARCHAR", "retracted"),
            ("mention_system", "'positive'::VARCHAR", "'org_mention'::VARCHAR", "NULL::DATE", "'publishable'::VARCHAR", "mention-system"),
            ("non_publishable", "'positive'::VARCHAR", "'sam'::VARCHAR", "NULL::DATE", "'internal_evidence_only'::VARCHAR", "audience != 'publishable'"),
        ]
        for case_name, j_sql, lsys_sql, ret_sql, aud_sql, err_pat in bad_cases:
            with duckdb.connect() as con:
                con.execute(
                    f"""
                    COPY (
                        SELECT 'j_bad'::VARCHAR AS judgement_id, 'organization'::VARCHAR AS entity_kind,
                               {lsys_sql} AS left_source_system, 'UEISUB000001'::VARCHAR AS left_source_identifier,
                               'lei'::VARCHAR AS right_source_system, '549300SUB1LEI0000001'::VARCHAR AS right_source_identifier,
                               {j_sql} AS judgement, 'E2'::VARCHAR AS evidence_grade,
                               'test@v1'::VARCHAR AS method_version, 'operator'::VARCHAR AS actor,
                               DATE '2026-12-01' AS created_at, {ret_sql} AS retracted_at,
                               'Bad row'::VARCHAR AS rationale, {aud_sql} AS audience
                    ) TO '{ej_o_p}' (FORMAT PARQUET)
                    """
                )
            raw_ej = ej_o_p.read_bytes()
            doc["tables"]["entity_judgements"]["parts"][0]["sha256"] = sha256(raw_ej).hexdigest()
            doc["tables"]["entity_judgements"]["parts"][0]["bytes"] = len(raw_ej)
            doc["tables"]["entity_judgements"]["parts"][0]["rows"] = 1
            doc["tables"]["entity_judgements"]["bytes"] = len(raw_ej)
            doc["tables"]["entity_judgements"]["rows"] = 1
            pub_path.write_bytes(json.dumps(doc, indent=2).encode("utf-8"))

            remote.clear_spicyentities_remote_cache()
            with pytest.raises(remote.SpicyEntitiesAudienceError, match=err_pat):
                power.query_entity_dossier(
                    entity_id="org:sub1",
                    pointer_url=ptr,
                    cache_dir=tmp_path / f"cache-{case_name}",
                )


# ---------------------------------------------------------------------------
# Blind Review regressions (P0-1, P0-2, P1-1, P1-2, P1-3, P1-4, P2-1, P2-2)
# ---------------------------------------------------------------------------


def test_p0_1_search_entities_byte_budget_refuses_before_download_and_falls_back_cleanly(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """P0-1: cumulative byte budget stops multi-GB searchEntities downloads before any HTTP GET."""
    monkeypatch.setenv("SPICYENTITIES_ALLOW_LOOPBACK_HTTP", "1")
    monkeypatch.delenv("SPICYENTITIES_MAX_SEARCH_BYTES", raising=False)
    remote.clear_spicyentities_remote_cache()

    srv_root = tmp_path / "srv"
    with _serve_root(srv_root) as (origin, seen):
        _write_rich_v2_publication(srv_root, base_url=origin)
        ptr = _attach_wavea_artifacts(srv_root, base_url=origin, include_search_entities=True, include_judgements=False)

        # Reshape searchEntities manifest into 3 multi-bucket shards totaling 180 MiB (> 128 MiB default)
        # without ever touching disk for multi-GB payloads (budget check fires before HTTP GET!).
        se_root = srv_root / "spicyentities"
        pub_path = se_root / "publication.v2.json"
        doc = json.loads(pub_path.read_text(encoding="utf-8"))
        prefix = doc["prefix"]
        pub_base = f"{origin.rstrip('/')}/spicyentities"
        big_shard_bytes = 60 * 1024 * 1024  # 60 MiB each <= MAX_PARQUET_BYTES (128 MiB)
        fake_sha = "a" * 64
        se_parts = [
            {
                "partId": f"source_id=organizations/shard_bucket=0{i}",
                "partitionValues": {"source_id": "organizations", "shard_bucket": f"0{i}"},
                "path": f"{prefix}/search_entities/source_id=organizations/shard_bucket=0{i}/part-00.parquet",
                "url": f"{pub_base}/{prefix}/search_entities/source_id=organizations/shard_bucket=0{i}/part-00.parquet",
                "sha256": fake_sha,
                "bytes": big_shard_bytes,
                "rows": 1000,
            }
            for i in range(3)
        ]
        se_parts.append(
            {
                "partId": "source_id=entity_labels/shard_bucket=00",
                "partitionValues": {"source_id": "entity_labels", "shard_bucket": "00"},
                "path": f"{prefix}/search_entities/source_id=entity_labels/shard_bucket=00/part-00.parquet",
                "url": f"{pub_base}/{prefix}/search_entities/source_id=entity_labels/shard_bucket=00/part-00.parquet",
                "sha256": fake_sha,
                "bytes": 100 * 1024 * 1024,
                "rows": 1000,
            }
        )
        se_parts.append(
            {
                "partId": "source_id=people/shard_bucket=00",
                "partitionValues": {"source_id": "people", "shard_bucket": "00"},
                "path": f"{prefix}/search_entities/source_id=people/shard_bucket=00/part-00.parquet",
                "url": f"{pub_base}/{prefix}/search_entities/source_id=people/shard_bucket=00/part-00.parquet",
                "sha256": fake_sha,
                "bytes": 50 * 1024 * 1024,
                "rows": 100,
            }
        )
        doc["searchEntities"] = {
            "collection": "spicy_entities",
            "audience": "publishable",
            "rows": sum(p["rows"] for p in se_parts),
            "bytes": sum(p["bytes"] for p in se_parts),
            "partitionKeys": ["source_id", "shard_bucket"],
            "parts": se_parts,
        }
        pub_path.write_bytes(json.dumps(doc, indent=2).encode("utf-8"))

        # 1. Direct call refuses BEFORE any search_entities HTTP GET!
        pub = remote.load_spicyentities_publication(pointer_url=ptr)
        seen.clear()
        with pytest.raises(remote.SpicyEntitiesBudgetExceededError) as exc_info:
            remote.ensure_spicyentities_search_entities_cached(pub, cache_dir=tmp_path / "c_direct")
        assert exc_info.value.required_bytes == sum(p["bytes"] for p in se_parts)
        assert exc_info.value.budget_bytes == remote.DEFAULT_MAX_SEARCH_DOWNLOAD_BYTES
        assert not any("search_entities" in path for path, _ in seen)

        # 2. entity_kind='person' falls back cleanly to core people.parquet without touching search_entities or organizations!
        seen.clear()
        person_res = power.query_entity_search(
            query="Alice",
            entity_kind="person",
            pointer_url=ptr,
            cache_dir=tmp_path / "c_person",
        )
        assert person_res["status"] == "ok"
        assert person_res["search_backend"] == "core_tables_fallback"
        assert [r["entity_id"] for r in person_res["results"]] == ["person:p1"]
        assert person_res["budget_notes"]
        fetched_paths = [p for p, _ in seen]
        assert not any("search_entities" in p for p in fetched_paths)
        assert not any("organizations.parquet" in p for p in fetched_paths)

        # 3. Broad <3-char non-ID query when searchEntities exceeds budget refuses with bounded-query guidance!
        seen.clear()
        with pytest.raises(remote.SpicyEntitiesBudgetExceededError, match="<3 characters"):
            power.query_entity_search(query="Ac", pointer_url=ptr, cache_dir=tmp_path / "c_broad")
        assert not any("search_entities" in p for p, _ in seen)

        # 4. MCP entity_search degrades cleanly to status='unavailable' + SpicyEntitiesBudgetExceededError!
        monkeypatch.setenv("SPICYENTITIES_PUBLICATION_URL", ptr)
        monkeypatch.setenv("SPICYENTITIES_CACHE_DIR", str(tmp_path / "c_mcp"))
        mcp = server.build_server()
        mcp_broad = _call_mcp_dict(mcp, "entity_search", {"query": "Ac"})
        assert mcp_broad["status"] == "unavailable"
        assert mcp_broad["error_kind"] == remote.SpicyEntitiesBudgetExceededError.__name__

        # 5. Tiny budget smaller than ALL core tables refuses without downloading any Parquet file!
        seen.clear()
        with pytest.raises(remote.SpicyEntitiesBudgetExceededError, match="No requested SpicyEntities search tables"):
            power.query_entity_search(
                query="Acme",
                max_search_bytes=100,
                pointer_url=ptr,
                cache_dir=tmp_path / "c_tiny",
            )
        assert not any(p.endswith(".parquet") for p, _ in seen)


def test_p0_2_lock_sha256_enforced_centrally_across_all_7_mcp_tools_even_when_cached(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """P0-2: SPICYENTITIES_LOCK_SHA256 is enforced centrally (including cache hits) across all 7 tools with zero TOCTOU."""
    from spicy_regs.spicyentities_client import SpicyEntitiesCatalog, SpicyEntitiesCatalogError

    monkeypatch.setenv("SPICYENTITIES_ALLOW_LOOPBACK_HTTP", "1")
    monkeypatch.delenv("SPICYENTITIES_LOCK_SHA256", raising=False)
    remote.clear_spicyentities_remote_cache()

    # Force stateless hosted MCP mode so resolve_entity exercises remote publication
    monkeypatch.setattr(
        SpicyEntitiesCatalog,
        "open",
        classmethod(lambda cls, **kw: (_ for _ in ()).throw(SpicyEntitiesCatalogError("stateless hosted mode"))),
    )

    srv_root = tmp_path / "srv"
    cache_dir = tmp_path / "cache"
    with _serve_root(srv_root) as (origin, seen):
        _write_rich_v2_publication(srv_root, base_url=origin)
        ptr = _attach_wavea_artifacts(srv_root, base_url=origin, include_sibling_sub2=True)
        monkeypatch.setenv("SPICYENTITIES_PUBLICATION_URL", ptr)
        monkeypatch.setenv("SPICYENTITIES_CACHE_DIR", str(cache_dir))

        # Warm the in-process publication cache first!
        pub = remote.load_spicyentities_publication(pointer_url=ptr)
        assert pub.lock_sha256

        mcp = server.build_server()
        tool_invocations = (
            ("resolve_entity", {"system": "uei", "identifier": "UEISUB000001"}),
            ("entity_relationships", {"entity_id": "org:sub1"}),
            ("entity_six_degrees", {"src_entity_id": "person:p1", "dst_entity_id": "person:p2"}),
            ("entity_dossier", {"entity_id": "org:sub1"}),
            ("entity_power_diff", {"bucket": "all"}),
            ("entity_search", {"query": "Acme"}),
            ("entity_shared_neighbors", {"entity_id_a": "org:sub1", "entity_id_b": "org:sub2"}),
        )

        # Both mismatched 64-hex pin AND malformed pin must fail closed on ALL 7 tools even with warm cache!
        for bad_pin in ("0" * 64, "not-a-valid-hex64"):
            monkeypatch.setenv("SPICYENTITIES_LOCK_SHA256", bad_pin)
            for tname, args in tool_invocations:
                reply = _call_mcp_dict(mcp, tname, args)
                assert reply["status"] == "unavailable", (bad_pin, tname, reply)
                assert reply["error_kind"] == remote.SpicyEntitiesIntegrityError.__name__, (bad_pin, tname, reply)

        # Matching pin succeeds and query_remote_resolve_entity -> query_entity_dossier fetches publication ONCE (zero TOCTOU)
        monkeypatch.setenv("SPICYENTITIES_LOCK_SHA256", pub.lock_sha256)
        monkeypatch.setenv("SPICYENTITIES_POINTER_TTL_SECONDS", "0")
        remote.clear_spicyentities_remote_cache()
        seen.clear()
        res_eid = power.query_remote_resolve_entity(
            system="entity_id",
            identifier="org:sub1",
            pointer_url=ptr,
            cache_dir=cache_dir,
        )
        assert res_eid["status"] == "ok" and res_eid["resolved"] is True
        pub_fetches = [p for p, _ in seen if p.endswith("/publication.v2.json")]
        assert len(pub_fetches) == 1, f"Expected single publication fetch (zero TOCTOU), got {pub_fetches}"


def test_p1_1_statutory_wall_predicates_fail_closed_at_manifest_parquet_and_graph_vocab(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """P1-1: statutorily forbidden predicates fail closed at manifest parse, Parquet verify, and CSR vocab verify."""
    monkeypatch.setenv("SPICYENTITIES_ALLOW_LOOPBACK_HTTP", "1")
    remote.clear_spicyentities_remote_cache()

    # 1. Manifest partitionValues check
    srv_root = tmp_path / "srv-manifest"
    with _serve_root(srv_root) as (origin, _):
        ptr, _ = _write_rich_v2_publication(srv_root, base_url=origin)
        se_root = srv_root / "spicyentities"
        pub_path = se_root / "publication.v2.json"
        doc = json.loads(pub_path.read_text(encoding="utf-8"))
        forged_part = dict(doc["tables"]["projected_relationships"]["parts"][0])
        forged_part["partId"] = "relationship_type=campaign_contribution_to"
        forged_part["partitionValues"] = {"relationship_type": "campaign_contribution_to"}
        forged_part["path"] = f"{doc['prefix']}/projected_relationships/relationship_type=campaign_contribution_to/part-00.parquet"
        forged_part["url"] = f"{origin}/spicyentities/{forged_part['path']}"
        doc["tables"]["projected_relationships"]["parts"].append(forged_part)
        doc["tables"]["projected_relationships"]["bytes"] += forged_part["bytes"]
        doc["tables"]["projected_relationships"]["rows"] += forged_part["rows"]
        pub_path.write_bytes(json.dumps(doc, indent=2).encode("utf-8"))

        with pytest.raises(remote.SpicyEntitiesAudienceError, match="statutorily forbidden"):
            remote.load_spicyentities_publication(pointer_url=ptr)

    # 2. Parquet verification on projected_relationships AND relationship_episodes
    pr_bad = tmp_path / "pr_bad.parquet"
    ep_bad = tmp_path / "ep_bad.parquet"
    with duckdb.connect() as con:
        con.execute(
            f"""
            COPY (
                SELECT 'k1'::VARCHAR AS relationship_key, 'financial_disclosure_of'::VARCHAR AS relationship_type,
                       'publishable'::VARCHAR AS audience
            ) TO '{pr_bad}' (FORMAT PARQUET)
            """
        )
        con.execute(
            f"""
            COPY (
                SELECT 'k1'::VARCHAR AS relationship_key, 'financial_disclosure_of'::VARCHAR AS relationship_type,
                       'loc:1'::VARCHAR AS evidence_locator, 'publishable'::VARCHAR AS audience
            ) TO '{ep_bad}' (FORMAT PARQUET)
            """
        )
    with pytest.raises(remote.SpicyEntitiesAudienceError, match="statutorily forbidden"):
        remote._verify_single_parquet_publishable_audience(pr_bad, "projected_relationships")
    with pytest.raises(remote.SpicyEntitiesAudienceError, match="statutorily forbidden"):
        remote._verify_single_parquet_publishable_audience(ep_bad, "relationship_episodes")

    # 3. CSR graph_topology.parquet KV metadata rel_type_vocab check
    topo_bad = tmp_path / "topo_bad.parquet"
    bad_vocab_json = json.dumps(["lobbies_for", "small_donor_to"])
    with duckdb.connect() as con:
        con.execute(
            f"""
            COPY (
                SELECT 0::INT AS edge_idx, 0::INT AS src_idx, 1::INT AS dst_idx,
                       0::SMALLINT AS rel_type_id, {FLAG_STRICT}::UTINYINT AS flags,
                       DATE '2025-01-01' AS valid_from, NULL::DATE AS valid_through, 1::INT AS episode_count
            ) TO '{topo_bad}' (FORMAT PARQUET, KV_METADATA {{'spicyentities.rel_type_vocab': '{bad_vocab_json}'}})
            """
        )
    with pytest.raises(remote.SpicyEntitiesAudienceError, match="statutorily forbidden"):
        remote._verify_single_parquet_publishable_audience(topo_bad, "graph_topology")


def test_p1_2_shared_neighbors_skips_degree1_leaves_and_supports_multifamily_filters(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """P1-2: hubs with >=200 degree-1 leaves never starve real degree>=2 shared connectors; multi-family SQL binds cleanly."""
    monkeypatch.setenv("SPICYENTITIES_ALLOW_LOOPBACK_HTTP", "1")
    remote.clear_spicyentities_remote_cache()

    srv_root = tmp_path / "srv"
    cache_dir = tmp_path / "cache"
    with _serve_root(srv_root) as (origin, _):
        _write_rich_v2_publication(srv_root, base_url=origin)
        ptr = _attach_wavea_artifacts(srv_root, base_url=origin, include_sibling_sub2=True)
        se_root = srv_root / "spicyentities"
        pub_path = se_root / "publication.v2.json"
        doc = json.loads(pub_path.read_text(encoding="utf-8"))
        rel_dir = se_root / doc["prefix"]
        nodes_p = rel_dir / "graph_nodes.parquet"
        topo_p = rel_dir / "graph_topology.parquet"
        res_p = rel_dir / "entity_resolution.parquet"

        # Add a hub org:hub_star with 250 degree-1 leaves + 1 real degree-2 connector org:real_conn -> org:real_peer!
        with duckdb.connect() as con:
            max_nidx = int(_scalar(con, f"SELECT MAX(node_idx) FROM read_parquet('{nodes_p}')"))
            max_eidx = int(_scalar(con, f"SELECT MAX(edge_idx) FROM read_parquet('{topo_p}')"))
            vocab_json = str(_scalar(
                con,
                f"SELECT decode(value) FROM parquet_kv_metadata('{topo_p}') "
                "WHERE decode(key) = 'spicyentities.rel_type_vocab' LIMIT 1"
            ))
            vocab = json.loads(vocab_json)
            gleif_rtid = vocab.index("gleif_direct_parent")

            hub_idx = max_nidx + 1
            conn_idx = max_nidx + 2
            peer_idx = max_nidx + 3
            leaf_start = max_nidx + 4

            extra_nodes = [
                f"({hub_idx}::INT, 'organization:org:hub_star'::VARCHAR, 'org:hub_star'::VARCHAR, 1::TINYINT, 0::INT, 251::INT, 0::INT, 251::INT, 251::INT, 'Hub Star Corp'::VARCHAR)",
                f"({conn_idx}::INT, 'organization:org:real_conn'::VARCHAR, 'org:real_conn'::VARCHAR, 1::TINYINT, 0::INT, 0::INT, 2::INT, 2::INT, 2::INT, 'Shared Real Connector'::VARCHAR)",
                f"({peer_idx}::INT, 'organization:org:real_peer'::VARCHAR, 'org:real_peer'::VARCHAR, 1::TINYINT, 0::INT, 1::INT, 0::INT, 1::INT, 1::INT, 'Shared Real Peer'::VARCHAR)",
            ]
            extra_edges = [
                f"({max_eidx + 1}::INT, {hub_idx}::INT, {conn_idx}::INT, {gleif_rtid}::SMALLINT, {FLAG_STRICT}::UTINYINT, DATE '2024-01-01', NULL::DATE, 1::INT)",
                f"({max_eidx + 2}::INT, {peer_idx}::INT, {conn_idx}::INT, {gleif_rtid}::SMALLINT, {FLAG_STRICT}::UTINYINT, DATE '2024-01-01', NULL::DATE, 1::INT)",
            ]
            extra_res = [
                "('org:hub_star'::VARCHAR, 'organization'::VARCHAR, 'active'::VARCHAR, 'current'::VARCHAR, 'org:hub_star'::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, 'publishable'::VARCHAR, DATE '2026-12-23')",
                "('org:real_conn'::VARCHAR, 'organization'::VARCHAR, 'active'::VARCHAR, 'current'::VARCHAR, 'org:real_conn'::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, 'publishable'::VARCHAR, DATE '2026-12-23')",
                "('org:real_peer'::VARCHAR, 'organization'::VARCHAR, 'active'::VARCHAR, 'current'::VARCHAR, 'org:real_peer'::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, 'publishable'::VARCHAR, DATE '2026-12-23')",
            ]
            for i in range(250):
                l_idx = leaf_start + i
                e_idx = max_eidx + 3 + i
                extra_nodes.append(
                    f"({l_idx}::INT, 'organization:org:leaf_{i:03d}'::VARCHAR, 'org:leaf_{i:03d}'::VARCHAR, 1::TINYINT, 0::INT, 0::INT, 1::INT, 1::INT, 1::INT, 'Leaf {i:03d}'::VARCHAR)"
                )
                extra_edges.append(
                    f"({e_idx}::INT, {hub_idx}::INT, {l_idx}::INT, {gleif_rtid}::SMALLINT, {FLAG_STRICT}::UTINYINT, DATE '2024-01-01', NULL::DATE, 1::INT)"
                )

            con.execute(
                f"COPY (SELECT * FROM read_parquet('{nodes_p}') UNION ALL SELECT * FROM (VALUES {', '.join(extra_nodes)})) "
                f"TO '{nodes_p}.new' (FORMAT PARQUET)"
            )
            os.replace(f"{nodes_p}.new", nodes_p)
            con.execute(
                f"COPY (SELECT * FROM read_parquet('{topo_p}') UNION ALL SELECT * FROM (VALUES {', '.join(extra_edges)})) "
                f"TO '{topo_p}.new' (FORMAT PARQUET, KV_METADATA {{'spicyentities.rel_type_vocab': '{vocab_json}'}})"
            )
            os.replace(f"{topo_p}.new", topo_p)
            con.execute(
                f"COPY (SELECT * FROM read_parquet('{res_p}') UNION ALL SELECT * FROM (VALUES {', '.join(extra_res)})) "
                f"TO '{res_p}.new' (FORMAT PARQUET)"
            )
            os.replace(f"{res_p}.new", res_p)

            for gkey, fpath in (("nodes", nodes_p), ("topology", topo_p)):
                raw = fpath.read_bytes()
                doc["graphArtifacts"][gkey]["sha256"] = sha256(raw).hexdigest()
                doc["graphArtifacts"][gkey]["bytes"] = len(raw)
                doc["graphArtifacts"][gkey]["rows"] = int(
                    _scalar(con, f"SELECT COUNT(*) FROM read_parquet('{fpath}')")
                )
            raw_res = res_p.read_bytes()
            cnt_res = int(_scalar(con, f"SELECT COUNT(*) FROM read_parquet('{res_p}')"))
            doc["tables"]["entity_resolution"]["sha256"] = sha256(raw_res).hexdigest()
            doc["tables"]["entity_resolution"]["bytes"] = len(raw_res)
            doc["tables"]["entity_resolution"]["rows"] = cnt_res
            doc["tables"]["entity_resolution"]["parts"][0]["sha256"] = sha256(raw_res).hexdigest()
            doc["tables"]["entity_resolution"]["parts"][0]["bytes"] = len(raw_res)
            doc["tables"]["entity_resolution"]["parts"][0]["rows"] = cnt_res
            pub_path.write_bytes(json.dumps(doc, indent=2).encode("utf-8"))

        # 1. Hub with 250 degree-1 leaves MUST skip all 250 leaves and find org:real_peer via org:real_conn!
        hub_peers = power.query_entity_shared_neighbors(
            entity_id_a="org:hub_star",
            max_connector_degree=250,
            pointer_url=ptr,
            cache_dir=cache_dir,
        )
        assert hub_peers["status"] == "ok" and hub_peers["found"] is True
        assert hub_peers["peer_count"] == 1
        assert hub_peers["peers"][0]["peer"]["entity_id"] == "org:real_peer"
        assert hub_peers["peers"][0]["shared_connectors"][0]["connector"]["entity_id"] == "org:real_conn"

        # 2. Multi-family filter exercises non-empty rel_params in BOTH pairwise and peers SQL!
        mf_pair = power.query_entity_shared_neighbors(
            entity_id_a="org:sub1",
            entity_id_b="org:sub2",
            relationship_families=["ownership_control", "boards_leadership"],
            pointer_url=ptr,
            cache_dir=cache_dir,
        )
        assert mf_pair["shared_connector_count"] == 1
        assert mf_pair["shared_connectors"][0]["connector"]["entity_id"] == "org:mid1"

        mf_peers = power.query_entity_shared_neighbors(
            entity_id_a="org:hub_star",
            relationship_families=["ownership_control", "boards_leadership"],
            pointer_url=ptr,
            cache_dir=cache_dir,
        )
        assert mf_peers["peer_count"] == 1
        assert mf_peers["peers"][0]["peer"]["entity_id"] == "org:real_peer"


def test_p1_3_entity_search_state_keeps_alias_hits_and_ranks_identifiers_array_at_rank1(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """P1-3: state filter retains alias hits for matching-state orgs, and identifiers[] exact matches rank 1."""
    monkeypatch.setenv("SPICYENTITIES_ALLOW_LOOPBACK_HTTP", "1")
    remote.clear_spicyentities_remote_cache()

    srv_root = tmp_path / "srv"
    cache_dir = tmp_path / "cache"
    with _serve_root(srv_root) as (origin, _):
        _write_rich_v2_publication(srv_root, base_url=origin)
        ptr = _attach_wavea_artifacts(srv_root, base_url=origin, include_search_entities=True, include_judgements=False)

        # Add a decoy org whose canonical_name contains '549300SUB1LEI0000001' as a substring to verify rank-1 ordering!
        se_root = srv_root / "spicyentities"
        pub_path = se_root / "publication.v2.json"
        doc = json.loads(pub_path.read_text(encoding="utf-8"))
        se_orgs_p = se_root / doc["prefix"] / "search_entities" / "source_id=organizations" / "part-00.parquet"
        with duckdb.connect() as con:
            con.execute(
                f"""
                COPY (
                    SELECT * FROM read_parquet('{se_orgs_p}')
                    UNION ALL
                    SELECT 'organizations', 'org:decoy_lei', '549300SUB1LEI0000001 Holdings', 'Decoy name match',
                           '549300SUB1LEI0000001 Holdings', ['organization'], ['corporation'], ['NY'], ['lei'],
                           ['org:decoy_lei'], 'org:decoy_lei', 'org:decoy_lei', NULL::VARCHAR,
                           '549300SUB1LEI0000001 Holdings', 'corporation', 'NY', NULL::VARCHAR, 'active',
                           'organization', NULL::VARCHAR, NULL::VARCHAR, NULL::BIGINT,
                           NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR
                ) TO '{se_orgs_p}.new' (FORMAT PARQUET)
                """
            )
        os.replace(f"{se_orgs_p}.new", se_orgs_p)
        raw_so = se_orgs_p.read_bytes()
        for part in doc["searchEntities"]["parts"]:
            if part["partId"] == "source_id=organizations":
                part["sha256"] = sha256(raw_so).hexdigest()
                part["bytes"] = len(raw_so)
                part["rows"] = 4
        doc["searchEntities"]["bytes"] = sum(p["bytes"] for p in doc["searchEntities"]["parts"])
        doc["searchEntities"]["rows"] = sum(p["rows"] for p in doc["searchEntities"]["parts"])
        pub_path.write_bytes(json.dumps(doc, indent=2).encode("utf-8"))

        # 1. Alias 'Acme Sub' lives ONLY in entity_labels (empty state column) -> state='DE' MUST still match org:sub1!
        alias_de = power.query_entity_search(query="Acme Sub", state="DE", pointer_url=ptr, cache_dir=cache_dir)
        assert alias_de["search_backend"] == "search_entities_shards"
        assert alias_de["count"] == 1
        assert alias_de["results"][0]["entity_id"] == "org:sub1"
        assert alias_de["results"][0]["match_basis"] == "label:dba"

        # And state='NY' excludes Delaware org:sub1's alias!
        alias_ny = power.query_entity_search(query="Acme Sub", state="NY", pointer_url=ptr, cache_dir=cache_dir)
        assert alias_ny["count"] == 0

        # 2. Exact match inside organizations.identifiers[] ('549300SUB1LEI0000001') gets rank 1 + match_basis='identifier',
        # beating the canonical_name prefix match '549300SUB1LEI0000001 Holdings' (rank 3)!
        id_arr = power.query_entity_search(query="549300SUB1LEI0000001", pointer_url=ptr, cache_dir=cache_dir)
        assert id_arr["count"] >= 2
        assert id_arr["results"][0]["entity_id"] == "org:sub1"
        assert id_arr["results"][0]["match_basis"] == "identifier"
        assert id_arr["results"][1]["entity_id"] == "org:decoy_lei"


def test_p1_4_all_7_spicyentities_mcp_tools_have_zero_underscores_and_fit_budget():
    """P1-4: all 7 SpicyEntities MCP tool descriptions use plain English with zero underscores and fit <= 2008 chars."""

    async def _check() -> None:
        mcp = server.build_server()
        transport = InMemoryTransport(mcp)
        async with Client(transport, mode="legacy") as client:
            tools = {t.name: t for t in (await client.list_tools()).tools}
            expected_tools = (
                "resolve_entity",
                "entity_relationships",
                "entity_six_degrees",
                "entity_dossier",
                "entity_power_diff",
                "entity_search",
                "entity_shared_neighbors",
            )
            for tname in expected_tools:
                assert tname in tools, f"Missing MCP tool {tname}"
                desc = tools[tname].description or ""
                assert "_" not in desc, f"Raw underscore found in {tname} description: {desc!r}"
                assert not any(line[:1].isspace() for line in desc.splitlines()), f"Leading whitespace in {tname}"
                sent = len(desc) + len(json.dumps(tools[tname].input_schema, separators=(",", ":")))
                assert sent <= 2008, (tname, len(desc), sent)

    asyncio.run(_check())


def test_p2_1_and_p2_2_rekinded_redirect_person_pruning_optional_cols_and_judgement_schema(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """P2-1 & P2-2: rekinded person->org redirect, person scheme skips organizations, optional id cols, judgement schema."""
    monkeypatch.setenv("SPICYENTITIES_ALLOW_LOOPBACK_HTTP", "1")
    remote.clear_spicyentities_remote_cache()

    srv_root = tmp_path / "srv"
    with _serve_root(srv_root) as (origin, seen):
        _write_rich_v2_publication(srv_root, base_url=origin)
        ptr = _attach_wavea_artifacts(srv_root, base_url=origin, include_search_entities=False, include_judgements=True)
        se_root = srv_root / "spicyentities"
        pub_path = se_root / "publication.v2.json"
        doc = json.loads(pub_path.read_text(encoding="utf-8"))
        rel_dir = se_root / doc["prefix"]

        # P2-1a: Add a rekinded redirect (person:p_rekinded with bioguide R000001 -> org:sub1)
        # P2-2a: Also drop optional is_primary/valid_from/valid_through columns from entity_identifiers!
        id_p_p = rel_dir / "entity_identifiers" / "entity_kind=person" / "part-00.parquet"
        id_o_p = rel_dir / "entity_identifiers" / "entity_kind=organization" / "part-00.parquet"
        res_p = rel_dir / "entity_resolution.parquet"
        with duckdb.connect() as con:
            con.execute(
                f"""
                COPY (
                    SELECT * FROM (VALUES
                        ('person'::VARCHAR, 'lda_lobbyist'::VARCHAR, 'LOB-100'::VARCHAR, 'person:p1'::VARCHAR, NULL::VARCHAR, 'publishable'::VARCHAR),
                        ('person'::VARCHAR, 'bioguide'::VARCHAR, 'R000001'::VARCHAR, 'person:p_rekinded'::VARCHAR, NULL::VARCHAR, 'publishable'::VARCHAR)
                    ) AS t(entity_kind, source_system, source_identifier, person_id, org_id, audience)
                ) TO '{id_p_p}' (FORMAT PARQUET)
                """
            )
            con.execute(
                f"""
                COPY (
                    SELECT entity_kind, source_system, source_identifier, person_id, org_id, audience
                    FROM read_parquet('{id_o_p}')
                ) TO '{id_o_p}.new' (FORMAT PARQUET)
                """
            )
            os.replace(f"{id_o_p}.new", id_o_p)
            con.execute(
                f"""
                COPY (
                    SELECT * FROM read_parquet('{res_p}')
                    UNION ALL
                    SELECT 'person:p_rekinded'::VARCHAR, 'person'::VARCHAR, 'redirected'::VARCHAR, 'redirected'::VARCHAR,
                           'org:sub1'::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, 'publishable'::VARCHAR, DATE '2026-12-23'
                ) TO '{res_p}.new' (FORMAT PARQUET)
                """
            )
            os.replace(f"{res_p}.new", res_p)

            for part_id, fpath in (("entity_kind=person", id_p_p), ("entity_kind=organization", id_o_p)):
                raw = fpath.read_bytes()
                cnt = int(_scalar(con, f"SELECT COUNT(*) FROM read_parquet('{fpath}')"))
                for part in doc["tables"]["entity_identifiers"]["parts"]:
                    if part["partId"] == part_id:
                        part["sha256"] = sha256(raw).hexdigest()
                        part["bytes"] = len(raw)
                        part["rows"] = cnt
            doc["tables"]["entity_identifiers"]["bytes"] = sum(
                p["bytes"] for p in doc["tables"]["entity_identifiers"]["parts"]
            )
            doc["tables"]["entity_identifiers"]["rows"] = sum(
                p["rows"] for p in doc["tables"]["entity_identifiers"]["parts"]
            )
            raw_res = res_p.read_bytes()
            cnt_res = int(_scalar(con, f"SELECT COUNT(*) FROM read_parquet('{res_p}')"))
            doc["tables"]["entity_resolution"]["sha256"] = sha256(raw_res).hexdigest()
            doc["tables"]["entity_resolution"]["bytes"] = len(raw_res)
            doc["tables"]["entity_resolution"]["rows"] = cnt_res
            doc["tables"]["entity_resolution"]["parts"][0]["sha256"] = sha256(raw_res).hexdigest()
            doc["tables"]["entity_resolution"]["parts"][0]["bytes"] = len(raw_res)
            doc["tables"]["entity_resolution"]["parts"][0]["rows"] = cnt_res
            pub_path.write_bytes(json.dumps(doc, indent=2).encode("utf-8"))

        # 1. P2-1b: Person-only scheme lookup (lda_lobbyist) NEVER downloads organizations.parquet!
        seen.clear()
        p_res = power.query_remote_resolve_entity(
            system="lda_lobbyist",
            identifier="LOB-100",
            pointer_url=ptr,
            cache_dir=tmp_path / "c_person_only",
        )
        assert p_res["status"] == "ok" and p_res["resolved"] is True
        assert p_res["matches"][0]["entity"]["entity_id"] == "person:p1"
        assert p_res["matches"][0]["entity"]["canonical_name"] == "Alice Lobbyist"
        assert not any("organizations.parquet" in p for p, _ in seen)

        # 2. P2-1a + P2-2a: Rekinded redirect (person:p_rekinded -> org:sub1) resolves as organization
        # cleanly even without is_primary/valid_from/valid_through columns!
        rk_res = power.query_remote_resolve_entity(
            system="bioguide",
            identifier="R000001",
            pointer_url=ptr,
            cache_dir=tmp_path / "c_rekinded",
        )
        assert rk_res["status"] == "ok" and rk_res["resolved"] is True
        ent = rk_res["matches"][0]["entity"]
        assert ent["entity_id"] == "org:sub1"
        assert ent["entity_kind"] == "organization"
        assert ent["canonical_name"] == "Acme Operating Sub LLC"
        assert any(i["source_system"] == "sam" for i in ent["identifiers"])

        # 3. P2-2a: Dossier and core-fallback search also work cleanly without optional identifier columns!
        dos = power.query_entity_dossier(entity_id="org:sub1", pointer_url=ptr, cache_dir=tmp_path / "c_rekinded")
        assert dos["found"] is True and any(i["source_system"] == "sam" for i in dos["identifiers"])
        srch = power.query_entity_search(query="UEISUB000001", pointer_url=ptr, cache_dir=tmp_path / "c_rekinded")
        assert srch["count"] >= 1 and srch["results"][0]["entity_id"] == "org:sub1"

    # 4. P2-2b: entity_judgements missing left_source_system or right_source_system fails closed!
    for missing_col in ("left_source_system", "right_source_system"):
        ej_bad = tmp_path / f"ej_missing_{missing_col}.parquet"
        other_col = "right_source_system" if missing_col == "left_source_system" else "left_source_system"
        with duckdb.connect() as con:
            con.execute(
                f"""
                COPY (
                    SELECT 'j1'::VARCHAR AS judgement_id, 'organization'::VARCHAR AS entity_kind,
                           'sam'::VARCHAR AS {other_col}, 'positive'::VARCHAR AS judgement,
                           'E1'::VARCHAR AS evidence_grade, NULL::DATE AS retracted_at,
                           'publishable'::VARCHAR AS audience
                ) TO '{ej_bad}' (FORMAT PARQUET)
                """
            )
        with pytest.raises(remote.SpicyEntitiesAudienceError, match=f"missing required VARCHAR '{missing_col}'"):
            remote._verify_single_parquet_publishable_audience(ej_bad, "entity_judgements")


def test_v73_six_families_73_live_predicates_classifiers_and_active_graph(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """Verify 6-family coverage across all 73 live/v73 predicates, classifiers, and active graph_nodes reader."""
    import inspect

    # Keep pyarrow-free runtime boundary intact
    power_src = inspect.getsource(power)
    assert "import pyarrow" not in power_src
    assert "from pyarrow" not in power_src

    assert set(remote.VALID_RELATIONSHIP_FAMILIES) == {
        "grants_payments",
        "ownership_control",
        "boards_leadership",
        "lobbying_fara",
        "revolving_door_hearings",
        "sanctions_exclusions",
    }
    assert set(power.RELATIONSHIP_FAMILY_PREDICATES) == set(remote.VALID_RELATIONSHIP_FAMILIES)

    # All 6 families are pairwise disjoint
    family_items = list(power.RELATIONSHIP_FAMILY_PREDICATES.items())
    for i, (f1, s1) in enumerate(family_items):
        for f2, s2 in family_items[i + 1 :]:
            assert not (s1 & s2), f"Overlap between {f1} and {f2}: {sorted(s1 & s2)}"

    # Exact 61 live seed-v72 predicates + 12 new seed-v73 predicates = 73 predicates total
    live_v72_61 = {
        "affiliated_exempt_org",
        "appointed_by",
        "appointed_to",
        "authorized_committee",
        "cms_chow_successor_of",
        "cms_direct_owner_of",
        "cms_indirect_owner_of",
        "cms_ma_parent_of",
        "cms_managing_control_of",
        "commented_on_agency",
        "committee_member",
        "connected_organization",
        "controlled_by_exempt_org",
        "director_of",
        "educated_at",
        "election_vendor_paid_by",
        "electioneering_about_candidate",
        "epa_tri_parent_of",
        "excluded_by_agency",
        "fara_agent_at",
        "former_official_of",
        "gleif_direct_parent",
        "gleif_fund_managed_by",
        "gleif_subfund_of",
        "gleif_ultimate_parent",
        "granted_to",
        "joint_fundraising_participant",
        "judge_of",
        "leadership_pac_sponsor",
        "linked_candidate_committee",
        "lobbied_agency",
        "lobbied_for",
        "lobbies_for",
        "lobbyist_at",
        "lobbyist_conviction_recorded",
        "nonprofit_officer_or_director_of",
        "ofac_related_to",
        "officer_of",
        "opposes_candidate",
        "paid_vendor",
        "panel_colleague_of",
        "principal_campaign_committee",
        "pudl_ex21_subsidiary_of",
        "related_taxable_org",
        "represented_commenter",
        "ror_parent_of",
        "ror_successor_of",
        "sec_13f_manager_of",
        "sec_adv_direct_owner_of",
        "sec_adv_indirect_owner_of",
        "sec_ncen_adviser_of",
        "state_chamber_of",
        "state_charter_merged_into",
        "state_corporate_manager_of",
        "state_lobbies_for",
        "state_lobbyist_at",
        "state_official_dual_employment",
        "supports_candidate",
        "ten_percent_owner_of",
        "testified_representing",
        "ultimate_parent",
    }
    seed_v73_12 = {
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
    }
    all_73 = live_v72_61 | seed_v73_12
    assert len(live_v72_61) == 61
    assert len(seed_v73_12) == 12
    assert len(all_73) == 73

    all_family_preds = set().union(*power.RELATIONSHIP_FAMILY_PREDICATES.values())
    assert all_73 <= set(remote.STANDING_RELATIONSHIP_TYPES)
    assert all_73 <= all_family_preds
    assert set(remote.STANDING_RELATIONSHIP_TYPES) <= all_family_preds
    for pred in all_73 | set(remote.STANDING_RELATIONSHIP_TYPES):
        fam = power.classify_relationship_family(pred)
        assert fam in remote.VALID_RELATIONSHIP_FAMILIES, f"Predicate {pred!r} classified as {fam!r}"

    # Verify grants_payments moved OUT of ownership_control
    grants_5 = {
        "granted_to",
        "paid_vendor",
        "pharma_payment_to_hospital",
        "manufactures_covered_drug",
        "election_vendor_paid_by",
    }
    assert power.RELATIONSHIP_FAMILY_PREDICATES["grants_payments"] == grants_5
    assert not (grants_5 & power.RELATIONSHIP_FAMILY_PREDICATES["ownership_control"])

    # Verify locked family assignment for all 12 new seed-v73 predicates + Wave C additions
    expected_family = {
        "granted_to": "grants_payments",
        "paid_vendor": "grants_payments",
        "pharma_payment_to_hospital": "grants_payments",
        "manufactures_covered_drug": "grants_payments",
        "election_vendor_paid_by": "grants_payments",
        "gleif_fund_managed_by": "ownership_control",
        "gleif_subfund_of": "ownership_control",
        "state_charter_merged_into": "ownership_control",
        "bank_holding_subsidiary_of": "ownership_control",
        "telecom_holding_subsidiary_of": "ownership_control",
        "broadcast_licensee_of": "ownership_control",
        "nuclear_licensee_of": "ownership_control",
        "supports_candidate": "boards_leadership",
        "opposes_candidate": "boards_leadership",
        "electioneering_about_candidate": "boards_leadership",
        "utility_interlock_director_of": "boards_leadership",
        "fed_reserve_director_of": "boards_leadership",
        "university_president_of": "boards_leadership",
        "audited_by": "boards_leadership",
        "plan_service_provider_for": "boards_leadership",
        "lobbied_agency": "lobbying_fara",
        "lobbyist_conviction_recorded": "lobbying_fara",
        "commented_on_agency": "lobbying_fara",
        "represented_commenter": "lobbying_fara",
        "filed_at_fcc": "lobbying_fara",
        "represented_before_fcc": "lobbying_fara",
        "lobbyist_connected_pac": "lobbying_fara",
        "state_lobbies_for": "lobbying_fara",
        "state_lobbyist_at": "lobbying_fara",
        "state_lobbied_bill": "lobbying_fara",
        "lobbied_bill_sponsored_by": "lobbying_fara",
        "sponsored_official_travel": "lobbying_fara",
        "union_persuader_for": "lobbying_fara",
        "educated_at": "revolving_door_hearings",
        "panel_colleague_of": "revolving_door_hearings",
        "litigated_in_court": "revolving_door_hearings",
        "law_firm_appeared_in_court": "revolving_door_hearings",
        "state_official_dual_employment": "revolving_door_hearings",
        "faca_committee_member_of": "revolving_door_hearings",
        "fec_enforcement_respondent": "sanctions_exclusions",
        "protested_procurement_at": "sanctions_exclusions",
        "enforcement_action_against": "sanctions_exclusions",
    }
    for pred, fam in expected_family.items():
        assert power.classify_relationship_family(pred) == fam

    # Explicit RELATIONSHIP_FAMILY_PREDICATES is authoritative (no ambiguous grant/payment substring fallback)
    assert power.classify_relationship_family("unknown_grant_foo") == "other"
    assert power.classify_relationship_family("unknown_payment_bar") == "other"

    # Ownership tree & PowerDiffBucket classifiers for new seed-v73 predicates
    # Per schema_contract.v1.json: (subject=child, object=parent) for bank/telecom holding subsidiary predicates
    assert "bank_holding_subsidiary_of" in power.CHILD_TO_PARENT_PREDICATES
    assert "telecom_holding_subsidiary_of" in power.CHILD_TO_PARENT_PREDICATES
    assert "bank_holding_subsidiary_of" not in power.PARENT_TO_CHILD_PREDICATES
    assert "telecom_holding_subsidiary_of" not in power.PARENT_TO_CHILD_PREDICATES
    assert "bank_holding_parent_of" not in power.CHILD_TO_PARENT_PREDICATES
    assert "telecom_holding_parent_of" not in power.CHILD_TO_PARENT_PREDICATES
    assert "cms_managing_control_of" not in power.PARENT_TO_CHILD_PREDICATES
    assert "cms_managing_control_of" not in power.CHILD_TO_PARENT_PREDICATES
    assert "cms_managing_control_of" not in power.OWNERSHIP_BUCKET_PREDICATES
    assert "gleif_subfund_of" in power.CHILD_TO_PARENT_PREDICATES
    assert power.classify_power_diff_bucket("bank_holding_subsidiary_of") == "ownership"
    assert power.classify_power_diff_bucket("telecom_holding_subsidiary_of") == "ownership"
    assert power.classify_power_diff_bucket("cms_managing_control_of") == "leadership"
    assert power.classify_dossier_bucket("cms_managing_control_of") == "leadership_and_roles"
    assert power.classify_power_diff_bucket("broadcast_licensee_of") == "ownership"
    assert power.classify_power_diff_bucket("nuclear_licensee_of") == "ownership"
    assert power.classify_power_diff_bucket("utility_interlock_director_of") == "leadership"
    assert power.classify_power_diff_bucket("fed_reserve_director_of") == "leadership"
    assert power.classify_power_diff_bucket("university_president_of") == "leadership"
    assert power.classify_power_diff_bucket("audited_by") == "leadership"
    assert power.classify_power_diff_bucket("plan_service_provider_for") == "leadership"
    assert power.classify_power_diff_bucket("faca_committee_member_of") == "leadership"
    assert power.classify_power_diff_bucket("union_persuader_for") == "lobbying"
    assert power.classify_power_diff_bucket("enforcement_action_against") == "sanctions_exclusions"

    # End-to-end Six Degrees, Shared Neighbors, and Dossier ownership orientation with graphArtifacts.active
    # (no redundant `node` col, locked HUB_CLASSES `hub_class` col), int8 `hub_class`, multi-family active filter,
    # absent family shard fallback to `full`, and single-family shard on shared_neighbors!
    monkeypatch.setenv("SPICYENTITIES_ALLOW_LOOPBACK_HTTP", "1")
    remote.clear_spicyentities_remote_cache()
    srv_root = tmp_path / "v73_graph_srv"
    cache_dir = tmp_path / "v73_graph_cache"
    with _serve_root(srv_root) as (origin, _):
        ptr, _ = _write_rich_v2_publication(srv_root, base_url=origin)
        se_root = srv_root / "spicyentities"
        pub_path = se_root / "publication.v2.json"
        doc = json.loads(pub_path.read_text(encoding="utf-8"))
        prefix = doc["prefix"]
        rel_dir = se_root / prefix
        pub_base = doc["baseUrl"]

        # Append bank_holding_subsidiary_of (sub1 -> mid1) and telecom_holding_subsidiary_of (mid1 -> top1) partitions
        # to projected_relationships to prove dossier child->parent orientation end-to-end.
        pr_dir = rel_dir / "projected_relationships"
        bh_part_path = pr_dir / "relationship_type=bank_holding_subsidiary_of" / "part-000.parquet"
        th_part_path = pr_dir / "relationship_type=telecom_holding_subsidiary_of" / "part-000.parquet"
        bh_part_path.parent.mkdir(parents=True, exist_ok=True)
        th_part_path.parent.mkdir(parents=True, exist_ok=True)
        with duckdb.connect() as con:
            con.execute(
                f"""
                COPY (
                    SELECT
                        'k_bh_sub_mid'::VARCHAR AS relationship_key,
                        DATE '2026-12-23' AS as_of,
                        'bank_holding_subsidiary_of'::VARCHAR AS relationship_type,
                        'organization'::VARCHAR AS subject_kind,
                        'fed_rssd'::VARCHAR AS subject_system,
                        '100001'::VARCHAR AS subject_identifier,
                        'org:sub1'::VARCHAR AS subject_entity_id,
                        'organization'::VARCHAR AS object_kind,
                        'fed_rssd'::VARCHAR AS object_system,
                        '200002'::VARCHAR AS object_identifier,
                        'org:mid1'::VARCHAR AS object_entity_id,
                        'bank_subsidiary'::VARCHAR AS role_detail,
                        DATE '2024-01-01' AS valid_from,
                        NULL::DATE AS valid_through,
                        TRUE::BOOLEAN AS is_current,
                        FALSE::BOOLEAN AS assumed_open,
                        'ffiec:nic'::VARCHAR AS asserted_by,
                        1::BIGINT AS episode_count,
                        FALSE::BOOLEAN AS conflict,
                        'publishable'::VARCHAR AS audience
                ) TO '{bh_part_path}' (FORMAT PARQUET)
                """
            )
            con.execute(
                f"""
                COPY (
                    SELECT
                        'k_th_mid_top'::VARCHAR AS relationship_key,
                        DATE '2026-12-23' AS as_of,
                        'telecom_holding_subsidiary_of'::VARCHAR AS relationship_type,
                        'organization'::VARCHAR AS subject_kind,
                        'fcc_frn'::VARCHAR AS subject_system,
                        '0001112222'::VARCHAR AS subject_identifier,
                        'org:mid1'::VARCHAR AS subject_entity_id,
                        'organization'::VARCHAR AS object_kind,
                        'fcc_frn'::VARCHAR AS object_system,
                        '0003334444'::VARCHAR AS object_identifier,
                        'org:top1'::VARCHAR AS object_entity_id,
                        'telecom_subsidiary'::VARCHAR AS role_detail,
                        DATE '2024-01-01' AS valid_from,
                        NULL::DATE AS valid_through,
                        TRUE::BOOLEAN AS is_current,
                        FALSE::BOOLEAN AS assumed_open,
                        'fcc:uls'::VARCHAR AS asserted_by,
                        1::BIGINT AS episode_count,
                        FALSE::BOOLEAN AS conflict,
                        'publishable'::VARCHAR AS audience
                ) TO '{th_part_path}' (FORMAT PARQUET)
                """
            )

        # Replace gleif_direct_parent with bank_holding_subsidiary_of (sub1 -> mid1) and telecom_holding_subsidiary_of
        # (mid1 -> top1) so the dossier ownership walk proves their child->parent orientation unambiguously!
        doc["tables"]["projected_relationships"]["parts"] = [
            p
            for p in doc["tables"]["projected_relationships"]["parts"]
            if p["partitionValues"].get("relationship_type") != "gleif_direct_parent"
        ]
        for rtype_name, ppath in (
            ("bank_holding_subsidiary_of", bh_part_path),
            ("telecom_holding_subsidiary_of", th_part_path),
        ):
            raw_b = ppath.read_bytes()
            rel_p = f"{prefix}/projected_relationships/relationship_type={rtype_name}/part-000.parquet"
            doc["tables"]["projected_relationships"]["parts"].append(
                {
                    "partId": f"relationship_type={rtype_name}",
                    "partitionValues": {"relationship_type": rtype_name},
                    "path": rel_p,
                    "url": f"{pub_base}/{rel_p}",
                    "sha256": sha256(raw_b).hexdigest(),
                    "bytes": len(raw_b),
                    "rows": 1,
                }
            )
        doc["tables"]["projected_relationships"]["bytes"] = sum(
            p["bytes"] for p in doc["tables"]["projected_relationships"]["parts"]
        )
        doc["tables"]["projected_relationships"]["rows"] = sum(
            p["rows"] for p in doc["tables"]["projected_relationships"]["parts"]
        )

        active_nodes_p = rel_dir / "graph_nodes_active.parquet"
        active_topo_p = rel_dir / "graph_topology_active.parquet"
        grants_shard_p = rel_dir / "graph_topology_grants_payments.parquet"
        vocab_json = json.dumps(["granted_to", "bank_holding_subsidiary_of"])

        with duckdb.connect() as con:
            # Active node shard intentionally omits redundant `node` column and uses locked HUB_CLASSES values
            con.execute(
                f"""
                COPY (
                    SELECT * FROM (VALUES
                        (0::INT, 'org:sub1'::VARCHAR, 1::TINYINT, 2::INT, 2::INT, 'Acme Operating Sub LLC'::VARCHAR, 'none'::VARCHAR),
                        (1::INT, 'org:mid1'::VARCHAR, 1::TINYINT, 2::INT, 2::INT, 'Acme Intermediate Holdings'::VARCHAR, 'daf_conduit'::VARCHAR),
                        (2::INT, 'org:top1'::VARCHAR, 1::TINYINT, 2::INT, 2::INT, 'Apex Sovereign Capital'::VARCHAR, 'fund_custodian'::VARCHAR)
                    ) AS t(node_idx, entity_id, entity_kind, link_degree, strict_degree, canonical_name, hub_class)
                ) TO '{active_nodes_p}' (FORMAT PARQUET)
                """
            )
            con.execute(
                f"""
                COPY (
                    SELECT * FROM (VALUES
                        (0::INT, 0::INT, 1::INT, 0::SMALLINT, 97::UTINYINT, DATE '2025-01-01', NULL::DATE, 1::INT),
                        (1::INT, 1::INT, 2::INT, 1::SMALLINT, 97::UTINYINT, DATE '2025-01-01', NULL::DATE, 1::INT)
                    ) AS t(edge_idx, src_idx, dst_idx, rel_type_id, flags, valid_from, valid_through, episode_count)
                ) TO '{active_topo_p}' (
                    FORMAT PARQUET,
                    KV_METADATA {{'spicyentities.rel_type_vocab': '{vocab_json}'}}
                )
                """
            )
            # grants_payments shard aligned to full graph_nodes (node 1=org:sub1, 2=org:mid1, 4=org:top1)
            con.execute(
                f"""
                COPY (
                    SELECT * FROM (VALUES
                        (0::INT, 1::INT, 2::INT, 0::SMALLINT, 97::UTINYINT, DATE '2025-01-01', NULL::DATE, 1::INT),
                        (1::INT, 4::INT, 2::INT, 0::SMALLINT, 97::UTINYINT, DATE '2025-01-01', NULL::DATE, 1::INT)
                    ) AS t(edge_idx, src_idx, dst_idx, rel_type_id, flags, valid_from, valid_through, episode_count)
                ) TO '{grants_shard_p}' (
                    FORMAT PARQUET,
                    KV_METADATA {{'spicyentities.rel_type_vocab': '{json.dumps(["granted_to"])}'}}
                )
                """
            )

        def _gpin(fpath: Path, rel: str, rows: int) -> dict[str, Any]:
            raw = fpath.read_bytes()
            return {
                "path": rel,
                "url": f"{pub_base}/{rel}",
                "sha256": sha256(raw).hexdigest(),
                "bytes": len(raw),
                "rows": rows,
            }

        doc["graphArtifacts"]["familyShards"]["grants_payments"] = _gpin(
            grants_shard_p, f"{prefix}/graph_topology_grants_payments.parquet", 2
        )
        doc["graphArtifacts"]["active"] = {
            "topology": _gpin(active_topo_p, f"{prefix}/graph_topology_active.parquet", 2),
            "nodes": _gpin(active_nodes_p, f"{prefix}/graph_nodes_active.parquet", 3),
        }
        pub_path.write_bytes(json.dumps(doc, indent=2).encode("utf-8"))

        # 1. Dossier ownership orientation: (subsidiary -> holding_company) puts holding_company in parents
        # and subsidiary in subsidiaries for both bank_holding_subsidiary_of and telecom_holding_subsidiary_of!
        dos_sub = power.query_entity_dossier(entity_id="org:sub1", pointer_url=ptr, cache_dir=cache_dir)
        assert dos_sub["found"] is True
        sub_parent_ids = {p["entity_id"] for p in dos_sub["ownership_tree"]["parents"]}
        assert {"org:mid1", "org:top1"} <= sub_parent_ids
        dos_mid = power.query_entity_dossier(entity_id="org:mid1", pointer_url=ptr, cache_dir=cache_dir)
        assert dos_mid["found"] is True
        assert any(
            p["entity_id"] == "org:top1" and p["relationship_type"] == "telecom_holding_subsidiary_of"
            for p in dos_mid["ownership_tree"]["parents"]
        )
        assert any(
            s["entity_id"] == "org:sub1" and s["relationship_type"] == "bank_holding_subsidiary_of"
            for s in dos_mid["ownership_tree"]["subsidiaries"]
        )

        # 2. Unfiltered six_degrees picks up graphArtifacts.active and surfaces locked HUB_CLASSES values
        sd_active = power.query_entity_six_degrees(
            src_entity_id="org:sub1",
            dst_entity_id="org:top1",
            pointer_url=ptr,
            cache_dir=cache_dir,
        )
        assert sd_active["status"] == "ok" and sd_active["found"] is True
        assert sd_active["provenance"]["graph_artifacts"]["shard"] == "active"
        assert sd_active["src_entity"]["hub_class"] == "none"
        assert sd_active["dst_entity"]["hub_class"] == "fund_custodian"
        edge_fams = [e["relationship_family"] for e in sd_active["paths"][0]["edges"]]
        assert edge_fams == ["grants_payments", "ownership_control"]

        # 3. Multi-family filter also executes over graphArtifacts.active
        sd_multi = power.query_entity_six_degrees(
            src_entity_id="org:sub1",
            dst_entity_id="org:top1",
            relationship_families=["grants_payments", "ownership_control"],
            pointer_url=ptr,
            cache_dir=cache_dir,
        )
        assert sd_multi["status"] == "ok" and sd_multi["found"] is True
        assert sd_multi["provenance"]["graph_artifacts"]["shard"] == "active"

        # 4. Shared neighbors pairwise works on graphArtifacts.active AND single-family grants_payments shard
        sn_active = power.query_entity_shared_neighbors(
            entity_id_a="org:sub1",
            entity_id_b="org:top1",
            pointer_url=ptr,
            cache_dir=cache_dir,
        )
        assert sn_active["status"] == "ok" and sn_active["found"] is True
        assert sn_active["provenance"]["graph_artifacts"]["shard"] == "active"
        assert sn_active["shared_connectors"][0]["connector"]["entity_id"] == "org:mid1"
        assert sn_active["shared_connectors"][0]["connector"]["hub_class"] == "daf_conduit"

        sn_grants = power.query_entity_shared_neighbors(
            entity_id_a="org:sub1",
            entity_id_b="org:top1",
            relationship_families=["grants_payments"],
            pointer_url=ptr,
            cache_dir=cache_dir,
        )
        assert sn_grants["status"] == "ok" and sn_grants["found"] is True
        assert sn_grants["provenance"]["graph_artifacts"]["shard"] == "grants_payments"
        assert sn_grants["shared_connectors"][0]["connector"]["entity_id"] == "org:mid1"
        assert sn_grants["shared_connectors"][0]["edge_from_a"]["relationship_type"] == "granted_to"

        # 5. Single-family grants_payments filter on six_degrees uses grants_payments shard & omits hub_class on v72 nodes
        sd_grants = power.query_entity_six_degrees(
            src_entity_id="org:sub1",
            dst_entity_id="org:mid1",
            relationship_families=["grants_payments"],
            pointer_url=ptr,
            cache_dir=cache_dir,
        )
        assert sd_grants["status"] == "ok" and sd_grants["found"] is True
        assert sd_grants["provenance"]["graph_artifacts"]["shard"] == "grants_payments"
        assert sd_grants["paths"][0]["edges"][0]["relationship_type"] == "granted_to"
        assert sd_grants["paths"][0]["edges"][0]["relationship_family"] == "grants_payments"
        assert "hub_class" not in sd_grants["src_entity"]

        # 6. Absent family shard falls back cleanly to `full` topology + rel_type_vocab filter
        sd_absent_shard = power.query_entity_six_degrees(
            src_entity_id="org:sub1",
            dst_entity_id="org:top1",
            relationship_families=["ownership_control"],
            pointer_url=ptr,
            cache_dir=cache_dir,
        )
        assert sd_absent_shard["status"] == "ok" and sd_absent_shard["found"] is True
        assert sd_absent_shard["provenance"]["graph_artifacts"]["shard"] == "full"

        # 7. int8 (TINYINT) `hub_class` encoding compatibility on active node shards
        remote.clear_spicyentities_remote_cache()
        with duckdb.connect() as con:
            con.execute(
                f"""
                COPY (
                    SELECT * FROM (VALUES
                        (0::INT, 'org:sub1'::VARCHAR, 1::TINYINT, 2::INT, 2::INT, 'Acme Operating Sub LLC'::VARCHAR, 0::TINYINT),
                        (1::INT, 'org:mid1'::VARCHAR, 1::TINYINT, 2::INT, 2::INT, 'Acme Intermediate Holdings'::VARCHAR, 1::TINYINT),
                        (2::INT, 'org:top1'::VARCHAR, 1::TINYINT, 2::INT, 2::INT, 'Apex Sovereign Capital'::VARCHAR, 4::TINYINT)
                    ) AS t(node_idx, entity_id, entity_kind, link_degree, strict_degree, canonical_name, hub_class)
                ) TO '{active_nodes_p}' (FORMAT PARQUET)
                """
            )
        doc["graphArtifacts"]["active"]["nodes"] = _gpin(
            active_nodes_p, f"{prefix}/graph_nodes_active.parquet", 3
        )
        pub_path.write_bytes(json.dumps(doc, indent=2).encode("utf-8"))
        sd_int8 = power.query_entity_six_degrees(
            src_entity_id="org:sub1",
            dst_entity_id="org:top1",
            pointer_url=ptr,
            cache_dir=tmp_path / "v73_graph_cache_int8",
        )
        assert sd_int8["status"] == "ok" and sd_int8["found"] is True
        assert sd_int8["src_entity"]["hub_class"] == 0
        assert sd_int8["dst_entity"]["hub_class"] == 4


def test_schema_contract_v1_offline_drift_gate() -> None:
    """Offline drift gate against canonical schema_contract.v1.json (live check when sibling checkout exists)."""
    assert remote.VALID_RELATIONSHIP_FAMILIES == (
        "lobbying_fara",
        "boards_leadership",
        "ownership_control",
        "grants_payments",
        "sanctions_exclusions",
        "revolving_door_hearings",
    )
    assert len(remote.STANDING_RELATIONSHIP_TYPES) == 99
    assert len(remote.STANDING_RELATIONSHIP_TYPE_SET) == 99

    # Retired holding-company names must never appear in active sets
    for retired in ("bank_holding_parent_of", "telecom_holding_parent_of"):
        assert retired not in remote.STANDING_RELATIONSHIP_TYPE_SET
        assert retired not in power.CHILD_TO_PARENT_PREDICATES
        assert retired not in power.PARENT_TO_CHILD_PREDICATES
        assert retired not in power.OWNERSHIP_BUCKET_PREDICATES
        for fam, members in power.RELATIONSHIP_FAMILY_PREDICATES.items():
            assert retired not in members, f"Retired predicate {retired!r} leaked into {fam!r}"

    # Exact 18 verified ownership/succession orientations (keeping cms_managing_control_of out!)
    canon_child_to_parent = {
        "bank_holding_subsidiary_of",
        "cms_ma_parent_of",
        "controlled_by_exempt_org",
        "epa_tri_parent_of",
        "gleif_direct_parent",
        "gleif_subfund_of",
        "gleif_ultimate_parent",
        "pudl_ex21_subsidiary_of",
        "ror_parent_of",
        "telecom_holding_subsidiary_of",
        "ultimate_parent",
    }
    canon_parent_to_child = {
        "cms_direct_owner_of",
        "cms_indirect_owner_of",
        "sec_adv_direct_owner_of",
        "sec_adv_indirect_owner_of",
    }
    canon_pred_to_succ = {"ror_successor_of", "state_charter_merged_into"}
    canon_succ_to_pred = {"cms_chow_successor_of"}
    assert (
        len(canon_child_to_parent)
        + len(canon_parent_to_child)
        + len(canon_pred_to_succ)
        + len(canon_succ_to_pred)
        == 18
    )
    assert canon_child_to_parent <= power.CHILD_TO_PARENT_PREDICATES
    assert canon_parent_to_child <= power.PARENT_TO_CHILD_PREDICATES
    assert power.PREDECESSOR_TO_SUCCESSOR_PREDICATES == canon_pred_to_succ
    assert power.SUCCESSOR_TO_PREDECESSOR_PREDICATES == canon_succ_to_pred

    # cms_managing_control_of stays OUT of ownership orientation/buckets and IN leadership
    assert "cms_managing_control_of" not in power.PARENT_TO_CHILD_PREDICATES
    assert "cms_managing_control_of" not in power.CHILD_TO_PARENT_PREDICATES
    assert "cms_managing_control_of" not in power.OWNERSHIP_BUCKET_PREDICATES
    assert power.classify_relationship_family("cms_managing_control_of") == "boards_leadership"
    assert power.classify_dossier_bucket("cms_managing_control_of") == "leadership_and_roles"
    assert power.classify_power_diff_bucket("cms_managing_control_of") == "leadership"

    # faca_committee_member_of parity: revolving_door_hearings family + consistent role bucket
    assert power.classify_relationship_family("faca_committee_member_of") == "revolving_door_hearings"
    assert power.classify_dossier_bucket("faca_committee_member_of") == power.classify_dossier_bucket("committee_member")
    assert power.classify_power_diff_bucket("faca_committee_member_of") == power.classify_power_diff_bucket(
        "committee_member"
    )

    # Edge flags, hub classes, and exact 26 forbidden internal tables
    assert power.CONFLICT_MASK == 28
    assert power.RESERVED_BIT7_MASK == 128
    assert power.HARD_NEVER_TRAVERSE_MASK == 156
    assert power.CANONICAL_HUB_CLASSES == (
        "none",
        "daf_conduit",
        "gov_chamber",
        "registered_agent",
        "fund_custodian",
    )
    assert power.CONDUIT_HUB_CLASSES == (
        "daf_conduit",
        "gov_chamber",
        "registered_agent",
        "fund_custodian",
    )
    assert len(remote._FORBIDDEN_INTERNAL_TABLES) == 26
    assert remote._FORBIDDEN_TABLE_PREFIXES == ("quarantine",)

    # Live 100% parity against local sibling spicyentities/src/spicyentities/data/schema_contract.v1.json when present
    candidates = (
        ROOT.parent.parent / "spicyentities" / "src" / "spicyentities" / "data" / "schema_contract.v1.json",
        ROOT.parent / "spicyentities" / "src" / "spicyentities" / "data" / "schema_contract.v1.json",
    )
    contract_path = next((p for p in candidates if p.is_file()), None)
    if contract_path is not None:
        contract = json.loads(contract_path.read_text(encoding="utf-8"))
        assert contract["schemaVersion"] == "spicyentities.schema_contract.v1"
        assert tuple(contract["relationshipFamilies"].keys()) == remote.VALID_RELATIONSHIP_FAMILIES

        preds = contract["predicates"]
        assert set(preds.keys()) == remote.STANDING_RELATIONSHIP_TYPE_SET

        live_c2p = {p for p, m in preds.items() if m["ownershipOrientation"] == "child_to_parent"}
        live_p2c = {p for p, m in preds.items() if m["ownershipOrientation"] == "parent_to_child"}
        live_p2s = {p for p, m in preds.items() if m["ownershipOrientation"] == "predecessor_to_successor"}
        live_s2p = {p for p, m in preds.items() if m["ownershipOrientation"] == "successor_to_predecessor"}
        assert len(live_c2p) + len(live_p2c) + len(live_p2s) + len(live_s2p) == 18
        assert live_c2p <= power.CHILD_TO_PARENT_PREDICATES
        assert live_p2c <= power.PARENT_TO_CHILD_PREDICATES
        assert power.PREDECESSOR_TO_SUCCESSOR_PREDICATES == live_p2s
        assert power.SUCCESSOR_TO_PREDECESSOR_PREDICATES == live_s2p

        for pred, meta in preds.items():
            fam = meta["family"]
            assert pred in power.RELATIONSHIP_FAMILY_PREDICATES[fam], f"{pred} missing from {fam}"
            assert power.classify_relationship_family(pred) == fam
            if meta["ownershipOrientation"] != "child_to_parent":
                assert pred not in power.CHILD_TO_PARENT_PREDICATES
            if meta["ownershipOrientation"] != "parent_to_child":
                assert pred not in power.PARENT_TO_CHILD_PREDICATES
            for alias in meta.get("deprecatedAliases", ()):
                assert alias not in remote.STANDING_RELATIONSHIP_TYPE_SET
                assert alias not in power.CHILD_TO_PARENT_PREDICATES
                assert alias not in power.PARENT_TO_CHILD_PREDICATES
                for fmembers in power.RELATIONSHIP_FAMILY_PREDICATES.values():
                    assert alias not in fmembers

        assert tuple(contract["hubClasses"]) == power.CANONICAL_HUB_CLASSES
        assert tuple(contract["conduitHubClasses"]) == power.CONDUIT_HUB_CLASSES
        ef = contract["edgeFlags"]
        assert ef["bits"]["is_current"] == power.EDGE_FLAG_IS_CURRENT
        assert ef["bits"]["assumed_open"] == power.EDGE_FLAG_ASSUMED_OPEN
        assert ef["bits"]["source_conflict"] == power.EDGE_FLAG_SOURCE_CONFLICT
        assert ef["bits"]["cycle_quarantined"] == power.EDGE_FLAG_CYCLE_QUARANTINED
        assert ef["bits"]["conflict"] == power.EDGE_FLAG_CONFLICT
        assert ef["bits"]["is_link"] == power.EDGE_FLAG_IS_LINK
        assert ef["bits"]["is_strict_link"] == power.EDGE_FLAG_IS_STRICT_LINK
        assert ef["bits"]["forbidden_reserved"] == power.EDGE_FLAG_RESERVED_BIT7
        assert ef["conflictMask"] == power.CONFLICT_MASK
        assert ef["reservedBit7Mask"] == power.RESERVED_BIT7_MASK
        assert ef["hardNeverTraverseMask"] == power.HARD_NEVER_TRAVERSE_MASK
        assert frozenset(contract["forbiddenInternalTables"]) == remote._FORBIDDEN_INTERNAL_TABLES
        assert tuple(contract["forbiddenTablePrefixes"]) == remote._FORBIDDEN_TABLE_PREFIXES


@contextmanager
def _serve_root_with_range(
    root: Path,
    *,
    redirect_paths: Mapping[str, str] | None = None,
):
    """Serve ``root`` over loopback HTTP with HEAD, Accept-Ranges: bytes, 206 Partial Content, and optional 302s."""
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    import threading

    requests_log: list[tuple[str, str, int, int]] = []
    lock = threading.Lock()
    redirects = dict(redirect_paths or {})

    class _Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

        def _handle(self, *, send_body: bool) -> None:
            path = self.path.split("?", 1)[0]
            if path in redirects:
                self.send_response(302)
                self.send_header("Location", redirects[path])
                self.send_header("Content-Length", "0")
                self.end_headers()
                with lock:
                    requests_log.append((self.command, path, 302, 0))
                return
            rel = path.lstrip("/")
            if not rel or ".." in rel.split("/"):
                self.send_error(404)
                return
            fpath = (root / rel).resolve()
            if not fpath.is_file() or root.resolve() not in fpath.parents:
                self.send_error(404)
                return
            data = fpath.read_bytes()
            total = len(data)
            range_hdr = self.headers.get("Range")
            if send_body and range_hdr and range_hdr.startswith("bytes="):
                spec = range_hdr[len("bytes=") :].split(",", 1)[0].strip()
                start_s, _, end_s = spec.partition("-")
                if not start_s:
                    suffix_len = int(end_s)
                    start = max(0, total - suffix_len)
                    end = total - 1
                else:
                    start = int(start_s)
                    end = int(end_s) if end_s else total - 1
                end = min(end, total - 1)
                if start < 0 or start > end or start >= total:
                    self.send_response(416)
                    self.send_header("Content-Range", f"bytes */{total}")
                    self.end_headers()
                    return
                slice_bytes = data[start : end + 1]
                self.send_response(206)
                self.send_header("Accept-Ranges", "bytes")
                self.send_header("Content-Range", f"bytes {start}-{end}/{total}")
                self.send_header("Content-Length", str(len(slice_bytes)))
                self.send_header("Content-Type", "application/octet-stream")
                self.end_headers()
                self.wfile.write(slice_bytes)
                with lock:
                    requests_log.append((self.command, path, 206, len(slice_bytes)))
                return
            self.send_response(200)
            self.send_header("Accept-Ranges", "bytes")
            self.send_header("Content-Length", str(total))
            self.send_header("Content-Type", "application/octet-stream")
            self.end_headers()
            if send_body:
                self.wfile.write(data)
            with lock:
                requests_log.append((self.command, path, 200, total if send_body else 0))

        def do_HEAD(self) -> None:  # noqa: N802
            self._handle(send_body=False)

        def do_GET(self) -> None:  # noqa: N802
            self._handle(send_body=True)

    httpd = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    port = httpd.server_address[1]
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{port}", requests_log
    finally:
        httpd.shutdown()
        httpd.server_close()
        thread.join(timeout=2.0)


@pytest.mark.usefixtures("installed_httpfs")
def test_ss_z44m_partition_pruned_dossier_parity_and_byte_savings(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """Wave A1 (ss-z44m Parts A+B): partition-pruned + graph-pruned + real 206 HTTP Range dossier matches baseline."""
    monkeypatch.setenv("SPICYENTITIES_ALLOW_LOOPBACK_HTTP", "1")
    remote.clear_spicyentities_remote_cache()

    srv_root = tmp_path / "srv"
    se_root = srv_root / "spicyentities"
    prefix = "releases/ss-z44m-test"
    rel_dir = se_root / prefix
    rel_dir.mkdir(parents=True, exist_ok=True)

    def _mk_part(
        pub_base: str,
        part_id: str,
        subpath: str,
        pv: dict[str, str],
        rows: int,
    ) -> dict[str, Any]:
        fpath = rel_dir / subpath
        raw = fpath.read_bytes()
        rel_path = f"{prefix}/{subpath}"
        return {
            "partId": part_id,
            "partitionValues": pv,
            "path": rel_path,
            "url": f"{pub_base}/{rel_path}",
            "sha256": sha256(raw).hexdigest(),
            "bytes": len(raw),
            "rows": rows,
            "rowGroups": 1,
        }

    with _serve_root_with_range(srv_root) as (origin, seen_log):
        def _req_paths() -> set[str]:
            return {path for _, path, _, _ in seen_log}
        pub_base = f"{origin.rstrip('/')}/spicyentities"
        for sub in (
            "entity_resolution/entity_kind=organization",
            "entity_resolution/entity_kind=person",
            "entity_resolution/entity_kind=gov_unit",
            "organizations/org_kind=sec_registrant",
            "organizations/org_kind=state_registered_entity",
            "organizations/org_kind=sam_registrant",
            "organization_crosswalk/org_kind=sec_registrant",
            "organization_crosswalk/org_kind=state_registered_entity",
            "entity_identifiers/entity_kind=organization",
            "entity_identifiers/entity_kind=person",
            "entity_labels/entity_kind=organization",
            "entity_labels/entity_kind=person",
            "projected_relationships/relationship_type=lobbies_for",
            "projected_relationships/relationship_type=granted_to",
            "projected_relationships/relationship_type=excluded_by_agency",
            "projected_relationships/relationship_type=gleif_direct_parent",
            "relationship_episodes/relationship_type=lobbies_for",
            "relationship_episodes/relationship_type=granted_to",
            "relationship_episodes/relationship_type=excluded_by_agency",
            "relationship_episodes/relationship_type=gleif_direct_parent",
        ):
            (rel_dir / sub).mkdir(parents=True, exist_ok=True)

        rel_cols = (
            "relationship_key, as_of, relationship_type, "
            "subject_kind, subject_system, subject_identifier, subject_entity_id, "
            "object_kind, object_system, object_identifier, object_entity_id, "
            "role_detail, valid_from, valid_through, is_current, assumed_open, "
            "asserted_by, episode_count, conflict, audience"
        )
        ep_cols = "relationship_key, relationship_type, evidence_locator, audience"

        with duckdb.connect() as con:
            # Partitioned entity_resolution (org, person, gov_unit)
            con.execute(
                f"""
                COPY (
                    SELECT * FROM (VALUES
                        ('org:aep1'::VARCHAR, 'organization'::VARCHAR, 'active'::VARCHAR, 'current'::VARCHAR, 'org:aep1'::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, 'publishable'::VARCHAR, DATE '2026-12-23'),
                        ('org:peer1'::VARCHAR, 'organization'::VARCHAR, 'active'::VARCHAR, 'current'::VARCHAR, 'org:peer1'::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, 'publishable'::VARCHAR, DATE '2026-12-23')
                    ) AS t(entity_id, entity_kind, status, resolution_status, current_entity_id, successor_entity_ids, current_successor_entity_ids, audience, as_of)
                ) TO '{rel_dir / "entity_resolution/entity_kind=organization/part-00.parquet"}' (FORMAT PARQUET)
                """
            )
            con.execute(
                f"""
                COPY (
                    SELECT 'person:p1'::VARCHAR AS entity_id, 'person'::VARCHAR AS entity_kind,
                           'active'::VARCHAR AS status, 'current'::VARCHAR AS resolution_status,
                           'person:p1'::VARCHAR AS current_entity_id, NULL::VARCHAR AS successor_entity_ids,
                           NULL::VARCHAR AS current_successor_entity_ids, 'publishable'::VARCHAR AS audience,
                           DATE '2026-12-23' AS as_of
                ) TO '{rel_dir / "entity_resolution/entity_kind=person/part-00.parquet"}' (FORMAT PARQUET)
                """
            )
            con.execute(
                f"""
                COPY (
                    SELECT 'gov_unit:epa'::VARCHAR AS entity_id, 'gov_unit'::VARCHAR AS entity_kind,
                           'active'::VARCHAR AS status, 'current'::VARCHAR AS resolution_status,
                           'gov_unit:epa'::VARCHAR AS current_entity_id, NULL::VARCHAR AS successor_entity_ids,
                           NULL::VARCHAR AS current_successor_entity_ids, 'publishable'::VARCHAR AS audience,
                           DATE '2026-12-23' AS as_of
                ) TO '{rel_dir / "entity_resolution/entity_kind=gov_unit/part-00.parquet"}' (FORMAT PARQUET)
                """
            )

            # Partitioned organizations (sec_registrant, state_registered_entity, sam_registrant)
            con.execute(
                f"""
                COPY (
                    SELECT * FROM (VALUES
                        ('org:aep1'::VARCHAR, 'Alpha Electric Corp'::VARCHAR, 'sec_registrant'::VARCHAR, NULL::VARCHAR, 'OH'::VARCHAR, 'US'::VARCHAR, 'active'::VARCHAR, 'publishable'::VARCHAR),
                        ('org:peer1'::VARCHAR, 'Peer Holdings Inc'::VARCHAR, 'sec_registrant'::VARCHAR, NULL::VARCHAR, 'DE'::VARCHAR, 'US'::VARCHAR, 'active'::VARCHAR, 'publishable'::VARCHAR)
                    ) AS t(org_id, canonical_name, org_kind, parent_org_id, state, country, status, audience)
                ) TO '{rel_dir / "organizations/org_kind=sec_registrant/part-00.parquet"}' (FORMAT PARQUET)
                """
            )
            con.execute(
                f"""
                COPY (
                    SELECT 'org:other1'::VARCHAR AS org_id, 'Unrelated State LLC'::VARCHAR AS canonical_name,
                           'state_registered_entity'::VARCHAR AS org_kind, NULL::VARCHAR AS parent_org_id,
                           'TX'::VARCHAR AS state, 'US'::VARCHAR AS country, 'active'::VARCHAR AS status,
                           'publishable'::VARCHAR AS audience
                ) TO '{rel_dir / "organizations/org_kind=state_registered_entity/part-00.parquet"}' (FORMAT PARQUET)
                """
            )
            con.execute(
                f"""
                COPY (
                    SELECT 'org:other2'::VARCHAR AS org_id, 'Unrelated SAM Co'::VARCHAR AS canonical_name,
                           'sam_registrant'::VARCHAR AS org_kind, NULL::VARCHAR AS parent_org_id,
                           'VA'::VARCHAR AS state, 'US'::VARCHAR AS country, 'active'::VARCHAR AS status,
                           'publishable'::VARCHAR AS audience
                ) TO '{rel_dir / "organizations/org_kind=sam_registrant/part-00.parquet"}' (FORMAT PARQUET)
                """
            )

            # Partitioned organization_crosswalk
            con.execute(
                f"""
                COPY (
                    SELECT 'org:aep1'::VARCHAR AS org_id, '0000004904'::VARCHAR AS sec_cik,
                           NULL::VARCHAR AS uei, 'publishable'::VARCHAR AS audience
                ) TO '{rel_dir / "organization_crosswalk/org_kind=sec_registrant/part-00.parquet"}' (FORMAT PARQUET)
                """
            )
            con.execute(
                f"""
                COPY (
                    SELECT 'org:other1'::VARCHAR AS org_id, NULL::VARCHAR AS sec_cik,
                           'UEIOTHER'::VARCHAR AS uei, 'publishable'::VARCHAR AS audience
                ) TO '{rel_dir / "organization_crosswalk/org_kind=state_registered_entity/part-00.parquet"}' (FORMAT PARQUET)
                """
            )

            # Cross-kind tables (must NOT be downloaded/read for org:aep1!)
            con.execute(
                f"""
                COPY (
                    SELECT 'person:p1'::VARCHAR AS person_id, 'Alice Person'::VARCHAR AS canonical_name,
                           'alice person'::VARCHAR AS normalized_name, 1975::INT AS birth_year,
                           'lobbyist'::VARCHAR AS primary_role, 'active'::VARCHAR AS status,
                           'publishable'::VARCHAR AS audience
                ) TO '{rel_dir / "people.parquet"}' (FORMAT PARQUET)
                """
            )
            con.execute(
                f"""
                COPY (
                    SELECT 'person:p1'::VARCHAR AS person_id, 'B000001'::VARCHAR AS bioguide_id,
                           'publishable'::VARCHAR AS audience
                ) TO '{rel_dir / "person_crosswalk.parquet"}' (FORMAT PARQUET)
                """
            )
            con.execute(
                f"""
                COPY (
                    SELECT 'gov_unit:epa'::VARCHAR AS gov_unit_id, 'EPA'::VARCHAR AS canonical_name,
                           'federal_agency'::VARCHAR AS unit_kind, NULL::VARCHAR AS parent_gov_unit_id,
                           NULL::DATE AS valid_from, NULL::DATE AS valid_through,
                           'publishable'::VARCHAR AS audience
                ) TO '{rel_dir / "government_units.parquet"}' (FORMAT PARQUET)
                """
            )
            con.execute(
                f"""
                COPY (
                    SELECT 'organization'::VARCHAR AS entity_kind, 'org:old_aep'::VARCHAR AS superseded_id,
                           'org:aep1'::VARCHAR AS current_id, 'publishable'::VARCHAR AS audience
                ) TO '{rel_dir / "entity_redirects.parquet"}' (FORMAT PARQUET)
                """
            )
            con.execute(
                f"""
                COPY (
                    SELECT 'organization'::VARCHAR AS entity_kind, 'sec'::VARCHAR AS source_system,
                           '0000004904'::VARCHAR AS source_identifier, NULL::VARCHAR AS person_id,
                           'org:aep1'::VARCHAR AS org_id, TRUE::BOOLEAN AS is_primary,
                           DATE '2020-01-01' AS valid_from, NULL::DATE AS valid_through,
                           'publishable'::VARCHAR AS audience
                ) TO '{rel_dir / "entity_identifiers/entity_kind=organization/part-00.parquet"}' (FORMAT PARQUET)
                """
            )
            con.execute(
                f"""
                COPY (
                    SELECT 'person'::VARCHAR AS entity_kind, 'bioguide'::VARCHAR AS source_system,
                           'B000001'::VARCHAR AS source_identifier, 'person:p1'::VARCHAR AS person_id,
                           NULL::VARCHAR AS org_id, TRUE::BOOLEAN AS is_primary,
                           DATE '2020-01-01' AS valid_from, NULL::DATE AS valid_through,
                           'publishable'::VARCHAR AS audience
                ) TO '{rel_dir / "entity_identifiers/entity_kind=person/part-00.parquet"}' (FORMAT PARQUET)
                """
            )
            con.execute(
                f"""
                COPY (
                    SELECT 'org:aep1'::VARCHAR AS entity_id, 'canonical'::VARCHAR AS label_kind,
                           'Alpha Electric Corp'::VARCHAR AS label, 1::INT AS tenure,
                           DATE '2020-01-01' AS valid_from, NULL::DATE AS valid_through,
                           'publishable'::VARCHAR AS audience
                ) TO '{rel_dir / "entity_labels/entity_kind=organization/part-00.parquet"}' (FORMAT PARQUET)
                """
            )
            con.execute(
                f"""
                COPY (
                    SELECT 'person:p1'::VARCHAR AS entity_id, 'alias'::VARCHAR AS label_kind,
                           'A. Person'::VARCHAR AS label, 1::INT AS tenure,
                           DATE '2020-01-01' AS valid_from, NULL::DATE AS valid_through,
                           'publishable'::VARCHAR AS audience
                ) TO '{rel_dir / "entity_labels/entity_kind=person/part-00.parquet"}' (FORMAT PARQUET)
                """
            )

            # Relationships:
            # - lobbies_for has 1 self-loop on org:aep1 (intentionally OMITTED from graph_topology, mirroring seed-v73!)
            #   AND 1 non-self-loop edge to org:peer1.
            # - granted_to, excluded_by_agency, gleif_direct_parent belong ONLY to other entities (must be pruned!).
            con.execute(
                f"""
                COPY (
                    SELECT * FROM (VALUES
                        ('k_lob_self'::VARCHAR, DATE '2026-12-23', 'lobbies_for'::VARCHAR,
                         'organization'::VARCHAR, 'sec'::VARCHAR, '0000004904'::VARCHAR, 'org:aep1'::VARCHAR,
                         'organization'::VARCHAR, 'sec'::VARCHAR, '0000004904'::VARCHAR, 'org:aep1'::VARCHAR,
                         'Self-lobbying'::VARCHAR, DATE '2024-01-01', NULL::DATE, TRUE::BOOLEAN, FALSE::BOOLEAN, 'lda:f'::VARCHAR, 1::BIGINT, FALSE::BOOLEAN, 'publishable'::VARCHAR),
                        ('k_lob_peer'::VARCHAR, DATE '2026-12-23', 'lobbies_for'::VARCHAR,
                         'organization'::VARCHAR, 'sec'::VARCHAR, '0000004904'::VARCHAR, 'org:aep1'::VARCHAR,
                         'organization'::VARCHAR, 'sec'::VARCHAR, '0000009999'::VARCHAR, 'org:peer1'::VARCHAR,
                         'Lobbies for peer'::VARCHAR, DATE '2024-01-01', NULL::DATE, TRUE::BOOLEAN, FALSE::BOOLEAN, 'lda:f'::VARCHAR, 1::BIGINT, FALSE::BOOLEAN, 'publishable'::VARCHAR)
                    ) AS t({rel_cols})
                ) TO '{rel_dir / "projected_relationships/relationship_type=lobbies_for/part-00.parquet"}' (FORMAT PARQUET)
                """
            )
            for rt, rk, s_id, o_id, loc in (
                ("granted_to", "k_grant_other", "org:other1", "org:other2", "usa:g:1"),
                ("excluded_by_agency", "k_sanc_other", "org:other1", "gov_unit:epa", "sam:e:1"),
                ("gleif_direct_parent", "k_own_other", "org:other1", "org:other2", "gleif:r:1"),
            ):
                con.execute(
                    f"""
                    COPY (
                        SELECT '{rk}'::VARCHAR AS relationship_key, DATE '2026-12-23' AS as_of,
                               '{rt}'::VARCHAR AS relationship_type,
                               'organization'::VARCHAR AS subject_kind, 'sec'::VARCHAR AS subject_system,
                               'X'::VARCHAR AS subject_identifier, '{s_id}'::VARCHAR AS subject_entity_id,
                               'organization'::VARCHAR AS object_kind, 'sec'::VARCHAR AS object_system,
                               'Y'::VARCHAR AS object_identifier, '{o_id}'::VARCHAR AS object_entity_id,
                               'Detail'::VARCHAR AS role_detail, DATE '2024-01-01' AS valid_from,
                               NULL::DATE AS valid_through, TRUE::BOOLEAN AS is_current,
                               FALSE::BOOLEAN AS assumed_open, 'src'::VARCHAR AS asserted_by,
                               1::BIGINT AS episode_count, FALSE::BOOLEAN AS conflict,
                               'publishable'::VARCHAR AS audience
                    ) TO '{rel_dir / f"projected_relationships/relationship_type={rt}/part-00.parquet"}' (FORMAT PARQUET)
                    """
                )
                con.execute(
                    f"COPY (SELECT '{rk}'::VARCHAR AS relationship_key, '{rt}'::VARCHAR AS relationship_type, "
                    f"'{loc}'::VARCHAR AS evidence_locator, 'publishable'::VARCHAR AS audience) "
                    f"TO '{rel_dir / f'relationship_episodes/relationship_type={rt}/part-00.parquet'}' (FORMAT PARQUET)"
                )
            con.execute(
                f"""
                COPY (
                    SELECT * FROM (VALUES
                        ('k_lob_self', 'lobbies_for', 'lda:self:2024', 'publishable'),
                        ('k_lob_peer', 'lobbies_for', 'lda:peer:2024', 'publishable')
                    ) AS t({ep_cols})
                ) TO '{rel_dir / "relationship_episodes/relationship_type=lobbies_for/part-00.parquet"}' (FORMAT PARQUET)
                """
            )

            # Graph artifacts: ONLY 4 edges (omitting lobbies_for self-loop, exactly matching seed-v73!)
            # Vocab: 0=excluded_by_agency, 1=gleif_direct_parent, 2=granted_to, 3=lobbies_for
            vocab_json = json.dumps(["excluded_by_agency", "gleif_direct_parent", "granted_to", "lobbies_for"])
            con.execute(
                f"""
                COPY (
                    SELECT * FROM (VALUES
                        (0::INT, 'org:aep1'::VARCHAR, 1::TINYINT, 1::INT, 1::INT, 'Alpha Electric Corp'::VARCHAR),
                        (1::INT, 'org:peer1'::VARCHAR, 1::TINYINT, 1::INT, 1::INT, 'Peer Holdings Inc'::VARCHAR),
                        (2::INT, 'org:other1'::VARCHAR, 1::TINYINT, 3::INT, 3::INT, 'Unrelated State LLC'::VARCHAR),
                        (3::INT, 'org:other2'::VARCHAR, 1::TINYINT, 2::INT, 2::INT, 'Unrelated SAM Co'::VARCHAR),
                        (4::INT, 'gov_unit:epa'::VARCHAR, 2::TINYINT, 1::INT, 1::INT, 'EPA'::VARCHAR)
                    ) AS t(node_idx, entity_id, entity_kind, link_degree, strict_degree, canonical_name)
                ) TO '{rel_dir / "graph_nodes.parquet"}' (FORMAT PARQUET)
                """
            )
            con.execute(
                f"""
                COPY (
                    SELECT * FROM (VALUES
                        (0::INT, 0::INT, 1::INT, 3::SMALLINT, {FLAG_STRICT}::UTINYINT, 1::INT),
                        (1::INT, 2::INT, 3::INT, 2::SMALLINT, {FLAG_STRICT}::UTINYINT, 1::INT),
                        (2::INT, 2::INT, 4::INT, 0::SMALLINT, {FLAG_STRICT}::UTINYINT, 1::INT),
                        (3::INT, 2::INT, 3::INT, 1::SMALLINT, {FLAG_STRICT}::UTINYINT, 1::INT)
                    ) AS t(edge_idx, src_idx, dst_idx, rel_type_id, flags, episode_count)
                ) TO '{rel_dir / "graph_topology.parquet"}' (
                    FORMAT PARQUET,
                    KV_METADATA {{'spicyentities.rel_type_vocab': '{vocab_json}'}}
                )
                """
            )

        def _table_multi(tname: str, pkey: str, entries: list[tuple[str, str, int]]) -> dict[str, Any]:
            parts = [
                _mk_part(pub_base, f"{pkey}={pv}", f"{tname}/{pkey}={pv}/part-00.parquet", {pkey: pv}, rows)
                for pv, _, rows in entries
            ]
            return {
                "audience": "publishable",
                "rows": sum(p["rows"] for p in parts),
                "bytes": sum(p["bytes"] for p in parts),
                "partitionKeys": [pkey],
                "parts": parts,
            }

        def _table_single(subpath: str, rows: int) -> dict[str, Any]:
            part = _mk_part(pub_base, "single", subpath, {}, rows)
            return {
                "audience": "publishable",
                "rows": rows,
                "bytes": part["bytes"],
                "partitionKeys": [],
                "path": part["path"],
                "url": part["url"],
                "sha256": part["sha256"],
                "parts": [part],
            }

        def _gpin(subpath: str, rows: int) -> dict[str, Any]:
            raw = (rel_dir / subpath).read_bytes()
            rel_path = f"{prefix}/{subpath}"
            return {
                "path": rel_path,
                "url": f"{pub_base}/{rel_path}",
                "sha256": sha256(raw).hexdigest(),
                "bytes": len(raw),
                "rows": rows,
            }

        release_id = "urn:spicyentities:release:ss-z44m-test"
        pub_doc = {
            "schemaVersion": "spicyentities.publication.v2",
            "releaseId": release_id,
            "lockSha256": "7" * 64,
            "publishedAt": "2026-12-23T00:00:00Z",
            "baseUrl": pub_base,
            "prefix": prefix,
            "privacyAudit": {"passed": True, "internalRowsDropped": 1},
            "tables": {
                "entity_resolution": _table_multi(
                    "entity_resolution",
                    "entity_kind",
                    [("organization", "", 2), ("person", "", 1), ("gov_unit", "", 1)],
                ),
                "organizations": _table_multi(
                    "organizations",
                    "org_kind",
                    [
                        ("sec_registrant", "", 2),
                        ("state_registered_entity", "", 1),
                        ("sam_registrant", "", 1),
                    ],
                ),
                "organization_crosswalk": _table_multi(
                    "organization_crosswalk",
                    "org_kind",
                    [("sec_registrant", "", 1), ("state_registered_entity", "", 1)],
                ),
                "people": _table_single("people.parquet", 1),
                "person_crosswalk": _table_single("person_crosswalk.parquet", 1),
                "government_units": _table_single("government_units.parquet", 1),
                "entity_redirects": _table_single("entity_redirects.parquet", 1),
                "entity_identifiers": _table_multi(
                    "entity_identifiers",
                    "entity_kind",
                    [("organization", "", 1), ("person", "", 1)],
                ),
                "entity_labels": _table_multi(
                    "entity_labels",
                    "entity_kind",
                    [("organization", "", 1), ("person", "", 1)],
                ),
                "projected_relationships": _table_multi(
                    "projected_relationships",
                    "relationship_type",
                    [
                        ("lobbies_for", "", 2),
                        ("granted_to", "", 1),
                        ("excluded_by_agency", "", 1),
                        ("gleif_direct_parent", "", 1),
                    ],
                ),
                "relationship_episodes": _table_multi(
                    "relationship_episodes",
                    "relationship_type",
                    [
                        ("lobbies_for", "", 2),
                        ("granted_to", "", 1),
                        ("excluded_by_agency", "", 1),
                        ("gleif_direct_parent", "", 1),
                    ],
                ),
            },
            "graphArtifacts": {
                "audience": "publishable",
                "nodes": _gpin("graph_nodes.parquet", 5),
                "topology": _gpin("graph_topology.parquet", 4),
            },
        }
        pub_path = se_root / "publication.v2.json"
        pub_path.write_bytes(json.dumps(pub_doc, indent=2).encode("utf-8"))
        ptr = f"{pub_base}/publication.v2.json"

        # 1. Baseline unpruned dossier (no resolver, no HTTP Range, no graph artifacts)
        seen_log.clear()
        pub_full = remote.load_spicyentities_publication(pointer_url=ptr)
        # Build a baseline copy without graphArtifacts to guarantee full unpruned table download
        pub_no_graph = remote.SpicyEntitiesPublication(
            pointer_url=pub_full.pointer_url,
            base_url=pub_full.base_url,
            prefix=pub_full.prefix,
            release_id=pub_full.release_id,
            lock_sha256=pub_full.lock_sha256,
            published_at=pub_full.published_at,
            statutory_notice=pub_full.statutory_notice,
            privacy_audit=dict(pub_full.privacy_audit),
            tables=dict(pub_full.tables),
            fetched_at=pub_full.fetched_at,
            schema_version=pub_full.schema_version,
            graph_artifacts=None,
            derived_tables=pub_full.derived_tables,
        )
        baseline = power.query_entity_dossier(
            entity_id="org:aep1",
            cache_dir=tmp_path / "cache_baseline",
            resolver=None,
            enable_http_range=False,
            _publication=pub_no_graph,
        )
        baseline_paths = _req_paths()
        assert any("org_kind=state_registered_entity" in p for p in baseline_paths)
        assert any("relationship_type=granted_to" in p for p in baseline_paths)

        class _FakeHostedResolver:
            def __init__(self, *, rel_id: str | None = release_id, audience: str | None = None, ready: bool = True):
                self._rel_id = rel_id
                self._audience = audience
                self._ready = ready

            def resolve(self, **kw: Any) -> dict[str, Any]:
                if not self._ready:
                    return {"status": "unavailable", "reason": "warming"}
                eid = kw.get("source_identifier")
                out: dict[str, Any] = {
                    "verdict": "MATCH",
                    "entity_id": eid,
                    "current_entity_id": eid,
                    "entity_kind": "organization",
                    "org_kind": "sec_registrant",
                }
                if self._rel_id is not None:
                    out["release_id"] = self._rel_id
                if self._audience is not None:
                    out["audience"] = self._audience
                return out

        # 2. Pruned Part A+B (cache mode, HostedResolver + graph pruning)
        seen_log.clear()
        pruned_cache = power.query_entity_dossier(
            entity_id="org:aep1",
            cache_dir=tmp_path / "cache_pruned",
            resolver=_FakeHostedResolver(),
            enable_http_range=False,
            _publication=pub_full,
        )
        pruned_paths = _req_paths()

        # Exact field-for-field dossier parity (including self-loop k_lob_self + peer k_lob_peer!)
        assert {k: v for k, v in pruned_cache.items() if k != "provenance"} == {
            k: v for k, v in baseline.items() if k != "provenance"
        }
        assert set(pruned_cache["provenance"]["tables"]) == set(baseline["provenance"]["tables"])
        lob_keys = {r["relationship_key"] for r in pruned_cache["lobbying_and_fara"]}
        assert lob_keys == {"k_lob_self", "k_lob_peer"}
        assert sorted(pruned_cache["locators"]) == ["lda:peer:2024", "lda:self:2024"]

        # Exact partition pruning checks:
        assert any("entity_resolution/entity_kind=organization/" in p for p in pruned_paths)
        assert not any("entity_resolution/entity_kind=person/" in p for p in pruned_paths)
        assert not any("entity_resolution/entity_kind=gov_unit/" in p for p in pruned_paths)
        assert any("organizations/org_kind=sec_registrant/" in p for p in pruned_paths)
        assert not any("organizations/org_kind=state_registered_entity/" in p for p in pruned_paths)
        assert not any("organizations/org_kind=sam_registrant/" in p for p in pruned_paths)
        assert any("organization_crosswalk/org_kind=sec_registrant/" in p for p in pruned_paths)
        assert not any("organization_crosswalk/org_kind=state_registered_entity/" in p for p in pruned_paths)
        assert not any("/people.parquet" in p for p in pruned_paths)
        assert not any("/person_crosswalk.parquet" in p for p in pruned_paths)
        assert not any("/government_units.parquet" in p for p in pruned_paths)
        assert any("projected_relationships/relationship_type=lobbies_for/" in p for p in pruned_paths)
        assert not any("projected_relationships/relationship_type=granted_to/" in p for p in pruned_paths)
        assert not any("projected_relationships/relationship_type=excluded_by_agency/" in p for p in pruned_paths)
        assert not any("projected_relationships/relationship_type=gleif_direct_parent/" in p for p in pruned_paths)
        assert not any("relationship_episodes/relationship_type=granted_to/" in p for p in pruned_paths)
        assert len(pruned_paths) < len(baseline_paths)

        # 3. Pruned Part A+B + real 206 Partial Content HTTP Range mode (0 bytes cached to disk, fast, identical!)
        import time

        seen_log.clear()
        range_cache_dir = tmp_path / "cache_range"
        t0 = time.monotonic()
        pruned_range = power.query_entity_dossier(
            entity_id="org:aep1",
            cache_dir=range_cache_dir,
            resolver=_FakeHostedResolver(),
            enable_http_range=True,
            allow_loopback_http=True,
            _publication=pub_full,
        )
        range_elapsed = time.monotonic() - t0
        assert {k: v for k, v in pruned_range.items() if k != "provenance"} == {
            k: v for k, v in baseline.items() if k != "provenance"
        }
        assert not range_cache_dir.exists() or list(range_cache_dir.rglob("*.parquet")) == []
        range_paths = _req_paths()
        assert not any("organizations/org_kind=state_registered_entity/" in p for p in range_paths)
        assert not any("projected_relationships/relationship_type=granted_to/" in p for p in range_paths)
        assert not any("/people.parquet" in p for p in range_paths)
        assert any(method == "HEAD" and status == 200 for method, _, status, _ in seen_log)
        assert any(method == "GET" and status == 206 for method, _, status, _ in seen_log)
        assert not any(status == 501 for _, _, status, _ in seen_log)
        assert range_elapsed < 15.0

        # 3b. Isolated entity absent from graph_nodes returns mismatched only (never scans granted_to!)
        assert power._discover_rel_types_via_graph(
            pub_full,
            "org:isolated_not_in_graph",
            cache_dir=range_cache_dir,
            use_range=True,
            allow_loopback_http=True,
        ) == frozenset({"lobbies_for"})

        # 3c. clear_spicyentities_remote_cache() clears _graph_mismatch_cache
        assert power._graph_mismatch_cache
        remote.clear_spicyentities_remote_cache()
        assert not power._graph_mismatch_cache

        # 4. Warming / mismatched / missing / blank release_id resolver safely falls back to full scan
        for bad_rel_id in (None, "", "   ", "urn:spicyentities:release:stale"):
            assert not power._resolver_matches_publication({"release_id": bad_rel_id}, pub_full)
        for fallback_resolver in (
            _FakeHostedResolver(ready=False),
            _FakeHostedResolver(rel_id="urn:spicyentities:release:stale"),
            _FakeHostedResolver(rel_id=None),
            _FakeHostedResolver(rel_id="   "),
        ):
            fb_doc = power.query_entity_dossier(
                entity_id="org:aep1",
                cache_dir=tmp_path / "cache_fallback",
                resolver=fallback_resolver,
                enable_http_range=False,
                _publication=pub_full,
            )
            assert {k: v for k, v in fb_doc.items() if k != "provenance"} == {
                k: v for k, v in baseline.items() if k != "provenance"
            }

        # 5. SPICYENTITIES_DISABLE_HTTP_RANGE=1 disables Range cleanly
        monkeypatch.setenv("SPICYENTITIES_DISABLE_HTTP_RANGE", "1")
        assert remote.http_range_enabled(pub_full, enable_http_range=True, allow_loopback_http=True) is False
        monkeypatch.delenv("SPICYENTITIES_DISABLE_HTTP_RANGE")

        # 5b. _validate_range_parquet_url negative controls (globs, control chars, origin, scheme)
        for bad_url in (
            "https://data.spicygov.ai/releases/r1/a*.parquet",
            "https://data.spicygov.ai/releases/r1/a?.parquet",
            "https://data.spicygov.ai/releases/r1/a[0].parquet",
            "https://data.spicygov.ai/releases/r1/a\x01.parquet",
            "https://data.spicygov.ai/releases/r1/a\x7f.parquet",
            "https://data.spicygov.ai/releases/r1/%2e%2e/secret.parquet",
            "https://evil.example/releases/r1/part.parquet",
            "http://127.0.0.1:9999/releases/r1/part.parquet",
        ):
            with pytest.raises(remote.SpicyEntitiesIntegrityError):
                remote._validate_range_parquet_url(bad_url, allow_loopback_http=False)

        # 5c. HTTP 302 redirect fails closed immediately inside _open_range_duckdb HEAD preflight!
        with _serve_root_with_range(
            srv_root,
            redirect_paths={f"/{prefix}/people.parquet": "https://evil.example/secret.parquet"},
        ) as (redir_origin, _):
            redir_url = f"{redir_origin}/{prefix}/people.parquet"
            with pytest.raises(remote.SpicyEntitiesIntegrityError, match="redirect"):
                with remote._open_range_duckdb((redir_url,), allow_loopback_http=True):
                    pass

        # 6. audience != 'publishable' from resolver fails closed!
        with pytest.raises(remote.SpicyEntitiesAudienceError, match="audience"):
            power.query_entity_dossier(
                entity_id="org:aep1",
                cache_dir=tmp_path / "cache_aud",
                resolver=_FakeHostedResolver(audience="internal"),
                enable_http_range=False,
                _publication=pub_full,
            )

        # 7. Non-publishable row inside entity_resolution Parquet fails closed!
        poison_er = tmp_path / "poison_er.parquet"
        with duckdb.connect() as con:
            con.execute(
                f"""
                COPY (
                    SELECT 'org:priv1'::VARCHAR AS entity_id, 'organization'::VARCHAR AS entity_kind,
                           'active'::VARCHAR AS status, 'current'::VARCHAR AS resolution_status,
                           'org:priv1'::VARCHAR AS current_entity_id, 'internal'::VARCHAR AS audience
                ) TO '{poison_er}' (FORMAT PARQUET)
                """
            )
        with pytest.raises(remote.SpicyEntitiesAudienceError, match="audience != 'publishable'"):
            remote._verify_single_parquet_publishable_audience(poison_er, "entity_resolution")

        # 8. Range read on government_unit_codes / government_unit_events missing audience fails closed!
        no_aud_gc = rel_dir / "no_aud_gc.parquet"
        no_aud_ge = rel_dir / "no_aud_ge.parquet"
        no_aud_er = rel_dir / "no_aud_er_gov.parquet"
        no_aud_gu = rel_dir / "no_aud_gu.parquet"
        with duckdb.connect() as con:
            con.execute(
                f"COPY (SELECT 'gov_unit:epa'::VARCHAR AS entity_id, 'gov_unit'::VARCHAR AS entity_kind, "
                f"'active'::VARCHAR AS status, 'current'::VARCHAR AS resolution_status, "
                f"'gov_unit:epa'::VARCHAR AS current_entity_id, 'publishable'::VARCHAR AS audience) "
                f"TO '{no_aud_er}' (FORMAT PARQUET)"
            )
            con.execute(
                f"COPY (SELECT 'gov_unit:epa'::VARCHAR AS gov_unit_id, 'EPA'::VARCHAR AS canonical_name, "
                f"'federal_agency'::VARCHAR AS unit_kind, NULL::VARCHAR AS parent_gov_unit_id, "
                f"NULL::DATE AS valid_from, NULL::DATE AS valid_through, 'publishable'::VARCHAR AS audience) "
                f"TO '{no_aud_gu}' (FORMAT PARQUET)"
            )
            con.execute(
                f"COPY (SELECT 'gov_unit:epa'::VARCHAR AS gov_unit_id, 'fr'::VARCHAR AS source_system, "
                f"'EPA'::VARCHAR AS source_identifier, NULL::DATE AS valid_from, NULL::DATE AS valid_through) "
                f"TO '{no_aud_gc}' (FORMAT PARQUET)"
            )
            con.execute(
                f"COPY (SELECT 'gov_unit:epa'::VARCHAR AS gov_unit_id, 'created'::VARCHAR AS event_kind, "
                f"DATE '1970-12-02' AS effective_on, NULL::VARCHAR AS successor_id, 'eo:1'::VARCHAR AS evidence_locator) "
                f"TO '{no_aud_ge}' (FORMAT PARQUET)"
            )
        gov_tables = dict(pub_full.tables)
        gov_tables["entity_resolution"] = remote.SpicyEntitiesTablePin(
            "entity_resolution",
            f"{prefix}/no_aud_er_gov.parquet",
            f"{pub_base}/{prefix}/no_aud_er_gov.parquet",
            sha256(no_aud_er.read_bytes()).hexdigest(),
            no_aud_er.stat().st_size,
            1,
            "publishable",
        )
        gov_tables["government_units"] = remote.SpicyEntitiesTablePin(
            "government_units",
            f"{prefix}/no_aud_gu.parquet",
            f"{pub_base}/{prefix}/no_aud_gu.parquet",
            sha256(no_aud_gu.read_bytes()).hexdigest(),
            no_aud_gu.stat().st_size,
            1,
            "publishable",
        )
        gov_tables["government_unit_codes"] = remote.SpicyEntitiesTablePin(
            "government_unit_codes",
            f"{prefix}/no_aud_gc.parquet",
            f"{pub_base}/{prefix}/no_aud_gc.parquet",
            sha256(no_aud_gc.read_bytes()).hexdigest(),
            no_aud_gc.stat().st_size,
            1,
            "publishable",
        )
        gov_tables["government_unit_events"] = remote.SpicyEntitiesTablePin(
            "government_unit_events",
            f"{prefix}/no_aud_ge.parquet",
            f"{pub_base}/{prefix}/no_aud_ge.parquet",
            sha256(no_aud_ge.read_bytes()).hexdigest(),
            no_aud_ge.stat().st_size,
            1,
            "publishable",
        )
        gov_pub = remote.SpicyEntitiesPublication(
            pointer_url=pub_full.pointer_url,
            base_url=pub_full.base_url,
            prefix=pub_full.prefix,
            release_id=pub_full.release_id,
            lock_sha256=pub_full.lock_sha256,
            published_at=pub_full.published_at,
            statutory_notice=pub_full.statutory_notice,
            privacy_audit=dict(pub_full.privacy_audit),
            tables=gov_tables,
            fetched_at=pub_full.fetched_at,
            schema_version=pub_full.schema_version,
        )
        with pytest.raises(remote.SpicyEntitiesAudienceError, match="missing required 'audience' column"):
            power.query_entity_dossier(
                entity_id="gov_unit:epa",
                cache_dir=tmp_path / "cache_gov_no_aud",
                enable_http_range=True,
                allow_loopback_http=True,
                _publication=gov_pub,
            )

        # 9. Corrupt KV JSON and forbidden predicate in Range rel_type_vocab fail closed
        for label, bad_kv, exc_cls in (
            ("corrupt_kv", "{not-json", remote.SpicyEntitiesIntegrityError),
            ("forbidden_kv", json.dumps(["campaign_contribution"]), remote.SpicyEntitiesAudienceError),
        ):
            bad_topo = rel_dir / f"{label}.parquet"
            with duckdb.connect() as con:
                con.execute(
                    f"COPY (SELECT 0::INT AS edge_idx, 0::INT AS src_idx, 1::INT AS dst_idx, "
                    f"0::SMALLINT AS rel_type_id, 97::UTINYINT AS flags, 1::INT AS episode_count) "
                    f"TO '{bad_topo}' (FORMAT PARQUET, KV_METADATA {{'spicyentities.rel_type_vocab': '{bad_kv}'}})"
                )
            assert pub_full.graph_artifacts is not None
            bad_ga = remote.SpicyEntitiesGraphArtifactsPin(
                nodes=pub_full.graph_artifacts.nodes,
                topology=remote.SpicyEntitiesTablePin(
                    "graph_topology",
                    f"{prefix}/{label}.parquet",
                    f"{pub_base}/{prefix}/{label}.parquet",
                    sha256(bad_topo.read_bytes()).hexdigest(),
                    bad_topo.stat().st_size,
                    1,
                    "publishable",
                ),
            )
            bad_pub = remote.SpicyEntitiesPublication(
                pointer_url=pub_full.pointer_url,
                base_url=pub_full.base_url,
                prefix=pub_full.prefix,
                release_id=pub_full.release_id,
                lock_sha256=pub_full.lock_sha256,
                published_at=pub_full.published_at,
                statutory_notice=pub_full.statutory_notice,
                privacy_audit=dict(pub_full.privacy_audit),
                tables=dict(pub_full.tables),
                fetched_at=pub_full.fetched_at,
                schema_version=pub_full.schema_version,
                graph_artifacts=bad_ga,
            )
            with pytest.raises(exc_cls):
                power._discover_rel_types_via_graph(
                    bad_pub,
                    "org:aep1",
                    cache_dir=tmp_path / f"cache_{label}",
                    use_range=True,
                    allow_loopback_http=True,
                )

        # 10. _validate_derived_uc_row rejects invalid control_status and self-controller
        with pytest.raises(remote.SpicyEntitiesIntegrityError, match="control_status"):
            power._validate_derived_uc_row(
                ("org:a", "org:b", "derived", "v1", 0.5, 0.8, "bogus", 1, False, False, [], ["k1"], "2026-01-01", "publishable")
            )
        with pytest.raises(remote.SpicyEntitiesIntegrityError, match="self-controller"):
            power._validate_derived_uc_row(
                ("org:a", "org:a", "derived", "v1", 0.5, 0.8, "sole_majority", 1, False, False, [], ["k1"], "2026-01-01", "publishable")
            )

        # 11. Cancelled RequestBound TimeoutError propagates instead of being swallowed
        from spicy_regs.runtime_bounds import RequestBound

        for call_fn in (
            lambda: power._probe_resolver_entity_hint(_FakeHostedResolver(), "org:aep1", pub_full),
            lambda: power._query_entity_search_via_resolver(
                resolver=_FakeHostedResolver(),
                pub=pub_full,
                cleaned_query="org:aep1",
                entity_kind=None,
                normalized_system=None,
                normalized_state=None,
                result_limit=5,
            ),
        ):
            bound = RequestBound(5.0, "expired")
            raised_in_call = False
            with pytest.raises(TimeoutError), bound.scope():
                bound.cancel()
                try:
                    call_fn()
                except TimeoutError:
                    raised_in_call = True
                    raise
            assert raised_in_call


def test_ss_dnh4_part_c_hosted_resolver_entity_search_and_fallback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """Wave A1 (ss-dnh4 Part C): hosted MCP entity_search uses hydrated Resolver v2 FTS5 with safe fallback."""
    import time

    monkeypatch.setenv("SPICYENTITIES_ALLOW_LOOPBACK_HTTP", "1")
    remote.clear_spicyentities_remote_cache()

    srv_root = tmp_path / "srv"
    with _serve_root(srv_root) as (origin, seen):
        _write_rich_v2_publication(srv_root, base_url=origin)
        ptr = _attach_wavea_artifacts(srv_root, base_url=origin, include_search_entities=True)
        se_root = srv_root / "spicyentities"
        pub_path = se_root / "publication.v2.json"
        pub_doc = json.loads(pub_path.read_text(encoding="utf-8"))
        # Mirror live seed-v73: 11 x 64 MB organization searchEntities parts (704 MB total > 128 MiB budget cap!)
        non_org_parts = [
            {
                **p,
                "partId": f"{p['partId']}/shard_bucket=00",
                "partitionValues": {**p["partitionValues"], "shard_bucket": "00"},
            }
            for p in pub_doc["searchEntities"]["parts"]
            if p["partitionValues"].get("source_id") != "organizations"
        ]
        org_template = next(
            p for p in pub_doc["searchEntities"]["parts"] if p["partitionValues"].get("source_id") == "organizations"
        )
        inflated_org_parts = [
            {
                **org_template,
                "partId": f"source_id=organizations/shard_bucket={idx:02d}",
                "partitionValues": {"source_id": "organizations", "shard_bucket": f"{idx:02d}"},
                "path": org_template["path"].replace("part-00.parquet", f"part-{idx:02d}.parquet"),
                "url": org_template["url"].replace("part-00.parquet", f"part-{idx:02d}.parquet"),
                "bytes": 64_000_000,
            }
            for idx in range(11)
        ]
        pub_doc["searchEntities"]["partitionKeys"] = ["source_id", "shard_bucket"]
        pub_doc["searchEntities"]["parts"] = [*inflated_org_parts, *non_org_parts]
        pub_doc["searchEntities"]["bytes"] = sum(p["bytes"] for p in pub_doc["searchEntities"]["parts"])
        pub_doc["searchEntities"]["rows"] = sum(p["rows"] for p in pub_doc["searchEntities"]["parts"])
        pub_bytes = json.dumps(pub_doc).encode("utf-8")
        pub_path.write_bytes(pub_bytes)
        pub_sha = sha256(pub_bytes).hexdigest()
        release_id = pub_doc["releaseId"]

        search_calls: list[dict[str, Any]] = []
        resolve_calls: list[dict[str, Any]] = []
        mode = {"state": "ready"}

        class _FakeReader:
            def __init__(self, folder: Path, *, seal_sha256: str) -> None:
                self._seal_sha256 = seal_sha256

            def search(self, **kw: Any) -> dict[str, Any]:
                search_calls.append(dict(kw))
                q = kw["query_text"].strip().lower()
                kind = kw.get("entity_kind")
                st = kw.get("state")
                if mode["state"] == "poison_audience":
                    return {
                        "release_id": release_id,
                        "as_of_date": "2026-12-23",
                        "verdict": "MATCH",
                        "ambiguous": False,
                        "result_count": 1,
                        "results": [
                            {
                                "entity_id": "org:secret",
                                "current_entity_id": "org:secret",
                                "canonical_name": "Secret Internal",
                                "entity_kind": "organization",
                                "audience": "internal",
                            }
                        ],
                    }
                if mode["state"] == "stale_release":
                    return {
                        "release_id": "urn:spicyentities:release:old",
                        "verdict": "MATCH",
                        "ambiguous": False,
                        "result_count": 1,
                        "results": [],
                    }
                if "nonexistent" in q:
                    return {
                        "release_id": release_id,
                        "as_of_date": "2026-12-23",
                        "verdict": "ABSTAIN",
                        "reason": "no_supported_match",
                        "ambiguous": False,
                        "result_count": 0,
                        "results": [],
                    }
                if "shared name" in q:
                    rows = [
                        {
                            "entity_id": "org:dup1",
                            "current_entity_id": "org:dup1",
                            "canonical_name": "Shared Name Corp",
                            "entity_kind": "organization",
                            "org_kind": "state_registered_entity",
                            "state": "DE",
                            "entity_status": "active",
                            "match_stage": "exact",
                            "raw_bm25": None,
                            "authority_rank": 1.2,
                            "combined_score": 0.3,
                        },
                        {
                            "entity_id": "org:dup2",
                            "current_entity_id": "org:dup2",
                            "canonical_name": "Shared Name Corp",
                            "entity_kind": "organization",
                            "org_kind": "state_registered_entity",
                            "state": "NY",
                            "entity_status": "active",
                            "match_stage": "exact",
                            "raw_bm25": None,
                            "authority_rank": 1.0,
                            "combined_score": 0.25,
                        },
                    ]
                    if st is not None:
                        rows = [r for r in rows if r["state"] == st.upper()]
                    return {
                        "release_id": release_id,
                        "as_of_date": "2026-12-23",
                        "verdict": "AMBIGUOUS" if len(rows) >= 2 else ("MATCH" if rows else "ABSTAIN"),
                        "ambiguous": len(rows) >= 2,
                        "result_count": len(rows),
                        "results": rows[: kw["limit"]],
                    }
                if kind == "person":
                    if "lobbyist" in q and "alice" not in q:
                        # Real Resolver.search() rejects surname-only person queries!
                        return {
                            "release_id": release_id,
                            "as_of_date": "2026-12-23",
                            "verdict": "ABSTAIN",
                            "reason": "no_supported_match",
                            "ambiguous": False,
                            "result_count": 0,
                            "results": [],
                        }
                    return {
                        "release_id": release_id,
                        "as_of_date": "2026-12-23",
                        "verdict": "MATCH",
                        "ambiguous": False,
                        "result_count": 1,
                        "results": [
                            {
                                "entity_id": "person:p1",
                                "current_entity_id": "person:p1",
                                "canonical_name": "Alice Lobbyist",
                                "entity_kind": "person",
                                "role": "lobbyist",
                                "state": None,
                                "entity_status": "active",
                                "match_stage": "exact",
                            }
                        ],
                    }
                if kind == "gov_unit":
                    if q != "environmental protection agency":
                        # Real Resolver.search() only matches exact normalized gov_unit labels!
                        return {
                            "release_id": release_id,
                            "as_of_date": "2026-12-23",
                            "verdict": "ABSTAIN",
                            "reason": "no_supported_match",
                            "ambiguous": False,
                            "result_count": 0,
                            "results": [],
                        }
                    return {
                        "release_id": release_id,
                        "as_of_date": "2026-12-23",
                        "verdict": "MATCH",
                        "ambiguous": False,
                        "result_count": 1,
                        "results": [
                            {
                                "entity_id": "gov_unit:us_epa",
                                "current_entity_id": "gov_unit:us_epa",
                                "canonical_name": "Environmental Protection Agency",
                                "entity_kind": "gov_unit",
                                "unit_kind": "federal_agency",
                                "state": None,
                                "entity_status": "active",
                                "match_stage": "exact",
                            }
                        ],
                    }
                rows = [
                    {
                        "entity_id": "org:sub1",
                        "current_entity_id": "org:sub1",
                        "canonical_name": "Acme Operating Sub LLC",
                        "entity_kind": "organization",
                        "org_kind": "sam_registrant",
                        "state": "DE",
                        "entity_status": "active",
                        "match_stage": "bm25_and",
                        "raw_bm25": -4.2,
                        "authority_rank": 1.8,
                        "combined_score": 4.65,
                    }
                ]
                if st is not None:
                    rows = [r for r in rows if r["state"] == st.upper()]
                return {
                    "release_id": release_id,
                    "as_of_date": "2026-12-23",
                    "verdict": "MATCH" if rows else "ABSTAIN",
                    "ambiguous": False,
                    "result_count": len(rows),
                    "results": rows,
                }

            def resolve(self, **kw: Any) -> dict[str, Any]:
                resolve_calls.append(dict(kw))
                lim = kw.get("limit", 5)
                if not isinstance(lim, int) or isinstance(lim, bool) or not 1 <= lim <= 25:
                    raise ValueError("Invalid entity_kind or limit")
                ssys = kw.get("source_system")
                sid = kw.get("source_identifier")
                if ssys == "entity_id" and sid == "org:sub1":
                    return {
                        "release_id": release_id,
                        "as_of_date": "2026-12-23",
                        "verdict": "MATCH",
                        "entity_id": "org:sub1",
                        "current_entity_id": "org:sub1",
                        "canonical_name": "Acme Operating Sub LLC",
                        "entity_kind": "organization",
                        "org_kind": "sam_registrant",
                        "state": "DE",
                        "entity_status": "active",
                    }
                if ssys == "entity_id" and sid == "org:old_sub":
                    # Mirror real Resolver._lookup(): non-hydrated redirect returns old owner name!
                    return {
                        "release_id": release_id,
                        "as_of_date": "2026-12-23",
                        "verdict": "MATCH",
                        "entity_id": "org:old_sub",
                        "current_entity_id": "org:sub1",
                        "canonical_name": "OLD SUPERSEDED NAME",
                        "entity_kind": "organization",
                        "org_kind": "sam_registrant",
                        "state": "TX",
                        "entity_status": "merged",
                    }
                if ssys == "nppes" and sid == "1234567890":
                    return {
                        "release_id": release_id,
                        "as_of_date": "2026-12-23",
                        "verdict": "MATCH",
                        "entity_id": "person:p1",
                        "current_entity_id": "person:p1",
                        "canonical_name": "Alice Lobbyist",
                        "entity_kind": "person",
                        "role": "lobbyist",
                        "state": None,
                        "entity_status": "active",
                    }
                if ssys == "uei" and sid == "MANY0001":
                    return {
                        "release_id": release_id,
                        "as_of_date": "2026-12-23",
                        "verdict": "AMBIGUOUS",
                        "entity_id": None,
                        "candidate_count": 30,
                        "candidates": [],
                    }
                return {"release_id": release_id, "as_of_date": "2026-12-23", "verdict": "ABSTAIN", "entity_id": None}

        database = b"fake-resolver-v2-db"
        seal_bytes = json.dumps(
            {
                "format": "test",
                "runtime": ["approved"],
                "privacy": "publishable",
                "releaseId": release_id,
                "publicationSha256": pub_sha,
                "sha256": sha256(database).hexdigest(),
                "bytes": len(database),
            }
        ).encode("utf-8")
        seal_sha = sha256(seal_bytes).hexdigest()

        # Wire HostedResolver through the real MCP server tool registration
        holder: dict[str, Any] = {}
        orig_hr = remote.HostedResolver

        class _DirectHostedResolver(orig_hr):
            def __init__(self, p_sha: str, s_sha: str) -> None:
                self.publication_sha256 = p_sha
                self.seal_sha256 = s_sha
                self._storage = None
                self._state = (_FakeReader(tmp_path, seal_sha256=s_sha), None)
                holder["hr"] = self

        monkeypatch.setenv("SPICYENTITIES_PUBLICATION_URL", ptr)
        monkeypatch.setenv("SPICYENTITIES_RESOLVER_PUBLICATION_SHA256", pub_sha)
        monkeypatch.setenv("SPICYENTITIES_RESOLVER_SEAL_SHA256", seal_sha)
        monkeypatch.setattr(remote, "HostedResolver", _DirectHostedResolver)
        srv = server.build_server()

        # 1. Organization search bypasses 700 MB Parquet cap, returns sub-ms with 0 shard fetches!
        warm_pub = remote.load_spicyentities_publication(pointer_url=ptr)
        seen.clear()
        org_res = _call_mcp_dict(
            srv,
            "entity_search",
            {"query": "Acme Operating", "entity_kind": "organization", "state": "DE", "limit": 5},
        )
        t0 = time.monotonic()
        direct_res = power.query_entity_search(
            query="Acme Operating",
            entity_kind="organization",
            state="DE",
            limit=5,
            resolver=holder["hr"],
            _publication=warm_pub,
        )
        elapsed_ms = (time.monotonic() - t0) * 1000
        assert org_res["status"] == "ok"
        assert org_res["search_backend"] == "resolver_v2_sqlite"
        assert org_res["verdict"] == "MATCH"
        assert org_res["ambiguous"] is False
        assert org_res["count"] == 1
        assert org_res["results"][0]["entity_id"] == "org:sub1"
        assert org_res["results"][0]["state"] == "DE"
        assert org_res["results"][0]["match_basis"] == "fts5:bm25_and"
        assert org_res["provenance"]["resolver_v2"]["seal_sha256"] == seal_sha
        assert direct_res["search_backend"] == "resolver_v2_sqlite"
        assert not any(".parquet" in p for p, _ in seen)
        assert elapsed_ms < 10.0

        # 2. State filter withholding exact org yields ABSTAIN (0 results)
        ny_res = _call_mcp_dict(
            srv,
            "entity_search",
            {"query": "Acme Operating", "entity_kind": "organization", "state": "NY"},
        )
        assert ny_res["search_backend"] == "resolver_v2_sqlite"
        assert ny_res["verdict"] == "ABSTAIN" and ny_res["count"] == 0

        # 3. Unfiltered, person (full name), and gov_unit (exact label) all route through Resolver v2
        for kind, q_str, expected_id in (
            (None, "Target", "org:sub1"),
            ("person", "Alice Lobbyist", "person:p1"),
            ("gov_unit", "Environmental Protection Agency", "gov_unit:us_epa"),
        ):
            args: dict[str, Any] = {"query": q_str, "limit": 5}
            if kind is not None:
                args["entity_kind"] = kind
            res_k = _call_mcp_dict(srv, "entity_search", args)
            assert res_k["search_backend"] == "resolver_v2_sqlite"
            assert res_k["results"][0]["entity_id"] == expected_id

        # 3b. Contract-faithful ABSTAIN fallbacks: person surname, gov_unit partial, Ring-2 entity_id
        person_fb = _call_mcp_dict(srv, "entity_search", {"query": "Lobbyist", "entity_kind": "person"})
        assert person_fb["search_backend"] in ("search_entities_shards", "core_tables_fallback")
        assert any(r["entity_id"] == "person:p1" for r in person_fb["results"])
        gov_fb = _call_mcp_dict(srv, "entity_search", {"query": "Environmental Protection", "entity_kind": "gov_unit"})
        assert gov_fb["search_backend"] == "core_tables_fallback"
        assert any(r["entity_id"] == "gov_unit:us_epa" for r in gov_fb["results"])
        ring2_fb = _call_mcp_dict(srv, "entity_search", {"query": "org:mid1"})
        assert ring2_fb["search_backend"] in ("search_entities_shards", "core_tables_fallback")
        assert any(r["entity_id"] == "org:mid1" for r in ring2_fb["results"])

        # 4. OOD abstention (0 false positives, sub-ms, 0 Parquet hits on unfiltered & organization)
        for ood_kind in (None, "organization"):
            ood_args: dict[str, Any] = {"query": "nonexistent zxqv corp"}
            if ood_kind is not None:
                ood_args["entity_kind"] = ood_kind
            ood = _call_mcp_dict(srv, "entity_search", ood_args)
            assert ood["search_backend"] == "resolver_v2_sqlite"
            assert ood["verdict"] == "ABSTAIN" and ood["count"] == 0 and ood["results"] == []

        # 5. MHER homonym ambiguity preserved + truncation flagged
        amb = _call_mcp_dict(srv, "entity_search", {"query": "Shared Name Corp", "limit": 1})
        assert amb["search_backend"] == "resolver_v2_sqlite"
        assert amb["verdict"] == "AMBIGUOUS" and amb["ambiguous"] is True
        assert amb["count"] == 1 and amb["truncated"] is True

        # 6. Exact entity_id routes to resolver.resolve (including limit=50 capped to 25 + redirect rehydration!)
        exact_eid = _call_mcp_dict(srv, "entity_search", {"query": "org:sub1", "limit": 50})
        assert exact_eid["search_backend"] == "resolver_v2_sqlite"
        assert exact_eid["results"][0]["entity_id"] == "org:sub1"
        assert exact_eid["results"][0]["match_basis"] == "exact_entity_id"

        redir_eid = _call_mcp_dict(srv, "entity_search", {"query": "org:old_sub"})
        assert redir_eid["search_backend"] == "resolver_v2_sqlite"
        assert redir_eid["results"][0]["entity_id"] == "org:sub1"
        assert redir_eid["results"][0]["canonical_name"] == "Acme Operating Sub LLC"
        assert redir_eid["results"][0]["state"] == "DE"
        assert redir_eid["results"][0]["status"] == "active"

        # 6b. Unfiltered source_system='npi' expands ('npi', 'nppes') and matches person:p1!
        npi_res = _call_mcp_dict(srv, "entity_search", {"query": "1234567890", "source_system": "npi"})
        assert npi_res["search_backend"] == "resolver_v2_sqlite"
        assert npi_res["results"][0]["entity_id"] == "person:p1"
        assert npi_res["results"][0]["matched_identifier"]["source_system"] == "nppes"

        # 6c. Ambiguous exact lookup with candidate_count=30 and limit=50 falls back cleanly (never silently caps at 25)
        many_res = _call_mcp_dict(srv, "entity_search", {"query": "MANY0001", "source_system": "sam", "limit": 50})
        assert many_res["search_backend"] == "core_tables_fallback"

        # 7. Poisoned audience != 'publishable' fails closed via MCP unavailable envelope
        mode["state"] = "poison_audience"
        poison = _call_mcp_dict(srv, "entity_search", {"query": "Secret"})
        assert poison["status"] == "unavailable"
        assert poison["error_kind"] == "SpicyEntitiesAudienceError"

        # 8. source_system ABSTAIN falls back to budget-bounded Parquet substring search
        mode["state"] = "ready"
        sub_id_res = _call_mcp_dict(
            srv,
            "entity_search",
            {"query": "UEISUB000001", "source_system": "sam"},
        )
        assert sub_id_res["search_backend"] == "core_tables_fallback"
        assert sub_id_res["count"] >= 1 and sub_id_res["results"][0]["entity_id"] == "org:sub1"

        # 9. Stale release_id or warming resolver falls back cleanly to budget-bounded Parquet
        mode["state"] = "stale_release"
        stale_res = _call_mcp_dict(
            srv,
            "entity_search",
            {"query": "Acme Sub", "entity_kind": "organization"},
        )
        assert stale_res["search_backend"] == "core_tables_fallback"
        assert stale_res["count"] >= 1 and stale_res["results"][0]["entity_id"] == "org:sub1"

        # 10. Direct HostedResolver.search() checks (warming & missing .search method)
        hr = holder["hr"]
        hr._state = (None, "Preparing the approved public resolver pack")
        assert hr.search(query_text="Acme")["status"] == "unavailable"
        warm_res = _call_mcp_dict(
            srv,
            "entity_search",
            {"query": "Acme Sub", "entity_kind": "organization"},
        )
        assert warm_res["search_backend"] == "core_tables_fallback"
        hr._state = (object(), None)
        assert hr.search(query_text="Acme")["status"] == "unavailable"

        assert len(search_calls) >= 7
        assert any(c.get("source_system") == "entity_id" for c in resolve_calls)
        assert any(c.get("source_system") == "sam" for c in resolve_calls)


def test_ss_xpkn_range_head_pool_parallel_memoization_and_fail_closed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """Verify pooled HEAD client reuse, parallel uncached preflights, strict cache key rules, and fail-closed errors."""
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    import threading
    import time
    from spicy_regs.runtime_bounds import RequestBound

    monkeypatch.setenv("SPICYENTITIES_ALLOW_LOOPBACK_HTTP", "1")
    remote.clear_spicyentities_remote_cache()

    created_clients: list[dict[str, Any]] = []
    closed_clients: list[int] = []
    orig_client_cls = remote.httpx.Client

    class _SpyClient(orig_client_cls):
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            created_clients.append(
                {
                    "follow_redirects": kwargs.get("follow_redirects"),
                    "trust_env": kwargs.get("trust_env"),
                    "headers": dict(kwargs.get("headers") or {}),
                }
            )
            super().__init__(*args, **kwargs)

        def close(self) -> None:
            closed_clients.append(1)
            super().close()

    monkeypatch.setattr(remote.httpx, "Client", _SpyClient)

    rel_dir = tmp_path / "releases" / "r1"
    rel_dir.mkdir(parents=True)
    lat_dir = tmp_path / "latest"
    lat_dir.mkdir(parents=True)
    part_paths: list[Path] = []
    with duckdb.connect() as con:
        for i in range(6):
            p = rel_dir / f"part-{i}.parquet"
            con.execute(f"COPY (SELECT {i}::INT AS id) TO '{p}' (FORMAT PARQUET)")
            part_paths.append(p)
        mutable_p = lat_dir / "part.parquet"
        con.execute(f"COPY (SELECT 1::INT AS id) TO '{mutable_p}' (FORMAT PARQUET)")
    rel_json = rel_dir / "publication.v2.json"
    rel_json.write_text("{}", encoding="utf-8")

    head_counts: dict[str, int] = {}
    received_cookies: list[str | None] = []
    head_lock = threading.Lock()
    state: dict[str, Any] = {
        "head_delay": 0.15,
        "faults": {},
        "emit_cookies": False,
        "block_path": None,
        "block_entered": threading.Event(),
        "block_release": threading.Event(),
        "block_release_set": False,
    }

    class _Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

        def do_HEAD(self) -> None:  # noqa: N802
            path = self.path.split("?", 1)[0]
            with head_lock:
                seq = head_counts.get(path, 0) + 1
                head_counts[path] = seq
                received_cookies.append(self.headers.get("Cookie"))
            if state["block_path"] == path:
                state["block_entered"].set()
                state["block_release"].wait(timeout=5.0)
            delay = float(state["head_delay"])
            if delay > 0:
                time.sleep(delay)
            fault = state["faults"].get(path)
            if fault == "redirect":
                self.send_response(302)
                self.send_header("Location", "https://evil.example/escaped.parquet")
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            if fault == "status_503":
                self.send_response(503)
                self.end_headers()
                return
            if fault == "no_accept_ranges":
                self.send_response(200)
                self.send_header("Content-Length", "10")
                self.end_headers()
                return
            if fault == "wrong_length":
                self.send_response(200)
                self.send_header("Accept-Ranges", "bytes")
                self.send_header("Content-Length", "9999999")
                self.end_headers()
                return
            fpath = (tmp_path / path.lstrip("/")).resolve()
            if not fpath.is_file():
                self.send_error(404)
                return
            self.send_response(200)
            self.send_header("Accept-Ranges", "bytes")
            self.send_header("Content-Length", str(fpath.stat().st_size))
            if state["emit_cookies"]:
                self.send_header("Set-Cookie", f"edge_{seq}=val_{seq}; Path=/")
            self.end_headers()

    httpd = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    port = httpd.server_address[1]
    srv_thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    srv_thread.start()
    try:
        origin = f"http://127.0.0.1:{port}"
        urls = [f"{origin}/releases/r1/part-{i}.parquet" for i in range(6)]
        sizes = {f"{origin}/releases/r1/part-{i}.parquet": part_paths[i].stat().st_size for i in range(6)}
        lock_a = "a" * 64
        lock_b = "b" * 64

        # 1. Parallel uncached HEAD preflights share ONE pooled httpx.Client with strict invariants
        t0 = time.monotonic()
        remote._preflight_range_urls_parallel(urls, expected_sizes=sizes, lock_sha256=lock_a, timeout_seconds=5.0)
        elapsed_par = time.monotonic() - t0
        assert elapsed_par < 0.65  # 6 x 0.15s serial would be >= 0.90s
        assert len(created_clients) == 1
        assert created_clients[0]["follow_redirects"] is False
        assert created_clients[0]["trust_env"] is False
        assert created_clients[0]["headers"]["User-Agent"] == remote.USER_AGENT
        assert created_clients[0]["headers"]["Accept-Encoding"] == "identity"
        assert sum(head_counts.values()) == 6

        # 2. Second pass with same (lock_sha256, url, expected_size) makes ZERO HEAD calls
        remote._preflight_range_urls_parallel(urls, expected_sizes=sizes, lock_sha256=lock_a, timeout_seconds=5.0)
        assert sum(head_counts.values()) == 6

        # 2b. Cancelled RequestBound raises TimeoutError on cached hits AND inside uncached parallel worker threads
        bound = RequestBound(5.0, "expired")
        with pytest.raises(TimeoutError), bound.scope():
            bound.cancel()
            remote._preflight_range_urls_parallel(urls, expected_sizes=sizes, lock_sha256=lock_a, timeout_seconds=5.0)

        # Real worker-thread contextvars propagation: uncached URLs hit deadline inside ThreadPoolExecutor
        deadline_entered = threading.Event()
        orig_pf = remote._preflight_range_url
        state["head_delay"] = 0.25

        def _spy_pf(u: str, **kw: Any) -> None:
            if threading.current_thread() is not threading.main_thread():
                deadline_entered.set()
            orig_pf(u, **kw)

        monkeypatch.setattr(remote, "_preflight_range_url", _spy_pf)
        uncached_deadline_urls = [urls[0], urls[1]]
        worker_bound = RequestBound(0.05, "worker-deadline")
        with pytest.raises(TimeoutError), worker_bound.scope():
            remote._preflight_range_urls_parallel(
                uncached_deadline_urls,
                expected_sizes=sizes,
                lock_sha256="c" * 64,
                timeout_seconds=5.0,
            )
        assert deadline_entered.is_set()
        monkeypatch.setattr(remote, "_preflight_range_url", orig_pf)

        # 2c. Pooled client refuses to store or replay Set-Cookie headers across requests (P1-4)
        state["head_delay"] = 0.0
        state["emit_cookies"] = True
        received_cookies.clear()
        remote._preflight_range_url(urls[2], expected_size=sizes[urls[2]], lock_sha256="d" * 64)
        remote._preflight_range_url(urls[3], expected_size=sizes[urls[3]], lock_sha256="d" * 64)
        assert all(c is None for c in received_cookies)
        with remote._cache_lock:
            assert len(remote._range_head_clients[False].client.cookies) == 0
        state["emit_cookies"] = False

        # 3. Changing lock_sha256 invalidates cache key and re-preflights
        state["head_delay"] = 0.0
        p0_before = head_counts["/releases/r1/part-0.parquet"]
        p1_before = head_counts["/releases/r1/part-1.parquet"]
        remote._preflight_range_urls_parallel(urls[:2], expected_sizes=sizes, lock_sha256=lock_b, timeout_seconds=5.0)
        assert head_counts["/releases/r1/part-0.parquet"] == p0_before + 1
        assert head_counts["/releases/r1/part-1.parquet"] == p1_before + 1

        # 4. Changing expected_size misses cache key and fails closed on mismatch without caching failure
        wrong_sizes = dict(sizes)
        wrong_sizes[urls[0]] = sizes[urls[0]] + 1
        p0_mismatch_before = head_counts["/releases/r1/part-0.parquet"]
        with pytest.raises(remote.SpicyEntitiesIntegrityError, match="Content-Length mismatch"):
            remote._preflight_range_url(urls[0], expected_size=wrong_sizes[urls[0]], lock_sha256=lock_a)
        assert head_counts["/releases/r1/part-0.parquet"] == p0_mismatch_before + 1
        with pytest.raises(remote.SpicyEntitiesIntegrityError, match="Content-Length mismatch"):
            remote._preflight_range_url(urls[0], expected_size=wrong_sizes[urls[0]], lock_sha256=lock_a)
        assert head_counts["/releases/r1/part-0.parquet"] == p0_mismatch_before + 2

        # 5. Mutable .json, non-/releases/, traversal, query, blank lock, or missing size are NEVER cached
        never_cached = [
            (f"{origin}/releases/r1/publication.v2.json", rel_json.stat().st_size, lock_a),
            (f"{origin}/latest/part.parquet", mutable_p.stat().st_size, lock_a),
            (f"{origin}/releases/r1/part-0.parquet", sizes[urls[0]], ""),
            (f"{origin}/releases/r1/part-0.parquet", sizes[urls[0]], "   "),
            (f"{origin}/releases/r1/part-0.parquet", sizes[urls[0]], None),
            (f"{origin}/releases/r1/part-0.parquet", None, lock_a),
        ]
        for target_url, exp_sz, lk in never_cached:
            assert remote._range_preflight_cache_key(target_url, expected_size=exp_sz, lock_sha256=lk) is None
            path_only = target_url.split(origin, 1)[1].split("?", 1)[0]
            before = head_counts.get(path_only, 0)
            remote._preflight_range_url(target_url, expected_size=exp_sz, lock_sha256=lk)
            remote._preflight_range_url(target_url, expected_size=exp_sz, lock_sha256=lk)
            assert head_counts.get(path_only, 0) == before + 2
        for bad_raw_url in (
            f"{origin}/releases/r1/part-0.parquet?v=1",
            f"{origin}/releases/r1/part-0.parquet?",
            f"{origin}/releases/r1/part-0.parquet#",
            f"{origin}/releases/r1/part-0.parquet#frag",
            f"{origin}/releases/../latest/part.parquet",
            f"{origin}/releases/..\\latest\\part.parquet",
            f"{origin}/releases//r1/part-0.parquet",
            f" {origin}/releases/r1/part-0.parquet",
            f"{origin}/releases/r1/part-0.parquet\n",
            f"{origin}/latest/releases/r1/part-0.parquet",
            f"{origin}/releases/.parquet",
            "ftp://data.spicygov.ai/releases/r1/part-0.parquet",
        ):
            assert (
                remote._range_preflight_cache_key(bad_raw_url, expected_size=1, lock_sha256=lock_a) is None
            ), bad_raw_url
        assert (
            remote._range_preflight_cache_key(
                f"{origin}/releases/r1/part-0.parquet", expected_size=True, lock_sha256=lock_a
            )
            is None
        )

        # 6. Faulty HEAD responses fail closed and are NEVER cached
        fault_cases = [
            ("/releases/r1/f-redir.parquet", "redirect", remote.SpicyEntitiesIntegrityError),
            ("/releases/r1/f-503.parquet", "status_503", remote.SpicyEntitiesUnavailableError),
            ("/releases/r1/f-noar.parquet", "no_accept_ranges", remote.SpicyEntitiesUnavailableError),
            ("/releases/r1/f-wronglen.parquet", "wrong_length", remote.SpicyEntitiesIntegrityError),
        ]
        for fpath, fmode, exc_cls in fault_cases:
            state["faults"][fpath] = fmode
            furl = f"{origin}{fpath}"
            before = head_counts.get(fpath, 0)
            with pytest.raises(exc_cls):
                remote._preflight_range_url(furl, expected_size=10, lock_sha256=lock_a)
            with pytest.raises(exc_cls):
                remote._preflight_range_url(furl, expected_size=10, lock_sha256=lock_a)
            assert head_counts.get(fpath, 0) == before + 2

        # 6a. Malformed Content-Length header fails closed AND missing Content-Length is never cached (P1-2)
        badlen_hits = 0
        missing_len_hits = 0

        def _header_edge_handler(req: Any) -> Any:
            nonlocal badlen_hits, missing_len_hits
            if str(req.url).endswith("/f-badlen.parquet"):
                badlen_hits += 1
                return remote.httpx.Response(200, headers={"Accept-Ranges": "bytes", "Content-Length": "not-an-int"})
            missing_len_hits += 1
            return remote.httpx.Response(200, headers={"Accept-Ranges": "bytes"})

        remote.clear_spicyentities_remote_cache()
        monkeypatch.setattr(
            remote.httpx,
            "Client",
            lambda **kw: orig_client_cls(transport=remote.httpx.MockTransport(_header_edge_handler), **kw),
        )
        badlen_url = f"{origin}/releases/r1/f-badlen.parquet"
        with pytest.raises(remote.SpicyEntitiesIntegrityError, match="Malformed Content-Length"):
            remote._preflight_range_url(badlen_url, expected_size=10, lock_sha256=lock_a)
        with pytest.raises(remote.SpicyEntitiesIntegrityError, match="Malformed Content-Length"):
            remote._preflight_range_url(badlen_url, expected_size=10, lock_sha256=lock_a)
        assert badlen_hits == 2

        missing_len_url = f"{origin}/releases/r1/f-nolen.parquet"
        remote._preflight_range_url(missing_len_url, expected_size=10, lock_sha256=lock_a)
        remote._preflight_range_url(missing_len_url, expected_size=10, lock_sha256=lock_a)
        assert missing_len_hits == 2
        assert (lock_a, missing_len_url, 10) not in remote._range_head_preflight_cache

        remote.clear_spicyentities_remote_cache()
        monkeypatch.setattr(remote.httpx, "Client", _SpyClient)
        created_clients.clear()
        closed_clients.clear()
        # Re-warm pooled client for parallel batch test + teardown assertions below
        remote._preflight_range_url(urls[0], expected_size=sizes[urls[0]], lock_sha256=lock_a)
        assert len(created_clients) == 1

        # 6b. In parallel batch: IntegrityError > TimeoutError > UnavailableError
        with pytest.raises(remote.SpicyEntitiesIntegrityError, match="redirect"):
            remote._preflight_range_urls_parallel(
                [f"{origin}/releases/r1/f-503.parquet", f"{origin}/releases/r1/f-redir.parquet"],
                expected_sizes={
                    f"{origin}/releases/r1/f-503.parquet": 10,
                    f"{origin}/releases/r1/f-redir.parquet": 10,
                },
                lock_sha256=lock_a,
                timeout_seconds=5.0,
            )

        orig_pf2 = remote._preflight_range_url
        prio_barrier = threading.Barrier(2, timeout=2.0)

        def _prio_pf(u: str, **kw: Any) -> None:
            prio_barrier.wait()
            if u.endswith("/prio-timeout.parquet"):
                raise TimeoutError("timed out")
            if u.endswith("/prio-503.parquet"):
                raise remote.SpicyEntitiesUnavailableError("503")
            if u.endswith("/prio-redir.parquet"):
                raise remote.SpicyEntitiesIntegrityError("302")
            orig_pf2(u, **kw)

        monkeypatch.setattr(remote, "_preflight_range_url", _prio_pf)
        with pytest.raises(TimeoutError, match="timed out"):
            remote._preflight_range_urls_parallel(
                [f"{origin}/releases/r1/prio-503.parquet", f"{origin}/releases/r1/prio-timeout.parquet"],
                expected_sizes=None,
                lock_sha256=lock_a,
                timeout_seconds=5.0,
            )
        prio_barrier.reset()
        with pytest.raises(remote.SpicyEntitiesIntegrityError, match="302"):
            remote._preflight_range_urls_parallel(
                [f"{origin}/releases/r1/prio-timeout.parquet", f"{origin}/releases/r1/prio-redir.parquet"],
                expected_sizes=None,
                lock_sha256=lock_a,
                timeout_seconds=5.0,
            )
        monkeypatch.setattr(remote, "_preflight_range_url", orig_pf2)

        # 7. clear_spicyentities_remote_cache() defers close on active borrower, blocks stale write-back (P1-5),
        #    and isolates client.close() failures so hooks still execute (P2-2).
        remote.clear_spicyentities_remote_cache()
        assert len(closed_clients) == 1
        assert not remote._range_head_clients
        assert not remote._range_head_preflight_cache

        inflight_url = urls[4]
        state["block_path"] = "/releases/r1/part-4.parquet"
        state["block_entered"].clear()
        state["block_release"].clear()
        inflight_err: list[BaseException] = []

        def _inflight_head() -> None:
            try:
                remote._preflight_range_url(inflight_url, expected_size=sizes[inflight_url], lock_sha256="e" * 64)
            except BaseException as exc:
                inflight_err.append(exc)

        t_inflight = threading.Thread(target=_inflight_head, daemon=True)
        t_inflight.start()
        assert state["block_entered"].wait(3.0)
        closed_before_clear = len(closed_clients)
        remote.clear_spicyentities_remote_cache()
        # Still active -> MUST NOT close yet
        assert len(closed_clients) == closed_before_clear
        state["block_release"].set()
        t_inflight.join(3.0)
        assert not inflight_err
        # Retired client closes upon borrower exit, and pre-clear entry MUST NOT repopulate cache
        assert len(closed_clients) == closed_before_clear + 1
        assert ("e" * 64, inflight_url, sizes[inflight_url]) not in remote._range_head_preflight_cache
        state["block_path"] = None

        hook_ran: list[bool] = []
        remote.register_cache_clear_hook(lambda: hook_ran.append(True))

        class _BoomCloseClient(orig_client_cls):
            def close(self) -> None:
                super().close()
                raise RuntimeError("close boom")

        monkeypatch.setattr(remote.httpx, "Client", _BoomCloseClient)
        remote._preflight_range_url(urls[0], expected_size=sizes[urls[0]], lock_sha256=lock_a)
        remote.clear_spicyentities_remote_cache()
        assert hook_ran == [True]
        assert not remote._range_head_clients
        monkeypatch.setattr(remote.httpx, "Client", _SpyClient)
        remote._cache_clear_hooks[:] = [h for h in remote._cache_clear_hooks if h.__name__ != "<lambda>"]

        # Confirm clearing forces fresh HEAD calls
        created_clients.clear()
        remote._preflight_range_url(urls[0], expected_size=sizes[urls[0]], lock_sha256=lock_a)
        assert len(created_clients) == 1
        assert head_counts["/releases/r1/part-0.parquet"] >= 5

        # 8. Real LRU eviction + promotion exercised through _preflight_range_url (P1-8)
        remote.clear_spicyentities_remote_cache()
        monkeypatch.setattr(remote, "MAX_RANGE_PREFLIGHT_CACHE_ENTRIES", 3)
        p_counts_before = {i: head_counts.get(f"/releases/r1/part-{i}.parquet", 0) for i in range(4)}
        for i in (0, 1, 2):
            remote._preflight_range_url(urls[i], expected_size=sizes[urls[i]], lock_sha256=lock_a)
        # Re-hit part-0 to promote it ahead of part-1
        remote._preflight_range_url(urls[0], expected_size=sizes[urls[0]], lock_sha256=lock_a)
        assert head_counts["/releases/r1/part-0.parquet"] == p_counts_before[0] + 1
        # Insert part-3 -> must evict least-recently-used part-1, keeping part-0
        remote._preflight_range_url(urls[3], expected_size=sizes[urls[3]], lock_sha256=lock_a)
        assert len(remote._range_head_preflight_cache) == 3
        remote._preflight_range_url(urls[0], expected_size=sizes[urls[0]], lock_sha256=lock_a)
        assert head_counts["/releases/r1/part-0.parquet"] == p_counts_before[0] + 1  # still cached
        remote._preflight_range_url(urls[1], expected_size=sizes[urls[1]], lock_sha256=lock_a)
        assert head_counts["/releases/r1/part-1.parquet"] == p_counts_before[1] + 2  # evicted & re-fetched
    finally:
        httpd.shutdown()
        httpd.server_close()
        remote.clear_spicyentities_remote_cache()


def test_ss_xpkn_dossier_cold_wait_pruning_fallback_and_head_memo_parity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """Verify cold-start resolver wait delivers real org_kind pruning, fail-closed errors, and zero repeat preflights."""
    import threading
    import time
    from spicy_regs.runtime_bounds import RequestBound

    monkeypatch.setenv("SPICYENTITIES_ALLOW_LOOPBACK_HTTP", "1")
    remote.clear_spicyentities_remote_cache()

    # Helper unit checks for _resolver_cold_wait_seconds and _wait_for_resolver_if_preparing (P1-6, P2-2, P2-3)
    for bad_env in ("nan", "inf", "-inf", "-1", "abc", "0"):
        monkeypatch.setenv("SPICYENTITIES_RESOLVER_COLD_WAIT_SECONDS", bad_env)
        assert power._resolver_cold_wait_seconds() == 0.0
    monkeypatch.delenv("SPICYENTITIES_RESOLVER_COLD_WAIT_SECONDS", raising=False)
    assert power._resolver_cold_wait_seconds() == power.DEFAULT_RESOLVER_COLD_WAIT_SECONDS

    class _CountingWaitResolver:
        def __init__(self) -> None:
            self.wait_calls = 0

        @property
        def is_ready(self) -> bool:
            return False

        @property
        def is_preparing(self) -> bool:
            return True

        def wait_ready(self, timeout_seconds: float) -> bool:
            self.wait_calls += 1
            return False

    cw_res = _CountingWaitResolver()
    pre_cancel = threading.Event()
    pre_cancel.set()
    assert power._wait_for_resolver_if_preparing(cw_res, 5.0, cancel=pre_cancel) is False
    for bad_t in (float("nan"), float("inf"), float("-inf"), -1.0, 0.0, True):
        assert power._wait_for_resolver_if_preparing(cw_res, bad_t) is False  # type: ignore[arg-type]
    assert cw_res.wait_calls == 0

    # remaining_timeout caps cold wait
    seen_budgets: list[float] = []

    class _BudgetSpyResolver:
        @property
        def is_ready(self) -> bool:
            return False

        @property
        def is_preparing(self) -> bool:
            return True

        def wait_ready(self, timeout_seconds: float) -> bool:
            seen_budgets.append(timeout_seconds)
            return False

    with RequestBound(0.15, "short").scope():
        power._wait_for_resolver_if_preparing(_BudgetSpyResolver(), 5.0)
    assert len(seen_budgets) == 1 and seen_budgets[0] <= 0.16

    srv_root = tmp_path / "srv"
    srv_root.mkdir()
    with _serve_root_with_range(srv_root) as (origin, seen_log):
        _write_rich_v2_publication(srv_root, base_url=origin)
        ptr = _attach_wavea_artifacts(srv_root, base_url=origin)
        pub_unpartitioned = remote.load_spicyentities_publication(pointer_url=ptr)

        # Build a REAL org_kind-partitioned organizations table (corporation vs state_registered_entity)
        # so cold-wait pruning assertions are strictly non-vacuous (P1-8)!
        se_root = srv_root / "spicyentities"
        pub_doc = json.loads((se_root / "publication.v2.json").read_text(encoding="utf-8"))
        prefix = pub_doc["prefix"]
        rel_dir = se_root / prefix
        part_base = rel_dir / "organizations"
        corp_dir = part_base / "org_kind=corporation"
        state_dir = part_base / "org_kind=state_registered_entity"
        corp_dir.mkdir(parents=True)
        state_dir.mkdir(parents=True)
        with duckdb.connect() as con:
            con.execute(
                f"""
                COPY (
                    SELECT * FROM read_parquet('{rel_dir / "organizations.parquet"}')
                    WHERE org_kind = 'corporation'
                ) TO '{corp_dir / "part-00.parquet"}' (FORMAT PARQUET)
                """
            )
            con.execute(
                f"""
                COPY (
                    SELECT 'org:state_other'::VARCHAR AS org_id, 'State Only LLC'::VARCHAR AS canonical_name,
                           'state_registered_entity'::VARCHAR AS org_kind, NULL::VARCHAR AS parent_org_id,
                           'VA'::VARCHAR AS state, 'US'::VARCHAR AS country, 'active'::VARCHAR AS status,
                           'publishable'::VARCHAR AS audience
                ) TO '{state_dir / "part-00.parquet"}' (FORMAT PARQUET)
                """
            )
        corp_bytes = (corp_dir / "part-00.parquet").read_bytes()
        state_bytes = (state_dir / "part-00.parquet").read_bytes()
        corp_rel = f"{prefix}/organizations/org_kind=corporation/part-00.parquet"
        state_rel = f"{prefix}/organizations/org_kind=state_registered_entity/part-00.parquet"
        pub_doc["tables"]["organizations"] = {
            "audience": "publishable",
            "partitionKeys": ["org_kind"],
            "rows": pub_doc["tables"]["organizations"]["rows"] + 1,
            "bytes": len(corp_bytes) + len(state_bytes),
            "parts": [
                {
                    "partId": "org_kind=corporation",
                    "partitionValues": {"org_kind": "corporation"},
                    "path": corp_rel,
                    "url": f"{se_root.as_posix().replace(srv_root.as_posix(), origin)}/{corp_rel}",
                    "sha256": sha256(corp_bytes).hexdigest(),
                    "rows": pub_doc["tables"]["organizations"]["rows"],
                    "bytes": len(corp_bytes),
                },
                {
                    "partId": "org_kind=state_registered_entity",
                    "partitionValues": {"org_kind": "state_registered_entity"},
                    "path": state_rel,
                    "url": f"{se_root.as_posix().replace(srv_root.as_posix(), origin)}/{state_rel}",
                    "sha256": sha256(state_bytes).hexdigest(),
                    "rows": 1,
                    "bytes": len(state_bytes),
                },
            ],
        }
        (se_root / "publication.v2.json").write_bytes(json.dumps(pub_doc).encode("utf-8"))
        remote.clear_spicyentities_remote_cache()
        pub_full = remote.load_spicyentities_publication(pointer_url=ptr)
        pub_no_graph = remote.SpicyEntitiesPublication(
            pointer_url=pub_full.pointer_url,
            base_url=pub_full.base_url,
            prefix=pub_full.prefix,
            release_id=pub_full.release_id,
            lock_sha256=pub_full.lock_sha256,
            published_at=pub_full.published_at,
            statutory_notice=pub_full.statutory_notice,
            privacy_audit=dict(pub_full.privacy_audit),
            tables=dict(pub_full.tables),
            fetched_at=pub_full.fetched_at,
            schema_version=pub_full.schema_version,
            graph_artifacts=None,
            derived_tables=pub_full.derived_tables,
        )
        baseline = power.query_entity_dossier(
            entity_id="org:sub1",
            cache_dir=tmp_path / "cache_base",
            resolver=None,
            enable_http_range=False,
            _publication=pub_no_graph,
        )
        rel_id = pub_full.release_id

        class _PreparingResolver:
            def __init__(
                self,
                *,
                ready_after: float | None,
                preparing: bool = True,
                initially_ready: bool = False,
                wait_error: BaseException | None = None,
            ):
                self._ready_event = threading.Event()
                self._ready = initially_ready
                self._preparing = preparing
                self._wait_error = wait_error
                self.wait_calls = 0
                self.cancelled = False
                if initially_ready or not preparing:
                    self._ready_event.set()
                elif ready_after is not None:
                    def _finish() -> None:
                        time.sleep(ready_after)
                        self._ready = True
                        self._preparing = False
                        self._ready_event.set()

                    threading.Thread(target=_finish, daemon=True).start()

            @property
            def is_ready(self) -> bool:
                return self._ready

            @property
            def is_preparing(self) -> bool:
                return self._preparing

            def wait_ready(self, timeout_seconds: float, *, cancel: threading.Event | None = None) -> bool:
                self.wait_calls += 1
                if self._wait_error is not None:
                    raise self._wait_error
                if self._ready:
                    return True
                if not self._preparing or timeout_seconds <= 0:
                    return self._ready
                end = time.monotonic() + timeout_seconds
                while not self._ready_event.is_set():
                    if cancel is not None and cancel.is_set():
                        self.cancelled = True
                        return self._ready
                    left = end - time.monotonic()
                    if left <= 0:
                        break
                    self._ready_event.wait(timeout=min(0.02, left))
                return self._ready

            def resolve(self, **kw: Any) -> dict[str, Any]:
                if not self._ready:
                    return {"status": "unavailable", "reason": "warming"}
                eid = kw.get("source_identifier")
                return {
                    "verdict": "MATCH",
                    "release_id": rel_id,
                    "entity_id": eid,
                    "current_entity_id": eid,
                    "entity_kind": "organization",
                    "org_kind": "corporation",
                }

        # 1. Cold start where resolver finishes within budget: REAL org_kind shard pruning + exact parity!
        preflight_calls: list[str] = []
        orig_borrow = remote._borrow_range_head_client

        @contextmanager
        def _spy_borrow(url: str):
            preflight_calls.append(url)
            with orig_borrow(url) as client:
                yield client

        monkeypatch.setattr(remote, "_borrow_range_head_client", _spy_borrow)
        monkeypatch.setenv("SPICYENTITIES_RESOLVER_COLD_WAIT_SECONDS", "1.5")
        remote.clear_spicyentities_remote_cache()
        seen_log.clear()
        res_fast = _PreparingResolver(ready_after=0.12)
        cold_doc = power.query_entity_dossier(
            entity_id="org:sub1",
            cache_dir=tmp_path / "cache_cold_range",
            resolver=res_fast,
            enable_http_range=True,
            allow_loopback_http=True,
            _publication=pub_full,
        )
        cold_heads = [p for m, p, s, _ in seen_log if m == "HEAD" and s == 200]
        cold_preflight_count = len(preflight_calls)
        assert res_fast.wait_calls == 1
        assert cold_preflight_count > 0
        # Non-vacuous check: target org_kind shard WAS fetched AND sibling shard WAS pruned!
        assert any("organizations/org_kind=corporation/part-00.parquet" in p for p in cold_heads)
        assert not any("organizations/org_kind=state_registered_entity/" in p for p in cold_heads)
        assert {k: v for k, v in cold_doc.items() if k != "provenance"} == {
            k: v for k, v in baseline.items() if k != "provenance"
        }

        # 2. Second Range dossier on same lock_sha256 (fresh cache dir!) issues ZERO repeat preflight HEADs!
        preflight_calls.clear()
        seen_log.clear()
        warm_doc = power.query_entity_dossier(
            entity_id="org:sub1",
            cache_dir=tmp_path / "cache_warm_range_empty",
            resolver=res_fast,
            enable_http_range=True,
            allow_loopback_http=True,
            _publication=pub_full,
        )
        warm_heads = [p for m, p, _, _ in seen_log if m == "HEAD"]
        assert preflight_calls == []
        assert len(warm_heads) == len(cold_heads) - cold_preflight_count
        assert {k: v for k, v in warm_doc.items() if k != "provenance"} == {
            k: v for k, v in baseline.items() if k != "provenance"
        }

        # 3. Hydration timeout falls back cleanly without raising and keeps full parity
        monkeypatch.setenv("SPICYENTITIES_RESOLVER_COLD_WAIT_SECONDS", "0.1")
        res_slow = _PreparingResolver(ready_after=None, preparing=True)
        fb_doc = power.query_entity_dossier(
            entity_id="org:sub1",
            cache_dir=tmp_path / "cache_timeout_fb",
            resolver=res_slow,
            enable_http_range=True,
            allow_loopback_http=True,
            _publication=pub_full,
        )
        assert res_slow.wait_calls == 1
        assert {k: v for k, v in fb_doc.items() if k != "provenance"} == {
            k: v for k, v in baseline.items() if k != "provenance"
        }

        # 4. Failed / disabled / person / cold_wait=0 / unpartitioned organizations never wait (P2-1)
        res_failed = _PreparingResolver(ready_after=None, preparing=False)
        power.query_entity_dossier(
            entity_id="org:sub1",
            cache_dir=tmp_path / "cache_failed_fb",
            resolver=res_failed,
            enable_http_range=True,
            allow_loopback_http=True,
            _publication=pub_full,
        )
        assert res_failed.wait_calls == 0

        res_person = _PreparingResolver(ready_after=None, preparing=True)
        monkeypatch.setenv("SPICYENTITIES_RESOLVER_COLD_WAIT_SECONDS", "1.5")
        power.query_entity_dossier(
            entity_id="person:p1",
            cache_dir=tmp_path / "cache_person",
            resolver=res_person,
            enable_http_range=True,
            allow_loopback_http=True,
            _publication=pub_full,
        )
        assert res_person.wait_calls == 0

        res_unpart = _PreparingResolver(ready_after=None, preparing=True)
        power.query_entity_dossier(
            entity_id="org:sub1",
            cache_dir=tmp_path / "cache_unpart",
            resolver=res_unpart,
            enable_http_range=True,
            allow_loopback_http=True,
            _publication=pub_unpartitioned,
        )
        assert res_unpart.wait_calls == 0

        monkeypatch.setenv("SPICYENTITIES_RESOLVER_COLD_WAIT_SECONDS", "0")
        res_disabled = _PreparingResolver(ready_after=None, preparing=True)
        power.query_entity_dossier(
            entity_id="org:sub1",
            cache_dir=tmp_path / "cache_zero_wait",
            resolver=res_disabled,
            enable_http_range=True,
            allow_loopback_http=True,
            _publication=pub_full,
        )
        assert res_disabled.wait_calls == 0

        # 4b. Range -> cache fallback only waits ONCE via shared _wait_state (P2-1)
        monkeypatch.setenv("SPICYENTITIES_RESOLVER_COLD_WAIT_SECONDS", "0.1")
        res_fb_once = _PreparingResolver(ready_after=None, preparing=True)
        orig_read_table = power._read_table_with_strategy
        failed_once = {"done": False}

        def _fail_org_range_once(*args: Any, **kw: Any) -> Any:
            if kw.get("use_range") and args[1] == "organizations" and not failed_once["done"]:
                failed_once["done"] = True
                raise remote.SpicyEntitiesUnavailableError("transient range error")
            return orig_read_table(*args, **kw)

        monkeypatch.setattr(power, "_read_table_with_strategy", _fail_org_range_once)
        power.query_entity_dossier(
            entity_id="org:sub1",
            cache_dir=tmp_path / "cache_fb_once",
            resolver=res_fb_once,
            enable_http_range=True,
            allow_loopback_http=True,
            _publication=pub_full,
        )
        assert res_fb_once.wait_calls == 1
        monkeypatch.setattr(power, "_read_table_with_strategy", orig_read_table)

        # 5. Missing entity cancels overlapping waiter promptly instead of blocking full cold_wait
        monkeypatch.setenv("SPICYENTITIES_RESOLVER_COLD_WAIT_SECONDS", "3.0")
        res_missing = _PreparingResolver(ready_after=None, preparing=True)
        t0 = time.monotonic()
        missing = power.query_entity_dossier(
            entity_id="org:does_not_exist",
            cache_dir=tmp_path / "cache_missing",
            resolver=res_missing,
            enable_http_range=True,
            allow_loopback_http=True,
            _publication=pub_full,
        )
        assert missing["found"] is False
        assert time.monotonic() - t0 < 1.0

        # 6. SpicyEntitiesAudienceError from overlapped wait_ready propagates fail-closed on early exit
        #    AND when entity_resolution raises SpicyEntitiesUnavailableError (P1-1)!
        res_aud_err = _PreparingResolver(
            ready_after=None,
            preparing=True,
            wait_error=remote.SpicyEntitiesAudienceError("poisoned audience"),
        )
        with pytest.raises(remote.SpicyEntitiesAudienceError, match="poisoned audience"):
            power.query_entity_dossier(
                entity_id="org:does_not_exist",
                cache_dir=tmp_path / "cache_aud_early",
                resolver=res_aud_err,
                enable_http_range=True,
                allow_loopback_http=True,
                _publication=pub_full,
            )

        def _er_unavailable(*args: Any, **kw: Any) -> Any:
            if kw.get("use_range") and args[1] == "entity_resolution":
                raise remote.SpicyEntitiesUnavailableError("er 503")
            return orig_read_table(*args, **kw)

        monkeypatch.setattr(power, "_read_table_with_strategy", _er_unavailable)
        with pytest.raises(remote.SpicyEntitiesAudienceError, match="poisoned audience"):
            power.query_entity_dossier(
                entity_id="org:sub1",
                cache_dir=tmp_path / "cache_aud_er_err",
                resolver=res_aud_err,
                enable_http_range=True,
                allow_loopback_http=True,
                _publication=pub_full,
            )
        monkeypatch.setattr(power, "_read_table_with_strategy", orig_read_table)

        # 7. Parallel _fetch_summaries never masks IntegrityError behind sibling UnavailableError (P1-7)
        org_range_calls = 0

        def _summary_prio_fault(*args: Any, **kw: Any) -> Any:
            nonlocal org_range_calls
            tname = args[1]
            if kw.get("use_range") and tname == "organizations":
                org_range_calls += 1
                if org_range_calls >= 2:
                    raise remote.SpicyEntitiesUnavailableError("org 503")
            if kw.get("use_range") and tname == "people":
                raise remote.SpicyEntitiesIntegrityError("people 302")
            return orig_read_table(*args, **kw)

        monkeypatch.setattr(power, "_read_table_with_strategy", _summary_prio_fault)
        with pytest.raises(remote.SpicyEntitiesIntegrityError, match="people 302"):
            power.query_entity_dossier(
                entity_id="org:sub1",
                cache_dir=tmp_path / "cache_summary_prio",
                resolver=None,
                enable_http_range=True,
                allow_loopback_http=True,
                _publication=pub_full,
            )
        assert org_range_calls >= 2
        monkeypatch.setattr(power, "_read_table_with_strategy", orig_read_table)


