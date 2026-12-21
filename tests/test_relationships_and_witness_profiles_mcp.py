"""Offline unit tests for live SpicyEntities standing relationships and Rule XI witness profiles.

Covers cryptographic SHA-256 verification, strict HTTPS origin allowlist / SSRF rejection,
pre-commit audience='publishable' / audience='public' checks, hardened DuckDB sandboxing,
parameterized SQL & LIKE-wildcard injection safety, MCP tools (entity_relationships &
witness_disclosures), lazy DuckDB SQL views, warm rollover, and Cloudflare config validation.
"""

from __future__ import annotations

import asyncio
from contextlib import contextmanager
from functools import partial
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import re
import stat
import sys
import threading
from typing import Any

import duckdb
from mcp.client import Client
from mcp.client._memory import InMemoryTransport
from mcp.types import CallToolResult
import pytest

from scripts import render_cloudflare_config
from spicy_regs import mcp_server as server
from spicy_regs import spicyentities_remote_client as se_mod
from spicy_regs import witness_profiles_client as wp_mod
from spicy_regs.sources import publication
from spicy_regs.spicyentities_remote_client import (
    DEFAULT_SPICYENTITIES_PUBLICATION_URL,
    USER_AGENT as SE_USER_AGENT,
    SpicyEntitiesAudienceError,
    SpicyEntitiesIntegrityError,
    SpicyEntitiesUnavailableError,
    clear_spicyentities_remote_cache,
    load_spicyentities_publication,
    query_entity_relationships,
    resolve_spicyentities_publication_url,
)
from spicy_regs.witness_profiles_client import (
    DEFAULT_WITNESS_PROFILES_URL,
    USER_AGENT as WP_USER_AGENT,
    WitnessProfilesAudienceError,
    WitnessProfilesIntegrityError,
    WitnessProfilesUnavailableError,
    clear_witness_profiles_cache,
    load_witness_profiles_release,
    query_witness_disclosures,
    resolve_witness_profiles_url,
)


def _write_synthetic_spicyentities_publication(
    root: Path,
    *,
    base_url: str,
    lock_sha256: str | None = None,
    release_slug: str = "seed-v40-test",
    privacy_audit_passed: bool = True,
    table_audience: str = "publishable",
    witness_precision: str | None = None,
    row_audience: str = "publishable",
    tamper_parquet: str | None = None,
    override_base_url: str | None = None,
    override_table_url: tuple[str, str] | None = None,
) -> tuple[str, Path]:
    """Build a complete offline public SpicyEntities publication using DuckDB only."""
    lock_sha = lock_sha256 or ("e" * 64)
    se_root = root / "spicyentities"
    prefix = f"releases/{release_slug}"
    rel_dir = se_root / prefix
    rel_dir.mkdir(parents=True, exist_ok=True)

    people_path = rel_dir / "people.parquet"
    orgs_path = rel_dir / "organizations.parquet"
    ids_path = rel_dir / "entity_identifiers.parquet"
    res_path = rel_dir / "entity_resolution.parquet"
    rels_path = rel_dir / "projected_relationships.parquet"

    with duckdb.connect() as con:
        con.execute(
            f"""
            COPY (
                SELECT * FROM (VALUES
                    ('person:1111111111111111'::VARCHAR, 'Alice Witness'::VARCHAR, 'alice witness'::VARCHAR, 1975::BIGINT, 'industry_executive'::VARCHAR, 'active'::VARCHAR, 'publishable'::VARCHAR),
                    ('person:2222222222222222'::VARCHAR, 'Bob Former Official'::VARCHAR, 'bob former official'::VARCHAR, 1968::BIGINT, 'federal_official'::VARCHAR, 'active'::VARCHAR, 'publishable'::VARCHAR),
                    ('person:3333333333333333'::VARCHAR, 'Carol Academic'::VARCHAR, 'carol academic'::VARCHAR, 1980::BIGINT, 'researcher'::VARCHAR, 'active'::VARCHAR, 'publishable'::VARCHAR)
                ) AS t(person_id, canonical_name, normalized_name, birth_year, primary_role, status, audience)
            ) TO '{people_path}' (FORMAT PARQUET)
            """
        )

        con.execute(
            f"""
            COPY (
                SELECT * FROM (VALUES
                    ('org:aaaa1111aaaa1111'::VARCHAR, 'American Chemistry Council'::VARCHAR, 'trade_association'::VARCHAR, NULL::VARCHAR, 'DC'::VARCHAR, 'US'::VARCHAR, 'active'::VARCHAR, 'publishable'::VARCHAR),
                    ('org:bbbb2222bbbb2222'::VARCHAR, 'Department of Homeland Security'::VARCHAR, 'federal_agency'::VARCHAR, NULL::VARCHAR, 'DC'::VARCHAR, 'US'::VARCHAR, 'active'::VARCHAR, 'publishable'::VARCHAR),
                    ('org:cccc3333cccc3333'::VARCHAR, 'Apex Defense Holdings'::VARCHAR, 'corporation'::VARCHAR, NULL::VARCHAR, 'VA'::VARCHAR, 'US'::VARCHAR, 'active'::VARCHAR, 'publishable'::VARCHAR),
                    ('org:dddd4444dddd4444'::VARCHAR, 'Apex Defense PAC'::VARCHAR, 'pac'::VARCHAR, 'org:cccc3333cccc3333'::VARCHAR, 'VA'::VARCHAR, 'US'::VARCHAR, 'active'::VARCHAR, 'publishable'::VARCHAR)
                ) AS t(org_id, canonical_name, org_kind, parent_org_id, state, country, status, audience)
            ) TO '{orgs_path}' (FORMAT PARQUET)
            """
        )

        con.execute(
            f"""
            COPY (
                SELECT * FROM (VALUES
                    ('person'::VARCHAR, 'ct_witness_appearance'::VARCHAR, '001b9b673929e6a8'::VARCHAR, 'person:1111111111111111'::VARCHAR, NULL::VARCHAR, TRUE::BOOLEAN, DATE '2023-05-11', NULL::DATE),
                    ('person'::VARCHAR, 'ct_witness_appearance'::VARCHAR, '1122334455667788'::VARCHAR, 'person:old1111111111111'::VARCHAR, NULL::VARCHAR, FALSE::BOOLEAN, DATE '2024-03-14', NULL::DATE),
                    ('person'::VARCHAR, 'ct_witness_appearance'::VARCHAR, 'abcdef0123456789'::VARCHAR, 'person:3333333333333333'::VARCHAR, NULL::VARCHAR, TRUE::BOOLEAN, DATE '2025-02-01', NULL::DATE),
                    ('organization'::VARCHAR, 'federal_agencies'::VARCHAR, 'homeland-security-department'::VARCHAR, NULL::VARCHAR, 'org:bbbb2222bbbb2222'::VARCHAR, TRUE::BOOLEAN, NULL::DATE, NULL::DATE)
                ) AS t(entity_kind, source_system, source_identifier, person_id, org_id, is_primary, valid_from, valid_through)
            ) TO '{ids_path}' (FORMAT PARQUET)
            """
        )

        con.execute(
            f"""
            COPY (
                SELECT * FROM (VALUES
                    ('person:1111111111111111'::VARCHAR, 'person'::VARCHAR, 'active'::VARCHAR, 'current'::VARCHAR, 'person:1111111111111111'::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, 'publishable'::VARCHAR, DATE '2026-11-22'),
                    ('person:old1111111111111'::VARCHAR, 'person'::VARCHAR, 'merged'::VARCHAR, 'redirected'::VARCHAR, 'person:1111111111111111'::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, 'publishable'::VARCHAR, DATE '2026-11-22'),
                    ('person:2222222222222222'::VARCHAR, 'person'::VARCHAR, 'active'::VARCHAR, 'current'::VARCHAR, 'person:2222222222222222'::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, 'publishable'::VARCHAR, DATE '2026-11-22'),
                    ('person:3333333333333333'::VARCHAR, 'person'::VARCHAR, 'active'::VARCHAR, 'current'::VARCHAR, 'person:3333333333333333'::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, 'publishable'::VARCHAR, DATE '2026-11-22'),
                    ('org:aaaa1111aaaa1111'::VARCHAR, 'organization'::VARCHAR, 'active'::VARCHAR, 'current'::VARCHAR, 'org:aaaa1111aaaa1111'::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, 'publishable'::VARCHAR, DATE '2026-11-22'),
                    ('org:bbbb2222bbbb2222'::VARCHAR, 'organization'::VARCHAR, 'active'::VARCHAR, 'current'::VARCHAR, 'org:bbbb2222bbbb2222'::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, 'publishable'::VARCHAR, DATE '2026-11-22'),
                    ('org:cccc3333cccc3333'::VARCHAR, 'organization'::VARCHAR, 'active'::VARCHAR, 'current'::VARCHAR, 'org:cccc3333cccc3333'::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, 'publishable'::VARCHAR, DATE '2026-11-22'),
                    ('org:dddd4444dddd4444'::VARCHAR, 'organization'::VARCHAR, 'active'::VARCHAR, 'current'::VARCHAR, 'org:dddd4444dddd4444'::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, 'publishable'::VARCHAR, DATE '2026-11-22')
                ) AS t(entity_id, entity_kind, status, resolution_status, current_entity_id, successor_entity_ids, current_successor_entity_ids, audience, as_of)
            ) TO '{res_path}' (FORMAT PARQUET)
            """
        )

        con.execute(
            f"""
            COPY (
                SELECT * FROM (VALUES
                    (
                        'ct_witness_appearance:001b9b673929e6a8|testified_representing|org:aaaa1111aaaa1111'::VARCHAR,
                        DATE '2026-11-22', 'testified_representing'::VARCHAR,
                        'person'::VARCHAR, 'ct_witness_appearance'::VARCHAR, '001b9b673929e6a8'::VARCHAR, 'person:1111111111111111'::VARCHAR,
                        'organization'::VARCHAR, 'spicyentities'::VARCHAR, 'acc'::VARCHAR, 'org:aaaa1111aaaa1111'::VARCHAR,
                        'President and CEO'::VARCHAR, DATE '2023-05-11', DATE '2024-03-14',
                        FALSE::BOOLEAN, FALSE::BOOLEAN, 'congressional-tech:witness-appearances'::VARCHAR, 2::BIGINT, FALSE::BOOLEAN,
                        '{row_audience}'::VARCHAR
                    ),
                    (
                        'person:2222222222222222|former_official_of|org:bbbb2222bbbb2222'::VARCHAR,
                        DATE '2026-11-22', 'former_official_of'::VARCHAR,
                        'person'::VARCHAR, 'lda_lobbyist'::VARCHAR, '998877'::VARCHAR, 'person:2222222222222222'::VARCHAR,
                        'organization'::VARCHAR, 'federal_agencies'::VARCHAR, 'homeland-security-department'::VARCHAR, 'org:bbbb2222bbbb2222'::VARCHAR,
                        'Deputy Secretary'::VARCHAR, DATE '2019-01-01', DATE '2021-01-20',
                        FALSE::BOOLEAN, FALSE::BOOLEAN, 'lda:covered-positions'::VARCHAR, 3::BIGINT, FALSE::BOOLEAN,
                        'publishable'::VARCHAR
                    ),
                    (
                        'person:2222222222222222|appointed_to|org:bbbb2222bbbb2222'::VARCHAR,
                        DATE '2026-11-22', 'appointed_to'::VARCHAR,
                        'person'::VARCHAR, 'senate_nomination'::VARCHAR, 'PN-116-42'::VARCHAR, 'person:2222222222222222'::VARCHAR,
                        'organization'::VARCHAR, 'federal_agencies'::VARCHAR, 'homeland-security-department'::VARCHAR, 'org:bbbb2222bbbb2222'::VARCHAR,
                        'Deputy Secretary of Homeland Security'::VARCHAR, DATE '2019-01-01', NULL::DATE,
                        TRUE::BOOLEAN, TRUE::BOOLEAN, 'congress:nominations'::VARCHAR, 1::BIGINT, FALSE::BOOLEAN,
                        'publishable'::VARCHAR
                    ),
                    (
                        'org:dddd4444dddd4444|connected_organization|org:cccc3333cccc3333'::VARCHAR,
                        DATE '2026-11-22', 'connected_organization'::VARCHAR,
                        'organization'::VARCHAR, 'fec_committee'::VARCHAR, 'C00777777'::VARCHAR, 'org:dddd4444dddd4444'::VARCHAR,
                        'organization'::VARCHAR, 'sam'::VARCHAR, 'UEI123456789'::VARCHAR, 'org:cccc3333cccc3333'::VARCHAR,
                        'Connected Corporation'::VARCHAR, DATE '2022-01-01', NULL::DATE,
                        TRUE::BOOLEAN, TRUE::BOOLEAN, 'fec:committee-master'::VARCHAR, 4::BIGINT, FALSE::BOOLEAN,
                        'publishable'::VARCHAR
                    ),
                    (
                        'org:dddd4444dddd4444|ultimate_parent|org:cccc3333cccc3333'::VARCHAR,
                        DATE '2026-11-22', 'ultimate_parent'::VARCHAR,
                        'organization'::VARCHAR, 'sam'::VARCHAR, 'UEI999999999'::VARCHAR, 'org:dddd4444dddd4444'::VARCHAR,
                        'organization'::VARCHAR, 'sam'::VARCHAR, 'UEI123456789'::VARCHAR, 'org:cccc3333cccc3333'::VARCHAR,
                        NULL::VARCHAR, DATE '2025-01-01', NULL::DATE,
                        TRUE::BOOLEAN, TRUE::BOOLEAN, 'usaspending:prime-transaction-parent'::VARCHAR, 1::BIGINT, FALSE::BOOLEAN,
                        'publishable'::VARCHAR
                    )
                ) AS t(
                    relationship_key, as_of, relationship_type,
                    subject_kind, subject_system, subject_identifier, subject_entity_id,
                    object_kind, object_system, object_identifier, object_entity_id,
                    role_detail, valid_from, valid_through,
                    is_current, assumed_open, asserted_by, episode_count, conflict, audience
                )
            ) TO '{rels_path}' (FORMAT PARQUET)
            """
        )

        if witness_precision:
            # v54 added precision and per-episode evidence. Keep legacy fixtures unchanged.
            con.execute(f"CREATE TEMP TABLE rels AS SELECT * FROM read_parquet('{rels_path}')")
            con.execute("ALTER TABLE rels ADD COLUMN date_precision VARCHAR")
            con.execute("ALTER TABLE rels ADD COLUMN episode_evidence VARCHAR")
            con.execute(
                """
                UPDATE rels SET date_precision = ?, is_current = TRUE,
                    valid_from = DATE '2025-01-01', valid_through = DATE '2026-01-01',
                    episode_evidence = concat_ws(chr(30),
                        concat_ws(chr(31), '2025-01-01', '2025-01-01', ?, 'observed_span', asserted_by, 'ct:first'),
                        concat_ws(chr(31), '2026-01-01', '2026-01-01', ?, 'observed_span', asserted_by, 'ct:last'))
                WHERE relationship_type = 'testified_representing'
                """,
                [witness_precision] * 3,
            )
            con.execute(f"COPY rels TO '{rels_path}' (FORMAT PARQUET)")

    files_info = {
        "people": (people_path, 3),
        "organizations": (orgs_path, 4),
        "entity_identifiers": (ids_path, 4),
        "entity_resolution": (res_path, 8),
        "projected_relationships": (rels_path, 5),
    }

    tables_doc: dict[str, Any] = {}
    pub_base = override_base_url or f"{base_url.rstrip('/')}/spicyentities"
    for name, (fpath, nrows) in files_info.items():
        raw = fpath.read_bytes()
        sha = hashlib.sha256(raw).hexdigest()
        size = len(raw)
        if tamper_parquet == name:
            fpath.write_bytes(raw[:-1] + bytes([raw[-1] ^ 0xFF]))
        rel_path = f"{prefix}/{name}.parquet"
        url = f"{pub_base.rstrip('/')}/{rel_path}"
        if override_table_url and override_table_url[0] == name:
            url = override_table_url[1]
        tables_doc[name] = {
            "audience": table_audience if name == "projected_relationships" else "publishable",
            "bytes": size,
            "path": rel_path,
            "rowGroups": 1,
            "rows": nrows,
            "sha256": sha,
            "url": url,
        }

    pub_doc = {
        "schemaVersion": "spicyentities.publication.v1",
        "releaseId": f"urn:spicyentities:release:{release_slug}:test",
        "lockSha256": lock_sha,
        "publishedAt": "2026-12-09T13:33:42Z",
        "baseUrl": pub_base,
        "prefix": prefix,
        "statutoryNotice": "Public SpicyEntities export containing strictly audience='publishable' rows.",
        "privacyAudit": {
            "passed": privacy_audit_passed,
            "internalRowsDropped": 459809,
            "publishablePeople": 3,
            "publishableOrganizations": 4,
            "publishableRelationships": 5,
        },
        "tables": tables_doc,
    }
    (se_root / "publication.v1.json").write_bytes(json.dumps(pub_doc, indent=2).encode("utf-8"))
    return lock_sha, root


def _write_synthetic_witness_profiles_release(
    root: Path,
    *,
    base_origin: str,
    release_id: str = "c118-plus-substantive-all-test1",
    pointer_audience: str = "public",
    pii_passed: bool = True,
    pii_leaks_total: int = 0,
    receipt_pii_passed: bool = True,
    row_audience: str = "public",
    tamper_receipt: bool = False,
    tamper_parquet: str | None = None,
    override_base_url: str | None = None,
) -> tuple[str, Path]:
    """Build a complete offline public witness-profiles release using DuckDB only."""
    wp_root = root / "congressional-tech" / "witness-profiles"
    rel_dir = wp_root / "releases" / release_id
    rel_dir.mkdir(parents=True, exist_ok=True)

    career_path = rel_dir / "witness_career_claims.parquet"
    grants_path = rel_dir / "witness_grant_disclosures.parquet"

    with duckdb.connect() as con:
        con.execute(
            f"""
            COPY (
                SELECT * FROM (VALUES
                    (
                        'wcc_001'::VARCHAR, '001b9b673929e6a8'::VARCHAR, '{"1" * 64}'::VARCHAR,
                        'employment'::VARCHAR, 'American Chemistry Council'::VARCHAR, 'American Chemistry Council'::VARCHAR,
                        NULL::VARCHAR, NULL::VARCHAR, 'President and CEO'::VARCHAR, NULL::VARCHAR, NULL::VARCHAR,
                        2019::INTEGER, NULL::INTEGER, 'present'::VARCHAR, '2023-05-11'::VARCHAR,
                        'Position/Title: President and CEO, American Chemistry Council'::VARCHAR,
                        542::BIGINT, 603::BIGINT, TRUE::BOOLEAN, FALSE::BOOLEAN,
                        'accepted_at_appearance'::VARCHAR, 'witness-profiles-odcs@1'::VARCHAR, '{row_audience}'::VARCHAR
                    ),
                    (
                        'wcc_002'::VARCHAR, '001b9b673929e6a8'::VARCHAR, '{"1" * 64}'::VARCHAR,
                        'represented_entity'::VARCHAR, 'American Chemistry Council'::VARCHAR, 'American Chemistry Council'::VARCHAR,
                        NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, NULL::VARCHAR,
                        NULL::INTEGER, NULL::INTEGER, NULL::VARCHAR, '2023-05-11'::VARCHAR,
                        'Entity representing: American Chemistry Council'::VARCHAR,
                        710::BIGINT, 757::BIGINT, TRUE::BOOLEAN, FALSE::BOOLEAN,
                        'accepted_at_appearance'::VARCHAR, 'witness-profiles-odcs@1'::VARCHAR, 'public'::VARCHAR
                    ),
                    (
                        'wcc_003'::VARCHAR, '1122334455667788'::VARCHAR, '{"2" * 64}'::VARCHAR,
                        'fiduciary'::VARCHAR, 'Chemical Safety Board Foundation'::VARCHAR, 'Chemical Safety Board Foundation'::VARCHAR,
                        'American Chemistry Council'::VARCHAR, 'American Chemistry Council'::VARCHAR, 'Board Chair'::VARCHAR, NULL::VARCHAR, NULL::VARCHAR,
                        2021::INTEGER, 2024::INTEGER, NULL::VARCHAR, '2024-03-14'::VARCHAR,
                        'Board Chair, Chemical Safety Board Foundation'::VARCHAR,
                        120::BIGINT, 165::BIGINT, FALSE::BOOLEAN, FALSE::BOOLEAN,
                        'accepted_at_appearance'::VARCHAR, 'witness-profiles-odcs@1'::VARCHAR, 'public'::VARCHAR
                    ),
                    (
                        'wcc_004'::VARCHAR, 'abcdef0123456789'::VARCHAR, '{"3" * 64}'::VARCHAR,
                        'employment'::VARCHAR, 'Massachusetts Institute of Technology'::VARCHAR, 'MIT'::VARCHAR,
                        NULL::VARCHAR, NULL::VARCHAR, 'Professor of Computer Science'::VARCHAR, 'PhD'::VARCHAR, 'Computer Science'::VARCHAR,
                        2015::INTEGER, NULL::INTEGER, 'present'::VARCHAR, '2025-02-01'::VARCHAR,
                        'Professor of Computer Science, MIT'::VARCHAR,
                        40::BIGINT, 74::BIGINT, FALSE::BOOLEAN, FALSE::BOOLEAN,
                        'accepted_at_appearance'::VARCHAR, 'witness-profiles-odcs@1'::VARCHAR, 'public'::VARCHAR
                    )
                ) AS t(
                    claim_id, witness_key, body_sha, claim_type,
                    organization, normalized_organization, parent_body, normalized_parent_body,
                    role, degree_level, field_of_study, start_year, end_year, date_scope, as_of_date,
                    evidence_quote, byte_start, byte_end, on_ocr_page, ocr_repaired,
                    attachment_status, schema_version, audience
                )
            ) TO '{career_path}' (FORMAT PARQUET)
            """
        )

        con.execute(
            f"""
            COPY (
                SELECT * FROM (VALUES
                    (
                        'wgd_001'::VARCHAR, '001b9b673929e6a8'::VARCHAR, '{"1" * 64}'::VARCHAR,
                        'federal_grant_contract'::VARCHAR, 'FRA'::VARCHAR, 'Federal Railroad Administration'::VARCHAR,
                        'TRANSCAER'::VARCHAR, NULL::VARCHAR, 'grant'::VARCHAR,
                        '$100,000'::VARCHAR, 100000.0::DOUBLE, 'FY20'::VARCHAR, '2023-05-09'::VARCHAR,
                        'FY20 FRA Grant to TRANSCAER $100,000'::VARCHAR,
                        1581::BIGINT, 1617::BIGINT, TRUE::BOOLEAN, FALSE::BOOLEAN,
                        'accepted_at_appearance'::VARCHAR, 'witness-profiles-odcs@1'::VARCHAR, 'public'::VARCHAR
                    ),
                    (
                        'wgd_002'::VARCHAR, '1122334455667788'::VARCHAR, '{"2" * 64}'::VARCHAR,
                        'federal_grant_contract'::VARCHAR, 'DOE'::VARCHAR, 'Department of Energy'::VARCHAR,
                        'American Chemistry Council'::VARCHAR, NULL::VARCHAR, 'cooperative_agreement'::VARCHAR,
                        '$250,000'::VARCHAR, 250000.0::DOUBLE, 'FY23'::VARCHAR, '2024-03-12'::VARCHAR,
                        'FY23 DOE Cooperative Agreement $250,000'::VARCHAR,
                        400::BIGINT, 439::BIGINT, FALSE::BOOLEAN, TRUE::BOOLEAN,
                        'accepted_at_appearance'::VARCHAR, 'witness-profiles-odcs@1'::VARCHAR, 'public'::VARCHAR
                    ),
                    (
                        'wgd_003'::VARCHAR, 'abcdef0123456789'::VARCHAR, '{"3" * 64}'::VARCHAR,
                        'foreign_gov_payment'::VARCHAR, 'European Commission'::VARCHAR, 'European Commission'::VARCHAR,
                        'MIT'::VARCHAR, 'European Union Horizon Program'::VARCHAR, 'grant'::VARCHAR,
                        '$500,000'::VARCHAR, 500000.0::DOUBLE, 'FY24'::VARCHAR, '2025-01-29'::VARCHAR,
                        'European Commission Horizon Grant $500,000'::VARCHAR,
                        900::BIGINT, 942::BIGINT, FALSE::BOOLEAN, FALSE::BOOLEAN,
                        'accepted_at_appearance'::VARCHAR, 'witness-profiles-odcs@1'::VARCHAR, 'public'::VARCHAR
                    ),
                    (
                        'wgd_004'::VARCHAR, 'abcdef0123456789'::VARCHAR, '{"3" * 64}'::VARCHAR,
                        'federal_grant_contract'::VARCHAR, 'NSF'::VARCHAR, 'National Science Foundation'::VARCHAR,
                        'MIT'::VARCHAR, NULL::VARCHAR, 'grant'::VARCHAR,
                        'amount pending'::VARCHAR, NULL::DOUBLE, 'FY24'::VARCHAR, '2025-01-29'::VARCHAR,
                        'NSF Grant (amount pending)'::VARCHAR,
                        950::BIGINT, 976::BIGINT, FALSE::BOOLEAN, FALSE::BOOLEAN,
                        'accepted_at_appearance'::VARCHAR, 'witness-profiles-odcs@1'::VARCHAR, 'public'::VARCHAR
                    )
                ) AS t(
                    claim_id, witness_key, body_sha, disclosure_type,
                    funding_source, normalized_funding_source, recipient_entity, foreign_entity,
                    grant_or_contract_type, amount_raw, amount_usd, fiscal_years, signature_date_iso,
                    evidence_quote, byte_start, byte_end, on_ocr_page, ocr_repaired,
                    attachment_status, schema_version, audience
                )
            ) TO '{grants_path}' (FORMAT PARQUET)
            """
        )

    receipt_doc = {
        "pii_audit": {
            "passed": receipt_pii_passed,
            "career_claims": {"passed": receipt_pii_passed, "total_leaks": 0, "total_records": 4},
            "grant_disclosures": {"passed": receipt_pii_passed, "total_leaks": 0, "total_records": 4},
        },
        "refspec_join_key": "ct_witness_appearance",
        "schema_version": "witness-profiles-odcs@1",
    }
    receipt_bytes = json.dumps(receipt_doc, indent=2).encode("utf-8")
    receipt_path = rel_dir / "export_receipt.json"
    receipt_path.write_bytes(receipt_bytes)
    receipt_sha = hashlib.sha256(receipt_bytes).hexdigest()
    if tamper_receipt:
        receipt_path.write_bytes(receipt_bytes + b" ")

    career_raw = career_path.read_bytes()
    career_sha = hashlib.sha256(career_raw).hexdigest()
    career_size = len(career_raw)
    if tamper_parquet == "witness_career_claims":
        career_path.write_bytes(career_raw[:-1] + bytes([career_raw[-1] ^ 0xFF]))

    grants_raw = grants_path.read_bytes()
    grants_sha = hashlib.sha256(grants_raw).hexdigest()
    grants_size = len(grants_raw)
    if tamper_parquet == "witness_grant_disclosures":
        grants_path.write_bytes(grants_raw[:-1] + bytes([grants_raw[-1] ^ 0xFF]))

    rel_base_url = override_base_url or f"{base_origin.rstrip('/')}/congressional-tech/witness-profiles/releases/{release_id}/"
    pointer_doc = {
        "schema_version": "witness-profiles-release@1",
        "dataset": "congressional-tech-witness-profiles",
        "release_id": release_id,
        "cohort": "substantive-all",
        "audience": pointer_audience,
        "published_at_utc": "2026-12-09T13:37:14Z",
        "pointer_url": f"{base_origin.rstrip('/')}/congressional-tech/witness-profiles/current.json",
        "base_url": rel_base_url,
        "join_key": {
            "column": "witness_key",
            "concept_urn": "urn:ddk:legislative:concept:witness-key",
            "spicyentities_scheme": "ct_witness_appearance",
            "spicyentities_seed": "seed-v40",
        },
        "pii_audit": {
            "passed": pii_passed,
            "pii_leaks_total": pii_leaks_total,
        },
        "files": {
            "export_receipt.json": {"bytes": len(receipt_bytes), "sha256": receipt_sha},
            "witness_career_claims.parquet": {"bytes": career_size, "rows": 4, "sha256": career_sha},
            "witness_grant_disclosures.parquet": {"bytes": grants_size, "rows": 4, "sha256": grants_sha},
        },
    }
    (wp_root / "current.json").write_bytes(json.dumps(pointer_doc, indent=2).encode("utf-8"))
    return release_id, root


@contextmanager
def _serve_root(
    root: Path,
    *,
    status_override: int | list[int | None] | None = None,
    redirect_to: str | None = None,
):
    """Serve ``root`` over loopback HTTP while recording (path, User-Agent) pairs."""
    requests_seen: list[tuple[str, str]] = []
    status_box: list[int | None] = status_override if isinstance(status_override, list) else [status_override]

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802
            requests_seen.append((self.path, self.headers.get("User-Agent", "")))
            if redirect_to is not None:
                self.send_response(302)
                self.send_header("Location", redirect_to)
                self.end_headers()
                return
            if status_box[0] is not None:
                self.send_response(status_box[0])
                self.end_headers()
                self.wfile.write(b"forced failure")
                return
            rel = self.path.lstrip("/")
            target = (root / rel).resolve()
            if not target.is_file() or root.resolve() not in target.parents:
                self.send_response(404)
                self.end_headers()
                return
            data = target.read_bytes()
            self.send_response(200)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def log_message(self, format: str, *args: Any) -> None:
            return None

    httpd = ThreadingHTTPServer(("127.0.0.1", 0), partial(Handler))
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    try:
        port = httpd.server_address[1]
        yield f"http://127.0.0.1:{port}", requests_seen
    finally:
        httpd.shutdown()
        httpd.server_close()
        thread.join(timeout=5)


def _call_mcp_dict(mcp: Any, name: str, arguments: dict[str, Any]) -> dict[str, Any]:
    res = asyncio.run(mcp.call_tool(name, arguments))
    assert isinstance(res, CallToolResult)
    assert isinstance(res.structured_content, dict)
    return res.structured_content


# ---------------------------------------------------------------------------
# 1. Planted Negative Controls: Origin Allowlist / SSRF / Redirects / PyArrow
# ---------------------------------------------------------------------------


def test_runtime_clients_do_not_import_pyarrow():
    import subprocess

    # Verify in a fresh Python interpreter that importing both remote clients and mcp_server never loads pyarrow.
    env = {**os.environ, "PYTHONPATH": str(Path(se_mod.__file__).resolve().parents[1])}
    proc = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import sys, spicy_regs.spicyentities_remote_client, "
                "spicy_regs.witness_profiles_client, spicy_regs.mcp_server; "
                "assert 'pyarrow' not in sys.modules, 'pyarrow was imported'"
            ),
        ],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    # Also confirm source files never import pyarrow, polars, or pandas
    for mod_path in (Path(se_mod.__file__), Path(wp_mod.__file__)):
        source = mod_path.read_text(encoding="utf-8")
        assert "\nimport pyarrow" not in source
        assert "\nfrom pyarrow" not in source
        assert "\nimport polars" not in source
        assert "\nimport pandas" not in source


def test_origin_allowlist_and_ssrf_rejection_for_both_clients(monkeypatch):
    # Defaults always resolve to https://data.spicygov.ai even when SPICYREGS_DOMAIN is set to spicy-regs.dev
    monkeypatch.setenv("SPICYREGS_DOMAIN", "spicy-regs.dev")
    assert resolve_spicyentities_publication_url() == DEFAULT_SPICYENTITIES_PUBLICATION_URL
    assert resolve_witness_profiles_url() == DEFAULT_WITNESS_PROFILES_URL

    # Allowlisted custom path on https://data.spicygov.ai is accepted
    assert (
        resolve_spicyentities_publication_url("https://data.spicygov.ai/spicyentities/alt.json")
        == "https://data.spicygov.ai/spicyentities/alt.json"
    )
    assert (
        resolve_witness_profiles_url("https://data.spicygov.ai/congressional-tech/witness-profiles/alt.json")
        == "https://data.spicygov.ai/congressional-tech/witness-profiles/alt.json"
    )

    # Planted SSRF / bad-origin / traversal / credential / non-HTTPS negative controls
    bad_urls = (
        "https://evil.example/spicyentities/publication.v1.json",
        "https://data.spicygov.ai.evil.example/spicyentities/publication.v1.json",
        "https://169.254.169.254/latest/meta-data.json",
        "https://data.spicy-regs.dev/spicyentities/publication.v1.json",
        "http://data.spicygov.ai/spicyentities/publication.v1.json",
        "http://127.0.0.1:8080/spicyentities/publication.v1.json",  # loopback refused without opt-in
        "file:///etc/passwd.json",
        "https://user:pass@data.spicygov.ai/spicyentities/publication.v1.json",
        "https://@data.spicygov.ai/spicyentities/publication.v1.json",
        "https://data.spicygov.ai/spicyentities/publication.v1.json?token=1",
        "https://data.spicygov.ai/spicyentities/publication.v1.json#frag",
        "https://data.spicygov.ai/spicyentities/../secret/publication.v1.json",
        "https://data.spicygov.ai/spicyentities/%2e%2e/publication.v1.json",
        "https://data.spicygov.ai/spicyentities/'bad'/publication.v1.json",
        "https://data.spicygov.ai/spicyentities/not-json",
    )
    for bad in bad_urls:
        with pytest.raises(SpicyEntitiesIntegrityError):
            resolve_spicyentities_publication_url(bad)
        with pytest.raises(WitnessProfilesIntegrityError):
            resolve_witness_profiles_url(bad)


def test_cross_origin_pointer_payloads_and_http_redirects_fail_closed(tmp_path, monkeypatch):
    monkeypatch.setenv("SPICYENTITIES_ALLOW_LOOPBACK_HTTP", "1")
    monkeypatch.setenv("SPICYGOV_WITNESS_PROFILES_ALLOW_LOOPBACK_HTTP", "1")

    # 1. HTTP 302 redirect refused (follow_redirects=False)
    empty_root = tmp_path / "redir"
    empty_root.mkdir()
    with _serve_root(empty_root, redirect_to="https://evil.example/payload.json") as (origin, _):
        with pytest.raises(SpicyEntitiesUnavailableError, match="HTTP 302"):
            load_spicyentities_publication(pointer_url=f"{origin}/spicyentities/publication.v1.json")
        with pytest.raises(WitnessProfilesUnavailableError, match="HTTP 302"):
            load_witness_profiles_release(pointer_url=f"{origin}/congressional-tech/witness-profiles/current.json")

    # 2. Tampered cross-origin baseUrl or table url inside publication.v1.json
    se_root1 = tmp_path / "se-bad-base"
    with _serve_root(se_root1) as (origin, _):
        _write_synthetic_spicyentities_publication(
            se_root1, base_url=origin, override_base_url="https://evil.example/spicyentities"
        )
        with pytest.raises(SpicyEntitiesIntegrityError, match="baseUrl"):
            load_spicyentities_publication(pointer_url=f"{origin}/spicyentities/publication.v1.json")

    se_root2 = tmp_path / "se-bad-tbl-url"
    with _serve_root(se_root2) as (origin, _):
        _write_synthetic_spicyentities_publication(
            se_root2,
            base_url=origin,
            override_table_url=("projected_relationships", "https://evil.example/evil.parquet"),
        )
        with pytest.raises(SpicyEntitiesIntegrityError, match="same-origin"):
            load_spicyentities_publication(pointer_url=f"{origin}/spicyentities/publication.v1.json")

    # 3. Tampered cross-origin base_url inside witness-profiles current.json
    wp_root = tmp_path / "wp-bad-base"
    with _serve_root(wp_root) as (origin, _):
        _write_synthetic_witness_profiles_release(
            wp_root,
            base_origin=origin,
            override_base_url="https://evil.example/congressional-tech/witness-profiles/releases/c118-plus-substantive-all-test1/",
        )
        with pytest.raises(WitnessProfilesIntegrityError, match="same-origin"):
            load_witness_profiles_release(pointer_url=f"{origin}/congressional-tech/witness-profiles/current.json")


# ---------------------------------------------------------------------------
# 2. Planted Negative Controls: SHA-256 Mismatch, Audience, PII, Sandbox
# ---------------------------------------------------------------------------


def test_sha256_integrity_and_non_publishable_audience_fail_closed_spicyentities(tmp_path, monkeypatch):
    monkeypatch.setenv("SPICYENTITIES_ALLOW_LOOPBACK_HTTP", "1")

    # 1. privacyAudit.passed = False -> refused before any Parquet fetch
    r_audit = tmp_path / "se-audit-fail"
    with _serve_root(r_audit) as (origin, seen):
        _write_synthetic_spicyentities_publication(r_audit, base_url=origin, privacy_audit_passed=False)
        with pytest.raises(SpicyEntitiesAudienceError, match="privacyAudit"):
            load_spicyentities_publication(pointer_url=f"{origin}/spicyentities/publication.v1.json")
        assert not any(p.endswith(".parquet") for p, _ in seen)

    # 2. Pointer table audience='internal' -> refused before any Parquet fetch
    clear_spicyentities_remote_cache()
    r_aud = tmp_path / "se-aud-fail"
    with _serve_root(r_aud) as (origin, seen):
        _write_synthetic_spicyentities_publication(r_aud, base_url=origin, table_audience="internal")
        with pytest.raises(SpicyEntitiesAudienceError, match="audience='publishable'"):
            load_spicyentities_publication(pointer_url=f"{origin}/spicyentities/publication.v1.json")
        assert not any(p.endswith(".parquet") for p, _ in seen)

    # 3. SHA-256 mismatch on projected_relationships.parquet -> refused before os.replace
    clear_spicyentities_remote_cache()
    r_sha = tmp_path / "se-sha-fail"
    cache_sha = tmp_path / "cache-se-sha"
    with _serve_root(r_sha) as (origin, _):
        _write_synthetic_spicyentities_publication(r_sha, base_url=origin, tamper_parquet="projected_relationships")
        with pytest.raises(SpicyEntitiesIntegrityError, match="SHA-256 mismatch"):
            query_entity_relationships(
                entity_id="org:aaaa1111aaaa1111",
                pointer_url=f"{origin}/spicyentities/publication.v1.json",
                cache_dir=cache_sha,
            )
        assert list(cache_sha.rglob("*.parquet")) == []

    # 4. Row inside Parquet carries audience='internal_evidence_only' -> refused BEFORE os.replace!
    clear_spicyentities_remote_cache()
    r_row = tmp_path / "se-row-aud-fail"
    cache_row = tmp_path / "cache-se-row"
    replace_calls: list[tuple[Any, Any]] = []
    real_replace = os.replace

    def spy_replace(src: Any, dst: Any) -> None:
        replace_calls.append((src, dst))
        real_replace(src, dst)

    monkeypatch.setattr(os, "replace", spy_replace)
    with _serve_root(r_row) as (origin, _):
        _write_synthetic_spicyentities_publication(
            r_row, base_url=origin, row_audience="internal_evidence_only"
        )
        with pytest.raises(SpicyEntitiesAudienceError, match="audience != 'publishable'"):
            query_entity_relationships(
                entity_id="org:aaaa1111aaaa1111",
                pointer_url=f"{origin}/spicyentities/publication.v1.json",
                cache_dir=cache_row,
            )
        assert replace_calls == []
        assert list(cache_row.rglob("*.parquet")) == []


def test_sha256_integrity_and_non_public_audience_fail_closed_witness_profiles(tmp_path, monkeypatch):
    monkeypatch.setenv("SPICYGOV_WITNESS_PROFILES_ALLOW_LOOPBACK_HTTP", "1")

    # 1. Pointer audience='internal' -> refused before touching Parquet
    r_aud = tmp_path / "wp-aud"
    with _serve_root(r_aud) as (origin, seen):
        _write_synthetic_witness_profiles_release(r_aud, base_origin=origin, pointer_audience="internal")
        with pytest.raises(WitnessProfilesAudienceError, match="audience='public'"):
            load_witness_profiles_release(pointer_url=f"{origin}/congressional-tech/witness-profiles/current.json")
        assert not any(p.endswith(".parquet") for p, _ in seen)

    # 2. pii_audit.passed=False or pii_leaks_total > 0 -> refused
    clear_witness_profiles_cache()
    r_pii = tmp_path / "wp-pii"
    with _serve_root(r_pii) as (origin, _):
        _write_synthetic_witness_profiles_release(r_pii, base_origin=origin, pii_passed=True, pii_leaks_total=1)
        with pytest.raises(WitnessProfilesAudienceError, match="pii_audit"):
            load_witness_profiles_release(pointer_url=f"{origin}/congressional-tech/witness-profiles/current.json")

    # 3. export_receipt.json SHA-256 tampered -> refused
    clear_witness_profiles_cache()
    r_rec = tmp_path / "wp-rec-sha"
    with _serve_root(r_rec) as (origin, _):
        _write_synthetic_witness_profiles_release(r_rec, base_origin=origin, tamper_receipt=True)
        with pytest.raises(WitnessProfilesIntegrityError, match="export_receipt.json"):
            load_witness_profiles_release(pointer_url=f"{origin}/congressional-tech/witness-profiles/current.json")

    # 4. export_receipt.json pii_audit.passed=False -> refused
    clear_witness_profiles_cache()
    r_rec_pii = tmp_path / "wp-rec-pii"
    with _serve_root(r_rec_pii) as (origin, _):
        _write_synthetic_witness_profiles_release(r_rec_pii, base_origin=origin, receipt_pii_passed=False)
        with pytest.raises(WitnessProfilesAudienceError, match="export_receipt.json"):
            load_witness_profiles_release(pointer_url=f"{origin}/congressional-tech/witness-profiles/current.json")

    # 5. Parquet SHA-256 tampered -> refused, tampered file never cached
    clear_witness_profiles_cache()
    r_pq_sha = tmp_path / "wp-pq-sha"
    cache_sha = tmp_path / "cache-wp-sha"
    with _serve_root(r_pq_sha) as (origin, _):
        _write_synthetic_witness_profiles_release(
            r_pq_sha, base_origin=origin, tamper_parquet="witness_grant_disclosures"
        )
        with pytest.raises(WitnessProfilesIntegrityError, match="SHA-256 mismatch"):
            query_witness_disclosures(
                witness_key="001b9b673929e6a8",
                pointer_url=f"{origin}/congressional-tech/witness-profiles/current.json",
                cache_dir=cache_sha,
            )
        assert not any("witness_grant_disclosures" in p.name for p in cache_sha.rglob("*.parquet"))

    clear_witness_profiles_cache()
    r_cc_sha = tmp_path / "wp-cc-sha"
    cache_cc_sha = tmp_path / "cache-wp-cc-sha"
    with _serve_root(r_cc_sha) as (origin, _):
        _write_synthetic_witness_profiles_release(
            r_cc_sha, base_origin=origin, tamper_parquet="witness_career_claims"
        )
        with pytest.raises(WitnessProfilesIntegrityError, match="SHA-256 mismatch"):
            query_witness_disclosures(
                witness_key="001b9b673929e6a8",
                pointer_url=f"{origin}/congressional-tech/witness-profiles/current.json",
                cache_dir=cache_cc_sha,
            )
        assert list(cache_cc_sha.rglob("*.parquet")) == []

    # 6. Parquet row carries audience='internal' -> refused BEFORE os.replace!
    clear_witness_profiles_cache()
    r_row = tmp_path / "wp-row-aud"
    cache_row = tmp_path / "cache-wp-row"
    replace_calls: list[tuple[Any, Any]] = []
    real_replace = os.replace

    def spy_replace(src: Any, dst: Any) -> None:
        replace_calls.append((src, dst))
        real_replace(src, dst)

    monkeypatch.setattr(os, "replace", spy_replace)
    with _serve_root(r_row) as (origin, _):
        _write_synthetic_witness_profiles_release(r_row, base_origin=origin, row_audience="internal")
        with pytest.raises(WitnessProfilesAudienceError, match="audience != 'public'"):
            query_witness_disclosures(
                witness_key="001b9b673929e6a8",
                pointer_url=f"{origin}/congressional-tech/witness-profiles/current.json",
                cache_dir=cache_row,
            )
        assert replace_calls == []
        assert list(cache_row.rglob("*.parquet")) == []


def test_hardened_duckdb_sandbox_and_symlink_cache_rejection(tmp_path, monkeypatch):
    allowed_pq = tmp_path / "allowed.parquet"
    forbidden_pq = tmp_path / "forbidden.parquet"
    with duckdb.connect() as con:
        con.execute(f"COPY (SELECT 'publishable'::VARCHAR AS audience) TO '{allowed_pq}' (FORMAT PARQUET)")
        con.execute(f"COPY (SELECT 'secret'::VARCHAR AS audience) TO '{forbidden_pq}' (FORMAT PARQUET)")

    # Both clients lock DuckDB configuration and refuse external access outside allowed_paths
    for mod, err_cls in (
        (se_mod, SpicyEntitiesIntegrityError),
        (wp_mod, WitnessProfilesIntegrityError),
    ):
        with mod._open_hardened_duckdb((allowed_pq,)) as con:
            assert con.execute("SELECT current_setting('enable_external_access')").fetchone() == (False,)
            assert con.execute("SELECT current_setting('autoinstall_known_extensions')").fetchone() == (False,)
            assert con.execute("SELECT current_setting('autoload_known_extensions')").fetchone() == (False,)
            assert con.execute("SELECT current_setting('allow_persistent_secrets')").fetchone() == (False,)
            assert con.execute("SELECT current_setting('lock_configuration')").fetchone() == (True,)
            assert con.execute(f"SELECT audience FROM read_parquet('{allowed_pq}')").fetchone() == ("publishable",)

        with pytest.raises(err_cls, match="DuckDB read"):
            with mod._open_hardened_duckdb((allowed_pq,)) as con:
                con.execute(f"SELECT * FROM read_parquet('{forbidden_pq}')").fetchall()

    # Symlink cache_dir refused cleanly
    real_dir = tmp_path / "real_cache"
    real_dir.mkdir()
    symlink_dir = tmp_path / "symlink_cache"
    symlink_dir.symlink_to(real_dir)
    with pytest.raises(SpicyEntitiesIntegrityError, match="private directory"):
        se_mod._ensure_private_dir(symlink_dir)
    with pytest.raises(WitnessProfilesIntegrityError, match="private directory"):
        wp_mod._ensure_private_dir(symlink_dir)


# ---------------------------------------------------------------------------
# 3. Positive Flows + Parameterized SQL Safety: SpicyEntities Relationships
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("precision", ["year", "unknown", "exact_day"])
def test_entity_relationships_preserve_evidence_without_inventing_dates(tmp_path, monkeypatch, precision):
    monkeypatch.setenv("SPICYENTITIES_ALLOW_LOOPBACK_HTTP", "1")
    root = tmp_path / "srv"
    with _serve_root(root) as (origin, _):
        _write_synthetic_spicyentities_publication(root, base_url=origin, witness_precision=precision)
        monkeypatch.setenv("SPICYENTITIES_PUBLICATION_URL", f"{origin}/spicyentities/publication.v1.json")
        monkeypatch.setenv("SPICYENTITIES_CACHE_DIR", str(tmp_path / "cache"))
        mcp = server.build_server()
        args = {"relationship_type": "testified_representing"}
        [row] = _call_mcp_dict(mcp, "entity_relationships", args)["relationships"]
        assert row["role_detail"] == "President and CEO"
        # The first year of a Congress and a year in a page URL are not hearing dates.
        exact = precision == "exact_day"
        assert row["date_precision"] == ("exact_day" if exact else "unknown")
        assert all(e["date_precision"] == row["date_precision"] for e in row["episodes"])
        assert row["source_is_current"] is True
        assert [e["evidence_locator"] for e in row["episodes"]] == ["ct:first", "ct:last"]
        expected = ["2025-01-01", "2026-01-01"] if exact else [None, None]
        assert [row["valid_from"], row["valid_through"]] == expected
        assert [e["valid_from"] for e in row["episodes"]] == expected
        assert [e["valid_through"] for e in row["episodes"]] == expected
        assert row["is_current"] is (True if exact else None)
        current = _call_mcp_dict(mcp, "entity_relationships", {**args, "current_only": True})
        assert current["count"] == current["total_matching_relationships"] == int(exact)
        assert current["relationships"] == ([row] if exact else [])


def test_current_filter_distinguishes_observations_from_active_roles():
    # Only the dated confirmation itself is supported. A filing about a prior role
    # does not establish that the person still holds it. Keep other open roles.
    rows = """(SELECT * FROM (VALUES
        ('appointed_to', 'congress:nominations', DATE '2026-11-22', NULL, 'exact_day'),
        ('appointed_to', 'congress:nominations', DATE '2003-08-01', NULL, 'exact_day'),
        ('former_official_of', 'lda:covered-position', DATE '2025-01-01', DATE '2026-11-22', 'year'),
        ('judge_of', 'fjc:service', DATE '2020-06-15', NULL, 'exact_day')
    ) AS t(relationship_type, asserted_by, valid_from, valid_through, date_precision))"""
    scan = f"(SELECT *, TRUE AS is_current, DATE '2026-11-22' AS as_of FROM {rows})"
    with duckdb.connect() as con:
        result = con.execute(
            f"SELECT relationship_type, valid_from::VARCHAR, effective_current FROM {se_mod._qualified_relationships(scan)} "
            "ORDER BY relationship_type, valid_from"
        ).fetchall()
    assert result == [
        ("appointed_to", "2003-08-01", None),
        ("appointed_to", "2026-11-22", True),
        ("former_official_of", "2025-01-01", None),
        ("judge_of", "2020-06-15", True),
    ]


def test_relationship_dates_and_episode_integrity():
    assert se_mod._relationship_date("2021-01-03", "congress") == "2021"
    assert se_mod._relationship_date("2021-02-01", "month") == "2021-02"
    assert se_mod._relationship_date("2021-02-01", "mixed") is None
    record = "\x1f".join(["2021-02-01", "", "exact_day", "stated", "fjc:service", "fjc:judges"])
    [episode] = se_mod._relationship_episodes(record, 1)
    assert episode["valid_from"] == "2021-02-01"
    assert episode["valid_through"] is None
    with pytest.raises(SpicyEntitiesIntegrityError, match="count"):
        se_mod._relationship_episodes(record, 2)
    with pytest.raises(SpicyEntitiesIntegrityError, match="Malformed"):
        se_mod._relationship_episodes("invalid", 1)


def test_entity_relationships_queries_redirects_caching_and_sql_safety(tmp_path, monkeypatch):
    monkeypatch.setenv("SPICYENTITIES_ALLOW_LOOPBACK_HTTP", "1")
    srv_root = tmp_path / "srv"
    cache_dir = tmp_path / "se-cache"

    with _serve_root(srv_root) as (origin, seen):
        lock_sha, _ = _write_synthetic_spicyentities_publication(srv_root, base_url=origin)
        pointer_url = f"{origin}/spicyentities/publication.v1.json"

        # 1. Query by org_id (incoming testified_representing)
        acc = query_entity_relationships(
            entity_id="org:aaaa1111aaaa1111",
            relationship_type="testified_representing",
            pointer_url=pointer_url,
            cache_dir=cache_dir,
        )
        assert acc["status"] == "ok"
        assert acc["found"] is True
        assert acc["entity"]["canonical_name"] == "American Chemistry Council"
        assert acc["entity"]["org_kind"] == "trade_association"
        assert acc["total_matching_relationships"] == 1
        assert acc["relationship_type_counts"] == {"testified_representing": 1}
        rel = acc["relationships"][0]
        assert rel["direction"] == "incoming"
        assert rel["counterparty"]["entity_id"] == "person:1111111111111111"
        assert rel["counterparty"]["canonical_name"] == "Alice Witness"
        assert rel["counterparty"]["primary_role"] == "industry_executive"
        assert rel["role_detail"] == "President and CEO"
        assert rel["valid_from"] == "2023-05-11"
        assert rel["valid_through"] == "2024-03-14"
        assert rel["episode_count"] == 2
        assert rel["date_precision"] is None
        assert rel["episodes"] == []
        assert acc["privacy"]["audience"] == "publishable"
        assert acc["provenance"]["lock_sha256"] == lock_sha

        # Every HTTP request sent our explicit User-Agent; cached files are 0o400
        assert seen
        assert all(ua == SE_USER_AGENT for _, ua in seen)
        cached_files = list(cache_dir.rglob("*.parquet"))
        assert len(cached_files) == 4
        assert all(stat.S_IMODE(p.stat().st_mode) == 0o400 for p in cached_files)

        # 2. Superseded/redirected person_id resolves through entity_resolution -> current_entity_id with 0 extra HTTP!
        http_before = len(seen)
        redirected = query_entity_relationships(
            entity_id="person:old1111111111111",
            pointer_url=pointer_url,
            cache_dir=cache_dir,
        )
        assert len(seen) == http_before
        assert redirected["found"] is True
        assert redirected["entity"]["requested_entity_id"] == "person:old1111111111111"
        assert redirected["entity"]["entity_id"] == "person:1111111111111111"
        assert redirected["entity"]["canonical_name"] == "Alice Witness"
        assert redirected["count"] == 1
        assert redirected["relationships"][0]["direction"] == "outgoing"
        assert redirected["relationships"][0]["counterparty"]["canonical_name"] == "American Chemistry Council"

        # 3. Multiple relationship types + current_only + org-to-org (connected_organization & ultimate_parent)
        bob_all = query_entity_relationships(
            entity_id="person:2222222222222222", pointer_url=pointer_url, cache_dir=cache_dir
        )
        assert bob_all["relationship_type_counts"] == {"appointed_to": 1, "former_official_of": 1}
        bob_cur = query_entity_relationships(
            entity_id="person:2222222222222222", current_only=True, pointer_url=pointer_url, cache_dir=cache_dir
        )
        confirmation = next(r for r in bob_all["relationships"] if r["relationship_type"] == "appointed_to")
        assert confirmation["source_is_current"] is True and confirmation["is_current"] is None
        assert confirmation["valid_from"] == "2019-01-01"
        assert bob_cur["count"] == bob_cur["total_matching_relationships"] == 0
        assert bob_cur["relationships"] == []

        apex_in = query_entity_relationships(
            entity_id="org:cccc3333cccc3333",
            direction="incoming",
            pointer_url=pointer_url,
            cache_dir=cache_dir,
        )
        assert apex_in["relationship_type_counts"] == {"connected_organization": 1, "ultimate_parent": 1}
        assert all(r["counterparty"]["canonical_name"] == "Apex Defense PAC" for r in apex_in["relationships"])

        # 4. Counterparty name search without entity_id
        by_name = query_entity_relationships(
            relationship_type="testified_representing",
            counterparty_name="Chemistry",
            pointer_url=pointer_url,
            cache_dir=cache_dir,
        )
        assert by_name["count"] == 1
        assert by_name["relationships"][0]["subject"]["canonical_name"] == "Alice Witness"

        # 5. Missing entity returns clean empty result
        missing = query_entity_relationships(
            entity_id="org:9999999999999999", pointer_url=pointer_url, cache_dir=cache_dir
        )
        assert missing["status"] == "ok"
        assert missing["found"] is False
        assert missing["count"] == 0
        assert missing["relationships"] == []

        # 6. Planted parameterized SQL & LIKE-wildcard injection negative controls
        for adversarial in ("%", "_", "' OR 1=1 --", "'; DROP TABLE projected_relationships; --"):
            adv = query_entity_relationships(
                counterparty_name=adversarial, pointer_url=pointer_url, cache_dir=cache_dir
            )
            assert adv["status"] == "ok"
            assert adv["count"] == 0


# ---------------------------------------------------------------------------
# 4. Positive Flows + SpicyEntities Bridging + SQL Safety: Witness Disclosures
# ---------------------------------------------------------------------------


def test_witness_disclosures_all_query_modes_and_bridging(tmp_path, monkeypatch):
    monkeypatch.setenv("SPICYENTITIES_ALLOW_LOOPBACK_HTTP", "1")
    monkeypatch.setenv("SPICYGOV_WITNESS_PROFILES_ALLOW_LOOPBACK_HTTP", "1")
    srv_root = tmp_path / "srv"
    se_cache = tmp_path / "se-cache"
    wp_cache = tmp_path / "wp-cache"

    with _serve_root(srv_root) as (origin, seen):
        _write_synthetic_spicyentities_publication(srv_root, base_url=origin)
        rel_id, _ = _write_synthetic_witness_profiles_release(srv_root, base_origin=origin)
        se_url = f"{origin}/spicyentities/publication.v1.json"
        wp_url = f"{origin}/congressional-tech/witness-profiles/current.json"

        # 1. Query by witness_key -> career claims + grants + grounded evidence + SpicyEntities identity enrichment
        by_key = query_witness_disclosures(
            witness_key="001B9B673929E6A8",  # uppercase normalized to lowercase
            pointer_url=wp_url,
            cache_dir=wp_cache,
            spicyentities_pointer_url=se_url,
            spicyentities_cache_dir=se_cache,
        )
        assert by_key["status"] == "ok"
        assert by_key["found"] is True
        assert by_key["person"]["person_id"] == "person:1111111111111111"
        assert by_key["person"]["canonical_name"] == "Alice Witness"
        assert by_key["totals"]["total_career_claims"] == 2
        assert by_key["totals"]["total_grant_disclosures"] == 1
        assert by_key["totals"]["total_disclosed_usd"] == 100000.0
        assert by_key["totals"]["federal_grant_contract_usd"] == 100000.0
        assert by_key["totals"]["foreign_gov_payment_usd"] == 0.0
        assert by_key["grant_disclosures"][0]["evidence"]["body_sha"] == "1" * 64
        assert by_key["grant_disclosures"][0]["evidence"]["byte_start"] == 1581
        assert by_key["grant_disclosures"][0]["evidence"]["on_ocr_page"] is True
        assert by_key["privacy"]["audience"] == "public"
        assert by_key["privacy"]["pii_leaks_total"] == 0
        assert by_key["provenance"]["release_id"] == rel_id
        assert "spicyentities_provenance" in by_key["provenance"]

        # Verify explicit User-Agent headers & 0o400 cached Parquets
        wp_uas = [ua for path, ua in seen if "witness-profiles" in path]
        assert wp_uas and all(ua == WP_USER_AGENT for ua in wp_uas)
        assert all(stat.S_IMODE(p.stat().st_mode) == 0o400 for p in wp_cache.rglob("*.parquet"))

        # 2. Query by canonical person_id -> merges BOTH witness_keys (including redirected person:old111... -> person:111...)!
        by_person = query_witness_disclosures(
            person_id="person:old1111111111111",
            pointer_url=wp_url,
            cache_dir=wp_cache,
            spicyentities_pointer_url=se_url,
            spicyentities_cache_dir=se_cache,
        )
        assert by_person["found"] is True
        assert by_person["person"]["person_id"] == "person:1111111111111111"
        assert sorted(by_person["person"]["witness_keys"]) == ["001b9b673929e6a8", "1122334455667788"]
        assert by_person["totals"]["total_career_claims"] == 3
        assert by_person["totals"]["total_grant_disclosures"] == 2
        assert by_person["totals"]["distinct_witness_keys"] == 2
        assert by_person["totals"]["total_disclosed_usd"] == 350000.0

        # 3. Query by organization -> matches career claims + both direct & witness-linked grants
        by_org = query_witness_disclosures(
            organization="American Chemistry Council",
            pointer_url=wp_url,
            cache_dir=wp_cache,
            spicyentities_pointer_url=se_url,
            spicyentities_cache_dir=se_cache,
        )
        assert by_org["found"] is True
        assert by_org["totals"]["total_career_claims"] == 3
        assert by_org["totals"]["total_grant_disclosures"] == 2
        assert by_org["totals"]["total_disclosed_usd"] == 350000.0

        # 4. Query by funding_source / disclosure_type='foreign_gov_payment' / min_amount_usd / NULL amount tracking
        by_foreign = query_witness_disclosures(
            disclosure_type="foreign_gov_payment",
            min_amount_usd=400000.0,
            pointer_url=wp_url,
            cache_dir=wp_cache,
            spicyentities_pointer_url=se_url,
            spicyentities_cache_dir=se_cache,
        )
        assert by_foreign["found"] is True
        assert by_foreign["totals"]["total_grant_disclosures"] == 1
        assert by_foreign["totals"]["foreign_gov_payment_usd"] == 500000.0
        assert by_foreign["totals"]["federal_grant_contract_usd"] == 0.0
        assert by_foreign["grant_disclosures"][0]["foreign_entity"] == "European Union Horizon Program"
        assert by_foreign["witness_identities"]["abcdef0123456789"]["canonical_name"] == "Carol Academic"

        by_nsf = query_witness_disclosures(
            funding_source="National Science Foundation",
            pointer_url=wp_url,
            cache_dir=wp_cache,
            spicyentities_pointer_url=se_url,
            spicyentities_cache_dir=se_cache,
        )
        assert by_nsf["found"] is True
        assert by_nsf["totals"]["disclosures_with_amount_usd"] == 0
        assert by_nsf["totals"]["disclosures_without_amount_usd"] == 1
        assert by_nsf["totals"]["total_disclosed_usd"] == 0.0
        assert by_nsf["grant_disclosures"][0]["amount_usd"] is None
        assert by_nsf["grant_disclosures"][0]["amount_raw"] == "amount pending"

        # 5. Missing witness_key & person_id without ct_witness_appearance keys return clean empty results
        missing_wk = query_witness_disclosures(
            witness_key="ffffffffffffffff",
            pointer_url=wp_url,
            cache_dir=wp_cache,
            spicyentities_pointer_url=se_url,
            spicyentities_cache_dir=se_cache,
        )
        assert missing_wk["status"] == "ok"
        assert missing_wk["found"] is False
        assert missing_wk["totals"]["total_disclosed_usd"] == 0.0

        no_wit_person = query_witness_disclosures(
            person_id="person:2222222222222222",
            pointer_url=wp_url,
            cache_dir=wp_cache,
            spicyentities_pointer_url=se_url,
            spicyentities_cache_dir=se_cache,
        )
        assert no_wit_person["status"] == "ok"
        assert no_wit_person["found"] is False
        assert no_wit_person["person"]["canonical_name"] == "Bob Former Official"

        # 6. Planted parameterized SQL & LIKE-wildcard injection negative controls
        for adversarial in ("%", "_", "' OR 1=1 --", "'; DROP TABLE witness_grant_disclosures; --"):
            adv_org = query_witness_disclosures(
                organization=adversarial,
                pointer_url=wp_url,
                cache_dir=wp_cache,
                spicyentities_pointer_url=se_url,
                spicyentities_cache_dir=se_cache,
            )
            assert adv_org["found"] is False
            adv_funder = query_witness_disclosures(
                funding_source=adversarial,
                pointer_url=wp_url,
                cache_dir=wp_cache,
                spicyentities_pointer_url=se_url,
                spicyentities_cache_dir=se_cache,
            )
            assert adv_funder["found"] is False

    # 7. Graceful partial degradation: witness_key query still succeeds if SpicyEntities returns HTTP 503!
    clear_spicyentities_remote_cache()
    clear_witness_profiles_cache()
    wp_only_root = tmp_path / "wp-only"
    down_root = tmp_path / "down"
    down_root.mkdir()
    with (
        _serve_root(wp_only_root) as (wp_origin, _),
        _serve_root(down_root, status_override=503) as (se_down_origin, _),
    ):
        _write_synthetic_witness_profiles_release(wp_only_root, base_origin=wp_origin)
        partial_res = query_witness_disclosures(
            witness_key="001b9b673929e6a8",
            pointer_url=f"{wp_origin}/congressional-tech/witness-profiles/current.json",
            cache_dir=tmp_path / "wp-cache-partial",
            spicyentities_pointer_url=f"{se_down_origin}/spicyentities/publication.v1.json",
            spicyentities_cache_dir=tmp_path / "se-cache-down",
        )
        assert partial_res["status"] == "ok"
        assert partial_res["found"] is True
        assert partial_res["totals"]["total_disclosed_usd"] == 100000.0
        assert partial_res["person_resolution"]["status"] == "unavailable"


# ---------------------------------------------------------------------------
# 5. End-to-End MCP Tools, Hints, Graceful Degradation, and DuckDB SQL Views
# ---------------------------------------------------------------------------


def test_mcp_tools_invocation_hints_and_graceful_503_degradation(tmp_path, monkeypatch):
    monkeypatch.setenv("SPICYENTITIES_ALLOW_LOOPBACK_HTTP", "1")
    monkeypatch.setenv("SPICYGOV_WITNESS_PROFILES_ALLOW_LOOPBACK_HTTP", "1")
    monkeypatch.setenv("SPICYENTITIES_CACHE_DIR", str(tmp_path / "se-cache"))
    monkeypatch.setenv("SPICYGOV_WITNESS_PROFILES_CACHE_DIR", str(tmp_path / "wp-cache"))
    srv_root = tmp_path / "srv"

    async def exercise_live(origin: str) -> None:
        monkeypatch.setenv("SPICYENTITIES_PUBLICATION_URL", f"{origin}/spicyentities/publication.v1.json")
        monkeypatch.setenv(
            "SPICYGOV_WITNESS_PROFILES_URL", f"{origin}/congressional-tech/witness-profiles/current.json"
        )
        mcp = server.build_server()
        transport = InMemoryTransport(mcp)
        async with Client(transport, mode="legacy") as client:
            tools = {t.name: t for t in (await client.list_tools()).tools}
            assert "entity_relationships" in tools
            assert "witness_disclosures" in tools
            assert "audience='publishable'" in (tools["entity_relationships"].description or "")
            assert "audience='public'" in (tools["witness_disclosures"].description or "")

            # Live entity_relationships via MCP
            rel_res = await client.call_tool(
                "entity_relationships",
                {"entity_id": "org:aaaa1111aaaa1111", "relationship_type": "testified_representing"},
            )
            assert not rel_res.is_error
            assert isinstance(rel_res.structured_content, dict)
            assert rel_res.structured_content["count"] == 1
            assert rel_res.structured_content["relationships"][0]["counterparty"]["canonical_name"] == "Alice Witness"

            for judicial_type in ("judge_of", "appointed_by"):
                result = await client.call_tool("entity_relationships", {"relationship_type": judicial_type})
                assert not result.is_error
                assert result.structured_content["count"] == 0

            # Misspelled relationship_type -> self-correcting mcp_hints
            bad_rel = await client.call_tool(
                "entity_relationships",
                {"entity_id": "org:aaaa1111aaaa1111", "relationship_type": "testified_rep"},
            )
            assert bad_rel.is_error is True
            assert isinstance(bad_rel.structured_content, dict)
            assert "testified_representing" in bad_rel.structured_content["hints"][0]["suggestions"]

            # Invalid entity_id -> parameter hint
            bad_eid = await client.call_tool("entity_relationships", {"entity_id": "NOT_AN_ID"})
            assert bad_eid.is_error is True
            assert bad_eid.structured_content["hints"][0]["kind"] == "invalid_entity_id"

            # Missing all filters -> parameter hint
            no_filter_rel = await client.call_tool("entity_relationships", {})
            assert no_filter_rel.is_error is True
            assert no_filter_rel.structured_content["hints"][0]["kind"] == "missing_filter"

            # Live witness_disclosures by person_id via MCP (bridged through SpicyEntities)
            wit_res = await client.call_tool("witness_disclosures", {"person_id": "person:1111111111111111"})
            assert not wit_res.is_error
            assert isinstance(wit_res.structured_content, dict)
            assert wit_res.structured_content["found"] is True
            assert wit_res.structured_content["totals"]["total_disclosed_usd"] == 350000.0

            # Invalid witness_key, invalid person_id, bad claim_type, missing filters -> parameter hints
            bad_wk = await client.call_tool("witness_disclosures", {"witness_key": "not-16-hex"})
            assert bad_wk.is_error is True
            assert bad_wk.structured_content["hints"][0]["kind"] == "invalid_witness_key"

            bad_pid = await client.call_tool("witness_disclosures", {"person_id": "org:aaaa1111aaaa1111"})
            assert bad_pid.is_error is True
            assert bad_pid.structured_content["hints"][0]["kind"] == "invalid_person_id"

            bad_ct = await client.call_tool("witness_disclosures", {"claim_type": "employmnt"})
            assert bad_ct.is_error is True
            assert "employment" in bad_ct.structured_content["hints"][0]["suggestions"]

            no_filter_wit = await client.call_tool("witness_disclosures", {})
            assert no_filter_wit.is_error is True
            assert no_filter_wit.structured_content["hints"][0]["kind"] == "missing_filter"

    with _serve_root(srv_root) as (origin, _):
        _write_synthetic_spicyentities_publication(srv_root, base_url=origin)
        _write_synthetic_witness_profiles_release(srv_root, base_origin=origin)
        asyncio.run(exercise_live(origin))

    # Graceful degradation on HTTP 503 for both tools
    clear_spicyentities_remote_cache()
    clear_witness_profiles_cache()
    with _serve_root(srv_root, status_override=503) as (down_origin, _):
        monkeypatch.setenv("SPICYENTITIES_PUBLICATION_URL", f"{down_origin}/spicyentities/publication.v1.json")
        monkeypatch.setenv(
            "SPICYGOV_WITNESS_PROFILES_URL", f"{down_origin}/congressional-tech/witness-profiles/current.json"
        )
        mcp = server.build_server()
        rel_down = _call_mcp_dict(mcp, "entity_relationships", {"entity_id": "org:aaaa1111aaaa1111"})
        assert rel_down["status"] == "unavailable"
        assert rel_down["error_kind"] == SpicyEntitiesUnavailableError.__name__

        wit_down = _call_mcp_dict(mcp, "witness_disclosures", {"witness_key": "001b9b673929e6a8"})
        assert wit_down["status"] == "unavailable"
        assert wit_down["error_kind"] == WitnessProfilesUnavailableError.__name__


def test_mcp_duckdb_views_discovery_describe_query_and_warm_rollover(tmp_path, monkeypatch):
    monkeypatch.setenv("SPICYENTITIES_ALLOW_LOOPBACK_HTTP", "1")
    monkeypatch.setenv("SPICYGOV_WITNESS_PROFILES_ALLOW_LOOPBACK_HTTP", "1")
    monkeypatch.setenv("SPICYENTITIES_CACHE_DIR", str(tmp_path / "se-cache"))
    monkeypatch.setenv("SPICYGOV_WITNESS_PROFILES_CACHE_DIR", str(tmp_path / "wp-cache"))
    monkeypatch.setenv("SPICYENTITIES_PUBLICATION_TTL", "0")
    monkeypatch.setenv("SPICYGOV_WITNESS_PROFILES_TTL", "0")

    now = [100.0]
    monkeypatch.setattr(server, "_monotonic", lambda: now[0])
    monkeypatch.setattr(server, "DATA_DIR", None)
    monkeypatch.setattr(server, "TABLES", ())
    monkeypatch.setattr(server, "R2_BASE_URL", str(tmp_path / "r2"))
    monkeypatch.setattr(server, "_resolve_catalog_config", lambda: None)
    monkeypatch.setattr(server, "load_public_http", lambda *_a, **_k: None)
    monkeypatch.setattr(server, "_read_publication", lambda: server._Publication(publication.empty_index(), None, None))
    server._reset_connection_cache()

    srv_root = tmp_path / "srv"
    status_box: list[int | None] = [None]
    with _serve_root(srv_root, status_override=status_box) as (origin, seen):
        lock1, _ = _write_synthetic_spicyentities_publication(srv_root, base_url=origin, lock_sha256="1" * 64)
        rel1, _ = _write_synthetic_witness_profiles_release(srv_root, base_origin=origin, release_id="rel-v1")
        monkeypatch.setenv("SPICYENTITIES_PUBLICATION_URL", f"{origin}/spicyentities/publication.v1.json")
        monkeypatch.setenv(
            "SPICYGOV_WITNESS_PROFILES_URL", f"{origin}/congressional-tech/witness-profiles/current.json"
        )
        mcp = server.build_server()

        # 1. list_sources discovers all 3 public views with ZERO Parquet downloads!
        overview = _call_mcp_dict(mcp, "list_sources", {})
        assert overview["spicyentities_public"]["status"] == "bound"
        assert overview["spicyentities_public"]["tables"] == 1
        assert overview["witness_profiles"]["status"] == "bound"
        assert overview["witness_profiles"]["release_id"] == rel1
        assert overview["witness_profiles"]["tables"] == 2
        ref_subject = next(g for g in overview["subjects"] if g["subject"] == "reference")
        cong_subject = next(g for g in overview["subjects"] if g["subject"] == "congress")
        assert "spicyentities_projected_relationships" in ref_subject["tables"]
        assert {"witness_career_claims", "witness_grant_disclosures"} <= set(cong_subject["tables"])
        assert not any(p.endswith(".parquet") for p, _ in seen)
        gen_v1 = overview["generation"]

        # 2. describe_table returns full schema, privacy, and SHA-256 provenance
        desc_rel = _call_mcp_dict(mcp, "describe_table", {"table": "spicyentities_projected_relationships"})
        assert desc_rel["available"] is True
        assert desc_rel["publication"]["status"] == "spicyentities_publication"
        assert desc_rel["publication"]["lock_sha256"] == lock1
        assert desc_rel["privacy"]["audience"] == "publishable"

        desc_gd = _call_mcp_dict(mcp, "describe_table", {"table": "witness_grant_disclosures"})
        assert desc_gd["available"] is True
        assert desc_gd["publication"]["status"] == "witness_profiles_release"
        assert desc_gd["publication"]["release_id"] == rel1
        assert desc_gd["privacy"]["pii_leaks_total"] == 0

        # 3. query_sql joins across spicyentities_projected_relationships and witness_grant_disclosures!
        sql_res = _call_mcp_dict(
            mcp,
            "query_sql",
            {
                "sql": (
                    "SELECT r.subject_entity_id, r.role_detail, g.funding_source, g.amount_usd "
                    "FROM spicyentities_projected_relationships r "
                    "JOIN witness_grant_disclosures g "
                    "  ON r.subject_system = 'ct_witness_appearance' AND r.subject_identifier = g.witness_key "
                    "WHERE r.relationship_type = 'testified_representing'"
                )
            },
        )
        assert sql_res["rows"] == [["person:1111111111111111", "President and CEO", "FRA", 100000.0]]
        assert sql_res["publication"]["spicyentities_projected_relationships"]["status"] == "spicyentities_publication"
        assert sql_res["publication"]["witness_grant_disclosures"]["status"] == "witness_profiles_release"

        # 4. Unrelated query makes ZERO network calls to SpicyEntities or witness-profiles
        server._reset_connection_cache()
        calls_before = len(seen)
        literal = _call_mcp_dict(mcp, "query_sql", {"sql": "SELECT 42 AS answer"})
        assert literal["rows"] == [[42]]
        assert len(seen) == calls_before

        # 5. Warm rollover when witness-profiles publishes rel-v2
        _write_synthetic_witness_profiles_release(srv_root, base_origin=origin, release_id="rel-v2")
        now[0] += server._CONNECTION_TTL_SECONDS + 1.0
        rolled = _call_mcp_dict(mcp, "list_sources", {})
        assert rolled["witness_profiles"]["release_id"] == "rel-v2"
        assert rolled["generation"] != gen_v1

    server._reset_connection_cache()


def test_cloudflare_config_renders_and_validates_new_pointer_urls(monkeypatch):
    monkeypatch.setenv("SPICYREGS_DOMAIN", "spicygov.ai")
    rendered = render_cloudflare_config.render_config()
    parsed = json.loads(re.sub(r"^\s*//.*$", "", rendered, flags=re.MULTILINE))
    assert parsed["vars"]["SPICYENTITIES_PUBLICATION_URL"] == ""
    assert parsed["vars"]["SPICYGOV_WITNESS_PROFILES_URL"] == ""

    se_custom = "https://data.spicygov.ai/spicyentities/publication.v1.json"
    wp_custom = "https://data.spicygov.ai/congressional-tech/witness-profiles/current.json"
    monkeypatch.setenv("SPICYENTITIES_PUBLICATION_URL", se_custom)
    monkeypatch.setenv("SPICYGOV_WITNESS_PROFILES_URL", wp_custom)
    rendered_custom = render_cloudflare_config.render_config()
    parsed_custom = json.loads(re.sub(r"^\s*//.*$", "", rendered_custom, flags=re.MULTILINE))
    assert parsed_custom["vars"]["SPICYENTITIES_PUBLICATION_URL"] == se_custom
    assert parsed_custom["vars"]["SPICYGOV_WITNESS_PROFILES_URL"] == wp_custom

    for bad_url in (
        "https://evil.example/spicyentities/publication.v1.json",
        "https://data.spicygov.ai.evil.example/current.json",
        "http://data.spicygov.ai/spicyentities/publication.v1.json",
        "https://user:pass@data.spicygov.ai/spicyentities/publication.v1.json",
        "https://data.spicygov.ai/spicyentities/../publication.v1.json",
        "https://data.spicygov.ai/spicyentities/%2e%2e/publication.v1.json",
        "https://data.spicygov.ai/spicyentities/publication.v1.json?x=1",
        "https://data.spicygov.ai/spicyentities/publication.v1.json#frag",
        "https://data.spicygov.ai/spicyentities/not-json",
    ):
        monkeypatch.setenv("SPICYENTITIES_PUBLICATION_URL", bad_url)
        monkeypatch.delenv("SPICYGOV_WITNESS_PROFILES_URL", raising=False)
        with pytest.raises(ValueError, match="SPICYENTITIES_PUBLICATION_URL"):
            render_cloudflare_config.render_config()

        monkeypatch.delenv("SPICYENTITIES_PUBLICATION_URL", raising=False)
        monkeypatch.setenv("SPICYGOV_WITNESS_PROFILES_URL", bad_url)
        with pytest.raises(ValueError, match="SPICYGOV_WITNESS_PROFILES_URL"):
            render_cloudflare_config.render_config()
