"""Offline unit tests for public FEC insights client, DuckDB views, and MCP tool."""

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
import threading
from typing import Any

import duckdb
from mcp.client import Client
from mcp.client._memory import InMemoryTransport
from mcp.types import CallToolResult
import pytest

from scripts import render_cloudflare_config
from spicy_regs import fec_insights_client as client_mod
from spicy_regs import mcp_server as server
from spicy_regs.fec_insights_client import (
    DEFAULT_FEC_INSIGHTS_URL,
    FEC_INSIGHTS_TABLES,
    USER_AGENT,
    FecInsightsAudienceError,
    FecInsightsIntegrityError,
    FecInsightsUnavailableError,
    clear_fec_insights_cache,
    get_committee_fec_insights,
    load_fec_insights_release,
    resolve_fec_insights_url,
    top_fec_committee_insights,
)
from spicy_regs.sources import publication


def _write_synthetic_release(
    root: Path,
    *,
    release_id: str | None = None,
    catalog_audience: str = "public",
    row_audience: str = "public",
    tamper_manifest: bool = False,
    tamper_catalog: bool = False,
    tamper_parquet: str | None = None,
) -> tuple[str, Path]:
    """Build a complete offline DDK-style public FEC insights release directory using DuckDB only."""
    rid = release_id or ("a" * 64)
    base = root / "spicygov" / "fec-insights"
    rel_dir = base / "releases" / rid
    catalog_dir = rel_dir / "catalog"
    catalog_dir.mkdir(parents=True, exist_ok=True)

    summary_dir = rel_dir / "tables" / "fec_committee_cycle_clean_summary"
    zip_dir = rel_dir / "tables" / "fec_committee_zip_concentration"
    bundling_dir = rel_dir / "tables" / "fec_bundling_committee_summary"
    for d in (summary_dir, zip_dir, bundling_dir):
        d.mkdir(parents=True, exist_ok=True)

    summary_path = summary_dir / "part.parquet"
    zip_path = zip_dir / "part.parquet"
    bundling_path = bundling_dir / "part.parquet"

    with duckdb.connect() as con:
        con.execute(
            f"""
            COPY (
                SELECT * FROM (VALUES
                    (
                        'C00923706'::VARCHAR, 2026::INTEGER, 'org:1111111111111111'::VARCHAR,
                        'ALPHA CIVIC COMMITTEE'::VARCHAR, 'H'::VARCHAR, 'House'::VARCHAR, 'DEM'::VARCHAR,
                        1200::BIGINT, 650000.00::DECIMAL(18,2),
                        100::BIGINT, 50000.00::DECIMAL(18,2),
                        20::BIGINT, 10000.00::DECIMAL(18,2),
                        80::BIGINT, 90000.00::DECIMAL(18,2),
                        0::BIGINT,
                        1000::BIGINT, 500000.00::DECIMAL(18,2),
                        400::BIGINT, 200000.00::DECIMAL(18,2),
                        600::BIGINT, 300000.00::DECIMAL(18,2), 0.60::DOUBLE,
                        280000.00::DECIMAL(18,2), 0.00::DECIMAL(18,2), 20000.00::DECIMAL(18,2),
                        350::BIGINT, 125000.00::DECIMAL(18,2), 0.35::DOUBLE, 0.25::DOUBLE,
                        42::BIGINT, 50::BIGINT, 100::BIGINT, 200::BIGINT,
                        600::BIGINT, 300000.00::DECIMAL(18,2),
                        150::BIGINT, 75000.00::DECIMAL(18,2),
                        50::BIGINT, 25000.00::DECIMAL(18,2),
                        50::BIGINT, 20000.00::DECIMAL(18,2),
                        120::BIGINT, 70000.00::DECIMAL(18,2),
                        30::BIGINT, 10000.00::DECIMAL(18,2),
                        0.14::DOUBLE, 0.80::DOUBLE,
                        420::BIGINT, '250-999'::VARCHAR, FALSE::BOOLEAN,
                        'fec-financial-meaning/3'::VARCHAR, '{"b" * 64}'::VARCHAR,
                        DATE '2026-12-04', '{row_audience}'::VARCHAR
                    ),
                    (
                        'C00923706'::VARCHAR, 2024::INTEGER, 'org:1111111111111111'::VARCHAR,
                        'ALPHA CIVIC COMMITTEE'::VARCHAR, 'H'::VARCHAR, 'House'::VARCHAR, 'DEM'::VARCHAR,
                        300::BIGINT, 120000.00::DECIMAL(18,2),
                        10::BIGINT, 5000.00::DECIMAL(18,2),
                        0::BIGINT, 0.00::DECIMAL(18,2),
                        10::BIGINT, 15000.00::DECIMAL(18,2),
                        0::BIGINT,
                        280::BIGINT, 100000.00::DECIMAL(18,2),
                        280::BIGINT, 100000.00::DECIMAL(18,2),
                        0::BIGINT, 0.00::DECIMAL(18,2), 0.00::DOUBLE,
                        0.00::DECIMAL(18,2), 0.00::DECIMAL(18,2), 0.00::DECIMAL(18,2),
                        28::BIGINT, 10000.00::DECIMAL(18,2), 0.10::DOUBLE, 0.10::DOUBLE,
                        8::BIGINT, 0::BIGINT, 0::BIGINT, 28::BIGINT,
                        200::BIGINT, 70000.00::DECIMAL(18,2),
                        30::BIGINT, 10000.00::DECIMAL(18,2),
                        10::BIGINT, 5000.00::DECIMAL(18,2),
                        10::BIGINT, 5000.00::DECIMAL(18,2),
                        30::BIGINT, 10000.00::DECIMAL(18,2),
                        0::BIGINT, 0.00::DECIMAL(18,2),
                        0.10::DOUBLE, 0.85::DOUBLE,
                        150::BIGINT, '50-249'::VARCHAR, FALSE::BOOLEAN,
                        'fec-financial-meaning/3'::VARCHAR, '{"b" * 64}'::VARCHAR,
                        DATE '2026-12-04', 'public'::VARCHAR
                    ),
                    (
                        'C00000422'::VARCHAR, 2026::INTEGER, 'org:2222222222222222'::VARCHAR,
                        'BETA RECURRING PAC'::VARCHAR, 'Q'::VARCHAR, 'PAC - Qualified'::VARCHAR, NULL::VARCHAR,
                        900::BIGINT, 200000.00::DECIMAL(18,2),
                        0::BIGINT, 0.00::DECIMAL(18,2),
                        0::BIGINT, 0.00::DECIMAL(18,2),
                        0::BIGINT, 0.00::DECIMAL(18,2),
                        0::BIGINT,
                        900::BIGINT, 200000.00::DECIMAL(18,2),
                        900::BIGINT, 200000.00::DECIMAL(18,2),
                        0::BIGINT, 0.00::DECIMAL(18,2), 0.00::DOUBLE,
                        0.00::DECIMAL(18,2), 0.00::DECIMAL(18,2), 0.00::DECIMAL(18,2),
                        810::BIGINT, 180000.00::DECIMAL(18,2), 0.90::DOUBLE, 0.90::DOUBLE,
                        120::BIGINT, 0::BIGINT, 0::BIGINT, 810::BIGINT,
                        100::BIGINT, 20000.00::DECIMAL(18,2),
                        50::BIGINT, 10000.00::DECIMAL(18,2),
                        0::BIGINT, 0.00::DECIMAL(18,2),
                        50::BIGINT, 10000.00::DECIMAL(18,2),
                        700::BIGINT, 160000.00::DECIMAL(18,2),
                        0::BIGINT, 0.00::DECIMAL(18,2),
                        0.80::DOUBLE, 0.15::DOUBLE,
                        300::BIGINT, '250-999'::VARCHAR, FALSE::BOOLEAN,
                        'fec-financial-meaning/3'::VARCHAR, '{"b" * 64}'::VARCHAR,
                        DATE '2026-12-04', 'public'::VARCHAR
                    ),
                    (
                        'C00000901'::VARCHAR, 2026::INTEGER, 'org:3333333333333333'::VARCHAR,
                        'GAMMA SMALL COMMITTEE'::VARCHAR, 'O'::VARCHAR, 'Super PAC'::VARCHAR, NULL::VARCHAR,
                        20::BIGINT, 5000.00::DECIMAL(18,2),
                        0::BIGINT, 0.00::DECIMAL(18,2),
                        0::BIGINT, 0.00::DECIMAL(18,2),
                        0::BIGINT, 0.00::DECIMAL(18,2),
                        0::BIGINT,
                        20::BIGINT, 5000.00::DECIMAL(18,2),
                        20::BIGINT, 5000.00::DECIMAL(18,2),
                        0::BIGINT, 0.00::DECIMAL(18,2), 0.00::DOUBLE,
                        0.00::DECIMAL(18,2), 0.00::DECIMAL(18,2), 0.00::DECIMAL(18,2),
                        18::BIGINT, 4800.00::DECIMAL(18,2), 0.90::DOUBLE, 0.96::DOUBLE,
                        5::BIGINT, 0::BIGINT, 0::BIGINT, 18::BIGINT,
                        20::BIGINT, 5000.00::DECIMAL(18,2),
                        0::BIGINT, 0.00::DECIMAL(18,2),
                        0::BIGINT, 0.00::DECIMAL(18,2),
                        0::BIGINT, 0.00::DECIMAL(18,2),
                        0::BIGINT, 0.00::DECIMAL(18,2),
                        0::BIGINT, 0.00::DECIMAL(18,2),
                        0.00::DOUBLE, 1.00::DOUBLE,
                        NULL::BIGINT, '<10'::VARCHAR, TRUE::BOOLEAN,
                        'fec-financial-meaning/3'::VARCHAR, '{"b" * 64}'::VARCHAR,
                        DATE '2026-12-04', 'public'::VARCHAR
                    )
                ) AS t(
                    reporting_committee_id, cycle, organization_id,
                    committee_name, committee_type, committee_type_full, party,
                    raw_staged_rows, raw_staged_amount_usd,
                    superseded_filing_rows_dropped, superseded_filing_amount_usd_dropped,
                    amended_tx_duplicate_rows_dropped, amended_tx_duplicate_amount_usd_dropped,
                    conduit_passthrough_rows_dropped, conduit_passthrough_amount_usd_dropped,
                    other_excluded_rows_dropped,
                    clean_transaction_count, clean_amount_usd,
                    direct_transaction_count, direct_amount_usd,
                    conduit_earmark_transaction_count, conduit_earmark_amount_usd, conduit_earmark_amount_share,
                    actblue_earmark_amount_usd, winred_earmark_amount_usd, other_conduit_earmark_amount_usd,
                    recurring_transaction_count, recurring_amount_usd,
                    recurring_transaction_share, recurring_amount_share,
                    recurring_series_count, recurring_weekly_rows, recurring_biweekly_rows, recurring_monthly_rows,
                    addr_single_family_rows, addr_single_family_amount_usd,
                    addr_multi_unit_rows, addr_multi_unit_amount_usd,
                    addr_same_surname_hh_rows, addr_same_surname_hh_amount_usd,
                    addr_po_box_rows, addr_po_box_amount_usd,
                    addr_commercial_hq_rows, addr_commercial_hq_amount_usd,
                    addr_unparsed_rows, addr_unparsed_amount_usd,
                    addr_commercial_hq_amount_share, addr_residential_amount_share,
                    distinct_donors, distinct_donors_band, distinct_donors_suppressed,
                    fec_policy_version, spicyentities_lock_sha256, as_of_date, audience
                )
            ) TO '{summary_path}' (FORMAT PARQUET)
            """
        )

        con.execute(
            f"""
            COPY (
                SELECT * FROM (VALUES
                    (
                        'C00923706'::VARCHAR, 2026::INTEGER, '100'::VARCHAR, FALSE::BOOLEAN,
                        85::BIGINT, 240::BIGINT, 210000.00::DECIMAL(18,2), 0.42::DOUBLE,
                        80::BIGINT, 50000.00::DECIMAL(18,2), 0.238::DOUBLE,
                        40::BIGINT, 30000.00::DECIMAL(18,2), 0.143::DOUBLE,
                        0.857::DOUBLE, 3::INTEGER, 85000.00::DECIMAL(18,2), FALSE::BOOLEAN,
                        DATE '2026-12-04', 'public'::VARCHAR
                    ),
                    (
                        'C00923706'::VARCHAR, 2026::INTEGER, '200'::VARCHAR, FALSE::BOOLEAN,
                        25::BIGINT, 70::BIGINT, 95000.00::DECIMAL(18,2), 0.19::DOUBLE,
                        20::BIGINT, 15000.00::DECIMAL(18,2), 0.158::DOUBLE,
                        15::BIGINT, 20000.00::DECIMAL(18,2), 0.211::DOUBLE,
                        0.789::DOUBLE, 2::INTEGER, 31500.00::DECIMAL(18,2), FALSE::BOOLEAN,
                        DATE '2026-12-04', 'public'::VARCHAR
                    ),
                    (
                        'C00923706'::VARCHAR, 2026::INTEGER, 'SUP'::VARCHAR, TRUE::BOOLEAN,
                        310::BIGINT, 690::BIGINT, 195000.00::DECIMAL(18,2), 0.39::DOUBLE,
                        250::BIGINT, 60000.00::DECIMAL(18,2), 0.308::DOUBLE,
                        65::BIGINT, 20000.00::DECIMAL(18,2), 0.103::DOUBLE,
                        0.75::DOUBLE, 0::INTEGER, 0.00::DECIMAL(18,2), FALSE::BOOLEAN,
                        DATE '2026-12-04', 'public'::VARCHAR
                    )
                ) AS t(
                    reporting_committee_id, cycle, zip3, is_suppressed_rollup,
                    distinct_donors, clean_transaction_count, clean_amount_usd, committee_amount_share,
                    recurring_transaction_count, recurring_amount_usd, recurring_amount_share,
                    commercial_hq_transaction_count, commercial_hq_amount_usd, commercial_hq_amount_share,
                    residential_amount_share, flagged_bundling_cluster_count, flagged_bundled_amount_usd,
                    bundling_amount_coarsened, as_of_date, audience
                )
            ) TO '{zip_path}' (FORMAT PARQUET)
            """
        )

        con.execute(
            f"""
            COPY (
                SELECT * FROM (VALUES
                    (
                        'C00923706'::VARCHAR, 2026::INTEGER, 'org:1111111111111111'::VARCHAR,
                        'ALPHA CIVIC COMMITTEE'::VARCHAR, 'H'::VARCHAR, 'House'::VARCHAR,
                        7::INTEGER, 5::INTEGER, 116500.00::DECIMAL(18,2), FALSE::BOOLEAN,
                        0.233::DOUBLE, 6::INTEGER, 0.87::DOUBLE, 2::INTEGER,
                        120::BIGINT, 70000.00::DECIMAL(18,2), 0.14::DOUBLE,
                        '{"b" * 64}'::VARCHAR, DATE '2026-12-04', 'public'::VARCHAR
                    ),
                    (
                        'C00000422'::VARCHAR, 2026::INTEGER, 'org:2222222222222222'::VARCHAR,
                        'BETA RECURRING PAC'::VARCHAR, 'Q'::VARCHAR, 'PAC - Qualified'::VARCHAR,
                        2::INTEGER, 0::INTEGER, 0.00::DECIMAL(18,2), FALSE::BOOLEAN,
                        0.00::DOUBLE, 0::INTEGER, NULL::DOUBLE, 0::INTEGER,
                        700::BIGINT, 160000.00::DECIMAL(18,2), 0.80::DOUBLE,
                        '{"b" * 64}'::VARCHAR, DATE '2026-12-04', 'public'::VARCHAR
                    )
                ) AS t(
                    reporting_committee_id, cycle, organization_id,
                    committee_name, committee_type, committee_type_full,
                    scored_candidate_cluster_count, flagged_residential_cluster_count,
                    flagged_bundled_amount_usd, flagged_amount_coarsened,
                    flagged_share_of_clean_amount, max_cluster_surname_count_capped,
                    median_flagged_bundling_score, flagged_distinct_zip3_count,
                    commercial_hq_transaction_count, commercial_hq_amount_usd, commercial_hq_amount_share,
                    spicyentities_lock_sha256, as_of_date, audience
                )
            ) TO '{bundling_path}' (FORMAT PARQUET)
            """
        )

    table_files = {
        "fec_committee_cycle_clean_summary": (summary_path, 4),
        "fec_committee_zip_concentration": (zip_path, 3),
        "fec_bundling_committee_summary": (bundling_path, 2),
    }

    with duckdb.connect() as con:
        dataset_defs: dict[str, Any] = {}
        datasets_list: list[dict[str, Any]] = []
        for tname, (tpath, _rows) in table_files.items():
            alias = tname.replace("_", "-")
            cols = con.execute(f"DESCRIBE SELECT * FROM read_parquet('{tpath}')").fetchall()
            dataset_defs[alias] = {
                "name": alias,
                "description": f"Synthetic public {tname} mart.",
                "dataGranularityDescription": f"One aggregate public row in {tname} (k>=10, zero PII).",
                "properties": [
                    {
                        "name": row[0],
                        "physicalType": row[1],
                        "description": f"Field {row[0]} on {tname}.",
                        "required": False,
                    }
                    for row in cols
                ],
            }
            datasets_list.append(
                {
                    "alias": alias,
                    "title": tname,
                    "description": f"Synthetic public {tname} mart.",
                    "rowMeaning": f"Aggregate public row for {tname}.",
                    "contract": {"description": {"purpose": "Public k>=10 FEC insights (52 U.S.C. 30111(a)(4))."}},
                }
            )

    catalog_doc: dict[str, Any] = {
        "id": "urn:spicygov:fec-insights:catalog",
        "kind": "catalog",
        "audience": catalog_audience,
        "disclosurePolicy": {"sha256": "c" * 64, "uri": f"urn:ddk:sha256:{'c' * 64}"},
        "products": [
            {
                "alias": "fec-insights-product",
                "name": "SpicyGov Public FEC Donor & Bundling Insights",
                "description": {"purpose": "Public k>=10 civic and journalism campaign finance insight marts."},
            }
        ],
        "datasets": datasets_list,
        "relationships": [
            {
                "id": "urn:spicygov:map:relationship:fec-zip-concentration-summary",
                "cardinality": "many_to_one",
                "meaning": "3-digit ZIP concentration rows roll up to committee-cycle clean contribution summaries.",
                "source": {"dataset": "fec-committee-zip-concentration"},
                "target": {"dataset": "fec-committee-cycle-clean-summary"},
            },
            {
                "id": "urn:spicygov:map:relationship:fec-bundling-summary-clean-summary",
                "cardinality": "one_to_one",
                "meaning": "Committee bundling summaries pair one-to-one with committee-cycle clean contribution summaries.",
                "source": {"dataset": "fec-bundling-committee-summary"},
                "target": {"dataset": "fec-committee-cycle-clean-summary"},
            },
        ],
        "extensions": {"urn:ddk:catalog:assembly": {"datasetDefinitions": dataset_defs}},
    }

    catalog_bytes = json.dumps(catalog_doc, indent=2).encode("utf-8")
    catalog_path = catalog_dir / "catalog.ddk.json"
    catalog_path.write_bytes(catalog_bytes)
    catalog_sha = hashlib.sha256(catalog_bytes).hexdigest()
    if tamper_catalog:
        catalog_path.write_bytes(catalog_bytes + b" ")

    logical_tables = []
    for tname, (tpath, row_count) in table_files.items():
        raw = tpath.read_bytes()
        sha = hashlib.sha256(raw).hexdigest()
        size = len(raw)
        if tamper_parquet == tname:
            tpath.write_bytes(raw[:-1] + bytes([raw[-1] ^ 0xFF]))
        logical_tables.append(
            {
                "table_name": tname,
                "partition_keys": [],
                "members": [
                    {
                        "output_name": tname,
                        "partition_values": {},
                        "remote_key": f"releases/{rid}/tables/{tname}/part.parquet",
                        "rows": row_count,
                        "sha256": sha,
                        "size": size,
                    }
                ],
            }
        )

    manifest_doc = {
        "schema_version": "ddk-remote-pointer-v1",
        "dataset": "spicygov-fec-insights",
        "release_id": rid,
        "selection_revision": 28,
        "catalog_artifacts": [
            {
                "name": "catalog.ddk.json",
                "remote_key": f"releases/{rid}/catalog/catalog.ddk.json",
                "sha256": catalog_sha,
                "size": len(catalog_bytes),
            }
        ],
        "logical_tables": logical_tables,
    }
    manifest_bytes = json.dumps(manifest_doc, indent=2).encode("utf-8")
    manifest_path = catalog_dir / "release.manifest.json"
    manifest_path.write_bytes(manifest_bytes)
    manifest_sha = hashlib.sha256(manifest_bytes).hexdigest()
    if tamper_manifest:
        manifest_path.write_bytes(manifest_bytes + b" ")

    pointer_doc = {
        "schema_version": "ddk-remote-pointer-v1",
        "dataset": "spicygov-fec-insights",
        "release_id": rid,
        "selection_revision": 28,
        "release_manifest": {
            "remote_key": f"releases/{rid}/catalog/release.manifest.json",
            "sha256": manifest_sha,
            "size": len(manifest_bytes),
        },
    }
    (base / "current.json").write_bytes(json.dumps(pointer_doc, indent=2).encode("utf-8"))
    return rid, root


@contextmanager
def _serve_directory(root: Path, *, status_override: int | list[int | None] | None = None):
    """Serve ``root`` over loopback HTTP while recording request paths and User-Agent headers."""
    requests_seen: list[tuple[str, str]] = []
    status_box: list[int | None] = status_override if isinstance(status_override, list) else [status_override]

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802
            requests_seen.append((self.path, self.headers.get("User-Agent", "")))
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
        yield f"http://127.0.0.1:{port}/spicygov/fec-insights/current.json", requests_seen
    finally:
        httpd.shutdown()
        httpd.server_close()
        thread.join(timeout=5)


def test_pointer_url_resolution_precedence_and_validation(monkeypatch):
    assert resolve_fec_insights_url() == DEFAULT_FEC_INSIGHTS_URL

    monkeypatch.setenv("SPICYREGS_DOMAIN", "example.gov")
    assert resolve_fec_insights_url() == "https://data.example.gov/spicygov/fec-insights/current.json"

    monkeypatch.setenv("SPICYGOV_FEC_INSIGHTS_URL", "https://mirror.example.org/fec/current.json")
    assert resolve_fec_insights_url() == "https://mirror.example.org/fec/current.json"

    # Loopback HTTP is refused by default (fail-closed) unless explicitly opted in.
    with pytest.raises(FecInsightsIntegrityError, match="https://"):
        resolve_fec_insights_url("http://127.0.0.1:9999/spicygov/fec-insights/current.json")

    assert resolve_fec_insights_url(
        "http://127.0.0.1:9999/spicygov/fec-insights/current.json",
        allow_loopback_http=True,
    ).startswith("http://127.0.0.1:9999/")

    monkeypatch.setenv("SPICYGOV_FEC_INSIGHTS_ALLOW_LOOPBACK_HTTP", "1")
    assert resolve_fec_insights_url("http://127.0.0.1:9999/spicygov/fec-insights/current.json").startswith(
        "http://127.0.0.1:9999/"
    )
    monkeypatch.delenv("SPICYGOV_FEC_INSIGHTS_ALLOW_LOOPBACK_HTTP")

    with pytest.raises(FecInsightsIntegrityError, match="https://"):
        resolve_fec_insights_url("http://data.spicygov.ai/spicygov/fec-insights/current.json")
    for bad_cred in (
        "https://user:pass@data.spicygov.ai/spicygov/fec-insights/current.json",
        "https://@data.spicygov.ai/spicygov/fec-insights/current.json",
        "https://:@data.spicygov.ai/spicygov/fec-insights/current.json",
    ):
        with pytest.raises(FecInsightsIntegrityError, match="credentials"):
            resolve_fec_insights_url(bad_cred)
    for bad_path in (
        "https://data.spicygov.ai/spicygov/../fec-insights/current.json",
        "https://data.spicygov.ai/spicygov/./fec-insights/current.json",
        "https://data.spicygov.ai/spicygov/%2e%2e/current.json",
    ):
        with pytest.raises(FecInsightsIntegrityError, match="traversal"):
            resolve_fec_insights_url(bad_path)
    with pytest.raises(FecInsightsIntegrityError, match="illegal characters"):
        resolve_fec_insights_url("https://data.spicygov.ai/spicygov/'bad'/current.json")


def test_remote_key_positive_charset_and_same_origin_enforcement():
    rid = "a" * 64
    good = f"releases/{rid}/catalog/release.manifest.json"
    assert client_mod._validate_remote_key(good, release_id=rid, label="test") == good
    assert (
        client_mod._join_same_origin("https://data.spicygov.ai/spicygov/fec-insights", good, label="test")
        == f"https://data.spicygov.ai/spicygov/fec-insights/{good}"
    )

    for bad_key in (
        f"releases/{rid}/catalog/file%20name.json",
        f"releases/{rid}/catalog/file name.json",
        f"releases/{rid}/catalog/user@host.json",
        f"releases/{rid}/catalog/a;b.json",
        f"releases/{rid}/../other/release.manifest.json",
        f"/releases/{rid}/catalog/release.manifest.json",
        "releases/" + "b" * 64 + "/catalog/release.manifest.json",
    ):
        with pytest.raises(FecInsightsIntegrityError):
            client_mod._validate_remote_key(bad_key, release_id=rid, label="test")

    for cross_origin in (
        "//evil.example/x.parquet",
        "https://evil.example/x.parquet",
        "../other-prefix/x.parquet",
    ):
        with pytest.raises(FecInsightsIntegrityError, match="same-origin"):
            client_mod._join_same_origin("https://data.spicygov.ai/spicygov/fec-insights", cross_origin, label="test")


def test_pointer_resolution_user_agent_and_sha256_caching(tmp_path, monkeypatch):
    monkeypatch.setenv("SPICYGOV_FEC_INSIGHTS_ALLOW_LOOPBACK_HTTP", "1")
    rid, root = _write_synthetic_release(tmp_path / "srv")
    cache_dir = tmp_path / "cache"

    with _serve_directory(root) as (pointer_url, seen):
        rel = load_fec_insights_release(pointer_url=pointer_url)
        assert rel.release_id == rid
        assert rel.audience == "public"
        assert rel.selection_revision == 28
        assert set(rel.tables) == set(FEC_INSIGHTS_TABLES)
        assert rel.tables["fec_committee_cycle_clean_summary"].rows == 4
        assert rel.tables["fec_committee_zip_concentration"].rows == 3
        assert rel.tables["fec_bundling_committee_summary"].rows == 2

        first = get_committee_fec_insights("c00923706", pointer_url=pointer_url, cache_dir=cache_dir)
        assert first["found"] is True
        assert first["committee_id"] == "C00923706"
        assert first["selected_cycle"] == 2026
        assert first["available_cycles"] == [2026, 2024]
        assert len(first["other_cycles_summary"]) == 1
        assert first["other_cycles_summary"][0]["cycle"] == 2024
        assert first["clean_totals"]["clean_amount_usd"] == 500000.0
        assert first["deduplication_deltas"]["superseded_filing_amount_usd_dropped"] == 50000.0
        assert first["deduplication_deltas"]["conduit_passthrough_amount_usd_dropped"] == 90000.0
        assert first["deduplication_deltas"]["total_amount_usd_removed"] == 150000.0
        assert first["recurring_donations"]["recurring_amount_share"] == 0.25
        assert first["recurring_donations"]["recurring_series_count"] == 42
        assert first["address_mix"]["commercial_hq_amount_share"] == 0.14
        assert first["address_mix"]["residential_amount_share"] == 0.80
        assert first["bundling_summary"]["flagged_residential_cluster_count"] == 5
        assert first["bundling_summary"]["max_cluster_surname_count_capped"] == 6
        assert [row["zip3"] for row in first["top_zip3_concentrations"]] == ["100", "200"]
        assert all(row["distinct_donors"] >= 10 for row in first["top_zip3_concentrations"])
        assert first["suppressed_zip3_rollup"]["zip3"] == "SUP"
        assert first["privacy"]["audience"] == "public"
        assert first["privacy"]["k_anonymity_min_donors"] == 10
        assert first["privacy"]["contains_home_addresses"] is False
        assert first["privacy"]["contains_donor_names"] is False
        assert first["provenance"]["release_id"] == rid

        # Every cached Parquet file is owner read-only (0o400).
        cached_files = list(cache_dir.rglob("*.parquet"))
        assert len(cached_files) == 3
        for cached_file in cached_files:
            assert stat.S_IMODE(cached_file.stat().st_mode) == 0o400

        # Every HTTP request sent our explicit User-Agent header.
        assert seen
        assert all(ua == USER_AGENT for _, ua in seen)

        # Second call hits both release pointer cache and SHA-256-verified local Parquet cache (0 extra HTTP calls).
        count_before = len(seen)
        second = get_committee_fec_insights("C00923706", cycle=2024, pointer_url=pointer_url, cache_dir=cache_dir)
        assert len(seen) == count_before
        assert second["found"] is True
        assert second["selected_cycle"] == 2024
        assert second["clean_totals"]["clean_amount_usd"] == 100000.0
        assert second["bundling_summary"] is None

        missing = get_committee_fec_insights("C99999999", pointer_url=pointer_url, cache_dir=cache_dir)
        assert missing["status"] == "ok"
        assert missing["found"] is False


def test_sha256_integrity_checks_fail_closed(tmp_path, monkeypatch):
    monkeypatch.setenv("SPICYGOV_FEC_INSIGHTS_ALLOW_LOOPBACK_HTTP", "1")
    _, manifest_root = _write_synthetic_release(tmp_path / "m", tamper_manifest=True)
    with _serve_directory(manifest_root) as (url, _):
        with pytest.raises(FecInsightsIntegrityError, match="release.manifest.json"):
            load_fec_insights_release(pointer_url=url)

    clear_fec_insights_cache()
    _, catalog_root = _write_synthetic_release(tmp_path / "c", tamper_catalog=True)
    with _serve_directory(catalog_root) as (url, _):
        with pytest.raises(FecInsightsIntegrityError, match="catalog.ddk.json"):
            load_fec_insights_release(pointer_url=url)

    clear_fec_insights_cache()
    _, pq_root = _write_synthetic_release(
        tmp_path / "p", tamper_parquet="fec_committee_cycle_clean_summary"
    )
    with _serve_directory(pq_root) as (url, _):
        with pytest.raises(FecInsightsIntegrityError, match="SHA-256 mismatch"):
            get_committee_fec_insights("C00923706", pointer_url=url, cache_dir=tmp_path / "cache-p")


def test_non_public_audience_rejected_fail_closed_in_catalog_and_parquet(tmp_path, monkeypatch):
    monkeypatch.setenv("SPICYGOV_FEC_INSIGHTS_ALLOW_LOOPBACK_HTTP", "1")
    # 1. Catalog declares audience="internal" -> refused before touching any Parquet.
    _, cat_root = _write_synthetic_release(tmp_path / "internal-cat", catalog_audience="internal")
    with _serve_directory(cat_root) as (url, seen):
        with pytest.raises(FecInsightsAudienceError, match="audience='public'"):
            load_fec_insights_release(pointer_url=url)
        assert not any(path.endswith(".parquet") for path, _ in seen)

    # 2. Catalog says "public", but a Parquet row carries audience="internal" -> refused BEFORE os.replace!
    clear_fec_insights_cache()
    _, row_root = _write_synthetic_release(tmp_path / "internal-row", catalog_audience="public", row_audience="internal")
    cache_dir = tmp_path / "cache-internal-row"
    replace_calls: list[tuple[Any, Any]] = []
    real_replace = os.replace

    def spy_replace(src: Any, dst: Any) -> None:
        replace_calls.append((src, dst))
        real_replace(src, dst)

    monkeypatch.setattr(os, "replace", spy_replace)
    with _serve_directory(row_root) as (url, _):
        with pytest.raises(FecInsightsAudienceError, match="audience != 'public'"):
            get_committee_fec_insights("C00923706", pointer_url=url, cache_dir=cache_dir)
        # Pre-commit check guarantees os.replace was never invoked and no temp/dest parquet exists.
        assert replace_calls == []
        assert list(cache_dir.rglob("*.parquet")) == []

    # 3. Parquet with non-VARCHAR audience column -> refused before os.replace!
    bad_type_pq = tmp_path / "non_varchar_audience.parquet"
    with duckdb.connect() as con:
        con.execute(f"COPY (SELECT 1::INTEGER AS audience) TO '{bad_type_pq}' (FORMAT PARQUET)")
    with pytest.raises(FecInsightsAudienceError, match="VARCHAR"):
        client_mod._verify_single_parquet_public_audience(bad_type_pq, "fec_committee_cycle_clean_summary")


def test_symlink_cache_dir_and_hardened_duckdb_wrap_errors_and_degrade(tmp_path, monkeypatch):
    monkeypatch.setenv("SPICYGOV_FEC_INSIGHTS_ALLOW_LOOPBACK_HTTP", "1")
    _, root = _write_synthetic_release(tmp_path / "srv")
    real_dir = tmp_path / "real_cache"
    real_dir.mkdir()
    symlink_cache = tmp_path / "symlink_cache"
    symlink_cache.symlink_to(real_dir)

    # 1. Symlinked cache_dir raises FecInsightsIntegrityError (wrapping OSError) and MCP tool degrades cleanly.
    with _serve_directory(root) as (url, _):
        with pytest.raises(FecInsightsIntegrityError, match="private directory"):
            get_committee_fec_insights("C00923706", pointer_url=url, cache_dir=symlink_cache)

        monkeypatch.setenv("SPICYGOV_FEC_INSIGHTS_URL", url)
        monkeypatch.setenv("SPICYGOV_FEC_INSIGHTS_CACHE_DIR", str(symlink_cache))
        mcp = server.build_server()
        degraded = _call_mcp_dict(mcp, "fec_committee_insights", {"committee_id": "C00923706"})
        assert degraded["status"] == "unavailable"
        assert degraded["error_kind"] == "FecInsightsIntegrityError"

    # 2. _open_hardened_duckdb locks configuration, blocks external access, and wraps duckdb.Error.
    allowed_pq = tmp_path / "allowed.parquet"
    forbidden_pq = tmp_path / "forbidden.parquet"
    with duckdb.connect() as con:
        con.execute(f"COPY (SELECT 'public'::VARCHAR AS audience) TO '{allowed_pq}' (FORMAT PARQUET)")
        con.execute(f"COPY (SELECT 'secret'::VARCHAR AS audience) TO '{forbidden_pq}' (FORMAT PARQUET)")

    with client_mod._open_hardened_duckdb((allowed_pq,)) as con:
        assert con.execute("SELECT current_setting('enable_external_access')").fetchone() == (False,)
        assert con.execute("SELECT current_setting('autoinstall_known_extensions')").fetchone() == (False,)
        assert con.execute("SELECT current_setting('autoload_known_extensions')").fetchone() == (False,)
        assert con.execute("SELECT current_setting('allow_persistent_secrets')").fetchone() == (False,)
        assert con.execute("SELECT current_setting('lock_configuration')").fetchone() == (True,)
        assert con.execute(f"SELECT audience FROM read_parquet('{allowed_pq}')").fetchone() == ("public",)

    with pytest.raises(FecInsightsIntegrityError, match="DuckDB read over public FEC insights Parquet failed"):
        with client_mod._open_hardened_duckdb((allowed_pq,)) as con:
            con.execute(f"SELECT * FROM read_parquet('{forbidden_pq}')").fetchall()

    # 3. Corrupt/incompatible Parquet bytes matching a manifest hash trigger FecInsightsIntegrityError -> MCP unavailable.
    clear_fec_insights_cache()
    corrupt_root = tmp_path / "corrupt_srv"
    rid, _ = _write_synthetic_release(corrupt_root)
    pq_file = corrupt_root / "spicygov" / "fec-insights" / "releases" / rid / "tables" / "fec_committee_cycle_clean_summary" / "part.parquet"
    bad_bytes = b"not a real parquet file at all"
    pq_file.write_bytes(bad_bytes)
    bad_sha = hashlib.sha256(bad_bytes).hexdigest()
    manifest_file = corrupt_root / "spicygov" / "fec-insights" / "releases" / rid / "catalog" / "release.manifest.json"
    manifest_doc = json.loads(manifest_file.read_text(encoding="utf-8"))
    for entry in manifest_doc["logical_tables"]:
        if entry["table_name"] == "fec_committee_cycle_clean_summary":
            entry["members"][0]["sha256"] = bad_sha
            entry["members"][0]["size"] = len(bad_bytes)
    manifest_bytes = json.dumps(manifest_doc, indent=2).encode("utf-8")
    manifest_file.write_bytes(manifest_bytes)
    pointer_file = corrupt_root / "spicygov" / "fec-insights" / "current.json"
    pointer_doc = json.loads(pointer_file.read_text(encoding="utf-8"))
    pointer_doc["release_manifest"]["sha256"] = hashlib.sha256(manifest_bytes).hexdigest()
    pointer_doc["release_manifest"]["size"] = len(manifest_bytes)
    pointer_file.write_bytes(json.dumps(pointer_doc, indent=2).encode("utf-8"))

    corrupt_cache = tmp_path / "corrupt_cache"
    with _serve_directory(corrupt_root) as (corrupt_url, _):
        monkeypatch.setenv("SPICYGOV_FEC_INSIGHTS_URL", corrupt_url)
        monkeypatch.setenv("SPICYGOV_FEC_INSIGHTS_CACHE_DIR", str(corrupt_cache))
        mcp = server.build_server()
        res = _call_mcp_dict(mcp, "fec_committee_insights", {"committee_id": "C00923706"})
        assert res["status"] == "unavailable"
        assert res["error_kind"] == "FecInsightsIntegrityError"
        assert list(corrupt_cache.rglob("*.parquet")) == []


def test_top_fec_committee_insights_rankings_and_filters(tmp_path, monkeypatch):
    monkeypatch.setenv("SPICYGOV_FEC_INSIGHTS_ALLOW_LOOPBACK_HTTP", "1")
    _, root = _write_synthetic_release(tmp_path / "srv")
    cache_dir = tmp_path / "cache"

    with _serve_directory(root) as (url, _):
        # 1. Recurring amount share (default min_clean_amount_usd=10000 excludes C00000901 at $5k)
        by_recurring = top_fec_committee_insights(
            metric="recurring_amount_share", cycle=2026, pointer_url=url, cache_dir=cache_dir
        )
        assert [c["reporting_committee_id"] for c in by_recurring["committees"]] == ["C00000422", "C00923706"]
        assert by_recurring["committees"][0]["recurring_amount_share"] == 0.90

        # Lowering min_clean_amount_usd includes C00000901 (0.96 recurring share)
        with_small = top_fec_committee_insights(
            metric="recurring_amount_share",
            cycle=2026,
            min_clean_amount_usd=1000.0,
            pointer_url=url,
            cache_dir=cache_dir,
        )
        assert [c["reporting_committee_id"] for c in with_small["committees"]] == [
            "C00000901",
            "C00000422",
            "C00923706",
        ]

        # 2. Flagged residential bundling clusters (only returns committees with > 0 flagged clusters)
        by_bundling = top_fec_committee_insights(
            metric="flagged_residential_cluster_count", pointer_url=url, cache_dir=cache_dir
        )
        assert [c["reporting_committee_id"] for c in by_bundling["committees"]] == ["C00923706"]
        assert by_bundling["committees"][0]["flagged_residential_cluster_count"] == 5

        # 3. Cleaned amount USD
        by_clean = top_fec_committee_insights(
            metric="clean_amount_usd", cycle=2026, limit=1, pointer_url=url, cache_dir=cache_dir
        )
        assert [c["reporting_committee_id"] for c in by_clean["committees"]] == ["C00923706"]
        assert by_clean["committees"][0]["clean_amount_usd"] == 500000.0

        # 4. Commercial HQ share filtered by committee_type='Q'
        by_hq = top_fec_committee_insights(
            metric="commercial_hq_amount_share", committee_type="q", pointer_url=url, cache_dir=cache_dir
        )
        assert [c["reporting_committee_id"] for c in by_hq["committees"]] == ["C00000422"]
        assert by_hq["committees"][0]["commercial_hq_amount_share"] == 0.80


def test_mcp_tool_invocation_hints_and_graceful_fallback(tmp_path, monkeypatch):
    monkeypatch.setenv("SPICYGOV_FEC_INSIGHTS_ALLOW_LOOPBACK_HTTP", "1")
    _, root = _write_synthetic_release(tmp_path / "srv")
    monkeypatch.setenv("SPICYGOV_FEC_INSIGHTS_CACHE_DIR", str(tmp_path / "cache"))

    async def exercise_live(url: str) -> None:
        monkeypatch.setenv("SPICYGOV_FEC_INSIGHTS_URL", url)
        mcp = server.build_server()
        transport = InMemoryTransport(mcp)
        async with Client(transport, mode="legacy") as client:
            tools = {t.name: t for t in (await client.list_tools()).tools}
            tool = tools["fec_committee_insights"]
            desc = tool.description or ""
            assert "audience='public'" in desc
            assert "k>=10" in desc
            assert "zero home addresses" in desc

            # Single-committee lookup via MCP
            one = await client.call_tool("fec_committee_insights", {"committee_id": "C00923706"})
            assert not one.is_error
            payload = one.structured_content
            assert isinstance(payload, dict)
            assert payload["found"] is True
            assert payload["bundling_summary"]["flagged_residential_cluster_count"] == 5

            # Ranked top-committee discovery via MCP
            top = await client.call_tool(
                "fec_committee_insights",
                {"metric": "recurring_amount_share", "cycle": 2026, "limit": 5},
            )
            assert not top.is_error
            top_payload = top.structured_content
            assert isinstance(top_payload, dict)
            assert [c["reporting_committee_id"] for c in top_payload["committees"]] == ["C00000422", "C00923706"]

            # Self-correcting mcp_hints error on misspelled metric enum
            bad_metric = await client.call_tool("fec_committee_insights", {"metric": "recurring_share"})
            assert bad_metric.is_error is True
            assert isinstance(bad_metric.structured_content, dict)
            hints = bad_metric.structured_content["hints"]
            assert hints[0]["kind"] == "invalid_enum_value"
            assert "recurring_amount_share" in hints[0]["suggestions"]

            # Self-correcting parameter error on invalid committee_id
            bad_id = await client.call_tool("fec_committee_insights", {"committee_id": "NOT_AN_ID"})
            assert bad_id.is_error is True
            assert isinstance(bad_id.structured_content, dict)
            assert bad_id.structured_content["hints"][0]["kind"] == "invalid_committee_id"

    with _serve_directory(root) as (url, _):
        asyncio.run(exercise_live(url))

    # Graceful degradation when upstream pointer returns HTTP 503
    clear_fec_insights_cache()
    with _serve_directory(root, status_override=503) as (down_url, _):
        monkeypatch.setenv("SPICYGOV_FEC_INSIGHTS_URL", down_url)

        async def exercise_down() -> None:
            mcp = server.build_server()
            transport = InMemoryTransport(mcp)
            async with Client(transport, mode="legacy") as client:
                res = await client.call_tool("fec_committee_insights", {"committee_id": "C00923706"})
                assert not res.is_error
                payload = res.structured_content
                assert isinstance(payload, dict)
                assert payload["status"] == "unavailable"
                assert payload["audience"] == "public"
                assert payload["error_kind"] == FecInsightsUnavailableError.__name__
                assert payload["privacy"]["contains_home_addresses"] is False

        asyncio.run(exercise_down())


def _call_mcp_dict(mcp: Any, name: str, arguments: dict[str, Any]) -> dict[str, Any]:
    res = asyncio.run(mcp.call_tool(name, arguments))
    assert isinstance(res, CallToolResult)
    assert isinstance(res.structured_content, dict)
    return res.structured_content


def test_mcp_duckdb_views_discovery_describe_query_and_degradation(tmp_path, monkeypatch):
    monkeypatch.setenv("SPICYGOV_FEC_INSIGHTS_ALLOW_LOOPBACK_HTTP", "1")
    rid, root = _write_synthetic_release(tmp_path / "srv")
    monkeypatch.setenv("SPICYGOV_FEC_INSIGHTS_CACHE_DIR", str(tmp_path / "cache"))
    monkeypatch.setattr(server, "DATA_DIR", None)
    monkeypatch.setattr(server, "TABLES", ())
    monkeypatch.setattr(server, "R2_BASE_URL", str(tmp_path / "r2"))
    monkeypatch.setattr(server, "_resolve_catalog_config", lambda: None)
    monkeypatch.setattr(server, "load_public_http", lambda *_a, **_k: None)
    monkeypatch.setattr(server, "_read_publication", lambda: server._Publication(publication.empty_index(), None, None))
    server._reset_connection_cache()

    with _serve_directory(root) as (url, seen):
        monkeypatch.setenv("SPICYGOV_FEC_INSIGHTS_URL", url)
        mcp = server.build_server()

        # 1. list_sources() discovers the 3 public tables under campaign_finance without downloading Parquets!
        overview = _call_mcp_dict(mcp, "list_sources", {})
        assert overview["fec_insights"] == {
            "status": "bound",
            "audience": "public",
            "release_id": rid,
            "tables": 3,
        }
        cf_subject = next(g for g in overview["subjects"] if g["subject"] == "campaign_finance")
        assert set(FEC_INSIGHTS_TABLES) <= set(cf_subject["tables"])
        assert not any(path.endswith(".parquet") for path, _ in seen)

        cf_page = _call_mcp_dict(mcp, "list_sources", {"subject": "campaign_finance"})
        cf_entries = {t["table"]: t for t in cf_page["subjects"][0]["tables"]}
        assert cf_entries["fec_committee_cycle_clean_summary"]["rows"] == 4
        assert cf_entries["fec_committee_cycle_clean_summary"]["audience"] == "public"

        # 2. describe_table returns full schema, privacy notice, relationships, and public provenance
        desc = _call_mcp_dict(mcp, "describe_table", {"table": "fec_bundling_committee_summary"})
        assert desc["available"] is True
        assert desc["publication"]["status"] == "fec_insights_release"
        assert desc["publication"]["audience"] == "public"
        assert desc["publication"]["release_id"] == rid
        assert desc["privacy"]["k_anonymity_min_donors"] == 10
        assert any(col["column_name"] == "flagged_residential_cluster_count" for col in desc["columns"])
        assert desc["relationships"]

        # 3. query_sql joins across the registered DuckDB views and emits fec_insights_release pins
        sql_res = _call_mcp_dict(
            mcp,
            "query_sql",
            {
                "sql": (
                    "SELECT s.reporting_committee_id, s.clean_amount_usd, b.flagged_residential_cluster_count "
                    "FROM fec_committee_cycle_clean_summary s "
                    "JOIN fec_bundling_committee_summary b "
                    "  ON b.reporting_committee_id = s.reporting_committee_id AND b.cycle = s.cycle "
                    "WHERE s.cycle = 2026 ORDER BY b.flagged_residential_cluster_count DESC"
                )
            },
        )
        assert sql_res["rows"] == [
            ["C00923706", "500000.00", 5],
            ["C00000422", "200000.00", 0],
        ]
        assert sql_res["publication"]["fec_committee_cycle_clean_summary"]["status"] == "fec_insights_release"
        assert sql_res["publication"]["fec_committee_cycle_clean_summary"]["audience"] == "public"
        assert sql_res["publication"]["fec_bundling_committee_summary"]["release_id"] == rid

        # 4. A query naming no FEC insights table makes zero FEC insights HTTP calls
        server._reset_connection_cache()
        calls_before = len(seen)
        literal = _call_mcp_dict(mcp, "query_sql", {"sql": "SELECT 42 AS answer"})
        assert literal["rows"] == [[42]]
        assert len(seen) == calls_before

    # 5. Graceful degradation when FEC insights pointer is unreachable: list_sources & SQL still work!
    server._reset_connection_cache()
    with _serve_directory(root, status_override=503) as (down_url, _):
        monkeypatch.setenv("SPICYGOV_FEC_INSIGHTS_URL", down_url)
        mcp = server.build_server()
        degraded = _call_mcp_dict(mcp, "list_sources", {})
        assert degraded["fec_insights"]["status"] == "unavailable"
        assert degraded["fec_insights"]["tables"] == 0

        unavail_desc = _call_mcp_dict(mcp, "describe_table", {"table": "fec_committee_cycle_clean_summary"})
        assert unavail_desc["available"] is False
        assert unavail_desc["publication"]["status"] == "unavailable"

        still_ok = _call_mcp_dict(mcp, "query_sql", {"sql": "SELECT 1 AS ok"})
        assert still_ok["rows"] == [[1]]

    server._reset_connection_cache()


def test_mcp_warm_connection_recovers_from_503_and_tracks_rollover_generation(tmp_path, monkeypatch):
    monkeypatch.setenv("SPICYGOV_FEC_INSIGHTS_ALLOW_LOOPBACK_HTTP", "1")
    monkeypatch.setenv("SPICYGOV_FEC_INSIGHTS_CACHE_DIR", str(tmp_path / "cache"))
    monkeypatch.setenv("SPICYGOV_FEC_INSIGHTS_TTL", "0")
    srv_root = tmp_path / "srv"
    rid1 = "1" * 64
    rid2 = "2" * 64
    _write_synthetic_release(srv_root, release_id=rid1)

    now = [100.0]
    monkeypatch.setattr(server, "_monotonic", lambda: now[0])
    monkeypatch.setattr(server, "DATA_DIR", None)
    monkeypatch.setattr(server, "TABLES", ())
    monkeypatch.setattr(server, "R2_BASE_URL", str(tmp_path / "r2"))
    monkeypatch.setattr(server, "_resolve_catalog_config", lambda: None)
    monkeypatch.setattr(server, "load_public_http", lambda *_a, **_k: None)
    monkeypatch.setattr(server, "_read_publication", lambda: server._Publication(publication.empty_index(), None, None))
    server._reset_connection_cache()

    status_box: list[int | None] = [503]
    with _serve_directory(srv_root, status_override=status_box) as (url, _):
        monkeypatch.setenv("SPICYGOV_FEC_INSIGHTS_URL", url)
        mcp = server.build_server()

        # 1. Cold start during 503 degrades cleanly to status='unavailable'.
        cold = _call_mcp_dict(mcp, "list_sources", {})
        assert cold["fec_insights"]["status"] == "unavailable"
        gen_unavailable = cold["generation"]

        # 2. Upstream recovers; advance past early-refresh cooldown and request a FEC insights table -> recovers!
        status_box[0] = None
        now[0] += server._EARLY_REFRESH_COOLDOWN_SECONDS + 1.0
        recovered_desc = _call_mcp_dict(mcp, "describe_table", {"table": "fec_committee_cycle_clean_summary"})
        assert recovered_desc["available"] is True
        assert recovered_desc["publication"]["release_id"] == rid1

        warm_list = _call_mcp_dict(mcp, "list_sources", {})
        assert warm_list["fec_insights"]["status"] == "bound"
        assert warm_list["fec_insights"]["release_id"] == rid1
        gen_rid1 = warm_list["generation"]
        assert gen_rid1 != gen_unavailable

        # 3. New release published (rid1 -> rid2); advance past connection TTL -> warm connection rolls over!
        _write_synthetic_release(srv_root, release_id=rid2)
        now[0] += server._CONNECTION_TTL_SECONDS + 1.0
        rolled = _call_mcp_dict(mcp, "list_sources", {})
        assert rolled["fec_insights"]["status"] == "bound"
        assert rolled["fec_insights"]["release_id"] == rid2
        assert rolled["generation"] != gen_rid1

    server._reset_connection_cache()


def test_cloudflare_config_renders_and_validates_fec_insights_url(monkeypatch):
    monkeypatch.setenv("SPICYREGS_DOMAIN", "spicygov.ai")
    rendered = render_cloudflare_config.render_config()
    parsed = json.loads(re.sub(r"^\s*//.*$", "", rendered, flags=re.MULTILINE))
    assert parsed["vars"]["SPICYGOV_FEC_INSIGHTS_URL"] == ""

    custom = "https://data.spicygov.ai/spicygov/fec-insights/current.json"
    monkeypatch.setenv("SPICYGOV_FEC_INSIGHTS_URL", custom)
    rendered_custom = render_cloudflare_config.render_config()
    parsed_custom = json.loads(re.sub(r"^\s*//.*$", "", rendered_custom, flags=re.MULTILINE))
    assert parsed_custom["vars"]["SPICYGOV_FEC_INSIGHTS_URL"] == custom

    for bad_url in (
        "http://insecure.example/current.json",
        "https://user:pass@data.spicygov.ai/spicygov/fec-insights/current.json",
        "https://@data.spicygov.ai/spicygov/fec-insights/current.json",
        "https://data.spicygov.ai/spicygov/../fec-insights/current.json",
        "https://data.spicygov.ai/spicygov/%2e%2e/current.json",
        "https://data.spicygov.ai/spicygov/fec-insights/current.json?x=1",
        "https://data.spicygov.ai/spicygov/fec-insights/current.json#frag",
        "https://data.spicygov.ai/spicygov/fec-insights/not-json",
    ):
        monkeypatch.setenv("SPICYGOV_FEC_INSIGHTS_URL", bad_url)
        with pytest.raises(ValueError, match="SPICYGOV_FEC_INSIGHTS_URL"):
            render_cloudflare_config.render_config()
