"""Published Parquet members and release-manifest registration for comment attachments."""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from typing import Any

ATTACHMENT_HOST = "https://data.spicygov.ai"
ATTACHMENT_PREFIX = "sidecars/comment-attachments/1ab59641bcd6e405"
ATTACHMENT_RELEASE = f"{ATTACHMENT_HOST}/{ATTACHMENT_PREFIX}"
ATTACHMENT_TABLES = ("comment_attachments", "comment_attachment_coverage")

_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")


def _normalize_sha256(value: object, *, table_name: str) -> str:
    if not isinstance(value, str):
        raise ValueError(f"{table_name}: sha256 must be a string")
    digest = value.removeprefix("sha256:").strip().lower()
    if not _HEX64_RE.fullmatch(digest):
        raise ValueError(f"{table_name}: sha256 must be 64 lowercase hex characters, got {value!r}")
    return digest


def _validate_manifest_entry(table_name: str, meta: Mapping[str, Any]) -> dict[str, Any]:
    if table_name not in ATTACHMENT_TABLES:
        raise ValueError(f"Unsupported attachment table {table_name!r}; expected one of {ATTACHMENT_TABLES}")
    remote_key = meta.get("remote_key")
    if not isinstance(remote_key, str) or not remote_key.strip() or remote_key.startswith("/"):
        raise ValueError(f"{table_name}: remote_key must be a non-empty relative object key")
    byte_size = meta.get("byte_size")
    if isinstance(byte_size, bool) or not isinstance(byte_size, int) or byte_size <= 0:
        raise ValueError(f"{table_name}: byte_size must be a positive integer, got {byte_size!r}")
    row_count = meta.get("row_count")
    if isinstance(row_count, bool) or not isinstance(row_count, int) or row_count < 0:
        raise ValueError(f"{table_name}: row_count must be a non-negative integer, got {row_count!r}")
    sha256 = _normalize_sha256(meta.get("sha256"), table_name=table_name)

    entry: dict[str, Any] = {
        "table_name": table_name,
        "remote_key": remote_key.strip(),
        "public_url": f"{ATTACHMENT_HOST}/{remote_key.strip()}",
        "row_count": row_count,
        "byte_size": byte_size,
        "sha256": sha256,
        "format": "parquet",
        "join_key": ["comment_id", "modify_date"],
    }
    if table_name == "comment_attachments":
        neg_remaining = meta.get("remaining_negative_size_sentinels", 0)
        if isinstance(neg_remaining, bool) or not isinstance(neg_remaining, int) or neg_remaining != 0:
            raise ValueError(
                f"{table_name}: refusing to catalog with {neg_remaining!r} unnormalized negative size sentinels"
            )
        neg_normalized = meta.get("negative_size_sentinels_normalized", 0)
        if isinstance(neg_normalized, bool) or not isinstance(neg_normalized, int) or neg_normalized < 0:
            raise ValueError(
                f"{table_name}: negative_size_sentinels_normalized must be a non-negative int, got {neg_normalized!r}"
            )
        entry["size_sentinel_normalized"] = True
        entry["negative_size_sentinels_normalized"] = neg_normalized
    return entry


def build_comment_attachment_manifest_entries(
    *,
    comment_attachments_meta: Mapping[str, Any],
    coverage_meta: Mapping[str, Any] | None = None,
) -> list[dict[str, Any]]:
    """Build validated ``logical_tables`` entries for ``comment_attachments`` (and optional coverage)."""
    entries = [_validate_manifest_entry("comment_attachments", comment_attachments_meta)]
    if coverage_meta is not None:
        entries.append(_validate_manifest_entry("comment_attachment_coverage", coverage_meta))
    return entries


def register_comment_attachments_in_release_manifest(
    manifest: Mapping[str, Any],
    entries: Sequence[Mapping[str, Any]],
) -> dict[str, Any]:
    """Return a copy of a DDK ``release.manifest.json`` dict with attachment tables registered idempotently.

    Never drops previously registered logical tables. Re-validates every supplied entry before
    returning the updated manifest.
    """
    existing = manifest.get("logical_tables")
    if not isinstance(existing, list):
        raise ValueError("release manifest is missing logical_tables list")

    validated: dict[str, dict[str, Any]] = {}
    for raw in entries:
        table_name = raw.get("table_name")
        if not isinstance(table_name, str):
            raise ValueError("attachment manifest entry is missing string table_name")
        validated[table_name] = _validate_manifest_entry(table_name, raw)
    if "comment_attachments" not in validated:
        raise ValueError("register_comment_attachments_in_release_manifest requires 'comment_attachments'")

    updated_tables: list[dict[str, Any]] = []
    seen: set[str] = set()
    for item in existing:
        if isinstance(item, Mapping) and item.get("table_name") in validated:
            name = str(item["table_name"])
            if name not in seen:
                updated_tables.append(validated[name])
                seen.add(name)
        else:
            updated_tables.append(dict(item) if isinstance(item, Mapping) else item)
    for name in ATTACHMENT_TABLES:
        if name in validated and name not in seen:
            updated_tables.append(validated[name])
            seen.add(name)

    out = dict(manifest)
    out["logical_tables"] = updated_tables
    return out

