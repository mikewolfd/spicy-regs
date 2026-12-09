"""Strictly read-only public FEC donor, recurring, and bundling insights client.

Consumes the published public HTTPS release pointer
(``https://data.spicygov.ai/spicygov/fec-insights/current.json`` by default,
configurable via ``SPICYGOV_FEC_INSIGHTS_URL`` or ``SPICYREGS_DOMAIN``) through
its cryptographic verification chain:

1. ``current.json`` (``ddk-remote-pointer-v1``) -> ``release_manifest``
2. ``release.manifest.json`` (SHA-256 + byte size verified against pointer)
3. ``catalog.ddk.json`` (SHA-256 + byte size verified against manifest; fails
   closed unless ``audience == "public"``)
4. The three immutable public Parquet tables (SHA-256 + byte size verified on
   cache admission; fails closed unless every row declares ``audience='public'``):
   - ``fec_committee_cycle_clean_summary``
   - ``fec_committee_zip_concentration``
   - ``fec_bundling_committee_summary``

Privacy & runtime boundary:
- Strictly aggregate ``audience="public"`` civic insights (52 U.S.C. 30111(a)(4)):
  ``k >= 10`` distinct donors per 3-digit ZIP with complementary ``'SUP'`` rollup,
  coarsened/top-coded bundling summaries, and zero home addresses or donor names.
- Uses stdlib + ``httpx`` + ``duckdb`` only (no ``pyarrow``, ``polars``,
  ``pandas``, or private enclave dependencies).
"""

from __future__ import annotations

from collections.abc import Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
import hashlib
import json
import logging
import math
import os
from pathlib import Path
import re
import stat
import tempfile
import threading
from time import monotonic
from typing import Any, Literal
from urllib.parse import urljoin, urlsplit

import duckdb
import httpx

from spicy_regs.public_url import resolve_domain
from spicy_regs.runtime_bounds import bounded_connection, checkpoint, remaining_timeout

logger = logging.getLogger(__name__)

DEFAULT_FEC_INSIGHTS_URL = "https://data.spicygov.ai/spicygov/fec-insights/current.json"
FEC_INSIGHTS_POINTER_PATH = "spicygov/fec-insights/current.json"
EXPECTED_POINTER_SCHEMA_VERSION = "ddk-remote-pointer-v1"
EXPECTED_DATASET = "spicygov-fec-insights"
REQUIRED_AUDIENCE = "public"

FEC_INSIGHTS_TABLES: tuple[str, ...] = (
    "fec_committee_cycle_clean_summary",
    "fec_committee_zip_concentration",
    "fec_bundling_committee_summary",
)

TopMetric = Literal[
    "recurring_amount_share",
    "flagged_residential_cluster_count",
    "clean_amount_usd",
    "commercial_hq_amount_share",
]

TOP_METRICS: tuple[TopMetric, ...] = (
    "recurring_amount_share",
    "flagged_residential_cluster_count",
    "clean_amount_usd",
    "commercial_hq_amount_share",
)

VALID_COMMITTEE_TYPES: frozenset[str] = frozenset(
    {"C", "D", "E", "H", "I", "N", "O", "P", "Q", "S", "U", "V", "W", "X", "Y", "Z"}
)

USER_AGENT = "spicy-regs-fec-insights/1.0 (+https://spicygov.ai)"
MAX_CONTROL_BYTES = 16 * 1024 * 1024
MAX_PARQUET_BYTES = 128 * 1024 * 1024
DEFAULT_CONTROL_TIMEOUT_SECONDS = 10.0
DEFAULT_PARQUET_TIMEOUT_SECONDS = 30.0
DEFAULT_POINTER_TTL_SECONDS = 300.0
DEFAULT_DUCKDB_MEMORY_LIMIT = "512MB"
_READ_CHUNK_BYTES = 64 * 1024

PRIVACY_NOTICE = (
    "Strictly aggregate public civic insights (52 U.S.C. 30111(a)(4)); "
    "audience='public', k>=10 distinct donors per 3-digit ZIP with complementary "
    "'SUP' rollup, coarsened/top-coded bundling summaries, and zero home addresses "
    "or private donor names."
)

_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
_COMMITTEE_ID_RE = re.compile(r"^C[0-9]{8}$")
_REMOTE_KEY_RE = re.compile(r"^[A-Za-z0-9._/-]+$")
_LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})


class FecInsightsError(RuntimeError):
    """Base error for public FEC insights release resolution, verification, or reads."""


class FecInsightsAudienceError(FecInsightsError):
    """Fail-closed refusal when a release or Parquet is not strictly ``audience='public'``."""


class FecInsightsIntegrityError(FecInsightsError):
    """Fail-closed refusal on pointer/manifest/catalog/Parquet hash, size, or schema mismatch."""


class FecInsightsUnavailableError(FecInsightsError):
    """Transient or upstream network/HTTP unavailability for the public release."""


@dataclass(frozen=True)
class TableMember:
    """One immutable Parquet member pinned in ``release.manifest.json``."""

    remote_key: str
    url: str
    sha256: str
    size: int
    rows: int


@dataclass(frozen=True)
class TableMetadata:
    """Verified public table descriptor combining manifest pins and ``catalog.ddk.json`` metadata."""

    table_name: str
    alias: str
    description: str
    row_meaning: str
    purpose: str
    columns: tuple[dict[str, Any], ...]
    members: tuple[TableMember, ...]
    rows: int


@dataclass(frozen=True)
class FecInsightsRelease:
    """Verified, immutable ``audience='public'`` FEC insights release."""

    pointer_url: str
    base_url: str
    dataset: str
    release_id: str
    selection_revision: int | None
    audience: str
    disclosure_policy_sha256: str | None
    manifest_remote_key: str
    manifest_sha256: str
    catalog_remote_key: str
    catalog_sha256: str
    product_name: str
    product_purpose: str
    tables: dict[str, TableMetadata]
    relationships: tuple[dict[str, Any], ...]
    fetched_at: float

    def privacy_metadata(self) -> dict[str, Any]:
        return {
            "audience": self.audience,
            "k_anonymity_min_donors": 10,
            "zip_granularity": "zip3",
            "contains_home_addresses": False,
            "contains_donor_names": False,
            "disclosure_policy_sha256": self.disclosure_policy_sha256,
            "notice": PRIVACY_NOTICE,
        }

    def provenance(self, table_names: Iterable[str] | None = None) -> dict[str, Any]:
        selected = tuple(table_names) if table_names is not None else tuple(self.tables)
        table_pins: dict[str, Any] = {}
        for name in selected:
            meta = self.tables.get(name)
            if meta is None:
                continue
            first = meta.members[0]
            table_pins[name] = {
                "rows": meta.rows,
                "sha256": first.sha256 if len(meta.members) == 1 else [m.sha256 for m in meta.members],
                "size": sum(m.size for m in meta.members),
                "remote_key": first.remote_key if len(meta.members) == 1 else [m.remote_key for m in meta.members],
                "member_count": len(meta.members),
            }
        return {
            "dataset": self.dataset,
            "release_id": self.release_id,
            "selection_revision": self.selection_revision,
            "audience": self.audience,
            "pointer_url": self.pointer_url,
            "manifest_sha256": self.manifest_sha256,
            "catalog_sha256": self.catalog_sha256,
            "disclosure_policy_sha256": self.disclosure_policy_sha256,
            "tables": table_pins,
        }

    def mcp_description(self) -> dict[str, Any]:
        """JSON-serializable release snapshot pinned inside MCP DuckDB connections."""
        return {
            "status": "bound",
            "dataset": self.dataset,
            "release_id": self.release_id,
            "selection_revision": self.selection_revision,
            "audience": self.audience,
            "pointer_url": self.pointer_url,
            "manifest_remote_key": self.manifest_remote_key,
            "manifest_sha256": self.manifest_sha256,
            "catalog_remote_key": self.catalog_remote_key,
            "catalog_sha256": self.catalog_sha256,
            "disclosure_policy_sha256": self.disclosure_policy_sha256,
            "product_name": self.product_name,
            "product_purpose": self.product_purpose,
            "privacy": self.privacy_metadata(),
            "relationships": list(self.relationships),
            "tables": {
                name: {
                    "table_name": meta.table_name,
                    "alias": meta.alias,
                    "description": meta.description,
                    "row_meaning": meta.row_meaning,
                    "purpose": meta.purpose,
                    "rows": meta.rows,
                    "sha256": meta.members[0].sha256 if len(meta.members) == 1 else [m.sha256 for m in meta.members],
                    "size": sum(m.size for m in meta.members),
                    "remote_key": (
                        meta.members[0].remote_key if len(meta.members) == 1 else [m.remote_key for m in meta.members]
                    ),
                    "columns": list(meta.columns),
                }
                for name, meta in self.tables.items()
            },
        }


_cache_lock = threading.Lock()
_release_cache: dict[str, FecInsightsRelease] = {}
_verified_parquet_audience: set[tuple[str, str]] = set()


def clear_fec_insights_cache() -> None:
    """Clear in-process release pointer and verified-Parquet caches."""
    with _cache_lock:
        _release_cache.clear()
        _verified_parquet_audience.clear()


def _pointer_ttl_seconds() -> float:
    raw = os.environ.get("SPICYGOV_FEC_INSIGHTS_TTL", "").strip()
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
    return os.environ.get("SPICYGOV_FEC_INSIGHTS_ALLOW_LOOPBACK_HTTP", "").strip() == "1"


def _validate_pointer_url(url: str, *, allow_loopback_http: bool | None = None) -> str:
    cleaned = url.strip()
    if not cleaned:
        raise FecInsightsIntegrityError("FEC insights pointer URL must not be empty.")
    if any(ch in cleaned for ch in ("'", "\\", "\x00", "\n", "\r", " ", "\t")):
        raise FecInsightsIntegrityError("FEC insights pointer URL contains illegal characters.")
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
        raise FecInsightsIntegrityError(
            "FEC insights pointer URL must be a clean URL without credentials, query string, or fragment."
        )
    if parsed.scheme == "https":
        pass
    elif parsed.scheme == "http" and host in _LOOPBACK_HOSTS and _loopback_http_allowed(allow_loopback_http):
        pass
    else:
        raise FecInsightsIntegrityError(
            "FEC insights pointer URL must use https:// (loopback http:// requires explicit opt-in)."
        )
    path_parts = parsed.path.split("/")
    if (
        not parsed.path
        or not parsed.path.endswith(".json")
        or "/" not in parsed.path.lstrip("/")
        or "%" in parsed.path
        or any(part in (".", "..") for part in path_parts)
    ):
        raise FecInsightsIntegrityError(
            "FEC insights pointer URL must point to a clean JSON pointer path without traversal segments."
        )
    return cleaned


def resolve_fec_insights_url(
    pointer_url: str | None = None,
    *,
    allow_loopback_http: bool | None = None,
) -> str:
    """Resolve the public FEC insights pointer URL.

    Precedence:
    1. Explicit ``pointer_url`` argument.
    2. ``SPICYGOV_FEC_INSIGHTS_URL`` environment variable.
    3. ``SPICYREGS_DOMAIN`` environment variable (when explicitly set) ->
       ``https://data.<domain>/spicygov/fec-insights/current.json``.
    4. Default ``https://data.spicygov.ai/spicygov/fec-insights/current.json``.
    """
    if pointer_url is not None and pointer_url.strip():
        return _validate_pointer_url(pointer_url, allow_loopback_http=allow_loopback_http)
    env_url = os.environ.get("SPICYGOV_FEC_INSIGHTS_URL", "").strip()
    if env_url:
        return _validate_pointer_url(env_url, allow_loopback_http=allow_loopback_http)
    env_domain = os.environ.get("SPICYREGS_DOMAIN", "").strip()
    if env_domain:
        domain = resolve_domain()
        return _validate_pointer_url(
            f"https://data.{domain}/{FEC_INSIGHTS_POINTER_PATH}",
            allow_loopback_http=False,
        )
    return DEFAULT_FEC_INSIGHTS_URL


def resolve_cache_dir(cache_dir: Path | str | None = None) -> Path:
    """Resolve the local cache directory without hardcoded user paths."""
    if cache_dir is not None:
        return Path(cache_dir)
    env_dir = os.environ.get("SPICYGOV_FEC_INSIGHTS_CACHE_DIR", "").strip()
    if env_dir:
        return Path(env_dir)
    return Path(tempfile.gettempdir()) / "spicy-regs-fec-insights"


def normalize_committee_id(committee_id: str) -> str:
    """Normalize and validate a 9-character FEC committee identifier (``^C[0-9]{8}$``)."""
    cleaned = committee_id.strip().upper()
    if not _COMMITTEE_ID_RE.fullmatch(cleaned):
        raise ValueError(
            f"Invalid FEC committee_id {committee_id!r}; expected 9-character ID matching ^C[0-9]{{8}}$ (e.g. 'C00000422')."
        )
    return cleaned


def normalize_committee_type(committee_type: str) -> str:
    """Normalize and validate a 1-letter FEC committee type code."""
    cleaned = committee_type.strip().upper()
    if cleaned not in VALID_COMMITTEE_TYPES:
        allowed = ", ".join(sorted(VALID_COMMITTEE_TYPES))
        raise ValueError(
            f"Invalid committee_type {committee_type!r}; expected one of: {allowed}."
        )
    return cleaned


def _validate_hex64(value: Any, label: str) -> str:
    if not isinstance(value, str) or not _HEX64_RE.fullmatch(value):
        raise FecInsightsIntegrityError(f"Invalid {label}: expected 64-character lowercase hex digest.")
    return value


def _validate_non_negative_int(value: Any, label: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise FecInsightsIntegrityError(f"Invalid {label}: expected non-negative integer.")
    return value


def _validate_remote_key(value: Any, *, release_id: str, label: str) -> str:
    if not isinstance(value, str) or not value:
        raise FecInsightsIntegrityError(f"Invalid {label}: expected non-empty relative remote_key.")
    if value.startswith("/") or not _REMOTE_KEY_RE.fullmatch(value):
        raise FecInsightsIntegrityError(
            f"Invalid {label}: remote_key must be a relative path matching ^[A-Za-z0-9._/-]+$."
        )
    parts = value.split("/")
    if any(part in ("", ".", "..") for part in parts):
        raise FecInsightsIntegrityError(f"Invalid {label}: remote_key contains invalid path segments.")
    expected_prefix = f"releases/{release_id}/"
    if not value.startswith(expected_prefix):
        raise FecInsightsIntegrityError(
            f"Invalid {label}: remote_key must stay inside immutable prefix {expected_prefix!r}."
        )
    return value


def _join_same_origin(base_url: str, remote_key: str, *, label: str) -> str:
    """Join ``base_url`` and validated ``remote_key`` and re-verify exact same-origin invariants."""
    normalized_base = base_url.rstrip("/")
    candidate = urljoin(f"{normalized_base}/", remote_key)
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
        raise FecInsightsIntegrityError(f"Derived URL for {label} violated same-origin invariants.")
    return candidate


def _ensure_private_dir(path: Path) -> None:
    try:
        path.mkdir(parents=True, mode=0o700, exist_ok=True)
        fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    except OSError as exc:
        raise FecInsightsIntegrityError(f"Cache directory {path} is not a safe private directory: {exc}") from exc
    try:
        info = os.fstat(fd)
        if info.st_uid != os.geteuid():
            raise FecInsightsIntegrityError(f"Cache directory {path} is not owned by the current user.")
        if stat.S_IMODE(info.st_mode) & 0o077:
            os.fchmod(fd, 0o700)
    except OSError as exc:
        raise FecInsightsIntegrityError(f"Cannot verify permissions on cache directory {path}: {exc}") from exc
    finally:
        os.close(fd)


def _http_timeout(default_seconds: float) -> httpx.Timeout:
    bounded = remaining_timeout(default_seconds)
    read_timeout = max(0.5, bounded)
    connect_timeout = min(5.0, read_timeout)
    return httpx.Timeout(read_timeout, connect=connect_timeout)


def _client_trust_env(url: str) -> bool:
    """Bypass environment HTTP proxies for local loopback test endpoints while preserving proxy support for HTTPS."""
    host = (urlsplit(url).hostname or "").lower()
    return host not in _LOOPBACK_HOSTS


def _fetch_bytes(url: str, *, max_bytes: int, timeout: float = DEFAULT_CONTROL_TIMEOUT_SECONDS) -> bytes:
    checkpoint()
    headers = {"User-Agent": USER_AGENT, "Accept-Encoding": "identity"}
    buf = bytearray()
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
                raise FecInsightsUnavailableError(
                    f"HTTP {response.status_code} fetching public FEC insights resource: {url}"
                )
            for chunk in response.iter_raw():
                checkpoint()
                if not chunk:
                    continue
                if len(buf) + len(chunk) > max_bytes:
                    raise FecInsightsIntegrityError(f"Resource exceeds {max_bytes}-byte safety cap: {url}")
                buf.extend(chunk)
    except (FecInsightsError, TimeoutError):
        raise
    except (httpx.HTTPError, httpx.InvalidURL, OSError) as exc:
        raise FecInsightsUnavailableError(f"Could not fetch public FEC insights resource {url}: {exc}") from exc
    return bytes(buf)


def _parse_json_bytes(raw: bytes, label: str) -> dict[str, Any]:
    try:
        parsed = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise FecInsightsIntegrityError(f"Malformed JSON in {label}: {exc}") from exc
    if not isinstance(parsed, dict):
        raise FecInsightsIntegrityError(f"Expected JSON object in {label}.")
    return parsed


def _verify_bytes_digest(raw: bytes, *, expected_sha256: str, expected_size: int | None, label: str) -> None:
    if expected_size is not None and len(raw) != expected_size:
        raise FecInsightsIntegrityError(
            f"{label} size mismatch: expected {expected_size} bytes, got {len(raw)}."
        )
    actual_sha256 = hashlib.sha256(raw).hexdigest()
    if actual_sha256 != expected_sha256:
        raise FecInsightsIntegrityError(
            f"{label} SHA-256 mismatch: expected {expected_sha256}, got {actual_sha256}."
        )


def _extract_catalog_table_info(catalog: Mapping[str, Any]) -> dict[str, dict[str, Any]]:
    datasets_by_title: dict[str, dict[str, Any]] = {}
    for entry in catalog.get("datasets") or ():
        if not isinstance(entry, Mapping):
            continue
        title = entry.get("title")
        if isinstance(title, str) and title:
            datasets_by_title[title] = dict(entry)

    assembly = (catalog.get("extensions") or {}).get("urn:ddk:catalog:assembly") or {}
    definitions = assembly.get("datasetDefinitions") if isinstance(assembly, Mapping) else {}
    if not isinstance(definitions, Mapping):
        definitions = {}

    result: dict[str, dict[str, Any]] = {}
    for table_name in FEC_INSIGHTS_TABLES:
        ds = datasets_by_title.get(table_name, {})
        alias = str(ds.get("alias") or table_name.replace("_", "-"))
        raw_defn = definitions.get(alias)
        defn: Mapping[str, Any] = raw_defn if isinstance(raw_defn, Mapping) else {}
        raw_contract = ds.get("contract")
        contract: Mapping[str, Any] = raw_contract if isinstance(raw_contract, Mapping) else {}
        raw_contract_desc = contract.get("description")
        contract_desc: Mapping[str, Any] = raw_contract_desc if isinstance(raw_contract_desc, Mapping) else {}
        props = defn.get("properties")
        columns: list[dict[str, Any]] = []
        if isinstance(props, Sequence) and not isinstance(props, (str, bytes)):
            for prop in props:
                if not isinstance(prop, Mapping):
                    continue
                col_name = prop.get("name")
                if not isinstance(col_name, str) or not col_name:
                    continue
                columns.append(
                    {
                        "column_name": col_name,
                        "column_type": str(prop.get("physicalType") or prop.get("logicalType") or ""),
                        "description": str(prop.get("description") or ""),
                        "required": bool(prop.get("required", False)),
                    }
                )
        result[table_name] = {
            "alias": alias,
            "description": str(ds.get("description") or (defn.get("description") if isinstance(defn, Mapping) else "") or ""),
            "row_meaning": str(
                ds.get("rowMeaning")
                or (defn.get("dataGranularityDescription") if isinstance(defn, Mapping) else "")
                or ""
            ),
            "purpose": str(contract_desc.get("purpose") or PRIVACY_NOTICE),
            "columns": tuple(columns),
        }
    return result


def _parse_and_verify_release(pointer_url: str) -> FecInsightsRelease:
    base_url = pointer_url.rsplit("/", 1)[0]

    pointer_raw = _fetch_bytes(pointer_url, max_bytes=MAX_CONTROL_BYTES)
    pointer = _parse_json_bytes(pointer_raw, "current.json")

    if pointer.get("schema_version") != EXPECTED_POINTER_SCHEMA_VERSION:
        raise FecInsightsIntegrityError(
            f"Unexpected FEC insights pointer schema_version: {pointer.get('schema_version')!r}"
        )
    if pointer.get("dataset") != EXPECTED_DATASET:
        raise FecInsightsIntegrityError(f"Unexpected FEC insights dataset: {pointer.get('dataset')!r}")

    release_id = _validate_hex64(pointer.get("release_id"), "pointer.release_id")
    selection_revision = pointer.get("selection_revision")
    if selection_revision is not None and (isinstance(selection_revision, bool) or not isinstance(selection_revision, int)):
        raise FecInsightsIntegrityError("pointer.selection_revision must be an integer or null.")

    manifest_ref = pointer.get("release_manifest")
    if not isinstance(manifest_ref, Mapping):
        raise FecInsightsIntegrityError("pointer.release_manifest is missing.")
    manifest_key = _validate_remote_key(
        manifest_ref.get("remote_key"), release_id=release_id, label="pointer.release_manifest.remote_key"
    )
    manifest_sha256 = _validate_hex64(manifest_ref.get("sha256"), "pointer.release_manifest.sha256")
    manifest_size = (
        _validate_non_negative_int(manifest_ref["size"], "pointer.release_manifest.size")
        if "size" in manifest_ref and manifest_ref["size"] is not None
        else None
    )

    manifest_url = _join_same_origin(base_url, manifest_key, label="release.manifest.json")
    manifest_raw = _fetch_bytes(manifest_url, max_bytes=MAX_CONTROL_BYTES)
    _verify_bytes_digest(
        manifest_raw,
        expected_sha256=manifest_sha256,
        expected_size=manifest_size,
        label="release.manifest.json",
    )
    manifest = _parse_json_bytes(manifest_raw, "release.manifest.json")
    if manifest.get("release_id") != release_id:
        raise FecInsightsIntegrityError("release.manifest.json release_id does not match pointer.")
    if manifest.get("dataset") != EXPECTED_DATASET:
        raise FecInsightsIntegrityError("release.manifest.json dataset does not match pointer.")

    catalog_artifacts = manifest.get("catalog_artifacts")
    if not isinstance(catalog_artifacts, Sequence) or isinstance(catalog_artifacts, (str, bytes)):
        raise FecInsightsIntegrityError("release.manifest.json is missing catalog_artifacts.")
    catalog_entry = next(
        (
            entry
            for entry in catalog_artifacts
            if isinstance(entry, Mapping) and entry.get("name") == "catalog.ddk.json"
        ),
        None,
    )
    if catalog_entry is None:
        raise FecInsightsIntegrityError("release.manifest.json does not list catalog.ddk.json.")
    catalog_key = _validate_remote_key(
        catalog_entry.get("remote_key"), release_id=release_id, label="catalog.ddk.json remote_key"
    )
    catalog_sha256 = _validate_hex64(catalog_entry.get("sha256"), "catalog.ddk.json sha256")
    catalog_size = (
        _validate_non_negative_int(catalog_entry["size"], "catalog.ddk.json size")
        if "size" in catalog_entry and catalog_entry["size"] is not None
        else None
    )

    catalog_url = _join_same_origin(base_url, catalog_key, label="catalog.ddk.json")
    catalog_raw = _fetch_bytes(catalog_url, max_bytes=MAX_CONTROL_BYTES)
    _verify_bytes_digest(
        catalog_raw,
        expected_sha256=catalog_sha256,
        expected_size=catalog_size,
        label="catalog.ddk.json",
    )
    catalog = _parse_json_bytes(catalog_raw, "catalog.ddk.json")

    audience = catalog.get("audience")
    if audience != REQUIRED_AUDIENCE:
        raise FecInsightsAudienceError(
            f"Refusing non-public FEC insights catalog: expected audience={REQUIRED_AUDIENCE!r}, got {audience!r}."
        )

    disclosure_policy = catalog.get("disclosurePolicy")
    disclosure_sha = (
        disclosure_policy.get("sha256")
        if isinstance(disclosure_policy, Mapping) and isinstance(disclosure_policy.get("sha256"), str)
        else None
    )

    products = catalog.get("products")
    product_name = "SpicyGov Public FEC Donor & Bundling Insights"
    product_purpose = PRIVACY_NOTICE
    if isinstance(products, Sequence) and not isinstance(products, (str, bytes)) and products:
        first_product = products[0]
        if isinstance(first_product, Mapping):
            if isinstance(first_product.get("name"), str) and first_product["name"]:
                product_name = first_product["name"]
            desc = first_product.get("description")
            if isinstance(desc, Mapping) and isinstance(desc.get("purpose"), str) and desc["purpose"]:
                product_purpose = desc["purpose"]

    catalog_tables = _extract_catalog_table_info(catalog)

    logical_tables = manifest.get("logical_tables")
    if not isinstance(logical_tables, Sequence) or isinstance(logical_tables, (str, bytes)):
        raise FecInsightsIntegrityError("release.manifest.json is missing logical_tables.")

    manifest_tables: dict[str, list[TableMember]] = {}
    for entry in logical_tables:
        if not isinstance(entry, Mapping):
            continue
        table_name = entry.get("table_name")
        if table_name not in FEC_INSIGHTS_TABLES:
            continue
        raw_members = entry.get("members")
        if not isinstance(raw_members, Sequence) or isinstance(raw_members, (str, bytes)) or not raw_members:
            raise FecInsightsIntegrityError(f"Logical table {table_name!r} has no Parquet members.")
        members: list[TableMember] = []
        for idx, raw_member in enumerate(raw_members):
            if not isinstance(raw_member, Mapping):
                raise FecInsightsIntegrityError(f"Invalid member {idx} for table {table_name!r}.")
            member: dict[Any, Any] = dict(raw_member)
            rkey = _validate_remote_key(
                member.get("remote_key"), release_id=release_id, label=f"{table_name}.members[{idx}].remote_key"
            )
            if not rkey.endswith(".parquet"):
                raise FecInsightsIntegrityError(f"Table member {rkey!r} must be a .parquet file.")
            m_sha = _validate_hex64(member.get("sha256"), f"{table_name}.members[{idx}].sha256")
            m_size = _validate_non_negative_int(member.get("size"), f"{table_name}.members[{idx}].size")
            m_rows = _validate_non_negative_int(member.get("rows"), f"{table_name}.members[{idx}].rows")
            members.append(
                TableMember(
                    remote_key=rkey,
                    url=_join_same_origin(base_url, rkey, label=f"{table_name}.members[{idx}]"),
                    sha256=m_sha,
                    size=m_size,
                    rows=m_rows,
                )
            )
        manifest_tables[table_name] = members

    missing_tables = [name for name in FEC_INSIGHTS_TABLES if name not in manifest_tables]
    if missing_tables:
        raise FecInsightsIntegrityError(
            f"release.manifest.json is missing required public FEC insights tables: {', '.join(missing_tables)}."
        )

    tables: dict[str, TableMetadata] = {}
    for table_name in FEC_INSIGHTS_TABLES:
        members_tuple = tuple(manifest_tables[table_name])
        cat_info = catalog_tables[table_name]
        tables[table_name] = TableMetadata(
            table_name=table_name,
            alias=cat_info["alias"],
            description=cat_info["description"],
            row_meaning=cat_info["row_meaning"],
            purpose=cat_info["purpose"],
            columns=cat_info["columns"],
            members=members_tuple,
            rows=sum(m.rows for m in members_tuple),
        )

    raw_rels = catalog.get("relationships")
    relationships = tuple(
        dict(rel) for rel in raw_rels if isinstance(rel, Mapping)
    ) if isinstance(raw_rels, Sequence) and not isinstance(raw_rels, (str, bytes)) else ()

    return FecInsightsRelease(
        pointer_url=pointer_url,
        base_url=base_url,
        dataset=EXPECTED_DATASET,
        release_id=release_id,
        selection_revision=selection_revision,
        audience=REQUIRED_AUDIENCE,
        disclosure_policy_sha256=disclosure_sha,
        manifest_remote_key=manifest_key,
        manifest_sha256=manifest_sha256,
        catalog_remote_key=catalog_key,
        catalog_sha256=catalog_sha256,
        product_name=product_name,
        product_purpose=product_purpose,
        tables=tables,
        relationships=relationships,
        fetched_at=monotonic(),
    )


def load_fec_insights_release(
    *,
    pointer_url: str | None = None,
    force_refresh: bool = False,
    allow_loopback_http: bool | None = None,
) -> FecInsightsRelease:
    """Resolve and cryptographically verify the current public FEC insights release."""
    resolved_url = resolve_fec_insights_url(pointer_url, allow_loopback_http=allow_loopback_http)
    ttl = _pointer_ttl_seconds()
    now = monotonic()
    with _cache_lock:
        cached = _release_cache.get(resolved_url)
        if cached is not None and not force_refresh and (ttl > 0 and (now - cached.fetched_at) < ttl):
            return cached

    try:
        fresh = _parse_and_verify_release(resolved_url)
    except FecInsightsUnavailableError:
        if cached is not None and not force_refresh:
            logger.warning(
                "FEC insights pointer refresh failed for %s; serving previously verified release %s",
                resolved_url,
                cached.release_id[:12],
            )
            return cached
        raise

    with _cache_lock:
        if len(_release_cache) >= 16:
            _release_cache.clear()
        _release_cache[resolved_url] = fresh
    return fresh


@contextmanager
def _open_hardened_duckdb(allowed_paths: Sequence[Path]) -> Iterator[duckdb.DuckDBPyConnection]:
    """Open a locked-down read-only DuckDB connection restricted strictly to ``allowed_paths``."""
    temp_root = os.environ.get("SPICY_REGS_TEMP_DIR") or tempfile.gettempdir()
    with tempfile.TemporaryDirectory(prefix="spicy-fec-duckdb-", dir=temp_root) as spill_dir:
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
                con.execute("SET allowed_paths=?", [[str(path) for path in allowed_paths]])
                con.execute("SET enable_external_access=false")
                con.execute("SET lock_configuration=true")
                yield con
        except duckdb.Error as exc:
            raise FecInsightsIntegrityError(f"DuckDB read over public FEC insights Parquet failed: {exc}") from exc
        finally:
            con.close()


def _verify_cached_file(path: Path, *, expected_sha256: str, expected_size: int) -> bool:
    """Verify an existing cached Parquet file safely (no symlinks, owner-only, exact size & SHA-256)."""
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError:
        return False
    except OSError as exc:
        raise FecInsightsIntegrityError(f"Cannot safely inspect cached FEC insights file {path}: {exc}") from exc
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_uid != os.geteuid():
            raise FecInsightsIntegrityError(f"Cached FEC insights entry is not an owned regular file: {path}")
        if info.st_size != expected_size:
            return False
        digest = hashlib.sha256()
        while chunk := os.read(fd, _READ_CHUNK_BYTES):
            checkpoint()
            digest.update(chunk)
        return digest.hexdigest() == expected_sha256
    finally:
        os.close(fd)


def _sql_parquet_list(paths: Sequence[Path]) -> str:
    escaped = ", ".join("'" + str(path).replace("'", "''") + "'" for path in paths)
    return f"read_parquet([{escaped}], hive_partitioning=false)"


def _verify_single_parquet_public_audience(path: Path, table_name: str) -> None:
    """Fail-closed check that ``path`` has a ``VARCHAR`` ``audience`` column with every row equal to ``'public'``."""
    scan = _sql_parquet_list((path,))
    with _open_hardened_duckdb((path,)) as con:
        described = con.execute(f"DESCRIBE SELECT * FROM {scan}").fetchall()
        column_types = {row[0]: str(row[1]).upper() for row in described}
        if "audience" not in column_types:
            raise FecInsightsAudienceError(
                f"Refusing FEC insights table {table_name!r}: missing required 'audience' column."
            )
        if column_types["audience"] != "VARCHAR":
            raise FecInsightsAudienceError(
                f"Refusing FEC insights table {table_name!r}: expected VARCHAR 'audience' column, "
                f"got {column_types['audience']!r}."
            )
        row = con.execute(f"SELECT COUNT(*) FROM {scan} WHERE audience IS DISTINCT FROM 'public'").fetchone()
        non_public = int(row[0]) if row is not None else 0
        if non_public > 0:
            raise FecInsightsAudienceError(
                f"Refusing FEC insights table {table_name!r}: found {non_public} row(s) with audience != 'public'."
            )


def _download_verified_parquet(
    member: TableMember,
    dest: Path,
    *,
    table_name: str,
    timeout: float = DEFAULT_PARQUET_TIMEOUT_SECONDS,
) -> Path:
    _ensure_private_dir(dest.parent)
    cache_key = (str(dest), member.sha256)
    if _verify_cached_file(dest, expected_sha256=member.sha256, expected_size=member.size):
        with _cache_lock:
            already_verified = cache_key in _verified_parquet_audience
        if not already_verified:
            try:
                _verify_single_parquet_public_audience(dest, table_name)
            except (FecInsightsAudienceError, FecInsightsIntegrityError):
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
                    trust_env=_client_trust_env(member.url),
                ) as client,
                client.stream("GET", member.url) as response,
            ):
                if response.status_code != 200:
                    raise FecInsightsUnavailableError(
                        f"HTTP {response.status_code} downloading FEC insights Parquet: {member.url}"
                    )
                for chunk in response.iter_raw():
                    checkpoint()
                    if not chunk:
                        continue
                    written += len(chunk)
                    if written > MAX_PARQUET_BYTES:
                        raise FecInsightsIntegrityError(
                            f"FEC insights Parquet exceeds {MAX_PARQUET_BYTES}-byte limit: {member.url}"
                        )
                    digest.update(chunk)
                    tmp.write(chunk)
            tmp.flush()
            os.fchmod(tmp.fileno(), 0o400)
        if written != member.size:
            raise FecInsightsIntegrityError(
                f"Parquet size mismatch for {member.remote_key}: expected {member.size}, got {written}."
            )
        actual_sha256 = digest.hexdigest()
        if actual_sha256 != member.sha256:
            raise FecInsightsIntegrityError(
                f"Parquet SHA-256 mismatch for {member.remote_key}: expected {member.sha256}, got {actual_sha256}."
            )
        # Validate schema and audience=='public' on the staged temp file BEFORE publishing to dest.
        _verify_single_parquet_public_audience(tmp_path, table_name)
        os.replace(tmp_path, dest)
        tmp_path = None
        with _cache_lock:
            if len(_verified_parquet_audience) >= 256:
                _verified_parquet_audience.clear()
            _verified_parquet_audience.add(cache_key)
    except (FecInsightsError, TimeoutError):
        raise
    except (httpx.HTTPError, httpx.InvalidURL, OSError) as exc:
        raise FecInsightsUnavailableError(f"Could not download FEC insights Parquet {member.url}: {exc}") from exc
    finally:
        if tmp_path is not None:
            try:
                tmp_path.unlink(missing_ok=True)
            except OSError:
                pass
    return dest


def ensure_table_cached(
    release: FecInsightsRelease,
    table_name: str,
    *,
    cache_dir: Path | str | None = None,
) -> tuple[Path, ...]:
    """Download (if needed), SHA-256-verify, and pre-commit audience-verify a public FEC insights table."""
    if release.audience != REQUIRED_AUDIENCE:
        raise FecInsightsAudienceError(
            f"Refusing non-public release audience={release.audience!r} for {table_name!r}."
        )
    meta = release.tables.get(table_name)
    if meta is None:
        raise FecInsightsIntegrityError(f"Unknown FEC insights table: {table_name!r}")

    root = resolve_cache_dir(cache_dir)
    _ensure_private_dir(root)
    release_dir = root / release.release_id
    _ensure_private_dir(release_dir)
    table_dir = release_dir / table_name
    _ensure_private_dir(table_dir)

    paths: list[Path] = []
    for idx, member in enumerate(meta.members):
        dest = table_dir / f"{idx:04d}-{member.sha256[:16]}.parquet"
        paths.append(_download_verified_parquet(member, dest, table_name=table_name))

    return tuple(paths)


def view_sql_for_table(table: TableMetadata, paths: Sequence[Path]) -> str:
    """Build a read-only DuckDB SELECT body projecting declared columns with ``audience = 'public'``."""
    scan = _sql_parquet_list(paths)
    if table.columns:
        projected = ", ".join('"' + col["column_name"].replace('"', '""') + '"' for col in table.columns)
    else:
        projected = "*"
    return f"SELECT {projected} FROM {scan} WHERE audience = 'public'"


def _json_scalar(value: Any) -> Any:
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, Decimal):
        return round(float(value), 2)
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    return str(value)


def _row_to_dict(columns: Sequence[str], row: Sequence[Any]) -> dict[str, Any]:
    return {col: _json_scalar(val) for col, val in zip(columns, row, strict=True)}


def get_committee_fec_insights(
    committee_id: str,
    *,
    cycle: int | None = None,
    top_zip_limit: int = 10,
    pointer_url: str | None = None,
    cache_dir: Path | str | None = None,
) -> dict[str, Any]:
    """Fetch public cleaned totals, recurring share, address mix, bundling, and top zip3 cells for a committee."""
    normalized_id = normalize_committee_id(committee_id)
    if cycle is not None and (isinstance(cycle, bool) or not isinstance(cycle, int) or not (1976 <= cycle <= 2100)):
        raise ValueError(f"Invalid cycle {cycle!r}; expected an election cycle year between 1976 and 2100.")
    if isinstance(top_zip_limit, bool) or not isinstance(top_zip_limit, int) or not (1 <= top_zip_limit <= 50):
        raise ValueError(f"Invalid top_zip_limit {top_zip_limit!r}; expected an integer between 1 and 50.")

    release = load_fec_insights_release(pointer_url=pointer_url)
    summary_paths = ensure_table_cached(release, "fec_committee_cycle_clean_summary", cache_dir=cache_dir)
    zip_paths = ensure_table_cached(release, "fec_committee_zip_concentration", cache_dir=cache_dir)
    bundling_paths = ensure_table_cached(release, "fec_bundling_committee_summary", cache_dir=cache_dir)

    summary_scan = _sql_parquet_list(summary_paths)
    zip_scan = _sql_parquet_list(zip_paths)
    bundling_scan = _sql_parquet_list(bundling_paths)

    with _open_hardened_duckdb((*summary_paths, *zip_paths, *bundling_paths)) as con:
        cur = con.execute(
            f"SELECT * FROM {summary_scan} WHERE reporting_committee_id = ? AND audience = 'public' ORDER BY cycle DESC",
            [normalized_id],
        )
        summary_cols = [desc[0] for desc in cur.description or ()]
        all_summary_rows = [_row_to_dict(summary_cols, row) for row in cur.fetchall()]

        available_cycles = [int(row["cycle"]) for row in all_summary_rows if row.get("cycle") is not None]
        if cycle is not None:
            selected_row = next((row for row in all_summary_rows if row.get("cycle") == cycle), None)
        else:
            selected_row = all_summary_rows[0] if all_summary_rows else None

        if selected_row is None:
            return {
                "status": "ok",
                "found": False,
                "committee_id": normalized_id,
                "requested_cycle": cycle,
                "available_cycles": available_cycles,
                "message": (
                    f"No public FEC insights row found for {normalized_id}"
                    + (f" in cycle {cycle}." if cycle is not None else ".")
                    + (f" Available cycles: {available_cycles}." if available_cycles else "")
                ),
                "privacy": release.privacy_metadata(),
                "provenance": release.provenance(),
            }

        selected_cycle = int(selected_row["cycle"])
        other_cycles = [
            {
                "cycle": int(row["cycle"]),
                "clean_amount_usd": row.get("clean_amount_usd"),
                "clean_transaction_count": row.get("clean_transaction_count"),
                "recurring_amount_share": row.get("recurring_amount_share"),
                "distinct_donors": row.get("distinct_donors"),
                "distinct_donors_band": row.get("distinct_donors_band"),
            }
            for row in all_summary_rows
            if row.get("cycle") != selected_cycle
        ]

        b_cur = con.execute(
            f"SELECT * FROM {bundling_scan} "
            "WHERE reporting_committee_id = ? AND cycle = ? AND audience = 'public' LIMIT 1",
            [normalized_id, selected_cycle],
        )
        b_cols = [desc[0] for desc in b_cur.description or ()]
        b_raw = b_cur.fetchone()
        bundling_row = _row_to_dict(b_cols, b_raw) if b_raw is not None else None

        z_cur = con.execute(
            f"SELECT zip3, distinct_donors, clean_transaction_count, clean_amount_usd, committee_amount_share, "
            "recurring_transaction_count, recurring_amount_usd, recurring_amount_share, "
            "commercial_hq_transaction_count, commercial_hq_amount_usd, commercial_hq_amount_share, "
            "residential_amount_share, flagged_bundling_cluster_count, flagged_bundled_amount_usd, "
            "bundling_amount_coarsened "
            f"FROM {zip_scan} "
            "WHERE reporting_committee_id = ? AND cycle = ? AND audience = 'public' "
            "AND NOT COALESCE(is_suppressed_rollup, FALSE) AND distinct_donors >= 10 "
            "ORDER BY clean_amount_usd DESC NULLS LAST, distinct_donors DESC, zip3 ASC "
            "LIMIT ?",
            [normalized_id, selected_cycle, top_zip_limit],
        )
        z_cols = [desc[0] for desc in z_cur.description or ()]
        top_zip3 = [_row_to_dict(z_cols, row) for row in z_cur.fetchall()]

        sup_cur = con.execute(
            f"SELECT zip3, distinct_donors, clean_transaction_count, clean_amount_usd, committee_amount_share, "
            "recurring_amount_share, commercial_hq_amount_share, residential_amount_share "
            f"FROM {zip_scan} "
            "WHERE reporting_committee_id = ? AND cycle = ? AND audience = 'public' "
            "AND COALESCE(is_suppressed_rollup, FALSE) "
            "LIMIT 1",
            [normalized_id, selected_cycle],
        )
        sup_cols = [desc[0] for desc in sup_cur.description or ()]
        sup_raw = sup_cur.fetchone()
        suppressed_rollup = _row_to_dict(sup_cols, sup_raw) if sup_raw is not None else None

    raw_amount = selected_row.get("raw_staged_amount_usd")
    clean_amount = selected_row.get("clean_amount_usd")
    total_removed = (
        round(float(raw_amount) - float(clean_amount), 2)
        if isinstance(raw_amount, (int, float)) and isinstance(clean_amount, (int, float))
        else None
    )

    bundling_summary: dict[str, Any] | None = None
    if bundling_row is not None:
        bundling_summary = {
            "scored_candidate_cluster_count": bundling_row.get("scored_candidate_cluster_count"),
            "flagged_residential_cluster_count": bundling_row.get("flagged_residential_cluster_count"),
            "flagged_bundled_amount_usd": bundling_row.get("flagged_bundled_amount_usd"),
            "flagged_amount_coarsened": bundling_row.get("flagged_amount_coarsened"),
            "flagged_share_of_clean_amount": bundling_row.get("flagged_share_of_clean_amount"),
            "max_cluster_surname_count_capped": bundling_row.get("max_cluster_surname_count_capped"),
            "median_flagged_bundling_score": bundling_row.get("median_flagged_bundling_score"),
            "flagged_distinct_zip3_count": bundling_row.get("flagged_distinct_zip3_count"),
            "commercial_hq_transaction_count": bundling_row.get("commercial_hq_transaction_count"),
            "commercial_hq_amount_usd": bundling_row.get("commercial_hq_amount_usd"),
            "commercial_hq_amount_share": bundling_row.get("commercial_hq_amount_share"),
        }

    return {
        "status": "ok",
        "found": True,
        "committee_id": normalized_id,
        "selected_cycle": selected_cycle,
        "available_cycles": available_cycles,
        "committee": {
            "reporting_committee_id": selected_row.get("reporting_committee_id"),
            "committee_name": selected_row.get("committee_name"),
            "committee_type": selected_row.get("committee_type"),
            "committee_type_full": selected_row.get("committee_type_full"),
            "party": selected_row.get("party"),
            "organization_id": selected_row.get("organization_id"),
            "fec_policy_version": selected_row.get("fec_policy_version"),
            "spicyentities_lock_sha256": selected_row.get("spicyentities_lock_sha256"),
            "as_of_date": selected_row.get("as_of_date"),
        },
        "clean_totals": {
            "raw_staged_rows": selected_row.get("raw_staged_rows"),
            "raw_staged_amount_usd": raw_amount,
            "clean_transaction_count": selected_row.get("clean_transaction_count"),
            "clean_amount_usd": clean_amount,
            "direct_transaction_count": selected_row.get("direct_transaction_count"),
            "direct_amount_usd": selected_row.get("direct_amount_usd"),
            "conduit_earmark_transaction_count": selected_row.get("conduit_earmark_transaction_count"),
            "conduit_earmark_amount_usd": selected_row.get("conduit_earmark_amount_usd"),
            "conduit_earmark_amount_share": selected_row.get("conduit_earmark_amount_share"),
            "actblue_earmark_amount_usd": selected_row.get("actblue_earmark_amount_usd"),
            "winred_earmark_amount_usd": selected_row.get("winred_earmark_amount_usd"),
            "other_conduit_earmark_amount_usd": selected_row.get("other_conduit_earmark_amount_usd"),
            "distinct_donors": selected_row.get("distinct_donors"),
            "distinct_donors_band": selected_row.get("distinct_donors_band"),
            "distinct_donors_suppressed": selected_row.get("distinct_donors_suppressed"),
        },
        "deduplication_deltas": {
            "superseded_filing_rows_dropped": selected_row.get("superseded_filing_rows_dropped"),
            "superseded_filing_amount_usd_dropped": selected_row.get("superseded_filing_amount_usd_dropped"),
            "amended_tx_duplicate_rows_dropped": selected_row.get("amended_tx_duplicate_rows_dropped"),
            "amended_tx_duplicate_amount_usd_dropped": selected_row.get("amended_tx_duplicate_amount_usd_dropped"),
            "conduit_passthrough_rows_dropped": selected_row.get("conduit_passthrough_rows_dropped"),
            "conduit_passthrough_amount_usd_dropped": selected_row.get("conduit_passthrough_amount_usd_dropped"),
            "other_excluded_rows_dropped": selected_row.get("other_excluded_rows_dropped"),
            "total_amount_usd_removed": total_removed,
        },
        "recurring_donations": {
            "recurring_transaction_count": selected_row.get("recurring_transaction_count"),
            "recurring_amount_usd": selected_row.get("recurring_amount_usd"),
            "recurring_transaction_share": selected_row.get("recurring_transaction_share"),
            "recurring_amount_share": selected_row.get("recurring_amount_share"),
            "recurring_series_count": selected_row.get("recurring_series_count"),
            "recurring_weekly_rows": selected_row.get("recurring_weekly_rows"),
            "recurring_biweekly_rows": selected_row.get("recurring_biweekly_rows"),
            "recurring_monthly_rows": selected_row.get("recurring_monthly_rows"),
        },
        "address_mix": {
            "commercial_hq_amount_share": selected_row.get("addr_commercial_hq_amount_share"),
            "residential_amount_share": selected_row.get("addr_residential_amount_share"),
            "single_family": {
                "rows": selected_row.get("addr_single_family_rows"),
                "amount_usd": selected_row.get("addr_single_family_amount_usd"),
            },
            "multi_unit": {
                "rows": selected_row.get("addr_multi_unit_rows"),
                "amount_usd": selected_row.get("addr_multi_unit_amount_usd"),
            },
            "same_surname_hh": {
                "rows": selected_row.get("addr_same_surname_hh_rows"),
                "amount_usd": selected_row.get("addr_same_surname_hh_amount_usd"),
            },
            "po_box": {
                "rows": selected_row.get("addr_po_box_rows"),
                "amount_usd": selected_row.get("addr_po_box_amount_usd"),
            },
            "commercial_hq": {
                "rows": selected_row.get("addr_commercial_hq_rows"),
                "amount_usd": selected_row.get("addr_commercial_hq_amount_usd"),
            },
            "unparsed": {
                "rows": selected_row.get("addr_unparsed_rows"),
                "amount_usd": selected_row.get("addr_unparsed_amount_usd"),
            },
        },
        "bundling_summary": bundling_summary,
        "top_zip3_concentrations": top_zip3,
        "suppressed_zip3_rollup": suppressed_rollup,
        "other_cycles_summary": other_cycles,
        "privacy": release.privacy_metadata(),
        "provenance": release.provenance(),
    }


def top_fec_committee_insights(
    *,
    metric: TopMetric | str = "recurring_amount_share",
    cycle: int | None = None,
    committee_type: str | None = None,
    min_clean_amount_usd: float = 10000.0,
    limit: int = 25,
    pointer_url: str | None = None,
    cache_dir: Path | str | None = None,
) -> dict[str, Any]:
    """Rank committees by public recurring share, residential bundling clusters, clean USD, or commercial-HQ share."""
    if metric not in TOP_METRICS:
        raise ValueError(f"Unsupported metric {metric!r}; expected one of: {', '.join(TOP_METRICS)}.")
    if cycle is not None and (isinstance(cycle, bool) or not isinstance(cycle, int) or not (1976 <= cycle <= 2100)):
        raise ValueError(f"Invalid cycle {cycle!r}; expected an election cycle year between 1976 and 2100.")
    normalized_type = normalize_committee_type(committee_type) if committee_type is not None else None
    if (
        isinstance(min_clean_amount_usd, bool)
        or not isinstance(min_clean_amount_usd, (int, float))
        or not math.isfinite(min_clean_amount_usd)
        or min_clean_amount_usd < 0
    ):
        raise ValueError(f"Invalid min_clean_amount_usd {min_clean_amount_usd!r}; expected a finite number >= 0.")
    if isinstance(limit, bool) or not isinstance(limit, int) or not (1 <= limit <= 100):
        raise ValueError(f"Invalid limit {limit!r}; expected an integer between 1 and 100.")

    release = load_fec_insights_release(pointer_url=pointer_url)
    summary_paths = ensure_table_cached(release, "fec_committee_cycle_clean_summary", cache_dir=cache_dir)
    bundling_paths = ensure_table_cached(release, "fec_bundling_committee_summary", cache_dir=cache_dir)

    summary_scan = _sql_parquet_list(summary_paths)
    bundling_scan = _sql_parquet_list(bundling_paths)

    where_clauses = ["s.audience = 'public'", "s.clean_amount_usd >= ?"]
    params: list[Any] = [float(min_clean_amount_usd)]
    if cycle is not None:
        where_clauses.append("s.cycle = ?")
        params.append(cycle)
    if normalized_type is not None:
        where_clauses.append("UPPER(s.committee_type) = ?")
        params.append(normalized_type)

    if metric == "recurring_amount_share":
        where_clauses.append("s.recurring_amount_share IS NOT NULL")
        order_by = "s.recurring_amount_share DESC, s.clean_amount_usd DESC, s.reporting_committee_id ASC, s.cycle DESC"
    elif metric == "flagged_residential_cluster_count":
        where_clauses.append("COALESCE(b.flagged_residential_cluster_count, 0) > 0")
        order_by = (
            "b.flagged_residential_cluster_count DESC, "
            "b.flagged_bundled_amount_usd DESC NULLS LAST, "
            "s.clean_amount_usd DESC, s.reporting_committee_id ASC, s.cycle DESC"
        )
    elif metric == "clean_amount_usd":
        order_by = "s.clean_amount_usd DESC NULLS LAST, s.clean_transaction_count DESC, s.reporting_committee_id ASC, s.cycle DESC"
    else:  # commercial_hq_amount_share
        where_clauses.append("s.addr_commercial_hq_amount_share IS NOT NULL")
        order_by = "s.addr_commercial_hq_amount_share DESC, s.clean_amount_usd DESC, s.reporting_committee_id ASC, s.cycle DESC"

    params.append(limit)
    sql = (
        "SELECT "
        "  s.reporting_committee_id, "
        "  s.cycle, "
        "  s.organization_id, "
        "  s.committee_name, "
        "  s.committee_type, "
        "  s.committee_type_full, "
        "  s.party, "
        "  s.clean_amount_usd, "
        "  s.clean_transaction_count, "
        "  s.distinct_donors, "
        "  s.distinct_donors_band, "
        "  s.distinct_donors_suppressed, "
        "  s.conduit_passthrough_amount_usd_dropped, "
        "  s.superseded_filing_amount_usd_dropped, "
        "  s.conduit_earmark_amount_share, "
        "  s.recurring_amount_share, "
        "  s.recurring_transaction_share, "
        "  s.recurring_amount_usd, "
        "  s.recurring_series_count, "
        "  s.addr_commercial_hq_amount_share AS commercial_hq_amount_share, "
        "  s.addr_residential_amount_share AS residential_amount_share, "
        "  COALESCE(b.flagged_residential_cluster_count, 0) AS flagged_residential_cluster_count, "
        "  b.flagged_bundled_amount_usd, "
        "  b.flagged_amount_coarsened, "
        "  b.max_cluster_surname_count_capped, "
        "  s.as_of_date "
        f"FROM {summary_scan} s "
        f"LEFT JOIN {bundling_scan} b "
        "  ON b.reporting_committee_id = s.reporting_committee_id "
        " AND b.cycle = s.cycle "
        " AND b.audience = 'public' "
        f"WHERE {' AND '.join(where_clauses)} "
        f"ORDER BY {order_by} "
        "LIMIT ?"
    )

    with _open_hardened_duckdb((*summary_paths, *bundling_paths)) as con:
        cur = con.execute(sql, params)
        cols = [desc[0] for desc in cur.description or ()]
        committees = [_row_to_dict(cols, row) for row in cur.fetchall()]

    return {
        "status": "ok",
        "metric": metric,
        "filters": {
            "cycle": cycle,
            "committee_type": normalized_type,
            "min_clean_amount_usd": float(min_clean_amount_usd),
            "limit": limit,
        },
        "count": len(committees),
        "committees": committees,
        "privacy": release.privacy_metadata(),
        "provenance": release.provenance(
            ("fec_committee_cycle_clean_summary", "fec_bundling_committee_summary")
        ),
    }
