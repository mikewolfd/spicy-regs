"""Strictly read-only remote client for public SpicyEntities releases.

Consumes the published public HTTPS pointer
(``https://data.spicygov.ai/spicyentities/publication.v1.json`` by default,
optionally overridden via ``SPICYENTITIES_PUBLICATION_URL`` within the strict
HTTPS origin allowlist) through its cryptographic verification chain:

1. ``publication.v1.json`` (``spicyentities.publication.v1``) — verified against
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

from collections.abc import Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
import hashlib
import json
import logging
import os
from pathlib import Path
import re
import stat
import tempfile
import threading
from time import monotonic
from typing import Any, Literal, get_args
from urllib.parse import urljoin, urlsplit

import duckdb
import httpx

from spicy_regs.runtime_bounds import RequestBound, bounded_connection, checkpoint, remaining_timeout

logger = logging.getLogger(__name__)

DEFAULT_SPICYENTITIES_PUBLICATION_URL = "https://data.spicygov.ai/spicyentities/publication.v1.json"
ALLOWED_HTTPS_ORIGINS: frozenset[str] = frozenset({"https://data.spicygov.ai"})
EXPECTED_SCHEMA_VERSION = "spicyentities.publication.v1"
REQUIRED_AUDIENCE = "publishable"

REQUIRED_PUBLICATION_TABLES: tuple[str, ...] = (
    "projected_relationships",
    "people",
    "organizations",
    "entity_identifiers",
    "entity_resolution",
)

#: Tables whose Parquet files MUST carry a VARCHAR ``audience`` column with every row == 'publishable'.
AUDIENCE_COLUMN_TABLES: frozenset[str] = frozenset(
    {
        "projected_relationships",
        "people",
        "organizations",
        "entity_resolution",
        "witness_appearance_decisions",
    }
)

#: Public DuckDB SQL views exposed lazily from this verified publication.
SPICYENTITIES_PUBLIC_VIEWS: tuple[str, ...] = ("spicyentities_projected_relationships",)

RelationshipType = Literal[
    "testified_representing",
    "principal_campaign_committee",
    "former_official_of",
    "committee_member",
    "appointed_to",
    "judge_of",
    "appointed_by",
    "connected_organization",
    "ten_percent_owner_of",
    "authorized_committee",
    "ultimate_parent",
    "joint_fundraising_participant",
    "linked_candidate_committee",
    "director_of",
    "leadership_pac_sponsor",
    "officer_of",
]

STANDING_RELATIONSHIP_TYPES: tuple[RelationshipType, ...] = get_args(RelationshipType)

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
MAX_RESOLVER_BYTES = 384 * 1024 * 1024
DEFAULT_CONTROL_TIMEOUT_SECONDS = 10.0
DEFAULT_PARQUET_TIMEOUT_SECONDS = 45.0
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
_REMOTE_PATH_RE = re.compile(r"^[A-Za-z0-9._/-]+$")
_ENTITY_ID_RE = re.compile(r"^(?:person|org):[A-Za-z0-9._-]{1,64}$")
_PERSON_ID_RE = re.compile(r"^person:[A-Za-z0-9._-]{1,64}$")
_LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})


class SpicyEntitiesRemoteError(RuntimeError):
    """Base error for remote public SpicyEntities resolution, verification, or reads."""


class SpicyEntitiesAudienceError(SpicyEntitiesRemoteError):
    """Fail-closed refusal when a publication or Parquet is not strictly ``audience='publishable'``."""


class SpicyEntitiesIntegrityError(SpicyEntitiesRemoteError):
    """Fail-closed refusal on origin allowlist, pointer, hash, size, or schema mismatch."""


class SpicyEntitiesUnavailableError(SpicyEntitiesRemoteError):
    """Transient or upstream network/HTTP unavailability for the public publication."""


@dataclass(frozen=True)
class SpicyEntitiesTablePin:
    """One immutable Parquet table pinned in ``publication.v1.json``."""

    table_name: str
    path: str
    url: str
    sha256: str
    size: int
    rows: int
    audience: str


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
            table_pins[name] = {
                "rows": pin.rows,
                "sha256": pin.sha256,
                "size": pin.size,
                "path": pin.path,
                "audience": pin.audience,
            }
        return {
            "schema_version": EXPECTED_SCHEMA_VERSION,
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
        return {
            "status": "bound",
            "schema_version": EXPECTED_SCHEMA_VERSION,
            "release_id": self.release_id,
            "lock_sha256": self.lock_sha256,
            "published_at": self.published_at,
            "audience": REQUIRED_AUDIENCE,
            "pointer_url": self.pointer_url,
            "privacy": self.privacy_metadata(),
            "tables": {
                "spicyentities_projected_relationships": {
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
            },
        }


_cache_lock = threading.Lock()
_publication_cache: dict[str, SpicyEntitiesPublication] = {}
_verified_parquet_audience: set[tuple[str, str]] = set()


def clear_spicyentities_remote_cache() -> None:
    """Clear in-process publication pointer and verified-Parquet caches."""
    with _cache_lock:
        _publication_cache.clear()
        _verified_parquet_audience.clear()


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
    3. Default ``https://data.spicygov.ai/spicyentities/publication.v1.json``.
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


def normalize_entity_id(entity_id: str) -> str:
    """Validate a canonical SpicyEntities entity identifier (``person:...`` or ``org:...``)."""
    cleaned = entity_id.strip()
    if not _ENTITY_ID_RE.fullmatch(cleaned):
        raise ValueError(
            f"Invalid entity_id {entity_id!r}; expected 'person:<id>' or 'org:<id>' "
            "(e.g. 'person:0edded22acec60f3' or 'org:98a53980b128d093')."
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


def normalize_relationship_type(relationship_type: str) -> str:
    """Normalize and validate a standing relationship predicate."""
    cleaned = relationship_type.strip().lower()
    if cleaned not in STANDING_RELATIONSHIP_TYPES:
        allowed = ", ".join(STANDING_RELATIONSHIP_TYPES)
        raise ValueError(
            f"Unsupported relationship_type {relationship_type!r}; expected one of: {allowed}."
        )
    return cleaned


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


def _validate_table_path(value: Any, *, prefix: str, label: str) -> str:
    if not isinstance(value, str) or not value:
        raise SpicyEntitiesIntegrityError(f"Invalid {label}: expected non-empty relative path.")
    if value.startswith("/") or not _REMOTE_PATH_RE.fullmatch(value):
        raise SpicyEntitiesIntegrityError(
            f"Invalid {label}: path must match ^[A-Za-z0-9._/-]+$ without leading slash."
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


def _parse_and_verify_publication(pointer_url: str, *, expected_sha256: str | None = None) -> SpicyEntitiesPublication:
    pointer_base_url = pointer_url.rsplit("/", 1)[0]
    pointer_parsed = urlsplit(pointer_url)

    raw = _fetch_bytes(pointer_url, max_bytes=MAX_CONTROL_BYTES)
    if expected_sha256 is not None and hashlib.sha256(raw).hexdigest() != expected_sha256:
        raise SpicyEntitiesIntegrityError("Selected SpicyEntities publication differs from the approved snapshot")
    doc = _parse_json_bytes(raw, "publication.v1.json")

    if doc.get("schemaVersion") != EXPECTED_SCHEMA_VERSION:
        raise SpicyEntitiesIntegrityError(
            f"Unexpected SpicyEntities publication schemaVersion: {doc.get('schemaVersion')!r}"
        )

    release_id = doc.get("releaseId")
    if not isinstance(release_id, str) or not release_id.strip():
        raise SpicyEntitiesIntegrityError("publication.v1.json is missing releaseId.")
    lock_sha256 = _validate_hex64(doc.get("lockSha256"), "publication.lockSha256")
    prefix = _validate_prefix(doc.get("prefix"))

    privacy_audit = doc.get("privacyAudit")
    if not isinstance(privacy_audit, Mapping) or privacy_audit.get("passed") is not True:
        raise SpicyEntitiesAudienceError(
            "Refusing SpicyEntities publication: privacyAudit.passed is not true."
        )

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
        raise SpicyEntitiesIntegrityError("publication.v1.json is missing 'tables' object.")

    tables: dict[str, SpicyEntitiesTablePin] = {}
    for table_name in REQUIRED_PUBLICATION_TABLES:
        entry = raw_tables.get(table_name)
        if not isinstance(entry, Mapping):
            raise SpicyEntitiesIntegrityError(
                f"publication.v1.json is missing required table {table_name!r}."
            )
        table_audience = entry.get("audience")
        if table_audience != REQUIRED_AUDIENCE:
            raise SpicyEntitiesAudienceError(
                f"Refusing SpicyEntities table {table_name!r}: expected audience={REQUIRED_AUDIENCE!r}, "
                f"got {table_audience!r}."
            )
        rel_path = _validate_table_path(entry.get("path"), prefix=prefix, label=f"tables.{table_name}.path")
        derived_url = _join_same_origin(base_url, rel_path, label=f"tables.{table_name}")
        declared_url = entry.get("url")
        if declared_url is not None and declared_url != derived_url:
            raise SpicyEntitiesIntegrityError(
                f"Table {table_name!r} URL {declared_url!r} does not match verified same-origin URL {derived_url!r}."
            )
        sha = _validate_hex64(entry.get("sha256"), f"tables.{table_name}.sha256")
        size = _validate_non_negative_int(entry.get("bytes"), f"tables.{table_name}.bytes")
        if size > MAX_PARQUET_BYTES:
            raise SpicyEntitiesIntegrityError(
                f"Table {table_name!r} declared size {size} exceeds {MAX_PARQUET_BYTES}-byte limit."
            )
        rows = _validate_non_negative_int(entry.get("rows"), f"tables.{table_name}.rows")
        tables[table_name] = SpicyEntitiesTablePin(
            table_name=table_name,
            path=rel_path,
            url=derived_url,
            sha256=sha,
            size=size,
            rows=rows,
            audience=REQUIRED_AUDIENCE,
        )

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
    )


def _install_resolver(directory: Path, publication_sha256: str, seal_sha256: str):
    """Admit one approved pack in a new, process-private directory, outside the SQL cache."""
    # Supplied by the image or by the host when this optional feature is enabled.
    from spicyentities.resolver import DATABASE, FORMAT, RUNTIME, SEAL, Resolver  # ty: ignore[unresolved-import]

    pointer = resolve_spicyentities_publication_url(allow_loopback_http=False)
    pub = _parse_and_verify_publication(pointer, expected_sha256=publication_sha256)
    base = _join_same_origin(pub.base_url, f"{pub.prefix}/resolver/{seal_sha256}", label="resolver")
    raw = _fetch_bytes(f"{base}/{SEAL}", max_bytes=64 * 1024)
    if hashlib.sha256(raw).hexdigest() != seal_sha256:
        raise SpicyEntitiesIntegrityError("Unexpected resolver seal")
    seal = _parse_json_bytes(raw, SEAL)
    size = _validate_non_negative_int(seal.get("bytes"), "resolver.bytes")
    if not 0 < size <= MAX_RESOLVER_BYTES or (
        seal.get("format") != FORMAT or seal.get("runtime") != RUNTIME
        or seal.get("privacy") != REQUIRED_AUDIENCE or seal.get("releaseId") != pub.release_id
        or seal.get("publicationSha256") != publication_sha256
    ):
        raise SpicyEntitiesIntegrityError("Resolver seal does not match the approved public release or reader")

    with (directory / SEAL).open("xb") as file:
        file.write(raw)
        os.fchmod(file.fileno(), 0o400)
    with (directory / DATABASE).open("xb") as file:
        for chunk in _stream_bytes(f"{base}/{DATABASE}", max_bytes=size, timeout=15):
            file.write(chunk)
        os.fchmod(file.fileno(), 0o400)
    # The owner verifies the final file size, digest, SQLite snapshot and runtime. A
    # pointer change during download must not install the previous generation.
    _parse_and_verify_publication(pointer, expected_sha256=publication_sha256)
    return Resolver(directory, seal_sha256=seal_sha256)


class HostedResolver:
    """Prepare once off the request path. No tool invocation starts a download or waits for one."""

    def __init__(self, publication_sha256: str, seal_sha256: str):
        self.publication_sha256 = _validate_hex64(publication_sha256, "publication digest")
        self.seal_sha256 = _validate_hex64(seal_sha256, "resolver seal digest")
        self._storage: tempfile.TemporaryDirectory[str] | None = None
        self._state = (None, "Preparing the approved public resolver pack")
        self._worker = threading.Thread(target=self._prepare, name="spicyentities-resolver", daemon=True)
        self._worker.start()

    def _prepare(self):
        # This process also serves qualified FEC views. A failed pack must disable
        # candidate lookups without blocking port readiness or those unrelated tools.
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

    def resolve(self, **kwargs):
        reader, reason = self._state
        if reader is None:
            return {"status": "unavailable", "reason": reason}
        return {
            **reader.resolve(**kwargs),
            "publication_sha256": self.publication_sha256,
            "seal_sha256": self.seal_sha256,
        }


def load_spicyentities_publication(
    *,
    pointer_url: str | None = None,
    force_refresh: bool = False,
    allow_loopback_http: bool | None = None,
) -> SpicyEntitiesPublication:
    """Resolve and cryptographically verify the current public SpicyEntities publication."""
    resolved_url = resolve_spicyentities_publication_url(pointer_url, allow_loopback_http=allow_loopback_http)
    ttl = _pointer_ttl_seconds()
    now = monotonic()
    with _cache_lock:
        cached = _publication_cache.get(resolved_url)
        if cached is not None and not force_refresh and (ttl > 0 and (now - cached.fetched_at) < ttl):
            return cached

    try:
        fresh = _parse_and_verify_publication(resolved_url)
    except SpicyEntitiesUnavailableError:
        if cached is not None and not force_refresh:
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
                con.execute("SET allowed_paths=?", [[str(path) for path in allowed_paths]])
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


def _sql_parquet(path: Path) -> str:
    escaped = str(path).replace("'", "''")
    return f"read_parquet(['{escaped}'], hive_partitioning=false)"


def _verify_single_parquet_publishable_audience(path: Path, table_name: str) -> None:
    """Fail-closed check that ``path`` has valid schema and strictly ``audience='publishable'`` rows."""
    scan = _sql_parquet(path)
    with _open_hardened_duckdb((path,)) as con:
        described = con.execute(f"DESCRIBE SELECT * FROM {scan}").fetchall()
        column_types = {row[0]: str(row[1]).upper() for row in described}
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
            row = con.execute(
                f"SELECT COUNT(*) FROM {scan} WHERE audience IS DISTINCT FROM 'publishable'"
            ).fetchone()
            non_pub = int(row[0]) if row is not None else 0
            if non_pub > 0:
                raise SpicyEntitiesAudienceError(
                    f"Refusing SpicyEntities table {table_name!r}: found {non_pub} row(s) with audience != 'publishable'."
                )
        elif table_name == "entity_identifiers":
            required_cols = {"entity_kind", "source_system", "source_identifier", "person_id", "org_id"}
            missing = sorted(required_cols - set(column_types))
            if missing:
                raise SpicyEntitiesIntegrityError(
                    f"Refusing SpicyEntities table 'entity_identifiers': missing required column(s): {', '.join(missing)}."
                )
            if "audience" in column_types:
                if column_types["audience"] != "VARCHAR":
                    raise SpicyEntitiesAudienceError(
                        f"Refusing SpicyEntities table 'entity_identifiers': expected VARCHAR 'audience' column, "
                        f"got {column_types['audience']!r}."
                    )
                row = con.execute(
                    f"SELECT COUNT(*) FROM {scan} WHERE audience IS DISTINCT FROM 'publishable'"
                ).fetchone()
                non_pub = int(row[0]) if row is not None else 0
                if non_pub > 0:
                    raise SpicyEntitiesAudienceError(
                        f"Refusing SpicyEntities table 'entity_identifiers': found {non_pub} row(s) with audience != 'publishable'."
                    )


def _download_verified_parquet(
    pin: SpicyEntitiesTablePin,
    dest: Path,
    *,
    timeout: float = DEFAULT_PARQUET_TIMEOUT_SECONDS,
) -> Path:
    _ensure_private_dir(dest.parent)
    cache_key = (str(dest), pin.sha256)
    if _verify_cached_file(dest, expected_sha256=pin.sha256, expected_size=pin.size):
        with _cache_lock:
            already_verified = cache_key in _verified_parquet_audience
        if not already_verified:
            try:
                _verify_single_parquet_publishable_audience(dest, pin.table_name)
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
        _verify_single_parquet_publishable_audience(tmp_path, pin.table_name)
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


def ensure_spicyentities_table_cached(
    publication: SpicyEntitiesPublication,
    table_name: str,
    *,
    cache_dir: Path | str | None = None,
) -> Path:
    """Download (if needed), SHA-256-verify, and pre-commit audience-verify a public SpicyEntities table."""
    if publication.privacy_audit.get("passed") is not True:
        raise SpicyEntitiesAudienceError("Refusing SpicyEntities publication whose privacyAudit did not pass.")
    pin = publication.tables.get(table_name)
    if pin is None:
        raise SpicyEntitiesIntegrityError(f"Unknown SpicyEntities table: {table_name!r}")
    if pin.audience != REQUIRED_AUDIENCE:
        raise SpicyEntitiesAudienceError(
            f"Refusing non-publishable SpicyEntities table {table_name!r} (audience={pin.audience!r})."
        )

    root = resolve_cache_dir(cache_dir)
    _ensure_private_dir(root)
    lock_dir = root / publication.lock_sha256
    _ensure_private_dir(lock_dir)
    dest = lock_dir / f"{table_name}-{pin.sha256[:16]}.parquet"
    return _download_verified_parquet(pin, dest)


def _relationship_scan(path: Path) -> str:
    # Pre-v54 publications lack both columns. Add only their types, never a synthetic row.
    return (
        f"(SELECT * FROM {_sql_parquet(path)} UNION ALL BY NAME "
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
    evidence: str | None, count: int, *, hearing: bool = False,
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
        episodes.append({
            "valid_from": _relationship_date(start, precision),
            "valid_through": _relationship_date(end, precision),
            "date_precision": precision,
            "validity_basis": basis,
            "asserted_by": source,
            "evidence_locator": locator,
        })
    if len(episodes) != count:
        raise SpicyEntitiesIntegrityError("Public relationship episode count mismatch.")
    return episodes


def view_sql_for_projected_relationships(path: Path) -> str:
    """Build a read-only DuckDB SELECT body projecting declared columns with ``audience = 'publishable'``."""
    scan = _relationship_scan(path)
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
    normalized_rel_type = normalize_relationship_type(relationship_type) if relationship_type is not None else None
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
    if normalized_entity is None and normalized_rel_type is None and cleaned_counterparty is None:
        raise ValueError(
            "Provide at least one filter: entity_id (person:... or org:...), relationship_type, or counterparty_name."
        )

    pub = load_spicyentities_publication(pointer_url=pointer_url, allow_loopback_http=allow_loopback_http)
    rel_path = ensure_spicyentities_table_cached(pub, "projected_relationships", cache_dir=cache_dir)
    people_path = ensure_spicyentities_table_cached(pub, "people", cache_dir=cache_dir)
    orgs_path = ensure_spicyentities_table_cached(pub, "organizations", cache_dir=cache_dir)
    allowed_paths: list[Path] = [rel_path, people_path, orgs_path]
    res_path: Path | None = None
    if normalized_entity is not None:
        res_path = ensure_spicyentities_table_cached(pub, "entity_resolution", cache_dir=cache_dir)
        allowed_paths.append(res_path)

    rel_scan = _qualified_relationships(_relationship_scan(rel_path))
    people_scan = _sql_parquet(people_path)
    orgs_scan = _sql_parquet(orgs_path)

    with _open_hardened_duckdb(allowed_paths) as con:
        focus_entity: dict[str, Any] | None = None
        match_entity_ids: list[str] = []

        if normalized_entity is not None:
            assert res_path is not None
            res_scan = _sql_parquet(res_path)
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
                if ekind == "person" or resolved_id.startswith("person:"):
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

        joins_sql = (
            f"FROM {rel_scan} r "
            f"LEFT JOIN {people_scan} sp ON sp.person_id = r.subject_entity_id AND sp.audience = 'publishable' "
            f"LEFT JOIN {orgs_scan} so ON so.org_id = r.subject_entity_id AND so.audience = 'publishable' "
            f"LEFT JOIN {people_scan} op ON op.person_id = r.object_entity_id AND op.audience = 'publishable' "
            f"LEFT JOIN {orgs_scan} oo ON oo.org_id = r.object_entity_id AND oo.audience = 'publishable' "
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
            "  COALESCE(sp.canonical_name, so.canonical_name) AS subject_name, "
            "  COALESCE(sp.primary_role, so.org_kind) AS subject_role_or_kind, "
            "  so.state AS subject_state, "
            "  so.country AS subject_country, "
            "  r.object_kind, "
            "  r.object_system, "
            "  r.object_identifier, "
            "  r.object_entity_id, "
            "  COALESCE(op.canonical_name, oo.canonical_name) AS object_name, "
            "  COALESCE(op.primary_role, oo.org_kind) AS object_role_or_kind, "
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

    used_tables = ("projected_relationships", "people", "organizations") + (
        ("entity_resolution",) if normalized_entity is not None else ()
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
    res_path = ensure_spicyentities_table_cached(pub, "entity_resolution", cache_dir=cache_dir)
    people_path = ensure_spicyentities_table_cached(pub, "people", cache_dir=cache_dir)
    ids_path = ensure_spicyentities_table_cached(pub, "entity_identifiers", cache_dir=cache_dir)

    res_scan = _sql_parquet(res_path)
    people_scan = _sql_parquet(people_path)
    ids_scan = _sql_parquet(ids_path)

    with _open_hardened_duckdb((res_path, people_path, ids_path)) as con:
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
    ids_path = ensure_spicyentities_table_cached(pub, "entity_identifiers", cache_dir=cache_dir)
    res_path = ensure_spicyentities_table_cached(pub, "entity_resolution", cache_dir=cache_dir)
    people_path = ensure_spicyentities_table_cached(pub, "people", cache_dir=cache_dir)

    ids_scan = _sql_parquet(ids_path)
    res_scan = _sql_parquet(res_path)
    people_scan = _sql_parquet(people_path)

    ph = ", ".join("?" for _ in cleaned_keys)
    with _open_hardened_duckdb((ids_path, res_path, people_path)) as con:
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
