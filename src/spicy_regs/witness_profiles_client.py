"""Strictly read-only remote client for public House Rule XI witness profiles.

Consumes the published public HTTPS release pointer
(``https://data.spicygov.ai/congressional-tech/witness-profiles/current.json``
by default, optionally overridden via ``SPICYGOV_WITNESS_PROFILES_URL`` within
the strict HTTPS origin allowlist) through its cryptographic verification chain:

1. ``current.json`` (``witness-profiles-release@1``) — verified against the
   HTTPS origin allowlist (``https://data.spicygov.ai``), with
   ``audience == "public"``, ``pii_audit.passed == true``,
   ``pii_audit.pii_leaks_total == 0``, and same-origin immutable
   ``releases/<release_id>/`` ``base_url``.
2. ``export_receipt.json`` (when listed in ``files``) — exact byte size and
   SHA-256 verified against ``current.json``, confirming ``pii_audit.passed``.
3. Immutable public Parquet tables (``witness_career_claims.parquet`` and
   ``witness_grant_disclosures.parquet``) — downloaded with explicit
   ``User-Agent`` and ``follow_redirects=False``, exact byte size and SHA-256
   verified, and pre-commit verified inside a locked-down DuckDB sandbox
   (``enable_external_access=false``, ``lock_configuration=true``) to confirm
   every row declares ``audience == "public"`` before atomic ``os.replace``.

Cross-system identity bridge:
- Keyed strictly on 16-hex ``witness_key`` (``ct_witness_appearance``, REF-085).
- Supports querying directly by canonical SpicyEntities ``person_id`` via
  ``spicy_regs.spicyentities_remote_client.resolve_person_witness_keys`` and
  best-effort enrichment of returned ``witness_key`` rows with publishable
  SpicyEntities person identities.

Privacy & runtime boundary:
- Strictly ``audience="public"`` PII-scrubbed House Rule XI Truth-in-Testimony
  career claims and federal grant / foreign-government payment disclosures.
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

from spicy_regs.runtime_bounds import bounded_connection, checkpoint, remaining_timeout
from spicy_regs.spicyentities_remote_client import (
    SpicyEntitiesRemoteError,
    normalize_person_id,
    resolve_person_witness_keys,
    resolve_witness_key_identities,
)

logger = logging.getLogger(__name__)

DEFAULT_WITNESS_PROFILES_URL = "https://data.spicygov.ai/congressional-tech/witness-profiles/current.json"
ALLOWED_HTTPS_ORIGINS: frozenset[str] = frozenset({"https://data.spicygov.ai"})
EXPECTED_SCHEMA_VERSION = "witness-profiles-release@1"
EXPECTED_DATASET = "congressional-tech-witness-profiles"
REQUIRED_AUDIENCE = "public"

WITNESS_PROFILES_TABLES: tuple[str, ...] = (
    "witness_career_claims",
    "witness_grant_disclosures",
)

TABLE_TO_FILENAME: Mapping[str, str] = {
    "witness_career_claims": "witness_career_claims.parquet",
    "witness_grant_disclosures": "witness_grant_disclosures.parquet",
}

ClaimType = Literal[
    "employment",
    "represented_entity",
    "fiduciary",
    "education",
    "military_rank",
    "bar_admission",
]

CAREER_CLAIM_TYPES: tuple[ClaimType, ...] = (
    "employment",
    "represented_entity",
    "fiduciary",
    "education",
    "military_rank",
    "bar_admission",
)

DisclosureType = Literal[
    "federal_grant_contract",
    "foreign_gov_payment",
]

GRANT_DISCLOSURE_TYPES: tuple[DisclosureType, ...] = (
    "federal_grant_contract",
    "foreign_gov_payment",
)

WITNESS_CAREER_CLAIMS_COLUMNS: tuple[dict[str, Any], ...] = (
    {"column_name": "claim_id", "column_type": "VARCHAR", "description": "Stable unique career claim identifier."},
    {"column_name": "witness_key", "column_type": "VARCHAR", "description": "16-hex witness appearance key (SpicyEntities ct_witness_appearance, REF-085)."},
    {"column_name": "body_sha", "column_type": "VARCHAR", "description": "SHA-256 of the archived Truth-in-Testimony or biography document body."},
    {"column_name": "claim_type", "column_type": "VARCHAR", "description": "Claim category: employment, represented_entity, fiduciary, education, military_rank, or bar_admission."},
    {"column_name": "organization", "column_type": "VARCHAR", "description": "As-stated organization or institution name."},
    {"column_name": "normalized_organization", "column_type": "VARCHAR", "description": "Normalized organization or institution name."},
    {"column_name": "parent_body", "column_type": "VARCHAR", "description": "As-stated parent organization or government body."},
    {"column_name": "normalized_parent_body", "column_type": "VARCHAR", "description": "Normalized parent body name."},
    {"column_name": "role", "column_type": "VARCHAR", "description": "Position, title, or fiduciary role."},
    {"column_name": "degree_level", "column_type": "VARCHAR", "description": "Academic degree level for education claims."},
    {"column_name": "field_of_study", "column_type": "VARCHAR", "description": "Academic field of study for education claims."},
    {"column_name": "start_year", "column_type": "INTEGER", "description": "Observed start year of the role or credential."},
    {"column_name": "end_year", "column_type": "INTEGER", "description": "Observed end year of the role or credential."},
    {"column_name": "date_scope", "column_type": "VARCHAR", "description": "Temporal qualifier stated in the source document."},
    {"column_name": "as_of_date", "column_type": "VARCHAR", "description": "Appearance or document effective date (ISO-8601)."},
    {"column_name": "evidence_quote", "column_type": "VARCHAR", "description": "Verbatim grounded excerpt from the archived source document."},
    {"column_name": "byte_start", "column_type": "BIGINT", "description": "UTF-8 byte start offset of evidence_quote in document body."},
    {"column_name": "byte_end", "column_type": "BIGINT", "description": "UTF-8 byte end offset of evidence_quote in document body."},
    {"column_name": "on_ocr_page", "column_type": "BOOLEAN", "description": "Whether the evidence excerpt came from an OCR-processed page."},
    {"column_name": "ocr_repaired", "column_type": "BOOLEAN", "description": "Whether OCR repair was applied to the source page."},
    {"column_name": "attachment_status", "column_type": "VARCHAR", "description": "Witness identity attachment status (e.g. accepted_at_appearance)."},
    {"column_name": "schema_version", "column_type": "VARCHAR", "description": "ODCS schema version identifier."},
    {"column_name": "audience", "column_type": "VARCHAR", "description": "Visibility audience (strictly 'public')."},
)

WITNESS_GRANT_DISCLOSURES_COLUMNS: tuple[dict[str, Any], ...] = (
    {"column_name": "claim_id", "column_type": "VARCHAR", "description": "Stable unique disclosure claim identifier."},
    {"column_name": "witness_key", "column_type": "VARCHAR", "description": "16-hex witness appearance key (SpicyEntities ct_witness_appearance, REF-085)."},
    {"column_name": "body_sha", "column_type": "VARCHAR", "description": "SHA-256 of the archived House Rule XI Truth-in-Testimony document body."},
    {"column_name": "disclosure_type", "column_type": "VARCHAR", "description": "Disclosure category: federal_grant_contract or foreign_gov_payment."},
    {"column_name": "funding_source", "column_type": "VARCHAR", "description": "As-stated federal agency, program, or foreign government funder."},
    {"column_name": "normalized_funding_source", "column_type": "VARCHAR", "description": "Normalized funding source label."},
    {"column_name": "recipient_entity", "column_type": "VARCHAR", "description": "Entity disclosed as recipient of the grant, contract, or payment."},
    {"column_name": "foreign_entity", "column_type": "VARCHAR", "description": "Disclosed foreign government or foreign-controlled entity (for foreign_gov_payment)."},
    {"column_name": "grant_or_contract_type", "column_type": "VARCHAR", "description": "Instrument kind (grant, contract, subgrant, subcontract, cooperative_agreement, payment, other)."},
    {"column_name": "amount_raw", "column_type": "VARCHAR", "description": "Verbatim disclosed dollar string from the Truth-in-Testimony form."},
    {"column_name": "amount_usd", "column_type": "DOUBLE", "description": "Parsed USD amount (NULL when unparseable or unstated; NULL is not zero)."},
    {"column_name": "fiscal_years", "column_type": "VARCHAR", "description": "Fiscal year(s) covered by the disclosed award or payment."},
    {"column_name": "signature_date_iso", "column_type": "VARCHAR", "description": "Signature date on the Truth-in-Testimony disclosure form (ISO-8601)."},
    {"column_name": "evidence_quote", "column_type": "VARCHAR", "description": "Verbatim grounded excerpt from the archived disclosure form."},
    {"column_name": "byte_start", "column_type": "BIGINT", "description": "UTF-8 byte start offset of evidence_quote in document body."},
    {"column_name": "byte_end", "column_type": "BIGINT", "description": "UTF-8 byte end offset of evidence_quote in document body."},
    {"column_name": "on_ocr_page", "column_type": "BOOLEAN", "description": "Whether the evidence excerpt came from an OCR-processed page."},
    {"column_name": "ocr_repaired", "column_type": "BOOLEAN", "description": "Whether OCR repair was applied to the source page."},
    {"column_name": "attachment_status", "column_type": "VARCHAR", "description": "Witness identity attachment status (e.g. accepted_at_appearance)."},
    {"column_name": "schema_version", "column_type": "VARCHAR", "description": "ODCS schema version identifier."},
    {"column_name": "audience", "column_type": "VARCHAR", "description": "Visibility audience (strictly 'public')."},
)

TABLE_COLUMNS: Mapping[str, tuple[dict[str, Any], ...]] = {
    "witness_career_claims": WITNESS_CAREER_CLAIMS_COLUMNS,
    "witness_grant_disclosures": WITNESS_GRANT_DISCLOSURES_COLUMNS,
}

TABLE_DESCRIPTIONS: Mapping[str, tuple[str, str]] = {
    "witness_career_claims": (
        "Public House Rule XI witness career, employment, represented-entity, fiduciary, and education claims.",
        "One PII-scrubbed, document-grounded career claim keyed on claim_id and joined via 16-hex witness_key.",
    ),
    "witness_grant_disclosures": (
        "Public House Rule XI clause 2(g)(5) witness federal grant/contract and foreign-government payment disclosures.",
        "One PII-scrubbed, document-grounded Truth-in-Testimony financial disclosure keyed on claim_id and joined via witness_key.",
    ),
}

USER_AGENT = "spicy-regs-witness-profiles/1.0 (+https://spicygov.ai)"
MAX_CONTROL_BYTES = 16 * 1024 * 1024
MAX_PARQUET_BYTES = 128 * 1024 * 1024
DEFAULT_CONTROL_TIMEOUT_SECONDS = 10.0
DEFAULT_PARQUET_TIMEOUT_SECONDS = 30.0
DEFAULT_POINTER_TTL_SECONDS = 300.0
DEFAULT_DUCKDB_MEMORY_LIMIT = "512MB"
_READ_CHUNK_BYTES = 64 * 1024

PRIVACY_NOTICE = (
    "Strictly public, PII-scrubbed House Rule XI Truth-in-Testimony witness career claims and "
    "federal grant / foreign-government payment disclosures (audience='public', pii_leaks_total=0). "
    "Joined cross-system exclusively via 16-hex witness_key (ct_witness_appearance, REF-085)."
)

_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
_WITNESS_KEY_RE = re.compile(r"^[0-9a-f]{16}$")
_RELEASE_ID_RE = re.compile(r"^[A-Za-z0-9._-]+$")
_LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})


class WitnessProfilesError(RuntimeError):
    """Base error for public witness-profiles release resolution, verification, or reads."""


class WitnessProfilesAudienceError(WitnessProfilesError):
    """Fail-closed refusal when a release or Parquet is not strictly ``audience='public'`` or fails PII audit."""


class WitnessProfilesIntegrityError(WitnessProfilesError):
    """Fail-closed refusal on origin allowlist, pointer, receipt, hash, size, or schema mismatch."""


class WitnessProfilesUnavailableError(WitnessProfilesError):
    """Transient or upstream network/HTTP unavailability for the public release."""


@dataclass(frozen=True)
class WitnessProfilesFilePin:
    """One immutable Parquet table pinned in ``current.json``."""

    table_name: str
    filename: str
    url: str
    sha256: str
    size: int
    rows: int


@dataclass(frozen=True)
class WitnessProfilesRelease:
    """Verified, immutable ``audience='public'`` witness-profiles release."""

    pointer_url: str
    base_url: str
    dataset: str
    release_id: str
    cohort: str | None
    audience: str
    published_at_utc: str | None
    join_key: dict[str, Any]
    pii_audit: dict[str, Any]
    export_receipt_sha256: str | None
    tables: dict[str, WitnessProfilesFilePin]
    fetched_at: float

    def privacy_metadata(self) -> dict[str, Any]:
        return {
            "audience": self.audience,
            "pii_audit_passed": bool(self.pii_audit.get("passed", False)),
            "pii_leaks_total": int(self.pii_audit.get("pii_leaks_total", 0)),
            "contains_private_pii": False,
            "join_key": self.join_key.get("spicyentities_scheme", "ct_witness_appearance"),
            "notice": PRIVACY_NOTICE,
        }

    def provenance(self, table_names: Iterable[str] | None = None) -> dict[str, Any]:
        selected = tuple(table_names) if table_names is not None else tuple(self.tables)
        files_meta: dict[str, Any] = {}
        for name in selected:
            pin = self.tables.get(name)
            if pin is None:
                continue
            files_meta[pin.filename] = {
                "table_name": pin.table_name,
                "rows": pin.rows,
                "sha256": pin.sha256,
                "size": pin.size,
            }
        return {
            "schema_version": EXPECTED_SCHEMA_VERSION,
            "dataset": self.dataset,
            "release_id": self.release_id,
            "cohort": self.cohort,
            "audience": self.audience,
            "published_at_utc": self.published_at_utc,
            "pointer_url": self.pointer_url,
            "base_url": self.base_url,
            "export_receipt_sha256": self.export_receipt_sha256,
            "join_key": dict(self.join_key),
            "files": files_meta,
        }

    def mcp_description(self) -> dict[str, Any]:
        """JSON-serializable release snapshot pinned inside MCP DuckDB connections."""
        return {
            "status": "bound",
            "schema_version": EXPECTED_SCHEMA_VERSION,
            "dataset": self.dataset,
            "release_id": self.release_id,
            "cohort": self.cohort,
            "audience": self.audience,
            "published_at_utc": self.published_at_utc,
            "pointer_url": self.pointer_url,
            "base_url": self.base_url,
            "export_receipt_sha256": self.export_receipt_sha256,
            "privacy": self.privacy_metadata(),
            "tables": {
                name: {
                    "table_name": name,
                    "filename": pin.filename,
                    "description": TABLE_DESCRIPTIONS[name][0],
                    "row_meaning": TABLE_DESCRIPTIONS[name][1],
                    "purpose": PRIVACY_NOTICE,
                    "rows": pin.rows,
                    "sha256": pin.sha256,
                    "size": pin.size,
                    "columns": [dict(c) for c in TABLE_COLUMNS[name]],
                }
                for name, pin in self.tables.items()
            },
        }


_cache_lock = threading.Lock()
_release_cache: dict[str, WitnessProfilesRelease] = {}
_verified_parquet_audience: set[tuple[str, str]] = set()


def clear_witness_profiles_cache() -> None:
    """Clear in-process release pointer and verified-Parquet caches."""
    with _cache_lock:
        _release_cache.clear()
        _verified_parquet_audience.clear()


def _pointer_ttl_seconds() -> float:
    raw = os.environ.get("SPICYGOV_WITNESS_PROFILES_TTL", "").strip()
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
    return os.environ.get("SPICYGOV_WITNESS_PROFILES_ALLOW_LOOPBACK_HTTP", "").strip() == "1"


def _origin_of(parsed_url: Any) -> str:
    return f"{parsed_url.scheme.lower()}://{parsed_url.netloc.lower()}"


def _validate_pointer_url(url: str, *, allow_loopback_http: bool | None = None) -> str:
    cleaned = url.strip()
    if not cleaned:
        raise WitnessProfilesIntegrityError("Witness profiles pointer URL must not be empty.")
    if any(ch in cleaned for ch in ("'", "\\", "\x00", "\n", "\r", " ", "\t")):
        raise WitnessProfilesIntegrityError("Witness profiles pointer URL contains illegal characters.")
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
        raise WitnessProfilesIntegrityError(
            "Witness profiles pointer URL must be a clean URL without credentials, query string, or fragment."
        )
    if parsed.scheme == "https":
        origin = _origin_of(parsed)
        if origin not in ALLOWED_HTTPS_ORIGINS:
            allowed = ", ".join(sorted(ALLOWED_HTTPS_ORIGINS))
            raise WitnessProfilesIntegrityError(
                f"Witness profiles pointer URL origin {origin!r} is not in the HTTPS allowlist ({allowed})."
            )
    elif parsed.scheme == "http" and host in _LOOPBACK_HOSTS and _loopback_http_allowed(allow_loopback_http):
        pass
    else:
        raise WitnessProfilesIntegrityError(
            "Witness profiles pointer URL must use an allowlisted https:// origin "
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
        raise WitnessProfilesIntegrityError(
            "Witness profiles pointer URL must point to a clean JSON pointer path without traversal segments."
        )
    return cleaned


def resolve_witness_profiles_url(
    pointer_url: str | None = None,
    *,
    allow_loopback_http: bool | None = None,
) -> str:
    """Resolve and allowlist-validate the public witness-profiles pointer URL.

    Precedence:
    1. Explicit ``pointer_url`` argument.
    2. ``SPICYGOV_WITNESS_PROFILES_URL`` environment variable.
    3. Default ``https://data.spicygov.ai/congressional-tech/witness-profiles/current.json``.
    """
    if pointer_url is not None and pointer_url.strip():
        return _validate_pointer_url(pointer_url, allow_loopback_http=allow_loopback_http)
    env_url = os.environ.get("SPICYGOV_WITNESS_PROFILES_URL", "").strip()
    if env_url:
        return _validate_pointer_url(env_url, allow_loopback_http=allow_loopback_http)
    return DEFAULT_WITNESS_PROFILES_URL


def resolve_cache_dir(cache_dir: Path | str | None = None) -> Path:
    """Resolve the local cache directory without hardcoded user paths."""
    if cache_dir is not None:
        return Path(cache_dir)
    env_dir = os.environ.get("SPICYGOV_WITNESS_PROFILES_CACHE_DIR", "").strip()
    if env_dir:
        return Path(env_dir)
    return Path(tempfile.gettempdir()) / "spicy-regs-witness-profiles"


def normalize_witness_key(witness_key: str) -> str:
    """Normalize and validate a 16-hex ``ct_witness_appearance`` witness key."""
    cleaned = witness_key.strip().lower()
    if not _WITNESS_KEY_RE.fullmatch(cleaned):
        raise ValueError(
            f"Invalid witness_key {witness_key!r}; expected a 16-character lowercase hex key "
            "(e.g. '001b9b673929e6a8')."
        )
    return cleaned


def normalize_claim_type(claim_type: str) -> str:
    cleaned = claim_type.strip().lower()
    if cleaned not in CAREER_CLAIM_TYPES:
        allowed = ", ".join(CAREER_CLAIM_TYPES)
        raise ValueError(f"Unsupported claim_type {claim_type!r}; expected one of: {allowed}.")
    return cleaned


def normalize_disclosure_type(disclosure_type: str) -> str:
    cleaned = disclosure_type.strip().lower()
    if cleaned not in GRANT_DISCLOSURE_TYPES:
        allowed = ", ".join(GRANT_DISCLOSURE_TYPES)
        raise ValueError(f"Unsupported disclosure_type {disclosure_type!r}; expected one of: {allowed}.")
    return cleaned


def _escape_like(value: str) -> str:
    return value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def _validate_hex64(value: Any, label: str) -> str:
    if not isinstance(value, str) or not _HEX64_RE.fullmatch(value):
        raise WitnessProfilesIntegrityError(f"Invalid {label}: expected 64-character lowercase hex digest.")
    return value


def _validate_non_negative_int(value: Any, label: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise WitnessProfilesIntegrityError(f"Invalid {label}: expected non-negative integer.")
    return value


def _validate_release_id(value: Any) -> str:
    if not isinstance(value, str) or not _RELEASE_ID_RE.fullmatch(value) or value in (".", ".."):
        raise WitnessProfilesIntegrityError(f"Invalid witness-profiles release_id: {value!r}.")
    return value


def _join_same_origin(base_url: str, filename: str, *, label: str) -> str:
    if "/" in filename or "\\" in filename or filename in ("", ".", "..") or "%" in filename:
        raise WitnessProfilesIntegrityError(f"Invalid filename {filename!r} for {label}.")
    normalized_base = base_url.rstrip("/")
    candidate = urljoin(f"{normalized_base}/", filename)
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
        raise WitnessProfilesIntegrityError(f"Derived URL for {label} violated same-origin invariants.")
    return candidate


def _ensure_private_dir(path: Path) -> None:
    try:
        path.mkdir(parents=True, mode=0o700, exist_ok=True)
        fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    except OSError as exc:
        raise WitnessProfilesIntegrityError(f"Cache directory {path} is not a safe private directory: {exc}") from exc
    try:
        info = os.fstat(fd)
        if info.st_uid != os.geteuid():
            raise WitnessProfilesIntegrityError(f"Cache directory {path} is not owned by the current user.")
        if stat.S_IMODE(info.st_mode) & 0o077:
            os.fchmod(fd, 0o700)
    except OSError as exc:
        raise WitnessProfilesIntegrityError(f"Cannot verify permissions on cache directory {path}: {exc}") from exc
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
                raise WitnessProfilesUnavailableError(
                    f"HTTP {response.status_code} fetching public witness-profiles resource: {url}"
                )
            for chunk in response.iter_raw():
                checkpoint()
                if not chunk:
                    continue
                if len(buf) + len(chunk) > max_bytes:
                    raise WitnessProfilesIntegrityError(f"Resource exceeds {max_bytes}-byte safety cap: {url}")
                buf.extend(chunk)
    except (WitnessProfilesError, TimeoutError):
        raise
    except (httpx.HTTPError, httpx.InvalidURL, OSError) as exc:
        raise WitnessProfilesUnavailableError(
            f"Could not fetch public witness-profiles resource {url}: {exc}"
        ) from exc
    return bytes(buf)


def _parse_json_bytes(raw: bytes, label: str) -> dict[str, Any]:
    try:
        parsed = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise WitnessProfilesIntegrityError(f"Malformed JSON in {label}: {exc}") from exc
    if not isinstance(parsed, dict):
        raise WitnessProfilesIntegrityError(f"Expected JSON object in {label}.")
    return parsed


def _verify_bytes_digest(raw: bytes, *, expected_sha256: str, expected_size: int | None, label: str) -> None:
    if expected_size is not None and len(raw) != expected_size:
        raise WitnessProfilesIntegrityError(
            f"{label} size mismatch: expected {expected_size} bytes, got {len(raw)}."
        )
    actual_sha256 = hashlib.sha256(raw).hexdigest()
    if actual_sha256 != expected_sha256:
        raise WitnessProfilesIntegrityError(
            f"{label} SHA-256 mismatch: expected {expected_sha256}, got {actual_sha256}."
        )


def _parse_and_verify_release(pointer_url: str) -> WitnessProfilesRelease:
    pointer_dir_url = pointer_url.rsplit("/", 1)[0]
    pointer_parsed = urlsplit(pointer_url)

    pointer_raw = _fetch_bytes(pointer_url, max_bytes=MAX_CONTROL_BYTES)
    pointer = _parse_json_bytes(pointer_raw, "current.json")

    if pointer.get("schema_version") != EXPECTED_SCHEMA_VERSION:
        raise WitnessProfilesIntegrityError(
            f"Unexpected witness-profiles schema_version: {pointer.get('schema_version')!r}"
        )
    if pointer.get("dataset") != EXPECTED_DATASET:
        raise WitnessProfilesIntegrityError(
            f"Unexpected witness-profiles dataset: {pointer.get('dataset')!r}"
        )

    audience = pointer.get("audience")
    if audience != REQUIRED_AUDIENCE:
        raise WitnessProfilesAudienceError(
            f"Refusing non-public witness-profiles release: expected audience={REQUIRED_AUDIENCE!r}, got {audience!r}."
        )

    pii_audit = pointer.get("pii_audit")
    if (
        not isinstance(pii_audit, Mapping)
        or pii_audit.get("passed") is not True
        or pii_audit.get("pii_leaks_total") != 0
        or isinstance(pii_audit.get("pii_leaks_total"), bool)
    ):
        raise WitnessProfilesAudienceError(
            "Refusing witness-profiles release: pii_audit.passed must be true with pii_leaks_total == 0."
        )

    release_id = _validate_release_id(pointer.get("release_id"))
    expected_base = f"{pointer_dir_url}/releases/{release_id}"

    raw_base_url = pointer.get("base_url")
    if not isinstance(raw_base_url, str) or not raw_base_url.strip():
        raise WitnessProfilesIntegrityError("current.json is missing base_url.")
    cleaned_base = raw_base_url.strip().rstrip("/")
    if any(ch in cleaned_base for ch in ("'", "\\", "\x00", "\n", "\r", " ", "\t")):
        raise WitnessProfilesIntegrityError("current.json base_url contains illegal characters.")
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
        or cleaned_base != expected_base
    ):
        raise WitnessProfilesIntegrityError(
            f"current.json base_url {cleaned_base!r} does not match expected immutable same-origin prefix {expected_base!r}."
        )

    raw_files = pointer.get("files")
    if not isinstance(raw_files, Mapping):
        raise WitnessProfilesIntegrityError("current.json is missing 'files' object.")

    export_receipt_sha256: str | None = None
    receipt_entry = raw_files.get("export_receipt.json")
    if receipt_entry is not None:
        if not isinstance(receipt_entry, Mapping):
            raise WitnessProfilesIntegrityError("files['export_receipt.json'] must be an object.")
        receipt_sha = _validate_hex64(receipt_entry.get("sha256"), "files.export_receipt.json.sha256")
        receipt_size = _validate_non_negative_int(receipt_entry.get("bytes"), "files.export_receipt.json.bytes")
        if receipt_size > MAX_CONTROL_BYTES:
            raise WitnessProfilesIntegrityError(
                f"export_receipt.json size {receipt_size} exceeds {MAX_CONTROL_BYTES}-byte limit."
            )
        receipt_url = _join_same_origin(cleaned_base, "export_receipt.json", label="export_receipt.json")
        receipt_raw = _fetch_bytes(receipt_url, max_bytes=MAX_CONTROL_BYTES)
        _verify_bytes_digest(
            receipt_raw,
            expected_sha256=receipt_sha,
            expected_size=receipt_size,
            label="export_receipt.json",
        )
        receipt_doc = _parse_json_bytes(receipt_raw, "export_receipt.json")
        receipt_pii = receipt_doc.get("pii_audit")
        if not isinstance(receipt_pii, Mapping) or receipt_pii.get("passed") is not True:
            raise WitnessProfilesAudienceError(
                "Refusing witness-profiles release: export_receipt.json pii_audit.passed is not true."
            )
        export_receipt_sha256 = receipt_sha

    tables: dict[str, WitnessProfilesFilePin] = {}
    for table_name in WITNESS_PROFILES_TABLES:
        filename = TABLE_TO_FILENAME[table_name]
        entry = raw_files.get(filename)
        if not isinstance(entry, Mapping):
            raise WitnessProfilesIntegrityError(f"current.json is missing required file {filename!r}.")
        sha = _validate_hex64(entry.get("sha256"), f"files.{filename}.sha256")
        size = _validate_non_negative_int(entry.get("bytes"), f"files.{filename}.bytes")
        if size > MAX_PARQUET_BYTES:
            raise WitnessProfilesIntegrityError(
                f"File {filename!r} declared size {size} exceeds {MAX_PARQUET_BYTES}-byte limit."
            )
        rows = _validate_non_negative_int(entry.get("rows"), f"files.{filename}.rows")
        url = _join_same_origin(cleaned_base, filename, label=filename)
        tables[table_name] = WitnessProfilesFilePin(
            table_name=table_name,
            filename=filename,
            url=url,
            sha256=sha,
            size=size,
            rows=rows,
        )

    join_key_raw = pointer.get("join_key")
    join_key = dict(join_key_raw) if isinstance(join_key_raw, Mapping) else {"spicyentities_scheme": "ct_witness_appearance"}
    cohort = pointer.get("cohort")
    published_at_utc = pointer.get("published_at_utc")

    return WitnessProfilesRelease(
        pointer_url=pointer_url,
        base_url=cleaned_base,
        dataset=EXPECTED_DATASET,
        release_id=release_id,
        cohort=cohort if isinstance(cohort, str) else None,
        audience=REQUIRED_AUDIENCE,
        published_at_utc=published_at_utc if isinstance(published_at_utc, str) else None,
        join_key=join_key,
        pii_audit=dict(pii_audit),
        export_receipt_sha256=export_receipt_sha256,
        tables=tables,
        fetched_at=monotonic(),
    )


def load_witness_profiles_release(
    *,
    pointer_url: str | None = None,
    force_refresh: bool = False,
    allow_loopback_http: bool | None = None,
) -> WitnessProfilesRelease:
    """Resolve and cryptographically verify the current public witness-profiles release."""
    resolved_url = resolve_witness_profiles_url(pointer_url, allow_loopback_http=allow_loopback_http)
    ttl = _pointer_ttl_seconds()
    now = monotonic()
    with _cache_lock:
        cached = _release_cache.get(resolved_url)
        if cached is not None and not force_refresh and (ttl > 0 and (now - cached.fetched_at) < ttl):
            return cached

    try:
        fresh = _parse_and_verify_release(resolved_url)
    except WitnessProfilesUnavailableError:
        if cached is not None and not force_refresh:
            logger.warning(
                "Witness profiles pointer refresh failed for %s; serving previously verified release %s",
                resolved_url,
                cached.release_id,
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
    with tempfile.TemporaryDirectory(prefix="spicy-witness-duckdb-", dir=temp_root) as spill_dir:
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
            raise WitnessProfilesIntegrityError(f"DuckDB read over public witness-profiles Parquet failed: {exc}") from exc
        finally:
            con.close()


def _verify_cached_file(path: Path, *, expected_sha256: str, expected_size: int) -> bool:
    """Verify an existing cached Parquet file safely (no symlinks, owner-only, exact size & SHA-256)."""
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError:
        return False
    except OSError as exc:
        raise WitnessProfilesIntegrityError(f"Cannot safely inspect cached witness-profiles file {path}: {exc}") from exc
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_uid != os.geteuid():
            raise WitnessProfilesIntegrityError(f"Cached witness-profiles entry is not an owned regular file: {path}")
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


def _verify_single_parquet_public_audience(path: Path, table_name: str) -> None:
    """Fail-closed check that ``path`` has a VARCHAR ``audience`` column with every row equal to ``'public'``."""
    scan = _sql_parquet(path)
    with _open_hardened_duckdb((path,)) as con:
        described = con.execute(f"DESCRIBE SELECT * FROM {scan}").fetchall()
        column_types = {row[0]: str(row[1]).upper() for row in described}
        if "audience" not in column_types:
            raise WitnessProfilesAudienceError(
                f"Refusing witness-profiles table {table_name!r}: missing required 'audience' column."
            )
        if column_types["audience"] != "VARCHAR":
            raise WitnessProfilesAudienceError(
                f"Refusing witness-profiles table {table_name!r}: expected VARCHAR 'audience' column, "
                f"got {column_types['audience']!r}."
            )
        row = con.execute(f"SELECT COUNT(*) FROM {scan} WHERE audience IS DISTINCT FROM 'public'").fetchone()
        non_public = int(row[0]) if row is not None else 0
        if non_public > 0:
            raise WitnessProfilesAudienceError(
                f"Refusing witness-profiles table {table_name!r}: found {non_public} row(s) with audience != 'public'."
            )


def _download_verified_parquet(
    pin: WitnessProfilesFilePin,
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
                _verify_single_parquet_public_audience(dest, pin.table_name)
            except (WitnessProfilesAudienceError, WitnessProfilesIntegrityError):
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
                    raise WitnessProfilesUnavailableError(
                        f"HTTP {response.status_code} downloading witness-profiles Parquet: {pin.url}"
                    )
                for chunk in response.iter_raw():
                    checkpoint()
                    if not chunk:
                        continue
                    written += len(chunk)
                    if written > MAX_PARQUET_BYTES:
                        raise WitnessProfilesIntegrityError(
                            f"Witness-profiles Parquet exceeds {MAX_PARQUET_BYTES}-byte limit: {pin.url}"
                        )
                    digest.update(chunk)
                    tmp.write(chunk)
            tmp.flush()
            os.fchmod(tmp.fileno(), 0o400)
        if written != pin.size:
            raise WitnessProfilesIntegrityError(
                f"Parquet size mismatch for {pin.filename}: expected {pin.size}, got {written}."
            )
        actual_sha256 = digest.hexdigest()
        if actual_sha256 != pin.sha256:
            raise WitnessProfilesIntegrityError(
                f"Parquet SHA-256 mismatch for {pin.filename}: expected {pin.sha256}, got {actual_sha256}."
            )
        # Validate schema and audience=='public' on staged temp file BEFORE promoting to dest.
        _verify_single_parquet_public_audience(tmp_path, pin.table_name)
        os.replace(tmp_path, dest)
        tmp_path = None
        with _cache_lock:
            if len(_verified_parquet_audience) >= 256:
                _verified_parquet_audience.clear()
            _verified_parquet_audience.add(cache_key)
    except (WitnessProfilesError, TimeoutError):
        raise
    except (httpx.HTTPError, httpx.InvalidURL, OSError) as exc:
        raise WitnessProfilesUnavailableError(f"Could not download witness-profiles Parquet {pin.url}: {exc}") from exc
    finally:
        if tmp_path is not None:
            try:
                tmp_path.unlink(missing_ok=True)
            except OSError:
                pass
    return dest


def ensure_witness_table_cached(
    release: WitnessProfilesRelease,
    table_name: str,
    *,
    cache_dir: Path | str | None = None,
) -> Path:
    """Download (if needed), SHA-256-verify, and pre-commit audience-verify a public witness-profiles table."""
    if release.audience != REQUIRED_AUDIENCE:
        raise WitnessProfilesAudienceError(
            f"Refusing non-public witness-profiles release audience={release.audience!r} for {table_name!r}."
        )
    pin = release.tables.get(table_name)
    if pin is None:
        raise WitnessProfilesIntegrityError(f"Unknown witness-profiles table: {table_name!r}")

    root = resolve_cache_dir(cache_dir)
    _ensure_private_dir(root)
    rel_dir = root / release.release_id
    _ensure_private_dir(rel_dir)
    dest = rel_dir / f"{table_name}-{pin.sha256[:16]}.parquet"
    return _download_verified_parquet(pin, dest)


def view_sql_for_table(table_name: str, path: Path) -> str:
    """Build a read-only DuckDB SELECT body projecting declared columns with ``audience = 'public'``."""
    scan = _sql_parquet(path)
    cols = TABLE_COLUMNS.get(table_name)
    if cols:
        projected = ", ".join('"' + col["column_name"].replace('"', '""') + '"' for col in cols)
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


def _format_career_claim(row: Sequence[Any]) -> dict[str, Any]:
    (
        claim_id,
        witness_key,
        body_sha,
        claim_type,
        organization,
        normalized_organization,
        parent_body,
        normalized_parent_body,
        role,
        degree_level,
        field_of_study,
        start_year,
        end_year,
        date_scope,
        as_of_date,
        evidence_quote,
        byte_start,
        byte_end,
        on_ocr_page,
        ocr_repaired,
        attachment_status,
    ) = row
    return {
        "claim_id": claim_id,
        "witness_key": witness_key,
        "claim_type": claim_type,
        "organization": organization,
        "normalized_organization": normalized_organization,
        "parent_body": parent_body,
        "normalized_parent_body": normalized_parent_body,
        "role": role,
        "degree_level": degree_level,
        "field_of_study": field_of_study,
        "start_year": int(start_year) if start_year is not None else None,
        "end_year": int(end_year) if end_year is not None else None,
        "date_scope": date_scope,
        "as_of_date": as_of_date,
        "evidence": {
            "body_sha": body_sha,
            "evidence_quote": evidence_quote,
            "byte_start": int(byte_start) if byte_start is not None else None,
            "byte_end": int(byte_end) if byte_end is not None else None,
            "on_ocr_page": bool(on_ocr_page) if on_ocr_page is not None else None,
            "ocr_repaired": bool(ocr_repaired) if ocr_repaired is not None else None,
            "attachment_status": attachment_status,
        },
    }


def _format_grant_disclosure(row: Sequence[Any]) -> dict[str, Any]:
    (
        claim_id,
        witness_key,
        body_sha,
        disclosure_type,
        funding_source,
        normalized_funding_source,
        recipient_entity,
        foreign_entity,
        grant_or_contract_type,
        amount_raw,
        amount_usd,
        fiscal_years,
        signature_date_iso,
        evidence_quote,
        byte_start,
        byte_end,
        on_ocr_page,
        ocr_repaired,
        attachment_status,
    ) = row
    return {
        "claim_id": claim_id,
        "witness_key": witness_key,
        "disclosure_type": disclosure_type,
        "funding_source": funding_source,
        "normalized_funding_source": normalized_funding_source,
        "recipient_entity": recipient_entity,
        "foreign_entity": foreign_entity,
        "grant_or_contract_type": grant_or_contract_type,
        "amount_raw": amount_raw,
        "amount_usd": round(float(amount_usd), 2) if amount_usd is not None else None,
        "fiscal_years": fiscal_years,
        "signature_date_iso": signature_date_iso,
        "evidence": {
            "body_sha": body_sha,
            "evidence_quote": evidence_quote,
            "byte_start": int(byte_start) if byte_start is not None else None,
            "byte_end": int(byte_end) if byte_end is not None else None,
            "on_ocr_page": bool(on_ocr_page) if on_ocr_page is not None else None,
            "ocr_repaired": bool(ocr_repaired) if ocr_repaired is not None else None,
            "attachment_status": attachment_status,
        },
    }


def query_witness_disclosures(
    *,
    witness_key: str | None = None,
    person_id: str | None = None,
    organization: str | None = None,
    funding_source: str | None = None,
    claim_type: ClaimType | str | None = None,
    disclosure_type: DisclosureType | str | None = None,
    min_amount_usd: float | None = None,
    limit: int = 25,
    pointer_url: str | None = None,
    cache_dir: Path | str | None = None,
    allow_loopback_http: bool | None = None,
    spicyentities_pointer_url: str | None = None,
    spicyentities_cache_dir: Path | str | None = None,
    spicyentities_allow_loopback_http: bool | None = None,
) -> dict[str, Any]:
    """Query public House Rule XI witness career claims and federal grant / foreign-payment disclosures."""
    norm_witness_key = normalize_witness_key(witness_key) if witness_key is not None else None
    norm_person_id = normalize_person_id(person_id) if person_id is not None else None
    cleaned_org = organization.strip() if organization is not None else None
    if cleaned_org == "":
        cleaned_org = None
    cleaned_funder = funding_source.strip() if funding_source is not None else None
    if cleaned_funder == "":
        cleaned_funder = None
    norm_claim_type = normalize_claim_type(claim_type) if claim_type is not None else None
    norm_disclosure_type = normalize_disclosure_type(disclosure_type) if disclosure_type is not None else None
    if min_amount_usd is not None:
        if (
            isinstance(min_amount_usd, bool)
            or not isinstance(min_amount_usd, (int, float))
            or not math.isfinite(min_amount_usd)
            or min_amount_usd < 0
        ):
            raise ValueError(f"Invalid min_amount_usd {min_amount_usd!r}; expected a finite number >= 0.")
    if isinstance(limit, bool) or not isinstance(limit, int) or not (1 <= limit <= 100):
        raise ValueError(f"Invalid limit {limit!r}; expected an integer between 1 and 100.")
    if (
        norm_witness_key is None
        and norm_person_id is None
        and cleaned_org is None
        and cleaned_funder is None
        and norm_claim_type is None
        and norm_disclosure_type is None
        and min_amount_usd is None
    ):
        raise ValueError(
            "Provide at least one filter: witness_key, person_id, organization, funding_source, "
            "claim_type, disclosure_type, or min_amount_usd."
        )

    release = load_witness_profiles_release(pointer_url=pointer_url, allow_loopback_http=allow_loopback_http)
    career_path = ensure_witness_table_cached(release, "witness_career_claims", cache_dir=cache_dir)
    grants_path = ensure_witness_table_cached(release, "witness_grant_disclosures", cache_dir=cache_dir)

    person_info: dict[str, Any] | None = None
    person_resolution: dict[str, Any] | None = None
    spicyentities_provenance: dict[str, Any] | None = None
    target_witness_keys: list[str] | None = None

    filters_echo = {
        "witness_key": norm_witness_key,
        "person_id": norm_person_id,
        "organization": cleaned_org,
        "funding_source": cleaned_funder,
        "claim_type": norm_claim_type,
        "disclosure_type": norm_disclosure_type,
        "min_amount_usd": float(min_amount_usd) if min_amount_usd is not None else None,
        "limit": limit,
    }

    if norm_person_id is not None:
        try:
            resolved = resolve_person_witness_keys(
                norm_person_id,
                pointer_url=spicyentities_pointer_url,
                cache_dir=spicyentities_cache_dir,
                allow_loopback_http=spicyentities_allow_loopback_http,
            )
        except SpicyEntitiesRemoteError as exc:
            raise WitnessProfilesUnavailableError(
                f"Could not resolve person_id {norm_person_id!r} via SpicyEntities ct_witness_appearance: {exc}"
            ) from exc

        spicyentities_provenance = resolved.get("provenance")
        person_info = resolved.get("person")
        person_keys = [k for k in resolved.get("witness_keys", []) if _WITNESS_KEY_RE.fullmatch(k)]

        if not resolved.get("found") or not person_keys:
            return {
                "status": "ok",
                "found": False,
                "person": person_info,
                "witness_identities": {},
                "filters": filters_echo,
                "message": (
                    f"No publishable SpicyEntities person found for {norm_person_id}."
                    if not resolved.get("found")
                    else f"Person {norm_person_id} has no linked ct_witness_appearance witness keys."
                ),
                "totals": {
                    "total_career_claims": 0,
                    "total_grant_disclosures": 0,
                    "distinct_witness_keys": 0,
                    "total_disclosed_usd": 0.0,
                    "federal_grant_contract_usd": 0.0,
                    "foreign_gov_payment_usd": 0.0,
                    "disclosures_with_amount_usd": 0,
                    "disclosures_without_amount_usd": 0,
                },
                "truncated": {"career_claims": False, "grant_disclosures": False},
                "career_claims": [],
                "grant_disclosures": [],
                "privacy": release.privacy_metadata(),
                "provenance": {
                    **release.provenance(),
                    **({"spicyentities_provenance": spicyentities_provenance} if spicyentities_provenance else {}),
                },
            }

        if norm_witness_key is not None:
            if norm_witness_key not in person_keys:
                return {
                    "status": "ok",
                    "found": False,
                    "person": person_info,
                    "witness_identities": {},
                    "filters": filters_echo,
                    "message": (
                        f"witness_key {norm_witness_key!r} is not linked to person_id {norm_person_id!r} "
                        f"(linked keys: {', '.join(person_keys[:5])})."
                    ),
                    "totals": {
                        "total_career_claims": 0,
                        "total_grant_disclosures": 0,
                        "distinct_witness_keys": 0,
                        "total_disclosed_usd": 0.0,
                        "federal_grant_contract_usd": 0.0,
                        "foreign_gov_payment_usd": 0.0,
                        "disclosures_with_amount_usd": 0,
                        "disclosures_without_amount_usd": 0,
                    },
                    "truncated": {"career_claims": False, "grant_disclosures": False},
                    "career_claims": [],
                    "grant_disclosures": [],
                    "privacy": release.privacy_metadata(),
                    "provenance": {
                        **release.provenance(),
                        **({"spicyentities_provenance": spicyentities_provenance} if spicyentities_provenance else {}),
                    },
                }
            target_witness_keys = [norm_witness_key]
        else:
            target_witness_keys = person_keys
    elif norm_witness_key is not None:
        target_witness_keys = [norm_witness_key]

    career_scan = _sql_parquet(career_path)
    grants_scan = _sql_parquet(grants_path)

    org_pattern = f"%{_escape_like(cleaned_org)}%" if cleaned_org is not None else None
    funder_pattern = f"%{_escape_like(cleaned_funder)}%" if cleaned_funder is not None else None
    has_grant_filter = any(x is not None for x in (cleaned_funder, norm_disclosure_type, min_amount_usd))

    # Build base career_claims filter
    cc_clauses: list[str] = ["cc.audience = 'public'"]
    cc_params: list[Any] = []
    if target_witness_keys is not None:
        ph = ", ".join("?" for _ in target_witness_keys)
        cc_clauses.append(f"LOWER(cc.witness_key) IN ({ph})")
        cc_params.extend(target_witness_keys)
    if org_pattern is not None:
        cc_clauses.append(
            "(COALESCE(cc.organization, '') ILIKE ? ESCAPE '\\' "
            "OR COALESCE(cc.normalized_organization, '') ILIKE ? ESCAPE '\\' "
            "OR COALESCE(cc.parent_body, '') ILIKE ? ESCAPE '\\' "
            "OR COALESCE(cc.normalized_parent_body, '') ILIKE ? ESCAPE '\\')"
        )
        cc_params.extend([org_pattern, org_pattern, org_pattern, org_pattern])
    if norm_claim_type is not None:
        cc_clauses.append("cc.claim_type = ?")
        cc_params.append(norm_claim_type)

    # Build base grant_disclosures filter
    gd_clauses: list[str] = ["gd.audience = 'public'"]
    gd_params: list[Any] = []
    if target_witness_keys is not None:
        ph = ", ".join("?" for _ in target_witness_keys)
        gd_clauses.append(f"LOWER(gd.witness_key) IN ({ph})")
        gd_params.extend(target_witness_keys)
    if funder_pattern is not None:
        gd_clauses.append(
            "(COALESCE(gd.funding_source, '') ILIKE ? ESCAPE '\\' "
            "OR COALESCE(gd.normalized_funding_source, '') ILIKE ? ESCAPE '\\' "
            "OR COALESCE(gd.foreign_entity, '') ILIKE ? ESCAPE '\\')"
        )
        gd_params.extend([funder_pattern, funder_pattern, funder_pattern])
    if norm_disclosure_type is not None:
        gd_clauses.append("gd.disclosure_type = ?")
        gd_params.append(norm_disclosure_type)
    if min_amount_usd is not None:
        gd_clauses.append("gd.amount_usd IS NOT NULL AND gd.amount_usd >= ?")
        gd_params.append(float(min_amount_usd))

    # Cross-link organization & grant-only / claim_type-only filters via CTEs.
    with _open_hardened_duckdb((career_path, grants_path)) as con:
        if org_pattern is not None:
            # Organization mode: career claims match org; grant disclosures match recipient/foreign_entity OR
            # belong to witnesses whose career claims match that org. If grant filters are also present,
            # restrict returned career claims to witnesses who also match the grant filter.
            cte_sql = (
                f"WITH matched_cc_base AS ("
                f"  SELECT cc.* FROM {career_scan} cc WHERE {' AND '.join(cc_clauses)}"
                f"), "
                f"matched_gd AS ("
                f"  SELECT gd.* FROM {grants_scan} gd "
                f"  WHERE {' AND '.join(gd_clauses)} "
                f"    AND ("
                f"      COALESCE(gd.recipient_entity, '') ILIKE ? ESCAPE '\\' "
                f"      OR COALESCE(gd.foreign_entity, '') ILIKE ? ESCAPE '\\' "
                f"      OR LOWER(gd.witness_key) IN (SELECT DISTINCT LOWER(witness_key) FROM matched_cc_base)"
                f"    )"
                f"), "
                f"matched_cc AS ("
                + (
                    "  SELECT cc.* FROM matched_cc_base cc "
                    "  WHERE LOWER(cc.witness_key) IN (SELECT DISTINCT LOWER(witness_key) FROM matched_gd)"
                    if has_grant_filter
                    else "  SELECT * FROM matched_cc_base"
                )
                + ")"
            )
            cte_params = [*cc_params, *gd_params, org_pattern, org_pattern]
        elif target_witness_keys is None and has_grant_filter:
            # Grant/funder-driven mode: match grants first, then pull career claims for those matched witnesses.
            cte_sql = (
                f"WITH matched_gd AS ("
                f"  SELECT gd.* FROM {grants_scan} gd WHERE {' AND '.join(gd_clauses)}"
                f"), "
                f"matched_cc AS ("
                f"  SELECT cc.* FROM {career_scan} cc "
                f"  WHERE {' AND '.join(cc_clauses)} "
                f"    AND LOWER(cc.witness_key) IN (SELECT DISTINCT LOWER(witness_key) FROM matched_gd)"
                f")"
            )
            cte_params = [*gd_params, *cc_params]
        elif target_witness_keys is None and norm_claim_type is not None:
            # Claim-type-only mode: match career claims first, then pull grant disclosures for those witnesses.
            cte_sql = (
                f"WITH matched_cc AS ("
                f"  SELECT cc.* FROM {career_scan} cc WHERE {' AND '.join(cc_clauses)}"
                f"), "
                f"matched_gd AS ("
                f"  SELECT gd.* FROM {grants_scan} gd "
                f"  WHERE {' AND '.join(gd_clauses)} "
                f"    AND LOWER(gd.witness_key) IN (SELECT DISTINCT LOWER(witness_key) FROM matched_cc)"
                f")"
            )
            cte_params = [*cc_params, *gd_params]
        else:
            # Witness-key / person-id scoped mode: filter both tables independently on target_witness_keys.
            cte_sql = (
                f"WITH matched_cc AS ("
                f"  SELECT cc.* FROM {career_scan} cc WHERE {' AND '.join(cc_clauses)}"
                f"), "
                f"matched_gd AS ("
                f"  SELECT gd.* FROM {grants_scan} gd WHERE {' AND '.join(gd_clauses)}"
                f")"
            )
            cte_params = [*cc_params, *gd_params]

        totals_row = con.execute(
            f"{cte_sql} "
            "SELECT "
            "  (SELECT COUNT(*) FROM matched_cc) AS total_career_claims, "
            "  (SELECT COUNT(*) FROM matched_gd) AS total_grant_disclosures, "
            "  (SELECT COUNT(DISTINCT k) FROM ("
            "     SELECT LOWER(witness_key) AS k FROM matched_cc "
            "     UNION "
            "     SELECT LOWER(witness_key) AS k FROM matched_gd"
            "  )) AS distinct_witness_keys, "
            "  (SELECT COALESCE(SUM(amount_usd), 0.0) FROM matched_gd) AS total_disclosed_usd, "
            "  (SELECT COALESCE(SUM(amount_usd) FILTER (WHERE disclosure_type = 'federal_grant_contract'), 0.0) FROM matched_gd) AS federal_grant_contract_usd, "
            "  (SELECT COALESCE(SUM(amount_usd) FILTER (WHERE disclosure_type = 'foreign_gov_payment'), 0.0) FROM matched_gd) AS foreign_gov_payment_usd, "
            "  (SELECT COUNT(*) FILTER (WHERE amount_usd IS NOT NULL) FROM matched_gd) AS disclosures_with_amount_usd, "
            "  (SELECT COUNT(*) FILTER (WHERE amount_usd IS NULL) FROM matched_gd) AS disclosures_without_amount_usd",
            cte_params,
        ).fetchone()

        cc_rows = con.execute(
            f"{cte_sql} "
            "SELECT claim_id, witness_key, body_sha, claim_type, organization, normalized_organization, "
            "       parent_body, normalized_parent_body, role, degree_level, field_of_study, "
            "       start_year, end_year, date_scope, as_of_date, evidence_quote, byte_start, byte_end, "
            "       on_ocr_page, ocr_repaired, attachment_status "
            "FROM matched_cc "
            "ORDER BY as_of_date DESC NULLS LAST, claim_type ASC, claim_id ASC "
            "LIMIT ?",
            [*cte_params, limit],
        ).fetchall()

        gd_rows = con.execute(
            f"{cte_sql} "
            "SELECT claim_id, witness_key, body_sha, disclosure_type, funding_source, normalized_funding_source, "
            "       recipient_entity, foreign_entity, grant_or_contract_type, amount_raw, amount_usd, "
            "       fiscal_years, signature_date_iso, evidence_quote, byte_start, byte_end, "
            "       on_ocr_page, ocr_repaired, attachment_status "
            "FROM matched_gd "
            "ORDER BY amount_usd DESC NULLS LAST, signature_date_iso DESC NULLS LAST, claim_id ASC "
            "LIMIT ?",
            [*cte_params, limit],
        ).fetchall()

    career_claims = [_format_career_claim(row) for row in cc_rows]
    grant_disclosures = [_format_grant_disclosure(row) for row in gd_rows]

    assert totals_row is not None
    total_cc = int(totals_row[0])
    total_gd = int(totals_row[1])
    distinct_wkeys = int(totals_row[2])
    totals = {
        "total_career_claims": total_cc,
        "total_grant_disclosures": total_gd,
        "distinct_witness_keys": distinct_wkeys,
        "total_disclosed_usd": round(float(totals_row[3]), 2),
        "federal_grant_contract_usd": round(float(totals_row[4]), 2),
        "foreign_gov_payment_usd": round(float(totals_row[5]), 2),
        "disclosures_with_amount_usd": int(totals_row[6]),
        "disclosures_without_amount_usd": int(totals_row[7]),
    }

    # Best-effort SpicyEntities person identity enrichment for returned witness keys.
    returned_wkeys = list(
        dict.fromkeys(
            [
                *(norm_witness_key and [norm_witness_key] or []),
                *(str(c["witness_key"]).lower() for c in career_claims if c.get("witness_key")),
                *(str(g["witness_key"]).lower() for g in grant_disclosures if g.get("witness_key")),
            ]
        )
    )
    witness_identities: dict[str, dict[str, Any]] = {}
    if person_info is not None:
        for wkey in returned_wkeys:
            witness_identities[wkey] = {
                "person_id": person_info["person_id"],
                "canonical_name": person_info["canonical_name"],
                "primary_role": person_info["primary_role"],
                "status": person_info["status"],
                "audience": person_info["audience"],
            }
    elif returned_wkeys:
        try:
            witness_identities, spicyentities_provenance = resolve_witness_key_identities(
                returned_wkeys,
                pointer_url=spicyentities_pointer_url,
                cache_dir=spicyentities_cache_dir,
                allow_loopback_http=spicyentities_allow_loopback_http,
            )
            if norm_witness_key is not None and norm_witness_key in witness_identities:
                ident = witness_identities[norm_witness_key]
                person_info = {
                    **ident,
                    "witness_keys": [norm_witness_key],
                }
        except SpicyEntitiesRemoteError as exc:
            person_resolution = {
                "status": "unavailable",
                "reason": str(exc),
            }

    found = total_cc > 0 or total_gd > 0
    reply: dict[str, Any] = {
        "status": "ok",
        "found": found,
        "person": person_info,
        "witness_identities": witness_identities,
        "filters": filters_echo,
        "totals": totals,
        "truncated": {
            "career_claims": total_cc > len(career_claims),
            "grant_disclosures": total_gd > len(grant_disclosures),
        },
        "career_claims": career_claims,
        "grant_disclosures": grant_disclosures,
        "privacy": release.privacy_metadata(),
        "provenance": {
            **release.provenance(),
            **({"spicyentities_provenance": spicyentities_provenance} if spicyentities_provenance else {}),
        },
    }
    if person_resolution is not None:
        reply["person_resolution"] = person_resolution
    return reply
