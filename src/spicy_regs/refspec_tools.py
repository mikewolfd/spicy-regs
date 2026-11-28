"""Read the pinned RefSpec release on demand, without an import-time dependency."""

from __future__ import annotations

import hashlib
import os
import re
import sqlite3
import stat
from collections.abc import Generator, Iterable, Iterator
from contextlib import closing
from dataclasses import asdict
from functools import cache
from importlib import import_module
from importlib.metadata import version
from pathlib import Path
from tempfile import NamedTemporaryFile
from threading import Lock
from time import monotonic
from types import ModuleType
from typing import Any
from urllib.parse import urlsplit

from spicy_regs.identifiers import explain_regulatory_identifier
from spicy_regs.runtime_bounds import checkpoint, remaining_timeout

REFSPEC_RELEASE_MANIFEST_SHA256 = "f785ec61333fbd80c38e7634b60be30e37b595c16bd257a7552e7652a911db24"
REFSPEC_RELEASE_URL = "https://data.spicygov.ai/refspec/latest.json"
REFSPEC_PACK_URL = f"https://data.spicygov.ai/refspec/releases/{REFSPEC_RELEASE_MANIFEST_SHA256}/vocabulary-pack.sqlite"
REFSPEC_PACK_SHA256 = "382f02d23bfb4aebaafaa1ca7187450dbf807fbd77b55698da57b68738fabf9c"

QUERY_MAX_LENGTH = 200  # AtlasVocabularyPack's published reader limit.
IDENTIFIER_MAX_LENGTH = 256
PACK_PROFILE = "us-civic-core"
_PACK_FILE = "vocabulary-pack.sqlite"
_CACHE_ROOT = Path("/tmp/refspec-pack")
_PACK_MAX_BYTES = 32 * 1024 * 1024
_READ_BYTES = 64 * 1024
_PACK_LOCK = Lock()
_NO_RUNTIME = "The optional RefSpec runtime is unavailable on this server."
# Used only to report degraded service, never to classify or explain a docket.
_POSSIBLE_FERC = re.compile(
    r"(?:FERC\s+.+|(?:(?:Docket|Project)\s+(?:No\.?\s+)?)?(?:[A-Z]{2}[0-9]{2}|P)-[0-9]+(?:-[0-9]+)*)",
    re.IGNORECASE | re.ASCII,
)


class PackAdmissionError(RuntimeError):
    """A pack could not be obtained or did not pass integrity checks."""


def _error(code: str, message: str) -> dict[str, Any]:
    return {"status": "error", "error": {"code": code, "message": message}}


def _optional_module(name: str) -> ModuleType | None:
    try:
        return import_module(name)
    except ModuleNotFoundError as exc:
        if exc.name != "refspec":
            raise
        return None


def _private_directory(path: Path) -> None:
    path.mkdir(mode=0o700, exist_ok=True)
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        info = os.fstat(fd)
        if info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o700:
            raise PackAdmissionError("The RefSpec cache directory must be private to the server user.")
    finally:
        os.close(fd)


def _file_chunks(path: Path) -> Generator[bytes, None, None]:
    # NONBLOCK prevents opening a FIFO from hanging before the regular-file check.
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_size > _PACK_MAX_BYTES:
            raise PackAdmissionError("The RefSpec pack must be a regular file within the size limit.")
        yield from iter(lambda: os.read(fd, _READ_BYTES), b"")
    finally:
        os.close(fd)


def _download(url: str) -> Generator[bytes, None, None]:
    import httpx

    try:
        parsed = urlsplit(url)
        if parsed.scheme != "https" or not parsed.hostname or parsed.username or parsed.password or parsed.fragment:
            raise PackAdmissionError("The RefSpec pack URL must use HTTPS with no credentials or fragment.")
        headers = {"User-Agent": f"spicy-regs-mcp/{version('spicy-regs')}", "Accept-Encoding": "identity"}
        deadline = monotonic() + 30
        with httpx.stream("GET", url, headers=headers, timeout=remaining_timeout(5.0), follow_redirects=False) as response:
            response.raise_for_status()
            for chunk in response.iter_raw():
                if monotonic() >= deadline:
                    raise PackAdmissionError("The RefSpec pack download exceeded its time limit.")
                yield chunk
    except (httpx.HTTPError, httpx.InvalidURL, ValueError) as exc:
        raise PackAdmissionError("The pinned RefSpec pack could not be downloaded.") from exc


def _verify_chunks(chunks: Iterable[bytes], expected: str) -> Iterator[bytes]:
    digest = hashlib.sha256()
    size = 0
    for chunk in chunks:
        checkpoint()
        size += len(chunk)
        if size > _PACK_MAX_BYTES:
            raise PackAdmissionError("The RefSpec pack exceeds the download size limit.")
        digest.update(chunk)
        yield chunk
    if digest.hexdigest() != expected:
        raise PackAdmissionError("The RefSpec pack SHA-256 does not match the configured pin.")


def _admit_pack(local_path: str | None, url: str, digest: str) -> Path:
    # Resolve only the system temp parent (/tmp is a system symlink on macOS).
    # Validate the cache directories without following their final components.
    root = _CACHE_ROOT.parent.resolve(strict=True) / _CACHE_ROOT.name
    directory = root / digest
    _private_directory(root)
    _private_directory(directory)
    cached = directory / _PACK_FILE
    try:
        with closing(_file_chunks(cached)) as chunks:
            for _ in _verify_chunks(chunks, digest):
                pass
    except FileNotFoundError:
        pass
    else:
        if local_path is not None:
            with closing(_file_chunks(Path(local_path))) as chunks:
                for _ in _verify_chunks(chunks, digest):
                    pass
        return cached

    # Copy local overrides too, so SQLite opens a verified private snapshot,
    # not the caller's path a second time. Publish only after verification.
    chunks = _file_chunks(Path(local_path)) if local_path is not None else _download(url)
    with NamedTemporaryFile(dir=directory, prefix=".incoming-", delete_on_close=False) as staging:
        with closing(chunks):
            for chunk in _verify_chunks(chunks, digest):
                staging.write(chunk)
        staging.flush()
        os.fchmod(staging.fileno(), 0o400)
        os.replace(staging.name, cached)
    return cached


@cache
def _open_pack(local_path: str | None, url: str, digest: str) -> Any:
    """Called under the admission lock. RefSpec pools read-only connections for concurrent readers."""
    runtime = _optional_module("refspec.atlas.vocabulary_pack")
    if runtime is None:
        return None
    try:
        path = _admit_pack(local_path, url, digest)
        if digest != REFSPEC_PACK_SHA256:
            # The release pin already vouches for the default pack's profile.
            with closing(sqlite3.connect(f"{path.as_uri()}?mode=ro&immutable=1", uri=True)) as conn:
                profile = conn.execute("SELECT value FROM pack_meta WHERE key = 'pack_profile'").fetchone()
            if profile != (PACK_PROFILE,):
                raise PackAdmissionError("The RefSpec pack is not a us-civic-core pack.")
        return runtime.AtlasVocabularyPack.open(path)
    except TimeoutError:
        raise
    except OSError as exc:
        raise PackAdmissionError("Cannot safely read or cache the RefSpec pack.") from exc
    except (runtime.VocabularyPackError, sqlite3.Error) as exc:
        raise PackAdmissionError("The verified RefSpec pack could not be opened.") from exc


def lookup_concept(query: str, limit: int = 10, schemes: list[str] | None = None) -> dict[str, Any]:
    """Search the sealed civic vocabulary and return the reader's match tier and source pins."""
    if not isinstance(query, str) or not query.strip() or len(query) > QUERY_MAX_LENGTH:
        raise ValueError(f"query must be non-empty text of at most {QUERY_MAX_LENGTH} characters")
    if type(limit) is not int or not 1 <= limit <= 50:
        raise ValueError("limit must be an integer from 1 to 50")
    if schemes is not None and (not isinstance(schemes, list) or any(
        not isinstance(scheme, str) or not scheme.strip() for scheme in schemes
    )):
        raise ValueError("schemes must be a list of non-empty scheme identifiers")

    digest = os.environ.get("SPICY_REGS_REFSPEC_PACK_SHA256", REFSPEC_PACK_SHA256)
    if not re.fullmatch(r"[0-9a-f]{64}", digest):
        return _error("pack_unavailable", "The RefSpec pack pin must be a lowercase SHA-256 digest.")
    local_path = os.environ.get("SPICY_REGS_REFSPEC_PACK_PATH")
    url = os.environ.get("SPICY_REGS_REFSPEC_PACK_URL", REFSPEC_PACK_URL)
    try:
        with _PACK_LOCK:
            checkpoint()
            pack = _open_pack(local_path, url, digest)
    except PackAdmissionError as exc:
        return _error("pack_unavailable", str(exc))
    if pack is None:
        return _error("refspec_unavailable", _NO_RUNTIME)

    found = pack.lookup_with_meta_sync(query, limit=limit, schemes=tuple(schemes) if schemes else None)
    concepts = [
        {
            "id": row["id"], "label": row["label"], "scheme": row["scheme"], "definition": row["definition"],
            "score": row.get("score"),  # The lexical reader ranks results but does not publish a numeric score.
            "aliases": [label["text"] for label in row["labels"] if label["role"] == "alternate"],
            "transitions": row.get("agencySuccessors", []),
        }
        for row in found["concepts"]
    ]
    return {
        "status": "ok",
        "query": query, "corrected_query": found["correctedQuery"], "match_tier": found["tier"], "concepts": concepts,
        "provenance": {
            "pack_profile": PACK_PROFILE, "pack_sha256": digest,
            "release_manifest_sha256": REFSPEC_RELEASE_MANIFEST_SHA256 if digest == REFSPEC_PACK_SHA256 else None,
            "release_url": REFSPEC_RELEASE_URL if digest == REFSPEC_PACK_SHA256 else None,
        },
    }


def explain_identifier(value: str) -> dict[str, Any]:
    """Explain one identifier's structure or cite RefSpec's packaged FERC prefix evidence."""
    if not isinstance(value, str) or not value.strip() or len(value) > IDENTIFIER_MAX_LENGTH:
        raise ValueError(f"value must be non-empty text of at most {IDENTIFIER_MAX_LENGTH} characters")

    text = value.strip()
    if (answer := explain_regulatory_identifier(text)) is not None:
        return {"status": "explained", "value": value, "basis": "identifier_structure", **answer}

    runtime = _optional_module("refspec.registry.term_explanation")
    if runtime is None and _POSSIBLE_FERC.fullmatch(text):
        return {"value": value, **_error("refspec_unavailable", _NO_RUNTIME)}
    found = runtime.explain_ferc_docket(text) if runtime is not None else None
    if found is None or found.ferc_docket_prefix is None:
        return {
            "status": "unrecognized", "value": value,
            "reason": found.unexplained_reason if found is not None else "unsupported_identifier",
        }
    return {
        "status": "explained", "value": value, "kind": found.kind, "subject": found.subject,
        "statement": found.statement, "basis": "published_prefix", "ferc_docket_prefix": asdict(found.ferc_docket_prefix),
    }
