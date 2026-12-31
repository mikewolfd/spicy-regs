"""Bind an LDA table to every member, independent of the containing generation directory."""

import hashlib
import json
from pathlib import Path


def table_files(path: Path) -> list[Path]:
    if path.is_file():
        return [path]
    parts = sorted(path.glob("filing_year=*/part-*.parquet"))
    if not parts:
        raise ValueError(f"No filing-year members for {path.name}")
    return parts


def member_digest(pins: dict[str, str]) -> str:
    """Keep the file digest for a flat table. For a split table bind sorted relative keys and hashes."""
    if len(pins) == 1 and "/" not in next(iter(pins)):
        return next(iter(pins.values()))
    body = json.dumps(pins, sort_keys=True, separators=(",", ":")).encode()
    return "sha256:" + hashlib.sha256(body).hexdigest()


def table_digest(path: Path) -> str:
    pins = {}
    for part in table_files(path):
        with part.open("rb") as stream:
            pins[part.relative_to(path.parent).as_posix()] = "sha256:" + hashlib.file_digest(stream, "sha256").hexdigest()
    return member_digest(pins)
