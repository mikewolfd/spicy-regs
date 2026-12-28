"""File and DuckDB helpers shared by the ``search_pack`` builders."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import duckdb


def sha256_file(path: Path) -> str:
    with path.open("rb") as fh:
        return hashlib.file_digest(fh, "sha256").hexdigest()


def write_json_atomic(path: Path, payload: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.tmp")
    tmp.write_text(json.dumps(payload, indent=2, ensure_ascii=False, allow_nan=False) + "\n", encoding="utf-8")
    tmp.replace(path)


def expand_parquet_files(input_paths: Path | Sequence[Path]) -> list[Path]:
    """List the files that ``input_paths`` names, reading a directory as every Parquet file under it."""
    raw_items = [input_paths] if isinstance(input_paths, (str, Path)) else list(input_paths)
    files: list[Path] = []
    for item in raw_items:
        p = Path(item)
        if not p.exists():
            raise FileNotFoundError(f"Input path does not exist: {p}")
        if p.is_file():
            files.append(p)
        else:
            found = sorted(c for c in p.rglob("*.parquet") if c.is_file() and not c.name.startswith("."))
            if not found:
                raise ValueError(f"No Parquet files found under {p}")
            files.extend(found)
    if not files:
        raise ValueError("At least one Parquet file is required")
    return files


def sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


@contextmanager
def spilling_duckdb(
    memory_limit: str, spill_dir: Path, *, ordered: bool = False
) -> Iterator[duckdb.DuckDBPyConnection]:
    """Open a one-thread connection that spills to ``spill_dir`` at ``memory_limit``.

    ``ordered`` keeps rows in file order, which a caller that streams them needs and a sort or an aggregate
    pays for in memory. Timestamps read in UTC, so a date does not depend on the machine's own zone.
    """
    with duckdb.connect() as con:
        for name, value in (
            ("threads", 1),
            ("memory_limit", memory_limit),
            ("temp_directory", str(spill_dir)),
            ("preserve_insertion_order", ordered),
            ("TimeZone", "UTC"),
        ):
            con.execute(f"SET {name} = ?", [value])
        yield con
