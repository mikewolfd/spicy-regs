"""Write an isolated, immutable docket search candidate from two local typed Parquet files.

Run python -m spicy_regs.bankruptcy_search_candidate DOCKETS COURTS DIRECTORY.
Use only files from the same source release. A successful run prints the new
dataset.json path. Rerun with the same inputs to verify or resume that version.
The position token requires query-side protection in the experimental Engine.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sqlite3
from contextlib import closing
from pathlib import Path
from tempfile import NamedTemporaryFile, TemporaryDirectory

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from spicy_regs import bankruptcy_search_fixture as fixture
from spicy_regs import parquet_layout

SCORING = {"body": "score_body", "summary": "score_summary"}


def _sha(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def _json(data: dict) -> bytes:
    return (json.dumps(data, sort_keys=True, indent=2) + "\n").encode()


def _seal(path: Path, data: bytes) -> None:
    """Link a complete file without replacing a concurrent or earlier result."""
    with NamedTemporaryFile(dir=path.parent) as stream:
        stream.write(data)
        stream.flush()
        try:
            os.link(stream.name, path)
        except FileExistsError:
            if path.is_symlink() or path.read_bytes() != data:
                raise ValueError(f"Conflicting immutable output: {path.name}") from None


def _part(folder: Path, number: int, batch: pa.RecordBatch, courts: pa.Table) -> dict:
    target = folder / f"part-{number:06}.parquet"
    receipt = target.with_suffix(".json")
    # Bind a checkpoint to the exact values read, even after an interrupted
    # run whose input changed while the old candidate was being generated.
    expected = {
        "file": target.name,
        "rows": len(batch),
        "version": folder.name,
        "batch_sha256": hashlib.sha256(batch.serialize()).hexdigest(),
    }
    if receipt.exists():
        saved = json.loads(receipt.read_bytes())
        if (
            receipt.is_symlink()
            or target.is_symlink()
            or not target.is_file()
            or saved != {**expected, "sha256": _sha(target)}
        ):
            raise ValueError(f"Invalid completed part: {target.name}")
        return saved
    rows = fixture.paired(pa.Table.from_batches([batch]), courts, position_token=True)
    table = rows.select([*fixture.SCHEMA.names, *SCORING.values()])
    output = pa.BufferOutputStream()
    parquet_layout.write_table(table, output, compression="zstd", compression_level=3)
    data = output.getvalue()
    _seal(target, data.to_pybytes())
    result = {**expected, "sha256": hashlib.sha256(data).hexdigest()}
    _seal(receipt, _json(result))
    return result


def _dataset(folder: Path) -> dict:
    return {
        "input": {"parquet": str(folder / "part-*.parquet")},
        "label": "CourtListener Bankruptcy Dockets",
        "release_id": folder.name,
        "text_storage": "source",
        "fields": {
            "title": "title",
            "url": "source_url",
            "identifiers": "identifiers",
            "text": ["body", "summary"],
            "scoring_text": SCORING,
            "date_default": "document_date",
            "labels": {"courts": "Courts", "report_years": "Report years", "document_date": "Filing date"},
        },
    }


def build_candidate(dockets: Path, courts: Path, output: Path, *, batch_size: int = fixture.MAX_ROWS) -> Path:
    """Stream one part per batch and expose dataset.json only after verification."""
    if not 0 < batch_size <= fixture.MAX_ROWS:
        raise ValueError("Invalid batch size")
    sources = {"dockets": dockets, "courts": courts}
    before = {key: path.stat() for key, path in sources.items()}
    identity = {
        "format": "bankruptcy-score-v1",
        "inputs": {key: _sha(path) for key, path in sources.items()},
        "code": {Path(file).name: _sha(Path(file)) for file in (__file__, fixture.__file__, parquet_layout.__file__)},
        "duckdb": duckdb.__version__,
        "arrow": pa.__version__,
        "batch_size": batch_size,
        "position_token": fixture.POSITION_TOKEN,
    }
    folder = output.resolve() / hashlib.sha256(_json(identity)).hexdigest()
    folder.mkdir(mode=0o700, parents=True, exist_ok=True)
    if folder.is_symlink() or any(ch in str(folder) for ch in "*?[]"):
        raise ValueError("Unsafe output directory for Parquet glob")
    _seal(folder / "identity.json", _json(identity))
    if pq.ParquetFile(courts).metadata.num_rows > fixture.MAX_ROWS:
        raise ValueError("Oversized court lookup")
    lookup = pq.ParquetFile(courts).read(columns=["court_id", "short_name", "full_name"])
    parts = []
    source = pq.ParquetFile(dockets)
    # Bound memory even when duplicate keys span distant batches.
    with TemporaryDirectory(dir=folder) as scratch, closing(sqlite3.connect(Path(scratch) / "keys.db")) as db:
        db.execute("CREATE TABLE keys (id TEXT PRIMARY KEY) WITHOUT ROWID")
        for i, batch in enumerate(source.iter_batches(batch_size=batch_size, use_threads=False)):
            if batch["cl_docket_id"].null_count:
                raise ValueError("Missing docket key")
            try:
                db.executemany(
                    "INSERT INTO keys VALUES (?)",
                    ((value.as_py().strip(),) for value in batch["cl_docket_id"]),
                )
            except sqlite3.IntegrityError:
                raise ValueError("Duplicate docket key across input") from None
            parts.append(_part(folder, i, batch, lookup))
    rows = sum(part["rows"] for part in parts)
    if not rows or rows != source.metadata.num_rows:
        raise ValueError("Incomplete or empty docket input")
    if {p.name for p in folder.glob("part-*.parquet")} != {part["file"] for part in parts}:
        raise ValueError("Unexpected Parquet files in candidate")
    for key, path in sources.items():
        old, now = before[key], path.stat()
        if (old.st_dev, old.st_ino, old.st_size, old.st_mtime_ns) != (
            now.st_dev,
            now.st_ino,
            now.st_size,
            now.st_mtime_ns,
        ):
            raise ValueError("Source changed during build")
    dataset = _json(_dataset(folder))
    _seal(
        folder / "manifest.json",
        _json(
            {"identity": identity, "rows": rows, "parts": parts, "dataset_sha256": hashlib.sha256(dataset).hexdigest()}
        ),
    )
    _seal(folder / "dataset.json", dataset)
    return folder / "dataset.json"


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("dockets", "courts", "output"):
        parser.add_argument(name, type=Path)
    parser.add_argument("--batch-size", type=int, default=fixture.MAX_ROWS)
    args = parser.parse_args()
    print(build_candidate(args.dockets, args.courts, args.output, batch_size=args.batch_size))
