"""Write an isolated, immutable docket search candidate from two local typed Parquet files.

Run python -m spicy_regs.bankruptcy_search_candidate DOCKETS COURTS DIRECTORY
--generation RELEASE_ID --scope sample (or --scope synthetic for authored data).
Generation and scope record the caller's provenance, not proof of whole-file
coverage. Input digests identify only the supplied files.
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
from collections.abc import Callable
from contextlib import closing
from pathlib import Path
from typing import BinaryIO
from tempfile import NamedTemporaryFile, TemporaryDirectory

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from spicy_regs import bankruptcy_search_fixture as fixture
from spicy_regs import parquet_layout

# The Wave 4 lookup is about 163 KiB compressed. Bound both the immutable
# snapshot and decoded column data before handing any labels to a checkpoint.
_MAX_LOOKUP_BYTES = 8 << 20
_MAX_LOOKUP_DECODED = 64 << 20
SCORING = {"body": "score_body", "summary": "score_summary"}


# Only occurrences added by the renderer. A word in a caption, court name,
# assignment, identifier, or status remains searchable.
LABELS = {"body": {fixture.SOURCE_ID: ["Filed", "Court"]}, "summary": {fixture.SOURCE_ID: ["Filed"]}}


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


def _part(
    folder: Path, number: int, batch: pa.RecordBatch, courts: pa.Table, lookup_digest: str, combined: bool
) -> dict:
    target = folder / f"part-{number:06}.parquet"
    receipt = target.with_suffix(".json")
    # Bind a checkpoint to the exact values read, even after an interrupted
    # run whose input changed while the old candidate was being generated.
    expected = {
        "file": target.name,
        "rows": len(batch),
        "version": folder.name,
        "court_lookup_sha256": lookup_digest,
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
    rows = fixture.paired(pa.Table.from_batches([batch]), courts, position_token=True, combined=combined)
    table = rows.select([*fixture.SCHEMA.names, *SCORING.values()])
    output = pa.BufferOutputStream()
    parquet_layout.write_table(table, output, compression="zstd", compression_level=3)
    data = output.getvalue()
    _seal(target, data.to_pybytes())
    result = {**expected, "sha256": hashlib.sha256(data).hexdigest()}
    _seal(receipt, _json(result))
    return result


def _dataset(folder: Path, combined: bool) -> dict:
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
            **({"scoring_labels": LABELS} if combined else {}),
            "date_default": "document_date",
            "labels": {"courts": "Courts", "report_years": "Report years", "document_date": "Filing date"},
        },
    }


def _stat_id(stat: os.stat_result) -> tuple[int, ...]:
    return stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns


def _lookup(payload: bytes, expected: str) -> pa.Table:
    if hashlib.sha256(payload).hexdigest() != expected:
        raise ValueError("Source changed during build")
    reader = pq.ParquetFile(pa.BufferReader(payload))
    meta = reader.metadata
    if (
        meta.num_rows > fixture.MAX_ROWS
        or sum(meta.row_group(i).total_byte_size for i in range(meta.num_row_groups)) > _MAX_LOOKUP_DECODED
    ):
        raise ValueError("Oversized court lookup")
    return reader.read(columns=["court_id", "short_name", "full_name"])


def build_candidate(
    dockets: Path,
    courts: Path,
    output: Path,
    *,
    batch_size: int = fixture.MAX_ROWS,
    generation: str = "local-unverified",
    scope: str = "sample",
    combined: bool = False,
) -> Path:
    """Expose dataset.json only after verifying the local generation and all parts."""
    if not 0 < batch_size <= fixture.MAX_ROWS:
        raise ValueError("Invalid batch size")
    if scope not in {"sample", "synthetic"} or not generation.strip():
        raise ValueError("Expected source generation and sample scope")
    before = (_stat_id(dockets.stat()), _stat_id(courts.stat()))
    # Hash and decode the very same bounded byte string. A subsequent
    # replacement at the source path can never change checkpoint labels.
    with courts.open("rb") as court_file:
        payload = court_file.read(_MAX_LOOKUP_BYTES + 1)
    if len(payload) > _MAX_LOOKUP_BYTES:
        raise ValueError("Oversized court lookup")
    digest = hashlib.sha256(payload).hexdigest()
    with dockets.open("rb") as stream:
        identity = {
            "format": "bankruptcy-score-v2",
            "generation": generation,
            "scope": scope,
            "inputs": {"dockets": hashlib.file_digest(stream, "sha256").hexdigest(), "courts": digest},
            "code": {
                Path(file).name: _sha(Path(file)) for file in (__file__, fixture.__file__, parquet_layout.__file__)
            },
            "duckdb": duckdb.__version__,
            "arrow": pa.__version__,
            "batch_size": batch_size,
            "position_token": fixture.POSITION_TOKEN,
            "scoring_labels": LABELS if combined else None,
        }
        folder = output.resolve() / hashlib.sha256(_json(identity)).hexdigest()
        if folder.is_symlink() or any(ch in str(folder) for ch in "*?[]"):
            raise ValueError("Unsafe output directory for Parquet glob")
        folder.mkdir(mode=0o700, parents=True, exist_ok=True)
        _seal(folder / "identity.json", _json(identity))
        lookup = _lookup(payload, digest)
        stream.seek(0)

        def check_inputs() -> None:
            if (_stat_id(dockets.stat()), _stat_id(courts.stat())) != before or _stat_id(
                os.fstat(stream.fileno())
            ) != before[0]:
                raise ValueError("Source changed during build")

        check_inputs()
        parts = _write_parts(stream, folder, lookup, digest, batch_size, check_inputs, combined)
        check_inputs()
    rows = sum(part["rows"] for part in parts)
    if {p.name for p in folder.glob("part-*.parquet")} != {part["file"] for part in parts}:
        raise ValueError("Unexpected Parquet files in candidate")
    dataset = _json(_dataset(folder, combined))
    _seal(
        folder / "manifest.json",
        _json(
            {"identity": identity, "rows": rows, "parts": parts, "dataset_sha256": hashlib.sha256(dataset).hexdigest()}
        ),
    )
    _seal(folder / "dataset.json", dataset)
    return folder / "dataset.json"


def _write_parts(
    stream: BinaryIO,
    folder: Path,
    lookup: pa.Table,
    digest: str,
    batch_size: int,
    check_inputs: Callable[[], None],
    combined: bool,
) -> list[dict]:
    parts = []
    source = pq.ParquetFile(stream)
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
            check_inputs()
            parts.append(_part(folder, i, batch, lookup, digest, combined))
    rows = sum(part["rows"] for part in parts)
    if not rows or rows != source.metadata.num_rows:
        raise ValueError("Incomplete or empty docket input")
    return parts


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("dockets", "courts", "output"):
        parser.add_argument(name, type=Path)
    parser.add_argument("--batch-size", type=int, default=fixture.MAX_ROWS)
    parser.add_argument("--generation", required=True, help="Selected source release ID or synthetic fixture version")
    parser.add_argument("--scope", required=True, choices=("sample", "synthetic"))
    parser.add_argument(
        "--combined", action="store_true", help="Mask generated Filed and Court labels and preserve explicit searches"
    )
    args = parser.parse_args()
    print(
        build_candidate(
            args.dockets,
            args.courts,
            args.output,
            batch_size=args.batch_size,
            generation=args.generation,
            scope=args.scope,
            combined=args.combined,
        )
    )
