"""Local docket audit only. Verify frozen A (display), D (Filed) and F (Court) samples.

The caller pins the release and digests of both typed inputs and all three
existing views in advance. These digests identify samples, not the full release.
Only the private key file contains record-level offsets and source facts.
"""

from __future__ import annotations

import hashlib
import json
from collections import Counter
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from spicy_regs import bankruptcy_search_fixture as fixture
from spicy_regs.bankruptcy_search_candidate import _json, _seal, _sha

_INPUTS = ("dockets", "courts", "A", "D", "F")
_MAX_BYTES = 64 << 20
_EVIDENCE_COLUMNS = ["cl_docket_id", "blocked", "date_filed", "date_terminated", "date_blocked"]


def _load(path: Path, expected: str) -> pa.Table:
    # Decode the same bytes we checked. Restrict both the file and the decoded sample.
    with path.open("rb") as stream:
        data = stream.read(_MAX_BYTES + 1)
    if len(data) > _MAX_BYTES or hashlib.sha256(data).hexdigest() != expected:
        raise ValueError("Oversized or changed sample")
    reader = pq.ParquetFile(pa.BufferReader(data))
    meta = reader.metadata
    if (
        meta.num_rows > fixture.MAX_ROWS
        or sum(meta.row_group(i).total_byte_size for i in range(meta.num_row_groups)) > _MAX_BYTES
    ):
        raise ValueError("Unbounded Parquet sample")
    table = reader.read()
    if table.nbytes > _MAX_BYTES:
        raise ValueError("Oversized decoded sample")
    return table


def _spans(row: dict) -> list[dict]:
    # paired() carries producer markers through HTML and whitespace cleaning.
    # Never locate a label by looking for "Filed" or "Court" in display text.
    spans = []
    for label, prefix in (("Filed", "score_"), ("Court", "court_")):
        for field in ("body", "summary"):
            text, marked = row[field], row[prefix + field]
            if marked == text:
                continue
            start = marked.index(fixture.POSITION_TOKEN)
            end = start + len(label)
            if marked[:start] + label + marked[end:] != text:
                raise ValueError("Unexplained display or scoring difference")
            byte_start = len(text[:start].encode())
            spans.append(
                dict(
                    field=field,
                    label=label,
                    start=start,
                    end=end,
                    byte_start=byte_start,
                    byte_end=byte_start + len(label.encode()),
                )
            )
    return spans


def export_evidence(paths: dict[str, Path], expected: dict[str, str], output: Path, *, release: str) -> Path:
    """Re-render and compare all sample fields before writing any evidence.

    The private rows file uses half-open Python character and UTF-8 byte offsets.
    Require the receipt and verify its rows_sha256 before using that file.
    """
    if not release.strip() or set(paths) != set(_INPUTS) or set(expected) != set(_INPUTS):
        raise ValueError("Pin the source release and every sample")
    dockets = _load(paths["dockets"], expected["dockets"])
    # Validate before DuckDB can implicitly coerce strings into typed facts.
    for field in _EVIDENCE_COLUMNS:
        i = dockets.schema.get_field_index(field)
        if i < 0 or dockets.schema.field(i).type != fixture.DOCKET_SCHEMA.field(field).type:
            raise ValueError(f"Expected typed docket column {field}")
    courts = _load(paths["courts"], expected["courts"])
    paired = fixture.paired(dockets, courts, position_token=True)
    public = paired.select(fixture.SCHEMA.names)
    for arm, prefix in (("A", ""), ("D", "score_"), ("F", "court_")):
        view = public
        if prefix:
            for field in ("body", "summary"):
                view = view.append_column("score_" + field, paired[prefix + field])
        if not view.equals(_load(paths[arm], expected[arm])):
            raise ValueError(f"Sample {arm} differs from the producer rendering")

    fields = {field: {"nonempty": 0, "null": 0, "empty": 0} for field in ("title", "body", "summary")}
    counts: Counter[str] = Counter()
    blocked: Counter[str] = Counter()
    rows = bytearray()
    keys = []
    facts = dockets.select(_EVIDENCE_COLUMNS).to_pylist()
    for row, raw in zip(paired.to_pylist(), facts, strict=True):
        if row["member_key"] != raw.pop("cl_docket_id").strip(" "):
            raise ValueError("Docket key order changed")
        for field, coverage in fields.items():
            value = row[field]
            coverage["null" if value is None else "nonempty" if value else "empty"] += 1
        spans = _spans(row)
        counts.update(f"{s['field']}.{s['label']}" for s in spans)
        blocked[json.dumps(raw["blocked"])] += 1
        keys.append([row["source_id"], row["member_key"]])
        entry = dict(
            source_id=row["source_id"],
            member_key=row["member_key"],
            document_date=row["document_date"],
            spans=spans,
            **raw,
        )
        rows.extend((json.dumps(entry, sort_keys=True, default=str, separators=(",", ":")) + "\n").encode())

    receipt = {
        "format": "bankruptcy-label-evidence-v1",
        "scope": "sample",
        "release": release,
        "source_id": fixture.SOURCE_ID,
        "inputs": expected,
        "renderer_sha256": _sha(Path(fixture.__file__)),
        "exporter_sha256": _sha(Path(__file__)),
        "population_sha256": hashlib.sha256(json.dumps(sorted(keys), separators=(",", ":")).encode()).hexdigest(),
        "rows": len(keys),
        "rows_sha256": hashlib.sha256(rows).hexdigest(),
        "fields": fields,
        "labels": dict(counts),
        "blocked": dict(blocked),
    }
    output.mkdir(mode=0o700, exist_ok=True)
    _seal(output / "rows.jsonl", bytes(rows))
    _seal(output / "receipt.json", _json(receipt))
    return output / "receipt.json"
