"""Build candidate federal actions on state programs from pinned, native inputs.

Based on Eugene Kim's civictechdc/spicy-regs #230 (b866f5bfa, MIT). Rebuild
from the selected pair of inputs, including corrected and removed records.
Never carry results across body changes or fetch a missing rendition.
"""

from __future__ import annotations

import hashlib
from datetime import date
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from spicy_regs.ontology.federal_register import record_id
from spicy_regs.parquet_rows import write_rows
from spicy_regs.transforms.build_federal_register_bodies import SCHEMA as BODY_SCHEMA
from spicy_regs.transforms.state_programs import (
    CITATION_STATES,
    PROGRAM_PARTS,
    PROSE_DATE_PROGRAMS,
    effective_date,
    extract_citations,
    program_for,
    states_in_title,
)

TABLE = "state_program_approvals"
FAMILY = "state-program-approvals"
INPUTS = ("federal_register.parquet", "federal_register_document_bodies.parquet")
OUTPUT = TABLE + ".parquet"
SCHEMA = pa.schema(
    [
        ("document_number", pa.string()),
        ("publication_date", pa.date32()),
        ("jurisdiction", pa.string()),
        ("source_record_id", pa.string()),
        ("source_sha256", pa.string()),
        ("document_type", pa.string()),
        ("action", pa.string()),
        ("title", pa.string()),
        ("html_url", pa.string()),
        ("program", pa.string()),
        ("cfr_title", pa.int64()),
        ("cfr_part", pa.string()),
        ("cfr_position", pa.int32()),
        ("docket_ids", pa.list_(pa.string())),
        ("citation_status", pa.string()),
        ("state_citations", pa.list_(pa.string())),
        ("state_effective_date", pa.date32()),
        ("body_sha256", pa.string()),
        ("text_sha256", pa.string()),
        ("body_failure_reason", pa.string()),
    ]
)

_DatedKey = tuple[str, date]


def _candidates(path: Path) -> dict[_DatedKey, list[dict]]:
    """Project narrow rule metadata in batches. Keep only the selected state rows."""
    selected: dict[_DatedKey, list[dict]] = {}
    with duckdb.connect(config={"threads": 2}) as con:
        batches = con.execute(
            """
            SELECT document_number, CAST(publication_date AS VARCHAR) AS publication_date,
                   source_sha256, document_type, action, title, html_url, cfr_references, docket_ids
            FROM read_parquet(?)
            WHERE document_type IN ('Rule', 'Proposed Rule')
              AND list_has_any(list_transform(cfr_references, ref -> ref.title), ?)
            """,
            [str(path), sorted({title for title, part in PROGRAM_PARTS})],
        ).to_arrow_reader(4096)
        for batch in batches:
            for doc in batch.to_pylist():
                match = program_for(doc.pop("cfr_references"))
                if not match or not (states := states_in_title(doc["title"])):
                    continue
                program, title, part, position = match
                doc["source_record_id"] = record_id(doc)
                doc["publication_date"] = date.fromisoformat(doc["publication_date"])
                key = (doc["document_number"], doc["publication_date"])
                if key in selected:
                    raise ValueError(f"Repeated dated Federal Register candidate: {key!r}")
                selected[key] = [
                    {
                        **doc,
                        "jurisdiction": state,
                        "program": program,
                        "cfr_title": title,
                        "cfr_part": part,
                        "cfr_position": position,
                        "citation_status": "body_not_held" if state in CITATION_STATES else "unsupported_jurisdiction",
                    }
                    for state in states
                ]
    return selected


def _attach(rows: list[dict], body: dict) -> None:
    """Attach a single dated body without attributing a shared date to every state."""
    doc = rows[0]
    if any(body[field] != doc[field] for field in ("source_record_id", "document_type")):
        raise ValueError(f"Body identity or type differs for {doc['source_record_id']}")
    status, text = body["body_status"], body["body_text"]
    if status == "acquired":
        if not text or not text.strip() or not body["body_sha256"] or not body["text_sha256"]:
            raise ValueError(f"Incomplete acquired body for {doc['source_record_id']}")
        if "sha256:" + hashlib.sha256(text.encode("utf-8")).hexdigest() != body["text_sha256"]:
            raise ValueError(f"Text digest mismatch for {doc['source_record_id']}")
    elif status not in ("missing_locator", "refused") or not body["body_failure_reason"] or text is not None:
        raise ValueError(f"Invalid body outcome for {doc['source_record_id']}")
    for row in rows:
        if row["jurisdiction"] not in CITATION_STATES:
            continue
        if status != "acquired":
            row.update(citation_status=status, body_failure_reason=body["body_failure_reason"])
            continue
        row.update(
            citation_status="parsed",
            state_citations=extract_citations(row["jurisdiction"], text),
            body_sha256=body["body_sha256"],
            text_sha256=body["text_sha256"],
        )
        if len(rows) == 1 and row["program"] in PROSE_DATE_PROGRAMS:
            row["state_effective_date"] = effective_date(text, row["publication_date"])


def _attach_retained_bodies(path: Path, selected: dict[_DatedKey, list[dict]]) -> None:
    """Read large text columns only in groups containing a supported, dated candidate."""
    wanted = {key for key, rows in selected.items() if any(r["jurisdiction"] in CITATION_STATES for r in rows)}
    seen = set()
    columns = [
        "source_record_id",
        "document_type",
        "body_status",
        "body_failure_reason",
        "body_sha256",
        "text_sha256",
        "body_text",
    ]
    key_columns = ["document_number", "publication_date"]
    with pq.ParquetFile(path) as bodies:
        # A legacy string date would miss every DATE key and falsely indicate no coverage.
        schema = bodies.schema_arrow
        for field in key_columns + columns:
            if field not in schema.names or schema.field(field).type != BODY_SCHEMA.field(field).type:
                raise ValueError(f"Incompatible {path.name} field: {field}")
        if not wanted:
            return
        for group in range(bodies.num_row_groups):
            keys = bodies.read_row_group(group, columns=key_columns)
            matches = [
                (i, key)
                for i, key in enumerate(zip(keys[0].to_pylist(), keys[1].to_pylist(), strict=True))
                if key in wanted
            ]
            if not matches:
                continue
            payloads = bodies.read_row_group(group, columns=columns)
            for i, key in matches:
                if key in seen:
                    raise ValueError(f"Repeated dated Federal Register body: {key!r}")
                seen.add(key)
                _attach(selected[key], payloads.slice(i, 1).to_pylist()[0])


def build_state_program_approvals(output_dir: Path) -> Path:
    """Replace the local table atomically after both required inputs succeed."""
    register, bodies = (output_dir / name for name in INPUTS)
    for path in (register, bodies):
        if not path.is_file():
            raise FileNotFoundError(path)
    selected = _candidates(register)
    _attach_retained_bodies(bodies, selected)
    rows = [row for group in selected.values() for row in group]
    rows.sort(key=lambda r: (r["jurisdiction"], -r["publication_date"].toordinal(), r["document_number"]))
    return write_rows(rows, output_dir / OUTPUT, SCHEMA)
