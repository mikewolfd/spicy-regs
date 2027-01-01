"""Re-screen labor rows, sort on disk and verify every table before replacement."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from contextlib import ExitStack, closing
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import re
from tempfile import TemporaryDirectory

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from spicy_regs.dol_tables import FAMILY_TABLES, IDENTIFIERS, SCHEMES, TABLE_FAMILY
from spicy_regs.parquet_layout import BufferedParquetWriter, statistics_columns
from spicy_regs.transforms.dol_schemas import SCHEMAS
from spicy_regs.transforms.usda_parquet import verify_source_blocks_layout

# A case never shares a key with its additional locations. Registry rows remain
# distinct even when personal names have all been removed.
_IDENTITY = {
    "dol_osha_inspections": ("activity_nr",),
    "dol_osha_violations": ("activity_nr", "citation_id"),
    "dol_osha_sir": ("incident_key",),
    "dol_osha_ita_300a": ("year", "record_id"),
    "dol_osha_ita_cases": ("incident_key",),
    "dol_osha_state_plans": ("state",),
    "dol_osha_farm_rider": ("first_fiscal_year",),
    "dol_whd_enforcement": ("case_id",),
    "dol_whd_debarments": ("program", "registry_status", "source_sha256", "source_row"),
    "dol_legal_status_overlay": ("instrument_id", "effective_as_of", "recorded_at"),
    **{t: ("case_number", "fiscal_year") for t in FAMILY_TABLES["dol-oflc-labor"]},
    "dol_oflc_worksites": ("case_number", "fiscal_year", "worksite_number"),
    "dol_olms_persuaders": ("file_number", "form", "report_id"),
    "dol_olms_union_financials": ("file_number", "report_id"),
    "nlrb_case_members": ("case_number",),
    "nlrb_cases": ("lead_case_number",),
    "nlrb_elections": ("case_number", "unit_id", "tally_date", "tally_type"),
    "nlrb_gc_memos": ("memo_number", "memo_date"),
}
_IDS = {t: {col: SCHEMES[k][0] for (name, col), k in IDENTIFIERS.items() if name == t} for t in SCHEMAS}


def _key(table, item):
    parts = [item[k] for k in _IDENTITY[table]]
    if any(v is None or v == "" for v in parts):
        raise ValueError(f"{table}: missing key component")
    if table == "dol_olms_persuaders":
        # One report can disclose many entries. Hash only the screened public facts,
        # using integer cents so a Parquet round trip cannot change the key.
        entry = {
            field: int(value * 100) if isinstance(value, Decimal) else value
            for field, value in item.items()
            if field not in {"source_sha256", "source_row"}
        }
        payload = json.dumps(entry, sort_keys=True, separators=(",", ":")).encode()
        parts.append(hashlib.sha256(payload).hexdigest())
    elif table == "dol_legal_status_overlay":
        # Several geographically limited orders can take effect on the same day.
        scope = [item["court_or_authority_citation"], item["scope"]]
        parts.append(hashlib.sha256(json.dumps(scope).encode()).hexdigest())
    return ":".join(str(v).lower() for v in parts)


def public_row(table: str, row: Mapping) -> dict:
    """Reconstruct from validated values, ignoring caller cleanliness flags and unapproved fields."""
    from spicy_docs.sources import dol_oflc, dol_olms_nlrb as relations, dol_osha, dol_whd

    if table.startswith("dol_osha_"):
        item = getattr(dol_osha, "normalize_" + table.removeprefix("dol_osha_"))(row)
    elif table.startswith("dol_oflc_"):
        kind = "worksite" if table == "dol_oflc_worksites" else "case"
        item = dol_oflc.public_row(kind, row)
        if kind == "case" and table != "dol_oflc_" + item["program"]:
            raise ValueError("OFLC program and table disagree")
    elif table.startswith("dol_olms_"):
        item = relations.normalize_filing(row)
        if (item["form"] == "LM-2") != (table == "dol_olms_union_financials"):
            raise ValueError("OLMS form and table disagree")
    elif table.startswith("nlrb_"):
        if table == "nlrb_elections":
            item = relations.normalize_election(row)
        elif table == "nlrb_gc_memos":
            item = relations.normalize_memo(row)
        else:
            item = relations.normalize_case(row)
            if table == "nlrb_cases":
                if item["case_number"] != item["lead_case_number"] or type(row["lead_observed"]) is not bool:
                    raise ValueError("invalid lead docket")
                count = row.get("member_count")
                if type(count) is not int or count < 1:
                    raise ValueError("member_count must be a positive integer")
                item.update(member_count=count, lead_observed=row["lead_observed"])
    else:
        item = getattr(dol_whd, "normalize_" + table.removeprefix("dol_").removeprefix("whd_"))(row)
    digest, ordinal = row["source_sha256"], row["source_row"]
    if not re.fullmatch(r"sha256:[0-9a-f]{64}", digest) or type(ordinal) is not int or ordinal < 1:
        raise ValueError("invalid labor source coordinates")
    for field, pattern in _IDS[table].items():
        if not re.fullmatch(pattern, item[field]):
            raise ValueError(f"{table}: noncanonical {field}")
    item.update(source_sha256=digest, source_row=ordinal)
    item["row_key"] = _key(table, item)
    if table in {"dol_osha_sir", "dol_osha_ita_cases", "dol_osha_ita_300a"}:
        # Avoid a direct link back to the original injury narrative or a withheld small cell.
        item["source_row"] = None
    if table == "dol_whd_debarments" and not item["employer_name"]:
        item["row_key"] = hashlib.sha256(item["row_key"].encode()).hexdigest()
        item["source_row"] = None
    if item.keys() != set(SCHEMAS[table].names):
        raise ValueError(f"{table}: labor reader schema changed")
    return item


def _ordered_batches(path, schema):
    """DuckDB spills next to the staged file. Compare equal keys even across batch boundaries."""
    with closing(
        duckdb.connect(config={"memory_limit": "4GB", "threads": 2, "temp_directory": str(path.parent / "spill")})
    ) as con:
        result = con.execute("SELECT * FROM read_parquet(?) ORDER BY row_key, source_sha256, source_row", [str(path)])
        previous = None
        for batch in result.to_arrow_reader(batch_size=4096):
            data = pa.Table.from_batches([batch]).cast(schema)
            keys = data["row_key"].to_pylist()
            keep = []
            for index, key in enumerate(keys):
                if key == (keys[index - 1] if index else previous and previous["row_key"]):
                    # The first occurrence wins deterministically only when all public facts agree.
                    left = data.slice(index - 1, 1).to_pylist()[0] if index else previous
                    right = data.slice(index, 1).to_pylist()[0]
                    assert left is not None
                    if any(left[c] != right[c] for c in schema.names if c not in {"source_sha256", "source_row"}):
                        raise ValueError(f"{path.stem}: conflicting duplicate labor record")
                    continue
                keep.append(index)
            previous = data.slice(len(keys) - 1, 1).to_pylist()[0]
            if keep:
                yield data if len(keep) == len(keys) else data.take(keep)


def _finish(table, incoming, destination):
    schema = SCHEMAS[table]
    with BufferedParquetWriter(
        destination,
        schema,
        compression="zstd",
        max_bytes=120_000,
        write_statistics=statistics_columns(schema, required=("row_key",)),
    ) as writer:
        for batch in _ordered_batches(incoming, schema):
            writer.write_table(batch)
    layout = verify_source_blocks_layout(destination, "row_key")
    if not layout["rows"]:
        raise ValueError(f"{table}: empty selection cannot establish labor coverage")


def _consolidated(members):
    from spicy_docs.sources.dol_olms_nlrb import consolidate_cases

    with members.open("rb") as stream:
        digest = "sha256:" + hashlib.file_digest(stream, "sha256").hexdigest()
    rows = (row for batch in pq.ParquetFile(members).iter_batches(batch_size=4096) for row in batch.to_pylist())
    for ordinal, row in enumerate(consolidate_cases(rows), 1):
        yield "nlrb_cases", {**row, "source_sha256": digest, "source_row": ordinal}


def _stage(names, rows, scratch):
    # Reconciliation interleaves OFLC cases and locations. Keep a small independent buffer per table.
    buffers = {t: [] for t in names}
    with ExitStack() as stack:
        writers = {
            t: stack.enter_context(pq.ParquetWriter(scratch / f"{t}.parquet", SCHEMAS[t], compression="zstd"))
            for t in names
        }

        def flush(name):
            if buffers[name]:
                writers[name].write_table(pa.Table.from_pylist(buffers[name], schema=SCHEMAS[name]))
                buffers[name].clear()

        for table, raw in rows:
            if table not in buffers:
                raise ValueError("unexpected table in labor family")
            buffers[table].append(public_row(table, raw))
            if len(buffers[table]) >= 4096:
                flush(table)
        for name in names:
            flush(name)
    for table in names:
        incoming = scratch / f"{table}.parquet"
        _finish(table, incoming, scratch / "verified" / incoming.name)
        incoming.unlink()


def build_dol(family: str, rows: Iterable[tuple[str, Mapping]], output_dir: Path) -> tuple[Path, ...]:
    """An exhausted source and a verified layout are prerequisites for replacing any table."""
    tables = FAMILY_TABLES[family]
    output_dir.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=output_dir) as directory:
        scratch = Path(directory)
        verified = scratch / "verified"
        verified.mkdir()
        _stage(tuple(t for t in tables if t != "nlrb_cases"), rows, scratch)
        if TABLE_FAMILY["nlrb_cases"] == family:
            _stage(("nlrb_cases",), _consolidated(verified / "nlrb_case_members.parquet"), scratch)
        paths = tuple(output_dir / f"{name}.parquet" for name in tables)
        for path in paths:
            (verified / path.name).replace(path)
        return paths
