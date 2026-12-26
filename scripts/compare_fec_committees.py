#!/usr/bin/env python3
"""Compare two pinned local committee directories and their declared links.

Run python scripts/compare_fec_committees.py manifest.json --report audit.json
[--since YYYY-MM-DD]. Use the fork run's actual min_last_file_date for --since.
Each entry in the manifest names a table, for example
{"fork": {"rows": 42, "files": [{"path": "fork.parquet", "sha256": "..."}]}}.
Include "upstream", the child tables in table_joins.JOINS and "entity_identifiers".
A table with several committee columns is reported once per column, as "table.column".
List all parts of partitioned tables. The directory comparison still runs when a
related table is unavailable, but an incomplete or different result exits 1.
The bulk master provides per-cycle context. It cannot establish the API's
response at the time either job ran.
"""

from __future__ import annotations

import argparse
from collections import Counter
from datetime import date
import hashlib
import json
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq

from spicy_regs import table_joins
from spicy_regs.ddk_bridge import CROSS_CATALOG_LINKS
from spicy_regs.transforms.fec_identity_context_fields import REGISTRY, normalize_record, subject_schema

TABLE = "fec_committees"
SUBJECT = subject_schema(TABLE)
TEXT = pa.schema([(field, pa.string()) for field in REGISTRY[TABLE]["input_fields"]])
SIDES = ("fork", "upstream")
JOINS = tuple(join for join in table_joins.JOINS if join.parent == TABLE)
(PEER,) = (link for link in CROSS_CATALOG_LINKS if link.source_table == TABLE)
IDENTIFIERS = PEER.target_dataset.replace("-", "_")
_LINKS_PER_CHILD = Counter(join.child for join in JOINS)


def link_name(join) -> str:
    """The child table, plus the column when that table links to committees more than once."""
    return join.child if _LINKS_PER_CHILD[join.child] == 1 else f"{join.child}.{join.child_columns[0]}"


def _verify(entry: dict, base: Path) -> list[str]:
    paths = []
    rows = 0
    seen = set()
    schema = None
    for item in entry["files"]:
        path = (base / item["path"]).resolve(strict=True)
        with path.open("rb") as file:
            digest = hashlib.file_digest(file, "sha256").hexdigest()
        if digest != item["sha256"].removeprefix("sha256:") or digest in seen:
            raise ValueError(f"Wrong or repeated file digest for {path}")
        seen.add(digest)
        metadata = pq.read_metadata(path)
        # Arrow otherwise fills fields missing in later parts with nulls.
        if schema is None:
            schema = metadata.schema.to_arrow_schema()
        elif schema != metadata.schema.to_arrow_schema():
            raise ValueError(f"Inconsistent part schema for {path}")
        rows += metadata.num_rows
        paths.append(str(path))
    if not paths or rows != entry["rows"]:
        raise ValueError(f"Incomplete selection: expected {entry['rows']} rows, found {rows}")
    return paths


def _directory(path: str) -> tuple[pa.Table, dict]:
    """Use the producer's conversions, refusing lossy parse errors before comparing nulls."""
    with pq.ParquetFile(path) as source:
        if source.schema_arrow == SUBJECT:
            return source.read(), {"format": "native"}
        if source.schema_arrow != TEXT:
            raise ValueError(f"{path}: unexpected committee schema {source.schema_arrow}")
        counts = Counter()
        batches = []
        for batch in source.iter_batches(batch_size=8192):
            rows = []
            for row in batch.to_pylist():
                mapped = normalize_record(TABLE, row)
                for field, issues in mapped["conversion_diagnostics"].items():
                    for issue in issues:
                        if issue["reason"] != "invalid_candidate_identifier_preserved":
                            raise ValueError(f"{row['committee_id']} {field}: {issue['reason']}")
                        counts[issue["reason"]] += 1
                for name in REGISTRY[TABLE]["native_scalars"]:
                    if row[name] == "":
                        raise ValueError(f"{row['committee_id']} {name}: empty date")
                for raw, (name, _) in REGISTRY[TABLE]["native_lists"].items():
                    if mapped[name] is None:
                        counts[name + ("_sql_null" if row[raw] is None else "_json_null")] += 1
                rows.append(mapped)
            batches.append(pa.RecordBatch.from_pylist(rows, schema=SUBJECT))
        return pa.Table.from_batches(batches, schema=SUBJECT), {"format": "text", **counts}


def _rows(con, sql, params=()):
    result = con.execute(sql, params)
    columns = [field[0] for field in result.description]
    return [dict(zip(columns, row, strict=True)) for row in result.fetchall()]


def _coverage(con, side, since):
    # Include Unicode separators and whitespace controls beyond the join rule's space, tab, CR and LF.
    value = r"regexp_replace(committee_id, '[\p{Z}\v\f\x1c-\x1f\x85]', ' ', 'g')"
    nonempty = table_joins.key_expression(value, "nonempty")
    (coverage,) = _rows(
        con,
        f"""
        SELECT count(*) AS rows, count(DISTINCT committee_id) AS ids,
               count(*) FILTER (WHERE {nonempty} IS NULL) AS blank,
               min(first_file_date) AS first_filing, max(last_file_date) AS latest_filing,
               count(*) FILTER (WHERE last_file_date IS NULL) AS undated,
               count(*) FILTER (WHERE last_file_date >= ?) AS in_window
          FROM {side}
    """,
        [since],
    )
    if not coverage["rows"] or coverage["rows"] != coverage["ids"] or coverage["blank"]:
        raise ValueError(f"{side}: expected nonempty, unique committee IDs: {coverage}")
    if since is None:
        del coverage["in_window"]
    return coverage


def _differences(con, since):
    predicate = " OR ".join(f"f.{field} IS DISTINCT FROM u.{field}" for field in SUBJECT.names)
    rows = _rows(
        con,
        f"""
        SELECT committee_id, f AS fork, u AS upstream
          FROM fork f FULL OUTER JOIN upstream u USING (committee_id)
         WHERE {predicate} ORDER BY committee_id
    """,
    )
    counts = Counter(dict.fromkeys(SUBJECT.names, 0))
    changed, only = [], {side: [] for side in SIDES}
    for pair in rows:
        f, u = pair["fork"], pair["upstream"]
        if not f or not f["committee_id"]:
            only["upstream"].append(u)
        elif not u or not u["committee_id"]:
            only["fork"].append(f)
        else:
            fields = [name for name in SUBJECT.names if f[name] != u[name]]
            counts.update(fields)
            detail: dict = {"committee_id": pair["committee_id"], "fields": fields}
            for side in SIDES:
                row = pair[side]
                detail[side] = {k: row[k] for k in ("cycles", "first_file_date", "last_file_date", *fields)}
                if since is not None:
                    last = row["last_file_date"]
                    detail[side]["in_window"] = None if last is None else last >= since
            changed.append(detail)
    return {"changed": changed, "different_by_field": dict(counts), "only": only}


def _history(con, details):
    """Keep mismatched or absent cycles visible. Never substitute a different cycle."""
    (stats,) = _rows(
        con,
        """
        SELECT count(*) AS rows, count(DISTINCT (committee_id, cycle)) AS keys,
               count(*) FILTER (WHERE committee_id IS NULL OR cycle IS NULL
                                   OR cycle < 1980 OR cycle % 2 <> 0) AS missing_key,
               min(cycle) AS first_cycle, max(cycle) AS last_cycle FROM fec_committee_history
    """,
    )
    if stats["rows"] != stats["keys"] or stats["missing_key"]:
        raise ValueError("Invalid committee history identity (committee_id, cycle)")
    for side in SIDES:
        (stats[side],) = _rows(
            con,
            f"""
            SELECT count(*) AS listed_cycles, count(h.committee_id) AS matched_cycles,
                   count(*) FILTER (WHERE d.cycle IS NULL) AS null_elements
              FROM (SELECT committee_id, unnest(cycles) AS cycle FROM {side}) d
              LEFT JOIN fec_committee_history h USING (committee_id, cycle)
        """,
        )
    ids = [r["committee_id"] for r in details["changed"]]
    ids.extend(r["committee_id"] for rows in details["only"].values() for r in rows)
    stats["disputed"] = _rows(
        con,
        """
        WITH directory AS (
            SELECT committee_id, f.committee_id IS NULL OR u.committee_id IS NULL AS one_side_only,
                   list_max(f.cycles) AS fork_cycle, list_max(u.cycles) AS upstream_cycle
              FROM fork f FULL JOIN upstream u USING (committee_id)
             WHERE committee_id IN (SELECT unnest(?::VARCHAR[]))
        )
        SELECT d.*, h.cycle AS matched_cycle, h.organization_type, h.candidate_id
          FROM directory d LEFT JOIN fec_committee_history h
            ON h.committee_id = d.committee_id
           AND h.cycle = coalesce(d.fork_cycle, d.upstream_cycle)
           AND (d.one_side_only OR d.fork_cycle = d.upstream_cycle)
         ORDER BY d.committee_id
    """,
        [ids],
    )
    return stats


def _keys(con, table, column, transform=(), filters=()):
    (rule,) = transform or ("identity",)
    expr = table_joins.key_expression(f'"{column}"', rule)
    where = " AND ".join(f'"{field}" = ?' for field, _ in filters) or "true"
    result = con.execute(
        f'SELECT {expr}, count(*) FROM "{table}" WHERE {where} GROUP BY 1', [value for _, value in filters]
    )
    return Counter(dict(result.fetchall()))


def _matches(child, parent):
    nulls = child.get(None, 0)
    keys = child.keys() - {None}
    missing = keys - parent.keys()
    duplicate = {key for key in keys - missing if parent[key] != 1}
    return {
        "rows": child.total(),
        "nulls": nulls,
        "keys": len(keys),
        "missing": len(missing),
        "unmatched_rows": sum(child[key] for key in missing),
        "missing_examples": sorted(missing)[:3],
        "ambiguous": len(duplicate),
    }


def _valid_id(value):
    return isinstance(value, str) and bool(value.strip())


def _link_failed(link):
    """Even a partial link needs at least one unambiguous match on each side."""
    if link.get("invalid_target_keys"):
        return True
    for side in SIDES:
        stats = link[side]
        if stats["ambiguous"] or stats["missing"] == stats["keys"] or (link["required"] and stats["missing"]):
            return True
    return False


def _links(con, present):
    """Test actual resolution changes by key, including filtered and normalized joins."""
    results = {}
    for join in JOINS:
        if join.child not in present:
            continue
        (column,) = join.child_columns
        (target,) = join.parent_columns
        child = _keys(con, join.child, column, join.child_transforms, join.child_filter)
        # Both profile producers also require an ID for each committee.
        identity = column in REGISTRY.get(join.child, {}).get("identity_fields", ())
        profile = join.child in {"fec_financial_profiles", "fec_committee_relationship_profiles"}
        if (identity or profile) and not all(map(_valid_id, child)):
            raise ValueError(f"Invalid {join.child} identity: missing or invalid {column}")
        parents = {s: _keys(con, s, target, join.parent_transforms) for s in SIDES}
        entry = {s: _matches(child, parents[s]) for s in SIDES}
        entry["lost"] = sorted((parents["fork"].keys() - parents["upstream"].keys()) & child.keys())
        entry["gained"] = sorted((parents["upstream"].keys() - parents["fork"].keys()) & child.keys())
        entry["required"] = join.kind == "complete"
        results[link_name(join)] = entry
    if IDENTIFIERS in present:
        filters = [(f["field"], f["equals"]) for f in (PEER.target_when or {})["all"]]
        parent = _keys(con, IDENTIFIERS, PEER.target_column, filters=filters)
        children = {s: _keys(con, s, PEER.source_column) for s in SIDES}
        entry = {s: _matches(children[s], parent) for s in SIDES}
        entry["newly_unmatched"] = sorted(children["upstream"].keys() - children["fork"].keys() - parent.keys())
        entry["required"] = False
        target_keys = sum(map(_valid_id, parent))
        if target_keys != len(parent):
            entry["invalid_target_keys"] = len(parent) - target_keys
        if _link_failed(entry):
            # Distinguish absent FEC targets from populated but disjoint IDs.
            entry["target_keys"] = target_keys
        results[IDENTIFIERS] = entry
    return results


def compare(manifest: dict, *, base: Path = Path("."), since: date | None = None) -> dict:
    required = {join.child for join in JOINS} | {IDENTIFIERS}
    with duckdb.connect(config={"threads": 2}) as con:
        coverage = {}
        for side in SIDES:
            (path,) = _verify(manifest[side], base)
            data, parsing = _directory(path)
            con.register(side, data)
            coverage[side] = {**_coverage(con, side, since), **parsing}
        details = _differences(con, since)
        shared = coverage["fork"]["ids"] - len(details["only"]["fork"])
        if since is not None:
            (window,) = _rows(
                con,
                """
                SELECT count(*) AS shared, count(*) FILTER (WHERE f IS NOT DISTINCT FROM u) AS identical
                FROM fork f JOIN upstream u USING (committee_id)
                WHERE f.last_file_date >= ? AND u.last_file_date >= ?
            """,
                [since, since],
            )
            details["window"] = window
        present = required.intersection(manifest)
        for table in sorted(present):
            paths = _verify(manifest[table], base)
            # Arrow takes a literal file list. DuckDB expands glob characters even in verified paths.
            dataset = ds.dataset(paths, format="parquet")
            if table == "fec_committee_history" and not pa.types.is_integer(dataset.schema.field("cycle").type):
                raise ValueError("Invalid committee history identity: cycle must be an integer")
            con.register(table, dataset)
        links = _links(con, present)
        history = _history(con, details) if "fec_committee_history" in present else None
    return {
        "inputs": manifest,
        "since": since,
        "coverage": coverage,
        "shared": shared,
        "identical": shared - len(details["changed"]),
        **details,
        "history": history,
        "links": links,
        "missing_links": sorted(required - present),
        "failed_links": sorted(name for name, link in links.items() if _link_failed(link)),
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("manifest", type=Path)
    parser.add_argument("--report", type=Path, required=True)
    parser.add_argument("--since", type=date.fromisoformat)
    args = parser.parse_args(argv)
    try:
        manifest = json.loads(args.manifest.read_text())
        inputs = {args.manifest.resolve()} | {
            (args.manifest.parent / f["path"]).resolve() for entry in manifest.values() for f in entry["files"]
        }
        if args.report.resolve() in inputs or (
            args.report.exists() and any(args.report.samefile(source) for source in inputs)
        ):
            parser.error("report would overwrite an input")
        report = compare(manifest, base=args.manifest.parent, since=args.since)
    except (ValueError, KeyError, OSError, duckdb.Error) as exc:
        parser.error(str(exc))
    args.report.write_text(json.dumps(report, default=str, indent=2) + "\n")
    return int(
        bool(report["changed"] or any(report["only"].values()) or report["missing_links"] or report["failed_links"])
    )


if __name__ == "__main__":
    raise SystemExit(main())
