"""Check live SpicyGov equality lookups against DuckDB on the published source columns.

Only the sample values and expected counts for immutable inputs can be reused. Every
run exercises the viewer serially, with the active catalog digest and release binding.
"""

import argparse
from collections import defaultdict
from datetime import date, timedelta
from hashlib import sha256
from importlib import import_module
import json
import os
from pathlib import Path
import re
import time

import duckdb
import httpx

from spicy_regs.duckdb_settings import load_public_http

VIEWER = "https://ddk.spicygov.ai/api/"
AGENT = "SpicyGov-lookup-survey/1"
MIN_BYTES = 64_000_000
MAX_SECONDS = 8
PAGE_SIZE = 5
ABSENT = {"string": "4812209x", "date": "2099-12-31", "integer": 48122091}


def selected_release(snapshot):
    (release,) = [r for r in snapshot["catalog"]["releases"] if r["id"] == snapshot["activeReleaseId"]]
    return release


def bindings(snapshot):
    """Use the pinned DDK bridge's release selection and column disclosure rules."""
    catalog = snapshot["catalog"]
    release = selected_release(snapshot)
    member = {"title": snapshot["title"], **snapshot["identity"]}
    datasets = import_module("ddk.federation")._datasets
    return {n["alias"]: (n, grants) for n, grants in datasets("spicygov", member, catalog, release)}


def discover(snapshot, nodes):
    """Include both directions, including SpicyGov endpoints of cross-catalog links."""
    keys = defaultdict(set)
    for link in snapshot["catalog"]["relationships"] + snapshot["federation"]["links"]:
        if link.get("match", "equal") != "equal":
            continue
        for side in ("source", "target"):
            end = link[side]
            if "catalog" in end or end.get("pin", {}).get("registration", "spicygov") != "spicygov":
                continue
            alias = end["dataset"]
            node, grants = nodes[alias]
            size = node.get("byteSize") or sum(m["byteSize"] for m in node["members"])
            if size < MIN_BYTES:
                continue
            paths = end["paths"]
            if not paths or any(len(path) != 1 or "field" not in path[0] for path in paths):
                raise ValueError(f"{alias}: unsupported link fields")
            cols = tuple(path[0]["field"] for path in paths)
            if any(grants.get(c) not in ABSENT for c in cols):
                raise ValueError(f"{alias}.{cols}: unsupported or undisclosed key")
            keys[alias].add(cols)
    return {alias: sorted(keys[alias]) for alias in sorted(keys)}


def identifier(name):
    return '"' + name.replace('"', '""') + '"'


def sample(db, cols, grants):
    """Bound frequency selection, then count both selected keys over every source row."""
    fields = [identifier(c) for c in cols]
    select = ", ".join(fields)
    present = " AND ".join(f"NULLIF(trim(CAST({f} AS VARCHAR)), '') IS NOT NULL" for f in fields)
    real = db.execute(f"""
        SELECT {select} FROM (SELECT {select} FROM source_keys WHERE {present} LIMIT 65536)
        GROUP BY ALL ORDER BY count(*) DESC, {select} LIMIT 1
    """).fetchone()
    if real is None:
        raise ValueError(f"No populated key for {cols}")
    absent = [ABSENT[grants[c]] for c in cols]
    match = " AND ".join(f"{f} = ?" for f in fields)
    total, collisions = db.execute(
        f"SELECT count(*) FILTER ({match}), count(*) FILTER ({match}) FROM source_keys", [*real, *absent]
    ).fetchone()
    if not total or collisions:
        raise ValueError(f"Cannot establish real and absent samples for {cols}")

    def encode(values):
        return [{"$number": str(v)} if grants[c] == "integer" else str(v) for c, v in zip(cols, values, strict=True)]

    return encode(real), total, encode(absent)


def samples(db, node, grants, keys, cache_dir, row_count):
    members = node.get("members") or [{k: node[k] for k in ("location", "sha256", "byteSize")}]
    urls = [m.get("path") or m["location"] for m in members]
    if node.get("sourceMode") == "live_external" or any(
        not re.fullmatch(r"https://data\.spicygov\.ai/generations/[\w./=-]+\.parquet", url)
        or ".." in url
        or not re.fullmatch("[0-9a-f]{64}", member["sha256"])
        for url, member in zip(urls, members, strict=True)
    ):
        raise ValueError("Expected pinned SpicyGov generation files")
    columns = sorted({c for key in keys for c in key})
    pins = [node["alias"], members, row_count, keys, [grants[c] for c in columns], ABSENT]
    digest = sha256(json.dumps(pins, sort_keys=True).encode()).hexdigest()
    path = cache_dir / (sha256(node["alias"].encode()).hexdigest() + ".json")
    if path.exists():
        cached = json.loads(path.read_text())
        if cached["digest"] == digest:
            return cached["records"]
    projection = ", ".join(map(identifier, columns))
    db.execute(
        f"CREATE OR REPLACE TEMP TABLE source_keys AS SELECT {projection} FROM read_parquet(?, hive_partitioning=false)",
        [urls],
    )
    if db.execute("SELECT count(*) FROM source_keys").fetchone()[0] != row_count:
        raise ValueError("Source row count differs from the selected representation")
    records = [sample(db, key, grants) for key in keys]
    path.write_text(json.dumps({"digest": digest, "records": records}))
    return records


def normal(value):
    if isinstance(value, dict):
        if value.get("type") == "date":
            return (date(1970, 1, 1) + timedelta(days=int(value["days"]["$number"]))).isoformat()
        return str(value["$number"])
    return str(value)


def check_page(body, request, count, indexed, seconds):
    errors = []
    if seconds > MAX_SECONDS:
        errors.append("over 8 seconds")
    if body.get("status") != "ok":
        errors.append(body.get("error", {}).get("code") or "lookup did not succeed")
        return errors
    path = body.get("readEvidence", {}).get("details", {}).get("accessPath")
    if path not in ("scan", "key-index") or (indexed and path != "key-index"):
        errors.append("missing or unexpected access path")
    if any(
        body.get("binding", {}).get(k) != request[k]
        for k in ("datasetId", "versionId", "representationId", "releaseId")
    ):
        errors.append("binding changed")
    offset = request.get("offset", 0)
    size = min(count - offset, request["limit"])
    more = offset + size < count
    # A non-final page reports a lower bound of one row beyond the page.
    if (
        body.get("returned") != size
        or len(body["rows"]) != size
        or body.get("hasMore") != more
        or body.get("continuation") != ("more" if more else "complete")
        or bool(body.get("nextCursor")) != more
        or body.get("total") != min(count, offset + size + 1)
    ):
        errors.append("row count or continuation differs from DuckDB")
    if any(normal(row[f["column"]]) != normal(f["value"]) for row in body["rows"] for f in request["filters"]):
        errors.append("wrong key in returned row")
    return errors


def probe(client, node, cols, values, count, indexed, kind, offset=0):
    request = {
        "catalogId": "spicygov",
        "catalogSha256": node["catalogSha256"],
        **node["binding"],
        "columns": list(cols),
        "limit": PAGE_SIZE,
        "offset": offset,
        "filters": [{"column": c, "op": "eq", "value": v} for c, v in zip(cols, values, strict=True)],
    }
    result = {"dataset": node["alias"], "columns": cols, "kind": kind, "expected": count, "indexed": indexed}
    start = time.monotonic()
    try:
        response = client.post("read", json=request)
        elapsed = time.monotonic() - start
        body = response.raise_for_status().json()
        result.update(
            status=body.get("status"),
            returned=body.get("returned"),
            total=body.get("total"),
            countScope="page" if body.get("hasMore") else "full",
            accessPath=body.get("readEvidence", {}).get("details", {}).get("accessPath"),
            errors=check_page(body, request, count, indexed, elapsed),
            seconds=round(elapsed, 3),
        )
    except (httpx.HTTPError, KeyError, TypeError, ValueError) as exc:
        result.update(status="error", accessPath=None, errors=[str(exc)], seconds=round(time.monotonic() - start, 3))
    return result


def survey(client, db, cache_dir, snapshot, report):
    nodes = bindings(snapshot)
    keys = discover(snapshot, nodes)
    if not keys:
        raise ValueError("No eligible link keys")
    catalog = snapshot["catalog"]
    rows = {r["id"]: r.get("rowCount") for r in catalog["representations"]}
    indexes = catalog["extensions"]["urn:ddk:catalog:key-indexes"]["indexes"]
    exact = {(i["dataset"], frozenset(i["columns"])) for i in indexes}
    prefixes = {(i["dataset"], frozenset(i["columns"][:n])) for i in indexes for n in range(1, len(i["columns"]))}
    report["keys"] = sum(map(len, keys.values()))
    for alias, groups in keys.items():
        node, grants = nodes[alias]
        print(f"Checking {alias} {groups}", flush=True)
        try:
            records = samples(db, node, grants, groups, cache_dir, rows[node["binding"]["representationId"]])
        except Exception as exc:
            report["errors"].append(f"{alias} {groups}: {exc}")
            continue
        for cols, (real, count, absent) in zip(groups, records, strict=True):
            pair = alias, frozenset(cols)
            indexed = pair in exact
            # The viewer can reorder at most 10,000 matches for a leading subset of a composite key.
            # Exact indexes stream in source order and have no such limit.
            results = report["requests"]
            results.append(probe(client, node, cols, absent, 0, indexed or pair in prefixes, "absent"))
            required = indexed or (pair in prefixes and count <= 10_000)
            results.append(probe(client, node, cols, real, count, required, "real"))
            # A final indexed page checks the exact total. Deep offsets on scans can exceed the range budget.
            if count > PAGE_SIZE and results[-1]["accessPath"] == "key-index":
                results.append(probe(client, node, cols, real, count, True, "last", count - 1))


def live_catalog(client, expected_release):
    # The viewer may briefly retain the previous catalog after federation refresh.
    for attempt in range(7):
        snapshot = client.get("catalogs/spicygov").raise_for_status().json()
        if expected_release is None or selected_release(snapshot)["reference"]["value"] == expected_release:
            return snapshot
        if attempt < 6:
            time.sleep(15)
    raise ValueError(f"Viewer did not select expected release {expected_release}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cache-dir", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--expected-release")
    args = parser.parse_args()
    args.cache_dir.mkdir(parents=True, exist_ok=True)
    report = {"requests": [], "errors": []}
    try:
        with (
            httpx.Client(base_url=VIEWER, headers={"User-Agent": AGENT}, timeout=20) as client,
            duckdb.connect(config={"custom_user_agent": AGENT, "threads": 12, "memory_limit": "3GB"}) as db,
        ):
            snapshot = live_catalog(client, args.expected_release)
            report.update(
                release=selected_release(snapshot)["reference"]["value"],
                catalogSha256=snapshot["identity"]["catalogSha256"],
            )
            load_public_http(db)
            db.execute("SET disable_parquet_prefetching = true")
            survey(client, db, args.cache_dir, snapshot, report)
            end = client.get("catalogs/spicygov").raise_for_status().json()
            if (
                end["activeReleaseId"] != snapshot["activeReleaseId"]
                or end["identity"] != snapshot["identity"]
                or end["federation"]["digest"] != snapshot["federation"]["digest"]
            ):
                raise ValueError("Catalog or federation changed during the survey")
    except Exception as exc:
        report["errors"].append(str(exc))
    for r in report["requests"]:
        if r["errors"]:
            report["errors"].append(f"{r['dataset']}.{'+'.join(r['columns'])} ({r['kind']}): {', '.join(r['errors'])}")
    args.output.write_text(json.dumps(report, indent=2) + "\n")
    summary = f"SpicyGov lookup survey checked {report.get('keys', 0)} keys with {len(report['requests'])} requests."
    message = "\n".join([summary, *report["errors"]])
    print(message)
    if path := os.getenv("GITHUB_STEP_SUMMARY"):
        with open(path, "a") as stream:
            print(message, file=stream)
    return int(bool(report["errors"]))


if __name__ == "__main__":
    raise SystemExit(main())
