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
from typing import Any

import duckdb
import httpx

from spicy_regs.ddk_bridge import _normalize_dataset_alias
from spicy_regs.duckdb_settings import load_public_http
from spicy_regs.key_index import SECOND_KEYS

VIEWER = "https://ddk.spicygov.ai/api/"
AGENT = "SpicyGov-lookup-survey/1"
INDEX_EXTENSION_KEY = "urn:ddk:catalog:key-indexes"
RELEASE_ID_RE = re.compile(r"[0-9a-f]{64}")
MIN_BYTES = 64_000_000
MAX_SECONDS = 8
PAGE_SIZE = 5
# Live SpicyGov enforces 256 Range requests per read (~3 requests per column per scanned row group).
VIEWER_RANGE_REQUEST_CAP = 256
SCAN_RANGE_REQUEST_BUDGET = 240
MAX_SCAN_TERMINAL_ROW_GROUPS = 48
RANGE_REQUESTS_PER_ROW_GROUP = 3
# The viewer walks the index to reach an offset, within a fixed read budget, then falls back to a scan.
# On 2026-12-28 offset 1,000,000 of a 7,449,540-match key took 2.2 s; 2,000,000 fell back and timed out.
MAX_INDEX_TERMINAL_MATCHES = 1_000_000
READ_DETAIL_KEYS = (
    "accessPath",
    "rangeRequests",
    "bytesFetched",
    "fileBytes",
    "rowGroupsTotal",
    "rowGroupsScanned",
    "rowGroupsPruned",
    "pagesScanned",
    "shardsRead",
)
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
            if node.get("sourceMode") == "live_external":
                continue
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
        SELECT {select} FROM (
            SELECT {select} FROM source_keys WHERE {present} ORDER BY rowid LIMIT 65536
        )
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


def _parquet_options(node):
    hive = node.get("hiveTypes") or {}
    if not isinstance(hive, dict) or any(
        not isinstance(k, str) or not k or v not in ("VARCHAR", "BIGINT") for k, v in hive.items()
    ):
        raise ValueError(f"Unsupported hiveTypes: {hive!r}")
    if not hive:
        return "hive_partitioning=false"
    types = ", ".join("'" + k.replace("'", "''") + "': " + v for k, v in sorted(hive.items()))
    return f"hive_partitioning=true, hive_types={{{types}}}"


def samples(db, node, grants, keys, cache_dir, row_count):
    if node.get("sourceMode") == "live_external":
        raise ValueError("Expected pinned SpicyGov generation files")
    members = node.get("members") or [{k: node[k] for k in ("location", "sha256", "byteSize")}]
    urls = [m.get("path") or m["location"] for m in members]
    if any(
        not re.fullmatch(r"https://data\.spicygov\.ai/generations/[\w./=-]+\.parquet", url)
        or ".." in url
        or not isinstance(member.get("sha256"), str)
        or not RELEASE_ID_RE.fullmatch(member["sha256"])
        for url, member in zip(urls, members, strict=True)
    ):
        raise ValueError("Expected pinned SpicyGov generation files")
    parquet_opts = _parquet_options(node)
    hive = node.get("hiveTypes") or {}
    columns = sorted({c for key in keys for c in key})
    pins = [node["alias"], members, row_count, keys, [grants[c] for c in columns], ABSENT]
    if hive:
        pins.append(dict(sorted(hive.items())))
    digest = sha256(json.dumps(pins, sort_keys=True).encode()).hexdigest()
    path = cache_dir / (sha256(node["alias"].encode()).hexdigest() + ".json")
    if path.exists():
        cached = json.loads(path.read_text())
        if cached["digest"] == digest:
            return cached["records"]
    projection = ", ".join(map(identifier, columns))
    db.execute(
        f"CREATE OR REPLACE TEMP TABLE source_keys AS SELECT {projection} FROM read_parquet(?, {parquet_opts})",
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
        err = body.get("error")
        errors.append((err.get("code") if isinstance(err, dict) else None) or "lookup did not succeed")
        return errors
    path = _read_details(body).get("accessPath")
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
    # The viewer gives a total only when it counted every match, which a page with more to come seldom needs.
    total = body.get("total")
    if (
        body.get("returned") != size
        or len(body["rows"]) != size
        or body.get("hasMore") != more
        or body.get("continuation") != ("more" if more else "complete")
        or bool(body.get("nextCursor")) != more
        or (total != count and not (more and total is None))
    ):
        errors.append("row count or continuation differs from DuckDB")
    if any(normal(row[f["column"]]) != normal(f["value"]) for row in body["rows"] for f in request["filters"]):
        errors.append("wrong key in returned row")
    return errors


def _read_details(body):
    evidence = body.get("readEvidence")
    details = evidence.get("details") if isinstance(evidence, dict) else None
    if not isinstance(details, dict):
        return {}
    return {k: details[k] for k in READ_DETAIL_KEYS if k in details}


def probe(client, node, cols, values, count, indexed, kind, offset=0, *, allow_budget_exceeded=False):
    request = {
        "catalogId": "spicygov",
        "catalogSha256": node["catalogSha256"],
        **node["binding"],
        "columns": list(cols),
        "limit": PAGE_SIZE,
        "offset": offset,
        "filters": [{"column": c, "op": "eq", "value": v} for c, v in zip(cols, values, strict=True)],
    }
    result = {
        "dataset": node["alias"],
        "columns": cols,
        "kind": kind,
        "offset": offset,
        "expected": count,
        "indexed": indexed,
    }
    start = time.monotonic()
    try:
        response = client.post("read", json=request)
        elapsed = time.monotonic() - start
        body = response.raise_for_status().json()
        status = body.get("status")
        has_more = body.get("hasMore") if isinstance(body.get("hasMore"), bool) else None
        raw_error = body.get("error")
        error_code = raw_error.get("code") if (status != "ok" and isinstance(raw_error, dict)) else None
        details = _read_details(body)
        if status == "ok" and has_more is not None:
            count_scope = "page" if has_more else "full"
            total_kind = "exact" if body.get("total") is not None else None
        else:
            count_scope = None
            total_kind = None
        budget_exceeded = allow_budget_exceeded and status == "unknown" and error_code == "remote_budget"
        if budget_exceeded:
            errors = []
        else:
            errors = check_page(body, request, count, indexed, elapsed)
            if allow_budget_exceeded and status == "ok" and errors == ["over 8 seconds"]:
                budget_exceeded = True
                error_code = "over_8_seconds"
                errors = []
        result.update(
            status=status,
            returned=body.get("returned"),
            total=body.get("total"),
            countScope=count_scope,
            totalKind=total_kind,
            hasMore=has_more,
            continuation=body.get("continuation"),
            hasNextCursor=bool(body.get("nextCursor")),
            accessPath=details.get("accessPath"),
            readDetails=details,
            errors=errors,
            seconds=round(elapsed, 3),
        )
        if error_code is not None:
            result["errorCode"] = error_code
        if budget_exceeded:
            result["budgetExceeded"] = True
    except httpx.TimeoutException as exc:
        elapsed = round(time.monotonic() - start, 3)
        result.update(
            status="timeout" if allow_budget_exceeded else "error",
            countScope=None,
            totalKind=None,
            hasMore=None,
            continuation=None,
            hasNextCursor=False,
            accessPath=None,
            readDetails={},
            errors=[] if allow_budget_exceeded else [str(exc)],
            seconds=elapsed,
        )
        if allow_budget_exceeded:
            result["errorCode"] = "timeout"
            result["budgetExceeded"] = True
    except (httpx.HTTPError, KeyError, TypeError, ValueError) as exc:
        result.update(
            status="error",
            countScope=None,
            totalKind=None,
            hasMore=None,
            continuation=None,
            hasNextCursor=False,
            accessPath=None,
            readDetails={},
            errors=[str(exc)],
            seconds=round(time.monotonic() - start, 3),
        )
    return result


def _scan_terminal_plan(real_result):
    details = real_result.get("readDetails") or {}
    rg_total = details.get("rowGroupsTotal")
    if not isinstance(rg_total, int) or isinstance(rg_total, bool) or rg_total < 0:
        return False, {
            "status": "skipped_budget",
            "reason": "missing rowGroupsTotal metadata; cannot bound scan terminal jump",
            "rowGroupsTotal": None,
            "rowGroupsLimit": MAX_SCAN_TERMINAL_ROW_GROUPS,
            "estimatedRangeRequests": None,
            "rangeRequestBudget": SCAN_RANGE_REQUEST_BUDGET,
            "viewerRangeRequestCap": VIEWER_RANGE_REQUEST_CAP,
        }
    reqs_per_rg = RANGE_REQUESTS_PER_ROW_GROUP * max(1, len(real_result.get("columns") or ()))
    rg_scanned = details.get("rowGroupsScanned")
    page_reqs = details.get("rangeRequests")
    if (
        isinstance(rg_scanned, int)
        and not isinstance(rg_scanned, bool)
        and isinstance(page_reqs, int)
        and not isinstance(page_reqs, bool)
    ):
        footer_overhead = max(0, page_reqs - rg_scanned * reqs_per_rg)
    else:
        footer_overhead = 0
    estimated = footer_overhead + rg_total * reqs_per_rg
    reasons = []
    if rg_total > MAX_SCAN_TERMINAL_ROW_GROUPS:
        reasons.append(
            f"rowGroupsTotal ({rg_total}) exceeds safe terminal scan limit ({MAX_SCAN_TERMINAL_ROW_GROUPS})"
        )
    if estimated > SCAN_RANGE_REQUEST_BUDGET:
        reasons.append(
            f"estimated range requests ({estimated}) exceed survey scan budget ({SCAN_RANGE_REQUEST_BUDGET}; "
            f"viewer cap {VIEWER_RANGE_REQUEST_CAP})"
        )
    info = {
        "rowGroupsTotal": rg_total,
        "rowGroupsLimit": MAX_SCAN_TERMINAL_ROW_GROUPS,
        "rangeRequestsPerRowGroup": reqs_per_rg,
        "footerRangeOverhead": footer_overhead,
        "estimatedRangeRequests": estimated,
        "rangeRequestBudget": SCAN_RANGE_REQUEST_BUDGET,
        "viewerRangeRequestCap": VIEWER_RANGE_REQUEST_CAP,
    }
    if reasons:
        return False, {"status": "skipped_budget", "reason": "scan " + " and ".join(reasons), **info}
    return True, info


def _terminal_evidence(last_result, plan_info=None):
    details = last_result.get("readDetails") or {}
    evidence = {
        "accessPath": last_result.get("accessPath"),
        "rangeRequests": details.get("rangeRequests"),
        "bytesFetched": details.get("bytesFetched"),
        "rowGroupsScanned": details.get("rowGroupsScanned"),
        "rowGroupsTotal": details.get("rowGroupsTotal"),
        "seconds": last_result.get("seconds"),
    }
    if plan_info:
        evidence.update(plan_info)
    if last_result.get("budgetExceeded"):
        return {
            "status": "budget_exceeded",
            "errorCode": last_result.get("errorCode"),
            "reason": f"scan terminal jump hit {last_result.get('errorCode')}",
            **evidence,
        }
    if last_result.get("errors"):
        return {"status": "failed", "reason": ", ".join(last_result["errors"]), **evidence}
    return {"status": "verified", **evidence}


def summarize_counts(key_results):
    return {
        "totalKeys": len(key_results),
        "exactCountVerified": sum(1 for k in key_results if k["exactCountVerified"]),
        "exactPage": sum(1 for k in key_results if k["countVerification"] == "exact_page"),
        "exactTerminal": sum(1 for k in key_results if k["countVerification"] == "exact_terminal"),
        "pageOnly": sum(1 for k in key_results if k["countVerification"] == "page_only"),
        "failed": sum(1 for k in key_results if k["countVerification"] == "failed"),
        "terminalSkippedBudget": sum(
            1 for k in key_results if k.get("terminalCheck", {}).get("status") == "skipped_budget"
        ),
        "terminalBudgetExceeded": sum(
            1 for k in key_results if k.get("terminalCheck", {}).get("status") == "budget_exceeded"
        ),
    }


def format_summary(report):
    counts = report.get("counts") or summarize_counts(report.get("keyResults", ()))
    summary = (
        f"SpicyGov lookup survey checked {report.get('keys', counts['totalKeys'])} keys "
        f"with {len(report['requests'])} requests: "
        f"{counts['exactCountVerified']} exact counts verified "
        f"({counts['exactPage']} single-page, {counts['exactTerminal']} terminal), "
        f"{counts['pageOnly']} page-only "
        f"({counts['terminalSkippedBudget']} skipped for scan budget, "
        f"{counts['terminalBudgetExceeded']} exceeded scan budget/timeout), "
        f"{counts['failed']} failed."
    )
    return "\n".join([summary, *report["errors"]])


def _declared_second_keys():
    exact = set()
    prefixes = set()
    for table, columns in SECOND_KEYS:
        alias = _normalize_dataset_alias(table)
        exact.add((alias, frozenset(columns)))
        for n in range(1, len(columns)):
            prefixes.add((alias, frozenset(columns[:n])))
    return exact, prefixes


def load_index_metadata(catalog: dict[str, Any]):
    """Extract catalog-advertised key indexes without aborting when metadata is incomplete."""
    extensions = catalog.get("extensions")
    if not isinstance(extensions, dict) or INDEX_EXTENSION_KEY not in extensions:
        return set(), set(), [f"Missing {INDEX_EXTENSION_KEY} extension metadata"]
    ext: Any = extensions[INDEX_EXTENSION_KEY]
    indexes: Any = ext.get("indexes") if isinstance(ext, dict) else None
    if not isinstance(indexes, list):
        return set(), set(), [f"Invalid {INDEX_EXTENSION_KEY} extension metadata"]
    exact = set()
    prefixes = set()
    errors = []
    for pos, raw_entry in enumerate(indexes):
        if not isinstance(raw_entry, dict):
            errors.append(f"Invalid {INDEX_EXTENSION_KEY} entry at index {pos}")
            continue
        item: Any = raw_entry
        dataset = item.get("dataset")
        columns = item.get("columns")
        if (
            not isinstance(dataset, str)
            or not dataset
            or not isinstance(columns, list)
            or not columns
            or any(not isinstance(c, str) or not c for c in columns)
        ):
            errors.append(f"Invalid {INDEX_EXTENSION_KEY} entry at index {pos}")
            continue
        exact.add((dataset, frozenset(columns)))
        for n in range(1, len(columns)):
            prefixes.add((dataset, frozenset(columns[:n])))
    return exact, prefixes, errors


def survey(client, db, cache_dir, snapshot, report):
    nodes = bindings(snapshot)
    keys = discover(snapshot, nodes)
    if not keys:
        raise ValueError("No eligible link keys")
    catalog = snapshot["catalog"]
    rows = {r["id"]: r.get("rowCount") for r in catalog["representations"]}
    exact, prefixes, index_errors = load_index_metadata(catalog)
    declared_exact, declared_prefixes = _declared_second_keys()
    report["errors"].extend(index_errors)
    report["keys"] = sum(map(len, keys.values()))
    key_results = report.setdefault("keyResults", [])
    for alias, groups in keys.items():
        node, grants = nodes[alias]
        print(f"Checking {alias} {groups}", flush=True)
        try:
            row_count = rows[node["binding"]["representationId"]]
            records = samples(db, node, grants, groups, cache_dir, row_count)
        except Exception as exc:
            report["errors"].append(f"{alias} {groups}: {exc}")
            for cols in groups:
                key_results.append(
                    {
                        "dataset": alias,
                        "columns": list(cols),
                        "expected": None,
                        "indexRequired": None,
                        "accessPath": None,
                        "countVerification": "failed",
                        "exactCountVerified": False,
                        "verifiedTotal": None,
                        "terminalCheck": {"status": "failed", "reason": str(exc)},
                    }
                )
            continue
        for cols, (real, count, absent) in zip(groups, records, strict=True):
            pair = alias, frozenset(cols)
            if pair in declared_exact and pair not in exact:
                report["errors"].append(
                    f"{alias}.{'+'.join(cols)}: missing catalog key-index entry (declared in key_index.SECOND_KEYS)"
                )
            elif pair in declared_prefixes and pair not in exact and pair not in prefixes:
                report["errors"].append(
                    f"{alias}.{'+'.join(cols)}: missing catalog key-index prefix metadata "
                    "(declared in key_index.SECOND_KEYS)"
                )
            indexed = pair in exact or pair in declared_exact
            prefixed = pair in prefixes or pair in declared_prefixes
            # The viewer can reorder at most 10,000 matches for a leading subset of a composite key.
            # Exact indexes stream in source order and have no such limit.
            results = report["requests"]
            absent_result = probe(client, node, cols, absent, 0, indexed or prefixed, "absent")
            results.append(absent_result)
            required = indexed or (prefixed and count <= 10_000)
            real_result = probe(client, node, cols, real, count, required, "real")
            results.append(real_result)
            if real_result["errors"]:
                count_verification = "failed"
                exact_verified = False
                verified_total = None
                terminal_check = {"status": "not_run", "reason": "initial real probe failed"}
            elif count <= PAGE_SIZE:
                count_verification = "exact_page"
                exact_verified = True
                verified_total = real_result.get("total")
                terminal_check = {"status": "not_needed", "reason": "all matches fit on page 1"}
            elif real_result["accessPath"] == "key-index" and count > MAX_INDEX_TERMINAL_MATCHES:
                count_verification = "page_only"
                exact_verified = False
                verified_total = None
                terminal_check = {
                    "status": "skipped_budget",
                    "reason": f"{count} matches exceed the index depth limit ({MAX_INDEX_TERMINAL_MATCHES})",
                    "matchesLimit": MAX_INDEX_TERMINAL_MATCHES,
                }
            elif real_result["accessPath"] == "key-index":
                last_result = probe(client, node, cols, real, count, True, "last", count - 1)
                results.append(last_result)
                terminal_check = _terminal_evidence(last_result)
                exact_verified = not last_result["errors"]
                count_verification = "exact_terminal" if exact_verified else "failed"
                verified_total = last_result.get("total") if exact_verified else None
            else:
                can_run, plan_info = _scan_terminal_plan(real_result)
                if not can_run:
                    count_verification = "page_only"
                    exact_verified = False
                    verified_total = None
                    terminal_check = plan_info
                else:
                    last_result = probe(
                        client,
                        node,
                        cols,
                        real,
                        count,
                        False,
                        "last",
                        count - 1,
                        allow_budget_exceeded=True,
                    )
                    results.append(last_result)
                    terminal_check = _terminal_evidence(last_result, plan_info)
                    if last_result.get("budgetExceeded"):
                        count_verification = "page_only"
                        exact_verified = False
                        verified_total = None
                    elif last_result["errors"]:
                        count_verification = "failed"
                        exact_verified = False
                        verified_total = None
                    else:
                        count_verification = "exact_terminal"
                        exact_verified = True
                        verified_total = last_result.get("total")
            absent_ok = not absent_result["errors"]
            if not absent_ok:
                count_verification = "failed"
                exact_verified = False
                verified_total = None
            entry: dict[str, Any] = {
                "dataset": alias,
                "columns": list(cols),
                "expected": count,
                "indexRequired": required,
                "accessPath": real_result.get("accessPath"),
                "absentOk": absent_ok,
                "countVerification": count_verification,
                "exactCountVerified": exact_verified,
                "verifiedTotal": verified_total,
                "terminalCheck": terminal_check,
            }
            if not absent_ok:
                entry["absentErrors"] = absent_result["errors"]
            key_results.append(entry)
    report["counts"] = summarize_counts(key_results)


def live_catalog(client, expected_release):
    if expected_release is not None and not RELEASE_ID_RE.fullmatch(expected_release):
        raise ValueError(f"Expected release must be a full 64-hex release ID, got {expected_release!r}")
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
    report = {"requests": [], "keyResults": [], "errors": []}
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
            db.execute("SET preserve_insertion_order = true")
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
    report["counts"] = summarize_counts(report["keyResults"])
    args.output.write_text(json.dumps(report, indent=2) + "\n")
    message = format_summary(report)
    print(message)
    if path := os.getenv("GITHUB_STEP_SUMMARY"):
        with open(path, "a") as stream:
            print(message, file=stream)
    return int(bool(report["errors"]))


if __name__ == "__main__":
    raise SystemExit(main())
