"""Build and publish content-addressed sorted key-locator Parquet indexes (key-indexes.v1.json) to R2.

Indexes each table's record identity (manifest section ``tables``) and the keys declared in
``key_index.SECOND_KEYS`` (section ``secondKeys``). Carries forward unchanged entries whose ordered
member SHA-256 digests still match the live publication, rebuilds only changed/missing ones, uploads
each immutable index file to R2, and checkpoints ``key-indexes.v1.json`` with Cloudflare cache purge.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import json
import os
import re
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "src") not in sys.path:
    sys.path.insert(0, str(ROOT / "src"))

from botocore.exceptions import ClientError  # noqa: E402

from spicy_regs import key_index  # noqa: E402
from spicy_regs.public_url import resolve_r2_base_url  # noqa: E402
from spicy_regs.sources.publication import INDEX_LIMIT, INDEX_V2_KEY  # noqa: E402

MANIFEST_KEY = key_index.MANIFEST_KEY
EXPLORER_METADATA_KEY = "explorer-metadata.v1.json"
METADATA_LIMIT = 64 * 1024 * 1024
UNSUPPORTED_TYPES = {"FLOAT", "DOUBLE", "REAL"}
USER_AGENT = "spicygov-key-index-publisher/1.0"


def _get_public(url: str, limit: int) -> bytes:
    import httpx

    with httpx.stream("GET", url, timeout=60, headers={"User-Agent": USER_AGENT}) as response:
        response.raise_for_status()
        chunks, size = [], 0
        for chunk in response.iter_bytes():
            size += len(chunk)
            if size > limit:
                raise ValueError(f"Public input {url} exceeds {limit} bytes")
            chunks.append(chunk)
    return b"".join(chunks)


def _get_optional_public(url: str, limit: int) -> bytes | None:
    import httpx

    try:
        return _get_public(url, limit)
    except httpx.HTTPStatusError as exc:
        if exc.response.status_code == 404:
            return None
        raise


def _read_r2_object(client: Any, bucket: str, key: str, limit: int, *, optional: bool = False) -> bytes | None:
    try:
        obj = client.get_object(Bucket=bucket, Key=key)
    except ClientError as exc:
        if optional and exc.response["Error"]["Code"] in ("NoSuchKey", "404"):
            return None
        raise
    try:
        raw = obj["Body"].read(limit + 1)
    finally:
        obj["Body"].close()
    if len(raw) > limit:
        raise ValueError(f"R2 object {key} exceeds {limit} bytes")
    return raw


def _r2_object_exists(client: Any, bucket: str, key: str, expected_bytes: int) -> bool:
    try:
        resp = client.head_object(Bucket=bucket, Key=key)
    except ClientError as exc:
        if exc.response["Error"]["Code"] in ("NoSuchKey", "404", "400"):
            return False
        raise
    return int(resp.get("ContentLength", -1)) == expected_bytes


def _drop_expect(request: Any, **kwargs: Any) -> None:
    request.headers.pop("Expect", None)


def _upload_immutable(client: Any, bucket: str, local_path: Path, object_key: str, byte_size: int) -> bool:
    if _r2_object_exists(client, bucket, object_key, byte_size):
        return False
    client.upload_file(
        str(local_path),
        bucket,
        object_key,
        ExtraArgs={
            "ContentType": "application/vnd.apache.parquet",
            "CacheControl": "public,max-age=31536000,immutable",
        },
    )
    return True


def _publish_manifest(client: Any, bucket: str, manifest: dict[str, Any], *, base_url: str, purge: bool) -> None:
    encoded = (json.dumps(manifest, indent=2, sort_keys=False) + "\n").encode("utf-8")
    client.put_object(
        Bucket=bucket,
        Key=MANIFEST_KEY,
        Body=encoded,
        ContentType="application/json; charset=utf-8",
        CacheControl="public, max-age=60, must-revalidate",
    )
    if _read_r2_object(client, bucket, MANIFEST_KEY, METADATA_LIMIT) != encoded:
        raise ValueError("R2 key-indexes manifest readback differs from published bytes")
    if purge:
        try:
            from spicy_regs.sources.cloudflare import purge_urls

            purge_urls([base_url.rstrip("/") + "/" + MANIFEST_KEY])
        except Exception as exc:  # noqa: BLE001
            print(f"warning: cloudflare purge failed: {exc}", file=sys.stderr)


def _select_eligible_tables(
    publication: dict[str, Any],
    explorer_metadata: dict[str, Any],
    *,
    requested: list[str] | None,
    min_rows: int,
    max_rows: int | None,
) -> list[dict[str, Any]]:
    meta_tables = explorer_metadata.get("tables") or {}
    wanted = set(requested) if requested else None
    found: set[str] = set()
    candidates: list[dict[str, Any]] = []

    for family_name, family_entry in (publication.get("families") or {}).items():
        for table_key, table_entry in (family_entry.get("tables") or {}).items():
            table_id = table_key.removesuffix(".parquet")
            if wanted is not None and table_id not in wanted:
                continue
            found.add(table_id)
            ident_block = (meta_tables.get(table_id) or {}).get("recordIdentity")
            identity = (
                tuple(ident_block["columns"])
                if isinstance(ident_block, dict) and ident_block.get("columns")
                else ()
            )
            if not identity:
                if wanted is not None:
                    raise ValueError(f"{table_id}: missing recordIdentity in explorer metadata")
                continue
            rows = int(table_entry.get("rows") or 0)
            if rows <= 0:
                continue
            member_count = int(table_entry.get("memberCount") or len(table_entry.get("members") or []) or 1)
            if wanted is None and member_count == 1 and rows < min_rows:
                continue
            if max_rows is not None and rows > max_rows:
                continue
            col_types = dict(table_entry.get("columns") or [])
            id_types = [str(col_types.get(c, "")).upper() for c in identity]
            if any(t in UNSUPPORTED_TYPES or t.endswith("[]") or not t for t in id_types):
                continue
            total_bytes = int(
                table_entry.get("byteSize")
                or sum(int(m.get("byteSize") or 0) for m in (table_entry.get("members") or []))
            )
            # Skip duplicating giant (>1 GiB) all-column-identity tables (e.g. fec_record_evidence,
            # 13/13 columns / 68.75 GB uncompressed) where a sidecar would copy the entire table.
            if wanted is None and len(identity) >= len(col_types) and total_bytes > 1_000_000_000:
                continue
            candidates.append(
                {
                    "section": "tables",
                    "id": table_id,
                    "table": table_id,
                    "family": family_name,
                    "family_entry": family_entry,
                    "table_key": table_key,
                    "table_entry": table_entry,
                    "identity": identity,
                    "rows": rows,
                    "member_count": member_count,
                }
            )

    if wanted is not None:
        missing = sorted(wanted - found)
        if missing:
            raise ValueError(f"Requested tables not found in publication: {missing}")

    # Process smallest tables first so quick wins land immediately and checkpoints advance rapidly.
    candidates.sort(key=lambda item: (item["rows"], item["table"]))
    return candidates


def _select_second_keys(
    publication: dict[str, Any],
    *,
    requested: list[str] | None,
    max_rows: int | None,
) -> tuple[list[dict[str, Any]], list[str]]:
    """Return the declared second keys to consider, and those whose table the publication lacks."""
    published = {
        table_key.removesuffix(".parquet"): (family_entry, table_key, table_entry)
        for family_entry in (publication.get("families") or {}).values()
        for table_key, table_entry in (family_entry.get("tables") or {}).items()
    }
    items: list[dict[str, Any]] = []
    missing: list[str] = []
    for table, columns in key_index.SECOND_KEYS:
        if requested and table not in requested:
            continue
        entry_id = key_index.index_id(table, columns)
        if table not in published:
            missing.append(entry_id)
            continue
        family_entry, table_key, table_entry = published[table]
        rows = int(table_entry.get("rows") or 0)
        if rows <= 0 or (max_rows is not None and rows > max_rows):
            continue
        items.append(
            {
                "section": key_index.SECOND_KEYS_SECTION,
                "id": entry_id,
                "table": table,
                "family_entry": family_entry,
                "table_key": table_key,
                "table_entry": table_entry,
                "identity": columns,
                "rows": rows,
            }
        )
    items.sort(key=lambda item: (item["rows"], item["id"]))
    return items, missing


def _group_by_table(items: list[dict[str, Any]]) -> list[list[dict[str, Any]]]:
    groups: dict[str, list[dict[str, Any]]] = {}
    for item in items:
        groups.setdefault(item["table"], []).append(item)
    ordered: list[list[dict[str, Any]]] = []
    for group in groups.values():
        group.sort(key=lambda it: (0 if it["section"] == "tables" else 1, it["id"]))
        ordered.append(group)
    ordered.sort(key=lambda grp: (grp[0]["rows"], 0 if grp[0]["section"] == "tables" else 1, grp[0]["table"]))
    return ordered


def _is_unchanged(
    prior_entry: dict[str, Any] | None,
    identity: tuple[str, ...],
    members: tuple[key_index.KeyIndexMember, ...],
    *,
    upgrade_metadata: bool = False,
) -> bool:
    if not isinstance(prior_entry, dict):
        return False
    if not (
        prior_entry.get("identity") == list(identity)
        and prior_entry.get("rows") == sum(m.rows for m in members)
        and prior_entry.get("members") == [m.binding_dict() for m in members]
    ):
        return False
    if upgrade_metadata:
        footer_sha = prior_entry.get("footerSha256")
        if type(prior_entry.get("unique")) is not bool or not (
            isinstance(footer_sha, str) and len(footer_sha) == 64
        ):
            return False
    return True


_MEM_LIMIT_RE = re.compile(r"^\s*(\d+(?:\.\d+)?)\s*([KMGT]?I?B)\s*$", re.IGNORECASE)
_MEM_UNITS_MB: dict[str, float] = {
    "B": 1 / 1_000_000,
    "KB": 1 / 1_000,
    "KIB": 1.024 / 1_000,
    "MB": 1.0,
    "MIB": 1.048576,
    "GB": 1_000.0,
    "GIB": 1_073.741824,
    "TB": 1_000_000.0,
    "TIB": 1_099_511.627776,
}


def _split_memory_limit(memory_limit: str, workers: int) -> str:
    """Divide a DuckDB memory limit evenly across concurrent worker processes."""
    if workers <= 1:
        return memory_limit
    match = _MEM_LIMIT_RE.fullmatch(memory_limit)
    if not match:
        return memory_limit
    total_mb = int(float(match.group(1)) * _MEM_UNITS_MB[match.group(2).upper()])
    if total_mb <= 0:
        return memory_limit
    per_worker_mb = max(min(512, total_mb), total_mb // workers)
    return f"{per_worker_mb}MB"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--publish", action="store_true", help="Upload immutable index objects and key-indexes.v1.json to R2")
    parser.add_argument("--tables", nargs="*", help="Explicit list of table IDs to index, with their second keys (defaults to all eligible multi-group/multi-member tables)")
    parser.add_argument("--table-list", type=Path, help="JSON file of eligible tables (list of strings or objects with 'table')")
    parser.add_argument("--min-rows", type=int, default=1, help="Skip single-member tables below this row count when --tables is omitted")
    parser.add_argument("--max-rows", type=int, default=None, help="Skip tables above this row count")
    parser.add_argument("--base-url", default=resolve_r2_base_url(), help="Public data base URL (e.g. https://data.spicygov.ai)")
    parser.add_argument("--workers", type=int, default=4, help="Parallel workers for tables <= 2M rows")
    parser.add_argument("--large-threshold", type=int, default=2_000_000, help="Run tables above this row count serially to bound RAM")
    parser.add_argument("--memory-limit", default="3GB", help="DuckDB memory limit per index build")
    parser.add_argument("--checkpoint-every", type=int, default=10, help="Publish intermediate key-indexes.v1.json to R2 every N newly built tables")
    parser.add_argument("--output", type=Path, default=Path("output") / MANIFEST_KEY, help="Local path to save the resulting manifest")
    parser.add_argument("--continue-on-error", action="store_true", help="Continue remaining tables on individual failure and exit non-zero at end")
    parser.add_argument("--no-purge", action="store_true", help="Skip Cloudflare cache purge after publishing manifest")
    parser.add_argument(
        "--upgrade-metadata",
        action="store_true",
        help="Rebuild carried-forward entries missing unique or footerSha256 metadata",
    )
    args = parser.parse_args(argv)

    base_url = args.base_url.rstrip("/")
    user_agent = USER_AGENT

    client = None
    bucket = None
    if args.publish:
        from spicy_regs.sources.r2 import get_r2_client, require_credentials

        require_credentials("publish key indexes")
        client = get_r2_client()
        client.meta.events.register("before-send.s3.*", _drop_expect)
        bucket = os.environ["R2_BUCKET_NAME"]
        pub_raw = _read_r2_object(client, bucket, INDEX_V2_KEY, INDEX_LIMIT)
        meta_raw = _read_r2_object(client, bucket, EXPLORER_METADATA_KEY, METADATA_LIMIT)
        prior_raw = _read_r2_object(client, bucket, MANIFEST_KEY, METADATA_LIMIT, optional=True)
    else:
        pub_raw = _get_public(f"{base_url}/{INDEX_V2_KEY}", INDEX_LIMIT)
        meta_raw = _get_public(f"{base_url}/{EXPLORER_METADATA_KEY}", METADATA_LIMIT)
        prior_raw = _get_optional_public(f"{base_url}/{MANIFEST_KEY}", METADATA_LIMIT)

    assert pub_raw is not None and meta_raw is not None
    publication = json.loads(pub_raw.decode("utf-8"))
    explorer_metadata = json.loads(meta_raw.decode("utf-8"))
    prior_manifest = json.loads(prior_raw.decode("utf-8")) if prior_raw else None
    if not isinstance(prior_manifest, dict) or prior_manifest.get("format") != key_index.KEY_INDEX_FORMAT:
        prior_manifest = {}
    # Every entry starts as published, so a checkpoint, a partial run or a failed build keeps it.
    sections: dict[str, dict[str, Any]] = {
        name: dict(prior_manifest.get(name) or {}) for name in ("tables", key_index.SECOND_KEYS_SECTION)
    }

    def current_manifest() -> dict[str, Any]:
        return key_index.make_manifest(sections["tables"], sections[key_index.SECOND_KEYS_SECTION])

    requested: list[str] | None = None
    if args.tables:
        requested = list(args.tables)
    elif args.table_list:
        raw_list = json.loads(args.table_list.read_text(encoding="utf-8"))
        requested = [item["table"] if isinstance(item, dict) else str(item) for item in raw_list]

    pruned_count = 0
    if requested is None and args.max_rows is None:
        declared_second_key_ids = {
            key_index.index_id(table, columns) for table, columns in key_index.SECOND_KEYS
        }
        declared_table_by_id = {
            key_index.index_id(table, columns): table for table, columns in key_index.SECOND_KEYS
        }
        published_rows: dict[str, int] = {}
        for family_entry in (publication.get("families") or {}).values():
            for table_key, table_entry in (family_entry.get("tables") or {}).items():
                raw_rows = table_entry.get("rows")
                published_rows[table_key.removesuffix(".parquet")] = (
                    raw_rows if type(raw_rows) is int else 0
                )
        for entry_id in list(sections[key_index.SECOND_KEYS_SECTION]):
            entry = sections[key_index.SECOND_KEYS_SECTION][entry_id]
            entry_rows = entry.get("rows") if isinstance(entry, dict) else None
            table_name = declared_table_by_id.get(entry_id)
            if (
                entry_id not in declared_second_key_ids
                or type(entry_rows) is not int
                or entry_rows <= 0
                or (table_name is not None and published_rows.get(table_name, 1) <= 0)
            ):
                del sections[key_index.SECOND_KEYS_SECTION][entry_id]
                pruned_count += 1
        if args.min_rows <= 1:
            for entry_id in list(sections["tables"]):
                entry = sections["tables"][entry_id]
                entry_rows = entry.get("rows") if isinstance(entry, dict) else None
                if (
                    type(entry_rows) is not int
                    or entry_rows <= 0
                    or published_rows.get(entry_id, 1) <= 0
                ):
                    del sections["tables"][entry_id]
                    pruned_count += 1

    candidates = _select_eligible_tables(
        publication,
        explorer_metadata,
        requested=requested,
        min_rows=args.min_rows,
        max_rows=args.max_rows,
    )
    second_keys, missing = _select_second_keys(publication, requested=requested, max_rows=args.max_rows)
    failures: list[dict[str, str]] = [
        {"table": entry_id, "error": "declared table is not in the publication"} for entry_id in missing
    ]
    # Identity indexes come first: spicygov.ai depends on them, and large builds run in this order.
    candidates += second_keys

    # Resolve members and split into carried-forward vs needs-build.
    members_by_table: dict[str, tuple[key_index.KeyIndexMember, ...] | None] = {}
    to_build_small: list[dict[str, Any]] = []
    to_build_large: list[dict[str, Any]] = []
    carried = 0

    for item in candidates:
        if item["table"] not in members_by_table:
            members_by_table[item["table"]] = key_index._table_members_from_publication(
                item["family_entry"],
                item["table_key"],
                item["table_entry"],
                data_base=base_url,
                local_root=None,
                user_agent=user_agent,
            )
        members = members_by_table[item["table"]]
        if not members:
            continue
        item["members"] = members
        if _is_unchanged(
            sections[item["section"]].get(item["id"]),
            item["identity"],
            members,
            upgrade_metadata=args.upgrade_metadata,
        ):
            carried += 1
            continue
        if item["rows"] > args.large_threshold:
            to_build_large.append(item)
        else:
            to_build_small.append(item)

    small_groups = _group_by_table(to_build_small)
    large_groups = _group_by_table(to_build_large)

    total_todo = len(to_build_small) + len(to_build_large)
    print(
        f"Key indexes: {len(candidates)} selected, {carried} unchanged (carried forward), "
        f"{len(to_build_small)} small/medium + {len(to_build_large)} large to build"
        + (f", {pruned_count} pruned" if pruned_count else "")
        + ".",
        flush=True,
    )

    lock = threading.Lock()
    publish_lock = threading.Lock()
    built_count = 0
    uploaded_bytes = 0
    since_checkpoint = 0

    def process_group(
        group: list[dict[str, Any]],
        work_dir: Path,
        *,
        memory_limit: str,
        threads: int | None,
    ) -> None:
        nonlocal built_count, uploaded_bytes, since_checkpoint
        table_name = group[0]["table"]
        members = group[0]["members"]
        by_identity: dict[tuple[str, ...], list[dict[str, Any]]] = {}
        path_by_identity: dict[tuple[str, ...], Path] = {}
        for it in group:
            ident_tuple = tuple(it["identity"])
            by_identity.setdefault(ident_tuple, []).append(it)
            path_by_identity.setdefault(
                ident_tuple, work_dir / f"{it['section']}.{it['id']}.key_index.parquet"
            )
        handled_keys: set[tuple[str, str]] = set()
        t_phase = time.monotonic()

        def record_receipt(receipt: key_index.KeyIndexReceipt) -> None:
            nonlocal built_count, uploaded_bytes, since_checkpoint, t_phase
            ident_tuple = tuple(receipt.identity)
            items = by_identity[ident_tuple]
            tmp_path = path_by_identity[ident_tuple]
            elapsed = time.monotonic() - t_phase
            t_phase = time.monotonic()
            digest_hex = receipt.sha256.removeprefix("sha256:")
            obj_key = f"{key_index.OBJECT_PREFIX}/{digest_hex}.parquet"
            uploaded = False
            if client is not None and bucket is not None:
                uploaded = _upload_immutable(client, bucket, tmp_path, obj_key, receipt.byte_size)
            entry = receipt.manifest_entry(obj_key)
            tmp_path.unlink(missing_ok=True)
            is_large = any(it["rows"] > args.large_threshold for it in items) or elapsed > 60.0
            should_checkpoint = False
            with lock:
                for it in items:
                    sections[it["section"]][it["id"]] = entry
                built_count += len(items)
                if uploaded:
                    uploaded_bytes += receipt.byte_size
                since_checkpoint += len(items)
                ids_label = ", ".join(it["id"] for it in items)
                print(
                    f"  [{built_count}/{total_todo}] {ids_label}: {receipt.rows:,} rows -> "
                    f"{receipt.byte_size:,} B ({receipt.row_groups} rg, dup={receipt.duplicate_keys}) "
                    f"in {elapsed:.1f}s {'[uploaded]' if uploaded else '[exists/dry]'}",
                    flush=True,
                )
                should_checkpoint = (
                    client is not None
                    and bucket is not None
                    and args.checkpoint_every > 0
                    and (since_checkpoint >= args.checkpoint_every or is_large)
                )
            if should_checkpoint:
                with publish_lock:
                    with lock:
                        manifest_to_checkpoint = current_manifest() if since_checkpoint > 0 else None
                        checkpoint_batch = since_checkpoint
                        since_checkpoint = 0
                    if manifest_to_checkpoint is not None:
                        assert client is not None and bucket is not None
                        try:
                            _publish_manifest(
                                client, bucket, manifest_to_checkpoint, base_url=base_url, purge=False
                            )
                        except Exception:
                            with lock:
                                since_checkpoint += checkpoint_batch
                            raise
            for it in items:
                handled_keys.add((it["section"], it["id"]))

        def record_error(ident_tuple: tuple[str, ...], exc: Exception) -> None:
            items = by_identity[ident_tuple]
            path_by_identity[ident_tuple].unlink(missing_ok=True)
            with lock:
                for it in items:
                    key = (it["section"], it["id"])
                    if key not in handled_keys:
                        handled_keys.add(key)
                        failures.append({"table": it["id"], "error": f"{type(exc).__name__}: {exc}"})
                        print(f"  [ERROR] {it['id']}: {type(exc).__name__}: {exc}", file=sys.stderr, flush=True)
            if not args.continue_on_error:
                raise exc

        try:
            targets = [(ident_tuple, path_by_identity[ident_tuple]) for ident_tuple in by_identity]
            if len(targets) == 1:
                ident_tuple, tmp_path = targets[0]
                receipt = key_index.build_key_index(
                    members,
                    tmp_path,
                    table=table_name,
                    identity=ident_tuple,
                    duckdb_memory_limit=memory_limit,
                    duckdb_threads=threads,
                    user_agent=user_agent,
                )
                record_receipt(receipt)
            else:
                key_index.build_key_indexes(
                    members,
                    targets,
                    table=table_name,
                    duckdb_memory_limit=memory_limit,
                    duckdb_threads=threads,
                    user_agent=user_agent,
                    on_receipt=record_receipt,
                    on_error=record_error,
                )
        except Exception as exc:  # noqa: BLE001
            with lock:
                for item in group:
                    key = (item["section"], item["id"])
                    if key not in handled_keys:
                        handled_keys.add(key)
                        failures.append({"table": item["id"], "error": f"{type(exc).__name__}: {exc}"})
                        print(f"  [ERROR] {item['id']}: {type(exc).__name__}: {exc}", file=sys.stderr, flush=True)
            if not args.continue_on_error:
                raise
        finally:
            for tmp_path in path_by_identity.values():
                tmp_path.unlink(missing_ok=True)

    with tempfile.TemporaryDirectory(prefix="spicy-key-index-pub-") as tmp_root:
        work_dir = Path(tmp_root)
        if small_groups:
            small_workers = min(max(1, args.workers), len(small_groups))
            small_memory_limit = _split_memory_limit(args.memory_limit, small_workers)
            small_threads = max(1, (os.cpu_count() or 4) // small_workers) if small_workers > 1 else None
            with concurrent.futures.ThreadPoolExecutor(max_workers=small_workers) as pool:
                futs = [
                    pool.submit(
                        process_group,
                        grp,
                        work_dir,
                        memory_limit=small_memory_limit,
                        threads=small_threads,
                    )
                    for grp in small_groups
                ]
                for fut in concurrent.futures.as_completed(futs):
                    fut.result()
        for grp in large_groups:
            process_group(grp, work_dir, memory_limit=args.memory_limit, threads=None)

    final_manifest = current_manifest()
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(final_manifest, indent=2) + "\n", encoding="utf-8")

    if client is not None and bucket is not None and (built_count > 0 or pruned_count > 0):
        _publish_manifest(client, bucket, final_manifest, base_url=base_url, purge=not args.no_purge)

    if not total_todo and pruned_count == 0:
        action = "unchanged"
    elif args.publish and (built_count > 0 or pruned_count > 0):
        action = "published"
    else:
        action = "dry-run"

    summary = {
        "action": action,
        "manifest_tables": len(final_manifest["tables"]),
        "manifest_second_keys": len(final_manifest[key_index.SECOND_KEYS_SECTION]),
        "carried": carried,
        "built": built_count,
        "pruned": pruned_count,
        "uploaded_bytes": uploaded_bytes,
        "failures": failures,
    }
    print(json.dumps(summary, indent=2), flush=True)
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
