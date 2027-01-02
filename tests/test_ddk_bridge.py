"""Unit, negative, and hermetic loopback S3/HTTP E2E tests for the zero-copy DDK catalog bridge."""

from __future__ import annotations

from dataclasses import replace
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from importlib.util import find_spec
import io
import json
from pathlib import Path
import threading
from types import SimpleNamespace
from typing import Any
import urllib.error
import urllib.request

from botocore.exceptions import ClientError
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs import ddk_bridge, generation_retention as retention, key_index, odcs_contracts, table_joins
from spicy_regs.sources import cloudflare, publication as pub, r2


# ---------------------------------------------------------------------------
# In-memory CAS S3 + WAF-enforcing loopback HTTP double
# ---------------------------------------------------------------------------


class _LoopbackR2Server:
    """In-memory S3 + anonymous public HTTP server enforcing CAS, Cache-Control, Range, and WAF User-Agent."""

    def __init__(self, *, require_explicit_ua: bool = True) -> None:
        self.require_explicit_ua = require_explicit_ua
        self.objects: dict[str, bytes] = {}
        self.etags: dict[str, str] = {}
        self.content_types: dict[str, str] = {}
        self.cache_controls: dict[str, str] = {}
        self.redirects: dict[str, str] = {}
        self.put_log: list[dict[str, Any]] = []
        self.http_log: list[dict[str, Any]] = []
        self._lock = threading.Lock()
        self._httpd: ThreadingHTTPServer | None = None
        self._thread: threading.Thread | None = None

    @property
    def base_url(self) -> str:
        assert self._httpd is not None
        host, port = self._httpd.server_address[:2]
        return f"http://{host}:{port}"

    def seed(
        self,
        key: str,
        data: bytes,
        *,
        content_type: str = "application/octet-stream",
        cache_control: str = "public, max-age=31536000, immutable",
    ) -> str:
        with self._lock:
            payload = bytes(data)
            etag = sha256(payload).hexdigest()[:32]
            self.objects[key] = payload
            self.etags[key] = etag
            self.content_types[key] = content_type
            self.cache_controls[key] = cache_control
            return etag

    def clear_logs(self) -> None:
        with self._lock:
            self.put_log.clear()
            self.http_log.clear()

    # -- Boto3 S3 client surface --

    def head_object(self, *, Bucket: str, Key: str) -> dict[str, Any]:
        with self._lock:
            if Key not in self.objects:
                raise ClientError(
                    {"Error": {"Code": "404", "Message": "Not Found"}, "ResponseMetadata": {"HTTPStatusCode": 404}},
                    "HeadObject",
                )
            return {
                "ETag": f'"{self.etags[Key]}"',
                "ContentLength": len(self.objects[Key]),
                "ContentType": self.content_types[Key],
                "CacheControl": self.cache_controls[Key],
            }

    def get_object(
        self,
        *,
        Bucket: str,
        Key: str,
        Range: str | None = None,
        IfMatch: str | None = None,
    ) -> dict[str, Any]:
        with self._lock:
            if Key not in self.objects:
                raise ClientError(
                    {"Error": {"Code": "NoSuchKey", "Message": "Not Found"}, "ResponseMetadata": {"HTTPStatusCode": 404}},
                    "GetObject",
                )
            current_etag = self.etags[Key]
            if IfMatch is not None and IfMatch.strip('"') != current_etag:
                raise ClientError(
                    {
                        "Error": {"Code": "PreconditionFailed", "Message": "ETag mismatch"},
                        "ResponseMetadata": {"HTTPStatusCode": 412},
                    },
                    "GetObject",
                )
            raw = self.objects[Key]
            if Range is not None:
                assert Range.startswith("bytes=")
                start_s, end_s = Range.removeprefix("bytes=").split("-", 1)
                start, end = int(start_s), int(end_s)
                raw = raw[start : end + 1]
            return {
                "Body": io.BytesIO(raw),
                "ETag": f'"{current_etag}"',
                "ContentLength": len(raw),
                "ContentType": self.content_types[Key],
            }

    def put_object(
        self,
        *,
        Bucket: str,
        Key: str,
        Body: bytes,
        ContentType: str = "application/octet-stream",
        CacheControl: str = "",
        IfMatch: str | None = None,
        IfNoneMatch: str | None = None,
    ) -> dict[str, Any]:
        with self._lock:
            exists = Key in self.objects
            if IfNoneMatch == "*" and exists:
                raise ClientError(
                    {
                        "Error": {"Code": "PreconditionFailed", "Message": "Object already exists"},
                        "ResponseMetadata": {"HTTPStatusCode": 412},
                    },
                    "PutObject",
                )
            if IfMatch is not None:
                if not exists or self.etags[Key] != IfMatch.strip('"'):
                    raise ClientError(
                        {
                            "Error": {"Code": "PreconditionFailed", "Message": "ETag mismatch"},
                            "ResponseMetadata": {"HTTPStatusCode": 412},
                        },
                        "PutObject",
                    )
            payload = bytes(Body)
            etag = sha256(payload).hexdigest()[:32]
            self.objects[Key] = payload
            self.etags[Key] = etag
            self.content_types[Key] = ContentType
            self.cache_controls[Key] = CacheControl
            self.put_log.append(
                {
                    "bucket": Bucket,
                    "key": Key,
                    "bytes": len(payload),
                    "content_type": ContentType,
                    "cache_control": CacheControl,
                    "if_match": IfMatch,
                    "if_none_match": IfNoneMatch,
                    "etag": etag,
                }
            )
            return {"ETag": f'"{etag}"'}

    # -- Loopback HTTP server lifecycle --

    def __enter__(self) -> _LoopbackR2Server:
        server_ref = self

        class _Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, format: str, *args: Any) -> None:
                return

            def _check_waf(self, method: str, key: str) -> bool:
                ua = self.headers.get("User-Agent") or ""
                rng = self.headers.get("Range")
                with server_ref._lock:
                    server_ref.http_log.append({"method": method, "key": key, "user_agent": ua, "range": rng})
                if server_ref.require_explicit_ua and (not ua.strip() or ua.startswith("Python-urllib")):
                    body = b"error code: 1010"
                    self.send_response(403)
                    self.send_header("Content-Type", "text/plain")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    if method != "HEAD":
                        self.wfile.write(body)
                    return False
                return True

            def _serve(self, *, head_only: bool) -> None:
                key = self.path.lstrip("/")
                method = "HEAD" if head_only else "GET"
                if not self._check_waf(method, key):
                    return
                with server_ref._lock:
                    if key in server_ref.redirects:
                        target = server_ref.redirects[key]
                        self.send_response(302)
                        self.send_header("Location", target)
                        self.send_header("Content-Length", "0")
                        self.end_headers()
                        return
                    if key not in server_ref.objects:
                        self.send_response(404)
                        self.send_header("Content-Length", "0")
                        self.end_headers()
                        return
                    data = server_ref.objects[key]
                    etag = server_ref.etags[key]
                    ctype = server_ref.content_types[key]
                    cc = server_ref.cache_controls[key]

                rng = self.headers.get("Range")
                if not head_only and rng and rng.startswith("bytes="):
                    spec = rng.removeprefix("bytes=")
                    start_s, end_s = spec.split("-", 1)
                    total = len(data)
                    if start_s == "":
                        suffix = int(end_s)
                        start = max(0, total - suffix)
                        end = total - 1
                    else:
                        start = int(start_s)
                        end = total - 1 if end_s == "" else min(total - 1, int(end_s))
                    chunk = data[start : end + 1]
                    self.send_response(206)
                    self.send_header("Content-Type", ctype)
                    self.send_header("Content-Range", f"bytes {start}-{end}/{total}")
                    self.send_header("Content-Length", str(len(chunk)))
                    self.send_header("ETag", f'"{etag}"')
                    self.send_header("Cache-Control", cc)
                    self.end_headers()
                    self.wfile.write(chunk)
                    return

                self.send_response(200)
                self.send_header("Content-Type", ctype)
                self.send_header("Content-Length", str(len(data)))
                self.send_header("ETag", f'"{etag}"')
                self.send_header("Cache-Control", cc)
                self.end_headers()
                if not head_only:
                    self.wfile.write(data)

            def do_GET(self) -> None:
                self._serve(head_only=False)

            def do_HEAD(self) -> None:
                self._serve(head_only=True)

        self._httpd = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        self._thread = threading.Thread(target=self._httpd.serve_forever, daemon=True)
        self._thread.start()
        return self

    def __exit__(self, *exc: Any) -> None:
        if self._httpd is not None:
            self._httpd.shutdown()
            self._httpd.server_close()
        if self._thread is not None:
            self._thread.join(timeout=5.0)


def _sample_value(dtype: pa.DataType, idx: int) -> Any:
    if pa.types.is_string(dtype) or pa.types.is_large_string(dtype):
        return f"val-{idx}"
    if pa.types.is_boolean(dtype):
        return idx % 2 == 0
    if pa.types.is_integer(dtype):
        return idx + 1
    if pa.types.is_floating(dtype):
        return float(idx) + 0.5
    if pa.types.is_decimal(dtype):
        from decimal import Decimal

        return Decimal("1.00")
    if pa.types.is_date32(dtype) or pa.types.is_date64(dtype):
        from datetime import date

        return date(2026, 1, 1 + (idx % 20))
    if pa.types.is_timestamp(dtype):
        from datetime import datetime, timezone

        tz = timezone.utc if dtype.tz else None
        return datetime(2026, 1, 1, 12, 0, idx % 60, tzinfo=tz)
    if pa.types.is_time(dtype):
        from datetime import time

        return time(12, 0, idx % 60)
    if pa.types.is_binary(dtype) or pa.types.is_large_binary(dtype):
        return f"bin-{idx}".encode()
    if pa.types.is_list(dtype) or pa.types.is_large_list(dtype):
        return [_sample_value(dtype.value_type, idx)]
    if pa.types.is_struct(dtype):
        return {field.name: _sample_value(field.type, idx) for field in dtype}
    return None


def _parquet_bytes_for_schema(schema: pa.Schema, *, rows: int = 2) -> bytes:
    arrays = []
    for field in schema:
        values = [_sample_value(field.type, i) for i in range(rows)]
        arrays.append(pa.array(values, type=field.type))
    table = pa.Table.from_arrays(arrays, schema=schema)
    buf = io.BytesIO()
    # DuckDB-style Parquet without embedded pandas/arrow schema metadata, matching live R2 files.
    pq.write_table(table, buf, store_schema=False)
    return buf.getvalue()


def _seed_pilot_subset_bucket(
    server: _LoopbackR2Server,
    *,
    families: tuple[str, ...] = ("amendments", "members", "bill-family", "rulemaking"),
    published_at: str = "2026-11-28T05:46:05Z",
    rulemaking_asserted_at: str = "2026-11-27T09:09:06Z",
    zero_row_tables: frozenset[str] = frozenset(
        {"bill_summaries", "diff_summaries", "financial_changes", "section_classifications"}
    ),
    corrupt_table_schema: str | None = None,
) -> dict[str, Any]:
    """Seed realistic pilot families (including split bill_sections, 0-row tables, list columns, and rulemaking)."""
    pub_families: dict[str, Any] = {}
    for idx, family in enumerate(fam for fam in families if fam != "rulemaking"):
        loaded = odcs_contracts.load_enrolled_family_contract(family)
        assert loaded is not None
        contract, _ = loaded
        gen_digest = sha256(f"{family}:{published_at}:{idx}".encode()).hexdigest()
        prefix = f"generations/{family}/{gen_digest}"
        art_doc = {"artifactDigest": f"sha256:{gen_digest}", "spec": {"family": family}}
        server.seed(f"{prefix}/artifact.json", json.dumps(art_doc).encode(), content_type="application/json")

        tables_entry: dict[str, Any] = {}
        for schema_obj in contract["schema"]:
            tname = schema_obj["name"]
            arrow_schema = odcs_contracts.odcs_schema_to_pyarrow(schema_obj)
            if corrupt_table_schema == tname:
                # Flip the first column's Arrow type to simulate unannounced upstream schema drift.
                first = arrow_schema[0]
                drifted_type = pa.string() if pa.types.is_integer(first.type) else pa.int64()
                write_schema = pa.schema([pa.field(first.name, drifted_type, nullable=first.nullable), *list(arrow_schema)[1:]])
            else:
                write_schema = arrow_schema

            if tname == "bill_sections":
                members_list: list[dict[str, Any]] = []
                total_bytes = 0
                total_rows = 0
                for congress in ("118", "119"):
                    raw = _parquet_bytes_for_schema(write_schema, rows=3)
                    rel = f"bill_sections/congress={congress}/part-000000.parquet"
                    server.seed(f"{prefix}/{rel}", raw)
                    members_list.append(
                        {
                            "key": rel,
                            "sha256": f"sha256:{sha256(raw).hexdigest()}",
                            "byteSize": len(raw),
                            "rows": 3,
                            "partition": {"congress": congress},
                        }
                    )
                    total_bytes += len(raw)
                    total_rows += 3
                tables_entry[f"{tname}.parquet"] = {
                    "byteSize": total_bytes,
                    "rows": total_rows,
                    "columns": [[f.name, str(f.type)] for f in arrow_schema],
                    "partitionColumns": ["congress"],
                    "members": members_list,
                }
            else:
                row_count = 0 if tname in zero_row_tables else 2
                raw = _parquet_bytes_for_schema(write_schema, rows=row_count)
                server.seed(f"{prefix}/{tname}.parquet", raw)
                tables_entry[f"{tname}.parquet"] = {
                    "byteSize": len(raw),
                    "rows": row_count,
                    "columns": [[f.name, str(f.type)] for f in arrow_schema],
                    "sha256": f"sha256:{sha256(raw).hexdigest()}",
                }

        pub_families[family] = {
            "prefix": prefix,
            "logicalId": f"urn:spicy-regs:family:{family}",
            "artifactDigest": f"sha256:{gen_digest}",
            "publishedAt": published_at,
            "tables": tables_entry,
        }

    # A partial catalog still reads the complete publication index.
    if "rulemaking" in families:
        for table in ("dockets", "documents", "federal_register", "fr_docket_links", "unified_agenda"):
            owner = table.replace("_", "-")
            pub_families.setdefault(owner, {
                "artifactDigest": "sha256:" + sha256(owner.encode()).hexdigest(),
                "tables": {table + ".parquet": {"sha256": "sha256:" + "a" * 64, "byteSize": 100}},
            })
    pub_doc = {"format": "spicy-regs-publication", "version": 2, "families": pub_families}
    pub_bytes = json.dumps(pub_doc, sort_keys=True).encode()
    pub_etag = server.seed(pub.INDEX_V2_KEY, pub_bytes, content_type="application/json", cache_control="no-store")

    rm_latest_bytes: bytes | None = None
    if "rulemaking" in families:
        loaded_rm = odcs_contracts.load_enrolled_family_contract("rulemaking")
        assert loaded_rm is not None
        rm_contract, _ = loaded_rm
        snap_id = "snapshot_test_0001"
        snap_prefix = f"materialized/rulemaking/snapshots/{snap_id}"
        rm_artifacts: dict[str, Any] = {}
        for schema_obj in rm_contract["schema"]:
            tname = schema_obj["name"]
            arrow_schema = odcs_contracts.odcs_schema_to_pyarrow(schema_obj)
            raw = _parquet_bytes_for_schema(arrow_schema, rows=2)
            rkey = f"{snap_prefix}/{tname}.parquet"
            server.seed(rkey, raw)
            rm_artifacts[f"{tname}.parquet"] = {
                "remote_key": rkey,
                "sha256": sha256(raw).hexdigest(),
                "bytes": len(raw),
                "rows": 2,
                "visibility": "public",
            }
        # Seed internal etl_receipts.parquet which MUST be excluded from the public DDK catalog!
        internal_raw = _parquet_bytes_for_schema(pa.schema([pa.field("receipt_id", pa.string())]), rows=1)
        internal_key = f"{snap_prefix}/etl_receipts.parquet"
        server.seed(internal_key, internal_raw)
        rm_artifacts["etl_receipts.parquet"] = {
            "remote_key": internal_key,
            "sha256": sha256(internal_raw).hexdigest(),
            "bytes": len(internal_raw),
            "rows": 1,
            "visibility": "internal",
        }
        rm_manifest = {
            "dataset": "rulemaking",
            "format_version": 2,
            "snapshot_id": snap_id,
            "asserted_at": rulemaking_asserted_at,
            "inputs": {"native_inputs": {
                key: {"publication": pub.table_pin(pub_doc, key + ".parquet")}
                for key in ("dockets", "documents", "federal_register", "fr_docket_links", "unified_agenda")
            }},
            "artifacts": rm_artifacts,
        }
        rm_manifest_bytes = json.dumps(rm_manifest, sort_keys=True).encode()
        rm_manifest_key = f"{snap_prefix}/manifest.json"
        server.seed(rm_manifest_key, rm_manifest_bytes, content_type="application/json")
        rm_latest = {
            "dataset": "rulemaking",
            "format_version": 2,
            "snapshot_id": snap_id,
            "manifest_key": rm_manifest_key,
            "manifest_sha256": sha256(rm_manifest_bytes).hexdigest(),
        }
        rm_latest_bytes = json.dumps(rm_latest, sort_keys=True).encode()
        server.seed(pub.SNAPSHOT_POINTER, rm_latest_bytes, content_type="application/json", cache_control="no-store")

    return {"pub_bytes": pub_bytes, "pub_etag": pub_etag, "rm_latest_bytes": rm_latest_bytes}


# ---------------------------------------------------------------------------
# 1. Unit & negative tests (work even without optional ddk-bridge installed)
# ---------------------------------------------------------------------------


def test_lazy_import_missing_ddk_gives_clear_import_error_hint(monkeypatch: pytest.MonkeyPatch) -> None:
    real_import = ddk_bridge.importlib.import_module

    def _missing_ddk(name: str, *args: Any, **kwargs: Any) -> Any:
        if name == "ddk.publication" or name.startswith("ddk."):
            raise ModuleNotFoundError("No module named 'ddk'")
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(ddk_bridge.importlib, "import_module", _missing_ddk)
    assert ddk_bridge.ddk_bridge_available() is False
    assert ddk_bridge._ddk_accepts_key_index_footer_sha256() is False
    with pytest.raises(ImportError, match="ddk-bridge"):
        ddk_bridge._load_ddk_publication()
    with pytest.raises(ImportError, match="ddk-bridge"):
        ddk_bridge._load_ddk_federation()
    fed_adapter = ddk_bridge.Boto3BridgeStorageAdapter(
        _LoopbackR2Server(), bucket="spicy-regs", bridge_prefix=ddk_bridge.FEDERATION_PREFIX,
    )
    with pytest.raises(ImportError, match="ddk-bridge"):
        fed_adapter.put_bytes(
            f"{ddk_bridge.FEDERATION_PREFIX}/objects/{'a' * 64}/profile.json", b"{}", if_none_match=True,
        )


def test_storage_adapter_hard_refuses_parquet_put_and_out_of_prefix_writes() -> None:
    srv = _LoopbackR2Server()
    adapter = ddk_bridge.Boto3BridgeStorageAdapter(srv, bucket="spicy-regs")

    # 1. Any .parquet PUT is hard-refused before touching S3 (both inside & outside bridge prefix).
    for bad_parquet_key in (
        "ddk-catalogs/spicy-regs/releases/" + "a" * 64 + "/members.parquet",
        "generations/amendments/" + "b" * 64 + "/amendments.parquet",
        "generations/bill-family/" + "b" * 64 + "/bill_sections/congress=119/part-000000.parquet",
    ):
        with pytest.raises(Exception) as exc_info:
            adapter.put_bytes(bad_parquet_key, b"PAR1", if_none_match=True)
        assert getattr(exc_info.value, "code", None) == "CATALOG-ZERO-COPY-VIOLATION"

    # 2. Any write outside ddk-catalogs/spicy-regs/ is hard-refused.
    for bad_key in (
        "publication.v2.json",
        "generations/amendments/" + "a" * 64 + "/artifact.json",
        "materialized/rulemaking/latest.json",
        "pins/archive-releases.json",
        "ddk-catalogs/congressional-tech/current.json",
        "ddk-catalogs/spicy-regs/stray.json",
    ):
        with pytest.raises(Exception) as exc_info:
            adapter.put_bytes(bad_key, b"{}", if_none_match=True)
        assert getattr(exc_info.value, "code", None) == "CATALOG-WRITE-OUTSIDE-PREFIX"

    # 3. Path traversal is refused.
    with pytest.raises(ValueError, match="Unsafe key"):
        adapter.put_bytes("ddk-catalogs/spicy-regs/../publication.v2.json", b"{}", if_none_match=True)

    # 4. Delete is always refused.
    with pytest.raises(Exception) as exc_info:
        adapter.delete_object(ddk_bridge.BRIDGE_POINTER_KEY)
    assert getattr(exc_info.value, "code", None) == "CATALOG-READONLY-DELETE"

    assert srv.put_log == []
    assert adapter.put_keys == []


def test_storage_adapter_enforces_cache_control_cas_and_verified_target_client(monkeypatch: pytest.MonkeyPatch) -> None:
    srv = _LoopbackR2Server()
    adapter = ddk_bridge.Boto3BridgeStorageAdapter(srv, bucket="spicy-regs")

    # Pointer write without CAS precondition is refused.
    with pytest.raises(Exception) as exc_info:
        adapter.put_bytes(ddk_bridge.BRIDGE_POINTER_KEY, b'{"release_id": "a"}')
    assert getattr(exc_info.value, "code", None) == "CATALOG-REMOTE-CONFLICT"

    # Pointer bootstrap sets Cache-Control: no-store + IfNoneMatch="*".
    res1 = adapter.put_bytes(
        ddk_bridge.BRIDGE_POINTER_KEY,
        b'{"release_id": "1"}',
        content_type="application/json",
        if_none_match=True,
    )
    assert res1["cacheControl"] == "no-store"
    assert srv.put_log[-1]["cache_control"] == "no-store"
    assert srv.put_log[-1]["if_none_match"] == "*"

    # Stale CAS ETag on pointer update is refused with CATALOG-REMOTE-CONFLICT.
    with pytest.raises(Exception) as exc_info:
        adapter.put_bytes(
            ddk_bridge.BRIDGE_POINTER_KEY,
            b'{"release_id": "2"}',
            content_type="application/json",
            if_match="deadbeef",
        )
    assert getattr(exc_info.value, "code", None) == "CATALOG-REMOTE-CONFLICT"

    # Valid CAS ETag advances pointer with no-store.
    res2 = adapter.put_bytes(
        ddk_bridge.BRIDGE_POINTER_KEY,
        b'{"release_id": "2"}',
        content_type="application/json",
        if_match=res1["etag"],
    )
    assert res2["etag"] != res1["etag"]
    assert srv.put_log[-1]["if_match"] == res1["etag"]

    # Immutable release artifact requires create-only if_none_match=True and sets immutable Cache-Control.
    rel_key = f"{ddk_bridge.BRIDGE_RELEASES_PREFIX}/{'a' * 64}/release.manifest.json"
    with pytest.raises(Exception) as exc_info:
        adapter.put_bytes(rel_key, b"{}", content_type="application/json", if_none_match=False)
    assert getattr(exc_info.value, "code", None) == "CATALOG-REMOTE-CONFLICT"

    rel_res = adapter.put_bytes(rel_key, b"{}", content_type="application/json", if_none_match=True)
    assert rel_res["cacheControl"] == "public, max-age=31536000, immutable"
    assert srv.put_log[-1]["cache_control"] == "public, max-age=31536000, immutable"
    assert srv.put_log[-1]["if_none_match"] == "*"

    # Duplicate create-only release PUT fails with CATALOG-REMOTE-CONFLICT (412).
    with pytest.raises(Exception) as exc_info:
        adapter.put_bytes(rel_key, b"{}", content_type="application/json", if_none_match=True)
    assert getattr(exc_info.value, "code", None) == "CATALOG-REMOTE-CONFLICT"

    # Default constructor delegates to r2.verified_target_client() and rejects mismatched bucket.
    monkeypatch.setattr(r2, "verified_target_client", lambda: (srv, r2.VERIFIED_BUCKET))
    verified_adapter = ddk_bridge.Boto3BridgeStorageAdapter()
    assert verified_adapter.bucket == r2.VERIFIED_BUCKET
    with pytest.raises(ValueError, match="verified target bucket"):
        ddk_bridge.Boto3BridgeStorageAdapter(bucket="wrong-bucket")


def test_anonymous_public_fetcher_sends_user_agent_avoids_waf_403_and_refuses_redirects() -> None:
    with _LoopbackR2Server(require_explicit_ua=True) as srv:
        srv.seed("probe.txt", b"0123456789abcdef", content_type="text/plain")
        srv.redirects["redir.txt"] = f"{srv.base_url}/probe.txt"

        # Bare urllib without custom User-Agent triggers simulated Cloudflare WAF 403 Error 1010.
        with pytest.raises(urllib.error.HTTPError) as exc_info:
            urllib.request.urlopen(f"{srv.base_url}/probe.txt", timeout=5)
        assert exc_info.value.code == 403

        # AnonymousPublicFetcher sets explicit User-Agent and exposes .user_agent.
        fetcher = ddk_bridge.AnonymousPublicFetcher(srv.base_url, allow_insecure_http=True)
        assert fetcher.user_agent == ddk_bridge.BRIDGE_USER_AGENT
        body, etag = fetcher("probe.txt")
        assert body == b"0123456789abcdef"
        assert etag is not None
        assert fetcher.get_range("probe.txt", 2, 5) == b"2345"
        head = fetcher.head_key("probe.txt")
        assert head["size"] == 16

        # 302 redirect is refused on both GET and HEAD.
        with pytest.raises(Exception) as get_redir:
            fetcher("redir.txt")
        assert getattr(get_redir.value, "code", None) == "CATALOG-REMOTE-REDIRECT"
        with pytest.raises(Exception) as head_redir:
            fetcher.head_key("redir.txt")
        assert getattr(head_redir.value, "code", None) == "CATALOG-REMOTE-REDIRECT"

        # Every fetcher request carried our explicit User-Agent.
        fetcher_calls = [entry for entry in srv.http_log if entry["user_agent"] == ddk_bridge.BRIDGE_USER_AGENT]
        assert len(fetcher_calls) == 5


def test_collector_handles_multipart_split_tiebreaker_internal_exclusion_and_deterministic_observed_at() -> None:
    with _LoopbackR2Server(require_explicit_ua=True) as srv:
        _seed_pilot_subset_bucket(
            srv,
            families=("bill-family", "rulemaking"),
            published_at="2026-11-28T05:46:05Z",
            rulemaking_asserted_at="2026-11-27T09:09:06Z",
        )
        # Mutate bill_sections in publication.v2.json to have TWO part files under congress=119 (fec-query pattern).
        pub_doc = json.loads(srv.objects[pub.INDEX_V2_KEY])
        bf = pub_doc["families"]["bill-family"]
        prefix = bf["prefix"]
        bs = bf["tables"]["bill_sections.parquet"]
        part0 = dict(bs["members"][1])  # congress=119/part-000000.parquet
        part1_raw = srv.objects[f"{prefix}/{part0['key']}"]
        part1_rel = "bill_sections/congress=119/part-000001.parquet"
        srv.seed(f"{prefix}/{part1_rel}", part1_raw)
        bs["members"].append(
            {
                "key": part1_rel,
                "sha256": part0["sha256"],
                "byteSize": len(part1_raw),
                "rows": part0["rows"],
                "partition": {"congress": "119"},
            }
        )
        bs["byteSize"] += len(part1_raw)
        bs["rows"] += part0["rows"]
        srv.seed(pub.INDEX_V2_KEY, json.dumps(pub_doc).encode(), content_type="application/json")

        collection = ddk_bridge.collect_pilot_external_tables(
            families=("bill-family", "rulemaking"),
            public_base_url=srv.base_url,
            allow_insecure_http=True,
        )
        assert collection.observed_at == "2026-11-28T05:46:05Z"
        table_map = {t.table_name: t for t in collection.tables}
        assert "etl_receipts" not in table_map
        assert "rulemaking_lifecycles" in table_map

        # Duplicate congress=119 partition triggered deterministic _part tie-breaker.
        bs_table = table_map["bill_sections"]
        assert bs_table.partition_keys == ("congress", "_part")
        assert [dict(m.partition_values) for m in bs_table.members] == [
            {"congress": "118", "_part": "part-000000"},
            {"congress": "119", "_part": "part-000000"},
            {"congress": "119", "_part": "part-000001"},
        ]


def test_collector_validates_rulemaking_pointer_and_members_json_digest() -> None:
    with _LoopbackR2Server(require_explicit_ua=True) as srv:
        _seed_pilot_subset_bucket(srv, families=("bill-family", "rulemaking"))

        # 1. members.json fallback checks membersDigest when present (passes on exact digest, fails on mismatch).
        pub_doc = json.loads(srv.objects[pub.INDEX_V2_KEY])
        bf = pub_doc["families"]["bill-family"]
        prefix = bf["prefix"]
        bs_members = bf["tables"]["bill_sections.parquet"].pop("members")
        bf["tables"]["bill_sections.parquet"]["layout"] = "split"
        members_payload = json.dumps({"tables": {"bill_sections.parquet": {"members": bs_members}}}).encode()
        srv.seed(f"{prefix}/members.json", members_payload, content_type="application/json")
        bf["membersDigest"] = f"sha256:{sha256(members_payload).hexdigest()}"
        srv.seed(pub.INDEX_V2_KEY, json.dumps(pub_doc).encode(), content_type="application/json")

        ok_col = ddk_bridge.collect_pilot_external_tables(
            families=("bill-family",),
            public_base_url=srv.base_url,
            allow_insecure_http=True,
        )
        assert any(t.table_name == "bill_sections" and len(t.members) == 2 for t in ok_col.tables)

        bf["membersDigest"] = "sha256:" + "0" * 64
        srv.seed(pub.INDEX_V2_KEY, json.dumps(pub_doc).encode(), content_type="application/json")
        with pytest.raises(ddk_bridge.BridgeError, match="members.json SHA-256"):
            ddk_bridge.collect_pilot_external_tables(
                families=("bill-family",),
                public_base_url=srv.base_url,
                allow_insecure_http=True,
            )

        # 2. rulemaking/latest.json rejects mismatched manifest_key, dataset, or format_version.
        rm_orig = json.loads(srv.objects[pub.SNAPSHOT_POINTER])
        for mutated, match in (
            ({**rm_orig, "manifest_key": "other/manifest.json"}, "manifest_key"),
            ({**rm_orig, "dataset": "other"}, "Unexpected dataset"),
            ({**rm_orig, "format_version": 99}, "Unsupported format_version"),
        ):
            srv.seed(pub.SNAPSHOT_POINTER, json.dumps(mutated).encode(), content_type="application/json")
            with pytest.raises(ddk_bridge.BridgeError, match=match):
                ddk_bridge.collect_pilot_external_tables(
                    families=("rulemaking",),
                    public_base_url=srv.base_url,
                    allow_insecure_http=True,
                )


def test_readonly_storage_url_ssrf_and_adapter_get_error_mapping() -> None:
    srv = _LoopbackR2Server()
    srv.seed("ddk-catalogs/spicy-regs/probe.json", b"{}", content_type="application/json")
    adapter = ddk_bridge.Boto3BridgeStorageAdapter(srv, bucket="spicy-regs")

    # 404 and 412 get_bytes mapping.
    with pytest.raises(Exception) as missing_err:
        adapter.get_bytes("ddk-catalogs/spicy-regs/absent.json")
    assert getattr(missing_err.value, "code", None) == "CATALOG-OBJECT-MISSING"

    with pytest.raises(Exception) as mutated_err:
        adapter.get_bytes("ddk-catalogs/spicy-regs/probe.json", if_match="wrong-etag")
    assert getattr(mutated_err.value, "code", None) == "CATALOG-UPSTREAM-MUTATED"

    # PublicHttpReadOnlyStorage always refuses put_bytes.
    fetcher = ddk_bridge.AnonymousPublicFetcher("https://data.spicygov.ai")
    ro = ddk_bridge.PublicHttpReadOnlyStorage(fetcher)
    with pytest.raises(Exception) as ro_err:
        ro.put_bytes(ddk_bridge.BRIDGE_POINTER_KEY, b"{}", if_none_match=True)
    assert getattr(ro_err.value, "code", None) == "CATALOG-READONLY-DRYRUN"

    # SSRF / credential / query / insecure HTTP validation.
    for bad_url in (
        "http://data.spicygov.ai",
        "http://127.0.0.1:8080",
        "https://user:pass@data.spicygov.ai",
        "https://data.spicygov.ai?x=1",
        "https://10.0.0.1",
        "https://169.254.169.254",
    ):
        with pytest.raises(ValueError):
            ddk_bridge.validate_public_base_url(bad_url, allow_insecure_http=False)


# ---------------------------------------------------------------------------
# 2. Hermetic loopback E2E & negative tests requiring optional ddk-bridge
# ---------------------------------------------------------------------------


def test_pilot_table_layers_covers_all_pilot_tables() -> None:
    from collections import Counter

    pilot_tables: list[str] = []
    for fam in odcs_contracts.PILOT_FAMILIES:
        loaded = odcs_contracts.load_enrolled_family_contract(fam)
        assert loaded is not None
        contract, _ = loaded
        pilot_tables.extend(obj["name"] for obj in contract["schema"])

    assert len(pilot_tables) == 41
    assert set(pilot_tables) == set(ddk_bridge.PILOT_TABLE_LAYERS)
    counts = Counter(cls.layer for cls in ddk_bridge.PILOT_TABLE_LAYERS.values())
    assert dict(counts) == {"original": 2, "source": 20, "extracted": 3, "linked": 12, "answers": 4}
    for tname, cls in ddk_bridge.PILOT_TABLE_LAYERS.items():
        assert cls == ddk_bridge.classify_table_layer(tname, require_explicit=True)
        assert cls.role in {"original", "source_record", "derived", "application", "evidence"}
        assert cls.origin in {"publisher", "third_party", "rule", "human", "model"}

    with pytest.raises(ddk_bridge.BridgeError, match="missing from TABLE_LAYERS"):
        ddk_bridge.classify_table_layer("unmapped_table", require_explicit=True)


def test_full_table_layers_cover_the_export_inventory() -> None:
    tables = {table for tables in odcs_contracts.FAMILY_TABLES.values() for table in tables}
    assert set(ddk_bridge.TABLE_LAYERS) == tables
    classify = ddk_bridge.classify_table_layer
    layer = ddk_bridge.TableLayerClassification
    assert classify("person_identity_decisions") == layer("linked", "evidence", "human")
    assert classify("cbo_data_snapshots") == layer("original", "evidence", "rule")
    assert classify("cbo_projection_error_summary_stats") == layer("source", "source_record", "publisher")


def _named_sources(*tables: tuple[str, str]) -> dict[str, list[str]]:
    collected: Any = [SimpleNamespace(family=family, table_name=name) for family, name in tables]
    stated = ddk_bridge._publisher_discovery(collected)
    return {
        record["target"]["dataset"]: [publisher["name"] for publisher in record["publishers"]]
        for record in stated["records"]
    }


def test_sources_are_named_by_table_then_family_and_left_out_when_unknown() -> None:
    assert _named_sources(
        ("bill-family", "cbo_estimate_cards"),
        ("fara", "fara_filings"),
        ("dockets", "dockets"),
        ("not-listed", "not_listed"),
    ) == {
        "dockets": ["Regulations.gov", "Mirrulations"],
        "cbo-estimate-cards": ["Congressional Budget Office"],
        "fara-filings": ["Department of Justice Foreign Agents Registration Act (FARA) filings"],
    }


def test_every_enrolled_table_with_sources_fits_the_discovery_limits() -> None:
    tables: Any = [
        SimpleNamespace(family=path.name.removesuffix(".odcs.json"), table_name=schema["name"])
        for path in sorted((odcs_contracts.DEFAULT_ODCS_DIR / "families").glob("*.odcs.json"))
        for schema in json.loads(path.read_text(encoding="utf-8"))["schema"]
    ]
    stated = ddk_bridge._publisher_discovery(tables)
    # The site reads at most 1,024 records, 20 publishers in each and 512 KiB in all.
    assert 300 < len(stated["records"]) <= 1024
    assert len(stated["records"]) == len({(table.family, table.table_name) for table in tables})
    assert all(len(record["publishers"]) <= 20 for record in stated["records"])
    assert all(item["url"].startswith("https://") for record in stated["records"] for item in record["publishers"])
    # DDK adds each table's contract to its record, about 350 bytes.
    assert len(json.dumps(stated)) + 350 * len(stated["records"]) < 512 * 1024


def test_derivations_and_read_presets_reference_known_tables_and_columns() -> None:
    all_derivs = ddk_bridge._all_derivations()
    assert len(all_derivs) >= 120
    for edge in all_derivs:
        assert {edge["upstream"], edge["downstream"]} <= ddk_bridge.TABLE_LAYERS.keys()

    for preset in ddk_bridge._READ_PRESETS:
        table = preset["dataset"]
        assert table in ddk_bridge.TABLE_LAYERS
        family = odcs_contracts.family_for_table(table)
        assert family is not None
        loaded = odcs_contracts.load_enrolled_family_contract(family)
        assert loaded is not None
        schema = odcs_contracts.contract_declared_schemas(loaded[0])[table]
        columns = set(preset["columns"])
        columns.update(item["column"] for item in preset.get("filters", []))
        columns.update(item["column"] for item in preset.get("sort", []))
        assert columns <= set(schema.names), preset["id"]

    for lk in ddk_bridge._LOOKUP_KEYS:
        table = lk["dataset"]
        assert table in ddk_bridge.TABLE_LAYERS
        family = odcs_contracts.family_for_table(table)
        assert family is not None
        loaded = odcs_contracts.load_enrolled_family_contract(family)
        assert loaded is not None
        schema = odcs_contracts.contract_declared_schemas(loaded[0])[table]
        assert set(lk["fields"]) <= set(schema.names), lk
        assert lk["cardinality"] in {"one-to-many", "partial", "many-to-many"}

    assert {
        ("cms_open_payments_summaries", ("native_id",)),
        ("cms_open_payments_summaries", ("npi",)),
        ("court_opinion_clusters", ("scdb_id",)),
        ("court_opinions", ("author_id",)),
        ("court_parentheticals", ("described_opinion_id",)),
        ("epa_frs_crosswalk", ("pgm_sys_acronym", "pgm_sys_id")),
        ("epa_sdwis_violations", ("pwsid", "submission_quarter")),
        ("epa_ucmr5_results", ("pwsid",)),
        ("fec_disbursements", ("payee_zip",)),
        ("fec_intercommittee_transactions", ("candidate_id",)),
        ("fec_receipts", ("contributor_zip",)),
        ("fec_receipts", ("other_native_id",)),
        ("fec_receipts", ("reporting_committee_id",)),
        ("hearing_transcripts", ("congress", "chamber", "event_id")),
        ("irs527_contributions", ("contributor_address_zip_code",)),
        ("lobbying_filings", ("client_id",)),
        ("lobbying_filings", ("registrant_id",)),
        ("lobbying_filings", ("registrant_zip",)),
        ("irs_eo_bmf", ("zip_code",)),
        ("sam_entities", ("zip_code",)),
        ("sam_opportunity_observations", ("naics_code_raw",)),
        ("usaspending_transactions", ("recipient_state_code",)),
        ("usaspending_transactions", ("recipient_uei",)),
        ("usda_rma_cause_of_loss_monthly", ("commodity_year", "county_fips")),
        ("usda_rma_cause_of_loss_monthly", ("county_fips_2020",)),
        ("usda_rma_cause_of_loss_monthly", ("county_fips_2022",)),
        ("usda_rma_cause_of_loss_monthly", ("state_abbr",)),
        ("usda_rma_cause_of_loss_monthly", ("state_fips",)),
        ("usda_rma_sob_county_crop", ("commodity_year", "county_fips")),
        ("usda_rma_sob_county_crop", ("county_fips_2020",)),
        ("usda_rma_sob_county_crop", ("county_fips_2022",)),
        ("usda_rma_sob_county_crop", ("state_abbr",)),
        ("usda_rma_sob_county_crop", ("state_fips",)),
    } <= set(key_index.SECOND_KEYS)
    for table, key_columns in key_index.SECOND_KEYS:
        family = odcs_contracts.family_for_table(table)
        assert family is not None
        loaded = odcs_contracts.load_enrolled_family_contract(family)
        assert loaded is not None
        schema = odcs_contracts.contract_declared_schemas(loaded[0])[table]
        for column in key_columns:
            key_index._unwrap_identity_type(schema.field(column).type, column)  # raises unless indexable
    assert len(set(key_index.SECOND_KEYS)) == len(key_index.SECOND_KEYS)

    for table, guidance in ddk_bridge._TABLE_SCOPE_GUIDANCE.items():
        assert table in ddk_bridge.TABLE_LAYERS
        assert guidance.get("limitations")


def _contract_properties(table: str) -> dict[str, Any]:
    family = odcs_contracts.family_for_table(table)
    assert family is not None
    loaded = odcs_contracts.load_enrolled_family_contract(family)
    assert loaded is not None
    schema = next(item for item in loaded[0]["schema"] if item["name"] == table)
    return {prop["name"]: prop for prop in schema["properties"]}


def test_linking_tables_are_known_and_their_copied_ids_link_to_a_single_key() -> None:
    assert ddk_bridge.LINKING_TABLES <= ddk_bridge.TABLE_LAYERS.keys()
    tables = {name for child, _, parent, _, _ in ddk_bridge._COPIED_ID_LINKS for name in (child, parent)}
    props = {table: _contract_properties(table) for table in tables}
    links = list(ddk_bridge._copied_id_relationships(props))
    assert len(links) == len(ddk_bridge._COPIED_ID_LINKS) == 5
    for child, column, parent, when, _ in ddk_bridge._COPIED_ID_LINKS:
        assert props[child][column]["logicalType"] == props[parent][column]["logicalType"]
        assert [name for name, prop in props[parent].items() if prop.get("primaryKey")] == [column]
        assert when is None or props[child][when["field"]]["logicalType"] == "string"
    resolved = {link["source"]["dataset"]: link["source"].get("when") for link in links}
    assert resolved["scorecard-member-links"] == {"field": "resolution_status", "equals": "resolved"}
    # A release without the other table, or without the column, states no link.
    assert not list(ddk_bridge._copied_id_relationships({"member_vote_terms": props["member_vote_terms"]}))


def test_catalog_links_reach_lists_and_columns_that_hold_two_kinds_of_id() -> None:
    tables = {name for link in ddk_bridge._CATALOG_LINKS for name in (link[0], link[2])}
    props = {table: _contract_properties(table) for table in tables}
    links = {link["id"]: link for link in ddk_bridge._copied_id_relationships(props)}
    assert len(links) == len(ddk_bridge._CATALOG_LINKS) == 10
    for child, path, parent, parent_column, when, _, _ in ddk_bridge._CATALOG_LINKS:
        source = props[child][path[0]["field"]]
        if {"each": True} in path:
            assert source["logicalType"] == "array"
            source = source["items"]
        assert source["logicalType"] == props[parent][parent_column]["logicalType"] == "string"
        assert when is None or when["field"] in props[child]
    dockets = links["urn:spicy-regs:rel:comment_periods:docket_ids:to:dockets:docket_id"]
    assert dockets["source"]["paths"] == [[{"field": "docket_ids"}, {"each": True}]]
    subjects = [link["source"]["when"]["equals"] for link in links.values()
                if link["source"]["paths"] == [[{"field": "subject_id"}]]]
    assert sorted(subjects) == ["candidate", "committee"]


def test_links_to_one_row_name_the_whole_declared_key() -> None:
    """DDK refuses the whole catalog (CATALOG-KEY-INCOMPLETE) for one link that says "one" about part of a key."""
    keys = {
        schema["name"]: ddk_bridge._odcs_primary_key_columns(schema)
        for path in (Path(__file__).parents[1] / "data_dictionary/odcs/families").glob("*.odcs.json")
        for schema in json.loads(path.read_bytes())["schema"]
    }
    tables = {ddk_bridge._normalize_dataset_alias(name): name for name in keys}
    props = {name: _contract_properties(name) for name in keys}
    for link in ddk_bridge._copied_id_relationships(props):
        key = keys[tables[link["target"]["dataset"]]]
        if link["cardinality"].endswith("_to_one") and key:
            assert tuple(path[0]["field"] for path in link["target"]["paths"]) == key, link["id"]


def test_other_agency_code_lists_are_not_linked_as_regulations_gov_codes() -> None:
    """Unified Agenda and OIRA use White House codes, and Grants.gov has its own, so a match can be another agency."""
    other_lists = {"unified_agenda", "oira_reviews", "oira_meetings", "grants_opportunity_observations"}
    assert not [
        link for link in ddk_bridge.CROSS_CATALOG_LINKS
        if link.source_table in other_lists and link.source_column == "agency_code"
    ]
    assert not [join for join in table_joins.JOINS if join.child in other_lists and join.parent == "agency_stats"]


def test_e2e_scope_guidance_and_lookup_keys_published_into_catalog() -> None:
    """Scope guidance, lookup-keys, and starter presets publish cleanly for nominations, funding, press & scorecards."""
    pytest.importorskip("ddk")
    families = (
        "nominations",
        "usaspending-awards",
        "usaspending-recipients",
        "grants-opportunities",
        "oira-reviews",
        "oira-meetings",
        "press-releases",
        "scorecards",
        "scorecard-analysis",
    )
    with _LoopbackR2Server(require_explicit_ua=True) as srv:
        _seed_pilot_subset_bucket(srv, families=families)
        adapter = ddk_bridge.Boto3BridgeStorageAdapter(srv, bucket="spicy-regs")
        fetcher = ddk_bridge.AnonymousPublicFetcher(srv.base_url, allow_insecure_http=True)
        receipt = ddk_bridge.publish_bridge(
            families=families,
            public_base_url=srv.base_url,
            storage=adapter,
            fetcher=fetcher,
            expected_prior_release_id="none",
            verify_member_bytes=False,
            schema_readback_mode="range",
            purge_pointer_cache=False,
            allow_insecure_http=True,
        )
        assert receipt["status"] == "committed"
        ptr_doc = json.loads(srv.objects[ddk_bridge.BRIDGE_POINTER_KEY])
        manifest_doc = json.loads(srv.objects[ptr_doc["release_manifest"]["remote_key"]])
        cat_art = next(a for a in manifest_doc["catalog_artifacts"] if a["name"] == "catalog.ddk.json")
        catalog_doc = json.loads(srv.objects[cat_art["remote_key"]])

        for alias, field in (("oira-reviews", "review_key"), ("oira-meetings", "meeting_key")):
            [identity] = [item for item in catalog_doc["identities"] if item["dataset"] == alias]
            assert (identity["kind"], identity["scope"]) == ("key", "dataset_version")
            [column] = identity["fields"]
            assert column["path"] == [{"field": field}] and not column["virtual"]

        lks = catalog_doc["extensions"]["urn:ddk:catalog:lookup-keys"]
        lk_pairs = {(entry["dataset"], tuple(entry["fields"]), entry["cardinality"]) for entry in lks}
        assert ("oira-reviews", ("rin",), "one-to-many") in lk_pairs
        assert ("grants-opportunity-observations", ("opportunity_number",), "one-to-many") in lk_pairs
        assert ("usaspending-awards", ("award_key",), "one-to-many") in lk_pairs
        assert ("usaspending-subawards", ("parent_award_key",), "one-to-many") in lk_pairs
        assert ("usaspending-recipients", ("uei",), "partial") in lk_pairs
        assert ("nominations", ("nomination_id",), "one-to-many") in lk_pairs
        assert ("press-releases", ("bill_id",), "partial") in lk_pairs
        assert ("scorecards", ("publisher_id",), "one-to-many") in lk_pairs
        assert ("scorecard-member-ratings", ("scorecard_id",), "one-to-many") in lk_pairs
        assert ("scorecard-member-links", ("bioguide_id",), "partial") in lk_pairs
        assert ("scorecard-action-comparisons", ("scorecard_id",), "one-to-many") in lk_pairs

        ds_by_alias = {ds["alias"]: ds for ds in catalog_doc["datasets"]}
        awards_desc = ds_by_alias["usaspending-awards"]["contract"]["description"]
        assert "Denali Commission" not in awards_desc["limitations"]
        assert "selected awarding agencies, fiscal years, and award families" in awards_desc["limitations"]
        assert "usaspending_archive_members" in awards_desc["limitations"]
        noms_desc = ds_by_alias["nominations"]["contract"]["description"]
        assert "108th Congress (2003) to the 119th" in noms_desc["limitations"]
        grants_desc = ds_by_alias["grants-opportunity-observations"]["contract"]["description"]
        assert "not grants that were awarded or paid" in grants_desc["limitations"]
        recip_desc = ds_by_alias["usaspending-recipients"]["contract"]["description"]
        assert "12 months before each update" in recip_desc["limitations"]
        press_desc = ds_by_alias["press-releases"]["contract"]["description"]
        assert "only the House and Senate Appropriations committees" in press_desc["limitations"]
        sc_desc = ds_by_alias["scorecards"]["contract"]["description"]
        assert "selected group of organizations" in sc_desc["limitations"]
        pub_desc = ds_by_alias["scorecard-publishers"]["contract"]["description"]
        assert "not every group that rates members of Congress" in pub_desc["limitations"]

        marked = {alias for alias, ds in ds_by_alias.items() if "kind:linking" in ds["contract"].get("tags", ())}
        assert marked == {"scorecard-item-links", "scorecard-member-links"}

        project_exts = catalog_doc["extensions"]["urn:ddk:catalog:assembly"]["projectExtensions"][0]["extensions"]
        preset_ids = {p["id"] for p in project_exts["urn:ddk:read-presets"]}
        assert {
            "recent-nominations",
            "recent-grants-opportunities",
            "top-usaspending-recipients",
            "oira-pending-reviews",
            "recent-appropriations-press-releases",
            "scorecard-publishers-directory",
            "published-scorecard-editions",
        } <= preset_ids


def test_table_contract_surfaces_data_quality_and_statutory_notices() -> None:
    """Contract descriptions carry table_metadata data_quality and statutory FEC/IRS 527 notices."""
    def _fake_table(table_name: str, contract: dict[str, Any] | None = None) -> ddk_bridge.CollectedTable:
        return ddk_bridge.CollectedTable(
            family="test",
            table_name=table_name,
            domain="spicygov",
            contract=contract or {"id": f"urn:test:{table_name}", "description": {"purpose": f"Table {table_name}"}},
            contract_path=Path(f"{table_name}.odcs.json"),
            contract_sha256="0" * 64,
            schema_obj={"name": table_name, "description": f"Schema {table_name}"},
            arrow_schema=pa.schema([pa.field("id", pa.string())]),
            partition_keys=(),
            members=(),
            generation_digest="0" * 64,
            published_at=None,
        )

    for table in ("cms_provider_owners", "sec_filings", "irs990_officers"):
        expected = ddk_bridge.odcs_contracts.load_table_metadata()[0][table]["limitations"]
        assert expected in ddk_bridge._table_contract_for_ddk(_fake_table(table))["description"]["limitations"]

    drug_filter = "WHERE benefit_year = 2024 AND aggregation_level = 'all_manufacturers'"
    for name, required in {
        "house_disbursements": "WHERE row_kind = 'transaction'",
        "senate_disbursements": "WHERE row_kind IN ('transaction', 'payroll')",
        "cms_part_d_drug_spending": drug_filter,
        "cms_medicaid_drug_spending": drug_filter,
        "cms_open_payments_summaries": "WHERE aggregation_level = 'states' AND payment_category = 'General'",
    }.items():
        desc = ddk_bridge._table_contract_for_ddk(_fake_table(name))["description"]
        assert required in desc["usage"] and required in desc["limitations"], name

    reviewed = ddk_bridge.publisher_terms._review()["records"]
    held = [record for record in reviewed if record.get("unknowns")]
    assert held
    metadata = ddk_bridge.odcs_contracts.load_table_metadata()[0]
    for record in held:
        name = record["target"]["definition"]["object"]
        desc = ddk_bridge._table_contract_for_ddk(_fake_table(name))["description"]
        for unknown in record["unknowns"]:
            assert unknown["reason"] in ddk_bridge._table_data_quality()[name]
            assert unknown["reason"] in desc["limitations"]
        if metadata[name].get("subject") == "spending":
            assert desc.get("usage") == ddk_bridge._TABLE_SCOPE_GUIDANCE[name]["usage"], name
            assert desc["usage"].strip(), name

    disclosure_tables = {
        "executive_disclosure_facts", "executive_disclosure_filings",
        "executive_disclosure_pages", "executive_disclosure_transactions",
        "house_disclosure_amendment_links", "house_disclosure_filings", "house_disclosure_pages",
        "house_disclosure_reports", "house_disclosure_transactions",
        "senate_disclosure_reports", "senate_disclosure_transactions",
    }
    notice = (
        "5 U.S.C. § 13107(c). Do not obtain or use covered reports for unlawful or commercial purposes, "
        "individual credit ratings or direct or indirect solicitation of money. Commercial exception for "
        "news and communications media informing the general public."
    )
    received = set()
    for name in ddk_bridge.odcs_contracts.load_table_metadata()[0]:
        description = ddk_bridge._table_contract_for_ddk(_fake_table(name))["description"]
        usage = description.get("usage", "")
        if "§ 13107(c)" in usage:
            assert description["limitations"].count(notice) == 1
            assert usage.count(notice) == usage.count("§ 13107(c)") == 1
            received.add(name)
    assert received == disclosure_tables

    ie = ddk_bridge._table_contract_for_ddk(_fake_table("fec_independent_expenditures"))
    ie_desc = ie["description"]
    assert "THE COMMITTEE OF 300 (C00874586)" in ie_desc["limitations"]
    assert "reporting_committee_id" in ie_desc["limitations"] and "form_type" in ie_desc["limitations"]
    assert "52 U.S.C. § 30111(a)(4)" in ie_desc["usage"]
    assert "11 CFR § 104.15" in ie_desc["usage"]

    # Existing scope guidance is preserved ahead of appended data_quality notes.
    receipts = ddk_bridge._table_contract_for_ddk(_fake_table("fec_receipts"))
    assert receipts["description"]["limitations"].startswith("Original, amended and corrected entries all appear")
    assert "Memo, subtotal and attribution flags" in receipts["description"]["limitations"]
    assert "52 U.S.C. § 30111(a)(4)" in receipts["description"]["usage"]
    for alias, notices in ddk_bridge._statutory_usage_notices().items():
        if alias.startswith("fec-"):
            description = ddk_bridge._table_contract_for_ddk(_fake_table(alias.replace("-", "_")))["description"]
            for text in notices:
                assert description["limitations"].count(text) == description["usage"].count(text) == 1
    assert "11 CFR § 104.15" in receipts["description"]["usage"]

    # Non-contributor IRS 527 disclosure tables surface only § 6104 public inspection (no contributor ban).
    for tbl in (
        "irs527_form8871",
        "irs527_form8872",
        "irs527_expenditures",
        "irs527_directors",
        "irs527_related_entities",
        "irs527_eains",
    ):
        desc = ddk_bridge._table_contract_for_ddk(_fake_table(tbl))["description"]
        assert "26 U.S.C. § 6104" in desc["usage"], tbl
        assert desc["limitations"].count("26 U.S.C. § 6104") == 1, tbl
        assert "contributor lists" not in desc["usage"], tbl
        assert "solicitation" not in desc["usage"], tbl
        assert "30111" not in desc["usage"], tbl
    f8872_limits = ddk_bridge._table_contract_for_ddk(_fake_table("irs527_form8872"))["description"]["limitations"]
    assert "WHERE is_latest_amendment" in f8872_limits
    assert "185,235 inner-join rows across 4,045 matched EINs (of 4,259 distinct Form 8872 EINs)" in f8872_limits

    # irs527_contributions surfaces § 6104 AND its explicit D36 project restriction once (no duplicate ban).
    contrib = ddk_bridge._table_contract_for_ddk(_fake_table("irs527_contributions"))
    contrib_usage = contrib["description"]["usage"]
    assert "WHERE is_latest_amendment" in contrib["description"]["limitations"]
    assert contrib["description"]["limitations"].count("26 U.S.C. § 6104") == 1
    assert "Project restriction on IRS § 527 donor lists." in contrib["description"]["limitations"]
    assert "26 U.S.C. § 6104" in contrib_usage
    assert "Project restriction on IRS § 527 donor lists." in contrib_usage
    assert "does not establish coverage by 52 U.S.C. § 30111(a)(4)" in contrib_usage
    assert contrib_usage.count("solicitation") == 1
    assert "contributor lists" not in contrib_usage

    # Non-disclosure transmission metadata stays free of disclosure statutory notices.
    tx = ddk_bridge._table_contract_for_ddk(_fake_table("irs527_transmissions"))
    assert "26 U.S.C. § 6104" not in tx["description"].get("usage", "")

    lobbying = ddk_bridge._table_contract_for_ddk(_fake_table("lobbying_filings"))
    assert "Do not sum income or expenses across rows" in lobbying["description"]["limitations"]

    tri = ddk_bridge._table_contract_for_ddk(_fake_table("epa_tri_releases"))
    assert "Rows mix Pounds and Grams" in tri["description"]["limitations"]

    for table_name, expected_fragment in (
        ("treasury_statement_periods", "fiscal_year_to_date"),
        ("cbo_revenue_detail", "Do not run `SUM(value)` across all rows"),
        ("cbo_long_term_budget", "Do not run `SUM(value)` across all rows"),
        ("grants_opportunity_observations", "Double-encoded semicolon-terminated HTML entities"),
    ):
        limits = ddk_bridge._table_contract_for_ddk(_fake_table(table_name))["description"]["limitations"]
        assert expected_fragment in limits, table_name

    # Whitespace-only additions must never clobber existing prose or produce empty strings.
    assert ddk_bridge._append_section("keep", "   ") == "keep"
    assert ddk_bridge._append_section(None, "   ") == ""


def test_e2e_contract_notices_published() -> None:
    """Published catalog.ddk.json carries valid non-empty limitations/usage without duplicate notices."""
    pytest.importorskip("ddk")
    families = ("irs-527", "fec-committees", "epa-tri", "executive-disclosures")
    with _LoopbackR2Server(require_explicit_ua=True) as srv:
        _seed_pilot_subset_bucket(srv, families=families)
        adapter = ddk_bridge.Boto3BridgeStorageAdapter(srv, bucket="spicy-regs")
        fetcher = ddk_bridge.AnonymousPublicFetcher(srv.base_url, allow_insecure_http=True)
        receipt = ddk_bridge.publish_bridge(
            families=families,
            public_base_url=srv.base_url,
            storage=adapter,
            fetcher=fetcher,
            expected_prior_release_id="none",
            verify_member_bytes=False,
            schema_readback_mode="range",
            purge_pointer_cache=False,
            allow_insecure_http=True,
        )
        assert receipt["status"] == "committed"
        ptr_doc = json.loads(srv.objects[ddk_bridge.BRIDGE_POINTER_KEY])
        manifest_doc = json.loads(srv.objects[ptr_doc["release_manifest"]["remote_key"]])
        cat_art = next(a for a in manifest_doc["catalog_artifacts"] if a["name"] == "catalog.ddk.json")
        catalog_doc = json.loads(srv.objects[cat_art["remote_key"]])
        ds_by_alias = {ds["alias"]: ds for ds in catalog_doc["datasets"]}

        for ds in ds_by_alias.values():
            desc = ds["contract"].get("description") or {}
            for key in ("purpose", "usage", "limitations"):
                if key in desc:
                    assert isinstance(desc[key], str) and desc[key].strip(), (ds["alias"], key)

        for table in odcs_contracts.FAMILY_TABLES["executive-disclosures"]:
            contract = ds_by_alias[table.replace("_", "-")]["contract"]
            assert "ddk-secondary-domain:SpicyEntities" not in contract["tags"]
            for field in ("limitations", "usage"):
                assert contract["description"][field].count("5 U.S.C. § 13107(c)") == 1

        fec_usage = ds_by_alias["fec-committees"]["contract"]["description"]["usage"]
        assert "52 U.S.C. § 30111(a)(4)" in fec_usage
        assert "11 CFR § 104.15" in fec_usage
        assert fec_usage.count("52 U.S.C. § 30111(a)(4)") == 1
        assert fec_usage.count("11 CFR § 104.15") == 1
        assert "52 U.S.C. § 30111(a)(4)" in ds_by_alias["fec-committees"]["contract"]["description"]["limitations"]

        c_desc = ds_by_alias["irs527-contributions"]["contract"]["description"]
        assert "WHERE is_latest_amendment" in c_desc["limitations"]
        assert c_desc["limitations"].count("26 U.S.C. § 6104") == 1
        assert "26 U.S.C. § 6104" in c_desc["usage"]
        assert c_desc["usage"].count("solicitation") == 1

        f8871_usage = ds_by_alias["irs527-form8871"]["contract"]["description"]["usage"]
        assert "26 U.S.C. § 6104" in f8871_usage
        assert "solicitation" not in f8871_usage

        tri_limits = ds_by_alias["epa-tri-releases"]["contract"]["description"]["limitations"]
        assert "Rows mix Pounds and Grams" in tri_limits


KEY_INDEX_FAMILIES = ("bill-family", "court-citations")
# These fixture families have two seeded primary indexes and the following linked columns.
EXPECTED_SECOND_KEYS = {
    "court-citation-map": [["cited_opinion_id"]],
    "court-citations": [["cluster_id"]],
    "court-parentheticals": [["described_opinion_id"], ["describing_opinion_id"]],
}
SECOND_KEY_COUNT = sum(map(len, EXPECTED_SECOND_KEYS.values()))


def _seed_key_indexes(srv: _LoopbackR2Server, collection: ddk_bridge.PilotCollection) -> dict[str, Any]:
    """Publish an index file and manifest entry for each second key and primary-key identity of ``collection``."""
    sections: dict[str, dict[str, Any]] = {"tables": {}, key_index.SECOND_KEYS_SECTION: {}}

    def add(section: str, name: str, table: ddk_bridge.CollectedTable, columns: list[str], **extra: Any) -> None:
        body = f"index of {name} by {columns}".encode()
        digest = sha256(body).hexdigest()
        srv.seed(f"key-indexes/v1/{digest}.parquet", body)
        sections[section][name] = {
            "key": f"key-indexes/v1/{digest}.parquet",
            "sha256": f"sha256:{digest}",
            "byteSize": len(body),
            "rows": sum(m.rows for m in table.members),
            "identity": columns,
            "members": [{"sha256": f"sha256:{m.sha256}", "rows": m.rows, "byteSize": m.size} for m in table.members],
            **extra,
        }

    tables = {table.table_name: table for table in collection.tables}
    for name in ("bill_sections", "court_citations"):
        add("tables", name, tables[name], [tables[name].arrow_schema.names[0]], unique=True)
    for name, columns in key_index.SECOND_KEYS:
        if name in tables:
            add(
                key_index.SECOND_KEYS_SECTION,
                key_index.index_id(name, columns),
                tables[name],
                list(columns),
                unique=False,
                footerSha256=sha256(f"footer:{name}:{columns}".encode()).hexdigest(),
            )
    return key_index.make_manifest(sections["tables"], sections[key_index.SECOND_KEYS_SECTION])


def test_key_indexes_are_listed_only_for_the_exact_files_the_release_pins(monkeypatch: pytest.MonkeyPatch) -> None:
    with _LoopbackR2Server(require_explicit_ua=True) as srv:
        _seed_pilot_subset_bucket(srv, families=KEY_INDEX_FAMILIES)
        fetcher = ddk_bridge.AnonymousPublicFetcher(srv.base_url, allow_insecure_http=True)
        collection = ddk_bridge.collect_pilot_external_tables(
            families=KEY_INDEX_FAMILIES, public_base_url=srv.base_url, fetcher=fetcher, allow_insecure_http=True,
        )
        # The seeded bill_sections parts hold identical bytes. Tell them apart, or their order could not matter.
        collection = replace(collection, tables=tuple(
            replace(t, members=(replace(t.members[0], sha256="1" * 64), *t.members[1:]))
            if t.table_name == "bill_sections" else t for t in collection.tables
        ))
        sizes = {t.table_name: sum(m.size for m in t.members) for t in collection.tables}
        manifest = _seed_key_indexes(srv, collection)
        second = manifest[key_index.SECOND_KEYS_SECTION]
        everything = {
            "bill-sections": [manifest["tables"]["bill_sections"]["identity"]],
            **EXPECTED_SECOND_KEYS,
            "court-citations": sorted([
                manifest["tables"]["court_citations"]["identity"], *EXPECTED_SECOND_KEYS["court-citations"],
            ]),
        }
        # Only these two identities are large enough to list here.
        monkeypatch.setattr(
            ddk_bridge, "KEY_INDEX_IDENTITY_MIN_BYTES", min(sizes["bill_sections"], sizes["court_citations"])
        )
        large = {name for name, size in sizes.items() if size >= ddk_bridge.KEY_INDEX_IDENTITY_MIN_BYTES}
        unindexed = sorted(large - {"bill_sections", "court_citations"})

        def collect(changed: dict[str, Any]) -> tuple[dict[str, list], dict[str, Any], list[dict[str, Any]]]:
            srv.seed(key_index.MANIFEST_KEY, json.dumps(changed).encode())
            extension, report = ddk_bridge.collect_key_indexes(collection, fetcher)
            indexes = extension["indexes"] if extension else []
            listed: dict[str, list] = {}
            for index in indexes:
                listed.setdefault(index["dataset"], []).append(index["columns"])
            assert report["matched"] == len(indexes)
            return {name: sorted(keys) for name, keys in listed.items()}, report, indexes

        listed, report, indexes = collect(manifest)
        assert listed == everything
        assert set(report["absent_reasons"]) == set(unindexed)
        assert set(report["absent_reasons"].values()) <= {"missing_manifest_entry", "no_declared_identity"}
        assert report == {
            "manifest": "read",
            "matched": sum(map(len, everything.values())),
            "mismatched": [],
            "absent": unindexed,
            "unlistable": [],
            "absent_reasons": report["absent_reasons"],
        }
        entry = second["court_citation_map.cited_opinion_id"]
        assert [i for i in indexes if i["dataset"] == "court-citation-map"] == [{
            "dataset": "court-citation-map",
            "columns": ["cited_opinion_id"],
            "url": f"{srv.base_url}/{entry['key']}",
            "sha256": entry["sha256"].removeprefix("sha256:"),
            "byteSize": entry["byteSize"],
            "rows": entry["rows"],
            "unique": False,
            **({"footerSha256": entry["footerSha256"]} if find_spec("ddk") is not None else {}),
        }]
        assert [i["unique"] for i in indexes if i["dataset"] == "bill-sections"] == [True]

        def changed_entry(section: str, name: str, **change: Any) -> dict[str, Any]:
            return {**manifest, section: {**manifest[section], name: {**manifest[section][name], **change}}}

        # The same files in another order put every row position in the wrong place.
        members = manifest["tables"]["bill_sections"]["members"]
        for bad in (members[::-1], members[:1], [{**members[0], "rows": 4}, members[1]],
                    [{**members[0], "byteSize": 1}, members[1]], [{**members[0], "sha256": "sha256:" + "0" * 64}, members[1]]):
            listed, report, _ = collect(changed_entry("tables", "bill_sections", members=bad))
            assert listed == {k: v for k, v in everything.items() if k != "bill-sections"}
            assert len(report["mismatched"]) == 1 and report["mismatched"][0].startswith("bill_sections.")

        # A column the public contract lacks, and more columns than the extension allows.
        for columns in (["cited_opinion_id", "internal_note"], [f"c{i}" for i in range(9)]):
            listed, report, _ = collect(changed_entry("tables", "court_citations", identity=columns))
            assert listed["court-citations"] == [["cluster_id"]]
            assert report["unlistable"] == [".".join(["court_citations", *columns])]

        # No entry, and an entry whose file is gone.
        no_entry = {k: v for k, v in second.items() if k != "court_citations.cluster_id"}
        _, report, _ = collect({**manifest, key_index.SECOND_KEYS_SECTION: no_entry})
        assert "court_citations.cluster_id" in report["absent"]
        # A file of another size is not the file the entry describes.
        for body in (b"short", None):
            srv.seed(entry["key"], body) if body else srv.objects.pop(entry["key"])
            listed, report, _ = collect(manifest)
            assert "court-citation-map" not in listed and "court_citation_map.cited_opinion_id" in report["absent"]


def test_only_a_refusal_of_the_key_indexes_builds_the_catalog_again_without_them(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    offered = {"schemaVersion": 1, "indexes": [{"dataset": "a"}, {"dataset": "b"}]}
    attempts: list[Any] = []
    collection: Any = None

    def run(*problems: Exception) -> dict[str, Any]:
        """Build with ``offered``; each attempt raises the next of ``problems`` while any remain."""
        remaining = list(problems)

        def build(collection: Any, *, key_indexes: Any = None, **options: Any) -> Any:
            attempts.append(key_indexes)
            if remaining:
                raise remaining.pop(0)
            extensions = {ddk_bridge.KEY_INDEXES_EXT: key_indexes} if key_indexes else {}
            (tmp_path / "catalog.ddk.json").write_text(json.dumps({"extensions": extensions}))
            return SimpleNamespace(catalog_dir=tmp_path)

        attempts.clear()
        monkeypatch.setattr(ddk_bridge, "build_pilot_bridge_bundle", build)
        report: dict[str, Any] = {}
        ddk_bridge._build_bundle_with_key_indexes(collection, offered, report)
        return report

    assert run() == {"listed": 2} and attempts == [offered]

    refused = ddk_bridge._catalog_error("CATALOG-KEY-INDEX", "entry 1 is bad")
    report = run(refused)
    assert attempts == [offered, None] and report["listed"] == 0
    assert report["refused"].startswith("CATALOG-KEY-INDEX: ") and "entry 1 is bad" in report["refused"]

    # Any other error stops the publish at once, even if its message names the extension.
    for code in ("CATALOG-PUBLICATION", "CATALOG-DISCLOSURE", "CATALOG-REMOTE-IO"):
        other = ddk_bridge._catalog_error(code, f"stop {ddk_bridge.KEY_INDEXES_EXT}")
        with pytest.raises(type(other), match="stop"):
            run(other)
        assert attempts == [offered]
    # So does an error in the second build, and there is no third.
    with pytest.raises(type(refused), match="stop"):
        run(refused, ddk_bridge._catalog_error("CATALOG-KEY-INDEX", "stop"))
    assert attempts == [offered, None]

    # Missing or null extensions block in catalog.ddk.json does not raise KeyError/AttributeError.
    def build_no_ext(collection: Any, *, key_indexes: Any = None, **options: Any) -> Any:
        (tmp_path / "catalog.ddk.json").write_text(json.dumps({"extensions": None}))
        return SimpleNamespace(catalog_dir=tmp_path)

    monkeypatch.setattr(ddk_bridge, "build_pilot_bridge_bundle", build_no_ext)
    no_ext_report: dict[str, Any] = {}
    ddk_bridge._build_bundle_with_key_indexes(collection, None, no_ext_report)
    assert no_ext_report == {"listed": 0}


def test_key_indexes_isolate_malformed_entries_truthful_unique_and_footer_gating(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with _LoopbackR2Server(require_explicit_ua=True) as srv:
        _seed_pilot_subset_bucket(srv, families=KEY_INDEX_FAMILIES)
        fetcher = ddk_bridge.AnonymousPublicFetcher(srv.base_url, allow_insecure_http=True)
        collection = ddk_bridge.collect_pilot_external_tables(
            families=KEY_INDEX_FAMILIES, public_base_url=srv.base_url, fetcher=fetcher, allow_insecure_http=True,
        )
        sizes = {t.table_name: sum(m.size for m in t.members) for t in collection.tables}
        monkeypatch.setattr(
            ddk_bridge, "KEY_INDEX_IDENTITY_MIN_BYTES", min(sizes["bill_sections"], sizes["court_citations"])
        )
        base_manifest = _seed_key_indexes(srv, collection)
        total = len(base_manifest["tables"]) + SECOND_KEY_COUNT
        valid_cc = dict(base_manifest["tables"]["court_citations"])
        valid_sk = dict(base_manifest[key_index.SECOND_KEYS_SECTION]["court_citation_map.cited_opinion_id"])

        # 1. Per-entry isolation: ANY malformed entry on one key routes only itself into unlistable;
        #    every remaining valid index still loads without throwing KeyError/TypeError.
        malformed_tables_cases: list[Any] = [
            "corrupted-string",
            {},
            {**valid_cc, "identity": "id"},
            {**valid_cc, "identity": [123]},
            {**valid_cc, "identity": []},
            {**valid_cc, "identity": ["citation_id", "citation_id"]},
            {**valid_cc, "members": "not-a-list"},
            {**valid_cc, "members": [{"rows": 2}]},
            {**valid_cc, "rows": 0},
            {**valid_cc, "rows": True},
            {**valid_cc, "rows": valid_cc["rows"] + 1},
            {**valid_cc, "byteSize": 0},
            {**valid_cc, "byteSize": True},
            {**valid_cc, "sha256": "not-hex"},
            {k: v for k, v in valid_cc.items() if k != "key"},
            {**valid_cc, "key": "key-indexes/v1/" + "0" * 64 + ".parquet"},
            {**valid_cc, "unique": "yes"},
            {**valid_cc, "footerSha256": "bad-digest"},
        ]
        for bad_entry in malformed_tables_cases:
            mutated = {
                **base_manifest,
                "tables": {**base_manifest["tables"], "court_citations": bad_entry},
            }
            srv.seed(key_index.MANIFEST_KEY, json.dumps(mutated).encode())
            ext, report = ddk_bridge.collect_key_indexes(collection, fetcher)
            assert ext is not None
            assert report["matched"] == total - 1, (bad_entry, report)
            assert len(report["unlistable"]) == 1, (bad_entry, report)
            assert set(report["unlistable_reasons"]) == set(report["unlistable"])

        # Nested (non-scalar) column on bill_sections (match_path) is caught as unlistable.
        bs_valid = base_manifest["tables"]["bill_sections"]
        nested_mutated = {
            **base_manifest,
            "tables": {**base_manifest["tables"], "bill_sections": {**bs_valid, "identity": ["match_path"]}},
        }
        srv.seed(key_index.MANIFEST_KEY, json.dumps(nested_mutated).encode())
        ext, report = ddk_bridge.collect_key_indexes(collection, fetcher)
        assert ext is not None and report["matched"] == total - 1
        assert report["unlistable"] == ["bill_sections.match_path"]
        assert "not scalar" in report["unlistable_reasons"]["bill_sections.match_path"]

        # secondKeys malformed cases: identity != declared columns, missing unique, non-bool unique, non-object.
        for bad_sk in (
            "not-an-object",
            {**valid_sk, "identity": ["citing_opinion_id"]},
            {k: v for k, v in valid_sk.items() if k != "unique"},
            {**valid_sk, "unique": 1},
        ):
            mutated = {
                **base_manifest,
                key_index.SECOND_KEYS_SECTION: {
                    **base_manifest[key_index.SECOND_KEYS_SECTION],
                    "court_citation_map.cited_opinion_id": bad_sk,
                },
            }
            srv.seed(key_index.MANIFEST_KEY, json.dumps(mutated).encode())
            ext, report = ddk_bridge.collect_key_indexes(collection, fetcher)
            assert ext is not None and report["matched"] == total - 1
            assert report["unlistable"] == ["court_citation_map.cited_opinion_id"]

        # 2. Truthful unique on tables entries: False stays False, omitted becomes False (not True).
        for table_entry in ({**valid_cc, "unique": False}, {k: v for k, v in valid_cc.items() if k != "unique"}):
            mutated = {**base_manifest, "tables": {**base_manifest["tables"], "court_citations": table_entry}}
            srv.seed(key_index.MANIFEST_KEY, json.dumps(mutated).encode())
            ext, report = ddk_bridge.collect_key_indexes(collection, fetcher)
            assert ext is not None and report["matched"] == total
            cc_primary = [
                i for i in ext["indexes"]
                if i["dataset"] == "court-citations" and i["columns"] == valid_cc["identity"]
            ]
            assert len(cc_primary) == 1 and cc_primary[0]["unique"] is False

        # 3. The bridge release installs DDK 0.3.2. Core CI intentionally omits this optional dependency.
        srv.seed(key_index.MANIFEST_KEY, json.dumps(base_manifest).encode())
        current, _ = ddk_bridge.collect_key_indexes(collection, fetcher)
        assert current is not None
        sk_entry, = [i for i in current["indexes"] if i["dataset"] == "court-citation-map"]
        if find_spec("ddk") is not None:
            assert sk_entry["footerSha256"] == valid_sk["footerSha256"]
        else:
            assert all("footerSha256" not in idx for idx in current["indexes"])

        def _reject_footer(raw: Any) -> Any:
            raise ValueError("footerSha256 unsupported")

        with monkeypatch.context() as mp:
            legacy = SimpleNamespace(_validate_key_indexes=_reject_footer)
            mp.setattr(ddk_bridge, "_load_ddk_publication", lambda: legacy)
            ext_legacy, _ = ddk_bridge.collect_key_indexes(collection, fetcher)
            assert ext_legacy is not None
            assert ext_legacy["indexes"] == [
                {key: value for key, value in idx.items() if key != "footerSha256"}
                for idx in current["indexes"]
            ]

        # 4. Poisoned tables entry cannot shadow valid secondKeys entry on the same (dataset, columns).
        valid_cc_sk = base_manifest[key_index.SECOND_KEYS_SECTION]["court_citations.cluster_id"]
        poisoned_shadow = {
            **base_manifest,
            "tables": {
                **base_manifest["tables"],
                "court_citations": {**valid_cc_sk, "byteSize": -1},
            },
        }
        srv.seed(key_index.MANIFEST_KEY, json.dumps(poisoned_shadow).encode())
        ext_shadow, rep_shadow = ddk_bridge.collect_key_indexes(collection, fetcher)
        assert ext_shadow is not None
        assert rep_shadow["matched"] == total - 1
        assert any(
            i["dataset"] == "court-citations" and i["columns"] == ["cluster_id"]
            for i in ext_shadow["indexes"]
        )
        assert "court_citations.cluster_id" in rep_shadow["unlistable"]

        # 5. Machine-readable absent_reasons distinguish schema exclusions, rulemaking snapshots,
        #    missing manifest entries, and missing R2 objects.
        bill_table = next(t for t in collection.tables if t.table_name == "bill_sections")
        fec_cols = key_index._load_table_metadata()["fec_record_evidence"]["identity_columns"]
        synthetic_cols = [
            replace(
                bill_table,
                members=(replace(bill_table.members[0], size=100),),
            ),
            replace(
                bill_table,
                table_name="grants_opportunity_observations",
                family="grants-opportunities",
                members=(replace(bill_table.members[0], size=100),),
            ),
            replace(
                bill_table,
                table_name="fec_record_evidence",
                family="fec",
                arrow_schema=pa.schema([pa.field(c, pa.string()) for c in fec_cols]),
                schema_obj={"properties": [{"name": c} for c in fec_cols]},
                members=(replace(bill_table.members[0], size=100),),
            ),
            replace(
                bill_table,
                table_name="rulemaking_dockets",
                family="rulemaking",
                members=(replace(bill_table.members[0], size=100),),
            ),
        ]
        synth_collection = replace(collection, tables=tuple(synthetic_cols))
        monkeypatch.setattr(ddk_bridge, "KEY_INDEX_IDENTITY_MIN_BYTES", 10)
        srv.seed(
            key_index.MANIFEST_KEY,
            json.dumps(
                {
                    **base_manifest,
                    "tables": {},
                    key_index.SECOND_KEYS_SECTION: {"court_citation_map.cited_opinion_id": valid_sk},
                }
            ).encode(),
        )
        _, synth_rep = ddk_bridge.collect_key_indexes(synth_collection, fetcher)
        assert synth_rep["absent_reasons"]["bill_sections"] == "missing_manifest_entry"
        assert synth_rep["absent_reasons"]["grants_opportunity_observations"] == "no_declared_identity"
        assert synth_rep["absent_reasons"]["fec_record_evidence"] == "identity_exceeds_max_columns"
        assert synth_rep["absent_reasons"]["rulemaking_dockets"] == "rulemaking_snapshot_not_in_publication_v2"
        srv.objects.pop(valid_sk["key"])
        srv.seed(key_index.MANIFEST_KEY, json.dumps(base_manifest).encode())
        _, r2_miss_rep = ddk_bridge.collect_key_indexes(collection, fetcher)
        assert r2_miss_rep["absent_reasons"]["court_citation_map.cited_opinion_id"] == "missing_r2_object"


def test_publish_bridge_reads_key_indexes_from_origin_while_dry_run_uses_fetcher(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pytest.importorskip("ddk")
    with _LoopbackR2Server(require_explicit_ua=True) as srv:
        _seed_pilot_subset_bucket(srv, families=KEY_INDEX_FAMILIES)
        fetcher = ddk_bridge.AnonymousPublicFetcher(srv.base_url, allow_insecure_http=True)
        collection = ddk_bridge.collect_pilot_external_tables(
            families=KEY_INDEX_FAMILIES, public_base_url=srv.base_url, fetcher=fetcher, allow_insecure_http=True,
        )
        fresh_manifest = _seed_key_indexes(srv, collection)
        # Re-point index URLs to public origin so DDK allows them inside publish/dry-run.
        adapter = ddk_bridge.Boto3BridgeStorageAdapter(srv, bucket="spicy-regs")
        # Origin has fresh_manifest; simulate stale 60s CDN cache on fetcher returning empty/404 for MANIFEST_KEY.
        origin_bytes = json.dumps(fresh_manifest).encode()
        srv.seed(key_index.MANIFEST_KEY, origin_bytes)

        orig_get = adapter.get_bytes

        def origin_get_bytes(key: str, **kwargs: Any) -> bytes:
            if key == key_index.MANIFEST_KEY:
                return origin_bytes
            return orig_get(key, **kwargs)

        monkeypatch.setattr(adapter, "get_bytes", origin_get_bytes)
        # Make HTTP fetcher return stale 404/empty manifest so CDN race would miss all indexes!
        srv.objects.pop(key_index.MANIFEST_KEY)

        dry = ddk_bridge.dry_run_bridge(
            families=KEY_INDEX_FAMILIES,
            public_base_url=srv.base_url,
            storage=adapter,
            fetcher=fetcher,
            expected_prior_release_id="none",
            allow_insecure_http=True,
        )
        assert dry["key_indexes"]["manifest"].startswith("unavailable (")
        assert dry["key_indexes"]["matched"] == 0

        dp = ddk_bridge._load_ddk_publication()
        orig_build = dp.build_external_generation_bundle

        def rewrite_index_urls(**kwargs: Any) -> Any:
            ext = (kwargs.get("extensions") or {}).get(ddk_bridge.KEY_INDEXES_EXT)
            if ext:
                for entry in ext.get("indexes", ()):
                    entry["url"] = entry["url"].replace(srv.base_url, ddk_bridge.DEFAULT_PUBLIC_BASE_URL)
            return orig_build(**kwargs)

        with pytest.MonkeyPatch.context() as patch:
            patch.setattr(dp, "build_external_generation_bundle", rewrite_index_urls)
            receipt = ddk_bridge.publish_bridge(
                families=KEY_INDEX_FAMILIES,
                public_base_url=srv.base_url,
                storage=adapter,
                fetcher=fetcher,
                expected_prior_release_id="none",
                purge_pointer_cache=False,
                allow_insecure_http=True,
            )
        assert receipt["status"] == "committed"
        assert receipt["key_indexes"]["manifest"] == "read"
        assert receipt["key_indexes"]["matched"] == SECOND_KEY_COUNT
        assert receipt["key_indexes"]["listed"] == SECOND_KEY_COUNT


def test_catalog_publishes_without_key_indexes_when_the_manifest_is_unusable(tmp_path: Path) -> None:
    """Every state of the index manifest ends in a published catalog; the receipt says which indexes it names."""
    pytest.importorskip("ddk")
    with _LoopbackR2Server(require_explicit_ua=True) as srv:
        _seed_pilot_subset_bucket(srv, families=KEY_INDEX_FAMILIES)
        fetcher = ddk_bridge.AnonymousPublicFetcher(srv.base_url, allow_insecure_http=True)
        dp = ddk_bridge._load_ddk_publication()
        offered: list[dict[str, Any]] = []
        refusal = [ddk_bridge._catalog_error("CATALOG-KEY-INDEX", "entry 1 is bad")]
        build = dp.build_external_generation_bundle

        def record(**kwargs: Any) -> Any:
            offered.append(kwargs["extensions"] or {})
            if refusal and ddk_bridge.KEY_INDEXES_EXT in offered[-1]:
                raise refusal[0]
            # DDK refuses a loopback index URL, so give it the public origin.
            for index in offered[-1].get(ddk_bridge.KEY_INDEXES_EXT, {}).get("indexes", ()):
                index["url"] = index["url"].replace(srv.base_url, ddk_bridge.DEFAULT_PUBLIC_BASE_URL)
            return build(**kwargs)

        def publish() -> dict[str, Any]:
            return ddk_bridge.publish_bridge(
                families=KEY_INDEX_FAMILIES, public_base_url=srv.base_url,
                storage=ddk_bridge.Boto3BridgeStorageAdapter(srv, bucket="spicy-regs"), fetcher=fetcher,
                purge_pointer_cache=False, allow_insecure_http=True,
            )

        with pytest.MonkeyPatch.context() as patch:
            patch.setattr(dp, "build_external_generation_bundle", record)
            for body in (None, b"<html>not found</html>", b"[]", b'{"format": "spicy-regs-key-indexes", "version": 2}'):
                if body is not None:
                    srv.seed(key_index.MANIFEST_KEY, body)
                receipt = publish()
                assert receipt["status"] in {"committed", "idempotent"}, receipt["status"]
                assert receipt["key_indexes"]["manifest"].startswith("unavailable (")
                assert receipt["key_indexes"]["matched"] == receipt["key_indexes"]["listed"] == 0
                assert ddk_bridge.KEY_INDEXES_EXT not in offered[-1]

            collection = ddk_bridge.collect_pilot_external_tables(
                families=KEY_INDEX_FAMILIES, public_base_url=srv.base_url, fetcher=fetcher, allow_insecure_http=True,
            )
            srv.seed(key_index.MANIFEST_KEY, json.dumps(_seed_key_indexes(srv, collection)).encode())
            receipt = publish()
            assert receipt["status"] in {"committed", "idempotent"}
            assert receipt["key_indexes"]["refused"].startswith("CATALOG-KEY-INDEX: ")
            assert (receipt["key_indexes"]["matched"], receipt["key_indexes"]["listed"]) == (SECOND_KEY_COUNT, 0)
            assert ddk_bridge.KEY_INDEXES_EXT in offered[-2] and ddk_bridge.KEY_INDEXES_EXT not in offered[-1]
            refusal.clear()
            receipt = publish()
            assert "refused" not in receipt["key_indexes"]
        extension = offered[-1][ddk_bridge.KEY_INDEXES_EXT]
        assert set(extension) == {"schemaVersion", "indexes"} and extension["schemaVersion"] == 1
        assert receipt["key_indexes"]["matched"] == len(extension["indexes"]) == SECOND_KEY_COUNT
        pointer = json.loads(srv.objects[ddk_bridge.BRIDGE_POINTER_KEY])
        catalog = json.loads(srv.objects[f"{ddk_bridge.BRIDGE_RELEASES_PREFIX}/{pointer['release_id']}/catalog/catalog.ddk.json"])
        published = catalog["extensions"].get(ddk_bridge.KEY_INDEXES_EXT, {"indexes": []})["indexes"]
        # The receipt must say which happened.
        assert receipt["key_indexes"]["listed"] == len(published)
        assert published == extension["indexes"]


def test_public_bridge_advertises_federation_without_changing_release(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The scheduled bridge rebuilds current.json. Only that pointer gains discovery."""
    pytest.importorskip("ddk")
    with _LoopbackR2Server(require_explicit_ua=True) as srv:
        families = ("members",)
        _seed_pilot_subset_bucket(srv, families=families)
        adapter = ddk_bridge.Boto3BridgeStorageAdapter(srv, bucket="spicy-regs")
        collection = ddk_bridge.collect_pilot_external_tables(
            families=families, public_base_url=srv.base_url, allow_insecure_http=True,
        )

        def build(name: str):
            return ddk_bridge.build_pilot_bridge_bundle(
                collection, output_dir=tmp_path / name, storage=adapter, allow_insecure_http=True,
            )

        preview = build("preview")
        before = json.loads(preview.plan.pointer_bytes)
        assert "federation" not in before
        monkeypatch.setattr(ddk_bridge, "DEFAULT_PUBLIC_BASE_URL", srv.base_url)
        public = build("public")
        after = json.loads(public.plan.pointer_bytes)
        assert after.pop("federation")["url"] == "https://data.spicygov.ai/ddk-catalogs/federation/current.json"
        assert after == before
        assert public.lock_sha256 == preview.lock_sha256
        assert public.plan.manifest_bytes == preview.plan.manifest_bytes
        assert srv.put_log == []


def test_e2e_loopback_pilot_subset_dry_run_publish_full_and_range_readback() -> None:
    """32-table pilot subset (split bill_sections, list columns, 0-row tables, rulemaking minus etl_receipts)."""
    pytest.importorskip("ddk")
    families = ("amendments", "members", "bill-family", "rulemaking")

    with _LoopbackR2Server(require_explicit_ua=True) as srv:
        seeded = _seed_pilot_subset_bucket(srv, families=families)
        adapter = ddk_bridge.Boto3BridgeStorageAdapter(srv, bucket="spicy-regs")
        fetcher = ddk_bridge.AnonymousPublicFetcher(srv.base_url, allow_insecure_http=True)

        # 1. Dry-run succeeds with ZERO writes and parquet_upload_count == 0.
        dry = ddk_bridge.dry_run_bridge(
            families=families,
            public_base_url=srv.base_url,
            storage=adapter,
            fetcher=fetcher,
            expected_prior_release_id="none",
            allow_insecure_http=True,
        )
        assert dry["status"] == "ok"
        assert dry["parquet_upload_count"] == 0
        assert dry["tables"] == 33  # 1 + 4 + 20 + 8 (etl_receipts excluded!)
        assert dry["parquet_referenced_count"] == 34  # bill_sections has 2 partitions
        assert dry["schema_parity_passed"] == 34
        assert dry["metadata_location_matches_remote_key"] == 33
        assert dry["relationship_count"] > 0
        assert srv.put_log == []

        # 2. Publish with Range-mode readback + CAS bootstrap.
        srv.clear_logs()
        pub_receipt = ddk_bridge.publish_bridge(
            families=families,
            public_base_url=srv.base_url,
            storage=adapter,
            fetcher=fetcher,
            expected_prior_release_id="none",
            verify_member_bytes=False,
            schema_readback_mode="range",
            purge_pointer_cache=False,
            allow_insecure_http=True,
        )
        assert pub_receipt["status"] == "committed"
        assert pub_receipt["parquet_upload_count"] == 0
        assert pub_receipt["release_id"] == dry["release_id"]
        assert pub_receipt["lock_sha256"] == dry["lock_sha256"]
        assert pub_receipt["metadata_location_matches_remote_key"] == 33
        assert len(pub_receipt["schema_parity"]) == 34
        assert all(check["status"] == "passed" and check["footer_sha256"] for check in pub_receipt["schema_parity"])
        assert len(pub_receipt["readback"]["verified_members"]) == 34

        # Zero .parquet PUTs and every PUT stayed strictly inside ddk-catalogs/spicy-regs/.
        assert srv.put_log
        assert all(not entry["key"].lower().endswith(".parquet") for entry in srv.put_log)
        assert all(entry["key"].startswith(f"{ddk_bridge.BRIDGE_PREFIX}/") for entry in srv.put_log)
        pointer_puts = [e for e in srv.put_log if e["key"] == ddk_bridge.BRIDGE_POINTER_KEY]
        release_puts = [e for e in srv.put_log if e["key"] != ddk_bridge.BRIDGE_POINTER_KEY]
        assert len(pointer_puts) == 1
        assert pointer_puts[0]["cache_control"] == "no-store"
        assert pointer_puts[0]["if_none_match"] == "*"
        assert release_puts
        assert all(e["cache_control"] == "public, max-age=31536000, immutable" for e in release_puts)
        assert all(e["if_none_match"] == "*" for e in release_puts)

        # Existing live pointers remained bit-for-bit untouched.
        assert srv.objects[pub.INDEX_V2_KEY] == seeded["pub_bytes"]
        assert srv.objects[pub.SNAPSHOT_POINTER] == seeded["rm_latest_bytes"]

        # Every icebergSnapshot.metadataLocation resolves HTTP 200 and etl_receipts is absent.
        ptr_doc = json.loads(srv.objects[ddk_bridge.BRIDGE_POINTER_KEY])
        manifest_key = ptr_doc["release_manifest"]["remote_key"]
        assert manifest_key == f"{ddk_bridge.BRIDGE_RELEASES_PREFIX}/{pub_receipt['release_id']}/catalog/release.manifest.json"
        manifest_doc = json.loads(srv.objects[manifest_key])
        assert "etl_receipts" not in {t["table_name"] for t in manifest_doc["logical_tables"]}

        cat_art = next(a for a in manifest_doc["catalog_artifacts"] if a["name"] == "catalog.ddk.json")
        catalog_doc = json.loads(srv.objects[cat_art["remote_key"]])
        assert [p["name"] for p in catalog_doc["products"]] == ["SpicyGov"]
        ds_by_alias = {ds["alias"]: ds for ds in catalog_doc["datasets"]}
        assert all(ds.get("rowMeaning") for ds in ds_by_alias.values())
        assembly = catalog_doc["extensions"]["urn:ddk:catalog:assembly"]
        assert assembly.get("unknownOrigins", []) == []
        extensions = assembly["projectExtensions"][0]["extensions"]
        named = {
            record["target"]["datasetId"]: record for record in extensions["urn:ddk:publisher:discovery"]["records"]
        }
        published = [version.get("dates", {}).get("publishedAt") for version in catalog_doc["versions"]]
        assert all(published)
        # Each record must carry the published contract's own fingerprint, or the site refuses it.
        for alias in ("bill-sections", "cbo-cost-estimates", "proceedings"):
            dataset = ds_by_alias[alias]
            target = named[dataset["id"]]["target"]
            assert target["definition"]["sourceSha256"] == dataset["definition"]["source"]["sha256"]
        assert named[ds_by_alias["cbo-cost-estimates"]["id"]]["publishers"] == [
            {"name": "Congressional Budget Office", "url": "https://www.cbo.gov/cost-estimates"}
        ]
        published_derivs = {
            (edge["upstream"], edge["downstream"])
            for edge in extensions["urn:ddk:lineage:derivations"]
        }
        assert {
            ("proceedings", "rulemaking-lifecycles"),
            ("rulemaking-lifecycles", "agency-lifecycle-stats"),
            ("bill-sections", "section-classifications"),
            ("bill-sections", "bill-summaries"),
            ("bill-sections", "section-diffs"),
            ("section-diffs", "diff-summaries"),
            ("bill-family-document-file-outcomes", "bill-sections"),
        } <= published_derivs
        assert all(u in ds_by_alias and d in ds_by_alias for u, d in published_derivs)
        assert [preset["dataset"] for preset in extensions["urn:ddk:read-presets"]] == ["rulemaking-lifecycles"]
        assert ds_by_alias["bill-family-document-file-outcomes"]["role"] == "evidence"
        assert ds_by_alias["bill-family-document-file-outcomes"]["origin"] == "rule"
        assert ds_by_alias["bill-family-document-file-outcomes"]["layer"] == "original"
        assert ds_by_alias["members"]["role"] == "source_record"
        assert ds_by_alias["members"]["origin"] == "third_party"
        assert ds_by_alias["members"]["layer"] == "source"
        assert ds_by_alias["bill-sections"]["role"] == "derived"
        assert ds_by_alias["bill-sections"]["origin"] == "rule"
        assert ds_by_alias["bill-sections"]["layer"] == "extracted"
        assert ds_by_alias["section-classifications"]["role"] == "derived"
        assert ds_by_alias["section-classifications"]["origin"] == "model"
        assert ds_by_alias["section-classifications"]["layer"] == "extracted"
        assert ds_by_alias["cbo-cost-estimates"]["role"] == "derived"
        assert ds_by_alias["cbo-cost-estimates"]["layer"] == "linked"
        assert ds_by_alias["proceedings"]["role"] == "derived"
        assert ds_by_alias["proceedings"]["layer"] == "linked"
        assert ds_by_alias["agency-lifecycle-stats"]["role"] == "application"
        assert ds_by_alias["agency-lifecycle-stats"]["origin"] == "rule"
        assert ds_by_alias["agency-lifecycle-stats"]["layer"] == "answers"
        assert ds_by_alias["bill-summaries"]["role"] == "application"
        assert ds_by_alias["bill-summaries"]["origin"] == "rule"
        assert ds_by_alias["bill-summaries"]["layer"] == "answers"

        for snap in manifest_doc["iceberg_snapshots"]:
            meta_bytes, _ = fetcher.fetch_url(snap["metadata_location"])
            assert sha256(meta_bytes).hexdigest() == snap["metadata_sha256"]

        # 3. Standalone anonymous readback in FULL-BODY mode (verify_member_bytes=True + pa.Schema).
        full_readback = ddk_bridge.verify_live_bridge_readback(
            public_base_url=srv.base_url,
            families=families,
            fetcher=fetcher,
            expected_release_id=pub_receipt["release_id"],
            expected_lock_sha256=pub_receipt["lock_sha256"],
            verify_member_bytes=True,
            schema_readback_mode="full",
            allow_insecure_http=True,
        )
        assert full_readback["release_id"] == pub_receipt["release_id"]
        assert len(full_readback["verified_members"]) == 34
        assert len(full_readback["verified_iceberg_snapshots"]) == 33
        assert len(full_readback["verified_schemas"]) == 33
        assert full_readback["verified_schemas"]["bill_sections"]["files_checked"] == 2
        assert full_readback["verified_schemas"]["members"]["files_checked"] == 1

        # 4. Standalone anonymous readback in RANGE mode (0 full-body Parquet GETs + explicit User-Agent).
        srv.clear_logs()
        range_readback = ddk_bridge.verify_live_bridge_readback(
            public_base_url=srv.base_url,
            families=families,
            fetcher=fetcher,
            expected_release_id=pub_receipt["release_id"],
            expected_lock_sha256=pub_receipt["lock_sha256"],
            verify_member_bytes=False,
            schema_readback_mode="range",
            allow_insecure_http=True,
        )
        assert range_readback["release_id"] == pub_receipt["release_id"]
        assert len(range_readback["verified_members"]) == 34
        assert all(m["verification"] == "range" for m in range_readback["verified_members"])
        assert range_readback["verified_schemas"] == full_readback["verified_schemas"]
        full_parquet_gets = [
            e for e in srv.http_log if e["method"] == "GET" and e["key"].endswith(".parquet") and e["range"] is None
        ]
        assert full_parquet_gets == []
        assert all(e["user_agent"] == ddk_bridge.BRIDGE_USER_AGENT for e in srv.http_log)


def test_e2e_determinism_idempotent_republish_partial_retry_purge_and_retention_lock_pins(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fast 1-family E2E proving byte-identical determinism, partial-upload retry, idempotent re-publish,
    pre-Step-8 cache purge ordering, CAS conflicts, CLI JSON output, and cross-module retention lock pins."""
    pytest.importorskip("ddk")
    families = ("amendments",)

    with _LoopbackR2Server(require_explicit_ua=True) as srv:
        _seed_pilot_subset_bucket(srv, families=families)
        adapter = ddk_bridge.Boto3BridgeStorageAdapter(srv, bucket="spicy-regs")
        fetcher = ddk_bridge.AnonymousPublicFetcher(srv.base_url, allow_insecure_http=True)

        # 1. Fail-fast before ANY upload on invalid verify_member_bytes=False + schema_readback_mode="full".
        with pytest.raises(ValueError, match="verify_member_bytes=True"):
            ddk_bridge.publish_bridge(
                families=families,
                public_base_url=srv.base_url,
                storage=adapter,
                fetcher=fetcher,
                expected_prior_release_id="none",
                verify_member_bytes=False,
                schema_readback_mode="full",
                purge_pointer_cache=False,
                allow_insecure_http=True,
            )
        assert srv.put_log == []

        # 2. Byte-identical determinism across two distinct temp roots (release_id, catalog_sha256, lock_sha256).
        dry1 = ddk_bridge.dry_run_bridge(
            families=families,
            public_base_url=srv.base_url,
            storage=adapter,
            fetcher=fetcher,
            expected_prior_release_id="none",
            output_dir=tmp_path / "det_a" / "catalog",
            allow_insecure_http=True,
        )
        dry2 = ddk_bridge.dry_run_bridge(
            families=families,
            public_base_url=srv.base_url,
            storage=adapter,
            fetcher=fetcher,
            expected_prior_release_id="none",
            output_dir=tmp_path / "det_b" / "catalog",
            allow_insecure_http=True,
        )
        assert dry1["observed_at"] == dry2["observed_at"]
        assert dry1["release_id"] == dry2["release_id"]
        assert dry1["catalog_sha256"] == dry2["catalog_sha256"]
        assert dry1["lock_sha256"] == dry2["lock_sha256"]

        # 3. Simulate partial Step 4 upload (catalog.ddk.json + catalog.lock.json already uploaded, current.json absent).
        rel_id = dry1["release_id"]
        for fname in ("catalog.ddk.json", "catalog.lock.json"):
            rkey = f"{ddk_bridge.BRIDGE_RELEASES_PREFIX}/{rel_id}/catalog/{fname}"
            srv.seed(rkey, (tmp_path / "det_a" / "catalog" / fname).read_bytes(), content_type="application/json")

        # Track exact ordering of Step 7 pointer PUT -> Cloudflare cache purge -> Step 8 live HTTP GET current.json.
        events: list[tuple[str, str]] = []
        orig_put = srv.put_object
        orig_fetch_url = fetcher.fetch_url

        def _tracked_put(*, Bucket: str, Key: str, **kwargs: Any) -> dict[str, Any]:
            res = orig_put(Bucket=Bucket, Key=Key, **kwargs)
            if Key == ddk_bridge.BRIDGE_POINTER_KEY:
                events.append(("put_pointer", Key))
            return res

        def _tracked_purge(urls: list[str]) -> None:
            for url in urls:
                events.append(("purge", url))

        def _tracked_fetch(url: str, *, byte_range: tuple[int, int] | None = None) -> tuple[bytes, str | None]:
            if url.endswith(f"/{ddk_bridge.BRIDGE_POINTER_KEY}"):
                events.append(("http_get_pointer", url))
            return orig_fetch_url(url, byte_range=byte_range)

        monkeypatch.setattr(srv, "put_object", _tracked_put)
        monkeypatch.setattr(cloudflare, "purge_urls", _tracked_purge)
        monkeypatch.setattr(fetcher, "fetch_url", _tracked_fetch)

        pub1 = ddk_bridge.publish_bridge(
            families=families,
            public_base_url=srv.base_url,
            storage=adapter,
            fetcher=fetcher,
            expected_prior_release_id="none",
            verify_member_bytes=False,
            schema_readback_mode="range",
            purge_pointer_cache=True,
            allow_insecure_http=True,
        )
        assert pub1["status"] == "committed"
        assert pub1["release_id"] == rel_id
        assert pub1["lock_sha256"] == dry1["lock_sha256"]
        # Both pre-seeded immutable artifacts were cleanly verified and reused on partial-upload retry!
        assert len(pub1["reused_keys"]) == 2
        assert len(pub1["uploaded_keys"]) == dry1["catalog_upload_count"] - 2
        # Cache purge fired strictly AFTER Step 7 pointer PUT and strictly BEFORE Step 8 live pointer readback!
        pointer_url = f"{srv.base_url}/{ddk_bridge.BRIDGE_POINTER_KEY}"
        assert events == [
            ("put_pointer", ddk_bridge.BRIDGE_POINTER_KEY),
            ("purge", pointer_url),
            ("http_get_pointer", pointer_url),
        ]

        # 4. Idempotent re-publish over unchanged inputs reuses 100% of immutable artifacts cleanly!
        pub_idem = ddk_bridge.publish_bridge(
            families=families,
            public_base_url=srv.base_url,
            storage=adapter,
            fetcher=fetcher,
            expected_prior_release_id=rel_id,
            verify_member_bytes=False,
            schema_readback_mode="range",
            purge_pointer_cache=False,
            allow_insecure_http=True,
        )
        assert pub_idem["status"] == "committed"
        assert pub_idem["uploaded_keys"] == []
        assert len(pub_idem["reused_keys"]) == dry1["catalog_upload_count"]
        assert pub_idem["lock_sha256"] == pub1["lock_sha256"]

        # 5. Stale CAS precondition is rejected without mutating live current.json.
        live_before_conflict = srv.objects[ddk_bridge.BRIDGE_POINTER_KEY]
        with pytest.raises(Exception) as cas_err:
            ddk_bridge.publish_bridge(
                families=families,
                public_base_url=srv.base_url,
                storage=adapter,
                fetcher=fetcher,
                expected_prior_release_id="0" * 64,
                observed_at="2026-11-28T06:00:00Z",
                verify_member_bytes=False,
                purge_pointer_cache=False,
                allow_insecure_http=True,
            )
        assert getattr(cas_err.value, "code", None) == "CATALOG-REMOTE-CONFLICT"
        assert srv.objects[ddk_bridge.BRIDGE_POINTER_KEY] == live_before_conflict

        # 6. Advancing via valid CAS expected_prior_release_id commits a second release.
        pub2 = ddk_bridge.publish_bridge(
            families=families,
            public_base_url=srv.base_url,
            storage=adapter,
            fetcher=fetcher,
            expected_prior_release_id=rel_id,
            observed_at="2026-11-28T06:00:00Z",
            verify_member_bytes=False,
            purge_pointer_cache=False,
            allow_insecure_http=True,
        )
        assert pub2["status"] == "committed"
        assert pub2["release_id"] != rel_id

        # 7. Cross-module retention test directly against REAL publish_bridge output!
        expected_gen_digest = json.loads(srv.objects[pub.INDEX_V2_KEY])["families"]["amendments"][
            "artifactDigest"
        ].removeprefix("sha256:")
        live_bridge_pins = retention._ddk_bridge_pins(srv, "spicy-regs")
        assert live_bridge_pins == {
            expected_gen_digest: f"referenced by DDK catalog release {pub2['release_id'][:12]}"
        }

        ptr2 = json.loads(srv.objects[ddk_bridge.BRIDGE_POINTER_KEY])
        man1_key = f"{ddk_bridge.BRIDGE_RELEASES_PREFIX}/{rel_id}/catalog/release.manifest.json"
        lock_pin_doc = {
            "format": retention.DDK_LOCK_PINS_FORMAT,
            "version": 1,
            "updated_at": "2026-11-28T06:00:00Z",
            "catalogs": {
                "spicy-regs": {
                    "catalog_id": retention.DDK_BRIDGE_CATALOG_ID,
                    "audience": "public",
                    "catalog_base_url": f"{srv.base_url}/{ddk_bridge.BRIDGE_PREFIX}",
                    "bound": {
                        "release_id": pub2["release_id"],
                        "release_manifest_sha256": ptr2["release_manifest"]["sha256"],
                        "lock_sha256": pub2["lock_sha256"],
                    },
                    "retained": [
                        {
                            "release_id": pub2["release_id"],
                            "release_manifest_sha256": ptr2["release_manifest"]["sha256"],
                            "lock_sha256": pub2["lock_sha256"],
                        },
                        {
                            "release_id": rel_id,
                            "release_manifest_sha256": sha256(srv.objects[man1_key]).hexdigest(),
                            "lock_sha256": pub1["lock_sha256"],
                        },
                    ],
                }
            },
        }
        lock_pins = retention.ddk_release_lock_pins(
            json.dumps(lock_pin_doc).encode(),
            client=srv,
            bucket="spicy-regs",
        )
        assert lock_pins == {expected_gen_digest: f"DDK release-lock pin (spicy-regs {pub2['release_id'][:12]})"}

        # 8. CLI --dry-run and --verify-live with --output JSON receipt.
        dry_out = tmp_path / "dry.json"
        rc_dry = ddk_bridge.main(
            [
                "--dry-run",
                "--families",
                "amendments",
                "--public-base-url",
                srv.base_url,
                "--observed-at",
                "2026-11-28T06:00:00Z",
                "--allow-insecure-http",
                "--output",
                str(dry_out),
            ]
        )
        assert rc_dry == 0
        assert json.loads(dry_out.read_text())["parquet_upload_count"] == 0

        verify_out = tmp_path / "verify.json"
        rc_verify = ddk_bridge.main(
            [
                "--verify-live",
                "--families",
                "amendments",
                "--public-base-url",
                srv.base_url,
                "--allow-insecure-http",
                "--output",
                str(verify_out),
            ]
        )
        assert rc_verify == 0
        assert json.loads(verify_out.read_text())["release_id"] == pub2["release_id"]


def test_e2e_schema_drift_is_refused_before_any_upload() -> None:
    pytest.importorskip("ddk")
    with _LoopbackR2Server(require_explicit_ua=True) as srv:
        _seed_pilot_subset_bucket(srv, families=("amendments",), corrupt_table_schema="amendments")
        adapter = ddk_bridge.Boto3BridgeStorageAdapter(srv, bucket="spicy-regs")
        fetcher = ddk_bridge.AnonymousPublicFetcher(srv.base_url, allow_insecure_http=True)

        with pytest.raises(Exception) as exc_info:
            ddk_bridge.publish_bridge(
                families=("amendments",),
                public_base_url=srv.base_url,
                storage=adapter,
                fetcher=fetcher,
                expected_prior_release_id="none",
                verify_member_bytes=False,
                purge_pointer_cache=False,
                allow_insecure_http=True,
            )
        assert getattr(exc_info.value, "code", None) == "CATALOG-SCHEMA-PARITY"
        assert srv.put_log == []


# ---------------------------------------------------------------------------
# Native urn:ddk:search:source-map tests (ss-z858)
# ---------------------------------------------------------------------------

_EXCLUDED_COMMENT_NAMES = (
    "comments",
    "comment_attributes",
    "comment_attachments",
    "comments_index",
    "pending_comment_text",
    "state_comments",
    "fcc_filings",
    "comments_search",
    "comment_attachment_passages",
)

_EXPECTED_SEARCH_COLLECTIONS: dict[str, tuple[str, ...]] = {
    "federal_register": ("federal_register_bodies",),
    "federal_register_documents": ("federal_register_documents",),
    "legislation": (
        "congress_bills",
        "bill_publisher_summaries",
        "uscode_edition_sections",
        "statute_compilation_sections",
        "law_sections",
        "amendments",
        "cbo_cost_estimates",
    ),
    "rulemaking_dockets": (
        "executive_order_observations",
        "unified_agenda",
        "dockets",
        "proceedings",
        "oira_reviews",
        "oira_meetings",
    ),
    "oversight_and_spending": (
        "gao_reports",
        "gao_recommendations",
        "gao_decisions",
        "crs_reports",
        "hearing_transcripts",
        "committee_reports",
        "report_sections",
        "grants_opportunity_observations",
        "sam_opportunity_observations",
        "sam_exclusion_observations",
    ),
    "lobbying": ("lobbying_activities",),
    "bill_sections": ("bill_sections",),
    "legislative_regulatory_spine": (
        "administration_policy_statements",
        "bill_actions",
        "bill_subjects",
        "cbo_estimate_cards",
        "cbo_feed_items",
        "cfr_sections",
        "committee_meetings",
        "committee_report_cbo_letters",
        "fcc_proceedings",
        "house_communications",
        "laws",
        "nominations",
        "roll_call_votes",
        "statute_compilations",
    ),
    "accountability_disclosures": (
        "cms_medicaid_drug_spending",
        "cms_part_b_drug_spending",
        "cms_part_b_drug_use_information",
        "cms_part_b_manufacturer_associations",
        "cms_part_d_drug_spending",
        "court_people",
        "court_people_positions",
        "fara_filings",
        "fara_foreign_principals",
        "fara_registrants",
        "fara_short_forms",
        "fec_agency_report_text",
        "fec_agency_reports",
        "fec_candidate_history",
        "fec_committee_history",
        "fec_committees",
        "fec_legal_documents",
        "fec_legal_events",
        "fec_legal_matters",
        "fec_oversight_recommendations",
        "fec_reference_source_pages",
        "fjc_appointments",
        "fjc_courts",
        "fjc_judges",
        "foreign_assistance_observations",
        "gsa_iolp_leases",
        "gsa_iolp_properties",
        "lobbying_affiliated_organizations",
        "lobbying_clients",
        "lobbying_conviction_disclosures",
        "lobbying_foreign_entities",
        "lobbying_registrants",
        "scdb_cases",
        "senate_expenditures",
    ),
    "lobbying_and_cms_directories": (
        "cms_medicare_provider",
        "cms_open_payments_summaries",
        "lobbying_activity_lobbyists",
    ),
    "court_opinions": ("court_opinions",),
    "court_parentheticals": ("court_parentheticals",),
    "documents_and_attributes": ("docket_attributes", "documents"),
    "fec_campaign_finance": (
        "fec_account_transfers",
        "fec_allocated_disbursements",
        "fec_communication_costs",
        "fec_debts",
        "fec_disbursements",
        "fec_electioneering_communications",
        "fec_independent_expenditures",
        "fec_intercommittee_transactions",
    ),
    "political_irs527": (
        "irs527_eains",
        "irs527_related_entities",
    ),
    "nonprofit_irs990": (
        "irs990_filings",
    ),
    "sam_ofac_usaspending_dirs": (
        "sam_entities",
        "usaspending_recipients",
    ),
}


def _require_ddk_multi_collection() -> Any:
    """Import ``ddk.serenedb_policy`` and fail loudly if ddk-x17g multi-collection support is missing."""
    sp = pytest.importorskip("ddk.serenedb_policy")
    probe = {
        "dataset": "probe-dataset",
        "searchCollection": "federal_register",
        "keyFields": ["a", "b"],
        "keyEncoding": "at",
        "sourceUrlField": "url",
    }
    assert sp.parse_search_source_target(probe) is not None, (
        "Installed data-design-kit lacks ddk-x17g support (searchCollection / keyEncoding='at' / sourceUrlField); "
        "refresh vendor/data_design_kit-0.2.0-py3-none-any.whl from data-design-kit main."
    )
    return sp


def test_public_search_excludes_dockets_ao10_comments_and_judge_birth_locations():
    from spicy_regs.transforms.engine_citation_fields import CIVIC_FIELDS, TEXT_FIELDS

    wave = json.loads(ddk_bridge.WAVE_SEARCH_SOURCEMAP_PATH.read_text())["ddk_sourcemap"]
    disclosures = {
        table for table in odcs_contracts.FAMILY_TABLES["courtlistener-reference"]
        if table.startswith("court_financial_disclosure")
    }
    assert len(disclosures) == 9
    excluded = disclosures | {"court_dockets", "courtlistener_bankruptcy_dockets", "state_comments", "fcc_filings"}
    excluded.update({
        "house_disbursements", "house_disbursement_pdf_pages", "house_disbursement_pdf_rows",
        "senate_disbursements", "senate_disbursement_pages",
        "irs990_grants", "irs990_officers", "ofac_entity_observations",
        "house_disclosure_filings", "house_disclosure_pages", "house_disclosure_reports",
        "house_disclosure_transactions", "house_disclosure_amendment_links",
        "senate_disclosure_reports", "senate_disclosure_transactions", "scorecard_items",
        "scorecard_methodologies", "scorecard_metrics", "scorecard_publishers", "scorecards",
        "scorecard_members", "scorecard_member_ratings", "scorecard_member_item_results",
        "scorecard_metric_components", "scorecard_metric_items", "scorecard_action_comparisons",
    })
    excluded.update(odcs_contracts.FAMILY_TABLES["executive-disclosures"])
    excluded.update(
        {
            "fec_bundled_contributions",
            "fec_committee_observations",
            "fec_contribution_aggregates",
            "fec_contribution_decisions",
            "fec_filing_text_observations",
            "fec_inaugural_donations",
            "fec_loan_guarantors",
            "fec_loan_terms",
            "fec_loans",
            "fec_postgres_committee_history_observations",
            "fec_receipts",
            "fec_registration_statements",
            "irs527_contributions",
            "irs527_directors",
            "irs527_expenditures",
            "irs527_form8871",
            "irs527_form8872",
        }
    )
    assert excluded <= ddk_bridge.PUBLIC_SEARCH_EXCLUSIONS
    assert excluded.isdisjoint(TEXT_FIELDS) and excluded.isdisjoint(CIVIC_FIELDS)
    for sources in (wave, ddk_bridge.build_search_source_map(indexed_collections=ddk_bridge.SEARCH_COLLECTIONS)):
        assert excluded.isdisjoint(sources)
        assert excluded.isdisjoint(item["dataset"].replace("-", "_") for item in sources.values())
        assert "addendum_content_raw" not in json.dumps(sources)
        people = json.dumps(sources["court_people"])
        assert "name_last" in people and "dob_city" not in people and "dob_state" not in people

    # Extra shard receipts cannot bypass the checked-in exclusions via a different source ID.
    for table in excluded:
        with pytest.raises(ValueError, match="Excluded from public search"):
            ddk_bridge.search_source_mapping_from_dict("alias", {**wave["court_people"], "dataset": table})
    for field in ("dob_city", "dob_state"):
        with pytest.raises(ValueError, match="birth locations"):
            ddk_bridge.search_source_mapping_from_dict("alias", {**wave["court_people"], "keyFields": [field]})


@pytest.mark.parametrize(("table", "forbidden", "public"), [
    ("lobbying_registrants", {"address_1", "address_2", "address_3", "address_4", "contact_telephone"},
     {"name", "country_display"}),
    ("lobbying_foreign_entities", {"address"}, {"name", "country_display"}),
    ("fara_short_forms", {"address_1", "address_2"}, {"registrant_name", "city", "state", "zip"}),
])
def test_search_never_uses_street_addresses(table, forbidden, public):
    from spicy_regs.transforms.engine_citation_fields import CIVIC_FIELDS, TEXT_FIELDS
    from spicy_regs.transforms.search_hygiene import clean_table_field

    wave = json.loads(ddk_bridge.WAVE_SEARCH_SOURCEMAP_PATH.read_text())["ddk_sourcemap"]
    for sources in (wave, ddk_bridge.build_search_source_map(indexed_collections=ddk_bridge.SEARCH_COLLECTIONS)):
        assert public <= set(sources[table]["snippetSourceFields"]["body"])
        for field in forbidden:
            assert json.dumps(field) not in json.dumps(sources[table])
    for field in forbidden:
        assert clean_table_field(table, field, "private") is None
        assert field not in TEXT_FIELDS.get(table, "") and field not in CIVIC_FIELDS.get(table, "")
        for override in ({"snippetSourceFields": {"body": [field]}}, {"derivedFieldSources": {"domains": [field]}},
                         {"sourceUrlField": field}, {"keyFields": [field]}):
            with pytest.raises(ValueError, match="excluded from public search"):
                ddk_bridge.search_source_mapping_from_dict("alias", wave[table] | override)


@pytest.mark.parametrize("table", ["cms_medicare_provider", "cms_open_payments_summaries"])
def test_cms_public_search_rejects_raw_fields_even_in_extra_receipts(table):
    wave = json.loads(ddk_bridge.WAVE_SEARCH_SOURCEMAP_PATH.read_text())["ddk_sourcemap"]
    emitted = ddk_bridge.build_search_source_map(indexed_collections=ddk_bridge.SEARCH_COLLECTIONS)
    assert emitted[table] == wave[table]
    assert "raw_row_json" not in json.dumps(emitted[table])
    assert "state" in emitted[table]["snippetSourceFields"]["body"]
    for override in (
        {"snippetSourceFields": {"title": ["raw_row_json"]}},
        {"derivedFieldSources": {"identifiers": ["raw_row_json"]}},
        {"sourceUrlField": "raw_row_json"},
        {"keyFields": ["RAW_ROW_JSON"]},
    ):
        with pytest.raises(ValueError, match="Raw source fields"):
            ddk_bridge.search_source_mapping_from_dict("alias", wave[table] | override)


def test_search_source_map_registry_covers_expected_non_comment_collections_and_tables() -> None:
    assert ddk_bridge.SEARCH_COLLECTIONS == tuple(_EXPECTED_SEARCH_COLLECTIONS)
    assert len(ddk_bridge.CORE_SEARCH_SOURCE_MAPPINGS) == 27
    assert len(ddk_bridge.WAVE_SEARCH_SOURCE_MAPPINGS) == 68
    assert len(ddk_bridge.SEARCH_SOURCE_MAPPINGS) == 95
    assert len(ddk_bridge.SEARCH_COLLECTIONS) == 17
    assert set(ddk_bridge.SEARCH_SOURCES_BY_COLLECTION) == set(_EXPECTED_SEARCH_COLLECTIONS)

    for col, expected_sids in _EXPECTED_SEARCH_COLLECTIONS.items():
        actual_sids = tuple(m.source_id for m in ddk_bridge.SEARCH_SOURCES_BY_COLLECTION[col])
        assert actual_sids == expected_sids

    all_tables = {m.table_name for m in ddk_bridge.SEARCH_SOURCE_MAPPINGS}
    all_aliases = {m.dataset_alias for m in ddk_bridge.SEARCH_SOURCE_MAPPINGS}
    all_source_ids = set(ddk_bridge.SEARCH_SOURCES_BY_ID)
    all_collections = set(ddk_bridge.SEARCH_COLLECTIONS)

    for excluded in _EXCLUDED_COMMENT_NAMES:
        assert excluded not in all_tables
        assert excluded not in all_source_ids
        assert excluded not in all_collections
        assert ddk_bridge._normalize_dataset_alias(excluded) not in all_aliases
        with pytest.raises(ddk_bridge.BridgeError, match="Unknown or unsupported search collection"):
            ddk_bridge.build_search_source_map(indexed_collections=[excluded])
        with pytest.raises(ddk_bridge.BridgeError, match="Unknown or unsupported search collection"):
            ddk_bridge._parse_indexed_collections_arg([excluded])


def test_search_source_map_matches_odcs_contracts_and_primary_keys() -> None:
    odcs_schemas: dict[str, dict[str, Any]] = {}
    for family in sorted(odcs_contracts.FAMILY_TABLES):
        loaded = odcs_contracts.load_enrolled_family_contract(family)
        assert loaded is not None
        contract, _ = loaded
        for schema_obj in contract.get("schema") or ():
            odcs_schemas[schema_obj["name"]] = schema_obj

    for mapping in ddk_bridge.SEARCH_SOURCE_MAPPINGS:
        assert mapping.table_name in ddk_bridge.TABLE_LAYERS
        assert mapping.table_name in odcs_schemas, f"Missing ODCS contract for {mapping.table_name}"
        schema_obj = odcs_schemas[mapping.table_name]
        props = {
            prop["name"]: prop
            for prop in schema_obj.get("properties", ())
            if isinstance(prop, dict) and isinstance(prop.get("name"), str)
        }
        odcs_pk = ddk_bridge._odcs_primary_key_columns(schema_obj)
        target = mapping.to_ddk_target()

        assert target["dataset"] == ddk_bridge._normalize_dataset_alias(mapping.table_name)
        assert target["searchCollection"] == mapping.search_collection

        if odcs_pk:
            # Whenever ODCS defines a primary key, keyFields MUST match it verbatim for DDK pkDisclosed=True.
            assert mapping.key_fields == odcs_pk, f"{mapping.source_id}: {mapping.key_fields} != ODCS PK {odcs_pk}"
            assert target["keyFields"] == list(odcs_pk)
            expected_enc = "raw" if len(odcs_pk) == 1 else "at"
            assert target["keyEncoding"] == expected_enc
        else:
            # Keyless ODCS tables declare explicit keyFields + safe encoding.
            assert mapping.key_fields, f"{mapping.source_id}: expected explicit key_fields for 100% pkDisclosed"
            assert target["keyFields"] == list(mapping.key_fields)
            expected_enc = "raw" if len(mapping.key_fields) == 1 else "at"
            assert target["keyEncoding"] == expected_enc

        for col in mapping.key_fields:
            assert col in props, f"{mapping.source_id}: keyField {col!r} missing from ODCS"
            assert props[col].get("logicalType") not in {"array", "object"}

        if mapping.source_url_field is not None:
            assert mapping.source_url_field in props, (
                f"{mapping.source_id}: sourceUrlField {mapping.source_url_field!r} missing from ODCS"
            )
            assert props[mapping.source_url_field].get("logicalType") not in {"array", "object"}
            assert target["sourceUrlField"] == mapping.source_url_field
        else:
            assert "sourceUrlField" not in target

        for field_name, cols in mapping.snippet_source_fields.items():
            assert field_name.strip()
            assert cols
            for col in cols:
                assert col in props, (
                    f"{mapping.source_id}: snippetSourceFields[{field_name!r}] column {col!r} missing from ODCS"
                )
                prop_def = props[col]
                ltype = prop_def.get("logicalType")
                assert ltype != "object", f"{mapping.source_id}: snippet column {col!r} is nested object"
                if ltype == "array":
                    items = prop_def.get("items") or {}
                    assert items.get("logicalType") not in {"object", "array"}, (
                        f"{mapping.source_id}: snippet column {col!r} is nested array-of-objects"
                    )

        # Verify W1 derivedFieldSources contract on every dataset: every constituent column exists in ODCS
        # and is scalar or scalar-list (never nested object or array-of-objects).
        assert mapping.derived_field_sources, f"{mapping.source_id}: missing derived_field_sources"
        assert "derivedFieldSources" in target
        for derived_name, cols in mapping.derived_field_sources.items():
            assert derived_name.strip()
            assert cols
            assert target["derivedFieldSources"][derived_name] == list(cols)
            for col in cols:
                assert col in props, (
                    f"{mapping.source_id}: derivedFieldSources[{derived_name!r}] column {col!r} missing from ODCS"
                )
                prop_def = props[col]
                ltype = prop_def.get("logicalType")
                assert ltype != "object", f"{mapping.source_id}: derived column {col!r} is nested object"
                if ltype == "array":
                    items = prop_def.get("items") or {}
                    assert items.get("logicalType") not in {"object", "array"}, (
                        f"{mapping.source_id}: derived column {col!r} is nested array-of-objects"
                    )

    # Verify all 13 previously stripped URL datasets + oira_reviews declare source_url provenance!
    stripped_13 = {
        "bill_publisher_summaries",
        "bill_sections",
        "cbo_cost_estimates",
        "committee_reports",
        "congress_bills",
        "crs_reports",
        "dockets",
        "gao_recommendations",
        "grants_opportunity_observations",
        "lobbying_activities",
        "report_sections",
        "statute_compilation_sections",
        "unified_agenda",
    }
    for sid in stripped_13 | {"oira_reviews"}:
        t = ddk_bridge.SEARCH_SOURCES_BY_ID[sid].to_ddk_target()
        assert "source_url" in t["derivedFieldSources"], f"{sid} missing derivedFieldSources['source_url']"

    # Spot-check audited edge-case contracts explicitly.
    oira_r = ddk_bridge.SEARCH_SOURCES_BY_ID["oira_reviews"].to_ddk_target()
    assert oira_r["keyFields"] == ["review_key"]
    assert oira_r["keyEncoding"] == "raw"

    eo = ddk_bridge.SEARCH_SOURCES_BY_ID["executive_order_observations"].to_ddk_target()
    assert eo["keyFields"] == ["source_record_id"]
    assert eo["keyEncoding"] == "raw"
    assert eo["sourceUrlField"] == "body_url"

    oira_m = ddk_bridge.SEARCH_SOURCES_BY_ID["oira_meetings"].to_ddk_target()
    assert oira_m["keyFields"] == ["meeting_key"]
    assert oira_m["keyEncoding"] == "raw"
    assert oira_m["sourceUrlField"] == "url"

    grants = ddk_bridge.SEARCH_SOURCES_BY_ID["grants_opportunity_observations"].to_ddk_target()
    assert grants["keyFields"] == ["source_release_digest", "source_ordinal", "opportunity_id"]
    assert grants["keyEncoding"] == "at"

    gao_dec = ddk_bridge.SEARCH_SOURCES_BY_ID["gao_decisions"].to_ddk_target()
    assert gao_dec["keyFields"] == ["decision_number", "url"]
    assert gao_dec["keyEncoding"] == "at"
    assert gao_dec["sourceUrlField"] == "url"

    fr_docs = ddk_bridge.SEARCH_SOURCES_BY_ID["federal_register_documents"].to_ddk_target()
    assert set(fr_docs["snippetSourceFields"]) == {
        "title",
        "abstract",
        "action",
        "disposition_notes",
        "executive_order_notes",
    }


def test_build_search_source_map_filtering_and_cli_parsing() -> None:
    # Default/omitted/empty indexed_collections never advertises unindexed collections.
    assert ddk_bridge.build_search_source_map(indexed_collections=None) == {}
    assert ddk_bridge.build_search_source_map(indexed_collections=()) == {}

    # Single collection.
    fr_map = ddk_bridge.build_search_source_map(indexed_collections=("federal_register",))
    assert list(fr_map) == ["federal_register_bodies"]
    fr_target = fr_map["federal_register_bodies"]
    assert fr_target["dataset"] == "federal-register-document-bodies"
    assert fr_target["searchCollection"] == "federal_register"
    assert fr_target["keyFields"] == ["document_number", "publication_date"]
    assert fr_target["keyEncoding"] == "at"
    assert fr_target["sourceUrlField"] == "body_url"
    assert fr_target["snippetSourceFields"] == {"title": ["title"], "body": ["body_text"]}
    assert fr_target["derivedFieldSources"]["document_date"] == ["publication_date"]
    assert fr_target["derivedFieldSources"]["cited_reference"] == ["body_text", "title"]
    assert fr_target["derivedFieldSources"]["citation_roles"] == ["body_text", "title"]

    # Multi-collection with deduplication.
    multi = ddk_bridge.build_search_source_map(
        indexed_collections=("legislation", "bill_sections", "legislation")
    )
    assert list(multi) == [*_EXPECTED_SEARCH_COLLECTIONS["legislation"], "bill_sections"]

    # Partial available_tables never emits dangling dataset references.
    partial = ddk_bridge.build_search_source_map(
        indexed_collections=("legislation", "federal_register"),
        available_tables={"amendments", "congress_bills"},
    )
    assert list(partial) == ["congress_bills", "amendments"]

    # Validation failures.
    with pytest.raises(ddk_bridge.BridgeError, match="not a bare string"):
        ddk_bridge.build_search_source_map(indexed_collections="legislation")
    for bad in ("all", "default", "", "BAD_NAME", "nonexistent_collection"):
        with pytest.raises(ddk_bridge.BridgeError):
            ddk_bridge.build_search_source_map(indexed_collections=[bad])

    # CLI argument parsing.
    assert ddk_bridge._parse_indexed_collections_arg(None) is None
    assert ddk_bridge._parse_indexed_collections_arg(["none"]) is None
    assert ddk_bridge._parse_indexed_collections_arg(["none", "none"]) is None
    assert ddk_bridge._parse_indexed_collections_arg(["none,none"]) is None
    assert ddk_bridge._parse_indexed_collections_arg(["all"]) == ddk_bridge.SEARCH_COLLECTIONS
    assert ddk_bridge._parse_indexed_collections_arg(
        ["federal_register,legislation", "bill_sections,legislation"]
    ) == ("federal_register", "legislation", "bill_sections")
    with pytest.raises(ddk_bridge.BridgeError, match="Cannot combine 'none'"):
        ddk_bridge._parse_indexed_collections_arg(["none,federal_register"])
    for blank_arg in ([""], [" , "], ["federal_register,,"], [",federal_register"]):
        with pytest.raises(ddk_bridge.BridgeError, match="Empty"):
            ddk_bridge._parse_indexed_collections_arg(blank_arg)

    parsed_cli = ddk_bridge.build_parser().parse_args(
        ["--dry-run", "--indexed-collections", "federal_register,bill_sections"]
    )
    assert parsed_cli.indexed_collections == ["federal_register,bill_sections"]

    # Registry and mapping immutability (MappingProxyType).
    by_col_any: Any = ddk_bridge.SEARCH_SOURCES_BY_COLLECTION
    by_id_any: Any = ddk_bridge.SEARCH_SOURCES_BY_ID
    snips_any: Any = ddk_bridge.SEARCH_SOURCE_MAPPINGS[0].snippet_source_fields
    with pytest.raises(TypeError):
        by_col_any["x"] = ()
    with pytest.raises(TypeError):
        by_id_any["x"] = ddk_bridge.SEARCH_SOURCE_MAPPINGS[0]
    with pytest.raises(TypeError):
        snips_any["x"] = ("title",)

    # Dataclass invariant guards.
    with pytest.raises(ValueError, match="Invalid DDK search source_id"):
        ddk_bridge.SearchSourceMapping(
            source_id="BadId",
            table_name="amendments",
            search_collection="legislation",
            key_fields=("amendment_id",),
            key_encoding="raw",
            source_url_field=None,
            snippet_source_fields={"title": ("purpose",)},
        )
    with pytest.raises(ValueError, match="invalid searchCollection"):
        ddk_bridge.SearchSourceMapping(
            source_id="amendments",
            table_name="amendments",
            search_collection="all",
            key_fields=("amendment_id",),
            key_encoding="raw",
            source_url_field=None,
            snippet_source_fields={"title": ("purpose",)},
        )
    with pytest.raises(ValueError, match="compound key_fields require key_encoding"):
        ddk_bridge.SearchSourceMapping(
            source_id="amendments",
            table_name="amendments",
            search_collection="legislation",
            key_fields=("amendment_id", "update_date"),
            key_encoding="raw",
            source_url_field=None,
            snippet_source_fields={"title": ("purpose",)},
        )
    with pytest.raises(ValueError, match="cannot declare key_encoding without key_fields"):
        ddk_bridge.SearchSourceMapping(
            source_id="oira_reviews",
            table_name="oira_reviews",
            search_collection="rulemaking_dockets",
            key_fields=(),
            key_encoding="raw",
            source_url_field=None,
            snippet_source_fields={"title": ("title",)},
        )
    bare_key_str: Any = "amendment_id"
    with pytest.raises(ValueError, match="key_fields must be a sequence"):
        ddk_bridge.SearchSourceMapping(
            source_id="amendments",
            table_name="amendments",
            search_collection="legislation",
            key_fields=bare_key_str,
            key_encoding="raw",
            source_url_field=None,
            snippet_source_fields={"title": ("purpose",)},
        )
    bare_snippet_cols: Any = {"title": "purpose"}
    with pytest.raises(ValueError, match="non-empty sequence"):
        ddk_bridge.SearchSourceMapping(
            source_id="amendments",
            table_name="amendments",
            search_collection="legislation",
            key_fields=("amendment_id",),
            key_encoding="raw",
            source_url_field=None,
            snippet_source_fields=bare_snippet_cols,
        )
    with pytest.raises(ValueError, match="whitespace-padded"):
        ddk_bridge.SearchSourceMapping(
            source_id="amendments",
            table_name="amendments",
            search_collection="legislation",
            key_fields=(" amendment_id",),
            key_encoding="raw",
            source_url_field=None,
            snippet_source_fields={"title": ("purpose",)},
        )
    with pytest.raises(ValueError, match="whitespace-padded"):
        ddk_bridge.SearchSourceMapping(
            source_id="amendments",
            table_name="amendments",
            search_collection="legislation",
            key_fields=("amendment_id",),
            key_encoding="raw",
            source_url_field="url ",
            snippet_source_fields={"title": ("purpose",)},
        )
    with pytest.raises(ValueError, match="whitespace-padded"):
        ddk_bridge.SearchSourceMapping(
            source_id="amendments",
            table_name="amendments",
            search_collection="legislation",
            key_fields=("amendment_id",),
            key_encoding="raw",
            source_url_field=None,
            snippet_source_fields={"title": ("purpose ",)},
        )


def test_search_source_map_ddk_schema_validation() -> None:
    sp = _require_ddk_multi_collection()
    full_map = ddk_bridge.build_search_source_map(indexed_collections=ddk_bridge.SEARCH_COLLECTIONS)
    validated = sp.validate_search_source_map(full_map)
    assert len(validated) == 95
    assert len(ddk_bridge.SEARCH_COLLECTIONS) == 17
    for sid, target in validated.items():
        assert "sourceUrlField" not in target or target["sourceUrlField"] is not None
        parsed = sp.parse_search_source_target(target)
        assert parsed is not None, f"parse_search_source_target rejected {sid!r}"
        assert sp.resolve_target_collection(parsed, None) == target["searchCollection"]


def test_wave4_tier2_tier3_search_source_map_targets_and_homogeneity() -> None:
    """Confirm all 15 Wave 4 targets (5 collections) and all 95/17 SpicyGov targets validate cleanly."""
    sp = _require_ddk_multi_collection()
    wave4_expected = {
        "lobbying_and_cms_directories": {
            "cms_medicare_provider",
            "cms_open_payments_summaries",
            "lobbying_activity_lobbyists",
        },
        "nonprofit_irs990": {
            "irs990_filings",
        },
        "political_irs527": {
            "irs527_eains",
            "irs527_related_entities",
        },
        "fec_campaign_finance": {
            "fec_account_transfers",
            "fec_allocated_disbursements",
            "fec_communication_costs",
            "fec_debts",
            "fec_disbursements",
            "fec_electioneering_communications",
            "fec_independent_expenditures",
            "fec_intercommittee_transactions",
        },
        "court_opinions": {"court_opinions"},
    }
    assert sum(len(v) for v in wave4_expected.values()) == 15
    for col, expected_sids in wave4_expected.items():
        assert col in ddk_bridge.SEARCH_SOURCES_BY_COLLECTION
        actual_sids = {m.source_id for m in ddk_bridge.SEARCH_SOURCES_BY_COLLECTION[col]}
        assert actual_sids == expected_sids

    # Confirm all 17 collections have homogeneous text-field sets across member sources
    # and zero explicit composite ODCS column references.
    odcs_props_by_table: dict[str, dict[str, dict[str, Any]]] = {}
    for family in sorted(odcs_contracts.FAMILY_TABLES):
        loaded = odcs_contracts.load_enrolled_family_contract(family)
        assert loaded is not None
        contract, _ = loaded
        for schema_obj in contract.get("schema") or ():
            odcs_props_by_table[schema_obj["name"]] = {
                prop["name"]: prop
                for prop in schema_obj.get("properties", ())
                if isinstance(prop, dict) and isinstance(prop.get("name"), str)
            }

    for col in ddk_bridge.SEARCH_COLLECTIONS:
        members = ddk_bridge.SEARCH_SOURCES_BY_COLLECTION[col]
        assert members
        text_field_sets: set[tuple[str, ...]] = set()
        for m in members:
            target = m.to_ddk_target()
            assert sp.parse_search_source_target(target) is not None
            text_fields = tuple(k for k in m.snippet_source_fields if k != "title")
            assert text_fields, f"{m.source_id}: empty text fields"
            text_field_sets.add(text_fields)
            props = odcs_props_by_table[m.table_name]
            for mapping_dict in (m.snippet_source_fields, m.derived_field_sources):
                for cols in mapping_dict.values():
                    for c in cols:
                        assert not sp._is_explicit_composite_field(props.get(c)), (
                            f"{m.source_id}: composite ODCS column ref {c!r}"
                        )
        assert len(text_field_sets) == 1, f"{col}: heterogeneous text field sets {text_field_sets!r}"


def test_e2e_search_source_map_single_and_multi_collection_ddk_disclosure() -> None:
    sp = _require_ddk_multi_collection()
    table_to_family = {
        tbl: fam for fam, tbls in odcs_contracts.FAMILY_TABLES.items() for tbl in tbls
    }
    all_search_families = tuple(
        sorted(
            {table_to_family[m.table_name] for m in ddk_bridge.SEARCH_SOURCE_MAPPINGS}
            | {"comments", "comment-attributes"}
        )
    )

    def _read_catalog_doc(server: _LoopbackR2Server, release_id: str) -> dict[str, Any]:
        cat_key = f"{ddk_bridge.BRIDGE_RELEASES_PREFIX}/{release_id}/catalog/catalog.ddk.json"
        return json.loads(server.objects[cat_key])

    with _LoopbackR2Server(require_explicit_ua=True) as srv:
        _seed_pilot_subset_bucket(srv, families=all_search_families)
        adapter = ddk_bridge.Boto3BridgeStorageAdapter(srv, bucket="spicy-regs")
        fetcher = ddk_bridge.AnonymousPublicFetcher(srv.base_url, allow_insecure_http=True)

        # 1. Default (indexed_collections=None): never advertises unindexed collections.
        pub_none = ddk_bridge.publish_bridge(
            families=("federal-register-bodies",),
            public_base_url=srv.base_url,
            storage=adapter,
            fetcher=fetcher,
            expected_prior_release_id="none",
            verify_member_bytes=False,
            purge_pointer_cache=False,
            allow_insecure_http=True,
        )
        assert pub_none["search_source_map_count"] == 0
        assert pub_none["search_collections"] == []
        cat_none = _read_catalog_doc(srv, pub_none["release_id"])
        assert ddk_bridge.SEARCH_SOURCE_MAP_EXT not in (cat_none.get("extensions") or {})

        # 2. Single-collection emission: only federal_register_bodies emitted.
        pub_single = ddk_bridge.publish_bridge(
            families=("federal-register-bodies", "amendments"),
            public_base_url=srv.base_url,
            storage=adapter,
            fetcher=fetcher,
            expected_prior_release_id=pub_none["release_id"],
            indexed_collections=("federal_register",),
            verify_member_bytes=False,
            purge_pointer_cache=False,
            allow_insecure_http=True,
        )
        assert pub_single["search_source_map_count"] == 1
        assert pub_single["search_collections"] == ["federal_register"]
        cat_single = _read_catalog_doc(srv, pub_single["release_id"])
        single_ext = cat_single["extensions"][ddk_bridge.SEARCH_SOURCE_MAP_EXT]
        assert list(single_ext) == ["federal_register_bodies"]
        assert single_ext["federal_register_bodies"]["searchCollection"] == "federal_register"

        # 3. Partial-family build safety: requesting 'legislation' when only 'amendments' is bridged.
        # Use a separate catalog so the smaller example cannot hide the Register bodies.
        partial_prefix = "ddk-catalogs/amendments"
        pub_partial = ddk_bridge.publish_bridge(
            families=("amendments",),
            public_base_url=srv.base_url,
            bridge_prefix=partial_prefix,
            storage=ddk_bridge.Boto3BridgeStorageAdapter(srv, bucket="spicy-regs", bridge_prefix=partial_prefix),
            fetcher=fetcher,
            expected_prior_release_id="none",
            indexed_collections=("legislation",),
            verify_member_bytes=False,
            purge_pointer_cache=False,
            allow_insecure_http=True,
        )
        assert pub_partial["search_source_map_count"] == 1
        cat_partial = json.loads(srv.objects[f"{partial_prefix}/releases/{pub_partial['release_id']}/catalog/catalog.ddk.json"])
        assert json.loads(srv.objects[ddk_bridge.BRIDGE_POINTER_KEY])["release_id"] == pub_single["release_id"]
        assert list(cat_partial["extensions"][ddk_bridge.SEARCH_SOURCE_MAP_EXT]) == ["amendments"]

        # 4. Full multi-collection emission across all 17 non-comment collections (95 datasets),
        #    even while the comments and comment-attributes families are also bridged in the catalog.
        pub_all = ddk_bridge.publish_bridge(
            families=all_search_families,
            public_base_url=srv.base_url,
            storage=adapter,
            fetcher=fetcher,
            expected_prior_release_id=pub_single["release_id"],
            indexed_collections=ddk_bridge.SEARCH_COLLECTIONS,
            verify_member_bytes=False,
            purge_pointer_cache=False,
            allow_insecure_http=True,
        )
        assert pub_all["search_source_map_count"] == 95
        assert pub_all["search_collections"] == list(ddk_bridge.SEARCH_COLLECTIONS)

        cat_all = _read_catalog_doc(srv, pub_all["release_id"])
        emitted_map = cat_all["extensions"][ddk_bridge.SEARCH_SOURCE_MAP_EXT]
        assert len(emitted_map) == 95
        # Verify regulatory comment tables exist in the catalog but were NOT mapped for search.
        catalog_aliases = {ds["alias"] for ds in cat_all["datasets"]}
        assert {"comments", "comments-index", "comment-attributes"} <= catalog_aliases
        for excluded in _EXCLUDED_COMMENT_NAMES:
            assert excluded not in emitted_map
            assert all(t["dataset"] != ddk_bridge._normalize_dataset_alias(excluded) for t in emitted_map.values())

        # Verify DDK public disclosure, PK disclosure, member_key decoding, and snippet/URL sanitization
        # across all emitted sources.
        maps = sp._build_catalog_maps(cat_all, "public")
        assert set(maps["source_targets"]) == set(emitted_map)

        sample_values_by_field = {
            "source_record_id": "00-10550@2000-04-26",
            "url": "https://www.gao.gov/products/b-330776",
            "update_date": "2026-12-07T18:57:07Z",
            "last_modified": "2026-12-07T18:57:07Z",
            "source_revision_sha256": "sha256:0123456789abcdef",
            "source_release_digest": "sha256:0123456789abcdef",
            "snapshot_id": "sha256:0123456789abcdef",
            "source_sha256": "sha256:0123456789abcdef",
            "printing_id": "printing:0123456789abcdef",
            "requestor_organization": "Association: Health & Care",
        }

        for mapping in ddk_bridge.SEARCH_SOURCE_MAPPINGS:
            sid = mapping.source_id
            alias = mapping.dataset_alias
            target = maps["source_targets"][sid]
            assert target["dataset"] == alias
            assert target["searchCollection"] == mapping.search_collection

            text_fields = [k for k in mapping.snippet_source_fields if k != "title"]
            meta = {
                "collection": mapping.search_collection,
                "configVersion": "0" * 64,
                "filterFields": [],
                "dateFields": [],
                "facetLabels": {},
                "preparedFields": {
                    "key": "member_key",
                    "title": "title",
                    "text": text_fields,
                    "url": "source_url",
                    "identifiers": None,
                    "date_default": None,
                },
            }
            allowed = sp._get_allowed(maps, alias, meta)
            assert allowed is not None

            # Verify public search field scope discloses title and every declared text field.
            scope = sp.public_search_field_scope(allowed, target, meta)
            assert scope["include_title"] is True, f"{sid}: title was not disclosed"
            assert scope["text"] == text_fields, f"{sid}: text scope {scope['text']} != {text_fields}"

            # Verify PK disclosure + lossless member_key decode round-trip across all 95 datasets.
            pk_disclosed, pk_fields, withheld_kf = sp.resolve_key_disclosure(
                maps["key_evidence"][alias], target, allowed, "member_key"
            )
            assert pk_disclosed is True, f"{sid}: expected pkDisclosed=True, withheld={withheld_kf}"
            assert [name for name, _ in pk_fields] == list(mapping.key_fields)
            raw_parts: list[str] = []
            expected_decoded: dict[str, Any] = {}
            for field_name, logical_type in pk_fields:
                if logical_type == "integer":
                    raw_parts.append("42")
                    expected_decoded[field_name] = 42
                else:
                    val = sample_values_by_field.get(field_name, f"val-{field_name}")
                    if mapping.key_encoding == "at" and len(pk_fields) > 1:
                        val = val.replace("@", "-")
                    raw_parts.append(val)
                    expected_decoded[field_name] = val
            sep = "@" if mapping.key_encoding == "at" else ":"
            mk = raw_parts[0] if len(raw_parts) == 1 else sep.join(raw_parts)
            decoded = sp.decode_member_key(mk, pk_fields, mapping.key_encoding)
            assert decoded == expected_decoded, (
                f"{sid}: decode_member_key({mk!r}, encoding={mapping.key_encoding!r}) "
                f"returned {decoded!r} != {expected_decoded!r}"
            )

            # Verify derivedFieldSources disclosure when W1's upgraded DDK is installed!
            has_derived_policy = hasattr(sp, "is_derived_field_disclosed")
            if has_derived_policy:
                for derived_name in mapping.derived_field_sources:
                    assert sp.is_derived_field_disclosed(derived_name, allowed, target) is True, (
                        f"{sid}: derivedFieldSources[{derived_name!r}] was NOT disclosed!"
                    )

            # Verify hit sanitization keeps unredacted snippets, title, URL (direct or derived), and PK.
            first_text = text_fields[0]
            raw_hit = {
                "source_id": sid,
                "collection": mapping.search_collection,
                "id": f"{sid}:{mk}",
                "member_key": mk,
                "title": f"Sample title for {sid}",
                "source_url": "https://example.gov/doc/1",
                "snippet": {
                    "field": first_text,
                    "source_column": first_text,
                    "text": "Verified public passage",
                    "highlights": [[0, 8]],
                },
            }
            safe_hit = sp.sanitize_search_hit(
                raw_hit, allowed, target, pk_disclosed, decoded, meta, score_verified=True
            )
            assert safe_hit["title"] == raw_hit["title"]
            assert safe_hit["snippet"].get("redacted") is not True
            assert safe_hit["snippet"]["text"] == "Verified public passage"
            expect_url = mapping.source_url_field is not None or (
                has_derived_policy and "source_url" in mapping.derived_field_sources
            )
            if expect_url:
                assert safe_hit.get("source_url") == "https://example.gov/doc/1", f"{sid}: source_url stripped"
            else:
                assert "source_url" not in safe_hit
            assert safe_hit["member_key"] == mk
            assert safe_hit["id"] == f"{sid}:{mk}"


def test_e2e_dry_run_cli_and_zero_overlap_search_source_map(tmp_path: Path) -> None:
    _require_ddk_multi_collection()
    with _LoopbackR2Server(require_explicit_ua=True) as srv:
        _seed_pilot_subset_bucket(srv, families=("federal-register-bodies", "members"))
        adapter = ddk_bridge.Boto3BridgeStorageAdapter(srv, bucket="spicy-regs")
        fetcher = ddk_bridge.AnonymousPublicFetcher(srv.base_url, allow_insecure_http=True)

        # 1. dry_run_bridge with indexed_collections=None vs enabled collection.
        dry_none = ddk_bridge.dry_run_bridge(
            families=("federal-register-bodies",),
            public_base_url=srv.base_url,
            fetcher=fetcher,
            expected_prior_release_id="none",
            allow_insecure_http=True,
        )
        assert dry_none["search_source_map_count"] == 0
        assert dry_none["search_collections"] == []

        dry_fr = ddk_bridge.dry_run_bridge(
            families=("federal-register-bodies",),
            public_base_url=srv.base_url,
            fetcher=fetcher,
            expected_prior_release_id="none",
            indexed_collections=("federal_register",),
            allow_insecure_http=True,
        )
        assert dry_fr["search_source_map_count"] == 1
        assert dry_fr["search_collections"] == ["federal_register"]
        assert srv.put_log == []

        # Invalid collection fails fast before touching remote storage.
        with pytest.raises(ddk_bridge.BridgeError, match="Unknown or unsupported search collection"):
            ddk_bridge.dry_run_bridge(
                families=("federal-register-bodies",),
                public_base_url=srv.base_url,
                fetcher=fetcher,
                expected_prior_release_id="none",
                indexed_collections=("comments",),
                allow_insecure_http=True,
            )

        # 2. Zero-overlap partial-family publish omits SEARCH_SOURCE_MAP_EXT completely.
        pub_zero = ddk_bridge.publish_bridge(
            families=("members",),
            public_base_url=srv.base_url,
            storage=adapter,
            fetcher=fetcher,
            expected_prior_release_id="none",
            indexed_collections=("federal_register",),
            verify_member_bytes=False,
            purge_pointer_cache=False,
            allow_insecure_http=True,
        )
        assert pub_zero["search_source_map_count"] == 0
        assert pub_zero["search_collections"] == []
        cat_zero = json.loads(
            srv.objects[f"{ddk_bridge.BRIDGE_RELEASES_PREFIX}/{pub_zero['release_id']}/catalog/catalog.ddk.json"]
        )
        assert ddk_bridge.SEARCH_SOURCE_MAP_EXT not in (cat_zero.get("extensions") or {})

        # 3. CLI main(["--dry-run", "--indexed-collections", ...]) success and error exit code.
        cli_out = tmp_path / "cli-dry-search.json"
        rc_ok = ddk_bridge.main(
            [
                "--dry-run",
                "--bridge-prefix",
                "ddk-catalogs/preview",
                "--families",
                "federal-register-bodies",
                "--indexed-collections",
                "federal_register",
                "--expect-prior-release-id",
                "auto",
                "--public-base-url",
                srv.base_url,
                "--allow-insecure-http",
                "--output",
                str(cli_out),
            ]
        )
        assert rc_ok == 0
        cli_doc = json.loads(cli_out.read_text(encoding="utf-8"))
        assert cli_doc["search_source_map_count"] == 1
        assert cli_doc["search_collections"] == ["federal_register"]

        rc_bad = ddk_bridge.main(
            [
                "--dry-run",
                "--families",
                "federal-register-bodies",
                "--indexed-collections",
                "comments",
                "--public-base-url",
                srv.base_url,
                "--allow-insecure-http",
            ]
        )
        assert rc_bad == 1

        rc_blank = ddk_bridge.main(
            [
                "--dry-run",
                "--families",
                "federal-register-bodies",
                "--indexed-collections",
                "federal_register,,",
                "--public-base-url",
                srv.base_url,
                "--allow-insecure-http",
            ]
        )
        assert rc_blank == 1


def test_extra_search_source_mappings_and_derived_field_guards(tmp_path: Path) -> None:
    # derived_field_sources immutability and invariant guards.
    derived_any: Any = ddk_bridge.SEARCH_SOURCE_MAPPINGS[0].derived_field_sources
    with pytest.raises(TypeError):
        derived_any["x"] = ("title",)

    bare_derived_cols: Any = {"document_date": "publication_date"}
    with pytest.raises(ValueError, match="non-empty sequence"):
        ddk_bridge.SearchSourceMapping(
            source_id="amendments",
            table_name="amendments",
            search_collection="legislation",
            key_fields=("amendment_id",),
            key_encoding="raw",
            source_url_field=None,
            snippet_source_fields={"title": ("purpose",)},
            derived_field_sources=bare_derived_cols,
        )
    with pytest.raises(ValueError, match="whitespace-padded"):
        ddk_bridge.SearchSourceMapping(
            source_id="amendments",
            table_name="amendments",
            search_collection="legislation",
            key_fields=("amendment_id",),
            key_encoding="raw",
            source_url_field=None,
            snippet_source_fields={"title": ("purpose",)},
            derived_field_sources={"document_date": (" proposed_date",)},
        )

    # Declarative Wave receipt registration (matching W4/W5 receipt shapes).
    receipt = {
        "ddk_sourcemap_all": {
            "court_parentheticals": {
                "dataset": "court-parentheticals",
                "searchCollection": "court_parentheticals",
                "keyFields": ["id"],
                "keyEncoding": "raw",
                "snippetSourceFields": {"title": ["text"], "body": ["text"]},
                "derivedFieldSources": {"cited_reference": ["described_opinion_id", "citing_opinion_id"]},
            },
            "sam_entities": {
                "dataset": "sam-entities",
                "searchCollection": "sam_ofac_usaspending_dirs",
                "keyFields": ["uei"],
                "keyEncoding": "raw",
                "snippetSourceFields": {"title": ["legal_business_name"], "body": ["legal_business_name"]},
                "derivedFieldSources": {"identifiers": ["uei", "cage_code"]},
            },
        }
    }
    receipt_path = tmp_path / "wave-receipt.json"
    receipt_path.write_text(json.dumps(receipt), encoding="utf-8")

    loaded = ddk_bridge.load_extra_search_source_mappings(receipt_path)
    assert [m.source_id for m in loaded] == ["court_parentheticals", "sam_entities"]
    assert loaded[0].table_name == "court_parentheticals"
    assert loaded[1].table_name == "sam_entities"

    # Also supports per-collection nested ddk_sourcemap dicts.
    nested_path = tmp_path / "wave-nested.json"
    nested_path.write_text(
        json.dumps({"my_col": {"ddk_sourcemap": {"sam_entities": receipt["ddk_sourcemap_all"]["sam_entities"]}}}),
        encoding="utf-8",
    )
    assert [m.source_id for m in ddk_bridge.load_extra_search_source_mappings(nested_path)] == ["sam_entities"]

    # [B4] W4 receipt format: ddk_source_map_targets.spicygov (ignoring congressional-tech!)
    # and stripping null sourceUrlField so DDK parse_search_source_target accepts 100% of targets.
    w4_style = {
        "ddk_source_map_targets": {
            "spicygov": {
                "court_parentheticals": {
                    "dataset": "court-parentheticals",
                    "searchCollection": "court_parentheticals",
                    "keyFields": ["parenthetical_id"],
                    "keyEncoding": "raw",
                    "sourceUrlField": None,
                    "snippetSourceFields": {"title": ["text"], "body": ["text"]},
                    "derivedFieldSources": {"source_url": ["described_opinion_id"]},
                },
                "documents": {
                    "dataset": "documents",
                    "searchCollection": "documents_and_attributes",
                    "keyFields": ["document_id"],
                    "keyEncoding": "raw",
                    "sourceUrlField": "file_url",
                    "snippetSourceFields": {"title": ["title"], "body": ["title"]},
                    "derivedFieldSources": {"document_date": ["posted_date"]},
                },
                "docket_attributes": {
                    "dataset": "docket-attributes",
                    "searchCollection": "documents_and_attributes",
                    "keyFields": ["docket_id"],
                    "keyEncoding": "raw",
                    "sourceUrlField": None,
                    "snippetSourceFields": {"title": ["short_title"], "body": ["short_title"]},
                    "derivedFieldSources": {"source_url": ["docket_id"]},
                },
            },
            "congressional-tech": {
                "meetings": {
                    "dataset": "meetings",
                    "searchCollection": "ct_metadata",
                    "keyFields": ["event_id"],
                    "keyEncoding": "raw",
                    "snippetSourceFields": {"title": ["title"], "body": ["title"]},
                    "derivedFieldSources": {"chambers": ["chamber"]},
                },
            },
        }
    }
    w4_path = tmp_path / "w4-receipt.json"
    w4_path.write_text(json.dumps(w4_style), encoding="utf-8")
    loaded_w4 = ddk_bridge.load_extra_search_source_mappings(w4_path)
    assert [m.source_id for m in loaded_w4] == ["court_parentheticals", "docket_attributes", "documents"]
    assert all(m.search_collection != "ct_metadata" for m in loaded_w4)
    sp = _require_ddk_multi_collection()
    for m in loaded_w4:
        target = m.to_ddk_target()
        if m.source_id in {"court_parentheticals", "docket_attributes"}:
            assert "sourceUrlField" not in target
        assert sp.parse_search_source_target(target) is not None, f"DDK rejected {m.source_id}: {target}"

    parsed_cols = ddk_bridge._parse_indexed_collections_arg(
        ["federal_register,court_parentheticals,sam_ofac_usaspending_dirs"],
        extra_mappings=loaded,
    )
    assert parsed_cols == ("federal_register", "court_parentheticals", "sam_ofac_usaspending_dirs")
    combined = ddk_bridge.build_search_source_map(
        indexed_collections=parsed_cols,
        extra_mappings=loaded,
    )
    assert set(combined) == {
        "federal_register_bodies",
        "court_parentheticals",
        "sam_entities",
        "usaspending_recipients",
    }
    assert combined["court_parentheticals"]["derivedFieldSources"] == {
        "cited_reference": ["described_opinion_id", "citing_opinion_id"]
    }

    parsed_cli = ddk_bridge.build_parser().parse_args(
        [
            "--dry-run",
            "--extra-search-sourcemap",
            str(receipt_path),
            "--import-peers",
            "spicyentities,congressional-tech",
        ]
    )
    assert parsed_cli.extra_search_sourcemap == [receipt_path]
    assert parsed_cli.import_peers == ["spicyentities,congressional-tech"]


def _build_hermetic_peer_catalog(
    tmp_path: Path,
    *,
    alias: str,
    catalog_id: str,
    tables_spec: list[tuple[str, pa.Schema, tuple[str, ...]]],
    server: _LoopbackR2Server,
    bridge_prefix: str,
) -> tuple[Path, dict[str, Any]]:
    """Build and seed a minimal valid peer DDK catalog output set (catalog.ddk.json + lock + report + companions)."""
    dp = ddk_bridge._load_ddk_publication()
    ext_tables = []
    local_parquets: dict[str, Path] = {}
    for table_name, schema, pk_cols in tables_spec:
        buf = io.BytesIO()
        tbl = pa.table({f.name: [_sample_value(f.type, 0)] for f in schema}, schema=schema)
        pq.write_table(tbl, buf)
        pq_bytes = buf.getvalue()
        pq_sha = sha256(pq_bytes).hexdigest()
        remote_key = f"peer-data/{alias}/{table_name}.parquet"
        server.seed(remote_key, pq_bytes, content_type="application/octet-stream")
        pq_file = tmp_path / f"{alias}_{table_name}.parquet"
        pq_file.write_bytes(pq_bytes)
        local_parquets[remote_key] = pq_file

        props = []
        for field in schema:
            ltype = "integer" if pa.types.is_integer(field.type) else "string"
            ptype = "Int64" if pa.types.is_integer(field.type) else "Utf8"
            prop: dict[str, Any] = {
                "name": field.name,
                "logicalType": ltype,
                "physicalType": ptype,
            }
            if field.name in pk_cols:
                prop["primaryKey"] = True
                prop["primaryKeyPosition"] = pk_cols.index(field.name) + 1
            props.append(prop)
        contract_doc = {
            "apiVersion": "v3.2.0",
            "kind": "DataContract",
            "id": f"urn:peer:{alias}:contract:{table_name}",
            "version": "1.0.0",
            "status": "active",
            "name": table_name,
            "schema": [{"name": table_name, "physicalName": table_name, "properties": props}],
        }
        ext_tables.append(
            dp.ExternalTableSpec(
                table_name=table_name,
                contract=contract_doc,
                members=(
                    dp.ExternalParquetObjectSpec(
                        table_name=table_name,
                        remote_key=remote_key,
                        sha256=pq_sha,
                        size=len(pq_bytes),
                        rows=1,
                        url=f"{server.base_url}/{remote_key}",
                        allow_insecure_http=True,
                    ),
                ),
                contract_object=table_name,
                catalog_id=f"urn:{alias}:dataset:{table_name.replace('_', '-')}",
                schema_profile=ddk_bridge.DDK_MANAGED_SCHEMA_V3,
                normalize_arrow_encodings=False,
                check_column_order=True,
            )
        )

    out_dir = tmp_path / f"peer_out_{alias}"
    bundle_dir = tmp_path / f"peer_bundle_{alias}"
    dest = ddk_bridge.make_bridge_destination(
        bucket="spicy-regs",
        bridge_prefix=bridge_prefix,
        public_base_url=server.base_url,
        allow_insecure_http=True,
    )
    adapter = ddk_bridge.Boto3BridgeStorageAdapter(server, bucket="spicy-regs", bridge_prefix=bridge_prefix)
    fetcher = ddk_bridge.AnonymousPublicFetcher(server.base_url, allow_insecure_http=True)
    bundle = dp.build_external_generation_bundle(
        tables=ext_tables,
        destination=dest,
        output_dir=out_dir,
        bundle_dir=bundle_dir,
        dataset=alias,
        expected_prior_release_id=None,
        catalog_id=catalog_id,
        project_id=f"urn:{alias}:project:public",
        version="1.0.0",
        authority=f"urn:{alias}:authority:test",
        purpose="shadow-read",
        observed_at="2026-12-09T00:00:00Z",
        audience="public",
        exports=("dcat", "graph"),
        verify_schema_parity=True,
        schema_profile=ddk_bridge.DDK_MANAGED_SCHEMA_V3,
        normalize_arrow_encodings=False,
        check_column_order=True,
        synthesize_iceberg=True,
        local_parquet_paths=local_parquets,
        base_url=server.base_url,
        allow_insecure_http=True,
        user_agent=ddk_bridge.BRIDGE_USER_AGENT,
    )
    pub_rec = dp.publish_and_verify_remote_publication(
        bundle,
        storage=adapter,
        anonymous_fetch=fetcher,
        expected_prior_release_id=None,
        verify_schema_parity=False,
        verify_member_bytes=False,
        allow_insecure_http=True,
        user_agent=fetcher.user_agent,
    )
    return out_dir, pub_rec


def test_e2e_cross_catalog_imports_and_relationships_ss_k8lf(tmp_path: Path) -> None:
    _require_ddk_multi_collection()
    with _LoopbackR2Server(require_explicit_ua=True) as srv:
        # 1. Build & publish hermetic peer catalogs (spicyentities + congressional-tech).
        se_dir, _ = _build_hermetic_peer_catalog(
            tmp_path,
            alias="spicyentities",
            catalog_id="urn:spicyentities:catalog:public",
            tables_spec=[
                (
                    "entity_identifiers",
                    pa.schema(
                        [
                            pa.field("entity_kind", pa.string()),
                            pa.field("source_system", pa.string()),
                            pa.field("source_identifier", pa.string()),
                            pa.field("person_id", pa.string()),
                            pa.field("org_id", pa.string()),
                        ]
                    ),
                    ("entity_kind", "source_system", "source_identifier"),
                ),
            ],
            server=srv,
            bridge_prefix="ddk-catalogs/spicyentities",
        )
        ct_dir, _ = _build_hermetic_peer_catalog(
            tmp_path,
            alias="congressional-tech",
            catalog_id="urn:congressional-tech:catalog:archive",
            tables_spec=[
                (
                    "bills",
                    pa.schema([pa.field("bill_id", pa.string()), pa.field("title", pa.string())]),
                    ("bill_id",),
                ),
                (
                    "members",
                    pa.schema([pa.field("bioguide_id", pa.string()), pa.field("name", pa.string())]),
                    ("bioguide_id",),
                ),
            ],
            server=srv,
            bridge_prefix="ddk-catalogs/congressional-tech",
        )

        # 2. Seed SpicyGov families that have cross-catalog links to both peers.
        _seed_pilot_subset_bucket(srv, families=("members", "bill-family", "amendments", "dockets"))
        adapter = ddk_bridge.Boto3BridgeStorageAdapter(srv, bucket="spicy-regs")
        fetcher = ddk_bridge.AnonymousPublicFetcher(srv.base_url, allow_insecure_http=True)

        # 3. Publish SpicyGov with BOTH peer catalogs bound (local dir for CT + remote R2 HTTP for spicyentities!).
        pub_res = ddk_bridge.publish_bridge(
            families=("members", "bill-family", "amendments", "dockets"),
            public_base_url=srv.base_url,
            storage=adapter,
            fetcher=fetcher,
            expected_prior_release_id="none",
            indexed_collections=("legislation", "rulemaking_dockets"),
            import_peers=[
                "spicyentities=ddk-catalogs/spicyentities",
                f"congressional-tech={ct_dir}",
            ],
            verify_member_bytes=False,
            purge_pointer_cache=False,
            allow_insecure_http=True,
        )
        assert pub_res["import_count"] == 2
        assert pub_res["imported_catalogs"] == ["congressional-tech", "spicyentities"]
        assert pub_res["cross_catalog_relationship_count"] >= 6

        cat_key = f"{ddk_bridge.BRIDGE_RELEASES_PREFIX}/{pub_res['release_id']}/catalog/catalog.ddk.json"
        rep_key = f"{ddk_bridge.BRIDGE_RELEASES_PREFIX}/{pub_res['release_id']}/catalog/catalog.report.json"
        cat_doc = json.loads(srv.objects[cat_key])
        rep_doc = json.loads(srv.objects[rep_key])

        assert rep_doc["decision"] == "passed"
        assert set(cat_doc.get("imports") or {}) == {"spicyentities", "congressional-tech"}
        assert cat_doc["imports"]["spicyentities"]["id"] == "urn:spicyentities:catalog:public"
        assert cat_doc["imports"]["spicyentities"]["lockSha256"] == sha256((se_dir / "catalog.lock.json").read_bytes()).hexdigest()
        assert cat_doc["imports"]["congressional-tech"]["id"] == "urn:congressional-tech:catalog:archive"
        assert cat_doc["imports"]["congressional-tech"]["lockSha256"] == sha256((ct_dir / "catalog.lock.json").read_bytes()).hexdigest()

        cross_rels = [r for r in cat_doc.get("relationships", ()) if "catalog" in (r.get("target") or {})]
        assert len(cross_rels) == pub_res["cross_catalog_relationship_count"]
        se_member_rel = next(
            r for r in cross_rels if r["source"]["dataset"] == "members" and r["target"]["catalog"] == "spicyentities"
        )
        assert se_member_rel["cardinality"] == "many_to_one"
        assert se_member_rel["target"]["dataset"] == "entity-identifiers"
        assert se_member_rel["target"]["when"] == {
            "all": [{"field": "entity_kind", "equals": "person"}, {"field": "source_system", "equals": "bioguide"}]
        }
        ct_bill_rel = next(
            r for r in cross_rels if r["source"]["dataset"] == "congress-bills" and r["target"]["catalog"] == "congressional-tech"
        )
        assert ct_bill_rel["target"]["dataset"] == "bills"

        # 4. Also verify dry-run CLI with --import-peers over remote loopback HTTP!
        cli_out = tmp_path / "cli-imports.json"
        rc = ddk_bridge.main(
            [
                "--dry-run",
                "--bridge-prefix",
                "ddk-catalogs/preview",
                "--families",
                "members,dockets",
                "--import-peers",
                "spicyentities=ddk-catalogs/spicyentities",
                "--expect-prior-release-id",
                "auto",
                "--public-base-url",
                srv.base_url,
                "--allow-insecure-http",
                "--output",
                str(cli_out),
            ]
        )
        assert rc == 0
        cli_doc = json.loads(cli_out.read_text(encoding="utf-8"))
        assert cli_doc["import_count"] == 1
        assert cli_doc["imported_catalogs"] == ["spicyentities"]
        assert cli_doc["cross_catalog_relationship_count"] == 2

        # [W6] Defense-in-depth containment guard: reject unsafe rel_path traversal in peer catalog.lock.json.
        for bad_rel_path in ("../escaped.json", "/etc/passwd", "sub/../../escaped.json"):
            evil_lock = json.dumps(
                {
                    "extensions": {
                        "urn:ddk:catalog:output-set": [
                            {"path": bad_rel_path, "sha256": "0" * 64, "role": "companion"}
                        ]
                    }
                }
            ).encode()
            evil_lock_sha = sha256(evil_lock).hexdigest()
            evil_rel = json.dumps(
                {
                    "catalog_artifacts": [
                        {
                            "name": "catalog.lock.json",
                            "remote_key": "ddk-catalogs/evil/lock.json",
                            "sha256": evil_lock_sha,
                        },
                        {
                            "name": bad_rel_path,
                            "remote_key": "ddk-catalogs/evil/evil.json",
                            "sha256": sha256(b"{}").hexdigest(),
                        },
                    ]
                }
            ).encode()
            evil_ptr = json.dumps(
                {
                    "release_manifest": {
                        "remote_key": "ddk-catalogs/evil/release.json",
                        "sha256": sha256(evil_rel).hexdigest(),
                    }
                }
            ).encode()
            srv.seed("ddk-catalogs/evil/current.json", evil_ptr, content_type="application/json")
            srv.seed("ddk-catalogs/evil/release.json", evil_rel, content_type="application/json")
            srv.seed("ddk-catalogs/evil/lock.json", evil_lock, content_type="application/json")
            srv.seed("ddk-catalogs/evil/evil.json", b"{}", content_type="application/json")
            with pytest.raises(ddk_bridge.BridgeError, match="Unsafe peer artifact path|escapes staging"):
                ddk_bridge.resolve_peer_catalog_imports(
                    ["evil=ddk-catalogs/evil"],
                    stage_dir=tmp_path / "evil-stage",
                    fetcher=fetcher,
                    allow_insecure_http=True,
                )


def test_each_federal_register_refresh_rebuilds_the_approvals_that_read_it() -> None:
    """The catalog refuses approvals built from older inputs, so an input that moves alone blocks every publish."""
    import yaml

    from spicy_regs.pipelines.rollups.state_program_approvals import StateProgramApprovalsRollup as Approvals

    writers = {"federal_register.parquet": "rollup-federal-register",
               "federal_register_document_bodies.parquet": "rollup-federal-register-bodies"}
    assert writers.keys() == {*Approvals.inputs, *Approvals.remote_inputs}
    workflows = Path(__file__).resolve().parents[1] / ".github/workflows"
    for name in writers.values():
        job = yaml.safe_load((workflows / f"{name}.yml").read_text())["jobs"]["approvals"]
        assert job["needs"] == "run" and job["if"] == "${{ !inputs.skip_upload }}"
        assert job["uses"] == "./.github/workflows/_rollup.yml"
        assert job["with"]["command"] == "run-rollup-state-program-approvals"
        assert job["with"]["approvals_if_changed"] is True and job["with"]["resume_mode"] == "off"


def test_each_refresh_that_feeds_the_rulemaking_tables_rebuilds_them() -> None:
    """The catalog refuses rulemaking tables built from older inputs, so each input's own refresh rebuilds them."""
    import yaml

    from spicy_regs.pipelines.rulemaking_dataset import RulemakingDatasetPipeline

    # The daily sweep writes dockets and documents, then rebuilds the tables itself.
    writers = {"dockets.parquet": ("_regulations-refresh", "derived"),
               "documents.parquet": ("_regulations-refresh", "derived"),
               "federal_register.parquet": ("rollup-federal-register", "docket-links"),
               "fr_docket_links.parquet": ("rollup-federal-register", "docket-links"),
               "unified_agenda.parquet": ("rollup-unified-agenda", "run")}
    assert writers.keys() == set(RulemakingDatasetPipeline.source_inputs)
    workflows = Path(__file__).resolve().parents[1] / ".github/workflows"
    for name, after in set(writers.values()):
        job = yaml.safe_load((workflows / f"{name}.yml").read_text())["jobs"]["rulemaking"]
        assert job["needs"] == after and "!inputs.skip_upload" in job["if"]
        assert job["uses"] == "./.github/workflows/materialize-rulemaking.yml"


def test_scheduled_ddk_waits_for_successful_consumer_refresh() -> None:
    import yaml

    workflows = Path(__file__).resolve().parents[1] / ".github/workflows"
    bridge = yaml.safe_load((workflows / "publish-ddk-bridge.yml").read_text())
    etl = yaml.safe_load((workflows / "etl-new-pipeline.yml").read_text())
    assert set(bridge[True]) == {"workflow_call", "workflow_dispatch"}
    approvals = etl["jobs"]["refresh-approvals"]
    assert approvals["needs"] == "refresh-consumers"
    assert approvals["uses"] == "./.github/workflows/_rollup.yml"
    assert approvals["with"]["command"] == "run-rollup-state-program-approvals"
    assert approvals["with"]["approvals_if_changed"] is True
    assert approvals["with"]["resume_mode"] == "off"
    assert approvals["if"] == (
        "needs.refresh-consumers.result == 'success' && github.ref == 'refs/heads/main' && "
        "(github.event_name == 'schedule' || inputs.resume_scheduled_sweep)"
    )
    rollup = yaml.safe_load((workflows / "_rollup.yml").read_text())
    inputs = rollup[True]["workflow_call"]["inputs"]
    assert inputs["approvals_if_changed"]["default"] is False
    assert approvals["with"].get("skip_upload", inputs["skip_upload"]["default"]) is False
    [run] = [s for s in rollup["jobs"]["rollup"]["steps"] if 'uv run --frozen "$COMMAND"' in s.get("run", "")]
    assert run["env"]["APPROVALS_IF_CHANGED"] == "${{ inputs.approvals_if_changed }}"

    job = etl["jobs"]["publish-ddk"]
    # The approvals refresh must succeed. The index job may fail or be skipped: indexes only speed up reads.
    assert job["needs"] == ["refresh-approvals", "key-indexes"]
    assert job["if"] == "${{ !cancelled() && needs.refresh-approvals.result == 'success' }}"
    assert job["uses"] == "./.github/workflows/publish-ddk-bridge.yml"
    assert job["with"] == {"mode": "publish"}
    assert bridge[True]["workflow_call"]["inputs"]["mode"]["required"]
    publish = next(step for step in bridge["jobs"]["publish"]["steps"] if step.get("name") == "Execute DDK catalog bridge")
    assert "--rebuild-on-input-change" in publish["run"].split("publish)", 1)[1]
    assert etl[True]["workflow_dispatch"]["inputs"]["resume_scheduled_sweep"]["default"] is False


def test_key_index_job_runs_before_the_catalog_and_cannot_skip_silently() -> None:
    import yaml

    workflows = Path(__file__).resolve().parents[1] / ".github/workflows"
    indexes = yaml.safe_load((workflows / "publish-key-indexes.yml").read_text())
    etl = yaml.safe_load((workflows / "etl-new-pipeline.yml").read_text())
    alerts = yaml.safe_load((workflows / "ci-alerts.yml").read_text())
    assert etl["jobs"]["key-indexes"] == {
        "needs": "refresh-approvals", "uses": "./.github/workflows/publish-key-indexes.yml",
        "with": {"skip_ci_gate": True}, "secrets": "inherit",
    }
    assert indexes[True]["workflow_call"]["inputs"]["skip_ci_gate"]["default"] is False
    assert {"workflow_call", "schedule", "workflow_dispatch"} == set(indexes[True])
    # Two callers share the group: neither is cancelled, and it differs from the group the ETL run holds.
    assert indexes["concurrency"] == {"group": "key-indexes", "cancel-in-progress": False, "queue": "max"}
    assert indexes["concurrency"]["group"] != etl["concurrency"]["group"]
    # A called job cannot hold more than its caller grants.
    for job in indexes["jobs"].values():
        assert job.get("permissions", indexes["permissions"]).items() <= etl["permissions"].items()

    preflight, publish = indexes["jobs"]["preflight"], indexes["jobs"]["publish"]
    # The gate is a step: skipping it for the nightly call leaves the job green, so publish still runs.
    # tests/test_explorer_metadata_workflow.py runs its script.
    [gate] = preflight["steps"]
    assert gate["if"] == "${{ !inputs.skip_ci_gate }}" and "if" not in preflight
    assert publish["needs"] == "preflight" and "if" not in publish
    # A slow build must fail as a step. The job limit would cancel it, which nothing reports.
    [build] = [step for step in publish["steps"] if "publish_key_indexes.py" in step.get("run", "")]
    assert build["timeout-minutes"] <= publish["timeout-minutes"] / 2
    assert indexes["name"] in alerts[True]["workflow_run"]["workflows"]


def test_agency_rollup_checks_generation_and_contents_before_publication() -> None:
    from rulespec_artifacts import canonical_json_bytes, expected_artifact_digest

    with _LoopbackR2Server(require_explicit_ua=True) as srv:
        families = ("agency-stats",)
        _seed_pilot_subset_bucket(srv, families=families)
        index = json.loads(srv.objects[pub.INDEX_V2_KEY])
        for family, files in {"dockets": ["dockets"], "documents": ["documents"],
                              "comments": ["comments", "comments_index"]}.items():
            index["families"][family] = {
                "artifactDigest": "sha256:" + sha256(family.encode()).hexdigest(),
                "tables": {key + ".parquet": {"byteSize": 12, "sha256": "sha256:" + "c" * 64} for key in files},
            }
        entry = index["families"]["agency-stats"]
        expected = {k: pub.table_pin(index, k)
                    for k in ("dockets.parquet", "documents.parquet", "comments.parquet", "comments_index.parquet")}

        def collect(parents):
            root = {"logicalId": entry["logicalId"], "inputs": [], "spec": {"family": "agency-stats", "parents": parents}}
            digest = expected_artifact_digest(root)
            root["artifactDigest"] = entry["artifactDigest"] = digest
            prefix = "generations/agency-stats/" + digest.split(":")[1]
            entry["prefix"] = prefix
            srv.seed(f"{prefix}/artifact.json", canonical_json_bytes(root))
            srv.seed(pub.INDEX_V2_KEY, json.dumps(index).encode())
            return ddk_bridge.collect_pilot_external_tables(
                families=families, public_base_url=srv.base_url, allow_insecure_http=True,
                verify_artifact_roots=False,
            )

        for change in ({"artifactDigest": "sha256:" + "d" * 64}, {"sha256": "sha256:" + "e" * 64}, {"byteSize": 11}):
            with pytest.raises(ddk_bridge.BridgeError, match="agency-stats.*dockets.parquet"):
                collect({**expected, "dockets.parquet": {**expected["dockets.parquet"], **change}})
        with pytest.raises(ddk_bridge.BridgeError, match="agency-stats.*comments.parquet"):
            collect({k: v for k, v in expected.items() if k != "comments.parquet"})
        assert collect(expected).rollup_inputs == {"agency-stats": expected}
        assert not srv.put_log


def test_rulemaking_refuses_stale_input_and_changed_pointer_before_commit() -> None:
    with _LoopbackR2Server(require_explicit_ua=True) as srv:
        _seed_pilot_subset_bucket(srv, families=("rulemaking",))
        adapter = ddk_bridge.Boto3BridgeStorageAdapter(srv, bucket="spicy-regs")

        def collect():
            return ddk_bridge.collect_pilot_external_tables(
                families=("rulemaking",), public_base_url=srv.base_url, allow_insecure_http=True,
            )

        collection = collect()
        original = srv.objects[pub.INDEX_V2_KEY]
        index = json.loads(original)
        index["families"]["dockets"]["artifactDigest"] = "sha256:" + "9" * 64
        srv.seed(pub.INDEX_V2_KEY, json.dumps(index).encode())
        with pytest.raises(ddk_bridge.BridgeError, match="rulemaking.*dockets.parquet"):
            collect()
        guarded = ddk_bridge._PointerCommitHookStorage(
            adapter, pointer_key=ddk_bridge.BRIDGE_POINTER_KEY, collection=collection, purge=False, prior_release_id=None,
        )
        with pytest.raises(ddk_bridge.BridgeError, match="publication.v2.json"):
            guarded.put_bytes(ddk_bridge.BRIDGE_POINTER_KEY, b"candidate", if_none_match=True)
        srv.seed(pub.INDEX_V2_KEY, original)
        srv.seed(pub.SNAPSHOT_POINTER, b"{}")
        with pytest.raises(ddk_bridge.BridgeError, match="rulemaking/latest.json"):
            guarded.put_bytes(ddk_bridge.BRIDGE_POINTER_KEY, b"candidate", if_none_match=True)
        assert not srv.put_log


def _build_test_federation_catalog(
    root: Path,
    *,
    name: str,
    catalog_id: str,
    table_name: str,
    concept: str,
    anchor_entity: bool,
) -> tuple[Any, dict[str, str], dict[str, bytes]]:
    """Build a minimal real public DDK catalog bundle with identifier concepts for federation tests."""
    from importlib import import_module

    dp = import_module("ddk.publication")
    pq_path = root / f"{name}_{table_name}.parquet"
    if anchor_entity:
        table_data = pa.table({"entity_id": ["E1", "E2"], "label": ["A", "B"]})
        properties: list[dict[str, Any]] = [
            {
                "name": "entity_id",
                "logicalType": "string",
                "primaryKey": True,
                "required": True,
                "customProperties": [
                    {"property": "concept", "vendor": "ddk", "value": concept},
                    {"property": "conceptKind", "vendor": "ddk", "value": "identifier"},
                    {"property": "conceptDescription", "vendor": "ddk", "value": "Canonical entity identifier"},
                ],
            },
            {"name": "label", "logicalType": "string"},
        ]
    else:
        table_data = pa.table(
            {"row_id": ["R1", "R2"], "entity_id": ["E1", "E2"], "related_entity_id": ["E2", "E1"]},
        )
        properties = [
            {"name": "row_id", "logicalType": "string", "primaryKey": True, "required": True},
            {
                "name": "entity_id",
                "logicalType": "string",
                "customProperties": [
                    {"property": "concept", "vendor": "ddk", "value": concept},
                    {"property": "conceptKind", "vendor": "ddk", "value": "identifier"},
                    {"property": "conceptDescription", "vendor": "ddk", "value": "Canonical entity identifier"},
                ],
            },
            {
                "name": "related_entity_id",
                "logicalType": "string",
                "customProperties": [
                    {"property": "concept", "vendor": "ddk", "value": concept},
                    {"property": "conceptKind", "vendor": "ddk", "value": "identifier"},
                    {"property": "conceptDescription", "vendor": "ddk", "value": "Canonical entity identifier"},
                ],
            },
        ]
    pq.write_table(table_data, pq_path)
    raw = pq_path.read_bytes()
    remote_key = f"data/{name}/{table_name}.parquet"
    base_url = f"https://{name}.example.org"
    contract = {
        "apiVersion": "v3.2.0",
        "kind": "DataContract",
        "id": f"urn:test:{name}:{table_name}",
        "name": table_name,
        "version": "1.0.0",
        "status": "active",
        "schema": [
            {
                "name": table_name,
                "physicalType": "table",
                "properties": properties,
            }
        ],
    }
    member = dp.ExternalParquetObjectSpec(
        table_name=table_name,
        remote_key=remote_key,
        sha256=sha256(raw).hexdigest(),
        size=len(raw),
        rows=2,
        url=f"{base_url}/{remote_key}",
    )
    table = dp.ExternalTableSpec(table_name=table_name, contract=contract, members=(member,))
    dest = dp.RemoteDestination(
        owned_prefix=f"s3://bucket-{name}/ddk-catalogs/{name}",
        release_prefix=f"ddk-catalogs/{name}/releases",
        pointer_key=f"ddk-catalogs/{name}/current.json",
    )
    bundle = dp.build_external_generation_bundle(
        tables=[table],
        destination=dest,
        output_dir=root / f"bundle_{name}",
        dataset=name,
        catalog_id=catalog_id,
        project_id=f"urn:test:{name}:project",
        version="1.0.0",
        authority=f"urn:test:{name}:authority",
        observed_at="2026-01-01T00:00:00Z",
        local_parquet_paths={remote_key: pq_path},
        base_url=base_url,
        synthesize_iceberg=False,
        exports=(),
    )
    rel_prefix = f"ddk-catalogs/{name}/releases/{bundle.release_id}/catalog"
    urls: dict[str, bytes] = {
        f"{base_url}/ddk-catalogs/{name}/current.json": bundle.plan.pointer_bytes,
        f"{base_url}/{rel_prefix}/release.manifest.json": bundle.plan.manifest_bytes,
    }
    for path in bundle.catalog_dir.rglob("*"):
        if path.is_file():
            rel = path.relative_to(bundle.catalog_dir).as_posix()
            urls[f"{base_url}/{rel_prefix}/{rel}"] = path.read_bytes()
    spec = {
        "id": catalog_id,
        "title": name.title(),
        "url": f"{base_url}/{rel_prefix}/catalog.ddk.json",
        "lockSha256": bundle.lock_sha256,
        "current": f"{base_url}/ddk-catalogs/{name}/current.json",
    }
    return bundle, spec, urls


def test_federation_publication_is_scoped_and_create_only() -> None:
    pytest.importorskip("ddk")
    srv = _LoopbackR2Server()
    prefix = ddk_bridge.FEDERATION_PREFIX
    adapter = ddk_bridge.Boto3BridgeStorageAdapter(srv, bucket="spicy-regs", bridge_prefix=prefix)
    digest = sha256(b"{}").hexdigest()
    allowed_keys = (
        f"{prefix}/objects/{digest}/record-graph.json",
        f"{prefix}/objects/{digest}/routes.sql",
        f"{prefix}/objects/{digest}/traverse.sql",
        f"{prefix}/objects/{digest}/ontology-index.json",
        f"{prefix}/objects/{digest}/ontology-concepts-000.json",
        f"{prefix}/objects/{digest}/profile.json",
        f"{prefix}/releases/{digest}/federation.json",
    )
    for key in allowed_keys:
        adapter.put_bytes(key, b"{}", if_none_match=True)
        assert srv.cache_controls[key] == ddk_bridge.CACHE_CONTROL_IMMUTABLE

    existing_key = f"{prefix}/objects/{digest}/record-graph.json"
    for bad, create, expected_code in [
        (existing_key, True, "CATALOG-REMOTE-CONFLICT"),
        (existing_key, False, "CATALOG-REMOTE-CONFLICT"),
        (f"{prefix}/objects/{digest}/other", True, "CATALOG-WRITE-OUTSIDE-PREFIX"),
        (f"{prefix}/objects/{digest}/ontology-concepts-0.json", True, "CATALOG-WRITE-OUTSIDE-PREFIX"),
        (f"{prefix}/releases/{digest}/other.json", True, "CATALOG-WRITE-OUTSIDE-PREFIX"),
        (f"{prefix}/releases/not-a-sha/federation.json", True, "CATALOG-WRITE-OUTSIDE-PREFIX"),
        (ddk_bridge.BRIDGE_POINTER_KEY, True, "CATALOG-WRITE-OUTSIDE-PREFIX"),
        (adapter.pointer_key, False, "CATALOG-REMOTE-CONFLICT"),
    ]:
        with pytest.raises(Exception) as exc:
            adapter.put_bytes(bad, b"{}", if_none_match=create)
        assert getattr(exc.value, "code", None) == expected_code

    # Reject current.json on the non-pointer branch even when pointer_key is overridden.
    alt_adapter = ddk_bridge.Boto3BridgeStorageAdapter(
        srv, bucket="spicy-regs", bridge_prefix=prefix, pointer_key=f"{prefix}/alt.json",
    )
    with pytest.raises(Exception) as exc:
        alt_adapter.put_bytes(f"{prefix}/current.json", b"{}", if_none_match=True)
    assert getattr(exc.value, "code", None) == "CATALOG-WRITE-OUTSIDE-PREFIX"
    assert len(srv.put_log) == len(allowed_keys)


def test_federation_storage_adapter_accepts_every_key_emitted_by_build_federation(tmp_path: Path) -> None:
    """Contract test: every key emitted by ddk.federation.build_federation() passes Boto3BridgeStorageAdapter."""
    from importlib import import_module

    pytest.importorskip("ddk")
    ddk_fed = import_module("ddk.federation")
    concept = "urn:test:concept:entity-id"
    b_alpha, s_alpha, _ = _build_test_federation_catalog(
        tmp_path,
        name="alpha",
        catalog_id="urn:test:catalog:alpha",
        table_name="entities",
        concept=concept,
        anchor_entity=True,
    )
    b_beta, s_beta, _ = _build_test_federation_catalog(
        tmp_path,
        name="beta",
        catalog_id="urn:test:catalog:beta",
        table_name="filings",
        concept=concept,
        anchor_entity=False,
    )
    rel_id = "urn:test:rel:alpha-beta-entity"
    fed_base = f"{ddk_bridge.DEFAULT_PUBLIC_BASE_URL}/{ddk_bridge.FEDERATION_PREFIX}/"
    profile = {
        "id": fed_base,
        "title": "Contract Test Federation",
        "catalogs": {"alpha": s_alpha, "beta": s_beta},
        "relationships": [
            {
                "id": rel_id,
                "source": {"catalog": "alpha", "dataset": "entities", "fields": ["entity_id"]},
                "target": {"catalog": "beta", "dataset": "filings", "fields": ["entity_id"]},
            }
        ],
        "deriveJoins": True,
        "example": {
            "description": "Traverse alpha entities to beta filings",
            "path": [{"id": rel_id, "direction": "forward"}],
            "start": "E1",
            "end": "E1",
        },
    }
    emitted = ddk_fed.build_federation(profile, {"alpha": b_alpha.catalog_dir, "beta": b_beta.catalog_dir})

    # Verify build_federation() actually emitted every expected federation asset class.
    basenames = {Path(rel_key).name for rel_key in emitted}
    assert {
        "current.json",
        "federation.json",
        "record-graph.json",
        "profile.json",
        "ontology-index.json",
        "ontology-concepts-000.json",
        "routes.sql",
        "traverse.sql",
    } <= basenames
    graph = json.loads(next(v for k, v in emitted.items() if k.endswith("/record-graph.json")))
    assert any(edge.get("origin") == "derived" for edge in graph["edges"])

    srv = _LoopbackR2Server()
    prefix = ddk_bridge.FEDERATION_PREFIX
    adapter = ddk_bridge.Boto3BridgeStorageAdapter(srv, bucket="spicy-regs", bridge_prefix=prefix)

    # Every non-pointer emitted key succeeds create-only with immutable Cache-Control.
    for rel_key, payload in sorted(emitted.items()):
        if rel_key == "current.json":
            continue
        full_key = f"{prefix}/{rel_key}"
        result = adapter.put_bytes(full_key, payload, if_none_match=True)
        assert result["key"] == full_key
        assert srv.cache_controls[full_key] == ddk_bridge.CACHE_CONTROL_IMMUTABLE
        assert srv.objects[full_key] == payload
        with pytest.raises(Exception) as exc:
            adapter.put_bytes(full_key, payload, if_none_match=False)
        assert getattr(exc.value, "code", None) == "CATALOG-REMOTE-CONFLICT"
        with pytest.raises(Exception) as exc:
            adapter.put_bytes(full_key, payload, if_match=result["etag"])
        assert getattr(exc.value, "code", None) == "CATALOG-REMOTE-CONFLICT"

    # Pointer key succeeds with initial create CAS and conditional if_match CAS update.
    pointer_key = f"{prefix}/current.json"
    first_ptr = adapter.put_bytes(pointer_key, emitted["current.json"], if_none_match=True)
    assert srv.cache_controls[pointer_key] == ddk_bridge.CACHE_CONTROL_POINTER
    second_ptr = adapter.put_bytes(pointer_key, emitted["current.json"], if_match=first_ptr["etag"])
    assert second_ptr["key"] == pointer_key
    assert srv.cache_controls[pointer_key] == ddk_bridge.CACHE_CONTROL_POINTER

    # Keys outside FEDERATION_PREFIX or unknown filenames under objects/<sha>/ fail with CATALOG-WRITE-OUTSIDE-PREFIX.
    sample_digest = sha256(b"unknown").hexdigest()
    for disallowed_key in (
        f"ddk-catalogs/spicy-regs/objects/{sample_digest}/profile.json",
        f"other-prefix/objects/{sample_digest}/record-graph.json",
        f"{prefix}/objects/{sample_digest}/unknown.json",
        f"{prefix}/objects/{sample_digest}/profile.json.bak",
        f"{prefix}/releases/{sample_digest}/unexpected.json",
    ):
        with pytest.raises(Exception) as exc:
            adapter.put_bytes(disallowed_key, b"{}", if_none_match=True)
        assert getattr(exc.value, "code", None) == "CATALOG-WRITE-OUTSIDE-PREFIX"


def test_refresh_uses_published_profile_and_forwards_allow_origin(monkeypatch, tmp_path: Path) -> None:
    from importlib import import_module
    import sys

    from spicy_regs import ddk_federation

    pytest.importorskip("ddk")
    federation_refresh = import_module("ddk.federation_refresh")
    calls: list[tuple[str, Path, Any, Any]] = []

    def record(federation_url, output, *, storage, allowed_origins):
        assert federation_url == ddk_bridge.FEDERATION_URL
        calls.append((federation_url, output, storage, allowed_origins))
        return {"status": "checked"}

    monkeypatch.setattr(federation_refresh, "refresh_published_federation", record)
    monkeypatch.setattr(r2, "verified_target_client", lambda: (_LoopbackR2Server(), r2.VERIFIED_BUCKET))
    base_args = ["refresh", "--output", str(tmp_path)]

    # Default dry-run: storage=None, allowed_origins=None, and no wheel fallback_profile passed.
    monkeypatch.setattr(sys, "argv", base_args)
    ddk_federation.main()
    assert calls[-1] == (ddk_bridge.FEDERATION_URL, tmp_path, None, None)

    # --publish binds the scoped federation storage adapter.
    monkeypatch.setattr(sys, "argv", [*base_args, "--publish"])
    ddk_federation.main()
    assert calls[-1][2].pointer_key == "ddk-catalogs/federation/current.json"
    assert calls[-1][3] is None

    # Repeatable --allow-origin forwards the exact list of origins.
    monkeypatch.setattr(
        sys,
        "argv",
        [
            *base_args,
            "--allow-origin",
            "https://data.spicygov.ai",
            "--allow-origin",
            "https://dad.spicygov.ai",
        ],
    )
    ddk_federation.main()
    assert calls[-1][2] is None
    assert calls[-1][3] == ["https://data.spicygov.ai", "https://dad.spicygov.ai"]

    # --prior-checks forwards an existing checks.json path without changing the default no-flag signature.
    prior_path = tmp_path / "checks.json"
    prior_path.write_text("{}", encoding="utf-8")
    seen_prior: list[Path | None] = []

    def record_with_prior(federation_url, output, *, storage, allowed_origins, prior_checks=None):
        seen_prior.append(prior_checks)
        return {"status": "checked"}

    monkeypatch.setattr(federation_refresh, "refresh_published_federation", record_with_prior)
    ddk_federation.main(["--output", str(tmp_path), "--prior-checks", str(prior_path)])
    assert seen_prior == [prior_path]
    ddk_federation.main(["--output", str(tmp_path), "--prior-checks", str(tmp_path / "missing.json")])
    assert seen_prior == [prior_path, None]


def test_refresh_drops_only_the_reviewed_links_that_ddk_names(monkeypatch, tmp_path: Path) -> None:
    from importlib import import_module

    from spicy_regs import ddk_federation, table_joins

    pytest.importorskip("ddk")
    coded = import_module("ddk.documents").CodedError
    [reviewed] = [table_joins.catalog_link_id(name) for name in table_joins.REMOVED_JOINS
                  if name.startswith("state_program_approvals.")]
    assert reviewed == ("urn:spicy-regs:rel:state_program_approvals:document_number.publication_date"
                        ":to:federal_register_document_bodies:document_number.publication_date")
    published, attempts = {reviewed}, []

    def refresh(federation_url, output, *, storage, allowed_origins, allow_removed_joins=frozenset()):
        attempts.append(set(allow_removed_joins))
        if unreviewed := sorted(published - set(allow_removed_joins)):
            raise coded("CATALOG-FEDERATION", f"Removed or changed joins need review: {unreviewed}")
        return {"status": "checked"}

    monkeypatch.setattr(import_module("ddk.federation_refresh"), "refresh_published_federation", refresh)
    ddk_federation.main(["--output", str(tmp_path)])
    assert attempts == [set(), {reviewed}]

    # The four broad matches are reviewed together. The exact grant-to-filing link stays.
    published = {
        "urn:spicy-regs:rel:irs990_grants:recipient_ein:to:irs990_filings:ein",
        "urn:spicy-regs:rel:sec_filings:cik:to:sec_issuer_sources:cik",
        "urn:spicy-regs:rel:sec_insider_trades:issuer_cik:to:sec_issuer_sources:cik",
        "urn:spicy-regs:rel:sec_fact_scopes:cik:to:sec_issuer_sources:cik",
    }
    attempts.clear()
    ddk_federation.main(["--output", str(tmp_path)])
    assert attempts == [set(), published]
    published.add("urn:spicy-regs:rel:irs990_grants:filing_id.ein:to:irs990_filings:filing_id.ein")
    with pytest.raises(coded, match="need review"):
        ddk_federation.main(["--output", str(tmp_path)])

    # A link nobody reviewed still stops the refresh, alone or beside a reviewed one.
    for links in ({"urn:spicy-regs:rel:a:b:to:c:d"}, {reviewed, "urn:spicy-regs:rel:a:b:to:c:d"}):
        published = links
        with pytest.raises(coded, match="need review"):
            ddk_federation.main(["--output", str(tmp_path)])

    # Once the link is gone, the refresh needs no permission.
    published, attempts[:] = set(), []
    ddk_federation.main(["--output", str(tmp_path)])
    assert attempts == [set()]


def test_refresh_drops_reviewed_derived_eavs_irs990_joins_and_still_blocks_unreviewed(
    monkeypatch, tmp_path: Path
) -> None:
    from importlib import import_module

    from spicy_regs import ddk_federation

    pytest.importorskip("ddk")
    coded = import_module("ddk.documents").CodedError
    reviewed = {
        "urn:ddk:federation:derived:ec40fe78944fe4e2",
        "urn:ddk:federation:derived:99003da5cf133172",
    }
    assert set(ddk_federation.REVIEWED_DERIVED_JOINS) == reviewed
    published, attempts = set(reviewed), []

    def refresh(federation_url, output, *, storage, allowed_origins, allow_removed_joins=frozenset()):
        attempts.append(set(allow_removed_joins))
        if unreviewed := sorted(published - set(allow_removed_joins)):
            raise coded("CATALOG-FEDERATION", f"Removed or changed joins need review: {unreviewed}")
        return {"status": "checked"}

    monkeypatch.setattr(import_module("ddk.federation_refresh"), "refresh_published_federation", refresh)
    ddk_federation.main(["--output", str(tmp_path)])
    assert attempts == [set(), reviewed]

    # An unreviewed derived join still stops the refresh, alone or alongside the reviewed joins.
    unreviewed = "urn:ddk:federation:derived:0000000000000000"
    for links in ({unreviewed}, {*reviewed, unreviewed}):
        published = links
        with pytest.raises(coded, match="need review"):
            ddk_federation.main(["--output", str(tmp_path)])

    # Once both links are gone, no removal permission is sent.
    published, attempts[:] = set(), []
    ddk_federation.main(["--output", str(tmp_path)])
    assert attempts == [set()]


def test_ddk_federation_main_discovers_published_profile_without_wheel_rebuild(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Published profile.json with a new catalog is discovered by ddk_federation.main without rebuilding the wheel."""
    import functools
    import hashlib
    from importlib import import_module

    from spicy_regs import ddk_federation

    pytest.importorskip("ddk")
    ddk_fed = import_module("ddk.federation")
    federation_refresh = import_module("ddk.federation_refresh")

    concept = "urn:test:concept:entity-id"
    b_alpha, s_alpha, u_alpha = _build_test_federation_catalog(
        tmp_path,
        name="alpha",
        catalog_id="urn:test:catalog:alpha",
        table_name="entities",
        concept=concept,
        anchor_entity=True,
    )
    # "gamma" does not exist in the wheel's bundled fallback federation.json.
    b_gamma, s_gamma, u_gamma = _build_test_federation_catalog(
        tmp_path,
        name="gamma",
        catalog_id="urn:test:catalog:gamma",
        table_name="records",
        concept=concept,
        anchor_entity=False,
    )
    fed_base = f"{ddk_bridge.DEFAULT_PUBLIC_BASE_URL}/{ddk_bridge.FEDERATION_PREFIX}/"
    published_profile = {
        "id": fed_base,
        "title": "Published Federation With Newly Added Catalog",
        "catalogs": {"alpha": s_alpha, "gamma": s_gamma},
        "relationships": [
            {
                "id": "urn:test:rel:alpha-gamma",
                "source": {"catalog": "alpha", "dataset": "entities", "fields": ["entity_id"]},
                "target": {"catalog": "gamma", "dataset": "records", "fields": ["entity_id"]},
            }
        ],
        "deriveJoins": True,
    }
    fed_files = ddk_fed.build_federation(
        published_profile,
        {"alpha": b_alpha.catalog_dir, "gamma": b_gamma.catalog_dir},
    )
    remote_urls = {**u_alpha, **u_gamma, **{fed_base + rel: data for rel, data in fed_files.items()}}

    def fake_fetch(url: str) -> bytes:
        if url not in remote_urls:
            raise AssertionError(f"Unexpected remote fetch URL: {url}")
        return remote_urls[url]

    real_refresh = federation_refresh.refresh_published_federation
    monkeypatch.setattr(
        federation_refresh,
        "refresh_published_federation",
        functools.partial(real_refresh, fetch=fake_fetch),
    )

    # Default CLI run discovers both alpha and newly added gamma directly from published profile.json
    # without reading any packaged federation profile from the ddk wheel.
    import importlib.resources as importlib_resources

    real_files = importlib_resources.files

    def forbid_packaged_federation(package: Any) -> Any:
        if package == "ddk" or getattr(package, "__name__", None) == "ddk":
            raise AssertionError("ddk_federation.main must not read packaged ddk wheel resources")
        return real_files(package)

    monkeypatch.setattr(importlib_resources, "files", forbid_packaged_federation)
    out_default = tmp_path / "refresh-default"
    ddk_federation.main(["--output", str(out_default)])
    receipt = json.loads(capsys.readouterr().out)
    assert set(receipt["members"]) == {"alpha", "gamma"}
    assert receipt["status"] == "unchanged"

    # --allow-origin pins origins when supplied: omitting gamma's origin fails closed, supplying all three succeeds.
    with pytest.raises(ValueError, match="allowed_origins"):
        ddk_federation.main([
            "--output",
            str(tmp_path / "refresh-blocked"),
            "--allow-origin",
            "https://data.spicygov.ai",
            "--allow-origin",
            "https://alpha.example.org",
        ])

    out_pinned = tmp_path / "refresh-pinned"
    ddk_federation.main([
        "--output",
        str(out_pinned),
        "--allow-origin",
        "https://data.spicygov.ai",
        "--allow-origin",
        "https://alpha.example.org",
        "--allow-origin",
        "https://gamma.example.org",
    ])
    pinned_receipt = json.loads(capsys.readouterr().out)
    assert set(pinned_receipt["members"]) == {"alpha", "gamma"}

    # Without a pinned published profile, ddk_federation.main fails closed instead of falling back to wheel resources.
    current = json.loads(remote_urls[fed_base + "current.json"])
    manifest = json.loads(remote_urls[current["federation"]["url"]])
    manifest.pop("profile", None)
    legacy_manifest_bytes = json.dumps(manifest, sort_keys=True, separators=(",", ":")).encode("utf-8")
    legacy_digest = hashlib.sha256(legacy_manifest_bytes).hexdigest()
    legacy_url = fed_base + f"releases/{legacy_digest}/federation.json"
    remote_urls[legacy_url] = legacy_manifest_bytes
    current["release_id"] = legacy_digest
    current["federation"] = {"url": legacy_url, "sha256": legacy_digest, "size": len(legacy_manifest_bytes)}
    remote_urls[fed_base + "current.json"] = json.dumps(current, sort_keys=True, separators=(",", ":")).encode("utf-8")
    with pytest.raises(ValueError, match="lacks a pinned profile"):
        ddk_federation.main(["--output", str(tmp_path / "refresh-missing-profile")])


def test_federation_workflow_only_follows_actual_publication() -> None:
    import yaml

    workflows = Path(__file__).resolve().parents[1] / ".github/workflows"
    bridge = yaml.safe_load((workflows / "publish-ddk-bridge.yml").read_text())
    refresh = yaml.safe_load((workflows / "refresh-ddk-federation.yml").read_text())
    job = bridge["jobs"]["refresh-federation"]
    assert job["needs"] == "publish" and job["with"]["publish"] is True
    assert "inputs.mode == 'publish'" in job["if"]
    assert "github.ref == 'refs/heads/main'" in job["if"]
    assert job["uses"] == "./.github/workflows/refresh-ddk-federation.yml"
    assert refresh["concurrency"]["cancel-in-progress"] is False
    assert refresh[True]["schedule"] and refresh[True]["workflow_dispatch"]["inputs"]["publish"]["default"] is False
    assert "github.repository == 'mikewolfd/spicy-regs'" in refresh["jobs"]["refresh"]["if"]


@pytest.mark.parametrize("change", ["once", "twice", "stale-rollup", "competing-publisher", "no-rebuild"])
def test_bridge_rebuilds_once_only_for_precommit_input_drift(monkeypatch, tmp_path, change):
    """Exercise the real publisher against a changing index, including its conditional pointer write."""
    pytest.importorskip("ddk")
    with _LoopbackR2Server(require_explicit_ua=True) as srv:
        _seed_pilot_subset_bucket(srv, families=("rulemaking",))
        storage = ddk_bridge.Boto3BridgeStorageAdapter(srv, bucket="spicy-regs")
        monkeypatch.setattr(ddk_bridge, "Boto3BridgeStorageAdapter", lambda **kwargs: storage)
        monkeypatch.setattr(cloudflare, "purge_urls", lambda urls: None)
        get = storage.get_bytes
        observed = []

        def drift(key, **kwargs):
            if key == pub.INDEX_V2_KEY:
                observed.append(key)
                if len(observed) == 1 or change == "twice":
                    raw = srv.objects[key]
                    if change == "stale-rollup":
                        index = json.loads(raw)
                        index["families"]["dockets"]["artifactDigest"] = "sha256:" + "9" * 64
                        raw = json.dumps(index).encode()
                    elif change == "competing-publisher":
                        srv.seed(ddk_bridge.BRIDGE_POINTER_KEY, json.dumps({"release_id": "a" * 64}).encode())
                    srv.seed(key, raw + b"\n")
            return get(key, **kwargs)

        monkeypatch.setattr(storage, "get_bytes", drift)
        out = tmp_path / "receipt.json"
        status = ddk_bridge.main([
            "--publish", *([] if change == "no-rebuild" else ["--rebuild-on-input-change"]),
            "--families", "rulemaking", "--public-base-url", srv.base_url,
            "--allow-insecure-http", "--output", str(out),
        ])
        writes = [w for w in srv.put_log if w["key"] == ddk_bridge.BRIDGE_POINTER_KEY]
        if change == "once":
            assert status == 0 and len(observed) == 2
            [write] = writes
            assert write["if_none_match"] == "*"
            selected = json.loads(srv.objects[ddk_bridge.BRIDGE_POINTER_KEY])
            assert selected["release_id"] == json.loads(out.read_bytes())["release_id"]
        else:
            assert status == 1 and not writes and not out.exists()
            assert len(observed) == (2 if change == "twice" else 1)


@pytest.mark.parametrize("failures", [1, 2])
def test_public_head_timeout_retries_once_on_a_new_connection(monkeypatch, failures):
    from http.client import HTTPConnection

    with _LoopbackR2Server(require_explicit_ua=True) as srv:
        srv.seed("held.parquet", b"held")
        fetcher = ddk_bridge.AnonymousPublicFetcher(srv.base_url, allow_insecure_http=True)
        connections = []
        getresponse = HTTPConnection.getresponse

        def respond(conn, *args, **kwargs):
            if connections:
                assert connections[-1].sock is None
            connections.append(conn)
            if len(connections) <= failures:
                raise TimeoutError("The read operation timed out")
            return getresponse(conn, *args, **kwargs)

        monkeypatch.setattr(HTTPConnection, "getresponse", respond)
        if failures == 1:
            assert fetcher.head_key("held.parquet")["size"] == 4
        else:
            with pytest.raises(Exception, match="Failed HEAD") as error:
                fetcher.head_key("held.parquet")
            assert getattr(error.value, "code", None) == "CATALOG-REMOTE-IO"
            assert isinstance(error.value.__cause__, TimeoutError)
        assert len(connections) == 2 and connections[0] is not connections[1]


@pytest.mark.parametrize("wrapped", [False, True])
def test_public_get_retries_the_same_range_and_identifies_a_persistent_timeout(monkeypatch, wrapped):
    with _LoopbackR2Server(require_explicit_ua=True) as srv:
        srv.seed("body.parquet", b"first-last")
        fetcher = ddk_bridge.AnonymousPublicFetcher(srv.base_url, allow_insecure_http=True)
        calls = []
        open_request = fetcher._opener.open

        def flaky(req, **kwargs):
            calls.append((req.get_method(), req.get_header("Range"), req.get_header("User-agent")))
            if len(calls) != 2:
                error = TimeoutError("The read operation timed out")
                if wrapped:
                    raise urllib.error.URLError(error)
                raise error
            return open_request(req, **kwargs)

        monkeypatch.setattr(fetcher._opener, "open", flaky)
        assert fetcher.get_range("body.parquet", 6, 9) == b"last"
        with pytest.raises(Exception, match="GET .*body.parquet.*timed out") as error:
            fetcher("body.parquet")
        assert getattr(error.value, "code", None) == "CATALOG-REMOTE-IO"
        assert calls == [("GET", "bytes=6-9", fetcher.user_agent)] * 2 + [("GET", None, fetcher.user_agent)] * 2


def test_a_family_with_unpublished_tables_does_not_hold_back_the_catalog(monkeypatch: pytest.MonkeyPatch) -> None:
    pytest.importorskip("ddk")
    # Rulemaking reads its inputs from the same publication index.
    families = (
        "dockets", "documents", "federal-register", "fr-docket-links", "irs-form990", "rulemaking", "unified-agenda",
    )
    # Only automatic selection can skip families awaiting their first generation.
    pending = ("usda-fsis-afida", "epa-echo-water", "dol-olms-nlrb", "usda-fsa-programs")
    declared = (*families, *pending)
    monkeypatch.setattr(odcs_contracts, "FAMILY_TABLES", {f: odcs_contracts.FAMILY_TABLES[f] for f in declared})
    waiting = ["irs990_pf_grants", "irs990_schedule_c"]
    index_key = ddk_bridge.pub.INDEX_V2_KEY

    with _LoopbackR2Server() as srv:
        _seed_pilot_subset_bucket(srv, families=families)
        complete = srv.objects[index_key]
        partial = json.loads(complete)
        for name in waiting:
            del partial["families"]["irs-form990"]["tables"][f"{name}.parquet"]
        srv.seed(index_key, json.dumps(partial).encode())
        options: dict[str, Any] = dict(public_base_url=srv.base_url, allow_insecure_http=True)
        adapter = ddk_bridge.Boto3BridgeStorageAdapter(srv, bucket="spicy-regs")

        # Naming the family is a request for all of it, so that stays strict.
        for family in pending:
            with pytest.raises(ddk_bridge.BridgeError, match=f"{family}.*missing from"):
                ddk_bridge.collect_pilot_external_tables(families=[family], **options)
        with pytest.raises(ddk_bridge.BridgeError, match="ODCS tables disagree.*irs990_schedule_c"):
            ddk_bridge.collect_pilot_external_tables(families=["irs-form990"], **options)

        first = ddk_bridge.publish_bridge(
            families=("all",), storage=adapter, expected_prior_release_id="none", purge_pointer_cache=False, **options
        )
        assert first["unpublished_tables"] == {"irs-form990": waiting}
        read = ddk_bridge.verify_live_bridge_readback(families=("all",), **options)
        assert "irs990_filings" in read["verified_schemas"]
        for family in pending:
            assert read["verified_schemas"].keys().isdisjoint(odcs_contracts.FAMILY_TABLES[family])
        assert not set(waiting) & read["verified_schemas"].keys()

        # The tables join the catalog once their generation is published.
        srv.seed(index_key, complete)
        second = ddk_bridge.publish_bridge(
            families=("all",), storage=adapter, expected_prior_release_id="auto", purge_pointer_cache=False, **options
        )
        assert second["unpublished_tables"] == {}
        assert second["tables"] == first["tables"] + len(waiting)

        # A published table that disappears still stops the run.
        srv.seed(index_key, json.dumps(partial).encode())
        with pytest.raises(ddk_bridge.BridgeError, match="previously published.*irs990_schedule_c"):
            ddk_bridge.publish_bridge(
                families=("all",), storage=adapter, expected_prior_release_id="auto", purge_pointer_cache=False,
                **options,
            )

        # So does a live table that no contract declares.
        extra = json.loads(complete)
        tables = extra["families"]["irs-form990"]["tables"]
        tables["irs990_surprise.parquet"] = tables["irs990_grants.parquet"]
        srv.seed(index_key, json.dumps(extra).encode())
        with pytest.raises(ddk_bridge.BridgeError, match="extra=.*irs990_surprise"):
            ddk_bridge.collect_pilot_external_tables(families=("all",), **options)


def test_zip_links_compare_the_first_five_digits(tmp_path):
    """Payments write 20001-1234 where the district table writes 20001, so whole values hardly ever match."""
    def table(name, column):
        return ddk_bridge.CollectedTable(
            family="f", table_name=name, domain="spicygov", contract={}, contract_path=tmp_path, contract_sha256="",
            schema_obj={"name": name, "properties": [
                {"name": column, "logicalType": "string", "physicalType": "VARCHAR"}]},
            arrow_schema=None, partition_keys=(), members=(), generation_digest="")

    [rel] = ddk_bridge._extract_ddk_relationships(
        [table("irs_eo_bmf", "zip_code"), table("geo_zip_congressional_districts", "zip5")])
    assert rel["id"] == ("urn:spicy-regs:rel:irs_eo_bmf:zip_code:to:geo_zip_congressional_districts:zip5"
                         ":by:zip-first-five")
    assert (rel["match"], rel["rule"]) == (
        "project_rule", {"id": "urn:ddk:rule:zip-first-five", "version": "1.0.0"})
    # The link that compared whole values may be dropped, and every ZIP join replaced one.
    zips = {join.name for join in table_joins.JOINS
            if "zip5" in (*join.child_transforms, *join.parent_transforms)}
    assert "irs_eo_bmf.zip_code -> geo_zip_congressional_districts.zip5" in zips
    assert zips <= table_joins.REISSUED_JOINS.keys()
