"""Check opt-in hosted lookup admission independently of the shared FEC reader."""

import asyncio
import hashlib
import json
from pathlib import Path
import re
import sys
import threading
from types import SimpleNamespace

import httpx
from mcp.types import CallToolResult
import pytest

from scripts.render_cloudflare_config import render_config
from spicy_regs import mcp_server, spicyentities_remote_client as remote
from spicy_regs.spicyentities_remote_client import _fetch_bytes


SEAL = "SPICYENTITIES_RESOLVER_SEAL_SHA256"
PUBLICATION = "SPICYENTITIES_RESOLVER_PUBLICATION_SHA256"
DIRECTORY = "SPICYENTITIES_RESOLVER_DIR"


def sha(data):
    return hashlib.sha256(data).hexdigest()


def configure(monkeypatch, fault):
    """Serve tiny immutable responses. Exercise the real bounded HTTP and manifest readers."""
    prefix = "releases/approved"
    pointer = remote.DEFAULT_SPICYENTITIES_PUBLICATION_URL
    base = pointer.rsplit("/", 1)[0]
    pub = json.dumps({
        "releaseId": "reviewed", "prefix": prefix, "schemaVersion": remote.EXPECTED_SCHEMA_VERSION,
        "lockSha256": "0" * 64, "privacyAudit": {"passed": fault != "privacy"},
        "tables": {name: {"audience": "publishable", "path": f"{prefix}/{name}.parquet",
                          "sha256": "a" * 64, "rows": 1, "bytes": 1}
                   for name in remote.REQUIRED_PUBLICATION_TABLES},
    }).encode()
    database = b"reviewed database"
    seal = json.dumps({
        "format": "test", "runtime": ["other"] if fault == "runtime" else ["approved"],
        "privacy": "publishable", "releaseId": "other" if fault == "release" else "reviewed",
        "publicationSha256": "0" * 64 if fault == "foreign" else sha(pub), "sha256": sha(database),
        "bytes": remote.MAX_RESOLVER_BYTES + 1 if fault == "oversize" else len(database),
    }).encode()
    location = f"{base}/{prefix}/resolver/{sha(seal)}"
    urls = []

    def respond(request):
        url = str(request.url)
        urls.append(url)
        assert request.headers["user-agent"] == remote.USER_AGENT
        if url == pointer:
            raw = pub + b" " if fault == "rollover" and len(urls) > 1 else pub
        elif url == location + "/resolver.json":
            raw = seal + b" " if fault == "seal" else seal
        elif url == location + "/resolver.sqlite3":
            if fault == "redirect":
                return httpx.Response(302, headers={"location": "https://example.invalid/other"})
            raw = database + b"x" if fault == "overflow" else database
            if fault == "damaged":
                raw = b"x" * len(database)
        else:
            raise AssertionError(url)
        return httpx.Response(200, stream=httpx.ByteStream(raw))

    class Reader:
        def __init__(self, folder, *, seal_sha256):
            assert seal_sha256 == sha((folder / "resolver.json").read_bytes())
            self.db = folder / "resolver.sqlite3"
            if self.db.read_bytes() != database:
                raise ValueError("Hidden integrity detail")

        def resolve(self, **kwargs):
            return {"verdict": "MATCH", "source_system": kwargs["source_system"]}

    client = httpx.Client
    monkeypatch.setattr(remote.httpx, "Client", lambda **kw: client(transport=httpx.MockTransport(respond), **kw))
    # Use the real control reader over the in-memory transport in place of the network refusal fixture.
    monkeypatch.setattr(remote, "_fetch_bytes", _fetch_bytes)
    monkeypatch.setitem(sys.modules, "spicyentities.resolver",
                        SimpleNamespace(DATABASE="resolver.sqlite3", SEAL="resolver.json",
                                        FORMAT="test", RUNTIME=["approved"], Resolver=Reader))
    monkeypatch.delenv(DIRECTORY, raising=False)
    monkeypatch.delenv("SPICYENTITIES_PUBLICATION_URL", raising=False)
    monkeypatch.setenv(PUBLICATION, sha(pub))
    monkeypatch.setenv(SEAL, sha(seal))
    return sha(pub), sha(seal), urls


@pytest.mark.parametrize(("fault", "requests"), [
    ("publication", 1), ("privacy", 1), ("seal", 2), ("foreign", 2), ("release", 2),
    ("runtime", 2), ("oversize", 2), ("overflow", 3), ("redirect", 3), ("damaged", 4), ("rollover", 4),
])
def test_rejected_release_never_exposes_results_or_retries(monkeypatch, fault, requests):
    publication, seal, urls = configure(monkeypatch, fault)
    reader = remote.HostedResolver("0" * 64 if fault == "publication" else publication, seal)
    reader._worker.join(5)
    assert not reader._worker.is_alive()
    bad = reader.resolve(query_text="Example")
    assert bad == {"status": "unavailable", "reason": "Public resolver pack verification failed"}
    assert reader.resolve(query_text="Again") == bad
    assert len(urls) == requests
    assert reader._storage is not None
    assert not Path(reader._storage.name).exists()


def test_registered_resolver_does_not_block_tools_during_admission(monkeypatch):
    publication, seal, urls = configure(monkeypatch, None)
    real_install = remote._install_resolver
    ready, proceed = threading.Event(), threading.Event()
    instances = []
    cls = remote.HostedResolver

    def pending(*args):
        ready.set()
        assert proceed.wait(5)
        return real_install(*args)

    def open_reader(*args):
        instances.append(cls(*args))
        return instances[-1]

    monkeypatch.setattr(remote, "_install_resolver", pending)
    monkeypatch.setattr(remote, "HostedResolver", open_reader)
    server = mcp_server.build_server()

    def call(name, args):
        result = asyncio.run(server.call_tool(name, args))
        assert isinstance(result, CallToolResult)
        return result.structured_content

    def candidate():
        return call("resolve_entity", {"mode": "candidate", "system": "uei", "identifier": "example"})

    try:
        assert ready.wait(3)
        assert candidate()["status"] == "unavailable"
        assert call("connection_status", {})
        assert urls == []
    finally:
        proceed.set()
        instances[0]._worker.join(5)
    try:
        expected = {"verdict": "MATCH", "source_system": "sam", "status": "ok",
                    "publication_sha256": publication, "seal_sha256": seal}
        assert candidate() == expected
        assert candidate() == expected
        assert len(urls) == 4
        assert urls[0] == urls[-1] == remote.DEFAULT_SPICYENTITIES_PUBLICATION_URL
        directory = Path(instances[0]._storage.name)
        assert {f.name for f in directory.iterdir()} == {"resolver.json", "resolver.sqlite3"}
        assert all(f.stat().st_mode & 0o777 == 0o400 for f in directory.iterdir())
    finally:
        instances[0]._storage.cleanup()


def test_remote_activation_requires_both_operator_pins_and_excludes_local_directory(monkeypatch):
    publication, seal, urls = configure(monkeypatch, None)
    rendered = json.loads(re.sub(r"^\s*//.*$", "", render_config(), flags=re.MULTILINE))["vars"]
    assert rendered[PUBLICATION] == publication and rendered[SEAL] == seal
    monkeypatch.setenv(DIRECTORY, "/host-only")
    with pytest.raises(ValueError, match="no local directory"):
        mcp_server.build_server()
    monkeypatch.delenv(DIRECTORY)
    for key, value in ((SEAL, ""), (PUBLICATION, ""), (SEAL, "a" * 63), (PUBLICATION, "A" * 64)):
        with monkeypatch.context() as m:
            m.setenv(key, value)
            with pytest.raises(ValueError):
                render_config()
            with pytest.raises((ValueError, remote.SpicyEntitiesIntegrityError)):
                mcp_server.build_server()
    assert urls == []


def test_resolver_v2_bounds_timeout_and_zst_streaming_and_bomb_refusal(monkeypatch, tmp_path):
    """Verify MAX_RESOLVER_BYTES == 2 GiB, 120s download timeout, bounded .zst decode, bomb refusal, and raw fallback."""
    import io
    import zlib

    orig_httpx_client = httpx.Client
    assert remote.MAX_RESOLVER_BYTES == 2 * 1024 * 1024 * 1024
    assert remote.DEFAULT_RESOLVER_TIMEOUT_SECONDS == 120.0

    class FakeZstdError(Exception):
        pass

    def _make_fake_zstd(*, bomb_bytes: int | None = None, corrupt: bool = False):
        class _StreamReader:
            def __init__(self, source, *, read_size=65536, read_across_frames=True):
                assert read_size > 0
                assert read_across_frames is True
                self._source = source
                self._bomb_remaining = bomb_bytes
                self._corrupt = corrupt
                self._decomp = zlib.decompressobj()
                self._buf = bytearray()
                self._eof = False

            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

            def read(self, size):
                if self._corrupt:
                    raise FakeZstdError("corrupt zstd frame")
                if self._bomb_remaining is not None:
                    # Emit small chunks on demand without ever allocating the full bomb in RAM
                    if self._bomb_remaining <= 0:
                        return b""
                    n = min(size, self._bomb_remaining)
                    self._bomb_remaining -= n
                    return b"B" * n
                while not self._eof and len(self._buf) < size:
                    raw = self._source.read(16)
                    if not raw:
                        self._buf.extend(self._decomp.flush())
                        self._eof = True
                        break
                    self._buf.extend(self._decomp.decompress(raw))
                out = bytes(self._buf[:size])
                del self._buf[:size]
                return out

        class _Decompressor:
            def stream_reader(self, source, *, read_size=65536, read_across_frames=True):
                return _StreamReader(source, read_size=read_size, read_across_frames=read_across_frames)

        return SimpleNamespace(ZstdDecompressor=_Decompressor, ZstdError=FakeZstdError)

    # 1. Verify raw download uses 120s timeout
    captured_timeouts = []
    real_stream = remote._stream_bytes

    def _spy_stream(url, *, max_bytes, timeout):
        captured_timeouts.append((url, timeout))
        return real_stream(url, max_bytes=max_bytes, timeout=timeout)

    pub_sha, seal_sha, _urls = configure(monkeypatch, None)
    monkeypatch.setattr(remote, "_stream_bytes", _spy_stream)
    install_dir = tmp_path / "raw-install"
    install_dir.mkdir()
    reader = remote._install_resolver(install_dir, pub_sha, seal_sha)
    assert reader.resolve(source_system="sam")["verdict"] == "MATCH"
    assert any(url.endswith("/resolver.sqlite3") and timeout == 120.0 for url, timeout in captured_timeouts)

    # 2. Verify bounded .zst streaming decode + fallback when zstandard unavailable + bomb / bad-origin refusals
    database = b"reviewed-v73-sqlite3-database-payload" * 32
    compressed = zlib.compress(database)
    prefix = "releases/approved-v73"
    pointer = remote.DEFAULT_SPICYENTITIES_PUBLICATION_URL
    base = pointer.rsplit("/", 1)[0]
    pub_bytes = json.dumps({
        "releaseId": "reviewed-v73",
        "prefix": prefix,
        "schemaVersion": remote.DEFAULT_SCHEMA_VERSION,
        "lockSha256": "0" * 64,
        "privacyAudit": {"passed": True},
        "tables": {
            name: {
                "audience": "publishable",
                "partitionKeys": [],
                "rows": 1,
                "bytes": 1,
                "parts": [
                    {
                        "partId": "single",
                        "partitionValues": {},
                        "path": f"{prefix}/{name}.parquet",
                        "sha256": "a" * 64,
                        "rows": 1,
                        "bytes": 1,
                    }
                ],
            }
            for name in remote.REQUIRED_PUBLICATION_TABLES
        },
    }).encode()
    pub_digest = sha(pub_bytes)

    def _run_zst_case(*, zstd_mod, zst_url_override=None, compressed_sha_override=None, extra_seal=None):
        seal_obj = {
            "format": "test",
            "runtime": ["approved"],
            "privacy": "publishable",
            "releaseId": "reviewed-v73",
            "publicationSha256": pub_digest,
            "sha256": sha(database),
            "bytes": len(database),
            "compressed": {
                "codec": "zstd",
                "path": "resolver.sqlite3.zst",
                "bytes": len(compressed),
                "sha256": compressed_sha_override or sha(compressed),
            },
        }
        if zst_url_override is not None:
            seal_obj["compressed"] = {"codec": "zstd", "url": zst_url_override}
        if extra_seal:
            seal_obj.update(extra_seal)
        seal_bytes = json.dumps(seal_obj).encode()
        s_sha = sha(seal_bytes)
        loc = f"{base}/{prefix}/resolver/{s_sha}"
        seen_urls = []

        def respond(request):
            url = str(request.url)
            seen_urls.append(url)
            if url == pointer:
                raw = pub_bytes
            elif url == f"{loc}/resolver.json":
                raw = seal_bytes
            elif url == f"{loc}/resolver.sqlite3.zst":
                raw = compressed
            elif url == f"{loc}/resolver.sqlite3":
                raw = database
            else:
                raise AssertionError(url)
            return httpx.Response(200, stream=httpx.ByteStream(raw))

        class _Reader:
            def __init__(self, folder, *, seal_sha256):
                assert seal_sha256 == s_sha
                assert (folder / "resolver.sqlite3").read_bytes() == database

            def resolve(self, **kwargs):
                return {"verdict": "MATCH", **kwargs}

        monkeypatch.setattr(
            remote.httpx, "Client", lambda **kw: orig_httpx_client(transport=httpx.MockTransport(respond), **kw)
        )
        monkeypatch.setattr(remote, "_stream_bytes", real_stream)
        monkeypatch.setattr(remote, "_fetch_bytes", _fetch_bytes)
        monkeypatch.setattr(remote, "_import_zstandard", lambda: zstd_mod)
        monkeypatch.setitem(
            sys.modules,
            "spicyentities.resolver",
            SimpleNamespace(DATABASE="resolver.sqlite3", SEAL="resolver.json", FORMAT="test", RUNTIME=["approved"], Resolver=_Reader),
        )
        return s_sha, seen_urls

    # 2a. Valid .zst download when zstandard is available
    s_sha, seen_urls = _run_zst_case(zstd_mod=_make_fake_zstd())
    zst_dir = tmp_path / "zst-ok"
    zst_dir.mkdir()
    ok_reader = remote._install_resolver(zst_dir, pub_digest, s_sha)
    assert ok_reader.resolve(source_system="sam")["verdict"] == "MATCH"
    assert any(u.endswith("/resolver.sqlite3.zst") for u in seen_urls)
    assert not any(u.endswith("/resolver.sqlite3") for u in seen_urls)
    assert (zst_dir / "resolver.sqlite3").read_bytes() == database

    # 2b. Clean fallback to raw .sqlite3 when zstandard is NOT installed
    s_sha, seen_urls = _run_zst_case(zstd_mod=None)
    fb_dir = tmp_path / "zst-fallback"
    fb_dir.mkdir()
    fb_reader = remote._install_resolver(fb_dir, pub_digest, s_sha)
    assert fb_reader.resolve(source_system="sam")["verdict"] == "MATCH"
    assert any(u.endswith("/resolver.sqlite3") for u in seen_urls)
    assert not any(u.endswith("/resolver.sqlite3.zst") for u in seen_urls)

    # 2c. Decompression bomb exceeding declared uncompressed bytes fails closed & removes BOTH SEAL and DATABASE
    s_sha, _ = _run_zst_case(zstd_mod=_make_fake_zstd(bomb_bytes=len(database) + 1024 * 1024))
    bomb_dir = tmp_path / "zst-bomb"
    bomb_dir.mkdir()
    with pytest.raises(remote.SpicyEntitiesIntegrityError, match="decompression bomb|exceeds"):
        remote._install_resolver(bomb_dir, pub_digest, s_sha)
    assert list(bomb_dir.iterdir()) == []

    # 2d. Direct helper check: refusing expected_uncompressed_bytes > MAX_RESOLVER_BYTES fail-closed
    with pytest.raises(remote.SpicyEntitiesIntegrityError, match="MAX_RESOLVER_BYTES"):
        remote._stream_decompress_zst_to_file(
            iter([compressed]),
            io.BytesIO(),
            expected_uncompressed_bytes=remote.MAX_RESOLVER_BYTES + 1,
            max_compressed_bytes=len(compressed),
            zstd_module=_make_fake_zstd(),
        )

    # 2e. Corrupt zstd frame fails closed as SpicyEntitiesIntegrityError & cleans up BOTH SEAL and DATABASE
    s_sha, _ = _run_zst_case(zstd_mod=_make_fake_zstd(corrupt=True))
    corrupt_dir = tmp_path / "zst-corrupt"
    corrupt_dir.mkdir()
    with pytest.raises(remote.SpicyEntitiesIntegrityError, match="Malformed .zst"):
        remote._install_resolver(corrupt_dir, pub_digest, s_sha)
    assert list(corrupt_dir.iterdir()) == []

    # 2f. Compressed SHA-256 mismatch fails closed & cleans up BOTH SEAL and DATABASE
    s_sha, _ = _run_zst_case(zstd_mod=_make_fake_zstd(), compressed_sha_override="0" * 64)
    bad_sha_dir = tmp_path / "zst-bad-sha"
    bad_sha_dir.mkdir()
    with pytest.raises(remote.SpicyEntitiesIntegrityError, match="SHA-256 mismatch"):
        remote._install_resolver(bad_sha_dir, pub_digest, s_sha)
    assert list(bad_sha_dir.iterdir()) == []

    # 2g. Cross-origin .zst URL and ../ path traversal in resolver.json fail closed before any DB download
    for bad_zst in (
        "https://evil.example/releases/approved-v73/resolver.sqlite3.zst",
        "../other/resolver.sqlite3.zst",
        f"{base}/{prefix}/../escape/resolver.sqlite3.zst",
    ):
        s_sha, seen_urls = _run_zst_case(zstd_mod=_make_fake_zstd(), zst_url_override=bad_zst)
        bad_dir = tmp_path / f"zst-bad-{sha(bad_zst.encode())[:8]}"
        bad_dir.mkdir()
        with pytest.raises(remote.SpicyEntitiesIntegrityError):
            remote._install_resolver(bad_dir, pub_digest, s_sha)
        assert len(seen_urls) == 2  # pointer + seal only
        assert list(bad_dir.iterdir()) == []

    # 2h. Uncompressed SHA-256 mismatch inside .zst decode fails closed BEFORE Resolver() and cleans up both files
    bad_payload = b"X" * len(database)
    bad_comp = zlib.compress(bad_payload)
    s_sha, seen_urls = _run_zst_case(
        zstd_mod=_make_fake_zstd(),
        extra_seal={
            "sha256": sha(database),
            "bytes": len(database),
            "compressed": {
                "codec": "zstd",
                "path": "resolver.sqlite3.zst",
                "bytes": len(bad_comp),
                "sha256": sha(bad_comp),
            },
        },
    )
    # Override mock transport to serve bad_comp for .zst
    loc_bad_uncomp = f"{base}/{prefix}/resolver/{s_sha}"
    seal_bad_uncomp_bytes = json.dumps({
        "format": "test",
        "runtime": ["approved"],
        "privacy": "publishable",
        "releaseId": "reviewed-v73",
        "publicationSha256": pub_digest,
        "sha256": sha(database),
        "bytes": len(database),
        "compressed": {
            "codec": "zstd",
            "path": "resolver.sqlite3.zst",
            "bytes": len(bad_comp),
            "sha256": sha(bad_comp),
        },
    }).encode()
    assert sha(seal_bad_uncomp_bytes) == s_sha
    resolver_called = []

    def _respond_bad_uncomp(request):
        url = str(request.url)
        if url == pointer:
            return httpx.Response(200, stream=httpx.ByteStream(pub_bytes))
        if url == f"{loc_bad_uncomp}/resolver.json":
            return httpx.Response(200, stream=httpx.ByteStream(seal_bad_uncomp_bytes))
        if url == f"{loc_bad_uncomp}/resolver.sqlite3.zst":
            return httpx.Response(200, stream=httpx.ByteStream(bad_comp))
        raise AssertionError(url)

    class _NeverCalledReader:
        def __init__(self, folder, *, seal_sha256):
            resolver_called.append(True)

    monkeypatch.setattr(
        remote.httpx, "Client", lambda **kw: orig_httpx_client(transport=httpx.MockTransport(_respond_bad_uncomp), **kw)
    )
    monkeypatch.setitem(
        sys.modules,
        "spicyentities.resolver",
        SimpleNamespace(DATABASE="resolver.sqlite3", SEAL="resolver.json", FORMAT="test", RUNTIME=["approved"], Resolver=_NeverCalledReader),
    )
    bad_uncomp_dir = tmp_path / "zst-bad-uncomp-sha"
    bad_uncomp_dir.mkdir()
    with pytest.raises(remote.SpicyEntitiesIntegrityError, match="Decompressed resolver SHA-256 mismatch"):
        remote._install_resolver(bad_uncomp_dir, pub_digest, s_sha)
    assert resolver_called == []
    assert list(bad_uncomp_dir.iterdir()) == []

    # 2i. Truncated .zst stream (decompressed bytes < expected_uncompressed_bytes) fails closed
    trunc_comp = zlib.compress(database[:16])
    with pytest.raises(remote.SpicyEntitiesIntegrityError, match="Decompressed resolver size mismatch"):
        remote._stream_decompress_zst_to_file(
            iter([trunc_comp]),
            io.BytesIO(),
            expected_uncompressed_bytes=len(database),
            max_compressed_bytes=len(trunc_comp),
            expected_compressed_bytes=len(trunc_comp),
            expected_compressed_sha256=sha(trunc_comp),
            expected_uncompressed_sha256=sha(database),
            zstd_module=_make_fake_zstd(),
        )

    # 2j. Symlink resolver directory is refused fail-closed BEFORE any network call or file write
    real_target = tmp_path / "real-dir"
    real_target.mkdir()
    sym_dir = tmp_path / "sym-dir"
    sym_dir.symlink_to(real_target)
    s_sha, seen_urls = _run_zst_case(zstd_mod=_make_fake_zstd())
    with pytest.raises(remote.SpicyEntitiesIntegrityError, match="symlink"):
        remote._install_resolver(sym_dir, pub_digest, s_sha)
    assert seen_urls == []
    assert list(real_target.iterdir()) == []

    # 2k. SUPPORTED_FORMATS allows smooth v1/v2 resolver format transition
    s_sha, _ = _run_zst_case(zstd_mod=_make_fake_zstd(), extra_seal={"format": "spicyentities.resolver.v2"})
    monkeypatch.setitem(
        sys.modules,
        "spicyentities.resolver",
        SimpleNamespace(
            DATABASE="resolver.sqlite3",
            SEAL="resolver.json",
            FORMAT="spicyentities.resolver.v1",
            SUPPORTED_FORMATS=("spicyentities.resolver.v1", "spicyentities.resolver.v2"),
            RUNTIME=["approved"],
            Resolver=sys.modules["spicyentities.resolver"].Resolver,
        ),
    )
    v2_fmt_dir = tmp_path / "zst-v2-fmt"
    v2_fmt_dir.mkdir()
    v2_reader = remote._install_resolver(v2_fmt_dir, pub_digest, s_sha)
    assert v2_reader.resolve(source_system="sam")["verdict"] == "MATCH"

    # 2l. publication.v2.json top-level "resolver" .zst block honors top-level bytes/sha256 end-to-end AND rejects unbounded pins
    pub_base_doc = json.loads(pub_bytes)
    placeholder_pub = {
        **pub_base_doc,
        "resolver": {
            "audience": "publishable",
            "path": f"{prefix}/resolver/{'1' * 64}/resolver.sqlite3.zst",
            "bytes": len(compressed),
            "sha256": sha(compressed),
        },
    }
    remote.clear_spicyentities_remote_cache()
    good_pub_bytes = json.dumps(placeholder_pub).encode()
    monkeypatch.setattr(
        remote.httpx,
        "Client",
        lambda **kw: orig_httpx_client(
            transport=httpx.MockTransport(lambda req: httpx.Response(200, stream=httpx.ByteStream(good_pub_bytes))),
            **kw,
        ),
    )
    parsed_pub = remote._parse_and_verify_publication(pointer)
    assert parsed_pub.resolver_zst_url == f"{base}/{prefix}/resolver/{'1' * 64}/resolver.sqlite3.zst"
    assert parsed_pub.resolver_zst_bytes == len(compressed)
    assert parsed_pub.resolver_zst_sha256 == sha(compressed)

    # Ambiguous manifest resolver .zst block missing compressed bytes or sha256 fails closed!
    for bad_res_block in (
        {"audience": "publishable", "path": f"{prefix}/resolver/{'1' * 64}/resolver.sqlite3.zst"},
        {"audience": "publishable", "path": f"{prefix}/resolver/{'1' * 64}/resolver.sqlite3.zst", "bytes": len(compressed)},
        {"audience": "publishable", "path": f"{prefix}/resolver/../escape.zst", "bytes": len(compressed), "sha256": sha(compressed)},
    ):
        bad_pub_bytes = json.dumps({**pub_base_doc, "resolver": bad_res_block}).encode()
        def _bad_client(_b=bad_pub_bytes, **kw):
            return orig_httpx_client(
                transport=httpx.MockTransport(lambda req, body=_b: httpx.Response(200, stream=httpx.ByteStream(body))),
                **kw,
            )

        monkeypatch.setattr(remote.httpx, "Client", _bad_client)
        with pytest.raises(remote.SpicyEntitiesIntegrityError):
            remote._parse_and_verify_publication(pointer)


@pytest.mark.skipif(remote._import_zstandard() is None, reason="zstandard package not installed in this environment")
def test_real_zstandard_bounded_decode_and_bomb_refusal():
    """Exercise real zstandard streaming decode and real zstd decompression-bomb refusal when zstandard is installed."""
    import io

    zstd = remote._import_zstandard()
    assert zstd is not None
    payload = b"real-zstd-resolver-sqlite-page-" * 1024
    cctx = zstd.ZstdCompressor()
    compressed = cctx.compress(payload)

    out = io.BytesIO()
    written = remote._stream_decompress_zst_to_file(
        iter([compressed[:32], compressed[32:]]),
        out,
        expected_uncompressed_bytes=len(payload),
        max_compressed_bytes=len(compressed),
        expected_compressed_bytes=len(compressed),
        expected_compressed_sha256=sha(compressed),
        expected_uncompressed_sha256=sha(payload),
    )
    assert written == len(payload)
    assert out.getvalue() == payload

    # Real zstd bomb: 1 MiB of zeros compresses to ~100 bytes; refuse when cap is 4 KiB
    bomb_compressed = cctx.compress(b"\x00" * (1024 * 1024))
    assert len(bomb_compressed) < 1024
    with pytest.raises(remote.SpicyEntitiesIntegrityError, match="decompression bomb|exceeds"):
        remote._stream_decompress_zst_to_file(
            iter([bomb_compressed]),
            io.BytesIO(),
            expected_uncompressed_bytes=4096,
            max_compressed_bytes=len(bomb_compressed),
        )


def test_hosted_resolver_wait_ready_lifecycle_and_cancellation(monkeypatch):
    """Verify wait_ready blocks briefly only while preparing, honors cancel/RequestBound, and never blocks after exit."""
    import time
    from spicy_regs.runtime_bounds import RequestBound

    pub_sha, seal_sha, _urls = configure(monkeypatch, None)
    real_install = remote._install_resolver
    started, proceed = threading.Event(), threading.Event()

    def gated_install(*args):
        started.set()
        assert proceed.wait(5)
        return real_install(*args)

    monkeypatch.setattr(remote, "_install_resolver", gated_install)
    hr = remote.HostedResolver(pub_sha, seal_sha)
    try:
        assert started.wait(3)
        assert hr.is_preparing is True
        assert hr.is_ready is False

        t0 = time.monotonic()
        assert hr.wait_ready(0.06) is False
        assert time.monotonic() - t0 < 0.5

        for bad_timeout in (float("nan"), float("inf"), float("-inf"), -1.0, 0.0, True):
            t0 = time.monotonic()
            assert hr.wait_ready(bad_timeout) is False  # type: ignore[arg-type]
            assert time.monotonic() - t0 < 0.2

        cancel = threading.Event()
        cancel.set()
        t0 = time.monotonic()
        assert hr.wait_ready(5.0, cancel=cancel) is False
        assert time.monotonic() - t0 < 0.2

        bound = RequestBound(5.0, "cancelled")
        with pytest.raises(TimeoutError), bound.scope():
            bound.cancel()
            hr.wait_ready(5.0)
    finally:
        proceed.set()
        hr._worker.join(5)
    try:
        assert hr.is_preparing is False
        assert hr.is_ready is True
        t0 = time.monotonic()
        assert hr.wait_ready(5.0) is True
        assert time.monotonic() - t0 < 0.1
    finally:
        if hr._storage is not None:
            hr._storage.cleanup()

    # Failed admission sets ready_event and never blocks subsequent wait_ready() calls
    bad_pub, bad_seal, _ = configure(monkeypatch, "seal")
    failed = remote.HostedResolver(bad_pub, bad_seal)
    failed._worker.join(5)
    assert failed.is_preparing is False
    assert failed.is_ready is False
    t0 = time.monotonic()
    assert failed.wait_ready(5.0) is False
    assert time.monotonic() - t0 < 0.1


