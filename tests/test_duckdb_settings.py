"""Readers of the public endpoint retry a 429 instead of failing: batch readers patiently, the MCP server briefly."""

import http.server
import threading
import time

import duckdb
import pytest

from spicy_regs.duckdb_settings import INTERACTIVE_HTTP_RETRIES, PUBLIC_HTTP_RETRIES, load_public_http


@pytest.mark.integration
@pytest.mark.parametrize("retries", [PUBLIC_HTTP_RETRIES, INTERACTIVE_HTTP_RETRIES], ids=["public", "interactive"])
def test_load_public_http_applies_the_retry_settings(retries):
    """Live: httpfs installs, and DuckDB reads back each retry setting as set (they exist only once it loads)."""
    with duckdb.connect() as con:
        load_public_http(con, retries)
        applied = dict(con.execute("SELECT name, value FROM duckdb_settings() WHERE name IN "
                                   "('http_retries', 'http_retry_wait_ms', 'http_retry_backoff')").fetchall())
    assert {name: float(value) for name, value in applied.items()} == retries


@pytest.fixture
def throttled(tmp_path):
    """A local HTTP server holding one Parquet file that answers 429 to the next ``throttle["left"]`` requests.

    Yields its URL, the throttle, and each request's time and method.
    """
    path = tmp_path / "t.parquet"
    duckdb.execute(f"COPY (SELECT range AS id FROM range(1000)) TO '{path}' (FORMAT PARQUET)")
    data, throttle, requests = path.read_bytes(), {"left": 0}, []

    class Handler(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format, *args):
            pass

        def _answer(self, body: bool):
            requests.append((time.monotonic(), self.command))
            if throttle["left"] > 0:
                throttle["left"] -= 1
                self.send_response(429)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            start, end = 0, len(data) - 1
            if (requested := self.headers.get("Range", "")).startswith("bytes="):
                first, _, last = requested[6:].partition("-")
                start, end = int(first), int(last) if last else end
            self.send_response(206 if requested else 200)
            self.send_header("Content-Length", str(end - start + 1 if body else len(data)))
            self.send_header("Accept-Ranges", "bytes")
            self.send_header("ETag", '"t"')
            if requested:
                self.send_header("Content-Range", f"bytes {start}-{end}/{len(data)}")
            self.end_headers()
            if body:
                self.wfile.write(data[start:end + 1])

        def do_HEAD(self):
            self._answer(False)

        def do_GET(self):
            self._answer(True)

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_port}/t.parquet", throttle, requests
    server.shutdown()


@pytest.mark.integration
@pytest.mark.parametrize("extra", [0, 1], ids=["within the budget", "past the budget"])
def test_duckdb_retries_a_429_on_the_documented_schedule_and_the_lock_keeps_it(throttled, extra):
    """DuckDB 1.5.5 retries a 429: the first retry at once, then ``wait * backoff**(k - 2)`` before retry k.

    The settings are applied, as the MCP server applies them, before the configuration is locked; five retries
    outlast DuckDB's default three, so a read that survives five 429s used them.
    """
    url, throttle, requests = throttled
    retries = {"http_retries": 5, "http_retry_wait_ms": 20, "http_retry_backoff": 2}
    with duckdb.connect() as con:
        con.execute("SET allow_persistent_secrets = false")
        load_public_http(con, retries)
        con.execute("SET allowed_paths = [?]", [url])
        con.execute("SET enable_external_access = false")
        con.execute("SET lock_configuration = true")
        throttle["left"] = retries["http_retries"] + extra
        started = time.monotonic()
        if extra:
            with pytest.raises(duckdb.HTTPException) as refused:
                con.execute(f"SELECT count(*) FROM read_parquet('{url}')").fetchall()
            assert refused.value.status_code == 429
        else:
            assert con.execute(f"SELECT count(*) FROM read_parquet('{url}')").fetchone() == (1000,)
        elapsed = time.monotonic() - started
    throttled_requests = [method for _, method in requests[: retries["http_retries"] + 1]]
    assert throttled_requests == ["HEAD"] * (retries["http_retries"] + 1)
    assert elapsed >= (0 + 0.02 + 0.04 + 0.08 + 0.16) * 0.9  # the backoff was waited, not skipped


def test_export_resources_configure_sets_max_temp_directory_size(tmp_path, monkeypatch):
    """ExportResources.configure bounds max_temp_directory_size by explicit arg, env var, or default."""
    from spicy_regs.duckdb_settings import (
        MAX_TEMP_DIRECTORY_SIZE_ENV,
        ExportResources,
        max_temp_directory_size,
    )

    monkeypatch.delenv(MAX_TEMP_DIRECTORY_SIZE_ENV, raising=False)
    with duckdb.connect() as con:
        ExportResources(memory="256MB", threads=1).configure(con, tmp_path / "spill-default")
        assert con.execute(
            "SELECT current_setting('max_temp_directory_size') = format_bytes(32000000000)"
        ).fetchone() == (True,)

    monkeypatch.setenv(MAX_TEMP_DIRECTORY_SIZE_ENV, "512MB")
    with duckdb.connect() as con:
        ExportResources(memory="256MB", threads=1).configure(con, tmp_path / "spill-env")
        assert con.execute(
            "SELECT current_setting('max_temp_directory_size') = format_bytes(512000000)"
        ).fetchone() == (True,)

    with duckdb.connect() as con:
        ExportResources(memory="256MB", threads=1, max_spill="1GB").configure(con, tmp_path / "spill-explicit")
        assert con.execute(
            "SELECT current_setting('max_temp_directory_size') = format_bytes(1000000000)"
        ).fetchone() == (True,)

    # Preserve a caller's pre-existing tighter cap instead of widening it to default or a wider env override.
    monkeypatch.delenv(MAX_TEMP_DIRECTORY_SIZE_ENV, raising=False)
    assert max_temp_directory_size("   ") == "32GB"
    with duckdb.connect() as con:
        con.execute("SET max_temp_directory_size = '32MB'")
        ExportResources(memory="256MB", threads=1).configure(con, tmp_path / "spill-preset")
        assert con.execute(
            "SELECT current_setting('max_temp_directory_size') = format_bytes(32000000)"
        ).fetchone() == (True,)

    monkeypatch.setenv(MAX_TEMP_DIRECTORY_SIZE_ENV, "64GB")
    with duckdb.connect() as con:
        con.execute("SET max_temp_directory_size = '32MB'")
        ExportResources(memory="256MB", threads=1).configure(con, tmp_path / "spill-preset-env")
        assert con.execute(
            "SELECT current_setting('max_temp_directory_size') = format_bytes(32000000)"
        ).fetchone() == (True,)

    monkeypatch.setenv(MAX_TEMP_DIRECTORY_SIZE_ENV, "not-a-size")
    with pytest.raises(RuntimeError, match=MAX_TEMP_DIRECTORY_SIZE_ENV):
        max_temp_directory_size()
    with duckdb.connect() as con:
        con.execute("SET max_temp_directory_size = '32MB'")
        with pytest.raises(RuntimeError, match=MAX_TEMP_DIRECTORY_SIZE_ENV):
            ExportResources(memory="256MB", threads=1).configure(con, tmp_path / "spill-invalid-env")

    # Older/custom DuckDB configs lacking max_temp_directory_size do not crash on default fallback.
    monkeypatch.delenv(MAX_TEMP_DIRECTORY_SIZE_ENV, raising=False)
    executed: list[tuple[str, list]] = []

    class FakeResult:
        def fetchone(self):
            return None

    class FakeCon:
        def execute(self, sql, params=None):
            executed.append((sql, list(params or [])))
            return FakeResult()

    ExportResources(memory="256MB", threads=1).configure(FakeCon(), tmp_path / "spill-legacy")
    assert all(not sql.startswith("SET max_temp_directory_size") for sql, _ in executed)
