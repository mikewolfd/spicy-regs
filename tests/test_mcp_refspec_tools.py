"""RefSpec's optional readers: real wheel, sealed pack, and hermetic admission tests."""

import hashlib
import json
import os
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from importlib.metadata import version
from pathlib import Path
from types import ModuleType
from unittest.mock import Mock

import httpx
import pytest
from spicy_regs import mcp_server, refspec_tools as tools
from tests.test_mcp_server import _tool_data

WHEEL = Path(__file__).parents[1] / "vendor/refspec-0.1.0.dev28-py3-none-any.whl"
RELEASE_PACK = Path("/private/tmp/refspec-release-final/vocabulary-pack.sqlite")
AGENCIES_SCHEME = "urn:ref:atlas-resource-scheme:us-civic-agencies"


@pytest.fixture(autouse=True)
def isolated_pack_cache(tmp_path, monkeypatch):
    monkeypatch.setattr(tools, "_CACHE_ROOT", tmp_path / "cache")
    for suffix in ("PATH", "URL", "SHA256"):
        monkeypatch.delenv(f"SPICY_REGS_REFSPEC_PACK_{suffix}", raising=False)
    tools._open_pack.cache_clear()
    yield
    tools._open_pack.cache_clear()


@pytest.fixture
def refspec_wheel(monkeypatch):
    monkeypatch.syspath_prepend(str(WHEEL))


def test_real_release_pack_through_mcp(refspec_wheel, monkeypatch):
    if not RELEASE_PACK.is_file():
        pytest.skip("The local sealed RefSpec release pack is not staged.")
    monkeypatch.setenv("SPICY_REGS_REFSPEC_PACK_PATH", str(RELEASE_PACK))
    monkeypatch.setattr(httpx, "stream", lambda *a, **kw: pytest.fail("Local pack triggered a download"))
    monkeypatch.setattr(mcp_server, "_get_connection", lambda: pytest.fail("Concept lookup opened source tables"))

    args = {"query": "Food and Nutrition Service", "limit": 1, "schemes": [AGENCIES_SCHEME]}
    server = mcp_server.build_server()
    reply = _tool_data(server, "lookup_concept", args)
    assert reply["status"] == "ok" and reply["match_tier"] == "exact" and reply["corrected_query"] is None
    assert reply["query"] == args["query"]
    assert reply["provenance"] == {
        "pack_profile": "us-civic-core",
        "pack_sha256": tools.REFSPEC_PACK_SHA256,
        "release_manifest_sha256": tools.REFSPEC_RELEASE_MANIFEST_SHA256,
        "release_url": tools.REFSPEC_RELEASE_URL,
    }
    concept, = reply["concepts"]
    assert (concept["label"], concept["id"]) == ("Food and Nutrition Service", "urn:ref:federal-register-agency:200")
    assert concept["scheme"] == AGENCIES_SCHEME and concept["definition"] and concept["score"] is None
    assert "FNS" in concept["aliases"]
    assert {"id": "urn:ref:federal-register-agency:625", "label": "Food and Nutrition Administration",
            "effectiveDate": "2026-06-24"} in concept["transitions"]
    assert str(RELEASE_PACK) not in json.dumps(reply)
    assert tools.lookup_concept("qzxwvplm")["concepts"] == []
    assert tools.lookup_concept("Food and Nutrition Service", schemes=["urn:fixture:nonexistent"])["concepts"] == []
    assert tools._open_pack.cache_info().hits == 2


@pytest.fixture
def synthetic_pack(tmp_path, monkeypatch):
    # This fixture tests the transport and cache, not the Atlas SQLite schema.
    source = tmp_path / "source.sqlite"
    with closing(sqlite3.connect(source)) as conn, conn:
        conn.execute("CREATE TABLE pack_meta (key TEXT PRIMARY KEY, value TEXT)")
        conn.execute("INSERT INTO pack_meta VALUES ('pack_profile', 'us-civic-core')")
    body = source.read_bytes()
    digest = hashlib.sha256(body).hexdigest()
    monkeypatch.setenv("SPICY_REGS_REFSPEC_PACK_SHA256", digest)

    runtime = ModuleType("refspec.atlas.vocabulary_pack")
    class PackError(RuntimeError):
        pass

    runtime.__dict__["VocabularyPackError"] = PackError
    pack = Mock()
    pack.lookup_with_meta_sync.return_value = {"concepts": [], "correctedQuery": "test", "tier": "spelling_corrected"}
    reader = Mock()
    reader.open.return_value = pack
    runtime.__dict__["AtlasVocabularyPack"] = reader
    monkeypatch.setattr(tools, "_optional_module", lambda name: runtime)
    return source, body, digest, reader


@pytest.fixture
def mock_http(monkeypatch):
    clients = []

    def install(body: bytes, status: int = 200):
        requests = []

        def handle(request):
            requests.append(request)
            return httpx.Response(status, stream=httpx.ByteStream(body))

        def stream(*args, **kwargs):
            return client.stream(*args, **kwargs)

        client = httpx.Client(transport=httpx.MockTransport(handle))
        clients.append(client)
        monkeypatch.setattr(httpx, "stream", stream)
        return requests

    yield install
    for client in clients:
        client.close()


def test_download_checks_digest_before_publish_and_reuses_open_pack(synthetic_pack, mock_http, tmp_path, monkeypatch):
    _, body, digest, reader = synthetic_pack
    requests = mock_http(body)
    url = "https://pack.invalid/immutable.sqlite"
    monkeypatch.setenv("SPICY_REGS_REFSPEC_PACK_URL", url)
    with ThreadPoolExecutor(max_workers=8) as pool:
        replies = list(pool.map(lambda _: tools.lookup_concept("test", 1, [AGENCIES_SCHEME]), range(12)))
    request, = requests
    assert request.method == "GET" and str(request.url) == url
    assert request.headers["user-agent"] == f"spicy-regs-mcp/{version('spicy-regs')}"
    assert request.headers["accept-encoding"] == "identity"
    cached = tmp_path / "cache" / digest / "vocabulary-pack.sqlite"
    assert cached.read_bytes() == body and list(cached.parent.iterdir()) == [cached]
    assert cached.stat().st_mode & 0o777 == 0o400
    reader.open.assert_called_once_with(cached.resolve())
    reader.open.return_value.lookup_with_meta_sync.assert_called_with("test", limit=1, schemes=(AGENCIES_SCHEME,))
    assert all(reply == replies[0] for reply in replies)
    assert replies[0]["match_tier"] == "spelling_corrected" and replies[0]["corrected_query"] == "test"
    assert replies[0]["provenance"]["release_manifest_sha256"] is None
    assert str(tmp_path) not in json.dumps(replies[0])

    tools._open_pack.cache_clear()  # Simulate a process restart using the on-disk cache.
    assert tools.lookup_concept("test")["status"] == "ok"
    assert len(requests) == 1 and reader.open.call_count == 2
    tools._open_pack.cache_clear()
    cached.chmod(0o600)
    cached.write_bytes(b"tampered")
    cached.chmod(0o400)
    reply = tools.lookup_concept("test")
    assert reply["error"]["code"] == "pack_unavailable"
    assert "SHA-256" in reply["error"]["message"]
    assert len(requests) == 1 and reader.open.call_count == 2


@pytest.mark.parametrize(("failure", "message"), [
    ("digest", "SHA-256"), ("oversize", "size limit"), ("redirect", "could not be downloaded"),
])
def test_download_never_publishes_failed_admission(failure, message, synthetic_pack, mock_http, monkeypatch, tmp_path):
    _, body, digest, reader = synthetic_pack
    if failure == "oversize":
        monkeypatch.setattr(tools, "_PACK_MAX_BYTES", len(body) - 1)
    requests = mock_http(b"tampered" if failure == "digest" else body, 302 if failure == "redirect" else 200)
    reply = tools.lookup_concept("test")
    assert reply["error"]["code"] == "pack_unavailable" and message in reply["error"]["message"]
    assert len(requests) == 1
    assert not list((tmp_path / "cache" / digest).iterdir())
    reader.open.assert_not_called()


@pytest.mark.parametrize("unsafe", ["symlink", "fifo", "directory"])
def test_unsafe_cached_file_refuses_without_download(unsafe, synthetic_pack, mock_http, tmp_path):
    source, body, digest, reader = synthetic_pack
    requests = mock_http(body)
    root = tmp_path / "cache"
    root.mkdir(mode=0o700)
    directory = root / digest
    directory.mkdir(mode=0o700)
    cached = directory / "vocabulary-pack.sqlite"
    if unsafe == "symlink":
        cached.symlink_to(source)
    elif unsafe == "fifo":
        os.mkfifo(cached)
    else:
        cached.mkdir()
    reply = tools.lookup_concept("test")
    assert reply["error"]["code"] == "pack_unavailable" and str(tmp_path) not in json.dumps(reply)
    assert not requests
    reader.open.assert_not_called()


def test_local_override_cannot_use_a_cached_pack_to_bypass_verification(synthetic_pack, monkeypatch):
    source, _, _, reader = synthetic_pack
    monkeypatch.setenv("SPICY_REGS_REFSPEC_PACK_PATH", str(source))
    assert tools.lookup_concept("test")["status"] == "ok"
    tools._open_pack.cache_clear()
    source.write_bytes(b"tampered")
    assert "SHA-256" in tools.lookup_concept("test")["error"]["message"]
    reader.open.assert_called_once()


def test_absent_refspec_leaves_structural_explanations_available(monkeypatch):
    def missing(name):
        raise ModuleNotFoundError("No module named 'refspec'", name="refspec")

    monkeypatch.setattr(tools, "import_module", missing)
    monkeypatch.setattr(httpx, "stream", lambda *a, **kw: pytest.fail("Downloaded with no runtime"))
    server = mcp_server.build_server()
    assert _tool_data(server, "lookup_concept", {"query": "food"})["error"]["code"] == "refspec_unavailable"
    assert tools.explain_identifier("Docket No. CP26-20-000")["error"]["code"] == "refspec_unavailable"
    assert tools.explain_identifier("42 CFR 483.35")["kind"] == "cfr"
    assert tools.explain_identifier("made-up nonsense")["status"] == "unrecognized"


@pytest.mark.parametrize("example", ["Docket No. CP26-20-000", "FERC CP26-20-000", "ER24-123-000"])
def test_published_ferc_prefix_through_mcp(example, refspec_wheel):
    result = _tool_data(mcp_server.build_server(), "explain_identifier", {"value": example})
    assert result["status"] == "explained" and result["kind"] == "ferc_docket"
    assert result["basis"] == "published_prefix" and example.endswith(result["subject"])
    prefix = result["ferc_docket_prefix"]
    assert prefix["prefix"] == result["subject"][:2]
    assert prefix["definition"] and prefix["status"] == "active"
    assert prefix["source_sha256"] == "sha256:c32efae9f51a70b6f955821d2fb3d3025995ef0e17e57bf2d32dfa16c2508dcb"


@pytest.mark.parametrize(("example", "kind", "subject", "details"), [
    ("42 CFR 483.35", "cfr", "42 CFR 483.35", {"title": 42, "part": "483", "section": "483.35"}),
    ("18 C.F.R. § 157.5", "cfr", "18 CFR 157.5", {"section": "157.5"}),
    ("0938-AV25", "rin", "0938-AV25", {"agency_code": "0938", "action_evidence_eligible": True}),
    ("0648-XC39", "rin", "0648-XC39", {"action_evidence_eligible": False}),
    ("2024-12345", "federal_register_document", "2024-12345", {"year": 2024, "sequence": "12345"}),
    ("89 FR 40876", "federal_register_citation", "89 FR 40876", {"volume": 89, "page": 40876}),
    ("42 U.S.C. 1395", "usc", "42 U.S.C. 1395", {"title": 42, "section": "1395"}),
    ("15 U.S.C. § 4652", "usc", "15 U.S.C. 4652", {"title": 15, "section": "4652"}),
])
def test_structural_identifier_explanations_need_no_optional_runtime(example, kind, subject, details, monkeypatch):
    monkeypatch.setattr(tools, "_optional_module", lambda name: pytest.fail(f"Unexpected import {name}"))
    result = tools.explain_identifier(example)
    assert result["status"] == "explained" and result["basis"] == "identifier_structure"
    assert result["kind"] == kind and result["subject"] == subject and result["statement"]
    assert {key: result[key] for key in details} == details


@pytest.mark.parametrize("example", [
    "plugh", "PT-2026-0001", "See 42 CFR 483.35", "42 CFR §§ 483.35 and 483.40",
    "Docket No. R-1835", "FERC QZ26-20-000", "48 USC", "01-02",
])
def test_identifier_abstention(example, refspec_wheel):
    assert tools.explain_identifier(example)["status"] == "unrecognized"


@pytest.mark.parametrize("kwargs", [
    {"query": " "}, {"query": "a" * 201}, {"query": 10}, {"limit": 0}, {"limit": 51}, {"limit": True},
    {"schemes": "urn:foo"}, {"schemes": [" "]}, {"schemes": [None]},
])
def test_bad_concept_inputs_refused_before_runtime(kwargs, monkeypatch):
    monkeypatch.setattr(tools, "_optional_module", lambda name: pytest.fail(f"Unexpected import {name}"))
    with pytest.raises(ValueError, match=next(iter(kwargs))):
        tools.lookup_concept(**({"query": "test"} | kwargs))


@pytest.mark.parametrize("value", [" ", "x" * 257, 42])
def test_bad_identifier_inputs_refused(value):
    with pytest.raises(ValueError, match="value"):
        tools.explain_identifier(value)
