"""Opt-in public resolution uses the registered MCP tool and its normal request limits."""

import asyncio
import os
import sys
from types import SimpleNamespace

import pytest
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import CallToolResult

from spicy_regs import mcp_server

DIRECTORY = "SPICYENTITIES_RESOLVER_DIR"
PIN = "SPICYENTITIES_RESOLVER_SEAL_SHA256"


def call(server, **params):
    arguments = {"system": "name", "identifier": "Hart InterCivic", "mode": "candidate", **params}
    return asyncio.run(server.call_tool("resolve_entity", arguments))


def test_candidate_mode_disabled_by_default(monkeypatch):
    monkeypatch.delenv(DIRECTORY, raising=False)
    monkeypatch.delenv(PIN, raising=False)
    server = mcp_server.build_server()
    reply = call(server)
    assert reply.structured_content["status"] == "unavailable"
    assert "verdict" not in reply.structured_content
    with pytest.raises(ToolError, match="require mode"):
        call(server, mode="catalog", state="TX")
    with pytest.raises(ToolError, match="require mode"):
        call(server, mode="catalog", entity_kind="gov_unit")
    assert call(server, entity_kind="gov_unit").structured_content["status"] == "unavailable"
    monkeypatch.setenv(DIRECTORY, "/fake")
    with pytest.raises(ValueError, match="Set both"):
        mcp_server.build_server()


def test_seal_admission_and_exact_identifier(monkeypatch):
    calls = []

    class Reader:
        def __init__(self, directory, *, seal_sha256):
            if seal_sha256 != "expected":
                raise ValueError("Unexpected seal")
            calls.append(str(directory))

        def resolve(self, **kwargs):
            calls.append(kwargs)
            return {"verdict": "ABSTAIN", "entity_id": None}

    monkeypatch.setitem(sys.modules, "spicyentities.resolver", SimpleNamespace(Resolver=Reader))
    monkeypatch.setenv(DIRECTORY, "/pinned")
    monkeypatch.setenv(PIN, "bad")
    with pytest.raises(ValueError, match="Unexpected seal"):
        mcp_server.build_server()
    monkeypatch.setenv(PIN, "expected")
    server = mcp_server.build_server()
    assert call(server, state="TX").structured_content["verdict"] == "ABSTAIN"
    assert call(server, system="bioguide", identifier="X1").structured_content["status"] == "ok"
    assert calls[0] == "/pinned"
    assert calls[1]["query_text"] == "Hart InterCivic"
    assert calls[1]["state"] == "TX"
    assert calls[2]["source_system"] == "bioguide"
    assert calls[2]["source_identifier"] == "X1"
    assert calls[2]["query_text"] is None
    assert 0 < calls[2]["timeout"] <= 1
    with pytest.raises(ToolError, match="sql"):
        call(server, sql="select 1")


@pytest.mark.skipif(not os.getenv("TEST_SPICYENTITIES_V42_PACK"), reason="v42 pack omitted")
def test_real_public_candidate_tool(monkeypatch):
    monkeypatch.setenv(DIRECTORY, os.environ["TEST_SPICYENTITIES_V42_PACK"])
    monkeypatch.setenv(PIN, os.environ["TEST_SPICYENTITIES_V42_SEAL"])
    server = mcp_server.build_server()
    answer = call(server).structured_content
    assert answer["status"] == "ok"
    assert answer["entity_id"] == "org:fdcc7b9553db5024"
    assert (
        call(server, identifier="Election Assistance Commission", limit=1).structured_content["verdict"] == "AMBIGUOUS"
    )
    assert call(server, identifier="Sen. Bernie Sanders").structured_content["entity_id"] == "person:4418e1ccd370a193"
    assert call(server, identifier="Imaginary Vendor 841").structured_content["verdict"] == "ABSTAIN"
    with pytest.raises(ToolError, match="Snapshot only covers"):
        call(server, as_of_date="2000-01-01")


def test_catalog_remains_the_default(monkeypatch):
    from spicy_regs.spicyentities_client import SpicyEntitiesCatalog

    monkeypatch.delenv(DIRECTORY, raising=False)
    monkeypatch.delenv(PIN, raising=False)
    monkeypatch.delenv("SPICYENTITIES_MCP_AUDIENCE", raising=False)
    monkeypatch.setattr(
        SpicyEntitiesCatalog,
        "open",
        lambda **_: SimpleNamespace(search_entities=lambda name, **filters: {"name": name, **filters}),
    )
    server = mcp_server.build_server()
    answer = asyncio.run(server.call_tool("resolve_entity", {"system": "name", "identifier": "Existing"}))
    assert isinstance(answer, CallToolResult)
    assert answer.structured_content == {
        "status": "ok",
        "name": "Existing",
        "audience": "publishable",
        "entity_kind": None,
        "limit": 5,
    }


@pytest.mark.skipif(not os.getenv("TEST_SPICYENTITIES_V59_PACK"), reason="v59 pack omitted")
def test_government_names_and_codes_need_the_correct_kind(monkeypatch):
    monkeypatch.setenv(DIRECTORY, os.environ["TEST_SPICYENTITIES_V59_PACK"])
    monkeypatch.setenv(PIN, os.environ["TEST_SPICYENTITIES_V59_SEAL"])
    server = mcp_server.build_server()
    for name, unit, expected in (
        ("Vermont", "state", "gov_unit:c48830b9e1cd64e1"),
        ("Supreme Court of Vermont", "state_court", "gov_unit:cd7a478228f8ec13"),
    ):
        answer = call(server, entity_kind="gov_unit", identifier=name).structured_content
        assert (answer["verdict"], answer["unit_kind"], answer["entity_id"]) == ("MATCH", unit, expected)
    params = {"system": "census_county_fips", "identifier": "46102"}
    county = call(server, entity_kind="gov_unit", **params).structured_content
    assert county["entity_id"] == "gov_unit:d99e7a355bc87763"
    assert call(server, entity_kind="person", **params).structured_content["verdict"] == "ABSTAIN"
    with pytest.raises(ToolError, match="require mode"):
        call(server, mode="catalog", entity_kind="gov_unit", **params)
