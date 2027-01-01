"""D36 parity, scoped grants and refusal of silent fallback to the catalog default."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
from typing import Any

import pytest

from spicy_regs import ddk_bridge, odcs_contracts, publisher_terms

_ASSETS = Path(publisher_terms.__file__).parent
_DISCOVERY = "spicygov.discovery.json"
_GRANT = "spicygov.policy_grant.json"
_PROJECT = "urn:spicy-regs:project:public"
_HELD = "fec-reference-source-pages"


@dataclass(frozen=True)
class _TableRef:
    family: str
    table_name: str


def _discovery() -> dict[str, Any]:
    tables = [
        _TableRef(family=family, table_name=name)
        for family, names in odcs_contracts.FAMILY_TABLES.items()
        for name in names
    ]
    return ddk_bridge._publisher_discovery(tables)


def test_bridge_matches_reviewed_notices_and_grant() -> None:
    # Independent pins from D3_CLEAR_430_D36_REVIEWS/verification.txt.
    raw = (_ASSETS / _DISCOVERY).read_bytes()
    grant = (_ASSETS / _GRANT).read_bytes()
    assert sha256(raw).hexdigest() == "dd639479c1de4c893f33c9699f04cdf8d86de654f5422d060ba005afd6d99a09"
    assert sha256(grant).hexdigest() == "c4e788975d7fd173640f36d219e3018cd0a24b2899a9101c5628c95e337e21d1"
    expected = json.loads(raw)
    actual = _discovery()
    assert actual["defaults"] == expected["defaults"]
    assert "No open license" in actual["defaults"]["terms"][0]["label"]
    extensions = publisher_terms.granted_extensions(actual, _PROJECT, "1.0.0")
    assert json.loads(grant) == {
        "identifiers": [_PROJECT],
        "projectExtensions": [
            {"project": {"id": _PROJECT, "version": "1.0.0"}, "extensions": list(extensions)}
        ],
    }
    by_alias = {row["target"]["dataset"]: row for row in actual["records"]}
    assert len(by_alias) == len(actual["records"])
    for source in expected["records"]:
        alias = source["target"]["datasetId"].rsplit(":", 1)[1]
        row = by_alias.pop(alias)
        # Preserve only the caller's selection target so DDK binds datasetId and definition once post-rebind.
        assert row["target"] == {"kind": "dataset", "dataset": alias}
        assert "definition" not in row["target"] and "datasetId" not in row["target"]
        assert {k: v for k, v in row.items() if k != "target"} == {
            k: v for k, v in source.items() if k != "target"
        }, alias
    assert all("terms" not in row for row in by_alias.values())
    # Dropping pre-rebind target.definition keeps > 50 KiB headroom below the 512 KiB discovery limit across 498 tables.
    estimated_bytes = len(json.dumps(actual)) + 350 * len(actual["records"])
    assert 512 * 1024 - estimated_bytes > 50 * 1024


def test_restricted_material_stays_on_hold() -> None:
    rows = {row["target"]["dataset"]: row for row in _discovery()["records"]}
    assert "§ 30111(a)(4)" in json.dumps(rows[_HELD]["terms"], ensure_ascii=False)
    assert rows[_HELD]["unknowns"] and rows["court-parentheticals"]["unknowns"]
    judicial = json.dumps(rows["court-financial-disclosures"]["terms"], ensure_ascii=False)
    assert "§ 13107(c)" in judicial and "Daniel Anderl" in judicial
    assert "Keep this table in SpicyGov" in json.dumps(rows["epa-tri-releases"]["terms"])


def test_existing_guidance_survives_and_cannot_override_a_hold() -> None:
    record = next(r for r in _discovery()["records"] if r["target"]["dataset"] == _HELD)
    target = {"kind": "dataset", "dataset": _HELD}
    native = {
        "target": target,
        "publishers": record["publishers"],
        "cautions": [{"summary": "Read the source", "details": "Check before reuse."}],
        "coverage": {"geography": "United States"},
        "topics": [{"id": "elections", "label": "Elections"}],
        "citation": {"text": "Federal Election Commission"},
    }
    [enriched] = publisher_terms.apply_terms([native])["records"]
    assert all(enriched[k] == native[k] for k in ("publishers", "cautions", "coverage", "topics", "citation"))
    assert enriched["terms"] == record["terms"]
    assert enriched["unknowns"] == record["unknowns"]
    assert enriched["target"] == target and enriched["target"] is not target
    assert "definition" not in enriched["target"] and "datasetId" not in enriched["target"]
    with pytest.raises(ValueError, match="Conflicting publisher terms"):
        publisher_terms.apply_terms([{**native, "terms": []}])
    with pytest.raises(ValueError, match="Conflicting publisher unknowns"):
        publisher_terms.apply_terms([{**native, "unknowns": []}])
    with pytest.raises(ValueError, match="Conflicting publisher unknowns"):
        publisher_terms.apply_terms([{**native, "unknowns": [{"fact": "Other", "reason": "Altered"}]}])
    [matched] = publisher_terms.apply_terms([{**native, "unknowns": record["unknowns"]}])["records"]
    assert matched["unknowns"] == record["unknowns"]
    with pytest.raises(ValueError, match="Conflicting publisher target"):
        publisher_terms.apply_terms(
            [{**native, "target": {"kind": "dataset", "dataset": _HELD, "datasetId": "urn:spicy-regs:dataset:other"}}]
        )
    review_without_unknowns = next(
        r for r in json.loads((_ASSETS / _DISCOVERY).read_bytes())["records"] if "unknowns" not in r
    )
    clean_alias = review_without_unknowns["target"]["datasetId"].rsplit(":", 1)[1]
    with pytest.raises(ValueError, match="Conflicting publisher unknowns"):
        publisher_terms.apply_terms(
            [
                {
                    "target": {"kind": "dataset", "dataset": clean_alias},
                    "publishers": review_without_unknowns["publishers"],
                    "unknowns": [{"fact": "Unexpected", "reason": "Not in D36 review"}],
                }
            ]
        )
    with pytest.raises(ValueError, match="Conflicting publisher unknowns"):
        publisher_terms.apply_terms(
            [
                {
                    "target": {"kind": "dataset", "dataset": clean_alias},
                    "publishers": review_without_unknowns["publishers"],
                    "unknowns": None,
                }
            ]
        )
    review_without_terms = next(
        r for r in json.loads((_ASSETS / _DISCOVERY).read_bytes())["records"] if "terms" not in r
    )
    no_terms_alias = review_without_terms["target"]["datasetId"].rsplit(":", 1)[1]
    with pytest.raises(ValueError, match="Conflicting publisher terms"):
        publisher_terms.apply_terms(
            [
                {
                    "target": {"kind": "dataset", "dataset": no_terms_alias},
                    "publishers": review_without_terms["publishers"],
                    "terms": None,
                }
            ]
        )
    unreviewed = {
        "target": {"kind": "dataset", "dataset": "new-unreviewed-table"},
        "publishers": [{"name": "Federal agency", "url": "https://www.example.gov/"}],
        "unknowns": [{"fact": "PII filter", "reason": "Filtered before publication."}],
    }
    [kept_unreviewed] = publisher_terms.apply_terms([unreviewed])["records"]
    assert kept_unreviewed == unreviewed and "terms" not in kept_unreviewed


def test_lost_restriction_cannot_inherit_default(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    review = json.loads((_ASSETS / _DISCOVERY).read_bytes())
    row = next(r for r in review["records"] if r["target"]["datasetId"].endswith(":" + _HELD))
    del row["terms"]
    altered = json.dumps(review, ensure_ascii=False, sort_keys=True, separators=(",", ":")) + "\n"
    (tmp_path / _DISCOVERY).write_text(altered, encoding="utf-8")
    (tmp_path / _GRANT).write_bytes((_ASSETS / _GRANT).read_bytes())
    monkeypatch.setattr(publisher_terms, "_ASSETS", tmp_path)
    with pytest.raises(ValueError, match="D36 review"):
        _discovery()


def test_missing_project_grant_stops_build(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    policy = json.loads((_ASSETS / _GRANT).read_bytes())
    del policy["projectExtensions"]
    (tmp_path / _GRANT).write_text(json.dumps(policy), encoding="utf-8")
    (tmp_path / _DISCOVERY).write_bytes((_ASSETS / _DISCOVERY).read_bytes())
    monkeypatch.setattr(publisher_terms, "_ASSETS", tmp_path)
    with pytest.raises(ValueError, match="discovery grant"):
        publisher_terms.granted_extensions(_discovery(), _PROJECT, "1.0.0")


def test_assembled_catalog_must_retain_notices_and_grant(tmp_path: Path) -> None:
    review = json.loads((_ASSETS / _DISCOVERY).read_bytes())
    row = next(r for r in review["records"] if r["target"]["datasetId"].endswith(":" + _HELD))
    review["records"] = [row]
    project = {"id": _PROJECT, "version": "1.0.0"}
    root = {"namespace": "", "project": project, "extensions": {publisher_terms.DISCOVERY: review}}
    catalog = {
        "project": project,
        "datasets": [{"id": row["target"]["datasetId"]}],
        "extensions": {"urn:ddk:catalog:assembly": {"projectExtensions": [root]}},
    }
    output = tmp_path / "catalog.ddk.json"
    output.write_text(json.dumps(catalog), encoding="utf-8")
    publisher_terms.check_disclosure(tmp_path)
    terms = row.pop("terms")
    output.write_text(json.dumps(catalog), encoding="utf-8")
    with pytest.raises(ValueError, match="notices changed"):
        publisher_terms.check_disclosure(tmp_path)
    row["terms"] = terms
    root["extensions"] = {}
    output.write_text(json.dumps(catalog), encoding="utf-8")
    with pytest.raises(ValueError, match="Missing publisher discovery"):
        publisher_terms.check_disclosure(tmp_path)


def test_public_metadata_has_no_local_paths_or_credentials() -> None:
    payload = json.dumps(_discovery()) + (_ASSETS / _GRANT).read_text(encoding="utf-8")
    assert not re.search(r"/(?:Users|home)/|~[/]|[.](?:ssh|gemini)|anti[g]ravity", payload, re.I)
    assert not re.search(r"https?://[^/\s]+@|[?&](?:api[_-]?key|token|signature|x-amz-.+?)=", payload, re.I)
    assert not re.search(r"-----BEGIN .*PRIVATE KEY|(?:AKIA|ASIA)[A-Z0-9]{16}|gh[pousr]_\w{30,}", payload)
