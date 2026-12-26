"""Tests for digest-verified SpicyEntities client and public lookup pack exporter."""

from __future__ import annotations

from hashlib import sha256
from pathlib import Path
from typing import Any

import duckdb
import pytest

from spicy_regs.spicyentities_client import (
    SCHEME_METADATA,
    SpicyEntitiesCatalog,
    SpicyEntitiesCatalogError,
    normalize_scheme,
    resolve_external_url,
)

LOCAL_CATALOG = Path.home() / "Work" / "artifacts" / "spicyentities-cat-20261204" / "spicyentities-cat"


def test_scheme_normalization_and_external_urls():
    assert normalize_scheme("UEI") == "sam"
    assert normalize_scheme("sec-cik") == "sec"
    assert normalize_scheme("witness_key") == "ct_witness_appearance"
    assert normalize_scheme("courtlistener-person-id") == "courtlistener_person"
    assert normalize_scheme("scdb_justice_id") == "scdb_justice"
    assert normalize_scheme("nomination_id") == "senate_nomination"
    assert resolve_external_url("bioguide", "S000148") == "https://bioguide.congress.gov/search/bio/S000148"
    assert resolve_external_url("sec", "0000320193") == "https://www.sec.gov/cgi-bin/browse-edgar?action=getcompany&CIK=0000320193"
    assert resolve_external_url("wikidata_org", "Q48340") == "https://www.wikidata.org/wiki/Q48340"
    assert (
        resolve_external_url("courtlistener_person", "8543")
        == "https://www.courtlistener.com/api/rest/v4/people/8543/"
    )
    assert resolve_external_url("scdb_justice", "118") is None
    assert resolve_external_url("senate_nomination", "117-pn-1783") is None


def test_ref_086_scheme_metadata_entries():
    cl = SCHEME_METADATA["courtlistener_person"]
    assert cl["concept"] == "urn:ddk:judicial:concept:courtlistener-person-id"
    assert cl["multiplicity"] == "once_per_entity"
    assert cl["resolver"] == "https://www.courtlistener.com/api/rest/v4/people/$1/"
    assert ("court_people", "person_id") in cl["spicygov_tables"]

    scdb = SCHEME_METADATA["scdb_justice"]
    assert scdb["concept"] == "urn:ddk:judicial:concept:scdb-justice-id"
    assert scdb["multiplicity"] == "once_per_entity"
    assert scdb["resolver"] is None
    assert ("scdb_justice_votes", "justice") in scdb["spicygov_tables"]

    nom = SCHEME_METADATA["senate_nomination"]
    assert nom["concept"] == "urn:ddk:legislative:concept:nomination-id"
    assert nom["multiplicity"] == "multiple"
    assert nom["resolver"] is None
    assert ("nominations", "nomination_id") in nom["spicygov_tables"]


def test_wave34_scheme_metadata_parity_and_aliases():
    """Verify SCHEME_METADATA covers all 77 canonical seed-v71 schemes and Wave 2/3/4 aliases."""
    assert len(SCHEME_METADATA) >= 77
    wave34_schemes = (
        "state_charter",
        "pudl_ex21_sub",
        "fcc_frn",
        "cms_pac_id",
        "gleif_ra_entity",
        "cms_ccn",
        "sec_crd",
        "sec_adv_file",
        "sam_exclusion_id",
        "ocd_person",
        "bic",
        "dotgov_domain",
        "cisa_dotgov_org",
        "ofac_uid",
        "fara_reg",
        "ocd_organization",
        "epa_tri_facility",
        "epa_frs",
        "opm_plum_appointee",
        "mic",
        "npi",
        "congressional_institution",
        "epa_tri_org",
        "sec_series",
        "google_entity_id",
        "maplight",
        "pictorial",
        "ipeds_system",
        "ipeds_unitid_previous",
        "ecfr_agency",
        "opm_subelement",
        "fjc_court_label",
    )
    for scheme in wave34_schemes:
        assert scheme in SCHEME_METADATA, f"Missing scheme metadata for {scheme!r}"
        meta = SCHEME_METADATA[scheme]
        assert isinstance(meta.get("label"), str) and meta["label"].strip()
        assert meta.get("multiplicity") in ("once_per_entity", "multiple")

    assert normalize_scheme("charter") == "state_charter"
    assert normalize_scheme("state-charter-id") == "state_charter"
    assert normalize_scheme("crd") == "sec_crd"
    assert normalize_scheme("adv-file") == "sec_adv_file"
    assert normalize_scheme("pac_id") == "cms_pac_id"
    assert normalize_scheme("ccn") == "cms_ccn"
    assert normalize_scheme("fara") == "fara_reg"
    assert normalize_scheme("ofac") == "ofac_uid"
    assert normalize_scheme("frn") == "fcc_frn"
    assert normalize_scheme("frs") == "epa_frs"
    assert normalize_scheme("swift") == "bic"
    assert normalize_scheme("npi") == "npi"
    assert normalize_scheme("nppes-npi") == "nppes"
    assert resolve_external_url("sec_crd", "123456") == "https://adviserinfo.sec.gov/firm/summary/123456"
    assert resolve_external_url("dotgov_domain", "epa.gov") == "https://epa.gov"
    assert resolve_external_url("ofac_uid", "42") == "https://sanctionssearch.ofac.treas.gov/Details.aspx?id=42"


def test_seed_v73_scheme_metadata_registration_and_aliases():
    """Verify all 14 new seed-v73 organization schemes match RefSpec concepts, multiplicities, resolvers, and merge policy."""
    from spicy_regs.spicyentities_client import (
        NON_MERGE_KEY_SCHEMES,
        ORGANIZATION_IDENTIFIER_SCHEMES,
        infer_entity_kind_for_scheme,
    )

    expected_v73: dict[str, tuple[str, str, str | None, bool]] = {
        "cage": ("urn:ddk:procurement:concept:cage", "multiple", None, True),
        "duns": ("urn:ddk:corporate:concept:duns", "multiple", None, True),
        "fed_rssd": (
            "urn:ddk:corporate:concept:fed-rssd",
            "once_per_entity",
            "https://www.ffiec.gov/npw/Institution/Profile/$1",
            False,
        ),
        "permid": (
            "urn:ddk:corporate:concept:permid",
            "once_per_entity",
            "https://permid.org/1-$1",
            False,
        ),
        "qcc": ("urn:ddk:corporate:concept:qcc", "multiple", None, True),
        "nrc_docket": ("urn:ddk:energy:concept:nrc-docket", "multiple", None, True),
        "faa_n_number": ("urn:ddk:transportation:concept:faa-n-number", "multiple", None, True),
        "fcc_facility_id": ("urn:ddk:telecom:concept:fcc-facility-id", "multiple", None, True),
        "pcaob_firm_id": (
            "urn:ddk:corporate:concept:pcaob-firm-id",
            "once_per_entity",
            "https://rasr.pcaobus.org/Firms/FirmSummaryPublic.aspx?FirmID=$1",
            False,
        ),
        "olms_file_num": ("urn:ddk:labor:concept:olms-file-num", "multiple", None, True),
        "faca_committee_id": ("urn:ddk:regulatory:concept:faca-committee-id", "once_per_entity", None, False),
        "ncua_charter": ("urn:ddk:corporate:concept:ncua-charter", "once_per_entity", None, False),
        "ferc_cid": ("urn:ddk:energy:concept:ferc-cid", "once_per_entity", None, False),
        "dol_ebsa_ein_pn": ("urn:ddk:labor:concept:dol-ebsa-ein-pn", "multiple", None, True),
    }
    assert len(expected_v73) == 14
    for scheme, (exp_concept, exp_mult, exp_resolver, exp_non_merge) in expected_v73.items():
        assert scheme in SCHEME_METADATA, f"Missing seed-v73 scheme metadata for {scheme!r}"
        meta = SCHEME_METADATA[scheme]
        assert isinstance(meta.get("label"), str) and meta["label"].strip()
        assert meta.get("concept") == exp_concept, f"Concept mismatch for {scheme!r}: {meta.get('concept')!r}"
        assert meta.get("multiplicity") == exp_mult, f"Multiplicity mismatch for {scheme!r}: {meta.get('multiplicity')!r}"
        assert meta.get("resolver") == exp_resolver, f"Resolver mismatch for {scheme!r}: {meta.get('resolver')!r}"
        assert scheme in ORGANIZATION_IDENTIFIER_SCHEMES
        assert infer_entity_kind_for_scheme(scheme) == "organization"
        if exp_non_merge:
            assert scheme in NON_MERGE_KEY_SCHEMES
            assert meta.get("non_merge_key") is True
        else:
            assert scheme not in NON_MERGE_KEY_SCHEMES
            assert not meta.get("non_merge_key")

    assert normalize_scheme("rssd") == "fed_rssd"
    assert normalize_scheme("cage-code") == "cage"
    assert normalize_scheme("duns-number") == "duns"
    assert normalize_scheme("pcaob") == "pcaob_firm_id"
    assert normalize_scheme("olms") == "olms_file_num"
    assert normalize_scheme("faca") == "faca_committee_id"
    assert normalize_scheme("ncua") == "ncua_charter"
    assert normalize_scheme("ferc") == "ferc_cid"
    assert resolve_external_url("fed_rssd", "1039502") == "https://www.ffiec.gov/npw/Institution/Profile/1039502"
    assert resolve_external_url("permid", "4295905573") == "https://permid.org/1-4295905573"
    assert (
        resolve_external_url("pcaob_firm_id", "34")
        == "https://rasr.pcaobus.org/Firms/FirmSummaryPublic.aspx?FirmID=34"
    )


@pytest.mark.skipif(not (LOCAL_CATALOG / "catalog.lock.json").is_file(), reason="Local compiled spicyentities catalog not present")
def test_open_verifies_catalog_and_resolves_pinned_generation():
    # Open current generation and dynamically test .generations auto-discovery against any retained older sibling
    cur = SpicyEntitiesCatalog.open(LOCAL_CATALOG)
    assert len(cur.lock_sha256) == 64
    assert cur.as_of is not None

    gens_dir = LOCAL_CATALOG.parent / f".{LOCAL_CATALOG.name}.generations"
    sibling_lock = None
    if gens_dir.is_dir():
        for cand in sorted(gens_dir.iterdir()):
            lf = cand / "catalog" / "catalog.lock.json"
            if cand.name != "current" and lf.is_file():
                d = sha256(lf.read_bytes()).hexdigest()
                if d != cur.lock_sha256:
                    sibling_lock = d
                    break
    if sibling_lock is not None:
        older = SpicyEntitiesCatalog.open(LOCAL_CATALOG, expected_lock_sha256=sibling_lock)
        assert older.lock_sha256 == sibling_lock

    with pytest.raises(SpicyEntitiesCatalogError):
        SpicyEntitiesCatalog.open(LOCAL_CATALOG, expected_lock_sha256="0" * 64)


@pytest.mark.skipif(not (LOCAL_CATALOG / "catalog.lock.json").is_file(), reason="Local compiled spicyentities catalog not present")
def test_resolve_bioguide_agency_succession_search_views_and_public_pack(tmp_path: Path):
    cat = SpicyEntitiesCatalog.open(LOCAL_CATALOG)

    # 1. Resolve a publishable legislator (Chuck Schumer S000148) with cross-system IDs + links
    res = cat.resolve_identifier("bioguide", "S000148", audience="publishable")
    assert res["resolved"] is True
    assert res["match_count"] == 1
    ent = res["matches"][0]["entity"]
    assert ent["entity_kind"] == "person"
    assert "Schumer" in ent["canonical_name"]
    systems = {i["source_system"] for i in ent["identifiers"]}
    assert {"bioguide", "wikidata", "govtrack"} <= systems
    assert any(link["path"] == "/archive/members/S000148" for link in ent["cross_stack_links"]["congressional_tech"])

    # 2. Agency succession walk: BOEM (FR 575) answers as open AND carries current_successor_entity_ids
    boem = cat.resolve_identifier("fr_agency", "575", audience="publishable")
    assert boem["resolved"] is True
    boem_ent = boem["matches"][0]["entity"]
    assert boem_ent["entity_kind"] == "organization"
    assert boem_ent["current_successor_entity_ids"], "Expected MMA successor in current_successor_entity_ids"

    # 3. Search by name respects publishable visibility
    srch = cat.search_entities("Environmental Protection Agency", entity_kind="organization", audience="publishable", limit=5)
    assert srch["count"] >= 1
    assert all(r["audience"] == "publishable" for r in srch["results"])

    # 4. Witness decisions (REF-085) work in local audience and withhold internal-only in publishable
    wit_local = cat.resolve_witness_lobbyist(audience="local", limit=5)
    assert wit_local["count"] == 5

    # 5. DuckDB view registration lets SQL join spicyentities_identifiers seamlessly
    con = duckdb.connect(":memory:")
    views = cat.register_duckdb_views(con, audience="publishable")
    assert "spicyentities_identifiers" in views
    assert "spicyentities_people" in views
    row = con.execute(
        "SELECT COUNT(*) FROM spicyentities_identifiers WHERE source_system = 'bioguide' AND source_identifier = 'S000148'"
    ).fetchone()
    assert row is not None
    assert row[0] == 1

    # 6. Export compact publishable-only browser lookup pack and verify zero internal leakage
    pack_dir = tmp_path / "public-pack"
    manifest = cat.export_public_lookup_pack(pack_dir)
    assert manifest["audience"] == "publishable"
    assert manifest["sourceLockSha256"] == cat.lock_sha256
    assert manifest["files"]["entities"]["rows"] > 100_000
    assert manifest["files"]["identifiers"]["rows"] > 200_000
    assert (pack_dir / "manifest.json").is_file()
    # Verify file SHA-256 matches manifest
    for meta in manifest["files"].values():
        assert sha256((pack_dir / meta["path"]).read_bytes()).hexdigest() == meta["sha256"]


@pytest.mark.skipif(not (LOCAL_CATALOG / "catalog.lock.json").is_file(), reason="Local compiled spicyentities catalog not present")
def test_mcp_resolve_entity_tool_end_to_end():
    import asyncio
    from spicy_regs import mcp_server

    server = mcp_server.build_server()

    def _call(args: dict[str, Any]) -> dict[str, Any]:
        result = asyncio.run(server.call_tool("resolve_entity", args))
        content = getattr(result, "structured_content", None)
        assert isinstance(content, dict)
        return content

    reply = _call({"system": "bioguide", "identifier": "S000148"})
    assert reply["status"] == "ok"
    assert reply["resolved"] is True
    matches = reply["matches"]
    assert isinstance(matches, list)
    assert "Schumer" in matches[0]["entity"]["canonical_name"]

    search_reply = _call({
        "system": "name",
        "identifier": "Environmental Protection Agency",
        "entity_kind": "organization",
        "limit": 3,
    })
    assert search_reply["status"] == "ok"
    assert isinstance(search_reply["count"], int) and search_reply["count"] >= 1

    agency_reply = _call({"system": "fr_agency", "identifier": "575"})
    assert agency_reply["status"] == "ok"
    assert agency_reply["resolved"] is True
    agency_matches = agency_reply["matches"]
    assert isinstance(agency_matches, list)
    cur_succs = agency_matches[0]["entity"]["current_successor_entity_ids"]
    assert cur_succs and all(s.startswith("org:") for s in cur_succs), cur_succs


def test_parse_entity_id_list_handles_varchar_and_sequences():
    parse = SpicyEntitiesCatalog._parse_entity_id_list
    assert parse(None) == []
    assert parse("") == []
    assert parse("org:32071ce596771c24") == ["org:32071ce596771c24"]
    assert parse("org:036fa2bcece88ad5 org:bc6082cde833664e") == [
        "org:036fa2bcece88ad5",
        "org:bc6082cde833664e",
    ]
    assert parse('["org:a", "org:b"]') == ["org:a", "org:b"]
    assert parse(["org:x", "org:y"]) == ["org:x", "org:y"]


def test_export_public_lookup_pack_excludes_redirected_internal_person_and_sec_person(tmp_path: Path):
    import pyarrow as pa
    import pyarrow.parquet as pq

    from spicy_regs.spicyentities_client import CATALOG_URN, VerifiedCatalog

    src_dir = tmp_path / "catalog"
    src_dir.mkdir()
    res_pq = src_dir / "entity_resolution.parquet"
    people_pq = src_dir / "people.parquet"
    orgs_pq = src_dir / "organizations.parquet"
    ids_pq = src_dir / "entity_identifiers.parquet"
    wit_pq = src_dir / "witness_decisions.parquet"

    # Mirrors the live seed-v34 privacy parity edge case:
    # - person:internal_rekinded (sec_insider, internal_evidence_only) redirects to org:pub_survivor
    #   and its answers/entity-resolution row inherits audience='publishable' from the survivor.
    # - person:internal_merged_wit (hearing_witness, internal_evidence_only) redirects to
    #   person:pub_witness and also carries audience='publishable' in answers/entity-resolution.
    # - org:child_of_internal has audience='publishable' but parent_org_id pointing to internal org.
    pq.write_table(
        pa.table(
            {
                "entity_id": [
                    "org:pub_survivor",
                    "person:pub_witness",
                    "person:internal_rekinded",
                    "person:internal_merged_wit",
                    "org:internal_trust",
                    "org:child_of_internal",
                ],
                "entity_kind": [
                    "organization",
                    "person",
                    "person",
                    "person",
                    "organization",
                    "organization",
                ],
                "status": ["active", "active", "rekinded", "merged", "active", "active"],
                "resolution_status": [
                    "current",
                    "current",
                    "redirected",
                    "redirected",
                    "current",
                    "current",
                ],
                "current_entity_id": [
                    "org:pub_survivor",
                    "person:pub_witness",
                    "org:pub_survivor",
                    "person:pub_witness",
                    "org:internal_trust",
                    "org:child_of_internal",
                ],
                "current_successor_entity_ids": [None, None, None, None, None, None],
                "audience": [
                    "publishable",
                    "publishable",
                    "publishable",  # inherited from publishable survivor!
                    "publishable",  # inherited from publishable survivor!
                    "internal_evidence_only",
                    "publishable",
                ],
            }
        ),
        res_pq,
    )
    pq.write_table(
        pa.table(
            {
                "person_id": [
                    "person:pub_witness",
                    "person:internal_rekinded",
                    "person:internal_merged_wit",
                ],
                "canonical_name": ["Jane Public", "Private Insider", "Merged Witness"],
                "primary_role": ["hearing_witness", "sec_insider", "hearing_witness"],
                "birth_year": [1975, None, None],
                "audience": ["publishable", "internal_evidence_only", "internal_evidence_only"],
            }
        ),
        people_pq,
    )
    pq.write_table(
        pa.table(
            {
                "org_id": ["org:pub_survivor", "org:internal_trust", "org:child_of_internal"],
                "canonical_name": ["Acme Holdings Inc", "Private Family Trust", "Child Of Trust"],
                "org_kind": ["sec_registrant", "sec_reporting_trust", "sam_registrant"],
                "parent_org_id": [None, None, "org:internal_trust"],
                "state": ["DE", "NY", "NY"],
                "country": ["US", "US", "US"],
                "audience": ["publishable", "internal_evidence_only", "publishable"],
            }
        ),
        orgs_pq,
    )
    pq.write_table(
        pa.table(
            {
                "person_id": [
                    None,
                    "person:pub_witness",
                    "person:pub_witness",
                    "person:internal_rekinded",
                    "person:internal_merged_wit",
                    None,
                ],
                "org_id": [
                    "org:pub_survivor",
                    None,
                    None,
                    None,
                    None,
                    "org:internal_trust",
                ],
                "entity_kind": [
                    "organization",
                    "person",
                    "person",
                    "person",
                    "person",
                    "organization",
                ],
                "source_system": [
                    "sec",
                    "ct_witness_appearance",
                    "lda_lobbyist",
                    "sec_person",
                    "ct_witness_appearance",
                    "sec",
                ],
                "source_identifier": [
                    "0000320193",
                    "wit:pub1",
                    "lob:pub1",
                    "0009999999",
                    "wit:internal_merged",
                    "0008888888",
                ],
                "is_primary": [True, True, False, True, True, True],
                "valid_from": ["2020-01-01"] * 6,
                "valid_through": [None, None, None, "2026-12-05", None, None],
            }
        ),
        ids_pq,
    )
    pq.write_table(
        pa.table(
            {
                "witness_key": ["wit:pub1", "wit:internal_merged", "wit:internal_only"],
                "lda_lobbyist_id": ["lob:pub1", "lob:pub1", "lob:pub1"],
                "decision": ["accepted", "accepted", "accepted"],
                "rule": ["ratified", "ratified", "ratified"],
                "meeting_event_id": ["evt:1", "evt:2", "evt:3"],
                "chamber": ["senate", "senate", "house"],
                "ct_person_key_display": ["Jane Public", "Merged Witness", "Internal Witness"],
                "disposition": ["accepted", "accepted", "accepted"],
                "ruling": ["publish", "publish", "internal"],
                "as_of": ["2026-12-07"] * 3,
                "audience": ["publishable", "publishable", "internal_evidence_only"],
            }
        ),
        wit_pq,
    )

    cat = SpicyEntitiesCatalog(
        VerifiedCatalog(
            directory=src_dir,
            lock_sha256="b" * 64,
            catalog_id=CATALOG_URN,
            as_of="2026-12-07",
            table_paths={
                "answers/entity-resolution": res_pq,
                "linked/people": people_pq,
                "linked/organizations": orgs_pq,
                "linked/entity-identifiers": ids_pq,
                "answers/witness-appearance-decisions": wit_pq,
            },
        )
    )

    pack_dir = tmp_path / "public-pack"
    manifest = cat.export_public_lookup_pack(pack_dir)
    assert manifest["files"]["entities"]["rows"] == 2
    assert manifest["files"]["identifiers"]["rows"] == 3
    assert manifest["files"]["witness_decisions"]["rows"] == 1

    ent_tbl = pq.read_table(pack_dir / "entities.parquet")
    exported_entity_ids = set(ent_tbl["entity_id"].to_pylist())
    assert exported_entity_ids == {"org:pub_survivor", "person:pub_witness"}
    assert "person:internal_rekinded" not in exported_entity_ids
    assert "person:internal_merged_wit" not in exported_entity_ids
    assert "org:internal_trust" not in exported_entity_ids
    assert "org:child_of_internal" not in exported_entity_ids
    assert all("sec_person" not in tsv for tsv in ent_tbl["identifiers_tsv"].to_pylist())

    id_tbl = pq.read_table(pack_dir / "identifiers.parquet")
    exported_id_pairs = set(
        zip(
            id_tbl["source_system"].to_pylist(),
            id_tbl["source_identifier"].to_pylist(),
            id_tbl["entity_id"].to_pylist(),
            strict=True,
        )
    )
    assert exported_id_pairs == {
        ("sec", "0000320193", "org:pub_survivor"),
        ("ct_witness_appearance", "wit:pub1", "person:pub_witness"),
        ("lda_lobbyist", "lob:pub1", "person:pub_witness"),
    }
    assert "sec_person" not in set(id_tbl["source_system"].to_pylist())

    wit_tbl = pq.read_table(pack_dir / "witness_decisions.parquet")
    assert wit_tbl["witness_key"].to_pylist() == ["wit:pub1"]


def test_export_public_lookup_pack_strict_witness_allowlist_successors_and_atomic_audit_rollback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    import pyarrow as pa
    import pyarrow.parquet as pq

    from spicy_regs import parquet_layout
    from spicy_regs.spicyentities_client import CATALOG_URN, VerifiedCatalog

    src_dir = tmp_path / "catalog"
    src_dir.mkdir()
    res_pq = src_dir / "entity_resolution.parquet"
    people_pq = src_dir / "people.parquet"
    orgs_pq = src_dir / "organizations.parquet"
    ids_pq = src_dir / "entity_identifiers.parquet"
    wit_pq = src_dir / "witness_decisions.parquet"

    # Entities:
    # - org:pub_succ_ok: publishable org whose current_successor_entity_ids contains ONLY publishable org:pub_target -> KEPT
    # - org:pub_succ_bad: publishable org whose current_successor_entity_ids contains internal org:internal_target -> EXCLUDED
    # - org:pub_target: publishable org -> KEPT
    # - org:internal_target: internal_evidence_only org -> EXCLUDED
    # - person:pub_wit: publishable person with ct_witness_appearance + lda_lobbyist -> KEPT
    # - person:internal_wit: internal_evidence_only person -> EXCLUDED
    pq.write_table(
        pa.table(
            {
                "entity_id": [
                    "org:pub_succ_ok",
                    "org:pub_succ_bad",
                    "org:pub_target",
                    "org:internal_target",
                    "person:pub_wit",
                    "person:internal_wit",
                ],
                "entity_kind": [
                    "organization",
                    "organization",
                    "organization",
                    "organization",
                    "person",
                    "person",
                ],
                "status": ["active", "active", "active", "active", "active", "active"],
                "resolution_status": ["current"] * 6,
                "current_entity_id": [
                    "org:pub_succ_ok",
                    "org:pub_succ_bad",
                    "org:pub_target",
                    "org:internal_target",
                    "person:pub_wit",
                    "person:internal_wit",
                ],
                "current_successor_entity_ids": [
                    "org:pub_target",
                    "org:pub_target org:internal_target",
                    None,
                    None,
                    None,
                    None,
                ],
                "audience": [
                    "publishable",
                    "publishable",
                    "publishable",
                    "internal_evidence_only",
                    "publishable",
                    "internal_evidence_only",
                ],
            }
        ),
        res_pq,
    )
    pq.write_table(
        pa.table(
            {
                "person_id": ["person:pub_wit", "person:internal_wit"],
                "canonical_name": ["Alice Witness", "Bob Internal"],
                "primary_role": ["hearing_witness", "hearing_witness"],
                "birth_year": [1980, None],
                "audience": ["publishable", "internal_evidence_only"],
            }
        ),
        people_pq,
    )
    pq.write_table(
        pa.table(
            {
                "org_id": ["org:pub_succ_ok", "org:pub_succ_bad", "org:pub_target", "org:internal_target"],
                "canonical_name": ["Agency OK", "Agency Bad", "Agency Target", "Internal Org"],
                "org_kind": ["federal_agency", "federal_agency", "federal_agency", "sec_reporting_trust"],
                "parent_org_id": [None, None, None, None],
                "state": ["DC", "DC", "DC", "NY"],
                "country": ["US", "US", "US", "US"],
                "audience": ["publishable", "publishable", "publishable", "internal_evidence_only"],
            }
        ),
        orgs_pq,
    )
    pq.write_table(
        pa.table(
            {
                "person_id": ["person:pub_wit", "person:pub_wit", None, None],
                "org_id": [None, None, "org:pub_target", "org:pub_succ_ok"],
                "entity_kind": ["person", "person", "organization", "organization"],
                "source_system": ["ct_witness_appearance", "lda_lobbyist", "federal_agencies", None],
                "source_identifier": ["wit:pub_ok", "lob:pub_ok", "agency-target", "ignored-null-sys"],
                "is_primary": [True, False, True, False],
                "valid_from": ["2020-01-01"] * 4,
                "valid_through": [None] * 4,
            }
        ),
        ids_pq,
    )
    # Witness decisions exercising strict positive allowlists:
    # 1. accepted + pub witness_key + pub lobbyist_id + pub person_id -> KEPT
    # 2. accepted + pub witness_key + NULL lobbyist_id + pub person_id -> KEPT
    # 3. decision='pending' -> EXCLUDED
    # 4. decision=None -> EXCLUDED
    # 5. accepted + orphan witness_key (not in publishable ct_witness_appearance) -> EXCLUDED
    # 6. accepted + pub witness_key + orphan lda_lobbyist_id -> EXCLUDED
    # 7. accepted + pub witness_key + internal person_id -> EXCLUDED
    pq.write_table(
        pa.table(
            {
                "witness_key": [
                    "wit:pub_ok",
                    "wit:pub_ok",
                    "wit:pub_ok",
                    "wit:pub_ok",
                    "wit:orphan_never_indexed",
                    "wit:pub_ok",
                    "wit:pub_ok",
                ],
                "lda_lobbyist_id": [
                    "lob:pub_ok",
                    None,
                    "lob:pub_ok",
                    "lob:pub_ok",
                    "lob:pub_ok",
                    "lob:orphan_never_indexed",
                    "lob:pub_ok",
                ],
                "person_id": [
                    "person:pub_wit",
                    "person:pub_wit",
                    "person:pub_wit",
                    "person:pub_wit",
                    "person:pub_wit",
                    "person:pub_wit",
                    "person:internal_wit",
                ],
                "decision": ["accepted", "accepted", "pending", None, "accepted", "accepted", "accepted"],
                "rule": ["r"] * 7,
                "meeting_event_id": [f"evt:{i}" for i in range(7)],
                "chamber": ["senate"] * 7,
                "ct_person_key_display": ["Alice Witness"] * 7,
                "disposition": ["accepted"] * 7,
                "ruling": ["publish"] * 7,
                "as_of": ["2026-12-07"] * 7,
                "audience": ["publishable"] * 7,
            }
        ),
        wit_pq,
    )

    cat = SpicyEntitiesCatalog(
        VerifiedCatalog(
            directory=src_dir,
            lock_sha256="c" * 64,
            catalog_id=CATALOG_URN,
            as_of="2026-12-07",
            table_paths={
                "answers/entity-resolution": res_pq,
                "linked/people": people_pq,
                "linked/organizations": orgs_pq,
                "linked/entity-identifiers": ids_pq,
                "answers/witness-appearance-decisions": wit_pq,
            },
        )
    )

    pack_dir = tmp_path / "pack-ok"
    manifest = cat.export_public_lookup_pack(pack_dir)
    assert manifest["files"]["entities"]["rows"] == 3
    assert manifest["files"]["identifiers"]["rows"] == 3
    assert manifest["files"]["witness_decisions"]["rows"] == 2
    assert not list(pack_dir.glob("*.tmp"))

    exported_entities = set(pq.read_table(pack_dir / "entities.parquet")["entity_id"].to_pylist())
    assert exported_entities == {"org:pub_succ_ok", "org:pub_target", "person:pub_wit"}
    assert "org:pub_succ_bad" not in exported_entities

    wit_tbl = pq.read_table(pack_dir / "witness_decisions.parquet")
    exported_wit = list(
        zip(
            wit_tbl["witness_key"].to_pylist(),
            wit_tbl["lda_lobbyist_id"].to_pylist(),
            wit_tbl["decision"].to_pylist(),
            strict=True,
        )
    )
    assert exported_wit == [
        ("wit:pub_ok", "lob:pub_ok", "accepted"),
        ("wit:pub_ok", None, "accepted"),
    ]

    # Audit failure rollback check: poison the staged entities Parquet during write_table and
    # assert export_public_lookup_pack fails closed with ZERO final Parquet, ZERO .tmp, and ZERO manifest.json!
    orig_write_table = parquet_layout.write_table

    def _poisoning_write_table(table: pa.Table, where: Path, **kwargs: Any) -> None:
        if where.name.startswith(".entities.parquet."):
            poison = pa.table(
                {
                    "entity_id": ["person:internal_wit"],
                    "entity_kind": ["person"],
                    "canonical_name": ["Bob Internal"],
                    "kind_detail": ["sec_insider"],
                    "status": ["active"],
                    "resolution_status": ["current"],
                    "current_entity_id": ["person:internal_wit"],
                    "current_successor_entity_ids": [None],
                    "state": [None],
                    "country": [None],
                    "birth_year": [None],
                    "identifier_count": pa.array([0], type=pa.int32()),
                    "identifiers_tsv": ["sec_person\t0009999999\t1"],
                },
                schema=table.schema,
            )
            table = pa.concat_tables([table, poison])
        orig_write_table(table, where, **kwargs)

    monkeypatch.setattr(parquet_layout, "write_table", _poisoning_write_table)
    fail_dir = tmp_path / "pack-fail"
    with pytest.raises(SpicyEntitiesCatalogError, match="Privacy violation"):
        cat.export_public_lookup_pack(fail_dir)
    assert list(fail_dir.iterdir()) == []


# ---------------------------------------------------------------------------
# Remote SpicyEntities publication.v1 & multi-part publication.v2 consumer tests
# ---------------------------------------------------------------------------


def _write_remote_v2_publication(
    root: Path,
    *,
    base_url: str,
    lock_sha256: str = "d" * 64,
    release_slug: str = "seed-v69-test",
    tamper_part: str | None = None,
    poison_audience_shard: bool = False,
    mutate_doc: Any = None,
) -> tuple[str, Path]:
    """Build a multi-part ``spicyentities.publication.v2`` export under ``root`` using DuckDB."""
    import json

    se_root = root / "spicyentities"
    prefix = f"releases/{release_slug}"
    rel_dir = se_root / prefix
    rel_dir.mkdir(parents=True, exist_ok=True)
    pub_base = f"{base_url.rstrip('/')}/spicyentities"

    def _part_entry(part_id: str, rel_subpath: str, pv: dict[str, str], rows: int) -> dict[str, Any]:
        fpath = rel_dir / rel_subpath
        raw = fpath.read_bytes()
        sha = sha256(raw).hexdigest()
        size = len(raw)
        if tamper_part == part_id:
            fpath.write_bytes(raw[:-1] + bytes([raw[-1] ^ 0xFF]))
        rel_path = f"{prefix}/{rel_subpath}"
        return {
            "partId": part_id,
            "partitionValues": pv,
            "path": rel_path,
            "url": f"{pub_base}/{rel_path}",
            "sha256": sha,
            "bytes": size,
            "rows": rows,
            "rowGroups": 1,
        }

    people_path = rel_dir / "people.parquet"
    orgs_path = rel_dir / "organizations.parquet"
    res_path = rel_dir / "entity_resolution.parquet"

    pr_tr_00 = rel_dir / "projected_relationships" / "relationship_type=testified_representing" / "shard_bucket=00" / "part-tr00.parquet"
    pr_tr_01 = rel_dir / "projected_relationships" / "relationship_type=testified_representing" / "shard_bucket=01" / "part-tr01.parquet"
    pr_fo_00 = rel_dir / "projected_relationships" / "relationship_type=former_official_of" / "shard_bucket=00" / "part-fo00.parquet"
    pr_up_00 = rel_dir / "projected_relationships" / "relationship_type=ultimate_parent" / "shard_bucket=00" / "part-up00.parquet"

    id_p_00 = rel_dir / "entity_identifiers" / "entity_kind=person" / "shard_bucket=00" / "part-p00.parquet"
    id_p_01 = rel_dir / "entity_identifiers" / "entity_kind=person" / "shard_bucket=01" / "part-p01.parquet"
    id_o_00 = rel_dir / "entity_identifiers" / "entity_kind=organization" / "shard_bucket=00" / "part-o00.parquet"

    for p in (pr_tr_00, pr_tr_01, pr_fo_00, pr_up_00, id_p_00, id_p_01, id_o_00):
        p.parent.mkdir(parents=True, exist_ok=True)

    shard01_aud = "internal_evidence_only" if poison_audience_shard else "publishable"

    with duckdb.connect() as con:
        con.execute(
            f"""
            COPY (
                SELECT * FROM (VALUES
                    ('person:1111111111111111'::VARCHAR, 'Alice Witness'::VARCHAR, 'alice witness'::VARCHAR, 1975::BIGINT, 'industry_executive'::VARCHAR, 'active'::VARCHAR, 'publishable'::VARCHAR),
                    ('person:2222222222222222'::VARCHAR, 'Bob Former Official'::VARCHAR, 'bob former official'::VARCHAR, 1968::BIGINT, 'federal_official'::VARCHAR, 'active'::VARCHAR, 'publishable'::VARCHAR),
                    ('person:3333333333333333'::VARCHAR, 'Carol Second Witness'::VARCHAR, 'carol second witness'::VARCHAR, 1981::BIGINT, 'researcher'::VARCHAR, 'active'::VARCHAR, 'publishable'::VARCHAR)
                ) AS t(person_id, canonical_name, normalized_name, birth_year, primary_role, status, audience)
            ) TO '{people_path}' (FORMAT PARQUET)
            """
        )
        con.execute(
            f"""
            COPY (
                SELECT * FROM (VALUES
                    ('org:aaaa1111aaaa1111'::VARCHAR, 'American Chemistry Council'::VARCHAR, 'trade_association'::VARCHAR, NULL::VARCHAR, 'DC'::VARCHAR, 'US'::VARCHAR, 'active'::VARCHAR, 'publishable'::VARCHAR),
                    ('org:bbbb2222bbbb2222'::VARCHAR, 'Department of Homeland Security'::VARCHAR, 'federal_agency'::VARCHAR, NULL::VARCHAR, 'DC'::VARCHAR, 'US'::VARCHAR, 'active'::VARCHAR, 'publishable'::VARCHAR),
                    ('org:cccc3333cccc3333'::VARCHAR, 'Apex Defense Holdings'::VARCHAR, 'corporation'::VARCHAR, NULL::VARCHAR, 'VA'::VARCHAR, 'US'::VARCHAR, 'active'::VARCHAR, 'publishable'::VARCHAR),
                    ('org:dddd4444dddd4444'::VARCHAR, 'Apex Defense Sub'::VARCHAR, 'corporation'::VARCHAR, 'org:cccc3333cccc3333'::VARCHAR, 'VA'::VARCHAR, 'US'::VARCHAR, 'active'::VARCHAR, 'publishable'::VARCHAR)
                ) AS t(org_id, canonical_name, org_kind, parent_org_id, state, country, status, audience)
            ) TO '{orgs_path}' (FORMAT PARQUET)
            """
        )
        con.execute(
            f"""
            COPY (
                SELECT * FROM (VALUES
                    ('person:1111111111111111'::VARCHAR, 'person'::VARCHAR, 'active'::VARCHAR, 'current'::VARCHAR, 'person:1111111111111111'::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, 'publishable'::VARCHAR, DATE '2026-12-23'),
                    ('person:old1111111111111'::VARCHAR, 'person'::VARCHAR, 'merged'::VARCHAR, 'redirected'::VARCHAR, 'person:1111111111111111'::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, 'publishable'::VARCHAR, DATE '2026-12-23'),
                    ('person:2222222222222222'::VARCHAR, 'person'::VARCHAR, 'active'::VARCHAR, 'current'::VARCHAR, 'person:2222222222222222'::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, 'publishable'::VARCHAR, DATE '2026-12-23'),
                    ('person:3333333333333333'::VARCHAR, 'person'::VARCHAR, 'active'::VARCHAR, 'current'::VARCHAR, 'person:3333333333333333'::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, 'publishable'::VARCHAR, DATE '2026-12-23'),
                    ('org:aaaa1111aaaa1111'::VARCHAR, 'organization'::VARCHAR, 'active'::VARCHAR, 'current'::VARCHAR, 'org:aaaa1111aaaa1111'::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, 'publishable'::VARCHAR, DATE '2026-12-23'),
                    ('org:bbbb2222bbbb2222'::VARCHAR, 'organization'::VARCHAR, 'active'::VARCHAR, 'current'::VARCHAR, 'org:bbbb2222bbbb2222'::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, 'publishable'::VARCHAR, DATE '2026-12-23'),
                    ('org:cccc3333cccc3333'::VARCHAR, 'organization'::VARCHAR, 'active'::VARCHAR, 'current'::VARCHAR, 'org:cccc3333cccc3333'::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, 'publishable'::VARCHAR, DATE '2026-12-23'),
                    ('org:dddd4444dddd4444'::VARCHAR, 'organization'::VARCHAR, 'active'::VARCHAR, 'current'::VARCHAR, 'org:dddd4444dddd4444'::VARCHAR, NULL::VARCHAR, NULL::VARCHAR, 'publishable'::VARCHAR, DATE '2026-12-23')
                ) AS t(entity_id, entity_kind, status, resolution_status, current_entity_id, successor_entity_ids, current_successor_entity_ids, audience, as_of)
            ) TO '{res_path}' (FORMAT PARQUET)
            """
        )

        # Sharded entity_identifiers by (entity_kind, shard_bucket)
        con.execute(
            f"""
            COPY (
                SELECT * FROM (VALUES
                    ('person'::VARCHAR, 'ct_witness_appearance'::VARCHAR, '001b9b673929e6a8'::VARCHAR, 'person:1111111111111111'::VARCHAR, NULL::VARCHAR, TRUE::BOOLEAN, DATE '2023-05-11', NULL::DATE, 'publishable'::VARCHAR)
                ) AS t(entity_kind, source_system, source_identifier, person_id, org_id, is_primary, valid_from, valid_through, audience)
            ) TO '{id_p_00}' (FORMAT PARQUET)
            """
        )
        con.execute(
            f"""
            COPY (
                SELECT * FROM (VALUES
                    ('person'::VARCHAR, 'ct_witness_appearance'::VARCHAR, '1122334455667788'::VARCHAR, 'person:old1111111111111'::VARCHAR, NULL::VARCHAR, FALSE::BOOLEAN, DATE '2024-03-14', NULL::DATE, 'publishable'::VARCHAR),
                    ('person'::VARCHAR, 'ct_witness_appearance'::VARCHAR, 'abcdef0123456789'::VARCHAR, 'person:3333333333333333'::VARCHAR, NULL::VARCHAR, TRUE::BOOLEAN, DATE '2025-02-01', NULL::DATE, 'publishable'::VARCHAR)
                ) AS t(entity_kind, source_system, source_identifier, person_id, org_id, is_primary, valid_from, valid_through, audience)
            ) TO '{id_p_01}' (FORMAT PARQUET)
            """
        )
        con.execute(
            f"""
            COPY (
                SELECT * FROM (VALUES
                    ('organization'::VARCHAR, 'federal_agencies'::VARCHAR, 'homeland-security-department'::VARCHAR, NULL::VARCHAR, 'org:bbbb2222bbbb2222'::VARCHAR, TRUE::BOOLEAN, NULL::DATE, NULL::DATE, 'publishable'::VARCHAR)
                ) AS t(entity_kind, source_system, source_identifier, person_id, org_id, is_primary, valid_from, valid_through, audience)
            ) TO '{id_o_00}' (FORMAT PARQUET)
            """
        )

        # Sharded projected_relationships by (relationship_type, shard_bucket)
        rel_cols = (
            "relationship_key, as_of, relationship_type, "
            "subject_kind, subject_system, subject_identifier, subject_entity_id, "
            "object_kind, object_system, object_identifier, object_entity_id, "
            "role_detail, valid_from, valid_through, "
            "is_current, assumed_open, asserted_by, episode_count, conflict, audience"
        )
        con.execute(
            f"""
            COPY (
                SELECT * FROM (VALUES (
                    'k_tr_00'::VARCHAR, DATE '2026-12-23', 'testified_representing'::VARCHAR,
                    'person'::VARCHAR, 'ct_witness_appearance'::VARCHAR, '001b9b673929e6a8'::VARCHAR, 'person:1111111111111111'::VARCHAR,
                    'organization'::VARCHAR, 'spicyentities'::VARCHAR, 'acc'::VARCHAR, 'org:aaaa1111aaaa1111'::VARCHAR,
                    'President and CEO'::VARCHAR, DATE '2023-05-11', DATE '2024-03-14',
                    FALSE::BOOLEAN, FALSE::BOOLEAN, 'congressional-tech:witness-appearances'::VARCHAR, 2::BIGINT, FALSE::BOOLEAN, 'publishable'::VARCHAR
                )) AS t({rel_cols})
            ) TO '{pr_tr_00}' (FORMAT PARQUET)
            """
        )
        con.execute(
            f"""
            COPY (
                SELECT * FROM (VALUES (
                    'k_tr_01'::VARCHAR, DATE '2026-12-23', 'testified_representing'::VARCHAR,
                    'person'::VARCHAR, 'ct_witness_appearance'::VARCHAR, 'abcdef0123456789'::VARCHAR, 'person:3333333333333333'::VARCHAR,
                    'organization'::VARCHAR, 'spicyentities'::VARCHAR, 'acc'::VARCHAR, 'org:aaaa1111aaaa1111'::VARCHAR,
                    'Senior Fellow'::VARCHAR, DATE '2025-02-01', DATE '2025-02-01',
                    FALSE::BOOLEAN, FALSE::BOOLEAN, 'congressional-tech:witness-appearances'::VARCHAR, 1::BIGINT, FALSE::BOOLEAN, '{shard01_aud}'::VARCHAR
                )) AS t({rel_cols})
            ) TO '{pr_tr_01}' (FORMAT PARQUET)
            """
        )
        con.execute(
            f"""
            COPY (
                SELECT * FROM (VALUES (
                    'k_fo_00'::VARCHAR, DATE '2026-12-23', 'former_official_of'::VARCHAR,
                    'person'::VARCHAR, 'lda_lobbyist'::VARCHAR, '998877'::VARCHAR, 'person:2222222222222222'::VARCHAR,
                    'organization'::VARCHAR, 'federal_agencies'::VARCHAR, 'homeland-security-department'::VARCHAR, 'org:bbbb2222bbbb2222'::VARCHAR,
                    'Deputy Secretary'::VARCHAR, DATE '2019-01-01', DATE '2021-01-20',
                    FALSE::BOOLEAN, FALSE::BOOLEAN, 'lda:covered-positions'::VARCHAR, 3::BIGINT, FALSE::BOOLEAN, 'publishable'::VARCHAR
                )) AS t({rel_cols})
            ) TO '{pr_fo_00}' (FORMAT PARQUET)
            """
        )
        con.execute(
            f"""
            COPY (
                SELECT * FROM (VALUES (
                    'k_up_00'::VARCHAR, DATE '2026-12-23', 'ultimate_parent'::VARCHAR,
                    'organization'::VARCHAR, 'sam'::VARCHAR, 'UEI999'::VARCHAR, 'org:dddd4444dddd4444'::VARCHAR,
                    'organization'::VARCHAR, 'sam'::VARCHAR, 'UEI111'::VARCHAR, 'org:cccc3333cccc3333'::VARCHAR,
                    NULL::VARCHAR, DATE '2025-01-01', NULL::DATE,
                    TRUE::BOOLEAN, TRUE::BOOLEAN, 'usaspending:prime-transaction-parent'::VARCHAR, 1::BIGINT, FALSE::BOOLEAN, 'publishable'::VARCHAR
                )) AS t({rel_cols})
            ) TO '{pr_up_00}' (FORMAT PARQUET)
            """
        )

    people_part = _part_entry("single", "people.parquet", {}, 3)
    orgs_part = _part_entry("single", "organizations.parquet", {}, 4)
    res_part = _part_entry("single", "entity_resolution.parquet", {}, 8)
    id_parts = [
        _part_entry("entity_kind=person/shard_bucket=00", "entity_identifiers/entity_kind=person/shard_bucket=00/part-p00.parquet", {"entity_kind": "person", "shard_bucket": "00"}, 1),
        _part_entry("entity_kind=person/shard_bucket=01", "entity_identifiers/entity_kind=person/shard_bucket=01/part-p01.parquet", {"entity_kind": "person", "shard_bucket": "01"}, 2),
        _part_entry("entity_kind=organization/shard_bucket=00", "entity_identifiers/entity_kind=organization/shard_bucket=00/part-o00.parquet", {"entity_kind": "organization", "shard_bucket": "00"}, 1),
    ]
    pr_parts = [
        _part_entry("relationship_type=testified_representing/shard_bucket=00", "projected_relationships/relationship_type=testified_representing/shard_bucket=00/part-tr00.parquet", {"relationship_type": "testified_representing", "shard_bucket": "00"}, 1),
        _part_entry("relationship_type=testified_representing/shard_bucket=01", "projected_relationships/relationship_type=testified_representing/shard_bucket=01/part-tr01.parquet", {"relationship_type": "testified_representing", "shard_bucket": "01"}, 1),
        _part_entry("relationship_type=former_official_of/shard_bucket=00", "projected_relationships/relationship_type=former_official_of/shard_bucket=00/part-fo00.parquet", {"relationship_type": "former_official_of", "shard_bucket": "00"}, 1),
        _part_entry("relationship_type=ultimate_parent/shard_bucket=00", "projected_relationships/relationship_type=ultimate_parent/shard_bucket=00/part-up00.parquet", {"relationship_type": "ultimate_parent", "shard_bucket": "00"}, 1),
    ]

    pub_doc: dict[str, Any] = {
        "schemaVersion": "spicyentities.publication.v2",
        "releaseId": f"urn:spicyentities:release:{release_slug}:test",
        "lockSha256": lock_sha256,
        "publishedAt": "2026-12-23T00:00:00Z",
        "baseUrl": pub_base,
        "prefix": prefix,
        "statutoryNotice": "Public SpicyEntities v2 export containing strictly audience='publishable' rows.",
        "privacyAudit": {"passed": True, "internalRowsDropped": 100},
        "tables": {
            "people": {
                "audience": "publishable",
                "rows": 3,
                "bytes": people_part["bytes"],
                "partitionKeys": [],
                "path": people_part["path"],
                "url": people_part["url"],
                "sha256": people_part["sha256"],
                "parts": [people_part],
            },
            "organizations": {
                "audience": "publishable",
                "rows": 4,
                "bytes": orgs_part["bytes"],
                "partitionKeys": [],
                "path": orgs_part["path"],
                "url": orgs_part["url"],
                "sha256": orgs_part["sha256"],
                "parts": [orgs_part],
            },
            "entity_resolution": {
                "audience": "publishable",
                "rows": 8,
                "bytes": res_part["bytes"],
                "partitionKeys": [],
                "path": res_part["path"],
                "url": res_part["url"],
                "sha256": res_part["sha256"],
                "parts": [res_part],
            },
            "entity_identifiers": {
                "audience": "publishable",
                "rows": sum(p["rows"] for p in id_parts),
                "bytes": sum(p["bytes"] for p in id_parts),
                "partitionKeys": ["entity_kind", "shard_bucket"],
                "parts": id_parts,
            },
            "projected_relationships": {
                "audience": "publishable",
                "rows": sum(p["rows"] for p in pr_parts),
                "bytes": sum(p["bytes"] for p in pr_parts),
                "partitionKeys": ["relationship_type", "shard_bucket"],
                "parts": pr_parts,
            },
        },
    }
    if mutate_doc is not None:
        mutate_doc(pub_doc)
    (se_root / "publication.v2.json").write_bytes(json.dumps(pub_doc, indent=2).encode("utf-8"))
    return lock_sha256, root


def test_remote_publication_v2_partition_pruning_multi_part_queries_and_mcp_view(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    from spicy_regs import mcp_server as server
    from spicy_regs import spicyentities_remote_client as remote
    from spicy_regs.sources import publication
    from tests.test_relationships_and_witness_profiles_mcp import _call_mcp_dict, _serve_root

    monkeypatch.setenv("SPICYENTITIES_ALLOW_LOOPBACK_HTTP", "1")
    remote.clear_spicyentities_remote_cache()

    srv_root = tmp_path / "srv"
    cache_dir = tmp_path / "se-v2-cache"
    with _serve_root(srv_root) as (origin, seen):
        lock_sha, _ = _write_remote_v2_publication(srv_root, base_url=origin)
        pointer_url = f"{origin}/spicyentities/publication.v2.json"

        pub = remote.load_spicyentities_publication(pointer_url=pointer_url)
        assert pub.schema_version == "spicyentities.publication.v2"
        assert "spicyentities.publication.v1" in remote.SUPPORTED_SCHEMA_VERSIONS
        assert "spicyentities.publication.v2" in remote.SUPPORTED_SCHEMA_VERSIONS
        pr_pin = pub.tables["projected_relationships"]
        assert pr_pin.partition_keys == ("relationship_type", "shard_bucket")
        assert len(pr_pin.parts) == 4
        assert isinstance(pr_pin.parts[0], remote.SpicyEntitiesTablePartPin)

        # Single-part helper stays backward-compatible for 1-part tables and refuses multi-part tables.
        people_single = remote.ensure_spicyentities_table_cached(pub, "people", cache_dir=cache_dir)
        assert people_single.is_file()
        with pytest.raises(remote.SpicyEntitiesIntegrityError, match="ensure_spicyentities_table_parts_cached"):
            remote.ensure_spicyentities_table_cached(pub, "projected_relationships", cache_dir=cache_dir)

        # Partition pruning: relationship_type='testified_representing' downloads ONLY the 2 matching shards!
        seen.clear()
        tr_res = remote.query_entity_relationships(
            entity_id="org:aaaa1111aaaa1111",
            relationship_type="testified_representing",
            pointer_url=pointer_url,
            cache_dir=cache_dir,
        )
        assert tr_res["status"] == "ok"
        assert tr_res["count"] == 2
        assert tr_res["provenance"]["schema_version"] == "spicyentities.publication.v2"
        assert tr_res["provenance"]["lock_sha256"] == lock_sha
        fetched_paths = [p for p, _ in seen if p.endswith(".parquet")]
        assert any("part-tr00.parquet" in p for p in fetched_paths)
        assert any("part-tr01.parquet" in p for p in fetched_paths)
        assert not any("part-fo00.parquet" in p for p in fetched_paths)
        assert not any("part-up00.parquet" in p for p in fetched_paths)

        # Pruned empty partition (no 'judge_of' shard): clean empty response with ZERO projected_relationships fetches!
        seen.clear()
        empty_no_ent = remote.query_entity_relationships(
            relationship_type="judge_of",
            pointer_url=pointer_url,
            cache_dir=cache_dir,
        )
        assert empty_no_ent["status"] == "ok"
        assert empty_no_ent["found"] is False
        assert empty_no_ent["count"] == 0
        assert not [p for p, _ in seen if p.endswith(".parquet")]

        empty_with_ent = remote.query_entity_relationships(
            entity_id="org:aaaa1111aaaa1111",
            relationship_type="judge_of",
            pointer_url=pointer_url,
            cache_dir=cache_dir,
        )
        assert empty_with_ent["found"] is True
        assert empty_with_ent["entity"]["canonical_name"] == "American Chemistry Council"
        assert empty_with_ent["count"] == 0

        # Witness key resolution prunes entity_identifiers to ONLY entity_kind=person shards!
        seen.clear()
        wit_keys = remote.resolve_person_witness_keys(
            "person:old1111111111111",
            pointer_url=pointer_url,
            cache_dir=cache_dir,
        )
        assert wit_keys["found"] is True
        assert wit_keys["witness_keys"] == ["001b9b673929e6a8", "1122334455667788"]
        fetched_id_paths = [p for p, _ in seen if "entity_identifiers" in p]
        assert any("part-p00.parquet" in p for p in fetched_id_paths)
        assert any("part-p01.parquet" in p for p in fetched_id_paths)
        assert not any("part-o00.parquet" in p for p in fetched_id_paths)

        identities, prov = remote.resolve_witness_key_identities(
            ["001b9b673929e6a8", "abcdef0123456789"],
            pointer_url=pointer_url,
            cache_dir=cache_dir,
        )
        assert set(identities) == {"001b9b673929e6a8", "abcdef0123456789"}
        assert identities["abcdef0123456789"]["canonical_name"] == "Carol Second Witness"
        assert prov["schema_version"] == "spicyentities.publication.v2"

        # End-to-end MCP view binding across ALL 4 projected_relationships v2 shards!
        monkeypatch.setenv("SPICYENTITIES_PUBLICATION_URL", pointer_url)
        monkeypatch.setenv("SPICYENTITIES_CACHE_DIR", str(cache_dir))
        monkeypatch.setattr(server, "DATA_DIR", None)
        monkeypatch.setattr(server, "TABLES", ())
        monkeypatch.setattr(server, "R2_BASE_URL", str(tmp_path / "r2"))
        monkeypatch.setattr(server, "_resolve_catalog_config", lambda: None)
        monkeypatch.setattr(server, "load_public_http", lambda *_a, **_k: None)
        monkeypatch.setattr(server, "_read_publication", lambda: server._Publication(publication.empty_index(), None, None))
        server._reset_connection_cache()
        mcp = server.build_server()

        desc = _call_mcp_dict(mcp, "describe_table", {"table": "spicyentities_projected_relationships"})
        assert desc["available"] is True
        assert desc["publication"]["schema_version"] == "spicyentities.publication.v2"
        assert desc["publication"]["rows"] == 4

        sql_res = _call_mcp_dict(
            mcp,
            "query_sql",
            {
                "sql": (
                    "SELECT relationship_type, COUNT(*) AS n "
                    "FROM spicyentities_projected_relationships "
                    "GROUP BY relationship_type ORDER BY relationship_type"
                )
            },
        )
        assert sql_res["rows"] == [
            ["former_official_of", 1],
            ["testified_representing", 2],
            ["ultimate_parent", 1],
        ]
        server._reset_connection_cache()


def test_remote_publication_v2_fail_closed_validation_and_glob_safety(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    from spicy_regs import spicyentities_remote_client as remote
    from tests.test_relationships_and_witness_profiles_mcp import _serve_root

    monkeypatch.setenv("SPICYENTITIES_ALLOW_LOOPBACK_HTTP", "1")

    def _expect_manifest_error(name: str, mutate: Any, match: str) -> None:
        remote.clear_spicyentities_remote_cache()
        rdir = tmp_path / name
        with _serve_root(rdir) as (origin, _):
            _write_remote_v2_publication(rdir, base_url=origin, mutate_doc=mutate)
            with pytest.raises(remote.SpicyEntitiesIntegrityError, match=match):
                remote.load_spicyentities_publication(pointer_url=f"{origin}/spicyentities/publication.v2.json")

    # 1. Empty parts[]
    _expect_manifest_error(
        "empty-parts",
        lambda d: d["tables"]["projected_relationships"].__setitem__("parts", []),
        "non-empty 'parts'",
    )
    # 2. Duplicate partitionValues tuple
    def _dup_pv(d: dict[str, Any]) -> None:
        parts = d["tables"]["projected_relationships"]["parts"]
        parts[1]["partitionValues"] = dict(parts[0]["partitionValues"])

    _expect_manifest_error("dup-pv", _dup_pv, "Duplicate partitionValues")

    # 3. Path outside prefix
    def _bad_prefix(d: dict[str, Any]) -> None:
        parts = d["tables"]["projected_relationships"]["parts"]
        parts[0]["path"] = "releases/other/part.parquet"
        parts[0]["url"] = f"{d['baseUrl']}/releases/other/part.parquet"

    _expect_manifest_error("bad-prefix", _bad_prefix, "must stay inside")

    # 4. Cross-origin part URL
    def _bad_url(d: dict[str, Any]) -> None:
        d["tables"]["projected_relationships"]["parts"][0]["url"] = "https://evil.example/part.parquet"

    _expect_manifest_error("bad-url", _bad_url, "same-origin")

    # 5. Part bytes > MAX_PARQUET_BYTES (while aggregate total > MAX_PARQUET_BYTES with legal parts is allowed!)
    def _oversize_part(d: dict[str, Any]) -> None:
        tbl = d["tables"]["projected_relationships"]
        tbl["parts"][0]["bytes"] = remote.MAX_PARQUET_BYTES + 1
        tbl["bytes"] = sum(p["bytes"] for p in tbl["parts"])

    _expect_manifest_error("oversize-part", _oversize_part, "exceeds")

    # Aggregate table bytes > MAX_PARQUET_BYTES across valid parts MUST succeed!
    remote.clear_spicyentities_remote_cache()
    agg_dir = tmp_path / "large-agg"
    with _serve_root(agg_dir) as (origin, _):
        def _large_agg(d: dict[str, Any]) -> None:
            tbl = d["tables"]["projected_relationships"]
            for p in tbl["parts"]:
                p["bytes"] = 60 * 1024 * 1024
            tbl["bytes"] = sum(p["bytes"] for p in tbl["parts"])

        _write_remote_v2_publication(agg_dir, base_url=origin, mutate_doc=_large_agg)
        pub_big = remote.load_spicyentities_publication(pointer_url=f"{origin}/spicyentities/publication.v2.json")
        assert pub_big.tables["projected_relationships"].size == 4 * 60 * 1024 * 1024

    # 6. sum(part.rows) != entry["rows"] and sum(part.bytes) != entry["bytes"]
    _expect_manifest_error(
        "bad-row-sum",
        lambda d: d["tables"]["projected_relationships"].__setitem__("rows", 999),
        r"sum\(part\.rows\)",
    )
    _expect_manifest_error(
        "bad-byte-sum",
        lambda d: d["tables"]["projected_relationships"].__setitem__("bytes", 999),
        r"sum\(part\.bytes\)",
    )

    # 7. Tampered shard SHA-256 fails closed BEFORE os.replace
    remote.clear_spicyentities_remote_cache()
    tdir = tmp_path / "tamper-shard"
    tcache = tmp_path / "tamper-cache"
    with _serve_root(tdir) as (origin, _):
        _write_remote_v2_publication(
            tdir,
            base_url=origin,
            tamper_part="relationship_type=testified_representing/shard_bucket=01",
        )
        with pytest.raises(remote.SpicyEntitiesIntegrityError, match="SHA-256 mismatch"):
            remote.query_entity_relationships(
                relationship_type="testified_representing",
                pointer_url=f"{origin}/spicyentities/publication.v2.json",
                cache_dir=tcache,
            )

    # 8. Non-publishable audience row inside shard 01 fails closed BEFORE os.replace
    remote.clear_spicyentities_remote_cache()
    pdir = tmp_path / "poison-shard"
    pcache = tmp_path / "poison-cache"
    with _serve_root(pdir) as (origin, _):
        _write_remote_v2_publication(pdir, base_url=origin, poison_audience_shard=True)
        with pytest.raises(remote.SpicyEntitiesAudienceError, match="audience != 'publishable'"):
            remote.query_entity_relationships(
                relationship_type="testified_representing",
                pointer_url=f"{origin}/spicyentities/publication.v2.json",
                cache_dir=pcache,
            )
        assert not any("part-tr01" in p.name for p in pcache.rglob("*.parquet"))

    # 9. Glob metacharacters (*, ?, [) in cache path never expand to sibling files in hardened DuckDB!
    glob_root = tmp_path / "glob-test"
    bracket_dir = glob_root / "d[1]"
    sibling_dir = glob_root / "d1"
    bracket_dir.mkdir(parents=True)
    sibling_dir.mkdir(parents=True)
    p_bracket = bracket_dir / "x.parquet"
    p_sibling = sibling_dir / "x.parquet"
    with duckdb.connect() as con:
        con.execute(f"COPY (SELECT 'from_bracket'::VARCHAR AS src) TO '{p_bracket}' (FORMAT PARQUET)")
        con.execute(f"COPY (SELECT 'from_sibling'::VARCHAR AS src) TO '{p_sibling}' (FORMAT PARQUET)")
    scan = remote._sql_parquet([p_bracket])
    assert "[[]" in scan
    with remote._open_hardened_duckdb((p_bracket,)) as con:
        assert con.execute(f"SELECT src FROM {scan}").fetchall() == [("from_bracket",)]


def test_mcp_query_sql_works_with_glob_metacharacters_in_spicyentities_cache_dir(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """P1-3 regression: MCP allowed_paths and extra_immutable_paths admit glob-escaped cache dirs like cache[1]."""
    from spicy_regs import mcp_server as server
    from spicy_regs import spicyentities_remote_client as remote
    from spicy_regs.sources import publication
    from tests.test_relationships_and_witness_profiles_mcp import _call_mcp_dict, _serve_root

    monkeypatch.setenv("SPICYENTITIES_ALLOW_LOOPBACK_HTTP", "1")
    remote.clear_spicyentities_remote_cache()

    srv_root = tmp_path / "srv"
    cache_bracket = tmp_path / "cache[1]"
    cache_sibling = tmp_path / "cache1"
    cache_sibling.mkdir(parents=True)

    with _serve_root(srv_root) as (origin, _):
        _write_remote_v2_publication(srv_root, base_url=origin)
        pointer_url = f"{origin}/spicyentities/publication.v2.json"

        monkeypatch.setenv("SPICYENTITIES_PUBLICATION_URL", pointer_url)
        monkeypatch.setenv("SPICYENTITIES_CACHE_DIR", str(cache_bracket))
        monkeypatch.setattr(server, "DATA_DIR", None)
        monkeypatch.setattr(server, "TABLES", ())
        monkeypatch.setattr(server, "R2_BASE_URL", str(tmp_path / "r2"))
        monkeypatch.setattr(server, "_resolve_catalog_config", lambda: None)
        monkeypatch.setattr(server, "load_public_http", lambda *_a, **_k: None)
        monkeypatch.setattr(server, "_read_publication", lambda: server._Publication(publication.empty_index(), None, None))
        server._reset_connection_cache()
        mcp = server.build_server()

        sql_res = _call_mcp_dict(
            mcp,
            "query_sql",
            {
                "sql": (
                    "SELECT relationship_type, COUNT(*) AS n "
                    "FROM spicyentities_projected_relationships "
                    "GROUP BY relationship_type ORDER BY relationship_type"
                )
            },
        )
        assert sql_res["rows"] == [
            ["former_official_of", 1],
            ["testified_representing", 2],
            ["ultimate_parent", 1],
        ]
        server._reset_connection_cache()


def test_widened_entity_id_validation_supports_tier2_and_gov_unit_ids():
    from spicy_regs import spicyentities_remote_client as remote

    for valid in (
        "person:0edded22acec60f3",
        "org:98a53980b128d093",
        "gov_unit:us_federal_epa",
        "ref_person:ab12cd34ef567890",
        "ref_org:0123456789abcdef",
    ):
        assert remote.normalize_entity_id(f"  {valid}  ") == valid

    for bad in (
        "unknown:1234",
        "person:",
        "org:bad/slash",
        "org:" + ("a" * 65),
        "ref_org:with space",
        "NOT_AN_ID",
    ):
        with pytest.raises(ValueError, match="Invalid entity_id"):
            remote.normalize_entity_id(bad)

    # normalize_person_id stays strictly person:*
    assert remote.normalize_person_id("person:1111111111111111") == "person:1111111111111111"
    with pytest.raises(ValueError, match="Invalid person_id"):
        remote.normalize_person_id("ref_person:1111111111111111")


def test_publication_v2_optional_blocks_fail_closed_and_verify_invariants(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """Verify graphArtifacts, derivedTables, and powerDiff manifest + Parquet + JSON fail-closed checks."""
    import json

    from spicy_regs import spicyentities_remote_client as remote
    from tests.test_relationships_and_witness_profiles_mcp import _serve_root

    monkeypatch.setenv("SPICYENTITIES_ALLOW_LOOPBACK_HTTP", "1")

    def _build_full_v2(
        root: Path,
        origin: str,
        *,
        topo_flags: int = 97,
        omit_topo_vocab: bool = False,
        duc_basis: str = "derived",
        duc_audience: str = "publishable",
        duc_subject_sql: str = "'org:dddd4444dddd4444'::VARCHAR",
        duc_uc_sql: str | None = None,
        duc_self_controller: bool = False,
        duc_conduits_sql: str = "[]::VARCHAR[]",
        duc_supp_sql: str | None = None,
        duc_empty_keys: bool = False,
        mutate_doc: Any = None,
    ) -> str:
        _write_remote_v2_publication(root, base_url=origin)
        se_root = root / "spicyentities"
        pub_path = se_root / "publication.v2.json"
        doc = json.loads(pub_path.read_text(encoding="utf-8"))
        prefix = doc["prefix"]
        rel_dir = se_root / prefix
        pub_base = doc["baseUrl"]

        nodes_path = rel_dir / "graph_nodes.parquet"
        topo_path = rel_dir / "graph_topology.parquet"
        shard_path = rel_dir / "graph_topology_ownership_control.parquet"
        duc_path = rel_dir / "derived_ultimate_controllers.parquet"
        pd_dir = se_root / "power_diff"
        pd_dir.mkdir(parents=True, exist_ok=True)
        pd_latest_path = pd_dir / "seed-v68__to__seed-v69.v1.json"

        vocab_json = json.dumps(["ultimate_parent"])
        with duckdb.connect() as con:
            con.execute(
                f"""
                COPY (
                    SELECT * FROM (VALUES
                        (0::INT, 'organization:org:dddd4444dddd4444'::VARCHAR, 'org:dddd4444dddd4444'::VARCHAR,
                         1::TINYINT, 0::INT, 1::INT, 0::INT, 1::INT, 1::INT, 'Apex Defense Sub'::VARCHAR),
                        (1::INT, 'organization:org:cccc3333cccc3333'::VARCHAR, 'org:cccc3333cccc3333'::VARCHAR,
                         1::TINYINT, 1::INT, 0::INT, 1::INT, 1::INT, 1::INT, 'Apex Defense Holdings'::VARCHAR)
                    ) AS t(node_idx, node, entity_id, entity_kind, out_offset, out_degree,
                           in_degree, link_degree, strict_degree, canonical_name)
                ) TO '{nodes_path}' (FORMAT PARQUET)
                """
            )
            for out_p in (topo_path, shard_path):
                kv_clause = (
                    "" if omit_topo_vocab else f", KV_METADATA {{'spicyentities.rel_type_vocab': '{vocab_json}'}}"
                )
                con.execute(
                    f"""
                    COPY (
                        SELECT 0::INT AS edge_idx, 0::INT AS src_idx, 1::INT AS dst_idx,
                               0::SMALLINT AS rel_type_id, {topo_flags}::UTINYINT AS flags,
                               DATE '2025-01-01' AS valid_from, NULL::DATE AS valid_through,
                               1::INT AS episode_count
                    ) TO '{out_p}' (
                        FORMAT PARQUET{kv_clause}
                    )
                    """
                )
            uc_sql = (
                duc_uc_sql
                if duc_uc_sql is not None
                else ("'org:dddd4444dddd4444'::VARCHAR" if duc_self_controller else "'org:cccc3333cccc3333'::VARCHAR")
            )
            supp_sql = (
                duc_supp_sql
                if duc_supp_sql is not None
                else ("[]::VARCHAR[]" if duc_empty_keys else "['k_up_00']::VARCHAR[]")
            )
            con.execute(
                f"""
                COPY (
                    SELECT
                        {duc_subject_sql} AS subject_entity_id,
                        {uc_sql} AS ultimate_controller_entity_id,
                        '{duc_basis}'::VARCHAR AS assertion_basis,
                        'alpha-icon@v1'::VARCHAR AS method_version,
                        0.50::DOUBLE AS alpha_threshold,
                        1.0::DOUBLE AS integrated_ownership_share,
                        'sole_majority'::VARCHAR AS control_status,
                        1::INT AS hop_count,
                        FALSE::BOOLEAN AS crossed_cycle_scc,
                        FALSE::BOOLEAN AS weights_normalized,
                        {duc_conduits_sql} AS conduit_entity_ids,
                        {supp_sql} AS supporting_relationship_keys,
                        DATE '2026-12-23' AS as_of,
                        '{duc_audience}'::VARCHAR AS audience
                ) TO '{duc_path}' (FORMAT PARQUET)
                """
            )

        pd_payload = {
            "schema_version": "spicyentities.power_diff.v1",
            "diff_id": "abc123def4567890",
            "rollup_granularity": "release",
            "prev_release": {"release_id": "seed-v68", "lock_sha256": "a" * 64},
            "curr_release": {"release_id": "seed-v69", "lock_sha256": doc["lockSha256"]},
            "summary": {
                "entities_added": 0,
                "entities_redirected": 0,
                "entities_split": 0,
                "edges_added": 0,
                "edges_ended": 0,
                "edges_reopened": 0,
                "edges_newly_conflicted": 0,
                "leadership_changes": 0,
                "ownership_changes": 0,
                "lobbying_changes": 0,
                "sanctions_exclusions_changes": 0,
            },
            "entities_added": [],
            "entities_redirected": [],
            "entities_split": [],
            "edges_added": [],
            "edges_ended": [],
            "edges_reopened": [],
            "edges_newly_conflicted": [],
            "buckets": {"ownership": [], "leadership": [], "lobbying": [], "sanctions_exclusions": []},
            "locators": [],
            "privacy": {
                "audience": "publishable",
                "contains_private_individuals": False,
                "statutory_notice": "Public test notice.",
            },
        }
        pd_bytes = json.dumps(pd_payload, sort_keys=True).encode("utf-8")
        pd_latest_path.write_bytes(pd_bytes)

        def _pin(fpath: Path, rel: str, rows: int) -> dict[str, Any]:
            raw = fpath.read_bytes()
            return {
                "path": rel,
                "url": f"{pub_base}/{rel}",
                "sha256": sha256(raw).hexdigest(),
                "bytes": len(raw),
                "rows": rows,
            }

        doc["graphArtifacts"] = {
            "audience": "publishable",
            "topology": _pin(topo_path, f"{prefix}/graph_topology.parquet", 1),
            "nodes": _pin(nodes_path, f"{prefix}/graph_nodes.parquet", 2),
            "familyShards": {
                "ownership_control": _pin(shard_path, f"{prefix}/graph_topology_ownership_control.parquet", 1),
            },
        }
        doc["derivedTables"] = {
            "audience": "publishable",
            "ultimate_controllers": {
                "assertionBasis": "derived",
                "methodVersion": "alpha-icon@v1",
                **_pin(duc_path, f"{prefix}/derived_ultimate_controllers.parquet", 1),
            },
        }
        doc["powerDiff"] = {
            "audience": "publishable",
            "latest": {
                "prevReleaseId": "seed-v68",
                "currReleaseId": "seed-v69",
                "path": "power_diff/seed-v68__to__seed-v69.v1.json",
                "url": f"{pub_base}/power_diff/seed-v68__to__seed-v69.v1.json",
                "sha256": sha256(pd_bytes).hexdigest(),
                "bytes": len(pd_bytes),
            },
        }
        if mutate_doc is not None:
            mutate_doc(doc)
        pub_path.write_bytes(json.dumps(doc, indent=2).encode("utf-8"))
        return f"{pub_base}/publication.v2.json"

    # Happy path: parses all three optional blocks + verifies User-Agent header on every request.
    remote.clear_spicyentities_remote_cache()
    ok_root = tmp_path / "ok"
    ok_cache = tmp_path / "ok-cache"
    with _serve_root(ok_root) as (origin, seen):
        ptr = _build_full_v2(ok_root, origin)
        pub = remote.load_spicyentities_publication(pointer_url=ptr)
        assert pub.graph_artifacts is not None
        assert "ownership_control" in pub.graph_artifacts.family_shards
        assert "ultimate_controllers" in pub.derived_tables
        assert pub.derived_tables["ultimate_controllers"].assertion_basis == "derived"
        assert pub.derived_tables["ultimate_controllers"].method_version == "alpha-icon@v1"
        assert pub.power_diff is not None and pub.power_diff.latest is not None
        n_p, t_p, shard = remote.ensure_spicyentities_graph_artifacts_cached(
            pub, family_shard="ownership_control", cache_dir=ok_cache
        )
        assert n_p.is_file() and t_p.is_file() and shard == "ownership_control"
        d_p = remote.ensure_spicyentities_derived_table_cached(pub, "ultimate_controllers", cache_dir=ok_cache)
        assert d_p is not None and d_p.is_file()
        pd_doc = remote.fetch_verified_json_artifact(pub.power_diff.latest, label="power_diff")
        assert pd_doc["schema_version"] == "spicyentities.power_diff.v1"
        assert seen and all(ua == remote.USER_AGENT for _, ua in seen)

    # HTTP 302 redirect is refused (follow_redirects=False)
    remote.clear_spicyentities_remote_cache()
    with _serve_root(ok_root, status_override=302) as (redir_origin, _):
        with pytest.raises(remote.SpicyEntitiesUnavailableError, match="HTTP 302"):
            remote.load_spicyentities_publication(pointer_url=f"{redir_origin}/spicyentities/publication.v2.json")

    # Manifest-level fail-closed cases (audience, bool coercion, cross-origin, forbidden table,
    # derived basis, explicit null optional blocks, empty familyShards, unknown graphArtifacts keys,
    # invalid graphArtifacts.active, falsy prev/curr release IDs).
    manifest_cases = [
        (
            "bad-ga-aud",
            lambda d: d["graphArtifacts"].__setitem__("audience", "internal_evidence_only"),
            remote.SpicyEntitiesAudienceError,
        ),
        (
            "bad-ga-unknown-key",
            lambda d: d["graphArtifacts"].__setitem__("unexpectedSection", d["graphArtifacts"]["topology"]),
            remote.SpicyEntitiesIntegrityError,
        ),
        (
            "null-ga-active",
            lambda d: d["graphArtifacts"].__setitem__("active", None),
            remote.SpicyEntitiesIntegrityError,
        ),
        (
            "bad-ga-active-unknown-key",
            lambda d: d["graphArtifacts"].__setitem__(
                "active",
                {
                    "topology": d["graphArtifacts"]["topology"],
                    "nodes": d["graphArtifacts"]["nodes"],
                    "extraKey": True,
                },
            ),
            remote.SpicyEntitiesIntegrityError,
        ),
        (
            "bad-ga-active-aud",
            lambda d: d["graphArtifacts"].__setitem__(
                "active",
                {
                    "audience": "internal_evidence_only",
                    "topology": d["graphArtifacts"]["topology"],
                    "nodes": d["graphArtifacts"]["nodes"],
                },
            ),
            remote.SpicyEntitiesAudienceError,
        ),
        (
            "bad-dt-aud",
            lambda d: d["derivedTables"].__setitem__("audience", "internal_evidence_only"),
            remote.SpicyEntitiesAudienceError,
        ),
        (
            "bad-pd-aud",
            lambda d: d["powerDiff"].__setitem__("audience", "internal_evidence_only"),
            remote.SpicyEntitiesAudienceError,
        ),
        (
            "bad-bool-bytes",
            lambda d: d["graphArtifacts"]["topology"].__setitem__("bytes", True),
            remote.SpicyEntitiesIntegrityError,
        ),
        (
            "bad-bool-rows",
            lambda d: d["derivedTables"]["ultimate_controllers"].__setitem__("rows", False),
            remote.SpicyEntitiesIntegrityError,
        ),
        (
            "bad-origin-pd",
            lambda d: d["powerDiff"]["latest"].__setitem__("url", "https://evil.example/power_diff/x.json"),
            remote.SpicyEntitiesIntegrityError,
        ),
        (
            "bad-dt-basis",
            lambda d: d["derivedTables"]["ultimate_controllers"].__setitem__("assertionBasis", "primary"),
            remote.SpicyEntitiesIntegrityError,
        ),
        (
            "bad-dt-key",
            lambda d: d["derivedTables"].__setitem__("secret_table", d["derivedTables"]["ultimate_controllers"]),
            remote.SpicyEntitiesIntegrityError,
        ),
        (
            "bad-shard-key",
            lambda d: d["graphArtifacts"]["familyShards"].__setitem__("bogus_family", d["graphArtifacts"]["topology"]),
            remote.SpicyEntitiesIntegrityError,
        ),
        (
            "forbidden-tbl",
            lambda d: d["tables"].__setitem__("review_queue", d["tables"]["people"]),
            remote.SpicyEntitiesAudienceError,
        ),
        # P1-3 regressions: explicit null optional blocks, empty familyShards, falsy release IDs
        ("null-ga", lambda d: d.__setitem__("graphArtifacts", None), remote.SpicyEntitiesIntegrityError),
        ("null-dt", lambda d: d.__setitem__("derivedTables", None), remote.SpicyEntitiesIntegrityError),
        ("null-pd", lambda d: d.__setitem__("powerDiff", None), remote.SpicyEntitiesIntegrityError),
        (
            "null-shards",
            lambda d: d["graphArtifacts"].__setitem__("familyShards", None),
            remote.SpicyEntitiesIntegrityError,
        ),
        (
            "empty-shards",
            lambda d: d["graphArtifacts"].__setitem__("familyShards", {}),
            remote.SpicyEntitiesIntegrityError,
        ),
        ("null-pd-latest", lambda d: d["powerDiff"].__setitem__("latest", None), remote.SpicyEntitiesIntegrityError),
        ("null-pd-index", lambda d: d["powerDiff"].__setitem__("index", None), remote.SpicyEntitiesIntegrityError),
        ("null-pd-history", lambda d: d["powerDiff"].__setitem__("history", None), remote.SpicyEntitiesIntegrityError),
        (
            "empty-prev-rel",
            lambda d: d["powerDiff"]["latest"].__setitem__("prevReleaseId", ""),
            remote.SpicyEntitiesIntegrityError,
        ),
        (
            "false-prev-rel",
            lambda d: d["powerDiff"]["latest"].__setitem__("prevReleaseId", False),
            remote.SpicyEntitiesIntegrityError,
        ),
        (
            "zero-curr-rel",
            lambda d: d["powerDiff"]["latest"].__setitem__("currReleaseId", 0),
            remote.SpicyEntitiesIntegrityError,
        ),
        (
            "null-curr-rel",
            lambda d: d["powerDiff"]["latest"].__setitem__("currReleaseId", None),
            remote.SpicyEntitiesIntegrityError,
        ),
    ]
    for name, mutator, exc_type in manifest_cases:
        remote.clear_spicyentities_remote_cache()
        rdir = tmp_path / name
        with _serve_root(rdir) as (origin, _):
            ptr = _build_full_v2(rdir, origin, mutate_doc=mutator)
            with pytest.raises(exc_type):
                remote.load_spicyentities_publication(pointer_url=ptr)

    # Bitmask invariant failures & missing rel_type_vocab on non-empty topology fail closed before promote!
    topo_cases: list[tuple[str, dict[str, Any]]] = [
        ("bit7", {"topo_flags": 128 + 97}),
        ("bad-strict", {"topo_flags": 64}),
        ("missing-vocab", {"omit_topo_vocab": True}),
    ]
    for label, topo_kwargs in topo_cases:
        remote.clear_spicyentities_remote_cache()
        rdir = tmp_path / f"topo-{label}"
        cdir = tmp_path / f"topo-cache-{label}"
        with _serve_root(rdir) as (origin, _):
            ptr = _build_full_v2(rdir, origin, **topo_kwargs)
            pub = remote.load_spicyentities_publication(pointer_url=ptr)
            with pytest.raises(remote.SpicyEntitiesIntegrityError, match="graph_topology"):
                remote.ensure_spicyentities_graph_artifacts_cached(pub, cache_dir=cdir)
            assert not list(cdir.rglob("graph_topology-*.parquet"))

    # derived_ultimate_controllers Parquet invariant failures (including P1-1 [NULL] list elements & bad IDs)!
    duc_cases: list[tuple[str, dict[str, Any], type[Exception]]] = [
        ("non-derived", {"duc_basis": "primary"}, remote.SpicyEntitiesIntegrityError),
        ("non-pub", {"duc_audience": "internal_evidence_only"}, remote.SpicyEntitiesAudienceError),
        ("self-ctrl", {"duc_self_controller": True}, remote.SpicyEntitiesIntegrityError),
        ("empty-keys", {"duc_empty_keys": True}, remote.SpicyEntitiesIntegrityError),
        ("null-subject", {"duc_subject_sql": "NULL::VARCHAR"}, remote.SpicyEntitiesIntegrityError),
        ("bad-subject", {"duc_subject_sql": "'invalid_id'::VARCHAR"}, remote.SpicyEntitiesIntegrityError),
        ("bad-uc-id", {"duc_uc_sql": "'not_an_entity'::VARCHAR"}, remote.SpicyEntitiesIntegrityError),
        ("null-conduit-el", {"duc_conduits_sql": "[NULL]::VARCHAR[]"}, remote.SpicyEntitiesIntegrityError),
        ("bad-conduit-el", {"duc_conduits_sql": "['bad_conduit']::VARCHAR[]"}, remote.SpicyEntitiesIntegrityError),
        ("null-supp-el", {"duc_supp_sql": "[NULL]::VARCHAR[]"}, remote.SpicyEntitiesIntegrityError),
        ("blank-supp-el", {"duc_supp_sql": "['   ']::VARCHAR[]"}, remote.SpicyEntitiesIntegrityError),
    ]
    for label, kwargs, exc_type in duc_cases:
        remote.clear_spicyentities_remote_cache()
        rdir = tmp_path / f"duc-{label}"
        cdir = tmp_path / f"duc-cache-{label}"
        with _serve_root(rdir) as (origin, _):
            ptr = _build_full_v2(rdir, origin, **kwargs)
            pub = remote.load_spicyentities_publication(pointer_url=ptr)
            with pytest.raises(exc_type, match="derived_ultimate_controllers"):
                remote.ensure_spicyentities_derived_table_cached(pub, "ultimate_controllers", cache_dir=cdir)
            assert not list(cdir.rglob("derived_ultimate_controllers-*.parquet"))


def test_publication_v2_six_families_and_graph_artifacts_active_schema(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """Verify 6-family publication.v2.json (with grants_payments) + graphArtifacts.active without redundant node column."""
    import json

    from spicy_regs import spicyentities_remote_client as remote
    from tests.test_relationships_and_witness_profiles_mcp import _serve_root

    monkeypatch.setenv("SPICYENTITIES_ALLOW_LOOPBACK_HTTP", "1")
    assert set(remote.VALID_RELATIONSHIP_FAMILIES) == {
        "lobbying_fara",
        "boards_leadership",
        "ownership_control",
        "grants_payments",
        "sanctions_exclusions",
        "revolving_door_hearings",
    }

    remote.clear_spicyentities_remote_cache()
    root = tmp_path / "v73-active"
    cache_dir = tmp_path / "v73-active-cache"
    with _serve_root(root) as (origin, _):
        _write_remote_v2_publication(root, base_url=origin)
        se_root = root / "spicyentities"
        pub_path = se_root / "publication.v2.json"
        doc = json.loads(pub_path.read_text(encoding="utf-8"))
        prefix = doc["prefix"]
        rel_dir = se_root / prefix
        pub_base = doc["baseUrl"]

        nodes_path = rel_dir / "graph_nodes.parquet"
        active_nodes_path = rel_dir / "graph_nodes_active.parquet"
        topo_path = rel_dir / "graph_topology.parquet"
        active_topo_path = rel_dir / "graph_topology_active.parquet"
        grants_shard_path = rel_dir / "graph_topology_grants_payments.parquet"
        vocab_json = json.dumps(["granted_to"])

        with duckdb.connect() as con:
            # Full v72-style nodes WITH `node` and WITHOUT `hub_class`
            con.execute(
                f"""
                COPY (
                    SELECT * FROM (VALUES
                        (0::INT, 'organization:org:dddd4444dddd4444'::VARCHAR, 'org:dddd4444dddd4444'::VARCHAR,
                         1::TINYINT, 0::INT, 1::INT, 0::INT, 1::INT, 1::INT, 'Foundation Grantor'::VARCHAR),
                        (1::INT, 'organization:org:cccc3333cccc3333'::VARCHAR, 'org:cccc3333cccc3333'::VARCHAR,
                         1::TINYINT, 1::INT, 0::INT, 1::INT, 1::INT, 1::INT, 'Grantee Institute'::VARCHAR)
                    ) AS t(node_idx, node, entity_id, entity_kind, out_offset, out_degree,
                           in_degree, link_degree, strict_degree, canonical_name)
                ) TO '{nodes_path}' (FORMAT PARQUET)
                """
            )
            # Active v73-style nodes WITHOUT redundant `node` column and WITH locked HUB_CLASSES `hub_class` column
            con.execute(
                f"""
                COPY (
                    SELECT * FROM (VALUES
                        (0::INT, 'org:dddd4444dddd4444'::VARCHAR, 1::TINYINT,
                         1::INT, 1::INT, 'Foundation Grantor'::VARCHAR, 'none'::VARCHAR),
                        (1::INT, 'org:cccc3333cccc3333'::VARCHAR, 1::TINYINT,
                         1::INT, 1::INT, 'Grantee Institute'::VARCHAR, 'daf_conduit'::VARCHAR)
                    ) AS t(node_idx, entity_id, entity_kind, link_degree, strict_degree, canonical_name, hub_class)
                ) TO '{active_nodes_path}' (FORMAT PARQUET)
                """
            )
            for out_p in (topo_path, active_topo_path, grants_shard_path):
                con.execute(
                    f"""
                    COPY (
                        SELECT 0::INT AS edge_idx, 0::INT AS src_idx, 1::INT AS dst_idx,
                               0::SMALLINT AS rel_type_id, 97::UTINYINT AS flags,
                               DATE '2025-01-01' AS valid_from, NULL::DATE AS valid_through,
                               1::INT AS episode_count
                    ) TO '{out_p}' (
                        FORMAT PARQUET,
                        KV_METADATA {{'spicyentities.rel_type_vocab': '{vocab_json}'}}
                    )
                    """
                )

        def _pin(fpath: Path, rel: str, rows: int) -> dict[str, Any]:
            raw = fpath.read_bytes()
            return {
                "path": rel,
                "url": f"{pub_base}/{rel}",
                "sha256": sha256(raw).hexdigest(),
                "bytes": len(raw),
                "rows": rows,
            }

        doc["graphArtifacts"] = {
            "audience": "publishable",
            "topology": _pin(topo_path, f"{prefix}/graph_topology.parquet", 1),
            "nodes": _pin(nodes_path, f"{prefix}/graph_nodes.parquet", 2),
            "familyShards": {
                "grants_payments": _pin(grants_shard_path, f"{prefix}/graph_topology_grants_payments.parquet", 1),
            },
            "active": {
                "topology": _pin(active_topo_path, f"{prefix}/graph_topology_active.parquet", 1),
                "nodes": _pin(active_nodes_path, f"{prefix}/graph_nodes_active.parquet", 2),
            },
        }
        pub_path.write_bytes(json.dumps(doc, indent=2).encode("utf-8"))

        pub = remote.load_spicyentities_publication(pointer_url=f"{pub_base}/publication.v2.json")
        assert pub.graph_artifacts is not None
        assert "grants_payments" in pub.graph_artifacts.family_shards
        assert pub.graph_artifacts.active is not None
        assert pub.graph_artifacts.active.nodes.path.endswith("graph_nodes_active.parquet")
        assert pub.graph_artifacts.active.topology.path.endswith("graph_topology_active.parquet")

        # Caching active subgraph verifies graph_nodes_active.parquet (no `node` column, with `hub_class`)
        an_path, at_path, shard = remote.ensure_spicyentities_graph_artifacts_cached(
            pub, prefer_active=True, cache_dir=cache_dir
        )
        assert shard == "active" and an_path.is_file() and at_path.is_file()

        # Caching grants_payments family shard works cleanly
        fn_path, ft_path, fshard = remote.ensure_spicyentities_graph_artifacts_cached(
            pub, family_shard="grants_payments", cache_dir=cache_dir
        )
        assert fshard == "grants_payments" and fn_path.is_file() and ft_path.is_file()
