"""Tests for CMS PECOS ownership transforms, pipeline, quarantine, privacy wall, and fragment."""

from __future__ import annotations

import csv
import hashlib
import io
import json
import zipfile
from datetime import date
from decimal import Decimal
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from tests.private_evidence import assert_private_originals
from spicy_regs.pipelines import cms_ownership as pipeline
from spicy_regs.transforms import build_cms_ownership as transform

NOW = "2026-12-23T12:00:00+00:00"
REPO_ROOT = Path(__file__).resolve().parents[1]
FRAGMENT_PATH = REPO_ROOT / "fragments" / "stream_3a_meta.json"


def _csv_bytes(rows: list[dict[str, str]]) -> bytes:
    buf = io.StringIO(newline="")
    writer = csv.DictWriter(buf, fieldnames=list(rows[0]))
    writer.writeheader()
    writer.writerows(rows)
    return buf.getvalue().encode("utf-8")


def _pecos_fixture(
    tmp_path: Path,
    *,
    slug: str,
    series_title: str,
    series_uuid: str,
    dataset_uuid: str,
    rows: list[dict[str, str]],
) -> pipeline.PecosDatasetInput:
    from spicy_docs.sources.cms import API, CATALOG_URL
    from spicy_docs.sources.cms_ownership import ownership_scope
    from spicy_docs.transport.captured import CapturedBodyResponse

    csv_url = f"https://data.cms.gov/sites/default/files/2026-11/{dataset_uuid}/{slug}.csv"
    api_url = f"{API}{dataset_uuid}/data"
    catalog_doc = {
        "conformsTo": {
            "@type": "Standard",
            "title": "DCAT-US 3.0",
            "identifier": "https://resources.data.gov/dcat-us/3.0.0",
        },
        "datasetSeries": [
            {
                "@id": f"{API}{series_uuid}/data",
                "title": series_title,
                "last": {"@id": f"{API}{dataset_uuid}/data-viewer"},
            }
        ],
        "dataset": [
            {
                "@id": f"{API}{dataset_uuid}/data-viewer",
                "title": f"{series_title} : 2026-11-01",
                "inSeries": [{"@id": f"{API}{series_uuid}/data"}],
                "modified": "2026-11-24",
                "temporal": [{"@type": "PeriodOfTime", "startDate": "2026-11-01", "endDate": "2026-11-30"}],
                "distribution": [
                    {"format": "API", "description": "versioned", "accessURL": api_url},
                    {"format": "CSV", "downloadURL": csv_url},
                ],
            }
        ],
    }

    def _cap(url: str, payload: dict) -> CapturedBodyResponse:
        return CapturedBodyResponse(url, url, 200, "application/json", NOW, json.dumps(payload).encode())

    cat_cap = _cap(CATALOG_URL, catalog_doc)
    stats_cap = _cap(api_url + "/stats", {"found_rows": len(rows), "total_rows": len(rows)})
    body = _csv_bytes(rows)
    csv_path = tmp_path / f"{slug}.csv"
    csv_path.write_bytes(body)
    scope = ownership_scope(
        cat_cap,
        stats_cap,
        {
            "request_url": csv_url,
            "response_sha256": "sha256:" + hashlib.sha256(body).hexdigest(),
            "byte_size": len(body),
            "observed_at": NOW,
        },
        series_title=series_title,
    )
    return pipeline.PecosDatasetInput(scope=scope, catalog=cat_cap, stats=stats_cap, csv_path=csv_path)


def test_full_cms_ownership_pipeline_privacy_zero_padding_and_quarantine(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from spicy_docs.sources.cms_ownership import ma_plan_scope

    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(tmp_path / "raw"))

    # 1) Enrollments: HHA leading-zero CCN/ZIP5, stripped PAC ID left-padded to 10 digits,
    #    plus malformed all-zero PAC quarantined cleanly!
    enr_input = _pecos_fixture(
        tmp_path,
        slug="snf_enrollments",
        series_title="Skilled Nursing Facility Enrollments",
        series_uuid="5f2c306f-3b1c-42cd-b037-187b2ce22126",
        dataset_uuid="92a8ea7b-7007-451a-90a3-7215c49345e0",
        rows=[
            {
                "ENROLLMENT ID": "O20040331000451",
                "ASSOCIATE ID": "42198374",  # stripped leading zeros -> 0042198374!
                "CCN": "077229",  # leading zero preserved!
                "NPI": "0123456789",  # leading zero preserved!
                "MULTIPLE NPI FLAG": "N",
                "ORGANIZATION NAME": "COVENANT CARE VEGAS, INC.",
                "DOING BUSINESS AS NAME": "SILVER HILLS HEALTH CARE CENTER",
                "INCORPORATION DATE": "09/01/1998",
                "INCORPORATION STATE": "nv",
                "PROPRIETARY NONPROFIT": "P",
                "CITY": "NAUGATUCK",
                "STATE": "ct",
                "ZIP CODE": "067704111",
            },
            {
                "ENROLLMENT ID": "O20040331000999",
                "ASSOCIATE ID": "0000000000",  # all-zero -> quarantined!
                "CCN": "295066",
                "NPI": "1548300262",
                "MULTIPLE NPI FLAG": "N",
                "ORGANIZATION NAME": "BAD ZERO PAC FACILITY",
                "DOING BUSINESS AS NAME": "",
                "INCORPORATION DATE": "",
                "INCORPORATION STATE": "",
                "PROPRIETARY NONPROFIT": "P",
                "CITY": "RENO",
                "STATE": "NV",
                "ZIP CODE": "89501",
            },
        ],
    )

    # 2) Owners: org owner with PE/Holding flags & 100% + blank percentage (NULL, never 0.0!)
    #    + individual owner TYPE - OWNER = 'I' whose name/address MUST be withheld!
    #    + CHOW-owner with absent PE/REIT columns + >10-digit garbage PAC quarantined!
    owner_input = _pecos_fixture(
        tmp_path,
        slug="snf_owners",
        series_title="Skilled Nursing Facility All Owners",
        series_uuid="afe44b85-cc6d-40d7-b5df-00ae8910d1d2",
        dataset_uuid="e910a8eb-3e63-49a3-9586-2c82ee51a2ab",
        rows=[
            {
                "ENROLLMENT ID": "O20040331000451",
                "ASSOCIATE ID": "42198374",
                "ORGANIZATION NAME": "COVENANT CARE VEGAS, INC.",
                "ASSOCIATE ID - OWNER": "143493197",  # -> 0143493197
                "TYPE - OWNER": "O",
                "ROLE CODE - OWNER": "34",
                "ROLE TEXT - OWNER": "5% OR GREATER DIRECT OWNERSHIP INTEREST",
                "ASSOCIATION DATE - OWNER": "08/01/2025",
                "FIRST NAME - OWNER": "",
                "MIDDLE NAME - OWNER": "",
                "LAST NAME - OWNER": "",
                "TITLE - OWNER": "",
                "ORGANIZATION NAME - OWNER": "SUMMIT HEALTHCARE PE HOLDINGS LLC",
                "PERCENTAGE OWNERSHIP": "75.5",
                "PRIVATE EQUITY COMPANY - OWNER": "Y",
                "REIT - OWNER": "N",
                "HOLDING COMPANY - OWNER": "Y",
                "INVESTMENT FIRM - OWNER": "Y",
                "MANAGEMENT SERVICES COMPANY - OWNER": "N",
                "FOR PROFIT - OWNER": "Y",
                "NON PROFIT - OWNER": "N",
                "CHAIN HOME OFFICE - OWNER": "N",
                "CITY - OWNER": "BOSTON",
                "STATE - OWNER": "MA",
                "ZIP CODE - OWNER": "021101234",
            },
            {
                "ENROLLMENT ID": "O20040331000451",
                "ASSOCIATE ID": "42198374",
                "ORGANIZATION NAME": "COVENANT CARE VEGAS, INC.",
                "ASSOCIATE ID - OWNER": "446168215",  # -> 0446168215
                "TYPE - OWNER": "O",
                "ROLE CODE - OWNER": "43",
                "ROLE TEXT - OWNER": "OPERATIONAL/MANAGERIAL CONTROL",
                "ASSOCIATION DATE - OWNER": "08/01/2025",
                "FIRST NAME - OWNER": "",
                "MIDDLE NAME - OWNER": "",
                "LAST NAME - OWNER": "",
                "TITLE - OWNER": "",
                "ORGANIZATION NAME - OWNER": "CARECENTER MANAGEMENT CO LLC",
                "PERCENTAGE OWNERSHIP": "",  # blank MUST remain None, never 0.0!
                "PRIVATE EQUITY COMPANY - OWNER": "",
                "REIT - OWNER": "Y",
                "HOLDING COMPANY - OWNER": "N",
                "INVESTMENT FIRM - OWNER": "N",
                "MANAGEMENT SERVICES COMPANY - OWNER": "Y",
                "FOR PROFIT - OWNER": "",
                "NON PROFIT - OWNER": "",
                "CHAIN HOME OFFICE - OWNER": "Y",
                "CITY - OWNER": "HARTFORD",
                "STATE - OWNER": "CT",
                "ZIP CODE - OWNER": "06103",
            },
            {
                # Individual owner: personal name & address MUST NEVER leak into public columns!
                "ENROLLMENT ID": "O20040331000451",
                "ASSOCIATE ID": "42198374",
                "ORGANIZATION NAME": "COVENANT CARE VEGAS, INC.",
                "ASSOCIATE ID - OWNER": "42",
                "TYPE - OWNER": "I",
                "ROLE CODE - OWNER": "40",
                "ROLE TEXT - OWNER": "CORPORATE OFFICER",
                "ASSOCIATION DATE - OWNER": "02/27/2020",
                "FIRST NAME - OWNER": "ALICE",
                "MIDDLE NAME - OWNER": "M",
                "LAST NAME - OWNER": "PRIVATEPERSON",
                "TITLE - OWNER": "CEO",
                "ORGANIZATION NAME - OWNER": "SHOULD BE WIPED",
                "PERCENTAGE OWNERSHIP": "24.5",
                "PRIVATE EQUITY COMPANY - OWNER": "",
                "REIT - OWNER": "",
                "HOLDING COMPANY - OWNER": "",
                "INVESTMENT FIRM - OWNER": "",
                "MANAGEMENT SERVICES COMPANY - OWNER": "",
                "FOR PROFIT - OWNER": "",
                "NON PROFIT - OWNER": "",
                "CHAIN HOME OFFICE - OWNER": "",
                "CITY - OWNER": "SECRET TOWN",
                "STATE - OWNER": "NV",
                "ZIP CODE - OWNER": "89101",
            },
            {
                # Garbage >10-digit owner PAC -> quarantined!
                "ENROLLMENT ID": "O20040331000451",
                "ASSOCIATE ID": "42198374",
                "ORGANIZATION NAME": "COVENANT CARE VEGAS, INC.",
                "ASSOCIATE ID - OWNER": "123456789012",
                "TYPE - OWNER": "O",
                "ROLE CODE - OWNER": "34",
                "ROLE TEXT - OWNER": "5% OR GREATER DIRECT OWNERSHIP INTEREST",
                "ASSOCIATION DATE - OWNER": "",
                "FIRST NAME - OWNER": "",
                "MIDDLE NAME - OWNER": "",
                "LAST NAME - OWNER": "",
                "TITLE - OWNER": "",
                "ORGANIZATION NAME - OWNER": "BAD PAC OWNER LLC",
                "PERCENTAGE OWNERSHIP": "10",
                "PRIVATE EQUITY COMPANY - OWNER": "",
                "REIT - OWNER": "",
                "HOLDING COMPANY - OWNER": "",
                "INVESTMENT FIRM - OWNER": "",
                "MANAGEMENT SERVICES COMPANY - OWNER": "",
                "FOR PROFIT - OWNER": "",
                "NON PROFIT - OWNER": "",
                "CHAIN HOME OFFICE - OWNER": "",
                "CITY - OWNER": "",
                "STATE - OWNER": "",
                "ZIP CODE - OWNER": "",
            },
        ],
    )

    # 3) CHOW: shared CCN 295066 across distinct seller/buyer PAC IDs
    chow_input = _pecos_fixture(
        tmp_path,
        slug="snf_chow",
        series_title="Skilled Nursing Facility Change of Ownership",
        series_uuid="f557a6ed-95b3-4a22-8433-4175db2dec1c",
        dataset_uuid="e3143536-7a28-41b3-8e29-f3b56047e3cd",
        rows=[
            {
                "ENROLLMENT ID - BUYER": "O20040331000451",
                "CCN - BUYER": "295066",
                "NPI - BUYER": "1548300262",
                "ASSOCIATE ID - BUYER": "9537151691",
                "ORGANIZATION NAME - BUYER": "COVENANT CARE VEGAS, INC.",
                "CHOW TYPE CODE": "CH",
                "CHOW TYPE TEXT": "CHANGE OF OWNERSHIP",
                "EFFECTIVE DATE": "08/01/2025",
                "ENROLLMENT ID - SELLER": "O20260120003406",
                "CCN - SELLER": "295066",
                "NPI - SELLER": "1730990367",
                "ASSOCIATE ID - SELLER": "840777934",  # -> 0840777934
                "ORGANIZATION NAME - SELLER": "LAS VEGAS HILLS HEALTHCARE LLC",
            }
        ],
    )

    # 4) MA Plan Parents inside a ZIP archive (with 1 invalid contract ID quarantined)
    ma_csv = _csv_bytes(
        [
            {
                "Contract Number": "H0028",
                "Organization Type": "Local CCP",
                "Plan Type": "HMO/HMOPOS",
                "Organization Name": "CHA HMO, INC.",
                "Parent Organization": "Humana Inc.",
            },
            {
                "Contract Number": "BAD99",
                "Organization Type": "Local CCP",
                "Plan Type": "HMO",
                "Organization Name": "INVALID PLAN",
                "Parent Organization": "INVALID PARENT",
            },
        ]
    )
    ma_zip_path = tmp_path / "cpsc_2026_11.zip"
    with zipfile.ZipFile(ma_zip_path, "w") as zf:
        zf.writestr("CPSC_Contract_Info_2026_11.csv", ma_csv)
    ma_bytes = ma_zip_path.read_bytes()
    ma_input = pipeline.MaPlanInput(
        scope=ma_plan_scope(
            {
                "request_url": "https://www.cms.gov/files/zip/cpsc-2026-11.zip",
                "response_sha256": "sha256:" + hashlib.sha256(ma_bytes).hexdigest(),
                "byte_size": len(ma_bytes),
                "observed_at": NOW,
            },
            plan_year=2026,
            release_date="2026-11-01",
            member_name="CPSC_Contract_Info_2026_11.csv",
        ),
        file_path=ma_zip_path,
    )

    out_dir = tmp_path / "build"
    artifact, evidence_dir, quarantine = pipeline.build(
        [enr_input, owner_input, chow_input],
        [ma_input],
        out_dir,
    )
    assert_private_originals(evidence_dir)
    assert artifact.pin.artifact_digest and evidence_dir.exists()
    assert quarantine.as_dict() == {
        "enrollment_invalid_pac_id": 1,
        "ma_invalid_contract_id": 1,
        "owner_invalid_owner_pac_id": 1,
    }

    gen_dir = out_dir / "generation"
    enr_rows = pq.read_table(gen_dir / transform.OUTPUT_ENROLLMENTS).to_pylist()
    assert len(enr_rows) == 1
    assert enr_rows[0]["pac_id"] == "0042198374"
    assert enr_rows[0]["ccn"] == "077229"
    assert enr_rows[0]["npi"] == "0123456789"
    assert enr_rows[0]["zip5"] == "06770"
    assert enr_rows[0]["incorporation_date"] == date(1998, 9, 1)
    assert json.loads(enr_rows[0]["source_locator_json"])["raw_pac_id"] == "42198374"

    owner_rows = pq.read_table(gen_dir / transform.OUTPUT_OWNERS).to_pylist()
    assert len(owner_rows) == 3
    by_owner = {r["owner_pac_id"]: r for r in owner_rows}

    pe_row = by_owner["0143493197"]
    assert pe_row["enrollee_pac_id"] == "0042198374"
    assert pe_row["enrollee_org_name"] == "COVENANT CARE VEGAS, INC."
    assert pe_row["enrollee_ccn"] == "077229"
    assert pe_row["enrollee_npi"] == "0123456789"
    assert pe_row["percentage_ownership"] == Decimal("75.50")
    assert pe_row["is_private_equity"] is True
    assert pe_row["is_reit"] is False
    assert pe_row["is_holding_company"] is True
    assert pe_row["is_investment_firm"] is True
    assert pe_row["owner_zip5"] == "02110"
    assert pe_row["privacy_segregation"] == "public_org"
    assert pe_row["dataset_kind"] == "owner"

    mgmt_row = by_owner["0446168215"]
    assert mgmt_row["percentage_ownership"] is None  # NEVER coerced to 0.0!
    assert mgmt_row["is_private_equity"] is None
    assert mgmt_row["is_reit"] is True
    assert mgmt_row["is_management_services_co"] is True
    assert mgmt_row["is_chain_home_office"] is True

    assert transform.OWNERS_SCHEMA.field("owner_pac_id").nullable
    assert json.loads(pe_row["source_locator_json"])["raw_owner_pac_id"] == pe_row["owner_pac_id"].lstrip("0")
    ind_row = next(row for row in owner_rows if row["type_owner"] == "I")
    assert ind_row["owner_pac_id"] is None
    assert json.loads(ind_row["source_locator_json"])["raw_owner_pac_id"] is None
    assert ind_row["owner_org_name"] is None
    assert ind_row["owner_city"] is None
    assert ind_row["owner_state"] is None
    assert ind_row["owner_zip5"] is None
    assert ind_row["privacy_segregation"] == "individual_owner_withheld"
    # Verify ZERO individual PII leaked anywhere across the owners Parquet table!
    serialized_owners = json.dumps(owner_rows, default=str)
    for forbidden in ("ALICE", "PRIVATEPERSON", "SECRET TOWN", "SHOULD BE WIPED"):
        assert forbidden not in serialized_owners

    chow_rows = pq.read_table(gen_dir / transform.OUTPUT_CHOWS).to_pylist()
    assert len(chow_rows) == 1
    assert chow_rows[0]["ccn"] == "295066"
    assert chow_rows[0]["seller_ccn"] == "295066"
    assert chow_rows[0]["buyer_ccn"] == "295066"
    assert chow_rows[0]["seller_pac_id"] == "0840777934"
    assert chow_rows[0]["buyer_pac_id"] == "9537151691"
    assert chow_rows[0]["effective_date"] == date(2025, 8, 1)

    ma_rows = pq.read_table(gen_dir / transform.OUTPUT_MA_PARENTS).to_pylist()
    assert len(ma_rows) == 1
    assert ma_rows[0]["contract_id"] == "H0028"
    assert ma_rows[0]["plan_year"] == 2026
    assert ma_rows[0]["legal_entity_name"] == "CHA HMO, INC."
    assert ma_rows[0]["parent_organization_name"] == "Humana Inc."


@pytest.mark.parametrize(
    ("kind", "owner_type", "org", "role", "first"),
    [
        ("owner", "I", "PRIVATE", "OFFICER", "PRIVATE"),
        ("owner", "O", "   ", "ADP OF THE SNF", "PRIVATE"),
        ("chow_owner", "O", None, "MANAGER", ""),
        ("owner", "O", "", "ADP OF THE SNF", ""),
    ],
)
def test_withheld_owner_has_no_identifiers_or_location(tmp_path, kind, owner_type, org, role, first):
    raw = {
        "ENROLLMENT ID": "test-enrollment",
        "ASSOCIATE ID": "1",
        "ASSOCIATE ID - OWNER": "87654321",
        "TYPE - OWNER": owner_type,
        "ORGANIZATION NAME - OWNER": org,
        "FIRST NAME - OWNER": first,
        "ROLE TEXT - OWNER": role,
        "CITY - OWNER": "PRIVATE CITY",
        "STATE - OWNER": "XX",
        "ZIP CODE - OWNER": "99999",
    }
    record = {
        "raw": raw,
        "selection": {"dataset_id": "fixture", "release_date": "2026-11-01"},
        "dataset_kind": kind,
        "provider_type": "snf",
        "source_locator": {"ordinal": 1},
    }
    records = [record, {**record, "source_locator": {"ordinal": 2}}]
    rows = pq.read_table(transform.build_cms_owners(records, tmp_path)).to_pylist()
    assert len(rows) == 2
    assert rows[0] == transform.normalize_owner_record(record)
    assert rows[0]["ownership_record_id"] != rows[1]["ownership_record_id"]
    for row in rows:
        assert row["privacy_segregation"] == "individual_owner_withheld"
        assert row["type_owner"] == owner_type and row["owner_role_text"] == role
        assert all(
            row[k] is None for k in ("owner_pac_id", "owner_org_name", "owner_city", "owner_state", "owner_zip5")
        )
        locator = json.loads(row["source_locator_json"])
        assert locator["raw_owner_pac_id"] is None and locator["raw_enrollee_pac_id"] == "1"
        assert "87654321" not in str(row) and "PRIVATE" not in str(row)

    # Disclosure decisions must not change an existing ownership record's key.
    expected_id = transform._digest_id(["fixture", 1, "test-enrollment", "0000000001", "0087654321", owner_type, None])
    assert rows[0]["ownership_record_id"] == expected_id


def test_named_snf_disclosable_party_is_public():
    record = {
        "raw": {
            "ENROLLMENT ID": "example",
            "ASSOCIATE ID": "1",
            "ASSOCIATE ID - OWNER": "2",
            "TYPE - OWNER": "O",
            "ROLE TEXT - OWNER": "ADP OF THE SNF",
            "ORGANIZATION NAME - OWNER": "Example LLC",
            "CITY - OWNER": "Example",
        },
        "selection": {"dataset_id": "fixture", "release_date": "2026-11-01"},
        "dataset_kind": "owner",
        "provider_type": "snf",
        "source_locator": {"ordinal": 1},
    }
    named = transform.normalize_owner_record(record)
    assert named is not None and named["privacy_segregation"] == "public_org"
    assert named["owner_pac_id"] == "0000000002" and named["owner_city"] == "Example"


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("1800-01-01", None),
        ("12/31/1899", None),
        ("01/01/1900", date(1900, 1, 1)),
        ("", None),
    ],
)
def test_enrollment_incorporation_date(value, expected):
    row = transform.normalize_enrollment_record(
        {
            "raw": {
                "ENROLLMENT ID": "example",
                "ASSOCIATE ID": "1",
                "ORGANIZATION NAME": "Example",
                "INCORPORATION DATE": value,
            },
            "selection": {"release_date": "2026-11-01"},
            "provider_type": "snf",
            "source_locator": {"ordinal": 0},
        }
    )
    assert row is not None and row["incorporation_date"] == expected
    locator = json.loads(row["source_locator_json"])
    assert locator.get("raw_incorporation_date") == (value if value and expected is None else None)


def test_source_filed_chow_with_equal_pac_ids_preserves_both_parties():
    row = transform.normalize_chow_record(
        {
            "raw": {
                "ASSOCIATE ID - SELLER": "42",
                "ASSOCIATE ID - BUYER": "42",
                "ORGANIZATION NAME - SELLER": "Example",
                "ORGANIZATION NAME - BUYER": "Example",
                "NPI - SELLER": "1111111111",
                "NPI - BUYER": "2222222222",
                "CHOW TYPE CODE": "AM",
                "EFFECTIVE DATE": "2025-03-01",
            },
            "selection": {"dataset_id": "fixture", "release_date": "2026-11-01"},
            "provider_type": "hospital",
            "source_locator": {"ordinal": 1},
        }
    )
    assert row is not None and row["chow_type"] == "AM"
    assert row["seller_pac_id"] == row["buyer_pac_id"] == "0000000042"
    assert (row["seller_npi"], row["buyer_npi"]) == ("1111111111", "2222222222")
    locator = json.loads(row["source_locator_json"])
    assert locator["raw_seller_pac_id"] == locator["raw_buyer_pac_id"] == "42"


def test_unknown_type_owner_fails_closed() -> None:
    bad_record = {
        "raw": {
            "ENROLLMENT ID": "O20040331000451",
            "ASSOCIATE ID": "1254236839",
            "ASSOCIATE ID - OWNER": "0143493197",
            "TYPE - OWNER": "X",
            "ROLE CODE - OWNER": "34",
            "ROLE TEXT - OWNER": "5% OR GREATER DIRECT OWNERSHIP INTEREST",
            "ASSOCIATION DATE - OWNER": "",
            "ORGANIZATION NAME - OWNER": "MYSTERY",
            "PERCENTAGE OWNERSHIP": "",
            "CITY - OWNER": "",
            "STATE - OWNER": "",
            "ZIP CODE - OWNER": "",
        },
        "selection": {"dataset_id": "ds-1", "release_date": "2026-11-01"},
        "dataset_kind": "owner",
        "provider_type": "hospital",
        "source_locator": {"ordinal": 0},
    }
    with pytest.raises(ValueError, match="Unknown CMS TYPE - OWNER"):
        transform.normalize_owner_record(bad_record)


def test_chow_owner_optional_flags_and_atomic_failure_preserves_prior(tmp_path: Path) -> None:
    """CHOW-Owner CSVs omit PE/REIT/chain columns -> normalized cleanly as None; errors preserve prior table."""
    chow_owner_record = {
        "raw": {
            "ENROLLMENT ID": "O20020815000002",
            "ASSOCIATE ID": "840107850",
            "ORGANIZATION NAME": "HICKORY CREEK HEALTHCARE FOUNDATION INC",
            "ASSOCIATE ID - OWNER": "143493197",
            "TYPE - OWNER": "O",
            "ROLE CODE - OWNER": "34",
            "ROLE TEXT - OWNER": "5% OR GREATER DIRECT OWNERSHIP INTEREST",
            "ASSOCIATION DATE - OWNER": "08/01/2002",
            "ORGANIZATION NAME - OWNER": "HICKORY HOLDINGS INC",
            "PERCENTAGE OWNERSHIP": "100",
            "HOLDING COMPANY - OWNER": "Y",
            "FOR PROFIT - OWNER": "N",
            "NON PROFIT - OWNER": "Y",
            "CITY - OWNER": "ATLANTA",
            "STATE - OWNER": "GA",
            "ZIP CODE - OWNER": "303424761",
        },
        "selection": {"dataset_id": "ds-chow-own", "release_date": "2026-09-01"},
        "dataset_kind": "chow_owner",
        "provider_type": "snf",
        "source_locator": {"ordinal": 0},
    }
    row = transform.normalize_owner_record(chow_owner_record)
    assert row is not None
    assert row["dataset_kind"] == "chow_owner"
    assert row["enrollee_pac_id"] == "0840107850"
    assert row["enrollee_org_name"] == "HICKORY CREEK HEALTHCARE FOUNDATION INC"
    assert row["owner_pac_id"] == "0143493197"
    assert row["is_holding_company"] is True
    assert row["is_nonprofit"] is True
    assert row["is_private_equity"] is None
    assert row["is_reit"] is None
    assert row["is_chain_home_office"] is None

    bad_kind = {**chow_owner_record, "dataset_kind": "mystery_kind"}
    with pytest.raises(ValueError, match="Unknown CMS ownership dataset_kind: 'mystery_kind'"):
        transform.normalize_owner_record(bad_kind)

    bad_sel_kind = {
        **chow_owner_record,
        "dataset_kind": None,
        "selection": {"dataset_id": "ds-bad", "release_date": "2026-09-01", "dataset_kind": "bad_sel"},
    }
    with pytest.raises(ValueError, match="Unknown CMS ownership dataset_kind: 'bad_sel'"):
        transform.normalize_owner_record(bad_sel_kind)

    conflicting_kind = {
        **chow_owner_record,
        "dataset_kind": "chow_owner",
        "selection": {"dataset_id": "ds-conflict", "release_date": "2026-09-01", "dataset_kind": "owner"},
    }
    with pytest.raises(ValueError, match="Conflicting CMS ownership dataset_kind"):
        transform.normalize_owner_record(conflicting_kind)

    owner_copy = {
        **chow_owner_record,
        "selection": {"dataset_id": "ds-own", "release_date": "2026-11-01"},
        "dataset_kind": "owner",
    }
    mixed_path = transform.build_cms_owners([owner_copy, chow_owner_record], tmp_path / "mixed")
    mixed_rows = pq.read_table(mixed_path).to_pylist()
    assert [r["dataset_kind"] for r in mixed_rows] == ["owner", "chow_owner"]
    assert all(r["dataset_kind"] == json.loads(r["source_locator_json"])["dataset_kind"] for r in mixed_rows)

    # Atomic refusal preserves prior Parquet bytes untouched.
    prior = tmp_path / transform.OUTPUT_OWNERS
    prior.write_bytes(b"prior-owners")
    bad = dict(chow_owner_record)
    bad["raw"] = {**chow_owner_record["raw"], "TYPE - OWNER": "Z"}
    with pytest.raises(ValueError, match="Unknown CMS TYPE - OWNER"):
        transform.build_cms_owners([chow_owner_record, bad], tmp_path)
    assert prior.read_bytes() == b"prior-owners"


def test_enrollment_lookup_disambiguates_same_id_across_provider_types(tmp_path: Path) -> None:
    """Identical enrollment_id across distinct provider_types never cross-contaminates CCN/NPI."""
    shared_id = "O20050101000001"
    enr_records = [
        {
            "raw": {
                "ENROLLMENT ID": shared_id,
                "ASSOCIATE ID": "1000000001",
                "CCN": "110001",
                "NPI": "1111111111",
                "ORGANIZATION NAME": "ALPHA HOSPITAL INC",
                "DOING BUSINESS AS NAME": "",
                "INCORPORATION DATE": "",
                "INCORPORATION STATE": "",
                "PROPRIETARY NONPROFIT": "N",
                "CITY": "ATLANTA",
                "STATE": "GA",
                "ZIP CODE": "30301",
            },
            "selection": {"dataset_id": "ds-h", "release_date": "2026-11-01"},
            "provider_type": "hospital",
            "source_locator": {"ordinal": 0},
        },
        {
            "raw": {
                "ENROLLMENT ID": shared_id,
                "ASSOCIATE ID": "2000000002",
                "CCN": "115002",
                "NPI": "2222222222",
                "ORGANIZATION NAME": "BETA SNF LLC",
                "DOING BUSINESS AS NAME": "",
                "INCORPORATION DATE": "",
                "INCORPORATION STATE": "",
                "PROPRIETARY NONPROFIT": "P",
                "CITY": "ATLANTA",
                "STATE": "GA",
                "ZIP CODE": "30301",
            },
            "selection": {"dataset_id": "ds-s", "release_date": "2026-11-01"},
            "provider_type": "snf",
            "source_locator": {"ordinal": 0},
        },
    ]
    _, lookup = transform.build_cms_enrollments(enr_records, tmp_path)
    assert lookup == {
        ("hospital", shared_id): ("110001", "1111111111"),
        ("snf", shared_id): ("115002", "2222222222"),
    }
    owner_rec = {
        "raw": {
            "ENROLLMENT ID": shared_id,
            "ASSOCIATE ID": "2000000002",
            "ORGANIZATION NAME": "BETA SNF LLC",
            "ASSOCIATE ID - OWNER": "3000000003",
            "TYPE - OWNER": "O",
            "ROLE CODE - OWNER": "34",
            "ROLE TEXT - OWNER": "5% OR GREATER DIRECT OWNERSHIP INTEREST",
            "ASSOCIATION DATE - OWNER": "",
            "ORGANIZATION NAME - OWNER": "BETA PARENT LLC",
            "PERCENTAGE OWNERSHIP": "100",
            "CITY - OWNER": "ATLANTA",
            "STATE - OWNER": "GA",
            "ZIP CODE - OWNER": "30301",
        },
        "selection": {"dataset_id": "ds-o", "release_date": "2026-11-01"},
        "dataset_kind": "owner",
        "provider_type": "snf",
        "source_locator": {"ordinal": 0},
    }
    norm = transform.normalize_owner_record(owner_rec, enrollment_lookup=lookup)
    assert norm is not None
    assert norm["enrollee_ccn"] == "115002"
    assert norm["enrollee_npi"] == "2222222222"


def test_stream_3a_meta_fragment_matches_schemas() -> None:
    frag = json.loads(FRAGMENT_PATH.read_text(encoding="utf-8"))
    assert frag["family"] == transform.FAMILY
    assert tuple(frag["odcs_contracts_families"][transform.FAMILY]) == transform.ALL_TABLES
    for table_name, schema in transform.SCHEMAS_BY_TABLE.items():
        meta = frag["table_metadata"][table_name]
        assert [c["column_name"] for c in meta["columns"]] == schema.names
        assert meta["identity_columns"] and meta["subject"] and meta["grain"]
        assert "recordIdentity" not in meta
    for join in frag["table_joins"]:
        for req_key in (
            "child",
            "child_columns",
            "parent",
            "parent_columns",
            "kind",
            "baseline_keys",
            "baseline_missing",
        ):
            assert req_key in join


def test_release_selection_matches_each_provider_and_separates_historical_events(tmp_path):
    def item(provider, kind, day):
        selection = {"provider_type": provider, "dataset_kind": kind, "release_date": day}
        return pipeline.PecosDatasetInput({"selection": selection}, None, None, tmp_path / kind)

    july, november = "2026-07-01", "2026-11-01"
    current = item("hospital", "owner", november)
    enrollment = item("hospital", "enrollment", november)
    event = item("hospital", "chow", july)
    older = item("hospital", "owner", july)
    snf = item("snf", "enrollment", july)
    snf_owner = item("snf", "owner", july)
    inputs = [older, current, event, enrollment, item("hospital", "enrollment", july),
              item("hospital", "chow_owner", july), snf_owner, snf, current]
    expected = ([enrollment, snf], [current, snf_owner], [event])
    assert pipeline._select_releases(inputs) == pipeline._select_releases(inputs[::-1]) == expected
    with pytest.raises(ValueError, match="No matching"):
        pipeline._select_releases([older, enrollment])


def test_owner_guards_keep_source_shares_but_withhold_inconsistent_direct_totals(tmp_path):
    def owner(i, share, role="34", enrollment="A"):
        return {
            "raw": {"ENROLLMENT ID": enrollment, "ASSOCIATE ID": "1", "ASSOCIATE ID - OWNER": str(i),
                    "TYPE - OWNER": "O", "ROLE CODE - OWNER": role, "PERCENTAGE OWNERSHIP": share,
                    "ASSOCIATION DATE - OWNER": "2099-12-31" if i == 1 else "2020-01-01"},
            "selection": {"dataset_id": "example", "release_date": "2026-11-01"},
            "dataset_kind": "owner", "provider_type": "snf", "source_locator": {"ordinal": i},
        }

    quarantine = transform.QuarantineStats()
    records = [owner(1, "75"), owner(2, "26"), owner(3, "50", role="35"),
               owner(4, "100", enrollment="B"), owner(5, "0.50", enrollment="B"), owner(6, "10", enrollment="C")]
    lookup = {("snf", name): (None, None) for name in ("A", "B")}
    path = transform.build_cms_owners(records, tmp_path, enrollment_lookup=lookup, quarantine=quarantine)
    rows = pq.read_table(path).to_pylist()
    assert [r["percentage_ownership"] for r in rows] == [None, None, 50, 100, Decimal("0.50")]
    assert [json.loads(r["source_locator_json"])["raw_percentage_ownership"] for r in rows[:2]] == ["75", "26"]
    assert rows[0]["association_date"] is None and rows[1]["association_date"] == date(2020, 1, 1)
    assert json.loads(rows[0]["source_locator_json"])["raw_association_date"] == "2099-12-31"
    assert quarantine.as_dict() == {
        "owner_excess_direct_share_groups": 1, "owner_future_association_date": 1, "owner_missing_enrollment": 1,
    }


def test_same_party_changes_keep_distinct_events_and_flag_exact_repeats(tmp_path):
    def change(i, day):
        return {
            "raw": {"ASSOCIATE ID - SELLER": "42", "ASSOCIATE ID - BUYER": "42",
                    "ORGANIZATION NAME - SELLER": "Fixture", "ORGANIZATION NAME - BUYER": "Fixture",
                    "EFFECTIVE DATE": day},
            "selection": {"dataset_id": "fixture", "release_date": "2026-07-01"},
            "provider_type": "hospital", "source_locator": {"ordinal": i},
        }

    stats = transform.QuarantineStats()
    path = transform.build_cms_chows(
        [change(1, "2025-01-01"), change(2, "2025-01-01"), change(3, "2025-01-02")], tmp_path, quarantine=stats,
    )
    rows = pq.read_table(path).to_pylist()
    assert [row["effective_date"] for row in rows] == [date(2025, 1, 1), date(2025, 1, 2)]
    assert all(json.loads(row["source_locator_json"])["same_party_pac_id"] for row in rows)
    assert stats.as_dict() == {"chow_duplicate_same_party": 1, "chow_same_party_pac_id": 3}
