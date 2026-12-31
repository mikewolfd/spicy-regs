"""Tests for all-agency USAspending archives, bounded streaming reads, and multi-shard Parquet emission."""

from __future__ import annotations

import csv
import io
import json
import stat
import zipfile
from decimal import Decimal
from pathlib import Path

import duckdb
import httpx
import pyarrow.parquet as pq
import pytest

from spicy_docs.sources.usaspending_awards import digest
from spicy_docs.sources.usaspending_bulk import UsaspendingBulkReader
from spicy_regs.generations import verify_generation
from spicy_regs.local_publication import _verify_family_schemas
from spicy_regs.pipelines.usaspending_awards import FAMILY, build, capture, discover, selected_archive
from spicy_regs.source_evidence import CaptureEvidence
from spicy_regs.transforms.build_usaspending_awards import (
    DEFAULT_MAX_PART_BYTES,
    ENCLAVE_FILENAME,
    REDACTED_RECIPIENT_NAME,
    ArchiveStream,
    build_tables,
)

BASE_ASSISTANCE = {
    "assistance_transaction_unique_key": "T-073-1",
    "assistance_award_unique_key": "A-073-1",
    "award_id_fain": "FAIN-073-1",
    "action_date": "2025-11-01",
    "action_date_fiscal_year": "2026",
    "federal_action_obligation": "100.00",
    "total_obligated_amount": "100.00",
    "total_outlayed_amount_for_overall_award": "25.00",
    "awarding_agency_code": "073",
    "funding_agency_code": "073",
    "last_modified_date": "2026-01-10",
    "recipient_uei": "ENTITY000001",
    "recipient_name": "ACME CORP",
    "recipient_state_code": "WA",
    "recipient_zip_code": "981010001",
    "primary_place_of_performance_state_name": "WASHINGTON",
    "modification_number": "0",
    "correction_delete_indicator_code": "",
    "record_type_code": "2",
    "assistance_type_code": "04",
    "business_types_code": "Q",
    "business_types_description": "FOR-PROFIT ORGANIZATION",
    "recipient_address_line_1": "100 First Ave",
    "recipient_city_name": "Seattle",
}

BASE_CONTRACT = {
    "contract_transaction_unique_key": "C-097-1",
    "contract_award_unique_key": "CONT-097-1",
    "award_id_piid": "PIID-097-1",
    "action_date": "2025-11-02",
    "action_date_fiscal_year": "2026",
    "federal_action_obligation": "250.50",
    "total_dollars_obligated": "250.50",
    "total_outlayed_amount_for_overall_award": "50.00",
    "awarding_agency_code": "097",
    "funding_agency_code": "097",
    "last_modified_date": "2026-01-10",
    "recipient_uei": "DEFENSE00001",
    "recipient_name": "SYSTEMS INC",
    "recipient_state_code": "VA",
    "recipient_zip_4_code": "222020001",
    "primary_place_of_performance_state_name": "VIRGINIA",
    "modification_number": "0",
    "award_or_idv_flag": "AWARD",
    "award_type_code": "C",
    "idv_type_code": "",
}

BASE_SUB = {
    "prime_award_unique_key": "A-073-1",
    "prime_award_fain": "FAIN-073-1",
    "prime_award_awarding_agency_code": "073",
    "prime_award_funding_agency_code": "073",
    "prime_awardee_uei": "ENTITY000001",
    "prime_award_amount": "100.00",
    "prime_award_total_outlayed_amount": "25.00",
    "subaward_sam_report_id": "R-1",
    "subaward_number": "0001",
    "subaward_action_date": "2025-11-05",
    "subaward_action_date_fiscal_year": "2026",
    "subaward_amount": "12.50",
    "subawardee_uei": "SUB000000001",
    "subawardee_name": "SUBENTITY INC",
    "subawardee_business_types": "For-Profit",
    "subawardee_zip_code": "981010001",
    "subaward_place_of_performance_cd_current": "WA-07",
}


def _zip_csv(rows: list[dict[str, str]]) -> bytes:
    text = io.StringIO(newline="")
    writer = csv.DictWriter(text, fieldnames=list(rows[0]))
    writer.writeheader()
    writer.writerows(rows)
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("all_agencies.csv", text.getvalue())
    return buf.getvalue()


def _offer(family: str, year: int, agency_code: str = "All") -> dict:
    name = f"FY{year}_{agency_code}_{family.capitalize()}_Full_20261106.zip"
    return {
        "agency_name": "All" if agency_code == "All" else f"Agency {agency_code}",
        "agency_acronym": None,
        "fiscal_year": year,
        "type": family,
        "file_name": name,
        "url": f"https://files.usaspending.gov/award_data_archive/{name}",
        "updated_date": "2026-11-06",
    }


def _json_resp(body: dict) -> httpx.Response:
    return httpx.Response(
        200,
        headers={"Content-Type": "application/json"},
        stream=httpx.ByteStream(json.dumps(body).encode()),
    )


def _retain(evidence, rows: list[dict[str, str]], family: str, year: int, *, agency_id="all", agency_code="all"):
    offer_code = "All" if agency_id == "all" else agency_code
    offer = _offer(family, year, offer_code)
    body = _zip_csv(rows)

    def handler(request):
        if request.method == "POST":
            return _json_resp({"monthly_files": [offer]})
        assert str(request.url) == offer["url"]
        return httpx.Response(200, stream=httpx.ByteStream(body))

    return capture(
        evidence,
        agency_id=agency_id,
        agency_code=agency_code,
        fiscal_year=year,
        award_family=family,
        file_name=offer["file_name"],
        transport=httpx.MockTransport(handler),
    )


def test_default_max_part_bytes_matches_coarse_shard_target() -> None:
    assert DEFAULT_MAX_PART_BYTES == 188_743_680


def test_discover_supports_all_agency_and_rejects_mixing(monkeypatch) -> None:
    calls = []

    def handler(request):
        calls.append(json.loads(request.content))
        return _json_resp({"monthly_files": []})

    with UsaspendingBulkReader(transport=httpx.MockTransport(handler)) as reader:
        monkeypatch.setattr(reader._http, "min_request_interval_seconds", 0)
        cells = list(discover(reader, agency_codes=["all"], fiscal_years=[2026], award_families=["sub_assistance"]))
    assert len(cells) == 1
    assert calls == [{"agency": "all", "fiscal_year": 2026, "type": "sub_assistance"}]
    manifest = cells[0].manifest()
    assert manifest["agency"]["toptier_code"] == "All"
    assert manifest["custom_export_request"]["body"]["filters"]["agencies"] == [
        {"type": "awarding", "tier": "toptier", "name": "all"}
    ]

    with UsaspendingBulkReader(transport=httpx.MockTransport(handler)) as reader:
        with pytest.raises(ValueError, match="alone"):
            list(discover(reader, agency_codes=["all", "097"], fiscal_years=[2026], award_families=["contracts"]))


def test_all_agency_capture_build_preserves_row_agencies_and_pii_redaction(tmp_path: Path) -> None:
    raw = tmp_path / "raw"
    evidence = CaptureEvidence(tmp_path / "acquire", FAMILY, archive_root=raw)
    assistance_rows = [
        BASE_ASSISTANCE,
        {
            **BASE_ASSISTANCE,
            "assistance_transaction_unique_key": "T-513-1",
            "assistance_award_unique_key": "A-513-1",
            "award_id_fain": "FAIN-513-1",
            "awarding_agency_code": "513",
            "funding_agency_code": "513",
            "recipient_name": "Jordan Example",
            "recipient_zip_code": "995011234",
            "recipient_address_line_1": "42 Maple Ln",
            "business_types_code": "P",
            "business_types_description": "INDIVIDUAL",
        },
        {
            **BASE_ASSISTANCE,
            "assistance_transaction_unique_key": "T-012-1",
            "assistance_award_unique_key": "A-012-1",
            "award_id_fain": "FAIN-012-1",
            "awarding_agency_code": "012",
            "funding_agency_code": "012",
        },
    ]
    sub_rows = [
        BASE_SUB,
        {
            **BASE_SUB,
            "prime_award_unique_key": "A-513-1",
            "prime_award_fain": "FAIN-513-1",
            "prime_award_awarding_agency_code": "513",
            "subaward_number": "0002",
            "subawardee_name": "Pat Subperson",
            "subawardee_zip_code": "837020001",
            "subawardee_business_types": "Individual",
        },
    ]
    sel_assist = _retain(evidence, assistance_rows, "assistance", 2026)
    sel_contract = _retain(evidence, [BASE_CONTRACT], "contracts", 2026)
    sel_sub = _retain(evidence, sub_rows, "sub_assistance", 2026)
    evidence.finish()

    pub_dir = tmp_path / "public"
    enclave_dir = tmp_path / "enclave"
    artifact, journal = build([sel_assist, sel_contract, sel_sub], pub_dir, archive_root=raw, enclave_dir=enclave_dir)
    root = pub_dir / "generation"
    verify_generation(root, expected_pin=artifact.pin, verify_pages=True)
    assert _verify_family_schemas(root, FAMILY, artifact.root, require_odcs_contract=True)

    # Confirm per-row awarding_agency_code is preserved everywhere except archive_members.
    tx_rows = {
        r["transaction_key"]: r
        for r in pq.ParquetFile(root / "usaspending_transactions/fiscal_year=2026/part-000000.parquet")
        .read()
        .to_pylist()
    }
    assert {k: v["awarding_agency_code"] for k, v in tx_rows.items()} == {
        "T-073-1": "073",
        "T-513-1": "513",
        "T-012-1": "012",
        "C-097-1": "097",
    }
    assert "all" not in {v["awarding_agency_code"] for v in tx_rows.values()}

    # ss-dcpt PII redaction remains strictly enforced inside all-agency archives.
    ind = tx_rows["T-513-1"]
    assert ind["recipient_name"] == REDACTED_RECIPIENT_NAME
    assert ind["recipient_zip"] is None
    assert "Jordan Example" not in ind["raw_cells_json"]
    assert "42 Maple Ln" not in ind["raw_cells_json"]

    award_rows = {
        r["award_key"]: r
        for r in pq.ParquetFile(root / "usaspending_awards/fiscal_year=2026/part-000000.parquet").read().to_pylist()
    }
    assert {k: v["awarding_agency_code"] for k, v in award_rows.items()} == {
        "A-073-1": "073",
        "A-513-1": "513",
        "A-012-1": "012",
        "CONT-097-1": "097",
    }
    sub_out = {
        r["subaward_number"]: r
        for r in pq.ParquetFile(root / "usaspending_subawards/fiscal_year=2026/part-000000.parquet").read().to_pylist()
    }
    assert {k: v["awarding_agency_code"] for k, v in sub_out.items()} == {"0001": "073", "0002": "513"}
    assert sub_out["0002"]["subawardee_zip"] is None

    members = pq.ParquetFile(root / "usaspending_archive_members/fiscal_year=2026/part-000000.parquet").read().to_pylist()
    assert {m["awarding_agency_code"] for m in members} == {"all"}

    # Private 0o600 enclave retains per-row actual agency codes, never literal "all".
    enclave_path = enclave_dir / ENCLAVE_FILENAME
    assert stat.S_IMODE(enclave_dir.stat().st_mode) == 0o700
    assert stat.S_IMODE(enclave_path.stat().st_mode) == 0o600
    enclave_rows = pq.read_table(enclave_path).to_pylist()
    assert {r["awarding_agency_code"] for r in enclave_rows} == {"073", "513", "012"}
    assert "all" not in {r["awarding_agency_code"] for r in enclave_rows}

    # Replay validation accepts canonical "all" selection.
    captures, original = selected_archive(sel_assist, evidence.store)
    assert len(captures) == 1 and original.is_file()
    events = [json.loads(line) for line in (journal / "journal.jsonl").read_text().splitlines()]
    (cohort,) = [e for e in events if e["event"] == "usaspending-cohort"]
    assert cohort["table_rows"]["usaspending_transactions"] == 4


def test_mixing_all_agency_and_single_agency_or_duplicate_all_fails_closed(tmp_path: Path) -> None:
    raw = tmp_path / "raw"
    evidence = CaptureEvidence(tmp_path / "acquire", FAMILY, archive_root=raw)
    sel_all_assist = _retain(evidence, [BASE_ASSISTANCE], "assistance", 2026)
    sel_073_assist = _retain(evidence, [BASE_ASSISTANCE], "assistance", 2026, agency_id=73, agency_code="073")
    sel_097_contract = _retain(evidence, [BASE_CONTRACT], "contracts", 2026, agency_id=42, agency_code="097")
    evidence.finish()

    with pytest.raises(ValueError, match="Cannot mix an all-agency archive"):
        build([sel_all_assist, sel_073_assist], tmp_path / "mixed", archive_root=raw)
    with pytest.raises(ValueError, match="Repeated agency/year/family"):
        build([sel_all_assist, sel_all_assist], tmp_path / "dup-all", archive_root=raw)
    with pytest.raises(ValueError, match="agree"):
        build([{**sel_all_assist, "agency_code": "073"}], tmp_path / "mismatch", archive_root=raw)
    with pytest.raises(ValueError, match="agree"):
        capture(
            CaptureEvidence(tmp_path / "bad-cap", FAMILY, archive_root=raw),
            agency_id="all",
            agency_code="073",
            fiscal_year=2026,
            award_family="assistance",
            file_name="FY2026_All_Assistance_Full_20261106.zip",
            transport=httpx.MockTransport(lambda req: _json_resp({"monthly_files": []})),
        )
    assert not list((tmp_path / "mixed").rglob("*.parquet"))

    # Disjoint award families in the same fiscal year are allowed together.
    artifact, _ = build([sel_all_assist, sel_097_contract], tmp_path / "disjoint", archive_root=raw)
    verify_generation(tmp_path / "disjoint/generation", expected_pin=artifact.pin)


@pytest.mark.parametrize(
    "bad_change,match",
    [
        ({"awarding_agency_code": ""}, "valid awarding agency code"),
        ({"awarding_agency_code": "all"}, "valid awarding agency code"),
        ({"awarding_agency_code": "ABC"}, "valid awarding agency code"),
        ({"action_date": "2024-09-30"}, "outside"),
        ({"action_date_fiscal_year": "2025"}, "outside"),
    ],
)
def test_all_agency_rejects_invalid_row_agency_or_fiscal_year(tmp_path: Path, bad_change: dict, match: str) -> None:
    body = _zip_csv([{**BASE_ASSISTANCE, **bad_change}])
    sel = {
        "schema": "usaspending-full-transactions/1",
        "snapshot_kind": "full",
        "agency_id": "all",
        "agency_code": "all",
        "fiscal_year": 2026,
        "award_family": "assistance",
        "archive": {"sha256": digest(body), "url": _offer("assistance", 2026)["url"], "updated_date": "2026-11-06"},
    }
    stream = ArchiveStream(io.BytesIO(body), sel["archive"]["sha256"], "assistance")
    with pytest.raises(ValueError, match=match):
        build_tables(stream, tmp_path, selection=sel)
    assert not list(tmp_path.glob("*.parquet"))


def test_all_agency_rejects_conflicting_awarding_agency_within_same_award(tmp_path: Path) -> None:
    rows = [
        BASE_ASSISTANCE,
        {
            **BASE_ASSISTANCE,
            "assistance_transaction_unique_key": "T-073-2",
            "awarding_agency_code": "097",
        },
    ]
    body = _zip_csv(rows)
    sel = {
        "schema": "usaspending-full-transactions/1",
        "snapshot_kind": "full",
        "agency_id": "all",
        "agency_code": "all",
        "fiscal_year": 2026,
        "award_family": "assistance",
        "archive": {"sha256": digest(body), "url": _offer("assistance", 2026)["url"], "updated_date": "2026-11-06"},
    }
    stream = ArchiveStream(io.BytesIO(body), sel["archive"]["sha256"], "assistance")
    with pytest.raises(ValueError, match="disagree"):
        build_tables(stream, tmp_path, selection=sel)
    assert not list(tmp_path.glob("*.parquet"))


def test_multi_shard_emission_row_conservation_stats_omission_and_determinism(tmp_path: Path) -> None:
    raw = tmp_path / "raw"
    evidence = CaptureEvidence(tmp_path / "acquire", FAMILY, archive_root=raw)
    total = 5_400
    rows = [
        {
            **BASE_ASSISTANCE,
            "assistance_transaction_unique_key": f"TX-{i:06d}",
            "assistance_award_unique_key": f"AW-{i:06d}-{(i * 7919) % 1000003:06d}",
            "award_id_fain": f"FAIN-{i:06d}",
            "awarding_agency_code": ("073", "097", "513", "012")[i % 4],
            "funding_agency_code": ("073", "097", "513", "012")[i % 4],
            "federal_action_obligation": f"{i + 1}.25",
            "total_obligated_amount": f"{i + 1}.25",
            "total_outlayed_amount_for_overall_award": "0.00",
            "recipient_name": f"ENTITY-{i:06d}-" + ("A" * 48),
        }
        for i in range(total)
    ]
    sel = _retain(evidence, rows, "assistance", 2026)
    evidence.finish()

    # Force multiple coarse shards inside a single fiscal year using a tiny max_part_bytes threshold.
    first_dir = tmp_path / "first"
    second_dir = tmp_path / "second"
    art1, _ = build([sel], first_dir, archive_root=raw, max_part_bytes=32 * 1024)
    art2, _ = build([sel], second_dir, archive_root=raw, max_part_bytes=32 * 1024)
    root1 = first_dir / "generation"
    root2 = second_dir / "generation"
    verify_generation(root1, expected_pin=art1.pin, verify_pages=True)
    verify_generation(root2, expected_pin=art2.pin, verify_pages=True)

    tx_parts1 = sorted((root1 / "usaspending_transactions/fiscal_year=2026").glob("part-*.parquet"))
    tx_parts2 = sorted((root2 / "usaspending_transactions/fiscal_year=2026").glob("part-*.parquet"))
    assert len(tx_parts1) >= 2
    assert all(p.stat().st_size <= 32 * 1024 for p in root1.rglob("*.parquet"))
    assert [p.name for p in tx_parts1] == [f"part-{i:06d}.parquet" for i in range(len(tx_parts1))]
    assert [p.name for p in tx_parts1] == [p.name for p in tx_parts2]

    # Verify footer min/max statistics are omitted on raw_cells_json, transaction_key, and award_key.
    with pq.ParquetFile(tx_parts1[0]) as pf:
        names = pf.schema_arrow.names
        for col_name in ("raw_cells_json", "transaction_key", "award_key"):
            idx = names.index(col_name)
            for rg_idx in range(pf.metadata.num_row_groups):
                assert not pf.metadata.row_group(rg_idx).column(idx).is_stats_set

    # Verify exact row conservation, zero duplicates, and deterministic content across replays.
    with duckdb.connect() as db:
        tx_summary = db.execute(
            "SELECT count(*), count(DISTINCT transaction_key), sum(federal_action_obligation) "
            "FROM read_parquet(?, hive_partitioning=false)",
            [[str(p) for p in tx_parts1]],
        ).fetchone()
        assert tx_summary is not None
        count, distinct_keys, sum_obl = tx_summary
        assert count == distinct_keys == total
        expected_sum = sum(Decimal(f"{i + 1}.25") for i in range(total))
        assert sum_obl == expected_sum

        award_parts = sorted((root1 / "usaspending_awards/fiscal_year=2026").glob("part-*.parquet"))
        assert len(award_parts) >= 2
        award_summary = db.execute(
            "SELECT count(*), sum(selected_fy_obligations) FROM read_parquet(?, hive_partitioning=false)",
            [[str(p) for p in award_parts]],
        ).fetchone()
        assert award_summary is not None
        award_count, award_sum = award_summary
        assert award_count == total
        assert award_sum == expected_sum

    for p1, p2 in zip(tx_parts1, tx_parts2, strict=True):
        assert pq.ParquetFile(p1).read().equals(pq.ParquetFile(p2).read())


def test_streaming_reader_never_reads_whole_archive_into_ram(tmp_path: Path) -> None:
    class BoundedStream(io.BytesIO):
        def read(self, size: int | None = -1, /) -> bytes:
            remaining = len(self.getbuffer()) - self.tell()
            requested = remaining if size is None or size < 0 else size
            assert requested <= 64 * 1024**2
            return super().read(size)

    rows = [
        {**BASE_ASSISTANCE, "assistance_transaction_unique_key": f"S-{i}", "awarding_agency_code": "073"}
        for i in range(500)
    ]
    body = _zip_csv(rows)
    sel = {
        "schema": "usaspending-full-transactions/1",
        "snapshot_kind": "full",
        "agency_id": "all",
        "agency_code": "all",
        "fiscal_year": 2026,
        "award_family": "assistance",
        "archive": {"sha256": digest(body), "url": _offer("assistance", 2026)["url"], "updated_date": "2026-11-06"},
    }
    stream = ArchiveStream(BoundedStream(body), sel["archive"]["sha256"], "assistance")
    files = build_tables(stream, tmp_path, selection=sel)
    assert stream.complete and stream.rows == 500
    assert pq.read_metadata(files[0]).num_rows == 500


@pytest.mark.parametrize("bad_size", [0, -1, True, "1024", DEFAULT_MAX_PART_BYTES + 1])
def test_invalid_max_part_bytes_fails_closed(tmp_path: Path, bad_size) -> None:
    with pytest.raises(ValueError, match="max_part_bytes"):
        build([], tmp_path, max_part_bytes=bad_size)


def test_sharded_subawards_coalesce_into_single_coarse_row_group(tmp_path: Path) -> None:
    raw = tmp_path / "raw"
    evidence = CaptureEvidence(tmp_path / "acquire", FAMILY, archive_root=raw)
    total = 1_500
    sub_rows = [
        {
            **BASE_SUB,
            "subaward_sam_report_id": f"R-{i:04d}",
            "subaward_number": f"{i:04d}",
            "prime_award_awarding_agency_code": "073" if i % 2 == 0 else "097",
        }
        for i in range(total)
    ]
    sel = _retain(evidence, sub_rows, "sub_assistance", 2026)
    evidence.finish()
    artifact, _ = build([sel], tmp_path / "sub-out", archive_root=raw)
    root = tmp_path / "sub-out/generation"
    verify_generation(root, expected_pin=artifact.pin, verify_pages=True)
    part = root / "usaspending_subawards/fiscal_year=2026/part-000000.parquet"
    with pq.ParquetFile(part) as pf:
        assert pf.metadata.num_rows == total
        assert pf.metadata.num_row_groups == 1


def test_discover_accepts_single_use_generators_and_scope_canonicalizes_all(monkeypatch) -> None:
    from spicy_regs.pipelines.usaspending_awards import _scope

    def handler(request):
        if request.url.path.endswith("list_agencies/"):
            return _json_resp(
                {
                    "agencies": {
                        "cfo_agencies": [
                            {"name": "Small Business Administration", "toptier_code": "073", "toptier_agency_id": 73}
                        ],
                        "other_agencies": [],
                    },
                    "sub_agencies": [],
                }
            )
        return _json_resp({"monthly_files": []})

    with UsaspendingBulkReader(transport=httpx.MockTransport(handler)) as reader:
        monkeypatch.setattr(reader._http, "min_request_interval_seconds", 0)
        all_cells = list(
            discover(reader, agency_codes=(c for c in ["all"]), fiscal_years=[2026], award_families=["contracts"])
        )
        single_cells = list(
            discover(reader, agency_codes=(c for c in ["073"]), fiscal_years=[2026], award_families=["contracts"])
        )
    assert len(all_cells) == 1 and all_cells[0].agency.toptier_code == "All"
    assert len(single_cells) == 1 and single_cells[0].agency.toptier_code == "073"

    base_sel = {
        "agency_id": "all",
        "fiscal_year": 2026,
        "award_family": "assistance",
        "archive": {"sha256": "sha256:" + "0" * 64, "updated_date": "2026-11-06"},
    }
    assert _scope({**base_sel, "agency_code": "All"}) == _scope({**base_sel, "agency_code": "all"})
    assert _scope({**base_sel, "agency_code": "All"})["awarding_agency_code"] == "all"
