"""Targeted regression tests and planted negative controls for Tick 2 Spending Remainder fixes."""

from __future__ import annotations

import csv
import hashlib
import io
import json
import zipfile
from datetime import date
from decimal import Decimal
from pathlib import Path

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_docs.sources import sam_extract
from spicy_docs.sources.hospital_cost_reports import HospitalCostReportArchive
from spicy_regs.pipelines import compact_house_summaries as compaction
from spicy_regs.pipelines import foreign_assistance as fa_pipeline
from spicy_regs.pipelines import hospital_cost_reports as hcr_pipeline
from spicy_regs.pipelines.raw_releases import open_raw, snapshot_readers
from spicy_regs.pipelines.rollups import sam_entities as sam_rollup
from spicy_regs.source_evidence import CaptureEvidence
from tests.private_evidence import assert_private_originals
from spicy_regs.transforms import build_foreign_assistance as fa
from spicy_regs.transforms import build_hospital_cost_reports as hcr
from spicy_regs.transforms import build_sam_entities as sam_build
from spicy_regs.transforms import sam_public_v2 as v2


# --------------------------------------------------------------------------- #
# 1. Foreign assistance content-addressed snapshot_id & 2.00x dedup control
# --------------------------------------------------------------------------- #


def _fa_capture(tmp: Path, rows: list[list[str]], monkeypatch, *, observed: str, raw_root: Path | None = None):
    from spicy_docs.sources.foreign_assistance import COLUMNS, DICTIONARY_URL, SUMMARY_URL
    from spicy_docs.sources.foreign_assistance_profile import FOREIGN_ASSISTANCE_PROFILE, iter_retained_pages

    buf = io.StringIO(newline="")
    writer = csv.writer(buf)
    writer.writerow(COLUMNS)
    writer.writerows(rows)
    csv_body = buf.getvalue().encode("utf-8")
    pdf_body = b"%PDF-1.4\nsynthetic-control\n%%EOF\n"
    monkeypatch.setattr(fa, "REVIEWED_DICTIONARY", "sha256:" + hashlib.sha256(pdf_body).hexdigest())
    root = raw_root or (tmp / "raw")
    evidence = CaptureEvidence(tmp / "capture", fa_pipeline.FAMILY, archive_root=root)
    scope = {}
    for key, url, body in (("capture", SUMMARY_URL, csv_body), ("dictionary_capture", DICTIONARY_URL, pdf_body)):
        receipt = evidence.retain_bytes(body, stage="test-original", raw_source=True, source_url=url)
        scope[key] = {
            "request_url": url,
            "response_sha256": receipt["sha256"],
            "observed_at": observed,
            "byte_size": len(body),
        }
    evidence.finish()
    readers, _ = snapshot_readers(
        FOREIGN_ASSISTANCE_PROFILE, iter_retained_pages, [scope], tmp / "releases", store=open_raw(root)
    )
    return readers[0], scope


def _fa_row(
    code="UKR", name="Ukraine", year="2024", measure_id="2", measure="Obligations", current="100", constant="125"
):
    return [code, name, "2", "Europe and Eurasia", "NULL", "NULL", measure_id, measure, year, current, constant]


def test_foreign_assistance_byte_identical_recapture_yields_one_snapshot_and_1x_dollars(tmp_path, monkeypatch):
    r1, s1 = _fa_capture(
        tmp_path / "c1", [_fa_row(current="500", constant="600")], monkeypatch, observed="2026-11-01T00:00:00Z"
    )
    r2, s2 = _fa_capture(
        tmp_path / "c2", [_fa_row(current="500", constant="600")], monkeypatch, observed="2026-11-01T00:15:00Z"
    )

    assert s1["capture"]["response_sha256"] == s2["capture"]["response_sha256"]
    assert fa.snapshot_id(s1) == fa.snapshot_id(s2)

    # Forward order and reverse order must be identical (1.00x rows & dollars, latest observed_at kept).
    obs_fwd, snap_fwd = fa.build_foreign_assistance([r1, r2], tmp_path / "fwd")
    obs_rev, snap_rev = fa.build_foreign_assistance([r2, r1], tmp_path / "rev")

    snaps_fwd = pq.read_table(snap_fwd).to_pylist()
    snaps_rev = pq.read_table(snap_rev).to_pylist()
    assert len(snaps_fwd) == 1
    assert snaps_fwd == snaps_rev
    assert snaps_fwd[0]["observed_at"].isoformat() == "2026-11-01T00:15:00+00:00"

    obs_rows = pq.read_table(obs_fwd).to_pylist()
    assert len(obs_rows) == 2  # current + constant for 1 input row (NOT 4!)
    assert obs_rows == pq.read_table(obs_rev).to_pylist()
    by_basis = {row["dollar_basis"]: row["amount"] for row in obs_rows}
    assert by_basis == {"current": Decimal("500"), "constant": Decimal("600")}
    # Base year is honestly absent from the fixed 11-column CSV and reviewed 2026-07-01 dictionary.
    assert all(row["constant_dollar_base_year"] is None for row in obs_rows)


def test_foreign_assistance_revert_keeps_latest_observation_and_preserves_negative_controls(tmp_path, monkeypatch):
    a1, _ = _fa_capture(tmp_path / "a1", [_fa_row(current="100")], monkeypatch, observed="2026-10-01T00:00:00Z")
    b, _ = _fa_capture(tmp_path / "b", [_fa_row(current="200")], monkeypatch, observed="2026-11-01T00:00:00Z")
    a3, _ = _fa_capture(tmp_path / "a3", [_fa_row(current="100")], monkeypatch, observed="2026-12-01T00:00:00Z")

    obs_path, snap_path = fa.build_foreign_assistance([a1, b, a3], tmp_path / "revert")
    snaps = pq.read_table(snap_path).to_pylist()
    assert len(snaps) == 2
    assert snaps[-1]["observed_at"].isoformat() == "2026-12-01T00:00:00+00:00"
    assert pq.read_table(obs_path).num_rows == 4  # 2 rows * 2 unique snapshots (NOT 6!)

    # Exact same reader/clock twice still refuses.
    with pytest.raises(ValueError, match="twice"):
        fa.build_foreign_assistance([a1, a1], tmp_path / "dup")
    # Different bytes at the exact same timestamp still refuses.
    b_same_ts, _ = _fa_capture(
        tmp_path / "b_same", [_fa_row(current="300")], monkeypatch, observed="2026-10-01T00:00:00Z"
    )
    with pytest.raises(ValueError, match="ambiguous"):
        fa.build_foreign_assistance([a1, b_same_ts], tmp_path / "ambig")


# --------------------------------------------------------------------------- #
# 2. SAM entities: same-day dedup, fail-closed 401/403, keyless Public V2
# --------------------------------------------------------------------------- #


def _sam_doc(
    uei: str = "U4A5NN4HRAC5",
    *,
    eft: str | None = None,
    updated: str = "2026-12-01",
    name: str = "ACME CORP",
    cage: str | None = None,
    dba: str | None = None,
) -> dict:
    reg = {
        "ueiSAM": uei,
        "entityEFTIndicator": eft,
        "legalBusinessName": name,
        "registrationStatus": "Active",
        "registrationDate": "2026-01-15",
        "registrationExpirationDate": "2027-01-15",
        "lastUpdateDate": updated,
    }
    if cage is not None:
        reg["cageCode"] = cage
    if dba is not None:
        reg["dbaName"] = dba
    return {"entityRegistration": reg}


def test_sam_same_day_duplicate_dedups_deterministically_instead_of_crashing(tmp_path, monkeypatch):
    sparse = _sam_doc("U4A5NN4HRAC5", updated="2026-12-01", name="ACME SPARSE")
    richer = _sam_doc("U4A5NN4HRAC5", updated="2026-12-01", name="ACME FULLER", cage="1ABC2", dba="ACME DBA")

    # Upstream spicy_docs refuses this exact shape; our transform resolves it deterministically.
    with pytest.raises(sam_extract.SamExtractError, match="U4A5NN4HRAC5"):
        sam_extract._versions([sparse, richer])

    kept_a, _, dups_a = sam_build.dedup_sam_records([sparse, richer])
    kept_b, _, dups_b = sam_build.dedup_sam_records([richer, sparse])
    assert kept_a == kept_b == [richer]
    assert len(dups_a) == len(dups_b) == 1
    assert dups_a[0]["uei"] == "U4A5NN4HRAC5"
    assert dups_a[0]["reason"] == "deterministic_same_day_tie_break"

    # End-to-end through _iter_sam_entities + real SamBulkExtract._acquire.
    body = json.dumps({"totalRecords": 2, "entityData": [sparse, richer]}).encode("utf-8")
    evidence = CaptureEvidence(tmp_path, "sam-entities")
    monkeypatch.setenv("SAM_API_KEY", "fixture-key-secret")
    orig_transport = evidence.transport
    monkeypatch.setattr(
        evidence,
        "transport",
        lambda *a, **kw: orig_transport(httpx.MockTransport(lambda r: httpx.Response(200, content=body)), **kw),
    )
    rows = list(
        sam_build._iter_sam_entities(
            evidence=evidence,
            mode="extract",
            registration_status="A",
            since_year=2026,
            until_year=2026,
            year_windows=True,
            max_records=None,
        )
    )
    assert rows == [richer]
    events = [json.loads(line) for line in (evidence.artifact_dir / "journal.jsonl").read_text().splitlines()]
    [dup_event] = [e for e in events if e["event"] == "sam-same-day-deduped"]
    assert dup_event["uei"] == "U4A5NN4HRAC5"
    assert dup_event["eft_indicator"] is None


@pytest.mark.parametrize("status_code", [401, 403])
@pytest.mark.parametrize("mode", ["extract", "partition"])
def test_sam_auth_refusal_fails_closed_never_zero_rows(tmp_path, monkeypatch, status_code, mode):
    evidence = CaptureEvidence(tmp_path, "sam-entities")
    monkeypatch.setenv("SAM_API_KEY", "bad-key-fixture")
    orig_transport = evidence.transport
    monkeypatch.setattr(
        evidence,
        "transport",
        lambda *a, **kw: orig_transport(
            httpx.MockTransport(lambda r: httpx.Response(status_code, content=b'{"error":"unauthorized"}')),
            **kw,
        ),
    )
    with pytest.raises(
        sam_extract.SamExtractError,
        match=rf"(?:HTTP {status_code}|authentication/authorization failed)",
    ):
        list(
            sam_build._iter_sam_entities(
                evidence=evidence,
                mode=mode,
                registration_status="A",
                since_year=2026,
                until_year=2026,
                year_windows=True,
                max_records=10,
            )
        )
    if mode == "extract":
        # Without evidence teeing, the exact HTTP status propagates straight out of SamBulkExtract.
        orig_cls = sam_extract.SamBulkExtract

        def _unauth_extract(**kw):
            kw["transport"] = httpx.MockTransport(
                lambda r: httpx.Response(status_code, content=b'{"error":"unauthorized"}')
            )
            return orig_cls(**kw)

        monkeypatch.setattr(sam_extract, "SamBulkExtract", _unauth_extract)
        with pytest.raises(sam_extract.SamExtractError, match=f"HTTP {status_code}"):
            list(
                sam_build._iter_sam_entities(
                    evidence=None,
                    mode="extract",
                    registration_status="A",
                    since_year=2026,
                    until_year=2026,
                    year_windows=True,
                    max_records=10,
                )
            )


def test_sam_zero_rows_with_recorded_401_in_evidence_fails_closed(tmp_path, monkeypatch):
    evidence = CaptureEvidence(tmp_path, "sam-entities")
    monkeypatch.setenv("SAM_API_KEY", "bad-key-fixture")

    class Silent401Extract:
        superseded: list[dict] = []
        abandoned: list[dict] = []

        def __init__(self, **kwargs):
            evidence.event("capture", stage="sam-extract:2026", status_code=401)

        def records(self):
            return iter(())

    monkeypatch.setattr(sam_extract, "SamBulkExtract", Silent401Extract)
    with pytest.raises(sam_extract.SamExtractError, match="HTTP 401 and returned 0 records"):
        list(
            sam_build._iter_sam_entities(
                evidence=evidence,
                mode="extract",
                registration_status="A",
                since_year=2026,
                until_year=2026,
                year_windows=True,
                max_records=None,
            )
        )


def _v2_line(
    *,
    uei: str,
    eft: str = "",
    cage: str = "9ABC1",
    extract_code: str = "A",
    purpose: str = "Z2",
    reg_date: str = "20260115",
    exp_date: str = "20270115",
    updated: str = "20261201",
    activated: str = "20260116",
    legal_name: str = "TEST ENTITY LLC",
    dba: str = "TEST DBA",
    city: str = "WASHINGTON",
    state: str = "DC",
    zip_code: str = "20001",
    cd: str = "98",
    url: str = "https://example.org",
    structure: str = "2L",
    naics: str = "541511",
    exclusion_flag: str = "",
) -> str:
    cols = [""] * 141
    cols[0] = uei
    cols[2] = eft
    cols[3] = cage
    cols[5] = extract_code
    cols[6] = purpose
    cols[7] = reg_date
    cols[8] = exp_date
    cols[9] = updated
    cols[10] = activated
    cols[11] = legal_name
    cols[12] = dba
    cols[17] = city
    cols[18] = state
    cols[19] = zip_code
    cols[22] = cd
    cols[26] = url
    cols[27] = structure
    cols[32] = naics
    cols[115] = exclusion_flag
    return "|".join(cols) + "|!end"


def _make_double_zip(inner_name: str, payload: bytes, *, double: bool = True) -> bytes:
    if double:
        inner_buf = io.BytesIO()
        with zipfile.ZipFile(inner_buf, "w", compression=zipfile.ZIP_DEFLATED) as inner:
            inner.writestr(inner_name, payload)
        outer_buf = io.BytesIO()
        with zipfile.ZipFile(outer_buf, "w", compression=zipfile.ZIP_DEFLATED) as outer:
            outer.writestr(inner_name.rsplit(".", 1)[0] + ".ZIP", inner_buf.getvalue())
        return outer_buf.getvalue()
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(inner_name, payload)
    return buf.getvalue()


@pytest.mark.parametrize("double", [True, False])
def test_sam_public_v2_keyless_double_zip_discovery_and_dedup(tmp_path, monkeypatch, double):
    for var in sam_build.SAM_API_KEY_ENV_VARS:
        monkeypatch.delenv(var, raising=False)

    filename = "SAM_PUBLIC_UTF-8_MONTHLY_V2_20261206.ZIP"
    dat = (
        "BOF PUBLIC V2 00000000 20261206 0000004 0008423\n"
        + "\n".join(
            [
                _v2_line(uei="U4A5NN4HRAC5", legal_name="FIRST COPY", cage=""),
                _v2_line(uei="U4A5NN4HRAC5", legal_name="SECOND FULLER", cage="1XY99"),
                _v2_line(uei="EXPIRED00001", extract_code="E", legal_name="EXPIRED CO"),
                _v2_line(uei="OLDYEAR00001", reg_date="20200501", legal_name="OLD ACTIVE", exclusion_flag="D"),
            ]
        )
        + "\nEOF PUBLIC V2 00000000 20261206 0000004 0008423\n"
    ).encode("utf-8")
    archive_bytes = _make_double_zip("SAM_PUBLIC_UTF-8_MONTHLY_V2_20261206.dat", dat, double=double)
    seen_headers: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_headers.append(str(request.url))
        if "listfiles" in str(request.url):
            assert request.headers.get("accept") == "application/hal+json"
            return httpx.Response(
                200,
                json={
                    "_embedded": {
                        "customS3ObjectSummaryList": [
                            {
                                "displayKey": "SAM_PUBLIC_UTF-8_MONTHLY_V2_20261101.ZIP",
                                "privacy": "Public",
                                "dateModified": "2026-11-01T00:00:00Z",
                            },
                            {
                                "displayKey": filename,
                                "privacy": "Public",
                                "dateModified": "2026-12-06T00:00:00Z",
                            },
                            {
                                "displayKey": "SAM_PUBLIC_ASCII_MONTHLY_V2_20261207.ZIP",
                                "privacy": "Public",
                                "dateModified": "2026-12-07T00:00:00Z",
                            },
                        ]
                    }
                },
            )
        assert request.headers.get("accept") == "application/hal+json, */*;q=0.8"
        assert str(request.url) == v2.public_v2_download_url(filename)
        return httpx.Response(200, content=archive_bytes)

    rollup = sam_rollup.SamEntitiesRollup
    assert rollup.evidence_policy == "hash_only"
    evidence = CaptureEvidence(tmp_path, rollup.name, policy=rollup.evidence_policy)
    orig_transport = evidence.transport
    monkeypatch.setattr(evidence, "transport", lambda *a, **kw: orig_transport(httpx.MockTransport(handler), **kw))

    # Full keyless run with NO SAM_API_KEY set, streamed directly into build_sam_entities!
    monkeypatch.setattr(sam_build.r2, "download", lambda *_: False)
    out = sam_build.build_sam_entities(
        tmp_path / "out",
        evidence=evidence,
        mode="public_v2",
        registration_status="A",
        since_year=None,
        until_year=None,
        year_windows=True,
        max_records=None,
    )
    rows = pq.read_table(out).to_pylist()
    assert len(rows) == 2
    by_uei = {r["uei"]: r for r in rows}
    assert by_uei["U4A5NN4HRAC5"]["legal_business_name"] == "SECOND FULLER"
    assert by_uei["U4A5NN4HRAC5"]["cage_code"] == "1XY99"
    assert by_uei["U4A5NN4HRAC5"]["purpose_of_registration_desc"] == "All Awards"
    assert by_uei["U4A5NN4HRAC5"]["entity_structure_desc"] == "Corporate Entity (Not Tax Exempt)"
    assert by_uei["U4A5NN4HRAC5"]["exclusion_status_flag"] == "N"
    assert by_uei["U4A5NN4HRAC5"]["registration_date"].isoformat() == "2026-01-15"
    assert by_uei["OLDYEAR00001"]["exclusion_status_flag"] == "Y"
    assert "EXPIRED00001" not in by_uei
    assert len(seen_headers) == 2
    evidence.finish()
    assert_private_originals(evidence.artifact_dir)


def test_sam_public_v2_probe_and_negative_controls(tmp_path):
    filename = "SAM_PUBLIC_UTF-8_MONTHLY_V2_20261205.ZIP"
    valid_bytes = _make_double_zip(
        "SAM_PUBLIC_UTF-8_MONTHLY_V2_20261205.dat",
        (
            "BOF PUBLIC V2 00000000 20261205 0000001 0000001\n"
            + _v2_line(uei="PROBE0000001")
            + "\nEOF PUBLIC V2 00000000 20261205 0000001 0000001\n"
        ).encode("utf-8"),
    )

    def probe_handler(request: httpx.Request) -> httpx.Response:
        if filename in str(request.url):
            return httpx.Response(200, content=valid_bytes)
        return httpx.Response(404)

    path, chosen, _ = v2.download_public_v2_archive(
        tmp_path / "probed.zip",
        as_of_date=date(2026, 12, 6),
        probe_days=2,
        transport=httpx.MockTransport(probe_handler),
    )
    assert chosen == filename and path.is_file()

    # HTTP 401 fails closed immediately.
    with pytest.raises(sam_extract.SamExtractError, match="HTTP 401"):
        v2.download_public_v2_archive(
            tmp_path / "unauth.zip",
            filename=filename,
            transport=httpx.MockTransport(lambda r: httpx.Response(401)),
        )

    # BOF/EOF count mismatch fails closed.
    bad_count = (
        "BOF PUBLIC V2 00000000 20261205 0000002 0000001\n"
        + _v2_line(uei="PROBE0000001")
        + "\nEOF PUBLIC V2 00000000 20261205 0000002 0000001\n"
    ).encode("utf-8")
    with pytest.raises(sam_extract.SamExtractError, match="disagrees with control count"):
        list(v2.iter_public_v2_entities(io.BytesIO(bad_count)))

    # Missing |!end terminator fails closed.
    with pytest.raises(sam_extract.SamExtractError, match="missing its BOF|missing \\|!end"):
        list(v2.iter_public_v2_entities(io.BytesIO(b"BROKEN|LINE|WITHOUT|END\n")))

    # Empty / headerless .dat fails closed.
    with pytest.raises(sam_extract.SamExtractError, match="empty or missing its BOF"):
        list(v2.iter_public_v2_entities(io.BytesIO(b"")))

    # Trailing non-blank garbage after EOF fails closed.
    trailing = (
        "BOF PUBLIC V2 00000000 20261205 0000001 0000001\n"
        + _v2_line(uei="PROBE0000001")
        + "\nEOF PUBLIC V2 00000000 20261205 0000001 0000001\nUNEXPECTED_TRAILING\n"
    ).encode("utf-8")
    with pytest.raises(sam_extract.SamExtractError, match="trailing content after EOF"):
        list(v2.iter_public_v2_entities(io.BytesIO(trailing)))

    # Embedded pipe shifting column width fails closed.
    shifted = (
        "BOF PUBLIC V2 00000000 20261205 0000002 0000002\n"
        + _v2_line(uei="GOOD00000001")
        + "\n"
        + _v2_line(uei="BAD000000002", legal_name="ACME|INC")
        + "\nEOF PUBLIC V2 00000000 20261205 0000002 0000002\n"
    ).encode("utf-8")
    with pytest.raises(sam_extract.SamExtractError, match="column width drifted"):
        list(v2.iter_public_v2_entities(io.BytesIO(shifted)))

    # Invalid calendar date in listfiles entry fails closed.
    with pytest.raises(sam_extract.SamExtractError, match="Invalid calendar date"):
        v2.select_latest_public_v2(
            {
                "_embedded": {
                    "customS3ObjectSummaryList": [
                        {"displayKey": "SAM_PUBLIC_UTF-8_MONTHLY_V2_20269999.ZIP", "privacy": "Public"}
                    ]
                }
            }
        )

    # Spoofed/mismatched stream sizes still fail closed: zipfile catches CRC-32 mismatch when
    # header file_size is truncated, and _BoundedByteReader enforces the true byte cap even
    # if an underlying stream emits more bytes than declared.
    spoof_path = tmp_path / "spoofed.zip"
    big_payload = (
        "BOF PUBLIC V2 00000000 20261205 0000001 0000001\n"
        + _v2_line(uei="SPOOF0000001", legal_name="X" * 512)
        + "\nEOF PUBLIC V2 00000000 20261205 0000001 0000001\n"
    ).encode("utf-8")
    raw_zip = bytearray(_make_double_zip("SAM_PUBLIC_UTF-8_MONTHLY_V2_20261205.dat", big_payload, double=False))
    import struct

    local_sig = raw_zip.find(b"PK\x03\x04")
    central_sig = raw_zip.find(b"PK\x01\x02")
    raw_zip[local_sig + 22 : local_sig + 26] = struct.pack("<I", 10)
    raw_zip[central_sig + 24 : central_sig + 28] = struct.pack("<I", 10)
    spoof_path.write_bytes(bytes(raw_zip))
    with (
        pytest.raises(sam_extract.SamExtractError, match="malformed|exceeds max_decoded_bytes"),
        v2.open_public_v2_data_stream(spoof_path, max_decoded_bytes=128) as (stream, _),
    ):
        stream.read()

    bounded = io.BufferedReader(
        v2._BoundedByteReader(io.BytesIO(big_payload), max_bytes=128, label="SAM Public V2 data file")
    )
    with pytest.raises(sam_extract.SamExtractError, match="exceeds max_decoded_bytes"):
        bounded.read()


def test_sam_eft_normalization_cutoff_credit_coalesce_and_early_stop(tmp_path, monkeypatch):
    # 1. entity_eft_indicator="" vs None collapse to ONE row on both dedup and DuckDB merge.
    eft_none = _sam_doc("EFTKEY000001", eft=None, updated="2026-12-01", name="NONE COPY")
    eft_blank = _sam_doc("EFTKEY000001", eft="", updated="2026-12-01", name="BLANK FULLER", cage="2ZZ99")
    kept, _, dups = sam_build.dedup_sam_records([eft_none, eft_blank], trigger_day=date(2026, 12, 30))
    assert len(kept) == 1 and kept[0]["entityRegistration"]["legalBusinessName"] == "BLANK FULLER"
    assert sam_build._shape(kept[0])["entity_eft_indicator"] is None
    assert len(dups) == 1 and dups[0]["credited"] is True

    # 2. Missing lastUpdateDate or on-trigger-day duplicates MUST NOT earn credit toward totalRecords!
    missing_a = _sam_doc("MISS00000001", updated="", name="ONE")
    missing_b = _sam_doc("MISS00000001", updated="", name="TWO", cage="99999")
    _, _, missing_dups = sam_build.dedup_sam_records([missing_a, missing_b], trigger_day=date(2026, 12, 30))
    assert missing_dups[0]["credited"] is False

    today_a = _sam_doc("TODAY0000001", updated="2026-12-30", name="ONE")
    today_b = _sam_doc("TODAY0000001", updated="2026-12-30", name="TWO", cage="88888")
    _, _, today_dups = sam_build.dedup_sam_records([today_a, today_b], trigger_day=date(2026, 12, 30))
    assert today_dups[0]["credited"] is False

    # End-to-end anti-skip refusal: totalRecords=2 with missing-date duplicate masks dropped UEI -> fails closed!
    body = json.dumps({"totalRecords": 2, "entityData": [missing_a, missing_b]}).encode("utf-8")
    monkeypatch.setenv("SAM_API_KEY", "fixture-key-secret")
    ev_masked = CaptureEvidence(tmp_path / "ev_masked", "sam-entities")
    orig_masked_t = ev_masked.transport
    monkeypatch.setattr(
        ev_masked,
        "transport",
        lambda *a, **kw: orig_masked_t(httpx.MockTransport(lambda r: httpx.Response(200, content=body)), **kw),
    )
    with pytest.raises(sam_extract.SamExtractError, match="fewer than its totalRecords 2"):
        list(
            sam_build._iter_sam_entities(
                evidence=ev_masked,
                mode="extract",
                registration_status="A",
                since_year=2026,
                until_year=2026,
                year_windows=True,
                max_records=None,
            )
        )

    # 3. public_v2 401/403 through CaptureEvidence raises SamExtractError cleanly.
    for var in sam_build.SAM_API_KEY_ENV_VARS:
        monkeypatch.delenv(var, raising=False)
    ev_401 = CaptureEvidence(tmp_path / "ev401", "sam-entities")
    orig_t = ev_401.transport
    monkeypatch.setattr(
        ev_401, "transport", lambda *a, **kw: orig_t(httpx.MockTransport(lambda r: httpx.Response(401)), **kw)
    )
    with pytest.raises(sam_extract.SamExtractError, match="refused"):
        list(
            sam_build._iter_sam_entities(
                evidence=ev_401,
                mode="public_v2",
                registration_status="A",
                since_year=None,
                until_year=None,
                year_windows=True,
                max_records=None,
            )
        )

    # 4. public_v2 merge COALESCE preserves prior API v4 entity_type_desc & profit_structure_desc
    #    and collapses prior entity_eft_indicator="" with fresh None, while max_records stops early!
    from spicy_regs.transforms.government_source_shapes import SUBJECT_SCHEMAS

    prior_dir = tmp_path / "coalesce"
    prior_dir.mkdir()
    prior_row = {col: None for col in SUBJECT_SCHEMAS["sam_entities"].names}
    prior_row.update(
        {
            "uei": "COAL00000001",
            "entity_eft_indicator": "",
            "legal_business_name": "OLD NAME",
            "entity_type_desc": "Business or Organization",
            "profit_structure_desc": "For Profit Organization",
            "registration_date": date(2026, 1, 15),
            "registration_expiration_date": date(2027, 1, 15),
        }
    )
    pq.write_table(
        pa.Table.from_pylist([prior_row], schema=SUBJECT_SCHEMAS["sam_entities"]),
        prior_dir / "_sam_prior.parquet",
    )
    # Put 3 records in the stream but set max_records=1 and verify the generator stops after 1 record!
    yielded_count = 0

    def _streaming_v2_handler(request: httpx.Request) -> httpx.Response:
        nonlocal yielded_count
        dat = (
            "BOF PUBLIC V2 00000000 20261206 0000003 0000003\n"
            + _v2_line(uei="COAL00000001", legal_name="NEW NAME", structure="2L")
            + "\n"
            + _v2_line(uei="EXTRA0000002", legal_name="SECOND")
            + "\n"
            + _v2_line(uei="EXTRA0000003", legal_name="THIRD")
            + "\nEOF PUBLIC V2 00000000 20261206 0000003 0000003\n"
        ).encode("utf-8")
        return httpx.Response(200, content=_make_double_zip("SAM_PUBLIC_UTF-8_MONTHLY_V2_20261206.dat", dat))

    orig_iter = v2.iter_public_v2_entities

    def _counting_iter(*args, **kwargs):
        nonlocal yielded_count
        for item in orig_iter(*args, **kwargs):
            yielded_count += 1
            yield item

    monkeypatch.setattr(v2, "iter_public_v2_entities", _counting_iter)
    ev_v2 = CaptureEvidence(tmp_path / "ev_v2", "sam-entities")
    orig_t2 = ev_v2.transport
    monkeypatch.setattr(ev_v2, "transport", lambda *a, **kw: orig_t2(httpx.MockTransport(_streaming_v2_handler), **kw))
    out = sam_build.build_sam_entities(
        prior_dir,
        evidence=ev_v2,
        mode="public_v2",
        public_v2_filename="SAM_PUBLIC_UTF-8_MONTHLY_V2_20261206.ZIP",
        max_records=1,
    )
    assert yielded_count == 1  # Stopped early without consuming all 3 rows!
    merged = pq.read_table(out).to_pylist()
    assert len(merged) == 1
    assert merged[0]["entity_eft_indicator"] is None
    assert merged[0]["legal_business_name"] == "NEW NAME"
    assert merged[0]["entity_structure_desc"] == "Corporate Entity (Not Tax Exempt)"
    assert merged[0]["entity_type_desc"] == "Business or Organization"
    assert merged[0]["profit_structure_desc"] == "For Profit Organization"


def test_sam_rollup_public_v2_requests_full_snapshot(monkeypatch, tmp_path):
    for var in ("SAM_SINCE_YEAR", "SAM_UNTIL_YEAR", "SAM_MAX_RECORDS", "SAM_PUBLIC_V2_FILENAME"):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv("SAM_INGEST_MODE", "public_v2")
    captured: dict = {}

    def fake_build(output_dir, **kwargs):
        captured.update(kwargs)
        return output_dir / "sam_entities.parquet"

    monkeypatch.setattr(sam_rollup, "build_sam_entities", fake_build)
    sam_rollup.SamEntitiesRollup().build(tmp_path)
    assert captured["mode"] == "public_v2"
    assert captured["since_year"] is None and captured["until_year"] is None


# --------------------------------------------------------------------------- #
# 3. compact_house_summaries coalesces micro-RGs into coarse row groups
# --------------------------------------------------------------------------- #


def test_compact_house_summaries_coalesces_68_members_into_single_row_group(tmp_path):
    schema = pa.schema(
        [
            pa.field("report_year", pa.int32(), nullable=False),
            pa.field("report_start_month", pa.int8(), nullable=False),
            pa.field("office_name", pa.string(), nullable=False),
            pa.field("amount", pa.int64(), nullable=False),
        ]
    )
    members = []
    for idx in range(68):
        path = tmp_path / f"part-{idx:03d}.parquet"
        pq.write_table(
            pa.Table.from_pylist(
                [
                    {
                        "report_year": 2010 + (idx // 4),
                        "report_start_month": (idx % 4) * 3 + 1,
                        "office_name": f"Office {idx}",
                        "amount": idx * 100,
                    }
                ],
                schema=schema,
            ),
            path,
            compression="zstd",
        )
        members.append(path)

    dest = tmp_path / "compacted.parquet"
    compaction._compact_members_to_single_file(members, dest, expected_schema=schema)
    pf = pq.ParquetFile(dest)
    assert pf.metadata.num_rows == 68
    assert pf.metadata.num_row_groups == 1  # Coalesced from 68 micro-RGs to 1!
    parity = compaction.verify_table_parity(
        members,
        dest,
        expected_schema=schema,
        partition_columns=("report_year", "report_start_month"),
        expected_rows=68,
    )
    assert parity["row_diff_count"] == 0 and parity["schema_diff_count"] == 0


# --------------------------------------------------------------------------- #
# 4. hospital-cost-reports multi-FY cohorts (HOSP10FY{2010..2026}.ZIP)
# --------------------------------------------------------------------------- #


def _hcris_zip(year: int, rpt_rec_num: int, ccn: str, beds: str) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr(
            f"hosp10_{year}_RPT.csv",
            f"{rpt_rec_num},2,{ccn},,1,01/01/{year},12/31/{year},01/01/{year + 2},Y,N,1,00001,,01/01/{year + 2},F,,,01/01/{year + 2}\n",
        )
        zf.writestr(
            f"hosp10_{year}_NMRC.csv",
            f"{rpt_rec_num},S300001,01400,00200,{beds}\n",
        )
        zf.writestr(
            f"hosp10_{year}_alpha.csv",
            f'{rpt_rec_num},S200001,00200,00100,"HOSPITAL {year}"\n',
        )
    return buf.getvalue()


def _hcris_reader(year: int, body: bytes) -> HospitalCostReportArchive:
    return HospitalCostReportArchive(
        io.BytesIO(body),
        sha256="sha256:" + hashlib.sha256(body).hexdigest(),
        byte_size=len(body),
        form="CMS-2552-10",
        year=year,
    )


def test_hospital_cost_reports_url_helpers_and_multi_fy_cohorts(tmp_path, monkeypatch):
    assert hcr.hcris_archive_url(2010) == "https://downloads.cms.gov/FILES/HCRIS/HOSP10FY2010.ZIP"
    assert hcr.hcris_archive_url(2026) == "https://downloads.cms.gov/FILES/HCRIS/HOSP10FY2026.ZIP"
    assert hcr.fiscal_year_range(2010, 2026) == list(range(2010, 2027))
    with pytest.raises(ValueError):
        hcr.hcris_archive_url(2009)
    with pytest.raises(ValueError):
        hcr.fiscal_year_range(2025, 2020)

    body_2010 = _hcris_zip(2010, 1001, "010001", "50")
    body_2024 = _hcris_zip(2024, 2401, "010001", "120")

    files, counts = hcr.build_hospital_cost_report_cohorts(
        [_hcris_reader(2010, body_2010), _hcris_reader(2024, body_2024)],
        tmp_path / "tables",
    )
    assert counts == {
        "hospital_cost_reports": 2,
        "hospital_cost_report_cells": 4,
        "hospital_cost_report_measures": 8,
    }
    reports = pq.read_table(files[0]).to_pylist()
    assert sorted((r["cohort_year"], r["report_id"]) for r in reports) == [(2010, "1001"), (2024, "2401")]
    sha_by_year = {r["cohort_year"]: r["source_archive_sha256"] for r in reports}
    assert sha_by_year[2010] == "sha256:" + hashlib.sha256(body_2010).hexdigest()
    assert sha_by_year[2024] == "sha256:" + hashlib.sha256(body_2024).hexdigest()

    beds = {
        r["report_id"]: (r["value"], r["source_archive_sha256"])
        for r in pq.read_table(files[2]).to_pylist()
        if r["measure"] == "hospital_beds"
    }
    assert beds == {
        "1001": (Decimal("50"), sha_by_year[2010]),
        "2401": (Decimal("120"), sha_by_year[2024]),
    }

    # Negative controls: duplicate cohort year and duplicate report_id across cohorts refuse.
    with pytest.raises(ValueError, match="Repeated hospital cohort year"):
        hcr.build_hospital_cost_report_cohorts(
            [_hcris_reader(2010, body_2010), _hcris_reader(2010, _hcris_zip(2010, 1002, "010002", "10"))],
            tmp_path / "dup-year",
        )
    with pytest.raises(ValueError, match="Repeated hospital report identity"):
        hcr.build_hospital_cost_report_cohorts(
            [_hcris_reader(2010, body_2010), _hcris_reader(2024, _hcris_zip(2024, 1001, "010001", "80"))],
            tmp_path / "dup-id",
        )

    # Pipeline acquire + multi-cohort generation build (404 future FY recorded, 403 fails closed).
    archives = {
        hcr.hcris_archive_url(2010): body_2010,
        hcr.hcris_archive_url(2024): body_2024,
    }

    def hcris_handler(request: httpx.Request) -> httpx.Response:
        assert request.headers.get("user-agent")
        url = str(request.url)
        if url in archives:
            return httpx.Response(200, content=archives[url])
        return httpx.Response(404)

    # Re-run cleanly with 2024 present, 2025 explicitly allowlisted, and 2026 (current/unreleased FY) -> unavailable_years.
    selection = hcr_pipeline.acquire_cohorts(
        tmp_path / "downloads",
        start_year=2024,
        end_year=2026,
        allow_missing_years=(2025,),
        current_fiscal_year=2026,
        transport=httpx.MockTransport(hcris_handler),
    )
    assert [c["year"] for c in selection["cohorts"]] == [2024]
    assert selection["unavailable_years"] == [2025, 2026]

    # Historical fiscal-year 404 (year < current_fiscal_year) fails closed!
    with pytest.raises(ValueError, match="historical archive missing.*FY2023"):
        hcr_pipeline.acquire_cohorts(
            tmp_path / "hist404",
            start_year=2023,
            end_year=2024,
            current_fiscal_year=2026,
            transport=httpx.MockTransport(hcris_handler),
        )

    # --acquire refuses an existing build/ directory BEFORE downloading any ZIP!
    existing_out = tmp_path / "existing-cli"
    (existing_out / "build").mkdir(parents=True)
    with pytest.raises(ValueError, match="fresh hospital build output directory"):
        hcr_pipeline.main(
            ["--acquire", "--start-year", "2024", "--end-year", "2024", "--output-dir", str(existing_out)]
        )

    with pytest.raises(httpx.HTTPStatusError):
        hcr_pipeline.acquire_cohorts(
            tmp_path / "forbidden",
            start_year=2024,
            end_year=2024,
            transport=httpx.MockTransport(lambda r: httpx.Response(403)),
        )

    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(tmp_path / "raw"))
    multi_selection = {
        "cohorts": [
            {
                "original": str(tmp_path / "y2010.zip"),
                "sha256": sha_by_year[2010],
                "byte_size": len(body_2010),
                "form": "CMS-2552-10",
                "year": 2010,
                "source_url": hcr.hcris_archive_url(2010),
            },
            {
                "original": str(tmp_path / "y2024.zip"),
                "sha256": sha_by_year[2024],
                "byte_size": len(body_2024),
                "form": "CMS-2552-10",
                "year": 2024,
                "source_url": hcr.hcris_archive_url(2024),
            },
        ],
        "unavailable_years": [2026],
        "measures": list(hcr.MEASURES),
    }
    (tmp_path / "y2010.zip").write_bytes(body_2010)
    (tmp_path / "y2024.zip").write_bytes(body_2024)
    built = hcr_pipeline.build(multi_selection, tmp_path / "multi-gen")
    assert built["row_counts"]["hospital_cost_reports"] == 2
    events = [json.loads(line) for line in (Path(built["evidence"]) / "journal.jsonl").read_text().splitlines()]
    [sel_event] = [e for e in events if e["event"] == "hospital-selection"]
    assert sel_event["unavailable_years"] == [2026]
