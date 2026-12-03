"""Offline unit tests for scripts/rebuild_congress_revisions.py (retained-source cutover bootstrap)."""

from __future__ import annotations

from datetime import date, timedelta
import hashlib
import io
import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from rulespec_artifacts import (
    ArtifactInput,
    MemberDescriptor,
    Producer,
    build_artifact_root,
    canonical_json_bytes,
    write_member_manifest,
)
from spicy_docs.schemas.congress_activity_tables import shape_amendment
from spicy_docs.schemas.congress_index_tables import shape_nomination, shape_treaty
from spicy_docs.transport.http import RetryableHTTPStatusError

from scripts import rebuild_congress_revisions as cutover
from spicy_regs.congress_revisions import revision_sha256, select_current_rows
from spicy_regs.source_evidence import SourceEvidenceError
from spicy_regs.sources import publication
from spicy_regs.transforms.build_amendments import (
    CHECKED_THROUGH_KEY,
    DETAIL_REFUSED_KEY,
    build_amendments,
)
from spicy_regs.transforms.table_merge import prior_scratch_path
from tests.test_incremental_rollups import PageStubReader, no_download


# --------------------------------------------------------------------------- #
# Synthetic immutable R2 fixture builder (exercises exact cryptographic checks)
# --------------------------------------------------------------------------- #
class _FakeR2Objects:
    """In-memory R2 object store built with real rulespec_artifacts roots and manifests."""

    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}
        self.fetch_counts: dict[str, int] = {}

    def put(self, key: str, raw: bytes) -> tuple[str, int]:
        clean = key.lstrip("/")
        self.objects[clean] = raw
        return "sha256:" + hashlib.sha256(raw).hexdigest(), len(raw)

    def fetch(self, key: str) -> bytes:
        clean = key.lstrip("/")
        self.fetch_counts[clean] = self.fetch_counts.get(clean, 0) + 1
        if clean not in self.objects:
            raise KeyError(f"FakeR2 missing object: {clean}")
        return self.objects[clean]

    def add_source_evidence(
        self,
        family: str,
        captures: list[tuple[str, dict[str, Any]]],
        *,
        evidence_version: int | None = 2,
        extra_events: list[dict[str, Any]] | None = None,
    ) -> dict[str, str]:
        """Store blob objects, manifest, journal.jsonl, and signed source-evidence artifact.json."""
        journal_lines: list[dict[str, Any]] = [{"event": "run", "family": family}]
        members: list[MemberDescriptor] = []
        seen_members: set[str] = set()

        for idx, (url, payload) in enumerate(captures):
            blob_raw = json.dumps(payload, sort_keys=True).encode("utf-8")
            sha, size = self.put("source-evidence/blobs/sha256/" + hashlib.sha256(blob_raw).hexdigest(), blob_raw)
            member_key = "blobs/sha256/" + sha.removeprefix("sha256:")
            if member_key not in seen_members:
                seen_members.add(member_key)
                members.append(
                    MemberDescriptor(
                        object_key=member_key,
                        role="raw-response",
                        media_type="application/json",
                        byte_size=size,
                        sha256=sha,
                    )
                )
            ev: dict[str, Any] = {
                "event": "capture",
                "method": "GET",
                "requested_url": url,
                "status_code": 200,
                "sha256": sha,
                "byte_size": size,
                "content_encoding": "identity",
                "observed_at": f"2026-11-01T00:00:{idx:02d}Z",
            }
            if evidence_version is not None:
                ev["body_retained"] = True
                ev["response_complete"] = True
                ev["blob_member"] = member_key
            journal_lines.append(ev)

        if extra_events:
            journal_lines.extend(extra_events)

        journal_raw = ("\n".join(json.dumps(line) for line in journal_lines) + "\n").encode("utf-8")
        j_sha = "sha256:" + hashlib.sha256(journal_raw).hexdigest()
        members.append(
            MemberDescriptor(
                object_key="journal.jsonl",
                role="journal",
                media_type="application/x-ndjson",
                byte_size=len(journal_raw),
                sha256=j_sha,
            )
        )

        manifest_buf = io.BytesIO()
        manifest_ref = write_member_manifest(
            manifest_buf,
            scope_kind="global",
            scope_id=family,
            object_key="manifests/members-000001.json",
            members=sorted(members, key=lambda m: m.object_key),
        )
        manifest_raw = manifest_buf.getvalue()

        spec: dict[str, Any] = {"family": family, "outcome": "build-complete"}
        if evidence_version is not None:
            spec["evidence_version"] = evidence_version
        root = build_artifact_root(
            kind="spicy-regs-source-evidence",
            producer=Producer(
                product="spicy-regs-test",
                implementation_id="urn:spicy:test:producer:sha256:" + "a" * 64,
                verifier_id="urn:spicy:test:verifier",
                verifier_version="1.0.0",
                verifier_implementation_id="urn:spicy:test:verifier:sha256:" + "b" * 64,
            ),
            spec=spec,
            manifests=(manifest_ref,),
            inputs=(),
        )
        root_raw = canonical_json_bytes(root)
        dig = str(root["artifactDigest"])
        prefix = "source-evidence/" + dig.removeprefix("sha256:")
        self.put(f"{prefix}/artifact.json", root_raw)
        self.put(f"{prefix}/manifests/members-000001.json", manifest_raw)
        self.put(f"{prefix}/journal.jsonl", journal_raw)
        return {"role": "source-evidence", "logicalId": str(root["logicalId"]), "artifactDigest": dig}

    def add_generation(
        self,
        family: str,
        *,
        prior: dict[str, str] | None = None,
        source_evidence: dict[str, str] | None = None,
        parquet_bytes: bytes | None = None,
        hop_tag: str = "h0",
    ) -> dict[str, Any]:
        """Store a generation artifact.json (and optional parquet member) and return its index family entry."""
        inputs: list[ArtifactInput] = []
        if prior is not None:
            inputs.append(
                ArtifactInput(
                    role="prior-generation",
                    logical_id=prior["logicalId"],
                    artifact_digest=prior["artifactDigest"],
                )
            )
        if source_evidence is not None:
            inputs.append(
                ArtifactInput(
                    role="source-evidence",
                    logical_id=source_evidence["logicalId"],
                    artifact_digest=source_evidence["artifactDigest"],
                )
            )
        members: list[MemberDescriptor] = []
        table_name = f"{family}.parquet"
        p_sha = ""
        p_size = 0
        if parquet_bytes is not None:
            p_sha = "sha256:" + hashlib.sha256(parquet_bytes).hexdigest()
            p_size = len(parquet_bytes)
            members.append(
                MemberDescriptor(
                    object_key=table_name,
                    role="table",
                    media_type="application/vnd.apache.parquet",
                    byte_size=p_size,
                    sha256=p_sha,
                )
            )
        manifest_buf = io.BytesIO()
        manifest_ref = write_member_manifest(
            manifest_buf,
            scope_kind="global",
            scope_id=family,
            object_key="manifests/members-000001.json",
            members=members,
        )
        manifest_raw = manifest_buf.getvalue()
        hop_hex = hashlib.sha256(hop_tag.encode()).hexdigest()
        root = build_artifact_root(
            kind="spicy-regs-rollup-generation",
            producer=Producer(
                product="spicy-regs-test",
                implementation_id=f"urn:spicy:test:producer:sha256:{hop_hex}",
                verifier_id="urn:spicy:test:verifier",
                verifier_version="1.0.0",
                verifier_implementation_id="urn:spicy:test:verifier:sha256:" + "b" * 64,
            ),
            spec={"family": family, "publicationStatus": "complete-family", "tables": {table_name: {"hop": hop_tag}}},
            manifests=(manifest_ref,),
            inputs=tuple(inputs),
        )
        root_raw = canonical_json_bytes(root)
        dig = str(root["artifactDigest"])
        prefix = f"generations/{family}/{dig.removeprefix('sha256:')}"
        self.put(f"{prefix}/artifact.json", root_raw)
        self.put(f"{prefix}/manifests/members-000001.json", manifest_raw)
        tables_entry: dict[str, Any] = {}
        if parquet_bytes is not None:
            self.put(f"{prefix}/{table_name}", parquet_bytes)
            tables_entry[table_name] = {
                "sha256": p_sha,
                "byteSize": p_size,
                "rows": pq.ParquetFile(pa.BufferReader(parquet_bytes)).metadata.num_rows,
                "columns": [[f.name, "VARCHAR"] for f in pq.read_schema(pa.BufferReader(parquet_bytes))],
            }
        return {
            "logicalId": str(root["logicalId"]),
            "artifactDigest": dig,
            "prefix": prefix,
            "tables": tables_entry,
        }

    def set_index(self, families: dict[str, dict[str, Any]]) -> dict[str, Any]:
        index = {
            "format": "spicy-regs-publication",
            "version": 2,
            "families": families,
        }
        self.put(publication.INDEX_V2_KEY, json.dumps(index).encode("utf-8"))
        return index


def _write_pre_revision_parquet(
    rows: list[dict[str, Any]],
    columns: list[tuple[str, pa.DataType]],
    *,
    metadata: dict[str, str] | None = None,
) -> bytes:
    schema = pa.schema(columns)
    if metadata:
        schema = schema.with_metadata({k.encode(): v.encode() for k, v in metadata.items()})
    filled = [{col: row.get(col) for col, _ in columns} for row in rows]
    tbl = pa.Table.from_pylist(filled, schema=schema)
    sink = pa.BufferOutputStream()
    pq.write_table(tbl, sink, compression="zstd")
    return sink.getvalue().to_pybytes()


def _amendment_list_item(
    congress: int,
    number: int,
    stamp: str,
    *,
    purpose: str = "Purpose text",
    amdt_type: str = "SAMDT",
) -> dict[str, Any]:
    return {
        "congress": congress,
        "type": amdt_type,
        "number": str(number),
        "purpose": purpose,
        "updateDate": stamp,
        "url": f"https://api.congress.gov/v3/amendment/{congress}/{amdt_type.lower()}/{number}?format=json",
    }


def _amendment_detail_item(
    congress: int,
    number: int,
    *,
    sponsor: str = "S000001",
    bill: tuple[int, str, str] = (112, "S", "1"),
    update_date: str | None = None,
    amdt_type: str = "SAMDT",
) -> dict[str, Any]:
    detail: dict[str, Any] = {
        "congress": congress,
        "type": amdt_type,
        "number": str(number),
        "sponsors": [{"bioguideId": sponsor, "fullName": f"Sen. {sponsor}", "party": "D"}],
        "amendedBill": {"congress": bill[0], "type": bill[1], "number": bill[2]},
        "chamber": "Senate" if amdt_type.upper() == "SAMDT" else "House",
    }
    if update_date is not None:
        detail["updateDate"] = update_date
    return detail


def _pre_revision_amendments_bytes(
    rows: list[dict[str, Any]],
    *,
    checked_through: dict[str, str],
    detail_refused: dict[str, dict[str, Any]] | None = None,
) -> bytes:
    cols = [
        ("amendment_id", pa.string()),
        ("congress", pa.string()),
        ("amendment_type", pa.string()),
        ("amendment_number", pa.string()),
        ("purpose", pa.string()),
        ("description", pa.string()),
        ("proposed_date", pa.string()),
        ("submitted_date", pa.string()),
        ("chamber", pa.string()),
        ("update_date", pa.string()),
        ("latest_action_date", pa.string()),
        ("latest_action_text", pa.string()),
        ("sponsor_bioguide_id", pa.string()),
        ("sponsor_full_name", pa.string()),
        ("sponsor_party", pa.string()),
        ("amended_bill_id", pa.string()),
        ("amended_amendment_id", pa.string()),
    ]
    meta = {CHECKED_THROUGH_KEY: json.dumps(checked_through, sort_keys=True, separators=(",", ":"))}
    if detail_refused:
        meta[DETAIL_REFUSED_KEY] = json.dumps(detail_refused, sort_keys=True, separators=(",", ":"))
    return _write_pre_revision_parquet(rows, cols, metadata=meta)


def _http_status_err(status_code: int, url: str) -> RetryableHTTPStatusError:
    req = httpx.Request("GET", f"{url}?api_key=SECRET_KEY_123")
    resp = httpx.Response(status_code, request=req, text='{"error":"MemberTerm DoesNotExist"}')
    return RetryableHTTPStatusError(
        f"HTTP {status_code} for {url}?api_key=SECRET_KEY_123", request=req, response=resp
    )


class _StubLiveReader(PageStubReader):
    """Offline Congress.gov API reader for gap-fill, checkpoint resume, and 5xx/429 fault tests."""

    def __init__(
        self,
        *,
        list_by_path: dict[str, list[dict[str, Any]]] | None = None,
        details_by_path: dict[str, dict[str, Any]] | None = None,
        committees_by_path: dict[str, list[dict[str, Any]]] | None = None,
        hearings_by_path: dict[str, list[dict[str, Any]]] | None = None,
        fail_status_by_suffix: dict[str, int] | None = None,
    ) -> None:
        super().__init__()
        self.api_key = "SECRET_KEY_123"
        self.list_by_path = list_by_path or {}
        self.details_by_path = details_by_path or {}
        self.committees_by_path = committees_by_path or {}
        self.hearings_by_path = hearings_by_path or {}
        self.fail_status_by_suffix = fail_status_by_suffix or {}
        self.list_calls: list[str] = []
        self.detail_calls: list[str] = []

    def records(self, route: Any, url: str, *, max_pages: int = 100):
        path = url.split("/v3/", 1)[1].split("?", 1)[0]
        if route.name in ("amendment", "nomination", "treaty"):
            self.list_calls.append(path)
            recs = self.list_by_path.get(path, [])
            return iter((SimpleNamespace(records=tuple(recs), declared_count=len(recs)),))
        self.detail_calls.append(path)
        for suffix, status in self.fail_status_by_suffix.items():
            if path.endswith(suffix):
                raise _http_status_err(status, f"https://api.congress.gov/v3/{path}")
        if route.name == "nomination-committees":
            items = self.committees_by_path.get(path.removesuffix("/committees"), [])
            return iter((SimpleNamespace(records=tuple(items), declared_count=len(items)),))
        if route.name == "nomination-hearings":
            items = self.hearings_by_path.get(path.removesuffix("/hearings"), [])
            return iter((SimpleNamespace(records=tuple(items), declared_count=len(items)),))
        rec = self.details_by_path.get(path)
        return iter((SimpleNamespace(records=(rec,) if rec is not None else (), declared_count=1 if rec else 0),))


# --------------------------------------------------------------------------- #
# 1. Amendments: lineage replay, multi-revision retention, gap-only live fetch,
#    checkpoint resume, #405 5xx refusal preservation, and #390 builder handoff
# --------------------------------------------------------------------------- #
def test_amendments_retained_replay_multi_revision_gap_fill_checkpoint_and_5xx_preservation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake_r2 = _FakeR2Objects()
    run_today = date(2026, 12, 2)

    # Hop 0 (un-evidenced original 119th seed): no source-evidence input!
    hop0 = fake_r2.add_generation("amendments", hop_tag="h0")

    # Hop 1 (legacy v1 source-evidence without evidence_version): 112th list + 112-samdt-100 T1 detail.
    a112_100_t1 = _amendment_list_item(112, 100, "2020-12-01T10:00:00Z", purpose="Original purpose")
    a112_3338 = _amendment_list_item(112, 3338, "2020-12-05T19:37:27Z", purpose="Broken upstream 3338")
    a112_3339 = _amendment_list_item(112, 3339, "2020-12-05T21:06:52Z", purpose="Broken upstream 3339")
    d112_100_t1 = _amendment_detail_item(112, 100, sponsor="S100OLD", bill=(112, "S", "10"), update_date="2020-12-01T10:00:00Z")
    se1 = fake_r2.add_source_evidence(
        "amendments",
        [
            ("https://api.congress.gov/v3/amendment/112?format=json&limit=250", {"amendments": [a112_100_t1, a112_3338, a112_3339]}),
            ("https://api.congress.gov/v3/amendment/112/samdt/100?format=json", {"amendment": d112_100_t1}),
        ],
        evidence_version=None,
    )
    hop1 = fake_r2.add_generation("amendments", prior=hop0, source_evidence=se1, hop_tag="h1")

    # Hop 2 (v2 source-evidence): 112-samdt-100 updated to T2 with new detail -> proves multi-revision preservation!
    a112_100_t2 = _amendment_list_item(112, 100, "2020-12-10T12:00:00Z", purpose="Updated purpose T2")
    d112_100_t2 = _amendment_detail_item(112, 100, sponsor="S100NEW", bill=(112, "S", "10"), update_date="2020-12-10T12:00:00Z")
    se2 = fake_r2.add_source_evidence(
        "amendments",
        [
            ("https://api.congress.gov/v3/amendment/112?format=json&limit=250", {"amendments": [a112_100_t2]}),
            ("https://api.congress.gov/v3/amendment/112/samdt/100?format=json", {"amendment": d112_100_t2}),
        ],
        evidence_version=2,
    )

    # Live pre-revision Parquet holds all 4 logical keys (119th seed + 3 from 112th) + #405 refusal metadata.
    a119_1_list = _amendment_list_item(119, 1, "2026-09-01T00:00:00Z", purpose="119th seed", amdt_type="HAMDT")
    a119_1_detail = _amendment_detail_item(119, 1, sponsor="H119001", bill=(119, "HR", "1"), amdt_type="HAMDT")
    live_rows = [
        shape_amendment({**a119_1_list, **a119_1_detail}),
        shape_amendment({**a112_100_t2, **d112_100_t2}),
        shape_amendment(a112_3338),
        shape_amendment(a112_3339),
    ]
    live_refused = {
        "112:samdt:3338": {"observed_at": "2026-12-02", "status_code": 500, "update_date": "2020-12-05T19:37:27Z"},
        "112:samdt:3339": {"observed_at": "2026-12-02", "status_code": 500, "update_date": "2020-12-05T21:06:52Z"},
    }
    live_parquet_bytes = _pre_revision_amendments_bytes(
        live_rows,
        checked_through={"112": "2026-12-02", "119": "2026-12-02"},
        detail_refused=live_refused,
    )
    hop2 = fake_r2.add_generation(
        "amendments", prior=hop1, source_evidence=se2, parquet_bytes=live_parquet_bytes, hop_tag="h2"
    )
    fake_r2.set_index({"amendments": hop2})

    out_dir = tmp_path / "cutover"
    store = cutover.R2ArtifactStore(base_url="https://r2.test", cache_dir=out_dir / "_cache", fetch=fake_r2.fetch)

    # A. --dry-run audits all 3 hops with ZERO Congress API calls and exact gap counts.
    dry = cutover.rebuild_family("amendments", output_dir=out_dir, store=store, dry_run=True, today=run_today)
    assert dry["lineage_hops"] == 3
    assert dry["evidenced_hops"] == 2
    assert dry["gap_plan"]["live_row_count"] == 4
    assert dry["gap_plan"]["replayed_current_count"] == 3
    assert dry["gap_plan"]["replayed_revision_count"] == 4  # 2 revisions for 112-samdt-100 + 3338 + 3339
    assert dry["gap_plan"]["multi_revision_key_count"] == 1
    assert dry["gap_plan"]["list_gap_congresses"] == [119]
    assert dry["gap_plan"]["detail_gap_key_count"] == 1
    assert dry["gap_plan"]["known_refused_in_cooldown"] == ["112:samdt:3338", "112:samdt:3339"]
    assert not (out_dir / "amendments.parquet").exists()

    # B. Bounded run (max_live_details=0) checkpoints Congress 119 list and fails closed without writing final output.
    reader_part1 = _StubLiveReader(
        list_by_path={"amendment/119": [a119_1_list]},
        details_by_path={"amendment/119/hamdt/1": a119_1_detail},
    )
    with pytest.raises(cutover.CutoverIncompleteError, match="remaining"):
        cutover.rebuild_family(
            "amendments",
            output_dir=out_dir,
            store=store,
            reader=reader_part1,
            max_live_details=0,
            today=run_today,
        )
    assert reader_part1.list_calls == ["amendment/119"]
    assert reader_part1.detail_calls == []
    assert not (out_dir / "amendments.parquet").exists()

    # C. Resumed run reuses Congress 119 list checkpoint (0 list calls!), live-fetches ONLY 119-hamdt-1 detail!
    reader_part2 = _StubLiveReader(
        list_by_path={"amendment/119": [a119_1_list]},
        details_by_path={"amendment/119/hamdt/1": a119_1_detail},
    )
    res = cutover.rebuild_family(
        "amendments", output_dir=out_dir, store=store, reader=reader_part2, today=run_today
    )
    assert reader_part2.list_calls == [], "Congress 119 list must resume from disk checkpoint"
    assert reader_part2.detail_calls == ["amendment/119/hamdt/1"], (
        "Must live-fetch ONLY the un-evidenced gap key (never re-fetching retained or cooldown-refused keys)"
    )
    assert res["parity"]["live_logical_keys"] == 4
    assert res["parity"]["rebuilt_logical_keys"] == 4
    assert res["parity"]["total_rows"] == 5  # 2 revisions for 112-samdt-100 + 112-samdt-3338 + 3339 + 119-hamdt-1
    assert res["parity"]["multi_revision_keys"] == 1
    assert res["parity"]["detail_refused_keys"] == ["112:samdt:3338", "112:samdt:3339"]

    rebuilt_path = Path(res["output_parquet"])
    rebuilt_rows = pq.read_table(rebuilt_path).to_pylist()
    revs_100 = sorted(
        (r["update_date"], r["purpose"], r["sponsor_bioguide_id"], r["detail_read"])
        for r in rebuilt_rows
        if r["amendment_id"] == "112-samdt-100"
    )
    assert revs_100 == [
        ("2020-12-01T10:00:00Z", "Original purpose", "S100OLD", "true"),
        ("2020-12-10T12:00:00Z", "Updated purpose T2", "S100NEW", "true"),
    ]
    current = select_current_rows(rebuilt_rows, "amendments")
    assert current[("119-hamdt-1",)]["sponsor_bioguide_id"] == "H119001"
    assert current[("119-hamdt-1",)]["source_revision_sha256"] == revision_sha256(
        "amendments", list_record=a119_1_list, detail_record=a119_1_detail
    )
    assert current[("112-samdt-3338",)]["detail_read"] == "false"
    assert current[("112-samdt-3339",)]["detail_read"] == "false"

    # D. Verify #390's incremental build_amendments cleanly accepts the cutover Parquet via as_builder_input!
    from spicy_regs.congress_tables import as_builder_input

    followup_dir = tmp_path / "followup"
    followup_dir.mkdir()
    prior_file = prior_scratch_path(followup_dir, "amendments")
    as_builder_input("amendments", [rebuilt_path], prior_file)
    monkeypatch.setenv("BILL_FAMILY_CONGRESSES", "112,119")
    monkeypatch.delenv("AMENDMENTS_SINCE", raising=False)
    monkeypatch.delenv("AMENDMENTS_UNTIL", raising=False)
    empty_reader = _StubLiveReader()
    followup_out = build_amendments(followup_dir, reader=empty_reader, max_details=10, download_prior=no_download)
    assert empty_reader.detail_calls == [], "112:samdt:3338 & 3339 stay in cooldown on follow-up run"
    assert pq.read_table(followup_out).num_rows == 5


# --------------------------------------------------------------------------- #
# 2. Amendments 5xx refusal resilience & fail-closed 429 / outage guards
# --------------------------------------------------------------------------- #
def test_amendments_gap_fill_5xx_cooldown_expiry_and_fail_closed_429_and_outage(tmp_path: Path) -> None:
    fake_r2 = _FakeR2Objects()
    a112_3339 = _amendment_list_item(112, 3339, "2020-12-05T21:06:52Z")
    a119_1 = _amendment_list_item(119, 1, "2026-09-01T00:00:00Z", amdt_type="HAMDT")
    a119_1_d = _amendment_detail_item(119, 1, sponsor="H1", bill=(119, "HR", "1"), amdt_type="HAMDT")
    se = fake_r2.add_source_evidence(
        "amendments",
        [("https://api.congress.gov/v3/amendment/112?format=json&limit=250", {"amendments": [a112_3339]})],
    )
    live_bytes = _pre_revision_amendments_bytes(
        [shape_amendment(a112_3339), shape_amendment({**a119_1, **a119_1_d})],
        checked_through={"112": "2026-12-02", "119": "2026-12-02"},
        detail_refused={
            "112:samdt:3339": {"observed_at": "2026-12-02", "status_code": 500, "update_date": "2020-12-05T21:06:52Z"}
        },
    )
    gen = fake_r2.add_generation("amendments", source_evidence=se, parquet_bytes=live_bytes)
    fake_r2.set_index({"amendments": gen})

    # A. Expired cooldown (+7 days): re-probes 3339 (still 500) + succeeds on 119-hamdt-1 -> refreshes observed_at!
    out_exp = tmp_path / "exp"
    store_exp = cutover.R2ArtifactStore(base_url="https://r2.test", cache_dir=out_exp / "_cache", fetch=fake_r2.fetch)
    later = date(2026, 12, 2) + timedelta(days=7)
    reader_exp = _StubLiveReader(
        list_by_path={"amendment/119": [a119_1]},
        details_by_path={"amendment/119/hamdt/1": a119_1_d},
        fail_status_by_suffix={"112/samdt/3339": 500},
    )
    res_exp = cutover.rebuild_family("amendments", output_dir=out_exp, store=store_exp, reader=reader_exp, today=later)
    assert "112:samdt:3339" in res_exp["gap_fill"]["live_details_refused_5xx"]
    refused_meta = json.loads(
        (pq.read_metadata(Path(res_exp["output_parquet"])).metadata or {})[DETAIL_REFUSED_KEY.encode()]
    )
    assert refused_meta["112:samdt:3339"]["observed_at"] == later.isoformat()

    # B. HTTP 429 fails closed immediately without writing output.
    out_429 = tmp_path / "case429"
    store_429 = cutover.R2ArtifactStore(base_url="https://r2.test", cache_dir=out_429 / "_cache", fetch=fake_r2.fetch)
    reader_429 = _StubLiveReader(
        list_by_path={"amendment/119": [a119_1]},
        fail_status_by_suffix={"119/hamdt/1": 429},
    )
    with pytest.raises(RetryableHTTPStatusError):
        cutover.rebuild_family(
            "amendments", output_dir=out_429, store=store_429, reader=reader_429, today=date(2026, 12, 2)
        )
    assert not (out_429 / "amendments.parquet").exists()

    # C. New 500 with 0 healthy siblings fails closed as outage.
    out_500 = tmp_path / "case500"
    store_500 = cutover.R2ArtifactStore(base_url="https://r2.test", cache_dir=out_500 / "_cache", fetch=fake_r2.fetch)
    reader_500 = _StubLiveReader(
        list_by_path={"amendment/119": [a119_1]},
        fail_status_by_suffix={"119/hamdt/1": 500},
    )
    with pytest.raises(RetryableHTTPStatusError):
        cutover.rebuild_family(
            "amendments", output_dir=out_500, store=store_500, reader=reader_500, today=date(2026, 12, 2)
        )
    assert not (out_500 / "amendments.parquet").exists()


# --------------------------------------------------------------------------- #
# 3. Nominations: committees/hearings pagination & dedupe, same-date enrichment
#    upgrade, multi-revision retention, orphan detail resolution, gap-only fetch
# --------------------------------------------------------------------------- #
def test_nominations_replay_relationships_orphan_detail_and_gap_only_fetch(tmp_path: Path) -> None:
    fake_r2 = _FakeR2Objects()

    def _nom(congress: int, num: str, stamp: str, *, desc: str = "Nominee") -> dict[str, Any]:
        return {
            "citation": f"PN{num}",
            "congress": congress,
            "number": int(num.split("-")[0]),
            "partNumber": num.split("-")[1] if "-" in num else "00",
            "description": desc,
            "organization": "Department of State",
            "receivedDate": "2025-01-20",
            "nominationType": {"isCivilian": True, "isMilitary": False},
            "latestAction": {"actionDate": "2025-02-01", "text": "Referred"},
            "updateDate": stamp,
            "url": f"https://api.congress.gov/v3/nomination/{congress}/{num}?format=json",
        }

    pn100_t1 = _nom(118, "100", "2025-02-01T10:00:00Z", desc="PN100 v1")
    pn100_t2 = _nom(118, "100", "2025-03-01T10:00:00Z", desc="PN100 v2")
    pn200_list = _nom(118, "200", "2025-02-02T10:00:00Z", desc="PN200 list-only")
    pn300_119 = _nom(119, "300", "2026-01-10T10:00:00Z", desc="PN300 orphan detail")
    pn400_119 = _nom(119, "400", "2026-01-11T10:00:00Z", desc="PN400 seed gap")

    comm_p1 = [{"systemCode": "ssfr00", "name": "Foreign Relations"}]
    comm_p2 = [{"systemCode": "ssas00", "name": "Armed Services"}]
    hear_100 = [{"citation": "S.Hrg. 118-10", "chamber": "Senate", "jacketNumber": 55001}]

    hop0 = fake_r2.add_generation("nominations", hop_tag="h0")

    # Hop 1: PN100 T1 detail WITHOUT committees/hearings (older schema) + PN200 list-only.
    se1 = fake_r2.add_source_evidence(
        "nominations",
        [
            ("https://api.congress.gov/v3/nomination/118?format=json&limit=250", {"nominations": [pn100_t1, pn200_list]}),
            ("https://api.congress.gov/v3/nomination/118/100?format=json&limit=1", {"nomination": pn100_t1}),
        ],
        evidence_version=None,
    )
    hop1 = fake_r2.add_generation("nominations", prior=hop0, source_evidence=se1, hop_tag="h1")

    # Hop 2: PN100 re-read at SAME T1 WITH paginated committees (incl. duplicate retry URL!) + empty hearings.
    se2 = fake_r2.add_source_evidence(
        "nominations",
        [
            ("https://api.congress.gov/v3/nomination/118/100?format=json&limit=1", {"nomination": pn100_t1}),
            ("https://api.congress.gov/v3/nomination/118/100/committees?format=json&limit=250", {"committees": comm_p1}),
            ("https://api.congress.gov/v3/nomination/118/100/committees?format=json&limit=250", {"committees": comm_p1}),
            ("https://api.congress.gov/v3/nomination/118/100/committees?offset=250&limit=250&format=json", {"committees": comm_p2}),
            ("https://api.congress.gov/v3/nomination/118/100/hearings?format=json&limit=250", {"hearings": []}),
        ],
        evidence_version=2,
    )
    hop2 = fake_r2.add_generation("nominations", prior=hop1, source_evidence=se2, hop_tag="h2")

    # Hop 3: PN100 updated to T2 with hearing + orphan detail for PN300 (list was in un-evidenced hop0).
    se3 = fake_r2.add_source_evidence(
        "nominations",
        [
            ("https://api.congress.gov/v3/nomination/118?format=json&limit=250", {"nominations": [pn100_t2]}),
            ("https://api.congress.gov/v3/nomination/118/100?format=json&limit=1", {"nomination": pn100_t2}),
            ("https://api.congress.gov/v3/nomination/118/100/committees?format=json&limit=250", {"committees": comm_p1}),
            ("https://api.congress.gov/v3/nomination/118/100/hearings?format=json&limit=250", {"hearings": hear_100}),
            ("https://api.congress.gov/v3/nomination/119/300?format=json&limit=1", {"nomination": pn300_119}),
            ("https://api.congress.gov/v3/nomination/119/300/committees?format=json&limit=250", {"committees": comm_p1}),
            ("https://api.congress.gov/v3/nomination/119/300/hearings?format=json&limit=250", {"hearings": []}),
        ],
        evidence_version=2,
    )

    # Pre-revision live R2 nominations Parquet (matching live schema: no detail_read column!).
    def _pre_nom_row(listed: dict[str, Any], detail: dict[str, Any] | None) -> dict[str, Any]:
        shaped = shape_nomination(listed, detail)
        return {
            "nomination_id": shaped["nomination_id"],
            "citation": shaped["citation"],
            "congress": shaped["congress"],
            "number": shaped["number"],
            "part_number": shaped["part_number"],
            "description": shaped["description"],
            "organization": shaped["organization"],
            "received_date": shaped["received_date"],
            "is_civilian": True,
            "is_military": False,
            "latest_action_date": shaped["latest_action_date"],
            "latest_action_text": shaped["latest_action_text"],
            "update_date": shaped["update_date"],
            "committees_json": shaped["committees_json"],
            "hearings_json": shaped["hearings_json"],
        }

    live_nom_cols = [
        ("nomination_id", pa.string()),
        ("citation", pa.string()),
        ("congress", pa.string()),
        ("number", pa.string()),
        ("part_number", pa.string()),
        ("description", pa.string()),
        ("organization", pa.string()),
        ("received_date", pa.string()),
        ("is_civilian", pa.bool_()),
        ("is_military", pa.bool_()),
        ("latest_action_date", pa.string()),
        ("latest_action_text", pa.string()),
        ("update_date", pa.string()),
        ("committees_json", pa.string()),
        ("hearings_json", pa.string()),
    ]
    live_nom_bytes = _write_pre_revision_parquet(
        [
            _pre_nom_row(pn100_t2, {**pn100_t2, "committee_records": comm_p1, "hearing_records": hear_100}),
            _pre_nom_row(pn200_list, None),
            _pre_nom_row(pn300_119, {**pn300_119, "committee_records": comm_p1, "hearing_records": []}),
            _pre_nom_row(pn400_119, {**pn400_119, "committee_records": [], "hearing_records": []}),
        ],
        live_nom_cols,
    )
    hop3 = fake_r2.add_generation(
        "nominations", prior=hop2, source_evidence=se3, parquet_bytes=live_nom_bytes, hop_tag="h3"
    )
    fake_r2.set_index({"nominations": hop3})

    out_dir = tmp_path / "nom_cutover"
    store = cutover.R2ArtifactStore(base_url="https://r2.test", cache_dir=out_dir / "_cache", fetch=fake_r2.fetch)
    reader = _StubLiveReader(
        list_by_path={"nomination/119": [pn300_119, pn400_119]},
        details_by_path={"nomination/119/400": pn400_119},
        committees_by_path={"nomination/119/400": []},
        hearings_by_path={"nomination/119/400": []},
    )
    res = cutover.rebuild_family("nominations", output_dir=out_dir, store=store, reader=reader)
    assert res["gap_fill"]["orphan_details_resolved"] == 1
    assert res["gap_fill"]["live_details_fetched"] == 1
    # PN300 resolved from retained orphan detail; PN200 stayed list-only; ONLY PN400 hit live /detail!
    assert reader.detail_calls == ["nomination/119/400", "nomination/119/400/committees", "nomination/119/400/hearings"]
    assert res["parity"]["total_rows"] == 5  # PN100 T1 + PN100 T2 + PN200 + PN300 + PN400
    assert res["parity"]["multi_revision_keys"] == 1

    rebuilt_rows = pq.read_table(Path(res["output_parquet"])).to_pylist()
    pn100_revs = sorted((r for r in rebuilt_rows if r["citation"] == "PN100"), key=lambda r: r["update_date"])
    assert len(pn100_revs) == 2
    # Deduplicated 2 committees (NOT 3!) on T1 after Hop 2 relationship upgrade!
    assert len(json.loads(pn100_revs[0]["committees_json"])) == 2
    assert json.loads(pn100_revs[0]["hearings_json"]) == []
    assert len(json.loads(pn100_revs[1]["hearings_json"])) == 1
    current = select_current_rows(rebuilt_rows, "nominations")
    assert current[("118", "PN200")]["detail_read"] == "false"
    assert current[("119", "PN300")]["detail_read"] == "true"
    assert current[("119", "PN400")]["detail_read"] == "true"


# --------------------------------------------------------------------------- #
# 4. Treaties: array detail envelope + partitioned suffix + gap-only fetch
# --------------------------------------------------------------------------- #
def test_treaties_replay_with_partitioned_suffix_and_gap_fill(tmp_path: Path) -> None:
    fake_r2 = _FakeR2Objects()
    fixtures = Path(__file__).parent / "fixtures" / "congress_index"
    t_list_doc = json.loads((fixtures / "treaty-119.json").read_text())
    t1_list = next(t for t in t_list_doc["treaties"] if str(t["number"]) == "1")
    t2_list = next(t for t in t_list_doc["treaties"] if str(t["number"]) == "2")
    t10a_list = {
        "congressConsidered": 119,
        "congressReceived": 119,
        "number": 10,
        "parts": {},
        "suffix": "A",
        "topic": "Partitioned",
        "transmittedDate": "2026-09-10T00:00:00Z",
        "updateDate": "2026-09-16T00:00:00Z",
        "url": "https://api.congress.gov/v3/treaty/119/10/A?format=json",
    }
    t1_detail_doc = json.loads((fixtures / "treaty-119-1.json").read_text())
    t2_detail_doc = json.loads((fixtures / "treaty-119-2.json").read_text())

    # Retained evidence covers t1 (list + array detail) and t10a (list-only); t2 is missing (gap-fill!).
    se = fake_r2.add_source_evidence(
        "treaties",
        [
            ("https://api.congress.gov/v3/treaty/119?format=json&limit=250", {"treaties": [t1_list, t10a_list]}),
            ("https://api.congress.gov/v3/treaty/119/1?format=json&limit=1", t1_detail_doc),
        ],
    )
    # Build live pre-revision treaties Parquet (without revision columns).
    from spicy_regs.congress_subjects import map_record

    def _pre_treaty(listed: dict[str, Any], detail: dict[str, Any] | None) -> dict[str, Any]:
        shaped = shape_treaty(listed, detail)
        # map_record uses revision columns on new policy; fill dummy then strip them for pre-revision live schema.
        mapped = map_record(
            "treaties",
            {
                **shaped,
                "source_revision_sha256": "sha256:" + "0" * 64,
                "list_update_date": listed["updateDate"],
                "detail_update_date": None,
            },
        ).subject
        assert mapped is not None
        return {
            k: v
            for k, v in mapped.items()
            if k not in ("source_revision_sha256", "list_update_date", "detail_update_date")
        }

    from spicy_regs.congress_subjects import subject_schema

    pre_fields = [
        (f.name, f.type)
        for f in subject_schema("treaties")
        if f.name not in ("source_revision_sha256", "list_update_date", "detail_update_date")
    ]
    live_bytes = _write_pre_revision_parquet(
        [
            _pre_treaty(t1_list, t1_detail_doc["treaty"][0]),
            _pre_treaty(t2_list, t2_detail_doc["treaty"][0]),
            _pre_treaty(t10a_list, None),
        ],
        pre_fields,
    )
    gen = fake_r2.add_generation("treaties", source_evidence=se, parquet_bytes=live_bytes)
    fake_r2.set_index({"treaties": gen})

    out_dir = tmp_path / "treaty_cutover"
    store = cutover.R2ArtifactStore(base_url="https://r2.test", cache_dir=out_dir / "_cache", fetch=fake_r2.fetch)
    reader = _StubLiveReader(
        list_by_path={"treaty/119": [t1_list, t2_list, t10a_list]},
        details_by_path={"treaty/119/2": t2_detail_doc["treaty"][0]},
    )
    res = cutover.rebuild_family("treaties", output_dir=out_dir, store=store, reader=reader)
    assert reader.detail_calls == ["treaty/119/2"]
    assert res["parity"]["live_logical_keys"] == 3
    assert res["parity"]["rebuilt_logical_keys"] == 3
    rebuilt_rows = pq.read_table(Path(res["output_parquet"])).to_pylist()
    cur = select_current_rows(rebuilt_rows, "treaties")
    assert cur[("119", "1", "")]["detail_read"] == "true"
    assert cur[("119", "2", "")]["detail_read"] == "true"
    assert cur[("119", "10", "A")]["detail_read"] == "false"


# --------------------------------------------------------------------------- #
# 5. Fail-closed checks: tampered blob, same-date conflict, parity regressions
# --------------------------------------------------------------------------- #
def test_fail_closed_on_tampered_blob_and_same_date_conflict(tmp_path: Path) -> None:
    # A. Tampered blob sha256 fails closed immediately.
    fake_r2 = _FakeR2Objects()
    item = _amendment_list_item(119, 1, "2026-09-01T00:00:00Z")
    se = fake_r2.add_source_evidence(
        "amendments",
        [("https://api.congress.gov/v3/amendment/119?format=json&limit=250", {"amendments": [item]})],
    )
    live_bytes = _pre_revision_amendments_bytes([shape_amendment(item)], checked_through={"119": "2026-12-02"})
    gen = fake_r2.add_generation("amendments", source_evidence=se, parquet_bytes=live_bytes)
    fake_r2.set_index({"amendments": gen})

    # Corrupt blob bytes after signing manifest.
    blob_key = next(k for k in fake_r2.objects if k.startswith("source-evidence/blobs/sha256/"))
    fake_r2.objects[blob_key] = b'{"amendments":[]}'
    store = cutover.R2ArtifactStore(base_url="https://r2.test", cache_dir=tmp_path / "c1", fetch=fake_r2.fetch)
    lineage = cutover.walk_retained_lineage(store, store.get_index(), "amendments")
    with pytest.raises(SourceEvidenceError, match="sha256 mismatch"):
        cutover.replay_retained_captures(store, lineage)

    # B. Conflicting same-date observations across hops fail closed with CutoverConflictError.
    fake_conflict = _FakeR2Objects()
    item_a = _amendment_list_item(119, 5, "2026-09-01T00:00:00Z", purpose="Purpose A")
    item_b = _amendment_list_item(119, 5, "2026-09-01T00:00:00Z", purpose="Contradictory Purpose B")
    se_a = fake_conflict.add_source_evidence(
        "amendments", [("https://api.congress.gov/v3/amendment/119?format=json&limit=250", {"amendments": [item_a]})]
    )
    h1 = fake_conflict.add_generation("amendments", source_evidence=se_a, hop_tag="h1")
    se_b = fake_conflict.add_source_evidence(
        "amendments", [("https://api.congress.gov/v3/amendment/119?format=json&limit=250", {"amendments": [item_b]})]
    )
    h2 = fake_conflict.add_generation(
        "amendments", prior=h1, source_evidence=se_b, parquet_bytes=live_bytes, hop_tag="h2"
    )
    fake_conflict.set_index({"amendments": h2})
    store_c = cutover.R2ArtifactStore(base_url="https://r2.test", cache_dir=tmp_path / "c2", fetch=fake_conflict.fetch)
    lin_c = cutover.walk_retained_lineage(store_c, store_c.get_index(), "amendments")
    with pytest.raises(cutover.CutoverConflictError, match="conflicting same-date"):
        cutover.replay_retained_captures(store_c, lin_c)


def test_verify_cutover_parity_fails_closed_on_missing_key_regression_or_metadata_loss(tmp_path: Path) -> None:
    a1 = _amendment_list_item(112, 1, "2020-12-01T00:00:00Z")
    d1 = _amendment_detail_item(112, 1, sponsor="S001", bill=(112, "S", "1"))
    a2 = _amendment_list_item(112, 2, "2020-12-02T00:00:00Z")
    d2 = _amendment_detail_item(112, 2, sponsor="S002", bill=(112, "S", "2"))
    a3 = _amendment_list_item(112, 3338, "2020-12-05T19:37:27Z")

    live_path = tmp_path / "live.parquet"
    live_refused = {
        "112:samdt:3338": {"observed_at": "2026-12-02", "status_code": 500, "update_date": "2020-12-05T19:37:27Z"}
    }
    live_path.write_bytes(
        _pre_revision_amendments_bytes(
            [shape_amendment({**a1, **d1}), shape_amendment({**a2, **d2}), shape_amendment(a3)],
            checked_through={"112": "2026-12-02"},
            detail_refused=live_refused,
        )
    )

    from spicy_regs.congress_revisions import list_record_sha256

    row1 = cutover._shape_family_row("amendments", a1, list_digest=list_record_sha256("amendments", a1), detail_record=d1)
    row2 = cutover._shape_family_row("amendments", a2, list_digest=list_record_sha256("amendments", a2), detail_record=d2)
    row2_unenriched = cutover._shape_family_row("amendments", a2, list_digest=list_record_sha256("amendments", a2))
    row3 = cutover._shape_family_row("amendments", a3, list_digest=list_record_sha256("amendments", a3))

    # 1. Missing logical key (dropped a2) -> CutoverParityError!
    out_missing = cutover._write_rebuilt_public_parquet(
        "amendments",
        [row1, row3],
        tmp_path / "missing",
        checked_through={"112": date(2026, 12, 2)},
        detail_refused=live_refused,
    )
    with pytest.raises(cutover.CutoverParityError, match="lost 1 logical key"):
        cutover.verify_cutover_parity("amendments", out_missing, live_path)

    # 2. Detail regression (a2 degraded to detail_read='false') -> CutoverParityError!
    out_regressed = cutover._write_rebuilt_public_parquet(
        "amendments",
        [row1, row2_unenriched, row3],
        tmp_path / "regressed",
        checked_through={"112": date(2026, 12, 2)},
        detail_refused=live_refused,
    )
    with pytest.raises(cutover.CutoverParityError, match="regressed to detail_read='false'"):
        cutover.verify_cutover_parity("amendments", out_regressed, live_path)

    # 3. Regressed checked_through date -> CutoverParityError!
    out_bad_ct = cutover._write_rebuilt_public_parquet(
        "amendments",
        [row1, row2, row3],
        tmp_path / "bad_ct",
        checked_through={"112": date(2026, 11, 1)},
        detail_refused=live_refused,
    )
    with pytest.raises(cutover.CutoverParityError, match="checked_through for Congress 112 regressed"):
        cutover.verify_cutover_parity("amendments", out_bad_ct, live_path)

    # 4. Dropped unhealed 5xx refusal key -> CutoverParityError!
    out_bad_ref = cutover._write_rebuilt_public_parquet(
        "amendments",
        [row1, row2, row3],
        tmp_path / "bad_ref",
        checked_through={"112": date(2026, 12, 2)},
        detail_refused={},
    )
    with pytest.raises(cutover.CutoverParityError, match="unhealed 5xx refused key '112:samdt:3338' dropped"):
        cutover.verify_cutover_parity("amendments", out_bad_ref, live_path)

    # 5. Complete, clean rebuild passes parity!
    out_ok = cutover._write_rebuilt_public_parquet(
        "amendments",
        [row1, row2, row3],
        tmp_path / "ok",
        checked_through={"112": date(2026, 12, 2)},
        detail_refused=live_refused,
    )
    report = cutover.verify_cutover_parity("amendments", out_ok, live_path)
    assert report.live_logical_keys == 3
    assert report.rebuilt_logical_keys == 3
    assert report.metrics["sponsor_bioguide_id"] == {"live": 2, "rebuilt": 2}
    assert report.metrics["detail_read"] == {"live": 2, "rebuilt": 2}

    # 6. CLI rejects mutually exclusive --dry-run + --publish.
    with pytest.raises(SystemExit, match="cannot be combined"):
        cutover.main(["--dry-run", "--publish", "--families", "treaties"])


def test_validate_table_refuses_same_date_conflict_and_publish_checks_live_drift(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from spicy_regs.congress_revisions import list_record_sha256

    a1_x = _amendment_list_item(112, 1, "2020-12-01T00:00:00Z", purpose="Version X")
    a1_y = _amendment_list_item(112, 1, "2020-12-01T00:00:00Z", purpose="Conflicting Version Y")
    d1 = _amendment_detail_item(112, 1, sponsor="S001", bill=(112, "S", "1"))
    row_x = cutover._shape_family_row(
        "amendments", a1_x, list_digest=list_record_sha256("amendments", a1_x), detail_record=d1
    )
    row_y = cutover._shape_family_row(
        "amendments", a1_y, list_digest=list_record_sha256("amendments", a1_y), detail_record=d1
    )

    # Write a Parquet holding conflicting same-date revisions directly (bypassing replay conflict guard).
    from spicy_regs.congress_subjects import subject_schema

    schema = subject_schema("amendments").with_metadata(
        {CHECKED_THROUGH_KEY.encode(): json.dumps({"112": "2026-12-02"}).encode()}
    )
    conflict_path = tmp_path / "conflict.parquet"
    pq.write_table(
        pa.Table.from_pylist([{col: r.get(col) for col in schema.names} for r in (row_x, row_y)], schema=schema),
        conflict_path,
    )
    with pytest.raises(ValueError, match="conflicting same-date"):
        cutover.validate_table("amendments", conflict_path)

    # Exercise publish_cutover_generation with mocked R2 client: both drift refusal AND clean admission/publish!
    fake_r2 = _FakeR2Objects()
    se = fake_r2.add_source_evidence(
        "amendments",
        [
            ("https://api.congress.gov/v3/amendment/112?format=json&limit=250", {"amendments": [a1_x]}),
            ("https://api.congress.gov/v3/amendment/112/samdt/1?format=json", {"amendment": d1}),
        ],
    )
    live_bytes = _pre_revision_amendments_bytes([shape_amendment({**a1_x, **d1})], checked_through={"112": "2026-12-02"})
    gen = fake_r2.add_generation("amendments", source_evidence=se, parquet_bytes=live_bytes)
    live_index = fake_r2.set_index({"amendments": gen})

    monkeypatch.setattr(cutover.r2, "require_credentials", lambda _ctx: None)
    monkeypatch.setattr(cutover.r2, "get_r2_client", lambda: object())
    purged: list[list[str]] = []
    monkeypatch.setattr("spicy_regs.sources.cloudflare.purge_urls", lambda urls: purged.append(list(urls)))

    # A. Concurrent live R2 generation drift fails closed BEFORE uploading.
    drifted_index = {
        **live_index,
        "families": {"amendments": {**gen, "artifactDigest": "sha256:" + "f" * 64}},
    }
    monkeypatch.setattr(cutover.publication, "_stored_index", lambda _c, _b: (drifted_index, "etag-1"))
    out_drift = tmp_path / "pub_drift"
    store_drift = cutover.R2ArtifactStore(base_url="https://r2.test", cache_dir=out_drift / "_cache", fetch=fake_r2.fetch)
    with pytest.raises(cutover.CutoverError, match="live R2 generation moved"):
        cutover.rebuild_family("amendments", output_dir=out_drift, store=store_drift, publish=True)

    # B. Unchanged live R2 generation admits generation + source-evidence artifact and publishes with exact_prior=True.
    published_calls: list[dict[str, Any]] = []

    def _fake_publish(**kwargs: Any) -> Any:
        published_calls.append(kwargs)
        return SimpleNamespace()

    monkeypatch.setattr(cutover.publication, "_stored_index", lambda _c, _b: (live_index, "etag-2"))
    monkeypatch.setattr(cutover.publication, "publish_generation", _fake_publish)
    out_pub = tmp_path / "pub_ok"
    store_pub = cutover.R2ArtifactStore(base_url="https://r2.test", cache_dir=out_pub / "_cache", fetch=fake_r2.fetch)
    res = cutover.rebuild_family("amendments", output_dir=out_pub, store=store_pub, publish=True)
    assert res["published_generation_digest"].startswith("sha256:")
    assert len(published_calls) == 1
    call = published_calls[0]
    assert call["exact_prior"] is True
    assert len(call["evidence_directories"]) == 1
    assert (call["evidence_directories"][0] / "artifact.json").exists()
    assert (call["directory"] / "artifact.json").exists()
    assert purged == [[f"https://r2.test/{publication.INDEX_V2_KEY}"]]
