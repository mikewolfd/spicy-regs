"""Regression tests for hosted rollups rebuilding cleanly when declared schemas evolve (Issues #668, #669)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
import hashlib
from pathlib import Path
from typing import ClassVar

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs import data_dictionary as dd
from spicy_regs import generations as gen_mod
from spicy_regs.contract_types import described_schema
from spicy_regs.pipelines import grants_opportunities, house_disbursements
from spicy_regs.pipelines.rollups import source_refreshes as rollups
from spicy_regs.pipelines.rollups.base import RollupPipeline, Unchanged
from spicy_regs.schemas.house_disbursements import (
    PARTITION_COLUMNS as HOUSE_PARTITIONS,
    SCHEMAS as HOUSE_SCHEMAS,
    TABLES as HOUSE_TABLES,
)
from spicy_regs.source_evidence import CaptureEvidence
from spicy_regs.sources import publication, r2
from spicy_regs.transforms.build_grants_opportunities import (
    OUTPUT as GRANTS_OUTPUT,
    SCHEMA as GRANTS_SCHEMA,
    TABLE as GRANTS_TABLE,
)
from tests import test_house_disbursements as house_fixture
from tests.generation_fakes import Store
from tests.test_grants_opportunities import export_zip as grants_zip, forecast, synopsis

LIVE_URL = "https://published.example"


@pytest.fixture
def live_store(monkeypatch) -> Store:
    store = Store()
    for key in ("R2_ACCESS_KEY_ID", "R2_SECRET_ACCESS_KEY", "R2_BUCKET_NAME"):
        monkeypatch.setenv(key, "test")
    monkeypatch.setenv("R2_PUBLIC_URL", LIVE_URL)
    monkeypatch.delenv("CLOUDFLARE_API_TOKEN", raising=False)
    monkeypatch.delenv("CLOUDFLARE_ZONE_ID", raising=False)
    monkeypatch.setattr(r2, "get_r2_client", lambda: store)
    monkeypatch.setattr(r2, "require_credentials", lambda _: None)

    def read(url: str, *, allow_missing: bool = False, **_):
        raw = store.objects.get(url.removeprefix(LIVE_URL + "/"))
        if raw is None and not allow_missing:
            raise AssertionError(f"Missing fixture object: {url}")
        return raw

    def fetch(_url: str, member, path: Path, _label: str = ""):
        raw = store.objects[member.path]
        assert member.sha256 == "sha256:" + hashlib.sha256(raw).hexdigest()
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(raw)
        return len(raw)

    monkeypatch.setattr(publication, "_bounded_get", read)
    monkeypatch.setattr(publication, "fetch_member", fetch)
    return store


def _generations(output: Path) -> list[Path]:
    return sorted((output / "generations").iterdir()) if (output / "generations").exists() else []


def test_grants_rollup_rebuilds_same_date_when_prior_schema_lacks_new_columns(
    live_store: Store, tmp_path: Path, monkeypatch
):
    """Issue #668: when live grants_opportunity_observations lacks new trailing columns, rebuild same-date export."""
    newest = (datetime.now(UTC).date() - timedelta(days=1)).isoformat()
    anomalous_synopsis = (
        "synopsis",
        [
            (k, "10000000000" if k == "EstimatedTotalProgramFunding"
             else "10202040" if k == "CloseDate"
             else "100" if k == "AwardCeiling"
             else "500" if k == "AwardFloor"
             else "Contact alice%40gmail.com for details" if k == "Description"
             else v)
            for k, v in synopsis()[1]
        ],
    )
    archive = grants_zip(newest, [anomalous_synopsis, forecast()])
    stated = {"content-type": "application/zip", "etag": '"export-1"', "content-length": str(len(archive))}

    def serve(request: httpx.Request) -> httpx.Response:
        if newest.replace("-", "") not in request.url.path:
            return httpx.Response(403)
        return httpx.Response(200, headers=stated, content=b"" if request.method == "HEAD" else archive)

    monkeypatch.setattr(rollups.GrantsOpportunitiesRollup, "transport", httpx.MockTransport(serve))

    # 1. Seed a live prior generation whose Parquet lacks the three trailing PR #666 anomaly columns.
    seed_dir = tmp_path / "seed"
    rollups.GrantsOpportunitiesRollup(output_dir=seed_dir, skip_upload=True).run()
    (seed_gen,) = _generations(seed_dir)
    (seed_ev,) = seed_dir.glob("source-evidence/*/artifact")
    dropped_cols = ("has_extreme_funding", "has_distant_close_date", "has_inverted_award_range")
    old_table = pq.read_table(seed_gen / GRANTS_OUTPUT).drop(list(dropped_cols))
    old_schema = pa.schema([field for field in GRANTS_SCHEMA if field.name not in dropped_cols])
    old_parquet = tmp_path / "old-grants" / GRANTS_OUTPUT
    old_parquet.parent.mkdir(parents=True)
    pq.write_table(old_table.cast(old_schema), old_parquet)

    old_ev = CaptureEvidence(tmp_path / "old-ev", "grants-opportunities", policy="hash_only")
    old_ev.event(
        grants_opportunities.RELEASE_EVENT,
        collection_outcome={"requestedScope": {"snapshot_date": newest}},
    )
    old_ev.seal(outcome="build-complete")
    old_ev.finish()
    gen_mod.build_generation(
        tmp_path / "old-gen",
        family="grants-opportunities",
        files=(old_parquet,),
        expected_keys=(GRANTS_OUTPUT,),
        schemas={GRANTS_TABLE: described_schema(old_schema)},
        inputs=old_ev.inputs(),
    )
    prior_index = publication.publish_generation(
        tmp_path / "old-gen",
        client=live_store,
        bucket="fixture",
        prior_index=publication.empty_index(),
        evidence_directories=(old_ev.artifact_dir,),
    )
    prior_cols = [col[0] for col in prior_index["families"]["grants-opportunities"]["tables"][GRANTS_OUTPUT]["columns"]]
    assert all(col not in prior_cols for col in dropped_cols)
    assert seed_ev.is_dir()

    # 2. Bump implementationId (as when PR #666 merged) and run hosted rollup with unchanged newest export date.
    bumped_impl = "urn:spicy:implementation:git:" + "2" * 40
    monkeypatch.setattr(gen_mod, "implementation_id", lambda: bumped_impl)
    rebuild_dir = tmp_path / "rebuild"
    rollups.GrantsOpportunitiesRollup(output_dir=rebuild_dir, skip_upload=False).run()

    (rebuilt_gen,) = _generations(rebuild_dir)
    live_index = publication.parse_index(live_store.objects[publication.INDEX_V2_KEY])
    live_cols = live_index["families"]["grants-opportunities"]["tables"][GRANTS_OUTPUT]["columns"]
    assert live_cols == [list(col) for col in dd.expected_schemas()[GRANTS_TABLE]]

    rows = {row["opportunity_id"]: row for row in pq.read_table(rebuilt_gen / GRANTS_OUTPUT).to_pylist()}
    assert rows["00123"]["has_extreme_funding"] is True
    assert rows["00123"]["has_distant_close_date"] is True
    assert rows["00123"]["has_inverted_award_range"] is True
    assert "alice%40gmail.com" not in (rows["00123"]["description"] or "")
    assert "alice@gmail.com" not in (rows["00123"]["description"] or "")

    # 3. Subsequent rerun with the same newest date and now-matching schema skips with zero R2 writes.
    live_store.writes.clear()
    live_store.sent.clear()
    unchanged_dir = tmp_path / "unchanged"
    rollups.GrantsOpportunitiesRollup(output_dir=unchanged_dir, skip_upload=False).run()
    assert _generations(unchanged_dir) == []
    assert live_store.writes == [] and sum(live_store.sent.values()) == 0

    # 4. If live schema differs but Grants.gov only serves an older date than published, refuse instead of regressing.
    future_date = (datetime.now(UTC).date() + timedelta(days=5)).isoformat()
    monkeypatch.setattr(
        CaptureEvidence,
        "inherited_event",
        lambda self, event, **fields: {"collection_outcome": {"requestedScope": {"snapshot_date": future_date}}}
        if event == grants_opportunities.RELEASE_EVENT
        else None,
    )
    monkeypatch.setattr(rollups.GrantsOpportunitiesRollup, "prior_schemas_match", lambda self, *a, **k: False)
    with pytest.raises(RuntimeError, match="older than the published snapshot"):
        rollups.GrantsOpportunitiesRollup(output_dir=tmp_path / "refuse-older", skip_upload=True).run()


def test_house_rollup_rebuilds_unchanged_csvs_when_prior_schema_lacks_new_columns(
    live_store: Store, tmp_path: Path, monkeypatch
):
    """Issue #669: when live house_disbursements lacks new trailing columns, rebuild all published CSVs."""
    from spicy_docs.storage.raw_archive import CentralRawArchiveStore

    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(tmp_path / "raw"))
    house_disbursements.build(house_fixture.normalized(tmp_path, personnel=True), tmp_path / "full")
    workstation = CentralRawArchiveStore(tmp_path / "raw", create=False)

    # 1. Seed a live prior generation whose house_disbursements Parquet lacks PR #666's two boolean columns.
    old_tables_root = tmp_path / "old-house"
    dropped_cols = ("is_personnel_expense", "has_inverted_service_period")
    old_detail_schema = pa.schema(
        [field for field in HOUSE_SCHEMAS["house_disbursements"] if field.name not in dropped_cols]
    )
    for table in HOUSE_TABLES.values():
        for src in (tmp_path / "full" / "generation" / table).rglob("*.parquet"):
            rel = src.relative_to(tmp_path / "full" / "generation")
            dst = old_tables_root / rel
            dst.parent.mkdir(parents=True, exist_ok=True)
            tbl = pq.ParquetFile(src).read()
            if table == "house_disbursements":
                tbl = tbl.drop(list(dropped_cols)).cast(old_detail_schema)
            pq.write_table(tbl, dst)

    old_ev = CaptureEvidence(tmp_path / "old-house-ev", house_disbursements.FAMILY, policy="hash_only")
    old_ev.event("seed-pre-pr666", note="prior house generation without PR #666 trailing booleans")
    old_ev.seal(outcome="build-complete")
    old_ev.finish()
    gen_mod.build_generation(
        tmp_path / "old-house-gen",
        family=house_disbursements.FAMILY,
        files=tuple(old_tables_root / table for table in HOUSE_TABLES.values()),
        expected_keys=tuple(f"{table}.parquet" for table in HOUSE_TABLES.values()),
        schemas={
            "house_disbursements": described_schema(old_detail_schema),
            "house_disbursements_summary": described_schema(HOUSE_SCHEMAS["house_disbursements_summary"]),
        },
        partitioned={f"{table}.parquet": HOUSE_PARTITIONS for table in HOUSE_TABLES.values()},
        inputs=old_ev.inputs(),
    )
    prior_index = publication.publish_generation(
        tmp_path / "old-house-gen",
        client=live_store,
        bucket="fixture",
        prior_index=publication.empty_index(),
        evidence_directories=(old_ev.artifact_dir,),
    )
    prior_detail_cols = [
        col[0] for col in prior_index["families"][house_disbursements.FAMILY]["tables"]["house_disbursements.parquet"]["columns"]
    ]
    assert all(col not in prior_detail_cols for col in dropped_cols)

    # 2. Switch to an empty runner raw archive, bump implementationId, and list ONLY the already-published Q1 CSV.
    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(tmp_path / "runner-raw"))
    bumped_impl = "urn:spicy:implementation:git:" + "3" * 40
    monkeypatch.setattr(gen_mod, "implementation_id", lambda: bumped_impl)
    house_fixture._listing(monkeypatch, (house_fixture.ROOT_URL + "detail.csv", "detail", "2020-01-01", "2020-03-31"))

    requests: list[str] = []

    def serve(request: httpx.Request) -> httpx.Response:
        requests.append(str(request.url))
        if "/source-evidence/blobs/sha256/" in request.url.path:
            with workstation.open("sha256:" + request.url.path.rsplit("/", 1)[-1]) as stream:
                return httpx.Response(200, content=stream.read())
        raise AssertionError(f"Unexpected upstream download during schema rebuild: {request.url}")

    monkeypatch.setattr(rollups.HouseDisbursementsRollup, "transport", httpx.MockTransport(serve))

    rebuild_dir = tmp_path / "rebuild"
    rollups.HouseDisbursementsRollup(output_dir=rebuild_dir, skip_upload=False).run()

    # Restored both published CSV originals from R2 evidence and rebuilt without fetching from house.gov.
    assert len(requests) == 2 and all("/source-evidence/blobs/sha256/" in url for url in requests)
    (rebuilt_gen,) = _generations(rebuild_dir)
    live_index = publication.parse_index(live_store.objects[publication.INDEX_V2_KEY])
    for table in HOUSE_TABLES.values():
        assert live_index["families"][house_disbursements.FAMILY]["tables"][f"{table}.parquet"]["columns"] == [
            list(col) for col in dd.expected_schemas()[table]
        ]

    detail_rows = house_fixture._table_rows(rebuilt_gen, "house_disbursements")
    assert [row["row_kind"] for row in detail_rows] == ["transaction", "transaction", "subtotal"]
    assert [row["is_personnel_expense"] for row in detail_rows] == [True, True, False]
    assert [row["has_inverted_service_period"] for row in detail_rows] == [True, True, False]

    # 3. Subsequent rerun with the same Q1 listing and now-matching schema skips with 0 restores and 0 R2 writes.
    requests.clear()
    live_store.writes.clear()
    live_store.sent.clear()
    unchanged_dir = tmp_path / "unchanged"
    rollups.HouseDisbursementsRollup(output_dir=unchanged_dir, skip_upload=False).run()
    assert _generations(unchanged_dir) == []
    assert requests == []
    assert live_store.writes == [] and sum(live_store.sent.values()) == 0


def test_carry_unchanged_refuses_schema_drift_before_downloading_stale_parquet(
    live_store: Store, tmp_path: Path, monkeypatch
):
    """Fail-closed guard: _carry_unchanged refuses schema drift before downloading stale Parquet bytes from R2."""

    class _SchemaDriftRollup(RollupPipeline):
        name: ClassVar[str] = "schema-drift-fixture"
        output: ClassVar[str] = "schema_drift_fixture.parquet"
        retain_source_evidence: ClassVar[bool] = True
        evolved: ClassVar[bool] = False
        raise_unchanged: ClassVar[bool] = False

        def generation_schemas(self):
            cols = [("id", "VARCHAR"), ("flag", "BOOLEAN")] if self.evolved else [("id", "VARCHAR")]
            return {"schema_drift_fixture": cols}

        def build(self, output_dir: Path) -> Path:
            if self.raise_unchanged:
                raise Unchanged("builder ignored schema evolution")
            out = output_dir / self.output
            pq.write_table(pa.table({"id": ["a"]}), out)
            return out

    _SchemaDriftRollup(output_dir=tmp_path / "seed", skip_upload=False).run()

    monkeypatch.setattr(_SchemaDriftRollup, "evolved", True)
    monkeypatch.setattr(_SchemaDriftRollup, "raise_unchanged", True)
    monkeypatch.setattr(
        r2,
        "download_members",
        lambda *a, **k: pytest.fail("_carry_unchanged must refuse schema drift before downloading prior Parquet"),
    )

    with pytest.raises(publication.PublicationError, match="schema differs from declared schemas"):
        _SchemaDriftRollup(output_dir=tmp_path / "drift", skip_upload=False).run()
