"""Exercise sharding in private generations, including the next incremental read."""

import hashlib
import random

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs import legislative_shards, legislative_tables
from spicy_regs.generations import build_generation, verify_generation
from spicy_regs.pipelines.rollups import committee_reports, laws
from spicy_regs.processing_checkpoints import custom_metadata, sidecar_path
from tests.test_legislative_tables_layout import _varchar_row, _write_source

CAP = 32_000


def _bodies():
    random_source = random.Random(123)
    return [random_source.randbytes(3000).hex() for _ in range(32)]


@pytest.mark.parametrize(
    "dataset,rollup,module,builder",
    [
        ("hearing_transcripts", committee_reports.CommitteeReportsRollup, committee_reports, "build_committee_reports"),
        ("laws", laws.LawsRollup, laws, "build_laws"),
    ],
)
def test_public_parts_and_next_run_restore(tmp_path, monkeypatch, dataset, rollup, module, builder):
    monkeypatch.delenv("R2_PUBLIC_URL", raising=False)
    monkeypatch.setattr(legislative_shards, "TARGET_PARTITION_SHARD_MAX_BYTES", CAP)
    bodies = _bodies()
    metadata = {b"spicy_regs.read_checkpoints.fixture.v1": b"[]"}
    seen = []

    def build(work, *, download_prior, **kwargs):
        prior = work / "prior.parquet"
        seen.append(download_prior(f"{dataset}.parquet", prior))
        if seen[-1]:
            assert custom_metadata(prior) == metadata
            assert sorted(pq.read_table(prior)["title"].to_pylist()) == sorted(bodies)
        if dataset == "laws":
            rows = [
                _varchar_row(
                    dataset,
                    law_id=f"{c}-public-{i}",
                    congress=c,
                    law_type="public",
                    number=str(i),
                    title=body,
                    uslm_outcome="captured",
                    law_text_outcome="not_requested",
                )
                for i, body in enumerate(bodies)
                for c in [str(118 + i % 2)]
            ]
        else:
            rows = [
                _varchar_row(
                    dataset, package_id=f"pkg-{i}", collection="CHRG", last_modified="2025-01-01T00:00:00Z", title=body
                )
                for i, body in enumerate(bodies)
            ]
        return tuple(
            _write_source(
                work / key,
                key[:-8],
                rows if key == dataset + ".parquet" else [],
                metadata if key == dataset + ".parquet" else None,
            )
            for key in rollup.source_outputs
        )

    monkeypatch.setattr(module, builder, build)
    prior_parts = None
    for _ in range(2):
        before = set((tmp_path / "generations").glob("*"))
        rollup(output_dir=tmp_path, skip_upload=True).run()
        [generation] = set((tmp_path / "generations").glob("*")) - before
        artifact = verify_generation(generation)
        assert artifact.root["spec"]["tables"][dataset + ".parquet"]["partitionColumns"] == [
            legislative_shards.PARTITION_COLUMNS[dataset]
        ]
        paths = sorted((generation / dataset).rglob("*.parquet"))
        assert len(paths) > 1 and all(p.stat().st_size <= CAP and custom_metadata(p) == metadata for p in paths)
        parts = [legislative_tables.native_member(generation, p) for p in paths]
        if prior_parts:
            assert prior_parts == parts
        prior_parts = parts
        outcomes = pq.read_table(next(generation.glob("*_document_file_outcomes.parquet"))).to_pylist()
        [outcome] = [row for row in outcomes if row["source_dataset"] == dataset]
        assert outcome["native_members"] == parts and outcome["row_count"] == len(bodies)
    assert seen == [False, True]


def test_full_printing_rebuild_without_bills_or_prior_download_keeps_split_layout(tmp_path, monkeypatch):
    from spicy_regs.pipelines.rollups.subject_receipts import LegislativeTableRollup
    from tests.test_bill_family_hygiene import _table

    monkeypatch.delenv("R2_PUBLIC_URL", raising=False)
    rows = [dict(bill_id="119-hr-1", source="congress", version_code="ih", version_date="2025-01-03")]

    class Printings(LegislativeTableRollup):
        name = "printings"
        output = "bill_versions.parquet"

        def build(self, output_dir):
            return self.build_tables(output_dir, lambda work: _table(work, "bill_versions", rows))

    source = _table(tmp_path, "bill_versions", rows)
    root = tmp_path / "public"
    public = root / source.name
    legislative_tables.to_public("bill_versions", source, public)
    legislative_shards.shard_table(public, already_split=True)
    Printings(output_dir=root, skip_upload=True).run()
    [generation] = (root / "generations").iterdir()
    [part] = (generation / "bill_versions").rglob("*.parquet")
    assert pq.ParquetFile(part).read()["kind"].to_pylist() == [None]
    assert pq.ParquetFile(sidecar_path(part)).read()["version_date"].to_pylist() == ["2025-01-03"]


def test_full_rebuild_reads_layout_from_index_without_fetching_members(tmp_path, monkeypatch):
    from spicy_regs.pipelines.rollups.subject_receipts import SelectedPriors
    from spicy_regs.sources import publication

    def unexpected_fetch(*args, **kwargs):
        pytest.fail("Checking the published layout fetched a prior member")

    monkeypatch.setattr(publication, "fetch_member", unexpected_fetch)
    pin = {"sha256": "sha256:" + "a" * 64, "byteSize": 100, "rows": 1}
    tables = {
        "bill_versions.parquet": {
            "partitionColumns": ["kind"],
            "members": [dict(pin, key="bill_versions/kind=full_text/part-000000.parquet")],
        },
        "congress_bills.parquet": pin,
    }
    index = {"families": {"bills": {"prefix": f"generations/bills/{'b' * 64}", "tables": tables}}}
    prior = SelectedPriors(tmp_path, index=index, public_url="https://example.invalid")

    assert prior.already_split("bill_versions")
    assert not prior.already_split("congress_bills")
    assert not prior.already_split("bill_actions")


def test_activity_events_keep_generated_summaries_only_in_the_single_checkpoint(tmp_path, monkeypatch):
    from spicy_regs import congress_tables
    from tests.test_bill_family_hygiene import _table

    dataset = "public_activity_events"
    event = dict(bill_id="119-hr-1", occurred_at="2026-11-01T00:00:00Z")
    rows = [
        dict(event, event_type="bill_introduced", subject_id="119-hr-1:introduced"),
        dict(event, event_type="summary_generated", subject_id="119-hr-1:summary:1"),
    ]
    source = _table(tmp_path, dataset, rows)
    public = tmp_path / "native" / source.name
    congress_tables.to_public(dataset, source, public)
    monkeypatch.setattr(legislative_shards, "TARGET_PARTITION_SHARD_MAX_BYTES", public.stat().st_size - 1)

    assert legislative_shards.shard_table(public) == public
    assert pq.read_table(public)["event_type"].to_pylist() == ["bill_introduced"]
    assert pq.read_table(sidecar_path(public)).equals(pq.read_table(source))
    restored = congress_tables.as_builder_input(dataset, [public], tmp_path / "restored.parquet")
    assert pq.read_table(restored).equals(pq.read_table(source))


@pytest.mark.parametrize("dataset,column", [
    ("report_sections", "part_id"),
    ("table3_records", "congress"),
    ("section_diffs", "from_version_code"),
    ("bill_publisher_summaries", "source_schema_version"),
])
def test_unbounded_values_do_not_create_one_member_per_value(tmp_path, monkeypatch, dataset, column):
    monkeypatch.setattr(legislative_shards, "TARGET_PARTITION_SHARD_MAX_BYTES", CAP)
    path = tmp_path / f"{dataset}.parquet"
    values = [str(i) for i in range(1, 120)] + [None]
    pq.write_table(pa.table({column: values, "body": (_bodies() * 4)[:len(values)]}), path)
    original = path.read_bytes()
    assert len(original) > CAP
    assert legislative_shards.shard_table(path) == path
    assert path.read_bytes() == original and not path.with_suffix("").exists()


def test_financial_changes_split_in_order_without_using_free_text(tmp_path, monkeypatch):
    monkeypatch.setattr(legislative_shards, "TARGET_PARTITION_SHARD_MAX_BYTES", CAP)
    path = tmp_path / "financial_changes.parquet"
    table = pa.table({"label": ["", None, " Sec. 1 / 2 ", ".."] * 8, "body": _bodies(),
                      "pairing_claim": ["word_alignment"] * 32})
    pq.write_table(table, path)
    parts = sorted(legislative_shards.shard_table(path).rglob("*.parquet"))
    assert 1 < len(parts) <= legislative_shards.MAX_TABLE_MEMBERS
    assert all(p.parent.name == "pairing_claim=word_alignment" and p.stat().st_size <= CAP for p in parts)
    assert pa.concat_tables([pq.ParquetFile(p).read() for p in parts]).equals(table)


@pytest.mark.parametrize("kinds", [
    ["full_text", "full_text"],  # One label still needs more than two compressed parts.
    ["full_text", "unsafe/name"],
    [None, legislative_shards.HIVE_DEFAULT_PARTITION],
])
def test_unsuitable_layout_leaves_original_and_checkpoint_intact(tmp_path, monkeypatch, kinds):
    monkeypatch.setattr(legislative_shards, "TARGET_PARTITION_SHARD_MAX_BYTES", CAP)
    monkeypatch.setattr(legislative_shards, "MAX_TABLE_MEMBERS", 2)
    path = tmp_path / "bill_versions.parquet"
    cp = sidecar_path(path)
    cp.parent.mkdir()
    pq.write_table(pa.table({"kind": kinds * 16, "text": _bodies()}), path)
    pq.write_table(pa.table({"id": range(32)}), cp)
    original = path.read_bytes(), cp.read_bytes()
    assert legislative_shards.shard_table(path) == path
    assert (path.read_bytes(), cp.read_bytes()) == original
    assert not path.with_suffix("").exists() and not cp.with_suffix("").exists()


def test_case_insensitive_partition_collision_keeps_single_file(tmp_path):
    path = tmp_path / "hearing_bill_links.parquet"
    table = pa.table({"chamber": ["House", "house"]})
    pq.write_table(table, path)

    assert legislative_shards.shard_table(path, already_split=True) == path
    assert pq.read_table(path).equals(table)
    assert not path.with_suffix("").exists()


@pytest.mark.parametrize("dataset,column,values", [
    ("bill_actions", "is_latest_action", [True, None, False, False]),
    ("bill_cosponsors", "is_original", [None, False, True, None]),
    ("bill_versions", "kind", ["unknown", "full_text", None, "procedural_amendments"]),
])
def test_null_partitions_preserve_physical_values_and_pass_generation_checks(
    tmp_path, monkeypatch, dataset, column, values
):
    monkeypatch.setattr(legislative_shards, "TARGET_PARTITION_SHARD_MAX_BYTES", CAP)
    path = tmp_path / f"{dataset}.parquet"
    table = pa.table({"id": range(32), column: values * 8, "text": _bodies()})
    pq.write_table(table, path)
    directory = legislative_shards.shard_table(path)
    parts = sorted(directory.rglob("*.parquet"))
    assert len(parts) > 1 and all(part.stat().st_size <= CAP for part in parts)
    assert pa.concat_tables([pq.ParquetFile(p).read() for p in parts]).sort_by("id").equals(table)
    build_generation(tmp_path / "generation", family="fixture", files=[directory],
                     expected_keys=[path.name], partitioned={path.name: (column,)})
    verify_generation(tmp_path / "generation")


def test_repartitioned_bill_sidecars_keep_native_order(tmp_path, monkeypatch):
    active = peak = 0

    class CountWriters(legislative_shards.BufferedParquetWriter):
        def __enter__(self):
            nonlocal active, peak
            active += 1
            peak = max(peak, active)
            return super().__enter__()

        def __exit__(self, *args):
            nonlocal active
            active -= 1
            return super().__exit__(*args)

    monkeypatch.setattr(legislative_shards, "BufferedParquetWriter", CountWriters)
    monkeypatch.setattr(legislative_shards, "TARGET_PARTITION_SHARD_MAX_BYTES", CAP)
    path = tmp_path / "section_diff_items.parquet"
    cp = sidecar_path(path)
    cp.parent.mkdir()
    payload = _bodies()
    pq.write_table(pa.table({"id": range(32), "op": ["added", "removed", None, "moved"] * 8, "text": payload}), path)
    pq.write_table(pa.table({"id": range(32), "raw": payload}), cp)
    directory = legislative_shards.shard_table(path)
    keys = []
    for part in sorted(directory.rglob("*.parquet")):
        assert part.stat().st_size <= CAP
        public = pq.ParquetFile(part).read()
        checkpoint = pq.ParquetFile(sidecar_path(part)).read()
        assert public["id"].equals(checkpoint["id"]) and public["text"].equals(checkpoint["raw"])
        keys.extend(public["id"].to_pylist())
    assert sorted(keys) == list(range(32))
    assert peak == 2 and active == 0


def test_split_actions_restore_source_positions_even_after_a_smaller_build(tmp_path, monkeypatch):
    from spicy_regs import congress_tables
    from tests.test_bill_family_hygiene import _table

    rows = [
        dict(
            bill_id="119-hr-1",
            action_index=str(i),
            source_system_code="1",
            action_text=text,
            is_latest_action=str(i == 0).lower(),
        )
        for i, text in enumerate(_bodies())
    ]
    source = _table(tmp_path, "bill_actions", rows)
    public = tmp_path / "native" / source.name
    congress_tables.to_public("bill_actions", source, public)
    monkeypatch.setattr(legislative_shards, "TARGET_PARTITION_SHARD_MAX_BYTES", CAP)
    directory = legislative_shards.shard_table(public)
    parts = sorted(directory.rglob("*.parquet"))
    assert len(parts) > 2 and max(p.stat().st_size for p in parts) <= CAP
    restored = congress_tables.as_builder_input("bill_actions", parts, tmp_path / "restored.parquet")
    expected = {row["action_index"]: row["action_text"] for row in rows}
    assert {r["action_index"]: r["action_text"] for r in pq.read_table(restored).to_pylist()} == expected
    smaller = tmp_path / "next" / source.name
    congress_tables.to_public("bill_actions", restored, smaller)
    monkeypatch.setattr(legislative_shards, "TARGET_PARTITION_SHARD_MAX_BYTES", 180 * 1024**2)
    assert len(list(legislative_shards.shard_table(smaller, already_split=True).rglob("*.parquet"))) == 2


def test_oversized_carried_section_keeps_original_witness_across_two_generations(tmp_path, monkeypatch):
    monkeypatch.setattr(legislative_shards, "TARGET_PARTITION_SHARD_MAX_BYTES", CAP)
    prior = tmp_path / "old"
    path = prior / "bill_sections/congress=118/part-000000.parquet"
    path.parent.mkdir(parents=True)
    bodies = _bodies()
    pointers = ["sha256:" + hashlib.sha256(body.encode()).hexdigest() for body in bodies]
    pq.write_table(pa.table({"body": bodies, "source_sha256": pointers}), path)
    original = dict(
        source_dataset="bill_sections",
        relative_path="congress=118/part-000000.parquet",
        original_byte_sha256="original",
        row_count=len(bodies),
        native_members=[legislative_tables.native_member(prior, path)],
    )
    members = {path: original}
    for generation in ("first", "second"):
        stage = tmp_path / generation
        (stage / "bill_sections").mkdir(parents=True)
        empty = tmp_path / ("empty-" + generation)
        empty.mkdir()
        name = "bill_family_document_file_outcomes"
        outcome = legislative_tables.write_file_outcomes(
            name,
            [("bill_sections", empty)],
            {"bill_sections": []},
            stage,
            stage / (name + ".parquet"),
            generation_id=generation,
            carried={"bill_sections": {"members": members}},
        )
        [record] = pq.read_table(outcome).to_pylist()
        assert record["original_byte_sha256"] == "original" and record["row_count"] == len(bodies)
        parts = sorted((stage / "bill_sections").rglob("*.parquet"))
        assert len(parts) > 1 and max(p.stat().st_size for p in parts) <= CAP
        assert [s for p in parts for s in pq.ParquetFile(p).read()["source_sha256"].to_pylist()] == pointers
        pins = {
            p: {"sha256": legislative_tables.native_member(stage, p)["sha256"], "byteSize": p.stat().st_size}
            for p in parts
        }
        members = legislative_tables.pinned_partition_outcomes("bill_sections", [outcome], pins)
        pins.pop(parts[-1])
        with pytest.raises(ValueError, match="lacks a recorded"):
            legislative_tables.pinned_partition_outcomes("bill_sections", [outcome], pins)
    assert path.stat().st_size > CAP
