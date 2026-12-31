import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs.bill_source_pointers import POINTER, retain_pointers, write_pointers
from spicy_regs.processing_checkpoints import (
    SOURCE_COLUMNS_KEY,
    column_schema,
    column_writer,
    custom_metadata,
    sidecar_path,
)

_A = "sha256:" + "a" * 64
_B = "sha256:" + "b" * 64


def test_sections_match_across_changed_part_boundaries_within_each_congress(tmp_path):
    prior = tmp_path / "prior/bill_sections/congress=118"
    current = tmp_path / "current/bill_sections/congress=118"
    for folder in (prior, current):
        folder.mkdir(parents=True)
    for index, digest in enumerate((_A, _B)):
        _member(prior / f"part-{index:06d}.parquet", [(index, "same")], {}, pointers=[digest])
    target = current / "part-000000.parquet"
    _member(target, [(1, "same"), (0, "same")], {})
    retain_pointers("bill_sections", current.parent, tuple(sorted(prior.glob("*.parquet"))))
    assert pq.ParquetFile(target).read()["source_sha256"].to_pylist() == [_B, _A]


def _member(path, rows, sources, *, pointers=None, legacy_embedded=False):
    table = pa.table(
        {"id": [row[0] for row in rows], "value": pa.array([row[1] for row in rows], type=pa.string())},
    )
    if pointers is not None:
        table = table.append_column(POINTER, pa.array(pointers, type=pa.string()))
    schema = column_schema(tuple(sources), [table.schema.field("id")])
    with pq.ParquetWriter(path, table.schema) as writer:
        writer.write_table(table)
        writer.add_key_value_metadata({b"builder-state": b"retained"})
        if legacy_embedded and sources:
            with pa.BufferOutputStream() as buffer:
                with pq.ParquetWriter(buffer, schema, compression="zstd") as checkpoint:
                    checkpoint.write_table(pa.table({"id": table["id"], **sources}, schema=schema))
                writer.add_key_value_metadata({SOURCE_COLUMNS_KEY: buffer.getvalue().to_pybytes()})
    if not legacy_embedded and sources:
        with column_writer(sidecar_path(path), schema) as checkpoint:
            checkpoint.write_table(pa.table({"id": table["id"], **sources}, schema=schema))


@pytest.mark.parametrize(
    ("dataset", "old_sources", "new_sources"),
    [
        ("bill_versions",
         {"source": ["text", "listing", "text"], "sha256": ["body1", None, "body3"],
          "requested_url": ["body1", "listing", "body3"], "resolved_url": ["body1", None, "body3"]},
         {"source": ["text", "listing", "text"], "sha256": ["body2", None, "body3"],
          "requested_url": ["body2", "listing", "body3"], "resolved_url": ["body2", None, "body3"]}),
        ("cbo_cost_estimates",
         {"source": ["feed", "feed", "feed"], "url": ["feed", "feed", "feed"]},
         {"source": ["bill-status", "feed", "feed"], "url": ["bill XML", "feed", "feed"]}),
    ],
)
@pytest.mark.parametrize("legacy_prior", [False, True])
def test_carry_requires_same_native_values_and_source_role(tmp_path, dataset, old_sources, new_sources, legacy_prior):
    current = tmp_path / "current.parquet"
    prior = tmp_path / "selected.parquet"
    _member(
        prior,
        [(1, "same value"), (2, None), (3, "old value")],
        old_sources,
        pointers=[_A, _B, _A],
        legacy_embedded=legacy_prior,
    )
    _member(current, [(1, "same value"), (2, None), (3, "new value")], new_sources)
    old_footer = custom_metadata(current)
    assert SOURCE_COLUMNS_KEY not in old_footer

    write_pointers(dataset, current, current, prior=prior)

    assert pq.read_table(current)[POINTER.name].to_pylist() == [None, _B, None]
    assert pq.read_schema(current).field(POINTER.name) == POINTER
    assert custom_metadata(current) == old_footer
    assert SOURCE_COLUMNS_KEY not in custom_metadata(current)


@pytest.mark.parametrize(("dataset", "groups"), [("bill_cosponsors", [8_000, 8_000, 4_001]), ("bill_actions", [20_001])])
def test_cosponsor_row_groups_are_small_and_rows_keep_their_order_and_links(tmp_path, dataset, groups):
    current = tmp_path / "current.parquet"
    prior = tmp_path / "selected.parquet"
    rows = [(i, f"value {i}") for i in range(20_001)]
    names = ("input_sha256", "source_path", "source_xml") if dataset == "bill_cosponsors" else ()
    sources = {name: ["same"] * len(rows) for name in names}
    _member(prior, rows, sources, pointers=[_A] * len(rows))
    _member(current, rows, sources)

    write_pointers(dataset, current, current, prior=prior)

    metadata = pq.read_metadata(current)
    assert [metadata.row_group(i).num_rows for i in range(metadata.num_row_groups)] == groups
    table = pq.read_table(current)
    assert table["id"].to_pylist() == list(range(20_001))
    assert set(table[POINTER.name].to_pylist()) == {_A}


@pytest.mark.parametrize(("links", "error"), [
    (["bad", None], "invalid selected source_sha256"),
    ([_A, _B], "multiple selected source rows"),
])
def test_bad_selected_links_refuse_before_replacing_member(tmp_path, links, error):
    dataset = "bill_actions"
    current = tmp_path / "current.parquet"
    prior = tmp_path / "selected.parquet"
    _member(current, [(1, None)], {})
    _member(prior, [(1, None), (1, None)], {}, pointers=links)
    original = current.read_bytes()

    with pytest.raises(ValueError, match=error):
        write_pointers(dataset, current, current, prior=prior)

    assert current.read_bytes() == original
    assert set(tmp_path.iterdir()) == {current, prior}
