"""Bounded local candidate writing and restart behavior."""

import hashlib
import json

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs import bankruptcy_search_fixture as fixture
from spicy_regs.bankruptcy_search_candidate import build_candidate


@pytest.fixture()
def inputs(tmp_path):
    dockets, courts = fixture.synthetic_inputs()
    a, b = tmp_path / "dockets.parquet", tmp_path / "courts.parquet"
    fixture.write_sample(dockets.slice(0, 5), a)
    fixture.write_sample(courts, b)
    return a, b, tmp_path / "versions"


def test_candidate_has_private_scores_only_and_ordered_public_data(inputs):
    dataset = build_candidate(*inputs, batch_size=2)
    config = json.loads(dataset.read_bytes())
    folder = dataset.parent
    assert config["input"] == {"parquet": str(folder / "part-*.parquet")}
    assert config["text_storage"] == "source"
    assert config["fields"]["scoring_text"] == {"body": "score_body", "summary": "score_summary"}
    assert config["release_id"] == folder.name
    manifest = json.loads((folder / "manifest.json").read_bytes())
    assert manifest["dataset_sha256"] == hashlib.sha256(dataset.read_bytes()).hexdigest()
    assert [p["rows"] for p in manifest["parts"]] == [2, 2, 1]
    result = pq.read_table([folder / p["file"] for p in manifest["parts"]])
    expected = fixture.paired(pq.read_table(inputs[0]), pq.read_table(inputs[1]), position_token=True)
    assert result.equals(expected.select([*fixture.SCHEMA.names, "score_body", "score_summary"]))
    assert "qzxvx" in result["score_summary"][0].as_py()
    assert "Filed" in result["summary"][0].as_py()


def test_resume_matches_inputs_and_reuses_verified_parts(inputs, monkeypatch):
    real = fixture.paired
    calls = []

    def fail_second(dockets, courts, **kwargs):
        calls.append(len(dockets))
        if len(calls) == 2:
            raise RuntimeError("injected stop")
        return real(dockets, courts, **kwargs)

    monkeypatch.setattr(fixture, "paired", fail_second)
    with pytest.raises(RuntimeError, match="injected stop"):
        build_candidate(*inputs, batch_size=2)
    version = next(inputs[2].iterdir())
    assert not (version / "dataset.json").exists()
    part = version / "part-000000.parquet"
    inode = part.stat().st_ino
    dataset = build_candidate(*inputs, batch_size=2)
    assert calls == [2, 2, 2, 1]
    assert dataset.parent == version and part.stat().st_ino == inode
    assert build_candidate(*inputs, batch_size=2) == dataset
    assert len(calls) == 4
    assert build_candidate(*inputs, batch_size=3).parent != version
    pq.write_table(pq.read_table(inputs[0]).slice(0, 1), inputs[0])
    assert build_candidate(*inputs, batch_size=2).parent != version
    assert dataset.is_file() and part.stat().st_ino == inode


@pytest.mark.parametrize(
    "changed", ["part-000000.parquet", "part-000000.json", "identity.json", "dataset.json", "part-extra.parquet"]
)
def test_restart_refuses_corruption_or_glob_expansion(inputs, changed):
    dataset = build_candidate(*inputs)
    path = dataset.parent / changed
    path.write_bytes(b"{}")
    with pytest.raises(ValueError, match="Conflicting|Invalid completed|Unexpected"):
        build_candidate(*inputs)
    assert path.read_bytes() == b"{}"


def test_cross_batch_duplicates_block_publication(inputs):
    a, b, root = inputs
    d = pq.read_table(a)
    pq.write_table(pa.concat_tables([d, d]), a)
    with pytest.raises(ValueError, match="Duplicate docket"):
        build_candidate(a, b, root, batch_size=5)
    assert not list(root.glob("*/dataset.json"))


def test_reject_empty_or_unbounded(inputs):
    with pytest.raises(ValueError, match="batch size"):
        build_candidate(*inputs, batch_size=fixture.MAX_ROWS + 1)
    pq.write_table(pq.read_table(inputs[0]).slice(0, 0), inputs[0])
    with pytest.raises(ValueError, match="empty"):
        build_candidate(*inputs)


@pytest.mark.parametrize("which", ["dockets", "courts"])
def test_changed_input_after_hash_cannot_poison_restart(inputs, monkeypatch, which):
    from spicy_regs import bankruptcy_search_candidate as candidate

    dockets, courts, output = inputs
    target = courts if which == "courts" else dockets
    replacement = (
        pa.table({"court_id": ["nyeb"], "short_name": ["WRONG COURT"], "full_name": ["WRONG COURT"]})
        if which == "courts"
        else pq.read_table(dockets).slice(0, 1)
    )
    original = target.read_bytes()
    seal = candidate._seal

    def mutate_after_identity(path, data):
        seal(path, data)
        if path.name == "identity.json":
            pq.write_table(replacement, target)

    with monkeypatch.context() as patch:
        patch.setattr(candidate, "_seal", mutate_after_identity)
        with pytest.raises(ValueError, match="Source changed"):
            build_candidate(*inputs)
    target.write_bytes(original)
    assert not list(output.glob("*/dataset.json"))
    version = build_candidate(*inputs).parent
    result = pq.read_table(version / "part-000000.parquet")
    assert len(result) == 5
    assert all("WRONG COURT" not in v for v in result["body"].to_pylist())


def test_bounded_lookup_rejected_before_parquet_decode(inputs, monkeypatch):
    from spicy_regs import bankruptcy_search_candidate as candidate

    monkeypatch.setattr(candidate, "_MAX_LOOKUP_BYTES", 16)
    with pytest.raises(ValueError, match="Oversized court lookup"):
        build_candidate(*inputs)
    assert not inputs[2].exists()


def test_lookup_decoding_requires_exact_verified_bytes():
    from spicy_regs import bankruptcy_search_candidate as candidate

    with pytest.raises(ValueError, match="Source changed"):
        candidate._lookup(b"changed", hashlib.sha256(b"unchanged").hexdigest())


def test_checkpoint_binds_lookup_and_generation(inputs):
    dataset = build_candidate(*inputs, generation="release-a", scope="synthetic")
    manifest = json.loads((dataset.parent / "manifest.json").read_bytes())
    assert manifest["identity"]["generation"] == "release-a"
    assert manifest["identity"]["scope"] == "synthetic"
    assert manifest["parts"][0]["court_lookup_sha256"] == hashlib.sha256(inputs[1].read_bytes()).hexdigest()
    assert dataset != build_candidate(*inputs, generation="release-b", scope="synthetic")
    assert dataset != build_candidate(*inputs, generation="release-a", scope="sample")


def test_combined_labels_are_scoped_to_generated_positions(inputs):
    legacy = build_candidate(*inputs)
    path = build_candidate(*inputs, combined=True)
    assert path != legacy and path == build_candidate(*inputs, combined=True)
    assert "scoring_labels" not in json.loads(legacy.read_bytes())["fields"]
    labels = json.loads(path.read_bytes())["fields"]["scoring_labels"]
    assert labels == {"body": {fixture.SOURCE_ID: ["Filed", "Court"]}, "summary": {fixture.SOURCE_ID: ["Filed"]}}
    assert json.loads((path.parent / "identity.json").read_bytes())["scoring_labels"] == labels
    original = pq.read_table(list(legacy.parent.glob("part-*.parquet")))
    result = pq.read_table(list(path.parent.glob("part-*.parquet")))
    assert result.select(fixture.SCHEMA.names).equals(original.select(fixture.SCHEMA.names))
    assert result["score_summary"].equals(original["score_summary"])
    for row in result.to_pylist():
        assert "Court: nyeb" in row["body"]
        assert "Court: nyeb" not in row["score_body"]
        assert row["score_body"].count(fixture.POSITION_TOKEN) == (2 if row["document_date"] else 1)
        assert len(row["body"].encode()) == len(row["score_body"].encode())
    assert "Court Square Trust" in result["score_body"][2].as_py()
    assert "École & Médical Filings" in result["score_body"][3].as_py()


def test_combined_requires_markers_and_protects_source_text():
    dockets, courts = fixture.synthetic_inputs()
    with pytest.raises(ValueError, match="position token"):
        fixture.paired(dockets.slice(0, 1), courts, combined=True)
    row = dockets.slice(0, 1).to_pylist()[0]
    name = "Court: West | Filed: 2000"
    data = pa.Table.from_pylist([dict(row, case_name=name)], schema=dockets.schema)
    out = fixture.paired(data, courts, combined=True, position_token=True)
    assert name in out["score_body"][0].as_py()
