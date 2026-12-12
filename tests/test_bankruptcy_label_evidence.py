"""Verify private producer evidence against independent typed facts and displayed bytes."""

import hashlib
import json
from datetime import date

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs import bankruptcy_search_fixture as fixture
from spicy_regs.bankruptcy_label_evidence import export_evidence
from spicy_regs.transforms.build_courtlistener_bankruptcy_dockets import SCHEMA


@pytest.fixture()
def sample(tmp_path):
    dockets = pa.Table.from_pylist(
        [
            dict(
                cl_docket_id="01",
                court_id="x",
                case_name="École <b>Filed</b> &amp; Court 🐝",
                date_filed=date(1770, 2, 3),
                blocked=True,
                date_blocked=date(2010, 3, 4),
            ),
            dict(cl_docket_id="02", court_id=None, case_name="Court: Filed", blocked=False),
            dict(cl_docket_id="03", court_id=None, case_name="Filed", date_filed=date(2023, 4, 5), blocked=None),
        ],
        schema=SCHEMA,
    )
    courts = pa.table(dict(court_id=["x"], short_name=["Court of Montréal"], full_name=["Example"]))
    prepared = fixture.paired(dockets, courts, position_token=True)
    tables = {"dockets": dockets, "courts": courts, "A": prepared.select(fixture.SCHEMA.names)}
    for arm, prefix in (("D", "score_"), ("F", "court_")):
        tables[arm] = prepared.select([*fixture.SCHEMA.names, prefix + "body", prefix + "summary"]).rename_columns(
            [*fixture.SCHEMA.names, "score_body", "score_summary"]
        )
    paths = {k: tmp_path / f"{k}.parquet" for k in tables}
    for k, path in paths.items():
        fixture.write_sample(tables[k], path)
    return paths, {k: hashlib.sha256(path.read_bytes()).hexdigest() for k, path in paths.items()}, tmp_path / "out"


def test_position_proof_and_unchanged_source_values(sample):
    paths, pins, output = sample
    receipt = export_evidence(paths, pins, output, release="one")
    original = receipt.read_bytes()
    assert export_evidence(paths, pins, output, release="one").read_bytes() == original
    info = json.loads(original)
    assert info["labels"] == {"body.Filed": 2, "summary.Filed": 2, "body.Court": 1}
    assert info["blocked"] == {"true": 1, "false": 1, "null": 1}
    data = (output / "rows.jsonl").read_bytes()
    assert info["rows_sha256"] == hashlib.sha256(data).hexdigest()
    first, absent, last = map(json.loads, data.splitlines())
    assert first["member_key"] == "01" and first["document_date"] is None
    assert first["date_filed"] == "1770-02-03" and first["date_blocked"] == "2010-03-04"
    assert first["blocked"] is True and absent["blocked"] is False and last["blocked"] is None
    assert absent["spans"] == [] and absent["date_filed"] is None
    assert last["document_date"] == "2023-04-05" and last["spans"][1]["start"] == 0
    assert b"Filed" in data and b"Montr" not in data
    public = pq.read_table(paths["A"]).to_pylist()[0]
    for span in first["spans"]:
        text = public[span["field"]]
        label = span["label"]
        assert text[span["start"] : span["end"]] == label
        assert text.encode()[span["byte_start"] : span["byte_end"]] == label.encode()
        assert span["byte_start"] > span["start"]
        if span["field"] == "body":
            assert text[span["start"] - 1] == "\n"
            assert text[span["end"]] == ":"
    with pytest.raises(ValueError, match="Conflicting"):
        export_evidence(paths, pins, output, release="other")


@pytest.mark.parametrize("name", ["dockets", "courts", "A", "D", "F"])
def test_incomplete_or_changed_pins_refused(sample, name):
    paths, pins, output = sample
    pins[name] = "0" * 64
    with pytest.raises(ValueError, match="changed"):
        export_evidence(paths, pins, output, release="one")
    assert not output.exists()


@pytest.mark.parametrize("arm", ["A", "D", "F"])
def test_even_a_repinned_wrong_view_is_refused(sample, arm):
    paths, pins, output = sample
    paths[arm] = paths["F" if arm != "F" else "D"]
    pins[arm] = hashlib.sha256(paths[arm].read_bytes()).hexdigest()
    with pytest.raises(ValueError, match="differs"):
        export_evidence(paths, pins, output, release="one")
    assert not output.exists()


@pytest.mark.parametrize("field", ["blocked", "date_filed", "date_blocked", "date_terminated", "cl_docket_id"])
def test_repinned_source_with_coercible_wrong_type_is_refused(sample, field):
    paths, pins, output = sample
    dockets = pq.read_table(paths["dockets"])
    # DuckDB accepts the string "false" in IS TRUE, but the JSON fact would no longer be a boolean.
    cast_type = pa.large_string() if field == "cl_docket_id" else pa.string()
    wrong = dockets.set_column(dockets.schema.get_field_index(field), field, dockets[field].cast(cast_type))
    paths["dockets"] = output.parent / "wrong-type.parquet"
    fixture.write_sample(wrong, paths["dockets"])
    pins["dockets"] = hashlib.sha256(paths["dockets"].read_bytes()).hexdigest()
    with pytest.raises(ValueError, match=f"Expected typed docket column {field}"):
        export_evidence(paths, pins, output, release="one")
    assert not output.exists()
