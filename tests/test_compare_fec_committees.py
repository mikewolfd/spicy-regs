"""Offline review of the committee directory comparison and its refusal cases."""

from __future__ import annotations

from datetime import date
import hashlib
import importlib.util
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

_spec = importlib.util.spec_from_file_location(
    "compare_fec_committees", Path(__file__).parents[1] / "scripts" / "compare_fec_committees.py"
)
assert _spec and _spec.loader
audit = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(audit)

ID = "C00000001"
OTHER = "C00000002"
CANDIDATE = "H8TN02283"
DATE = date(2026, 12, 6)
ENTITY = dict(entity_kind="organization", source_system="fec_committee", source_identifier=ID)


def _row(key=ID, **values):
    return (
        dict(
            committee_id=key,
            name="Sample",
            first_file_date=date(2026, 1, 2),
            last_file_date=DATE,
            cycles=[2024, 2026],
            candidate_ids=[CANDIDATE],
        )
        | values
    )


def _text(row):
    result = dict(row)
    for field in ("first_file_date", "last_file_date"):
        if result[field] is not None:
            result[field] = result[field].isoformat()
    for field in ("cycles", "candidate_ids"):
        result[field + "_json"] = json.dumps(result.pop(field))
    return result


def _write(root, name, rows, schema=None):
    path = root / (name + ".parquet")
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), path)
    file = {"path": str(path.relative_to(root)), "sha256": hashlib.sha256(path.read_bytes()).hexdigest()}
    return {"rows": len(rows), "files": [file]}


def _pair(root, fork, upstream):
    return {
        "fork": _write(root, "fork", fork, audit.SUBJECT),
        "upstream": _write(root, "upstream", upstream, audit.TEXT),
    }


def test_normalizes_dates_and_lists_but_preserves_order_repeats_and_missing(tmp_path):
    rows = [
        _row(candidate_ids=[CANDIDATE, None, CANDIDATE]),
        _row(OTHER, candidate_ids=None, last_file_date=None),
        _row("C00000003", candidate_ids=[], cycles=None),
        _row("C00000004", candidate_ids=["NONSTANDARD"]),
    ]
    upstream = list(map(_text, rows))
    upstream[0]["candidate_ids_json"] = f'["{CANDIDATE}", "{CANDIDATE}", null]'
    upstream[0]["cycles_json"] = "[2024,2026,2026]"
    upstream[1]["candidate_ids_json"] = "[]"
    upstream[2]["cycles_json"] = None
    upstream[2]["candidate_ids_json"] = "null"
    manifest = _pair(tmp_path, rows, list(reversed(upstream)))
    report = audit.compare(manifest, base=tmp_path, since=DATE)
    assert report["identical"] == 1
    assert report["window"] == {"shared": 3, "identical": 1}
    assert report["different_by_field"]["cycles"] == 1
    assert report["different_by_field"]["candidate_ids"] == 3
    assert report["changed"][0]["fork"]["candidate_ids"] == [CANDIDATE, None, CANDIDATE]
    assert report["changed"][0]["upstream"]["in_window"] is True
    assert report["changed"][1]["fork"]["in_window"] is None
    coverage = report["coverage"]["upstream"]
    assert coverage["invalid_candidate_identifier_preserved"] == 1
    assert coverage["candidate_ids_json_null"] == coverage["cycles_sql_null"] == 1


@pytest.mark.parametrize(
    "field,bad",
    [
        ("first_file_date", "2026-02-29"),
        ("last_file_date", "2026-01-01T00:00:00Z"),
        ("last_file_date", ""),
        ("cycles_json", "[true]"),
        ("cycles_json", '["2026"]'),
        ("candidate_ids_json", "[42]"),
        ("candidate_ids_json", "['non-JSON']"),
        ("candidate_ids_json", "{}"),
    ],
)
def test_lossy_conversions_cannot_match_a_null(tmp_path, field, bad):
    row = _row(first_file_date=None, last_file_date=None, cycles=None, candidate_ids=None)
    manifest = _pair(tmp_path, [row], [_text(row) | {field: bad}])
    with pytest.raises(ValueError, match=ID):
        audit.compare(manifest, base=tmp_path)


@pytest.mark.parametrize("invalid", [None, "", " ", "\t", "\n", "\r\n\t  ", "\u00a0", "\t\u2003\v\f", ID])
@pytest.mark.parametrize("side", ["fork", "upstream"])
def test_no_ambiguous_directory_identity(tmp_path, side, invalid):
    rows = [_row(), _row(invalid)]
    manifest = _pair(
        tmp_path, rows if side == "fork" else rows[:1], list(map(_text, rows if side == "upstream" else rows[:1]))
    )
    with pytest.raises(ValueError, match="unique committee IDs"):
        audit.compare(manifest, base=tmp_path)


def test_nonblank_ids_are_compared_verbatim(tmp_path):
    padded = f" {ID}\t"
    manifest = _pair(tmp_path, [_row(padded)], [_text(_row())])
    report = audit.compare(manifest, base=tmp_path)
    assert report["shared"] == 0
    assert report["only"]["fork"][0]["committee_id"] == padded


def test_distinct_dates_one_sided_ids_and_same_cycle_history(tmp_path):
    rows = [_row(last_file_date=date(2026, 10, 4)), _row(OTHER)]
    upstream = [_text(_row()), _text(_row("C00000003"))]
    manifest = _pair(tmp_path, rows, upstream)
    history = [
        dict(committee_id=ID, cycle=2024, organization_type="T", candidate_id=CANDIDATE),
        dict(committee_id=ID, cycle=2026, organization_type="M", candidate_id=None),
        dict(committee_id=OTHER, cycle=2024, organization_type="C", candidate_id=None),
    ]
    manifest["fec_committee_history"] = _write(tmp_path, "history", history)
    report = audit.compare(manifest, base=tmp_path, since=DATE)
    assert report["shared"] == 1 and report["identical"] == 0
    assert report["changed"][0]["fields"] == ["last_file_date"]
    assert report["changed"][0]["fork"]["in_window"] is False
    assert report["only"]["fork"][0]["committee_id"] == OTHER
    assert report["only"]["upstream"][0]["committee_id"] == "C00000003"
    assert report["history"]["disputed"][0]["organization_type"] == "M"
    assert report["history"]["disputed"][1]["matched_cycle"] is None
    assert report["links"]["fec_committee_history"]["lost"] == [OTHER]
    manifest["fec_committee_history"] = _write(tmp_path, "duplicates", history + history[:1])
    with pytest.raises(ValueError, match="history identity"):
        audit.compare(manifest, base=tmp_path)


def _linked_pair(tmp_path, directory):
    manifest = _pair(tmp_path, directory, list(map(_text, directory)))
    columns = {}
    for join in audit.JOINS:
        (column,) = join.child_columns
        columns.setdefault(join.child, {})[column] = (
            " c00000001\t" if join.has_normalization and join.child_transforms != ("nonempty",) else ID
        )
        row = {**columns[join.child], **dict(join.child_filter)}
        if join.child == "fec_committee_history":
            row.update(cycle=2026, organization_type="M", candidate_id=CANDIDATE)
        rows = [row]
        if join.child_filter:
            rows.append({column: OTHER, join.child_filter[0][0]: "outside-scope"})
        manifest[join.child] = _write(tmp_path, join.child, rows)
    manifest["entity_identifiers"] = _write(tmp_path, "entities", [ENTITY, ENTITY | {"source_system": "other"}])
    return manifest


def test_every_link_uses_its_filters_and_missing_targets_are_visible(tmp_path):
    manifest = _linked_pair(tmp_path, [_row()])
    path = tmp_path / "manifest.json"
    out = tmp_path / "result.json"
    path.write_text(json.dumps(manifest))
    assert audit.main([str(path), "--report", str(out)]) == 0
    report = json.loads(out.read_text())
    assert set(report["links"]) == {audit.link_name(join) for join in audit.JOINS} | {"entity_identifiers"}
    assert len(report["links"]) == len(audit.JOINS) + 1
    assert all(link["fork"]["rows"] == 1 and link["fork"]["missing"] == 0 for link in report["links"].values())
    assert report["history"]["disputed"] == []
    manifest["entity_identifiers"] = _write(tmp_path, "duplicates", [ENTITY, ENTITY])
    manifest["org_committee_links"] = _write(tmp_path, "links", [{"committee_id": OTHER}])
    del manifest["fec_candidate_history"]
    path.write_text(json.dumps(manifest))
    assert audit.main([str(path), "--report", str(out)]) == 1
    report = json.loads(out.read_text())
    assert report["failed_links"] == ["entity_identifiers", "org_committee_links"]
    assert report["missing_links"] == ["fec_candidate_history"]


@pytest.mark.parametrize(
    "target,expected_keys",
    [
        ({"source_system": "other"}, 0),
        ({"source_identifier": None}, 0),
        ({"source_identifier": " \t"}, 0),
        ({"source_identifier": OTHER}, 1),
    ],
)
def test_no_peer_matches_cannot_pass(tmp_path, target, expected_keys):
    manifest = _linked_pair(tmp_path, [_row()])
    manifest["entity_identifiers"] = _write(tmp_path, "entities", [ENTITY | target])
    path = tmp_path / "manifest.json"
    out = tmp_path / "result.json"
    path.write_text(json.dumps(manifest))
    assert audit.main([str(path), "--report", str(out)]) == 1
    report = json.loads(out.read_text())
    assert report["failed_links"] == ["entity_identifiers"]
    assert report["links"]["entity_identifiers"]["target_keys"] == expected_keys


def test_scoped_and_peer_links_allow_partial_but_not_zero_matches(tmp_path):
    manifest = _linked_pair(tmp_path, [_row(), _row(OTHER)])
    filings = [{"reporting_committee_id": key} for key in ("C00000003", ID)]
    manifest["fec_filings"] = _write(tmp_path, "filings", filings)
    report = audit.compare(manifest, base=tmp_path)
    assert report["failed_links"] == []
    assert report["links"]["fec_filings"]["fork"]["missing"] == 1
    assert report["links"]["entity_identifiers"]["fork"]["missing"] == 1
    manifest["fec_filings"] = _write(tmp_path, "filings", filings[:1])
    assert audit.compare(manifest, base=tmp_path)["failed_links"] == ["fec_filings"]


def test_each_committee_column_of_one_table_is_reported(tmp_path):
    manifest = _linked_pair(tmp_path, [_row()])
    rows = [{"reporting_committee_id": OTHER, "beneficiary_committee_id": ID}]
    manifest["fec_disbursements"] = _write(tmp_path, "disbursements", rows)
    report = audit.compare(manifest, base=tmp_path)
    assert report["failed_links"] == ["fec_disbursements.reporting_committee_id"]
    assert report["links"]["fec_disbursements.beneficiary_committee_id"]["fork"]["missing"] == 0


@pytest.mark.parametrize("literal", ["links[1]", "links?", "links*", "part[1]/links"])
def test_unlisted_neighbors_never_affect_pinned_links(tmp_path, literal):
    manifest = _linked_pair(tmp_path, [_row()])
    neighbor = "part1/links" if "/" in literal else "links1"
    for name in (literal, neighbor):
        (tmp_path / name).parent.mkdir(exist_ok=True)
    manifest["org_committee_links"] = _write(tmp_path, literal, [{"committee_id": OTHER}])
    path = tmp_path / "manifest.json"
    out = tmp_path / "result.json"
    path.write_text(json.dumps(manifest))
    for key in (ID, OTHER):
        _write(tmp_path, neighbor, [{"committee_id": key}])
        assert audit.main([str(path), "--report", str(out)]) == 1
        report = json.loads(out.read_text())
        assert report["failed_links"] == ["org_committee_links"]
        link = report["links"]["org_committee_links"]["fork"]
        assert link["rows"] == link["missing"] == 1
        assert link["missing_examples"] == [OTHER]


@pytest.mark.parametrize("table", ["fec_committee_history", "org_committee_links", "fec_committee_relationship_profiles"])
@pytest.mark.parametrize("invalid", [None, " \t", "\u2003"])
def test_valid_row_cannot_hide_missing_committee_identity(tmp_path, table, invalid):
    manifest = _linked_pair(tmp_path, [_row()])
    rows = [dict(committee_id=key, cycle=2026, organization_type="M", candidate_id=None) for key in (ID, invalid)]
    manifest[table] = _write(tmp_path, table, rows)
    with pytest.raises(ValueError, match="identity"):
        audit.compare(manifest, base=tmp_path)


@pytest.mark.parametrize("cycle", [None, 1978, 2025, 2026.5, 2026.0, "2026"])
def test_history_requires_an_integer_master_cycle(tmp_path, cycle):
    manifest = _pair(tmp_path, [_row()], [_text(_row())])
    history = [dict(committee_id=ID, cycle=cycle, organization_type="M", candidate_id=CANDIDATE)]
    manifest["fec_committee_history"] = _write(tmp_path, "history", history)
    with pytest.raises(ValueError, match="history identity"):
        audit.compare(manifest, base=tmp_path)


def test_committee_financial_profiles_require_an_entity_id_after_filtering(tmp_path):
    manifest = _linked_pair(tmp_path, [_row()])
    rows = [dict(entity_kind="committee", entity_id=ID), dict(entity_kind="candidate", entity_id=None)]
    manifest["fec_financial_profiles"] = _write(tmp_path, "profiles", rows)
    assert audit.compare(manifest, base=tmp_path)["failed_links"] == []
    rows[1]["entity_kind"] = "committee"
    manifest["fec_financial_profiles"] = _write(tmp_path, "profiles", rows)
    with pytest.raises(ValueError, match="fec_financial_profiles identity.*entity_id"):
        audit.compare(manifest, base=tmp_path)


@pytest.mark.parametrize("invalid", [None, " \t"])
def test_only_in_scope_peer_ids_are_required(tmp_path, invalid):
    manifest = _linked_pair(tmp_path, [_row()])
    rows = [ENTITY, ENTITY | {"source_identifier": invalid, "source_system": "other"}]
    manifest["entity_identifiers"] = _write(tmp_path, "entities", rows)
    assert audit.compare(manifest, base=tmp_path)["failed_links"] == []
    rows.append(ENTITY | {"source_identifier": invalid})
    manifest["entity_identifiers"] = _write(tmp_path, "entities", rows)
    assert audit.compare(manifest, base=tmp_path)["failed_links"] == ["entity_identifiers"]


def test_nullable_references_and_publisher_blanks_stay_visible(tmp_path):
    manifest = _linked_pair(tmp_path, [_row()])
    expenditures = [{"reporting_committee_id": key} for key in (ID, None)]
    summaries = [{"committee_native_id": key} for key in (ID, "", None)]
    manifest["fec_independent_expenditures"] = _write(tmp_path, "expenditures", expenditures)
    manifest["fec_reported_financial_summaries"] = _write(tmp_path, "summaries", summaries)
    report = audit.compare(manifest, base=tmp_path)
    assert report["failed_links"] == []
    assert report["links"]["fec_independent_expenditures"]["fork"]["nulls"] == 1
    stats = report["links"]["fec_reported_financial_summaries"]["fork"]
    assert stats["nulls"] == 1 and stats["missing_examples"] == [""]


def test_missing_column_in_one_part_cannot_pass_as_nullable_values(tmp_path):
    manifest = _linked_pair(tmp_path, [_row()])
    entry = manifest["fec_independent_expenditures"]
    entry["files"].extend(_write(tmp_path, "second", [{"different_field": OTHER}])["files"])
    entry["rows"] += 1
    with pytest.raises(ValueError, match="schema"):
        audit.compare(manifest, base=tmp_path)


def test_refuses_replaced_bytes_missing_parts_and_untyped_columns(tmp_path):
    manifest = _pair(tmp_path, [_row()], [_text(_row())])
    manifest["fork"]["rows"] = 2
    with pytest.raises(ValueError, match="Incomplete selection"):
        audit.compare(manifest, base=tmp_path)
    manifest["fork"]["rows"] = 1
    _write(tmp_path, "fork", [_row(OTHER)], audit.SUBJECT)
    with pytest.raises(ValueError, match="digest"):
        audit.compare(manifest, base=tmp_path)
    manifest["fork"] = _write(tmp_path, "wrong", [{"committee_id": ID}])
    with pytest.raises(ValueError, match="schema"):
        audit.compare(manifest, base=tmp_path)


@pytest.mark.parametrize("source", ["manifest.json", "fork.parquet", "upstream.parquet", "entities.parquet"])
@pytest.mark.parametrize("alias", ["direct", "symlink", "hardlink"])
def test_refuses_output_over_a_source(tmp_path, source, alias):
    manifest = _linked_pair(tmp_path, [_row()])
    path = tmp_path / "manifest.json"
    path.write_text(json.dumps(manifest))
    inputs = {p: hashlib.sha256(p.read_bytes()).digest() for p in tmp_path.iterdir()}
    output = tmp_path / "result.json"
    if alias == "direct":
        output = tmp_path / source
    elif alias == "symlink":
        output.symlink_to(tmp_path / source)
    else:
        output.hardlink_to(tmp_path / source)
    with pytest.raises(SystemExit) as error:
        audit.main([str(path), "--report", str(output)])
    assert error.value.code == 2
    assert all(hashlib.sha256(p.read_bytes()).digest() == digest for p, digest in inputs.items())
