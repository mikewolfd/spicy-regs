"""Wave 4 parity and source-preserving field alternatives on authored records."""

from datetime import date

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs.bankruptcy_search_fixture import MAX_ROWS, paired, synthetic, synthetic_inputs, write_sample
from spicy_regs.transforms.build_courtlistener_bankruptcy_dockets import SCHEMA


def _docket(**values):
    return pa.Table.from_pylist([dict(cl_docket_id="44", court_id="nyeb", **values)], schema=SCHEMA)


COURTS = pa.table({"court_id": ["nyeb"], "short_name": ["Court of Examples"], "full_name": ["Other"]})


def test_template_only_mask_survives_html_and_preserves_real_words():
    row = paired(
        _docket(
            case_name="  <b>Filed:</b>   École &amp; Médical Filings  ",
            case_name_short="Court: Public",
            date_filed=date(1770, 1, 2),
            date_terminated=date(2013, 6, 20),
            blocked=True,
            date_blocked=date(2020, 6, 30),
            assigned_to_str="Filed 1770-01-02",
        ),
        COURTS,
    ).to_pylist()[0]
    assert row["title"] == "Filed: École & Médical Filings"
    assert row["document_date"] is None
    assert row["courts"] == ["nyeb"]
    assert row["report_years"] == []
    assert (
        row["summary"] == "Court of Examples (nyeb) | Filed 1770-01-02 | Terminated 2013-06-20 | Judge Filed 1770-01-02"
    )
    assert row["body"] == (
        "Case: Filed: École & Médical Filings\nShort caption: Court: Public\nCourt: Court of Examples (nyeb)\n"
        "CourtListener docket ID: 44\nFiled: 1770-01-02 | Status: Terminated 2013-06-20 | "
        "Search-blocked on CourtListener (2020-06-30)\nAssigned judge: Filed 1770-01-02"
    )
    assert row["score_body"] == row["body"].replace("\nFiled:", "\n     :")
    assert row["score_summary"] == row["summary"].replace("| Filed ", "|       ")
    assert row["court_body"] == row["body"].replace("\nCourt:", "\n     :")
    assert row["court_summary"] == row["summary"]


def test_synthetic_canary_roundtrip_and_non_overwrite(tmp_path):
    tab = synthetic()
    path = tmp_path / "paired.parquet"
    write_sample(tab, path)
    with pytest.raises(FileExistsError):
        write_sample(tab, path)
    assert pq.read_table(path).equals(tab)
    rows = {r["member_key"]: r for r in tab.to_pylist()}
    assert len(rows) == 6008
    assert rows["10004"]["title"] == "École & Médical Filings"
    assert rows["10005"]["summary"] == rows["10005"]["score_summary"]
    assert rows["10005"]["document_date"] is None
    assert "cl_docket:10005" in rows["10005"]["identifiers"]
    assert rows["10007"]["score_summary"] == "      2020-01-02 | Open / Active"
    assert rows["10008"]["summary"].startswith("Docket A12345 | Filed 2020")
    assert rows["10008"]["score_summary"].startswith("Docket A12345 |       2020")
    assert {k for k, r in rows.items() if "Filings" in r["score_body"]} == {"10002", "10004", "10006"}
    for r in rows.values():
        for field in ("body", "summary"):
            for arm in ("score_", "court_"):
                assert len(r[field].encode()) == len(r[arm + field].encode())
                assert len(r[field]) == len(r[arm + field])


@pytest.mark.parametrize("value", ["\ue000", "&#57344;" * 5, "\ue001" * 5])
def test_marker_collision_refuses_ambiguous_output(value):
    with pytest.raises(ValueError, match="ambiguous|altered"):
        paired(_docket(case_name=value), COURTS)


def test_duplicate_or_unbounded_inputs_are_rejected():
    dockets = _docket()
    with pytest.raises(ValueError, match="docket keys"):
        paired(pa.concat_tables([dockets, dockets]), COURTS)
    with pytest.raises(ValueError, match="court IDs"):
        paired(dockets, pa.concat_tables([COURTS, COURTS]))
    with pytest.raises(ValueError, match="bounded"):
        paired(pa.table({"n": range(MAX_ROWS + 1)}), COURTS)
    with pytest.raises(ValueError, match="bounded"):
        paired(dockets.slice(0, 0), COURTS)


def test_invalid_display_and_identifier_inputs_refused():
    with pytest.raises(ValueError, match="markup"):
        paired(_docket(case_name="&lt;b&gt;Example&lt;/b&gt; &lt;span " + "x" * 300 + "&gt;"), COURTS)
    with pytest.raises(ValueError, match="Invalid key"):
        paired(_docket(docket_number="bad\x00key"), COURTS)


@pytest.mark.parametrize(
    ("space", "fallback"),
    [(" ", True), ("\f", True), ("\v", False), ("\u00a0", False), ("\u2001", False)],
)
def test_legacy_arrow_dash_whitespace_trigger(space, fallback):
    name = f"—{space}Caption"
    result = paired(_docket(case_name=name), COURTS)
    assert result["title"][0].as_py() == ("Bankruptcy Docket Caption" if fallback else name)


def test_position_token_replaces_only_template_spans_after_cleaning():
    dockets = _docket(case_name="École <b>Filed:</b> Documents", date_filed=date(2020, 1, 2))
    control = paired(dockets, COURTS).to_pylist()[0]
    row = paired(dockets, COURTS, position_token=True).to_pylist()[0]
    assert row["body"] == control["body"]
    assert row["summary"] == control["summary"]
    assert row["score_body"] == row["body"].replace("\nFiled:", "\nqzxvx:")
    assert row["score_summary"] == row["summary"].replace("| Filed ", "| qzxvx ")
    assert row["court_body"] == row["body"].replace("\nCourt:", "\nqzxvx:")
    assert row["court_summary"] == row["summary"]
    for field in ("body", "summary"):
        for prefix in ("score_", "court_"):
            assert len(row[field].encode()) == len(row[prefix + field].encode())


@pytest.mark.parametrize("value", ["QzXvX", "qzx&#118;x", "the qzxvxs", "QZXVX2020"])
def test_position_token_rejects_source_collisions_in_optional_arm_only(value):
    dockets = _docket(case_name=value)
    assert paired(dockets, COURTS).num_rows == 1
    with pytest.raises(ValueError, match="Reserved position token"):
        paired(dockets, COURTS, position_token=True)


def test_lookup_join_preserves_input_order_for_matched_and_missing_courts():
    dockets, _ = synthetic_inputs()
    mixed = dockets.take(pa.array([6, 2, 0, 7, 1]))
    assert paired(mixed, COURTS)["member_key"].to_pylist() == mixed["cl_docket_id"].to_pylist()
