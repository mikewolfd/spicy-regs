"""Bill list and printing repairs use only local rows and retain the publisher's evidence."""

import pyarrow as pa
import pyarrow.parquet as pq
from spicy_docs.schemas import TABLE_CONTRACTS

from spicy_regs import legislative_tables
from spicy_regs.processing_checkpoints import sidecar_path
from spicy_regs.transforms.bill_family_hygiene import clean_cosponsors, reconcile_actions


def _table(root, dataset, rows):
    path = root / f"{dataset}.parquet"
    schema = pa.schema([(c, pa.string()) for c in TABLE_CONTRACTS[dataset].columns])
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), path)
    return path


def test_duplicate_actions_preserve_source_order_latest_and_page_provenance(tmp_path):
    bill = "119-hres-41"
    base = dict(
        bill_id=bill,
        action_date="2025-01-14",
        action_code="H11100",
        action_text="Referred",
        source_system_name="House",
        is_latest_action="false",
    )
    rows = [
        base | dict(action_index="legacy"),
        base | dict(action_index="10"),
        base | dict(action_index="2"),
        base | dict(action_index="3", source_system_name="Library of Congress"),
        base | dict(action_index="4", action_committees_json='[{"name":"Different"}]'),
        base | dict(action_index="5", source_page_sha256="page", source_page_row_index="1"),
        base | dict(action_index="6", source_page_sha256="page", source_page_row_index="2"),
        base | dict(action_index="7", action_code="1025"),
        base | dict(action_index="8", action_code="1025", is_latest_action="true"),
        base | dict(bill_id="119-s-1", action_index="0"),
    ]
    actions = _table(tmp_path, "bill_actions", rows)
    bills = _table(
        tmp_path,
        "congress_bills",
        [
            dict(bill_id=bill, action_count="7"),
            dict(bill_id="119-s-1", action_count="0"),
            dict(bill_id="92-s-2", action_count=None),
            dict(bill_id="119-s-3", action_count="1"),
        ],
    )
    assert not reconcile_actions(bills, actions, only=("119-s-1",))
    assert pq.read_table(bills)["action_count"].to_pylist() == ["7", "1", None, "1"]
    assert reconcile_actions(bills, actions) == {(bill, "legacy"), (bill, "10"), (bill, "7")}
    kept = pq.read_table(actions)
    assert kept["action_index"].to_pylist() == ["2", "3", "4", "5", "6", "8", "0"]
    assert kept["is_latest_action"].to_pylist().count("true") == 1
    assert pq.read_table(bills)["action_count"].to_pylist() == ["6", "1", None, "0"]
    assert not reconcile_actions(bills, actions)


def test_only_exact_active_repeats_collapse_and_inverted_date_keeps_xml(tmp_path):
    active = dict(bill_id="118-hr-6720", bioguide_id="A000376", sponsorship_date="2024-06-03", input_sha256="capture")
    withdrawn = dict(active, bioguide_id="other", sponsorship_withdrawn_date="2024-06-12")
    xml = "<item><sponsorshipWithdrawnDate>2003-01-26</sponsorshipWithdrawnDate></item>"
    rows = [
        active | dict(cosponsor_index="legacy", source_path="item[1]"),
        active | dict(cosponsor_index="41", source_path="item[42]"),
        active | dict(cosponsor_index="46", sponsorship_date="2024-06-12"),
        active | dict(cosponsor_index="100", source_path="item[101]"),
        active | dict(cosponsor_index="101", input_sha256="other"),
        withdrawn | dict(cosponsor_index="1"),
        withdrawn | dict(cosponsor_index="2"),
        dict(
            bill_id="108-s-1587",
            bioguide_id="test",
            sponsorship_date="2003-10-14",
            cosponsor_index="8",
            sponsorship_withdrawn_date="2003-01-26",
            sponsorship_withdrawn_date_status="valid",
            source_path="item[9]",
            source_xml=xml,
        ),
        dict(bill_id="109-s-1", cosponsor_index="0", is_original_raw="true", sponsorship_date="2005-01-01"),
    ]
    from unittest.mock import Mock

    evidence = Mock()
    path = _table(tmp_path, "bill_cosponsors", rows)
    for _ in range(2):
        clean_cosponsors(path, evidence)
        kept = pq.read_table(path).to_pylist()
        assert [row["cosponsor_index"] for row in kept] == ["41", "46", "101", "1", "2", "8", "0"]
        assert kept[0]["source_path"] == "item[42]" and kept[1]["sponsorship_date"] == "2024-06-12"
        assert kept[4]["sponsorship_withdrawn_date"] == "2024-06-12"
        assert kept[5]["sponsorship_withdrawn_date"] is None
        assert (kept[5]["source_xml"], kept[5]["source_path"]) == (xml, "item[9]")
        assert kept[6]["sponsorship_date"] == "2005-01-01"
    evidence.event.assert_called_once_with(
        "inverted-cosponsor-withdrawal",
        bill_id="108-s-1587",
        cosponsor_index="8",
        input_sha256=None,
        source_path="item[9]",
        sponsorship_date="2003-10-14",
        raw_withdrawal="2003-01-26",
    )


def test_impossible_printing_dates_round_trip_with_locator_and_legacy_checkpoints(tmp_path):
    bill = "110-hr-6124"
    bills = _table(tmp_path, "congress_bills", [dict(bill_id=bill, introduced_date="2008-05-22")])
    dates = ["2000-07-14T03:59:59Z", "2007-04-29", "2008-05-21", "2008-05-22"]
    versions = _table(
        tmp_path,
        "bill_versions",
        [
            dict(
                bill_id=bill,
                source="congress",
                version_code=code,
                version_date=stamp,
                requested_url="https://example.org/",
            )
            for code, stamp in zip(("public-law", "eh", "ih", "rh"), dates, strict=True)
        ],
    )
    public = tmp_path / "public" / "bill_versions.parquet"
    legislative_tables.to_public("bill_versions", versions, public, bills=bills)
    cleaned = [None, None, *dates[2:]]
    assert pq.read_table(public)["version_date"].to_pylist() == cleaned
    restored = tmp_path / "restored.parquet"
    legislative_tables.as_builder_input("bill_versions", [public], restored)
    assert pq.read_table(restored)["version_date"].to_pylist() == dates
    assert pq.read_table(restored)["requested_url"].to_pylist() == ["https://example.org/"] * 4
    checkpoint = sidecar_path(public)
    pq.write_table(pq.read_table(checkpoint).drop(["version_date"]), checkpoint)
    legislative_tables.as_builder_input("bill_versions", [public], restored)
    assert pq.read_table(restored)["version_date"].to_pylist() == cleaned
