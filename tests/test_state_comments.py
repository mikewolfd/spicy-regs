import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs.transforms.build_state_comments import build_state_comments


def test_local_state_comment_copy_scrubs_text_and_preserves_input_and_keys(tmp_path):
    source = tmp_path / "input.parquet"
    table = pa.table({
        "jurisdiction": ["VA", "VA"], "comment_id": ["001", "002"],
        "url": ["https://example.invalid/1", None],
        "title": ["Public\x00 input", ""], "comment": ["fixture+state@gma\x00il.com", None],
        "author": ["Test public@agency.gov", "fixture+state@outlook.com"],
    })
    pq.write_table(table, source)
    with pytest.raises(ValueError, match="separate"):
        build_state_comments(source, source)
    cleaned = pq.read_table(build_state_comments(source, tmp_path / "clean.parquet"))
    assert cleaned.schema == table.schema
    assert cleaned.select(["jurisdiction", "comment_id", "url"]).equals(table.select(["jurisdiction", "comment_id", "url"]))
    assert cleaned["title"].to_pylist() == ["Public input", ""]
    assert cleaned["comment"].to_pylist() == ["[redacted]", None]
    assert cleaned["author"].to_pylist() == ["Test public@agency.gov", "[redacted]"]
    assert pq.read_table(source).equals(table)


def test_state_comment_batches_share_row_groups(tmp_path):
    from spicy_regs.parquet_layout import ROW_GROUP_ROWS

    path = tmp_path / "input.parquet"
    count = ROW_GROUP_ROWS + 17
    pq.write_table(pa.table({"comment": ["fixture"] * count}), path, row_group_size=4096)
    meta = pq.read_metadata(build_state_comments(path, tmp_path / "public.parquet"))
    assert [meta.row_group(i).num_rows for i in range(meta.num_row_groups)] == [ROW_GROUP_ROWS, 17]


def test_private_contact_lines_removed_but_agency_address_kept(tmp_path):
    source = tmp_path / "private.parquet"
    agency = "Virginia Department of Example\n100 Fixture Street"
    pq.write_table(pa.table({"comment": [
        "Tell the agency I live at 203 Example Lane Apt 4\n(202) 555-0100\x01 000-00-0000",
        agency,
    ]}), source)
    public = pq.read_table(build_state_comments(source, tmp_path / "public.parquet"))
    assert public["comment"].to_pylist() == ["Tell the agency I live at [redacted]\n[redacted] [redacted]", agency]
