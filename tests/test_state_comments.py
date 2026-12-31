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
