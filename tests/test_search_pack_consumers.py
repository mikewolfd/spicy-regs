"""Packs as their readers take them: DDK's key decoder, SpicyEngine's pack tool and ``fast-search``'s packer.

The decoder is the one in the vendored wheel, and its tests always run. The tool and the packer are not dependencies
of this repository, so their tests run where both checkouts are at hand::

    SPICYENGINE_CHECKOUT=<spicyengine> PYTHONPATH=<fast-search>/src \\
        uv run --no-sync pytest tests/test_search_pack_consumers.py
"""

from __future__ import annotations

import ast
import importlib.util
import json
import os
import re
import sys
import zipfile
from collections.abc import Callable, Mapping
from datetime import date
from functools import cache
from itertools import product
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs import data_dictionary
from spicy_regs.search_pack import (
    ALL_COLLECTION_NAMES,
    CollectionBuildResult,
    SourcePackSpec,
    bm25_score,
    build_collection_pack,
    encode_exact_key_with_mode,
    get_collection_spec,
    shard_index,
    tokenize_text,
)
from spicy_regs.transforms.build_comments_search import COMMENTS_SEARCH_SCHEMA


@cache
def _ddk_decoder() -> Callable[..., dict[str, Any]]:
    """``ddk.serenedb_policy.decode_member_key`` as shipped: importing ``ddk`` needs packages that CI leaves out."""
    [wheel] = (Path(__file__).parents[1] / "vendor").glob("data_design_kit-*.whl")
    with zipfile.ZipFile(wheel) as archive:
        module = ast.parse(archive.read("ddk/serenedb_policy.py"))
    [decoder] = [node for node in module.body if getattr(node, "name", None) == "decode_member_key"]
    names: dict[str, Any] = {"Any": Any, "re": re}
    exec(compile(ast.Module([decoder], []), str(wheel), "exec"), names)
    return names["decode_member_key"]


def _column_types(source: SourcePackSpec) -> dict[str, str]:
    """A source table's columns and types: its contract, or where it has none the columns that its pack binds."""
    if source.source_id == "comments_search":
        with duckdb.connect() as con:
            table = con.from_arrow(COMMENTS_SEARCH_SCHEMA.empty_table())
            return dict(zip(table.columns, map(str, table.types), strict=True))
    if contract := _contracts().get(source.table_name):
        return contract
    facets = (column for columns in source.facet_column_map.values() for column in columns)
    filters = (entry["column"] for entry in source.row_filters)
    bound = (*source.key_fields, *source.title_columns, *source.text_source_columns, *facets, *filters)
    return {column: "BIGINT" if column == "tenure" else "VARCHAR" for column in bound}


@cache
def _contracts() -> dict[str, dict[str, str]]:
    return {table: dict(columns) for table, columns in data_dictionary.expected_schemas().items()}


def _decode(source: SourcePackSpec, member_key: str) -> dict[str, Any]:
    types = _column_types(source)
    fields = [(c, "integer" if types[c] in ("BIGINT", "INTEGER") else "string") for c in source.key_fields]
    return _ddk_decoder()(member_key, fields, source.key_encoding, source.nullable_key_fields)


def _typed_rows(source: SourcePackSpec) -> pa.Table:
    """Three rows of the source's own columns and types. The first leaves out every key part that may be absent."""
    fixed = {entry["column"]: entry["value"] for entry in source.row_filters if entry.get("op") == "="}

    def value(column: str, kind: str) -> str:
        if column in fixed:
            return f"'{fixed[column]}'"
        if kind == "VARCHAR":
            text = f"'{column} ' || i"
            return f"""'["' || {text} || '"]'""" if column.endswith("_json") else text
        if kind == "VARCHAR[]":
            return f"['{column} ' || i]"
        if kind.startswith(("DATE", "TIMESTAMP")):
            return "DATE '2026-01-01' + i::INTEGER"
        return "NULL" if kind.startswith("STRUCT") or kind.endswith("[]") else "i"

    columns = []
    for column, kind in _column_types(source).items():
        present = f"CASE WHEN i > 1 THEN {value(column, kind)} END"
        columns.append(
            f'({present if column in source.nullable_key_fields else value(column, kind)})::{kind} AS "{column}"'
        )
    with duckdb.connect(config={"TimeZone": "UTC"}) as con:
        return con.execute(f"SELECT {', '.join(columns)} FROM range(1, 4) rows(i)").to_arrow_table()


def _build(
    tmp_path: Path, collection: str, tables: Mapping[str, pa.Table | dict[str, Any]], **options: Any
) -> CollectionBuildResult:
    inputs = {}
    for source, table in tables.items():
        inputs[source] = tmp_path / "in" / f"{source}.parquet"
        inputs[source].parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(table if isinstance(table, pa.Table) else pa.table(table), inputs[source])
    return build_collection_pack(get_collection_spec(collection), inputs, tmp_path / "staged", **options)


def _docs(result: CollectionBuildResult) -> list[dict[str, Any]]:
    return [row for shard in result.shards for row in pq.read_table(shard.docs_path).to_pylist()]


def _labels(*labels: str) -> dict[str, Any]:
    return {
        "entity_id": ["org:1"] * len(labels),
        "label_kind": ["trade_name"] * len(labels),
        "label": list(labels),
        "tenure": pa.array([None] * len(labels), pa.int64()),
    }


# --------------------------------------------------------------------------- #
# DDK turns a published key back into its record
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize("collection", ALL_COLLECTION_NAMES)
def test_every_published_key_decodes_to_the_columns_it_was_made_of(tmp_path: Path, collection: str) -> None:
    sources = {source.source_id: source for source in get_collection_spec(collection).sources}
    tables = {name: _typed_rows(source) for name, source in sources.items()}
    result = _build(tmp_path, collection, tables, shard_count=2)
    decoded: dict[str, list[dict[str, Any]]] = {name: [] for name in sources}
    published = {source.default_source_id: source for source in sources.values()}
    for row in _docs(result):
        source = published[row["source_id"]]
        decoded[source.source_id].append(_decode(source, row["member_key"]))
    for name, source in sources.items():
        rows = tables[name].select(list(source.key_fields)).to_pylist()
        wanted = [{c: v.isoformat() if isinstance(v, date) else v for c, v in row.items()} for row in rows]
        assert sorted(decoded[name], key=repr) == sorted(wanted, key=repr), name
    assert not any(result.unresolved_keys_by_source.values())


def test_free_text_in_a_key_reads_back_exactly_or_not_at_all() -> None:
    """Every label of up to four characters over what an escape would be made of. The decoder would undo none."""
    fields = [("id", "string"), ("label", "string"), ("tenure", "integer")]
    keys = set()
    for label in ("".join(chars) for size in range(1, 5) for chars in product("a%@240", repeat=size)):
        row = {"id": "e%1", "label": label, "tenure": None}
        key, encoding = encode_exact_key_with_mode(
            row,
            tuple(row),
            "at",
            nullable_key_fields=frozenset({"tenure"}),
            allow_at_in_free_text_keys=frozenset({"label"}),
        )
        whole = {"member_key": key}
        assert _ddk_decoder()(key, fields, encoding, {"tenure"}) == (whole if "@" in label else row)
        keys.add(key)
    assert len(keys) == 6 + 6**2 + 6**3 + 6**4


def test_keys_that_ddk_cannot_split_are_counted(tmp_path: Path) -> None:
    [_, labels, _] = get_collection_spec("spicy_entities").sources
    names = ["100% Pure", "Fee %40 EPA", "Fee %2540 EPA", "Fee @ EPA", "a@b@c", "x" * 1439]
    result = _build(tmp_path, "spicy_entities", {"entity_labels": _labels(*names)})
    decoded = {row["title"]: (row["member_key"], _decode(labels, row["member_key"])) for row in _docs(result)}
    assert {name for name, (key, record) in decoded.items() if record == {"member_key": key}} == set(names[3:])
    for name in names[:3]:
        assert decoded[name][1] == {"entity_id": "org:1", "label_kind": "trade_name", "label": name, "tenure": None}
    assert result.unresolved_keys_by_source == {"entity_labels": 3}


# --------------------------------------------------------------------------- #
# SpicyEngine and fast-search pack what is staged
# --------------------------------------------------------------------------- #


@pytest.fixture(scope="session")
def pack_tool() -> Any:
    """SpicyEngine's ``migrate_to_fast_search.py``, with a ``fast-search`` for it to pack through."""
    pytest.importorskip("fast_search")
    checkout = os.environ.get("SPICYENGINE_CHECKOUT")
    if not checkout:
        pytest.skip("SPICYENGINE_CHECKOUT names no spicyengine checkout")
    path = Path(checkout) / "tools" / "migrate_to_fast_search.py"
    spec = importlib.util.spec_from_file_location("migrate_to_fast_search", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def _pack(tool: Any, result: CollectionBuildResult) -> Path:
    """Pack a staged collection as it asks to be packed, and return its archive."""
    out = result.output_dir.parent / "archives"
    options = ["--collections-manifest", str(result.collections_manifest_path), "--out", str(out)]
    assert tool.main(["pack", *options]) == 0
    return out / result.collection / f"{result.collection}-r000001"


def _open(archive: Path) -> Any:
    readers = pytest.importorskip("fast_search.server_archive")
    split = (archive / "multi_shard_manifest.json").is_file()
    return (readers.MultiShardArchiveReader if split else readers.ServerArchiveReader).open(archive, require_seal=True)


def _matches(reader: Any, query: str) -> dict[str, float]:
    """Documents that match, best first. A search fills its page with others, which score nothing."""
    found = reader.search(query, mode="lexical", resolve_external_ids=True)
    return {name: score for name, score in zip(found.external_ids, found.scores.tolist(), strict=True) if score > 0}


@pytest.mark.parametrize("collection", ALL_COLLECTION_NAMES)
def test_the_packer_makes_the_archive_that_a_pack_states(tmp_path: Path, pack_tool: Any, collection: str) -> None:
    sources = get_collection_spec(collection).sources
    tables = {source.source_id: _typed_rows(source) for source in sources}
    result = _build(tmp_path, collection, tables, shard_count=3, release_id="r1")
    archive = _pack(pack_tool, result)
    assert result.multi_shard_manifest_path is not None
    stated = json.loads(result.multi_shard_manifest_path.read_text())
    assert json.loads((archive / "multi_shard_manifest.json").read_text()) == stated
    with _open(archive) as reader:
        assert (reader.num_docs, reader.has_global_idf) == (3 * len(sources), True)
        for row in _docs(result):
            assert len(reader.lookup_record_doc_id(row["source_id"], row["member_key"])) == 1


@pytest.mark.parametrize("shard_count", [1, 2])
def test_an_archive_scores_with_the_staged_statistics(tmp_path: Path, pack_tool: Any, shard_count: int) -> None:
    """Two documents match, one in each of two shards whose own statistics would rank them the other way round."""
    ids: list[list[str]] = [[], []]
    for i in range(80):
        ids[shard_index(f"court_parentheticals@{i}", 2)].append(str(i))
    [short, *first], [long, *second] = ids[0][:11], ids[1][:11]
    texts = {short: "tariff " + "word " * 9, long: "tariff " + "word " * 24}
    texts |= dict.fromkeys(first, "other words") | dict.fromkeys(second, "other words " * 70)
    table = {"parenthetical_id": list(texts), "text": list(texts.values())}
    result = _build(tmp_path, "court_parentheticals", {"court_parentheticals": table}, shard_count=shard_count)

    with _open(_pack(pack_tool, result)) as reader:
        found = _matches(reader, "tariff")
    assert list(found) == [f"court_parentheticals:{short}", f"court_parentheticals:{long}"]
    tokens = [tokenize_text(texts[key]) for key in (short, long)]
    scores = [bm25_score({"tariff": 1}, len(words), ["tariff"], result.global_stats) for words in tokens]
    assert list(found.values()) == pytest.approx(scores, rel=1e-6)


@pytest.mark.parametrize("shard_count", [1, 2])
def test_the_tool_checks_the_statistics_a_pack_names(tmp_path: Path, pack_tool: Any, shard_count: int) -> None:
    """A title stands in for missing text there too. The second half shows that agreement was not for want of a check."""
    grants = {"filing_id": ["F1", "F2"], "entry_ordinal": [1, 1], "recipient_name": [None, "Food Bank"]}
    result = _build(tmp_path, "nonprofit_irs990", {"irs990_grants": grants}, shard_count=shard_count)
    assert {row["title"]: (row["text"], row["doc_len"]) for row in _docs(result)}["F1"] == ("", 1)
    with _open(_pack(pack_tool, result)) as reader:
        assert list(_matches(reader, "f1")) == ["irs990_grants:F1@1"]

    stats = json.loads(result.global_stats_path.read_text())
    stats["total_doc_len"] += 2
    stats["avgdl"] += 1
    result.global_stats_path.write_text(json.dumps(stats))
    options = [
        "--dataset",
        str(result.dataset_manifest_path),
        "--lexical-mode",
        "fsbm3" if shard_count > 1 else "fsbm2",
    ]
    with pytest.raises(ValueError, match="total_doc_len"):
        pack_tool.main(["pack", *options, "--out", str(tmp_path / "refused")])


def test_a_label_over_the_key_limit_is_packed_and_found(tmp_path: Path, pack_tool: Any) -> None:
    label = "Consolidated " + "x" * 1426
    assert len(label) == 1439
    result = _build(tmp_path, "spicy_entities", {"entity_labels": _labels(label, "Acme Inc")})
    [overlong] = result.overlong_keys
    with _open(_pack(pack_tool, result)) as reader:
        assert list(_matches(reader, "consolidated")) == [f"entity_labels:{overlong['memberKey']}"]
        assert len(reader.lookup_record_doc_id("entity_labels", overlong["memberKey"])) == 1
