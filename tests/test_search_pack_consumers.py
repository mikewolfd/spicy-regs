"""Packs as their readers take them: DDK's search policy, SpicyEngine's pack tool and ``fast-search``'s packer.

The policy is the one in the vendored wheel, and its tests always run. The tool and the packer are not dependencies
of this repository, so their tests run where both checkouts are at hand::

    SPICYENGINE_CHECKOUT=<spicyengine> PYTHONPATH=<fast-search>/src \\
        uv run --no-sync pytest tests/test_search_pack_consumers.py
"""

from __future__ import annotations

import importlib.util
import json
import os
import sys
import zipimport
from collections.abc import Mapping
from datetime import date
from functools import cache
from itertools import product
from pathlib import Path
from types import ModuleType
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs import data_dictionary, ddk_bridge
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
def _ddk_policy() -> Any:
    """``ddk.serenedb_policy`` as the wheel ships it, whether or not ``ddk`` is installed.

    CI installs neither ``ddk`` nor ``blake3``, which the module imports and routing never calls. Under a name of its
    own the package does not pass for ``ddk``, so the tests that skip without one still do.
    """
    [wheel] = (Path(__file__).parents[1] / "vendor").glob("data_design_kit-*.whl")
    package = ModuleType("vendored_ddk")
    package.__path__ = [f"{wheel}/ddk"]
    code = zipimport.zipimporter(str(wheel)).get_code("ddk")
    assert code is not None
    exec(code, package.__dict__)
    sys.modules[package.__name__] = package
    with pytest.MonkeyPatch.context() as patch:
        if importlib.util.find_spec("blake3") is None:
            stand_in = ModuleType("blake3")
            stand_in.__dict__["blake3"] = None
            patch.setitem(sys.modules, "blake3", stand_in)
        return importlib.import_module("vendored_ddk.serenedb_policy")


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


def _search_through_ddk(result: CollectionBuildResult) -> dict[str, list[dict[str, Any]]]:
    """What DDK gives a caller who searches each table of the pack, by its alias in the public catalog.

    The catalog discloses the tables whole and maps searches to them by the pack's own source map. In place of an
    engine, every document of the pack is a hit, so DDK has to know its own and drop the rest.
    """
    policy = _ddk_policy()
    definitions, disclosed = {}, {}
    for source in get_collection_spec(result.collection).sources:
        types = _column_types(source)
        alias = ddk_bridge._normalize_dataset_alias(source.table_name)
        definitions[alias] = {
            "properties": [
                {
                    "name": column,
                    "logicalType": "integer" if kind in ("BIGINT", "INTEGER") else "string",
                    "required": column not in source.nullable_key_fields,
                }
                for column, kind in types.items()
            ]
        }
        lists = [[{"field": column}, {"each": True}] for column, kind in types.items() if kind.endswith("[]")]
        disclosed[alias] = [*([{"field": column}] for column in types), *lists]
    catalog = {
        "audience": "public",
        "datasets": [{"alias": alias} for alias in definitions],
        "extensions": {
            "urn:ddk:catalog:assembly": {"datasetDefinitions": definitions, "disclosedDefinitionPaths": disclosed},
            ddk_bridge.SEARCH_SOURCE_MAP_EXT: json.loads(result.manifest_path.read_text())["ddkSourceMap"]["targets"],
        },
    }
    meta = {"preparedFields": json.loads(result.dataset_manifest_path.read_text())["fields"]}
    hits = [{name: row[name] for name in ("source_id", "member_key", "title")} for row in _docs(result)]
    found = {}
    for alias in definitions:
        maps, dataset, asked, _ = policy._resolve_scope_and_allowed(catalog, "public", {"dataset": alias}, "search")
        found[alias] = policy.sanitize_search_results(hits, asked, dataset, maps, True, meta)
    return found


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
# DDK turns a search hit back into its record
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize("collection", ALL_COLLECTION_NAMES)
def test_ddk_routes_every_hit_to_its_table_and_the_columns_of_its_key(tmp_path: Path, collection: str) -> None:
    """A hit whose ``source_id`` is not in the source map is dropped without a word."""
    sources = {ddk_bridge._normalize_dataset_alias(s.table_name): s for s in get_collection_spec(collection).sources}
    tables = {source.source_id: _typed_rows(source) for source in sources.values()}
    result = _build(tmp_path, collection, tables, shard_count=2)
    for alias, hits in _search_through_ddk(result).items():
        source = sources[alias]
        rows = tables[source.source_id].select(list(source.key_fields)).to_pylist()
        wanted = [{c: v.isoformat() if isinstance(v, date) else v for c, v in row.items()} for row in rows]
        assert sorted((hit["locator"]["primaryKey"] for hit in hits), key=repr) == sorted(wanted, key=repr), alias
        assert {(hit["source_id"], hit["locator"]["dataset"]) for hit in hits} == {(source.default_source_id, alias)}
    assert not any(result.unresolved_keys_by_source.values())
    assert json.loads(result.manifest_path.read_text())["exactKey"]["sources"].keys() == {
        source.default_source_id for source in sources.values()
    }
    # The one collection whose rows merge is the one that needs a list of their URLs.
    listing = {"source_urls" in pq.read_schema(shard.docs_path).names for shard in result.shards}
    assert listing == {collection == "rulemaking_dockets"}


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
        assert _ddk_policy().decode_member_key(key, fields, encoding, {"tenure"}) == (whole if "@" in label else row)
        keys.add(key)
    assert len(keys) == 6 + 6**2 + 6**3 + 6**4


def test_two_free_text_parts_never_give_two_records_one_key() -> None:
    """Every pair of values of up to three characters over the decoder's separator and what JSON escapes."""
    names = ["".join(chars) for size in range(4) for chars in product('a@"\\', repeat=size)]
    columns = ("organization", "name")
    keys = set()
    for pair in product(names, repeat=2):
        row = dict(zip(columns, pair, strict=True))
        key, encoding = encode_exact_key_with_mode(
            row, columns, "at", nullable_key_fields=frozenset(columns), allow_at_in_free_text_keys=frozenset(columns)
        )
        read = _ddk_policy().decode_member_key(key, [(column, "string") for column in columns], "at")
        if "@" in "".join(pair):
            # DDK is told the source's encoding and not the row's, so it has to hand this key back whole.
            assert (encoding, json.loads(key), read) == ("json", list(pair), {"member_key": key})
        else:
            assert (encoding, read) == ("at", row)
        keys.add(key)
    assert len(keys) == len(names) ** 2 == 85**2


def test_keys_that_ddk_cannot_split_are_counted(tmp_path: Path) -> None:
    names = ["100% Pure", "Fee %40 EPA", "Fee %2540 EPA", "Fee @ EPA", "a@b@c", "x" * 1439]
    result = _build(tmp_path, "spicy_entities", {"entity_labels": _labels(*names)})
    found = {hit["title"]: hit["locator"]["primaryKey"] for hit in _search_through_ddk(result)["entity-labels"]}
    published = {row["title"]: row["member_key"] for row in _docs(result)}
    for name in names[:3]:
        assert found.pop(name) == {"entity_id": "org:1", "label_kind": "trade_name", "label": name, "tenure": None}
    assert found == {name: {"member_key": published[name]} for name in names[3:]}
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


def _formats(archive: Path, name: str) -> set[str]:
    """The formats of an archive's files of one name, one to a shard, as the first eight bytes of each have it."""
    return {path.read_bytes()[:8].decode() for path in archive.rglob(name)}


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


@pytest.mark.parametrize("collection", ALL_COLLECTION_NAMES)
def test_an_archive_has_the_formats_that_a_default_pack_states(tmp_path: Path, pack_tool: Any, collection: str) -> None:
    """``fast-search`` writes ``FSBM0003`` only into the shards of a split collection."""
    spec = get_collection_spec(collection)
    result = _build(tmp_path, collection, {source.source_id: _typed_rows(source) for source in spec.sources})
    archive = _pack(pack_tool, result)
    stated = json.loads(result.manifest_path.read_text())
    alone = spec.recommended_shards == 1
    assert _formats(archive, "lexical.fsbm*.bin") == {"FSBM0002" if alone else "FSBM0003"} == {stated["bm25"]["format"]}
    assert stated["bm25"]["singleArchive"] == alone == (not (archive / "multi_shard_manifest.json").exists())
    assert _formats(archive, "exact_keys_v2.meta.bin") == {stated["exactKey"]["format"]}
    assert _formats(archive, "filters.roar") == {stated["facets"]["format"]}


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

    archive = _pack(pack_tool, result)
    # A build may choose other than its collection's default, and the format goes by that.
    stated = json.loads(result.manifest_path.read_text())["bm25"]["format"]
    assert _formats(archive, "lexical.fsbm*.bin") == {stated} == {"FSBM0003" if shard_count > 1 else "FSBM0002"}
    with _open(archive) as reader:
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


def test_meetings_that_read_alike_are_packed_apart_with_all_their_pages(tmp_path: Path, pack_tool: Any) -> None:
    """The first two would join to one key. The other two have one key, so they are one document with two pages."""
    pages = [f"https://example.gov/{i}" for i in range(4)]
    meetings = {
        "rin": ["2060-AA01"] * 4,
        "meeting_date": ["2026-02-01"] * 4,
        "requestor_organization": ["Acme", "Acme@amy", "Org", "Org"],
        "requestor_name": ["amy@example.org", "example.org", None, None],
        "title": ["Air Rule"] * 4,
        "url": pages,
    }
    result = _build(tmp_path, "rulemaking_dockets", {"oira_meetings": meetings})
    records = []
    with _open(_pack(pack_tool, result)) as reader:
        for hit in _search_through_ddk(result)["oira-meetings"]:
            [document] = reader.lookup_record_doc_id("oira_meetings", hit["member_key"])
            record = reader.metadata.get_record(int(document))
            records.append((hit["locator"]["primaryKey"], record["source_url"], record["source_urls"]))
    key = {"rin": "2060-AA01", "meeting_date": "2026-02-01"}
    apart = [
        r"""["2060-AA01","2026-02-01","Acme","amy\u0040example.org"]""",
        r"""["2060-AA01","2026-02-01","Acme\u0040amy","example.org"]""",
    ]
    assert sorted(records, key=lambda record: record[2]) == [
        ({"member_key": apart[0]}, pages[0], pages[:1]),
        ({"member_key": apart[1]}, pages[1], pages[1:2]),
        (key | {"requestor_organization": "Org", "requestor_name": None}, None, pages[2:]),
    ]
