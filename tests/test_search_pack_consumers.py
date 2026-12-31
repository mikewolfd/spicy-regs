"""Packs as their readers take them: DDK's search client, SpicyEngine's pack tool and ``fast-search``'s packer and server.

The client is the one in the vendored wheel, and its tests always run: on a stand-in for the server, and on the server
itself where it is at hand. It and the tool are not dependencies of this repository, so give both checkouts to run all::

    SPICYENGINE_CHECKOUT=<spicyengine> PYTHONPATH=<fast-search>/src \\
        uv run --no-sync pytest tests/test_search_pack_consumers.py
"""

from __future__ import annotations

import importlib.util
import json
import os
import re
import sys
import threading
import zipimport
from collections.abc import Callable, Container, Iterator, Mapping
from contextlib import ExitStack
from datetime import date
from functools import cache
from itertools import product
from pathlib import Path
from types import ModuleType
from typing import Any
from urllib.parse import parse_qs, urlsplit

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs import ddk_bridge, odcs_contracts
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
from spicy_regs.transforms.build_comments_search import COMMENTS_SEARCH_SCHEMA, _shape_comment_search_row

#: What a row says of itself for the engine, which DDK leaves out of the record that it shows.
_BOOKKEEPING = {
    *("doc_id", "source_id", "member_key", "table_name", "exact_key", "key_encoding"),
    *("doc_len", "term_count_unique", "text_sha256", "shard"),
}
_SOURCE_MAP = ddk_bridge.SEARCH_SOURCE_MAP_EXT
#: What the public catalog itself says of court opinions. DDK adds it to the entry of the pack.
_BRIDGE_ENTRY = {"court_opinions": ddk_bridge.SEARCH_SOURCES_BY_ID["court_opinions"].to_ddk_target()}
_Answer = tuple[int, dict[str, str], bytes]


@cache
def _ddk() -> Any:
    """``ddk.serenedb``, DDK's search client, as the wheel ships it, whether or not ``ddk`` is installed.

    CI installs neither ``ddk`` nor ``blake3``, which the client imports and a search never calls. Under a name of its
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
        return importlib.import_module("vendored_ddk.serenedb")


@cache
def _contracts() -> dict[str, dict[str, Any]]:
    """Every enrolled contract's definition of its table, which the public catalog repeats."""
    loaded = map(odcs_contracts.load_enrolled_family_contract, sorted(odcs_contracts.FAMILY_TABLES))
    return {table["name"]: table for contract in loaded if contract for table in contract[0]["schema"]}


def _definition(source: SourcePackSpec) -> dict[str, Any]:
    """A source table's contract. Five tables have none: theirs is written the same way, for what their packs bind."""
    if contract := _contracts().get(source.table_name):
        return contract
    schema = COMMENTS_SEARCH_SCHEMA
    if source.source_id != "comments_search":
        lists = (*source.facet_column_map.values(), source.key_fields, source.title_columns, source.text_source_columns)
        columns = [*source.identifiers_columns, *(entry["column"] for entry in source.row_filters)]
        columns += [source.date_column, source.source_url_field, *(column for held in lists for column in held)]
        named = dict.fromkeys(filter(None, columns))
        schema = pa.schema([(column, pa.int64() if column == "tenure" else pa.string()) for column in named])
    write = odcs_contracts.arrow_type_to_odcs_property
    return {"properties": [write(field.type, name=field.name, nullable=field.nullable) for field in schema]}


def _granted(node: Mapping[str, Any], path: tuple[dict[str, Any], ...] = ()) -> Iterator[list[dict[str, Any]]]:
    """Every path into a definition. The bridge publishes its tables whole, so the public catalog grants them all."""
    if path:
        yield list(path)
    if "items" in node:
        yield from _granted(node["items"], (*path, {"each": True}))
    for child in node.get("properties", ()):
        yield from _granted(child, (*path, {"field": child["name"]}))


def _alias(source: SourcePackSpec) -> str:
    return ddk_bridge._normalize_dataset_alias(source.table_name)


def _source_map(collection: str, catalog: Mapping[str, Any]) -> dict[str, Any]:
    """The map that a collection's spec makes for a catalog. It asks ``ddk`` what is public, which here is the wheel."""
    package = _ddk().__package__
    with pytest.MonkeyPatch.context() as patch:
        patch.setitem(sys.modules, "ddk.catalog_query", sys.modules[f"{package}.catalog_query"])
        return get_collection_spec(collection).ddk_source_map(catalog)


def _catalog(
    collection: str, withheld: Container[str] = (), source_map: Mapping[str, Any] | None = None
) -> dict[str, Any]:
    """The public catalog of every table that feeds a collection, or one with some of them ``withheld``.

    Without another ``source_map`` it has the one that the collection's spec makes for it.
    """
    definitions = {}
    for source in get_collection_spec(collection).sources:
        definitions[_alias(source)] = _definition(source)
        for table in sorted(source.source_tables - {source.table_name}):
            definitions[ddk_bridge._normalize_dataset_alias(table)] = _contracts()[table]
    keys = {alias: ddk_bridge._odcs_primary_key_columns(definition) for alias, definition in definitions.items()}
    paths = {alias: [] if alias in withheld else [*_granted(table)] for alias, table in definitions.items()}
    assembly = {"datasetDefinitions": definitions, "disclosedDefinitionPaths": paths}
    extensions: dict[str, Any] = {"urn:ddk:catalog:assembly": assembly}
    catalog = {
        "audience": "public",
        "datasets": [
            {"alias": alias, "disclosure": "withheld"} if alias in withheld else {"alias": alias}
            for alias in definitions
        ],
        "identities": [
            {
                "dataset": alias,
                "kind": "key",
                "fields": [{"virtual": False, "path": [{"field": column}]} for column in key],
            }
            for alias, key in keys.items()
            if key
        ],
        "extensions": extensions,
    }
    extensions[_SOURCE_MAP] = _source_map(collection, catalog) if source_map is None else source_map
    return catalog


def _rows_by_id(result: CollectionBuildResult) -> dict[str, dict[str, Any]]:
    return {f"{row['source_id']}:{row['member_key']}": row for row in _docs(result)}


class _StandIn:
    """Answers DDK's client as ``fast-search`` does for a pack, looking for words only where a request says to look."""

    def __init__(self, result: CollectionBuildResult) -> None:
        fields = json.loads(result.dataset_manifest_path.read_text())["fields"]
        prepared = ("key", "title", "text", "url", "identifiers", "date_default")
        dates = [fields["date_default"]] if "date_default" in fields else []
        # The server filters by every list that a pack holds, whether or not ``dataset.json`` calls it a filter.
        lists = [column.name for column in pq.read_schema(result.shards[0].docs_path) if pa.types.is_list(column.type)]
        filters = sorted({*lists} - {fields["identifiers"]})
        self.rows = _rows_by_id(result)
        self.metadata = {
            "preparedFields": {name: fields.get(name) for name in prepared},
            "filterFields": [{"name": name, "column": name} for name in filters],
            "dateFields": [{"name": name, "column": name} for name in dates],
        }

    def __call__(self, method: str, url: str, headers: Any, body: bytes | None, timeout: float) -> _Answer:
        answer: dict[str, Any] = self.metadata
        if body is not None:
            asked = json.loads(body)
            if asked["query"] and not (asked["search_fields"]["text"] or asked["search_fields"]["include_title"]):
                return 400, {}, json.dumps({"error": "This dataset has no searchable text"}).encode()
            answer = {"results": [self._shown(name) for name in self.rows if self._matches(name, asked)]}
        elif urlsplit(url).path == "/v1/record":
            [name] = parse_qs(urlsplit(url).query)["id"]
            answer = {**self._shown(name), "record": self.rows[name]}
        return 200, {}, json.dumps({"configVersion": "0" * 64, **answer}).encode()

    def _shown(self, name: str) -> dict[str, Any]:
        row = self.rows[name]
        shown = {column: row[column] for column in ("source_id", "member_key", "title", "source_url")}
        return {"id": name, "publication_date": row["date_value"], **shown}

    def _matches(self, name: str, asked: Mapping[str, Any]) -> bool:
        row, scope = self.rows[name], asked["search_fields"]
        texts = [row["text"] or row["title"]] * bool(scope["text"]) + [row["title"]] * scope["include_title"]
        return (
            row["source_id"] == asked["source_id"]
            and set(tokenize_text(asked["query"])) <= {word for text in texts for word in tokenize_text(text or "")}
            and asked.get("identifier") in (None, *row["identifiers"])
            and all(set(values) & set(row[facet]) for facet, values in asked["filters"].items())
        )


class _Reader:
    """DDK's client, with a pack's tables as the public catalog has them and the source map of the pack's manifest."""

    def __init__(self, result: CollectionBuildResult, url: str, answers: Callable[..., _Answer]) -> None:
        stated = json.loads(result.manifest_path.read_text())["ddkSourceMap"]
        self.catalog = _catalog(result.collection, source_map=stated["targets"])
        self.sent: list[dict[str, Any]] = []

        def transport(method: str, url: str, headers: Any, body: bytes | None, timeout: float) -> _Answer:
            if body is not None:
                self.sent.append(json.loads(body))
            return answers(method, url, headers, body, timeout)

        self.client = _ddk().SereneDbSearchAdapter(url, http_transport=transport)

    def search(self, alias: str, **asked: Any) -> dict[str, dict[str, Any]]:
        """What a caller who searches one table gets, by record ID."""
        found = self.client.search({"dataset": alias, "limit": 50, **asked}, catalog=self.catalog)["results"]
        return {hit["id"]: hit for hit in found}

    def finds(self, alias: str, **asked: Any) -> set[str]:
        """The records that a search finds: none where it is refused, for want of a column that is open to it."""
        try:
            return {*self.search(alias, **asked)}
        except _ddk().CatalogError as refusal:
            assert re.search("not disclosed|no searchable text", str(refusal))
            return set()

    def record(self, name: str) -> dict[str, Any]:
        """A record as ``project_search_record`` leaves it."""
        return self.client.record(name, catalog=self.catalog)["record"]


def _read_stand_in(result: CollectionBuildResult) -> _Reader:
    return _Reader(result, "http://stand-in", _StandIn(result))


def _says(real: Any, said: Any) -> bool:
    """Whether ``real`` holds all that ``said`` does."""
    if isinstance(said, dict):
        return all(_says(real.get(key), value) for key, value in said.items())
    if isinstance(said, list):
        return len(real) == len(said) and all(map(_says, real, said))
    return real == said


@pytest.fixture(params=["stand-in", "fast-search"])
def read_with_ddk(request: pytest.FixtureRequest) -> Iterator[Callable[[CollectionBuildResult], _Reader]]:
    """Put a staged pack behind DDK's client, on the stand-in and then as the archive that ``fast-search`` serves."""
    if request.param == "stand-in":
        yield _read_stand_in
        return
    tool = request.getfixturevalue("pack_tool")
    http = pytest.importorskip("fast_search.http_server")
    with ExitStack() as serving:

        def read(result: CollectionBuildResult) -> _Reader:
            registry = http.CollectionRegistry([http.CollectionSpec(result.collection, _pack(tool, result))])
            server = http.SearchArchiveHTTPServer(("127.0.0.1", 0), registry, http_workers=2)
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            for step in (thread.join, server.server_close, server.shutdown):  # An exit stack takes the last one first.
                serving.callback(step)

            def answers(*asked: Any) -> _Answer:
                status, headers, raw = _ddk().default_serenedb_http_transport(*asked)
                if urlsplit(asked[1]).path == "/v1/catalogs":
                    metadata = json.loads(raw)
                    assert _says(metadata, _StandIn(result).metadata)
                    # The server says ``null`` where a filter expands to no other, and DDK refuses metadata with that.
                    for entry in metadata["filterFields"]:
                        assert entry.pop("expansionColumn") is None
                    raw = json.dumps(metadata).encode()
                return status, headers, raw

            return _Reader(result, f"http://127.0.0.1:{server.server_address[1]}", answers)

        yield read


def _typed_rows(source: SourcePackSpec, table: Mapping[str, Any] | None = None) -> pa.Table:
    """Three rows of the source's table, or of one it joins, in the columns and types of its definition.

    Each text names its column. The first row leaves out every key part that may be absent.
    """
    fixed = {entry["column"]: entry["value"] for entry in source.row_filters if entry.get("op") == "="}

    def value(column: str, kind: str) -> str:
        if column == "blocked":
            return "FALSE"
        if column in fixed:
            return f"'{fixed[column]}'"
        if kind.startswith(("DATE", "TIMESTAMP")) or column == source.date_column:
            return "DATE '2026-01-01' + i::INTEGER"
        if column == source.source_url_field:
            return f"'https://example.gov/{column} ' || i"
        if kind == "VARCHAR":
            text = f"'{column} ' || i"
            return f"""'["' || {text} || '"]'""" if column.endswith("_json") else text
        if kind == "VARCHAR[]":
            return f"['{column} ' || i]"
        return "NULL" if kind.startswith("STRUCT") or kind.endswith("[]") else "i"

    empty = odcs_contracts.odcs_schema_to_pyarrow(table or _definition(source)).empty_table()
    with duckdb.connect(config={"TimeZone": "UTC"}) as con:
        typed = con.from_arrow(empty)
        columns = []
        for column, kind in zip(typed.columns, map(str, typed.types), strict=True):
            always = value(column, kind)
            present = f"CASE WHEN i > 1 THEN {always} END" if column in source.nullable_key_fields else always
            columns.append(f'({present})::{kind} AS "{column}"')
        return con.execute(f"SELECT {', '.join(columns)} FROM range(1, 4) rows(i)").to_arrow_table()


def _build(
    tmp_path: Path, collection: str, tables: Mapping[str, pa.Table | dict[str, Any]], **options: Any
) -> CollectionBuildResult:
    """Build a collection from its sources' tables, with any that a source joins beside them."""
    spec = get_collection_spec(collection)
    paths = {}
    for name, table in tables.items():
        paths[name] = tmp_path / "in" / f"{name}.parquet"
        paths[name].parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(table if isinstance(table, pa.Table) else pa.table(table), paths[name])
    inputs = {source.source_id: paths.pop(source.source_id) for source in spec.sources if source.source_id in paths}
    return build_collection_pack(spec, inputs, tmp_path / "staged", companion_tables=paths, **options)


def _build_all(tmp_path: Path, collection: str, **options: Any) -> CollectionBuildResult:
    """Build a whole collection from three rows of every table that feeds it."""
    tables = {}
    for source in get_collection_spec(collection).sources:
        joined = source.source_tables - {source.table_name}
        tables |= {source.source_id: _typed_rows(source)}
        tables |= {name: _typed_rows(source, _contracts()[name]) for name in joined}
    return _build(tmp_path, collection, tables, **options)


#: Texts by opinion and cluster ID that ``court_opinions`` does not bear out: it has opinion 402 in cluster 302, and has
#: neither of the other two opinions.
_STRAY_TEXTS = [("402", "7777777"), ("9999999", "8888888"), ("6666666", "301")]


def _build_court_opinions(tmp_path: Path, texts: list[tuple[str, str]]) -> CollectionBuildResult:
    """Build opinion 401 of cluster 301, and 402 of 302, with a text for each pair of IDs given."""
    clusters = ["301", "302", "7777777", "8888888"]
    tables = {
        "court_opinions": {"opinion_id": ["401", "402"], "cluster_id": ["301", "302"]},
        "court_opinion_texts": {
            "opinion_id": [opinion for opinion, _ in texts],
            "cluster_id": [cluster for _, cluster in texts],
            "markdown": [f"wetlands {opinion} {cluster}" for opinion, cluster in texts],
        },
        "court_opinion_clusters": {
            "cluster_id": clusters, "blocked": [False] * len(clusters),
            "case_name": [f"case {cluster}" for cluster in clusters],
        },
    }
    return _build(tmp_path, "court_opinions", tables, shard_count=1)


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
# DDK searches a pack, and turns a hit back into its record
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize("collection", ALL_COLLECTION_NAMES)
def test_ddk_searches_and_shows_all_that_a_pack_holds_of_every_source(
    tmp_path: Path, read_with_ddk: Any, collection: str
) -> None:
    """DDK treats a pack column as withheld if the map does not say where it is from, and searches without it."""
    result = _build_all(tmp_path, collection, shard_count=2)
    reader, rows = read_with_ddk(result), _rows_by_id(result)
    sources, stated = get_collection_spec(collection).sources, reader.catalog["extensions"][_SOURCE_MAP]
    reader.catalog = _catalog(collection)
    made = reader.catalog["extensions"][_SOURCE_MAP]
    assert [name for name in made if made[name] != stated[name]] == [
        s.default_source_id for s in sources if s.join_spec
    ]
    for source in sources:
        alias = _alias(source)
        name = max(name for name, row in rows.items() if row["source_id"] == source.default_source_id)
        row = rows[name]

        words, titled = tokenize_text(row["text"]), tokenize_text(row["title"] or "")
        hit = reader.search(alias, query=next((word for word in words if word not in titled), words[0]))[name]
        fields = {"text": ["text"], "include_title": bool(source.title_columns), "include_identifiers": True}
        assert reader.sent[-1]["search_fields"] == fields, source.source_id
        shown = {"title": row["title"], "source_url": row["source_url"], "publication_date": row["date_value"]}
        assert {key: hit.get(key) for key in shown} == shown, source.source_id
        assert name in reader.search(alias, identifier=row["identifiers"][0]), source.source_id
        if source.date_column:
            assert name in reader.search(alias, sort="recency"), source.source_id
        for facet in source.facet_fields:
            asked = {facet: row[facet][:1] or ["none"]}
            assert (name in reader.search(alias, filters=asked)) == bool(row[facet]), (source.source_id, facet)

        # DDK searches a facet named after a plain column of the table, but shows its list as empty.
        plain = {column["name"] for column in _definition(source)["properties"] if "items" not in column}
        unseen = _BOOKKEEPING | (plain & set(source.facet_fields))
        held = {column: value for column, value in row.items() if value and column not in unseen}
        record = reader.record(name)
        assert {column: record.get(column) for column in held} == held, source.source_id


@pytest.mark.parametrize(
    ("collection", "source_id", "columns"),
    [
        (
            "comments_search",
            "comments_search",
            _shape_comment_search_row(
                {"comment_id": "EPA-1-2", "title": "Comment from Ana Ruiz", "comment_text": "wetlands license"}, "EPA"
            ),
        ),
        (
            "legislative_regulatory_spine",
            "bill_subjects",
            {"bill_id": "119-hr-1", "subjects": ["Wetlands", "Licenses"]},
        ),
    ],
)
def test_ddk_finds_a_document_by_a_word_of_its_body(
    tmp_path: Path, read_with_ddk: Any, collection: str, source_id: str, columns: dict[str, Any]
) -> None:
    [source] = (source for source in get_collection_spec(collection).sources if source.source_id == source_id)
    schema = COMMENTS_SEARCH_SCHEMA if source_id == "comments_search" else None
    result = _build(tmp_path, collection, {source_id: pa.Table.from_pylist([columns], schema=schema)}, shard_count=1)
    reader = read_with_ddk(result)
    assert reader.search(_alias(source), query="wetlands").keys() == _rows_by_id(result).keys()
    assert reader.sent[-1]["search_fields"]["text"] == ["text"]
    assert not reader.search(_alias(source), query="uplands")


@pytest.mark.parametrize("collection", ALL_COLLECTION_NAMES)
def test_ddk_routes_every_hit_to_its_table_and_the_columns_of_its_key(tmp_path: Path, collection: str) -> None:
    """A hit whose ``source_id`` is not in the source map is dropped without a word."""
    result = _build_all(tmp_path, collection, shard_count=2)
    reader, sources = _read_stand_in(result), get_collection_spec(collection).sources
    for source in sources:
        hits = reader.search(_alias(source)).values()
        rows = _typed_rows(source).select(list(source.key_fields)).to_pylist()
        wanted = [{c: v.isoformat() if isinstance(v, date) else v or "" for c, v in row.items()} for row in rows]
        assert sorted((hit["locator"]["primaryKey"] for hit in hits), key=repr) == sorted(wanted, key=repr)
        assert {(hit["source_id"], hit["locator"]["dataset"]) for hit in hits} == {
            (source.default_source_id, _alias(source))
        }
    assert not any(result.unresolved_keys_by_source.values())
    assert json.loads(result.manifest_path.read_text())["exactKey"]["sources"].keys() == {
        source.default_source_id for source in sources
    }
    # Only a collection that merges rows needs a list of their URLs.
    listing = {"source_urls" in pq.read_schema(shard.docs_path).names for shard in result.shards}
    assert listing == {get_collection_spec(collection).lists_source_urls}


@pytest.mark.parametrize("collection", ALL_COLLECTION_NAMES)
def test_the_source_map_names_every_column_behind_a_document(tmp_path: Path, collection: str) -> None:
    """One left out would be shown even where it is withheld. Each text in these rows names the column it is from.

    A column of a joined table goes by both their names, because DDK looks in the source's own and would find none.
    """
    result = _build_all(tmp_path, collection)
    targets = json.loads(result.manifest_path.read_text())["ddkSourceMap"]["targets"]
    sources = {source.default_source_id: source for source in get_collection_spec(collection).sources}
    for row in _docs(result):
        source, target = sources[row["source_id"]], targets[row["source_id"]]
        called = {
            column["name"]: f"{ddk_bridge._normalize_dataset_alias(table)}.{column['name']}"
            for table in source.source_tables - {source.table_name}
            for column in _contracts()[table]["properties"]
        }
        called |= {column["name"]: column["name"] for column in _definition(source)["properties"]}
        named = {column: set(origins) for column, origins in target["snippetSourceFields"].items()}
        named |= {column: set(origins) for column, origins in target["derivedFieldSources"].items()}
        found = {column: set(re.findall(r"(\w+) \d", str(row[column]))) for column in row.keys() - _BOOKKEEPING}
        found["text"] |= found["title"]  # The packer indexes the title of a document that has no text.
        for column, origins in found.items():
            assert {called[origin] for origin in origins} <= named.get(column, set()), (source.source_id, column)


@pytest.mark.parametrize(
    "withheld",
    [("court-opinion-texts",), ("court-opinion-clusters",), ("court-opinion-texts", "court-opinion-clusters")],
    ids="+".join,
)
def test_ddk_gives_away_nothing_that_a_pack_took_from_a_withheld_table(
    tmp_path: Path, read_with_ddk: Any, withheld: tuple[str, ...]
) -> None:
    """DDK checks the columns of ``court_opinions`` alone, and its documents hold those of two more tables.

    The public catalog has an entry of its own for the source, which DDK adds to the pack's, so both ways are tried.
    """
    result = _build_all(tmp_path, "court_opinions", shard_count=1)
    reader, rows = read_with_ddk(result), _rows_by_id(result)
    stated = reader.catalog["extensions"][_SOURCE_MAP]
    [source] = get_collection_spec("court_opinions").sources
    assert source.join_spec is not None
    taken = {}
    for table, columns in (("court_opinion_texts", "bodyColumns"), ("court_opinion_clusters", "clusterColumns")):
        held = _typed_rows(source, _contracts()[table]).select(source.join_spec[columns]).to_pydict()
        taken[ddk_bridge._normalize_dataset_alias(table)] = {str(v) for values in held.values() for v in values}

    def given_away() -> dict[str, set[str]]:
        """The values from each joined table that are anywhere in what DDK returns of the records."""
        answers = [reader.client.record(name, catalog=reader.catalog) for name in rows]
        said = repr([*reader.search("court-opinions").values(), *answers])
        return {alias: {value for value in values if value in said} for alias, values in taken.items()}

    for beside in ({}, _BRIDGE_ENTRY):
        reader.catalog = _catalog("court_opinions") | {"searchSourceMap": beside}
        assert reader.finds("court-opinions", query="markdown") == rows.keys()
        assert given_away() == taken

        for source_map in (stated, None):
            reader.catalog = _catalog("court_opinions", withheld, source_map) | {"searchSourceMap": beside}
            assert not reader.finds("court-opinions", query="markdown")
            assert reader.sent[-1]["search_fields"]["text"] == []
            # Only a map made for the catalog can tell that the public may see one of the two.
            clusters = source_map is None and "court-opinion-clusters" not in withheld
            by_cluster = [{"query": "case_name"}, {"sort": "recency"}, {"identifier": "cl_docket_id 1"}]
            for asked in [*by_cluster, {"filters": {"court_id": ["court_id 1"]}}]:
                assert bool(reader.finds("court-opinions", **asked)) == clusters, asked
            shown = {alias: bool(values) for alias, values in given_away().items()}
            assert shown == {"court-opinion-texts": False, "court-opinion-clusters": clusters}
            if not clusters:
                with pytest.raises(_ddk().CatalogError, match="not disclosed"):
                    reader.client.facets({"dataset": "court-opinions", "field": "court_id"}, catalog=reader.catalog)


@pytest.mark.parametrize("own", [[("402", "302")], []], ids=["beside-its-own-text", "alone"])
def test_ddk_never_gets_an_id_that_only_the_texts_of_court_opinions_have(
    tmp_path: Path, read_with_ddk: Any, own: list[tuple[str, str]]
) -> None:
    """DDK takes a document's IDs for those of ``court_opinions``, and shows them where the texts are withheld."""
    texts = [("401", "301"), *own]
    result = _build_court_opinions(tmp_path / "strays", [*texts, *_STRAY_TEXTS])
    rows = _rows_by_id(result)
    assert rows == _rows_by_id(_build_court_opinions(tmp_path / "aligned", texts))
    assert sorted(row["identifiers"] for row in rows.values()) == [[*ids] for ids in texts]

    reader = read_with_ddk(result)
    stated = reader.catalog["extensions"][_SOURCE_MAP]
    for withheld, source_map, beside in product(((), ("court-opinion-texts",)), (stated, None), ({}, _BRIDGE_ENTRY)):
        reader.catalog = _catalog("court_opinions", withheld, source_map) | {"searchSourceMap": beside}
        hits = reader.search("court-opinions")
        assert hits.keys() == rows.keys()
        said = repr([*hits.values(), *(reader.client.record(name, catalog=reader.catalog) for name in hits)])
        for stray in ("6666666", "7777777", "8888888", "9999999"):
            assert stray not in said
            assert not reader.finds("court-opinions", identifier=stray)
            assert not reader.finds("court-opinions", query=stray)
        # The manifest's map opens no identifiers, since a docket ID of the clusters is one of them.
        for opinion, cluster in texts:
            found = {f"court_opinions:{opinion}"} if source_map is None else set()
            assert reader.finds("court-opinions", identifier=opinion) == found
            assert reader.finds("court-opinions", identifier=cluster) == found


def test_the_manifest_states_the_join_that_court_opinions_are_built_with(tmp_path: Path) -> None:
    """An engine that joins the tables as the manifest says must leave out the same texts."""
    result = _build_court_opinions(tmp_path, [("401", "301"), *_STRAY_TEXTS])
    join = json.loads(result.manifest_path.read_text())["joins"]["court_opinions"]
    assert join["joins"][0]["where"] == "blocked IS FALSE"
    joined = [f"{entry['type']} JOIN {entry['table']} USING ({', '.join(entry['on'])})" for entry in join["joins"]]
    with duckdb.connect() as con:
        for path in (tmp_path / "in").iterdir():
            con.read_parquet(str(path)).create_view(path.stem)
        stated = con.sql(f"SELECT opinion_id, cluster_id FROM {join['primaryTable']} {' '.join(joined)} WHERE blocked IS FALSE").fetchall()
    assert stated == [("401", "301")]
    assert [row["identifiers"] for row in _docs(result)] == [[*ids] for ids in stated]


def test_a_map_made_for_a_catalog_opens_only_what_it_shows_of_a_joined_table() -> None:
    """DDK opens a pack column if the source's own table has all that the map names, so it may name nothing else."""
    public = _catalog("court_opinions")
    [opinions, clusters, texts] = public["datasets"]
    assembly = public["extensions"]["urn:ddk:catalog:assembly"]
    own = {column["name"] for column in _contracts()["court_opinions"]["properties"]}

    def closed(grants: Mapping[str, Any] = assembly["disclosedDefinitionPaths"], **changes: Any) -> set[str]:
        """The pack columns that stay closed under the map made for the public catalog with these changes."""
        extensions = {"urn:ddk:catalog:assembly": assembly | {"disclosedDefinitionPaths": grants}}
        entry = _source_map("court_opinions", public | {"extensions": extensions} | changes)["court_opinions"]
        named = entry["snippetSourceFields"] | entry["derivedFieldSources"]
        return {column for column, origins in named.items() if not own.issuperset(origins)}

    assert closed() == set()
    assert closed(datasets=[opinions, clusters]) == {"text"}
    assert closed(datasets=[opinions, clusters, texts | {"disclosure": "withheld"}]) == {"text"}
    assert closed(datasets=[opinions, clusters | {"withheldColumns": ["court_id"]}, texts]) == {"court_id"}
    grants = assembly["disclosedDefinitionPaths"]
    undated = [path for path in grants["court-opinion-clusters"] if path != [{"field": "date_filed"}]]
    assert closed(grants | {"court-opinion-clusters": undated}) == {"date_value"}
    # A catalog that is still to be narrowed for the public grants it nothing, and shows its own reader everything.
    joined = {"title", "text", "identifiers", "date_value", "source_url"}
    assert closed({}, audience="local") == joined | {"court_id", "court_jurisdiction", "precedential_status"}


def test_a_pack_and_the_public_catalog_describe_a_source_alike() -> None:
    """DDK joins the two maps, and refuses every search of a source that they key, link or file differently."""
    published = {name: mapping.to_ddk_target() for name, mapping in ddk_bridge.SEARCH_SOURCES_BY_ID.items()}
    packed: dict[str, dict[str, Any]] = {}
    for collection in ALL_COLLECTION_NAMES:
        packed |= get_collection_spec(collection).to_plan_dict()["ddkSourceMap"]["targets"]
    assert packed.keys() > published.keys()
    catalog = {
        "datasets": [{"alias": target["dataset"]} for target in packed.values()],
        "extensions": {ddk_bridge.SEARCH_SOURCE_MAP_EXT: published},
        "searchSourceMap": packed,
    }
    joined = _ddk()._build_catalog_maps(catalog, "public")["source_targets"]
    settled = ("dataset", "searchCollection", "keyFields", "keyEncoding", "sourceUrlField")
    for name, target in published.items():
        assert {key: joined[name].get(key) for key in settled} == {key: target.get(key) for key in settled}, name


def test_a_key_part_that_a_row_lacks_reads_back_as_empty_text(tmp_path: Path, read_with_ddk: Any) -> None:
    """DDK gives NULL only for a column that its contract calls ``required: false``, and none says so.

    ``odcs_contracts`` states ``required`` where it is true and is silent elsewhere, so a NULL and an empty text read
    alike. Most SAM entities have no EFT indicator. Their records still open, by the ID of the hit.
    """
    assert {column.get("required") for table in _contracts().values() for column in table["properties"]} == {True, None}
    entities = {
        "uei": ["ABC123DEF456"] * 2,
        "entity_eft_indicator": [None, "0002"],
        "legal_business_name": ["Acme", "Acme Annex"],
    }
    reader = read_with_ddk(_build(tmp_path, "sam_ofac_usaspending_dirs", {"sam_entities": entities}))
    hits = reader.search("sam-entities", query="acme")
    assert {name: hit["locator"]["primaryKey"] for name, hit in hits.items()} == {
        "sam_entities:ABC123DEF456@": {"uei": "ABC123DEF456", "entity_eft_indicator": ""},
        "sam_entities:ABC123DEF456@0002": {"uei": "ABC123DEF456", "entity_eft_indicator": "0002"},
    }
    assert {reader.record(name)["title"] for name in hits} == {"Acme", "Acme Annex"}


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
        wanted = {"member_key": key} if "@" in label else {**row, "tenure": ""}
        assert _ddk().decode_member_key(key, fields, encoding) == wanted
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
        read = _ddk().decode_member_key(key, [(column, "string") for column in columns], "at")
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
    hits = _read_stand_in(result).search("entity-labels").values()
    found = {hit["title"]: hit["locator"]["primaryKey"] for hit in hits}
    published = {row["title"]: row["member_key"] for row in _docs(result)}
    for name in names[:3]:
        assert found.pop(name) == {"entity_id": "org:1", "label_kind": "trade_name", "label": name, "tenure": ""}
    assert found == {name: {"member_key": published[name]} for name in names[3:]}
    assert result.unresolved_keys_by_source == {"entity_labels": 3}


def test_ddk_opens_each_meeting_by_raw_key_and_keeps_its_own_page(tmp_path: Path, read_with_ddk: Any) -> None:
    """Ambiguous contacts, a missing ID and a repeated ID each have an exact locator."""
    pages = [None, "https://example.gov/1", "https://example.gov/2", "https://example.gov/2"]
    keys = ["mtg:abcd", "mid:1", "mid:2", "mid:2-2"]
    meetings = {
        "meeting_key": keys,
        "meeting_id": [None, "1", "2", "2"],
        "rin": ["2060-AA01"] * 4,
        "meeting_date": ["2026-02-01"] * 4,
        "requestor_organization": ["Acme", "Acme@amy", "Org", "Org"],
        "requestor_name": ["amy@example.org", "example.org", None, None],
        "title": ["Air Rule"] * 4,
        "url": pages,
    }
    reader = read_with_ddk(_build(tmp_path, "rulemaking_dockets", {"oira_meetings": meetings}))
    hits = reader.search("oira-meetings", query="air")
    assert len(hits) == 4
    for name, hit in hits.items():
        key = hit["locator"]["primaryKey"]["meeting_key"]
        assert name == f"oira_meetings:{key}"
        assert reader.record(name)["source_url"] == pages[keys.index(key)]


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
    result = _build_all(tmp_path, collection, shard_count=3, release_id="r1")
    archive = _pack(pack_tool, result)
    assert result.multi_shard_manifest_path is not None
    stated = json.loads(result.multi_shard_manifest_path.read_text())
    assert json.loads((archive / "multi_shard_manifest.json").read_text()) == stated
    with _open(archive) as reader:
        assert (reader.num_docs, reader.has_global_idf) == (3 * len(get_collection_spec(collection).sources), True)
        for row in _docs(result):
            assert len(reader.lookup_record_doc_id(row["source_id"], row["member_key"])) == 1


@pytest.mark.parametrize("collection", ALL_COLLECTION_NAMES)
def test_an_archive_has_the_formats_that_a_default_pack_states(tmp_path: Path, pack_tool: Any, collection: str) -> None:
    """``fast-search`` writes ``FSBM0003`` only into the shards of a split collection."""
    result = _build_all(tmp_path, collection)
    archive = _pack(pack_tool, result)
    stated = json.loads(result.manifest_path.read_text())
    alone = get_collection_spec(collection).recommended_shards == 1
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


def test_search_rechecks_older_opinion_bodies_against_current_cluster_flags(tmp_path):
    ids = {"opinion_id": ["1", "2", "3", "4"], "cluster_id": ["10", "20", "30", "40"]}
    tables = {
        "court_opinions": ids,
        "court_opinion_texts": {**ids, "markdown": ["public", "blocked", "unknown", "unmatched"]},
        "court_opinion_clusters": {"cluster_id": ["10", "20", "30"], "blocked": [False, True, None]},
    }
    [row] = _docs(_build(tmp_path, "court_opinions", tables, shard_count=1))
    assert row["identifiers"] == ["1", "10"]
    assert "public" in row["text"]
    del tables["court_opinion_clusters"]
    with pytest.raises(ValueError, match="Boolean blocked"):
        _build(tmp_path / "absent", "court_opinions", tables, shard_count=1)
