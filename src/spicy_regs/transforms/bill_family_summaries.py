"""Fill ``bill_summaries`` and ``diff_summaries`` from what the bill family already holds, with no model.

Both tables were empty by owner decision 34: only a language model wrote them, and only for printings parsed in
the same run. The merged family already states most of what they are for, so after the builder returns the rollup
has this module

- copy each Congressional Research Service (CRS) summary onto the printing its stage names, and
- count what each settled comparison in ``section_diff_items`` added, removed, modified and moved.

Both are rebuilt whole from the merged tables every run, so a corrected source corrects its row and a withdrawn
one takes its row with it. The cost is one pass over the CRS summaries and one over the comparison items.

An official summary always displaces a model's for the same printing. A model's diff summary keeps its pair; a
structural one fills every other. ``summary_provenance`` states how each row is labelled.
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

from loguru import logger
from spicy_docs.interpretation.bill_family import MODELLED_KINDS
from spicy_docs.schemas import TABLE_CONTRACTS
from spicy_docs.schemas.tables import digest, json_column

from spicy_regs.summary_provenance import CRS_METHOD, METHOD_SOURCE_TYPES, STRUCTURE_METHOD
from spicy_regs.transforms.search_hygiene import clean_bill_summary_html

#: The CRS stage (``action_desc``) whose summary describes a printing's text, and that printing. Older Congresses
#: also say whether the measure was amended; the printing is the same. Stages that name no single printing
#: ("Reported to House, Part I", "House agreed to Senate amendment") are left out; those summaries stay in
#: ``bill_publisher_summaries``. The spellings are those of the 190,807 summaries published on 2026-12-28.
STAGE_PRINTINGS: Mapping[str, str] = {
    "Introduced in House": "introduced-in-house",
    "Introduced in Senate": "introduced-in-senate",
    "Reported to House": "reported-in-house",
    "Reported to House without amendment": "reported-in-house",
    "Reported to House with amendment(s)": "reported-in-house",
    "Reported to Senate": "reported-in-senate",
    "Reported to Senate without amendment": "reported-in-senate",
    "Reported to Senate with amendment(s)": "reported-in-senate",
    "Passed House": "engrossed-in-house",
    "Passed House without amendment": "engrossed-in-house",
    "Passed House amended": "engrossed-in-house",
    "Passed Senate": "engrossed-in-senate",
    "Passed Senate without amendment": "engrossed-in-senate",
    "Passed Senate amended": "engrossed-in-senate",
    "Public Law": "public-law",
}

#: When CRS last updated the summary itself, by source schema (``docs/bill-summary-clocks.md``). BILLSTATUS 1.0.0's
#: ``update_date`` is its list item's clock.
_SUMMARY_CLOCK = """CASE source_schema_version
                WHEN '1.0.0' THEN last_summary_update_date
                WHEN '3.0.0' THEN update_date
                WHEN 'congress-api-v3' THEN update_date
                WHEN 'BILLSUM' THEN update_date
            END"""
#: The instant ``clock`` states, or NULL: an unknown schema and an absent, empty or malformed value state none.
#: BILLSUM's day stands at its first instant, so a time stated on that day is the later of the two.
_CLOCK_INSTANT = r"""try_cast(CASE
                WHEN regexp_full_match(clock, '\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?(Z|[+-]\d{2}:\d{2})') THEN clock
                WHEN source_schema_version = 'BILLSUM' AND regexp_full_match(clock, '\d{4}-\d{2}-\d{2}')
                    THEN clock || 'T00:00:00Z'
            END AS TIMESTAMPTZ)"""

METHOD_VERSION = "1"
#: The heading block ("118th CONGRESS 2d Session"). It differs between most printings and changes no provision.
MASTHEAD = '["front matter","masthead"]'
_BATCH = 2_000


@dataclass(frozen=True)
class SummaryCounts:
    """What one table's completion did; ``unplaced`` sources stay readable in the table they came from."""

    derived: int
    kept: int
    displaced: int
    unplaced: int


def _official_rows(summaries: Path, versions: Path) -> Iterator[dict[str, Any]]:
    """The CRS summary of each printing the family lists, preferring the printing whose body was read.

    A bill reported twice has two CRS summaries (``summary_version_code``) for one printing, so the one dated the
    printing's own day comes first. Then the latest revision by the summary's own clock, with one that states no
    clock last. The table's key settles what is left, so row order never does.
    """
    import duckdb

    stages = " UNION ALL ".join("SELECT ? AS action_desc, ? AS version_code" for _ in STAGE_PRINTINGS)
    cursor = duckdb.connect().execute(
        f"""
        WITH stages AS ({stages}),
        printings AS (
            SELECT bill_id, version_code, source, version_date[:10] AS day FROM read_parquet(?)
            QUALIFY row_number() OVER (
                PARTITION BY bill_id, version_code ORDER BY section_count IS NULL, source) = 1
        ),
        stated AS (
            SELECT bill_id, version_code, source, summary_html, action_date, update_date, summary_version_code,
                   {_SUMMARY_CLOCK} AS clock, {_CLOCK_INSTANT} AS instant,
                   count(*) FILTER (WHERE action_date = day) OVER (
                       PARTITION BY bill_id, version_code, summary_version_code) > 0 AS own_day
            FROM read_parquet(?) JOIN stages USING (action_desc) JOIN printings USING (bill_id, version_code)
        )
        SELECT bill_id, version_code, source, summary_html, CASE WHEN instant IS NOT NULL THEN clock END
        FROM stated
        QUALIFY row_number() OVER (
            PARTITION BY bill_id, version_code
            ORDER BY own_day DESC, instant DESC NULLS LAST, action_date DESC, update_date DESC,
                     summary_version_code DESC) = 1
        ORDER BY bill_id, version_code
        """,
        [*(value for stage in STAGE_PRINTINGS.items() for value in stage), str(versions), str(summaries)],
    )
    while rows := cursor.fetchmany(_BATCH):
        for bill_id, version_code, source, html, updated in rows:
            summary = clean_bill_summary_html(html)
            if summary:
                yield {
                    "bill_id": bill_id,
                    "version_code": version_code,
                    "source": source,
                    "summary": summary,
                    "model": CRS_METHOD,
                    "prompt_version": METHOD_VERSION,
                    "content_hash": digest(html),
                    "completed_at": updated,
                }


def _plural(count: int, verb: str) -> str:
    return f"{count:,} section{'' if count == 1 else 's'} {verb}"


def _label(section_number: str | None, heading: str | None, match_path: str | None) -> str:
    """``Sec. 3 Reports``; a section with neither number nor heading is named by its own path."""
    stated = " ".join(part.strip() for part in (section_number, heading) if part and part.strip())
    if stated:
        return stated
    path = json.loads(match_path) if match_path else []
    return path[-1] if path else "(unnamed)"


def _dollars(amounts_json: str) -> str:
    return ", ".join(f"${amount:,}" for amount in json.loads(amounts_json)) or "no dollar amounts"


def _structural_rows(diffs: Path, items: Path, versions: Path) -> Iterator[dict[str, Any]]:
    """One row per changed comparison whose items are all held and whose printings both carry bill text.

    A pair with an amendment document on either side is left out: its sections are edit instructions, so counting
    them as added or removed bill text would be false (the same guard spicy-docs puts before its model).
    """
    import duckdb

    pair = ("bill_id", "from_version_code", "from_source", "to_version_code", "to_source")
    keys = ", ".join(pair)
    cursor = duckdb.connect().execute(
        f"""
        WITH kinds AS (
            SELECT bill_id, version_code, source FROM read_parquet($versions) WHERE list_contains($kinds, kind)
        ),
        settled AS (
            SELECT {keys}, count(*) AS held,
                   list({{'op': op, 'number': section_number, 'heading': heading, 'path': match_path_json,
                          'from_hash': from_text_sha256, 'to_hash': to_text_sha256,
                          'from_amounts': financial_from_amounts_json, 'to_amounts': financial_to_amounts_json}}
                        ORDER BY try_cast(seq AS BIGINT)) FILTER (WHERE op <> 'unchanged' AND match_path_json IS DISTINCT FROM $masthead) AS changes
            FROM read_parquet($items) GROUP BY {keys}
        )
        SELECT {keys}, changes, d.computed_at
        FROM read_parquet($diffs) d JOIN settled USING ({keys})
        SEMI JOIN kinds f ON f.bill_id = d.bill_id AND f.version_code = d.from_version_code AND f.source = d.from_source
        SEMI JOIN kinds t ON t.bill_id = d.bill_id AND t.version_code = d.to_version_code AND t.source = d.to_source
        WHERE changes IS NOT NULL AND held = try_cast(d.item_count AS BIGINT)
        ORDER BY {keys}
        """,
        {"versions": str(versions), "items": str(items), "diffs": str(diffs), "kinds": sorted(MODELLED_KINDS),
         "masthead": MASTHEAD},
    )
    while rows := cursor.fetchmany(_BATCH):
        for *identity, changes, computed_at in rows:
            named: dict[str, list[str]] = {"added": [], "removed": [], "modified": [], "moved": []}
            dollars: list[str] = []
            for change in changes:
                label = _label(change["number"], change["heading"], change["path"])
                named[change["op"]].append(label)
                before, after = change["from_amounts"], change["to_amounts"]
                if change["op"] == "modified" and before is not None and after is not None and before != after:
                    dollars.append(f"{label}: from {_dollars(before)} to {_dollars(after)}")
            counts = [_plural(len(labels), verb) for verb, labels in named.items() if labels]
            row = dict(zip(pair, identity, strict=True))
            yield {
                **row,
                "headline": f"{', '.join(counts)} from {row['from_version_code']} to {row['to_version_code']}.",
                "key_changes_json": json_column(
                    [f"{verb.capitalize()}: {label}" for verb in ("modified", "moved") for label in named[verb]]
                ),
                "sections_added_json": json_column(named["added"]),
                "sections_removed_json": json_column(named["removed"]),
                "dollar_changes_json": json_column(dollars),
                "model": STRUCTURE_METHOD,
                "prompt_version": METHOD_VERSION,
                "content_hash": digest(json.dumps(changes, sort_keys=True, separators=(",", ":"))),
                "completed_at": computed_at,
            }


def _rewrite(path: Path, method: str, derived: Iterator[dict[str, Any]], key: tuple[str, ...], *, derived_wins: bool):
    """Replace ``method``'s rows in ``path`` with ``derived``, atomically; returns (derived, kept, displaced).

    ``key`` names what one text may be stated for. Where another producer holds a key too, ``derived_wins`` says
    which of the two is kept.
    """
    import duckdb
    import pyarrow as pa
    import pyarrow.parquet as pq

    from spicy_regs.parquet_layout import ParquetWriter

    schema = pq.read_schema(path)
    others = (
        duckdb.sql("SELECT * FROM read_parquet(?) WHERE model IS DISTINCT FROM ?", params=[str(path), method])
        .to_arrow_table()
        .to_pylist()
    )
    held = {tuple(row[name] for name in key) for row in others}
    taken: set[tuple[Any, ...]] = set()
    staged = path.with_name(f".{path.name}.partial")
    written = 0
    batch: list[dict[str, Any]] = []
    try:
        with ParquetWriter(staged, schema, compression="zstd") as writer:

            def flush() -> None:
                if batch:
                    writer.write_table(pa.Table.from_pylist(batch, schema=schema))
                    batch.clear()

            for row in derived:
                identity = tuple(row[name] for name in key)
                if identity in held:
                    if not derived_wins:
                        continue
                    taken.add(identity)
                batch.append(row)
                written += 1
                if len(batch) >= _BATCH:
                    flush()
            kept = [row for row in others if tuple(row[name] for name in key) not in taken]
            batch.extend(kept)
            flush()
        staged.replace(path)
    except BaseException:
        staged.unlink(missing_ok=True)
        raise
    return written, len(kept), len(others) - len(kept)


def held_model_rows(path: Path | None) -> list[dict[str, Any]]:
    """The rows a model wrote in a published summary table: few or none, and what an unchanged text reuses."""
    if path is None:
        return []
    import duckdb

    return (
        duckdb.sql(
            "SELECT * FROM read_parquet(?) WHERE model IS NOT NULL AND NOT list_contains(?, model)",
            params=[str(path), sorted(METHOD_SOURCE_TYPES)],
        )
        .to_arrow_table()
        .to_pylist()
    )


def official_printings(rows: Iterable[Mapping[str, Any]]) -> set[tuple[str, str]]:
    """The ``(bill_id, version_code)`` pairs CRS has summarized, so no model is ever asked about them."""
    return {
        (row["bill_id"], code)
        for row in rows
        if (code := STAGE_PRINTINGS.get(row["action_desc"] or "")) is not None and (row["summary_html"] or "").strip()
    }


def held_official_printings(path: Path | None) -> set[tuple[str, str]]:
    """:func:`official_printings` of a published ``bill_publisher_summaries``, reading only stages it places."""
    if path is None:
        return set()
    import duckdb

    return {
        (bill_id, STAGE_PRINTINGS[action_desc])
        for bill_id, action_desc in duckdb.sql(
            "SELECT DISTINCT bill_id, action_desc FROM read_parquet(?) "
            "WHERE list_contains(?, action_desc) AND trim(summary_html) <> ''",
            params=[str(path), sorted(STAGE_PRINTINGS)],
        ).fetchall()
    }


def complete_summaries(merged: Mapping[str, Path]) -> dict[str, dict[str, int]]:
    """Rewrite the merged ``bill_summaries`` and ``diff_summaries`` in place; returns each table's counts."""
    import pyarrow.parquet as pq

    written, kept, displaced = _rewrite(
        merged["bill_summaries"],
        CRS_METHOD,
        _official_rows(merged["bill_publisher_summaries"], merged["bill_versions"]),
        ("bill_id", "version_code"),
        derived_wins=True,
    )
    stated = pq.read_metadata(merged["bill_publisher_summaries"]).num_rows
    bills = SummaryCounts(written, kept, displaced, stated - written)
    written, kept, displaced = _rewrite(
        merged["diff_summaries"],
        STRUCTURE_METHOD,
        _structural_rows(merged["section_diffs"], merged["section_diff_items"], merged["bill_versions"]),
        tuple(TABLE_CONTRACTS["diff_summaries"].identity),
        derived_wins=False,
    )
    compared = pq.read_metadata(merged["section_diffs"]).num_rows
    diffs = SummaryCounts(written, kept, displaced, compared - written - kept)
    logger.info(
        "Bill family: {:,} official CRS summaries placed on a printing ({:,} not placed: an older revision or a "
        "stage with no printing held), {:,} model summaries kept, {:,} displaced by CRS text",
        bills.derived, bills.unplaced, bills.kept, bills.displaced,
    )
    logger.info(
        "Bill family: {:,} structural diff summaries, {:,} model ones kept, {:,} comparisons with neither (no "
        "provision changed, or not between two bill texts)",
        diffs.derived, diffs.kept, diffs.unplaced,
    )
    return {"bill_summaries": asdict(bills), "diff_summaries": asdict(diffs)}
