"""Build a Senate treaty history snapshot in its own directory.

The existing Congress index has a different schema and refresh cycle. The two
snapshots share the reader's treaty_id, including the suffix of a treaty part.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator
from dataclasses import asdict
from pathlib import Path
from tempfile import TemporaryDirectory

import httpx
import pyarrow as pa
from spicy_docs.reading.paged_json import DEFAULT_MAX_PAGES
from spicy_docs.schemas.tables import json_column
from spicy_docs.sources.congress.listing import MAX_LIMIT
from spicy_docs.sources.congress.treaties import SenateAction, TreatyHistory, iter_treaties
from spicy_docs.transport.captured import CapturedBodyResponse

from spicy_regs.parquet_rows import write_rows

TREATIES = "treaties"
ACTIONS = "treaty_actions"
SCHEMAS = {
    TREATIES: pa.schema(
        [
            ("treaty_id", pa.string()),
            ("congress", pa.int32()),
            ("treaty_number", pa.int32()),
            ("suffix", pa.string()),
            ("congress_considered", pa.int32()),
            ("transmitted_date", pa.string()),
            ("resolution_date", pa.string()),
            ("in_force_date", pa.string()),
            ("topic", pa.string()),
            ("countries_json", pa.string()),
            ("index_terms_json", pa.string()),
            ("titles_json", pa.string()),
            ("resolution_text", pa.string()),
            ("action_count", pa.int32()),
            ("reported_action_count", pa.int32()),
            ("discovery_locator_json", pa.string()),
            ("source_locator_json", pa.string()),
            ("action_pages_json", pa.string()),
        ]
    ),
    ACTIONS: pa.schema(
        [
            ("action_id", pa.string()),
            ("treaty_id", pa.string()),
            ("action_sequence", pa.int32()),
            ("action_date", pa.string()),
            ("text", pa.string()),
            ("action_code", pa.string()),
            ("action_type", pa.string()),
            ("source_locator_json", pa.string()),
        ]
    ),
}


def _treaty_row(history: TreatyHistory) -> dict:
    treaty = history.treaty
    return {
        "treaty_id": treaty.record_id,
        "congress": treaty.congress_received,
        "treaty_number": treaty.number,
        "suffix": treaty.suffix,
        "congress_considered": treaty.congress_considered,
        "transmitted_date": treaty.transmitted_date,
        "resolution_date": treaty.resolution_date,
        "in_force_date": treaty.in_force_date,
        "topic": treaty.topic,
        "countries_json": None if treaty.countries is None else json_column(treaty.countries),
        "index_terms_json": None if treaty.index_terms is None else json_column(treaty.index_terms),
        "titles_json": None if treaty.titles is None else json_column(treaty.titles),
        "resolution_text": treaty.resolution_text,
        "action_count": len(history.actions),
        "reported_action_count": treaty.action_count,
        "discovery_locator_json": json_column(asdict(history.discovery_source)),
        "source_locator_json": json_column(asdict(history.detail_source)),
        "action_pages_json": json_column([asdict(page) for page in history.action_pages]),
    }


def _action_order(action: SenateAction) -> tuple[str, str, int, int | None]:
    # The reader accepts UTC times with optional fractions. A literal sort puts .250Z before Z.
    whole, _, fraction = action.action_date.removesuffix("Z").partition(".")
    return whole, fraction.rstrip("0"), action.source.page_index, action.source.row_index


def _action_rows(histories: list[TreatyHistory]) -> Iterator[dict]:
    for history in histories:
        for sequence, action in enumerate(sorted(history.actions, key=_action_order), 1):
            yield {
                "action_id": action.record_id,
                "treaty_id": action.treaty_id,
                "action_sequence": sequence,
                "action_date": action.action_date,
                "text": action.text,
                "action_code": action.action_code,
                "action_type": action.action_type,
                "source_locator_json": json_column(asdict(action.source)),
            }


def build_congress_treaties(
    output_dir: Path,
    *,
    congress: int | None = None,
    limit: int = MAX_LIMIT,
    max_pages: int = DEFAULT_MAX_PAGES,
    api_key: str | None = None,
    retain: Callable[[CapturedBodyResponse], None] | None = None,
    transport: httpx.BaseTransport | None = None,
) -> tuple[Path, Path]:
    """Exhaust the list, all linked parts and every action page before writing either table.

    Use a fresh directory for this snapshot. Pass retain to archive each exact
    response. The wheel reads CONGRESS_API_KEY when no credential is supplied.
    """
    output_dir.parent.mkdir(parents=True, exist_ok=True)
    treaties = output_dir / f"{TREATIES}.parquet"
    actions = output_dir / f"{ACTIONS}.parquet"
    if output_dir.exists() and any(output_dir.iterdir()):
        raise FileExistsError("Use a fresh directory for the treaty history snapshot")
    histories = sorted(
        iter_treaties(
            congress=congress, limit=limit, max_pages=max_pages, api_key=api_key, retain=retain, transport=transport
        ),
        key=lambda h: (h.treaty.congress_received, h.treaty.number, h.treaty.suffix),
    )
    # Install both files with one same-filesystem rename. A failed write exposes neither table.
    with TemporaryDirectory(dir=output_dir.parent) as scratch:
        staged = Path(scratch)
        write_rows(map(_treaty_row, histories), staged / treaties.name, SCHEMAS[TREATIES])
        write_rows(_action_rows(histories), staged / actions.name, SCHEMAS[ACTIONS])
        staged.replace(output_dir)
    return treaties, actions
