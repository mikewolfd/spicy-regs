"""Build ``amendment_cosponsors``: every cosponsor BILLSTATUS states for an amendment, from retained folder ZIPs.

One row per ``<item>`` of ``bill/amendments/amendment/cosponsors``, as SpicyDocs reads it. Withdrawn and repeated
entries stay, the publisher's own totals sit beside them unreconciled, and an amendment's bill never lends it a
cosponsor. An amendment with no list, or with an empty one, has no row; the build reports how many of each it read.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable, Mapping
from datetime import UTC, date, datetime
import hashlib
from pathlib import Path
from typing import Any

import pyarrow as pa

from spicy_regs.parquet_rows import write_rows

FAMILY = "amendment-cosponsors"
TABLE = "amendment_cosponsors"
SCHEMA = pa.schema([
    ("amendment_id", pa.string()),
    ("item_ordinal", pa.int32()),
    ("bioguide_id", pa.string()),
    ("full_name", pa.string()),
    ("state", pa.string()),
    ("party", pa.string()),
    ("sponsorship_date", pa.date32()),
    ("withdrawal_date", pa.date32()),
    ("is_original", pa.bool_()),
    ("stated_count", pa.int32()),
    ("stated_count_including_withdrawn", pa.int32()),
    ("xml_update", pa.timestamp("us", tz="UTC")),
    ("source_sha256", pa.string()),
    ("zip_member", pa.string()),
    ("xml_sha256", pa.string()),
    ("amendment_start_line", pa.int32()),
])
_BOOLEANS = {"True": True, "False": False}


def _rows(amendment, member, source_sha256: str) -> Iterable[dict[str, Any]]:
    # `amendment` and `member` are SpicyDocs' AmendmentCosponsors and BulkAmendmentsMember.
    shared = {
        "amendment_id": amendment.amendment_id,
        "stated_count": amendment.stated_count and int(amendment.stated_count),
        "stated_count_including_withdrawn": amendment.stated_count_including_withdrawn
        and int(amendment.stated_count_including_withdrawn),
        "xml_update": datetime.fromisoformat(amendment.update_date).astimezone(UTC),
        "source_sha256": source_sha256,
        "zip_member": member.name,
        "xml_sha256": member.sha256,
        "amendment_start_line": amendment.start_line,
    }
    for ordinal, item in enumerate(amendment.cosponsors, 1):
        yield {
            **shared,
            "item_ordinal": ordinal,
            "bioguide_id": item.bioguide_id,
            "full_name": item.full_name,
            "state": item.state,
            "party": item.party,
            "sponsorship_date": date.fromisoformat(item.sponsorship_date),
            "withdrawal_date": item.sponsorship_withdrawn_date and date.fromisoformat(item.sponsorship_withdrawn_date),
            "is_original": _BOOLEANS[item.is_original_raw],
        }


def build_amendment_cosponsors(archives: Iterable[Mapping[str, Any]], output_dir: Path) -> tuple[Path, dict[str, Any]]:
    """Write the table from ``archives`` (``congress``, ``bill_type``, ``sha256``, ``path``); return it and its counts.

    The bytes must hash to ``sha256``. An amendment that two files list is refused: they would be two versions of
    one list, and nothing here says which is current.
    """
    from spicy_docs.sources.congress.bulk_status import read_bulk_amendment_cosponsors

    listed_by: dict[str, str] = {}
    lists: dict[str, Counter] = {}
    rows: list[dict[str, Any]] = []
    for archive in archives:
        body = Path(archive["path"]).read_bytes()
        if "sha256:" + hashlib.sha256(body).hexdigest() != archive["sha256"]:
            raise ValueError(f"BILLSTATUS archive differs from its digest: {archive['sha256']}")
        for member in read_bulk_amendment_cosponsors(
            body, congress=archive["congress"], bill_type=archive["bill_type"]
        ):
            for amendment in member.amendments:
                key = amendment.amendment_id
                if key in listed_by:
                    raise ValueError(f"{key} is listed by both {listed_by[key]} and {member.name}")
                listed_by[key] = member.name
                outcome = "absent" if amendment.cosponsors is None else "listed" if amendment.cosponsors else "empty"
                lists.setdefault(amendment.amendment_type.lower(), Counter())[outcome] += 1
                if amendment.cosponsors:
                    try:
                        rows.extend(_rows(amendment, member, archive["sha256"]))
                    except (KeyError, TypeError, ValueError) as error:
                        raise ValueError(f"{key} in {member.name} has a value this table cannot type: {error}") from error
    if not rows:
        raise ValueError("The BILLSTATUS archives state no amendment cosponsor")

    def order(row):
        congress, kind, number = row["amendment_id"].split("-")
        return int(congress), kind, int(number), row["item_ordinal"]

    rows.sort(key=order)
    path = write_rows(rows, Path(output_dir) / f"{TABLE}.parquet", SCHEMA, batch_size=len(rows))
    return path, {
        "rows": len(rows),
        "withdrawn": sum(row["withdrawal_date"] is not None for row in rows),
        "amendment_lists": {kind: dict(sorted(counts.items())) for kind, counts in sorted(lists.items())},
    }
