"""Build one ``amendment-cosponsors`` generation from BILLSTATUS folder ZIPs already in the raw archive.

The selection names one ZIP per Congress and bill type, by digest. A Congress is read whole or not at all, because a
missing folder would read as amendments without cosponsors. The command downloads nothing; the scheduled refresh
(``AmendmentCosponsorsRollup``) selects the published ZIPs, replaces those GovInfo now lists at another size, and
publishes only what ``check_refresh`` admits.
"""

from __future__ import annotations

import argparse
from collections.abc import Callable, Collection, Mapping, Sequence
from datetime import date
import json
from pathlib import Path
from typing import Any

from loguru import logger

from spicy_regs.contract_types import described_schema
from spicy_regs.generations import build_generation
from spicy_regs.pipelines.raw_releases import READ_INDEX_HELP, inherit_read_index, open_raw, raw_original
from spicy_regs.source_evidence import CaptureEvidence
from spicy_regs.transforms.build_amendment_cosponsors import FAMILY, SCHEMA, TABLE, build_amendment_cosponsors
from spicy_regs.transforms.congress_scope import (
    BULK_STATUS_FLOOR,
    MALFORMED_ARCHIVE_WAIT_SECONDS,
    bulk_status_budget,
    current_congress,
    opening_congress,
    retry_govinfo_archive,
)

STAGE = "billstatus-zip"
BUILD_EVENT = "amendment-cosponsors-build"
#: Entries a changed ZIP may drop before the refresh refuses it: this share of the folder's, and never fewer than the
#: floor. The publisher keeps a withdrawn cosponsor on the list, so entries hardly ever leave it.
MAX_ENTRY_LOSS, ENTRY_LOSS_FLOOR = 0.02, 10
#: Share of rows whose senator or amendment may be missing from ``members`` or ``amendments``. Both matched every row
#: on 2026-12-26; the allowance covers an amendment GovInfo lists a day before the amendments table does.
MAX_UNLINKED = 0.01


def selected_archives(selection: Mapping[str, Any]) -> list[dict[str, Any]]:
    """The selection's archives in Congress and type order; refuses a repeated folder or a partial Congress."""
    from spicy_docs.sources.congress.bill_status import BILL_TYPES
    from spicy_docs.sources.congress.bulk_status import bulk_status_locator

    folders: dict[tuple[int, str], dict[str, Any]] = {}
    for archive in selection["archives"]:
        folder = (archive["congress"], archive["bill_type"])
        if folder in folders:
            raise ValueError(f"BILLSTATUS folder selected twice: {folder}")
        folders[folder] = {**archive, "url": bulk_status_locator(*folder)}
    if not folders:
        raise ValueError("The selection names no BILLSTATUS archive")
    for congress in {congress for congress, _ in folders}:
        if missing := sorted(kind for kind in BILL_TYPES if (congress, kind) not in folders):
            raise ValueError(f"The selection lacks folders of Congress {congress}: {', '.join(missing)}")
    return [folders[folder] for folder in sorted(folders)]


def published_archives(evidence, today: date) -> dict[tuple[int, str], dict[str, Any]]:
    """The ZIP behind each folder of the published table, by Congress and type, as its evidence names them.

    The rows cannot say: a folder whose amendments have no cosponsor has none.
    """
    from spicy_docs.sources.congress.bill_status import BILL_TYPES
    from spicy_docs.sources.congress.bulk_status import bulk_status_locator

    held = {}
    for congress in range(BULK_STATUS_FLOOR, current_congress(today) + 1):
        for kind in BILL_TYPES:
            url = bulk_status_locator(congress, kind)
            # Full receipts record source_url; >50 MiB hash_only receipts omit caller
            # metadata and record resolved_url instead (see source_evidence._retained).
            event = (
                evidence.inherited_event("retained-file", stage=STAGE, source_url=url)
                or evidence.inherited_event("retained-file", stage=STAGE, resolved_url=url)
            )
            if event is not None:
                held[congress, kind] = {
                    "congress": congress,
                    "bill_type": kind,
                    "sha256": event["sha256"],
                    "byte_size": event["byte_size"],
                    "body_retained": event.get("body_retained") is not False
                    and event.get("evidence_policy", "full") == "full",
                }
    return held


def fetch_archives(
    evidence,
    folders: Sequence[tuple[int, str]],
    *,
    transport=None,
    sleep: Callable[[float], None] | None = None,
) -> dict[tuple[int, str], dict[str, Any]]:
    """Download the named BILLSTATUS folder ZIPs into ``evidence`` with delayed retries."""
    from spicy_docs.sources.congress.bulk_status import MAX_BULK_STATUS_BYTES, BulkStatusAcquirer, bulk_status_locator

    fetched: dict[tuple[int, str], dict[str, Any]] = {}
    if not folders:
        return fetched
    retained = evidence.transport(transport, stage=STAGE, max_bytes=MAX_BULK_STATUS_BYTES)
    with BulkStatusAcquirer(budget=bulk_status_budget(), transport=retained) as acquirer:
        for folder in folders:
            capture = retry_govinfo_archive(
                lambda f=folder: acquirer.acquire(*f),
                label=f"BILLSTATUS archive {folder[0]} {folder[1]}",
                malformed_wait_seconds=MALFORMED_ARCHIVE_WAIT_SECONDS,
                sleep=sleep,
            ).capture
            if capture is None:
                raise RuntimeError(f"No original was captured for {bulk_status_locator(*folder)}")
            fetched[folder] = {
                "congress": folder[0],
                "bill_type": folder[1],
                "sha256": capture.sha256,
                "byte_size": capture.byte_size,
            }
    return fetched


def changed_archives(
    evidence, held: Mapping[tuple[int, str], Mapping[str, Any]], today: date, *, reread: Collection[int] = (),
    transport=None, sleep: Callable[[float], None] | None = None,
) -> dict[tuple[int, str], dict[str, Any]]:
    """Download each folder ZIP that GovInfo lists at another size than the held one, and every folder of ``reread``.

    Size, not the listed time: GovInfo rewrites every closed Congress's ZIPs together, and of 88 rewritten on 22-23
    December 2026 only the three whose size moved held a changed file, one of them seven new cosponsors. Closed
    Congresses are therefore checked too. A change that leaves the size alone waits for the folder's next one, or for
    a run whose ``reread`` names its Congress.

    A new Congress joins once GovInfo serves all eight of its folders. It may be missing for as long as
    ``default_congresses`` still names the outgoing one (``opening_congress``); after that, as for any other Congress,
    a missing folder raises.
    """
    from spicy_docs.sources.congress.bill_status import BILL_TYPES, BillSourceError
    from spicy_docs.sources.congress.bulk_status import BulkStatusAcquirer

    newest = current_congress(today)
    opening = opening_congress(today)
    changed: dict[tuple[int, str], dict[str, Any]] = {}
    # A listing only decides what to download, so it is not kept: together they are larger than the changed ZIPs.
    with BulkStatusAcquirer(budget=bulk_status_budget(), transport=transport) as lister:
        for congress in range(BULK_STATUS_FLOOR, newest + 1):
            folders = [(congress, kind) for kind in BILL_TYPES]
            try:
                sizes = {
                    folder: retry_govinfo_archive(
                        lambda f=folder: lister.list_archives(*f),
                        label=f"BILLSTATUS listing {folder[0]} {folder[1]}",
                        sleep=sleep,
                    ).listing.zip_entry.size
                    for folder in folders
                }
            except BillSourceError as error:
                if congress == opening and not any(folder in held for folder in folders):
                    logger.warning("Congress {} is not whole on GovInfo yet, so it is left out: {}", congress, error)
                    continue
                raise
            to_fetch = [
                folder for folder in folders
                if congress in reread or folder not in held or held[folder]["byte_size"] != sizes[folder]
            ]
            changed |= fetch_archives(evidence, to_fetch, transport=transport, sleep=sleep)
    return changed


def check_refresh(
    published: Path, rebuilt: Path, replaced: Mapping[tuple[int, str], tuple[str, str]], *,
    added: Collection[str] = (), members: Path, amendments: Path,
) -> dict[str, int]:
    """Refuse a rebuilt table that changed where its sources did not, lost entries, or no longer joins; return counts.

    ``replaced`` maps each folder whose ZIP changed to its published digest and its new one;
    ``added`` holds the digests of folders the published table lacks.
    """
    import duckdb

    with duckdb.connect() as con:
        for name, path in {"old": published, "new": rebuilt, "members": members, "amendments": amendments}.items():
            con.read_parquet(str(path)).create_view(name)

        def count(query: str, *values: Any) -> int:
            row = con.execute(f"SELECT count(*) FROM ({query})", list(values)).fetchone()
            assert row is not None
            return row[0]

        kept = "SELECT * FROM {} WHERE NOT list_contains($1, source_sha256)"
        digests = [*added, *(digest for pair in replaced.values() for digest in pair)]
        moved = sum(count(f"{kept.format(a)} EXCEPT ALL {kept.format(b)}", digests)
                    for a, b in (("old", "new"), ("new", "old")))
        if moved:
            raise ValueError(f"{moved} rows changed although their ZIP did not; a changed reader needs a build by hand")
        entry = "SELECT amendment_id, bioguide_id, sponsorship_date FROM {} WHERE source_sha256 = {}"
        lost = 0
        for (congress, kind), (before, after) in replaced.items():
            had = count(entry.format("old", "$1"), before)
            gone = count(f"{entry.format('old', '$1')} EXCEPT ALL {entry.format('new', '$2')}", before, after)
            if gone > max(ENTRY_LOSS_FLOOR, had * MAX_ENTRY_LOSS):
                raise ValueError(f"The new {congress} {kind} ZIP drops {gone} of {had} published cosponsor entries")
            lost += gone
        rows = count("SELECT 1 FROM new")
        if repeated := rows - count("SELECT DISTINCT amendment_id, item_ordinal FROM new"):
            raise ValueError(f"{repeated} cosponsor entries repeat a key")
        unlinked = {}
        for table, column in (("members", "bioguide_id"), ("amendments", "amendment_id")):
            unlinked[table] = count(f"SELECT 1 FROM new ANTI JOIN {table} USING ({column})")
            if unlinked[table] > rows * MAX_UNLINKED:
                raise ValueError(f"{unlinked[table]} of {rows} cosponsor entries name no row of {table}")
        return {"added": rows - count("SELECT 1 FROM old") + lost, "lost": lost,
                "without_member": unlinked["members"], "without_amendment": unlinked["amendments"]}


def retain_and_build(archives: Sequence[dict[str, Any]], output_dir: Path, evidence, store) -> tuple[Path, dict[str, Any]]:
    """Bind every selected ZIP to ``evidence`` and write the table from them."""
    for archive in archives:
        archive["path"] = raw_original(store, archive["sha256"], archive["byte_size"])
        evidence.retain_file(
            archive["path"], stage=STAGE, raw_source=True, original_location=archive["url"], source_url=archive["url"],
        )
    table, counts = build_amendment_cosponsors(archives, output_dir)
    evidence.event(BUILD_EVENT, congresses=sorted({archive["congress"] for archive in archives}), **counts)
    return table, counts


def build(
    selection: Mapping[str, Any], output_dir: Path, *, archive_root: Path | None = None, read_index: Path | None = None
):
    """Build and seal the generation; returns its artifact, evidence directory and counts."""
    output_dir = Path(output_dir)
    if (output_dir / "generation").exists():
        raise ValueError(f"Use a fresh output directory for each {FAMILY} generation")
    archives = selected_archives(selection)
    store = open_raw(archive_root)
    for archive in archives:
        raw_original(store, archive["sha256"], archive["byte_size"])  # Refuses a missing ZIP before a run is opened.
    evidence = CaptureEvidence(output_dir, FAMILY, archive_root=archive_root)
    try:
        read_snapshot = inherit_read_index(evidence, read_index)
        table, counts = retain_and_build(archives, output_dir, evidence, store)
        artifact = build_generation(
            output_dir / "generation",
            family=FAMILY,
            files=[table],
            expected_keys=[f"{TABLE}.parquet"],
            schemas={TABLE: described_schema(SCHEMA)},
            inputs=evidence.inputs(),
            read_snapshot=read_snapshot,
        )
    except BaseException as error:
        evidence.finish(error)
        raise
    evidence.finish()
    return artifact, evidence.artifact_dir, counts


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--selection", required=True, type=Path,
                        help='JSON {"archives": [{"congress", "bill_type", "sha256", "byte_size"}, ...]}')
    parser.add_argument("--output-dir", required=True, type=Path)
    parser.add_argument("--archive-root", type=Path, help="Raw archive holding the ZIPs")
    parser.add_argument("--read-index", type=Path, help=READ_INDEX_HELP)
    args = parser.parse_args(argv)
    artifact, evidence, counts = build(
        json.loads(args.selection.read_text()), args.output_dir, archive_root=args.archive_root,
        read_index=args.read_index,
    )
    print(json.dumps({
        "generation": str(args.output_dir / "generation"),
        "evidence": str(evidence),
        "artifactDigest": artifact.pin.artifact_digest,
        **counts,
    }))


if __name__ == "__main__":
    main()
