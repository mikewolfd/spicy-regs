"""Build one ``amendment-cosponsors`` generation from BILLSTATUS folder ZIPs already in the raw archive.

The selection names one ZIP per Congress and bill type, by digest. A Congress is read whole or not at all, because a
missing folder would read as amendments without cosponsors. Nothing is downloaded here.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
import json
from pathlib import Path
from typing import Any

from spicy_regs.contract_types import described_schema
from spicy_regs.generations import build_generation
from spicy_regs.pipelines.raw_releases import READ_INDEX_HELP, inherit_read_index, open_raw, raw_original
from spicy_regs.source_evidence import CaptureEvidence
from spicy_regs.transforms.build_amendment_cosponsors import FAMILY, SCHEMA, TABLE, build_amendment_cosponsors

STAGE = "billstatus-zip"
BUILD_EVENT = "amendment-cosponsors-build"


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


def build(
    selection: Mapping[str, Any], output_dir: Path, *, archive_root: Path | None = None, read_index: Path | None = None
):
    """Build and seal the generation; returns its artifact, evidence directory and counts."""
    output_dir = Path(output_dir)
    if (output_dir / "generation").exists():
        raise ValueError(f"Use a fresh output directory for each {FAMILY} generation")
    archives: Sequence[dict[str, Any]] = selected_archives(selection)
    store = open_raw(archive_root)
    for archive in archives:
        archive["path"] = raw_original(store, archive["sha256"], archive["byte_size"])
    evidence = CaptureEvidence(output_dir, FAMILY, archive_root=archive_root)
    try:
        read_snapshot = inherit_read_index(evidence, read_index)
        for archive in archives:
            evidence.retain_file(
                archive["path"], stage=STAGE, raw_source=True, original_location=archive["url"],
                source_url=archive["url"],
            )
        table, counts = build_amendment_cosponsors(archives, output_dir)
        evidence.event(BUILD_EVENT, congresses=sorted({archive["congress"] for archive in archives}), **counts)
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
