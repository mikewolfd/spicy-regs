"""Build the SEC's enforcement releases from the list pages on its site.

The pages are downloaded first (see .github/workflows/refresh-sec-enforcement-actions.yml), so this step works offline.
"""

from __future__ import annotations

import argparse
import hashlib
import json
from datetime import UTC, datetime
from pathlib import Path

from spicy_regs.generations import build_generation
from spicy_regs.native_types import described_schema
from spicy_regs.pipelines.raw_releases import inherit_read_index
from spicy_regs.source_evidence import CaptureEvidence
from spicy_regs.transforms import build_sec_enforcement_actions as transform

FAMILY = "sec-enforcement-actions"


def build(pages_zip: Path, output_dir: Path, *, observed_at: str | None = None, archive_root=None, read_index=None):
    pages_zip, output_dir = Path(pages_zip), Path(output_dir)
    if (output_dir / "candidate").exists() or (output_dir / "generation").exists():
        raise ValueError("Use fresh SEC enforcement output paths")
    stamp = observed_at or datetime.now(UTC).isoformat()
    code = hashlib.sha256(Path(transform.__file__).read_bytes()).hexdigest()
    evidence = CaptureEvidence(output_dir, FAMILY, archive_root=archive_root)
    try:
        snapshot = inherit_read_index(evidence, read_index)
        owner = evidence.for_bulk_archive(
            FAMILY,
            byte_size=pages_zip.stat().st_size,
            policy="hash_only",
            parser_version="sec-enforcement-actions-v1:sha256:" + code,
            policy_decision_id="sec-enforcement-actions-hash-only",
        )
        owner.retain_file(
            pages_zip,
            stage="sec-enforcement-list-pages",
            raw_source=True,
            original_location=transform.LIST_ROOT,
            observed_at=stamp,
        )
        table, counts = transform.build_table(pages_zip, output_dir / "candidate", observed_at=stamp)
        evidence.retain_bytes(json.dumps(counts, sort_keys=True).encode(), stage="sec-enforcement-actions-summary")
        artifact = build_generation(
            output_dir / "generation",
            family=FAMILY,
            files=[table],
            expected_keys=[table.name],
            schemas={name: described_schema(schema) for name, schema in transform.SCHEMAS.items()},
            inputs=evidence.inputs(),
            read_snapshot=snapshot,
            owned_output_root=output_dir,
        )
    except BaseException as error:
        evidence.finish(error)
        raise
    evidence.finish()
    return artifact, evidence.artifact_dir, counts


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--pages", type=Path, required=True, help="ZIP of the SEC's list pages, named <list>-<page>.html"
    )
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--read-index", type=Path)
    args = parser.parse_args()
    artifact, evidence, counts = build(args.pages, args.output_dir, read_index=args.read_index)
    print(json.dumps({"digest": artifact.pin.artifact_digest, "rows": counts, "evidence": str(evidence)}))


if __name__ == "__main__":
    main()
