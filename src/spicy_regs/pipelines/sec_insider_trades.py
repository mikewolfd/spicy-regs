"""Build the stock trades that company insiders reported to the SEC, from its quarterly files and newer reports.

The files are downloaded first (see .github/workflows/refresh-sec-insider-trades.yml), so this step works offline.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
from datetime import UTC, date, datetime
from pathlib import Path

from spicy_regs.generations import build_generation
from spicy_regs.native_types import described_schema
from spicy_regs.pipelines.raw_releases import inherit_read_index
from spicy_regs.pipelines.sec_insider_daily import index_url, quarter_of
from spicy_regs.source_evidence import CaptureEvidence
from spicy_regs.transforms import build_sec_insider_trades as transform

FAMILY = "sec-insider-trades"
_FILE = re.compile(r"(\d{4})q([1-4])_form345\.zip")
_DAY = re.compile(r"\d{8}_form4\.zip")


def quarters_in(folder: Path) -> list[tuple[str, Path]]:
    """The downloaded quarters in order. A gap between two of them would hide trades, so it stops the build."""
    found = sorted((int(m[1]), int(m[2]), path) for path in Path(folder).iterdir() if (m := _FILE.fullmatch(path.name)))
    if not found:
        raise ValueError(f"No SEC insider files in {folder}")
    numbers = [4 * year + quarter for year, quarter, _ in found]
    if numbers != list(range(numbers[0], numbers[0] + len(numbers))):
        raise ValueError("SEC insider files skip a quarter: " + ", ".join(path.name for *_, path in found))
    return [(f"{year}q{quarter}", path) for year, quarter, path in found]


def days_in(folder: Path, newest_quarter: str) -> list[tuple[date, Path]]:
    """The days that sec_insider_daily read, in order. All come after the newest quarterly file."""
    found = sorted(
        (datetime.strptime(path.name[:8], "%Y%m%d").date(), path)
        for path in Path(folder).iterdir()
        if _DAY.fullmatch(path.name)
    )
    if found and quarter_of(found[0][0]) <= newest_quarter:
        raise ValueError(f"{found[0][1].name} is already in the SEC's file for {newest_quarter}")
    return found


def build(
    folder: Path,
    output_dir: Path,
    *,
    days: Path | None = None,
    published: Path | None = None,
    observed_at: str | None = None,
    archive_root=None,
    read_index=None,
):
    from spicy_docs.sources.sec_dera_bulk import dera_quarter_url

    output_dir = Path(output_dir)
    if (output_dir / "candidate").exists() or (output_dir / "generation").exists():
        raise ValueError("Use fresh SEC insider trade output paths")
    stamp = observed_at or datetime.now(UTC).isoformat()
    code = hashlib.sha256(Path(transform.__file__).read_bytes()).hexdigest()
    evidence = CaptureEvidence(output_dir, FAMILY, archive_root=archive_root)
    try:
        snapshot = inherit_read_index(evidence, read_index)
        quarters = quarters_in(folder)
        newest = quarters[-1][0]
        inputs = [
            (quarter, path, dera_quarter_url("forms345", quarter), f"sec-form345-{quarter}")
            for quarter, path in quarters
        ]
        for day, path in days_in(days, newest) if days else []:
            inputs.append((quarter_of(day), path, index_url(day), f"sec-form4-{day:%Y%m%d}"))
        files = []
        for quarter, path, url, stage in inputs:
            owner = evidence.for_bulk_archive(
                "sec-insider-trades",
                byte_size=path.stat().st_size,
                policy="hash_only",
                parser_version="sec-insider-trades-v2:sha256:" + code,
                policy_decision_id="sec-insider-trades-hash-only",
            )
            # A day's file holds only what sec_insider_daily read from the reports, so it is not an original.
            receipt = owner.retain_file(
                path, stage=stage, raw_source=quarter <= newest, original_location=url, observed_at=stamp
            )
            files.append(transform.TradeFile(quarter, path, receipt["sha256"], url, is_whole_quarter=quarter <= newest))
        table, count = transform.build_table(files, output_dir / "candidate", observed_at=stamp, published=published)
        evidence.retain_bytes(
            json.dumps({"files": [item.path.name for item in files], "rows": count}, sort_keys=True).encode(),
            stage="sec-insider-trades-summary",
        )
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
    return artifact, evidence.artifact_dir, count


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--files", type=Path, required=True, help="Folder with the SEC's YYYYqN_form345.zip files")
    parser.add_argument("--days", type=Path, help="Folder with the days that sec_insider_daily read")
    parser.add_argument("--published", type=Path, help="The published table, whose newer days are kept")
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--read-index", type=Path)
    args = parser.parse_args()
    artifact, evidence, count = build(
        args.files, args.output_dir, days=args.days, published=args.published, read_index=args.read_index
    )
    print(json.dumps({"digest": artifact.pin.artifact_digest, "rows": count, "evidence": str(evidence)}))


if __name__ == "__main__":
    main()
