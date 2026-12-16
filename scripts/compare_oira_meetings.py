"""Compare two saved meeting files against a scheduled SpicyRegs run. Never publishes."""

from __future__ import annotations

import argparse
import json
from datetime import UTC, date, datetime, time, timedelta
from hashlib import sha256
from io import BytesIO
from pathlib import Path
from zipfile import ZipFile

import httpx

from spicy_regs.transforms.civic_oira_meetings import SourceCheck, verify_meetings


def _metadata(url: str) -> dict:
    response = httpx.get(url, timeout=20, headers={"User-Agent": "SpicyGov OIRA meeting comparison"})
    response.raise_for_status()
    return response.json()


def authenticate(run_id: int, monday: date, archive: Path) -> tuple[SourceCheck, list[int]]:
    """Verify the downloaded ZIP against GitHub's digest for this exact run and attempt."""
    url = f"https://api.github.com/repos/civictechdc/spicy-regs/actions/runs/{run_id}"
    run = _metadata(url)
    start = datetime.combine(monday, time(20, 45), tzinfo=UTC)
    end = start + timedelta(weeks=1)
    if (
        monday.weekday() != 0
        or run["id"] != run_id
        or run["event"] != "schedule"
        or run["head_branch"] != "main"
        or run["path"] != ".github/workflows/rollup-oira-meetings.yml"
        or run["conclusion"] != "success"
        or not start <= datetime.fromisoformat(run["created_at"]) < end
    ):
        raise ValueError("Expected a successful scheduled SpicyRegs meeting run for the requested week")

    attempt = str(run["run_attempt"])
    artifacts = _metadata(f"{url}/artifacts")["artifacts"]
    found = [a for a in artifacts if a["name"] == f"oira-source-check-{attempt}" and not a["expired"]]
    if len(found) != 1:
        raise ValueError("Expected one current source check from this attempt")
    data = archive.read_bytes()
    if found[0]["digest"] != "sha256:" + sha256(data).hexdigest():
        raise ValueError("Source check ZIP differs from the workflow artifact")
    with ZipFile(BytesIO(data)) as bundle:
        if bundle.namelist() != ["oira_meetings.source-check.json"]:
            raise ValueError("Expected one meeting source check in this ZIP")
        receipt = json.loads(bundle.read(bundle.namelist()[0]))
    checked_at = datetime.fromisoformat(receipt["checked_at"])
    if (
        receipt["run_id"] != str(run_id)
        or receipt["run_attempt"] != attempt
        or receipt["revision"] != run["head_sha"]
        or receipt["output"] != "oira_meetings.parquet"
        or receipt["success"] is not True
        or not datetime.fromisoformat(run["run_started_at"]) <= checked_at <= datetime.fromisoformat(run["updated_at"])
        or not start <= checked_at < end
    ):
        raise ValueError("Source check does not match the successful run")
    check = SourceCheck(str(run_id), monday, checked_at, True, receipt["original_sha256"], receipt["parquet_sha256"])
    return check, receipt["xml_positions"]


def compare(inputs: dict, run_id: int, archive: Path) -> dict:
    """Verify source versions and XML positions, including otherwise identical rows."""
    monday = date.fromisoformat(inputs["expected_monday"])
    check, positions = authenticate(run_id, monday, archive)
    report = verify_meetings(
        Path(inputs["bridge"]),
        Path(inputs["baseline"]),
        inputs["originals"],
        bridge_sha256=inputs["bridge_sha256"],
        baseline_sha256=inputs["baseline_sha256"],
        expected_monday=monday,
        prior_counts=inputs["prior_counts"],
        source_check=check,
    )
    if report["freshness"] != "verified":
        raise ValueError(report["freshness_reason"])
    if report["prior_count_check"] != "no_decrease":
        raise ValueError(f"Missing prior counts or reduced coverage: {report['prior_count_losses']}")
    if (
        not isinstance(positions, list)
        or len(positions) != report["row_count"]
        or any(type(n) is not int for n in positions)
        or any(positions[row["bridge_row"] - 1] != row["xml_row"] for row in report["occurrences"])
    ):
        raise ValueError("Source check disagrees with the original XML positions")
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("inputs", type=Path, help="JSON with the paths, checksums, expected Monday and prior counts")
    parser.add_argument("run_id", type=int, help="Scheduled upstream GitHub Actions run ID")
    parser.add_argument("archive", type=Path, help="Original source check ZIP from this run")
    args = parser.parse_args()
    print(json.dumps(compare(json.loads(args.inputs.read_bytes()), args.run_id, args.archive)))
