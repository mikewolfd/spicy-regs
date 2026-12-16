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


def authenticate(run_id: int, monday: date, archive: Path, evidence: dict) -> tuple[SourceCheck, list[int]]:
    """Verify the downloaded ZIP against GitHub's digest for this exact run and attempt."""
    url = f"https://api.github.com/repos/civictechdc/spicy-regs/actions/runs/{run_id}"
    run = _metadata(url)
    attempt = str(run["run_attempt"])
    evidence.update(run_attempt=attempt, revision=run["head_sha"])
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

    artifacts = _metadata(f"{url}/artifacts")["artifacts"]
    found = [a for a in artifacts if a["name"] == f"oira-source-check-{attempt}" and not a["expired"]]
    if len(found) != 1:
        raise ValueError("Expected one current source check from this attempt")
    evidence.update(artifact_id=found[0]["id"], artifact_digest=found[0]["digest"])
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


def compare(inputs: dict, run_id: int, archive: Path, *, evidence: dict | None = None) -> dict:
    """Verify source versions and XML positions, including otherwise identical rows."""
    # Keep the evidence gathered so far even if a later check refuses the comparison.
    if evidence is None:
        evidence = {}
    monday = date.fromisoformat(inputs["expected_monday"])
    prior = inputs.get("prior_counts")
    evidence.update(expected_monday=monday.isoformat(), prior_counts=prior)
    check, positions = authenticate(run_id, monday, archive, evidence)
    if prior is not None and not isinstance(prior, dict):
        raise ValueError("Expected prior_counts to map each meeting XML file to a count")
    report = verify_meetings(
        Path(inputs["bridge"]),
        Path(inputs["baseline"]),
        inputs["originals"],
        bridge_sha256=inputs["bridge_sha256"],
        baseline_sha256=inputs["baseline_sha256"],
        expected_monday=monday,
        prior_counts=prior,
        source_check=check,
    )
    missing = sorted(report["source_row_counts"].keys() - (prior or {}).keys())
    evidence.update(
        checked_at=report["checked_at"],
        source_row_counts=report["source_row_counts"],
        prior_count_check="unknown" if missing else report["prior_count_check"],
        prior_count_losses=report["prior_count_losses"],
        missing_prior_files=missing,
    )
    if report["freshness"] != "verified":
        raise ValueError(report["freshness_reason"])
    if missing:
        raise ValueError(f"Missing prior counts for {', '.join(missing)}")
    if report["prior_count_check"] != "no_decrease":
        raise ValueError(f"Reduced meeting coverage: {report['prior_count_losses']}")
    if (
        not isinstance(positions, list)
        or len(positions) != report["row_count"]
        or any(type(n) is not int for n in positions)
        or any(positions[row["bridge_row"] - 1] != row["xml_row"] for row in report["occurrences"])
    ):
        raise ValueError("Source check disagrees with the original XML positions")
    return {**report, **evidence, "success": True}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("inputs", type=Path, help="JSON with the paths, checksums, expected Monday and prior counts")
    parser.add_argument("run_id", type=int, help="Scheduled upstream GitHub Actions run ID")
    parser.add_argument("archive", type=Path, help="Original source check ZIP from this run")
    args = parser.parse_args()
    evidence = {"run_id": str(args.run_id)}
    try:
        report = compare(json.loads(args.inputs.read_bytes()), args.run_id, args.archive, evidence=evidence)
    except Exception as exc:
        print(json.dumps({**evidence, "success": False, "reason": str(exc) or type(exc).__name__}))
        return 1
    print(json.dumps(report))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
