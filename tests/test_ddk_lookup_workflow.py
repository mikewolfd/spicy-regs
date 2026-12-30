"""Exercise the post-publish workflow without publishing a catalog or contacting the viewer."""

import json
import os
import subprocess
from pathlib import Path

import pytest
import yaml


WORKFLOWS = Path(__file__).resolve().parents[1] / ".github/workflows"
BRIDGE = yaml.safe_load((WORKFLOWS / "publish-ddk-bridge.yml").read_text())
SURVEY = yaml.safe_load((WORKFLOWS / "check-ddk-lookups.yml").read_text())
RELEASE = "0123456789abcdef" * 4


def test_survey_follows_successful_main_federation_refresh_without_secrets():
    caller = BRIDGE["jobs"]["check-lookups"]
    assert caller["needs"] == ["publish", "refresh-federation"]
    assert caller["if"] == (
        "github.repository == 'mikewolfd/spicy-regs' && github.ref == 'refs/heads/main' && inputs.mode == 'publish'"
    )
    assert caller["uses"] == "./.github/workflows/check-ddk-lookups.yml"
    assert caller["with"] == {"expected_release": "${{ needs.publish.outputs.release_id }}"}
    assert "secrets" not in caller and "secrets" not in str(SURVEY)
    assert SURVEY["permissions"] == {"contents": "read"}
    assert set(SURVEY[True]) == {"workflow_call", "workflow_dispatch"}
    assert SURVEY[True]["workflow_call"]["inputs"]["expected_release"] == {"required": True, "type": "string"}
    job = SURVEY["jobs"]["survey"]
    assert job["if"] == "github.repository == 'mikewolfd/spicy-regs'"
    checkout = next(step for step in job["steps"] if step.get("uses", "").startswith("actions/checkout@"))
    assert checkout["with"]["persist-credentials"] is False
    assert any(step.get("run") == "uv sync --frozen --group ddk-bridge" for step in job["steps"])


@pytest.mark.parametrize("release", [RELEASE, RELEASE[:24], "x" * 64, None])
def test_publish_output_requires_the_full_release_id(tmp_path, release):
    publish = BRIDGE["jobs"]["publish"]
    marker = next(step for step in publish["steps"] if step.get("name") == "Mark DDK catalog publish")
    assert marker["if"] == "inputs.mode == 'publish'"
    assert publish["outputs"]["release_id"] == "${{ steps." + marker["id"] + ".outputs.release_id }}"
    receipt = tmp_path / "ddk-bridge-result.json"
    receipt.write_text(json.dumps({"release_id": release}))
    output = tmp_path / "outputs"
    result = subprocess.run(
        ["bash", "-ec", marker["run"]],
        cwd=tmp_path,
        env={**os.environ, "RUNNER_TEMP": str(tmp_path), "GITHUB_OUTPUT": str(output)},
    )
    if release == RELEASE:
        assert result.returncode == 0 and output.read_text() == f"release_id={RELEASE}\n"
    else:
        assert result.returncode != 0 and not output.read_text()


@pytest.mark.parametrize(
    ("event_name", "expected", "rejected"),
    [
        ("workflow_call", RELEASE, False),
        ("workflow_call", "", True),
        ("workflow_call", RELEASE[:24], True),
        ("workflow_call", "x" * 64, True),
        ("workflow_dispatch", "", False),
        ("workflow_dispatch", RELEASE, False),
    ],
)
def test_survey_requires_release_on_automatic_calls_and_reports_failures(tmp_path, event_name, expected, rejected):
    job = SURVEY["jobs"]["survey"]
    steps = job["steps"]
    actions = {step["uses"].split("@")[0]: step for step in steps if "uses" in step}
    restore, save = actions["actions/cache/restore"], actions["actions/cache/save"]
    artifact = actions["actions/upload-artifact"]
    survey = next(step for step in steps if "check_ddk_lookups.py" in step.get("run", ""))
    assert steps.index(restore) < steps.index(survey) < steps.index(save)
    assert steps.index(survey) < steps.index(artifact)
    assert survey["env"]["EVENT_NAME"] == "${{ github.event_name }}"
    assert survey["env"]["EXPECTED_RELEASE"] == "${{ inputs.expected_release }}"
    assert not survey.get("continue-on-error")
    # A failed viewer read must fail the job even when we can save the samples and report.
    result = subprocess.run(
        ["bash", "-ec", "uv() { printf '%s\\n' \"$@\"; return 7; }\n" + survey["run"]],
        cwd=tmp_path,
        env={
            **os.environ,
            "RUNNER_TEMP": str(tmp_path),
            "EVENT_NAME": event_name,
            "EXPECTED_RELEASE": expected,
        },
        capture_output=True,
        text=True,
    )
    if rejected:
        assert result.returncode == 2
        assert "expected_release" in result.stdout
        assert result.stdout.count("check_ddk_lookups.py") == 0
    else:
        assert result.returncode == 7
        assert result.stdout.splitlines() == [
            "run",
            "--no-sync",
            "python",
            "scripts/check_ddk_lookups.py",
            "--output",
            str(tmp_path / "ddk-lookups.json"),
            "--cache-dir",
            ".ddk-lookup-samples",
            *(["--expected-release", expected] if expected else []),
        ]
    assert restore["with"]["path"] == save["with"]["path"] == ".ddk-lookup-samples"
    assert restore["with"]["key"] == save["with"]["key"] == "${{ env.SAMPLE_KEY }}"
    assert job["env"]["SAMPLE_KEY"].startswith(restore["with"]["restore-keys"])
    assert restore["continue-on-error"] and save["continue-on-error"] and "!cancelled()" in save["if"]
    assert artifact["if"] == "always()" and artifact["with"]["path"] == "${{ runner.temp }}/ddk-lookups.json"


def test_late_ddk_workflows_checkout_current_main_without_etl_artifacts():
    expected_ref = "${{ github.ref == 'refs/heads/main' && 'main' || '' }}"
    refresh = yaml.safe_load((WORKFLOWS / "refresh-ddk-federation.yml").read_text())
    key_indexes = yaml.safe_load((WORKFLOWS / "publish-key-indexes.yml").read_text())

    for wf_name, wf, job_names in (
        ("publish-ddk-bridge.yml", BRIDGE, ("publish",)),
        ("refresh-ddk-federation.yml", refresh, ("refresh", "view-indexes")),
        ("check-ddk-lookups.yml", SURVEY, ("survey",)),
    ):
        for job_name in job_names:
            steps = wf["jobs"][job_name]["steps"]
            checkout = next(step for step in steps if step.get("uses", "").startswith("actions/checkout@"))
            assert checkout["with"]["ref"] == expected_ref, f"{wf_name}:{job_name}"
            for step in steps:
                if step.get("uses", "").startswith("actions/download-artifact@"):
                    # Only refresh-ddk-federation's trial path downloads its own same-run artifact.
                    assert (wf_name, job_name) == ("refresh-ddk-federation.yml", "view-indexes")
                    assert step["with"]["pattern"] == "federation-trial-${{ github.run_id }}-*"

    # publish-ddk logs the exact checked-out SHA before execution so summaries record the contract revision.
    publish_steps = BRIDGE["jobs"]["publish"]["steps"]
    checkout_idx = next(i for i, s in enumerate(publish_steps) if s.get("uses", "").startswith("actions/checkout@"))
    record_idx = next(i for i, s in enumerate(publish_steps) if s.get("name") == "Record checked-out commit")
    exec_idx = next(i for i, s in enumerate(publish_steps) if s.get("name") == "Execute DDK catalog bridge")
    assert checkout_idx < record_idx < exec_idx
    assert "git rev-parse HEAD" in publish_steps[record_idx]["run"]
    assert "GITHUB_STEP_SUMMARY" in publish_steps[record_idx]["run"]

    # publish-key-indexes gates on CI for context.sha, so it must stay pinned to the starting revision.
    ki_checkout = next(
        step for step in key_indexes["jobs"]["publish"]["steps"] if step.get("uses", "").startswith("actions/checkout@")
    )
    assert "ref" not in ki_checkout.get("with", {})
