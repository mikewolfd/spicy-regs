"""Build a verified U.S. State Business Charters generation with CT Socrata canary gate.

Supports:
- Phase 1 (mandatory): 1-state Connecticut (`US-CT`) canary build verifying leading-zero
  text preservation, blank-status preservation as `'unknown'`, dynamic statutory-agent
  stoplist hits, and zero natural-person officer/member emissions.
- Phase 2: Multi-state build over any subset of the 10 additional free bulk states
  (`NY`, `FL`, `WA`, `CO`, `IN`, `OR`, `NC`, `PA`, `TX`, `WI`), gated strictly on a
  verified passing Phase-1 CT canary receipt plus graceful per-state `403`/CAPTCHA
  `unavailable_gap` accounting (preserving healthy siblings!).
"""

from __future__ import annotations

import argparse
import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from spicy_regs.contract_types import described_schema
from spicy_regs.generations import build_generation
from spicy_regs.source_evidence import CaptureEvidence
from spicy_regs.transforms.build_state_charters import (
    CHARTERS_TABLE,
    FANOUT_THRESHOLD,
    MANAGERS_TABLE,
    SCHEMAS,
    STOPLIST_TABLE,
    build_state_charters,
)

FAMILY = "state-charters"


@dataclass(frozen=True, slots=True)
class StateCharterInput:
    """One pinned state charter CSV (and optional corporate-only principals CSV) for pipeline ingestion."""

    state: str
    charters_path: Path
    charters_url: str
    observed_at: str
    principals_path: Path | None = None
    principals_url: str | None = None


def build_ct_canary(
    charters_path: Path,
    output_dir: Path,
    *,
    charters_url: str,
    observed_at: str,
    principals_path: Path | None = None,
    principals_url: str | None = None,
    fanout_threshold: int = FANOUT_THRESHOLD,
    visual_review_ref: str | None = None,
):
    """Run the mandatory Phase-1 Connecticut (`US-CT`) Socrata canary build and emit its gate receipt."""
    from spicy_docs.sources.state_charters import (
        evaluate_ct_canary_receipt,
        official_url,
        parse_state_charters_csv,
        parse_state_principals_csv,
        validate_ct_canary_receipt,
    )

    official_url("CT", charters_url)
    if principals_path is not None:
        if not principals_url:
            raise ValueError("principals_url is required when principals_path is supplied")
        official_url("CT", principals_url)

    output_dir = Path(output_dir)
    if (output_dir / "generation").exists():
        raise ValueError("Use a fresh output directory for each state-charters generation")

    charters_path = Path(charters_path)
    charter_scope, charter_rows = parse_state_charters_csv(
        charters_path,
        state="CT",
        source_url=charters_url,
        observed_at=observed_at,
        require_leading_zero_check=True,
    )

    principals_scope: dict[str, Any] | None = None
    manager_rows: list[dict[str, Any]] = []
    if principals_path is not None and principals_url is not None:
        principals_path = Path(principals_path)
        principals_scope, manager_rows = parse_state_principals_csv(
            principals_path,
            state="CT",
            source_url=principals_url,
            observed_at=observed_at,
        )

    evidence = CaptureEvidence(output_dir, FAMILY, policy="hash_only")
    try:
        ret_charters = evidence.retain_file(
            charters_path,
            stage="us-ct-charters",
            raw_source=True,
            source_url=charters_url,
            original_location=charters_url,
        )
        if ret_charters["sha256"] != charter_scope["response_sha256"]:
            raise ValueError("Retained CT charters bytes differ from parsed scope SHA-256")
        if principals_path is not None and principals_scope is not None:
            ret_princ = evidence.retain_file(
                principals_path,
                stage="us-ct-principals",
                raw_source=True,
                source_url=principals_url,
                original_location=principals_url,
            )
            if ret_princ["sha256"] != principals_scope["response_sha256"]:
                raise ValueError("Retained CT principals bytes differ from parsed scope SHA-256")

        charters_dir, managers_path, stoplist_path = build_state_charters(
            charter_rows,
            manager_rows,
            output_dir,
            fanout_threshold=fanout_threshold,
        )

        # Count observed statutory-agent stoplist hits in the CT canary output for the gate receipt.
        import pyarrow.parquet as pq

        sl_rows = pq.read_table(stoplist_path).to_pylist()
        observed_hits = sum(1 for r in sl_rows if int(r["distinct_charter_count"]) > 0)
        canary_receipt = evaluate_ct_canary_receipt(
            charter_scope,
            principals_scope=principals_scope,
            stoplist_hit_count=observed_hits,
            visual_review_ref=visual_review_ref,
        )
        validate_ct_canary_receipt(canary_receipt)
        receipt_path = output_dir / "ct_canary_receipt.json"
        receipt_path.write_text(json.dumps(canary_receipt, indent=2, sort_keys=True) + "\n", encoding="utf-8")

        evidence.event(
            "state-charters-ct-canary",
            charter_scope=charter_scope,
            principals_scope=principals_scope,
            canary_receipt=canary_receipt,
        )
        artifact = build_generation(
            output_dir / "generation",
            family=FAMILY,
            files=(charters_dir, managers_path, stoplist_path),
            expected_keys=(f"{CHARTERS_TABLE}.parquet", f"{MANAGERS_TABLE}.parquet", f"{STOPLIST_TABLE}.parquet"),
            schemas={name: described_schema(schema) for name, schema in SCHEMAS.items()},
            partitioned={f"{CHARTERS_TABLE}.parquet": ("jurisdiction",)},
            inputs=evidence.inputs(),
            owned_output_root=output_dir,
        )
    except BaseException as error:
        evidence.finish(error)
        raise
    evidence.finish()
    return artifact, evidence.artifact_dir, canary_receipt


def build(
    state_inputs: Sequence[StateCharterInput],
    output_dir: Path,
    *,
    ct_canary_receipt: Mapping[str, Any] | None = None,
    unavailable_gaps: Sequence[Mapping[str, Any]] = (),
    fanout_threshold: int = FANOUT_THRESHOLD,
):
    """Build a multi-state ``state-charters`` generation (gated on a passing CT canary receipt for Phase-2 states)."""
    from spicy_docs.sources.state_charters import (
        StateCharterBlockedError,
        get_state_adapter,
        official_url,
        parse_state_charters_csv,
        parse_state_principals_csv,
        validate_ct_canary_receipt,
    )

    if not state_inputs:
        raise ValueError("At least one StateCharterInput is required")

    adapters = [get_state_adapter(inp.state) for inp in state_inputs]
    if any(adapter.phase > 1 for adapter in adapters):
        validate_ct_canary_receipt(ct_canary_receipt)

    output_dir = Path(output_dir)
    if (output_dir / "generation").exists():
        raise ValueError("Use a fresh output directory for each state-charters generation")

    all_charter_rows: list[dict[str, Any]] = []
    all_manager_rows: list[dict[str, Any]] = []
    parsed_scopes: list[dict[str, Any]] = []
    recorded_gaps: list[dict[str, Any]] = [dict(g) for g in unavailable_gaps]

    evidence = CaptureEvidence(output_dir, FAMILY, policy="hash_only")
    try:
        for inp, adapter in zip(state_inputs, adapters):
            official_url(adapter.state, inp.charters_url)
            try:
                c_scope, c_rows = parse_state_charters_csv(
                    inp.charters_path,
                    state=adapter.state,
                    source_url=inp.charters_url,
                    observed_at=inp.observed_at,
                )
            except StateCharterBlockedError as exc:
                # Non-canary state returned HTML/CAPTCHA/403 -> record explicit gap and preserve healthy siblings!
                if adapter.phase == 1:
                    raise
                recorded_gaps.append(
                    {
                        "jurisdiction": adapter.jurisdiction,
                        "url": exc.url,
                        "status_code": exc.status_code,
                        "reason": exc.reason,
                        "detail": str(exc),
                    }
                )
                continue

            ret_c = evidence.retain_file(
                Path(inp.charters_path),
                stage=f"{adapter.jurisdiction.lower()}-charters",
                raw_source=True,
                source_url=inp.charters_url,
                original_location=inp.charters_url,
            )
            if ret_c["sha256"] != c_scope["response_sha256"]:
                raise ValueError(f"Retained {adapter.jurisdiction} charters bytes differ from parsed scope")
            all_charter_rows.extend(c_rows)
            parsed_scopes.append(c_scope)

            if inp.principals_path is not None:
                if not inp.principals_url:
                    raise ValueError(f"principals_url required when principals_path is set for {adapter.jurisdiction}")
                official_url(adapter.state, inp.principals_url)
                try:
                    p_scope, m_rows = parse_state_principals_csv(
                        inp.principals_path,
                        state=adapter.state,
                        source_url=inp.principals_url,
                        observed_at=inp.observed_at,
                    )
                except StateCharterBlockedError as exc:
                    if adapter.phase == 1:
                        raise
                    recorded_gaps.append(
                        {
                            "jurisdiction": adapter.jurisdiction,
                            "stage": "principals",
                            "url": exc.url,
                            "status_code": exc.status_code,
                            "reason": exc.reason,
                            "detail": str(exc),
                        }
                    )
                else:
                    ret_p = evidence.retain_file(
                        Path(inp.principals_path),
                        stage=f"{adapter.jurisdiction.lower()}-principals",
                        raw_source=True,
                        source_url=inp.principals_url,
                        original_location=inp.principals_url,
                    )
                    if ret_p["sha256"] != p_scope["response_sha256"]:
                        raise ValueError(f"Retained {adapter.jurisdiction} principals bytes differ from parsed scope")
                    all_manager_rows.extend(m_rows)
                    parsed_scopes.append(p_scope)

        if not all_charter_rows:
            raise ValueError("All state charter inputs failed or were blocked; zero rows produced")

        charters_dir, managers_path, stoplist_path = build_state_charters(
            all_charter_rows,
            all_manager_rows,
            output_dir,
            fanout_threshold=fanout_threshold,
        )
        evidence.event(
            "state-charters-selection",
            scopes=parsed_scopes,
            unavailable_gaps=recorded_gaps,
            ct_canary_verified=ct_canary_receipt is not None,
        )
        artifact = build_generation(
            output_dir / "generation",
            family=FAMILY,
            files=(charters_dir, managers_path, stoplist_path),
            expected_keys=(f"{CHARTERS_TABLE}.parquet", f"{MANAGERS_TABLE}.parquet", f"{STOPLIST_TABLE}.parquet"),
            schemas={name: described_schema(schema) for name, schema in SCHEMAS.items()},
            partitioned={f"{CHARTERS_TABLE}.parquet": ("jurisdiction",)},
            inputs=evidence.inputs(),
            owned_output_root=output_dir,
        )
    except BaseException as error:
        evidence.finish(error)
        raise
    evidence.finish()
    return artifact, evidence.artifact_dir, {"scopes": parsed_scopes, "unavailable_gaps": recorded_gaps}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=("ct-canary", "multi-state"), default="ct-canary")
    parser.add_argument("--charters", type=Path, help="CT charters CSV path (ct-canary mode)")
    parser.add_argument("--charters-url", help="Official HTTPS URL for CT charters CSV")
    parser.add_argument("--principals", type=Path, default=None, help="Optional CT principals CSV path")
    parser.add_argument("--principals-url", default=None, help="Optional HTTPS URL for CT principals CSV")
    parser.add_argument("--visual-review-ref", default=None, help="Repo-relative path to CT canary visual review doc")
    parser.add_argument("--observed-at", help="Timezone-aware ISO-8601 observation timestamp")
    parser.add_argument("--manifest", type=Path, help="JSON manifest of state inputs (multi-state mode)")
    parser.add_argument("--ct-canary-receipt", type=Path, default=None, help="Path to passing ct_canary_receipt.json")
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args()

    if args.mode == "ct-canary":
        if not args.charters or not args.charters_url or not args.observed_at:
            parser.error("--charters, --charters-url, and --observed-at are required in ct-canary mode")
        artifact, evidence_dir, receipt = build_ct_canary(
            args.charters,
            args.output_dir,
            charters_url=args.charters_url,
            observed_at=args.observed_at,
            principals_path=args.principals,
            principals_url=args.principals_url,
            visual_review_ref=args.visual_review_ref,
        )
        print(
            json.dumps(
                {
                    "directory": str(args.output_dir / "generation"),
                    "sourceEvidence": str(evidence_dir),
                    "logicalId": artifact.pin.logical_id,
                    "artifactDigest": artifact.pin.artifact_digest,
                    "ctCanaryPassed": receipt["passed"],
                }
            )
        )
        return

    if not args.manifest:
        parser.error("--manifest is required in multi-state mode")
    manifest = json.loads(args.manifest.read_text(encoding="utf-8"))
    inputs = [
        StateCharterInput(
            state=row["state"],
            charters_path=Path(row["charters_path"]),
            charters_url=row["charters_url"],
            observed_at=row["observed_at"],
            principals_path=Path(row["principals_path"]) if row.get("principals_path") else None,
            principals_url=row.get("principals_url"),
        )
        for row in manifest.get("states", ())
    ]
    receipt_doc = (
        json.loads(args.ct_canary_receipt.read_text(encoding="utf-8"))
        if args.ct_canary_receipt is not None
        else manifest.get("ct_canary_receipt")
    )
    artifact, evidence_dir, summary = build(
        inputs,
        args.output_dir,
        ct_canary_receipt=receipt_doc,
        unavailable_gaps=manifest.get("unavailable_gaps", ()),
    )
    print(
        json.dumps(
            {
                "directory": str(args.output_dir / "generation"),
                "sourceEvidence": str(evidence_dir),
                "logicalId": artifact.pin.logical_id,
                "artifactDigest": artifact.pin.artifact_digest,
                "unavailableGaps": len(summary["unavailable_gaps"]),
            }
        )
    )


if __name__ == "__main__":
    main()
