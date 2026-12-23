"""Build a verified USAC E-Rate Socrata generation with leading-zero-preserving TEXT FRNs."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from spicy_regs.contract_types import described_schema
from spicy_regs.generations import build_generation
from spicy_regs.source_evidence import CaptureEvidence
from spicy_regs.transforms.build_usac_erate import SCHEMAS, build_usac_erate

FAMILY = "usac-erate"


def build(
    providers_path: Path,
    billed_entities_path: Path,
    output_dir: Path,
    *,
    providers_url: str,
    billed_entities_url: str,
    observed_at: str,
    media_format: str = "json",
):
    """Retain pinned USAC Socrata provider & billed-entity exports and build TEXT-FRN Parquet tables."""
    from spicy_docs.sources.usac_erate import official_url, parse_usac_payload

    official_url(providers_url)
    official_url(billed_entities_url)
    providers_path = Path(providers_path)
    billed_entities_path = Path(billed_entities_path)
    output_dir = Path(output_dir)
    if (output_dir / "generation").exists():
        raise ValueError("Use a fresh output directory for each USAC E-Rate generation")

    prov_scope, prov_rows = parse_usac_payload(
        providers_path.read_bytes(),
        dataset_kind="service_providers",
        source_url=providers_url,
        observed_at=observed_at,
        media_format=media_format,
    )
    ben_scope, ben_rows = parse_usac_payload(
        billed_entities_path.read_bytes(),
        dataset_kind="billed_entities",
        source_url=billed_entities_url,
        observed_at=observed_at,
        media_format=media_format,
    )

    evidence = CaptureEvidence(output_dir, FAMILY)
    try:
        ret_prov = evidence.retain_file(
            providers_path,
            stage="usac-service-providers",
            raw_source=True,
            source_url=providers_url,
            original_location=providers_url,
        )
        ret_ben = evidence.retain_file(
            billed_entities_path,
            stage="usac-billed-entities",
            raw_source=True,
            source_url=billed_entities_url,
            original_location=billed_entities_url,
        )
        if ret_prov["sha256"] != prov_scope["response_sha256"] or ret_ben["sha256"] != ben_scope["response_sha256"]:
            raise ValueError("USAC retained originals differ from parsed scopes")
        tables = build_usac_erate(prov_rows, ben_rows, output_dir)
        evidence.event("usac-erate-selection", providers_scope=prov_scope, billed_entities_scope=ben_scope)
        artifact = build_generation(
            output_dir / "generation",
            family=FAMILY,
            files=tables,
            expected_keys=tuple(f"{name}.parquet" for name in SCHEMAS),
            schemas={name: described_schema(schema) for name, schema in SCHEMAS.items()},
            inputs=evidence.inputs(),
            owned_output_root=output_dir,
        )
    except BaseException as error:
        evidence.finish(error)
        raise
    evidence.finish()
    return artifact, evidence.artifact_dir


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--providers", type=Path, required=True)
    parser.add_argument("--billed-entities", type=Path, required=True)
    parser.add_argument("--providers-url", required=True)
    parser.add_argument("--billed-entities-url", required=True)
    parser.add_argument("--observed-at", required=True)
    parser.add_argument("--format", default="json", choices=("json", "csv"))
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args()
    artifact, evidence_dir = build(
        args.providers,
        args.billed_entities,
        args.output_dir,
        providers_url=args.providers_url,
        billed_entities_url=args.billed_entities_url,
        observed_at=args.observed_at,
        media_format=args.format,
    )
    print(
        json.dumps(
            {
                "directory": str(args.output_dir / "generation"),
                "sourceEvidence": str(evidence_dir),
                "logicalId": artifact.pin.logical_id,
                "artifactDigest": artifact.pin.artifact_digest,
            }
        )
    )


if __name__ == "__main__":
    main()
