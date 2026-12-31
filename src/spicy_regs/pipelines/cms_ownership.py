"""Build a complete, explicitly pinned ``cms-ownership`` generation through ``CaptureEvidence``.

Models directly after ``spicy_regs.pipelines.cms_provider``: validates every PECOS
DCAT-US 3 release scope against retained catalog, stats, and optional dictionary
controls, retains every original CSV/ZIP file through ``CaptureEvidence``, streams rows
with full-body SHA-256 verification, records exact quarantine statistics, and emits all
four tables in the ``cms-ownership`` generation family:

- ``cms_provider_enrollments.parquet``
- ``cms_provider_owners.parquet``
- ``cms_provider_chows.parquet``
- ``cms_ma_plan_parents.parquet``
"""

from __future__ import annotations

import argparse
import hashlib
import json
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from spicy_regs.contract_types import described_schema
from spicy_regs.generations import build_generation
from spicy_regs.source_evidence import CaptureEvidence
from spicy_regs.transforms.build_cms_ownership import (
    FAMILY,
    SCHEMAS_BY_TABLE,
    QuarantineStats,
    build_cms_chows,
    build_cms_enrollments,
    build_cms_ma_plan_parents,
    build_cms_owners,
)


@dataclass(frozen=True, slots=True)
class PecosDatasetInput:
    """One pinned PECOS DCAT-US 3 CSV release (enrollment, owner, chow_owner, or chow)."""

    scope: dict[str, Any]
    catalog: Any
    stats: Any
    csv_path: Path
    dictionary: Any = None


@dataclass(frozen=True, slots=True)
class MaPlanInput:
    """One pinned CMS Medicare Advantage / Part D Contract Parent Organization CSV or ZIP."""

    scope: dict[str, Any]
    file_path: Path


def _verify_and_retain_pecos(
    item: PecosDatasetInput,
    evidence: CaptureEvidence,
    *,
    seen_controls: set[tuple[str, str]],
) -> None:
    from spicy_docs.sources.cms_ownership import ownership_scope

    sel = item.scope["selection"]
    rebuilt = ownership_scope(
        item.catalog,
        item.stats,
        item.scope["csv"],
        series_title=sel["series_title"],
        dictionary=item.dictionary,
        release_date=sel["release_date"],
    )
    if rebuilt != item.scope:
        raise ValueError(f"CMS ownership selection differs from its original controls: {sel['series_title']}")

    slug = f"{sel['provider_type']}-{sel['dataset_kind']}"
    for capture, role in ((item.catalog, "catalog"), (item.stats, "stats"), (item.dictionary, "dictionary")):
        if capture is None:
            continue
        dedup_key = (role, capture.sha256)
        if dedup_key in seen_controls:
            continue
        seen_controls.add(dedup_key)
        evidence.capture(capture, stage=f"cms-ownership-{slug}-{role}")

    retained = evidence.retain_file(
        item.csv_path,
        stage=f"cms-ownership-{slug}-csv",
        raw_source=True,
        source_url=item.scope["csv"]["request_url"],
        original_location=item.scope["csv"]["request_url"],
    )
    if (
        retained["sha256"] != item.scope["csv"]["response_sha256"]
        or retained["byte_size"] != item.scope["csv"]["byte_size"]
    ):
        raise ValueError(f"CMS ownership CSV bytes differ from pinned scope: {sel['series_title']}")


def _iter_pecos_items(items: Sequence[PecosDatasetInput]) -> Iterator[dict[str, Any]]:
    from spicy_docs.sources.cms_ownership import ownership_records

    for item in items:
        dict_body = item.dictionary.body if item.dictionary is not None else None
        with item.csv_path.open("rb") as stream:
            yield from ownership_records(stream, scope=item.scope, dictionary=dict_body)


def _iter_ma_items(items: Sequence[MaPlanInput]) -> Iterator[dict[str, Any]]:
    from spicy_docs.sources.cms_ownership import ma_plan_records

    for item in items:
        with item.file_path.open("rb") as stream:
            yield from ma_plan_records(stream, scope=item.scope)


def _select_releases(
    items: Sequence[PecosDatasetInput],
) -> tuple[list[PecosDatasetInput], list[PecosDatasetInput], list[PecosDatasetInput]]:
    """Pair current enrollments with one owner snapshot. CHOW events have their own cadence."""
    releases: dict[str, dict[str, dict[str, PecosDatasetInput]]] = {}
    for item in items:
        selection = item.scope["selection"]
        kind, day = selection["dataset_kind"], selection["release_date"]
        if kind not in {"enrollment", "owner", "chow_owner", "chow"}:
            raise ValueError(f"Unsupported CMS ownership dataset_kind: {kind!r}")
        by_date = releases.setdefault(selection["provider_type"], {}).setdefault(kind, {})
        if day in by_date and by_date[day].scope != item.scope:
            raise ValueError(f"Conflicting CMS {kind} releases for {selection['provider_type']} on {day}")
        by_date[day] = item

    enrollments, owners, chows = [], [], []
    for provider, series in sorted(releases.items()):
        enrollment = series.get("enrollment", {})
        # Historical CHOW owners can repeat current owners. Never combine the two populations.
        owner = series.get("owner") or series.get("chow_owner")
        if owner:
            common = enrollment.keys() & owner.keys()
            if not common:
                raise ValueError(f"No matching CMS enrollment and ownership release for {provider}")
            day = max(common)
            enrollments.append(enrollment[day])
            owners.append(owner[day])
        elif enrollment:
            enrollments.append(enrollment[max(enrollment)])
        if events := series.get("chow"):
            chows.append(events[max(events)])
    return enrollments, owners, chows


def build(
    pecos_inputs: Sequence[PecosDatasetInput],
    ma_inputs: Sequence[MaPlanInput],
    output_dir: Path,
):
    """Verify all pinned inputs, retain originals via ``CaptureEvidence``, and build the generation."""
    from spicy_docs.sources.cms_ownership import validate_ma_plan_scope

    output_dir = Path(output_dir)
    if (output_dir / "generation").exists():
        raise ValueError("Use a fresh CMS ownership generation directory")
    if not pecos_inputs and not ma_inputs:
        raise ValueError("CMS ownership build requires at least one pinned PECOS or MA plan input")

    evidence = CaptureEvidence(output_dir, FAMILY, policy="hash_only")
    quarantine = QuarantineStats()
    seen_controls: set[tuple[str, str]] = set()
    try:
        for item in pecos_inputs:
            _verify_and_retain_pecos(item, evidence, seen_controls=seen_controls)
        enrollment_items, owner_items, chow_items = _select_releases(pecos_inputs)
        for ma_item in ma_inputs:
            validate_ma_plan_scope(ma_item.scope)
            retained = evidence.retain_file(
                ma_item.file_path,
                stage=f"cms-ownership-ma-{ma_item.scope['selection']['plan_year']}",
                raw_source=True,
                source_url=ma_item.scope["file"]["request_url"],
                original_location=ma_item.scope["file"]["request_url"],
            )
            if (
                retained["sha256"] != ma_item.scope["file"]["response_sha256"]
                or retained["byte_size"] != ma_item.scope["file"]["byte_size"]
            ):
                raise ValueError("CMS MA plan original bytes differ from pinned scope")

        enrollments_path, enrollment_lookup = build_cms_enrollments(
            _iter_pecos_items(enrollment_items),
            output_dir,
            quarantine=quarantine,
        )
        owners_path = build_cms_owners(
            _iter_pecos_items(owner_items),
            output_dir,
            enrollment_lookup=enrollment_lookup,
            quarantine=quarantine,
        )
        chows_path = build_cms_chows(
            _iter_pecos_items(chow_items),
            output_dir,
            quarantine=quarantine,
        )
        ma_path = build_cms_ma_plan_parents(
            _iter_ma_items(ma_inputs),
            output_dir,
            quarantine=quarantine,
        )

        evidence.event(
            "cms-ownership-selection",
            pecos_scopes=[item.scope for item in pecos_inputs],
            selected_pecos_datasets=[
                item.scope["selection"]["dataset_id"] for item in (*enrollment_items, *owner_items, *chow_items)
            ],
            ma_scopes=[item.scope for item in ma_inputs],
        )
        evidence.event("cms-ownership-quarantine", counts=quarantine.as_dict())

        files = (enrollments_path, owners_path, chows_path, ma_path)
        artifact = build_generation(
            output_dir / "generation",
            family=FAMILY,
            files=files,
            expected_keys=tuple(p.name for p in files),
            schemas={name: described_schema(schema) for name, schema in SCHEMAS_BY_TABLE.items()},
            inputs=evidence.inputs(),
            owned_output_root=output_dir,
        )
    except BaseException as error:
        evidence.finish(error)
        raise
    evidence.finish()
    return artifact, evidence.artifact_dir, quarantine


def _load_control_from_archive(store: Any, control: dict[str, Any]):
    from spicy_docs.transport.captured import CapturedBodyResponse

    with store.open(control["response_sha256"]) as stream:
        body = stream.read(control["byte_size"] + 1)
    if len(body) != control["byte_size"] or "sha256:" + hashlib.sha256(body).hexdigest() != control["response_sha256"]:
        raise ValueError(f"CMS ownership control bytes differ for {control['request_url']}")
    return CapturedBodyResponse(
        control["request_url"],
        control["request_url"],
        200,
        "application/json",
        control["observed_at"],
        body,
    )


def main() -> None:
    from spicy_docs.storage.raw_archive import CentralRawArchiveStore

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path, required=True, help="JSON manifest pinning PECOS and MA scopes/paths.")
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args()

    manifest = json.loads(args.manifest.read_text(encoding="utf-8"))
    store = CentralRawArchiveStore(create=False)

    pecos_inputs: list[PecosDatasetInput] = []
    for entry in manifest.get("pecos", []):
        catalog = _load_control_from_archive(store, entry["catalog"])
        stats = _load_control_from_archive(store, entry["stats"])
        dictionary = _load_control_from_archive(store, entry["dictionary"]) if entry.get("dictionary") else None
        pecos_inputs.append(
            PecosDatasetInput(
                scope=entry["scope"],
                catalog=catalog,
                stats=stats,
                dictionary=dictionary,
                csv_path=Path(entry["csv_path"]),
            )
        )

    ma_inputs = [
        MaPlanInput(scope=entry["scope"], file_path=Path(entry["file_path"])) for entry in manifest.get("ma_plans", [])
    ]
    artifact, evidence_dir, quarantine = build(pecos_inputs, ma_inputs, args.output_dir)
    print(
        json.dumps(
            {
                "directory": str(args.output_dir / "generation"),
                "sourceEvidence": str(evidence_dir),
                "logicalId": artifact.pin.logical_id,
                "artifactDigest": artifact.pin.artifact_digest,
                "quarantineCounts": quarantine.as_dict(),
            }
        )
    )


if __name__ == "__main__":
    main()
