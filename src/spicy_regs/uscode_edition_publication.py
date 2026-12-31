"""Prepare one additive U.S. Code generation from held, accepted native outputs.

The prior's rows and the accepted candidate's rows are unioned unchanged, in order,
into files the maintained generation builder adopts. The tables publish no per-row
receipts (``receipts_retired``): a prior's receipt member stays in that generation,
which docs/pins/receipt-archive.json keeps. Each of the candidate's selected originals
is retained into the generation's source evidence with the download record its
``acquire`` capture journaled (URL, time, status) and that acquisition evidence's pin:
a generation states exactly one source-evidence input, so the acquisition's artifact
is cited from its journal, not added as a second input. This command never publishes; publication must still
use the captured exact prior (``publish-local-generation --expect-prior``). Row
batches do not impose a byte bound; the caller must supervise RSS, output and
elapsed time for the selected inputs.
"""

from __future__ import annotations

import argparse
import hashlib
import json
from itertools import groupby
from pathlib import Path
import sqlite3
import stat

import pyarrow.parquet as pq
from rulespec_artifacts import ArtifactInput, ArtifactPin, LocalMemberSource, iter_member_descriptors

from spicy_regs.parquet_rows import stage_partition
from spicy_regs.parquet_layout import ROW_GROUP_BYTES, BufferedParquetWriter
from spicy_regs import generations
from spicy_regs.native_types import described_schema
from spicy_regs.source_evidence import CaptureEvidence, PRIOR_ROLE
from spicy_regs.sources import publication
from spicy_regs.sources.uscode_editions import (
    CAPTURE_STAGE, FAMILY, POLICIES, SECTION_GROUP_BYTES, SECTION_LAYOUT, SECTION_SHARD_BYTES, output_members,
)

# Match the bounded dictionary writer's 128-row batches. Smaller input chunks
# also split the large text pages earlier, reducing compression.
BATCH_ROWS = 128
METADATA_LIMIT = 8 * 1024**2
ROW_GROUP_ROWS = SECTION_LAYOUT.row_group_rows


def _stat(path: Path) -> tuple:
    if any(p.is_symlink() for p in (path, *path.parents)):
        raise ValueError("Held inputs must not use symlink paths")
    info = path.stat()
    if not stat.S_ISREG(info.st_mode):
        raise ValueError("Held input must be a regular file")
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns, info.st_nlink


def _digest(path: Path) -> str:
    with path.open("rb") as stream:
        return "sha256:" + hashlib.file_digest(stream, "sha256").hexdigest()


def _json(path: Path, expected: str | None = None, size: int | None = None) -> dict:
    before = _stat(path)
    if before[2] > METADATA_LIMIT or (size is not None and before[2] != size):
        raise ValueError("Accepted metadata byte bound differs")
    raw = path.read_bytes()
    if _stat(path) != before or (expected is not None and "sha256:" + hashlib.sha256(raw).hexdigest() != expected):
        raise ValueError("Accepted metadata pin changed")
    value = json.loads(raw)
    if not isinstance(value, dict):
        raise ValueError("Accepted metadata must be an object")
    return value


def _batches(paths, schema):
    for path in paths:
        with pq.ParquetFile(path) as parquet:
            if not parquet.schema_arrow.equals(schema, check_metadata=True):
                raise ValueError(f"Held schema differs: {path.name}")
            yield from parquet.iter_batches(batch_size=BATCH_ROWS, use_threads=False)


def _union(paths, schema, target, *, identities=None, dataset=None):
    # Parquet normalizes list child names. Keep the admitted physical schema,
    # including metadata, while requiring the maintained logical policy type.
    physical = pq.read_schema(paths[0])
    if not physical.equals(schema):
        raise ValueError("Held schema differs from its policy")
    def checked_batches():
        for batch in _batches(paths, physical):
            if identities is not None:
                if dataset is None:
                    raise ValueError("Identity admission requires an explicit dataset")
                policy = POLICIES[dataset]
                columns = [batch.column(batch.schema.get_field_index(key)).to_pylist() for key in policy.identity_fields]
                try:
                    identities.executemany(
                        "INSERT INTO identities VALUES (?, ?)",
                        ((dataset, json.dumps(values)) for values in zip(*columns)),
                    )
                except sqlite3.IntegrityError as error:
                    raise ValueError(f"Overlapping or duplicate U.S. Code identity: {dataset}") from error
            yield batch

    sections = dataset == "uscode_edition_sections"
    # Avoid materializing a whole extra copy when the inputs already exceed the cap.
    if sections and sum(path.stat().st_size for path in paths) > SECTION_SHARD_BYTES:
        return _stage_sections(target.with_suffix(""), physical, checked_batches())
    with BufferedParquetWriter(
        target,
        physical,
        compression="zstd",
        compression_level=12 if sections else None,
        layout=SECTION_LAYOUT if sections else None,
        max_bytes=SECTION_GROUP_BYTES if sections else ROW_GROUP_BYTES,
    ) as writer:
        for batch in checked_batches():
            writer.write_batch(batch, row_group_size=ROW_GROUP_ROWS)
    if sections and target.stat().st_size > SECTION_SHARD_BYTES:
        parts = _stage_sections(target.with_suffix(""), physical, _batches([target], physical))
        target.unlink()
        return parts
    return [target]


def _section_runs(batches):
    """Keep consecutive runs in source order even when an input batch straddles editions."""
    for batch in batches:
        start = 0
        for kind, values in groupby(batch.column("source_kind").to_pylist()):
            count = sum(1 for _ in values)
            yield kind, batch.slice(start, count)
            start += count


def _stage_sections(root: Path, schema, batches) -> list[Path]:
    """Partition by an existing column. Global part numbers preserve the order across source kinds."""
    root.mkdir()
    paths = []
    for kind, runs in groupby(_section_runs(batches), key=lambda run: run[0]):
        if kind not in {"annual", "release-point-corpus", "release-point-title"}:
            raise ValueError("Unexpected U.S. Code section source kind")
        directory = root / f"source_kind={kind}"
        directory.mkdir(exist_ok=True)
        scratch = root / "run.parquet"
        with BufferedParquetWriter(
            scratch, schema, compression="zstd", compression_level=12,
            layout=SECTION_LAYOUT, max_bytes=SECTION_GROUP_BYTES,
        ) as writer:
            for _, batch in runs:
                writer.write_batch(batch, row_group_size=ROW_GROUP_ROWS)
        staged = root / "parts"
        for part in stage_partition(scratch, staged, max_shard_bytes=SECTION_SHARD_BYTES, layout=SECTION_LAYOUT):
            paths.append(part.rename(directory / f"part-{len(paths):06d}.parquet"))
        staged.rmdir()
    return paths


def _check_ordered_union(paths, target, schema):
    """Compare bounded Arrow slices across arbitrary input/output row-group boundaries."""
    physical = pq.read_schema(paths[0])
    if not physical.equals(schema):
        raise ValueError("Held schema differs from its policy")
    expected = _batches(paths, physical)
    actual = _batches([target] if isinstance(target, Path) else target, physical)
    left, right = next(expected, None), next(actual, None)
    while left is not None and right is not None:
        count = min(left.num_rows, right.num_rows)
        if not left.slice(0, count).equals(right.slice(0, count)):
            raise ValueError("Union changed an input value or occurrence order")
        left = next(expected, None) if count == left.num_rows else left.slice(count)
        right = next(actual, None) if count == right.num_rows else right.slice(count)
    if left is not None or right is not None:
        raise ValueError("Union omitted or added input occurrences")


def _acquired_captures(acquisition: Path, originals: list[dict]) -> tuple[dict, list[dict]]:
    """The acquisition evidence's pin and, for each original, the ``acquire`` capture that downloaded it."""
    from spicy_regs.source_evidence import JOURNAL, verify_evidence

    artifact = verify_evidence(acquisition)
    if artifact.root["spec"]["family"] != FAMILY:
        raise ValueError("Acquisition evidence belongs to another family")
    events = [json.loads(line) for line in (acquisition / JOURNAL).read_text().splitlines()]
    captures = {event["sha256"]: event for event in events
                if event["event"] == "capture" and event.get("stage") == CAPTURE_STAGE and event.get("status_code") == 200}
    if missing := [source["sha256"] for source in originals if source["sha256"] not in captures]:
        raise ValueError(f"No acquire capture of the accepted original {missing[0]}")
    return artifact.pin.as_dict(), [captures[source["sha256"]] for source in originals]


def prepare_addition(
    *, prior_directory: Path, candidate_directory: Path, acquisition: Path, audit_pin: dict,
    read_snapshot: dict, expected_prior: str, output: Path,
) -> dict:
    """Append one accepted selected edition to the complete captured native family.

    ``audit_pin`` is the coordinator's exact path/bytes/sha256 for the accepted
    independent audit. Its ``evidence_sha256`` map must bind the build metadata,
    selection and all candidate subject files, under resolved paths as the audit
    states them. ``acquisition`` is the ``acquire`` run's evidence artifact
    directory. The prior may still carry the receipts of the generations before
    retirement; they are not read or carried.
    Failed working files stay readable; an existing output is never replaced.
    """
    # Resolved, as the audit keys its evidence pins; this also turns /tmp into /private/tmp before the symlink checks.
    prior_directory, candidate_directory, acquisition, output = (
        Path(p).resolve() for p in (prior_directory, candidate_directory, acquisition, output))
    if output.exists() or any(output.resolve().is_relative_to(p.resolve()) for p in (prior_directory, candidate_directory)):
        raise ValueError("Additive preparation requires a fresh separate output")
    if any(p.is_symlink() for p in (output, *output.parents)):
        raise ValueError("Output must not use symlink paths")
    publication.parse_index(json.dumps(read_snapshot).encode())
    prior = read_snapshot["families"].get(FAMILY)
    if prior is None or prior["artifactDigest"] != expected_prior:
        raise ValueError("Selected U.S. Code prior differs")
    keys = {name + ".parquet" for name in POLICIES}
    if set(prior["tables"]) != keys or set(prior.get("etlReceipts", {}).get("datasets", POLICIES)) != set(POLICIES):
        raise ValueError("Selected U.S. Code family membership differs")
    old = generations.verify_generation(prior_directory, expected_pin=ArtifactPin(prior["logicalId"], expected_prior))
    if old.root["spec"]["family"] != FAMILY or old.root["spec"]["publicationStatus"] != "complete-family":
        raise ValueError("Held prior is not the complete selected U.S. Code family")
    previous_entry = publication.generation_entry(
        old, iter_member_descriptors(old, LocalMemberSource(prior_directory)),
        inline_members=any("members" in table for table in prior["tables"].values()),
    )
    if previous_entry["tables"] != prior["tables"]:
        raise ValueError("Selected prior schema or population differs")
    audit = _json(Path(audit_pin["path"]), audit_pin["sha256"], audit_pin["bytes"])
    if audit.get("verdict") != "APPROVE" or not str(audit.get("status", "")).startswith("verified-complete-selected-"):
        raise ValueError("Candidate requires accepted complete independent audit")
    evidence_pins = audit["evidence_sha256"]
    build_path, selection_path = candidate_directory / "rebuild.json", candidate_directory / "selection.json"
    build = _json(build_path, evidence_pins[str(build_path)])
    selection = _json(selection_path, evidence_pins[str(selection_path)])
    if (build.get("status") != "source-only-built" or build["generation"] != audit["generation"]
            or set(build["outputs"]) != set(POLICIES) or build["baseline_inputs"] != []
            or {n: v["rows"] for n, v in build["outputs"].items()} != audit["rows"]):
        raise ValueError("Candidate build differs from its accepted complete audit")
    if not selection.get("sources") or _digest(selection_path) != audit["selection_sha256"]:
        raise ValueError("Accepted candidate selection differs")
    held, pins = {}, {}
    for name in POLICIES:
        previous = publication.resolve_table_member_descriptors(prior, name + ".parquet", generation_dir=prior_directory)
        # Member manifests sort by partition directory. The global part number records input order.
        previous.sort(key=lambda part: Path(part["key"]).name)
        members = [(prior_directory / part["key"], part) for part in previous]
        for part in output_members(name, build["outputs"][name]):
            path = candidate_directory / part["path"]
            if evidence_pins[str(path)] != part["sha256"]:
                raise ValueError("Candidate subject is not bound by accepted audit")
            members.append((path, part))
        held[name] = [member for member, _ in members]
        for member, expected in members:
            before = _stat(member)
            if _digest(member) != expected["sha256"] or _stat(member) != before:
                raise ValueError("Held subject differs from its selected or accepted pin")
            if "byteSize" in expected and before[2] != expected["byteSize"]:
                raise ValueError("Selected subject size differs")
            if not pq.read_schema(member).equals(POLICIES[name].subject_schema):
                raise ValueError(f"Held schema differs from its policy: {name}")
            pins[member] = before
    originals = build["inputs"]
    if [source["sha256"] for source in originals] != [source["sha256"] for source in selection["sources"]]:
        raise ValueError("Candidate build read other originals than its selection")
    acquired_pin, captures = _acquired_captures(acquisition, originals)
    output.mkdir(parents=True)
    materialized = output / "union"
    materialized.mkdir()
    files, partitioned = [], {}
    with sqlite3.connect(output / "identities.sqlite") as identities:
        identities.execute("CREATE TABLE identities (dataset TEXT, identity TEXT, PRIMARY KEY(dataset, identity))")
        for name, policy in POLICIES.items():
            target = materialized / (name + ".parquet")
            parts = _union(held[name], policy.subject_schema, target, identities=identities, dataset=name)
            _check_ordered_union(held[name], parts, policy.subject_schema)
            if parts == [target]:
                files.append(target)
            else:
                partitioned[target.name] = ["source_kind"]
                files.append(target.with_suffix(""))
    source_evidence = CaptureEvidence(output, FAMILY)
    source_evidence.read_snapshot = read_snapshot
    source_evidence.prior_input = ArtifactInput(PRIOR_ROLE, prior["logicalId"], expected_prior)
    # The accepted originals, once each, with the download record of the capture that fetched them: the retained
    # bytes must be the ones the build and the audit read.
    for source, capture in zip(originals, captures, strict=True):
        record = {key: capture.get(key) for key in (
            "requested_url", "resolved_url", "status_code", "observed_at", "content_type", "content_encoding")}
        retained = source_evidence.retain_file(
            Path(source["path"]), stage=CAPTURE_STAGE, raw_source=True, original_location=capture["requested_url"],
            source_url=capture["requested_url"], acquisition_capture_id=capture["capture_id"],
            acquisition_evidence=acquired_pin, **record)
        if retained["sha256"] != source["sha256"]:
            raise ValueError("Retained original differs from the accepted selection")
    source_evidence.event("held-native-addition", prior_generation=prior, prior_inputs=old.root["inputs"],
                          accepted_generation=build["generation"],
                          audit={k: audit_pin[k] for k in ("bytes", "sha256")},
                          selection_sha256=audit["selection_sha256"],
                          sources=[{k: v for k, v in source.items() if k != "path"} for source in selection["sources"]],
                          source_reads=len(originals), new_capture_claim=False,
                          evidence_status="Prior rows held unchanged; the addition's originals retained above.")
    adopted = {p.relative_to(materialized): (p.stat().st_dev, p.stat().st_ino) for p in materialized.rglob("*.parquet")}
    artifact = generations.build_generation(
        output / "generation", family=FAMILY, files=files, expected_keys=sorted(keys), partitioned=partitioned,
        schemas={name: described_schema(policy.subject_schema) for name, policy in POLICIES.items()},
        read_snapshot=read_snapshot, inputs=source_evidence.inputs(), owned_output_root=output,
    )
    for path, before in pins.items():
        if _stat(path) != before:
            raise ValueError("Retained input changed during additive preparation")
    for name, identity in adopted.items():
        installed = output / "generation" / name
        if (installed.stat().st_dev, installed.stat().st_ino) != identity:
            raise ValueError("Generation adoption copied a materialized member")
    source_evidence.finish()
    result = {"status": "prepared-additive-uscode-generation", "generation": str(output / "generation"),
              "artifactDigest": artifact.pin.artifact_digest, "capturedPrior": expected_prior,
              "acceptedAddition": build["generation"], "evidence": str(source_evidence.artifact_dir),
              "orderedPopulationEquality": True, "payloadCopies": 0, "sourceReads": len(originals),
              "published": False}
    (output / "prepared.json").write_text(json.dumps(result, indent=2) + "\n")
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for flag in ("prior", "candidate", "acquisition", "audit", "index", "output"):
        parser.add_argument("--" + flag, type=Path, required=True)
    parser.add_argument("--audit-sha256", required=True)
    parser.add_argument("--audit-bytes", type=int, required=True)
    parser.add_argument("--expected-prior", required=True)
    args = parser.parse_args()
    print(json.dumps(prepare_addition(prior_directory=args.prior, candidate_directory=args.candidate,
        acquisition=args.acquisition,
        audit_pin={"path": str(args.audit), "sha256": args.audit_sha256, "bytes": args.audit_bytes},
        read_snapshot=_json(args.index), expected_prior=args.expected_prior, output=args.output)))


if __name__ == "__main__":
    main()
