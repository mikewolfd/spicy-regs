"""Replay a digest-pinned private release into a USDA local publication generation."""

from __future__ import annotations

import argparse
from collections.abc import Iterator, Mapping, Sequence
from contextlib import ExitStack
from dataclasses import dataclass
from hashlib import file_digest, sha256
import json
import os
from pathlib import Path
import re
from tempfile import TemporaryDirectory
from typing import Any

from spicy_docs.sources.source_catalog import usda_reader

from spicy_regs.contract_types import described_schema
from spicy_regs.generations import build_generation
from spicy_regs.schemas.usda_wave4 import family_schemas
from spicy_regs.source_evidence import CaptureEvidence
from spicy_regs.transforms.build_usda_wave4 import CAP, CRP, PAYMENTS, cap_rows, map_578_crops, write_table
from spicy_regs.usda_wave4_tables import FAMILY_TABLES

MAX_MANIFEST = 2 * 1024**2
MAX_FILE = 512 * 1024**2


@dataclass(frozen=True)
class Input:
    path: Path
    url: str
    sha256: str
    options: Mapping[str, Any]


def _digest(items: Sequence[Input]) -> str:
    # Include the private replay recipe without publishing the recipe or the input filenames.
    pins = sorted(json.dumps([i.url, i.sha256, i.options], sort_keys=True, separators=(",", ":")) for i in items)
    return sha256("\n".join(pins).encode()).hexdigest()


def _read(reader, table: str, items: Sequence[Input]) -> Iterator[dict[str, Any]]:
    if table == PAYMENTS:
        yield from reader.iter_payment_release((item.path, item.options) for item in items)
        return
    if table == "usda_ams_lmr":
        if any(item.options for item in items):
            raise ValueError("LMR requires unmodified response files without options")
        yield from reader.iter_lmr_release(item.path for item in items)
        return
    parse = getattr(reader, "iter_" + table.removeprefix("usda_"))
    for item in items:
        options = dict(item.options)
        if table in {"usda_fas_esr", "usda_fas_gats"}:
            options["source_url"] = item.url
        if table == "usda_fsa_578":
            # The publisher's crop label is not an insurance identifier.
            crosswalk = options.pop("commodity_crosswalk", [])
            records = map_578_crops(parse(item.path, **options), crosswalk)
        else:
            records = iter(parse(item.path, **options))
        first = next(records, None)
        if first is None:
            raise ValueError(f"Empty {table} extract cannot refresh a complete release")
        yield first
        yield from records


def _check_file(item: Input) -> None:
    if item.path.is_symlink() or not item.path.is_file() or not 0 < item.path.stat().st_size <= MAX_FILE:
        raise ValueError("Expected a bounded regular input file")
    with item.path.open("rb") as stream:
        if file_digest(stream, "sha256").hexdigest() != item.sha256:
            raise ValueError("Input digest differs from manifest")


def build(
    *,
    family: str,
    sources: Mapping[str, Sequence[Input]],
    output_dir: Path,
    archive_root: Path | None = None,
):
    """Require every input table and retain original hashes before releasing any generation."""
    reader = usda_reader(family)
    schemas = family_schemas(family)
    if set(sources) != set(schemas) - {CAP} or not all(sources.values()):
        raise ValueError("Manifest must supply all and only the source tables in the selected family")
    if (output_dir / "generation").exists():
        raise ValueError("Use a fresh output directory")
    for table, items in sources.items():
        sheets = set()
        for item in items:
            workbook = item.options.get("format") == "xlsx" or table.startswith("usda_nrcs_")
            selector = (item.sha256, item.options.get("sheet", 0) if workbook else 0)
            if selector in sheets:
                raise ValueError("Repeated input within one table")
            sheets.add(selector)
            reader.validate_source_url(item.url)
            _check_file(item)

    evidence = CaptureEvidence(output_dir, family, archive_root=archive_root, policy="hash_only")
    tables = []
    try:
        for table, items in sorted(sources.items()):
            for item in items:
                retained = evidence.retain_file(
                    item.path,
                    stage=table.replace("_", "-"),
                    raw_source=True,
                    source_url=item.url,
                    original_location=item.url,
                )
                if retained["sha256"].removeprefix("sha256:") != item.sha256:
                    raise ValueError("Source changed during evidence retention")
            digest = _digest(items)
            path = write_table(table, _read(reader, table, items), digest, output_dir)
            tables.append(path)
            if table == CRP:
                tables.append(write_table(CAP, cap_rows(path), digest, output_dir))
            # Readers operate on local files. Detect replacement between capture and parsing.
            for item in items:
                _check_file(item)
        artifact = build_generation(
            output_dir / "generation",
            family=family,
            files=tuple(sorted(tables)),
            expected_keys=tuple(f"{name}.parquet" for name in sorted(schemas)),
            schemas={name: described_schema(schema) for name, schema in schemas.items()},
            inputs=evidence.inputs(),
            owned_output_root=output_dir,
        )
    except BaseException as exc:
        evidence.finish(exc)
        raise
    evidence.finish()
    return artifact, evidence.artifact_dir


def read_manifest(path: Path, family: str) -> dict[str, list[Input]]:
    """Accept simple local basenames only. URLs are evidence, never arbitrary fetch targets."""
    from spicy_docs.sources._usda_wave4 import json_payload

    if path.is_symlink() or not path.is_file():
        raise ValueError("Expected a regular local USDA manifest")
    doc = json_payload(path, max_bytes=MAX_MANIFEST)
    if not isinstance(doc, dict) or doc.get("family") != family or not isinstance(doc.get("files"), list):
        raise ValueError("Expected a USDA release manifest for the selected family")
    reader = usda_reader(family)
    sources: dict[str, list[Input]] = {}
    names: dict[str, tuple[str, str]] = {}
    for blob in doc["files"]:
        if not isinstance(blob, dict) or not all(
            isinstance(blob.get(field), str) for field in ("name", "url", "table", "sha256")
        ):
            raise ValueError("Incomplete USDA input descriptor")
        name = blob["name"]
        if (
            blob["table"] not in FAMILY_TABLES[family]
            or blob["table"] == CAP
            or not re.fullmatch("[A-Za-z0-9][A-Za-z0-9_.-]{0,149}", name)
            or name == path.name
            or not re.fullmatch("[0-9a-f]{64}", blob["sha256"])
            or not isinstance(blob.get("options", {}), dict)
        ):
            raise ValueError("Unsafe or repeated USDA input descriptor")
        reference = (blob["url"], blob["sha256"])
        if names.setdefault(name, reference) != reference:
            raise ValueError("Conflicting source for retained file")
        sources.setdefault(blob["table"], []).append(
            Input(
                path.parent / name,
                reader.validate_source_url(blob["url"]),
                blob["sha256"],
                blob.get("options", {}),
            )
        )
    return sources


def fetch_retained(family: str, directory: Path, release: str) -> Path:
    """Pull a private, versioned snapshot. Public endpoints are never retried through another route."""
    import boto3

    if family not in FAMILY_TABLES or not re.fullmatch("[a-z0-9][a-z0-9_-]{0,63}", release):
        raise ValueError("Invalid release name")
    directory.mkdir(mode=0o700, parents=True, exist_ok=False)
    client = boto3.client(
        "s3",
        endpoint_url=os.environ["R2_ENDPOINT"],
        region_name="auto",
        aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"],
    )

    def download(path: Path, limit: int) -> None:
        key = f"usda-wave4/{family}/{release}/{path.name}"
        result = client.get_object(Bucket=os.environ["R2_RAW_BUCKET"], Key=key)
        with result["Body"] as body, path.open("xb") as out:
            if not 0 < result["ContentLength"] <= limit:
                raise ValueError("Invalid release input size")
            while block := body.read(65536):
                if out.tell() + len(block) > limit:
                    raise ValueError("Oversize release input")
                out.write(block)
            if out.tell() != result["ContentLength"]:
                raise ValueError("Truncated release input")

    manifest = directory / "manifest.json"
    download(manifest, MAX_MANIFEST)
    for items in read_manifest(manifest, family).values():
        for item in items:
            if not item.path.exists():
                download(item.path, MAX_FILE)
            _check_file(item)
    return manifest


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--family", required=True, choices=sorted(FAMILY_TABLES))
    parser.add_argument("--output-dir", type=Path, required=True)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--manifest", type=Path)
    source.add_argument("--private-release")
    args = parser.parse_args(argv)
    with ExitStack() as stack:
        manifest = args.manifest
        if manifest is None:
            # Keep the private R2 copy outside the output tree and unlink it
            # on both success and failure. Local releases stay caller-owned.
            scratch = Path(stack.enter_context(TemporaryDirectory()))
            manifest = fetch_retained(args.family, scratch / "inputs", args.private_release)
        artifact, journal = build(
            family=args.family,
            sources=read_manifest(manifest, args.family),
            output_dir=args.output_dir,
        )
    print(json.dumps({"sourceEvidence": str(journal), "artifactDigest": artifact.pin.artifact_digest}))


if __name__ == "__main__":
    main()
