"""Replay one complete labor family from a pinned private input manifest."""

from __future__ import annotations

import argparse
from contextlib import contextmanager
from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import re
from tempfile import TemporaryDirectory
from urllib.parse import urlsplit

from spicy_docs.sources._dol import read_bounded, validate_url
from spicy_docs.sources.source_catalog import labor_reader

from spicy_regs.contract_types import described_schema
from spicy_regs.dol_tables import FAMILY_TABLES
from spicy_regs.generations import build_generation
from spicy_regs.source_evidence import CaptureEvidence
from spicy_regs.transforms.build_dol import build_dol
from spicy_regs.transforms.dol_schemas import schemas_for

_REFERENCE = {"dol_legal_status_overlay", "dol_osha_state_plans", "dol_osha_farm_rider"}
_OPTIONS = {
    "member",
    "encoding",
    "delimiter",
    "sheet",
    "header_row",
    "fiscal_year",
    "program",
    "format",
    "year",
    "as_of",
    "form",
    "file_number",
    "registry_status",
}
_MANIFEST_MAX = 4 * 1024**2


@dataclass(frozen=True)
class Input:
    table: str
    file: str
    source_url: str
    sha256: str
    options: dict


def _relative(name):
    if (
        not isinstance(name, str)
        or not re.fullmatch(r"[a-zA-Z0-9_./ -]+", name)
        or any(part in {"", ".", ".."} for part in name.split("/"))
    ):
        raise ValueError("expected a relative private object key")
    return name


def parse_manifest(payload, family):
    """Validate all selections before any object is opened or entered in a public receipt."""
    doc = json.loads(payload)
    if doc.get("family") != family or not isinstance(doc.get("inputs"), list) or not doc["inputs"]:
        raise ValueError("expected matching family and nonempty retained input list")
    entries = []
    selections = {}
    for record in doc["inputs"]:
        if not isinstance(record, dict) or not {"table", "file", "source_url", "sha256"} <= record.keys():
            raise ValueError("missing required labor input fields")
        if record.keys() - {"table", "file", "source_url", "sha256", "options"}:
            raise ValueError("unexpected labor input field")
        item = Input(
            table=record["table"],
            file=record["file"],
            source_url=record["source_url"],
            sha256=record["sha256"],
            options=record.get("options", {}),
        )
        if item.table not in FAMILY_TABLES[family] or item.table == "nlrb_cases":
            raise ValueError("unrecognized labor input table")
        _relative(item.file)
        host = urlsplit(validate_url(item.source_url)).hostname
        if item.table.startswith("nlrb_") != (host in {"nlrb.gov", "www.nlrb.gov", "apps.nlrb.gov"}):
            raise ValueError("labor publisher and table disagree")
        if not re.fullmatch(r"sha256:[0-9a-f]{64}", item.sha256):
            raise ValueError("a pinned SHA-256 is required for each input")
        if not isinstance(item.options, dict) or item.options.keys() - _OPTIONS:
            raise ValueError("unexpected labor reader option")
        if item.table == "dol_whd_enforcement" and "as_of" not in item.options:
            raise ValueError("pin the WHISARD observation date")
        if item.table.startswith("dol_oflc_"):
            program = item.options.get("program")
            if (
                not program
                or "fiscal_year" not in item.options
                or item.table not in {"dol_oflc_" + program, "dol_oflc_worksites"}
            ):
                raise ValueError("pin the OFLC program and fiscal year")
        # An archive can legitimately contain multiple program files. A selection
        # cannot be relabelled as another year, program, filer or registry status.
        member = item.options.get("member")
        sheet = item.options.get("sheet", 0)
        if (member is not None and not isinstance(member, str)) or type(sheet) not in (str, int):
            raise ValueError("invalid labor archive selection")
        section = None
        if item.table == "dol_whd_debarments" and item.options.get("format") == "pdf":
            # The joint PDF has independently labelled H-2A and H-2B sections.
            section = str(item.options.get("program", "")).lower().replace("-", "") or None
        prior = selections.setdefault(item.sha256, [])
        for prior_member, prior_sheet, prior_section, prior_table in prior:
            # Source ordinals restart in a selected member. Stream all chunks
            # together for lists whose identity depends on a private ordinal.
            if prior_table == item.table and item.table in {"dol_oflc_worksites", "dol_whd_debarments"}:
                if {prior_section, section} == {"h2a", "h2b"}:
                    continue
                raise ValueError("overlapping selections of a retained labor input")
            if member and prior_member and member != prior_member:
                continue
            if type(sheet) is type(prior_sheet) and sheet != prior_sheet:
                continue
            raise ValueError("overlapping selections of a retained labor input")
        prior.append((member, sheet, section, item.table))
        entries.append(item)
    required = set(FAMILY_TABLES[family]) - _REFERENCE - {"nlrb_cases"}
    if not required <= {item.table for item in entries}:
        raise ValueError("incomplete labor input manifest")
    return entries


def _reader_name(table):
    return (
        table.removeprefix("dol_")
        .removeprefix("osha_")
        .removeprefix("whd_")
        .removeprefix("olms_")
        .removeprefix("nlrb_")
    )


def _rows(family, retained, store, scratch):
    """Reopen by digest after custody. A mutable landing file cannot replace the pinned bytes."""
    reader = labor_reader(family)
    if family == "dol-oflc-labor":

        def stream(addendum):
            for item in retained:
                if (item.table == "dol_oflc_worksites") == addendum:
                    with store.open(item.sha256) as source:
                        yield from reader.iter_disclosures(
                            source, addendum=addendum, source_sha256=item.sha256, scratch_dir=scratch, **item.options
                        )

        for kind, row in reader.iter_reconciled(stream(False), stream(True), scratch_dir=scratch):
            yield ("dol_oflc_" + row["program"] if kind == "case" else "dol_oflc_worksites"), row
        return

    for table in sorted(set(FAMILY_TABLES[family]) & _REFERENCE):
        # The small versioned references are code inputs. Additional dated events may also
        # be supplied from retained extracts. Give each built-in series a reproducible digest.
        records = list(getattr(reader, "iter_" + _reader_name(table))())
        raw = json.dumps(records, sort_keys=True, separators=(",", ":")).encode()
        digest = "sha256:" + hashlib.sha256(raw).hexdigest()
        for number, row in enumerate(records, 1):
            yield table, {**row, "source_sha256": digest, "source_row": number}

    for item in retained:
        parse = getattr(reader, "iter_" + _reader_name(item.table))
        with store.open(item.sha256) as source:
            count = 0
            for count, row in enumerate(parse(source, **item.options), 1):
                yield item.table, {**row, "source_sha256": item.sha256, "source_row": count}
            if not count:
                raise ValueError("retained labor input produced no selected records")


def _public_locator(entry):
    # Paths to party-specific case exports and filer histories can name a
    # worker. Keep the exact locator in the pinned private recipe only.
    from spicy_docs.sources import dol_olms_nlrb as relations

    if entry.table.startswith("dol_olms_"):
        return relations.OLMS_URL
    if entry.table.startswith("nlrb_"):
        if entry.source_url.partition("?")[0] in {relations.MEMOS_URL, relations.ELECTIONS_URL}:
            return entry.source_url
        return relations.CASES_URL
    return entry.source_url


@contextmanager
def _local_file(root, name):
    path = (root / name).resolve(strict=True)
    if not path.is_relative_to(root) or not path.is_file():
        raise ValueError("labor input must stay inside the private manifest directory")
    yield path


def build(*, family: str, manifest: Path, output_dir: Path, archive_root=None, open_file=None):
    """Seal a generation only after all digests, source selections and Parquet layouts pass."""
    if (output_dir / "generation").exists():
        raise ValueError("select a fresh labor generation directory")
    payload = read_bounded(manifest, max_bytes=_MANIFEST_MAX)
    entries = parse_manifest(payload, family)
    evidence = CaptureEvidence(
        output_dir,
        family,
        archive_root=archive_root or Path(os.environ.get("SPICYGOV_RAW_ROOT", output_dir / "private")),
        policy="hash_only",
    )
    try:
        # Include the recipe itself in private custody. Never write private object keys to public metadata.
        with TemporaryDirectory(dir=output_dir) as tmp:
            recipe = Path(tmp) / "recipe.json"
            recipe.write_bytes(payload)
            evidence.retain_file(recipe, stage="labor-recipe", raw_source=True, original_location="recipe.json")
            for entry in entries:
                source = open_file(entry) if open_file else _local_file(manifest.parent.resolve(), entry.file)
                with source as path:
                    result = evidence.retain_file(
                        path,
                        stage=entry.table,
                        raw_source=True,
                        original_location=_public_locator(entry),
                        source_url=_public_locator(entry),
                    )
                if result["sha256"] != entry.sha256:
                    raise ValueError("retained labor input digest mismatch")
            files = build_dol(family, _rows(family, entries, evidence.store, tmp), output_dir)
        schemas = schemas_for(family)
        artifact = build_generation(
            output_dir / "generation",
            family=family,
            files=files,
            owned_output_root=output_dir,
            expected_keys=tuple(f"{name}.parquet" for name in sorted(schemas)),
            schemas={name: described_schema(schema) for name, schema in schemas.items()},
            inputs=evidence.inputs(),
        )
    except BaseException as error:
        evidence.finish(error)
        raise
    evidence.finish()
    return artifact, evidence.artifact_dir


def _from_private_storage(family, key, output_dir, *, archive_root):
    import boto3

    client = boto3.client(
        "s3",
        endpoint_url=os.environ["R2_ENDPOINT"],
        region_name="auto",
        aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"],
    )
    bucket = os.environ["R2_RAW_BUCKET"]
    parent = Path(_relative(key)).parent
    output_dir.mkdir(exist_ok=True, parents=True)
    with TemporaryDirectory(dir=output_dir) as tmp:
        manifest = Path(tmp) / "recipe.json"
        response = client.get_object(Bucket=bucket, Key=key)
        with response["Body"] as body:
            manifest.write_bytes(read_bounded(body, max_bytes=_MANIFEST_MAX))

        @contextmanager
        def retained(entry):
            with TemporaryDirectory(dir=tmp) as landing:
                path = Path(landing) / "source"
                client.download_file(bucket, (parent / entry.file).as_posix(), str(path))
                yield path

        return build(
            family=family, manifest=manifest, output_dir=output_dir, open_file=retained, archive_root=archive_root
        )


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--family", choices=sorted(FAMILY_TABLES), required=True)
    location = parser.add_mutually_exclusive_group(required=True)
    location.add_argument("--manifest", type=Path)
    location.add_argument("--private-key")
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--shared-raw", action="store_true", help="Use the publisher's shared archive for admission")
    args = parser.parse_args(argv)
    archive_root = None
    if args.shared_raw:
        from spicy_docs.storage.raw_archive import default_raw_archive_root

        if os.environ.get("SPICYGOV_RAW_ROOT"):
            parser.error("unset SPICYGOV_RAW_ROOT before selecting the shared labor archive")
        archive_root = default_raw_archive_root()
    if args.private_key:
        artifact, evidence = _from_private_storage(
            args.family, args.private_key, args.output_dir, archive_root=archive_root
        )
    else:
        artifact, evidence = build(
            family=args.family, manifest=args.manifest, output_dir=args.output_dir, archive_root=archive_root
        )
    print(json.dumps({"sourceEvidence": str(evidence), "artifactDigest": artifact.pin.artifact_digest}))


if __name__ == "__main__":
    main()
