"""Discover USAspending downloads or replay pinned full archives without mixing monthly revisions."""

from __future__ import annotations

import argparse
import json
import shutil
from collections import Counter
from collections.abc import Callable, Iterable
from contextlib import contextmanager, nullcontext
from dataclasses import asdict, dataclass
from functools import partial
from itertools import groupby
from operator import itemgetter
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

import httpx
import pyarrow.parquet as pq
from spicy_docs.sources.usaspending import (
    MONTHLY_AWARD_TYPES,
    MONTHLY_FILES_MAX_BYTES,
    monthly_files_request,
    validate_monthly_files_capture,
)
from spicy_docs.sources.usaspending_awards import MAX_ARCHIVE_BYTES, digest
from spicy_docs.sources.usaspending_bulk import (
    AgencyDirectory,
    ArchiveDescriptor,
    AwardAgency,
    MonthlyPlan,
    SubawardJob,
    UsaspendingBulkReader,
    subaward_download_request,
)
from spicy_docs.transport.captured import CapturedBodyResponse

from spicy_regs.contract_types import described_schema
from spicy_regs.enclave_sidecar import EnclaveParquetWriter, validate_enclave_dir
from spicy_regs.generations import build_generation
from spicy_regs.source_evidence import CaptureEvidence
from spicy_regs.transforms.build_usaspending_awards import (
    DEFAULT_MAX_PART_BYTES,
    ENCLAVE_FILENAME,
    ENCLAVE_SCHEMA,
    MEMBERS,
    MIN_FISCAL_YEAR,
    SCHEMAS,
    SUBAWARDS,
    TRANSACTIONS,
    ArchiveStream,
    build_tables,
    build_year,
    is_all_agency,
    max_fiscal_year,
)

FAMILY = "usaspending-awards"
DATASET = "declared:usaspending-award-downloads"
SELECTION = "usaspending-full-transactions/1"
CUSTOM = "usaspending-custom-subawards/1"
DEFAULT_YEARS = tuple(range(2021, 2027))
#: Minimum free disk space (60 GiB) enforced on CLI multi-agency builds before staging/DuckDB spill.
MIN_BUILD_FREE_BYTES = 60 * 1024**3


@dataclass(frozen=True)
class Inventory:
    agency: AwardAgency
    fiscal_year: int
    award_family: str
    plan: MonthlyPlan

    def manifest(self):
        result = {
            "agency": asdict(self.agency),
            "fiscal_year": self.fiscal_year,
            "award_family": self.award_family,
            "status": self.plan.status,
            "inventory_sha256": self.plan.capture.sha256,
            "archives": [asdict(item) for item in self.plan.archives],
        }
        if self.award_family.startswith("sub_") and not any(a.full_or_delta == "full" for a in self.plan.archives):
            # A separate, potentially expensive job. Discovery never submits one.
            url, body = subaward_download_request(
                fiscal_year=self.fiscal_year,
                award_type=self.award_family,
                agency=None if is_all_agency(self.agency.toptier_code) else self.agency,
            )
            result["custom_export_request"] = {"url": url, "body": body}
        return result


def discover(
    reader, *, agency_codes=None, fiscal_years=DEFAULT_YEARS, award_families=MONTHLY_AWARD_TYPES, evidence=None
):
    """Walk the directory once. Preserve requested-empty cells and the literal all-year scope of deltas."""
    years, families = tuple(fiscal_years), tuple(award_families)
    upper = max_fiscal_year()
    # Note: vendored spicy_docs.sources.usaspending_bulk._check_year currently still enforces 2017..2026;
    # callers hitting a real UsaspendingBulkReader for FY2008-FY2016 or FY2027+ require a spicy-docs bump.
    if not years or any(type(y) is not int or not MIN_FISCAL_YEAR <= y <= upper for y in years):
        raise ValueError(f"Select fiscal years from {MIN_FISCAL_YEAR} through {upper}")
    if not families or not set(families) <= set(MONTHLY_AWARD_TYPES):
        raise ValueError("Select a supported USAspending award family")
    requested = None if agency_codes is None else tuple(agency_codes)
    if requested is not None and any(is_all_agency(c) for c in requested):
        if len(requested) != 1:
            raise ValueError("Select either 'all' alone or distinct top-tier agency codes")
        all_agency = AwardAgency("All", 0, "All")
        for year in years:
            for family in families:
                plan = reader.discover(agency="all", fiscal_year=year, award_type=family)
                if evidence is not None:
                    evidence.capture(plan.capture, stage="usaspending-inventory", dataset_id=DATASET)
                yield Inventory(all_agency, year, family, plan)
        return
    directory = reader.agencies()
    if evidence is not None:
        evidence.capture(directory.capture, stage="usaspending-agencies", dataset_id=DATASET)
    agencies = directory.agencies if requested is None else tuple(directory.by_code(c) for c in requested)
    if not agencies or any(len(set(group)) != len(group) for group in (agencies, years, families)):
        raise ValueError("Select nonempty, distinct agencies, years and families")
    for agency in agencies:
        for year in years:
            for family in families:
                plan = reader.discover(agency=agency, fiscal_year=year, award_type=family)
                if evidence is not None:
                    evidence.capture(plan.capture, stage="usaspending-inventory", dataset_id=DATASET)
                yield Inventory(agency, year, family, plan)


def probe_and_hash(reader, archive):
    """Check one explicit selection without a file sink. The wheel retries a rejected Range as a plain GET."""
    probe = reader.probe(archive, try_range=True)
    receipt = reader.acquire(archive, policy="hash_only")
    return {"policy": "hash_only", "probe": asdict(probe), "receipt": asdict(receipt)}


def _read(store, pin, limit):
    """Only small POST requests and JSON responses may be materialized."""
    if type(pin["bytes"]) is not int or not 0 <= pin["bytes"] <= limit:
        raise ValueError("Retained USAspending input exceeds its byte budget")
    with store.open(pin["sha256"]) as stream:
        body = stream.read(limit + 1)
    if len(body) != pin["bytes"] or digest(body) != pin["sha256"]:
        raise ValueError("Retained USAspending input differs from its selected bytes")
    return body


def _metadata(inventory):
    request = inventory.request_body
    return {
        **{k: v for k, v in asdict(inventory).items() if k not in {"body", "_digest", "request_body"}},
        "sha256": inventory.sha256,
        "bytes": inventory.byte_size,
        "request": json.loads(request) if request else None,
        "request_body": {"sha256": digest(request), "bytes": len(request)} if request else None,
    }


def _restore(store, metadata):
    request = metadata["request_body"]
    return CapturedBodyResponse(
        **{
            key: metadata[key]
            for key in (
                "requested_url",
                "resolved_url",
                "status_code",
                "content_type",
                "observed_at",
                "content_encoding",
                "method",
            )
        },
        body=_read(store, metadata, MONTHLY_FILES_MAX_BYTES),
        request_body=_read(store, request, 4096) if request else None,
    )


def _retain_zip(evidence, archive, transport):
    # Only explicit retention tees the GET into central raw storage. The reader itself never creates a copy.
    observed = evidence.transport(transport, stage="usaspending-full-archive", max_bytes=MAX_ARCHIVE_BYTES)
    with UsaspendingBulkReader(transport=observed) as reader:
        receipt = reader.acquire(archive, policy="hash_only")
    return {"sha256": receipt.sha256, "bytes": receipt.byte_size}


def capture(
    evidence,
    *,
    agency_id,
    agency_code,
    fiscal_year,
    award_family,
    file_name,
    transport=None,
    min_free_bytes: int | None = None,
    disk_usage: Callable[[Path], Any] | None = None,
):
    """Retain one reviewed full ZIP directly in the raw store. No automatic choice among revisions."""
    all_selected = agency_id == "all"
    if all_selected != is_all_agency(agency_code):
        raise ValueError("All-agency ID and agency code must agree")
    effective_min_free = MIN_BUILD_FREE_BYTES if (min_free_bytes is None and transport is None) else min_free_bytes
    if effective_min_free is not None:
        require_free_disk_headroom(evidence.store.root, min_free_bytes=effective_min_free, disk_usage=disk_usage)
    descriptor_code = "All" if all_selected else agency_code
    canonical_code = "all" if all_selected else agency_code
    observed = evidence.transport(transport, stage="usaspending-inventory", max_bytes=MONTHLY_FILES_MAX_BYTES)
    with UsaspendingBulkReader(transport=observed) as reader:
        plan = reader.discover(agency=agency_id, fiscal_year=fiscal_year, award_type=award_family)
    descriptor = next((a for a in plan.archives if a.file_name == file_name), None)
    if descriptor is None or descriptor.full_or_delta != "full" or descriptor.agency_code != descriptor_code:
        raise ValueError("Select the exact agency and fiscal-year full archive offered by the inventory")
    item = next(row for row in json.loads(plan.capture.body)["monthly_files"] if row["file_name"] == file_name)
    selection: dict[str, Any] = {
        "schema": SELECTION,
        "snapshot_kind": "full",
        "agency_id": agency_id,
        "agency_code": canonical_code,
        "fiscal_year": fiscal_year,
        "award_family": award_family,
        "archive": {**item, **_retain_zip(evidence, descriptor, transport)},
        "inventory": _metadata(plan.capture),
    }
    evidence.event("usaspending-selection", selection=selection)
    return selection


class _Replay(httpx.BaseTransport):
    """Revalidate a custom export with the installed reader, using only its three pinned JSON responses."""

    def __init__(self, captures):
        self.captures = iter(captures)

    def handle_request(self, request):
        saved = next(self.captures)
        if (
            saved.method != request.method
            or saved.requested_url != str(request.url)
            or saved.resolved_url != saved.requested_url
            or (saved.request_body or b"") != request.read()
            or saved.content_encoding != "identity"
            or not saved.observed_at
        ):
            raise ValueError("Retained custom export request differs from the selected population")
        return httpx.Response(
            saved.status_code, headers={"Content-Type": saved.content_type}, stream=httpx.ByteStream(saved.body)
        )


def _custom_item(selection, captures):
    # Reuse the owner's checks of the processed agency, date filters, award type and final download URL.
    with UsaspendingBulkReader(transport=_Replay(captures)) as reader:
        agency = reader.agencies().by_code(selection["agency_code"])
        if agency.toptier_agency_id != selection["agency_id"]:
            raise ValueError("Custom export agency differs from its retained directory")
        job = reader.request_subawards(
            agency=agency, fiscal_year=selection["fiscal_year"], award_type=selection["award_family"]
        )
        finished = reader.check_subawards(job)
    return {"file_name": finished.file_name, "url": finished.url, "updated_date": captures[-1].observed_at}


def capture_subawards(
    evidence,
    *,
    directory: AgencyDirectory,
    agency_code: str,
    job: SubawardJob,
    transport=None,
    min_free_bytes: int | None = None,
    disk_usage: Callable[[Path], Any] | None = None,
):
    """Retain a finished agency-specific custom export. The caller owns submission and polling."""
    if job.status != "finished" or job.last_check is None:
        raise ValueError("Custom subaward job has not finished")
    effective_min_free = MIN_BUILD_FREE_BYTES if (min_free_bytes is None and transport is None) else min_free_bytes
    if effective_min_free is not None:
        require_free_disk_headroom(evidence.store.root, min_free_bytes=effective_min_free, disk_usage=disk_usage)
    captures = (directory.capture, job.submission, job.last_check)
    selection: dict[str, Any] = {
        "schema": CUSTOM,
        "snapshot_kind": "full",
        "agency_id": directory.by_code(agency_code).toptier_agency_id,
        "agency_code": agency_code,
        "fiscal_year": job.fiscal_year,
        "award_family": job.award_type,
        "custom_export": [_metadata(c) for c in captures],
    }
    item = _custom_item(selection, captures)
    if item["url"] != job.url:
        raise ValueError("Custom subaward job changed its download URL")
    for capture in captures:
        evidence.capture(capture, stage="usaspending-custom-export", dataset_id=DATASET)
    selection["archive"] = {**item, **_retain_zip(evidence, job, transport)}
    evidence.event("usaspending-selection", selection=selection)
    return selection


def _monthly_capture(selection, store):
    pin, inv = selection["archive"], selection["inventory"]
    all_selected = selection["agency_id"] == "all"
    if all_selected != is_all_agency(selection["agency_code"]):
        raise ValueError("All-agency ID and agency code must agree")
    _, expected = monthly_files_request(
        agency=selection["agency_id"], fiscal_year=selection["fiscal_year"], type=selection["award_family"]
    )
    if inv["request"] != expected:
        raise ValueError("Retained inventory request differs from the selected population")
    capture = _restore(store, inv)
    inventory = validate_monthly_files_capture(capture, expected)
    if {k: v for k, v in pin.items() if k not in {"sha256", "bytes"}} not in inventory["monthly_files"]:
        raise ValueError("Selected archive is not the exact fiscal-year inventory item")
    ArchiveDescriptor(
        pin["file_name"],
        pin["url"],
        pin["fiscal_year"],
        selection["agency_id"],
        pin["type"],
        "full",
        pin["updated_date"],
        selection["fiscal_year"],
        "All" if all_selected else selection["agency_code"],
        capture.sha256,
    )
    return capture


def selected_archive(selection, store):
    """Renew the source request, offered link, agency, family, year and retained size before streaming."""
    if selection["snapshot_kind"] != "full":
        raise ValueError("Expected a full USAspending selection")
    pin = selection["archive"]
    if selection["schema"] == CUSTOM:
        if len(selection["custom_export"]) != 3:
            raise ValueError("Expected a directory, submission and final status")
        captures = tuple(_restore(store, m) for m in selection["custom_export"])
        if _custom_item(selection, captures) != {
            key: value for key, value in pin.items() if key not in {"sha256", "bytes"}
        }:
            raise ValueError("Selected archive differs from the finished custom export")
    elif selection["schema"] == SELECTION:
        captures = (_monthly_capture(selection, store),)
    else:
        raise ValueError("Unknown USAspending selection schema")
    if type(pin["bytes"]) is not int or not 0 < pin["bytes"] <= MAX_ARCHIVE_BYTES:
        raise ValueError("Invalid retained ZIP size")
    blob = store.describe_blob(pin["sha256"], pin["bytes"], verify=False)
    if blob["encoding"] != "raw":
        raise ValueError("Select an unwrapped seekable original ZIP")
    return captures, store.root / blob["object"]


@contextmanager
def _open_archive(selection, *, evidence, expected, used):
    captures, original = selected_archive(selection, evidence.store)
    pin = selection["archive"]
    for capture in captures:
        evidence.capture(capture, stage="usaspending-retained-inventory", dataset_id=DATASET)
    evidence.event("usaspending-selection", selection=selection)
    with evidence.store.open(pin["sha256"]) as stream:
        archive = ArchiveStream(stream, pin["sha256"], selection["award_family"])
        yield archive
    if not archive.complete:
        raise ValueError("Full cohort build must exhaust each selected archive")
    detail = SUBAWARDS if archive.award_family.startswith("sub_") else TRANSACTIONS
    expected[detail] += archive.rows
    expected[MEMBERS] += archive.members
    # The parser verified the retained object twice. Journal its pin without embedding the ZIP in evidence.
    bulk = evidence.for_bulk_archive(
        DATASET, policy="hash_only", parser_version=SELECTION, policy_decision_id="usaspending-retained-zip"
    )
    retained = bulk.retain_file(
        original, stage="usaspending-retained-full-archive", raw_source=True, source_url=pin["url"]
    )
    if (retained["sha256"], retained["byte_size"]) != (pin["sha256"], pin["bytes"]):
        raise ValueError("Retained ZIP changed after parsing")
    used.append({"location": pin["url"], "sha256": pin["sha256"], "bytes": pin["bytes"], "asset_kind": "zip"})
    used.extend(
        {"location": c.requested_url, "sha256": c.sha256, "bytes": c.byte_size, "asset_kind": "json"} for c in captures
    )


def _scope(selection):
    return {
        "awarding_agency_database_id": selection["agency_id"],
        "awarding_agency_code": "all" if is_all_agency(selection["agency_code"]) else selection["agency_code"],
        "fiscal_year": selection["fiscal_year"],
        "award_family": selection["award_family"],
        "geographic_filter": None,
        "archive_sha256": selection["archive"]["sha256"],
        "archive_version": selection["archive"]["updated_date"],
    }


def _cohort(selections):
    if not selections:
        raise ValueError("Select at least one full archive")
    seen, codes, ids = set(), {}, {}
    by_year_family: dict[tuple[int, str], set[str]] = {}
    for selected in selections:
        code, agency_id = selected["agency_code"], selected["agency_id"]
        norm_code = "all" if is_all_agency(code) else code
        if (agency_id == "all") != (norm_code == "all"):
            raise ValueError("All-agency ID and agency code must agree")
        key = (selected["fiscal_year"], norm_code, selected["award_family"])
        if key in seen:
            raise ValueError("Repeated agency/year/family. Select only one full revision")
        if norm_code != "all" and (
            codes.setdefault(norm_code, agency_id) != agency_id or ids.setdefault(agency_id, norm_code) != norm_code
        ):
            raise ValueError("Select distinct top-tier agencies by directory ID and agency code")
        group = by_year_family.setdefault((selected["fiscal_year"], selected["award_family"]), set())
        group.add(norm_code)
        if "all" in group and len(group) > 1:
            raise ValueError(
                "Cannot mix an all-agency archive with a specific agency archive for the same fiscal year and award family"
            )
        seen.add(key)
    return sorted(
        selections,
        key=lambda s: (
            s["fiscal_year"],
            "all" if is_all_agency(s["agency_code"]) else s["agency_code"],
            s["award_family"],
        ),
    )


def _build_cohort(
    selections,
    root,
    evidence,
    *,
    split,
    enclave_writer: EnclaveParquetWriter | None = None,
    max_part_bytes: int = DEFAULT_MAX_PART_BYTES,
):
    counts, used = Counter(), []
    scopes = [_scope(item) for item in selections]
    scope: dict[str, Any] = {"archives": scopes} if split else scopes[0].copy()
    scope.update(id=f"{FAMILY}:full:{digest(json.dumps(scopes, sort_keys=True).encode())}", finite=True)
    for year, group in groupby(selections, itemgetter("fiscal_year")):
        selected = list(group)
        expected = Counter()
        open_archive = partial(_open_archive, evidence=evidence, expected=expected, used=used)
        year_root = root / f"_year_{year}"
        if split:
            tables = build_year(
                selected,
                year_root,
                open_archive=open_archive,
                enclave_writer=enclave_writer,
                sharded=True,
                max_part_bytes=max_part_bytes,
            )
        else:
            with open_archive(selected[0]) as archive:
                if enclave_writer is not None:
                    tables = build_tables(archive, year_root, selection=selected[0], enclave_writer=enclave_writer)
                else:
                    tables = build_tables(archive, year_root, selection=selected[0])
            split = tables[0].is_dir()
        rows = {
            path.stem: sum(pq.read_metadata(part).num_rows for part in path.glob("part-*.parquet"))
            if path.is_dir() else pq.read_metadata(path).num_rows for path in tables
        }
        if any(rows[name] != expected[name] for name in (TRANSACTIONS, SUBAWARDS, MEMBERS)):
            raise ValueError("Full cohort build must retain every original record and CSV member")
        counts.update(rows)
        if split:
            for path in tables:
                directory = root / path.name / f"fiscal_year={year}"
                directory.mkdir(parents=True)
                for part in sorted(path.glob("part-*.parquet")):
                    part.rename(directory / part.name)
                path.rmdir()
            year_root.rmdir()
    requested = Counter((s["archive"]["url"], s["archive"]["sha256"]) for s in selections)
    observed = Counter((item["location"], item["sha256"]) for item in used if item["asset_kind"] == "zip")
    if requested != observed:
        raise ValueError("Full cohort build must process every selected archive exactly once")
    evidence.event(
        "usaspending-cohort",
        scope=scope,
        complete=True,
        table_rows=dict(counts),
        completeness_basis="All members and records of the selected full archives only",
        outlay_scope="Lifetime amounts. Blanks remain unknown and no annual outlay total is inferred.",
    )
    evidence.declare_used_inputs(used, scope_id=scope["id"], complete=True)
    return tuple(root / name for name in SCHEMAS) if split else tables


def _selection_list(selection) -> list[dict[str, Any]]:
    return [selection] if isinstance(selection, dict) else list(selection)


def _selection_key(selected: dict[str, Any]) -> tuple[int, str, str]:
    norm_code = "all" if is_all_agency(selected["agency_code"]) else selected["agency_code"]
    return (selected["fiscal_year"], norm_code, selected["award_family"])


def merge_selections(
    existing,
    additions,
    *,
    replace_existing: bool = False,
) -> list[dict[str, Any]]:
    """Compose multi-agency cohorts without dropping or silently overwriting existing agencies.

    Every ``(fiscal_year, agency_code, award_family)`` cohort in ``existing`` is preserved.
    An identical selection pin (schema, agency_id, URL, SHA-256, bytes, updated_date) in
    ``additions`` is idempotent; replacing an existing cohort requires ``replace_existing=True``.
    """
    base = _cohort(_selection_list(existing))
    incoming = _cohort(_selection_list(additions))
    merged: dict[tuple[int, str, str], dict[str, Any]] = {_selection_key(item): item for item in base}
    for item in incoming:
        key = _selection_key(item)
        prior = merged.get(key)
        if prior is not None:
            prior_pin = (
                prior["schema"],
                prior["agency_id"],
                prior["archive"]["url"],
                prior["archive"]["sha256"],
                prior["archive"].get("bytes"),
                prior["archive"].get("updated_date"),
            )
            new_pin = (
                item["schema"],
                item["agency_id"],
                item["archive"]["url"],
                item["archive"]["sha256"],
                item["archive"].get("bytes"),
                item["archive"].get("updated_date"),
            )
            if prior_pin == new_pin:
                continue
            if not replace_existing:
                raise ValueError(
                    f"Existing cohort {key} already pins {prior_pin[3]}; pass replace_existing=True to update it"
                )
        merged[key] = item
    return _cohort(list(merged.values()))


def require_preserved_agencies(selections, required_agencies: Iterable[str]) -> None:
    """Fail closed if any required awarding agency code is invalid or absent from the built cohort."""
    required_set: set[str] = set()
    for raw in required_agencies:
        if not isinstance(raw, str) or not raw.strip():
            raise ValueError("Preserved awarding agency codes must be non-empty strings")
        stripped = raw.strip()
        required_set.add("all" if is_all_agency(stripped) else stripped)
    if not required_set:
        return
    required = sorted(required_set)
    present = {"all" if is_all_agency(s["agency_code"]) else s["agency_code"] for s in selections}
    missing = [code for code in required if code not in present]
    if missing:
        raise ValueError(
            "Cohort drops preserved awarding agencies: "
            + ", ".join(missing)
            + ". Compose new agencies onto the existing cohort instead of overwriting it."
        )


def _existing_ancestor(path: Path) -> Path:
    current = path.resolve(strict=False)
    while not current.exists():
        parent = current.parent
        if parent == current:
            break
        current = parent
    return current


def require_free_disk_headroom(
    output_dir: Path,
    *,
    min_free_bytes: int = MIN_BUILD_FREE_BYTES,
    disk_usage: Callable[[Path], Any] | None = None,
) -> int:
    """Refuse building when the target volume has less than ``min_free_bytes`` free."""
    if type(min_free_bytes) is not int or min_free_bytes < 0:
        raise ValueError("min_free_bytes must be a non-negative integer")
    probe = _existing_ancestor(output_dir)
    free_bytes = int((shutil.disk_usage if disk_usage is None else disk_usage)(probe).free)
    if free_bytes < min_free_bytes:
        gib = 1024**3
        raise ValueError(
            f"Insufficient free disk headroom for {FAMILY} build: "
            f"{free_bytes / gib:.2f} GiB free, below required {min_free_bytes / gib:.1f} GiB floor"
        )
    return free_bytes


def build(
    selection,
    output_dir: Path,
    *,
    archive_root: Path | None = None,
    enclave_dir: Path | None = None,
    max_part_bytes: int = DEFAULT_MAX_PART_BYTES,
    preserve_agencies: Iterable[str] | None = None,
    min_free_bytes: int | None = None,
    disk_usage: Callable[[Path], Any] | None = None,
):
    """Replay a list as fiscal-year partitions. Preserve flat filenames for a single legacy selection object."""
    if type(max_part_bytes) is not int or not 0 < max_part_bytes <= DEFAULT_MAX_PART_BYTES:
        raise ValueError("max_part_bytes must be a positive integer at most 180 MiB")
    output_dir = Path(output_dir)
    if enclave_dir is not None:
        validate_enclave_dir(enclave_dir, (output_dir, output_dir / "generation"))
    if (output_dir / "generation").exists():
        raise ValueError("Use a fresh candidate directory")
    selections = _cohort(_selection_list(selection))
    if preserve_agencies is not None:
        require_preserved_agencies(selections, preserve_agencies)
    if min_free_bytes is not None:
        require_free_disk_headroom(output_dir, min_free_bytes=min_free_bytes, disk_usage=disk_usage)
    split = not isinstance(selection, dict) or max_part_bytes != DEFAULT_MAX_PART_BYTES
    evidence = CaptureEvidence(output_dir, FAMILY, archive_root=archive_root)
    enclave_ctx = (
        EnclaveParquetWriter(
            enclave_dir,
            ENCLAVE_FILENAME,
            ENCLAVE_SCHEMA,
            public_dirs=(output_dir, output_dir / "generation"),
        )
        if enclave_dir is not None
        else nullcontext(None)
    )
    try:
        with TemporaryDirectory(dir=output_dir) as scratch, enclave_ctx as active_enclave:
            files = _build_cohort(
                selections,
                Path(scratch),
                evidence,
                split=split,
                enclave_writer=active_enclave,
                max_part_bytes=max_part_bytes,
            )
            keys = tuple(f"{name}.parquet" for name in SCHEMAS)
            artifact = build_generation(
                output_dir / "generation",
                family=FAMILY,
                files=files,
                expected_keys=keys,
                partitioned={key: ["fiscal_year"] for key in keys} if files[0].is_dir() else None,
                schemas={name: described_schema(schema) for name, schema in SCHEMAS.items()},
                inputs=evidence.inputs(),
                publication_status="complete-family",
                owned_output_root=output_dir,
            )
    except BaseException as error:
        evidence.finish(error)
        raise
    evidence.finish()
    return artifact, evidence.artifact_dir


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--selection", type=Path, help="Retained selection object or list for fiscal-year partitions")
    mode.add_argument("--discover", action="store_true", help="List monthly offers without downloading ZIPs")
    mode.add_argument("--hash", type=Path, help="Probe and hash one explicitly selected archive descriptor JSON")
    parser.add_argument(
        "--base-selection",
        type=Path,
        default=None,
        help="Existing multi-agency selection JSON to compose --selection onto without dropping prior agencies",
    )
    parser.add_argument(
        "--replace-existing",
        action="store_true",
        help="Allow --selection to replace an existing (fiscal_year, agency_code, award_family) in --base-selection",
    )
    parser.add_argument(
        "--preserve-agency",
        action="append",
        default=[],
        help="Awarding agency code that must remain present in the built cohort (repeatable)",
    )
    parser.add_argument(
        "--min-free-bytes",
        type=int,
        default=MIN_BUILD_FREE_BYTES,
        help="Minimum free disk bytes required before staging/spilling a --selection build (default 60 GiB)",
    )
    parser.add_argument("--agency-code", action="append")
    parser.add_argument("--fiscal-year", type=int, action="append")
    parser.add_argument("--award-family", choices=MONTHLY_AWARD_TYPES, action="append")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument(
        "--enclave-output",
        type=Path,
        default=None,
        help="Optional private 0o700 dir for redacted individual and business-address enclave Parquet",
    )
    parser.add_argument(
        "--max-part-bytes",
        type=int,
        default=DEFAULT_MAX_PART_BYTES,
        help="Maximum bytes per fiscal-year Parquet part (up to 180 MiB)",
    )
    args = parser.parse_args()
    if not args.discover and (args.agency_code or args.fiscal_year or args.award_family):
        parser.error("Filters apply only to --discover. A retained selection already fixes the population.")
    if not args.selection and (
        args.enclave_output is not None or args.base_selection is not None or args.replace_existing or args.preserve_agency
    ):
        parser.error(
            "--enclave-output, --base-selection, --replace-existing and --preserve-agency apply only to --selection builds."
        )
    if args.replace_existing and args.base_selection is None:
        parser.error("--replace-existing requires --base-selection.")
    if args.selection:
        selected = json.loads(args.selection.read_text())
        preserved = list(args.preserve_agency)
        if args.base_selection is not None:
            base = json.loads(args.base_selection.read_text())
            preserved.extend(
                "all" if is_all_agency(item["agency_code"]) else item["agency_code"] for item in _selection_list(base)
            )
            selected = merge_selections(base, selected, replace_existing=args.replace_existing)
        artifact, _ = build(
            selected,
            args.output,
            enclave_dir=args.enclave_output,
            max_part_bytes=args.max_part_bytes,
            preserve_agencies=preserved or None,
            min_free_bytes=args.min_free_bytes,
        )
        print(json.dumps({"generation": artifact.pin.as_dict()}, indent=2))
        return
    args.output.mkdir(parents=True, exist_ok=True)
    if args.hash:
        if (args.output / "hash.json").exists():
            parser.error("Use a fresh hash output directory")
        with UsaspendingBulkReader() as reader:
            result = probe_and_hash(reader, ArchiveDescriptor(**json.loads(args.hash.read_text())))
        with (args.output / "hash.json").open("x") as out:
            json.dump(result, out, indent=2)
        return
    evidence = CaptureEvidence(args.output, FAMILY)
    try:
        with UsaspendingBulkReader() as reader, (args.output / "inventory.jsonl").open("x") as out:
            for cell in discover(
                reader,
                agency_codes=args.agency_code,
                fiscal_years=args.fiscal_year or DEFAULT_YEARS,
                award_families=args.award_family or MONTHLY_AWARD_TYPES,
                evidence=evidence,
            ):
                print(json.dumps(cell.manifest()), file=out, flush=True)
    except BaseException as error:
        evidence.finish(error)
        raise
    evidence.finish()


if __name__ == "__main__":
    main()
