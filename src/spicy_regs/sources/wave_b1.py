"""Read the fixed J2 raw archive. A release tier never grants permission to publish it."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable, Iterator
from contextlib import closing, contextmanager
from tempfile import TemporaryFile
from typing import BinaryIO

BUCKET = "spicy-regs-raw"
PREFIX = "greedy-bigbang-20261229/"
MANIFEST_KEY = PREFIX + "manifests/20261229T090515Z-ced6cea6477dcfdc/r2_manifest.json"
MANIFEST_SHA256 = "d774676d53df07c12241d5b0ad37f3b6f135d68eedd48513be394f739ffa3f0c"
CHUNK_BYTES = 64 * 1024**2
CLEAN = "public_release_clean"
FILTERED = "public_release_after_pii_filter"
PRIVATE = "private_raw_after_pii_filter"

# This order, then the publisher's sheet and record order, defines the Parquet order.
TABLE_FILES = {
    "house_cpf_earmarks": (
        "consolidated-table-of-fy27-cpf-requests.xlsx",
        "consolidated-table-of-fy27-cpf-awards.xlsx",
    ),
    "openfema_disasters": ("DisasterDeclarationsSummaries.parquet",),
    "openfema_public_assistance": ("PublicAssistanceFundedProjectsDetails.parquet",),
    "openfema_mission_assignments": ("MissionAssignments.parquet",),
    "census_gov_units": ("govt_units_2022.ZIP",),
    "college_scorecard_institutions": ("Most-Recent-Cohorts-Institution_05192025.zip",),
    "irs_soi_zip_agi": ("22zpallagi.csv",),
    "fjc_idb_cases": ("cv88on_0.zip", "cr96on_0.zip", "ap08on.zip"),
}
_FILES = {name for files in TABLE_FILES.values() for name in files}
_PART_FIELDS = ("key", "index", "offset", "bytes", "sha256", "readback_sha256")
Fetch = Callable[[str], bytes]


def s3_fetcher(client) -> Fetch:
    """Adapt an injected private S3 client. No credentials, endpoint selection or writes here."""

    def fetch(key: str) -> bytes:
        with closing(client.get_object(Bucket=BUCKET, Key=key)["Body"]) as body:
            return body.read(CHUNK_BYTES + 1)

    return fetch


def _require(ok: bool, reason: str) -> None:
    if not ok:
        raise ValueError(f"Wave B-1: {reason}")


def read_manifest(raw: bytes) -> dict[str, dict]:
    """Admit just the eleven verified originals. The separate CFPB refusal has no parts."""
    _require(hashlib.sha256(raw).hexdigest() == MANIFEST_SHA256, "manifest digest mismatch")
    manifest = json.loads(raw)
    _require(
        manifest["bucket"] == BUCKET
        and manifest["prefix"] == PREFIX
        and manifest["manifest_key"] == MANIFEST_KEY
        and manifest["public_export_enabled"] is False,
        "unexpected archive or export policy",
    )
    files = {}
    for entry in manifest["entries"]:
        name = entry["filename"]
        archive = entry["archive"]
        if name == "complaints.csv.zip" and archive["state"] == "SOURCE_REFUSED" and entry["valid"] is False:
            continue
        _require(name in _FILES and name not in files, "unexpected or repeated file")
        court = name in TABLE_FILES["fjc_idb_cases"]
        _require(
            entry["valid"] is True
            and archive["state"] == "ARCHIVED"
            and entry["public_export_enabled"] is False
            and entry["requires_pii_filter"] is court
            and entry["tier"] == (FILTERED if court else CLEAN)
            and entry["storage_tier"] == (PRIVATE if court else CLEAN)
            and (entry["dataset"] == "fjc_idb") is court,
            "unverified source or tier mismatch",
        )
        source = entry["verified_source"]
        _require(
            archive["sha256"] == source["sha256"]
            and 0 < archive["bytes"] == source["bytes"] == entry["expected_bytes"] <= 5 * CHUNK_BYTES,
            "original pin mismatch",
        )
        files[name] = entry
    _require(
        files.keys() == _FILES
        and manifest["uploaded_files"] == len(files)
        and manifest["uploaded_bytes"] == sum(e["archive"]["bytes"] for e in files.values())
        and manifest["uploaded_parts"] == sum(len(e["archive"]["parts"]) for e in files.values()),
        "incomplete inventory",
    )
    return files


def _verified_object(fetch: Fetch, proof: dict, key: str) -> bytes:
    _require(
        proof["key"] == key
        and proof["metadata_verified"] is True
        and proof["get_http_status"] == 200
        and 0 < proof["bytes"] <= CHUNK_BYTES
        and proof["sha256"] == proof["readback_sha256"],
        "invalid object key or readback proof",
    )
    data = fetch(key)
    _require(
        len(data) == proof["bytes"] and hashlib.sha256(data).hexdigest() == proof["sha256"],
        "object length or digest mismatch",
    )
    return data


def verified_parts(entry: dict, fetch: Fetch) -> list[dict]:
    """Check the actual sidecar against J2's manifest before fetching any source part."""
    archive = entry["archive"]
    base = f"{PREFIX}{entry['storage_tier']}/{entry['dataset']}/{archive['sha256']}/{entry['filename']}"
    sidecar = json.loads(_verified_object(fetch, archive["sidecar"], base + ".parts.json"))
    parts = archive["parts"]
    _require(
        sidecar["source_url"] == entry["url"]
        and sidecar["sha256"] == archive["sha256"]
        and sidecar["bytes"] == archive["bytes"]
        and sidecar["tier"] == entry["tier"]
        and sidecar["requires_pii_filter"] is entry["requires_pii_filter"]
        and sidecar["public_export_enabled"] is False
        and sidecar["parts"] == [{k: part[k] for k in _PART_FIELDS} for part in parts],
        "assembly sidecar mismatch",
    )
    offset = 0
    for index, part in enumerate(parts, 1):
        _require(
            part["index"] == index and part["offset"] == offset and part["key"] == f"{base}.part{index:04d}",
            "noncontiguous or misrouted parts",
        )
        offset += part["bytes"]
    _require(offset == archive["bytes"], "incomplete parts")
    return parts


@contextmanager
def reassemble(entry: dict, fetch: Fetch) -> Iterator[BinaryIO]:
    """Hold one seekable original in temporary storage. Never expose a partly verified stream."""
    archive = entry["archive"]
    digest = hashlib.sha256()
    with TemporaryFile() as stream:
        for part in verified_parts(entry, fetch):
            data = _verified_object(fetch, part, part["key"])
            digest.update(data)
            stream.write(data)
            del data
        _require(
            stream.tell() == archive["bytes"] and digest.hexdigest() == archive["sha256"], "source digest mismatch"
        )
        stream.seek(0)
        yield stream
