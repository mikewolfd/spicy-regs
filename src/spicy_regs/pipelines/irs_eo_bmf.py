"""Acquire the IRS exempt organization roster (EO BMF) by region and build one complete snapshot generation.

What goes in: the IRS directory page and the four regional CSV files it links. ``acquire`` retains each
original in the raw archive and writes a capture selection that records every region's outcome separately:
``captured``, ``missing`` (HTTP 404/410), ``refused`` (HTTP 401/403), ``empty`` (no bytes or no records) or
``failed``. ``build`` rereads the exact retained originals and refuses unless every expected region was
captured and the record total equals the count the page declares. ``select`` records a verified generation
as the local selection and leaves the previous selection in place when any check fails.
"""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import os
import re
from collections.abc import Mapping, Sequence
from datetime import UTC, date, datetime, timedelta
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any

from spicy_regs.generations import build_generation
from spicy_regs.native_types import described_schema
from spicy_regs.pipelines.raw_releases import download_original, inherit_read_index, open_raw, raw_original
from spicy_regs.source_evidence import CaptureEvidence, acquisition_evidence
from spicy_regs.sources.irs_eo_bmf import (
    DIRECTORY_URL,
    MAX_DIRECTORY_BYTES,
    MAX_REGION_BYTES,
    REGIONS,
    EmptyRegion,
    RosterError,
    official_url,
    read_directory,
    read_region,
    region_url,
)
from spicy_regs.transforms.build_irs_eo_bmf import (
    FAMILY,
    ORGANIZATIONS,
    REGION_FILES,
    SCHEMAS,
    region_rows,
    write_organizations,
    write_region_files,
)

FORMAT = "irs-eo-bmf-captures-v1"
SELECTION_FORMAT = "irs-eo-bmf-selection-v1"
PUBLISHED_STATE_FORMAT = "irs-eo-bmf-published-state-v1"
REFRESH_PLAN_FORMAT = "irs-eo-bmf-refresh-plan-v1"
DIRECTORY_STAGE = "irs-eo-bmf-directory"
REGION_STAGE = "irs-eo-bmf-region"
#: Maximum calendar-day spread allowed between regional HTTP Last-Modified headers within one snapshot.
MAX_REGION_LAST_MODIFIED_SPREAD_DAYS = 7
#: Maximum calendar-day drift allowed between a regional HTTP Last-Modified date and the directory posting date.
MAX_POSTING_LAST_MODIFIED_DRIFT_DAYS = 14
DEFAULT_USER_AGENT = "SpicyGov/1.0 (https://spicygov.ai; refresh-irs-eo-bmf)"
_HEX_PREFIX = re.compile(r"^[0-9a-f]{8,64}\Z")
#: Reviewed cases where the page's hand-entered record count differs from the files it links, keyed by the exact
#: page digest and bound to the four regional file digests and totals. Any other difference refuses the snapshot.
#: Evidence: docs/irs-eo-bmf.md, "Raw visual review".
REVIEWED_RECORD_COUNTS: dict[str, dict[str, Any]] = {
    "sha256:3d7cfebe572ebdd879077232621f1aef9c869fc35b859edb73ec50d2b8616af2": {
        "declared": 1_980_059,
        "observed": 1_990_059,
        "regions": {
            "eo1": "sha256:940690f5a66f4620e835ba71be0f4fc2c56ad19f549d6b4e22c1767cfe526162",
            "eo2": "sha256:d97e07b3c8ffb152b21a0e496a84865b4751c4e82c26b3fb80394b13a087d62e",
            "eo3": "sha256:04968a21fd88623ced3150fd3c438c36beb8b5b3d35b5936c2404bd22395df15",
            "eo4": "sha256:3da1655ccc347cdaa8b81b773a474d7588aeec573df680f9d7409a2bfcdfa007",
        },
        "determination": (
            "Publisher count typo (ss-c56x review, 2026-12-13): the page states 1,980,059; the four regional files "
            "and the 53 per-state files each hold the same 1,990,059 distinct EINs, and the three prior monthly "
            "counts rose from 1,964,958 to 1,984,891. The declared value is retained beside the observed one."
        ),
    },
}


def _status_notes(inner):
    """Wrap ``inner`` so a failed request can be classified by HTTP status and complete zero-byte body."""
    import httpx

    class StatusNotes(httpx.BaseTransport):
        def __init__(self):
            self.inner = inner or httpx.HTTPTransport(retries=0)
            self.seen: dict[str, tuple[int, str | None, int | None]] = {}

        def handle_request(self, request):
            response = self.inner.handle_request(request)
            url = str(request.url)
            status = response.status_code
            length = response.headers.get("content-length")
            seen = self.seen
            seen[url] = (status, length, None)

            class CountingStream(httpx.SyncByteStream):
                def __init__(self, stream):
                    self.stream = stream

                def __iter__(self):
                    total = 0
                    for chunk in self.stream:
                        total += len(chunk)
                        yield chunk
                    seen[url] = (status, length, total)

                def close(self):
                    self.stream.close()

            return httpx.Response(
                status,
                headers=response.headers,
                stream=CountingStream(response.stream),
                extensions=dict(response.extensions),
            )

        def close(self):
            self.inner.close()

    return StatusNotes()


def _failed_outcome(seen: tuple[int, str | None, int | None] | None, error: BaseException) -> dict:
    status, length, received = seen or (None, None, None)
    if status in (401, 403):
        outcome = "refused"
    elif status in (404, 410):
        outcome = "missing"
    elif status == 200 and (length == "0" or received == 0 or isinstance(error, EmptyRegion)):
        outcome = "empty"
    else:
        outcome = "failed"
    return {"status": outcome, "http_status": status, "error_type": type(error).__name__}


def acquire(output_dir: Path, *, transport=None) -> dict:
    """Retain the directory page and every expected regional file; return the capture selection.

    One region's failure does not stop the others: each outcome is recorded so a later run can see exactly
    which file was missing, refused or empty. The selection is complete only when all are ``captured``.
    """
    from spicy_docs.transport.download import BoundedAcquirer

    notes = _status_notes(transport)
    with acquisition_evidence(FAMILY, output_dir=Path(output_dir)) as evidence:
        retained = evidence.transport(notes, stage=DIRECTORY_STAGE, max_bytes=MAX_DIRECTORY_BYTES)
        with BoundedAcquirer(validate_url=official_url, transport=retained, max_requests=4, timeout=60) as client:
            page = client.capture(DIRECTORY_URL, max_bytes=MAX_DIRECTORY_BYTES)
        directory = read_directory(page.body)
        regions = {}
        for name in REGIONS:
            url = region_url(name)
            counted = {}

            def download(acquirer, store, url=url, counted=counted):
                result = acquirer.download(url, store=store, max_bytes=MAX_REGION_BYTES)
                with (Path(store) / result["blob_path"]).open("rb") as stream:
                    counted["rows"] = sum(1 for _ in read_region(stream))
                counted["last_modified"] = result["response"].get("last_modified")
                return result

            try:
                capture = download_original(
                    evidence,
                    download,
                    stage=REGION_STAGE,
                    max_bytes=MAX_REGION_BYTES,
                    validate_url=official_url,
                    transport=notes,
                )
            except Exception as error:
                regions[name] = {"request_url": url, **_failed_outcome(notes.seen.get(url), error)}
            else:
                regions[name] = {
                    "status": "captured" if counted["rows"] else "empty",
                    "request_url": capture["request_url"],
                    "sha256": capture["response_sha256"],
                    "byte_size": capture["byte_size"],
                    "observed_at": capture["observed_at"],
                    "last_modified": counted["last_modified"],
                    "rows": counted["rows"],
                }
            evidence.event("irs-eo-bmf-region-outcome", region=name, **regions[name])
        return {
            "format": FORMAT,
            "directory": {
                "request_url": DIRECTORY_URL,
                "sha256": page.sha256,
                "byte_size": len(page.body),
                "observed_at": page.observed_at,
                "posting_date": directory["posting_date"],
                "record_count": directory["record_count"],
            },
            "regions": regions,
        }


def _parse_last_modified(raw: str, region: str) -> datetime:
    """Parse an HTTP Last-Modified timestamp into UTC, refusing malformed headers."""
    try:
        parsed = parsedate_to_datetime(raw)
    except (TypeError, ValueError) as exc:
        raise RosterError(f"EO BMF region {region} carries an unreadable Last-Modified header: {raw!r}") from exc
    if parsed is None:
        raise RosterError(f"EO BMF region {region} carries an unreadable Last-Modified header: {raw!r}")
    return parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed.astimezone(UTC)


def validate_region_last_modified(
    posting_date: str,
    last_modified_by_region: Mapping[str, str | None],
    *,
    max_spread_days: int = MAX_REGION_LAST_MODIFIED_SPREAD_DAYS,
    max_posting_drift_days: int = MAX_POSTING_LAST_MODIFIED_DRIFT_DAYS,
) -> dict[str, str]:
    """Refuse regional files whose HTTP Last-Modified timestamps diverge or lag the declared posting date.

    Synthetic fixtures without any Last-Modified header pass; partial headers, unparseable headers, a spread
    wider than ``max_spread_days``, or any region more than ``max_posting_drift_days`` from ``posting_date``
    refuse so a half-rolled IRS monthly upload or stale CDN object cannot overwrite the prior valid family.
    """
    try:
        posting = date.fromisoformat(posting_date)
    except ValueError as exc:
        raise RosterError(f"EO BMF posting date is not ISO YYYY-MM-DD: {posting_date!r}") from exc
    present = {
        name: value.strip()
        for name in REGIONS
        if isinstance((value := last_modified_by_region.get(name)), str) and value.strip()
    }
    if not present:
        return {}
    if len(present) != len(REGIONS):
        missing = sorted(set(REGIONS) - set(present))
        raise RosterError(f"EO BMF snapshot mixes regions with and without Last-Modified headers (missing: {', '.join(missing)})")
    parsed = {name: _parse_last_modified(raw, name) for name, raw in present.items()}
    oldest = min(parsed.values())
    newest = max(parsed.values())
    spread = newest - oldest
    if spread > timedelta(days=max_spread_days):
        raise RosterError(
            f"EO BMF regional Last-Modified timestamps span {spread.days}d ({oldest.date().isoformat()} to "
            f"{newest.date().isoformat()}, max {max_spread_days}d): inconsistent regional posting"
        )
    for name, dt in parsed.items():
        drift_days = abs((posting - dt.date()).days)
        if drift_days > max_posting_drift_days:
            raise RosterError(
                f"EO BMF region {name} Last-Modified {dt.date().isoformat()} is {drift_days}d from posting date "
                f"{posting_date} (max {max_posting_drift_days}d): stale or inconsistent region"
            )
    return {name: dt.isoformat() for name, dt in parsed.items()}


def _complete_regions(selection: Mapping) -> Mapping:
    """The selection's regions when every expected one was captured; otherwise refuse, naming each outcome."""
    if selection.get("format") != FORMAT or not isinstance(selection.get("regions"), Mapping):
        raise ValueError("Unsupported IRS EO BMF capture selection")
    regions = selection["regions"]
    outcomes: dict[str, list[str]] = {}
    for name in REGIONS:
        entry = regions.get(name)
        status = entry.get("status") if isinstance(entry, Mapping) else None
        outcomes.setdefault(status or "absent", []).append(name)
    unexpected = sorted(set(regions) - set(REGIONS))
    if unexpected or set(outcomes) != {"captured"}:
        detail = "; ".join(f"{status}: {', '.join(names)}" for status, names in sorted(outcomes.items()))
        raise RosterError(f"Incomplete EO BMF snapshot ({detail}; unexpected: {unexpected or 'none'})")
    return regions


def reconcile_record_count(
    directory_sha256: str,
    declared: int,
    observed: int,
    region_sha256s: Mapping[str, str],
) -> str:
    """Return how the declared and observed totals agree, refusing any difference that was not reviewed."""
    if declared == observed:
        return "Declared and observed record counts agree."
    reviewed = REVIEWED_RECORD_COUNTS.get(directory_sha256)
    if (
        reviewed
        and (reviewed["declared"], reviewed["observed"]) == (declared, observed)
        and dict(region_sha256s) == reviewed["regions"]
    ):
        return str(reviewed["determination"])
    raise RosterError(f"EO BMF regional files hold {observed:,} records; the directory page declares {declared:,}")


def build(selection: dict, output_dir: Path, *, archive_root: Path | None = None, read_index: Path | None = None):
    """Reread the exact retained originals and admit one complete snapshot generation.

    Refuses before any generation is written when a region is missing, refused, empty or failed, when the
    retained page no longer states the selected date, count or region list, when two records share an EIN,
    or when the record total differs from the declared count without a reviewed determination.
    """
    import duckdb

    regions = _complete_regions(selection)
    output_dir = Path(output_dir)
    if output_dir.exists():
        raise ValueError("Use a fresh output directory for each IRS EO BMF generation")
    store = open_raw(archive_root)
    evidence = CaptureEvidence(output_dir, FAMILY, archive_root=archive_root)

    def original(capture: dict, limit: int, native_id: str, snapshot: str) -> Path:
        if type(capture.get("byte_size")) is not int or not 0 < capture["byte_size"] <= limit:
            raise ValueError("EO BMF capture lacks a bounded size")
        path = raw_original(store, capture["sha256"], capture["byte_size"], verify_bytes=True)
        evidence.retain_file(
            path,
            stage=REGION_STAGE if native_id in REGIONS else DIRECTORY_STAGE,
            raw_source=True,
            original_location=capture["request_url"],
            source_url=capture["request_url"],
            dataset_id=FAMILY,
            native_id=native_id,
            source_version=snapshot,
            covered_period=snapshot,
            observed_at=capture["observed_at"],
        )
        return path

    try:
        page = selection["directory"]
        official_url(page["request_url"])
        snapshot = page["posting_date"]
        directory = read_directory(original(page, MAX_DIRECTORY_BYTES, "directory", snapshot).read_bytes())
        if (directory["posting_date"], directory["record_count"]) != (snapshot, page["record_count"]):
            raise RosterError("Retained EO BMF page differs from its selected posting date or record count")
        validate_region_last_modified(snapshot, {name: regions[name].get("last_modified") for name in REGIONS})
        snapshot_date = date.fromisoformat(snapshot)
        tables = output_dir / "tables"

        def rows():
            for name in REGIONS:
                capture = regions[name]
                if capture["request_url"] != directory["regions"][name]["url"]:
                    raise RosterError(f"{name} was captured from a locator the page does not state")
                with original(capture, MAX_REGION_BYTES, name, snapshot).open("rb") as stream:
                    yield from region_rows(stream, name, capture, snapshot_date)

        organizations = write_organizations(rows(), tables)
        with duckdb.connect() as con:
            counted = dict(
                con.execute(
                    "SELECT source_region, count(*) FROM read_parquet(?) GROUP BY 1", [str(organizations)]
                ).fetchall()
            )
            counts_row = con.execute(
                "SELECT count(*), count(DISTINCT ein) FROM read_parquet(?)", [str(organizations)]
            ).fetchone()
            assert counts_row is not None
            total, distinct = counts_row
        if total != distinct:
            raise RosterError(f"EO BMF snapshot repeats {total - distinct:,} EINs across its regional files")
        empty = sorted(name for name in REGIONS if not counted.get(name))
        if empty:
            raise RosterError(f"Incomplete EO BMF snapshot (empty: {', '.join(empty)})")
        determination = reconcile_record_count(
            page["sha256"], page["record_count"], total, {name: regions[name]["sha256"] for name in REGIONS}
        )
        region_files = write_region_files(
            [
                {
                    "snapshot_date": snapshot_date,
                    "source_region": name,
                    "region_label": directory["regions"][name]["label"],
                    "stated_states": directory["regions"][name]["states"],
                    "source_url": regions[name]["request_url"],
                    "source_sha256": regions[name]["sha256"],
                    "byte_size": regions[name]["byte_size"],
                    "observed_at": regions[name]["observed_at"],
                    "last_modified": regions[name].get("last_modified"),
                    "records": counted[name],
                    "directory_url": page["request_url"],
                    "directory_sha256": page["sha256"],
                    "declared_record_count": page["record_count"],
                    "snapshot_record_count": total,
                    "record_count_determination": determination,
                }
                for name in REGIONS
            ],
            tables,
        )
        read_snapshot = inherit_read_index(evidence, read_index)
        evidence.event(
            "irs-eo-bmf-snapshot",
            snapshot_date=snapshot,
            declared_record_count=page["record_count"],
            snapshot_record_count=total,
            records_by_region=counted,
            record_count_determination=determination,
            replacement_semantics="complete dated snapshot; earlier generations and raw originals retained",
        )
        artifact = build_generation(
            output_dir / "generation",
            family=FAMILY,
            files=[organizations, region_files],
            expected_keys=[f"{table}.parquet" for table in SCHEMAS],
            schemas={table: described_schema(schema) for table, schema in SCHEMAS.items()},
            inputs=evidence.inputs(),
            read_snapshot=read_snapshot,
        )
    except BaseException as error:
        evidence.finish(error)
        raise
    evidence.finish()
    return artifact, evidence.artifact_dir


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def describe_generation(generation: Path) -> dict:
    """Recheck a built generation from its own files and return the facts a consumer pins.

    Reads the region inventory and the organization table back, so the description cannot disagree with the
    bytes: the expected region list, per-region counts, their sum, distinct EINs and one snapshot date.
    """
    import duckdb

    generation = Path(generation)
    root = json.loads((generation / "artifact.json").read_bytes())
    organizations, region_files = (generation / f"{table}.parquet" for table in (ORGANIZATIONS, REGION_FILES))
    with duckdb.connect() as con:
        inventory = con.execute(
            "SELECT source_region, source_url, source_sha256, byte_size, records, CAST(snapshot_date AS VARCHAR), "
            "declared_record_count, snapshot_record_count, record_count_determination, directory_sha256, observed_at, "
            "last_modified "
            "FROM read_parquet(?) ORDER BY 1",
            [str(region_files)],
        ).fetchall()
        counted = dict(
            con.execute(
                "SELECT source_region, count(*) FROM read_parquet(?) GROUP BY 1", [str(organizations)]
            ).fetchall()
        )
        summary_row = con.execute(
            "SELECT count(*), count(DISTINCT ein), count(DISTINCT snapshot_date) FROM read_parquet(?)",
            [str(organizations)],
        ).fetchone()
        assert summary_row is not None
        total, distinct, dates = summary_row
    if [row[0] for row in inventory] != list(REGIONS) or counted != {row[0]: row[4] for row in inventory}:
        raise RosterError("EO BMF generation does not hold exactly the expected regions and their counted records")
    snapshot, declared, stated_total, determination, directory_sha256 = inventory[0][5:10]
    if (
        total != distinct
        or dates != 1
        or stated_total != total
        or any(row[5:10] != inventory[0][5:10] for row in inventory)
    ):
        raise RosterError("EO BMF generation is not one complete snapshot with unique EINs")
    validate_region_last_modified(snapshot, {row[0]: row[11] for row in inventory})
    expected_determination = reconcile_record_count(
        directory_sha256, declared, total, {row[0]: row[2] for row in inventory}
    )
    if determination != expected_determination:
        raise RosterError("EO BMF generation record_count_determination disagrees with reconciled counts")
    return {
        "format": SELECTION_FORMAT,
        "family": FAMILY,
        "snapshot_date": snapshot,
        "declared_record_count": declared,
        "snapshot_record_count": total,
        "record_count_determination": determination,
        "directory_sha256": directory_sha256,
        "generation": {
            "directory": str(generation.resolve()),
            "artifact_sha256": _sha256(generation / "artifact.json"),
            "logical_id": root.get("logicalId") or root.get("logical_id"),
        },
        "tables": {
            table: {"file": f"{table}.parquet", "sha256": _sha256(path), "bytes": path.stat().st_size}
            for table, path in ((ORGANIZATIONS, organizations), (REGION_FILES, region_files))
        },
        "regions": {
            row[0]: {
                "source_url": row[1],
                "source_sha256": row[2],
                "byte_size": row[3],
                "records": row[4],
                "observed_at": row[10],
                **({"last_modified": row[11]} if row[11] is not None else {}),
            }
            for row in inventory
        },
    }


def _fetch_verified_bytes(
    path: str,
    *,
    base_url: str | None = None,
    local_root: Path | None = None,
    user_agent: str = DEFAULT_USER_AGENT,
    transport=None,
) -> bytes:
    if local_root is not None:
        return (Path(local_root) / path).read_bytes()
    if not base_url:
        raise ValueError("Pass --base-url or --local-root to read published irs-eo-bmf files")
    import httpx

    url = f"{base_url.rstrip('/')}/{path.lstrip('/')}"
    with httpx.Client(
        headers={"User-Agent": user_agent, "Cache-Control": "no-cache"},
        timeout=60.0,
        follow_redirects=False,
        transport=transport,
    ) as client:
        response = client.get(url)
        response.raise_for_status()
        return response.content


def read_published_state(
    index_bytes: bytes,
    *,
    base_url: str | None = None,
    local_root: Path | None = None,
    prior_mirror_dir: Path | None = None,
    expect_prior: str | None = None,
    user_agent: str = DEFAULT_USER_AGENT,
    transport=None,
) -> dict:
    """Read the currently published ``irs-eo-bmf`` regional inventory and pin metadata from ``publication.v2.json``.

    Verifies the downloaded ``irs_eo_bmf_region_files.parquet`` bytes against their pinned SHA-256 and byte
    size in the index. When ``prior_mirror_dir`` is given and the family is live, also verifies and writes the
    index snapshot and family ``artifact.json`` into the mirror layout that ``build --read-index`` expects.
    """
    import pyarrow.parquet as pq

    from spicy_regs.sources import publication

    index = publication.parse_index(index_bytes)
    live = index["families"].get(FAMILY)
    expected = (expect_prior or "").strip().removeprefix(f"generations/{FAMILY}/").removeprefix("sha256:")
    if expected and not _HEX_PREFIX.fullmatch(expected):
        raise ValueError("expect_prior must be 8-64 lowercase hex characters (optional sha256: prefix)")
    if live is None:
        if expected:
            raise RosterError(f"No published {FAMILY} generation matches expect_prior {expected}")
        return {
            "format": PUBLISHED_STATE_FORMAT,
            "present": False,
            "family": FAMILY,
            "artifact_digest": None,
            "prefix": None,
            "published_at": None,
            "snapshot_date": None,
            "directory_sha256": None,
            "declared_record_count": None,
            "snapshot_record_count": None,
            "regions": {},
            "read_index": None,
        }
    held_hex = live["artifactDigest"].removeprefix("sha256:")
    if expected and not held_hex.startswith(expected):
        raise RosterError(f"Published {FAMILY} digest {live['artifactDigest']} does not match expect_prior {expected}")

    table_key = f"{REGION_FILES}.parquet"
    descriptor = publication.table_descriptor(index, table_key)
    members = publication.table_members(index, table_key)
    if descriptor is None or len(members) != 1:
        raise RosterError(f"Published {FAMILY} entry is missing a pinned {table_key} descriptor")
    member = members[0]
    raw_regions = _fetch_verified_bytes(
        member.path, base_url=base_url, local_root=local_root, user_agent=user_agent, transport=transport
    )
    if len(raw_regions) != member.byte_size:
        raise RosterError(f"Published {table_key} byte size {len(raw_regions)} differs from pinned {member.byte_size}")
    actual_sha = "sha256:" + hashlib.sha256(raw_regions).hexdigest()
    if actual_sha != member.sha256:
        raise RosterError(f"Published {table_key} sha256 {actual_sha} differs from pinned {member.sha256}")

    rows = pq.read_table(io.BytesIO(raw_regions)).to_pylist()
    rows.sort(key=lambda row: str(row.get("source_region") or ""))
    if [row.get("source_region") for row in rows] != list(REGIONS):
        raise RosterError("Published EO BMF region inventory does not match the expected four regions")
    first = rows[0]
    snapshot_val = first["snapshot_date"]
    snapshot_str = snapshot_val.isoformat() if isinstance(snapshot_val, date) else str(snapshot_val)
    if any(
        (
            row["snapshot_date"].isoformat() if isinstance(row["snapshot_date"], date) else str(row["snapshot_date"]),
            row["directory_sha256"],
            row["declared_record_count"],
            row["snapshot_record_count"],
        )
        != (
            snapshot_str,
            first["directory_sha256"],
            first["declared_record_count"],
            first["snapshot_record_count"],
        )
        for row in rows
    ):
        raise RosterError("Published EO BMF region inventory disagrees across regions")

    read_index_path: str | None = None
    if prior_mirror_dir is not None:
        mirror = Path(prior_mirror_dir)
        artifact_path = f"{live['prefix']}/artifact.json"
        artifact_bytes = _fetch_verified_bytes(
            artifact_path, base_url=base_url, local_root=local_root, user_agent=user_agent, transport=transport
        )
        publication.family_root(artifact_bytes, live)
        snapshot_sha = hashlib.sha256(index_bytes).hexdigest()
        snapshot_file = mirror / publication.SNAPSHOT_DIRECTORY / f"{snapshot_sha}.json"
        snapshot_file.parent.mkdir(parents=True, exist_ok=True)
        snapshot_file.write_bytes(index_bytes)
        artifact_file = mirror / artifact_path
        artifact_file.parent.mkdir(parents=True, exist_ok=True)
        artifact_file.write_bytes(artifact_bytes)
        read_index_path = str(snapshot_file)

    return {
        "format": PUBLISHED_STATE_FORMAT,
        "present": True,
        "family": FAMILY,
        "artifact_digest": live["artifactDigest"],
        "prefix": live["prefix"],
        "published_at": live.get("publishedAt"),
        "snapshot_date": snapshot_str,
        "directory_sha256": first["directory_sha256"],
        "declared_record_count": int(first["declared_record_count"]),
        "snapshot_record_count": int(first["snapshot_record_count"]),
        "regions": {
            row["source_region"]: {
                "source_url": row["source_url"],
                "source_sha256": row["source_sha256"],
                "records": int(row["records"]),
                **({"last_modified": row["last_modified"]} if row.get("last_modified") is not None else {}),
            }
            for row in rows
        },
        "read_index": read_index_path,
    }


def assess_refresh(
    captures: Mapping,
    *,
    prior: Mapping | None = None,
    max_spread_days: int = MAX_REGION_LAST_MODIFIED_SPREAD_DAYS,
    max_posting_drift_days: int = MAX_POSTING_LAST_MODIFIED_DRIFT_DAYS,
) -> dict:
    """Decide whether a captured EO BMF snapshot should publish, no-op as unchanged, or refuse fail-closed.

    Refuses before build or publication when any expected region is missing, refused, empty, failed, or stale,
    when regional ``Last-Modified`` timestamps diverge or lag the posting date, when the posting date regresses
    below the published snapshot date, or when the posting date advances while all four regional CSV digests
    remain identical to the prior snapshot.
    """
    regions = _complete_regions(captures)
    directory = captures.get("directory")
    if not isinstance(directory, Mapping):
        raise RosterError("EO BMF capture selection lacks directory metadata")
    posting_date = directory.get("posting_date")
    directory_sha256 = directory.get("sha256")
    if not isinstance(posting_date, str) or not isinstance(directory_sha256, str):
        raise RosterError("EO BMF directory metadata lacks posting_date or sha256")
    validate_region_last_modified(
        posting_date,
        {name: regions[name].get("last_modified") for name in REGIONS},
        max_spread_days=max_spread_days,
        max_posting_drift_days=max_posting_drift_days,
    )
    cand_date = date.fromisoformat(posting_date)
    cand_region_digests = {name: regions[name]["sha256"] for name in REGIONS}

    has_prior = bool(prior and prior.get("present", True) and prior.get("snapshot_date"))
    if has_prior:
        assert prior is not None
        prior_snapshot_date = str(prior["snapshot_date"])
        prior_date = date.fromisoformat(prior_snapshot_date)
        if cand_date < prior_date:
            raise RosterError(
                f"Stale EO BMF snapshot: directory posting date {posting_date} predates published snapshot "
                f"{prior_snapshot_date}"
            )
        prior_regions = prior.get("regions")
        if not isinstance(prior_regions, Mapping) or set(prior_regions) != set(REGIONS):
            raise RosterError("Prior EO BMF state lacks the expected four regions")
        prior_region_digests = {
            name: prior_regions[name].get("source_sha256") or prior_regions[name].get("sha256") for name in REGIONS
        }
        prior_dir_sha = prior.get("directory_sha256")
        prior_declared_count = prior.get("declared_record_count")
        cand_declared_count = directory.get("record_count", directory.get("declared_record_count"))
        if (
            cand_date == prior_date
            and cand_declared_count == prior_declared_count
            and cand_region_digests == prior_region_digests
        ):
            dir_changed = prior_dir_sha is not None and directory_sha256 != prior_dir_sha
            return {
                "format": REFRESH_PLAN_FORMAT,
                "family": FAMILY,
                "action": "unchanged",
                "snapshot_date": posting_date,
                "directory_sha256": directory_sha256,
                "prior_directory_sha256": prior_dir_sha,
                "directory_page_changed": dir_changed,
                "prior_snapshot_date": prior_snapshot_date,
                "prior_artifact_digest": prior.get("artifact_digest"),
                "changed_regions": [],
                "reason": (
                    "Posting date, declared count, and all four regional CSV digests match the published generation "
                    "(directory page HTML bytes changed cosmetically)."
                    if dir_changed
                    else "Directory page and all four regional CSV digests match the published generation."
                ),
            }
        if cand_date > prior_date and cand_region_digests == prior_region_digests:
            raise RosterError(
                f"Inconsistent EO BMF rollover: directory posting date advanced {prior_snapshot_date} -> "
                f"{posting_date} while all four regional CSV digests stayed unchanged"
            )
        changed = [name for name in REGIONS if cand_region_digests[name] != prior_region_digests.get(name)]
        return {
            "format": REFRESH_PLAN_FORMAT,
            "family": FAMILY,
            "action": "publish",
            "snapshot_date": posting_date,
            "directory_sha256": directory_sha256,
            "prior_snapshot_date": prior_snapshot_date,
            "prior_artifact_digest": prior.get("artifact_digest"),
            "changed_regions": changed,
            "reason": "New or updated complete EO BMF snapshot ready for build and publication.",
        }

    return {
        "format": REFRESH_PLAN_FORMAT,
        "family": FAMILY,
        "action": "publish",
        "snapshot_date": posting_date,
        "directory_sha256": directory_sha256,
        "prior_snapshot_date": None,
        "prior_artifact_digest": None,
        "changed_regions": list(REGIONS),
        "reason": "Initial complete EO BMF snapshot ready for build and publication.",
    }


def select(generation: Path, selection_path: Path) -> dict:
    """Record ``generation`` as the local selection only after it rechecks; a failure keeps the previous file."""
    selected = describe_generation(generation)
    selected["selected_at"] = datetime.now(UTC).isoformat(timespec="seconds")
    selection_path = Path(selection_path)
    selection_path.parent.mkdir(parents=True, exist_ok=True)
    pending = selection_path.with_name(selection_path.name + ".pending")
    pending.write_text(json.dumps(selected, indent=2, sort_keys=True) + "\n")
    os.replace(pending, selection_path)
    return selected


def main(argv: Sequence[str] | None = None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    acquisition = commands.add_parser("acquire", help="Retain the directory page and the regional files")
    acquisition.add_argument("--output-dir", required=True, type=Path)
    acquisition.add_argument("--captures-out", required=True, type=Path)
    candidate = commands.add_parser("build", help="Build one complete snapshot generation from retained originals")
    candidate.add_argument("--captures", required=True, type=Path)
    candidate.add_argument("--output-dir", required=True, type=Path)
    candidate.add_argument("--archive-root", type=Path)
    candidate.add_argument("--read-index", type=Path)
    selection = commands.add_parser("select", help="Record a rechecked generation as the local selection")
    selection.add_argument("--generation", required=True, type=Path)
    selection.add_argument("--selection", required=True, type=Path)
    published_state = commands.add_parser(
        "published-state",
        help="Read the currently published irs-eo-bmf state from publication.v2.json and its pinned region table",
    )
    published_state.add_argument("--live-index", required=True, type=Path)
    published_state.add_argument("--base-url")
    published_state.add_argument("--local-root", type=Path)
    published_state.add_argument("--prior-mirror-dir", type=Path)
    published_state.add_argument("--expect-prior")
    published_state.add_argument("--user-agent", default=DEFAULT_USER_AGENT)
    published_state.add_argument("--out", type=Path)
    refresh = commands.add_parser(
        "assess-refresh",
        help="Validate completeness, freshness, and consistency against prior published state",
    )
    refresh.add_argument("--captures", required=True, type=Path)
    refresh.add_argument("--prior", type=Path)
    refresh.add_argument("--out", type=Path)
    args = parser.parse_args(argv)
    if args.command == "acquire":
        captures = acquire(args.output_dir)
        args.captures_out.parent.mkdir(parents=True, exist_ok=True)
        args.captures_out.write_text(json.dumps(captures, indent=2, sort_keys=True) + "\n")
        print(json.dumps(captures, sort_keys=True))
    elif args.command == "build":
        artifact, evidence = build(
            json.loads(args.captures.read_bytes()),
            args.output_dir,
            archive_root=args.archive_root,
            read_index=args.read_index,
        )
        print(
            json.dumps(
                {
                    "generation": str(args.output_dir / "generation"),
                    "evidence": str(evidence),
                    "pin": artifact.pin.as_dict(),
                },
                sort_keys=True,
            )
        )
    elif args.command == "select":
        print(json.dumps(select(args.generation, args.selection), sort_keys=True))
    elif args.command == "published-state":
        state = read_published_state(
            args.live_index.read_bytes(),
            base_url=args.base_url,
            local_root=args.local_root,
            prior_mirror_dir=args.prior_mirror_dir,
            expect_prior=args.expect_prior,
            user_agent=args.user_agent,
        )
        if args.out is not None:
            args.out.parent.mkdir(parents=True, exist_ok=True)
            args.out.write_text(json.dumps(state, indent=2, sort_keys=True) + "\n")
        print(json.dumps(state, sort_keys=True))
    else:
        prior = json.loads(args.prior.read_bytes()) if args.prior is not None else None
        plan = assess_refresh(json.loads(args.captures.read_bytes()), prior=prior)
        if args.out is not None:
            args.out.parent.mkdir(parents=True, exist_ok=True)
            args.out.write_text(json.dumps(plan, indent=2, sort_keys=True) + "\n")
        print(json.dumps(plan, sort_keys=True))


if __name__ == "__main__":
    main()
