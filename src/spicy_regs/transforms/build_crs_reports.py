"""Transform: build ``crs_reports.parquet`` from the Congress.gov REST API.

Produces a native subject table keyed on ``report_id`` and ``update_date``,
retaining each captured revision of the report's list metadata.

Incremental discovery uses the prior selected generation's successful crawl
cutoff with overlap, never a maximum timestamp among imported rows. Explicit
reconciliation enumerates the native inventory without a date window. Dedup on
``(report_id, update_date)`` preferring the fresh copy of a repeated revision.
With no prior table it is a full list backfill. Explicit ``detail_limit`` adds a
bounded enrichment pass for selected revisions, which refuses the build on a
contradiction. A ``DetailBudget`` adds the scheduled pass instead: it reads the
page of every report whose latest revision lacks one, and nothing it meets stops
the list refresh. Ordinary refreshes keep qualified detail and its witnesses at
an unchanged native coordinate.
"""

from __future__ import annotations

import json
from collections.abc import Sequence
from contextlib import nullcontext
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from time import monotonic
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from spicy_regs.source_evidence import CaptureEvidence

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
from loguru import logger

from spicy_regs.crs_report_detail import (
    DETAIL_COLUMNS,
    DETAIL_VERSION,
    LIST_SOURCE_FIELDS,
    check_detail_replacement,
    json_text,
    merge_list_refresh,
    qualified_detail,
)
from spicy_regs.sources import r2
from spicy_regs.sources.crs_reports import CrsReportDetailReader, CrsReportsError, CrsReportsReader
from spicy_regs.transforms.government_source_shapes import (
    CRS_DETAIL_WITNESSES_METADATA,
    CRS_SOURCE_SCHEMA,
    GovernmentShapeError,
    encode_kv_json,
    map_subject,
    native_to_legacy_rows,
    write_native_table,
)
from spicy_regs.transforms.parquet_rows import str_or_none

OUTPUT = "crs_reports.parquet"

# Reopen this many days before the selected generation's discovery cutoff.
OVERLAP_DAYS = 3

# Legacy shaping columns mapped to native subjects.
# The report id and source update date identify a retained revision.
COLUMNS = (
    "report_id",
    "title",
    "report_type",
    "status",
    "published_date",
    "update_date",
    "version",
    "url",
    *DETAIL_COLUMNS,
)
_SCHEMA = pa.schema([(c, pa.string()) for c in COLUMNS])


class CrsOperationLimitError(RuntimeError):
    """A declared operation bound was reached before replacing the prior."""


#: The published table's decoded Parquet bytes a build may read, which bounds its memory: the merge holds every row as
#: Python values and peaked at 0.8 GiB for today's 106 MiB, 2.6 GiB at 412 MiB and 3.2 GiB at 516 MiB (2026-12-26,
#: rows repeated). A hosted runner has 16 GiB. Recent months added about 1,000 revisions, or 7 MiB, each.
MAX_PRIOR_BYTES = 512 * 1024 * 1024


@dataclass(frozen=True)
class DetailBudget:
    """What one scheduled refresh may spend on report pages after its list.

    The list named at most 244 revisions in a day and 40 on a usual one (December 2026), so ``reports`` clears any
    day seen and a longer backlog carries over. ``requests`` counts retries and stays under half of api.data.gov's
    published 1,000 an hour. ``seconds`` stops new requests: one page's own retries can otherwise sleep nine minutes.
    """

    reports: int = 300
    requests: int = 450
    seconds: float = 480


class _CrsRequests:
    """Charge all list/detail attempts, including retries and redirects."""

    def __init__(self, maximum: int, list_bytes: int, *, seconds: float | None = None):
        self.maximum, self.list_bytes = maximum, list_bytes
        self.deadline = None if seconds is None else monotonic() + seconds
        self.requests = self.received_list_bytes = 0

    def transport(self, inner: httpx.BaseTransport | None, *, listing: bool = False) -> httpx.BaseTransport:
        owner = self

        class Stream(httpx.SyncByteStream):
            def __init__(self, stream):
                self.inner = stream

            def __iter__(self):
                for chunk in self.inner:
                    owner.received_list_bytes += len(chunk)
                    if owner.received_list_bytes > owner.list_bytes:
                        raise CrsOperationLimitError("CRS list response bytes exceed the declared bound; prior preserved")
                    yield chunk

            def close(self):
                self.inner.close()

        class Charged(httpx.BaseTransport):
            def __init__(self):
                self.inner = inner

            def handle_request(self, request):
                if owner.requests >= owner.maximum:
                    raise CrsOperationLimitError("CRS origin requests exceed the declared bound; prior preserved")
                if owner.deadline is not None and monotonic() >= owner.deadline:
                    raise CrsOperationLimitError("CRS detail pass reached its time limit; the rest is read next run")
                owner.requests += 1
                if self.inner is None:
                    self.inner = httpx.HTTPTransport()
                response = self.inner.handle_request(request)
                if listing:
                    response.stream = Stream(response.stream)
                return response

            def close(self):
                if self.inner is not None:
                    self.inner.close()

        return Charged()


def _admit_literal_prior(path: Path, *, max_bytes: int, max_rows: int) -> dict:
    """Bound a single prior subject file before reading it and record its exact identity."""
    from spicy_regs.crs_file_preparation import admit_metadata_pair

    admission = admit_metadata_pair(path, None, max_bytes=max_bytes, max_rows=max_rows)
    return {
        "decoded_bytes": admission["decoded_bytes"],
        "members": [
            {"name": path.name, **{key: member[key] for key in ("sha256", "bytes", "rows")}}
            for member in admission["members"]
        ],
    }



def _shape(doc: dict) -> dict:
    """Map the native list fields without giving unrequested detail false values."""
    row = {column: doc.get(field) for column, field in LIST_SOURCE_FIELDS.items()}
    row["version"] = str_or_none(row["version"])
    return {**dict.fromkeys(DETAIL_COLUMNS), "detail_state": "not_requested",
            "detail_attempt_state": "not_requested", **row}


def _discovery_state(evidence: CaptureEvidence | None) -> dict:
    """Only the selected prior's retained crawl can establish live progress."""
    return (evidence.inherited_event("crs-discovery") or {}) if evidence is not None else {}


def _apply_detail(row: dict, outcome: dict) -> None:
    """Attach compatible detail and preserve the list's publishDate.

    Agreement between API records does not verify the date printed on the retained edition.
    A higher detail_version can accompany an older publishDate. The publisher's summary can contain body text.
    """
    if outcome["state"] == "revision_mismatch":
        raise GovernmentShapeError(f"CRS detail revision mismatch; prior preserved: {outcome['error']}")
    if any(field in outcome["report"] and row.get(column) is not None
           and outcome["report"][field] != row[column] for column, field in
           (("title", "title"), ("report_type", "contentType"), ("status", "status"),
            ("published_date", "publishDate"))):
        raise GovernmentShapeError("CRS incompatible list/detail metadata; prior preserved")
    check_detail_replacement(row, outcome["report"])
    detail = qualified_detail(outcome["report"], outcome["witnesses"])
    candidate = {**row, **detail}
    candidate.pop(DETAIL_VERSION, None)
    map_subject("crs_reports", candidate)
    row.update(detail)
    row[DETAIL_VERSION] = outcome["version"]


def _record_failed_attempt(row: dict, error: str, witnesses: list[dict]) -> None:
    """Note the attempt beside whatever detail the row already holds; it is retried next time."""
    row.update(detail_attempt_state="failed", detail_error=error, detail_attempt_witness_json=json_text(witnesses))


def _refresh_details(merged: dict, budget: DetailBudget, evidence: CaptureEvidence, *,
                     api_key: str | None, transport) -> dict:
    """The scheduled pass: read the page of each report whose latest revision lacks one, newest first.

    Nothing here raises except a failure to retain an original. A page that is refused, late or contradicts its list
    row is recorded on that row; a refused key, the request bound or the time limit ends the pass. The list and the
    page are two reads, so a page may already state the report's next revision: that row waits for the next list and
    counts as a failure only when it was already waiting.
    """
    from spicy_docs.transport.credentials import CredentialRefusedError

    latest = {row["report_id"]: row for _, row in sorted(merged.items())}
    pending = [row for row in latest.values()
               if row.get("detail_state") != "ok" or row.get("detail_attempt_state") != "ok"]
    # Newest first; rows never tried come before retries, so a page that keeps failing cannot hold up the rest.
    pending.sort(key=lambda row: row["update_date"], reverse=True)
    pending.sort(key=lambda row: row.get("detail_attempt_state") == "failed")
    requests = _CrsRequests(budget.requests, 1, seconds=budget.seconds)
    reader = CrsReportDetailReader(evidence=evidence, api_key=api_key, transport=requests.transport(transport))
    attempted = failed = waiting = 0
    stopped = None
    for row in pending[:budget.reports]:
        retried = row.get("detail_attempt_state") == "failed"
        try:
            outcome = reader.read(row)
        except CrsOperationLimitError as error:
            stopped = str(error)
            break
        except (CredentialRefusedError, CrsReportsError) as error:  # A refused key, or none.
            stopped, failed = str(error), failed + 1
            break
        attempted += 1
        error = outcome["error"]
        if outcome["state"] != "failed":
            try:
                _apply_detail(row, outcome)
                continue
            except (GovernmentShapeError, FileNotFoundError) as refusal:
                error = str(refusal)
        _record_failed_attempt(row, error, outcome["witnesses"])
        if outcome["state"] == "revision_mismatch" and not retried:
            waiting += 1
        else:
            failed += 1
        logger.warning("CRS reports: {} page not attached: {}", row["report_id"], error)
    if stopped:
        logger.warning("CRS reports: detail pass stopped after {:,} pages: {}", attempted, stopped)
    return {"detail_selected": len(pending), "detail_attempted": attempted, "detail_failed": failed,
            "detail_waiting": waiting, "detail_left": len(pending) - attempted, "detail_stopped": stopped,
            "detail_requests": requests.requests}


def build_crs_reports(
    output_dir: Path, *, since: date | None = None, evidence: CaptureEvidence | None = None,
    detail_limit: int = 0, detail_api_key: str | None = None, detail_transport=None, retry_completed: bool = False,
    retained_details: dict[str, tuple[Path, str]] | None = None, refresh_list: bool = True,
    reconcile: bool = False, coverage: dict | None = None,
    detail_reports: Sequence[str] | None = None, latest: bool = False,
    prior_subject: Path | None = None,
    max_prior_bytes: int = MAX_PRIOR_BYTES, max_prior_rows: int = 100000,
    max_requests: int = 10000, max_list_bytes: int = 128 * 1024 * 1024,
    max_list_rows: int = 100000, list_transport: httpx.BaseTransport | None = None,
    detail_budget: DetailBudget | None = None,
) -> Path:
    """Build ``crs_reports.parquet`` (incremental merge with the prior table)."""
    if any(type(value) is not int or value < 1
           for value in (max_prior_bytes, max_prior_rows, max_list_bytes, max_list_rows)):
        raise ValueError("CRS table, receipt and list bounds must be positive integers")
    # 100 bounds the origin requests of one call; a pass over retained originals makes none.
    most_details = 100 if retained_details is None else max_prior_rows
    if type(detail_limit) is not int or not 0 <= detail_limit <= most_details:
        raise ValueError(f"detail_limit must be an integer between 0 and {most_details}")
    if type(max_requests) is not int or max_requests < 0:
        raise ValueError("CRS max_requests must be a nonnegative integer")
    if reconcile and (since is not None or not refresh_list):
        raise ValueError("CRS reconciliation requires a list refresh without a date window")
    if not refresh_list and since is not None:
        raise ValueError("CRS detail-only selection cannot also select a date window")
    if detail_reports is not None and (refresh_list or not detail_reports or len(detail_reports) > detail_limit):
        raise ValueError("An explicit detail cohort requires detail-only mode and a limit admitting every selected revision")
    if latest and detail_reports is None:
        raise ValueError("CRS latest selection requires an explicit report cohort")
    if detail_budget is not None and (detail_limit or not refresh_list or evidence is None):
        raise ValueError("The scheduled detail pass follows a list refresh, retains evidence and takes no detail_limit")
    if (retry_completed or retained_details is not None) and not detail_limit:
        raise ValueError("CRS detail retry or retained originals require a positive detail limit")

    out_file = output_dir / OUTPUT
    prior_file = prior_subject or output_dir / "_crs_prior.parquet"
    prior_admission = None

    def admit_prior(subject: Path) -> None:
        from spicy_regs.crs_file_preparation import select_revisions

        nonlocal prior_admission
        prior_admission = _admit_literal_prior(subject, max_bytes=max_prior_bytes, max_rows=max_prior_rows)
        if evidence is not None:
            evidence.event("crs-prior-admission", **prior_admission)
        if detail_reports is not None:
            select_revisions(pq.read_table(subject, columns=["report_id", "update_date"]).to_pylist(),
                             detail_reports, latest=latest)

    # 1. Pull the prior table (best effort — absence just means full backfill).
    if prior_subject is not None and not prior_subject.is_file():
        raise ValueError("CRS explicitly selected prior subject is missing")
    have_prior = prior_file.exists() or (prior_subject is None and r2.download(OUTPUT, prior_file))
    if not refresh_list and (not have_prior or not detail_limit):
        raise ValueError("A detail-only build requires a selected local prior and positive detail_limit")
    if have_prior:
        admit_prior(prior_file)
        # Undated prior rows cannot be assigned revision identities. Preserve the
        # prior and refuse before merging, rather than inventing a date.
        if ("update_date" not in pq.read_schema(prior_file).names
                or pq.read_table(prior_file, columns=["update_date"])["update_date"].null_count):
            raise GovernmentShapeError("crs_reports: prior revisions require update_date; prior preserved")
        logger.info("CRS reports: merging against prior table {}", prior_file)
    else:
        logger.info("CRS reports: no prior table found — full backfill")

    # Capture before discovery. A crawl is observed pages, not an atomic snapshot.
    # The selected generation owns this cursor: a failed conversion cannot adopt it.
    discovered_at = datetime.now(UTC).isoformat()
    state = _discovery_state(evidence)
    explicit_window = since is not None
    if since is None and not reconcile and state.get("cursor"):
        since = datetime.fromisoformat(state["cursor"]).date() - timedelta(days=OVERLAP_DAYS)
    logger.info("CRS reports: list refresh={}, window starts {}", refresh_list, since or "the beginning")

    # 3. Fetch + shape into merged rows.
    requests = _CrsRequests(max_requests, max_list_bytes)
    reader = CrsReportsReader(since=since, evidence=evidence, transport=requests.transport(list_transport, listing=True))
    records = []
    if refresh_list:
        for doc in reader.iter_records():
            if len(records) >= max_list_rows:
                raise CrsOperationLimitError("CRS list rows exceed the declared bound; prior preserved")
            records.append((_shape(doc), frozenset(doc)))
    list_rows = len(records)
    # One bounded table pass owns the source-specific merge. It distinguishes
    # unrequested detail from authoritative explicit null/empty values.
    merged = {(row["report_id"], row["update_date"]): {**dict.fromkeys(COLUMNS), **row}
              for row in native_to_legacy_rows("crs_reports", prior_file)} if have_prior else {}
    version_corrections = 0
    for row, fields in records:
        key = (row["report_id"], row["update_date"])
        witnesses = getattr(reader, "witnesses", {}).get(key)
        if witnesses:
            row["list_witness_json"] = json_text(witnesses)
        prior = merged.get(key)
        if prior:
            source, corrected_version = merge_list_refresh(
                prior, {field: row[column] for column, field in LIST_SOURCE_FIELDS.items() if field in fields})
            row.update({column: source.get(field) for column, field in LIST_SOURCE_FIELDS.items()})
            for name in DETAIL_COLUMNS:
                row[name] = prior.get(name)
            row[DETAIL_VERSION] = prior.get(DETAIL_VERSION)
            old_witnesses = json.loads(prior.get("list_witness_json") or "[]")
            fresh_witnesses = getattr(reader, "witnesses", {}).get(key, [])
            if corrected_version is not None:
                version_corrections += 1
                if evidence is not None:
                    evidence.event("crs-list-version-correction", report_id=key[0], update_date=key[1],
                                   earlier_version=corrected_version, version=source["version"],
                                   detail_version=str(prior[DETAIL_VERSION]),
                                   earlier_table=(prior_admission or {}).get("members"), earlier_witnesses=list(old_witnesses),
                                   witnesses=fresh_witnesses)
            for witness in fresh_witnesses:
                if witness not in old_witnesses:
                    old_witnesses.append(witness)
            row["list_witness_json"] = json_text(old_witnesses) if old_witnesses else None
        merged[key] = row
    details = {"detail_selected": 0, "detail_attempted": 0, "detail_failed": 0}
    if detail_budget is not None:
        assert evidence is not None
        details = _refresh_details(merged, detail_budget, evidence, api_key=detail_api_key, transport=detail_transport)
    if detail_limit:
        from spicy_regs.source_evidence import acquisition_evidence

        latest_revisions = {}
        for key, row in sorted(merged.items()):
            latest_revisions[row["report_id"]] = key
        from spicy_regs.crs_file_preparation import select_revisions

        candidates = (select_revisions(list(merged.values()), detail_reports, latest=latest)
                      if detail_reports is not None else [merged[key] for key in latest_revisions.values()])
        selected = [row for row in candidates if retry_completed
                    or row.get("detail_state") != "ok" or row.get("detail_attempt_state") != "ok"]
        selected = selected[:detail_limit]
        if retained_details is not None and any(row["report_id"] not in retained_details for row in selected):
            raise ValueError("CRS selected detail cohort has missing retained originals")
        context = nullcontext(evidence) if evidence is not None else acquisition_evidence("crs-reports", output_dir=output_dir)
        with context as detail_evidence:
            detail_reader = CrsReportDetailReader(evidence=detail_evidence, api_key=detail_api_key,
                                                 transport=requests.transport(detail_transport), retained=retained_details)
            for selected_row in selected:
                # The shared selector returns a copy. Mutate the retained revision.
                row = merged[(selected_row["report_id"], selected_row["update_date"])]
                outcome = detail_reader.read(row)
                if outcome["state"] == "failed":
                    details["detail_failed"] += 1
                    _record_failed_attempt(row, outcome["error"], outcome["witnesses"])
                    continue
                if outcome["state"] == "revision_mismatch":
                    detail_evidence.event("crs-detail-revision-mismatch", report_id=row["report_id"],
                                          update_date=row["update_date"], witnesses=outcome["witnesses"])
                _apply_detail(row, outcome)
        details.update(detail_selected=len(candidates), detail_attempted=len(selected))
    rows = sorted(merged.values(), key=lambda row: (row["update_date"] or "", row["report_id"] or ""), reverse=True)
    mapped: list[dict] = []
    detail_witnesses: dict[str, str] = {}
    for row in rows:
        if row.get("update_date") in (None, ""):
            raise GovernmentShapeError("crs_reports: update_date is required")
        paged = row.pop(DETAIL_VERSION, None)
        subject = map_subject("crs_reports", row)
        subject[DETAIL_VERSION] = None if paged is None else int(paged)
        mapped.append(subject)
        if (witness := row.get("detail_witness_json")) is not None:
            stamp = subject["update_date"].astimezone(UTC).isoformat().replace("+00:00", "Z")
            detail_witnesses[f"{subject['report_id']}@{stamp}"] = str(witness)
    mapped.sort(key=lambda row: (row["update_date"], row["report_id"]), reverse=True)
    metadata = {CRS_DETAIL_WITNESSES_METADATA: encode_kv_json(detail_witnesses)} if detail_witnesses else None
    # Atomically replace only after every source-specific compatibility check.
    write_native_table(mapped, out_file, CRS_SOURCE_SCHEMA, metadata=metadata)
    logger.info("CRS reports: read {:,} list rows; prepared {:,} retained revisions", list_rows, len(mapped))

    # Housekeeping: drop scratch files so they aren't mistaken for outputs.
    if prior_file != prior_subject:
        prior_file.unlink(missing_ok=True)

    total = pq.ParquetFile(out_file).metadata.num_rows
    logger.info("CRS reports: {:,} rows", total)
    retained_failed_details = sum(row.get("detail_attempt_state") == "failed" for row in rows)
    status = {"discovery": "complete" if refresh_list else "not_requested",
              "scope": "detail-cohort" if not refresh_list else "native-inventory" if reconcile or since is None else "date-window",
              "since": str(since) if since is not None else None,
              "listed": list_rows, "list_version_corrections": version_corrections, **details,
              "retained_detail_failed": retained_failed_details,
              "table_generation": "prepared", "atomic_snapshot": False,
              "whole_history_complete": False, "origin_requests": requests.requests + details.get("detail_requests", 0),
              "prior_inputs": prior_admission,
              "list_response_bytes": requests.received_list_bytes}
    if coverage is not None:
        coverage.update(status)
    if evidence is not None:
        evidence.event("acquisition-coverage", **status)
        # An explicit archive/window import or detail-only pass carries live state
        # forward unchanged. Metadata rows never create or move the live cursor.
        cursor = discovered_at if refresh_list and not explicit_window else state.get("cursor")
        evidence.event("crs-discovery", cursor=cursor, since=status["since"],
                       mode="reconcile" if reconcile else "explicit-window" if explicit_window else
                            "refresh" if refresh_list else "detail-only")
    return out_file
