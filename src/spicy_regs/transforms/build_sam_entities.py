"""Transform: build ``sam_entities.parquet`` from the SAM.gov Entity API (v4).

Produces a native subject table keyed on ``(uei, entity_eft_indicator)`` --
one row per registration, since an entity registers once per EFT indicator -- the
federal entity registry anchoring organization/entity resolution across the corpus.

**Incremental and bounded.** Best-effort download the prior table; fetch a
bounded window of active registrations (``max_records``); dedup the union on
the registration key preferring the fresh row. A first run seeds the table where later runs
refresh and extend it, and a full backfill is never triggered implicitly —
raise ``max_records`` (and widen the year range) deliberately for a wider pull.

**Coverage mechanism (``mode``).** The default ``"extract"`` fetches via SAM's
bulk async extract (``format=json``), one request per ``registrationDate``
year, each returning up to 1M records — full coverage of the ~765K active
registry is reachable within the 1,000 req/day key budget (≈20 year-window
requests) rather than the ~76,000 paginated requests a 10-record synchronous
page would need. The ``"partition"`` fallback walks the paginated endpoint with
adaptive date-window subdivision (see :mod:`spicy_docs.sources.sam`).
Both are bounded by ``max_records`` and the ``[since_year, until_year]`` range,
so a scheduled run advances coverage and the merge accretes it across runs.

**Retirement.** An unbounded extract year is SAM's complete active set for that
``registrationDate`` year, so it replaces that year's rows: a registration the
year no longer holds (expired, or no longer active) is retired and journaled
as a ``rows-retired`` event that qualification reconciles against the removals.
Before this, the merge only accreted; on 2026-09-26 the table held 62 more 2002
and 18 more 2003 registrations than SAM then counted active. A bounded run
(``max_records``) or the partition walk retires nothing.

Every column comes from the ``/entities`` payload: no per-entity detail
fetches.
"""

from __future__ import annotations

import hashlib
import json
import re
import time
from collections.abc import Mapping, Sequence
from datetime import date, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING, Any

import pyarrow as pa
import pyarrow.parquet as pq
from loguru import logger

from spicy_regs.parquet_layout import BufferedParquetWriter
from spicy_regs.transforms.parquet_rows import str_or_none
from spicy_regs.env_values import first_env
from spicy_regs.sources import r2
from spicy_regs.transforms.government_source_shapes import (
    SUBJECT_SCHEMAS,
    ensure_native_prior,
    map_subject,
    write_duckdb_native,
)

if TYPE_CHECKING:
    from spicy_regs.source_evidence import CaptureEvidence

# Env vars checked in order for the api.data.gov key. SAM.gov needs a key that is
# specifically associated with a SAM.gov account holding the Entity API role, so
# the SAM-dedicated var is preferred first; a generic api.data.gov key (which
# works against regulations.gov / Congress.gov) is only a fallback and returns a
# bare 404 here if it isn't SAM-authorized.
SAM_API_KEY_ENV_VARS = (
    "SAM_API_KEY",
    "API_GOV",  # the shared api.data.gov key, under the name RefSpec/.env uses
    "DATA_GOV_API_KEY",
    "REGULATIONS_GOV_API_KEY",
)

#: A registration's key: one entity registers once per EFT indicator.
IDENTITY = ("uei", "entity_eft_indicator")

# Earliest registrationDate year the extract windows and the daily rotation cover.
# SAM's active registrations by year (entity API counts, 2026-09-26): none in
# 1970-1995, 2 in 1996, 194 in 1997, 830 in 1998, 857 in 1999. The old floor of
# 2000 left those 1,883 unread. Earlier outliers keep their entity rows,
# but their dates are outside the supported registration history.
MIN_REGISTRATION_YEAR = 1996

# Monotonic seconds, from the run's first extract trigger, that all of its extracts
# may take: each year's reader waits only what is left, and a year with none left
# is refused before its trigger. SpicyDocs abandons a trigger still generating after
# 50 minutes and re-triggers, at most three times (sam_extract.EXTRACT_ATTEMPT_WAIT:
# normal files are ready within 3.5 minutes, the 2026 year within 21-46, and stalled
# jobs never). 150 minutes lets the slowest year survive two stalls and leaves 15 of
# rollup-sam-entities.yml's 165 for setup, download, merge and upload. A scheduled
# run fetches one year; a multi-year dispatch shares this wait, so it refuses rather
# than being cancelled by the job.
EXTRACT_MAX_WAIT = 150 * 60.0

#: Retained bytes allowed for one year's extract response when evidence is on;
#: the 2026 registration-year extract above is 71.5 MB gzip.
EXTRACT_RETENTION_BYTES = 2 * 1024**3

# The paged walk's per-request budget: the same retry margin the old local
# reader carried, with the paged reader's own page/byte bounds.
PAGED_BUDGET = None  # built lazily beside the reader that needs it


def _resolve_sam_api_key() -> str:
    """The first api.data.gov key set in :data:`SAM_API_KEY_ENV_VARS`; a missing key refuses."""
    if key := first_env(SAM_API_KEY_ENV_VARS):
        return key
    from spicy_docs.sources.sam_extract import SamExtractError

    raise SamExtractError("SAM entities require a SAM-authorized API key; set SAM_API_KEY")


def _extract_years(since_year: int | None, until_year: int | None, year_windows: bool) -> list[int | None]:
    """The ``registrationDate`` years one extract run requests, oldest first; ``[None]`` is the whole registry."""
    if not year_windows:
        return [None]
    first = since_year if since_year is not None else MIN_REGISTRATION_YEAR
    return list(range(first, (until_year if until_year is not None else date.today().year) + 1))


# Bounded batch size for streaming transformed rows into ``_sam_new.parquet``.
_WRITE_BATCH_ROWS = 5_000
# API v4-only columns absent from Public V2 monthly flat files; preserved via COALESCE on merge.
_PUBLIC_V2_PRESERVE_PRIOR_COLS = ("entity_type_desc", "profit_structure_desc")
# Internal ranking columns stored only in ``_sam_new.parquet`` for out-of-core DuckDB dedup.
_RANK_FIELDS = (
    ("_last_update_date", pa.string()),
    ("_activation_date", pa.string()),
    ("_completeness", pa.int32()),
    ("_row_sha256", pa.string()),
)
# Anti-skip cap: refuse >1% same-day duplicate credit on large extracts (>100 credited rows).
_MAX_SAME_DAY_CREDIT_MIN = 100


_EMAIL_PATTERN = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
_SCHEME_PREFIX_PATTERN = re.compile(r"^[A-Za-z][A-Za-z0-9+.-]*://")
_URL_USERINFO_PATTERN = re.compile(r"^[A-Za-z][A-Za-z0-9+.-]*://[^/?#]*@")
_URL_WS_CHARS = " \t\r\n"


def _normalize_eft(value: object) -> str | None:
    """Normalize blank/whitespace EFT indicators to ``None`` so keys never split on ``''`` vs ``NULL``."""
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def clean_entity_url(value: object) -> str | None:
    """Scrub blank values, ``mailto:`` links, emails, and userinfo URLs from ``entity_url`` without crashing on brackets."""
    if value is None:
        return None
    text = str(value).strip(_URL_WS_CHARS)
    if not text:
        return None
    if text.lower().startswith("mailto:"):
        return None
    if _EMAIL_PATTERN.search(text) or _URL_USERINFO_PATTERN.match(text):
        return None
    if not _SCHEME_PREFIX_PATTERN.match(text) and "@" in text:
        return None
    return text


def clean_entity_url_sql(expr: str) -> str:
    """Return a DuckDB SQL expression matching :func:`clean_entity_url` on ASCII whitespace."""
    trimmed = f"TRIM({expr}, E' \\t\\r\\n')"
    return (
        f"CASE WHEN {expr} IS NULL OR {trimmed} = '' "
        f"OR LOWER({trimmed}) LIKE 'mailto:%' "
        f"OR regexp_matches({trimmed}, '{_EMAIL_PATTERN.pattern}') "
        f"OR regexp_matches({trimmed}, '{_URL_USERINFO_PATTERN.pattern}') "
        f"OR (NOT regexp_matches({trimmed}, '{_SCHEME_PREFIX_PATTERN.pattern}') AND strpos({trimmed}, '@') > 0) "
        f"THEN NULL ELSE {trimmed} END"
    )


def _normalized_registration_key(record: Mapping[str, Any]) -> tuple[str, str | None]:
    from spicy_docs.sources.sam_extract import validate_entity

    uei = validate_entity(record)
    reg = record["entityRegistration"]
    return uei, _normalize_eft(reg.get("entityEFTIndicator"))


def _populated_field_count(value: Any) -> int:
    """Count populated scalar leaves so tie-breaks deterministically prefer fuller records."""
    if value is None or value == "":
        return 0
    if isinstance(value, Mapping):
        return sum(_populated_field_count(item) for item in value.values())
    if isinstance(value, (list, tuple)):
        return sum(_populated_field_count(item) for item in value)
    return 1


def _registration_day(value: str | None) -> str | None:
    """Preserve legacy registrations back to the start of the supported series."""
    if value and value[:4].isdigit() and int(value[:4]) < MIN_REGISTRATION_YEAR:
        return None
    return value


def _version_rank(record: Mapping[str, Any]) -> tuple[str, str, str, int, str]:
    reg = record.get("entityRegistration") or {}
    updated = str(reg.get("lastUpdateDate") or "")
    activation = _registration_day(reg.get("activationDate")) or ""
    expiration = str(reg.get("registrationExpirationDate") or "")
    completeness = _populated_field_count(record)
    canonical = json.dumps(record, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    return (updated, activation, expiration, completeness, digest)


def _record_sha256(record: Mapping[str, Any]) -> str:
    canonical = json.dumps(record, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return "sha256:" + hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _is_pre_cutoff_date(value: str, cutoff: str | None) -> bool:
    if not value or cutoff is None:
        return False
    try:
        parsed = date.fromisoformat(value[:10])
    except ValueError:
        return False
    return parsed.isoformat() < cutoff


def dedup_sam_records(
    records: Sequence[dict],
    *,
    trigger_day: date | None = None,
) -> tuple[list[dict], list[dict], list[dict]]:
    """Deduplicate SAM records by ``(uei, normalized_eft)``, resolving same-day ties cleanly.

    Returns ``(kept_records, superseded_credits, same_day_deduped)``. Identical
    repeats collapse silently; differing versions at distinct ``lastUpdateDate``
    values keep the newest (and credit concurrent pre-cutoff renewals matching
    ``spicy_docs.sources.sam_extract._concurrent_superseded``); differing
    versions sharing the same ``lastUpdateDate`` keep the deterministically
    highest-ranked record (activation, expiration, completeness, SHA-256) and
    record the collapsed conflict in ``same_day_deduped``. Each entry sets
    ``credited=True`` only when its ``lastUpdateDate`` is non-empty and strictly
    before ``trigger_day - 1 day`` (so missing/in-flight rows can never mask a
    dropped UEI against ``totalRecords``).
    """
    from spicy_docs.sources.sam_extract import _concurrent_superseded

    cutoff = (trigger_day - timedelta(days=1)).isoformat() if trigger_day is not None else None
    grouped: dict[tuple[str, str | None], list[dict]] = {}
    for record in records:
        key = _normalized_registration_key(record)
        held = grouped.setdefault(key, [])
        if record not in held:
            held.append(record)

    kept_by_key: dict[tuple[str, str | None], list[dict]] = {}
    same_day_deduped: list[dict] = []
    for key, held in grouped.items():
        if len(held) == 1:
            kept_by_key[key] = held
            continue
        by_updated: dict[str, list[dict]] = {}
        for record in held:
            updated = str((record.get("entityRegistration") or {}).get("lastUpdateDate") or "")
            by_updated.setdefault(updated, []).append(record)
        winners_by_date: list[dict] = []
        for updated in sorted(by_updated):
            bucket = by_updated[updated]
            bucket.sort(key=_version_rank)
            winner = bucket[-1]
            winners_by_date.append(winner)
            winner_sha = _record_sha256(winner)
            for loser in bucket[:-1]:
                loser_sha = _record_sha256(loser)
                credited = winner_sha != loser_sha and _is_pre_cutoff_date(updated, cutoff)
                same_day_deduped.append(
                    {
                        "uei": key[0],
                        "eft_indicator": key[1],
                        "last_update": updated or None,
                        "winner_sha256": winner_sha,
                        "dropped_sha256": loser_sha,
                        "credited": credited,
                        "reason": "deterministic_same_day_tie_break",
                    }
                )
        kept_by_key[key] = winners_by_date

    superseded = (
        _concurrent_superseded(kept_by_key, trigger_day) if trigger_day is not None else []
    )
    kept = [held[-1] for held in kept_by_key.values()]
    return kept, superseded, same_day_deduped


def _journal_auth_refusal(evidence: CaptureEvidence | None, start_offset: int) -> int | None:
    """Return HTTP 401/403 status if recorded in ``evidence`` after ``start_offset``."""
    if evidence is None:
        return None
    journal_path = evidence.artifact_dir / "journal.jsonl"
    if not journal_path.is_file():
        return None
    with journal_path.open("rb") as stream:
        stream.seek(start_offset)
        for raw_line in stream:
            try:
                event = json.loads(raw_line)
            except ValueError:
                continue
            status = event.get("status_code")
            if status in (401, 403):
                return int(status)
    return None


def _make_extract_iterator(extractor_cls, **kwargs):
    """Wrap the real ``SamBulkExtract`` to dedup same-day duplicates; leave test fakes untouched."""
    import httpx
    from spicy_docs.sources import sam_extract

    if not hasattr(extractor_cls, "_acquire"):
        return extractor_cls(**kwargs)

    class _ResilientSamBulkExtract(extractor_cls):
        def __init__(self, **inner_kwargs) -> None:
            super().__init__(**inner_kwargs)
            self.same_day_deduped: list[dict] = []

        def records(self):
            self._seen = 0
            self.superseded, self.abandoned, self.same_day_deduped = [], [], []
            with httpx.Client(
                timeout=sam_extract.DEFAULT_TIMEOUT,
                follow_redirects=True,
                transport=self.transport,
            ) as client:
                url = sam_extract.extract_entities_url(
                    registration_status=self.registration_status,
                    year=self.year,
                )
                deadline = self.clock() + self.max_wait
                total, records, trigger_day = self._acquire(client, url, deadline)
                kept, superseded, same_day = dedup_sam_records(records, trigger_day=trigger_day)
                self.superseded = superseded
                self.same_day_deduped = same_day
                credited_same_day = [item for item in same_day if item["credited"]]
                if (
                    len(credited_same_day) > _MAX_SAME_DAY_CREDIT_MIN
                    and len(credited_same_day) * 100 > total
                ):
                    raise sam_extract.SamExtractError(
                        f"SAM extract contains {len(credited_same_day):,} credited same-day duplicates "
                        f"(>1% of totalRecords {total:,}); refusing suspicious population"
                    )
                held = len(kept) + len(self.superseded) + len(credited_same_day)
                if held < total:
                    raise sam_extract.SamExtractError(
                        f"SAM extract holds {len(kept):,} registrations, {len(self.superseded):,} concurrent "
                        f"superseded records, and {len(credited_same_day):,} credited pre-cutoff same-day duplicates, "
                        f"fewer than its totalRecords {total:,}"
                    )
                if self.same_day_deduped:
                    logger.warning(
                        "SAM extract: deterministically deduplicated {:,} same-day duplicate record(s)",
                        len(self.same_day_deduped),
                    )
                if self.superseded:
                    logger.info(
                        "SAM extract: {:,} concurrent superseded records credited toward its totalRecords",
                        len(self.superseded),
                    )
                if held > total:
                    logger.info(
                        "SAM extract: {:,} registrations beyond its totalRecords {:,}",
                        held - total,
                        total,
                    )
                for record in kept:
                    if not self._budget_left():
                        return
                    self._seen += 1
                    yield record

    return _ResilientSamBulkExtract(**kwargs)


def _iter_sam_entities(
    *,
    evidence: CaptureEvidence | None = None,
    mode: str,
    registration_status: str,
    since_year: int | None,
    until_year: int | None,
    year_windows: bool,
    max_records: int | None,
    public_v2_filename: str | None = None,
):
    """Yield raw SAM entity dicts through ``extract``, ``partition``, or keyless ``public_v2``.

    ``extract`` drives the spicy-docs bulk extract (one request per
    ``registrationDate`` year) with deterministic same-day deduplication;
    ``partition`` drives the owner's adaptive windowed walk under the reach
    bound; ``public_v2`` downloads the keyless monthly Public V2 UTF-8 ZIP
    (handling double-ZIP layouts and BOF/EOF record counts).
    """
    from collections.abc import Iterator
    from typing import cast

    from spicy_docs.reading.paged_json import PagedJsonBudget, PagedJsonSourceError
    from spicy_docs.sources import sam_extract
    from spicy_docs.sources.sam import RegistrationStatus, SamEntitiesReader, windowed_entities
    from spicy_docs.sources.sam_extract import SamExtractError
    from spicy_docs.transport.credentials import CredentialRefusedError

    if mode not in ("extract", "partition", "public_v2"):
        raise ValueError(f"mode must be 'extract', 'partition', or 'public_v2', got {mode!r}")
    for name, value in (("since_year", since_year), ("until_year", until_year)):
        if value is not None and (type(value) is not int or not 1 <= value <= 9999):
            raise ValueError(f"{name} must be a valid calendar year")
    if (since_year or MIN_REGISTRATION_YEAR) > (until_year or date.today().year):
        raise ValueError("since_year must not exceed until_year")
    if max_records is not None and (type(max_records) is not int or max_records <= 0):
        raise ValueError("max_records must be a positive integer or None")

    journal_path = evidence.artifact_dir / "journal.jsonl" if evidence is not None else None
    journal_offset = journal_path.stat().st_size if journal_path is not None and journal_path.is_file() else 0

    emitted = 0

    def budget_left() -> bool:
        return max_records is None or emitted < max_records

    def emit(records: Iterator[dict]):
        nonlocal emitted
        if not budget_left():
            return
        for record in records:
            emitted += 1
            yield record
            if not budget_left():
                return

    try:
        if mode == "public_v2":
            from spicy_regs.transforms import sam_public_v2

            if evidence is not None:
                evidence.event(
                    "selection",
                    stage="sam",
                    mode=mode,
                    registration_status=registration_status,
                    since_year=since_year,
                    until_year=until_year,
                    year_windows=year_windows,
                    max_records=max_records,
                    public_v2_filename=public_v2_filename,
                )
            transport = (
                None
                if evidence is None
                else evidence.transport(stage="sam-public-v2", max_bytes=EXTRACT_RETENTION_BYTES)
            )
            with TemporaryDirectory(prefix="sam-public-v2-") as scratch:
                archive_path, chosen_name, download_url = sam_public_v2.download_public_v2_archive(
                    Path(scratch) / "public_v2.zip",
                    filename=public_v2_filename,
                    transport=transport,
                )
                if evidence is not None:
                    evidence.event(
                        "sam-public-v2-archive",
                        stage="sam-public-v2",
                        filename=chosen_name,
                        download_url=download_url,
                        byte_size=archive_path.stat().st_size,
                    )
                with sam_public_v2.open_public_v2_data_stream(archive_path) as (data_stream, member_name):
                    emitted_start = emitted
                    try:
                        yield from emit(
                            sam_public_v2.iter_public_v2_entities(
                                data_stream,
                                registration_status=registration_status,
                                since_year=since_year,
                                until_year=until_year,
                            )
                        )
                    finally:
                        if evidence is not None:
                            evidence.event(
                                "sam-public-v2-member",
                                stage="sam-public-v2",
                                member_name=member_name,
                                emitted_records=emitted - emitted_start,
                            )
            return

        api_key = _resolve_sam_api_key()
        if evidence is not None:
            evidence.credential = api_key
            evidence.event("selection", stage="sam", mode=mode, registration_status=registration_status,
                           since_year=since_year, until_year=until_year, year_windows=year_windows,
                           max_records=max_records)

        if mode == "extract":
            years = _extract_years(since_year, until_year, year_windows)
            deadline = time.monotonic() + EXTRACT_MAX_WAIT
            for year in years:
                if not budget_left():
                    return
                left = deadline - time.monotonic()
                if left <= 0:
                    raise SamExtractError(
                        f"SAM extract: the run's {EXTRACT_MAX_WAIT:,.0f} s wait is spent before year {year}; "
                        "nothing is published"
                    )
                extractor = _make_extract_iterator(
                    sam_extract.SamBulkExtract,
                    api_key=api_key,
                    registration_status=registration_status,
                    year=year,
                    max_wait=left,
                    transport=None if evidence is None else evidence.transport(
                        stage=f"sam-extract:{year}", max_bytes=EXTRACT_RETENTION_BYTES
                    ),
                )
                try:
                    yield from emit(extractor.records())
                finally:
                    # Each abandoned trigger, even when the year is then refused, so an audit can
                    # tell a stalled job from a slow file.
                    if evidence is not None:
                        for stalled in extractor.abandoned:
                            evidence.event("sam-extract-abandoned", stage=f"sam-extract:{year}", **stalled)
                        for dup in getattr(extractor, "same_day_deduped", ()):
                            evidence.event("sam-same-day-deduped", stage=f"sam-extract:{year}", **dup)
                # A renewal SAM still holds Active is credited toward the file's count; the journal
                # names each one so an audit can check none was dated on or after the trigger.
                if evidence is not None:
                    for credit in extractor.superseded:
                        evidence.event("sam-superseded-credited", stage=f"sam-extract:{year}", **credit)
            if emitted == 0 and (status := _journal_auth_refusal(evidence, journal_offset)) is not None:
                raise SamExtractError(
                    f"SAM extract failed with HTTP {status} and returned 0 records; verify SAM-specific access"
                )
            return

        # partition: the owner's adaptive windowed walk under the reach bound.
        budget = PagedJsonBudget(
            max_requests=5,
            max_page_bytes=8 * 1024 * 1024,
            timeout_seconds=120.0,
            min_request_interval_seconds=0.2,
        )
        reader = SamEntitiesReader(
            budget=budget,
            api_key=api_key,
            transport=None if evidence is None else evidence.transport(stage="sam-page", max_bytes=budget.max_page_bytes),
        )
        since = date(since_year or MIN_REGISTRATION_YEAR, 1, 1)
        until = date(until_year or date.today().year, 12, 31)
        yield from emit(
            windowed_entities(
                reader,
                registered_from=since,
                registered_to=until,
                registration_status=cast(RegistrationStatus, registration_status),
                max_records=max_records,
            )
        )
        if emitted == 0 and (status := _journal_auth_refusal(evidence, journal_offset)) is not None:
            raise SamExtractError(
                f"SAM partition request failed with HTTP {status} and returned 0 records; verify SAM-specific access"
            )
    except CredentialRefusedError as error:
        status = _journal_auth_refusal(evidence, journal_offset)
        detail = f"HTTP {status}" if status is not None else "authentication/authorization failed"
        raise SamExtractError(f"SAM request refused ({detail}): {error}") from error
    except PagedJsonSourceError as error:
        status = _journal_auth_refusal(evidence, journal_offset)
        if status is not None or "HTTP 401" in str(error) or "HTTP 403" in str(error):
            raise SamExtractError(f"SAM partition request refused: {error}") from error
        raise

OUTPUT = "sam_entities.parquet"

# Bounded default window pulled per run (a scheduled ingest must never attempt a
# full ~hundreds-of-thousands-row backfill). Raise deliberately for a wider pull.
DEFAULT_MAX_RECORDS = 5_000

# Legacy shaping columns mapped to native subjects: 19 columns, all VARCHAR, in a fixed order. ``(uei,
# entity_eft_indicator)`` is the registration key: one entity registers once per EFT
# indicator (187 of 147,038 UEIs in the 2026 registration-year extract). Nested paths (source field) are noted where non-obvious.
COLUMNS = (
    "uei",  # entityRegistration.ueiSAM
    "entity_eft_indicator",  # entityRegistration.entityEFTIndicator; with uei, the registration key
    "cage_code",  # entityRegistration.cageCode
    "legal_business_name",  # entityRegistration.legalBusinessName
    "dba_name",  # entityRegistration.dbaName
    "entity_structure_desc",  # coreData.generalInformation.entityStructureDesc
    "entity_type_desc",  # coreData.generalInformation.entityTypeDesc
    "profit_structure_desc",  # coreData.generalInformation.profitStructureDesc
    "state",  # coreData.physicalAddress.stateOrProvinceCode
    "city",  # coreData.physicalAddress.city
    "zip_code",  # coreData.physicalAddress.zipCode
    "congressional_district",  # coreData.congressionalDistrict
    "primary_naics",  # assertions.goodsAndServices.primaryNaics
    "registration_status",  # entityRegistration.registrationStatus
    "registration_date",  # entityRegistration.registrationDate
    "registration_expiration_date",  # entityRegistration.registrationExpirationDate
    "exclusion_status_flag",  # entityRegistration.exclusionStatusFlag
    "purpose_of_registration_desc",  # entityRegistration.purposeOfRegistrationDesc
    "entity_url",  # coreData.entityInformation.entityURL
)
_SCHEMA = pa.schema([(c, pa.string()) for c in COLUMNS])



def _shape(doc: dict) -> dict:
    """Map one raw SAM.gov entity onto the published column shape.

    Missing nested objects degrade to null rather than raising, so a sparse
    registration (e.g. one with no ``coreData``) still produces a row keyed by
    its UEI.
    """
    from spicy_docs.sources.sam_extract import validate_entity

    validate_entity(doc)
    reg = doc["entityRegistration"]
    core = doc.get("coreData") or {}
    entity_info = core.get("entityInformation") or {}
    address = core.get("physicalAddress") or {}
    zipcode = str_or_none(address.get("zipCode"))
    if zipcode and (str_or_none(address.get("countryCode")) or "").strip().upper() == "USA":
        zipcode = zipcode.strip()
        if re.fullmatch(r"[0-9]{4}", zipcode):
            zipcode = zipcode.zfill(5)
    general = core.get("generalInformation") or {}
    goods = (doc.get("assertions") or {}).get("goodsAndServices") or {}
    return {
        "uei": reg.get("ueiSAM"),
        "entity_eft_indicator": _normalize_eft(reg.get("entityEFTIndicator")),
        "cage_code": reg.get("cageCode"),
        "legal_business_name": reg.get("legalBusinessName"),
        "dba_name": reg.get("dbaName"),
        "entity_structure_desc": general.get("entityStructureDesc"),
        "entity_type_desc": general.get("entityTypeDesc"),
        "profit_structure_desc": general.get("profitStructureDesc"),
        "state": address.get("stateOrProvinceCode"),
        "city": address.get("city"),
        "zip_code": zipcode,
        "congressional_district": str_or_none(core.get("congressionalDistrict")),
        "primary_naics": str_or_none(goods.get("primaryNaics")),
        "registration_status": reg.get("registrationStatus"),
        "registration_date": _registration_day(reg.get("registrationDate")),
        "registration_expiration_date": reg.get("registrationExpirationDate"),
        "exclusion_status_flag": reg.get("exclusionStatusFlag"),
        "purpose_of_registration_desc": reg.get("purposeOfRegistrationDesc"),
        "entity_url": clean_entity_url(entity_info.get("entityURL")),
    }


def build_sam_entities(
    output_dir: Path,
    *,
    evidence: CaptureEvidence | None = None,
    max_records: int | None = DEFAULT_MAX_RECORDS,
    registration_status: str = "A",
    mode: str = "extract",
    since_year: int | None = None,
    until_year: int | None = None,
    year_windows: bool = True,
    public_v2_filename: str | None = None,
) -> Path:
    """Build ``sam_entities.parquet`` (incremental merge with the prior table).

    ``mode`` selects the coverage mechanism (``"extract"`` bulk async extract, the
    default, ``"partition"`` paginated adaptive walk, or keyless ``"public_v2"``
    monthly Public V2 UTF-8 ZIP); ``since_year``/``until_year`` bound the
    ``registrationDate`` window range walked this run. See the module docstring and
    :mod:`spicy_docs.sources.sam_extract` for the full-coverage story.
    """
    import duckdb

    schema = SUBJECT_SCHEMAS["sam_entities"]
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    out_file = output_dir / OUTPUT
    prior_file = output_dir / "_sam_prior.parquet"
    prior_native = output_dir / "_sam_prior_native.parquet"
    new_file = output_dir / "_sam_new.parquet"

    # 1. Pull the prior table (best effort — absence just means a fresh seed).
    have_prior = prior_file.exists() or r2.download(OUTPUT, prior_file)
    try:
        selected_prior = ensure_native_prior("sam_entities", prior_file, prior_native) if have_prior else None
        if selected_prior is not None:
            logger.info("SAM entities: merging against prior table {}", selected_prior)
        else:
            logger.info("SAM entities: no prior table found — seeding a new table")

        # 2. Stream + shape + map in bounded batches into a native "new rows" parquet.
        staging_schema = schema
        for field_name, field_type in _RANK_FIELDS:
            staging_schema = staging_schema.append(pa.field(field_name, field_type))
        iter_kwargs: dict[str, Any] = {
            "evidence": evidence,
            "mode": mode,
            "registration_status": registration_status,
            "since_year": since_year,
            "until_year": until_year,
            "year_windows": year_windows,
            "max_records": max_records,
        }
        if public_v2_filename is not None:
            iter_kwargs["public_v2_filename"] = public_v2_filename

        fetched = 0
        batch: list[dict[str, Any]] = []
        with BufferedParquetWriter(new_file, staging_schema, compression="zstd") as writer:
            for doc in _iter_sam_entities(**iter_kwargs):
                reg = doc.get("entityRegistration") or {}
                mapped = map_subject("sam_entities", _shape(doc))
                mapped["_last_update_date"] = str(reg.get("lastUpdateDate") or "")
                mapped["_activation_date"] = _registration_day(reg.get("activationDate")) or ""
                mapped["_completeness"] = _populated_field_count(doc)
                mapped["_row_sha256"] = _record_sha256(doc)
                batch.append(mapped)
                fetched += 1
                if len(batch) >= _WRITE_BATCH_ROWS:
                    writer.write_table(pa.Table.from_pylist(batch, schema=staging_schema))
                    batch.clear()
            if batch:
                writer.write_table(pa.Table.from_pylist(batch, schema=staging_schema))
                batch.clear()
            elif fetched == 0:
                writer.write_table(staging_schema.empty_table())
        logger.info("SAM entities: fetched {:,} entities this run", fetched)

        # 3. Out-of-core merge of prior + new, normalizing blank EFT indicators to NULL.
        spill_dir = output_dir / ".duckdb_tmp"
        spill_dir.mkdir(exist_ok=True)
        con = duckdb.connect()
        try:
            con.execute("SET memory_limit='4GB'")
            con.execute("SET preserve_insertion_order=false")
            con.execute("SET threads=2")
            con.execute(f"SET temp_directory='{spill_dir}'")

            new_path = str(new_file).replace("'", "''")

            # An unbounded extract year is SAM's whole active set for that year: it replaces the year's rows.
            retire = None
            if mode == "extract" and max_records is None:
                years = _extract_years(since_year, until_year, year_windows)
                retire = "TRUE" if years == [None] else (
                    "substr(CAST(registration_date AS VARCHAR), 1, 4) IN ("
                    + ", ".join(f"'{year}'" for year in years)
                    + ")"
                )
                if selected_prior is not None:
                    prior_path = str(selected_prior).replace("'", "''")
                    retired = [
                        list(row)
                        for row in con.execute(
                            f'SELECT p."uei", NULLIF(TRIM(p."entity_eft_indicator"), \'\') '
                            f"FROM read_parquet('{prior_path}') p WHERE ({retire}) "
                            f"AND NOT EXISTS (SELECT 1 FROM read_parquet('{new_path}') n "
                            f'WHERE n."uei" IS NOT DISTINCT FROM p."uei" '
                            f"AND NULLIF(TRIM(n.\"entity_eft_indicator\"), '') IS NOT DISTINCT FROM "
                            f"NULLIF(TRIM(p.\"entity_eft_indicator\"), '')) ORDER BY 1, 2"
                        ).fetchall()
                    ]
                    logger.info("SAM entities: retiring {:,} registrations the completed years no longer hold", len(retired))
                    if evidence is not None:
                        evidence.event(
                            "rows-retired", stage="sam", table="sam_entities", key=list(IDENTITY), rows=retired,
                            reason="an unbounded extract year is SAM's complete active set for that registrationDate year",
                            scope={"registration_date_years": years},
                        )

            def _select_cols(alias: str | None = None) -> str:
                prefix = f"{alias}." if alias else ""
                parts = []
                for col in schema.names:
                    if col == "entity_eft_indicator":
                        parts.append(f"NULLIF(TRIM({prefix}\"entity_eft_indicator\"), '') AS \"entity_eft_indicator\"")
                    elif col == "registration_date":
                        # Retire by original year first, then guard dates on carried-forward rows too.
                        parts.append(
                            f'CASE WHEN year(TRY_CAST({prefix}registration_date AS DATE)) >= {MIN_REGISTRATION_YEAR} '
                            f'THEN {prefix}registration_date END AS registration_date'
                        )
                    elif col == "entity_url":
                        parts.append(f"{clean_entity_url_sql(f'{prefix}\"entity_url\"')} AS \"entity_url\"")
                    else:
                        parts.append(f'{prefix}"{col}"')
                return ", ".join(parts)

            cols = ", ".join(f'"{c}"' for c in schema.names)
            new_rank = '"_last_update_date", "_activation_date", "_completeness", "_row_sha256"'
            prior_rank = "'' AS \"_last_update_date\", '' AS \"_activation_date\", 0 AS \"_completeness\", '' AS \"_row_sha256\""
            if selected_prior is not None:
                prior_path = str(selected_prior).replace("'", "''")
                if mode == "public_v2":
                    # Preserve API v4-only columns absent from Public V2 monthly flat files.
                    merged_new_parts = []
                    for col in schema.names:
                        if col == "entity_eft_indicator":
                            merged_new_parts.append("NULLIF(TRIM(n.\"entity_eft_indicator\"), '') AS \"entity_eft_indicator\"")
                        elif col == "entity_url":
                            merged_new_parts.append(f"{clean_entity_url_sql('n.\"entity_url\"')} AS \"entity_url\"")
                        elif col in _PUBLIC_V2_PRESERVE_PRIOR_COLS:
                            merged_new_parts.append(f'COALESCE(n."{col}", p."{col}") AS "{col}"')
                        else:
                            merged_new_parts.append(f'n."{col}"')
                    new_select = (
                        f"SELECT {', '.join(merged_new_parts)}, "
                        f"n.\"_last_update_date\", n.\"_activation_date\", n.\"_completeness\", n.\"_row_sha256\", 1 AS _src "
                        f"FROM read_parquet('{new_path}') n "
                        f"LEFT JOIN ("
                        f"SELECT *, ROW_NUMBER() OVER ("
                        f"PARTITION BY \"uei\", \"entity_eft_indicator\" "
                        f"ORDER BY \"registration_expiration_date\" DESC NULLS LAST"
                        f") AS _prn FROM (SELECT {_select_cols()} FROM read_parquet('{prior_path}'))"
                        f") p ON p._prn = 1 AND n.\"uei\" = p.\"uei\" "
                        f"AND NULLIF(TRIM(n.\"entity_eft_indicator\"), '') IS NOT DISTINCT FROM p.\"entity_eft_indicator\""
                    )
                else:
                    new_select = f"SELECT {_select_cols()}, {new_rank}, 1 AS _src FROM read_parquet('{new_path}')"
                union = (
                    f"SELECT {_select_cols()}, {prior_rank}, 0 AS _src FROM read_parquet('{prior_path}') "
                    + (f"WHERE ({retire}) IS NOT TRUE " if retire else "")
                    + f"UNION ALL BY NAME {new_select}"
                )
            else:
                union = f"SELECT {_select_cols()}, {new_rank}, 1 AS _src FROM read_parquet('{new_path}')"
            query = f"""
                SELECT {cols} FROM (
                    SELECT {cols}, ROW_NUMBER() OVER (
                        PARTITION BY "uei", "entity_eft_indicator"
                        ORDER BY _src DESC,
                            "_last_update_date" DESC,
                            "_activation_date" DESC,
                            registration_expiration_date DESC NULLS LAST,
                            registration_date DESC NULLS LAST,
                            "_completeness" DESC,
                            "_row_sha256" DESC,
                            cage_code DESC NULLS LAST,
                            legal_business_name DESC NULLS LAST
                    ) AS _rn
                    FROM ({union})
                    WHERE "uei" IS NOT NULL
                )
                WHERE _rn = 1
                ORDER BY legal_business_name, uei, entity_eft_indicator
            """
            write_duckdb_native(con, query, out_file, schema)
        finally:
            con.close()
        prior_file.unlink(missing_ok=True)
    finally:
        for scratch in (prior_native, new_file):
            scratch.unlink(missing_ok=True)

    total = pq.ParquetFile(out_file).metadata.num_rows
    logger.info("SAM entities: {:,} rows", total)
    return out_file
