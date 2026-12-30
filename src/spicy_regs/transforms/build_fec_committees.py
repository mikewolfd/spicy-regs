"""Build the FEC committee reference table using one shared row mapping.

The fixed all-VARCHAR columns describe committees, not transactions or proven
organization affiliations. Candidate IDs and cycles remain JSON strings.

The default builder requires a completed SpicyDocs traversal, merges it with
the prior R2 table and prefers fresh whole rows for matching committee IDs. With
a prior table the daily run reads only committees whose ``last_file_date`` is
within ``DELTA_DAYS`` of the newest one held (owner decision 53: a few pages, not
the 897-page registry); ``full_walk`` reads the whole registry, which the weekly
run does for committees that change without a filing. Delta runs retain prior-only
rows as observed coverage; a complete ``full_walk`` passing the
``FULL_WALK_RETIRE_MIN_RATIO`` guard retires prior-only committees absent from
the fresh registry. The result is not a frozen
publisher snapshot. Raw capture evidence is retained separately, in a caller-chosen
durable ``capture_dir`` (the receipt wrapper allocates it), and failures leave any
previous output intact.

Call ``write_fec_committee_rows`` for an explicit retained-record slice. Its caller
owns input verification, provenance and coverage. That path makes no HTTP request
or publication and does not merge an independently moving prior table.
"""

from __future__ import annotations

import json
import time
from collections.abc import Generator, Iterable
from datetime import date, timedelta
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory, mkdtemp
from typing import TYPE_CHECKING

import pyarrow as pa
import pyarrow.parquet as pq
from loguru import logger

from spicy_regs.env_values import first_env
from spicy_regs.sources import r2
from spicy_regs.transforms.fec_master_history import write_json
from spicy_regs.transforms.parquet_rows import write_rows
from spicy_regs.transforms.table_merge import merge_local_prior, retired_rows

if TYPE_CHECKING:
    import httpx

API_BASE = "https://api.open.fec.gov/v1"
PER_PAGE = 100
API_KEY_ENV_VARS = ("API_GOV", "DATA_GOV_API_KEY", "FEC_API_KEY", "REGULATIONS_GOV_API_KEY")
_MAX_PAGES = 5_000
_PROGRESS_EVERY = 5_000
# OpenFEC states this key's quota as X-RateLimit-Limit: 60 per rolling minute
# (2026-09-25); runs 36049323173 and 36180816422 paced at 0.25 s got exactly 60
# pages per clock minute, then HTTP 429. SpicyDocs through 0.33.2 does not pace to the
# header, so start requests 1.1 s apart: about 55 a minute, under the window.
_MIN_INTERVAL = 1.1
# ~900 pages at that pace take ~17 minutes; the rollup job is killed at 30
# (_rollup.yml). Stop at 25 so an overrun leaves an incomplete attempt, not a
# killed job, and nothing is published.
_DEADLINE_SECONDS = 25 * 60

#: Re-read this far before the newest held ``last_file_date``: the publisher
#: posts a filing's date a few days after receipt, and the overlap absorbs that.
DELTA_DAYS = 7

#: Minimum fraction of prior rows that a complete ``full_walk`` must return
#: before retiring absent committees. Guards against silent server truncation
#: wiping out the registry while still retiring real purged zombie rows.
FULL_WALK_RETIRE_MIN_RATIO = 0.90

OUTPUT = "fec_committees.parquet"

COLUMNS = (
    "committee_id",
    "name",
    "committee_type",
    "committee_type_full",
    "designation",
    "designation_full",
    "party",
    "party_full",
    "state",
    "treasurer_name",
    "organization_type_full",
    "filing_frequency",
    "first_file_date",
    "last_file_date",
    "cycles_json",
    "candidate_ids_json",
)
_SCHEMA = pa.schema([(c, pa.string()) for c in COLUMNS])


def _resolve_api_key() -> str | None:
    """Resolve the repository's shared api.data.gov key without logging it."""
    return first_env(API_KEY_ENV_VARS)


def _json_array(value: object) -> str:
    """Retain null, empty and malformed source values for receipt conversion."""
    return json.dumps(value, ensure_ascii=False, allow_nan=False)


def _clean_id(value: object) -> object:
    """Strip leading/trailing whitespace from FEC identifier strings."""
    if isinstance(value, str):
        cleaned = value.strip()
        return cleaned or None
    return value


def _shape(doc: dict) -> dict:
    """Map one raw OpenFEC committee onto the published column shape."""
    return {
        "committee_id": _clean_id(doc.get("committee_id")),
        "name": doc.get("name"),
        "committee_type": doc.get("committee_type"),
        "committee_type_full": doc.get("committee_type_full"),
        "designation": doc.get("designation"),
        "designation_full": doc.get("designation_full"),
        "party": doc.get("party"),
        "party_full": doc.get("party_full"),
        "state": doc.get("state"),
        "treasurer_name": doc.get("treasurer_name"),
        "organization_type_full": doc.get("organization_type_full"),
        "filing_frequency": doc.get("filing_frequency"),
        "first_file_date": doc.get("first_file_date"),
        "last_file_date": doc.get("last_file_date"),
        "cycles_json": _json_array(doc["cycles"]) if "cycles" in doc else None,
        "candidate_ids_json": _json_array(doc["candidate_ids"]) if "candidate_ids" in doc else None,
    }


def write_fec_committee_rows(records: Iterable[dict], destination: Path, *, batch_size: int = 2_000) -> Path:
    """Map selected raw OpenFEC rows; replace the output only after full consumption.

    Memory grows with one batch of source rows. Use the fixed Arrow schema
    directly: the ontology writer's scalar coercion would change type handling.
    This preserves source order and duplicates; the default builder deduplicates
    after combining its fresh rows with the prior table.
    """
    return write_rows((_shape(doc) for doc in records), destination, _SCHEMA, batch_size=batch_size)


def iter_fec_committee_records(
    *,
    capture_dir: Path,
    resume: Path | None = None,
    per_page: int = PER_PAGE,
    max_pages: int | None = None,
    api_key: str | None = None,
    transport: httpx.BaseTransport | None = None,
    min_interval: float = _MIN_INTERVAL,
    min_last_file_date: date | None = None,
) -> Generator[dict, None, None]:
    """Yield native committee metadata from one SpicyDocs ``FecClient`` traversal.

    SpicyDocs owns pagination, HTTP retries, header-only credentials and exact raw
    response captures. This adapter selects the complete committee registry, checks
    that identifiers advance without duplication, and retains a per-run page index.
    Only normal iterator exhaustion completes an acquisition. Missing credentials,
    page bounds, changed exact counts, failed requests and a walk still unfinished
    at the run deadline refuse the run.

    Each new attempt gets its own directory under ``capture_dir`` (unused when
    resuming), held by an exclusive lock for the whole walk. It keeps the SpicyDocs
    traversal checkpoint, the blobs, the page index and ``run.json``. A refused
    attempt stays marked incomplete and records a scrubbed ``failure``: the reason
    and, when the refused bytes are safe to keep, their digest. Pass that attempt's
    directory as ``resume`` to continue it: committed pages replay from its blobs
    with no request, then the walk goes on live. A changed query, reader code,
    declared exact count or retained byte, or a second owner, refuses. Source
    traversal is not a frozen publisher snapshot.
    """
    if type(per_page) is not int or per_page <= 0:
        raise ValueError("per_page must be a positive integer")
    if max_pages is not None and (type(max_pages) is not int or max_pages <= 0):
        raise ValueError("max_pages must be a positive integer")
    per_page = min(per_page, PER_PAGE)
    bound = _MAX_PAGES if max_pages is None else min(max_pages, _MAX_PAGES)
    api_key = api_key if api_key is not None else _resolve_api_key()
    if not api_key:
        raise ValueError("FEC committees require an API key; no complete acquisition was attempted")
    try:
        from spicy_docs.reading.refusals import retain_refused_response
        from spicy_docs.sources.fec.catalog import MAX_METADATA_BYTES
        from spicy_docs.sources.fec.client import FecClient, exclusive_run
        from spicy_docs.transport.credentials import failure_reason
    except ModuleNotFoundError as error:
        if error.name == "spicy_docs":
            raise RuntimeError(
                "FEC committees require spicy-regs[source-readers]; run `uv sync --frozen`."
            ) from None
        raise

    params: dict = {"sort": "committee_id", "per_page": per_page, "page": 1}
    if min_last_file_date is not None:
        params["min_last_file_date"] = min_last_file_date.isoformat()

    def records() -> Generator[dict, None, None]:
        if resume is not None:
            run_path = Path(resume)
            # Checked before the lock exists, so a mistyped path creates nothing.
            if not (run_path / "checkpoint.json").is_file():
                raise ValueError(f"{resume} is not a retained committee attempt (no checkpoint.json)")
        else:
            Path(capture_dir).mkdir(parents=True, exist_ok=True)
            run_path = Path(mkdtemp(prefix="committees-", dir=capture_dir))
        run_file = run_path / "run.json"
        state: dict = {
            "status": "incomplete",
            "source": API_BASE + "/committees/",
            "params": params,
            "scope": ("unfiltered source traversal" if min_last_file_date is None
                      else "committees filed since min_last_file_date") + "; no frozen publisher snapshot",
            "max_pages": bound,
            "pages": 0,
            "records": 0,
            "declared_exact_count": None,
            "resumed": resume is not None,
            "replayed_pages": 0,
            "requests": 0,
            "failure": None,
        }
        previous_id = None
        with exclusive_run(run_path):
            if resume is not None and run_file.exists():
                previous = json.loads(run_file.read_text())
                state["previous_runs"] = [*previous.pop("previous_runs", []), previous]
            write_json(run_file, state)
            deadline = time.monotonic() + _DEADLINE_SECONDS
            try:
                with (
                    FecClient(
                        store=run_path / "blobs",
                        api_key=api_key,
                        # Includes room for the provider's three attempts and redirects;
                        # exhausting either request or page budget refuses acquisition.
                        max_requests=bound * 12,
                        min_interval=min_interval,
                        transport=transport,
                    ) as client,
                    (run_path / "pages.jsonl").open("a") as index,
                ):
                    try:
                        for page in client.api("/v1/committees/", params=params, max_pages=bound, resume_dir=run_path):
                            state["pages"] += 1
                            if page["via"] == "retained-checkpoint":
                                state["replayed_pages"] += 1
                            else:
                                index.write(
                                    json.dumps(
                                        {
                                            key: page[key]
                                            for key in (
                                                "request_url",
                                                "resolved_url",
                                                "observed_at",
                                                "media_type",
                                                "via",
                                                "evidence",
                                                "next_url",
                                            )
                                        }
                                        | {"records": len(page["records"])}
                                    )
                                    + "\n"
                                )
                                index.flush()
                            pagination = page["pagination"]
                            if pagination.get("is_count_exact") is True:
                                count = pagination.get("count")
                                if type(count) is not int or count < 0:
                                    raise ValueError("FEC exact committee count must be a nonnegative integer")
                                # The checkpoint refuses any change of this count across replayed and live pages.
                                state["declared_exact_count"] = count
                            for observation in page["records"]:
                                record = observation["metadata"]
                                if not isinstance(record, dict):
                                    raise ValueError("FEC committee record must be an object")
                                committee_id = record.get("committee_id")
                                if not isinstance(committee_id, str) or not committee_id:
                                    raise ValueError("FEC committee record omitted its identifier")
                                if previous_id is not None and committee_id <= previous_id:
                                    raise ValueError("FEC committee identifiers repeated or ceased increasing")
                                previous_id = committee_id
                                state["records"] += 1
                                if state["records"] % _PROGRESS_EVERY == 0:
                                    logger.info("FEC committees: {:,} observed so far", state["records"])
                                yield record
                            if page["next_url"] is not None and time.monotonic() > deadline:
                                raise TimeoutError(
                                    f"FEC committees traversal passed its {_DEADLINE_SECONDS // 60}-minute deadline "
                                    f"after {state['pages']:,} pages; the attempt is incomplete"
                                )
                        if state["declared_exact_count"] not in (None, state["records"]):
                            raise ValueError("FEC observed committees disagree with the declared exact count")
                        state["status"] = "complete"
                    finally:
                        state["requests"] = client.http.request_count
            except Exception as error:
                state["failure"] = {
                    "reason": failure_reason(error, api_key),
                    "refusal": retain_refused_response(
                        error, store=run_path / "blobs", max_bytes=MAX_METADATA_BYTES, credential=api_key
                    ),
                }
                raise
            finally:
                write_json(run_file, state)
        logger.info("FEC committees: {:,} observed; evidence at {}", state["records"], run_path)

    return records()


def _prior_max_last_file_date(prior_file: Path) -> date | None:
    """The newest ``last_file_date`` the prior table holds, or ``None``."""
    import duckdb

    path = str(prior_file).replace("'", "''")
    row = duckdb.sql(f"SELECT max(last_file_date) FROM read_parquet('{path}')").fetchone()
    try:
        return date.fromisoformat(str(row[0])[:10]) if row and row[0] else None
    except ValueError:
        return None


def build_fec_committees(
    output_dir: Path, *, capture_dir: Path, full_walk: bool = False, resume: Path | None = None
) -> Path:
    """Merge a completed walk; retain its raw evidence under ``capture_dir``.

    ``capture_dir`` is durable storage the caller chose (the receipt wrapper
    allocates it outside this build directory). ``resume`` continues a refused
    attempt directory found there; see ``iter_fec_committee_records``.
    """
    import duckdb

    output_dir.mkdir(parents=True, exist_ok=True)
    out_file = output_dir / OUTPUT
    prior_file = output_dir / "_fec_prior.parquet"

    have_prior = prior_file.exists() or r2.download(OUTPUT, prior_file)
    if have_prior:
        logger.info("FEC committees: merging against prior table {}", prior_file)
    else:
        logger.info("FEC committees: no prior table found — clean build")

    newest = None if full_walk or not have_prior else _prior_max_last_file_date(prior_file)
    since = None if newest is None else newest - timedelta(days=DELTA_DAYS)
    logger.info("FEC committees: {}", "whole registry" if since is None else f"committees filed since {since}")
    records = iter_fec_committee_records(capture_dir=capture_dir, resume=resume, min_last_file_date=since)
    # Closing also handles a row-shaping/Arrow failure while acquisition is
    # suspended at a yield, leaving its run marked incomplete and HTTP closed.
    with closing(records) as source:
        new_file = write_fec_committee_rows(source, output_dir / "_fec_new.parquet")
    prior_rows = pq.ParquetFile(prior_file).metadata.num_rows if have_prior else 0
    new_rows = pq.ParquetFile(new_file).metadata.num_rows
    logger.info("FEC committees: fetched {:,} committees this run", new_rows)

    spill_dir = output_dir / ".duckdb_tmp"
    spill_dir.mkdir(exist_ok=True)
    with TemporaryDirectory(dir=output_dir) as temporary, duckdb.connect() as con:
        staged = Path(temporary) / OUTPUT
        con.execute("SET memory_limit='4GB'")
        con.execute("SET preserve_insertion_order=false")
        con.execute("SET threads=2")
        con.execute("SET temp_directory=?", [str(spill_dir)])
        retire: str | None = None
        if full_walk and since is None and have_prior and prior_rows > 0:
            if new_rows > 0 and new_rows >= prior_rows * FULL_WALK_RETIRE_MIN_RATIO:
                retire = "TRUE"
                retired = retired_rows(
                    con,
                    identity=("committee_id",),
                    prior_file=prior_file,
                    new_file=new_file,
                    retire=retire,
                )
                logger.info(
                    "FEC committees: full walk retiring {:,} prior-only zombie committees",
                    len(retired),
                )
            else:
                logger.warning(
                    "FEC committees: full walk returned {:,} rows vs {:,} prior "
                    "(below {:.0%} guard); skipping retirement",
                    new_rows,
                    prior_rows,
                    FULL_WALK_RETIRE_MIN_RATIO,
                )
        merge_local_prior(
            con,
            columns=COLUMNS,
            identity="committee_id",
            order_by="committee_id",
            prior_file=prior_file if have_prior else None,
            new_file=new_file,
            out_file=staged,
            retire=retire,
        )
        staged.replace(out_file)

    # Housekeeping: drop scratch files so they aren't mistaken for outputs.
    for scratch in (prior_file, new_file):
        scratch.unlink(missing_ok=True)

    total = pq.ParquetFile(out_file).metadata.num_rows
    logger.info("FEC committees: {:,} rows", total)
    return out_file
