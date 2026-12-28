"""Scoping shared by the Congress-sourced transforms: which Congresses, which types.

The bill family, amendments and roll-call votes are all bounded by "which
Congress(es), which bill types" rather than by a date window, because their
sources are addressed that way — the BILLSTATUS bulk archive is one zip per
``(congress, bill_type)``, and the House vote route's path is
``house-vote/{congress}/{session}``. Stating the rule once here keeps three
transforms from each carrying their own copy of it.

The workflow runners read their inputs from the environment
(``BILL_FAMILY_CONGRESSES``, ``BILL_FAMILY_BILL_TYPES``); an unset or blank
value means "the default", never "none", so a cron with no inputs still runs.
"""

from __future__ import annotations

import os
import time
from collections.abc import Callable, Sequence
from datetime import date, timedelta
from functools import cache
from typing import TYPE_CHECKING, TypeVar

if TYPE_CHECKING:
    from spicy_docs.sources.congress.bulk_status import BulkStatusBudget

_T = TypeVar("_T")

#: Delays between outer retries for transient GovInfo bulk transport failures.
#: Bounded (two delayed retries, 180s total wait) so brief network/edge drops
#: recover without hanging a job indefinitely.
GOVINFO_TRANSIENT_RETRY_DELAYS_SECONDS: tuple[float, ...] = (60.0, 120.0)
#: Single wait before re-requesting a GovInfo bulk ZIP that failed ZIP parsing.
MALFORMED_ARCHIVE_WAIT_SECONDS = 60.0
#: Module-local sleep seam so tests can stub delays without mutating stdlib ``time.sleep``.
_sleep: Callable[[float], None] = time.sleep

#: Congress 1 convened in 1789 and each runs two calendar years, session 1 in
#: the odd year. This is the inverse of the rule ``spicy_docs.sources.congress
#: .votes`` states for building Clerk URLs (``_FIRST_SESSION_YEAR``); it is
#: private there, so it is restated — once — rather than reached into.
FIRST_CONGRESS_YEAR = 1789

#: How long after a Congress boundary the outgoing Congress stays in the
#: default scope. A Congress convenes 3 January of an odd year, so this window
#: carries the outgoing Congress through mid-February. Chosen by the plan's
#: "first weeks of a new Congress" instruction rather than by a measurement of
#: the publisher's correction lag; a correction-lag measurement would replace
#: this placeholder.
CONGRESS_BOUNDARY_OVERLAP_DAYS = 45

#: Every bill and resolution type the BILLSTATUS bulk archive publishes a
#: folder for. The default scope is all eight.
DEFAULT_BILL_TYPES: tuple[str, ...] = ("hr", "s", "hjres", "sjres", "hres", "sres", "hconres", "sconres")

#: The Congress where BILLSTATUS bulk begins (spicy-docs'
#: ``docs/research/closing-the-gaps-2026-09-19.md`` §2, row A11: bulk is
#: 108-119). A Congress at or above it is read from the zips; one below it
#: from the Congress.gov API. Which route fills a Congress is a fact of the
#: publisher, not a scope knob, so the bill family and bill subjects share it.
BULK_STATUS_FLOOR = 108


@cache
def bulk_status_budget() -> BulkStatusBudget:
    """One BILLSTATUS folder zip per call; the archive bounds live on the budget.

    ``max_requests=4`` covers a listing read plus immediate short-jittered ZIP
    retries inside one call; delayed retries across calls go through
    :func:`retry_govinfo_archive`, which stays bounded by
    :data:`GOVINFO_TRANSIENT_RETRY_DELAYS_SECONDS`. Built on first use rather
    than at import: the transforms facade imports this module on a base install,
    which has no spicy-docs.
    """
    from spicy_docs.sources.congress.bulk_status import BulkStatusBudget

    return BulkStatusBudget(
        max_requests=4,
        max_bytes=256 * 1024 * 1024,
        timeout_seconds=300.0,
        min_request_interval_seconds=1.0,
    )


def is_transient_govinfo_error(error: BaseException) -> bool:
    """Whether ``error`` is a retryable GovInfo transport or 429/5xx failure.

    HTTP ``401``, ``403``, and ``404`` (including ``CredentialRefusedError`` and
    ``BillSourceError`` / ``BillSourceUnavailableError``) are never retried.
    """
    from spicy_docs.sources.congress.bill_status import BillSourceError
    from spicy_docs.transport.credentials import CredentialRefusedError

    if isinstance(error, (CredentialRefusedError, BillSourceError)):
        return False
    if isinstance(error, (ConnectionError, TimeoutError)):
        return True
    try:
        import httpx
    except ImportError:
        return False
    if isinstance(error, httpx.TransportError):
        return True
    if isinstance(error, httpx.HTTPStatusError):
        status = error.response.status_code if error.response is not None else 0
        return status == 429 or status >= 500
    return False


def retry_govinfo_archive(
    operation: Callable[[], _T],
    *,
    label: str,
    transport_delays: Sequence[float] = GOVINFO_TRANSIENT_RETRY_DELAYS_SECONDS,
    malformed_wait_seconds: float | None = None,
    sleep: Callable[[float], None] | None = None,
) -> _T:
    """Run one GovInfo bulk operation with bounded delayed retries.

    Transient transport failures (connection drops/resets, timeouts, and
    retryable 429/5xx errors) wait through ``transport_delays`` before retrying.
    When ``malformed_wait_seconds`` is set, a ``BillSourceError`` whose message
    reports ``"archive is malformed"`` is retried at most once. Terminal errors
    (including HTTP ``401``, ``403``, and ``404``) fail immediately without sleep.
    """
    from spicy_docs.sources.congress.bill_status import BillSourceError

    wait = _sleep if sleep is None else sleep
    transport_attempt = 0
    malformed_retried = False
    while True:
        try:
            return operation()
        except BillSourceError as error:
            if (
                malformed_wait_seconds is not None
                and not malformed_retried
                and "archive is malformed" in str(error)
            ):
                malformed_retried = True
                from loguru import logger

                logger.warning(
                    "{} archive is malformed; asking once more in {}s",
                    label,
                    malformed_wait_seconds,
                )
                wait(malformed_wait_seconds)
                continue
            raise
        except Exception as error:
            if transport_attempt >= len(transport_delays) or not is_transient_govinfo_error(error):
                raise
            delay = transport_delays[transport_attempt]
            transport_attempt += 1
            from loguru import logger

            logger.warning(
                "{} hit transient transport error ({}); retry {}/{} in {}s",
                label,
                type(error).__name__,
                transport_attempt,
                len(transport_delays),
                delay,
            )
            wait(delay)


def current_congress(today: date | None = None) -> int:
    """The Congress sitting on ``today`` (default: the system date).

    A Congress convenes on 3 January of an odd year, so the first two days of
    an odd year still belong to the previous one. Getting that wrong would
    point a January run at a Congress with no bills in it yet.
    """
    day = today or date.today()
    year = day.year if (day.year % 2 == 1 and day >= date(day.year, 1, 3)) or day.year % 2 == 0 else day.year - 1
    return (year - FIRST_CONGRESS_YEAR) // 2 + 1


def session_of(congress: int, year: int) -> int:
    """Which session of ``congress`` falls in ``year`` (1 for the odd year, 2 for the even)."""
    first_year = FIRST_CONGRESS_YEAR + 2 * (congress - 1)
    session = year - first_year + 1
    if session not in (1, 2):
        raise ValueError(f"year {year} is not in Congress {congress} ({first_year}-{first_year + 1})")
    return session


def default_congresses(today: date | None = None, *, trailing: int = 0) -> tuple[int, ...]:
    """The default Congress scope: current, plus the outgoing one across a boundary.

    From 3 January of an odd year the outgoing Congress drops out of
    ``current_congress``, so a late correction to a December record would
    never be re-read. While ``today`` sits in the first
    ``CONGRESS_BOUNDARY_OVERLAP_DAYS`` after the boundary, the default names
    both Congresses; after the window it names only the current one.
    ``trailing`` keeps that many earlier Congresses in scope all the time, for
    a source whose records keep changing long after their Congress ends.
    """
    day = today or date.today()
    congress = current_congress(day)
    convenes = date(FIRST_CONGRESS_YEAR + 2 * (congress - 1), 1, 3)
    overlap = congress > 1 and day < convenes + timedelta(days=CONGRESS_BOUNDARY_OVERLAP_DAYS)
    earlier = max(trailing, 1 if overlap else 0)
    return tuple(range(congress, max(congress - earlier, 1) - 1, -1))


def opening_congress(today: date | None = None) -> int | None:
    """The current Congress while the outgoing one is still in the default scope, else ``None``.

    In these first weeks a publisher may not serve the new Congress yet, so a reader that holds nothing of it may
    leave it out and go on with the outgoing one. Afterwards a missing source is a failure like any other.
    """
    congresses = default_congresses(today)
    return congresses[0] if len(congresses) > 1 else None


def congresses_from_env(
    var: str = "BILL_FAMILY_CONGRESSES", *, today: date | None = None, trailing: int = 0
) -> tuple[int, ...]:
    """Congress numbers from a comma-separated env var (with inclusive ``start-end`` ranges), defaulting to :func:`default_congresses`."""
    raw = os.environ.get(var, "").strip()
    if not raw and var == "BILL_FAMILY_CONGRESSES":
        raw = os.environ.get("SPICY_REGS_CONGRESSES", "").strip()
    if not raw:
        return default_congresses(today, trailing=trailing)
    congresses: list[int] = []
    for part in raw.split(","):
        part = part.strip()
        if not part:
            continue
        if "-" in part and not part.startswith("-"):
            bounds = part.split("-")
            if len(bounds) != 2 or not bounds[0].strip() or not bounds[1].strip():
                raise ValueError(f"{var} must be comma-separated Congress numbers, got {part!r}")
            try:
                start, end = int(bounds[0].strip()), int(bounds[1].strip())
            except ValueError as exc:
                raise ValueError(f"{var} must be comma-separated Congress numbers, got {part!r}") from exc
            if start < 1 or end < 1:
                raise ValueError(f"{var} must be comma-separated Congress numbers, got {part!r}")
            step = 1 if start <= end else -1
            congresses.extend(range(start, end + step, step))
            continue
        try:
            value = int(part)
        except ValueError as exc:
            raise ValueError(f"{var} must be comma-separated Congress numbers, got {part!r}") from exc
        if value < 1:
            raise ValueError(f"{var} must be comma-separated Congress numbers, got {part!r}")
        congresses.append(value)
    if not congresses:
        return default_congresses(today, trailing=trailing)
    return tuple(congresses)


def bill_types_from_env(var: str = "BILL_FAMILY_BILL_TYPES") -> tuple[str, ...]:
    """Bill types from a comma-separated env var, defaulting to all eight."""
    raw = os.environ.get(var, "").strip()
    if not raw:
        return DEFAULT_BILL_TYPES
    types = tuple(part.strip().lower() for part in raw.split(",") if part.strip())
    return types or DEFAULT_BILL_TYPES


def sessions_of(congress: int, today: date | None = None) -> tuple[int, ...]:
    """The sessions of ``congress`` that have begun by ``today``.

    A route addressed at a session that has not convened answers nothing, so
    asking only for the sessions that exist keeps an empty walk from reading
    like a source outage.
    """
    day = today or date.today()
    first_year = FIRST_CONGRESS_YEAR + 2 * (congress - 1)
    return tuple(session for session in (1, 2) if day.year >= first_year + session - 1)


#: The daily Congressional Record numbers one volume per calendar year, and
#: the API addresses it by that volume: ``volume = year - 1854``, pinned by
#: volume 172 being 2026 (spicy-docs fixture
#: ``congress-daily-congressional-record-detail.json``, issue 172/148 dated
#: 2026-09-18) and by volume 141 being 1995, the first year the API serves.
#: The rule does not hold for the 19th-century volumes, which ran several to
#: a Congress; nothing here scopes a Congress that old.
RECORD_VOLUME_OFFSET = 1854


def record_volumes(congress: int, today: date | None = None) -> tuple[int, ...]:
    """The Record volumes of ``congress``'s sessions that have begun by ``today``, oldest first."""
    first_year = FIRST_CONGRESS_YEAR + 2 * (congress - 1)
    return tuple(first_year + session - 1 - RECORD_VOLUME_OFFSET for session in sessions_of(congress, today))
