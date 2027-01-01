"""Build the 19 receipts-free CourtListener small-reference Parquet tables (pinned 2026-09-30).

Streams each retained bzip2-compressed PostgreSQL CSV export (``ESCAPE '\\'``) through
``spicy_docs.sources.courtlistener.local.CourtListenerLocalDump``, validates exact headers and
strict typed projections in DuckDB, applies fail-closed Daniel Anderl Judicial Security and
Privacy Act (``28 U.S.C. § 451 note``) public-release scrubbing, writes one unpartitioned zstd
Parquet file per dataset, and verifies primary-key uniqueness, privacy invariants, and exact
Arrow schema parity before atomic rename.

Daniel Anderl fail-closed public protections:
- ``court_people`` is indexed first; a person is classified as deceased ONLY when ``date_dod``
  is a valid ISO ``YYYY-MM-DD`` date in ``[1700-01-01, min(dump_date, today)]`` and any
  ``is_alias_of_id`` chain resolves cleanly to a verified deceased canonical person without cycles.
- On ``court_people``, ``date_dob``, ``date_granularity_dob``, ``dob_city``, ``dob_state``, and
  ``dob_country`` are nulled for every living or unverified-vital-status person.
- On ``court_financial_disclosures``, rows whose ``person_id`` is not in the verified deceased
  set are withheld from public output; raw PDF/thumbnail paths (``download_filepath``,
  ``filepath``, ``thumbnail``) are always nulled; ``addendum_redacted=TRUE`` nulls
  ``addendum_content_raw``; non-redacted addenda are scrubbed of emails, phones, SSNs, and
  residential street addresses.
- On all 8 AO-10 child tables, only rows referencing retained deceased-judge disclosures are
  emitted, and ``redacted=TRUE`` nulls all non-key descriptive/business/text/value columns.

Explicitly refuses the four 65-118 B stub CSV exports declared in
``spicy_docs.sources.courtlistener.reference_pack.SKIPPED_STUB_DATASETS``.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence, Set as AbstractSet
from dataclasses import dataclass
from datetime import UTC, date, datetime
import hashlib
from pathlib import Path
import re
from tempfile import TemporaryDirectory
from typing import Any
from uuid import uuid4

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from spicy_regs.parquet_layout import ParquetWriter
from spicy_regs.transforms.public_contacts import clean_public_narrative

FAMILY = "courtlistener-reference"
DEFAULT_DUMP_DATE = "2026-09-30"
ROW_GROUP_SIZE = 100_000
DEFAULT_PIECE_BYTES = 32 << 20
DEFAULT_PARSE_WORKERS = 4
DEFAULT_DECOMPRESSION_THREADS = 4
#: Defensive compressed archive cap (largest 2026-09-30 small-reference export is 34.9 MiB).
DEFAULT_MAX_COMPRESSED_BYTES = 128 << 20
#: Defensive decompressed CSV cap (largest 2026-09-30 small-reference export is 322.9 MB).
DEFAULT_MAX_DECOMPRESSED_BYTES = 1 << 30
DUCKDB_MEMORY_LIMIT = "2GB"

_ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_SHA256_RE = re.compile(r"^sha256:[0-9a-f]{64}$")
# Linear-time (possessive-quantifier, zero-backtracking) email matcher covering long OCR and %40 tokens.
_ANY_EMAIL_RE = re.compile(
    r"(?:(?<![\w.+%-])|(?<=%40))(?:[\w.+-]++|%(?!40))++(?:@|%40)[A-Za-z0-9-]++(?:\.[A-Za-z0-9-]++)*\.[A-Za-z]{2,}\b",
    re.IGNORECASE,
)
_RESIDUAL_SSN_RE = re.compile(r"(?<![\w-])\d{3}[- .]\d{2}[- .]\d{4}(?![\w-])")

#: Earliest plausible verified death date (rejects ``0001-01-01`` sentinels and clerical 2-digit years).
MIN_VERIFIED_DOD = date(1700, 1, 1)
#: Common epoch/placeholder dates rejected when ``date_granularity_dod`` is not partial (``%Y`` / ``%Y-%m``).
PLACEHOLDER_EXACT_DODS: frozenset[date] = frozenset({date(1900, 1, 1), date(1970, 1, 1)})

PEOPLE_DATASET = "people-db-people"
AO10_PARENT_DATASET = "financial-disclosures"
AO10_CHILD_DATASETS: frozenset[str] = frozenset(
    {
        "financial-disclosure-investments",
        "financial-disclosures-agreements",
        "financial-disclosures-debts",
        "financial-disclosures-gifts",
        "financial-disclosures-non-investment-income",
        "financial-disclosures-positions",
        "financial-disclosures-reimbursements",
        "financial-disclosures-spousal-income",
    }
)
AO10_DATASETS: frozenset[str] = frozenset({AO10_PARENT_DATASET, *AO10_CHILD_DATASETS})

#: Birth-date and birth-location columns nulled for living/protected persons under 28 U.S.C. § 5933(4)(G).
LIVING_PERSON_SCRUBBED_COLUMNS: tuple[str, ...] = (
    "date_dob",
    "date_granularity_dob",
    "dob_city",
    "dob_state",
    "dob_country",
)

#: Raw PDF and thumbnail path columns always nulled in public ``court_financial_disclosures``.
AO10_PARENT_NULLED_PATH_COLUMNS: tuple[str, ...] = (
    "download_filepath",
    "filepath",
    "thumbnail",
)

#: Columns preserved on AO-10 child rows when ``redacted=TRUE`` (in addition to the table's primary key).
AO10_CHILD_PRESERVED_COLUMNS_WHEN_REDACTED: frozenset[str] = frozenset(
    {
        "date_created",
        "date_modified",
        "redacted",
        "financial_disclosure_id",
        "dump_date",
        "source_sha256",
    }
)

#: Four 65-118 B stub CSVs explicitly skipped in the 2026-09-30 reference pack (mirrors spicy-docs).
SKIPPED_STUB_DATASETS: frozenset[str] = frozenset(
    {
        "search_opinioncluster_non_participating_judges",
        "court-appeals-to",
        "people-db-retention-events",
        "people_db_race",
    }
)


@dataclass(frozen=True, slots=True)
class ColumnMapping:
    """One output column mapped from a CourtListener source CSV column."""

    name: str
    source: str
    dtype: pa.DataType
    nullable: bool = True


@dataclass(frozen=True, slots=True)
class ReferenceTableSpec:
    """Declarative mapping from one CourtListener small-reference CSV export to one Parquet table."""

    dataset: str
    table: str
    primary_key: str
    columns: tuple[ColumnMapping, ...]
    #: True when the CSV's first column (``id``) is non-numeric (e.g. ``courts.id`` alphabetic slugs).
    #: ``CourtListenerLocalDump`` splits multi-piece ``escape='\\'`` exports on ``\n"<digit>``, which
    #: assumes numeric first-column IDs; non-numeric tables must decode inside a single unsplit piece.
    requires_single_piece: bool = False

    @property
    def output(self) -> str:
        return f"{self.table}.parquet"

    @property
    def source_columns(self) -> tuple[str, ...]:
        return tuple(col.source for col in self.columns)

    @property
    def schema(self) -> pa.Schema:
        return pa.schema(
            [
                *((col.name, col.dtype) for col in self.columns),
                ("dump_date", pa.string()),
                ("source_sha256", pa.string()),
            ]
        )


def _s(name: str, source: str | None = None, *, nullable: bool = True) -> ColumnMapping:
    return ColumnMapping(name, name if source is None else source, pa.string(), nullable=nullable)


def _b(name: str, source: str | None = None, *, nullable: bool = True) -> ColumnMapping:
    return ColumnMapping(name, name if source is None else source, pa.bool_(), nullable=nullable)


def _i(name: str, source: str | None = None, *, nullable: bool = True) -> ColumnMapping:
    return ColumnMapping(name, name if source is None else source, pa.int64(), nullable=nullable)


def _f(name: str, source: str | None = None, *, nullable: bool = True) -> ColumnMapping:
    return ColumnMapping(name, name if source is None else source, pa.float64(), nullable=nullable)


#: Exact 19 small-reference table specifications aligned with the 2026-09-30 CourtListener S3 bulk exports.
TABLE_SPECS: tuple[ReferenceTableSpec, ...] = (
    ReferenceTableSpec(
        dataset="courts",
        table="court_courts",
        primary_key="court_id",
        requires_single_piece=True,
        columns=(
            _s("court_id", "id", nullable=False),
            _i("pacer_court_id"),
            _b("pacer_has_rss_feed"),
            _s("pacer_rss_entry_types"),
            _s("date_last_pacer_contact"),
            _s("fjc_court_id"),
            _s("date_modified", nullable=False),
            _b("in_use", nullable=False),
            _b("has_opinion_scraper", nullable=False),
            _b("has_oral_argument_scraper", nullable=False),
            _f("position", nullable=False),
            _s("citation_string"),
            _s("short_name"),
            _s("full_name"),
            _s("url"),
            _s("start_date"),
            _s("end_date"),
            _s("jurisdiction"),
            _s("notes"),
            _s("parent_court_id"),
        ),
    ),
    ReferenceTableSpec(
        dataset="courthouses",
        table="court_courthouses",
        primary_key="courthouse_id",
        columns=(
            _s("courthouse_id", "id", nullable=False),
            _b("court_seat"),
            _s("building_name"),
            _s("address1"),
            _s("address2"),
            _s("city"),
            _s("county"),
            _s("state"),
            _s("zip_code"),
            _s("country_code"),
            _s("court_id", nullable=False),
        ),
    ),
    ReferenceTableSpec(
        dataset="people-db-people",
        table="court_people",
        primary_key="person_id",
        columns=(
            _s("person_id", "id", nullable=False),
            _s("date_created", nullable=False),
            _s("date_modified", nullable=False),
            _s("date_completed"),
            _s("fjc_id"),
            _s("slug"),
            _s("name_first"),
            _s("name_middle"),
            _s("name_last"),
            _s("name_suffix"),
            _s("date_dob"),
            _s("date_granularity_dob"),
            _s("date_dod"),
            _s("date_granularity_dod"),
            _s("dob_city"),
            _s("dob_state"),
            _s("dob_country"),
            _s("dod_city"),
            _s("dod_state"),
            _s("dod_country"),
            _s("gender"),
            _s("religion"),
            _f("ftm_total_received"),
            _s("ftm_eid"),
            _b("has_photo", nullable=False),
            _s("is_alias_of_id"),
        ),
    ),
    ReferenceTableSpec(
        dataset="people-db-positions",
        table="court_people_positions",
        primary_key="position_id",
        columns=(
            _s("position_id", "id", nullable=False),
            _s("date_created", nullable=False),
            _s("date_modified", nullable=False),
            _s("position_type"),
            _s("job_title"),
            _i("sector"),
            _s("organization_name"),
            _s("location_city"),
            _s("location_state"),
            _s("date_nominated"),
            _s("date_elected"),
            _s("date_recess_appointment"),
            _s("date_referred_to_judicial_committee"),
            _s("date_judicial_committee_action"),
            _s("judicial_committee_action"),
            _s("date_hearing"),
            _s("date_confirmation"),
            _s("date_start"),
            _s("date_granularity_start"),
            _s("date_termination"),
            _s("termination_reason"),
            _s("date_granularity_termination"),
            _s("date_retirement"),
            _s("nomination_process"),
            _s("vote_type"),
            _b("voice_vote"),
            _i("votes_yes"),
            _i("votes_no"),
            _f("votes_yes_percent"),
            _f("votes_no_percent"),
            _s("how_selected"),
            _b("has_inferred_values", nullable=False),
            _s("appointer_id"),
            _s("court_id"),
            _s("person_id"),
            _s("predecessor_id"),
            _s("school_id"),
            _s("supervisor_id"),
        ),
    ),
    ReferenceTableSpec(
        dataset="people-db-educations",
        table="court_people_educations",
        primary_key="education_id",
        columns=(
            _s("education_id", "id", nullable=False),
            _s("date_created", nullable=False),
            _s("date_modified", nullable=False),
            _s("degree_level"),
            _s("degree_detail"),
            _i("degree_year"),
            _s("person_id"),
            _s("school_id", nullable=False),
        ),
    ),
    ReferenceTableSpec(
        dataset="people-db-schools",
        table="court_people_schools",
        primary_key="school_id",
        columns=(
            _s("school_id", "id", nullable=False),
            _s("date_created", nullable=False),
            _s("date_modified", nullable=False),
            _s("name"),
            _s("ein"),
            _s("is_alias_of_id"),
        ),
    ),
    ReferenceTableSpec(
        dataset="people-db-political-affiliations",
        table="court_people_political_affiliations",
        primary_key="political_affiliation_id",
        columns=(
            _s("political_affiliation_id", "id", nullable=False),
            _s("date_created", nullable=False),
            _s("date_modified", nullable=False),
            _s("political_party"),
            _s("source"),
            _s("date_start"),
            _s("date_granularity_start"),
            _s("date_end"),
            _s("date_granularity_end"),
            _s("person_id"),
        ),
    ),
    ReferenceTableSpec(
        dataset="people-db-races",
        table="court_people_races",
        primary_key="person_race_id",
        columns=(
            _s("person_race_id", "id", nullable=False),
            _s("person_id", nullable=False),
            _s("race_id", nullable=False),
        ),
    ),
    ReferenceTableSpec(
        dataset="search_opinioncluster_panel",
        table="court_opinion_cluster_panels",
        primary_key="panel_id",
        columns=(
            _s("panel_id", "id", nullable=False),
            _s("cluster_id", "opinioncluster_id", nullable=False),
            _s("person_id", nullable=False),
        ),
    ),
    ReferenceTableSpec(
        dataset="originating-court-information",
        table="court_originating_court_information",
        primary_key="originating_court_info_id",
        columns=(
            _s("originating_court_info_id", "id", nullable=False),
            _s("date_created", nullable=False),
            _s("date_modified", nullable=False),
            _s("docket_number"),
            _s("assigned_to_str"),
            _s("ordering_judge_str"),
            _s("court_reporter"),
            _s("date_disposed"),
            _s("date_filed"),
            _s("date_judgment"),
            _s("date_judgment_eod"),
            _s("date_filed_noa"),
            _s("date_received_coa"),
            _s("assigned_to_id"),
            _s("ordering_judge_id"),
            _s("docket_number_raw"),
        ),
    ),
    ReferenceTableSpec(
        dataset="financial-disclosures",
        table="court_financial_disclosures",
        primary_key="financial_disclosure_id",
        columns=(
            _s("financial_disclosure_id", "id", nullable=False),
            _s("date_created", nullable=False),
            _s("date_modified", nullable=False),
            _i("year", nullable=False),
            _s("download_filepath"),
            _s("filepath"),
            _s("thumbnail"),
            _i("thumbnail_status", nullable=False),
            _i("page_count", nullable=False),
            _s("sha1"),
            _i("report_type", nullable=False),
            _b("is_amended"),
            _s("addendum_content_raw"),
            _b("addendum_redacted", nullable=False),
            _b("has_been_extracted", nullable=False),
            _s("person_id", nullable=False),
        ),
    ),
    ReferenceTableSpec(
        dataset="financial-disclosure-investments",
        table="court_financial_disclosure_investments",
        primary_key="investment_id",
        columns=(
            _s("investment_id", "id", nullable=False),
            _s("date_created", nullable=False),
            _s("date_modified", nullable=False),
            _i("page_number", nullable=False),
            _s("description"),
            _b("redacted", nullable=False),
            _s("income_during_reporting_period_code"),
            _s("income_during_reporting_period_type"),
            _s("gross_value_code"),
            _s("gross_value_method"),
            _s("transaction_during_reporting_period"),
            _s("transaction_date_raw"),
            _s("transaction_date"),
            _s("transaction_value_code"),
            _s("transaction_gain_code"),
            _s("transaction_partner"),
            _b("has_inferred_values", nullable=False),
            _s("financial_disclosure_id", nullable=False),
        ),
    ),
    ReferenceTableSpec(
        dataset="financial-disclosures-agreements",
        table="court_financial_disclosure_agreements",
        primary_key="agreement_id",
        columns=(
            _s("agreement_id", "id", nullable=False),
            _s("date_created", nullable=False),
            _s("date_modified", nullable=False),
            _s("date_raw"),
            _s("parties_and_terms"),
            _b("redacted", nullable=False),
            _s("financial_disclosure_id", nullable=False),
        ),
    ),
    ReferenceTableSpec(
        dataset="financial-disclosures-debts",
        table="court_financial_disclosure_debts",
        primary_key="debt_id",
        columns=(
            _s("debt_id", "id", nullable=False),
            _s("date_created", nullable=False),
            _s("date_modified", nullable=False),
            _s("creditor_name"),
            _s("description"),
            _s("value_code"),
            _b("redacted", nullable=False),
            _s("financial_disclosure_id", nullable=False),
        ),
    ),
    ReferenceTableSpec(
        dataset="financial-disclosures-gifts",
        table="court_financial_disclosure_gifts",
        primary_key="gift_id",
        columns=(
            _s("gift_id", "id", nullable=False),
            _s("date_created", nullable=False),
            _s("date_modified", nullable=False),
            _s("source"),
            _s("description"),
            _s("value"),
            _b("redacted", nullable=False),
            _s("financial_disclosure_id", nullable=False),
        ),
    ),
    ReferenceTableSpec(
        dataset="financial-disclosures-non-investment-income",
        table="court_financial_disclosure_non_investment_income",
        primary_key="non_investment_income_id",
        columns=(
            _s("non_investment_income_id", "id", nullable=False),
            _s("date_created", nullable=False),
            _s("date_modified", nullable=False),
            _s("date_raw"),
            _s("source_type"),
            _s("income_amount"),
            _b("redacted", nullable=False),
            _s("financial_disclosure_id", nullable=False),
        ),
    ),
    ReferenceTableSpec(
        dataset="financial-disclosures-positions",
        table="court_financial_disclosure_positions",
        primary_key="disclosure_position_id",
        columns=(
            _s("disclosure_position_id", "id", nullable=False),
            _s("date_created", nullable=False),
            _s("date_modified", nullable=False),
            _s("position"),
            _s("organization_name"),
            _b("redacted", nullable=False),
            _s("financial_disclosure_id", nullable=False),
        ),
    ),
    ReferenceTableSpec(
        dataset="financial-disclosures-reimbursements",
        table="court_financial_disclosure_reimbursements",
        primary_key="reimbursement_id",
        columns=(
            _s("reimbursement_id", "id", nullable=False),
            _s("date_created", nullable=False),
            _s("date_modified", nullable=False),
            _s("source"),
            _s("date_raw"),
            _s("location"),
            _s("purpose"),
            _s("items_paid_or_provided"),
            _b("redacted", nullable=False),
            _s("financial_disclosure_id", nullable=False),
        ),
    ),
    ReferenceTableSpec(
        dataset="financial-disclosures-spousal-income",
        table="court_financial_disclosure_spousal_income",
        primary_key="spousal_income_id",
        columns=(
            _s("spousal_income_id", "id", nullable=False),
            _s("date_created", nullable=False),
            _s("date_modified", nullable=False),
            _s("source_type"),
            _s("date_raw"),
            _b("redacted", nullable=False),
            _s("financial_disclosure_id", nullable=False),
        ),
    ),
)

SPECS_BY_DATASET: Mapping[str, ReferenceTableSpec] = {spec.dataset: spec for spec in TABLE_SPECS}
SPECS_BY_TABLE: Mapping[str, ReferenceTableSpec] = {spec.table: spec for spec in TABLE_SPECS}
TABLES: tuple[str, ...] = tuple(spec.table for spec in TABLE_SPECS)
SCHEMAS: dict[str, pa.Schema] = {spec.table: spec.schema for spec in TABLE_SPECS}


def _q(ident: str) -> str:
    return '"' + ident.replace('"', '""') + '"'


def _file_sha256(path: Path) -> str:
    with path.open("rb") as stream:
        return "sha256:" + hashlib.file_digest(stream, "sha256").hexdigest()


def _vital_status_cutoff(dump_date: str, *, as_of: date | None = None) -> date:
    """Return the fail-closed upper bound for verified death dates (``min(dump_date, as_of_utc)``)."""
    resolved_as_of = datetime.now(UTC).date() if as_of is None else as_of
    return min(date.fromisoformat(dump_date), resolved_as_of)


def _parse_iso_date(raw: str | None) -> date | None:
    if not isinstance(raw, str) or not _ISO_DATE_RE.fullmatch(raw):
        return None
    try:
        return date.fromisoformat(raw)
    except ValueError:
        return None


def _verified_deceased_dod(
    raw_dob: str | None,
    raw_dod: str | None,
    gran_dod: str | None,
    *,
    cutoff: date,
) -> date | None:
    """Return parsed death date only when ``raw_dod`` is a verified, plausible, non-future death date.

    Fails closed (returns ``None``) when:
    - ``raw_dod`` is NULL, non-ISO, invalid calendar date, ``< MIN_VERIFIED_DOD``, or ``> cutoff``;
    - ``raw_dod`` is a common placeholder sentinel (``1900-01-01`` or ``1970-01-01``) unless
      ``gran_dod`` explicitly declares partial precision (``%Y`` or ``%Y-%m``);
    - valid ISO ``raw_dob`` is present and ``parsed_dod <= parsed_dob`` or
      ``parsed_dod.year <= parsed_dob.year``.
    """
    parsed_dod = _parse_iso_date(raw_dod)
    if parsed_dod is None or not (MIN_VERIFIED_DOD <= parsed_dod <= cutoff):
        return None
    if parsed_dod in PLACEHOLDER_EXACT_DODS and gran_dod not in ("%Y", "%Y-%m"):
        return None
    parsed_dob = _parse_iso_date(raw_dob)
    if parsed_dob is not None and (parsed_dod <= parsed_dob or parsed_dod.year <= parsed_dob.year):
        return None
    return parsed_dod


def _classify_deceased_people(
    rows: Iterable[tuple[str, str | None, str | None, str | None, str | None]],
    *,
    cutoff: date,
) -> dict[str, int]:
    """Fail-closed classification mapping verified deceased ``person_id -> dod_year``.

    Input rows are ``(person_id, date_dob, date_dod, date_granularity_dod, is_alias_of_id)``.
    A person is treated as deceased ONLY when:
    1. Their own ``date_dod`` passes :func:`_verified_deceased_dod`, AND
    2. If ``is_alias_of_id`` is populated, every ancestor in the alias chain exists in
       ``court_people``, has no cycle (including self-alias), and also satisfies (1).

    For verified alias chains, the returned ``dod_year`` is the minimum death year along the chain
    (strictest upper bound for post-mortem AO-10 filing-year verification).
    """
    people: dict[str, tuple[date | None, str | None]] = {}
    for person_id, raw_dob, raw_dod, gran_dod, alias_of in rows:
        if person_id in people:
            raise ValueError(
                f"court_people: duplicate person_id {person_id!r} detected during vital-status classification"
            )
        canonical = alias_of if isinstance(alias_of, str) and alias_of != "" else None
        people[person_id] = (_verified_deceased_dod(raw_dob, raw_dod, gran_dod, cutoff=cutoff), canonical)

    memo: dict[str, int | None] = {}

    def _resolve_dod_year(pid: str) -> int | None:
        if pid in memo:
            return memo[pid]
        trail: list[str] = []
        seen: set[str] = set()
        curr: str | None = pid
        tail_min: int | None = None
        valid = False
        while curr is not None:
            if curr in memo:
                cached = memo[curr]
                if cached is None:
                    valid = False
                else:
                    tail_min = cached
                    valid = True
                break
            if curr in seen:
                valid = False
                break
            entry = people.get(curr)
            if entry is None:
                valid = False
                break
            own_dod, parent = entry
            if own_dod is None:
                valid = False
                break
            seen.add(curr)
            trail.append(curr)
            if parent is None:
                valid = True
                break
            curr = parent
        if not valid:
            for visited_id in trail:
                memo[visited_id] = None
            return None
        # Compute exact minimum death year from each node to its canonical root without child-to-root bleed.
        running_min: int | None = tail_min
        for visited_id in reversed(trail):
            own_dod = people[visited_id][0]
            assert own_dod is not None
            running_min = own_dod.year if running_min is None else min(running_min, own_dod.year)
            memo[visited_id] = running_min
        return memo[pid]

    result: dict[str, int] = {}
    for pid in people:
        dod_year = _resolve_dod_year(pid)
        if dod_year is not None:
            result[pid] = dod_year
    return result


def load_deceased_person_dod_years(
    court_people_parquet: Path,
    *,
    dump_date: str,
    as_of: date | None = None,
) -> dict[str, int]:
    """Load verified deceased ``person_id -> dod_year`` mapping from pre-scrub ``court_people`` vital rows.

    Expects pre-scrub ``date_dob`` values so ``date_dod <= date_dob`` fail-closed checks remain active.
    """
    cutoff = _vital_status_cutoff(dump_date, as_of=as_of)
    with duckdb.connect() as con:
        con.execute(f"SET memory_limit = '{DUCKDB_MEMORY_LIMIT}'")
        rows = con.execute(
            "SELECT person_id, date_dob, date_dod, date_granularity_dod, is_alias_of_id FROM read_parquet(?)",
            [str(Path(court_people_parquet))],
        ).fetchall()
    return _classify_deceased_people(rows, cutoff=cutoff)


def load_deceased_person_ids(
    court_people_parquet: Path,
    *,
    dump_date: str,
    as_of: date | None = None,
) -> frozenset[str]:
    """Load verified deceased ``person_id`` values from pre-scrub ``court_people`` vital rows.

    Expects pre-scrub ``date_dob`` values so ``date_dod <= date_dob`` fail-closed checks remain active.
    """
    return frozenset(load_deceased_person_dod_years(court_people_parquet, dump_date=dump_date, as_of=as_of))


def load_retained_disclosure_ids(disclosures_parquet: Path) -> frozenset[str]:
    """Load retained ``financial_disclosure_id`` values from a built ``court_financial_disclosures.parquet``."""
    with duckdb.connect() as con:
        con.execute(f"SET memory_limit = '{DUCKDB_MEMORY_LIMIT}'")
        rows = con.execute(
            "SELECT financial_disclosure_id FROM read_parquet(?)",
            [str(Path(disclosures_parquet))],
        ).fetchall()
    return frozenset(str(row[0]) for row in rows)


def _scrub_public_addendum_text(value: str | None) -> str | None:
    """Redact personal contact tokens, street addresses, SSNs, and email addresses from public addendum text."""
    if value is None:
        return None
    cleaned = clean_public_narrative(value)
    if "@" in cleaned or "%40" in cleaned:
        cleaned = _ANY_EMAIL_RE.sub("[redacted]", cleaned)
    return cleaned


def _scrub_disclosure_addendum_table(table: pa.Table) -> tuple[pa.Table, int]:
    """Apply contact/address/email scrubbing to non-redacted ``addendum_content_raw`` values.

    Fails closed when ``addendum_redacted`` is ``True`` or ``None`` (``is not False``), blanking
    any non-null ``addendum_content_raw`` and counting the blanked row in ``changed``.
    """
    if table.num_rows == 0:
        return table, 0
    col_idx = table.schema.get_field_index("addendum_content_raw")
    redacted_idx = table.schema.get_field_index("addendum_redacted")
    raw_values = table.column(col_idx).to_pylist()
    redacted_flags = table.column(redacted_idx).to_pylist()
    changed = 0
    cleaned_values: list[str | None] = []
    for raw_val, is_redacted in zip(raw_values, redacted_flags, strict=True):
        if is_redacted is not False:
            if raw_val is not None:
                changed += 1
            cleaned_values.append(None)
            continue
        if raw_val is None:
            cleaned_values.append(None)
            continue
        cleaned = _scrub_public_addendum_text(raw_val)
        if cleaned != raw_val:
            changed += 1
        cleaned_values.append(cleaned)
    if changed == 0:
        return table, 0
    return table.set_column(col_idx, "addendum_content_raw", pa.array(cleaned_values, type=pa.string())), changed


def _ao10_child_blanked_columns(spec: ReferenceTableSpec) -> tuple[ColumnMapping, ...]:
    """Return all columns blanked when ``redacted=TRUE`` on an AO-10 child table."""
    preserved = AO10_CHILD_PRESERVED_COLUMNS_WHEN_REDACTED | {spec.primary_key}
    return tuple(col for col in spec.columns if col.name not in preserved)


def _duckdb_type_name(dtype: pa.DataType) -> str:
    if pa.types.is_boolean(dtype):
        return "BOOLEAN"
    if pa.types.is_integer(dtype):
        return "BIGINT"
    if pa.types.is_floating(dtype):
        return "DOUBLE"
    return "VARCHAR"


def _deceased_people_arrow_table(
    deceased_person_ids: AbstractSet[str],
    *,
    deceased_dod_years: Mapping[str, int] | None = None,
) -> pa.Table:
    """Build a deduplicated Arrow lookup table of verified deceased ``person_id`` and optional ``max_filing_year``."""
    ordered_ids = sorted(set(deceased_person_ids))
    max_years = [
        (int(deceased_dod_years[pid]) + 1) if deceased_dod_years is not None and pid in deceased_dod_years else None
        for pid in ordered_ids
    ]
    return pa.table(
        {
            "person_id": pa.array(ordered_ids, type=pa.string()),
            "max_filing_year": pa.array(max_years, type=pa.int64()),
        }
    )


def _ao10_parent_transform_sql(spec: ReferenceTableSpec) -> str:
    """Build DuckDB projection for ``court_financial_disclosures`` filtering to ``_deceased_people``."""
    selects: list[str] = []
    for col in spec.columns:
        src = f"b.{_q(col.source)}"
        dst = _q(col.name)
        if col.name in AO10_PARENT_NULLED_PATH_COLUMNS:
            selects.append(f"CAST(NULL AS VARCHAR) AS {dst}")
        elif col.name == "addendum_content_raw":
            selects.append(
                f"CASE WHEN b.addendum_redacted IS DISTINCT FROM 'f' THEN CAST(NULL AS VARCHAR) ELSE {src}::VARCHAR END AS {dst}"
            )
        elif pa.types.is_boolean(col.dtype):
            selects.append(f"(CASE WHEN {src} = 't' THEN TRUE WHEN {src} = 'f' THEN FALSE ELSE NULL END)::BOOLEAN AS {dst}")
        elif pa.types.is_integer(col.dtype):
            selects.append(f"TRY_CAST({src} AS BIGINT) AS {dst}")
        elif pa.types.is_floating(col.dtype):
            selects.append(f"TRY_CAST({src} AS DOUBLE) AS {dst}")
        else:
            selects.append(f"{src}::VARCHAR AS {dst}")
    selects.append("?::VARCHAR AS dump_date")
    selects.append("?::VARCHAR AS source_sha256")
    return (
        "SELECT "
        + ", ".join(selects)
        + " FROM _batch b INNER JOIN _deceased_people d ON d.person_id = b.person_id::VARCHAR "
        + "AND (d.max_filing_year IS NULL OR TRY_CAST(b.year AS BIGINT) <= d.max_filing_year)"
    )


def _ao10_child_transform_sql(spec: ReferenceTableSpec) -> str:
    """Build DuckDB projection for an AO-10 child table filtering to ``_retained_disclosures`` and blanking ``redacted``."""
    preserved = AO10_CHILD_PRESERVED_COLUMNS_WHEN_REDACTED | {spec.primary_key}
    selects: list[str] = []
    for col in spec.columns:
        src = f"b.{_q(col.source)}"
        dst = _q(col.name)
        if pa.types.is_boolean(col.dtype):
            expr = f"(CASE WHEN {src} = 't' THEN TRUE WHEN {src} = 'f' THEN FALSE ELSE NULL END)::BOOLEAN"
        elif pa.types.is_integer(col.dtype):
            expr = f"TRY_CAST({src} AS BIGINT)"
        elif pa.types.is_floating(col.dtype):
            expr = f"TRY_CAST({src} AS DOUBLE)"
        else:
            expr = f"{src}::VARCHAR"
        if col.name not in preserved:
            duck_type = _duckdb_type_name(col.dtype)
            selects.append(
                f"CASE WHEN b.redacted IS DISTINCT FROM 'f' THEN CAST(NULL AS {duck_type}) ELSE {expr} END AS {dst}"
            )
        else:
            selects.append(f"{expr} AS {dst}")
    selects.append("?::VARCHAR AS dump_date")
    selects.append("?::VARCHAR AS source_sha256")
    return (
        "SELECT "
        + ", ".join(selects)
        + " FROM _batch b INNER JOIN _retained_disclosures r "
        + "ON r.financial_disclosure_id = b.financial_disclosure_id::VARCHAR"
    )


def _fetchone_required(
    con: duckdb.DuckDBPyConnection,
    sql: str,
    params: Sequence[Any] | None = None,
    *,
    context: str,
) -> tuple[Any, ...]:
    row = con.execute(sql).fetchone() if params is None else con.execute(sql, list(params)).fetchone()
    if row is None:
        raise ValueError(f"{context}: aggregate query returned no row")
    return row


def _verify_privacy_invariants(
    parquet_path: Path,
    spec: ReferenceTableSpec,
    *,
    temp_dir: Path,
    deceased_person_ids: AbstractSet[str] | None = None,
    deceased_dod_years: Mapping[str, int] | None = None,
    retained_disclosure_ids: AbstractSet[str] | None = None,
) -> None:
    """Fail-closed post-write verification of Daniel Anderl privacy invariants before atomic rename."""
    if spec.dataset not in {PEOPLE_DATASET, *AO10_DATASETS}:
        return

    with duckdb.connect() as con:
        con.execute(f"SET memory_limit = '{DUCKDB_MEMORY_LIMIT}'")
        con.execute("SET threads = 4")
        con.execute("SET preserve_insertion_order = false")
        escaped_temp = str(temp_dir).replace("'", "''")
        con.execute(f"SET temp_directory = '{escaped_temp}'")

        if spec.dataset == PEOPLE_DATASET:
            assert deceased_person_ids is not None
            con.register(
                "_deceased_check",
                _deceased_people_arrow_table(deceased_person_ids, deceased_dod_years=deceased_dod_years),
            )
            non_null_dob = " OR ".join(f"p.{_q(col)} IS NOT NULL" for col in LIVING_PERSON_SCRUBBED_COLUMNS)
            leaked_row = _fetchone_required(
                con,
                f"SELECT COUNT(*)::BIGINT FROM read_parquet(?) p "
                f"LEFT JOIN _deceased_check d ON d.person_id = p.person_id "
                f"WHERE d.person_id IS NULL AND ({non_null_dob})",
                [str(parquet_path)],
                context=f"{spec.table} privacy verification",
            )
            leaked = int(leaked_row[0])
            if leaked:
                raise ValueError(
                    f"{spec.table}: Daniel Anderl verification failed — {leaked} living/protected row(s) "
                    "still contain non-null birth date or birth location fields"
                )
            return

        if spec.dataset == AO10_PARENT_DATASET:
            assert deceased_person_ids is not None
            con.register(
                "_deceased_check",
                _deceased_people_arrow_table(deceased_person_ids, deceased_dod_years=deceased_dod_years),
            )
            row = _fetchone_required(
                con,
                "SELECT "
                "COUNT(*) FILTER (WHERE d.person_id IS NULL OR (d.max_filing_year IS NOT NULL AND (f.year IS NULL OR f.year > d.max_filing_year)))::BIGINT, "
                "COUNT(*) FILTER (WHERE f.download_filepath IS NOT NULL OR f.filepath IS NOT NULL OR f.thumbnail IS NOT NULL)::BIGINT, "
                "COUNT(*) FILTER (WHERE f.addendum_redacted IS NOT FALSE AND f.addendum_content_raw IS NOT NULL)::BIGINT "
                "FROM read_parquet(?) f "
                "LEFT JOIN _deceased_check d ON d.person_id = f.person_id",
                [str(parquet_path)],
                context=f"{spec.table} privacy verification",
            )
            leaked_living, leaked_paths, leaked_redacted = int(row[0]), int(row[1]), int(row[2])
            if leaked_living:
                raise ValueError(
                    f"{spec.table}: Daniel Anderl verification failed — {leaked_living} living/protected or "
                    "post-mortem-year judge row(s) leaked"
                )
            if leaked_paths:
                raise ValueError(
                    f"{spec.table}: Daniel Anderl verification failed — {leaked_paths} row(s) expose raw PDF/thumbnail paths"
                )
            if leaked_redacted:
                raise ValueError(
                    f"{spec.table}: Daniel Anderl verification failed — {leaked_redacted} redacted/NULL-flag addendum row(s) not blanked"
                )
            residual_pii = 0
            for (addendum_text,) in con.execute(
                "SELECT addendum_content_raw FROM read_parquet(?) WHERE addendum_content_raw IS NOT NULL",
                [str(parquet_path)],
            ).fetchall():
                if (
                    ("@" in addendum_text or "%40" in addendum_text) and _ANY_EMAIL_RE.search(addendum_text)
                ) or _RESIDUAL_SSN_RE.search(addendum_text):
                    residual_pii += 1
            if residual_pii:
                raise ValueError(
                    f"{spec.table}: Daniel Anderl verification failed — {residual_pii} retained addendum row(s) "
                    "still contain residual email or SSN patterns"
                )
            return

        assert retained_disclosure_ids is not None
        con.register(
            "_retained_check",
            pa.table({"financial_disclosure_id": pa.array(sorted(set(retained_disclosure_ids)), type=pa.string())}),
        )
        blanked_cols = _ao10_child_blanked_columns(spec)
        non_null_blanked = " OR ".join(f"c.{_q(col.name)} IS NOT NULL" for col in blanked_cols)
        row = _fetchone_required(
            con,
            f"SELECT "
            f"COUNT(*) FILTER (WHERE r.financial_disclosure_id IS NULL)::BIGINT, "
            f"COUNT(*) FILTER (WHERE c.redacted IS NOT FALSE AND ({non_null_blanked}))::BIGINT "
            f"FROM read_parquet(?) c "
            f"LEFT JOIN _retained_check r ON r.financial_disclosure_id = c.financial_disclosure_id",
            [str(parquet_path)],
            context=f"{spec.table} privacy verification",
        )
        leaked_living, leaked_redacted = int(row[0]), int(row[1])
        if leaked_living:
            raise ValueError(
                f"{spec.table}: Daniel Anderl verification failed — {leaked_living} row(s) reference withheld/unknown disclosures"
            )
        if leaked_redacted:
            raise ValueError(
                f"{spec.table}: Daniel Anderl verification failed — {leaked_redacted} redacted/NULL-flag row(s) still contain non-key fields"
            )


def _validation_and_transform_sql(spec: ReferenceTableSpec) -> tuple[str, tuple[tuple[str, str], ...], str]:
    """Generate fail-closed DuckDB validation checks and typed projection SQL for ``spec``."""
    checks: list[str] = []
    messages: list[tuple[str, str]] = []
    selects: list[str] = []

    for col in spec.columns:
        src = _q(col.source)
        dst = _q(col.name)
        if col.name == spec.primary_key:
            label = f"bad_pk_{col.name}"
            checks.append(f"COUNT(*) FILTER (WHERE {src} IS NULL OR {src} = '') AS {label}")
            messages.append((label, f"primary key {col.name} ({col.source}) must be non-null and non-empty"))
        elif not col.nullable:
            label = f"null_{col.name}"
            checks.append(f"COUNT(*) FILTER (WHERE {src} IS NULL) AS {label}")
            messages.append((label, f"{col.name} ({col.source}) is NOT NULL in source schema"))

        if pa.types.is_boolean(col.dtype):
            label = f"bad_bool_{col.name}"
            checks.append(f"COUNT(*) FILTER (WHERE {src} IS NOT NULL AND {src} NOT IN ('t', 'f')) AS {label}")
            messages.append((label, f"{col.name} must be canonical PostgreSQL boolean 't', 'f', or NULL"))
            selects.append(f"(CASE WHEN {src} = 't' THEN TRUE WHEN {src} = 'f' THEN FALSE ELSE NULL END)::BOOLEAN AS {dst}")
        elif pa.types.is_integer(col.dtype):
            label = f"bad_int_{col.name}"
            checks.append(
                f"COUNT(*) FILTER (WHERE {src} IS NOT NULL AND (NOT regexp_full_match({src}, '-?[0-9]+') "
                f"OR TRY_CAST({src} AS BIGINT) IS NULL)) AS {label}"
            )
            messages.append((label, f"{col.name} must be NULL or valid BIGINT integer"))
            selects.append(f"TRY_CAST({src} AS BIGINT) AS {dst}")
        elif pa.types.is_floating(col.dtype):
            label = f"bad_float_{col.name}"
            checks.append(
                f"COUNT(*) FILTER (WHERE {src} IS NOT NULL AND (TRY_CAST({src} AS DOUBLE) IS NULL "
                f"OR NOT isfinite(TRY_CAST({src} AS DOUBLE)))) AS {label}"
            )
            messages.append((label, f"{col.name} must be NULL or finite DOUBLE"))
            selects.append(f"TRY_CAST({src} AS DOUBLE) AS {dst}")
        else:
            selects.append(f"{src}::VARCHAR AS {dst}")

    selects.append("?::VARCHAR AS dump_date")
    selects.append("?::VARCHAR AS source_sha256")
    validation_sql = "SELECT " + ", ".join(checks) + " FROM _batch"
    transform_sql = "SELECT " + ", ".join(selects) + " FROM _batch"
    return validation_sql, tuple(messages), transform_sql


def _flush_buffer(
    writer: pq.ParquetWriter,
    buffered: list[pa.Table],
    *,
    flush_all: bool,
) -> list[pa.Table]:
    if not buffered:
        return []
    combined = buffered[0] if len(buffered) == 1 else pa.concat_tables(buffered)
    if flush_all:
        if combined.num_rows > 0:
            writer.write_table(combined, row_group_size=ROW_GROUP_SIZE)
        return []
    offset = 0
    total = combined.num_rows
    while total - offset >= ROW_GROUP_SIZE:
        writer.write_table(combined.slice(offset, ROW_GROUP_SIZE), row_group_size=ROW_GROUP_SIZE)
        offset += ROW_GROUP_SIZE
    return [combined.slice(offset)] if offset < total else []


def _verify_unique_pk(parquet_path: Path, pk_col: str, expected_rows: int, *, temp_dir: Path, table: str) -> None:
    with duckdb.connect() as con:
        con.execute(f"SET memory_limit = '{DUCKDB_MEMORY_LIMIT}'")
        con.execute("SET threads = 4")
        con.execute("SET preserve_insertion_order = false")
        escaped_temp = str(temp_dir).replace("'", "''")
        con.execute(f"SET temp_directory = '{escaped_temp}'")
        row = con.execute(
            f"SELECT COUNT(*)::BIGINT, COUNT(DISTINCT {_q(pk_col)})::BIGINT FROM read_parquet(?)",
            [str(parquet_path)],
        ).fetchone()
    if row is None:
        raise ValueError(f"{table}: post-write PK verification returned no rows")
    total_rows, distinct_ids = int(row[0]), int(row[1])
    if total_rows != expected_rows:
        raise ValueError(f"{table}: written Parquet row count ({total_rows}) differs from decoded ({expected_rows})")
    if distinct_ids != total_rows:
        raise ValueError(f"{table}: duplicate {pk_col} values detected ({total_rows} rows vs {distinct_ids} distinct)")


def _build_reference_table_impl(
    dataset: str,
    local_file: Path,
    output_dir: Path,
    *,
    dump_date: str = DEFAULT_DUMP_DATE,
    as_of: date | None = None,
    source_sha256: str | None = None,
    piece_bytes: int = DEFAULT_PIECE_BYTES,
    parse_workers: int = DEFAULT_PARSE_WORKERS,
    decompression_threads: int = DEFAULT_DECOMPRESSION_THREADS,
    max_compressed_bytes: int = DEFAULT_MAX_COMPRESSED_BYTES,
    max_decompressed_bytes: int = DEFAULT_MAX_DECOMPRESSED_BYTES,
    deceased_person_ids: AbstractSet[str] | None = None,
    deceased_dod_years: Mapping[str, int] | None = None,
    retained_disclosure_ids: AbstractSet[str] | None = None,
) -> tuple[Path, dict[str, Any], dict[str, int] | None, frozenset[str] | None]:
    """Build one typed, receipts-free CourtListener reference Parquet table and return derived vital-status context."""
    if dataset in SKIPPED_STUB_DATASETS:
        raise ValueError(f"CourtListener stub dataset {dataset!r} is explicitly excluded and cannot be built")
    spec = SPECS_BY_DATASET.get(dataset)
    if spec is None:
        raise ValueError(f"Unknown CourtListener small-reference dataset {dataset!r}")
    if dataset == AO10_PARENT_DATASET:
        if deceased_dod_years is not None:
            dod_year_ids = frozenset(deceased_dod_years)
            if deceased_person_ids is not None and frozenset(deceased_person_ids) != dod_year_ids:
                raise ValueError(
                    f"{spec.table}: deceased_person_ids and deceased_dod_years keys must match"
                )
            resolved_deceased_ids: frozenset[str] | None = dod_year_ids
        elif deceased_person_ids is not None:
            resolved_deceased_ids = frozenset(deceased_person_ids)
        else:
            raise ValueError(
                f"{spec.table}: requires deceased_person_ids from court_people "
                "(Daniel Anderl Judicial Security and Privacy Act fail-closed policy)"
            )
    else:
        resolved_deceased_ids = None if deceased_person_ids is None else frozenset(deceased_person_ids)
    if dataset in AO10_CHILD_DATASETS and retained_disclosure_ids is None:
        raise ValueError(
            f"{spec.table}: requires retained_disclosure_ids from court_financial_disclosures "
            "(Daniel Anderl Judicial Security and Privacy Act fail-closed policy)"
        )
    if isinstance(max_compressed_bytes, bool) or not isinstance(max_compressed_bytes, int) or max_compressed_bytes <= 0:
        raise ValueError(f"max_compressed_bytes must be a positive integer, got {max_compressed_bytes!r}")
    if (
        isinstance(max_decompressed_bytes, bool)
        or not isinstance(max_decompressed_bytes, int)
        or max_decompressed_bytes <= 0
    ):
        raise ValueError(f"max_decompressed_bytes must be a positive integer, got {max_decompressed_bytes!r}")

    source_path = Path(local_file)
    if source_path.is_symlink() or not source_path.is_file():
        raise ValueError(f"{spec.table}: retained export must be a regular file: {source_path}")
    compressed_bytes = source_path.stat().st_size
    if compressed_bytes == 0:
        raise ValueError(f"{spec.table}: retained export is empty: {source_path}")
    if compressed_bytes > max_compressed_bytes:
        raise ValueError(
            f"{spec.table}: compressed export ({compressed_bytes:,} B) exceeds "
            f"max_compressed_bytes ({max_compressed_bytes:,} B)"
        )
    if not isinstance(dump_date, str) or not _ISO_DATE_RE.fullmatch(dump_date):
        raise ValueError(f"dump_date must be ISO YYYY-MM-DD, got {dump_date!r}")
    date.fromisoformat(dump_date)
    if source_sha256 is not None and (not isinstance(source_sha256, str) or not _SHA256_RE.fullmatch(source_sha256)):
        raise ValueError("source_sha256 must be canonical sha256:<64 hex>")

    observed_sha256 = _file_sha256(source_path)
    if source_sha256 is not None and source_sha256 != observed_sha256:
        raise ValueError(f"{spec.table}: export SHA-256 {observed_sha256} differs from expected {source_sha256}")

    from spicy_docs.sources.courtlistener.local import CourtListenerLocalDump

    dest_dir = Path(output_dir)
    dest_dir.mkdir(parents=True, exist_ok=True)
    out_path = dest_dir / spec.output
    tmp_path = dest_dir / f".{spec.output}.{uuid4().hex}.tmp"

    validation_sql, guard_messages, base_transform_sql = _validation_and_transform_sql(spec)
    if dataset == AO10_PARENT_DATASET:
        transform_sql = _ao10_parent_transform_sql(spec)
    elif dataset in AO10_CHILD_DATASETS:
        transform_sql = _ao10_child_transform_sql(spec)
    else:
        transform_sql = base_transform_sql

    schema = spec.schema
    raw_rows = 0
    written_rows = 0
    withheld_living_judge_rows = 0
    blanked_redacted_rows = 0
    scrubbed_living_people_dob_rows = 0
    scrubbed_pdf_path_rows = 0
    scrubbed_addendum_pii_rows = 0
    living_people_rows = 0
    deceased_people_rows = 0
    verified_deceased_ids: frozenset[str] | None = resolved_deceased_ids
    computed_deceased_dod_years: dict[str, int] | None = (
        dict(deceased_dod_years) if deceased_dod_years is not None else None
    )
    computed_retained_disclosures: set[str] | None = set() if dataset == AO10_PARENT_DATASET else None
    effective_piece_bytes = piece_bytes if spec.requires_single_piece else min(piece_bytes, max_decompressed_bytes)

    try:
        with TemporaryDirectory(dir=dest_dir, prefix=f".cl-ref-{spec.table}-") as work_dir:
            work_root = Path(work_dir)
            pieces_dir = work_root / "pieces"
            pieces_dir.mkdir()
            spill_dir = work_root / "duckdb-temp"
            spill_dir.mkdir()

            dump = CourtListenerLocalDump(
                source_path,
                piece_bytes=effective_piece_bytes,
                parse_workers=parse_workers,
                decompression_threads=decompression_threads,
                work_dir=pieces_dir,
                escape="\\",
            )

            with duckdb.connect() as con:
                con.execute(f"SET memory_limit = '{DUCKDB_MEMORY_LIMIT}'")
                con.execute(f"SET threads = {max(1, min(4, int(parse_workers)))}")
                escaped_spill = str(spill_dir).replace("'", "''")
                con.execute(f"SET temp_directory = '{escaped_spill}'")

                if dataset == AO10_PARENT_DATASET:
                    assert verified_deceased_ids is not None
                    con.register(
                        "_deceased_people",
                        _deceased_people_arrow_table(
                            verified_deceased_ids,
                            deceased_dod_years=computed_deceased_dod_years,
                        ),
                    )
                elif dataset in AO10_CHILD_DATASETS:
                    assert retained_disclosure_ids is not None
                    con.register(
                        "_retained_disclosures",
                        pa.table(
                            {
                                "financial_disclosure_id": pa.array(
                                    sorted(set(retained_disclosure_ids)),
                                    type=pa.string(),
                                )
                            }
                        ),
                    )

                ao10_child_blanked_predicate = (
                    " OR ".join(f"b.{_q(col.source)} IS NOT NULL" for col in _ao10_child_blanked_columns(spec))
                    if dataset in AO10_CHILD_DATASETS
                    else ""
                )

                header_checked = False
                if dataset == PEOPLE_DATASET:
                    people_staged = False
                    for batch_index, batch in enumerate(dump.iter_batches()):
                        if dump.decompressed_bytes > max_decompressed_bytes:
                            raise ValueError(
                                f"{spec.table}: decompressed export ({dump.decompressed_bytes:,} B) exceeds "
                                f"max_decompressed_bytes ({max_decompressed_bytes:,} B)"
                            )
                        if not header_checked:
                            if tuple(dump.header) != spec.source_columns or tuple(batch.schema.names) != spec.source_columns:
                                raise ValueError(
                                    f"{spec.table}: header differs from expected {len(spec.source_columns)} columns: "
                                    f"expected {spec.source_columns}, got {tuple(dump.header)}"
                                )
                            header_checked = True
                        if batch.num_rows == 0:
                            continue

                        con.register("_batch", batch)
                        try:
                            check_row = con.execute(validation_sql).fetchone()
                            if check_row is None:
                                raise ValueError(f"{spec.table} batch {batch_index}: validation returned no row")
                            for offset, (label, message) in enumerate(guard_messages):
                                bad_count = int(check_row[offset])
                                if bad_count:
                                    raise ValueError(
                                        f"{spec.table} batch {batch_index} failed {label} ({bad_count} row(s)): {message}"
                                    )
                            if not people_staged:
                                con.execute(f"CREATE TEMP TABLE _people_raw AS {base_transform_sql}", [dump_date, observed_sha256])
                                people_staged = True
                            else:
                                con.execute(f"INSERT INTO _people_raw {base_transform_sql}", [dump_date, observed_sha256])
                        finally:
                            con.unregister("_batch")
                        raw_rows += batch.num_rows

                    if not header_checked and tuple(dump.header) != spec.source_columns:
                        raise ValueError(
                            f"{spec.table}: header differs from expected {len(spec.source_columns)} columns: "
                            f"expected {spec.source_columns}, got {tuple(dump.header)}"
                        )
                    if not dump.completed:
                        raise ValueError(f"{spec.table}: CourtListenerLocalDump did not reach completed=True")
                    if dump.decompressed_bytes > max_decompressed_bytes:
                        raise ValueError(
                            f"{spec.table}: decompressed export ({dump.decompressed_bytes:,} B) exceeds "
                            f"max_decompressed_bytes ({max_decompressed_bytes:,} B)"
                        )
                    if raw_rows != dump.rows:
                        raise ValueError(f"{spec.table}: decoded row count ({raw_rows}) differs from dump.rows ({dump.rows})")
                    if raw_rows == 0:
                        raise ValueError(f"{spec.table}: export contains zero data rows")

                    vital_rows = con.execute(
                        "SELECT person_id, date_dob, date_dod, date_granularity_dod, is_alias_of_id FROM _people_raw"
                    ).fetchall()
                    computed_deceased_dod_years = _classify_deceased_people(
                        vital_rows, cutoff=_vital_status_cutoff(dump_date, as_of=as_of)
                    )
                    verified_deceased_ids = frozenset(computed_deceased_dod_years)
                    deceased_people_rows = len(verified_deceased_ids)
                    living_people_rows = raw_rows - deceased_people_rows
                    con.register(
                        "_deceased_people",
                        _deceased_people_arrow_table(
                            verified_deceased_ids,
                            deceased_dod_years=computed_deceased_dod_years,
                        ),
                    )
                    non_null_dob = " OR ".join(f"p.{_q(col)} IS NOT NULL" for col in LIVING_PERSON_SCRUBBED_COLUMNS)
                    scrubbed_dob_row = _fetchone_required(
                        con,
                        f"SELECT COUNT(*)::BIGINT FROM _people_raw p "
                        f"LEFT JOIN _deceased_people d ON d.person_id = p.person_id "
                        f"WHERE d.person_id IS NULL AND ({non_null_dob})",
                        context=f"{spec.table} DOB scrub count",
                    )
                    scrubbed_living_people_dob_rows = int(scrubbed_dob_row[0])

                    scrubbed_cols_set = set(LIVING_PERSON_SCRUBBED_COLUMNS)
                    people_selects = [
                        (
                            f"CASE WHEN d.person_id IS NULL THEN CAST(NULL AS VARCHAR) ELSE p.{_q(col.name)} END AS {_q(col.name)}"
                            if col.name in scrubbed_cols_set
                            else f"p.{_q(col.name)}"
                        )
                        for col in spec.columns
                    ]
                    people_selects.extend(["p.dump_date", "p.source_sha256"])
                    people_query = (
                        "SELECT "
                        + ", ".join(people_selects)
                        + " FROM _people_raw p LEFT JOIN _deceased_people d ON d.person_id = p.person_id"
                    )
                    with ParquetWriter(tmp_path, schema, compression="zstd") as writer:
                        reader = con.execute(people_query).to_arrow_reader(batch_size=ROW_GROUP_SIZE)
                        buffered: list[pa.Table] = []
                        buffered_rows = 0
                        for out_batch in reader:
                            if out_batch.num_rows == 0:
                                continue
                            tbl = pa.Table.from_batches([out_batch])
                            if not tbl.schema.equals(schema):
                                tbl = tbl.cast(schema)
                            written_rows += tbl.num_rows
                            buffered.append(tbl)
                            buffered_rows += tbl.num_rows
                            if buffered_rows >= ROW_GROUP_SIZE:
                                buffered = _flush_buffer(writer, buffered, flush_all=False)
                                buffered_rows = sum(item.num_rows for item in buffered)
                        _flush_buffer(writer, buffered, flush_all=True)
                else:
                    buffered = []
                    buffered_rows = 0
                    with ParquetWriter(tmp_path, schema, compression="zstd") as writer:
                        for batch_index, batch in enumerate(dump.iter_batches()):
                            if dump.decompressed_bytes > max_decompressed_bytes:
                                raise ValueError(
                                    f"{spec.table}: decompressed export ({dump.decompressed_bytes:,} B) exceeds "
                                    f"max_decompressed_bytes ({max_decompressed_bytes:,} B)"
                                )
                            if spec.requires_single_piece and (
                                dump.pieces > 1 or dump.decompressed_bytes >= effective_piece_bytes
                            ):
                                raise ValueError(
                                    f"{spec.table}: alphabetic primary key requires single-piece non-split decoding "
                                    f"(decompressed {dump.decompressed_bytes:,} B across {dump.pieces} piece(s) with "
                                    f"piece_bytes={effective_piece_bytes:,})"
                                )
                            if not header_checked:
                                if tuple(dump.header) != spec.source_columns or tuple(batch.schema.names) != spec.source_columns:
                                    raise ValueError(
                                        f"{spec.table}: header differs from expected {len(spec.source_columns)} columns: "
                                        f"expected {spec.source_columns}, got {tuple(dump.header)}"
                                    )
                                header_checked = True
                            if batch.num_rows == 0:
                                continue

                            con.register("_batch", batch)
                            try:
                                check_row = con.execute(validation_sql).fetchone()
                                if check_row is None:
                                    raise ValueError(f"{spec.table} batch {batch_index}: validation returned no row")
                                for offset, (label, message) in enumerate(guard_messages):
                                    bad_count = int(check_row[offset])
                                    if bad_count:
                                        raise ValueError(
                                            f"{spec.table} batch {batch_index} failed {label} ({bad_count} row(s)): {message}"
                                        )

                                if dataset == AO10_PARENT_DATASET:
                                    audit_row = _fetchone_required(
                                        con,
                                        "SELECT "
                                        "COUNT(*) FILTER (WHERE b.addendum_redacted IS DISTINCT FROM 'f' AND b.addendum_content_raw IS NOT NULL)::BIGINT, "
                                        "COUNT(*) FILTER (WHERE b.download_filepath IS NOT NULL OR b.filepath IS NOT NULL OR b.thumbnail IS NOT NULL)::BIGINT "
                                        "FROM _batch b INNER JOIN _deceased_people d ON d.person_id = b.person_id::VARCHAR "
                                        "AND (d.max_filing_year IS NULL OR TRY_CAST(b.year AS BIGINT) <= d.max_filing_year)",
                                        context=f"{spec.table} batch {batch_index} audit",
                                    )
                                    blanked_redacted_rows += int(audit_row[0])
                                    scrubbed_pdf_path_rows += int(audit_row[1])
                                elif dataset in AO10_CHILD_DATASETS:
                                    child_audit_row = _fetchone_required(
                                        con,
                                        f"SELECT COUNT(*)::BIGINT FROM _batch b "
                                        f"INNER JOIN _retained_disclosures r "
                                        f"ON r.financial_disclosure_id = b.financial_disclosure_id::VARCHAR "
                                        f"WHERE b.redacted IS DISTINCT FROM 'f' AND ({ao10_child_blanked_predicate})",
                                        context=f"{spec.table} batch {batch_index} audit",
                                    )
                                    blanked_redacted_rows += int(child_audit_row[0])

                                typed_table = con.execute(transform_sql, [dump_date, observed_sha256]).to_arrow_table()
                            finally:
                                con.unregister("_batch")

                            raw_rows += batch.num_rows
                            if dataset in AO10_DATASETS:
                                withheld_living_judge_rows += batch.num_rows - typed_table.num_rows

                            if dataset == AO10_PARENT_DATASET and typed_table.num_rows > 0:
                                typed_table, addendum_changed = _scrub_disclosure_addendum_table(typed_table)
                                scrubbed_addendum_pii_rows += addendum_changed
                                assert computed_retained_disclosures is not None
                                id_col = typed_table.column(typed_table.schema.get_field_index("financial_disclosure_id"))
                                computed_retained_disclosures.update(str(v) for v in id_col.to_pylist())

                            if not typed_table.schema.equals(schema):
                                typed_table = typed_table.cast(schema)

                            if typed_table.num_rows == 0:
                                continue

                            written_rows += typed_table.num_rows
                            buffered.append(typed_table)
                            buffered_rows += typed_table.num_rows
                            if buffered_rows >= ROW_GROUP_SIZE:
                                buffered = _flush_buffer(writer, buffered, flush_all=False)
                                buffered_rows = sum(tbl.num_rows for tbl in buffered)

                        if not header_checked and tuple(dump.header) != spec.source_columns:
                            raise ValueError(
                                f"{spec.table}: header differs from expected {len(spec.source_columns)} columns: "
                                f"expected {spec.source_columns}, got {tuple(dump.header)}"
                            )
                        _flush_buffer(writer, buffered, flush_all=True)

                    if not dump.completed:
                        raise ValueError(f"{spec.table}: CourtListenerLocalDump did not reach completed=True")
                    if dump.decompressed_bytes > max_decompressed_bytes:
                        raise ValueError(
                            f"{spec.table}: decompressed export ({dump.decompressed_bytes:,} B) exceeds "
                            f"max_decompressed_bytes ({max_decompressed_bytes:,} B)"
                        )
                    if raw_rows != dump.rows:
                        raise ValueError(
                            f"{spec.table}: decoded row count ({raw_rows}) differs from dump.rows ({dump.rows})"
                        )
                    if written_rows + withheld_living_judge_rows != dump.rows:
                        raise ValueError(
                            f"{spec.table}: written ({written_rows}) + withheld ({withheld_living_judge_rows}) "
                            f"differs from dump.rows ({dump.rows})"
                        )
                    if raw_rows == 0:
                        raise ValueError(f"{spec.table}: export contains zero data rows")
                    if dataset not in AO10_DATASETS and written_rows == 0:
                        raise ValueError(f"{spec.table}: export contains zero data rows")
                    if spec.requires_single_piece and (
                        dump.pieces != 1 or dump.decompressed_bytes >= effective_piece_bytes
                    ):
                        raise ValueError(
                            f"{spec.table}: alphabetic primary key requires single-piece non-split decoding "
                            f"(decompressed {dump.decompressed_bytes:,} B across {dump.pieces} piece(s) with "
                            f"piece_bytes={effective_piece_bytes:,})"
                        )

            actual_schema = pq.read_schema(tmp_path)
            if not actual_schema.equals(schema):
                raise ValueError(f"{spec.table}: written Parquet schema differs from declared SCHEMA: {actual_schema}")

            _verify_unique_pk(tmp_path, spec.primary_key, written_rows, temp_dir=spill_dir, table=spec.table)
            _verify_privacy_invariants(
                tmp_path,
                spec,
                temp_dir=spill_dir,
                deceased_person_ids=verified_deceased_ids,
                deceased_dod_years=computed_deceased_dod_years,
                retained_disclosure_ids=retained_disclosure_ids,
            )

        tmp_path.replace(out_path)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise

    stats: dict[str, Any] = {
        "dataset": spec.dataset,
        "table": spec.table,
        "rows": written_rows,
        "decompressed_bytes": dump.decompressed_bytes,
        "dump_date": dump_date,
        "source_sha256": observed_sha256,
        "output_bytes": out_path.stat().st_size,
    }
    if dataset == PEOPLE_DATASET:
        stats["living_people_rows"] = living_people_rows
        stats["deceased_people_rows"] = deceased_people_rows
        stats["scrubbed_living_people_dob_rows"] = scrubbed_living_people_dob_rows
    elif dataset == AO10_PARENT_DATASET:
        stats["raw_rows"] = raw_rows
        stats["withheld_living_judge_rows"] = withheld_living_judge_rows
        stats["blanked_redacted_rows"] = blanked_redacted_rows
        stats["scrubbed_pdf_path_rows"] = scrubbed_pdf_path_rows
        stats["scrubbed_addendum_pii_rows"] = scrubbed_addendum_pii_rows
    elif dataset in AO10_CHILD_DATASETS:
        stats["raw_rows"] = raw_rows
        stats["withheld_living_judge_rows"] = withheld_living_judge_rows
        stats["blanked_redacted_rows"] = blanked_redacted_rows
    return (
        out_path,
        stats,
        computed_deceased_dod_years if dataset == PEOPLE_DATASET else None,
        frozenset(computed_retained_disclosures) if computed_retained_disclosures is not None else None,
    )


def build_reference_table(
    dataset: str,
    local_file: Path,
    output_dir: Path,
    *,
    dump_date: str = DEFAULT_DUMP_DATE,
    as_of: date | None = None,
    source_sha256: str | None = None,
    piece_bytes: int = DEFAULT_PIECE_BYTES,
    parse_workers: int = DEFAULT_PARSE_WORKERS,
    decompression_threads: int = DEFAULT_DECOMPRESSION_THREADS,
    max_compressed_bytes: int = DEFAULT_MAX_COMPRESSED_BYTES,
    max_decompressed_bytes: int = DEFAULT_MAX_DECOMPRESSED_BYTES,
    deceased_person_ids: AbstractSet[str] | None = None,
    deceased_dod_years: Mapping[str, int] | None = None,
    retained_disclosure_ids: AbstractSet[str] | None = None,
) -> tuple[Path, dict[str, Any]]:
    """Build one typed, receipts-free CourtListener reference Parquet table from its retained ``.csv.bz2``."""
    out_path, stats, _, _ = _build_reference_table_impl(
        dataset,
        local_file,
        output_dir,
        dump_date=dump_date,
        as_of=as_of,
        source_sha256=source_sha256,
        piece_bytes=piece_bytes,
        parse_workers=parse_workers,
        decompression_threads=decompression_threads,
        max_compressed_bytes=max_compressed_bytes,
        max_decompressed_bytes=max_decompressed_bytes,
        deceased_person_ids=deceased_person_ids,
        deceased_dod_years=deceased_dod_years,
        retained_disclosure_ids=retained_disclosure_ids,
    )
    return out_path, stats


def _ordered_build_datasets(selected: tuple[str, ...]) -> tuple[str, ...]:
    """Order ``selected`` so ``people-db-people`` builds first and ``financial-disclosures`` precedes AO-10 children."""
    first = [ds for ds in selected if ds == PEOPLE_DATASET]
    middle = [ds for ds in selected if ds != PEOPLE_DATASET and ds not in AO10_DATASETS]
    ao10_parent = [ds for ds in selected if ds == AO10_PARENT_DATASET]
    ao10_children = [ds for ds in selected if ds in AO10_CHILD_DATASETS]
    return tuple(first + middle + ao10_parent + ao10_children)


def build_courtlistener_reference_tables(
    inputs_by_dataset: Mapping[str, Path],
    output_dir: Path,
    *,
    dump_date: str = DEFAULT_DUMP_DATE,
    as_of: date | None = None,
    expected_sha256s: Mapping[str, str] | None = None,
    datasets: Sequence[str] | None = None,
    piece_bytes: int = DEFAULT_PIECE_BYTES,
    parse_workers: int = DEFAULT_PARSE_WORKERS,
    decompression_threads: int = DEFAULT_DECOMPRESSION_THREADS,
    max_compressed_bytes: int = DEFAULT_MAX_COMPRESSED_BYTES,
    max_decompressed_bytes: int = DEFAULT_MAX_DECOMPRESSED_BYTES,
) -> tuple[list[Path], dict[str, dict[str, Any]]]:
    """Build all 19 CourtListener small-reference tables atomically into ``output_dir``."""
    selected = tuple(spec.dataset for spec in TABLE_SPECS) if datasets is None else tuple(datasets)
    if len(set(selected)) != len(selected):
        raise ValueError("CourtListener reference build received duplicate dataset names")
    for ds in selected:
        if ds in SKIPPED_STUB_DATASETS:
            raise ValueError(f"CourtListener stub dataset {ds!r} is explicitly excluded and cannot be built")
        if ds not in SPECS_BY_DATASET:
            raise ValueError(f"Unknown CourtListener small-reference dataset {ds!r}")
    if any(ds in SKIPPED_STUB_DATASETS for ds in inputs_by_dataset):
        present_stubs = sorted(set(inputs_by_dataset) & SKIPPED_STUB_DATASETS)
        raise ValueError(f"CourtListener stub dataset(s) explicitly excluded: {', '.join(present_stubs)}")
    if any(ds in AO10_DATASETS for ds in selected) and (
        PEOPLE_DATASET not in selected or PEOPLE_DATASET not in inputs_by_dataset
    ):
        raise ValueError(
            "CourtListener AO-10 financial disclosure build requires 'people-db-people' (court_people) "
            "to verify living-judge vital status under the Daniel Anderl Act"
        )
    if any(ds in AO10_CHILD_DATASETS for ds in selected) and (
        AO10_PARENT_DATASET not in selected or AO10_PARENT_DATASET not in inputs_by_dataset
    ):
        raise ValueError(
            "CourtListener AO-10 child table build requires 'financial-disclosures' (court_financial_disclosures) "
            "to enforce living-judge withholding and referential integrity"
        )
    if missing := [ds for ds in selected if ds not in inputs_by_dataset]:
        raise ValueError(f"CourtListener reference build missing input file(s): {', '.join(missing)}")

    resolved_as_of = datetime.now(UTC).date() if as_of is None else as_of
    build_order = _ordered_build_datasets(selected)
    built_by_dataset: dict[str, Path] = {}
    stats_by_table: dict[str, dict[str, Any]] = {}
    deceased_dod_years: dict[str, int] | None = None
    retained_disclosure_ids: frozenset[str] | None = None

    for ds in build_order:
        expected_sha = None if expected_sha256s is None else expected_sha256s.get(ds)
        out_path, table_stats, derived_dod_years, derived_disclosures = _build_reference_table_impl(
            ds,
            inputs_by_dataset[ds],
            output_dir,
            dump_date=dump_date,
            as_of=resolved_as_of,
            source_sha256=expected_sha,
            piece_bytes=piece_bytes,
            parse_workers=parse_workers,
            decompression_threads=decompression_threads,
            max_compressed_bytes=max_compressed_bytes,
            max_decompressed_bytes=max_decompressed_bytes,
            deceased_person_ids=frozenset(deceased_dod_years) if ds == AO10_PARENT_DATASET and deceased_dod_years is not None else None,
            deceased_dod_years=deceased_dod_years if ds == AO10_PARENT_DATASET else None,
            retained_disclosure_ids=retained_disclosure_ids if ds in AO10_CHILD_DATASETS else None,
        )
        built_by_dataset[ds] = out_path
        stats_by_table[table_stats["table"]] = table_stats
        if ds == PEOPLE_DATASET:
            deceased_dod_years = derived_dod_years
        elif ds == AO10_PARENT_DATASET:
            retained_disclosure_ids = derived_disclosures

    paths = [built_by_dataset[ds] for ds in selected]
    return paths, stats_by_table
