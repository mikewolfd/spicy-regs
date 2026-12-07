"""Build a local member-mention generation from selected native publication tables."""

from __future__ import annotations

import argparse
import errno
import hashlib
import inspect
import json
import re
from collections import Counter
from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from html.parser import HTMLParser
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from spicy_regs.contract_types import described_schema
from spicy_regs.generations import build_generation, verify_generation
from spicy_regs.transforms import member_mention_fields
from spicy_regs.transforms.native_publication_fields import FCC_NONCOMMENT_ROLES, FIELD_STEP, field_columns, field_values

FAMILY = "member-mentions"
OCCURRENCES = "member_mention_occurrences.parquet"
INPUTS = "member_mention_inputs.parquet"
DATE_RULE_VERSION = "member-mention-date/2"
TABLE_METADATA = Path(__file__).parents[1] / "table_metadata.json"
NATIVE_PROSE = "retained_native_prose"


@dataclass(frozen=True)
class Source:
    keys: tuple[str, ...]
    dates: tuple[str, ...]
    fields: tuple[str, ...]


def _source(keys: str, dates: str, fields: str) -> Source:
    return Source(tuple(keys.split()), tuple(dates.split()), tuple(fields.split()))


SOURCES: dict[str, Source] = {
    "administration_policy_statements": _source("statement_id", "date_issued", "document_title"),
    "amendments": _source(
        "amendment_id source_revision_sha256", "proposed_date submitted_date", "purpose description latest_action_text"
    ),
    "bill_actions": _source("bill_id action_index", "action_date", "action_text"),
    "bill_publisher_summaries": _source("bill_id summary_version_code", "action_date", "action_desc summary_html"),
    "bill_sections": _source("bill_id version_code printing_id seq", "version_date", "heading body"),
    "bill_summaries": _source("bill_id version_code printing_id", "", "summary top_provisions[]"),
    "cbo_cost_estimates": _source(
        "bill_id publication_id", "pub_date", "title description restatements[].title restatements[].description"
    ),
    "cbo_feed_items": _source("publication_id", "pub_date", "title description"),
    "cfr_sections": _source("granule_id package_id", "", "heading"),
    "committee_directory_entries": _source("congress source_granule source_line", "edition_date", "printed_text note"),
    "committee_meetings": _source(
        "congress chamber event_id",
        "meeting_date",
        "title meeting_documents[].description meeting_documents[].name videos[].name",
    ),
    "committee_reports": _source("package_id part_id last_modified", "date_issued", "title"),
    "congress_bills": _source(
        "bill_id",
        "introduced_date",
        "title short_title title_history[].title constitutional_authority_statement_text latest_action_text",
    ),
    "court_opinion_texts": _source("opinion_id", "", "markdown"),
    "crs_report_files": _source("report_id metadata_update_date rendition publisher_version", "", "text_content"),
    "crs_reports": _source(
        "report_id update_date version", "published_date", "title summary related_materials[].title"
    ),
    "docket_attributes": _source("docket_id", "", "short_title keywords[] program field2"),
    "dockets": _source("docket_id", "", "title abstract"),
    "document_attributes": _source("document_id", "author_date", "doc_abstract subject reg_writer_instruction"),
    "documents": _source("document_id", "posted_date", "title text_content attachment_records[].title"),
    "executive_order_observations": _source(
        "source_record_id", "signing_date publication_date", "title body_text disposition_notes executive_order_notes"
    ),
    "fcc_filings": _source(
        "id_submission",
        "date_submission date_received",
        "text_data proceedings[].name proceedings[].description proceedings[].description_display documents[].description",
    ),
    "fcc_proceedings": _source("id_proceeding", "date_created", "name description"),
    "federal_register": _source(
        "document_number publication_date",
        "publication_date",
        "title abstract action disposition_notes executive_order_notes",
    ),
    "federal_register_document_bodies": _source("source_record_id", "publication_date", "title body_text"),
    "gao_decisions": _source(
        "decision_number",
        "decided_date released_date",
        "title summary abstract description body_text full_text text_content text",
    ),
    "gao_recommendations": _source("recommendation_id", "publication_date", "publication_title recommendation"),
    "gao_reports": _source("report_id", "published_date", "title abstract body_text full_text text_content text"),
    "hearing_transcripts": _source(
        "package_id body_version_id last_modified", "held_date date_issued", "title body_text"
    ),
    "house_communications": _source(
        "congress communication_type number",
        "congressional_record_date",
        "abstract report_nature legal_authority record_entry_text",
    ),
    "house_disclosure_transactions": _source("transaction_id", "transaction_date", "asset_raw details_raw"),
    "law_sections": _source("law_id seq", "", "heading body"),
    "laws": _source("law_id", "approved_date", "title uslm_title law_body_remainder latest_action_text"),
    "lobbying_activities": _source("filing_uuid activity_index", "", "description"),
    "lobbying_filings": _source("filing_uuid", "", "lobbying_activities[].description"),
    "nominations": _source("nomination_id", "received_date", "description organization latest_action_text"),
    "report_sections": _source("package_id part_id last_modified seq", "", "heading body"),
    "statute_compilation_sections": _source("compilation_id file_id seq", "", "heading body"),
    "statute_compilations": _source("compilation_id file_id", "", "title short_title preface_text body_remainder"),
    "treaties": _source("treaty_id", "transmitted_date", "formal_title short_title titles[].title resolution_text"),
    "unified_agenda": _source("rin agenda_edition", "", "title abstract legal_deadlines[].dline_desc"),
    "uscode_edition_sections": _source("observation_id edition_id", "", "body_text"),
    "uscode_editions": _source("edition_id", "", "title"),
    NATIVE_PROSE: _source("original_sha256 locator native_collection native_field", "effective_date", "text"),
}


def _extend_sources() -> None:
    metadata = json.loads(TABLE_METADATA.read_text())
    for table, fields in member_mention_fields.PROSE_FIELDS.items():
        columns = metadata[table]
        source = SOURCES.get(table)
        if source is None:
            keys = columns["identity_columns"] or member_mention_fields.SOURCE_LOCATOR_COLUMNS.get(table, "").split()
            if not keys:
                raise ValueError(f"No exact source identity declared for member mentions in {table}")
            dates = tuple(member_mention_fields.NATIVE_DATES.get(table, "").split())
            source = Source(tuple(keys), dates, ())
        SOURCES[table] = Source(source.keys, source.dates, tuple(dict.fromkeys((*source.fields, *fields.split()))))


_extend_sources()

ISO_DAY = re.compile(r"\d{4}(?:-\d{2}-\d{2}|\d{4})(?:[T ]|$)")
PAGE_MARKER_COMMENT = re.compile(r"[ \t]*PDFPage:\d+[ \t]*")
PAGE_MARKER = re.compile("<!--" + PAGE_MARKER_COMMENT.pattern + "-->")


@dataclass(frozen=True)
class ParentScope:
    table: str
    keys: tuple[str, ...]
    fields: tuple[str, ...]
    source_keys: tuple[str, ...] = ()


PARENT_DATES = {
    "crs_report_files": ParentScope(
        "crs_reports",
        ("report_id", "metadata_update_date", "qualified_publisher_version"),
        ("published_date",),
        ("report_id", "update_date", "version"),
    ),
    "law_sections": ParentScope("laws", ("law_id",), ("approved_date",)),
    "report_sections": ParentScope("committee_reports", ("package_id", "part_id", "last_modified"), ("date_issued",)),
}
PERIOD_FIELDS = {
    "cfr_sections": ("edition_year",),
    "lobbying_filings": ("filing_year+filing_period+filing_type",),
    "statute_compilations": ("current_through_date",),
    "unified_agenda": ("agenda_edition",),
    "uscode_editions": ("native_publication_year", "release_point"),
}
PARENT_PERIODS = {
    "lobbying_activities": ParentScope("lobbying_filings", ("filing_uuid",), PERIOD_FIELDS["lobbying_filings"]),
    "statute_compilation_sections": ParentScope(
        "statute_compilations", ("compilation_id", "file_id"), PERIOD_FIELDS["statute_compilations"]
    ),
    "uscode_edition_sections": ParentScope("uscode_editions", ("edition_id",), PERIOD_FIELDS["uscode_editions"]),
}
OBSERVED_FIELDS = {"lobbying_filings": ("dt_posted",)}
PARENT_OBSERVATIONS = {
    "lobbying_activities": ParentScope("lobbying_filings", ("filing_uuid",), OBSERVED_FIELDS["lobbying_filings"]),
}
NESTED_DATES = {
    ("bill_actions", "action_recorded_votes[].full_action_name"): "date",
    ("cbo_cost_estimates", "restatements[].title"): "pub_date",
    ("cbo_cost_estimates", "restatements[].description"): "pub_date",
    ("congress_bills", "related_bills[].latest_action_text"): "latest_action_date",
    ("unified_agenda", "timetable[].action"): "date",
    ("unified_agenda", "timetable[].fr_citation"): "date",
}
QUARTERS = {"first_quarter": 1, "second_quarter": 2, "third_quarter": 3, "fourth_quarter": 4}
FIELD_DATES = {
    ("amendments", "latest_action_text"): ("latest_action_date",),
    ("bill_actions", "action_recorded_votes[].full_action_name"): (),
    ("congress_bills", "latest_action_text"): ("latest_action_date",),
    ("congress_bills", "related_bills[].latest_action_text"): (),
    ("congress_bills", "related_bills[].title"): (),
    ("congress_bills", "stage_source_text"): (),
    ("congress_bills", "title_history[].title"): (),
    ("cbo_cost_estimates", "restatements[].title"): (),
    ("cbo_cost_estimates", "restatements[].description"): (),
    ("fcc_filings", "proceedings[].name"): (),
    ("fcc_filings", "proceedings[].description"): (),
    ("fcc_filings", "proceedings[].description_display"): (),
    ("federal_register", "regulations_dot_gov_supporting_documents[].title"): (),
    ("fec_allocated_disbursements", "event_description"): ("event_purpose_date",),
    ("fec_loan_terms", "authorized_title"): ("authorized_signed_date",),
    ("laws", "latest_action_text"): ("latest_action_date",),
    ("nominations", "latest_action_text"): ("latest_action_date",),
    ("oira_meetings", "title"): (),
}

OCCURRENCE_SCHEMA = pa.schema(
    [
        ("source_table", pa.string()),
        ("source_member", pa.string()),
        ("source_member_sha256", pa.string()),
        ("source_row", pa.int64()),
        ("source_key", pa.string()),
        ("source_field", pa.string()),
        ("source_path", pa.string()),
        ("source_text_sha256", pa.string()),
        ("source_date", pa.date32()),
        ("source_date_field", pa.string()),
        ("date_source_member_sha256", pa.string()),
        ("date_source_row", pa.int64()),
        ("source_period", pa.string()),
        ("source_period_field", pa.string()),
        ("period_source_member_sha256", pa.string()),
        ("period_source_row", pa.int64()),
        ("source_period_start", pa.date32()),
        ("source_period_end_exclusive", pa.date32()),
        ("source_observation_date", pa.string()),
        ("source_observation_date_field", pa.string()),
        ("observation_date_source_member_sha256", pa.string()),
        ("observation_date_source_row", pa.int64()),
        ("start", pa.int64()),
        ("end", pa.int64()),
        ("quote", pa.string()),
        ("bioguide", pa.string()),
        ("rule", pa.string()),
    ]
)
INPUT_SCHEMA = pa.schema(
    [
        ("input_kind", pa.string()),
        ("table", pa.string()),
        ("member", pa.string()),
        ("sha256", pa.string()),
        ("bytes", pa.int64()),
        ("scope", pa.string()),
        ("rows", pa.int64()),
        ("values", pa.int64()),
        ("occurrences", pa.int64()),
        ("unresolved", pa.int64()),
    ]
)


@dataclass(frozen=True)
class Member:
    path: Path
    sha256: str
    size: int
    state: tuple[int, int, int, int, int]

    def check(self) -> None:
        if self.state != _file_state(self.path):
            raise ValueError(f"Input changed during member-mention build: {self.path}")


@dataclass(frozen=True)
class DateWitness:
    value: date | str
    field: str
    member: str
    row: int


def _file_state(path: Path) -> tuple[int, int, int, int, int]:
    info = path.stat()
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns


def _file_sha(path: Path) -> str:
    with path.open("rb") as stream:
        return "sha256:" + hashlib.file_digest(stream, "sha256").hexdigest()


def _member(path: Path) -> Member:
    path = path.resolve(strict=True)
    state = _file_state(path)
    member = Member(path, _file_sha(path), state[2], state)
    member.check()
    return member


def _json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), sort_keys=True, default=str)


def _input_members(
    input_dir: Path | None, explicit: Mapping[str, Path], selected: Sequence[str]
) -> dict[str, list[Member]]:
    if set(explicit) - SOURCES.keys() or set(selected) - SOURCES.keys():
        raise ValueError("Unknown member-mention publication table")
    tables = set(selected) | set(explicit)
    # Parent tables can supply dates without admitting their own prose.
    for parents in (PARENT_DATES, PARENT_PERIODS, PARENT_OBSERVATIONS):
        tables.update(parents[table].table for table in tables & parents.keys())
    result = {}
    for table in sorted(tables):
        root = explicit.get(table)
        if root is None and input_dir is not None:
            single = input_dir / (table + ".parquet")
            split = input_dir / table
            if single.exists() and split.exists():
                raise ValueError(f"Both single-file and partitioned inputs exist for {table}")
            root = single if single.is_file() else split
        if root is None or not root.exists():
            if table in explicit:
                raise FileNotFoundError(root)
            result[table] = []
        elif root.is_dir():
            paths = {path.resolve(strict=True) for path in root.rglob("*.parquet")}
            result[table] = [_member(path) for path in sorted(paths)]
        else:
            result[table] = [_member(root)]
    return result


def _parquet_rows(path: Path, columns: Iterable[str]) -> Iterator[dict]:
    parquet = pq.ParquetFile(path)
    names = set(parquet.schema_arrow.names)
    projected = sorted(set(columns) & names)
    for batch in parquet.iter_batches(columns=projected, batch_size=128):
        yield from batch.to_pylist()


def _as_date(value: object) -> date | None:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, str) and ISO_DAY.match(value):
        try:
            return date.fromisoformat(value) if len(value) == 10 else datetime.fromisoformat(value).date()
        except ValueError:
            return None
    return None


def _key(row: Mapping, fields: Iterable[str]) -> tuple[str | None, ...]:
    return tuple(None if row.get(field) is None else str(row[field]) for field in fields)


def _scope_key(row: Mapping, fields: tuple[str, ...], revision: bool) -> tuple[str | None, ...]:
    values = _key(row, fields)
    if not revision or not all(values):
        return values
    try:
        updated = datetime.fromisoformat(values[1] or "")
    except ValueError:
        return values[0], None, values[2]
    return values[0], updated.astimezone(UTC).isoformat() if updated.tzinfo is not None else None, values[2]


def _scope_columns(fields: Iterable[str]) -> set[str]:
    return {part for field in fields for part in field.split("+")}


def _scope_witness(
    table: str,
    row: Mapping,
    names: Sequence[str],
    member: Member,
    row_index: int,
    *,
    period: bool,
) -> DateWitness | None:
    for name in names:
        if period:
            parts = [row.get(part) for part in name.split("+")]
            value = (
                " / ".join(str(part).strip() for part in parts)
                if all(part not in (None, "") for part in parts)
                else None
            )
        else:
            requirement = member_mention_fields.DATE_REQUIREMENTS.get((table, name))
            if requirement is not None and row.get(requirement[0]) not in requirement[1]:
                continue
            value = _as_date(row.get(name))
        if value:
            return DateWitness(value, f"{table}.{name}", member.sha256, row_index)
    return None


def _parent_scopes(
    parent: ParentScope | None,
    members: Mapping[str, list[Member]],
    *,
    period: bool = False,
) -> dict[tuple[str | None, ...], DateWitness | None]:
    if parent is None:
        return {}
    keys = parent.source_keys or parent.keys
    revision = bool(parent.source_keys)
    found: dict[tuple[str | None, ...], DateWitness | None] = {}
    for member in members.get(parent.table, []):
        for row_index, row in enumerate(_parquet_rows(member.path, (*keys, *_scope_columns(parent.fields)))):
            identity = _scope_key(row, keys, revision)
            if not identity[0] or (revision and not all(identity)):
                continue
            witness = _scope_witness(parent.table, row, parent.fields, member, row_index, period=period)
            if identity in found:
                previous = found[identity]
                if previous is not None and (
                    witness is None or (previous.value, previous.field) != (witness.value, witness.field)
                ):
                    found[identity] = None
            else:
                found[identity] = witness
    return found


def _scope_at(
    parent: ParentScope | None,
    observed: Mapping[tuple[str | None, ...], DateWitness | None],
    row: Mapping,
) -> DateWitness | None:
    if not observed or parent is None:
        return None
    return observed.get(_scope_key(row, parent.keys, bool(parent.source_keys)))


def _quarter_bounds(witness: DateWitness | None) -> tuple[date, date] | None:
    if witness is None or witness.field != "lobbying_filings.filing_year+filing_period+filing_type":
        return None
    parts = str(witness.value).split(" / ")
    if len(parts) != 3:
        return None
    year, value, filing_type = parts
    quarter = QUARTERS.get(value)
    if quarter is None or filing_type not in {
        f"Q{quarter}",
        f"Q{quarter}Y",
        f"{quarter}A",
        f"{quarter}AY",
        f"{quarter}T",
        f"{quarter}TY",
    }:
        return None
    try:
        start = date(int(year), 3 * quarter - 2, 1)
        end = date(int(year) + 1, 1, 1) if quarter == 4 else date(int(year), 3 * quarter + 1, 1)
    except ValueError:
        return None
    return start, end


def _field_columns(member: Member, source: Source) -> dict[str, tuple[str, ...]]:
    return field_columns(pq.ParquetFile(member.path).schema_arrow, source.fields)


class _VisibleHTML(HTMLParser):
    """Yield exact visible source runs without attributing text to HTML markup."""

    def __init__(self, text: str):
        super().__init__(convert_charrefs=False)
        self.text = text
        self.spans: list[tuple[int, int]] = []
        self.starts = [0]
        self.hidden: list[str] = []
        self.starts.extend(index + 1 for index, ch in enumerate(text) if ch == "\n")
        self.feed(text)
        self.close()
        self.runs = []
        for start, end in self.spans:
            fragment = PAGE_MARKER.sub(lambda mark: " " * len(mark[0]), text[start:end])
            if fragment.strip():
                self.runs.append((start, fragment))

    def handle_starttag(self, tag, attrs):
        if tag in {"script", "style", "template"}:
            self.hidden.append(tag)

    def handle_endtag(self, tag):
        if self.hidden and self.hidden[-1] == tag:
            self.hidden.pop()

    def _offset(self) -> int:
        line, column = self.getpos()
        return self.starts[line - 1] + column

    def _visible_span(self, start: int, end: int) -> None:
        if self.hidden:
            return
        if self.spans and self.spans[-1][1] == start:
            self.spans[-1] = self.spans[-1][0], end
        else:
            self.spans.append((start, end))

    def handle_data(self, data):
        start = self._offset()
        self._visible_span(start, start + len(data))

    def _reference(self, spelling: str) -> None:
        start = self._offset()
        end = start + len(spelling)
        if self.text[end : end + 1] == ";":
            end += 1
        self._visible_span(start, end)

    def handle_entityref(self, name):
        self._reference("&" + name)

    def handle_charref(self, name):
        self._reference("&#" + name)

    def handle_comment(self, data):
        if PAGE_MARKER_COMMENT.fullmatch(data):
            start = self._offset()
            self._visible_span(start, start + len(data) + len("<!---->"))


def _scan(
    index,
    text: str,
    column: str,
    as_of: date | None,
    during: tuple[date, date] | None,
    *,
    native_field: str | None = None,
    require_congressional_title: bool = False,
) -> Iterator[tuple[int, int, str, str | None, str]]:
    if native_field is not None and native_field.startswith("/"):
        is_html = False
    else:
        label = (native_field or column).lower()
        markup_field = (
            label in {"html", "[document text]"}
            or label.endswith(("_html", "_xml"))
            or label.startswith(("html_", "xml_", "field-start:"))
        )
        is_html = markup_field or text.lstrip().startswith("<")
    runs = _VisibleHTML(text).runs if is_html else ((0, text),)
    qualifier = {"require_congressional_title": True} if require_congressional_title else {}
    for base, fragment in runs:
        if as_of is not None:
            matches = index.scan(fragment, as_of=as_of.isoformat(), **qualifier)
        elif during is not None:
            matches = index.scan(fragment, during=(during[0].isoformat(), during[1].isoformat()), **qualifier)
        else:
            matches = index.scan(fragment, **qualifier)
        for mention in matches:
            start, end = mention.start, mention.end
            if not (0 <= start < end <= len(fragment)) or mention.quote != fragment[start:end]:
                raise ValueError("Member-mention reader returned an invalid native span")
            quote = text[base + start : base + end]
            if quote == mention.quote:
                yield base + start, base + end, quote, mention.bioguide, mention.rule


def _observations(
    index,
    table: str,
    member: Member,
    parent_scopes: tuple[Mapping, Mapping, Mapping],
    counters: Counter,
    fields: Mapping[str, tuple[str, ...]],
) -> Iterator[dict]:
    source = SOURCES[table]
    date_parent, period_parent, observed_parent = (
        scopes.get(table) for scopes in (PARENT_DATES, PARENT_PERIODS, PARENT_OBSERVATIONS)
    )
    parent_keys = {k for parent in (date_parent, period_parent, observed_parent) if parent for k in parent.keys}
    field_dates = {field: FIELD_DATES.get((table, field), source.dates) for field in fields}
    columns = {path[0] for path in fields.values()} | set((*source.keys, *parent_keys))
    dates = {date_field for choices in field_dates.values() for date_field in choices}
    columns.update(dates)
    columns.update(
        guard
        for (owner, field), (guard, _) in member_mention_fields.DATE_REQUIREMENTS.items()
        if owner == table and field in dates
    )
    columns.update(_scope_columns(PERIOD_FIELDS.get(table, ())))
    columns.update(_scope_columns(OBSERVED_FIELDS.get(table, ())))
    if table == "fcc_filings":
        columns.update(("submission_type", "express_comment"))
    for row_number, row in enumerate(_parquet_rows(member.path, columns)):
        counters["rows"] += 1
        if table == "fcc_filings":
            role = str(row.get("submission_type") or "").strip().upper()
            if row.get("express_comment") is not False or role not in FCC_NONCOMMENT_ROLES:
                counters["comment_or_unqualified_fcc_rows"] += 1
                continue
        source_identity = {key: row[key] for key in source.keys if row.get(key) is not None}
        if table == NATIVE_PROSE and not all(
            isinstance(source_identity.get(key), str) and source_identity[key].strip() for key in source.keys
        ):
            raise ValueError(f"Missing native text identity in {member.path} row {row_number}")
        native_key = _json(source_identity)
        collection = str(source_identity.get("native_collection", "")).casefold().removeprefix("family:")
        court_text = table.startswith(("court_", "courtlistener_", "scdb_", "fjc_")) or collection.startswith(
            ("courtlistener/", "courtlistener-", "court-", "scdb/", "scdb-", "fjc/", "fjc-")
        )
        base_date = _scope_at(date_parent, parent_scopes[0], row)
        period = _scope_witness(table, row, PERIOD_FIELDS.get(table, ()), member, row_number, period=True)
        period = period or _scope_at(period_parent, parent_scopes[1], row)
        during = _quarter_bounds(period)
        observation = _scope_witness(table, row, OBSERVED_FIELDS.get(table, ()), member, row_number, period=True)
        observation = observation or _scope_at(observed_parent, parent_scopes[2], row)
        for field, (column, *steps) in fields.items():
            field_witness = (
                _scope_witness(table, row, field_dates[field], member, row_number, period=False) or base_date
            )
            nested_date = NESTED_DATES.get((table, field))
            native_field = source_identity["native_field"] if table == NATIVE_PROSE else None
            root = FIELD_STEP.findall(field)[0]
            source_field = native_field or column + field[len(root) :]
            for path, text, native_item in field_values(row, column, tuple(steps), counters):
                counters["values"] += 1
                witness = field_witness
                if nested_date and native_item is not None and (native_day := _as_date(native_item.get(nested_date))):
                    date_path = path.rsplit(".", 1)[0] + "." + nested_date
                    witness = DateWitness(native_day, f"{table}.{date_path}", member.sha256, row_number)
                as_of = witness.value if witness is not None and isinstance(witness.value, date) else None
                text_digest = None
                for start, end, quote, bioguide, rule in _scan(
                    index,
                    text,
                    column,
                    as_of,
                    during,
                    native_field=native_field,
                    require_congressional_title=court_text,
                ):
                    if text_digest is None:
                        text_digest = "sha256:" + hashlib.sha256(text.encode()).hexdigest()
                    counters["occurrences"] += 1
                    counters["unresolved"] += bioguide is None
                    yield {
                        "source_table": table,
                        "source_member": str(member.path),
                        "source_member_sha256": member.sha256,
                        "source_row": row_number,
                        "source_key": native_key,
                        "source_field": source_field,
                        "source_path": source_identity["locator"] if table == NATIVE_PROSE else path,
                        "source_text_sha256": text_digest,
                        "source_date": as_of,
                        "source_date_field": witness.field if witness else None,
                        "date_source_member_sha256": witness.member if witness else None,
                        "date_source_row": witness.row if witness else None,
                        "source_period": period.value if period else None,
                        "source_period_field": period.field if period else None,
                        "period_source_member_sha256": period.member if period else None,
                        "period_source_row": period.row if period else None,
                        "source_period_start": during[0] if during is not None else None,
                        "source_period_end_exclusive": during[1] if during is not None else None,
                        "source_observation_date": observation.value if observation else None,
                        "source_observation_date_field": observation.field if observation else None,
                        "observation_date_source_member_sha256": observation.member if observation else None,
                        "observation_date_source_row": observation.row if observation else None,
                        "start": start,
                        "end": end,
                        "quote": quote,
                        "bioguide": bioguide,
                        "rule": rule,
                    }


def _write_parquet(path: Path, schema: pa.Schema, rows: Iterable[dict]) -> None:
    with pq.ParquetWriter(path, schema, compression="zstd") as writer:
        batch = []
        for row in rows:
            batch.append(row)
            if len(batch) >= 8192:
                writer.write_table(pa.Table.from_pylist(batch, schema=schema))
                batch.clear()
        if batch:
            writer.write_table(pa.Table.from_pylist(batch, schema=schema))


def _receipt(kind: str, table: str | None, member: Member | None, scope: object, counts: Counter | None = None) -> dict:
    return {
        "input_kind": kind,
        "table": table,
        "member": str(member.path) if member else None,
        "sha256": member.sha256 if member else None,
        "bytes": member.size if member else None,
        "scope": _json(scope),
        **{key: (counts or {}).get(key) for key in ("rows", "values", "occurrences", "unresolved")},
    }


def _output_rows(
    index, tables: Mapping[str, list[Member]], selected: Sequence[str], receipts: list[dict]
) -> Iterator[dict]:
    for name, members in tables.items():
        if name not in selected:
            receipts.extend(_receipt("date-parent", name, item, "exact key date lookup") for item in members)
            continue
        source = SOURCES[name]
        if not members:
            receipts.append(_receipt("not-supplied", name, None, {"declared_fields": source.fields}))
            continue
        dates = _parent_scopes(PARENT_DATES.get(name), tables)
        periods = _parent_scopes(PARENT_PERIODS.get(name), tables, period=True)
        observations = _parent_scopes(PARENT_OBSERVATIONS.get(name), tables, period=True)
        for member in members:
            fields = _field_columns(member, source)
            counters: Counter = Counter()
            yield from _observations(index, name, member, (dates, periods, observations), counters, fields)
            receipts.append(
                _receipt(
                    "table",
                    name,
                    member,
                    {
                        "read_fields": fields,
                        "missing_fields": sorted(set(source.fields) - fields.keys()),
                        "unsupported_values": counters["unsupported_values"],
                        "comment_or_unqualified_fcc_rows": counters["comment_or_unqualified_fcc_rows"],
                        "date_columns": source.dates,
                        "period_columns": PERIOD_FIELDS.get(name, ()),
                        "observation_date_columns": OBSERVED_FIELDS.get(name, ()),
                    },
                    counts=Counter({key: counters[key] for key in ("rows", "values", "occurrences", "unresolved")}),
                )
            )


def build_member_mentions(
    output_dir: Path,
    *,
    roster: Sequence[Path],
    input_dir: Path | None = None,
    sources: Mapping[str, Path] | None = None,
    tables: Sequence[str] | None = None,
    roster_as_of: date | None = None,
) -> Path:
    """Create or reuse one immutable local generation for the exact source scope."""
    from spicy_docs_members import MemberMentionIndex, nickname_table_sha256

    if not roster:
        raise ValueError("Select at least one retained legislator roster")
    sources = sources or {}
    selected = sorted(set(tables if tables is not None else sources if sources and input_dir is None else SOURCES))
    inputs = _input_members(input_dir, sources, selected)
    rosters = [_member(path) for path in sorted({p.resolve() for p in roster})]
    roster_horizon = roster_as_of.isoformat() if roster_as_of is not None else None
    reader = _member(Path(inspect.getfile(MemberMentionIndex)))
    adapter = _member(Path(__file__))
    field_policy = _member(Path(inspect.getfile(member_mention_fields)))
    metadata = _member(TABLE_METADATA)
    nickname_digest = "sha256:" + nickname_table_sha256()
    processors = (adapter, reader, field_policy, metadata)
    all_members = (*rosters, *processors, *(item for group in inputs.values() for item in group))
    receipts = [_receipt("processor", None, item, DATE_RULE_VERSION) for item in processors]
    receipts.append(
        {
            **_receipt("processor-resource", None, None, "shared canonical legislator nickname table"),
            "member": "spicy_docs_members:person_nicknames.csv",
            "sha256": nickname_digest,
        }
    )
    manifest = [(name, [(str(item.path), item.sha256) for item in members]) for name, members in inputs.items()]
    run_key = hashlib.sha256(
        _json(
            [
                selected,
                manifest,
                [(str(r.path), r.sha256) for r in rosters],
                roster_horizon,
                [processor.sha256 for processor in processors],
                nickname_digest,
                pa.__version__,
            ]
        ).encode()
    ).hexdigest()
    output_dir = output_dir.resolve()
    output_dir.mkdir(parents=True, exist_ok=True)
    destination = output_dir / run_key
    if destination.exists():
        verify_generation(destination)
        for item in all_members:
            item.check()
        return destination
    records: list[dict] = []
    for source in rosters:
        data = json.loads(source.path.read_bytes())
        if not isinstance(data, list):
            raise ValueError(f"Expected a native legislator roster array: {source.path}")
        for row in data:
            if not isinstance(row, dict):
                raise ValueError(f"Expected a legislator object in {source.path}")
            records.append(row)
        receipts.append(_receipt("roster", None, source, {"records": len(data), "complete_through": roster_horizon}))
    index = MemberMentionIndex.from_legislators(records, roster_as_of=roster_horizon)
    del records
    with TemporaryDirectory(prefix=".member-mentions-", dir=output_dir) as folder:
        temp = Path(folder)
        occurrences, input_receipts = temp / OCCURRENCES, temp / INPUTS
        _write_parquet(occurrences, OCCURRENCE_SCHEMA, _output_rows(index, inputs, selected, receipts))
        _write_parquet(input_receipts, INPUT_SCHEMA, receipts)
        for item in all_members:
            item.check()
        generation = temp / "generation"
        build_generation(
            generation,
            family=FAMILY,
            files=(occurrences, input_receipts),
            expected_keys=(OCCURRENCES, INPUTS),
            schemas={
                Path(OCCURRENCES).stem: described_schema(OCCURRENCE_SCHEMA),
                Path(INPUTS).stem: described_schema(INPUT_SCHEMA),
            },
            owned_output_root=temp,
        )
        try:
            generation.rename(destination)
        except OSError as error:
            if error.errno not in {errno.EEXIST, errno.ENOTEMPTY}:
                raise
            verify_generation(destination)
    return destination


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--roster", type=Path, action="append", required=True, help="Retained legislators JSON (repeatable)"
    )
    parser.add_argument("--roster-as-of", type=date.fromisoformat, help="Last date for which the roster covers service")
    parser.add_argument("--input-dir", type=Path, help="Directory of selected source Parquets")
    parser.add_argument(
        "--source", action="append", default=[], metavar="TABLE=PATH", help="Override a source table path"
    )
    parser.add_argument("--table", action="append", choices=sorted(SOURCES), help="Limit extraction to these tables")
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args(argv)
    explicit = {}
    for argument in args.source:
        table, separator, filename = argument.partition("=")
        if not separator or not filename or table not in SOURCES or table in explicit:
            parser.error(f"Expected one TABLE=PATH per known table: {argument}")
        explicit[table] = Path(filename)
    if args.input_dir is None and not explicit:
        parser.error("Provide --input-dir or at least one --source TABLE=PATH")
    generation = build_member_mentions(
        args.output_dir,
        roster=args.roster,
        input_dir=args.input_dir,
        sources=explicit,
        tables=args.table,
        roster_as_of=args.roster_as_of,
    )
    print(_json({"generation": str(generation)}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
