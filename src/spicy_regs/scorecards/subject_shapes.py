"""Explicit scorecard domain shapes; upstream acquisition rows retain their evidence."""

from __future__ import annotations
import json
import re
from decimal import Decimal
from collections.abc import Mapping
import pyarrow as pa
from spicy_docs.schemas.scorecard_tables import SCORECARD_TABLES

from spicy_regs.scorecards.resolution import LINK_COLUMNS, LINK_KEYS
from spicy_regs.scorecards.text_normalize import clean_prose
from spicy_regs.scorecards.action_comparisons import TABLE as COMPARISON_TABLE, COLUMNS as COMPARISON_COLUMNS, KEYS as COMPARISON_KEYS, STATUSES

PROSE_FIELDS = frozenset({
    "member_name", "title", "methodology_text", "publisher_position_text", "contribution_rule_text",
    "combination_rule_text", "action_text", "reason_text", "notes_text", "eligibility_text",
    "adjustment_text", "result_text", "contribution_text", "scale_text", "edition_label_text",
})
POLICY_VERSION = "scorecards-etl-v2"
ITEMS_POLICY_VERSION = "scorecards-etl-items-v3"
RATING_POLICY_VERSION = "scorecards-etl-ratings-v4"
MEMBER_LINK_POLICY_VERSION = "scorecards-etl-member-links-v5"
ITEM_LINK_POLICY_VERSION = "scorecards-etl-item-links-v3"
COMPARISON_POLICY_VERSION = "scorecards-etl-comparisons-v3"
SOURCE_COLUMNS = {name: contract.columns for name, contract in SCORECARD_TABLES.items()}
SOURCE_COLUMNS.update(LINK_COLUMNS)
SOURCE_COLUMNS[COMPARISON_TABLE] = COMPARISON_COLUMNS
IDENTITIES = {name: contract.identity for name, contract in SCORECARD_TABLES.items()}
IDENTITIES.update(LINK_KEYS)
IDENTITIES[COMPARISON_TABLE] = COMPARISON_KEYS


def source_row_index(name, rows):
    """Index validated source identities while retaining references to existing rows."""
    if name not in IDENTITIES:
        raise ValueError("Unknown scorecard source table: " + name)
    result = {}
    for row in rows:
        key = tuple(row[field] for field in IDENTITIES[name])
        if key in result:
            raise ValueError("Duplicate scorecard source identity: " + name)
        result[key] = row
    return result


DOMAIN_COLUMNS: dict[str, tuple[str, ...]] = {
    COMPARISON_TABLE: COMPARISON_COLUMNS,
    "scorecard_item_links": (
        "scorecard_id",
        "item_id",
        "reference_id",
        "source_reference_id",
        "congress",
        "chamber",
        "session",
        "roll_number",
        "vote_id",
        "bill_id",
        "amendment_id",
    ),
    "scorecard_items": (
        "scorecard_id",
        "item_id",
        "publisher_item_id",
        "item_kind_text",
        "title",
        "item_date_text",
        "congress_text",
        "chamber_text",
        "session_text",
        "roll_number_text",
        "bill_citation_text",
        "amendment_citation_text",
        "references_json",
        "publisher_position_text",
    ),
    "scorecard_member_item_results": (
        "scorecard_id",
        "result_id",
        "metric_id",
        "item_id",
        "participation_id",
        "publisher_member_key",
        "action_text",
        "result_text",
        "contribution_text",
        "contribution_number",
        "eligibility_text",
        "counts_toward_metric",
        "adjustment_text",
        "reason_text",
    ),
    "scorecard_member_links": ("scorecard_id", "publisher_member_key", "bioguide_id"),
    "scorecard_member_ratings": (
        "scorecard_id",
        "metric_id",
        "publisher_member_key",
        "value_text",
        "value_number",
        "value_status_text",
        "rank_text",
        "notes_text",
    ),
    "scorecard_members": (
        "scorecard_id",
        "publisher_member_key",
        "publisher_member_id",
        "identifiers_json",
        "member_name",
        "chamber_text",
        "state",
        "district",
        "party",
        "period_text",
        "eligibility_text",
        "notes_text",
    ),
    "scorecard_methodologies": (
        "scorecard_id",
        "methodology_id",
        "chamber_text",
        "cohort_text",
        "effective_at_text",
        "methodology_text",
        "methodology_url",
        "disclosure_status",
    ),
    "scorecard_metric_components": (
        "scorecard_id",
        "parent_metric_id",
        "component_metric_id",
        "weight_text",
        "weight_number",
        "combination_rule_text",
    ),
    "scorecard_metric_items": (
        "scorecard_id",
        "metric_id",
        "item_id",
        "participation_id",
        "methodology_id",
        "publisher_position_text",
        "weight_text",
        "weight_number",
        "contribution_rule_text",
        "counts_toward_metric",
    ),
    "scorecard_metrics": (
        "scorecard_id",
        "metric_id",
        "methodology_id",
        "name",
        "value_unit_text",
        "chamber_text",
        "cohort_text",
        "period_text",
        "periods_json",
        "is_primary",
        "scale_text",
        "rank_population_text",
    ),
    "scorecard_publishers": (
        "publisher_id",
        "name",
        "abbreviation",
        "aliases_json",
        "homepage_url",
        "scorecard_index_url",
    ),
    "scorecard_snapshots": (),
    "scorecards": (
        "scorecard_id",
        "publisher_id",
        "series_id",
        "publisher_edition_key",
        "publisher_name_text",
        "title",
        "edition_label_text",
        "chamber_scope_text",
        "year_text",
        "congress_text",
        "session_text",
        "timespan_text",
        "periods_json",
        "methodology_url",
        "published_at_text",
        "updated_at_text",
    ),
}

# Recorded source associations and resolution decisions are user-visible facts.
# None of these observation identifiers changes the complete business key.
for _name in DOMAIN_COLUMNS:
    _context = ("source_snapshot_id",) if _name.endswith("_links") else ("snapshot_id",)
    DOMAIN_COLUMNS[_name] += tuple(field for field in (*_context, "capture_id", "source_url", "source_path")
                                  if field in SOURCE_COLUMNS[_name] and field not in DOMAIN_COLUMNS[_name])
for _name in ("scorecard_item_links", "scorecard_member_links"):
    DOMAIN_COLUMNS[_name] += tuple(field for field in SOURCE_COLUMNS[_name] if field not in DOMAIN_COLUMNS[_name])
DOMAIN_COLUMNS["scorecard_snapshots"] = SOURCE_COLUMNS["scorecard_snapshots"]

NATIVE_LISTS = {
    "capture_ids_json": ("capture_ids", pa.list_(pa.string())),
    "capture_roles_json": ("capture_roles", pa.list_(pa.struct([
        ("capture_id", pa.string()), ("role", pa.string()), ("field_groups", pa.list_(pa.string())),
    ]))),
    "aliases_json": ("aliases", pa.list_(pa.string())),
    "identifiers_json": ("identifiers", pa.list_(pa.struct([(k, pa.string()) for k in ("scheme", "value")]))),
    "periods_json": (
        "periods",
        pa.list_(
            pa.struct(
                [
                    (k, pa.string())
                    for k in (
                        "occurrence_id",
                        "period_text",
                        "kind",
                        "congress_text",
                        "chamber_text",
                        "session_text",
                        "year_text",
                    )
                ]
            )
        ),
    ),
    "references_json": (
        "references",
        pa.list_(
            pa.struct(
                [
                    (k, pa.string())
                    for k in (
                        "occurrence_id",
                        "citation_text",
                        "kind",
                        "congress_text",
                        "chamber_text",
                        "session_text",
                        "roll_number_text",
                        "bill_citation_text",
                        "amendment_citation_text",
                        "source_path",
                    )
                ]
            )
        ),
    ),
}
BOOLEAN_FIELDS = frozenset({"is_primary", "counts_toward_metric"})
INTEGER_FIELDS = frozenset({"congress", "session", "roll_number", "candidate_count"})
DECIMAL_FIELDS = frozenset({"value_number", "weight_number", "contribution_number"})
# Weights and contributions keep their declared exact 18-digit scale. Ratings
# retain validated decimal text: observed publisher JSON exceeds DuckDB's
# decimal precision, and wider Arrow decimals become inexact DOUBLE values.
# Historical rating policies retain their original decimal types separately.
DECIMAL_TYPE = pa.decimal128(38, 18)


def subject_schema(name: str) -> pa.Schema:
    fields = []
    for column in DOMAIN_COLUMNS[name]:
        target, dtype = NATIVE_LISTS.get(column, (column, pa.string()))
        if column in BOOLEAN_FIELDS:
            dtype = pa.bool_()
        elif column in INTEGER_FIELDS:
            dtype = pa.int32()
        elif column in DECIMAL_FIELDS and column != "value_number":
            dtype = DECIMAL_TYPE
        fields.append(pa.field(target, dtype, nullable=column not in IDENTITIES[name]))
    return pa.schema(fields)


def _unique(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"Duplicate JSON key: {key}")
        result[key] = value
    return result


def _constant(value):
    raise ValueError(f"Non-finite JSON value: {value}")


def native_list(field: str, raw: str | None):
    if raw is None:
        return None
    entries = json.loads(raw, object_pairs_hook=_unique, parse_constant=_constant)
    if not isinstance(entries, list):
        raise ValueError(f"{field}: expected array, not null or scalar")
    if field == "capture_roles_json":
        for entry in entries:
            if (not isinstance(entry, dict) or set(entry) != {"capture_id", "role", "field_groups"}
                or not all(isinstance(entry[k], str) and entry[k] for k in ("capture_id", "role"))
                or not isinstance(entry["field_groups"], list)
                or any(not isinstance(v, str) or not v for v in entry["field_groups"])):
                raise ValueError("Capture roles require exact capture, role and ordered field groups")
        return entries
    if field in {"aliases_json", "capture_ids_json"}:
        if any(not isinstance(entry, str) or not entry for entry in entries):
            raise ValueError("Aliases require nonempty literal names")
        return entries
    keys = {f.name for f in NATIVE_LISTS[field][1].value_type}
    mandatory = (
        {"scheme", "value"}
        if field == "identifiers_json"
        else {"occurrence_id", "kind", "period_text"}
        if field == "periods_json"
        else {"occurrence_id", "kind", "source_path", "citation_text"}
    )
    allowed = keys if field in {"identifiers_json", "references_json"} else keys | {"source_path"}
    seen = set()
    result = []
    for entry in entries:
        if (
            not isinstance(entry, dict)
            or not mandatory <= entry.keys() <= allowed
            or any(not isinstance(entry[k], str) or not entry[k] for k in mandatory)
            or any(v is not None and not isinstance(v, str) for v in entry.values())
        ):
            raise ValueError(f"{field}: incomplete or unknown source occurrence fields")
        if field != "identifiers_json":
            if entry["occurrence_id"] in seen:
                raise ValueError(f"{field}: duplicate occurrence identity")
            seen.add(entry["occurrence_id"])
        if field == "periods_json" and entry["kind"] not in {"explicit", "relative"}:
            raise ValueError("Unknown source period kind")
        result.append({k: entry.get(k) for k in keys})
    return result


_MISSING_RATING = {"array", "null", "-99", "scoregoeshere"}
_PERCENTAGE = re.compile(r"([+-]?(?:\d+(?:\.\d+)?|\.\d+))\s*%")


def clean_member_name(value: str) -> str | None:
    cleaned = clean_prose(value)
    return None if cleaned.strip().casefold() in _MISSING_RATING else cleaned


def clean_rating(text: str | None, number: str | None, status: str | None, scorecard_id: str | None) -> tuple:
    """Keep publisher precision and non-percentage scales. Qualify unusable scores."""
    values = [v.strip() for v in (text, number) if v is not None]
    if any(v.removesuffix("%").strip().casefold() in _MISSING_RATING for v in values):
        return None, None, "publisher_placeholder"
    for value in values:
        match = _PERCENTAGE.fullmatch(value)
        if not match and re.match(r"^(?:alaska_wilderness_action|ipaa)(?:\W|_|$)", scorecard_id or ""):
            match = _PERCENTAGE.fullmatch(value + "%")
        if match and not 0 <= Decimal(match[1]) <= 100:
            return None, None, "percentage_out_of_range"
    return text, number, status


def map_source_row(name: str, row: Mapping) -> dict:
    """Classify every input and retain original conversion values for exact replay."""
    if set(row) != set(SOURCE_COLUMNS[name]):
        raise ValueError(f"{name}: source schema changed; classify every field before migration")
    if any(v is not None and not isinstance(v, str) for v in row.values()):
        raise ValueError(f"{name}: source rows must retain their string/null shape")
    if name in {"scorecard_item_links", "scorecard_member_links"}:
        status = row.get("resolution_status")
        if status not in {None, "resolved", "unresolved", "ambiguous", "conflict"}:
            raise ValueError("Unknown scorecard resolution status")
        targets = (
            ("bioguide_id", "normalized_state", "normalized_district", "normalized_party")
            if name == "scorecard_member_links"
            else ("vote_id", "bill_id", "amendment_id")
        )
        if status != "resolved" and any(row.get(key) is not None for key in targets):
            raise ValueError("Unresolved scorecard association contains a resolved target")
    if name == COMPARISON_TABLE and row.get("comparison_status") not in STATUSES:
        raise ValueError("Unknown scorecard comparison status")
    mapped = dict(row)
    if name == "scorecard_member_ratings":
        mapped["value_text"], mapped["value_number"], mapped["value_status_text"] = clean_rating(
            row["value_text"], row["value_number"], row["value_status_text"], row["scorecard_id"]
        )
    originals = {}
    for column in DOMAIN_COLUMNS[name]:
        value = mapped[column]
        if column in PROSE_FIELDS and value:
            mapped[column] = clean_member_name(value) if column == "member_name" else clean_prose(value)
        elif column in NATIVE_LISTS:
            mapped[NATIVE_LISTS[column][0]] = native_list(column, value)
        elif column in BOOLEAN_FIELDS:
            if value not in {None, "true", "false"}:
                raise ValueError(f"{column}: expected true, false or NULL")
            originals[column] = value
            mapped[column] = None if value is None else value == "true"
        elif column in INTEGER_FIELDS:
            if value is not None and not re.fullmatch(r"(?:0|[1-9][0-9]*)", value):
                raise ValueError(f"{column}: not a canonical resolved integer")
            originals[column] = value
            mapped[column] = None if value is None else int(value)
        elif column in DECIMAL_FIELDS:
            if value is not None and not re.fullmatch(r"[+-]?(?:\d+(?:\.\d+)?|\.\d+)", value):
                raise ValueError(f"{column}: not exact decimal text")
            originals[column] = value
            mapped[column] = value if column == "value_number" else None if value is None else Decimal(value)
    if originals:
        mapped["conversion_inputs"] = originals
    # Arrow rejects loss in bounded numeric fields; ratings retain their lexemes.
    if DOMAIN_COLUMNS[name]:
        mapped.update(pa.Table.from_pylist([mapped], schema=subject_schema(name)).to_pylist()[0])
    return mapped


def restore_source_row(name: str, row: Mapping) -> dict:
    """Restore the provider row after a receipt-checked internal read."""
    columns = SOURCE_COLUMNS[name]
    # Earlier admitted link policies contain no normalized geography/party or
    # retained retired per-row JSON blobs. Preserve those historical rows
    # exactly; a read is not a new resolution decision.
    geography = {"normalized_state", "state_status", "normalized_district", "district_status", "correction_evidence_json"}
    party = {"normalized_party", "party_status"}
    if name == "scorecard_member_links" and not geography & row.keys():
        columns = tuple(field for field in columns if field not in geography)
    if name == "scorecard_member_links" and not party & row.keys():
        columns = tuple(field for field in columns if field not in party)
    retired_json = ("input_pins_json", "source_context_json", "term_candidates_json", "geography_evidence_json")
    if name in {"scorecard_member_links", "scorecard_item_links", COMPARISON_TABLE}:
        columns = columns + tuple(field for field in retired_json if field in row and field not in columns)
    result = {field: row[field] for field in columns}
    for field, value in row.get("conversion_inputs", {}).items():
        if field not in BOOLEAN_FIELDS | DECIMAL_FIELDS | INTEGER_FIELDS:
            raise ValueError("Unknown scorecard conversion input")
        result[field] = value
    return result


def native_to_source_row(name: str, row: Mapping, *, include_omitted: bool = False) -> dict:
    """Convert one published native Parquet row back to the string/null source dict shape."""
    result = {}
    for column in DOMAIN_COLUMNS[name]:
        if column in NATIVE_LISTS:
            value = row[NATIVE_LISTS[column][0]]
            result[column] = (
                None
                if value is None
                else json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
            )
        elif column in BOOLEAN_FIELDS:
            value = row[column]
            result[column] = None if value is None else ("true" if value else "false")
        elif column in INTEGER_FIELDS:
            value = row[column]
            result[column] = None if value is None else str(value)
        elif column in DECIMAL_FIELDS and column != "value_number":
            value = row[column]
            result[column] = None if value is None else format(value, "f")
        else:
            result[column] = row[column]
    if include_omitted:
        for column in SOURCE_COLUMNS[name]:
            result.setdefault(column, None)
    return result
