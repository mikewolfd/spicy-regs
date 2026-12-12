"""Local Wave 4 docket experiment. No object storage or publishing.

Run `python -m spicy_regs.bankruptcy_search_fixture paired.parquet` for the
synthetic control. The experimental space masks can join unrelated words in
phrase searches. The optional --position-token arm prevents that adjacency,
but requires separate query-side protection against searching for the token.
Keep both diagnostics isolated from production.

Render searchable alternatives from typed data and compare the display against
the original rendering. Never strip user-provided words from a finished string.
"""

from __future__ import annotations

import html
import re
from datetime import date
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from spicy_regs.transforms.build_courtlistener_bankruptcy_dockets import SCHEMA as DOCKET_SCHEMA
from spicy_regs.transforms.build_courtlistener_bankruptcy_dockets import TABLE as SOURCE_ID

MAX_ROWS = 16384
POSITION_TOKEN = "qzxvx"
# The original Arrow/RE2 ^—\s matches form feed but excludes vertical
# tab and Unicode whitespace. Python's \s also covers the latter two.
_LEADING_DASH = re.compile(r"^—[ \t\n\r\f]")
SCHEMA = pa.schema(
    [
        pa.field("source_id", pa.string(), nullable=False),
        pa.field("member_key", pa.string(), nullable=False),
        pa.field("identifiers", pa.list_(pa.string()), nullable=False),
        pa.field("title", pa.string(), nullable=True),
        pa.field("summary", pa.string(), nullable=True),
        pa.field("body", pa.string(), nullable=True),
        pa.field("document_date", pa.date32(), nullable=True),
        pa.field("source_url", pa.string(), nullable=True),
        pa.field("courts", pa.list_(pa.string()), nullable=False),
        pa.field("report_years", pa.list_(pa.string()), nullable=False),
    ]
)

# Strip PACER/HTML tags (including <font color=red>, <b>, <i>, <strike>, <br>, etc.) without eating 'A < B'
_HTML_TAG_RE = re.compile(
    r"</?[a-zA-Z][a-zA-Z0-9]{0,15}(?:\s+[^<>]{0,200})?/?>",
    re.IGNORECASE,
)
_CUSTOM_ENT_RE = re.compile(
    r"&(emdash|endash|mdash|ndash|nbsp|apos|quot|amp|lt|gt|#32|#39|#160|#8211|#8212|#8216|#8217|#8220|#8221);",
    re.IGNORECASE,
)
_CUSTOM_ENT_MAP = {
    "emdash": "—",
    "mdash": "—",
    "endash": "–",
    "ndash": "–",
    "nbsp": " ",
    "apos": "'",
    "quot": '"',
    "amp": "&",
    "lt": "<",
    "gt": ">",
    "#32": " ",
    "#39": "'",
    "#160": " ",
    "#8211": "–",
    "#8212": "—",
    "#8216": "‘",
    "#8217": "’",
    "#8220": "“",
    "#8221": "”",
}
_WS_RE = re.compile(r"[ \t\r\f\v]+")
_MULTI_NL_RE = re.compile(r"\n{3,}")
_TEMPLATE_RE = re.compile(r"\{\{[^}]{0,200}\}\}|\{%[^%]{0,200}%\}")

_ARROW_DIRTY_SINGLE = r"[\x00<&{}\r\n\t]|  "
_ARROW_DIRTY_MULTI = r"[\x00<&{}]"


_LEAK_RE = re.compile(
    r"(?i)(</?(?:html|body|p|div|span|br|b|i|u|font|pre|table|input|fieldset|strong|em|center|strike)\b[^>]*>"
    r"|&(?:amp|apos|quot|nbsp|emdash|endash);|&#(?:32|39|160);"
    r'|\{"|"\}'
    r'|\[\{"|\{\{|\{%)'
)


# Keep Wave 4's normalization order and clean only values that trigger it.
# The original producer was a one-off upload script, not an importable module.
def _clean_text(val: str | None, *, single_line: bool = False) -> str | None:
    if val is None:
        return None
    s = val
    if "\x00" in s:
        s = s.replace("\x00", "")
    if "<" in s or "&" in s or "{" in s:
        for _ in range(2):
            if "<" in s:
                s = _HTML_TAG_RE.sub(" ", s)
            if "&" in s:
                s = _CUSTOM_ENT_RE.sub(lambda m: _CUSTOM_ENT_MAP.get(m.group(1).lower(), m.group(0)), s)
                s = html.unescape(s)
            if "{{" in s or "{%" in s:
                s = _TEMPLATE_RE.sub(" ", s)
            if "<" not in s and "&" not in s:
                break
        if '{"' in s or '"}' in s:
            s = s.replace('{"', "(").replace('"}', ")")
    if single_line:
        s = re.sub(r"\s+", " ", s).strip()
    else:
        s = "\n".join(_WS_RE.sub(" ", line).strip() for line in s.splitlines())
        s = _MULTI_NL_RE.sub("\n\n", s).strip()
    return s if s else None


# These equal-character-width placeholders survive whitespace cleanup. The
# source and cleaned marker counts must agree with the typed fields below.
_FILED = "\ue000" * 5
_COURT = "\ue001" * 5
_SQL = f"""
        WITH courts_ref AS (
            SELECT
                court_id,
                COALESCE(NULLIF(trim(short_name), ''), NULLIF(trim(full_name), ''), court_id) AS court_label
            FROM court_input
        ),
        base AS (
            SELECT
                b.input_ordinal,
                trim(b.cl_docket_id) AS cl_docket_id,
                NULLIF(trim(b.court_id), '') AS court_id,
                COALESCE(c.court_label, NULLIF(trim(b.court_id), '')) AS court_label,
                NULLIF(trim(b.docket_number), '') AS docket_number,
                NULLIF(trim(b.docket_number_core), '') AS docket_number_core,
                NULLIF(trim(b.pacer_case_id), '') AS pacer_case_id,
                NULLIF(trim(b.case_name), '') AS case_name,
                NULLIF(trim(b.case_name_short), '') AS case_name_short,
                NULLIF(trim(b.case_name_full), '') AS case_name_full,
                b.date_filed,
                CASE WHEN b.date_filed BETWEEN DATE '1789-01-01' AND DATE '2026-12-31' THEN b.date_filed ELSE NULL END AS valid_date_filed,
                b.date_terminated,
                NULLIF(trim(b.assigned_to_str), '') AS assigned_to_str,
                NULLIF(trim(b.referred_to_str), '') AS referred_to_str,
                b.blocked,
                b.date_blocked
            FROM docket_input b
            LEFT JOIN courts_ref c ON c.court_id = b.court_id
        ),
        shaped AS (
            SELECT
                *,
                COALESCE(case_name, case_name_full, case_name_short) AS primary_name,
                CASE
                    WHEN date_terminated IS NOT NULL THEN 'Terminated ' || strftime(date_terminated, '%Y-%m-%d')
                    ELSE 'Open / Active'
                END AS status_str
            FROM base
        )
        SELECT
            '{SOURCE_ID}'::VARCHAR AS source_id,
            cl_docket_id::VARCHAR AS member_key,
            list_distinct(list_filter([
                'cl_docket:' || cl_docket_id,
                cl_docket_id,
                docket_number,
                docket_number_core,
                pacer_case_id,
                court_id
            ], x -> x IS NOT NULL AND length(x) BETWEEN 1 AND 1000))::VARCHAR[] AS identifiers,
            (
                CASE
                    WHEN primary_name IS NOT NULL AND docket_number IS NOT NULL THEN primary_name || ' — ' || docket_number
                    WHEN primary_name IS NOT NULL THEN primary_name
                    WHEN docket_number IS NOT NULL AND court_label IS NOT NULL THEN 'Bankruptcy Docket ' || docket_number || ' (' || court_label || ')'
                    WHEN docket_number IS NOT NULL THEN 'Bankruptcy Docket ' || docket_number
                    ELSE 'Bankruptcy Docket ' || cl_docket_id
                END
            )::VARCHAR AS title,
            concat_ws(' | ',
                CASE WHEN court_label IS NOT NULL AND court_id IS NOT NULL AND court_label != court_id
                     THEN court_label || ' (' || court_id || ')'
                     ELSE COALESCE(court_label, court_id) END,
                CASE WHEN docket_number IS NOT NULL THEN 'Docket ' || docket_number ELSE NULL END,
                CASE WHEN date_filed IS NOT NULL THEN '{_FILED} ' || strftime(date_filed, '%Y-%m-%d') ELSE NULL END,
                status_str,
                CASE WHEN assigned_to_str IS NOT NULL THEN 'Judge ' || assigned_to_str ELSE NULL END
            )::VARCHAR AS summary,
            concat_ws(E'\\n',
                CASE WHEN primary_name IS NOT NULL THEN 'Case: ' || primary_name ELSE 'Case: Bankruptcy Docket ' || COALESCE(docket_number, cl_docket_id) END,
                CASE WHEN case_name_full IS NOT NULL AND case_name_full != COALESCE(primary_name, '') THEN 'Full caption: ' || case_name_full ELSE NULL END,
                CASE WHEN case_name_short IS NOT NULL AND case_name_short != COALESCE(primary_name, '') THEN 'Short caption: ' || case_name_short ELSE NULL END,
                CASE WHEN court_label IS NOT NULL THEN '{_COURT}: ' || court_label || COALESCE(' (' || court_id || ')', '') ELSE NULL END,
                concat_ws(' | ',
                    CASE WHEN docket_number IS NOT NULL THEN 'Docket number: ' || docket_number ELSE NULL END,
                    CASE WHEN docket_number_core IS NOT NULL AND docket_number_core != COALESCE(docket_number, '') THEN 'Core: ' || docket_number_core ELSE NULL END,
                    CASE WHEN pacer_case_id IS NOT NULL THEN 'PACER case ID: ' || pacer_case_id ELSE NULL END,
                    'CourtListener docket ID: ' || cl_docket_id
                ),
                concat_ws(' | ',
                    CASE WHEN date_filed IS NOT NULL THEN '{_FILED}: ' || strftime(date_filed, '%Y-%m-%d') ELSE NULL END,
                    'Status: ' || status_str,
                    CASE WHEN blocked IS TRUE THEN 'Search-blocked on CourtListener' || CASE WHEN date_blocked IS NOT NULL THEN ' (' || strftime(date_blocked, '%Y-%m-%d') || ')' ELSE '' END ELSE NULL END
                ),
                CASE WHEN assigned_to_str IS NOT NULL THEN 'Assigned judge: ' || assigned_to_str ELSE NULL END,
                CASE WHEN referred_to_str IS NOT NULL THEN 'Referred judge: ' || referred_to_str ELSE NULL END
            )::VARCHAR AS body,
            date_filed IS NOT NULL AS has_filed,
            court_label IS NOT NULL AS has_court,
            valid_date_filed AS document_date,
            ('https://www.courtlistener.com/docket/' || cl_docket_id || '/')::VARCHAR AS source_url,
            CASE WHEN court_id IS NOT NULL THEN [court_id] ELSE []::VARCHAR[] END AS courts,
            CASE WHEN valid_date_filed IS NOT NULL THEN [CAST(year(valid_date_filed) AS VARCHAR)] ELSE []::VARCHAR[] END AS report_years
        FROM shaped ORDER BY input_ordinal
    """


def _render(
    text: str, *, single: bool, filed: bool, court: bool, mask: str, combined: bool = False
) -> tuple[str, str, str]:
    def check_markers(value: str) -> None:
        for marker, expected in ((_FILED, filed), (_COURT, court and not single)):
            if value.count(marker) != int(expected) or marker[0] in value.replace(marker, ""):
                raise ValueError("Missing or ambiguous generated label")

    check_markers(text)
    display = text.replace(_FILED, "Filed").replace(_COURT, "Court")
    if re.search(_ARROW_DIRTY_SINGLE if single else _ARROW_DIRTY_MULTI, display):
        original = _clean_text(display, single_line=single)
        tagged = _clean_text(text, single_line=single)
        if not original or not tagged or tagged.replace(_FILED, "Filed").replace(_COURT, "Court") != original:
            raise ValueError("Label tracking altered display text")
        check_markers(tagged)
        display, text = original, tagged
    return (
        display,
        text.replace(_FILED, mask).replace(_COURT, mask if combined else "Court"),
        text.replace(_FILED, "Filed").replace(_COURT, mask),
    )


def _check_display(row: dict) -> None:
    """Keep Wave 4 output limits without including source values in exceptions."""
    text = [row[k] for k in ("title", "summary", "body")]
    if not row["title"].strip() or any("\x00" in value or _LEAK_RE.search(value) for value in text):
        raise ValueError("Unexpected markup or invalid display text")
    if sum(len(value.encode()) for value in text) > 16 * 1024 * 1024:
        raise ValueError("Oversized display text")
    for values in ([row["member_key"]], row["identifiers"], row["courts"], row["report_years"]):
        if len(values) > 4096 or any(not value or len(value) > 1000 or "\x00" in value for value in values):
            raise ValueError("Invalid key, identifier, court or report year")


def paired(dockets: pa.Table, courts: pa.Table, *, position_token: bool = False, combined: bool = False) -> pa.Table:
    """Prepare a single local sample. Input tables must belong to the same release."""
    if combined and not position_token:
        raise ValueError("Combined labels require a position token")
    if not 0 < len(dockets) <= MAX_ROWS:
        raise ValueError("Expected one bounded row group")
    if len(courts) > MAX_ROWS:
        raise ValueError("Expected a bounded court lookup")
    court_ids = courts["court_id"].to_pylist()
    if len(set(court_ids)) != len(court_ids) or not all(court_ids):
        raise ValueError("Expected unique nonempty court IDs")
    with duckdb.connect(config={"threads": 1}) as db:
        db.register("docket_input", dockets.append_column("input_ordinal", pa.array(range(len(dockets)))))
        db.register("court_input", courts)
        result = db.execute(_SQL).to_arrow_table()
    keys = result["member_key"].to_pylist()
    if len(keys) != len(dockets) or len(set(keys)) != len(keys) or not all(keys):
        raise ValueError("Expected unique nonempty docket keys")
    mask = POSITION_TOKEN if position_token else "     "
    rows = result.to_pylist()
    for row in rows:
        title = row["title"]
        if (
            not title
            or not title.strip()
            or len(title) > 280
            or _LEADING_DASH.match(title)
            or re.search(_ARROW_DIRTY_SINGLE, title)
        ):
            title = _clean_text(title, single_line=True)
            if not title or title in ("—", "-"):
                title = "Bankruptcy Docket " + row["member_key"]
            elif title.startswith("— "):
                title = "Bankruptcy Docket " + title[2:]
            row["title"] = title[:277].rstrip() + "…" if len(title) > 280 else title
        for field in ("body", "summary"):
            row[field], row["score_" + field], row["court_" + field] = _render(
                row[field],
                single=field == "summary",
                filed=row["has_filed"],
                court=row["has_court"],
                mask=mask,
                combined=combined,
            )
        _check_display(row)
        if position_token:
            # Check *cleaned* source text as HTML entities may decode to the token.
            searchable = (row["title"], row["summary"], row["body"], *row["identifiers"])
            if any(POSITION_TOKEN in value.casefold() for value in searchable):
                raise ValueError("Reserved position token collides with source text")
    schema = pa.schema(
        [
            *SCHEMA,
            *[pa.field(name, pa.string()) for name in ("score_body", "score_summary", "court_body", "court_summary")],
        ]
    )
    return pa.Table.from_pylist(rows, schema=schema)


def synthetic_inputs() -> tuple[pa.Table, pa.Table]:
    """Synthetic records with known caption, filing-date, phrase and tie controls."""
    base = dict(court_id="nyeb", date_filed=date(2020, 1, 2), blocked=False)
    overrides = [
        {},
        dict(case_name="Emergency Filings Cooperative"),
        dict(case_name="Court Square Trust"),
        dict(case_name="École &amp; Médical <b>Filings</b>"),
        dict(date_filed=None, docket_number="D-10005"),
        dict(case_name="Ordinary", assigned_to_str="Public Filings"),
        dict(court_id=None),
        dict(court_id=None, docket_number="A12345"),
    ]
    rows = [dict(base | values, cl_docket_id=str(n)) for n, values in enumerate(overrides, 10001)]
    rows.extend(
        dict(base, cl_docket_id=str(n), case_name="State River Trust" if n < 20010 else "River Trust")
        for n in range(20000, 26000)
    )
    courts = pa.table({k: pa.array([], type=pa.string()) for k in ("court_id", "short_name", "full_name")})
    return pa.Table.from_pylist(rows, schema=DOCKET_SCHEMA), courts


def synthetic(*, position_token: bool = False) -> pa.Table:
    return paired(*synthetic_inputs(), position_token=position_token)


def write_sample(table: pa.Table, path: Path) -> None:
    with path.open("xb") as f:
        pq.write_table(table, f, compression="zstd", compression_level=3)


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--position-token", action="store_true", help="Use experimental qzxvx masks instead of spaces")
    args = parser.parse_args()
    write_sample(synthetic(position_token=args.position_token), args.output)
