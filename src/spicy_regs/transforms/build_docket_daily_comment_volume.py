"""Daily and monthly posting counts for one verified SpicyGov comments export."""

from pathlib import Path
from uuid import uuid4

import duckdb
from loguru import logger
import pyarrow as pa

from spicy_regs.parquet_layout import write_query
from spicy_regs.transforms.comment_partitions import validate_comment_coordinates

OUTPUT = "docket_daily_comment_volume.parquet"
SCHEMA = pa.schema([
    ("docket_id", pa.string()),
    ("agency_code", pa.string()),
    ("day", pa.date32()),
    ("comment_count", pa.int64()),
])

# The source uses 0000-12-30 for an unknown date. Keep the monthly index's
# original groups, but only put usable Python calendar dates in the chart.
_ELIGIBLE = "docket_id IS NOT NULL AND day BETWEEN DATE '1900-01-01' AND DATE '9999-12-31'"


def _reconcile(con, grouped: str, index: Path, daily: Path) -> None:
    """Balance the actual files for each docket/month across agencies.

    The established monthly index takes the month as written. Only an
    explicit offset crossing a month boundary needs a debit and a credit.
    Those rows are already in the small grouped result.
    """
    mismatch = con.execute(f"""
        WITH shifted AS (
            SELECT * FROM {grouped} WHERE date_trunc('month', posted) <> date_trunc('month', day)
        ), balance AS (
            SELECT docket_id, year, month, row_count AS delta FROM read_parquet(?)
            UNION ALL SELECT docket_id, year(posted), month(posted), -n FROM shifted
            UNION ALL SELECT docket_id, year(day), month(day), n FROM shifted
            UNION ALL SELECT docket_id, year(day), month(day), -comment_count FROM read_parquet(?)
        )
        SELECT docket_id, year, month, sum(delta) FROM balance
        WHERE docket_id IS NOT NULL AND year BETWEEN 1900 AND 9999
        GROUP BY 1, 2, 3 HAVING sum(delta) <> 0 LIMIT 1
    """, [str(index), str(daily)]).fetchone()
    if mismatch:
        raise ValueError(f"Daily comment volume disagrees with comments_index (docket, year, month, difference): {mismatch}")


def build_comment_counts(con: duckdb.DuckDBPyConnection, source_sql: str, output_dir: Path) -> tuple[Path, Path]:
    """Share one grouping of the exported comments between both summaries.

    Preserve the mirror's strict validation and its unknown groups. A bare
    date or timestamp is a UTC calendar value. Only numeric offsets require
    conversion, independent of the connection's time zone.
    """
    validate_comment_coordinates(con, source_sql)
    output_dir.mkdir(parents=True, exist_ok=True)
    index, daily = output_dir / "comments_index.parquet", output_dir / OUTPUT
    grouped = f"comment_days_{uuid4().hex}"
    con.execute(f"""
        CREATE TEMP TABLE {grouped} AS
        SELECT agency_code, trim(docket_id, '"') AS docket_id,
               posted_date::TIMESTAMP::DATE AS posted,
               CASE WHEN regexp_matches(posted_date, ':[0-9]{{2}}.*[+-]')
                    THEN (posted_date::TIMESTAMPTZ AT TIME ZONE 'UTC')::DATE
                    ELSE posted_date::TIMESTAMP::DATE END AS day,
               count(*) AS n
        FROM ({source_sql}) GROUP BY 1, 2, 3, 4
    """)
    try:
        write_query(con.execute(f"""
            SELECT agency_code, docket_id, year(posted) AS year, month(posted) AS month,
                   sum(n)::BIGINT AS row_count
            FROM {grouped} GROUP BY 1, 2, 3, 4
        """), index)
        # Preserve a single (docket, day) even if different agency codes
        # appear. The monthly index retains the agency-level counts.
        write_query(con.execute(f"""
            SELECT docket_id, min(agency_code) AS agency_code, day, sum(n)::BIGINT AS comment_count
            FROM {grouped} WHERE {_ELIGIBLE}
            GROUP BY docket_id, day ORDER BY docket_id, day
        """), daily, row_group_size=16_384)
        _reconcile(con, grouped, index, daily)
        counts = con.execute(f"""
            SELECT coalesce(sum(n) FILTER (WHERE {_ELIGIBLE}), 0),
                   coalesce(sum(n) FILTER (WHERE docket_id IS NULL), 0),
                   coalesce(sum(n) FILTER (WHERE docket_id IS NOT NULL AND day IS NULL), 0),
                   coalesce(sum(n) FILTER (WHERE docket_id IS NOT NULL AND year(day) NOT BETWEEN 1900 AND 9999), 0),
                   coalesce(sum(n) FILTER (WHERE date_trunc('month', posted) <> date_trunc('month', day)), 0)
            FROM {grouped}
        """).fetchone()
        assert counts is not None
        logger.info("Daily comments: {} charted, {} missing docket, {} missing date with docket, "
                    "{} date out of range with docket, {} UTC month shifts overall", *counts)
        return index, daily
    finally:
        con.execute(f"DROP TABLE {grouped}")
