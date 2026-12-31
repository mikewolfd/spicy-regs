"""Reconcile complete and held bill lists without renumbering source positions."""

from pathlib import Path
from typing import Any

import duckdb
import pyarrow.parquet as pq
from loguru import logger

from spicy_regs.parquet_layout import write_query
from spicy_regs.processing_checkpoints import custom_metadata


def _rewrite(con, path: Path, query: str) -> None:
    """Replace only changed files, retaining row order and checkpoint metadata."""
    target = path.with_suffix(".clean.parquet")
    try:
        write_query(con.execute(query, [str(path)]), target, metadata=custom_metadata(path))
        target.replace(path)
    finally:
        target.unlink(missing_ok=True)


def reconcile_actions(bills: Path, actions: Path, *, only: tuple[str, ...] = ()) -> set[tuple[str, str]]:
    """Collapse equal action content within one source. Preserve API page coordinates and the latest flag."""
    # Stage is derived again after this pass. Compare every source field including
    # system code, committees, calendars, votes and any child-page witness.
    derived = {"action_index", "is_latest_action", "stage", "stage_rule", "stage_matcher"}
    content = ", ".join(f'"{c}"' for c in pq.read_schema(actions).names if c not in derived)
    # A targeted child backfill must leave other bills untouched.
    scope = "WHERE bill_id IN (SELECT unnest(?))" if only else ""
    params = [list(only)] if only else []
    with duckdb.connect(config={"threads": 2}) as con:
        con.execute(
            f"""
            CREATE TEMP TABLE repeats AS
            SELECT bill_id, action_index FROM read_parquet(?)
            {scope}
            QUALIFY row_number() OVER (
                PARTITION BY {content}
                ORDER BY try_cast(is_latest_action AS BOOLEAN) DESC NULLS LAST,
                         try_cast(action_index AS BIGINT) NULLS LAST, action_index
            ) > 1
        """,
            [str(actions), *params],
        )
        removed = set(con.execute("SELECT * FROM repeats").fetchall())
        if removed:
            _rewrite(
                con,
                actions,
                """
                SELECT a.* EXCLUDE(file_row_number) FROM read_parquet(?, file_row_number=true) a
                ANTI JOIN repeats USING (bill_id, action_index) ORDER BY file_row_number
            """,
            )
        # A list-only bill with no action observations still has an unknown count.
        con.execute(
            f"""
            CREATE TEMP TABLE corrections AS
            SELECT bill_id, count(a.action_index)::VARCHAR AS n
            FROM read_parquet(?) b LEFT JOIN read_parquet(?) a USING (bill_id)
            {scope}
            GROUP BY bill_id, b.action_count
            HAVING (b.action_count IS NOT NULL OR count(a.action_index) > 0)
               AND b.action_count IS DISTINCT FROM count(a.action_index)::VARCHAR
        """,
            [str(bills), str(actions), *params],
        )
        if con.execute("SELECT 1 FROM corrections LIMIT 1").fetchone():
            _rewrite(
                con,
                bills,
                """
                SELECT b.* EXCLUDE(file_row_number) REPLACE (coalesce(n, action_count) AS action_count)
                FROM read_parquet(?, file_row_number=true) b LEFT JOIN corrections USING (bill_id)
                ORDER BY file_row_number
            """,
            )
    return removed


def clean_cosponsors(path: Path, evidence: Any = None) -> None:
    """Keep dated occurrences and withdrawal histories. Only active, identical repeats can collapse."""
    # An XPath ends with the occurrence's index. Keep the first occurrence's
    # path and XML. Compare both the input digest and the complete source XML.
    content = ", ".join(f'"{c}"' for c in pq.read_schema(path).names if c not in {"cosponsor_index", "source_path"})
    content += r", regexp_replace(source_path, '\[[0-9]+\]$', '')"
    with duckdb.connect(config={"threads": 2}) as con:
        con.execute(
            f"""
            CREATE TEMP TABLE repeats AS
            WITH active AS (
                SELECT bill_id, bioguide_id FROM read_parquet(?)
                WHERE nullif(bioguide_id, '') IS NOT NULL
                GROUP BY ALL HAVING count(*) > 1 AND count(nullif(sponsorship_withdrawn_date, '')) = 0
                    AND count(*) FILTER (WHERE sponsorship_withdrawn_date_status = 'valid') = 0
            )
            SELECT file_row_number FROM read_parquet(?, file_row_number=true)
            SEMI JOIN active USING (bill_id, bioguide_id)
            QUALIFY row_number() OVER (
                PARTITION BY {content}
                ORDER BY try_cast(cosponsor_index AS BIGINT) NULLS LAST, cosponsor_index
            ) > 1
        """,
            [str(path), str(path)],
        )
        inverted = "try_cast(sponsorship_withdrawn_date AS DATE) < try_cast(sponsorship_date AS DATE)"
        bad = con.execute(
            f"""
            SELECT bill_id, cosponsor_index, input_sha256, source_path, sponsorship_date, sponsorship_withdrawn_date
            FROM read_parquet(?) WHERE {inverted} ORDER BY bill_id, cosponsor_index
        """,
            [str(path)],
        ).fetchall()
        for bill, index, digest, locator, start, end in bad:
            logger.warning(
                "{} cosponsor {}: withdrawal {} precedes sponsorship {}. Keeping source XML.", bill, index, end, start
            )
            if evidence is not None:
                evidence.event(
                    "inverted-cosponsor-withdrawal",
                    bill_id=bill,
                    cosponsor_index=index,
                    input_sha256=digest,
                    source_path=locator,
                    sponsorship_date=start,
                    raw_withdrawal=end,
                )
        if bad or con.execute("SELECT 1 FROM repeats LIMIT 1").fetchone():
            _rewrite(
                con,
                path,
                f"""
                SELECT c.* EXCLUDE(file_row_number) REPLACE (
                    CASE WHEN {inverted} THEN NULL ELSE sponsorship_withdrawn_date END AS sponsorship_withdrawn_date
                ) FROM read_parquet(?, file_row_number=true) c
                ANTI JOIN repeats USING (file_row_number) ORDER BY file_row_number
            """,
            )
