"""Build docket-ordered agency files from one scan, then stream a flat export."""

from pathlib import Path
from shutil import rmtree
from tempfile import TemporaryDirectory

import duckdb
from loguru import logger

from spicy_regs.duckdb_settings import ExportResources
from spicy_regs.transforms.comment_partitions import validate_comment_coordinates


def agency_comments(con, files: list[Path]):
    """Read agency files with ``agency_code``, as text, from the nearest folder that names it.

    DuckDB's Hive reading would take a value from every ``name=value`` folder above a file, over the file's own
    columns. Here those stand, and DuckDB refuses a file that already states its agency.
    """
    paths = ", ".join("'" + str(path).replace("'", "''") + "'" for path in files)
    return con.sql(f"""
        SELECT * REPLACE (regexp_extract(agency_code, '^(?:.*/)?agency_code=([^/]*)/', 1) AS agency_code)
        FROM read_parquet([{paths}], hive_partitioning=false, filename='agency_code')
    """)


def stage_comment_agencies(con, source_sql: str, staging: Path, *, resources: ExportResources) -> None:
    """Scan the caller's pinned source once using bounded native partition writers."""
    logger.info("Staging comments by agency from one source scan")
    from spicy_regs.transforms.public_contacts import clean_public_text
    from spicy_regs.transforms.regulations_quality import (
        COMMENT_ATTACHMENT_TEXT_FIELDS, COMMENT_DATES, COMMENT_TEXT_FIELDS, CONTACT_FIELDS, public_date_sql, redact_emails,
    )

    # Apply the policy even to old Iceberg files. The flat export and both
    # indexes read these partitions, so they all see the same dates.
    source = con.sql(source_sql)
    fields = set(source.columns)
    replacements = [f'{public_date_sql(name)} AS "{name}"' for name in COMMENT_DATES if name in fields]

    def scrub(column: str, func: str = "clean_comment_text") -> str:
        return (
            f"CASE WHEN contains({column}, '@') OR contains({column}, chr(0)) "
            f"THEN {func}({column}) ELSE {column} END"
        )

    # Older snapshots can have fewer nested fields. Keep identifiers, formats and null list entries intact.
    updates = []
    if "attachments" in fields:
        dtype = source.types[source.columns.index("attachments")]
        if dtype.id == "list" and (item := dtype.children[0][1]).id == "struct":
            nested = dict(item.children)
            updates = [f"{name} := {scrub('a.' + name)}" for name in COMMENT_ATTACHMENT_TEXT_FIELDS if name in nested]
            if "authors" in nested:
                updates.append(f"authors := list_transform(a.authors, lambda v: {scrub('v')})")

    registered = []
    try:
        for func, cleaner, names in (
            ("redact_comment_email", lambda value: redact_emails(value), CONTACT_FIELDS),
            ("clean_comment_text", clean_public_text, COMMENT_TEXT_FIELDS),
        ):
            if not fields.intersection(names) and not (updates and func == "clean_comment_text"):
                continue
            con.create_function(func, cleaner, ["VARCHAR"], "VARCHAR")
            registered.append(func)
            replacements.extend(f"{scrub(name, func)} AS {name}" for name in names if name in fields)
        if updates:
            replacements.append(
                "list_transform(attachments, lambda a: CASE WHEN a IS NULL THEN NULL "
                f"ELSE struct_update(a, {', '.join(updates)}) END) AS attachments"
            )
        if replacements:
            source = source.project(f"* REPLACE ({', '.join(replacements)})")
        source.to_parquet(str(staging), partition_by=["agency_code"], **resources.parquet_options)
    finally:
        for func in registered:
            con.remove_function(func)
    if not list(staging.glob("agency_code=*/*.parquet")):
        raise RuntimeError("Empty comments snapshot; refusing to replace the mirror")


def sort_comment_agencies(staging: Path, output_dir: Path, *, resources: ExportResources) -> Path:
    """Sort each agency once; release each connection before processing the next.

    Validate all local staging first and build in a fresh directory so failures
    leave the previous agency files intact and successful builds omit stale files.
    Writers retain whole strings, including values larger than the byte target.
    """
    from spicy_regs.parquet_layout import write_query

    destination = output_dir / "comments" / "agency"
    with TemporaryDirectory(prefix="comments-sort-", dir=output_dir) as work:
        work_dir = Path(work)
        finished = work_dir / "agency"
        finished.mkdir()
        with duckdb.connect() as con:
            resources.configure(con, work_dir / "spill")
            agency_comments(con, sorted(staging.glob("agency_code=*/*.parquet"))).create_view("comments_staged")
            validate_comment_coordinates(con, "SELECT * FROM comments_staged")
        for agency_dir in sorted(staging.glob("agency_code=*")):
            target = finished / agency_dir.name / "part-0.parquet"
            target.parent.mkdir()
            logger.info("Sorting comments for {}", agency_dir.name)
            with duckdb.connect() as con:
                resources.configure(con, work_dir / "spill")
                ordered = con.from_parquet(str(agency_dir / "*.parquet"), hive_partitioning=False).order(
                    "docket_id, posted_date, comment_id"
                )
                write_query(ordered, target, row_group_size=resources.row_group_rows, max_bytes=resources.group_bytes)
            rmtree(agency_dir)
        destination.parent.mkdir(parents=True, exist_ok=True)
        if destination.exists():
            rmtree(destination)
        finished.replace(destination)
    return destination


def assemble_comments(
    con, partition_dir: Path, output_dir: Path, columns: list[str], *, resources: ExportResources
) -> Path:
    """Write the compatible public schema without sorting the full corpus."""
    from spicy_regs.parquet_layout import write_query

    target = output_dir / "comments.parquet"
    projection = ", ".join('"' + name.replace('"', '""') + '"' for name in columns)
    logger.info("Streaming agency files into {}", target)
    ordered = agency_comments(con, sorted(partition_dir.glob("agency_code=*/part-0.parquet"))).project(projection)
    write_query(ordered, target, row_group_size=resources.row_group_rows, max_bytes=resources.flat_comments_group_bytes)
    return target


def partition_comments(output_dir: Path, *, resources: ExportResources | None = None) -> Path:
    """Build agency files for callers starting from a retained monolith."""
    comments_file = output_dir / "comments.parquet"
    if not comments_file.exists():
        raise FileNotFoundError(f"comments.parquet not found in {output_dir}")
    resources = resources or ExportResources()
    with TemporaryDirectory(prefix="comments-stage-", dir=output_dir) as work:
        staging = Path(work) / "staging"
        with duckdb.connect() as con:
            resources.configure(con, Path(work) / "spill")
            con.from_parquet(str(comments_file)).create_view("comments_input")
            stage_comment_agencies(con, "SELECT * FROM comments_input", staging, resources=resources)
        return sort_comment_agencies(staging, output_dir, resources=resources)
