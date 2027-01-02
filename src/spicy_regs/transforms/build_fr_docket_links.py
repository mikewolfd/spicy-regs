"""Transform: build ``fr_docket_links.parquet``, the Federal Register ↔ docket link table.

One row per document–docket pair a dated Federal Register record states, in either of its two statements, carrying
the display columns the docket page needs, sorted by ``docket_id`` so ``WHERE docket_id = ?`` prunes row groups
instead of scanning (it replaced the ``docket_ids_json LIKE '%"<id>"%'`` full scan the docket page ran on every load):

- the labels the document prints: each element of ``docket_ids_json``, verbatim as ``docket_id``, one row per array
  occurrence (``docket_source_ordinal`` its position). The explosion keeps the old ``LIKE``'s matching semantics,
  including the quirk where a few array elements join two ids;
- the Register's regulations.gov link: ``regulations_dot_gov_docket_id``, never a docket read off a document id, as
  a row of its own only where no printed label carries it.

``link_source`` says which statement carries the pair: ``printed``, ``regulations_dot_gov_info`` or ``both``, where a
printed label is the Register's docket id or SpicyDocs' normalizer reads that id from it ("Docket No. FAA-2007-29334").
It is not part of a row's identity, so a pair both statements carry is one row, not two. A held Register row read
before the link was requested states no link (NULL), and adds none.
"""

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from loguru import logger

# Coalesce streaming batches into coarse row groups with page indexes so docket
# lookups prune groups and pages instead of scanning 2,000-row micro-groups.
from spicy_regs.parquet_layout import BufferedParquetWriter
from spicy_regs.transforms.rules_hygiene import (
    detect_fr_document_collisions,
    is_catchall_frdoc_docket,
    normalize_fr_document_key,
)

#: The link's own columns; every other published column is the Register's, carried for display.
OWN = ("docket_id", "docket_source_ordinal", "link_source", "normalized_docket_candidates")


def classify_fr_docket_link(
    docket_id: str | None,
    comment_on_document_id: str | None = None,
    *,
    document_number: str | None = None,
    publication_date: str | None = None,
) -> dict[str, object]:
    """Classify one FR/docket link for catch-all separation and date-qualified REF-066 identity."""
    base_doc, qualified_id = normalize_fr_document_key(document_number, publication_date)
    return {
        "docket_id": docket_id,
        "is_catchall_frdoc_docket": is_catchall_frdoc_docket(docket_id, comment_on_document_id),
        "document_number_base": base_doc,
        "date_qualified_document_id": qualified_id,
    }


def partition_catchall_frdoc_links(table: pa.Table) -> tuple[pa.Table, pa.Table]:
    """Split a link table into ``(specific_links, catchall_frdoc_links)`` without dropping rows."""
    names = set(table.column_names)
    dockets = table["docket_id"].to_pylist()
    doc_links = table["comment_on_document_id"].to_pylist() if "comment_on_document_id" in names else [None] * len(dockets)
    catchall_flags = [
        is_catchall_frdoc_docket(docket, comment_doc)
        for docket, comment_doc in zip(dockets, doc_links, strict=True)
    ]
    mask = pa.array(catchall_flags, type=pa.bool_())
    inverted = pa.array([not flag for flag in catchall_flags], type=pa.bool_())
    return table.filter(inverted), table.filter(mask)


def build_fr_docket_links_hygiene_report(fr_docket_links_path: Path) -> dict[str, object]:
    """Report catch-all ``*_FRDOC_0001`` link counts and ``REF-066`` date collisions for a links Parquet."""
    table = pq.read_table(fr_docket_links_path)
    specific, catchall = partition_catchall_frdoc_links(table)
    doc_cols = [c for c in ("document_number", "publication_date") if c in table.column_names]
    collisions = (
        detect_fr_document_collisions(table.select(doc_cols).to_pylist())
        if len(doc_cols) == 2
        else []
    )
    return {
        "total_rows": table.num_rows,
        "specific_rows": specific.num_rows,
        "catchall_frdoc_rows": catchall.num_rows,
        "fr_document_collisions": collisions,
        "fr_document_collision_count": len(collisions),
    }


def build_fr_docket_links(output_dir: Path, *, exclude_catchall_frdoc: bool = False) -> Path:
    """Build ``fr_docket_links.parquet`` from the published Register table: each pair either statement carries.

    Written in the published columns and order (``regulations_shape.subject_schema``), lists native, ordered by
    docket and then date descending; within one docket and date the order is the document's and the label's.
    """
    import duckdb
    import duckdb.func
    from spicy_docs.interpretation import identifier_shapes

    from spicy_regs.transforms.regulations_shape import subject_schema

    fr_file = output_dir / "federal_register.parquet"
    if not fr_file.exists():
        raise FileNotFoundError(f"federal_register.parquet not found in {output_dir}")
    schema = subject_schema("fr_docket_links")
    display = ", ".join(f"fr.{name}" for name in schema.names if name not in OWN)

    logger.info("Building FR docket links via DuckDB...")
    out_file = output_dir / "fr_docket_links.parquet"
    spill_dir = output_dir / ".duckdb_tmp"
    spill_dir.mkdir(exist_ok=True)
    query = f"""
        WITH fr AS (SELECT *, regulations_dot_gov_docket_id AS _stated FROM read_parquet('{fr_file}')),
        printed AS (
            SELECT link.docket_id, link.ordinality - 1 AS docket_source_ordinal,
                   normalize_docket_candidates(link.docket_id) AS normalized_docket_candidates, fr._stated, {display}
            FROM fr, UNNEST(fr.docket_ids) WITH ORDINALITY AS link(docket_id, ordinality)
            WHERE link.docket_id IS NOT NULL AND TRIM(link.docket_id, E' \t\r\n') <> ''
        ),
        tagged AS (
            SELECT *, CASE WHEN _stated = docket_id OR list_contains(normalized_docket_candidates, _stated)
                           THEN 'both' ELSE 'printed' END AS link_source
            FROM printed
        )
        SELECT {", ".join(schema.names)} FROM tagged
        UNION ALL BY NAME
        SELECT fr._stated AS docket_id, CAST(NULL AS BIGINT) AS docket_source_ordinal,
               normalize_docket_candidates(fr._stated) AS normalized_docket_candidates, {display},
               'regulations_dot_gov_info' AS link_source
        FROM fr ANTI JOIN (SELECT document_number, publication_date FROM tagged WHERE link_source = 'both') carried
             USING (document_number, publication_date)
        WHERE fr._stated IS NOT NULL AND TRIM(fr._stated, E' \t\r\n') <> ''
        ORDER BY docket_id, publication_date DESC, document_number, docket_source_ordinal NULLS LAST
    """
    with duckdb.connect() as con:
        con.create_function("normalize_docket_candidates", identifier_shapes.normalize_docket_references,
                            ["VARCHAR"], "VARCHAR[]", null_handling=duckdb.func.FunctionNullHandling.SPECIAL)
        con.execute("SET memory_limit='4GB'")
        con.execute("SET preserve_insertion_order=false")
        con.execute("SET threads=2")
        con.execute(f"SET temp_directory='{spill_dir}'")
        with BufferedParquetWriter(out_file, schema, compression="zstd") as writer:
            for batch in con.execute(query).to_arrow_reader(50_000):
                table = pa.Table.from_batches([batch]).cast(schema)
                if exclude_catchall_frdoc:
                    table, _ = partition_catchall_frdoc_links(table)
                if table.num_rows:
                    writer.write_table(table)

    rows = pq.ParquetFile(out_file).metadata.num_rows
    logger.info("FR docket links: {:,} rows", rows)
    return out_file
