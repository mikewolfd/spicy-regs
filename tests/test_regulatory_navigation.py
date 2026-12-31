"""Docket candidates do not establish identity; date evidence uses its own namespace."""
import json
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from spicy_regs.relationship_views.lifecycle_dates import LIFECYCLE_DATE_VIEWS
from spicy_regs.relationship_views.sql_views import install_sql_views
from spicy_regs.transforms.build_fr_docket_links import build_fr_docket_links


def test_lifecycle_uses_dated_by_not_stage_source():
    con: Any=duckdb.connect()
    con.execute("CREATE TABLE lifecycle_events AS SELECT 'p' AS proceeding_id,'94-190@1994-01-03' AS document_id,"
                "'regulations_gov' AS source,'federal_register' AS dated_by,'1994-01-03' AS event_date")
    con.execute("CREATE TABLE documents AS SELECT '94-190@1994-01-03' AS document_id")
    con.execute("CREATE TABLE federal_register AS SELECT '94-190' AS document_number,'1994-01-03' AS publication_date")
    con.execute("CREATE TABLE regulatory_agenda_items(agenda_item_id VARCHAR)")
    install_sql_views(con,['lifecycle_events','documents','federal_register','regulatory_agenda_items'],LIFECYCLE_DATE_VIEWS)
    assert con.execute('SELECT target_table,target_status FROM lifecycle_date_evidence').fetchone()==('federal_register','found')
    con.execute('DELETE FROM federal_register')
    assert con.execute('SELECT target_status FROM lifecycle_date_evidence').fetchone()[0]=='missing'


def test_docket_builder_preserves_raw_references_and_ordinal(tmp_path):
    """Each printed label is its own row, verbatim at its position, even a label the document prints twice.

    Built from the Register table as published (``regulations_shape``), the links' only input. The normalizer's
    rule identity left the rows with the receipts (ss-vse3); a generation's root names the spicy-docs version that
    applied it (``spec.packages``).
    """
    from spicy_regs.transforms.regulations_shape import subject_schema

    schema=subject_schema('federal_register')
    labels=['Docket ID OPM-2025-0001','File No. SR-Amex-2003-102','Docket ID OPM-2025-0001']
    row=dict.fromkeys(schema.names)|{'document_number':'2026-17334','publication_date':'2026-08-25','docket_ids':labels}
    pq.write_table(pa.Table.from_pylist([row],schema=schema),tmp_path/'federal_register.parquet')
    rows=pq.read_table(build_fr_docket_links(tmp_path)).to_pylist()
    assert sorted((r['docket_source_ordinal'],r['docket_id']) for r in rows)==list(enumerate(labels))
    assert {r['docket_source_ordinal']:r['normalized_docket_candidates'] for r in rows}=={
        0:['OPM-2025-0001'],1:[],2:['OPM-2025-0001']}
    assert {r['link_source'] for r in rows}=={'printed'}


def test_retained_fr_candidates_and_document_number_collision():
    from pathlib import Path
    from spicy_docs.interpretation.identifier_shapes import (
        normalize_docket_references, unpadded_federal_register_document_number,
    )
    page=json.loads((Path(__file__).parent/'fixtures/regulatory_rins/federal-register-response.json').read_bytes())
    record=next(row for row in page['results'] if row['document_number']=='2026-17334')
    references=record['docket_ids']
    assert len(references)==2
    assert [normalize_docket_references(value) for value in references]==[('OPM-2025-0004',),('OPM-2023-0027',)]
    assert unpadded_federal_register_document_number('94-0190')=='94-190'
    assert unpadded_federal_register_document_number('94-190')=='94-190'


def test_fr_docket_links_coalesces_coarse_row_groups_with_page_index_and_drops_blank_stated(tmp_path):
    """BufferedParquetWriter replaces 2,000-row micro-RGs and blank stated ids emit no phantom row."""
    from spicy_regs.transforms.regulations_shape import subject_schema

    schema = subject_schema("federal_register")
    base = dict.fromkeys(schema.names)
    rows = [
        base
        | {
            "document_number": f"2026-{i:05d}",
            "publication_date": "2026-08-25",
            "docket_ids": ["   \t\n  ", f"EPA-HQ-OAR-2026-{i:05d}"] if i == 2 else [f"EPA-HQ-OAR-2026-{i:05d}"],
            "regulations_dot_gov_docket_id": "" if i == 0 else "   " if i == 1 else "   \t\n  " if i == 2 else None,
        }
        for i in range(6_000)
    ]
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), tmp_path / "federal_register.parquet")
    out = build_fr_docket_links(tmp_path)
    with pq.ParquetFile(out) as file:
        assert file.metadata.num_rows == 6_000
        # Prior writer emitted ceil(6000 / 2000) = 3 micro-RGs; coalesced writer emits 1 coarse group.
        assert file.num_row_groups == 1
        rg = file.metadata.row_group(0)
        cols = {rg.column(i).path_in_schema: rg.column(i) for i in range(rg.num_columns)}
        assert cols["docket_id"].has_offset_index
        assert cols["docket_id"].has_column_index
        assert cols["docket_id"].is_stats_set
        assert all(c.has_offset_index for c in cols.values())
        assert "regulations_dot_gov_info" not in set(file.read(["link_source"])["link_source"].to_pylist())
