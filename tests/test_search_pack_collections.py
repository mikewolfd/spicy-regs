"""The 20-collection pack registry, its row filters, and archives that share one set of corpus statistics."""

from __future__ import annotations

import json
from collections import Counter
from collections.abc import Iterator, Mapping
from dataclasses import replace
from datetime import date
from decimal import Decimal
from hashlib import sha256
from itertools import count
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs import data_dictionary, ddk_bridge
from spicy_regs.search_pack import (
    ALL_COLLECTION_NAMES,
    CORE_COLLECTION_NAMES,
    CollectionBuildResult,
    ShardBm25Stats,
    SourcePackSpec,
    bm25_score,
    build_all_collection_specs,
    build_all_pack_plan,
    build_collection_pack,
    encode_exact_key_with_mode,
    get_collection_spec,
    get_core_collection_spec,
    merge_shard_stats,
    shard_index,
    tokenize_text,
)
from spicy_regs.search_pack.specs import _manifest_mapping
from spicy_regs.transforms import search_views

#: Tables the packs cover that ``ddk_bridge`` does not map, and that have no ODCS contract to check against.
UNMAPPED = {"organizations", "entity_labels", "people"}

#: Every column that feeds each facet of a derived collection, read against its contract description when
#: this list was written. A new entry needs the same reading: a facet must hold what its name says.
FACET_COLUMNS: dict[str, str] = {
    "agency_codes": "agencies agency agency_code agency_code_raw department_raw excluding_agency_raw major_rule_agency",
    "audience": "audience",
    "congresses": "bill_id congress",
    "document_type": "document_type",
    "document_types": (
        "chamber classification_raw decision_type document_type exclusion_type_raw hearing_type notice_type "
        "notice_type_raw opportunity_category outcome product_type recommendation_kind record_status_raw report_type "
        "set_aside_raw status"
    ),
    "election_cycles": "reported_cycle source_cycle",
    "entity_kind": "entity_kind",
    "entity_types": "entity_type_desc recipient_level",
    "issue_code": "general_issue_code",
    "issue_codes": "general_issue_code",
    "label_kind": "label_kind",
    "offices": "office organization",
    "org_kind": "org_kind",
    "report_years": (
        "action_date approved_date benefit_year commission_date communication_date confirmation_date "
        "congressional_record_date contribution_date current_through_date cycle cycles date date_closed "
        "date_confirmation date_created date_decision date_issued date_nominated date_nprm "
        "date_start disbursement_date dissemination_date document_date document_date_raw dt_updated "
        "edition_year effective_date established_date event_date event_date_raw expenditure_date "
        "fiscal_period fiscal_year fiscal_year_raw funding_year incurred_date "
        "insert_datetime_raw last_file_date last_modified latest_action_date lease_effective_date "
        "letter_date material_change_date meeting_date modify_date nomination_date "
        "period_begin_date period_end period_end_date period_start posted_date program_year pub_date "
        "public_disbursement_date publication_date receipt_date received_date referral_date "
        "registration_date report_year reported_cycle short_form_date signed_date "
        "snapshot_date source_cycle stamped_date status_date_raw term transaction_date "
        "update_date vote_date vote_day"
    ),
    "states": (
        "beneficiary_candidate_state bundler_state business_address_state candidate_state contributor_address_state "
        "contributor_state counterparty_state creditor_debtor_state dod_state donor_candidate_state "
        "entity_address_state exempt_state guarantor_state lender_candidate_state lender_state location_state "
        "mailing_address_state office_state payee_state ppb_state pre_or_post_elect_state recipient_address_state "
        "source_candidate_state state state_issued"
    ),
    "tax_years": "tax_year",
    "version_codes": "version_code",
}
#: Normalized fields the source map names that a pack does not publish as a facet. The first row has columns
#: of its own; the rest are worked out from prose, from another table, or are the same for a whole source.
NOT_FACETS = {
    *("document_date", "identifiers", "source_url", "docket_id", "rin", "agency_code"),
    *("cited_amending", "cited_defining", "cited_guard", "cited_reference", "cited_value", "citation_roles"),
    *("chambers", "corpus", "countries", "courts", "directories", "domains", "filing_year", "filing_years"),
}


def _derived_sources() -> list[SourcePackSpec]:
    specs = build_all_collection_specs()
    return [source for name in ALL_COLLECTION_NAMES[5:] for source in specs[name].sources]


def _parquet(path: Path, columns: Mapping[str, Any]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.table(dict(columns)), path)
    return path


def _build(tmp_path: Path, collection: str, tables: Mapping[str, Mapping[str, Any]], **options: Any):
    inputs = {source: _parquet(tmp_path / "in" / f"{source}.parquet", columns) for source, columns in tables.items()}
    return build_collection_pack(get_collection_spec(collection), inputs, tmp_path / "out", **options)


def _docs(result: CollectionBuildResult) -> list[dict[str, Any]]:
    return [row for shard in result.shards for row in pq.read_table(shard.docs_path).to_pylist()]


# --------------------------------------------------------------------------- #
# Registry
# --------------------------------------------------------------------------- #


def test_registry_covers_all_20_collections_and_every_mapped_source() -> None:
    specs = build_all_collection_specs()
    assert tuple(specs) == ALL_COLLECTION_NAMES
    assert len(specs) == 20
    assert ALL_COLLECTION_NAMES[:5] == CORE_COLLECTION_NAMES

    packed = Counter(source.source_id for spec in specs.values() for source in spec.sources)
    assert set(packed) == set(ddk_bridge.SEARCH_SOURCES_BY_ID) | UNMAPPED | {"comments_search"}
    assert max(packed.values()) == 1
    assert {name: spec.recommended_shards for name, spec in specs.items() if spec.recommended_shards > 1} == {
        "comments_search": 8,
        "court_opinions": 4,
        "spicy_entities": 16,
        "fec_campaign_finance": 16,
        "nonprofit_irs990": 10,
        "political_irs527": 6,
        "lobbying_and_cms_directories": 4,
        "court_parentheticals": 2,
        "congress_disbursements": 2,
    }

    plan = build_all_pack_plan(release_id="r1")["collections"]
    assert list(plan) == list(ALL_COLLECTION_NAMES)
    for entry in plan.values():
        assert ddk_bridge.PUBLIC_SEARCH_EXCLUSIONS.isdisjoint(entry["exactKey"]["sources"])
    assert {"courtlistener_bankruptcy", "state_comments", "fcc_filings"}.isdisjoint(plan)
    assert plan["fec_campaign_finance"]["recommendedShards"] == 16
    # What the archives are, which only the consumer tests can see: 11 collections have one, and it is FSBM0002.
    stated = {name: (entry["bm25"]["format"], entry["bm25"]["singleArchive"]) for name, entry in plan.items()}
    assert stated == {
        name: ("FSBM0003", False) if spec.recommended_shards > 1 else ("FSBM0002", True) for name, spec in specs.items()
    }
    assert Counter(stated.values()) == {("FSBM0002", True): 11, ("FSBM0003", False): 9}
    assert plan["congress_disbursements"]["rowFilters"] == {
        "house_disbursements": [{"column": "row_kind", "op": "=", "value": "transaction"}]
    }
    with pytest.raises(ValueError, match="Unknown search collection"):
        get_collection_spec("nope")


def test_derived_bindings_name_contract_columns() -> None:
    contracts = {table: dict(columns) for table, columns in data_dictionary.expected_schemas().items()}
    for source in _derived_sources():
        if source.source_id in UNMAPPED:
            continue
        columns = contracts[source.table_name]
        bound = {
            *source.key_fields,
            *source.title_columns,
            *source.text_source_columns,
            *source.identifiers_columns,
            *(column for facet in source.facet_column_map.values() for column in facet),
            *(entry["column"] for entry in source.row_filters),
            *filter(None, [source.date_column, source.source_url_field]),
        }
        assert bound <= set(columns), (source.source_id, bound - set(columns))
        assert source.title_columns and source.text_source_columns, source.source_id
        # A JSON column is readable only through a registered cleaner; as raw text it is markup.
        json_columns = {c for c in (*source.title_columns, *source.text_source_columns) if c.endswith("_json")}
        assert json_columns <= set(source.text_cleaners), source.source_id
        if source.date_column:
            assert columns[source.date_column].startswith(("DATE", "TIMESTAMP", "VARCHAR")), source.source_id


def test_facets_come_only_from_columns_that_hold_them() -> None:
    fed: dict[str, set[str]] = {}
    for source in _derived_sources():
        for facet, columns in source.facet_column_map.items():
            fed.setdefault(facet, set()).update(columns)
    assert {facet: " ".join(sorted(columns)) for facet, columns in sorted(fed.items())} == FACET_COLUMNS

    # A field the source map gains later must be bound or left out on purpose, never dropped unseen.
    names = [source.source_id for source in _derived_sources()]
    mappings = [ddk_bridge.SEARCH_SOURCES_BY_ID.get(name) or _manifest_mapping(name) for name in names]
    declared = {name for mapping in mappings for name in mapping.derived_field_sources}
    assert declared - set(FACET_COLUMNS) == NOT_FACETS


@pytest.mark.parametrize("shard_count", [1, 2])
@pytest.mark.parametrize("name", ["title", "shard"])
def test_a_facet_cannot_take_the_name_of_another_column(tmp_path: Path, name: str, shard_count: int) -> None:
    """Only a split pack has a ``shard`` column, but a facet of that name lost its values in a single archive too."""
    spec = replace(get_collection_spec("court_parentheticals"), facet_fields=(name,))
    with pytest.raises(ValueError, match=rf"the name of another pack column: \['{name}'\]"):
        build_collection_pack(spec, {"court_parentheticals": tmp_path / "unread.parquet"}, tmp_path, shard_count=shard_count)


def test_a_date_is_the_records_own_and_the_registry_decides_it() -> None:
    dates = {source.source_id: source.date_column for source in _derived_sources()}
    # The map offers a birth date, a capture time and a birth year for these; none dates the record.
    assert [dates[s] for s in ("court_people", "fec_agency_report_text", "fjc_judges")] == [None, None, None]
    for source in _derived_sources():
        registered = search_views.source_date_column(source.table_name)
        if registered:
            assert dates[source.source_id] == registered


def test_record_keys_stay_out_of_the_vocabulary() -> None:
    for source in _derived_sources():
        keys = {column for column in source.identifiers_columns if column.endswith(("_id", "_uuid", "_key"))}
        assert not keys & set(source.text_source_columns), source.source_id


# --------------------------------------------------------------------------- #
# Extraction
# --------------------------------------------------------------------------- #

RECEIPTS = {
    "record_id": ["r1", "r2", "r3", "r4"],
    "correction_operation": [None, "none", "deletion", "insertion"],
    "contributor_name": ["SMITH, JOHN", None, "WITHDRAWN, DONOR", "ADDED, LATE"],
    "contributor_organization": [None, "GREEN FUND", None, None],
    "contributor_first_name": ["JOHN", None, "DONOR", "LATE"],
    "contributor_last_name": ["SMITH", None, "WITHDRAWN", "ADDED"],
    "reporting_committee_id": ["C00000001"] * 4,
    "amount": pa.array([Decimal("250.000000000")] * 4, pa.decimal128(38, 9)),
    "employer": ["ACME WIDGETS", None, "HIDDEN CO", None],
    "contributor_state": ["CA", None, "TX", "NY"],
    "donor_candidate_state": ["NV", None, None, None],
    "report_year": ["2023", None, "2023", "2023"],
    "transaction_date": pa.array([date(2022, 12, 30)] * 4),
    "source_cycle": [2024] * 4,
}


def test_document_reads_a_row_by_its_column_types(tmp_path: Path) -> None:
    result = _build(tmp_path, "fec_campaign_finance", {"fec_receipts": RECEIPTS}, shard_count=1)
    smith, fund, _ = _docs(result)
    # The first and last names add no word to the full one, and amounts and dates are not text.
    assert smith["title"] == "SMITH, JOHN C00000001"
    assert smith["text"].split("\n") == ["SMITH, JOHN", "JOHN", "SMITH", "CA", "ACME WIDGETS"]
    assert smith["identifiers"] == ["C00000001"]
    assert smith["date_value"] == "2022-12-30"
    assert smith["states"] == ["CA", "NV"]
    # A year comes from the first column that states one; the others are fallbacks, not more values.
    assert (smith["report_years"], fund["report_years"]) == (["2023"], ["2022"])
    assert smith["election_cycles"] == ["2024"]
    assert fund["title"] == "GREEN FUND C00000001"
    assert not {"250", "c00000001", "2022"} & set(result.global_stats.df)


def test_years_congresses_and_dates_are_read_out_of_publisher_text(tmp_path: Path) -> None:
    actions = {
        "bill_id": ["119-hr-1", "98-s-2024"],
        "action_index": [1, 2],
        "action_text": ["Referred to committee.", "Became law."],
        "action_date": ["2025-01-03", "1984-05-01"],
    }
    aid = {
        "snapshot_id": ["s"] * 3,
        "source_record_id": ["a", "b", "c"],
        "dollar_basis": ["current"] * 3,
        "recipient_name": ["Alpha", "Beta", "Gamma"],
        "fiscal_period": ["1976tq", "2023", None],
        "period_end": pa.array([date(1976, 9, 30), None, date(2001, 9, 30)]),
    }
    bills = _docs(_build(tmp_path / "a", "legislative_regulatory_spine", {"bill_actions": actions}))
    assert [(row["congresses"], row["report_years"]) for row in bills] == [(["119"], ["2025"]), (["98"], ["1984"])]
    rows = _docs(
        _build(
            tmp_path / "b",
            "accountability_disclosures",
            {"foreign_assistance_observations": aid},
        )
    )
    [committee] = _docs(
        _build(
            tmp_path / "c",
            "accountability_disclosures",
            {"fec_committees": {"committee_id": ["C1"], "name": ["Fund"], "cycles": [[2022, 2024]]}},
        )
    )
    assert committee["report_years"] == ["2022", "2024"]
    dated = {row["title"].split()[0]: (row["report_years"], row["date_value"]) for row in rows}
    assert dated == {
        "Alpha": (["1976"], "1976-09-30"),
        "Beta": (["2023"], None),
        "Gamma": (["2001"], "2001-09-30"),
    }
    with duckdb.connect() as con:
        paths = str(tmp_path / "b" / "out" / "shards" / "*" / "*" / "docs.parquet")
        assert con.execute("SELECT count(date_value::DATE) FROM read_parquet(?)", [paths]).fetchone() == (2,)


def test_markup_and_lists_become_text(tmp_path: Path) -> None:
    reports = {
        "report_id": ["GAO-1"],
        "title": ["Defense Audit"],
        "abstract": ["<p>What GAO found: &amp; <b>waste</b></p>"],
        "agencies": [["DOD", "DOE", "DOD"]],
        "report_type": ["Testimony"],
    }
    subjects = {"bill_id": ["119-hr-1"], "policy_area": ["Taxation"], "subjects": [["Income tax", "Tax credits"]]}
    [report] = _docs(_build(tmp_path / "a", "oversight_and_spending", {"gao_reports": reports}))
    assert report["text"] == "Defense Audit\nTestimony\nWhat GAO found: & waste"
    assert (report["agency_codes"], report["document_types"]) == (["DOD", "DOE"], ["Testimony"])
    [bill] = _docs(_build(tmp_path / "b", "legislative_regulatory_spine", {"bill_subjects": subjects}))
    assert bill["title"] == "119-hr-1 Taxation Income tax; Tax credits"
    assert bill["text"] == "Taxation\nIncome tax; Tax credits"


def test_fara_pack_ignores_legacy_street_columns_and_refuses_rebinding(tmp_path):
    fields = {
        "source_record_id": ["record"], "registrant_name": ["Example"], "city": ["City"],
        "address_1": ["private-line-one"], "address_2": ["private-line-two"],
    }
    [doc] = _docs(_build(tmp_path, "accountability_disclosures", {"fara_short_forms": fields}))
    assert "Example" in doc["text"] and "City" in doc["text"] and "private-line" not in str(doc)
    spec = get_collection_spec("accountability_disclosures")
    source = next(s for s in spec.sources if s.table_name == "fara_short_forms")
    with pytest.raises(ValueError, match="FARA street addresses"):
        replace(source, text_source_columns=("ADDRESS_1",))
    with pytest.raises(ValueError, match="FARA street addresses"):
        replace(source, facet_column_map={"states": ("address_2",)})


@pytest.mark.parametrize("table", [
    "irs990_grants", "irs990_officers", "ofac_entity_observations",
    *ddk_bridge.odcs_contracts.FAMILY_TABLES["executive-disclosures"],
])
def test_private_reference_tables_cannot_be_rebound(table):
    from spicy_regs.transforms.search_hygiene import TABLE_FIELD_CLEANERS

    assert table not in {name for name, _ in TABLE_FIELD_CLEANERS}
    source = get_collection_spec("nonprofit_irs990").sources[0]
    with pytest.raises(ValueError, match="Excluded from public search"):
        replace(source, table_name=table)
    with pytest.raises(ValueError, match="Excluded from public search"):
        replace(source, default_source_id=table.replace("_", "-"))
    with pytest.raises(ValueError, match="Excluded from public search"):
        replace(source, join_spec={"primaryTable": source.table_name, "joins": [{"table": table}]})


def test_reference_search_cleans_text_before_tokenization(tmp_path):
    notice = {
        "snapshot_id": ["sample"], "source_ordinal": [1], "title_raw": ["Procurement"],
        "description_raw": ["fixture+test@GMAIL.COM (202) 555-0100 ext 42\nPOC office@agency.gov team@agency.mil Agency phone: 202-555-0101"],
    }
    result = _build(tmp_path / "sam", "oversight_and_spending", {"sam_opportunity_observations": notice})
    [row] = _docs(result)
    assert row["text"] == "Procurement\n[redacted] [redacted]\nPOC office@agency.gov team@agency.mil Agency phone: 202-555-0101"
    assert not {"gmail", "fixture", "0100"} & set(result.global_stats.df)
    order = {"source_record_id": ["order"], "title": ["Order"], "body_text": ["a\x00b\nline"]}
    [row] = _docs(_build(tmp_path / "eo", "rulemaking_dockets", {"executive_order_observations": order}))
    assert row["text"] == "Order\nab\nline"


def test_joined_title_stops_before_it_becomes_the_text(tmp_path: Path) -> None:
    reports = {"record_id": ["r"], "text_kind": ["footnote"], "text": ["lorem ipsum " + "x" * 280 + " dolor sit"]}
    [row] = _docs(_build(tmp_path, "accountability_disclosures", {"fec_agency_report_text": reports}))
    assert row["title"] == "footnote lorem ipsum"
    assert row["text"].endswith("dolor sit")
    assert get_collection_spec("bill_sections").sources[0].title_columns == ("heading", "section_number", "bill_id")


# --------------------------------------------------------------------------- #
# Row filters
# --------------------------------------------------------------------------- #

FILTERED = [
    ("fec_campaign_finance", "fec_receipts", RECEIPTS, {"r1", "r2", "r4"}, "withdrawn"),
    (
        "fec_campaign_finance",
        "fec_disbursements",
        {
            "record_id": ["d1", "d2"],
            "correction_operation": ["deletion", None],
            "payee_name": ["VOIDED VENDOR", "KEPT VENDOR"],
        },
        {"d2"},
        "voided",
    ),
    (
        "congress_disbursements",
        "house_disbursements",
        {
            "source_sha256": ["s"] * 5,
            "source_record_number": [1, 2, 3, 4, 5],
            "row_kind": ["transaction", "subtotal", "organization_total", "summary", None],
            "vendor_name": ["STAPLES", "TOTALLED", "TOTALLED", "TOTALLED", "TOTALLED"],
        },
        {"s@1"},
        "totalled",
    ),
    (
        "spicy_entities",
        "entity_labels",
        {
            "entity_id": ["e1"] * 5,
            "label_kind": ["legal_name", "matching_alias", "Matching_Alias", "legal_name", "trade_name"],
            "label": ["Acme Inc", "matchtoken", "matchtoken", "matchtoken internal", "matchtoken unstated"],
            "tenure": pa.array([None, 1, 1, 1, 1], pa.int64()),
            "audience": ["publishable", "publishable", "publishable", "internal", None],
        },
        {"e1@legal_name@Acme Inc@"},
        "matchtoken",
    ),
    (
        "spicy_entities",
        "people",
        {
            "person_id": ["p1", "p2", "p3"],
            "canonical_name": ["Public Person", "Withheld", "Withheld"],
            "audience": ["publishable", "internal", None],
        },
        {"p1"},
        "withheld",
    ),
]


@pytest.mark.parametrize("shard_count", [1, 3])
@pytest.mark.parametrize(
    ("collection", "source", "columns", "kept", "hidden"), FILTERED, ids=[case[1] for case in FILTERED]
)
def test_filtered_rows_reach_no_shard_and_no_statistic(
    tmp_path: Path,
    collection: str,
    source: str,
    columns: Mapping[str, Any],
    kept: set[str],
    hidden: str,
    shard_count: int,
) -> None:
    result = _build(tmp_path, collection, {source: columns}, shard_count=shard_count)
    assert {row["member_key"] for row in _docs(result)} == kept
    assert result.global_stats.num_docs == len(kept)
    assert hidden not in result.global_stats.df
    assert hidden in tokenize_text(" ".join(str(value) for column in columns.values() for value in column))
    refused = len(next(iter(columns.values()))) - len(kept)
    assert result.filtered_rows_by_source == {source: refused}
    assert json.loads(result.manifest_path.read_text())["filteredRowsBySource"] == {source: refused}


def test_filters_match_the_live_views_and_cover_every_fec_table() -> None:
    specs = build_all_collection_specs()
    for source in specs["fec_campaign_finance"].sources:
        assert source.row_filters == search_views.FEC_RECEIPTS_VIEW_FILTERS, source.source_id
    house = next(s for s in specs["congress_disbursements"].sources if s.source_id == "house_disbursements")
    assert house.row_filters == search_views.HOUSE_DISBURSEMENTS_VIEW_FILTERS


def test_labels_without_an_audience_column_lose_only_the_match_tokens(tmp_path: Path) -> None:
    """A label release may leave ``audience`` out, file by file; its readers then hide match tokens alone."""
    labels = {"entity_id": ["e1"] * 3, "label_kind": ["legal_name", "matching_alias", "MATCHING_ALIAS"]}
    labels |= {"label": ["Acme Inc", "token", "token"], "tenure": pa.array([None] * 3, pa.int64())}
    stated = {**labels, "entity_id": ["e2"] * 3, "audience": ["internal"] * 3}
    files = [_parquet(tmp_path / f"{i}.parquet", columns) for i, columns in enumerate((labels, stated))]
    result = build_collection_pack(get_collection_spec("spicy_entities"), {"entity_labels": files}, tmp_path / "out")
    assert [row["member_key"] for row in _docs(result)] == ["e1@legal_name@Acme Inc@"]
    assert result.filtered_rows_by_source == {"entity_labels": 5}


def test_a_file_without_the_filter_column_is_refused(tmp_path: Path) -> None:
    unfiltered = {name: column for name, column in RECEIPTS.items() if name != "correction_operation"}
    with pytest.raises(ValueError, match=r"missing key or filter columns \['correction_operation'\]"):
        _build(tmp_path, "fec_campaign_finance", {"fec_receipts": unfiltered})


# --------------------------------------------------------------------------- #
# Exact keys
# --------------------------------------------------------------------------- #


def test_strict_keys_keep_a_percent_and_refuse_an_at_sign() -> None:
    fields = ("decision_number", "url")
    row = {"decision_number": "B-1", "url": "https://www.gao.gov/a%20b"}
    assert encode_exact_key_with_mode(row, fields, "at") == ("B-1@https://www.gao.gov/a%20b", "at")
    for strict in ({"id": "a@b", "label": "x"}, {"id": "a@b", "label": "x@y"}):
        with pytest.raises(ValueError, match="delimiter '@'"):
            encode_exact_key_with_mode(strict, ("id", "label"), "at", allow_at_in_free_text_keys=frozenset({"label"}))


def test_one_key_in_two_sources_stays_two_documents(tmp_path: Path) -> None:
    entries = {"source_sha256": ["F1", "F1"], "line_number": [1, 2]}
    sources = {name: {**entries, "organization_name": ["Food Bank", "Shelter"]}
               for name in ("irs527_form8871", "irs527_form8872")}
    result = _build(tmp_path, "political_irs527", sources)
    rows = _docs(result)
    assert sorted(row["member_key"] for row in rows) == ["F1@1", "F1@1", "F1@2", "F1@2"]
    assert len({(row["source_id"], row["member_key"]) for row in rows}) == len({row["doc_id"] for row in rows}) == 4
    assert result.duplicate_keys_by_source == dict.fromkeys(sources, 0)


def test_an_overlong_key_is_published_as_its_digest_and_reported(tmp_path: Path) -> None:
    """``fast-search`` takes 1,000 characters to a key, and ten labels of one real release need up to 1,439."""
    stem = len("org:1@trade_name@@")
    # Two that differ only in the last character, then the longest key that fits and the shortest that does not.
    names = ["x" * 1438 + "a", "x" * 1438 + "b", "y" * (1000 - stem), "z" * (1001 - stem)]
    labels = {"entity_id": ["org:1"] * 4, "label_kind": ["trade_name"] * 4, "label": names}
    labels |= {"tenure": pa.array([None] * 4, pa.int64())}
    result = _build(tmp_path, "spicy_entities", {"entity_labels": labels})

    rows = {row["exact_key"]: row for row in _docs(result)}
    whole = [f"org:1@trade_name@{name}@" for name in names]
    digests = [f"sha256-{sha256(key.encode()).hexdigest()}" for key in whole]
    published = [digests[0], digests[1], whole[2], digests[3]]
    assert [rows[key]["member_key"] for key in whole] == published
    assert [rows[key]["title"] for key in whole] == names
    reported = [
        {"sourceId": "entity_labels", "memberKey": digests[i], "chars": len(whole[i])}
        for i in sorted((0, 1, 3), key=lambda i: digests[i])
    ]
    assert list(result.overlong_keys) == reported
    assert result.unresolved_keys_by_source == {"entity_labels": 3}
    manifest = json.loads(result.manifest_path.read_text())
    assert (manifest["overlongKeys"], manifest["unresolvedKeysBySource"]) == (reported, {"entity_labels": 3})


def test_an_overlong_key_without_free_text_is_refused(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="'gao_reports': exact key of 1,001 characters is over the 1,000"):
        _build(tmp_path, "oversight_and_spending", {"gao_reports": {"report_id": ["R" * 1001], "title": ["Audit"]}})


def test_meeting_keys_preserve_all_entries_across_files_and_shards(tmp_path: Path) -> None:
    first = {
        "meeting_key": ["mid:m2", "mid:m1", "mtg:abc"],
        "meeting_id": ["m2", "m1", None],
        "rin": ["2060-AA01", "2060-AA01", "0938-AB12"],
        "meeting_date": ["2026-02-01"] * 3,
        "requestor_organization": ["Org"] * 3,
        "requestor_name": [None, "", "A. Person"],
        "title": ["Air Rule", "Air Rule", "Medicare Rule"],
        "summary": ["Costs.", "Benefits.", "Payment."],
        "url": ["https://example.gov/2", "https://example.gov/1", None],
    }
    second = {name: values[:1] for name, values in first.items()} | {"meeting_key": ["mid:m2-2"], "summary": [None]}
    files = [_parquet(tmp_path / f"{i}.parquet", columns) for i, columns in enumerate((first, second))]
    spec = get_core_collection_spec("rulemaking_dockets")
    for i, (paths, shards) in enumerate(((files, 1), (files[::-1], 1), (files, 5))):
        result = build_collection_pack(spec, {"oira_meetings": paths}, tmp_path / f"out{i}", shard_count=shards)
        rows = {row["member_key"]: row for row in _docs(result)}
        assert set(rows) == {"mid:m1", "mid:m2", "mid:m2-2", "mtg:abc"}
        assert rows["mid:m1"]["identifiers"] == ["2060-AA01", "m1"]
        assert rows["mid:m1"]["text"] == "Air Rule\nBenefits.\nOrg"
        assert rows["mid:m2"]["source_url"] == "https://example.gov/2"
        assert rows["mtg:abc"]["source_url"] is None
        assert (result.global_stats.num_docs, result.duplicate_keys_by_source) == (4, {"oira_meetings": 0})
        assert json.loads(result.manifest_path.read_text())["duplicateKeysBySource"] == {"oira_meetings": 0}


@pytest.mark.parametrize(("source", "key"), [("oira_reviews", "review_key"), ("oira_meetings", "meeting_key")])
def test_oira_rejects_repeated_row_keys(tmp_path: Path, source: str, key: str) -> None:
    with pytest.raises(ValueError, match="Duplicate FSEK0002 key"):
        _build(tmp_path, "rulemaking_dockets", {source: {key: ["same", "same"], "title": ["Air", "Air"]}})


def _build_repeating_log(tmp_path: Path, columns: dict[str, list[Any]], **options: Any):
    """Exercise optional merging with a synthetic source. OIRA now requires distinct row keys."""
    spec = get_core_collection_spec("rulemaking_dockets")
    meeting = next(s for s in spec.sources if s.source_id == "oira_meetings")
    fields = ("rin", "meeting_date", "requestor_organization", "requestor_name")
    log = replace(
        meeting, source_id="log", default_source_id="log", table_name="log", key_fields=fields, key_encoding="at",
        nullable_key_fields=frozenset(fields), allow_at_in_free_text_keys=frozenset(fields[2:]), allow_duplicate_keys=True,
    )
    return build_collection_pack(
        replace(spec, sources=(log,)), {"log": _parquet(tmp_path / "log.parquet", columns)}, tmp_path / "out", **options
    )


def _meetings(rows: int, **columns: list[Any]) -> dict[str, list[Any]]:
    """Rows of the meeting log that share a key, but for the columns given."""
    key = {"rin": "2060-AA01", "meeting_date": "2026-02-01", "requestor_organization": "Org", "requestor_name": "A"}
    return {**{name: [value] * rows for name, value in key.items()}, "title": ["Air Rule"] * rows, **columns}


@pytest.mark.parametrize(
    ("urls", "link", "listed"),
    [
        (["https://example.gov/2", "https://example.gov/1"], None, ["https://example.gov/1", "https://example.gov/2"]),
        (["https://example.gov/1", None], None, ["https://example.gov/1"]),
        (["https://example.gov/1", "https://example.gov/1"], "https://example.gov/1", ["https://example.gov/1"]),
        ([None, None], None, []),
    ],
)
def test_a_merged_document_links_only_to_a_page_its_rows_share(
    tmp_path: Path, urls: list[str | None], link: str | None, listed: list[str]
) -> None:
    """One meeting's page is not the source of what another's row says."""
    meetings = _meetings(2, summary=["Costs.", "Benefits."], url=urls)
    [row] = _docs(_build_repeating_log(tmp_path, meetings))
    assert (row["text"], row["source_url"], row["source_urls"]) == ("Air Rule\nBenefits.; Costs.\nOrg\nA", link, listed)


@pytest.mark.parametrize("shard_count", [1, 3])
def test_records_whose_key_parts_join_alike_stay_apart(tmp_path: Path, shard_count: int) -> None:
    """An ``@`` in free text could belong to either column. Each meeting is here twice, and only those rows merge."""
    met = [("Acme", "amy@example.org"), ("Acme@amy", "example.org")]
    organizations, names = zip(*met, *met, strict=True)
    meetings = _meetings(4, requestor_organization=list(organizations), requestor_name=list(names))
    result = _build_repeating_log(tmp_path, meetings, shard_count=shard_count)
    rows = _docs(result)
    assert {row["key_encoding"] for row in rows} == {"json"}
    assert sorted(json.loads(row["member_key"]) for row in rows) == [["2060-AA01", "2026-02-01", *pair] for pair in met]
    assert result.duplicate_keys_by_source == result.unresolved_keys_by_source == {"log": 2}
    assert result.overlong_keys == ()


def test_a_publisher_may_put_a_quote_in_a_column_name(tmp_path: Path) -> None:
    """Merging lists every column of the file, whether or not a pack has a use for it."""
    meetings = _meetings(2, summary=["Costs.", "Costs."], **{'Notes "internal"': ["a", "b"], '"': [1, 2]})
    result = _build_repeating_log(tmp_path, meetings)
    [row] = _docs(result)
    assert (row["text"], result.duplicate_keys_by_source) == ("Air Rule\nCosts.\nOrg\nA", {"log": 1})


def test_review_keys_preserve_rows_that_differ_only_by_publication_date(tmp_path: Path) -> None:
    shared = {"rin": "2060-AA01", "agency_code": "EPA", "stage": "Final Rule", "received_date": "2026-01-01"}
    rows = [
        {**shared, "title": "100% Rule", "published_date": f"2026-02-0{i}", "review_key": f"rev:{i}"}
        for i in (1, 2)
    ]
    result = _build(tmp_path, "rulemaking_dockets", {"oira_reviews": pa.Table.from_pylist(rows).to_pydict()})
    assert {row["member_key"] for row in _docs(result)} == {"rev:1", "rev:2"}
    assert result.duplicate_keys_by_source == {"oira_reviews": 0}


def test_oira_reviews_nullable_rin_builds_search_pack(tmp_path: Path) -> None:
    """Placeholder RINs ('Unknown'/'None'/'N/A') normalize to NULL and must not crash FSEK0002 pack building."""
    rows = pa.Table.from_pylist([
        {
            "review_key": "rev:abcd",
            "rin": None,
            "agency_code": "EPA",
            "stage": "Final Rule",
            "received_date": "1995-01-01",
            "concluded_date": "1995-01-10",
            "title": "Historical Placeholder Review",
            "source_sha256": "abc",
            "review_status": "Concluded",
        }
    ])
    result = _build(tmp_path, "rulemaking_dockets", {"oira_reviews": rows.to_pydict()})
    [row] = _docs(result)
    assert row["member_key"] == "rev:abcd"
    assert row["identifiers"] == []


# --------------------------------------------------------------------------- #
# Archives that share corpus statistics
# --------------------------------------------------------------------------- #


def _filings(rows: int) -> dict[str, dict[str, Any]]:
    words = ("housing", "health", "arts", "river")
    filings = {
        "filing_id": [f"F{i:03d}" for i in range(rows)],
        "organization_name": [f"{words[i % 4]} trust {words[i % 3]}" for i in range(rows)],
        "tax_year": [str(2020 + i % 3) for i in range(rows)],
    }
    return {"irs990_filings": filings}


def test_corpus_statistics_do_not_depend_on_the_shard_count(tmp_path: Path) -> None:
    builds = {
        shards: _build(tmp_path / str(shards), "nonprofit_irs990", _filings(120), shard_count=shards)
        for shards in (1, 4, 16)
    }
    single = builds[1]
    documents = sorted(_docs(single), key=lambda row: row["doc_id"])
    assert len(documents) == 120
    assert "shard" not in documents[0]
    for shards, result in builds.items():
        assert (result.global_stats.num_docs, result.global_stats.total_doc_len) == (
            120,
            single.global_stats.total_doc_len,
        )
        assert result.global_stats.df == single.global_stats.df
        assert result.global_stats.avgdl == single.global_stats.avgdl
        rows = [{name: value for name, value in row.items() if name != "shard"} for row in _docs(result)]
        assert sorted(rows, key=lambda row: row["doc_id"]) == documents
        if shards > 1:
            assert len(result.shards) == shards
            for index, shard in enumerate(result.shards):
                held = pq.read_table(shard.docs_path, columns=["doc_id", "shard"]).to_pylist()
                assert {shard_index(row["doc_id"], shards) for row in held} <= {index}
                assert {row["shard"] for row in held} <= {shard.shard_id}


def test_a_split_pack_is_stated_in_fast_searchs_own_manifest(tmp_path: Path) -> None:
    """Every key of the ``fast-search/multi-shard-archive`` v1 document; the consumer tests pack it for real."""
    spec = get_collection_spec("nonprofit_irs990")
    result = _build(tmp_path, spec.name, _filings(8), release_id="r9")
    held = {shard.shard_id: shard.doc_count for shard in result.shards}
    # Without ``shard_count`` the collection's own recommendation decides, and a shard of no documents is not one.
    assert list(held) == [f"shard-{i:04d}-of-0010" for i in range(10)]
    assert sum(held.values()) == 8 and 0 in held.values()
    assert result.multi_shard_manifest_path == result.output_dir / "multi_shard_manifest_staging.json"
    assert json.loads(result.multi_shard_manifest_path.read_text()) == {
        "schema": "fast-search/multi-shard-archive",
        "schemaVersion": 1,
        "shardBy": "shard",
        "numDocs": 8,
        "hasGlobalIdf": True,
        "shards": [
            {"name": name, "dir": f"shards/{name}", "numDocs": docs, "releaseSeq": 1}
            for name, docs in held.items()
            if docs
        ],
        "collectionMeta": {
            "label": spec.label,
            "release_id": "r9",
            "tokenizer": "plain",
            "lexicalMode": "fsbm2",
            "exactMode": "fsek2",
        },
        "projection": None,
    }


@pytest.mark.parametrize(
    ("shard_count", "lexical_mode", "shard_by", "stated"),
    [(1, "fsbm2", None, ("FSBM0002", True)), (3, "fsbm3", "shard", ("FSBM0003", False))],
)
def test_a_pack_tells_the_tool_how_to_pack_it(
    tmp_path: Path, shard_count: int, lexical_mode: str, shard_by: str | None, stated: tuple[str, bool]
) -> None:
    """The tool's own default is ``fshi1``, whose shards score by themselves."""
    result = _build(tmp_path, "nonprofit_irs990", _filings(80), shard_count=shard_count)
    assert (result.multi_shard_manifest_path is None) == (shard_count == 1)
    bm25 = json.loads(result.manifest_path.read_text())["bm25"]
    assert (bm25["format"], bm25["singleArchive"]) == stated  # Whatever the collection's own recommendation is.
    [job] = json.loads(result.collections_manifest_path.read_text())["collections"]
    assert job == {
        "name": "nonprofit_irs990",
        "label": "Nonprofit Tax Returns",
        "dataset": "dataset.json",
        "lexical_mode": lexical_mode,
        "exact_mode": "fsek2",
    }
    dataset = json.loads(result.dataset_manifest_path.read_text())
    assert (dataset.get("shard_by"), dataset["fields"]["key"]) == (shard_by, "member_key")
    with duckdb.connect() as con:
        counted = "SELECT count(DISTINCT doc_id) FROM read_parquet(?)"
        assert con.execute(counted, [dataset["input"]["parquet"]]).fetchone() == (80,)


def test_shard_statistics_add_up_to_the_ones_the_pack_names(tmp_path: Path) -> None:
    result = _build(tmp_path, "nonprofit_irs990", _filings(80))
    stated_path = result.output_dir / json.loads(result.dataset_manifest_path.read_text())["corpus_stats_path"]
    plan = json.loads(result.manifest_path.read_text())
    assert (stated_path.name, plan["bm25"]["statsFile"]) == ("fsbm3_corpus_stats.json", "fsbm3_corpus_stats.json")
    assert sha256(stated_path.read_bytes()).hexdigest() == plan["bm25"]["statsSha256"]
    assert (plan["bm25"]["k1"], plan["bm25"]["b"]) == (1.5, 0.75)  # the constants ``fast-search`` scores with
    # Re-add the shards from their own files: the sums must be the statement, term by term.
    totals: Counter[str] = Counter()
    for shard in plan["shards"]:
        docs, stats = result.output_dir / shard["docsPath"], result.output_dir / shard["statsPath"]
        assert sha256(docs.read_bytes()).hexdigest() == shard["docsSha256"]
        assert sha256(stats.read_bytes()).hexdigest() == shard["statsSha256"]
        rows = pq.read_table(docs).to_pylist()
        assert (shard["num_docs"], shard["total_doc_len"]) == (len(rows), sum(row["doc_len"] for row in rows))
        for row in rows:
            totals.update(set(tokenize_text(row["text"])))
    stated = json.loads(stated_path.read_text())
    assert dict(totals) == stated["df"]
    assert stated["num_docs"] == sum(shard["num_docs"] for shard in plan["shards"]) == 80
    assert stated["total_doc_len"] == sum(shard["total_doc_len"] for shard in plan["shards"])
    assert stated["avgdl"] == stated["total_doc_len"] / stated["num_docs"]


def test_a_document_without_text_counts_the_words_of_its_title(tmp_path: Path) -> None:
    """A packer indexes the title of such a document, so statistics that count nothing for it are refused."""
    filings = {"filing_id": ["1"], "ein": ["F1"], "organization_name": pa.array([None], pa.string())}
    result = _build(tmp_path, "nonprofit_irs990", {"irs990_filings": filings}, shard_count=1)
    [row] = _docs(result)
    assert (row["title"], row["text"]) == ("F1", "")
    assert (row["doc_len"], row["term_count_unique"]) == (1, 1)
    stats = result.global_stats
    assert (stats.num_docs, stats.total_doc_len, stats.avgdl, dict(stats.df)) == (1, 1, 1.0, {"f1": 1})


def _ranking(result: CollectionBuildResult, term: str, *, local: bool) -> list[tuple[float, str]]:
    """Rank the documents that hold ``term``, by the corpus statistics or by the shard's own as ``FSHI0001`` did."""
    scored = []
    for shard in result.shards:
        own = merge_shard_stats("one shard", [ShardBm25Stats.from_dict(json.loads(shard.stats_path.read_text()))])
        for row in pq.read_table(shard.docs_path).to_pylist():
            terms = Counter(tokenize_text(row["text"]))
            score = bm25_score(terms, row["doc_len"], [term], own if local else result.global_stats)
            if term in terms:
                scored.append((score, row["member_key"]))
    return sorted(scored, reverse=True)


def test_shards_rank_as_one_archive_where_local_statistics_would_reverse(tmp_path: Path) -> None:
    """``tariff`` is in one short document and one long one. Beside shorter still, the short one looks long."""

    def ids(shard: int) -> Iterator[str]:
        return (str(i) for i in count() if shard_index(f"court_parentheticals@{i}", 2) == shard)

    first, second = ids(0), ids(1)
    short, long = next(first), next(second)
    texts = {short: "tariff " + "word " * 9, long: "tariff " + "word " * 24}
    texts |= {next(first): "other words" for _ in range(10)}
    texts |= {next(second): "other words " * 70 for _ in range(10)}
    assert len(texts) == 22
    table = {"court_parentheticals": {"parenthetical_id": list(texts), "text": list(texts.values())}}

    sharded = _build(tmp_path / "two", "court_parentheticals", table)
    single = _build(tmp_path / "one", "court_parentheticals", table, shard_count=1)
    held = [set(pq.read_table(shard.docs_path)["member_key"].to_pylist()) for shard in sharded.shards]
    assert [len(keys) for keys in held] == [11, 11]
    assert (short in held[0], long in held[1], held[0] | held[1]) == (True, True, set(texts))

    ranked = _ranking(sharded, "tariff", local=False)
    assert ranked == _ranking(single, "tariff", local=False)
    assert [key for _, key in ranked] == [short, long]
    # The negative control: the same shards scored alone put the longer document first.
    assert [key for _, key in _ranking(sharded, "tariff", local=True)] == [long, short]


def test_a_documents_id_alone_decides_its_shard() -> None:
    for doc_id in ("a", "irs990_filings@F001", "naïve@1"):
        leading = int(sha256(doc_id.encode()).hexdigest()[:8], 16)
        assert [shard_index(doc_id, shards) for shards in (1, 2, 16)] == [0, leading % 2, leading % 16]


def test_duplicate_keys_are_found_across_shards(tmp_path: Path) -> None:
    repeated = {"parenthetical_id": ["7", "8", "7"], "text": ["one", "two", "three"]}
    with pytest.raises(ValueError, match=r"Duplicate FSEK0002 key .*'court_parentheticals': 1 extra row"):
        _build(tmp_path, "court_parentheticals", {"court_parentheticals": repeated})


def test_document_cap_spans_sources_and_shards(tmp_path: Path) -> None:
    for shards in (1, 4):
        sources = {name: {"record_id": list(map(str, range(10))), "payee_name": ["Fixture"] * 10,
                          "correction_operation": ["none"] * 10}
                   for name in ("fec_allocated_disbursements", "fec_disbursements")}
        result = _build(tmp_path / str(shards), "fec_campaign_finance", sources, shard_count=shards, max_docs=12)
        assert Counter(row["source_id"] for row in _docs(result)) == {
            "fec_allocated_disbursements": 10, "fec_disbursements": 2,
        }


@pytest.mark.parametrize("shard_count", [0, -1, True, 1.5, "2"])
def test_shard_count_must_be_a_positive_integer(tmp_path: Path, shard_count: Any) -> None:
    with pytest.raises(ValueError, match="shard_count must be a positive integer"):
        _build(tmp_path, "court_parentheticals", {"court_parentheticals": {}}, shard_count=shard_count)


def test_shards_of_an_earlier_build_are_refused(tmp_path: Path) -> None:
    """``dataset.json`` finds shards by glob, so a leftover one would put its documents in the pack twice."""
    table = {"court_parentheticals": {"parenthetical_id": ["1", "2"], "text": ["one", "two"]}}
    _build(tmp_path, "court_parentheticals", table, shard_count=2)
    assert len(_docs(_build(tmp_path, "court_parentheticals", table, shard_count=2))) == 2
    for options in ({"shard_count": 1}, {"shard_count": 3}, {"shard_count": 2, "max_docs": 1}):
        with pytest.raises(ValueError, match="from an earlier build"):
            _build(tmp_path, "court_parentheticals", table, **options)
    _build(tmp_path / "one", "court_parentheticals", table, shard_count=1)
    with pytest.raises(ValueError, match="from an earlier build"):
        _build(tmp_path / "one", "court_parentheticals", table, shard_count=2)


def test_long_text_is_written_before_a_row_group_fills(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from spicy_regs.search_pack import builder

    monkeypatch.setattr(builder, "MAX_BUFFERED_TEXT_CHARS", 100)
    sizes: list[int] = []
    from_pylist: Any = pa.Table.from_pylist

    class Recorder:
        @staticmethod
        def from_pylist(rows: list[dict[str, Any]], schema: pa.Schema) -> pa.Table:
            sizes.append(sum(len(row["text"]) for row in rows))
            return from_pylist(rows, schema=schema)

    monkeypatch.setattr(builder.pa, "Table", Recorder)
    table = {"court_parentheticals": {"parenthetical_id": list("abcdef"), "text": ["x" * 60] * 6}}
    result = _build(tmp_path, "court_parentheticals", table, shard_count=1)
    assert max(sizes) == 120
    assert result.global_stats.num_docs == 6


def test_public_pack_rejects_excluded_sources_even_under_an_unrelated_alias():
    source = _derived_sources()[0]
    for table in ("house_disclosure_pages", "senate_disclosure_transactions", "scorecard_methodologies"):
        with pytest.raises(ValueError, match="Excluded from public search"):
            replace(source, table_name=table)
        with pytest.raises(ValueError, match="Excluded from public search"):
            replace(source, default_source_id=table.replace("_", "-"))
