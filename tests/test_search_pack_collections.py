"""The 23-collection pack registry, its row filters, and archives that share one set of corpus statistics."""

from __future__ import annotations

import json
from collections import Counter
from collections.abc import Mapping
from dataclasses import replace
from datetime import date
from decimal import Decimal
from hashlib import sha256
from itertools import count, product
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
    MULTI_SHARD_STAGING_SCHEMA,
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
from spicy_regs.transforms import search_views
from tests.test_ofac import Reader, module as ofac

#: Tables the packs cover that ``ddk_bridge`` does not map, and that have no ODCS contract to check against.
UNMAPPED = {"organizations", "entity_labels", "people", "state_comments", "fcc_filings"}

#: Every column that feeds each facet of a derived collection, read against its contract description when
#: this list was written. A new entry needs the same reading: a facet must hold what its name says.
FACET_COLUMNS: dict[str, str] = {
    "agency_codes": "agencies agency agency_code agency_code_raw department_raw excluding_agency_raw major_rule_agency",
    "audience": "audience",
    "congresses": "bill_id congress",
    "courts": "court_id",
    "document_type": "document_type",
    "document_types": (
        "chamber classification_raw decision_type document_type exclusion_type_raw hearing_type notice_type "
        "notice_type_raw opportunity_category outcome product_type recommendation_kind record_status_raw report_type "
        "set_aside_raw status"
    ),
    "election_cycles": "reported_cycle source_cycle",
    "entity_kind": "entity_kind",
    "entity_types": "entity_type_desc entity_type_raw recipient_level",
    "issue_code": "general_issue_code",
    "issue_codes": "general_issue_code",
    "jurisdiction": "jurisdiction",
    "label_kind": "label_kind",
    "offices": "office organization",
    "org_kind": "org_kind",
    "report_years": (
        "action_date approved_date benefit_year commission_date communication_date confirmation_date "
        "congressional_record_date contribution_date current_through_date cycle cycles date date_closed "
        "date_confirmation date_created date_decision date_filed date_issued date_nominated date_nprm date_raw "
        "date_start date_terminated disbursement_date dissemination_date document_date document_date_raw dt_updated "
        "edition_year effective_at_text effective_date established_date event_date event_date_raw expenditure_date "
        "filing_date filing_year fiscal_period fiscal_year fiscal_year_raw funding_year incurred_date index_year "
        "insert_datetime_raw item_date_text last_file_date last_modified latest_action_date lease_effective_date "
        "letter_date material_change_date meeting_date modify_date nomination_date notification_date "
        "period_begin_date period_end period_end_date period_start period_text posted_date program_year pub_date "
        "public_disbursement_date publication_date published_at_text receipt_date received_date referral_date "
        "registration_date report_date report_year reported_cycle short_form_date signed_date signed_date_raw "
        "snapshot_date source_cycle stamped_date status_date_raw term transaction_date transaction_date_raw "
        "update_date vote_date vote_day year year_raw year_text"
    ),
    "states": (
        "beneficiary_candidate_state bundler_state business_address_state candidate_state contributor_address_state "
        "contributor_state counterparty_state creditor_debtor_state dob_state dod_state donor_candidate_state "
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
    *("chambers", "corpus", "countries", "directories", "domains", "filing_year", "filing_years"),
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


def test_registry_covers_all_23_collections_and_every_mapped_source() -> None:
    specs = build_all_collection_specs()
    assert tuple(specs) == ALL_COLLECTION_NAMES
    assert len(specs) == 23
    assert ALL_COLLECTION_NAMES[:5] == CORE_COLLECTION_NAMES

    packed = Counter(source.source_id for spec in specs.values() for source in spec.sources)
    assert set(packed) == set(ddk_bridge.SEARCH_SOURCES_BY_ID) | UNMAPPED | {"comments_search"}
    assert max(packed.values()) == 1
    assert {name: spec.recommended_shards for name, spec in specs.items() if spec.recommended_shards > 1} == {
        "fec_campaign_finance": 16,
        "courtlistener_bankruptcy": 10,
        "nonprofit_irs990": 10,
        "political_irs527": 6,
        "lobbying_and_cms_directories": 4,
        "court_parentheticals": 2,
        "congress_disbursements": 2,
    }

    plan = build_all_pack_plan(release_id="r1")["collections"]
    assert list(plan) == list(ALL_COLLECTION_NAMES)
    assert plan["fec_campaign_finance"]["recommendedShards"] == 16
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
    declared = {name for source in _derived_sources() for name in source.derived_field_sources}
    assert declared - set(FACET_COLUMNS) == NOT_FACETS


def test_a_date_is_the_records_own_and_the_registry_decides_it() -> None:
    dates = {source.source_id: source.date_column for source in _derived_sources()}
    # The map offers a birth date, a capture time and a birth year for these; none dates the record.
    assert [dates[s] for s in ("court_people", "fec_agency_report_text", "fjc_judges")] == [None, None, None]
    for source in _derived_sources():
        registered = search_views.source_date_column(source.table_name)
        if registered:
            assert dates[source.source_id] == registered


def test_record_keys_stay_out_of_the_vocabulary() -> None:
    """A term nearly unique to its document grows ``df`` with the corpus: 34.7M dockets would add 65M terms."""
    [dockets] = get_collection_spec("courtlistener_bankruptcy").sources
    assert not {"cl_docket_id", "pacer_case_id", "docket_number_core"} & set(dockets.text_source_columns)
    assert {"cl_docket_id", "pacer_case_id", "docket_number_core"} <= set(dockets.identifiers_columns)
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
    agreements = {
        "agreement_id": ["1", "2", "3"],
        "parties_and_terms": ["Pension", "Royalties", "Loan"],
        "date_raw": ["3/14/2019", "Spring 2018", "20180401"],
    }
    bills = _docs(_build(tmp_path / "a", "legislative_regulatory_spine", {"bill_actions": actions}))
    assert [(row["congresses"], row["report_years"]) for row in bills] == [(["119"], ["2025"]), (["98"], ["1984"])]
    rows = _docs(
        _build(
            tmp_path / "b",
            "accountability_disclosures",
            {"foreign_assistance_observations": aid, "court_financial_disclosure_agreements": agreements},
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
        # A consumer casts ``date_value``: it is ISO or absent, while the facet still finds the year.
        "Pension": (["2019"], "2019-03-14"),
        "Royalties": (["2018"], None),
        "Loan": ([], "2018-04-01"),
    }
    with duckdb.connect() as con:
        paths = str(tmp_path / "b" / "out" / "shards" / "*" / "*" / "docs.parquet")
        assert con.execute("SELECT count(date_value::DATE) FROM read_parquet(?)", [paths]).fetchone() == (4,)


def test_markup_lists_and_sanctions_json_become_text(tmp_path: Path) -> None:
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

    # Reviewed OFAC excerpts through the real transform: names, aliases and programs, not tags or flags.
    [entities, _] = ofac.build_ofac([Reader("sdn"), Reader("consolidated")], tmp_path / "ofac")
    result = build_collection_pack(
        get_collection_spec("sam_ofac_usaspending_dirs"), {"ofac_entity_observations": entities}, tmp_path / "c"
    )
    airline, person = _docs(result)
    assert (airline["title"], person["title"]) == ("AEROCARIBBEAN AIRLINES", "ABU TEIR, Mohammed")
    assert {"aero", "a", "k", "cuba", "havana"} <= set(tokenize_text(airline["text"]))
    assert {"tayr", "palestinian", "reject"} <= set(tokenize_text(person["text"]))
    assert not {"true", "false", "isprimary", "translations", "https", "attributes"} & set(result.global_stats.df)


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
            "entity_id": ["e1", "e1"],
            "label_kind": ["legal_name", "matching_alias"],
            "label": ["Acme Inc", "matchtoken"],
            "tenure": pa.array([None, 1], pa.int64()),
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


def test_a_file_without_the_filter_column_is_refused(tmp_path: Path) -> None:
    unfiltered = {name: column for name, column in RECEIPTS.items() if name != "correction_operation"}
    with pytest.raises(ValueError, match=r"missing key or filter columns \['correction_operation'\]"):
        _build(tmp_path, "fec_campaign_finance", {"fec_receipts": unfiltered})


# --------------------------------------------------------------------------- #
# Exact keys
# --------------------------------------------------------------------------- #


def test_free_text_keys_never_collide_and_always_decode() -> None:
    """Every label of up to four characters over the escape alphabet gets its own key, and reads back."""
    labels = ["".join(chars) for size in range(1, 5) for chars in product("a%@240", repeat=size)]
    keys: dict[str, str] = {}
    for label in labels:
        key, encoding = encode_exact_key_with_mode(
            {"id": "e%1", "label": label}, ("id", "label"), "at", allow_at_in_free_text_keys=frozenset({"label"})
        )
        assert keys.setdefault(key, label) == label
        assert encoding == "at+pct"  # the strict part holds a ``%``, so the whole key is escaped
        assert [part.replace("%40", "@").replace("%25", "%") for part in key.split("@")] == ["e%1", label]
    assert len(keys) == len(labels)


@pytest.mark.parametrize(
    ("label", "expected"),
    [
        ("Fee @ EPA", ("k@Fee %40 EPA", "at+pct")),
        ("Fee %40 EPA", ("k@Fee %2540 EPA", "at+pct")),
        ("100% Rule", ("k@100%25 Rule", "at+pct")),
        ("Plain Rule", ("k@Plain Rule", "at")),
    ],
)
def test_percent_escapes_even_without_an_at_sign(label: str, expected: tuple[str, str]) -> None:
    row = {"id": "k", "label": label}
    free_text = frozenset({"label"})
    assert encode_exact_key_with_mode(row, ("id", "label"), "at", allow_at_in_free_text_keys=free_text) == expected


def test_strict_keys_keep_a_percent_and_refuse_an_at_sign() -> None:
    fields = ("decision_number", "url")
    row = {"decision_number": "B-1", "url": "https://www.gao.gov/a%20b"}
    assert encode_exact_key_with_mode(row, fields, "at") == ("B-1@https://www.gao.gov/a%20b", "at")
    for strict in ({"id": "a@b", "label": "x"}, {"id": "a@b", "label": "x@y"}):
        with pytest.raises(ValueError, match="delimiter '@'"):
            encode_exact_key_with_mode(strict, ("id", "label"), "at", allow_at_in_free_text_keys=frozenset({"label"}))


def test_colliding_labels_build_as_two_documents(tmp_path: Path) -> None:
    labels = {
        "entity_id": ["e1"] * 3,
        "label_kind": ["trade_name"] * 3,
        "label": ["Fee @ EPA", "Fee %40 EPA", "Plain"],
        "tenure": pa.array([None] * 3, pa.int64()),
    }
    result = _build(tmp_path, "spicy_entities", {"entity_labels": labels})
    assert result.duplicate_keys_by_source == {"entity_labels": 0}
    assert result.shards[0].escaped_key_count == 2
    assert [row["key_encoding"] for row in _docs(result)] == ["at+pct", "at+pct", "at"]


def test_dataset_key_is_unique_where_member_keys_repeat(tmp_path: Path) -> None:
    """A grant and an officer are both entry 1 of one filing, so ``member_key`` alone would merge them."""
    entries = {"filing_id": ["F1", "F1"], "entry_ordinal": [1, 2]}
    result = _build(
        tmp_path,
        "nonprofit_irs990",
        {
            "irs990_grants": {**entries, "recipient_name": ["Food Bank", "Shelter"]},
            "irs990_officers": {**entries, "person_name": ["A. Chair", "B. Chair"]},
        },
        shard_count=1,
    )
    rows = _docs(result)
    assert sorted(row["member_key"] for row in rows) == ["F1@1", "F1@1", "F1@2", "F1@2"]
    assert len({row["doc_id"] for row in rows}) == 4
    assert json.loads(result.dataset_manifest_path.read_text())["fields"]["key"] == "doc_id"


def test_dataset_key_follows_the_collection_not_the_inputs() -> None:
    specs = build_all_collection_specs()
    for spec in specs.values():
        repeats = len(spec.sources) > 1 or spec.sources[0].allow_duplicate_keys
        assert spec.dataset_key == ("doc_id" if repeats else "member_key"), spec.name
    assert specs["federal_register_documents"].dataset_key == "member_key"
    assert specs["rulemaking_dockets"].dataset_key == "doc_id"
    # One log table on its own repeats keys just the same.
    rulemaking = get_core_collection_spec("rulemaking_dockets")
    meetings = next(s for s in rulemaking.sources if s.source_id == "oira_meetings")
    assert replace(rulemaking, sources=(meetings,)).dataset_key == "doc_id"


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
    officers = {
        "filing_id": [f"F{i:03d}" for i in range(rows)],
        "entry_ordinal": [1] * rows,
        "person_name": [f"officer {words[i % 4]}" for i in range(rows)],
    }
    return {"irs990_filings": filings, "irs990_officers": officers}


def test_corpus_statistics_do_not_depend_on_the_shard_count(tmp_path: Path) -> None:
    builds = {
        shards: _build(tmp_path / str(shards), "nonprofit_irs990", _filings(60), shard_count=shards)
        for shards in (1, 4, 16)
    }
    single = builds[1]
    documents = sorted(_docs(single), key=lambda row: row["doc_id"])
    assert len(documents) == 120
    for shards, result in builds.items():
        assert (result.global_stats.num_docs, result.global_stats.total_doc_len) == (
            120,
            single.global_stats.total_doc_len,
        )
        assert result.global_stats.df == single.global_stats.df
        assert result.global_stats.avgdl == single.global_stats.avgdl
        assert sorted(_docs(result), key=lambda row: row["doc_id"]) == documents
        if shards > 1:
            assert len(result.shards) == shards
            for index, shard in enumerate(result.shards):
                held = pq.read_table(shard.docs_path, columns=["doc_id"])["doc_id"].to_pylist()
                assert {shard_index(doc_id, shards) for doc_id in held} <= {index}


def test_multi_shard_manifest_states_the_statistics_every_shard_scores_with(tmp_path: Path) -> None:
    spec = get_collection_spec("nonprofit_irs990")
    result = _build(tmp_path, spec.name, _filings(40), release_id="r9")
    assert result.multi_shard_manifest_path == result.output_dir / "multi_shard_manifest_staging.json"
    manifest = json.loads(result.multi_shard_manifest_path.read_text())
    assert (manifest["format"], manifest["targetFile"]) == (MULTI_SHARD_STAGING_SCHEMA, "multi_shard_manifest.json")
    assert (manifest["collection"], manifest["release_id"]) == (spec.name, "r9")
    # Without ``shard_count`` the collection's own recommendation decides.
    assert manifest["shardCount"] == len(manifest["shards"]) == spec.recommended_shards == 10
    assert manifest["assignment"] == {"column": "doc_id", "function": "sha256_be_u32_mod"}

    corpus = manifest["corpusStats"]
    assert (corpus["format"], corpus["scope"]) == ("FSBM0003", "global_additive")
    stated = (result.output_dir / corpus["statsFile"]).read_bytes()
    assert sha256(stated).hexdigest() == corpus["statsSha256"]
    # Re-add the shards from their own files: the sums must be the statement, term by term.
    totals: Counter[str] = Counter()
    for shard in manifest["shards"]:
        docs, stats = result.output_dir / shard["docsPath"], result.output_dir / shard["statsPath"]
        assert sha256(docs.read_bytes()).hexdigest() == shard["docsSha256"]
        assert sha256(stats.read_bytes()).hexdigest() == shard["statsSha256"]
        rows = pq.read_table(docs).to_pylist()
        assert (shard["num_docs"], shard["total_doc_len"]) == (len(rows), sum(row["doc_len"] for row in rows))
        for row in rows:
            totals.update(set(tokenize_text(row["text"])))
    assert dict(totals) == json.loads(stated)["df"]
    assert corpus["num_docs"] == sum(shard["num_docs"] for shard in manifest["shards"]) == 80
    assert corpus["total_doc_len"] == sum(shard["total_doc_len"] for shard in manifest["shards"])
    assert corpus["avgdl"] == corpus["total_doc_len"] / corpus["num_docs"]

    # A packer finds every shard through the one glob, and a single archive has no such manifest.
    glob = json.loads(result.dataset_manifest_path.read_text())["input"]["parquet"]
    with duckdb.connect() as con:
        assert con.execute("SELECT count(DISTINCT doc_id) FROM read_parquet(?)", [glob]).fetchone() == (80,)
    assert _build(tmp_path / "one", spec.name, _filings(4), shard_count=1).multi_shard_manifest_path is None


def _ranking(result: CollectionBuildResult, term: str, *, local: bool) -> list[tuple[float, str]]:
    """Score every document, by the corpus statistics or by the shard's own as ``FSHI0001`` did."""
    scored = []
    for shard in result.shards:
        own = merge_shard_stats("one shard", [ShardBm25Stats.from_dict(json.loads(shard.stats_path.read_text()))])
        for row in pq.read_table(shard.docs_path).to_pylist():
            terms = Counter(tokenize_text(row["text"]))
            score = bm25_score(terms, row["doc_len"], [term], own if local else result.global_stats)
            scored.append((score, row["member_key"]))
    return sorted(scored, reverse=True)


def test_shards_rank_as_one_archive_where_local_statistics_would_reverse(tmp_path: Path) -> None:
    """``tariff`` is common in one shard and rare in the other, so local IDF inflates the weaker match."""
    ids = {shard: (str(i) for i in count() if shard_index(f"court_parentheticals@{i}", 2) == shard) for shard in (0, 1)}
    strong, weak = next(ids[0]), next(ids[1])
    texts = {strong: "tariff tariff tariff ruling", weak: "tariff ruling on appeal today"}
    texts |= {next(ids[0]): f"tariff schedule entry {n}" for n in range(12)}
    texts |= {next(ids[1]): f"custody hearing entry {n}" for n in range(12)}
    table = {"court_parentheticals": {"parenthetical_id": list(texts), "text": list(texts.values())}}

    sharded = _build(tmp_path / "two", "court_parentheticals", table)
    single = _build(tmp_path / "one", "court_parentheticals", table, shard_count=1)
    assert len(sharded.shards) == 2
    assert _ranking(sharded, "tariff", local=False) == _ranking(single, "tariff", local=False)
    assert _ranking(sharded, "tariff", local=False)[0][1] == strong
    # The negative control: the same shards scored alone put the weaker match first.
    assert _ranking(sharded, "tariff", local=True)[0][1] == weak


def test_shard_assignment_is_the_function_the_manifest_names() -> None:
    for doc_id in ("a", "irs990_filings@F001", "naïve@1"):
        leading = int(sha256(doc_id.encode()).hexdigest()[:8], 16)
        assert [shard_index(doc_id, shards) for shards in (1, 2, 16)] == [0, leading % 2, leading % 16]


def test_log_rows_keep_their_doc_id_across_files_and_shard_counts(tmp_path: Path) -> None:
    """The log repeats its own keys, within a file and between two, so only the row's place tells them apart."""
    meetings = {
        "rin": ["2060-AA01"] * 3,
        "meeting_date": ["2026-02-01"] * 3,
        "requestor_organization": ["Org"] * 3,
        "requestor_name": [None] * 3,
        "title": ["Air Rule"] * 3,
    }
    files = [_parquet(tmp_path / "in" / name, meetings) for name in ("1.parquet", "2.parquet")]
    spec = get_core_collection_spec("rulemaking_dockets")
    built = [
        build_collection_pack(spec, {"oira_meetings": files}, tmp_path / str(shards), shard_count=shards)
        for shards in (1, 5)
    ]
    ids = [sorted(row["doc_id"] for row in _docs(result)) for result in built]
    assert ids[0] == ids[1]
    assert [doc_id.rsplit("#", 1)[1] for doc_id in ids[0]] == ["0", "1", "2", "3", "4", "5"]
    assert [result.duplicate_keys_by_source for result in built] == [{"oira_meetings": 5}] * 2


def test_duplicate_keys_are_found_across_shards(tmp_path: Path) -> None:
    repeated = {"parenthetical_id": ["7", "8", "7"], "text": ["one", "two", "three"]}
    with pytest.raises(ValueError, match=r"Duplicate FSEK0002 key .*'court_parentheticals': 1 extra row"):
        _build(tmp_path, "court_parentheticals", {"court_parentheticals": repeated})


def test_document_cap_spans_sources_and_shards(tmp_path: Path) -> None:
    for shards in (1, 4):
        result = _build(tmp_path / str(shards), "nonprofit_irs990", _filings(10), shard_count=shards, max_docs=12)
        assert Counter(row["source_id"] for row in _docs(result)) == {"irs990_filings": 10, "irs990_officers": 2}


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
