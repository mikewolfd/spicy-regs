"""The labor tables publish closed column lists. Source-only fields cannot enter Parquet."""

import pyarrow as pa

from spicy_regs.dol_tables import FAMILY_TABLES

_COMMON = ("row_key", "source_sha256", "source_row")
_COUNTS = frozenset(
    """
    first_fiscal_year max_nonfamily_employees camp_lookback_months year hospitalized amputation
    annual_average_employees total_hours_worked total_deaths total_dafw_cases total_djtr_cases total_other_cases
    worksite_count_per_case worksite_number fiscal_year nbr_workers_certified nbr_workers_requested year_covered
    members member_count eligible_voters votes_against votes_for total_ballots_counted source_row
""".split()
)
_FLAGS = frozenset(
    """
    federal_sir_covered small_farm_rider_possible suppressed annual_appropriations permanent recent_18m_lag_caution
    certified h2a_labor_contractor lead_observed
""".split()
)
_DOLLARS = frozenset(
    """
    initial_penalty current_penalty back_wages_agreed_to_pay cmp_assd flsa_cl_cmp_assd_amt
    amount total_receipts total_disbursements total_assets total_liabilities
""".split()
)


def _type(name):
    if name in _COUNTS or name.endswith("_cnt"):
        return pa.int64()
    if name in _FLAGS:
        return pa.bool_()
    if name in _DOLLARS:
        return pa.decimal128(20, 2)
    return pa.string()


def _schema(names):
    return pa.schema(
        [
            pa.field(name, _type(name), nullable=name not in {"row_key", "source_sha256"})
            for name in (*_COMMON, *names.split())
        ]
    )


_SITE = """program fiscal_year case_number worksite_state worksite_county county_fips
           worksite_count_per_case allocation_basis"""
_CASE = _schema(
    _SITE
    + """ case_status visa_class certified nbr_workers_certified nbr_workers_requested
    employer_name naics_code soc_code basic_rate_of_pay basic_unit_of_pay h2a_labor_contractor"""
)
_INJURY = "incident_key year state naics_code nature_code part_code event_code suppressed "
_FILING = "file_number report_id form state received_date "
_DOCKET = (
    "case_number lead_case_number case_type date_filed date_closed case_stage employer_name union_name state naics_code"
)
SCHEMAS = {
    "dol_osha_inspections": _schema("""activity_nr reporting_id state_flag estab_name state naics_code
        open_date close_case_date federal_sir_covered small_farm_rider_possible"""),
    "dol_osha_violations": _schema("""activity_nr citation_id delete_flag standard viol_type issuance_date
        initial_penalty current_penalty contest_date contest_status abatement_status final_order_date"""),
    "dol_osha_sir": _schema(_INJURY + "federal_sir_covered hospitalized amputation"),
    "dol_osha_ita_cases": _schema(_INJURY + "size incident_outcome type_of_incident"),
    "dol_osha_ita_300a": _schema("""record_id year state naics_code establishment_id establishment_name
        annual_average_employees total_hours_worked total_deaths total_dafw_cases total_djtr_cases total_other_cases suppressed"""),
    "dol_osha_state_plans": _schema("state plan_type federal_sir_covered source_url"),
    "dol_osha_farm_rider": _schema(
        "first_fiscal_year max_nonfamily_employees camp_lookback_months annual_appropriations source_url"
    ),
    "dol_whd_enforcement": _schema("""case_id legal_name trade_nm state naics_code findings_start_date
        findings_end_date findings_start_date_raw findings_end_date_raw findings_date_anomaly
        as_of recent_18m_lag_caution ee_violtd_cnt back_wages_agreed_to_pay cmp_assd
        case_violtn_cnt flsa_cl_cmp_assd_amt flsa_cl_minor_cnt flsa_violtn_cnt flsa_cl_violtn_cnt
        h2a_violtn_cnt h2b_violtn_cnt mspa_violtn_cnt dbra_violtn_cnt sca_violtn_cnt fmla_violtn_cnt"""),
    "dol_whd_debarments": _schema("program registry_status employer_name state start_date end_date permanent uei"),
    "dol_legal_status_overlay": _schema("""instrument_id agency instrument_type legal_status
        court_or_authority_citation scope effective_as_of recorded_at source_url"""),
    **{f"dol_oflc_{program}": _CASE for program in ("h2a", "h2b", "lca", "perm")},
    "dol_oflc_worksites": _schema(_SITE + " worksite_number"),
    "dol_olms_persuaders": _schema(
        _FILING
        + """employer_name consultant_name amount total_receipts
        total_disbursements agreement_date"""
    ),
    "dol_olms_union_financials": _schema(
        _FILING
        + """union_name year_covered members total_receipts
        total_disbursements total_assets total_liabilities"""
    ),
    "nlrb_case_members": _schema(_DOCKET),
    "nlrb_cases": _schema(_DOCKET + " member_count lead_observed"),
    "nlrb_elections": _schema("""case_number lead_case_number unit_id tally_type tally_date eligible_voters
        votes_against votes_for total_ballots_counted union_name employer_name"""),
    "nlrb_gc_memos": _schema("memo_number memo_date memo_status rescinded_on rescinded_by"),
}


def schemas_for(family):
    return {name: SCHEMAS[name] for name in FAMILY_TABLES[family]}
