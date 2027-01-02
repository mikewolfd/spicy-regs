"""EPA family membership and observation grain, safe to import in the query service."""

FAMILIES: dict[str, tuple[str, ...]] = {
    "epa-echo-water": (
        "epa_frs_crosswalk",
        "epa_frs",
        "epa_echo_facilities",
        "epa_echo_cafo_permits",
        "epa_echo_cases",
        "epa_sems_sites",
    ),
    "epa-sdwis-pfas": (
        "epa_sdwis_systems",
        "epa_sdwis_violations",
        "epa_ucmr5_results",
    ),
    "epa-rfs-fifra": (
        "epa_rfs_generation",
        "epa_rfs_origins",
        "epa_rfs_retirement",
        "epa_rfs_sre",
        "epa_fifra_ppls",
        "epa_fifra_products",
        "epa_fifra_blt",
        "epa_tsca_cdr",
    ),
    "epa-air-ghgrp": (
        "epa_ghgrp_facilities",
        "epa_campd_emissions",
        "epa_aqs_design_values",
    ),
}
DERIVED = frozenset({"epa_frs", "epa_fifra_products"})
SOURCES = {family: tuple(t for t in tables if t not in DERIVED) for family, tables in FAMILIES.items()}
TABLES = tuple(table for tables in FAMILIES.values() for table in tables)
IDENTITY = {
    "epa_frs_crosswalk": (
        "registry_id",
        "pgm_sys_acronym",
        "pgm_sys_id",
    ),
    "epa_frs": (
        "pgm_sys_acronym",
        "pgm_sys_id",
    ),
    "epa_echo_facilities": (
        "npdes_id",
        "interest_id",
    ),
    "epa_echo_cafo_permits": ("npdes_id",),
    "epa_echo_cases": ("activity_id",),
    "epa_sems_sites": (
        "source_sha256",
        "record_grain",
        "epa_id",
        "operable_unit",
        "contaminant",
        "cas_number_raw",
    ),
    "epa_sdwis_systems": (
        "pwsid",
        "submission_quarter",
    ),
    "epa_sdwis_violations": (
        "pwsid",
        "submission_quarter",
        "violation_id",
        "enforcement_id",
    ),
    "epa_ucmr5_results": (
        "pwsid",
        "facility_id",
        "sample_point_id",
        "sample_id",
        "collection_date",
        "contaminant",
        "method_id",
    ),
    "epa_rfs_generation": (
        "rin_year",
        "production_month",
        "d_code",
        "feedstock",
        "origin",
    ),
    "epa_rfs_origins": (
        "rin_year",
        "d_code",
    ),
    "epa_rfs_retirement": (
        "rin_year",
        "d_code",
        "retire_reason_code",
        "retirement_month",
    ),
    "epa_rfs_sre": ("compliance_year",),
    "epa_fifra_ppls": ("epa_reg_no",),
    "epa_fifra_products": ("base_epa_reg_no",),
    "epa_fifra_blt": (
        "limitation_id",
        "pula_id",
        "epa_reg_no",
        "county_fips",
    ),
    "epa_tsca_cdr": (
        "source_sha256",
        "source_row",
        "reporting_year",
    ),
    "epa_ghgrp_facilities": (
        "ghgrp_id",
        "reporting_year",
        "subpart",
        "gas_code",
    ),
    "epa_campd_emissions": (
        "orispl",
        "period",
        "unit_id",
        "program",
    ),
    "epa_aqs_design_values": (
        "aqs_id",
        "pollutant",
        "standard",
        "end_year",
        "exceptional_event_flag",
    ),
}

# The query service ships without source readers. Tests compare these patterns
# with both SpicyDocs and RefSpec.
PATTERNS = {
    "epa-frs-registry-id": r"^[0-9]{12}$",
    "epa-npdes-id": r"^(?:[A-Z]{2}|0[1-9]|10)[A-Z0-9]{7}$",
    "epa-pwsid": r"^[A-Z]{2}[A-Z0-9]{7}$",
    "epa-orispl": r"^[1-9][0-9]{0,5}$",
    "epa-fifra-reg-no": r"^[1-9][0-9]{0,5}-[1-9][0-9]{0,4}(?:-[1-9][0-9]{0,4})?$",
    "epa-ghgrp-id": r"^[0-9]{7}$",
    "epa-sems-site-id": r"^[A-Z]{2}[A-Z0-9]{10}$",
}

# Only canonical columns receive these patterns. Raw PWSID can have a numeric region prefix.
SCHEMES = {
    "registry_id": "epa-frs-registry-id",
    "npdes_id": "epa-npdes-id",
    "state_pwsid": "epa-pwsid",
    "orispl": "epa-orispl",
    "epa_reg_no": "epa-fifra-reg-no",
    "base_epa_reg_no": "epa-fifra-reg-no",
    "ghgrp_id": "epa-ghgrp-id",
    "epa_id": "epa-sems-site-id",
}

GUIDANCE = {
    "epa_frs_crosswalk": {
        "usage": "Each row links an EPA registry number with a program and its identifier.",
        "limitations": "Check both program fields and the observation period. EPA can merge or split facilities.",
    },
    "epa_frs": {
        "usage": "Look up a registry number using a program acronym and its identifier.",
        "limitations": "Ambiguous links retain the number of candidate facilities and leave the registry number empty.",
    },
    "epa_echo_facilities": {
        "usage": "Find facility interests that EPA associates with discharge permits.",
        "limitations": "A permit can have multiple interests. A location alone cannot establish who owns a facility.",
    },
    "epa_echo_cafo_permits": {
        "usage": "Find permits with an explicit concentrated animal feeding operation component.",
        "limitations": (
            "Coverage varies across jurisdictions. These records cannot establish "
            "the number of unpermitted operations or current compliance. NAICS 112 live-animal agriculture "
            "falls outside routine TRI reporting under EPCRA § 313 (40 CFR § 372.23). "
            "Missing reports cannot establish zero releases."
        ),
    },
    "epa_echo_cases": {
        "usage": "Compare EPA enforcement activities, case numbers, outcomes and assessed penalties.",
        "limitations": "An assessment does not establish payment. A case can include several activities.",
    },
    "epa_sems_sites": {
        "usage": "Find Superfund site identifiers, National Priorities List status, hazard scores and reported contaminants.",
        "limitations": "Report coverage differs. Count distinct site identifiers across cleanup units and contaminants.",
    },
    "epa_sdwis_systems": {
        "usage": "Inspect system type, reported population and water purchasing indicators by inventory quarter.",
        "limitations": "Supplier and consecutive populations overlap. System identifiers do not establish county boundaries.",
    },
    "epa_sdwis_violations": {
        "usage": "Separate health-based violations from monitoring and reporting failures in EPA drinking water records.",
        "limitations": (
            "Enforcement actions repeat violations. Count distinct system and violation pairs within one quarter. "
            "Filter noncompliance_date_anomaly = 'ok' before computing violation durations (ongoing periods use '--->' and inverted ranges mark upstream start > end)."
        ),
    },
    "epa_ucmr5_results": {
        "usage": "Compare PFAS and lithium measurements with the laboratory reporting limit at each sampling point.",
        "limitations": "Censored samples retain the limit. The 2024 rule reference alone cannot establish a violation. Check subsequent litigation and rulemaking.",
    },
    "epa_rfs_generation": {
        "usage": "Compare Renewable Identification Numbers generated by production month and fuel code.",
        "limitations": "Select a single release and reporting level. Feedstock units can differ between materials.",
    },
    "epa_rfs_origins": {
        "usage": "Compare domestic generation, importer credits and foreign generation by vintage and fuel code.",
        "limitations": "Annual totals overlap the monthly series. Generation location does not identify crop origin.",
    },
    "epa_rfs_retirement": {
        "usage": "Compare retired credits by vintage, fuel code and reason.",
        "limitations": "The monthly snapshot date does not identify the retirement month.",
    },
    "epa_rfs_sre": {
        "usage": "Track petitions and reported decisions by compliance year and compare with national cropland context.",
        "limitations": "Reconsidered petitions can change status. A national total cannot identify local effects.",
    },
    "epa_fifra_ppls": {
        "usage": "Trace a primary or distributor registration to the company and product number on the primary registration.",
        "limitations": "A distributor record can have a different status from its primary registration.",
    },
    "epa_fifra_products": {
        "usage": "Count each observed company and product pair once across distributor labels.",
        "limitations": "A distributor label alone does not confirm the status of the primary registration.",
    },
    "epa_fifra_blt": {
        "usage": "Find pesticide registrations associated with use limitation areas in Bulletins Live! Two.",
        "limitations": "County context requires an explicit spatial intersection. Consult the bulletin for the application location and month.",
    },
    "epa_tsca_cdr": {
        "usage": "Inspect site production volume and confidential business information markers by chemical and year.",
        "limitations": "Masked identifiers can repeat. The ordinal only identifies a row within its source file.",
    },
    "epa_ghgrp_facilities": {
        "usage": "Compare native metric tons for each gas, reporting subpart and year separately from carbon dioxide equivalents.",
        "limitations": "Separate suppliers from emitters. Warming potential revisions and reporting thresholds affect comparisons.",
    },
    "epa_campd_emissions": {
        "usage": "Inspect power plant or unit emissions by reporting period and air program.",
        "limitations": "Separate hourly mercury records and annual totals. Check mass units before comparing programs.",
    },
    "epa_aqs_design_values": {
        "usage": "Compare three-year monitor design values for fine particles, ozone, nitrogen dioxide and sulfur dioxide.",
        "limitations": "Use the stated standard, validity and exceptional event treatment. Treatment alone cannot attribute pollution to wildfire.",
    },
}
