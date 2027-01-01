"""USDA local publication families and their natural keys, shared by catalog consumers."""

FAMILY_TABLES = {
    "usda-ams-markets": (
        "usda_ams_cr4",
        "usda_ams_lmr",
        "usda_ams_market_news",
        "usda_ers_meat_spreads",
    ),
    "usda-fas-trade": (
        "usda_fas_esr",
        "usda_fas_gats",
        "usda_fas_psd",
    ),
    "usda-fsa-programs": (
        "usda_cbo_farm_baseline",
        "usda_fsa_578",
        "usda_fsa_arc_plc",
        "usda_fsa_crp",
        "usda_fsa_crp_cap",
        "usda_fsa_payments",
    ),
    "usda-nrcs-conservation": (
        "usda_nrcs_backlog",
        "usda_nrcs_practices",
    ),
    "usda-rd-infrastructure": (
        "usda_rd_community_facilities",
        "usda_rd_reconnect_pfsa",
        "usda_rus_electric_awards",
        "usda_rus_service_areas",
    ),
}

TABLES = tuple(t for names in FAMILY_TABLES.values() for t in names)

IDENTITY = {
    "usda_ams_cr4": ("year", "species", "market"),
    "usda_ams_lmr": ("slug", "report_date", "section", "row_id"),
    "usda_ams_market_news": ("slug_id", "report_date", "section", "row_id"),
    "usda_cbo_farm_baseline": ("baseline_date", "program", "fiscal_year"),
    "usda_ers_meat_spreads": ("year", "period_number", "data_item", "unit"),
    "usda_fas_esr": ("commodity_code", "country_code", "market_year", "week_ending", "unit"),
    "usda_fas_gats": ("year", "month", "partner_code", "trade_flow", "classification", "commodity_code", "unit"),
    "usda_fas_psd": (
        "commodity_code",
        "country_code",
        "market_year",
        "calendar_year",
        "month",
        "attribute_id",
        "unit_id",
    ),
    "usda_fsa_578": ("county_fips", "program_year", "crop", "crop_type", "intended_use", "irrigation"),
    "usda_fsa_arc_plc": (
        "county_fips",
        "program_year",
        "fsa_program_code",
        "crop",
        "sub_county",
        "yield_designation",
        "unit",
    ),
    "usda_fsa_crp": ("county_fips", "program_year", "expiration_year"),
    "usda_fsa_crp_cap": ("county_fips", "program_year"),
    "usda_fsa_payments": ("county_fips", "program_year", "fsa_program_code", "payment_category"),
    "usda_nrcs_backlog": ("state_fips", "county_fips", "fiscal_year", "program", "funding_source"),
    "usda_nrcs_practices": ("county_fips", "fiscal_year", "program", "practice_code", "funding_source", "unit"),
    "usda_rd_community_facilities": ("award_id", "transaction_id"),
    "usda_rd_reconnect_pfsa": ("county_fips", "pfsa_id", "tract_geoid", "geo_vintage"),
    "usda_rus_electric_awards": ("award_id", "transaction_id"),
    "usda_rus_service_areas": ("borrower_id", "eia_utility_id", "county_fips", "geo_vintage"),
}
