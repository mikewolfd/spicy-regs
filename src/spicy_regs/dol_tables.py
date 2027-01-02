"""Labor catalog names and identifiers shared by offline and lightweight consumers."""

FAMILY_TABLES = {
    "dol-osha-safety": (
        "dol_osha_farm_rider",
        "dol_osha_inspections",
        "dol_osha_ita_300a",
        "dol_osha_ita_cases",
        "dol_osha_sir",
        "dol_osha_state_plans",
        "dol_osha_violations",
    ),
    "dol-whd-enforcement": ("dol_legal_status_overlay", "dol_whd_debarments", "dol_whd_enforcement"),
    "dol-oflc-labor": ("dol_oflc_h2a", "dol_oflc_h2b", "dol_oflc_lca", "dol_oflc_perm", "dol_oflc_worksites"),
    "dol-olms-nlrb": (
        "dol_olms_persuaders",
        "dol_olms_union_financials",
        "nlrb_case_members",
        "nlrb_cases",
        "nlrb_elections",
        "nlrb_gc_memos",
    ),
}
TABLES = tuple(table for tables in FAMILY_TABLES.values() for table in tables)
TABLE_FAMILY = {table: family for family, tables in FAMILY_TABLES.items() for table in tables}
# Mirror the RefSpec property definitions without importing a wheel in the MCP image.
SCHEMES = {
    "osha-activity-nr": (r"^[1-9][0-9]{0,8}$", "OSHA inspection activity number."),
    "whd-case-id": (r"^(?:0|[1-9][0-9]*)$", "Wage and Hour Division investigation number."),
    "oflc-case-number": (
        r"^(?:(?:H-[34]00|I-20[0-3]|G-10[01])-[0-9]{5}-[0-9]{6}|[AC]-[0-9]{5}-[0-9]{5})$",
        "Office of Foreign Labor Certification application number.",
    ),
    "nlrb-case-number": (
        r"^[0-9]{2}-(?:CA|CB|CC|CD|CE|CG|CP|RC|RD|RM|UC|UD|AC|WH)-[0-9]{6}$",
        "National Labor Relations Board docket number.",
    ),
    "olms-file-number": (r"^(?:[CE]-[0-9]{5}|[0-9]{3}-[0-9]{3})$", "OLMS filer number, shared across reports."),
}
IDENTIFIERS = {
    ("dol_osha_inspections", "activity_nr"): "osha-activity-nr",
    ("dol_osha_violations", "activity_nr"): "osha-activity-nr",
    ("dol_whd_enforcement", "case_id"): "whd-case-id",
    **{(t, "case_number"): "oflc-case-number" for t in FAMILY_TABLES["dol-oflc-labor"]},
    **{(t, "file_number"): "olms-file-number" for t in ("dol_olms_persuaders", "dol_olms_union_financials")},
    **{
        (t, c): "nlrb-case-number"
        for t in ("nlrb_case_members", "nlrb_cases", "nlrb_elections")
        for c in ("case_number", "lead_case_number")
    },
}
