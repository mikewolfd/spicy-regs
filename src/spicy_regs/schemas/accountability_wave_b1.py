"""Wave B-1 output columns, row identities and local Open Data Contract Standard (ODCS) declarations."""

from __future__ import annotations

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from spicy_regs import odcs_contracts as odcs
from spicy_regs.native_types import described_schema
from spicy_regs.transforms.build_geo_crosswalks import _REFSPEC_DEFINITIONS

FAMILY = "accountability-wave-b1"
CONTRACT = FAMILY + ".odcs.json"

# Use the same digest-checked definitions as the repo's geographic crosswalks.
# These are identifiers on observations. Entity-level multiplicity does not apply.
JOIN_DEFINITIONS = {
    "state_abbr": _REFSPEC_DEFINITIONS["state-abbr"],
    "state_fips": _REFSPEC_DEFINITIONS["state-fips"],
    "county_fips": _REFSPEC_DEFINITIONS["county-fips-2022"],
    "ipeds_unitid": _REFSPEC_DEFINITIONS["ipeds-unitid"],
    "opeid": _REFSPEC_DEFINITIONS["opeid"],
}

# Only these filtered columns enter Parquet. The criminal NAME field is never a party key.
FJC_FIELDS = {
    "PLT": "plaintiff_name",
    "DEF": "defendant_name",
    "APPELLAN": "appellant_name",
    "APPELLEE": "appellee_name",
    "DOCKET": "docket",
    "CIRCUIT": "circuit",
    "DISTRICT": "district",
    "OFFICE": "office",
    "ORIGIN": "origin",
    "NOS": "nature_of_suit",
    "JURIS": "jurisdiction",
    "FILEJUDG": "filing_judge_code",
    "FILEMAG": "filing_magistrate_code",
    "TERMJUDG": "termination_judge_code",
    "TERMMAG": "termination_magistrate_code",
    "FJUDGE": "filing_judge_code",
    "TJUDGE": "termination_judge_code",
    "DJUDGE": "district_judge_code",
    "JDGCODE1": "judge_code_1",
    "JDGCODE2": "judge_code_2",
    "JDGCODE3": "judge_code_3",
    "DCIRC": "lower_circuit",
    "DDIST": "lower_district",
    "DOFFICE": "lower_office",
    "STATUSCD": "status_code",
    "DISP": "disposition",
    "JUDGMENT": "judgment",
    "OUTCOME": "outcome",
    "TAPEYEAR": "tape_year",
    "FISCALYR": "fiscal_year",
    "PROCCD": "proceeding_code",
    "APPTYPE": "appeal_type",
    **{f"DISP{i}": f"disposition_{i}" for i in range(1, 6)},
    "FILEDATE": "filing_date",
    "TERMDATE": "termination_date",
    "PROCDATE": "proceeding_date",
    "DISPDATE": "disposition_date",
    "SENTDATE": "sentencing_date",
    "DKTDATE": "docket_date",
    "APPDATE": "appeal_date",
    "HEARDATE": "hearing_date",
    "JUDGDATE": "judgment_date",
    "DDKTDATE": "lower_docket_date",
    "TRANSDAT": "transfer_date",
    "TRANSDATE": "transfer_date",
    "TRIBEGAN": "trial_start_date",
    "TRIALEND": "trial_end_date",
}

# All 161 SOI measures in the 2022 all-states file. Keep the publisher's units and field codes.
IRS_MEASURES = """
n1 mars1 mars2 mars4 elf cprep prep dir_dep vrtcrind n2 total_vita vita tce vita_eic rac elderly
a00100 n02650 a02650 n00200 a00200 n00300 a00300 n00400 a00400 n00600 a00600 n00650 a00650 n00700 a00700
n00900 a00900 n01000 a01000 n01400 a01400 n01700 a01700 schf n02300 a02300 n02500 a02500 n26270 a26270
n25870 a25870 n02900 a02900 n03220 a03220 n03300 a03300 n03270 a03270 n03150 a03150 n03210 a03210 n04450
a04450 n04100 a04100 n04200 a04200 n04470 a04470 a00101 n17000 a17000 n18425 a18425 n18450 a18450 n18500
a18500 n18800 a18800 n18460 a18460 n18300 a18300 n19300 a19300 n19500 a19500 n19530 a19530 n19570 a19570
n19700 a19700 n20950 a20950 n04475 a04475 n04800 a04800 n05800 a05800 n09600 a09600 n05780 a05780 n07100
a07100 n07300 a07300 n07180 a07180 n07230 a07230 n07240 a07240 n07225 a07225 n07260 a07260 n09400 a09400
n85770 a85770 n85775 a85775 n10600 a10600 n59660 a59660 n59661 a59661 n59662 a59662 n59663 a59663 n59664
a59664 n59720 a59720 n11070 a11070 n10960 a10960 n11560 a11560 n06500 a06500 n10300 a10300 n85530 a85530
n85300 a85300 n11901 a11901 n11900 a11900 n11902 a11902 n12000 a12000
""".split()


def _schema(names: str, *typed: tuple[str, pa.DataType]) -> pa.Schema:
    return pa.schema(
        [
            pa.field("source_sha256", pa.string(), nullable=False),
            pa.field("source_url", pa.string(), nullable=False),
            pa.field("source_member", pa.string(), nullable=False),
            pa.field("record_number", pa.int64(), nullable=False),
            pa.field("tier", pa.string(), nullable=False),
            *(pa.field(name, pa.string(), nullable=name != "source_sheet") for name in names.split()),
            *typed,
        ]
    )


SCHEMAS = {
    "house_cpf_earmarks": _schema(
        "source_sheet kind member party district_raw state_abbr cd_code agency_name recipient_name "
        "project location subcommittee bill account withheld_fields",
        ("fiscal_year", pa.int32()),
        ("amount", pa.decimal128(24, 2)),
    ),
    "openfema_disasters": _schema(
        "disaster_number state_raw state_abbr state_fips_raw county_code_raw county_fips "
        "declaration_date incident_type designated_area withheld_fields"
    ),
    "openfema_public_assistance": _schema(
        "disaster_number applicant_id state_raw state_abbr state_fips_raw county_code_raw county_fips "
        "pw_number project_status",
        ("project_amount", pa.float64()),
        ("federal_share_obligated", pa.float64()),
        ("total_obligated", pa.float64()),
    ),
    "openfema_mission_assignments": _schema(
        "disaster_number ma_id agency_id state_raw state_abbr ma_amend_number date_obligated agency_name withheld_fields",
        ("obligation_amount", pa.float64()),
    ),
    "census_gov_units": _schema(
        "source_sheet census_id_pid6 census_id_gidid unit_name state_raw state_abbr state_fips_raw county_code_raw "
        "county_fips is_active county_area_name unit_type fips_place population population_year function_name "
        "enrollment enrollment_year school_level_description withheld_fields"
    ),
    "college_scorecard_institutions": _schema(
        "unitid_raw ipeds_unitid opeid_raw opeid institution_name state_raw state_abbr zip_raw zip5 city st_fips "
        "control ugds costt4_a "
        "costt4_p tuitionfee_in tuitionfee_out npt4_pub npt4_priv debt_mdn grad_debt_mdn md_earn_wne_p10 withheld_fields"
    ),
    "irs_soi_zip_agi": _schema(
        "state_fips state_abbr zip_raw zip5 agi_stub",
        ("tax_year", pa.int32()),
        *((name, pa.decimal128(22, 4)) for name in IRS_MEASURES),
    ),
    "fjc_idb_cases": _schema("case_type " + " ".join(dict.fromkeys(FJC_FIELDS.values()))),
}

_GRAIN = {
    "house_cpf_earmarks": "One FY 2027 request or House bill award. Use kind to distinguish the two.",
    "openfema_disasters": "One designated area per declaration row. Disaster numbers repeat across areas.",
    "openfema_public_assistance": "One funded project detail as reported by FEMA.",
    "openfema_mission_assignments": "One assignment or amendment. Some assignments lack a disaster number.",
    "census_gov_units": "One 2022 government unit worksheet row, including inactive units.",
    "college_scorecard_institutions": "One institution record. NULL and PrivacySuppressed remain literal source values.",
    "irs_soi_zip_agi": "One 2022 ZIP or summary code and adjusted gross income bracket in original IRS units.",
    "fjc_idb_cases": "One filtered civil, criminal or appellate record. Multiple records may describe a case.",
}
_DESCRIPTIONS = {
    "source_sha256": "SHA-256 of the complete original file, including any archive wrapper.",
    "record_number": "One-based logical row within the member or sheet. Headers count as row one where present.",
    "state_abbr": "RefSpec state-abbr. Pair with cd_code for a House district.",
    "cd_code": "Two-digit district within a state, as reported for this funding cycle.",
    "county_fips": "Five-character RefSpec county-fips-2022 join candidate for eavs-clc. Check geographic vintage.",
    "zip5": "Five-digit postal ZIP. Excludes summary codes and does not identify a Census ZIP Code Tabulation Area.",
    "ipeds_unitid": "Institution identifier for the spicyentities ipeds_unitid namespace.",
    "agency_name": "Source label for agency matching against RefSpec. No identity inferred.",
    "recipient_name": "Source recipient label for spicyentities matching. No identity inferred.",
    "withheld_fields": "Source field names withheld by the reader, in reader order.",
    "docket": "Regex-filtered court docket identifier (`[INDIVIDUAL_REDACTED]` if flagged by the PII filter).",
    "n1": "Number of returns.",
    "a00100": "Adjusted gross income in thousands of dollars.",
}


def write_contract(directory: Path) -> None:
    """Verify all staged footers and emit a draft beside the files without enrolling a publication family."""
    metadata = {}
    footers = {}
    for name, schema in SCHEMAS.items():
        footers[name] = pq.read_schema(directory / f"{name}.parquet")
        if not schema.equals(footers[name]):
            raise ValueError(f"Unexpected Wave B-1 Parquet schema for {name}")
        metadata[name] = {
            "summary": _GRAIN[name],
            "identity_columns": [
                "source_sha256",
                "source_member",
                *(["source_sheet"] if "source_sheet" in schema.names else []),
                "record_number",
            ],
            "columns": [
                {"column_name": col, "column_type": kind, "description": _DESCRIPTIONS.get(col)}
                for col, kind in described_schema(schema)
            ],
        }
    contract = odcs.build_family_contract(FAMILY, list(SCHEMAS), metadata, verified_parquet_schemas=footers)
    contract["status"] = "draft"
    contract["description"]["usage"] = "Local analysis only. Archive classification does not authorize publication."
    for table in contract["schema"]:
        for prop in table["properties"]:
            if definition := JOIN_DEFINITIONS.get(prop["name"]):
                prop["logicalTypeOptions"] = definition["logicalTypeOptions"]
                prop["authoritativeDefinitions"] = definition["authoritativeDefinitions"]
                props = prop.setdefault("customProperties", [])
                props.extend(item for item in definition["customProperties"] if item["vendor"] == "ddk")
                props.append({"vendor": "ddk", "property": "conceptDescription", "value": definition["description"]})
    if errors := odcs.validate_odcs_v320_contract(contract):
        raise ValueError(errors)
    (directory / CONTRACT).write_bytes(odcs.canonical_json_bytes(contract))
