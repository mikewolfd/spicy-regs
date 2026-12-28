"""Build tabular offline HUD-USPS and Census 119th CD geo-crosswalks (< 5 MB family).

Pure tabular Parquet ONLY (no DuckDB spatial extension). Reuses verified local
HUD USPS ZIP crosswalks (2026Q3) and Census 2020 Relationship Files (119th
Congressional Districts to 2022+ counties, including Connecticut's 9 Planning
Regions bridged from 169 towns).

All geographic identifiers conform strictly to RefSpec's pinned Census TIGER/Line
GEOID grammar (``census-county-geoid.json`` and ``definitions-bundle.v1.json``):
- ``zip5`` / ``zip3``: zero-padded ASCII text, never integer-coerced or conflated
  with Census ZCTAs.
- ``district_geoid`` (``cd-119``): 4-character ``STATE + CD`` preserving ``00``
  at-large states, normalizing HUD delegate aliases (``1100``/``6600``/``7200``/
  ``7800``) to Census ``98`` delegate codes (``1198``/``6698``/``7298``/``7898``),
  preserving ``ZZ`` water-only areas, and flagging HUD unassigned/non-represented
  codes (``0012``/``0045``/``0048``/``6800``) while retaining raw rows verbatim so
  per-ZIP ``tot_ratio`` always sums to ``1.0 +/- 0.001``.
- ``county_geoid`` (``county-fips-2022``): 5-digit zero-padded Census 2022+ county
  or Connecticut Planning Region (``09110``-``09190``), rejecting legacy CT county
  codes (``09001``-``09015``), retired pre-2020 county FIPS, and sentinel values;
  HUD Pacific placeholders (``00060``/``00064``/``00068``/``00070``) remain verbatim
  in ``source_county_geoid`` with ``county_geoid = NULL`` and explicit ``geoid_status``.
"""

from __future__ import annotations

import hashlib
import json
import math
import re
from collections import defaultdict
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from spicy_regs.transforms.parquet_rows import write_rows

FAMILY = "geo-crosswalks"
ZIP_CD119_TABLE = "geo_zip_cd119"
ZIP_DISTRICTS_TABLE = "geo_zip_congressional_districts"
ZIP_COUNTY_TABLE = "geo_zip_county"
ZIP_CBSA_TABLE = "geo_zip_cbsa"
CD119_COUNTY_TABLE = "geo_cd119_county"
CT_TOWN_BRIDGE_TABLE = "geo_cd119_ct_town_bridge"

TABLES: tuple[str, ...] = (
    ZIP_CD119_TABLE,
    ZIP_DISTRICTS_TABLE,
    ZIP_COUNTY_TABLE,
    ZIP_CBSA_TABLE,
    CD119_COUNTY_TABLE,
    CT_TOWN_BRIDGE_TABLE,
)

#: Congresses whose district lines ``geo_zip_congressional_districts`` holds. To add one, prepare its block
#: file with ``pipelines.geo_census_blocks`` and append its number here; earlier Congresses keep their rows.
CONGRESSES: tuple[int, ...] = (119, 120)


def census_blocks_input(congress: int) -> str:
    """Name of the input that gives each 2020 Census block's district in one Congress."""
    return f"census_tract_zcta_cd{congress}"


#: Inputs of the ZIP-to-district tables that are not published as tables of their own.
ZIP_TRACT_INPUT = "hud_zip_tract"
CENSUS_BLOCKS_INPUTS: dict[int, str] = {congress: census_blocks_input(congress) for congress in CONGRESSES}
INPUTS: tuple[str, ...] = (
    *(name for name in TABLES if name != ZIP_DISTRICTS_TABLE), ZIP_TRACT_INPUT, *CENSUS_BLOCKS_INPUTS.values()
)

#: Hard published size ceiling for the core tabular geo-crosswalks family (8 MiB; each Congress adds about 1 MiB).
MAX_FAMILY_BYTES = 8 * 1024 * 1024
#: Required split-ZIP and area-share conservation tolerance (ss-5s7x acceptance criterion).
RATIO_SUM_TOLERANCE = 0.001

_REFSPEC_DIR = Path(__file__).resolve().parents[1] / "reference" / "refspec"
GEOID_REFERENCE = json.loads((_REFSPEC_DIR / "census-county-geoid.json").read_text(encoding="utf-8"))
if GEOID_REFERENCE["row"]["structure"] != "STATE+COUNTY" or GEOID_REFERENCE["row"]["number_of_digits"] != "2+3=5":
    raise ValueError("Reviewed Census county GEOID composition changed")
GEOGRAPHY_AUTHORITY = str(GEOID_REFERENCE["authority_resource_id"])

_REFSPEC_BUNDLE_PATH = _REFSPEC_DIR / "definitions-bundle.v1.json"
_REFSPEC_BUNDLE_SHA256 = "cce56c00320e86a4ba9325e2aa143a3315c3ed9547aaadaf880ff1d6e0c67e39"
_bundle_bytes = _REFSPEC_BUNDLE_PATH.read_bytes()
if hashlib.sha256(_bundle_bytes).hexdigest() != _REFSPEC_BUNDLE_SHA256:
    raise ValueError("RefSpec definitions-bundle.v1.json digest mismatch")
_REFSPEC_DEFINITIONS = json.loads(_bundle_bytes)["definitions"]

_ZIP5_RE = re.compile(r"^[0-9]{5}\Z")
_ZIP3_RE = re.compile(r"^[0-9]{3}\Z")
_CBSA_RE = re.compile(r"^[0-9]{5}\Z")
_TRACT_RE = re.compile(r"^[0-9]{11}\Z")
_STATE_ABBR_RE = re.compile(_REFSPEC_DEFINITIONS["state-abbr"]["logicalTypeOptions"]["pattern"] + r"\Z")
_STATE_FIPS_RE = re.compile(_REFSPEC_DEFINITIONS["state-fips"]["logicalTypeOptions"]["pattern"] + r"\Z")
_COUNTY_2022_RE = re.compile(_REFSPEC_DEFINITIONS["county-fips-2022"]["logicalTypeOptions"]["pattern"] + r"\Z")
_COUNTY_2020_RE = re.compile(_REFSPEC_DEFINITIONS["county-fips-2020"]["logicalTypeOptions"]["pattern"] + r"\Z")
_CD119_RE = re.compile(_REFSPEC_DEFINITIONS["cd-119"]["logicalTypeOptions"]["pattern"] + r"\Z")
_CT_TOWN_RE = re.compile(_REFSPEC_DEFINITIONS["ct-town-fips"]["logicalTypeOptions"]["pattern"] + r"\Z")

#: Recognized 63 RefSpec StateAbbrKey values (50 states + DC + 5 territories + 3 FAS + UM + 3 military).
VALID_STATE_ABBRS: frozenset[str] = frozenset(
    {
        "AL", "AK", "AZ", "AR", "CA", "CO", "CT", "DE", "DC", "FL", "GA", "HI", "ID", "IL", "IN", "IA", "KS",
        "KY", "LA", "ME", "MD", "MA", "MI", "MN", "MS", "MO", "MT", "NE", "NV", "NH", "NJ", "NM", "NY", "NC",
        "ND", "OH", "OK", "OR", "PA", "RI", "SC", "SD", "TN", "TX", "UT", "VT", "VA", "WA", "WV", "WI", "WY",
        "AS", "GU", "MP", "PR", "VI", "FM", "MH", "PW", "UM", "AA", "AE", "AP",
    }
)

#: Active 60 Census/ANSI INCITS 38 state, DC, territory, and outlying-area FIPS codes (RefSpec StateFipsKey).
VALID_STATE_FIPS: frozenset[str] = frozenset(
    {
        "01", "02", "04", "05", "06", "08", "09", "10", "11", "12", "13", "15", "16", "17", "18", "19", "20",
        "21", "22", "23", "24", "25", "26", "27", "28", "29", "30", "31", "32", "33", "34", "35", "36", "37",
        "38", "39", "40", "41", "42", "44", "45", "46", "47", "48", "49", "50", "51", "53", "54", "55", "56",
        "60", "64", "66", "68", "69", "70", "72", "74", "78",
    }
)

#: 50 voting states (used to validate voting CD prefixes).
VOTING_STATE_FIPS: frozenset[str] = frozenset(
    code for code in VALID_STATE_FIPS if int(code) <= 56 and code != "11"
)

#: Non-voting DC and U.S. territory delegate jurisdictions represented in the 119th Congress.
#: HUD USPS files emit ``SS00`` while Census TIGER/Line and RefSpec ``cd-119`` use ``SS98``.
HUD_DELEGATE_TO_CENSUS_CD119: dict[str, str] = {
    "1100": "1198",  # District of Columbia
    "6000": "6098",  # American Samoa
    "6600": "6698",  # Guam
    "6900": "6998",  # Northern Mariana Islands
    "7200": "7298",  # Puerto Rico
    "7800": "7898",  # U.S. Virgin Islands
}
CENSUS_DELEGATE_CD119: frozenset[str] = frozenset(HUD_DELEGATE_TO_CENSUS_CD119.values())

#: Single-district at-large states in the 119th Congress (``SS00``).
AT_LARGE_STATE_FIPS_119: frozenset[str] = frozenset({"02", "10", "38", "46", "50", "56"})

#: Connecticut legacy 2020 counties (retired for Census 2022+) vs 2022+ Planning Regions.
CT_LEGACY_COUNTIES: frozenset[str] = frozenset({f"09{c:03d}" for c in range(1, 16, 2)})
CT_PLANNING_REGIONS: frozenset[str] = frozenset({f"09{c:03d}" for c in range(110, 200, 10)})

#: Retired pre-2020 county codes rejected by RefSpec CountyFips2022Key.
RETIRED_COUNTY_FIPS_2022: frozenset[str] = frozenset(
    {
        "02201", "02232", "02261", "02270", "02280",
        "12025", "23099", "30113", "46113", "51515", "51560",
    }
)

#: HUD Pacific Island placeholder county codes (``000`` + 2-digit FIPS for AS, FM, MH, PW).
HUD_PACIFIC_COUNTY_PLACEHOLDERS: frozenset[str] = frozenset({"00060", "00064", "00068", "00070"})

#: Non-represented territory code emitted by HUD ZIP->CD for Wake Island (ZIP 96898).
HUD_NON_REPRESENTED_CD_CODES: frozenset[str] = frozenset({"6800"})

#: How a ZIP's districts were assigned.
METHOD_TRACT = "hud_tract_shares_on_census_blocks"
METHOD_HUD = "hud_district_file"
METHOD_ZIP_AREA = "census_zip_area_housing"
METHOD_COUNTY = "hud_county_file"
#: A main district holding less than this share of the ZIP area's 2020 housing contradicts the Census lines.
MIN_PRIMARY_HOUSING_SHARE = 0.05
#: Refuse a build in which more than this share of ZIPs has no main district for that reason.
MAX_UNCONFIRMED_ZIP_SHARE = 0.01
#: Every state or territory whose whole area is one 119th Congress district.
SINGLE_DISTRICT_CD119: dict[str, str] = {
    **{state: f"{state}00" for state in AT_LARGE_STATE_FIPS_119},
    **{code[:2]: code for code in CENSUS_DELEGATE_CD119},
}
_CENSUS_TO_HUD_CD119 = {census: hud for hud, census in HUD_DELEGATE_TO_CENSUS_CD119.items()}

#: HUD non-CBSA rural sentinel code (outside any Metropolitan or Micropolitan Statistical Area).
NON_CBSA_SENTINEL = "99999"

ZIP_CD119_SCHEMA = pa.schema([
    ("year", pa.int32()),
    ("quarter", pa.int32()),
    ("period", pa.string()),
    ("zip5", pa.string()),
    ("zip3", pa.string()),
    ("source_cd_geoid", pa.string()),
    ("district_geoid", pa.string()),
    ("state_fips", pa.string()),
    ("congressional_district", pa.string()),
    ("geoid_status", pa.string()),
    ("city", pa.string()),
    ("state_abbr", pa.string()),
    ("res_ratio", pa.float64()),
    ("bus_ratio", pa.float64()),
    ("oth_ratio", pa.float64()),
    ("tot_ratio", pa.float64()),
    ("is_split_zip", pa.bool_()),
    ("is_primary_cd", pa.bool_()),
    ("is_non_residential_zip", pa.bool_()),
    ("source_sha256", pa.string()),
    ("raw_source_sha256", pa.string()),
    ("geography_authority", pa.string()),
    ("congress", pa.int32()),
    ("district_method", pa.string()),
    ("census_housing_share", pa.float64()),
    ("hud_primary_district_geoid", pa.string()),
    ("census_source_sha256", pa.string()),
])

#: The same columns for any Congress, led by the Congress and its dates. HUD's own district is stated only
#: for the 119th, so it stays in ``geo_zip_cd119``.
ZIP_DISTRICTS_SCHEMA = pa.schema([
    ("congress", pa.int32()),
    ("congress_start", pa.date32()),
    ("congress_end", pa.date32()),
    *(field for field in ZIP_CD119_SCHEMA if field.name not in {"congress", "hud_primary_district_geoid"}),
])

ZIP_COUNTY_SCHEMA = pa.schema([
    ("year", pa.int32()),
    ("quarter", pa.int32()),
    ("period", pa.string()),
    ("zip5", pa.string()),
    ("zip3", pa.string()),
    ("source_county_geoid", pa.string()),
    ("county_geoid", pa.string()),
    ("state_fips", pa.string()),
    ("county_code", pa.string()),
    ("geoid_status", pa.string()),
    ("city", pa.string()),
    ("state_abbr", pa.string()),
    ("res_ratio", pa.float64()),
    ("bus_ratio", pa.float64()),
    ("oth_ratio", pa.float64()),
    ("tot_ratio", pa.float64()),
    ("is_split_zip", pa.bool_()),
    ("is_primary_county", pa.bool_()),
    ("is_non_residential_zip", pa.bool_()),
    ("source_sha256", pa.string()),
    ("raw_source_sha256", pa.string()),
    ("geography_authority", pa.string()),
])

ZIP_CBSA_SCHEMA = pa.schema([
    ("year", pa.int32()),
    ("quarter", pa.int32()),
    ("period", pa.string()),
    ("zip5", pa.string()),
    ("zip3", pa.string()),
    ("source_cbsa_code", pa.string()),
    ("cbsa_code", pa.string()),
    ("is_non_cbsa", pa.bool_()),
    ("city", pa.string()),
    ("state_abbr", pa.string()),
    ("res_ratio", pa.float64()),
    ("bus_ratio", pa.float64()),
    ("oth_ratio", pa.float64()),
    ("tot_ratio", pa.float64()),
    ("is_split_zip", pa.bool_()),
    ("is_primary_cbsa", pa.bool_()),
    ("is_non_residential_zip", pa.bool_()),
    ("source_sha256", pa.string()),
    ("raw_source_sha256", pa.string()),
    ("geography_authority", pa.string()),
])

CD119_COUNTY_SCHEMA = pa.schema([
    ("congress", pa.int32()),
    ("state_fips", pa.string()),
    ("state_abbr", pa.string()),
    ("congressional_district", pa.string()),
    ("district_geoid", pa.string()),
    ("cd_name", pa.string()),
    ("county_code", pa.string()),
    ("county_geoid", pa.string()),
    ("county_name", pa.string()),
    ("via_ct_town_bridge", pa.bool_()),
    ("is_water_only_district", pa.bool_()),
    ("arealand_cd_sqm", pa.int64()),
    ("areawater_cd_sqm", pa.int64()),
    ("arealand_county_sqm", pa.int64()),
    ("areawater_county_sqm", pa.int64()),
    ("arealand_part_sqm", pa.int64()),
    ("areawater_part_sqm", pa.int64()),
    ("county_land_share_in_cd", pa.float64()),
    ("cd_land_share_from_county", pa.float64()),
    ("county_cd_count", pa.int32()),
    ("is_split_county", pa.bool_()),
    ("cd_exact_land_share", pa.float64()),
    ("requires_manski_bounds", pa.bool_()),
    ("source_sha256", pa.string()),
    ("raw_source_sha256_json", pa.string()),
    ("geography_authority", pa.string()),
])

CT_TOWN_BRIDGE_SCHEMA = pa.schema([
    ("congress", pa.int32()),
    ("state_fips", pa.string()),
    ("state_abbr", pa.string()),
    ("congressional_district", pa.string()),
    ("district_geoid", pa.string()),
    ("cd_name", pa.string()),
    ("ct_town_fips_2020", pa.string()),
    ("ct_town_fips_2022", pa.string()),
    ("town_name", pa.string()),
    ("county_geoid_2020", pa.string()),
    ("county_geoid", pa.string()),
    ("arealand_cd_sqm", pa.int64()),
    ("arealand_town_sqm", pa.int64()),
    ("arealand_part_sqm", pa.int64()),
    ("areawater_part_sqm", pa.int64()),
    ("town_land_share_in_cd", pa.float64()),
    ("cd_land_share_from_town", pa.float64()),
    ("is_split_town", pa.bool_()),
    ("source_sha256", pa.string()),
    ("raw_source_sha256", pa.string()),
    ("geography_authority", pa.string()),
])

SCHEMAS: dict[str, pa.Schema] = {
    ZIP_CD119_TABLE: ZIP_CD119_SCHEMA,
    ZIP_DISTRICTS_TABLE: ZIP_DISTRICTS_SCHEMA,
    ZIP_COUNTY_TABLE: ZIP_COUNTY_SCHEMA,
    ZIP_CBSA_TABLE: ZIP_CBSA_SCHEMA,
    CD119_COUNTY_TABLE: CD119_COUNTY_SCHEMA,
    CT_TOWN_BRIDGE_TABLE: CT_TOWN_BRIDGE_SCHEMA,
}


@dataclass(frozen=True, slots=True)
class VerifiedCorpusFile:
    """One verified local corpus Parquet file and its companion ``.sha256.json`` receipt."""

    path: Path
    sha256: str  # canonical "sha256:<hex>"
    byte_size: int
    row_count: int
    col_count: int
    raw_sha256: str | dict[str, str]
    source_urls: tuple[str, ...]
    meta: dict[str, Any]


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _format_sha256(hex_digest: str) -> str:
    cleaned = hex_digest.strip().lower()
    if cleaned.startswith("sha256:"):
        cleaned = cleaned[7:]
    if not re.fullmatch(r"[0-9a-f]{64}", cleaned):
        raise ValueError(f"Expected 64-char hex SHA-256 digest, got {hex_digest!r}")
    return f"sha256:{cleaned}"


def verify_corpus_file(parquet_path: Path) -> VerifiedCorpusFile:
    """Verify a local corpus Parquet file against its companion ``.sha256.json`` receipt.

    Fails closed if the companion metadata file is missing or if SHA-256 digest,
    byte size, row count, or column count disagree.
    """
    parquet_path = Path(parquet_path)
    if not parquet_path.is_file():
        raise FileNotFoundError(f"Missing corpus Parquet file: {parquet_path.name}")
    meta_path = Path(f"{parquet_path}.sha256.json")
    if not meta_path.is_file():
        raise FileNotFoundError(f"Missing companion checksum receipt: {meta_path.name}")
    meta = json.loads(meta_path.read_text(encoding="utf-8"))
    expected_hex = str(meta.get("parquet_sha256") or meta.get("sha256") or "").strip().lower()
    if expected_hex.startswith("sha256:"):
        expected_hex = expected_hex[7:]
    if not re.fullmatch(r"[0-9a-f]{64}", expected_hex):
        raise ValueError(f"Invalid parquet_sha256 in {meta_path.name}")

    actual_hex = _sha256_file(parquet_path)
    if actual_hex != expected_hex:
        raise ValueError(
            f"SHA-256 mismatch for {parquet_path.name}: expected {expected_hex}, computed {actual_hex}"
        )

    actual_size = parquet_path.stat().st_size
    for required_field in ("size_bytes", "row_count", "col_count"):
        raw_val = meta.get(required_field)
        if isinstance(raw_val, bool) or not isinstance(raw_val, int) or raw_val < 0:
            raise ValueError(
                f"Missing or invalid non-negative integer {required_field!r} in {meta_path.name}: {raw_val!r}"
            )
    if meta["size_bytes"] != actual_size:
        raise ValueError(
            f"Byte size mismatch for {parquet_path.name}: expected {meta['size_bytes']}, got {actual_size}"
        )

    try:
        pf = pq.ParquetFile(parquet_path)
    except (pa.ArrowException, OSError, ValueError) as error:
        raise ValueError(f"Corrupt or unreadable Parquet file {parquet_path.name}: {error}") from error
    actual_rows = pf.metadata.num_rows
    actual_cols = pf.metadata.num_columns
    if meta["row_count"] != actual_rows:
        raise ValueError(
            f"Row count mismatch for {parquet_path.name}: expected {meta['row_count']}, got {actual_rows}"
        )
    if meta["col_count"] != actual_cols:
        raise ValueError(
            f"Column count mismatch for {parquet_path.name}: expected {meta['col_count']}, got {actual_cols}"
        )

    raw_sha = meta.get("raw_sha256")
    if isinstance(raw_sha, str):
        norm_raw: str | dict[str, str] = _format_sha256(raw_sha)
    elif isinstance(raw_sha, dict) and raw_sha:
        norm_raw = {str(k): _format_sha256(str(v)) for k, v in sorted(raw_sha.items())}
    else:
        raise ValueError(f"Missing raw_sha256 provenance in {meta_path.name}")

    urls = tuple(str(u) for u in (meta.get("source_urls") or ()) if isinstance(u, str) and u.startswith("https://"))
    if not urls:
        raise ValueError(f"Missing official HTTPS source_urls in {meta_path.name}")

    return VerifiedCorpusFile(
        path=parquet_path,
        sha256=f"sha256:{actual_hex}",
        byte_size=actual_size,
        row_count=actual_rows,
        col_count=actual_cols,
        raw_sha256=norm_raw,
        source_urls=urls,
        meta=meta,
    )


def validate_zip5(value: str) -> str:
    if not isinstance(value, str) or _ZIP5_RE.fullmatch(value) is None:
        raise ValueError(f"Invalid 5-digit zero-padded USPS ZIP code: {value!r}")
    return value


def validate_state_abbr(value: str) -> str:
    if not isinstance(value, str):
        raise ValueError(f"State abbreviation must be text, got {value!r}")
    cleaned = value.strip().upper()
    if _STATE_ABBR_RE.fullmatch(cleaned) is None or cleaned not in VALID_STATE_ABBRS:
        raise ValueError(f"State abbreviation fails RefSpec state-abbr grammar: {value!r}")
    return cleaned


def validate_state_fips(value: str) -> str:
    if not isinstance(value, str) or _STATE_FIPS_RE.fullmatch(value) is None or value not in VALID_STATE_FIPS:
        raise ValueError(f"State FIPS fails RefSpec state-fips grammar: {value!r}")
    return value


def validate_county_fips_2022(value: str) -> str:
    if not isinstance(value, str) or _COUNTY_2022_RE.fullmatch(value) is None:
        raise ValueError(f"County GEOID fails RefSpec county-fips-2022 pattern: {value!r}")
    state = validate_state_fips(value[:2])
    county = value[2:]
    if county in {"000", "999"}:
        raise ValueError(f"County GEOID is a statewide/unknown sentinel: {value!r}")
    if value in RETIRED_COUNTY_FIPS_2022:
        raise ValueError(f"County GEOID is a retired pre-2020 county code: {value!r}")
    if state == "09" and value not in CT_PLANNING_REGIONS:
        raise ValueError(f"Connecticut 2022+ county GEOID must be a Planning Region (09110-09190): {value!r}")
    return value


def validate_county_fips_2020(value: str) -> str:
    if not isinstance(value, str) or _COUNTY_2020_RE.fullmatch(value) is None:
        raise ValueError(f"County GEOID fails RefSpec county-fips-2020 pattern: {value!r}")
    state = validate_state_fips(value[:2])
    county = value[2:]
    if county in {"000", "999"} or value == "23099":
        raise ValueError(f"County 2020 GEOID is a sentinel/synthetic code: {value!r}")
    if state == "09" and value not in CT_LEGACY_COUNTIES:
        raise ValueError(f"Connecticut 2020 county GEOID must be a legacy county (09001-09015): {value!r}")
    return value


def validate_cd119_geoid(value: str) -> str:
    if not isinstance(value, str) or _CD119_RE.fullmatch(value) is None:
        raise ValueError(f"District GEOID fails RefSpec cd-119 pattern: {value!r}")
    state, cd = value[:2], value[2:]
    validate_state_fips(state)
    if cd == "ZZ":
        return value
    if value in CENSUS_DELEGATE_CD119:
        return value
    if state not in VOTING_STATE_FIPS:
        raise ValueError(f"Non-voting jurisdiction {state!r} must use Census '98' delegate code, got {value!r}")
    if state in AT_LARGE_STATE_FIPS_119:
        if cd != "00":
            raise ValueError(f"119th Congress at-large state {state!r} must use '00' district code, got {value!r}")
        return value
    if cd == "00":
        raise ValueError(f"State {state!r} is not a 119th Congress at-large state: {value!r}")
    if not (1 <= int(cd) <= 52):
        raise ValueError(f"Voting 119th Congress district number out of range (01-52): {value!r}")
    return value


def normalize_hud_cd119(raw_geoid: str) -> tuple[str | None, str | None, str | None, str]:
    """Normalize a 4-char HUD ZIP->CD119 code to RefSpec ``cd-119`` while preserving raw anomalies.

    Returns ``(district_geoid, state_fips, congressional_district, geoid_status)``.
    """
    if not isinstance(raw_geoid, str) or not re.fullmatch(r"[0-9]{4}", raw_geoid):
        raise ValueError(f"HUD source_cd_geoid must be 4 ASCII digits, got {raw_geoid!r}")
    if raw_geoid.startswith("00") and raw_geoid[2:] in VOTING_STATE_FIPS:
        return None, None, None, "hud_unassigned_district"
    if raw_geoid in HUD_NON_REPRESENTED_CD_CODES:
        return None, None, None, "non_represented_territory"
    if raw_geoid in HUD_DELEGATE_TO_CENSUS_CD119:
        canonical = validate_cd119_geoid(HUD_DELEGATE_TO_CENSUS_CD119[raw_geoid])
        return canonical, canonical[:2], canonical[2:], "normalized_delegate_98"
    canonical = validate_cd119_geoid(raw_geoid)
    return canonical, canonical[:2], canonical[2:], "canonical_119"


def normalize_hud_county_2022(raw_geoid: str) -> tuple[str | None, str | None, str | None, str]:
    """Validate a 5-digit HUD ZIP->County code against RefSpec ``county-fips-2022``.

    HUD Pacific Island placeholder codes (``00060`` AS, ``00064`` FM, ``00068`` MH,
    ``00070`` PW) are retained verbatim in ``source_county_geoid`` and flagged cleanly.
    """
    if not isinstance(raw_geoid, str) or not re.fullmatch(r"[0-9]{5}", raw_geoid):
        raise ValueError(f"HUD source_county_geoid must be 5 ASCII digits, got {raw_geoid!r}")
    if raw_geoid in HUD_PACIFIC_COUNTY_PLACEHOLDERS:
        return None, None, None, "hud_pacific_placeholder"
    canonical = validate_county_fips_2022(raw_geoid)
    return canonical, canonical[:2], canonical[2:], "canonical_2022"


def validate_ct_town_fips(value: str, *, expected_county: str) -> str:
    if not isinstance(value, str) or _CT_TOWN_RE.fullmatch(value) is None:
        raise ValueError(f"CT town GEOID fails RefSpec ct-town-fips pattern: {value!r}")
    if value[:5] != expected_county:
        raise ValueError(f"CT town GEOID {value!r} prefix does not match county {expected_county!r}")
    if value[5:] in {"00000", "99999"}:
        raise ValueError(f"CT town GEOID has placeholder/water-remainder suffix: {value!r}")
    return value


def _check_ratio(value: Any, label: str) -> float:
    if value is None or isinstance(value, bool):
        raise ValueError(f"{label} must be a finite float in [0, 1], got {value!r}")
    num = float(value)
    if not math.isfinite(num) or num < -1e-12 or num > 1.0 + 1e-12:
        raise ValueError(f"{label} out of [0, 1] bounds: {num!r}")
    return max(0.0, min(1.0, num))


def _check_nonnegative_int(value: Any, label: str) -> int:
    if value is None or isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"{label} must be a non-negative integer, got {value!r}")
    if value < 0:
        raise ValueError(f"{label} must be non-negative, got {value!r}")
    return value


def _check_period(year_raw: Any, quarter_raw: Any) -> tuple[int, int, str]:
    if (
        year_raw is None
        or quarter_raw is None
        or isinstance(year_raw, bool)
        or isinstance(quarter_raw, bool)
        or not isinstance(year_raw, int)
        or not isinstance(quarter_raw, int)
    ):
        raise ValueError(f"Invalid HUD release period year={year_raw!r}, quarter={quarter_raw!r}")
    if year_raw < 2010 or year_raw > 2100 or quarter_raw not in {1, 2, 3, 4}:
        raise ValueError(f"Invalid HUD release period year={year_raw!r}, quarter={quarter_raw!r}")
    return year_raw, quarter_raw, f"{year_raw}Q{quarter_raw}"


#: What every row of one ZIP shares, whichever HUD file it was read from.
_SHARED_ZIP_FIELDS = (
    "year", "quarter", "period", "zip5", "zip3", "city", "state_abbr",
    "source_sha256", "raw_source_sha256", "geography_authority",
)
ZipGroups = dict[tuple[int, int, str], list[dict[str, Any]]]


def _read_hud_zip_groups(
    verified: VerifiedCorpusFile,
    *,
    kind: str,
    expected_period: str | None = None,
) -> tuple[ZipGroups, dict[str, int]]:
    """Validate one HUD ZIP file and group its rows by release and ZIP."""
    raw_sha = verified.raw_sha256
    if not isinstance(raw_sha, str):
        raise ValueError(f"Expected scalar raw_sha256 for {verified.path.name}")

    table = pq.read_table(verified.path)
    required_cols = {"year", "quarter", "zip5", "geoid", "city", "State_Abbr", "res_ratio", "bus_ratio", "oth_ratio", "tot_ratio"}
    missing = required_cols - set(table.column_names)
    if missing:
        raise ValueError(f"{verified.path.name} missing required columns: {sorted(missing)}")

    # Group by (year, quarter, zip5) to verify key uniqueness, ratio conservation, and primary targets.
    groups: dict[tuple[int, int, str], list[dict[str, Any]]] = defaultdict(list)
    seen_keys: set[tuple[int, int, str, str]] = set()
    status_counts: dict[str, int] = defaultdict(int)

    for raw in table.to_pylist():
        year, quarter, period = _check_period(raw["year"], raw["quarter"])
        if expected_period is not None and period != expected_period:
            raise ValueError(
                f"{verified.path.name} row period {period!r} differs from declared hud_period {expected_period!r}"
            )
        zip5 = validate_zip5(raw["zip5"])
        zip3 = zip5[:3]
        if _ZIP3_RE.fullmatch(zip3) is None:
            raise ValueError(f"Invalid zip3 derived from {zip5!r}")
        raw_geoid = str(raw["geoid"])
        key = (year, quarter, zip5, raw_geoid)
        if key in seen_keys:
            raise ValueError(f"Duplicate {kind} key: {key!r}")
        seen_keys.add(key)

        city = str(raw["city"]).strip() if raw["city"] is not None else ""
        if not city:
            raise ValueError(f"Blank city on {kind} row {key!r}")
        state_abbr = validate_state_abbr(raw["State_Abbr"])
        res_r = _check_ratio(raw["res_ratio"], f"{kind}.res_ratio")
        bus_r = _check_ratio(raw["bus_ratio"], f"{kind}.bus_ratio")
        oth_r = _check_ratio(raw["oth_ratio"], f"{kind}.oth_ratio")
        tot_r = _check_ratio(raw["tot_ratio"], f"{kind}.tot_ratio")

        base: dict[str, Any] = {
            "year": year,
            "quarter": quarter,
            "period": period,
            "zip5": zip5,
            "zip3": zip3,
            "city": city,
            "state_abbr": state_abbr,
            "res_ratio": res_r,
            "bus_ratio": bus_r,
            "oth_ratio": oth_r,
            "tot_ratio": tot_r,
            "source_sha256": verified.sha256,
            "raw_source_sha256": raw_sha,
            "geography_authority": GEOGRAPHY_AUTHORITY,
        }

        if kind == "zip_cd119":
            district_geoid, state_fips, cd_code, status = normalize_hud_cd119(raw_geoid)
            status_counts[status] += 1
            base.update({
                "source_cd_geoid": raw_geoid,
                "district_geoid": district_geoid,
                "state_fips": state_fips,
                "congressional_district": cd_code,
                "geoid_status": status,
            })
        elif kind == "zip_county":
            county_geoid, state_fips, county_code, status = normalize_hud_county_2022(raw_geoid)
            status_counts[status] += 1
            base.update({
                "source_county_geoid": raw_geoid,
                "county_geoid": county_geoid,
                "state_fips": state_fips,
                "county_code": county_code,
                "geoid_status": status,
            })
        elif kind == "zip_cbsa":
            if _CBSA_RE.fullmatch(raw_geoid) is None:
                raise ValueError(f"Invalid 5-digit CBSA code: {raw_geoid!r}")
            is_non_cbsa = raw_geoid == NON_CBSA_SENTINEL
            status_counts["non_cbsa_99999" if is_non_cbsa else "cbsa"] += 1
            base.update({
                "source_cbsa_code": raw_geoid,
                "cbsa_code": None if is_non_cbsa else raw_geoid,
                "is_non_cbsa": is_non_cbsa,
            })
        elif kind == "zip_tract":
            if _TRACT_RE.fullmatch(raw_geoid) is None:
                raise ValueError(f"Invalid 11-digit Census tract GEOID: {raw_geoid!r}")
            base["tract_geoid"] = raw_geoid
        else:
            raise ValueError(f"Unsupported HUD crosswalk kind: {kind!r}")

        groups[(year, quarter, zip5)].append(base)

    if not groups:
        raise ValueError(f"{verified.path.name} produced zero rows")
    return groups, status_counts


def _build_hud_zip_table(
    verified: VerifiedCorpusFile,
    *,
    kind: str,
    destination: Path,
    expected_period: str | None = None,
    tolerance: float = RATIO_SUM_TOLERANCE,
) -> dict[str, Any]:
    """Validate, enrich, audit split-ZIP ratios, and write one HUD ZIP crosswalk table."""
    groups, status_counts = _read_hud_zip_groups(verified, kind=kind, expected_period=expected_period)
    rows, audit = _rank_zip_groups(groups, status_counts, verified, kind=kind, tolerance=tolerance)
    write_rows(rows, destination, ZIP_COUNTY_SCHEMA if kind == "zip_county" else ZIP_CBSA_SCHEMA)
    return {**audit, "output_bytes": destination.stat().st_size}


def _check_ratio_sums(
    members: list[dict[str, Any]], *, kind: str, key: tuple[int, int, str], tolerance: float = RATIO_SUM_TOLERANCE
) -> dict[str, float]:
    """Refuse a ZIP whose shares don't add up to 1; every ratio but ``tot_ratio`` may also be exactly 0."""
    year, quarter, zip5 = key
    sums = {}
    for col in ("res_ratio", "bus_ratio", "oth_ratio", "tot_ratio"):
        total = sums[col] = sum(m[col] for m in members)
        if abs(total - 1.0) > tolerance and (col == "tot_ratio" or total != 0.0):
            raise ValueError(
                f"{kind} ratio conservation failure for {year}Q{quarter} zip5={zip5}: "
                f"sum({col})={total:.6f} outside 1.0 +/- {tolerance}"
            )
    return sums


def _rank_zip_groups(
    groups: ZipGroups,
    status_counts: dict[str, int],
    verified: VerifiedCorpusFile,
    *,
    kind: str,
    tolerance: float = RATIO_SUM_TOLERANCE,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Audit split-ZIP ratios and mark one main target for each ZIP; returns the rows and the audit."""
    raw_col = {
        "zip_cd119": "source_cd_geoid",
        "zip_county": "source_county_geoid",
        "zip_cbsa": "source_cbsa_code",
    }[kind]
    primary_col = {
        "zip_cd119": "is_primary_cd",
        "zip_county": "is_primary_county",
        "zip_cbsa": "is_primary_cbsa",
    }[kind]

    out_rows: list[dict[str, Any]] = []
    split_zips = 0
    max_targets = 0
    zero_zips = {"res_ratio": 0, "bus_ratio": 0, "oth_ratio": 0}
    max_dev = {"res_ratio": 0.0, "bus_ratio": 0.0, "oth_ratio": 0.0, "tot_ratio": 0.0}

    for (year, quarter, zip5) in sorted(groups):
        members = groups[(year, quarter, zip5)]
        n = len(members)
        if n > 1:
            split_zips += 1
        if n > max_targets:
            max_targets = n

        sums = _check_ratio_sums(members, kind=kind, key=(year, quarter, zip5), tolerance=tolerance)
        max_dev["tot_ratio"] = max(max_dev["tot_ratio"], abs(sums["tot_ratio"] - 1.0))
        for col in ("res_ratio", "bus_ratio", "oth_ratio"):
            if sums[col] == 0.0:
                zero_zips[col] += 1
            else:
                max_dev[col] = max(max_dev[col], abs(sums[col] - 1.0))

        # Deterministic primary-target selection: highest tot_ratio, then res_ratio, bus_ratio, lexical code.
        ranked = sorted(members, key=lambda m: _zip_rank(m, raw_col))
        primary_code = ranked[0][raw_col]
        if kind == "zip_cd119" and not _housing_supports(ranked[0]["census_housing_share"]):
            primary_code = None
        is_non_res = sums["res_ratio"] == 0.0

        for m in sorted(members, key=lambda r: r[raw_col]):
            m["is_split_zip"] = n > 1
            m[primary_col] = m[raw_col] == primary_code
            m["is_non_residential_zip"] = is_non_res
            out_rows.append(m)

    return out_rows, {
        "rows": len(out_rows),
        "distinct_zips": len(groups),
        "split_zips": split_zips,
        "max_targets_per_zip": max_targets,
        "zero_res_zips": zero_zips["res_ratio"],
        "zero_bus_zips": zero_zips["bus_ratio"],
        "zero_oth_zips": zero_zips["oth_ratio"],
        "max_positive_sum_deviation": max_dev,
        "status_counts": dict(sorted(status_counts.items())),
        "source_sha256": verified.sha256,
    }


def _housing_supports(share: float | None) -> bool:
    """Whether the ZIP area's 2020 housing leaves room for this main district; no housing, no objection."""
    return share is None or share >= MIN_PRIMARY_HOUSING_SHARE


def _zip_rank(row: dict[str, Any], source: str) -> tuple[Any, ...]:
    """Sort key that puts a ZIP's main place first."""
    return (-row["tot_ratio"], -row["res_ratio"], -row["bus_ratio"], row[source])


def _main_district(rows: list[dict[str, Any]]) -> str | None:
    if not rows:
        return None
    return min(rows, key=lambda row: _zip_rank(row, "source_cd_geoid"))["district_geoid"]


def _tract_key(tract_geoid: str) -> str:
    """Tract key shared by 2020 and 2022+ codes: Connecticut changed its counties, not its tract numbers."""
    return "09" + tract_geoid[5:] if tract_geoid.startswith("09") else tract_geoid


class CensusDistrictShares:
    """2020 Census housing, population and block counts by tract, ZIP area (ZCTA) and one Congress's district."""

    _MEASURES = ("housing_units", "population", "blocks")

    def __init__(self, verified: VerifiedCorpusFile, congress: int = 119):
        table = pq.read_table(verified.path)
        district_column = f"cd_geoid_{congress}"
        required = {"congress", "tract_geoid", "zcta5", district_column, *self._MEASURES}
        missing = required - set(table.column_names)
        if missing:
            raise ValueError(f"{verified.path.name} missing required columns: {sorted(missing)}")
        self.sha256 = verified.sha256
        self._by_part: dict[tuple[str, str | None], dict[str, list[int]]] = defaultdict(dict)
        self._by_tract: dict[str, dict[str, list[int]]] = defaultdict(dict)
        self._by_zcta: dict[str, dict[str, int]] = defaultdict(lambda: defaultdict(int))
        tracts_by_key: dict[str, set[str]] = defaultdict(set)
        seen: set[tuple[str, str | None, str]] = set()
        for row in table.to_pylist():
            if row["congress"] != congress:
                raise ValueError(f"Expected blocks of Congress {congress} only, got congress={row['congress']!r}")
            tract = str(row["tract_geoid"])
            if _TRACT_RE.fullmatch(tract) is None:
                raise ValueError(f"Invalid 11-digit Census tract GEOID: {tract!r}")
            zcta = None if row["zcta5"] is None else validate_zip5(row["zcta5"])
            district = validate_cd119_geoid(str(row[district_column]))
            if district[:2] != tract[:2]:
                raise ValueError(f"State mismatch between tract {tract!r} and district {district!r}")
            if (tract, zcta, district) in seen:
                raise ValueError(f"Duplicate Census part: {(tract, zcta, district)!r}")
            seen.add((tract, zcta, district))
            counts = [_check_nonnegative_int(row[name], name) for name in self._MEASURES]
            key = _tract_key(tract)
            tracts_by_key[key].add(tract)
            if district.endswith("ZZ"):
                continue  # Water only: nobody lives there.
            self._by_part[(key, zcta)][district] = counts
            whole = self._by_tract[key].setdefault(district, [0, 0, 0])
            for position, count in enumerate(counts):
                whole[position] += count
            if zcta is not None:
                self._by_zcta[zcta][district] += counts[0]
        if not seen:
            raise ValueError(f"{verified.path.name} produced zero rows")
        #: Connecticut's water tracts reuse numbers across counties; such a key names no single tract.
        self.ambiguous_tract_keys = frozenset(key for key, names in tracts_by_key.items() if len(names) > 1)

    @staticmethod
    def _shares(counts: dict[str, list[int]], measures: range) -> dict[str, float] | None:
        for position in measures:
            total = sum(values[position] for values in counts.values())
            if total:
                return {district: values[position] / total for district, values in counts.items() if values[position]}
        return None

    def districts(self, tract_geoid: str, zip5: str) -> dict[str, float] | None:
        """Share of a tract's part inside this ZIP in each district, or None where the tract is unknown.

        Housing decides, then population. Where the ZIP's own part of the tract has neither, the whole
        tract does; block counts are the last resort, for tracts where nobody lives.
        """
        if single := SINGLE_DISTRICT_CD119.get(tract_geoid[:2]):
            return {single: 1.0}
        key = _tract_key(tract_geoid)
        if key in self.ambiguous_tract_keys:
            return None
        return (
            self._shares(self._by_part.get((key, zip5), {}), range(2))
            or self._shares(self._by_tract.get(key, {}), range(2))
            or self._shares(self._by_part.get((key, zip5), {}), range(2, 3))
            or self._shares(self._by_tract.get(key, {}), range(2, 3))
        )

    def zip_area_shares(self, zip5: str) -> dict[str, float]:
        """Share of the ZIP area's 2020 housing in each district; empty without a ZIP area or housing."""
        counts = self._by_zcta.get(zip5, {})
        total = sum(counts.values())
        return {district: count / total for district, count in counts.items() if count} if total else {}

    def housing_share(self, zip5: str, district_geoid: str | None) -> float | None:
        """Share of the ZIP area's 2020 housing in the district; None without a ZIP area or housing."""
        counts = self._by_zcta.get(zip5)
        total = sum(counts.values()) if counts else 0
        if not counts or not total or district_geoid is None:
            return None
        return counts.get(district_geoid, 0) / total


def congress_dates(congress: int) -> tuple[date, date]:
    """First day of a Congress and the day the next one takes over (both January 3, since the 74th)."""
    if congress < 74:
        raise ValueError(f"Congress {congress} did not start on January 3")
    start = 1787 + 2 * congress
    return date(start, 1, 3), date(start + 2, 1, 3)


_RATIOS = ("res_ratio", "bus_ratio", "oth_ratio", "tot_ratio")


def _place_zip(first: dict[str, Any], totals: dict[str, dict[str, float]]) -> list[dict[str, Any]]:
    """One row for each district the ZIP has addresses in, from its shares by Census district code."""
    members = []
    for district, values in totals.items():
        if not any(values.values()):
            continue
        source_code = _CENSUS_TO_HUD_CD119.get(district, district)
        district_geoid, state_fips, cd_code, status = normalize_hud_cd119(source_code)
        members.append({
            **{name: first[name] for name in _SHARED_ZIP_FIELDS},
            **{name: min(1.0, value) for name, value in values.items()},
            "source_cd_geoid": source_code,
            "district_geoid": district_geoid,
            "state_fips": state_fips,
            "congressional_district": cd_code,
            "geoid_status": status,
        })
    return members


def _place_by_tract(
    zip5: str, tract_rows: list[dict[str, Any]], census: CensusDistrictShares
) -> list[dict[str, Any]]:
    """The ZIP's districts from HUD's tract shares; empty where any tract can't be placed."""
    totals: dict[str, dict[str, float]] = defaultdict(lambda: dict.fromkeys(_RATIOS, 0.0))
    for row in tract_rows:
        shares = census.districts(row["tract_geoid"], zip5)
        if not shares:
            return []
        for district, share in shares.items():
            for name in _RATIOS:
                totals[district][name] += row[name] * share
    return _place_zip(tract_rows[0], totals) if tract_rows else []


def _place_by_zip_area(
    zip5: str, tract_rows: list[dict[str, Any]], census: CensusDistrictShares
) -> list[dict[str, Any]]:
    """The ZIP's districts from the 2020 housing in its own Census area; empty where it has none."""
    shares = census.zip_area_shares(zip5)
    whole = {name: sum(row[name] for row in tract_rows) for name in _RATIOS}
    totals = {district: {name: whole[name] * share for name in _RATIOS} for district, share in shares.items()}
    return _place_zip(tract_rows[0], totals) if tract_rows else []


def _place_by_county(county_rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The ZIP's district where HUD's county file puts all of it in states or territories with a single one."""
    totals: dict[str, dict[str, float]] = defaultdict(lambda: dict.fromkeys(_RATIOS, 0.0))
    for row in county_rows:
        # HUD writes American Samoa as county 00060.
        code = row["source_county_geoid"]
        district = SINGLE_DISTRICT_CD119.get(code[3:] if code in HUD_PACIFIC_COUNTY_PLACEHOLDERS else code[:2])
        if district is None:
            return []
        for name in _RATIOS:
            totals[district][name] += row[name]
    return _place_zip(county_rows[0], totals) if county_rows else []


def _zip_district_groups(
    stated: ZipGroups, tracts: ZipGroups, counties: ZipGroups, blocks: dict[int, CensusDistrictShares]
) -> dict[int, ZipGroups]:
    """Share out each ZIP's addresses by district in every Congress, from HUD's tract file and the Census lines.

    HUD's own ZIP-to-district file describes the 119th Congress and still puts some ZIPs on lines used before
    2023. It decides only where HUD gives a ZIP no district at all, and where its district agrees with 2020
    housing while its tracts don't. Those tracts are wrong in any Congress, so other Congresses then use the
    housing in the ZIP's own area. HUD lists a few ZIPs, such as those of American Samoa, only in its
    county file, which is enough where the whole state or territory is one district.
    """
    by_congress: dict[int, ZipGroups] = {congress: {} for congress in blocks}
    for key in sorted(stated.keys() | tracts.keys()):
        zip5 = key[2]
        hud_rows, tract_rows = stated.get(key, []), tracts.get(key, [])
        hud_primary = _main_district(hud_rows)
        # HUD's tract file files Wake Island under Honolulu; it has no district.
        represented = not any(m["geoid_status"] == "non_represented_territory" for m in hud_rows)
        census = blocks[119]
        placed = _place_by_tract(zip5, tract_rows, census) if represented else []
        # HUD's tract file places a few ZIPs in the wrong tract; its district can still be right.
        misplaced = bool(
            placed
            and hud_primary
            and not _housing_supports(census.housing_share(zip5, _main_district(placed)))
            and _housing_supports(census.housing_share(zip5, hud_primary))
        )
        for congress, shares in blocks.items():
            if congress == 119:
                use_hud = misplaced or not placed
                members, method = (hud_rows, METHOD_HUD) if use_hud else (placed, METHOD_TRACT)
            elif not represented:
                members, method = hud_rows, METHOD_HUD
            else:
                members, method = _place_by_tract(zip5, tract_rows, shares), METHOD_TRACT
                if misplaced or not members:
                    members, method = _place_by_zip_area(zip5, tract_rows, shares), METHOD_ZIP_AREA
            if not members:
                raise ValueError(f"No source places ZIP {zip5} in a district of Congress {congress}")
            start, end = congress_dates(congress)
            by_congress[congress][key] = [
                {
                    **member,
                    "congress": congress,
                    "congress_start": start,
                    "congress_end": end,
                    "district_method": method,
                    "census_housing_share": shares.housing_share(zip5, member["district_geoid"]),
                    "hud_primary_district_geoid": hud_primary,
                    "census_source_sha256": shares.sha256,
                }
                for member in members
            ]
    for key in sorted(counties.keys() - stated.keys() - tracts.keys()):
        members = _place_by_county(counties[key])
        for congress, shares in blocks.items() if members else ():
            start, end = congress_dates(congress)
            by_congress[congress][key] = [
                {
                    **member,
                    "congress": congress,
                    "congress_start": start,
                    "congress_end": end,
                    "district_method": METHOD_COUNTY,
                    "census_housing_share": None,
                    "hud_primary_district_geoid": None,
                    "census_source_sha256": shares.sha256,
                }
                for member in members
            ]
    return by_congress


def closed_congresses(year: int, quarter: int, congresses: Iterable[int]) -> frozenset[int]:
    """Congresses already over when a quarter begins; their published rows no longer change."""
    first_day = date(year, 3 * quarter - 2, 1)
    return frozenset(congress for congress in congresses if congress_dates(congress)[1] <= first_day)


def _kept_rows(path: Path, schema: pa.Schema) -> dict[int, list[dict[str, Any]]]:
    """Published rows by Congress; refuses a table whose columns changed, since kept rows can't fill new ones."""
    table = pq.read_table(path)
    if table.schema.names != schema.names:
        raise ValueError(f"{path.name} has other columns than this build; add them to the kept rows first")
    kept: dict[int, list[dict[str, Any]]] = defaultdict(list)
    for row in table.to_pylist():
        kept[row["congress"]].append(row)
    return kept


def _build_zip_district_tables(
    hud_districts: VerifiedCorpusFile,
    hud_tracts: VerifiedCorpusFile,
    hud_counties: VerifiedCorpusFile,
    census_blocks: dict[int, VerifiedCorpusFile],
    *,
    cd119_destination: Path,
    districts_destination: Path,
    published_dir: Path | None = None,
    expected_period: str | None = None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Write the 119th Congress table and the table of every Congress, from one set of assignments.

    A Congress that is over keeps the rows in ``published_dir`` exactly, as does one this build no longer covers.
    """
    stated, _ = _read_hud_zip_groups(hud_districts, kind="zip_cd119", expected_period=expected_period)
    tracts, _ = _read_hud_zip_groups(hud_tracts, kind="zip_tract", expected_period=expected_period)
    counties, _ = _read_hud_zip_groups(hud_counties, kind="zip_county", expected_period=expected_period)
    for kind, groups_read in (("zip_cd119", stated), ("zip_tract", tracts), ("zip_county", counties)):
        for key, rows in groups_read.items():
            _check_ratio_sums(rows, kind=kind, key=key)
    blocks = {congress: CensusDistrictShares(verified, congress) for congress, verified in census_blocks.items()}

    audits: dict[int, dict[str, Any]] = {}
    all_rows: list[dict[str, Any]] = []
    main: dict[int, dict[str, str | None]] = {}
    for congress, groups in _zip_district_groups(stated, tracts, counties, blocks).items():
        status_counts: dict[str, int] = defaultdict(int)
        methods: dict[str, int] = defaultdict(int)
        for members in groups.values():
            methods[members[0]["district_method"]] += 1
            for member in members:
                status_counts[member["geoid_status"]] += 1
        rows, audit = _rank_zip_groups(groups, status_counts, hud_tracts, kind="zip_cd119")
        main[congress] = {row["zip5"]: row["district_geoid"] for row in rows if row["is_primary_cd"]}
        unconfirmed = len(groups) - len(main[congress])
        if unconfirmed > MAX_UNCONFIRMED_ZIP_SHARE * len(groups):
            raise ValueError(
                f"{unconfirmed:,} of {len(groups):,} ZIPs have a main district that 2020 Census housing contradicts "
                f"in Congress {congress}"
            )
        audits[congress] = {
            **audit,
            "zips_by_method": dict(sorted(methods.items())),
            "zips_without_main_district": unconfirmed,
            "census_source_sha256": blocks[congress].sha256,
        }
        all_rows.extend(rows)

    current = [row for row in all_rows if row["congress"] == 119]
    releases = {key[:2] for key in tracts}
    if len(releases) != 1:
        raise ValueError(f"Expected one HUD release, got {sorted(releases)}")
    closed = closed_congresses(*releases.pop(), blocks)
    if closed and published_dir is None:
        raise ValueError(f"Congresses {sorted(closed)} are over: name the published tables, whose rows they keep")
    kept_congresses: set[int] = set()
    for rows, destination, schema in (
        (current, cd119_destination, ZIP_CD119_SCHEMA),
        ([{**row, "geoid_status": row["geoid_status"].removesuffix("_119")} for row in all_rows],
         districts_destination, ZIP_DISTRICTS_SCHEMA),
    ):
        written: dict[int, list[dict[str, Any]]] = defaultdict(list)
        for row in rows:
            written[row["congress"]].append({name: row[name] for name in schema.names})
        table_name = ZIP_CD119_TABLE if schema is ZIP_CD119_SCHEMA else ZIP_DISTRICTS_TABLE
        published = _kept_rows(published_dir / f"{table_name}.parquet", schema) if published_dir else {}
        if missing := (closed & written.keys()) - published.keys():
            raise ValueError(f"{table_name} has no published rows to keep for Congresses {sorted(missing)}")
        for congress, kept in published.items():
            if congress in closed or congress not in written:
                written[congress] = kept
                kept_congresses.add(congress)
        write_rows([row for congress in sorted(written) for row in written[congress]], destination, schema)
    changed = sum(row["is_primary_cd"] and row["district_method"] != METHOD_COUNTY
                  and row["district_geoid"] != row["hud_primary_district_geoid"] for row in current)
    cd119_audit = {
        **audits[119],
        "rows": pq.read_metadata(cd119_destination).num_rows,
        "zips_whose_main_district_differs_from_hud": changed,
        "hud_district_source_sha256": hud_districts.sha256,
        "output_bytes": cd119_destination.stat().st_size,
    }
    districts_audit = {
        "rows": pq.read_metadata(districts_destination).num_rows,
        "congresses_kept_as_published": sorted(kept_congresses),
        "by_congress": {str(congress): audit for congress, audit in audits.items()},
        "zips_whose_main_district_differs_from_the_119th": {
            str(congress): sum(district != main[119].get(zip5) for zip5, district in districts.items())
            for congress, districts in main.items()
            if congress != 119
        },
        "output_bytes": districts_destination.stat().st_size,
    }
    return cd119_audit, districts_audit


def _build_cd119_county_table(
    verified: VerifiedCorpusFile,
    *,
    destination: Path,
    tolerance: float = RATIO_SUM_TOLERANCE,
) -> tuple[dict[str, Any], dict[tuple[int, str, str], tuple[int, int]]]:
    """Validate and write Census 119th CD -> 2022+ County (including CT Planning Regions)."""
    raw_sha = verified.raw_sha256
    if isinstance(raw_sha, dict):
        raw_sha_json = json.dumps(raw_sha, sort_keys=True, separators=(",", ":"))
    else:
        raw_sha_json = json.dumps({"cd119_county": raw_sha}, sort_keys=True, separators=(",", ":"))

    table = pq.read_table(verified.path)
    required_cols = {
        "congress", "cd_geoid_119", "cd_name", "State_Abbr", "county_fips_2022", "county_name",
        "via_ct_town_bridge", "arealand_cd", "areawater_cd", "arealand_county", "areawater_county",
        "arealand_part", "areawater_part", "county_land_share_in_cd", "cd_land_share_from_county",
        "county_cd_count", "is_split_county", "cd_exact_land_share", "requires_manski_bounds",
    }
    missing = required_cols - set(table.column_names)
    if missing:
        raise ValueError(f"{verified.path.name} missing required columns: {sorted(missing)}")

    rows: list[dict[str, Any]] = []
    seen_keys: set[tuple[int, str, str]] = set()
    county_share_sums: dict[str, float] = defaultdict(float)
    cd_share_sums: dict[str, float] = defaultdict(float)
    ct_regions: set[str] = set()
    ct_bridge_areas: dict[tuple[int, str, str], tuple[int, int]] = {}
    water_only_rows = 0

    for raw in table.to_pylist():
        raw_congress = raw["congress"]
        if isinstance(raw_congress, bool) or not isinstance(raw_congress, int) or raw_congress != 119:
            raise ValueError(f"Expected 119th Congress rows only, got congress={raw_congress!r}")
        congress = raw_congress
        district_geoid = validate_cd119_geoid(str(raw["cd_geoid_119"]))
        county_geoid = validate_county_fips_2022(str(raw["county_fips_2022"]))
        if district_geoid[:2] != county_geoid[:2]:
            raise ValueError(f"State FIPS mismatch between CD {district_geoid!r} and county {county_geoid!r}")
        state_abbr = validate_state_abbr(raw["State_Abbr"])
        key = (congress, district_geoid, county_geoid)
        if key in seen_keys:
            raise ValueError(f"Duplicate cd119_county key: {key!r}")
        seen_keys.add(key)

        via_ct = bool(raw["via_ct_town_bridge"])
        is_ct = district_geoid[:2] == "09"
        if via_ct != is_ct:
            raise ValueError(
                f"via_ct_town_bridge must equal (state_fips == '09') on {key!r}, got via_ct_town_bridge={via_ct!r}"
            )
        if is_ct:
            ct_regions.add(county_geoid)

        arealand_cd = _check_nonnegative_int(raw["arealand_cd"], "arealand_cd")
        areawater_cd = _check_nonnegative_int(raw["areawater_cd"], "areawater_cd")
        arealand_county = _check_nonnegative_int(raw["arealand_county"], "arealand_county")
        areawater_county = _check_nonnegative_int(raw["areawater_county"], "areawater_county")
        arealand_part = _check_nonnegative_int(raw["arealand_part"], "arealand_part")
        areawater_part = _check_nonnegative_int(raw["areawater_part"], "areawater_part")
        county_cd_count = _check_nonnegative_int(raw["county_cd_count"], "county_cd_count")

        is_water_only = district_geoid[2:] == "ZZ"
        if is_water_only:
            if arealand_part != 0 or arealand_cd != 0:
                raise ValueError(
                    f"Water-only district {key!r} must have zero land area, got arealand_part={arealand_part}, arealand_cd={arealand_cd}"
                )
            water_only_rows += 1

        county_share = _check_ratio(raw["county_land_share_in_cd"], "county_land_share_in_cd")
        cd_share = _check_ratio(raw["cd_land_share_from_county"], "cd_land_share_from_county")
        exact_share = _check_ratio(raw["cd_exact_land_share"], "cd_exact_land_share")

        expected_county_share = (arealand_part / arealand_county) if arealand_county > 0 else 0.0
        if abs(county_share - expected_county_share) > tolerance:
            raise ValueError(
                f"cd119_county county_land_share_in_cd mismatch on {key!r}: "
                f"reported={county_share:.6f}, area_ratio={expected_county_share:.6f}"
            )
        if arealand_cd > 0:
            expected_cd_share = arealand_part / arealand_cd
        elif areawater_cd > 0:
            expected_cd_share = areawater_part / areawater_cd
        else:
            expected_cd_share = 0.0
        if abs(cd_share - expected_cd_share) > tolerance:
            raise ValueError(
                f"cd119_county cd_land_share_from_county mismatch on {key!r}: "
                f"reported={cd_share:.6f}, area_ratio={expected_cd_share:.6f}"
            )

        if is_ct:
            ct_bridge_areas[key] = (arealand_part, areawater_part)

        county_share_sums[county_geoid] += county_share
        cd_share_sums[district_geoid] += cd_share

        rows.append({
            "congress": congress,
            "state_fips": district_geoid[:2],
            "state_abbr": state_abbr,
            "congressional_district": district_geoid[2:],
            "district_geoid": district_geoid,
            "cd_name": str(raw["cd_name"]).strip(),
            "county_code": county_geoid[2:],
            "county_geoid": county_geoid,
            "county_name": str(raw["county_name"]).strip(),
            "via_ct_town_bridge": via_ct,
            "is_water_only_district": is_water_only,
            "arealand_cd_sqm": arealand_cd,
            "areawater_cd_sqm": areawater_cd,
            "arealand_county_sqm": arealand_county,
            "areawater_county_sqm": areawater_county,
            "arealand_part_sqm": arealand_part,
            "areawater_part_sqm": areawater_part,
            "county_land_share_in_cd": county_share,
            "cd_land_share_from_county": cd_share,
            "county_cd_count": county_cd_count,
            "is_split_county": bool(raw["is_split_county"]),
            "cd_exact_land_share": exact_share,
            "requires_manski_bounds": bool(raw["requires_manski_bounds"]),
            "source_sha256": verified.sha256,
            "raw_source_sha256_json": raw_sha_json,
            "geography_authority": GEOGRAPHY_AUTHORITY,
        })

    if not rows:
        raise ValueError(f"{verified.path.name} produced zero rows")

    max_county_dev = 0.0
    for county_geoid, total in county_share_sums.items():
        dev = abs(total - 1.0)
        if dev > tolerance:
            raise ValueError(
                f"cd119_county land share conservation failure for county={county_geoid}: sum={total:.6f}"
            )
        max_county_dev = max(max_county_dev, dev)

    max_cd_dev = 0.0
    for district_geoid, total in cd_share_sums.items():
        dev = abs(total - 1.0)
        if dev > tolerance:
            raise ValueError(
                f"cd119_county share conservation failure for district={district_geoid}: sum={total:.6f}"
            )
        max_cd_dev = max(max_cd_dev, dev)

    rows.sort(key=lambda r: (r["congress"], r["district_geoid"], r["county_geoid"]))
    write_rows(rows, destination, CD119_COUNTY_SCHEMA)
    audit = {
        "rows": len(rows),
        "distinct_cds": len(cd_share_sums),
        "distinct_counties": len(county_share_sums),
        "ct_planning_regions_bridged": len(ct_regions),
        "water_only_rows": water_only_rows,
        "max_county_share_deviation": max_county_dev,
        "max_cd_share_deviation": max_cd_dev,
        "output_bytes": destination.stat().st_size,
        "source_sha256": verified.sha256,
    }
    return audit, ct_bridge_areas


def _build_ct_town_bridge_table(
    verified: VerifiedCorpusFile,
    *,
    destination: Path,
    tolerance: float = RATIO_SUM_TOLERANCE,
) -> tuple[dict[str, Any], dict[tuple[int, str, str], tuple[int, int]]]:
    """Validate and write Connecticut 119th CD -> Town -> Legacy 2020 County -> 2022 Planning Region bridge."""
    raw_sha = verified.raw_sha256
    if not isinstance(raw_sha, str):
        raise ValueError(f"Expected scalar raw_sha256 for {verified.path.name}")

    table = pq.read_table(verified.path)
    required_cols = {
        "congress", "cd_geoid_119", "cd_name", "State_Abbr", "ct_town_fips", "town_name",
        "county_fips_2020", "county_fips_2022", "arealand_cd", "arealand_cousub",
        "arealand_part", "areawater_part", "town_land_share_in_cd", "cd_land_share_from_town",
    }
    missing = required_cols - set(table.column_names)
    if missing:
        raise ValueError(f"{verified.path.name} missing required columns: {sorted(missing)}")

    raw_rows = table.to_pylist()
    town_counts: dict[str, int] = defaultdict(int)
    for raw in raw_rows:
        town_counts[str(raw["ct_town_fips"])] += 1

    rows: list[dict[str, Any]] = []
    seen_keys: set[tuple[int, str, str]] = set()
    town_share_sums: dict[str, float] = defaultdict(float)
    cd_share_sums: dict[str, float] = defaultdict(float)
    town_to_region: dict[str, str] = {}
    ct_agg_areas: dict[tuple[int, str, str], list[int]] = defaultdict(lambda: [0, 0])
    planning_regions: set[str] = set()
    legacy_counties: set[str] = set()

    for raw in raw_rows:
        raw_congress = raw["congress"]
        if isinstance(raw_congress, bool) or not isinstance(raw_congress, int) or raw_congress != 119:
            raise ValueError(f"Expected 119th Congress rows only, got congress={raw_congress!r}")
        congress = raw_congress
        district_geoid = validate_cd119_geoid(str(raw["cd_geoid_119"]))
        if district_geoid[:2] != "09":
            raise ValueError(f"CT town bridge row must belong to state FIPS '09', got {district_geoid!r}")
        state_abbr = validate_state_abbr(raw["State_Abbr"])
        if state_abbr != "CT":
            raise ValueError(f"CT town bridge row must have state_abbr='CT', got {state_abbr!r}")
        county_2020 = validate_county_fips_2020(str(raw["county_fips_2020"]))
        county_2022 = validate_county_fips_2022(str(raw["county_fips_2022"]))
        town_2020 = validate_ct_town_fips(str(raw["ct_town_fips"]), expected_county=county_2020)
        # RefSpec ct-town-fips rule: 2022+ COUSUB code replaces legacy 5-digit county prefix with
        # the Planning Region prefix while preserving the exact 5-digit FIPS 55 town suffix.
        town_2022 = validate_ct_town_fips(county_2022 + town_2020[5:], expected_county=county_2022)

        prior_region = town_to_region.get(town_2020)
        if prior_region is not None and prior_region != county_2022:
            raise ValueError(
                f"CT town {town_2020!r} maps to inconsistent Planning Regions: {prior_region!r} vs {county_2022!r}"
            )
        town_to_region[town_2020] = county_2022

        key = (congress, district_geoid, town_2020)
        if key in seen_keys:
            raise ValueError(f"Duplicate ct_town_bridge key: {key!r}")
        seen_keys.add(key)

        arealand_cd = _check_nonnegative_int(raw["arealand_cd"], "arealand_cd")
        arealand_town = _check_nonnegative_int(raw["arealand_cousub"], "arealand_cousub")
        arealand_part = _check_nonnegative_int(raw["arealand_part"], "arealand_part")
        areawater_part = _check_nonnegative_int(raw["areawater_part"], "areawater_part")

        town_share = _check_ratio(raw["town_land_share_in_cd"], "town_land_share_in_cd")
        cd_share = _check_ratio(raw["cd_land_share_from_town"], "cd_land_share_from_town")

        if arealand_town > 0 and abs(town_share - (arealand_part / arealand_town)) > tolerance:
            raise ValueError(
                f"ct_town_bridge town_land_share_in_cd mismatch on {key!r}: "
                f"reported={town_share:.6f}, area_ratio={arealand_part / arealand_town:.6f}"
            )
        if arealand_cd > 0 and abs(cd_share - (arealand_part / arealand_cd)) > tolerance:
            raise ValueError(
                f"ct_town_bridge cd_land_share_from_town mismatch on {key!r}: "
                f"reported={cd_share:.6f}, area_ratio={arealand_part / arealand_cd:.6f}"
            )

        town_share_sums[town_2020] += town_share
        cd_share_sums[district_geoid] += cd_share
        agg_key = (congress, district_geoid, county_2022)
        ct_agg_areas[agg_key][0] += arealand_part
        ct_agg_areas[agg_key][1] += areawater_part
        planning_regions.add(county_2022)
        legacy_counties.add(county_2020)

        rows.append({
            "congress": congress,
            "state_fips": "09",
            "state_abbr": "CT",
            "congressional_district": district_geoid[2:],
            "district_geoid": district_geoid,
            "cd_name": str(raw["cd_name"]).strip(),
            "ct_town_fips_2020": town_2020,
            "ct_town_fips_2022": town_2022,
            "town_name": str(raw["town_name"]).strip(),
            "county_geoid_2020": county_2020,
            "county_geoid": county_2022,
            "arealand_cd_sqm": arealand_cd,
            "arealand_town_sqm": arealand_town,
            "arealand_part_sqm": arealand_part,
            "areawater_part_sqm": areawater_part,
            "town_land_share_in_cd": town_share,
            "cd_land_share_from_town": cd_share,
            "is_split_town": town_counts[town_2020] > 1,
            "source_sha256": verified.sha256,
            "raw_source_sha256": raw_sha,
            "geography_authority": GEOGRAPHY_AUTHORITY,
        })

    if not rows:
        raise ValueError(f"{verified.path.name} produced zero rows")

    max_town_dev = 0.0
    for town_2020, total in town_share_sums.items():
        dev = abs(total - 1.0)
        if dev > tolerance:
            raise ValueError(
                f"ct_town_bridge land share conservation failure for town={town_2020}: sum={total:.6f}"
            )
        max_town_dev = max(max_town_dev, dev)

    max_cd_dev = 0.0
    for district_geoid, total in cd_share_sums.items():
        dev = abs(total - 1.0)
        if dev > tolerance:
            raise ValueError(
                f"ct_town_bridge cd_land_share_from_town conservation failure for district={district_geoid}: sum={total:.6f}"
            )
        max_cd_dev = max(max_cd_dev, dev)

    rows.sort(key=lambda r: (r["congress"], r["district_geoid"], r["ct_town_fips_2020"]))
    write_rows(rows, destination, CT_TOWN_BRIDGE_SCHEMA)
    audit = {
        "rows": len(rows),
        "distinct_towns": len(town_share_sums),
        "split_towns": sum(1 for c in town_counts.values() if c > 1),
        "legacy_counties": len(legacy_counties),
        "planning_regions": len(planning_regions),
        "max_town_share_deviation": max_town_dev,
        "max_cd_share_deviation": max_cd_dev,
        "output_bytes": destination.stat().st_size,
        "source_sha256": verified.sha256,
    }
    return audit, {k: (v[0], v[1]) for k, v in ct_agg_areas.items()}


def build_geo_crosswalks(
    *,
    zip_cd119_source: Path,
    zip_tract_source: Path,
    census_blocks_sources: dict[int, Path],
    zip_county_source: Path,
    zip_cbsa_source: Path,
    cd119_county_source: Path,
    ct_town_bridge_source: Path,
    output_dir: Path,
    published_dir: Path | None = None,
    expected_hud_period: str | None = None,
    max_family_bytes: int = MAX_FAMILY_BYTES,
) -> tuple[dict[str, Path], dict[str, VerifiedCorpusFile], dict[str, Any]]:
    """Verify local inputs, build every table atomically, and enforce the family size ceiling."""
    if isinstance(max_family_bytes, bool) or not isinstance(max_family_bytes, int) or max_family_bytes <= 0:
        raise ValueError(f"max_family_bytes must be a positive integer, got {max_family_bytes!r}")
    if expected_hud_period is not None and not re.fullmatch(r"[0-9]{4}Q[1-4]", expected_hud_period):
        raise ValueError(f"expected_hud_period must match YYYYQ[1-4], got {expected_hud_period!r}")

    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    verified = {
        ZIP_CD119_TABLE: verify_corpus_file(zip_cd119_source),
        ZIP_TRACT_INPUT: verify_corpus_file(zip_tract_source),
        ZIP_COUNTY_TABLE: verify_corpus_file(zip_county_source),
        ZIP_CBSA_TABLE: verify_corpus_file(zip_cbsa_source),
        CD119_COUNTY_TABLE: verify_corpus_file(cd119_county_source),
        CT_TOWN_BRIDGE_TABLE: verify_corpus_file(ct_town_bridge_source),
    }
    if set(census_blocks_sources) != set(CONGRESSES):
        raise ValueError(f"Expected Census blocks for Congresses {CONGRESSES}, got {sorted(census_blocks_sources)}")
    census_blocks = {congress: verify_corpus_file(census_blocks_sources[congress]) for congress in CONGRESSES}
    verified.update({CENSUS_BLOCKS_INPUTS[congress]: file for congress, file in census_blocks.items()})

    with TemporaryDirectory(dir=output_dir) as scratch:
        scratch_dir = Path(scratch)
        tmp_paths = {name: scratch_dir / f"{name}.parquet" for name in TABLES}
        cd119_audit, cd119_ct_areas = _build_cd119_county_table(
            verified[CD119_COUNTY_TABLE], destination=tmp_paths[CD119_COUNTY_TABLE]
        )
        ct_audit, ct_town_agg_areas = _build_ct_town_bridge_table(
            verified[CT_TOWN_BRIDGE_TABLE], destination=tmp_paths[CT_TOWN_BRIDGE_TABLE]
        )
        if cd119_ct_areas != ct_town_agg_areas:
            raise ValueError(
                "Cross-table Connecticut bridge mismatch: geo_cd119_ct_town_bridge land/water area sums "
                "do not match via_ct_town_bridge rows in geo_cd119_county"
            )

        zip_cd119_audit, zip_districts_audit = _build_zip_district_tables(
            verified[ZIP_CD119_TABLE],
            verified[ZIP_TRACT_INPUT],
            verified[ZIP_COUNTY_TABLE],
            census_blocks,
            cd119_destination=tmp_paths[ZIP_CD119_TABLE],
            districts_destination=tmp_paths[ZIP_DISTRICTS_TABLE],
            published_dir=published_dir,
            expected_period=expected_hud_period,
        )
        audits = {
            ZIP_CD119_TABLE: zip_cd119_audit,
            ZIP_DISTRICTS_TABLE: zip_districts_audit,
            ZIP_COUNTY_TABLE: _build_hud_zip_table(
                verified[ZIP_COUNTY_TABLE],
                kind="zip_county",
                destination=tmp_paths[ZIP_COUNTY_TABLE],
                expected_period=expected_hud_period,
            ),
            ZIP_CBSA_TABLE: _build_hud_zip_table(
                verified[ZIP_CBSA_TABLE],
                kind="zip_cbsa",
                destination=tmp_paths[ZIP_CBSA_TABLE],
                expected_period=expected_hud_period,
            ),
            CD119_COUNTY_TABLE: cd119_audit,
            CT_TOWN_BRIDGE_TABLE: ct_audit,
        }

        total_bytes = sum(tmp_paths[name].stat().st_size for name in TABLES)
        if total_bytes > max_family_bytes:
            raise ValueError(
                f"geo-crosswalks published family size {total_bytes:,} B exceeds {max_family_bytes:,} B ceiling"
            )

        final_paths: dict[str, Path] = {}
        for name in TABLES:
            dest = output_dir / f"{name}.parquet"
            tmp_paths[name].replace(dest)
            final_paths[name] = dest

    summary = {
        "family": FAMILY,
        "total_bytes": total_bytes,
        "max_family_bytes": max_family_bytes,
        "ratio_sum_tolerance": RATIO_SUM_TOLERANCE,
        "geography_authority": GEOGRAPHY_AUTHORITY,
        "tables": audits,
    }
    return final_paths, verified, summary
