"""Build one local generation from the pinned, private Wave B-1 archive.

Given an authorized read-only S3 client for the private bucket and a fresh path::

    from spicy_regs.sources.wave_b1 import s3_fetcher
    paths = build_accountability_wave_b1(s3_fetcher(client), output_dir)

The directory also contains a draft ODCS schema. This builder does no publication or catalog updates.
"""

from __future__ import annotations

import csv
import io
import re
from collections.abc import Iterator
from dataclasses import replace
from decimal import Decimal
from functools import partial
from itertools import batched
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import BinaryIO

import pyarrow as pa
import pyarrow.parquet as pq
from spicy_docs.sources import census_gov_units, college_scorecard, fjc_idb, house_earmarks, openfema

from spicy_regs.native_types import extra_field_checker
from spicy_regs.parquet_layout import BufferedParquetWriter
from spicy_regs.parquet_rows import str_or_none
from spicy_regs.schemas.accountability_wave_b1 import (
    FJC_FIELDS,
    IRS_MEASURES,
    JOIN_DEFINITIONS,
    SCHEMAS,
    write_contract,
)
from spicy_regs.sources import wave_b1
from spicy_regs.transforms.build_geo_crosswalks import (
    VALID_STATE_ABBRS,
    validate_county_fips_2022,
    validate_state_abbr,
    validate_state_fips,
)


def _state(value) -> str | None:
    code = str(value or "").strip().upper()
    return code if code in VALID_STATE_ABBRS else None


def _county(state, county) -> str | None:
    """Leave statewide, missing and historical codes unlinked. Retain the two source fields."""
    if not re.fullmatch(r"[0-9]{1,2}", str(state)) or not re.fullmatch(r"[0-9]{1,3}", str(county)):
        return None
    try:
        return validate_county_fips_2022(str(state).zfill(2) + str(county).zfill(3))
    except ValueError:
        return None


def _zip5(value: str) -> str | None:
    match = re.fullmatch(r"([0-9]{5})(?:-?[0-9]{4})?", value.strip())
    return match[1] if match and match[1] not in {"00000", "99999"} else None


def _house(row, kind):
    f = row.fields
    district = re.fullmatch(r"([A-Z]{2})-?([0-9]{1,2})", (f["district"] or "").strip())
    state = _state(district[1] if district else f["state"])
    return {
        "source_sheet": row.sheet,
        "kind": kind,
        "fiscal_year": 2027,
        "member": f["member"],
        "party": f["party"],
        "district_raw": f["district"],
        "state_abbr": state,
        "cd_code": district[2].zfill(2) if district and state else None,
        "agency_name": f["agency"],
        "recipient_name": f["recipient"],
        "project": f["project"],
        "location": f.get("location"),
        "subcommittee": f.get("subcommittee"),
        "bill": f.get("bill"),
        "account": f.get("account"),
        "amount": Decimal(str(f["amount"])),
    }


def _assistance_rows(stream, source):
    """The J2 v2 snapshot contains FEMA codes 1001 (MP) and 1003 (AS), outside the wheel's FIPS grammar.

    Feed bounded batches to the same reader with just those non-FIPS cells null for its county calculation.
    Restore the original values for provenance. Every other unexpected code still reaches the strict reader.
    """
    parquet = pq.ParquetFile(stream, pre_buffer=False)
    columns = [
        "disasterNumber",
        "applicantId",
        "stateAbbreviation",
        "stateNumberCode",
        "countyCode",
        "pwNumber",
        "projectAmount",
        "federalShareObligated",
        "totalObligated",
        "projectStatus",
    ]
    if any(parquet.schema_arrow.names.count(name) != 1 for name in columns):
        raise ValueError("Missing or repeated public assistance column")
    offset = 0
    for batch in parquet.iter_batches(batch_size=16_384, columns=columns, use_threads=False):
        codes = batch.column("stateNumberCode").to_pylist()
        original = {}
        for i, state in enumerate(batch.column("stateAbbreviation").to_pylist()):
            if (codes[i], state) in {("1001", "MP"), ("1003", "AS")}:
                original[i + 1], codes[i] = codes[i], None
        if original:
            col = batch.schema.get_field_index("stateNumberCode")
            batch = batch.set_column(col, "stateNumberCode", pa.array(codes, type=batch.column(col).type))
        sink = pa.BufferOutputStream()
        pq.write_table(pa.Table.from_batches([batch]), sink, compression="NONE", use_dictionary=False)
        with pa.BufferReader(sink.getvalue()) as part:
            for row in openfema.iter_rows(part, source):
                if row.row_number in original:
                    row.fields["stateNumberCode"] = original[row.row_number]
                yield replace(row, row_number=offset + row.row_number)
        offset += batch.num_rows
    if offset != parquet.metadata.num_rows:
        raise ValueError("Incomplete public assistance input")


def _fema(row):
    f = row.fields
    result = {
        "disaster_number": str_or_none(f["disasterNumber"]),
        "state_raw": f["state"],
        "state_abbr": _state(f["state"]),
    }
    if row.source.dataset == "MissionAssignments":
        return {
            **result,
            "ma_id": str_or_none(f["maId"]),
            "agency_id": str_or_none(f["agencyId"]),
            "ma_amend_number": str_or_none(f["maAmendNumber"]),
            "date_obligated": str_or_none(f["dateObligated"]),
            "obligation_amount": f["obligationAmount"],
            "agency_name": f["agency"],
        }
    declaration = row.source.dataset == "DisasterDeclarationsSummaries"
    state = f["fipsStateCode" if declaration else "stateNumberCode"]
    county = f["fipsCountyCode" if declaration else "countyCode"]
    result.update(
        state_fips_raw=str_or_none(state), county_code_raw=str_or_none(county), county_fips=_county(state, county)
    )
    if declaration:
        return {
            **result,
            "declaration_date": str_or_none(f["declarationDate"]),
            "incident_type": f["incidentType"],
            "designated_area": f["designatedArea"],
        }
    return {
        **result,
        "applicant_id": str_or_none(f["applicantId"]),
        "pw_number": str_or_none(f["pwNumber"]),
        "project_amount": f["projectAmount"],
        "federal_share_obligated": f["federalShareObligated"],
        "total_obligated": f["totalObligated"],
        "project_status": f["projectStatus"],
    }


def _census(row):
    f = row.fields
    return {
        "source_sheet": row.sheet,
        "state_raw": f["STATE"],
        "state_abbr": _state(f["STATE"]),
        "state_fips_raw": str_or_none(f["FIPS_STATE"]),
        "county_code_raw": str_or_none(f["FIPS_COUNTY"]),
        "county_fips": _county(f["FIPS_STATE"], f["FIPS_COUNTY"]),
        **{k.lower(): str_or_none(v) for k, v in f.items() if k not in {"STATE", "FIPS_STATE", "FIPS_COUNTY"}},
    }


def _institution_key(name, value):
    pattern = JOIN_DEFINITIONS[name]["logicalTypeOptions"]["pattern"]
    return value if re.fullmatch(pattern, value) else None


def _college(row):
    f = row.fields
    return {
        "unitid_raw": f["UNITID"],
        "ipeds_unitid": _institution_key("ipeds_unitid", f["UNITID"]),
        "opeid_raw": f["OPEID"],
        "opeid": _institution_key("opeid", f["OPEID"]),
        "institution_name": f["INSTNM"],
        "state_raw": f["STABBR"],
        "state_abbr": _state(f["STABBR"]),
        "zip_raw": f["ZIP"],
        "zip5": _zip5(f["ZIP"]),
        **{k.lower(): v for k, v in f.items() if k not in {"UNITID", "OPEID", "INSTNM", "STABBR", "ZIP"}},
    }


def _clean_rows(entry: dict, stream: BinaryIO) -> Iterator[dict]:
    dataset = entry["dataset"]
    if dataset == "house_cpf_fy27":
        source = house_earmarks.MANIFEST[2027, entry["role"]]
        records = house_earmarks.iter_rows(stream, fiscal_year=2027, kind=entry["role"])
        project = partial(_house, kind=entry["role"])
    elif dataset == "openfema":
        table = entry["table"]
        source = openfema.SourceFile(
            table, entry["url"], "parquet", openfema.join_keys[table], version=entry["version"]
        )
        reader = _assistance_rows if table == "PublicAssistanceFundedProjectsDetails" else openfema.iter_rows
        records = reader(stream, source)
        project = _fema
    elif dataset == "census_gov_units_2022":
        source = census_gov_units.SOURCE
        records = census_gov_units.iter_rows(stream)
        project = _census
    elif dataset == "ed_college_scorecard_institution":
        source = college_scorecard.SOURCE
        records = college_scorecard.iter_rows(stream)
        project = _college
    else:
        raise ValueError("Unknown clean Wave B-1 source")
    if source.url != entry["url"] or source.classification != wave_b1.CLEAN:
        raise ValueError("Wave B-1 reader differs from original")
    for row in records:
        output = project(row)
        if source.dataset != "PublicAssistanceFundedProjectsDetails":
            output["withheld_fields"] = ",".join(row.withheld_fields)
        yield dict(output, record_number=row.row_number, source_member=source.member or entry["filename"])


def _irs_rows(entry: dict, stream: BinaryIO) -> Iterator[dict]:
    """The wheel has no SOI reader. Require the 2022 numeric layout, including its mixed-case headings."""
    with io.TextIOWrapper(stream, encoding="utf-8-sig", newline="") as text:
        reader = csv.reader(text, strict=True)
        header = [name.lower() for name in next(reader, ())]
        if header != ["statefips", "state", "zipcode", "agi_stub", *IRS_MEASURES]:
            raise ValueError("Unexpected IRS SOI header")
        for number, cells in enumerate(reader, 2):
            if (
                len(cells) != len(header)
                or not re.fullmatch(r"[0-9]{5}", cells[2])
                or cells[3] not in {"1", "2", "3", "4", "5", "6"}
            ):
                raise ValueError(f"Invalid IRS SOI record {number}")
            yield {
                "source_member": entry["filename"],
                "record_number": number,
                "tax_year": 2022,
                "state_fips": validate_state_fips(cells[0]),
                "state_abbr": validate_state_abbr(cells[1]),
                "zip_raw": cells[2],
                "zip5": _zip5(cells[2]),
                "agi_stub": cells[3],
                **{
                    name: Decimal(value) if value else None for name, value in zip(IRS_MEASURES, cells[4:], strict=True)
                },
            }


_CASE_TYPES = {"cv88on.txt": "civil", "cr96on.txt": "criminal", "ap08on.txt": "appellate"}


def _fjc_rows(entry: dict, stream: BinaryIO) -> Iterator[dict]:
    """Only the wheel opens a case table. Reject a mislabelled member before emitting any records."""
    if entry["tier"] != fjc_idb.classification or entry["requires_pii_filter"] is not True:
        raise ValueError("FJC IDB requires the filtered tier")
    with fjc_idb.archive_tables(stream) as (_, members):
        if len(members) != 1:
            raise ValueError("Expected one FJC IDB member")
        member = next(iter(members.values())).filename
        if fjc_idb.ARCHIVES.get(member) != entry["filename"]:
            raise ValueError("Unexpected FJC IDB member")
    case_type = _CASE_TYPES[member]
    for number, fields in enumerate(fjc_idb.iter_zip(stream), 2):
        # spicy-docs#113 restores regex-filtered public DOCKET; keep Wave B-1 schema unchanged until a dedicated schema PR adds it.
        active = {key: val for key, val in fields.items() if key != "DOCKET"}
        if number == 2:
            if "CIRCUIT" not in active or active.keys() - FJC_FIELDS.keys():
                raise ValueError("Unexpected filtered FJC IDB columns")
            columns = [(key, FJC_FIELDS[key]) for key in active]
            if len({dest for _, dest in columns}) != len(columns):
                raise ValueError("Ambiguous filtered FJC IDB columns")
        yield {
            "source_member": member,
            "record_number": number,
            "case_type": case_type,
            **{dest: active[key] for key, dest in columns},
        }


def _table_rows(table: str, files: dict[str, dict], fetch: wave_b1.Fetch) -> Iterator[dict]:
    reader = {"fjc_idb_cases": _fjc_rows, "irs_soi_zip_agi": _irs_rows}.get(table, _clean_rows)
    for name in wave_b1.TABLE_FILES[table]:
        entry = files[name]
        with wave_b1.reassemble(entry, fetch) as stream:
            count = 0
            for count, row in enumerate(reader(entry, stream), 1):
                row.update(source_sha256=entry["archive"]["sha256"], source_url=entry["url"], tier=entry["tier"])
                yield row
            if not count:
                raise ValueError(f"Empty source for {table}")


def _write_staged_table(records: Iterator[dict], path: Path, schema: pa.Schema) -> None:
    """Keep Python batches small while buffering Arrow rows up to the shared row and byte limits."""
    check_fields = extra_field_checker(schema)
    with BufferedParquetWriter(path, schema, compression="zstd") as writer:
        for batch in batched(records, 2_000):
            for row in batch:
                check_fields(row)
            writer.write_table(pa.Table.from_pylist(batch, schema=schema))


def build_accountability_wave_b1(fetch: wave_b1.Fetch, output_dir: Path) -> list[Path]:
    """Install a fresh directory only after all 11 originals and all eight Parquet footers pass."""
    output_dir = Path(output_dir)
    if output_dir.exists() or output_dir.is_symlink():
        raise ValueError("Use a fresh Wave B-1 output directory")
    files = wave_b1.read_manifest(fetch(wave_b1.MANIFEST_KEY))
    output_dir.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=output_dir.parent) as staging:
        directory = Path(staging)
        for name, schema in SCHEMAS.items():
            _write_staged_table(_table_rows(name, files, fetch), directory / f"{name}.parquet", schema)
        write_contract(directory)
        directory.rename(output_dir)
    return [output_dir / f"{name}.parquet" for name in SCHEMAS]
