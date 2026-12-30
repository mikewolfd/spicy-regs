"""Offline J2 archive -> wheel readers -> real Parquet, with no production bucket or source checkout."""

import csv
import hashlib
import io
import json
import zipfile
from decimal import Decimal

import duckdb
import openpyxl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from spicy_docs.sources import census_gov_units, college_scorecard, fjc_idb, house_earmarks

from spicy_regs import odcs_contracts as odcs
from spicy_regs.schemas.accountability_wave_b1 import CONTRACT, IRS_MEASURES, SCHEMAS
from spicy_regs.sources import wave_b1 as archive
from spicy_regs.transforms import build_accountability_wave_b1 as builder
from spicy_regs.transforms.build_accountability_wave_b1 import _clean_rows, build_accountability_wave_b1

PERSON = "Jane Q. Citizen"
REDACTED = "[INDIVIDUAL_REDACTED]"
REQUEST, AWARD = archive.TABLE_FILES["house_cpf_earmarks"]
IRS = "22zpallagi.csv"


def _sha(data):
    return hashlib.sha256(data).hexdigest()


def _encode(value):
    return (json.dumps(value, ensure_ascii=True, sort_keys=True, indent=2, allow_nan=False) + "\n").encode()


def _zip(files):
    result = io.BytesIO()
    with zipfile.ZipFile(result, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for name, body in files.items():
            zf.writestr(name, body)
    return result.getvalue()


def _criminal_zip(data):
    # The real criminal archive uses Deflate64 (method 9). Level zero emits stored
    # blocks, valid in both codecs, so exercise the wheel's actual method 9 reader.
    result = io.BytesIO()
    with zipfile.ZipFile(result, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=0) as zf:
        zf.writestr("cr96on.txt", data)
    raw = bytearray(result.getvalue())
    raw[8] = 9
    raw[raw.index(b"PK\x01\x02") + 10] = 9
    return bytes(raw)


def _workbook(sheets):
    book = openpyxl.Workbook()
    book.remove(book.active)
    for title, rows in sheets.items():
        sheet = book.create_sheet(title)
        for row in rows:
            sheet.append(row)
    result = io.BytesIO()
    book.save(result)
    book.close()
    return result.getvalue()


def _unsafe_xml(workbook, member):
    with zipfile.ZipFile(io.BytesIO(workbook)) as package:
        parts = {name: package.read(name) for name in package.namelist()}
    parts[member] = b'<!DOCTYPE root [<!ENTITY name "Jane Q. Citizen">]><root>&name;</root>'
    return _zip(parts)


def _parquet(rows):
    result = io.BytesIO()
    pq.write_table(pa.Table.from_pylist(rows), result, row_group_size=1)
    return result.getvalue()


def _csv(rows):
    stream = io.StringIO(newline="")
    csv.writer(stream).writerows(rows)
    return stream.getvalue().encode()


def _originals():
    yield (
        "house_cpf_fy27",
        house_earmarks.MANIFEST[2027, "requests"].url,
        {"role": "requests"},
        _workbook(
            {
                "asRequestedCPFs_FY27": [
                    [
                        "Member Lastname",
                        "Member Firstname",
                        "District",
                        "Party",
                        "Subcommittee",
                        "Amount Requested",
                        "Recipient",
                        "Project Description",
                        "Contact name",
                    ],
                    [
                        "Lee",
                        "Alex",
                        "MA1",
                        "I",
                        "Transportation",
                        5000,
                        "City of Boston",
                        "Accessible platforms",
                        PERSON,
                    ],
                    [None] * 9,
                    [
                        "Lee",
                        "Alex",
                        "MA01",
                        "I",
                        "Water",
                        300,
                        PERSON + " <example@example.org>",
                        "Water pipes",
                        PERSON,
                    ],
                ]
            }
        ),
    )
    yield (
        "house_cpf_fy27",
        house_earmarks.MANIFEST[2027, "awards"].url,
        {"role": "awards"},
        _workbook(
            {
                "FY27": [
                    [
                        "Appropriations Bill",
                        "Agency",
                        "Account",
                        "State/Location",
                        "Project",
                        "Location/Recipient",
                        "House Amount",
                        "House Requestor(s)",
                        "Party",
                    ],
                    [
                        "Transit",
                        "Department of Transportation",
                        "Grants",
                        "Boston, MA",
                        "Accessible platforms",
                        "City of Boston",
                        4800.25,
                        "Lee and Brown",
                        "I",
                    ],
                ]
            }
        ),
    )
    for table, version, rows in (
        (
            "DisasterDeclarationsSummaries",
            2,
            [
                dict(
                    disasterNumber=44,
                    state="MA",
                    fipsStateCode="25",
                    fipsCountyCode=1,
                    declarationDate="2022-06-01",
                    incidentType="Flood",
                    designatedArea="Barnstable",
                ),
                dict(
                    disasterNumber=44,
                    state="MA",
                    fipsStateCode="25",
                    fipsCountyCode=0,
                    declarationDate="2022-06-01",
                    incidentType="Flood",
                    designatedArea="Statewide",
                ),
            ],
        ),
        (
            "PublicAssistanceFundedProjectsDetails",
            2,
            [
                dict(
                    disasterNumber=44,
                    applicantId="00123",
                    stateAbbreviation="MA",
                    stateNumberCode="25",
                    countyCode="001",
                    pwNumber=11,
                    projectAmount=101.25,
                    federalShareObligated=75.0,
                    totalObligated=80.0,
                    projectStatus="Open",
                ),
                dict(
                    disasterNumber=45,
                    applicantId="00002",
                    stateAbbreviation="MP",
                    stateNumberCode="1001",
                    countyCode="110",
                    pwNumber=12,
                    projectAmount=200.0,
                    federalShareObligated=150.0,
                    totalObligated=160.0,
                    projectStatus="Open",
                ),
                dict(
                    disasterNumber=46,
                    applicantId="00003",
                    stateAbbreviation="AS",
                    stateNumberCode="1003",
                    countyCode="0",
                    pwNumber=13,
                    projectAmount=300.0,
                    federalShareObligated=250.0,
                    totalObligated=260.0,
                    projectStatus="Open",
                ),
            ],
        ),
        (
            "MissionAssignments",
            3,
            [
                dict(
                    disasterNumber=44,
                    maId="0001",
                    agencyId="DOT",
                    stt="MA",
                    maAmendNumber="01",
                    dateObligated="2022-06-02",
                    obligationAmount=15.5,
                    agency="Department of Transportation",
                ),
                dict(
                    disasterNumber=None,
                    maId="0002",
                    agencyId="EPA",
                    stt="MA",
                    maAmendNumber="00",
                    dateObligated="2022-06-03",
                    obligationAmount=-1.0,
                    agency="EPA",
                ),
            ],
        ),
    ):
        url = f"https://www.fema.gov/api/open/v{version}/{table}.parquet"
        yield "openfema", url, dict(table=table, version=version), _parquet(rows)

    fields = dict(
        CENSUS_ID_PID6="000045",
        CENSUS_ID_GIDID="002345",
        UNIT_NAME="Town of Barnstable",
        STATE="MA",
        FIPS_STATE=25,
        FIPS_COUNTY=1,
        IS_ACTIVE="Y",
    )
    sheets = {
        title: [list(layout), [fields.get(k) for k in layout]] for title, layout in census_gov_units.LAYOUTS.items()
    }
    source = census_gov_units.SOURCE
    yield "census_gov_units_2022", source.url, {}, _zip({source.member: _workbook(sheets)})

    source = college_scorecard.SOURCE
    college = dict(
        UNITID="123456",
        OPEID="00223400",
        STABBR="MA",
        ZIP="02110-1234",
        INSTNM="Bay College",
        UGDS="PrivacySuppressed",
        DEBT_MDN="NULL",
    )
    branch = dict(college, UNITID="12345601", OPEID="NULL", ZIP="NULL")
    csv_data = _csv(
        [
            list(college_scorecard.COLUMNS),
            *([row.get(k) for k in college_scorecard.COLUMNS] for row in (college, branch)),
        ]
    )
    yield "ed_college_scorecard_institution", source.url, {}, _zip({source.member: csv_data})

    header = ["STATEFIPS", "STATE", "zipcode", "agi_stub", *(k.upper() for k in IRS_MEASURES)]
    values = [dict(n1="120.0000", a00100="1542.5000", a12000="20").get(k, "0") for k in IRS_MEASURES]
    yield (
        "irs_soi_zip_agi_2022",
        "https://www.irs.gov/pub/irs-soi/" + IRS,
        {},
        _csv(
            [
                header,
                ["25", "MA", "02110", "1", *values],
                ["25", "MA", "00000", "1", *values],
                ["25", "MA", "99999", "1", *values],
            ]
        ),
    )

    civil = (
        "CIRCUIT\tDISTRICT\tOFFICE\tPLT\tDEF\tFILEJUDG\tTERMJUDG\tNOS\tFILEDATE\tTERMDATE\tDISP\tDOCKET\tEXTRA\n"
        f"01\t02\t3\t{PERSON}\tBay Transit LLC\t0042\t0051\t440\t01/02/2022\t02/03/2023\t2\t{PERSON}\t{PERSON}\n"
        f"01\t02\t3\tUnited States\t{PERSON} d/b/a Bay Transit LLC\t{PERSON}\t0051\t440\t{PERSON}\t\t1\tA1\t\n"
    )
    criminal = (
        "CIRCUIT\tDISTRICT\tOFFICE\tNAME\tFCOUNSEL\tTCOUNSEL\tFJUDGE\tTJUDGE\tDISP1\tDISP5\tFILEDATE\tTERMDATE\n"
        f"02\t03\t2\t{PERSON}\t{PERSON}\t{PERSON}\t0043\t0052\t9\t5\t20220412\t20230510\n"
    )
    appeals = (
        "CIRCUIT\tAPPELLAN\tAPPELLEE\tDDIST\tDOFFICE\tDJUDGE\tJDGCODE1\tJDGCODE3\tDKTDATE\tDISP\tOUTCOME\n"
        f"03\t{PERSON}\tDepartment of Justice\t03\t2\t0053\tJ5\tJ6\t2022-03-01\t3\t2\n"
    )
    for member, data in (("cv88on.txt", civil), ("cr96on.txt", criminal), ("ap08on.txt", appeals)):
        payload = _criminal_zip(data) if member == "cr96on.txt" else _zip({member: data})
        yield "fjc_idb", fjc_idb.BASE_URL + fjc_idb.ARCHIVES[member], {}, payload


def _proof(key, data):
    return dict(
        key=key,
        bytes=len(data),
        sha256=_sha(data),
        readback_sha256=_sha(data),
        get_http_status=200,
        metadata_verified=True,
    )


class Bucket:
    """Mirror J2's entry/archive/sidecar split. The S3 mock has no list or write operations."""

    def __init__(self, overrides=None):
        self.objects = {}
        self.reads = []
        self.entries = {}
        for dataset, url, extra, data in _originals():
            name = url.rsplit("/", 1)[1]
            self._add(dataset, url, extra, (overrides or {}).get(name, data))

    def _add(self, dataset, url, extra, data):
        name = url.rsplit("/", 1)[1]
        court = dataset == "fjc_idb"
        tier = archive.FILTERED if court else archive.CLEAN
        storage = archive.PRIVATE if court else tier
        base = f"{archive.PREFIX}{storage}/{dataset}/{_sha(data)}/{name}"
        parts = []
        for index, start in enumerate(range(0, len(data), 2048), 1):
            key = base + f".part{index:04d}"
            self.objects[key] = block = data[start : start + 2048]
            parts.append(dict(_proof(key, block), index=index, offset=start))
        flags = dict(tier=tier, requires_pii_filter=court, public_export_enabled=False)
        pin = dict(sha256=_sha(data), bytes=len(data))
        side_key = base + ".parts.json"
        self.objects[side_key] = side = _encode(
            dict(
                **pin,
                **flags,
                source_url=url,
                parts=[
                    {k: p[k] for k in ("key", "index", "offset", "bytes", "sha256", "readback_sha256")} for p in parts
                ],
                assembly="Concatenate the parts in ascending index order without decoding or recompressing.",
            )
        )
        self.entries[name] = dict(
            dataset=dataset,
            url=url,
            filename=name,
            valid=True,
            expected_bytes=len(data),
            storage_tier=storage,
            verified_source=pin,
            archive=dict(**pin, state="ARCHIVED", parts=parts, sidecar=_proof(side_key, side)),
            **flags,
            **extra,
        )

    def pin(self, monkeypatch, reverse=False):
        entries = list(self.entries.values())
        manifest: dict = dict(
            bucket=archive.BUCKET,
            prefix=archive.PREFIX,
            manifest_key=archive.MANIFEST_KEY,
            public_export_enabled=False,
            uploaded_files=len(entries),
            uploaded_bytes=sum(e["archive"]["bytes"] for e in entries),
            uploaded_parts=sum(len(e["archive"]["parts"]) for e in entries),
            upload_status="PARTIAL",
            entries=[*entries, dict(filename="complaints.csv.zip", valid=False, archive={"state": "SOURCE_REFUSED"})],
        )
        if reverse:
            manifest["entries"].reverse()
        self.objects[archive.MANIFEST_KEY] = data = _encode(manifest)
        monkeypatch.setattr(archive, "MANIFEST_SHA256", _sha(data))
        return archive.s3_fetcher(self)

    def get_object(self, *, Bucket, Key):
        assert Bucket == "spicy-regs-raw"
        self.reads.append(Key)
        return {"Body": io.BytesIO(self.objects[Key])}


@pytest.fixture(scope="module")
def generation(tmp_path_factory):
    bucket = Bucket()
    out = tmp_path_factory.mktemp("wave") / "tables"
    with pytest.MonkeyPatch.context() as patch:
        paths = build_accountability_wave_b1(bucket.pin(patch), out)
    return bucket, out, paths


@pytest.fixture(scope="module")
def tables(generation):
    return {path.stem: pq.read_table(path).to_pylist() for path in generation[2]}


def test_eleven_sources_to_eight_deterministic_tables_and_odcs(generation, tmp_path, monkeypatch):
    bucket, out, paths = generation
    assert sorted(bucket.reads) == sorted(bucket.objects)
    assert len(bucket.entries) == 11
    assert {p.stem for p in paths} == set(SCHEMAS) == set(archive.TABLE_FILES)
    contract = json.loads((out / CONTRACT).read_bytes())
    assert contract["domain"] == "spicygov" and contract["status"] == "draft"
    assert odcs.validate_odcs_v320_contract(contract) == []
    assert odcs.contract_declared_schemas(contract) == SCHEMAS
    for table in contract["schema"]:
        keys = {p["name"]: p for p in table["properties"] if p.get("primaryKey")}
        assert {"source_sha256", "source_member", "record_number"} <= keys.keys()
        assert all(prop.get("required") is True for prop in keys.values())
        if table["name"] in {"house_cpf_earmarks", "census_gov_units"}:
            assert keys["source_sheet"]["primaryKeyPosition"] == 3
    concepts = {
        prop["name"]: item["value"]
        for table in contract["schema"]
        for prop in table["properties"]
        for item in prop.get("customProperties", [])
        if item["vendor"] == "ddk" and item["property"] == "concept"
    }
    assert concepts["county_fips"] == "urn:ddk:geography:concept:county-fips-2022"
    assert concepts["state_abbr"] == "urn:ddk:geography:concept:state-abbr"
    assert concepts["ipeds_unitid"] == "urn:ddk:education:concept:ipeds-unitid"
    for path in paths:
        table = pq.read_table(path)
        assert table.schema == SCHEMAS[path.stem]
        rows = table.to_pylist()
        expected = [bucket.entries[name] for name in archive.TABLE_FILES[path.stem]]
        assert list(dict.fromkeys(row["source_url"] for row in rows)) == [e["url"] for e in expected]
        identities = set()
        for row in rows:
            entry = next(e for e in expected if e["url"] == row["source_url"])
            assert row["source_sha256"] == entry["verified_source"]["sha256"]
            assert row["tier"] == (
                "public_release_after_pii_filter" if path.stem == "fjc_idb_cases" else "public_release_clean"
            )
            assert row["source_member"] and row["record_number"] > 0
            identities.add((row["source_sha256"], row["source_member"], row.get("source_sheet"), row["record_number"]))
        assert len(identities) == len(rows)
        assert PERSON not in str(rows) and PERSON.encode() not in path.read_bytes()

    second = tmp_path / "second"
    build_accountability_wave_b1(bucket.pin(monkeypatch, reverse=True), second)
    assert {p.name: p.read_bytes() for p in out.iterdir()} == {p.name: p.read_bytes() for p in second.iterdir()}


def test_duckdb_joins_on_parquet_keys_exclude_summary_and_unlinked_rows(generation):
    with duckdb.connect() as con:
        for path in generation[2]:
            con.read_parquet(str(path)).create_view(path.stem)
        projects = con.execute("""
            SELECT applicant_id, designated_area
            FROM openfema_public_assistance
            JOIN openfema_disasters USING (disaster_number, county_fips)
        """).fetchall()
        institutions = con.execute("""
            SELECT ipeds_unitid, agi_stub
            FROM college_scorecard_institutions
            JOIN irs_soi_zip_agi USING (state_abbr, zip5)
        """).fetchall()
    assert projects == [("00123", "Barnstable")]
    assert institutions == [("123456", "1")]


def test_small_transformation_batches_share_a_row_group_and_keep_dictionary_defaults(tmp_path, monkeypatch):
    civil = "CIRCUIT\tPLT\n" + "01\tUnited States\n" * 4001
    bucket = Bucket({"cv88on_0.zip": _zip({"cv88on.txt": civil})})
    out = tmp_path / "tables"
    build_accountability_wave_b1(bucket.pin(monkeypatch), out)
    with pq.ParquetFile(out / "fjc_idb_cases.parquet") as cases:
        assert cases.metadata.num_row_groups == 1
        group = cases.metadata.row_group(0)
        assert group.num_rows == 4003
        assert group.column(cases.schema_arrow.get_field_index("circuit")).has_dictionary_page
        assert not group.column(cases.schema_arrow.get_field_index("source_sha256")).has_dictionary_page
        assert cases.read(columns=["record_number"])["record_number"].to_pylist() == [*range(2, 4003), 2, 2]


def test_unclassified_field_after_buffering_aborts_the_generation(tmp_path, monkeypatch):
    def rows(table, files, fetch):
        row = dict(
            source_member=REQUEST,
            source_url="fixture",
            source_sha256="a" * 64,
            tier=archive.CLEAN,
            source_sheet="FY27",
            record_number=2,
        )
        for number in range(2, 2002):
            yield dict(row, record_number=number)
        yield dict(row, unreviewed=PERSON)

    monkeypatch.setattr(builder, "_table_rows", rows)
    with pytest.raises(ValueError, match="unclassified fields"):
        build_accountability_wave_b1(Bucket().pin(monkeypatch), tmp_path / "new")
    assert not list(tmp_path.iterdir())


# Exact require_exact_header sequences from the pinned J2 court_filter. No live case data.
_J2_HEADERS = {
    "cv88on_0.zip": """
        CIRCUIT DISTRICT OFFICE DOCKET ORIGIN FILEDATE FDATEUSE JURIS NOS TITL SECTION SUBSECT RESIDENC JURY
        CLASSACT DEMANDED FILEJUDG FILEMAG COUNTY ARBIT MDLDOCK PLT DEF TRANSDAT TRANSOFF TRANSDOC TRANSORG TERMDATE
        TDATEUSE TRCLACT TERMJUDG TERMMAG PROCPROG DISP NOJ AMTREC JUDGMENT DJOINED PRETRIAL TRIBEGAN TRIALEND
        TRMARB PROSE IFP STATUSCD TAPEYEAR
    """.split(),
    "cr96on_0.zip": """
        FISCALYR CIRCUIT DISTRICT OFFICE DOCKET DEFNO CTDEF NAME REOPSEQ TYPEREG TYPETRN TYPEMAG DEFLGKY CASLGKY
        MAGDOCK MAGDEF STATUSCD FUGSTAT FGSTRTDATE FGENDDATE FILEDATE PROCDATE PROCCD APPDATE APPCD FJUDGE FCOUNSEL
        FTITLE1 FOFFLVL1 FOFFCD1 D2FOFFCD1 FSEV1 FTITLE2 FOFFLVL2 FOFFCD2 D2FOFFCD2 FSEV2 FTITLE3 FOFFLVL3 FOFFCD3
        D2FOFFCD3 FSEV3 FTITLE4 FOFFLVL4 FOFFCD4 D2FOFFCD4 FSEV4 FTITLE5 FOFFLVL5 FOFFCD5 D2FOFFCD5 FSEV5 COUNTY
        TRANDIST TRANOFF TRANDOCK TRANDEF UPDATE DISPDATE SENTDATE TERMDATE INT1 INT2 INT3 TERMOFF TJUDGE TCOUNSEL
        TTITLE1 TOFFLVL1 TOFFCD1 D2TOFFCD1 TSEV1 DISP1 PRISTIM1 PRISCD1 PROBMON1 PROBCD1 SUPVREL1 FINEAMT1 TTITLE2
        TOFFLVL2 TOFFCD2 D2TOFFCD2 TSEV2 DISP2 PRISTIM2 PRISCD2 PROBMON2 PROBCD2 SUPVREL2 FINEAMT2 TTITLE3 TOFFLVL3
        TOFFCD3 D2TOFFCD3 TSEV3 DISP3 PRISTIM3 PRISCD3 PROBMON3 PROBCD3 SUPVREL3 FINEAMT3 TTITLE4 TOFFLVL4 TOFFCD4
        D2TOFFCD4 TSEV4 DISP4 PRISTIM4 PRISCD4 PROBMON4 PROBCD4 SUPVREL4 FINEAMT4 TTITLE5 TOFFLVL5 TOFFCD5 D2TOFFCD5
        TSEV5 DISP5 PRISTIM5 PRISCD5 PROBMON5 PROBCD5 SUPVREL5 FINEAMT5 PRISTOT PROBTOT FINETOT CTFILTRN CTFIL
        CTFILWOR CTFILR CTTRTRN CTTR CTTRWOR CTTRR CTPN CTPNWOF SOURCE VER LOADDATE TAPEYEAR
    """.split(),
    "ap08on.zip": """
        CIRCUIT DOCKET REOPEN DKTDATE USAPT APPELLAN USAPE APPELLEE APPTYPE ORGPROC AGENCY JURIS NOS OFFENSE DCIRC
        DDIST DOFFICE DDOCKET DDEFNUM FEDCAP DDKTDATE APPDATE TRANSDATE TRANSCODE DJUDGE FILEFEE DISP OUTCOME
        PROCTERM METHOD PUBSTAT OPDISP JOINAPP CONSDKT CRECDATE BRFILED SUBDATE HEARDATE JUDGDATE OPINION JDGCODE1
        JDG1INV JDGCODE2 JDG2INV JDGCODE3 JDG3INV TAPEYEAR PROSEFLE PROSETRM STATUSCD ENBANC TRMTYPE TORPROCSUB
        TRMFEE
    """.split(),
}


def test_every_non_circuit_cell_in_the_full_j2_court_layouts_is_filtered(tmp_path, monkeypatch):
    assert [len(columns) for columns in _J2_HEADERS.values()] == [46, 144, 54]
    originals = {}
    placements = 0
    for member, name in fjc_idb.ARCHIVES.items():
        header = _J2_HEADERS[name]
        cells = ["01" if field == "CIRCUIT" else PERSON for field in header]
        placements += cells.count(PERSON)
        text = "\t".join(header) + "\n" + "\t".join(cells) + "\n"
        originals[name] = _criminal_zip(text) if member == "cr96on.txt" else _zip({member: text})
    assert placements == 241
    out = tmp_path / "tables"
    build_accountability_wave_b1(Bucket(originals).pin(monkeypatch), out)
    path = out / "fjc_idb_cases.parquet"
    rows = pq.read_table(path).to_pylist()
    assert [(r["case_type"], r["circuit"]) for r in rows] == [("civil", "01"), ("criminal", "01"), ("appellate", "01")]
    assert PERSON not in str(rows) and PERSON.encode() not in path.read_bytes()
    assert rows[0]["plaintiff_name"] == rows[0]["defendant_name"] == rows[0]["docket"] == REDACTED
    assert rows[1]["defendant_name"] is None and rows[1]["docket"] == REDACTED
    assert rows[2]["appellant_name"] == rows[2]["appellee_name"] == rows[2]["docket"] == REDACTED


def test_requests_and_awards_preserve_worksheet_positions_and_withholding(tables):
    first, withheld, award = tables["house_cpf_earmarks"]
    assert [r["record_number"] for r in (first, withheld, award)] == [2, 4, 2]
    assert (first["kind"], first["member"], first["state_abbr"], first["cd_code"]) == (
        "requests",
        "Lee, Alex",
        "MA",
        "01",
    )
    assert first["agency_name"] is None and first["recipient_name"] == "City of Boston"
    assert withheld["withheld_fields"] == "recipient" and withheld["recipient_name"] is None
    assert (award["kind"], award["amount"], award["cd_code"]) == ("awards", Decimal("4800.25"), None)


def test_fema_and_census_join_only_on_usable_codes(tables):
    award = tables["house_cpf_earmarks"][-1]
    disaster, statewide = tables["openfema_disasters"]
    project, marianas, samoa = tables["openfema_public_assistance"]
    assert [
        (r["record_number"], r["state_abbr"], r["state_fips_raw"], r["county_code_raw"], r["county_fips"])
        for r in (marianas, samoa)
    ] == [(2, "MP", "1001", "110", None), (3, "AS", "1003", "0", None)]
    mission, unlinked = tables["openfema_mission_assignments"]
    assert disaster["record_number"] == 1 and statewide["record_number"] == 2
    assert statewide["county_code_raw"] == "0" and statewide["county_fips"] is None
    assert project["applicant_id"] == "00123" and project["project_amount"] == 101.25
    assert project["disaster_number"] == disaster["disaster_number"] == mission["disaster_number"] == "44"
    assert mission["agency_name"] == award["agency_name"] == "Department of Transportation"
    assert unlinked["disaster_number"] is None and unlinked["obligation_amount"] == -1
    units = tables["census_gov_units"]
    assert [u["source_sheet"] for u in units] == list(census_gov_units.LAYOUTS)
    assert units[0]["source_member"] == "Govt_Units_2022_Final.xlsx" and units[0]["census_id_pid6"] == "000045"
    assert units[0]["county_fips"] == project["county_fips"] == disaster["county_fips"] == "25001"


def test_scorecard_and_income_keep_leading_zeroes_suppression_and_summaries(tables):
    college, branch = tables["college_scorecard_institutions"]
    assert branch["unitid_raw"] == "12345601" and branch["opeid_raw"] == "NULL"
    assert branch["ipeds_unitid"] is branch["opeid"] is branch["zip5"] is None
    assert (college["ipeds_unitid"], college["opeid"], college["ugds"]) == ("123456", "00223400", "PrivacySuppressed")
    assert college["debt_mdn"] == "NULL" and college["source_member"] == college_scorecard.SOURCE.member
    income, overall, other = tables["irs_soi_zip_agi"]
    assert income["zip5"] == college["zip5"] == "02110" and income["state_abbr"] == college["state_abbr"] == "MA"
    assert (income["n1"], income["a00100"], income["a12000"], income["agi_stub"]) == (120, Decimal("1542.5"), 20, "1")
    assert overall["zip_raw"] == "00000" and other["zip_raw"] == "99999"
    assert overall["zip5"] is other["zip5"] is None


def test_filtered_case_rows_retain_only_approved_parties_and_case_facts(tables):
    civil, mixed, criminal, appeal = tables["fjc_idb_cases"]
    assert [r["source_member"] for r in (civil, mixed, criminal, appeal)] == [
        "cv88on.txt",
        "cv88on.txt",
        "cr96on.txt",
        "ap08on.txt",
    ]
    assert [r["record_number"] for r in (civil, mixed, criminal, appeal)] == [2, 3, 2, 2]
    assert (civil["plaintiff_name"], civil["defendant_name"], civil["docket"]) == (
        REDACTED,
        "Bay Transit LLC",
        REDACTED,
    )
    assert (civil["circuit"], civil["district"], civil["office"], civil["nature_of_suit"]) == ("01", "02", "3", "440")
    assert (civil["filing_date"], civil["termination_date"], civil["disposition"]) == ("01/02/2022", "02/03/2023", "2")
    assert mixed["plaintiff_name"] == "United States"
    assert mixed["defendant_name"] == mixed["filing_date"] == mixed["filing_judge_code"] == REDACTED
    assert mixed["docket"] == "A1"
    assert criminal["defendant_name"] is None and criminal["docket"] is None and criminal["case_type"] == "criminal"
    assert (criminal["filing_judge_code"], criminal["termination_judge_code"]) == ("0043", "0052")
    assert (criminal["disposition_1"], criminal["disposition_5"]) == ("9", "5")
    assert (appeal["appellant_name"], appeal["appellee_name"], appeal["docket"]) == (
        REDACTED,
        "Department of Justice",
        None,
    )
    assert (appeal["district_judge_code"], appeal["judge_code_3"], appeal["outcome"]) == ("0053", "J6", "2")
    assert not {"name", "fcounsel", "tcounsel", "defno", "address", "extra", "raw_fields_json"} & civil.keys()


@pytest.mark.parametrize("bad_col", ["NAME", "FCOUNSEL", "TCOUNSEL", "DEFNO", "ADDRESS", "EXTRA", "docket"])
def test_fjc_rows_rejects_unexpected_or_lowercase_columns(monkeypatch, bad_col):
    entry = {
        "filename": "cv88on_0.zip",
        "tier": fjc_idb.classification,
        "requires_pii_filter": True,
    }
    monkeypatch.setattr(
        fjc_idb,
        "iter_zip",
        lambda _stream: iter([{"CIRCUIT": "01", "DOCKET": "2:22-cv-00123", bad_col: "bad"}]),
    )
    stream = io.BytesIO(_zip({"cv88on.txt": "CIRCUIT\tDOCKET\n01\t2:22-cv-00123\n"}))
    with pytest.raises(ValueError, match="Unexpected filtered FJC IDB columns"):
        list(builder._fjc_rows(entry, stream))


@pytest.mark.parametrize("member", ["xl/workbook.xml", "xl/worksheets/sheet1.xml", "_rels/.rels"])
def test_house_dtd_is_rejected_before_publication(tmp_path, monkeypatch, member):
    original = next(_originals())[-1]
    bucket = Bucket({REQUEST: _unsafe_xml(original, member)})
    with pytest.raises(ValueError, match="unsafe workbook XML"):
        build_accountability_wave_b1(bucket.pin(monkeypatch), tmp_path / "new")
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("defect", ["wrong-member", "width", "duplicate", "binary", "xml", "empty"])
def test_late_court_refusal_installs_no_partial_tables(tmp_path, monkeypatch, defect):
    malformed = {
        "wrong-member": _zip({"cv88on.txt": "CIRCUIT\tPLT\n01\t" + PERSON}),
        "width": _zip({"ap08on.txt": f"CIRCUIT\tAPPELLAN\n03\t{PERSON}\n03\n"}),
        "duplicate": _zip({"ap08on.txt": f"CIRCUIT\tAPPELLAN\tappellan\n03\tUSA\t{PERSON}\n"}),
        "binary": _zip({"ap08on.txt": b"CIRCUIT\tAPPELLAN\n01\tJane\x00 Citizen"}),
        "xml": _unsafe_xml(next(_originals())[-1], "xl/workbook.xml"),
        "empty": _zip({"ap08on.txt": "CIRCUIT\tAPPELLAN\n"}),
    }
    bucket = Bucket({"ap08on.zip": malformed[defect]})
    with pytest.raises(ValueError) as exc:
        build_accountability_wave_b1(bucket.pin(monkeypatch), tmp_path / "new")
    assert PERSON not in str(exc.value)
    assert "ap08on.zip.part0" in bucket.reads[-1]
    assert not list(tmp_path.iterdir())


def test_fema_territory_exception_does_not_admit_unreviewed_geography():
    entry = Bucket().entries["PublicAssistanceFundedProjectsDetails.parquet"]
    data = _parquet(
        [
            dict(
                disasterNumber=1,
                applicantId="A",
                stateAbbreviation="MA",
                stateNumberCode="1001",
                countyCode="001",
                pwNumber=1,
                projectAmount=5.0,
                federalShareObligated=2.0,
                totalObligated=3.0,
                projectStatus="Closed",
            )
        ]
    )
    with pytest.raises(ValueError, match="Invalid FEMA geographic code"):
        list(_clean_rows(entry, io.BytesIO(data)))


def test_repeat_irs_heading_refuses_the_whole_generation(tmp_path, monkeypatch):
    raw = next(data for _, url, _, data in _originals() if url.endswith(IRS))
    bucket = Bucket({IRS: raw.replace(b",A00100,", b",N1,", 1)})
    with pytest.raises(ValueError, match="IRS SOI header"):
        build_accountability_wave_b1(bucket.pin(monkeypatch), tmp_path / "new")
    assert not list(tmp_path.iterdir())


def test_real_four_part_irs_sidecar_matches_j2_readback_without_downloading_csv():
    # Independently frozen from the J2 manifest's verified_source and archive.sidecar.
    sha = "1402895408f6648e3ea8c8490afec5d1a797368550c957f64a6aa4093de4b2a6"
    base = f"greedy-bigbang-20261229/public_release_clean/irs_soi_zip_agi_2022/{sha}/{IRS}"
    pins = (
        "9851087dd1089ee8118ce6a9a9fdf8268f80dc515a3b0c55a262b37f62607830",
        "c4a3e6694d3a4abe1231a3b693a0df88ef5679d5faa049ab0a56b6d31aeafdcf",
        "4b571370eee2f35d8ec7fd52680281b1ac3deab7a386c58e9e470bc7dbdb7a07",
        "02cf732c2c55cc6dec1b7286cc7ef5fc241434ea70a18c4809d875632b76b5b7",
    )
    parts = [
        dict(
            index=i,
            offset=(i - 1) * 67108864,
            key=f"{base}.part{i:04d}",
            bytes=67108864 if i < 4 else 14847407,
            sha256=digest,
            readback_sha256=digest,
        )
        for i, digest in enumerate(pins, 1)
    ]
    url = "https://www.irs.gov/pub/irs-soi/22zpallagi.csv"
    flags = dict(tier="public_release_clean", requires_pii_filter=False, public_export_enabled=False)
    original = dict(sha256=sha, bytes=216173999, parts=parts)
    raw = _encode(
        dict(
            **original,
            source_url=url,
            **flags,
            assembly="Concatenate the parts in ascending index order without decoding or recompressing.",
        )
    )
    assert len(raw) == 2098 and _sha(raw) == "fd45d8826b0aaf93f463380dff78f30df75f24590650665d9ae07ec0acfb8404"
    side_key = base + ".parts.json"
    entry = dict(
        **flags,
        url=url,
        storage_tier=archive.CLEAN,
        filename=IRS,
        dataset="irs_soi_zip_agi_2022",
        archive=dict(**original, sidecar=_proof(side_key, raw)),
    )
    assert archive.verified_parts(entry, {side_key: raw}.__getitem__) == parts


@pytest.mark.parametrize("defect", ["untrusted", "missing", "court-tier", "court-public", "prior-output"])
def test_manifest_or_destination_refused_before_any_source_fetch(tmp_path, monkeypatch, defect):
    bucket = Bucket()
    out = tmp_path / "out"
    if defect == "missing":
        del bucket.entries[AWARD]
    if defect == "court-tier":
        bucket.entries["cv88on_0.zip"].update(tier=archive.CLEAN, storage_tier=archive.CLEAN, requires_pii_filter=False)
    if defect == "court-public":
        bucket.entries["cr96on_0.zip"]["public_export_enabled"] = True
    if defect == "prior-output":
        out.mkdir()
        (out / "prior").write_bytes(b"retained")
    fetch = bucket.pin(monkeypatch)
    if defect == "untrusted":
        bucket.objects[archive.MANIFEST_KEY] += b" "
    with pytest.raises(ValueError):
        build_accountability_wave_b1(fetch, out)
    if defect == "prior-output":
        assert not bucket.reads and (out / "prior").read_bytes() == b"retained"
    else:
        assert bucket.reads == [archive.MANIFEST_KEY] and not out.exists()


@pytest.mark.parametrize(
    "defect",
    [
        "sidecar-digest",
        "sidecar-tier",
        "different-key",
        "gap",
        "reversed",
        "part-digest",
        "short",
        "whole-file",
    ],
)
def test_only_complete_verified_bytes_reach_the_reader(defect):
    bucket = Bucket()
    entry = bucket.entries[REQUEST]
    proof = entry["archive"]
    side_key = proof["sidecar"]["key"]
    side = json.loads(bucket.objects[side_key])
    parts = proof["parts"]
    assert len(parts) > 1
    last = parts[-1]["key"]
    if defect == "sidecar-tier":
        side["requires_pii_filter"] = True
    if defect == "different-key":
        side["parts"][0]["key"] = parts[0]["key"] = "other-bucket/unapproved"
    if defect == "gap":
        side["parts"][1]["offset"] = parts[1]["offset"] = 500
    if defect == "reversed":
        side["parts"].reverse()
        parts.reverse()
    if defect in {"part-digest", "whole-file"}:
        bucket.objects[last] = b"!" * len(bucket.objects[last])
        if defect == "whole-file":
            for part in (parts[-1], side["parts"][-1]):
                part["sha256"] = part["readback_sha256"] = _sha(bucket.objects[last])
    if defect == "short":
        bucket.objects[last] = bucket.objects[last][:-1]
    bucket.objects[side_key] = _encode(side)
    proof["sidecar"] = _proof(side_key, bucket.objects[side_key])
    if defect == "sidecar-digest":
        bucket.objects[side_key] = b"!" * len(bucket.objects[side_key])
    with pytest.raises(ValueError, match="source digest" if defect == "whole-file" else "Wave B-1"):
        with archive.reassemble(entry, archive.s3_fetcher(bucket)):
            pytest.fail("an unverified stream reached the parser")
    assert "other-bucket/unapproved" not in bucket.reads
