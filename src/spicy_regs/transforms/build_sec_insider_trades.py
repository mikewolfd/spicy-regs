"""Stock trades that company insiders reported, from the SEC's quarterly Form 3/4/5 files and its newest reports."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile

import pyarrow as pa

from spicy_regs.parquet_layout import BufferedParquetWriter, table_layout

TABLE = "sec_insider_trades"
#: One company's trades stay together, newest first, so a reader finds them by the key range of each row group.
SORT_KEY = "issuer_cik, trade_date DESC NULLS LAST, accession DESC, trade_number"
SCHEMA = pa.schema(
    [
        ("issuer_cik", pa.string()),
        ("issuer_name", pa.string()),
        ("issuer_trading_symbol", pa.string()),
        ("accession", pa.string()),
        ("trade_number", pa.int64()),
        ("form", pa.string()),
        ("is_amendment", pa.bool_()),
        ("original_filing_date", pa.string()),
        ("is_restated", pa.bool_()),
        ("filing_date", pa.string()),
        ("trade_date", pa.string()),
        ("trade_code", pa.string()),
        ("acquired_or_disposed", pa.string()),
        ("security_title", pa.string()),
        ("shares", pa.float64()),
        ("price_per_share", pa.float64()),
        ("price_may_be_per_depositary_share", pa.bool_()),
        ("shares_owned_after", pa.float64()),
        ("ownership", pa.string()),
        ("nature_of_ownership", pa.string()),
        ("is_planned_10b5_1", pa.bool_()),
        ("owner_cik", pa.string()),
        ("owner_name", pa.string()),
        ("owner_relationship", pa.string()),
        ("owner_title", pa.string()),
        ("owner_count", pa.int32()),
        ("other_owner_names", pa.string()),
        ("filing_url", pa.string()),
        ("quarter", pa.string()),
        ("source_sha256", pa.string()),
        ("source_url", pa.string()),
        ("observed_at", pa.string()),
    ]
)
SCHEMAS = {TABLE: SCHEMA}

#: The members read, and the columns each must have. The owner's street address is never read.
MEMBERS = {
    "SUBMISSION": (
        "ACCESSION_NUMBER", "FILING_DATE", "DATE_OF_ORIG_SUB", "DOCUMENT_TYPE", "ISSUERCIK", "ISSUERNAME",
        "ISSUERTRADINGSYMBOL", "AFF10B5ONE", "SOURCE_URL", "SOURCE_SHA256",
    ),
    "REPORTINGOWNER": (
        "ACCESSION_NUMBER", "RPTOWNERCIK", "RPTOWNERNAME", "RPTOWNER_RELATIONSHIP", "RPTOWNER_TITLE", "RPTOWNER_TXT",
    ),
    "NONDERIV_TRANS": (
        "ACCESSION_NUMBER", "NONDERIV_TRANS_SK", "SECURITY_TITLE", "TRANS_DATE", "TRANS_CODE", "TRANS_SHARES",
        "TRANS_PRICEPERSHARE", "TRANS_PRICEPERSHARE_FN", "TRANS_ACQUIRED_DISP_CD", "SHRS_OWND_FOLWNG_TRANS",
        "DIRECT_INDIRECT_OWNERSHIP", "NATURE_OF_OWNERSHIP",
    ),
    "FOOTNOTES": ("ACCESSION_NUMBER", "FOOTNOTE_ID", "FOOTNOTE_TXT"),
}  # fmt: skip
#: The SEC added the first field in 2023, so earlier files lack it. Only the files of single days, which
#: sec_insider_daily writes, have the others. Nothing else may be missing.
_OPTIONAL = frozenset({"AFF10B5ONE", "SOURCE_URL", "SOURCE_SHA256"})
#: The files are not quoted as a whole, but a text with a quotation mark in it comes quoted: "Class ""A"" Stock".
_PLAIN = """nullif(trim(CASE WHEN regexp_full_match("{0}", '".*"') AND length("{0}") > 1
    THEN replace("{0}"[2:-2], '""', '"') ELSE "{0}" END), '')"""
#: EDGAR's own test submissions are numbered from here (see build_sec_edgar).
TEST_SEQUENCE = 700_000
#: A foreign company's shares often trade here as depositary shares (ADSs), each worth several or thousands of shares.
_DEPOSITARY = r"(?i)depositary|depository|\bAD[SR]s?\b"


@dataclass(frozen=True)
class TradeFile:
    """One ZIP, of a whole quarter or of a single day in it, and where it came from."""

    quarter: str
    path: Path
    sha256: str
    url: str
    is_whole_quarter: bool = True


def _count(con, query: str, parameters: Sequence[object] = ()) -> int:
    ((count,),) = con.execute(query, list(parameters)).fetchall()
    return count


def _load(con, item: TradeFile, scratch: Path) -> None:
    with ZipFile(item.path) as archive:
        names = set(archive.namelist())
        for table, columns in MEMBERS.items():
            member = f"{table}.tsv"
            if member not in names:
                raise ValueError(f"SEC insider file {item.path.name} has no {member}")
            path = Path(archive.extract(member, scratch))
            with path.open("rb") as stream:
                header = stream.readline().decode("utf-8-sig").rstrip("\r\n").split("\t")
                lines = sum(1 for line in stream if line.strip())
            missing = set(columns) - set(header) - _OPTIONAL
            if missing:
                raise ValueError(f"SEC insider file {item.path.name} {member} lacks {sorted(missing)}")
            picked = ", ".join(
                f'{_PLAIN.format(name)} AS "{name}"' if name in header else f'NULL::VARCHAR AS "{name}"'
                for name in columns
            )
            before = _count(con, f"SELECT count(*) FROM {table}")
            con.execute(
                f"""INSERT INTO {table} SELECT ?, {picked} FROM read_csv(?, delim='\t', header=true, all_varchar=true,
                    quote='', escape='', null_padding=true, max_line_size=10000000)""",
                [item.path.name, str(path)],
            )
            loaded = _count(con, f"SELECT count(*) FROM {table}") - before
            path.unlink()
            if loaded != lines:
                raise ValueError(f"SEC insider file {item.path.name} {member}: read {loaded} of {lines} rows")


# Dates come as 21-SEP-2026. A trade can't come after its own report, and electronic reports start in 1993.
_ROWS = f"""
WITH owners AS (
    SELECT ACCESSION_NUMBER,
        lpad(ltrim(first(RPTOWNERCIK ORDER BY rowid), '0'), 10, '0') AS owner_cik,
        first(RPTOWNERNAME ORDER BY rowid) AS owner_name,
        first(RPTOWNER_RELATIONSHIP ORDER BY rowid) AS owner_relationship,
        first(coalesce(RPTOWNER_TITLE, RPTOWNER_TXT) ORDER BY rowid) AS owner_title,
        count(*)::INTEGER AS owner_count,
        nullif(array_to_string(list(RPTOWNERNAME ORDER BY rowid)[2:], '; '), '') AS other_owner_names
    FROM REPORTINGOWNER GROUP BY ALL
), depositary_notes AS (
    SELECT DISTINCT ACCESSION_NUMBER, FOOTNOTE_ID FROM FOOTNOTES WHERE regexp_matches(FOOTNOTE_TXT, '{_DEPOSITARY}')
), depositary_prices AS (
    SELECT DISTINCT t.ACCESSION_NUMBER, t.NONDERIV_TRANS_SK
    FROM NONDERIV_TRANS t JOIN depositary_notes n ON n.ACCESSION_NUMBER = t.ACCESSION_NUMBER
        AND list_contains(regexp_extract_all(t.TRANS_PRICEPERSHARE_FN, 'F[0-9]+'), n.FOOTNOTE_ID)
    WHERE t.TRANS_PRICEPERSHARE IS NOT NULL AND NOT regexp_matches(coalesce(t.SECURITY_TITLE, ''), '{_DEPOSITARY}')
), found AS (
    SELECT lpad(ltrim(s.ISSUERCIK, '0'), 10, '0') AS issuer_cik, s.ISSUERNAME AS issuer_name,
        s.ISSUERTRADINGSYMBOL AS issuer_trading_symbol, ACCESSION_NUMBER AS accession,
        CAST(t.NONDERIV_TRANS_SK AS BIGINT) AS trade_number,
        s.DOCUMENT_TYPE AS form, ends_with(s.DOCUMENT_TYPE, '/A') AS is_amendment,
        strftime(try_strptime(s.DATE_OF_ORIG_SUB, '%d-%b-%Y'), '%Y-%m-%d') AS original_filing_date,
        strftime(strptime(s.FILING_DATE, '%d-%b-%Y'), '%Y-%m-%d') AS filing_date,
        try_strptime(t.TRANS_DATE, '%d-%b-%Y') AS traded,
        CASE WHEN traded BETWEEN DATE '1993-01-01' AND strptime(s.FILING_DATE, '%d-%b-%Y')
            THEN strftime(traded, '%Y-%m-%d') END AS trade_date,
        t.TRANS_CODE AS trade_code, t.TRANS_ACQUIRED_DISP_CD AS acquired_or_disposed,
        t.SECURITY_TITLE AS security_title, CAST(t.TRANS_SHARES AS DOUBLE) AS shares,
        CAST(t.TRANS_PRICEPERSHARE AS DOUBLE) AS price_per_share,
        EXISTS (FROM depositary_prices d WHERE d.ACCESSION_NUMBER = t.ACCESSION_NUMBER
            AND d.NONDERIV_TRANS_SK = t.NONDERIV_TRANS_SK) AS price_may_be_per_depositary_share,
        CAST(t.SHRS_OWND_FOLWNG_TRANS AS DOUBLE) AS shares_owned_after,
        t.DIRECT_INDIRECT_OWNERSHIP AS ownership, t.NATURE_OF_OWNERSHIP AS nature_of_ownership,
        CASE lower(s.AFF10B5ONE) WHEN '1' THEN true WHEN 'true' THEN true
            WHEN '0' THEN false WHEN 'false' THEN false END AS is_planned_10b5_1,
        o.* EXCLUDE (ACCESSION_NUMBER),
        'https://www.sec.gov/Archives/edgar/data/' || ltrim(s.ISSUERCIK, '0') || '/' || replace(ACCESSION_NUMBER, '-', '')
            || '/' || ACCESSION_NUMBER || '-index.htm' AS filing_url,
        f.quarter, coalesce(s.SOURCE_SHA256, f.sha256) AS source_sha256, coalesce(s.SOURCE_URL, f.url) AS source_url,
        f.observed_at
    FROM NONDERIV_TRANS t JOIN SUBMISSION s USING (ACCESSION_NUMBER) JOIN owners o USING (ACCESSION_NUMBER)
        JOIN files f ON f.file = s.file
    WHERE CAST(ACCESSION_NUMBER[15:] AS INTEGER) < {TEST_SEQUENCE}
)
SELECT * EXCLUDE (traded) FROM found
"""
_RESTATED = """
WITH amended AS (
    SELECT DISTINCT issuer_cik, owner_cik, trade_date, trade_code, shares, price_per_share, filing_date, accession
    FROM rows WHERE is_amendment
)
SELECT *,
    -- A corrected report repeats the trade with the same share count or the same price. The quarterly files round both.
    EXISTS (FROM amended a WHERE a.issuer_cik = rows.issuer_cik AND a.owner_cik = rows.owner_cik
        AND a.trade_date = rows.trade_date AND a.trade_code = rows.trade_code
        AND (a.filing_date, a.accession) > (rows.filing_date, rows.accession)
        AND (round(a.shares, 2) = round(rows.shares, 2)
            OR round(a.price_per_share, 2) = round(rows.price_per_share, 2))) AS is_restated
FROM rows
"""


def build_table(
    files: Sequence[TradeFile], output_dir: Path, *, observed_at: str, published: Path | None = None
) -> tuple[Path, int]:
    """Write every share trade in the files, one row each, as the insider reported it.

    ``published`` is the table now in use. Its rows of quarters that are not in ``files`` as a whole were read day by
    day before, so they are kept. Once the SEC releases such a quarter, its file replaces them.

    Only trades in the company's shares are read, not options and other derivatives. A trade in a report that was
    later corrected stays, marked ``is_restated``.
    """
    import duckdb

    if not files or len({item.path.name for item in files}) != len(files):
        raise ValueError("Give each SEC insider file once")
    output_dir.mkdir(parents=True, exist_ok=False)
    destination = output_dir / f"{TABLE}.parquet"
    with TemporaryDirectory(dir=output_dir) as scratch, duckdb.connect(str(Path(scratch) / "build.duckdb")) as con:
        con.execute("SET memory_limit = '4GB'")
        con.execute("SET temp_directory = ?", [str(Path(scratch) / "spill")])
        for table, columns in MEMBERS.items():
            con.execute(f"CREATE TABLE {table} (file VARCHAR, {', '.join(f'"{name}" VARCHAR' for name in columns)})")
        con.execute("CREATE TABLE files (file VARCHAR, quarter VARCHAR, sha256 VARCHAR, url VARCHAR, observed_at VARCHAR)")
        for item in files:
            con.execute(
                "INSERT INTO files VALUES (?, ?, ?, ?, ?)",
                [item.path.name, item.quarter, item.sha256, item.url, observed_at],
            )
            _load(con, item, Path(scratch))
        con.execute(f"CREATE TABLE rows AS {_ROWS}")
        total = _count(
            con,
            "SELECT count(*) FROM NONDERIV_TRANS WHERE CAST(ACCESSION_NUMBER[15:] AS INTEGER) < ?",
            [TEST_SEQUENCE],
        )
        count = _count(con, "SELECT count(*) FROM rows")
        if count != total:
            raise ValueError(f"SEC insider files: {total - count} of {total} trades have no report or no owner")
        if published is not None:
            whole = max(item.quarter for item in files if item.is_whole_quarter)
            con.execute(
                """INSERT INTO rows BY NAME SELECT * EXCLUDE (is_restated) FROM read_parquet(?)
                    WHERE quarter > ? AND accession NOT IN (SELECT ACCESSION_NUMBER FROM SUBMISSION)""",
                [str(published), whole],
            )
            count = _count(con, "SELECT count(*) FROM rows")
        # Preserve the trade and its accession, but do not use suspect values
        # to match corrections or calculate transaction amounts. Include carried days.
        con.execute("""
            UPDATE rows SET shares = nullif(shares, 0),
                price_per_share = CASE WHEN price_per_share > 1000000 THEN NULL ELSE price_per_share END
            WHERE shares = 0 OR price_per_share > 1000000
        """)
        con.execute(f"CREATE TABLE trades AS {_RESTATED}")
        names = ", ".join(SCHEMA.names)
        reader = con.execute(f"SELECT {names} FROM trades ORDER BY {SORT_KEY}").to_arrow_reader(50_000)
        with BufferedParquetWriter(destination, SCHEMA, compression="zstd", layout=table_layout(TABLE)) as writer:
            for batch in reader:
                writer.write_table(pa.Table.from_batches([batch]).cast(SCHEMA))
    return destination, count
