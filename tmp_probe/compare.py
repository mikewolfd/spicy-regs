import subprocess, sys, time
from datetime import date
from pathlib import Path
import duckdb
from spicy_regs.pipelines.sec_insider_daily import SecClient, read_day, listed_days, read_index, index_url
from spicy_regs.transforms.build_sec_insider_trades import MEMBERS
from spicy_docs.sources.sec_dera_bulk import dera_quarter_url
from zipfile import ZipFile
c = SecClient(); w = Path("w"); w.mkdir(exist_ok=True); con = duckdb.connect()
(w/"q.zip").write_bytes(c.get(dera_quarter_url("forms345", "2026q3")))
q = ZipFile(w/"q.zip"); q.extractall(w/"q")
days = listed_days(c, date(2026,9,30), date(2026,12,27))
n = {d: len(read_index(c.get(index_url(d)))) for d in days}
print("Q4 days", len(days), days[0], days[-1], "reports", sum(n.values()), "max", max(n.values()), flush=True)
def rd(p): return f"read_csv('{p}', delim='\t', header=true, all_varchar=true, quote='', escape='', null_padding=true, max_line_size=10000000)"
print(con.sql(f"select DOCUMENT_TYPE, count(*) trades from {rd('w/q/NONDERIV_TRANS.tsv')} join {rd('w/q/SUBMISSION.tsv')} using (ACCESSION_NUMBER) group by 1"))
seen=set()
for d in [date(2026,7,15), date(2026,8,12), date(2026,9,30)]:
    t=time.time(); print(read_day(c, d, w, seen), round(time.time()-t), "s", flush=True)
    ZipFile(w/f"{d:%Y%m%d}_form4.zip").extractall(w/"d")
    fd = d.strftime("%d-%b-%Y").upper()
    for m in MEMBERS:
        con.sql(f"create or replace table a_{m} as select * from {rd(f'w/q/{m}.tsv')} where ACCESSION_NUMBER in (select ACCESSION_NUMBER from {rd('w/q/SUBMISSION.tsv')} where FILING_DATE='{fd}' and DOCUMENT_TYPE[1] in ('4','5'))")
        con.sql(f"create or replace table b_{m} as select * from {rd(f'w/d/{m}.tsv')}")
        print(m, con.sql(f"select (select count(*) from a_{m}), (select count(*) from b_{m})").fetchall())
    print("only quarter", con.sql("select ACCESSION_NUMBER, DOCUMENT_TYPE, ISSUERNAME from a_SUBMISSION anti join b_SUBMISSION using (ACCESSION_NUMBER)").fetchall()[:10])
    print("only daily", con.sql("select ACCESSION_NUMBER, DOCUMENT_TYPE, ISSUERNAME, FILING_DATE from b_SUBMISSION anti join a_SUBMISSION using (ACCESSION_NUMBER)").fetchall()[:10])
    cols = "ACCESSION_NUMBER, TRANS_DATE, TRANS_CODE, TRANS_ACQUIRED_DISP_CD, round(TRANS_SHARES::double,1) sh, round(SHRS_OWND_FOLWNG_TRANS::double,0) le, nullif(DIRECT_INDIRECT_OWNERSHIP,'') di, lower(regexp_replace(coalesce(NATURE_OF_OWNERSHIP,''),'[ \"]+','','g')) nat"
    for x, y in (("a","b"),("b","a")):
        r = con.sql(f"select {cols} from {x}_NONDERIV_TRANS except all select {cols} from {y}_NONDERIV_TRANS").fetchall(); print("  SET", x, "not", y, len(r), r[:6])
    r = con.sql("select ACCESSION_NUMBER from a_NONDERIV_TRANS where NATURE_OF_OWNERSHIP<>'' limit 1")
    print(con.sql("select NONDERIV_TRANS_SK, SECURITY_TITLE[:20], TRANS_SHARES, TRANS_PRICEPERSHARE, SHRS_OWND_FOLWNG_TRANS, NATURE_OF_OWNERSHIP from a_NONDERIV_TRANS where ACCESSION_NUMBER in ('0001193125-26-304922','0000081061-26-000091','0002088549-26-000012') order by 1::bigint").fetchall())
    print(con.sql("select NONDERIV_TRANS_SK, SECURITY_TITLE[:20], TRANS_SHARES, TRANS_PRICEPERSHARE, SHRS_OWND_FOLWNG_TRANS, NATURE_OF_OWNERSHIP from b_NONDERIV_TRANS where ACCESSION_NUMBER in ('0001193125-26-304922','0000081061-26-000091','0002088549-26-000012') order by 1::bigint").fetchall())
    sys.stdout.flush()
