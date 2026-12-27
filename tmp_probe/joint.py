import duckdb
con=duckdb.connect()
con.sql("""create table g as select issuer_cik, accession, trade_date, trade_code c, any_value(issuer_name) issuer, any_value(owner_name) o, any_value(owner_relationship) r, any_value(owner_count) n, any_value(other_owner_names) others, sum(shares) sh, round(sum(shares*price_per_share)) v, first(shares_owned_after order by trade_number) fl, any_value(nature_of_ownership) nat, count(*) k, any_value(filing_date) f, any_value(form) form
 from read_parquet('live/**/sec_insider_trades.parquet', union_by_name=true) where trade_code in ('P','S') and not is_restated and filing_date>='2025-10-01' group by 1,2,3,4""")
con.sql("""create table d as select *, count(*) over w m, count(*) filter (r like '%TenPercent%') over w tp, count(distinct fl) over w fls from g window w as (partition by issuer_cik, trade_date, c, sh)""")
con.sql("delete from d where m=1 or v is null or sh<1000")
print(con.sql("select tp>0 has_owner, fls>1 left_differs, count(distinct (issuer_cik,trade_date,c,sh)) groups, sum(v) from d group by all"))
for q in con.sql("select issuer, trade_date, c, sh, v, k, r, o, n, left(others,60), fl, left(nat,50), f, form, accession from d where v>1e6 and not (tp>0 and fls=1) order by v desc, issuer, trade_date, sh limit 190").fetchall(): print("|".join(map(str,q)))
