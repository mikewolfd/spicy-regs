# Look up stock trades by company insiders

`sec_insider_trades` has one row for each trade in a company's shares that a director, an officer or an owner of more
than 10% reported to the SEC since 2023 (Forms 3, 4 and 5). It comes from the SEC's quarterly
[Insider Transactions Data Sets](https://www.sec.gov/data-research/sec-markets-data/insider-transactions-data-sets)
and, for the days after the last of them, from the reports themselves. The quarterly files go back to 2006. To load
more, change `FIRST_YEAR` in `.github/workflows/refresh-sec-insider-trades.yml`.

- **Daily update.** The workflow runs on Tuesday to Saturday mornings and reads each report that the SEC listed since
  the last run. A trade shows up the day after its report. When the SEC releases the file for a quarter, that file
  replaces the days. `source_url` tells the two apart: a report's own address, or a ZIP.
- **Small differences.** The quarterly files round shares and prices to two decimals; the daily rows do not. In
  some reports, the quarterly files put `nature_of_ownership` on the wrong line.
- **Corrections.** A corrected report (4/A) repeats trades of the first one. Leave out rows with `is_restated` to
  count each trade once. The match is ours: the same insider, company, date and code, and the same shares or price.
- **Joint reports.** Owners who act together sometimes file the same trade separately. Those rows are not merged.
- **Prices.** Some reports give the total in the price field. Check large products of `shares` and `price_per_share`
  against the report before you use them. `price_may_be_per_depositary_share` marks prices whose footnote speaks of
  American depositary shares while the row counts ordinary shares. One of those can stand for thousands of shares.
- **Codes.** `P` and `S` are purchases and sales. `A`, `F`, `M` and `G` are grants, tax withholding, option exercises
  and gifts, which say little about what the insider thinks of the stock.
- **Left out.** Options and other derivatives, holdings without a trade, the text of footnotes and home addresses.

The table is sorted by company, newest trade first, in small row groups, so a page can read one company's trades alone.
