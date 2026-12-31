# House filing lookup and trades

The House pipeline reads the House's yearly lists of financial disclosure
filings and the periodic transaction reports (PTRs) they name. It uses SpicyDocs
for capture and native source reading, the central archive for originals, and
the ordinary generation/evidence path for candidate admission.

## Weekly refresh

`refresh-house-disclosures.yml` runs every Saturday. It reads the lists for this
year and last year, saves up to 60 PTRs that have no published report, newest
first, and adds them to the published tables. The years come from the calendar.
Last year stays because the House keeps adding to a list after its year ends.

What a refresh does with what is already published:

| The House's list | The published tables |
| --- | --- |
| Still has an entry | Keep the row and its IDs, even when the entry moved to another line |
| Adds an entry | Gain a row and, for a PTR, its report |
| Corrects an entry | Read the report again; the old entry and report stay until that works |
| Drops an entry | Keep the entry and its report |

Some lists have the same DocID on several lines, and each line is its own row. An
old line is taken as corrected only when a new one for its DocID replaces it. If
more lines are gone than are new, the old ones all stay.

A PTR is left out, with a warning on the run, when its file is missing, broken or
another filing's, or when it names the filer or district differently than the
list does. The next run tries it again. A file that can't be read, such as a
scan, never replaces a published reading: the reading and its trades stay, and
the run warns.

The run stops and the published tables stay as they are when:

- the House refuses a download (such as HTTP 403);
- a list is missing, except this year's list during January;
- fewer than a quarter of ten or more new reports can be read, which means the
  House changed its form;
- the new tables lack a published filing, report, reading or amendment link,
  repeat an ID, or disagree with their own counts;
- another build was published in the meantime.

A manual run does the same without publishing, unless `skip_upload` is turned
off. It can name other `years`, or name reports in `doc_ids` to read them again
even though they are already saved, for example after a reader fix. The run stops
if a named report's file is missing, broken or another filing's. If the House
has replaced a report that a reviewed amendment link names, the build stops
until its selection includes a new review.

## What the tables hold

The filing lookup retains every category, including repeated DocIDs as separate
index-line observations. `P` selects PTRs, not all financial disclosures. An
ambiguous DocID refuses report selection. Other categories remain discovery
entries; annual income, liability dates and other sections have no extraction
claim. Constructed file URLs are labelled as unverified until captured separately.

The report and page tables retain successful and refused readings. The
transaction table contains qualified native cells only. Native blank owners
remain empty strings; amounts remain brackets, with an explicit exclusive status
for an open lower bound. Asset text stays literal. Printed native transaction ID,
New/Amended status, original dates, backend version and source page/word evidence
remain available. Scanned forms, image bundles, unfamiliar layouts and checkbox
interpretation remain outside this reader's qualified scope. A refused report
with no emitted rows is not an empty report.

Native qualification requires a labeled filer name and a matching printed
signature name. Both remain source observations; the signature does not fill a
missing labeled name. The ordinary builder also compares the native name to the
selected index's literal prefix, first name, last name and suffix, in that order,
folding whitespace only. A name contradiction refuses rather than inferring an
alias, expanding an initial or changing case. Source names and page text are
preserved, including on explicit native identity refusals.

## Use and bounded replay

Query the selected source catalog before acquisition. A selection JSON uses
`format: house-disclosures-captures`, `version: 1`, a plain-language `scope`, an
`indexes` list and a `reports` list. Each index names `year`, official `url`, `sha256`,
original `bytes` and supported `observed_at`. Each report additionally names its
`doc_id`. The raw archive holds those exact bytes; local build paths never become
source URLs. Missing capture times remain null.

```sh
uv run --frozen python -m spicy_regs.pipelines.house_disclosures acquire-indexes \
  --year 2025 --output-dir "$RUN/index-acquisition" \
  --captures-out "$RUN/selection.json"
uv run --frozen python -m spicy_regs.pipelines.house_disclosures acquire \
  --selection "$RUN/selection.json" --doc-id 20030591 \
  --output-dir "$RUN/acquisition" --captures-out "$RUN/captures.json"
uv run --frozen python -m spicy_regs.pipelines.house_disclosures build \
  --selection "$RUN/captures.json" --output-dir "$RUN/build"
```

Use `acquire-indexes` only when a refresh is required or the needed index version
is not retained. Without `--year` it reads this year and last year. Otherwise
begin with the exact retained index selection.
Acquisition reuses an explicitly selected exact capture after hash verification.
Only missing selected P files are requested, through `CaptureEvidence`; access
refusal aborts with failed evidence. Build is offline and requires a fresh output
directory. Rebuilding an unchanged selection produces the same Parquet table
bytes.

`--read-index` names the index of a local `spicy-regs mirror --family
house-disclosures`. With it, `acquire --newest N` replaces `--doc-id` and selects
unsaved PTRs, and `build` adds to the published tables. Without it, `build` holds
only what the selection names, and the publisher refuses such a build if it is
much smaller than what is live.

The parser reads `ticker` from the final parenthetical symbol in the public
`asset_raw` cell, before any bracketed asset type. It requires an asset name,
ignores owner codes and returns `NULL` for withheld child assets.

The parser returns `NULL` for `Litecoin (LTC) [CT]` and
`Bitcoin (BTC) [CT]` even though both symbols match SEC listings.
The full list of excluded House asset types is
`[GS]`, `[CT]`, `[HN]`, `[HE]`, `[HF]`, `[OI]`, `[OL]`, `[PE]`, `[RE]`,
`[VA]`, `[FA]`, `[WU]`, `[BD]`, `[TR]`, `[EX]`, `[FE]` and `[FN]`.

The parser rejects the exchange tags `NYSE`, `AMEX`, `ARCA`, `BATS`, `NASD`
and `OTC`. For example, `FIG (NYSE) [OT]` yields no ticker.
`Cboe Global Markets, Inc. (CBOE) [ST]` keeps its listed symbol `CBOE`.
Symbols that double as House type codes require `[ST]` or `[OP]`, as in
`Goldman Sachs Group, Inc. (GS) [OP]`. The parser accepts `USD` and `MUNI`
only with `[ST]`, `[EF]`, `[ET]` or `[OP]`. A current SEC ticker match cannot
confirm who issued the security on the transaction date.

## Inspect reported changes

This query compares the two retained Schneider filings without replacing either
row. The newer report prints Amended and a native transaction ID; it does not
print the earlier filing DocID, so the comparison is not a publisher-stated
replacement link.

```sql
SELECT f.first, f.last, f.filing_date, t.doc_id, t.filing_status_raw,
       t.native_transaction_id, t.owner_raw, t.asset_raw, t.ticker,
       t.transaction_date, t.notification_date, t.amount_raw, t.page_locator
FROM house_disclosure_transactions t
JOIN house_disclosure_filings f USING (filing_id)
WHERE t.doc_id IN ('20030591', '20030594')
ORDER BY f.filing_date;
```

`house_disclosure_amendment_links` separately holds explicit prior-filing-date
references reviewed on original images. A link requires both original hashes,
available page numbers, the same filer, a unique P entry on the stated earlier
date, the original statement, uncertainty and a hash-pinned review. Review images
can also be pinned and retained. This evidence establishes the reviewed reference,
not complete supersession, extracted scanned transactions or net money.

```sql
SELECT original_doc_id, amended_doc_id, source_statement, uncertainty,
       original_page_locator, amended_page_locator
FROM house_disclosure_amendment_links;
```

The House source-completion handoff retains its exact declared population,
original-image review, query results, failure controls and source pins. A local
candidate does not establish public publication or all-House coverage.
