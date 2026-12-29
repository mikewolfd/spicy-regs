# Trace Senate transaction filings

The `senate-disclosures` family provides native filing observations in
`senate_disclosure_reports` and each electronic filing's transactions in
`senate_disclosure_transactions`. The selected calendar year follows the Senate
search's submission dates. Transactions and report-title dates may fall outside
that year. Original and amended UUIDs remain separate observations.

Use the paired SpicyDocs Senate reader, which implements the supported public
agreement session and a qualified, attributed deterministic HTML parser. Its MIT
upstream revision is `2965e8796bd4cb9423a83b964a1f9dbd076a0ad6`.
The source guide in SpicyDocs states access restrictions and parsing limits.
The capture command requires explicit acceptance of those use restrictions.
Credentials and session tokens stay out of recorded search forms and source
receipts. Paper links stay visible as `unsupported_paper`; annual reports are
outside the selection. Failed/refused access never produces an empty year.

Run from this repository, with the paired SpicyDocs reader installed:

```sh
uv run python -m spicy_regs.pipelines.senate_disclosures capture \
  --year 2025 --accept-use-restrictions --output /new/run/capture
uv run python -m spicy_regs.pipelines.senate_disclosures build \
  --captures /new/run/capture/captures.json --output /new/run/tables
```

### Add a filing year

A build replaces both tables, so give it every year they should hold. Capture
each year on its own, then repeat `--captures`:

```sh
uv run python -m spicy_regs.pipelines.senate_disclosures build \
  --captures /run/2025/captures.json --captures /run/2026/captures.json \
  --read-index /mirror/publication.v2/<sha>.json --output /new/run/tables
```

With `--read-index`, a build that leaves out a published year stops. Without it
nothing checks, so always pass it when replacing the published tables. An
amendment filed in a later year is matched to its original when both years are
in the build. For a year still in progress, capture it again after December 31
with `--prior-captures` to pick up the last filings.

### Why this isn't scheduled

Before the Senate shows any report, a person has to tick "I understand the
prohibitions on obtaining and use of financial disclosure reports." Those rules
([5 U.S.C. 13107(c)](https://www.law.cornell.edu/uscode/text/5/13107)) forbid
using a report for an unlawful purpose, for a commercial purpose (news media
informing the public excepted), to set a credit rating, or to ask for money.
The notice doesn't mention automated collection either way (read 2026-12-29).
`--accept-use-restrictions` ticks that box, so the person who answers for the
use should pass it, each time. Don't put it in a workflow or a script that runs
unattended.

The capture retains exact originals through `CaptureEvidence` and the central raw
archive. Each response is bounded, protected reads use the shared transport,
and a run has request, byte and wall limits. A failure retains
`captures.partial.json` and failed evidence. A partial manifest can supply
already acquired reports to `capture --prior-captures`; the command obtains a
fresh complete year listing and retries every missing report. Reuse requires the
same UUID and literal listing row, plus renewed original-byte and parser checks.
A completed prior selection uses the same path for bounded refresh. It reuses
immutable reports and acquires new/changed filing identities.

`build` runs offline from original byte hashes, requires complete page/count and
electronic-report membership, and replays the source parser. Use a fresh output
directory. It writes an ordinary admitted generation and source evidence;
publication/catalog selection is a separate owner action. `--read-index` binds a
replacement candidate to the ordinary publication index it read.

For a consumer example, open the generation's Parquet files as DuckDB views named
`senate_disclosure_reports` and `senate_disclosure_transactions`, then ask which
transactions an amended filing reports and where to inspect the evidence:

```sql
SELECT r.report_title, r.submitted_date, r.amendment_link_status,
       r.original_candidate_ids, t.row_number, t.transaction_date,
       t.owner, t.ticker, t.asset_name, t.transaction_type, t.amount_raw,
       t.source_url, t.report_sha256, t.source_locator
FROM senate_disclosure_reports r
JOIN senate_disclosure_transactions t USING (filing_year, report_id)
WHERE r.report_id = '4b5c15fa-74ca-4e12-a0c4-3dd9ef5124b7'
ORDER BY t.row_position;
```

Amounts retain printed dollar ranges, with exact recognized lower/upper bounds.
Unknown amount formats retain their text and `unresolved` bounds. Blank owners
stay blank; blank/double-dash ticker and comment markers remain alongside their
interpreted null. No midpoint, asset enrichment, personal identity resolution,
or combined amendment total is created. The HTML caption describes transactions
“added to this report”; same-name/date candidate links establish neither
replacement nor cumulative amendment semantics. The native UUID, report hash and
HTML row selector let a researcher inspect each observation independently.

When source access is unresolved, `build --local-partial` can inspect a complete
retained filing listing together with whichever exact report originals are held.
Every listed report remains in the candidate. Missing electronic bodies are
`unrequested_electronic` with null transaction counts; paper remains
`unsupported_paper`. The source-refusal observation stays in the capture control
and evidence journal. This candidate uses the maintained `local-partial` status,
which the ordinary publisher refuses before any upload. The default build still
requires every selected electronic report and never accepts a partial year.
