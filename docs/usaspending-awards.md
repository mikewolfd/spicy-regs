# Trace federal awards and first-tier subawards

Use `usaspending_transactions` to find what a federal agency committed, increased or cut.
Use `usaspending_awards` for the net obligation on each prime award in each selected fiscal
year. Use `usaspending_subawards` to follow money from a prime recipient to a first-tier
subrecipient. Adding subaward amounts to prime obligations would count the same money twice.

Check `usaspending_archive_members` before comparing agencies. The original qualified sample
covered Denali Commission assistance in FY2025. The pipeline can now read multiple agencies and
fiscal years. Only the files in a particular generation establish its coverage.

## Plan downloads

The default walk requests FY2021–FY2026 for every top-tier agency in the USAspending
award directory. It supports FY2017–FY2026. The directory maps Treasury codes such as
`097` for the Department of Defense to the separate database IDs the download service uses.
Keep leading zeros when filtering by code. Repeat each filter to request multiple values.

```sh
python -m spicy_regs.pipelines.usaspending_awards --discover \
  --agency-code 097 --agency-code 513 --fiscal-year 2025 --fiscal-year 2026 \
  --output plan
```

Each line of `plan/inventory.jsonl` records one agency, year and family. Discovery retains
the directory and monthly inventory requests and responses. It downloads no ZIPs.
An empty list means the service offered no file for that request. A refusal stops the walk.
An interrupted inventory can contain earlier successful requests.

- A full file covers the requested year. Choose a single version for each agency, year and family.
- A delta can cover all years. Its publisher year stays null. A delta needs reconciliation
  against a prior snapshot and cannot enter this full-snapshot build.
- If the monthly inventory offers no full first-tier file, the plan includes a custom
  export request for `sub_contracts` or `sub_assistance`. Discovery never submits a job.

To verify one offered ZIP without retaining its bytes, save its single descriptor from
`archives` as `offer.json` and run the following command.

```sh
python -m spicy_regs.pipelines.usaspending_awards --hash offer.json --output check
```

This operation transfers the whole selected ZIP. The reader records HEAD and a 128-byte
probe, retrying HTTP 416 or 503 on the range request with a plain streamed GET. It then
hashes a complete GET with `policy="hash_only"`. The receipt in `check/hash.json` proves
a byte identity. Parsing requires a retained, seekable original that matches the digest.

## Retain selected originals and replay offline

Use the installed `spicy_docs.sources.usaspending_bulk.UsaspendingBulkReader` and
`spicy_regs.pipelines.usaspending_awards` with a `CaptureEvidence` run for
`usaspending-awards`. Reuse existing pinned selections when possible.

1. For a monthly file, call `capture(evidence, agency_id=..., agency_code=..., fiscal_year=...,
   award_family=..., file_name=...)`. The reader checks the exact offered filename. The
   evidence transport streams the ZIP into the central raw archive.
2. For a custom export, obtain `directory = reader.agencies()` and select the agency with
   `directory.by_code(code)`. Explicitly call `reader.request_subawards(agency=agency,
   fiscal_year=year, award_type=family)` once. Pass the resulting job to
   `reader.check_subawards(job)` to check progress. Keep a pending or failed job distinct
   from a completed export. Once finished, call `capture_subawards(evidence,
   directory=directory, agency_code=code, job=finished)`. The selection pins the directory,
   original submission, final status and ZIP.
3. Finish the evidence run and save the returned selections as one JSON array.
   Use the same central raw store for replay. The command below creates a fresh candidate.

```sh
python -m spicy_regs.pipelines.usaspending_awards --selection selections.json --output candidate
```

To add a new agency such as Department of Agriculture (`012`, download database ID `14`) onto an
existing multi-agency cohort (for example the live 7-agency baseline `015, 020, 036, 068, 070, 089, 513`)
without overwriting prior agencies, pass `--base-selection prior-selections.json` (or call
`merge_selections` and `build(..., preserve_agencies=...)`). The build refuses to drop any preserved
agency code and refuses to replace an existing `(fiscal_year, agency_code, award_family)` pin unless
`--replace-existing` is passed explicitly. CLI `--selection` builds also enforce a 60 GiB free-disk
headroom pre-flight (`--min-free-bytes`) before staging or DuckDB spill, and clean temporary staging
directories automatically on exit.

An array produces one or more parts per table and fiscal year under
`candidate/generation/<table>/fiscal_year=YYYY/part-NNNNNN.parquet`. Each closed file
must fit within 180 MiB, including indexes and the footer. A legacy single selection
keeps flat filenames if all four tables fit the default cap. A single row that
cannot fit stops the build. The build reads one original at a time and
checks every member and row. It validates the final hash before sealing the generation.
DuckDB groups the prime actions from the derived Parquet and can spill to temporary
storage. Account for the output and temporary working space before a large backfill.

The build refuses repeated versions, a changed inventory or ZIP, mixed or corrupt
headers, duplicate prime action keys within a snapshot, deleted actions, invalid decimals,
conflicting assistance totals or outlays, and agency or fiscal-year mismatches. A header-only CSV
still has a member row. An empty table can also mean that no files of that type were
selected. Check the member table and the finite scope in the evidence journal.

## Compare amounts and trace recipients

```sql
SELECT fiscal_year, awarding_agency_code, funding_agency_code, recipient_uei,
       count(*) AS actions, sum(federal_action_obligation) AS net_obligations
FROM usaspending_transactions
GROUP BY fiscal_year, awarding_agency_code, funding_agency_code, recipient_uei
ORDER BY fiscal_year, net_obligations DESC;
```

- Prime actions keep signed decimal obligations, including zero-dollar actions. Join to
  their summary on **both** `archive_sha256` and `award_key`. Lifetime obligations and
  outlays can repeat across actions and fiscal years. A blank outlay remains unknown.
  For contracts, `total_dollars_obligated` is cumulative. The summary takes the
  latest nonblank observation in the selected archive, including zero or a decrease.
  Sort by action date, modification prefix and numeric suffix, transaction number
  (numeric, then text), revision time and unique transaction key. The last row wins.
  Join `obligation_transaction_key` to `usaspending_transactions.transaction_key`
  with the same `archive_sha256` to inspect that action. A later blank leaves the
  earlier observation in place. Assistance totals still require agreement.
- In both tables, `award_type_code` uses `A` through `D` for contracts and orders and
  `IDV_A` through `IDV_E` for indefinite delivery vehicles. The prefix distinguishes
  the vehicle's `idv_type_code` from an order with the same letter.
- Loan actions (legacy assistance codes `07` and `08`, and FY2026+ GSDM codes `F003` and
  `F004`) and vehicles can have a blank obligation.
  It stays `NULL`. The summary counts every action and sums only reported obligations.
  If all are blank, the sum stays `NULL`. A reported zero counts as zero. Loan face
  values and subsidy costs never enter this sum.
- Contract identifiers use `award_id_piid`. Individual assistance awards use `award_id_fain`.
  Aggregate assistance uses `record_type_code = '1'` and its source `award_id_uri`.
  Keep aggregate records separate when counting individual awards. Aggregate (`'1'`) and
  non-aggregate (`'2'`/`'3'`) actions never mix on the same award key and refuse the build.
  When a non-aggregate assistance award carries both `'2'` (organization) and `'3'`
  (PII-redacted individual) actions across modifications (observed in USDA NRCS conservation
  and RD rental-assistance awards), `usaspending_transactions` keeps each action's literal
  `record_type_code` while fail-closed scrubbing unredacted sibling rows on that award
  (`recipient_name = 'REDACTED DUE TO PII'`, `recipient_zip = NULL`, `recipient_uei = NULL`,
  `raw_cells_json = NULL`), and `usaspending_awards` conservatively records `'3'` with
  `recipient_zip = NULL` and `recipient_uei = NULL` so neither table leaks personal PII from a
  mis-coded sibling modification and queries filtered to `record_type_code = '2'` never silently
  mix in awards with individual-recipient history. Full archives refuse
  `correction_delete_indicator_code = 'D'` rows because USAspending reserves delete indicators for
  delta archives requiring stateful reconciliation.
- A recipient's Unique Entity Identifier (`recipient_uei`) can match several levels in
  `usaspending_recipients.uei`. Check the level and uniqueness before adding any amounts.
  `recipient_zip` describes the recipient address. `place_of_performance_cd` describes the
  current congressional district where the work occurs. If actions disagree about a join
  field, the summary leaves it null and the actions retain their reported values.
- Subawards carry `subaward_number`, `subaward_sam_report_id` and the source
  `prime_award_unique_key` as `parent_award_key`. Preserve report occurrences using archive,
  member and record number. A prime may have activity only in a different fiscal year.
  The following lookup checks for same-year activity without dropping unmatched reports.

```sql
SELECT s.fiscal_year, s.parent_award_key, s.subaward_number, s.subawardee_uei,
       s.subaward_amount, a.award_id_piid, a.award_id_fain
FROM usaspending_subawards s
LEFT JOIN usaspending_awards a
  ON a.award_key = s.parent_award_key
 AND a.awarding_agency_code = s.awarding_agency_code
 AND a.fiscal_year = s.fiscal_year;
```

## Evidence and release scope

The original ZIP retains all cells. `raw_cells_json` carries only the reader's
`pii_filtered_fields` subset, including assistance listing numbers when present.
In addition, `usaspending_transactions` applies a fail-closed individual-recipient
screen: assistance rows with `record_type_code = '3'`, a whitespace/delimiter-separated
FABS `business_types_code` token (`[A-X]{1,3}`) containing code `P`, an individual
label (`INDIVIDUAL`, `INDIVIDUALS`, `INDIVIDUAL RECIPIENT`, or optional `(P)` / `P -`
wrappers, excluding `NON-INDIVIDUAL`) in `business_types_description` (or in contract
`organizational_type`, distinct from `SOLE PROPRIETORSHIP`), or a `REDACTED DUE TO PII`
marker in `recipient_name` or `recipient_name_raw` replace `recipient_name` with
`REDACTED DUE TO PII`, set `recipient_zip` to `NULL` (so `usaspending_awards` also
stays `NULL`), and strip personal name/address/street/city/ZIP/phone/fax keys (plus
officer names and place-of-performance city/ZIP-4) from `raw_cells_json` via an explicit
denylist and token guard while preserving safe `awarding_`/`funding_`/`cfda_`/`program_`/`award_`
keys. `usaspending_subawards` likewise sets `subawardee_zip` to `NULL` when
`subawardee_business_types` matches that individual label rule or `subawardee_name`
contains `REDACTED DUE TO PII`. Corporate, government, tribal, university, and nonprofit
recipients remain intact. Use the source member hash and line coordinates to investigate
other fields in the private original.

For sole proprietors, likely `LAST, FIRST` personal names and trade names without
a corporate marker, the public transaction retains the name and reduces a ZIP+4
to five digits. Explicit individual indicators still suppress the entire ZIP.
The name screen is heuristic. Review the typed recipient and location fields
before redistribution. The reader's column filter alone does not authorize publication.

`complete-family` covers the selected archives and four declared tables only. Verify the
generation and its source evidence independently. The local consumer can read the
generation directory through `SPICY_REGS_DATA_DIR`. The first migration from the
three-table family needs `--added-table usaspending_subawards.parquet` on the maintained
`publish-local-generation` path. Rehearse with a private prior index and `--dry-run`.
Shared selection, publication and live reconciliation remain separate decisions.

The original Denali assistance selection used download database ID `120`, agency code
`513` and `FY2025_513_Assistance_Full_20261106.zip`. Its CSV member bore a different date.
The earlier comparison with USAspending's transaction spending totals covered that
selection alone. The pinned reader owns literal ZIP validation. The original header mapping comes
from the publisher's CC0-1.0 `usaspending-api` revision
`0a6d86a1e7e4105f349ec5db193ed4c7fca00466`. See the [USAspending analyst guide](https://www.usaspending.gov/federal-spending-guide)
for the distinctions among downloads, obligations and outlays.
