# Quarterly lobbying income and expenses

`lobbying_quarterly_profiles` compares reported LD-2 quarterly amounts for exact
native registrant/client pairs. It retains the selected filing and every competing
filing. Income and in-house expenses remain separate estimates in USD, serialized
as decimal text to preserve precision in browser clients.

The caller declares one or more filing years from 2008 onward, native quarterly periods,
registrant identifiers (or all held registrants), a timezone-aware posting cutoff,
and exact source generation and table SHA-256 pins. `client_id` means the source's
`client.id`; it identifies a client record within one registrant, never the same
organization across firms. Names establish no identity. Quarters without a retained
filing remain absent, not zero.

A unique original report can stand alone. One later amendment can restate that
original's quarter. Multiple originals, multiple amendments without predecessor
links, missing originals and anomalous posting times remain unresolved. A timestamp
alone never breaks a tie. Registrations are excluded. Termination reports can
still carry eligible estimates. After-cutoff filings remain in the witnesses.

The [publisher's reporting guidance](https://lobbyingdisclosure.house.gov/ldaguidance.pdf),
section 6, describes good-faith quarterly estimates and expense methods. Use
`income_status` and `expenses_status` to decide which amounts to count. Only
`reported_estimate` enters active totals or amendment differences. The original
amounts and filing types remain in `witnesses_json` and `lobbying_filings`.

| Filed observation | Profile treatment |
| --- | --- |
| No-activity report with nonzero money, including a Y-suffix amendment | `no_activity_with_amount` |
| Active quarter above $100 million | `unverified_outlier` pending verification. This is a review cutoff. |
| Positive amount under $5,000 | `below_threshold` |
| Literal zero | `below_threshold_or_zero_unresolved`. The API omits the threshold checkbox. |
| Active Q1–Q4 return with both measures null | `active_threshold_or_missing`. The API cannot distinguish a below-threshold return from missing data. |
| Other missing or empty amount | `source_null` or `source_empty`. Neither establishes zero or a threshold claim. |

An authoritative amendment can change the selected report without erasing its
original. An expense-method change prevents a comparable amendment difference.

Every output row is labeled `incomplete_retained_population`. A completed observed
API walk does not prove publisher-wide completeness or closure to future amendments.
Keep income and expenses separate: an organization's expenses may include fees
another firm reports as income. Do not add the two, combine accounting methods as
if they were equivalent, or allocate a filing's amount to each issue or lobbyist.

## Build a local candidate

Use an existing admitted native `lobbying-filings` generation and a JSON control
with exactly these fields (substitute its actual pins):

```json
{
  "filing_year": 2025,
  "periods": ["first_quarter", "second_quarter", "third_quarter", "fourth_quarter"],
  "cutoff": "2026-11-13T00:00:00+00:00",
  "registrant_ids": ["15997", "401106328"],
  "source_table_generation": "sha256:<source generation digest>",
  "source_table_sha256": "sha256:<native table digest>"
}
```

```sh
uv run --frozen python -m spicy_regs.pipelines.lobbying_quarterly_profiles \
  --selection selection.json \
  --source "$SOURCE_GENERATION/lobbying_filings.parquet" \
  --output-dir "$RUN/quarterly-profiles"
```

The daily workflow selects `--filing-year all` so each replacement covers every
held quarterly year since 2008. For a split source, point `--source` at the
generation's `lobbying_filings/` directory. The table pin hashes a compact JSON
object mapping sorted generation-relative part names to their SHA-256 digests.
A flat file keeps its original byte digest. The reader checks the selected root
and rehashes the files before reading. DuckDB sorts with one thread and a 256 MB
memory limit and can spill to the build directory. The maintained
Arrow writer replaces its destination only after full consumption. The output
uses the ordinary generation, metadata, MCP and local-family publication paths.
`publish-local-generation --dry-run --family lobbying-quarterly-profiles` is a
private publication rehearsal; changing shared publication remains a separate action.
Each generation replaces this family's declared snapshot rather than appending
unrelated scopes or hiding a prior scope behind the same profile ID.

## Consumer queries

```sql
SELECT filing_period, income, expenses, expenses_method,
       income_amendment_change, expenses_amendment_change,
       selection_status, selection_reason, selected_filing_uuid,
       selected_source_url, coverage_status
FROM lobbying_quarterly_profiles
WHERE registrant_id = '15997' AND client_id = '121527'
ORDER BY period_start;
```

The bounded November 13 source verification retained all observed 2025 filings for
registrants `15997` and `401106328`. General Electric's first-quarter expense
amendment changes its reported estimate from $1,000,000 to $1,500,000. ASCEND's
client `57672` first-quarter income amendment changes $9,000 to $10,000, posted
in June 2026. These are source-specific, incomplete comparisons, not national
coverage. Qualification evidence lives in the workspace's
`output/source-completion-20261113/lanes/lda-lobbying/` handoff.

Count child records before joining them to financial profiles:

```sql
WITH activities AS (
  SELECT filing_uuid, count(*) AS activity_count
  FROM lobbying_activities GROUP BY filing_uuid
)
SELECT p.profile_id, p.income, p.expenses, a.activity_count
FROM lobbying_quarterly_profiles p
LEFT JOIN activities a ON p.selected_filing_uuid = a.filing_uuid;
```

For issue filters use `EXISTS` against the selected filing's activity rows. Do not
sum money after an occurrence-level join. The SpicyGov profile displays the
published selection, amendment effects, source links and unresolved witnesses;
it performs no financial selection or arithmetic.
