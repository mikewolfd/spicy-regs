# Build and check a labor release

A labor generation covers the retained files selected for one family. It can
answer questions about reported cases, determinations and documents within
that selection. The selection alone cannot establish national completeness.
For source probes, schema evidence and refusals see `docs/sources/dol-labor.md`,
`dol-oflc.md` and `dol-enforcement-probes.md` in SpicyDocs.

## Find the published columns

Open a table page for its row definition, coverage limits and field types.
The family links open the Open Data Contract Standard (ODCS) schemas.

| Family | Table definitions |
| --- | --- |
| [dol-osha-safety](../data_dictionary/odcs/families/dol-osha-safety.odcs.json) | [`dol_osha_farm_rider`](tables/dol_osha_farm_rider.md), [`dol_osha_inspections`](tables/dol_osha_inspections.md), [`dol_osha_ita_300a`](tables/dol_osha_ita_300a.md), [`dol_osha_ita_cases`](tables/dol_osha_ita_cases.md), [`dol_osha_sir`](tables/dol_osha_sir.md), [`dol_osha_state_plans`](tables/dol_osha_state_plans.md), [`dol_osha_violations`](tables/dol_osha_violations.md) |
| [dol-whd-enforcement](../data_dictionary/odcs/families/dol-whd-enforcement.odcs.json) | [`dol_legal_status_overlay`](tables/dol_legal_status_overlay.md), [`dol_whd_debarments`](tables/dol_whd_debarments.md), [`dol_whd_enforcement`](tables/dol_whd_enforcement.md) |
| [dol-oflc-labor](../data_dictionary/odcs/families/dol-oflc-labor.odcs.json) | [`dol_oflc_h2a`](tables/dol_oflc_h2a.md), [`dol_oflc_h2b`](tables/dol_oflc_h2b.md), [`dol_oflc_lca`](tables/dol_oflc_lca.md), [`dol_oflc_perm`](tables/dol_oflc_perm.md), [`dol_oflc_worksites`](tables/dol_oflc_worksites.md) |
| [dol-olms-nlrb](../data_dictionary/odcs/families/dol-olms-nlrb.odcs.json) | [`dol_olms_persuaders`](tables/dol_olms_persuaders.md), [`dol_olms_union_financials`](tables/dol_olms_union_financials.md), [`nlrb_case_members`](tables/nlrb_case_members.md), [`nlrb_cases`](tables/nlrb_cases.md), [`nlrb_elections`](tables/nlrb_elections.md), [`nlrb_gc_memos`](tables/nlrb_gc_memos.md) |

## Prepare the private inputs

Keep the original archives, an immutable JSON manifest, and acquisition
receipts in private storage. Preserve the capture time, response status and
digest of the full bytes. A successful HTML response at a ZIP URL cannot
supply a ZIP. Never use the digest of a probe prefix for a full input.
Supply public HTTPS locators without access tokens. Only the reviewed election
and memo indexes accept a page query. Keep the exact OLMS and NLRB case
locators in the private recipe. The public journal uses the corresponding
publisher landing pages for potentially identifying histories.

Each input names a relative file under the manifest directory, a target
table, a source URL, a SHA-256 with its `sha256:` prefix and any reader
options. The pipeline validates all pins against the selected files and
reopens them by digest. The source journal records the recipe and every
input under the `hash_only` policy. Originals remain private.

For example, from the SpicyRegs checkout, set `LANDING` to the private
directory containing the WHISARD archive and the joint H-2 list. Set
`OBSERVED_ON` to the ISO acquisition date and run the following. The resulting selection covers the joint debarment list. Include
additional registry files for MSPA coverage.

```sh
uv run --frozen python - <<'PY'
import hashlib, json, os
from pathlib import Path
from spicy_docs.sources import dol_whd

os.chdir(os.environ["LANDING"])

def entry(table, file, url, **options):
    with open(file, "rb") as stream:
        sha = hashlib.file_digest(stream, "sha256").hexdigest()
    return dict(table=table, file=file, source_url=url, sha256="sha256:" + sha, options=options)

inputs = [
    entry("dol_whd_enforcement", "WHD_enforcement.zip", dol_whd.WHD_URL,
          as_of=os.environ["OBSERVED_ON"]),
    entry("dol_whd_debarments", "Debarment_List.pdf", dol_whd.DEBARMENTS_URL, format="pdf"),
]
recipe = dict(family="dol-whd-enforcement", inputs=inputs)
Path("manifest.json").write_text(json.dumps(recipe, indent=2) + "\n")
PY
```

Use the table names in [the family registry](../src/spicy_regs/dol_tables.py).
Every recurring table requires a selected input, except the derived `nlrb_cases`.
The reader names and formats below describe the contents of each input.

| Family | Selection rules |
| --- | --- |
| `dol-osha-safety` | Select inspection and citation CSVs or ZIPs, Severe Injury Reports, Form 300A summaries and Form 300/301 case details. Supply `year` for 300A files lacking a filing year. The reader emits the reviewed state-plan matrix and farm rider from versioned code. |
| `dol-whd-enforcement` | Pin `as_of` on WHISARD cases. Select a joint PDF using Poppler, or CSV, HTML or XML registry files with explicit program and status evidence. Supply MSPA status only from a labelled list. The dated legal reference is built in. Additional dated events can use the [ledger fields](tables/dol_legal_status_overlay.md). |
| `dol-oflc-labor` | Set `program` to `h2a`, `h2b`, `lca` or `perm` and `fiscal_year` on every input. Select a cumulative edition once. Use `member` for a named ZIP member, `sheet` for a zero-based workbook tab or name, and `header_row` for a one-based header line. The worksite table takes H-2A Addendum B employment and H-2B Appendix A. Keep housing files separate. |
| `dol-olms-nlrb` | Select filing CSVs, yearly LM-2 data using the pipe-separated `lm_data_data` member, and NLRB member dockets, election tallies and GC memos. For histories lacking form and file number, supply `form` and `file_number`. NLRB readers accept CSV or `format="html"` for a case page or index. Select all necessary pages. A related case link cannot establish a lead docket. |

Do not relabel a capture to change the observation year, filer or registry
status. Stream matching registry ZIP chunks together so their row ordinals
remain distinct. For a multipart OFLC worksite delivery, retain separately
pinned workbooks, one per selected program and year. Duplicate or conflicting
editions require reconciliation before release.

## Rebuild and verify

Use the pinned source-reader dependencies after the coordinated reader wheel
update. Before that update, point the existing interpreter at the three
sibling source trees, in order of SpicyRegs, SpicyDocs and RefSpec. The
workflows check for the new reader entry point before opening private data.

Run from the SpicyRegs checkout. Set `MANIFEST` to the private file, `BUILD`
to a new private directory and `FAMILY` to its matching family name.

```sh
umask 077
mkdir -p "$BUILD"
uv run --frozen python -m spicy_regs.pipelines.dol \
  --family "$FAMILY" --manifest "$MANIFEST" --output-dir "$BUILD" > "$BUILD/build.json"
uv run --frozen publish-local-generation \
  --generation "$BUILD/generation" --family "$FAMILY" \
  --evidence "$(jq -er .sourceEvidence "$BUILD/build.json")" \
  --require-odcs-contract --dry-run --scratch-raw --output "$BUILD/dry"
```

The default raw archive is `$BUILD/private` unless `SPICYGOV_RAW_ROOT` is set.
This rehearsal uses `--scratch-raw`. For publication, unset
`SPICYGOV_RAW_ROOT`, pass `--shared-raw` to the builder and omit
`--scratch-raw` from the dry run. The publisher verifies the shared archive
and checks that the prior digest still matches the dry-run receipt. The builder sorts by lowercase
`row_key`, rejects conflicting duplicates and verifies compressed size,
statistics, ordering and ZSTD compression against `verify_source_blocks_layout`
before replacing any table. Only a sealed `generation` can proceed to the
publication dry run. Keep the private build directory out of release bundles.

The [pipeline test](../tests/test_dol.py) exercises both the local publisher
and the DDK bridge on a loopback publication index. To check an already
published index with the DDK command, use the complete family set. A partial
selection can trigger the removal guard. An unpublished family cannot pass a
live parity check.

## Schedule only recurring feeds

Select a Linux runner with `DOL_RUNNER` if a larger disk is needed.
Budget for original files, private scratch, Parquet and the publisher's
[free-space requirement](../src/spicy_regs/local_publication.py).

The `refresh-dol-*.yml` workflows use private R2 keys under `DOL_RAW_BUCKET`
(default `spicy-regs-raw`). Each file is relative to the manifest object.
Set the corresponding repository variable to an approved manifest key. Update
the key when a newly acquired snapshot has passed source checks. Preserve
prior manifests for replay. A scheduled run replays the configured selection.
No credentials, source bodies or raw manifests go into workflow artifacts.

| Manifest key variable | Cadence in UTC |
| --- | --- |
| `DOL_OSHA_MANIFEST` | Monthly on the 5th |
| `DOL_WHD_MANIFEST` | Monthly on the 6th |
| `DOL_OLMS_NLRB_MANIFEST` | Monthly on the 7th |
| `DOL_OFLC_MANIFEST` | January, April, July and October on the 25th |

A manual dispatch defaults to a dry run. Scheduled publication requires
`DOL_PUBLISH_SCHEDULED=true` and the main branch. Static references change
through reviewed code or dated evidence and have no independent timer.

## Count cases before joining

Check [EPA’s covered industries](https://www.epa.gov/toxics-release-inventory-tri-program/tri-covered-industry-sectors)
before comparing Toxics Release Inventory (TRI) data. Live-animal agriculture
(NAICS 112) falls outside the private-sector industry list. [Federal facilities](https://www.epa.gov/trinationalanalysis/federal-facilities-industry)
can report regardless of industry. Missing matches cannot establish zero releases.

Use the full industry code under the `3116` prefix for separately aggregated
meatpacking comparisons. A name and state are candidates for review. Verify
the institution, facility, year and employer role before attributing a federal
award or toxic release. Only supplied institutional unique entity identifiers
support the SAM exclusions link. Confirm the status period. The joint PDF
alone may supply no such identifier.

For H-2A itineraries, this example counts certified positions once on each
case with additional worksite presence in a selected county. The result
does not allocate positions to that county. Never sum these results across
counties. The USDA join uses a verified 2020 county code and still requires
a Census year and measure.

```sql
SELECT c.fiscal_year, sum(c.nbr_workers_certified) AS positions_on_matching_cases,
       count(*) FILTER (WHERE c.nbr_workers_certified IS NULL) AS cases_missing_positions
FROM dol_oflc_h2a AS c
WHERE c.certified
  AND EXISTS (
    SELECT 1 FROM dol_oflc_worksites AS s
    WHERE (s.program, s.fiscal_year, s.case_number) =
          (c.program, c.fiscal_year, c.case_number)
      AND s.county_fips = '06025'
  )
GROUP BY c.fiscal_year
ORDER BY c.fiscal_year
```

Use `nlrb_cases` to count lead dockets and `nlrb_case_members` for each
reported stage. A complaint, settlement or board order belongs to the named
docket. Matching an employer to an OLMS filing cannot establish causation.
