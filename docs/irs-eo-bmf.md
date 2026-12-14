# Look up a nonprofit in the IRS exempt organization roster

The `irs-eo-bmf` family holds the IRS Exempt Organizations Business Master File
extract (EO BMF): the roster of organizations the IRS currently recognizes as
tax-exempt. It answers "is this organization on the IRS roster, under what name,
where, and with which tax number?" as of one dated snapshot.

The source is the [IRS EO BMF page](https://www.irs.gov/charities-non-profits/exempt-organizations-business-master-file-extract-eo-bmf).
The IRS describes the file as cumulative, current information and replaces it
about once a month. This family is separate from the Form 990 filing archive
([irs-form990.md](irs-form990.md)); neither needs the other to be rebuilt.

## What goes in

The IRS page links four regional CSV files that together hold every record once:

| File | IRS description |
| --- | --- |
| `eo1.csv` | Northeast: CT, MA, ME, NH, NJ, NY, RI, VT |
| `eo2.csv` | Mid-Atlantic and Great Lakes: DC, DE, IA, IL, IN, KY, MD, MI, MN, NC, ND, NE, OH, PA, SC, SD, VA, WI, WV |
| `eo3.csv` | Gulf Coast and Pacific Coast: AK, AL, AR, AZ, CA, CO, FL, GA, HI, ID, KS, LA, MO, MS, MT, NM, NV, OK, OR, TN, TX, UT, WA, WY |
| `eo4.csv` | International and all others: Puerto Rico, territories, military post offices and records with no state |

The page also states the posting date and the record count of the snapshot. The
per-state files on the same page repeat the same records and are not acquired.

## What happens to it

```sh
uv run --frozen python -m spicy_regs.pipelines.irs_eo_bmf acquire \
  --output-dir "$WORK/acquire" --captures-out "$WORK/captures.json"
uv run --frozen python -m spicy_regs.pipelines.irs_eo_bmf build \
  --captures "$WORK/captures.json" --output-dir "$WORK/snapshot"
uv run --frozen python -m spicy_regs.pipelines.irs_eo_bmf select \
  --generation "$WORK/snapshot/generation" --selection "$WORK/selected/irs-eo-bmf.json"
```

`acquire` retains the page and each regional file in the central raw archive
before reading them. It records one outcome per region and keeps going when one
fails: `captured`, `missing` (HTTP 404 or 410), `refused` (HTTP 401 or 403),
`empty` (no bytes or no records) or `failed`. The capture selection keeps those
outcomes apart so a later run can see exactly which file was absent.

`build` rereads the exact retained bytes and refuses before writing a generation
when:

- any expected region is not `captured`, or the page lists a different set of
  regional files or regroups a state;
- a regional file has another header, a record with another field count, an EIN
  that is not nine digits, an empty name, or a state outside its region's list;
- two records share an EIN;
- the record total differs from the count the page declares, unless that exact
  page digest, regional file digests and totals are listed in
  `REVIEWED_RECORD_COUNTS` with the evidence.

`select` rechecks a built generation from its own files and writes the selection
file last, through a rename. A generation that fails the recheck leaves the
previous selection untouched. Publication is a separate step and is not part of
this pipeline.

## What comes out

`irs_eo_bmf` has one row per EIN in the snapshot. `irs_eo_bmf_region_files` has
one row per regional file: its URL, SHA-256, size, capture time, record count,
the declared and observed totals, and how they were reconciled.

Read the organization table with these rules:

- **Level of detail.** A row is one EIN, not one organization family. Chapters
  covered by a group exemption often carry the central organization's name:
  in the reviewed snapshot 397,141 rows belong to 3,966 group rulings, and
  40,732 names are shared by 391,906 rows (one name appears on 8,003 EINs).
  `group_exemption_number`, `affiliation_code` and `sort_name` tell the units
  apart. A name match alone never identifies one organization.
- **Snapshot, not history.** `snapshot_date` is the IRS posting date. The roster
  states the name on file that day. Use dated returns in `irs990_filings` for
  earlier names.
- **Literal values.** Codes stay text with leading zeros. An empty source field
  is NULL; a printed `0` stays `0`. `ruling_month` and `tax_period` are `YYYYMM`
  text; the IRS prints `000000` where it has no ruling date. ZIP codes are
  printed as ZIP+4.
- **Units.** `asset_amount`, `income_amount` and `revenue_amount` are whole US
  dollars from the most recent return posted to the master file. They can be
  negative, and they are not a substitute for the return itself.
- **International records.** Where `state` is NULL the IRS puts the country name
  in `city`, the foreign locality in `street` and `00000-0000` in `zip_code`.
- **Personal details.** `in_care_of_name` and, for trusts, `sort_name` often
  name a person. They are public IRS values kept for traceability; decide how to
  present them before any public release.
- **Original locator.** `source_url`, `source_sha256` and `source_row_number`
  name the regional file, its digest and the physical line of the record (the
  header is line 1).

## How we check it

`tests/test_irs_eo_bmf.py` covers the region inventory, separate outcomes, every
refusal above and the selection that survives a failed candidate. The local
qualification of the first snapshot ran the full files; its inventory follows.

## Raw visual review (ss-c56x, 2026-12-13)

**Originals.** Retained in the central raw archive at
`objects/sha256/<first two hex>/<digest>` and captured 2026-12-13T09:08Z.

| Original | SHA-256 | Bytes | Records |
| --- | --- | ---: | ---: |
| Directory page | `3d7cfebe572ebdd879077232621f1aef9c869fc35b859edb73ec50d2b8616af2` | 116,324 | declares 1,980,059 |
| `eo1.csv` | `940690f5a66f4620e835ba71be0f4fc2c56ad19f549d6b4e22c1767cfe526162` | 49,306,430 | 281,984 |
| `eo2.csv` | `d97e07b3c8ffb152b21a0e496a84865b4751c4e82c26b3fb80394b13a087d62e` | 127,588,127 | 730,311 |
| `eo3.csv` | `04968a21fd88623ced3150fd3c438c36beb8b5b3d35b5936c2404bd22395df15` | 167,509,257 | 972,661 |
| `eo4.csv` | `3da1655ccc347cdaa8b81b773a474d7588aeec573df680f9d7409a2bfcdfa007` | 894,682 | 5,103 |

The page states posting date 12/08/2026; the files' `Last-Modified` is
2026-12-07 05:11–05:12 GMT.

**What was viewed.** Nineteen image panels of original lines, rendered from the
retained bytes without parsing: for each region the first 13 lines, the last 8,
a seeded random 14, and up to 10 lines containing a quote character; the 12
first `eo4.csv` records with no state; and two named records, `eo1.csv` line
12898 and `eo3.csv` line 120457. One further image renders bytes 80,637–92,651
of the retained page (the "Exempt organizations by state and region" section)
and was read for the posting date, record count and region lists. The panels
and their line numbers are kept with the ticket evidence
(`raw-visual-review/panels.json`, `page/fragment.json` and `images/`), not in
this repository, because many lines carry an in-care-of person's name.

**Findings and what was done.**

| Finding | Disposition |
| --- | --- |
| The page declares 1,980,059 records; the four files hold 1,990,059. | Determined a publisher typo. The 53 per-state files hold the same 1,990,059 EINs with identical field values, and archived copies of the page show 1,964,958 (9/8), 1,975,975 (10/13) and 1,984,891 (11/10). Both numbers are kept in `irs_eo_bmf_region_files`; the exception is bound to this page digest, the four regional file digests and these totals in `REVIEWED_RECORD_COUNTS`. |
| Line 1 of every file is the same 28-column header; lines end in CRLF; text is ASCII; records are sorted by EIN. | Header and field count are enforced. |
| 60 lines quote a field that contains a comma (names in `eo1`–`eo3`, foreign addresses in `eo4`). | Standard CSV quoting; the reader keeps the comma inside the value. A test covers it. |
| Many adjacent rows repeat one name with different EINs, a group number and a local unit in `SORT_NAME`. | Valid source values at EIN level. Documented above; the group and affiliation fields are kept so consumers do not treat a shared name as one organization. |
| 1,380 `eo4.csv` records have no state; `CITY` holds a country and `ZIP` is `00000-0000`. In 110 of them `STREET` ends in a US state and ZIP (for example a Virginia or West Virginia address filed under a foreign country). | Literal values retained. The 110 look like keying errors, but no authoritative replacement exists, so they stay an unresolved source issue: do not use `city` as location evidence for a record without a state. |
| `RULING` is `000000` on 11,531 records; codes such as affiliation, deductibility and foundation print `0`/`00` for "not applicable". | Literal values retained and documented. |
| Amount fields are empty on 455,547 records and `0` on others; 1,849 revenue and 109 income amounts are negative. One large university shows equal asset and income amounts with zero revenue. | Empty stays NULL and zero stays zero. Amounts are master-file summary values, valid as printed and not audited here. |
| `STREET` is the placeholder `LOCAL` on 351 records. | Valid as printed; documented. |
| `ICO` and trust `SORT_NAME` values name individuals. | Kept in this source table; excluded from the SpicyEntities import. Presentation is a publication decision. |

**Sample limits.** The images cover 181 of 1,990,063 physical lines. The
machine checks above (header, field count, EIN shape, region membership,
uniqueness, totals) ran over every record; meaning of individual code values was
not verified against IRS code tables, and the amounts were not compared with
returns. Earlier monthly snapshots are not retained anywhere local, so this
review covers the 2026-12-08 posting only.
