# Offline Tabular Geo-Crosswalks (`geo-crosswalks`)

`geo-crosswalks` publishes six compact, pure-tabular Parquet reference tables (under the `8 MiB` family ceiling, requiring zero DuckDB spatial extensions or per-row geocoding API calls):

- `geo_zip_cd119`: USPS 5-digit ZIP -> 119th U.S. Congressional District with `res_ratio`, `bus_ratio`, `oth_ratio`, and `tot_ratio` split-ZIP weights. See [How ZIP Codes get a district](#how-zip-codes-get-a-district).
- `geo_zip_congressional_districts`: the same for each Congress, now the 119th and 120th. See [Keeping each Congress's districts](#keeping-each-congresss-districts).
- `geo_zip_county`: USPS 5-digit ZIP -> Census 2022+ County / County-Equivalent / Connecticut Planning Region (`09110`–`09190`) with split-ZIP address weights.
- `geo_zip_cbsa`: USPS 5-digit ZIP -> OMB Core-Based Statistical Area (CBSA) with split-ZIP weights and explicit `is_non_cbsa` flag separating HUD's `'99999'` rural sentinel.
- `geo_cd119_county`: Census 2020 119th Congressional District -> Census 2022+ County / Connecticut Planning Region relationship table with land/water area (`m^2`) and split-county shares.
- `geo_cd119_ct_town_bridge`: Exact Connecticut town bridge mapping all 169 Connecticut towns across legacy 2020 counties (`09001`–`09015`), 2022+ Planning Regions (`09110`–`09190`), and 119th Congressional Districts (`0901`–`0905`).

See [the raw visual review](visual-reviews/geo-crosswalks.md) for source checksums, visual inspection findings, and anomaly dispositions.

## How ZIP Codes get a district

HUD's ZIP-to-district file still puts some ZIP Codes on district lines from before 2023. On December 26, 2026 its main district disagreed with 2020 housing on the Census Bureau's 119th Congress block file for 611 ZIP Codes. It put 78704 (Austin) in TX-21; the ZIP is in TX-37. The table is therefore built from two other files:

1. HUD's ZIP-to-tract file gives each ZIP's share of addresses in each 2020 Census tract.
2. The Census block file gives each block's 119th district. A tract that crosses district lines is divided by 2020 housing units, counting only the blocks inside the ZIP's own Census area (ZCTA) where the two overlap.

`district_method` says which method a row used. A ZIP keeps HUD's own district rows (`hud_district_file`) when any of its tracts can't be placed, when HUD says it has no district, such as Wake Island, or when only HUD's main district passes the housing check below. HUD's tract numbers for Connecticut use the new planning regions, so tracts are matched by state and tract number; a number that two tracts share is never guessed.

HUD lists nine ZIP Codes only in its ZIP-to-county file: 96799 in American Samoa, 96950, 96951 and 96952 in the Northern Mariana Islands, 20388 and 56998 in Washington, DC, 82002 and 82010 in Cheyenne, and 99811 in Juneau. Each of those states and territories is one district, so the county is enough (`hud_county_file`). The rows have no `census_housing_share`.

`census_housing_share` holds the share of the ZIP area's 2020 housing in that district, as a check. Where the main district would hold under 5% of it, no row has `is_primary_cd = TRUE`. The build stops if that happens for more than 1% of ZIP Codes. `hud_primary_district_geoid` keeps what HUD's district file said.

The table describes the 119th Congress, which ends on January 3, 2027. Several states have new districts after that. Even a correct table can't say who represents one person in a ZIP Code that crosses lines; that needs the street address.

## Keeping each Congress's districts

`geo_zip_congressional_districts` holds the same assignments for every Congress in `CONGRESSES` (`build_geo_crosswalks.py`), with `congress`, `congress_start` and `congress_end`. A new Congress only adds rows. While a Congress is in office, or before it starts, a new HUD release refreshes its rows. Once it is over they are locked: a build for a later quarter needs `--published-dir`, the published ZIP-to-district tables, and copies those rows unchanged. A Congress dropped from `CONGRESSES` is kept the same way. `geo_zip_cd119` stays as it is, for the links and queries that use it, and its rows are the 119th's rows here.

To add a Congress:

1. Download its block file from the Census Bureau and run `geo_census_blocks` with `--congress`.
2. Add its number to `CONGRESSES`, rebuild and publish.

The same steps apply if a court changes a state's lines and the Census Bureau reissues the file; `census_source_sha256` tells the two builds apart. The Census file for the 120th was reissued on October 7, 2026, after the Supreme Court left Missouri's earlier districts in place.

HUD's district file describes only the 119th. Where it showed that HUD's tract is wrong, other Congresses use the 2020 housing in the ZIP's own Census area (`census_zip_area_housing`).

`geo_cd119_county` and `geo_cd119_ct_town_bridge` cover the 119th only. They already have a `congress` column.

## Identifier Grammar & Edge-Case Conventions

All identifiers conform to RefSpec's pinned Census TIGER/Line grammar (`src/spicy_regs/reference/refspec/census-county-geoid.json` and `definitions-bundle.v1.json`):

- **USPS `zip5` vs Census ZCTA5:** `zip5` is a 5-digit zero-padded USPS postal delivery code stored strictly as `VARCHAR`, not a Census ZCTA polygon. Non-residential / PO-box-only / unique-organization ZIPs (such as `00501` or `20515`) carry `res_ratio = 0.0`, `tot_ratio = 1.0`, and `is_non_residential_zip = TRUE`.
- **119th Congressional District (`district_geoid`, `cd-119`):** Four-character `STATE + CD` (`VARCHAR`), preserving `'00'` at-large states and normalizing HUD delegate aliases (`1100`, `6600`, `7200`, `7800`) to Census `'98'` delegate codes (`1198`, `6698`, `7298`, `7898`) so `district_geoid` joins directly to `census_acs_congressional_district_observations` and `geo_cd119_county`. The verbatim HUD code remains in `source_cd_geoid`. Six HUD rows that are not valid 119th Congress districts (`0012`/`0045`/`0048` unassigned fractions and `6800` Wake Island) retain `source_cd_geoid` with `district_geoid = NULL` and explicit `geoid_status` so per-ZIP `tot_ratio` sums stay exact (`1.0 +/- 0.001`).
- **2022+ County & CT Planning Regions (`county_geoid`, `county-fips-2022`):** Five-digit `STATE + COUNTY` (`VARCHAR`), adopting Connecticut's nine 2022+ Planning Regions (`09110`–`09190`) and rejecting legacy CT county codes (`09001`–`09015`) and retired pre-2020 counties. Eight HUD Pacific placeholder rows (`00060`, `00064`, `00068`, `00070`) remain verbatim in `source_county_geoid` with `county_geoid = NULL`.
- **Water-only districts (`ZZ`):** `geo_cd119_county` preserves Census water-only areas (`17ZZ` IL, `33ZZ` NH) with `is_water_only_district = TRUE` and `arealand_part_sqm = 0`; filter `WHERE NOT is_water_only_district` for land-weighted district aggregations.

## Plain SQL Join Examples

Because split ZIPs map one `zip5` to multiple districts or counties, weight counts and dollar amounts by `res_ratio` (individuals/households), `bus_ratio` (businesses/organizations), or `tot_ratio` (all addresses) — or filter `is_primary_cd` / `is_primary_county` for a 1:1 primary assignment:

```sql
-- 1. FEC individual donor totals allocated to 119th Congressional Districts (fec-query)
SELECT
  x.district_geoid,
  x.state_abbr,
  SUM(CAST(r.amount AS DOUBLE) * x.tot_ratio) AS weighted_amount_usd
FROM fec_receipts r
JOIN geo_zip_cd119 x
  ON LEFT(TRIM(r.contributor_zip), 5) = x.zip5
WHERE x.district_geoid IS NOT NULL
GROUP BY x.district_geoid, x.state_abbr
ORDER BY weighted_amount_usd DESC
LIMIT 20;

-- 2. IRS Form 990 nonprofit revenue allocated to Census 2022 counties via irs_eo_bmf
SELECT
  x.county_geoid,
  x.state_abbr,
  COUNT(DISTINCT f.ein) AS distinct_nonprofits,
  SUM(CAST(f.revenue_usd AS DOUBLE) * x.tot_ratio) AS weighted_revenue_usd
FROM irs990_filings f
JOIN irs_eo_bmf b
  ON f.ein = b.ein
JOIN geo_zip_county x
  ON LEFT(TRIM(b.zip_code), 5) = x.zip5
WHERE x.county_geoid IS NOT NULL
GROUP BY x.county_geoid, x.state_abbr
ORDER BY weighted_revenue_usd DESC
LIMIT 20;

-- 3. USAspending recipient totals allocated to 119th Congressional Districts via sam_entities
SELECT
  x.district_geoid,
  x.state_abbr,
  COUNT(DISTINCT r.uei) AS distinct_recipients,
  SUM(CAST(r.total_award_amount AS DOUBLE) * x.tot_ratio) AS weighted_award_usd
FROM usaspending_recipients r
JOIN sam_entities s
  ON r.uei = s.uei
JOIN geo_zip_cd119 x
  ON LEFT(TRIM(s.zip_code), 5) = x.zip5
WHERE x.district_geoid IS NOT NULL
GROUP BY x.district_geoid, x.state_abbr
ORDER BY weighted_award_usd DESC
LIMIT 20;
```

## Refresh Cadence & Local Replay

- **Quarterly HUD USPS refresh cadence:** HUD Office of Policy Development and Research publishes updated USPS ZIP crosswalks quarterly (Q1, Q2, Q3, Q4, typically 4–6 weeks after quarter close) via the free HUD User API (`https://www.huduser.gov/hudapi/public/usps?type=<2|3|5>&query=All&year=<YYYY>&quarter=<Q>`, requiring a free registered bearer token).
- **Congressional boundary refresh cadence:** Census `rel2020_cd119_county_2022` and `rel2020_cd119_ct_town_bridge` stay pinned for the 119th Congress (2025–2027) and will roll to a versioned `cd-120` cohort once Census publishes 120th Congress relationship files.
- **Census block input (once per Congress):** download the Congress's block file (such as `cd119.zip`), `tab20_zcta520_tabblock20_natl.txt` and every state's `<state>2020.pl.zip` from the addresses in `geo_census_blocks.py`, then write `census_tract_zcta_cd119_2020.parquet` and its receipt into the corpus directory:

```sh
uv run python -m spicy_regs.pipelines.geo_census_blocks \
  --congress 119 \
  --districts-zip "$RAW/cd119.zip" \
  --zip-areas "$RAW/tab20_zcta520_tabblock20_natl.txt" \
  --counts-dir "$RAW/pl" \
  --output-dir "$HUD_CORPUS_DIR"
```

- **Offline rebuild from verified local corpus:**

```sh
uv run python -m spicy_regs.pipelines.geo_crosswalks \
  --corpus-dir "$HUD_CORPUS_DIR" \
  --hud-period 2026q3 \
  --output-dir "$GEO_OUTPUT_DIR"
```

The builder verifies every `.sha256.json` companion receipt, enforces RefSpec GEOID grammar and `1.0 +/- 0.001` split-ZIP ratio conservation, enforces the `8 MiB` total family size guard, and emits an ordinary `build_generation` directory ready for `publish-local-generation --family geo-crosswalks`.
