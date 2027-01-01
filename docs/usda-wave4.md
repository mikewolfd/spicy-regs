# Rebuild USDA program data

Use the [family registry](../src/spicy_regs/usda_wave4_tables.py) to choose a
release. Each family builds independently. The [published columns](tables/)
and [Arrow schemas](../src/spicy_regs/schemas/usda_wave4.py) describe what
leaves private storage. Reader code and the dated publisher checks live in
`spicy-docs` under `src/spicy_docs/sources/` and `docs/sources/usda-wave4-*.md`.

## Choose the source and the unit of observation

| Family | Reader | Retain together |
| --- | --- | --- |
| `usda-fsa-programs` | `usda_fsa` | Payment parts for the entire release, county ARC/PLC rows, crop acreage, Conservation Reserve Program (CRP) stocks and expirations, and dated Congressional Budget Office (CBO) outlays |
| `usda-ams-markets` | `usda_ams_lmr` | Livestock Mandatory Reporting (LMR) JSON sections, authorized My Market News responses, meat price spreads and annual four-firm market shares |
| `usda-nrcs-conservation` | `usda_nrcs_rca` | Public county practice totals and county or state application backlogs |
| `usda-fas-trade` | `usda_fas_trade` | Weekly export sales, monthly trade by partner and commodity, and Production, Supply and Distribution snapshots |
| `usda-rd-infrastructure` | `usda_rd_infrastructure` | Facility transactions, Rural Utilities Service awards, service counties and approved ReConnect tract intersections |

Check the coverage and dates of the supplied releases independently of
the parser. Obtain gated files through an authorized
publisher route. Stop on a refusal or challenge. Keep an unavailable source
distinct from a publisher returning no records.

## Find a table or schema

Select a family for its Open Data Contract Standard (ODCS) file or a table for its public fields and joining guidance.

- [`usda-ams-markets`](../data_dictionary/odcs/families/usda-ams-markets.odcs.json) — [`usda_ams_cr4`](tables/usda_ams_cr4.md), [`usda_ams_lmr`](tables/usda_ams_lmr.md), [`usda_ams_market_news`](tables/usda_ams_market_news.md), [`usda_ers_meat_spreads`](tables/usda_ers_meat_spreads.md)
- [`usda-fas-trade`](../data_dictionary/odcs/families/usda-fas-trade.odcs.json) — [`usda_fas_esr`](tables/usda_fas_esr.md), [`usda_fas_gats`](tables/usda_fas_gats.md), [`usda_fas_psd`](tables/usda_fas_psd.md)
- [`usda-fsa-programs`](../data_dictionary/odcs/families/usda-fsa-programs.odcs.json) — [`usda_cbo_farm_baseline`](tables/usda_cbo_farm_baseline.md), [`usda_fsa_578`](tables/usda_fsa_578.md), [`usda_fsa_arc_plc`](tables/usda_fsa_arc_plc.md), [`usda_fsa_crp`](tables/usda_fsa_crp.md), [`usda_fsa_crp_cap`](tables/usda_fsa_crp_cap.md), [`usda_fsa_payments`](tables/usda_fsa_payments.md)
- [`usda-nrcs-conservation`](../data_dictionary/odcs/families/usda-nrcs-conservation.odcs.json) — [`usda_nrcs_backlog`](tables/usda_nrcs_backlog.md), [`usda_nrcs_practices`](tables/usda_nrcs_practices.md)
- [`usda-rd-infrastructure`](../data_dictionary/odcs/families/usda-rd-infrastructure.odcs.json) — [`usda_rd_community_facilities`](tables/usda_rd_community_facilities.md), [`usda_rd_reconnect_pfsa`](tables/usda_rd_reconnect_pfsa.md), [`usda_rus_electric_awards`](tables/usda_rus_electric_awards.md), [`usda_rus_service_areas`](tables/usda_rus_service_areas.md)
- [`usda-ers-context`](../data_dictionary/odcs/families/usda-ers-context.odcs.json) — [`usda_ers_rucc_2023`](tables/usda_ers_rucc_2023.md), [`usda_ers_uic_2024`](tables/usda_ers_uic_2024.md)

## Pin a release

Keep `manifest.json` beside the original files in restricted storage. Each
entry needs a simple filename, source table, credential-free publisher URL,
lowercase SHA-256 of the original bytes and any reader options. For example,
this **partial** manifest pins one complete ARC query observed on 2027-01-01.
The pipeline rejects it until the other source tables are present.

```json
{
  "family": "usda-fsa-programs",
  "files": [
    {
      "name": "arc-2024-1.json",
      "table": "usda_fsa_arc_plc",
      "url": "https://services.arcgis.com/LLVEmB8Lsae3Um4s/arcgis/rest/services/2024_ArcCounty_Tabular/FeatureServer/6/query?where=OBJECTID%3D1&outFields=*&resultRecordCount=1&returnGeometry=false&f=json",
      "sha256": "7a561fc04cae119b501af1f1dbf42b07f97217165f4cdf7b32ea795d74503aac",
      "options": {"format": "arcgis"}
    }
  ]
}
```

Supply each source table in the registry. Omit `usda_fsa_crp_cap`, which the
build derives from repeated county stocks. Use distinct disjoint parts for
large inputs. See `MAX_FILE` and `MAX_MANIFEST` in the [pipeline](../src/spicy_regs/pipelines/usda_wave4.py)
and `MAX_BYTES` in the shared reader for size limits. Archive the mapping,
input URLs, originals and manifest privately. The table's `source_set_sha256`
covers the sorted list of URL, checksum and options for each part. It cannot
reconstruct the original input. The evidence journal records hashes only.

- Keep recipient files out of public storage. Use neutral filenames and URLs
  without names, account numbers or access parameters. Submit every part in
  the same run. For the headerless payment layout, set `format` to
  `payment_layout` and supply an edition-specific `program_codes` object that
  maps the published numeric strings to reviewed program abbreviations. For
  workbooks, set `format` to `xlsx`, choose `sheet`, one-based `header_row`
  and a `columns` map from published headings to the reader's field names.
  Cells need at least 11 distinct customers. The reader checks complementary
  suppression across categories, programs and counties before releasing rows.
  Never publish subtotals that would reverse suppression. Counts can overlap.
  The reader nets signed transactions within each cell. Preserve the sign of
  the balance, including negative refunds and adjustments.
- For CBO, pass `vintage` as an ISO date, `program` and an explicit dollar
  `scale` for labeled outlay rows. Check the full ten-year horizon against
  the release. For CRP, compare the stock to reported county cropland once.
  The 25% screen cannot establish a violation or a waiver.
- Supply LMR responses separately. The reader pairs only matching dates,
  regions and reporting periods. For concentration tables, keep the original
  annual PDF, selected page and extraction command with the retained layout
  text. Set `format` to `layout`. For NRCS use only public summaries.
  Sign and unit conventions for shipments, sales and balances differ.
- Supply rural assistance by transaction. A loan face value can remain in
  the historical series after repayment. Link a hospital cost report using
  an explicit certification number. Do not infer it from project location.

For the territory tables, install GDAL with SQLite and GEOS support. Retain
the original layers, hashes, selection, feature counts and boundary vintage
beside the generated CSV. Use `electric` and county polygons for utility areas.
Use `reconnect` and tract polygons for approved service areas. Positive area
establishes overlap only. The sampled ReConnect layer is historical.

```sh
uv run --frozen python -m spicy_regs.transforms.usda_pfsa \
  --kind reconnect --service "$SERVICE" --boundaries "$TRACTS" \
  --service-count "$SERVICE_N" --boundary-count "$TRACT_N" \
  --vintage "$VINTAGE" --output "$RELEASE/overlaps.csv"
```

## Build and check

Use the integrated reader wheels in CI. Until the shared wheel update, use
the matching source trees on `PYTHONPATH` with the existing reader environment.
The code never retrieves URLs from the manifest. The optional R2 mode reads
a retained copy of that same release.

```sh
set -euo pipefail
umask 077
uv run --frozen python -m spicy_regs.pipelines.usda_wave4 \
  --family "$FAMILY" --manifest "$RELEASE/manifest.json" --output-dir "$BUILD" \
  | tee build.json
uv run --frozen publish-local-generation --family "$FAMILY" \
  --generation "$BUILD/generation" --evidence "$(jq -er .sourceEvidence build.json)" \
  --require-odcs-contract --dry-run --output "$BUILD/check"
```

[The integration tests](../tests/test_usda_wave4.py) exercise all families
against local publication and the Data Design Kit (DDK) bridge. They verify
the ODCS schema and sorted Zstandard row groups
before accepting the generation. A production DDK dry run also needs published
families. It refuses a catalog that would drop published tables.

Use [the acreage query](usda-insured-planted.sql) with reviewed commodity
mappings and matching county vintages. When the acreage file lacks insurance
codes, put an array of exact matches in `options.commodity_crosswalk`.
An example entry for a synthetic row is
`{"program_year":2024,"crop":"Corn","crop_type":null,"intended_use":null,"irrigation":null,"rma_commodity_code":"0041"}`.
Null matches a missing field only. Review each actual stratum before inclusion.
The crosswalk participates in the release hash. The query compares insured acres
for 01, 02 and 03 with reported planted acres. Both sides aggregate before
joining. Prevented and failed acres never increase the denominator.
An excess can reflect different coverage or planting definitions. Review
it instead of capping it at 100%. Unmatched or incomplete measures stay null.

## Refresh or backfill

The `refresh-usda-wave4-*` jobs read private snapshots under
`usda-wave4/{family}/{release}/` in `R2_RAW_BUCKET`. Stage the complete
snapshot and its manifest before moving the `latest` copy. Retain a named
immutable copy for replay. Schedules validate the latest available snapshot.
They cannot acquire gated inputs. Only an explicit dispatch on main with
`skip_upload` disabled can publish. Workflow artifacts contain receipts.

[Historical backfill](../.github/workflows/refresh-usda-wave4-backfill.yml)
runs on dispatch only. It reuses the annual RMA ZIP reader for 1989–2026 and
the private QuickStats archives for 2002–2022. Keep the district profile
specific to 2022. The 2017 migrant-worker questionnaire change and the
post-2014 wetland program rename limit trend comparisons. Rehearse the
short rolling insurance window separately so it cannot automatically
replace the historical panel. ERS county codes and RD housing use their
existing family jobs. Keep legacy Connecticut counties separate from the
new planning regions.

## Bounded Parquet checks on 2027-01-01 UTC

The ARC query above returned HTTP 200 with 1,989 bytes and one observation.
The [ERS beef CSV](https://www.ers.usda.gov/media/5020/choice-beef-values-and-spreads-and-the-all-fresh-retail-value.csv?v=22179)
returned 50,643 bytes with SHA-256
`47ac6dd2942d7ba0cbf0ad156bd93000c80fa85cec6671a6fe2cb00ac5b3fb34`.
Its 546 rows formed two compressed groups. Maximum group sizes were 848
bytes for ARC and 18,311 bytes for beef. The checks used the file digest as
a test pin. Actual releases use the manifest digest described above.

Set `URL` to either link. The following bounded check discards the output.

```sh
uv run --frozen python - "$URL" <<'PY'
from hashlib import sha256
from pathlib import Path
import subprocess, sys, tempfile
from spicy_docs.sources.usda_ams_lmr import iter_ers_meat_spreads
from spicy_docs.sources.usda_fsa import ARC_LAYER, iter_fsa_arc_plc
from spicy_regs.transforms.build_usda_wave4 import write_table
from spicy_regs.transforms.usda_parquet import verify_source_blocks_layout
url = sys.argv[1]
agent = "SpicyDocs/USDA-W4 (+https://spicygov.ai; bounded source schema check)"
data = subprocess.check_output(["curl", "-fsS", "--max-time", "12", "--max-filesize",
                                "98304", "--user-agent", agent, url])
if url.startswith(ARC_LAYER + "/query?"):
    table, rows = "usda_fsa_arc_plc", iter_fsa_arc_plc(data, format="arcgis")
else:
    table, rows = "usda_ers_meat_spreads", iter_ers_meat_spreads(data)
digest = sha256(data).hexdigest()
with tempfile.TemporaryDirectory() as tmp:
    path = write_table(table, rows, digest, Path(tmp))
    print(digest, verify_source_blocks_layout(path, "record_key"))
PY
```

For the 2026-12-28 cattle reports the bounded check on 2027-01-01 also
matched the separate cash and alternative response files within each region.
The five-area counts were 41,705 cash, 152,987 formula, 19,250 negotiated grid
and 15,401 forward contract. National counts were 54,091, 168,315, 23,078 and
22,302 respectively. These are dated observations among the selected purchase
types. They are not shares of the entire cattle supply. The source set hash
was `18e267c2146c102e0b8f82491bf034833eaf07cde058227a59b0e0d2e50d7661`.
The eight rows fit one 1,908-byte compressed group.

```sh
uv run --frozen python - <<'PY'
from pathlib import Path
from tempfile import TemporaryDirectory
import hashlib, subprocess
from spicy_docs.sources.usda_ams_lmr import LMR_REPORTS, iter_lmr_release
from spicy_regs.pipelines.usda_wave4 import Input, _digest
from spicy_regs.transforms.build_usda_wave4 import write_table
from spicy_regs.transforms.usda_parquet import verify_source_blocks_layout
agent = "SpicyDocs/USDA-W4 (+https://spicygov.ai; bounded source schema check)"
parts = []
with TemporaryDirectory() as tmp:
    for slug in (2477, 2474, 2481, 2478):
        url = f"{LMR_REPORTS}/{slug}?q=report_date=12/28/2026"
        data = subprocess.check_output(["curl", "-fsS", "--max-time", "9", "--max-filesize",
                                        "16384", "--user-agent", agent, url])
        path = Path(tmp) / f"{slug}.json"
        path.write_bytes(data)
        parts.append(Input(path, url, hashlib.sha256(data).hexdigest(), {}))
    rows = list(iter_lmr_release(i.path for i in parts))
    print([(r["slug"], r["purchase_type"], r["head_count"]) for r in rows])
    output = write_table("usda_ams_lmr", rows, _digest(parts), Path(tmp))
    print(_digest(parts), verify_source_blocks_layout(output, "record_key"))
PY
```
