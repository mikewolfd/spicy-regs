# Replay and verify an EPA release

Each family starts with private, dated EPA originals. SpicyDocs reads those
files. SpicyRegs checks the source hashes, writes the public columns and
builds a generation with source evidence. A successful local build leaves
publication unchanged.

## Choose the inputs

Use the SpicyDocs guide `docs/sources/epa.md` and its endpoint table to
identify the publisher files. The [family definitions](../src/spicy_regs/epa_catalog.py)
list the input tables in `SOURCES`, the outputs in `FAMILIES` and the fields
that identify each observation in `IDENTITY`. Choose a single dated revision
of each cumulative file. Keep source bytes and manifest paths private.

| Family | Input tables | Additional output |
| --- | --- | --- |
| `epa-echo-water` | [Program links](tables/epa_frs_crosswalk.md), [NPDES facility interests](tables/epa_echo_facilities.md), [CAFO permit components](tables/epa_echo_cafo_permits.md), [enforcement activities](tables/epa_echo_cases.md), [Superfund sites](tables/epa_sems_sites.md) | [Program IDs with a unique registry match or an ambiguity count](tables/epa_frs.md) |
| `epa-sdwis-pfas` | [Systems](tables/epa_sdwis_systems.md), [violations](tables/epa_sdwis_violations.md), [monitoring results](tables/epa_ucmr5_results.md) | |
| `epa-rfs-fifra` | [Generation](tables/epa_rfs_generation.md), [producer types](tables/epa_rfs_origins.md), [retirements](tables/epa_rfs_retirement.md), [refinery petitions](tables/epa_rfs_sre.md), [registrations](tables/epa_fifra_ppls.md), [use limitations](tables/epa_fifra_blt.md), [chemical production](tables/epa_tsca_cdr.md) | [Distinct base products](tables/epa_fifra_products.md) |
| `epa-air-ghgrp` | [Greenhouse gases](tables/epa_ghgrp_facilities.md), [power plant emissions](tables/epa_campd_emissions.md), [air quality design values](tables/epa_aqs_design_values.md) | |

Keep the original ZIP for both tables when the same archive supplies
multiple members. Supply separate input entries for different reports,
such as the Superfund active inventory and contaminant workbook. A
truncated API page cannot establish release coverage. The publisher
must retain the selection criteria for a bounded extract. Use authorized
CAMPD exports and remove credentials from every recorded locator.

## Build from local files

Use a release of SpicyDocs that includes `source_catalog.epa_readers` and
the PDF and workbook extras. Until the coordinated wheel update, run the
three source trees together. A frozen installation of the earlier wheel
cannot run this pipeline.

This example expects the original drinking water ZIPs and a file named
`release.json` in the same private directory. Set `observed` to the actual
capture date. The manifest pins each source by its full SHA-256. Hashing
a prefix, changing a source file or omitting an input invalidates the replay.

```sh
export INPUT_DIR=private/water
export OBSERVED_ON=2026-12-31
uv run --frozen python - <<'PY'
import hashlib
import json
import os
from pathlib import Path
from spicy_docs.sources.epa_sdwis_ucmr5 import SDWIS, UCMR5

root = Path(os.environ["INPUT_DIR"])
observed = os.environ["OBSERVED_ON"]
inputs = []
digests = {}
for table, url in [
    ("epa_sdwis_systems", SDWIS),
    ("epa_sdwis_violations", SDWIS),
    ("epa_ucmr5_results", UCMR5),
]:
    path = url.rsplit("/", 1)[1]
    if path not in digests:
        with (root / path).open("rb") as stream:
            digests[path] = hashlib.file_digest(stream, "sha256").hexdigest()
    inputs.append(dict(table=table, path=path, url=url,
                       observed_on=observed, sha256=digests[path]))
with (root / "release.json").open("x", encoding="utf-8") as out:
    json.dump(dict(family="epa-sdwis-pfas", as_of=observed, inputs=inputs), out)
PY
```

For an offline rehearsal, choose a new build directory. Keep the private
archive separate from the generation. The local publication check uses a
saved index in this example. Use a current index for comparisons with a
previous release.

```sh
uv run --frozen python -m spicy_regs.pipelines.epa \
  --family epa-sdwis-pfas --manifest private/water/release.json \
  --archive-root private/rehearsal-raw --output-dir private/build > private/build.json
uv run --frozen python -c 'import json; from spicy_regs.sources.publication import empty_index; print(json.dumps(empty_index()))' > private/empty.json
uv run --frozen publish-local-generation --dry-run --deep-audit \
  --scratch-raw --live-index private/empty.json --require-odcs-contract \
  --family epa-sdwis-pfas --generation private/build/generation \
  --evidence "$(jq -er .sourceEvidence private/build.json)" --output private/rehearsal
```

The [pipeline](../src/spicy_regs/pipelines/epa.py) checks local files before
and after transformation. The [writer](../src/spicy_regs/transforms/build_epa.py)
sorts by lowercase `row_key`, collapses identical observations and rejects
conflicting ones. Keys preserve case in the underlying identifiers. For
example, `mi-abc` and `MI-ABC` identify separate program links. Compare
source columns across releases. A Superfund observation also includes the
report digest, so different reports can describe the same cleanup unit.
A bulletin limitation can apply to several areas or registration numbers
in one county. Keep those records separate.

The writer checks every Zstandard-compressed Parquet row group against
the 150,000-byte sourceBlocks limit before replacing any output.
Inspect `dry-run.json` for the generation digest, evidence, table sizes and
previous generation. The [offline tests](../tests/test_epa_families.py)
also read the files through the Data Design Kit (DDK) bridge. Install the
`ddk-bridge` group for this test.

## Refresh after the release owner stages the originals

The [shared workflow](../.github/workflows/_refresh-epa.yml) reads the
manifest from `epa/<family>/manifests/<manifest-sha256>.json` in private
storage. Store the original bytes at `epa/<family>/objects/<sha256>`.
Use lowercase hexadecimal digests without a prefix. Do not put secrets
or signed URLs into a manifest. The replay reads only objects selected
by digest. It never follows a URL from the manifest.

| Workflow | Release variable | Scheduled verification |
| --- | --- | --- |
| [ECHO and Superfund](../.github/workflows/refresh-epa-echo-water.yml) | `EPA_ECHO_WATER_MANIFEST_SHA256` | Weekly |
| [Drinking water](../.github/workflows/refresh-epa-sdwis-pfas.yml) | `EPA_SDWIS_PFAS_MANIFEST_SHA256` | Quarterly |
| [Fuels and pesticides](../.github/workflows/refresh-epa-rfs-fifra.yml) | `EPA_RFS_FIFRA_MANIFEST_SHA256` | Monthly |
| [Air](../.github/workflows/refresh-epa-air-ghgrp.yml) | `EPA_AIR_GHGRP_MANIFEST_SHA256` | Quarterly |

A schedule checks the selected release only when its variable is set and
skips the last successfully verified digest. The schedule does not discover
new publisher releases. Reuse fixed historical object hashes. Dispatch a
specific manifest to replay a correction. Only a manual dispatch on
`main` with `skip_upload` disabled can publish. It passes the prior digest
from the dry run to the publication check. The first release has no prior
digest. Publication uses the shared raw archive on the runner.

## Interpret the links

- Qualify every facility link by program and identifier. Inspect
  `registry_count` before using a registry match. Check TRIS and registry
  together for TRI. Plant codes and greenhouse gas identifiers cannot
  establish organizational ownership.
- NAICS 112 live-animal agriculture falls outside routine Toxics Release
  Inventory (TRI) reporting under EPCRA § 313. Check [covered sectors under
  40 CFR § 372.23](https://www.epa.gov/toxics-release-inventory-tri-program/tri-covered-industry-sectors)
  separately for other activities. Do not join CAFO permits directly to TRI
  or interpret missing reports as zero releases.
- For CAFO permits, count distinct permits before comparing county
  agriculture measures. Ambiguous counties remain unresolved. For
  use limitations, require an explicit county intersection. For refinery
  petitions, use national cropland in matching census years only.
- Select one inventory quarter for a water comparison. A system may serve
  several counties. Keep regional water system codes in `pwsid` and reserve
  `state_pwsid` for the RefSpec pattern with a two-letter prefix.
- Keep non-detects and confidential cells separate from measured zero.
  Compare gas mass at the same facility, year and subpart. Inspect the
  warming potential vintage before comparing equivalents.

The [join definitions](../src/spicy_regs/table_joins.py) mark these links
unmeasured until a release supplies coverage evidence. A registered table
can appear in the dictionary before it has a published generation.
