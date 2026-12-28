# Zero-Copy DDK Catalog & Iceberg v2 Bridge (`ddk-catalogs/spicy-regs/`)

`spicy-regs` exposes an additive, zero-copy [Data Design Kit (DDK)](https://github.com/mikewolfd/data-design-kit)
catalog and Apache Iceberg v2 table-metadata bridge over existing immutable Cloudflare R2 Parquet
generations (`generations/<family>/<sha256>/`) and materialized rulemaking snapshots
(`materialized/rulemaking/snapshots/<snapshot_id>/`).

The bridge is implemented in `src/spicy_regs/ddk_bridge.py` (`publish-ddk-bridge` /
`python -m spicy_regs.ddk_bridge`) and isolated behind the optional `ddk-bridge` dependency group
(`uv sync --group ddk-bridge`) so base CLI and MCP deployments remain lean and independent of `ddk`.

---

## 1. Additive Shadow R2 Layout

All bridge artifacts live inside the existing verified bucket `spicy-regs` (publicly served at
`https://data.spicygov.ai`) under one isolated prefix, aligned with sibling `congressional-tech`'s
`ddk-catalogs/congressional-tech/` layout:

```text
s3://spicy-regs/
├── publication.v2.json                                      [UNTOUCHED — existing live index]
├── explorer-metadata.v1.json                                [UNTOUCHED — existing explorer metadata]
├── pins/archive-releases.json                               [UNTOUCHED — outbound CT pin]
├── generations/<family>/<gen_sha256>/
│   ├── artifact.json                                        [UNTOUCHED — existing generation root]
│   ├── <table>.parquet                                      [UNTOUCHED — zero-copy referenced]
│   └── <table>/<col>=<val>/part-NNNNNN.parquet              [UNTOUCHED — zero-copy referenced]
├── materialized/rulemaking/
│   ├── latest.json                                          [UNTOUCHED — existing rulemaking pointer]
│   └── snapshots/<snapshot_id>/
│       ├── manifest.json                                    [UNTOUCHED — existing snapshot manifest]
│       └── <table>.parquet                                  [UNTOUCHED — zero-copy referenced]
└── ddk-catalogs/
    └── spicy-regs/                                          [NEW — 100% owned by ddk_bridge]
        ├── current.json                                     [CAS pointer; Cache-Control: no-store]
        └── releases/
            └── <release_id>/                                [64-hex content-addressed, create-only]
                ├── catalog/
                │   ├── catalog.ddk.json                     [immutable; canonical DDK catalog]
                │   ├── catalog.lock.json                    [immutable; SHA-256 lock + Iceberg pins]
                │   ├── catalog.report.json                  [immutable; decision == "passed"]
                │   ├── discovery.graph.jsonld               [immutable; JSON-LD knowledge graph]
                │   ├── discovery.dcat.json                  [immutable; W3C DCAT-AP catalog]
                │   └── release.manifest.json                [immutable; max-age=31536000, immutable]
                └── iceberg/
                    └── <table_name>/
                        └── metadata/
                            └── <release_id[:16]>.metadata.json  [immutable; Iceberg v2 metadata]
```

> **Canonical DDK filenames:** DDK's `load_catalog_artifacts` fails closed on extra files inside
> `catalog/`. The bridge therefore emits canonical DDK filenames (`catalog.lock.json` and
> `discovery.graph.jsonld`) rather than legacy aliases (`ddk.lock.json`, `catalog.jsonld`).
>
> **Iceberg v2 Wave 1a scope:** Wave 1 emits verified Iceberg v2 table metadata JSON descriptors
> (`iceberg/<table>/metadata/<release_id[:16]>.metadata.json`) whose `icebergSnapshot.metadataLocation`
> resolves HTTP 200 identically to its uploaded `remote_key`. Emitting Avro `manifest-list` /
> `manifest` files for external `iceberg_scan` SQL engines is tracked separately as a Wave 1b
> follow-up.

---

## 2. Enrollment and determinism

`data_dictionary/odcs/manifest.json` lists the enrolled generation families and the
separately published `rulemaking` snapshot. `--families all` checks the full enrollment
against the live publication index. Every selected contract must match its live table list
exactly. `ecfr-snapshots` has a source directory entry and no live table-bearing generation.

After `refresh-consumers` succeeds, the scheduled sweep checks state program approvals,
refreshes the [key indexes](#name-the-key-indexes-that-match), then calls
`publish-ddk-bridge.yml`. Resuming a scheduled sweep runs the same steps.

The approvals job compares the versions of `federal_register.parquet` and
`federal_register_document_bodies.parquet` with the versions used to build
`state_program_approvals.parquet`. It builds the table on the first run and
rebuilds it when either input changes. When both versions match, it skips both
downloads. A failed check or rebuild leaves the previous DDK release in place.

The bridge compares each regulatory rollup's recorded inputs with the selected publication
index. It uses the producers' declared local and remote inputs, including the rulemaking
snapshot's native inputs. The comparison covers the generation digest, table digest or
partition descriptor, and size. See `rollup_inputs` in the dry-run or publish receipt.
The bridge checks the source index and rulemaking pointer at storage again immediately
before it selects the new DDK release. If either changed, the hosted publisher uses
`--rebuild-on-input-change` to start one fresh build. It checks every rollup again
and still requires the same prior DDK release. A second change stops publication.
A timed-out public GET or HEAD request gets one new connection. A retried range
request reads the same bytes and still requires a matching partial response.
Other failed checks stop the build.
For a mismatched input, rebuild the affected rollup first. Independently scheduled
families outside the regulatory refresh keep their own publication cycles.

For a forced rebuild, run `rollup-state-program-approvals.yml` with `skip_upload`
turned off. Running the bridge directly only checks the inputs. Before the first
approvals publication, `--families all` omits the table. After that, stale inputs
stop publication. Standalone readback uses the selected release's own table list,
even if the source index advances.

Publishing a smaller set of families over an existing catalog would hide tables
from readers. The bridge rejects that change. Use a separate `--bridge-prefix`
for a smaller catalog.

Scheduled and manual GitHub Actions runs default to `all`. Manual runs also accept
`pilot` or a comma-separated list of family slugs. The standalone bridge CLI defaults to these
pilot families.

- Legislative (`spicycongress` domain): `amendments`, `bill-family`, `committee-rosters`,
  `members`, `nominations`, `roll-call-votes`
- Regulatory (`spicygov` domain): `federal-register`, `rulemaking`

Key mapping guarantees:

- **Internal artifacts excluded:** `rulemaking`'s internal `etl_receipts.parquet`
  (`visibility == "internal"`) is excluded from the public catalog; the remaining public tables
  must match `data_dictionary/odcs/families/rulemaking.odcs.json` 1-to-1.
- **Partitioned & multi-part tables:** Split tables (such as `bill_sections` partitioned by
  `congress`) map directly from `publication.v2.json` members with exact row and byte-size sum
  verification. If a split family (such as `fec-query`) stores multiple `part-NNNNNN.parquet`
  files under the same partition tuple, the collector automatically appends a deterministic `_part`
  tie-breaker key derived from the filename stem so DDK's unique-partition-tuple invariant holds.
- **Strict Arrow parity:** Every table validates against `odcs_contracts.DDK_ARROW_EXACT_PROFILE`
  (`urn:ddk:odcs:arrow-declaration:3`) with `normalize_arrow_encodings=False` and
  `check_column_order=True`. Readback passes exact `pyarrow.Schema` objects from
  `spicy_regs.odcs_contracts.odcs_schema_to_pyarrow` to preserve DuckDB's `"element"` list child
  field name.
- **Table definitions:** The bridge resolves the layer and origin for each enrolled table from
  `TABLE_LAYERS`. ODCS supplies the row meaning from the data dictionary. Builds require both.
- **Deterministic `release_id`:** `observed_at` is derived deterministically from the maximum
  upstream `publishedAt` / `asserted_at` timestamp across the bridged families, so repeated runs
  over unchanged upstream inputs produce the exact same `release_id`.

---

## Sources and publish dates

Each table's original sources come from `src/spicy_regs/explorer_sources.json`, the same list the
Explorer uses. A table's own entry replaces its family's. The bridge writes them as publisher records in
`extensions["urn:ddk:publisher:discovery"]`. A table with no stated source gets no record, and the DDK
site says that its source isn't stated. Don't guess one: leave it blank until the code or the agency's
page settles it.

The bridge also passes each family's `publishedAt` as the table's publish date. That date is when we
published the files, not when the source last changed.

## Name the key indexes that match

`scripts/publish_key_indexes.py` publishes small sorted files that map a key to row positions,
listed in `key-indexes.v1.json`. Newly built or rebuilt entries record `unique` and `footerSha256`,
and each newly built Parquet footer carries both `spicy_regs.key_index.v1` and vendor-neutral
`ddk.key_index.v1`; carried-forward legacy `tables` entries omit `footerSha256` and report
`unique: false` in the bridge extension until naturally refreshed or backfilled in controlled batches
with `--upgrade-metadata`. Its `tables` section holds one index per record identity, for spicygov.ai.
Its `secondKeys` section holds the other keys people follow into large tables, such as
`court_opinions.cluster_id`. `SECOND_KEYS` in `src/spicy_regs/key_index.py` is the only place to
add or retire one.

When a table needs multiple indexes rebuilt (its primary identity plus one or more `secondKeys`),
the publisher coalesces them via `key_index.build_key_indexes` into a single remote scan that
projects all needed key columns once, writing each sorted index Parquet from that scan. Full uncapped
runs (with `--tables` and `--max-rows` omitted) also prune retired `SECOND_KEYS` entries and
zero-row entries from `secondKeys` (and zero-row entries from `tables` when `--min-rows <= 1`), and
checkpoint `key-indexes.v1.json` immediately after every large build (`rows > large_threshold` or
duration > 60s).

The bridge lists every second key, and the identity index of each dataset of 16 MB or more, under
`extensions["urn:ddk:catalog:key-indexes"]`. During `publish_bridge`, the bridge reads
`key-indexes.v1.json` directly from R2 origin storage to avoid CDN cache lag right after
`key-indexes` completes. An index stores row positions, so the bridge lists one only if its recorded
files equal the files this release pins: same digests, row counts and sizes, in the same order, and
passing full DDK schema validation. It also checks that the index file is there. Index files are
named by digest and retention never deletes them, so an old release keeps working.

`key_indexes` in the receipt reports the result:

- `matched`: indexes the bridge offered to DDK.
- `listed`: indexes in the catalog DDK built. It equals `matched` unless DDK refused the extension.
  DDK before 0.3.0 drops the extension without an error, and `listed` is then 0.
- `mismatched`: built from other files, usually because the table changed after its index.
- `absent`: no index, or no file behind its entry (detailed in `absent_reasons`): datasets without a
  compact indexable identity (such as `fec_record_evidence` whose declared identity exceeds eight
  columns, and `grants_opportunity_observations` with no declared identity), large `rulemaking`
  snapshot tables (such as `rulemaking_dockets`, `rulemaking_documents`, and
  `rulemaking_lifecycles`, because `scripts/publish_key_indexes.py` reads `publication.v2.json`
  rather than `materialized/rulemaking/latest.json`), or a missing manifest/R2 object.
- `unlistable`: more than eight columns, a column the public contract does not disclose or is not
  scalar, or an entry whose manifest fields fail per-entry DDK validation.

An index only speeds up a lookup, so no index problem stops the catalog. If the manifest is missing or
unreadable, the release has no extension and `manifest` says why. If DDK refuses an entry, the bridge
builds the catalog again without the extension and `refused` says why. If the index job fails or is
skipped, the catalog still publishes, and the sweep's run ends in failure.

That failure does not repeat the sweep. The 18:25 retry exits if a scheduled run today finished its
`publish-ddk / publish` job and did not stop at its time budget. It sweeps again after anything that
kept the catalog from publishing, and whenever GitHub does not answer.

## Check live lookups after publication

After the daily catalog publication and federation refresh, [Check live DDK lookups](https://github.com/mikewolfd/spicy-regs/blob/main/.github/workflows/check-ddk-lookups.yml)
checks the selected SpicyGov release. Automatic calls require the full 64-hex release ID.
Run that workflow manually to check the current viewer.
It needs only public reads. The job reports failures by dataset and column and retains
`ddk-lookups.json` for 14 days. A failed survey leaves the publication in place.

The survey discovers both ends of equality links on tables of at least 64,000,000 bytes,
including links across catalogs. DuckDB reads the key columns, picks the most frequent
populated key in a deterministic prefix of up to 65,536 populated rows, and counts it and
an absent key across the whole table. The job reuses these expectations for unchanged file
digests, `hiveTypes`, and columns. It always calls the live viewer again, one request at a time.

A non-OK read, a request over eight seconds, wrong rows or pagination, missing or invalid
`urn:ddk:catalog:key-indexes` metadata, an eligible `key_index.SECOND_KEYS` entry absent from
the catalog extension, or an unexpected scan fails the job while still checking unaffected keys.
For each checked response, `check_page()` validates continuation metadata (`hasMore`, `continuation`,
`nextCursor`, and `total`) against the full DuckDB count rather than following `nextCursor` on scan
paths. A `total` must equal that count; a page with more to come may leave it out, because the viewer
gives one only when it counted every match. The receipt separates exact counts from page-only checks
(`totalKind`, `countVerification`, `exactCountVerified`, `keyResults`, and `counts`).
The survey requests the last match (`offset = count - 1`) on paged indexed reads of up to 1,000,000
matches (the viewer cannot walk its index much deeper within its read budget) and on paged scans whose `rowGroupsTotal` and column-scaled estimated Range requests fit within the viewer's
256-request cap (currently up to 48 row groups and 240 estimated requests). Larger reads record
`skipped_budget` (or `budget_exceeded` if a bounded attempt hits `remote_budget`, times out, or
exceeds eight seconds with otherwise valid evidence) with their measured limits and remain
`page_only`. A prefix of a composite key can legitimately scan above the viewer's
10,000-candidate limit. The JSON report records which requests required an index.

## Keep the public federation in sync

The SpicyGov fork calls [Refresh public DDK federation](https://github.com/mikewolfd/spicy-regs/blob/main/.github/workflows/refresh-ddk-federation.yml)
after a successful catalog publication on `main`. The same workflow runs every six hours to pick up
other publishers. Manual runs check the candidate by default. Enable `publish` to select it.
A dry run or verification of the catalog bridge never triggers a federation release.

Run a public check locally with the locked `ddk-bridge` dependency group and a new output directory.

```sh
uv run --frozen --group ddk-bridge python -m spicy_regs.ddk_federation --output /tmp/ddk-review
```

DDK discovers the reviewed catalog registrations, joins, and example from the pinned profile in
the published federation release (`objects/<sha256>/profile.json`). When invoked directly with
`ddk federation --refresh --federation-url ...`, `--prior-checks` can also reuse unchanged pinned
link results from a prior `checks.json` receipt (`spicy_regs.ddk_federation` exposes `--output`,
`--publish`, and `--allow-origin` only).
DDK resolves each publisher's selected release, checks the public files, then verifies
the joins with DuckDB. A changed or missing join requires review. To remove a published link, list it
with its reason in `table_joins.REMOVED_JOINS`; the refresh then drops it once. An unchanged release skips
Parquet reads and storage writes. For a new release the publisher can write only under
`ddk-catalogs/federation/`. It uploads immutable discovery files and conditionally changes
`current.json` after rechecking the member pointers and mutable files.

Inspect `resolved.json` for the member locks, `checks.json` for the checked candidate
and `selection.json` for the final result. A failed refresh leaves the individual catalog
publications independent. If the final public readback fails, compare the selected pointer with
the candidate before retrying. A successful refresh needs no RefSpec publication or viewer deployment.

## 3. Zero-Copy, CAS, Transport & Retention Invariants

1. **Zero Parquet uploads (`Boto3BridgeStorageAdapter`):**
   - Wraps `spicy_regs.sources.r2.verified_target_client()` (enforcing `VERIFIED_BUCKET == "spicy-regs"`
     and `VERIFIED_ENDPOINT`).
   - Hard-refuses any `.parquet` PUT (`CATALOG-ZERO-COPY-VIOLATION`) and any write outside
     `ddk-catalogs/spicy-regs/` (`CATALOG-WRITE-OUTSIDE-PREFIX`) before calling S3.
   - Strictly additive (`delete_object` is always refused).
2. **CAS & Cache-Control discipline:**
   - `ddk-catalogs/spicy-regs/current.json` requires `IfNoneMatch="*"` (bootstrap) or
     `IfMatch=<live_etag>` (update) and always sets `Cache-Control: no-store`. Cloudflare edge
     Cache Rules for `ddk-catalogs/spicy-regs/current.json` must respect origin `no-store`; when
     `purge_pointer_cache=True`, `publish_bridge` also invokes `cloudflare.purge_urls` immediately
     after CAS pointer commit and before post-commit anonymous HTTP readback.
   - Every object under `ddk-catalogs/spicy-regs/releases/<release_id>/*` requires create-only
     `IfNoneMatch="*"` and sets `Cache-Control: public, max-age=31536000, immutable`.
   - On HTTP 412/409 conflicts, immutable artifacts are checked for byte/SHA-256 identity and
     reused if identical; pointer conflicts abort cleanly (`CATALOG-REMOTE-CONFLICT`).
3. **Explicit `User-Agent` & Range readback (`AnonymousPublicFetcher`):**
   - Sends `User-Agent: spicy-regs-ddk-bridge/1.0`, `Cache-Control: no-cache`, and
     `Accept-Encoding: identity` (refusing 3xx redirects) so Cloudflare edge WAF on
     `https://data.spicygov.ai` never returns HTTP 403 Error 1010.
   - Before publishing, the bridge checks every public Parquet member's schema using HTTP Range
     requests. The publish receipt records each footer digest. After the pointer update, the
     bridge verifies the public release metadata and member sizes.
   - Standalone `--verify-live` rechecks schemas through public Range requests. These checks
     allow up to 128 MiB per footer for large tables. `--verify-member-bytes` opts into a full
     download and content digest check.
4. **R2 retention protection (`src/spicy_regs/generation_retention.py`):**
   - `_ddk_bridge_pins()` reads `ddk-catalogs/spicy-regs/current.json` -> `release.manifest.json`
     and pins every referenced `generations/<family>/<sha256>/` digest (plus its transitive
     managed parents) against weekly R2 pruning, failing closed if `current.json` exists but its
     manifest is unreadable or digest-mismatched.
   - `ddk_release_lock_pins()` resolves consumer `ddk-release-lock-pins` v1 documents (`bound` +
     `retained` releases) into the same protected keep set, verifying both `release_manifest_sha256`
     and `lock_sha256`.

---

## 4. Rollback & Invariance Bounds

- **Production invariance:** Existing `publication.v2.json`, `generations/<family>/<sha256>/artifact.json`,
  `materialized/rulemaking/latest.json`, `pins/archive-releases.json`, `data.spicygov.ai`, and
  `mcp.spicygov.ai` are never modified by bridge execution.
- **Instant rollback:** Because the shadow bridge is strictly additive under
  `ddk-catalogs/spicy-regs/`, rolling back requires zero changes to any existing generation or
  live index: either pause/revert the bridge publisher, repoint `ddk-catalogs/spicy-regs/current.json`
  via CAS to the previous `release_id`, or remove `ddk-catalogs/spicy-regs/` entirely with zero
  impact on existing consumers.

---

## 5. Immutable `ddk-release-lock-pins` v1 Cross-Repo Replacement Plan

Today, cross-repo dataset pinning uses two ad-hoc JSON schemas tightly coupled to bucket retention:

| Direction | Legacy Repo File | Live Pin URL | Current Limitation |
| --- | --- | --- | --- |
| `congressional-tech` -> `spicy-regs` | `congressional-tech/model/jobs/spicy-regs/spicy-regs.json` | `https://congressional-data.spicygov.ai/viewer-publications/pins/spicy-generations.json` | Manual per-table SHA-256 dict with stale `r2.dev` URLs; no ODCS/contract lock |
| `spicy-regs` -> `congressional-tech` | `spicy-regs/src/spicy_regs/archive_release_pins.json` | `https://data.spicygov.ai/pins/archive-releases.json` | Separate ad-hoc JSON format; no catalog/lock digest binding |

### Target Document (`format: "ddk-release-lock-pins"`, `version: 1`)

Each consumer publishes its own lock-pin document in **its own** R2 bucket (preserving strict
single-bucket write isolation); peer retention reads it over HTTPS:

```json
{
  "format": "ddk-release-lock-pins",
  "version": 1,
  "updated_at": "2026-11-28T06:00:00Z",
  "catalogs": {
    "spicy-regs": {
      "catalog_id": "urn:spicy-regs:catalog:public",
      "audience": "public",
      "catalog_base_url": "https://data.spicygov.ai/ddk-catalogs/spicy-regs",
      "bound": {
        "release_id": "<64-hex release_id>",
        "release_manifest_sha256": "<64-hex release.manifest.json sha256>",
        "lock_sha256": "<64-hex catalog.lock.json sha256>"
      },
      "retained": [
        {
          "release_id": "<64-hex active release_id>",
          "release_manifest_sha256": "<64-hex sha256>",
          "lock_sha256": "<64-hex sha256>"
        },
        {
          "release_id": "<64-hex prior release_id retained across deploy rollout>",
          "release_manifest_sha256": "<64-hex sha256>",
          "lock_sha256": "<64-hex sha256>"
        }
      ]
    }
  }
}
```

### Cryptographic Verification Chain

1. Pinned builds never read mutable `current.json` directly: fetch
   `{catalog_base_url}/releases/{bound.release_id}/catalog/release.manifest.json` and assert
   `sha256(bytes) == bound.release_manifest_sha256`.
2. Fetch `catalog.lock.json`, assert `sha256(bytes) == bound.lock_sha256`, and run
   `ddk.publication.verify_remote_release_lock_pin(...)`.
3. Resolve every table's Parquet URL(s), `sha256`, byte size, row count, and ODCS schema directly
   from the verified `release.manifest.json` and `catalog.ddk.json`, and bind DDK peer
   `imports.<alias>.lockSha256 = bound.lock_sha256`.

### Retention-Safe Phased Cutover

- **Phase 1 (Shadow + Retention Guard):** `spicy-regs` publishes `ddk-catalogs/spicy-regs/current.json`
  and `generation_retention.py` protects both live `current.json` and `--ddk-lock-pins` sources;
  legacy `pins/archive-releases.json` and `pins/spicy-generations.json` stay untouched.
- **Phase 2 (CT -> `spicy-regs` cutover):** `congressional-tech` switches `spicy-regs.json` to a
  `ddk-release-lock-pins` v1 binding (retiring stale `r2.dev` URLs) and dual-emits
  `pins/spicy-generations.json` for 2 consecutive weekly `generation_retention.py` runs before
  retiring `pins/spicy-generations.json`.
- **Phase 3 (`spicy-regs` -> CT cutover):** Once `congressional-tech` publishes live
  `ddk-catalogs/congressional-tech/current.json`, CT `maintenance.json` reads
  `https://data.spicygov.ai/pins/ddk-release-locks.json` alongside `pins/archive-releases.json`,
  `archive_release_pins.json` migrates (keeping the two-release overlap rule in `retained[]`), and
  `pins/archive-releases.json` retires after 2 clean CT maintenance cycles.

---

## 6. CLI Usage

```bash
# 1. Read-only live dry-run (zero R2 writes, no write credentials needed)
uv run --group ddk-bridge publish-ddk-bridge \
  --families pilot \
  --dry-run \
  --output /tmp/ddk-bridge-dry-run.json

# Full-cohort verification uses the same read-only path.
uv run --group ddk-bridge publish-ddk-bridge \
  --families all \
  --dry-run \
  --output /tmp/ddk-bridge-full-dry-run.json

# Verify the generated contract inventory against the local dictionary and joins.
uv run python -m spicy_regs.odcs_contracts --scope all --check

# 2. Live shadow publish with CAS precondition (re-reads live current.json, or "none" on bootstrap)
uv run --group ddk-bridge publish-ddk-bridge \
  --families all \
  --publish \
  --expect-prior-release-id auto

# 3. Standalone anonymous HTTP consumer readback (Range mode by default)
uv run --group ddk-bridge publish-ddk-bridge \
  --verify-live \
  --public-base-url https://data.spicygov.ai
```
