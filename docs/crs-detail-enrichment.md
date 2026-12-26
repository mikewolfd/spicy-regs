# Enrich a selected CRS metadata revision

`build_crs_reports` keeps `(report_id, update_date)` as the report revision key.
Its ordinary list refresh preserves qualified detail and source witnesses when
that coordinate and the shared metadata agree. An explicit `detail_limit` adds a
bounded detail pass that refuses the build on a contradiction. The scheduled
rollup uses `detail_budget` instead, described next.

## What the nightly run does

After the list merge, `run-rollup-crs-reports` reads the page of every report
whose latest revision has none: new reports, reports with a new update time and
earlier failures. Newest come first and failures last. `DetailBudget` holds one
run to 300 pages, 450 requests (retries included) and 8 minutes; what is left is
read the next night. Pages already in the table are never requested again.

A page cannot stop the list refresh or remove a detail. A missing, late,
oversized or contradictory page is recorded on its own row
(`detail_attempt_state`, `detail_error`), the table publishes, and the run then
ends as failed, which opens the CI alert. A page that already states the
report's next revision waits one night for the list to catch up before it counts
as a failure. A refused key ends the pass, not the run. Only a failure to retain
an original stops the build, because its facts could not be proved.
`acquisition-coverage` records `detail_selected`, `detail_attempted`,
`detail_failed`, `detail_waiting`, `detail_left` and `detail_stopped`.

`MAX_PRIOR_BYTES` (512 MiB of decoded Parquet) bounds the memory of the merge,
which holds every row as Python values: about 6 MiB of process memory per
decoded MiB, 3.2 GiB at the limit against 16 GiB on the runner. The table held
106 MiB on 2026-12-26 and was gaining about 7 MiB a month. Past the limit the
run fails and the published table stands; the fix then is a merge that streams
the untouched rows, not a higher number.

**Known gap: a page edited without a new update time is not read again.** Of
12,687 pages read in both September and December 2026 with the same update time,
140 differed: 139 in `authors`, mostly a name removed, and one in `formats`. No
summary, title or topic differed. Finding them takes a request for every report,
and the merge refuses such a change at an unchanged update time, so `authors`
states the page as first read.

## Build a cohort by hand

```python
from spicy_regs.transforms.build_crs_reports import build_crs_reports

build_crs_reports(output_dir, detail_limit=10)
```

For a prepared local prior, `refresh_list=False` reads only that prior and the
selected detail responses. It requires a positive detail limit. `detail_reports`
names an explicit cohort as `ID@timestamp` strings. Bare IDs require `latest=True`;
unknown IDs, unknown revisions, duplicate picks and malformed timestamps refuse
before inherited receipt restoration. The declared detail limit must admit every
explicit selection; it never silently truncates that cohort. An exact selection
can enrich an older retained revision. Every unselected revision survives.

Supply
`retained_details={report_id: (original_path, "sha256:...")}` to reuse explicitly
pinned original JSON with no origin fallback. Otherwise the configured
api.data.gov key authorizes the live detail route. The detail pass admits at most
100 selected report revisions per call and bounds each response to 2 MiB. Without
`detail_reports`, the existing eligible latest-revision prefix remains supported.
Explicit detail cohorts and list acquisition are separate operations.

The builder admits the complete inherited subject/receipt pair before selecting
or restoring receipts: stored bytes, Parquet uncompressed column bytes and both
member row counts must fit `max_prior_bytes` and `max_prior_rows`. Receipt-held
processing input and restoration scratch are included in that decoded input
budget. The merge still holds the admitted revision table in memory and writes a
replacement; reserve space for that output and recovery. `max_requests` charges
all origin attempts, including retries and redirects, before sending them.
`max_list_bytes` bounds cumulative received list bytes and `max_list_rows` bounds
observed revisions admitted into the merge. Limit failures preserve the prior.
These limits bound work; Parquet decoded bytes are not a measurement of process
memory.

## Publish retained details by hand

Details already in the raw archive are added by one hand build. It starts from the published table, makes no origin
request, carries the discovery cursor forward and pins every original it used:

```sh
# details.json: [{"report_id": "R43563", "sha256": "sha256:<hex>", "byte_size": 7387}, ...]
$UV python -m spicy_regs.pipelines.crs_detail_import --selection details.json \
  --read-index "$LIVE_INDEX" --prior-table "$LIVE_CRS/crs_reports.parquet" --output-dir "$WORK/crs"
```

Then follow [the publish steps](local-family-refresh.md) with
`--family crs-reports`. The generation records the index it read, so both the dry
run and the publish refuse it once the scheduled rollup has published again;
rebuild from the new live table. A generation that records no index is refused.
The deployed rollup must already read `detail_version` before this is published.

## Prepare a local detail cohort

The installed module command uses `build_crs_reports`, `CaptureEvidence` and the
shared native receipt writer. It requires an explicitly selected local native
table, matching receipts and receipt generation. It writes a separate local
candidate and never uploads, selects a release or activates a schedule.

```bash
python -m spicy_regs.crs_report_operations /work/crs-candidate \
  --operation detail \
  --prior-subject /work/selected/crs_reports.parquet \
  --prior-receipts /work/selected/etl_receipts.parquet \
  --prior-generation-id selected-generation \
  --report IN12418@2026-09-19T16:37:49Z \
  --max-details 1 --max-requests 0 \
  --max-prior-bytes 134217728 --max-prior-rows 100000 \
  --retained-details /work/retained-details.json
```

`retained-details.json` is an array of `{ "report_id": "IN12418", "path":
"/exact/original.json", "sha256": "sha256:..." }` entries. Paths may also be
relative to this manifest. Entries must be unique, and each original must fit
2 MiB and match its digest when read. For multiple reports, repeat `--report`.
Use `--latest` with bare report IDs to choose the newest admitted revision.
`--retry-completed` explicitly rereads a qualified revision. An unchanged repeat
uses the candidate table/receipts and the new generation from
`.government-etl-build.json` as its next prior; it makes no detail request.
`crs-operation.json` records request counts, selected/attempted details and scope.
Its `coverage.prior_inputs` and the `crs-prior-admission` evidence event retain
the admitted subject/receipt SHA256 values, stored bytes, row counts and combined
uncompressed column bytes. These identify the exact inherited inputs without
another full-file read or published local filesystem paths.
A candidate with failed detail attempts remains available for inspection and
retry; the command exits with an error after recording that result.
`coverage.detail_failed` counts failed attempts in this operation;
`coverage.retained_detail_failed` counts all retained revisions whose latest
attempt failed. An unselected historical failure remains in the table and its
receipts without making a healthy selected cohort or unchanged repeat fail.

This local command accepts a native pair, which does not establish a qualified
live discovery cursor. Its detail-only discovery remains `not_requested` and its
cursor remains unknown. A release caller must supply the selected generation's
verified evidence through the normal rollup before a later live refresh. The
normal builder carries that inherited cursor unchanged during detail-only work;
it never derives progress from report dates.

SpicyDocs reads the complete original through the same native checks for live
and retained input. List `version` and item `currentVersion` name the publication
version; when both item spellings are present they must agree. The report ID and
update instant must match the selected row. Congress.gov's list keeps the version
it first gave a report and never raises it, while the page's version rises with
each edition and names the current PDF. So an equal or higher page version pairs: `version` keeps the list's number and `detail_version` records the
page's. A different ID or instant, a lower, missing or unreadable version, or
incompatible shared metadata refuses replacement. Full exact responses enter `CaptureEvidence` and the central raw
archive before parsing. Unknown members stay recoverable through their exact raw
witness rather than a second stored copy of the response.

Measured on 2026-12-25: of the 14,137 reports also listed on 2026-09-23, none had
a different list version, including 506 whose page version had risen; every
report first listed in between was listed as version 1. The two numbers agreed
for 11,930 of 14,331 reports, the page was higher for 2,401 and never lower.

Should a later list correct its number without moving the update instant, the
refresh accepts that only when the new list version is above the retained one
and not above the row's `detail_version`, and every other fact the list states
agrees. The row takes the new `version` and keeps its qualified detail. A
`crs-list-version-correction` evidence event records the earlier version, the
prior table that held it and the list response that replaced it;
`coverage.list_version_corrections` counts them. Every other populated change at
the same coordinate still refuses the refresh and preserves the prior, including
a correction to a row that holds no qualified detail.

The table exposes the literal summary and ordered arrays `authors`, `topics`,
`formats` and `related_materials`. Repeated members remain repeated. The actual
JSON uses `formats[].url` and `relatedMaterials[].URL`; the latter becomes native
`related_materials[].url`. Conflicting simultaneous `URL`/`url` values refuse.
Law numbers such as `118-159` and numeric bill numbers use text in the native
identifier column, while the original JSON retains their original types. No
bill/law relationship is inferred from summary prose or a topic label.

CRS `topics` are native `STRUCT(topic)[]` values attached to the selected
`report_id`, `update_date` and publisher `version`. They retain source order,
duplicates, null members, null arrays and empty arrays. A topic label is not a
controlled vocabulary entry or a shared concept identifier; no topic taxonomy
or topic-derived membership is inferred.

`detail_fields` records `missing`, `null`, `empty` or `value` for each promoted
member. `detail_state` identifies the qualified read; `detail_attempt_state`
identifies the latest attempt. A failed retry preserves all qualified values,
field states and qualified witnesses, records the failed attempt separately,
and retries next time. An unchanged successful selected revision needs no new
read. `retry_completed=True` explicitly requests another read of completed rows.
A matched reread may explicitly clear a value with JSON null, an empty string or
an empty array. Dropping a previously stated member, or changing a populated
fact at the same coordinate, refuses replacement. It never joins retained values
from one response to field states or witnesses from another. A new native
revision can supply new content without changing an older row.

The processing receipt keeps separate list, qualified-detail and latest-attempt
witnesses. Same-coordinate list reobservations add their own list witness without
erasing the qualified detail witness. The native field policy retains earlier
report-only and dated-list policies for recovery; new writes use
`government-sources/3`. Local qualification does not select a hosted release.
