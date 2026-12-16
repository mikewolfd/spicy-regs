# Check the weekly meeting file

Run this comparison after the [SpicyRegs meeting workflow](https://github.com/civictechdc/spicy-regs/actions/workflows/rollup-oira-meetings.yml) succeeds. Keep the SpicyGov collection running. The script only reads files and GitHub metadata.

Save the original ZIP for the successful attempt’s `oira-source-check-<attempt>` artifact. Do not extract and recompress it. GitHub provides a checksum for the exact ZIP.

Prepare an input file with the following entries.

| JSON field | Value |
| --- | --- |
| `expected_monday` | Scheduled Monday in UTC, written as YYYY-MM-DD. Choose the week independently of the run. |
| `bridge`, `bridge_sha256` | Path to the copied SpicyRegs Parquet file and the checksum recorded when the bridge verified it. |
| `baseline`, `baseline_sha256` | Path and published checksum of the SpicyGov file for the same originals. |
| `originals` | Array of objects with `file`, `path` and `sha256`. Include `XMLReportList.html`, the agency directory and each meeting XML file named in the list. |
| `prior_counts` | Copy the entire `source_row_counts` object from the previous approved comparison, including files no longer listed. Use independently verified counts from the previous collection for the first comparison. Count rows in each meeting XML file after excluding records without a Regulation Identifier Number (RIN). |

Every listed meeting file needs a prior count, including empty files. If a new file appears, independently verify its baseline before adding it to `prior_counts`. Use zero only when you verified zero qualifying rows. Missing history leaves coverage unknown and stops the comparison.

```sh
uv run --frozen --group ddk-bridge python scripts/compare_oira_meetings.py inputs.json "$RUN_ID" check.zip
```

The script checks the GitHub run, the ZIP, the original XML positions, and each copy of every row in both files. Save the JSON output. A successful report records the run ID, attempt, revision, artifact ID, ZIP digest, prior and current counts, original row numbers, search keys and links.

If a check fails, the command exits with status 1 and prints `success: false`, a reason and the evidence available so far. Check `missing_prior_files` for gaps and `prior_count_losses` for decreases or removed files. A passing comparison covers one scheduled run. It does not change the collection schedule or the public files.
