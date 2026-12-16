# Check the weekly meeting file

Run this comparison after the [SpicyRegs meeting workflow](https://github.com/civictechdc/spicy-regs/actions/workflows/rollup-oira-meetings.yml) succeeds. Keep the SpicyGov collection running. The script only reads files and GitHub metadata.

Save the original ZIP for the successful attempt’s `oira-source-check` artifact. Do not extract and recompress it. GitHub provides a checksum for the exact ZIP.

Prepare an input file with the following entries.

| JSON field | Value |
| --- | --- |
| `expected_monday` | Scheduled Monday in UTC, written as YYYY-MM-DD. Choose the week independently of the run. |
| `bridge`, `bridge_sha256` | Path to the copied SpicyRegs Parquet file and the checksum recorded when the bridge verified it. |
| `baseline`, `baseline_sha256` | Path and published checksum of the SpicyGov file for the same originals. |
| `originals` | Array of objects with `file`, `path` and `sha256`. Include `XMLReportList.html`, the agency directory and each meeting XML file named in the list. |
| `prior_counts` | The previous approved comparison’s `source_row_counts`. For the first comparison, use independently verified counts from the previous collection, grouped by XML file after excluding records without a RIN. |

```sh
uv run python scripts/compare_oira_meetings.py inputs.json "$RUN_ID" check.zip
```

The script checks the GitHub run, the ZIP, the original XML positions, and each copy of every row in both files. The report includes the original row numbers, search keys and links. If a check fails or prior counts are unavailable, the command exits unsuccessfully. A passing comparison covers one scheduled run. It does not change the collection schedule or the public files.
