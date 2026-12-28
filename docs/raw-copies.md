# Copies of large source files

Published source evidence holds original files up to 50 MiB. For a larger file,
and for families that publish only digests, it records the size and SHA-256.
`spicy_regs.raw_copies` keeps those files themselves, every version, in the
private Cloudflare bucket `spicy-regs-raw`. The bucket has no public address,
nothing in it is published, and no build reads it. It costs about $0.02 a month
for each GB.

## How a file is stored

- **A zip of many small records** (at least 100, such as SEC's
  `submissions.zip`) becomes Parquet, with one row for each record: its name,
  SHA-256 and exact bytes. The next version stores only new and changed records
  and names the version it builds on. On December 27, 2026, `submissions.zip`
  took 803 MB this way instead of 1,588 MB, and one week of changes about 67 MB.
  Every record can be rebuilt and checked. The zip file itself can't, so its size
  and SHA-256 are kept too.
- **Any other file** is kept byte for byte, inside zstd when that saves at least
  a tenth.
  That includes a zip whose records Python can't open, such as some of the IRS's.

A file is named after the end of its address. Where that says nothing, as with
the `export.csv` of several state registers, the site and dataset come first.

`versions/<family>/<file>/<number>-<sha256>.json` describes each version and is
written last. An object that no version names is left from a failed run.

## Which runs do this

The weekly SEC refreshes, the FARA and statute compilation rollups, and the IRS
Form 990 refresh keep their files in a last step. That step runs after
publishing, has its own time limit, and never fails the run. If it stops
working, the run shows a warning.

A build sets files aside when `RAW_COPY_DIR` names a folder. On your own
machine:

```sh
export RAW_COPY_DIR="$WORK/raw-copies"   # before the build
uv run raw-copies upload "$RAW_COPY_DIR" # after it
```

`raw-copies keep FILE --family FAMILY --expect-sha256 DIGEST` stores one file you
already have, and refuses it if the publisher has replaced it since.
`raw-copies restore FAMILY NAME SHA256 TARGET` writes a version back and checks
every byte.

## Keys

The publishing key (`R2_ACCESS_KEY_ID`, `R2_SECRET_ACCESS_KEY`, `R2_ENDPOINT`) can also
read and write this bucket: its Cloudflare token, `spicy-regs-for`, names both.
