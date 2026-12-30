# Recover attachment text for a pinned comment inventory

Use `spicy_regs.pipelines.comment_attachment_recovery` when a list of comment
attachments has no extracted text and you need the letters themselves: who
signed, who a firm says it represents. It reads each listed file once from the
publisher, keeps the original bytes in the central raw archive, and writes one
text row per page so a reviewer can reopen the exact passage.

It never writes to the comments tables. Text already in a release stays as it
is; this work produces private evidence beside it.

## What goes in

- An inventory Parquet file with one row per comment version, attachment
  position and format: `row_no`, `comment_id`, `modify_date`, `agency_code`,
  `docket_id`, `slot`, `rendition`, `attachment_id`, `attachment_modified`,
  `fmt`, `declared_size`, `priority`. `row_no` is the zero-based row of the
  comment in the pinned comments member; `slot` and `rendition` are zero-based
  positions in the attachment list and its formats list.
- The pinned `comments.parquet` member the inventory was cut from.
- SHA-256 digests for both files. A file that differs from its digest stops the run.
- The central raw archive, and optionally the selected source catalog index.

Most attachments carry no publisher attachment ID. A file is identified by its
comment version, position and format, and by the publisher URL stated in that
row. The module never builds a URL.

## What happens

Run the stages in order against one work directory outside the
repository and outside the raw archive. Each stage can be run again; it keeps
every finished row and only attempts what is still open.

```sh
RUN="python -m spicy_regs.pipelines.comment_attachment_recovery --work $WORK --raw-root $RAW"
$RUN inventory --inventory priority-documents.parquet --inventory-sha256 $INVENTORY_SHA256 \
     --comments comments.parquet --comments-sha256 $COMMENTS_SHA256 --catalog index.sqlite
$RUN fetch --rate 5 --workers 4
$RUN extract --workers 4 --follow     # may run beside fetch
$RUN retain --digests keep.txt        # optional: keep digest-only originals
$RUN report
```

1. **`inventory`** re-reads every listed format from the pinned row. If the
   comment version, the position, the format, the declared size or the
   attachment ID no longer agrees, the format is a `version_mismatch` and is
   never fetched. A retained comment JSON of the same version must agree too.
   Archive receipts that already bind the exact URL to stored bytes are reused,
   so nothing held is downloaded again.
2. **`fetch`** reads the remaining files from `downloads.regulations.gov`
   through SpicyDocs' keyless attachment reader, smallest declared size first.
   Each body goes through `CaptureEvidence` into the central raw archive
   before anything parses it.
3. **`extract`** reads each distinct file once, keyed by its SHA-256, in a
   child process that the parent stops after `--timeout` seconds. The bytes
   decide the reader, because the extension is only the publisher's claim: PDF
   pages keep their own text layer, pages without a usable layer go to
   Tesseract, Word files use the shared Word reader, and plain text saved
   under a `.doc` name is read as text.
4. **`report`** gives every format, every position and every post one outcome
   and fails unless the totals equal the inventory.

## What comes out

| File | Content |
|---|---|
| `work.sqlite` | Stage state: `formats`, `fetches` (one row per URL), `objects` (one row per distinct file). |
| `text/part-*.parquet` | One row per page of each distinct file: `sha256`, `page`, `page_count`, `method`, `chars`, `text`, `render_dpi` (set on OCR pages, null otherwise). Word and plain-text files are unpaginated and use page `0`. |
| `text-quarantine/` | Superseded page rows quarantined by `report` before rewriting a part file, never deleted outright. |
| `formats.parquet`, `positions.parquet`, `posts.parquet` | One outcome per format, position and post, with the cause, digest, sizes and receipt key. `formats.parquet` also includes `pages_total` and `pages_extracted` (`pages_native + pages_ocr`). |
| `summary.json`, `gap-by-agency.csv` | Reconciled counts, and what is still missing by agency and cause. |
| `resources.jsonl` | One line per batch: free disk, load, counts, rejected requests. |
| `source-evidence/` | The run-local evidence journals. Original bytes and their receipts live in the raw archive. |

Each format ends in exactly one of these outcomes. A position takes the best
outcome among its formats, in this order.

| Outcome | Meaning |
|---|---|
| `usable_text` | The file was fetched and yielded text on every page (`pages_failed = 0` and `pages_ocr_skipped = 0`), with either a matching declared size (`size_check = 'matched'`) or no declared size (`size_check = 'undeclared'`, which cannot be size-verified). Original bytes are held in the archive when `retained = 1`, or recorded digest-only when fetched below the disk floor (`retained = 0`). `cause` says whether it was the native layer, recognition or both. |
| `partial_text` | The file yielded at least 20 non-whitespace characters, but one or more pages failed (`cause = 'page_errors'`) or fell past the `--ocr-head`/`--ocr-tail` recognition bound (`cause = 'pages_outside_recognition_bound'`). Legacy `work.sqlite` rows recorded as `usable_text` with `pages_failed > 0` or `pages_ocr_skipped > 0` are reclassified to `partial_text` by `report`. |
| `valid_empty` | The file opened and has no text, even after recognition, or is zero bytes. |
| `failed_extraction` | The file opened but reading did not finish: a timeout, page errors, or no text on the pages inside the recognition bound. |
| `unreadable` | The bytes are not a document a reader can open: encrypted, corrupt, or another kind of file under the declared name. |
| `version_mismatch` | The pinned row no longer lists this format, or the publisher now serves a file of a different size. The bytes are kept; the text is not offered as evidence for this comment version. |
| `restricted` | The listing restricts the attachment, or the publisher's bucket denied the file. |
| `missing` | The exact URL answered 404 or 410, the file is larger than the capture bound, or the read failed and has not yet succeeded. |

## How to check it

- A link is a lead until its bytes are held. The publisher states no checksum,
  so the declared byte size is the only tie between a comment version and the
  file now served (`size_check = 'matched'` or `'mismatched'`). A zero or absent
  declared size cannot be checked; those rows carry `size_check = 'undeclared'`
  and are not claimed size-verified.
- Only 404 and 410 mean the file is absent. The host answers a rate-limited or
  throttled client with a 403 block page, HTTP 429, or 5xx (such as S3's 503
  `SlowDown`), and a denied file with S3's `AccessDenied`; none says the file
  does not exist. Host rejections are never recorded as a file result.
- Alternate formats that serve identical bytes share one `sha256`, are read
  once, and are each accounted for.
- `tests/test_comment_attachment_recovery.py` covers an attachment without an
  ID, identical bytes under two formats, mixed outcomes on one comment, a
  scanned signature read by Tesseract, a restricted attachment, a changed
  comment version, and a retry that asks the publisher for nothing.

## Limits to respect

- **Request rate.** On 2026-12-13 an unpaced run (about 100 requests per
  second) was blocked by the host's edge after roughly 8,000 files in two
  minutes. `fetch` now paces all workers to `--rate` requests per second
  (default 5) with one network attempt per paced slot, stops at the first host
  rejection (403 block, 429, 5xx, or consecutive transport failures), waits at
  least `--cooldown` seconds and any `Retry-After` delay, and resumes at half
  the rate. Do not raise the rate without evidence that the host allows it;
  other work on the same network address shares the limit.
- **Disk.** Originals are retained while the archive volume has at least
  `--retain-floor-gb` free. Below that the same writer records a digest-only
  receipt under decision `ss-wap6-disk-floor-2026-12-13`, the bytes wait in
  `spool/` until extracted, and are then dropped (aborted timeouts and dead
  workers keep their spooled bytes for retry). Those rows have `retained = 0`.
  `retain` reads each distinct digest once (falling back to another URL for the
  same digest only if needed) and keeps it only if it still hashes to the
  recorded digest; pass `--digests` to keep exactly the originals that later
  work relies on, such as the letters behind reported role evidence. Below
  `--stop-floor-gb` nothing is read.
- **Recognition.** Tesseract runs on the first `--ocr-head` and last
  `--ocr-tail` pages of a file, where letterhead and signatures sit. Scanned
  pages outside that bound are rows with `method = 'ocr_skipped'` and no text.
  `extract` refuses to start if Tesseract or its pinned `eng` model is absent,
  so a missing engine is never recorded as page failures.
- **Size.** A file declared larger than the reader's 640 MiB bound is
  `missing` with cause `declared_size_exceeds_capture_bound`.
- The archive family is `comment-attachments`. Adding it to the source
  registry and the selected catalog is a separate, reviewed step.
