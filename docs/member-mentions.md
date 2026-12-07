# Build member mentions locally

Use `build-member-mentions` to extract mentions of members of Congress from retained SpicyGov publication tables. It writes a local generation with exact text spans, resolved Bioguide identifiers, and unresolved occurrences. This command is opt-in and publishes nothing.

```sh
uv run --frozen --group source-readers build-member-mentions \
  --input-dir /path/to/retained-tables \
  --roster /path/to/legislators-historical.json \
  --roster /path/to/legislators-current.json \
  --roster-as-of YYYY-MM-DD \
  --table hearing_transcripts \
  --table committee_meetings \
  --table lobbying_activities \
  --output-dir /path/to/local-member-mentions
```

Choose the roster date from its retained publication evidence. The resolver uses it as the last covered service date. A surname-only, nickname, or Senate state-rank mention needs a qualifying date or activity period. The resolver checks nicknames against the shared roster-linked nickname list.

The input directory accepts a table as `<table>.parquet` or a directory named for the table containing its Parquet members. Use repeatable `--source TABLE=PATH` for explicitly selected files in other locations. Omit `--table` to read all configured source tables available in the input directory. The [initial mappings](../src/spicy_regs/transforms/build_member_mentions.py) and [expanded prose fields](../src/spicy_regs/transforms/member_mention_fields.py) define eligible publication columns. They include native body text, summaries, titles, votes, bill and amendment descriptions, meeting document labels, notices, court summaries, and financial-disclosure narrative. The writer reads new table identities from the maintained table metadata. It keeps the immutable member and row position for all occurrences. Public comment records and comment fields are outside this scope.

Each output occurrence points to an input member and its SHA-256, the source row, the native key, and the field. Nested paths retain each list index. Offsets are zero-based Unicode character indexes and the end is exclusive. The quote equals the corresponding slice of the exact field value. HTML is scanned within visible text runs, with offsets in the original field. A name split across markup remains outside this HTML reader's scope.

The source date retains its native column and source row. Hearings prefer their stated held date. A Congressional Research Service report file inherits the report's publication date when its report ID, update timestamp, and publisher version agree. For a qualified quarterly lobbying filing, the activity description uses the entire reporting quarter. The resolver requires a single member throughout that period. The posting timestamp remains separate as a source observation. Annual legal editions, statute compilation dates, and Unified Agenda editions are retained as period labels. For an undated field or an approximate date, the writer passes no exact day. A Bioguide identifier stays empty when the reader finds a mention it cannot resolve.

For a locally qualified original field outside the published table shapes, supply `--source retained_native_prose=PATH`. Its Parquet rows require `original_sha256`, `locator`, `native_collection`, `native_field`, and `text`. The nullable `effective_date` is the exact native day that qualifies the prose. Each occurrence keeps the original field name and locator in addition to the staged input member hash and row number.

For court records and testimony, a matching bare name remains unresolved. Explicit congressional titles and Senate role references can qualify for a link when the available evidence supports the identity.

The standard local generation contains `member_mention_occurrences.parquet` and `member_mention_inputs.parquet`. The second file records roster, processor, and nickname data hashes, admitted input members, selected and missing fields, and per-source counts. Repeating the same build reuses the verified generation. Changing its inputs or extraction code creates a separate generation. Legal citation writers and their published artifacts use their existing independent paths.
