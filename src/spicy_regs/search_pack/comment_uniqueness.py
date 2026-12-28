"""Mass form-letter campaigns vs. unique submissions: how many distinct comments a docket holds.

Two tables, joinable to the rest on ``docket_id`` and ``agency_code``:

``docket_comment_uniqueness``, one row per docket
    ``unique_comment_clusters``: groups of near-duplicate bodies, a comment like no other being a group of one.
    ``unique_comment_share``: those groups over the comments compared; NULL when none could be.
    ``docket_comment_share``: the docket's part of its agency's comments.
``agency_comment_uniqueness``, one row per agency
    The dockets' figures added up, so a letter sent to two dockets counts once in each.
    ``docket_comment_hhi``: the squares of ``docket_comment_share`` added up (Herfindahl-Hirschman index), from
    1/N when N dockets drew equally many comments to 1.0 when one docket drew them all.

Rows are posted records, as in ``agency_stats``, and an agency may post one record for a whole campaign: EPA's
1,629 on EPA-HQ-OW-2022-0114 stand for about 122,200 received. ``stated_submissions`` therefore adds up what the
agency says its records stand for, each at least itself. ``comments_without_text`` counts bodies that are blank or
only point to an attachment. "See attached file(s)" is not a form letter, however many comments say it.

Bodies are near-duplicates when an estimated 80% of their three-word phrases agree, by MinHash (Broder 1997) with
eight bits kept of each value (Li and König 2010). The estimate scatters by 0.035, so between about 70% and 90%
alike a pair can fall on either side. Groups join bodies through one another, so two versions of one letter can
share less. The method has fixed seeds and sorts its input, so row order changes nothing.

Memory holds one batch of bodies, then the signatures of one docket at a time, however large the table: 1.1 GB for
a docket of 1.5 million distinct bodies. DuckDB spills the rest.
"""

from __future__ import annotations

from collections.abc import Sequence
from hashlib import shake_256
from pathlib import Path
from tempfile import TemporaryDirectory
from zlib import crc32

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from loguru import logger

from spicy_regs.parquet_layout import BufferedParquetWriter, write_query
from spicy_regs.search_pack.bm25_stats import tokenize_text
from spicy_regs.search_pack.pack_files import expand_parquet_files, spilling_duckdb, sql_literal
from spicy_regs.transforms.comment_partitions import validate_comment_coordinates
from spicy_regs.transforms.partition_comments import agency_comments
from spicy_regs.transforms.search_hygiene import clean_comment_body

DOCKET_OUTPUT = "docket_comment_uniqueness.parquet"
AGENCY_OUTPUT = "agency_comment_uniqueness.parquet"

PHRASE_WORDS = 3
SIGNATURE_VALUES = 128
#: 103 of 128 values: an estimated Jaccard similarity of 0.8, give or take 0.035.
MIN_EQUAL_VALUES = 103
#: Stated in both files, because the figures mean nothing without it.
METHOD = {
    "comment_uniqueness_method": (
        f"spicy-regs.comment-uniqueness.v1 minhash phrase_words={PHRASE_WORDS} values={SIGNATURE_VALUES} "
        f"min_equal={MIN_EQUAL_VALUES}"
    )
}

#: A body made of nothing but these words, one of them about an attachment, has its text in the attachment.
_POINTER_WORDS = frozenset(
    "a all and are as attached attachment attachments comment comments document documents file files find for in is "
    "letter my of our pdf please refer s see submitted thank the this to view with you".split()
)
_ATTACHMENT_WORDS = frozenset({"attached", "attachment", "attachments"})

#: Bodies read at once, phrases hashed at once, and rows clustered or compared at once.
_TEXT_ROWS = 1024
_PHRASE_BLOCK = 4096
_CLUSTER_ROWS = 1 << 16

_GROUP_SCHEMA = pa.schema([("docket_id", pa.string()), ("unique_comment_clusters", pa.int64())])

# Not NumPy's generator, whose stream may change between releases.
_SEEDS = np.frombuffer(shake_256(b"spicy-regs.comment-uniqueness.v1").digest(8 * (2 * SIGNATURE_VALUES + 4)), "<u8")
_FACTORS = _SEEDS[:SIGNATURE_VALUES] | np.uint64(1)
_OFFSETS = _SEEDS[SIGNATURE_VALUES : 2 * SIGNATURE_VALUES]
_WORD_FACTORS = _SEEDS[-4:-1] | np.uint64(1)
_LAST_FACTOR = _SEEDS[-1:] | np.uint64(1)


def comment_signature(text: str | None) -> bytes | None:
    """Return a body's MinHash values, one byte each, or None when it has no text of its own to compare."""
    words = tokenize_text(text or "")
    if not words or (_POINTER_WORDS.issuperset(words) and not _ATTACHMENT_WORDS.isdisjoint(words)):
        return None
    hashes = np.zeros(max(len(words), PHRASE_WORDS), np.uint64)
    hashes[: len(words)] = [crc32(word.encode()) for word in words]
    phrases = np.lib.stride_tricks.sliding_window_view(hashes, PHRASE_WORDS) @ _WORD_FACTORS
    lowest = np.full(SIGNATURE_VALUES, np.iinfo(np.uint64).max, np.uint64)
    for start in range(0, len(phrases), _PHRASE_BLOCK):
        block = phrases[start : start + _PHRASE_BLOCK, None] * _FACTORS + _OFFSETS
        np.minimum(lowest, block.min(axis=0), out=lowest)
    # The top bits of a minimum are nearly all zero, so mix the rest into them before keeping eight.
    return (lowest * _LAST_FACTOR >> np.uint64(56)).astype(np.uint8).tobytes()


def near_duplicate_groups(dockets: np.ndarray, signatures: np.ndarray) -> np.ndarray:
    """Label each row with the lowest row of its near-duplicate group, never joining two dockets.

    Rows come sorted by docket, most copied first. Comparing every pair would be quadratic, so sort by eight of
    the values, sixteen times over, and compare each row only with

    - the most copied row that shares its four leading values. When thousands of people add a line of their own to
      one letter, each version is close to the letter but not to the others. A pair at the threshold shares
      those four in at least one of the sorts 99.98% of the time.
    - the next row, the likeliest to share the most values. Where a crowd shares those four, the most copied row
      is seldom the one this row was copied from.

    Every link is checked on all 128 values. Both comparisons are needed: without the first, versions of one
    letter fell into five times as many groups; without the second, 11% of near copies went unfound among 40,000
    comments quoting one letter. More neighbours found no more, and joined more bodies by chance.
    """
    labels = np.arange(len(signatures))
    if len(labels) < 2:
        return labels
    for window in signatures.view("<u8").T:
        order = np.lexsort((window, dockets))
        docket, prefix = dockets[order], window[order] >> np.uint64(32)
        starts = np.flatnonzero(np.r_[True, (docket[1:] != docket[:-1]) | (prefix[1:] != prefix[:-1])])
        most_copied = np.repeat(np.minimum.reduceat(order, starts), np.diff(np.r_[starts, len(order)]))
        labels = _link(labels, signatures, order, most_copied)
        same = docket[1:] == docket[:-1]
        labels = _link(labels, signatures, order[1:][same], order[:-1][same])
    return labels


def _link(labels: np.ndarray, signatures: np.ndarray, a: np.ndarray, b: np.ndarray) -> np.ndarray:
    """Merge the groups of each pair of rows whose signatures agree, skipping pairs already in one group."""
    apart = labels[a] != labels[b]
    a, b = a[apart], b[apart]
    alike = np.zeros(len(a), bool)
    for start in range(0, len(a), _CLUSTER_ROWS):
        part = slice(start, start + _CLUSTER_ROWS)
        alike[part] = np.count_nonzero(signatures[a[part]] == signatures[b[part]], axis=1) >= MIN_EQUAL_VALUES
    return _join(labels, a[alike], b[alike])


def _join(labels: np.ndarray, a: np.ndarray, b: np.ndarray) -> np.ndarray:
    """Merge the groups of each pair of rows: union-find, on whole arrays at once.

    A label is a parent, and ``labels`` comes and goes with every row pointing straight at its root, the lowest row
    of its group. Only a root ever moves, under a lower one, so its whole group follows it. Moving any other row
    would leave behind the rest of the group it was found in. Two rounds at least halve the groups left to merge.
    """
    while True:
        a, b = labels[a], labels[b]
        apart = a != b
        if not apart.any():
            return labels
        a, b = a[apart], b[apart]
        np.minimum.at(labels, np.maximum(a, b), np.minimum(a, b))
        while ((roots := labels[labels]) != labels).any():
            labels = roots


def _write_signatures(con: duckdb.DuckDBPyConnection, source_sql: str, path: Path) -> None:
    """Replace each body by its signature in one streaming pass, so no later step has to hold or sort text."""
    columns = {row[0] for row in con.execute(f"DESCRIBE ({source_sql})").fetchall()}
    if not columns & {"comment_text", "comment"}:
        raise ValueError("Comments need a 'comment_text' or 'comment' column")
    text, html = (name if name in columns else "NULL::VARCHAR" for name in ("comment_text", "comment"))
    reader = con.execute(f"""
        SELECT trim(docket_id, '"') AS docket_id, agency_code,
               greatest(duplicate_comments, 1)::BIGINT AS stated_submissions, {text} AS body, {html} AS html
        FROM ({source_sql})
    """).to_arrow_reader(_TEXT_ROWS)
    schema = pa.schema([*list(reader.schema)[:3], pa.field("signature", pa.binary())])
    with BufferedParquetWriter(path, schema, compression="zstd", compression_level=3) as writer:
        for batch in reader:
            bodies = zip(batch["body"].to_pylist(), batch["html"].to_pylist(), strict=True)
            signatures = pa.array([comment_signature(clean_comment_body(*body)) for body in bodies], pa.binary())
            writer.write_batch(pa.record_batch([*batch.columns[:3], signatures], schema=schema))


def _write_group_counts(con: duckdb.DuckDBPyConnection, signatures: str, path: Path) -> None:
    """Count each docket's groups, taking whole dockets at a time: one large one, or many up to ``_CLUSTER_ROWS``."""
    reader = con.execute(f"""
        SELECT docket_id, signature FROM {signatures} WHERE docket_id IS NOT NULL AND signature IS NOT NULL
        GROUP BY ALL ORDER BY docket_id, count(*) DESC, signature
    """).to_arrow_reader(_CLUSTER_ROWS // 4)
    held: list[pa.RecordBatch] = []
    rows = 0
    with BufferedParquetWriter(path, _GROUP_SCHEMA, compression="zstd", compression_level=3) as writer:
        for batch in reader:
            if rows >= _CLUSTER_ROWS:
                last = held[-1]["docket_id"][-1].as_py()
                others = np.flatnonzero(batch["docket_id"].to_numpy(zero_copy_only=False) != last)
                if len(others):
                    held.append(batch[: others[0]])
                    writer.write_table(_group_counts(held))
                    rows, batch = 0, batch[others[0] :]
            held.append(batch)
            rows += len(batch)
        if held:
            writer.write_table(_group_counts(held))


def _group_counts(held: list[pa.RecordBatch]) -> pa.Table:
    """Count the groups of the dockets in ``held``, and empty it so that the batches do not outlive their copy."""
    table = pa.Table.from_batches(held)
    held.clear()
    docket_ids = table["docket_id"].combine_chunks().dictionary_encode()
    packed = table["signature"].combine_chunks()
    del table
    # The values all have one length, so from the first on they lie end to end: the matrix already.
    first = int(np.frombuffer(packed.buffers()[1], np.int32)[packed.offset])
    matrix = np.frombuffer(packed.buffers()[2], np.uint8, len(packed) * SIGNATURE_VALUES, first)
    groups = near_duplicate_groups(docket_ids.indices.to_numpy(), matrix.reshape(-1, SIGNATURE_VALUES))
    firsts = docket_ids.indices.to_numpy()[groups == np.arange(len(groups))]
    return pa.table([docket_ids.dictionary, np.bincount(firsts)], schema=_GROUP_SCHEMA)


def _single_coordinates(con: duckdb.DuckDBPyConnection, source_sql: str) -> str:
    """Return a query whose ``docket_id`` and ``agency_code`` are plain text, whichever way the source stores them.

    ``comments`` holds text. ``comments_search`` holds a list of one value, or of none for a comment that states no
    docket. A list of several has no one docket to count the comment in, so it is refused rather than cut short.
    """
    types = {row[0]: row[1] for row in con.execute(f"DESCRIBE ({source_sql})").fetchall()}
    listed = [column for column in ("docket_id", "agency_code") if types.get(column, "").endswith("[]")]
    for column in listed:
        several = con.execute(f"SELECT count(*), any_value({column}) FROM ({source_sql}) WHERE len({column}) > 1")
        rows, example = several.fetchone() or (0, None)
        if rows:
            raise ValueError(f"{rows:,} comments list more than one {column}, such as {example}")
    firsts = ", ".join(f"{column}[1] AS {column}" for column in listed)
    return f"SELECT * REPLACE ({firsts}) FROM ({source_sql})" if listed else source_sql


def build_comment_uniqueness(con: duckdb.DuckDBPyConnection, source_sql: str, output_dir: Path) -> tuple[Path, Path]:
    """Write both tables from any query over ``comments`` or ``comments_search`` rows, and return their paths.

    A comment that states no docket is in neither table; the log says how many there were. A docket whose
    comments carry different agency codes goes to the first in lexical order, as in
    ``docket_daily_comment_volume``.
    """
    source_sql = _single_coordinates(con, source_sql)
    validate_comment_coordinates(con, source_sql)
    output_dir.mkdir(parents=True, exist_ok=True)
    docket_path, agency_path = output_dir / DOCKET_OUTPUT, output_dir / AGENCY_OUTPUT
    with TemporaryDirectory(prefix=".comment-uniqueness-", dir=output_dir) as tmp:
        signature_path, group_path = Path(tmp, "signatures.parquet"), Path(tmp, "groups.parquet")
        signatures, groups = (f"read_parquet({sql_literal(str(path))})" for path in (signature_path, group_path))
        _write_signatures(con, source_sql, signature_path)
        _write_group_counts(con, signatures, group_path)
        write_query(
            con.execute(f"""
                WITH dockets AS (
                    SELECT docket_id, min(agency_code) AS agency_code, count(*) AS comment_count,
                           sum(stated_submissions)::BIGINT AS stated_submissions,
                           count(*) - count(signature) AS comments_without_text
                    FROM {signatures} WHERE docket_id IS NOT NULL GROUP BY docket_id
                )
                SELECT docket_id, agency_code, comment_count, stated_submissions, comments_without_text,
                       coalesce(unique_comment_clusters, 0) AS unique_comment_clusters,
                       unique_comment_clusters / (comment_count - comments_without_text) AS unique_comment_share,
                       comment_count / sum(comment_count) OVER (PARTITION BY agency_code) AS docket_comment_share
                FROM dockets LEFT JOIN {groups} USING (docket_id) ORDER BY docket_id
            """),
            docket_path,
            metadata=METHOD,
        )
        missing = con.execute(f"SELECT count(*) FROM {signatures} WHERE docket_id IS NULL").fetchone()
    # Whole numbers until the one division, so equal dockets give exactly 1/N.
    write_query(
        con.execute(f"""
            SELECT agency_code, count(*) AS docket_count, sum(comment_count)::BIGINT AS comment_count,
                   sum(stated_submissions)::BIGINT AS stated_submissions,
                   sum(comments_without_text)::BIGINT AS comments_without_text,
                   sum(unique_comment_clusters)::BIGINT AS unique_comment_clusters,
                   sum(unique_comment_clusters) / nullif(sum(comment_count - comments_without_text), 0)
                       AS unique_comment_share,
                   sum(comment_count::HUGEINT * comment_count) / (sum(comment_count) * sum(comment_count))
                       AS docket_comment_hhi
            FROM read_parquet({sql_literal(str(docket_path))}) GROUP BY agency_code ORDER BY agency_code
        """),
        agency_path,
        metadata=METHOD,
    )
    logger.info("Comment uniqueness: {} comments state no docket and are left out", *(missing or ()))
    return docket_path, agency_path


def _comments_sql(con: duckdb.DuckDBPyConnection, files: Sequence[Path]) -> str:
    """Return a query over ``files``, reading each schema on its own: export, agency folders and search shards may mix.

    DuckDB cannot read a docket that is text in one file and a list in another as one column. A file without
    ``agency_code``, as ``partition_comments`` writes it, takes that from its folder's name. In any other file the
    column counts, whatever the folders above it are called.
    """
    schemas: dict[pa.Schema, list[Path]] = {}
    for path in files:
        schema = pq.read_schema(path)
        if "docket_id" not in schema.names:
            raise ValueError(f"{path} has no docket_id column")
        if "agency_code" not in schema.names and not any(name.startswith("agency_code=") for name in path.parent.parts):
            raise ValueError(f"{path} has no agency_code column and is in no agency_code= folder")
        schemas.setdefault(schema, []).append(path)
    reads = []
    for number, (schema, paths) in enumerate(schemas.items()):
        if "agency_code" in schema.names:
            comments = con.read_parquet([str(path) for path in paths], hive_partitioning=False)
        else:
            comments = agency_comments(con, paths)
        comments.create_view(f"comments_{number}")
        reads.append(_single_coordinates(con, f"SELECT * FROM comments_{number}"))
    return " UNION ALL BY NAME ".join(reads)


def build_comment_uniqueness_from_parquet(
    input_paths: Path | Sequence[Path], output_dir: Path, *, memory_limit: str = "1GB"
) -> tuple[Path, Path]:
    """Run :func:`build_comment_uniqueness` over Parquet files or folders, spilling at ``memory_limit``.

    A comment counts once for each file that holds it, so the files must not repeat one another.
    """
    files = expand_parquet_files(input_paths)
    output_dir.mkdir(parents=True, exist_ok=True)
    with (
        TemporaryDirectory(prefix=".comment-uniqueness-spill-", dir=output_dir) as spill,
        spilling_duckdb(memory_limit, Path(spill)) as con,
    ):
        return build_comment_uniqueness(con, _comments_sql(con, files), output_dir)
