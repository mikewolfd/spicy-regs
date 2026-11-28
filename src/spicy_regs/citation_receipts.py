"""Private citation inputs from verified public members or legacy ETL receipts."""
from __future__ import annotations

from collections.abc import Mapping
import json
import hashlib
import threading
import weakref
from contextlib import contextmanager

from spicy_regs.runtime_bounds import bounded_connection, checkpoint

from spicy_regs.fec_receipt_adapter import receipt_owner
from spicy_regs.sources.publication import table_owner

INPUT_RECORD = "_spicy_citation_inputs"
PROCESSING_PREFIX = "_spicy_citation_processing_"
SOURCE_DIGEST_PREFIX = "_spicy_citation_digests_"
PROCESSING_TABLES = ("document_citations", "document_citation_reads", "house_activity_reports", "budget_volumes")
READ_OUTCOMES = "document_citation_read_outcomes"
_initialization_locks = weakref.WeakKeyDictionary()
_registry_lock = threading.Lock()


@contextmanager
def _bounded_lock(lock):
    while not lock.acquire(timeout=.05):
        checkpoint()
    try:
        checkpoint()
        yield
    finally:
        lock.release()


def _has_inputs(cursor):
    import duckdb

    try:
        cursor.execute(f"SELECT snapshot FROM {INPUT_RECORD}").fetchone()
    except duckdb.CatalogException:
        return False
    return True


def _copy_inputs(source, destination, record):
    """Transfer verified private rows; the caller commits the readiness record last."""
    names = dict.fromkeys((*record["tables"].values(), *record["sources"].values()))
    temporary = "_spicy_citation_transfer_batch"
    for name in names:
        checkpoint()
        if not name.startswith((PROCESSING_PREFIX, SOURCE_DIGEST_PREFIX)):
            raise ValueError("Citation input binding names a nonprivate table")
        quoted = '"' + name.replace('"', '""') + '"'
        reader = source.execute(f"SELECT * FROM {quoted}").to_arrow_reader(batch_size=2000)
        import pyarrow as pa

        destination.register(temporary, pa.Table.from_batches([], schema=reader.schema))
        try:
            destination.execute(f'CREATE TABLE {quoted} AS SELECT * FROM "{temporary}"')
            for batch in reader:
                checkpoint()
                destination.register(temporary, pa.Table.from_batches([batch]))
                destination.execute(f'INSERT INTO {quoted} SELECT * FROM "{temporary}"')
        finally:
            destination.unregister(temporary)
            reader.close()
        source.execute(f"DROP TABLE {quoted}")
    destination.execute(f"CREATE TABLE {INPUT_RECORD} (snapshot VARCHAR)")
    destination.execute(f"INSERT INTO {INPUT_RECORD} VALUES (?)", [json.dumps(record)])


def ensure_citation_inputs(connection, cursor, index, base_url, available, *,
                           local_directory=None, local_selection=None, memory_limit=None, temp_directory=None):
    """Prepare on demand without changing the serving connection's locked file access.

    A private database validates downloaded sidecars and native receipts. Only
    verified Arrow batches cross into serving, atomically. Locks retain neither
    connections nor source readers; a failed request may be retried explicitly.
    """
    import duckdb
    from spicy_regs.fec_receipt_adapter import ReceiptAdapter

    with _registry_lock:
        lock = _initialization_locks.setdefault(connection, threading.Lock())
    with _bounded_lock(lock), bounded_connection(cursor):
        if _has_inputs(cursor):
            return
        selected = local_selection or {}
        with duckdb.connect(config={"threads": 2, "allow_persistent_secrets": False}) as private:
            with bounded_connection(private):
                if memory_limit is not None:
                    private.execute("SET memory_limit=?", [memory_limit])
                if temp_directory is not None:
                    private.execute("SET temp_directory=?", [temp_directory])
                adapter = ReceiptAdapter(
                    private, index, base_url, local_directory=local_directory,
                    local_receipts=(selected.get("receipt_members", {}) if local_selection is not None else None),
                    local_native=selected.get("native", {}),
                    local_public={
                        name: {"subjects": paths, "generation_id": selected["native_receipt_free"][name]}
                        for name, paths in selected.get("native_public_members", {}).items()
                    },
                )
                install_citation_inputs(private, adapter, available)
                record = selected_citation_inputs(private)
                cursor.execute("BEGIN TRANSACTION")
                try:
                    _copy_inputs(private, cursor, record)
                    cursor.execute("COMMIT")
                except BaseException:
                    cursor.execute("ROLLBACK")
                    raise


def _public_pin(adapter, table):
    if table in adapter.local_public:
        return {"status": "native_selected", "generation_id": adapter.local_public[table]["generation_id"]}
    owner = table_owner(adapter.index, table + ".parquet")
    if owner is not None:
        return {"status": "published", "family": owner[0], "artifact_digest": owner[1]["artifactDigest"]}
    return None


def _receipt_pin(adapter, table):
    native = adapter.local_native.get(table)
    if native is not None:
        return {"status": "native_selected", "generation_id": native["generation_id"]}
    owner = receipt_owner(adapter.index, table)
    if owner is not None:
        receipt = owner[1]["etlReceipts"]
        return {"status": "published", "family": owner[0], "artifact_digest": owner[1]["artifactDigest"],
                "generation_id": receipt["generationId"], "receipt_sha256": receipt["sha256"]}
    return None


def _public_processing_rows(adapter, dataset, public_table, normalize):
    from spicy_regs.legislative_tables import iter_source_batches

    with adapter.public_members(public_table) as members:
        for rows in iter_source_batches(dataset, members):
            for row in rows:
                yield normalize(row, row["document_key"]) if dataset in PROCESSING_TABLES[:2] else row


def _processing_relation(adapter, dataset, schema, public_table=None):
    from spicy_regs.citation_resolution import normalize_citation_key
    from spicy_regs.legislative_documents import recorded_subject

    court_keys = {}

    def normalize(row, key):
        return normalize_citation_key(row, key, court_keys)

    def original(row):
        raw = row.get("raw_source_row")
        if not isinstance(raw, Mapping):
            raise ValueError(f"{dataset}: citation source input is missing from the selected receipt")
        mapped = recorded_subject(dataset, raw, row)
        if mapped is not None and any(row.get(name) != value for name, value in mapped.items()):
            raise ValueError(f"{dataset}: citation source input differs from its selected native subject")
        if dataset in PROCESSING_TABLES[:2]:
            key = row["document_key"] if dataset == "document_citations" else raw["document_key"]
            return normalize(raw, key)
        return raw

    if public_table is not None:
        return adapter.restore_rows(PROCESSING_PREFIX + dataset, schema,
                                    _public_processing_rows(adapter, dataset, public_table, normalize))
    return adapter.restore_originals(dataset, schema, original, prefix=PROCESSING_PREFIX)


def _public_text_rows(adapter, table, fields):
    import pyarrow.parquet as pq

    with adapter.public_members(table) as members:
        for member in members:
            with pq.ParquetFile(member) as source:
                if missing := set(fields) - set(source.schema_arrow.names):
                    raise ValueError(f"{table}: selected public table lacks held fields {', '.join(sorted(missing))}")
                for batch in source.iter_batches(batch_size=2000, columns=list(fields)):
                    checkpoint()
                    yield from batch.to_pylist()


def _source_digest_relation(adapter, table, specs):
    import pyarrow as pa
    from spicy_regs.citation_sources import held_field_value

    keys = tuple(dict.fromkeys(name for spec in specs for name in spec.keys))
    texts = tuple(dict.fromkeys(spec.field for spec in specs))
    # Match the key API's VARCHAR comparison across native schemas.
    schema = pa.schema([pa.field(name, pa.string()) for name in keys] +
                       [pa.field("sha256_" + name, pa.string()) for name in texts])

    def digests(row):
        values = {name: held_field_value(table, name, row) for name in texts}
        return ({name: None if row[name] is None else str(row[name]) for name in keys} |
                {"sha256_" + name: "sha256:" + hashlib.sha256(value.encode("utf-8")).hexdigest()
                 if value is not None else None for name, value in values.items()})

    if _receipt_pin(adapter, table) is not None:
        return adapter.restore_originals(table, schema, digests, prefix=SOURCE_DIGEST_PREFIX)
    return adapter.restore_rows(SOURCE_DIGEST_PREFIX + table, schema,
                                (digests(row) for row in _public_text_rows(adapter, table, (*keys, *texts))))


def install_citation_inputs(connection, adapter, available):
    """Bind verified rows and held-text hashes in the private validation database."""
    import pyarrow as pa
    from spicy_regs.citation_resolution import SOURCE_TABLES
    from spicy_regs.citation_sources import TEXT_SOURCES
    from spicy_regs.legislative_documents import field_registry

    if "document_citations" not in available or not (
        _receipt_pin(adapter, "document_citations") or _public_pin(adapter, "document_citations")
    ):
        return
    registry = field_registry()
    tables = {}
    pins = {}
    reads = "document_citation_reads"
    read_outcomes = None
    for table in PROCESSING_TABLES:
        pin = _receipt_pin(adapter, table)
        public_table = None
        if table == reads and pin is None:
            if READ_OUTCOMES in available:
                pin = _public_pin(adapter, READ_OUTCOMES)
                if (pin is not None and (pin.get("artifact_digest") or pin.get("generation_id"))
                        and pin == _public_pin(adapter, "document_citations")):
                    public_table = read_outcomes = READ_OUTCOMES
                elif pin is not None:
                    raise ValueError("Citation read outcomes are outside the selected citation generation")
        elif table in available and pin is None:
            pin = _public_pin(adapter, table)
            public_table = table
        if pin is None or (table != reads and table not in available):
            continue
        schema = pa.schema([(field["name"], pa.string()) for field in registry[table]["fields"]])
        tables[table] = _processing_relation(adapter, table, schema, public_table)
        pins[public_table or table] = pin

    sources = {}
    for table in sorted({spec.table for spec in TEXT_SOURCES.values()} & set(available)):
        if _receipt_pin(adapter, table) or _public_pin(adapter, table):
            sources[table] = _source_digest_relation(adapter, table, [s for s in TEXT_SOURCES.values() if s.table == table])
    record = {"tables": tables, "publication": pins, "sources": sources, "read_outcomes": read_outcomes,
              "selected_sources": sorted(set(sources) | (set(tables) & set(SOURCE_TABLES.values())))}
    connection.execute(f"CREATE TABLE {INPUT_RECORD} (snapshot VARCHAR)")
    connection.execute(f"INSERT INTO {INPUT_RECORD} VALUES (?)", [json.dumps(record)])


def selected_citation_inputs(cursor):
    """Only a verified private binding can supply processing evidence to the tool."""
    import duckdb

    try:
        value = cursor.execute(f"SELECT snapshot FROM {INPUT_RECORD}").fetchone()
    except duckdb.CatalogException as error:
        raise ValueError("Citation resolution requires selected native ETL receipts or verified public tables") from error
    if value is None:
        raise ValueError("Citation resolution is missing its verified input binding")
    return json.loads(value[0])
