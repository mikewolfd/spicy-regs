"""Synthetic checks on the public campaign finance builders and sealed Parquet."""

import ast
from decimal import Decimal
import hashlib
import importlib
import inspect
import json
from pathlib import Path
import shutil

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs import pipelines
from spicy_regs.generations import admit_generation_for_publication, build_generation
from spicy_regs.pipelines.rollups.base import RollupPipeline
from spicy_regs.source_evidence import CaptureEvidence, acquisition_evidence
from spicy_regs.sources.publication import TARGET_PARTITION_SHARD_MAX_BYTES
from spicy_regs.transforms import build_irs_527 as irs
from spicy_regs.transforms import fec_bulk_financial as bulk
from spicy_regs.transforms import fec_committee_history_observations as history
from spicy_regs.transforms import fec_identity_observations as identity
from spicy_regs.transforms import fec_outside_profiles as outside
from spicy_regs.transforms import fec_query_builder as builder
from spicy_regs.transforms import fec_repaired_builder as repaired
from spicy_regs.transforms import fec_summaries as summaries
from spicy_regs.transforms.campaign_finance_partitions import PARTITION_KEYS, stage_campaign_table
from spicy_regs.transforms.public_contacts import clean_public_narrative, clean_public_tokens
from tests import test_fec_bulk_financial as bulk_fixture
from tests import test_fec_committee_history_observations as history_fixture
from tests import test_fec_committee_observations as committee_fixture
from tests import test_fec_filing_financial as filing
from tests import test_fec_filing_forms as forms
from tests import test_fec_identity_observations as registry_fixture
from tests import test_fec_summaries as summary_fixture

MAILBOX = "synthetic" + "@" + "gmail.com"
OFFICE = "office" + "@" + "example.org"


def test_campaign_rollups_and_direct_capture_paths_are_hash_only():
    root = Path(pipelines.__file__).parent
    metadata = json.loads((root.parent / "table_metadata.json").read_text())
    outputs = {name + ".parquet" for name, info in metadata.items() if info.get("subject") == "campaign_finance"}
    found = set()
    for path in (root / "rollups").glob("*.py"):
        if path.stem == "__init__":
            continue
        module = importlib.import_module(f"{pipelines.__name__}.rollups.{path.stem}")
        for cls in vars(module).values():
            if isinstance(cls, type) and issubclass(cls, RollupPipeline) and cls.__module__ == module.__name__:
                if outputs.intersection(cls.outputs or (getattr(cls, "output", None),)):
                    assert cls.evidence_policy == "hash_only", cls.__name__
                    found.add(cls.__name__)
    for path in [*root.rglob("fec_*.py"), *root.rglob("irs_527*.py"), root / "sector_comparisons.py"]:
        for call in ast.walk(ast.parse(path.read_text())):
            if (
                isinstance(call, ast.Call)
                and isinstance(call.func, ast.Name)
                and call.func.id in {"CaptureEvidence", "acquisition_evidence"}
            ):
                for keyword in call.keywords:
                    if keyword.arg == "policy":
                        assert ast.literal_eval(keyword.value) == "hash_only", path.name
    assert {
        "FecCandidateHistoryRollup",
        "FecCommitteesRollup",
        "FecCommitteeHistoryRollup",
        "FecSourceCatalogRollup",
        "FecObservationsRollup",
        "FecFinancialProfilesRollup",
        "OrgCommitteeLinksRollup",
        "SectorComparisonsRollup",
    } <= found
    for function in (CaptureEvidence, acquisition_evidence):
        assert inspect.signature(function).parameters["policy"].default == "hash_only"


def test_irs_form_contacts_and_free_text_keep_identifiers():
    # Construct an invalid, reserved test number. Never embed a real identifier.
    token = "-".join(("000", "00", "0000"))
    identifiers = "EIN 00-0000000 filing 123456789 C00000001"
    fields = dict(
        purpose=f"{token}. {identifiers}",
        email_address=f"{MAILBOX}, {OFFICE}",
        organization_name=f"Test {token}",
        custodian_address_1="private",
        contact_address_2="private",
        contact_address_city="Example",
        mailing_address_1="office",
        mailing_address_2=f"Unit {token}",
        business_address_1="headquarters",
        form_id_number="123456789",
        ein="000000000",
        insert_datetime="",
        established_date="",
        material_change_date="",
    )
    first = irs._row_for_1(fields, {})
    assert first["purpose"] == f"[redacted]. {identifiers}"
    assert first["organization_name"] == "Test [redacted]"
    second = irs._row_for_2(
        dict(
            fields,
            period_begin_date="",
            period_end_date="",
            org_formation_date="",
            pre_or_post_elect_date="",
            total_sched_a="",
            total_sched_b="",
        ),
        {},
    )
    for row in (first, second):
        assert row["email_address"] == f"[redacted], {OFFICE}"
        assert row["custodian_address_1"] is row["contact_address_2"] is None
        assert row["contact_address_city"] == "Example"
        assert row["mailing_address_2"] == "Unit [redacted]"
        assert row["business_address_1"] == "headquarters" and row["mailing_address_1"] == "office"
        assert (row["form_id_number"], row["ein"]) == ("123456789", "000000000")


def test_irs_schedule_organization_names_mask_formatted_ssns():
    name = "Test " + "-".join(("000", "00", "0000"))
    contribution = irs._row_for_a(
        dict(org_name=name, contribution_amount="", agg_contribution_ytd="", contribution_date=""), {}
    )
    expenditure = irs._row_for_b(dict(org_name=name, expenditure_amount="", expenditure_date=""), {})
    assert contribution["org_name"] == expenditure["org_name"] == "Test [redacted]"


@pytest.mark.parametrize(
    "record_type,narratives",
    [
        ("D", ("entity_name", "entity_title")),
        ("R", ("entity_name", "entity_relationship")),
        ("B", ("recipient_name", "recipient_employer", "recipient_occupation", "expenditure_purpose")),
    ],
)
def test_irs_public_rows_scrub_contacts_and_withhold_director_streets(record_type, narratives):
    fields = dict(
        record_type=record_type,
        form_id_number="123456789",
        ein="000000000",
        org_name="Fixture 000-00-0000",
    )
    fields.update(dict.fromkeys(narratives, f"Test 000.00.0000 (000) 000-0000 {MAILBOX}"))
    if record_type == "B":
        fields.update(expenditure_amount="12.50", expenditure_date="20240101")
    else:
        fields.update(
            entity_address_1="1 Fixture Street",
            entity_address_2="Unit SSN: 000000000",
            entity_address_city="Example",
        )
    table, build = irs._TABLE_DISPATCH[record_type]
    row = build(fields, {"line_number": 42})
    assert "record_type" not in row
    assert row["line_number"] == 42 and row["org_name"] == "Fixture [redacted]"
    assert (row["form_id_number"], row["ein"]) == ("123456789", "000000000")
    for name in narratives:
        assert row[name] == "Test [redacted] [redacted] [redacted]"
    if table == irs.EXPENDITURES:
        assert row["expenditure_amount"] == Decimal("12.50")
    else:
        assert row["entity_address_city"] == "Example"
        streets = row["entity_address_1"], row["entity_address_2"]
        assert streets == ((None, None) if table == irs.DIRECTORS else ("1 Fixture Street", "Unit SSN: [redacted]"))


@pytest.mark.parametrize(
    "label,token",
    [
        ("", "000-00-0000"),
        ("", "000 00 0000"),
        ("", "000.00.0000"),
        ("SSN", "000-00-0000"),
        ("SSN", "000000000"),
        ("ssn: ", "000000000"),
        ("SSN, ", "000000000"),
        ("SS# ", "000000000"),
        ("Social Security ", "000000000"),
        ("Social Security Number: ", "000000000"),
        ("Soc. Sec. #", "000000000"),
    ],
)
def test_explicit_ssns_are_masked_even_outside_narratives(label, token):
    for clean in (clean_public_tokens, clean_public_narrative):
        assert clean(f"Fixture {label}{token}.") == f"Fixture {label}[redacted]."


def test_only_narratives_mask_unlabeled_nine_digit_ssn_shapes():
    # Reuse the synthetic filing ID as a structurally plausible number.
    digits = "123456789"
    assert clean_public_tokens(digits) == digits
    assert clean_public_narrative(f"Test {digits}.") == "Test [redacted]."
    for prefix in (
        "EIN ",
        "fein: ",
        "TIN #",
        "filing ",
        "Form ",
        "Form No. ",
        "ID=",
        "no. ",
        "FEC ",
        "FEC filing ID: ",
    ):
        assert clean_public_narrative(prefix + digits) == prefix + digits
    for text in (
        "EIN 00-0000000 filing 123456789 C00000001",
        "00000-0000 2024-01-01 20240101 C12345678 0123456789",
        "000111111 666111111 900111111 111001111 111110000",
        "EPA-000-00-0000-01",
    ):
        assert clean_public_narrative(text) == text


@pytest.mark.parametrize(
    "mapping,record_type,role",
    [
        (filing.RECEIPTS, "SA11AI", "contributor"),
        (filing.LOANS, "SC/10", "lender"),
        (filing.GUARANTORS, "SC2/12", "guarantor"),
    ],
)
@pytest.mark.parametrize(
    "kind,visible", [("IND", False), ("CAN", False), ("", False), ("UNK", False), ("ORG", True), ("COM", True)]
)
def test_receipt_and_loan_streets_require_an_explicit_organization(mapping, record_type, role, kind, visible):
    values = {
        "entity_type": kind,
        "reporting_committee_id": "C00000001",
        f"{role}_street1": "line one",
        f"{role}_street2": "line two",
        f"{role}_city": "Example",
        f"{role}_state": "XX",
        f"{role}_zip": "00000",
    }
    if mapping is not filing.GUARANTORS:
        values["memo_text"] = MAILBOX
    fields = {origin: values[target] for target, origin in mapping.fields.text if target in values}
    row, _ = filing.mapped(mapping, record_type, fields)
    for name, value in values.items():
        if "_street" in name and not visible:
            assert row[name] is None
        else:
            assert row[name] == ("[redacted]" if name == "memo_text" else value)


def test_committee_history_registration_and_agent_contacts():
    entry, row = history_fixture.postgres()
    native = json.loads(row["metadata_json"])
    private = {f"{role}_{name}" for role in ("treasurer", "custodian") for name in ("phone", "street_1", "street_2")}
    for key, value in {**dict.fromkeys(sorted(private), "private"), "email": MAILBOX, "street_1": "office"}.items():
        entry["scope"]["derivation"]["columns"].append(dict(name=key, sql_type="text"))
        native["named_fields"][key] = value
        native["fields"].append(value)
        native["values"].append(value)
    row["metadata_json"] = json.dumps(native)
    result, _ = history.map_history(row, history.prepare_history(entry, source_generation_pin=history_fixture.GEN))
    assert all(result[name] is None for name in private)
    assert result["email"] == "[redacted]" and result["street_1"] == "office"
    source = registry_fixture.registry(
        identity.FORM1, COMMITTEE_EMAIL=f"{MAILBOX}; {OFFICE}", COMMITTEE_STREET_1="office"
    )
    statement, _ = identity.map_registry(source, registry_fixture.SELECTION, identity.FORM1)
    assert statement["committee_email"] == f"[redacted]; {OFFICE}" and statement["committee_street_1"] == "office"
    agent = committee_fixture.mapped(
        dict(
            committee_id="C00000001",
            designated_agent_phone_number="private",
            designated_agent_street1="private",
            designated_agent_street2="private",
            designated_agent_state="XX",
        )
    )
    assert (
        agent["designated_agent_phone_number"]
        is agent["designated_agent_street1"]
        is agent["designated_agent_street2"]
        is None
    )
    assert agent["designated_agent_state"] == "XX"


@pytest.mark.parametrize("table,old_version", [("fec_receipts", None), ("fec_loans", 2)])
def test_pre_redaction_checkpoint_cannot_resume(tmp_path: Path, table, old_version):
    schema: pa.Schema = builder.load_fec_typed_schemas()[table]
    tables_dir: Path = tmp_path / "tables"
    checkpoints_dir: Path = tmp_path / "checkpoints"
    pin: str = bulk_fixture.SELECTION.source_generation_pin

    def load_checkpoint() -> builder.TableCheckpoint | None:
        return builder.load_verified_checkpoint(
            table=table,
            schema=schema,
            tables_dir=tables_dir,
            checkpoints_dir=checkpoints_dir,
            source_generation_pin=pin,
        )

    with builder.StreamingTableWriter(
        table=table,
        schema=schema,
        tables_dir=tables_dir,
        checkpoints_dir=checkpoints_dir,
        source_generation_pin=pin,
    ) as writer:
        writer.append({"source_record_id": "1"})
        writer.finish()
    assert load_checkpoint() is not None
    path = checkpoints_dir / f"{table}.checkpoint.json"
    checkpoint = json.loads(path.read_text())
    if old_version is None:
        del checkpoint["public_output_version"]
    else:
        checkpoint["public_output_version"] = old_version
    path.write_text(json.dumps(checkpoint))
    assert load_checkpoint() is None


def test_streaming_rebuild_switches_layout_without_stale_outputs(tmp_path):
    tables_dir = tmp_path / "tables"
    table = "fec_loans"
    schema = builder.load_fec_typed_schemas()[table]
    for count in (0, 1, 0):
        with builder.StreamingTableWriter(
            table=table,
            schema=schema,
            tables_dir=tables_dir,
            checkpoints_dir=tmp_path / "checkpoints",
            source_generation_pin=bulk_fixture.SELECTION.source_generation_pin,
            partitioned=True,
        ) as writer:
            if count:
                writer.append({"source_namespace": "fec-electronic-filing-schedule"})
            checkpoint = writer.finish()
        assert checkpoint.partitioned == bool(count)
        assert list(tables_dir.iterdir()) == [checkpoint.output_path]
        assert checkpoint.rows == count


def test_form_5_preserves_overlap_and_flags_large_single_payments():
    row, _ = forms.map_record("8.5", "F57", {"18": "10", "19": "100000000"})
    assert row["aggregation_status"] == "overlap-unqualified"
    row, _ = forms.map_record("8.5", "F57", {"18": "100000000"})
    assert row["aggregation_status"] == "excluded-outlier"
    assert row["amount_raw"] == "100000000" and row["amount_status"] == "exact"


def _with_large_locator(row, ordinal):
    """Give each record enough distinct evidence to force sharding at the test size limit."""
    row["source_record_id"] = str(ordinal)
    row["source_locator_json"] = json.dumps(
        dict(
            collection_id=row["collection_id"],
            source_record_id=str(ordinal),
            ordinal=ordinal,
            detail=hashlib.shake_256(bytes([ordinal])).hexdigest(1024),
        )
    )
    return row


def test_ie_screening_survives_batch_boundaries_and_evidence_shards(tmp_path, monkeypatch):
    # Nine repeats, an inclusive threshold in either direction, and equal but distinct ordinary payments.
    amounts = ["114060000.00"] * 9 + ["100000000", "-100000000", "25", "25", "25", "bad"]
    rows = []
    for i, amount in enumerate(amounts):
        native = bulk_fixture.empty_fields(bulk.INDEPENDENT_EXPENDITURES)
        native.update(
            exp_amo=amount,
            spe_id="C90000001",
            file_num="42",
            tran_id="other" if i == 13 else "same",
            agg_amo="999999999",
            exp_date="01-JAN-24",
            pay="vendor",
        )
        row = _with_large_locator(bulk_fixture.source(native), i)
        rows.append((row, bulk_fixture.SELECTION, bulk.INDEPENDENT_EXPENDITURES))
    monkeypatch.setattr(builder, "TARGET_PARTITION_SHARD_MAX_BYTES", 12_000)
    inputs = builder.FecQueryBuildInputs(
        bulk_fixture.SELECTION.source_generation_pin, bulk_fixture.PIN, bulk_financial_rows=rows
    )
    result = builder.build_fec_query_from_inputs(inputs, output_dir=tmp_path, batch_rows=2, c1_threads=1)
    spec = admit_generation_for_publication(result.generation_dir).root["spec"]
    evidence = spec["tables"]["fec_record_evidence.parquet"]
    assert evidence["partitionColumns"] == ["target_generation_scope"]
    parts = list((result.generation_dir / "fec_record_evidence").rglob("*.parquet"))
    assert evidence["rows"] == len(rows) and len(parts) > 1
    assert all(part.stat().st_size <= 12_000 for part in parts)
    paths = [str(p) for p in (result.generation_dir / "fec_independent_expenditures").rglob("*.parquet")]
    with duckdb.connect() as con:
        con.read_parquet(paths, hive_partitioning=False).create_view("payments")
        assert con.sql("SELECT amount_raw FROM payments ORDER BY source_record_id::INT").fetchall() == [
            (a,) for a in amounts
        ]
        assert con.sql("SELECT sum(amount) FROM payments WHERE aggregation_status = 'screened'").fetchone() == (50,)
        assert dict(con.sql("SELECT aggregation_status, count(*) FROM payments GROUP BY 1").fetchall()) == {
            "screened": 2,
            "excluded-outlier": 3,
            "excluded-duplicate": 9,
            "unparsed-amount": 1,
        }
        assert con.sql("SELECT count(*) FROM payments WHERE amount_status = 'exact'").fetchone() == (14,)


def test_repaired_builder_replaces_stale_evidence_shards(tmp_path, monkeypatch):
    monkeypatch.setattr(repaired, "TARGET_PARTITION_SHARD_MAX_BYTES", 12_000)
    native = summary_fixture.fields(summaries.COMMITTEE_CSV)
    rows = [
        (_with_large_locator(summary_fixture.source(native), i), summary_fixture.SELECTED, summaries.COMMITTEE_CSV)
        for i in range(16)
    ]

    def rebuild(count):
        return repaired.build_repaired_fec_tables(
            source_generation_pin=summary_fixture.PIN,
            selection_evidence_sha256=summary_fixture.PIN,
            summary_rows=rows[:count],
            output_dir=tmp_path,
        ).paths["fec_record_evidence"]

    directory = rebuild(16)
    assert directory.is_dir()
    assert rebuild(12) == directory
    parts = sorted(directory.rglob("*.parquet"))
    assert len(parts) > 1
    evidence = pq.read_table(parts, columns=["source_record_id"], partitioning=None)
    assert evidence["source_record_id"].to_pylist() == [str(i) for i in range(12)]
    assert rebuild(1).is_file()
    assert not directory.exists()


@pytest.mark.parametrize(
    "spender,official,expected",
    [
        ("1234.50", "$1,234.50", Decimal("1234.50")),
        ("-1234.50", "($1,234.50)", Decimal("-1234.50")),
        ("-1234.50", "(1,234.50)", Decimal("-1234.50")),
        ("-1234.50", " - $1,234.50 ", Decimal("-1234.50")),
        ("-1234.50", " ( $ 1,234.50 ) ", Decimal("-1234.50")),
        ("1234.50", "($-1,234.50)", None),
        ("1234.50", "(-1,234.50)", None),
        ("0.0000001", Decimal("0.0000001"), Decimal("0.0000001")),
        ("100000", Decimal("1E+5"), Decimal("100000")),
        ("1234.50", Decimal("Infinity"), None),
        ("$-1,234.50", "-$1,234.50", Decimal("-1234.50")),
        ("-500", "-$500", Decimal("-500")),
        ("$+1,234.50", "+$1,234.50", Decimal("1234.50")),
        ("-$1,234.50", "$-1,234.50", Decimal("-1234.50")),
        ("+$1,234.50", "$+1,234.50", Decimal("1234.50")),
        ("1234.50", "-$-1,234.50", None),
        ("1234.50", "+$12,34", None),
        ("1234.50", "bad", None),
        ("1234.50", "12,34", None),
        ("1234.50", None, None),
        ("1234.50", False, None),
        ("1234.50", Decimal("NaN"), None),
    ],
)
def test_numeric_publisher_total_never_invents_reconciliation(spender, official, expected):
    scope = dict(candidate_id="H00000001", cycle=2024, support_oppose_indicator="S")
    rows = outside.outside_profiles(
        [dict(scope, total=spender, count=1)],
        [dict(scope, total=official)],
        candidate_id=scope["candidate_id"],
        cycle=2024,
        evidence=[],
    )
    table = pa.Table.from_pylist(rows[outside.PROFILES], schema=outside.SCHEMAS[outside.PROFILES])
    assert pa.types.is_decimal(table.schema.field("total").type)
    assert table.column("total").to_pylist() == [expected]
    assert ("unverified" in table["amount_basis"][0].as_py()) == (expected is None)


@pytest.mark.parametrize("end,flag", [("20231231", True), ("20240101", False), ("", None)])
def test_summary_retains_inverted_and_incomplete_periods(end, flag):
    native = summary_fixture.fields(summaries.COMMITTEE_CSV)
    native.update(CVG_START_DT="20240101", CVG_END_DT=end)
    row, _ = summaries.map_summary(summary_fixture.source(native), summary_fixture.SELECTED, summaries.COMMITTEE_CSV)
    assert row["has_inverted_coverage_period"] is flag
    assert (row["period_start_raw"], row["period_end_raw"]) == ("20240101", end)


@pytest.mark.parametrize(
    "table,labels", [("fec_source_records", ("filing", "committee")), ("irs527_contributions", ("parsed", "unparsed"))]
)
def test_finance_partitions_preserve_every_row_and_enforce_closed_bytes(tmp_path, table, labels):
    assert TARGET_PARTITION_SHARD_MAX_BYTES == 180 * 1024**2
    key = PARTITION_KEYS[table]
    original = pa.table({key: list(labels) * 80, "value": [hashlib.sha256(bytes([i])).hexdigest() for i in range(160)]})
    source = tmp_path / f"{table}.parquet"
    pq.write_table(original, source)
    directory = stage_campaign_table(source, max_shard_bytes=2000)
    parts = sorted(directory.rglob("*.parquet"))
    assert len(parts) > 2 and all(path.stat().st_size <= 2000 for path in parts)
    assert (
        pa.concat_tables([pq.ParquetFile(part).read() for part in parts])
        .sort_by("value")
        .equals(original.sort_by("value"))
    )
    artifact = build_generation(
        tmp_path / "generation",
        family="fec-observations" if table.startswith("fec") else "irs-527",
        files=[directory],
        expected_keys=[source.name],
        partitioned={source.name: [key]},
    )
    assert artifact.root["spec"]["tables"][source.name]["rows"] == 160


@pytest.mark.parametrize("mode", ["subject", "full"])
def test_splice_reads_sharded_source_records(tmp_path, mode, monkeypatch):
    from spicy_regs.transforms import fec_observations_splice as splice
    from tests.test_fec_observations_splice import _build_splice_fixture

    fx = _build_splice_fixture(tmp_path, schema_mode=mode)
    stage_campaign_table(fx["prior_dir"] / "fec_source_records.parquet")
    stale = tmp_path / "rebuild" / "build" / "tables" / "fec_source_records" / "profile=old"
    stale.mkdir(parents=True)
    (stale / "part-000000.parquet").write_bytes(b"stale")
    if mode == "subject":
        monkeypatch.setattr(splice, "TARGET_PARTITION_SHARD_MAX_BYTES", 6000)
    result = splice.splice_fec_observations(
        prior_dir=fx["prior_dir"],
        output_dir=tmp_path / "rebuild",
        store=fx["store"],
        manifest_sha256=fx["manifest_sha"],
        target_collection_ids=splice.CP1252_SPLICE_COLLECTION_IDS,
        batch_size=2,
        c1_threads=1,
    )
    assert result.telemetry.untouched_collections_count == 2
    assert not stale.exists()
    if mode == "subject":
        assert (result.generation_dir / "fec_source_records").is_dir()
        assert not (result.generation_dir / "fec_source_records" / "profile=old").exists()

    if mode == "full":
        # Query derivation needs corrected full records. Repartition a copy so
        # the sealed splice generation stays intact.
        inputs = tmp_path / "parts"
        inputs.mkdir()
        for table in ("fec_collections.parquet", "fec_source_records.parquet"):
            shutil.copyfile(result.generation_dir / table, inputs / table)
        stage_campaign_table(inputs / "fec_source_records.parquet")
        query = builder.build_fec_query_generation(
            observations_dir=inputs,
            output_dir=tmp_path / "query",
            source_generation_pin=result.artifact_digest,
            selection_evidence_sha256=result.manifest_diff["corrected_manifest_sha256"],
            namespace_evidence={},
            store=fx["store"],
            include_rebuilt_tables=False,
            c1_threads=1,
        )
        assert query.table_rows["fec_filing_header_associations"] == 5
        assert query.table_rows["fec_filing_text_observations"] == 5
