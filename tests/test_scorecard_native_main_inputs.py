"""Pinned main reads preserve resolver values; receipt-dependent aliases refuse."""
from copy import deepcopy
import json
import shutil

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs import subject_catalog
from spicy_regs.congress_receipts import CongressInput, policy, write_congress_dataset
from spicy_regs.congress_tables import to_public
from spicy_regs.generations import build_generation
from spicy_regs.scorecards.analysis_inputs import read_published_native_resolver_rows
from spicy_regs.scorecards.inputs import stage_member
from spicy_regs.scorecards.resolution import OFFICIAL_COLUMNS
from spicy_regs.sources import publication
from tests.generation_fakes import Store

# The votes trio and small Congress tables publish no receipts since ss-vse3; here they stand in for the receipt route
# they last published under (tests/conftest.py).
pytestmark = pytest.mark.usefixtures("votes_receipts_unretired", "small_congress_receipts_unretired")


def native_selection(tmp_path, name, records):
    raw = tmp_path / 'source.parquet'
    columns = tuple(dict.fromkeys((*OFFICIAL_COLUMNS.get(name, ()), *(records[0] if records else ()))))
    pq.write_table(pa.Table.from_pylist(records, schema=pa.schema([(c, pa.string()) for c in columns])), raw)
    generation = tmp_path / 'generation'
    if name in subject_catalog.retired_receipt_datasets():
        subject, receipts = tmp_path / (name + '.parquet'), None
        to_public(name, raw, subject)
        build_generation(generation, family='official', files=[subject], expected_keys=[subject.name])
    else:
        subject, receipts = write_congress_dataset(raw, tmp_path / 'native', dataset=name, generation_id='test-native')
        assert subject is not None
        build_generation(generation, family='official', files=[subject], expected_keys=[subject.name],
                         receipt_path=receipts, receipt_policies=[policy(name)], receipt_generation_id='test-native')
    index = publication.publish_generation(generation, client=Store(), bucket='test', prior_index=publication.empty_index())
    return index, subject, receipts


@pytest.mark.parametrize('name,records', [
    ('congress_bills', [{'bill_id': '118-hr-1', 'subjects_json': '["health", "health"]', 'subject_count': '2'}]),
    ('amendments', [{
        'amendment_id': '118-hamdt-1',
        'amended_bill_id': None,
        'update_date': '2024-03-01T12:00:00Z',
        'list_update_date': '2024-03-01T12:00:00Z',
        'detail_update_date': '2024-03-01T12:00:01Z',
        'detail_read': 'true',
        'source_revision_sha256': 'sha256:' + 'a' * 64,
    }]),
    ('roll_call_votes', [{'vote_id': '118-h-1-1', 'bill_id': None, 'vote_date': '2024-02-29',
                          'yea': '42', 'documents_json': '[{"congress":118,"type":"bill","number":"1"}]'}]),
])
def test_main_values_equal_receipt_restoration(tmp_path, name, records):
    index, subject, receipts = native_selection(tmp_path, name, records)
    archived_subject = subject
    if receipts is None:
        archived_subject, receipts = write_congress_dataset(
            tmp_path / 'source.parquet', tmp_path / 'archive', dataset=name, generation_id='test-native'
        )
        assert archived_subject is not None
    restored = CongressInput(archived_subject, receipts, 'test-native').materialize(name, tmp_path / 'restored.parquet')
    original = pq.ParquetFile(restored).read(columns=list(OFFICIAL_COLUMNS[name])).to_pylist()
    assert len(original) == len(records) > 0
    assert read_published_native_resolver_rows(index, name, [subject]) == original


def test_changed_pin_and_incomplete_population_refuse(tmp_path):
    index, subject, receipts = native_selection(tmp_path, 'congress_bills', [{'bill_id': '118-hr-1'}])
    assert receipts is None
    bad = deepcopy(index)
    bad['families']['official']['tables']['congress_bills.parquet']['sha256'] = 'sha256:' + '0' * 64
    with pytest.raises(ValueError, match='immutable pin'):
        read_published_native_resolver_rows(bad, 'congress_bills', [subject])
    bad = deepcopy(index)
    bad['families']['official']['tables']['congress_bills.parquet']['rows'] += 1
    with pytest.raises(ValueError, match='complete selected population'):
        read_published_native_resolver_rows(bad, 'congress_bills', [subject])
    with pytest.raises(ValueError, match='every selected member'):
        read_published_native_resolver_rows(index, 'congress_bills', [])


def staged_selection(tmp_path):
    index, subject, _ = native_selection(tmp_path, 'congress_bills', [{'bill_id': '118-hr-1'}])
    staged = tmp_path / 'inputs/congress_bills.parquet'

    def unavailable(*_):
        pytest.fail('Retained exact input must not fetch')

    stage_member(publication.single_member(index, 'congress_bills.parquet'), staged,
                 local_inputs=[subject.parent], fetch=unavailable)
    assert staged.is_symlink()
    return index, subject, staged


def test_verified_local_staging_reads_retained_target(tmp_path):
    index, subject, staged = staged_selection(tmp_path)
    assert read_published_native_resolver_rows(index, 'congress_bills', [staged]) == (
        read_published_native_resolver_rows(index, 'congress_bills', [subject]))


@pytest.mark.parametrize('change', ['retarget_staging', 'replace_retained_target'])
def test_local_staging_or_target_change_refuses(tmp_path, monkeypatch, change):
    from spicy_regs.scorecards import analysis_inputs

    index, subject, staged = staged_selection(tmp_path)
    replacement = tmp_path / 'replacement.parquet'
    shutil.copyfile(subject, replacement)
    original_digest = analysis_inputs.file_digest

    def digest_then_change(stream, algorithm):
        digest = original_digest(stream, algorithm)
        if change == 'retarget_staging':
            staged.unlink()
            staged.symlink_to(replacement)
        else:
            replacement.replace(subject)
        return digest

    monkeypatch.setattr(analysis_inputs, 'file_digest', digest_then_change)
    with pytest.raises(ValueError, match='changed during its read'):
        read_published_native_resolver_rows(index, 'congress_bills', [staged])


def test_alias_omission_and_explicit_null_stay_receipt_checked(tmp_path):
    aliases = [{'last': 'Prior'}, {'first': None, 'last': 'Explicit'}]
    index, subject, receipts = native_selection(tmp_path, 'members', [{
        'bioguide_id': 'X000001', 'name_first': 'Alex', 'name_last': 'Example',
        'other_names_json': json.dumps(aliases),
    }])
    with pytest.raises(ValueError, match='not qualified for: members'):
        read_published_native_resolver_rows(index, 'members', [subject])
    restored = CongressInput(subject, receipts, 'test-native').materialize('members', tmp_path / 'restored.parquet')
    returned = json.loads(pq.ParquetFile(restored).read(columns=['other_names_json']).to_pylist()[0]['other_names_json'])
    assert returned == aliases
    assert 'first' not in returned[0] and returned[1]['first'] is None


def test_published_congress_bills_accepts_bill_source_pointer_and_rejects_drift(tmp_path):
    from spicy_regs.bill_source_pointers import write_pointers

    records = [{'bill_id': '118-hr-42', 'subjects_json': '["energy"]', 'subject_count': '1'}]
    raw = tmp_path / 'source.parquet'
    columns = tuple(dict.fromkeys((*OFFICIAL_COLUMNS['congress_bills'], *records[0])))
    pq.write_table(pa.Table.from_pylist(records, schema=pa.schema([(c, pa.string()) for c in columns])), raw)
    base_subject = tmp_path / 'congress_bills_base.parquet'
    to_public('congress_bills', raw, base_subject)
    pointed = tmp_path / 'congress_bills.parquet'
    write_pointers('congress_bills', base_subject, pointed)
    assert pq.read_schema(pointed).names[-1] == 'source_sha256'

    gen_dir = tmp_path / 'generation'
    build_generation(gen_dir, family='official', files=[pointed], expected_keys=[pointed.name])
    index = publication.publish_generation(gen_dir, client=Store(), bucket='test', prior_index=publication.empty_index())

    expected = pq.ParquetFile(base_subject).read(columns=list(OFFICIAL_COLUMNS['congress_bills'])).to_pylist()
    assert read_published_native_resolver_rows(index, 'congress_bills', [pointed]) == expected

    # Negative control 1: wrong source_sha256 type must refuse.
    wrong_type = tmp_path / 'congress_bills_wrong_type.parquet'
    bad_tbl = pq.read_table(base_subject).append_column('source_sha256', pa.array([123], type=pa.int64()))
    pq.write_table(bad_tbl, wrong_type)
    with pytest.raises(ValueError, match='no supported receipt policy'):
        read_published_native_resolver_rows(index, 'congress_bills', [wrong_type])

    # Negative control 2: unexpected extra column must refuse.
    extra_col = tmp_path / 'congress_bills_extra.parquet'
    pq.write_table(pq.read_table(pointed).append_column('unexpected_col', pa.array(['x'])), extra_col)
    with pytest.raises(ValueError, match='no supported receipt policy'):
        read_published_native_resolver_rows(index, 'congress_bills', [extra_col])

    # Negative control 3: mixed multi-member table (one base, one base+source_sha256) must refuse.
    with pytest.raises(ValueError, match='no supported receipt policy'):
        read_published_native_resolver_rows(index, 'congress_bills', [base_subject, pointed])

    # Negative control 4: receipt-backed congress_bills (in etlReceipts.datasets) must reject trailing source_sha256.
    receipt_index = deepcopy(index)
    receipt_index['families']['official']['etlReceipts'] = {'datasets': ['congress_bills']}
    with pytest.raises(ValueError, match='no supported receipt policy'):
        read_published_native_resolver_rows(receipt_index, 'congress_bills', [pointed])
