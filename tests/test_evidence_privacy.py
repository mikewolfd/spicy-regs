"""Public storage may receive only explicitly cleared bodies or digest-only evidence."""

import hashlib
from dataclasses import replace

import pytest

from spicy_regs.pipelines.rollups.fcc_filings import FccFilingsRollup
from spicy_regs.source_catalog import hosted_receipts
from spicy_regs.source_evidence import CaptureEvidence, SourceEvidenceError
from spicy_regs.sources import publication
from tests.generation_fakes import Store
from tests.test_source_evidence import capture


def listing(body, **options):
    url = "https://www.gao.gov/reports-testimonies/month-in-review"
    return replace(capture(body, **options), requested_url=url, resolved_url=url)


def publish(store, evidence):
    artifact = evidence.seal(outcome="build-complete")
    publication.publish_evidence(store, "serving", evidence.artifact_dir, artifact, allow_large_evidence_blobs=True)


@pytest.mark.parametrize("family", [
    "house-disclosures", "senate-disclosures", "executive-disclosures", "courtlistener-reference",
    "fcc-filings", "regulations-mirrulations", "state-comments", "irs-form990", "unknown",
])
def test_sanitized_table_and_size_override_cannot_clear_a_raw_body(tmp_path, family):
    store = Store()
    evidence = CaptureEvidence(tmp_path, family)
    evidence.retain_bytes(b"unfiltered original", raw_source=True, stage="gao-listing")
    with pytest.raises(publication.PublicationError, match="clearance"):
        publish(store, evidence)
    assert store.writes == []


@pytest.mark.parametrize("case", ["unreviewed", "request", "different-dataset", "different-publisher", "wrong-host"])
def test_uncleared_body_blocks_the_whole_batch_before_storage(tmp_path, case):
    store = Store()
    evidence = CaptureEvidence(tmp_path, "gao-reports")
    evidence.capture(listing(b"listing"), stage="gao-listing")
    owner = evidence
    if case == "different-publisher":
        owner = evidence.for_source("other", "full", parser_version="1", policy_decision_id="1")
    response = capture(b"other") if case == "wrong-host" else listing(
        b"other", request_body=b"query" if case == "request" else None
    )
    owner.capture(response, stage="unreviewed" if case == "unreviewed" else "gao-listing",
                  dataset_id="court_financial_disclosures" if case == "different-dataset" else None)
    with pytest.raises(publication.PublicationError, match="clearance"):
        publish(store, evidence)
    assert not store.writes


@pytest.mark.parametrize(("family", "stage"), [
    ("gao-reports", "gao-listing"),
    ("congress-sessions", "congress-sessions-selection"),
    ("treasury-fiscal", "treasury-source-page"),
])
def test_local_original_cannot_impersonate_an_institutional_capture_or_control(tmp_path, family, stage):
    store = Store()
    evidence = CaptureEvidence(tmp_path, family)
    evidence.retain_bytes(b"unreviewed", stage=stage, raw_source=True)
    with pytest.raises(publication.PublicationError, match="clearance"):
        publish(store, evidence)
    assert not store.writes


def test_cleared_institutional_listing_is_replayable(tmp_path):
    store = Store()
    evidence = CaptureEvidence(tmp_path, "gao-reports")
    raw = b"official report listing"
    evidence.capture(listing(raw), stage="gao-listing")
    publish(store, evidence)
    assert store.objects["source-evidence/blobs/sha256/" + hashlib.sha256(raw).hexdigest()] == raw


def test_fcc_rollup_keeps_original_private_and_detects_same_size_damage(tmp_path):
    store = Store()
    evidence = CaptureEvidence(tmp_path, FccFilingsRollup.name, policy=FccFilingsRollup.evidence_policy)
    raw = b"private filing"
    receipt = evidence.capture(capture(raw), stage="filings")
    sha = receipt["sha256"]
    assert evidence.require_custody(sha, len(raw))
    publish(store, evidence)
    assert store.writes and not any("/blobs/" in key for key in store.writes)
    assert all(raw not in data for data in store.objects.values())
    digest = sha.removeprefix("sha256:")
    path = evidence.store.root / "objects" / "sha256" / digest[:2] / digest
    path.write_bytes(b"x" * len(raw))
    with pytest.raises(SourceEvidenceError, match="custody"):
        evidence.require_custody(sha, len(raw))


def test_hosted_originals_reject_public_bucket_before_any_write(tmp_path):
    store = Store()
    with pytest.raises(publication.PublicationError, match="private raw bucket"):
        hosted_receipts.persist_hosted_receipts(tmp_path, client=store, bucket="spicy-regs")
    assert not store.writes
