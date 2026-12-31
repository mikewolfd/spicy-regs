"""Cross-check a public digest against the test's isolated private archive."""

from spicy_docs.storage.raw_archive import CentralRawArchiveStore, iter_acquisition_receipts

from spicy_regs.source_evidence import is_original


def private_receipt(event: dict, *, role: str = "source-body") -> dict:
    """Require one verified private file for this journal entry, even when earlier runs share its bytes."""
    assert event["evidence_policy"] == "hash_only" and event["body_retained"] is False
    assert "blob_member" not in event and "blob_store" not in event
    assert is_original(event) == (role == "source-body")
    store = CentralRawArchiveStore(create=False)
    [document] = [doc for _, doc in iter_acquisition_receipts(store.root, verify_objects=True)
                  if doc["receipt"].get("capture_id") == event["capture_id"]]
    [pin] = document["files"]
    assert pin["role"] == role and pin["bytes"] == event["byte_size"]
    assert "sha256:" + pin["sha256"] == event["sha256"]
    return document["receipt"]
