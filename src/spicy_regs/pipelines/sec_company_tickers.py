"""Build one snapshot of SEC ticker and CIK observations without resolving issuer identity."""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path

import pyarrow as pa

from spicy_regs.generations import build_generation
from spicy_regs.native_types import described_schema
from spicy_regs.parquet_rows import write_rows
from spicy_regs.pipelines.raw_releases import inherit_read_index
from spicy_regs.source_evidence import CaptureEvidence

FAMILY = "sec-company-tickers"
TABLE = "sec_company_tickers"
URL = "https://www.sec.gov/files/company_tickers.json"
SCHEMA = pa.schema(
    [
        (name, pa.string())
        for name in (
            "cik",
            "ticker",
            "company_title",
            "cik_raw",
            "ticker_raw",
            "source_key",
            "source_url",
            "source_sha256",
        )
    ]
)
SCHEMAS = {TABLE: SCHEMA}


def _unique_keys(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("SEC ticker file repeats a JSON key")
    return result


def _parse(capture, _limit):
    from spicy_docs.sources.sec_edgar import cik

    if capture.resolved_url != URL:
        raise ValueError("Unexpected SEC ticker file location")
    data = json.loads(capture.body, object_pairs_hook=_unique_keys)
    if not isinstance(data, dict) or not data:
        raise ValueError("Expected a nonempty SEC ticker object")
    rows = []
    seen_tickers: set[str] = set()
    for key, item in data.items():
        if not key.isascii() or not key.isdecimal() or not isinstance(item, dict):
            raise ValueError("Invalid SEC ticker record")
        symbol, title = item.get("ticker"), item.get("title")
        if not isinstance(symbol, str) or not symbol.strip() or not isinstance(title, str) or not title.strip():
            raise ValueError("SEC ticker record requires a symbol and title")
        ticker = symbol.strip().upper()
        if ticker in seen_tickers:
            raise ValueError("SEC ticker file contains a duplicate normalized ticker")
        seen_tickers.add(ticker)
        raw = item.get("cik_str")
        rows.append(
            {
                "cik": cik(raw),
                "ticker": ticker,
                "company_title": title,
                "cik_raw": str(raw),
                "ticker_raw": symbol,
                "source_key": key,
                "source_url": URL,
                "source_sha256": capture.sha256,
            }
        )
    return rows


def build(output_dir: Path, *, contact_email=None, transport=None, archive_root=None, read_index=None):
    """Read the public file once with the same declared contact and byte limit as SEC EDGAR."""
    from spicy_docs.sources.sec_edgar import MAX_BYTES, EdgarAcquirer, EdgarError, _checked_agent, declared_user_agent

    # Evidence wraps even a live transport, so check the actual caller before wrapping it.
    _checked_agent(declared_user_agent(contact_email), live=transport is None)
    candidate = Path(output_dir) / "candidate"
    generation = Path(output_dir) / "generation"
    if candidate.exists() or generation.exists():
        raise ValueError("Use fresh SEC ticker output paths")
    evidence = CaptureEvidence(Path(output_dir), FAMILY, archive_root=archive_root, policy="hash_only")
    try:
        snapshot = inherit_read_index(evidence, read_index)
        owner = evidence.for_source(
            FAMILY,
            policy="hash_only",
            parser_version="sec-company-tickers-v1:sha256:" + hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
            policy_decision_id="sec-company-tickers-hash-only",
        )
        retained = owner.transport(transport, stage=FAMILY, max_bytes=MAX_BYTES)
        with EdgarAcquirer(contact_email=contact_email, max_requests=1, transport=retained) as reader:
            rows, _ = reader.capture_validated(
                URL,
                media_types=("application/json",),
                parse=_parse,
                max_bytes=MAX_BYTES,
                unavailable=lambda response: EdgarError(f"SEC ticker file HTTP {response.status_code}"),
                context={"kind": FAMILY},
                max_attempts=1,
            )
        candidate.mkdir()
        table = write_rows(rows, candidate / f"{TABLE}.parquet", SCHEMA)
        artifact = build_generation(
            generation,
            family=FAMILY,
            files=[table],
            expected_keys=[table.name],
            schemas={TABLE: described_schema(SCHEMA)},
            inputs=evidence.inputs(),
            read_snapshot=snapshot,
            owned_output_root=Path(output_dir),
        )
    except BaseException as error:
        evidence.finish(error)
        raise
    evidence.finish()
    return artifact, evidence.artifact_dir


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--read-index", type=Path)
    parser.add_argument("--contact-email", help="SEC fair-access contact. Defaults to SPICY_DOCS_CONTACT_EMAIL.")
    artifact, evidence = build(**vars(parser.parse_args()))
    print(json.dumps({"digest": artifact.pin.artifact_digest, "evidence": str(evidence)}))


if __name__ == "__main__":
    main()
