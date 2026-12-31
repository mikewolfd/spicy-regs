"""Build an explicit quarterly comparison from one pinned native LDA table; no source fetch or publication."""

import argparse
from collections.abc import Sequence
from datetime import UTC, datetime
import json
import os
from pathlib import Path
import re
from typing import Literal

from rulespec_artifacts import LocalMemberSource, admit_artifact, iter_member_descriptors

from spicy_regs.contract_types import described_schema
from spicy_regs.generations import build_generation
from spicy_regs.source_evidence import CaptureEvidence
from spicy_regs.sources import publication, r2
from spicy_regs.transforms.build_lobbying_filings import stage_filing_years
from spicy_regs.transforms.lobbying_parts import member_digest, table_files
from spicy_regs.transforms.build_lobbying_quarterly_profiles import (
    POLICY,
    OUTPUT,
    PERIODS,
    SCHEMA,
    TABLE,
    build_profiles,
    json_bytes,
)

FAMILY = "lobbying-quarterly-profiles"
DEFAULT_FILING_YEAR = 2025
FILINGS = "lobbying_filings.parquet"


def source_pin(selection, source):
    """Bind the chosen table digest to its admitted source root, without copying sibling tables."""
    source = Path(source)
    if source.name not in {FILINGS, "lobbying_filings"}:
        raise ValueError("Select the filings file or filing-year directory inside its source generation")
    members = LocalMemberSource(source.parent)
    artifact = admit_artifact(members)
    if artifact.root["spec"]["family"] != "lobbying-filings" or artifact.pin.artifact_digest != selection["source_table_generation"]:
        raise ValueError("Quarterly source generation differs from the selected lobbying-filings root")
    pins = {m.object_key: m.sha256 for m in iter_member_descriptors(artifact, members)
            if m.object_key and m.sha256 and publication.member_table(m.object_key) == FILINGS}
    if not pins or member_digest(pins) != selection["source_table_sha256"]:
        raise ValueError("Quarterly table SHA-256 differs from its admitted source members")
    return artifact


def _build_with_root(selection, source, output_dir, artifact_root):
    output_dir = Path(output_dir).resolve()
    if (output_dir / "generation").exists():
        raise ValueError("Use a fresh quarterly profile build directory")
    output_dir.mkdir(parents=True, exist_ok=True)
    evidence = CaptureEvidence(output_dir, FAMILY)
    try:
        evidence.retain_bytes(json_bytes(artifact_root), stage="quarterly-source-root")
        evidence.retain_bytes(json_bytes(selection), stage="quarterly-selection")
        summary = build_profiles(selection, Path(source), output_dir / OUTPUT)
        evidence.event("selected-native-table", stage="quarterly-input", table="lobbying_filings",
                       artifact_digest=selection["source_table_generation"], sha256=selection["source_table_sha256"])
        # selected_inputs describes publisher originals, not derived tables. Keep
        # this input's admitted root and verified member pins without relabeling
        # it as an original or claiming publisher-wide input closure.
        evidence.retain_bytes(json_bytes(summary), stage="quarterly-reconciliation")
        profiles = output_dir / OUTPUT
        partitioned = {}
        if profiles.stat().st_size > publication.TARGET_PARTITION_SHARD_MAX_BYTES:
            profiles = stage_filing_years(profiles, output_dir / TABLE, publication.TARGET_PARTITION_SHARD_MAX_BYTES)
            partitioned[OUTPUT] = ["filing_year"]
        artifact = build_generation(
            output_dir / "generation", family=FAMILY, files=(profiles,), expected_keys=(OUTPUT,),
            partitioned=partitioned,
            schemas={TABLE: described_schema(SCHEMA)}, inputs=evidence.inputs(), owned_output_root=output_dir,
        )
    except BaseException as error:
        evidence.finish(error)
        raise
    evidence.finish()
    return artifact, evidence.artifact_dir, summary


def build(selection, source, output_dir):
    artifact = source_pin(selection, source)
    return _build_with_root(selection, source, output_dir, artifact.root)


def _unchanged_result(years: tuple[int, ...], source_gen: str, source_sha: str) -> dict:
    year_field = {"filing_year": years[0]} if len(years) == 1 else {"filing_years": list(years)}
    return {
        "status": "unchanged",
        **year_field,
        "source_table_generation": source_gen,
        "source_table_sha256": source_sha,
    }


def _parse_filing_years(spec: int | str | Sequence[int]) -> tuple[int, ...] | Literal["all"]:
    """Parse ``2025``, ``2025,2026``, ``2025-2026``, or ``all`` into validated filing years."""
    if isinstance(spec, str):
        raw = spec.strip().lower()
        if raw == "all":
            return "all"
        years: list[int] = []
        for part in raw.split(","):
            token = part.strip()
            if match := re.fullmatch(r"([0-9]{4})-([0-9]{4})", token):
                start, end = int(match.group(1)), int(match.group(2))
                if end < start:
                    raise ValueError(f"Filing year range {token!r} ends before it starts")
                years.extend(range(start, end + 1))
            elif re.fullmatch(r"[0-9]{4}", token):
                years.append(int(token))
            else:
                raise ValueError(f"Unsupported filing year selector: {spec!r}")
        items: list[object] = list(years)
    elif isinstance(spec, int) and not isinstance(spec, bool):
        items = [spec]
    elif isinstance(spec, bool):
        raise ValueError(f"Unsupported filing year selector: {spec!r}")
    else:
        items = list(spec)
    validated: list[int] = []
    for y in items:
        if type(y) is not int or not 2008 <= y <= 2100:
            raise ValueError("Quarterly LD-2 selection requires filing years from 2008 through 2100")
        validated.append(y)
    if not validated:
        raise ValueError("Quarterly LD-2 selection requires filing years from 2008 through 2100")
    return tuple(sorted(set(validated)))


def _held_filing_years(
    source: Path,
    *,
    periods: Sequence[str] = tuple(PERIODS),
    allowed_years: Sequence[int] | None = None,
) -> tuple[int, ...]:
    """Return sorted years holding at least one eligible non-registration quarterly filing."""
    import duckdb

    sql = (
        "SELECT DISTINCT CAST(filing_year AS INTEGER) AS y "
        "FROM read_parquet(?, hive_partitioning=false) "
        "WHERE filing_year >= 2008 AND filing_year <= 2100 "
        "AND filing_period IN (SELECT unnest(?)) "
        "AND (filing_type IS NULL OR filing_type NOT IN ('RR', 'RA'))"
    )
    params: list[object] = [[str(p) for p in table_files(source)], list(periods)]
    if allowed_years is not None:
        sql += " AND filing_year IN (SELECT unnest(?))"
        params.append(list(allowed_years))
    sql += " ORDER BY y"
    with duckdb.connect() as con:
        rows = con.execute(sql, params).fetchall()
    years = tuple(int(r[0]) for r in rows if r[0] is not None)
    if not years:
        raise ValueError("Source lobbying_filings.parquet holds no eligible quarterly filings for the selected years")
    return years


def _normalize_binding(binding) -> tuple[str, str, tuple[int, ...]] | None:
    if binding is None:
        return None
    gen, sha, year_spec = binding
    if isinstance(year_spec, int) and not isinstance(year_spec, bool):
        return (str(gen), str(sha), (year_spec,))
    return (str(gen), str(sha), tuple(sorted(set(int(y) for y in year_spec))))


def _current_source_binding(public_url: str, index: dict) -> tuple[str, str, tuple[int, ...]] | None:
    """Return ``(generation_digest, table_sha256, years)`` held by live quarterly profiles, if uniform."""
    entry = index.get("families", {}).get(FAMILY)
    table_meta = (entry or {}).get("tables", {}).get(OUTPUT)
    if not entry or not table_meta:
        return None
    import duckdb
    from spicy_regs.duckdb_settings import load_public_http

    try:
        urls = [f"{public_url.rstrip('/')}/{m.path}"
                for m in publication.table_members(index, OUTPUT, base_url=public_url)]
        with duckdb.connect() as con:
            load_public_http(con)
            rows = con.execute(
                f"SELECT DISTINCT source_table_generation, source_table_sha256, filing_year, selection_policy "
                f"FROM {publication.parquet_scan(urls)} ORDER BY 3"
            ).fetchall()
    except Exception:
        return None
    if not rows or any(row[3] != POLICY for row in rows):
        return None
    pairs = {(str(r[0]), str(r[1])) for r in rows}
    if len(pairs) != 1:
        return None
    gen, sha = next(iter(pairs))
    return (gen, sha, tuple(int(r[2]) for r in rows))


def refresh_published(
    output_dir: Path,
    *,
    public_url: str,
    filing_year: int | str = DEFAULT_FILING_YEAR,
    filing_years: Sequence[int] | None = None,
    periods: list[str] | None = None,
    cutoff: str | None = None,
    publish: bool = False,
    client=None,
    bucket: str | None = None,
    load_index_fn=publication.load_index,
    fetch_member_fn=publication.fetch_member,
    publish_generation_fn=publication.publish_generation,
    current_binding_fn=_current_source_binding,
) -> dict:
    """Refresh quarterly profiles from the live ``lobbying-filings`` generation.

    Re-reads the live publication index before building and again immediately
    before publishing, skipping cleanly when the live quarterly profiles already
    derive from the exact current ``lobbying_filings.parquet`` bytes and years.
    """
    requested_years = _parse_filing_years(filing_years if filing_years is not None else filing_year)
    output_dir = Path(output_dir).resolve()
    base_url = public_url.rstrip("/")
    index = load_index_fn(base_url)
    filings_entry = index.get("families", {}).get("lobbying-filings")
    if not filings_entry:
        raise ValueError("Live publication index lacks the lobbying-filings family")
    table_meta = filings_entry.get("tables", {}).get("lobbying_filings.parquet")
    if not table_meta:
        raise ValueError("Live lobbying-filings entry lacks lobbying_filings.parquet")
    source_gen = filings_entry["artifactDigest"]
    prefix = filings_entry["prefix"]
    members = publication.table_members(index, FILINGS, base_url=base_url)
    source_sha = member_digest({m.path.removeprefix(prefix + "/"): str(m.sha256) for m in members})

    selected_periods = list(periods) if periods is not None else list(PERIODS)
    is_default_selection = cutoff is None and (periods is None or set(periods) == set(PERIODS))
    current = _normalize_binding(current_binding_fn(base_url, index)) if is_default_selection else None
    if is_default_selection and requested_years != "all" and current == (source_gen, source_sha, requested_years):
        return _unchanged_result(requested_years, source_gen, source_sha)

    source_dir = output_dir / "source-generation"
    source_dir.mkdir(parents=True, exist_ok=True)
    got_artifact = fetch_member_fn(
        base_url,
        publication.Member(f"{prefix}/artifact.json", None, None, None),
        source_dir / "artifact.json",
        label="lobbying-filings/artifact.json",
    )
    if got_artifact is False:
        raise ValueError("Live lobbying-filings generation lacks artifact.json")
    source_file = source_dir / ("lobbying_filings" if publication.is_split_table(table_meta) else FILINGS)
    for member in members:
        target = source_dir / member.path.removeprefix(prefix + "/")
        target.parent.mkdir(parents=True, exist_ok=True)
        if fetch_member_fn(base_url, member, target, label=member.path) is False:
            raise ValueError(f"Live lobbying-filings generation lacks {member.path}")

    artifact_root = json.loads((source_dir / "artifact.json").read_text(encoding="utf-8"))
    if (
        artifact_root.get("spec", {}).get("family") != "lobbying-filings"
        or artifact_root.get("artifactDigest") != source_gen
    ):
        raise ValueError("Downloaded lobbying-filings artifact.json differs from live index pin")
    eligible_years = _held_filing_years(
        source_file,
        periods=selected_periods,
        allowed_years=None if requested_years == "all" else requested_years,
    )
    if is_default_selection and current == (source_gen, source_sha, eligible_years):
        return _unchanged_result(eligible_years, source_gen, source_sha)
    years = eligible_years if requested_years == "all" else requested_years
    year_field = {"filing_year": years[0]} if len(years) == 1 else {"filing_years": list(years)}
    selection = {
        **year_field,
        "periods": selected_periods,
        "cutoff": cutoff or datetime.now(UTC).isoformat(),
        "registrant_ids": [],
        "source_table_generation": source_gen,
        "source_table_sha256": source_sha,
    }
    build_dir = output_dir / "build"
    artifact, evidence, summary = _build_with_root(selection, source_file, build_dir, artifact_root)
    result = {
        "status": "built",
        "generation": artifact.pin.artifact_digest,
        "evidence": str(evidence),
        "population": summary,
        "source_table_generation": source_gen,
        "source_table_sha256": source_sha,
    }
    if publish:
        r2_client = client if client is not None else r2.get_r2_client()
        target_bucket = bucket or os.getenv("R2_BUCKET_NAME", "spicy-regs")
        fresh_index = load_index_fn(base_url)
        fresh_families = fresh_index.get("families", {})
        fresh_filings = fresh_families.get("lobbying-filings")
        if (not fresh_filings or fresh_filings.get("artifactDigest") != source_gen
                or fresh_filings.get("tables", {}).get(FILINGS) != table_meta):
            raise publication.PublicationError(
                "Live lobbying-filings advanced mid-build; refusing to publish stale quarterly profiles"
            )
        if fresh_families.get(FAMILY) != index.get("families", {}).get(FAMILY):
            raise publication.PublicationError(
                "Live lobbying-quarterly-profiles changed mid-build; refusing to overwrite concurrent publish"
            )
        publish_generation_fn(
            build_dir / "generation",
            client=r2_client,
            bucket=target_bucket,
            prior_index=index,
            evidence_directories=(evidence,),
        )
        result["status"] = "published"
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--selection", type=Path)
    parser.add_argument("--source", type=Path, help="The pinned native lobbying_filings.parquet file or lobbying_filings directory")
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--refresh-published", action="store_true", help="Refresh from live published lobbying-filings")
    parser.add_argument("--public-url", default=os.getenv("R2_PUBLIC_URL", r2.VERIFIED_PUBLIC_URL))
    parser.add_argument(
        "--filing-year",
        default=str(DEFAULT_FILING_YEAR),
        help="Single year (2025), comma list (2025,2026), inclusive range (2025-2026), or 'all' (2008+)",
    )
    parser.add_argument("--cutoff", default=None)
    parser.add_argument("--publish", action="store_true", help="Publish built generation to R2 with fresh index CAS")
    args = parser.parse_args(argv)
    if args.refresh_published:
        result = refresh_published(
            args.output_dir,
            public_url=args.public_url,
            filing_year=args.filing_year,
            cutoff=args.cutoff,
            publish=args.publish,
        )
        print(json.dumps(result))
        return
    if args.selection is None or args.source is None:
        parser.error("--selection and --source are required unless --refresh-published is set")
    artifact, evidence, summary = build(json.loads(args.selection.read_text()), args.source, args.output_dir)
    print(json.dumps({"generation": artifact.pin.artifact_digest, "evidence": str(evidence), "population": summary}))


if __name__ == "__main__":
    main()
