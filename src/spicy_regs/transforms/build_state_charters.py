"""Build deterministic Parquet tables for U.S. State Business Charters, Corporate Managers, and Statutory-Agent Stoplist.

Emits three tables for family ``state-charters``:
1. ``state_business_charters`` (partitioned by ``jurisdiction``: ``jurisdiction=US-CT/part-000000.parquet``)
2. ``state_corporate_managers`` (strictly corporate managers; ALL natural-person LLC members/officers/organizers stripped!)
3. ``state_statutory_agent_stoplist`` (deterministic seed commercial RAs + mail-drops + dynamic ``>20`` high-fanout brake)

Hard invariants:
- ``charter_number_raw`` and ``state_charter_id`` are ALWAYS written as ``pa.string()`` (never integer/float!),
  preserving leading zeros and failing closed on ``*.0`` float coercion artifacts.
- Blank publisher status stays ``"unknown"`` (never coerced to ``"active"`` or ``"dissolved"``).
- Dynamic high-fanout brake (``FANOUT_THRESHOLD = 20``) runs in DuckDB over the normalized state-charter
  corpus and back-annotates ``is_statutory_agent_name`` and ``is_statutory_agent_address`` on every row.
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterable, Iterator, Mapping
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

import duckdb
import pyarrow as pa

from spicy_regs.parquet_rows import stage_partition, write_rows
from spicy_regs.sources.publication import TARGET_PARTITION_SHARD_MAX_BYTES
from spicy_regs.transforms.public_contacts import redact_consumer_emails

CHARTERS_TABLE = "state_business_charters"
MANAGERS_TABLE = "state_corporate_managers"
STOPLIST_TABLE = "state_statutory_agent_stoplist"

FANOUT_THRESHOLD = 20
MIN_ADDRESS_CHARTERS = 10
_UNIT_MARKER = re.compile(r"\b(?:APT|APARTMENT|UNIT|CONDO(?:MINIUM)?|TRAILER|TRLR|LOT|PENTHOUSE)(?:\b|(?=\d))", re.I)

# A bare unit number is ambiguous. Keep labeled suites, mail drops and
# recurring commercial offices. Explicit residential markers always win.
_NUMBERED_UNIT = re.compile(r"#\s*+[A-Z0-9]", re.I)
_OFFICE_NUMBER = re.compile(r"\b(?:SUITES?|STE|OFFICE|OFC|ROOM|RM|FLOOR|FLR?|DEPT|BUILDING|BLDG|PMB|BOX)\.?\s*+#", re.I)


def _private_unit(address: str, offices: set[str]) -> bool:
    if _UNIT_MARKER.search(address):
        return True
    if "#" not in address or address in offices:
        return False
    return bool(_NUMBERED_UNIT.search(_OFFICE_NUMBER.sub("", address)))


CHARTERS_SCHEMA = pa.schema(
    [
        ("state_charter_id", pa.string()),
        ("jurisdiction", pa.string()),
        ("charter_number_raw", pa.string()),
        ("legal_name", pa.string()),
        ("normalized_name", pa.string()),
        ("entity_type_raw", pa.string()),
        ("domestic_or_foreign", pa.string()),
        ("formation_jurisdiction", pa.string()),
        ("status_raw", pa.string()),
        ("status_norm", pa.string()),
        ("formation_date", pa.date32()),
        ("dissolution_date", pa.date32()),
        ("principal_address_norm", pa.string()),
        ("principal_zip5", pa.string()),
        ("mailing_address_norm", pa.string()),
        ("registered_agent_name_raw", pa.string()),
        ("registered_agent_name_norm", pa.string()),
        ("registered_agent_address_norm", pa.string()),
        ("is_statutory_agent_name", pa.bool_()),
        ("is_statutory_agent_address", pa.bool_()),
        ("release_date", pa.date32()),
        ("source_locator_json", pa.string()),
    ]
)

MANAGERS_SCHEMA = pa.schema(
    [
        ("charter_id", pa.string()),
        ("manager_name_raw", pa.string()),
        ("manager_name_norm", pa.string()),
        ("manager_role_raw", pa.string()),
        ("manager_charter_id_optional", pa.string()),
        ("source_locator_json", pa.string()),
    ]
)

STOPLIST_SCHEMA = pa.schema(
    [
        ("entry_kind", pa.string()),
        ("normalized_key", pa.string()),
        ("distinct_charter_count", pa.int64()),
        ("jurisdictions", pa.string()),
        ("source_basis", pa.string()),
    ]
)

SCHEMAS = {
    CHARTERS_TABLE: CHARTERS_SCHEMA,
    MANAGERS_TABLE: MANAGERS_SCHEMA,
    STOPLIST_TABLE: STOPLIST_SCHEMA,
}

# Known commercial agents and buildings. Public address counts still need the minimum above.
SEED_STATUTORY_AGENT_NAMES: frozenset[str] = frozenset(
    {
        "CT CORPORATION SYSTEM",
        "C T CORPORATION",
        "CT CORP",
        "CORPORATION SERVICE COMPANY",
        "CSC LAWYERS INCORPORATING",
        "CSC GLOBAL",
        "CSC",
        "REGISTERED AGENTS INC",
        "A REGISTERED AGENT",
        "NORTHWEST REGISTERED AGENT",
        "INCORP SERVICES",
        "COGENCY GLOBAL",
        "COGENCY",
        "HARVARD BUSINESS SERVICES",
        "LEGALZOOM",
        "UNITED AGENT GROUP",
        "NATIONAL REGISTERED AGENTS",
        "NRAI",
        "PRENTICE HALL CORPORATION SYSTEM",
        "PARACORP",
        "PARASEC",
        "CAPITOL CORPORATE SERVICES",
        "AGENTS AND CORPORATIONS",
        "BUSINESS FILINGS INCORPORATED",
        "CORPORATE CREATIONS",
        "WOLTERS KLUWER",
        "VCORP SERVICES",
        "ROCKET LAWYER",
        "ZENBUSINESS",
        "INCFILE",
        "BIZEE",
        "REPUBLIC REGISTERED AGENT",
        "DELAWARE REGISTRY",
        "DELAWARE INCORPORATORS",
        "USA CORPORATE SERVICES",
        "AMERICAN INCORPORATORS",
        "RESIDENT AGENTS INC",
        "UNIVERSAL REGISTERED AGENTS",
        "GKL CORPORATE SEARCH",
        "UNITED CORPORATE SERVICES",
        "CORP2000",
        "REGISTERED AGENT SOLUTIONS",
        "RASI",
        "INTERTRUST",
        "TMF GROUP",
        "TRIDENT CORPORATE SERVICES",
        "VANGUARD CORPORATE SERVICES",
        "ANDERSON REGISTERED AGENTS",
        "WYOMING REGISTERED AGENT",
        "SECRETARY OF STATE",
    }
)

SEED_STATUTORY_AGENT_ADDRESSES: frozenset[str] = frozenset(
    {
        "1209 ORANGE ST | WILMINGTON | DE",
        "251 LITTLE FALLS DR | WILMINGTON | DE",
        "160 GREENTREE DR | DOVER | DE",
        "8 THE GREEN | DOVER | DE",
        "1201 N MARKET ST | WILMINGTON | DE",
        "108 W 13TH ST | WILMINGTON | DE",
        "919 N MARKET ST | WILMINGTON | DE",
        "16192 COASTAL HWY | LEWES | DE",
        "850 NEW BURTON RD | DOVER | DE",
        "1000 N WEST ST | WILMINGTON | DE",
        "30 N GOULD ST | SHERIDAN | WY",
        "1309 COFFEEN AVE | SHERIDAN | WY",
        "1712 PIONEER AVE | CHEYENNE | WY",
        "28 LIBERTY ST | NEW YORK | NY",
        "80 STATE ST | ALBANY | NY",
        "99 WASHINGTON AVE | ALBANY | NY",
        "1999 BRYAN ST | DALLAS | TX",
        "211 E 7TH ST | AUSTIN | TX",
        "1201 HAYS ST | TALLAHASSEE | FL",
        "1200 S PINE ISLAND RD | PLANTATION | FL",
        "67 BURNSIDE AVE | EAST HARTFORD | CT",
        "225 ASYLUM ST | HARTFORD | CT",
        "330 N BRAND BLVD | GLENDALE | CA",
        "2710 GATEWAY OAKS DR | SACRAMENTO | CA",
        "780 COMMERCIAL ST SE | SALEM | OR",
        "7700 E ARAPAHOE RD | CENTENNIAL | CO",
        "1900 W LITTLETON BLVD | LITTLETON | CO",
    }
)

_LEGAL_SUFFIX_TOKENS: frozenset[str] = frozenset(
    {
        "INC",
        "INCORPORATED",
        "LLC",
        "PLLC",
        "LLP",
        "LP",
        "CORP",
        "CORPORATION",
        "CO",
        "COMPANY",
        "LTD",
        "LIMITED",
        "PC",
        "PA",
        "SC",
        "PLC",
        "NA",
    }
)
_PO_BOX_OR_MAILDROP_RE = re.compile(
    r"(?:^|\b)(?:P\.?\s*O\.?\s*BOX|PO\s*BOX|POST\s+OFFICE\s+BOX|P\.?\s*O\.?\s*B\.?\s+\d|"
    r"PMB\b|PRIVATE\s+MAIL\s*BOX|CMRA\b|COMMERCIAL\s+MAIL\s+RECEIVING|"
    r"LOCK\s*BOX|DRAWER\s+#?[A-Z0-9]|MAIL\s*STOP\s+#?[A-Z0-9]|"
    r"PSC\s+\d+|APO\b|FPO\b|DPO\b|GENERAL\s+DELIVERY)(?:\b|$)|"
    r"^\s*BOX\s+#?[0-9][A-Z0-9-]*\b",
    re.IGNORECASE,
)
_EMBEDDED_PO_BOX_RE = re.compile(
    r"(?:^|\b)(?:P\.?\s*O\.?\s*BOX|PO\s*BOX|BOX[\s.#-]*[0-9]|PMB[\s.#-]*[A-Z0-9]|CMRA\b)",
    re.IGNORECASE,
)
_WS_RE = re.compile(r"\s+")


def _json_str(value: Any) -> str:
    return json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _norm_agent(raw: str | None, *, strip_suffixes: bool = False) -> str:
    if not raw:
        return ""
    collapsed = re.sub(r"\b(?:[A-Za-z]\.){2,}", lambda m: m.group(0).replace(".", ""), str(raw).upper())
    norm = _WS_RE.sub(" ", re.sub(r"[^A-Z0-9 ]+", " ", collapsed)).strip()
    if not strip_suffixes or not norm:
        return norm
    tokens = norm.split()
    while len(tokens) > 1 and tokens[-1] in _LEGAL_SUFFIX_TOKENS:
        tokens.pop()
    return " ".join(tokens)


def _seed_name_matchers() -> tuple[frozenset[str], tuple[re.Pattern[str], ...]]:
    exact: set[str] = set()
    pats: list[re.Pattern[str]] = []
    for seed in sorted(SEED_STATUTORY_AGENT_NAMES):
        full = _norm_agent(seed, strip_suffixes=False)
        stripped = _norm_agent(seed, strip_suffixes=True)
        for form in (full, stripped):
            if form:
                exact.add(form)
        if stripped and (len(stripped.split()) >= 2 or len(stripped) >= 6):
            pats.append(re.compile(rf"(?:^|\b){re.escape(stripped)}(?:\b|$)"))
    return frozenset(exact), tuple(pats)


_SEED_EXACT, _SEED_PATS = _seed_name_matchers()


def _matches_seed_name(norm_name: str | None) -> bool:
    if not norm_name:
        return False
    full = _norm_agent(norm_name, strip_suffixes=False)
    stripped = _norm_agent(norm_name, strip_suffixes=True)
    if full in _SEED_EXACT or stripped in _SEED_EXACT:
        return True
    return any(p.search(full) or p.search(stripped) for p in _SEED_PATS)


def _is_mail_drop(addr_norm: str | None) -> bool:
    return bool(addr_norm and (_PO_BOX_OR_MAILDROP_RE.search(addr_norm) or _EMBEDDED_PO_BOX_RE.search(addr_norm)))


def _coerce_date(value: Any) -> date | None:
    if value is None:
        return None
    if isinstance(value, date):
        return value
    text = str(value).strip()
    if not text:
        return None
    return date.fromisoformat(text[:10])


def _open_duckdb() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(":memory:")
    con.execute("SET memory_limit = '2GB'")
    con.execute("SET threads = 3")
    con.execute("SET preserve_insertion_order = false")
    con.execute("SET TimeZone = 'UTC'")
    return con


def _address(value: str | None) -> str | None:
    if not value:
        return None
    return redact_consumer_emails(value).strip().upper() or None


def _compute_stoplist_rows_duckdb(
    charter_rows: list[dict[str, Any]],
    *,
    fanout_threshold: int = FANOUT_THRESHOLD,
) -> tuple[list[dict[str, Any]], set[str], set[str]]:
    """Count only commercial candidates. Never release a one-off seed address or mail drop."""
    entries: dict[tuple[str, str], dict[str, Any]] = {}
    flagged_names: set[str] = set()
    flagged_addrs: set[str] = set()

    def add(kind: str, key: str, count: int, jurisdictions: list[str], basis: str) -> None:
        entries[kind, key] = {
            "entry_kind": kind,
            "normalized_key": key,
            "distinct_charter_count": count,
            "jurisdictions": _json_str(jurisdictions),
            "source_basis": basis,
        }

    for seed in SEED_STATUTORY_AGENT_NAMES:
        key = _norm_agent(seed, strip_suffixes=True)
        flagged_names.add(key)
        add("agent_name", key, 0, [], "seed_known_ra")

    with _open_duckdb() as con:
        # Charter IDs are unique on entry. Count each candidate at most once per charter.
        def counts(
            items: Iterable[tuple[str, str]], minimum: int
        ) -> Iterator[tuple[str, int, list[str]]]:
            keys, jurisdictions = [], []
            for key, jur in items:
                keys.append(key)
                jurisdictions.append(jur)
            con.register("candidates", pa.table({
                "k": pa.array(keys, type=pa.string()),
                "jur": pa.array(jurisdictions, type=pa.string()),
            }))
            del keys, jurisdictions
            result = con.execute(
                "SELECT k, count(*), list(DISTINCT jur ORDER BY jur) FROM candidates GROUP BY k HAVING count(*) >= ?",
                [minimum],
            )
            while batch := result.fetchmany(8192):
                yield from batch
            con.unregister("candidates")

        names = ((r["_agent_key"], r["jurisdiction"]) for r in charter_rows if r["_agent_key"])
        for key, count, jurs in counts(names, 1):
            seed = key.removesuffix(" COM") in _SEED_EXACT
            dynamic = count > fanout_threshold
            if seed or dynamic:
                flagged_names.add(key)
                basis = "both" if seed and dynamic else "seed_known_ra" if seed else "dynamic_fanout_gt_20"
                add("agent_name", key, count, jurs, basis)

        def addresses() -> Iterator[tuple[str, str]]:
            for row in charter_rows:
                agent = row["registered_agent_address_norm"]
                for addr in {agent, row["principal_address_norm"], row["mailing_address_norm"]}:
                    if not addr or _UNIT_MARKER.search(addr) or "[REDACTED]" in addr:
                        continue
                    commercial_office = addr == agent and row["_agent_key"] in flagged_names
                    if commercial_office or addr in SEED_STATUTORY_AGENT_ADDRESSES or _is_mail_drop(addr):
                        yield addr, row["jurisdiction"]

        for key, count, jurs in counts(addresses(), MIN_ADDRESS_CHARTERS):
            seed = key in SEED_STATUTORY_AGENT_ADDRESSES
            if count > fanout_threshold:
                basis = "both" if seed else "dynamic_fanout_gt_20"
            elif seed:
                basis = "seed_known_ra"
            elif _is_mail_drop(key):
                basis = "mail_drop_pobox"
            else:
                basis = "recurring_agent_office"
            flagged_addrs.add(key)
            add("address", key, count, jurs, basis)

    return [entries[k] for k in sorted(entries)], flagged_names, flagged_addrs


def build_state_charters(
    charter_records: Iterable[Mapping[str, Any]],
    manager_records: Iterable[Mapping[str, Any]],
    output_dir: Path,
    *,
    fanout_threshold: int = FANOUT_THRESHOLD,
    max_shard_bytes: int = TARGET_PARTITION_SHARD_MAX_BYTES,
) -> tuple[Path, Path, Path]:
    """Build partitioned ``state_business_charters/``, ``state_corporate_managers.parquet``, and ``state_statutory_agent_stoplist.parquet``."""
    from spicy_docs.sources.state_charters import (
        FLOAT_COERCED_ID_RE,
        STATE_CHARTER_ID_RE,
        VALID_STATUS_NORMS,
        is_corporate_manager_name,
        normalize_legal_name,
    )

    validated_charters: list[dict[str, Any]] = []
    seen_ids: set[str] = set()

    for rec in charter_records:
        cid = rec.get("state_charter_id")
        raw_num = rec.get("charter_number_raw")
        jur = rec.get("jurisdiction")
        if not isinstance(cid, str) or not STATE_CHARTER_ID_RE.fullmatch(cid):
            raise ValueError(f"Invalid state_charter_id (must be leading-zero-preserving TEXT): {cid!r}")
        if not isinstance(raw_num, str) or not raw_num or FLOAT_COERCED_ID_RE.fullmatch(raw_num):
            raise ValueError(f"Invalid or float-coerced charter_number_raw: {raw_num!r}")
        if not isinstance(jur, str) or not cid.startswith(f"{jur}|"):
            raise ValueError(f"jurisdiction {jur!r} does not match state_charter_id {cid!r}")
        if cid in seen_ids:
            raise ValueError(f"Duplicate state_charter_id: {cid!r}")
        seen_ids.add(cid)

        status_raw = rec.get("status_raw")
        status_norm = str(rec.get("status_norm") or ("unknown" if not status_raw else "unknown"))
        if status_norm not in VALID_STATUS_NORMS:
            raise ValueError(f"Invalid status_norm {status_norm!r} on {cid}")
        if (status_raw is None or str(status_raw).strip() == "") and status_norm != "unknown":
            raise ValueError(f"Blank status_raw on {cid} MUST preserve status_norm='unknown', got {status_norm!r}")

        legal_name = str(rec.get("legal_name") or "").strip()
        if not legal_name:
            raise ValueError(f"Missing legal_name on {cid}")

        clean_name = redact_consumer_emails(legal_name)
        supplied_norm = rec.get("normalized_name") if clean_name == legal_name else None
        norm_name = redact_consumer_emails(str(supplied_norm or normalize_legal_name(clean_name)))
        raw = str(rec.get("registered_agent_name_raw") or "").strip()
        agent_name_raw = redact_consumer_emails(raw, "").strip() or None
        # Do not fall back to a stale normalized value when the raw name was an email.
        agent_name = agent_name_raw if raw else redact_consumer_emails(rec.get("registered_agent_name_norm") or "", "")
        agent_name_norm = _norm_agent(agent_name) or None
        # Shared personal names and loose substring matches do not establish a commercial agent.
        agent_key = _norm_agent(agent_name, strip_suffixes=True)
        if agent_key and agent_key.removesuffix(" COM") not in _SEED_EXACT and not is_corporate_manager_name(agent_name):
            agent_key = ""

        locator = rec.get("source_locator_json")
        if locator is None:
            locator = _json_str(rec.get("source_locator") or {})

        validated_charters.append(
            {
                "state_charter_id": cid,
                "jurisdiction": jur,
                "charter_number_raw": raw_num,
                "legal_name": clean_name,
                "normalized_name": norm_name,
                "entity_type_raw": rec.get("entity_type_raw"),
                "domestic_or_foreign": str(rec.get("domestic_or_foreign") or "unknown"),
                "formation_jurisdiction": rec.get("formation_jurisdiction"),
                "status_raw": status_raw if (status_raw is None or str(status_raw).strip()) else None,
                "status_norm": status_norm,
                "formation_date": _coerce_date(rec.get("formation_date")),
                "dissolution_date": _coerce_date(rec.get("dissolution_date")),
                "principal_address_norm": _address(rec.get("principal_address_norm")),
                "principal_zip5": rec.get("principal_zip5"),
                "mailing_address_norm": _address(rec.get("mailing_address_norm")),
                "_agent_key": agent_key,
                "registered_agent_name_raw": agent_name_raw,
                "registered_agent_name_norm": agent_name_norm,
                "registered_agent_address_norm": _address(rec.get("registered_agent_address_norm")),
                "is_statutory_agent_name": False,
                "is_statutory_agent_address": False,
                "release_date": _coerce_date(rec.get("release_date")) or date.today(),
                "source_locator_json": str(locator),
            }
        )

    # Compute dynamic >20 high-fanout stoplist in DuckDB and annotate charters deterministically.
    stoplist_rows, flagged_names, flagged_addrs = _compute_stoplist_rows_duckdb(
        validated_charters, fanout_threshold=fanout_threshold
    )
    for row in validated_charters:
        commercial = row.pop("_agent_key") in flagged_names
        agent = row["registered_agent_address_norm"]
        principal = row["principal_address_norm"]
        # Keep the known commercial building signal even for a small state canary.
        known = agent in flagged_addrs or agent in SEED_STATUTORY_AGENT_ADDRESSES
        row["is_statutory_agent_name"] = commercial
        row["is_statutory_agent_address"] = (
            known or principal in flagged_addrs or principal in SEED_STATUTORY_AGENT_ADDRESSES
            or _is_mail_drop(agent) or _is_mail_drop(principal)
        )
        if not commercial:
            row["registered_agent_name_raw"] = row["registered_agent_name_norm"] = None
        if not (commercial and known):
            row["registered_agent_address_norm"] = None
        for col in ("principal_address_norm", "mailing_address_norm"):
            address = row[col]
            if address and (
                (address == agent and not row["registered_agent_address_norm"])
                or _private_unit(address, flagged_addrs)
            ):
                row[col] = None

    # Strict corporate-only manager filter: strip natural persons AND statutory agents at transform boundary!
    validated_managers: list[dict[str, Any]] = []
    seen_mgr_keys: set[tuple[str, str, str]] = set()
    for mrec in manager_records:
        cid = mrec.get("charter_id")
        mname = redact_consumer_emails(str(mrec.get("manager_name_raw") or ""), "").strip()
        if not isinstance(cid, str) or not STATE_CHARTER_ID_RE.fullmatch(cid):
            raise ValueError(f"Invalid manager charter_id: {cid!r}")
        if not mname or not is_corporate_manager_name(mname):
            # Defense-in-depth natural-person wall: NEVER emit natural persons into state_corporate_managers!
            continue
        mnorm = _norm_agent(mname)
        mstripped = _norm_agent(mname, strip_suffixes=True)
        if _matches_seed_name(mnorm) or mnorm in flagged_names or mstripped in flagged_names:
            # Statutory registered agents are never corporate managers!
            continue
        mrole = redact_consumer_emails(str(mrec.get("manager_role_raw") or "MANAGER")).strip()
        mcid = mrec.get("manager_charter_id_optional")
        if mcid is not None:
            if not isinstance(mcid, str) or not STATE_CHARTER_ID_RE.fullmatch(mcid):
                raise ValueError(f"Invalid manager_charter_id_optional: {mcid!r}")
        dedup = (cid, mnorm, mrole.upper())
        if dedup in seen_mgr_keys:
            continue
        seen_mgr_keys.add(dedup)
        mloc = mrec.get("source_locator_json")
        if mloc is None:
            mloc = _json_str(mrec.get("source_locator") or {})
        validated_managers.append(
            {
                "charter_id": cid,
                "manager_name_raw": mname,
                "manager_name_norm": mnorm,
                "manager_role_raw": mrole,
                "manager_charter_id_optional": mcid,
                "source_locator_json": str(mloc),
            }
        )

    by_jur: dict[str, list[dict[str, Any]]] = {}
    for row in validated_charters:
        by_jur.setdefault(row["jurisdiction"], []).append(row)
    if not by_jur:
        raise ValueError("Cannot build state_business_charters with zero validated charter rows")

    # Check every destination before exposing the first jurisdiction of a new build.
    out_dir = Path(output_dir)
    charters_dir = out_dir / CHARTERS_TABLE
    destinations = {jur: charters_dir / f"jurisdiction={jur}" for jur in sorted(by_jur)}
    for part_dir in destinations.values():
        if part_dir.exists() or part_dir.is_symlink():
            raise FileExistsError(f"Charter partition {part_dir.name} already exists. Use a fresh output directory.")

    charters_dir.mkdir(parents=True, exist_ok=True)
    for jur, part_dir in destinations.items():
        with TemporaryDirectory(dir=charters_dir) as scratch:
            staged = Path(scratch) / "parts"
            source = write_rows(
                sorted(by_jur[jur], key=lambda r: r["state_charter_id"]),
                Path(scratch) / "rows.parquet",
                CHARTERS_SCHEMA,
            )
            stage_partition(source, staged, max_shard_bytes=max_shard_bytes)
            staged.rename(part_dir)

    managers_path = write_rows(
        sorted(validated_managers, key=lambda r: (r["charter_id"], r["manager_name_norm"], r["manager_role_raw"])),
        out_dir / f"{MANAGERS_TABLE}.parquet",
        MANAGERS_SCHEMA,
    )
    stoplist_path = write_rows(
        stoplist_rows,
        out_dir / f"{STOPLIST_TABLE}.parquet",
        STOPLIST_SCHEMA,
    )
    return charters_dir, managers_path, stoplist_path
