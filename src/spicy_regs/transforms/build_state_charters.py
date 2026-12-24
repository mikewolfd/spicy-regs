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
from collections.abc import Iterable, Mapping
from datetime import date
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa

from spicy_regs.parquet_rows import write_rows

CHARTERS_TABLE = "state_business_charters"
MANAGERS_TABLE = "state_corporate_managers"
STOPLIST_TABLE = "state_statutory_agent_stoplist"

FANOUT_THRESHOLD = 20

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

# Deterministic seed commercial registered agents & commercial mail-drop building keys
# (mirrored 1:1 with spicyentities.statutory_agent_stoplist for zero cross-repo runtime coupling).
SEED_STATUTORY_AGENT_NAMES: frozenset[str] = frozenset(
    {
        "CT CORPORATION SYSTEM",
        "C T CORPORATION",
        "CT CORP",
        "CORPORATION SERVICE COMPANY",
        "CSC LAWYERS INCORPORATING",
        "CSC GLOBAL",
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


def _compute_stoplist_rows_duckdb(
    charter_rows: list[dict[str, Any]],
    *,
    fanout_threshold: int = FANOUT_THRESHOLD,
) -> tuple[list[dict[str, Any]], frozenset[str], frozenset[str]]:
    """Run the DuckDB ``COUNT(DISTINCT state_charter_id) > 20`` brake and merge with deterministic seeds."""
    con = _open_duckdb()
    name_counts: dict[str, tuple[int, list[str]]] = {}
    addr_counts: dict[str, tuple[int, list[str], bool]] = {}
    try:
        name_items: list[tuple[str, str, str]] = []
        addr_items: list[tuple[str, str, str, bool]] = []
        for row in charter_rows:
            cid = row["state_charter_id"]
            jur = row["jurisdiction"]
            aname = row.get("registered_agent_name_raw") or row.get("registered_agent_name_norm")
            if aname:
                stripped_key = _norm_agent(aname, strip_suffixes=True)
                if stripped_key:
                    name_items.append((cid, jur, stripped_key))
            seen_addrs: set[str] = set()
            for col in ("registered_agent_address_norm", "principal_address_norm", "mailing_address_norm"):
                aval = row.get(col)
                if aval and aval not in seen_addrs:
                    seen_addrs.add(aval)
                    addr_items.append((cid, jur, str(aval).upper(), _is_mail_drop(aval)))

        if name_items:
            con.register(
                "t_names",
                pa.table(
                    {
                        "cid": pa.array([r[0] for r in name_items], type=pa.string()),
                        "jur": pa.array([r[1] for r in name_items], type=pa.string()),
                        "k": pa.array([r[2] for r in name_items], type=pa.string()),
                    }
                ),
            )
            for k, cnt, jurs in con.execute(
                "SELECT k, COUNT(DISTINCT cid), LIST(DISTINCT jur ORDER BY jur) FROM t_names GROUP BY k"
            ).fetchall():
                name_counts[str(k)] = (int(cnt), [str(j) for j in (jurs or ())])

        if addr_items:
            con.register(
                "t_addrs",
                pa.table(
                    {
                        "cid": pa.array([r[0] for r in addr_items], type=pa.string()),
                        "jur": pa.array([r[1] for r in addr_items], type=pa.string()),
                        "k": pa.array([r[2] for r in addr_items], type=pa.string()),
                        "is_drop": pa.array([r[3] for r in addr_items], type=pa.bool_()),
                    }
                ),
            )
            for k, cnt, jurs, any_drop in con.execute(
                "SELECT k, COUNT(DISTINCT cid), LIST(DISTINCT jur ORDER BY jur), BOOL_OR(is_drop) FROM t_addrs GROUP BY k"
            ).fetchall():
                addr_counts[str(k)] = (int(cnt), [str(j) for j in (jurs or ())], bool(any_drop))
    finally:
        con.close()

    entries: dict[tuple[str, str], dict[str, Any]] = {}
    flagged_names: set[str] = set()
    flagged_addrs: set[str] = set()

    for seed in sorted(SEED_STATUTORY_AGENT_NAMES):
        nk = _norm_agent(seed, strip_suffixes=True)
        entries[("agent_name", nk)] = {
            "entry_kind": "agent_name",
            "normalized_key": nk,
            "distinct_charter_count": 0,
            "jurisdictions": "[]",
            "source_basis": "seed_known_ra",
        }
        flagged_names.add(nk)
    for seed_addr in sorted(SEED_STATUTORY_AGENT_ADDRESSES):
        entries[("address", seed_addr)] = {
            "entry_kind": "address",
            "normalized_key": seed_addr,
            "distinct_charter_count": 0,
            "jurisdictions": "[]",
            "source_basis": "seed_known_ra",
        }
        flagged_addrs.add(seed_addr)

    for nk, (cnt, jurs) in name_counts.items():
        is_seed = _matches_seed_name(nk)
        is_dyn = cnt > fanout_threshold
        if not (is_seed or is_dyn):
            continue
        basis = "both" if (is_seed and is_dyn) else ("dynamic_fanout_gt_20" if is_dyn else "seed_known_ra")
        entries[("agent_name", nk)] = {
            "entry_kind": "agent_name",
            "normalized_key": nk,
            "distinct_charter_count": cnt,
            "jurisdictions": _json_str(jurs),
            "source_basis": basis,
        }
        flagged_names.add(nk)

    for ak, (cnt, jurs, is_drop) in addr_counts.items():
        is_seed = ak in SEED_STATUTORY_AGENT_ADDRESSES
        is_dyn = cnt > fanout_threshold
        if not (is_seed or is_dyn or is_drop):
            continue
        if is_seed and is_dyn:
            basis = "both"
        elif is_dyn:
            basis = "dynamic_fanout_gt_20"
        elif is_drop:
            basis = "mail_drop_pobox"
        else:
            basis = "seed_known_ra"
        entries[("address", ak)] = {
            "entry_kind": "address",
            "normalized_key": ak,
            "distinct_charter_count": cnt,
            "jurisdictions": _json_str(jurs),
            "source_basis": basis,
        }
        flagged_addrs.add(ak)

    rows = [entries[k] for k in sorted(entries)]
    return rows, frozenset(flagged_names), frozenset(flagged_addrs)


def build_state_charters(
    charter_records: Iterable[Mapping[str, Any]],
    manager_records: Iterable[Mapping[str, Any]],
    output_dir: Path,
    *,
    fanout_threshold: int = FANOUT_THRESHOLD,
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

        norm_name = str(rec.get("normalized_name") or normalize_legal_name(legal_name))
        agent_name_raw = rec.get("registered_agent_name_raw")
        # Always recompute registered_agent_name_norm from raw when available so upstream drift never defeats stoplist matching!
        raw_or_norm_agent = (
            agent_name_raw
            if (isinstance(agent_name_raw, str) and agent_name_raw.strip())
            else rec.get("registered_agent_name_norm")
        )
        agent_name_norm = _norm_agent(raw_or_norm_agent) if raw_or_norm_agent else None
        agent_addr_norm = rec.get("registered_agent_address_norm")
        if isinstance(agent_addr_norm, str):
            agent_addr_norm = agent_addr_norm.strip().upper() or None

        principal_addr_norm = rec.get("principal_address_norm")
        if isinstance(principal_addr_norm, str):
            principal_addr_norm = principal_addr_norm.strip().upper() or None

        mailing_addr_norm = rec.get("mailing_address_norm")
        if isinstance(mailing_addr_norm, str):
            mailing_addr_norm = mailing_addr_norm.strip().upper() or None

        locator = rec.get("source_locator_json")
        if locator is None:
            locator = _json_str(rec.get("source_locator") or {})

        validated_charters.append(
            {
                "state_charter_id": cid,
                "jurisdiction": jur,
                "charter_number_raw": raw_num,
                "legal_name": legal_name,
                "normalized_name": norm_name,
                "entity_type_raw": rec.get("entity_type_raw"),
                "domestic_or_foreign": str(rec.get("domestic_or_foreign") or "unknown"),
                "formation_jurisdiction": rec.get("formation_jurisdiction"),
                "status_raw": status_raw if (status_raw is None or str(status_raw).strip()) else None,
                "status_norm": status_norm,
                "formation_date": _coerce_date(rec.get("formation_date")),
                "dissolution_date": _coerce_date(rec.get("dissolution_date")),
                "principal_address_norm": principal_addr_norm,
                "principal_zip5": rec.get("principal_zip5"),
                "mailing_address_norm": mailing_addr_norm,
                "registered_agent_name_raw": agent_name_raw,
                "registered_agent_name_norm": agent_name_norm,
                "registered_agent_address_norm": agent_addr_norm,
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
        anorm = row["registered_agent_name_norm"]
        astripped = _norm_agent(anorm, strip_suffixes=True) if anorm else ""
        row["is_statutory_agent_name"] = bool(
            anorm and (_matches_seed_name(anorm) or anorm in flagged_names or astripped in flagged_names)
        )
        aaddr = row["registered_agent_address_norm"]
        paddr = row["principal_address_norm"]
        row["is_statutory_agent_address"] = bool(
            (aaddr and (aaddr in flagged_addrs or _is_mail_drop(aaddr)))
            or (paddr and (paddr in flagged_addrs or _is_mail_drop(paddr)))
        )

    # Strict corporate-only manager filter: strip natural persons AND statutory agents at transform boundary!
    validated_managers: list[dict[str, Any]] = []
    seen_mgr_keys: set[tuple[str, str, str]] = set()
    for mrec in manager_records:
        cid = mrec.get("charter_id")
        mname = str(mrec.get("manager_name_raw") or "").strip()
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
        mrole = str(mrec.get("manager_role_raw") or "MANAGER").strip()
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

    out_dir = Path(output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    # Partition state_business_charters by jurisdiction: state_business_charters/jurisdiction=US-CT/part-000000.parquet
    charters_dir = out_dir / CHARTERS_TABLE
    charters_dir.mkdir(parents=True, exist_ok=True)
    by_jur: dict[str, list[dict[str, Any]]] = {}
    for row in validated_charters:
        by_jur.setdefault(row["jurisdiction"], []).append(row)
    if not by_jur:
        # Empty table still writes a valid placeholder partition directory only if callers pass non-empty rows;
        # fail closed on zero charters so generations never silently empty out.
        raise ValueError("Cannot build state_business_charters with zero validated charter rows")
    for jur in sorted(by_jur):
        part_dir = charters_dir / f"jurisdiction={jur}"
        part_dir.mkdir(parents=True, exist_ok=True)
        write_rows(
            sorted(by_jur[jur], key=lambda r: r["state_charter_id"]),
            part_dir / "part-000000.parquet",
            CHARTERS_SCHEMA,
        )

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
