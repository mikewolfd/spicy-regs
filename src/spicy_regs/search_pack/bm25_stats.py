"""``FSBM0003`` additive global BM25 corpus statistics and Lean 4 T4 validation guard.

Enforces the ``lean4_distributed_search`` T4 invariant: distributed BM25 shards MUST aggregate
exact integer ``doc_count``, ``total_doc_len``, and per-term document frequency (``df``) into
global corpus statistics (``FSBM0003``) before scoring. Uncalibrated local-``avgdl`` / local-IDF
resharding (``FSHI0001``) is rejected fail-closed so cross-shard rank inversions cannot ship.
"""

from __future__ import annotations

import hashlib
import json
import math
import re
import unicodedata
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

BM25_FORMAT_MAGIC = "FSBM0003"
FORBIDDEN_BM25_FORMATS: frozenset[str] = frozenset({"FSHI0001"})
LEAN4_T4_RULE = "lean4_distributed_search.T4:global_additive_avgdl_and_df"

_WORD_RE = re.compile(r"[^\W_]+", re.UNICODE)


def tokenize_text(text: str) -> list[str]:
    """Deterministic NFKD-folded lowercase word tokenizer shared across shards."""
    if not text:
        return []
    folded = "".join(ch for ch in unicodedata.normalize("NFKD", text) if not unicodedata.combining(ch))
    return _WORD_RE.findall(folded.lower())


def _require_non_negative_int(value: Any, *, field_name: str) -> int:
    if type(value) is not int or value < 0:
        raise ValueError(f"{field_name} must be a non-negative integer, got {value!r}")
    return value


def _validate_format_magic(fmt: Any, *, context: str) -> str:
    if fmt in FORBIDDEN_BM25_FORMATS:
        raise ValueError(
            f"LEAN4-T4-LOCAL-BM25-FORBIDDEN: {context} uses forbidden uncalibrated format {fmt!r}; "
            f"use additive global statistics ({BM25_FORMAT_MAGIC}) instead."
        )
    if fmt != BM25_FORMAT_MAGIC:
        raise ValueError(f"LEAN4-T4-LOCAL-BM25-FORBIDDEN: {context} expected format {BM25_FORMAT_MAGIC!r}, got {fmt!r}")
    return fmt


@dataclass
class ShardBm25Stats:
    """Mutable additive BM25 statistics accumulator for one shard."""

    shard_id: str
    doc_count: int = 0
    total_doc_len: int = 0
    term_df: dict[str, int] = field(default_factory=dict)
    format_magic: str = BM25_FORMAT_MAGIC

    def __post_init__(self) -> None:
        if not isinstance(self.shard_id, str) or not self.shard_id.strip():
            raise ValueError("shard_id must be a non-empty string")
        _validate_format_magic(self.format_magic, context=f"shard {self.shard_id!r}")
        _require_non_negative_int(self.doc_count, field_name="doc_count")
        _require_non_negative_int(self.total_doc_len, field_name="total_doc_len")

    def add_document(self, tokens: Sequence[str]) -> int:
        """Record one document's token length and unique-term document frequencies."""
        dl = len(tokens)
        self.doc_count += 1
        self.total_doc_len += dl
        for term in set(tokens):
            self.term_df[term] = self.term_df.get(term, 0) + 1
        return dl

    @property
    def avgdl(self) -> float:
        return (self.total_doc_len / self.doc_count) if self.doc_count > 0 else 0.0

    def to_dict(self) -> dict[str, Any]:
        self.validate()
        return {
            "format": self.format_magic,
            "scope": "shard_additive_contribution",
            "calibrationRule": LEAN4_T4_RULE,
            "shardId": self.shard_id,
            "docCount": self.doc_count,
            "totalDocLen": self.total_doc_len,
            "termDf": dict(sorted(self.term_df.items())),
        }

    def validate(self) -> None:
        _validate_format_magic(self.format_magic, context=f"shard {self.shard_id!r}")
        _require_non_negative_int(self.doc_count, field_name="doc_count")
        _require_non_negative_int(self.total_doc_len, field_name="total_doc_len")
        if self.doc_count == 0 and self.total_doc_len != 0:
            raise ValueError(f"shard {self.shard_id!r}: doc_count=0 requires total_doc_len=0")
        for term, df in self.term_df.items():
            if not isinstance(term, str) or not term:
                raise ValueError(f"shard {self.shard_id!r}: term_df contains empty or non-string term {term!r}")
            df_val = _require_non_negative_int(df, field_name=f"term_df[{term!r}]")
            if df_val == 0 or df_val > self.doc_count:
                raise ValueError(
                    f"shard {self.shard_id!r}: term_df[{term!r}]={df_val} out of valid range 1..{self.doc_count}"
                )

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> ShardBm25Stats:
        shard_id = payload.get("shardId")
        if not isinstance(shard_id, str) or not shard_id.strip():
            raise ValueError("FSBM0003 shard payload requires non-empty shardId")
        fmt = _validate_format_magic(payload.get("format"), context=f"shard {shard_id!r}")
        raw_df = payload.get("termDf", {})
        if not isinstance(raw_df, Mapping):
            raise ValueError(f"shard {shard_id!r}: termDf must be a mapping")
        stats = cls(
            shard_id=shard_id,
            doc_count=_require_non_negative_int(payload.get("docCount"), field_name="docCount"),
            total_doc_len=_require_non_negative_int(payload.get("totalDocLen"), field_name="totalDocLen"),
            term_df={str(k): _require_non_negative_int(v, field_name=f"termDf[{k!r}]") for k, v in raw_df.items()},
            format_magic=fmt,
        )
        stats.validate()
        return stats


@dataclass(frozen=True)
class GlobalBm25Stats:
    """Merged ``FSBM0003`` global additive corpus statistics across all shards."""

    collection: str
    doc_count: int
    total_doc_len: int
    term_df: dict[str, int]
    shard_ids: tuple[str, ...]
    format_magic: str = BM25_FORMAT_MAGIC

    def __post_init__(self) -> None:
        self.validate()

    @property
    def avgdl(self) -> float:
        return (self.total_doc_len / self.doc_count) if self.doc_count > 0 else 0.0

    def validate(self) -> None:
        _validate_format_magic(self.format_magic, context=f"collection {self.collection!r}")
        _require_non_negative_int(self.doc_count, field_name="doc_count")
        _require_non_negative_int(self.total_doc_len, field_name="total_doc_len")
        if self.doc_count == 0 and self.total_doc_len != 0:
            raise ValueError(f"collection {self.collection!r}: doc_count=0 requires total_doc_len=0")
        if len(set(self.shard_ids)) != len(self.shard_ids):
            raise ValueError(f"collection {self.collection!r}: duplicate shard_ids in global merge: {self.shard_ids!r}")
        for term, df in self.term_df.items():
            if not isinstance(term, str) or not term:
                raise ValueError(f"collection {self.collection!r}: invalid term key {term!r}")
            df_val = _require_non_negative_int(df, field_name=f"term_df[{term!r}]")
            if df_val == 0 or df_val > self.doc_count:
                raise ValueError(
                    f"collection {self.collection!r}: term_df[{term!r}]={df_val} out of range 1..{self.doc_count}"
                )

    def to_dict(self) -> dict[str, Any]:
        return {
            "format": self.format_magic,
            "scope": "global_additive",
            "calibrationRule": LEAN4_T4_RULE,
            "collection": self.collection,
            "shardIds": list(self.shard_ids),
            "docCount": self.doc_count,
            "totalDocLen": self.total_doc_len,
            "avgdl": self.avgdl,
            "uniqueTerms": len(self.term_df),
            "termDf": dict(sorted(self.term_df.items())),
        }

    def canonical_sha256(self) -> str:
        raw = json.dumps(self.to_dict(), sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
        return hashlib.sha256(raw).hexdigest()

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> GlobalBm25Stats:
        validate_bm25_manifest(payload, require_global_scope=True)
        collection = str(payload.get("collection") or "")
        if not collection:
            raise ValueError("FSBM0003 global stats payload requires non-empty collection")
        raw_df = payload.get("termDf", {})
        if not isinstance(raw_df, Mapping):
            raise ValueError("FSBM0003 termDf must be a mapping")
        shard_ids = payload.get("shardIds", [])
        if not isinstance(shard_ids, list) or any(not isinstance(s, str) or not s for s in shard_ids):
            raise ValueError("FSBM0003 shardIds must be a list of non-empty strings")
        return cls(
            collection=collection,
            doc_count=_require_non_negative_int(payload.get("docCount"), field_name="docCount"),
            total_doc_len=_require_non_negative_int(payload.get("totalDocLen"), field_name="totalDocLen"),
            term_df={str(k): _require_non_negative_int(v, field_name=f"termDf[{k!r}]") for k, v in raw_df.items()},
            shard_ids=tuple(shard_ids),
            format_magic=str(payload["format"]),
        )


def validate_bm25_manifest(payload: Mapping[str, Any], *, require_global_scope: bool = True) -> None:
    """Fail-closed Lean 4 T4 check forbidding ``FSHI0001`` or uncalibrated local-stats manifests."""
    if not isinstance(payload, Mapping):
        raise ValueError("BM25 manifest payload must be a mapping")
    fmt = payload.get("format") or payload.get("format_magic")
    _validate_format_magic(fmt, context="BM25 manifest")
    for forbidden_key in ("localAvgdl", "local_avgdl", "localIdf", "local_idf", "useLocalStats", "use_local_stats"):
        if payload.get(forbidden_key):
            raise ValueError(
                f"LEAN4-T4-LOCAL-BM25-FORBIDDEN: manifest sets disallowed local calibration flag {forbidden_key!r}"
            )
    if require_global_scope:
        scope = payload.get("scope")
        if scope != "global_additive":
            raise ValueError(f"LEAN4-T4-LOCAL-BM25-FORBIDDEN: expected scope='global_additive', got {scope!r}")


def merge_shard_stats(collection: str, shards: Iterable[ShardBm25Stats]) -> GlobalBm25Stats:
    """Merge per-shard ``FSBM0003`` stats additively with exact integer sums (shard-order invariant)."""
    total_docs = 0
    total_dl = 0
    merged_df: dict[str, int] = {}
    shard_ids: list[str] = []
    seen_ids: set[str] = set()

    for shard in shards:
        if not isinstance(shard, ShardBm25Stats):
            raise ValueError(f"Expected ShardBm25Stats, got {type(shard).__name__}")
        shard.validate()
        if shard.shard_id in seen_ids:
            raise ValueError(f"Duplicate shard_id {shard.shard_id!r} during FSBM0003 global merge")
        seen_ids.add(shard.shard_id)
        shard_ids.append(shard.shard_id)
        total_docs += shard.doc_count
        total_dl += shard.total_doc_len
        for term, df in shard.term_df.items():
            merged_df[term] = merged_df.get(term, 0) + df

    return GlobalBm25Stats(
        collection=collection,
        doc_count=total_docs,
        total_doc_len=total_dl,
        term_df=dict(sorted(merged_df.items())),
        shard_ids=tuple(sorted(shard_ids)),
    )


def bm25_idf(doc_count: int, df: int) -> float:
    """Non-negative Lucene/BM25+ IDF computed from exact corpus ``doc_count`` and term ``df``."""
    if doc_count <= 0 or df <= 0:
        return 0.0
    return math.log(1.0 + (doc_count - df + 0.5) / (df + 0.5))


def bm25_score(
    term_freqs: Mapping[str, int],
    doc_len: int,
    query_terms: Sequence[str],
    stats: GlobalBm25Stats,
    *,
    k1: float = 1.2,
    b: float = 0.75,
) -> float:
    """Compute Okapi BM25 using verified global additive ``FSBM0003`` corpus statistics."""
    if not isinstance(stats, GlobalBm25Stats):
        raise TypeError("bm25_score requires GlobalBm25Stats (FSBM0003); local shard stats are forbidden")
    stats.validate()
    if stats.doc_count == 0 or stats.avgdl == 0.0 or doc_len < 0:
        return 0.0
    if k1 < 0 or not 0.0 <= b <= 1.0:
        raise ValueError(f"Invalid BM25 hyperparameters k1={k1!r}, b={b!r}")
    score = 0.0
    avgdl = stats.avgdl
    norm_base = 1.0 - b + b * (doc_len / avgdl)
    for term in query_terms:
        tf = term_freqs.get(term, 0)
        if tf <= 0:
            continue
        df = stats.term_df.get(term, 0)
        if df <= 0:
            continue
        idf = bm25_idf(stats.doc_count, df)
        denom = tf + k1 * norm_base
        score += idf * (tf * (k1 + 1.0)) / denom if denom > 0 else 0.0
    return score
