"""``FSBM0003`` additive global BM25 corpus statistics and Lean 4 T4 validation guard.

Aligns serialized statistics with ``fast_search.bm25_wire.CorpusStats`` (``num_docs``, ``avgdl``,
``df``, plus exact ``total_doc_len``) and default tokenization with
``fast_search.hybrid.tokenize_lexical`` (``"plain"`` — no silent NFKD fold drift unless explicitly
requested).

Enforces the ``lean4_distributed_search`` T4 invariant: distributed BM25 shards MUST aggregate
exact integer ``num_docs``, ``total_doc_len``, and per-term document frequency (``df``) into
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
from types import MappingProxyType
from typing import Any

BM25_FORMAT_MAGIC = "FSBM0003"
#: What ``fast-search`` writes when one archive holds a whole collection: it has no ``FSBM0003`` for a lone archive,
#: which needs none, because the statistics of its own documents are the collection's.
SINGLE_ARCHIVE_FORMAT_MAGIC = "FSBM0002"
FORBIDDEN_BM25_FORMATS: frozenset[str] = frozenset({"FSHI0001"})
LEAN4_T4_RULE = "lean4_distributed_search.T4:global_additive_avgdl_and_df"
DEFAULT_TOKENIZER = "plain"
VALID_TOKENIZERS: frozenset[str] = frozenset({"plain", "nfkd"})
#: What ``fast-search`` scores with. Its packer writes them into every archive, and its tool offers no others.
BM25_K1 = 1.5
BM25_B = 0.75

_WORD_RE = re.compile(r"[^\W_]+", re.UNICODE)


def tokenize_text(text: str, *, tokenizer: str = DEFAULT_TOKENIZER) -> list[str]:
    """Deterministic lexical tokenizer aligned with ``fast_search.hybrid.tokenize_lexical``.

    Defaults to ``"plain"`` (lowercase Unicode word tokens without NFKD combining-mark stripping).
    Pass ``tokenizer="nfkd"`` only when accent folding is explicitly desired.
    """
    if tokenizer not in VALID_TOKENIZERS:
        raise ValueError(f"Unsupported tokenizer {tokenizer!r}; expected one of {sorted(VALID_TOKENIZERS)}")
    if not text:
        return []
    if tokenizer == "nfkd":
        text = "".join(ch for ch in unicodedata.normalize("NFKD", text) if not unicodedata.combining(ch))
    return _WORD_RE.findall(text.lower())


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


def _validate_df_map(df_map: Mapping[str, int], *, doc_count: int, context: str) -> None:
    for term, df in df_map.items():
        if not isinstance(term, str) or not term:
            raise ValueError(f"{context}: df contains empty or non-string term {term!r}")
        df_val = _require_non_negative_int(df, field_name=f"df[{term!r}]")
        if df_val == 0 or df_val > doc_count:
            raise ValueError(f"{context}: df[{term!r}]={df_val} out of valid range 1..{doc_count}")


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
        _require_non_negative_int(self.doc_count, field_name="num_docs")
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
    def num_docs(self) -> int:
        return self.doc_count

    @property
    def avgdl(self) -> float:
        return (self.total_doc_len / self.doc_count) if self.doc_count > 0 else 0.0

    def validate(self) -> None:
        _validate_format_magic(self.format_magic, context=f"shard {self.shard_id!r}")
        _require_non_negative_int(self.doc_count, field_name="num_docs")
        _require_non_negative_int(self.total_doc_len, field_name="total_doc_len")
        if self.doc_count == 0 and self.total_doc_len != 0:
            raise ValueError(f"shard {self.shard_id!r}: num_docs=0 requires total_doc_len=0")
        _validate_df_map(self.term_df, doc_count=self.doc_count, context=f"shard {self.shard_id!r}")

    def to_dict(self) -> dict[str, Any]:
        self.validate()
        return {
            "format": self.format_magic,
            "scope": "shard_additive_contribution",
            "calibrationRule": LEAN4_T4_RULE,
            "shardId": self.shard_id,
            "num_docs": self.doc_count,
            "total_doc_len": self.total_doc_len,
            "avgdl": self.avgdl,
            "uniqueTerms": len(self.term_df),
            "df": dict(sorted(self.term_df.items())),
        }

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> ShardBm25Stats:
        shard_id = payload.get("shardId")
        if not isinstance(shard_id, str) or not shard_id.strip():
            raise ValueError("FSBM0003 shard payload requires non-empty shardId")
        fmt = _validate_format_magic(payload.get("format"), context=f"shard {shard_id!r}")
        raw_df = payload.get("df")
        if not isinstance(raw_df, Mapping):
            raise ValueError(f"shard {shard_id!r}: df must be a mapping")
        num_docs = _require_non_negative_int(payload.get("num_docs"), field_name="num_docs")
        total_dl = _require_non_negative_int(payload.get("total_doc_len"), field_name="total_doc_len")
        df_map = {str(k): _require_non_negative_int(v, field_name=f"df[{k!r}]") for k, v in raw_df.items()}
        if "uniqueTerms" in payload:
            ut = _require_non_negative_int(payload["uniqueTerms"], field_name="uniqueTerms")
            if ut != len(df_map):
                raise ValueError(f"shard {shard_id!r}: uniqueTerms={ut} != len(df)={len(df_map)}")
        expected_avgdl = (total_dl / num_docs) if num_docs > 0 else 0.0
        if "avgdl" in payload:
            raw_avgdl = payload["avgdl"]
            if (
                isinstance(raw_avgdl, bool)
                or not isinstance(raw_avgdl, (int, float))
                or not math.isfinite(float(raw_avgdl))
                or not math.isclose(float(raw_avgdl), expected_avgdl, rel_tol=1e-12, abs_tol=1e-12)
            ):
                raise ValueError(f"shard {shard_id!r}: avgdl={raw_avgdl!r} != expected {expected_avgdl!r}")
        stats = cls(
            shard_id=shard_id,
            doc_count=num_docs,
            total_doc_len=total_dl,
            term_df=df_map,
            format_magic=fmt,
        )
        stats.validate()
        return stats


@dataclass(frozen=True)
class GlobalBm25Stats:
    """Immutable merged ``FSBM0003`` global additive corpus statistics across all shards.

    Validated once at construction and backed by ``MappingProxyType`` so per-document
    :func:`bm25_score` runs in ``O(|query|)`` without rescanning the vocabulary.
    """

    collection: str
    doc_count: int
    total_doc_len: int
    term_df: Mapping[str, int]
    shard_ids: tuple[str, ...]
    format_magic: str = BM25_FORMAT_MAGIC

    def __post_init__(self) -> None:
        if not isinstance(self.collection, str) or not self.collection.strip():
            raise ValueError("GlobalBm25Stats requires a non-empty collection name")
        sorted_df = dict(sorted(self.term_df.items()))
        object.__setattr__(self, "term_df", MappingProxyType(sorted_df))
        object.__setattr__(self, "shard_ids", tuple(self.shard_ids))
        self.validate()

    @property
    def num_docs(self) -> int:
        return self.doc_count

    @property
    def df(self) -> Mapping[str, int]:
        return self.term_df

    @property
    def avgdl(self) -> float:
        return (self.total_doc_len / self.doc_count) if self.doc_count > 0 else 0.0

    def validate(self) -> None:
        _validate_format_magic(self.format_magic, context=f"collection {self.collection!r}")
        _require_non_negative_int(self.doc_count, field_name="num_docs")
        _require_non_negative_int(self.total_doc_len, field_name="total_doc_len")
        if self.doc_count == 0 and self.total_doc_len != 0:
            raise ValueError(f"collection {self.collection!r}: num_docs=0 requires total_doc_len=0")
        if len(set(self.shard_ids)) != len(self.shard_ids):
            raise ValueError(f"collection {self.collection!r}: duplicate shard_ids in global merge: {self.shard_ids!r}")
        _validate_df_map(self.term_df, doc_count=self.doc_count, context=f"collection {self.collection!r}")

    def to_dict(self) -> dict[str, Any]:
        return {
            "format": self.format_magic,
            "scope": "global_additive",
            "calibrationRule": LEAN4_T4_RULE,
            "collection": self.collection,
            "shardIds": list(self.shard_ids),
            "num_docs": self.doc_count,
            "total_doc_len": self.total_doc_len,
            "avgdl": self.avgdl,
            "uniqueTerms": len(self.term_df),
            "df": dict(self.term_df),
        }

    def canonical_sha256(self) -> str:
        raw = json.dumps(
            self.to_dict(),
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        ).encode("utf-8")
        return hashlib.sha256(raw).hexdigest()

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> GlobalBm25Stats:
        validate_bm25_manifest(payload, require_global_scope=True)
        collection = payload.get("collection")
        if not isinstance(collection, str) or not collection.strip():
            raise ValueError("FSBM0003 global stats payload requires non-empty collection")
        raw_df = payload.get("df")
        if not isinstance(raw_df, Mapping):
            raise ValueError("FSBM0003 global stats payload requires mapping field 'df'")
        shard_ids = payload.get("shardIds", [])
        if not isinstance(shard_ids, list) or any(not isinstance(s, str) or not s for s in shard_ids):
            raise ValueError("FSBM0003 shardIds must be a list of non-empty strings")
        num_docs = _require_non_negative_int(payload.get("num_docs"), field_name="num_docs")
        total_dl = _require_non_negative_int(payload.get("total_doc_len"), field_name="total_doc_len")
        df_map = {str(k): _require_non_negative_int(v, field_name=f"df[{k!r}]") for k, v in raw_df.items()}
        if "uniqueTerms" in payload:
            ut = _require_non_negative_int(payload["uniqueTerms"], field_name="uniqueTerms")
            if ut != len(df_map):
                raise ValueError(f"FSBM0003 global stats uniqueTerms={ut} != len(df)={len(df_map)}")
        expected_avgdl = (total_dl / num_docs) if num_docs > 0 else 0.0
        if "avgdl" in payload:
            raw_avgdl = payload["avgdl"]
            if (
                isinstance(raw_avgdl, bool)
                or not isinstance(raw_avgdl, (int, float))
                or not math.isfinite(float(raw_avgdl))
                or not math.isclose(float(raw_avgdl), expected_avgdl, rel_tol=1e-12, abs_tol=1e-12)
            ):
                raise ValueError(f"FSBM0003 global stats avgdl={raw_avgdl!r} != expected {expected_avgdl!r}")
        return cls(
            collection=collection,
            doc_count=num_docs,
            total_doc_len=total_dl,
            term_df=df_map,
            shard_ids=tuple(shard_ids),
            format_magic=str(payload["format"]),
        )


class GlobalBm25Accumulator:
    """Streaming accumulator folding one shard at a time so peak vocab RAM stays ``O(|V_global| + |V_shard|)``."""

    def __init__(self, collection: str) -> None:
        if not isinstance(collection, str) or not collection.strip():
            raise ValueError("collection must be a non-empty string")
        self.collection = collection
        self.doc_count = 0
        self.total_doc_len = 0
        self._term_df: dict[str, int] = {}
        self._shard_ids: list[str] = []
        self._seen_ids: set[str] = set()

    def add_shard_stats(self, shard: ShardBm25Stats) -> None:
        if not isinstance(shard, ShardBm25Stats):
            raise ValueError(f"Expected ShardBm25Stats, got {type(shard).__name__}")
        shard.validate()
        if shard.shard_id in self._seen_ids:
            raise ValueError(f"Duplicate shard_id {shard.shard_id!r} during FSBM0003 global merge")
        self._seen_ids.add(shard.shard_id)
        self._shard_ids.append(shard.shard_id)
        self.doc_count += shard.doc_count
        self.total_doc_len += shard.total_doc_len
        for term, df in shard.term_df.items():
            self._term_df[term] = self._term_df.get(term, 0) + df

    def finalize(self) -> GlobalBm25Stats:
        return GlobalBm25Stats(
            collection=self.collection,
            doc_count=self.doc_count,
            total_doc_len=self.total_doc_len,
            term_df=self._term_df,
            shard_ids=tuple(sorted(self._shard_ids)),
        )


def validate_bm25_manifest(payload: Mapping[str, Any], *, require_global_scope: bool = True) -> None:
    """Fail-closed Lean 4 T4 check forbidding ``FSHI0001`` or uncalibrated local-stats manifests.

    ``FSBM0002`` scores with an archive's own statistics, so it passes only where ``singleArchive`` says that these
    are the whole collection's.
    """
    if not isinstance(payload, Mapping):
        raise ValueError("BM25 manifest payload must be a mapping")
    fmt = payload.get("format") or payload.get("format_magic")
    single_archive = payload.get("singleArchive", False)
    if not isinstance(single_archive, bool):
        raise ValueError(f"BM25 manifest must state singleArchive as true or false, got {single_archive!r}")
    if not single_archive or fmt != SINGLE_ARCHIVE_FORMAT_MAGIC:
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
    acc = GlobalBm25Accumulator(collection)
    for shard in shards:
        acc.add_shard_stats(shard)
    return acc.finalize()


def bm25_idf(doc_count: int, df: int) -> float:
    """Non-negative Lucene/BM25+ IDF computed from exact corpus ``doc_count`` and term ``df``."""
    _require_non_negative_int(doc_count, field_name="doc_count")
    _require_non_negative_int(df, field_name="df")
    if df > doc_count:
        raise ValueError(f"df={df} exceeds doc_count={doc_count}")
    if doc_count == 0 or df == 0:
        return 0.0
    return math.log(1.0 + (doc_count - df + 0.5) / (df + 0.5))


def bm25_score(
    term_freqs: Mapping[str, int],
    doc_len: int,
    query_terms: Sequence[str],
    stats: GlobalBm25Stats,
    *,
    k1: float = BM25_K1,
    b: float = BM25_B,
) -> float:
    """Compute Okapi BM25 in ``O(|query|)`` using immutable global additive ``FSBM0003`` statistics."""
    if not isinstance(stats, GlobalBm25Stats):
        raise TypeError("bm25_score requires GlobalBm25Stats (FSBM0003); local shard stats are forbidden")
    if stats.doc_count == 0 or stats.avgdl == 0.0 or doc_len < 0:
        return 0.0
    if k1 < 0 or not 0.0 <= b <= 1.0:
        raise ValueError(f"Invalid BM25 hyperparameters k1={k1!r}, b={b!r}")
    score = 0.0
    avgdl = stats.avgdl
    norm_base = 1.0 - b + b * (doc_len / avgdl)
    term_df = stats.term_df
    n_docs = stats.doc_count
    for term in query_terms:
        tf = term_freqs.get(term, 0)
        if tf <= 0:
            continue
        df = term_df.get(term, 0)
        if df <= 0:
            continue
        idf = bm25_idf(n_docs, df)
        denom = tf + k1 * norm_base
        score += idf * (tf * (k1 + 1.0)) / denom if denom > 0 else 0.0
    return score
