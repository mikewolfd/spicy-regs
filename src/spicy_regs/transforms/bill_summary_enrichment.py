"""The bill family's optional model step: off by default, capped in dollars and requests, and checked against the bill.

Owner decision 34 kept the model tables empty partly because the step had no cap: installing a Gemini key was
enough to start it. Now a key alone starts nothing. ``model_budget_from_env`` returns a budget only when
``BILL_FAMILY_MODEL_ENRICHMENT=1`` is set beside a dollar cap, a request cap and the model's two prices; prices are
the operator's to state because this repository has no source for them, and a cap on a guessed price caps nothing.

- :class:`BudgetedClient` stands between spicy-docs and the provider, so section labels and both summaries share
  one budget. It reserves the most a request can cost before sending it, and once one does not fit it sends
  nothing more. A refusal is a ``ModelCallError``, which costs the family that one row and leaves every published
  row standing.
- :class:`CheckedSummaries` wraps the two injected summarizers. It asks nothing about a printing CRS has
  summarized, reuses an answer already held for the same text, and refuses an answer naming a number, section or
  citation its source text does not contain. A held answer passes that same check before it is reused. It also runs
  with the model step off (:func:`no_model`), because the builder drops every published model row whose text it read
  again: what this class does not restate is withdrawn, so no row outlives the text it was written from.
"""

from __future__ import annotations

import json
import re
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
from typing import Any, Protocol

from spicy_docs.interpretation.bill_summaries import (
    DIFF_SUMMARY_PROMPT_VERSION,
    PROMPT_VERSION,
    BillSummaryResult,
    BillVersionText,
    DiffItemText,
    DiffSummaryResult,
    content_hash,
    diff_text_from_items,
)
from spicy_docs.interpretation.model_call import ModelCallError
from spicy_docs.schemas.tables import bill_id as bill_key

from spicy_regs.summary_provenance import AI_GENERATED, summary_source_type

ENABLE_ENV = "BILL_FAMILY_MODEL_ENRICHMENT"
MAX_USD_ENV = "BILL_FAMILY_MODEL_MAX_USD"
MAX_ITEMS_ENV = "BILL_FAMILY_MODEL_MAX_ITEMS"
INPUT_PRICE_ENV = "BILL_FAMILY_MODEL_INPUT_USD_PER_MTOK"
OUTPUT_PRICE_ENV = "BILL_FAMILY_MODEL_OUTPUT_USD_PER_MTOK"

#: Stated on every request, so the most an answer can cost is known before it is asked for.
MAX_OUTPUT_TOKENS = 8_192
_MILLION = Decimal(1_000_000)


class ModelBudgetSpent(ModelCallError):
    """The next request does not fit the run's budget, so neither it nor any later one is sent."""


@dataclass
class ModelBudget:
    """What one run may spend. The defaults allow nothing."""

    max_budget_usd: Decimal = Decimal(0)
    max_items: int = 0
    input_usd_per_mtok: Decimal = Decimal(0)
    output_usd_per_mtok: Decimal = Decimal(0)
    spent_usd: Decimal = field(default=Decimal(0), init=False)
    requests: int = field(default=0, init=False)
    stopped: bool = field(default=False, init=False)

    def _cost(self, input_tokens: int, output_tokens: int) -> Decimal:
        return (input_tokens * self.input_usd_per_mtok + output_tokens * self.output_usd_per_mtok) / _MILLION

    def reserve(self, prompt_bytes: int) -> Decimal:
        """Charge the most this request can cost, or stop. A token is at least one byte, so bytes bound tokens."""
        most = self._cost(prompt_bytes, MAX_OUTPUT_TOKENS)
        if self.stopped or self.requests >= self.max_items or self.spent_usd + most > self.max_budget_usd:
            self.stopped = True
            raise ModelBudgetSpent("the run's model budget is spent; nothing more is asked")
        self.requests += 1
        self.spent_usd += most
        return most

    def settle(self, reserved: Decimal, usage: Mapping[str, Any] | None) -> None:
        """Replace a reservation by the reported cost; an answer reporting no usable usage keeps the whole charge."""
        if usage is None:
            return
        prompt, total = usage.get("promptTokenCount"), usage.get("totalTokenCount")
        # The total, not candidatesTokenCount: thinking tokens are billed as output and only the total holds them.
        if type(prompt) is int and type(total) is int and 0 <= prompt <= total:
            self.spent_usd += self._cost(prompt, total - prompt) - reserved


def _decimal(env: Mapping[str, str], name: str) -> Decimal:
    raw = env.get(name, "").strip()
    try:
        value = Decimal(raw)
    except InvalidOperation:
        value = Decimal(0)
    if not value.is_finite() or value <= 0:
        raise ValueError(f"{ENABLE_ENV}=1 requires {name} to be a positive number, not {raw!r}")
    return value


def model_budget_from_env(env: Mapping[str, str]) -> ModelBudget | None:
    """The run's budget, or ``None`` when the model step is not switched on. A half-stated budget refuses the run."""
    enabled = env.get(ENABLE_ENV, "").strip()
    if enabled in ("", "0"):
        return None
    if enabled != "1":
        raise ValueError(f"{ENABLE_ENV} must be 1 or 0, not {enabled!r}")
    max_items = _decimal(env, MAX_ITEMS_ENV)
    if max_items != max_items.to_integral_value():
        raise ValueError(f"{MAX_ITEMS_ENV} must be a whole number of requests")
    return ModelBudget(
        max_budget_usd=_decimal(env, MAX_USD_ENV),
        max_items=int(max_items),
        input_usd_per_mtok=_decimal(env, INPUT_PRICE_ENV),
        output_usd_per_mtok=_decimal(env, OUTPUT_PRICE_ENV),
    )


class GenerationPort(Protocol):
    """spicy-docs' ``GenerationClient``: the real ``GeminiClient``, or a test's stub."""

    def generate(self, model: str, body: Mapping[str, Any]) -> Any: ...


@dataclass
class BudgetedClient:
    """A generation client that sends nothing its budget cannot cover."""

    client: GenerationPort
    budget: ModelBudget

    def generate(self, model: str, body: Mapping[str, Any]) -> Any:
        bounded = {
            **body,
            "generationConfig": {**body.get("generationConfig", {}), "maxOutputTokens": MAX_OUTPUT_TOKENS},
        }
        reserved = self.budget.reserve(len(json.dumps(bounded, ensure_ascii=False).encode()))
        # A request that fails in transit may still be billed, so its reservation stands.
        payload = self.client.generate(model, bounded)
        usage = payload.get("usageMetadata") if isinstance(payload, Mapping) else None
        self.budget.settle(reserved, usage if isinstance(usage, Mapping) else None)
        return payload


def no_model(**_request: Any) -> Any:
    """The ``ModelCall`` of a run whose model step is off: held answers are still checked, and nothing is asked."""
    raise ModelCallError("not asked: the model step is off")


_SCALES = {"thousand": 3, "k": 3, "million": 6, "m": 6, "billion": 9, "b": 9, "trillion": 12, "t": 12}
_NUMBER = re.compile(
    r"(\$\s?)?(?<![\w.,])(\d[\d,]*(?:\.\d+)?)(?:[\s-]?(thousand|million|billion|trillion)\b|([KMBT])\b)?", re.IGNORECASE
)
_PART = r"\d+[A-Za-z]*(?:[-–]\d+[A-Za-z]*)*"
#: One reference or a list of them: "sections 3, 4(a) and 9".
_SECTION = re.compile(
    rf"(?:\bsections?|\bsecs?\.|§+)\s*({_PART}(?:\(\w+\))*(?:(?:,\s*(?:and\s+|or\s+)?|\s+(?:and|or|through|to)\s+)"
    rf"{_PART}(?:\(\w+\))*)*)",
    re.IGNORECASE,
)
_CITATION = re.compile(
    r"(\d+)\s*(U\.?\s?S\.?\s?C|C\.?\s?F\.?\s?R|Stat)\b\.?\s*(?:§+\s*)?(\d+[A-Za-z]*(?:[-–.]\d+[A-Za-z]*)*)"
    r"|\b(?:(Public|Private)\s+Law|(P)(?:ub)?\.\s?L\.)\s*(?:No\.\s*)?(\d+)\s?[-–]\s?(\d+)",
    re.IGNORECASE,
)


def _numbers(text: str) -> set[tuple[bool, Decimal]]:
    """Every number written in digits, scaled ("$1.4 million" is 1,400,000), and whether it is money."""
    found = set()
    for dollar, digits, word, letter in _NUMBER.findall(text):
        value = Decimal(digits.replace(",", ""))
        # "5 M" is money shorthand only after a dollar sign.
        scale = word or (letter if dollar else "")
        found.add((bool(dollar), value.scaleb(_SCALES[scale.lower()]) if scale else value))
    return found


def _sections(text: str) -> set[str]:
    return {
        number.replace("–", "-").lower()
        for run in _SECTION.findall(text)
        for number in re.findall(_PART, re.sub(r"\(\w+\)", "", run))
    }


def _citations(text: str) -> set[tuple[str, ...]]:
    found = set()
    for title, code, part, public, short, congress, law in _CITATION.findall(text):
        if code:
            found.add((title, re.sub(r"[^a-z]", "", code.lower()), part.replace("–", "-").lower()))
        else:
            found.add(("private" if public.lower() == "private" else "public", congress, law))
    return found


def ungrounded(answer: Iterable[str], source: str) -> list[str]:
    """What ``answer`` states that ``source`` does not: dollar amounts, numbers, section numbers and citations.

    It reads figures written in digits. A number spelled in words, a figure the source states about something else,
    or a false claim that names no figure is beyond it, so passing this check does not make an answer true.
    """
    said = "\n".join(answer)
    held = _numbers(source)
    values, money = {value for _, value in held}, {value for dollar, value in held if dollar}
    problems = [
        f"${value.normalize():,f}" if dollar else f"{value.normalize():f}"
        for dollar, value in _numbers(said)
        if value not in (money if dollar else values)
    ]
    problems += [f"section {number}" for number in _sections(said) - _sections(source)]
    problems += [" ".join(citation) for citation in _citations(said) - _citations(source)]
    return sorted(problems)


def _heading(value: str) -> str:
    """A heading as compared: without case, spacing or a closing mark. Its words and numbers all count."""
    return " ".join(value.split()).strip(" .:").casefold()


def _unheld_sections(stated: Sequence[str], items: Sequence[DiffItemText], op: str) -> list[str]:
    """The ``stated`` entries that are not the heading of a section with this ``op``.

    The comparison hands the model a section's heading and text, never its number, so a number put before a heading
    that does not itself state one is made up, whatever other section the text cites.
    """
    actual = {_heading(item.to_heading or item.from_heading or "") for item in items if item.op == op} - {""}
    return [f"{op} section {entry!r}" for entry in stated if _heading(entry) not in actual]


def _bill_problems(answer: BillSummaryResult, version: BillVersionText) -> list[str]:
    facts = (version.title, version.version_label, version.identity.number, version.identity.congress, version.text)
    return ungrounded((answer.summary, answer.audience, *answer.top_provisions), "\n".join(map(str, facts)))


def _diff_problems(answer: DiffSummaryResult, items: Sequence[DiffItemText]) -> list[str]:
    source = "\n".join(
        part
        for item in items
        if item.op != "unchanged"
        for part in (item.from_heading, item.to_heading, item.from_body, item.to_body)
        if part
    )
    return [
        *_unheld_sections(answer.sections_added, items, "added"),
        *_unheld_sections(answer.sections_removed, items, "removed"),
        *ungrounded((answer.headline, *answer.key_changes, *answer.dollar_changes), source),
    ]


def _require_grounded(problems: Sequence[str]) -> None:
    if problems:
        raise ModelCallError(f"it states what its source text does not: {', '.join(problems[:5])}")


def _held_answers(rows: Iterable[Mapping[str, Any]]) -> dict[tuple[str, str], list[Mapping[str, Any]]]:
    """Model rows by their bill and the digest of the text they were written from, the latest answer first.

    Several comparisons can share a key: a diff's digest covers the text the model is sent, which is the later side
    of each section, while the check reads both sides.
    """
    held: dict[tuple[str, str], list[Mapping[str, Any]]] = {}
    for row in sorted(rows, key=lambda row: row.get("completed_at") or "", reverse=True):
        if row.get("model") and summary_source_type(row["model"]) == AI_GENERATED and row.get("content_hash"):
            held.setdefault((row["bill_id"], row["content_hash"]), []).append(row)
    return held


def _count(value: str | None) -> int | None:
    return None if value is None else int(value)


@dataclass
class CheckedSummaries:
    """The two summarizers ``build_bill_family`` is injected with, behind the official text, the cache and the check.

    ``summarize`` and ``summarize_diff`` are spicy-docs' generators bound to a model, or a test's fakes. ``official``
    is shared with the builder, which adds the CRS summaries this run reads before any body is.
    """

    summarize: Any
    summarize_diff: Any
    model: str
    official: Collection[tuple[str, str]] = ()
    held_bills: Iterable[Mapping[str, Any]] = ()
    held_diffs: Iterable[Mapping[str, Any]] = ()
    cache_hits: int = field(default=0, init=False)

    def __post_init__(self) -> None:
        self._bills = _held_answers(self.held_bills)
        self._diffs = _held_answers(self.held_diffs)

    def _answer[Answer: (BillSummaryResult, DiffSummaryResult)](
        self,
        held: Iterable[Answer],
        *,
        prompt_version: str,
        ask: Callable[[], Answer | None],
        problems: Callable[[Answer], list[str]],
    ) -> Answer | None:
        """The held answer to this very prompt, else a new one, else any held for this text; each passes the check.

        An answer from another model or prompt version was still paid for and still fits its text, so it stands
        until a new one passes.
        """
        fitting = [answer for answer in held if not problems(answer)]
        for answer in fitting:
            if (answer.prompt_version, answer.model) == (prompt_version, self.model):
                self.cache_hits += 1
                return answer
        try:
            result = ask()
            if result is not None:
                _require_grounded(problems(result))
        except ModelCallError:
            if not fitting:
                raise
            return fitting[0]
        return result

    def bill(self, version: BillVersionText) -> BillSummaryResult | None:
        bill = bill_key(version.identity)
        if (bill, version.version_id) in self.official:
            raise ModelCallError("not asked: CRS has summarized this printing")
        held = [
            BillSummaryResult(
                identity=version.identity,
                version_id=version.version_id,
                summary=row["summary"],
                audience=row["audience"],
                top_provisions=tuple(json.loads(row["top_provisions_json"] or "[]")),
                model=row["model"],
                prompt_version=row["prompt_version"],
                content_hash=row["content_hash"],
                input_tokens=_count(row["input_tokens"]),
                output_tokens=_count(row["output_tokens"]),
                requested_at=row["requested_at"],
                completed_at=row["completed_at"],
            )
            for row in self._bills.get((bill, content_hash(version.text)), ())
        ]
        return self._answer(
            held,
            prompt_version=PROMPT_VERSION,
            ask=lambda: self.summarize(version),
            problems=lambda answer: _bill_problems(answer, version),
        )

    def diff(
        self, identity: Any, *, from_version_id: str, to_version_id: str, items: Sequence[DiffItemText]
    ) -> DiffSummaryResult | None:
        text = diff_text_from_items(items)
        held = [
            DiffSummaryResult(
                identity=identity,
                from_version_id=from_version_id,
                to_version_id=to_version_id,
                headline=row["headline"],
                key_changes=tuple(json.loads(row["key_changes_json"] or "[]")),
                sections_added=tuple(json.loads(row["sections_added_json"] or "[]")),
                sections_removed=tuple(json.loads(row["sections_removed_json"] or "[]")),
                dollar_changes=tuple(json.loads(row["dollar_changes_json"] or "[]")),
                model=row["model"],
                prompt_version=row["prompt_version"],
                content_hash=row["content_hash"],
                input_tokens=_count(row["input_tokens"]),
                output_tokens=_count(row["output_tokens"]),
                requested_at=row["requested_at"],
                completed_at=row["completed_at"],
            )
            for row in (self._diffs.get((bill_key(identity), content_hash(text)), ()) if text else ())
        ]
        return self._answer(
            held,
            prompt_version=DIFF_SUMMARY_PROMPT_VERSION,
            ask=lambda: self.summarize_diff(
                identity, from_version_id=from_version_id, to_version_id=to_version_id, items=items
            ),
            problems=lambda answer: _diff_problems(answer, items),
        )
