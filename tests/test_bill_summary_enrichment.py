"""The optional model step spends nothing by default, stops at its cap, and stores no figure its bill lacks."""

from __future__ import annotations

import shutil
from dataclasses import dataclass, field
from decimal import Decimal
from functools import partial
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from spicy_docs.extraction import gemini
from spicy_docs.interpretation.bill_summaries import (
    SUMMARY_ANSWER_SCHEMA,
    BillVersionText,
    DiffItemText,
    summarize_bill,
    summarize_diff,
)
from spicy_docs.interpretation.gemini_call import model_call
from spicy_docs.interpretation.model_call import ModelCallError, ModelResponse
from spicy_docs.schemas.bill_model_tables import shape_bill_summary, shape_diff_summary
from spicy_docs.sources.congress.bill_status import BillIdentity

from spicy_regs.pipelines.rollups import bill_family
from spicy_regs.summary_provenance import CRS_METHOD, STRUCTURE_METHOD
from spicy_regs.transforms.bill_summary_enrichment import (
    MAX_OUTPUT_TOKENS,
    BudgetedClient,
    CheckedSummaries,
    ModelBudget,
    ModelBudgetSpent,
    model_budget_from_env,
    ungrounded,
)
from spicy_regs.transforms.model_call import GEMINI_KEY_ENV_VARS, resolve_gemini_key
from tests.test_bill_family import (
    FIXTURES,
    GOOD_ANSWER,
    StubBodyAcquirer,
    StubBulkAcquirer,
    StubChangedBodyAcquirer,
    StubGemini,
    _capture,
    _changed_eh,
    _no_prior,
    _Package,
    _priors,
)
from tests.test_bill_family_billsum import StubBillSum, billsum_xml

IDENTITY = BillIdentity.from_bill_id("119-hr-1")
TEXT = (
    "SEC. 2. Wells. There is authorized to be appropriated $1,400,000 for fiscal year 2026 to carry out section 1412 "
    "of the Safe Drinking Water Act (42 U.S.C. 300g-1), as amended by Public Law 117-58, for grants to at least 12 "
    "States, of which not more than 5 percent may be used for administration of the program by the Administrator."
)
SUMMARY = "This bill pays for drinking water wells through grants to States and limits administration costs."


def version(text=TEXT, code="introduced-in-house") -> BillVersionText:
    return BillVersionText(IDENTITY, code, "Introduced in House", "Water Act of 2025", "introduced", text)


@dataclass
class FakeModel:
    """A ``ModelCall`` answering from the test, counting what it is asked. No provider is reachable from it."""

    answer: dict
    calls: list[str] = field(default_factory=list)

    def __call__(self, *, model, prompt, response_schema=None) -> ModelResponse:
        self.calls.append(prompt)
        return ModelResponse(self.answer, 100, 20)


def bill_answer(summary=SUMMARY, provisions=()) -> dict:
    return {"summary": summary, "audience": "rural water users", "topThreeProvisions": list(provisions)}


def diff_answer(**values) -> dict:
    return {"headline": "It adds a funding section.", "keyChanges": [], "sectionsAdded": [], "sectionsRemoved": [],
            "dollarChanges": [], **values}


def checked(fake: FakeModel, **held) -> CheckedSummaries:
    return CheckedSummaries(partial(summarize_bill, call=fake, model="m"), partial(summarize_diff, call=fake, model="m"),
                            "m", **held)


def given[Answer](answer: Answer | None) -> Answer:
    assert answer is not None, "the summarizer declined"
    return answer


ITEMS = (
    DiffItemText("added", None, "Funding", None, "There is authorized $1,400,000 to carry out section 9."),
    DiffItemText("removed", None, "Sunset", "This Act ends in 2030.", None),
    DiffItemText("unchanged", None, "Study", "A study costing $77.", "A study costing $77."),
)
diff = partial(CheckedSummaries.diff, identity=IDENTITY, from_version_id="introduced-in-house",
               to_version_id="engrossed-in-house", items=ITEMS)


# --- The budget -------------------------------------------------------------


@dataclass
class FakeClient:
    usage: object = None
    requests: list[dict] = field(default_factory=list)

    def generate(self, model, body):
        self.requests.append(body)
        payload = {"candidates": [{"content": {"parts": [{"text": '{"ok": true}'}]}}]}
        return payload if self.usage is None else {**payload, "usageMetadata": self.usage}


def budget(usd="1", items=10) -> ModelBudget:
    return ModelBudget(Decimal(usd), items, Decimal(1), Decimal(1))


#: At $1 per million tokens each way, about what one small request reserves.
ONE_REQUEST = Decimal(MAX_OUTPUT_TOKENS + 400) / 1_000_000


def test_the_default_budget_sends_nothing():
    client = FakeClient()
    with pytest.raises(ModelBudgetSpent):
        BudgetedClient(client, ModelBudget()).generate("m", {"contents": []})
    assert client.requests == []


def test_the_dollar_cap_stops_before_the_request_that_would_pass_it():
    client, limit = FakeClient(), budget(str(ONE_REQUEST * 2))
    bounded = BudgetedClient(client, limit)
    for _ in range(2):
        bounded.generate("m", {"contents": []})
    for _ in range(3):
        with pytest.raises(ModelBudgetSpent):
            bounded.generate("m", {"contents": []})
    assert len(client.requests) == 2 and limit.stopped
    assert limit.spent_usd <= limit.max_budget_usd
    assert client.requests[0]["generationConfig"]["maxOutputTokens"] == MAX_OUTPUT_TOKENS


def test_the_request_cap_stops_and_stays_stopped():
    client, limit = FakeClient({"promptTokenCount": 1, "totalTokenCount": 2}), budget(items=1)
    bounded = BudgetedClient(client, limit)
    bounded.generate("m", {})
    with pytest.raises(ModelBudgetSpent):
        bounded.generate("m", {})
    assert len(client.requests) == 1


def test_a_request_too_large_for_the_rest_of_the_budget_ends_the_run():
    client, limit = FakeClient({"promptTokenCount": 10, "totalTokenCount": 20}), budget(str(ONE_REQUEST * 2))
    bounded = BudgetedClient(client, limit)
    with pytest.raises(ModelBudgetSpent):
        bounded.generate("m", {"contents": "x" * 20_000})
    with pytest.raises(ModelBudgetSpent):
        bounded.generate("m", {})
    assert client.requests == [], "nothing smaller is slipped in after the stop"


@pytest.mark.parametrize("usage, tokens", [
    ({"promptTokenCount": 100, "candidatesTokenCount": 20, "totalTokenCount": 620}, 620),  # 500 thinking tokens.
    (None, None),
    ({"promptTokenCount": 100}, None),
    ({"promptTokenCount": 100, "totalTokenCount": 50}, None),
    ({"promptTokenCount": True, "totalTokenCount": 5}, None),
])
def test_an_unreported_cost_is_charged_at_its_most(usage, tokens):
    limit = budget()
    BudgetedClient(FakeClient(usage), limit).generate("m", {})
    if tokens is None:
        assert limit.spent_usd >= Decimal(MAX_OUTPUT_TOKENS) / 1_000_000
    else:
        assert limit.spent_usd == Decimal(tokens) / 1_000_000


def test_a_request_that_fails_in_transit_keeps_its_charge():
    class Broken:
        def generate(self, model, body):
            raise OSError("connection lost after the request was sent")

    limit = budget()
    with pytest.raises(OSError):
        BudgetedClient(Broken(), limit).generate("m", {})
    assert limit.requests == 1 and limit.spent_usd > 0


ENV = {"BILL_FAMILY_MODEL_ENRICHMENT": "1", "BILL_FAMILY_MODEL_MAX_USD": "2.50", "BILL_FAMILY_MODEL_MAX_ITEMS": "40",
       "BILL_FAMILY_MODEL_INPUT_USD_PER_MTOK": "0.3", "BILL_FAMILY_MODEL_OUTPUT_USD_PER_MTOK": "2.5"}


def test_the_switch_and_the_whole_budget_are_both_required():
    assert model_budget_from_env({}) is None
    assert model_budget_from_env({**ENV, "BILL_FAMILY_MODEL_ENRICHMENT": "0"}) is None
    stated = model_budget_from_env(ENV)
    assert stated == ModelBudget(Decimal("2.50"), 40, Decimal("0.3"), Decimal("2.5"))
    with pytest.raises(ValueError, match="must be 1 or 0"):
        model_budget_from_env({**ENV, "BILL_FAMILY_MODEL_ENRICHMENT": "yes"})


@pytest.mark.parametrize("name", [name for name in ENV if name != "BILL_FAMILY_MODEL_ENRICHMENT"])
@pytest.mark.parametrize("value", [None, "", "0", "-1", "NaN", "Infinity", "lots"])
def test_a_half_stated_budget_refuses_the_run(name, value):
    env = {key: text for key, text in ENV.items() if key != name} | ({} if value is None else {name: value})
    with pytest.raises(ValueError, match=name):
        model_budget_from_env(env)


# --- Official text first, then the cache ------------------------------------


def test_a_printing_crs_has_summarized_is_never_sent():
    fake = FakeModel(bill_answer())
    seam = checked(fake, official={("119-hr-1", "introduced-in-house")})
    with pytest.raises(ModelCallError, match="CRS has summarized"):
        seam.bill(version())
    assert fake.calls == []
    other = seam.bill(version(code="reported-in-house"))
    assert other is not None and other.summary == SUMMARY


def test_the_same_text_is_answered_from_the_held_row_with_no_request():
    first = FakeModel(bill_answer(provisions=["Grants to States"]))
    answer = checked(first).bill(version())
    row = shape_bill_summary(answer, source="govinfo", money_bill_kind=None, frame="f")
    again = FakeModel(bill_answer("A different paragraph that must never be asked for, because the text is unchanged."))
    seam = checked(again, held_bills=[row])
    assert seam.bill(version()) == answer
    assert (again.calls, seam.cache_hits) == ([], 1)


@pytest.mark.parametrize("change", ["text", "prompt_version", "model", "bill_id", "official"])
def test_anything_that_decides_the_answer_misses_the_cache(change):
    fake = FakeModel(bill_answer())
    row = shape_bill_summary(checked(fake).bill(version()), source="govinfo", money_bill_kind=None, frame="f")
    row |= {"text": {}, "prompt_version": {"prompt_version": "v1"}, "model": {"model": "other"},
            "bill_id": {"bill_id": "119-hr-2"}, "official": {"model": CRS_METHOD}}[change]
    fake.calls.clear()
    checked(fake, held_bills=[row]).bill(version(TEXT + " Amended." if change == "text" else TEXT))
    assert len(fake.calls) == 1


def test_the_same_comparison_is_answered_from_the_held_row():
    fake = FakeModel(diff_answer(sectionsAdded=["Funding"]))
    answer = diff(checked(fake))
    row = shape_diff_summary(answer, from_source="govinfo", to_source="govinfo")
    fake.calls.clear()
    seam = checked(fake, held_diffs=[row])
    assert diff(seam) == answer and (fake.calls, seam.cache_hits) == ([], 1)


def _raised(before: str, after: str = "$10") -> tuple[DiffItemText, ...]:
    """A section whose amount rose. The model is sent only the later text, so ``before`` changes no digest."""
    return (DiffItemText("modified", None, "Fees", f"The fee is {before}.", f"The fee is {after}."),)


def test_a_held_diff_answer_is_checked_against_this_comparisons_own_texts():
    held = shape_diff_summary(diff(checked(FakeModel(diff_answer(dollarChanges=["Fees rise from $5 to $10"]))),
                                   items=_raised("$5")), from_source="govinfo", to_source="govinfo")
    fresh = FakeModel(diff_answer(dollarChanges=["Fees rise from $7 to $10"]))
    seam = checked(fresh, held_diffs=[held])
    answer = given(diff(seam, items=_raised("$7")))
    assert answer.content_hash == held["content_hash"], "both comparisons send the same text, so the digest cannot tell"
    assert answer.dollar_changes == ("Fees rise from $7 to $10",)
    assert (len(fresh.calls), seam.cache_hits) == (1, 0)
    assert given(diff(seam, items=_raised("$5"))).dollar_changes == ("Fees rise from $5 to $10",)
    assert (len(fresh.calls), seam.cache_hits) == (1, 1), "the comparison it was written for still costs nothing"


def test_two_held_answers_for_one_later_text_each_serve_their_own_comparison():
    held = [shape_diff_summary(diff(checked(FakeModel(diff_answer(dollarChanges=[f"From {before} to $10"]))),
                                    items=_raised(before)), from_source="govinfo", to_source="govinfo")
            for before in ("$5", "$7")]
    never = FakeModel(diff_answer())
    seam = checked(never, held_diffs=held)
    assert [given(diff(seam, items=_raised(before))).dollar_changes for before in ("$5", "$7")] == [
        ("From $5 to $10",), ("From $7 to $10",)]
    assert never.calls == []


@pytest.mark.parametrize("planted", [{"dollar_changes_json": '["$999 for wells"]'},
                                     {"sections_added_json": '["Section 2. Funding"]'}])
def test_a_held_diff_answer_that_fails_the_check_is_asked_again(planted):
    fake = FakeModel(diff_answer(sectionsAdded=["Funding"]))
    row = shape_diff_summary(diff(checked(fake)), from_source="govinfo", to_source="govinfo") | planted
    fake.calls.clear()
    seam = checked(fake, held_diffs=[row])
    assert given(diff(seam)).sections_added == ("Funding",) and (len(fake.calls), seam.cache_hits) == (1, 0)


def test_a_held_bill_answer_that_fails_the_check_is_asked_again():
    fake = FakeModel(bill_answer())
    row = shape_bill_summary(checked(fake).bill(version()), source="govinfo", money_bill_kind=None, frame="f")
    fake.calls.clear()
    seam = checked(fake, held_bills=[row | {"summary": f"{SUMMARY} It costs $9,999,999."}])
    assert given(seam.bill(version())).summary == SUMMARY and (len(fake.calls), seam.cache_hits) == (1, 0)


@pytest.mark.parametrize("wrote", [{"model": "an earlier model"}, {"prompt_version": "v1"}])
def test_an_answer_paid_for_under_another_model_or_prompt_stands_where_no_new_one_passes(wrote):
    paid = FakeModel(bill_answer())
    row = shape_bill_summary(checked(paid).bill(version()), source="govinfo", money_bill_kind=None, frame="f") | wrote
    refused = FakeModel(bill_answer(f"{SUMMARY} It costs $9,999,999."))
    seam = checked(refused, held_bills=[row])
    kept = given(seam.bill(version()))
    assert len(refused.calls) == 1, "a new answer is asked for first"
    assert (kept.summary, kept.model, kept.prompt_version) == (SUMMARY, row["model"], row["prompt_version"])
    with pytest.raises(ModelCallError, match="source text does not"):
        seam.bill(version(TEXT + " Amended."))
    with pytest.raises(ModelCallError, match="source text does not"):
        checked(refused, held_bills=[row | {"audience": "all 77 States"}]).bill(version())


# --- Grounding: planted fabrications -----------------------------------------


@pytest.mark.parametrize("claim", [
    "It authorizes $1,400,000 for fiscal year 2026.",
    "It authorizes $1.4 million, and $1.4M, under sections 2 and 1412.",
    "It amends 42 U.S.C. 300g-1 and Public Law 117-58 (P.L. 117-58).",
    "At least 12 States share the grants, with a 5% cap on administration.",
])
def test_what_the_bill_states_passes_however_it_is_spelled(claim):
    assert ungrounded([claim], TEXT) == []


@pytest.mark.parametrize("claim, named", [
    ("It authorizes $9,999,999 for wells.", "$9,999,999"),
    ("It authorizes $1.4 billion for wells.", "$1,400,000,000"),
    ("It authorizes $12 for each well.", "$12"),  # The bill says 12, but of States.
    ("It takes effect in 2031.", "2031"),
    ("Section 7 bars lead pipes.", "section 7"),
    ("It amends section 5 of the Act.", "section 5"),  # The bill says 5, but percent.
    ("It amends sections 2, 1412(a), and 12.", "section 12"),  # The bill says 12, but of States.
    ("It amends 42 U.S.C. 1412.", "42 usc 1412"),  # Both numbers are in the bill; the citation is not.
    ("It amends Public Law 58-117.", "public 58 117"),
])
def test_a_fabricated_figure_section_or_citation_is_refused(claim, named):
    assert named in ungrounded([claim], TEXT)
    fake = FakeModel(bill_answer(f"{SUMMARY} {claim}"))
    with pytest.raises(ModelCallError, match="source text does not"):
        checked(fake).bill(version())
    fake = FakeModel(bill_answer(provisions=[claim]))
    with pytest.raises(ModelCallError, match="source text does not"):
        checked(fake).bill(version())


def test_a_diff_may_name_only_sections_and_dollars_the_comparison_holds():
    good = diff_answer(sectionsAdded=["Funding"], sectionsRemoved=["SUNSET."], dollarChanges=["$1.4 million authorized"])
    answer = diff(checked(FakeModel(good)))
    assert answer is not None and answer.sections_added == ("Funding",)


@pytest.mark.parametrize("op, field", [("added", "sectionsAdded"), ("removed", "sectionsRemoved")])
@pytest.mark.parametrize("stated, grounded", [("SEC. 4. Funding", True), ("Section 5. Funding", False),
                                              ("Section 9. Funding", False), ("Sec. 4 Penalties", False)])
def test_a_section_number_passes_only_where_the_heading_itself_states_it(op, field, stated, grounded):
    items = (DiffItemText(op, None, "Sec. 4. Funding", "To carry out section 9.", "To carry out section 9."),)
    ask = partial(diff, checked(FakeModel(diff_answer(**{field: [stated]}))), items=items)
    if grounded:
        assert ask() is not None
    else:
        with pytest.raises(ModelCallError, match=f"{op} section"):
            ask()


@pytest.mark.parametrize("planted", [
    {"sectionsAdded": ["Penalties"]},
    {"sectionsAdded": ["Sunset"]},  # Real, but removed.
    {"sectionsRemoved": ["Funding"]},
    {"sectionsAdded": [""]},
    # The comparison holds the heading alone, so any number put before it is made up.
    {"sectionsAdded": ["Section 2. Funding"]},
    {"sectionsAdded": ["Sec. 9 Funding"]},  # Section 9 is real, but only as something this section carries out.
    {"sectionsAdded": ["§ 2 Funding"]},
    {"sectionsAdded": ["Section Penalties Funding"]},
    {"sectionsRemoved": ["Section 3. Sunset"]},
    {"dollarChanges": ["$2,000,000 authorized"]},
    {"dollarChanges": ["The study costs $77"]},  # Real, but in a section that did not change.
    {"keyChanges": ["Section 12 is rewritten"]},
])
def test_a_planted_diff_claim_is_refused(planted):
    with pytest.raises(ModelCallError):
        diff(checked(FakeModel(diff_answer(**planted))))


# --- Through the rollup's own build -----------------------------------------


def _modelled(
    tmp_path, monkeypatch, *, max_usd: str = "1", prior=None, published=None, status=None, billsum=None, body=None,
    answer=None, env=None,
) -> tuple[dict, StubGemini]:
    """One run of the rollup's build; ``published`` is an earlier run's folder, and ``prior`` one of its files alone."""
    for name, value in {**ENV, "BILL_FAMILY_MODEL_MAX_USD": max_usd, "GEMINI_API_KEY": "stub",
                        "BILL_FAMILY_CONGRESSES": "119", "BILL_FAMILY_BILL_TYPES": "hr", **(env or {})}.items():
        monkeypatch.setenv(name, value)
    client = StubGemini(summary_answer=answer)
    monkeypatch.setattr(gemini, "GeminiClient", lambda *, api_key: client)
    tmp_path.mkdir(exist_ok=True)
    priors = _priors(published) if published else {
        "download_prior": prior or _no_prior, "download_members": lambda key, target: ()}
    built = bill_family.build_with_summaries(
        tmp_path, **priors, bulk_acquirer=StubBulkAcquirer(status=status),
        body_acquirer=body or StubChangedBodyAcquirer(), summary_acquirer=billsum,
    )
    return {path.stem: path for path in built}, client


def _summary_requests(client: StubGemini) -> int:
    return sum(schema == SUMMARY_ANSWER_SCHEMA for _prompt, schema in client.calls)


def test_a_spent_budget_ends_the_asking_and_keeps_the_run_and_its_rows(tmp_path, monkeypatch):
    asked, client = _modelled(tmp_path / "paid", monkeypatch, max_usd="1")
    (paid,) = pq.read_table(asked["diff_summaries"]).to_pylist()
    assert paid["model"].startswith("gemini") and client.calls

    # The next run may spend less than one request costs, and still publishes what was paid for.
    def prior(key, target):
        source = tmp_path / "paid" / key
        if source.is_file():
            target.write_bytes(source.read_bytes())
        return source.is_file()

    stopped, client = _modelled(tmp_path / "stopped", monkeypatch, max_usd="0.000001", prior=prior)
    assert client.calls == []
    assert pq.read_table(stopped["diff_summaries"]).to_pylist() == [paid]
    assert pq.read_table(stopped["section_diffs"]).num_rows == 1
    assert {row["model"] for row in pq.read_table(stopped["bill_summaries"]).to_pylist()} == {CRS_METHOD}


def test_the_rollup_never_pays_for_a_printing_crs_has_summarized(tmp_path, monkeypatch):
    tables, client = _modelled(tmp_path / "run", monkeypatch, max_usd="1")
    assert _summary_requests(client) == 0 and client.calls
    assert {row["model"] for row in pq.read_table(tables["bill_summaries"]).to_pylist()} == {CRS_METHOD}


def _without_the_passed_house_summary() -> bytes:
    """The fixture bill's status without CRS's summary of its engrossed printing, so only a model can state one."""
    status = (FIXTURES / "status-119hr6028.xml").read_bytes()
    start = status.index(b"<summary>", status.index(b"<versionCode>00"))
    return status[:start] + status[status.index(b"</summary>", start) + len(b"</summary>") :]


class _CorrectedBody(StubBodyAcquirer):
    """The engrossed printing as the publisher corrected it: the funding section now authorizes $2,000,000."""

    def acquire(self, package_id, *, max_bytes=None):
        package = super().acquire(package_id, max_bytes=max_bytes)
        if package_id != "BILLS-119hr6028eh":
            return package
        corrected = _changed_eh().replace(b"$1,400,000", b"$2,000,000")
        assert corrected != _changed_eh()
        return _Package("xml", _capture(package.body_capture.requested_url, corrected))


def _paid_then_reopened(tmp_path, monkeypatch, status) -> tuple[Path, dict[str, list[dict]]]:
    """A published run whose two model rows were paid for, and whose comparison lost an item, so it is read again."""
    tables, _client = _modelled(tmp_path / "paid", monkeypatch, status=status)
    paid = {name: [row for row in pq.read_table(tables[name]).to_pylist() if row["model"].startswith("gemini")]
            for name in ("bill_summaries", "diff_summaries")}
    assert [len(rows) for rows in paid.values()] == [1, 1]
    items = pq.read_table(tables["section_diff_items"])
    pq.write_table(items.slice(1), tables["section_diff_items"])
    return tmp_path / "paid", paid


#: The three ways a run gets no new answer: the check refuses it, the cap forbids it, or the model step is off.
NO_NEW_ANSWER: dict[str, dict[str, Any]] = {
    "refused": {"answer": GOOD_ANSWER | {"audience": "all 77 States"}},
    "unaffordable": {"max_usd": "0.000001"},
    "off": {"env": {"BILL_FAMILY_MODEL_ENRICHMENT": "0"}},
}


@pytest.mark.parametrize("why", NO_NEW_ANSWER)
@pytest.mark.parametrize("corrected, stated", [
    # The funding section is gone, so nothing differs between the printings. The model had said it was added.
    (StubBodyAcquirer, []),
    # The amount moved, so the counted row takes the pair.
    (_CorrectedBody, [STRUCTURE_METHOD]),
])
def test_a_corrected_text_withdraws_the_model_rows_written_from_the_old_one(
    tmp_path, monkeypatch, why, corrected, stated
):
    status = _without_the_passed_house_summary()
    published, _paid = _paid_then_reopened(tmp_path, monkeypatch, status)
    tables, client = _modelled(tmp_path / "corrected", monkeypatch, published=published, status=status,
                               body=corrected(), **NO_NEW_ANSWER[why])
    assert bool(client.calls) is (why == "refused")
    diffs = pq.read_table(tables["diff_summaries"]).to_pylist()
    assert [row["model"] for row in diffs] == stated
    assert "1,400,000" not in str(diffs)
    summaries = pq.read_table(tables["bill_summaries"]).to_pylist()
    assert {row["version_code"]: row["model"] for row in summaries} == {"introduced-in-house": CRS_METHOD}


@pytest.mark.parametrize("why, how", [
    *NO_NEW_ANSWER.items(),
    ("another model, unaffordable", {"max_usd": "0.000001", "env": {"GEMINI_MODEL": "a-later-model"}}),
    ("another model, off", {"env": {"GEMINI_MODEL": "a-later-model", "BILL_FAMILY_MODEL_ENRICHMENT": "0"}}),
])
@pytest.mark.parametrize("every_body", [False, True])
def test_reading_the_same_text_again_keeps_the_rows_paid_for(tmp_path, monkeypatch, why, how, every_body):
    status = _without_the_passed_house_summary()
    published, paid = _paid_then_reopened(tmp_path, monkeypatch, status)
    if every_body:  # With no sections held, both printings are captured anew as well as compared.
        shutil.rmtree(published / "bill_sections")
    tables, client = _modelled(tmp_path / "again", monkeypatch, published=published, status=status, **how)
    assert _summary_requests(client) == 0
    assert pq.read_table(tables["section_diffs"]).num_rows == 1
    for name, rows in paid.items():
        kept = [row for row in pq.read_table(tables[name]).to_pylist() if row["model"].startswith("gemini")]
        assert kept == rows, name


def test_a_printing_published_under_the_wrong_key_takes_its_model_row_with_it(tmp_path, monkeypatch):
    class Refusing(StubBodyAcquirer):
        def acquire(self, package_id, *, max_bytes=None):
            raise LookupError("nothing is served, so no printing is captured in its place")

    status = _without_the_passed_house_summary()
    published, _paid = _paid_then_reopened(tmp_path, monkeypatch, status)
    versions = pq.read_table(published / "bill_versions.parquet")
    rows = {(row["version_code"], row["source"]): row for row in versions.to_pylist()}
    introduced, engrossed = rows["introduced-in-house", "govinfo"], rows["engrossed-in-house", "govinfo"]
    engrossed |= {name: introduced[name] for name in ("label", "package_id")}
    pq.write_table(pa.Table.from_pylist(list(rows.values()), schema=versions.schema), published / "bill_versions.parquet")
    tables, _client = _modelled(tmp_path / "repaired", monkeypatch, published=published, status=status,
                                body=Refusing(), **NO_NEW_ANSWER["off"])
    summaries = pq.read_table(tables["bill_summaries"]).to_pylist()
    assert {row["version_code"]: row["model"] for row in summaries} == {"introduced-in-house": CRS_METHOD}


@pytest.mark.parametrize("supplied, requests", [(True, 0), (False, 1)])
def test_a_summary_only_billsum_states_is_read_before_any_model_is_asked(tmp_path, monkeypatch, supplied, requests):
    monkeypatch.setenv("BILL_FAMILY_BILLSUM_CONGRESSES", "119")
    stated = billsum_xml(119, "hr", 6028, [("53", "2026-06-12", "2026-06-08", "Passed House", "<p>As passed.</p>")])
    billsum = StubBillSum({(119, "hr"): {"BILLSUM-119hr6028.xml": stated}} if supplied else {})
    tables, client = _modelled(tmp_path / "run", monkeypatch, status=_without_the_passed_house_summary(),
                               billsum=billsum)
    rows = {row["version_code"]: row["model"] for row in pq.read_table(tables["bill_summaries"]).to_pylist()}
    assert _summary_requests(client) == requests
    assert rows["introduced-in-house"] == CRS_METHOD
    assert (rows["engrossed-in-house"] == CRS_METHOD) is supplied, "without BILLSUM's summary the model is asked"


# --- No test can reach the provider -----------------------------------------


@pytest.fixture(scope="module")
def a_developers_shell():
    """Keys set before the function-scoped isolation runs, as a shell that exports them does."""
    with pytest.MonkeyPatch.context() as shell:
        for name in GEMINI_KEY_ENV_VARS:
            shell.setenv(name, "an ambient key")
        yield


def test_an_ambient_key_reaches_no_test_and_no_test_holds_a_real_client(a_developers_shell):
    assert resolve_gemini_key() is None
    with pytest.raises(AssertionError, match="hermetic test"):
        gemini.GeminiClient(api_key="any")


def test_the_budgeted_client_sits_behind_spicy_docs_own_call():
    client = FakeClient({"promptTokenCount": 10, "totalTokenCount": 15})
    limit = budget()
    answer = model_call(BudgetedClient(client, limit))(model="m", prompt="p", response_schema={"type": "object"})
    assert answer.data == {"ok": True} and limit.spent_usd == Decimal(15) / 1_000_000
