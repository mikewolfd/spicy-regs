"""Offline walks of the installed Senate treaty and GovInfo sitemap readers."""

from __future__ import annotations

import hashlib
import json
from datetime import date
from pathlib import Path

import httpx
import pyarrow.parquet as pq
import pytest
from spicy_docs.reading.paged_json import PagedJsonSourceError
from spicy_docs.sources.congress.record_speeches import PARSER_PIN
from spicy_docs.sources.govinfo.sitemaps import SitemapError

from spicy_regs.pipelines.historical_congress import main
from spicy_regs.transforms.build_congress_treaties import SCHEMAS, build_congress_treaties
from spicy_regs.transforms.build_crec_sitemap_plan import build_crec_sitemap_plan

OBSERVED = "2026-12-20T12:00:00Z"
LIST = "https://api.congress.gov/v3/treaty/118"
PART = LIST + "/9/A"
ACTIONS = PART + "/actions?format=json&limit=2"
GPO = "https://www.govinfo.gov"
DAILY = "CREC-2025-03-11"
EXTRA = DAILY + "-i46"
DAY = date(2025, 3, 11)


def _sha(body: bytes) -> str:
    return "sha256:" + hashlib.sha256(body).hexdigest()


class Replay(httpx.BaseTransport):
    """Only exact fixture URLs resolve. Use the wheel's local replay path and original capture time."""

    def __init__(self, responses: dict[str, bytes | dict | int]):
        self.responses = responses
        self.urls = []

    def replay_response(self, request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        assert request.method == "GET" and url not in self.urls
        self.urls.append(url)
        if request.url.host == "www.govinfo.gov":
            assert not request.url.query
            assert "X-Api-Key" not in request.headers and "Authorization" not in request.headers
        response = self.responses[url]
        if isinstance(response, int):
            return httpx.Response(response, request=request, stream=httpx.ByteStream(b"Unavailable"))
        body = json.dumps(response).encode() if isinstance(response, dict) else response
        return httpx.Response(
            200,
            request=request,
            stream=httpx.ByteStream(body),
            headers={"Content-Type": "application/json" if isinstance(response, dict) else "application/xml"},
            extensions={"spicy_docs_retained_observed_at": OBSERVED},
        )


def _treaty_pages() -> dict:
    parent = {"congressReceived": 118, "number": 9}
    other = {"congressReceived": 118, "number": 2}
    later = {"congressReceived": 118, "number": 12}
    second = LIST + "?format=json&limit=2&offset=1"
    early = {"actionDate": "2023-02-04", "text": "Referred to committee.", "type": "Referral"}
    return {
        LIST + "?format=json&limit=2": {
            "treaties": [{**parent, "parts": {"count": 1, "urls": [{"url": PART + "?format=json"}]}}],
            "pagination": {"count": 3, "next": second},
        },
        second: {"treaties": [later, other], "pagination": {"count": 3}},
        LIST + "/12?format=json": {"treaty": [{**later, "transmittedDate": "2024-01-06"}]},
        LIST + "/12/actions?format=json&limit=2": {
            "actions": [
                {"actionDate": "2024-01-06T12:00:00.250Z", "text": "Referred."},
                {"actionDate": "2024-01-06T12:00:00Z", "text": "Received."},
            ],
            "pagination": {"count": 2},
        },
        LIST + "/9?format=json": {"treaty": [{**parent, "transmittedDate": "2023-02-02"}]},
        LIST + "/9/actions?format=json&limit=2": {"actions": [], "pagination": {"count": 0}},
        LIST + "/2?format=json": {
            "treaty": [{**other, "transmittedDate": "2023-01-06", "countriesParties": [], "actions": {"count": 0}}]
        },
        LIST + "/2/actions?format=json&limit=2": {"actions": [], "pagination": {"count": 0}},
        PART + "?format=json": {
            "treaty": [
                {
                    **parent,
                    "suffix": "A",
                    "transmittedDate": "2023-02-02T00:00:00Z",
                    "resolutionDate": "2024-03-05",
                    "inForceDate": "2024-05-01",
                    "congressConsidered": 118,
                    "resolutionText": "Agreed to.",
                    "topic": "Fisheries",
                    "titles": [{"title": "Fisheries agreement"}],
                    "countriesParties": [{"name": "United States"}, {"name": "Canada"}],
                    "indexTerms": [{"name": "Conservation"}],
                    "actions": {"count": 4, "url": PART + "/actions"},
                }
            ]
        },
        ACTIONS: {
            "actions": [{"actionDate": "2024-03-05", "text": "Vote.", "actionCode": "V"}, early],
            "pagination": {"count": 4, "next": ACTIONS + "&offset=2"},
        },
        ACTIONS + "&offset=2": {
            "actions": [{"actionDate": "2023-02-04", "text": "Read."}, early],
            "pagination": {"count": 4},
        },
    }


def _build_treaties(directory: Path, pages: dict) -> tuple[Path, Path]:
    replay = Replay(pages)
    results = build_congress_treaties(directory, congress=118, limit=2, api_key="offline-fixture", transport=replay)
    assert set(replay.urls) == set(pages)
    return results


def test_treaties_follow_parts_and_pages_with_exact_chronological_action_locators(tmp_path: Path, monkeypatch):
    pages = _treaty_pages()
    paths = _build_treaties(tmp_path / "first", pages)
    monkeypatch.setenv("CONGRESS_API_KEY", "offline-fixture")
    main(
        ["treaties", "--congress", "118", "--limit", "2", "--output-dir", str(tmp_path / "again")],
        transport=Replay(pages),
    )
    assert all(path.read_bytes() == (tmp_path / "again" / path.name).read_bytes() for path in paths)
    assert [path.name for path in paths] == ["treaties.parquet", "treaty_actions.parquet"]
    for path in paths:
        assert pq.read_schema(path) == SCHEMAS[path.stem]

    other, parent, part, later = pq.read_table(paths[0]).to_pylist()
    assert [row["treaty_id"] for row in (other, parent, part, later)] == ["118-2", "118-9", "118-9-A", "118-12"]
    assert other["countries_json"] == "[]" and parent["countries_json"] is None
    assert parent["resolution_date"] is None and parent["action_count"] == 0
    assert parent["reported_action_count"] is None and len(json.loads(parent["action_pages_json"])) == 1
    assert json.loads(other["discovery_locator_json"])["page_index"] == 1
    assert json.loads(part["discovery_locator_json"])["url"] == LIST + "?format=json&limit=2"
    assert (part["congress"], part["treaty_number"], part["suffix"]) == (118, 9, "A")
    assert (part["transmitted_date"], part["resolution_date"]) == ("2023-02-02T00:00:00Z", "2024-03-05")
    assert part["topic"] == "Fisheries" and json.loads(part["countries_json"]) == ["United States", "Canada"]
    detail_url = PART + "?format=json"
    assert json.loads(part["source_locator_json"]) == {
        "url": detail_url,
        "response_sha256": _sha(json.dumps(pages[detail_url]).encode()),
        "observed_at": OBSERVED,
        "page_index": 0,
        "row_index": 0,
    }
    assert [page["url"] for page in json.loads(part["action_pages_json"])] == [ACTIONS, ACTIONS + "&offset=2"]

    all_actions = pq.read_table(paths[1]).to_pylist()
    actions = [action for action in all_actions if action["treaty_id"] == part["treaty_id"]]
    assert [(row["treaty_id"], row["action_sequence"], row["text"]) for row in all_actions[4:]] == [
        ("118-12", 1, "Received."),
        ("118-12", 2, "Referred."),
    ]
    assert len(actions) == part["action_count"] == part["reported_action_count"] == 4
    assert len({action["action_id"] for action in actions}) == 4
    assert [row["action_sequence"] for row in actions] == [1, 2, 3, 4]
    assert [row["text"] for row in actions] == ["Referred to committee.", "Read.", "Referred to committee.", "Vote."]
    assert actions[-1]["action_code"] == "V" and actions[0]["action_type"] == "Referral"
    for action, (page, pos) in zip(actions, [(0, 1), (1, 0), (1, 1), (0, 0)], strict=True):
        url = ACTIONS if page == 0 else ACTIONS + "&offset=2"
        assert action["treaty_id"] == part["treaty_id"]
        assert action["action_date"] == pages[url]["actions"][pos]["actionDate"]
        assert json.loads(action["source_locator_json"]) == {
            "url": url,
            "response_sha256": _sha(json.dumps(pages[url]).encode()),
            "observed_at": OBSERVED,
            "page_index": page,
            "row_index": pos,
        }


@pytest.mark.parametrize(
    ("field", "reason"),
    [
        ("number", "number"),
        ("transmittedDate", "transmittedDate"),
        ("text", "action text"),
        ("next", "record counts differ|Incomplete treaty action history"),
    ],
)
def test_missing_treaty_fields_or_truncated_actions_leave_no_snapshot(tmp_path: Path, field: str, reason: str):
    pages = _treaty_pages()
    if field == "next":
        del pages[ACTIONS]["pagination"][field]
    elif field == "text":
        del pages[ACTIONS + "&offset=2"]["actions"][0][field]
    else:
        del pages[PART + "?format=json"]["treaty"][0][field]
    with pytest.raises(PagedJsonSourceError, match=reason):
        _build_treaties(tmp_path, pages)
    assert not list(tmp_path.glob("*.parquet"))


def _maps(collection: str, year: int, packages: list[str]) -> dict:
    namespace = "http://www.sitemaps.org/schemas/sitemap/0.9"
    index = f"{GPO}/sitemap/{collection}_sitemap_index.xml"
    annual = f"{GPO}/sitemap/{collection}_{year}_sitemap.xml"
    skipped = f"{GPO}/sitemap/{collection}_{year - 1}_sitemap.xml"
    entries = "".join(f"<url><loc>{GPO}/app/details/{pkg}</loc><lastmod>2026-01-01</lastmod></url>" for pkg in packages)
    return {
        index: (
            f'<sitemapindex xmlns="{namespace}"><sitemap><loc>{annual}</loc></sitemap>'
            f"<sitemap><loc>{skipped}</loc></sitemap></sitemapindex>"
        ).encode(),
        annual: f'<urlset xmlns="{namespace}">{entries}</urlset>'.encode(),
    }


def _mods(package: str, *renditions: tuple[str, str]) -> bytes:
    items = []
    for granule, fmt in renditions:
        folder = "html" if fmt == "htm" else "pdf"
        url = f"{GPO}/content/pkg/{package}/{folder}/{granule}.{fmt}"
        items.append(
            f'<relatedItem type="constituent"><extension><accessId>{granule}</accessId></extension>'
            f'<location><url access="raw object">{url}</url></location></relatedItem>'
        )
    return (
        f'<mods xmlns="http://www.loc.gov/mods/v3"><extension><accessId>{package}</accessId></extension>'
        + "".join(items)
        + "</mods>"
    ).encode()


def _daily_pages() -> dict:
    return {
        **_maps("CREC", 2025, [EXTRA, "CREC-2025-03-12", DAILY]),
        f"{GPO}/metadata/pkg/{DAILY}/mods.xml": _mods(
            DAILY, (DAILY + "-pt1-PgS1677-4", "htm"), (DAILY + "-pt1-PgH33", "pdf")
        ),
        f"{GPO}/metadata/pkg/{EXTRA}/mods.xml": _mods(EXTRA, (DAILY + "-pt1-PgS1677-4", "htm")),
    }


def test_keyless_daily_plan_preserves_same_day_issues_and_only_advertised_formats(tmp_path: Path):
    pages = _daily_pages()
    replay = Replay(pages)
    paths = build_crec_sitemap_plan(tmp_path, first=DAY, last=DAY, max_requests=4, transport=replay)
    assert set(replay.urls) == set(pages)
    assert set(tmp_path.iterdir()) == set(paths)
    main(
        [
            "record-plan",
            "--first",
            DAY.isoformat(),
            "--last",
            DAY.isoformat(),
            "--max-requests",
            "4",
            "--output-dir",
            str(tmp_path / "again"),
        ],
        transport=Replay(pages),
    )
    assert all(path.read_bytes() == (tmp_path / "again" / path.name).read_bytes() for path in paths)
    plan = json.loads(paths[0].read_bytes())
    assert paths[0].name == "crec_issues.json" and paths[1].name == plan["granules_file"]
    assert plan["record_speeches_parser_pin"] == PARSER_PIN
    assert plan["index_sha256"] == _sha(pages[f"{GPO}/sitemap/CREC_sitemap_index.xml"])
    annual = f"{GPO}/sitemap/CREC_2025_sitemap.xml"
    assert plan["annual_sitemaps"] == {annual: _sha(pages[annual])}
    assert plan["granules_sha256"] == _sha(paths[1].read_bytes())
    assert [
        (i["package_id"], i["issue_date"], i["granule_count"], i["speech_candidate_count"]) for i in plan["issues"]
    ] == [(DAILY, DAY.isoformat(), 2, 1), (EXTRA, DAY.isoformat(), 1, 1)]
    daily, pdf, extra = [json.loads(line) for line in paths[1].read_text().splitlines()]
    assert [row["ordinal"] for row in (daily, pdf, extra)] == [0, 1, 0]
    assert pdf["html_url"] is None and pdf["pdf_url"].endswith("PgH33.pdf") and pdf["speech_input"] == "no_html"
    for row, issue in zip([daily, extra], plan["issues"], strict=True):
        package = issue["package_id"]
        granule = DAILY + "-pt1-PgS1677-4"
        assert row["package_id"] == package and row["granule_id"] == granule and row["speech_input"] == "candidate"
        assert row["html_url"] == f"{GPO}/content/pkg/{package}/html/{granule}.htm"
        assert (
            row["pdf_url"] is None and row["granule_mods_url"] == f"{GPO}/metadata/granule/{package}/{granule}/mods.xml"
        )
        assert row["package_mods_url"] == issue["package_mods_url"] == f"{GPO}/metadata/pkg/{package}/mods.xml"
        assert row["package_mods_sha256"] == issue["package_mods_sha256"] == _sha(pages[row["package_mods_url"]])


def test_keyless_bound_volumes_keep_year_without_guessing_issue_date_or_speech_input(tmp_path: Path):
    package = "CRECB-1980-pt1"
    pages = _maps("CRECB", 1980, [package])
    pages[f"{GPO}/metadata/pkg/{package}/mods.xml"] = _mods(package, (package + "-Pg123", "htm"))
    issues, granules = build_crec_sitemap_plan(
        tmp_path,
        collection="CRECB",
        first=date(1980, 1, 1),
        last=date(1980, 12, 31),
        max_requests=3,
        transport=Replay(pages),
    )
    plan = json.loads(issues.read_bytes())
    assert plan["index_url"] == f"{GPO}/sitemap/CRECB_sitemap_index.xml"
    [issue] = plan["issues"]
    assert issue["sitemap_year"] == 1980 and issue["issue_date"] is None
    assert issue["speech_candidate_count"] == 0 and json.loads(granules.read_bytes())["speech_input"] == "bound_edition"


def test_empty_day_keeps_discovery_evidence(tmp_path: Path):
    pages = _maps("CREC", 2025, ["CREC-2025-03-12"])
    issues, granules = build_crec_sitemap_plan(tmp_path, first=DAY, last=DAY, max_requests=2, transport=Replay(pages))
    plan = json.loads(issues.read_bytes())
    assert plan["issues"] == [] and plan["annual_sitemaps"] and granules.read_bytes() == b""


@pytest.mark.parametrize(
    ("url", "failure", "reason"),
    [
        (f"{GPO}/sitemap/CREC_sitemap_index.xml", 404, "404"),
        (f"{GPO}/sitemap/CREC_2025_sitemap.xml", b"<urlset", "sitemap"),
        (f"{GPO}/metadata/pkg/{EXTRA}/mods.xml", 404, "404"),
        (f"{GPO}/metadata/pkg/{EXTRA}/mods.xml", _mods(DAILY), "requested package"),
    ],
)
def test_failed_record_walk_preserves_previous_plan(tmp_path: Path, url: str, failure: int | bytes, reason: str):
    pages = _daily_pages()
    pages[url] = failure
    previous = build_crec_sitemap_plan(
        tmp_path, first=DAY, last=DAY, max_requests=2, transport=Replay(_maps("CREC", 2025, []))
    )
    expected = {path: path.read_bytes() for path in previous}
    with pytest.raises(SitemapError, match=reason):
        build_crec_sitemap_plan(tmp_path, first=DAY, last=DAY, max_requests=4, transport=Replay(pages))
    assert {path: path.read_bytes() for path in tmp_path.iterdir()} == expected


def test_record_budget_exhaustion_cannot_publish_a_partial_issue_list(tmp_path: Path):
    with pytest.raises(SitemapError, match="budget"):
        build_crec_sitemap_plan(tmp_path, first=DAY, last=DAY, max_requests=3, transport=Replay(_daily_pages()))
    assert not list(tmp_path.iterdir())


def test_failed_final_rename_keeps_the_previous_plan_and_exposes_no_half_treaty_pair(tmp_path: Path, monkeypatch):
    issues, granules = build_crec_sitemap_plan(
        tmp_path, first=DAY, last=DAY, max_requests=4, transport=Replay(_daily_pages())
    )
    prior = issues.read_bytes()
    snapshot = tmp_path / "snapshot"
    replace = Path.replace

    def fail_install(path, target):
        if target in (issues, snapshot):
            raise OSError("interrupted install")
        return replace(path, target)

    monkeypatch.setattr(Path, "replace", fail_install)
    with pytest.raises(OSError, match="interrupted install"):
        build_crec_sitemap_plan(
            tmp_path, first=DAY, last=DAY, max_requests=2, transport=Replay(_maps("CREC", 2025, []))
        )
    assert issues.read_bytes() == prior and _sha(granules.read_bytes()) == json.loads(prior)["granules_sha256"]
    with pytest.raises(OSError, match="interrupted install"):
        _build_treaties(snapshot, _treaty_pages())
    assert not snapshot.exists()
