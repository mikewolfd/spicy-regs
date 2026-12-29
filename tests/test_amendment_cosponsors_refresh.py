"""The scheduled ``amendment_cosponsors`` refresh: what it downloads, what it keeps, and what it refuses to publish."""

import hashlib
import json
import re
from collections.abc import Mapping
from datetime import date
from pathlib import Path
from typing import TypedDict

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs.pipelines import amendment_cosponsors as pipeline
from spicy_regs.pipelines.rollups import source_refreshes as rollups
from spicy_regs.source_evidence import CaptureEvidence
from spicy_regs.transforms import congress_scope
from spicy_regs.transforms.build_amendment_cosponsors import build_amendment_cosponsors
from tests.generation_fakes import Store
from tests.test_amendment_cosponsors import amendment, archive, bill, listed, person
from tests.test_source_refresh_rollups import generations, published

TYPES = ("hr", "s", "hjres", "sjres", "hconres", "sconres", "hres", "sres")
#: Inside the 119th Congress, after the 118th has left the default scope.
MIDTERM = date(2026, 12, 26)


class _SeedArchive(TypedDict):
    congress: int
    bill_type: str
    sha256: str
    byte_size: int
    path: Path
    url: str


def senate(congress, names, *, number=1):
    """One Senate ZIP: a bill whose single amendment lists ``names``."""
    people = [person(name, "2025-07-11", "True") for name in names]
    return archive((f"BILLSTATUS-{congress}s9.xml", bill(9, amendment(number, listed(len(people), len(people), *people),
                                                                      congress=congress), congress=congress)))


def folders(congress, names):
    empty = {kind: archive((f"BILLSTATUS-{congress}{kind}9.xml", b"<billStatus/>")) for kind in TYPES}
    return {(congress, kind): body for kind, body in (empty | {"s": senate(congress, names)}).items()}


def answer(status, body, media_type):
    """A response still to be streamed, as a real one is."""
    return httpx.Response(status, stream=httpx.ByteStream(body), headers={"content-type": media_type})


def digest(body: bytes) -> str:
    return "sha256:" + hashlib.sha256(body).hexdigest()


class World:
    """GovInfo's folders beside what the live table was built from, both served over one fake transport."""

    def __init__(self, tmp_path, monkeypatch, *, today=MIDTERM):
        self.tmp_path, self.live, self.govinfo, self.requests = tmp_path, {}, {}, []
        self.monkeypatch, self.unlinked = monkeypatch, set()
        monkeypatch.setattr(pipeline, "BULK_STATUS_FLOOR", 118)
        budget = pipeline.bulk_status_budget()
        monkeypatch.setattr(pipeline, "bulk_status_budget",
                            lambda: type(budget)(max_requests=1, max_bytes=10**7, timeout_seconds=5,
                                                 min_request_interval_seconds=0))
        monkeypatch.setattr(congress_scope, "_sleep", lambda _: None)
        monkeypatch.setattr(rollups.AmendmentCosponsorsRollup, "transport", httpx.MockTransport(self.serve))
        monkeypatch.setattr(rollups.AmendmentCosponsorsRollup, "today", today)
        monkeypatch.setattr(CaptureEvidence, "inherited_event", lambda _, event, **match: self.inherited(event, **match))
        monkeypatch.setattr(rollups.r2, "download", self.download)
        for congress in (118, 119):
            self.live |= folders(congress, [f"A{n:06}" for n in range(40)])
        self.govinfo = dict(self.live)

    def inherited(self, event, **match):
        found = re.search(r"/(\d+)/(\w+)/BILLSTATUS", match.get("source_url") or "")
        body = self.live.get((int(found[1]), found[2])) if found and event == "retained-file" else None
        return None if body is None else {"sha256": digest(body), "byte_size": len(body)}

    def table(self, folder):
        folder.mkdir(parents=True, exist_ok=True)
        archives = []
        for (congress, kind), body in sorted(self.live.items()):
            (folder / f"{congress}{kind}.zip").write_bytes(body)
            archives.append({"congress": congress, "bill_type": kind, "sha256": digest(body),
                             "path": folder / f"{congress}{kind}.zip"})
        return build_amendment_cosponsors(archives, folder)[0]

    def download(self, key, path):
        rows = pq.read_table(self.table(self.tmp_path / "live")).to_pylist()
        if key == "amendment_cosponsors.parquet":
            path.write_bytes((self.tmp_path / "live" / key).read_bytes())
            return True
        column = {"members.parquet": "bioguide_id", "amendments.parquet": "amendment_id"}[key]
        known = {row[column] for row in rows} | {"NEW0001", "120-samdt-1", "118-samdt-1"}
        pq.write_table(pa.table({column: sorted(known - self.unlinked)}), path)
        return True

    def serve(self, request):
        path = request.url.path
        self.requests.append(path)
        if "/source-evidence/blobs/sha256/" in path:
            wanted = path.rsplit("/", 1)[-1]
            return answer(200, next(b for b in self.live.values() if digest(b).endswith(wanted)), "application/zip")
        found = re.search(r"BILLSTATUS/(\d+)/(\w+)", path)
        assert found is not None
        folder = int(found[1]), found[2]
        body = self.govinfo.get(folder)
        if body is None:
            return answer(404, b"none", "text/plain")
        if isinstance(body, int):
            return answer(body, b"refused", "text/plain")
        if "/json/" not in path:
            return answer(200, body, "application/zip")
        name = f"BILLSTATUS-{folder[0]}-{folder[1]}.zip"
        return answer(200, json.dumps({"files": [{
            "name": name, "displayLabel": name, "justFileName": name, "folder": False, "mimeType": "application/zip",
            "link": f"https://www.govinfo.gov/bulkdata/BILLSTATUS/{folder[0]}/{folder[1]}/{name}",
            "formattedLastModifiedTime": "26-Dec-2026 15:08", "fileExtension": "zip", "formattedSize": "1 KB",
            "size": len(body)}]}).encode(), "application/json")

    def run(self, name="run"):
        rollups.AmendmentCosponsorsRollup(output_dir=self.tmp_path / name, skip_upload=True).run()
        return self.tmp_path / name

    def refuses(self, match, error: type[Exception] = ValueError):
        with pytest.raises(error, match=match):
            self.run()
        assert generations(self.tmp_path / "run") == []

    @property
    def downloaded(self):
        return [path.rsplit("/", 1)[-1] for path in self.requests if path.endswith(".zip")]


@pytest.fixture
def world(tmp_path, monkeypatch):
    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(tmp_path / "runner-raw"))
    monkeypatch.delenv("SPICY_REGS_CONGRESSES", raising=False)
    return World(tmp_path, monkeypatch)


def rows(output):
    return pq.read_table(next((output / "generations").iterdir()) / "amendment_cosponsors.parquet").to_pylist()


def test_nothing_is_downloaded_or_built_while_every_size_stands(world):
    assert generations(world.run()) == []
    assert world.downloaded == [] and len(world.requests) == 16


def test_only_the_changed_zip_is_downloaded_and_every_other_row_is_kept(world):
    before = pq.read_table(world.table(world.tmp_path / "before")).to_pylist()
    world.govinfo[119, "s"] = senate(119, [f"A{n:06}" for n in range(40)] + ["NEW0001"])
    output = world.run()
    assert world.downloaded == ["BILLSTATUS-119-s.zip"]
    after = rows(output)
    assert [r["bioguide_id"] for r in after if r["bioguide_id"] == "NEW0001"] == ["NEW0001"]
    old = [r for r in before if r["amendment_id"].startswith("118-")]
    assert old and [r for r in after if r["amendment_id"].startswith("118-")] == old
    _, events = published(output)
    # Every folder's ZIP is in the new evidence, so the next run can tell what this one was built from.
    assert len({e["source_url"] for e in events if e["event"] == "retained-file"}) == 16
    [refresh] = [e for e in events if e["event"] == "amendment-cosponsors-refresh"]
    assert (refresh["changed"], refresh["added"], refresh["lost"]) == ([[119, "s"]], 1, 0)


def test_a_corrected_earlier_congress_is_picked_up(world):
    world.govinfo[118, "s"] = senate(118, [f"A{n:06}" for n in range(40)] + ["NEW0001"])
    assert "NEW0001" in {r["bioguide_id"] for r in rows(world.run()) if r["amendment_id"].startswith("118-")}


def test_a_named_congress_is_read_again_whatever_its_size(world):
    world.monkeypatch.setenv("SPICY_REGS_CONGRESSES", "118")
    assert generations(world.run()) == []  # The same bytes again: nothing to publish.
    assert sorted(world.downloaded) == sorted(f"BILLSTATUS-118-{kind}.zip" for kind in TYPES)


def test_a_zip_that_lost_entries_refuses(world):
    world.govinfo[119, "s"] = senate(119, [f"A{n:06}" for n in range(25)])
    world.refuses("119 s ZIP drops 15 of 40")


def test_a_few_lost_entries_are_the_publishers_to_make(world):
    world.govinfo[119, "s"] = senate(119, [f"A{n:06}" for n in range(35)])
    assert len(rows(world.run())) == 75


def test_a_truncated_zip_refuses(world):
    world.govinfo[119, "s"] = senate(119, ["NEW0001"])[:-40]
    world.refuses("malformed")


def test_an_amendment_in_two_files_refuses(world):
    twice = bill(9, amendment(1, listed(1, 1, person("NEW0001", "2025-07-11", "True")), congress=119), congress=119)
    world.govinfo[119, "s"] = archive(("BILLSTATUS-119s9.xml", twice), ("BILLSTATUS-119s8.xml", twice.replace(
        b"<number>9<", b"<number>8<", 1)))
    world.refuses("listed by both")


@pytest.mark.parametrize(("missing", "table"), [("A000001", "members"), ("119-samdt-1", "amendments")])
def test_rows_that_no_longer_join_refuse(world, missing, table):
    world.unlinked = {missing}
    world.govinfo[119, "s"] = senate(119, [f"A{n:06}" for n in range(40)] + ["NEW0001"])
    world.refuses(f"name no row of {table}")


def test_a_row_that_changed_under_an_unchanged_zip_refuses(world, monkeypatch):
    world.govinfo[119, "s"] = senate(119, [f"A{n:06}" for n in range(40)] + ["NEW0001"])

    def drifted(archives, output_dir):
        path, counts = build_amendment_cosponsors(archives, output_dir)
        table = pq.read_table(path)
        names = ["Changed"] + table["full_name"].to_pylist()[1:]
        pq.write_table(table.set_column(table.schema.get_field_index("full_name"), "full_name", pa.array(names)), path)
        return path, counts

    monkeypatch.setattr(pipeline, "build_amendment_cosponsors", drifted)
    world.refuses("2 rows changed although their ZIP did not")


@pytest.mark.parametrize("status", [404, 503])
def test_a_folder_of_a_published_congress_that_does_not_answer_fails_the_run(world, status):
    world.govinfo[118, "hres"] = status
    world.refuses(str(status), Exception)


def test_the_120th_joins_once_whole_and_may_not_stay_missing(tmp_path, monkeypatch):
    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(tmp_path / "runner-raw"))
    monkeypatch.delenv("SPICY_REGS_CONGRESSES", raising=False)
    world = World(tmp_path, monkeypatch, today=date(2027, 1, 5))
    assert generations(world.run("absent")) == []
    opened = folders(120, ["NEW0001"])
    world.govinfo |= {folder: body for folder, body in opened.items() if folder[1] != "sjres"}
    assert generations(world.run("partial")) == []
    world.govinfo |= opened
    assert "120-samdt-1" in {r["amendment_id"] for r in rows(world.run("whole"))}

    world.govinfo = dict(world.live)
    monkeypatch.setattr(rollups.AmendmentCosponsorsRollup, "today", date(2027, 3, 1))
    with pytest.raises(Exception, match="404"):
        world.run("late")
    monkeypatch.setattr(rollups.AmendmentCosponsorsRollup, "today", date(2027, 1, 2))
    world.requests.clear()
    world.run("eve")
    assert not any("/120/" in path for path in world.requests)


@pytest.mark.parametrize(("new", "refused"), [(1, False), (2, True)])
def test_120th_rows_that_amendments_lacks_refuse_only_past_one_percent(tmp_path, monkeypatch, new, refused):
    """The cosponsors run hours after ``amendments``, so a few brand-new amendments may not link yet and publish.

    An ``amendments`` that never read the 120th would cross the limit and stop every later refresh.
    """
    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(tmp_path / "runner-raw"))
    monkeypatch.delenv("SPICY_REGS_CONGRESSES", raising=False)
    world = World(tmp_path, monkeypatch, today=date(2027, 1, 5))
    world.live |= folders(119, [f"A{n:06}" for n in range(100)])
    world.govinfo = world.live | folders(120, [f"A{n:06}" for n in range(new)])
    world.unlinked = {"120-samdt-1"}
    if refused:
        world.refuses("name no row of amendments")
    else:
        assert len(rows(world.run())) == 141


def _publish_real_prior(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    govinfo: Mapping[tuple[int, str], bytes],
    hash_only: bool = False,
):
    """Build and publish a real prior ``amendment-cosponsors`` generation plus ``members`` and ``amendments``."""
    from spicy_regs import generations as gen_mod, source_evidence
    from spicy_regs.contract_types import described_schema
    from spicy_regs.sources import publication, r2
    from spicy_regs.transforms.build_amendment_cosponsors import SCHEMA as COS_SCHEMA

    live_url = "https://published.example"
    monkeypatch.setenv("R2_PUBLIC_URL", live_url)
    monkeypatch.setenv("R2_BUCKET_NAME", "fixture")
    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(tmp_path / "seed-raw"))
    monkeypatch.delenv("SPICY_REGS_CONGRESSES", raising=False)
    monkeypatch.delenv("CLOUDFLARE_API_TOKEN", raising=False)
    monkeypatch.delenv("CLOUDFLARE_ZONE_ID", raising=False)
    monkeypatch.setattr(pipeline, "BULK_STATUS_FLOOR", 118)
    budget = pipeline.bulk_status_budget()
    monkeypatch.setattr(
        pipeline,
        "bulk_status_budget",
        lambda: type(budget)(max_requests=1, max_bytes=10**7, timeout_seconds=5, min_request_interval_seconds=0),
    )
    monkeypatch.setattr(congress_scope, "_sleep", lambda _: None)
    monkeypatch.setattr(rollups.AmendmentCosponsorsRollup, "today", MIDTERM)
    if hash_only:
        # Senate fixture ZIPs are ~9 KB while the 14 empty folders and rollup metadata blob are <5 KB,
        # matching production's mix of >50 MiB hash_only archives and <50 MiB full archives.
        monkeypatch.setattr(source_evidence, "BULK_ARCHIVE_HASH_ONLY_BYTES", 5000)

    store = Store()

    from contextlib import contextmanager

    def fake_bounded_get(url, *, allow_missing=False, **_):
        raw = store.objects.get(url.removeprefix(live_url + "/"))
        if raw is None and not allow_missing:
            raise AssertionError(f"Missing fixture object: {url}")
        return raw

    @contextmanager
    def fake_stream(method, url, **_):
        raw = store.objects.get(url.removeprefix(live_url + "/"))
        yield answer(404, b"missing", "text/plain") if raw is None else answer(200, raw, "application/octet-stream")

    monkeypatch.setattr(publication, "_bounded_get", fake_bounded_get)
    monkeypatch.setattr(publication.httpx, "stream", fake_stream)
    monkeypatch.setattr(r2, "get_r2_client", lambda: store)
    monkeypatch.setattr(r2, "require_credentials", lambda _: None)

    def serve(request):
        path = request.url.path
        requested_paths.append(path)
        if "/source-evidence/blobs/sha256/" in path:
            raw = store.objects.get(path.lstrip("/"))
            return answer(404, b"missing", "text/plain") if raw is None else answer(200, raw, "application/zip")
        found = re.search(r"BILLSTATUS/(\d+)/(\w+)", path)
        assert found is not None
        folder = int(found[1]), found[2]
        body = govinfo[folder]
        if "/json/" not in path:
            return answer(200, body, "application/zip")
        name = f"BILLSTATUS-{folder[0]}-{folder[1]}.zip"
        return answer(200, json.dumps({"files": [{
            "name": name, "displayLabel": name, "justFileName": name, "folder": False, "mimeType": "application/zip",
            "link": f"https://www.govinfo.gov/bulkdata/BILLSTATUS/{folder[0]}/{folder[1]}/{name}",
            "formattedLastModifiedTime": "26-Dec-2026 15:08", "fileExtension": "zip", "formattedSize": "1 KB",
            "size": len(body)}]}).encode(), "application/json")

    requested_paths: list[str] = []
    monkeypatch.setattr(rollups.AmendmentCosponsorsRollup, "transport", httpx.MockTransport(serve))

    # Build seed ZIPs and table, then publish members, amendments, and prior amendment-cosponsors.
    seed_dir = tmp_path / "seed"
    seed_dir.mkdir()
    seed_archives: list[_SeedArchive] = []
    for (congress, kind), body in sorted(govinfo.items()):
        zip_path = seed_dir / f"{congress}{kind}.zip"
        zip_path.write_bytes(body)
        seed_archives.append({"congress": congress, "bill_type": kind, "sha256": digest(body),
                              "byte_size": len(body), "path": zip_path,
                              "url": f"https://www.govinfo.gov/bulkdata/BILLSTATUS/{congress}/{kind}/BILLSTATUS-{congress}-{kind}.zip"})
    seed_table, _ = build_amendment_cosponsors(seed_archives, seed_dir)
    seed_rows = pq.read_table(seed_table).to_pylist()
    index = publication.empty_index()
    parent_pins: dict[str, dict[str, str | int]] = {}
    for family, col, values in (
        ("members", "bioguide_id", sorted({r["bioguide_id"] for r in seed_rows} | {"NEW0001"})),
        ("amendments", "amendment_id", sorted({r["amendment_id"] for r in seed_rows})),
    ):
        fam_dir = tmp_path / f"fam-{family}"
        fam_dir.mkdir()
        pq.write_table(pa.table({col: values}), fam_dir / f"{family}.parquet")
        fam_ev = CaptureEvidence(fam_dir / "ev", family)
        fam_ev.event("seed", note=family)
        fam_ev.seal(outcome="build-complete")
        fam_ev.finish()
        art = gen_mod.build_generation(
            fam_dir / "generation",
            family=family,
            files=[fam_dir / f"{family}.parquet"],
            expected_keys=(f"{family}.parquet",),
            schemas={family: described_schema(pa.schema([(col, pa.string())]))},
            inputs=fam_ev.inputs(),
        )
        index = publication.publish_generation(
            fam_dir / "generation", client=store, bucket="fixture", prior_index=index,
            evidence_directories=(fam_ev.artifact_dir,),
        )
        member = index["families"][family]["tables"][f"{family}.parquet"]
        parent_pins[f"{family}.parquet"] = {
            "sha256": member["sha256"],
            "byteSize": member["byteSize"],
            "family": family,
            "artifactDigest": art.pin.artifact_digest,
        }

    # Publish the prior amendment-cosponsors generation with real evidence and real parents.
    cos_dir = tmp_path / "seed-cos"
    cos_ev = CaptureEvidence(cos_dir / "ev", pipeline.FAMILY)
    for archive_item in seed_archives:
        cos_ev.retain_file(
            archive_item["path"], stage=pipeline.STAGE, raw_source=True,
            original_location=archive_item["url"], source_url=archive_item["url"],
        )
    cos_ev.event(pipeline.BUILD_EVENT, congresses=[118, 119])
    cos_ev.seal(outcome="build-complete")
    cos_ev.finish()
    gen_mod.build_generation(
        cos_dir / "generation",
        family=pipeline.FAMILY,
        files=[seed_table],
        expected_keys=(f"{pipeline.TABLE}.parquet",),
        schemas={pipeline.TABLE: described_schema(COS_SCHEMA)},
        inputs=cos_ev.inputs(),
        parents=parent_pins,
        read_snapshot=index,
    )
    index = publication.publish_generation(
        cos_dir / "generation", client=store, bucket="fixture", prior_index=index,
        evidence_directories=(cos_ev.artifact_dir,),
    )
    store.writes.clear()
    requested_paths.clear()
    return store, index, requested_paths, cos_ev.artifact_dir


def _publish_amendments(tmp_path, store, index, amendment_ids, *, subdir="fam-amendments-v2"):
    """Publish a new ``amendments`` generation into ``store`` and return the updated index."""
    from spicy_regs import generations as gen_mod
    from spicy_regs.contract_types import described_schema
    from spicy_regs.sources import publication

    fam_dir = tmp_path / subdir
    fam_dir.mkdir()
    pq.write_table(pa.table({"amendment_id": sorted(amendment_ids)}), fam_dir / "amendments.parquet")
    fam_ev = CaptureEvidence(fam_dir / "ev", "amendments")
    fam_ev.event("seed", note="amendments-update")
    fam_ev.seal(outcome="build-complete")
    fam_ev.finish()
    gen_mod.build_generation(
        fam_dir / "generation",
        family="amendments",
        files=[fam_dir / "amendments.parquet"],
        expected_keys=("amendments.parquet",),
        schemas={"amendments": described_schema(pa.schema([("amendment_id", pa.string())]))},
        inputs=fam_ev.inputs(),
    )
    return publication.publish_generation(
        fam_dir / "generation", client=store, bucket="fixture", prior_index=index,
        evidence_directories=(fam_ev.artifact_dir,),
    )


def test_unchanged_rerun_against_real_prior_generation_does_not_republish(tmp_path, monkeypatch):
    """Verification-only join reads keep spec.parents empty so unchanged nights never republish (#608)."""
    from spicy_regs.sources import publication

    govinfo = folders(118, [f"A{n:06}" for n in range(40)]) | folders(119, [f"A{n:06}" for n in range(40)])
    store, index, requested_paths, _ = _publish_real_prior(tmp_path, monkeypatch, govinfo=govinfo)

    # Night 1: real rollup run with one changed ZIP checks joins without recording members/amendments as parents.
    govinfo[119, "s"] = senate(119, [f"A{n:06}" for n in range(40)] + ["NEW0001"])
    run1_dir = tmp_path / "change-run"
    rollups.AmendmentCosponsorsRollup(output_dir=run1_dir, skip_upload=False).run()
    assert len(generations(run1_dir)) == 1
    index = publication.parse_index(store.objects[publication.INDEX_V2_KEY])
    prefix = index["families"][pipeline.FAMILY]["prefix"].rstrip("/")
    prior_root = json.loads(store.objects[f"{prefix}/artifact.json"])
    assert prior_root["spec"].get("parents", {}) == {}

    # Advance amendments.parquet overnight (matching rollup-amendments.yml running before cosponsors).
    _publish_amendments(
        tmp_path, store, index,
        {"118-samdt-1", "119-samdt-1", "119-samdt-2"},
    )
    store.writes.clear()
    requested_paths.clear()
    before_objects = dict(store.objects)

    # Night 2: no ZIP changed even though amendments.parquet moved; must build 0 generations and write nothing.
    run2_dir = tmp_path / "unchanged-run"
    rollups.AmendmentCosponsorsRollup(output_dir=run2_dir, skip_upload=False).run()
    assert generations(run2_dir) == []
    assert store.writes == []
    assert store.objects == before_objects
    assert not any(path.endswith(".zip") for path in requested_paths)


def test_hash_only_prior_zips_refetch_without_public_blobs_and_track_replaced_folder(tmp_path, monkeypatch):
    """Real >50 MiB hash_only receipts (resolved_url, no source_url, no R2 blob) refresh cleanly (#608)."""
    from spicy_regs.sources import publication

    govinfo = folders(118, [f"A{n:06}" for n in range(40)]) | folders(119, [f"A{n:06}" for n in range(40)])
    store, index, requested_paths, prior_ev_dir = _publish_real_prior(
        tmp_path, monkeypatch, govinfo=govinfo, hash_only=True
    )
    prior_events = [json.loads(line) for line in (prior_ev_dir / "journal.jsonl").read_text().splitlines()]
    retained = [e for e in prior_events if e["event"] == "retained-file" and e["stage"] == pipeline.STAGE]
    assert len(retained) == 16
    hash_only_events = [e for e in retained if e["evidence_policy"] == "hash_only"]
    full_events = [e for e in retained if e["evidence_policy"] == "full"]
    assert len(hash_only_events) == 2 and len(full_events) == 14
    assert all(
        e["body_retained"] is False and "source_url" not in e and "resolved_url" in e for e in hash_only_events
    )
    hash_only_blobs = {"source-evidence/blobs/sha256/" + e["sha256"].removeprefix("sha256:") for e in hash_only_events}
    assert hash_only_blobs.isdisjoint(store.objects)

    # Simulate a fresh hosted runner with an empty raw store and one changed hash_only ZIP (119-s).
    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(tmp_path / "fresh-runner-raw"))
    govinfo[119, "s"] = senate(119, [f"A{n:06}" for n in range(40)] + ["NEW0001"])
    run_dir = tmp_path / "refresh-run"
    rollups.AmendmentCosponsorsRollup(output_dir=run_dir, skip_upload=False).run()

    # The unchanged hash_only 118-s ZIP must NOT be requested from public R2 blobs; full siblings still restore.
    assert not any(path.lstrip("/") in hash_only_blobs for path in requested_paths)
    assert any("/source-evidence/blobs/sha256/" in path for path in requested_paths)
    after = rows(run_dir)
    assert "NEW0001" in {r["bioguide_id"] for r in after if r["amendment_id"].startswith("119-")}
    assert len([r for r in after if r["amendment_id"].startswith("118-")]) == 40
    new_index = publication.parse_index(store.objects[publication.INDEX_V2_KEY])
    assert new_index["families"][pipeline.FAMILY]["artifactDigest"] != index["families"][pipeline.FAMILY]["artifactDigest"]
    assert hash_only_blobs.isdisjoint(store.objects)
    (ev_dir,) = run_dir.glob("source-evidence/*/artifact")
    events = [json.loads(line) for line in (ev_dir / "journal.jsonl").read_text().splitlines()]
    [refresh] = [e for e in events if e["event"] == "amendment-cosponsors-refresh"]
    assert (refresh["changed"], refresh["added"], refresh["lost"]) == ([[119, "s"]], 1, 0)


def test_fetch_archives_retries_transient_transport_error(tmp_path, monkeypatch):
    """Shared delayed retry helper recovers transient errors in amendment_cosponsors.fetch_archives (#610)."""
    from spicy_regs.transforms.congress_scope import GOVINFO_TRANSIENT_RETRY_DELAYS_SECONDS

    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(tmp_path / "raw"))
    body = senate(119, ["NEW0001"])
    attempts = 0
    waits: list[float] = []

    def serve(request):
        nonlocal attempts
        attempts += 1
        if attempts <= 4:
            raise httpx.ConnectError("transient drop")
        return answer(200, body, "application/zip")

    evidence = CaptureEvidence(tmp_path / "ev", pipeline.FAMILY)
    monkeypatch.setattr("spicy_docs.transport.retry.time.sleep", lambda _: None)
    fetched = pipeline.fetch_archives(
        evidence, [(119, "s")], transport=httpx.MockTransport(serve), sleep=waits.append
    )
    evidence.finish()
    assert fetched[119, "s"]["sha256"] == digest(body)
    assert attempts == 5
    assert waits == [GOVINFO_TRANSIENT_RETRY_DELAYS_SECONDS[0]]
