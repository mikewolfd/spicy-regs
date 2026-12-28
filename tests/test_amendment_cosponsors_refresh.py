"""The scheduled ``amendment_cosponsors`` refresh: what it downloads, what it keeps, and what it refuses to publish."""

from datetime import date
import hashlib
import json
import re

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs.pipelines import amendment_cosponsors as pipeline
from spicy_regs.pipelines.rollups import source_refreshes as rollups
from spicy_regs.source_evidence import CaptureEvidence
from spicy_regs.transforms.build_amendment_cosponsors import build_amendment_cosponsors
from tests.test_amendment_cosponsors import amendment, archive, bill, listed, person
from tests.test_source_refresh_rollups import generations, published

TYPES = ("hr", "s", "hjres", "sjres", "hconres", "sconres", "hres", "sres")
#: Inside the 119th Congress, after the 118th has left the default scope.
MIDTERM = date(2026, 12, 26)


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


def digest(body):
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
