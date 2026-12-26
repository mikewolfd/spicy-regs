"""``amendment_cosponsors``: every entry the retained BILLSTATUS ZIPs list, and what refuses to become a partial table."""

from datetime import UTC, date, datetime
import hashlib
import io
import json
import zipfile

import duckdb
import pyarrow.parquet as pq
import pytest

from spicy_regs.pipelines import amendment_cosponsors as pipeline
from spicy_regs.transforms.build_amendment_cosponsors import SCHEMA, build_amendment_cosponsors
from spicy_regs import local_publication


def person(bioguide, day, original, withdrawn=None):
    end = f"<sponsorshipWithdrawnDate>{withdrawn}</sponsorshipWithdrawnDate>" if withdrawn else ""
    return (f"<item><bioguideId>{bioguide}</bioguideId><fullName>Sen. {bioguide}</fullName><party>R</party>"
            f"<state>KS</state><sponsorshipDate>{day}</sponsorshipDate>"
            f"<isOriginalCosponsor>{original}</isOriginalCosponsor>{end}</item>")


def amendment(number, cosponsors="", kind="SAMDT", congress=118):
    return (f"<amendment><number>{number}</number><congress>{congress}</congress><type>{kind}</type>"
            f"<updateDate>2024-07-30T15:45:34Z</updateDate><sponsors><item><bioguideId>SPONSOR</bioguideId></item>"
            f"</sponsors>{cosponsors}</amendment>")


def listed(active, total, *people):
    return (f"<cosponsors><countIncludingWithdrawnCosponsors>{total}</countIncludingWithdrawnCosponsors>"
            f"<count>{active}</count>{''.join(people)}</cosponsors>")


def bill(number, *amendments, kind="S", congress=118):
    return (f"<billStatus>\n<version>3.0.0</version>\n<bill><number>{number}</number><type>{kind}</type>"
            f"<congress>{congress}</congress><cosponsors>{person('BILLONLY', '2024-01-01', 'True')}</cosponsors>"
            f"<amendments>\n{chr(10).join(amendments)}\n</amendments></bill></billStatus>").encode()


def archive(*members):
    stream = io.BytesIO()
    with zipfile.ZipFile(stream, "w") as target:
        for name, body in members:
            target.writestr(name, body)
    return stream.getvalue()


# The shapes of 118-samdt-2287 (one senator twice), 110-samdt-242 (a total one above the names) and an unlisted one.
TWICE = amendment(2287, listed(2, 3, person("M000934", "2024-07-11", "True"), person("B001310", "2024-07-23", "False"),
                                person("M000934", "2024-07-23", "False", "2024-07-30")))
SHORT = amendment(242, listed(2, 3, person("A000001", "2024-07-11", "True"),
                              person("B000002", "2024-07-11", "True", "2024-07-12")))
S_ZIP = archive(("BILLSTATUS-118s4638.xml", bill(4638, TWICE, SHORT, amendment(3))))


def write(tmp_path, body, *, congress=118, bill_type="s"):
    digest = hashlib.sha256(body).hexdigest()
    path = tmp_path / "raw/objects/sha256" / digest[:2] / digest
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(body)
    return {"congress": congress, "bill_type": bill_type, "sha256": "sha256:" + digest, "byte_size": len(body),
            "path": path}


def rows(path):
    return pq.read_table(path).to_pylist()


def test_every_listed_entry_is_one_row_and_nothing_is_reconciled(tmp_path):
    path, counts = build_amendment_cosponsors([write(tmp_path, S_ZIP)], tmp_path)
    assert pq.read_schema(path).equals(SCHEMA)
    got = rows(path)
    assert [(r["amendment_id"], r["item_ordinal"], r["bioguide_id"], r["withdrawal_date"], r["is_original"],
             r["stated_count"], r["stated_count_including_withdrawn"]) for r in got] == [
        ("118-samdt-242", 1, "A000001", None, True, 2, 3),
        ("118-samdt-242", 2, "B000002", date(2024, 7, 12), True, 2, 3),
        ("118-samdt-2287", 1, "M000934", None, True, 2, 3),
        ("118-samdt-2287", 2, "B001310", None, False, 2, 3),
        ("118-samdt-2287", 3, "M000934", date(2024, 7, 30), False, 2, 3),
    ]
    assert counts == {"rows": 5, "withdrawn": 2, "amendment_lists": {"samdt": {"absent": 1, "listed": 2}}}
    assert got[0]["xml_update"] == datetime(2024, 7, 30, 15, 45, 34, tzinfo=UTC)


def test_each_row_locates_its_entry_in_the_original(tmp_path):
    source = write(tmp_path, S_ZIP)
    path, _ = build_amendment_cosponsors([source], tmp_path)
    for row in rows(path):
        assert row["source_sha256"] == source["sha256"]
        body = zipfile.ZipFile(source["path"]).read(row["zip_member"])
        assert row["xml_sha256"] == "sha256:" + hashlib.sha256(body).hexdigest()
        line = body.split(b"\n")[row["amendment_start_line"] - 1]
        assert line.startswith(f"<amendment><number>{row['amendment_id'].split('-')[2]}<".encode())


def test_a_house_list_stating_zero_is_counted_apart_from_no_list(tmp_path):
    zero = "<cosponsors><totalCount>0</totalCount><currentCount>0</currentCount></cosponsors>"
    house = archive(("BILLSTATUS-118hr1.xml", bill(1, amendment(1, zero, "HAMDT"), amendment(2, "", "HAMDT"), kind="HR")))
    _, counts = build_amendment_cosponsors(
        [write(tmp_path, house, bill_type="hr"), write(tmp_path, S_ZIP)], tmp_path)
    assert counts["amendment_lists"]["hamdt"] == {"absent": 1, "empty": 1}
    assert counts["rows"] == 5


@pytest.mark.parametrize(("members", "message"), [
    # Two files listing one amendment are two versions of its list.
    ([("BILLSTATUS-118s4638.xml", bill(4638, TWICE)), ("BILLSTATUS-118s5.xml", bill(5, TWICE))], "listed by both"),
    ([("BILLSTATUS-118s5.xml", bill(5, amendment(1, listed(1, 1, person("A", "2024-07", "True")))))], "cannot type"),
    ([("BILLSTATUS-118s5.xml", bill(5, amendment(1, listed(1, 1, person("A", "2024-07-01", "Maybe")))))], "cannot type"),
    ([("BILLSTATUS-118s6.xml", bill(5, TWICE))], "BILLSTATUS-118s6.xml"),
    ([("BILLSTATUS-118s5.xml", bill(5, amendment(1)))], "no amendment cosponsor"),
])
def test_an_original_that_cannot_be_read_whole_refuses(tmp_path, members, message):
    with pytest.raises(ValueError, match=message):
        build_amendment_cosponsors([write(tmp_path, archive(*members))], tmp_path)


def test_changed_bytes_refuse(tmp_path):
    source = write(tmp_path, S_ZIP)
    source["path"].write_bytes(S_ZIP + b" ")
    with pytest.raises(ValueError, match="differs from its digest"):
        build_amendment_cosponsors([source], tmp_path)


def selection(tmp_path):
    archives = [write(tmp_path, S_ZIP if kind == "s" else archive((f"BILLSTATUS-118{kind}9.xml", b"<billStatus/>")),
                      bill_type=kind)
                for kind in ("hr", "s", "hjres", "sjres", "hconres", "sconres", "hres", "sres")]
    return {"archives": [{key: value for key, value in item.items() if key != "path"} for item in archives]}


def test_a_selection_must_hold_each_folder_of_a_congress_once(tmp_path):
    whole = selection(tmp_path)
    assert len(pipeline.selected_archives(whole)) == 8
    with pytest.raises(ValueError, match="lacks folders of Congress 118: hr"):
        pipeline.selected_archives({"archives": whole["archives"][1:]})
    with pytest.raises(ValueError, match="selected twice"):
        pipeline.selected_archives({"archives": whole["archives"] + whole["archives"][:1]})
    with pytest.raises(ValueError, match="no BILLSTATUS archive"):
        pipeline.selected_archives({"archives": []})


def test_the_command_seals_a_generation_that_rebuilds_byte_for_byte(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("SPICYGOV_RAW_ROOT", str(tmp_path / "raw"))
    chosen = tmp_path / "selection.json"
    chosen.write_text(json.dumps(selection(tmp_path)))
    built = []
    for name in ("one", "two"):
        pipeline.main(["--selection", str(chosen), "--output-dir", str(tmp_path / name),
                       "--archive-root", str(tmp_path / "raw")])
        report = json.loads(capsys.readouterr().out.splitlines()[-1])
        assert (report["rows"], report["withdrawn"]) == (5, 2)
        built.append((tmp_path / name / "generation/amendment_cosponsors.parquet").read_bytes())
    assert built[0] == built[1]
    root = json.loads((tmp_path / "one/generation/artifact.json").read_text())
    assert root["spec"]["family"] == "amendment-cosponsors"
    with pytest.raises(ValueError, match="fresh output"):
        pipeline.main(["--selection", str(chosen), "--output-dir", str(tmp_path / "one")])


def test_both_lookups_reach_the_same_entries(tmp_path):
    path, _ = build_amendment_cosponsors([write(tmp_path, S_ZIP)], tmp_path)
    con = duckdb.connect()
    entries = f"(SELECT * FROM read_parquet('{path}'))"
    assert con.execute(f"SELECT item_ordinal FROM {entries} WHERE bioguide_id = 'M000934' ORDER BY 1").fetchall() == [(1,), (3,)]
    assert con.execute(f"SELECT bioguide_id FROM {entries} WHERE amendment_id = '118-samdt-2287' "
                       "AND withdrawal_date IS NULL ORDER BY item_ordinal").fetchall() == [("M000934",), ("B001310",)]


def test_the_family_may_also_be_published_by_hand_with_its_declared_schema():
    assert "amendment-cosponsors" in local_publication.HOSTED_FAMILIES_BY_HAND
    assert local_publication._family_schemas("amendment-cosponsors") == {"amendment_cosponsors": SCHEMA}
