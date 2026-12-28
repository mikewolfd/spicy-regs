"""Mass form-letter campaigns vs. unique submissions: the docket and agency uniqueness tables."""

from __future__ import annotations

import random
from collections.abc import Iterable, Sequence
from fractions import Fraction
from hashlib import sha256
from itertools import pairwise, permutations
from pathlib import Path
from typing import Any

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicy_regs.search_pack import comment_uniqueness as cu
from spicy_regs.transforms import build_comments_search as search
from spicy_regs.transforms.partition_comments import agency_comments, partition_comments

LETTER = (
    "I am writing to urge the Environmental Protection Agency to finalize the strongest possible limits on methane "
    "pollution from new and existing oil and gas operations. Families in my community live with the smell and the "
    "noise of these wells every day, and our children pay for it with asthma attacks and missed school. The agency "
    "has the authority and the evidence it needs. Please do not weaken this rule or delay it any longer."
)
OWN_WORDS = [
    "Our cooperative runs forty stripper wells. Quarterly surveys at each one would cost more than the wells earn.",
    "Section 60.5397c should let operators use satellite data where a detection limit of 100 kg/hr is shown.",
    "I drill water wells for a living and have never seen a leak that a wrench could not fix in ten minutes.",
    "The cost tables in the regulatory impact analysis double count compressor stations in Subpart OOOOb.",
    "Please extend the comment period by sixty days, because the supporting documents were posted late.",
    "Families in my community live with the smell and the noise of these wells every day. So do mine. Vote yes.",
    "No.",
    "Tribal lands were left out of the consultation, and the agency should start that part of the process again.",
]
PEOPLE = ["Ana Ruiz, Tulsa", "Bo Chen, Midland", "Cy Okafor, Farmington", "Dee Hall, Williston", "Eli Katz, Casper"]


def _table(rows: Iterable[tuple[str | None, str, str | None] | tuple[str | None, str, str | None, int | None]]):
    """Comments as ``(docket_id, agency_code, body[, duplicate_comments])``, in the shape the export publishes."""
    filled = [(*row, None)[:4] for row in rows]
    return pa.table(
        {
            "comment_id": [f"C-{i}" for i in range(len(filled))],
            "docket_id": pa.array([row[0] for row in filled], pa.string()),
            "agency_code": pa.array([row[1] for row in filled], pa.string()),
            "comment": pa.array([row[2] for row in filled], pa.string()),
            "duplicate_comments": pa.array([row[3] for row in filled], pa.int32()),
            "posted_date": pa.array(["2026-01-02T05:00:00Z"] * len(filled), pa.string()),
        }
    )


def _build(tmp_path: Path, *tables: pa.Table) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]]]:
    source = tmp_path / "comments"
    source.mkdir(parents=True)
    for index, table in enumerate(tables):
        pq.write_table(table, source / f"{index}.parquet")
    dockets, agencies = cu.build_comment_uniqueness_from_parquet(source, tmp_path / "out")
    return (
        {row["docket_id"]: row for row in pq.read_table(dockets).to_pylist()},
        {row["agency_code"]: row for row in pq.read_table(agencies).to_pylist()},
    )


def _campaign(docket: str) -> list[tuple[str, str, str]]:
    signed = [f"{LETTER}<br/>Sincerely,<br/>{person}" for person in PEOPLE * 6]
    return [(docket, "EPA", body) for body in [LETTER] * 10 + signed + OWN_WORDS]


def test_a_form_letter_is_one_group_and_every_other_comment_its_own(tmp_path: Path) -> None:
    rows = _campaign("EPA-1") + [("EPA-2", "EPA", body) for body in OWN_WORDS]
    dockets, agencies = _build(tmp_path, _table(rows))
    campaign, unique = dockets["EPA-1"], dockets["EPA-2"]
    assert (campaign["comment_count"], campaign["unique_comment_clusters"]) == (48, 9)
    assert campaign["unique_comment_share"] == 9 / 48
    assert (unique["unique_comment_clusters"], unique["unique_comment_share"]) == (8, 1.0)
    assert (agencies["EPA"]["unique_comment_clusters"], agencies["EPA"]["unique_comment_share"]) == (17, 17 / 56)


def test_docket_concentration_is_exact(tmp_path: Path) -> None:
    """One docket is exactly 1.0, N equal dockets exactly 1/N, and any other split the exact fraction, rounded."""
    sizes = (1, 2, 3, 6, 7, 10, 49)
    rng = random.Random(3)
    uneven = [rng.randrange(1, 40) for _ in range(25)]
    rows = [(f"N{n}-{docket}", f"N{n}", "Same words") for n in sizes for docket in range(n) for _ in range(3)]
    rows += [(f"U-{docket}", "U", "Same words") for docket, n in enumerate(uneven) for _ in range(n)]
    dockets, agencies = _build(tmp_path, _table(rows))
    assert {n: agencies[f"N{n}"]["docket_comment_hhi"] for n in sizes} == {n: 1 / n for n in sizes}
    assert agencies["U"]["docket_comment_hhi"] == float(Fraction(sum(n * n for n in uneven), sum(uneven) ** 2))
    shares = [dockets[f"U-{docket}"]["docket_comment_share"] for docket in range(len(uneven))]
    assert shares == [n / sum(uneven) for n in uneven]
    assert sum(share**2 for share in shares) == pytest.approx(agencies["U"]["docket_comment_hhi"])


def test_bodies_that_hold_no_text_are_counted_apart(tmp_path: Path) -> None:
    """Twenty letters sent as attachments are not one letter sent twenty times."""
    attached = [("CMS-1", "CMS", "See attached file(s)")] * 20
    rows = [*attached, ("CMS-1", "CMS", None), ("CMS-1", "CMS", "<br/> - "), ("CMS-1", "CMS", OWN_WORDS[0])]
    dockets, agencies = _build(tmp_path, _table([*rows, *[("CMS-2", "CMS", "Please see attached.")] * 3]))
    assert (dockets["CMS-1"]["comment_count"], dockets["CMS-1"]["comments_without_text"]) == (23, 22)
    assert (dockets["CMS-1"]["unique_comment_clusters"], dockets["CMS-1"]["unique_comment_share"]) == (1, 1.0)
    # Nothing was compared, so there is no share to state; the comments still weigh on the concentration.
    assert (dockets["CMS-2"]["unique_comment_clusters"], dockets["CMS-2"]["unique_comment_share"]) == (0, None)
    assert agencies["CMS"]["unique_comment_share"] == 1.0
    assert agencies["CMS"]["docket_comment_hhi"] == (23**2 + 3**2) / 26**2


@pytest.mark.parametrize(
    ("body", "compared"),
    [
        *((body, False) for body in ("", " \n", "...", "See Attached", "Attachment A", "Comments attached.")),
        *((body, False) for body in ("Please see my attached comment letter. Thank you.", "Please find attached PDF")),
        *((body, True) for body in ("No", "Thank you", "See my comments", "Do not attach conditions to this")),
        *((body, True) for body in ("See attached: I oppose this rule", "Комментарий", "反対します")),
    ],
)
def test_which_bodies_are_compared(body: str, compared: bool) -> None:
    assert (cu.comment_signature(body) is not None) is compared


def test_tables_reconcile_with_the_records(tmp_path: Path) -> None:
    rows = [
        ("A-1", "EPA", LETTER, 15851),
        ("A-1", "EPA", LETTER + " Ana", 0),
        ('"A-1"', "DOE", OWN_WORDS[0], None),
        ("A-2", "DOE", LETTER, 1),
        ("B-1", "DOI", LETTER, 2),
        (None, "EPA", LETTER, 9),
    ]
    dockets, agencies = _build(tmp_path, _table(rows))
    # A docket keeps one row and one agency when its records disagree. The comment with no docket is in neither.
    assert {name: (row["agency_code"], row["comment_count"]) for name, row in dockets.items()} == {
        "A-1": ("DOE", 3),
        "A-2": ("DOE", 1),
        "B-1": ("DOI", 1),
    }
    assert set(agencies) == {"DOE", "DOI"}
    # The letter reached two of the agency's dockets, so it counts once in each.
    assert (dockets["A-1"]["unique_comment_clusters"], dockets["A-2"]["unique_comment_clusters"]) == (2, 1)
    assert agencies["DOE"]["unique_comment_clusters"] == 3
    assert (agencies["DOE"]["docket_count"], agencies["DOE"]["comment_count"]) == (2, 4)
    # A stated zero and an unread count both stand for the one record they are on.
    assert dockets["A-1"]["stated_submissions"] == 15851 + 1 + 1
    assert agencies["DOE"]["stated_submissions"] == 15854


def test_row_order_files_and_batch_sizes_change_nothing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    rows: list[Any] = [row for docket in range(9) for row in _campaign(f"EPA-{docket}")[docket:]]
    rows += [(f"FWS-{n}", "FWS", body) for n, body in enumerate(OWN_WORDS)]
    _build(tmp_path / "plain", _table(rows))
    random.Random(1).shuffle(rows)
    monkeypatch.setattr(cu, "_TEXT_ROWS", 7)
    monkeypatch.setattr(cu, "_PHRASE_BLOCK", 5)
    for cluster_rows in (4, 50, 1 << 16):
        monkeypatch.setattr(cu, "_CLUSTER_ROWS", cluster_rows)
        _build(tmp_path / str(cluster_rows), _table(rows[:100]), _table(rows[100:]))
        for name in (cu.DOCKET_OUTPUT, cu.AGENCY_OUTPUT):
            expected = (tmp_path / "plain" / "out" / name).read_bytes()
            assert (tmp_path / str(cluster_rows) / "out" / name).read_bytes() == expected


def test_the_signature_never_moves_unnoticed() -> None:
    """Published figures are comparable only while a body keeps its signature, on any machine and release."""
    signature = cu.comment_signature(LETTER)
    assert signature is not None and len(signature) == cu.SIGNATURE_VALUES
    assert sha256(signature).hexdigest() == "9ce0841132846acc160733511f6f3b6cbcd7e3d47eaa0a96c588bf45afd74573"
    assert cu.comment_signature(LETTER.upper().replace(" ", "\n ").replace(".", "!!")) == signature


# --------------------------------------------------------------------------- #
# Similarity and grouping, against the slow and obvious answer
# --------------------------------------------------------------------------- #

VOCABULARY = [f"word{i}" for i in range(20_000)]


def _signatures(bodies: Iterable[Sequence[str]]) -> np.ndarray:
    """Distinct signatures, most copied first, as the grouping receives them."""
    packed = [cu.comment_signature(" ".join(body)) for body in bodies]
    copies = {value: -packed.count(value) for value in set(packed)}
    ordered = sorted((value for value in copies if value), key=lambda value: (copies[value], value))
    return np.frombuffer(b"".join(ordered), np.uint8).reshape(-1, cu.SIGNATURE_VALUES)


def _components(rows: int, links: Iterable[tuple[int, int]]) -> list[int]:
    """Label each row with the lowest row that links lead to, one link at a time."""
    parent = list(range(rows))

    def root(row: int) -> int:
        while parent[row] != row:
            row = parent[row]
        return row

    for link in links:
        low, high = sorted(map(root, link))
        parent[high] = low
    return [root(row) for row in range(rows)]


def _every_pair(signatures: np.ndarray) -> list[int]:
    """Group rows by comparing each with every other."""
    alike = ((signatures[:row] == signatures[row]).sum(axis=1) for row in range(len(signatures)))
    links = ((row, int(other)) for row, n in enumerate(alike) for other in np.flatnonzero(n >= cu.MIN_EQUAL_VALUES))
    return _components(len(signatures), links)


def test_equal_values_estimate_the_share_of_phrases_in_common() -> None:
    rng = random.Random(5)
    errors = []
    for _ in range(600):
        body = rng.choices(VOCABULARY, k=rng.choice([12, 60, 200]))
        edited = [rng.choice(VOCABULARY) if rng.random() < 0.05 else word for word in body]
        phrases, others = ({tuple(words[i : i + 3]) for i in range(len(words) - 2)} for words in (body, edited))
        shared = len(phrases & others) / len(phrases | others)
        a, b = (np.frombuffer(cu.comment_signature(" ".join(words)) or b"", np.uint8) for words in (body, edited))
        errors.append((a == b).mean() - shared)
    # Eight bits agree by chance one time in 256, and 128 values scatter by at most sqrt(0.25 / 128) = 0.044.
    assert abs(np.mean(errors)) < 0.005
    assert np.std(errors) < 0.044


def _hub(rng: random.Random) -> list[list[str]]:
    """One plain letter, and hundreds of versions of it that are close to it but not to one another."""
    letter = rng.choices(VOCABULARY, k=26)
    return [letter] * 200 + [letter + rng.choices(VOCABULARY, k=4) for _ in range(500)]


def _quoted(rng: random.Random) -> list[list[str]]:
    """Unrelated comments that all quote one paragraph, a third of them sent again with one word changed."""
    paragraph = rng.choices(VOCABULARY, k=40)
    bodies: list[list[str]] = []
    for _ in range(600):
        repeat = bodies and rng.random() < 0.3
        bodies.append(
            [*rng.choice(bodies)[:-1], rng.choice(VOCABULARY)]
            if repeat
            else paragraph + rng.choices(VOCABULARY, k=rng.choice([15, 40]))
        )
    return bodies


def _short(rng: random.Random) -> list[list[str]]:
    """The same few words and a name, which is not enough in common to call them one letter."""
    return [["i", "support", "this", "rule", *rng.choices(VOCABULARY, k=2)] for _ in range(500)]


@pytest.mark.parametrize("corpus", [_hub, _quoted, _short])
def test_grouping_finds_what_comparing_every_pair_finds(corpus: Any, tmp_path: Path) -> None:
    bodies = corpus(random.Random(11))
    signatures = _signatures(bodies)
    groups = _every_pair(signatures)
    found = cu.near_duplicate_groups(np.zeros(len(signatures), np.int32), signatures)
    assert found.tolist() == groups
    dockets, _ = _build(tmp_path, _table([("E-1", "EPA", " ".join(body)) for body in bodies]))
    assert dockets["E-1"]["unique_comment_clusters"] == len(set(groups))


def test_versions_of_one_letter_are_one_group_but_for_sampling_error() -> None:
    """Each version shares 86% of its phrases with the letter, near enough to 80% for a few to be missed."""
    signatures = _signatures(_hub(random.Random(11)))
    groups = cu.near_duplicate_groups(np.zeros(len(signatures), np.int32), signatures).tolist()
    assert len(signatures) == 501
    assert groups.count(0) > 490


def test_near_copies_are_found_in_a_crowd() -> None:
    """Thousands quote most of one letter, so every bucket is full of near misses. A true copy must still be found."""
    rng = random.Random(4)
    letter = rng.choices(VOCABULARY, k=100)
    originals = [letter + rng.choices(VOCABULARY, k=rng.choice([17, 25])) for _ in range(3000)]
    copies = [[*rng.choice(originals[i : i + 10])[:-1], "changed"] for i in range(0, 3000, 10)]
    signatures = _signatures(originals + copies)
    groups = cu.near_duplicate_groups(np.zeros(len(signatures), np.int32), signatures)
    row = {signature.tobytes(): index for index, signature in enumerate(signatures)}
    group = [int(groups[row[cu.comment_signature(" ".join(body)) or b""]]) for body in originals + copies]
    found = [group[3000 + i // 10] in group[i : i + 10] for i in range(0, 3000, 10)]
    assert all(found), f"{found.count(False)} of {len(found)} copies unfound"


CHAIN = (0, 4, 3, 2, 1)


def _chain() -> np.ndarray:
    """Five signatures in which 0-4-3-2-1 each agree with the next on 104 of 128 values, and no other pair does.

    Each link of the chain changes 24 values of its own: one of the four that lead each of the sixteen sorts, and
    eight that do not affect one. ``sorts`` gives the four leading values in turn, as the link that changes the
    value and whether the rows after that link sort higher. The order this makes is noted beside each. No sort puts
    two rows of a link side by side again once a split could have parted them, so nothing hides a split.
    """
    sorts = [
        ((3, False), (0, False), (2, True), (1, False)),  # 1 3 4 2 0, which puts 3 beside 4 and no other link
        ((0, True), (3, False), (2, False), (1, False)),  # 0 1 2 3 4, which links 1, 2 and 3 in one step
        *[((3, True), (2, False), (1, True), (0, False))] * 14,  # 2 4 0 3 1, the first to put 4 beside 0
    ]
    signatures = np.zeros((5, 16, 8), np.uint8)
    for place, row in enumerate(CHAIN):
        for sort, leading in enumerate(sorts):
            for value, (link, higher) in zip((7, 6, 5, 4), leading, strict=True):
                signatures[row, sort, value] = (place > link) is higher
        signatures[row, :8, :4] = place > np.arange(4)
    return signatures.reshape(5, cu.SIGNATURE_VALUES)


def test_a_chain_is_one_group_in_whatever_order_its_links_are_found() -> None:
    """Merging two rows, and not the groups they are in, split this chain into [0, 1, 0, 1, 0]."""
    signatures = _chain()
    equal = (signatures[:, None] == signatures).sum(axis=2)
    assert [equal[pair] for pair in pairwise(CHAIN)] == [104] * 4
    assert sum(equal[a, b] >= cu.MIN_EQUAL_VALUES for a in range(5) for b in range(a)) == 4
    groups = cu.near_duplicate_groups(np.zeros(5, np.int32), signatures)
    assert groups.tolist() == _every_pair(signatures) == [0] * 5


def test_links_make_the_same_groups_in_any_order_and_any_number_at_a_time() -> None:
    rng = random.Random(6)
    for _ in range(3000):
        rows = rng.randrange(2, 12)
        links = [(rng.randrange(rows), rng.randrange(rows)) for _ in range(rng.randrange(1, 14))]
        labels, left = np.arange(rows), links
        while left:
            size = rng.randrange(1, 6)
            found, left = np.array(left[:size]), left[size:]
            labels = cu._join(labels, found[:, 0], found[:, 1])
            assert (labels[labels] == labels).all()
        assert labels.tolist() == _components(rows, links), links


def test_groups_never_cross_dockets() -> None:
    signatures = _signatures(_quoted(random.Random(2)))
    alone = cu.near_duplicate_groups(np.zeros(len(signatures), np.int32), signatures)
    dockets = np.repeat(np.array([0, 1], np.int32), len(signatures))
    both = cu.near_duplicate_groups(dockets, np.concatenate([signatures, signatures]))
    assert both.tolist() == [*alone, *(alone + len(signatures))]
    assert cu.near_duplicate_groups(dockets[:1], signatures[:1]).tolist() == [0]
    assert cu.near_duplicate_groups(dockets[:0], signatures[:0]).tolist() == []


# --------------------------------------------------------------------------- #
# Inputs and outputs
# --------------------------------------------------------------------------- #


def test_reads_any_query_and_leaves_the_connection_and_folder_clean(tmp_path: Path) -> None:
    """``comments_search`` holds decoded ``comment_text``; the export holds HTML. Both give the same figures."""
    html = [("E-1", "EPA", body.replace(" ", "&#32;").replace(". ", ".<br/>")) for body in (LETTER, *OWN_WORDS)]
    text = _table([("E-1", "EPA", body) for body in (LETTER, *OWN_WORDS)]).rename_columns({"comment": "comment_text"})
    from_html, _ = _build(tmp_path / "html", _table(html))
    with duckdb.connect() as con:
        con.register("shard", text)
        paths = cu.build_comment_uniqueness(con, "SELECT * FROM shard WHERE agency_code = 'EPA'", tmp_path / "sql")
        assert con.execute("SELECT table_name FROM duckdb_tables()").fetchall() == []
    assert pq.read_table(paths[0]).to_pylist() == list(from_html.values())
    assert sorted(path.name for path in (tmp_path / "sql").iterdir()) == [cu.AGENCY_OUTPUT, cu.DOCKET_OUTPUT]


def _shard(rows: Iterable[tuple[str | None, str, str]], **replaced: list[list[str]]) -> pa.Table:
    """Comments in the schema ``build_comments_search`` publishes, shaped by its own row function."""
    shaped = [
        search._shape_comment_search_row({"comment_id": f"C-{i}", "docket_id": docket, "comment_text": body}, agency)
        for i, (docket, agency, body) in enumerate(rows)
    ]
    for column, values in replaced.items():
        for row, value in zip(shaped, values, strict=True):
            row[column] = value
    return pa.Table.from_pylist(shaped, schema=search.COMMENTS_SEARCH_SCHEMA)


def test_search_shards_give_the_figures_of_the_export(tmp_path: Path) -> None:
    """The export states a docket as text and the search shards as a list, over the same comments."""
    export = _table([*_campaign("EPA-1"), ("EPA-2", "EPA", LETTER, 40), (None, "EPA", LETTER), ("I-7", "DOI", "Yes")])
    pq.write_table(export, tmp_path / "comments.parquet")
    built = search.build_comments_search(tmp_path / "comments.parquet", tmp_path / "search")
    shards = [pq.read_schema(path) for path in built.output_dir.rglob("*.parquet")]
    assert [str(schema.field(name).type) for schema in shards for name in ("docket_id", "agency_code")] == [
        "list<element: string>"
    ] * 4

    paths = cu.build_comment_uniqueness_from_parquet(built.output_dir, tmp_path / "from_shards")
    dockets, agencies = _build(tmp_path / "from_export", export)
    assert [pq.read_table(path).to_pylist() for path in paths] == [list(dockets.values()), list(agencies.values())]
    assert dockets["EPA-1"]["unique_comment_clusters"] == 9
    # The comment with no docket is an empty list in the shard, and in neither table either way.
    assert (list(dockets), agencies["EPA"]["comment_count"]) == (["EPA-1", "EPA-2", "I-7"], 49)


def test_agency_folders_give_the_figures_of_the_export(tmp_path: Path) -> None:
    """The mirror keeps an agency only in its folder's name, as text: 012 is not the agency 12."""
    export = _table(
        [("A-1", "012", LETTER), ("A-1", "012", LETTER + " Ana"), ("B-1", "12", "Yes"), ("E-1", "EPA", "No")]
    )
    pq.write_table(export, tmp_path / "comments.parquet")
    folders = partition_comments(tmp_path)
    files = sorted(folders.rglob("*.parquet"))
    assert [path.parent.name for path in files] == ["agency_code=012", "agency_code=12", "agency_code=EPA"]
    assert not any("agency_code" in pq.read_schema(path).names for path in files)

    dockets, agencies = _build(tmp_path / "from_export", export)
    figures = [list(dockets.values()), list(agencies.values())]
    assert [(row["agency_code"], row["comment_count"]) for row in figures[1]] == [("012", 2), ("12", 1), ("EPA", 1)]
    # In the same build, the other two agencies come from a file with the column, which counts over its folder's name.
    rest = tmp_path / "agency_code=12" / "rest.parquet"
    rest.parent.mkdir()
    pq.write_table(export.slice(2), rest)
    for name, inputs in (("folders", folders), ("both", [files[0], rest])):
        paths = cu.build_comment_uniqueness_from_parquet(inputs, tmp_path / name)
        assert [pq.read_table(path).to_pylist() for path in paths] == figures
    # Alone, a folder whose name is all digits is one that DuckDB would read as a number.
    for path, agency in zip(files, figures[1], strict=True):
        _, alone = cu.build_comment_uniqueness_from_parquet(path, tmp_path / agency["agency_code"])
        assert pq.read_table(alone).to_pylist() == [agency]


def test_a_folder_gives_a_file_its_agency_and_nothing_else(tmp_path: Path) -> None:
    """DuckDB's Hive reading would count these comments under the docket, and the first agency, that a folder names."""
    path = tmp_path / "agency_code=EPA" / "docket_id=WRONG/comments/agency/agency_code=012/part-0.parquet"
    path.parent.mkdir(parents=True)
    table = _table([("A-1", "012", LETTER), ("A-2", "012", "No")])
    pq.write_table(table.drop_columns("agency_code"), path)
    with duckdb.connect() as con:
        read = agency_comments(con, [path])
        assert read.columns == [name for name in table.column_names if name != "agency_code"] + ["agency_code"]
        assert read.select("docket_id", "agency_code").fetchall() == [("A-1", "012"), ("A-2", "012")]

    dockets, agencies = cu.build_comment_uniqueness_from_parquet(path, tmp_path / "out")
    assert [(row["docket_id"], row["agency_code"]) for row in pq.read_table(dockets).to_pylist()] == [
        ("A-1", "012"),
        ("A-2", "012"),
    ]
    assert [(row["agency_code"], row["docket_comment_hhi"]) for row in pq.read_table(agencies).to_pylist()] == [
        ("012", 0.5)
    ]
    # A file that states its agency has no use for a folder's, and the reader does not choose between the two.
    pq.write_table(table, path)
    with duckdb.connect() as con, pytest.raises(duckdb.BinderException, match='"agency_code"'):
        agency_comments(con, [path])


def test_files_of_every_form_mix_in_any_order(tmp_path: Path) -> None:
    """A docket is text in the export and a list in a search shard, and so is a document type, which this never reads."""
    shard, folder, flat = _campaign("EPA-1"), [("A-1", "012", LETTER), ("A-1", "012", "No")], [("I-7", "DOI", "Yes")]
    paths = [tmp_path / name for name in ("shard.parquet", "agency_code=012/part-0.parquet", "flat.parquet")]
    paths[1].parent.mkdir()
    # The export has every column read from the shard, by the same name and in another type.
    export = _table(flat).rename_columns({"comment": "comment_text"})
    export = export.append_column("document_type", pa.array(["Public Submission"]))
    assert set(export.column_names) <= set(search.COMMENTS_SEARCH_SCHEMA.names)
    for path, table in zip(paths, [_shard(shard), _table(folder).drop_columns("agency_code"), export], strict=True):
        pq.write_table(table, path)

    dockets, agencies = _build(tmp_path / "from_export", _table([*shard, *folder, *flat]))
    assert [(row["agency_code"], row["comment_count"]) for row in agencies.values()] == [
        ("012", 2),
        ("DOI", 1),
        ("EPA", 48),
    ]
    for number, order in enumerate(permutations(paths)):
        built = cu.build_comment_uniqueness_from_parquet(order, tmp_path / str(number))
        assert [pq.read_table(path).to_pylist() for path in built] == [list(dockets.values()), list(agencies.values())]


@pytest.mark.parametrize("column", ["docket_id", "agency_code"])
def test_a_comment_that_lists_two_dockets_is_refused(tmp_path: Path, column: str) -> None:
    """Taking the first of several would drop the comment from the others without a word."""
    rows = [("E-1", "EPA", "Yes"), ("E-2", "EPA", "No"), (None, "EPA", "Maybe")]
    assert _build(tmp_path / "one", _shard(rows))[0].keys() == {"E-1", "E-2"}
    listed = _shard(rows, **{column: [["E-1"], ["E-2", "E-3"], ["E-4", "E-5"]]})
    with pytest.raises(ValueError, match=rf"2 comments list more than one {column}, such as \['E-2', 'E-3'\]"):
        _build(tmp_path / "two", listed)
    with pytest.raises(ValueError, match="1 rows have missing or invalid coordinates"):
        _build(tmp_path / "none", _shard(rows, agency_code=[["EPA"], ["EPA"], []]))


def test_no_comments_make_two_empty_tables(tmp_path: Path) -> None:
    assert _build(tmp_path, _table([])) == ({}, {})
    assert "unique_comment_share" in pq.read_schema(tmp_path / "out" / cu.DOCKET_OUTPUT).names


def test_unusable_inputs_are_refused(tmp_path: Path) -> None:
    good = _table([("E-1", "EPA", "Yes")])
    with pytest.raises(ValueError, match="'comment_text' or 'comment' column"):
        _build(tmp_path / "a", good.drop_columns("comment"))
    with pytest.raises(ValueError, match="missing or invalid coordinates"):
        _build(tmp_path / "b", _table([("E-1", "", "Yes")]))
    with pytest.raises(ValueError, match="0.parquet has no agency_code column and is in no agency_code= folder"):
        _build(tmp_path / "c", good.drop_columns("agency_code"))
    # Beside a file that has the column, its comments would pass for ones that state no docket.
    with pytest.raises(ValueError, match="1.parquet has no docket_id column"):
        _build(tmp_path / "d", good, good.drop_columns("docket_id"))
    with pytest.raises(FileNotFoundError):
        cu.build_comment_uniqueness_from_parquet(tmp_path / "absent", tmp_path / "out")


def test_wording_stays_neutral_and_states_the_method(tmp_path: Path) -> None:
    """The figures say how alike the comments are. They do not say who wrote them, or in what faith."""
    _build(tmp_path, _table(_campaign("EPA-1")))
    source = Path(cu.__file__).read_text(encoding="utf-8")
    outputs = [pq.read_schema(tmp_path / "out" / name) for name in (cu.DOCKET_OUTPUT, cu.AGENCY_OUTPUT)]
    assert "Mass form-letter campaigns vs. unique submissions" in source
    for text in (source, *(str(schema) for schema in outputs)):
        assert "astro" + "turf" not in text.lower()
    for schema in outputs:
        assert b"min_equal=103" in (schema.metadata or {})[b"comment_uniqueness_method"]
