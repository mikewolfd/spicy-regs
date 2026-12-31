"""Pure-stdlib + ``spicy_docs_citations`` normalization helpers for scorecard resolution.

Keeps period parsing, citation extraction, and civic given-name nickname matching
isolated from ``resolution.py`` so exact identity rules remain concise and auditable.
"""

from __future__ import annotations

from collections import defaultdict
from datetime import date, timedelta
import re
import unicodedata

from spicy_docs_citations.bills import bill_type_and_number
from spicy_docs_citations.legislation import bill_citations

_BILL_KINDS = frozenset({"hr", "s", "hjres", "sjres", "hconres", "sconres", "hres", "sres"})
_AMENDMENT_KINDS = frozenset({"hamdt", "samdt", "suamdt"})
_NATURAL_CITATION_RE = re.compile(
    r"(\d+)-(hamdt|samdt|suamdt|hr|s|hjres|sjres|hconres|sconres|hres|sres)-(\d+)", re.I
)
_STRUCTURED_EXTRA_SUFFIX_RE = re.compile(
    r"(?:hamdt|samdt|suamdt|hr|s|hjres|sjres|hconres|sconres|hres|sres)\d+-\d+-|\d+-(?:hamdt|samdt|suamdt|hr|s|hjres|sjres|hconres|sconres|hres|sres)-\d+-",
    re.I,
)
_THOUSANDS_COMMA_RE = re.compile(r"(?<=\d),(?=\d{3}(?!\d))")
_PAREN_CONGRESS_ORDINAL_RE = re.compile(r"\s*\(\s*(\d{1,3})(?:st|nd|rd|th|d)\s*\)", re.I)
_TRAILING_ATTACHED_ID_RE = re.compile(r"-[A-Za-z0-9]")
_AMENDMENT_DESIGNATOR_RE = re.compile(
    r"\b([HS])\s*\.?\s*(?:Amdt|Amendment)\s*\.?\s*(?:No\s*\.?\s*)?(\d+)(?!\d)",
    re.I,
)
_INLINE_CONGRESS_SUFFIX_RE = re.compile(
    r"^\s*(?:\(\s*(\d{1,3})(?:st|nd|rd|th|d)?(?:\s+cong(?:\.|ress)?)?\s*\)|,\s*(\d{1,3})(?:st|nd|rd|th|d)\s+cong(?:\.|ress)?)",
    re.I,
)

_MONTHS: dict[str, int] = {
    "jan": 1,
    "january": 1,
    "feb": 2,
    "february": 2,
    "mar": 3,
    "march": 3,
    "apr": 4,
    "april": 4,
    "may": 5,
    "jun": 6,
    "june": 6,
    "jul": 7,
    "july": 7,
    "aug": 8,
    "august": 8,
    "sep": 9,
    "sept": 9,
    "september": 9,
    "oct": 10,
    "october": 10,
    "nov": 11,
    "november": 11,
    "dec": 12,
    "december": 12,
}
_MONTH_NAMES = "|".join(sorted(_MONTHS, key=len, reverse=True))
_INTERVAL_SEP = r"(?:\s*,?\s+to\s+|\s*[-–—/]\s*)"
_DATE_TOKEN = rf"(?:({_MONTH_NAMES})\.?\s+(\d{{1,2}})(?:st|nd|rd|th)?,?\s+(\d{{4}})|(\d{{4}})-(\d{{2}})-(\d{{2}}))"
_DATE_INTERVAL_RE = re.compile(
    rf"(?:from\s+)?{_DATE_TOKEN}{_INTERVAL_SEP}{_DATE_TOKEN}\.?",
    re.I,
)
_CONGRESS_SIMPLE_RE = re.compile(
    r"(?:(?:during|for)\s+(?:the\s+)?)?(\d{1,3})(?:st|nd|rd|th|d)?\s+cong(?:\.|ress)\.?",
    re.I,
)
_BARE_CONGRESS_ORDINAL_RE = re.compile(r"(\d{1,3})(?:st|nd|rd|th|d)\.?", re.I)
_CONGRESS_WITH_YEARS_RE = re.compile(
    r"(\d{1,3})(?:st|nd|rd|th|d)\s*(?:cong(?:\.|ress))?\s*\(\s*(\d{4})\s*[-–—/]\s*(\d{2}|\d{4})\s*\)\.?",
    re.I,
)
_CONGRESS_RANGE_RE = re.compile(
    r"(\d{1,3})(?:st|nd|rd|th|d)?\s*[-–—]\s*(\d{1,3})(?:st|nd|rd|th|d)?\s+cong(?:\.|ress)\.?",
    re.I,
)
_CONGRESS_WITH_DATES_RE = re.compile(
    r"(\d{1,3})(?:st|nd|rd|th|d)\s+cong(?:\.|ress)\s*,?\s*(?:final\s*[;,]?\s*)?(.+)",
    re.I,
)
_YEAR_RANGE_RE = re.compile(r"(\d{4})(?:\.0)?(?:\s*[-–—/]\s*|\s+to\s+)(\d{2}|\d{4})(?:\.0)?", re.I)
_MONTH_YEAR_RANGE_RE = re.compile(
    rf"(?:from\s+)?({_MONTH_NAMES})\.?\s*(\d{{4}})?{_INTERVAL_SEP}({_MONTH_NAMES})\.?\s+(\d{{4}})\.?",
    re.I,
)

# Exact parity pairs with house_disclosure_filer_index._PACKAGED_NICKNAME_PAIRS + _EXTRA_NICKNAMES.
_NICKNAME_PAIRS: tuple[tuple[str, str], ...] = (
    ("abe", "abraham"), ("al", "albert"), ("al", "alan"), ("al", "alfred"), ("al", "alexander"),
    ("al", "allan"), ("al", "allen"), ("al", "alvin"), ("alex", "alexander"), ("alex", "alexandra"),
    ("alex", "alexandria"), ("amanda", "mandy"), ("andy", "andrew"), ("drew", "andrew"),
    ("angie", "angela"), ("tony", "anthony"), ("tony", "antonio"), ("art", "arthur"),
    ("barb", "barbara"), ("becca", "rebecca"), ("becky", "rebecca"), ("ben", "benjamin"),
    ("bennie", "benjamin"), ("benny", "benjamin"), ("bernie", "bernard"), ("beth", "bethany"),
    ("beth", "elizabeth"), ("beto", "robert"), ("betsy", "elizabeth"), ("betty", "elizabeth"),
    ("bill", "william"), ("billy", "william"), ("bob", "robert"), ("bobby", "robert"),
    ("robbie", "robert"), ("brad", "bradford"), ("brad", "bradley"), ("cam", "cameron"),
    ("cathy", "catherine"), ("cathy", "kathleen"), ("cathy", "kathryn"), ("charlie", "charles"),
    ("chris", "christian"), ("chris", "christina"), ("chris", "christine"), ("chris", "christopher"),
    ("chuck", "charles"), ("chuy", "jesus"), ("cindy", "cynthia"), ("cliff", "clifford"),
    ("curt", "curtis"), ("dan", "daniel"), ("danny", "daniel"), ("dave", "david"),
    ("deb", "deborah"), ("deb", "debra"), ("debbie", "deborah"), ("debbie", "debra"),
    ("denny", "dennis"), ("dick", "richard"), ("don", "donald"), ("doug", "douglas"),
    ("ed", "edgar"), ("ed", "edmund"), ("ed", "edward"), ("ed", "edwin"), ("eddie", "edward"),
    ("eli", "elias"), ("eli", "elijah"), ("fran", "frances"), ("fran", "francis"),
    ("frank", "francis"), ("frank", "franklin"), ("fred", "frederick"), ("gabe", "gabriel"),
    ("gene", "eugene"), ("geoff", "geoffrey"), ("gerry", "gerald"), ("gerry", "gerard"),
    ("gil", "gilbert"), ("ginny", "virginia"), ("gordy", "gordon"), ("greg", "gregory"),
    ("gwen", "gwendolyn"), ("hal", "harold"), ("hank", "henry"), ("harry", "harold"),
    ("harry", "henry"), ("herb", "herbert"), ("howie", "howard"), ("ike", "isaac"),
    ("jack", "john"), ("johnny", "john"), ("jon", "john"), ("jackie", "jacqueline"),
    ("jake", "jacob"), ("jeff", "geoffrey"), ("jeff", "jeffrey"), ("jen", "jennifer"),
    ("jenny", "jennifer"), ("jerry", "gerald"), ("jerry", "jeremy"), ("jerry", "jerome"),
    ("jim", "james"), ("jimmie", "james"), ("jimmy", "james"), ("joe", "joseph"),
    ("joey", "joseph"), ("jon", "jonathan"), ("josh", "joshua"), ("judy", "judith"),
    ("kate", "catherine"), ("kate", "katherine"), ("kate", "kathleen"), ("kate", "kathryn"),
    ("kathy", "catherine"), ("kathy", "katherine"), ("kathy", "kathleen"), ("kathy", "kathryn"),
    ("katie", "katherine"), ("katie", "kathleen"), ("katie", "kathryn"), ("ken", "kenneth"),
    ("kenny", "kenneth"), ("kim", "kimberly"), ("larry", "laurence"), ("larry", "lawrence"),
    ("lenny", "leonard"), ("libby", "elizabeth"), ("liz", "elizabeth"), ("lizzie", "elizabeth"),
    ("lizzy", "elizabeth"), ("lou", "louis"), ("lou", "louise"), ("lou", "luis"),
    ("lucy", "lucia"), ("maggie", "margaret"), ("mandy", "amanda"), ("marge", "margaret"),
    ("marge", "marjorie"), ("marty", "martin"), ("matt", "matthew"), ("max", "maxine"),
    ("max", "maxwell"), ("meg", "margaret"), ("mel", "melanie"), ("mel", "melvin"),
    ("mike", "michael"), ("mitch", "mitchell"), ("nate", "nathan"), ("nate", "nathaniel"),
    ("ned", "edward"), ("nellie", "nelida"), ("nick", "nicholas"), ("nick", "nicolas"),
    ("norm", "norman"), ("pam", "pamela"), ("pat", "patricia"), ("pat", "patrick"),
    ("patty", "patricia"), ("peggy", "margaret"), ("pete", "peter"), ("phil", "philip"),
    ("phil", "phillip"), ("randy", "randall"), ("randy", "randolph"), ("ray", "raymond"),
    ("rich", "richard"), ("rick", "richard"), ("ro", "rohit"), ("rob", "robert"),
    ("rod", "roderick"), ("rod", "rodney"), ("ron", "ronald"), ("ronnie", "ronald"),
    ("russ", "russell"), ("sal", "salvador"), ("sal", "salvatore"), ("sam", "samuel"),
    ("sammy", "samuel"), ("sandy", "alexander"), ("sandy", "sander"), ("sandy", "sandra"),
    ("sid", "sidney"), ("stan", "stanley"), ("steph", "stephanie"), ("steve", "stephen"),
    ("steve", "steven"), ("stu", "stuart"), ("sue", "suellen"), ("sue", "susan"),
    ("sue", "suzanne"), ("suzie", "susan"), ("ted", "edward"), ("ted", "theodore"),
    ("terry", "teresa"), ("terry", "terrence"), ("terry", "theresa"), ("theo", "theodore"),
    ("tim", "timothy"), ("timmy", "timothy"), ("tom", "thomas"), ("tommy", "thomas"),
    ("tony", "anthony"), ("trent", "trenton"), ("tricia", "patricia"), ("trish", "patricia"),
    ("val", "valerie"), ("vern", "vernon"), ("vic", "victor"), ("vicki", "victoria"),
    ("vicky", "victoria"), ("vince", "vincent"), ("wally", "wallace"), ("wally", "walter"),
    ("walt", "walter"), ("wendy", "gwendolyn"), ("wes", "wesley"), ("will", "william"),
    ("willie", "william"), ("zach", "zachary"), ("zack", "zachariah"), ("zack", "zachary"),
)

_NICKNAME_MAP: dict[str, frozenset[str]] = {}
_tmp_nick: dict[str, set[str]] = defaultdict(set)
for _left, _right in _NICKNAME_PAIRS:
    _tmp_nick[_left].add(_right)
    _tmp_nick[_right].add(_left)
_NICKNAME_MAP = {k: frozenset(v) for k, v in _tmp_nick.items()}
del _tmp_nick

GENERATIONAL_SUFFIXES = frozenset({"jr", "sr", "ii", "iii", "iv", "v", "vi"})
_PROFESSIONAL_SUFFIXES = frozenset({"md", "phd", "esq", "dds", "jd", "dvm"})
_ALL_SUFFIXES = GENERATIONAL_SUFFIXES | _PROFESSIONAL_SUFFIXES
_HONORIFIC_PREFIXES = (
    "resident commissioner",
    "representative",
    "commissioner",
    "congresswoman",
    "congressman",
    "senator",
    "delegate",
    "commish",
    "speaker",
    "leader",
    "whip",
    "rep",
    "sen",
    "del",
    "hon",
    "dr",
    "mr",
    "mrs",
    "ms",
)


def fold_text(value: str | None) -> str:
    """NFKD accent-fold, lowercase, replace punctuation with spaces, collapse whitespace."""
    text = unicodedata.normalize("NFKD", (value or "").strip()).casefold()
    stripped = "".join(ch for ch in text if unicodedata.category(ch) != "Mn")
    return " ".join("".join(" " if unicodedata.category(ch).startswith("P") else ch for ch in stripped).split())


def given_name_equivalents(token: str) -> frozenset[str]:
    """Return bidirectional civic given-name equivalents for an accent-folded single token."""
    return _NICKNAME_MAP.get(fold_text(token), frozenset())


def is_suffix_only(fragment: str) -> bool:
    """True when a comma-separated trailing fragment contains only name suffixes (e.g. ``Jr.``)."""
    tokens = fold_text(fragment).split()
    return bool(tokens) and all(tok in _ALL_SUFFIXES for tok in tokens)


def strip_honorific_prefix(tokens: list[str]) -> list[str]:
    """Strip one leading congressional/courtesy title if followed by at least two name tokens."""
    if len(tokens) < 3:
        return tokens
    for prefix in _HONORIFIC_PREFIXES:
        parts = prefix.split()
        if len(tokens) - len(parts) >= 2 and tokens[: len(parts)] == parts:
            return tokens[len(parts) :]
    return tokens


def parse_name_parts(value: str | None) -> tuple[str, tuple[str, ...], str, str | None] | None:
    """Parse a full person name into ``(first, middle_tokens, last, generational_suffix)``.

    Handles ``Last, First [Middle]``, ``First [Middle] Last, Jr.``, and ``Last, First, Jr.``
    without flipping trailing generational suffixes to the front.
    """
    raw = unicodedata.normalize("NFKC", (value or "").strip())
    if not raw:
        return None
    suffix: str | None = None
    comma_parts = [part.strip() for part in raw.split(",")]
    while len(comma_parts) > 1 and is_suffix_only(comma_parts[-1]):
        for tok in fold_text(comma_parts.pop()).split():
            if tok in GENERATIONAL_SUFFIXES and suffix is None:
                suffix = tok
    if len(comma_parts) == 2:
        last_part, first_part = comma_parts[0], comma_parts[1]
        combined = f"{first_part} {last_part}"
    else:
        combined = " ".join(comma_parts)
    tokens = strip_honorific_prefix(fold_text(combined).split())
    while len(tokens) > 2 and tokens[-1] in _ALL_SUFFIXES:
        tok = tokens.pop()
        if tok in GENERATIONAL_SUFFIXES and suffix is None:
            suffix = tok
    if len(tokens) < 2:
        return None
    return tokens[0], tuple(tokens[1:-1]), tokens[-1], suffix


def middle_tokens_compatible(left: tuple[str, ...], right: tuple[str, ...]) -> bool:
    """Allow omitted middles; when both sides state one, require full or initial agreement."""
    if not left or not right:
        return True
    a, b = left[0], right[0]
    if a == b:
        return True
    if len(a) == 1 and b.startswith(a):
        return True
    if len(b) == 1 and a.startswith(b):
        return True
    return False


def suffixes_compatible(left: str | None, right: str | None) -> bool:
    """Reject conflicting explicit generational suffixes (e.g. ``Jr.`` vs ``Sr.``)."""
    return not (left and right and left != right)


def _congress_bounds(congress: int) -> tuple[date, date] | None:
    if not 1 <= congress < 150:
        return None
    year = 1789 + (congress - 1) * 2
    return (
        date(year, 1 if congress >= 74 else 3, 3 if congress >= 74 else 4),
        date(year + 2, 1 if congress >= 73 else 3, 3 if congress >= 73 else 4),
    )


def _expand_end_year(start_year: int, raw_end: str) -> int | None:
    if len(raw_end) == 4:
        end_year = int(raw_end)
    else:
        end_year = (start_year // 100) * 100 + int(raw_end)
        if end_year < start_year:
            end_year += 100
    return end_year if 1789 <= start_year <= end_year < 2100 else None


def _build_date(
    month_name: str | None, day: str | None, year: str | None, iso_y: str | None, iso_m: str | None, iso_d: str | None
) -> date | None:
    try:
        if iso_y is not None and iso_m is not None and iso_d is not None:
            return date(int(iso_y), int(iso_m), int(iso_d))
        if month_name is not None and day is not None and year is not None:
            return date(int(year), _MONTHS[month_name.casefold()], int(day))
    except (KeyError, ValueError):
        return None
    return None


def _next_month(year: int, month: int) -> date:
    return date(year + 1, 1, 1) if month == 12 else date(year, month + 1, 1)


def parse_period_window(text: str | None) -> tuple[date, date] | None:
    """Parse exact source dates, ISO/English intervals, years, year ranges, or numbered Congresses."""
    text = (text or "").strip()
    if not text:
        return None
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}", text):
        start = date.fromisoformat(text)
        return start, start + timedelta(days=1)
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}/\d{4}-\d{2}-\d{2}", text):
        start, end = map(date.fromisoformat, text.split("/"))
        if start >= end:
            raise ValueError("Source period interval must have an end after its start")
        return start, end
    if (year_match := re.fullmatch(r"(\d{4})(?:\.0)?", text)) and 1789 <= int(year_match[1]) < 2100:
        year = int(year_match[1])
        return date(year, 1, 1), date(year + 1, 1, 1)
    if match := _CONGRESS_SIMPLE_RE.fullmatch(text):
        return _congress_bounds(int(match[1]))
    if match := _BARE_CONGRESS_ORDINAL_RE.fullmatch(text):
        return _congress_bounds(int(match[1]))
    if match := _CONGRESS_WITH_YEARS_RE.fullmatch(text):
        congress = int(match[1])
        bounds = _congress_bounds(congress)
        start_year = int(match[2])
        end_year = _expand_end_year(start_year, match[3])
        if bounds is None or end_year is None:
            return None
        if start_year != bounds[0].year or end_year not in (bounds[0].year + 1, bounds[0].year + 2):
            return None
        return bounds
    if match := _CONGRESS_RANGE_RE.fullmatch(text):
        first, second = int(match[1]), int(match[2])
        left, right = _congress_bounds(first), _congress_bounds(second)
        if left is None or right is None or first >= second:
            return None
        return left[0], right[1]
    if match := _CONGRESS_WITH_DATES_RE.fullmatch(text):
        bounds = _congress_bounds(int(match[1]))
        tail = match[2].strip()
        tail_window = _parse_date_interval(tail)
        if bounds is None or tail_window is None:
            return None
        if bounds[0] <= tail_window[0] and tail_window[1] <= bounds[1]:
            return tail_window
        return None
    if interval := _parse_date_interval(text):
        return interval
    if match := _YEAR_RANGE_RE.fullmatch(text):
        start_year = int(match[1])
        end_year = _expand_end_year(start_year, match[2])
        if end_year is None or not 1789 <= start_year <= end_year < 2100:
            return None
        return date(start_year, 1, 1), date(end_year + 1, 1, 1)
    if match := _MONTH_YEAR_RANGE_RE.fullmatch(text):
        start_month = _MONTHS[match[1].casefold()]
        end_month = _MONTHS[match[3].casefold()]
        end_year = int(match[4])
        start_year = int(match[2]) if match[2] is not None else end_year
        if not (1789 <= start_year < 2100 and 1789 <= end_year < 2100):
            return None
        start, end = date(start_year, start_month, 1), _next_month(end_year, end_month)
        return (start, end) if start < end else None
    return None


def _parse_date_interval(text: str) -> tuple[date, date] | None:
    match = _DATE_INTERVAL_RE.fullmatch(text.strip())
    if not match:
        return None
    start = _build_date(*match.groups()[:6])
    end = _build_date(*match.groups()[6:])
    if start is None or end is None or start >= end:
        return None
    return start, end


def parse_citation_text(text: str | None, amendment: bool = False) -> tuple[str | None, str, str] | None:
    """Parse one unambiguous bill or amendment citation using ``spicy_docs_citations``.

    Refuses strings that name multiple distinct measures, pipe fragments, or malformed
    structured IDs with trailing suffixes so cross-bill collisions cannot occur.
    """
    if not text or "|" in text:
        return None
    stripped = text.strip()
    if not stripped:
        return None
    allowed = _AMENDMENT_KINDS if amendment else _BILL_KINDS
    natural = _NATURAL_CITATION_RE.fullmatch(stripped)
    if natural:
        congress, kind, number = natural.groups()
        kind = kind.lower()
        return (str(int(congress)), kind, str(int(number))) if kind in allowed else None
    kinds_pattern = "hamdt|samdt|suamdt" if amendment else "hr|s|hjres|sjres|hconres|sconres|hres|sres"
    upstream = re.fullmatch(rf"({kinds_pattern})(\d+)-(\d+)", stripped, re.I)
    if upstream:
        kind, number, congress = upstream.groups()
        return (str(int(congress)), kind.lower(), str(int(number)))
    if _STRUCTURED_EXTRA_SUFFIX_RE.match(stripped):
        return None

    if amendment:
        return _parse_amendment_citation(stripped)

    cleaned = _THOUSANDS_COMMA_RE.sub("", stripped)
    direct = bill_type_and_number(cleaned)
    if direct is not None:
        kind, number = direct
        if kind in allowed and number.isdecimal() and int(number) > 0:
            return (None, kind, str(int(number)))

    cites = list(bill_citations(cleaned))
    if not cites:
        return None
    targets: set[tuple[str | None, str, str]] = set()
    for cite in cites:
        if _TRAILING_ATTACHED_ID_RE.match(cleaned[cite.designator_end :]):
            return None
        if cite.base_key:
            parts = _NATURAL_CITATION_RE.fullmatch(cite.base_key)
            if parts is None:
                return None
            cong, kind, number = parts.groups()
            kind = kind.lower()
            if kind in allowed:
                targets.add((str(int(cong)), kind, str(int(number))))
            continue
        parsed = bill_type_and_number(cite.matched_text)
        if parsed is None:
            return None
        kind, number = parsed
        if kind not in allowed or not number.isdecimal() or int(number) <= 0:
            return None
        cong_str: str | None = None
        if paren := _PAREN_CONGRESS_ORDINAL_RE.match(cleaned[cite.designator_end :]):
            cong_num = int(paren[1])
            if 1 <= cong_num < 150:
                cong_str = str(cong_num)
        targets.add((cong_str, kind, str(int(number))))
    return next(iter(targets)) if len(targets) == 1 else None


def _parse_amendment_citation(stripped: str) -> tuple[str | None, str, str] | None:
    cleaned = _THOUSANDS_COMMA_RE.sub("", stripped)
    compact = re.fullmatch(r"([A-Za-z.\s]+?)\s*(\d+)\.?", cleaned)
    if compact:
        kind = re.sub(r"[.\s]", "", compact[1]).lower()
        if kind in _AMENDMENT_KINDS:
            return (None, kind, str(int(compact[2])))
    matches = list(_AMENDMENT_DESIGNATOR_RE.finditer(cleaned))
    if not matches:
        return None
    targets: set[tuple[str | None, str, str]] = set()
    for match in matches:
        if _TRAILING_ATTACHED_ID_RE.match(cleaned[match.end() :]):
            return None
        kind = "hamdt" if match[1].lower() == "h" else "samdt"
        number = str(int(match[2]))
        cong_str: str | None = None
        if inline := _INLINE_CONGRESS_SUFFIX_RE.match(cleaned[match.end() :]):
            cong_num = int(inline[1] or inline[2])
            if 1 <= cong_num < 150:
                cong_str = str(cong_num)
        targets.add((cong_str, kind, number))
    return next(iter(targets)) if len(targets) == 1 else None
