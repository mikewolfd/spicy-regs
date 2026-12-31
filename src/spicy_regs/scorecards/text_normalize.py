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
_ANY_AMENDMENT_RE = re.compile(
    r"\b(?:[hs]\s*\.?\s*(?:amdt|amendment)|(?:amdt|amendment)\s+(?:(?:no\.?|#)\s*)?\d+|hamdt|samdt|suamdt|amendment\s+to)\b",
    re.I,
)
_THOUSANDS_COMMA_RE = re.compile(r"(?<=\d),(?=\d{3}(?!\d))")
_TRAILING_RANGE_OR_ID_RE = re.compile(r"(?:[-–—][A-Za-z0-9]|\s+[-–—]\s*\d+)")
_LEADING_CONGRESS_RE = re.compile(
    r"^\s*(\d+)\s*(?:st|nd|rd|th|d)?(?:\s+cong(?:\.|ress)?)?\s*(?:[,:;]\s*|\s+)(?=(?:[HS]\s*\.|House\b|Senate\b))",
    re.I,
)
_LEADING_CONGRESS_EXPLICIT_RE = re.compile(
    r"^\s*(\d+)\s*(?:st|nd|rd|th|d)\s*(?:cong(?:\.|ress)?)?\s*(?:[,:;]\s*|\s+)",
    re.I,
)
_PROSE_PREFIX_CONGRESS_RE = re.compile(
    r"\b(\d+)\s*(?:st|nd|rd|th|d)\s*(?:cong(?:\.|ress)?)?\s*(?:[,:;]\s*|\s+)$",
    re.I,
)
_INLINE_CONGRESS_QUAL_RE = re.compile(
    r"^\s*(?:\(\s*(\d+)\s*(?:st|nd|rd|th|d)?(?:\s+cong(?:\.|ress)?)?\s*\)|,\s*(\d+)\s*(?:st|nd|rd|th|d)(?:\s+cong(?:\.|ress)?)?\b)",
    re.I,
)
_ANY_CONGRESS_QUAL_RE = re.compile(
    r"\(\s*(\d+)\s*(?:st|nd|rd|th|d)?(?:\s+cong(?:\.|ress)?)?\s*\)|,\s*(\d+)\s*(?:st|nd|rd|th|d)(?:\s+cong(?:\.|ress)?)?\b",
    re.I,
)
_AMENDMENT_DESIGNATOR_RE = re.compile(
    r"\b([HS])\s*\.?\s*(?:Amdt|Amendment)\s*\.?\s*(?:No\s*\.?\s*)?(\d+)(?!\d)",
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
_BARE_CONGRESS_ORDINAL_RE = re.compile(r"(\d{2,3})(?:st|nd|rd|th|d)\.?", re.I)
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
_PROFESSIONAL_SUFFIXES = frozenset({"md", "phd", "esq", "dds", "jd", "dvm", "edd", "llm", "lld", "mph", "rn"})
_ALL_SUFFIXES = GENERATIONAL_SUFFIXES | _PROFESSIONAL_SUFFIXES
_COLLAPSED_DOTTED_SUFFIX_RE = re.compile(
    r"\b(ph\.?\s*d|m\.?\s*d|j\.?\s*d|d\.?\s*d\.?\s*s|d\.?\s*v\.?\s*m|ed\.?\s*d|ll\.?\s*m|ll\.?\s*d|m\.?\s*p\.?\s*h|r\.?\s*n)\.?(?=\s|,|$)",
    re.I,
)
_SURNAME_PARTICLES = frozenset({"de", "del", "della", "la", "le", "van", "von", "st", "san", "santa", "mc", "mac"})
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


def _collapse_dotted_suffixes(text: str) -> str:
    return _COLLAPSED_DOTTED_SUFFIX_RE.sub(lambda m: re.sub(r"[.\s]+", "", m.group(1)), text)


def fold_text(value: str | None) -> str:
    """NFKD accent-fold, lowercase, replace punctuation with spaces, collapse whitespace."""
    text = _collapse_dotted_suffixes(unicodedata.normalize("NFKD", (value or "").strip())).casefold()
    stripped = "".join(ch for ch in text if unicodedata.category(ch) != "Mn")
    return " ".join("".join(" " if unicodedata.category(ch).startswith("P") else ch for ch in stripped).split())


def surname_components(value: str | None) -> set[str]:
    """Ignore shared particles and suffixes when comparing surname fragments."""
    tokens = [token for token in fold_text(value).split() if token not in _ALL_SUFFIXES]
    if not tokens:
        return set()
    return {t for t in tokens if len(t) > 1 and (t == tokens[-1] or t not in _SURNAME_PARTICLES)}


def given_name_equivalents(token: str) -> frozenset[str]:
    """Return bidirectional civic given-name equivalents for an accent-folded single token."""
    return _NICKNAME_MAP.get(fold_text(token), frozenset())


def is_suffix_only(fragment: str) -> bool:
    """True when a comma-separated trailing fragment contains only name suffixes (e.g. ``Jr.``, ``M.D.``)."""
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


def _tokenize_with_joins(raw: str) -> tuple[list[str], set[int]]:
    """Tokenize ``raw`` while recording indices where apostrophe/hyphen joins bind tokens together."""
    text = _collapse_dotted_suffixes(unicodedata.normalize("NFKD", raw.strip())).casefold()
    stripped = "".join(ch for ch in text if unicodedata.category(ch) != "Mn")
    tokens: list[str] = []
    unbreakable: set[int] = set()
    current: list[str] = []
    joined_prev = False
    for ch in stripped:
        if unicodedata.category(ch).startswith("P"):
            if current:
                tokens.append("".join(current))
                current.clear()
                if joined_prev:
                    unbreakable.add(len(tokens) - 1)
                joined_prev = ch in {"'", "\u2019", "-"}
            else:
                joined_prev = False
        elif ch.isspace():
            if current:
                tokens.append("".join(current))
                current.clear()
                if joined_prev:
                    unbreakable.add(len(tokens) - 1)
            joined_prev = False
        else:
            current.append(ch)
    if current:
        tokens.append("".join(current))
        if joined_prev:
            unbreakable.add(len(tokens) - 1)
    return tokens, unbreakable


def _strip_trailing_suffixes(tokens: list[str], unbreakable: set[int], suffix: str | None) -> tuple[list[str], set[int], str | None]:
    while len(tokens) > 2 and tokens[-1] in _ALL_SUFFIXES:
        tok = tokens.pop()
        unbreakable.discard(len(tokens))
        if tok in GENERATIONAL_SUFFIXES and suffix is None:
            suffix = tok
    return tokens, unbreakable, suffix


def parse_name_tokens(value: str | None) -> tuple[list[str], set[int], str | None] | None:
    """Parse a full person name into ``(tokens, unbreakable_surname_splits, generational_suffix)``.

    Strips trailing comma-separated suffixes (including dotted ``M.D.`` / ``Ph.D.``) and
    trailing suffixes inside ``Last, First Jr.`` *before* flipping ``Last, First`` so
    generational suffixes are never lost or moved into the surname.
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
        last_tokens, last_joins = _tokenize_with_joins(comma_parts[0])
        first_tokens, first_joins = _tokenize_with_joins(comma_parts[1])
        # Strip suffixes from the right end of ``first_part`` (e.g. ``Payne, Donald Jr.``) before flipping.
        while len(first_tokens) > 1 and first_tokens[-1] in _ALL_SUFFIXES:
            tok = first_tokens.pop()
            first_joins.discard(len(first_tokens))
            if tok in GENERATIONAL_SUFFIXES and suffix is None:
                suffix = tok
        offset = len(first_tokens)
        tokens = first_tokens + last_tokens
        unbreakable = first_joins | {idx + offset for idx in last_joins}
    else:
        tokens, unbreakable = _tokenize_with_joins(" ".join(comma_parts))
    before_len = len(tokens)
    tokens = strip_honorific_prefix(tokens)
    dropped = before_len - len(tokens)
    if dropped:
        unbreakable = {idx - dropped for idx in unbreakable if idx - dropped > 0}
    tokens, unbreakable, suffix = _strip_trailing_suffixes(tokens, unbreakable, suffix)
    if len(tokens) < 2:
        return None
    # Mark surname particles unbreakable only after flipping Last, First and stripping honorifics
    # so given names like "Mac Thornberry" or "Van Taylor" remain splittable at idx=1.
    for idx in range(2, len(tokens)):
        if tokens[idx - 1] in _SURNAME_PARTICLES:
            unbreakable.add(idx)
    return tokens, unbreakable, suffix


def parse_name_parts(value: str | None) -> tuple[str, tuple[str, ...], str, str | None] | None:
    """Parse a full person name into ``(first, middle_tokens, last, generational_suffix)``."""
    parsed = parse_name_tokens(value)
    if parsed is None:
        return None
    tokens, _, suffix = parsed
    return tokens[0], tuple(tokens[1:-1]), tokens[-1], suffix


def middle_tokens_compatible(left: tuple[str, ...], right: tuple[str, ...]) -> bool:
    """Compare all overlapping middle tokens pairwise; never silently drop multi-letter source tokens."""
    if not left:
        return True
    if not right:
        # Allow a single-letter middle initial when the authoritative record omits name_middle,
        # but never silently drop a full multi-letter token (such as a compound surname particle).
        return all(len(tok) == 1 for tok in left)
    for a, b in zip(left, right):
        if a == b:
            continue
        if len(a) == 1 and b.startswith(a):
            continue
        if len(b) == 1 and a.startswith(b):
            continue
        return False
    if len(left) > len(right) and not all(len(tok) == 1 for tok in left[len(right) :]):
        return False
    return True


def suffixes_compatible(left: str | None, right: str | None) -> bool:
    """Require exact generational-suffix agreement whenever the source states one (e.g. ``Jr.``)."""
    if left is None:
        return True
    return left == right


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
            crossed = end_year + 100
            # Only allow short forward century crossings (e.g. ``1999-00``), never ``1995-94`` -> 100 years.
            if not 0 < crossed - start_year <= 20:
                return None
            end_year = crossed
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
        try:
            start = date.fromisoformat(text)
        except ValueError:
            return None
        return start, start + timedelta(days=1)
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}/\d{4}-\d{2}-\d{2}", text):
        try:
            start, end = map(date.fromisoformat, text.split("/"))
        except ValueError:
            return None
        if start >= end:
            raise ValueError("Source period interval must have an end after its start")
        return start, end
    if (year_match := re.fullmatch(r"(\d{4})(?:\.0)?", text)) and 1789 <= int(year_match[1]) < 2100:
        year = int(year_match[1])
        return date(year, 1, 1), date(year + 1, 1, 1)
    if match := _CONGRESS_SIMPLE_RE.fullmatch(text):
        return _congress_bounds(int(match[1]))
    if match := _BARE_CONGRESS_ORDINAL_RE.fullmatch(text):
        congress = int(match[1])
        return _congress_bounds(congress) if congress >= 50 else None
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


def _validated_congress(raw: str | None) -> tuple[bool, str | None]:
    """Return ``(ok, congress_str)``; ``ok=False`` when an explicit Congress number is out of range."""
    if raw is None:
        return True, None
    value = int(raw)
    return (True, str(value)) if 1 <= value < 150 else (False, None)


def _strip_leading_congress(text: str) -> tuple[bool, str | None, str]:
    match = _LEADING_CONGRESS_EXPLICIT_RE.match(text) or _LEADING_CONGRESS_RE.match(text)
    if not match:
        return True, None, text
    ok, cong = _validated_congress(match[1])
    if not ok:
        return False, None, text
    return True, cong, text[match.end() :]


def _inline_congress_after(tail: str) -> tuple[bool, str | None]:
    if match := _INLINE_CONGRESS_QUAL_RE.match(tail):
        return _validated_congress(match[1] or match[2])
    return True, None


def _prefix_congress_before(prefix: str) -> tuple[bool, str | None]:
    if match := _PROSE_PREFIX_CONGRESS_RE.search(prefix):
        return _validated_congress(match[1])
    return True, None


def _merge_congress(left: str | None, right: str | None) -> tuple[bool, str | None]:
    if left and right and left != right:
        return False, None
    return True, left or right


def parse_citation_text(text: str | None, amendment: bool = False) -> tuple[str | None, str, str] | None:
    """Parse one unambiguous bill or amendment citation using ``spicy_docs_citations``.

    Refuses strings that name multiple distinct measures, amendment labels inside bill fields,
    pipe fragments, out-of-range Congresses, zero measure numbers, or malformed range/suffix text.
    """
    if not text or "|" in text:
        return None
    stripped = text.strip()
    if not stripped:
        return None
    allowed = _AMENDMENT_KINDS if amendment else _BILL_KINDS
    natural = _NATURAL_CITATION_RE.fullmatch(stripped)
    if natural:
        ok, cong = _validated_congress(natural[1])
        kind, number = natural[2].lower(), int(natural[3])
        return (cong, kind, str(number)) if ok and kind in allowed and number > 0 else None
    kinds_pattern = "hamdt|samdt|suamdt" if amendment else "hr|s|hjres|sjres|hconres|sconres|hres|sres"
    upstream = re.fullmatch(rf"({kinds_pattern})(\d+)-(\d+)", stripped, re.I)
    if upstream:
        kind, number, ok_pair = upstream[1].lower(), int(upstream[2]), _validated_congress(upstream[3])
        return (ok_pair[1], kind, str(number)) if ok_pair[0] and number > 0 else None
    if _STRUCTURED_EXTRA_SUFFIX_RE.match(stripped):
        return None

    if amendment:
        return _parse_amendment_citation(stripped)

    if _ANY_AMENDMENT_RE.search(stripped):
        return None

    cleaned = _THOUSANDS_COMMA_RE.sub("", stripped)
    lead_ok, leading_cong, body = _strip_leading_congress(cleaned)
    if not lead_ok:
        return None

    direct = bill_type_and_number(body)
    if direct is not None:
        kind, number_raw = direct
        if kind in allowed and number_raw.isdecimal() and int(number_raw) > 0:
            return (leading_cong, kind, str(int(number_raw)))
        return None

    cites = list(bill_citations(body))
    if not cites:
        return None
    targets: set[tuple[str | None, str, str]] = set()
    for cite in cites:
        tail = body[cite.designator_end :]
        if _TRAILING_RANGE_OR_ID_RE.match(tail):
            return None
        pref_ok, pref_cong = _prefix_congress_before(body[: cite.span_start])
        tail_ok, tail_cong = _inline_congress_after(tail)
        if not pref_ok or not tail_ok:
            return None
        if cite.base_key:
            parts = _NATURAL_CITATION_RE.fullmatch(cite.base_key)
            if parts is None:
                return None
            base_ok, base_cong = _validated_congress(parts[1])
            kind, number = parts[2].lower(), int(parts[3])
            if not base_ok or number <= 0:
                return None
            ok_merge, cong = _merge_congress(leading_cong, pref_cong)
            ok_merge2, cong = _merge_congress(cong, base_cong)
            ok_merge3, cong = _merge_congress(cong, tail_cong)
            if not ok_merge or not ok_merge2 or not ok_merge3:
                return None
            if kind in allowed:
                targets.add((cong, kind, str(number)))
            continue
        parsed = bill_type_and_number(cite.matched_text)
        if parsed is None:
            return None
        kind, number_raw = parsed
        if kind not in allowed or not number_raw.isdecimal() or int(number_raw) <= 0:
            return None
        ok_merge, cong = _merge_congress(leading_cong, pref_cong)
        ok_merge2, cong = _merge_congress(cong, tail_cong)
        if not ok_merge or not ok_merge2:
            return None
        targets.add((cong, kind, str(int(number_raw))))
    return next(iter(targets)) if len(targets) == 1 else None


def _parse_amendment_citation(stripped: str) -> tuple[str | None, str, str] | None:
    cleaned = _THOUSANDS_COMMA_RE.sub("", stripped)
    lead_ok, leading_cong, body = _strip_leading_congress(cleaned)
    if not lead_ok:
        return None
    compact = re.fullmatch(r"([A-Za-z.\s]+?)\s*(\d+)\.?", body)
    if compact:
        kind = re.sub(r"[.\s]", "", compact[1]).lower()
        number = int(compact[2])
        if kind in _AMENDMENT_KINDS:
            return (leading_cong, kind, str(number)) if number > 0 else None
    matches = list(_AMENDMENT_DESIGNATOR_RE.finditer(body))
    if not matches:
        return None
    targets: set[tuple[str | None, str, str]] = set()
    for match in matches:
        tail = body[match.end() :]
        if _TRAILING_RANGE_OR_ID_RE.match(tail):
            return None
        number = int(match[2])
        if number <= 0:
            return None
        kind = "hamdt" if match[1].lower() == "h" else "samdt"
        pref_ok, pref_cong = _prefix_congress_before(body[: match.start()])
        inline_ok, inline_cong = _inline_congress_after(tail)
        if not pref_ok or not inline_ok:
            return None
        if len(matches) == 1:
            # Always merge all qualifiers in tail so conflicting target Congresses fail closed
            # (e.g. ``S.Amdt. 45 (117th Congress) to H.R. 1 (118th Congress)`` -> None).
            for qual in _ANY_CONGRESS_QUAL_RE.finditer(tail):
                q_ok, q_cong = _validated_congress(qual[1] or qual[2])
                if not q_ok:
                    return None
                m_ok, inline_cong = _merge_congress(inline_cong, q_cong)
                if not m_ok:
                    return None
        ok_merge, cong = _merge_congress(leading_cong, pref_cong)
        ok_merge2, cong = _merge_congress(cong, inline_cong)
        if not ok_merge or not ok_merge2:
            return None
        targets.add((cong, kind, str(number)))
    return next(iter(targets)) if len(targets) == 1 else None


# Keep matches local. An unterminated opener must not scan over every later opener.
_WP_BLOCK = re.compile(r"<!--\s*/?wp:[^<>]*-->")
_MARKUP = re.compile(r"\{%[^{}]*%\}|\{\{[^{}]*\}\}|</?[a-zA-Z][^<>]*>")
_ENTITY = re.compile(r"&(?:#[0-9]{1,8}|#[xX][0-9a-fA-F]{1,6}|[A-Za-z][A-Za-z0-9]{1,31});")


def _plain_prose(value: str, *, fragment: bool = False) -> str:
    from html import unescape

    for _ in range(2):
        if "&" not in value:
            break
        value = _ENTITY.sub(lambda m: unescape(m[0]), value)
    cleaned = _MARKUP.sub(" ", value).replace("\xa0", " ")
    if cleaned == value and not fragment:
        return value
    cleaned = re.sub(r"[ \t]+", " ", cleaned)
    cleaned = re.sub(r" ([.,;:!?])", r"\1", cleaned)
    # A space next to embedded JSON may be the only separator between words.
    return cleaned if fragment else cleaned.strip()


def _wordpress_text(obj: dict) -> str | None:
    fields = obj.get("native_fields")
    if isinstance(fields, dict) and any(k.startswith("wpc_") for k in fields):
        title = obj.get("native_title")
        return title["rendered"] if isinstance(title, dict) and isinstance(title.get("rendered"), str) else ""
    if "display_recent_wp_post" in obj or "wp:attachment" in obj:
        return ""
    if isinstance(obj.get("rendered"), str) and obj.keys() <= {"rendered", "protected", "raw"}:
        return obj["rendered"]
    if "_links" in obj and ("slug" in obj or "guid" in obj):
        for key in ("content", "title"):
            part = obj.get(key)
            if isinstance(part, dict) and isinstance(part.get("rendered"), str):
                return part["rendered"]
        return ""
    return None


def clean_prose(value: str) -> str:
    """Keep ordinary JSON evidence intact and extract visible WordPress text in one pass."""
    import json

    if value.startswith("d.when.apply(") and "wpCongressApiSettings." in value:
        return ""
    if not any(marker in value for marker in (
        "<", "&", "{{", "{%", "\xa0", '"rendered"', '"native_fields"', '"wp:', '"display_recent_wp_post"',
    )):
        return value
    if "<!--" in value:
        value = _WP_BLOCK.sub(" ", value)
    if "{" not in value:
        return _plain_prose(value)
    # Parse each balanced outer object once, including braces inside quoted strings.
    parts = []
    prose = []
    depth = start = cursor = 0
    quoted = escaped = False
    for i, char in enumerate(value):
        if quoted:
            if escaped:
                escaped = False
            elif char == "\\":
                escaped = True
            elif char == '"':
                quoted = False
        elif char == '"' and depth:
            quoted = True
        elif char == "{":
            if not depth:
                start = i
            depth += 1
        elif char == "}" and depth:
            depth -= 1
            if depth or value[start + 1] in "{%":
                continue
            literal = value[start:i + 1]
            try:
                obj = json.loads(literal)
            except (ValueError, RecursionError):
                continue
            if not isinstance(obj, dict):
                continue
            prose.append(value[cursor:start])
            visible = _wordpress_text(obj)
            if visible is not None:
                # Normalize rendered markup together with its surrounding prose.
                prose.append(visible or " ")
            else:
                parts.append(_plain_prose("".join(prose), fragment=True))
                prose.clear()
                # Some publishers put HTML in specific prose properties of a
                # structured scoring rule. Preserve every other key and value.
                changed = False
                for key in ("action_text", "correct_text", "incorrect_text", "description"):
                    text = obj.get(key)
                    if isinstance(text, str) and (clean := _plain_prose(text)) != text:
                        obj[key] = clean
                        changed = True
                parts.append(json.dumps(obj, ensure_ascii=False, separators=(",", ":")) if changed else literal)
            cursor = i + 1
    if not cursor:
        return _plain_prose(value)
    prose.append(value[cursor:])
    parts.append(_plain_prose("".join(prose), fragment=True))
    return "".join(parts).strip()
