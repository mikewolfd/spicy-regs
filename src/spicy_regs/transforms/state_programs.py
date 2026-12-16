"""Recognize candidate state programs, jurisdictions and explicit state code references.

Adapted from Eugene Kim’s civictechdc/spicy-regs #230 (b866f5bfa, MIT).
Use the Register's ordered native references and SpicyGov's retained plain text.
The latter has no reliable table cell boundaries, so only parse explicit prose.
"""

from __future__ import annotations

import re
from datetime import date, datetime

# -- CFR allow-list -----------------------------------------------------------

# (cfr_title, cfr_part) -> program. Only parts where a federal agency approves,
# authorizes or incorporates a *state's own* rules or program. Measured against
# federal_register (Rules + Proposed Rules whose titles name a state):
#
# Deliberately left out:
# * 40 CFR 60 / 61 / 63 — mostly delegations of federal standards to states,
#   not approval of state rules. (Some 112(l) approvals hide in 61/63; they
#   need a title-pattern filter before they can be added.)
# * 40 CFR 81 — EPA's own area designations. Redesignations that approve a
#   state's maintenance plan also cite part 52, so they are still caught.
# * 40 CFR 131 — mostly federally promulgated water quality standards *for* a
#   state, i.e. EPA overriding the state, the opposite of an approval.
# * 40 CFR 123 / 142 / 145 / 233 — the rows in federal_register are national
#   rules; state NPDES / drinking-water primacy approvals are FR notices
#   without CFR references.
# * 40 CFR 49 — tribal implementation plans (tribes, not states).
# * Location-only parts that name states in titles: 33 CFR 100/110/117/165
#   (Coast Guard), 14 CFR 71 (airspace), 47 CFR 73 (FM allotments), 7 CFR 9xx
#   (marketing orders), 50 CFR (fisheries, subsistence).
_EPA_PARTS: dict[int, str] = {
    52: "sip",  # Clean Air Act state implementation plans
    55: "ocs_air",  # OCS air rules: EPA incorporates the adjacent state's rules
    62: "state_plan_111d",  # CAA 111(d)/129 state plans for existing sources
    70: "title_v",  # state operating permit programs
    147: "uic",  # state underground injection control programs
    239: "mswlf",  # state municipal solid waste landfill permit programs
    271: "rcra",  # RCRA hazardous waste program authorization
    272: "rcra",  # incorporation by reference of authorized RCRA programs
    281: "ust",  # underground storage tank program approval
    282: "ust",  # incorporation by reference of approved UST programs
}

PROGRAM_PARTS: dict[tuple[int, int], str] = {(40, part): program for part, program in _EPA_PARTS.items()}
# OSHA state plans (1956 = public-employee-only plans). 29 CFR 1953 is left out:
# its rows are all national procedure rules.
PROGRAM_PARTS[(29, 1952)] = "osha_state_plan"
PROGRAM_PARTS[(29, 1956)] = "osha_state_plan"
# SMCRA: 30 CFR 901-950 hold one part per state (946 = Virginia). Parts for
# states without primacy hold OSM's federal program for that state instead.
for _part in range(901, 951):
    PROGRAM_PARTS[(30, _part)] = "smcra"


def program_for(references: list[dict]) -> tuple[str, int, str, int] | None:
    """First listed qualifying CFR reference, retaining its literal part and zero-based position."""
    for position, ref in enumerate(references):
        if not ref or ref["part"] is None:
            continue
        part = ref["part"]
        # A numeric prefix does not make e.g. 52a a reference to part 52.
        if not re.fullmatch(r"[0-9]+", part.strip()):
            continue
        if program := PROGRAM_PARTS.get((ref["title"], int(part))):
            return program, ref["title"], part, position
    return None


# -- State matching -----------------------------------------------------------

STATE_CODES: dict[str, str] = {
    "Alabama": "AL",
    "Alaska": "AK",
    "Arizona": "AZ",
    "Arkansas": "AR",
    "California": "CA",
    "Colorado": "CO",
    "Connecticut": "CT",
    "Delaware": "DE",
    "District of Columbia": "DC",
    "Florida": "FL",
    "Georgia": "GA",
    "Hawaii": "HI",
    "Idaho": "ID",
    "Illinois": "IL",
    "Indiana": "IN",
    "Iowa": "IA",
    "Kansas": "KS",
    "Kentucky": "KY",
    "Louisiana": "LA",
    "Maine": "ME",
    "Maryland": "MD",
    "Massachusetts": "MA",
    "Michigan": "MI",
    "Minnesota": "MN",
    "Mississippi": "MS",
    "Missouri": "MO",
    "Montana": "MT",
    "Nebraska": "NE",
    "Nevada": "NV",
    "New Hampshire": "NH",
    "New Jersey": "NJ",
    "New Mexico": "NM",
    "New York": "NY",
    "North Carolina": "NC",
    "North Dakota": "ND",
    "Ohio": "OH",
    "Oklahoma": "OK",
    "Oregon": "OR",
    "Pennsylvania": "PA",
    "Rhode Island": "RI",
    "South Carolina": "SC",
    "South Dakota": "SD",
    "Tennessee": "TN",
    "Texas": "TX",
    "Utah": "UT",
    "Vermont": "VT",
    "Virginia": "VA",
    "Washington": "WA",
    "West Virginia": "WV",
    "Wisconsin": "WI",
    "Wyoming": "WY",
    "Puerto Rico": "PR",
    "Guam": "GU",
    "Virgin Islands": "VI",
    "American Samoa": "AS",
    "Northern Mariana Islands": "MP",
}
_CODES = frozenset(STATE_CODES.values())
_BY_LOWER = {name.lower(): code for name, code in STATE_CODES.items()}

# Longest names first, so "West Virginia" is consumed before "Virginia" can
# match inside it (and likewise "Arkansas" / "Kansas" via \b).
_NAME_ALT = "|".join(re.escape(n) for n in sorted(STATE_CODES, key=len, reverse=True))

# A title segment piece that is *only* a state: "Virginia", "State of Utah",
# "the Commonwealth of Virginia", "States of Michigan", or a USPS code ("NC").
_PIECE = re.compile(
    rf"^(?:the\s+)?(?:(?:States?|Commonwealth|Territory)\s+of\s+(?:the\s+)?)?({_NAME_ALT})$",
    re.IGNORECASE,
)

# Fallback: the first state name anywhere in the title. Excludes mentions that
# name a place, not the state: "Kansas City", "Lake Michigan", "Georgia-Pacific"
# (a company), and "Washington" in "Washington, DC" / "Metropolitan Washington"
# / "Washington County".
_MENTION = re.compile(
    rf"(?<!Lake )(?<!Metropolitan )\b({_NAME_ALT})\b"
    r"(?!\s+City\b)(?!-Pacific)(?!,?\s*D\.?\s?C\b)(?!\s+County\b)"
)


_WASHINGTON_DC = re.compile(r"\bWashington,?\s*D\.\s?C\.|\bWashington,?\s*DC\b")


def _leads_with_state(segment: str) -> bool:
    """Whether a segment *starts* with a state, honoring the mention exclusions."""
    segment = segment.strip()
    code = re.match(r"([A-Z]{2})\b", segment)
    return (code is not None and code.group(1) in _CODES) or _MENTION.match(segment) is not None


def _piece_code(piece: str) -> str | None:
    piece = piece.strip().rstrip(".")
    if piece in _CODES:  # USPS codes are matched case-sensitively ("OR" not "or")
        return piece
    m = _PIECE.match(piece)
    return _BY_LOWER[m.group(1).lower()] if m else None


def states_in_title(title: str | None) -> list[str]:
    """USPS codes of the state(s) a state-program document's title concerns.

    1. **Segments.** FR titles separate the state from the subject with
       semicolons or colons: ``Air Plan Approval; Virginia; ...``,
       ``...; District of Columbia, Maryland, and Virginia; ...``,
       ``Air Plan Approval; FL; GA; KY: ...``. A segment counts only when every
       comma/``and``-separated piece of it is a state, so area names such as
       ``Cincinnati, Ohio-Kentucky-Indiana Area`` don't add states. A leading
       state piece also counts (``Air Plan Approval; ID, Updates to ...``), as
       does a trailing USPS code (``City of Memphis, TN``).
    2. **First mention.** Otherwise, the first state name in the title
       (``Revisions to the California State Implementation Plan, ...``,
       ``Kentucky Regulatory Program``). Only the first: later mentions are
       usually area or company names.

    Returns ``[]`` for national rules that name no state.
    """
    if not title:
        return []
    title = _WASHINGTON_DC.sub("District of Columbia", title)
    found: list[str] = []
    for i, segment in enumerate(re.split(r"[;:]", title)):
        pieces = [p for p in re.split(r",|\band\b|&", segment) if p.strip()]
        codes = [_piece_code(p) for p in pieces]
        if pieces and all(codes):
            found.extend(c for c in codes if c)
        elif i > 0 and codes and codes[0] and _leads_with_state(segment):
            found.append(codes[0])
        elif len(pieces) > 1 and pieces[-1].strip() in _CODES:
            # A sub-state jurisdiction tagged with its state: "City of Memphis, TN".
            found.append(pieces[-1].strip())
    if not found:
        m = _MENTION.search(title)
        if m:
            found.append(_BY_LOWER[m.group(1).lower()])
    return list(dict.fromkeys(found))


# -- Explicit state references in retained Federal Register prose ----------------

# Virginia Administrative Code: official form "9VAC5-10-20" (title 9, agency 5,
# chapter 10, section 20). FR prose writes "9 VAC 5-10-20" or "9VAC5-10-20";
# chapter-level references ("9VAC5-140") are kept too.
_VA_PROSE = re.compile(r"\b\d{1,2}[^\S\n]*VAC[^\S\n]*\d{1,3}-\d{1,4}(?:-\d{1,5})?\b")

# Keep a terminal period out of the citation. A heading in one cell must
# not supply the COMAR prefix to an unrelated number on the next line.
_MD_PROSE = re.compile(r"\bCOMAR\)?[^\S\n]*(\d{2}\.\d{2}\.\d{2}(?:\.\d{2}[A-Z]?)?)\b(?!\.\d)")

CITATION_STATES = frozenset({"VA", "MD"})

#: Programs whose prose "became effective on <date>" refers to the state rule.
#: Elsewhere (RCRA, UST, SMCRA, ...) it usually dates the federal approval.
PROSE_DATE_PROGRAMS: frozenset[str] = frozenset({"sip", "state_plan_111d", "title_v", "ocs_air"})

_PROSE_EFFECTIVE = re.compile(
    # Past tense only: "becomes effective on" is the federal action's own date
    # (e.g. RCRA/UST authorizations), which falls after publication.
    r"became\s+(?:state-)?effective\s+(?:on\s+)?"
    r"((?:January|February|March|April|May|June|July|August|September|October|November|December)"
    r"\s+\d{1,2},\s+\d{4})"
)


def extract_citations(state: str, text: str) -> list[str]:
    """Sorted distinct citations. Preserve chapter references alongside individual sections."""
    if state == "VA":
        return sorted({re.sub(r"\s", "", match[0]) for match in _VA_PROSE.finditer(text)})
    if state == "MD":
        return sorted({f"COMAR {match[1]}" for match in _MD_PROSE.finditer(text)})
    raise KeyError(state)


def effective_date(text: str, published: date) -> date | None:
    """Latest past-tense state effective date in qualifying air program prose."""
    dates = []
    for match in _PROSE_EFFECTIVE.finditer(text):
        try:
            candidate = datetime.strptime(" ".join(match[1].split()), "%B %d, %Y").date()
        except ValueError:
            continue
        if candidate <= published:
            dates.append(candidate)
    return max(dates, default=None)
