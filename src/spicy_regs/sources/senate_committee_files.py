"""The Senate's per-committee membership files, the only ones that list its subcommittees (#604).

``cvc_member_data.xml`` seats senators on full committees only. Each committee's own
``committee_memberships_<CODE>.xml`` lists the full committee and then every subcommittee, giving each senator's
printed name, state, party and position. It states no Congress, no date and no member id, so
:mod:`spicy_regs.transforms.senate_subcommittees` proves those or leaves the file out.

A file can show no subcommittee seats in three ways, kept apart because they mean different things:

- **There is no file.** www.senate.gov answers an unknown code by redirecting to its "file not found" page, not
  with a 404. Both raise ``CommitteeRosterUnavailableError``; a redirect anywhere else does not.
- **The committee has no subcommittees.** Its file lists the full committee alone.
- **A subcommittee is empty.** It is listed with ``<members/>``, as every one was when the 119th Congress opened,
  until its committee organized.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from xml.etree.ElementTree import Element

from spicy_docs.reading.rss import child_text, single_child
from spicy_docs.reading.xml import parse_xml
from spicy_docs.sources.congress.committee_rosters import (
    MEDIA_TYPES,
    CommitteeRosterAcquirer,
    CommitteeRosterError,
    CommitteeRosterRefusedError,
    CommitteeRosterUnavailableError,
)
from spicy_docs.transport.captured import CapturedBodyResponse, attached_capture
from spicy_docs.transport.source_acquirer import named_challenge

COMMITTEE_FILE_URL = "https://www.senate.gov/general/committee_membership/committee_memberships_{code}.xml"
#: The page a request for a file the server does not have is redirected to.
_NOT_FOUND_PAGE = b"/file_not_found.htm"


@dataclass(frozen=True, slots=True)
class ListedSenator:
    """One ``<member>`` as printed; a blank field is ``None``."""

    first: str | None
    last: str | None
    state: str | None
    party: str | None
    position: str | None

    def __str__(self) -> str:
        return f"{self.first} {self.last} ({self.party}-{self.state})"


@dataclass(frozen=True, slots=True)
class ListedSubcommittee:
    code: str
    name: str
    members: tuple[ListedSenator, ...]


@dataclass(frozen=True, slots=True)
class CommitteeFile:
    members: tuple[ListedSenator, ...]
    subcommittees: tuple[ListedSubcommittee, ...]
    capture: CapturedBodyResponse


def _text(element: Element, tag: str, label: str) -> str | None:
    return child_text(element, tag, error_type=CommitteeRosterError, label=label)


def _child(element: Element, tag: str, label: str) -> Element:
    child = single_child(element, tag, error_type=CommitteeRosterError, label=label)
    if child is None:
        raise CommitteeRosterError(f"{label} has a <{element.tag}> without <{tag}>")
    return child


def _only(element: Element, known: set[str], label: str) -> None:
    """Refuse an element this reader does not know: it could hold a list that would otherwise go unread."""
    if unknown := {child.tag for child in element} - known:
        raise CommitteeRosterError(f"{label} has a <{element.tag}> with unknown {sorted(unknown)}")


def _listed(member: Element, label: str) -> ListedSenator:
    name = _child(member, "name", label)
    return ListedSenator(
        _text(name, "first", label),
        _text(name, "last", label),
        *(_text(member, tag, label) for tag in ("state", "party", "position")),
    )


def _members(element: Element, label: str) -> tuple[ListedSenator, ...]:
    members = _child(element, "members", label)
    _only(members, {"member"}, label)
    return tuple(_listed(member, label) for member in members)


def parse_committee_file(body: bytes, code: str) -> tuple[tuple[ListedSenator, ...], tuple[ListedSubcommittee, ...]]:
    """Who ``code``'s file lists on the committee, and every subcommittee it lists, the empty ones included.

    Another committee's file refuses, and so does one that lists a subcommittee twice or another committee's.
    """
    label = f"Senate committee file {code}"
    root = parse_xml(body, max_bytes=len(body), error_type=CommitteeRosterError, label=label)
    if root.tag != "committee_membership":
        raise CommitteeRosterError(f"{label} root must be <committee_membership>, got <{root.tag}>")
    _only(root, {"committees"}, label)
    committee = _child(root, "committees", label)
    _only(committee, {"majority_party", "committee_name", "committee_code", "members", "subcommittee"}, label)
    if (stated := _text(committee, "committee_code", label)) != f"{code}00":
        raise CommitteeRosterError(f"{label} states the code {stated}")
    subcommittees: dict[str, ListedSubcommittee] = {}
    for element in committee.findall("subcommittee"):
        _only(element, {"subcommittee_name", "committee_code", "members"}, label)
        sub, name = _text(element, "committee_code", label), _text(element, "subcommittee_name", label)
        if sub is None or name is None or not re.fullmatch(rf"{code}(?!00)\d\d", sub) or sub in subcommittees:
            raise CommitteeRosterError(f"{label} lists {name!r} under the code {sub}, repeated or not its own")
        subcommittees[sub] = ListedSubcommittee(sub, name, _members(element, label))
    return _members(committee, label), tuple(subcommittees.values())


class SenateCommitteeFileAcquirer(CommitteeRosterAcquirer):
    """The chamber-file client with one more file to read: direct requests only, never a proxy."""

    def acquire_committee_file(self, code: str) -> CommitteeFile:
        """``code``'s file (``SSAF``): ``CommitteeRosterUnavailableError`` when the Senate has none."""
        url = COMMITTEE_FILE_URL.format(code=code)
        with named_challenge(url, error_type=CommitteeRosterRefusedError, context_key=self.context_key):
            try:
                lists, capture = self.capture_validated(
                    url,
                    media_types=MEDIA_TYPES,
                    parse=lambda response, _limit: parse_committee_file(response.body, code),
                    max_bytes=self.budget.max_bytes,
                    unavailable=CommitteeRosterUnavailableError,
                    context={"operation": "senate-committee-file", "committee": code, "url": url},
                )
            except CommitteeRosterError as error:
                answer = attached_capture(error)
                if answer is not None and answer.status_code == 302 and _NOT_FOUND_PAGE in answer.body:
                    raise CommitteeRosterUnavailableError(answer) from error
                raise
        return CommitteeFile(*lists, capture)
