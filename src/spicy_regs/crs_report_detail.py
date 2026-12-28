"""CRS detail fields and same-revision refresh rules; raw originals remain in capture storage."""
from __future__ import annotations

import json
import hashlib
from collections.abc import Mapping
from typing import Any

import pyarrow as pa

LIST_SOURCE_FIELDS = {
    "report_id": "id", "title": "title", "report_type": "contentType", "status": "status",
    "published_date": "publishDate", "update_date": "updateDate", "version": "version", "url": "url",
}


def merge_list_observation(prior: dict, report: dict) -> dict:
    """Merge one native coordinate: omission is unknown, explicit null/empty clears.

    Contradictory populated source facts refuse before a duplicate or pooled walk
    can overwrite them. The same rule applies to fresh pages and selected priors.
    """
    from spicy_regs.transforms.government_source_shapes import GovernmentShapeError

    for field in LIST_SOURCE_FIELDS.values():
        if (field in report and prior.get(field) not in (None, "") and report[field] not in (None, "")
                and prior[field] != report[field]):
            raise GovernmentShapeError("CRS incompatible same-coordinate list metadata; prior preserved")
    return {**prior, **report}


def merge_list_refresh(prior: dict, report: dict) -> tuple[dict, str | None]:
    """Merge a fresh list row into a retained row; also return the list version it corrected, if any.

    The list keeps the version it first gave a report (``match_detail_version``). Should the publisher ever
    correct that at one update instant, the list may raise only its version, up to the version the qualified page already stated, when every
    other fact it states agrees. Any other change at the coordinate keeps ``merge_list_observation``'s refusal.
    """
    from spicy_regs.transforms.government_source_shapes import GovernmentShapeError

    held = {field: prior.get(column) for column, field in LIST_SOURCE_FIELDS.items()}
    paged = _version_number(prior.get(DETAIL_VERSION)) if prior.get("detail_state") == "ok" else None
    earlier, stated = _version_number(held["version"]), _version_number(report.get("version"))
    if earlier is None or stated is None or paged is None or not earlier < stated <= paged:
        return merge_list_observation(held, report), None
    if any(held[field] not in (None, "") and report[field] != held[field] for field in report if field != "version"):
        raise GovernmentShapeError("CRS list version correction changes other list metadata; prior preserved")
    return {**held, **report}, held["version"]


DETAIL_COLUMNS = (
    "summary", "authors_json", "topics_json", "formats_json", "related_materials_json",
    "detail_state", "detail_attempt_state", "detail_fields_json",
    "list_witness_json", "detail_witness_json", "detail_attempt_witness_json", "detail_error",
)
#: The version the report's own page states, beside the list's ``version``. The builder owns this column; the
#: historical receipt policies keep their exact schemas, so it is not one of ``DETAIL_COLUMNS``.
DETAIL_VERSION = "detail_version"
RECEIPT_COLUMNS = ("list_witness_json", "detail_witness_json", "detail_attempt_witness_json")
DETAIL_ARRAYS = {
    "authors": (("author", pa.string()),),
    "topics": (("topic", pa.string()),),
    "formats": (("format", pa.string()), ("url", pa.string())),
    "related_materials": (("url", pa.string()), ("congress", pa.int64()), ("number", pa.string()),
                          ("title", pa.string()), ("type", pa.string())),
    "detail_fields": (("name", pa.string()), ("state", pa.string())),
}
SOURCE_FIELDS = {"summary": "summary", "authors_json": "authors", "topics_json": "topics",
                 "formats_json": "formats", "related_materials_json": "relatedMaterials"}


def _version_number(value: Any) -> int | None:
    """A positive whole version, as the page's JSON integer or the table's decimal text; None for anything else."""
    if type(value) is int:
        return value if value > 0 else None
    if isinstance(value, str) and value.isascii() and value.isdecimal():
        return int(value) or None
    return None


def match_detail_version(report: dict, update_date: str, version: Any) -> int:
    """Pair one report page with its list row and return the page's own version.

    The same update instant is required. Congress.gov's list keeps the version it first gave a report, while the
    page's rises with each edition: none of 506 reports whose page rose between September and December 2026
    changed in the list. So a higher page version pairs. A lower, missing, unreadable or self-contradicting version still refuses.
    """
    from spicy_docs.sources.congress.crs_summaries import CrsRevisionMismatchError, match_revision, report_version

    stated = report_version(report)
    listed, paged = _version_number(version), _version_number(stated)
    if listed is None or paged is None:
        raise CrsRevisionMismatchError("CRS detail pairing requires a whole publication version on both records")
    if paged < listed:
        raise CrsRevisionMismatchError(f"CRS detail states version {paged}, below the list's version {listed}")
    match_revision(report, update_date, stated)  # The maintained instant check; the versions are settled above.
    return paged


def paired_edition(row: Mapping) -> int:
    """The report edition a qualified row's page and files belong to.

    Rows written before ``detail_version`` existed qualified only when both versions were equal.
    """
    listed = _version_number(row.get("version"))
    paged = _version_number(row.get(DETAIL_VERSION)) if row.get(DETAIL_VERSION) is not None else listed
    if listed is None or paged is None or paged < listed:
        raise ValueError("CRS qualified detail requires a page version at or above the list's version")
    return paged


def read_paired_original(body: bytes, row: Mapping) -> dict:
    """Read a row's pinned page original; its ID, update instant and recorded edition must all agree."""
    from spicy_docs.sources.congress.crs_summaries import CrsRevisionMismatchError, read_report

    report = read_report(body, row["report_id"])
    if match_detail_version(report, row["update_date"], row["version"]) != paired_edition(row):
        raise CrsRevisionMismatchError("CRS detail original states a different version from its metadata row")
    return report


def json_text(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def detail_array(name: str, value: Any) -> list | None:
    """Preserve repeated positions and nulls, spelling numeric identifiers as text only."""
    from spicy_regs.transforms.government_source_shapes import GovernmentShapeError

    values = json.loads(value) if isinstance(value, str) else value
    if values is None:
        return None
    if not isinstance(values, list):
        raise GovernmentShapeError(f"CRS {name}: expected array")
    result = []
    for item in values:
        if item is None:
            result.append(None)
            continue
        if not isinstance(item, dict):
            raise GovernmentShapeError(f"CRS {name}: expected object member")
        item = dict(item)
        if "URL" in item:
            if "url" in item and item["url"] != item["URL"]:
                raise GovernmentShapeError("CRS related material states conflicting URL casing")
            item["url"] = item["URL"]
        shaped = {}
        for field, dtype in DETAIL_ARRAYS[name]:
            raw = item.get(field)
            if raw is not None and field == "number" and type(raw) is int:
                raw = str(raw)
            valid = raw is None or (type(raw) is int if pa.types.is_integer(dtype) else isinstance(raw, str))
            if not valid:
                raise GovernmentShapeError(f"CRS {name}.{field}: unsupported value type")
            if raw is not None and pa.types.is_integer(dtype) and not -(2**63) <= raw < 2**63:
                raise GovernmentShapeError(f"CRS {name}.{field}: integer exceeds BIGINT")
            shaped[field] = raw
        result.append(shaped)
    return result


def qualified_detail(report: dict, witness: list[dict]) -> dict:
    states = []
    result = {}
    for column, field in SOURCE_FIELDS.items():
        value = report.get(field)
        state = "missing" if field not in report else "null" if value is None else "empty" if value in ("", []) else "value"
        states.append({"name": field, "state": state})
        if column == "summary":
            result[column] = value
        elif field in report:
            encoded = json_text(value)
            detail_array(column.removesuffix("_json"), encoded)
            result[column] = encoded
        else:
            result[column] = None
    return {**result, "detail_state": "ok", "detail_attempt_state": "ok", "detail_error": None,
            "detail_fields_json": json_text(states),
            "detail_witness_json": json_text(witness), "detail_attempt_witness_json": json_text(witness)}


def check_detail_replacement(prior: dict, report: dict) -> None:
    """Same-coordinate explicit null/empty clears; contradictory populated facts refuse.

    Congress omits some optional fields. Omission is not an explicit clearing;
    removal of an already stated member at the same coordinate is ambiguous.
    """
    from spicy_regs.transforms.government_source_shapes import GovernmentShapeError

    if prior.get("detail_state") != "ok":
        return
    from spicy_docs.storage.raw_archive import CentralRawArchiveStore

    raw_witnesses = prior.get("detail_witness_json")
    if not isinstance(raw_witnesses, str):
        raise GovernmentShapeError("CRS prior qualified detail lacks its pinned witness")
    try:
        witnesses = json.loads(raw_witnesses)
    except ValueError as error:
        raise GovernmentShapeError("CRS prior qualified detail has invalid witness JSON") from error
    if (
        not isinstance(witnesses, list)
        or not witnesses
        or not isinstance(witnesses[-1], dict)
        or not isinstance(witnesses[-1].get("sha256"), str)
    ):
        raise GovernmentShapeError("CRS prior qualified detail has an invalid witness")
    digest = witnesses[-1]["sha256"]
    with CentralRawArchiveStore(create=False).open(digest) as stream:
        body = stream.read(2 * 1024 * 1024 + 1)
    if len(body) > 2 * 1024 * 1024 or "sha256:" + hashlib.sha256(body).hexdigest() != digest:
        raise GovernmentShapeError("CRS prior detail original differs from its pinned witness")
    old = json.loads(body)["CRSReport"]
    for field, value in old.items():
        if field not in report or (report[field] != value and report[field] not in (None, "", [])):
            raise GovernmentShapeError(f"CRS incompatible same-coordinate detail: {field}")
