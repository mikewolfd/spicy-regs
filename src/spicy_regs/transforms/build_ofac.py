"""Retain OFAC entity observations and snapshot metadata without merging identities."""

from __future__ import annotations

import copy
import hashlib
import json
import re
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa

from spicy_regs.parquet_rows import write_rows

NAMESPACE = "{https://sanctionslistservice.ofac.treas.gov/api/PublicationPreview/exports/ENHANCED_XML}"
ENTITY_TABLE = "ofac_entity_observations"
SNAPSHOT_TABLE = "ofac_snapshots"
SECTIONS = {
    "names_json": "names",
    "list_memberships_json": "sanctionsLists",
    "programs_json": "sanctionsPrograms",
    "sanction_types_json": "sanctionsTypes",
    "legal_authorities_json": "legalAuthorities",
    "addresses_json": "addresses",
    "identifiers_json": "identityDocuments",
    "relationships_json": "relationships",
    "features_json": "features",
}
ENTITY_SCHEMA = pa.schema([
    ("snapshot_id", pa.string()),
    ("selected_list", pa.string()),
    ("entity_id", pa.string()),
    ("identity_id", pa.string()),
    ("entity_type_raw", pa.string()),
    ("entity_type_ref_id", pa.string()),
    ("primary_names_json", pa.string()),
    *((name, pa.string()) for name in SECTIONS),
    ("entity_content_sha256", pa.string()),
    ("source_record_id", pa.string()),
    ("source_locator_json", pa.string()),
    ("raw_entity_json", pa.string()),
])
SNAPSHOT_SCHEMA = pa.schema([
    ("snapshot_id", pa.string()),
    ("selected_list", pa.string()),
    ("observed_at", pa.string()),
    ("data_as_of_raw", pa.string()),
    ("entity_count", pa.int64()),
    ("source_release_logical_id", pa.string()),
    ("source_release_digest", pa.string()),
    ("source_selection_json", pa.string()),
    ("raw_metadata_json", pa.string()),
])
FEIN_TABLE = "ofac_entity_feins"
FEIN_SCHEMA = pa.schema([(key, pa.string()) for key in ("snapshot_id", "entity_id", "ein")])
SCHEMAS = {ENTITY_TABLE: ENTITY_SCHEMA, SNAPSHOT_TABLE: SNAPSHOT_SCHEMA, FEIN_TABLE: FEIN_SCHEMA}


def _json(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _children(node, *path):
    nodes = [node]
    for name in path:
        nodes = [
            child
            for parent in nodes
            for child in parent["content"]
            if isinstance(child, dict) and child["name"] == NAMESPACE + name
        ]
    return nodes


def _one(node, *path):
    nodes = _children(node, *path)
    if len(nodes) > 1:
        raise ValueError(f"OFAC scalar repeats: {'/'.join(path)}")
    return nodes[0] if nodes else None


def _text(node):
    if node is None:
        return None
    return "".join(item if isinstance(item, str) else _text(item) for item in node["content"])


def _attribute(node, name):
    return dict(node["attributes"]).get(name) if node is not None else None


def _content(node):
    """Exclude observation positions, so moving a source row is not a content change."""
    return {
        key: [_content(item) if isinstance(item, dict) else item for item in value]
        if key == "content" else value
        for key, value in node.items() if key != "path"
    }


REDACTED_TEXT = "[REDACTED]"
_SSN_VALUE_RE = re.compile(r"\b\d{3}-\d{2}-\d{4}\b")
_YEAR_RE = re.compile(r"\b((?:18|19|20)\d{2})\b")
_ISO_DATE_RE = re.compile(r"^((?:18|19|20)\d{2})-(\d{2})-(\d{2})$")
_SENSITIVE_FEATURE_TYPE_IDS = frozenset({"21", "524"})
_SENSITIVE_FEATURE_TYPE_RE = re.compile(
    r"\b(?:"
    r"ssn|social\s+security|social\s+insurance|passport|driver'?s?\s+licen[cs]e|driving\s+licen[cs]e|"
    r"national\s+(?:foreign\s+)?id|personal\s+(?:id|number)|identification\s+(?:no|num|number|card)|"
    r"identity\s+card|id\s+card|c\.?u\.?r\.?p\.?|r\.?f\.?c\.?|d\.?n\.?i\.?|cedula|n\.?i\.?e\.?|n\.?i\.?f\.?|"
    r"n\.?i\.?t\.?|c\.?p\.?f\.?|c\.?u\.?i\.?t\.?|c\.?u\.?i\.?l\.?|inn|pesel|sin|nin|nino|"
    r"tax\s+id|tin|itin|fiscal\s+code|voter|citizen(?:ship)?\s+id|military\s+id|seaman|refugee|"
    r"residence\s+permit|resident\s+card|green\s+card|alien|uscis|visa|birth\s+certificate|"
    r"pps|hkid|nric|aadhaar|bvn|emirates\s+id|iqama|iquama|medicare|"
    r"e-?mail|phone|telephone|mobile|fax"
    r")\b",
    re.IGNORECASE,
)
_STREET_PART_TYPE_RE = re.compile(
    r"^(?:address(?:\s*(?:line)?\s*\d+)?|street(?:\s*\d+)?|p\.?\s*o\.?\s*box|"
    r"apt|apartment|suite|building|house|flat|unit|room)\b",
    re.IGNORECASE,
)
_DIRECT_STREET_TAGS = frozenset({"address1", "address2", "address3", "street", "street1", "street2", "street3"})
_SENSITIVE_DOC_VALUE_TAGS = frozenset(
    {"documentNumber", "formattedNumber", "comments", "comment", "note", "additionalDetails"}
)
_SENSITIVE_ID_FEATURE_VALUE_TAGS = frozenset({"value", "comments", "comment", "note", "detail"})
_SENSITIVE_FEATURE_VALUE_TAGS = frozenset({"value", "detail", "comments", "comment", "note"})
_VALUE_DATE_START_TAGS = frozenset({"fromDateBegin", "fromDateEnd"})
_VALUE_DATE_END_TAGS = frozenset({"toDateBegin", "toDateEnd"})
_VALUE_DATE_META_TAGS = frozenset({"isApproximate", "isDateRange"})


def _local_name(node) -> str:
    return node["name"].removeprefix(NAMESPACE) if isinstance(node, dict) else ""


def _scrub_ssn_in_node(node) -> None:
    """Replace any literal U.S. SSN pattern inside text leaves of ``node``."""
    content = node.get("content")
    if not isinstance(content, list):
        return
    for idx, item in enumerate(content):
        if isinstance(item, str):
            scrubbed = _SSN_VALUE_RE.sub(REDACTED_TEXT, item)
            if scrubbed != item:
                content[idx] = scrubbed
        elif isinstance(item, dict):
            _scrub_ssn_in_node(item)


def _redact_all_text_leaves(node) -> None:
    """Replace every non-whitespace text leaf in ``node`` with ``REDACTED_TEXT``."""
    content = node.get("content")
    if not isinstance(content, list):
        return
    for idx, item in enumerate(content):
        if isinstance(item, str):
            if item.strip():
                content[idx] = REDACTED_TEXT
        elif isinstance(item, dict):
            _redact_all_text_leaves(item)


def _scrub_id_feature(id_feature) -> None:
    """Fail closed on ``<identityDocument>/<idFeatures>/<idFeature>`` values while keeping type labels."""
    content = id_feature["content"]
    for idx, child in enumerate(content):
        if isinstance(child, str):
            if child.strip():
                content[idx] = f"{child.split(':', 1)[0].strip()}: {REDACTED_TEXT}" if ":" in child else REDACTED_TEXT
            continue
        if not isinstance(child, dict):
            continue
        tag = _local_name(child)
        if tag in _SENSITIVE_ID_FEATURE_VALUE_TAGS:
            if _text(child):
                child["content"] = [REDACTED_TEXT]
        elif tag == "valueDate":
            _redact_all_text_leaves(child)
        elif tag != "type":
            _scrub_ssn_in_node(child)


def _scrub_identity_document(doc) -> None:
    """Fail closed on every Individual ``<identityDocument>``, preserving only non-PII descriptor metadata."""
    for child in doc["content"]:
        if not isinstance(child, dict):
            continue
        tag = _local_name(child)
        if tag in _SENSITIVE_DOC_VALUE_TAGS:
            if _text(child):
                child["content"] = [REDACTED_TEXT]
        elif tag == "idFeatures":
            for id_feature in _children(child, "idFeature"):
                _scrub_id_feature(id_feature)
        else:
            _scrub_ssn_in_node(child)


def _coarsen_value_date_child(child) -> None:
    tag = _local_name(child)
    if tag in _VALUE_DATE_META_TAGS:
        return
    raw_date = (_text(child) or "").strip()
    if not raw_date:
        return
    strict = _ISO_DATE_RE.match(raw_date)
    year_match = strict or _YEAR_RE.search(raw_date)
    if not year_match:
        child["content"] = [REDACTED_TEXT]
        return
    year = year_match.group(1)
    if tag in _VALUE_DATE_START_TAGS:
        target = f"{year}-01-01"
    elif tag in _VALUE_DATE_END_TAGS:
        target = f"{year}-12-31"
    else:
        target = year
    if raw_date != target:
        child["content"] = [target]


def _scrub_feature(feature) -> None:
    type_node = _one(feature, "type")
    feature_type = (_text(type_node) or "").strip()
    feature_type_id = _attribute(type_node, "featureTypeId")
    is_birthdate = feature_type_id == "8" or feature_type.lower() in {"birthdate", "date of birth"}
    if is_birthdate:
        val_node = _one(feature, "value")
        if val_node is not None:
            raw_val = (_text(val_node) or "").strip()
            year_match = _YEAR_RE.search(raw_val)
            if raw_val and raw_val != (year_match.group(1) if year_match else ""):
                val_node["content"] = [year_match.group(1) if year_match else REDACTED_TEXT]
        for vdate in _children(feature, "valueDate"):
            for child in vdate["content"]:
                if isinstance(child, dict):
                    _coarsen_value_date_child(child)
        for child in feature["content"]:
            if not isinstance(child, dict):
                continue
            tag = _local_name(child)
            if tag in {"comments", "comment", "note", "detail"}:
                if _text(child):
                    child["content"] = [REDACTED_TEXT]
            elif tag not in {"type", "value", "valueDate"}:
                _scrub_ssn_in_node(child)
        return
    sensitive_type = feature_type_id in _SENSITIVE_FEATURE_TYPE_IDS or bool(
        _SENSITIVE_FEATURE_TYPE_RE.search(feature_type)
    )
    for child in feature["content"]:
        if not isinstance(child, dict):
            continue
        tag = _local_name(child)
        if sensitive_type and tag in _SENSITIVE_FEATURE_VALUE_TAGS:
            if _text(child):
                child["content"] = [REDACTED_TEXT]
        else:
            _scrub_ssn_in_node(child)


def _scrub_address(address) -> None:
    for child in address["content"]:
        if not isinstance(child, dict):
            continue
        tag = _local_name(child)
        if tag.lower() in _DIRECT_STREET_TAGS:
            if _text(child):
                child["content"] = [REDACTED_TEXT]
        elif tag == "addressPart":
            part_type = (_text(_one(child, "type")) or "").strip()
            val_node = _one(child, "value")
            if val_node is not None and _text(val_node):
                if _STREET_PART_TYPE_RE.match(part_type):
                    val_node["content"] = [REDACTED_TEXT]
                else:
                    _scrub_ssn_in_node(val_node)
        else:
            _scrub_address(child)


def _scrub_individual_entity(node):
    """Scrub sensitive natural-person PII while preserving entity structure, names, city, country, and UIDs."""
    scrubbed = copy.deepcopy(node)
    for remarks in _children(scrubbed, "generalInfo", "remarks"):
        if _text(remarks):
            remarks["content"] = [REDACTED_TEXT]
    for remarks in _children(scrubbed, "remarks"):
        if _text(remarks):
            remarks["content"] = [REDACTED_TEXT]
    for doc in _children(scrubbed, "identityDocuments", "identityDocument"):
        _scrub_identity_document(doc)
    for feature in _children(scrubbed, "features", "feature"):
        _scrub_feature(feature)
    for address in _children(scrubbed, "addresses", "address"):
        _scrub_address(address)
    return scrubbed


def _entity(item, snapshot_id, scope):
    record = item["record"]
    node = record["element"]
    entity_id = record["entity_id"]
    identity_id = _text(_one(node, "generalInfo", "identityId"))
    if (
        node["name"] != NAMESPACE + "entity"
        or not entity_id
        or entity_id != _attribute(node, "id")
        or identity_id != record["identity_id"]
    ):
        raise ValueError("OFAC entity identity differs from its literal source")
    kind = _one(node, "generalInfo", "entityType")
    entity_type_raw = _text(kind)
    entity_type_ref_id = _attribute(kind, "refId")
    is_individual = (
        (entity_type_raw is not None and entity_type_raw.strip().lower() == "individual")
        or entity_type_ref_id == "600"
    )
    published_node = _scrub_individual_entity(node) if is_individual else node
    names = []
    for name in _children(published_node, "names", "name"):
        if _text(_one(name, "isPrimary")) == "true":
            for translation in _children(name, "translations", "translation"):
                if _text(_one(translation, "isPrimary")) == "true":
                    value = _text(_one(translation, "formattedFullName"))
                    if value is not None:
                        names.append(value)
    return {
        "snapshot_id": snapshot_id,
        "selected_list": scope["selected_list"],
        "entity_id": entity_id,
        "identity_id": identity_id,
        "entity_type_raw": entity_type_raw,
        "entity_type_ref_id": entity_type_ref_id,
        "primary_names_json": _json(names),
        **{column: _json(_children(published_node, section)) for column, section in SECTIONS.items()},
        "entity_content_sha256": "sha256:" + hashlib.sha256(_json(_content(node)).encode()).hexdigest(),
        "source_record_id": item["sourceRecordId"],
        "source_locator_json": _json(record["source_locator"]),
        "raw_entity_json": _json(published_node),
    }


def entity_feins(row):
    """Distinct EINs from valid US FEIN documents in the already privacy-filtered observation."""
    if row["entity_type_raw"] != "Entity" or row["entity_type_ref_id"] == "600":
        return
    # Most observations have no FEIN. Only decode candidate sections, then require an exact structured type.
    identifiers = row.get("identifiers_json") or ""
    if "US FEIN" not in identifiers:
        return
    seen = set()
    for section in json.loads(identifiers):
        for doc in _children(section, "identityDocument"):
            if _text(_one(doc, "type")) != "US FEIN":
                continue
            validity = _text(_one(doc, "isValid"))
            if validity is not None and validity.strip().lower() not in {"true", "1"}:
                continue
            number = (_text(_one(doc, "documentNumber")) or "").strip()
            if not re.fullmatch(r"[0-9]{2}-?[0-9]{7}", number):
                continue
            ein = number.replace("-", "")
            if ein != "000000000" and ein not in seen:
                seen.add(ein)
                yield {"snapshot_id": row["snapshot_id"], "entity_id": row["entity_id"], "ein": ein}


def _rows(readers, snapshots, feins):
    releases = set()
    for reader in readers:
        snapshot_id = reader.pin.artifact_digest
        if snapshot_id in releases:
            raise ValueError("An OFAC source release was supplied twice")
        releases.add(snapshot_id)
        outcome = reader.collection_outcome
        if (
            outcome["failedRecordCount"]
            or outcome["discardedObservationCount"]
            or outcome["discoveredRecordCount"] != outcome["publishedRecordCount"]
        ):
            raise ValueError("OFAC requires a complete accepted snapshot")
        scope = outcome["requestedScope"]
        if scope["selected_list"] not in {"sdn", "consolidated"}:
            raise ValueError("Unknown OFAC selected list")
        metadata, entity_ids = [], set()
        records = 0
        data_as_of = None
        for item in reader.iter_records():
            record = item["record"]
            locator = record["source_locator"]
            if (
                record["selected_list"] != scope["selected_list"]
                or locator["response_sha256"] != scope["capture"]["response_sha256"]
                or locator["member_name"] != scope["member_name"]
                or locator["observed_at"] != scope["capture"]["observed_at"]
                or locator["request_url"] != scope["capture"]["request_url"]
            ):
                raise ValueError("OFAC observation differs from its selected capture")
            records += 1
            if record["kind"] == "entity":
                row = _entity(item, snapshot_id, scope)
                if row["entity_id"] in entity_ids:
                    raise ValueError("OFAC repeats an entity within one selected snapshot")
                entity_ids.add(row["entity_id"])
                feins.extend(entity_feins(row))
                yield row
            else:
                metadata.append(item)
                if record["element"]["name"] == NAMESPACE + "publicationInfo":
                    if data_as_of is not None:
                        raise ValueError("OFAC repeats publication metadata")
                    data_as_of = _text(_one(record["element"], "dataAsOf"))
        if records != outcome["publishedRecordCount"] or not data_as_of:
            raise ValueError("OFAC population or publication metadata is incomplete")
        snapshots.append({
            "snapshot_id": snapshot_id,
            "selected_list": scope["selected_list"],
            "observed_at": scope["capture"]["observed_at"],
            # Some publisher values have an offset and some do not. Preserve both.
            "data_as_of_raw": data_as_of,
            "entity_count": len(entity_ids),
            "source_release_logical_id": reader.pin.logical_id,
            "source_release_digest": reader.pin.artifact_digest,
            "source_selection_json": _json(scope),
            "raw_metadata_json": _json(metadata),
        })
    if not releases:
        raise ValueError("Declare at least one OFAC snapshot release")


def build_ofac(readers, output_dir: Path):
    """Read each release once; keep shared dictionaries once per snapshot."""
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    destinations = [output_dir / (table + ".parquet") for table in SCHEMAS]
    if any(path.exists() for path in destinations):
        raise ValueError("Use fresh output paths for each OFAC generation")
    snapshots, feins = [], []
    with TemporaryDirectory(dir=output_dir) as temporary:
        staging = Path(temporary)
        write_rows(_rows(readers, snapshots, feins), staging / f"{ENTITY_TABLE}.parquet", ENTITY_SCHEMA, batch_size=128)
        write_rows(snapshots, staging / f"{SNAPSHOT_TABLE}.parquet", SNAPSHOT_SCHEMA)
        write_rows(feins, staging / f"{FEIN_TABLE}.parquet", FEIN_SCHEMA)
        outputs = [(staging / path.name, path) for path in destinations]
        try:
            for source, destination in outputs:
                destination.hardlink_to(source)
        except BaseException:
            # Staging shares the destination filesystem. Roll back only files
            # this attempt installed, preserving a competing writer's output.
            for source, destination in outputs:
                try:
                    if not destination.is_symlink() and destination.samefile(source):
                        destination.unlink()
                except FileNotFoundError:
                    pass
            raise
    return tuple(destinations)
