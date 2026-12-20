"""Run inside the immutable reader image, using its bounded loopback MCP client."""
import os
from pathlib import Path
import socket
import sys
import time

sys.path.insert(0, "/app/lock")
import qualify_reader as q  # noqa: E402
from spicy_regs.fec_release import load_receipt, runtime_consumer  # noqa: E402
from spicy_regs.runtime_bounds import RequestBound  # noqa: E402

PUBLICATION = "90dc24b330beb23bed55e3ad674c587de338131070db5d7d95d15d66ddca11cb"
SEAL = "38cd7b295bda71a10463aea87bb519c8a6e76439cebef8108cbdf6a40d8766c1"
RELEASE = "urn:spicyentities:release:seed-v67:964d1d3933a7"
IMAGE = "sha256:27d28338218d318c3c47ff44f600e5ada2383680757258c06c28252988f5fa43"
RECEIPT = "sha256:e9c42e52147004f9a41259a9fe81c4ecb023d611835a56029382b160272bc8bf"
TOOLS = {"resolve_entity", "entity_relationships", "witness_disclosures", "fec_committee_insights"}
PERSON = "person:4418e1ccd370a193"
KEY = "01164ed752763caa"
SAMPLE = {"mode": "candidate", "system": "name", "identifier": "Hart InterCivic"}


class Probe(q.Client):
    """Capture availability as soon as the normal discovery check succeeds."""

    def request(self, label, method, params=None):
        result = super().request(label, method, params)
        if method == "tools/list":
            tools = {t["name"]: t["inputSchema"] for t in result["tools"]}
            q.require(TOOLS <= tools.keys(), "Missing public tools")
            q.require("mode" in tools["resolve_entity"]["properties"], "Missing candidate mode")
            self.first = self.tool("on-discovery", "resolve_entity", SAMPLE)
        return result


def ready(client, deadline):
    answer = client.first
    i = 0
    # Only the reader's explicit preparation state permits another readiness poll.
    while answer == {"status": "unavailable", "reason": "Preparing the approved public resolver pack"}:
        q.require(time.monotonic() < deadline, "Resolver still preparing after deadline")
        time.sleep(2)
        i += 1
        answer = client.tool(f"readiness-{i}", "resolve_entity", SAMPLE)
    return answer


def verdict(answer, expected, entity):
    q.require(answer.get("status") == "ok" and answer.get("verdict") == expected
              and answer.get("entity_id") == entity, "Unexpected candidate result")
    q.require((answer["release_id"], answer["as_of_date"], answer["publication_sha256"], answer["seal_sha256"])
              == (RELEASE, "2026-11-22", PUBLICATION, SEAL), "Unexpected candidate snapshot")


def public_tools(client, first):
    verdict(first, "MATCH", "org:fdcc7b9553db5024")
    for i, (name, extra, expected, entity) in enumerate([
        ("Election Assistance Commission", {"role": "federal_agency"}, "MATCH", "org:349dce251495e1f9"),
        ("Sen. Bernie Sanders", {}, "MATCH", PERSON),
        ("Joe Biden", {"limit": 1}, "AMBIGUOUS", None),
        ("Imaginary Vendor 841", {}, "ABSTAIN", None),
        ("46102", {"system": "census_county_fips", "entity_kind": "gov_unit"}, "MATCH", "gov_unit:d99e7a355bc87763"),
        ("46102", {"system": "census_county_fips", "entity_kind": "person"}, "ABSTAIN", None),
    ]):
        args = {**SAMPLE, "identifier": name, **extra}
        verdict(client.tool(f"lookup-{i}", "resolve_entity", args),
                expected, entity)

    rel = client.tool("committee-links", "entity_relationships", {
        "entity_id": PERSON, "direction": "outgoing", "relationship_type": "principal_campaign_committee", "limit": 10,
    })
    q.require(rel["status"] == "ok" and rel["privacy"]["privacy_audit_passed"]
              and rel["privacy"]["audience"] == "publishable" and rel["provenance"]["release_id"] == RELEASE
              and rel["provenance"]["tables"]["projected_relationships"]["sha256"]
              == "a1c078c5964d24983c76c523da5e95c5b37f224fca6173a70b8b28feca10f035",
              "Relationship release disagrees with v67")
    edges = rel["relationships"]
    q.require(len(edges) == rel["total_matching_relationships"] == 8
              and all(e["subject"]["entity_id"] == PERSON and e["relationship_type"] == "principal_campaign_committee"
                      for e in edges)
              and any(e["relationship_key"] == "fec_candidate:P60007168|principal_campaign_committee|fec_committee:C00696948"
                      and e["object"]["entity_id"] == "org:46ae54d874499215" for e in edges),
              "Reviewed candidate committee edge missing")

    witness = client.tool("disclosure", "witness_disclosures", {"witness_key": KEY, "disclosure_type": "federal_grant_contract", "limit": 1})
    privacy = witness["privacy"]
    q.require(witness["status"] == "ok" and privacy["audience"] == "public" and privacy["pii_audit_passed"]
              and privacy["pii_leaks_total"] == 0 and witness["provenance"]["release_id"] == "c118-plus-substantive-all-9a6a2dd467da"
              and witness["provenance"]["spicyentities_provenance"]["release_id"] == RELEASE
              and witness["witness_identities"][KEY]["person_id"] == "person:6e5015973ba94427",
              "Witness evidence or public identity differs")
    grant, = witness["grant_disclosures"]
    q.require(grant["witness_key"] == KEY and grant["claim_id"] == "wgd_21c8d612b32e31125c226b90"
              and grant["disclosure_type"] == "federal_grant_contract" and grant["amount_usd"] == 837000
              and grant["recipient_entity"] is None
              and grant["evidence"]["body_sha"] == "852ffe37ae709bb69b750551f74786efcd00277564a17e52908165c56c0846b7",
              "Reviewed witness disclosure differs")

    fec = client.tool("committee-ranking", "fec_committee_insights", {"cycle": 2026, "limit": 1})
    privacy = fec["privacy"]
    q.require(fec["status"] == "ok" and privacy["audience"] == "public" and not privacy["contains_home_addresses"]
              and not privacy["contains_donor_names"] and privacy["k_anonymity_min_donors"] == 10
              and fec["provenance"]["release_id"] == "344e9e279a3c131f8182cddf11666077fa3138488929f52cac5af0e474f5e985"
              and fec["provenance"]["manifest_sha256"] == "198b882a09f46a3501569f087d8e2209c2431c338f86f45afe711096aa1cc21e",
              "Committee aggregate selection or privacy changed")
    top, = fec["committees"]
    q.require(top["reporting_committee_id"] == "C00743468" and top["clean_amount_usd"] == 32198.22
              and top["clean_transaction_count"] == 540 and top["recurring_amount_share"] == 1, "Expected a populated public committee aggregate")


def dates(client):
    def read(label, kind, entity=None, **extra):
        args = {"relationship_type": kind, "limit": 6, **extra}
        if entity:
            args["entity_id"] = entity
        result = client.tool("dates-" + label, "entity_relationships", args)
        q.require(result["status"] == "ok" and result["provenance"]["release_id"] == RELEASE, "Relationship source")
        return result["relationships"]

    for i, (person, key) in enumerate((
        ("person:00066ff79222614a", "3b68bdb77c129e95"),
        ("person:1d643d411a9ab64a", "2dc74d73152b24f9"),
        ("person:1ddea37957f29196", "85bc847b9dfadce9"),
    )):
        rows = read("proxy-" + str(i), "testified_representing", person)
        row, = [r for r in rows if r["subject"]["source_identifier"] == key]
        episode, = row["episodes"]
        for item in (row, episode):
            q.require(item["date_precision"] == "unknown" and item["valid_from"] is None
                      and item["valid_through"] is None, "Unsupported hearing year")
        q.require(key in episode["evidence_locator"] and row["is_current"] is None
                  and row["source_is_current"] is False, "Source evidence lost")
    rows = read("day", "testified_representing", "person:0008af1bbbfa3546")
    day, = [r for r in rows if r["subject"]["source_identifier"] == "79f11c5d6faadbca"]
    q.require(day["date_precision"] == "exact_day" and day["valid_from"] == "2026-09-15", "Lost known day")
    for kind in ("appointed_to", "former_official_of"):
        q.require(not read("current-" + kind, kind, current_only=True), "Unproven ongoing role")
    rows = read("unknown", "testified_representing", "person:0031b0a3aa37fc61")
    unknown, = [r for r in rows if r["relationship_key"].startswith("ct_witness_appearance:8d8307eb83a1c83a|")]
    q.require(unknown["date_precision"] == "unknown" and unknown["valid_from"] is None and unknown["valid_through"] is None,
              "Missing date presented as fact")
    q.require(not read("current", "testified_representing", current_only=True), "Unknown date presented as current")
    judge, = read("court", "judge_of", "person:00240d00f9363780")
    president, = read("president", "appointed_by", "person:00240d00f9363780")
    q.require(judge["date_precision"] == "exact_day" and judge["valid_from"] == "1923-06-24"
              and judge["valid_through"] == "1971-03-24" and judge["object"]["entity_id"] == "org:c871732f975c6957"
              and president["object"]["entity_id"] == "person:15d3fddcce398c48", "Judicial evidence mismatch")
    print("PASS unsupported years, known day, undated hearing, current role limits and judicial filters")


def main(case):
    output = Path("/qualification-output")
    started = time.monotonic()
    report = {"case": case, "status": "failed", "scope": "isolated image, loopback MCP"}
    try:
        q.require(case in {"approved", "wrong-publication", "wrong-seal"}, "Unknown case")
        q.require(os.environ["SPICY_REGS_FEC_RELEASE_SHA256"] == RECEIPT
                  and os.environ["SPICY_REGS_CONSUMER_IMAGE_DIGEST"] == IMAGE
                  and os.environ["SPICYENTITIES_RESOLVER_PUBLICATION_SHA256"]
                  == ("0" * 64 if case == "wrong-publication" else PUBLICATION)
                  and os.environ["SPICYENTITIES_RESOLVER_SEAL_SHA256"]
                  == ("0" * 64 if case == "wrong-seal" else SEAL), "Unexpected container settings")
        with RequestBound(20, "FEC receipt deadline").scope():
            receipt = load_receipt(RECEIPT, os.environ["SPICY_REGS_R2_URL"])
        q.require(receipt["consumer"] == runtime_consumer(IMAGE), "Wrong installed code")
        q.save(output / "selected-receipt.json", receipt)
        while True:
            try:
                with socket.create_connection(("127.0.0.1", 8080), timeout=.25):
                    break
            except OSError:
                q.require(time.monotonic() - started < 65, "Reader port unavailable")
                time.sleep(.25)
        report.update(port_seconds=time.monotonic() - started, receipt_sha256=RECEIPT, consumer=receipt["consumer"])
        deadline = time.monotonic() + 130
        client = Probe(output)
        q.exercise(client, receipt, RECEIPT)
        answer = ready(client, deadline)
        report.update(initial_status=client.first["status"], resolved_status=answer["status"])
        if case == "approved":
            public_tools(client, answer)
            dates(client)
        else:
            q.require(answer == {"status": "unavailable", "reason": "Public resolver pack verification failed"},
                      "Wrong pin did not fail closed")
        protected = client.tool("fec-after", "query_sql", {"sql": q.SQL, "max_rows": 2})
        q.check_query(protected, receipt, RECEIPT)
        report["status"] = "pass"
    finally:
        report["seconds"] = time.monotonic() - started
        q.save(output / "qualification.json", report)
        print(report)


if __name__ == "__main__":
    main(sys.argv[1])
