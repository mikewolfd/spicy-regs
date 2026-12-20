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

PUBLICATION = "631907df5399953cead43be16c4ebd12d4764475d4f6ad33693f2856fd33067c"
SEAL = "2f1984e2de3f755d7f2e8ed0a2fc4e13cffe1b8b72491814a3dbd01051afea7a"
RELEASE = "urn:spicyentities:release:seed-v66:49c99ee5680b"
IMAGE = "sha256:64eb5040f96d5b3513a64978b5e8e5bd0552e184fca1fb16474ec0c78217131a"
RECEIPT = "sha256:f608c3801d656b26e90376c76bd534c49e913f09e627d593c1fd43de60aac270"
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
              == "c6f180545f0966324d018c16b8c33853c5637b3b0fb77076caa6864962851884",
              "Relationship release disagrees with v66")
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
