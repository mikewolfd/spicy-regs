# `ss-h2sy` Privacy Gate & `blocked=TRUE` Circuit Gap Backfill Audit

## Current Gating Status (`ss-t5cr` is OPEN)

- **Owner policy decision (`ss-t5cr`, `2027-01-02T01:03:00Z`):** HARD RED LINE APPROVED.
  - Enforce fail-closed `blocked=FALSE` filtering across `court-opinion-clusters`, `court-opinions`, and `court-opinion-texts` before public republish or search indexing.
  - Quarantine `courtlistener-bankruptcy-dockets` (`99.79%` `blocked=TRUE`).
  - Strip `court_dockets.firms[]` contact PII and `spicyregs:comments` consumer emails (retaining raw copies strictly in private Ring-1 R2).
- **Live R2 / DDK status:** `ss-t5cr` remains **OPEN** because live public R2 republish/scrub has not yet run.
- **What this branch does (and does NOT do):**
  - Builds atop `fork/main` commit `1c64b8e20` (#659), which already enforces `blocked is False` in `build_court_opinion_texts.py` and `_public_firms` email/phone redaction in `build_courtlistener.py`.
  - Adds offline, fail-closed `build_rule_litigation_dispositions.py` + planted negative-control tests matching `c7-rules-ui`'s nullable `litigation_disposition` seam on `rule_current_posture`.
  - Does **NOT** touch live R2 objects, does **NOT** index un-scrubbed `court_opinion_*` tables into `data-design-kit/deploy/spicygov/federation.json`, and does **NOT** deploy.

## CourtListener 2025–2026 `blocked=TRUE` Circuit Gap vs. Official Backfill Decision

Blind audit (`ss-t5cr` / `ss-h2sy`) found that CourtListener sets `blocked=TRUE` on **68–80%** of 2025–2026 appellate clusters in `ca5`, `ca9`, `ca11`, and `cafc` (noindex/privacy takedown policy applied broadly at court/source level). Because we will **never** relax `blocked=FALSE` to fill coverage gaps:

1. **Selected posture (Option 1 + targeted official backfill):**
   - Index only verified `blocked=FALSE` CourtListener clusters/opinions/texts after `ss-t5cr` republishes scrubbed R2 tables.
   - Backfill missing 2025–2026 published federal appellate opinions exclusively from official government primary feeds:
     - **GovInfo `USCOURTS` collection** (published slip opinions in public domain with official docket/court metadata, no CourtListener `noindex` hold).
     - **Official U.S. Court of Appeals RSS/opinions pages** (`ca5`, `ca9`, `ca11`, `cafc`, `cadc`, etc.) under polite `robots.txt` / explicit `User-Agent` compliance (no WAF/CAPTCHA bypass, no paid APIs).
2. **Explicitly rejected:**
   - Relaxing `blocked=FALSE` (violates `ss-t5cr` hard red line).
   - Indexing `court_dockets` NOS 899 alone (misses direct circuit petitions under CAA/CWA/Hobbs Act and retains `firms[]` risk if un-scrubbed).

## Post-`ss-t5cr` Cutover Checklist

1. Complete live R2 scrub & republish for `ss-t5cr` (confirm `0` `blocked=TRUE` rows across public `court_opinion_texts` and `court_opinions`, `0` consumer emails/phones in public `court_dockets.firms[]`, bankruptcy table quarantined).
2. Wire `build_rule_litigation_dispositions.py` into the published family pipeline and join its `summarize_disposition_for_rule_posture()` output into `c7-rules-ui`'s `rule_current_posture.litigation_disposition` field.
3. Index verified `blocked=FALSE` federal appellate + `dcd` opinion clusters (plus GovInfo `USCOURTS` backfill) into `data-design-kit/deploy/spicygov/federation.json` `rowSearch`/`all-titles`, and verify live queries for `Ryan LLC v. FTC`, `Texas v. DOL`, `Ohio v. EPA`, and `Loper Bright`.
