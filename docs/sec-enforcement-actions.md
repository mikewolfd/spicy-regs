# Look up SEC enforcement actions

`sec_enforcement_actions` has one row for each release on three lists on the SEC's site:
[administrative proceedings](https://www.sec.gov/enforcement-litigation/administrative-proceedings),
[litigation releases](https://www.sec.gov/enforcement-litigation/litigation-releases) (court cases) and
[trading suspensions](https://www.sec.gov/enforcement-litigation/trading-suspensions). They start in September 1995.
`.github/workflows/refresh-sec-enforcement-actions.yml` reads the lists again on workdays.

- **Outcomes.** The lists do not say how a case ended. Being named is not proof of wrongdoing. Read the release.
- **Names.** `respondents` is the SEC's own text, with several names in one field and no company number. Different
  people and companies can share a name, so a match by name is not proof that two records are about the same one.
- **Releases, not cases.** One case can have several releases. `file_number` groups administrative ones.
- **Checks.** Each list has to hold as many different releases as the SEC says. If a release is added while the pages
  are read, the workflow reads that list again. An empty list, or a release without a number, stops the refresh.
