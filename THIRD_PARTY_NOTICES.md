# Third-party notices for the Workday collector

This repository includes or uses the following third-party work.

| Upstream | How it is used | License | Notice |
| --- | --- | --- | --- |
| [Stapply ats-scrapers](https://github.com/kalil0321/ats-scrapers) by Kalil Bouzigues | Daily Parquet job dataset queried at run time by `workday_collector/stapply.py` to discover Workday boards | MIT | [`workday_collector/LICENSE.stapply`](workday_collector/LICENSE.stapply) |
| [SimplifyJobs Summer2026-Internships](https://github.com/SimplifyJobs/Summer2026-Internships) | `listings.json` downloaded at run time by `workday_collector/simplify.py` for Workday board discovery and gap-fill. The listings themselves are not stored in this repository. | No license published upstream | — |

The Workday client in `workday_collector/providers.py` is original code that calls Workday's public CXS job-board API.
