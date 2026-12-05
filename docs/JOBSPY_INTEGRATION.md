# JobSpy Integration Reference

This document is the stable reference for the external JobSpy boundary. For the complete ingestion lifecycle, see [Job Ingestion](job-ingestion.md). For the canonical job and derived fields, see [Domain and Data Normalization](https://github.com/KaiusJin/WeCanFindIntern/blob/main/docs/modules/domain-normalization.md).

```mermaid
flowchart LR
    Q[Validated JobSpyQuery] --> V[Shared source dispatch]
    V --> D[Pandas DataFrame]
    D --> S[Stable 18-column frame]
    S --> N[NormalizedJob list]
    N --> L{Campaign LinkedIn row}
    L -->|yes| H[Post-deduplication detail hydration]
    L -->|no| C[Canonical ingestion pipeline]
    H --> C
    D -->|empty + captured source error| E[Retryable RuntimeError]
    D -->|empty without source error| Z[Successful empty result]
```

## Version baseline

- Upstream project: <https://github.com/speedyapply/JobSpy>
- Upstream package: `python-jobspy` (source integrated locally)
- Audited version: `1.1.82`
- Vendored commit: `fda080a373e8226f3fd60635323f5da9af9892b1`
- Python requirement: 3.10+

The source lives in separate `cloud/sources/jobspy/linkedin/` and `cloud/sources/jobspy/indeed/` directories. Shared models, HTTP helpers and dispatch live in the adjacent `shared/` directory. Cloud dependencies are installed from `cloud/requirements.txt`; no separate JobSpy package is required. The original MIT license is preserved in `cloud/sources/jobspy/LICENSE`.

## JobSpy DataFrame columns

`shared.dispatch.scrape_jobs()` returns a pandas DataFrame with the columns in `shared.util.desired_order`; the adapter's `JOBSPY_COLUMNS` is that same list:

| Field | Meaning |
|---|---|
| `id` | Source job ID |
| `site` | Source name |
| `job_url` | Source listing URL |
| `job_url_direct` | Direct application URL |
| `title` | Job title |
| `company` | Company name |
| `location` | The board's location text (LinkedIn card text; "Remote" for an Indeed remote job) |
| `location_city` / `location_state` / `location_country` | Indeed's structured location fields, parsed by `cloud.location.resolve_location()` |
| `date_posted` | Source posted date |
| `work_mode` | The work mode Indeed's attributes state (`remote`, `hybrid`, `onsite`); empty for LinkedIn |
| `salary_source` | Provider salary origin |
| `interval` | Salary interval |
| `min_amount` / `max_amount` | Salary bounds |
| `currency` | Salary currency |
| `description` | Job description |

JobSpy may return zero rows and zero columns for an empty search. `stabilize_jobspy_frame()` adds the full column set and preserves the same output contract for empty and non-empty runs.

## Project boundary

`NormalizedJob` in `cloud/sources/jobspy/adapter.py` is the project boundary. It converts provider rows into typed fields while keeping a cleaned raw dictionary for diagnostics. Downstream code uses `NormalizedJob` and `CanonicalJobInput`, never a provider DataFrame.

Source fields are asymmetric by design. Missing company metadata, salary, skills, descriptions, or IDs are valid provider outcomes. The adapter uses `None`/empty lists rather than inventing values. Flattened source strings are split only where the internal contract needs a list.

## Error distinction

Some scrapers log errors and return an empty DataFrame. `scrape_checked()` captures ERROR records from JobSpy loggers:

- no jobs and no captured error: normal empty result;
- no jobs plus a captured error: raises a retryable exception;
- jobs returned: normal result, with any non-fatal source logs left to the run log.

This distinction is used by the campaign retry policy.

## Query constraints

`JobSpyQuery` carries only what the campaign sets: sources, search term,
location, distance, result count, Indeed country, description format, the
LinkedIn description flag, offset, `hours_old` and verbosity. Every source gets
the same query shape. The posting-age window (`hours_old`) is the only search
filter either board receives.

The delivered catalog enables LinkedIn descriptions, but the campaign forces
the list phase to `linkedin_fetch_description=false`. It first deduplicates Job
IDs across keyword queries and drops every ID the database already holds with
a JD, then uses `LinkedIn.get_job_details()` once per remaining ID. This keeps
the stable JobSpy DataFrame contract while avoiding duplicate detail calls.

## Upgrade procedure

When upgrading JobSpy:

1. Update the source-specific directories and shared helpers under `cloud/sources/jobspy/`, and record the upstream commit/version.
2. Compare upstream `JobPost` and desired column ordering.
3. Update `JOBSPY_COLUMNS` and this table.
4. Run adapter, normalization, and route tests.
5. Inspect a cloud workflow run for source/query failures.
6. Verify raw snapshots, normalized records, PostgreSQL ingest, and public feed output separately.

The upgrade is complete only when the vendored source version/commit, adapter
column contract, normalization tests, cloud collection, database ingest, and
public schema all describe the same provider shape.

## Vendored provider scope

The integrated JobSpy-derived code includes only Indeed and LinkedIn. Other upstream
collectors, their query options, release configuration, and development tooling
are removed. The upstream MIT license is retained.
