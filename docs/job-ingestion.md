# Job Ingestion Module

## Purpose

The ingestion module turns source-specific JobSpy results into stable internal records, stores the raw source material, and coordinates multi-source collection. Its public boundary is `NormalizedJob`; downstream business code never depends directly on a JobSpy DataFrame.

## Components

| Component | File | Responsibility |
|---|---|---|
| Query contract | `cloud/sources/jobspy/adapter.py` | Validates the arguments passed to JobSpy |
| JobSpy boundary | `cloud/sources/jobspy/adapter.py` | Calls vendored JobSpy and normalizes rows |
| Collection catalog | `cloud/planning/collection_catalog.py` | Expands JSON plans into executable definitions |
| JobSpy stage | `cloud/sources/jobspy/stage.py` | Runs every Indeed/LinkedIn query with retries and source circuits, then hydrates LinkedIn details |
| Job-board stage | `cloud/sources/job_boards/stage.py` | Loads SimplifyJobs and Stapply, then polls every board |
| Post-collection pipeline | `cloud/pipeline/` | Persists and deduplicates, then enriches salary and recruiting term |
| Campaign runner | `cloud/campaign.py` | Orchestrates planning, both source stages and the pipeline |
| Source monitor | `cloud/ops/monitor.py` | Per-collector counts and SimplifyJobs recall for the ops report |
| Job boards | `cloud/sources/job_boards/` | Polls public Greenhouse / Lever / Ashby boards and emits `NormalizedJob` (`workday_collector` polls Workday on CSC) |

The Indeed and LinkedIn implementations live in separate `sources/jobspy/indeed/`
and `sources/jobspy/linkedin/` directories under `cloud/`. Their models,
HTTP helpers and dispatch live in `sources/jobspy/shared/`. The project uses this
integrated source with the cloud dependency list in `cloud/requirements.txt`.

## Input contract

`JobSpyQuery` contains the source list, search term, location, distance, result count, Indeed country, description format, offset, age filter (`hours_old`) and verbosity. Every source gets the same query shape; the age filter (`defaults.recent_hours`, 48) is the only search filter either board receives.

## Processing a query

`scrape_and_normalize()` performs the following steps:

1. Calls JobSpy `scrape_jobs()` with the validated query.
2. Copies the DataFrame and applies `stabilize_jobspy_frame()`.
3. Adds missing columns from the project’s documented JobSpy column set, including for a zero-row response.
4. Restricts the DataFrame to that stable column order.
5. Converts rows to JSON-safe dictionaries.
6. Converts each row into `NormalizedJob`.

JobSpy returns a pandas DataFrame. A no-result response can have zero rows and zero columns; stabilization converts it into zero rows with the full stable column contract. Columns outside that set are dropped.

`NormalizedJob` holds the source fingerprint, source job id, source/direct URLs, title, company, location, posted date, description, salary, the source's own work mode, and `via` (the dataset a board job came through: `simplify`, `stapply`, or none).

## Description format

Every source turns its HTML JD into Markdown with `cloud/sources/markdown.py`
(`html_to_markdown`); `workday_collector` and the Indeed/LinkedIn scrapers use
it too. The stored JD keeps:
- `#`, `##`, `###` headings (`h4`-`h6` become a bold line; a "heading" over 120
  characters, such as an EEO notice wrapped in `<h3>`, stays a paragraph);
- bold, italics, links, tables, numbered lists and `-` bullets, with nested
  items indented;
- no backslash escapes, so `systems_v2` and `5*3` read as written.

Images, scripts and styles are dropped. `normalize_job_description` then trims
spaces and turns every run of blank lines into one blank line; consecutive list
items stay together. Sources that only give plain text (most Stapply platforms)
are stored as given.

`description_hash` covers the JD's words only: Markdown markers, escapes, link
targets, case and spacing are ignored. The same posting formatted differently
by two sources, or by an older converter, keeps one hash, so the exact-JD merge
rule still matches it.

`python -m cloud.storage.reformat_descriptions [--dry-run]` rewrites JDs stored
by the old converter (underlined headings, `*`/`+` bullets, escapes, no blank
lines) into this format and recomputes their hash. Run it once, with no
campaign running; it takes the campaign lock. Paragraph breaks the old
converter deleted cannot be recovered.

## Logged source failures

Some JobSpy scrapers log an HTTP or parsing error and return an empty DataFrame instead of raising. `scrape_checked()` attaches a temporary handler to JobSpy loggers:

- empty result with no captured source error: successful empty page;
- empty result with captured source error: raises a retryable `RuntimeError` containing the latest source messages;
- non-empty result: returns the normal frame/result pair.

The handler only captures errors for the query's own sources, so a concurrent
LinkedIn failure cannot turn a genuinely empty Indeed result into a failure.
It is always removed in a `finally` block so repeated collection does not
accumulate logging handlers.

## ATS board sources

Greenhouse, Lever and Ashby publish the open postings of a company without
authentication, so the collector polls company boards instead of running
keyword searches on LinkedIn or Indeed. Workday boards are polled by
`workday_collector` on CSC (see the root README).

| Provider | Endpoint | Notes |
|---|---|---|
| `greenhouse` | `boards-api.greenhouse.io/v1/boards/{token}/jobs` | Listed without content; `/jobs/{id}` is fetched only for postings that pass the filters and are not already stored with a JD |
| `lever` | `api.lever.co/v0/postings/{token}?mode=json` | Uses the ISO `country` field and `categories.commitment` |
| `ashby` | `api.ashbyhq.com/posting-api/job-board/{token}` | Uses structured addresses; unlisted postings are skipped |

- **Registry.** There is no committed board list. Each run's `discover` step
  builds it from the board URLs in SimplifyJobs and Stapply (below), keeping
  the three polled providers.
- **SimplifyJobs** (`job_boards/simplify.py`). Each run downloads the community
  `listings.json` of the SimplifyJobs internship and new-grad repositories, a
  few seconds of work. It is used three ways:
  1. **Discovery.** Board URLs on the three polled platforms are added to the
     run. For company pages that embed Greenhouse (`?gh_jid=`), the board token
     is guessed from the host or path and confirmed against the Greenhouse API.
  2. **Gap filling.** Active, in-scope listings that no other source collected
     are emitted as `source="simplify"` jobs with the employer's posting URL.
     A listing counts as collected when its posting id appears in a collected
     URL, or when its company and title match.

     Their description comes from the employer's posting
     (`cloud/sources/job_boards/details.py`), using one sequential queue per
     host within `ats.simplify_detail_budget_seconds` (default 600):
     - public posting APIs for Greenhouse (including `?gh_jid=` embeds),
       Lever, Ashby, Workday, SmartRecruiters, Workable and BambooHR;
     - otherwise the page's schema.org `JobPosting` JSON-LD.

     Pages that need a browser or block bots (Tesla, Oracle and UKG
     single-page apps) keep no description. Counters are
     `simplify_detail_found_<method>` and `simplify_detail_missing_<method>`.
     In a test over 1,341 gap-fill postings, 741 (55%) got a description in
     77 s; ATS APIs succeed for about 90% of their postings.
  3. **Coverage.** The same listings are the yardstick for the run report (see
     "Run monitor").

  If the lists cannot be downloaded, the step is skipped with a warning.
- **Stapply backfill.** `job_boards/stapply.py` reads the open
  [Stapply dataset](https://github.com/kalil0321/ats-scrapers) (MIT, refreshed
  about daily). It holds about 90 ATS platforms and company career APIs,
  including iCIMS, Oracle, UKG, SmartRecruiters, Phenom, SuccessFactors,
  Eightfold (Microsoft, NVIDIA, Qualcomm), TikTok, ByteDance, Amazon, Google and
  Meta.
  - DuckDB reads only the US/Canada, non-stale, intern-like rows of
    `all.parquet`, which takes a few minutes. `is_cs_internship` then applies the
    same scope as the board pollers.
  - Rows from Greenhouse, Lever, Ashby and Workday are not emitted, because
    those platforms are polled directly. Greenhouse, Lever and Ashby URLs are
    used only to add boards to this run.
  - If the dataset cannot be read, the backfill is skipped with a warning and
    the campaign continues.
- **Scope.** `job_boards/relevance.py` keeps a posting only if:
  - its title has a computer-science signal and no excluded signal (mechanical,
    hardware/FPGA, marketing, sales, MBA, and so on);
  - its title, or the provider's employment type, marks it as an internship or
    co-op;
  - one of its locations is in the US or Canada.
- **Locations.** Providers hand their structured fields and location text to
  `cloud.location` (`resolve_location`, `parse_places`, `primary_location`).
  `location_text` is the display spelling, for example "Palo Alto, California,
  United States". See "Collector locations" below.
- **Scheduling.** Boards are queued per provider; Greenhouse, Lever and Ashby
  each get `concurrency` workers. Each queue starts at a different board every
  hour, so boards cut off by the deadline are reached first on a later run.
- **Rate limits.** A 429 pauses only the worker for that provider. It cools
  down for 5/10/20/30 s (or `Retry-After`, capped at 60 s) and then retries the
  same request; each success relaxes the next cooldown one step. A 429 never
  fails a board. If the cooldown would pass the stage deadline, the board is
  counted as `skipped_deadline`.
- **Other failures.** A board that returns 404 or 410 is counted as
  `missing`. 5xx responses and connection errors are retried after 2, 5 and
  15 s; after that the board is logged and counted as `failed`. None of these
  fail the campaign or mark it partial. The board is polled again on the next
  run, and its jobs stay until they are archived four months after
  `created_at`.
- **Configuration.** The `defaults.ats` block in `collection_plans.json` holds
  `concurrency`, `boards_budget_seconds` and `simplify_detail_budget_seconds`.
- **Run statistics.** The stage runs after LinkedIn detail hydration and before
  persistence. Its counters are added to `query_stats` with `ats_` and
  `stapply_` prefixes.

## Run monitor

`CampaignResult.monitor` holds operator statistics computed before SimplifyJobs gap filling:
- `sources`: jobs per collector (`indeed`, `linkedin`, `ats_greenhouse`,
  `ats_lever`, `ats_ashby`, `ats_workday`, `stapply`), each with its own
  SimplifyJobs recall, plus `final_jobs` after gap filling, including
  `simplify`;
- `coverage`: overall recall against the active in-scope SimplifyJobs
  listings, recall per platform (`greenhouse`, `lever`, `ashby`, `workday`,
  `greenhouse_embed`, `other`), and a sample of missed listings;
- `simplify_gap_fill_jobs`: how many listings were added as `simplify` jobs.

`query_stats` also counts Indeed and LinkedIn queries per source
(`indeed_succeeded`, `linkedin_failed`, ...) and the stage timings
(`simplify_seconds`, `stapply_seconds`, `ats_seconds`).

## Per-source result caps

`defaults.max_results_by_source` and `defaults.page_size_by_source` set the
result cap and page size of each provider; both name every source. Indeed is
set to 1000 and 1000:
- One JobSpy call follows Indeed's GraphQL cursor to the end of the result set,
  about 750 results for a broad US query. Fetching it in 25-result chunks would
  restart from page 1 for every chunk.
- The Indeed scraper stops when the cursor runs out, instead of
  starting over from the first page.

LinkedIn is capped at 60 results in pages of 10 because of its rate limits.

## Campaign lifecycle

`cloud/campaign.py` separates provider collection from database
mutation:

```mermaid
flowchart TD
    A[Expand collection catalog] --> C[Concurrent source/page queries]
    C --> D[Per-query fingerprint filtering]
    D --> E[Cross-query best-record selection]
    E --> L[Hydrate deduplicated LinkedIn IDs]
    L --> F[CanonicalJobInput conversion]
    F --> G[Set-based unchanged refresh and transactional dedupe]
    G --> H[Salary enrichment]
    H --> I[Recruiting-term enrichment]
    I --> J[Run statistics and success/partial status]
```

The default catalog covers CA and US, the configured software/data/AI internship
and co-op keyword groups, and the Indeed and LinkedIn sources. Every campaign
requests only postings from the previous `recent_hours` (48); there is no
periodic full sweep.

Each catalog definition is executed once per source. A query is paged until the configured maximum result count is reached, JobSpy returns no jobs, no new fingerprints are found, or the query reaches terminal retry failure.

Within one query, `seen_for_query` prevents repeated pages from re-adding a source record. Across concurrent queries, records are keyed by fingerprint; if the same fingerprint appears more than once, the copy with salary data and then the longer description wins.

LinkedIn keyword queries collect list cards without descriptions. The plan
step lists every LinkedIn fingerprint the database already holds with a JD;
a shard discards those cards outright (by ID only; content changes are
ignored). After cross-query fingerprint deduplication, each remaining LinkedIn
ID is fetched once, `defaults.linkedin_detail_concurrency` at a time. Current
list-card metadata remains authoritative while detail-only fields are overlaid.
The stage records `linkedin_detail_fetched`, `linkedin_detail_failed`,
`linkedin_detail_unfinished` and `linkedin_detail_rate_limit_waits`.

## Retry, isolation, and scope filtering

The campaign uses an asyncio semaphore, default concurrency 4, and runs blocking
JobSpy calls in worker threads. Transient failures are retried up to the
configured maximum with exponential backoff and random jitter, capped at 15
seconds. Deterministic provider failures such as unsupported locations or
non-retryable HTTP 4xx responses open a per-run source circuit so remaining
queries for that source are skipped. One source failure does not cancel unrelated
sources.

LinkedIn search and detail HTTP requests share a process-wide controller in
`cloud/sources/jobspy/linkedin/request.py`, which spaces request starts and allows up to two in flight:

- **AIMD:** starts at 0.2 requests/second. Each successful response adds 0.02
  requests/second, up to one request per second. Each HTTP 429 halves the
  rate, with a lower bound of one request every 60 seconds. During recovery only one request may be in flight.
- **Exponential backoff:** consecutive HTTP 429 responses wait 60, then 120
  seconds, plus 0–10 seconds of jitter. Both numeric and HTTP-date `Retry-After`
  headers are honored when they require a longer wait. The requests adapter and
  campaign do not multiply these 429 retries.
- **Circuit breaker:** the third consecutive HTTP 429 opens the controller's
  circuit for at least 300 seconds, or longer if `Retry-After` requires it.
  Calls during this window fail without HTTP traffic. The next call after the
  cooldown is a single half-open probe: success closes the circuit; a failed
  probe reopens it.

LinkedIn and Indeed queries share the campaign's semaphore; the shared
controller above paces LinkedIn requests across them.
**A LinkedIn rate limit never abandons work.** When the controller raises
`LinkedInRateLimitException` (its circuit is open), the campaign:
- waits out the cooldown (`retry_after`, bounded to 60–600 seconds) and retries
  the same page;
- does not count rate-limit waits toward `max_attempts`;
- does not disable the LinkedIn source, so later queries are not skipped.

Detail hydration does the same for each ID. Only a deadline stops the waiting:
- `linkedin_shard_budget_seconds` (default 45 min) bounds a shard: list pages
  may use 60% of it and details the rest;
- `linkedin_details_budget_seconds` bounds the `linkedin-details` retry job.

A query still throttled at the deadline is recorded as `unfinished`. It keeps
the pages already collected, and it counts as a soft failure:
- `linkedin_unfinished` and `linkedin_rate_limit_waits` in the query stats;
- `linkedin_detail_unfinished` and `linkedin_detail_rate_limit_waits` for
  details; the `linkedin-details` job retries the JDs still missing.

Other sources continue. Controller state is local to the Python process.

Indeed returns structured city, state and country codes; they reach
`cloud.location.resolve_location` unparsed (`location_city`, `location_state`,
`location_country` columns). LinkedIn returns the search card's text, which is
kept as written and parsed with the searched country as a tie-breaker only.
Records outside the US and Canada are discarded before persistence; Remote
records are kept.

The cloud runner calls the campaign implementation directly. GitHub Actions concurrency and a PostgreSQL advisory lock prevent overlapping cloud campaigns. Public scraping is not scheduled or executed by the desktop app.

### Concurrency and restart semantics

The semaphore limits query tasks, not the number of API workers or database
connections. Blocking JobSpy work runs in threads so the event loop can schedule
other queries. The database phase begins only after all network tasks finish;
therefore a slow source cannot interleave half-collected source data with an
already-running dedupe batch.

Page offsets and `seen_for_query` are process-local, and nothing persists a
per-page or per-query checkpoint. If a run stops, rerun the whole campaign:
already committed batches are safe because source fingerprints and database
unique constraints make them idempotent. This is a restart-from-source
strategy, not resumable page-level crawling.

## Persistence handoff

After provider collection the campaign converts every
`NormalizedJob` into `CanonicalJobInput`, and writes in batches. Valid structured
source salary is part of that canonical input. All source records are therefore
available to deduplication before description-based enrichment.

At the start of each ingest transaction, one SQL statement finds the incoming
sources already stored. A known source is skipped unless it now brings a JD its
job lacks; a skipped source and its job are not written at all. New sources, and known ones that backfill a JD,
continue through source-fingerprint and dedupe-block advisory locks.

The `Public job feed` workflow is the operational entry point for collection and publication. The desktop consumes the published feed; it does not run JobSpy.

## Collector locations

`cloud/location/` owns every location rule the collector applies. It produces
the domain `Location` model, so stored rows keep one shape; the desktop app
uses its own `wecanfindintern.domain.location` for display.

| Module | Responsibility |
|---|---|
| `model.py` | The domain `Location`, plus `remote_location()` / `is_remote_location()` |
| `gazetteer.py` | Countries and states/provinces from pycountry (ISO 3166); cities of 15,000+ people from GeoNames via geonamescache; a short list of metro areas and abbreviations |
| `text.py` | Remote markers, work-mode labels ("Hybrid - ", "(On-site)"), postal codes, placeholders, and splitting lists of places |
| `parser.py` | `resolve_location()` for structured board fields; `parse_location()` for text |
| `scope.py` | `parse_places()`, `in_scope()`, `primary_location()` for postings with several places |
| `display.py` | The `location_text` spelling |

Rules:

- **Structured fields first.** When a board sends city/state/country fields
  (Indeed, Ashby's postal address, Lever's and Stapply's ISO country), they are
  trusted and text only fills what they leave out.
- **Text is read from the right.** `City, Region, Country` with the trailing
  parts optional: first a country, then a state or province, then a city looked
  up inside them. A written state is a hard constraint, so "Dayton, MN" stays
  in Minnesota and an unlisted town keeps its written state. Two-letter codes
  are states/provinces unless they follow one of their own country's regions
  ("Toronto, ON, CA") or no US state or province uses them ("Paris, FR"); a
  code that is both falls back to the country when only that makes the city
  fit ("Toronto, CA", "Berlin, DE"). Only US states and Canadian provinces are
  indexed as regions: a foreign posting is out of scope whatever its region. Only
  a bare name with neither falls back to the most likely city, with US/Canadian
  cities weighted 3x by population and the searched country preferred.
- **Metro areas.** A metro area around one city is that city: "Greater
  Seattle Area", "Greater Toronto", "GTA" and "Metro Vancouver" store Seattle,
  Toronto and Vancouver. Only areas spanning several cities keep their own name
  (San Francisco Bay Area, Silicon Valley, Dallas-Fort Worth, Research
  Triangle, Tri-State Area).
- **Remote is Remote.** Any remote marker yields `normalized = "remote"` with
  no country, and a remote posting is always in scope.
- **Several places.** A posting is in scope when any of its places is in the
  US or Canada, or Remote; the first such place is the one stored.
- **Work mode is not a place.** A board's own work-mode field (Lever/Ashby
  `workplaceType`, Stapply `workplace_type`, Indeed's work attributes) becomes
  `NormalizedJob.work_mode`. A hybrid job keeps its place and is not Remote;
  a remote job with no US/Canadian place is stored as Remote. Without a stated
  mode, a Remote location gives `remote`, then the description decides.
- Typo correction (Damerau-Levenshtein, at most 2 edits) applies only to US/
  Canadian state and province names and country names, never to cities.

## Failure behavior

- Empty successful query: contributes no jobs and does not fail the campaign.
- Source error: retries, then records the source/query failure and continues.
- Invalid source payload: row-level normalization converts missing values to `None`/empty lists where the model permits; malformed values do not enter public records.
- Unknown country/location: the original location text is preserved; canonical structured fields remain unset rather than guessed.
- Database failure: the persistence stage fails the run; collection results are not silently reported as fully ingested.
- Unresolved regex enrichment: salary and recruiting term remain absent; an
  unchanged content hash is cached as `not_found`. Conditional writes do not
  overwrite a concurrently changed JD.

The campaign is `partial` when one or more source queries exhaust retries but the
database pipeline completes. A database or pipeline exception is fatal to the
current command, but committed earlier batches remain valid and the next run can
reconcile them. After deduplication, provider-structured salary wins; missing
salary and recruiting terms are normalized directly by deterministic regex.
There are no LLM requests, model retries, or deferred model batches.
A successful salary extraction is `complete`, and a definitive miss is
`not_found`. Both are skipped until the description hash changes.

## Operator scenarios

| Observed outcome | Persisted result | Supported action |
|---|---|---|
| Query returns zero rows without source errors | successful empty query | continue; the campaign can still finish `success` |
| Query logs/raises a source error | bounded retries, then a recorded source failure | inspect the source failure and rerun the campaign after the source recovers |
| One query exhausts retries | successful query results continue to persistence; run finishes `partial` | retain committed data and rerun the full catalog |
| Process stops during network collection | no database phase for the in-memory records | restart the full campaign from the catalog |
| Process stops during batch persistence | committed batches remain; active transaction rolls back | restart the full campaign; identity constraints reconcile records |
| Fresh LinkedIn detail request fails | stale stored detail is used when present; card fields otherwise remain | rerun after LinkedIn recovers; detail freshness advances only after a successful fetch |
| Enrichment provider fails | canonical jobs and completed enrichment remain | fix provider configuration and rerun/backfill the affected enrichment |
| Process lock is already held | second invocation exits without collection | inspect the active Actions run and wait for it |

## Verification surface

- `cloud/tests/sources/test_jobspy_adapter.py`: stable columns, conversion, query validation.
- `cloud/tests/sources/test_scrape_checked.py`: empty success versus logged source failure.
- `cloud/tests/sources/test_linkedin_requests.py`: country display,
  real card normalization, shared AIMD pacing, Retry-After/backoff, and circuit probes.
- `cloud/tests/planning/test_collection_catalog.py`: catalog expansion and source overrides.
- `cloud/tests/sources/test_jobspy_stage.py`: LinkedIn cache/hydration and retry isolation.
- `cloud/tests/test_campaign.py`: campaign result payload.
- `cloud/tests/storage/test_job_ingestion_repository.py`: persistence and identity behavior.
- `cloud/tests/pipeline/test_salary_enrichment.py`: signal gating, content-hash state, and
  structured/regex/model precedence.

## Safe extension procedure

When adding or upgrading a source:

1. Compare the shared source model and desired column order.
2. Update the adapter’s stable columns and row mapping.
3. Add source-specific query overrides only in the catalog/config boundary.
4. Test zero-result, partial-field, salary, URL, date, and logged-error responses.
5. Inspect source/query outcomes in the cloud workflow logs.
6. Confirm raw output, canonical output, database ingest, and API response remain separate contracts.
