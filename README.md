# Intern Ingestion Pipeline

US/Canada CS internship collectors that feed the WeCanFindIntern job feed:

- **`workday_collector/`**: Workday, run once a day by cron on the CSC server
  (Workday throttles GitHub-hosted runners). Described below.
- **`cloud/`**: Indeed, LinkedIn, Greenhouse, Lever, Ashby, Stapply and SimplifyJobs,
  run by GitHub Actions (`.github/workflows/cloud-jobs.yml`). It downloads the
  Workday packages from CSC, merges every source, persists to Supabase and publishes
  the R2 feed and ops page. See [cloud/README.md](cloud/README.md).
- **`ingestion_domain/`**: the job contracts `cloud/` shares with the WeCanFindIntern
  app (`NormalizedJob`, `Location`, canonical jobs, classification, salary, recruiting
  term, feed format). It is a copy of the app's `wecanfindintern.domain` modules:
  change both when the feed or the Supabase schema changes.

More: [docs/job-ingestion.md](docs/job-ingestion.md),
[docs/JOBSPY_INTEGRATION.md](docs/JOBSPY_INTEGRATION.md),
open issues in [docs/FINDING.md](docs/FINDING.md).

## GitHub Actions

| Workflow | When | What |
|---|---|---|
| `cloud-jobs.yml` (Public job feed) | 08:17 and 20:17 UTC, manual | Every non-Workday source, Workday package fetch, merge, publish, `workday-ack` |
| `ops-dashboard.yml` | push to `master` touching the dashboard | Uploads `ops/index.html` to R2 |
| `tests.yml` | push to `master`, pull requests | `ruff check .` and `pytest` |

Repository secrets: `SUPABASE_DATABASE_URL`, `R2_ACCESS_KEY_ID`, `R2_SECRET_ACCESS_KEY`,
`CSC_SSH_HOST`, `CSC_SSH_USER`, `CSC_SSH_KEY`, `CSC_KNOWN_HOSTS`. Repository variables:
`R2_ENDPOINT_URL`, `R2_BUCKET`. Optional environment override: `CSC_WORKDAY_DIR`
(default `~/intern-ingestion-pipeline/data/workday`).

Hand-off from CSC: `fetch-workday` downloads every `packages/<run_id>.jobs.jsonl.gz`
listed in `packages/index.jsonl` with a `run_id` newer than
`data/workday/published_run_id.txt`; `workday-ack` writes that file only after
`publish` succeeded.

```bash
python -m pip install -e ".[cloud]" pytest ruff
ruff check .
python -m pytest -q
```

# Workday Collector

Workday CS internship / co-op collector, run once a day by cron on the CSC server.

The first run fetches every in-scope posting and keeps that package as the **baseline**.
Every later run still lists every board, but requests the detail page only for
postings whose Workday job ID it has not seen, and ships **only those new jobs**.

## Project Structure

```text
.
├── config/
│   └── job_boards.json         # Workday board registry (not in git)
├── workday_collector/
│   ├── __main__.py             # `python -m workday_collector` entrypoint
│   ├── run.py                  # CLI, stages, full/incremental packages, run summary
│   ├── collector.py            # Per-pod workers, HttpClient (pacing, retries, metrics)
│   ├── throttle.py             # Global limiter, pod breaker, 429 / Cloudflare give-up rules
│   ├── seen.py                 # Job IDs already shipped + catalog of shipped jobs
│   ├── raw.py                  # Raw Workday JSON of every shipped job
│   ├── ops.py                  # HTTP metrics, CPU/memory/network, network identity
│   ├── history.py              # Run history, 6-month retention, cross-run backoff
│   ├── console.py              # Timestamped stdout + local log file (append only)
│   ├── boards.py               # Board registry & URL parser
│   ├── providers.py            # Workday CXS API fetcher
│   ├── relevance.py            # CS intern/co-op title + CA/US location filter
│   ├── simplify.py             # SimplifyJobs board discovery and gap fill
│   ├── stapply.py              # Stapply board discovery
│   └── domain/                 # NormalizedJob, location, text normalization
├── cloud/                      # GitHub Actions collector (see cloud/README.md)
├── ingestion_domain/           # Contracts shared with the WeCanFindIntern app
└── tests/
```

## Usage

```bash
python -m workday_collector --out-dir data/workday          # incremental (full on first run)
python -m workday_collector --out-dir data/workday --full   # new baseline: ship everything
```

| Option | Default | Meaning |
|---|---|---|
| `--out-dir` | `data/workday` | Output root |
| `--log-file` | `<out-dir>/logs/<run_id>.log` | Opened in append mode, never truncated |
| `--full` | off | Fetch and ship every in-scope posting and write a new baseline |
| `--deadline-minutes` | `600` | Stop polling after this; remaining boards are skipped (`deadline`) |
| `--retention-days` | `183` | Delete `logs/`, `history/`, `packages/`, `raw/` files older than this |
| `--ignore-backoff` | off | Run even if earlier throttled runs set a backoff window |

`WORKDAY_COLLECTOR_USER_AGENT` overrides the User-Agent.

## Incremental collection

- A posting's identity is its Workday requisition ID (path suffix such as `_JR2027176`,
  else the listing's `bulletFields`, else the path), per board.
- Only CS internship/co-op titles (`relevance.title_kind`) whose listed location may be
  CA/US are candidates. Known candidates are skipped without a detail request; new ones
  are fetched, and recorded in `state/seen.json.gz` whether in scope or not.
- A posting is recorded in the store only once the board's result is in this run's
  package. A detail request that fails (5xx, timeout, invalid JSON) is counted in
  `postings.details_failed` and the posting stays unseen, so the next run tries it again;
  the rest of the board still ships.
- SimplifyJobs Workday listings are compared with every job shipped so far
  (`state/catalog.jsonl.gz`); each uncovered listing is shipped once. If its Workday JD
  could not be fetched (throttled, aborted, server error), it ships without a JD and is
  tried again next run (`simplify_gap_fill.retry_next_run`); downstream keeps the record
  with the description.
- Boards skipped this run (deadline, 429, Cloudflare) are simply polled next run: their
  new postings are not in the store yet.
- Write order is package → `packages/index.jsonl` line → store. A crash before the index
  line leaves the postings unseen, so the next run ships them again rather than losing
  them (an unindexed package file is ignored downstream). Entries unseen for 6 months are
  forgotten.

## Rate limiting and give-up rules

Cloudflare throttles Workday pods differently (wd12 and wd3 saw 15 % and 74 % 429s in
the same run), so each pod paces itself; a fixed total ceiling caps the process.

1. **Per-pod rate**: 16 pods run at once, each starting at 4 req/s. Every 429 or
   Cloudflare challenge halves that pod's rate (floor 0.05 req/s); every success adds
   0.2 req/s back. Other pods are not slowed. All pods together stay under 64 req/s.
   These values are constants in `throttle.py` / `collector.py`, not CLI options.
2. **Plain 429**: the request is retried up to **10 times** (Retry-After wins, else
   15/30/60/90/120/180/240/300/300/300 s with jitter). Still throttled after that: the
   pod pauses 15 min and the board is retried once at the end of the pod's queue; the
   second time, the pod's remaining boards are skipped. A `Retry-After` over 10 min
   skips the pod at once.
3. **Cloudflare challenge / block** (`cf-mitigated: challenge`, "Just a moment", error
   1015/1020): retried after 5/10/15/20/30 s. A board with **20** challenges is skipped
   (`skipped_cloudflare`).
4. **Pod skip**: **20** 429s / challenges **in a row** on one pod, with no success in
   between, skip that pod's remaining boards for this run (`skipped_cloudflare` or
   `skipped_rate_limited`). Other pods carry on.
5. **Across runs**: a run with ≥25 % of its boards skipped for 429s or challenges, counts as throttled out (`state/backoff.json`). Throttled runs in a row:
   1st → the next run's pods start at 1/2 rate; 2nd → 1/4 rate and `needs_attention: true`;
   3rd and later → 1/8 rate (0.125 req/s per pod) and the next daily run is skipped (24 h from
   the end of the run, never longer), so the collector still runs at least every other
   day. A run that is not throttled out resets everything. `needs_attention` is in
   `result.json`, `history/runs.jsonl` and logged as `NEEDS ATTENTION` (ERROR).

## Output Files

| Path | Content | Kept |
|---|---|---|
| `result.json` | Latest finished run's summary (schema below) | overwritten |
| `packages/<run_id>.jobs.jsonl.gz` | Every run's package: all jobs (full) or new jobs only (incremental) | 6 months |
| `packages/index.jsonl` | One line per package: run_id, mode, status, times, file, jobs, `sha256`, `bytes`, `raw_file`. **Downstream reads this, not the directory.** | lines 6 months |
| `baseline/<run_id>.full.jobs.jsonl.gz` | Every full package; `legacy-*` = a top-level `jobs.jsonl.gz` found on a run without a seen store | forever |
| `raw/<run_id>.jobs.jsonl.gz` | Unprocessed Workday JSON (listing row + detail payload) of every shipped job, keyed by `source_fingerprint` | 6 months |
| `logs/<run_id>.log` | Progress every minute; HTTP / resources / hosts every 5 min; `RUN SUMMARY` | 6 months |
| `history/runs.jsonl` | One line per run, including `crashed` and `skipped_backoff` runs (with `error`, `git_commit`) | lines 6 months |
| `history/<run_id>.result.json`, `history/<run_id>.boards.jsonl.gz` | Full result (for a crash: error, traceback, stages reached); one record per board (pod, status, seconds, requests, candidates, new, known, details failed + first errors, error) | 6 months |
| `history/<run_id>.http_events.jsonl.gz` | Every abnormal HTTP response or network error: pod, method, URL, attempt, status, kind, error, latency, response headers (`cf-ray`, `cf-mitigated`, `retry-after`, `server`, …), body excerpt, action taken (`retry` / `defer_board_pause_pod` / `abandon_pod` / `abort_run` / `fail_request`), wait, global rate, pod state | 6 months |
| `state/` | `seen.json.gz`, `catalog.jsonl.gz`, `backoff.json` | rewritten |
| `published_run_id.txt` | Newest package `run_id` the GitHub Actions publish has ingested (written by `workday-ack`, never by the collector) | rewritten |

`result.json` (`schema_version: 2`): `run_id`, `status` (`ok`; `partial` = some boards
skipped, run stopped by the deadline, or ≥10 % of boards failed; `aborted` = Cloudflare
abort; `failed` = no board answered; the CLI exits 2 on `aborted` / `failed`),
`mode` (`full` / `incremental`), `abort` (`{reason, detail}` or null), `started_at`,
`finished_at`, `duration_seconds`, `stages` (seconds per stage), `code` (`git_commit`,
`git_dirty`, `source_sha256`), `package` (`file`, `sha256`, `bytes`, `baseline_file`,
`jobs`, `raw`), `http_events` (file, records), `jobs` (`package`, `workday_new`, `simplify_gap_fill_new`),
`boards` (`registry`, `new`, `total`, `ok`, `missing`, `failed`, `skipped` by reason,
`deferred_429`), `postings` (`listed`, `cs_candidates`, `known_skipped`, `details_fetched`,
`details_failed`),
`http` (requests, status counts, `rate_limited`, `cloudflare_challenges`, timeouts,
connection errors, retries, latency avg/p50/p90/p95/p99/max, bytes in/out, rps),
`pods` (per pod: boards done/total/ok/missing/failed/skipped/deferred, new jobs, known,
details, duration, state, breaker trips, and its `http` block with in-flight, rps and
latency), `network` (hostname, local IP, proxy, per pod remote IPs and Cloudflare colos),
`resources`, `pacing`, `backoff`, `slowest_boards`, `failed_boards` (`[{board, error}]`),
`missing_boards`, `discovery` (incl. `registry_sha256`), `simplify_gap_fill`, `seen_store`,
`history`. A run skipped by backoff or one that crashed writes only `history/` and the log
(`status: skipped_backoff` / `crashed`); `result.json` keeps the last finished run.

## Run CronJob (once a day, 00:00 server time)

```cron
0 0 * * * /usr/bin/flock -n /path/data/workday/workday.lock /bin/bash -lc 'cd /path/intern-ingestion-pipeline && .venv/bin/python -m workday_collector --out-dir data/workday >/dev/null 2>> data/workday/logs/cron-stderr.log'
```
