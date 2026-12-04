# Cloud collector

A batch pipeline that GitHub Actions runs on a schedule as a set of parallel
jobs (`cloud/parallel.py`, `.github/workflows/cloud-jobs.yml`). `python -m cloud.run`
still runs the whole campaign in one process (local/manual runs).
It publishes the job feed the WeCanFindIntern desktop app downloads; the app never
imports this code. The domain contracts it shares with the app (`NormalizedJob`,
`Location`, canonical jobs, classification, salary, the feed format) are a copy in
`ingestion_domain/`. Workday is collected separately by `workday_collector/` on CSC;
this pipeline downloads its packages (`fetch-workday`).

```text
cloud/
├── run.py              Entry point: campaign (or --from-artifacts) → maintenance → publish → ops report
├── parallel.py         Entry point: plan / discover / collect shards for the parallel workflow
├── discover_boards.py  Entry point: refresh config/job_boards.json
├── campaign.py         Orchestrates planning, both source stages and the pipeline
├── console.py          Timestamped stdout logging
├── config/             collection_plans.json, job_boards.json
├── location/           Location parsing, US/Canada/Remote scope, display (pycountry + GeoNames)
├── planning/           Plan expansion, sweep cadence
├── sources/
│   ├── jobspy/         Indeed + LinkedIn (derived from JobSpy, MIT) and stage.py
│   └── job_boards/     Greenhouse / Lever / Ashby, SimplifyJobs, Stapply, and stage.py
├── pipeline/           Persist + dedupe, then salary and recruiting-term enrichment
├── storage/            PostgreSQL repositories, checkpoint, lock and retention cleanup
├── publish/            Versioned R2 feed
├── ops/                Run report, DB stats, source monitor, dashboard
└── tests/              Mirrors the stage directories
```

Dependencies point one way:

```text
run      → campaign, storage, publish, ops
campaign → planning, sources, pipeline, storage, ops.monitor
sources  → location, storage.collection_cache, ingestion_domain
planning, storage → location
location → ingestion_domain (the Location model only)
pipeline → storage
Only run imports campaign; nothing imports run.
```

Each source package owns a `stage.py` that turns its upstream into
`NormalizedJob` records; `campaign.py` only sequences stages. Add a new source
as `sources/<name>/` with its own `stage.py` and tests under `tests/sources/`.

Third-party code and data are listed in [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md).

## Parallel workflow

```text
plan ─┬─ indeed ──────────────────────────────────────┐
      └─ linkedin × term × country ── linkedin-details ┤
discover ─── boards (GH/Lever/Ashby) ─────────────────┼─ merge ─ simplify-gap-fill ─ publish ─ workday-ack
workday (CSC package fetch) ──────────────────────────┘
```

| Job | Command | Database / secrets |
|---|---|---|
| `plan` | `python -m cloud.parallel plan work/plan` | Read-only `DATABASE_URL` for the sweep window and the LinkedIn IDs seen in the last 24 h (`linkedin_seen_window_seconds`) |
| `discover` | `python -m cloud.parallel discover work/discover` | None. Registry + SimplifyJobs + Stapply → `boards.json`, `stapply.jsonl.gz`, `simplify.json` |
| `indeed` | `collect indeed --plan … --out out` | None |
| `linkedin` × term × country | `collect linkedin <country>-<term-slug> --plan … --out out` | None. One search term in one country (e.g. `us-software-engineer-intern`), up to `max_results_by_source.linkedin` (60) cards in pages of 10. Only an empty page ends the query; a failed page is retried at the same offset, and every page logs requested/returned/new counts. Cards whose ID was seen in the last 24 h are **discarded** (by ID only; content changes are ignored). Then JDs for the remaining cards |
| `linkedin-details` | `collect linkedin-details --plan … --inputs … --out out` | None. After all LinkedIn shards: retries the JD of every LinkedIn job a shard returned without one. Same waits; budget `linkedin_details_budget_seconds`. If this step is missing, the jobs are still published (soft failure) |
| `boards` | `collect boards --plan … --discover … --out out` | None. Budget `ats.boards_budget_seconds` |
| `workday` (`csc-fetch`) | `python -m cloud.parallel fetch-workday out` | `CSC_SSH_*` only (no DB/R2 secrets). Reads `packages/index.jsonl` on CSC and downloads every package whose `run_id` is newer than `published_run_id.txt`, checks its `sha256`, and keeps the record with the longer JD per fingerprint. Reports the CSC run's board / HTTP counters, `needs_attention` and the age of the last finished run |
| `merge` | `python -m cloud.parallel merge artifacts merged` | None. Runs even when collectors failed: best record per fingerprint, missing shards listed (hard), soft failures kept |
| `simplify-gap-fill` | `python -m cloud.parallel gap-fill merged gapfill` | None. SimplifyJobs coverage, gap-fill jobs and their JDs (`ats.simplify_detail_budget_seconds`) |
| `publish` | `python -m cloud.run --from-artifacts artifacts` | `DATABASE_URL`, R2. Dedupe + persist → 4-month archive → R2 feed → ops report. Runs even if `simplify-gap-fill` failed (coverage is then measured locally, soft failure) |
| `workday-ack` | `python -m cloud.parallel ack-workday artifacts` | `CSC_SSH_*`. Only after `publish` succeeded: writes the newest published `run_id` to `published_run_id.txt` on CSC. If publish failed, the next run fetches the same packages again |

- Every collector shard writes `jobs.jsonl.gz` + `result.json` (stats, failures, seconds) as an artifact.
- `merge` keeps the best record per fingerprint, so a JD found by `linkedin-details` replaces the shard's copy without one. The ops report lists every shard, plus `merge` and `simplify-gap-fill`.
- `publish` ingests 250 records per transaction with batch source/candidate lookups and multi-row writes. Records within a batch still deduplicate against earlier records in that batch. Each committed batch logs progress, outcome counts and elapsed time.
- No failed collector blocks anything downstream. `merge` and `publish` run with `always()`. Only a failed `plan` (no `plan.json`) or a failed `merge` stops the run from publishing.
- A shard that failed, timed out or was cancelled leaves no artifact. It is reported as a failure, the run is `partial`, and everything else is published.
- Retention does not depend on what a run saw: jobs move to `jobs_archive` four months after they were first written (`cloud/storage/maintenance.py`).
- Because each runner has its own egress IP, LinkedIn rate limits apply per shard instead of to the whole campaign.
- Workday throttles GitHub-hosted runner IPs almost completely, so Workday (and the
  SimplifyJobs Workday gap fill) runs only on CSC (`workday_collector`, see the
  repository README). CSC ships each posting once, so a package that is never
  published is lost: that is why the marker moves only in `workday-ack`.

