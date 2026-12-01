# Workday Collector

Standalone Workday-only job collector designed to run as a Linux CronJob (e.g. on CSC) and store collected jobs, timing/status summaries, and logs locally.

## Project Structure

```text
.
├── config/
│   └── job_boards.json         # Workday board registry
├── workday_collector/
│   ├── __main__.py             # `python -m workday_collector` entrypoint
│   ├── run.py                  # CLI, discovery orchestration, local output
│   ├── console.py              # Timestamped stdout + local log file
│   ├── boards.py               # Board registry & URL parser
│   ├── collector.py            # Per-pod parallel workers + 429 cooldown
│   ├── providers.py            # Workday CXS API fetcher
│   ├── relevance.py            # Intern/co-op + CA/US filter
│   ├── simplify.py             # SimplifyJobs board discovery
│   ├── stapply.py              # Stapply board discovery
│   └── domain/                 # NormalizedJob, location, text normalization
└── tests/
    ├── test_run.py
    ├── test_job_boards.py
    └── test_location.py
```

## Usage

```bash
python -m workday_collector --out-dir data/workday
```

### Common options
- `--out-dir PATH`: Output directory for `jobs.jsonl.gz`, `result.json`, and `workday.log` (default: `data/workday`).
- `--boards PATH`: Path to `job_boards.json` (default: `config/job_boards.json`).
- `--no-discover`: Skip SimplifyJobs / Stapply discovery and only poll Workday boards in `--boards`.
- `--budget-seconds N`: Optional time budget in seconds (default: no timeout limit).
- `--log-file PATH`: Optional custom log file path (default: `<out-dir>/workday.log`).

## Output Files
- `jobs.jsonl.gz`: Gzipped JSONL of `NormalizedJob` records.
- `result.json`: Structured run summary (`started_at`, `finished_at`, `duration_seconds`, `collect_seconds`, `boards_total`, `boards_polled`, `boards_ok`, `boards_missing`, `boards_failed`, `boards_skipped_deadline`, `jobs_collected`, `rate_limit_cooldowns`, `pods`).
- `workday.log`: Timestamped run log with periodic progress, 429 cooldowns, and total elapsed time.

## Example CronJob (daily at 02:00)

```cron
0 2 * * * cd /path/to/intern-ingestion-pipeline && .venv/bin/python -m workday_collector --out-dir data/workday
```
