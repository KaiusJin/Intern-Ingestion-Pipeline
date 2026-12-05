"""End-to-end test: plan -> shards (seen-ID skip) -> merge -> gap_fill -> publish."""

from __future__ import annotations

import asyncio
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path

from cloud import parallel
from cloud.location import parse_location
from cloud.pipeline.ingest import run_ingestion_pipeline
from cloud.sources.job_boards.boards import Board
from cloud.sources.job_boards.providers import Scope, fetch_greenhouse
from cloud.sources.job_boards.simplify import SimplifyListing
from cloud.tests.integration.test_ingestion_integration import FakePostgresPool
from ingestion_domain.normalized_job import (
    NormalizedJob,
    Salary,
    WorkMode,
    build_source_fingerprint,
)


def test_full_artifact_pipeline_e2e(tmp_path: Path) -> None:
    """Exercise plan -> shard collection -> merge -> gap_fill -> DB ingestion end-to-end."""
    root = tmp_path / "artifacts"
    plan_dir = root / "plan"
    discover_dir = root / "discover"
    boards_dir = root / "boards"
    indeed_dir = root / "indeed"
    li_dir = root / "linkedin-0"
    li_retry_dir = root / "linkedin-details"
    workday_dir = root / "workday"
    merged_dir = tmp_path / "merged"
    gapfill_dir = tmp_path / "gapfill"
    publish_root = tmp_path / "publish"

    # 1. Plan artifact with known Greenhouse ID ("gh-old") skipped without detail fetch.
    parallel.write_json(
        plan_dir / "plan.json",
        {
            "created_at": "2026-10-02T00:00:00Z",
            "linkedin": [{"shard": "0", "queries": []}],
            "seen_greenhouse": ["gh-old"],
            "seen_linkedin": [],
        },
    )

    # 2. Discover artifact with 2 SimplifyJobs listings:
    #    - One already covered by Greenhouse/LinkedIn ("Acme Corp" SWE Intern)
    #    - One uncovered ("Beta Labs" ML Intern) that gap_fill must supply
    covered_url = "https://boards.greenhouse.io/acme/jobs/gh-new"
    uncovered_url = "https://careers.betalabs.test/jobs/ml-intern"
    listings = [
        SimplifyListing(
            list_name="summer2026",
            listing_id="simp-1",
            title="Software Engineer Intern",
            company="Acme Corp",
            url=covered_url,
            location=parse_location("Toronto, ON, Canada"),
            kind="internship",
            category="Software Engineering",
            date_posted=1790899200,
        ),
        SimplifyListing(
            list_name="summer2026",
            listing_id="simp-2",
            title="Machine Learning Intern - Summer 2027",
            company="Beta Labs",
            url=uncovered_url,
            location=parse_location("Waterloo, ON, Canada"),
            kind="internship",
            category="Data Science, AI & Machine Learning",
            date_posted=1790899200,
        ),
    ]
    parallel.write_json(discover_dir / "discover.json", {"seconds": 1, "stats": {}})
    parallel.write_jobs(discover_dir / "stapply.jsonl.gz", [])
    parallel.write_json(
        discover_dir / "simplify.json",
        [parallel._listing_to_dict(item) for item in listings],
    )

    # 3. Boards shard: run real fetch_greenhouse with seen_greenhouse_ids={"gh-old"}.
    requested_urls: list[str] = []

    def fake_get(url: str):
        requested_urls.append(url)
        if url.endswith("/jobs"):
            return {
                "jobs": [
                    {
                        "id": "gh-old",
                        "title": "Software Engineer Intern",
                        "absolute_url": "https://boards.greenhouse.io/acme/jobs/gh-old",
                        "location": {"name": "Toronto, ON, Canada"},
                        "company_name": "Acme Corp",
                    },
                    {
                        "id": "gh-new",
                        "title": "Software Engineer Intern",
                        "absolute_url": covered_url,
                        "location": {"name": "Toronto, ON, Canada"},
                        "company_name": "Acme Corp",
                        "first_published": "2026-10-01T12:00:00Z",
                    },
                ]
            }
        assert url.endswith("/gh-new"), f"Must not fetch detail for seen job: {url}"
        return {
            "content": "<p>Summer 2027 Python backend internship at Acme Corp.</p>",
            "company_name": "Acme Corp",
        }

    gh_result = fetch_greenhouse(
        Board(provider="greenhouse", token="acme", company="Acme Corp"),
        fake_get,
        Scope(seen_greenhouse_ids=frozenset({"gh-old"})),
    )
    assert len(gh_result.jobs) == 1
    assert not any(u.endswith("/gh-old") for u in requested_urls)
    parallel.write_jobs(boards_dir / "jobs.jsonl.gz", gh_result.jobs)
    parallel.write_json(
        boards_dir / "result.json",
        {"name": "boards", "kind": "boards", "jobs": len(gh_result.jobs), "seconds": 1},
    )

    # 4. LinkedIn shard (missing JD) + linkedin-details retry (same fingerprint, now with JD),
    #    pointing at the same Acme role so it merges with Greenhouse in publish.
    li_url = "https://www.linkedin.com/jobs/view/999"
    li_fp = build_source_fingerprint("linkedin", "li-999", li_url)
    li_no_jd = NormalizedJob(
        source_fingerprint=li_fp,
        source="linkedin",
        source_job_id="li-999",
        source_url=li_url,
        direct_url=covered_url,
        title="Software Engineer Intern",
        company_name="Acme Corp",
        location=parse_location("Remote"),
        date_posted=date(2026, 10, 1),
        work_mode=WorkMode.HYBRID,
        description=None,
    )
    li_with_jd = li_no_jd.model_copy(
        update={"description": "Summer 2027 Python & React software internship. Pay $40-$50/hour."}
    )
    parallel.write_jobs(li_dir / "jobs.jsonl.gz", [li_no_jd])
    parallel.write_json(
        li_dir / "result.json", {"name": "linkedin-0", "kind": "linkedin", "jobs": 1, "seconds": 1}
    )
    parallel.write_jobs(li_retry_dir / "jobs.jsonl.gz", [li_with_jd])
    parallel.write_json(
        li_retry_dir / "result.json",
        {"name": "linkedin-details", "kind": "linkedin-details", "jobs": 1, "seconds": 1},
    )

    # Indeed + Workday shards (empty or 1 distinct job)
    indeed_job = NormalizedJob(
        source_fingerprint=build_source_fingerprint(
            "indeed", "in-55", "https://indeed.example/55"
        ),
        source="indeed",
        source_job_id="in-55",
        source_url="https://indeed.example/55",
        direct_url="https://careers.gamma.test/55",
        title="Cloud DevOps Intern",
        company_name="Gamma Cloud",
        location=parse_location("Seattle, WA, US"),
        date_posted=date(2026, 10, 1),
        description="Work with Kubernetes, Terraform and AWS.",
        salary=Salary(
            interval="hourly", minimum=45.0, maximum=55.0, currency="USD", source="direct_data"
        ),
    )
    parallel.write_jobs(indeed_dir / "jobs.jsonl.gz", [indeed_job])
    parallel.write_json(
        indeed_dir / "result.json", {"name": "indeed", "kind": "indeed", "jobs": 1, "seconds": 1}
    )
    parallel.write_jobs(workday_dir / "jobs.jsonl.gz", [])
    parallel.write_json(
        workday_dir / "result.json",
        {"name": parallel.WORKDAY_SHARD, "kind": "workday", "jobs": 0, "seconds": 1},
    )

    # 5. Merge stage: deduplicates li-999 across linkedin-0 + linkedin-details keeping the JD.
    merge_summary = parallel.merge(root, merged_dir)
    assert merge_summary["hard_failures"] == []
    merged_jobs = parallel.read_jobs(merged_dir / "merged.jsonl.gz")
    assert len(merged_jobs) == 3  # gh-new + li-999 (deduped) + in-55
    li_merged = next(j for j in merged_jobs if j.source == "linkedin")
    assert li_merged.description is not None

    # 6. Gap-fill stage (without network detail fetch): adds only uncovered Beta Labs listing.
    from cloud.sources.job_boards.simplify import gap_fill_jobs

    fill_jobs = gap_fill_jobs(listings, merged_jobs)
    assert [j.company_name for j in fill_jobs] == ["Beta Labs"]
    parallel.write_jobs(gapfill_dir / "gapfill.jsonl.gz", fill_jobs)
    parallel.write_json(gapfill_dir / "gapfill.json", {"monitor": {}, "stats": {}, "seconds": 1})

    # 7. Publish stage: assemble inputs + ingest into FakePostgresPool.
    for src, dst in [(merged_dir, publish_root / "merge"), (gapfill_dir, publish_root / "gapfill")]:
        dst.mkdir(parents=True, exist_ok=True)
        for f in src.iterdir():
            (dst / f.name).write_bytes(f.read_bytes())

    inputs = parallel.assemble_publish_inputs(publish_root)
    assert len(inputs.jobs) == 4  # gh-new, li-999, in-55, simp-2

    db = FakePostgresPool()
    report = asyncio.run(
        run_ingestion_pipeline(
            pool=db,
            run_id=1,
            jobs=inputs.jobs,
            scraped_at=datetime(2026, 10, 2, tzinfo=UTC),
            batch_size=50,
        )
    )

    # gh-new + li-999 merge into 1 canonical Acme job; Gamma Cloud + Beta Labs create 2 more.
    assert dict(+report.outcomes) == {"created": 3, "merged": 1}
    assert len(db.jobs) == 3
    assert len(db.job_sources) == 4

    by_company = {row["company_name"]: row for row in db.jobs.values()}
    acme = by_company["Acme Corp"]
    assert acme["source_count"] == 2
    assert (acme["city"], acme["region_code"], acme["country_code"]) == ("Toronto", "ON", "CA")
    assert acme["work_mode"] == "hybrid"
    assert acme["job_category"] == "software_engineering"
    assert (acme["recruiting_season"], acme["recruiting_year"]) == ("summer", 2027)
    assert (acme["salary_min"], acme["salary_max"]) == (Decimal("40.00"), Decimal("50.00"))

    gamma = by_company["Gamma Cloud"]
    assert gamma["job_category"] == "cloud_devops"
    assert (gamma["salary_min"], gamma["salary_max"]) == (Decimal("45.00"), Decimal("55.00"))

    beta = by_company["Beta Labs"]
    assert beta["job_category"] == "data_ai"
    assert (beta["recruiting_season"], beta["recruiting_year"]) == ("summer", 2027)
