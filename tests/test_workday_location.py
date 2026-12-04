"""Workday location fields and work mode, as the CXS API sends them."""

from __future__ import annotations

import pytest

from workday_collector.domain.normalized_job import WorkMode
from workday_collector.location import is_remote_location
from workday_collector.providers import (
    _should_fetch_detail,
    fetch_workday,
    workday_places,
)

US = {"descriptor": "United States of America"}


def _codes(info: dict, listed: str = "") -> list[tuple[str | None, ...]]:
    return [
        (p.city, p.region_code, p.country_code) for p in workday_places(info, listed)
    ]


def test_workday_country_first_format() -> None:
    info = {"location": "US, CA, Santa Clara", "country": US}
    assert _codes(info) == [("Santa Clara", "CA", "US")]


def test_additional_locations_follow_the_primary() -> None:
    info = {
        "location": "US, CA, Santa Clara",
        "additionalLocations": ["US, NC, Durham"],
        "country": US,
    }
    assert _codes(info, "2 Locations") == [
        ("Santa Clara", "CA", "US"),
        ("Durham", "NC", "US"),
    ]


def test_listing_text_is_used_only_without_detail_locations() -> None:
    assert _codes({}, "Toronto, ON") == [("Toronto", "ON", "CA")]
    assert _codes({}, "3 Locations") == []


def test_detail_country_is_added_when_no_place_carries_it() -> None:
    info = {"location": "Headquarters", "country": {"descriptor": "Canada"}}
    assert ("Headquarters", None, None) in _codes(info)
    assert (None, None, "CA") in _codes(info)


@pytest.mark.parametrize(
    ("listed", "fetch"),
    [
        ("", True),
        ("3 Locations", True),
        ("Toronto, ON", True),
        ("US, CA, Santa Clara", True),
        ("Remote", True),
        ("Headquarters", True),  # country unknown: let the detail decide
        ("Armenia, Yerevan", False),
        ("Germany, Munich", False),
    ],
)
def test_should_fetch_detail(listed: str, fetch: bool) -> None:
    assert _should_fetch_detail(listed) is fetch


class _Board:
    provider = "workday"
    token = "acme.wd1.myworkdayjobs.com/acme/External"
    company = "Acme"


def _fetch(info: dict, listed: str = "US, CA, Santa Clara") -> list:
    posting = {
        "title": "Software Engineer Intern",
        "externalPath": "/job/x/Software-Engineer-Intern_R1",
        "locationsText": listed,
    }

    def get(url: str, params: object = None, json: object = None) -> object:
        if json is not None:
            return {"total": 1, "jobPostings": [posting]}
        return {
            "jobPostingInfo": {
                "title": "Software Engineer Intern",
                "jobReqId": "R1",
                "jobDescription": "<p>Python</p>",
                **info,
            }
        }

    return fetch_workday(_Board(), get).jobs  # type: ignore[arg-type]


def test_remote_type_becomes_work_mode() -> None:
    (job,) = _fetch({"location": "US, CA, Santa Clara", "remoteType": "Hybrid"})
    assert job.work_mode is WorkMode.HYBRID
    assert job.location.city == "Santa Clara"


def test_remote_job_outside_scope_is_kept_as_remote() -> None:
    (job,) = _fetch(
        {"location": "Germany, Munich", "remoteType": "Remote"}, listed="3 Locations"
    )
    assert job.work_mode is WorkMode.REMOTE and is_remote_location(job.location)


def test_foreign_onsite_job_is_dropped() -> None:
    assert _fetch({"location": "Germany, Munich"}, listed="3 Locations") == []


def test_no_remote_type_leaves_work_mode_unset() -> None:
    (job,) = _fetch({"location": "US, CA, Santa Clara"})
    assert job.work_mode is None
