"""A board's own work-mode field, read as a ``WorkMode``."""

import pytest

from workday_collector.domain.normalized_job import WorkMode
from workday_collector.work_mode import source_work_mode


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("remote", WorkMode.REMOTE),
        ("OnSite", WorkMode.ONSITE),
        ("on-site", WorkMode.ONSITE),
        ("Hybrid", WorkMode.HYBRID),
        # Workday remoteType values.
        ("Remote", WorkMode.REMOTE),
        ("On-site", WorkMode.ONSITE),
        ("Flexible", None),
        ("unspecified", None),
        ("onsite_or_remote", None),
        (None, None),
    ],
)
def test_source_work_mode(value: object, expected: WorkMode | None) -> None:
    assert source_work_mode(value) is expected
