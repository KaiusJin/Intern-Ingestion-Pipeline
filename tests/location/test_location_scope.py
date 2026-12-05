"""Structured board fields and postings that list several places."""

import pytest

from cloud import location as cloud_location
from cloud.location import text as cloud_location_text
from workday_collector import location as workday_location
from workday_collector.location import text as workday_location_text


@pytest.fixture(
    params=[
        (cloud_location, cloud_location_text),
        (workday_location, workday_location_text),
    ],
    ids=["cloud", "workday"],
)
def loc_pair(request):
    return request.param


def test_structured_fields_are_trusted(loc_pair):
    loc, _ = loc_pair
    location = loc.resolve_location(city="Toronto", region="ON", country="CA")
    assert (location.city, location.region_code, location.country_code) == (
        "Toronto",
        "ON",
        "CA",
    )


def test_structured_region_name_and_country_name(loc_pair):
    loc, _ = loc_pair
    location = loc.resolve_location(city="Toronto", region="Ontario", country="Canada")
    assert (location.region_code, location.country_code) == ("ON", "CA")


def test_structured_country_fills_in_from_text(loc_pair):
    loc, _ = loc_pair
    location = loc.resolve_location(country="United Kingdom", text="London")
    assert (location.city, location.country_code) == ("London", "GB")


def test_structured_two_letter_country_is_a_country(loc_pair):
    loc, _ = loc_pair
    # In a country field "IL" is Israel; in free text it would be Illinois.
    assert loc.resolve_location(country="IL").country_code == "IL"


def test_structured_unknown_city_keeps_the_fields(loc_pair):
    loc, _ = loc_pair
    location = loc.resolve_location(city="Smallville", region="KS", country="US")
    assert (location.city, location.region_code, location.country_code) == (
        "Smallville",
        "KS",
        "US",
    )


def test_structured_remote_city(loc_pair):
    loc, _ = loc_pair
    assert loc.is_remote_location(loc.resolve_location(city="Remote", country="US"))


def test_structured_without_country_parses_the_parts(loc_pair):
    loc, _ = loc_pair
    location = loc.resolve_location(
        city="Austin", region=None, country=None, text="Austin, TX"
    )
    assert (location.region_code, location.country_code) == ("TX", "US")


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        (
            "New York, NY; Toronto, Ontario, Canada",
            ["New York, NY", "Toronto, Ontario, Canada"],
        ),
        ("Toronto / Remote", ["Toronto", "Remote"]),
        (
            "Hybrid (Remote 2 days/week), Toronto",
            ["Hybrid (Remote 2 days/week), Toronto"],
        ),
        ("New York or San Francisco", ["New York", "San Francisco"]),
        (
            "St. John's, Newfoundland and Labrador",
            ["St. John's, Newfoundland and Labrador"],
        ),
        ("Multiple Locations", []),
    ],
)
def test_split_places(loc_pair, text, expected):
    _, text_mod = loc_pair
    assert text_mod.split_places(text) == expected


@pytest.mark.parametrize(
    ("texts", "expected"),
    [
        (["Palo Alto, CA"], ("US", "CA")),
        (["London, UK; Toronto, ON"], ("CA", "ON")),
        (["London, UK", "Remote in USA"], (None, None)),
        (["Seattle, San Francisco, New York City"], ("US", "WA")),
    ],
)
def test_primary_location_is_first_in_scope(loc_pair, texts, expected):
    loc, _ = loc_pair
    location = loc.primary_location(loc.parse_places(texts))
    assert location is not None
    assert (location.country_code, location.region_code) == expected


def test_out_of_scope_posting_has_no_primary_location(loc_pair):
    loc, _ = loc_pair
    assert loc.primary_location(loc.parse_places(["London, UK", "Bangalore, India"])) is None


def test_remote_is_always_in_scope(loc_pair):
    loc, _ = loc_pair
    assert loc.in_scope(loc.remote_location())
    assert loc.in_scope(loc.parse_places(["Remote - UK"])[0])
