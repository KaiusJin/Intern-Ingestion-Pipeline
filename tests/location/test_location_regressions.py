"""Real location strings and how they are read.

Each case comes from the SimplifyJobs listings or from LinkedIn/ATS formats.
"""

import pytest

from cloud import location as cloud_location
from workday_collector import location as workday_location


@pytest.fixture(params=[cloud_location, workday_location], ids=["cloud", "workday"])
def loc(request):
    return request.param


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        # US states named like foreign regions.
        ("Florida", (None, "FL", "US")),
        ("Montana", (None, "MT", "US")),
        ("Maryland", (None, "MD", "US")),
        ("Georgia", (None, "GA", "US")),
        # Small towns named like English districts.
        ("Greenwich, CT", ("Greenwich", "CT", "US")),
        ("Bedford, MA", ("Bedford", "MA", "US")),
        ("Lincolnshire, IL", ("Lincolnshire", "IL", "US")),
        ("Sheffield, OH", ("Sheffield", "OH", "US")),
        # State codes that are also ISO country codes (IL Israel, MN Mongolia...).
        ("Rosemont, IL", ("Rosemont", "IL", "US")),
        ("Markham, IL", ("Markham", "IL", "US")),
        ("Dayton, MN", ("Dayton", "MN", "US")),
        ("Warsaw, IN", ("Warsaw", "IN", "US")),
        ("Ardmore, PA", ("Ardmore", "PA", "US")),
        # A written state wins over a bigger same-named city elsewhere.
        ("Tarrytown, NY", ("Tarrytown", "NY", "US")),
        ("Victor, NY", ("Victor", "NY", "US")),
        ("Brisbane, CA", ("Brisbane", "CA", "US")),
        # Unknown town keeps its written state.
        ("Villanova, PA", ("Villanova", "PA", "US")),
        # Bare US city names that are also foreign places.
        ("San Jose", ("San Jose", "CA", "US")),
        ("Santa Clara", ("Santa Clara", "CA", "US")),
        ("South SF", ("South San Francisco", "CA", "US")),
        # Work-mode labels, prefixes and odd separators.
        ("Hybrid - Toronto, ON", ("Toronto", "ON", "CA")),
        ("Chicago, IL (On-site)", ("Chicago", "IL", "US")),
        ("USA - New York, NY", ("New York City", "NY", "US")),
        ("US-CA-San Jose", ("San Jose", "CA", "US")),
        ("US, CA, Santa Clara", ("Santa Clara", "CA", "US")),
        ("Kitchener-Waterloo", ("Kitchener", "ON", "CA")),
        ("Boston, MA 02110", ("Boston", "MA", "US")),
        # A metro area around one city is that city, however it is written.
        ("Greater Seattle Area", ("Seattle", "WA", "US")),
        ("Greater Seattle", ("Seattle", "WA", "US")),
        ("Greater Toronto Area", ("Toronto", "ON", "CA")),
        ("Greater Toronto", ("Toronto", "ON", "CA")),
        ("GTA", ("Toronto", "ON", "CA")),
        ("Metro Vancouver", ("Vancouver", "BC", "CA")),
        ("NYC Metro", ("New York City", "NY", "US")),
        ("DC Metro", ("Washington", "DC", "US")),
        # Areas spanning several cities keep their own name.
        ("Bay Area", ("San Francisco Bay Area", "CA", "US")),
        ("DFW", ("Dallas-Fort Worth", "TX", "US")),
        # "CA" after a Canadian city is the country.
        ("Toronto, CA", ("Toronto", "ON", "CA")),
        # ...and "DE" after a German city is Germany, not Delaware.
        ("Berlin, DE", ("Berlin", None, "DE")),
        ("London, England", ("London", None, "GB")),
    ],
)
def test_location_regressions(loc, text, expected):
    location = loc.parse_location(text)
    assert (location.city, location.region_code, location.country_code) == expected


@pytest.mark.parametrize(
    "text",
    [
        "Remote in USA",
        "Remote in Canada",
        "Remote - UK",
        "US Remote",
        "Remote - Worldwide",
    ],
)
def test_remote_has_no_country(loc, text):
    location = loc.parse_location(text)
    assert loc.is_remote_location(location)
    assert (location.city, location.region_code, location.country_code) == (
        None,
        None,
        None,
    )


@pytest.mark.parametrize("text", ["Multiple Locations", "N/A", "   "])
def test_placeholders_are_empty(loc, text):
    assert loc.parse_location(text).normalized == ""


def test_out_of_scope_places_are_still_recognized(loc):
    assert loc.parse_location("London, UK").country_code == "GB"
    assert loc.parse_location("Zürich, Switzerland").country_code == "CH"
    assert loc.parse_location("Bengaluru, Karnataka, India").country_code == "IN"
    assert loc.parse_location("South America").country_code is None


def test_known_country_only_settles_bare_names(loc):
    assert loc.parse_location("London", known_country="Canada").country_code == "CA"
    assert loc.parse_location("London").country_code == "GB"
    assert loc.parse_location("London, UK", known_country="Canada").country_code == "GB"


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("Hybrid (Remote 2 days/week), Toronto, ON", ("Toronto", "ON", "CA")),
        ("Remote - Hybrid, Seattle, WA", ("Seattle", "WA", "US")),
        ("Toronto, ON (Hybrid)", ("Toronto", "ON", "CA")),
    ],
)
def test_hybrid_is_its_place_not_remote(loc, text, expected):
    location = loc.parse_location(text)
    assert not loc.is_remote_location(location)
    assert (location.city, location.region_code, location.country_code) == expected


def test_hybrid_without_a_place_is_unknown_not_remote(loc):
    assert loc.parse_location("Hybrid remote").normalized == ""
