"""Expand a scoped keyword catalog into executable collection plans."""

from __future__ import annotations

import re
from typing import Any

from cloud.location import COUNTRY_NAMES

# The country each search runs in, as Indeed's country selector spells it.
COUNTRY_INDEED_NAMES = {"CA": "Canada", "US": "USA"}


def expand_collection_catalog(raw: Any) -> list[dict[str, Any]]:
    if not isinstance(raw, dict) or "keyword_groups" not in raw:
        raise ValueError("collection config must be a keyword catalog")

    defaults = raw.get("defaults", {})
    sites = raw.get("sites", ["indeed", "linkedin"])
    locations = raw.get("locations", [])
    unsupported = sorted(set(sites) - {"indeed", "linkedin"})
    if unsupported:
        raise ValueError(f"Unsupported collection sources: {', '.join(unsupported)}")
    plans: list[dict[str, Any]] = []
    for group in raw["keyword_groups"]:
        domain = group["domain"]
        for keyword in group["keywords"]:
            for location in locations:
                country_code = location["country_code"].upper()
                if country_code not in COUNTRY_INDEED_NAMES:
                    raise ValueError(f"unsupported catalog country: {country_code}")
                plans.append(
                    {
                        "name": f"{country_code.lower()}-{_slug(domain)}-{_slug(keyword)}",
                        "country_code": country_code,
                        "sites": sites,
                        "query": {
                            "search_term": keyword,
                            # Both boards search a whole country by its name.
                            "location": COUNTRY_NAMES[country_code],
                            "country_indeed": COUNTRY_INDEED_NAMES[country_code],
                            "distance": defaults.get("distance", 100),
                            "description_format": "markdown",
                            "linkedin_fetch_description": defaults.get(
                                "linkedin_fetch_description", True
                            ),
                            "verbose": defaults.get("verbose", 1),
                        },
                        # Per source: Indeed has no practical rate limit and pages
                        # with a cursor, so it is read to the end in one call.
                        "page_size_by_source": dict(defaults["page_size_by_source"]),
                        "max_results_by_source": dict(defaults["max_results_by_source"]),
                    }
                )
    return plans


def _slug(value: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", value.casefold()).strip("-")
