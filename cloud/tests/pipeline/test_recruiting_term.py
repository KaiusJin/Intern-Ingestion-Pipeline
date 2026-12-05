from ingestion_domain.recruiting_term import extract_recruiting_term_regex


def term(value: str) -> tuple[str, int] | None:
    result = extract_recruiting_term_regex(value, None)
    return (result.season, result.year) if result else None


def test_normalizes_common_recruiting_term_expressions() -> None:
    assert term("Software Intern - Winter 2027") == ("winter", 2027)
    assert term("2027 Spring Term Data Co-op") == ("spring", 2027)
    assert term("Summer Internship Program '27") == ("summer", 2027)
    assert term("Autumn 2028 ML Placement") == ("fall", 2028)
    assert term("Backend Intern WI27") == ("winter", 2027)
    assert term("AI Intern 2027SU") == ("summer", 2027)
    assert term("Security Co-op F27") == ("fall", 2027)


def test_title_takes_precedence_over_description() -> None:
    result = extract_recruiting_term_regex(
        "Software Developer - Summer 2027",
        "Our Winter 2026 program has already closed.",
    )
    assert result is not None
    assert (result.season, result.year) == ("summer", 2027)


def test_does_not_force_ambiguous_or_missing_term() -> None:
    assert term("Internship Spring/Summer 2027") is None
    assert term("Fall 2026 or Winter 2027 Internship") is None
    assert term("Generic Software Intern") is None


def test_month_ranges_normalize_to_their_starting_work_term():
    cases = {
        "May to August 2027": ("summer", 2027),
        "January through April 2027": ("winter", 2027),
        "September–December 2027": ("fall", 2027),
        "January–August 2027": ("winter", 2027),
        "January 4 to April 23, 2027": ("winter", 2027),
        "September 2027–April 2028": ("fall", 2027),
    }
    for text, expected in cases.items():
        assert term(text) == expected


def test_month_only_start_dates_are_extracted():

    for text, expected in [
        ("Start Date:\nMay 2027", ("summer", 2027)),
        ("This position is starting January, 2027.", ("winter", 2027)),
        ("Job Assignment: May 2027 to August 2027", ("summer", 2027)),
    ]:
        result = extract_recruiting_term_regex("Engineering Intern", text)
        assert (result.season, result.year) == expected


def test_dates_for_deadlines_and_graduation_do_not_become_work_terms():
    for text in [
        "Application deadline: May 2027",
        "Expected graduation: January through April 2027",
        "Date: September 21, 2026",
        "The company was founded in January 2027.",
    ]:
        assert extract_recruiting_term_regex("Engineering Intern", text) is None


def test_multi_term_periods_and_durations_keep_the_start_term():
    for title, description, expected in [
        ("Engineering Intern", "Program Dates: January–August 2027", ("winter", 2027)),
        ("Intern", "Starting January 2027 for 8 months", ("winter", 2027)),
        ("June 2027, 12 weeks", None, ("summer", 2027)),
    ]:
        result = extract_recruiting_term_regex(title, description)
        assert (result.season, result.year) == expected


def test_abbreviated_full_dates_and_priority_over_title():
    result = extract_recruiting_term_regex(
        "Summer 2027 Intern", "Internship period: Jan 4 – Apr 23, 2027"
    )
    assert (result.season, result.year) == ("winter", 2027)


def test_work_date_is_not_confused_with_other_fields():
    result = extract_recruiting_term_regex(
        "Engineering Intern",
        "Apply by September 2026. Start Date: May 2027. Graduate by December 2028.",
    )
    assert (result.season, result.year) == ("summer", 2027)
    for text in [
        "Apply by May 2027",
        "Posted on May 2027",
        "Benefits effective May 2027",
        "2027 Internship",
        "Summer Internship",
    ]:
        assert extract_recruiting_term_regex("", text) is None
