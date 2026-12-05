"""HTML-to-Markdown conversion, JD normalization and the word-only JD hash."""

from cloud.sources.markdown import MAX_HEADING_CHARS, html_to_markdown
from ingestion_domain.normalization import description_hash, normalize_job_description

HTML = (
    "<style>.x{}</style><script>var a=1</script>"
    "<div><h2>About the Role</h2><p>&nbsp;</p><p>We build <b>fast</b> systems_v2 at 3*scale."
    '<br>Apply <a href="https://acme.test/apply">here</a> <img src="logo.png"></p>'
    "<p><br></p><p><br></p><h4>What you'll do</h4>"
    "<ul><li><p>Ship code</p></li><li>Review<ul><li>nested</li></ul></li></ul>"
    "<p>&nbsp;</p><p>&nbsp;</p><h3><strong>Pay</strong></h3><p>$30–$40/hr</p>"
    "<table><tr><td>Level</td><td>Rate</td></tr><tr><td>1</td><td>$30</td></tr></table></div>"
)


def test_html_becomes_structured_markdown() -> None:
    assert normalize_job_description(html_to_markdown(HTML)) == (
        "## About the Role\n"
        "\n"
        "We build **fast** systems_v2 at 3*scale.\n"
        "Apply [here](https://acme.test/apply)\n"
        "\n"
        "**What you'll do**\n"
        "\n"
        "- Ship code\n"
        "- Review\n"
        "  - nested\n"
        "\n"
        "### Pay\n"
        "\n"
        "$30–$40/hr\n"
        "\n"
        "| Level | Rate |\n"
        "| --- | --- |\n"
        "| 1 | $30 |"
    )


def test_a_paragraph_wrapped_in_a_heading_stays_a_paragraph() -> None:
    notice = "Acme is an equal opportunity employer " * 5
    assert len(notice) > MAX_HEADING_CHARS
    assert html_to_markdown(f"<h3>{notice}</h3>") == notice.strip()


def test_empty_html_is_none() -> None:
    assert html_to_markdown("") is None
    assert html_to_markdown("<p>&nbsp;</p>") is None


def test_normalization_keeps_one_blank_line_and_tight_lists() -> None:
    text = "  Intro   line \r\n\r\n\r\n\n- a\n\n- b\n\n\tnot indented\n\n\n## Next\nbody  "
    assert (
        normalize_job_description(text) == "Intro line\n\n- a\n- b\n\nnot indented\n\n## Next\nbody"
    )
    assert normalize_job_description(" \n \n") is None


def test_description_hash_ignores_formatting() -> None:
    old = "About\n-----\nWe build **fast** systems\\_v2.\n* Ship [code](https://x.test)"
    new = "## About\n\nWe build fast systems_v2.\n\n- Ship code"
    assert description_hash(old) == description_hash(new)
    assert description_hash(new) != description_hash(new + " now")
