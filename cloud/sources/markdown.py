"""Job-description HTML to Markdown, one converter for every source.

The output keeps what a reader or an agent uses: ``#``/``##``/``###`` headings,
bold and italics, ``-`` bullets (nested lists indented), numbered lists, tables
and links. ``h4``-``h6`` become bold lines so headings stay shallow, and a
"heading" longer than ``MAX_HEADING_CHARS`` is kept as a plain paragraph. Nothing is
backslash-escaped, so ``systems_v2`` and ``5*3`` stay as written. Images,
scripts and styles are dropped. ``normalize_job_description`` then trims spaces
and collapses runs of blank lines.
"""

from __future__ import annotations

import re

from markdownify import MarkdownConverter

# A "heading" this long is a paragraph some page wrapped in <h3> (an EEO notice, say).
MAX_HEADING_CHARS = 120
_WRAPPING_BOLD = re.compile(r"^\*\*(.+)\*\*:?$")


def heading_line(level: int, text: str) -> str:
    """``## Text`` for h1-h3, ``**Text**`` for h4-h6, plain text when too long."""
    text = " ".join(text.split())
    bare = _WRAPPING_BOLD.match(text)
    text = bare[1].strip() if bare and "**" not in bare[1] else text
    if not text:
        return ""
    if len(text) > MAX_HEADING_CHARS:
        return text
    return f"{'#' * level} {text}" if level <= 3 else f"**{text}**"


class _JobMarkdown(MarkdownConverter):
    def convert_hN(self, n, el, text, parent_tags):  # noqa: N802 - markdownify's hook name
        if "_inline" in parent_tags:
            return text
        line = heading_line(n, text)
        return f"\n\n{line}\n\n" if line else ""

    def _drop(self, el, text, parent_tags):
        return ""

    convert_script = convert_style = convert_noscript = convert_img = _drop


_CONVERTER = _JobMarkdown(
    heading_style="ATX",
    bullets="-",
    escape_asterisks=False,
    escape_underscores=False,
    escape_misc=False,
    table_infer_header=True,
)


def html_to_markdown(value: str | None) -> str | None:
    """Markdown for an HTML job description; None for empty input."""
    if not value:
        return None
    return _CONVERTER.convert(value).strip() or None
