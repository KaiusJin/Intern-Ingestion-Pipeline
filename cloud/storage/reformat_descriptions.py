"""One-off rewrite of stored JDs into the current Markdown format.

Rows written before the shared converter (``cloud.sources.markdown``) have:
- underlined headings (``Title`` over a line of ``---`` or ``===``);
- ``*`` / ``+`` bullets and ``\\_`` / ``\\*`` escapes;
- no blank lines at all.

This repairs what can be repaired: headings become ``#`` / ``##``, ``h4``+ style
headings become bold lines, bullets become ``-``, escapes are removed, and
headings and bold-only lines get a blank line around them. Paragraph breaks
that were already deleted cannot be recovered. Every changed row also gets the
word-only ``description_hash``.

Run it once, with no campaign running (it takes the campaign lock):

    DATABASE_URL=... python -m cloud.storage.reformat_descriptions --dry-run
    DATABASE_URL=... python -m cloud.storage.reformat_descriptions
"""

from __future__ import annotations

import argparse
import os
import re

import psycopg

from cloud.sources.markdown import heading_line
from cloud.storage.maintenance import acquire_campaign_lock
from ingestion_domain.normalization import description_hash, normalize_job_description

BATCH = 1000
_UNDERLINE = re.compile(r"^\s*(=+|-+)\s*$")
_RULE = re.compile(r"^\s*([-*_])(?:\s*\1){2,}\s*$")
_ATX = re.compile(r"^(#{1,6})\s+(.*?)\s*#*\s*$")
_BULLET = re.compile(r"^(\s*)[*+]\s+(?=\S)")
_ESCAPE = re.compile(r"\\+([_*])")
_BOLD_LINE = re.compile(r"^\*\*[^*].*\*\*:?$")


def _is_block(line: str) -> bool:
    return bool(line.startswith("#") or line == "---" or _BOLD_LINE.match(line))


def repair_legacy_markdown(text: str) -> str:
    """Rewrite one stored JD written by the old converter into the current style."""
    lines = text.split("\n")
    out: list[str] = []
    for line in lines:
        line = _ESCAPE.sub(r"\1", line)
        underline = _UNDERLINE.match(line)
        previous = out[-1] if out else ""
        if (
            underline
            and len(underline[1]) >= 3
            and previous.strip()
            and not previous.lstrip().startswith(("#", "-", "*", "+", "|"))
        ):
            out[-1] = heading_line(1 if underline[1][0] == "=" else 2, previous)
            continue
        if _RULE.match(line):
            out.append("---")
            continue
        atx = _ATX.match(line)
        if atx:
            line = heading_line(len(atx[1]), atx[2])
        out.append(_BULLET.sub(r"\1- ", line))
    spaced: list[str] = []
    for index, line in enumerate(out):
        stripped = line.strip()
        if _is_block(stripped) and spaced and spaced[-1].strip():
            spaced.append("")
        spaced.append(line)
        following = out[index + 1].strip() if index + 1 < len(out) else ""
        if _is_block(stripped) and following:
            spaced.append("")
    return "\n".join(spaced)


def reformat(description: str) -> str | None:
    return normalize_job_description(repair_legacy_markdown(description))


def run(db: psycopg.Connection, *, dry_run: bool) -> dict[str, int]:
    stats = {"rows": 0, "text_changed": 0, "hash_changed": 0}
    sample_shown = False
    last_id = 0
    while True:
        rows = db.execute(
            """
            SELECT id, description, encode(description_hash, 'hex')
            FROM jobs WHERE description IS NOT NULL AND id > %s ORDER BY id LIMIT %s
            """,
            (last_id, BATCH),
        ).fetchall()
        if not rows:
            break
        last_id = rows[-1][0]
        ids: list[int] = []
        texts: list[str | None] = []
        hashes: list[str | None] = []
        for job_id, old_text, old_hash in rows:
            stats["rows"] += 1
            new_text = reformat(old_text)
            new_hash = description_hash(new_text) if new_text else None
            if new_text == old_text and new_hash == old_hash:
                continue
            stats["text_changed"] += new_text != old_text
            stats["hash_changed"] += new_hash != old_hash
            if dry_run and not sample_shown and new_text != old_text:
                sample_shown = True
                print(f"--- job {job_id} before\n{old_text[:800]}")
                print(f"--- after\n{(new_text or '')[:800]}\n")
            ids.append(job_id)
            texts.append(new_text)
            hashes.append(new_hash)
        if ids and not dry_run:
            db.execute(
                """
                UPDATE jobs j
                SET description = u.description,
                    description_hash = decode(u.description_hash, 'hex'),
                    updated_at = now()
                FROM unnest(%s::bigint[], %s::text[], %s::text[])
                    AS u(id, description, description_hash)
                WHERE j.id = u.id
                """,
                (ids, texts, hashes),
            )
        print(f"through id {last_id}: {stats}", flush=True)
    return stats


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="python -m cloud.storage.reformat_descriptions")
    parser.add_argument("--dry-run", action="store_true", help="count and show one sample only")
    args = parser.parse_args(argv)
    with psycopg.connect(os.environ["DATABASE_URL"], autocommit=True) as db:
        acquire_campaign_lock(db)
        stats = run(db, dry_run=args.dry_run)
    print(("Would update" if args.dry_run else "Updated") + f": {stats}")


if __name__ == "__main__":
    main()
