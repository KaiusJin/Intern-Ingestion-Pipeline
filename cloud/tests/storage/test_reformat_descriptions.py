"""One-off rewrite of JDs stored by the old converter."""

from cloud.storage import reformat_descriptions as rf
from ingestion_domain.normalization import description_hash

LEGACY = (
    "About Acme\n"
    "==========\n"
    "We build systems\\_v2.\n"
    "Benefits\n"
    "--------\n"
    "* Health\n"
    "  + Dental\n"
    "#### Pay\n"
    "\\*\\*\\*\n"
    "### **Location**\n"
    "Remote"
)


def test_legacy_markdown_is_repaired() -> None:
    assert rf.reformat(LEGACY) == (
        "# About Acme\n"
        "\n"
        "We build systems_v2.\n"
        "\n"
        "## Benefits\n"
        "\n"
        "- Health\n"
        "  - Dental\n"
        "\n"
        "**Pay**\n"
        "\n"
        "---\n"
        "\n"
        "### Location\n"
        "\n"
        "Remote"
    )


def test_reformat_is_idempotent_and_keeps_the_hash() -> None:
    once = rf.reformat(LEGACY)
    assert rf.reformat(once) == once
    assert description_hash(once) == description_hash(LEGACY)


def test_a_rule_under_a_list_item_is_not_a_heading() -> None:
    assert rf.reformat("- item\n---\ntext") == "- item\n\n---\n\ntext"


class _FakeDb:
    def __init__(self, rows):
        self.rows = rows
        self.updates = []

    def execute(self, query, params):
        if query.lstrip().startswith("SELECT"):
            last_id, limit = params
            batch = [row for row in self.rows if row[0] > last_id][:limit]
            return type("R", (), {"fetchall": lambda self: batch})()
        self.updates.append(params)
        return None


def test_run_updates_only_changed_rows_and_dry_run_writes_nothing() -> None:
    clean = "## Done\n\nAlready current."
    rows = [
        (1, LEGACY, "00"),
        (2, clean, description_hash(clean)),
    ]
    dry = _FakeDb(rows)
    assert rf.run(dry, dry_run=True) == {"rows": 2, "text_changed": 1, "hash_changed": 1}
    assert dry.updates == []

    db = _FakeDb(rows)
    rf.run(db, dry_run=False)
    ((ids, texts, hashes),) = db.updates
    assert ids == [1]
    assert texts == [rf.reformat(LEGACY)]
    assert hashes == [description_hash(rf.reformat(LEGACY))]
