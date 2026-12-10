"""Shipped docs and metadata use placeholder home paths, not a real user's."""

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PERSONAL_HOME = re.compile(r"/Users/(?!<you>|you\b)[A-Za-z0-9_.-]+")


def _shipped_files():
    files = [ROOT / "README.md", ROOT / "AGENTS.md", ROOT / "manifest.json"]
    for folder in ("docs", "plugins"):
        files.extend(p for p in (ROOT / folder).rglob("*") if p.is_file() and p.suffix in {".md", ".json", ".yaml"})
    return [p for p in files if p.exists()]


def test_shipped_files_name_no_real_home_directory():
    offenders = {
        str(path.relative_to(ROOT)): sorted(set(PERSONAL_HOME.findall(path.read_text(encoding="utf-8"))))
        for path in _shipped_files()
    }
    assert {name: hits for name, hits in offenders.items() if hits} == {}


def test_the_check_flags_a_real_username_and_accepts_placeholders():
    assert PERSONAL_HOME.search("/Users/jdoe/.rapid7_mcp")
    assert not PERSONAL_HOME.search("/Users/<you>/.rapid7_mcp")
    assert not PERSONAL_HOME.search("/Users/you/.rapid7_mcp")
