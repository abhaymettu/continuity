"""Public-repo hygiene: no tracked file carries a local path, a review receipt, an address or a private term.

Generic rules always run. Private names are never written here: a maintainer lists them, one per line, in the file
named by CONTINUITY_HYGIENE_TERMS (default ~/.config/continuity/hygiene-terms), kept outside the repository.
"""
from __future__ import annotations

import os
import re
import subprocess
import tomllib
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
GENERIC = {
    "local home path": re.compile(r"/home/[a-z_][a-z0-9_-]*|/Users/[A-Za-z]"),
    "email address": re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+\.(?:com|org|net|edu|io|ai|dev)\b"),
    "token": re.compile(r"\b(?:ghp_|gho_|github_pat_|sk-ant-|sk-|xox[bp]-|AKIA)[A-Za-z0-9_-]{12,}"),
}
OWNER_FILES = {"LICENSE", "pyproject.toml"}  # the copyright line and the author field name the owner


def tracked() -> list[str]:
    try:
        out = subprocess.run(["git", "ls-files", "-z"], cwd=ROOT, capture_output=True, check=True).stdout
    except (OSError, subprocess.CalledProcessError):
        pytest.skip("not a git checkout")
    return [p for p in out.decode().split("\0") if p]


def owner() -> str:
    return tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))["project"]["authors"][0]["name"]


def private_terms() -> list[str]:
    path = Path(os.environ.get("CONTINUITY_HYGIENE_TERMS") or Path.home() / ".config/continuity/hygiene-terms")
    if not path.is_file():
        return []
    return [t.strip() for t in path.read_text(encoding="utf-8").splitlines() if t.strip() and not t.startswith("#")]


def test_no_tool_state_tracked():
    """Hidden tool directories (review receipts, caches, venvs) stay local; only .github/ is shared."""
    hidden = [p for p in tracked() if "/" in p and p.startswith(".") and not p.startswith(".github/")]
    bad = hidden + [p for p in tracked() if p.startswith(".env") or p.endswith((".pyc", ".bundle", "receipt.json"))]
    assert not bad, bad


def test_tracked_files_hold_no_local_paths_addresses_or_tokens():
    hits = []
    for p in tracked():
        text = (ROOT / p).read_text(encoding="utf-8", errors="replace")
        hits += [f"{p}: {name}: {m.group(0)}" for name, rx in GENERIC.items() for m in rx.finditer(text)]
    assert not hits, "\n".join(hits)


def test_tracked_files_hold_no_private_terms():
    terms = private_terms()
    if not terms:
        pytest.skip("no private term list configured")
    rx = re.compile("|".join(rf"(?<![a-z0-9]){re.escape(t)}(?![a-z0-9])" for t in terms), re.IGNORECASE)
    hits = []
    for p in tracked():
        text = (ROOT / p).read_text(encoding="utf-8", errors="replace")
        if p in OWNER_FILES:
            text = text.replace(owner(), "")
        hits += [f"{p}:{text.count(chr(10), 0, m.start()) + 1}: {m.group(0)}" for m in rx.finditer(text)]
    assert not hits, "\n".join(hits)
