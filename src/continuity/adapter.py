"""Adapters: where messages come from. `messages(since) -> iterable of {id, at, who, text, thread, scope}`.

The package ships:
- `JsonlAdapter`: JSON lines from a stream, one message per line.
- `SharedLogAdapter`: file, directory of `*.jsonl`, or stream with fail-closed scope gating and optional
  pattern withholding, ready to point at another agent's shared conversation log (`--scope shared`).

Withholding patterns are the caller's: `--withhold REGEX` or `CONTINUITY_WITHHOLD_PATTERNS` (one regex per line).
The package names no one.
"""
from __future__ import annotations

import json
import os
import re
import unicodedata
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import IO, Protocol

from .tree import SCOPE, parse_at

WITHHOLD_ENV = "CONTINUITY_WITHHOLD_PATTERNS"
WITHHOLD_MARKER = "[withheld: client text]"


def withhold_pattern(patterns: Iterable[str]) -> re.Pattern[str] | None:
    """One case-insensitive pattern matching any of `patterns` (Python regexes, blanks skipped); None when empty."""
    parts = []
    for raw in patterns:
        p = raw.strip().removeprefix("(?i)")
        if not p:
            continue
        try:
            re.compile(p)
        except re.error as err:
            raise ValueError(f"bad withhold pattern {p!r}: {err}") from None
        parts.append(f"(?:{p})")
    return re.compile("|".join(parts), re.IGNORECASE) if parts else None


def _as_pattern(pat: str | re.Pattern[str] | None) -> re.Pattern[str] | None:
    """A caller's pattern: a string is compiled case-insensitively, like every other withhold pattern."""
    return withhold_pattern([pat]) if isinstance(pat, str) else pat


def configured_withhold(env: Mapping[str, str] | None = None) -> re.Pattern[str] | None:
    """The patterns in `CONTINUITY_WITHHOLD_PATTERNS`, one per line, or None when unset or blank."""
    return withhold_pattern((os.environ if env is None else env).get(WITHHOLD_ENV, "").splitlines())


def withheld(pat: re.Pattern[str], value: object) -> bool:
    """Whether `pat` matches `value` as written, or as a reader would see it: invisible format characters removed,
    compatibility forms folded (NFKC), runs of spaces collapsed, and `_` read as a space, so `acme_room`, `ac<ZWSP>me`
    and `Acme  Corp` match the patterns `\\bacme\\b` and `acme corp`."""
    if not isinstance(value, str):
        return False
    seen = "".join(c for c in unicodedata.normalize("NFKC", value) if unicodedata.category(c) != "Cf")
    seen = " ".join(seen.split())
    return any(pat.search(v) for v in (value, seen, " ".join(seen.replace("_", " ").split())))


META_FIELDS = ("id", "thread", "thread_title", "title", "who")


def _meta_withheld(pat: re.Pattern[str], m: Mapping) -> bool:
    return any(withheld(pat, m.get(k)) for k in META_FIELDS)


def scope_of(m: Mapping, default: str | None = "main") -> str | None:
    """The one scope rule for every ingest path. A string `scope` names it; else `shared: true` means `shared`; else
    `default`. A record whose `scope` and `shared` disagree (`scope: "shared", shared: false`, or another scope with
    `shared: true`) is refused: None. A `scope` that is not a string is an error."""
    raw, shared = m.get("scope"), m.get("shared")
    if raw is not None and not isinstance(raw, str):
        raise ValueError(f"scope must be a string: {str(dict(m))[:200]}")
    s = (raw or "").strip()
    if s and isinstance(shared, bool) and (s == "shared") != shared:
        return None
    if s:
        return s
    return "shared" if shared is True else default


class Adapter(Protocol):
    def messages(self, since: str | None = None) -> Iterable[dict]: ...


@dataclass
class IngestReport:
    accepted: list[dict] = field(default_factory=list)
    skipped_scope: int = 0
    skipped_thread: int = 0
    withheld_messages: int = 0


class JsonlAdapter:
    def __init__(self, stream: IO[str]):
        self.stream = stream

    def messages(self, since: str | None = None) -> Iterator[dict]:
        floor = parse_at(since) if since else None
        for n, raw in enumerate(self.stream, 1):
            if not raw.strip():
                continue
            try:
                m = json.loads(raw)
            except ValueError as err:
                raise ValueError(f"line {n}: not JSON: {err}") from None
            if not isinstance(m, dict):
                raise ValueError(f"line {n}: not an object")
            if floor and parse_at(str(m.get("at"))) < floor:
                continue
            yield m


def _iter_source_records(source: str | os.PathLike[str] | IO[str], since: str | None) -> Iterator[dict]:
    """Yield JSON object records from a stream, a single JSONL file, or sorted `*.jsonl` files in a directory."""
    if not isinstance(source, (str, os.PathLike)):
        yield from JsonlAdapter(source).messages(since)
        return
    p = Path(source)
    if p.is_dir():
        files = sorted(f for f in p.iterdir() if f.is_file() and f.suffix == ".jsonl")
    elif p.is_file():
        files = [p]
    else:
        raise FileNotFoundError(f"source path not found: {p}")
    for path in files:
        with open(path, encoding="utf-8") as fh:
            yield from JsonlAdapter(fh).messages(since)


def _resolve_scope(m: dict, target_scope: str, require_explicit: bool) -> str | None:
    try:
        s = scope_of(m, default=None)
    except ValueError:
        return None
    if s is not None:
        return s
    if (isinstance(m.get("scope"), str) and m["scope"].strip()) or require_explicit:
        return None  # a conflict, or untagged where the scope must be explicit
    if target_scope == "shared" and m.get("shared") is False:
        return None
    return target_scope


class SharedLogAdapter:
    """Ingests records for one scope with fail-closed scope gating and optional pattern withholding."""

    def __init__(
        self,
        source: str | os.PathLike[str] | IO[str],
        *,
        scope: str = "shared",
        require_explicit_scope: bool | None = None,
        withhold_pattern: str | re.Pattern[str] | None = None,
        withhold_marker: str = WITHHOLD_MARKER,
    ):
        if not SCOPE.match(scope):
            raise ValueError(f"bad scope {scope!r}")
        self.source = source
        self.scope = scope
        self.require_explicit_scope = (scope == "shared") if require_explicit_scope is None else require_explicit_scope
        self.withhold = _as_pattern(withhold_pattern)
        self.withhold_marker = withhold_marker
        if self.withhold and self.withhold.search(self.withhold_marker):
            raise ValueError("withhold_marker must not match withhold_pattern")

    def read(self, since: str | None = None) -> IngestReport:
        rep = IngestReport()
        for m in _iter_source_records(self.source, since):
            resolved = _resolve_scope(m, self.scope, self.require_explicit_scope)
            if resolved != self.scope:
                rep.skipped_scope += 1
                continue
            mid, text, who, at = m.get("id"), m.get("text"), m.get("who"), m.get("at")
            if not (isinstance(mid, str) and mid and isinstance(text, str) and isinstance(who, str) and isinstance(at, str)):
                raise ValueError(f"message needs string id, at, who, text: {str(m)[:200]}")
            parse_at(at)
            thread_val = m.get("thread")
            if self.withhold:
                if _meta_withheld(self.withhold, m):
                    rep.skipped_thread += 1
                    continue
                if withheld(self.withhold, text):
                    text = self.withhold_marker
                    rep.withheld_messages += 1
            rep.accepted.append({
                "id": mid,
                "at": at,
                "who": who,
                "text": text,
                "thread": thread_val if isinstance(thread_val, str) else None,
                "scope": self.scope,
            })
        return rep

    def messages(self, since: str | None = None) -> Iterator[dict]:
        yield from self.read(since).accepted


def apply_withhold(
    records: Iterable[dict],
    withhold_pattern: str | re.Pattern[str] | None,
    *,
    withhold_marker: str = WITHHOLD_MARKER,
) -> IngestReport:
    """Filter/withhold records by regex on id/thread/title/who (skip whole) and text (replace with marker)."""
    pat = _as_pattern(withhold_pattern)
    if pat and pat.search(withhold_marker):
        raise ValueError("withhold_marker must not match withhold_pattern")
    rep = IngestReport()
    for m in records:
        if not pat:
            rep.accepted.append(dict(m))
            continue
        if _meta_withheld(pat, m):
            rep.skipped_thread += 1
            continue
        copy = dict(m)
        text = copy.get("text")
        if withheld(pat, text):
            copy["text"] = withhold_marker
            rep.withheld_messages += 1
        rep.accepted.append(copy)
    return rep


def by_scope(msgs: Iterable[dict], allowed: set[str] | None, default: str = "main") -> dict[str, list[dict]]:
    """Messages grouped by `scope_of`; conflicting records and scopes outside `allowed` are dropped."""
    out: dict[str, list[dict]] = {}
    for m in msgs:
        scope = scope_of(m, default)
        if scope is None or (allowed is not None and scope not in allowed):
            continue
        out.setdefault(scope, []).append(m)
    return out
