"""ADD-only immutable raw-trace stream (`events.jsonl`) and host-scoped shards (`events.<host>.jsonl`).

Host shard names are restricted to lowercase ASCII `[a-z0-9][a-z0-9-]{0,31}` so case-insensitive filesystems
never collide. Every record passes secret redaction and prompt-injection stripping before hitting disk.
"""
from __future__ import annotations

import fcntl
import json
import os
import re
from collections.abc import Iterable
from pathlib import Path

from . import index
from .redact import sanitize_ingest
from .tree import SCOPE, Tree, clean, parse_at

HOST_RE = re.compile(r"^[a-z0-9][a-z0-9-]{0,31}\Z")


def validate_host(host: str) -> str:
    h = (host or "").strip()
    if not HOST_RE.match(h):
        raise ValueError(f"host shard name must be lowercase ASCII [a-z0-9-]: {host!r}")
    return h


def shard_path(store: str | os.PathLike, host: str | None = None) -> Path:
    root = Path(store)
    if host is None:
        return root / "events.jsonl"
    return root / f"events.{validate_host(host)}.jsonl"


def _read_jsonl_safe(path: Path) -> list[dict]:
    if not path.exists():
        return []
    data = path.read_bytes()
    end = data.rfind(b"\n") + 1
    out: list[dict] = []
    skipped = 0
    for raw in data[:end].splitlines():
        if not raw.strip():
            continue
        try:
            obj = json.loads(raw)
        except ValueError:
            skipped += 1
            continue
        if isinstance(obj, dict):
            out.append(obj)
    if skipped:
        os.write(2, f"continuity: skipped {skipped} malformed line(s) in {path.name}\n".encode())
    return out


def _repair_partial_tail(target: Path) -> None:
    """Truncate an unterminated trailing partial line (from a mid-write crash) before appending new records."""
    if not target.exists():
        return
    data = target.read_bytes()
    if not data or data.endswith(b"\n"):
        return
    valid_end = data.rfind(b"\n") + 1
    with open(target, "r+b") as fh:
        fh.truncate(valid_end)
        fh.flush()
        os.fsync(fh.fileno())


def _normalize_event(m: dict, host: str | None) -> tuple[tuple[str, str], dict, int, int]:
    mid, text, who, at = m.get("id"), m.get("text"), m.get("who"), m.get("at")
    scope = str(m.get("scope") or "main")
    if not SCOPE.match(scope):
        raise ValueError(f"bad scope {scope!r}")
    if not (isinstance(mid, str) and mid and isinstance(text, str) and isinstance(who, str) and isinstance(at, str)):
        raise ValueError(f"event needs string id, at, who, text: {str(m)[:200]}")
    parse_at(at)
    clean_text, n_sec, n_inj = sanitize_ingest(text)
    clean_who, w_sec, w_inj = sanitize_ingest(who)
    thread = m.get("thread")
    if isinstance(thread, str):
        clean_thread, t_sec, t_inj = sanitize_ingest(thread)
        clean_thread = clean(clean_thread)
    else:
        clean_thread, t_sec, t_inj = thread, 0, 0
    rec = {
        "id": mid, "at": at, "who": clean(clean_who), "text": clean_text,
        "thread": clean_thread, "scope": scope,
    }
    if host is not None:
        rec["host"] = host
    return (scope, mid), rec, n_sec + w_sec + t_sec, n_inj + w_inj + t_inj


def append_events(
    store: str | os.PathLike,
    records: Iterable[dict],
    host: str | None = None,
) -> dict:
    """Append sanitized ADD-only raw trace records to `events.jsonl` or `events.<host>.jsonl`, deduped by `(scope, id)`."""
    root = Path(store)
    root.mkdir(parents=True, exist_ok=True)
    target = shard_path(root, host)
    added, redacted, stripped = 0, 0, 0
    with open(root / ".events.lock", "a") as lk:
        fcntl.flock(lk, fcntl.LOCK_EX)
        _repair_partial_tail(target)
        existing = {(str(r.get("scope") or "main"), str(r.get("id") or "")) for r in _read_jsonl_safe(target)}
        to_write: list[dict] = []
        for m in records:
            key, rec, n_sec, n_inj = _normalize_event(m, host)
            if key in existing:
                continue
            existing.add(key)
            redacted += n_sec
            stripped += n_inj
            to_write.append(rec)
        if to_write:
            with open(target, "a", encoding="utf-8") as fh:
                for rec in to_write:
                    fh.write(json.dumps(rec, ensure_ascii=False) + "\n")
                fh.flush()
                os.fsync(fh.fileno())
            added = len(to_write)
    return {"path": str(target), "added": added, "redacted_secrets": redacted, "stripped_injections": stripped}


def merge_shards(store: str | os.PathLike, scopes: set[str] | None = None) -> dict:
    """Merge all `events.<host>.jsonl` shards (and `events.jsonl`) ADD-only into canonical scopes + disposable FTS5."""
    root = Path(store)
    if not root.exists():
        return {"shards": [], "added": {}}
    grouped: dict[str, list[dict]] = {}
    shard_names: list[str] = []
    with open(root / ".events.lock", "a") as lk:
        fcntl.flock(lk, fcntl.LOCK_EX)
        files = sorted(p for p in root.iterdir() if p.is_file() and re.fullmatch(r"events(?:\.[a-z0-9][a-z0-9-]{0,31})?\.jsonl", p.name))
        for f in files:
            shard_names.append(f.name)
            for rec in _read_jsonl_safe(f):
                sc = str(rec.get("scope") or "main")
                if not SCOPE.match(sc):
                    continue
                if scopes is not None and sc not in scopes:
                    continue
                grouped.setdefault(sc, []).append(rec)
    added: dict[str, int] = {}
    redacted = 0
    stripped = 0
    for sc, recs in sorted(grouped.items()):
        with Tree(root, sc, write=True) as t:
            n = t.ingest(recs)
            added[sc] = n
            redacted += t.redacted
            stripped += t.stripped_injections
            if n:
                index.refresh(root, sc)
    return {
        "shards": shard_names,
        "added": added,
        "redacted_secrets": redacted,
        "stripped_injections": stripped,
    }
