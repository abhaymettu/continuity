"""Capture queue surfacing and review ledger for durable calls.

Reads `DIR/capture-queue.jsonl` ({at, ref, text} written append-only by build hooks) and
`DIR/capture-reviewed.jsonl` ({id, ref, at, by} written append-only by `mark_reviewed`).
Listing takes no lock and never writes; `mark_reviewed` takes `DIR/.captures.lock` and fsyncs.
"""
from __future__ import annotations

import fcntl
import hashlib
import json
import os
import re
import sys
from collections.abc import Iterable
from datetime import UTC, datetime
from pathlib import Path

from .adapter import withheld
from .adapter import withhold_pattern as compile_withhold
from .tree import Busy, flat, nbytes, stamp

QUEUE_FILE = "capture-queue.jsonl"
REVIEWED_FILE = "capture-reviewed.jsonl"
LOCK_FILE = ".captures.lock"


def capture_id(ref: str, text: str) -> str:
    """Stable 8-hex identifier for a capture-queue entry."""
    return hashlib.sha256(f"{ref}|{flat(text)}".encode()).hexdigest()[:8]


def _read_jsonl_tolerant(path: Path) -> list[dict]:
    """Read complete JSON object lines, skipping torn trailing bytes or malformed lines."""
    if not path.is_file():
        return []
    data = path.read_bytes()
    end = data.rfind(b"\n") + 1
    if end == 0:
        # Allow a single valid JSON line without a trailing newline if it parses cleanly
        raw_lines = [data] if data.strip() else []
    else:
        raw_lines = data[:end].splitlines()
    out: list[dict] = []
    for raw in raw_lines:
        if not raw.strip():
            continue
        try:
            obj = json.loads(raw)
        except ValueError:
            continue
        if isinstance(obj, dict):
            out.append(obj)
    return out


def _reviewed_sets(store: Path) -> tuple[set[str], set[str]]:
    ids: set[str] = set()
    refs: set[str] = set()
    for rec in _read_jsonl_tolerant(store / REVIEWED_FILE):
        cid = rec.get("id")
        ref = rec.get("ref")
        if isinstance(cid, str) and cid:
            ids.add(cid)
        if isinstance(ref, str) and ref:
            refs.add(ref)
    return ids, refs


def _format_item_line(item: dict) -> str:
    return f"- [{item['ref']}] ({stamp(item['at'])}) {item['text']}  [id:{item['id']}]"


def _entry(rec: dict) -> tuple[str, str, str, str] | None:
    """(ref, raw text, flattened text, at) for a well-formed queue record, else None."""
    ref, text, at = rec.get("ref"), rec.get("text"), rec.get("at")
    if not (isinstance(ref, str) and ref.strip() and isinstance(text, str) and text.strip()):
        return None
    return ref.strip(), text, flat(text), at if isinstance(at, str) and at.strip() else ""


def _fit(kept: list[dict], omitted: int, max_bytes: int) -> int:
    """Drop the oldest kept items until the rendered list fits max_bytes; return the new omitted count."""
    if max_bytes <= 0:
        return omitted
    while kept:
        lines = [_format_item_line(it) for it in kept]
        if omitted > 0:
            lines.insert(0, f"[{omitted} older unreviewed capture(s) omitted]")
        if nbytes("\n".join(lines) + "\n") <= max_bytes:
            break
        kept.pop(0)
        omitted += 1
    return omitted


def list_captures(
    store: str | os.PathLike[str],
    *,
    limit: int = 20,
    max_bytes: int = 6000,
    include_reviewed: bool = False,
    withhold_pattern: str | re.Pattern[str] | None = None,
) -> dict:
    """List deduped, pattern-filtered, bounded capture-queue items (read-only, never locks or writes)."""
    root = Path(store)
    pat = compile_withhold([withhold_pattern]) if isinstance(withhold_pattern, str) else withhold_pattern
    reviewed_ids, reviewed_refs = _reviewed_sets(root)

    seen_refs: set[str] = set()
    seen_texts: set[str] = set()
    filtered_client = 0
    reviewed_count = 0
    candidates: list[dict] = []

    for rec in _read_jsonl_tolerant(root / QUEUE_FILE):
        entry = _entry(rec)
        if entry is None:
            continue
        ref, text, clean_text, at_str = entry
        if pat and (withheld(pat, text) or withheld(pat, ref)):
            filtered_client += 1
            continue
        norm_key = clean_text.lower()
        if ref in seen_refs or norm_key in seen_texts:
            continue
        seen_refs.add(ref)
        seen_texts.add(norm_key)

        cid = capture_id(ref, clean_text)
        is_rev = cid in reviewed_ids or ref in reviewed_refs
        reviewed_count += is_rev
        if is_rev and not include_reviewed:
            continue
        candidates.append({"id": cid, "ref": ref, "at": at_str, "text": clean_text, "reviewed": is_rev})

    total = len(candidates)
    # Keep the newest `limit` items, preserving chronological order (oldest first within kept window)
    kept = candidates[-limit:] if limit > 0 else []
    omitted = _fit(kept, total - len(kept), max_bytes)

    return {
        "items": kept,
        "total_unreviewed": total if not include_reviewed else (total - reviewed_count),
        "total_matching": total,
        "omitted": omitted,
        "filtered_client": filtered_client,
        "reviewed_count": reviewed_count,
    }


def format_captures(res: dict) -> str:
    """Render `list_captures` output as bounded plain lines."""
    items = res.get("items") or []
    omitted = int(res.get("omitted") or 0)
    if not items and omitted == 0:
        return ""
    lines = [_format_item_line(it) for it in items]
    if omitted > 0:
        lines.insert(0, f"[{omitted} older unreviewed capture(s) omitted]")
    return "\n".join(lines) + "\n"


def mark_reviewed(
    store: str | os.PathLike[str],
    targets: Iterable[str] = (),
    *,
    by: str = "agent",
    mark_all: bool = False,
    withhold_pattern: str | re.Pattern[str] | None = None,
) -> dict:
    """Append reviewed entries to `DIR/capture-reviewed.jsonl` under an exclusive flock."""
    root = Path(store)
    root.mkdir(parents=True, exist_ok=True)
    lock_fh = open(root / LOCK_FILE, "a", encoding="utf-8")
    try:
        try:
            fcntl.flock(lock_fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise Busy(str(root / LOCK_FILE)) from None

        res = list_captures(root, limit=sys.maxsize, max_bytes=0, include_reviewed=False, withhold_pattern=withhold_pattern)
        unreviewed: list[dict] = res["items"]
        target_list = [t.strip() for t in targets if t and t.strip()]

        to_mark: list[dict] = []
        unknown: list[str] = []
        if mark_all:
            to_mark = list(unreviewed)
        else:
            by_id = {it["id"]: it for it in unreviewed}
            by_ref = {it["ref"]: it for it in unreviewed}
            seen_ids: set[str] = set()
            for tok in target_list:
                hit = by_id.get(tok) or by_ref.get(tok)
                if hit is None:
                    unknown.append(tok)
                elif hit["id"] not in seen_ids:
                    seen_ids.add(hit["id"])
                    to_mark.append(hit)

        now_iso = datetime.now(UTC).isoformat(timespec="seconds")
        rev_path = root / REVIEWED_FILE
        if to_mark:
            torn = rev_path.is_file() and rev_path.stat().st_size > 0 and not rev_path.read_bytes().endswith(b"\n")
            with open(rev_path, "a", encoding="utf-8") as fh:
                if torn:
                    fh.write("\n")  # end a torn tail so the new record starts its own line; the torn bytes stay skipped
                for it in to_mark:
                    rec = {"id": it["id"], "ref": it["ref"], "at": now_iso, "by": by}
                    fh.write(json.dumps(rec, ensure_ascii=False) + "\n")
                fh.flush()
                os.fsync(fh.fileno())

        after = list_captures(root, limit=sys.maxsize, max_bytes=0, include_reviewed=False, withhold_pattern=withhold_pattern)
        return {
            "marked": [{"id": it["id"], "ref": it["ref"]} for it in to_mark],
            "marked_count": len(to_mark),
            "unknown": unknown,
            "remaining": after["total_unreviewed"],
        }
    finally:
        lock_fh.close()
