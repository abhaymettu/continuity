"""The message tree: an append-only stream of messages and the binary tree of one-line summaries over it.

Node (0, i) is message i in at most NODE bytes; node (l, i) merges (l-1, 2i) and (l-1, 2i+1). Port of
VictorTaelin/uniichat Memory.ts (Apache-2.0), files and crash rules in DESIGN.md.
"""
from __future__ import annotations

import fcntl
import json
import os
import re
from collections.abc import Iterable
from datetime import UTC, datetime
from pathlib import Path

from .redact import HIDDEN, sanitize_ingest

NODE = 512
TRIES = 3          # failed build rounds before a node is built from its clipped source
LEAF_INPUT = 8000  # bytes of one message a leaf call reads: its first LEAF_HEAD and its last 3000, the cut named
LEAF_HEAD = 5000
SCOPE = re.compile(r"[a-z0-9][a-z0-9_-]{0,31}\Z")
# Invisible characters that can smuggle text past a reader: Unicode tags, bidi controls, zero-width spaces and marks,
# word joiners and invisible operators, the byte-order mark. Joiners (U+200C, U+200D) stay: scripts and emoji need them.
# HIDDEN lives in redact.py, which drops them before it looks for secrets.


class Busy(Exception):
    """Another writer holds this scope's lock."""


def nbytes(text: str) -> int:
    return len(text.encode("utf-8"))


def cut(text: str, limit: int = NODE) -> str:
    """The text's first `limit` bytes, never splitting a character."""
    return text.encode("utf-8")[:limit].decode("utf-8", "ignore")


def clean(text: str) -> str:
    """The text without HIDDEN characters; applied to every message on ingest and every line on write."""
    return HIDDEN.sub("", text)


def flat(text: str) -> str:
    return " ".join(clean(text).split())


def span(l: int, i: int) -> tuple[int, int]:
    a = i << l
    return a, a + (1 << l) - 1


def ref(l: int, i: int) -> str:
    return f"{i << l}+{1 << l}"


def parse_ref(text: str) -> tuple[int, int] | None:
    """`start+n` -> (l, i), or None unless n is a power of two and start a multiple of n."""
    m = re.fullmatch(r"(\d+)\+(\d+)", text.strip())
    if not m:
        return None
    start, n = int(m[1]), int(m[2])
    if n < 1 or n & (n - 1) or start % n:
        return None
    return n.bit_length() - 1, start // n


def parse_at(at: str) -> datetime:
    t = datetime.fromisoformat(at)
    return t if t.tzinfo else t.replace(tzinfo=UTC)


def stamp(at: str) -> str:
    try:
        return parse_at(at).astimezone().strftime("%m-%d %H:%M")
    except (ValueError, AttributeError):
        return "??-?? ??:??"


def _read_lines(path: Path, repair: bool) -> list[dict]:
    """JSON lines of a log. A torn last line (a crash mid-write) is skipped, and cut off when `repair`."""
    if not path.exists():
        return []
    data = path.read_bytes()
    end = data.rfind(b"\n") + 1
    if end < len(data) and repair:
        with open(path, "r+b") as f:
            f.truncate(end)
            os.fsync(f.fileno())
    out = []
    for raw in data[:end].splitlines():
        if raw.strip():
            out.append(json.loads(raw))
    return out


class Tree:
    """One scope's tree. Open with write=True (under the lock) to ingest or build; readers never write."""

    def __init__(self, store: str | os.PathLike, scope: str = "main", write: bool = False):
        if not SCOPE.match(scope):
            raise ValueError(f"bad scope {scope!r}")
        self.dir = Path(store) / scope
        self.scope = scope
        self.write = write
        self._lock = None
        self.redacted = 0  # secret spans this Tree's ingest replaced
        self.stripped_injections = 0
        if write:
            self.dir.mkdir(parents=True, exist_ok=True)
            self._lock = open(self.dir / ".lock", "a")
            try:
                fcntl.flock(self._lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                self._lock.close()
                raise Busy(str(self.dir)) from None
        try:
            self.messages: list[dict] = _read_lines(self.dir / "messages.jsonl", write)
            for k, m in enumerate(self.messages):
                if m.get("i") != k:
                    raise ValueError(f"{self.dir}/messages.jsonl line {k + 1}: i={m.get('i')}, expected {k}")
            self.ids = {m["id"]: m["i"] for m in self.messages}
            self.nodes: dict[tuple[int, int], dict] = {}
            for rec in _read_lines(self.dir / "nodes.jsonl", write):
                self.nodes.setdefault((rec["l"], rec["i"]), rec)
            self.index = self._load_index()
        except BaseException:
            self.close()  # a store that fails to open never keeps its lock
            raise

    def need_write(self) -> None:
        """Refuse a write on a tree opened without the lock. An explicit raise, so `python -O` cannot strip it."""
        if not self.write:
            raise PermissionError(f"{self.dir}: opened read-only, so it takes no writes")

    def close(self) -> None:
        if self._lock:
            self._lock.close()
            self._lock = None

    def __enter__(self) -> Tree:
        return self

    def __exit__(self, *exc) -> None:
        self.close()

    # index.json: attempts, saved views, last build; derived data only, rebuilt when lost

    def _load_index(self) -> dict:
        try:
            idx = json.loads((self.dir / "index.json").read_text())
            if not isinstance(idx, dict):
                raise ValueError
        except (OSError, ValueError):
            idx = {}
        idx.setdefault("attempts", {})
        idx.setdefault("views", {})
        return idx

    def save_index(self) -> None:
        self.need_write()
        self.sync()
        self.index.update(count=len(self.messages), nodes=len(self.nodes), scope=self.scope)
        tmp = self.dir / "index.json.tmp"
        tmp.write_text(json.dumps(self.index, ensure_ascii=False, indent=1))
        os.replace(tmp, self.dir / "index.json")

    def _append(self, name: str, rec: dict) -> None:
        self.need_write()
        with open(self.dir / name, "a", encoding="utf-8") as f:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")  # whole line per write; a kill leaves at most a torn tail

    def sync(self) -> None:
        """fsync the logs: a power cut loses no line written before this (a lost later line is built again, once)."""
        for name in ("messages.jsonl", "nodes.jsonl"):
            if (self.dir / name).exists():
                fd = os.open(self.dir / name, os.O_RDONLY)
                try:
                    os.fsync(fd)
                finally:
                    os.close(fd)

    # messages

    @property
    def count(self) -> int:
        return len(self.messages)

    def ingest(self, msgs: Iterable[dict]) -> int:
        """Append each message whose id is new, oldest first, its secrets redacted. Returns how many were added."""
        self.need_write()
        new, seen = [], set()
        for m in msgs:
            mid, text, who, at = m.get("id"), m.get("text"), m.get("who"), m.get("at")
            if not (isinstance(mid, str) and mid and isinstance(text, str) and isinstance(who, str) and isinstance(at, str)):
                raise ValueError(f"message needs string id, at, who, text: {str(m)[:200]}")
            parse_at(at)  # a timestamp that does not parse is refused here, not in a view later
            if mid in self.ids or mid in seen:
                continue
            seen.add(mid)
            new.append(m)
        new.sort(key=lambda m: parse_at(m["at"]))
        for m in new:
            thread = m.get("thread")
            text, n, n_inj = sanitize_ingest(m["text"])
            who_s, w_n, w_inj = sanitize_ingest(m["who"])
            if isinstance(thread, str):
                th_s, t_n, t_inj = sanitize_ingest(thread)
                clean_th: str | None = clean(th_s)
            else:
                clean_th, t_n, t_inj = thread, 0, 0
            self.redacted += n + w_n + t_n
            self.stripped_injections += n_inj + w_inj + t_inj
            rec = {"i": self.count, "id": m["id"], "at": m["at"], "who": clean(who_s), "text": text,
                   "thread": clean_th}
            self._append("messages.jsonl", rec)
            self.messages.append(rec)
            self.ids[rec["id"]] = rec["i"]
        if new:
            self.index["built_at"] = datetime.now(UTC).isoformat(timespec="seconds")
            self.sync()
            self.save_index()
            self._mirror_canonical_events(new_start=self.count - len(new))
        return len(new)

    def _mirror_canonical_events(self, new_start: int) -> None:
        """Mirror newly ingested records ADD-only into `<store>/events.jsonl` (best-effort under store lock)."""
        root = self.dir.parent
        target = root / "events.jsonl"
        lock_path = root / ".events.lock"
        try:
            with open(lock_path, "a") as lk:
                fcntl.flock(lk, fcntl.LOCK_EX)
                if target.exists():
                    raw = target.read_bytes()
                    if raw and not raw.endswith(b"\n"):
                        with open(target, "r+b") as tf:
                            tf.truncate(raw.rfind(b"\n") + 1)
                            tf.flush()
                            os.fsync(tf.fileno())
                with open(target, "a", encoding="utf-8") as fh:
                    for rec in self.messages[new_start:]:
                        ev = {
                            "id": rec["id"],
                            "at": rec["at"],
                            "who": rec["who"],
                            "text": rec["text"],
                            "thread": rec.get("thread"),
                            "scope": self.scope,
                        }
                        fh.write(json.dumps(ev, ensure_ascii=False) + "\n")
                    fh.flush()
                    os.fsync(fh.fileno())
        except OSError as err:
            os.write(2, f"continuity: events.jsonl mirror deferred ({err})\n".encode())

    # nodes

    def exists(self, l: int, i: int) -> bool:
        return i >= 0 and l >= 0 and (i + 1) << l <= self.count

    def built(self, l: int, i: int) -> bool:
        return (l, i) in self.nodes

    def text(self, l: int, i: int) -> str | None:
        rec = self.nodes.get((l, i))
        return rec["text"] if rec else None

    def source(self, l: int, i: int) -> str | None:
        """What node (l, i) is written from: its message, or its two children's lines; None until those exist."""
        if l == 0:
            m = self.messages[i]
            return f"{m['who']}: {m['text']}"
        a, b = self.text(l - 1, 2 * i), self.text(l - 1, 2 * i + 1)
        return None if a is None or b is None else flat(a) + "\n" + flat(b)

    def fallback(self, l: int, i: int) -> str:
        """A line for a node not built yet: its source clipped (children's fallbacks for a merge). Never stored."""
        t = self.text(l, i)
        if t is not None:
            return t
        if l == 0:
            return cut(flat(self.source(0, i) or ""))
        return cut(flat(self.fallback(l - 1, 2 * i)) + " / " + flat(self.fallback(l - 1, 2 * i + 1)))

    def put(self, l: int, i: int, text: str, how: str) -> None:
        self.need_write()
        if (l, i) in self.nodes:
            return  # written once, ever
        text = clean(text)
        if nbytes(text) > NODE:
            raise ValueError(f"node {ref(l, i)} is {nbytes(text)} bytes, over {NODE}")
        rec = {"l": l, "i": i, "text": text, "how": how}
        self._append("nodes.jsonl", rec)
        self.nodes[(l, i)] = rec
        self.index["attempts"].pop(f"{l},{i}", None)

    def levels(self) -> int:
        return max(self.count, 1).bit_length()

    def ready(self) -> list[tuple[int, int]]:
        """Nodes not built whose source exists, in build order: by the last message they cover, lower level first."""
        out = []
        for l in range(self.levels()):
            for i in range(self.count >> l):
                if (l, i) not in self.nodes and (l == 0 or ((l - 1, 2 * i) in self.nodes and (l - 1, 2 * i + 1) in self.nodes)):
                    out.append((l, i))
        out.sort(key=lambda p: (span(*p)[1], p[0]))
        return out

    def roots(self) -> list[tuple[int, int]]:
        out, start = [], 0
        for l in range(self.levels(), -1, -1):
            if start + (1 << l) <= self.count:
                out.append((l, start >> l))
                start += 1 << l
        return out

    def message_at(self, l: int, i: int) -> str:
        return self.messages[i << l]["at"]

    def line(self, l: int, i: int, text: str | None = None) -> str:
        body = flat(text if text is not None else self.fallback(l, i))
        return f"{ref(l, i)} {stamp(self.message_at(l, i))}|{body}"

    def last_at(self) -> str | None:
        return max((m["at"] for m in self.messages), key=parse_at, default=None)
