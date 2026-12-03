"""L2: a derived SQLite FTS5 index over one scope's immutable `messages.jsonl`, read through strictly read-only SQL.

`index.sqlite` is a cache: deleting it loses nothing. A refresh appends the log's new complete lines; a log that no
longer matches the index rebuilds it whole and renames it into place. Every read runs on a connection opened
read-only, with `query_only` on and an authorizer allowlist, so no statement can write, attach or reach another scope.
DESIGN.md sections 12 to 14.
"""
from __future__ import annotations

import fcntl
import hashlib
import json
import os
import sqlite3
import sys
import time
from collections.abc import Generator
from contextlib import contextmanager
from datetime import UTC
from pathlib import Path

from .read import words
from .tree import SCOPE, parse_at

SCHEMA = 1
INDEX = "index.sqlite"
LOCK = ".index.lock"
LOG = "messages.jsonl"
DEFAULT_LIMIT = 100
MAX_LIMIT = 500
QUERY_SECONDS = 2.0
MAX_VALUE = 16 * 1024 * 1024
PREVIEW = 160

DDL = f"""
CREATE TABLE meta(key TEXT PRIMARY KEY, value);
CREATE TABLE messages(seq INTEGER PRIMARY KEY, id TEXT NOT NULL, at TEXT NOT NULL, utc TEXT NOT NULL,
                      who TEXT NOT NULL, text TEXT NOT NULL, thread TEXT, scope TEXT NOT NULL, locator TEXT NOT NULL);
CREATE INDEX messages_thread ON messages(thread, seq);
CREATE VIRTUAL TABLE messages_fts USING fts5(text, who, thread, content='messages', content_rowid='seq',
                                             tokenize='unicode61');
CREATE VIEW sessions AS
  SELECT g.session, g.first_at, g.last_at, g.turn_count, g.first_seq, g.last_seq, substr(p.text, 1, {PREVIEW}) AS preview
  FROM (SELECT thread AS session, min(utc) AS first_at, max(utc) AS last_at, count(*) AS turn_count,
               min(seq) AS first_seq, max(seq) AS last_seq
        FROM messages GROUP BY thread) AS g
  JOIN messages AS p ON p.seq = g.first_seq;
PRAGMA user_version = {SCHEMA};
"""

READABLE = frozenset({"messages", "messages_fts", "sessions", "sqlite_schema", "sqlite_master"})
FUNCTIONS = frozenset("""
abs avg changes char coalesce concat concat_ws count format glob group_concat hex ifnull iif if instr length like
likelihood likely lower ltrim max min nullif octet_length printf quote replace round rtrim sign soundex string_agg
substr substring sum total trim typeof unhex unicode unlikely upper
date time datetime julianday unixepoch strftime timediff
acos acosh asin asinh atan atan2 atanh ceil ceiling cos cosh degrees exp floor ln log log10 log2 mod pi pow power
radians sin sinh sqrt tan tanh trunc
row_number rank dense_rank percent_rank cume_dist ntile lag lead first_value last_value nth_value
json json_array json_array_length json_extract json_group_array json_group_object json_object json_quote json_type
json_valid
match bm25 snippet highlight
""".split())


SQLITE_RECURSIVE = getattr(sqlite3, "SQLITE_RECURSIVE", 33)


class QueryError(ValueError):
    """A refused or failed L2 query: denied by the authorizer, more than one statement, timed out, or malformed."""


class Stale(Exception):
    """The index no longer matches its log and must be rebuilt."""


def clamp(limit: int | None, default: int = DEFAULT_LIMIT) -> int:
    return max(1, min(MAX_LIMIT, default if limit is None else int(limit)))


def utc(at: str) -> str:
    """`at` in UTC as `YYYY-MM-DDTHH:MM:SS.mmmZ`, so text order is time order."""
    t = parse_at(at).astimezone(UTC)
    return t.strftime("%Y-%m-%dT%H:%M:%S.") + f"{t.microsecond // 1000:03d}Z"


# writing the cache


def _meta(conn: sqlite3.Connection) -> dict:
    return dict(conn.execute("SELECT key, value FROM meta").fetchall())


def _sync(conn: sqlite3.Connection, log: Path, scope: str) -> int:
    """Append the log's complete lines past the indexed offset, in one transaction. Raises Stale on a mismatch."""
    meta = _meta(conn)
    offset, rows = int(meta.get("offset", 0)), int(meta.get("rows", 0))
    try:
        f = open(log, "rb")
    except FileNotFoundError:
        if rows:
            raise Stale("log missing") from None
        return 0
    with f:
        st = os.fstat(f.fileno())
        if rows and (meta.get("dev") != st.st_dev or meta.get("inode") != st.st_ino):
            raise Stale("log replaced")
        if st.st_size < offset:
            raise Stale("log shorter than the index")
        tail_len = int(meta.get("tail_len", 0))
        if tail_len:
            f.seek(offset - tail_len)
            if hashlib.sha256(f.read(tail_len)).hexdigest() != meta.get("tail_sha"):
                raise Stale("last indexed line changed")
        f.seek(offset)
        data = f.read()
    end = data.rfind(b"\n") + 1
    lines = data[:end].splitlines(keepends=True)
    if not lines and "offset" in meta:
        return 0
    conn.execute("BEGIN IMMEDIATE")
    try:
        added, pos, last = 0, offset, b""
        for raw in lines:
            pos += len(raw)
            if not raw.strip():
                continue
            m = json.loads(raw)
            if m.get("i") != rows + added:
                raise ValueError(f"{log}: message i={m.get('i')}, expected {rows + added}; the log is corrupt")
            thread = m.get("thread")
            thread = thread if thread is None or isinstance(thread, str) else str(thread)
            seq = rows + added
            conn.execute("INSERT INTO messages VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                         (seq, m["id"], m["at"], utc(m["at"]), m["who"], m["text"], thread, scope, f"{seq}+1"))
            conn.execute("INSERT INTO messages_fts(rowid, text, who, thread) VALUES (?, ?, ?, ?)",
                         (seq, m["text"], m["who"], thread))
            added += 1
            last = raw
        new = {"offset": pos, "rows": rows + added, "dev": st.st_dev, "inode": st.st_ino, "scope": scope}
        if last:
            new.update(tail_len=len(last), tail_sha=hashlib.sha256(last).hexdigest())
        conn.executemany("INSERT OR REPLACE INTO meta VALUES (?, ?)", new.items())
        conn.execute("COMMIT")
    except BaseException:
        conn.execute("ROLLBACK")
        raise
    return added


def _create(conn: sqlite3.Connection, log: Path, scope: str) -> int:
    conn.executescript(DDL)
    return _sync(conn, log, scope)


def _connect(path: str | Path, uri: bool = False) -> sqlite3.Connection:
    return sqlite3.connect(path, uri=uri, timeout=10, isolation_level=None, check_same_thread=False)


@contextmanager
def _locked(d: Path) -> Generator[None]:
    with open(d / LOCK, "a") as fh:
        fcntl.flock(fh, fcntl.LOCK_EX)
        yield


def refresh(store: str | os.PathLike, scope: str = "main", rebuild: bool = False) -> dict:
    """Bring `<store>/<scope>/index.sqlite` up to its log: append new lines, or rebuild whole when it does not match."""
    d = _scope_dir(store, scope)
    if not d.is_dir():
        raise FileNotFoundError(f"no scope directory {d}")
    path, log = d / INDEX, d / LOG
    with _locked(d):
        if not rebuild and path.exists():
            conn = None
            try:
                conn = _connect(path)
                if conn.execute("PRAGMA user_version").fetchone()[0] == SCHEMA:
                    added = _sync(conn, log, scope)
                    return {"scope": scope, "rows": int(_meta(conn).get("rows", 0)), "added": added, "rebuilt": False}
            except (sqlite3.DatabaseError, Stale, KeyError):
                pass
            finally:
                if conn is not None:
                    conn.close()
        tmp = d / (INDEX + ".tmp")
        tmp.unlink(missing_ok=True)
        conn = _connect(tmp)
        try:
            added = _create(conn, log, scope)
        finally:
            conn.close()
        Path(str(path) + "-journal").unlink(missing_ok=True)
        os.replace(tmp, path)
        return {"scope": scope, "rows": added, "added": added, "rebuilt": True}


# reading


def _authorizer(action: int, a1: str | None, a2: str | None, db: str | None, _inner: str | None) -> int:
    if action in (sqlite3.SQLITE_SELECT, SQLITE_RECURSIVE):
        return sqlite3.SQLITE_OK
    if action == sqlite3.SQLITE_READ:
        if db is None:  # a common table expression's own rows, never a stored table
            return sqlite3.SQLITE_OK
        if db == "main" and a1 and (a1 in READABLE or a1.startswith("messages_fts_")):
            return sqlite3.SQLITE_OK
    if action == sqlite3.SQLITE_FUNCTION and a2 and a2.lower() in FUNCTIONS:
        return sqlite3.SQLITE_OK
    if action == sqlite3.SQLITE_PRAGMA and (a1 or "").lower() == "data_version" and a2 is None:  # FTS5 reads it internally
        return sqlite3.SQLITE_OK
    return sqlite3.SQLITE_DENY


def _lock_down(conn: sqlite3.Connection) -> sqlite3.Connection:
    conn.execute("PRAGMA query_only = ON")
    conn.setlimit(sqlite3.SQLITE_LIMIT_ATTACHED, 0)
    conn.setlimit(sqlite3.SQLITE_LIMIT_LENGTH, MAX_VALUE)
    conn.set_authorizer(_authorizer)
    return conn


def _scope_dir(store: str | os.PathLike, scope: str) -> Path:
    if not SCOPE.match(scope):
        raise ValueError(f"bad scope {scope!r}")
    return Path(store) / scope


def _fresh(conn: sqlite3.Connection, log: Path) -> bool:
    """Whether the index holds the log to its last complete line."""
    try:
        if conn.execute("PRAGMA user_version").fetchone()[0] != SCHEMA:
            return False
        meta = _meta(conn)
        offset = int(meta.get("offset", 0))
        with open(log, "rb") as f:
            st = os.fstat(f.fileno())
            if int(meta.get("rows", 0)) and (meta.get("dev") != st.st_dev or meta.get("inode") != st.st_ino):
                return False
            tail_len = int(meta.get("tail_len", 0))
            f.seek(max(0, offset - tail_len))
            data = f.read()
        if len(data) < tail_len or hashlib.sha256(data[:tail_len]).hexdigest() != meta.get("tail_sha", hashlib.sha256(b"").hexdigest()):
            return False
        return b"\n" not in data[tail_len:]
    except FileNotFoundError:
        return not int(_meta(conn).get("rows", 0))
    except (sqlite3.DatabaseError, OSError, ValueError):
        return False


def open_index(store: str | os.PathLike, scope: str = "main", read_only: bool = False) -> sqlite3.Connection:
    """A locked-down connection to the scope's index, matching its log. Refreshes the on-disk index first when the
    scope directory is writable and `read_only` is false; otherwise never writes: an on-disk index that matches the log
    is opened read-only, else a private in-memory index is built from the log."""
    d = _scope_dir(store, scope)
    path, log = d / INDEX, d / LOG
    writable = d.is_dir() and not read_only and os.access(d, os.W_OK | os.X_OK)
    if writable:
        refresh(store, scope)
    if path.exists():
        try:
            conn = _connect(f"{path.resolve().as_uri()}?mode=ro", uri=True)
        except sqlite3.Error:
            if writable:
                raise
        else:
            if writable or _fresh(conn, log):  # just refreshed: a line appended since is simply not visible yet
                return _lock_down(conn)
            conn.close()
    if d.is_dir() and log.exists():
        print(f"continuity: index of {d} is missing or behind its log; using an in-memory index", file=sys.stderr)
    conn = _connect(":memory:")
    _create(conn, log, scope)
    return _lock_down(conn)


def _rows(conn: sqlite3.Connection, sql: str, params: tuple | dict = (), limit: int = DEFAULT_LIMIT) -> tuple[list[str], list[tuple], bool]:
    deadline = time.monotonic() + QUERY_SECONDS
    conn.set_progress_handler(lambda: 1 if time.monotonic() > deadline else 0, 1000)
    try:
        cur = conn.execute(sql, params)
        got = cur.fetchmany(limit + 1)
    except sqlite3.OperationalError as err:
        if "interrupted" in str(err):
            raise QueryError(f"query stopped after {QUERY_SECONDS:g} s") from None
        raise QueryError(str(err)) from None
    except (sqlite3.Warning, sqlite3.ProgrammingError) as err:
        msg = str(err)
        raise QueryError("one SQL statement at a time" if "one statement" in msg else msg) from None
    except sqlite3.DatabaseError as err:
        raise QueryError(str(err)) from None
    finally:
        conn.set_progress_handler(None, 0)
    cols = [c[0] for c in cur.description or ()]
    return cols, got[:limit], len(got) > limit


def query(conn: sqlite3.Connection, sql: str, limit: int | None = None) -> dict:
    """One read-only SQL statement: {columns, rows, truncated}. Bytes come back as hex."""
    if not sql.strip():
        raise QueryError("empty query")
    cols, rows, cut = _rows(conn, sql, (), clamp(limit))
    out = [[v.hex() if isinstance(v, bytes) else v for v in r] for r in rows]
    return {"columns": cols, "rows": out, "truncated": cut}


def sessions(conn: sqlite3.Connection, since: str | None = None, until: str | None = None,
             limit: int | None = None) -> list[dict]:
    """Sessions whose span overlaps [since, until], most recently active first."""
    s = utc(since) if since else None
    u = utc(until) if until else None
    n = clamp(limit)
    cols, rows, _ = _rows(conn, "SELECT * FROM sessions WHERE (:s IS NULL OR last_at >= :s) AND (:u IS NULL OR "
                                "first_at <= :u) ORDER BY last_at DESC, last_seq DESC LIMIT :n",
                          {"s": s, "u": u, "n": n + 1}, n)
    return [dict(zip(cols, r)) for r in rows]


def fts(conn: sqlite3.Connection, text: str, thread: str | None = None, limit: int | None = None) -> list[dict]:
    """Messages matching any of the query's words in their text, ranked by FTS5 bm25, with snippets and leaf refs."""
    terms = list(dict.fromkeys(words(text)))
    if not terms:
        return []
    match = "text : (" + " OR ".join('"' + t.replace('"', '""') + '"' for t in terms) + ")"
    n = clamp(limit, 8)
    cols, rows, _ = _rows(
        conn,
        "SELECT m.seq, m.id, m.at, m.who, m.thread, bm25(messages_fts) AS rank, "
        "snippet(messages_fts, 0, '[', ']', ' ... ', 24) AS snippet "
        "FROM messages_fts JOIN messages AS m ON m.seq = messages_fts.rowid "
        "WHERE messages_fts MATCH :q AND (:t IS NULL OR m.thread = :t) ORDER BY rank, m.seq DESC LIMIT :n",
        {"q": match, "t": thread, "n": n + 1}, n)
    out = []
    for r in rows:
        h = dict(zip(cols, r))
        h["score"] = round(-h.pop("rank"), 4)
        h["ref"] = f"{h['seq']}+1"
        out.append(h)
    return out


def read_range(conn: sqlite3.Connection, from_seq: int, to_seq: int, thread: str | None = None,
               limit: int | None = None) -> tuple[list[dict], bool]:
    """The verbatim messages with from_seq <= seq <= to_seq (and that thread), oldest first; whether the cap cut it."""
    n = clamp(limit)
    cols, rows, cut = _rows(conn, "SELECT seq, id, at, who, thread, text FROM messages WHERE seq BETWEEN :a AND :b "
                                  "AND (:t IS NULL OR thread = :t) ORDER BY seq LIMIT :n",
                            {"a": int(from_seq), "b": int(to_seq), "t": thread, "n": n + 1}, n)
    return [dict(zip(cols, r)) for r in rows], cut
