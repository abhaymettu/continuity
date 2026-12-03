"""L2 tests: the derived SQLite FTS5 index, its sync and rebuild, the readers, read-only guarantees and the SQL authorizer."""
from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import stat
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from continuity import Tree, index, search, view, zoom
from continuity.cli import main as cli

FIX = Path(__file__).parent / "fixtures" / "messages.jsonl"


def msg(k: int, text: str, thread: str | None = "t1", at: datetime | None = None, scope: str = "main") -> dict:
    t = at or datetime(2026, 11, 20, 8, tzinfo=UTC) + timedelta(minutes=10 * k)
    return {"id": f"{scope}#{k}", "at": t.isoformat(), "who": "user" if k % 2 == 0 else "agent", "text": text,
            "thread": thread, "scope": scope}


def ingest(store: Path, rows: list[dict], scope: str = "main") -> int:
    with Tree(store, scope, write=True) as t:
        return t.ingest(rows)


def corpus(store: Path) -> Path:
    ingest(store, [
        msg(0, "decided: ship the parser rewrite on Thursday", "plan"),
        msg(1, "the parser rewrite needs a migration for old stores", "plan"),
        msg(2, "lunch order: noodles", "chat"),
        msg(3, "parser parser parser: benchmark shows a 3x speedup in the parser", "bench"),
        msg(4, "not shipping the cache layer; it failed the soak test", "plan"),
        msg(5, "Grüße aus Zürich: the café build is green", "chat"),
    ])
    return store


def snapshot(d: Path) -> dict[str, str]:
    return {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted(d.iterdir()) if p.is_file()}


# index shape and sync


# Claims C4 C49 C51 C52
def test_index_mirrors_the_log_with_locators_utc_and_sessions(tmp_path):
    """Design 12: one row per message, seq = i, locator seq+1, utc normalized; the sessions view aggregates threads."""
    corpus(tmp_path)
    conn = index.open_index(tmp_path)
    res = index.query(conn, "SELECT seq, id, locator, utc, thread, scope FROM messages ORDER BY seq")
    assert res["columns"] == ["seq", "id", "locator", "utc", "thread", "scope"]
    assert [r[0] for r in res["rows"]] == list(range(6))
    assert res["rows"][0][1:] == ["main#0", "0+1", "2026-11-20T08:00:00.000Z", "plan", "main"]
    s = {r["session"]: r for r in index.sessions(conn)}
    assert s["plan"]["turn_count"] == 3 and (s["plan"]["first_seq"], s["plan"]["last_seq"]) == (0, 4)
    assert s["plan"]["preview"].startswith("decided: ship the parser") and s["chat"]["turn_count"] == 2
    assert next(r["session"] for r in index.sessions(conn)) == "chat"  # most recently active first
    log = [json.loads(x) for x in (tmp_path / "main" / "messages.jsonl").read_text().splitlines()]
    rows, cut = index.read_range(conn, 0, 5)
    assert [r["text"] for r in rows] == [m["text"] for m in log] and not cut


# Claims C6 C49
def test_utc_orders_mixed_offsets():
    assert index.utc("2026-12-01T10:00:00+02:00") == "2026-12-01T08:00:00.000Z"
    assert index.utc("2026-12-01T08:00:00") == "2026-12-01T08:00:00.000Z"
    assert index.utc("2026-12-01T08:00:00.123456Z") == "2026-12-01T08:00:00.123Z"


# Claims C53
def test_refresh_appends_only_new_lines_and_skips_a_torn_tail(tmp_path):
    """Design 12: incremental sync by byte offset; a torn last line is not indexed until it is whole."""
    corpus(tmp_path)
    first = index.refresh(tmp_path)
    assert first["rows"] == 6
    assert index.refresh(tmp_path) == {"scope": "main", "rows": 6, "added": 0, "rebuilt": False}
    ingest(tmp_path, [msg(6, "a brand new zeppelin message")])
    assert index.refresh(tmp_path) == {"scope": "main", "rows": 7, "added": 1, "rebuilt": False}
    log = tmp_path / "main" / "messages.jsonl"
    with open(log, "a") as f:
        f.write('{"i": 7, "id": "torn", "at": "2026-11-21T00:00:00Z", "who": "x", "te')
    assert index.refresh(tmp_path)["added"] == 0
    assert index.fts(index.open_index(tmp_path), "zeppelin")[0]["seq"] == 6
    ingest(tmp_path, [msg(8, "after the tear")])  # the writer cuts the torn tail, then appends
    r = index.refresh(tmp_path)
    assert r["rows"] == 8 and not r["rebuilt"]
    assert index.query(index.open_index(tmp_path), "SELECT id FROM messages WHERE seq = 7")["rows"] == [["main#8"]]


# Claims C52 C54
@pytest.mark.parametrize("damage", ["deleted", "garbage", "schema", "replaced", "shorter", "rewritten"])
def test_index_rebuilds_when_missing_corrupt_or_mismatched(tmp_path, damage):
    """Design 12: a missing, unreadable, other-schema, or log-mismatched index is rebuilt whole and renamed into place."""
    corpus(tmp_path)
    index.refresh(tmp_path)
    d = tmp_path / "main"
    db, log = d / "index.sqlite", d / "messages.jsonl"
    lines = log.read_text().splitlines(keepends=True)
    if damage == "deleted":
        db.unlink()
    elif damage == "garbage":
        db.write_bytes(b"not a database" * 100)
        (d / "index.sqlite-journal").write_bytes(b"stale journal")
    elif damage == "schema":
        c = sqlite3.connect(db)
        c.execute("PRAGMA user_version = 99")
        c.close()
    elif damage == "replaced":
        tmp = d / "m.new"
        tmp.write_text("".join(lines))
        os.replace(tmp, log)
    elif damage == "shorter":
        log.write_text("".join(lines[:3]))
    elif damage == "rewritten":
        rec = json.loads(lines[-1])
        rec["text"] = "a different last line"
        log.write_text("".join(lines[:-1]) + json.dumps(rec) + "\n")
    r = index.refresh(tmp_path)
    assert r["rebuilt"] and r["rows"] == (3 if damage == "shorter" else 6)
    assert not (d / "index.sqlite.tmp").exists() and not (d / "index.sqlite-journal").exists()
    if damage == "rewritten":
        assert index.fts(index.open_index(tmp_path), "different")[0]["seq"] == 5


# Claims C53
def test_a_log_with_a_wrong_i_is_refused_not_indexed(tmp_path):
    d = tmp_path / "main"
    d.mkdir()
    (d / "messages.jsonl").write_text(json.dumps({"i": 3, "id": "a", "at": "2026-01-01T00:00:00Z", "who": "u",
                                                  "text": "x", "thread": None}) + "\n")
    with pytest.raises(ValueError, match="corrupt"):
        index.refresh(tmp_path)


# readers


# Claims C32 C50 C60
def test_fts_ranks_by_bm25_with_snippets_thread_filter_and_zoomable_refs(tmp_path):
    """Design 13: words OR-ed as phrases in the text column, bm25 order, [hit] snippets, refs that zoom to the message."""
    corpus(tmp_path)
    conn = index.open_index(tmp_path)
    hits = index.fts(conn, "the parser speedup")
    assert hits[0]["seq"] == 3 and hits[0]["ref"] == "3+1" and "[parser]" in hits[0]["snippet"]
    assert [h["score"] for h in hits] == sorted((h["score"] for h in hits), reverse=True)
    assert {h["seq"] for h in hits} == {0, 1, 3}
    assert zoom(Tree(tmp_path), hits[0]["ref"]).endswith("benchmark shows a 3x speedup in the parser\n")
    assert [h["seq"] for h in index.fts(conn, "parser", thread="plan")] == [0, 1]  # one hit each: the shorter wins
    assert index.fts(conn, "the and of") == []  # stop words only
    assert index.fts(conn, "user") == []  # the who column is not searched by fts
    assert [h["seq"] for h in index.fts(conn, "not")] == [4]
    assert [h["seq"] for h in index.fts(conn, "zürich café")] == [5]
    assert index.fts(conn, 'quote " NEAR( * col:') == []  # FTS5 syntax in plain words is inert
    assert search(Tree(tmp_path), "parser")[0]["ref"] == "3+1"  # L1 search unchanged


# Claims C51 C59
def test_sessions_filter_by_window_with_offsets(tmp_path):
    """Design 13: overlap window on UTC bounds; a time without an offset is UTC."""
    base = datetime(2026, 12, 1, tzinfo=UTC)
    ingest(tmp_path, [msg(0, "a", "early", base), msg(1, "b", "early", base + timedelta(hours=1)),
                      msg(2, "c", "late", base + timedelta(days=1)), msg(3, "d", None, base + timedelta(days=2))])
    conn = index.open_index(tmp_path)
    names = lambda **kw: [s["session"] for s in index.sessions(conn, **kw)]
    assert names() == [None, "late", "early"]
    assert names(since="2026-12-01T00:30:00Z") == [None, "late", "early"]
    assert names(since="2026-12-01T03:00:00+02:00") == [None, "late", "early"]  # 01:00Z, inclusive
    assert names(since="2026-12-01T03:30:00+02:00") == [None, "late"]
    assert names(until="2026-12-01T00:00:00") == ["early"]
    assert names(since="2026-12-02T00:00:00Z", until="2026-12-02T12:00:00Z") == ["late"]
    assert names(limit=1) == [None]


# Claims C61 C63 C70
def test_row_caps_default_and_clamp(tmp_path):
    """Design 13: --limit defaults to 100, is clamped to 1..500, and a cut is reported."""
    ingest(tmp_path, [msg(k, f"row {k}") for k in range(620)])
    conn = index.open_index(tmp_path)
    res = index.query(conn, "SELECT seq FROM messages")
    assert len(res["rows"]) == 100 and res["truncated"]
    assert len(index.query(conn, "SELECT seq FROM messages", limit=10_000)["rows"]) == 500
    assert len(index.query(conn, "SELECT seq FROM messages", limit=0)["rows"]) == 1
    assert index.query(conn, "SELECT seq FROM messages LIMIT 5", limit=10)["truncated"] is False
    rows, cut = index.read_range(conn, 0, 619, limit=500)
    assert len(rows) == 500 and cut and rows[-1]["seq"] == 499
    assert [r["seq"] for r in index.read_range(conn, 10, 12)[0]] == [10, 11, 12]
    assert len(index.sessions(conn, limit=9999)) == 1


# query safety


ATTACKS = [
    "INSERT INTO messages(seq, id, at, utc, who, text, scope, locator) VALUES (999, 'x', '', '', '', '', '', '')",
    "UPDATE messages SET text = 'pwned'",
    "DELETE FROM messages",
    "DROP TABLE messages",
    "DROP VIEW sessions",
    "CREATE TABLE t(x)",
    "CREATE TEMP TABLE t(x)",
    "CREATE TEMP VIEW v AS SELECT 1",
    "ALTER TABLE messages ADD COLUMN y",
    "ATTACH DATABASE 'other.sqlite' AS o",
    "ATTACH DATABASE ':memory:' AS o",
    "DETACH DATABASE main",
    "PRAGMA query_only = OFF",
    "PRAGMA writable_schema = ON",
    "PRAGMA journal_mode = WAL",
    "PRAGMA table_info(messages)",
    "SELECT * FROM pragma_table_info('messages')",
    "REINDEX",
    "ANALYZE",
    "VACUUM",
    "VACUUM INTO 'copy.sqlite'",
    "BEGIN",
    "SAVEPOINT s",
    "INSERT INTO messages_fts(messages_fts) VALUES ('delete-all')",
    "SELECT load_extension('evil')",
    "SELECT randomblob(1000)",
    "SELECT zeroblob(100000000)",
    "SELECT readfile('/etc/passwd')",
    "SELECT fts5_source_id()",
    "SELECT * FROM meta",
    "SELECT * FROM main.meta",
    "SELECT 1; DELETE FROM messages",
    "SELECT 1; SELECT 2",
    "",
    "not sql at all",
]


# Claims C64 C65 C66 C67 C68
@pytest.mark.parametrize("sql", ATTACKS)
def test_query_refuses_writes_attach_pragma_and_unsafe_functions(tmp_path, monkeypatch, sql):
    """Design 14: authorizer allowlist, one statement, length limit; the store is byte-identical afterwards."""
    monkeypatch.chdir(tmp_path)
    corpus(tmp_path)
    index.refresh(tmp_path)
    before = snapshot(tmp_path / "main")
    conn = index.open_index(tmp_path)
    with pytest.raises(index.QueryError):
        index.query(conn, sql)
    conn.close()
    assert snapshot(tmp_path / "main") == before
    assert not list(tmp_path.glob("*.sqlite"))


# Claims C62 C65
def test_query_allows_reads_ctes_windows_fts5_and_schema(tmp_path):
    corpus(tmp_path)
    conn = index.open_index(tmp_path)
    q = lambda sql: index.query(conn, sql)["rows"]
    assert q("SELECT count(*) FROM messages") == [[6]]
    assert q("WITH x AS (SELECT seq FROM messages WHERE thread = 'plan') SELECT count(*) FROM x") == [[3]]
    assert q("SELECT seq, row_number() OVER (PARTITION BY thread ORDER BY seq) FROM messages WHERE seq < 2") == [[0, 1], [1, 2]]
    assert q("SELECT rowid FROM messages_fts WHERE messages_fts MATCH 'NEAR(parser rewrite, 2)' ORDER BY rowid") == [[0], [1]]
    assert q("SELECT highlight(messages_fts, 0, '<', '>') FROM messages_fts WHERE messages_fts MATCH 'noodl*'") == [["lunch order: <noodles>"]]
    assert q("SELECT rowid FROM messages_fts WHERE messages_fts MATCH 'who: agent' ORDER BY rowid") == [[1], [3], [5]]
    assert q("SELECT session, turn_count FROM sessions WHERE session = 'bench'") == [["bench", 1]]
    assert ["sessions"] in q("SELECT name FROM sqlite_schema WHERE type = 'view'")
    try:  # past the 16 MB value limit: NULL or "too big", by SQLite build; never a 100 MB value
        assert q("SELECT length(printf('%.*c', 100000000, 'x'))") == [[None]]
    except index.QueryError as err:
        assert "too big" in str(err)
    assert q("SELECT json_extract('{\"a\": 2}', '$.a'), date('2026-12-03T10:00:00Z'), upper('x')") == [[2, "2026-12-03", "X"]]


# Claims C69
def test_runaway_query_stops_at_the_timeout(tmp_path):
    """Design 14: a progress handler interrupts a statement after 2.0 s."""
    corpus(tmp_path)
    conn = index.open_index(tmp_path)
    t0 = time.monotonic()
    with pytest.raises(index.QueryError, match="stopped"):
        index.query(conn, "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c) SELECT count(*) FROM c")
    assert time.monotonic() - t0 < index.QUERY_SECONDS + 2
    assert index.query(conn, "SELECT count(*) FROM messages")["rows"] == [[6]]  # the connection still works


# Claims C72
def test_a_scope_query_never_sees_another_scope(tmp_path):
    """Design 14: each scope has its own file; attaching is impossible."""
    ingest(tmp_path, [msg(0, "main secret plan", scope="main")], "main")
    ingest(tmp_path, [msg(0, "shared standup note", scope="shared")], "shared")
    shared = index.open_index(tmp_path, "shared")
    assert index.query(shared, "SELECT text, scope FROM messages")["rows"] == [["shared standup note", "shared"]]
    assert index.fts(shared, "secret") == [] and index.fts(index.open_index(tmp_path), "secret")
    with pytest.raises(index.QueryError):
        index.query(shared, f"ATTACH DATABASE '{tmp_path / 'main' / 'index.sqlite'}' AS m")
    with pytest.raises(ValueError):
        index.open_index(tmp_path, "../main")


# read-only guarantees


# Claims C58
def test_l1_readers_never_create_or_open_the_index(tmp_path):
    """Design 13: view, zoom, search and stats leave no index behind."""
    corpus(tmp_path)
    s = str(tmp_path)
    view(Tree(tmp_path), 4000)
    zoom(Tree(tmp_path), "0+1")
    search(Tree(tmp_path), "parser")
    assert cli(["stats", "--store", s]) == 0 and cli(["view", "--store", s]) == 0 and cli(["zoom", "--store", s, "0+1"]) == 0
    assert not (tmp_path / "main" / "index.sqlite").exists()


# Claims C57
def test_read_only_flag_never_writes_and_reads_a_stale_index_in_memory(tmp_path, capsys):
    """Design 13: --read-only uses a matching on-disk index, else a private in-memory one; the store is unchanged."""
    corpus(tmp_path)
    index.refresh(tmp_path)
    ingest(tmp_path, [msg(6, "zeppelin arrives late")])  # the on-disk index is now behind (ingest via Tree, no refresh)
    before = snapshot(tmp_path / "main")
    capsys.readouterr()
    assert cli(["fts", "--store", str(tmp_path), "zeppelin", "--read-only", "--json"]) == 0
    out = capsys.readouterr()
    assert json.loads(out.out)["seq"] == 6 and "in-memory index" in out.err
    assert snapshot(tmp_path / "main") == before
    index.refresh(tmp_path)
    before = snapshot(tmp_path / "main")
    assert cli(["sessions", "--store", str(tmp_path), "--read-only"]) == 0
    assert "in-memory" not in capsys.readouterr().err and snapshot(tmp_path / "main") == before


# Claims C56 C57
def test_a_read_only_store_is_queried_without_any_write(tmp_path, capsys):
    """Design 13: an unwritable scope directory is read; no file is created or changed."""
    corpus(tmp_path)
    d = tmp_path / "main"
    before = {p.name: p.stat().st_mtime_ns for p in d.iterdir()}
    for p in d.iterdir():
        p.chmod(stat.S_IRUSR)
    d.chmod(stat.S_IRUSR | stat.S_IXUSR)
    try:
        if os.access(d, os.W_OK):
            pytest.skip("running as a user that ignores permissions")
        s = str(tmp_path)
        assert cli(["fts", "--store", s, "parser", "--json"]) == 0
        assert json.loads(capsys.readouterr().out.splitlines()[0])["seq"] == 3
        assert cli(["query", "--store", s, "SELECT count(*) FROM messages"]) == 0
        assert capsys.readouterr().out.splitlines()[1] == "6"
        assert cli(["read", "--store", s, "--from-seq", "2", "--to-seq", "2"]) == 0
        assert "lunch order: noodles" in capsys.readouterr().out
    finally:
        d.chmod(stat.S_IRWXU)
        for p in d.iterdir():
            p.chmod(stat.S_IRUSR | stat.S_IWUSR)
    assert {p.name: p.stat().st_mtime_ns for p in d.iterdir()} == before


# Claims C58
def test_a_missing_scope_reads_empty_and_creates_nothing(tmp_path):
    conn = index.open_index(tmp_path, "nobody")
    assert index.query(conn, "SELECT count(*) FROM messages")["rows"] == [[0]]
    assert index.sessions(conn) == [] and not (tmp_path / "nobody").exists()


# CLI


# Claims C42 C48 C55 C56 C61 C62 C71
def test_cli_l2_end_to_end(tmp_path, capsys):
    """Design 11: ingest keeps the index current; index, sessions, fts, read and query print text or JSON."""
    s = str(tmp_path)
    assert cli(["ingest", "--store", s, "--from", str(FIX), "--scopes", "main"]) == 0
    capsys.readouterr()
    assert (tmp_path / "main" / "index.sqlite").exists()
    assert cli(["index", "--store", s]) == 0
    assert json.loads(capsys.readouterr().out) == {"scope": "main", "rows": 45, "added": 0, "rebuilt": False}
    assert cli(["index", "--store", s, "--rebuild"]) == 0 and json.loads(capsys.readouterr().out)["rebuilt"]
    assert cli(["sessions", "--store", s, "--json"]) == 0
    rows = [json.loads(x) for x in capsys.readouterr().out.splitlines()]
    assert sum(r["turn_count"] for r in rows) == 45
    assert cli(["fts", "--store", s, "quota batch", "--json"]) == 0
    hit = json.loads(capsys.readouterr().out.splitlines()[0])
    assert "[quota]" in hit["snippet"] and hit["ref"] == f"{hit['seq']}+1"
    assert cli(["read", "--store", s, "--from-seq", "0", "--to-seq", "0"]) == 0
    assert "decided: keep going" in capsys.readouterr().out
    assert cli(["query", "--store", s, "SELECT count(*) AS n FROM messages", "--json"]) == 0
    assert json.loads(capsys.readouterr().out) == {"columns": ["n"], "rows": [[45]], "truncated": False}
    assert cli(["query", "--store", s, "DELETE FROM messages"]) == 1
    assert "query refused" in capsys.readouterr().err
    with pytest.raises(SystemExit):  # flags are never abbreviated
        cli(["fts", "--store", s, "x", "--read-on"])


# Claims C48
def test_ingest_survives_an_index_failure(tmp_path, capsys, monkeypatch):
    """Design 11: the index is a cache; a failed refresh is noted and the ingest still succeeds."""
    def boom(*_a, **_k):
        raise sqlite3.OperationalError("disk I/O error")
    monkeypatch.setattr(index, "refresh", boom)
    assert cli(["ingest", "--store", str(tmp_path), "--from", str(FIX), "--scopes", "main"]) == 0
    out = capsys.readouterr()
    assert json.loads(out.out) == {"added": {"main": 45}} and "not refreshed" in out.err
    monkeypatch.undo()
    assert index.fts(index.open_index(tmp_path), "quota")  # the next reader rebuilds it


# Claims C1
def test_runtime_is_standard_library_only():
    """No runtime dependency is declared and every import in the package is the standard library or the package."""
    import ast
    import sys
    import tomllib
    root = Path(__file__).resolve().parents[1]
    assert tomllib.loads((root / "pyproject.toml").read_text())["project"]["dependencies"] == []
    bad = []
    for f in (root / "src" / "continuity").glob("*.py"):
        for node in ast.walk(ast.parse(f.read_text())):
            names = [a.name for a in node.names] if isinstance(node, ast.Import) else \
                [node.module or ""] if isinstance(node, ast.ImportFrom) and not node.level else []
            bad += [f"{f.name}: {n}" for n in names if n.split(".")[0] not in sys.stdlib_module_names | {"__future__"}]
    assert not bad, bad


# Claims C52 C56 C64
def test_index_meta_and_the_reader_connection_is_read_only_twice(tmp_path):
    """user_version and meta hold the log's identity; past the authorizer, the connection itself refuses writes."""
    corpus(tmp_path)
    index.refresh(tmp_path)
    raw = sqlite3.connect(tmp_path / "main" / "index.sqlite")
    assert raw.execute("PRAGMA user_version").fetchone()[0] == index.SCHEMA
    meta = dict(raw.execute("SELECT key, value FROM meta").fetchall())
    raw.close()
    log = tmp_path / "main" / "messages.jsonl"
    st, last = log.stat(), log.read_bytes().splitlines(keepends=True)[-1]
    assert (meta["dev"], meta["inode"], meta["offset"], meta["rows"]) == (st.st_dev, st.st_ino, st.st_size, 6)
    assert meta["tail_sha"] == hashlib.sha256(last).hexdigest()
    conn = index.open_index(tmp_path)
    conn.set_authorizer(None)  # strip the first guard: query_only and mode=ro still refuse
    assert conn.execute("PRAGMA query_only").fetchone()[0] == 1
    with pytest.raises(sqlite3.OperationalError, match="readonly|read-only"):
        conn.execute("DELETE FROM messages")
    conn.execute("PRAGMA query_only = OFF")
    with pytest.raises(sqlite3.OperationalError, match="readonly"):
        conn.execute("DELETE FROM messages")


# Claims C5
def test_scope_names_with_a_trailing_newline_are_refused(tmp_path):
    for bad in ("main\n", "a" * 32 + "\n"):
        with pytest.raises(ValueError):
            Tree(tmp_path, bad, write=True)
        with pytest.raises(ValueError):
            index.open_index(tmp_path, bad)
    assert not list(tmp_path.iterdir())


# Claims C57 C65
def test_read_only_falls_back_when_the_index_cannot_be_opened_and_pragma_case_is_ignored(tmp_path):
    corpus(tmp_path)
    index.refresh(tmp_path)
    db = tmp_path / "main" / "index.sqlite"
    db.chmod(0)
    try:
        if os.access(db, os.R_OK):
            pytest.skip("running as a user that ignores permissions")
        assert index.fts(index.open_index(tmp_path, read_only=True), "parser")[0]["seq"] == 3
    finally:
        db.chmod(stat.S_IRUSR | stat.S_IWUSR)
    assert index._authorizer(19, "DATA_VERSION", None, "main", None) == sqlite3.SQLITE_OK
    assert "json_each" not in index.FUNCTIONS and "json_tree" not in index.FUNCTIONS
