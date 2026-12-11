"""continuity: one continuous memory of a long conversation.

  continuity ingest   --store DIR [--from PATH|-] [--scopes a,b | --scope S] [--withhold REGEX ...] [--withhold-client] [--since ISO] [--dry-run]
  continuity build    --store DIR [--scope S] [--cmd CMD] [--max-calls N] [--jobs N] [--views 96000,...] [--json]
  continuity view     --store DIR [--scope S] [--budget 96000] [--stats]
  continuity zoom     --store DIR [--scope S] START+N | MESSAGE-ID
  continuity search   --store DIR [--scope S] QUERY [--k 8] [--json]
  continuity stats    --store DIR [--scope S] [--json]
  continuity captures --store DIR [--limit 20] [--max-bytes 6000] [--all] [--json] [--mark-reviewed REF_OR_ID ...] [--mark-all-reviewed] [--by WHO] [--no-client-filter]
  continuity index    --store DIR [--scope S] [--rebuild]
  continuity sessions --store DIR [--scope S] [--since ISO] [--until ISO] [--limit 100] [--read-only] [--json]
  continuity fts      --store DIR [--scope S] QUERY [--thread ID] [--limit 8] [--read-only] [--json]
  continuity read     --store DIR [--scope S] --from-seq A --to-seq B [--thread ID] [--read-only] [--json]
  continuity query    --store DIR [--scope S] "SELECT ..." [--limit 100] [--read-only] [--json]
  continuity mcp      --store DIR [--scope S] [--read-only]

build without --cmd clips every node that does not fit (no model). With --cmd, the command gets the prompt on stdin
and prints the model's reply. Exit 75: another writer holds the lock. Readers and --dry-run never write the logs.
sessions, fts, read, query and mcp read a derived SQLite FTS5 index (index.sqlite per scope) through read-only SQL;
they refresh it first when the scope is writable, and with --read-only (or a read-only store) never write at all.

CONTINUITY_WITHHOLD_PATTERNS (one regex per line, case-insensitive) is the withhold list that --withhold-client
applies on ingest and `captures` applies by default. --withhold-client with nothing configured refuses.
"""
from __future__ import annotations

import argparse
import json
import re
import sqlite3
import sys
from datetime import UTC, datetime

from . import events, index, mcp, read
from .adapter import (
    WITHHOLD_ENV,
    JsonlAdapter,
    SharedLogAdapter,
    _iter_source_records,
    apply_withhold,
    by_scope,
    configured_withhold,
    scope_of,
    withhold_pattern,
)
from .build import build
from .captures import format_captures, list_captures, mark_reviewed
from .compactor import ClipCompactor, CommandCompactor, Compactor
from .redact import redact_secrets
from .tree import Busy, Tree, parse_at, stamp
from .view import pointer_view, update, view

DEFAULT_BUDGET = 96_000


def _store_args(p: argparse.ArgumentParser, scope: bool = True) -> None:
    p.add_argument("--store", required=True)
    if scope:
        p.add_argument("--scope", default="main")


def parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(prog="continuity", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter,
                                 allow_abbrev=False)
    sub = ap.add_subparsers(dest="verb", required=True)
    p = sub.add_parser("ingest", allow_abbrev=False)
    _store_args(p, scope=False)
    p.add_argument("--from", dest="src", default="-")
    scope_group = p.add_mutually_exclusive_group()
    scope_group.add_argument("--scopes", help="comma-separated scopes to take; others are skipped (default: all)")
    scope_group.add_argument("--scope", help="single target scope (fail-closed explicit gating for `shared`)")
    p.add_argument("--withhold", action="append", metavar="REGEX",
                   help="skip matching threads/authors and withhold matching text (repeatable, case-insensitive)")
    p.add_argument("--withhold-client", action="store_true",
                   help=f"also apply the patterns in {WITHHOLD_ENV}; refuses when none are set")
    p.add_argument("--since")
    p.add_argument("--host-shard", dest="host_shard", help="append to host-scoped shard events.<host>.jsonl (lowercase ASCII)")
    p.add_argument("--dry-run", action="store_true", help="validate, filter, and count duplicates without locking or writing")
    p = sub.add_parser("merge-shards", allow_abbrev=False, help="merge events.<host>.jsonl shards into canonical scopes + FTS5")
    _store_args(p, scope=False)
    p.add_argument("--scopes", help="comma-separated scopes to merge (default: all)")
    p = sub.add_parser("build", allow_abbrev=False)
    _store_args(p)
    p.add_argument("--cmd", help="compactor command: prompt on stdin, model reply on stdout")
    p.add_argument("--timeout", type=float, default=600)
    p.add_argument("--max-calls", type=int)
    p.add_argument("--jobs", type=int, default=1, help="compactor calls at once")
    p.add_argument("--views", default=str(DEFAULT_BUDGET), help="budgets whose saved view build keeps")
    p.add_argument("--json", action="store_true")
    p = sub.add_parser("view", allow_abbrev=False)
    _store_args(p)
    p.add_argument("--budget", type=int, default=DEFAULT_BUDGET)
    p.add_argument("--mode", choices=("auto", "pointers", "tree"), default="auto")
    p.add_argument("--hours", type=float, default=24.0)
    p.add_argument("--stats", action="store_true", help="a JSON stats line on stderr")
    p = sub.add_parser("zoom", allow_abbrev=False)
    _store_args(p)
    p.add_argument("target")
    p = sub.add_parser("search", allow_abbrev=False)
    _store_args(p)
    p.add_argument("query")
    p.add_argument("--k", type=int, default=8)
    p.add_argument("--json", action="store_true")
    p = sub.add_parser("stats", allow_abbrev=False)
    _store_args(p)
    p.add_argument("--json", action="store_true")
    p = sub.add_parser("captures", allow_abbrev=False)
    _store_args(p, scope=False)
    p.add_argument("--limit", type=int, default=20)
    p.add_argument("--max-bytes", type=int, default=6000)
    p.add_argument("--all", dest="include_reviewed", action="store_true", help="include reviewed items")
    p.add_argument("--no-client-filter", action="store_true", help=f"do not filter by {WITHHOLD_ENV}")
    p.add_argument("--json", action="store_true")
    mark_group = p.add_mutually_exclusive_group()
    mark_group.add_argument("--mark-reviewed", nargs="+", metavar="REF_OR_ID",
                            help="mark one or more captures reviewed by ref or id")
    mark_group.add_argument("--mark-all-reviewed", action="store_true", help="mark all unreviewed captures reviewed")
    p.add_argument("--by", default="agent", help="reviewer tag recorded in capture-reviewed.jsonl")
    p = sub.add_parser("index", allow_abbrev=False, help="build or refresh the derived SQLite FTS5 index")
    _store_args(p)
    p.add_argument("--rebuild", action="store_true", help="rebuild it whole")
    ro = "never write the store: use a matching on-disk index or an in-memory one"
    p = sub.add_parser("sessions", allow_abbrev=False, help="sessions (threads) with turn counts and seq bounds")
    _store_args(p)
    p.add_argument("--since")
    p.add_argument("--until")
    p.add_argument("--limit", type=int, default=index.DEFAULT_LIMIT)
    p.add_argument("--read-only", action="store_true", help=ro)
    p.add_argument("--json", action="store_true")
    p = sub.add_parser("fts", allow_abbrev=False, help="FTS5 bm25 search over verbatim messages, with snippets")
    _store_args(p)
    p.add_argument("query")
    p.add_argument("--thread")
    p.add_argument("--limit", type=int, default=8)
    p.add_argument("--read-only", action="store_true", help=ro)
    p.add_argument("--json", action="store_true")
    p = sub.add_parser("read", allow_abbrev=False, help="verbatim messages in a seq range")
    _store_args(p)
    p.add_argument("--from-seq", type=int, required=True)
    p.add_argument("--to-seq", type=int, required=True)
    p.add_argument("--thread")
    p.add_argument("--read-only", action="store_true", help=ro)
    p.add_argument("--json", action="store_true")
    p = sub.add_parser("query", allow_abbrev=False, help="one read-only SQL statement over messages, messages_fts, sessions")
    _store_args(p)
    p.add_argument("sql")
    p.add_argument("--limit", type=int, default=index.DEFAULT_LIMIT)
    p.add_argument("--read-only", action="store_true", help=ro)
    p.add_argument("--json", action="store_true")
    p = sub.add_parser("mcp", allow_abbrev=False, help="MCP server over stdio (JSON-RPC 2.0)")
    _store_args(p)
    p.add_argument("--read-only", action="store_true", help=ro)
    return ap


def _refresh_after_ingest(store: str, added: dict[str, int]) -> None:
    """Keep each touched scope's derived index current. The index is a cache: a failure is noted, never fatal."""
    for scope, n in added.items():
        if n:
            try:
                index.refresh(store, scope)
            except (sqlite3.Error, OSError, ValueError) as err:
                print(f"continuity: index of scope {scope} not refreshed ({err}); the next reader rebuilds it",
                      file=sys.stderr)


def _run_l2(a: argparse.Namespace) -> int:
    if a.verb == "index":
        print(json.dumps(index.refresh(a.store, a.scope, rebuild=a.rebuild)))
        return 0
    conn = index.open_index(a.store, a.scope, read_only=a.read_only)
    try:
        if a.verb == "sessions":
            for s in index.sessions(conn, a.since, a.until, a.limit):
                print(json.dumps(s, ensure_ascii=False) if a.json else
                      f"{s['session'] or '-'}  {s['first_at'][:16]}..{s['last_at'][:16]}  {s['turn_count']} turns  "
                      f"seq {s['first_seq']}..{s['last_seq']}  | {' '.join(s['preview'].split())[:100]}")
        elif a.verb == "fts":
            for h in index.fts(conn, a.query, a.thread, a.limit):
                print(json.dumps(h, ensure_ascii=False) if a.json else
                      f"{h['ref']} {h['at'][:16]} {h['who']} ({h['thread'] or '-'}): {' '.join(h['snippet'].split())}")
        elif a.verb == "read":
            rows, cut = index.read_range(conn, a.from_seq, a.to_seq, a.thread, index.MAX_LIMIT)
            for m in rows:
                if a.json:
                    print(json.dumps(m, ensure_ascii=False))
                else:
                    sys.stdout.write(f"{m['seq']}+1 {stamp(m['at'])} {m['who']} [{m['id']}]:\n{m['text']}\n")
            if cut:
                print(f"continuity: cut at {index.MAX_LIMIT} messages; read on from seq {rows[-1]['seq'] + 1}",
                      file=sys.stderr)
        else:
            res = index.query(conn, a.sql, a.limit)
            if a.json:
                print(json.dumps(res, ensure_ascii=False))
            else:
                print("\t".join(res["columns"]))
                for r in res["rows"]:
                    print("\t".join("" if v is None else " ".join(str(v).split()) for v in r))
            if res["truncated"]:
                print(f"continuity: cut at {index.clamp(a.limit)} rows", file=sys.stderr)
    finally:
        conn.close()
    return 0


def stats(tree: Tree) -> dict:
    hows: dict[str, int] = {}
    for rec in tree.nodes.values():
        hows[rec["how"]] = hows.get(rec["how"], 0) + 1
    first = tree.messages[0]["at"] if tree.messages else None
    return {"scope": tree.scope, "messages": tree.count, "nodes": len(tree.nodes), "ready": len(tree.ready()),
            "how": hows, "first_at": first, "last_at": tree.last_at(), "built_at": tree.index.get("built_at"),
            "roots": [f"{i << l}+{1 << l}" for l, i in tree.roots()], "attempts": len(tree.index.get("attempts", {}))}


def _dry_run_counts(store: str, groups: dict[str, list[dict]]) -> tuple[dict[str, int], dict[str, int], int]:
    would_add: dict[str, int] = {}
    skipped_dup: dict[str, int] = {}
    redacted = 0
    for scope, msgs in sorted(groups.items()):
        t = Tree(store, scope, write=False)
        seen: set[str] = set()
        add_n = 0
        dup_n = 0
        for m in msgs:
            mid, text, who, at = m.get("id"), m.get("text"), m.get("who"), m.get("at")
            if not (isinstance(mid, str) and mid and isinstance(text, str) and isinstance(who, str) and isinstance(at, str)):
                raise ValueError(f"message needs string id, at, who, text: {str(m)[:200]}")
            parse_at(at)
            if mid in t.ids or mid in seen:
                dup_n += 1
                continue
            seen.add(mid)
            add_n += 1
            redacted += redact_secrets(text)[1]
        would_add[scope] = add_n
        skipped_dup[scope] = dup_n
    return would_add, skipped_dup, redacted


def _ingest_withhold(a: argparse.Namespace) -> re.Pattern[str] | None:
    """One pattern from --withhold plus, with --withhold-client, the configured patterns."""
    patterns = list(a.withhold or [])
    if a.withhold_client:
        configured = configured_withhold()
        if configured is None:
            raise ValueError(f"--withhold-client needs {WITHHOLD_ENV} (one regex per line)")
        patterns.append(configured.pattern)
    return withhold_pattern(patterns)


def _emit_ingest(a: argparse.Namespace, groups: dict[str, list[dict]], extra: dict, head: dict | None = None) -> int:
    """Report what a dry run would add, or ingest each scope's messages and report what was added."""
    if a.dry_run:
        would_add, skipped_dup, redacted = _dry_run_counts(a.store, groups)
        out = {"dry_run": True, **(head or {}), "would_add": would_add, "skipped_duplicate": skipped_dup, **extra}
    elif getattr(a, "host_shard", None):
        flat_recs = [dict(m, scope=sc) for sc, msgs in sorted(groups.items()) for m in msgs]
        res = events.append_events(a.store, flat_recs, host=a.host_shard)
        redacted = res.pop("redacted_secrets", 0)
        out = {**res, **extra}
    else:
        added: dict[str, int] = {}
        redacted = 0
        for scope, msgs in sorted(groups.items()):
            with Tree(a.store, scope, write=True) as t:
                added[scope] = t.ingest(msgs)
                redacted += t.redacted
        _refresh_after_ingest(a.store, added)
        out = {"added": added, **extra}
    if redacted:  # named only when it happened, so a clean ingest reports what it always did
        out["redacted_secrets"] = redacted
    print(json.dumps(out, ensure_ascii=False))
    return 0


def _run_ingest(a: argparse.Namespace) -> int:
    withhold = _ingest_withhold(a)
    source = sys.stdin if a.src == "-" else a.src

    if a.scope:
        rep = SharedLogAdapter(source, scope=a.scope, withhold_pattern=withhold).read(a.since)
        groups = {a.scope: rep.accepted} if rep.accepted else {}
        return _emit_ingest(a, groups, {"skipped_scope": rep.skipped_scope, "skipped_thread": rep.skipped_thread,
                                        "withheld_messages": rep.withheld_messages}, {"scope": a.scope})

    allowed = set(a.scopes.split(",")) if a.scopes else None
    records = JsonlAdapter(sys.stdin).messages(a.since) if source is sys.stdin else _iter_source_records(source, a.since)
    if not withhold:
        return _emit_ingest(a, by_scope(records, allowed), {})
    if allowed is not None:  # count withholding only over the scopes taken
        records = (m for m in records if scope_of(m) in allowed)
    wrep = apply_withhold(records, withhold)
    return _emit_ingest(a, by_scope(wrep.accepted, allowed),
                        {"skipped_thread": wrep.skipped_thread, "withheld_messages": wrep.withheld_messages})


def _run_build(a: argparse.Namespace) -> int:
    budgets = [int(x) for x in a.views.split(",") if x.strip()]
    comp: Compactor = CommandCompactor(a.cmd, a.timeout) if a.cmd is not None else ClipCompactor()
    with Tree(a.store, a.scope, write=True) as t:
        rep = build(t, comp, a.max_calls, jobs=max(1, a.jobs))
        for b in sorted(set(budgets) | {int(k) for k in t.index["views"]}):
            update(t, b)
        t.index["built_at"] = datetime.now(UTC).isoformat(timespec="seconds")
        t.save_index()
        out = {"scope": a.scope, "messages": t.count, "built": rep.counts, "calls": rep.calls,
               "stopped": rep.stopped, "ready": len(t.ready())}
        if a.json:
            out["new"] = rep.built
        print(json.dumps(out, ensure_ascii=False))
    return 0


def _run_captures(a: argparse.Namespace) -> int:
    pat = None if a.no_client_filter else configured_withhold()
    if a.mark_reviewed or a.mark_all_reviewed:
        res = mark_reviewed(a.store, a.mark_reviewed or (), by=a.by, mark_all=bool(a.mark_all_reviewed),
                            withhold_pattern=pat)
        if a.json:
            print(json.dumps(res, ensure_ascii=False))
        else:
            print(f"marked {res['marked_count']} reviewed; remaining: {res['remaining']}")
            if res["unknown"]:
                print("unknown: " + ", ".join(res["unknown"]), file=sys.stderr)
        return 0
    res = list_captures(a.store, limit=a.limit, max_bytes=a.max_bytes,
                        include_reviewed=a.include_reviewed, withhold_pattern=pat)
    if a.json:
        print(json.dumps(res, ensure_ascii=False))
    else:
        sys.stdout.write(format_captures(res))
    return 0


def _fts_fast_search(store: str, scope: str, query: str, k: int) -> list[dict] | None:
    """Fast <100ms FTS5-backed search returning verbatim message text when index.sqlite matches the log."""
    try:
        conn = index.open_index(store, scope, read_only=True)
    except (FileNotFoundError, sqlite3.Error, ValueError, OSError) as err:
        _ = err
        return None
    try:
        hits = index.fts(conn, query, None, k)
        if not hits:
            return None
        seqs = [int(h["seq"]) for h in hits]
        raw_map: dict[int, str] = {}
        for i in range(0, len(seqs), 500):
            chunk = seqs[i : i + 500]
            qmarks = ",".join("?" * len(chunk))
            raw_map.update(conn.execute(f"SELECT seq, text FROM messages WHERE seq IN ({qmarks})", chunk).fetchall())
    except (index.QueryError, sqlite3.Error) as err:
        print(f"continuity: fts fast-search fell back to linear scan ({err})", file=sys.stderr)
        return None
    finally:
        conn.close()
    out = []
    for h in hits:
        raw_text = " ".join(str(raw_map.get(int(h["seq"]), h.get("snippet") or "")).split())
        out.append({
            "ref": h["ref"],
            "id": h["id"],
            "at": h["at"],
            "who": h["who"],
            "score": round(abs(float(h.get("rank", 0.0))), 3),
            "text": raw_text[:300] + (" [...]" if len(raw_text) > 300 else ""),
        })
    return out


def _tree_is_frozen_or_empty(t: Tree) -> bool:
    if not t.nodes:
        return True
    max_covered = max((((i + 1) << l) - 1 for (l, i) in t.nodes), default=-1)
    return len(t.messages) > max_covered + 1


def _run_view_verb(t: Tree, a: argparse.Namespace) -> int:
    mode = getattr(a, "mode", "auto")
    use_pointers = mode == "pointers" or (mode == "auto" and _tree_is_frozen_or_empty(t) and a.budget <= 16_384)
    text, st = pointer_view(t, a.budget, hours=getattr(a, "hours", 24.0)) if use_pointers else view(t, a.budget)
    sys.stdout.write(text)
    if a.stats:
        print(json.dumps(st), file=sys.stderr)
    return 0


def _run_read(a: argparse.Namespace) -> int:
    """The read-only verbs over one tree: view, zoom, search, stats."""
    if a.verb == "search":
        fast = _fts_fast_search(a.store, a.scope, a.query, a.k)
        if fast is not None:
            for h in fast:
                print(json.dumps(h, ensure_ascii=False) if a.json else f"{h['ref']} {h['at'][:16]} {h['who']}: {h['text']} [{h['id']}]")
            return 0
    t = Tree(a.store, a.scope)
    if a.verb == "view":
        return _run_view_verb(t, a)
    if a.verb == "zoom":
        sys.stdout.write(read.zoom(t, a.target))
        return 0
    if a.verb == "search":
        for h in read.search(t, a.query, a.k):
            print(json.dumps(h, ensure_ascii=False) if a.json else f"{h['ref']} {h['at'][:16]} {h['who']}: {h['text']} [{h['id']}]")
        return 0
    if a.verb == "stats":
        st = stats(t)
        print(json.dumps(st) if a.json else "\n".join(f"{k}: {v}" for k, v in st.items()))
        return 0
    return 2


def main(argv: list[str] | None = None) -> int:
    a = parser().parse_args(argv)
    try:
        if a.verb == "ingest":
            return _run_ingest(a)
        if a.verb == "merge-shards":
            allowed = set(a.scopes.split(",")) if a.scopes else None
            print(json.dumps(events.merge_shards(a.store, scopes=allowed), ensure_ascii=False))
            return 0
        if a.verb == "mcp":
            return mcp.main(a.store, a.scope, a.read_only)
        if a.verb in ("index", "sessions", "fts", "read", "query"):
            return _run_l2(a)
        if a.verb == "build":
            return _run_build(a)
        if a.verb == "captures":
            return _run_captures(a)
        return _run_read(a)
    except Busy as err:
        print(f"continuity: busy, another writer holds {err}", file=sys.stderr)
        return 75
    except read.NotFound as err:
        print(f"continuity: {err}", file=sys.stderr)
        return 1
    except index.QueryError as err:
        print(f"continuity: query refused: {err}", file=sys.stderr)
        return 1
    except (ValueError, OSError, sqlite3.Error) as err:
        print(f"continuity: {type(err).__name__}: {err}", file=sys.stderr)
        return 1
    return 2


if __name__ == "__main__":
    sys.exit(main())
