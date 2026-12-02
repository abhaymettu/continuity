"""continuity: one continuous memory of a long conversation.

  continuity ingest   --store DIR [--from PATH|-] [--scopes a,b | --scope S] [--withhold REGEX ...] [--withhold-client] [--since ISO] [--dry-run]
  continuity build    --store DIR [--scope S] [--cmd CMD] [--max-calls N] [--jobs N] [--views 96000,...] [--json]
  continuity view     --store DIR [--scope S] [--budget 96000] [--stats]
  continuity zoom     --store DIR [--scope S] START+N | MESSAGE-ID
  continuity search   --store DIR [--scope S] QUERY [--k 8] [--json]
  continuity stats    --store DIR [--scope S] [--json]
  continuity captures --store DIR [--limit 20] [--max-bytes 6000] [--all] [--json] [--mark-reviewed REF_OR_ID ...] [--mark-all-reviewed] [--by WHO] [--no-client-filter]

build without --cmd clips every node that does not fit (no model). With --cmd, the command gets the prompt on stdin
and prints the model's reply. Exit 75: another writer holds the lock. Readers and --dry-run never write.

CONTINUITY_WITHHOLD_PATTERNS (one regex per line, case-insensitive) is the withhold list that --withhold-client
applies on ingest and `captures` applies by default. --withhold-client with nothing configured refuses.
"""
from __future__ import annotations

import argparse
import json
import sys
from datetime import UTC, datetime

from . import read
from .adapter import (
    WITHHOLD_ENV,
    JsonlAdapter,
    SharedLogAdapter,
    _iter_source_records,
    apply_withhold,
    by_scope,
    configured_withhold,
    withhold_pattern,
)
from .build import build
from .captures import format_captures, list_captures, mark_reviewed
from .compactor import ClipCompactor, CommandCompactor, Compactor
from .tree import Busy, Tree, parse_at
from .view import update, view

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
    p.add_argument("--dry-run", action="store_true", help="validate, filter, and count duplicates without locking or writing")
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
    return ap


def stats(tree: Tree) -> dict:
    hows: dict[str, int] = {}
    for rec in tree.nodes.values():
        hows[rec["how"]] = hows.get(rec["how"], 0) + 1
    first = tree.messages[0]["at"] if tree.messages else None
    return {"scope": tree.scope, "messages": tree.count, "nodes": len(tree.nodes), "ready": len(tree.ready()),
            "how": hows, "first_at": first, "last_at": tree.last_at(), "built_at": tree.index.get("built_at"),
            "roots": [f"{i << l}+{1 << l}" for l, i in tree.roots()], "attempts": len(tree.index.get("attempts", {}))}


def _dry_run_counts(store: str, groups: dict[str, list[dict]]) -> tuple[dict[str, int], dict[str, int]]:
    would_add: dict[str, int] = {}
    skipped_dup: dict[str, int] = {}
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
        would_add[scope] = add_n
        skipped_dup[scope] = dup_n
    return would_add, skipped_dup


def _run_ingest(a: argparse.Namespace) -> int:
    patterns = list(a.withhold or [])
    if a.withhold_client:
        configured = configured_withhold()
        if configured is None:
            raise ValueError(f"--withhold-client needs {WITHHOLD_ENV} (one regex per line)")
        patterns.append(configured.pattern)
    withhold = withhold_pattern(patterns)
    source = sys.stdin if a.src == "-" else a.src

    if a.scope:
        adapter = SharedLogAdapter(source, scope=a.scope, withhold_pattern=withhold)
        rep = adapter.read(a.since)
        groups = {a.scope: rep.accepted} if rep.accepted else {}
        if a.dry_run:
            would_add, skipped_dup = _dry_run_counts(a.store, groups)
            out = {
                "dry_run": True,
                "scope": a.scope,
                "would_add": would_add,
                "skipped_duplicate": skipped_dup,
                "skipped_scope": rep.skipped_scope,
                "skipped_thread": rep.skipped_thread,
                "withheld_messages": rep.withheld_messages,
            }
            print(json.dumps(out, ensure_ascii=False))
            return 0
        added: dict[str, int] = {}
        for scope, msgs in sorted(groups.items()):
            with Tree(a.store, scope, write=True) as t:
                added[scope] = t.ingest(msgs)
        out = {
            "added": added,
            "skipped_scope": rep.skipped_scope,
            "skipped_thread": rep.skipped_thread,
            "withheld_messages": rep.withheld_messages,
        }
        print(json.dumps(out, ensure_ascii=False))
        return 0

    allowed = set(a.scopes.split(",")) if a.scopes else None
    if source is sys.stdin:
        records = JsonlAdapter(sys.stdin).messages(a.since)
    else:
        records = _iter_source_records(source, a.since)
    if withhold:
        if allowed is not None:  # count withholding only over the scopes taken
            records = (m for m in records if (m.get("scope") or "main") in allowed)
        wrep = apply_withhold(records, withhold)
        groups = by_scope(wrep.accepted, allowed)
        if a.dry_run:
            would_add, skipped_dup = _dry_run_counts(a.store, groups)
            print(json.dumps({
                "dry_run": True,
                "would_add": would_add,
                "skipped_duplicate": skipped_dup,
                "skipped_thread": wrep.skipped_thread,
                "withheld_messages": wrep.withheld_messages,
            }, ensure_ascii=False))
            return 0
        added = {}
        for scope, msgs in sorted(groups.items()):
            with Tree(a.store, scope, write=True) as t:
                added[scope] = t.ingest(msgs)
        print(json.dumps({
            "added": added,
            "skipped_thread": wrep.skipped_thread,
            "withheld_messages": wrep.withheld_messages,
        }, ensure_ascii=False))
        return 0
    groups = by_scope(records, allowed)
    if a.dry_run:
        would_add, skipped_dup = _dry_run_counts(a.store, groups)
        print(json.dumps({"dry_run": True, "would_add": would_add, "skipped_duplicate": skipped_dup}, ensure_ascii=False))
        return 0
    added = {}
    for scope, msgs in sorted(groups.items()):
        with Tree(a.store, scope, write=True) as t:
            added[scope] = t.ingest(msgs)
    print(json.dumps({"added": added}))
    return 0


def main(argv: list[str] | None = None) -> int:
    a = parser().parse_args(argv)
    try:
        if a.verb == "ingest":
            return _run_ingest(a)
        if a.verb == "build":
            budgets = [int(x) for x in a.views.split(",") if x.strip()]
            comp: Compactor = CommandCompactor(a.cmd, a.timeout) if a.cmd else ClipCompactor()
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
        if a.verb == "captures":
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
        t = Tree(a.store, a.scope)
        if a.verb == "view":
            text, st = view(t, a.budget)
            sys.stdout.write(text)
            if a.stats:
                print(json.dumps(st), file=sys.stderr)
            return 0
        if a.verb == "zoom":
            sys.stdout.write(read.zoom(t, a.target))
            return 0
        if a.verb == "search":
            hits = read.search(t, a.query, a.k)
            for h in hits:
                print(json.dumps(h, ensure_ascii=False) if a.json else f"{h['ref']} {h['at'][:16]} {h['who']}: {h['text']} [{h['id']}]")
            return 0
        if a.verb == "stats":
            st = stats(t)
            print(json.dumps(st) if a.json else "\n".join(f"{k}: {v}" for k, v in st.items()))
            return 0
    except Busy as err:
        print(f"continuity: busy, another writer holds {err}", file=sys.stderr)
        return 75
    except read.NotFound as err:
        print(f"continuity: {err}", file=sys.stderr)
        return 1
    except (ValueError, OSError) as err:
        print(f"continuity: {type(err).__name__}: {err}", file=sys.stderr)
        return 1
    return 2


if __name__ == "__main__":
    sys.exit(main())
