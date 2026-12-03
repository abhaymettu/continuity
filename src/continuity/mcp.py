"""A Model Context Protocol server over stdio, standard library only (DESIGN.md section 15).

JSON-RPC 2.0, one message per line. Bound to one store and one scope; six tools: the L1 view and zoom, and the L2
session list, full-text search, verbatim read and read-only SQL. Logs go to stderr, never stdout.
"""
from __future__ import annotations

import json
import sqlite3
import sys
from typing import IO, Any

from . import index, read
from .tree import Tree
from .view import view

PROTOCOLS = ("2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05")  # newest first
VIEW_BUDGET = 32_000


def _version() -> str:
    try:
        from importlib.metadata import version
        return version("continuity")
    except Exception:  # noqa: BLE001  (not installed: running from a checkout)
        return "0"


def _schema(props: dict[str, dict], required: tuple[str, ...] = ()) -> dict:
    return {"type": "object", "properties": props, "required": list(required), "additionalProperties": False}


_LIMIT = {"type": "integer", "minimum": 1, "maximum": index.MAX_LIMIT}
_THREAD = {"type": "string", "description": "only this session (thread id)"}
TOOLS: list[dict[str, Any]] = [
    {"name": "memory_view",
     "description": "The whole conversation as one-line summaries, oldest first, under a byte budget: recent turns at "
                    "full resolution, older spans folded. Each line starts with `start+n`, a ref for memory_zoom.",
     "inputSchema": _schema({"budget": {"type": "integer", "minimum": 256, "description": f"bytes (default {VIEW_BUDGET})"}})},
    {"name": "memory_zoom",
     "description": "Open a view line: `start+n` gives its two halves; `i+1` (or a message id) gives message i verbatim.",
     "inputSchema": _schema({"ref": {"type": "string", "description": "start+n, or a message id"}}, ("ref",))},
    {"name": "sessions_list",
     "description": "Sessions (threads) with turn counts, UTC date range and seq bounds, most recently active first.",
     "inputSchema": _schema({"since": {"type": "string", "description": "ISO time; sessions active at or after it"},
                             "until": {"type": "string", "description": "ISO time; sessions begun at or before it"},
                             "limit": _LIMIT})},
    {"name": "sessions_search",
     "description": "Full-text search (SQLite FTS5, bm25) over every verbatim message. Returns snippets with hits in "
                    "[ ], the session, seq, and ref (`seq+1`) for memory_zoom or sessions_read.",
     "inputSchema": _schema({"query": {"type": "string"}, "thread": _THREAD, "limit": _LIMIT}, ("query",))},
    {"name": "sessions_read",
     "description": "Verbatim messages from_seq..to_seq inclusive, oldest first (at most 500).",
     "inputSchema": _schema({"from_seq": {"type": "integer", "minimum": 0}, "to_seq": {"type": "integer", "minimum": 0},
                             "thread": _THREAD}, ("from_seq", "to_seq"))},
    {"name": "sessions_query",
     "description": "One read-only SQL SELECT over messages(seq, id, at, utc, who, text, thread, scope, locator), "
                    "messages_fts (FTS5: text, who, thread; MATCH, bm25, snippet, highlight) and sessions(session, "
                    "first_at, last_at, turn_count, first_seq, last_seq, preview). Writes, ATTACH and PRAGMA are "
                    "refused; 2 s limit; at most `limit` rows (default 100, max 500).",
     "inputSchema": _schema({"sql": {"type": "string"}, "limit": _LIMIT}, ("sql",))},
]
_PROPS: dict[str, dict[str, Any]] = {t["name"]: t["inputSchema"] for t in TOOLS}


class BadParams(ValueError):
    pass


def _check(name: str, args: Any) -> dict:
    schema = _PROPS[name]
    if not isinstance(args, dict):
        raise BadParams("arguments must be an object")
    extra = set(args) - set(schema["properties"])
    missing = [k for k in schema["required"] if k not in args]
    if extra or missing:
        raise BadParams(f"unknown {sorted(extra)}" if extra else f"missing {missing}")
    for k, v in args.items():
        prop = schema["properties"][k]
        ok = isinstance(v, str) if prop["type"] == "string" else isinstance(v, int) and not isinstance(v, bool)
        if not ok:
            raise BadParams(f"{k} must be a {prop['type']}")
        if isinstance(v, int) and not prop.get("minimum", v) <= v <= prop.get("maximum", v):
            raise BadParams(f"{k} must be within {prop.get('minimum')}..{prop.get('maximum')}")
    return args


class Server:
    def __init__(self, store: str, scope: str = "main", read_only: bool = False):
        self.store, self.scope, self.read_only = store, scope, read_only

    def call(self, name: str, a: dict) -> str:
        if name == "memory_view":
            return view(Tree(self.store, self.scope), a.get("budget", VIEW_BUDGET))[0]
        if name == "memory_zoom":
            return read.zoom(Tree(self.store, self.scope), a["ref"])
        conn = index.open_index(self.store, self.scope, read_only=self.read_only)
        try:
            if name == "sessions_list":
                res: Any = index.sessions(conn, a.get("since"), a.get("until"), a.get("limit"))
            elif name == "sessions_search":
                res = index.fts(conn, a["query"], a.get("thread"), a.get("limit"))
            elif name == "sessions_read":
                rows, cut = index.read_range(conn, a["from_seq"], a["to_seq"], a.get("thread"), index.MAX_LIMIT)
                res = {"messages": rows, "truncated": cut}
            else:
                res = index.query(conn, a["sql"], a.get("limit"))
        finally:
            conn.close()
        return json.dumps(res, ensure_ascii=False)

    def handle(self, msg: Any) -> dict | None:
        """The reply to one JSON-RPC message, or None for a notification."""
        if not isinstance(msg, dict) or msg.get("jsonrpc") != "2.0" or not isinstance(msg.get("method"), str):
            return _error(msg.get("id") if isinstance(msg, dict) else None, -32600, "invalid request")
        if "id" not in msg:
            return None
        mid, method, params = msg["id"], msg["method"], msg.get("params") or {}
        if method == "initialize":
            asked = params.get("protocolVersion") if isinstance(params, dict) else None
            return _result(mid, {"protocolVersion": asked if asked in PROTOCOLS else PROTOCOLS[0],
                                 "capabilities": {"tools": {"listChanged": False}},
                                 "serverInfo": {"name": "continuity", "version": _version()}})
        if method == "ping":
            return _result(mid, {})
        if method == "tools/list":
            return _result(mid, {"tools": TOOLS})
        if method == "tools/call":
            name = params.get("name") if isinstance(params, dict) else None
            if not isinstance(name, str) or name not in _PROPS:
                return _error(mid, -32602, f"unknown tool {name!r}")
            try:
                args = _check(name, params.get("arguments", {}))
            except BadParams as err:
                return _error(mid, -32602, f"{name}: {err}")
            try:
                text, failed = self.call(name, args), False
            except (index.QueryError, read.NotFound, ValueError, OSError, sqlite3.Error) as err:
                text, failed = str(err), True
            return _result(mid, {"content": [{"type": "text", "text": text}], "isError": failed})
        return _error(mid, -32601, f"method not found: {method}")

    def serve(self, stdin: IO[str], stdout: IO[str]) -> int:
        for raw in stdin:
            if not raw.strip():
                continue
            try:
                msg = json.loads(raw)
            except ValueError:
                reply: dict | None = _error(None, -32700, "parse error")
            else:
                reply = self.handle(msg)
            if reply is not None:
                stdout.write(json.dumps(reply, ensure_ascii=False) + "\n")
                stdout.flush()
        return 0


def _result(mid: Any, result: dict) -> dict:
    return {"jsonrpc": "2.0", "id": mid, "result": result}


def _error(mid: Any, code: int, message: str) -> dict:
    return {"jsonrpc": "2.0", "id": mid, "error": {"code": code, "message": message}}


def main(store: str, scope: str = "main", read_only: bool = False) -> int:
    print(f"continuity mcp: store {store}, scope {scope}{', read-only' if read_only else ''}", file=sys.stderr)
    return Server(store, scope, read_only).serve(sys.stdin, sys.stdout)
