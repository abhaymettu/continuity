"""MCP server tests: the stdio JSON-RPC 2.0 handshake, the six tools end to end, errors, and the read-only flag."""
from __future__ import annotations

import io
import json
import os
import subprocess
import sys
from pathlib import Path

from continuity import Tree, index
from continuity.mcp import PROTOCOLS, TOOLS, Server

FIX = Path(__file__).parent / "fixtures" / "messages.jsonl"
SRC = str(Path(__file__).parents[1] / "src")


def store(tmp: Path) -> Path:
    with Tree(tmp, "main", write=True) as t:
        t.ingest(json.loads(x) for x in FIX.read_text().splitlines() if json.loads(x)["scope"] == "main")
    return tmp


def run(tmp: Path, messages: list, *flags: str) -> tuple[list[dict], str, int]:
    """Spawn `continuity mcp`, send the messages as lines, close stdin, return the reply lines, stderr, exit code."""
    lines = "".join((m if isinstance(m, str) else json.dumps(m)) + "\n" for m in messages)
    r = subprocess.run([sys.executable, "-m", "continuity.cli", "mcp", "--store", str(tmp), *flags], input=lines,
                       capture_output=True, text=True, timeout=60, check=False, env={**os.environ, "PYTHONPATH": SRC})
    return [json.loads(x) for x in r.stdout.splitlines()], r.stderr, r.returncode


def call(mid: int, name: str, args: dict) -> dict:
    return {"jsonrpc": "2.0", "id": mid, "method": "tools/call", "params": {"name": name, "arguments": args}}


# Claims C73 C75 C78
def test_stdio_handshake_and_all_six_tools(tmp_path):
    """Design 15: initialize, initialized notification (no reply), tools/list, every tool, over a real stdio process."""
    store(tmp_path)
    replies, err, code = run(tmp_path, [
        {"jsonrpc": "2.0", "id": 1, "method": "initialize",
         "params": {"protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "t", "version": "0"}}},
        {"jsonrpc": "2.0", "method": "notifications/initialized"},
        {"jsonrpc": "2.0", "id": 2, "method": "tools/list"},
        call(3, "memory_view", {"budget": 4000}),
        call(4, "memory_zoom", {"ref": "t0#1"}),
        call(5, "sessions_list", {}),
        call(6, "sessions_search", {"query": "quota batch", "limit": 3}),
        call(7, "sessions_read", {"from_seq": 0, "to_seq": 1}),
        call(8, "sessions_query", {"sql": "SELECT count(*) AS n FROM messages"}),
        {"jsonrpc": "2.0", "id": 9, "method": "ping"},
    ])
    assert code == 0 and "continuity mcp" in err
    by = {r["id"]: r for r in replies}
    assert sorted(by) == list(range(1, 10))  # the notification got no reply; stdout holds only JSON-RPC
    init = by[1]["result"]
    assert init["protocolVersion"] == "2025-06-18" and init["capabilities"] == {"tools": {"listChanged": False}}
    assert init["serverInfo"]["name"] == "continuity"
    assert [t["name"] for t in by[2]["result"]["tools"]] == [
        "memory_view", "memory_zoom", "sessions_list", "sessions_search", "sessions_read", "sessions_query"]
    text = {k: by[k]["result"]["content"][0]["text"] for k in range(3, 9)}
    assert all(by[k]["result"]["isError"] is False for k in range(3, 9))
    assert 0 < len(text[3].encode()) < 4000 and text[3].startswith("0+")
    assert "decided: keep going" in text[4]
    assert sum(s["turn_count"] for s in json.loads(text[5])) == 45
    hits = json.loads(text[6])
    assert hits and "[quota]" in hits[0]["snippet"] and hits[0]["ref"] == f"{hits[0]['seq']}+1"
    assert [m["seq"] for m in json.loads(text[7])["messages"]] == [0, 1]
    assert json.loads(text[8]) == {"columns": ["n"], "rows": [[45]], "truncated": False}
    assert by[9]["result"] == {}


# Claims C76 C77
def test_errors_are_json_rpc_codes_or_tool_errors_and_the_server_goes_on(tmp_path):
    """Design 15: -32700 bad JSON, -32600 not a request, -32601 unknown method, -32602 bad arguments, isError for a refusal."""
    store(tmp_path)
    replies, _, code = run(tmp_path, [
        "{not json",
        [1, 2],
        {"jsonrpc": "2.0", "id": 1, "method": "resources/list"},
        call(2, "nope", {}),
        call(3, "sessions_query", {}),
        call(4, "sessions_query", {"sql": 7}),
        call(5, "sessions_read", {"from_seq": 0, "to_seq": 1, "extra": True}),
        call(6, "sessions_query", {"sql": "DROP TABLE messages"}),
        call(7, "memory_zoom", {"ref": "999+1"}),
        call(8, "sessions_query", {"sql": "SELECT 1; SELECT 2"}),
        call(9, "sessions_query", {"sql": "SELECT count(*) FROM messages"}),
    ])
    assert code == 0
    assert replies[0] == {"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": "parse error"}}
    assert replies[1]["error"]["code"] == -32600
    by = {r["id"]: r for r in replies[2:]}
    assert by[1]["error"]["code"] == -32601
    assert all(by[k]["error"]["code"] == -32602 for k in (2, 3, 4, 5))
    for k in (6, 7, 8):
        assert by[k]["result"]["isError"] is True and by[k]["result"]["content"][0]["text"]
    assert "not authorized" in by[6]["result"]["content"][0]["text"]
    assert json.loads(by[9]["result"]["content"][0]["text"])["rows"] == [[45]]  # still serving after the refusals


def reply(s: Server, msg: dict) -> dict:
    out = s.handle(msg)
    assert out is not None
    return out


# Claims C74 C75
def test_protocol_version_echo_and_fallback(tmp_path):
    s = Server(str(tmp_path))
    for v in PROTOCOLS:
        assert reply(s, {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": v}})["result"]["protocolVersion"] == v
    r = reply(s, {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "1999-01-01"}})
    assert r["result"]["protocolVersion"] == PROTOCOLS[0]
    assert s.handle({"jsonrpc": "2.0", "method": "notifications/cancelled", "params": {}}) is None


# Claims C79
def test_read_only_server_writes_nothing(tmp_path):
    """Design 15: with --read-only the L2 tools build an in-memory index and the store is unchanged."""
    store(tmp_path)
    d = tmp_path / "main"
    before = {p.name: p.read_bytes() for p in d.iterdir()}
    replies, err, _ = run(tmp_path, [call(1, "sessions_search", {"query": "quota"}),
                                     call(2, "memory_view", {}), call(3, "sessions_list", {})], "--read-only")
    assert all(not r["result"]["isError"] for r in replies) and json.loads(replies[0]["result"]["content"][0]["text"])
    assert "in-memory index" in err
    assert {p.name: p.read_bytes() for p in d.iterdir()} == before and not (d / "index.sqlite").exists()


# Claims C78
def test_server_is_bound_to_one_scope(tmp_path):
    """Design 15: no tool takes a scope; a server for `shared` sees only shared rows."""
    store(tmp_path)
    with Tree(tmp_path, "shared", write=True) as t:
        t.ingest([{"id": "s1", "at": "2026-12-02T07:10:00Z", "who": "user", "text": "shared only", "thread": "x"}])
    assert all("scope" not in t["inputSchema"]["properties"] for t in TOOLS)
    s = Server(str(tmp_path), "shared")
    out = reply(s, call(1, "sessions_query", {"sql": "SELECT text FROM messages"}))
    assert json.loads(out["result"]["content"][0]["text"])["rows"] == [["shared only"]]
    assert reply(s, call(2, "sessions_query", {"sql": "SELECT 1", "scope": "main"}))["error"]["code"] == -32602


# Claims C73
def test_serve_loop_in_process_skips_blank_lines(tmp_path):
    out = io.StringIO()
    Server(str(tmp_path)).serve(io.StringIO('\n{"jsonrpc": "2.0", "id": 1, "method": "ping"}\n\n'), out)
    assert [json.loads(x) for x in out.getvalue().splitlines()] == [{"jsonrpc": "2.0", "id": 1, "result": {}}]
    assert index.MAX_LIMIT == 500


# Claims C76
def test_non_object_arguments_and_out_of_range_numbers_are_bad_params(tmp_path):
    s = Server(str(tmp_path))
    for bad in ([], "", 0, False):
        r = reply(s, {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "sessions_list", "arguments": bad}})
        assert r["error"]["code"] == -32602, bad
    assert reply(s, call(2, "memory_view", {"budget": 50}))["error"]["code"] == -32602
    assert reply(s, call(3, "sessions_list", {"limit": 0}))["error"]["code"] == -32602
    assert reply(s, call(4, "sessions_list", {}))["result"]["isError"] is False
