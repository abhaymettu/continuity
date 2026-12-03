"""continuity tests: tree shape, view budget and stability, zoom round trip, crash resume, scopes, compactor rules."""
from __future__ import annotations

import itertools
import json
import os
import stat
import subprocess
import sys
from collections import Counter
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from continuity import NODE, Busy, ClipCompactor, Tree, Unavailable, build, search, view, zoom
from continuity.adapter import JsonlAdapter, by_scope
from continuity.cli import main as cli
from continuity.compactor import CommandCompactor, Item, parse
from continuity.tree import flat, nbytes, parse_ref, ref, span
from continuity.view import update

FIX = Path(__file__).parent / "fixtures" / "messages.jsonl"


class Fake:
    """Deterministic compactor: 'S<ref>:' plus the input's first 60 characters. Counts calls; can fail on demand."""

    def __init__(self, fail_at: int | None = None, exc: type[BaseException] = Unavailable, long: bool = False,
                 refuse: set[str] | None = None):
        self.calls = 0
        self.fail_at, self.exc, self.long, self.refuse = fail_at, exc, long, refuse or set()

    def summarize_batch(self, items: list[Item], context: str) -> list[str | None]:
        self.calls += 1
        if self.fail_at is not None and self.calls >= self.fail_at:
            raise self.exc("down")
        out: list[str | None] = []
        for it in items:
            if it.ref in self.refuse:
                out.append(None)
            elif self.long and not it.note:
                out.append("x" * (NODE + 50))
            else:
                out.append(f"S{it.ref}:" + " ".join(it.input.split())[:60])
        return out


def msgs(n: int, scope: str = "main", start: datetime | None = None, long_every: int = 3) -> list[dict]:
    t = start or datetime(2026, 11, 20, 8, tzinfo=UTC)
    out = []
    for k in range(n):
        who = "user" if k % 2 == 0 else "agent"
        body = f"m{k} unique-{scope}-{k} " + ("detail " * (120 if long_every and k % long_every == 1 else 3))
        out.append({"id": f"{scope}#{k}", "at": (t + timedelta(minutes=37 * k)).isoformat(), "who": who,
                    "text": body, "thread": "th", "scope": scope})
    return out


def store_with(tmp: Path, n: int, comp=None, scope: str = "main") -> Path:
    with Tree(tmp, scope, write=True) as t:
        t.ingest(msgs(n, scope))
        build(t, comp or Fake())
        t.save_index()
    return tmp


def nodes_log(store: Path, scope: str = "main") -> list[tuple[int, int]]:
    p = store / scope / "nodes.jsonl"
    return [(r["l"], r["i"]) for r in map(json.loads, p.read_text().splitlines())]


# tree shape


# Claims C9 C10 C11
def test_tree_shape_every_complete_node_built_once(tmp_path):
    n = 37
    store_with(tmp_path, n)
    t = Tree(tmp_path)
    want = {(l, i) for l in range(n.bit_length()) for i in range(n >> l)}
    assert set(t.nodes) == want
    assert max(Counter(nodes_log(tmp_path)).values()) == 1
    for (l, i), rec in t.nodes.items():
        assert nbytes(rec["text"]) <= NODE
        if l > 0 and rec["how"] == "fit":
            left, right = t.text(l - 1, 2 * i), t.text(l - 1, 2 * i + 1)
            assert left is not None and right is not None
            assert rec["text"] == flat(left + " " + right)
    assert [ref(*r) for r in t.roots()] == ["0+32", "32+4", "36+1"]


# Claims C12
def test_short_messages_fit_without_a_call(tmp_path):
    comp = Fake()
    with Tree(tmp_path, write=True) as t:
        t.ingest(msgs(8, long_every=0))  # every message short
        build(t, comp)
        assert all(rec["how"] == "fit" for (l, _), rec in t.nodes.items() if l == 0)
        assert t.nodes[(0, 0)]["text"].startswith("user: m0 ")


# Claims C11
def test_ref_parsing():
    assert parse_ref("8+4") == (2, 2)
    assert parse_ref("5+1") == (0, 5)
    assert parse_ref("6+4") is None and parse_ref("4+3") is None and parse_ref("x") is None
    assert span(3, 1) == (8, 15) and ref(3, 1) == "8+8"


# view


# Claims C25 C26
@pytest.mark.parametrize("budget", [3000, 8000, 20000, 60000])
def test_view_strictly_under_budget_and_covers_the_stream(tmp_path, budget):
    store_with(tmp_path, 300)
    t = Tree(tmp_path)
    text, st = view(t, budget)
    assert nbytes(text) < budget and st["bytes"] == nbytes(text)
    raw_refs = [parse_ref(line.split(" ", 1)[0]) for line in text.splitlines() if not line.startswith("[")]
    assert all(r is not None for r in raw_refs)
    refs = [r for r in raw_refs if r is not None]
    if not st["dropped"]:
        assert span(*refs[0])[0] == 0 and span(*refs[-1])[1] == t.count - 1
    for a, b in itertools.pairwise(refs):
        assert span(*a)[1] + 1 == span(*b)[0]  # contiguous, oldest first
    if budget >= 8000:  # at 3000 even the tree's 4 roots pass half the budget, so the newest merges too
        assert refs[-1][0] == 0  # the newest message is whole detail
    assert refs[0][0] >= refs[-1][0]  # detail fades with age


# Claims C27
def test_view_fades_older_lines_more(tmp_path):
    store_with(tmp_path, 512)
    text, _ = view(Tree(tmp_path), 20000)
    parsed = [parse_ref(line.split(" ", 1)[0]) for line in text.splitlines()]
    levels = [p[0] for p in parsed if p is not None]
    assert len(levels) == len(parsed)
    half = len(levels) // 2
    assert sum(levels[:half]) / half > sum(levels[half:]) / (len(levels) - half)


# Claims C28
def test_view_prefix_stays_stable_between_merges(tmp_path):
    with Tree(tmp_path, write=True) as t:
        t.ingest(msgs(200))
        build(t, Fake())
        update(t, 40000)
        t.save_index()
    v1, _ = view(Tree(tmp_path), 40000)
    with Tree(tmp_path, write=True) as t:
        t.ingest(msgs(204)[200:])
        build(t, Fake())
        update(t, 40000)
        t.save_index()
    v2, _st = view(Tree(tmp_path), 40000)
    assert nbytes(v1) < 40000 and nbytes(v2) < 40000
    assert v2.startswith(v1) and len(v2.splitlines()) == len(v1.splitlines()) + 4


# Claims C27
def test_view_merges_to_half_when_over(tmp_path):
    with Tree(tmp_path, write=True) as t:
        t.ingest(msgs(400))
        build(t, Fake())
        parts = update(t, 20000)
        size = sum(nbytes(t.line(*p)) + 1 for p in parts)
        assert size <= 10000 and parts[-1] == (0, 399)


# Claims C30 C47
def test_view_never_writes_and_reads_a_read_only_store(tmp_path):
    store_with(tmp_path, 50)
    d = tmp_path / "main"
    before = {p.name: p.stat().st_mtime_ns for p in d.iterdir()}
    for p in d.iterdir():
        p.chmod(stat.S_IRUSR)
    d.chmod(stat.S_IRUSR | stat.S_IXUSR)
    try:
        text, _ = view(Tree(tmp_path), 5000)
        assert text and zoom(Tree(tmp_path), "0+1") and search(Tree(tmp_path), "unique-main-3")
    finally:
        d.chmod(stat.S_IRWXU)
        for p in d.iterdir():
            p.chmod(stat.S_IRUSR | stat.S_IWUSR)
    assert {p.name: p.stat().st_mtime_ns for p in d.iterdir()} == before


# Claims C29 C30
def test_view_with_unbuilt_nodes_still_under_budget(tmp_path):
    with Tree(tmp_path, write=True) as t:
        t.ingest(msgs(300))  # nothing built: every line is a clipped fallback
    text, st = view(Tree(tmp_path), 6000)
    assert nbytes(text) < 6000 and st["unbuilt"] > 0


# zoom


# Claims C31
def test_zoom_round_trips_to_verbatim_text(tmp_path):
    store_with(tmp_path, 37)
    t = Tree(tmp_path)
    for m in t.messages:
        out = zoom(t, f"{m['i']}+1")
        assert out.endswith(m["text"] + "\n") and f"[{m['id']}]" in out
        assert zoom(t, m["id"]) == out
    # from a root down to a leaf, one zoom per level
    target = 5
    l, i = t.roots()[0]
    while l > 0:
        lines = zoom(t, ref(l, i)).splitlines()
        assert len(lines) == 2
        parsed = [p for p in (parse_ref(x.split(" ", 1)[0]) for x in lines) if p is not None]
        l, i = next(p for p in parsed if span(*p)[0] <= target <= span(*p)[1])
    assert zoom(t, ref(l, i)).endswith(t.messages[target]["text"] + "\n")


# Claims C31
def test_zoom_bad_ref_names_the_roots(tmp_path):
    store_with(tmp_path, 5)
    with pytest.raises(LookupError, match=r"roots: 0\+4, 4\+1"):
        zoom(Tree(tmp_path), "3+2")


# crash safety


# Claims C22 C23
def test_crash_mid_build_resumes_with_no_line_written_twice(tmp_path):
    clean = tmp_path / "clean"
    store_with(clean, 64)
    crashed = tmp_path / "crashed"
    with Tree(crashed, write=True) as t:
        t.ingest(msgs(64))
        with pytest.raises(KeyboardInterrupt):
            build(t, Fake(fail_at=3, exc=KeyboardInterrupt))
    with open(crashed / "main" / "nodes.jsonl", "a") as f:
        f.write('{"l": 0, "i": 999, "text": "torn')  # killed mid-write
    with Tree(crashed, write=True) as t:
        build(t, Fake())
        t.save_index()
    log = nodes_log(crashed)
    assert max(Counter(log).values()) == 1
    assert set(log) == set(nodes_log(clean))
    assert {k: r["text"] for k, r in Tree(crashed).nodes.items()} == {k: r["text"] for k, r in Tree(clean).nodes.items()}


# Claims C7 C8
def test_ingest_twice_adds_nothing(tmp_path):
    with Tree(tmp_path, write=True) as t:
        assert t.ingest(msgs(10)) == 10
        assert t.ingest(msgs(12)) == 2
    assert len((tmp_path / "main" / "messages.jsonl").read_text().splitlines()) == 12


# Claims C46
def test_second_writer_is_refused(tmp_path):
    with Tree(tmp_path, write=True), pytest.raises(Busy):
        Tree(tmp_path, write=True)


# Claims C24
def test_lost_index_is_rebuilt_from_the_logs(tmp_path):
    store_with(tmp_path, 20)
    (tmp_path / "main" / "index.json").unlink()
    t = Tree(tmp_path)
    assert t.count == 20 and len(t.nodes) == sum(20 >> l for l in range(5))
    assert nbytes(view(t, 4000)[0]) < 4000


# compactor rules


# Claims C17
def test_unreachable_compactor_delays_then_clips(tmp_path):
    with Tree(tmp_path, write=True) as t:
        t.ingest(msgs(4))
        for k in range(2):
            rep = build(t, Fake(fail_at=1))
            assert rep.stopped and (0, 1) not in t.nodes
            assert t.index["attempts"]["0,1"] == k + 1
        rep = build(t, Fake(fail_at=1))
        assert t.nodes[(0, 1)]["how"] == "clip" and nbytes(t.nodes[(0, 1)]["text"]) <= NODE
        assert t.nodes[(0, 1)]["text"].startswith("agent: m1 ")


# Claims C15
def test_refusal_keeps_the_clipped_source(tmp_path):
    with Tree(tmp_path, write=True) as t:
        t.ingest(msgs(4))
        build(t, Fake(refuse={"1+1"}))
        assert t.nodes[(0, 1)]["how"] == "clip"


# Claims C16
def test_too_long_line_is_asked_again_then_fits(tmp_path):
    with Tree(tmp_path, write=True) as t:
        t.ingest(msgs(4))
        build(t, Fake(long=True))
        assert t.nodes[(0, 1)]["how"] == "model" and nbytes(t.nodes[(0, 1)]["text"]) <= NODE


# Claims C20
def test_max_calls_stops_and_the_next_build_goes_on(tmp_path):
    with Tree(tmp_path, write=True) as t:
        t.ingest(msgs(90))
        rep = build(t, Fake(), max_calls=1)
        assert rep.calls == 1 and rep.stopped and t.ready()
        build(t, Fake())
        assert not t.ready()


# Claims C20
def test_parallel_jobs_build_the_same_tree(tmp_path):
    a, b = tmp_path / "a", tmp_path / "b"
    store_with(a, 70)
    with Tree(b, write=True) as t:
        t.ingest(msgs(70))
        rep = build(t, Fake(), jobs=4, batch_items=3)
        assert not t.ready() and rep.calls > 4
    assert {k: r["text"] for k, r in Tree(a).nodes.items()} == {k: r["text"] for k, r in Tree(b).nodes.items()}
    assert max(Counter(nodes_log(b)).values()) == 1


# Claims C17
def test_one_batch_down_of_several_keeps_the_others(tmp_path):
    class Half(Fake):
        def summarize_batch(self, items, context):
            if items[0].ref == "1+1":
                raise Unavailable("down")
            return super().summarize_batch(items, context)

    with Tree(tmp_path, write=True) as t:
        t.ingest(msgs(30))
        rep = build(t, Half(), jobs=3, batch_items=2)
        assert rep.stopped and (0, 1) not in t.nodes and (0, 7) in t.nodes and t.index["attempts"]["0,1"] == 1


# Claims C20
def test_clip_compactor_needs_no_model(tmp_path):
    store_with(tmp_path, 16, ClipCompactor())
    t = Tree(tmp_path)
    assert len(t.nodes) == 31 and all(nbytes(r["text"]) <= NODE for r in t.nodes.values())


# Claims C13
def test_command_compactor_protocol(tmp_path):
    script = tmp_path / "model.py"
    script.write_text("import sys, json, re\np = sys.stdin.read()\nn = len(re.findall(r'<item \\d+ ref=', p))\n"
                      "print('ok ' + json.dumps({'lines': ['L%d' % k for k in range(n)]}))\n")
    comp = CommandCompactor(f"{sys.executable} {script}")
    assert comp.summarize_batch([Item("0+1", "leaf", "a"), Item("1+1", "leaf", "b")], "") == ["L0", "L1"]
    bad = CommandCompactor(f"{sys.executable} -c 'import sys; sys.exit(3)'")
    with pytest.raises(Unavailable, match="exit 3"):
        bad.summarize_batch([Item("0+1", "leaf", "a")], "")
    with pytest.raises(Unavailable):
        parse('{"lines": ["one"]}', 2)


# scopes


# Claims C2 C3
def test_scopes_never_share_a_tree(tmp_path):
    rows = list(JsonlAdapter(FIX.open()).messages())
    for scope, ms in by_scope(rows, None).items():
        with Tree(tmp_path, scope, write=True) as t:
            t.ingest(ms)
            build(t, Fake())
            t.save_index()
    personal = [m["text"] for m in rows if m["scope"] == "personal"]
    shared = Tree(tmp_path, "shared")
    text, _ = view(shared, 96000)
    assert shared.count == 1 and "msg9" in text
    for p in personal:
        assert p[:30] not in text and p[:30] not in view(Tree(tmp_path, "main"), 96000)[0]
    assert not search(shared, "msg5") and not search(Tree(tmp_path, "main"), "msg17")
    assert by_scope(rows, {"shared"}).keys() == {"shared"}


# Claims C5
def test_bad_scope_name_refused(tmp_path):
    with pytest.raises(ValueError):
        Tree(tmp_path, "../x")


# CLI end to end


# Claims C42 C44
def test_cli_end_to_end(tmp_path, capsys):
    s = str(tmp_path)
    assert cli(["ingest", "--store", s, "--from", str(FIX), "--scopes", "main"]) == 0
    assert json.loads(capsys.readouterr().out) == {"added": {"main": 45}}
    assert cli(["build", "--store", s, "--views", "6000"]) == 0
    out = json.loads(capsys.readouterr().out)
    assert out["ready"] == 0 and out["messages"] == 45
    assert cli(["view", "--store", s, "--budget", "6000"]) == 0
    text = capsys.readouterr().out
    assert 0 < nbytes(text) < 6000
    assert cli(["zoom", "--store", s, "t0#1"]) == 0 and "decided: keep going" in capsys.readouterr().out
    assert cli(["search", "--store", s, "quota batch", "--json"]) == 0
    hits = [json.loads(x) for x in capsys.readouterr().out.splitlines()]
    assert hits and "quota on the batch queue" in hits[0]["text"]
    assert cli(["stats", "--store", s, "--json"]) == 0 and json.loads(capsys.readouterr().out)["messages"] == 45
    assert cli(["zoom", "--store", s, "7+2"]) == 1


# Claims C46
def test_cli_busy_exits_75(tmp_path):
    with Tree(tmp_path, write=True):
        r = subprocess.run([sys.executable, "-m", "continuity.cli", "build", "--store", str(tmp_path)],
                           check=False, capture_output=True, text=True, env={**os.environ, "PYTHONPATH": str(Path(__file__).parents[1] / "src")})
    assert r.returncode == 75, r.stderr


# build order, exact flags, long leaves, search words


# Claims C18 C19
def test_calls_go_to_the_oldest_ending_node_first(tmp_path):
    """C21: free fits are written as soon as ready; calls are spent in (last message, level) order."""
    with Tree(tmp_path, write=True) as t:
        t.ingest(msgs(12, long_every=2))  # odd messages need a call, even ones fit
        rep = build(t, Fake(), max_calls=1, batch_items=1)
        called = [(b["l"], b["i"]) for b in rep.built if b["how"] == "model"]
        assert called == [(0, 1)]
        built = set(t.nodes)
        never = [p for p in t.ready() if p not in built]
        assert all(span(*p)[1] >= span(0, 1)[1] for p in never)


# Claims C42
def test_flags_are_never_abbreviated(tmp_path, capsys):
    """C40: abbreviated flags (`--scop`, `--budg`) are always an error, never silently resolved."""
    src = tmp_path / "m.jsonl"
    src.write_text("".join(json.dumps(m) + "\n" for m in msgs(3)))
    with pytest.raises(SystemExit) as e:
        cli(["ingest", "--store", str(tmp_path / "s"), "--from", str(src), "--scop", "shared"])
    assert e.value.code == 2
    with pytest.raises(SystemExit) as e:
        cli(["view", "--store", str(tmp_path / "s"), "--budg", "100"])
    assert e.value.code == 2
    with pytest.raises(SystemExit) as e:
        cli(["ingest", "--store", str(tmp_path / "s"), "--from", str(src), "--scope", "shared", "--scopes", "main"])
    assert e.value.code == 2


# Claims C21
def test_a_long_leaf_reads_its_head_and_its_tail(tmp_path):
    """U1: a message over LEAF_INPUT gives the compactor its start and its end, with the cut named."""
    from continuity.build import leaf_input
    m = {"id": "x#0", "at": "2026-11-20T08:00:00+00:00", "who": "user", "thread": "th", "scope": "main",
         "text": "HEADWORD " + "filler " * 3000 + " TAILWORD"}
    with Tree(tmp_path, write=True) as t:
        t.ingest([m])
        inp = leaf_input(t, 0)
    assert "HEADWORD" in inp and "TAILWORD" in inp and "zoom" in inp
    assert nbytes(inp) < 8300


# Claims C32 C33
def test_search_finds_negations_and_non_ascii_words(tmp_path):
    """U2: words are Unicode letters and digits; not, no and yes are words."""
    rows = [{"id": "u#0", "at": "2026-11-20T08:00:00+00:00", "who": "user", "text": "not that one, the café in 東京"},
            {"id": "u#1", "at": "2026-11-20T08:01:00+00:00", "who": "user", "text": "plain words here"}]
    with Tree(tmp_path, write=True) as t:
        t.ingest(rows)
        build(t, Fake())
    t = Tree(tmp_path)
    for q in ("not", "café", "東京"):
        assert "u#0" in [h["id"] for h in search(t, q, 3)], q
    assert "u#1" not in [h["id"] for h in search(t, "café", 3)]


def _levels(tree: Tree, text: str) -> list[int]:
    out = []
    for line in text.splitlines():
        head = line.split(" ", 1)[0]
        p = parse_ref(head)
        if p:
            out.append(p[0])
    return out


# Claims C29 C30
def test_a_partly_built_tree_still_fades_oldest_first(tmp_path):
    """C33 (engine recheck): with older nodes waiting on the compactor and newer ones built as free fits, the view
    and the saved view still merge the oldest first; no newer line sits at a higher level than an older one."""
    t0 = datetime(2026, 11, 20, 8, tzinfo=UTC)
    rows = [{"id": f"p#{k}", "at": (t0 + timedelta(minutes=10 * k)).isoformat(), "who": "user",
             "text": f"m{k} " + ("long detail " * 80 if k < 32 else "ok")} for k in range(96)]
    with Tree(tmp_path, write=True) as t:
        t.ingest(rows)
        build(t, Fake(), max_calls=0)  # the free fits only: the newer short messages and their parents
        assert t.ready()
        full = sum(nbytes(t.line(0, i)) + 1 for i in range(t.count))
        budget = int(full * 0.8)
        update(t, budget)
        t.save_index()
        saved = t.index["views"][str(budget)]
    lv = [p[0] for p in saved]
    assert lv == sorted(lv, reverse=True), lv
    text, _ = view(Tree(tmp_path), budget)
    lv = _levels(Tree(tmp_path), text)
    assert lv == sorted(lv, reverse=True), lv
    assert nbytes(text) < budget


# --scope shared ingestion, configured withholding, dry-run, and the capture queue

SHARED_FIX = Path(__file__).parent / "fixtures" / "shared_log.jsonl"
CLIENTS = r"(?i)\bacme\b|\bglobex\b"


@pytest.fixture(autouse=True)
def _withhold_env(monkeypatch):
    """Client names come from the environment, never from the package; tests that need none clear it."""
    monkeypatch.setenv("CONTINUITY_WITHHOLD_PATTERNS", "\\bacme\\b\n\\bglobex\\b")


# Claims C35 C43 C45
def test_shared_scope_dry_run_fixture_writes_nothing_and_counts_accurately(tmp_path, capsys):
    store = tmp_path / "mem"
    rc = cli(["ingest", "--store", str(store), "--from", str(SHARED_FIX), "--scope", "shared", "--withhold-client", "--dry-run"])
    assert rc == 0
    out = json.loads(capsys.readouterr().out)
    assert out["dry_run"] is True
    assert out["scope"] == "shared"
    # s#1, s#2 (shared:true), s#5 (withheld text), s#6 (withheld text) -> 4 unique; second s#1 is dup
    assert out["would_add"] == {"shared": 4}
    assert out["skipped_duplicate"] == {"shared": 1}
    # s#3 (personal) + s#4 (untagged) -> 2 skipped_scope
    assert out["skipped_scope"] == 2
    # s#7 (thread_title Globex) + s#8 (thread acme-client-room) -> 2 skipped_thread
    assert out["skipped_thread"] == 2
    # s#5 (Acme) + s#6 (Globex) -> 2 withheld_messages
    assert out["withheld_messages"] == 2
    assert not store.exists()


# Claims C35 C36 C37
def test_shared_scope_ingest_strict_client_withhold_and_zero_personal_leak(tmp_path, capsys):
    import re

    from continuity.adapter import WITHHOLD_MARKER

    store = tmp_path / "mem"
    rc = cli(["ingest", "--store", str(store), "--from", str(SHARED_FIX), "--scope", "shared", "--withhold-client"])
    assert rc == 0
    out = json.loads(capsys.readouterr().out)
    assert out["added"] == {"shared": 4}
    assert out["skipped_scope"] == 2
    assert out["skipped_thread"] == 2
    assert out["withheld_messages"] == 2

    assert cli(["build", "--store", str(store), "--scope", "shared"]) == 0
    capsys.readouterr()

    t = Tree(store, "shared")
    assert [m["id"] for m in t.messages] == ["s#1", "s#2", "s#5", "s#6"]
    by_id = {m["id"]: m for m in t.messages}
    assert by_id["s#5"]["text"] == WITHHOLD_MARKER
    assert by_id["s#6"]["text"] == WITHHOLD_MARKER
    assert "v2 migration dry run" in by_id["s#1"]["text"]
    assert "staging stays frozen" in by_id["s#2"]["text"]

    # Zero client names and zero personal/untagged text anywhere in the persisted store
    raw_msgs = (store / "shared" / "messages.jsonl").read_text(encoding="utf-8")
    raw_nodes = (store / "shared" / "nodes.jsonl").read_text(encoding="utf-8")
    for blob in (raw_msgs, raw_nodes):
        assert not re.search(CLIENTS, blob)
        assert "personal medical appointment" not in blob
        assert "untagged diary line" not in blob
        assert "client-titled thread" not in blob
        assert "client thread id" not in blob

    # Second dry-run sees all records as duplicates
    assert cli(["ingest", "--store", str(store), "--from", str(SHARED_FIX), "--scope", "shared", "--withhold-client", "--dry-run"]) == 0
    out2 = json.loads(capsys.readouterr().out)
    assert out2["would_add"] == {"shared": 0}
    assert out2["skipped_duplicate"] == {"shared": 5}


# Claims C34 C37
def test_shared_adapter_directory_source_and_invalid_marker(tmp_path):
    from continuity.adapter import SharedLogAdapter

    log_dir = tmp_path / "logs"
    log_dir.mkdir()
    (log_dir / "01.jsonl").write_text(
        json.dumps({"id": "d#1", "at": "2026-12-02T08:00:00Z", "who": "user", "text": "shared a", "scope": "shared"}) + "\n",
        encoding="utf-8",
    )
    (log_dir / "02.jsonl").write_text(
        json.dumps({"id": "d#2", "at": "2026-12-02T09:00:00Z", "who": "assistant", "text": "shared b", "shared": True}) + "\n"
        + json.dumps({"id": "d#3", "at": "2026-12-02T09:05:00Z", "who": "user", "text": "nope", "scope": "personal"}) + "\n",
        encoding="utf-8",
    )
    rep = SharedLogAdapter(log_dir, scope="shared", withhold_pattern=CLIENTS).read()
    assert [m["id"] for m in rep.accepted] == ["d#1", "d#2"]
    assert rep.skipped_scope == 1

    with pytest.raises(ValueError, match="withhold_marker"):
        SharedLogAdapter(log_dir, scope="shared", withhold_pattern=CLIENTS, withhold_marker="Acme withheld")


# Claims C38 C43
def test_withhold_works_with_scopes_and_default_ingest(tmp_path, capsys):
    """--withhold / --withhold-client work with --scopes and default ingest too."""
    import re

    from continuity.adapter import WITHHOLD_MARKER

    src = tmp_path / "mixed.jsonl"
    rows = [
        {"id": "m#1", "at": "2026-12-02T08:00:00Z", "who": "user", "text": "keep main clean", "thread": "t1", "scope": "main"},
        {"id": "m#2", "at": "2026-12-02T08:01:00Z", "who": "user", "text": "Acme note in main", "thread": "t1", "scope": "main"},
        {"id": "m#3", "at": "2026-12-02T08:02:00Z", "who": "user", "text": "plain text", "thread": "t2", "thread_title": "Globex sync", "scope": "main"},
        {"id": "s#1", "at": "2026-12-02T08:03:00Z", "who": "user", "text": "shared ok", "thread": "t3", "scope": "shared"},
    ]
    src.write_text("".join(json.dumps(r) + "\n" for r in rows), encoding="utf-8")

    store = tmp_path / "mem"
    rc = cli(["ingest", "--store", str(store), "--from", str(src), "--scopes", "main,shared", "--withhold-client"])
    assert rc == 0
    out = json.loads(capsys.readouterr().out)
    assert out["added"] == {"main": 2, "shared": 1}
    assert out["skipped_thread"] == 1
    assert out["withheld_messages"] == 1
    t_main = Tree(store, "main")
    assert [m["id"] for m in t_main.messages] == ["m#1", "m#2"]
    assert t_main.messages[1]["text"] == WITHHOLD_MARKER
    assert not re.search(CLIENTS, (store / "main" / "messages.jsonl").read_text(encoding="utf-8"))

    # Default (no --scope / --scopes) with --withhold-client --dry-run also works
    rc2 = cli(["ingest", "--store", str(tmp_path / "mem2"), "--from", str(src), "--withhold-client", "--dry-run"])
    assert rc2 == 0
    out2 = json.loads(capsys.readouterr().out)
    assert out2["dry_run"] is True
    assert out2["would_add"] == {"main": 2, "shared": 1}
    assert out2["skipped_thread"] == 1
    assert out2["withheld_messages"] == 1


# Claims C39 C40 C41
def test_captures_dedup_client_filter_bounds_and_mark_reviewed(tmp_path, capsys):
    import fcntl

    from continuity.captures import QUEUE_FILE, REVIEWED_FILE, capture_id, list_captures

    store = tmp_path / "mem"
    # Empty / missing store works read-only without creating files
    assert cli(["captures", "--store", str(store), "--json"]) == 0
    empty = json.loads(capsys.readouterr().out)
    assert empty["items"] == [] and empty["total_unreviewed"] == 0
    assert not store.exists()

    store.mkdir()
    rows = [
        {"at": "2026-12-02T08:00:00+00:00", "ref": "0+2", "text": "decided: keep the parser private until Friday"},
        {"at": "2026-12-02T08:05:00+00:00", "ref": "0+2", "text": "decided: duplicate ref should be dropped"},
        {"at": "2026-12-02T08:10:00+00:00", "ref": "2+2", "text": "decided:   keep the parser private until Friday"},
        {"at": "2026-12-02T08:15:00+00:00", "ref": "4+2", "text": "decided: Acme deck review on Monday"},
        {"at": "2026-12-02T08:20:00+00:00", "ref": "6+2", "text": "hold: Globex billing until invoice clears"},
        {"at": "2026-12-02T08:25:00+00:00", "ref": "8+2", "text": "rule: never push public repos without review"},
        {"at": "2026-12-02T08:30:00+00:00", "ref": "10+2", "text": "decided: upgrade ty to 1.0 on the build box"},
    ]
    raw = "".join(json.dumps(r) + "\n" for r in rows) + '{"at": "torn-json-line'
    (store / QUEUE_FILE).write_text(raw, encoding="utf-8")

    assert cli(["captures", "--store", str(store), "--json"]) == 0
    res = json.loads(capsys.readouterr().out)
    assert [it["ref"] for it in res["items"]] == ["0+2", "8+2", "10+2"]
    assert res["total_unreviewed"] == 3
    assert res["filtered_client"] == 2
    assert res["omitted"] == 0

    # Limit and max-bytes bound output, keeping newest items in chronological order
    bounded = list_captures(store, limit=2, max_bytes=6000, withhold_pattern=CLIENTS)
    assert [it["ref"] for it in bounded["items"]] == ["8+2", "10+2"]
    assert bounded["omitted"] == 1
    assert cli(["captures", "--store", str(store), "--limit", "1"]) == 0
    text_out = capsys.readouterr().out
    assert "2 older unreviewed capture(s) omitted" in text_out
    assert "[10+2]" in text_out and "Acme" not in text_out and "Globex" not in text_out

    # Mark reviewed by ref and by id
    id_8 = capture_id("8+2", "rule: never push public repos without review")
    assert cli(["captures", "--store", str(store), "--mark-reviewed", "0+2", id_8, "999+2", "--by", "reviewer", "--json"]) == 0
    mres = json.loads(capsys.readouterr().out)
    assert mres["marked_count"] == 2
    assert mres["unknown"] == ["999+2"]
    assert mres["remaining"] == 1
    assert (store / REVIEWED_FILE).is_file()

    # Remaining list has only 10+2; --all shows all 3
    assert cli(["captures", "--store", str(store), "--json"]) == 0
    after = json.loads(capsys.readouterr().out)
    assert [it["ref"] for it in after["items"]] == ["10+2"]
    assert cli(["captures", "--store", str(store), "--all", "--json"]) == 0
    all_res = json.loads(capsys.readouterr().out)
    assert len(all_res["items"]) == 3

    # Lock contention exits 75
    with open(store / ".captures.lock", "a", encoding="utf-8") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        r = subprocess.run(
            [sys.executable, "-m", "continuity.cli", "captures", "--store", str(store), "--mark-all-reviewed"],
            check=False,
            capture_output=True,
            text=True,
            env={**os.environ, "PYTHONPATH": str(Path(__file__).parents[1] / "src")},
        )
    assert r.returncode == 75, r.stderr

    # Mark all remaining reviewed
    assert cli(["captures", "--store", str(store), "--mark-all-reviewed", "--json"]) == 0
    final = json.loads(capsys.readouterr().out)
    assert final["marked_count"] == 1 and final["remaining"] == 0


# Claims C36
def test_withhold_client_needs_configured_patterns_and_fails_closed(tmp_path, capsys, monkeypatch):
    """No client names ship in the package: --withhold-client with nothing configured refuses and writes nothing."""
    monkeypatch.delenv("CONTINUITY_WITHHOLD_PATTERNS")
    store = tmp_path / "mem"
    assert cli(["ingest", "--store", str(store), "--from", str(SHARED_FIX), "--scope", "shared", "--withhold-client"]) == 1
    assert "CONTINUITY_WITHHOLD_PATTERNS" in capsys.readouterr().err
    assert not store.exists()


# Claims C37
def test_withhold_patterns_combine_case_insensitively(tmp_path, capsys, monkeypatch):
    """CLI --withhold patterns add to the configured ones; each is matched case-insensitively."""
    from continuity.adapter import configured_withhold, withhold_pattern

    monkeypatch.setenv("CONTINUITY_WITHHOLD_PATTERNS", "\\bacme\\b\n\n(?i)initech")
    pat = configured_withhold()
    assert pat and pat.search("ACME ships") and pat.search("Initech") and not pat.search("globex")
    assert withhold_pattern([" ", ""]) is None
    with pytest.raises(ValueError, match="withhold pattern"):
        withhold_pattern(["(unclosed"])
    src = tmp_path / "m.jsonl"
    src.write_text("".join(json.dumps({"id": f"m#{k}", "at": "2026-12-02T08:00:00Z", "who": "user", "text": t}) + "\n"
                           for k, t in enumerate(["acme one", "GLOBEX two", "plain three"])), encoding="utf-8")
    assert cli(["ingest", "--store", str(tmp_path / "s"), "--from", str(src), "--withhold-client",
                "--withhold", "globex", "--dry-run"]) == 0
    assert json.loads(capsys.readouterr().out)["withheld_messages"] == 2


# Claims C40
def test_captures_filter_nothing_without_configured_patterns(tmp_path, capsys, monkeypatch):
    from continuity.captures import QUEUE_FILE

    monkeypatch.delenv("CONTINUITY_WITHHOLD_PATTERNS")
    store = tmp_path / "mem"
    store.mkdir()
    (store / QUEUE_FILE).write_text(json.dumps({"at": "2026-12-02T08:00:00+00:00", "ref": "0+2",
                                                "text": "decided: Acme deck review"}) + "\n", encoding="utf-8")
    assert cli(["captures", "--store", str(store), "--json"]) == 0
    res = json.loads(capsys.readouterr().out)
    assert res["filtered_client"] == 0 and [it["ref"] for it in res["items"]] == ["0+2"]


# Claims C37 C38
def test_withhold_counts_only_taken_scopes_and_api_strings_ignore_case(tmp_path, capsys):
    """C40: --scopes filters before withholding, so excluded scopes never inflate the counts; a pattern given to the
    Python API as a string matches case-insensitively, as on the command line."""
    from continuity.adapter import SharedLogAdapter, apply_withhold
    from continuity.captures import QUEUE_FILE, list_captures

    src = tmp_path / "m.jsonl"
    rows = [{"id": "m#1", "at": "2026-12-02T08:00:00Z", "who": "user", "text": "acme in main", "scope": "main"},
            {"id": "p#1", "at": "2026-12-02T08:01:00Z", "who": "user", "text": "acme in personal", "scope": "personal"},
            {"id": "p#2", "at": "2026-12-02T08:02:00Z", "who": "user", "text": "x", "thread_title": "Acme", "scope": "personal"}]
    src.write_text("".join(json.dumps(r) + "\n" for r in rows), encoding="utf-8")
    assert cli(["ingest", "--store", str(tmp_path / "s"), "--from", str(src), "--scopes", "main",
                "--withhold", "acme", "--dry-run"]) == 0
    out = json.loads(capsys.readouterr().out)
    assert (out["would_add"], out["skipped_thread"], out["withheld_messages"]) == ({"main": 1}, 0, 1)

    assert apply_withhold([{"id": "a", "text": "ACME secret"}], "acme").withheld_messages == 1
    shared = tmp_path / "sh.jsonl"
    shared.write_text(json.dumps({"id": "s", "at": "2026-12-02T08:00:00Z", "who": "u", "text": "ACME",
                                  "scope": "shared"}) + "\n", encoding="utf-8")
    assert SharedLogAdapter(shared, withhold_pattern="acme").read().withheld_messages == 1
    (tmp_path / "q").mkdir()
    (tmp_path / "q" / QUEUE_FILE).write_text(json.dumps({"at": "", "ref": "0+2", "text": "decided: ACME"}) + "\n",
                                             encoding="utf-8")
    assert list_captures(tmp_path / "q", withhold_pattern="acme")["filtered_client"] == 1


# Claims C16
def test_overlong_answer_is_cut_when_the_retry_is_spent_or_still_long(tmp_path):
    """C15: an answer over 512 bytes is asked again once; still long, or with no call left, it is cut (how: cut)."""
    with Tree(tmp_path / "a", write=True) as t:
        t.ingest(msgs(2, long_every=2))
        comp = Fake(long=True)
        comp.summarize_batch = lambda items, ctx: ["x" * (NODE + 50) for _ in items]  # ty: ignore[invalid-assignment]
        build(t, comp, batch_items=1)
        assert t.nodes[(0, 1)]["how"] == "cut" and nbytes(t.nodes[(0, 1)]["text"]) <= NODE
    with Tree(tmp_path / "b", write=True) as t:
        t.ingest(msgs(2, long_every=2))
        rep = build(t, Fake(long=True), max_calls=1, batch_items=1)
        assert rep.calls == 1 and t.nodes[(0, 1)]["how"] == "cut"


# Claims C41
def test_mark_reviewed_survives_a_torn_ledger_tail(tmp_path):
    """U2: a torn last line in capture-reviewed.jsonl must not swallow the next review record."""
    from continuity.captures import QUEUE_FILE, REVIEWED_FILE, list_captures, mark_reviewed

    (tmp_path / QUEUE_FILE).write_text(json.dumps({"at": "", "ref": "0+2", "text": "decided: a"}) + "\n", encoding="utf-8")
    (tmp_path / REVIEWED_FILE).write_text('{"id": "torn', encoding="utf-8")
    assert mark_reviewed(tmp_path, ["0+2"])["remaining"] == 0
    assert list_captures(tmp_path)["total_unreviewed"] == 0
