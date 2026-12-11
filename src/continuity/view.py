"""The view: lines covering the whole stream, oldest first, detail fading with age, strictly under a byte budget.

UniChat Memory.ts `fit`/`merge`: past the budget, the most due sibling pairs merge to their parent, down to half the
budget, so between merges a view only grows at its end and a prompt cache keeps its prefix.
"""
from __future__ import annotations

import heapq
from collections import Counter
from collections.abc import Callable
from datetime import datetime, timedelta

from .read import words
from .tree import Tree, flat, nbytes, parse_at, span, stamp

Part = tuple[int, int]


def end(parts: list[Part]) -> int:
    return span(*parts[-1])[1] + 1 if parts else 0


def reach(tree: Tree, parts: list[Part]) -> list[Part]:
    """The parts with every message after their end appended as a leaf. Parts past the stream are dropped."""
    out = [p for p in parts if span(*p)[1] < tree.count]
    return out + [(0, i) for i in range(end(out), tree.count)]


def merge(parts: list[Part], size: Callable[[Part], int], low: float, can: Callable[[Part], bool]) -> list[Part]:
    """Merge the most due adjacent sibling pairs whose parent `can` be shown until the total size is at most `low`.
    Due: (T + 1) / 2^l - i, T the view's end; highest first, the oldest of equals (UniChat `merge`)."""
    t = end(parts)
    view: list[Part | None] = list(parts)
    nxt = list(range(1, len(view) + 1))
    prv = list(range(-1, len(view) - 1))
    heap: list[tuple[float, int, Part, Part]] = []

    def offer(k: int) -> None:
        if k < 0 or k >= len(view) or nxt[k] >= len(view):
            return
        a, b = view[k], view[nxt[k]]
        if a is None or b is None or a[1] % 2 or b[0] != a[0] or b[1] != a[1] + 1 or not can((a[0] + 1, a[1] // 2)):
            return
        heapq.heappush(heap, (-((t + 1) / (1 << a[0]) - a[1]), k, a, b))

    total = sum(size(p) for p in parts)
    for k in range(len(view)):
        offer(k)
    while heap and total > low:
        _, k, a, b = heapq.heappop(heap)
        j = nxt[k]
        if j >= len(view) or view[k] != a or view[j] != b:
            continue
        up = (a[0] + 1, a[1] // 2)
        total += size(up) - size(a) - size(b)
        view[k], view[j] = up, None
        nxt[k] = nxt[j]
        if nxt[j] < len(view):
            prv[nxt[j]] = k
        offer(prv[k])
        offer(k)
    return [p for p in view if p is not None]


def _saved(tree: Tree, budget: int) -> list[Part]:
    if budget <= 0:
        raise ValueError(f"view budget must be positive, got {budget}")
    raw = tree.index.get("views", {}).get(str(budget), [])
    parts: list[Part] = []
    for x in raw if isinstance(raw, list) else []:
        if isinstance(x, list) and len(x) == 2 and all(isinstance(v, int) for v in x):
            p = (x[0], x[1])
            if tree.exists(*p) and span(*p)[0] == end(parts):
                parts.append(p)
                continue
        return []  # a saved view that does not tile the stream from 0 is ignored, not trusted
    return parts


def _size(tree: Tree) -> Callable[[Part], int]:
    return lambda p: nbytes(tree.line(*p)) + 1


def update(tree: Tree, budget: int) -> list[Part]:
    """The writer's step (run by build): reach the saved view to the end and save it; merge only when nothing is left
    to build, so every saved part is built and the merge follows due order (a partly built tree would otherwise merge
    newer free fits ahead of older nodes still waiting on the compactor)."""
    tree.need_write()
    parts = reach(tree, _saved(tree, budget))
    size = _size(tree)
    if sum(size(p) for p in parts) >= budget and not tree.ready():
        parts = merge(parts, size, budget / 2, lambda p: tree.built(*p))
    tree.index["views"][str(budget)] = [list(p) for p in parts]
    return parts


def view(tree: Tree, budget: int) -> tuple[str, dict]:
    """The view's text, strictly under `budget` bytes, and its stats. Never writes."""
    parts = reach(tree, _saved(tree, budget))
    size = _size(tree)
    merged_live = False
    if sum(size(p) for p in parts) >= budget:  # due order over every complete node; one not built yet shows as its
        parts = merge(parts, size, budget / 2, lambda p: tree.exists(*p))  # children's lines joined and clipped
        merged_live = any(not tree.built(*p) for p in parts)
    lines = [tree.line(*p) for p in parts]
    dropped = 0
    total = sum(nbytes(x) + 1 for x in lines)
    while lines and total >= budget:
        total -= nbytes(lines[0]) + 1
        lines.pop(0)
        dropped += 1
    if dropped:
        note = f"[{dropped} oldest lines dropped to stay under {budget} bytes; zoom the tree's roots for them]"
        while len(lines) > 1 and total + nbytes(note) + 1 >= budget:  # the newest line outranks the notice
            total -= nbytes(lines[0]) + 1
            lines.pop(0)
            dropped += 1
            note = f"[{dropped} oldest lines dropped to stay under {budget} bytes; zoom the tree's roots for them]"
        if total + nbytes(note) + 1 < budget:
            lines.insert(0, note)
    text = "".join(x + "\n" for x in lines)
    unbuilt = sum(1 for p in parts if not tree.built(*p))
    return text, {"bytes": nbytes(text), "lines": len(lines), "messages": tree.count, "unbuilt": unbuilt,
                  "merged_live": merged_live, "dropped": dropped}


def pointer_view(
    tree: Tree,
    budget: int = 16_384,
    hours: float = 24.0,
    now_dt: datetime | None = None,
) -> tuple[str, dict]:
    """Pointer-first view (0 LLM calls): compact chronological episode pointers + last `hours` verbatim dialogue <= budget."""
    if budget <= 0:
        raise ValueError(f"view budget must be positive, got {budget}")
    if not tree.messages:
        return "", {"mode": "pointers", "bytes": 0, "episodes": 0, "verbatim_messages": 0, "messages": 0}
    anchor = now_dt if now_dt is not None else parse_at(tree.messages[-1]["at"])
    cutoff = anchor - timedelta(hours=hours)
    older: list[dict] = []
    recent: list[dict] = []
    for m in tree.messages:
        if parse_at(m["at"]) < cutoff:
            older.append(m)
        else:
            recent.append(m)

    # Group older messages into chronological extractive episodes (by calendar day + thread)
    episodes: list[list[dict]] = []
    cur_key = None
    for m in older:
        key = (m["at"][:10], m.get("thread") or "")
        if key != cur_key:
            episodes.append([m])
            cur_key = key
        else:
            episodes[-1].append(m)

    ep_lines: list[str] = []
    for idx, grp in enumerate(episodes, 1):
        start_seq = grp[0]["i"]
        end_seq = grp[-1]["i"]
        day = grp[0]["at"][:10]
        freq = Counter(w for m in grp for w in words(m["text"]) if len(w) >= 3)
        tags = ",".join(w for w, _ in freq.most_common(4)) or "dialogue"
        ep_lines.append(
            f"ep-{idx:03d} {day} [{tree.scope}] {tags} ref={start_seq}..{end_seq} ({len(grp)} turns)"
        )

    # Reserve up to 35% of budget for episode pointers (newest episodes win if capped)
    ep_cap = max(512, int(budget * 0.35))
    kept_eps: list[str] = []
    ep_bytes = 0
    for ln in reversed(ep_lines):
        b = nbytes(ln) + 1
        if ep_bytes + b > ep_cap and kept_eps:
            break
        kept_eps.append(ln)
        ep_bytes += b
    kept_eps.reverse()

    # Fill remaining budget with newest verbatim recent turns (strictly under budget)
    head_ep = "## Episode Pointers (zoom: `continuity read --from-seq A --to-seq B`)\n" if kept_eps else ""
    head_vb = "## Last 24h Verbatim\n" if recent else ""
    overhead = nbytes(head_ep) + sum(nbytes(x) + 1 for x in kept_eps) + (1 if kept_eps and recent else 0) + nbytes(head_vb)
    vb_cap = max(0, budget - overhead - 1)
    kept_vb: list[str] = []
    vb_bytes = 0
    for m in reversed(recent):
        ln = f"{m['i']}+1 {stamp(m['at'])} {m['who']}: {flat(m['text'])}"
        b = nbytes(ln) + 1
        if vb_bytes + b > vb_cap:
            if not kept_vb and vb_cap > 32:
                ln = ln.encode("utf-8")[: vb_cap - 1].decode("utf-8", "ignore")
                kept_vb.append(ln)
                vb_bytes += nbytes(ln) + 1
            break
        kept_vb.append(ln)
        vb_bytes += b
    kept_vb.reverse()

    parts: list[str] = []
    if kept_eps:
        parts.append(head_ep + "\n".join(kept_eps) + "\n")
    if kept_vb:
        parts.append(head_vb + "\n".join(kept_vb) + "\n")
    text = "\n".join(parts)
    while nbytes(text) >= budget and kept_eps:
        kept_eps.pop(0)
        parts = []
        if kept_eps:
            parts.append(head_ep + "\n".join(kept_eps) + "\n")
        if kept_vb:
            parts.append(head_vb + "\n".join(kept_vb) + "\n")
        text = "\n".join(parts)
    return text, {
        "mode": "pointers",
        "bytes": nbytes(text),
        "episodes": len(kept_eps),
        "total_episodes": len(episodes),
        "verbatim_messages": len(kept_vb),
        "messages": tree.count,
    }
