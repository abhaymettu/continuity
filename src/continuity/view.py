"""The view: lines covering the whole stream, oldest first, detail fading with age, strictly under a byte budget.

UniChat Memory.ts `fit`/`merge`: past the budget, the most due sibling pairs merge to their parent, down to half the
budget, so between merges a view only grows at its end and a prompt cache keeps its prefix.
"""
from __future__ import annotations

import heapq
from collections.abc import Callable

from .tree import Tree, nbytes, span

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
