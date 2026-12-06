"""Building nodes: every node whose source exists, in UniChat's order, fits free, the rest by the compactor."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field

from .compactor import OVER, Compactor, Item, Unavailable
from .tree import LEAF_HEAD, LEAF_INPUT, NODE, TRIES, Tree, cut, flat, nbytes, ref

BATCH_BYTES = 90_000   # bound on one prompt's inputs, so a batch stays within a model's comfortable context
BATCH_ITEMS = 20
CONTEXT_BYTES = 4000


@dataclass
class Report:
    built: list[dict] = field(default_factory=list)   # {ref, l, i, how, text} of each node written this run
    calls: int = 0
    stopped: str | None = None                         # why the run stopped early, if it did

    @property
    def counts(self) -> dict:
        out: dict[str, int] = {}
        for b in self.built:
            out[b["how"]] = out.get(b["how"], 0) + 1
        return out


def leaf_input(tree: Tree, i: int) -> str:
    """The message a leaf call reads: whole up to LEAF_INPUT bytes, else its head and its tail with the cut named
    (a long message's ask is often at its start and its outcome at its end; zoom always has it whole)."""
    src = tree.source(0, i) or ""
    n = nbytes(src)
    if n <= LEAF_INPUT:
        return src
    head = cut(src, LEAF_HEAD)
    tail = src.encode("utf-8")[-(LEAF_INPUT - LEAF_HEAD):].decode("utf-8", "ignore")
    return f"{head} [... {n - nbytes(head) - nbytes(tail)} bytes cut; `zoom {i}+1` has them ...] {tail}"


def context(tree: Tree, start: int) -> str:
    """The lines of the messages just before `start`, newest last, at most CONTEXT_BYTES."""
    lines, size = [], 0
    for i in range(start - 1, -1, -1):
        line = flat(tree.fallback(0, i))
        size += nbytes(line) + 1
        if size > CONTEXT_BYTES:
            break
        lines.append(line)
    return "\n".join(reversed(lines))


def _put(tree: Tree, rep: Report, l: int, i: int, text: str, how: str) -> None:
    tree.put(l, i, text, how)
    rep.built.append({"ref": ref(l, i), "l": l, "i": i, "how": how, "text": text})


def _clip(tree: Tree, l: int, i: int) -> str:
    return cut(flat(tree.source(l, i) or ""))


def _batches(tree: Tree, todo: list[tuple[int, int]], n: int, items: int, size: int) -> list[list[tuple[int, int, str]]]:
    """Up to n disjoint batches from the front of `todo`, each at most `items` inputs and `size` bytes."""
    out: list[list[tuple[int, int, str]]] = []
    cur: list[tuple[int, int, str]] = []
    used = 0
    for l, i in todo:
        inp = leaf_input(tree, i) if l == 0 else (tree.source(l, i) or "")
        if cur and (len(cur) >= items or used + nbytes(inp) > size):
            out.append(cur)
            if len(out) == n:
                return out
            cur, used = [], 0
        cur.append((l, i, inp))
        used += nbytes(inp)
    if cur:
        out.append(cur)
    return out


def _call(compactor: Compactor, items: list[Item], ctx: str) -> list[str | None] | Unavailable:
    try:
        return compactor.summarize_batch(items, ctx)
    except Unavailable as err:
        return err


def _take_fits(tree: Tree, rep: Report) -> tuple[bool, list[tuple[int, int]]]:
    """Store every ready node whose flattened source already fits; return (any stored, the rest to compact)."""
    progressed = False
    todo: list[tuple[int, int]] = []
    for l, i in tree.ready():
        src = tree.source(l, i)
        if src is None:
            continue
        line = flat(src)
        if nbytes(line) <= NODE:
            _put(tree, rep, l, i, line, "fit")
            progressed = True
        else:
            todo.append((l, i))
    tree.sync()
    return progressed, todo


def _ask(compactor: Compactor, work: list[tuple[list[Item], str]]) -> list[list[str | None] | Unavailable]:
    """Run each batch through the compactor, in parallel when there is more than one."""
    if len(work) == 1:
        return [_call(compactor, *work[0])]
    with ThreadPoolExecutor(len(work)) as pool:
        return list(pool.map(lambda w: _call(compactor, *w), work))


def _failed(tree: Tree, rep: Report, batch: list[tuple[int, int, str]]) -> None:
    """Count a failed attempt on each node of the batch; clip the ones out of tries."""
    for l, i, _ in batch:
        key = f"{l},{i}"
        tree.index["attempts"][key] = tree.index["attempts"].get(key, 0) + 1
        if tree.index["attempts"][key] >= TRIES:
            _put(tree, rep, l, i, _clip(tree, l, i), "clip")


def _retry(tree: Tree, compactor: Compactor, rep: Report, max_calls: int | None,
           l: int, i: int, inp: str, ctx: str, line: str) -> None:
    """One more call for an answer over the node limit, told its size; cut whatever still does not fit."""
    again = None
    if max_calls is None or rep.calls < max_calls:
        rep.calls += 1
        item = Item(ref(l, i), "leaf" if l == 0 else "merge", inp, OVER.format(got=nbytes(line), limit=NODE))
        res = _call(compactor, [item], ctx)
        again = None if isinstance(res, Unavailable) else res[0]
    again = flat(again) if again is not None else None
    if again and nbytes(again) <= NODE:
        _put(tree, rep, l, i, again, "model")
    else:
        _put(tree, rep, l, i, cut(again or line), "cut")


def _land(tree: Tree, compactor: Compactor, rep: Report, max_calls: int | None,
          batch: list[tuple[int, int, str]], ctx: str, lines: list[str | None]) -> None:
    """Store one batch's answers: empty clips, fitting lands, oversize gets one retry."""
    for (l, i, inp), raw in zip(batch, lines):
        line = flat(raw) if raw is not None else None
        if not line:
            _put(tree, rep, l, i, _clip(tree, l, i), "clip")
        elif nbytes(line) <= NODE:
            _put(tree, rep, l, i, line, "model")
        else:
            _retry(tree, compactor, rep, max_calls, l, i, inp, ctx, line)


def build(tree: Tree, compactor: Compactor, max_calls: int | None = None, jobs: int = 1,
          batch_items: int = BATCH_ITEMS, batch_bytes: int = BATCH_BYTES) -> Report:
    """Build every node that can be built. Stops at max_calls compactor calls or when the compactor is unreachable.
    `jobs` batches run at once; their lines are written in build order after all of them return."""
    tree.need_write()
    rep = Report()
    while tree.ready():
        progressed, todo = _take_fits(tree, rep)
        if progressed:
            continue  # fits unlock parents; take them before spending calls
        if not todo:
            break
        room = jobs if max_calls is None else min(jobs, max_calls - rep.calls)
        if room <= 0:
            rep.stopped = f"max_calls {max_calls} reached"
            break
        batches = _batches(tree, todo, room, batch_items, batch_bytes)
        work = [([Item(ref(l, i), "leaf" if l == 0 else "merge", inp) for l, i, inp in b],
                 context(tree, b[0][1] << b[0][0])) for b in batches]
        rep.calls += len(work)
        down = False
        for batch, (_, ctx), lines in zip(batches, work, _ask(compactor, work)):
            if isinstance(lines, Unavailable):
                down = True
                rep.stopped = f"compactor unavailable: {lines}"
                _failed(tree, rep, batch)
            else:
                _land(tree, compactor, rep, max_calls, batch, ctx, lines)
        tree.sync()
        if down:
            break
    return rep
