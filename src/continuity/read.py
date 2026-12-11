"""Reading a tree by reference (zoom) or by words (search)."""
from __future__ import annotations

import math
import re
from collections import Counter

from .tree import Tree, parse_ref, ref, stamp

WORD = re.compile(r"[^\W_](?:[\w.-]*[^\W_])?")  # Unicode letters and digits, inner . _ - kept (v1.2, file.py)
STOP = frozenset(
    "a an the and or of to in on for with at by from is are was were be been it its this that these those what which "
    "who when where why how does do did has have had can could should would will my me i you your we our "
    "us he she they them as any all some so if then than there here about into over just".split()
)


class NotFound(LookupError):
    pass


def zoom(tree: Tree, target: str) -> str:
    """`start+n`: n = 1 verbatim message, else child lines; `start..end` verbatim episode range; or a message id."""
    rm = re.fullmatch(r"(\d+)\.\.(\d+)", target.strip())
    if rm:
        a, b = int(rm[1]), int(rm[2])
        if 0 <= a <= b < tree.count:
            out = []
            for idx in range(a, min(b + 1, a + 200)):
                m = tree.messages[idx]
                out.append(f"{idx}+1 {stamp(m['at'])} {m['who']} [{m['id']}]:\n{m['text']}\n")
            return "".join(out)
        raise NotFound(f"no episode range {target!r}: store has {tree.count} messages")
    part = parse_ref(target)
    if part is None and target in tree.ids:
        part = (0, tree.ids[target])
    if part is None or not tree.exists(*part):
        roots = ", ".join(ref(*r) for r in tree.roots()) or "none (empty tree)"
        raise NotFound(f"no line {target!r}: give start+n with n a power of 2 and start a multiple of n, start..end, or a message "
                       f"id. The tree's roots: {roots}.")
    l, i = part
    if l == 0:
        m = tree.messages[i]
        return f"{i}+1 {stamp(m['at'])} {m['who']} [{m['id']}]:\n{m['text']}\n"
    return tree.line(l - 1, 2 * i) + "\n" + tree.line(l - 1, 2 * i + 1) + "\n"


def words(text: str) -> list[str]:
    return [w for w in WORD.findall(text.lower()) if w not in STOP]


def search(tree: Tree, query: str, k: int = 8, snippet: int = 300) -> list[dict]:
    """The k messages that best match `query` (BM25 over verbatim text; newer wins a tie)."""
    q = set(words(query))
    if not q or not tree.count:
        return []
    docs = [Counter(words(m["text"])) for m in tree.messages]
    lens = [sum(d.values()) for d in docs]
    avg = sum(lens) / len(lens) or 1.0
    df = Counter(w for d in docs for w in q if w in d)
    n = len(docs)
    scored = []
    for i, d in enumerate(docs):
        s = 0.0
        for w in q:
            f = d.get(w, 0)
            if f:
                idf = math.log(1 + (n - df[w] + 0.5) / (df[w] + 0.5))
                s += idf * f * 2.2 / (f + 1.2 * (0.25 + 0.75 * lens[i] / avg))
        if s > 0:
            scored.append((s, i))
    scored.sort(key=lambda x: (-x[0], -x[1]))
    out = []
    for s, i in scored[:k]:
        m = tree.messages[i]
        text = " ".join(m["text"].split())
        out.append({"ref": f"{i}+1", "id": m["id"], "at": m["at"], "who": m["who"], "score": round(s, 3),
                    "text": text[:snippet] + (" [...]" if len(text) > snippet else "")})
    return out
