# continuity

Local memory of one long conversation for an AI agent that restarts. Every message is kept verbatim. A binary tree of
one-line summaries sits over the messages, and a view of the whole conversation fits a fixed byte budget: recent
messages at full resolution, older spans folded into broader lines. `zoom` opens any line back down to the verbatim
turns.

Flat compaction rewrites history into one summary and discards the source. Here the source stays on disk and the
summary is a tree, so resolution falls with age and every span can be reopened.

The architecture is Victor Taelin's. The tree, the view's merge rule and the summary value order are ported from
[uniichat](https://github.com/VictorTaelin/uniichat) (`Memory.ts`, `prompt.txt`). This package is that memory alone,
in Python with no dependencies; the host brings its own model through `--cmd`.

## Mechanism

```
 messages.jsonl            verbatim, append-only, one store per scope
      |
      | ingest             scope gate; optional pattern withholding
      v
 leaves    0+1  1+1  2+1  3+1  4+1  5+1  6+1  7+1      one line of at most 512 bytes per message
 merges      0+2       2+2       4+2       6+2          two sibling lines become one
                 0+4                 4+4                (a pair that fits is joined; otherwise --cmd writes it)
                           0+8
      |
      +-- view --budget B   whole conversation, oldest first, under B bytes; old pairs merge first
      +-- zoom start+n      a line's two halves; n = 1 is the verbatim message
      +-- search QUERY      BM25 over verbatim text, hits as zoomable leaves
      +-- captures          host-written queue of durable decisions, deduped, with a review ledger
```

A view line is `start+n MM-DD HH:MM|text`: the span it covers, the time of its first message, its summary. When the
view passes its budget, the most due sibling pair merges into its parent, with due `(T + 1) / 2^l - i` (`T` the
view's end, `l` the level, `i` the index), until the view is at most half the budget. Between merges a new view is
the old one with lines appended, so a prompt cache keeps its prefix.

## Install

```sh
uv tool install git+https://github.com/abhaymettu/continuity
# or
pip install git+https://github.com/abhaymettu/continuity
```

Python 3.11 or later. POSIX file locks, so Linux or macOS.

## Quickstart

One message per line, `{id, at, who, text, thread, scope}`:

```json
{"id": "t1#7", "at": "2026-12-02T09:30:00Z", "who": "user", "text": "decided: ship v2 on Thursday", "thread": "t1", "scope": "main"}
```

```sh
continuity ingest   --store mem --from messages.jsonl
continuity build    --store mem --cmd "my-model-cli"     # prompt on stdin, reply on stdout
continuity view     --store mem --budget 96000           # paste into the next session's context
continuity zoom     --store mem 1024+64                  # a line's two halves
continuity zoom     --store mem t1#7                     # a message whole, by id
continuity search   --store mem "ship v2"
continuity captures --store mem --limit 20
```

`build` without `--cmd` clips each source that does not fit, with no model call. With `--cmd`, the command reads the
prompt on stdin and prints `{"lines": [...]}`. A command that fails or times out delays its nodes to the next build;
a node that fails 3 builds keeps its clipped source, so the memory never stalls on an outage.

## CLI

| Verb | Does | Writes |
|---|---|---|
| `ingest` | appends new messages by id; `--scopes a,b` or `--scope S`, `--since ISO`, `--dry-run` | yes, under lock |
| `build` | writes every ready node and saves the views in `--views` | yes, under lock |
| `view` | the whole conversation under `--budget` bytes | no |
| `zoom` | a line's two children, or a message verbatim | no |
| `search` | top `--k` messages by BM25 | no |
| `stats` | counts, roots, last build | no |
| `captures` | unreviewed lines from `capture-queue.jsonl`; `--mark-reviewed REF` appends to the ledger | only `--mark-*` |

Every flag is spelled whole. A second writer exits 75 at once. Readers take no lock, so another agent's store can be
read in place.

## Scopes and withholding

`--store DIR` holds one tree per scope at `DIR/<scope>/`. Scopes never merge, so no summary mixes two of them.
`--scope shared` is fail-closed: only records tagged `scope: "shared"` or `shared: true` enter.

Withholding takes patterns from the caller. `--withhold REGEX` (repeatable) and `--withhold-client`, which adds the
patterns in `CONTINUITY_WITHHOLD_PATTERNS` (one regex per line), are matched case-insensitively. A record whose
thread, title or author matches is skipped whole; a matching text becomes `[withheld: client text]`.
`--withhold-client` with no patterns set refuses. `captures` filters by the same variable unless `--no-client-filter`.

## Guarantees

- Every complete node is built exactly once; a source that fits is its own line, with no model call.
- `view(budget)` is strictly under `budget` bytes and covers the stream to its last message, oldest first.
- Between merges a new view equals the old one with lines appended.
- `zoom` reaches the verbatim message from any root, one level at a time.
- A build killed at any point and run again writes no node twice; a torn last line is cut off.
- Readers never write.

Each property above is pinned by a test in `tests/`.

## Files

Per scope: `messages.jsonl` (verbatim), `nodes.jsonl` (one record per node, written once), `index.json` (saved views
and retry counts, rebuilt when lost), `.lock`. Per store: `capture-queue.jsonl` (appended by the host) and
`capture-reviewed.jsonl`. Design and invariants: [DESIGN.md](DESIGN.md).

## Development

```sh
uv sync
uv run pytest -q
uv run ruff check src tests
uv run ty check src tests
```

## License

MIT ([LICENSE](LICENSE)). The rules ported from uniichat remain under Apache-2.0; see [NOTICE](NOTICE).
