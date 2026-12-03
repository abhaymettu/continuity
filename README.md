# continuity

Local memory of one long conversation for an AI agent that restarts. Every message is kept verbatim in an
append-only log. Two read layers sit over that log.

- **L1, the tree.** A binary tree of one-line summaries, and a view of the whole conversation under a fixed byte
  budget: recent messages at full resolution, older spans folded into broader lines. `zoom` opens any line back down
  to the verbatim turns.
- **L2, the index.** A derived SQLite FTS5 index of the same log, read through strictly read-only SQL: list
  sessions, rank messages by bm25, read a turn range, or run any `SELECT`.

Flat compaction rewrites history into one summary and discards the source. Here the source stays on disk, the summary
is a tree, and the raw log is searchable, so an agent can orient from the view and then go to the exact turn.

The tree is Victor Taelin's. Its shape, the view's merge rule and the summary value order are ported from
[uniichat](https://github.com/VictorTaelin/uniichat) (`Memory.ts`, `prompt.txt`). The index follows Arjun Kumar's
[The Bitter Lesson for Agent Memory](https://hatchery.build/blog/the-bitter-lesson-for-agent-memory) (Hatchery):
give the agent its immutable raw log, FTS5 and SQL, and let it search at query time instead of encoding memory at
ingest. In that article's terms, `messages.jsonl` is the event log and both layers here are scent indexes into it.
Python standard library only; the host brings its own model through `--cmd`, and an MCP server ships in the box.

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
      |
      v
 index.sqlite              derived, rebuilt at will: messages + messages_fts (FTS5) + sessions view
      +-- sessions          threads with turn counts, UTC spans, seq bounds
      +-- fts QUERY         bm25 over every message, snippets, zoomable refs
      +-- read A..B         verbatim turns by seq
      +-- query SQL         one read-only SELECT, authorizer allowlist, 2 s, at most 500 rows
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

continuity sessions --store mem --since 2026-12-01
continuity fts      --store mem "ship v2" --limit 5   # 7+1 2026-12-02T09:30 user (t1): decided: [ship] [v2] on Thursday
continuity read     --store mem --from-seq 7 --to-seq 12
continuity query    --store mem "SELECT who, count(*) FROM messages GROUP BY who"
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
| `index` | builds or refreshes `index.sqlite`; `--rebuild` from scratch | the index only |
| `sessions` | threads with turn counts, UTC first and last time, seq bounds; `--since`, `--until` | the index only |
| `fts` | top `--limit` messages by FTS5 bm25, with snippets and `seq+1` refs; `--thread ID` | the index only |
| `read` | verbatim messages `--from-seq A --to-seq B`; `--thread ID` | the index only |
| `query` | one read-only SQL statement over `messages`, `messages_fts`, `sessions` | the index only |
| `mcp` | MCP server over stdio with six tools | the index only |

Every flag is spelled whole. A second writer exits 75 at once. Readers take no lock, so another agent's store can be
read in place. The L2 verbs refresh the derived index when the scope is writable; with `--read-only`, or on a store
they cannot write, they write nothing and read a matching index or an in-memory one built from the log. `ingest`
keeps the index current.

`fts` and `search` answer the same question. `search` ranks over the L1 tree in memory with no index; `fts` uses
FTS5, so it scales to long logs, returns snippets and filters by thread. Phrase, `NEAR`, prefix and column queries go
through `query`:

```sh
continuity query --store mem "SELECT rowid, snippet(messages_fts, 0, '[', ']', '...', 12) FROM messages_fts
                              WHERE messages_fts MATCH 'NEAR(dry run, 3)' ORDER BY bm25(messages_fts)"
```

## Read-only SQL

`messages(seq, id, at, utc, who, text, thread, scope, locator)` holds one row per message, `seq` its place in the
log and `locator` its zoomable leaf `seq+1`. `messages_fts` is FTS5 over `text`, `who` and `thread`.
`sessions(session, first_at, last_at, turn_count, first_seq, last_seq, preview)` has one row per thread.

A query runs on a connection opened read-only, with `query_only` on and a `set_authorizer` allowlist: `SELECT`,
reads of those tables, and a fixed list of pure functions. Writes, `ATTACH`, `PRAGMA`, `VACUUM`, transactions and
functions such as `load_extension` are refused. One statement per call, 2 seconds, `--limit` rows (default 100,
at most 500). Each scope has its own index file and attaching is impossible, so `--scope shared` never sees another
scope.

## MCP

`continuity mcp --store DIR [--scope S] [--read-only]` speaks the Model Context Protocol over stdio with no
dependencies. Tools: `memory_view`, `memory_zoom` (L1), `sessions_list`, `sessions_search`, `sessions_read`,
`sessions_query` (L2). One server serves one scope.

```sh
claude mcp add continuity -- continuity mcp --store ~/agent-memory --read-only     # Claude Code
codex mcp add continuity -- continuity mcp --store ~/agent-memory --read-only      # Codex
```

Any other client: command `continuity`, args `["mcp", "--store", "/path/to/store", "--read-only"]`.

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
- L1 readers never write. L2 readers write only the derived index, and nothing with `--read-only`.
- `index.sqlite` holds the log to its last complete line; a missing, corrupt or mismatched index is rebuilt and
  swapped in whole.
- No SQL statement reaching `query` or `sessions_query` can write, attach, change a pragma or run past 2 seconds.
- A query in one scope sees only that scope.

Each property above is pinned by a test in `tests/`.

## Files

Per scope: `messages.jsonl` (verbatim), `nodes.jsonl` (one record per node, written once), `index.json` (saved views
and retry counts, rebuilt when lost), `.lock`, and the derived `index.sqlite` with `.index.lock`. Per store: `capture-queue.jsonl` (appended by the host) and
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
