# continuity

An AI agent that restarts every day loses what it knew yesterday. Most memory tools fix this with compaction: they rewrite the history into one summary and drop the source, so any detail the summary missed is gone for good.

continuity keeps every message verbatim in an append-only log and gives the agent two ways back into it. A summary tree fits the whole conversation into a fixed byte budget and zooms down to any exact turn. A SQLite FTS5 index searches the same log through read-only SQL. Python standard library only, with a CLI and a stdio MCP server.

![Architecture: messages.jsonl, the verbatim append-only log, feeds two read layers. L1 is a summary tree whose view keeps recent turns verbatim and folds older spans in pairs. L2 is a derived SQLite FTS5 index read through read-only SQL. Both layers serve the continuity CLI and the continuity mcp server.](https://raw.githubusercontent.com/abhaymettu/continuity/main/docs/assets/architecture.png)

## How it works

- **The log.** `messages.jsonl` holds one record per message, verbatim, appended once and never rewritten. Each scope has its own.
- **L1, the tree.** Each message is a leaf line of at most 512 bytes, and sibling pairs merge into one line. `view --budget B` prints the whole conversation under `B` bytes: recent turns verbatim, older spans folded. Between merges a new view is the old one with lines appended, so a prompt cache keeps its prefix. `zoom` opens any line one level down, all the way to the verbatim message.
- **L2, the index.** `index.sqlite` is derived from the log and rebuilt at will. `fts` ranks messages by bm25, `read` returns a range of turns, and `query` runs one read-only `SELECT`.
- **Your model, your host.** `build` calls whatever command you pass in `--cmd` to write summaries. Without one, it clips instead and never calls a model.

The tree is ported from Victor Taelin's [uniichat](https://github.com/VictorTaelin/uniichat) (`Memory.ts`, `prompt.txt`): its shape, the view's merge rule and the summary value order. The index follows Arjun Kumar's [The Bitter Lesson for Agent Memory](https://hatchery.build/blog/the-bitter-lesson-for-agent-memory) (Hatchery): give the agent its raw log, FTS5 and SQL, and let it search at query time.

## Quickstart

```sh
uv tool install git+https://github.com/abhaymettu/continuity
# or: pip install git+https://github.com/abhaymettu/continuity
```

Python 3.11 or later, on Linux or macOS. Connect it to an agent:

```sh
claude mcp add continuity -- continuity mcp --store ~/agent-memory --read-only     # Claude Code
codex mcp add continuity -- continuity mcp --store ~/agent-memory --read-only      # Codex
```

Any other MCP client: command `continuity`, args `["mcp", "--store", "/path/to/store", "--read-only"]`. The server exposes `memory_view` and `memory_zoom` (L1), and `sessions_list`, `sessions_search`, `sessions_read` and `sessions_query` (L2).

Feed it messages, one JSON object per line:

```json
{"id": "t1#7", "at": "2026-12-02T09:30:00Z", "who": "user", "text": "decided: ship v2 on Thursday", "thread": "t1", "scope": "main"}
```

```sh
continuity ingest --store mem --from messages.jsonl
continuity build  --store mem --cmd "my-model-cli"      # prompt on stdin, {"lines": [...]} on stdout
continuity view   --store mem --budget 96000            # paste into the next session's context
continuity zoom   --store mem 1024+64                   # a line's two halves; t1#7 opens one message
continuity fts    --store mem "ship v2" --limit 5
continuity query  --store mem "SELECT who, count(*) FROM messages GROUP BY who"
```

A view line reads `start+n MM-DD HH:MM|text`: the span it covers, the time of its first message, and its summary.

## CLI

| Verb | Does |
|---|---|
| `ingest` | appends new messages by id; `--scope S`, `--since ISO`, `--dry-run` |
| `build` | writes every ready node; a failing `--cmd` delays its nodes, and after 3 failed builds they keep clipped text |
| `view` | the whole conversation under `--budget` bytes |
| `zoom` | a line's two children, or one message verbatim |
| `search` | top `--k` messages by BM25 over the tree, with no index |
| `stats` | counts, roots and last build time |
| `captures` | durable decisions the host queued, deduped, with a review ledger |
| `index` | builds or refreshes `index.sqlite`; `--rebuild` starts from scratch |
| `sessions` | threads with turn counts, UTC time spans and seq bounds |
| `fts` | top `--limit` messages by FTS5 bm25, with snippets and zoomable refs |
| `read` | verbatim messages `--from-seq A --to-seq B` |
| `query` | one read-only SQL statement over `messages`, `messages_fts` and `sessions` |
| `mcp` | the stdio MCP server |

A second writer exits 75 at once. Readers take no lock, so one agent can read another's store in place. Phrase, `NEAR` and prefix searches go through `query` with `MATCH`. Every verb and flag: `continuity --help`.

## Scopes and withholding

`--store DIR` holds one tree per scope at `DIR/<scope>/`, and scopes never merge, so no summary mixes two of them. `--scope shared` admits only records tagged `scope: "shared"` or `shared: true`. `--withhold REGEX` skips a record whose thread, title or author matches and replaces matching text with `[withheld: client text]`.

Every ingest also replaces secrets in message text (provider API keys, JWTs, `Bearer` tokens, `password=`-style assignments, PEM private keys) with `[REDACTED:secret]` before anything is written; git SHAs, UUIDs and ordinary prose pass unchanged.

## Guarantees

| Layer | Guarantee |
|---|---|
| Log | Messages are appended once and never rewritten. A torn last line is cut off by the next writer. |
| L1 | `view(budget)` stays strictly under `budget` bytes and covers the stream to its last message. |
| L1 | `zoom` reaches the verbatim message from any root, one level at a time. |
| L1 | A build killed at any point and run again writes no node twice. |
| L2 | A missing, corrupt or stale `index.sqlite` is rebuilt and swapped in whole. |
| L2 | No statement reaching `query` can write, attach, change a pragma or run past 2 seconds. |
| Scopes | A query in one scope sees only that scope. |

Each guarantee is pinned by a test in `tests/`. The full contract, file layout and build order are in [DESIGN.md](DESIGN.md).

## Development

```sh
uv sync
uv run pytest -q
uv run ruff check src tests
uv run ty check src tests
```

Notes for coding agents are in [AGENTS.md](AGENTS.md).

## License

MIT ([LICENSE](LICENSE)). The rules ported from uniichat remain under Apache-2.0; see [NOTICE](NOTICE).
