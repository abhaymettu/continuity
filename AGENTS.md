# AGENTS.md

Notes for coding agents working in this repository. User-facing docs are in [README.md](README.md); the full contract, with numbered sections the code and tests cite, is [DESIGN.md](DESIGN.md).

## Layout

| Path | What |
|---|---|
| `src/continuity/tree.py` | the append-only message stream and the binary tree of one-line summaries; store files and locking |
| `src/continuity/build.py` | builds every ready node in order: sources that fit are free, the rest go to the compactor |
| `src/continuity/compactor.py` | what writes a node's line: the `--cmd` subprocess, or clipping with no model |
| `src/continuity/view.py` | the age-fading view under a byte budget, and its merge rule |
| `src/continuity/read.py` | `zoom` by reference or id, and BM25 `search` over the tree |
| `src/continuity/index.py` | L2: the derived SQLite FTS5 index and the read-only SQL connection |
| `src/continuity/mcp.py` | the stdio MCP server and its six tools |
| `src/continuity/adapter.py` | message sources (JSONL file, shared log) and scope gating |
| `src/continuity/captures.py` | the host-written capture queue and its review ledger |
| `src/continuity/cli.py` | argument parsing and the `continuity` entry point |
| `tests/` | one test file per area; `tests/fixtures/` holds sample logs |
| `docs/assets/` | the README diagram (`architecture.png`) and the HTML it is rendered from |

`tree.py`, `view.py`, `build.py` and `compactor.py` carry rules ported from uniichat under Apache-2.0 (see `NOTICE`).

## Commands

```sh
uv sync
uv run pytest -q
uv run ruff check src tests
uv run ty check src tests
```

CI runs all three checks on Python 3.11 and 3.13 for every push to `main` and every pull request. All must pass before a change lands.

## Invariants

- **No runtime dependencies.** Python 3.11+ standard library only. `dependencies = []` in `pyproject.toml` stays empty; dev tools go in the `dev` group.
- **The log is append-only.** Nothing rewrites or deletes a line of `messages.jsonl` or `nodes.jsonl`. A node is written once. The one permitted cut is a torn last line, under the lock.
- **Crash safety.** Every record is one line, written and fsynced before the next. `index.json` and `index.sqlite` are rebuilt to a temporary file and swapped in with `os.replace`. A build killed at any point and run again writes no node twice.
- **Scopes are isolated.** Each scope is its own directory and its own index file. No code path reads two scopes into one tree, summary or query. `--scope shared` is fail-closed.
- **SQL stays read-only.** Queries run on a `mode=ro` connection with `PRAGMA query_only` and a `set_authorizer` allowlist, one statement per call, a 2 second limit and at most 500 rows. Widen the allowlist only with a test that proves the new function cannot write, attach or reach another scope.
- **Readers never write the logs.** L1 readers write nothing. L2 readers write only the derived index, and nothing with `--read-only`.
- **One writer.** A second writer exits 75 at once; readers take no lock. A tree opened read-only refuses every write
  with `PermissionError` (an explicit check, never `assert`, so `python -O` keeps it), and a failed open releases its lock.

## Editing

- A change to behavior updates `DESIGN.md` in the same commit and adds or changes a test that names the property.
- Keep the view's merge rule, the leaf size (512 bytes) and the summary value order as DESIGN.md states them; prompt caches depend on views growing only by appended lines between merges.
- `tests/test_public_hygiene.py` fails on any tracked file that holds a local home path, an email address, an API token or a hidden tool directory. Keep scratch files, review receipts and caches out of git.
- Python line length is 120 (ruff).
