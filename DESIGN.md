# continuity: design

One continuous memory of a long conversation, for an agent that restarts. Two layers over one immutable log. L1 is a
port of the memory tree in VictorTaelin/uniichat (`Memory.ts`, Apache-2.0): an age-fading view under a byte budget
and zoom. L2 is a derived SQLite FTS5 index over the same log with strictly read-only SQL, after Arjun Kumar's "The
Bitter Lesson for Agent Memory" (Hatchery): give the agent the raw record and plain search tools rather than a
curated memory. A small Python package, standard library only, no model vendor, no host coupling.

## Contract

1. **Store.** `--store DIR` holds one tree per scope at `DIR/<scope>/`: `messages.jsonl`, `nodes.jsonl`,
   `index.json`, `.lock`, and the derived L2 cache `index.sqlite` with its `.index.lock` (12). Scopes never share a tree, so no summary mixes two scopes. Default scope `main`.
2. **Messages.** A message is `{id, at, who, text, thread, scope}`; `id` is unique within a scope. A scope name is
   1 to 32 characters of `a-z`, `0-9`, `_`, `-`, starting with a letter or digit. A timestamp without an offset is
   read as UTC. `ingest` appends
   each new id once, oldest `at` first within a batch, with `i` = its place in the stream from 0. A known id is
   skipped, so ingesting the same batch twice changes nothing. Records are append-only. Invisible characters that
   can smuggle text past a reader (Unicode tags, bidi controls, zero-width spaces and marks, word joiners, the BOM;
   not the joiners U+200C/U+200D) are removed from `text`, `who` and `thread` on ingest and from every node line.
   Secrets are redacted from `text` on ingest (`redact.py`, pure regex, no entropy guess): provider keys (`sk-`,
   `ghp_`, `github_pat_`, `xox?-`, `AKIA`/`ASIA`, Stripe, Google, GitLab), JWTs, `Bearer` tokens, `api_key`/`password`/
   `*_token` assignments and PEM private-key blocks become `[REDACTED:secret]`, key names kept; git SHAs, UUIDs and
   thread ids pass unchanged. `ingest` reports `redacted_secrets` when it is above zero.
3. **Tree.** Node `(0, i)` is message `i` as one line of at most 512 bytes of UTF-8. Node `(l, i)` merges
   `(l-1, 2i)` and `(l-1, 2i+1)`; it exists once both children do. Its reference is `start+n` with
   `start = i * 2^l`, `n = 2^l`. A node's source is `who: text` (leaf) or its two children's lines (merge). A source
   that fits 512 bytes is the node itself (`how: fit`); otherwise the compactor writes it (`how: model`).
4. **Compactor.** `summarize(input, context) -> line | None`, batched as `summarize_batch(items, context)`.
   The prompt gives UniChat's value order: the user's words near verbatim, then lasting decisions, effects and
   failures, then findings and open questions, then tool steps. A `None` answer (refusal, empty) makes the node its
   source clipped to 512 bytes (`how: clip`). The prompt's tags carry a fresh random mark the data does not hold,
   so a message cannot close its own fence; the reply's first `{"lines": [...]}` object is read wherever it sits
   among other text or braces. An empty `--cmd` is refused (exit 1), never read as "no model". A line over 512 bytes is asked once more with the overrun named, then
   cut (`how: cut`). The retry counts against `max_calls`; with no call left, or when the retry cannot reach the
   compactor, the first answer is cut at once (the node has a model answer, so no attempt is counted and the round
   goes on). A compactor that cannot be reached raises `Unavailable`: the round stops, each node of the
   failed batch counts one attempt, and a node at 3 failed rounds is built clipped, so an outage delays and never
   blocks. Build order: each round first writes every ready node whose source fits 512 bytes (no call, and it may
   unlock its parent, so this repeats until nothing more fits), then spends calls on the ready nodes that need one in
   UniChat's order (by the last message a node covers, lower level first at a tie), up to `jobs` batches of at most
   `batch_items` nodes and at most 90,000 bytes of input each (a bound on one prompt's size). Without `--cmd` the clip
   compactor's batches count against `max_calls` the same way. So a build cut short by `max_calls` or an outage has spent its calls on the oldest-ending
   nodes; batching means a parent waits for the round after its children (UniChat's exact one-at-a-time order is
   given up for fewer calls). A leaf call reads the whole message up to 8,000 bytes; a longer one is its first 5,000
   and last 3,000 bytes with the cut named and `zoom start+1` pointed to (the message stays whole in the store).
5. **Crash safety.** Every record is one line, written and fsynced before the next. `nodes.jsonl` and
   `messages.jsonl` are the truth; a torn last line is cut off by the next writer (under the lock). A node already in
   `nodes.jsonl` is never written again, so a build killed at any point and run again writes each node exactly once.
   `index.json` (attempts, saved views, last build time) is rewritten atomically and rebuilt from the logs when lost.
6. **View.** `view(budget)` is lines covering messages `0..count-1`, oldest first, one line per node:
   `start+n MM-DD HH:MM|text` (the time of the node's first message, local). Its bytes, newlines included, stay
   strictly under `budget`. Past `budget`, the oldest-most-due sibling pairs merge to their parent until the view is
   at most half the budget: due = `(T + 1) / 2^l - i`, `T` the view's end, highest first, the oldest of equals
   (UniChat `merge`). `build` saves the parts per budget, so between merges a new view equals the old one with
   lines appended at its end (a prompt cache keeps its prefix). It saves a merge only when nothing is left to build,
   so every saved part is built and the merge follows due order; a build cut short saves the parts reached to the
   end, unmerged. `view` itself never writes: it reaches the saved parts to the stream's end in memory, merges in
   memory in due order over every complete node if needed (a parent not built yet shows as its children's lines
   joined and clipped), and in the last resort drops the oldest lines with a count line; the newest line is never
   dropped to make room for that count line. A budget that is not positive is refused. So a partly built tree
   still fades oldest first.
7. **Zoom.** `zoom(start+n)`: n = 1 prints message `start` whole, verbatim, with its id; n > 1 prints the two child
   lines. A message id (as the adapter gave it) zooms to its leaf. A bad reference lists the tree's roots.
8. **Search.** `search(query, k)` ranks messages by BM25 over their verbatim text and prints the top k as leaf lines
   with their id, for a caller that has a question rather than a reference. Words are lowercased runs of Unicode
   letters and digits (inner `.`, `_`, `-` kept: `v1.2`, `file.py`); a short English stop list (articles, pronouns,
   auxiliaries) is dropped, never `not`, `no` or `yes`.
9. **Adapter.** `messages(since) -> iterable of message dicts`. The package ships `JsonlAdapter` (one message per
   line), `SharedLogAdapter` (file, directory of `*.jsonl`, or stream, with fail-closed scope gating and optional
   pattern withholding), and fixtures (`messages.jsonl`, `shared_log.jsonl`); a host writes its own adapter and
   pipes JSONL into `ingest` or points `--from` at a log path.
   - **Shared-scope gating (`--scope shared`):** fail-closed. Only records explicitly tagged `scope: "shared"` (or
     `shared: true` with no conflicting scope) are admitted; `personal`, `private`, or untagged records are dropped and
     counted in `skipped_scope`.
   - **Withhold (`--withhold REGEX`, repeatable, and `--withhold-client`):** the package names no one. Patterns come
     from the caller: `--withhold` on the command line, and `--withhold-client` adds the patterns in
     `CONTINUITY_WITHHOLD_PATTERNS` (one Python regex per line); `--withhold-client` with none set refuses before
     reading. All patterns are matched case-insensitively. Any record whose `id`, `thread`, `thread_title`, `title`, or
     `who` matches is skipped whole (`skipped_thread`); any record whose `text` matches has `text` replaced by
     `[withheld: client text]` before ingest (`withheld_messages`). A marker that matches a pattern is refused. A value matches as written or as a reader sees it: invisible format
     characters removed, NFKC-folded, spaces collapsed, and `_` read as a space (`\bacme\b` matches `acme_room`).
     One scope rule serves every ingest path (`--scope`, `--scopes`, default): a string `scope` names it, else
     `shared: true` means `shared`, else `main`; a record whose `scope` and `shared` disagree is dropped, and a
     `scope` that is not a string is an error.
     With `--scopes`, records outside the taken scopes are dropped first, so they never count as withheld. A string
     pattern passed to the Python API (`SharedLogAdapter`, `apply_withhold`, `list_captures`) is case-insensitive too.
10. **Captures.** `continuity captures --store DIR` reads `DIR/capture-queue.jsonl` (append-only `{at, ref, text}` rows
    from build hooks) and `DIR/capture-reviewed.jsonl` (append-only `{id, ref, at, by}` ledger) without locking or
    writing. Each row gets a stable 8-hex id (`sha256(ref|flat(text))[:8]`). Listing drops lines matching
    `CONTINUITY_WITHHOLD_PATTERNS` (none when unset; `--no-client-filter` turns it off; counted in `filtered_client`),
    deduplicates by `ref` or normalized text (keeping first),
    skips reviewed rows (unless `--all`), keeps the newest `--limit` (default 20) within `--max-bytes` (default 6000) in
    chronological order oldest first, and tolerates missing files or torn/malformed lines. `--mark-reviewed TARGET ...` (matching by
    `ref` or `id`) or `--mark-all-reviewed` appends to `capture-reviewed.jsonl` under `DIR/.captures.lock` (exit 75 on
    lock contention) and fsyncs. A torn last line in the ledger is ended with a newline before the append, so the new
    record stays readable; marking has no count cap.
11. **CLI.** `continuity {ingest,build,view,zoom,search,stats,captures,index,sessions,fts,read,query,mcp} --store
    DIR [--scope S]` (every flag must be spelled whole, an abbreviation is an error). `ingest` takes `--from` (`-`,
    file, or directory of `*.jsonl`), either `--scopes A,B` or `--scope S` (mutually exclusive), `--withhold REGEX`
    and `--withhold-client`, `--since ISO`, and `--dry-run` (validates, filters, withholds, and counts duplicates
    read-only without locking or writing). `build`, non-dry-run `ingest`, and `captures --mark-*` take their lock; a
    second writer exits 75 at once. `view`, `zoom`, `search`, `stats`, read-only `captures`, and `ingest --dry-run`
    take no lock and write nothing, so a read-only store (another agent's) can be read. A non-dry-run `ingest` that
    added messages to a scope then refreshes that scope's index (12); an index failure is reported on stderr and never
    fails the ingest, since the next reader rebuilds it.
12. **Index (L2).** `DIR/<scope>/index.sqlite` is a derived cache of that scope's `messages.jsonl`, never a source of
    truth: deleting it loses nothing. Tables: `messages(seq INTEGER PRIMARY KEY, id, at, utc, who, text, thread,
    scope, locator)` with `seq` = the message's `i`, `text` its verbatim text, `utc` its `at` in UTC
    (`YYYY-MM-DDTHH:MM:SS.mmmZ`, so text order is time order), `locator` = `<seq>+1` (its zoomable leaf);
    `messages_fts` = `fts5(text, who, thread, content='messages', content_rowid='seq', tokenize='unicode61')`; the
    view `sessions(session, first_at, last_at, turn_count, first_seq, last_seq, preview)`, one row per `thread`
    (a message without a thread is in the session NULL), `first_at`/`last_at` in UTC, `preview` the first 160
    characters of the session's first message; and `meta` (internal). `PRAGMA user_version` holds the schema
    version. `meta` records the log's device, inode, the byte offset indexed to, the row count, and the SHA-256 of
    the last indexed line. A refresh, under `DIR/<scope>/.index.lock` (never the writer's `.lock`, so a long
    `build` does not block it), appends only the complete lines past the offset, in one transaction; each must
    carry `i` equal to its row, or the log is refused as corrupt. A torn last line is not indexed. When the index is
    missing, unreadable, of another schema version, or its log no longer matches (other inode, shorter than the
    offset, or a different last indexed line), the refresh rebuilds it whole into `index.sqlite.tmp`, removes any
    `index.sqlite-journal`, and renames it into place, so a reader sees the old index or the new one, never half.
    The journal mode is SQLite's default rollback journal, so a read-only directory can be read without `-wal` or
    `-shm` files. `continuity index --store DIR [--scope S] [--rebuild]` refreshes (or rebuilds) it explicitly.
13. **Readers (L2).** `sessions`, `fts`, `read` and `query` each first make sure the index matches the log: when the
    scope directory exists and is writable and `--read-only` is not given, they refresh it (12). Then they open it
    with `file:...?mode=ro` and `PRAGMA query_only = ON`. When the directory is not writable or `--read-only` is
    given, they never write: they use the on-disk index if it matches the log to its last complete line, and
    otherwise build a private in-memory index from the log, with a note on stderr. A scope with no directory reads
    as empty and nothing is created. They never write `messages.jsonl`, `nodes.jsonl` or `index.json`. `view`,
    `zoom`, `search` and `stats` never open the index.
    - `sessions [--since ISO] [--until ISO] [--limit N]`: sessions whose span overlaps the window (`last_at >= since`,
      `first_at <= until`; ISO times without an offset are UTC), most recently active first.
    - `fts QUERY [--thread ID] [--limit N]`: the query's words (as in 8: lowercased, stop words dropped) each quoted
      as an FTS5 phrase and joined by `OR`, matched in the `text` column only, ranked by FTS5 `bm25` (lower is
      better; ties go to the newer message), each hit with its `seq`, `id`, `at`, `who`, `thread`, `score` (= minus
      bm25), `ref` (`<seq>+1`, zoomable) and a snippet with the hit words in `[ ]`. A query with no words returns
      nothing. FTS5 operators (`NEAR`, prefix `*`, column filters) are reached through `query`. `search` (8) is
      unchanged: BM25 over the L1 tree in memory, no index; `fts` is the same idea at log scale with snippets and a
      thread filter.
    - `read --from-seq A --to-seq B [--thread ID]`: the verbatim messages with `A <= seq <= B` (and that thread),
      oldest first, each as `zoom` prints a leaf.
    - `query SQL [--limit N]`: one read-only SQL statement over `messages`, `messages_fts` and `sessions` (14),
      returning column names, rows, and whether the row cap cut it.
    - Row caps: `--limit` defaults to 100 (8 for `fts`) and is clamped to 1..500 for every reader.
14. **Query safety.** Every L2 statement, the readers' own included, runs on a connection that is read-only twice
    over (`mode=ro` and `query_only`, or `query_only` for the in-memory index) and has a `set_authorizer` allowlist:
    `SELECT`; `READ` of `messages`, `messages_fts` and its shadow tables `messages_fts_*`, `sessions`,
    `sqlite_schema`/`sqlite_master` in the `main` database only (so `meta` is not readable), and a common table
    expression's own rows; `FUNCTION` for a fixed
    list of pure core functions (aggregates, window functions, string, math, date and JSON functions, and FTS5's
    `match`, `bm25`, `snippet`, `highlight`); `RECURSIVE` (a recursive CTE is bounded by the timeout); and the one
    pragma FTS5 reads internally, `data_version`, without a value. Everything else is denied, among them `INSERT`,
    `UPDATE`, `DELETE`, `CREATE`, `DROP`, `ALTER`, `ATTACH`, `DETACH`, any other `PRAGMA`, `REINDEX`, `ANALYZE`,
    `VACUUM`, transactions and savepoints, and the functions `load_extension`, `randomblob`, `zeroblob`,
    `readfile`/`writefile` and `fts5_*` helpers. The connection also has `SQLITE_LIMIT_ATTACHED` 0 and
    `SQLITE_LIMIT_LENGTH` 16 MB, so no attached database and no huge value can be made. A query holding more than one
    statement is refused before it runs. A progress handler interrupts a statement after 2.0 s. A query reads at most
    the row cap plus one row (to report the cut). Errors return as a clear message and exit 1, never a traceback.
    Scope isolation: each scope has its own file, the connection opens only that file, and attaching is impossible,
    so a query under `--scope shared` cannot see another scope's rows.
15. **MCP.** `continuity mcp --store DIR [--scope S] [--read-only]` is a Model Context Protocol server over stdio,
    standard library only: JSON-RPC 2.0, one message per line on stdin and stdout, logs on stderr only. It answers
    `initialize` (echoing the client's `protocolVersion` when it is one of 2024-11-05, 2025-03-26, 2025-06-18,
    2025-11-25, else the newest; capabilities `tools`), `ping`, `tools/list` and `tools/call`; notifications
    (`notifications/initialized` and any message without an `id`) get no reply. An unknown method is `-32601`, bad
    JSON `-32700`, a message that is not a request object `-32600`, bad tool arguments `-32602`. A tool that fails
    (bad reference, refused SQL, timeout) returns `isError: true` with the message, and the server goes on. The
    server is bound to one scope; no tool takes a scope. Tools: `memory_view` (budget, default 32000; L1 view, 6),
    `memory_zoom` (ref or message id; 7), `sessions_list` (since, until, limit), `sessions_search` (query, thread,
    limit), `sessions_read` (from_seq, to_seq, thread), `sessions_query` (sql, limit). L1 tools return the CLI's
    text; L2 tools return JSON. `--read-only` makes the L2 tools use 13's no-write path; L1 tools never write.

## Not in scope

Model vendors (the host passes `--cmd`), message pages and images (UniChat `Clip.ts`), an HTTP server, imports,
vector embeddings, runtime dependencies outside the standard library, and any background consolidation by a model.
