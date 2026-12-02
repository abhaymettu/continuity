# continuity: design

One continuous memory of a long conversation, for an agent that restarts. A port of the memory tree in
VictorTaelin/uniichat (`Memory.ts`, Apache-2.0) to a small Python package with no model vendor and no host coupling.

## Contract

1. **Store.** `--store DIR` holds one tree per scope at `DIR/<scope>/`: `messages.jsonl`, `nodes.jsonl`,
   `index.json`, `.lock`. Scopes never share a tree, so no summary mixes two scopes. Default scope `main`.
2. **Messages.** A message is `{id, at, who, text, thread, scope}`; `id` is unique within a scope. A scope name is
   1 to 32 characters of `a-z`, `0-9`, `_`, `-`, starting with a letter or digit. A timestamp without an offset is
   read as UTC. `ingest` appends
   each new id once, oldest `at` first within a batch, with `i` = its place in the stream from 0. A known id is
   skipped, so ingesting the same batch twice changes nothing. Records are append-only.
3. **Tree.** Node `(0, i)` is message `i` as one line of at most 512 bytes of UTF-8. Node `(l, i)` merges
   `(l-1, 2i)` and `(l-1, 2i+1)`; it exists once both children do. Its reference is `start+n` with
   `start = i * 2^l`, `n = 2^l`. A node's source is `who: text` (leaf) or its two children's lines (merge). A source
   that fits 512 bytes is the node itself (`how: fit`); otherwise the compactor writes it (`how: model`).
4. **Compactor.** `summarize(input, context) -> line | None`, batched as `summarize_batch(items, context)`.
   The prompt gives UniChat's value order: the user's words near verbatim, then lasting decisions, effects and
   failures, then findings and open questions, then tool steps. A `None` answer (refusal, empty) makes the node its
   source clipped to 512 bytes (`how: clip`). A line over 512 bytes is asked once more with the overrun named, then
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
   joined and clipped), and in the last resort drops the oldest lines with a count line. So a partly built tree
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
     reading. All patterns are matched case-insensitively. Any record whose `thread`, `thread_title`, `title`, or
     `who` matches is skipped whole (`skipped_thread`); any record whose `text` matches has `text` replaced by
     `[withheld: client text]` before ingest (`withheld_messages`). A marker that matches a pattern is refused.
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
11. **CLI.** `continuity {ingest,build,view,zoom,search,stats,captures} --store DIR [--scope S]` (every flag must be
    spelled whole, an abbreviation is an error). `ingest` takes `--from` (`-`, file, or directory of `*.jsonl`), either
    `--scopes A,B` or `--scope S` (mutually exclusive), `--withhold REGEX` and `--withhold-client`, `--since ISO`, and
    `--dry-run` (validates, filters, withholds, and counts duplicates read-only without locking or writing). `build`,
    non-dry-run `ingest`, and `captures --mark-*` take their lock; a second writer exits 75 at once. `view`, `zoom`,
    `search`, `stats`, read-only `captures`, and `ingest --dry-run` take no lock and write nothing, so a read-only
    store (another agent's) can be read.

## Not in scope

Model vendors (the host passes `--cmd`), message pages and images (UniChat `Clip.ts`), a server, imports.
