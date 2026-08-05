# codemem-libsql — Install & Config Guide

## 1. Install

### Via npm plugin (recommended)

Add to your `opencode.json`:
```json
{
  "$schema": "https://opencode.ai/config.json",
  "plugin": ["codemem-libsql"]
}
```

OpenCode installs it automatically via Bun at startup.

### As a local file

Copy `dist/plugin/index.js` to `.opencode/plugins/codemem-libsql.js`
(or the global `~/.config/opencode/plugins/` for all projects).

### MiMoCode

Identical — MiMoCode uses the same plugin API under `@mimo-ai/plugin`.
Add to `opencode.json` the same way.

### codemem (kunickiaj) — replace storage layer

Set `CODEMEM_MIGRATE_FROM=codemem` on first run to migrate in-place:
```bash
CODEMEM_MIGRATE_FROM=codemem opencode
```
This renames codemem's existing `memories` table to `memories_old`,
creates the new schema, and backfills all rows. Safe to re-run.

---

## 2. Environment variables

| Variable | Default | Description |
|---|---|---|
| `CODEMEM_DB` | `~/.config/codemem/memory.db` | Local libSQL file path |
| `TURSO_URL` | — | Turso remote primary URL (enables team sync) |
| `TURSO_TOKEN` | — | Turso auth token |
| `CODEMEM_EMBED_URL` | — | Local embedding endpoint e.g. `http://localhost:11434/api/embeddings` |
| `ANTHROPIC_API_KEY` | — | Used by observer compression step |
| `CODEMEM_COMPRESS_MODEL` | `claude-haiku-4-5-20251001` | Model for memory compression |
| `CODEMEM_CHECKPOINT_TURNS` | `8` | Write a checkpoint every N turns |
| `CODEMEM_MIGRATE_FROM` | — | `codemem` or `opencode-mem` to trigger one-time migration |
| `OPENCODE_MEM_DB` | — | Path to opencode-mem DB (when migrating from it) |
| `CODEMEM_SQL_LOG` | — | Set to `1` to log all SQL |
| `CODEMEM_OBSERVER_POLL_MS` | `5000` | How often the observer polls for pending events |
| `CODEMEM_OBSERVER_BATCH` | `10` | Events per observer batch |
| `CODEMEM_DREAM_INTERVAL_MS` | `604800000` (7 days) | How often the Dream maintenance cycle merges duplicate memories |
| `CODEMEM_DREAM_THRESHOLD` | `0.85` | Minimum fused score to consider two memories duplicates |

---

## 3. Embedding setup (optional but recommended)

Without `CODEMEM_EMBED_URL`, retrieval is FTS5-only (BM25).
With it, hybrid FTS5 + vec0 search is enabled.

**Ollama (local, free):**
```bash
ollama pull all-minilm
# Ollama exposes embeddings at http://localhost:11434/api/embeddings
export CODEMEM_EMBED_URL=http://localhost:11434/api/embeddings
```

**OpenAI (1536-dim — change vec0 dimensions in schema.ts):**
```bash
export CODEMEM_EMBED_URL=https://api.openai.com/v1/embeddings
export OPENAI_API_KEY=sk-...
```

---

## 4. Turso team sync (optional)

```bash
# Create a Turso DB
turso db create codemem-team

# Get connection info
turso db show codemem-team --url
turso db tokens create codemem-team

# Set in your shell profile
export TURSO_URL=libsql://codemem-team-yourorg.turso.io
export TURSO_TOKEN=eyJ...
```

All team members set the same `TURSO_URL` and `TURSO_TOKEN`.
Reads are local (embedded replica). Writes sync to the remote.
No schema changes needed between local-only and team mode.

---

## 5. Tools available to the LLM

| Tool | Usage |
|---|---|
| `recall <query>` | Hybrid search across all memories |
| `remember <title> <body>` | Explicitly save a memory |
| `note <body>` | Append a free-form session scratchpad note (auto-categorized at compaction) |
| `forget <id>` | Remove a memory by ID |

---

## 6. Hook surface

| Hook | What we do |
|---|---|
| `event` (session.created) | Create session state |
| `event` (session.deleted) | Final checkpoint, cleanup |
| `event` (session.idle) | Periodic checkpoint every N turns |
| `chat.message` | Cache user text, enqueue as raw event |
| `tool.execute.after` | Enqueue tool outputs (filtered) |
| `experimental.chat.system.transform` | Inject persona + checkpoint + memory pack |
| `experimental.session.compacting` | Transactional checkpoint + inject context for LLM compactor |

---

## 7. What replaces what

| Old file / mechanism | New mechanism |
|---|---|
| `MEMORY.md` (canonical) | DB `memories` table → `MEMORY.md` rendered as view |
| `checkpoint.md` (file mutation) | DB `checkpoints` table → `checkpoint.md` rendered as view |
| `notes.md` | Session-scoped `memories` rows (scope='session') |
| In-process event queue | `raw_events` table (durable, survives crash) |
| Single-writer by convention | `writer_lock` table with TTL expiry |
| FTS5 only (MiMoCode) | FTS5 + vec0 hybrid |
| sqlite-vec JS fallback | libSQL native `vec0` (always available) |
| Local-only memory | Turso embedded replica + remote primary (opt-in) |
