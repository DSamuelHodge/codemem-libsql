# Schema Migration Design

## What we're replacing and why

| Existing system | Storage primitive | Core problem |
|---|---|---|
| MiMoCode | `MEMORY.md` + `checkpoint.md` + `opencode.db` FTS5 | Dual source of truth; file mutation race on checkpoint write; BM25-only recall |
| opencode-mem | `memory.db` — `observations`, `session_summaries`, `persona_memory`, `observations_fts`, `observation_embeddings` | In-process pending queue (no crash durability); JS embedding fallback; no write lock |
| codemem | `codemem.db` — `memories`, `raw_events`, FTS5, `sqlite-vec` | Advisory-only queue; no SQL transaction wrapping the write path; local-only |

libSQL closes all three gaps without changing the data model meaningfully:
- **Transactions** wrap every checkpoint/memory write → no partial state
- **writer_lock table** replaces single-writer-by-convention
- **vec0** replaces sqlite-vec JS fallback — always available, no runtime load check
- **Embedded replica + Turso remote** = optional team sync, zero config change for local-only users

---

## Table mapping

### codemem → codemem-libsql (in-place upgrade, same DB file)

```
codemem (plain SQLite)          codemem-libsql (libSQL)
─────────────────────────       ────────────────────────────────────
memories                    →   memories
  id                              id                   (unchanged)
  project_id                      project_id           (unchanged)
  memory_type                →    kind                 (same vocabulary)
  title                           title                (unchanged)
  summary                    →    body                 (renamed)
  facts          (JSON)           facts                (unchanged)
  concepts       (JSON)           concepts             (unchanged)
  files_read     (JSON)           files_read           (unchanged)
  files_modified (JSON)           files_modified       (unchanged)
  tags_text      (JSON)      →    tags                 (renamed)
  active                          active               (unchanged)
  created_at                      created_at           (unchanged)
  updated_at                      updated_at           (unchanged)
  ─ (missing) ─              →    scope                DEFAULT 'project'
  ─ (missing) ─              →    quality              DEFAULT 'medium'
  ─ (missing) ─              →    version              DEFAULT 1
  ─ (missing) ─              →    session_id           NULL
  ─ (missing) ─              →    promotes_id          NULL
  ─ (missing) ─              →    source_event_id      NULL

raw_events                  →   raw_events             (structure unchanged, table made durable)
  ─ (in-process queue) ─    →    status, retries, error (added — queue is now persistent)

─ (none) ─                  →   checkpoints            (new — replaces MiMoCode checkpoint.md)
─ (none) ─                  →   writer_lock            (new — replaces advisory convention)
─ (none) ─                  →   session_summaries      (new — from opencode-mem pattern)
─ (none) ─                  →   persona_memory         (new — from opencode-mem pattern)

memories_fts (sqlite-vec)   →   memories_fts (FTS5 external content, trigger-maintained)
─ (sqlite-vec)              →   memories_vec (vec0 native — no JS load path)
```

### opencode-mem → codemem-libsql (cross-DB import, ATTACH)

```
opencode-mem (memory.db)        codemem-libsql
─────────────────────────       ────────────────────────────────────
observations                →   memories
  id                              id
  project_id                      project_id
  title                           title
  subtitle                   →    (folded into title if title is NULL)
  body                            body
  body_raw                        body_raw
  quality                         quality
  active                          active
  session_id                      session_id
  tool_name                       tool_name
  created_at                      created_at
  updated_at                      updated_at
  ─ (missing) ─              →    scope    DEFAULT 'project'
  ─ (missing) ─              →    kind     DEFAULT 'note'

session_summaries           →   session_summaries      (field names identical)
persona_memory              →   persona_memory         (field names identical)
deletion_log                →   deletion_log           (field names identical)
user_prompts                →   raw_events             (event_type = 'user_prompt')
```

### MiMoCode → codemem-libsql (file export → import)

MiMoCode has no single canonical SQL table for memories. Migration path:

```bash
# 1. Export from MiMoCode using its CLI
mimocode memory export --format json > mimocode-export.json

# 2. Import into codemem-libsql (the import command maps MiMoCode's fields)
codemem memory import mimocode-export.json --source mimocode
```

Field mapping for MiMoCode JSON export:
```
MiMoCode JSON field     →   memories column
────────────────────        ────────────────
scope                       scope            (session|project|global — identical)
kind (note|decision|        kind             (mapped: note→note, decision→decision,
      fact|rule)                              fact→fact, rule→rule)
body                        body
path                    →   files_read       (single path → JSON array)
version                     version
promotes                →   promotes_id
created_at                  created_at
```

---

## Upgrade path decision tree

```
Are you running codemem (kunickiaj)?
├── YES, same DB file path
│     └── runMigrations(db, { fromCodemem: true })
│         ─ renames 'memories' → 'memories_old'
│         ─ creates new schema
│         ─ INSERT OR IGNORE from memories_old
│         ─ creates FTS5 + vec0 virtual tables
│         ─ backfills embeddings async (codemem embed)
│
├── YES, want to keep codemem running in parallel
│     └── point codemem-libsql at a NEW db path
│         ─ runMigrations(db, {})
│         ─ codemem memory export | codemem-libsql import
│         ─ swap plugin config when satisfied
│
Are you running opencode-mem (lucasliet)?
├── YES
│     └── runMigrations(db, { fromOpencodeMem: '~/.config/opencode/memory/memory.db' })
│         ─ ATTACHes source DB
│         ─ INSERT OR IGNORE from src.observations
│         ─ carries over session_summaries, persona_memory, deletion_log
│
Are you running MiMoCode?
└── YES
      └── mimocode memory export --format json > export.json
          codemem-libsql memory import export.json --source mimocode
          ─ maps MiMoCode fields per table above
          ─ checkpoint.md → INSERT INTO checkpoints (latest state)
          ─ MEMORY.md → parsed → INSERT INTO memories (scope='project')
```

---

## What the MEMORY.md / checkpoint.md files become

Neither file is deleted. They become **rendered views** — the plugin writes them
on demand from a SQL query, for human readability:

```typescript
// Render MEMORY.md from canonical DB rows (called after any project-scope write)
async function renderMemoryMd(db, projectId): Promise<string> {
  const rows = await db.select().from(memories)
    .where(and(
      eq(memories.project_id, projectId),
      eq(memories.active, true),
      inArray(memories.scope, ['project', 'global'])
    ))
    .orderBy(memories.created_at);

  return rows.map(r =>
    `## [${r.kind}] ${r.title}\n${r.body}`
  ).join('\n\n---\n\n');
}
```

Edits to `MEMORY.md` by the human are synced back via the existing
`codemem memory import` pathway — it's idempotent and collision-safe.

---

## Turso remote — one env var to enable

```bash
# Local-only (default — zero change for existing users)
CODEMEM_DB=~/.config/codemem/memory.db

# Team sync via Turso
TURSO_URL=libsql://your-db.turso.io
TURSO_TOKEN=eyJ...
CODEMEM_DB=~/.config/codemem/memory.db   # local replica path
```

With Turso set, `createClient()` opens an embedded replica:
- All reads are local (sub-millisecond)
- All writes go to local first, then sync to remote in the background
- Team members share the same remote primary
- Conflicts resolved by `version` column (last-write-wins on `updated_at`)

No schema changes are needed between local-only and Turso mode.
