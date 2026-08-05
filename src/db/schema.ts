/**
 * codemem-libsql — canonical schema
 *
 * Design goals vs codemem's plain SQLite:
 *   1. Single source of truth — no parallel Markdown files
 *   2. Transactional writes — every checkpoint/memory upsert in BEGIN/COMMIT
 *   3. Explicit write lock — writer_lock table, advisory + expiry
 *   4. Durable raw-event queue — survives crash, replaces in-process queue
 *   5. Native vec0 — replaces sqlite-vec JS fallback
 *   6. Optional Turso remote — one env var enables team sync
 *
 * Compatible with: OpenCode plugin API 1.2.x, codemem hook surface,
 *                  MiMoCode @mimo-ai/plugin (same hooks, renamed pkg)
 */

import { sql } from "drizzle-orm";
import {
  integer,
  real,
  sqliteTable,
  text,
  uniqueIndex,
  index,
} from "drizzle-orm/sqlite-core";

// ─────────────────────────────────────────────
// ENUMS (stored as TEXT with CHECK constraints)
// ─────────────────────────────────────────────

/**
 * Memory kinds — maps directly to codemem's typed memory surface.
 * MiMoCode's note|decision|fact|rule folds into these.
 */
export type MemoryKind =
  | "bugfix"       // codemem: a bug was found and fixed
  | "feature"      // codemem: a feature was built
  | "refactor"     // codemem: structural code change
  | "change"       // codemem: misc code change
  | "discovery"    // codemem: something learned about the codebase
  | "decision"     // MiMoCode: architectural/design decision
  | "exploration"  // codemem: investigation without conclusion
  | "fact"         // opencode-mem: project-scoped fact
  | "rule"         // MiMoCode: standing instruction/constraint
  | "note";        // catch-all scratchpad

/**
 * Scope — lifecycle stage of a memory.
 * Mirrors MiMoCode's session→project→global promotion path.
 */
export type MemoryScope = "session" | "project" | "global";

/**
 * Quality tier — opencode-mem's quality system, retained.
 * low-quality entries keep raw fallback body; high are fully compressed.
 */
export type MemoryQuality = "high" | "medium" | "low";

// ─────────────────────────────────────────────
// 1. memories  (canonical store — replaces observations + MEMORY.md)
// ─────────────────────────────────────────────

export const memories = sqliteTable(
  "memories",
  {
    id:           text("id").primaryKey(),               // uuid v7 (sortable)
    project_id:   text("project_id").notNull(),          // git root or CWD hash
    scope:        text("scope").notNull()
                    .$type<MemoryScope>()
                    .default("session"),
    kind:         text("kind").notNull()
                    .$type<MemoryKind>()
                    .default("note"),
    quality:      text("quality")
                    .$type<MemoryQuality>()
                    .default("medium"),

    // Content fields — structured, not a single blob
    title:        text("title").notNull(),
    body:         text("body").notNull(),               // compressed/summarised
    body_raw:     text("body_raw"),                     // original, kept for low-quality
    facts:        text("facts"),                        // JSON string[]
    concepts:     text("concepts"),                     // JSON string[]
    files_read:   text("files_read"),                   // JSON string[]
    files_modified: text("files_modified"),             // JSON string[]
    tags:         text("tags"),                         // JSON string[] — for pack boosts

    // Lifecycle
    active:       integer("active", { mode: "boolean" }).notNull().default(true),
    promotes_id:  text("promotes_id"),                  // FK: session→project elevation
    version:      integer("version").notNull().default(1), // optimistic concurrency

    // Provenance
    session_id:   text("session_id"),
    tool_name:    text("tool_name"),                    // which tool produced this
    source_event_id: text("source_event_id"),           // FK → raw_events.id

    created_at:   integer("created_at", { mode: "timestamp" })
                    .notNull()
                    .default(sql`(unixepoch())`),
    updated_at:   integer("updated_at", { mode: "timestamp" })
                    .notNull()
                    .default(sql`(unixepoch())`),
    expires_at:   integer("expires_at", { mode: "timestamp" }), // null = no expiry
  },
  (t) => ({
    idx_project_scope:  index("idx_mem_project_scope").on(t.project_id, t.scope),
    idx_session:        index("idx_mem_session").on(t.session_id),
    idx_active:         index("idx_mem_active").on(t.active),
    idx_kind:           index("idx_mem_kind").on(t.kind),
    idx_created:        index("idx_mem_created").on(t.created_at),
  })
);

// ─────────────────────────────────────────────
// 2. raw_events  (durable ingest queue — replaces codemem's in-process queue)
// ─────────────────────────────────────────────
//
// Every hook fires (tool.execute.after, chat.message, etc.) writes here first.
// The observer pipeline drains this table transactionally → memories.
// Survives process crash; orphan recovery uses created_at + status.

export const rawEvents = sqliteTable(
  "raw_events",
  {
    id:           text("id").primaryKey(),               // uuid v7
    project_id:   text("project_id").notNull(),
    session_id:   text("session_id"),
    event_type:   text("event_type").notNull(),          // tool_output | user_prompt | compaction | session_end
    hook_name:    text("hook_name"),                     // e.g. "tool.execute.after"
    payload:      text("payload").notNull(),             // JSON blob — raw hook data
    status:       text("status").notNull().default("pending"), // pending | processing | done | failed
    retries:      integer("retries").notNull().default(0),
    error:        text("error"),
    memory_id:    text("memory_id"),                     // FK → memories.id once processed
    created_at:   integer("created_at", { mode: "timestamp" })
                    .notNull()
                    .default(sql`(unixepoch())`),
    processed_at: integer("processed_at", { mode: "timestamp" }),
  },
  (t) => ({
    idx_status:     index("idx_re_status").on(t.status),
    idx_project:    index("idx_re_project").on(t.project_id),
    idx_session:    index("idx_re_session").on(t.session_id),
    idx_created:    index("idx_re_created").on(t.created_at),
  })
);

// ─────────────────────────────────────────────
// 3. session_summaries  (structured, replaces opencode-mem's summaries table)
// ─────────────────────────────────────────────

export const sessionSummaries = sqliteTable(
  "session_summaries",
  {
    id:           text("id").primaryKey(),
    project_id:   text("project_id").notNull(),
    session_id:   text("session_id").notNull(),

    // Structured fields from opencode-mem's summary model
    requested:    text("requested"),                     // what the user asked for
    investigated: text("investigated"),                  // what was explored
    learned:      text("learned"),                       // key findings
    completed:    text("completed"),                     // what was finished
    next_steps:   text("next_steps"),                    // where to pick up

    // Token budget tracking
    token_count:  integer("token_count"),
    model_used:   text("model_used"),

    created_at:   integer("created_at", { mode: "timestamp" })
                    .notNull()
                    .default(sql`(unixepoch())`),
  },
  (t) => ({
    idx_project_session: index("idx_ss_project_session").on(t.project_id, t.session_id),
    idx_created:         index("idx_ss_created").on(t.created_at),
    uniq_session:        uniqueIndex("uniq_ss_session").on(t.session_id),
  })
);

// ─────────────────────────────────────────────
// 4. persona_memory  (global, cross-project user preferences)
// ─────────────────────────────────────────────

export const personaMemory = sqliteTable("persona_memory", {
  id:           text("id").primaryKey(),
  // persona is global — no project_id — one active row at a time
  content:      text("content").notNull(),               // free-form learned preferences
  version:      integer("version").notNull().default(1),
  created_at:   integer("created_at", { mode: "timestamp" })
                  .notNull()
                  .default(sql`(unixepoch())`),
  updated_at:   integer("updated_at", { mode: "timestamp" })
                  .notNull()
                  .default(sql`(unixepoch())`),
});

// ─────────────────────────────────────────────
// 5. checkpoints  (replaces MiMoCode's checkpoint.md file)
// ─────────────────────────────────────────────
//
// Every checkpoint write is a single INSERT (not UPDATE) — full history retained.
// Resume path reads MAX(created_at) WHERE session_id = ? in one transaction.
// No file mutation races. No concurrent-writer drift.

export const checkpoints = sqliteTable(
  "checkpoints",
  {
    id:              text("id").primaryKey(),
    project_id:      text("project_id").notNull(),
    session_id:      text("session_id").notNull(),

    // MiMoCode's 11 checkpoint fields — all preserved
    goal:            text("goal"),
    status:          text("status"),
    last_action:     text("last_action"),
    next_action:     text("next_action"),
    blockers:        text("blockers"),
    files_changed:   text("files_changed"),              // JSON string[]
    decisions:       text("decisions"),                  // JSON string[]
    open_questions:  text("open_questions"),             // JSON string[]
    context_notes:   text("context_notes"),
    turn_count:      integer("turn_count"),
    token_estimate:  integer("token_estimate"),

    created_at:      integer("created_at", { mode: "timestamp" })
                       .notNull()
                       .default(sql`(unixepoch())`),
  },
  (t) => ({
    idx_session:  index("idx_cp_session").on(t.session_id),
    idx_project:  index("idx_cp_project").on(t.project_id),
    idx_created:  index("idx_cp_created").on(t.created_at),
  })
);

// ─────────────────────────────────────────────
// 6. writer_lock  (replaces single-writer-by-convention)
// ─────────────────────────────────────────────
//
// One row per scope. Acquired with:
//   INSERT OR REPLACE INTO writer_lock WHERE expires_at < unixepoch()
// Released by DELETE or natural expiry (observer sweeper clears stale locks).

export const writerLock = sqliteTable("writer_lock", {
  scope:      text("scope").primaryKey(),               // "session:<id>" | "project:<id>" | "global"
  holder:     text("holder").notNull(),                 // process pid + hostname
  acquired_at: integer("acquired_at", { mode: "timestamp" })
                 .notNull()
                 .default(sql`(unixepoch())`),
  expires_at:  integer("expires_at", { mode: "timestamp" }).notNull(),
});

// ─────────────────────────────────────────────
// 7. deletion_log  (LGPD / audit trail — from opencode-mem)
// ─────────────────────────────────────────────

export const deletionLog = sqliteTable(
  "deletion_log",
  {
    id:           text("id").primaryKey(),
    memory_id:    text("memory_id").notNull(),
    project_id:   text("project_id"),
    reason:       text("reason"),                        // user | retention | prune
    deleted_by:   text("deleted_by"),                    // "user" | "system"
    deleted_at:   integer("deleted_at", { mode: "timestamp" })
                    .notNull()
                    .default(sql`(unixepoch())`),
  },
  (t) => ({
    idx_memory:  index("idx_dl_memory").on(t.memory_id),
    idx_deleted: index("idx_dl_deleted").on(t.deleted_at),
  })
);

// ─────────────────────────────────────────────
// 8. sync_peers  (codemem p2p — preserved and extended for Turso remote)
// ─────────────────────────────────────────────

export const syncPeers = sqliteTable("sync_peers", {
  id:           text("id").primaryKey(),                 // device uuid
  public_key:   text("public_key").notNull(),
  label:        text("label"),                           // human name
  last_seen_at: integer("last_seen_at", { mode: "timestamp" }),
  sync_cursor:  text("sync_cursor"),                     // last synced memory id
  turso_url:    text("turso_url"),                       // set if this peer IS a Turso remote
  created_at:   integer("created_at", { mode: "timestamp" })
                  .notNull()
                  .default(sql`(unixepoch())`),
});

// ─────────────────────────────────────────────
// VIRTUAL TABLES (defined as raw SQL — Drizzle doesn't model these)
// ─────────────────────────────────────────────
//
// Run via db.run() after table creation.

export const VIRTUAL_TABLE_SQL = /* sql */ `

-- FTS5: full-text search on memory body + title + tags
-- content= makes it an external-content table: rows stay in 'memories'
CREATE VIRTUAL TABLE IF NOT EXISTS memories_fts USING fts5(
  title,
  body,
  tags,
  content='memories',
  content_rowid='rowid',
  tokenize='porter unicode61'
);

-- Triggers keep FTS in sync with the canonical memories table
CREATE TRIGGER IF NOT EXISTS memories_ai AFTER INSERT ON memories BEGIN
  INSERT INTO memories_fts(rowid, title, body, tags)
  VALUES (new.rowid, new.title, new.body, COALESCE(new.tags, ''));
END;

CREATE TRIGGER IF NOT EXISTS memories_au AFTER UPDATE ON memories BEGIN
  INSERT INTO memories_fts(memories_fts, rowid, title, body, tags)
  VALUES ('delete', old.rowid, old.title, old.body, COALESCE(old.tags, ''));
  INSERT INTO memories_fts(rowid, title, body, tags)
  VALUES (new.rowid, new.title, new.body, COALESCE(new.tags, ''));
END;

CREATE TRIGGER IF NOT EXISTS memories_ad AFTER DELETE ON memories BEGIN
  INSERT INTO memories_fts(memories_fts, rowid, title, body, tags)
  VALUES ('delete', old.rowid, old.title, old.body, COALESCE(old.tags, ''));
END;

-- Rendered view: MEMORY.md content as a SQL query — human-readable, never the source
-- SELECT scope, kind, title, body FROM memory_view ORDER BY scope, created_at DESC;
CREATE VIEW IF NOT EXISTS memory_view AS
  SELECT
    m.id,
    m.project_id,
    m.scope,
    m.kind,
    m.quality,
    m.title,
    m.body,
    m.facts,
    m.concepts,
    m.files_read,
    m.files_modified,
    m.tags,
    m.created_at,
    m.updated_at,
    ss.completed    AS last_session_completed,
    ss.next_steps   AS last_session_next_steps
  FROM memories m
  LEFT JOIN session_summaries ss ON ss.session_id = m.session_id
  WHERE m.active = 1;
`;

// vec0 is a libSQL extension only available in Turso/libSQL server builds
// When running locally with @libsql/client npm package, this will fail gracefully
export const VEC0_SQL = /* sql */ `
-- vec0: native vector search (libSQL extension — no JS fallback needed)
-- 384 dims = all-MiniLM-L6-v2 (opencode-mem default); swap for 1536 if using OpenAI
CREATE VIRTUAL TABLE IF NOT EXISTS memories_vec USING vec0(
  memory_id TEXT PRIMARY KEY,
  embedding FLOAT[384]
);
`;
