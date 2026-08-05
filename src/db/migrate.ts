/**
 * migrate.ts
 *
 * Two modes:
 *   1. Fresh install    — creates all tables, FTS5, vec0
 *   2. Upgrade from codemem's plain SQLite  — maps existing rows into new schema
 *
 * Called once at plugin startup (idempotent — safe to re-run).
 */

import { drizzle } from "drizzle-orm/libsql";
import { createClient } from "@libsql/client";
import { migrate } from "drizzle-orm/libsql/migrator";
import { sql } from "drizzle-orm";
import { VIRTUAL_TABLE_SQL, VEC0_SQL } from "./schema.js";

// ─────────────────────────────────────────────
// Connection factory
// ─────────────────────────────────────────────

export interface DbConfig {
  /**
   * Path to the local libSQL file.
   * Defaults to ~/.config/codemem/memory.db (same location as codemem's existing DB
   * so we can run the upgrade migration against it in-place).
   */
  localPath: string;

  /**
   * Optional Turso remote.
   * When set, the local file becomes an embedded replica that syncs to the primary.
   * Set TURSO_URL + TURSO_TOKEN env vars, or pass explicitly.
   */
  tursoUrl?: string;
  tursoToken?: string;
}

export function createDb(config: DbConfig) {
  const client = createClient(
    config.tursoUrl
      ? {
          url: config.tursoUrl,
          authToken: config.tursoToken,
          // Embedded replica: reads are local (<1ms), writes sync to remote
          syncUrl: config.tursoUrl,
        }
      : {
          url: `file:${config.localPath}`,
        }
  );

  return drizzle(client, { logger: process.env.CODEMEM_SQL_LOG === "1" });
}

// ─────────────────────────────────────────────
// Migration 001: initial schema
// ─────────────────────────────────────────────

const M001_INITIAL = /* sql */ `
CREATE TABLE IF NOT EXISTS memories (
  id                TEXT    PRIMARY KEY,
  project_id        TEXT    NOT NULL,
  scope             TEXT    NOT NULL DEFAULT 'session'
                            CHECK (scope IN ('session','project','global')),
  kind              TEXT    NOT NULL DEFAULT 'note'
                            CHECK (kind IN (
                              'bugfix','feature','refactor','change',
                              'discovery','decision','exploration',
                              'fact','rule','note'
                            )),
  quality           TEXT    DEFAULT 'medium'
                            CHECK (quality IN ('high','medium','low')),
  title             TEXT    NOT NULL,
  body              TEXT    NOT NULL,
  body_raw          TEXT,
  facts             TEXT,
  concepts          TEXT,
  files_read        TEXT,
  files_modified    TEXT,
  tags              TEXT,
  active            INTEGER NOT NULL DEFAULT 1,
  promotes_id       TEXT    REFERENCES memories(id),
  version           INTEGER NOT NULL DEFAULT 1,
  session_id        TEXT,
  tool_name         TEXT,
  source_event_id   TEXT,
  created_at        INTEGER NOT NULL DEFAULT (unixepoch()),
  updated_at        INTEGER NOT NULL DEFAULT (unixepoch()),
  expires_at        INTEGER
);
CREATE INDEX IF NOT EXISTS idx_mem_project_scope ON memories(project_id, scope);
CREATE INDEX IF NOT EXISTS idx_mem_session       ON memories(session_id);
CREATE INDEX IF NOT EXISTS idx_mem_active        ON memories(active);
CREATE INDEX IF NOT EXISTS idx_mem_kind          ON memories(kind);
CREATE INDEX IF NOT EXISTS idx_mem_created       ON memories(created_at);

CREATE TABLE IF NOT EXISTS raw_events (
  id            TEXT    PRIMARY KEY,
  project_id    TEXT    NOT NULL,
  session_id    TEXT,
  event_type    TEXT    NOT NULL,
  hook_name     TEXT,
  payload       TEXT    NOT NULL,
  status        TEXT    NOT NULL DEFAULT 'pending'
                        CHECK (status IN ('pending','processing','done','failed')),
  retries       INTEGER NOT NULL DEFAULT 0,
  error         TEXT,
  memory_id     TEXT    REFERENCES memories(id),
  created_at    INTEGER NOT NULL DEFAULT (unixepoch()),
  processed_at  INTEGER
);
CREATE INDEX IF NOT EXISTS idx_re_status  ON raw_events(status);
CREATE INDEX IF NOT EXISTS idx_re_project ON raw_events(project_id);
CREATE INDEX IF NOT EXISTS idx_re_session ON raw_events(session_id);
CREATE INDEX IF NOT EXISTS idx_re_created ON raw_events(created_at);

CREATE TABLE IF NOT EXISTS session_summaries (
  id            TEXT    PRIMARY KEY,
  project_id    TEXT    NOT NULL,
  session_id    TEXT    NOT NULL UNIQUE,
  requested     TEXT,
  investigated  TEXT,
  learned       TEXT,
  completed     TEXT,
  next_steps    TEXT,
  token_count   INTEGER,
  model_used    TEXT,
  created_at    INTEGER NOT NULL DEFAULT (unixepoch())
);
CREATE INDEX IF NOT EXISTS idx_ss_project_session ON session_summaries(project_id, session_id);
CREATE INDEX IF NOT EXISTS idx_ss_created         ON session_summaries(created_at);

CREATE TABLE IF NOT EXISTS persona_memory (
  id          TEXT    PRIMARY KEY,
  content     TEXT    NOT NULL,
  version     INTEGER NOT NULL DEFAULT 1,
  created_at  INTEGER NOT NULL DEFAULT (unixepoch()),
  updated_at  INTEGER NOT NULL DEFAULT (unixepoch())
);

CREATE TABLE IF NOT EXISTS checkpoints (
  id              TEXT    PRIMARY KEY,
  project_id      TEXT    NOT NULL,
  session_id      TEXT    NOT NULL,
  goal            TEXT,
  status          TEXT,
  last_action     TEXT,
  next_action     TEXT,
  blockers        TEXT,
  files_changed   TEXT,
  decisions       TEXT,
  open_questions  TEXT,
  context_notes   TEXT,
  turn_count      INTEGER,
  token_estimate  INTEGER,
  created_at      INTEGER NOT NULL DEFAULT (unixepoch())
);
CREATE INDEX IF NOT EXISTS idx_cp_session ON checkpoints(session_id);
CREATE INDEX IF NOT EXISTS idx_cp_project ON checkpoints(project_id);
CREATE INDEX IF NOT EXISTS idx_cp_created ON checkpoints(created_at);

CREATE TABLE IF NOT EXISTS writer_lock (
  scope       TEXT    PRIMARY KEY,
  holder      TEXT    NOT NULL,
  acquired_at INTEGER NOT NULL DEFAULT (unixepoch()),
  expires_at  INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS deletion_log (
  id          TEXT    PRIMARY KEY,
  memory_id   TEXT    NOT NULL,
  project_id  TEXT,
  reason      TEXT,
  deleted_by  TEXT,
  deleted_at  INTEGER NOT NULL DEFAULT (unixepoch())
);
CREATE INDEX IF NOT EXISTS idx_dl_memory  ON deletion_log(memory_id);
CREATE INDEX IF NOT EXISTS idx_dl_deleted ON deletion_log(deleted_at);

CREATE TABLE IF NOT EXISTS sync_peers (
  id            TEXT    PRIMARY KEY,
  public_key    TEXT    NOT NULL,
  label         TEXT,
  last_seen_at  INTEGER,
  sync_cursor   TEXT,
  turso_url     TEXT,
  created_at    INTEGER NOT NULL DEFAULT (unixepoch())
);

CREATE TABLE IF NOT EXISTS schema_migrations (
  version     INTEGER PRIMARY KEY,
  applied_at  INTEGER NOT NULL DEFAULT (unixepoch()),
  description TEXT
);
`;

// ─────────────────────────────────────────────
// Migration 002: upgrade from codemem's existing SQLite (in-place)
// ─────────────────────────────────────────────
//
// Codemem stores memories in a table called 'memories' with these known columns
// (inferred from README + architecture docs — adjust if schema diverges):
//   id, project_id, memory_type, title, summary, facts, concepts,
//   files_read, files_modified, tags_text, active, created_at, updated_at
//
// opencode-mem stores in 'observations' with:
//   id, project_id, title, subtitle, body, body_raw, quality,
//   created_at, updated_at, active, session_id, tool_name
//
// MiMoCode has no single memories table — it uses MEMORY.md + FTS5 index.
// Its import path is the export/import CLI: `codemem memory import mimocode.json`.

const M002_CODEMEM_UPGRADE = /* sql */ `
-- If upgrading from codemem's plain SQLite (same DB file), backfill new columns.
-- All ALTER TABLE ... ADD COLUMN are idempotent (IF NOT EXISTS guard via migration version check).

-- Map codemem's memory_type → kind (codemem uses same vocabulary, no translation needed)
-- Map codemem's summary → body
-- Backfill version = 1, scope = 'project' (codemem has no session scope)

INSERT OR IGNORE INTO memories (
  id, project_id, scope, kind, quality, title, body, body_raw,
  facts, concepts, files_read, files_modified, tags,
  active, version, created_at, updated_at
)
SELECT
  id,
  project_id,
  'project'                           AS scope,
  COALESCE(memory_type, 'note')       AS kind,
  'medium'                            AS quality,
  COALESCE(title, '(untitled)')       AS title,
  COALESCE(summary, body, '')         AS body,
  NULL                                AS body_raw,
  facts,
  concepts,
  files_read,
  files_modified,
  tags_text                           AS tags,
  COALESCE(active, 1)                 AS active,
  1                                   AS version,
  COALESCE(created_at, unixepoch())   AS created_at,
  COALESCE(updated_at, unixepoch())   AS updated_at
FROM memories_old
WHERE 1=1;   -- memories_old is a renamed copy — see runMigrations() below
`;

const M003_OPENCODE_MEM_UPGRADE = /* sql */ `
-- If upgrading from opencode-mem's 'observations' table (different DB file by default).
-- Run this only when OPENCODE_MEM_DB is set and points to the source DB.

-- ATTACH DATABASE '${/*placeholder*/ ""}' AS src;

INSERT OR IGNORE INTO memories (
  id, project_id, scope, kind, quality,
  title, body, body_raw,
  active, session_id, tool_name, created_at, updated_at
)
SELECT
  id,
  project_id,
  'project'                           AS scope,
  'note'                              AS kind,
  COALESCE(quality, 'medium')         AS quality,
  COALESCE(title, subtitle, '')       AS title,
  COALESCE(body, '')                  AS body,
  body_raw,
  COALESCE(active, 1)                 AS active,
  session_id,
  tool_name,
  COALESCE(created_at, unixepoch())   AS created_at,
  COALESCE(updated_at, unixepoch())   AS updated_at
FROM src.observations;
`;

const M004_VIRTUAL_TABLES = VIRTUAL_TABLE_SQL;

// ─────────────────────────────────────────────
// Runner
// ─────────────────────────────────────────────

interface Migration {
  version: number;
  description: string;
  up: string;
}

/**
 * Split SQL statements on semicolons, but handle trigger bodies
 * which contain semicolons inside BEGIN...END blocks.
 */
function splitSqlStatements(sql: string): string[] {
  const stmts: string[] = [];
  let current = "";
  let inTrigger = false;

  for (const line of sql.split("\n")) {
    const trimmed = line.trim();

    // Skip comment-only lines for splitting purposes
    const isComment = trimmed.startsWith("--");

    // Track trigger body state
    if (!isComment && trimmed.match(/^CREATE\s+TRIGGER/i)) {
      inTrigger = true;
    }

    current += line + "\n";

    // Check for END; which closes a trigger body
    if (inTrigger && trimmed.match(/^END\s*;?\s*$/i)) {
      inTrigger = false;
      stmts.push(current.trim());
      current = "";
    }
    // Regular statement ending with semicolon (not inside trigger, not a comment)
    else if (!inTrigger && !isComment && trimmed.endsWith(";")) {
      stmts.push(current.trim());
      current = "";
    }
  }

  // Push any remaining SQL
  if (current.trim()) {
    stmts.push(current.trim());
  }

  return stmts.filter(Boolean);
}

const MIGRATIONS: Migration[] = [
  { version: 1, description: "initial schema",          up: M001_INITIAL },
  { version: 4, description: "FTS5 + vec0 virtual tables", up: M004_VIRTUAL_TABLES },
  // M002 (codemem upgrade) is opt-in — only runs when opts.fromCodemem is true
  // M003 (opencode-mem import) is opt-in — call importFromOpencodeMem() separately
];

const MIGRATION_CODEMEM: Migration = {
  version: 2,
  description: "codemem upgrade mapping",
  up: M002_CODEMEM_UPGRADE,
};

export async function runMigrations(
  db: ReturnType<typeof createDb>,
  opts: {
    fromCodemem?: boolean;         // true = rename existing 'memories' → 'memories_old' first
    fromOpencodeMem?: string;      // path to opencode-mem DB if importing
  } = {}
) {
  // Enable WAL mode for concurrent reads during writes
  await db.run(sql`PRAGMA journal_mode=WAL`);
  await db.run(sql`PRAGMA foreign_keys=ON`);

  // If upgrading in-place from codemem, rename their table before we CREATE ours
  if (opts.fromCodemem) {
    await db.run(sql`
      ALTER TABLE memories RENAME TO memories_old
    `);
  }

  // Get applied versions
  // schema_migrations may not exist yet on first run — catch and treat as empty
  let applied = new Set<number>();
  try {
    const rows = await db.all<{ version: number }>(
      sql`SELECT version FROM schema_migrations`
    );
    applied = new Set(rows.map((r) => r.version));
  } catch {
    // First run — table doesn't exist yet, will be created by M001
  }

  // Collect all pending migrations (all must run in one transaction
  // because @libsql/client with file::memory: doesn't persist across transactions)
  const pending: Migration[] = [];
  for (const m of MIGRATIONS) {
    if (!applied.has(m.version)) {
      pending.push(m);
    }
  }
  if (opts.fromCodemem && !applied.has(MIGRATION_CODEMEM.version)) {
    pending.push(MIGRATION_CODEMEM);
  }

  if (pending.length > 0) {
    console.log(`[codemem-libsql] applying ${pending.length} migration(s): ${pending.map(m => m.version).join(', ')}`);

    // Run all migration statements sequentially (no transaction wrapper).
    // @libsql/client with file::memory: creates a fresh in-memory database
    // per transaction, so wrapping in db.transaction() causes tables to vanish.
    for (const m of pending) {
      const stmts = splitSqlStatements(m.up);

      for (const stmt of stmts) {
        await db.run(sql.raw(stmt));
      }

      await db.run(sql`
        INSERT INTO schema_migrations (version, description)
        VALUES (${m.version}, ${m.description})
      `);
    }

    console.log(`[codemem-libsql] migrations done`);
  }

  // vec0 is a libSQL extension only available in Turso/libSQL server builds
  // Try to create it outside the transaction — if it fails, vector search is unavailable
  try {
    await db.run(sql.raw(VEC0_SQL));
  } catch (e: any) {
    const msg = e.message ?? e.cause?.message ?? String(e);
    if (msg.includes('no such module') || msg.includes('vec0')) {
      console.warn(`[codemem-libsql] vec0 extension not available — vector search disabled`);
    } else {
      throw e;
    }
  }

  // Optional: import from opencode-mem DB
  if (opts.fromOpencodeMem) {
    await importFromOpencodeMem(db, opts.fromOpencodeMem);
  }

  // Sync to Turso remote if configured
  try {
    const client = (db as any).$client;
    if (typeof client?.sync === "function") {
      await client.sync();
      console.log("[codemem-libsql] synced to Turso remote");
    }
  } catch {
    // Local-only mode — no sync client
  }
}

async function importFromOpencodeMem(
  db: ReturnType<typeof createDb>,
  sourcePath: string
) {
  await db.run(sql.raw(`ATTACH DATABASE '${sourcePath}' AS src`));

  const stmt = M003_OPENCODE_MEM_UPGRADE.replace(
    /ATTACH DATABASE '.*?' AS src;/,
    "" // already attached above
  );

  const stmts = stmt
    .split(";")
    .map((s) => s.trim())
    .filter(Boolean);

  await db.transaction(async (tx) => {
    for (const s of stmts) {
      await tx.run(sql.raw(s));
    }
    await tx.run(sql`
      INSERT OR IGNORE INTO schema_migrations (version, description)
      VALUES (3, 'opencode-mem import from ${sourcePath}')
    `);
  });

  await db.run(sql`DETACH DATABASE src`);
  console.log(`[codemem-libsql] imported from opencode-mem at ${sourcePath}`);
}
