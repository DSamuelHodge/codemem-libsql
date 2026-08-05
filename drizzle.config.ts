/**
 * drizzle.config.ts
 *
 * Used by drizzle-kit CLI:
 *   bunx drizzle-kit generate   → emit SQL files to ./drizzle/migrations/
 *   bunx drizzle-kit migrate    → apply those SQL files to the local DB
 *   bunx drizzle-kit push       → push schema directly (dev shortcut, no SQL files)
 *   bunx drizzle-kit studio     → open Drizzle Studio on the local DB
 *   bunx drizzle-kit check      → detect migration collisions
 *
 * Two usage modes controlled by env vars:
 *
 *   LOCAL (default)
 *     CODEMEM_DB=~/.config/codemem/memory.db
 *
 *   TURSO (team / CI)
 *     TURSO_URL=libsql://your-db.turso.io
 *     TURSO_TOKEN=eyJ...
 *
 * Switching configs for different envs:
 *   bunx drizzle-kit push --config=drizzle.config.ts          # local
 *   bunx drizzle-kit push --config=drizzle.turso.config.ts    # turso remote
 */

import { defineConfig } from "drizzle-kit";
import { homedir } from "node:os";
import { join } from "node:path";

const isTurso = Boolean(process.env.TURSO_URL && process.env.TURSO_TOKEN);

const localPath =
  process.env.CODEMEM_DB ??
  join(homedir(), ".config", "codemem", "memory.db");

export default defineConfig({
  dialect: "turso",              // covers both libsql local files and turso remote
  schema:  "./src/db/schema.ts",
  out:     "./drizzle/migrations",

  dbCredentials: isTurso
    ? {
        url:       process.env.TURSO_URL!,
        authToken: process.env.TURSO_TOKEN!,
      }
    : {
        url: `file:${localPath}`,
      },

  // Only manage our own tables — don't touch virtual tables (FTS5, vec0)
  // which drizzle-kit cannot model and which are created by VIRTUAL_TABLE_SQL
  tablesFilter: [
    "memories",
    "raw_events",
    "session_summaries",
    "persona_memory",
    "checkpoints",
    "writer_lock",
    "deletion_log",
    "sync_peers",
    "schema_migrations",
  ],

  // Keep breakpoints so each statement is a separate migration file entry
  breakpoints: true,

  // Use verbose output so migration runs are fully logged
  verbose: true,
});
