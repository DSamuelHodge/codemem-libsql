/**
 * drizzle.turso.config.ts
 *
 * Explicit Turso remote config — use when you want to push schema
 * directly to the remote primary (e.g. in CI, or initial team setup).
 *
 *   TURSO_URL=libsql://your-db.turso.io \
 *   TURSO_TOKEN=eyJ... \
 *   bunx drizzle-kit push --config=drizzle.turso.config.ts
 *
 * For day-to-day local dev, use drizzle.config.ts (local file).
 */

import { defineConfig } from "drizzle-kit";

if (!process.env.TURSO_URL || !process.env.TURSO_TOKEN) {
  throw new Error(
    "drizzle.turso.config.ts requires TURSO_URL and TURSO_TOKEN env vars.\n" +
    "Run: turso db show <db-name> --url && turso db tokens create <db-name>"
  );
}

export default defineConfig({
  dialect: "turso",
  schema:  "./src/db/schema.ts",
  out:     "./drizzle/migrations",

  dbCredentials: {
    url:       process.env.TURSO_URL,
    authToken: process.env.TURSO_TOKEN,
  },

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

  breakpoints: true,
  verbose:     true,
});
