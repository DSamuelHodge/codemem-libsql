/**
 * context.ts
 *
 * Initialises the DB connection once at plugin startup and maintains
 * per-session state that hooks share.
 *
 * Session state is kept in a plain Map — no global variables —
 * following the OpenCode plugin guide's canonical pattern.
 * Each session entry is created on session.created and deleted on session.deleted.
 */

import { createDb, runMigrations, type DbConfig } from "./db/migrate.js";
import { sweepExpiredLocks } from "./db/write.js";
import { dreamMaintenance } from "./db/maintain.js";
import { homedir } from "node:os";
import { join } from "node:path";

// ─────────────────────────────────────────────
// Config resolution
// ─────────────────────────────────────────────

export function resolveConfig(): DbConfig {
  return {
    localPath: process.env.CODEMEM_DB
      ?? join(homedir(), ".config", "codemem", "memory.db"),
    tursoUrl:   process.env.TURSO_URL,
    tursoToken: process.env.TURSO_TOKEN,
  };
}

// ─────────────────────────────────────────────
// DB singleton
// ─────────────────────────────────────────────

export type Db = ReturnType<typeof createDb>;

let _db: Db | null = null;

export async function getDb(): Promise<Db> {
  if (_db) return _db;

  const cfg = resolveConfig();
  _db = createDb(cfg);

  await runMigrations(_db, {
    fromCodemem:     process.env.CODEMEM_MIGRATE_FROM === "codemem",
    fromOpencodeMem: process.env.CODEMEM_MIGRATE_FROM === "opencode-mem"
      ? process.env.OPENCODE_MEM_DB
      : undefined,
  });

  // Sweep any stale locks left by a previous crashed process
  await sweepExpiredLocks(_db);

  // Sweep stale locks every 60s
  setInterval(() => sweepExpiredLocks(_db!), 60_000).unref();

  // Dream maintenance: merge duplicate memories (default every 7 days)
  const dreamIntervalMs = parseInt(
    process.env.CODEMEM_DREAM_INTERVAL_MS ?? String(7 * 24 * 60 * 60 * 1000), 10
  );
  setInterval(() => dreamMaintenance(_db!).catch(() => {}), dreamIntervalMs).unref();

  if (!process.env.CODEMEM_EMBED_URL) {
    console.warn("[codemem-libsql] CODEMEM_EMBED_URL not set — semantic search disabled, FTS5 only");
  }

  return _db;
}

// ─────────────────────────────────────────────
// Per-session state
// ─────────────────────────────────────────────

export interface SessionState {
  sessionId:      string;
  projectId:      string;     // derived from directory (git root hash or CWD hash)
  startedAt:      number;
  turnCount:      number;
  pendingEvents:  string[];   // raw_event IDs queued this session, not yet processed
  lastCheckpointId: string | null;
  /**
   * Cache the most recent user message so system.transform can use it
   * for targeted recall (workaround for the missing message text in
   * system.transform hook — see github.com/anomalyco/opencode/issues/17637).
   * Populated by chat.message, consumed by system.transform.
   */
  lastUserMessage: string | null;
  embedding:       Float32Array | null;  // embedding of lastUserMessage, if computed
}

export const sessions = new Map<string, SessionState>();

export function getSession(sessionId: string): SessionState | undefined {
  return sessions.get(sessionId);
}

export function createSession(sessionId: string, projectId: string): SessionState {
  const state: SessionState = {
    sessionId,
    projectId,
    startedAt:         Date.now(),
    turnCount:         0,
    pendingEvents:     [],
    lastCheckpointId:  null,
    lastUserMessage:   null,
    embedding:         null,
  };
  sessions.set(sessionId, state);
  return state;
}

export function deleteSession(sessionId: string) {
  sessions.delete(sessionId);
}

// ─────────────────────────────────────────────
// Project ID derivation
// ─────────────────────────────────────────────
//
// We need a stable, short project identifier from the CWD/git root.
// A SHA-256 prefix of the absolute path is collision-resistant enough.

import { createHash } from "node:crypto";

export function deriveProjectId(directory: string): string {
  return createHash("sha256")
    .update(directory)
    .digest("hex")
    .slice(0, 16);
}

// ─────────────────────────────────────────────
// Checkpoint kick threshold
// ─────────────────────────────────────────────
//
// MiMoCode fires at ~N turns. We default to 8 and respect CODEMEM_CHECKPOINT_TURNS.

export const CHECKPOINT_EVERY_N_TURNS =
  parseInt(process.env.CODEMEM_CHECKPOINT_TURNS ?? "8", 10);

export const COMPACTION_KICKPOINT_TURNS =
  parseInt(process.env.CODEMEM_COMPACTION_TURNS ?? "40", 10);
