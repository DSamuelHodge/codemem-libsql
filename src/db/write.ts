/**
 * write.ts
 *
 * All mutations go through here. Two guarantees that none of the three
 * existing systems provide:
 *   1. Every write is a SQL transaction — no partial state visible to readers
 *   2. writer_lock is acquired before the transaction, released after
 *
 * The checkpoint write path in particular was the race condition:
 *   MiMoCode: subagent writes file while main agent continues
 *   Here:     INSERT INTO checkpoints inside BEGIN/COMMIT — atomic snapshot
 */

import { eq, lt, sql } from "drizzle-orm";
import { createDb } from "./migrate.js";
import {
  memories,
  rawEvents,
  checkpoints,
  sessionSummaries,
  personaMemory,
  writerLock,
  deletionLog,
  type MemoryKind,
  type MemoryScope,
  type MemoryQuality,
} from "./schema.js";
import { randomUUID } from "node:crypto";

type Db = ReturnType<typeof createDb>;

// ─────────────────────────────────────────────
// Lock helpers
// ─────────────────────────────────────────────

const LOCK_TTL_MS = 30_000; // 30s — generous for LLM write latency

async function acquireLock(db: Db, scope: string, holder: string): Promise<boolean> {
  const now = Math.floor(Date.now() / 1000);
  const expires = now + Math.floor(LOCK_TTL_MS / 1000);

  try {
    // Sweep expired locks for this scope, then try INSERT.
    // If scope is already held by a non-expired lock, the UNIQUE constraint
    // on scope prevents the insert → we return false.
    await db.delete(writerLock).where(
      sql`scope = ${scope} AND expires_at < ${now}`
    );

    try {
      await db.insert(writerLock).values({
        scope,
        holder,
        acquired_at: new Date(now * 1000),
        expires_at: new Date(expires * 1000),
      });
      return true;
    } catch {
      // Scope already locked by another holder
      return false;
    }
  } catch {
    return false;
  }
}

async function releaseLock(db: Db, scope: string, holder: string) {
  await db.delete(writerLock).where(
    sql`scope = ${scope} AND holder = ${holder}`
  );
}

function makeHolder(): string {
  return `${process.pid}@${require("os").hostname()}`;
}

// ─────────────────────────────────────────────
// Checkpoint write  (replaces MiMoCode's checkpoint.md mutation)
// ─────────────────────────────────────────────

export interface CheckpointData {
  projectId:      string;
  sessionId:      string;
  goal?:          string;
  status?:        string;
  lastAction?:    string;
  nextAction?:    string;
  blockers?:      string;
  filesChanged?:  string[];
  decisions?:     string[];
  openQuestions?: string[];
  contextNotes?:  string;
  turnCount?:     number;
  tokenEstimate?: number;
}

export async function writeCheckpoint(db: Db, data: CheckpointData): Promise<string> {
  const scope = `session:${data.sessionId}`;
  const holder = makeHolder();

  const acquired = await acquireLock(db, scope, holder);
  if (!acquired) {
    throw new Error(`[codemem-libsql] could not acquire write lock for ${scope}`);
  }

  try {
    const id = randomUUID();

    // Transactional write — atomic snapshot, no partial state visible to readers.
    await db.transaction(async (tx) => {
      await tx.insert(checkpoints).values({
        id,
        project_id:     data.projectId,
        session_id:     data.sessionId,
        goal:           data.goal,
        status:         data.status,
        last_action:    data.lastAction,
        next_action:    data.nextAction,
        blockers:       data.blockers,
        files_changed:  data.filesChanged ? JSON.stringify(data.filesChanged) : null,
        decisions:      data.decisions    ? JSON.stringify(data.decisions)    : null,
        open_questions: data.openQuestions? JSON.stringify(data.openQuestions): null,
        context_notes:  data.contextNotes,
        turn_count:     data.turnCount,
        token_estimate: data.tokenEstimate,
      });
    });

    return id;
  } finally {
    await releaseLock(db, scope, holder);
  }
}

// Read latest checkpoint — consistent snapshot in one query (no file read race)
export async function readLatestCheckpoint(db: Db, sessionId: string) {
  const rows = await db
    .select()
    .from(checkpoints)
    .where(eq(checkpoints.session_id, sessionId))
    .orderBy(sql`${checkpoints.created_at} DESC, rowid DESC`)
    .limit(1);
  return rows[0] ?? null;
}

// Read latest checkpoint for a project — used as fallback when session-specific lookup returns null
// (e.g., when resuming a new session in a project that had a checkpoint from a prior session)
export async function readLatestCheckpointForProject(db: Db, projectId: string) {
  const rows = await db
    .select()
    .from(checkpoints)
    .where(eq(checkpoints.project_id, projectId))
    .orderBy(sql`${checkpoints.created_at} DESC, rowid DESC`)
    .limit(1);
  return rows[0] ?? null;
}

// ─────────────────────────────────────────────
// Memory upsert  (replaces dual-write to MEMORY.md + SQLite)
// ─────────────────────────────────────────────

export interface MemoryData {
  id?:           string;
  projectId:     string;
  sessionId?:    string;
  scope?:        MemoryScope;
  kind?:         MemoryKind;
  quality?:      MemoryQuality;
  title:         string;
  body:          string;
  bodyRaw?:      string;
  facts?:        string[];
  concepts?:     string[];
  filesRead?:    string[];
  filesModified?:string[];
  tags?:         string[];
  toolName?:     string;
  sourceEventId?:string;
  promotesId?:   string;
  expiresAt?:    Date;
}

export async function upsertMemory(db: Db, data: MemoryData): Promise<string> {
  const scope = `project:${data.projectId}`;
  const holder = makeHolder();

  const acquired = await acquireLock(db, scope, holder);
  if (!acquired) {
    throw new Error(`[codemem-libsql] could not acquire write lock for ${scope}`);
  }

  try {
    const id = data.id ?? randomUUID();

    // Transactional upsert — no partial state visible to readers.
    await db.transaction(async (tx) => {
      await tx
        .insert(memories)
        .values({
          id,
          project_id:     data.projectId,
          session_id:     data.sessionId,
          scope:          data.scope ?? "session",
          kind:           data.kind  ?? "note",
          quality:        data.quality ?? "medium",
          title:          data.title,
          body:           data.body,
          body_raw:       data.bodyRaw,
          facts:          data.facts          ? JSON.stringify(data.facts)          : null,
          concepts:       data.concepts       ? JSON.stringify(data.concepts)       : null,
          files_read:     data.filesRead      ? JSON.stringify(data.filesRead)      : null,
          files_modified: data.filesModified  ? JSON.stringify(data.filesModified)  : null,
          tags:           data.tags           ? JSON.stringify(data.tags)           : null,
          tool_name:      data.toolName,
          source_event_id:data.sourceEventId,
          promotes_id:    data.promotesId,
          expires_at:     data.expiresAt
                            ? Math.floor(data.expiresAt.getTime() / 1000)
                            : null,
        })
        .onConflictDoUpdate({
          target: memories.id,
          set: {
            body:           data.body,
            body_raw:       data.bodyRaw,
            facts:          data.facts         ? JSON.stringify(data.facts)         : null,
            concepts:       data.concepts      ? JSON.stringify(data.concepts)      : null,
            files_modified: data.filesModified ? JSON.stringify(data.filesModified) : null,
            tags:           data.tags          ? JSON.stringify(data.tags)          : null,
            quality:        data.quality,
            scope:          data.scope,
            version:        sql`${memories.version} + 1`,  // optimistic concurrency bump
            updated_at:     sql`(unixepoch())`,
          },
        });
    });

    return id;
  } finally {
    await releaseLock(db, scope, holder);
  }
}

// ─────────────────────────────────────────────
// Raw event enqueue  (durable, survives crash)
// ─────────────────────────────────────────────

export async function enqueueEvent(
  db: Db,
  event: {
    projectId:  string;
    sessionId?: string;
    eventType:  string;
    hookName?:  string;
    payload:    unknown;
  }
): Promise<string> {
  const id = randomUUID();

  // No lock needed — raw_events is append-only from many writers
  await db.insert(rawEvents).values({
    id,
    project_id: event.projectId,
    session_id: event.sessionId,
    event_type: event.eventType,
    hook_name:  event.hookName,
    payload:    JSON.stringify(event.payload),
    status:     "pending",
  });

  return id;
}

// ─────────────────────────────────────────────
// Scope promotion  (session → project → global)
// ─────────────────────────────────────────────

export async function promoteMemory(
  db: Db,
  memoryId: string,
  toScope: "project" | "global"
): Promise<string> {
  let promotedId = "";

  await db.transaction(async (tx) => {
    const [existing] = await tx
      .select()
      .from(memories)
      .where(eq(memories.id, memoryId))
      .limit(1);

    if (!existing) throw new Error(`Memory ${memoryId} not found`);

    promotedId = randomUUID();

    // Insert a new promoted row referencing the original
    await tx.insert(memories).values({
      ...existing,
      id:          promotedId,
      scope:       toScope,
      promotes_id: memoryId,
      version:     1,
      created_at:  new Date(),
      updated_at:  new Date(),
    });

    // Deactivate the original session-scoped entry
    await tx
      .update(memories)
      .set({ active: false, updated_at: new Date() })
      .where(eq(memories.id, memoryId));
  });

  return promotedId;
}

// ─────────────────────────────────────────────
// Soft delete with audit log
// ─────────────────────────────────────────────

export async function softDeleteMemory(
  db: Db,
  memoryId: string,
  reason: "user" | "retention" | "prune" | "merge" = "user"
): Promise<void> {
  await db.transaction(async (tx) => {
    const [m] = await tx
      .select({ project_id: memories.project_id })
      .from(memories)
      .where(eq(memories.id, memoryId))
      .limit(1);

    await tx
      .update(memories)
      .set({ active: false, updated_at: new Date() })
      .where(eq(memories.id, memoryId));

    await tx.insert(deletionLog).values({
      id:         randomUUID(),
      memory_id:  memoryId,
      project_id: m?.project_id,
      reason,
      deleted_by: reason === "user" ? "user" : "system",
    });
  });
}

// ─────────────────────────────────────────────
// Lock sweeper  (called by the observer on startup + periodic interval)
// ─────────────────────────────────────────────

export async function sweepExpiredLocks(db: Db) {
  const now = Math.floor(Date.now() / 1000);
  await db.delete(writerLock).where(lt(writerLock.expires_at, new Date(now * 1000)));
}
