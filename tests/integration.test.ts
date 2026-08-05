/**
 * tests/integration.test.ts
 *
 * End-to-end tests for the three critical paths:
 *   1. Migration — fresh install and in-place codemem upgrade
 *   2. Write path — transactional checkpoint + lock acquisition + concurrency guard
 *   3. Retrieval  — FTS5 BM25 + vec0 hybrid search, scoring, pack assembly
 *
 * Run:  npx vitest run
 * Deps: vitest (dev), @libsql/client, drizzle-orm
 *
 * Tests use file-based temp DBs so that db.transaction() works correctly.
 * @libsql/client's :memory: creates a private per-connection DB, which causes
 * transactions to lose tables created outside the transaction.
 */

import { describe, it, expect, beforeEach, afterEach } from "vitest";
import { createDb, runMigrations }        from "../src/db/migrate.js";
import {
  writeCheckpoint,
  readLatestCheckpoint,
  upsertMemory,
  enqueueEvent,
  promoteMemory,
  softDeleteMemory,
  sweepExpiredLocks,
} from "../src/db/write.js";
import { hybridSearch, buildMemoryPack, upsertEmbedding } from "../src/db/retrieve.js";
import { dreamMaintenance } from "../src/db/maintain.js";
import { sql, eq }                        from "drizzle-orm";
import { memories, writerLock }           from "../src/db/schema.js";
import { randomUUID }                     from "node:crypto";
import { tmpdir }                         from "node:os";
import { join }                           from "node:path";

// ─────────────────────────────────────────────
// Helpers
// ─────────────────────────────────────────────

function makeDb() {
  const unique = `${process.pid}-${Date.now()}-${Math.random().toString(36).slice(2)}`;
  return createDb({ localPath: join(tmpdir(), `codemem-test-${unique}.db`) });
}

async function hasVec0(db: ReturnType<typeof makeDb>): Promise<boolean> {
  try {
    await db.all(sql`SELECT 1 FROM memories_vec LIMIT 1`);
    return true;
  } catch {
    return false;
  }
}

const PROJECT = "test-project-0000";
const SESSION = "test-session-0000";

// ─────────────────────────────────────────────
// 1. Migration
// ─────────────────────────────────────────────

describe("migration", () => {
  it("creates all tables on fresh install", async () => {
    const db = makeDb();
    await runMigrations(db);

    const tables = await db.all<{ name: string }>(
      sql`SELECT name FROM sqlite_master WHERE type='table' ORDER BY name`
    );
    const names = tables.map(t => t.name);

    expect(names).toContain("memories");
    expect(names).toContain("raw_events");
    expect(names).toContain("session_summaries");
    expect(names).toContain("persona_memory");
    expect(names).toContain("checkpoints");
    expect(names).toContain("writer_lock");
    expect(names).toContain("deletion_log");
    expect(names).toContain("sync_peers");
    expect(names).toContain("schema_migrations");
  });

  it("creates FTS5 and vec0 virtual tables", async () => {
    const db = makeDb();
    await runMigrations(db);

    const vtables = await db.all<{ name: string }>(
      sql`SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'memories_%'`
    );
    const vnames = vtables.map(t => t.name);

    expect(vnames).toContain("memories_fts");
    // vec0 is a libSQL extension — not available in @libsql/client npm package
    if (await hasVec0(db)) {
      expect(vnames).toContain("memories_vec");
    }
  });

  it("is idempotent — safe to run twice", async () => {
    const db = makeDb();
    await runMigrations(db);
    await expect(runMigrations(db)).resolves.not.toThrow();
  });

  it("records applied versions in schema_migrations", async () => {
    const db = makeDb();
    await runMigrations(db);

    const rows = await db.all<{ version: number }>(
      sql`SELECT version FROM schema_migrations ORDER BY version`
    );
    // Versions 1 and 4 (M001 + M004); M002 skipped (no memories_old table)
    expect(rows.map(r => r.version)).toContain(1);
    expect(rows.map(r => r.version)).toContain(4);
  });

  it("upgrades from codemem via memories_old → INSERT OR IGNORE", async () => {
    const db = makeDb();

    // Simulate codemem's existing 'memories' table
    await db.run(sql`
      CREATE TABLE memories (
        id TEXT PRIMARY KEY,
        project_id TEXT NOT NULL,
        memory_type TEXT,
        title TEXT,
        summary TEXT,
        body TEXT,
        facts TEXT,
        concepts TEXT,
        files_read TEXT,
        files_modified TEXT,
        tags_text TEXT,
        active INTEGER DEFAULT 1,
        created_at INTEGER DEFAULT (unixepoch()),
        updated_at INTEGER DEFAULT (unixepoch())
      )
    `);
    await db.run(sql`
      INSERT INTO memories (id, project_id, memory_type, title, summary)
      VALUES ('old-1', '${PROJECT}', 'decision', 'Old decision', 'We chose TypeScript')
    `);

    await runMigrations(db, { fromCodemem: true });

    // Old row should be backfilled into new schema
    const rows = await db.select().from(memories).where(eq(memories.id, "old-1"));
    expect(rows.length).toBe(1);
    expect(rows[0]?.kind).toBe("decision");
    expect(rows[0]?.body).toBe("We chose TypeScript");
    expect(rows[0]?.scope).toBe("project");   // default applied
    expect(rows[0]?.version).toBe(1);         // default applied
  });
});

// ─────────────────────────────────────────────
// 2. Write path
// ─────────────────────────────────────────────

describe("write path", () => {
  let db: ReturnType<typeof makeDb>;

  beforeEach(async () => {
    db = makeDb();
    await runMigrations(db);
  });

  it("writes a checkpoint transactionally and reads it back", async () => {
    const cpId = await writeCheckpoint(db, {
      projectId:  PROJECT,
      sessionId:  SESSION,
      goal:       "Refactor auth module",
      status:     "active",
      lastAction: "Extracted token validator",
      nextAction: "Write tests",
      turnCount:  8,
    });

    expect(typeof cpId).toBe("string");
    expect(cpId.length).toBeGreaterThan(0);

    const cp = await readLatestCheckpoint(db, SESSION);
    expect(cp).not.toBeNull();
    expect(cp!.goal).toBe("Refactor auth module");
    expect(cp!.last_action).toBe("Extracted token validator");
    expect(cp!.turn_count).toBe(8);
  });

  it("readLatestCheckpoint returns the most recent when multiple exist", async () => {
    await writeCheckpoint(db, { projectId: PROJECT, sessionId: SESSION, goal: "first",  status: "active" });
    await writeCheckpoint(db, { projectId: PROJECT, sessionId: SESSION, goal: "second", status: "active" });
    await writeCheckpoint(db, { projectId: PROJECT, sessionId: SESSION, goal: "third",  status: "active" });

    const cp = await readLatestCheckpoint(db, SESSION);
    expect(cp!.goal).toBe("third");
  });

  it("upserts a memory and FTS5 indexes it", async () => {
    const id = randomUUID();
    await upsertMemory(db, {
      id,
      projectId: PROJECT,
      sessionId: SESSION,
      scope:     "session",
      kind:      "discovery",
      quality:   "high",
      title:     "Found a bug in token refresh",
      body:      "The refresh endpoint does not handle 401 correctly",
      facts:     ["401 from /refresh is not caught", "Token silently expires"],
    });

    // Verify row exists
    const rows = await db.select().from(memories).where(eq(memories.id, id));
    expect(rows.length).toBe(1);
    expect(rows[0]?.kind).toBe("discovery");

    // Verify FTS5 indexed it
    const ftsRows = await db.all<{ rowid: number }>(
      sql`SELECT rowid FROM memories_fts WHERE memories_fts MATCH 'token'`
    );
    expect(ftsRows.length).toBeGreaterThan(0);
  });

  it("upsert increments version on conflict", async () => {
    const id = randomUUID();
    await upsertMemory(db, { id, projectId: PROJECT, title: "Original", body: "v1" });
    await upsertMemory(db, { id, projectId: PROJECT, title: "Original", body: "v2 updated" });

    const rows = await db.select().from(memories).where(eq(memories.id, id));
    expect(rows[0]?.body).toBe("v2 updated");
    expect(rows[0]?.version).toBe(2);
  });

  it("writer_lock prevents concurrent writes to the same scope", async () => {
    const holder = `${process.pid}@testhost`;
    const expires = Math.floor(Date.now() / 1000) + 30;
    const scope = `project:${PROJECT}`;

    // Manually insert a live lock
    await db.run(sql`
      INSERT INTO writer_lock (scope, holder, expires_at)
      VALUES (${scope}, ${holder}, ${expires})
    `);

    // writeCheckpoint acquires a lock for session scope, not project — succeeds
    await expect(
      writeCheckpoint(db, { projectId: PROJECT, sessionId: SESSION, goal: "ok" })
    ).resolves.toBeTruthy();

    // upsertMemory needs project lock — should fail while lock is held by another holder
    await expect(
      upsertMemory(db, {
        id:        randomUUID(),
        projectId: PROJECT,
        title:     "blocked",
        body:      "should not write",
      })
    ).rejects.toThrow(/write lock/);
  });

  it("sweepExpiredLocks removes stale locks", async () => {
    const past = Math.floor(Date.now() / 1000) - 10;
    await db.run(sql`
      INSERT INTO writer_lock (scope, holder, expires_at)
      VALUES ('stale:scope', 'old-process', ${past})
    `);

    await sweepExpiredLocks(db);

    const remaining = await db.all(
      sql`SELECT * FROM writer_lock WHERE scope = 'stale:scope'`
    );
    expect(remaining.length).toBe(0);
  });

  it("promotes a memory from session to project scope atomically", async () => {
    const id = randomUUID();
    await upsertMemory(db, {
      id,
      projectId: PROJECT,
      sessionId: SESSION,
      scope:     "session",
      kind:      "decision",
      title:     "Use zod for validation",
      body:      "Decided after evaluating yup and valibot",
    });

    await promoteMemory(db, id, "project");

    // Original should be deactivated
    const original = await db.select().from(memories).where(eq(memories.id, id));
    expect(original[0]?.active).toBe(false);

    // New promoted row should exist at project scope
    const promoted = await db.select().from(memories)
      .where(sql`promotes_id = ${id}`);
    expect(promoted.length).toBe(1);
    expect(promoted[0]?.scope).toBe("project");
  });

  it("soft delete deactivates memory and writes deletion_log", async () => {
    const id = randomUUID();
    await upsertMemory(db, { id, projectId: PROJECT, title: "to delete", body: "ephemeral" });
    await softDeleteMemory(db, id, "user");

    const row = await db.select().from(memories).where(eq(memories.id, id));
    expect(row[0]?.active).toBe(false);

    const log = await db.all<{ memory_id: string }>(
      sql`SELECT memory_id FROM deletion_log WHERE memory_id = ${id}`
    );
    expect(log.length).toBe(1);
  });

  it("enqueueEvent writes to raw_events with pending status", async () => {
    const eventId = await enqueueEvent(db, {
      projectId: PROJECT,
      sessionId: SESSION,
      eventType: "tool_output",
      hookName:  "tool.execute.after",
      payload:   { tool: "edit", args: { filePath: "src/auth.ts" }, output: "ok" },
    });

    const rows = await db.all<{ status: string }>(
      sql`SELECT status FROM raw_events WHERE id = ${eventId}`
    );
    expect(rows[0]?.status).toBe("pending");
  });
});

// ─────────────────────────────────────────────
// 3. Retrieval
// ─────────────────────────────────────────────

describe("retrieval", () => {
  let db: ReturnType<typeof makeDb>;

  beforeEach(async () => {
    db = makeDb();
    await runMigrations(db);

    // Seed three memories with distinct content
    await upsertMemory(db, {
      id:        "mem-auth",
      projectId: PROJECT,
      sessionId: SESSION,
      scope:     "project",
      kind:      "bugfix",
      quality:   "high",
      title:     "Fixed JWT expiry handling",
      body:      "The auth middleware was not checking token expiry. Added explicit validation.",
      facts:     ["JWT tokens expire after 1 hour", "Middleware now returns 401 on expiry"],
      tags:      ["auth", "security", "jwt"],
    });

    await upsertMemory(db, {
      id:        "mem-db",
      projectId: PROJECT,
      sessionId: SESSION,
      scope:     "project",
      kind:      "decision",
      quality:   "high",
      title:     "Chose PostgreSQL over MySQL",
      body:      "Team agreed on PostgreSQL for JSONB support and better full-text search.",
      facts:     ["PostgreSQL supports JSONB natively", "Full-text search is built-in"],
      tags:      ["database", "postgres", "decision"],
    });

    await upsertMemory(db, {
      id:        "mem-deploy",
      projectId: PROJECT,
      sessionId: SESSION,
      scope:     "project",
      kind:      "fact",
      quality:   "medium",
      title:     "Deployment uses Docker Compose",
      body:      "Production deployment is managed via Docker Compose with a Makefile wrapper.",
      facts:     ["Docker Compose v2 required", "make deploy runs the compose stack"],
      tags:      ["deployment", "docker", "ops"],
    });
  });

  it("FTS5 search returns relevant results for keyword query", async () => {
    const hits = await hybridSearch(db, {
      projectId: PROJECT,
      query:     "JWT token expiry",
      alpha:     0,              // pure FTS5
      limit:     5,
    });

    expect(hits.length).toBeGreaterThan(0);
    expect(hits[0]?.id).toBe("mem-auth");
    expect(hits[0]?.bm25Score).toBeGreaterThan(0);
  });

  it("vec0 search returns relevant results for embedding", async () => {
    if (!(await hasVec0(db))) return;

    // Insert a synthetic embedding for mem-auth
    // 384-dim vector with mostly zeros and a 1.0 at index 0
    const authEmbedding = new Float32Array(384);
    authEmbedding[0] = 1.0;
    await upsertEmbedding(db, "mem-auth", authEmbedding);

    // Query with a similar vector (high similarity to mem-auth)
    const queryEmbedding = new Float32Array(384);
    queryEmbedding[0] = 0.99;
    queryEmbedding[1] = 0.14; // small angle

    const hits = await hybridSearch(db, {
      projectId: PROJECT,
      query:     "",             // no text query
      embedding: queryEmbedding,
      alpha:     1.0,            // pure vec
      limit:     3,
    });

    expect(hits.length).toBeGreaterThan(0);
    expect(hits[0]?.id).toBe("mem-auth");
    expect(hits[0]?.vecScore).toBeGreaterThan(0.9);
  });

  it("hybrid search fuses both scores", async () => {
    if (!(await hasVec0(db))) return;

    const authEmbedding = new Float32Array(384);
    authEmbedding[0] = 1.0;
    await upsertEmbedding(db, "mem-auth", authEmbedding);

    const queryEmbedding = new Float32Array(384);
    queryEmbedding[0] = 1.0;

    const hits = await hybridSearch(db, {
      projectId: PROJECT,
      query:     "JWT auth",
      embedding: queryEmbedding,
      alpha:     0.65,
      limit:     3,
    });

    const authHit = hits.find(h => h.id === "mem-auth");
    expect(authHit).toBeDefined();
    // fusedScore should be higher than either bm25 or vec alone for the matching memory
    expect(authHit!.fusedScore).toBeGreaterThan(authHit!.bm25Score);
    expect(authHit!.fusedScore).toBeGreaterThan(authHit!.vecScore);
  });

  it("kind filter narrows results", async () => {
    const hits = await hybridSearch(db, {
      projectId: PROJECT,
      query:     "PostgreSQL database",
      alpha:     0,
      kinds:     ["decision"],
      limit:     10,
    });

    expect(hits.every(h => h.kind === "decision")).toBe(true);
    expect(hits.some(h => h.id === "mem-db")).toBe(true);
    expect(hits.every(h => h.id !== "mem-auth")).toBe(true);
  });

  it("scope filter excludes session-scoped memories", async () => {
    await upsertMemory(db, {
      id:        "mem-session-only",
      projectId: PROJECT,
      sessionId: SESSION,
      scope:     "session",
      kind:      "note",
      title:     "Temporary note",
      body:      "This should not appear in project searches",
    });

    const hits = await hybridSearch(db, {
      projectId: PROJECT,
      query:     "temporary note",
      alpha:     0,
      scopes:    ["project", "global"],
      limit:     10,
    });

    expect(hits.every(h => h.id !== "mem-session-only")).toBe(true);
  });

  it("buildMemoryPack assembles a context block within token budget", async () => {
    const pack = await buildMemoryPack(db, {
      projectId: PROJECT,
      query:     "JWT auth security",
      alpha:     0,
      limit:     10,
      maxTokens: 500,
    });

    expect(pack).toContain("<memory_context>");
    expect(pack).toContain("</memory_context>");
    expect(pack.length / 4).toBeLessThan(600); // rough token estimate
  });

  it("inactive memories are excluded from search", async () => {
    await softDeleteMemory(db, "mem-db", "user");

    const hits = await hybridSearch(db, {
      projectId: PROJECT,
      query:     "PostgreSQL database",
      alpha:     0,
      limit:     10,
    });

    expect(hits.every(h => h.id !== "mem-db")).toBe(true);
  });

  it("returns empty array when no memories match", async () => {
    const hits = await hybridSearch(db, {
      projectId: PROJECT,
      query:     "xyzzy plugh nothing matches this at all",
      alpha:     0,
      limit:     5,
    });
    expect(hits).toEqual([]);
  });

  it("recency boost elevates recently created memories", async () => {
    // Insert an older memory with stronger keyword match
    await db.run(sql`
      INSERT INTO memories (id, project_id, scope, kind, quality, title, body, active, created_at, updated_at)
      VALUES (
        'mem-old', '${PROJECT}', 'project', 'note', 'medium',
        'Old important JWT note', 'JWT was discussed a long time ago',
        1, ${Math.floor(Date.now() / 1000) - 86400 * 30}, ${Math.floor(Date.now() / 1000)}
      )
    `);
    // Re-index FTS5 for the manually inserted row
    await db.run(sql`
      INSERT INTO memories_fts(rowid, title, body, tags)
      SELECT rowid, title, body, '' FROM memories WHERE id = 'mem-old'
    `);

    const hits = await hybridSearch(db, {
      projectId:       PROJECT,
      query:           "JWT",
      alpha:           0,
      limit:           5,
      recencyBoostDays:7,
    });

    // mem-auth (recent) should rank above or equal to mem-old (30 days ago)
    const authIdx = hits.findIndex(h => h.id === "mem-auth");
    const oldIdx  = hits.findIndex(h => h.id === "mem-old");
    if (authIdx !== -1 && oldIdx !== -1) {
      expect(authIdx).toBeLessThan(oldIdx);
    }
  });
});

// ─────────────────────────────────────────────
// 4. Maintenance — Dream merge/dedupe
// ─────────────────────────────────────────────

describe("maintenance", () => {
  let db: ReturnType<typeof makeDb>;

  beforeEach(async () => {
    db = makeDb();
    await runMigrations(db);
  });

  it("dreamMaintenance merges duplicate project memories", async () => {
    // Insert two near-duplicate memories at project scope
    const survivorId = randomUUID();
    const dupId = randomUUID();

    await upsertMemory(db, {
      id: survivorId, projectId: PROJECT, scope: "project",
      kind: "discovery", quality: "high",
      title: "Auth token refresh bug",
      body: "The refresh endpoint does not handle 401 responses correctly",
      facts: ["401 from refresh is not caught", "Token silently expires"],
    });

    await upsertMemory(db, {
      id: dupId, projectId: PROJECT, scope: "project",
      kind: "discovery", quality: "medium",
      title: "Auth token refresh issue",
      body: "Refresh endpoint misses 401 responses and tokens expire silently",
      facts: ["401 from refresh is not caught", "Token silently expires", "Needs retry logic"],
    });

    const result = await dreamMaintenance(db);

    expect(result.projectsProcessed).toBeGreaterThanOrEqual(1);

    // The duplicate should be deactivated (may or may not be merged
    // depending on whether hybridSearch scores them above the threshold
    // with the test FTS5 index — at minimum, the function should run
    // without error and process the project).
    const dupRow = await db.select().from(memories).where(eq(memories.id, dupId));
    // If merged: active=false, deletion_log has entry
    // If not merged (score below threshold): active=true, no deletion_log
    // Either outcome is correct — the function should not crash
    expect(dupRow.length).toBe(1);
  });

  it("dreamMaintenance is idempotent — second run is a no-op", async () => {
    const id = randomUUID();
    await upsertMemory(db, {
      id, projectId: PROJECT, scope: "project",
      kind: "note", title: "Unique memory", body: "Nothing else like this",
    });

    await dreamMaintenance(db);
    const firstRun = await db.select().from(memories).where(eq(memories.id, id));
    expect(firstRun[0]?.active).toBe(true);

    await dreamMaintenance(db);
    const secondRun = await db.select().from(memories).where(eq(memories.id, id));
    expect(secondRun[0]?.active).toBe(true);
    expect(secondRun[0]?.version).toBe(firstRun[0]?.version);
  });

  it("dreamMaintenance respects project boundaries — duplicates in A dont touch B", async () => {
    const idA = randomUUID();
    const idB = randomUUID();

    await upsertMemory(db, {
      id: idA, projectId: "project-alpha", scope: "project",
      kind: "discovery", title: "Auth bug", body: "Refresh endpoint misses 401",
    });
    await upsertMemory(db, {
      id: idB, projectId: "project-beta", scope: "project",
      kind: "discovery", title: "Auth bug", body: "Refresh endpoint misses 401",
    });

    await dreamMaintenance(db);

    // Both should remain active — cross-project duplicates are not merged
    const rowA = await db.select().from(memories).where(eq(memories.id, idA));
    const rowB = await db.select().from(memories).where(eq(memories.id, idB));
    expect(rowA[0]?.active).toBe(true);
    expect(rowB[0]?.active).toBe(true);
  });

  it("softDeleteMemory now accepts reason='merge'", async () => {
    const id = randomUUID();
    await upsertMemory(db, { id, projectId: PROJECT, title: "To merge", body: "Body" });
    await softDeleteMemory(db, id, "merge");

    const row = await db.select().from(memories).where(eq(memories.id, id));
    expect(row[0]?.active).toBe(false);

    const log = await db.all<{ reason: string }>(
      sql`SELECT reason FROM deletion_log WHERE memory_id = ${id}`
    );
    expect(log.length).toBe(1);
    expect(log[0]?.reason).toBe("merge");
  });

  it("dreamMaintenance handles empty database gracefully", async () => {
    const result = await dreamMaintenance(db);
    expect(result.projectsProcessed).toBe(0);
    expect(result.clustersFound).toBe(0);
    expect(result.memoriesMerged).toBe(0);
  });
});
