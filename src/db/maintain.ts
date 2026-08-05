/**
 * maintain.ts
 *
 * Background maintenance for the memory layer.
 * Implements MiMoCode's Dream (periodic merge/dedup) concept:
 *   - Scans project-scoped memories
 *   - Finds near-duplicates via hybridSearch (FTS5 + vec0)
 *   - Merges survivor (absorbs facts/concepts/tags)
 *   - Soft-deletes duplicates with reason="merge"
 *
 * Scheduled from context.ts via setInterval. Runs every CODEMEM_DREAM_INTERVAL_MS (default 7 days).
 * Errors are caught and logged — never crashes the process.
 */

import { eq, sql } from "drizzle-orm";
import { randomUUID } from "node:crypto";
import type { Db } from "../context.js";
import { memories, deletionLog, writerLock } from "./schema.js";
import { hybridSearch } from "./retrieve.js";

const DREAM_MIN_SCORE = parseFloat(process.env.CODEMEM_DREAM_THRESHOLD ?? "0.85");
const LOCK_TTL_MS = 30_000;

// ─────────────────────────────────────────────
// Lock helpers (mirrors write.ts pattern)
// ─────────────────────────────────────────────

function makeHolder(): string {
  return `${process.pid}@${require("os").hostname()}`;
}

async function acquireLock(db: Db, scope: string, holder: string): Promise<boolean> {
  const now = Math.floor(Date.now() / 1000);
  const expires = now + Math.floor(LOCK_TTL_MS / 1000);
  try {
    await db.delete(writerLock).where(sql`scope = ${scope} AND expires_at < ${now}`);
    try {
      await db.insert(writerLock).values({
        scope,
        holder,
        acquired_at: new Date(now * 1000),
        expires_at: new Date(expires * 1000),
      });
      return true;
    } catch {
      return false;
    }
  } catch {
    return false;
  }
}

async function releaseLock(db: Db, scope: string, holder: string) {
  await db.delete(writerLock).where(sql`scope = ${scope} AND holder = ${holder}`);
}

// ─────────────────────────────────────────────
// Duplicate detection
// ─────────────────────────────────────────────

interface DuplicateCluster {
  survivorId: string;
  duplicateIds: string[];
}

/**
 * Find clusters of near-duplicate memories for a project.
 * Uses Union-Find to handle transitivity: if A~B and B~C, all three
 * end up in the same cluster even if A and C don't directly match.
 *
 * Survivor selection: higher quality wins; tiebreak by created_at ASC (older = keeper).
 */
async function findDuplicateClusters(db: Db, projectId: string): Promise<DuplicateCluster[]> {
  const memories = await db.all<{ id: string; quality: string; created_at: number }>(
    sql`SELECT id, quality, created_at FROM memories
        WHERE project_id = ${projectId}
          AND active = 1
          AND scope IN ('project', 'global')
        ORDER BY created_at ASC`
  );

  if (memories.length < 2) return [];

  // Union-Find
  const parent = new Map<string, string>();
  for (const m of memories) parent.set(m.id, m.id);

  function find(x: string): string {
    const p = parent.get(x)!;
    if (p !== x) parent.set(x, find(p));
    return parent.get(x)!;
  }

  function union(a: string, b: string) {
    const ra = find(a);
    const rb = find(b);
    if (ra !== rb) parent.set(ra, rb);
  }

  // For each memory, find its nearest neighbours
  const QUALITY_RANK: Record<string, number> = { high: 3, medium: 2, low: 1 };

  for (const m of memories) {
    try {
      // Fetch this memory's text for the search query
      const row = await db.all<{ title: string; body: string }>(
        sql`SELECT title, body FROM memories WHERE id = ${m.id}`
      );
      if (!row[0]) continue;

      const dupHits = await hybridSearch(db, {
        projectId,
        query: `${row[0].title} ${row[0].body}`,
        scopes: ["project", "global"],
        limit: 5,
        alpha: 0.65,
        minScore: DREAM_MIN_SCORE,
        recencyBoostDays: 180,
      });

      for (const hit of dupHits) {
        if (hit.id === m.id) continue;
        if (!parent.has(hit.id)) continue;
        union(m.id, hit.id);
      }
    } catch {
      // Skip this memory on search failure
    }
  }

  // Group by cluster root
  const clusters = new Map<string, string[]>();
  for (const m of memories) {
    const root = find(m.id);
    if (!clusters.has(root)) clusters.set(root, []);
    clusters.get(root)!.push(m.id);
  }

  // Build result: survivor = highest quality, oldest; rest are duplicates
  const result: DuplicateCluster[] = [];
  const memMap = new Map(memories.map(m => [m.id, m]));

  for (const [, memberIds] of clusters) {
    if (memberIds.length < 2) continue; // singleton — not a duplicate

    memberIds.sort((a, b) => {
      const ma = memMap.get(a)!;
      const mb = memMap.get(b)!;
      const qa = QUALITY_RANK[ma.quality] ?? 2;
      const qb = QUALITY_RANK[mb.quality] ?? 2;
      if (qa !== qb) return qb - qa; // higher quality first
      return ma.created_at - mb.created_at; // older first
    });

    result.push({
      survivorId: memberIds[0]!,
      duplicateIds: memberIds.slice(1),
    });
  }

  return result;
}

// ─────────────────────────────────────────────
// Merge: survivor absorbs, duplicates deactivated
// ─────────────────────────────────────────────

function unionArrays(...arrays: (string[] | null)[]): string[] {
  const seen = new Set<string>();
  for (const arr of arrays) {
    if (!arr) continue;
    for (const item of arr) seen.add(item);
  }
  return [...seen];
}

/**
 * Merge duplicate memories into a single survivor.
 * Transaction: update survivor facts/concepts/tags + soft-delete duplicates + log.
 * Acquires project-scoped lock for the duration.
 */
async function mergeMemories(
  db: Db,
  survivorId: string,
  duplicateIds: string[],
  mergedFacts: string[],
  mergedConcepts: string[],
  mergedTags: string[],
  mergedFilesRead: string[],
  mergedFilesModified: string[],
): Promise<void> {
  if (duplicateIds.length === 0) return;

  // Get survivor's project_id for lock scoping
  const [survivor] = await db
    .select({ project_id: memories.project_id })
    .from(memories)
    .where(eq(memories.id, survivorId))
    .limit(1);

  if (!survivor) throw new Error(`Survivor ${survivorId} not found`);

  const scope = `project:${survivor.project_id}`;
  const holder = makeHolder();

  if (!await acquireLock(db, scope, holder)) {
    throw new Error(`[codemem-libsql] could not acquire write lock for ${scope}`);
  }

  try {
    await db.transaction(async (tx) => {
      // Update survivor with merged arrays (bumps version)
      await tx
        .update(memories)
        .set({
          facts:           mergedFacts.length      ? JSON.stringify(mergedFacts)      : null,
          concepts:        mergedConcepts.length    ? JSON.stringify(mergedConcepts)   : null,
          tags:            mergedTags.length         ? JSON.stringify(mergedTags)       : null,
          files_read:      mergedFilesRead.length    ? JSON.stringify(mergedFilesRead)  : null,
          files_modified:  mergedFilesModified.length? JSON.stringify(mergedFilesModified): null,
          version:         sql`${memories.version} + 1`,
          updated_at:      sql`(unixepoch())`,
        })
        .where(eq(memories.id, survivorId));

      // Soft-delete each duplicate with reason="merge"
      for (const dupId of duplicateIds) {
        await tx
          .update(memories)
          .set({ active: false, updated_at: sql`(unixepoch())` })
          .where(eq(memories.id, dupId));

        await tx.insert(deletionLog).values({
          id:         randomUUID(),
          memory_id:  dupId,
          project_id: survivor.project_id,
          reason:     "merge",
          deleted_by: "system",
        });
      }
    });
  } finally {
    await releaseLock(db, scope, holder);
  }
}

// ─────────────────────────────────────────────
// Dream: main maintenance entry point
// ─────────────────────────────────────────────

export interface DreamResult {
  projectsProcessed: number;
  clustersFound:     number;
  memoriesMerged:    number;
}

/**
 * Dream maintenance — scans all active project/global memories,
 * finds duplicates, merges them. Called periodically from context.ts.
 */
export async function dreamMaintenance(db: Db): Promise<DreamResult> {
  const projectRows = await db.all<{ project_id: string }>(
    sql`SELECT DISTINCT project_id FROM memories
        WHERE active = 1 AND scope IN ('project', 'global')`
  );

  const result: DreamResult = {
    projectsProcessed: 0,
    clustersFound:     0,
    memoriesMerged:    0,
  };

  for (const { project_id } of projectRows) {
    result.projectsProcessed++;

    try {
      const clusters = await findDuplicateClusters(db, project_id);
      result.clustersFound += clusters.length;

      for (const cluster of clusters) {
        // Gather data from all members to compute merged arrays
        const allIds = [cluster.survivorId, ...cluster.duplicateIds];
        const rows = await db.all<{
          id: string;
          facts: string | null;
          concepts: string | null;
          tags: string | null;
          files_read: string | null;
          files_modified: string | null;
        }>(
          sql`SELECT id, facts, concepts, tags, files_read, files_modified
              FROM memories WHERE id IN (${sql.join(allIds.map(id => sql`${id}`), sql`, `)})`
        );

        const survivorRow = rows.find(r => r.id === cluster.survivorId);
        const dupRows = rows.filter(r => r.id !== cluster.survivorId);

        const parse = (raw: string | null): string[] => {
          if (!raw) return [];
          try { return JSON.parse(raw); } catch { return []; }
        };

        const mergedFacts = unionArrays(
          survivorRow?.facts ? parse(survivorRow.facts) : null,
          ...dupRows.map(r => parse(r.facts)),
        );
        const mergedConcepts = unionArrays(
          survivorRow?.concepts ? parse(survivorRow.concepts) : null,
          ...dupRows.map(r => parse(r.concepts)),
        );
        const mergedTags = unionArrays(
          survivorRow?.tags ? parse(survivorRow.tags) : null,
          ...dupRows.map(r => parse(r.tags)),
        );
        const mergedFilesRead = unionArrays(
          survivorRow?.files_read ? parse(survivorRow.files_read) : null,
          ...dupRows.map(r => parse(r.files_read)),
        );
        const mergedFilesModified = unionArrays(
          survivorRow?.files_modified ? parse(survivorRow.files_modified) : null,
          ...dupRows.map(r => parse(r.files_modified)),
        );

        try {
          await mergeMemories(
            db,
            cluster.survivorId,
            cluster.duplicateIds,
            mergedFacts,
            mergedConcepts,
            mergedTags,
            mergedFilesRead,
            mergedFilesModified,
          );
          result.memoriesMerged += cluster.duplicateIds.length;
        } catch {
          // Individual merge failure — continue with next cluster
        }
      }
    } catch {
      // Project-level failure — continue with next project
    }
  }

  return result;
}
