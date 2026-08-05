/**
 * retrieve.ts
 *
 * Hybrid search: FTS5 BM25 (lexical) + vec0 (semantic), fused by score.
 * Replaces:
 *   - codemem's sqlite-vec + JS fallback
 *   - opencode-mem's FTS5 + Xenova JS embedding fallback
 *   - MiMoCode's BM25-only /recall
 *
 * With libSQL's native vec0, there is no JS fallback path —
 * the vector extension is always available.
 */

import { and, eq, sql } from "drizzle-orm";
import { createDb } from "./migrate.js";
import { memories, type MemoryScope, type MemoryKind } from "./schema.js";

type Db = ReturnType<typeof createDb>;

export interface RetrievalOptions {
  projectId:       string;
  query:           string;
  embedding?:      Float32Array;   // 384-dim; if omitted, falls back to FTS5-only
  scopes?:         MemoryScope[];
  kinds?:          MemoryKind[];
  limit?:          number;
  /**
   * Blend weight: 0 = pure lexical (BM25), 1 = pure semantic (vec cosine).
   * Default 0.65 matches opencode-mem's hybridSearchAlpha default.
   */
  alpha?:          number;
  minScore?:       number;         // minimum fused score to include (default 0.0)
  recencyBoostDays?: number;       // boost memories created within N days
}

export interface MemoryHit {
  id:          string;
  title:       string;
  body:        string;
  kind:        string;
  scope:       string;
  quality:     string | null;
  facts:       string[] | null;
  concepts:    string[] | null;
  files_read:  string[] | null;
  files_modified: string[] | null;
  tags:        string[] | null;
  created_at:  number;
  bm25Score:   number;
  vecScore:    number;
  fusedScore:  number;
}

// ─────────────────────────────────────────────
// FTS5 lexical search
// ─────────────────────────────────────────────

async function searchFts(
  db: Db,
  opts: RetrievalOptions
): Promise<Map<string, number>> {
  // FTS5 bm25() returns negative values; negate for natural ordering
  const rows = await db.all<{ id: string; bm25: number }>(sql`
    SELECT
      m.id,
      -bm25(memories_fts) AS bm25
    FROM memories_fts
    JOIN memories m ON m.rowid = memories_fts.rowid
    WHERE
      memories_fts MATCH ${opts.query}
      AND m.project_id = ${opts.projectId}
      AND m.active = 1
      ${opts.scopes?.length
        ? sql`AND m.scope IN (${sql.join(opts.scopes.map(s => sql`${s}`), sql`, `)})`
        : sql``}
      ${opts.kinds?.length
        ? sql`AND m.kind IN (${sql.join(opts.kinds.map(k => sql`${k}`), sql`, `)})`
        : sql``}
    ORDER BY bm25 DESC
    LIMIT ${(opts.limit ?? 20) * 2}
  `);

  const scores = new Map<string, number>();
  if (rows.length === 0) return scores;

  // Normalise to [0, 1]
  const max = Math.max(...rows.map(r => r.bm25));
  for (const r of rows) {
    scores.set(r.id, max > 0 ? r.bm25 / max : 0);
  }
  return scores;
}

// ─────────────────────────────────────────────
// vec0 semantic search
// ─────────────────────────────────────────────

async function searchVec(
  db: Db,
  opts: RetrievalOptions
): Promise<Map<string, number>> {
  if (!opts.embedding) return new Map();

  // vec0 expects a JSON array of floats
  const embeddingJson = JSON.stringify(Array.from(opts.embedding));

  let rows: { memory_id: string; distance: number }[];
  try {
    rows = await db.all<{ memory_id: string; distance: number }>(sql`
      SELECT
        v.memory_id,
        vec_distance_cosine(v.embedding, vec_f32(${embeddingJson})) AS distance
      FROM memories_vec v
      JOIN memories m ON m.id = v.memory_id
      WHERE
        m.project_id = ${opts.projectId}
        AND m.active = 1
        ${opts.scopes?.length
          ? sql`AND m.scope IN (${sql.join(opts.scopes.map(s => sql`${s}`), sql`, `)})`
          : sql``}
      ORDER BY distance ASC
      LIMIT ${(opts.limit ?? 20) * 2}
    `);
  } catch (e: any) {
    // memories_vec may not exist if vec0 extension is unavailable
    const msg = e.message ?? e.cause?.message ?? String(e);
    if (msg.includes('no such table') || msg.includes('no such module') || msg.includes('vec0')) {
      return new Map();
    }
    throw e;
  }

  const scores = new Map<string, number>();
  if (rows.length === 0) return scores;

  // Convert distance → similarity score in [0, 1]
  // cosine distance ∈ [0, 2]; similarity = 1 - (distance / 2)
  for (const r of rows) {
    scores.set(r.memory_id, 1 - r.distance / 2);
  }
  return scores;
}

// ─────────────────────────────────────────────
// Recency boost
// ─────────────────────────────────────────────

function recencyBoost(createdAt: number, boostDays: number): number {
  const ageDays = (Date.now() / 1000 - createdAt) / 86400;
  if (ageDays >= boostDays) return 0;
  // Linear decay from 0.15 at day 0 to 0 at boostDays
  return 0.15 * (1 - ageDays / boostDays);
}

// Kind boost — structured memories rank higher for pack assembly
const KIND_BOOST: Record<string, number> = {
  decision:   0.10,
  rule:       0.10,
  bugfix:     0.05,
  feature:    0.05,
  discovery:  0.03,
  fact:       0.03,
  note:       0.00,
  refactor:   0.00,
  change:     0.00,
  exploration:0.00,
};

// ─────────────────────────────────────────────
// Hybrid search — public entry point
// ─────────────────────────────────────────────

export async function hybridSearch(
  db: Db,
  opts: RetrievalOptions
): Promise<MemoryHit[]> {
  const alpha   = opts.alpha           ?? 0.65;
  const limit   = opts.limit           ?? 10;
  const minScore= opts.minScore        ?? 0.0;
  const boostDays = opts.recencyBoostDays ?? 14;

  const [ftsScores, vecScores] = await Promise.all([
    searchFts(db, opts),
    searchVec(db, opts),
  ]);

  // Union of all candidate IDs
  const allIds = new Set([...ftsScores.keys(), ...vecScores.keys()]);

  if (allIds.size === 0) return [];

  // Fetch full rows for all candidates
  const rows = await db
    .select()
    .from(memories)
    .where(
      and(
        eq(memories.project_id, opts.projectId),
        eq(memories.active, true),
        sql`${memories.id} IN (${sql.join(
          [...allIds].map(id => sql`${id}`),
          sql`, `
        )})`
      )
    );

  // Score and rank
  const hits: MemoryHit[] = rows.map(row => {
    const bm25 = ftsScores.get(row.id) ?? 0;
    const vec  = vecScores.get(row.id)  ?? 0;
    const kind = row.kind ?? "note";

    const fused =
      (1 - alpha) * bm25 +
      alpha       * vec  +
      recencyBoost(row.created_at as unknown as number, boostDays) +
      (KIND_BOOST[kind] ?? 0);

    return {
      id:             row.id,
      title:          row.title,
      body:           row.body,
      kind,
      scope:          row.scope,
      quality:        row.quality,
      facts:          row.facts          ? JSON.parse(row.facts)           : null,
      concepts:       row.concepts       ? JSON.parse(row.concepts)        : null,
      files_read:     row.files_read     ? JSON.parse(row.files_read)      : null,
      files_modified: row.files_modified ? JSON.parse(row.files_modified)  : null,
      tags:           row.tags           ? JSON.parse(row.tags)            : null,
      created_at:     row.created_at as unknown as number,
      bm25Score:      bm25,
      vecScore:       vec,
      fusedScore:     fused,
    };
  });

  return hits
    .filter(h => h.fusedScore >= minScore)
    .sort((a, b) => b.fusedScore - a.fusedScore)
    .slice(0, limit);
}

// ─────────────────────────────────────────────
// Context pack assembly  (mirrors codemem's build_memory_pack)
// ─────────────────────────────────────────────

export async function buildMemoryPack(
  db: Db,
  opts: RetrievalOptions & { maxTokens?: number }
): Promise<string> {
  const hits = await hybridSearch(db, { ...opts, limit: opts.limit ?? 20 });
  if (hits.length === 0) return "";

  const maxTokens = opts.maxTokens ?? 2000;
  const lines: string[] = ["<memory_context>"];
  let tokenBudget = maxTokens;

  for (const hit of hits) {
    const block = renderMemoryBlock(hit);
    const approxTokens = Math.ceil(block.length / 4); // rough 4-char/token estimate

    if (approxTokens > tokenBudget) break;

    lines.push(block);
    tokenBudget -= approxTokens;
  }

  lines.push("</memory_context>");
  return lines.join("\n\n");
}

function renderMemoryBlock(hit: MemoryHit): string {
  const parts: string[] = [
    `## [${hit.kind}] ${hit.title}`,
    hit.body,
  ];

  if (hit.facts?.length)     parts.push(`**Facts:** ${hit.facts.join("; ")}`);
  if (hit.concepts?.length)  parts.push(`**Concepts:** ${hit.concepts.join(", ")}`);
  if (hit.files_modified?.length)
    parts.push(`**Files modified:** ${hit.files_modified.join(", ")}`);

  return parts.join("\n");
}

// ─────────────────────────────────────────────
// Embedding upsert  (called by observer after memory is created)
// ─────────────────────────────────────────────

export async function upsertEmbedding(
  db: Db,
  memoryId: string,
  embedding: Float32Array
): Promise<void> {
  const embeddingJson = JSON.stringify(Array.from(embedding));

  try {
    await db.run(sql`
      INSERT INTO memories_vec (memory_id, embedding)
      VALUES (${memoryId}, vec_f32(${embeddingJson}))
      ON CONFLICT(memory_id) DO UPDATE SET
        embedding = excluded.embedding
    `);
  } catch (e: any) {
    // memories_vec may not exist if vec0 extension is unavailable
    const msg = e.message ?? e.cause?.message ?? String(e);
    if (msg.includes('no such table') || msg.includes('no such module') || msg.includes('vec0')) {
      console.warn(`[codemem-libsql] memories_vec not available — embedding not stored`);
    } else {
      throw e;
    }
  }
}
