/**
 * observer.ts
 *
 * Background pipeline that drains raw_events → typed memories.
 *
 * Replaces:
 *   - codemem's in-process compression pipeline (no crash durability)
 *   - opencode-mem's debounced async compressor (no queue, no retries)
 *
 * Design:
 *   - Poll every OBSERVER_POLL_MS for pending events
 *   - Process in batches of OBSERVER_BATCH_SIZE
 *   - Mark events 'processing' before touching them (prevents double-processing)
 *   - On success: mark 'done', write memory row, upsert embedding
 *   - On failure: mark 'failed', increment retries, retry up to MAX_RETRIES
 *   - Uses the Anthropic API (via the plugin's own client) for compression
 */

import { eq, sql, and } from "drizzle-orm";
import { randomUUID } from "node:crypto";
import type { Db } from "../context.js";
import { rawEvents, type MemoryKind } from "../db/schema.js";
import { upsertMemory, promoteMemory } from "../db/write.js";
import { upsertEmbedding } from "../db/retrieve.js";

const AUTO_PROMOTE_KINDS = new Set<MemoryKind>(["decision", "rule", "bugfix", "discovery"]);

const OBSERVER_POLL_MS    = parseInt(process.env.CODEMEM_OBSERVER_POLL_MS  ?? "5000",  10);
const OBSERVER_BATCH_SIZE = parseInt(process.env.CODEMEM_OBSERVER_BATCH    ?? "10",    10);
const MAX_RETRIES         = parseInt(process.env.CODEMEM_OBSERVER_RETRIES  ?? "3",     10);

// ─────────────────────────────────────────────
// Compression prompt — what the LLM sees per raw event
// ─────────────────────────────────────────────

function buildCompressionPrompt(eventPayload: unknown): string {
  return `You are a memory compression system for a coding assistant.
Given a raw event from a coding session, extract a structured memory.

RAW EVENT:
${JSON.stringify(eventPayload, null, 2)}

Respond ONLY with a JSON object matching this schema (no markdown, no preamble):
{
  "kind": "<bugfix|feature|refactor|change|discovery|decision|exploration|fact|rule|note>",
  "title": "<concise title, max 80 chars>",
  "body": "<2-4 sentence summary of what happened>",
  "facts": ["<atomic fact 1>", "<atomic fact 2>"],
  "concepts": ["<concept>"],
  "files_read": ["<path>"],
  "files_modified": ["<path>"],
  "tags": ["<tag>"],
  "quality": "<high|medium|low>"
}

Rules:
- If the event has no lasting value (e.g. a trivial bash command), respond with quality: "low"
- facts must be atomic, self-contained statements
- title must be useful to a future developer reading a list of memories
- files_modified should only include files that were actually changed`;
}

// ─────────────────────────────────────────────
// Embed helper — calls a local or remote embedding endpoint
// ─────────────────────────────────────────────

async function embedText(text: string): Promise<Float32Array | null> {
  // Prefer a local embedding endpoint (e.g. Ollama all-minilm)
  const endpoint = process.env.CODEMEM_EMBED_URL;
  if (!endpoint) return null;

  try {
    const res = await fetch(endpoint, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ input: text }),
    });
    if (!res.ok) return null;
    const json = await res.json() as { embedding: number[] };
    return new Float32Array(json.embedding);
  } catch {
    return null;
  }
}

// ─────────────────────────────────────────────
// Process one raw event
// ─────────────────────────────────────────────

interface CompressedMemory {
  kind:           MemoryKind;
  title:          string;
  body:           string;
  facts:          string[];
  concepts:       string[];
  files_read:     string[];
  files_modified: string[];
  tags:           string[];
  quality:        "high" | "medium" | "low";
}

async function compressEvent(
  payload: unknown,
  compressionApiUrl: string,
  compressionApiKey?: string,
): Promise<CompressedMemory | null> {
  // Use the Anthropic API directly — same pattern as the artifact API
  const res = await fetch(compressionApiUrl, {
    method: "POST",
    headers: {
      "Content-Type":  "application/json",
      ...(compressionApiKey ? { "x-api-key": compressionApiKey } : {}),
    },
    body: JSON.stringify({
      model:      process.env.CODEMEM_COMPRESS_MODEL ?? "claude-haiku-4-5-20251001",
      max_tokens: 512,
      messages: [
        { role: "user", content: buildCompressionPrompt(payload) },
      ],
    }),
  });

  if (!res.ok) return null;

  const data = await res.json() as { content: { type: string; text: string }[] };
  const textBlock = data.content.find(b => b.type === "text");
  if (!textBlock) return null;

  try {
    return JSON.parse(textBlock.text.trim()) as CompressedMemory;
  } catch {
    return null;
  }
}

// ─────────────────────────────────────────────
// Observer loop
// ─────────────────────────────────────────────

export function startObserver(db: Db): () => void {
  const compressionUrl =
    process.env.CODEMEM_COMPRESS_URL ?? "https://api.anthropic.com/v1/messages";
  const compressionKey = process.env.ANTHROPIC_API_KEY;

  let running = true;

  async function poll() {
    if (!running) return;

    try {
      // Claim a batch: mark 'processing' atomically
      const batch = await db.all<{ id: string; payload: string; project_id: string; session_id: string | null }>(
        sql`
          UPDATE raw_events
          SET status = 'processing'
          WHERE id IN (
            SELECT id FROM raw_events
            WHERE status = 'pending' AND retries < ${MAX_RETRIES}
            ORDER BY created_at ASC
            LIMIT ${OBSERVER_BATCH_SIZE}
          )
          RETURNING id, payload, project_id, session_id
        `
      );

      for (const row of batch) {
        try {
          const payload = JSON.parse(row.payload);

          const compressed = await compressEvent(payload, compressionUrl, compressionKey);

          if (!compressed || compressed.quality === "low") {
            // Low quality — store a minimal note, still mark done
            await upsertMemory(db, {
              id:         randomUUID(),
              projectId:  row.project_id,
              sessionId:  row.session_id ?? undefined,
              scope:      "session",
              kind:       "note",
              quality:    "low",
              title:      "Low-signal event",
              body:       JSON.stringify(payload).slice(0, 200),
              sourceEventId: row.id,
            });
          } else {
            const memId = await upsertMemory(db, {
              id:            randomUUID(),
              projectId:     row.project_id,
              sessionId:     row.session_id ?? undefined,
              scope:         "session",
              kind:          compressed.kind,
              quality:       compressed.quality,
              title:         compressed.title,
              body:          compressed.body,
              facts:         compressed.facts,
              concepts:      compressed.concepts,
              filesRead:     compressed.files_read,
              filesModified: compressed.files_modified,
              tags:          compressed.tags,
              sourceEventId: row.id,
            });

            // Embed the compressed body for vec0 recall
            const embedding = await embedText(
              `${compressed.title} ${compressed.body} ${compressed.facts.join(" ")}`
            );
            if (embedding) {
              await upsertEmbedding(db, memId, embedding);
            }

            // Auto-promote high-quality decision/rule/bugfix/discovery memories to project scope
            if (compressed.quality === "high" && AUTO_PROMOTE_KINDS.has(compressed.kind)) {
              try {
                const promotedId = await promoteMemory(db, memId, "project");

                // Copy vec0 embedding to promoted row so semantic search finds it
                const vecRow = await db.all<{ embedding: unknown }>(
                  sql`SELECT embedding FROM memories_vec WHERE memory_id = ${memId}`
                );
                if (vecRow[0]?.embedding) {
                  await db.run(sql`
                    INSERT OR REPLACE INTO memories_vec (memory_id, embedding)
                    VALUES (${promotedId}, ${vecRow[0].embedding})
                  `);
                }
              } catch { /* promotion is best-effort */ }
            }
          }

          // Mark event done
          await db.run(sql`
            UPDATE raw_events
            SET status = 'done', processed_at = ${Math.floor(Date.now() / 1000)},
                memory_id = (
                  SELECT id FROM memories WHERE source_event_id = ${row.id} LIMIT 1
                )
            WHERE id = ${row.id}
          `);

        } catch (err) {
          // Mark failed, increment retries
          await db.run(sql`
            UPDATE raw_events
            SET status = 'failed',
                retries = retries + 1,
                error = ${String(err)},
                status = CASE WHEN retries + 1 >= ${MAX_RETRIES} THEN 'failed' ELSE 'pending' END
            WHERE id = ${row.id}
          `);
        }
      }
    } catch {
      // DB error — don't crash the observer
    } finally {
      if (running) {
        setTimeout(poll, OBSERVER_POLL_MS);
      }
    }
  }

  // Start immediately
  setTimeout(poll, 1000);

  return () => { running = false; };
}
