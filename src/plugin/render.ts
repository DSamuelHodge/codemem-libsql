/**
 * render.ts
 *
 * Generates MEMORY.md and checkpoint.md from canonical DB rows.
 *
 * These files are OUTPUT only — they are never the source of truth.
 * Edits to them by humans are re-imported via `codemem memory import`.
 *
 * Called:
 *   - After any project-scope memory upsert
 *   - On session end (final checkpoint render)
 *   - On demand via the CLI: codemem render
 */

import { and, eq, inArray, sql } from "drizzle-orm";
import { writeFile, mkdir } from "node:fs/promises";
import { dirname, join } from "node:path";
import { homedir } from "node:os";
import type { Db } from "../context.js";
import { memories, checkpoints } from "../db/schema.js";

// ─────────────────────────────────────────────
// MEMORY.md
// ─────────────────────────────────────────────

export async function renderMemoryMd(db: Db, projectId: string): Promise<string> {
  const rows = await db
    .select()
    .from(memories)
    .where(
      and(
        eq(memories.project_id, projectId),
        eq(memories.active, true),
        inArray(memories.scope, ["project", "global"])
      )
    )
    .orderBy(sql`${memories.scope} DESC, ${memories.created_at} DESC`); // global first

  if (rows.length === 0) {
    return `# Memory\n\n*No project-level memories yet.*\n`;
  }

  const byScope: Record<string, typeof rows> = { global: [], project: [] };
  for (const r of rows) {
    (byScope[r.scope] ??= []).push(r);
  }

  const sections: string[] = ["# Memory\n"];

  for (const [scope, entries] of Object.entries(byScope)) {
    if (!entries.length) continue;
    sections.push(`## ${scope === "global" ? "Global (cross-project)" : "Project"}\n`);

    const byKind: Record<string, typeof rows> = {};
    for (const e of entries) {
      (byKind[e.kind] ??= []).push(e);
    }

    for (const [kind, kindEntries] of Object.entries(byKind)) {
      sections.push(`### ${kind}\n`);
      for (const e of kindEntries) {
        sections.push(renderEntry(e));
      }
    }
  }

  return sections.join("\n");
}

function renderEntry(row: {
  id: string;
  title: string;
  body: string;
  facts: string | null;
  concepts: string | null;
  files_modified: string | null;
  tags: string | null;
  created_at: unknown;
}): string {
  const lines = [`#### ${row.title}`, "", row.body];

  const facts = row.facts ? tryParseJson<string[]>(row.facts) : null;
  if (facts?.length) {
    lines.push("", "**Facts:**");
    facts.forEach(f => lines.push(`- ${f}`));
  }

  const concepts = row.concepts ? tryParseJson<string[]>(row.concepts) : null;
  if (concepts?.length) {
    lines.push("", `**Concepts:** ${concepts.join(", ")}`);
  }

  const filesModified = row.files_modified
    ? tryParseJson<string[]>(row.files_modified)
    : null;
  if (filesModified?.length) {
    lines.push("", `**Files modified:** ${filesModified.join(", ")}`);
  }

  // Hidden metadata comment — allows re-import to be idempotent
  lines.push("", `<!-- id:${row.id} -->`);

  return lines.join("\n") + "\n";
}

// ─────────────────────────────────────────────
// checkpoint.md
// ─────────────────────────────────────────────

export async function renderCheckpointMd(db: Db, sessionId: string): Promise<string> {
  const rows = await db
    .select()
    .from(checkpoints)
    .where(eq(checkpoints.session_id, sessionId))
    .orderBy(sql`${checkpoints.created_at} DESC`)
    .limit(1);

  const cp = rows[0];
  if (!cp) return `# Checkpoint\n\n*No checkpoint yet for session ${sessionId}.*\n`;

  const files    = cp.files_changed   ? tryParseJson<string[]>(cp.files_changed)   : [];
  const decisions= cp.decisions       ? tryParseJson<string[]>(cp.decisions)       : [];
  const openQs   = cp.open_questions  ? tryParseJson<string[]>(cp.open_questions)  : [];

  return [
    `# Checkpoint`,
    ``,
    `**Session:** ${cp.session_id}`,
    `**Status:** ${cp.status ?? "active"}`,
    `**Turn:** ${cp.turn_count ?? 0}`,
    ``,
    `## Goal`,
    cp.goal ?? "(not set)",
    ``,
    `## Last action`,
    cp.last_action ?? "(not recorded)",
    ``,
    `## Next step`,
    cp.next_action ?? "(not set)",
    ``,
    ...(cp.blockers ? [`## Blockers`, cp.blockers, ``] : []),
    ...(files.length    ? [`## Files changed`, ...files.map(f => `- ${f}`),   ``] : []),
    ...(decisions.length? [`## Decisions`,     ...decisions.map(d => `- ${d}`), ``] : []),
    ...(openQs.length   ? [`## Open questions`,...openQs.map(q => `- ${q}`),  ``] : []),
    ...(cp.context_notes? [`## Notes`, cp.context_notes, ``] : []),
    `<!-- checkpoint-id:${cp.id} -->`,
  ].join("\n");
}

// ─────────────────────────────────────────────
// Write helpers
// ─────────────────────────────────────────────

export async function writeMemoryMd(
  db: Db,
  projectId: string,
  outputDir: string
): Promise<void> {
  const content = await renderMemoryMd(db, projectId);
  const path = join(outputDir, "MEMORY.md");
  await mkdir(dirname(path), { recursive: true });
  await writeFile(path, content, "utf-8");
}

export async function writeCheckpointMd(
  db: Db,
  sessionId: string,
  outputDir: string
): Promise<void> {
  const content = await renderCheckpointMd(db, sessionId);
  const path = join(outputDir, "checkpoint.md");
  await mkdir(dirname(path), { recursive: true });
  await writeFile(path, content, "utf-8");
}

// ─────────────────────────────────────────────
// Utilities
// ─────────────────────────────────────────────

function tryParseJson<T>(raw: string): T | null {
  try { return JSON.parse(raw) as T; }
  catch { return null; }
}
