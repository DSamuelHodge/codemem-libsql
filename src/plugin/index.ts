/**
 * index.ts  —  codemem-libsql plugin
 *
 * Drop-in for OpenCode, MiMoCode (@mimo-ai/plugin), and codemem's hook surface.
 * Install:
 *   opencode.json → "plugin": ["codemem-libsql"]
 *   OR copy to .opencode/plugins/codemem-libsql.ts
 *
 * Environment variables (all optional):
 *   CODEMEM_DB                path to local libSQL file
 *   TURSO_URL + TURSO_TOKEN   enable Turso remote sync
 *   CODEMEM_EMBED_URL         local embedding endpoint (Ollama etc.)
 *   ANTHROPIC_API_KEY         used by the observer compression step
 *   CODEMEM_COMPRESS_MODEL    model for compression (default claude-haiku-4-5-20251001)
 *   CODEMEM_CHECKPOINT_TURNS  how often to write a checkpoint (default 8)
 *   CODEMEM_MIGRATE_FROM      "codemem" | "opencode-mem" to trigger one-time migration
 *   OPENCODE_MEM_DB           path to opencode-mem DB when CODEMEM_MIGRATE_FROM=opencode-mem
 *   CODEMEM_SQL_LOG           "1" to log all SQL statements
 */

import type { Plugin } from "@opencode-ai/plugin";
import {
  getDb,
  createSession,
  deleteSession,
  getSession,
  deriveProjectId,
  CHECKPOINT_EVERY_N_TURNS,
  type SessionState,
} from "./context.js";
import { enqueueEvent, writeCheckpoint } from "../db/write.js";
import { buildMemoryPack } from "../db/retrieve.js";
import { readLatestCheckpoint } from "../db/write.js";
import { startObserver } from "../observer/observer.js";

// ─────────────────────────────────────────────
// Plugin definition
// ─────────────────────────────────────────────

export const CodememLibsql: Plugin = async ({ client, directory }) => {

  // ── Init ──────────────────────────────────
  const db = await getDb();

  await client.app.log({
    body: { service: "codemem-libsql", level: "info", message: "plugin ready", extra: { directory } },
  });

  // Start background observer — drains raw_events → memories
  const stopObserver = startObserver(db);

  // Clean up observer when the process exits
  process.on("exit",    stopObserver);
  process.on("SIGTERM", stopObserver);

  const projectId = deriveProjectId(directory);

  // ─────────────────────────────────────────────
  // HOOK: event
  // Handles session.created / session.deleted lifecycle
  // ─────────────────────────────────────────────

  async function onEvent({ event }: { event: { type: string; properties?: Record<string, unknown> } }) {
    if (event.type === "session.created") {
      const sessionId = (event.properties?.info as { sessionID?: string })?.sessionID;
      if (sessionId) {
        createSession(sessionId, projectId);
        await client.app.log({
          body: { service: "codemem-libsql", level: "debug", message: "session created", extra: { sessionId } },
        });
      }
    }

    if (event.type === "session.deleted") {
      const sessionId = (event.properties?.info as { sessionID?: string })?.sessionID;
      if (sessionId) {
        // Final checkpoint on session end
        const state = getSession(sessionId);
        if (state) {
          await maybeWriteCheckpoint(db, state, true);
        }
        deleteSession(sessionId);
      }
    }

    if (event.type === "session.idle") {
      // session.idle fires when the agent finishes a turn and is waiting
      // Use this to trigger a periodic checkpoint without waiting for compaction
      const sessionId = (event.properties?.info as { sessionID?: string })?.sessionID;
      if (sessionId) {
        const state = getSession(sessionId);
        if (state) {
          state.turnCount++;
          if (state.turnCount % CHECKPOINT_EVERY_N_TURNS === 0) {
            await maybeWriteCheckpoint(db, state, false);
          }
        }
      }
    }
  }

  // ─────────────────────────────────────────────
  // HOOK: chat.message
  // Captures user prompts; caches last message for system.transform recall
  //
  // Confirmed input shape (from opencode-plugin-builder skill + community):
  //   { sessionID, agent, model, messageID, variant }
  // output: { parts } — we don't mutate output here; we only read input
  // ─────────────────────────────────────────────

  async function onChatMessage(
    input: { sessionID: string; agent: string; model: { providerID: string; modelID: string }; messageID: string; variant: number },
    output: { parts: unknown[] }
  ) {
    const state = getSession(input.sessionID);
    if (!state) return;

    // Extract text from the message parts
    const textParts = (output.parts as Array<{ type: string; text?: string }>)
      .filter(p => p.type === "text" && p.text)
      .map(p => p.text!)
      .join(" ")
      .trim();

    if (!textParts) return;

    // Cache for system.transform (same-turn targeted recall workaround)
    state.lastUserMessage = textParts;

    // Enqueue as raw event — observer will compress and store
    const eventId = await enqueueEvent(db, {
      projectId:  state.projectId,
      sessionId:  state.sessionId,
      eventType:  "user_prompt",
      hookName:   "chat.message",
      payload:    {
        messageId: input.messageID,
        agent:     input.agent,
        model:     input.model,
        text:      textParts,
      },
    });

    state.pendingEvents.push(eventId);
  }

  // ─────────────────────────────────────────────
  // HOOK: tool.execute.after
  // Captures tool outputs — the primary source of session learnings
  //
  // input: { sessionID, messageID, tool, args, output }
  // ─────────────────────────────────────────────

  async function onToolExecuteAfter(input: {
    sessionID: string;
    messageID: string;
    tool:      string;
    args:      Record<string, unknown>;
    output:    unknown;
  }) {
    const state = getSession(input.sessionID);
    if (!state) return;

    // Filter low-signal tools before even enqueueing
    const SKIP_TOOLS = new Set(["bash_status", "list", "glob", "grep"]);
    if (SKIP_TOOLS.has(input.tool)) return;

    const eventId = await enqueueEvent(db, {
      projectId:  state.projectId,
      sessionId:  state.sessionId,
      eventType:  "tool_output",
      hookName:   "tool.execute.after",
      payload:    {
        tool:    input.tool,
        args:    input.args,
        // Truncate large outputs — observer doesn't need raw file contents
        output:  typeof input.output === "string"
          ? input.output.slice(0, 2000)
          : input.output,
      },
    });

    state.pendingEvents.push(eventId);
  }

  // ─────────────────────────────────────────────
  // HOOK: experimental.chat.system.transform
  // Injects memory context into every system prompt
  //
  // input:  { sessionID?, model }
  // output: { system: string[] }  — push to append, don't replace index 0
  //
  // Known issue: input has no user message text yet (issue #17637).
  // Workaround: use state.lastUserMessage cached by chat.message from the
  // previous turn, or fall back to a project-wide pack with no query filter.
  // ─────────────────────────────────────────────

  async function onSystemTransform(
    input:  { sessionID?: string; model: { providerID: string; modelID: string } },
    output: { system: string[] }
  ) {
    const sessionId = input.sessionID;
    const state = sessionId ? getSession(sessionId) : undefined;
    const pId = state?.projectId ?? projectId;

    // 1. Persona block (global, cross-project)
    try {
      const personas = await db.run(
        /* sql */ `SELECT content FROM persona_memory ORDER BY updated_at DESC LIMIT 1`
      );
      const personaContent = (personas as unknown as Array<{ content: string }>)[0]?.content;
      if (personaContent) {
        output.system.push(`<persona_context>\n${personaContent}\n</persona_context>`);
      }
    } catch { /* no persona yet */ }

    // 2. Latest checkpoint ("where you left off")
    if (sessionId) {
      try {
        const cp = await readLatestCheckpoint(db, sessionId);
        if (cp) {
          const cpLines = [
            "## Where you left off",
            cp.goal        ? `**Goal:** ${cp.goal}`              : null,
            cp.last_action ? `**Last action:** ${cp.last_action}` : null,
            cp.next_action ? `**Next step:** ${cp.next_action}`   : null,
            cp.blockers    ? `**Blockers:** ${cp.blockers}`       : null,
          ].filter(Boolean).join("\n");
          output.system.push(`<session_checkpoint>\n${cpLines}\n</session_checkpoint>`);
        }
      } catch { /* no checkpoint yet */ }
    }

    // 3. Memory pack — hybrid search using last user message as query
    const query = state?.lastUserMessage ?? "";
    if (query || pId) {
      try {
        const pack = await buildMemoryPack(db, {
          projectId:       pId,
          query:           query || "project context",
          scopes:          ["project", "global"],
          limit:           12,
          alpha:           0.65,
          recencyBoostDays: 14,
          maxTokens:       2500,
        });
        if (pack) {
          output.system.push(pack);
        }
      } catch { /* no memories yet */ }
    }
  }

  // ─────────────────────────────────────────────
  // HOOK: experimental.session.compacting
  // Fires before the LLM generates a continuation summary
  //
  // input:  { sessionID }
  // output: { context: string[]; prompt?: string }
  //
  // We:
  //  1. Write a transactional checkpoint before compaction (the race-safe version)
  //  2. Push our memory context into output.context so the LLM compactor
  //     knows what to preserve
  //  3. Optionally override output.prompt with our own compaction instruction
  // ─────────────────────────────────────────────

  async function onSessionCompacting(
    input:  { sessionID: string },
    output: { context: string[]; prompt?: string }
  ) {
    const state = getSession(input.sessionID);
    if (!state) return;

    // Write checkpoint transactionally — no file, no race
    const cpId = await maybeWriteCheckpoint(db, state, true);

    // Inject memory pack so the compactor includes relevant context
    const query = state.lastUserMessage ?? "session progress";
    try {
      const pack = await buildMemoryPack(db, {
        projectId:        state.projectId,
        query,
        scopes:           ["session", "project", "global"],
        limit:            15,
        alpha:            0.60,
        recencyBoostDays: 3,   // tighter window during compaction
        maxTokens:        3000,
      });
      if (pack) {
        output.context.push(pack);
      }
    } catch { /* safe to skip */ }

    // Inject the checkpoint into compaction context
    if (cpId) {
      try {
        const cp = await readLatestCheckpoint(db, input.sessionID);
        if (cp) {
          output.context.push(`
<checkpoint_to_preserve>
Goal: ${cp.goal ?? "(unknown)"}
Last action: ${cp.last_action ?? "(unknown)"}
Next step: ${cp.next_action ?? "(unknown)"}
Blockers: ${cp.blockers ?? "none"}
Decisions: ${cp.decisions ? JSON.parse(cp.decisions).join("; ") : "none"}
</checkpoint_to_preserve>`);
        }
      } catch { /* skip */ }
    }

    // Enqueue the compaction event itself so the observer can summarise the session
    await enqueueEvent(db, {
      projectId:  state.projectId,
      sessionId:  state.sessionId,
      eventType:  "compaction",
      hookName:   "experimental.session.compacting",
      payload:    {
        turnCount:     state.turnCount,
        pendingEvents: state.pendingEvents.length,
      },
    });
  }

  // ─────────────────────────────────────────────
  // Checkpoint helper
  // ─────────────────────────────────────────────

  async function maybeWriteCheckpoint(
    db: Awaited<ReturnType<typeof getDb>>,
    state: SessionState,
    force: boolean
  ): Promise<string | null> {
    if (!force && state.turnCount % CHECKPOINT_EVERY_N_TURNS !== 0) return null;

    try {
      const cpId = await writeCheckpoint(db, {
        projectId:  state.projectId,
        sessionId:  state.sessionId,
        status:     "active",
        turnCount:  state.turnCount,
        // goal / next_action / etc. are filled by the LLM via the compaction hook;
        // here we write what we know programmatically
        contextNotes: `${state.pendingEvents.length} events pending compression`,
      });
      state.lastCheckpointId = cpId;
      return cpId;
    } catch (err) {
      await client.app.log({
        body: { service: "codemem-libsql", level: "warn", message: "checkpoint write failed", extra: { err: String(err) } },
      });
      return null;
    }
  }

  // ─────────────────────────────────────────────
  // Custom tool: recall
  // Exposes hybrid search as an explicit /recall <query> tool
  // (mirrors MiMoCode's /recall command, available to the LLM directly)
  // ─────────────────────────────────────────────
  // Note: imported inline to avoid circular dep with retrieve.ts
  const { hybridSearch } = await import("../db/retrieve.js");
  const { tool }          = await import("@opencode-ai/plugin");

  return {
    // ── Lifecycle events ──
    event: onEvent,

    // ── Message hooks ──
    "chat.message":                         onChatMessage,
    "tool.execute.after":                   onToolExecuteAfter,

    // ── System prompt injection ──
    "experimental.chat.system.transform":   onSystemTransform,

    // ── Compaction / checkpoint ──
    "experimental.session.compacting":      onSessionCompacting,

    // ── Custom tools ──
    tool: {
      recall: tool({
        description:
          "Search your persistent memory for relevant past findings, decisions, and context. " +
          "Use this when you need to recall what was learned in previous sessions about a topic, file, or pattern.",
        args: {
          query:   tool.schema.string().describe("What to search for"),
          limit:   tool.schema.number().optional().describe("Max results (default 8)"),
          kind:    tool.schema.string().optional().describe(
            "Filter by memory kind: bugfix, feature, decision, discovery, rule, fact, note"
          ),
        },
        async execute(args, ctx) {
          const hits = await hybridSearch(db, {
            projectId:        projectId,
            query:            args.query,
            limit:            args.limit ?? 8,
            kinds:            args.kind ? [args.kind as MemoryKind] : undefined,
            scopes:           ["session", "project", "global"],
            alpha:            0.65,
            recencyBoostDays: 14,
          });

          if (hits.length === 0) return "No relevant memories found.";

          return hits.map((h, i) =>
            `### [${i + 1}] [${h.kind}] ${h.title}\n` +
            `${h.body}\n` +
            (h.facts?.length ? `**Facts:** ${h.facts.join("; ")}\n` : "") +
            (h.files_modified?.length ? `**Files:** ${h.files_modified.join(", ")}\n` : "") +
            `*(score: ${h.fusedScore.toFixed(3)})*`
          ).join("\n\n---\n\n");
        },
      }),

      remember: tool({
        description:
          "Explicitly save something to persistent memory. " +
          "Use this when you want to ensure a decision, pattern, or finding is remembered for future sessions.",
        args: {
          title:   tool.schema.string().describe("Short title for this memory"),
          body:    tool.schema.string().describe("What to remember"),
          kind:    tool.schema.string().optional().describe(
            "Memory kind: bugfix, feature, decision, discovery, rule, fact, note (default: note)"
          ),
          scope:   tool.schema.string().optional().describe(
            "scope: session (default), project, global"
          ),
        },
        async execute(args, ctx) {
          const { upsertMemory } = await import("../db/write.js");
          const { randomUUID }   = await import("node:crypto");

          const memId = await upsertMemory(db, {
            id:        randomUUID(),
            projectId,
            sessionId: ctx.sessionID,
            scope:     (args.scope as "session" | "project" | "global") ?? "session",
            kind:      (args.kind as MemoryKind) ?? "note",
            quality:   "high",  // explicit saves are always high quality
            title:     args.title,
            body:      args.body,
          });

          return `Memory saved (id: ${memId.slice(0, 8)}…)`;
        },
      }),

      forget: tool({
        description: "Remove a memory by its ID (obtained from recall results).",
        args: {
          id: tool.schema.string().describe("Memory ID to remove"),
        },
        async execute(args) {
          const { softDeleteMemory } = await import("../db/write.js");
          await softDeleteMemory(db, args.id, "user");
          return `Memory ${args.id.slice(0, 8)}… removed.`;
        },
      }),
    },
  };
};

// ─────────────────────────────────────────────
// Re-export for @mimo-ai/plugin compatibility
// MiMoCode renamed the package but the Plugin type is identical
// ─────────────────────────────────────────────
export default CodememLibsql;

// Type import alias so this file compiles under both package names
type MemoryKind =
  | "bugfix" | "feature" | "refactor" | "change"
  | "discovery" | "decision" | "exploration"
  | "fact" | "rule" | "note";
