import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, onTestFinished, test, vi } from "vitest";

import { createTestLogger } from "../../../../test-utils/test-logger.js";
import { AgentManager, type AgentManagerEvent } from "../../agent-manager.js";
import { OmpAgentClient, type OmpProviderIdleScheduler } from "./agent.js";
import type { OmpModel, OmpThinkingLevel } from "./rpc-types.js";
import { FakeOmp, type FakeOmpSession } from "./test-utils/fake-omp.js";

// What a managed consumer sees of one OMP agent: these tests drive the provider only through AgentManager.

const snapshot = (sessionId: string, server: string) => ({
  sessionId,
  revision: 1,
  settled: true,
  servers: [{ name: server, status: "connected" }],
});

const serverNames = (mcp: { servers?: Array<{ name: string }> } | undefined) =>
  (mcp?.servers ?? []).map((s) => s.name);
const anyFast = (states: Array<{ fast: unknown }>) => states.some((state) => state.fast === true);
const pendingIds = (manager: AgentManager, agentId: string) =>
  manager.getPendingPermissions(agentId).map((p) => p.id);

class ManualIdleScheduler implements OmpProviderIdleScheduler {
  private readonly retries: Array<() => void> = [];
  private waits = 0;
  private readonly waiters: Array<{ count: number; resolve: () => void }> = [];
  waitForRetry(): Promise<void> {
    this.waits += 1;
    for (const waiter of this.waiters.splice(0)) {
      if (this.waits >= waiter.count) waiter.resolve();
      else this.waiters.push(waiter);
    }
    return new Promise((resolve) => this.retries.push(resolve));
  }
  waitForWaits(count: number): Promise<void> {
    if (this.waits >= count) return Promise.resolve();
    return new Promise((resolve) => this.waiters.push({ count, resolve }));
  }
  retry(): void {
    this.retries.shift()?.();
  }
}

async function managed(
  options: {
    scheduler?: OmpProviderIdleScheduler;
    deadlineMs?: number;
    setup?: (session: FakeOmpSession) => void;
  } = {},
) {
  const runtime = new FakeOmp();
  const setup = options.setup;
  if (setup) {
    // The agent's own session: catalog and controls probes run without one.
    const start = runtime.startSession.bind(runtime);
    let pending = true;
    runtime.startSession = async (input) => {
      const session = await start(input);
      if (pending && !input.noSession && !input.extraArgs?.includes("--no-session")) {
        pending = false;
        setup(session);
      }
      return session;
    };
  }
  const logger = createTestLogger();
  const manager = new AgentManager({
    clients: {
      omp: new OmpAgentClient({
        runtime,
        logger,
        runtimeSettings: { command: { mode: "replace", argv: [process.execPath] } },
        providerIdleScheduler: options.scheduler,
        providerIdleDeadlineMs: options.deadlineMs,
      }),
    },
    logger,
  });
  const workdir = mkdtempSync(join(tmpdir(), "omp-managed-runtime-"));
  const agent = await manager.createAgent({ provider: "omp", cwd: workdir }, undefined, {
    workspaceId: undefined,
  });
  onTestFinished(async () => {
    await manager.closeAgent(agent.id).catch(() => undefined);
    rmSync(workdir, { recursive: true, force: true });
  });
  return { runtime, manager, agentId: agent.id, session: runtime.latestSession() };
}

/**
 * The next session resumes a session file that saved `saved` as its thinking level, as OMP does when it applied a level
 * (model-controls appends it) and no explicit `--thinking` outranks it at launch.
 */
function resumesSavedThinking(runtime: FakeOmp, saved: OmpThinkingLevel) {
  runtime.queueSessionSetup((next) => {
    const level =
      (runtime.recordedLaunches.at(-1)?.thinkingOptionId as OmpThinkingLevel | undefined) ?? saved;
    next.state = {
      ...next.state,
      thinkingLevel: level === "auto" ? "medium" : level,
      configuredThinkingLevel: level,
    };
  });
}

/** Holds the first call of `method` on `session` until released; the call then answers with `answer()`. */
function holdFirst<K extends "setFastMode" | "setModel" | "abort" | "getState">(
  session: FakeOmpSession,
  method: K,
  answer: () => Awaited<ReturnType<FakeOmpSession[K]>>,
) {
  const original = (session[method] as (...args: unknown[]) => Promise<unknown>).bind(session);
  const gate = Promise.withResolvers<void>();
  const called = Promise.withResolvers<void>();
  let first = true;
  (session as unknown as Record<string, unknown>)[method] = async (...args: unknown[]) => {
    if (!first) return original(...args);
    first = false;
    called.resolve();
    await gate.promise;
    return answer();
  };
  return { called: called.promise, release: gate.resolve };
}

describe("a managed OMP agent records only what the live runtime settled", () => {
  test("a Fast change the live runtime acknowledged records nothing when that runtime exits during the manager's final read", async () => {
    const { runtime, manager, agentId, session } = await managed();
    session.fastModeResult = { enabled: true, active: true };
    // The provider's own answer comes from the live runtime; the read the manager makes before committing is held.
    const held = holdFirst(session, "getState", () => ({ ...session.state }));
    const applying = manager.setAgentOptions(agentId, { fast_mode: true });
    await held.called;
    expect(session.setFastModeRequests).toEqual([true]);
    session.emit({ type: "process_exit", error: "synthetic exit" });
    held.release();
    await expect(applying).rejects.toThrow(/runtime changed/);
    expect(manager.getAgent(agentId)?.effectiveOptions?.fast_mode).not.toBe(true);
    // OMP kept the refused acknowledgement in its own session state: the replacement resumes with Fast on.
    runtime.queueSessionSetup((next) => {
      next.state = { ...next.state, fastModeEnabled: true, fastModeActive: true };
    });
    await manager.setAgentMode(agentId, "write");
    const replacement = runtime.latestSession();
    expect(replacement).not.toBe(session);
    // Set back to what the session opened with (off, no option ever set) before it published or ran anything.
    expect(replacement.setFastModeRequests).toEqual([false]);
    expect(replacement.prompts).toEqual([]);
    expect(replacement.state.fastModeEnabled).toBe(false);
    expect(manager.getAgent(agentId)?.effectiveOptions?.fast_mode).not.toBe(true);
    // Restoring the accepted (implicit) off is no change: no explicit override is stored where none existed.
    expect(manager.getAgent(agentId)?.config.providerOptions?.fast_mode).toBeUndefined();
  });

  test("a Fast change the daemon recorded is what a replacement runtime restores", async () => {
    const { runtime, manager, agentId, session } = await managed();
    session.fastModeResult = { enabled: true, active: true };
    await manager.setAgentOptions(agentId, { fast_mode: true });
    expect(manager.getAgent(agentId)?.effectiveOptions?.fast_mode).toBe(true);
    session.emit({ type: "process_exit", error: "synthetic exit" });
    await manager.setAgentMode(agentId, "write");
    const replacement = runtime.latestSession();
    expect(replacement).not.toBe(session);
    expect(replacement.setFastModeRequests).toEqual([true]);
  });

  test("a setting that would change nothing is refused while the runtime is known dead, not reported as applied", async () => {
    const { manager, agentId, session } = await managed();
    expect(session.state.fastModeEnabled).toBe(false);
    session.emit({ type: "process_exit", error: "synthetic exit" });
    // Fast off is what the cached state says already: the provider would answer without asking any runtime.
    await expect(manager.setAgentOptions(agentId, { fast_mode: false })).rejects.toThrow(
      /not running/,
    );
    await expect(manager.setAgentModel(agentId, "synthetic/late")).rejects.toThrow(/not running/);
    await expect(manager.setAgentThinkingOption(agentId, "high")).rejects.toThrow(/not running/);
    expect(session.setFastModeRequests).toEqual([]);
    expect(session.setThinkingLevelRequests).toEqual([]);
  });

  test("a thinking level the live runtime acknowledged is refused when that runtime exits during the final read, and the next runtime runs the accepted one, not the level its session saved", async () => {
    const { runtime, manager, agentId, session } = await managed();
    const before = manager.getAgent(agentId)?.runtimeInfo?.thinkingOptionId;
    expect(before).toBe("medium"); // inherited: no option was set at launch
    // MCP status is present, so the exit publishes runtime info: it must not carry the uncommitted level.
    session.emit({ type: "mcp_update", mcp: snapshot(session.state.sessionId, "alpha") });
    await vi.waitFor(() =>
      expect(manager.getAgent(agentId)?.runtimeInfo?.extra?.mcp).toMatchObject({
        servers: [{ name: "alpha" }],
      }),
    );
    const published: unknown[] = [];
    manager.subscribe(
      (event: AgentManagerEvent) => {
        if (event.type === "agent_state" && event.agent.id === agentId)
          published.push(event.agent.runtimeInfo?.thinkingOptionId);
      },
      { replayState: false },
    );
    const held = holdFirst(session, "getState", () => ({ ...session.state }));
    const setting = manager.setAgentThinkingOption(agentId, "high");
    await held.called;
    expect(session.setThinkingLevelRequests).toEqual(["high"]);
    // OMP applied the level and emitted its change before acknowledging: that echo is the request's result, not a change
    // the daemon records before its final read.
    expect(session.state.thinkingLevel).toBe("high");
    expect(manager.getAgent(agentId)?.config.thinkingOptionId).not.toBe("high");
    session.emit({ type: "process_exit", error: "synthetic exit" });
    held.release();
    await expect(setting).rejects.toThrow(/runtime changed/);
    expect(manager.getAgent(agentId)?.config.thinkingOptionId).not.toBe("high");
    expect(published.length).toBeGreaterThan(0); // the exit published runtime info (MCP cleared)
    expect(published).not.toContain("high");
    expect(manager.getAgent(agentId)?.runtimeInfo?.thinkingOptionId).toBe("medium");

    resumesSavedThinking(runtime, "high"); // OMP saved the refused level in the session file before acknowledging
    await manager.setAgentMode(agentId, "write");
    const replacement = runtime.latestSession();
    expect(replacement).not.toBe(session);
    expect(runtime.recordedLaunches.at(-1)?.thinkingOptionId).toBe("medium"); // explicit: it outranks the saved level
    expect(replacement.state.thinkingLevel).toBe("medium");
    expect(manager.getAgent(agentId)?.runtimeInfo?.thinkingOptionId).toBe("medium");
  });

  test("a clamp to the level already running emits nothing, and the final native state is what is recorded, not the request", async () => {
    const { manager, agentId, session } = await managed();
    session.state = { ...session.state, thinkingLevel: "high" }; // the model's ceiling, already running
    session.thinkingLevelResult = (level) => ({
      thinkingLevel: level === "xhigh" ? "high" : level,
    });
    await manager.setAgentThinkingOption(agentId, "xhigh");
    expect(session.setThinkingLevelRequests).toEqual(["xhigh"]);
    expect(manager.getAgent(agentId)?.config.thinkingOptionId).toBe("high");
    expect(manager.getAgent(agentId)?.runtimeInfo?.thinkingOptionId).toBe("high");
  });

  test("after an inherited auto, OMP pinning the level it ran (`/switch` with medium) is recorded and survives a replacement", async () => {
    const { runtime, manager, agentId, session } = await managed({
      setup: (opened) => {
        opened.state = {
          ...opened.state,
          thinkingLevel: "medium",
          configuredThinkingLevel: "auto",
        };
      },
    });
    expect(manager.getAgent(agentId)?.runtimeInfo?.thinkingOptionId).toBe("auto");
    session.emit({ type: "thinking_level_changed", thinkingLevel: "medium" });
    await vi.waitFor(() =>
      expect(manager.getAgent(agentId)?.config.thinkingOptionId).toBe("medium"),
    );
    session.emit({ type: "process_exit", error: "synthetic exit" });
    resumesSavedThinking(runtime, "high");
    await manager.setAgentMode(agentId, "write");
    expect(runtime.recordedLaunches.at(-1)?.thinkingOptionId).toBe("medium");
  });

  test("a change OMP makes after the reply, in the same stdout chunk, is its own: recorded even when the request is then refused", async () => {
    const { runtime, manager, agentId, session } = await managed();
    session.afterThinkingReply = [{ type: "thinking_level_changed", thinkingLevel: "low" }];
    const held = holdFirst(session, "getState", () => ({ ...session.state }));
    const setting = manager.setAgentThinkingOption(agentId, "high");
    await held.called;
    expect(manager.getAgent(agentId)?.config.thinkingOptionId).toBe("low");
    session.emit({ type: "process_exit", error: "synthetic exit" });
    held.release();
    await expect(setting).rejects.toThrow(/runtime changed/);
    resumesSavedThinking(runtime, "xhigh");
    await manager.setAgentMode(agentId, "write");
    expect(runtime.recordedLaunches.at(-1)?.thinkingOptionId).toBe("low");
  });

  test("a change OMP makes after the reply back to the accepted level supersedes the request: read, commit and replacement run it", async () => {
    const { runtime, manager, agentId, session } = await managed();
    expect(manager.getAgent(agentId)?.runtimeInfo?.thinkingOptionId).toBe("medium");
    const setLevel = session.setThinkingLevel.bind(session);
    session.setThinkingLevel = (level, onReply) =>
      setLevel(level, () => {
        onReply?.();
        // Same chunk, after the reply: OMP falls back to medium (a model fallback's clamp).
        session.state = { ...session.state, thinkingLevel: "medium" };
        session.emit({ type: "thinking_level_changed", thinkingLevel: "medium" });
      });
    await manager.setAgentThinkingOption(agentId, "high");
    expect(session.setThinkingLevelRequests).toEqual(["high"]);
    expect(manager.getAgent(agentId)?.config.thinkingOptionId).toBe("medium");
    expect(manager.getAgent(agentId)?.runtimeInfo?.thinkingOptionId).toBe("medium");
    session.emit({ type: "process_exit", error: "synthetic exit" });
    resumesSavedThinking(runtime, "high");
    await manager.setAgentMode(agentId, "write");
    expect(runtime.recordedLaunches.at(-1)?.thinkingOptionId).toBe("medium");
  });

  test("an adaptive selection inherited at launch stays adaptive in the replacement, not frozen at the level it picked", async () => {
    const { runtime, manager, agentId, session } = await managed({
      setup: (opened) => {
        opened.state = {
          ...opened.state,
          thinkingLevel: "medium",
          configuredThinkingLevel: "auto",
        };
      },
    });
    session.emit({ type: "process_exit", error: "synthetic exit" });
    resumesSavedThinking(runtime, "high");
    await manager.setAgentMode(agentId, "write");
    expect(runtime.recordedLaunches.at(-1)?.thinkingOptionId).toBe("auto");
    expect(runtime.latestSession().state.configuredThinkingLevel).toBe("auto");
  });

  test("a thinking level the daemon recorded, as the live runtime clamped it, is what the next runtime runs", async () => {
    const { runtime, manager, agentId, session } = await managed();
    session.thinkingLevelResult = (level) => ({
      thinkingLevel: level === "xhigh" ? "high" : level,
    }); // the model's ceiling
    await manager.setAgentThinkingOption(agentId, "xhigh");
    expect(manager.getAgent(agentId)?.config.thinkingOptionId).toBe("high");
    session.emit({ type: "process_exit", error: "synthetic exit" });
    resumesSavedThinking(runtime, "xhigh");
    await manager.setAgentMode(agentId, "write");
    expect(runtime.recordedLaunches.at(-1)?.thinkingOptionId).toBe("high");
    expect(runtime.latestSession().state.thinkingLevel).toBe("high");
  });

  test("an adaptive selection the daemon recorded stays adaptive in the next runtime", async () => {
    const { runtime, manager, agentId, session } = await managed();
    session.thinkingLevelResult = (level) =>
      level === "auto" ? { thinkingLevel: "medium", configured: "auto" } : { thinkingLevel: level };
    await manager.setAgentThinkingOption(agentId, "auto");
    expect(manager.getAgent(agentId)?.config.thinkingOptionId).toBe("auto");
    session.emit({ type: "process_exit", error: "synthetic exit" });
    resumesSavedThinking(runtime, "high");
    await manager.setAgentMode(agentId, "write");
    expect(runtime.recordedLaunches.at(-1)?.thinkingOptionId).toBe("auto");
    expect(runtime.latestSession().state.configuredThinkingLevel).toBe("auto");
  });

  test("a thinking change OMP makes on its own, outside any request, is recorded and survives a replacement", async () => {
    const { runtime, manager, agentId, session } = await managed();
    session.emit({ type: "thinking_level_changed", thinkingLevel: "low" }); // e.g. `/switch @role`
    await vi.waitFor(() => expect(manager.getAgent(agentId)?.config.thinkingOptionId).toBe("low"));
    session.emit({ type: "process_exit", error: "synthetic exit" });
    resumesSavedThinking(runtime, "xhigh");
    await manager.setAgentMode(agentId, "write");
    expect(runtime.recordedLaunches.at(-1)?.thinkingOptionId).toBe("low");
  });

  test("a Fast change answered after the runtime died rejects and records no option", async () => {
    const { manager, agentId, session } = await managed();
    const held = holdFirst(session, "setFastMode", () => ({ enabled: true, active: true }));
    const applying = manager.setAgentOptions(agentId, { fast_mode: true });
    await held.called;
    session.emit({ type: "process_exit", error: "synthetic exit" });
    held.release();
    await expect(applying).rejects.toThrow(/runtime changed/);
    expect(manager.getAgent(agentId)?.effectiveOptions?.fast_mode).not.toBe(true);
  });

  test("a model answered after the runtime died rejects and leaves the configured model", async () => {
    const { manager, agentId, session } = await managed();
    const before = manager.getAgent(agentId)?.config.model;
    const model = { provider: "synthetic", id: "late", name: "late" } as OmpModel;
    const held = holdFirst(session, "setModel", () => model);
    const setting = manager.setAgentModel(agentId, "synthetic/late");
    await held.called;
    session.emit({ type: "process_exit", error: "synthetic exit" });
    held.release();
    await expect(setting).rejects.toThrow(/runtime changed/);
    expect(manager.getAgent(agentId)?.config.model).toBe(before);
  });

  test("a model whose state read is answered after the runtime died rejects and leaves the configured model", async () => {
    const { manager, agentId, session } = await managed();
    const before = manager.getAgent(agentId)?.config.model;
    session.setModelResult = { provider: "synthetic", id: "late", name: "late" } as OmpModel;
    // The model change itself lands; the state read after it is held while the runtime dies.
    const held = holdFirst(session, "getState", () => ({ ...session.state }));
    const setting = manager.setAgentModel(agentId, "synthetic/late");
    await held.called;
    session.emit({ type: "process_exit", error: "synthetic exit" });
    held.release();
    await expect(setting).rejects.toThrow(/runtime changed/);
    expect(manager.getAgent(agentId)?.config.model).toBe(before);
  });

  test("a replacement runtime's MCP status reaches the managed agent before the options its state changed", async () => {
    const { runtime, manager, agentId, session } = await managed();
    session.emit({ type: "mcp_update", mcp: snapshot(session.state.sessionId, "alpha") });
    await vi.waitFor(() =>
      expect(manager.getAgent(agentId)?.runtimeInfo?.extra?.mcp).toMatchObject({
        servers: [{ name: "alpha" }],
      }),
    );
    const start = runtime.startSession.bind(runtime);
    runtime.startSession = async (input) => {
      const next = await start(input);
      // The new process runs Fast, cannot turn it off when the accepted value is restored, and reports its own MCP servers.
      next.state = {
        ...next.state,
        fastModeEnabled: true,
        fastModeActive: true,
        mcp: snapshot(next.state.sessionId, "beta"),
      };
      next.fastModeResult = { enabled: true, active: true };
      return next;
    };
    const seen: Array<{ fast: unknown; servers: string[] }> = [];
    manager.subscribe(
      (event: AgentManagerEvent) => {
        if (event.type !== "agent_state" || event.agent.id !== agentId) return;
        const mcp = event.agent.runtimeInfo?.extra?.mcp as
          | { servers?: Array<{ name: string }> }
          | undefined;
        seen.push({ fast: event.agent.effectiveOptions?.fast_mode, servers: serverNames(mcp) });
      },
      { replayState: false },
    );
    await manager.setAgentMode(agentId, "write");
    await vi.waitFor(() => expect(anyFast(seen)).toBe(true));
    // Never the new options beside the old runtime's MCP servers.
    expect(
      seen
        .filter((state) => state.fast === true)
        .every((state) => !state.servers.includes("alpha")),
    ).toBe(true);
  });

  test("an idle abort settling after the next turn began leaves that turn's question and the runtime alone", async () => {
    vi.useFakeTimers({ toFake: ["Date"] });
    onTestFinished(() => {
      vi.useRealTimers();
    });
    const scheduler = new ManualIdleScheduler();
    const { manager, agentId, session } = await managed({ scheduler, deadlineMs: 50 });
    const first = manager.runAgent(agentId, "first").catch(() => undefined);
    await vi.waitFor(() => expect(session.prompts).toHaveLength(1));
    session.beginTurn();
    session.streamAssistantText("first done");
    session.state = { ...session.state, isStreaming: true, isCompacting: false };
    session.finishTurn();
    await scheduler.waitForWaits(1);
    // The idle deadline passes: the provider aborts the turn, and that abort is slow and then fails.
    const abort = holdFirst(session, "abort", () => {
      throw new Error("SYNTHETIC abort failure");
    });
    vi.setSystemTime(Date.now() + 60);
    scheduler.retry();
    await abort.called;
    // Meanwhile the user interrupts and the next turn asks a question.
    await manager.cancelAgentRun(agentId);
    await first;
    session.state = { ...session.state, isStreaming: false };
    const second = manager.runAgent(agentId, "second").catch(() => undefined);
    await vi.waitFor(() => expect(session.prompts).toHaveLength(2));
    session.beginTurn();
    session.requestToolApproval({ id: "approval-2", tool: "bash", detail: "echo hi" });
    await vi.waitFor(() => expect(pendingIds(manager, agentId)).toContain("approval-2"));
    abort.release();
    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(manager.getPendingPermissions(agentId).map((p) => p.id)).toContain("approval-2");
    const provider = Reflect.get(manager.getAgent(agentId) as object, "session") as object;
    expect(Reflect.get(provider, "runtimeDead")).toBe(false);
    expect(manager.getAgent(agentId)?.lifecycle).not.toBe("error");
    void second;
  });
});
