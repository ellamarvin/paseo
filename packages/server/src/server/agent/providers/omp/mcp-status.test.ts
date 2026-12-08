import { fileURLToPath } from "node:url";
import { mkdir } from "node:fs/promises";
import { describe, expect, test } from "vitest";
import { OmpHarness } from "./test-utils/omp-harness.js";

const fixture = fileURLToPath(new URL("./test-utils/echo-mcp-server.mjs", import.meta.url));
const healthy = { type: "stdio" as const, command: process.execPath, args: [fixture] };

describe("OMP MCP status in runtime info", () => {
  test("a session whose only MCP servers are Paseo's bridged ones never reads as having none", async () => {
    await mkdir("/tmp/paseo-omp-agent-test", { recursive: true });
    const omp = new OmpHarness();
    await omp.start({ mcpServers: { local: healthy } });
    try {
      // This OMP reports nothing of its own: the list is partial, never complete or empty.
      expect(await omp.mcpStatus()).toMatchObject({
        partial: true,
        settled: true,
        servers: [{ name: "local", status: "connected", source: "paseo" }],
      });
    } finally {
      await omp.close();
    }
  });

  test("OMP's own and bridged servers both stay under one name; unsafe names are counted, never shown", async () => {
    await mkdir("/tmp/paseo-omp-agent-test", { recursive: true });
    const omp = new OmpHarness();
    await omp.start({ mcpServers: { local: healthy } });
    try {
      const runtime = omp.runtime();
      runtime.emit({
        type: "mcp_update",
        mcp: {
          sessionId: runtime.state.sessionId,
          revision: 1,
          settled: true,
          servers: [
            { name: "local", status: "idle" },
            { name: "https://user:hunter2@example.test/mcp", status: "connected" },
          ],
        },
      });
      const mcp = omp.publishedMcp().at(-1);
      expect(mcp).toMatchObject({
        partial: false,
        omitted: 1,
        servers: [
          { name: "local", status: "idle", source: "omp" },
          { name: "local", status: "connected", source: "paseo" },
        ],
      });
      expect(JSON.stringify(mcp)).not.toMatch(/hunter2|example/);
    } finally {
      await omp.close();
    }
  });

  test("a status reply that arrives after close, or another session's frame, never restores a report", async () => {
    const omp = new OmpHarness();
    await omp.start();
    const runtime = omp.runtime();
    const snapshot = (sessionId: string) => ({
      sessionId,
      revision: 3,
      settled: true,
      servers: [{ name: "alpha", status: "connected" }],
    });
    runtime.emit({ type: "mcp_update", mcp: snapshot("another-session") });
    runtime.state = { ...runtime.state, mcp: snapshot(runtime.state.sessionId) };
    const pending = omp.mcpStatus(); // its state read is in flight while the session closes
    await omp.close();
    await pending;
    const published = omp.publishedMcp();
    expect(published.at(-1)).toBeUndefined();
    expect(published.some((mcp) => JSON.stringify(mcp ?? null).includes("another-session"))).toBe(false);
  });
});
