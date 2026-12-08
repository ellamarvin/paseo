import { createHash } from "node:crypto";
import type { Logger } from "pino";
import type { McpServerConfig } from "../../agent-sdk-types.js";
import { connectMcpServer, type McpClientConnection } from "../../mcp-client-connection.js";
import type { PaseoToolResult } from "../../tools/types.js";
import { type OmpRpcHostToolDefinition, SAFE_MCP_SERVER_NAME } from "./rpc-types.js";

interface BridgedTool {
  connection: McpClientConnection;
  server: string;
  tool: string;
}

export interface OmpBridgedToolIdentity {
  server: string;
  tool: string;
}

export class OmpMcpBridge {
  readonly definitions: OmpRpcHostToolDefinition[] = [];
  private readonly tools = new Map<string, BridgedTool>();
  private readonly connections: McpClientConnection[] = [];
  /** Every configured server, in config order, with its connection (null: it never connected). */
  private readonly servers: Array<{ name: string; connection: McpClientConnection | null }> = [];
  private readonly changeListeners = new Set<() => void>();
  private closed = false;

  /**
   * Each bridged server and where it stands, from its own MCP client: connected while the client's
   * transport is open, disconnected once it closed or never opened. Never a connect or probe.
   */
  status(): Array<{ name: string; status: "connected" | "disconnected" }> {
    return this.servers.map(({ name, connection }) => ({
      name,
      status: !this.closed && connection?.isOpen() ? "connected" : "disconnected",
    }));
  }

  /** Called when a bridged server's connection is lost or recovers on its own. */
  onStatusChange(listener: () => void): () => void {
    this.changeListeners.add(listener);
    return () => this.changeListeners.delete(listener);
  }

  static async connect(input: {
    servers: Record<string, McpServerConfig> | undefined;
    cwd: string;
    logger: Logger;
    env: NodeJS.ProcessEnv;
    /** Start each stdio server as `[...wrap, command, ...args]`. */
    wrap?: readonly [string, ...string[]];
  }): Promise<OmpMcpBridge> {
    const { servers, cwd, logger, env, wrap } = input;
    const bridge = new OmpMcpBridge();
    const connections = await Promise.all(
      Object.entries(servers ?? {}).map(async ([serverName, config]) => {
        try {
          const connection = await connectMcpServer({
            config,
            cwd,
            env,
            wrap,
            clientName: "paseo-omp-mcp",
          });
          return { serverName, connection };
        } catch (error) {
          // Never the configured name unless it is a plain label, nor the error's text (a URL, header or command can be in it).
          logger.warn(
            {
              server: SAFE_MCP_SERVER_NAME.test(serverName) ? serverName : "(unnamed)",
              transport: config.type,
              failure: connectFailure(error),
            },
            "OMP MCP server unavailable",
          );
          return null;
        }
      }),
    );
    for (const [index, serverName] of Object.keys(servers ?? {}).entries()) {
      const connection = connections[index];
      bridge.servers.push({ name: serverName, connection: connection?.connection ?? null });
      if (!connection) continue;
      connection.connection.onStateChange(() => {
        for (const listener of bridge.changeListeners) listener();
      });
      bridge.connections.push(connection.connection);
      for (const tool of connection.connection.tools) {
        const name = bridgeName(serverName, tool.name);
        bridge.tools.set(name, {
          connection: connection.connection,
          server: serverName,
          tool: tool.name,
        });
        bridge.definitions.push({
          name,
          label: `${serverName} / ${tool.name}`,
          description: tool.description || `${tool.name} from ${serverName}`,
          loadMode: "essential",
          parameters: tool.inputSchema,
        });
      }
    }
    return bridge;
  }

  tool(name: string): OmpBridgedToolIdentity | undefined {
    const entry = this.tools.get(name);
    return entry ? { server: entry.server, tool: entry.tool } : undefined;
  }

  toolIdentities(): Map<string, OmpBridgedToolIdentity> {
    return new Map(
      [...this.tools].map(([name, entry]) => [name, { server: entry.server, tool: entry.tool }]),
    );
  }

  async execute(
    name: string,
    args: Record<string, unknown>,
    signal: AbortSignal,
  ): Promise<PaseoToolResult> {
    const entry = this.tools.get(name);
    if (!entry || this.closed) throw new Error(`MCP tool ${name} is unavailable`);
    return entry.connection.callTool(entry.tool, args, signal);
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    await Promise.all(this.connections.map((connection) => connection.close()));
    this.connections.length = 0;
  }
}

function bridgeName(server: string, tool: string): string {
  const key = `${server}\0${tool}`;
  const hash = createHash("sha256").update(key).digest("hex").slice(0, 12);
  const clean = (name: string, length: number) =>
    name.replace(/[^A-Za-z0-9_-]/g, "_").slice(0, length);
  // 64 characters also fits the stricter model tool-name limits OMP can reach.
  return `mcp_${clean(server, 20)}__${clean(tool, 25)}_${hash}`;
}

/**
 * Why a bridged server did not connect, as a fixed category: never the error's text, which can quote a URL,
 * header or command line from the server's configuration.
 */
export function connectFailure(error: unknown): "timeout" | "spawn" | "http" | "protocol" {
  const code = error && typeof error === "object" && "code" in error ? error.code : undefined;
  if (typeof code === "string" && /^E[A-Z]+$/.test(code)) return "spawn";
  if (typeof code === "number") return "http";
  if (error instanceof Error && error.message.startsWith("MCP server did not connect within"))
    return "timeout";
  return "protocol";
}
