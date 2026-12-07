import { spawn } from "node:child_process";
import { readFile } from "node:fs/promises";

export interface GateSpec {
  command: string;
  maxRetries?: number;
  timeoutSec?: number;
}

export interface AgentOptions {
  schema?: Record<string, unknown>;
  driver?: string;
  role?: string;
  workspace?: string;
  model?: string;
  gate?: GateSpec | string;
  cwd?: string;
  sessionUri?: string;
  autoSubscribe?: boolean;
  notifySessionUri?: string;
  events?: string[];
  continuous?: boolean;
}

export interface ParallelOptions {
  maxConcurrency?: number;
  failFast?: boolean;
}

export interface FanoutOptions {
  driver?: string;
  schema?: Record<string, unknown>;
  maxConcurrency?: number;
  failFast?: boolean;
  workspace?: string;
  gate?: GateSpec | string;
}

export interface TurnOptions {
  schema?: Record<string, unknown>;
  gate?: GateSpec | string;
  autoSubscribe?: boolean;
  notifySessionUri?: string;
  events?: string[];
  continuous?: boolean;
}

export interface AgentHandle extends PromiseLike<unknown> {
  (prompt: string, options?: TurnOptions): Promise<unknown>;
  sessionUri?: string;
  subscriptionId?: string;
  autoSubscribed?: boolean;
  lastReceipt?: Record<string, unknown>;
}

export class LAPCommandError extends Error {
  readonly command: string[];
  readonly code: number;
  readonly stderr: string;
  readonly stdout: string;

  constructor(command: string[], code: number, stderr: string, stdout = "") {
    const detail = stderr.trim() || stdout.trim() || `exit code ${code}`;
    super(`LAP CLI failed (${command.join(" ")}): ${detail}`);
    this.name = "LAPCommandError";
    this.command = command;
    this.code = code;
    this.stderr = stderr;
    this.stdout = stdout;
  }
}

export function agentsBin(): string {
  return process.env.LAP_AGENTS_BIN || "agents";
}

export function workflowArgs(): Record<string, unknown> {
  const raw = (process.env.LAP_WORKFLOW_ARGS || "").trim();
  if (!raw) {
    return {};
  }
  const parsed: unknown = JSON.parse(raw);
  if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
    return parsed as Record<string, unknown>;
  }
  return { value: parsed };
}

function runCLI(args: string[], cwd?: string): Promise<unknown> {
  const bin = agentsBin();
  return new Promise((resolve, reject) => {
    const child = spawn(bin, args, {
      cwd,
      stdio: ["ignore", "pipe", "pipe"],
    });
    let stdout = "";
    let stderr = "";

    child.stdout.setEncoding("utf8");
    child.stderr.setEncoding("utf8");
    child.stdout.on("data", (chunk: string) => {
      stdout += chunk;
    });
    child.stderr.on("data", (chunk: string) => {
      stderr += chunk;
    });
    child.on("error", (err) => reject(err));
    child.on("close", (code) => {
      const trimmedOut = stdout.trim();
      const trimmedErr = stderr.trim();
      if (code !== 0) {
        reject(new LAPCommandError([bin, ...args], code ?? 1, trimmedErr, trimmedOut));
        return;
      }
      if (!trimmedOut) {
        resolve({});
        return;
      }
      try {
        resolve(JSON.parse(trimmedOut));
      } catch {
        resolve({ output: trimmedOut });
      }
    });
  });
}

export function phase(name: string): { name: string; end: (ok?: boolean) => void } {
  process.stderr.write(`${JSON.stringify({ type: "phase.start", name })}\n`);
  return {
    name,
    end(ok = true) {
      process.stderr.write(`${JSON.stringify({ type: "phase.end", name, ok })}\n`);
    },
  };
}

export function agent(prompt?: string, options: AgentOptions = {}): AgentHandle {
  const driver = options.driver ?? "codex";
  const workspace = options.workspace ?? "shared";
  let sessionUri: string | undefined = options.sessionUri;
  let turns = 0;

  const executeTurn = async (turnPrompt: string, turnOpts: TurnOptions = {}): Promise<unknown> => {
    const combinedPrompt =
      turns === 0 && prompt && turnPrompt !== prompt ? `${prompt}\n\n${turnPrompt}` : turnPrompt;

    const effectiveSchema = turnOpts.schema ?? options.schema;
    const effectiveGate = turnOpts.gate ?? options.gate;
    const effectiveAutoSubscribe = turnOpts.autoSubscribe ?? options.autoSubscribe ?? true;
    const effectiveNotifyUri = turnOpts.notifySessionUri ?? options.notifySessionUri;
    const effectiveEvents = turnOpts.events ?? options.events;
    const effectiveContinuous = turnOpts.continuous ?? options.continuous;

    const cliArgs: string[] = ["run", "--json", "--driver", driver];
    if (sessionUri) {
      cliArgs.push("--session", sessionUri);
    } else {
      if (workspace) {
        cliArgs.push("--workspace", workspace);
      }
      if (options.role) {
        cliArgs.push("--role", options.role);
      }
      if (options.model) {
        cliArgs.push("--model", options.model);
      }
    }
    if (!effectiveAutoSubscribe) {
      cliArgs.push("--auto-subscribe=false");
    }
    if (effectiveContinuous) {
      cliArgs.push("--continuous");
    }
    if (effectiveEvents && effectiveEvents.length > 0) {
      cliArgs.push("--events", effectiveEvents.join(","));
    }
    if (effectiveNotifyUri) {
      cliArgs.push("--notify", effectiveNotifyUri);
    }
    if (effectiveSchema) {
      cliArgs.push("--output-schema", JSON.stringify(effectiveSchema));
    }
    if (effectiveGate) {
      const gatePayload =
        typeof effectiveGate === "string"
          ? JSON.stringify({ command: effectiveGate })
          : JSON.stringify(effectiveGate);
      cliArgs.push("--gate", gatePayload);
    }
    cliArgs.push(combinedPrompt);

    const resp = await runCLI(cliArgs, options.cwd);
    turns += 1;

    if (resp && typeof resp === "object" && !Array.isArray(resp)) {
      const record = resp as Record<string, unknown>;
      handle.lastReceipt = record;
      const uri = record.sessionUri ?? record.session_uri;
      if (typeof uri === "string" && uri) {
        sessionUri = uri;
        handle.sessionUri = uri;
      }
      const subId = record.subscriptionId ?? record.activeSubscriptionId;
      if (typeof subId === "string" && subId) {
        handle.subscriptionId = subId;
      }
      if ("autoSubscribed" in record) {
        handle.autoSubscribed = Boolean(record.autoSubscribed);
      }
      if (record.structuredOutput !== undefined && record.structuredOutput !== null) {
        return record.structuredOutput;
      }
      if ("output" in record) {
        return record.output;
      }
    }
    return resp;
  };

  const handle = ((turnPrompt: string, turnOpts?: TurnOptions) =>
    executeTurn(turnPrompt, turnOpts)) as AgentHandle;

  handle.then = <TResult1 = unknown, TResult2 = never>(
    onfulfilled?: ((value: unknown) => TResult1 | PromiseLike<TResult1>) | null,
    onrejected?: ((reason: unknown) => TResult2 | PromiseLike<TResult2>) | null,
  ): Promise<TResult1 | TResult2> => {
    if (!prompt) {
      return Promise.reject(
        new Error("Cannot await an agent without an initial prompt; call it with a prompt instead."),
      ).then(onfulfilled, onrejected);
    }
    return executeTurn(prompt).then(onfulfilled, onrejected);
  };

  return handle;
}

export async function parallel<T, R>(
  items: readonly T[],
  fn: (item: T, index: number) => Promise<R>,
  options: ParallelOptions = {},
): Promise<Array<R | { error: string; index: number }>> {
  const maxConcurrency = Math.max(1, options.maxConcurrency ?? 6);
  const failFast = options.failFast ?? true;

  if (items.length === 0) {
    return [];
  }

  const results: Array<R | { error: string; index: number }> = new Array(items.length);
  let nextIndex = 0;
  let aborted = false;
  let firstError: unknown;

  const worker = async (): Promise<void> => {
    while (!aborted) {
      const idx = nextIndex;
      if (idx >= items.length) {
        return;
      }
      nextIndex += 1;
      try {
        results[idx] = await fn(items[idx], idx);
      } catch (err) {
        if (failFast) {
          aborted = true;
          if (firstError === undefined) {
            firstError = err;
          }
          return;
        }
        results[idx] = {
          error: err instanceof Error ? err.message : String(err),
          index: idx,
        };
      }
    }
  };

  const poolSize = Math.min(maxConcurrency, items.length);
  await Promise.all(Array.from({ length: poolSize }, () => worker()));

  if (failFast && firstError !== undefined) {
    throw firstError;
  }
  return results;
}

export async function pipeline<T, R>(
  items: readonly T[],
  fn: (item: T, index: number) => Promise<R>,
): Promise<R[]> {
  const out: R[] = [];
  for (let i = 0; i < items.length; i += 1) {
    out.push(await fn(items[i], i));
  }
  return out;
}

function parseCSV(content: string): Array<Record<string, string>> {
  const lines = content
    .split(/\r?\n/)
    .map((line) => line.trim())
    .filter((line) => line.length > 0);
  if (lines.length === 0) {
    return [];
  }
  const parseLine = (line: string): string[] => {
    const cells: string[] = [];
    let current = "";
    let inQuotes = false;
    for (let i = 0; i < line.length; i += 1) {
      const ch = line[i];
      if (ch === '"') {
        if (inQuotes && line[i + 1] === '"') {
          current += '"';
          i += 1;
        } else {
          inQuotes = !inQuotes;
        }
      } else if (ch === "," && !inQuotes) {
        cells.push(current.trim());
        current = "";
      } else {
        current += ch;
      }
    }
    cells.push(current.trim());
    return cells;
  };

  const headers = parseLine(lines[0]);
  return lines.slice(1).map((line) => {
    const row = parseLine(line);
    const obj: Record<string, string> = {};
    headers.forEach((h, i) => {
      obj[h] = row[i] ?? "";
    });
    return obj;
  });
}

function renderTemplate(template: string, item: Record<string, unknown>): string {
  let rendered = template;
  for (const [key, value] of Object.entries(item)) {
    rendered = rendered.split(`{${key}}`).join(String(value ?? ""));
  }
  return rendered;
}

export async function fanout(
  itemsOrCsv: Array<Record<string, unknown>> | string,
  promptTemplate: string,
  options: FanoutOptions = {},
): Promise<unknown[]> {
  const items: Array<Record<string, unknown>> =
    typeof itemsOrCsv === "string"
      ? parseCSV(await readFile(itemsOrCsv, "utf8"))
      : itemsOrCsv;

  return parallel(
    items,
    async (item) => {
      const prompt = renderTemplate(promptTemplate, item);
      return await agent(prompt, {
        driver: options.driver ?? "codex",
        schema: options.schema,
        workspace: options.workspace ?? "shared",
        gate: options.gate,
      });
    },
    {
      maxConcurrency: options.maxConcurrency ?? 6,
      failFast: options.failFast ?? false,
    },
  );
}

export async function searchTranscripts(
  query: string,
  limit = 20,
): Promise<Array<Record<string, unknown>>> {
  const resp = await runCLI(["search", query, "--limit", String(limit), "--json"]);
  if (resp && typeof resp === "object" && !Array.isArray(resp)) {
    const hits = (resp as Record<string, unknown>).hits;
    if (Array.isArray(hits)) {
      return hits as Array<Record<string, unknown>>;
    }
  }
  return Array.isArray(resp) ? (resp as Array<Record<string, unknown>>) : [];
}

export async function handoff(
  sessionUri: string,
  targetDriver = "",
  budget = 4000,
): Promise<Record<string, unknown>> {
  const args = ["handoff", sessionUri, "--budget", String(budget), "--json"];
  if (targetDriver) {
    args.push("--driver", targetDriver);
  }
  const resp = await runCLI(args);
  if (resp && typeof resp === "object" && !Array.isArray(resp)) {
    return resp as Record<string, unknown>;
  }
  return { packet: resp };
}
