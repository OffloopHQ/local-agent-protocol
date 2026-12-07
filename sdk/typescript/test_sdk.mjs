import test, { after, before } from "node:test";
import assert from "node:assert/strict";
import { mkdtemp, mkdir, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { spawnSync } from "node:child_process";

import {
  LAPCommandError,
  agent,
  agentsBin,
  fanout,
  handoff,
  parallel,
  phase,
  pipeline,
  searchTranscripts,
  workflowArgs,
} from "./index.ts";

let origEnv;
let tmpDir;
let codexHome;

before(async () => {
  origEnv = { ...process.env };
  tmpDir = await mkdtemp(path.join(tmpdir(), "lap-ts-sdk-test-"));
  const lapHome = path.join(tmpDir, "lap");
  codexHome = path.join(tmpDir, "codex_home");
  const claudeHome = path.join(tmpDir, "claude_home");
  const claudeAppSupport = path.join(tmpDir, "claude_appsupport");
  const geminiHome = path.join(tmpDir, "gemini_home");
  const opencodeHome = path.join(tmpDir, "opencode_home");

  await Promise.all(
    [codexHome, claudeHome, claudeAppSupport, geminiHome, opencodeHome].map((d) =>
      mkdir(d, { recursive: true }),
    ),
  );

  process.env.LAP_HOME = lapHome;
  process.env.CODEX_HOME = codexHome;
  process.env.LAP_CLAUDE_HOME = claudeHome;
  process.env.LAP_CLAUDE_APPSUPPORT = claudeAppSupport;
  process.env.LAP_GEMINI_HOME = geminiHome;
  process.env.LAP_ANTIGRAVITY_HOME = geminiHome;
  process.env.LAP_OPENCODE_DATA_DIR = opencodeHome;
  process.env.LAP_DISABLE_LIVE_CLI_PROBE = "1";
  delete process.env.LAP_WORKFLOW_ARGS;
});

after(async () => {
  for (const key of Object.keys(process.env)) {
    if (!(key in origEnv)) {
      delete process.env[key];
    }
  }
  Object.assign(process.env, origEnv);
  if (tmpDir) {
    await rm(tmpDir, { recursive: true, force: true });
  }
});

test("phase emits structured phase.start and phase.end markers to stderr", () => {
  const chunks = [];
  const origWrite = process.stderr.write.bind(process.stderr);
  process.stderr.write = (chunk) => {
    chunks.push(String(chunk));
    return true;
  };
  try {
    const p = phase("TS Verification");
    assert.equal(p.name, "TS Verification");
    p.end(true);
  } finally {
    process.stderr.write = origWrite;
  }
  const records = chunks
    .join("")
    .trim()
    .split("\n")
    .map((line) => JSON.parse(line));
  assert.deepEqual(records[0], { type: "phase.start", name: "TS Verification" });
  assert.deepEqual(records[1], { type: "phase.end", name: "TS Verification", ok: true });
});

test("workflowArgs parses empty, object, and non-object JSON", () => {
  delete process.env.LAP_WORKFLOW_ARGS;
  assert.deepEqual(workflowArgs(), {});

  process.env.LAP_WORKFLOW_ARGS = JSON.stringify({ repo: "lap", max: 4 });
  assert.deepEqual(workflowArgs(), { repo: "lap", max: 4 });

  process.env.LAP_WORKFLOW_ARGS = JSON.stringify([1, 2, 3]);
  assert.deepEqual(workflowArgs(), { value: [1, 2, 3] });

  delete process.env.LAP_WORKFLOW_ARGS;
});

test("agent supports single-turn await with plain text and schema", async () => {
  const out = await agent("Hello from TS SDK", { driver: "mock", cwd: tmpDir });
  assert.equal(typeof out, "string");
  assert.match(out, /Hello from TS SDK/);

  const structured = await agent('Return payload [json:{"ok":true,"items":["a"]}]', {
    driver: "mock",
    cwd: tmpDir,
    schema: {
      type: "object",
      required: ["ok", "items"],
      properties: {
        ok: { type: "boolean" },
        items: { type: "array" },
      },
    },
  });
  assert.deepEqual(structured, { ok: true, items: ["a"] });
});

test("agent multi-turn preserves sessionUri across turns", async () => {
  const reviewer = agent("You are a TS reviewer.", { driver: "mock", cwd: tmpDir });
  const first = await reviewer("Check index.ts");
  assert.match(String(first), /You are a TS reviewer\./);
  assert.match(String(first), /Check index\.ts/);
  assert.ok(reviewer.sessionUri && reviewer.sessionUri.startsWith("lap://mock/"));
  assert.ok(reviewer.lastReceipt && "autoSubscribed" in reviewer.lastReceipt);
  const firstUri = reviewer.sessionUri;

  const second = await reviewer("Summarize findings");
  assert.match(String(second), /Summarize findings/);
  assert.equal(reviewer.sessionUri, firstUri);
});

test("agent exposes auto-subscribe receipt and supports explicit opt-out", async () => {
  const coordUri = "lap://antigravity/ts-sdk-coord-1";
  const optedOut = agent("TS opt-out task", {
    driver: "mock",
    cwd: tmpDir,
    autoSubscribe: false,
    notifySessionUri: coordUri,
  });
  const out = await optedOut;
  assert.match(String(out), /TS opt-out task/);
  assert.equal(optedOut.autoSubscribed, false);
  assert.equal(optedOut.lastReceipt?.autoSubscribeOptedOut, true);
  assert.equal(optedOut.lastReceipt?.subscriptionStatus, "opted_out");

  // Continuing a background-hosted session via TS SDK auto-subscribes and exposes subscriptionId.
  const spawnProc = spawnSync(
    agentsBin(),
    ["spawn", "--driver", "mock", "--bg", "--cwd", tmpDir, "--auto-subscribe=false", "--json"],
    { env: process.env, encoding: "utf8" },
  );
  assert.equal(spawnProc.status, 0, `spawn bg failed: ${spawnProc.stderr}`);
  const bgUri = JSON.parse(spawnProc.stdout).sessionUri;
  try {
    const handle = agent(undefined, {
      driver: "mock",
      cwd: tmpDir,
      sessionUri: bgUri,
      notifySessionUri: coordUri,
    });
    const res = await handle("Continue hosted session via TS SDK");
    assert.match(String(res), /Continue hosted session via TS SDK/);
    assert.equal(handle.autoSubscribed, true);
    assert.ok(typeof handle.subscriptionId === "string" && handle.subscriptionId.startsWith("sub-"));
    assert.equal(handle.lastReceipt?.eventFilter, "final,blocker");
    assert.equal(handle.lastReceipt?.taskBound, true);
    assert.equal(handle.lastReceipt?.continuous, false);

    // Explicit opt-in events & continuous forwarding
    const optInHandle = agent(undefined, {
      driver: "mock",
      cwd: tmpDir,
      sessionUri: bgUri,
      notifySessionUri: coordUri,
      events: ["final", "blocker", "milestone"],
      continuous: true,
    });
    const res2 = await optInHandle("Continue hosted session with opt-in milestone");
    assert.match(String(res2), /Continue hosted session with opt-in milestone/);
    assert.equal(optInHandle.lastReceipt?.eventFilter, "final,blocker,milestone");
    assert.equal(optInHandle.lastReceipt?.continuous, true);
  } finally {
    spawnSync(agentsBin(), ["stop", bgUri, "--json"], { env: process.env, encoding: "utf8" });
  }
});

test("parallel preserves order, bounds concurrency, and respects failFast", async () => {
  let active = 0;
  let peak = 0;

  const res = await parallel(
    [1, 2, 3, 4],
    async (item) => {
      active += 1;
      peak = Math.max(peak, active);
      await new Promise((r) => setTimeout(r, (5 - item) * 20));
      active -= 1;
      return item * 10;
    },
    { maxConcurrency: 2, failFast: true },
  );
  assert.deepEqual(res, [10, 20, 30, 40]);
  assert.ok(peak <= 2, `expected peak concurrency <= 2, got ${peak}`);

  await assert.rejects(
    () =>
      parallel(
        [1, 2, 3],
        async (item) => {
          if (item === 2) {
            throw new Error("ts boom");
          }
          return item;
        },
        { maxConcurrency: 3, failFast: true },
      ),
    /ts boom/,
  );

  const partial = await parallel(
    [1, 2, 3],
    async (item) => {
      if (item === 2) {
        throw new Error("ts partial boom");
      }
      return item;
    },
    { maxConcurrency: 3, failFast: false },
  );
  assert.equal(partial[0], 1);
  assert.equal(partial[1].index, 1);
  assert.match(partial[1].error, /ts partial boom/);
  assert.equal(partial[2], 3);
});

test("pipeline runs items sequentially in order", async () => {
  const trace = [];
  const res = await pipeline(["x", "y", "z"], async (item) => {
    trace.push(`start:${item}`);
    await new Promise((r) => setTimeout(r, 10));
    trace.push(`end:${item}`);
    return item.toUpperCase();
  });
  assert.deepEqual(res, ["X", "Y", "Z"]);
  assert.deepEqual(trace, ["start:x", "end:x", "start:y", "end:y", "start:z", "end:z"]);
});

test("fanout runs over inline objects and CSV files", async () => {
  const inlineRes = await fanout(
    [{ file: "a.ts" }, { file: "b.ts" }],
    "Review {file}",
    { driver: "mock", maxConcurrency: 2 },
  );
  assert.equal(inlineRes.length, 2);
  assert.match(String(inlineRes[0]), /Review a\.ts/);
  assert.match(String(inlineRes[1]), /Review b\.ts/);

  const csvPath = path.join(tmpDir, "targets.csv");
  await writeFile(csvPath, "id,target\n1,src/one.ts\n2,src/two.ts\n", "utf8");
  const csvRes = await fanout(csvPath, "Audit #{id} {target}", {
    driver: "mock",
    maxConcurrency: 2,
  });
  assert.equal(csvRes.length, 2);
  assert.match(String(csvRes[0]), /Audit #1 src\/one\.ts/);
  assert.match(String(csvRes[1]), /Audit #2 src\/two\.ts/);
});

test("searchTranscripts and handoff work against seeded session", async () => {
  const threadId = "thr_ts_sdk_01";
  const uri = `lap://codex/${threadId}`;
  const sessDir = path.join(codexHome, "sessions", "2026", "12", "05");
  await mkdir(sessDir, { recursive: true });
  const lines = [
    JSON.stringify({
      type: "session_meta",
      timestamp: "2026-12-05T13:00:00Z",
      payload: { id: threadId, cwd: tmpDir },
    }),
    JSON.stringify({
      type: "response_item",
      timestamp: "2026-12-05T13:00:05Z",
      payload: {
        role: "assistant",
        content: [{ type: "output_text", text: "Verified ts_sdk_canary_token in sdk/typescript." }],
      },
    }),
  ];
  await writeFile(path.join(sessDir, `rollout-${threadId}.jsonl`), `${lines.join("\n")}\n`, "utf8");

  const syncProc = spawnSync(agentsBin(), ["sync", "--full", "--json"], {
    env: process.env,
    encoding: "utf8",
  });
  assert.equal(syncProc.status, 0, `agents sync failed: ${syncProc.stderr}`);

  const hits = await searchTranscripts("ts_sdk_canary_token", 10);
  assert.ok(hits.length >= 1, "expected at least one search hit");
  assert.ok(hits.some((h) => h.sessionUri === uri), `expected hit for ${uri}`);

  const pkt = await handoff(uri, "claude-code", 1500);
  assert.equal(pkt.sourceUri, uri);
  assert.equal(pkt.targetDriver, "claude-code");
});

test("LAPCommandError is thrown with exit code on CLI failure", async () => {
  await assert.rejects(
    () => handoff("lap://codex/nonexistent_ts_session_9999", "codex"),
    (err) => {
      assert.ok(err instanceof LAPCommandError);
      assert.notEqual(err.code, 0);
      assert.ok(Array.isArray(err.command) && err.command.length >= 2);
      return true;
    },
  );
});
