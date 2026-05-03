import { describe, it, before, after } from "node:test";
import assert from "node:assert/strict";
import {
  mkdtempSync,
  writeFileSync,
  readFileSync,
  mkdirSync,
  rmSync,
} from "node:fs";
import { join } from "node:path";
import { tmpdir } from "node:os";

import {
  getLeafId,
  getEntryCount,
  getNewEntries,
  findLastAssistantMessage,
  appendBranchSummary,
  appendUserTextMessage,
  copySessionFile,
  mergeNewEntries,
  writeSanitizedForkSession,
} from "../pi-extension/subagents/session.ts";

import {
  shellEscape,
  isCmuxAvailable,
  isCompatMode,
  isNonVisualMode,
  getMuxBackend,
  createSurface,
  sendCommand,
  readScreen,
  closeSurface,
} from "../pi-extension/subagents/cmux.ts";
import {
  modelMatchesHintFamily,
  normalizeModelHint,
  resolveHintedModel,
} from "../pi-extension/subagents/model-hints.ts";
import { buildSubagentToolArg } from "../pi-extension/subagents/tool-selection.ts";
import {
  runMapReduce,
  type OrchestratorRunningSubagent,
  type OrchestratorSubagentResult,
} from "../pi-extension/subagents/orchestrate.ts";

// --- Helpers ---

function createTestDir(): string {
  return mkdtempSync(join(tmpdir(), "subagents-test-"));
}

function createSessionFile(dir: string, entries: object[]): string {
  const file = join(dir, "test-session.jsonl");
  const content = entries.map((e) => JSON.stringify(e)).join("\n") + "\n";
  writeFileSync(file, content);
  return file;
}

const SESSION_HEADER = { type: "session", id: "sess-001", version: 3 };
const MODEL_CHANGE = { type: "model_change", id: "mc-001", parentId: null };
const USER_MSG = {
  type: "message",
  id: "user-001",
  parentId: "mc-001",
  message: {
    role: "user",
    content: [{ type: "text", text: "Hello, plan something" }],
  },
};
const ASSISTANT_MSG = {
  type: "message",
  id: "asst-001",
  parentId: "user-001",
  message: {
    role: "assistant",
    content: [{ type: "text", text: "Here is my plan..." }],
  },
};
const ASSISTANT_MSG_2 = {
  type: "message",
  id: "asst-002",
  parentId: "asst-001",
  message: {
    role: "assistant",
    content: [
      { type: "thinking", thinking: "Let me think..." },
      { type: "text", text: "Updated plan with details." },
    ],
  },
};
const TOOL_RESULT = {
  type: "message",
  id: "tool-001",
  parentId: "asst-001",
  message: {
    role: "toolResult",
    toolCallId: "tc-001",
    toolName: "bash",
    content: [{ type: "text", text: "output here" }],
  },
};
const ASSISTANT_TOOL_ONLY = {
  type: "message",
  id: "asst-tool-001",
  parentId: "user-001",
  message: {
    role: "assistant",
    content: [
      {
        type: "thinking",
        thinking: "Let me think...",
        thinkingSignature: "abc123",
      },
      {
        type: "toolCall",
        id: "toolu_1",
        name: "active_subagents",
        arguments: { screenLines: 50 },
      },
    ],
  },
};
const NOISY_TOOL_RESULT = {
  type: "message",
  id: "tool-noisy-001",
  parentId: "asst-tool-001",
  message: {
    role: "toolResult",
    toolCallId: "tc-002",
    toolName: "active_subagents",
    content: [{ type: "text", text: "very noisy active subagent payload" }],
    details: { agents: [{ screen: "raw terminal dump" }] },
  },
};
const FINAL_META_USER = {
  type: "message",
  id: "user-meta-001",
  parentId: "asst-002",
  message: {
    role: "user",
    content: [{ type: "text", text: "Spawn a subagent for this task" }],
  },
};

// --- Tests ---

describe("session.ts", () => {
  let dir: string;

  before(() => {
    dir = createTestDir();
  });

  after(() => {
    rmSync(dir, { recursive: true, force: true });
  });

  describe("getLeafId", () => {
    it("returns last entry id", () => {
      const file = createSessionFile(dir, [
        SESSION_HEADER,
        MODEL_CHANGE,
        USER_MSG,
        ASSISTANT_MSG,
      ]);
      assert.equal(getLeafId(file), "asst-001");
    });

    it("returns null for empty file", () => {
      const file = join(dir, "empty.jsonl");
      writeFileSync(file, "");
      assert.equal(getLeafId(file), null);
    });
  });

  describe("getEntryCount", () => {
    it("counts non-empty lines", () => {
      const file = createSessionFile(dir, [
        SESSION_HEADER,
        MODEL_CHANGE,
        USER_MSG,
      ]);
      assert.equal(getEntryCount(file), 3);
    });

    it("returns 0 for empty file", () => {
      const file = join(dir, "empty2.jsonl");
      writeFileSync(file, "\n\n");
      assert.equal(getEntryCount(file), 0);
    });
  });

  describe("getNewEntries", () => {
    it("returns entries after a given line", () => {
      const file = createSessionFile(dir, [
        SESSION_HEADER,
        MODEL_CHANGE,
        USER_MSG,
        ASSISTANT_MSG,
      ]);
      const entries = getNewEntries(file, 2);
      assert.equal(entries.length, 2);
      assert.equal(entries[0].id, "user-001");
      assert.equal(entries[1].id, "asst-001");
    });

    it("returns empty array when no new entries", () => {
      const file = createSessionFile(dir, [SESSION_HEADER, MODEL_CHANGE]);
      const entries = getNewEntries(file, 2);
      assert.equal(entries.length, 0);
    });
  });

  describe("findLastAssistantMessage", () => {
    it("finds last assistant text", () => {
      const entries = [USER_MSG, ASSISTANT_MSG, ASSISTANT_MSG_2] as any[];
      const text = findLastAssistantMessage(entries);
      assert.equal(text, "Updated plan with details.");
    });

    it("skips thinking blocks, gets text only", () => {
      const entries = [ASSISTANT_MSG_2] as any[];
      const text = findLastAssistantMessage(entries);
      assert.equal(text, "Updated plan with details.");
    });

    it("skips tool results", () => {
      const entries = [ASSISTANT_MSG, TOOL_RESULT] as any[];
      const text = findLastAssistantMessage(entries);
      assert.equal(text, "Here is my plan...");
    });

    it("returns null when no assistant messages", () => {
      const entries = [USER_MSG] as any[];
      assert.equal(findLastAssistantMessage(entries), null);
    });

    it("returns null for empty array", () => {
      assert.equal(findLastAssistantMessage([]), null);
    });
  });

  describe("appendBranchSummary", () => {
    it("appends valid branch_summary entry", () => {
      const file = createSessionFile(dir, [
        SESSION_HEADER,
        USER_MSG,
        ASSISTANT_MSG,
      ]);
      const id = appendBranchSummary(
        file,
        "user-001",
        "asst-001",
        "The plan was created.",
      );

      assert.ok(id, "should return an id");
      assert.equal(typeof id, "string");

      // Read back and verify
      const lines = readFileSync(file, "utf8").trim().split("\n");
      assert.equal(lines.length, 4); // 3 original + 1 summary

      const summary = JSON.parse(lines[3]);
      assert.equal(summary.type, "branch_summary");
      assert.equal(summary.id, id);
      assert.equal(summary.parentId, "user-001");
      assert.equal(summary.fromId, "asst-001");
      assert.equal(summary.summary, "The plan was created.");
      assert.ok(summary.timestamp);
    });

    it("uses branchPointId as fromId fallback", () => {
      const file = createSessionFile(dir, [SESSION_HEADER]);
      appendBranchSummary(file, "branch-pt", null, "summary");

      const lines = readFileSync(file, "utf8").trim().split("\n");
      const summary = JSON.parse(lines[1]);
      assert.equal(summary.fromId, "branch-pt");
    });
  });

  describe("appendUserTextMessage", () => {
    it("appends a plain user text turn to the current leaf", () => {
      const file = createSessionFile(dir, [
        SESSION_HEADER,
        MODEL_CHANGE,
        USER_MSG,
        ASSISTANT_MSG,
      ]);
      const id = appendUserTextMessage(file, "fork task here");
      const entries = readFileSync(file, "utf8")
        .trim()
        .split("\n")
        .map((line) => JSON.parse(line));
      const appended = entries.at(-1);
      assert.equal(appended.id, id);
      assert.equal(appended.parentId, "asst-001");
      assert.equal(appended.message.role, "user");
      assert.deepEqual(appended.message.content, [
        { type: "text", text: "fork task here" },
      ]);
    });
  });

  describe("copySessionFile", () => {
    it("creates a copy with different path", () => {
      const file = createSessionFile(dir, [SESSION_HEADER, USER_MSG]);
      const copyDir = join(dir, "copies");
      mkdirSync(copyDir, { recursive: true });
      const copy = copySessionFile(file, copyDir);

      assert.notEqual(copy, file);
      assert.ok(copy.endsWith(".jsonl"));
      assert.equal(readFileSync(copy, "utf8"), readFileSync(file, "utf8"));
    });
  });

  describe("mergeNewEntries", () => {
    it("appends new entries from source to target", () => {
      // Source starts with same base (2 entries), then has 1 new entry
      const sourceFile = join(dir, "merge-source.jsonl");
      const targetFile = join(dir, "merge-target.jsonl");
      writeFileSync(
        sourceFile,
        [SESSION_HEADER, USER_MSG, ASSISTANT_MSG]
          .map((e) => JSON.stringify(e))
          .join("\n") + "\n",
      );
      writeFileSync(
        targetFile,
        [SESSION_HEADER, USER_MSG].map((e) => JSON.stringify(e)).join("\n") +
          "\n",
      );

      // Merge entries after line 2 (the shared base)
      const merged = mergeNewEntries(sourceFile, targetFile, 2);
      assert.equal(merged.length, 1);
      assert.equal(merged[0].id, "asst-001");

      // Target should now have 3 entries
      const targetLines = readFileSync(targetFile, "utf8").trim().split("\n");
      assert.equal(targetLines.length, 3);
    });
  });

  describe("writeSanitizedForkSession", () => {
    it("drops the triggering user message and strips noisy assistant/tool payloads", () => {
      const file = createSessionFile(dir, [
        SESSION_HEADER,
        USER_MSG,
        ASSISTANT_TOOL_ONLY,
        NOISY_TOOL_RESULT,
        ASSISTANT_MSG_2,
        FINAL_META_USER,
      ]);
      const out = join(dir, "fork-sanitized.jsonl");

      writeSanitizedForkSession(file, out);

      const entries = readFileSync(out, "utf8")
        .trim()
        .split("\n")
        .map((line) => JSON.parse(line));
      assert.equal(entries.length, 5);
      assert.equal(entries.at(-1)?.id, "asst-002");

      const assistantTool = entries[2];
      assert.deepEqual(assistantTool.message.content, [
        {
          type: "toolCall",
          id: "toolu_1",
          name: "active_subagents",
          arguments: {},
        },
      ]);

      const noisyTool = entries[3];
      assert.equal(noisyTool.message.toolName, "active_subagents");
      assert.equal(
        noisyTool.message.content[0].text,
        "[active_subagents output omitted]",
      );
      assert.equal(noisyTool.message.details, undefined);

      const assistantText = entries[4];
      assert.deepEqual(assistantText.message.content, [
        { type: "text", text: "Updated plan with details." },
      ]);
    });

    it("keeps regular tool output but truncates and removes extra metadata", () => {
      const longOutput = Array.from({ length: 40 }, (_, i) => `line ${i}`).join(
        "\n",
      );
      const file = createSessionFile(dir, [
        SESSION_HEADER,
        USER_MSG,
        {
          type: "message",
          id: "tool-long-001",
          parentId: "user-001",
          message: {
            role: "toolResult",
            toolCallId: "tc-long",
            toolName: "bash",
            content: [{ type: "text", text: longOutput }],
            details: { raw: true },
            timestamp: 123,
          },
        },
        FINAL_META_USER,
      ]);
      const out = join(dir, "fork-sanitized-long.jsonl");

      writeSanitizedForkSession(file, out);

      const entries = readFileSync(out, "utf8")
        .trim()
        .split("\n")
        .map((line) => JSON.parse(line));
      const tool = entries[2];
      assert.equal(tool.message.toolName, "bash");
      assert.equal(tool.message.details, undefined);
      assert.equal(tool.message.toolCallId, "tc-long");
      assert.equal(tool.message.timestamp, 123);
      assert.match(tool.message.content[0].text, /^line 0/);
      assert.ok(!tool.message.content[0].text.includes("line 39"));
    });
  });
});

describe("model-hints.ts", () => {
  describe("normalizeModelHint", () => {
    it("normalizes frontend aliases", () => {
      assert.equal(normalizeModelHint("frontend"), "frontend");
      assert.equal(normalizeModelHint("UI"), "frontend");
      assert.equal(normalizeModelHint("design"), "frontend");
      assert.equal(normalizeModelHint("mobile"), "frontend");
    });

    it("normalizes non-frontend aliases", () => {
      assert.equal(normalizeModelHint("non-frontend"), "non-frontend");
      assert.equal(normalizeModelHint("backend"), "non-frontend");
      assert.equal(normalizeModelHint("coding"), "non-frontend");
      assert.equal(normalizeModelHint("api"), "non-frontend");
    });

    it("normalizes fast aliases", () => {
      assert.equal(normalizeModelHint("fast"), "fast");
      assert.equal(normalizeModelHint("quick"), "fast");
      assert.equal(normalizeModelHint("mini"), "fast");
    });

    it("normalizes reasoning aliases", () => {
      assert.equal(normalizeModelHint("reasoning"), "reasoning");
      assert.equal(normalizeModelHint("deep"), "reasoning");
      assert.equal(normalizeModelHint("smart"), "reasoning");
    });

    it("returns undefined for unknown hints", () => {
      assert.equal(normalizeModelHint("banana"), undefined);
    });
  });

  describe("modelMatchesHintFamily", () => {
    it("matches anthropic models for frontend work", () => {
      assert.equal(
        modelMatchesHintFamily("anthropic/claude-sonnet-4-7", "frontend"),
        true,
      );
      assert.equal(
        modelMatchesHintFamily("openai-codex/gpt-5.4", "frontend"),
        false,
      );
    });

    it("matches codex/gpt models for non-frontend work", () => {
      assert.equal(
        modelMatchesHintFamily("openai-codex/gpt-5.4", "non-frontend"),
        true,
      );
      assert.equal(
        modelMatchesHintFamily("anthropic/claude-opus-4-7", "non-frontend"),
        false,
      );
    });

    it("matches small models for fast work", () => {
      assert.equal(
        modelMatchesHintFamily("openai-codex/gpt-5.4-mini", "fast"),
        true,
      );
      assert.equal(
        modelMatchesHintFamily("anthropic/claude-sonnet-4-7", "fast"),
        false,
      );
    });

    it("matches strongest models for reasoning work", () => {
      assert.equal(
        modelMatchesHintFamily("openai-codex/gpt-5.5", "reasoning"),
        true,
      );
      assert.equal(
        modelMatchesHintFamily("anthropic/claude-haiku-4-5", "reasoning"),
        false,
      );
    });
  });

  describe("resolveHintedModel", () => {
    it("keeps explicit model overrides", () => {
      const resolved = resolveHintedModel({
        explicitModel: "anthropic/claude-opus-4-7",
        modelHint: "non-frontend",
        agentDefaults: { model: "openai-codex/gpt-5.4" },
      });
      assert.deepEqual(resolved, {
        model: "anthropic/claude-opus-4-7",
        modelHint: "non-frontend",
      });
    });

    it("uses hint-specific agent overrides first", () => {
      const resolved = resolveHintedModel({
        modelHint: "frontend",
        agentDefaults: {
          model: "openai-codex/gpt-5.4",
          frontendModel: "anthropic/claude-opus-4-7",
        },
      });
      assert.deepEqual(resolved, {
        model: "anthropic/claude-opus-4-7",
        modelHint: "frontend",
      });
    });

    it("reuses agent default when it already matches the hinted family", () => {
      const resolved = resolveHintedModel({
        modelHint: "non-frontend",
        agentDefaults: { model: "openai-codex/gpt-5.3-codex" },
      });
      assert.deepEqual(resolved, {
        model: "openai-codex/gpt-5.3-codex",
        modelHint: "non-frontend",
      });
    });

    it("falls back to package defaults when the agent default is the wrong family", () => {
      const resolved = resolveHintedModel({
        modelHint: "non-frontend",
        agentDefaults: { model: "anthropic/claude-opus-4-7" },
      });
      assert.deepEqual(resolved, {
        model: "openai-codex/gpt-5.5",
        modelHint: "non-frontend",
      });
    });

    it("falls back to package defaults for fast and reasoning hints", () => {
      assert.deepEqual(resolveHintedModel({ modelHint: "fast" }), {
        model: "openai-codex/gpt-5.4-mini",
        modelHint: "fast",
      });
      assert.deepEqual(resolveHintedModel({ modelHint: "smart" }), {
        model: "openai-codex/gpt-5.5",
        modelHint: "reasoning",
      });
    });
  });
});

describe("cmux.ts", () => {
  describe("shellEscape", () => {
    it("wraps in single quotes", () => {
      assert.equal(shellEscape("hello"), "'hello'");
    });

    it("escapes single quotes", () => {
      assert.equal(shellEscape("it's"), "'it'\\''s'");
    });

    it("handles empty string", () => {
      assert.equal(shellEscape(""), "''");
    });

    it("handles special characters", () => {
      const input = 'echo "hello $world" && rm -rf /';
      const escaped = shellEscape(input);
      assert.ok(escaped.startsWith("'"));
      assert.ok(escaped.endsWith("'"));
      // Inside single quotes, everything is literal
      assert.ok(escaped.includes("$world"));
    });
  });

  describe("isCmuxAvailable", () => {
    it("returns boolean based on CMUX_SOCKET_PATH", () => {
      // Can't easily mock env in node:test, just verify it returns a boolean
      const result = isCmuxAvailable();
      assert.equal(typeof result, "boolean");
    });
  });

  describe("compat backend", () => {
    it("getMuxBackend never returns null", () => {
      const backend = getMuxBackend();
      assert.ok(backend !== null, "getMuxBackend() should never return null");
      assert.ok(
        ["supaterm", "cmux", "zellij", "screen", "compat"].includes(backend),
        `Unknown backend: ${backend}`,
      );
    });

    it("isCompatMode and isNonVisualMode return booleans", () => {
      assert.equal(typeof isCompatMode(), "boolean");
      assert.equal(typeof isNonVisualMode(), "boolean");
    });

    it("createSurface returns compat id when in raw compat mode", () => {
      if (!isCompatMode()) return; // skip when screen or a real mux is available
      const surface = createSurface("test-compat");
      assert.ok(
        surface.startsWith("compat:"),
        `Expected compat:N, got ${surface}`,
      );
    });

    it("compat lifecycle: create → sendCommand → readScreen → close", async () => {
      if (!isCompatMode()) return;
      const surface = createSurface("echo-test");
      assert.ok(surface.startsWith("compat:"));

      sendCommand(surface, 'echo "HELLO_FROM_COMPAT"');
      await new Promise<void>((r) => setTimeout(r, 500));

      const output = readScreen(surface, 10);
      assert.ok(
        output.includes("HELLO_FROM_COMPAT"),
        `Expected output to contain HELLO_FROM_COMPAT, got: ${output}`,
      );

      closeSurface(surface);
    });

    it("compat sentinel detection works", async () => {
      if (!isCompatMode()) return;
      const surface = createSurface("sentinel-test");

      sendCommand(surface, 'echo "working..."; echo "__SUBAGENT_DONE_0__"');
      await new Promise<void>((r) => setTimeout(r, 500));

      const output = readScreen(surface, 10);
      assert.ok(
        output.includes("__SUBAGENT_DONE_0__"),
        `Expected sentinel in output, got: ${output}`,
      );

      closeSurface(surface);
    });
  });

  describe("screen backend", () => {
    it("createSurface returns screen id when screen is the backend", () => {
      const backend = getMuxBackend();
      if (backend !== "screen") return;
      const surface = createSurface("test-screen");
      assert.ok(
        surface.startsWith("screen:"),
        `Expected screen:..., got ${surface}`,
      );
      closeSurface(surface); // clean up
    });

    it("screen lifecycle: create → sendCommand → readScreen → close", async () => {
      const backend = getMuxBackend();
      if (backend !== "screen") return;

      const surface = createSurface("screen-echo-test");
      assert.ok(surface.startsWith("screen:"));

      sendCommand(
        surface,
        'echo "HELLO_FROM_SCREEN"; echo "__SUBAGENT_DONE_0__"',
      );

      // Screen needs time to start the session and run the command
      await new Promise<void>((r) => setTimeout(r, 2000));

      const output = readScreen(surface, 20);
      assert.ok(
        output.includes("HELLO_FROM_SCREEN"),
        `Expected output to contain HELLO_FROM_SCREEN, got: ${output}`,
      );
      assert.ok(
        output.includes("__SUBAGENT_DONE_0__"),
        `Expected sentinel in output, got: ${output}`,
      );

      closeSurface(surface);
    });
  });
});

describe("tool-selection.ts", () => {
  it("preserves required lifecycle tools when explicit child tools are set", () => {
    assert.equal(
      buildSubagentToolArg("read, bash"),
      "read,bash,write_artifact,read_artifact,subagent_done",
    );
  });

  it("dedupes tools and ignores unknown entries", () => {
    assert.equal(
      buildSubagentToolArg("read, read, unknown, bash"),
      "read,bash,write_artifact,read_artifact,subagent_done",
    );
  });

  it("does not force a --tools override when none was requested", () => {
    assert.equal(buildSubagentToolArg(undefined), undefined);
  });
});

describe("orchestrate.ts", () => {
  type FakeRunning = OrchestratorRunningSubagent & { name: string };

  function fakeOk(track: { name: string; prompt: string }): OrchestratorSubagentResult {
    return {
      name: track.name,
      task: track.prompt,
      summary: `ok ${track.name}`,
      exitCode: 0,
      elapsed: 1,
    };
  }

  it("returns one result per track, in track order", async () => {
    const tracks = [
      { name: "a", prompt: "do a" },
      { name: "b", prompt: "do b" },
      { name: "c", prompt: "do c" },
    ];
    const results = await runMapReduce<FakeRunning>(tracks, undefined, {
      async launch(track) {
        return { name: track.name } as FakeRunning;
      },
      async watch(running) {
        return fakeOk({ name: running.name, prompt: `do ${running.name}` });
      },
    });
    assert.equal(results.length, 3);
    assert.deepEqual(results.map((r) => r.name), ["a", "b", "c"]);
    assert.equal(results.every((r) => r.exitCode === 0), true);
  });

  it("synthesizes a per-track failure when launch throws, and keeps siblings running", async () => {
    const tracks = [
      { name: "a", prompt: "do a" },
      { name: "b-broken", prompt: "do b" },
      { name: "c", prompt: "do c" },
    ];
    const watched: string[] = [];
    const progress: Array<{ done: number; total: number }> = [];

    const results = await runMapReduce<FakeRunning>(tracks, undefined, {
      async launch(track) {
        if (track.name === "b-broken") throw new Error("transient mux failure");
        return { name: track.name } as FakeRunning;
      },
      async watch(running) {
        watched.push(running.name);
        return fakeOk({ name: running.name, prompt: `do ${running.name}` });
      },
      onProgress: ({ done, total }) => progress.push({ done, total }),
    });

    assert.equal(results.length, 3);
    assert.deepEqual(results.map((r) => r.name), ["a", "b-broken", "c"]);
    assert.equal(results[0].exitCode, 0);
    assert.equal(results[1].exitCode, 1);
    assert.match(results[1].summary, /transient mux failure/);
    assert.equal(results[1].error, "transient mux failure");
    assert.equal(results[2].exitCode, 0);

    // Siblings of the failed launch were still watched.
    assert.deepEqual(watched.sort(), ["a", "c"]);

    // Progress fired for every track, terminal value is total/total.
    assert.equal(progress.length, 3);
    assert.deepEqual(progress.at(-1), { done: 3, total: 3 });
  });

  it("never throws even when every launch fails", async () => {
    const tracks = [
      { name: "x", prompt: "x" },
      { name: "y", prompt: "y" },
    ];
    const results = await runMapReduce<FakeRunning>(tracks, undefined, {
      async launch() {
        throw new Error("backend down");
      },
      async watch() {
        throw new Error("should never be called");
      },
    });
    assert.equal(results.length, 2);
    assert.equal(results.every((r) => r.exitCode === 1), true);
    assert.equal(results.every((r) => /backend down/.test(r.summary)), true);
  });

  it("surfaces watcher errors as exit code 1 instead of throwing", async () => {
    const tracks = [{ name: "a", prompt: "a" }];
    const results = await runMapReduce<FakeRunning>(tracks, undefined, {
      async launch(track) {
        return { name: track.name } as FakeRunning;
      },
      async watch() {
        throw new Error("pollForExit blew up");
      },
    });
    assert.equal(results.length, 1);
    assert.equal(results[0].exitCode, 1);
    assert.match(results[0].summary, /Watcher error: pollForExit blew up/);
  });

  it("propagates parent abort to per-track abort controllers", async () => {
    const tracks = [
      { name: "a", prompt: "a" },
      { name: "b", prompt: "b" },
    ];
    const parent = new AbortController();
    const seenAborts: string[] = [];

    const promise = runMapReduce<FakeRunning>(tracks, parent.signal, {
      async launch(track) {
        return { name: track.name } as FakeRunning;
      },
      async watch(running, signal) {
        return new Promise<OrchestratorSubagentResult>((resolve) => {
          signal.addEventListener("abort", () => {
            seenAborts.push(running.name);
            resolve({
              name: running.name,
              task: running.name,
              summary: "cancelled",
              exitCode: 1,
              elapsed: 0,
              error: "cancelled",
            });
          });
        });
      },
    });

    // Give launch loop a tick to run, then abort the parent.
    await new Promise<void>((resolve) => setTimeout(resolve, 5));
    parent.abort();
    const results = await promise;

    assert.equal(results.length, 2);
    assert.deepEqual(seenAborts.sort(), ["a", "b"]);
    assert.equal(results.every((r) => r.exitCode === 1), true);
  });
});

// ============================================================================
// worktree.ts
// ============================================================================

import { execFileSync } from "node:child_process";
import { existsSync as fsExistsSync } from "node:fs";
import {
  safeSegment,
  resolveRepoRoot,
  prepareWorktree,
  summarizeWorktree,
  applyCleanup,
  formatWorktreeLine,
  pruneEmptyParents,
} from "../pi-extension/subagents/worktree.ts";

function gitInit(dir: string): void {
  execFileSync("git", ["init", "-q", "-b", "main"], { cwd: dir });
  execFileSync("git", ["config", "user.email", "test@test"], { cwd: dir });
  execFileSync("git", ["config", "user.name", "test"], { cwd: dir });
  execFileSync("git", ["config", "commit.gpgsign", "false"], { cwd: dir });
  writeFileSync(join(dir, "README.md"), "base\n");
  execFileSync("git", ["add", "."], { cwd: dir });
  execFileSync("git", ["commit", "-q", "-m", "base"], { cwd: dir });
}

function gitInWorktree(args: string[], cwd: string): string {
  return execFileSync("git", args, { cwd, encoding: "utf8" }).trim();
}

describe("worktree.ts", () => {
  describe("safeSegment", () => {
    it("normalizes case and punctuation", () => {
      assert.equal(safeSegment("Refactor Auth!"), "refactor-auth");
      assert.equal(safeSegment("__weird__"), "weird");
      assert.equal(safeSegment(""), "track");
      assert.equal(safeSegment("a".repeat(100)).length, 40);
    });
  });

  describe("resolveRepoRoot", () => {
    it("returns toplevel for a git dir, null otherwise", () => {
      const dir = createTestDir();
      try {
        assert.equal(resolveRepoRoot(dir), null);
        gitInit(dir);
        const root = resolveRepoRoot(dir);
        assert.ok(root && root.endsWith(dir.split("/").pop()!));
      } finally {
        rmSync(dir, { recursive: true, force: true });
      }
    });
  });

  describe("prepareWorktree", () => {
    it("creates a fresh worktree on a new branch off HEAD", () => {
      const dir = createTestDir();
      try {
        gitInit(dir);
        const wt = prepareWorktree({
          parentCwd: dir,
          sessionShortId: "deadbeef",
          trackName: "Try Refactor",
        });
        assert.ok(fsExistsSync(wt.path));
        assert.match(wt.branch, /^pi\/flue\/deadbeef\/try-refactor$/);
        assert.equal(gitInWorktree(["rev-parse", "--abbrev-ref", "HEAD"], wt.path), wt.branch);
        assert.equal(
          gitInWorktree(["rev-parse", "HEAD"], wt.path),
          gitInWorktree(["rev-parse", "HEAD"], dir),
        );
      } finally {
        rmSync(dir, { recursive: true, force: true });
      }
    });

    it("appends a suffix when the preferred path is taken", () => {
      const dir = createTestDir();
      try {
        gitInit(dir);
        const wt1 = prepareWorktree({ parentCwd: dir, sessionShortId: "abc", trackName: "scout" });
        const wt2 = prepareWorktree({ parentCwd: dir, sessionShortId: "abc", trackName: "scout" });
        assert.notEqual(wt1.path, wt2.path);
        assert.notEqual(wt1.branch, wt2.branch);
      } finally {
        rmSync(dir, { recursive: true, force: true });
      }
    });

    it("rejects when parent cwd is not a git repo", () => {
      const dir = createTestDir();
      try {
        assert.throws(
          () => prepareWorktree({ parentCwd: dir, sessionShortId: "x", trackName: "y" }),
          /not inside a git working tree/,
        );
      } finally {
        rmSync(dir, { recursive: true, force: true });
      }
    });

    it("rejects when the target branch already exists", () => {
      const dir = createTestDir();
      try {
        gitInit(dir);
        execFileSync("git", ["branch", "pi/flue/sess/dup"], { cwd: dir });
        assert.throws(
          () => prepareWorktree({
            parentCwd: dir,
            sessionShortId: "sess",
            trackName: "dup",
          }),
          /already exists/,
        );
      } finally {
        rmSync(dir, { recursive: true, force: true });
      }
    });
  });

  describe("summarizeWorktree + applyCleanup", () => {
    it("reports zero changes for an untouched worktree and auto-removes it", () => {
      const dir = createTestDir();
      try {
        gitInit(dir);
        const wt = prepareWorktree({ parentCwd: dir, sessionShortId: "s", trackName: "scout" });
        const summary = summarizeWorktree(wt);
        assert.ok(summary);
        assert.equal(summary!.filesChanged, 0);
        assert.equal(summary!.commits.length, 0);

        const cleanup = applyCleanup(wt, summary, 0);
        assert.equal(cleanup.removed, true);
        assert.equal(cleanup.branchKept, false);
        assert.equal(fsExistsSync(wt.path), false);
        // Branch should also be gone.
        const branches = execFileSync("git", ["branch", "--list", wt.branch], { cwd: dir, encoding: "utf8" });
        assert.equal(branches.trim(), "");
      } finally {
        rmSync(dir, { recursive: true, force: true });
      }
    });

    it("reports diff stats and keeps branch when the worktree has commits", () => {
      const dir = createTestDir();
      try {
        gitInit(dir);
        const wt = prepareWorktree({ parentCwd: dir, sessionShortId: "s", trackName: "worker" });
        writeFileSync(join(wt.path, "new.txt"), "hello\nworld\n");
        execFileSync("git", ["add", "."], { cwd: wt.path });
        execFileSync("git", ["commit", "-q", "-m", "add new"], { cwd: wt.path });

        const summary = summarizeWorktree(wt);
        assert.ok(summary);
        assert.equal(summary!.filesChanged, 1);
        assert.equal(summary!.insertions, 2);
        assert.equal(summary!.commits.length, 1);
        assert.equal(summary!.commits[0].subject, "add new");

        // auto policy: commits exist → keep
        const cleanup = applyCleanup(wt, summary, 0);
        assert.equal(cleanup.removed, false);
        assert.equal(cleanup.branchKept, true);
        assert.ok(fsExistsSync(wt.path));

        const line = formatWorktreeLine(wt, summary, cleanup);
        assert.match(line, /1 file changed \(\+2 -0\)/);
        assert.match(line, /branch pi\/flue\/s\/worker/);
      } finally {
        rmSync(dir, { recursive: true, force: true });
      }
    });

    it("'always' policy removes worktree but preserves branch when commits exist", () => {
      const dir = createTestDir();
      try {
        gitInit(dir);
        const wt = prepareWorktree({
          parentCwd: dir, sessionShortId: "s", trackName: "always",
          cleanup: "always",
        });
        writeFileSync(join(wt.path, "x.txt"), "x\n");
        execFileSync("git", ["add", "."], { cwd: wt.path });
        execFileSync("git", ["commit", "-q", "-m", "x"], { cwd: wt.path });
        const summary = summarizeWorktree(wt);
        const cleanup = applyCleanup(wt, summary, 0);
        assert.equal(cleanup.removed, true);
        assert.equal(cleanup.branchKept, true);
        assert.equal(fsExistsSync(wt.path), false);
        const branches = execFileSync("git", ["branch", "--list", wt.branch], { cwd: dir, encoding: "utf8" });
        assert.match(branches, new RegExp(wt.branch.replace(/\//g, "\\/")));
      } finally {
        rmSync(dir, { recursive: true, force: true });
      }
    });

    it("'never' policy keeps worktree even when there are zero changes", () => {
      const dir = createTestDir();
      try {
        gitInit(dir);
        const wt = prepareWorktree({
          parentCwd: dir, sessionShortId: "s", trackName: "never",
          cleanup: "never",
        });
        const summary = summarizeWorktree(wt);
        const cleanup = applyCleanup(wt, summary, 0);
        assert.equal(cleanup.removed, false);
        assert.ok(fsExistsSync(wt.path));
      } finally {
        rmSync(dir, { recursive: true, force: true });
      }
    });

    it("'on-success' policy keeps worktree on non-zero exit", () => {
      const dir = createTestDir();
      try {
        gitInit(dir);
        const wt = prepareWorktree({
          parentCwd: dir, sessionShortId: "s", trackName: "fail",
          cleanup: "on-success",
        });
        const summary = summarizeWorktree(wt);
        const cleanup = applyCleanup(wt, summary, 1);
        assert.equal(cleanup.removed, false);
        assert.ok(fsExistsSync(wt.path));
      } finally {
        rmSync(dir, { recursive: true, force: true });
      }
    });

    it("prunes the empty <session>/ and .pi-flue-worktrees/ parent dirs after cleanup", () => {
      const dir = createTestDir();
      try {
        gitInit(dir);
        const wt = prepareWorktree({
          parentCwd: dir, sessionShortId: "abc123", trackName: "only",
          cleanup: "always",
        });
        // No commits → 'always' policy still removes the worktree.
        const summary = summarizeWorktree(wt);
        applyCleanup(wt, summary, 0);
        assert.equal(fsExistsSync(wt.path), false);
        assert.equal(fsExistsSync(join(dir, ".pi-flue-worktrees", "abc123")), false);
        assert.equal(fsExistsSync(join(dir, ".pi-flue-worktrees")), false);
      } finally {
        rmSync(dir, { recursive: true, force: true });
      }
    });

    it("keeps the <session>/ parent dir when a sibling track is still present", () => {
      const dir = createTestDir();
      try {
        gitInit(dir);
        const wtA = prepareWorktree({
          parentCwd: dir, sessionShortId: "sib", trackName: "a",
          cleanup: "always",
        });
        const wtB = prepareWorktree({
          parentCwd: dir, sessionShortId: "sib", trackName: "b",
          cleanup: "never",
        });
        const sumA = summarizeWorktree(wtA);
        applyCleanup(wtA, sumA, 0);
        // Sibling B is still on disk, so the session parent must survive.
        assert.equal(fsExistsSync(wtA.path), false);
        assert.equal(fsExistsSync(wtB.path), true);
        assert.equal(fsExistsSync(join(dir, ".pi-flue-worktrees", "sib")), true);
        assert.equal(fsExistsSync(join(dir, ".pi-flue-worktrees")), true);
      } finally {
        rmSync(dir, { recursive: true, force: true });
      }
    });
  });

  describe("pruneEmptyParents", () => {
    it("never climbs above the boundary", () => {
      const dir = createTestDir();
      try {
        const boundary = join(dir, "keep");
        const inner = join(boundary, "a", "b");
        mkdirSync(inner, { recursive: true });
        // Pretend the leaf was the path we just removed.
        rmSync(inner, { recursive: true, force: true });
        pruneEmptyParents(inner, boundary);
        assert.equal(fsExistsSync(boundary), false, "boundary itself should be removed when empty");
        assert.equal(fsExistsSync(dir), true, "parent of boundary must never be touched");
      } finally {
        rmSync(dir, { recursive: true, force: true });
      }
    });

    it("stops at the first non-empty ancestor", () => {
      const dir = createTestDir();
      try {
        const boundary = join(dir, "wt");
        const a = join(boundary, "sess", "a");
        const b = join(boundary, "sess", "b");
        mkdirSync(a, { recursive: true });
        mkdirSync(b, { recursive: true });
        // Pretend track A's leaf was just removed; B still exists.
        rmSync(a, { recursive: true, force: true });
        pruneEmptyParents(a, boundary);
        assert.equal(fsExistsSync(join(boundary, "sess")), true, "sess survives because b/ is still inside");
        assert.equal(fsExistsSync(b), true);
      } finally {
        rmSync(dir, { recursive: true, force: true });
      }
    });
  });
});
