import assert from "node:assert/strict";
import { createServer } from "node:http";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StdioClientTransport } from "@modelcontextprotocol/sdk/client/stdio.js";

const originConversationId = "test-origin-conversation";

function json(response, status, value) {
  response.writeHead(status, { "Content-Type": "application/json" });
  response.end(JSON.stringify(value));
}

async function waitFor(check, { timeoutMs = 15000, intervalMs = 100 } = {}) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const value = await check();
    if (value) return value;
    await new Promise((resolve) => setTimeout(resolve, intervalMs));
  }
  throw new Error("Timed out waiting for condition");
}

async function startMockOpenCode() {
  const state = {
    phase: "idle",
    sessionId: null,
    sse: null,
    promptCount: 0,
    directory: "/tmp/project",
  };

  const server = createServer((request, response) => {
    const url = new URL(request.url, "http://127.0.0.1");
    const route = url.pathname;

    if (route === "/api/event") {
      response.writeHead(200, {
        "Content-Type": "text/event-stream",
        "Cache-Control": "no-cache",
        Connection: "keep-alive",
      });
      response.flushHeaders?.();
      state.sse = response;
      request.on("close", () => {
        if (state.sse === response) state.sse = null;
      });
      return;
    }

    if (route === "/api/session/active") {
      json(response, 200, {
        data:
          state.phase === "running" && state.sessionId
            ? { [state.sessionId]: true }
            : {},
      });
      return;
    }

    if (route === "/api/model") {
      json(response, 200, {
        data: [
          {
            providerID: "test",
            id: "model",
            name: "Test Model",
            type: "chat",
            enabled: true,
            variants: [],
          },
        ],
      });
      return;
    }

    if (route === "/api/agent") {
      json(response, 200, {
        data: [{ id: "build", name: "Build", mode: "primary", hidden: false }],
      });
      return;
    }

    if (route === "/api/session" && request.method === "POST") {
      let body = "";
      request.on("data", (chunk) => {
        body += chunk;
      });
      request.on("end", () => {
        try {
          const parsed = JSON.parse(body);
          state.directory = parsed.location?.directory ?? state.directory;
        } catch {
          // Keep the default directory.
        }
        state.sessionId = "ses_test";
        state.phase = "running";
        json(response, 200, {
          data: {
            id: state.sessionId,
            title: "[agy] test",
            agent: "build",
            location: { directory: state.directory },
          },
        });
      });
      return;
    }

    if (route === "/api/session" && request.method === "GET") {
      json(response, 200, { data: [] });
      return;
    }

    if (route === "/api/session/ses_test/prompt") {
      state.phase = "running";
      state.promptCount += 1;
      json(response, 200, {
        data: { id: state.promptCount === 1 ? "msg_prompt" : "msg_fix" },
      });
      return;
    }

    if (route === "/api/session/ses_test") {
      if (state.phase === "missing") {
        json(response, 404, { error: { message: "session not found" } });
        return;
      }
      json(response, 200, {
        data: {
          id: "ses_test",
          title: "[agy] test",
          agent: "build",
          location: { directory: state.directory },
        },
      });
      return;
    }

    if (route === "/api/session/ses_test/message") {
      const promptId = state.promptCount > 1 ? "msg_fix" : "msg_prompt";
      const terminal = ["complete", "failed"].includes(state.phase);
      const messages = terminal
        ? [
            {
              type: "idle",
              outcome: state.phase === "failed" ? "failed" : "succeeded",
            },
            {
              type: "assistant",
              id: "msg_answer",
              content: [
                { type: "text", text: "Implemented the feature; tests pass." },
              ],
            },
            {
              type: "user",
              id: promptId,
              content: [{ type: "text", text: "do the task" }],
            },
          ]
        : [
            {
              type: "user",
              id: promptId,
              content: [{ type: "text", text: "do the task" }],
            },
          ];
      json(response, 200, { data: messages });
      return;
    }

    if (route === "/api/session/ses_test/inbox") {
      json(response, 200, { data: [] });
      return;
    }

    if (
      route === "/api/session/ses_test/diff" ||
      route === "/api/session/ses_test/permission"
    ) {
      json(response, 200, {
        data:
          route.endsWith("/diff")
            ? [
                {
                  file: "src/app.js",
                  status: "modified",
                  additions: 5,
                  deletions: 1,
                },
              ]
            : [],
      });
      return;
    }

    json(response, 404, { error: { message: `Unhandled ${route}` } });
  });

  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address();

  return {
    state,
    port,
    close: () =>
      new Promise((resolve) => {
        state.sse?.end();
        server.close(() => resolve());
      }),
  };
}

async function writeFakeAgentApi(
  home,
  { rejectAsUser = false, notFoundOrigin = false } = {},
) {
  const directory = path.join(home, ".gemini/antigravity/bin");
  await fs.mkdir(directory, { recursive: true });
  const logFile = path.join(home, "agentapi.log");
  const scriptFile = path.join(home, "fake-agentapi.mjs");
  await fs.writeFile(
    scriptFile,
    `import fs from "node:fs";
const args = process.argv.slice(2);
if (args[0] === "agentapi") args.shift();
fs.appendFileSync(${JSON.stringify(logFile)}, JSON.stringify({
  args,
  conversationId: process.env.ANTIGRAVITY_CONVERSATION_ID ?? null,
  sourceMetadata: process.env.ANTIGRAVITY_SOURCE_METADATA ?? null,
  projectId: process.env.ANTIGRAVITY_PROJECT_ID ?? null,
  lsAddress: process.env.ANTIGRAVITY_LS_ADDRESS ?? null,
  csrf: process.env.ANTIGRAVITY_CSRF_TOKEN ?? null,
}) + "\\n");
if (${JSON.stringify(notFoundOrigin)} && args[0] === "get-conversation-metadata") {
  process.stdout.write(JSON.stringify({
    error: "rpc error: code = NotFound desc = not_found: trajectory not found",
  }));
} else if (${JSON.stringify(rejectAsUser)} && args[0] === "send-message" && args.includes("--as-user")) {
  process.stdout.write(JSON.stringify({
    error: "--as-user can only be used by a sidecar, such as a scheduled automation",
  }));
} else {
  process.stdout.write(JSON.stringify(
    args[0] === "get-conversation-metadata"
      ? { response: { conversationMetadata: { metadata: { rootConversationId: args[1], projectId: "conversation-project" } } } }
      : { response: {} },
  ));
}
`,
  );
  const shim = path.join(directory, "agentapi");
  await fs.writeFile(
    shim,
    `#!/bin/sh\nexec ${process.execPath} ${JSON.stringify(scriptFile)} "$@"\n`,
    { mode: 0o755 },
  );
  return logFile;
}

async function createFixture({
  rejectAsUser = false,
  notFoundOrigin = false,
} = {}) {
  const root = await fs.mkdtemp(path.join(os.tmpdir(), "oc-bridge-integration-"));
  const home = path.join(root, "home");
  const stateDir = path.join(root, "state");
  const project = path.join(root, "project");
  await fs.mkdir(path.join(home, ".local/state/opencode"), { recursive: true });
  await fs.mkdir(path.join(home, ".gemini/antigravity/daemon"), {
    recursive: true,
  });
  await fs.mkdir(stateDir, { recursive: true });
  await fs.mkdir(project, { recursive: true });
  await fs.writeFile(
    path.join(home, ".gemini/antigravity/daemon/hub_59999.json"),
    JSON.stringify({ httpPort: 59999, csrfToken: "daemon-token" }),
  );

  const mock = await startMockOpenCode();
  await fs.writeFile(
    path.join(home, ".local/state/opencode/service.json"),
    JSON.stringify({ url: `http://127.0.0.1:${mock.port}`, password: "test" }),
  );
  const agentApiLog = await writeFakeAgentApi(home, {
    rejectAsUser,
    notFoundOrigin,
  });

  return {
    root,
    home,
    stateDir,
    project,
    mock,
    agentApiLog,
    async close() {
      await mock.close();
      await fs.rm(root, { recursive: true, force: true });
    },
  };
}

async function startBridge(fixture, { pollMs = 5000 } = {}) {
  const env = {
    ...process.env,
    HOME: fixture.home,
    ANTIGRAVITY_APP_DATA_DIR: path.join(
      fixture.home,
      ".gemini/antigravity",
    ),
    OC_BRIDGE_STATE_DIR: fixture.stateDir,
    OC_BRIDGE_POLL_MS: String(pollMs),
    OC_BRIDGE_DEBUG: "1",
  };
  // Never let an inherited Antigravity environment reach the real language server
  // or the real agentapi during tests.
  delete env.ANTIGRAVITY_LS_ADDRESS;
  delete env.ANTIGRAVITY_CSRF_TOKEN;
  delete env.ANTIGRAVITY_AGENTAPI_EXE;
  delete env.ANTIGRAVITY_SOURCE_METADATA;
  delete env.ANTIGRAVITY_PROJECT_ID;

  const transport = new StdioClientTransport({
    command: process.execPath,
    args: [path.resolve("index.mjs")],
    cwd: path.resolve("."),
    env,
    stderr: "pipe",
  });
  const client = new Client(
    { name: "bridge-test", version: "1.0.0" },
    { capabilities: {} },
  );
  await client.connect(transport);
  return client;
}

function parseToolResult(result) {
  return JSON.parse(result.content[0].text);
}

async function readAgentApiLog(file) {
  try {
    const raw = await fs.readFile(file, "utf8");
    return raw
      .trim()
      .split("\n")
      .filter(Boolean)
      .map((line) => JSON.parse(line));
  } catch {
    return [];
  }
}

async function waitForSend(logFile, index = 0) {
  return waitFor(async () => {
    const sends = (await readAgentApiLog(logFile)).filter(
      (entry) => entry.args[0] === "send-message",
    );
    return sends[index];
  });
}

test(
  "dispatch persists a task, wakes the origin conversation once, and records the report",
  { timeout: 40000 },
  async () => {
    const fixture = await createFixture();
    const client = await startBridge(fixture);

    try {
      const tools = await client.listTools();
      const toolNames = tools.tools.map((tool) => tool.name);
      for (const name of [
        "oc_dispatch",
        "oc_status",
        "oc_task_fix",
        "oc_task_list",
        "oc_task_get",
        "oc_task_report",
      ]) {
        assert.ok(toolNames.includes(name), `missing tool ${name}`);
      }

      await waitFor(() => fixture.mock.state.sse);
      fixture.mock.state.phase = "idle";

      const literalOrigin = await client.callTool({
        name: "oc_dispatch",
        arguments: {
          directory: fixture.project,
          task: "Reject a literal environment variable name.",
          origin_conversation_id: "$ANTIGRAVITY_CONVERSATION_ID",
          wait_seconds: 0,
        },
      });
      assert.equal(literalOrigin.isError, true);
      assert.match(literalOrigin.content[0].text, /expanded conversation ID/);

      const dispatch = await client.callTool({
        name: "oc_dispatch",
        arguments: {
          directory: fixture.project,
          task: "Add the feature and run tests.",
          acceptance: "The feature works and tests pass.",
          origin_conversation_id: originConversationId,
          wait_seconds: 0,
        },
      });
      const dispatchPayload = parseToolResult(dispatch);
      assert.equal(dispatchPayload.state, "running");
      assert.equal(dispatchPayload.bridgeTask.reportStatus, "pending");
      const taskId = dispatchPayload.bridgeTask.id;
      assert.match(taskId, /^oc_/);

      fixture.mock.state.phase = "complete";
      fixture.mock.state.sse.write(
        `data: ${JSON.stringify({
          type: "session.idle",
          data: { sessionID: "ses_test" },
        })}\n\n`,
      );

      const triggerLine = await waitForSend(fixture.agentApiLog);
      assert.deepEqual(triggerLine.args.slice(0, 3), [
        "send-message",
        "--as-user",
        originConversationId,
      ]);
      assert.match(triggerLine.args[3], new RegExp(`\\[oc-task:${taskId}\\]`));
      assert.match(triggerLine.args[3], /The feature works and tests pass\./);
      assert.equal(triggerLine.conversationId, originConversationId);
      assert.match(triggerLine.sourceMetadata, /opencode-bridge\/verifier/);
      assert.equal(triggerLine.lsAddress, "localhost:59999");
      assert.equal(triggerLine.csrf, "daemon-token");
      assert.equal(triggerLine.projectId, "conversation-project");

      const taskAfterTrigger = await waitFor(async () => {
        const result = await client.callTool({
          name: "oc_task_get",
          arguments: { task_id: taskId },
        });
        const task = parseToolResult(result);
        return task.report.status === "requested" ? task : undefined;
      });
      assert.equal(taskAfterTrigger.state, "complete");
      assert.equal(taskAfterTrigger.report.transport, "user");

      const status = await client.callTool({
        name: "oc_status",
        arguments: { task_id: taskId, wait_seconds: 0 },
      });
      const statusPayload = parseToolResult(status);
      assert.equal(statusPayload.state, "complete");
      assert.match(statusPayload.lastAssistantReply, /Implemented the feature/);

      const report = await client.callTool({
        name: "oc_task_report",
        arguments: {
          task_id: taskId,
          outcome: "passed",
          summary: "Feature implemented and tests pass.",
          evidence: ["src/app.js", "tests pass"],
          fix_attempted: false,
        },
      });
      const reportPayload = parseToolResult(report);
      assert.equal(reportPayload.reportStatus, "reported");
      assert.equal(reportPayload.alreadyReported, false);
      assert.equal(reportPayload.outcome, "passed");

      const repeated = await client.callTool({
        name: "oc_task_report",
        arguments: {
          task_id: taskId,
          outcome: "failed",
          summary: "Should not overwrite.",
          evidence: [],
          fix_attempted: false,
        },
      });
      const repeatedPayload = parseToolResult(repeated);
      assert.equal(repeatedPayload.alreadyReported, true);
      assert.equal(repeatedPayload.outcome, "passed");

      const reported = await client.callTool({
        name: "oc_task_list",
        arguments: { status: "reported" },
      });
      const reportedTasks = parseToolResult(reported);
      assert.equal(reportedTasks.length, 1);
      assert.equal(reportedTasks[0].id, taskId);

      fixture.mock.state.sse.write(
        `data: ${JSON.stringify({
          type: "session.idle",
          data: { sessionID: "ses_test" },
        })}\n\n`,
      );
      await new Promise((resolve) => setTimeout(resolve, 3000));
      const sends = (await readAgentApiLog(fixture.agentApiLog)).filter(
        (entry) => entry.args[0] === "send-message",
      );
      assert.equal(sends.length, 1, "duplicate terminal events must not re-trigger");

      const persisted = JSON.parse(
        await fs.readFile(path.join(fixture.stateDir, "tasks.json"), "utf8"),
      );
      assert.equal(persisted.tasks[taskId].report.status, "reported");
      assert.equal(persisted.tasks[taskId].report.outcome, "passed");
    } finally {
      await client.close().catch(() => {});
      await fixture.close();
    }
  },
);

test(
  "a missed completion event is recovered by the periodic poll",
  { timeout: 40000 },
  async () => {
    const fixture = await createFixture();
    const client = await startBridge(fixture, { pollMs: 5000 });

    try {
      await waitFor(() => fixture.mock.state.sse);
      fixture.mock.state.phase = "idle";

      const dispatch = await client.callTool({
        name: "oc_dispatch",
        arguments: {
          directory: fixture.project,
          task: "Wait for the poll fallback.",
          acceptance: "The poll notices completion.",
          origin_conversation_id: originConversationId,
          wait_seconds: 0,
        },
      });
      const taskId = parseToolResult(dispatch).bridgeTask.id;

      fixture.mock.state.phase = "complete";
      // Deliberately do not emit session.idle: only the 5-second poll may notice.
      const trigger = await waitForSend(fixture.agentApiLog);
      assert.match(trigger.args[3], new RegExp(`\\[oc-task:${taskId}\\]`));

      const task = parseToolResult(
        await client.callTool({
          name: "oc_task_get",
          arguments: { task_id: taskId },
        }),
      );
      assert.equal(task.state, "complete");
      assert.equal(task.report.status, "requested");
      assert.equal(task.report.triggerCount, 1);
    } finally {
      await client.close().catch(() => {});
      await fixture.close();
    }
  },
);

test(
  "automatic fix is allowed once, reopens the task, and records fix_attempted",
  { timeout: 40000 },
  async () => {
    const fixture = await createFixture();
    const client = await startBridge(fixture);

    try {
      await waitFor(() => fixture.mock.state.sse);
      fixture.mock.state.phase = "idle";

      const dispatch = await client.callTool({
        name: "oc_dispatch",
        arguments: {
          directory: fixture.project,
          task: "Try the task once.",
          acceptance: "The test suite passes.",
          origin_conversation_id: originConversationId,
          wait_seconds: 0,
        },
      });
      const taskId = parseToolResult(dispatch).bridgeTask.id;

      fixture.mock.state.phase = "complete";
      fixture.mock.state.sse.write(
        `data: ${JSON.stringify({
          type: "session.idle",
          data: { sessionID: "ses_test" },
        })}\n\n`,
      );
      await waitForSend(fixture.agentApiLog);
      await waitFor(async () => {
        const task = parseToolResult(
          await client.callTool({
            name: "oc_task_get",
            arguments: { task_id: taskId },
          }),
        );
        return task.report.status === "requested";
      });

      const fix = await client.callTool({
        name: "oc_task_fix",
        arguments: {
          task_id: taskId,
          text: "The test still fails; fix the assertion.",
        },
      });
      const fixPayload = parseToolResult(fix);
      assert.equal(fixPayload.state, "running");
      assert.equal(fixPayload.reportStatus, "requested");
      assert.equal(fixPayload.fixPromptId, "msg_fix");

      const afterFixStatus = parseToolResult(
        await client.callTool({
          name: "oc_status",
          arguments: { task_id: taskId, wait_seconds: 0 },
        }),
      );
      assert.equal(afterFixStatus.state, "running");

      const secondFix = await client.callTool({
        name: "oc_task_fix",
        arguments: { task_id: taskId, text: "Try again." },
      });
      assert.equal(secondFix.isError, true);
      assert.match(secondFix.content[0].text, /one automatic fix/);

      const reuseDuringFix = await client.callTool({
        name: "oc_dispatch",
        arguments: {
          directory: fixture.project,
          task: "Start another task on the same session.",
          session_id: "ses_test",
          origin_conversation_id: originConversationId,
          wait_seconds: 0,
        },
      });
      assert.equal(reuseDuringFix.isError, true);
      assert.match(reuseDuringFix.content[0].text, /unreported bridge tasks/);

      fixture.mock.state.phase = "complete";
      await waitFor(async () => {
        const task = parseToolResult(
          await client.callTool({
            name: "oc_task_get",
            arguments: { task_id: taskId },
          }),
        );
        return task.state === "complete";
      });
      await new Promise((resolve) => setTimeout(resolve, 6000));
      const sendsAfterFix = (await readAgentApiLog(fixture.agentApiLog)).filter(
        (entry) => entry.args[0] === "send-message",
      );
      assert.equal(
        sendsAfterFix.length,
        1,
        "fix completion must not trigger a second verification",
      );

      const status = parseToolResult(
        await client.callTool({
          name: "oc_status",
          arguments: { task_id: taskId, wait_seconds: 0 },
        }),
      );
      assert.equal(status.state, "complete");

      const report = parseToolResult(
        await client.callTool({
          name: "oc_task_report",
          arguments: {
            task_id: taskId,
            outcome: "passed",
            summary: "Passed after one fix.",
            evidence: ["tests pass"],
            fix_attempted: true,
          },
        }),
      );
      assert.equal(report.reportStatus, "reported");
      assert.equal(report.fixAttempted, true);

      const task = parseToolResult(
        await client.callTool({
          name: "oc_task_get",
          arguments: { task_id: taskId },
        }),
      );
      assert.equal(task.report.fixAttempted, true);
      assert.equal(task.report.fixPromptId, "msg_fix");
    } finally {
      await client.close().catch(() => {});
      await fixture.close();
    }
  },
);

test(
  "a missing OpenCode session is reported as unrecoverable and is never auto-fixed",
  { timeout: 40000 },
  async () => {
    const fixture = await createFixture();
    const client = await startBridge(fixture);

    try {
      await waitFor(() => fixture.mock.state.sse);
      fixture.mock.state.phase = "idle";

      const dispatch = await client.callTool({
        name: "oc_dispatch",
        arguments: {
          directory: fixture.project,
          task: "Disappear before verification.",
          acceptance: "The report must say the session is missing.",
          origin_conversation_id: originConversationId,
          wait_seconds: 0,
        },
      });
      const taskId = parseToolResult(dispatch).bridgeTask.id;

      fixture.mock.state.phase = "missing";
      fixture.mock.state.sse.write(
        `data: ${JSON.stringify({
          type: "session.idle",
          data: { sessionID: "ses_test" },
        })}\n\n`,
      );

      const trigger = await waitForSend(fixture.agentApiLog);
      assert.match(trigger.args[3], /会话不可恢复/);
      assert.match(trigger.args[3], /不要自动修复/);

      const task = await waitFor(async () => {
        const result = parseToolResult(
          await client.callTool({
            name: "oc_task_get",
            arguments: { task_id: taskId },
          }),
        );
        return result.state === "missing" &&
          result.report.status === "requested"
          ? result
          : undefined;
      });
      assert.equal(task.report.status, "requested");

      const fix = await client.callTool({
        name: "oc_task_fix",
        arguments: { task_id: taskId, text: "Try to fix a missing session." },
      });
      assert.equal(fix.isError, true);
      assert.match(fix.content[0].text, /state_missing/);
    } finally {
      await client.close().catch(() => {});
      await fixture.close();
    }
  },
);

test(
  "falls back to an agent message when the sidecar user-message gate is unavailable",
  { timeout: 40000 },
  async () => {
    const fixture = await createFixture({ rejectAsUser: true });
    const client = await startBridge(fixture);

    try {
      await waitFor(() => fixture.mock.state.sse);
      fixture.mock.state.phase = "idle";

      const dispatch = await client.callTool({
        name: "oc_dispatch",
        arguments: {
          directory: fixture.project,
          task: "Test the fallback trigger.",
          acceptance: "The fallback sends an agent message.",
          origin_conversation_id: originConversationId,
          wait_seconds: 0,
        },
      });
      const taskId = parseToolResult(dispatch).bridgeTask.id;

      fixture.mock.state.phase = "complete";
      fixture.mock.state.sse.write(
        `data: ${JSON.stringify({
          type: "session.idle",
          data: { sessionID: "ses_test" },
        })}\n\n`,
      );

      const agentSend = await waitFor(async () => {
        const sends = (await readAgentApiLog(fixture.agentApiLog)).filter(
          (entry) => entry.args[0] === "send-message",
        );
        return sends.find((entry) => !entry.args.includes("--as-user"));
      });
      assert.equal(agentSend.args[1], originConversationId);
      assert.match(agentSend.args[2], new RegExp(`\\[oc-task:${taskId}\\]`));

      const task = await waitFor(async () => {
        const result = parseToolResult(
          await client.callTool({
            name: "oc_task_get",
            arguments: { task_id: taskId },
          }),
        );
        return result.report.transport === "agent" ? result : undefined;
      });
      assert.equal(task.report.status, "requested");
    } finally {
      await client.close().catch(() => {});
      await fixture.close();
    }
  },
);

test(
  "an unknown origin conversation becomes unrecoverable without sending junk messages",
  { timeout: 40000 },
  async () => {
    const fixture = await createFixture({ notFoundOrigin: true });
    const client = await startBridge(fixture);

    try {
      await waitFor(() => fixture.mock.state.sse);
      fixture.mock.state.phase = "idle";

      const dispatch = await client.callTool({
        name: "oc_dispatch",
        arguments: {
          directory: fixture.project,
          task: "Verify an unknown origin.",
          acceptance: "The origin is rejected.",
          origin_conversation_id: "00000000-0000-0000-0000-000000000000",
          wait_seconds: 0,
        },
      });
      const taskId = parseToolResult(dispatch).bridgeTask.id;

      fixture.mock.state.phase = "complete";
      fixture.mock.state.sse.write(
        `data: ${JSON.stringify({
          type: "session.idle",
          data: { sessionID: "ses_test" },
        })}\n\n`,
      );

      const task = await waitFor(async () => {
        const result = parseToolResult(
          await client.callTool({
            name: "oc_task_get",
            arguments: { task_id: taskId },
          }),
        );
        return result.report.status === "unrecoverable" ? result : undefined;
      });
      assert.match(task.report.lastError, /not found/i);

      const sends = (await readAgentApiLog(fixture.agentApiLog)).filter(
        (entry) => entry.args[0] === "send-message",
      );
      assert.equal(sends.length, 0);
    } finally {
      await client.close().catch(() => {});
      await fixture.close();
    }
  },
);

test(
  "startup reconciles a stored complete task that OpenCode now reports as failed",
  { timeout: 40000 },
  async () => {
    const fixture = await createFixture();
    const taskId = "oc_startup_reconcile";
    const now = new Date().toISOString();
    await fs.writeFile(
      path.join(fixture.stateDir, "tasks.json"),
      JSON.stringify({
        version: 1,
        tasks: {
          [taskId]: {
            id: taskId,
            createdAt: now,
            updatedAt: now,
            originConversationId,
            originProjectId: null,
            sessionId: "ses_test",
            promptId: "msg_prompt",
            directory: fixture.project,
            task: "A task stored as complete.",
            acceptance: "OpenCode's current state wins.",
            dispatch: {
              waitSeconds: 0,
              model: null,
              agent: "build",
              subagents: [],
              startedAt: now,
              returnedAt: now,
            },
            state: "complete",
            terminalAt: now,
            lastCheckAt: now,
            checkCount: 1,
            lastStatus: null,
            lastError: null,
            report: {
              status: "pending",
              triggerCount: 0,
              requestedAt: null,
              reportedAt: null,
              lastError: null,
              nextAttemptAt: null,
              outcome: null,
              summary: null,
              evidence: null,
              fixAttempted: false,
              transport: null,
            },
          },
        },
      }),
    );
    fixture.mock.state.phase = "failed";
    fixture.mock.state.sessionId = "ses_test";
    fixture.mock.state.promptCount = 1;

    const client = await startBridge(fixture);
    try {
      const trigger = await waitForSend(fixture.agentApiLog);
      assert.match(trigger.args[3], /OpenCode 状态: 失败/);
      assert.match(trigger.args[3], /不要自动修复/);

      const task = await waitFor(async () => {
        const result = parseToolResult(
          await client.callTool({
            name: "oc_task_get",
            arguments: { task_id: taskId },
          }),
        );
        return result.report.status === "requested" ? result : undefined;
      });
      assert.equal(task.state, "failed");
    } finally {
      await client.close().catch(() => {});
      await fixture.close();
    }
  },
);

test(
  "restart recovers a running task and sends a reminder for an unreported verification",
  { timeout: 60000 },
  async () => {
    const fixture = await createFixture();
    let client = await startBridge(fixture);

    try {
      await waitFor(() => fixture.mock.state.sse);
      fixture.mock.state.phase = "idle";

      const dispatch = await client.callTool({
        name: "oc_dispatch",
        arguments: {
          directory: fixture.project,
          task: "Survive a bridge restart.",
          acceptance: "The task is reported after restart.",
          origin_conversation_id: originConversationId,
          wait_seconds: 0,
        },
      });
      const taskId = parseToolResult(dispatch).bridgeTask.id;

      await client.close();
      await new Promise((resolve) => setTimeout(resolve, 500));

      fixture.mock.state.phase = "complete";
      client = await startBridge(fixture);

      const firstTrigger = await waitForSend(fixture.agentApiLog, 0);
      assert.match(firstTrigger.args[3], new RegExp(`\\[oc-task:${taskId}\\]`));
      assert.doesNotMatch(firstTrigger.args[3], /恢复提醒/);
      await waitFor(async () => {
        const task = parseToolResult(
          await client.callTool({
            name: "oc_task_get",
            arguments: { task_id: taskId },
          }),
        );
        return task.report.status === "requested";
      });

      await client.close();
      await new Promise((resolve) => setTimeout(resolve, 500));

      client = await startBridge(fixture);
      const recovery = await waitForSend(fixture.agentApiLog, 1);
      assert.match(recovery.args[3], /恢复提醒/);
      assert.match(recovery.args[3], new RegExp(`\\[oc-task:${taskId}\\]`));

      const task = await waitFor(async () => {
        const result = parseToolResult(
          await client.callTool({
            name: "oc_task_get",
            arguments: { task_id: taskId },
          }),
        );
        return result.report.status === "requested" ? result : undefined;
      });
      assert.equal(task.state, "complete");
      assert.equal(task.report.triggerCount, 2);
    } finally {
      await client.close().catch(() => {});
      await fixture.close();
    }
  },
);
