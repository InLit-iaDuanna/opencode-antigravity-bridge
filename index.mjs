import { execFile } from "node:child_process";
import fs from "node:fs/promises";
import path from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { promisify } from "node:util";
import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { StdioServerTransport } from "@modelcontextprotocol/sdk/server/stdio.js";
import { z } from "zod";
import {
  INLINE_TRIGGER_GRACE_MS,
  TaskStore,
  buildVerificationMessage,
  createTaskId,
  isTerminalState,
  publicTask,
  sessionLink,
} from "./task-store.mjs";

const execFileAsync = promisify(execFile);
const serviceFile = path.join(
  process.env.HOME ?? "",
  ".local/state/opencode/service.json",
);
const bridgeStateDir =
  process.env.OC_BRIDGE_STATE_DIR ||
  path.join(process.env.HOME ?? "", ".local/state/opencode-bridge");
const taskPollIntervalMs = Math.max(
  5000,
  Number(process.env.OC_BRIDGE_POLL_MS) || 5 * 60 * 1000,
);
const triggerMode = process.env.OC_BRIDGE_TRIGGER_MODE === "agent"
  ? "agent"
  : "user";
const directoryQueues = new Map();
const liveProgressBySession = new Map();
const progressStream = {
  connected: false,
  connectedAt: null,
  lastError: null,
  reconnectCount: 0,
};

const progressEventTypes = [
  "session.execution.started",
  "session.execution.succeeded",
  "session.execution.failed",
  "session.execution.interrupted",
  "session.reasoning.started",
  "session.reasoning.delta",
  "session.reasoning.ended",
  "session.text.started",
  "session.text.delta",
  "session.text.ended",
  "session.tool.called",
  "session.tool.progress",
  "session.tool.success",
  "session.tool.failed",
  "session.retry.scheduled",
  "session.step.started",
  "session.step.first-token",
  "session.step.streamed",
  "session.step.ended",
  "session.step.failed",
  "session.inbox.enqueued",
  "session.inbox.delivered",
  "session.idle",
];

function logEvent(message, detail) {
  const suffix = detail === undefined ? "" : ` ${JSON.stringify(detail)}`;
  console.error(
    `[opencode-bridge] ${new Date().toISOString()} ${message}${suffix}`,
  );
}

function debugLog(message, detail) {
  if (process.env.OC_BRIDGE_DEBUG === "1") logEvent(message, detail);
}

function runInBackground(promise, message, detail) {
  promise.catch((error) => {
    logEvent(message, {
      ...detail,
      error: error instanceof Error ? error.message : String(error),
    });
  });
}

const taskStore = new TaskStore({
  file: path.join(bridgeStateDir, "tasks.json"),
  logger: logEvent,
});
const taskCheckInFlight = new Set();
const taskCheckPending = new Set();
let taskRuntimeStarted = false;
let agentApiCache = null;

const server = new McpServer(
  {
    name: "opencode-bridge",
    version: "1.1.0",
  },
  {
    instructions: [
      "When dispatching OpenCode work with oc_dispatch, always pass origin_conversation_id from the Antigravity agent shell environment variable ANTIGRAVITY_CONVERSATION_ID, plus a concrete acceptance string. The global stdio MCP process cannot see the originating conversation ID by itself.",
      "If oc_dispatch returns state complete, failed, interrupted, or missing, treat that as the dispatch result: verify it in this same turn, report the conclusion in this conversation, and call oc_task_report when done.",
      "When a message marked [oc-task:<id>] arrives, it is an automated verification request from opencode-bridge, not a new user task. Use oc_status with that task_id, fix at most once through oc_task_fix if the first verification fails, re-verify against the original acceptance criteria, then report and call oc_task_report.",
      "Never repeat a verification whose [oc-task:<id>] marker already has a conclusion in this conversation. If the conclusion was already reported, only call oc_task_report to record it.",
    ].join("\n"),
  },
);

function toolResult(value) {
  return {
    content: [{ type: "text", text: JSON.stringify(value, null, 2) }],
  };
}

function toolError(error) {
  const message = error instanceof Error ? error.message : String(error);
  return {
    isError: true,
    content: [{ type: "text", text: message }],
  };
}

async function serviceConnection() {
  let service;
  try {
    service = JSON.parse(await fs.readFile(serviceFile, "utf8"));
  } catch (error) {
    throw new Error(
      `Cannot read OpenCode service state at ${serviceFile}: ${error.message}`,
    );
  }

  const baseUrl = new URL(service.url);
  if (!["127.0.0.1", "localhost", "::1"].includes(baseUrl.hostname)) {
    throw new Error("OpenCode service URL must point to this machine.");
  }
  if (typeof service.password !== "string" || !service.password) {
    throw new Error("OpenCode service state does not contain a password.");
  }

  return {
    baseUrl: baseUrl.toString().replace(/\/$/, ""),
    authorization: `Basic ${Buffer.from(`opencode:${service.password}`).toString("base64")}`,
  };
}

async function apiRequest(route, options = {}) {
  const { baseUrl, authorization } = await serviceConnection();
  const headers = {
    Accept: "application/json",
    Authorization: authorization,
    ...options.headers,
  };
  const requestOptions = {
    method: options.method ?? "GET",
    headers,
    signal: AbortSignal.timeout(options.timeoutMs ?? 15000),
  };
  if (options.body !== undefined) {
    headers["Content-Type"] = "application/json";
    requestOptions.body = JSON.stringify(options.body);
  }

  let response;
  try {
    response = await fetch(new URL(route, baseUrl), requestOptions);
  } catch (error) {
    throw new Error(`OpenCode request failed: ${error.message}`);
  }

  if (response.status === 204) return undefined;
  const raw = await response.text();
  let payload;
  try {
    payload = raw ? JSON.parse(raw) : undefined;
  } catch {
    payload = raw;
  }

  if (!response.ok) {
    const detail =
      typeof payload === "string"
        ? payload.slice(0, 500)
        : payload?.error?.message ??
          payload?.message ??
          JSON.stringify(payload);
    throw new Error(`OpenCode API returned HTTP ${response.status}: ${detail}`);
  }
  return payload;
}

function dataOf(response) {
  return response?.data;
}

function characterCount(text) {
  return Array.from(text).length;
}

function dispatchEventProgress(event) {
  const sessionId = event?.data?.sessionID;
  if (typeof sessionId !== "string") return;

  const now = Date.now();
  const data = event.data;
  let progress = liveProgressBySession.get(sessionId);
  if (!progress) {
    progress = {
      observed: true,
      observedSince: now,
      reasoningChars: 0,
      textChars: 0,
      toolCalls: 0,
      toolProgressUpdates: 0,
      currentPhase: "unknown",
      currentAssistantMessageId: null,
      lastToolStatus: null,
      lastEventType: null,
      lastActivityAt: null,
      lastProgressAt: null,
      outcome: null,
      interruptionReason: null,
      lastError: null,
    };
  }

  if (data.assistantMessageID) {
    progress.currentAssistantMessageId = data.assistantMessageID;
  }
  progress.lastEventType = event.type;
  progress.lastActivityAt = now;

  switch (event.type) {
    case "session.execution.started":
      progress.reasoningChars = 0;
      progress.textChars = 0;
      progress.toolCalls = 0;
      progress.toolProgressUpdates = 0;
      progress.currentAssistantMessageId = null;
      progress.currentPhase = "starting";
      progress.outcome = null;
      progress.interruptionReason = null;
      progress.lastError = null;
      progress.lastProgressAt = now;
      break;
    case "session.reasoning.started":
      progress.currentPhase = "reasoning";
      progress.lastProgressAt = now;
      break;
    case "session.reasoning.delta":
      progress.currentPhase = "reasoning";
      progress.reasoningChars += characterCount(data.delta ?? "");
      if (data.delta) progress.lastProgressAt = now;
      break;
    case "session.reasoning.ended":
      progress.currentPhase = "reasoning-complete";
      progress.lastProgressAt = now;
      break;
    case "session.text.started":
      progress.currentPhase = "writing";
      progress.lastProgressAt = now;
      break;
    case "session.text.delta":
      progress.currentPhase = "writing";
      progress.textChars += characterCount(data.delta ?? "");
      if (data.delta) progress.lastProgressAt = now;
      break;
    case "session.text.ended":
      progress.currentPhase = "text-complete";
      progress.lastProgressAt = now;
      break;
    case "session.tool.called":
      progress.currentPhase = "tool";
      progress.toolCalls += 1;
      progress.lastToolStatus = "called";
      progress.lastProgressAt = now;
      break;
    case "session.tool.progress":
      progress.currentPhase = "tool";
      progress.toolProgressUpdates += 1;
      progress.lastToolStatus = "running";
      progress.lastProgressAt = now;
      break;
    case "session.tool.success":
      progress.lastToolStatus = "succeeded";
      progress.lastProgressAt = now;
      break;
    case "session.tool.failed":
      progress.lastToolStatus = "failed";
      progress.lastProgressAt = now;
      break;
    case "session.retry.scheduled":
      progress.currentPhase = "retrying";
      progress.lastProgressAt = now;
      break;
    case "session.step.started":
      progress.currentPhase = "thinking";
      progress.lastProgressAt = now;
      break;
    case "session.step.first-token":
      progress.lastProgressAt = now;
      break;
    case "session.step.streamed":
      progress.currentPhase = "streaming";
      progress.lastProgressAt = now;
      break;
    case "session.step.ended":
      progress.currentPhase = "step-complete";
      progress.lastProgressAt = now;
      break;
    case "session.step.failed":
      progress.currentPhase = "step-failed";
      progress.lastProgressAt = now;
      break;
    case "session.inbox.enqueued":
      progress.currentPhase = "queued";
      progress.lastProgressAt = now;
      break;
    case "session.inbox.delivered":
      progress.currentPhase = "starting";
      progress.lastProgressAt = now;
      break;
    case "session.execution.succeeded":
      progress.currentPhase = "complete";
      progress.outcome = "succeeded";
      progress.lastProgressAt = now;
      break;
    case "session.idle":
      progress.currentPhase = "complete";
      if (progress.outcome === null) {
        progress.outcome = "succeeded";
      }
      progress.lastProgressAt = now;
      break;
    case "session.execution.failed":
      progress.currentPhase = "failed";
      progress.outcome = "failed";
      progress.lastError = data.error ?? null;
      progress.lastProgressAt = now;
      break;
    case "session.execution.interrupted":
      progress.currentPhase = "interrupted";
      progress.outcome = "interrupted";
      progress.interruptionReason = data.reason ?? null;
      progress.lastProgressAt = now;
      break;
  }

  if (
    [
      "session.idle",
      "session.execution.succeeded",
      "session.execution.failed",
      "session.execution.interrupted",
    ].includes(event.type)
  ) {
    scheduleTaskCheck(sessionId);
  }

  liveProgressBySession.delete(sessionId);
  liveProgressBySession.set(sessionId, progress);
  while (liveProgressBySession.size > 1000) {
    const oldestSessionId = liveProgressBySession.keys().next().value;
    liveProgressBySession.delete(oldestSessionId);
  }
}

async function monitorEventStream() {
  let reconnectDelayMs = 1000;

  while (true) {
    let reader;
    try {
      const { baseUrl, authorization } = await serviceConnection();
      const url = new URL("/api/event", baseUrl);
      for (const type of progressEventTypes) {
        url.searchParams.append("types", type);
      }

      const response = await fetch(url, {
        headers: {
          Accept: "text/event-stream",
          Authorization: authorization,
        },
      });
      if (!response.ok || !response.body) {
        throw new Error(`OpenCode event stream returned HTTP ${response.status}`);
      }

      reader = response.body.getReader();
      progressStream.connected = true;
      progressStream.connectedAt = Date.now();
      progressStream.lastError = null;
      reconnectDelayMs = 1000;

      const decoder = new TextDecoder();
      let buffer = "";
      let eventData = [];
      while (true) {
        const { done, value } = await reader.read();
        if (done) throw new Error("OpenCode event stream closed.");
        buffer += decoder.decode(value, { stream: true });

        let newlineIndex = buffer.indexOf("\n");
        while (newlineIndex !== -1) {
          const line = buffer.slice(0, newlineIndex).replace(/\r$/, "");
          buffer = buffer.slice(newlineIndex + 1);
          if (!line) {
            if (eventData.length) {
              try {
                dispatchEventProgress(JSON.parse(eventData.join("\n")));
              } catch {
                // Ignore malformed or non-JSON server-sent events.
              }
              eventData = [];
            }
          } else if (line.startsWith("data:")) {
            eventData.push(line.slice(5).trimStart());
          }
          newlineIndex = buffer.indexOf("\n");
        }
      }
    } catch (error) {
      progressStream.connected = false;
      progressStream.lastError =
        error instanceof Error ? error.message : String(error);
      progressStream.reconnectCount += 1;
    } finally {
      try {
        await reader?.cancel();
      } catch {
        // The response can already be closed while reconnecting.
      }
      reader?.releaseLock();
    }

    await delay(reconnectDelayMs);
    reconnectDelayMs = Math.min(Math.round(reconnectDelayMs * 1.7), 30000);
  }
}

function liveProgress(sessionId) {
  const progress = liveProgressBySession.get(sessionId);
  if (!progress) {
    return {
      source: "OpenCode SSE, best-effort",
      observed: false,
      streamConnected: progressStream.connected,
      streamLastError: progressStream.lastError,
      reconnectCount: progressStream.reconnectCount,
      currentPhase: "unknown",
      reasoningChars: 0,
      textChars: 0,
      toolCalls: 0,
      toolProgressUpdates: 0,
      lastEventType: null,
      lastActivityAt: null,
      secondsSinceLastEvent: null,
      secondsSinceProgress: null,
      lastError: null,
    };
  }

  const now = Date.now();
  return {
    source: "OpenCode SSE, best-effort",
    observed: progress.observed,
    observedSince: progress.observedSince,
    streamConnected: progressStream.connected,
    streamLastError: progressStream.lastError,
    reconnectCount: progressStream.reconnectCount,
    currentPhase: progress.currentPhase,
    reasoningChars: progress.reasoningChars,
    textChars: progress.textChars,
    toolCalls: progress.toolCalls,
    toolProgressUpdates: progress.toolProgressUpdates,
    currentAssistantMessageId: progress.currentAssistantMessageId,
    lastToolStatus: progress.lastToolStatus,
    lastEventType: progress.lastEventType,
    lastActivityAt: progress.lastActivityAt,
    secondsSinceLastEvent:
      progress.lastActivityAt === null
        ? null
        : Math.floor((now - progress.lastActivityAt) / 1000),
    secondsSinceProgress:
      progress.lastProgressAt === null
        ? null
        : Math.floor((now - progress.lastProgressAt) / 1000),
    outcome: progress.outcome,
    interruptionReason: progress.interruptionReason,
    lastError: progress.lastError,
  };
}

async function resolveDirectory(directory) {
  if (!path.isAbsolute(directory)) {
    throw new Error("directory must be an absolute path.");
  }
  const resolved = await fs.realpath(directory);
  const stat = await fs.stat(resolved);
  if (!stat.isDirectory()) {
    throw new Error(`directory is not a directory: ${resolved}`);
  }
  return resolved;
}

function queryRoute(route, values) {
  const query = new URLSearchParams();
  for (const [key, value] of Object.entries(values)) {
    if (value !== undefined && value !== null && value !== "") {
      query.set(key, String(value));
    }
  }
  const suffix = query.size ? `?${query.toString()}` : "";
  return `${route}${suffix}`;
}

async function withDirectoryQueue(directory, operation) {
  const previous = directoryQueues.get(directory) ?? Promise.resolve();
  let release;
  const current = new Promise((resolve) => {
    release = resolve;
  });
  directoryQueues.set(directory, current);
  await previous;
  try {
    return await operation();
  } finally {
    release();
    if (directoryQueues.get(directory) === current) {
      directoryQueues.delete(directory);
    }
  }
}

async function sessionInfo(sessionId) {
  return dataOf(
    await apiRequest(`/api/session/${encodeURIComponent(sessionId)}`),
  );
}

async function messagePage(sessionId, limit = 40) {
  const result = await apiRequest(
    queryRoute(
      `/api/session/${encodeURIComponent(sessionId)}/message`,
      { limit, order: "desc" },
    ),
  );
  return result?.data ?? [];
}

async function sessionInbox(sessionId) {
  const result = await apiRequest(
    `/api/session/${encodeURIComponent(sessionId)}/inbox`,
  );
  return result?.data ?? [];
}

function assistantText(messages) {
  const message = messages.find(
    (item) =>
      item.type === "assistant" &&
      Array.isArray(item.content) &&
      item.content.some((part) => part.type === "text" && part.text),
  );
  if (!message) return "";
  return message.content
    .filter((part) => part.type === "text")
    .map((part) => part.text)
    .join("\n")
    .trim();
}

function isIdleAfterAssistant(messages, promptId) {
  if (messages[0]?.type !== "idle") return false;

  const promptIndex =
    promptId !== undefined && promptId !== null
      ? messages.findIndex(
          (message) => message.type === "user" && message.id === promptId,
        )
      : messages.findIndex((message) => message.type === "user");

  if (promptIndex !== -1) {
    if (
      promptIndex > 1 &&
      messages
        .slice(1, promptIndex)
        .some((message) => message.type === "assistant")
    ) {
      return true;
    }
    if (
      promptIndex >= 1 &&
      ["failed", "interrupted"].includes(messages[0]?.outcome)
    ) {
      return true;
    }
    return false;
  }

  return (
    messages.length >= 40 &&
    !messages.some((message) => message.type === "user") &&
    messages.slice(1).some((message) => message.type === "assistant")
  );
}

function latestError(messages, promptId) {
  const promptIndex =
    promptId !== undefined && promptId !== null
      ? messages.findIndex(
          (message) => message.type === "user" && message.id === promptId,
        )
      : messages.findIndex((message) => message.type === "user");

  const candidates =
    promptIndex !== -1
      ? messages.slice(0, promptIndex)
      : !messages.some((message) => message.type === "user")
        ? messages
        : [];

  const match = candidates.find((message) => message.error);
  return match?.error ?? null;
}

async function childSessions(parentId, depth = 0, visited = new Set()) {
  if (depth >= 8 || visited.has(parentId)) return [];
  visited.add(parentId);

  const result = await apiRequest(
    queryRoute("/api/session", {
      parentID: parentId,
      limit: 100,
      order: "asc",
    }),
  );
  const children = result?.data ?? [];
  const mapped = await Promise.all(
    children.map(async (child) => {
      const [messages, inbox, descendants] = await Promise.all([
        messagePage(child.id, 40),
        sessionInbox(child.id),
        childSessions(child.id, depth + 1, visited),
      ]);
      return {
        id: child.id,
        title: child.title,
        agent: child.agent,
        directory: child.location?.directory,
        lastMessageType: messages[0]?.type ?? null,
        lastAssistantReply: assistantText(messages),
        idleAfterAssistant: isIdleAfterAssistant(messages),
        pendingInboxCount: inbox.length,
        liveProgress: liveProgress(child.id),
        children: descendants,
      };
    }),
  );
  return mapped;
}

function flattenSessions(children, result = []) {
  for (const child of children) {
    result.push(child);
    flattenSessions(child.children, result);
  }
  return result;
}

async function permissionRequests(sessionId) {
  const requests = dataOf(
    await apiRequest(
      `/api/session/${encodeURIComponent(sessionId)}/permission`,
    ),
  );
  return Array.isArray(requests) ? requests : [];
}

async function statusSnapshot(sessionId, promptId, { detail = true } = {}) {
  const [
    activeResponse,
    info,
    messages,
    rootInbox,
    children,
    diffResponse,
    rootPermissions,
  ] =
    await Promise.all([
      apiRequest("/api/session/active"),
      sessionInfo(sessionId),
      messagePage(sessionId),
      sessionInbox(sessionId),
      childSessions(sessionId),
      detail
        ? apiRequest(`/api/session/${encodeURIComponent(sessionId)}/diff`)
        : Promise.resolve(undefined),
      detail ? permissionRequests(sessionId) : Promise.resolve([]),
    ]);
  const activeSessions = dataOf(activeResponse) ?? {};
  const descendants = flattenSessions(children);
  const allSessions = [
    {
      id: sessionId,
      title: info?.title,
      directory: info?.location?.directory,
      active: Boolean(activeSessions[sessionId]),
      lastMessageType: messages[0]?.type ?? null,
      idleAfterAssistant: isIdleAfterAssistant(messages, promptId),
      pendingInboxCount: rootInbox.length,
    },
    ...descendants.map((child) => ({
      ...child,
      active: Boolean(activeSessions[child.id]),
    })),
  ];
  const pendingPermissions = detail
    ? [
        ...rootPermissions.map((request) => ({
          sessionId,
          ...request,
        })),
      ]
    : [];
  if (detail) {
    for (const child of descendants) {
      const requests = await permissionRequests(child.id);
      pendingPermissions.push(
        ...requests.map((request) => ({ sessionId: child.id, ...request })),
      );
    }
  }
  const finalIdle =
    !allSessions[0].active &&
    rootInbox.length === 0 &&
    allSessions[0].idleAfterAssistant &&
    allSessions.slice(1).every(
      (session) =>
        !session.active &&
        session.idleAfterAssistant &&
        session.pendingInboxCount === 0,
    );
  const idleMessage = messages.find((message) => message.type === "idle");
  const changedFiles = detail ? dataOf(diffResponse) ?? [] : [];
  const progress = liveProgress(sessionId);

  return {
    sessionId,
    title: info?.title,
    directory: info?.location?.directory,
    detail,
    state: finalIdle
      ? idleMessage?.outcome === "failed"
        ? "failed"
        : idleMessage?.outcome === "interrupted"
          ? "interrupted"
          : "complete"
      : allSessions.some((session) => session.active)
        ? "running"
        : "waiting",
    active: allSessions.some((session) => session.active),
    lastMessageType: messages[0]?.type ?? null,
    lastAssistantReply: assistantText(messages),
    liveProgress: progress,
    lastError: latestError(messages, promptId) ?? progress.lastError ?? null,
    pendingInbox: rootInbox,
    childSessions: children,
    pendingPermissions,
    changedFiles: changedFiles.map((file) => ({
      file: file.file,
      status: file.status,
      additions: file.additions,
      deletions: file.deletions,
    })),
  };
}

async function waitForStatus(sessionId, waitSeconds, promptId) {
  const deadline = Date.now() + waitSeconds * 1000;
  let snapshot;
  do {
    snapshot = await statusSnapshot(sessionId, promptId);
    if (
      ["complete", "failed", "interrupted"].includes(snapshot.state) ||
      Date.now() >= deadline
    ) {
      return snapshot;
    }
    await delay(Math.min(1000, Math.max(0, deadline - Date.now())));
  } while (Date.now() < deadline);
  return snapshot;
}

function currentTaskPromptId(task) {
  return task.report?.fixPromptId || task.promptId;
}

function summarizeSnapshot(snapshot) {
  return {
    state: snapshot.state,
    lastMessageType: snapshot.lastMessageType ?? null,
    lastAssistantReply: (snapshot.lastAssistantReply ?? "").slice(0, 4000),
    lastError: snapshot.lastError ?? null,
    changedFileCount: (snapshot.changedFiles ?? []).length,
    changedFiles: (snapshot.changedFiles ?? [])
      .slice(0, 50)
      .map((file) => ({
        file: file.file,
        status: file.status,
        additions: file.additions,
        deletions: file.deletions,
      })),
    checkedAt: new Date().toISOString(),
  };
}

function newBridgeTask({
  taskId,
  originConversationId,
  sessionId,
  directory,
  task,
  acceptance,
  model,
  agent,
  subagents,
  waitSeconds,
}) {
  const now = new Date().toISOString();
  return {
    id: taskId,
    createdAt: now,
    updatedAt: now,
    originConversationId,
    originProjectId: process.env.ANTIGRAVITY_PROJECT_ID ?? null,
    sessionId,
    promptId: null,
    directory,
    task,
    acceptance: acceptance ?? null,
    dispatch: {
      waitSeconds,
      model: model ?? null,
      agent: agent ?? null,
      subagents,
      startedAt: now,
      returnedAt: null,
    },
    state: "dispatching",
    terminalAt: null,
    lastCheckAt: null,
    checkCount: 0,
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
  };
}

async function discoverAgentApiEnvironment() {
  const now = Date.now();
  if (agentApiCache && now - agentApiCache.discoveredAt < 60 * 1000) {
    return agentApiCache;
  }

  let address = process.env.ANTIGRAVITY_LS_ADDRESS;
  let csrf = process.env.ANTIGRAVITY_CSRF_TOKEN;

  if (!address || !csrf) {
    const appDataDir =
      process.env.ANTIGRAVITY_APP_DATA_DIR ||
      path.join(process.env.HOME ?? "", ".gemini/antigravity");
    const daemonDir = path.join(appDataDir, "daemon");
    let daemonFiles = [];
    try {
      daemonFiles = await fs.readdir(daemonDir);
    } catch {
      // The daemon directory is optional; fall back to process inspection.
    }
    const candidates = [];
    for (const file of daemonFiles) {
      if (!/^hub_\d+\.json$/.test(file)) continue;
      try {
        const fullPath = path.join(daemonDir, file);
        const [daemon, stat] = await Promise.all([
          fs.readFile(fullPath, "utf8"),
          fs.stat(fullPath),
        ]);
        const parsed = JSON.parse(daemon);
        if (!parsed.httpPort || !parsed.csrfToken) continue;
        if (parsed.pid) {
          try {
            process.kill(parsed.pid, 0);
          } catch {
            continue;
          }
        }
        candidates.push({
          address: `localhost:${parsed.httpPort}`,
          csrf: parsed.csrfToken,
          modifiedAt: stat.mtimeMs,
          parentMatch: parsed.pid === process.ppid,
        });
      } catch {
        // Ignore an unreadable or partially written hub file.
      }
    }
    candidates.sort(
      (left, right) =>
        Number(right.parentMatch) - Number(left.parentMatch) ||
        right.modifiedAt - left.modifiedAt,
    );
    if (candidates.length) {
      address = candidates[0].address;
      csrf = candidates[0].csrf;
    }
  }

  if (!address || !csrf) {
    let psOutput;
    try {
      const result = await execFileAsync("ps", ["eww", "-ax"], {
        maxBuffer: 32 * 1024 * 1024,
        timeout: 15000,
      });
      psOutput = result.stdout;
    } catch (error) {
      throw new Error(
        `Cannot inspect Antigravity processes to find the language server: ${error.message}`,
      );
    }

    for (const line of psOutput.split("\n")) {
      if (
        !line.includes("ANTIGRAVITY_LS_ADDRESS=") ||
        !line.includes("ANTIGRAVITY_CSRF_TOKEN=")
      ) {
        continue;
      }
      const addressMatch = line.match(/ANTIGRAVITY_LS_ADDRESS=([^\s]+)/);
      const csrfMatch = line.match(/ANTIGRAVITY_CSRF_TOKEN=([^\s]+)/);
      if (addressMatch && csrfMatch) {
        address = addressMatch[1];
        csrf = csrfMatch[1];
        break;
      }
    }
  }

  if (!address || !csrf) {
    throw new Error(
      "Cannot find ANTIGRAVITY_LS_ADDRESS and ANTIGRAVITY_CSRF_TOKEN. Set them in the bridge environment or run Antigravity.",
    );
  }

  let command;
  let argsPrefix;
  if (process.env.ANTIGRAVITY_AGENTAPI_EXE) {
    command = process.env.ANTIGRAVITY_AGENTAPI_EXE;
    argsPrefix = ["agentapi"];
  } else {
    const appDataDir =
      process.env.ANTIGRAVITY_APP_DATA_DIR ||
      path.join(process.env.HOME ?? "", ".gemini/antigravity");
    command = path.join(appDataDir, "bin/agentapi");
    argsPrefix = [];
    try {
      await fs.access(command);
    } catch {
      command = "agentapi";
    }
  }

  agentApiCache = {
    discoveredAt: now,
    address,
    csrf,
    command,
    argsPrefix,
  };
  return agentApiCache;
}

async function invokeAgentApi(config, args, { conversationId, projectId } = {}) {
  const env = {
    ...process.env,
    ANTIGRAVITY_LS_ADDRESS: config.address,
    ANTIGRAVITY_CSRF_TOKEN: config.csrf,
  };
  if (projectId) {
    env.ANTIGRAVITY_PROJECT_ID = projectId;
  } else if (conversationId) {
    delete env.ANTIGRAVITY_PROJECT_ID;
  }
  if (conversationId) {
    env.ANTIGRAVITY_CONVERSATION_ID = conversationId;
    env.ANTIGRAVITY_SOURCE_METADATA = JSON.stringify({
      sidecar: { sidecarId: "opencode-bridge/verifier" },
    });
  }

  let stdout;
  try {
    const result = await execFileAsync(
      config.command,
      [...config.argsPrefix, ...args],
      {
        env,
        timeout: 20000,
        maxBuffer: 10 * 1024 * 1024,
      },
    );
    stdout = result.stdout;
  } catch (error) {
    const detail = String(error.stderr ?? "").trim().slice(0, 500);
    throw new Error(
      `agentapi ${args[0]} failed: ${error.message}${detail ? `: ${detail}` : ""}`,
    );
  }

  const trimmed = stdout.trim();
  if (!trimmed) return {};
  try {
    return JSON.parse(trimmed);
  } catch {
    throw new Error(
      `agentapi ${args[0]} returned non-JSON output: ${trimmed.slice(0, 300)}`,
    );
  }
}

async function validateOriginConversation(config, conversationId) {
  const result = await invokeAgentApi(config, [
    "get-conversation-metadata",
    conversationId,
  ]);
  if (result?.error) {
    const detail =
      typeof result.error === "string"
        ? result.error
        : JSON.stringify(result.error);
    if (/not[_ ]?found/i.test(detail)) {
      const error = new Error(
        `Origin conversation not found: ${conversationId}`,
      );
      error.code = "ORIGIN_NOT_FOUND";
      throw error;
    }
    throw new Error(`Cannot read origin conversation: ${detail}`);
  }
  if (!result?.response?.conversationMetadata) {
    throw new Error(
      `Origin conversation returned no metadata: ${conversationId}`,
    );
  }
  return result.response.conversationMetadata.metadata;
}

async function sendVerificationMessage(conversationId, content) {
  const config = await discoverAgentApiEnvironment();
  const metadata = await validateOriginConversation(config, conversationId);
  const projectId = metadata?.projectId || undefined;

  if (triggerMode === "agent") {
    const result = await invokeAgentApi(config, [
      "send-message",
      conversationId,
      content,
    ]);
    if (result?.error) throw new Error(String(result.error));
    return "agent";
  }

  try {
    const result = await invokeAgentApi(
      config,
      ["send-message", "--as-user", conversationId, content],
      { conversationId, projectId },
    );
    if (result?.error) throw new Error(String(result.error));
    return "user";
  } catch (error) {
    if (!/as-user|sidecar/i.test(error.message)) throw error;
    logEvent(
      "Sidecar user-message trigger is unavailable; falling back to an agent message",
      { error: error.message },
    );
    const result = await invokeAgentApi(config, [
      "send-message",
      conversationId,
      content,
    ]);
    if (result?.error) throw new Error(String(result.error));
    return "agent";
  }
}

async function triggerVerification(
  taskId,
  { recovery = false, reason = "poll" } = {},
) {
  await taskStore.ready();
  const task = taskStore.get(taskId);
  if (!task || !task.originConversationId) return;

  const claim = await taskStore.claimForTrigger(taskId, { recovery });
  if (!claim.claimed) {
    debugLog("verification trigger not claimed", {
      taskId,
      reason: claim.reason,
      triggerReason: reason,
    });
    return;
  }

  try {
    const transport = await sendVerificationMessage(
      task.originConversationId,
      buildVerificationMessage(claim.task, { recovery: claim.recovery }),
    );
    await taskStore.markTriggered(taskId, { transport });
    logEvent("verification requested", {
      taskId,
      originConversationId: task.originConversationId,
      sessionId: task.sessionId,
      transport,
      triggerReason: reason,
    });
  } catch (error) {
    const unrecoverable = error.code === "ORIGIN_NOT_FOUND";
    agentApiCache = null;
    await taskStore.markTriggerFailure(taskId, error.message, {
      unrecoverable,
    });
    logEvent("verification trigger failed", {
      taskId,
      error: error.message,
      unrecoverable,
    });
  }
}

async function checkTask(taskId, reason = "poll") {
  if (taskCheckInFlight.has(taskId)) {
    taskCheckPending.add(taskId);
    return;
  }
  taskCheckInFlight.add(taskId);
  try {
    await taskStore.ready();
    const task = taskStore.get(taskId);
    if (!task) return;
    const wasInline = task.report.status === "inline";

    if (isTerminalState(task.state)) {
      const reconcile =
        reason === "startup" &&
        ["pending", "inline", "error"].includes(task.report.status);
      if (!reconcile) {
        await triggerVerification(taskId, {
          recovery: task.report.status === "requested",
          reason,
        });
        return;
      }
    }
    if (!task.dispatch?.returnedAt) return;

    let snapshot;
    try {
      snapshot = await statusSnapshot(
        task.sessionId,
        currentTaskPromptId(task),
        { detail: false },
      );
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      if (/HTTP 404/i.test(message)) {
        await taskStore.update(taskId, (record) => {
          const now = new Date().toISOString();
          record.state = "missing";
          record.terminalAt = now;
          record.lastCheckAt = now;
          record.checkCount += 1;
          record.lastError = message;
          if (["pending", "error", "inline"].includes(record.report.status)) {
            record.report.status = "pending";
          }
        });
        logEvent("OpenCode session is missing", {
          taskId,
          sessionId: task.sessionId,
          error: message,
        });
        await triggerVerification(taskId, { reason });
      } else {
        await taskStore.update(taskId, (record) => {
          record.lastCheckAt = new Date().toISOString();
          record.lastError = message;
        });
        debugLog("task check failed", { taskId, error: message });
      }
      return;
    }

    const terminal = isTerminalState(snapshot.state);
    await taskStore.update(taskId, (record) => {
      const now = new Date().toISOString();
      record.lastCheckAt = now;
      record.checkCount += 1;
      record.lastError = snapshot.lastError ?? null;
      const summary = summarizeSnapshot(snapshot);
      if (!snapshot.detail && record.lastStatus) {
        summary.changedFileCount = record.lastStatus.changedFileCount ?? 0;
        summary.changedFiles = record.lastStatus.changedFiles ?? [];
      }
      record.lastStatus = summary;
      if (terminal) {
        if (!isTerminalState(record.state)) {
          record.state = snapshot.state;
          record.terminalAt = now;
        } else if (record.state !== snapshot.state) {
          record.state = snapshot.state;
        }
        if (["pending", "error", "inline"].includes(record.report.status)) {
          record.report.status = "pending";
        }
      } else if (isTerminalState(record.state)) {
        record.state = snapshot.state;
        record.terminalAt = null;
        record.report.status = "pending";
        record.report.inlineAt = null;
        record.report.nextAttemptAt = null;
      }
    });

    if (terminal) {
      logEvent("OpenCode task reached terminal state", {
        taskId,
        sessionId: task.sessionId,
        state: snapshot.state,
        triggerReason: reason,
      });
      await triggerVerification(taskId, {
        recovery: reason === "startup" && wasInline,
        reason,
      });
    }
  } finally {
    taskCheckInFlight.delete(taskId);
    if (taskCheckPending.delete(taskId)) {
      const timer = setTimeout(() => {
        runInBackground(checkTask(taskId, "retry"), "task retry failed", {
          taskId,
        });
      }, 1000);
      timer.unref?.();
    }
  }
}

const taskCheckTimers = new Map();

function scheduleTaskCheck(sessionId) {
  if (!sessionId) return;
  const existing = taskCheckTimers.get(sessionId);
  if (existing) clearTimeout(existing);
  const timer = setTimeout(() => {
    taskCheckTimers.delete(sessionId);
    runInBackground(
      checkTasksForSession(sessionId),
      "task event check failed",
      { sessionId },
    );
  }, 2000);
  timer.unref?.();
  taskCheckTimers.set(sessionId, timer);
}

async function checkTasksForSession(sessionId) {
  await taskStore.ready();
  const tasks = taskStore
    .list({ status: "all", limit: 500 })
    .filter((task) => task.sessionId === sessionId);
  for (const task of tasks) {
    if (!isTerminalState(task.state)) {
      await checkTask(task.id, "sse");
    } else if (
      !["reported", "skipped", "unrecoverable"].includes(task.report.status)
    ) {
      await triggerVerification(task.id, {
        recovery: task.report.status === "requested",
        reason: "sse",
      });
    }
  }
}

function pendingReportDue(task) {
  if (["requested", "triggering", "reported", "skipped", "unrecoverable"].includes(task.report.status)) {
    return false;
  }
  if (
    task.report.nextAttemptAt &&
    Date.parse(task.report.nextAttemptAt) > Date.now()
  ) {
    return false;
  }
  if (task.report.status === "inline") {
    const inlineAt = Date.parse(task.report.inlineAt ?? task.updatedAt);
    if (Date.now() - inlineAt < INLINE_TRIGGER_GRACE_MS) return false;
  }
  return true;
}

async function pollTasks() {
  await taskStore.ready();
  for (const task of taskStore.list({ status: "active", limit: 200 })) {
    await checkTask(task.id, "poll");
  }
  for (const task of taskStore.list({ status: "pending_report", limit: 200 })) {
    if (!pendingReportDue(task)) continue;
    await triggerVerification(task.id, {
      recovery: task.report.status === "inline" || task.report.status === "requested",
      reason: "poll",
    });
  }
}

async function taskPollLoop() {
  while (true) {
    await delay(taskPollIntervalMs);
    try {
      await pollTasks();
    } catch (error) {
      logEvent("task poll failed", {
        error: error instanceof Error ? error.message : String(error),
      });
    }
  }
}

async function startTaskRuntime() {
  if (taskRuntimeStarted) return;
  taskRuntimeStarted = true;
  try {
    await taskStore.ready();
    await taskStore.resetStaleTriggering();
    await taskStore.prune();

    for (const task of taskStore.list({ status: "all", limit: 500 })) {
      if (task.dispatch?.returnedAt) continue;
      await taskStore.update(task.id, (record) => {
        const now = new Date().toISOString();
        record.dispatch.returnedAt = now;
        record.dispatch.recoveredAt = now;
        if (record.state === "dispatching") record.state = "running";
      });
    }

    for (const task of taskStore.list({ status: "all", limit: 500 })) {
      if (task.report.status !== "error" || !task.report.nextAttemptAt) {
        continue;
      }
      await taskStore.update(task.id, (record) => {
        record.report.nextAttemptAt = null;
      });
    }

    for (const task of taskStore.list({ status: "active", limit: 200 })) {
      runInBackground(checkTask(task.id, "startup"), "startup task check failed", {
        taskId: task.id,
      });
    }

    for (const task of taskStore.list({ status: "pending_report", limit: 200 })) {
      runInBackground(checkTask(task.id, "startup"), "startup task check failed", {
        taskId: task.id,
      });
    }

    runInBackground(taskPollLoop(), "task poll loop failed", {});
    logEvent("task runtime started", {
      file: taskStore.file,
      taskCount: taskStore.list({ status: "all", limit: 500 }).length,
      pollIntervalMs: taskPollIntervalMs,
      triggerMode,
    });
  } catch (error) {
    logEvent("task runtime failed to start", {
      error: error instanceof Error ? error.message : String(error),
    });
  }
}

async function ensureDirectoryNotBusy(directory, exceptSessionId) {
  const activeSessions = dataOf(await apiRequest("/api/session/active")) ?? {};
  const activeIds = Object.keys(activeSessions).filter(
    (id) => id !== exceptSessionId,
  );
  const sessions = await Promise.all(
    activeIds.map(async (id) => {
      try {
        return await sessionInfo(id);
      } catch {
        return null;
      }
    }),
  );
  const conflicting = sessions.filter(
    (session) => session?.location?.directory === directory,
  );
  if (conflicting.length) {
    throw new Error(
      `Another OpenCode session is active in ${directory}: ${conflicting
        .map((session) => `${session.title ?? session.id} (${session.id})`)
        .join(", ")}`,
    );
  }
}

async function listAgents(directory) {
  const result = await apiRequest(
    queryRoute("/api/agent", { "location[directory]": directory }),
  );
  return result?.data ?? [];
}

async function listModels(directory) {
  const result = await apiRequest(
    queryRoute("/api/model", { "location[directory]": directory }),
  );
  return result?.data ?? [];
}

async function resolveModelSelection(directory, model, variant, fallbackModel) {
  let selected = model;
  if (!selected && variant) selected = fallbackModel;
  if (!selected && variant) {
    const response = await apiRequest(
      queryRoute("/api/model/default", {
        "location[directory]": directory,
      }),
    );
    selected = dataOf(response);
  }
  if (!selected) return undefined;

  const availableModels = await listModels(directory);
  const definition = availableModels.find(
    (item) =>
      item.providerID === selected.providerID && item.id === selected.id,
  );
  if (!definition || definition.enabled === false) {
    throw new Error(
      `Model is not enabled for ${directory}: ${selected.providerID}/${selected.id}`,
    );
  }
  if (
    variant &&
    !(definition.variants ?? []).some((item) => item.id === variant)
  ) {
    throw new Error(
      `Variant ${variant} is not supported by ${selected.providerID}/${selected.id}.`,
    );
  }

  return {
    providerID: selected.providerID,
    id: selected.id,
    ...(variant ? { variant } : {}),
  };
}

async function validatePrimaryAgent(directory, agent) {
  if (!agent) return undefined;
  const agents = await listAgents(directory);
  const selected = agents.find((item) => item.id === agent);
  if (!selected || selected.mode !== "primary" || selected.hidden) {
    throw new Error(`Primary agent is unavailable: ${agent}`);
  }
  return selected.id;
}

async function validateSubagents(directory, subagents) {
  if (!subagents.length) return [];
  const available = await listAgents(directory);
  const byId = new Map(available.map((item) => [item.id, item]));
  return subagents.map((name) => {
    const selected = byId.get(name);
    if (!selected || selected.mode !== "subagent" || selected.hidden) {
      throw new Error(`Subagent is unavailable: ${name}`);
    }
    return { name };
  });
}

function sameModel(left, right) {
  return (
    left?.providerID === right?.providerID &&
    left?.id === right?.id &&
    left?.variant === right?.variant
  );
}

async function switchSessionModel(sessionId, model) {
  await apiRequest(
    `/api/session/${encodeURIComponent(sessionId)}/model`,
    { method: "POST", body: { model } },
  );
}

async function switchSessionAgent(sessionId, agent) {
  await apiRequest(
    `/api/session/${encodeURIComponent(sessionId)}/agent`,
    { method: "POST", body: { agent } },
  );
}

async function applySessionSettings(sessionId, current, model, agent) {
  const changeModel = model && !sameModel(model, current.model);
  const changeAgent = agent && agent !== current.agent;
  let modelAttempted = false;
  let agentAttempted = false;

  try {
    if (changeModel) {
      modelAttempted = true;
      await switchSessionModel(sessionId, model);
    }
    if (changeAgent) {
      agentAttempted = true;
      await switchSessionAgent(sessionId, agent);
    }
  } catch (error) {
    const rollbackErrors = [];
    if (agentAttempted) {
      if (current.agent) {
        try {
          await switchSessionAgent(sessionId, current.agent);
        } catch (rollbackError) {
          rollbackErrors.push(`agent rollback failed: ${rollbackError.message}`);
        }
      } else {
        rollbackErrors.push("agent rollback unavailable because the prior agent is unknown");
      }
    }
    if (modelAttempted) {
      if (current.model) {
        try {
          await switchSessionModel(sessionId, current.model);
        } catch (rollbackError) {
          rollbackErrors.push(`model rollback failed: ${rollbackError.message}`);
        }
      } else {
        rollbackErrors.push("model rollback unavailable because the prior model is unknown");
      }
    }
    if (rollbackErrors.length) {
      throw new Error(
        `Session settings update failed: ${error.message}. ${rollbackErrors.join("; ")}`,
      );
    }
    throw error;
  }
}

function registerTool(name, description, schema, handler) {
  server.registerTool(
    name,
    { description, inputSchema: schema },
    async (args) => {
      try {
        return toolResult(await handler(args));
      } catch (error) {
        return toolError(error);
      }
    },
  );
}

const modelSchema = z
  .object({
    providerID: z.string().min(1),
    id: z.string().min(1),
  })
  .strict();

registerTool(
  "oc_dispatch",
  "Create or resume an OpenCode desktop session, apply the requested model and agent, send a task, and wait up to 30 seconds for a final idle message. New sessions use build by default and are titled with an [agy] prefix. Pass origin_conversation_id (normally the value of $ANTIGRAVITY_CONVERSATION_ID from the agent shell) and acceptance to persist the task and wake this conversation with its terminal verification request. If the returned state is complete, failed, interrupted, or missing, verify it in this same turn and call oc_task_report after reporting. Returns best-effort live reasoning, text, and tool progress; a blank final-text field during reasoning is not a reason to interrupt.",
  {
    directory: z.string().min(1),
    task: z.string().min(1),
    model: modelSchema.optional(),
    variant: z.string().min(1).optional(),
    agent: z.string().min(1).optional(),
    subagents: z.array(z.string().min(1)).default([]),
    session_id: z.string().min(1).optional(),
    wait_seconds: z.number().int().min(0).max(45).default(30),
    origin_conversation_id: z.string().min(1).optional(),
    acceptance: z.string().min(1).optional(),
  },
  async ({
    directory,
    task,
    model,
    variant,
    agent,
    subagents,
    session_id,
    wait_seconds,
    origin_conversation_id,
    acceptance,
  }) => {
    const resolvedDirectory = await resolveDirectory(directory);
    const originConversationId = origin_conversation_id?.trim() || undefined;
    if (
      originConversationId &&
      /^\$|^ANTIGRAVITY_CONVERSATION_ID$/i.test(originConversationId)
    ) {
      throw new Error(
        "origin_conversation_id must be the expanded conversation ID value, not the environment variable name. Read ANTIGRAVITY_CONVERSATION_ID from the agent shell and pass its value.",
      );
    }
    await taskStore.ready();

    return withDirectoryQueue(resolvedDirectory, async () => {
      let sessionId = session_id;
      let existing;
      if (sessionId) {
        existing = await sessionInfo(sessionId);
        if (existing?.location?.directory !== resolvedDirectory) {
          throw new Error(
            `Session ${sessionId} belongs to ${existing?.location?.directory}, not ${resolvedDirectory}.`,
          );
        }
        const unreported = taskStore
          .list({ status: "all", limit: 500 })
          .filter(
            (item) =>
              item.sessionId === sessionId &&
              !["reported", "skipped", "unrecoverable"].includes(
                item.report.status,
              ),
          );
        if (unreported.length) {
          throw new Error(
            `Session ${sessionId} still has unreported bridge tasks: ${unreported
              .map((item) => item.id)
              .join(", ")}. Finish verification and call oc_task_report, or dispatch to a new session.`,
          );
        }
      }

      const selectedModel = await resolveModelSelection(
        resolvedDirectory,
        model,
        variant,
        existing?.model,
      );
      const selectedAgent = await validatePrimaryAgent(
        resolvedDirectory,
        agent ?? existing?.agent ?? "build",
      );
      const agents = await validateSubagents(resolvedDirectory, subagents);

      await ensureDirectoryNotBusy(resolvedDirectory, sessionId);

      if (!sessionId) {
        const title = `[agy] ${task.replace(/\s+/g, " ").trim().slice(0, 100)}`;
        const created = dataOf(
          await apiRequest("/api/session", {
            method: "POST",
            body: {
              title,
              location: { directory: resolvedDirectory },
              ...(selectedAgent ? { agent: selectedAgent } : {}),
              ...(selectedModel ? { model: selectedModel } : {}),
            },
          }),
        );
        sessionId = created.id;
      } else if (selectedModel || selectedAgent) {
        await applySessionSettings(
          sessionId,
          existing,
          selectedModel,
          selectedAgent,
        );
      }

      const taskId = originConversationId ? createTaskId() : null;
      if (taskId) {
        await taskStore.create(
          newBridgeTask({
            taskId,
            originConversationId,
            sessionId,
            directory: resolvedDirectory,
            task,
            acceptance,
            model: selectedModel,
            agent: selectedAgent,
            subagents,
            waitSeconds: wait_seconds,
          }),
        );
      }

      let prompt;
      try {
        prompt = dataOf(await apiRequest(
          `/api/session/${encodeURIComponent(sessionId)}/prompt`,
          {
            method: "POST",
            body: {
              text: subagents.length
                ? `${subagents.map((name) => `@${name}`).join(" ")}\n\n${task}`
                : task,
              ...(agents.length ? { agents } : {}),
            },
          },
        ));
      } catch (error) {
        if (taskId) await taskStore.remove(taskId);
        throw error;
      }

      if (taskId) {
        await taskStore.update(taskId, (record) => {
          record.promptId = prompt?.id ?? null;
          record.state = "running";
          record.lastCheckAt = new Date().toISOString();
        });
      }

      let snapshot;
      try {
        snapshot = await waitForStatus(sessionId, wait_seconds, prompt?.id);
      } catch (error) {
        if (taskId) {
          await taskStore.update(taskId, (record) => {
            const now = new Date().toISOString();
            record.dispatch.returnedAt = now;
            record.dispatch.statusError = error.message;
            record.lastError = error.message;
            record.lastCheckAt = now;
          });
        }
        throw new Error(
          taskId
            ? `Task ${taskId} was sent to OpenCode, but the status check failed: ${error.message}. The bridge will keep monitoring session ${sessionId} and report in this conversation.`
            : error.message,
        );
      }

      if (!taskId) return snapshot;

      const updated = await taskStore.update(taskId, (record) => {
        const now = new Date().toISOString();
        record.dispatch.returnedAt = now;
        record.checkCount += 1;
        record.lastCheckAt = now;
        record.lastStatus = summarizeSnapshot(snapshot);
        if (isTerminalState(snapshot.state)) {
          record.state = snapshot.state;
          record.terminalAt = now;
          record.report.status = "inline";
          record.report.inlineAt = now;
        } else if (record.report.status !== "reported") {
          record.report.status = "pending";
        }
      });

      return { ...snapshot, bridgeTask: publicTask(updated) };
    });
  },
);

registerTool(
  "oc_status",
  "Check authoritative OpenCode session state plus best-effort live SSE reasoning/text/tool progress, nested subagents, inbox, permissions, latest reply, and changed files. Pass task_id to inspect a persisted bridge task and use its current prompt (the fix prompt after oc_task_fix). Each call waits at most 45 seconds. Empty lastAssistantReply is normal while reasoning is in progress. Do not query SQLite or interrupt solely because final text is empty or database rows have not changed.",
  {
    session_id: z.string().min(1).optional(),
    task_id: z.string().min(1).optional(),
    wait_seconds: z.number().int().min(0).max(45).default(30),
  },
  async ({ session_id, task_id, wait_seconds }) => {
    await taskStore.ready();
    const task = task_id ? taskStore.get(task_id) : undefined;
    if (task_id && !task) {
      throw new Error(`Task not found: ${task_id}`);
    }
    const sessionId = task?.sessionId ?? session_id;
    if (!sessionId) {
      throw new Error("Provide session_id or task_id.");
    }
    if (task && session_id && session_id !== task.sessionId) {
      throw new Error(
        `Task ${task_id} belongs to OpenCode session ${task.sessionId}, not ${session_id}.`,
      );
    }
    const snapshot = await waitForStatus(
      sessionId,
      wait_seconds,
      task ? currentTaskPromptId(task) : undefined,
    );
    return task ? { ...snapshot, bridgeTask: publicTask(task) } : snapshot;
  },
);

registerTool(
  "oc_task_list",
  "List persisted OpenCode dispatch tasks tracked by the bridge. active means still running in OpenCode; pending_report means terminal but not yet verified/reported in the originating conversation.",
  {
    status: z
      .enum(["active", "pending_report", "reported", "all"])
      .default("active"),
    limit: z.number().int().min(1).max(200).default(50),
  },
  async ({ status, limit }) => {
    await taskStore.ready();
    return taskStore.list({ status, limit }).map(publicTask);
  },
);

registerTool(
  "oc_task_get",
  "Read one persisted bridge task, including its acceptance criteria, terminal status, report status, trigger count, and the OpenCode deep link.",
  { task_id: z.string().min(1) },
  async ({ task_id }) => {
    await taskStore.ready();
    const task = taskStore.get(task_id);
    if (!task) throw new Error(`Task not found: ${task_id}`);
    return { ...task, sessionLink: sessionLink(task.sessionId) };
  },
);

registerTool(
  "oc_task_report",
  "Record the final verification conclusion for a bridge task in the originating Antigravity conversation. Call this after reporting passed, failed, interrupted, or unrecoverable. Also records whether one automatic fix was attempted. Repeated calls are idempotent; the first report wins.",
  {
    task_id: z.string().min(1),
    outcome: z.enum(["passed", "failed", "interrupted", "unrecoverable"]),
    summary: z.string().min(1),
    evidence: z.array(z.string()).default([]),
    fix_attempted: z.boolean().default(false),
  },
  async ({ task_id, outcome, summary, evidence, fix_attempted }) => {
    await taskStore.ready();
    const task = taskStore.get(task_id);
    if (!task) throw new Error(`Task not found: ${task_id}`);
    const result = await taskStore.markReported(task_id, {
      outcome,
      summary,
      evidence,
      fixAttempted: fix_attempted,
    });
    logEvent("verification reported", {
      taskId: task_id,
      outcome,
      fixAttempted: fix_attempted,
      alreadyReported: result.alreadyReported,
    });
    return {
      ...publicTask(result.task),
      alreadyReported: result.alreadyReported,
      outcome: result.task.report.outcome,
      summary: result.task.report.summary,
    };
  },
);

registerTool(
  "oc_task_fix",
  "Send the single allowed automatic repair instruction after a completed OpenCode task fails its first acceptance verification. Refuses a second fix and refuses failed, interrupted, missing, or already reported tasks. A delivery error still consumes the single attempt; do not retry after an error. After sending, wait with oc_status, re-verify against the original acceptance criteria, and report with oc_task_report.",
  {
    task_id: z.string().min(1),
    text: z.string().min(1),
  },
  async ({ task_id, text }) => {
    await taskStore.ready();
    const task = taskStore.get(task_id);
    if (!task) throw new Error(`Task not found: ${task_id}`);

    const claim = await taskStore.claimFix(task_id);
    if (!claim.claimed) {
      if (claim.reason === "already_fixed") {
        throw new Error(
          `Task ${task_id} already used its one automatic fix. Re-verify the current result and call oc_task_report instead of fixing again.`,
        );
      }
      throw new Error(
        `Task ${task_id} cannot be fixed now (${claim.reason}). Check its state with oc_task_get.`,
      );
    }

    let prompt;
    try {
      prompt = dataOf(await apiRequest(
        `/api/session/${encodeURIComponent(task.sessionId)}/prompt`,
        { method: "POST", body: { text, delivery: "steer" } },
      ));
    } catch (error) {
      await taskStore.recordFixFailure(task_id, error.message);
      throw error;
    }

    const updated = await taskStore.update(task_id, (record) => {
      const now = new Date().toISOString();
      record.report.fixPromptId = prompt?.id ?? null;
      record.report.fixSentAt = now;
      record.report.fixError = null;
      record.report.status = "requested";
      record.report.requestedAt = record.report.requestedAt ?? now;
      record.state = "running";
      record.terminalAt = null;
      record.lastError = null;
      record.lastCheckAt = now;
    });
    logEvent("automatic fix requested", {
      taskId: task_id,
      sessionId: task.sessionId,
      promptId: prompt?.id ?? null,
    });
    return {
      ...publicTask(updated),
      fixPromptId: prompt?.id ?? null,
      message: "Fix sent. Wait with oc_status, then re-verify and call oc_task_report.",
    };
  },
);

registerTool(
  "oc_reply",
  "Send a follow-up instruction to an OpenCode session using steer or queue delivery.",
  {
    session_id: z.string().min(1),
    text: z.string().min(1),
    delivery: z.enum(["steer", "queue"]).default("steer"),
  },
  async ({ session_id, text, delivery }) => {
    const result = await apiRequest(
      `/api/session/${encodeURIComponent(session_id)}/prompt`,
      { method: "POST", body: { text, delivery } },
    );
    return dataOf(result);
  },
);

registerTool(
  "oc_set",
  "Change the model, reasoning variant, or primary agent for an OpenCode session.",
  {
    session_id: z.string().min(1),
    model: modelSchema.optional(),
    variant: z.string().min(1).optional(),
    agent: z.string().min(1).optional(),
  },
  async ({ session_id, model, variant, agent }) => {
    if (!model && !variant && !agent) {
      throw new Error("Provide at least one of model, variant, or agent.");
    }
    const current = await sessionInfo(session_id);
    const selectedModel = model || variant
      ? await resolveModelSelection(
          current.location?.directory,
          model,
          variant ?? (model ? undefined : current.model?.variant),
          current.model,
        )
      : undefined;
    const selectedAgent = await validatePrimaryAgent(
      current.location?.directory,
      agent,
    );
    await applySessionSettings(
      session_id,
      current,
      selectedModel,
      selectedAgent,
    );
    return sessionInfo(session_id);
  },
);

registerTool(
  "oc_permissions",
  "List pending OpenCode permission requests for a session and all nested subagent sessions.",
  { session_id: z.string().min(1) },
  async ({ session_id }) => {
    const children = await childSessions(session_id);
    const sessions = [session_id, ...flattenSessions(children).map((item) => item.id)];
    const result = await Promise.all(
      sessions.map(async (id) => ({
        sessionId: id,
        requests: await permissionRequests(id),
      })),
    );
    return result.filter((item) => item.requests.length);
  },
);

registerTool(
  "oc_approve",
  "Reply to a pending OpenCode permission request with once, always, or reject.",
  {
    session_id: z.string().min(1),
    request_id: z.string().min(1),
    decision: z.enum(["once", "always", "reject"]),
  },
  async ({ session_id, request_id, decision }) => {
    const children = await childSessions(session_id);
    const sessionIds = [session_id, ...flattenSessions(children).map((item) => item.id)];
    const requests = await Promise.all(
      sessionIds.map(async (id) => ({
        id,
        requests: await permissionRequests(id),
      })),
    );
    const owner = requests.find((entry) =>
      entry.requests.some((request) => request.id === request_id),
    );
    if (!owner) {
      throw new Error(`Permission request not found: ${request_id}`);
    }
    await apiRequest(
      `/api/session/${encodeURIComponent(owner.id)}/permission/${encodeURIComponent(request_id)}/reply`,
      { method: "POST", body: { decision } },
    );
    return { sessionId: owner.id, requestId: request_id, decision };
  },
);

registerTool(
  "oc_interrupt",
  "Interrupt a running OpenCode session only when the user asks to stop it or clear failure evidence has been established. Do not interrupt solely because final text is empty, reasoning is long, or SQLite appears unchanged.",
  { session_id: z.string().min(1) },
  async ({ session_id }) => {
    return apiRequest(
      `/api/session/${encodeURIComponent(session_id)}/interrupt`,
      { method: "POST" },
    );
  },
);

registerTool(
  "oc_list_models",
  "List enabled chat models and supported reasoning variants for an OpenCode project directory.",
  { directory: z.string().min(1).optional() },
  async ({ directory }) => {
    const resolvedDirectory = directory
      ? await resolveDirectory(directory)
      : undefined;
    const models = await listModels(resolvedDirectory);
    return models
      .filter((model) => model.type === "chat")
      .map((model) => ({
        providerID: model.providerID,
        id: model.id,
        name: model.name,
        enabled: model.enabled,
        status: model.status,
        variants: (model.variants ?? []).map((variant) => variant.id),
      }));
  },
);

registerTool(
  "oc_list_agents",
  "List available primary and subagents for an OpenCode project directory.",
  { directory: z.string().min(1).optional() },
  async ({ directory }) => {
    const resolvedDirectory = directory
      ? await resolveDirectory(directory)
      : undefined;
    const agents = await listAgents(resolvedDirectory);
    return agents.map((agent) => ({
      id: agent.id,
      name: agent.name,
      mode: agent.mode,
      hidden: agent.hidden,
      description: agent.description,
    }));
  },
);

registerTool(
  "oc_list_sessions",
  "List recent OpenCode sessions in an exact project directory.",
  {
    directory: z.string().min(1),
    limit: z.number().int().min(1).max(100).default(30),
  },
  async ({ directory, limit }) => {
    const resolvedDirectory = await resolveDirectory(directory);
    const response = await apiRequest(
      queryRoute("/api/session", {
        directory: resolvedDirectory,
        limit,
        order: "desc",
      }),
    );
    return (response?.data ?? []).map((session) => ({
      id: session.id,
      title: session.title,
      directory: session.location?.directory,
      parentID: session.parentID,
      agent: session.agent,
      updated: session.time?.updated,
    }));
  },
);

const transport = new StdioServerTransport();
void startTaskRuntime();
void monitorEventStream();
await server.connect(transport);
