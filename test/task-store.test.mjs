import assert from "node:assert/strict";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import {
  TaskStore,
  buildVerificationMessage,
  createTaskId,
  isTerminalState,
  publicTask,
  sessionLink,
} from "../task-store.mjs";

function makeTask(overrides = {}) {
  const now = new Date().toISOString();
  return {
    id: "oc_testtask",
    createdAt: now,
    updatedAt: now,
    originConversationId: "test-origin-conversation",
    originProjectId: null,
    sessionId: "ses_test",
    promptId: "msg_prompt",
    directory: "/tmp/project",
    task: "Implement the feature and run tests.",
    acceptance: "Tests pass and the endpoint returns 200.",
    dispatch: {
      waitSeconds: 30,
      model: null,
      agent: "build",
      subagents: [],
      startedAt: now,
      returnedAt: now,
    },
    state: "running",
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
    ...overrides,
  };
}

async function withStore(run) {
  const directory = await fs.mkdtemp(path.join(os.tmpdir(), "oc-bridge-test-"));
  const file = path.join(directory, "tasks.json");
  const store = new TaskStore({ file });
  await store.ready();
  try {
    await run(store, file);
  } finally {
    await fs.rm(directory, { recursive: true, force: true });
  }
}

test("createTaskId is short, prefixed, and unique", () => {
  const first = createTaskId();
  const second = createTaskId();
  assert.match(first, /^oc_[0-9a-f]{12}$/);
  assert.notEqual(first, second);
});

test("isTerminalState recognizes every terminal state", () => {
  for (const state of ["complete", "failed", "interrupted", "missing"]) {
    assert.equal(isTerminalState(state), true);
  }
  for (const state of ["dispatching", "running", "waiting"]) {
    assert.equal(isTerminalState(state), false);
  }
});

test("task store persists tasks and updates across reloads", async () => {
  await withStore(async (store, file) => {
    await store.create(makeTask());
    await store.update("oc_testtask", (task) => {
      task.state = "complete";
      task.report.status = "inline";
      task.report.inlineAt = new Date().toISOString();
    });

    const reloaded = new TaskStore({ file });
    await reloaded.ready();
    const task = reloaded.get("oc_testtask");
    assert.equal(task.state, "complete");
    assert.equal(task.report.status, "inline");
    assert.equal(reloaded.list({ status: "active" }).length, 0);
    assert.equal(reloaded.list({ status: "pending_report" }).length, 1);
  });
});

test("claim is single-shot, recovery is limited, and reported tasks stop triggering", async () => {
  await withStore(async (store) => {
    await store.create(makeTask());

    const first = await store.claimForTrigger("oc_testtask");
    assert.equal(first.claimed, true);
    assert.equal(first.previousStatus, "pending");
    assert.equal(store.get("oc_testtask").report.triggerCount, 1);

    const duplicate = await store.claimForTrigger("oc_testtask");
    assert.equal(duplicate.claimed, false);
    assert.equal(duplicate.reason, "trigger_in_progress");

    await store.markTriggered("oc_testtask", { transport: "user" });
    const afterDelivery = await store.claimForTrigger("oc_testtask");
    assert.equal(afterDelivery.claimed, false);
    assert.equal(afterDelivery.reason, "already_requested");

    const recovery = await store.claimForTrigger("oc_testtask", {
      recovery: true,
    });
    assert.equal(recovery.claimed, true);
    assert.equal(recovery.previousStatus, "requested");
    await store.markTriggered("oc_testtask", { transport: "user" });

    const secondRecovery = await store.claimForTrigger("oc_testtask", {
      recovery: true,
    });
    assert.equal(secondRecovery.claimed, true);
    await store.markTriggered("oc_testtask", { transport: "user" });

    const limit = await store.claimForTrigger("oc_testtask", {
      recovery: true,
    });
    assert.equal(limit.claimed, false);
    assert.equal(limit.reason, "recovery_limit");
    assert.equal(store.get("oc_testtask").report.status, "unrecoverable");

    await store.markReported("oc_testtask", {
      outcome: "passed",
      summary: "All checks passed.",
      evidence: ["npm test"],
      fixAttempted: false,
    });
    const reported = await store.claimForTrigger("oc_testtask", {
      recovery: true,
    });
    assert.equal(reported.claimed, false);
    assert.equal(reported.reason, "reported");
  });
});

test("inline results wait for the grace period before an automated trigger", async () => {
  await withStore(async (store) => {
    await store.create(
      makeTask({
        state: "complete",
        report: {
          ...makeTask().report,
          status: "inline",
          inlineAt: new Date().toISOString(),
        },
      }),
    );

    const early = await store.claimForTrigger("oc_testtask");
    assert.equal(early.claimed, false);
    assert.equal(early.reason, "inline_grace_period");

    await store.update("oc_testtask", (task) => {
      task.report.inlineAt = new Date(
        Date.now() - 16 * 60 * 1000,
      ).toISOString();
    });
    const late = await store.claimForTrigger("oc_testtask");
    assert.equal(late.claimed, true);
    assert.equal(late.recovery, true);
  });
});

test("trigger failures back off and reports are idempotent", async () => {
  await withStore(async (store) => {
    await store.create(makeTask());
    await store.claimForTrigger("oc_testtask");
    await store.markTriggerFailure("oc_testtask", "agentapi unavailable");
    let task = store.get("oc_testtask");
    assert.equal(task.report.status, "error");
    assert.ok(Date.parse(task.report.nextAttemptAt) > Date.now());

    const backedOff = await store.claimForTrigger("oc_testtask");
    assert.equal(backedOff.claimed, false);
    assert.equal(backedOff.reason, "backoff");

    await store.update("oc_testtask", (record) => {
      record.report.nextAttemptAt = new Date(Date.now() - 1000).toISOString();
    });
    const retry = await store.claimForTrigger("oc_testtask");
    assert.equal(retry.claimed, true);
    await store.markTriggered("oc_testtask", { transport: "user" });

    const first = await store.markReported("oc_testtask", {
      outcome: "failed",
      summary: "Verification failed.",
      evidence: ["test output"],
      fixAttempted: true,
    });
    assert.equal(first.alreadyReported, false);
    assert.equal(first.task.report.outcome, "failed");

    const second = await store.markReported("oc_testtask", {
      outcome: "passed",
      summary: "Should not overwrite.",
      evidence: [],
      fixAttempted: false,
    });
    assert.equal(second.alreadyReported, true);
    assert.equal(second.task.report.outcome, "failed");
    assert.equal(store.get("oc_testtask").report.status, "reported");

    await store.markTriggered("oc_testtask", { transport: "user" });
    await store.markTriggerFailure("oc_testtask", "late failure");
    assert.equal(store.get("oc_testtask").report.status, "reported");
  });
});

test("startup resets a stale triggering claim so it can retry", async () => {
  await withStore(async (store) => {
    await store.create(makeTask());
    await store.claimForTrigger("oc_testtask");
    assert.equal(store.get("oc_testtask").report.status, "triggering");

    await store.resetStaleTriggering();
    assert.equal(store.get("oc_testtask").report.status, "error");
    const retry = await store.claimForTrigger("oc_testtask");
    assert.equal(retry.claimed, true);
  });
});

test("only one automatic fix can be claimed, and a delivery failure consumes it", async () => {
  await withStore(async (store) => {
    await store.create(
      makeTask({
        state: "complete",
        report: {
          ...makeTask().report,
          status: "requested",
          requestedAt: new Date().toISOString(),
        },
      }),
    );

    const first = await store.claimFix("oc_testtask");
    assert.equal(first.claimed, true);
    assert.equal(store.get("oc_testtask").report.fixAttempted, true);

    const second = await store.claimFix("oc_testtask");
    assert.equal(second.claimed, false);
    assert.equal(second.reason, "already_fixed");

    await store.recordFixFailure("oc_testtask", "response timed out");
    assert.equal(store.get("oc_testtask").report.fixAttempted, true);
    const retry = await store.claimFix("oc_testtask");
    assert.equal(retry.claimed, false);
    assert.equal(retry.reason, "already_fixed");
    assert.equal(
      store.get("oc_testtask").report.fixError,
      "response timed out",
    );

    await store.markReported("oc_testtask", {
      outcome: "failed",
      summary: "Still failing.",
      evidence: [],
      fixAttempted: false,
    });
    assert.equal(store.get("oc_testtask").report.fixAttempted, true);
  });
});

test("only a completed task can be claimed for a fix", async () => {
  await withStore(async (store) => {
    await store.create(makeTask({ state: "running" }));
    const running = await store.claimFix("oc_testtask");
    assert.equal(running.claimed, false);
    assert.equal(running.reason, "state_running");

    await store.update("oc_testtask", (task) => {
      task.state = "failed";
      task.report.status = "requested";
    });
    const failed = await store.claimFix("oc_testtask");
    assert.equal(failed.claimed, false);
    assert.equal(failed.reason, "state_failed");

    await store.update("oc_testtask", (task) => {
      task.state = "complete";
    });
    const complete = await store.claimFix("oc_testtask");
    assert.equal(complete.claimed, true);
  });
});

test("verification message carries the task marker, link, and acceptance criteria", () => {
  const task = makeTask({ state: "complete" });
  const message = buildVerificationMessage(task);
  assert.match(message, /\[oc-task:oc_testtask\]/);
  assert.match(message, /opencode:\/\/session\/ses_test/);
  assert.match(message, /Tests pass and the endpoint returns 200\./);
  assert.match(message, /oc_task_fix/);
  assert.match(message, /只允许修复一次/);
  assert.match(message, /oc_task_report/);
  assert.doesNotMatch(message, /恢复提醒/);

  const recovery = buildVerificationMessage(task, { recovery: true });
  assert.match(recovery, /恢复提醒/);

  const failed = buildVerificationMessage(
    makeTask({ state: "failed", acceptance: "" }),
    { recovery: false },
  );
  assert.match(failed, /不要自动修复/);
  assert.match(failed, /按原任务要求逐项验收/);
  assert.doesNotMatch(failed, /只允许自动修复一次/);
});

test("publicTask exposes a deep link without the full prompt", () => {
  const task = makeTask({ task: "x".repeat(2000) });
  const view = publicTask(task);
  assert.equal(view.sessionLink, sessionLink("ses_test"));
  assert.ok(view.taskPreview.length < 600);
  assert.equal(view.reportStatus, "pending");
});
