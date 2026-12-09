# OpenCode Antigravity Bridge

An Antigravity stdio MCP server for the local OpenCode desktop service. It provides session controls, live progress, and persistent task verification that reports back to the Antigravity conversation that started the work.

[简体中文](#简体中文)

## Requirements

- Node.js 22 or later
- OpenCode desktop running locally
- Antigravity with MCP support

## Install

Clone the repository and install its locked dependencies:

```sh
git clone https://github.com/InLit-iaDuanna/opencode-antigravity-bridge.git
cd opencode-antigravity-bridge
npm ci
```

Add the server to Antigravity's global MCP configuration at `~/.gemini/config/mcp_config.json`. Replace the example paths with the locations on your machine and preserve any existing MCP entries:

```json
{
  "mcpServers": {
    "opencodeBridge": {
      "command": "/absolute/path/to/node",
      "args": ["/absolute/path/to/opencode-antigravity-bridge/index.mjs"],
      "disabled": false
    }
  }
}
```

Reload MCP servers or restart Antigravity after changing the configuration.

## MCP tools

- `oc_dispatch` creates or resumes an OpenCode session, sends work, and waits up to 45 seconds. It returns live progress when available. Pass `origin_conversation_id` and `acceptance` to enable persistent tracking and automatic verification in the originating Antigravity conversation.
- `oc_status` reports session state, final reply, changed files, child sessions, pending inbox items and permissions, plus best-effort SSE progress. A blank final reply during reasoning does not mean the session is stuck.
- `oc_reply` sends a steer or queued follow-up instruction.
- `oc_set` changes the model, reasoning variant, or primary agent.
- `oc_permissions` lists permission requests. `oc_approve` answers a request once, always, or with rejection.
- `oc_interrupt` interrupts a running session.
- `oc_task_list` and `oc_task_get` inspect persisted task records.
- `oc_task_fix` sends the one allowed automatic repair instruction after a failed first verification. A delivery timeout consumes that attempt to prevent duplicate repairs.
- `oc_task_report` records the final verification result. Reports are idempotent.
- `oc_list_models`, `oc_list_agents`, and `oc_list_sessions` inspect OpenCode configuration and sessions.

## Automatic verification

At dispatch time, pass the originating Antigravity conversation ID and concrete acceptance criteria:

```json
{
  "directory": "/absolute/project/path",
  "task": "Implement the endpoint and run tests.",
  "origin_conversation_id": "conversation-id",
  "acceptance": "The endpoint returns 200 for valid input and npm test passes."
}
```

The bridge stores task state in `~/.local/state/opencode-bridge/tasks.json`. It writes the file atomically with mode `0600`.

Task completion is detected through OpenCode's SSE event stream. A five-minute poll acts as a fallback, and persisted tasks are checked again when the bridge starts. When OpenCode reaches a terminal state, the bridge sends a verification request to the originating Antigravity conversation. The request includes the task marker, OpenCode session link, original task, acceptance criteria, and verification steps. Antigravity checks the final response and changed files, may request one repair through `oc_task_fix`, rechecks the result, reports in the original conversation, and records it through `oc_task_report`.

Failed, interrupted, or missing OpenCode sessions are reported without an automatic repair. If Antigravity restarts before a report is recorded, the bridge can send a bounded recovery reminder. Repeated events and polls are guarded by a persisted trigger claim.

For example, use the originating conversation ID from the Antigravity agent shell environment as `origin_conversation_id`. The global stdio MCP process does not receive that ID automatically.

`oc_dispatch.directory` must be an absolute path. Dispatches through the same bridge process are serialized by directory. The bridge refuses a new task if another OpenCode session is active in that directory, or if a reused session still has an unreported tracked task.

## Configuration

- `OC_BRIDGE_STATE_DIR` changes the task state directory. Default: `~/.local/state/opencode-bridge`.
- `OC_BRIDGE_POLL_MS` changes the fallback poll interval. Default: `300000` milliseconds. Minimum: `5000`.
- `OC_BRIDGE_TRIGGER_MODE` is `user` by default or `agent` for a plain agent message.
- `OC_BRIDGE_DEBUG=1` enables lifecycle details on stderr. Terminal detection, delivery, and failures are logged regardless.

The bridge expects one process per state directory. Use separate state directories when running multiple Antigravity instances.

OpenCode's v2 HTTP API is experimental. Recheck the API after upgrading OpenCode. The SSE stream is best-effort and may disconnect. Its counters are diagnostic and do not replace authoritative session status.

## Tests

```sh
npm test
```

The test suite covers task persistence, dispatch, SSE completion, periodic polling, duplicate-event suppression, single-repair enforcement, missing sessions, report idempotence, and restart recovery using a mock OpenCode API and a mock `agentapi` executable.

## License

[MIT](LICENSE)

---

## 简体中文

这是一个面向本地 OpenCode 桌面服务的 Antigravity stdio MCP。它提供会话控制、实时进度查看和持久化任务验收，并将结果回报到发起任务的 Antigravity 对话。

## 环境要求

- Node.js 22 或更高版本
- 本机正在运行 OpenCode 桌面版
- Antigravity 已启用 MCP

## 安装

克隆仓库并安装锁定版本的依赖：

```sh
git clone https://github.com/InLit-iaDuanna/opencode-antigravity-bridge.git
cd opencode-antigravity-bridge
npm ci
```

将 MCP 服务加入 Antigravity 的全局配置 `~/.gemini/config/mcp_config.json`。把示例路径替换成你本机的实际路径，并保留已有 MCP 配置项：

```json
{
  "mcpServers": {
    "opencodeBridge": {
      "command": "/absolute/path/to/node",
      "args": ["/absolute/path/to/opencode-antigravity-bridge/index.mjs"],
      "disabled": false
    }
  }
}
```

修改配置后，重新加载 MCP 服务或重启 Antigravity。

## MCP 工具

- `oc_dispatch` 创建或恢复 OpenCode 会话，发送任务，并等待最多 45 秒。工具会尽可能返回实时进度。传入 `origin_conversation_id` 和 `acceptance` 后，会持久跟踪任务，并在发起任务的 Antigravity 对话中自动验收。
- `oc_status` 返回会话状态、最终回复、改动文件、子会话、待处理消息和权限请求，并尽可能显示 SSE 实时进度。模型仍在思考时最终回复为空属于正常情况。
- `oc_reply` 向会话发送立即执行或排队的后续指令。
- `oc_set` 修改模型、推理档位或主 Agent。
- `oc_permissions` 列出权限请求。`oc_approve` 可批准一次、始终批准或拒绝。
- `oc_interrupt` 中断正在运行的会话。
- `oc_task_list` 和 `oc_task_get` 查看持久化任务记录。
- `oc_task_fix` 在首次验收未通过时发送唯一一次自动修复指令。发送超时也会消耗这次机会，避免重复修复。
- `oc_task_report` 记录最终验收结果。重复调用不会覆盖首次记录。
- `oc_list_models`、`oc_list_agents` 和 `oc_list_sessions` 查看 OpenCode 配置与会话。

## 自动验收

派发时传入发起任务的 Antigravity 对话 ID 和明确的验收条件：

```json
{
  "directory": "/项目绝对路径",
  "task": "实现接口并运行测试。",
  "origin_conversation_id": "对话 ID",
  "acceptance": "有效输入时接口返回 200，且 npm test 通过。"
}
```

Bridge 将任务状态保存在 `~/.local/state/opencode-bridge/tasks.json`，并以 `0600` 权限原子写入文件。

Bridge 通过 OpenCode SSE 事件流检测任务完成情况，并每五分钟轮询作为后备。Bridge 启动时会重新检查持久化任务。OpenCode 到达终态后，Bridge 会向原 Antigravity 对话发送验收请求，其中包含任务标记、OpenCode 会话链接、原始任务、验收条件和验收步骤。Antigravity 检查最终回复与改动文件，首次验收失败时可通过 `oc_task_fix` 请求修复一次，然后复验、在原对话汇报，并调用 `oc_task_report` 记录结果。

OpenCode 会话失败、中断或丢失时会直接汇报，不会自动修复。如果 Antigravity 在记录结果前重启，Bridge 可以在有限次数内发送恢复提醒。持久化的触发记录会抑制重复事件和轮询造成的重复请求。

调用时可把 Antigravity Agent Shell 环境变量中的原对话 ID 作为 `origin_conversation_id` 传入。全局 stdio MCP 进程无法自动获知发起调用的对话 ID。

`oc_dispatch.directory` 必须是绝对路径。同一个 Bridge 进程会按目录串行处理派发。如果目录中已有 OpenCode 会话在运行，或者复用的会话仍有未汇报任务，Bridge 会拒绝派发新任务。

## 配置项

- `OC_BRIDGE_STATE_DIR` 修改任务状态目录，默认值为 `~/.local/state/opencode-bridge`。
- `OC_BRIDGE_POLL_MS` 修改后备轮询间隔，默认值为 `300000` 毫秒，最小值为 `5000`。
- `OC_BRIDGE_TRIGGER_MODE` 默认值为 `user`，也可设为 `agent` 以发送普通 Agent 消息。
- `OC_BRIDGE_DEBUG=1` 会在 stderr 输出任务生命周期日志。终态检测、消息投递和失败信息始终会记录。

每个状态目录应只由一个 Bridge 进程使用。运行多个 Antigravity 实例时，请为每个实例设置独立的状态目录。

OpenCode v2 HTTP API 仍标记为实验性接口。升级 OpenCode 后请重新核对 API。SSE 事件流可能断开，相关计数仅用于观察进度，任务状态以 OpenCode 会话状态为准。

## 测试

```sh
npm test
```

测试套件使用模拟的 OpenCode API 和 `agentapi` 可执行文件，覆盖任务持久化、派发、SSE 完成事件、定时轮询、重复事件抑制、单次修复限制、会话丢失、结果幂等记录和重启恢复。

## 许可证

[MIT](LICENSE)
