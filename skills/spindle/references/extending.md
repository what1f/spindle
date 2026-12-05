# 自定义 Agent、Hook 增强与自定义 IM 平台

## 1. 自定义编码 Agent / 工具（无需改源码）

Spindle 支持两类接入方式，直接在 `~/.config/spindle/config.toml` 里新增 `[agents.<name>]` 即可使用 `spindle <name> "<任务>"`：

### 方式 A：支持 ACP 协议的工具（首选）

任何实现 ACP v1 stdio 协议的 CLI（如 `jimu acp`、`agy acp`、`claude-code-acp` 或自研 Agent）直接配 `runtime = "acp"`，开箱即具备完整流式输出、取消、审批与多轮对话能力：

```toml
[agents.my-acp-agent]
runtime = "acp"
command = "my-agent"
args = ["acp", "--model", "fast"]
```

也可以不写配置，临时直接拉起：

```sh
spindle spawn "检查构建脚本" --runtime acp --cwd /path/to/repo -- my-agent acp
```

### 方式 B：普通终端 CLI / TUI 工具

不支持 ACP 的交互式终端 Agent，通过 `herdr` 或 `rex` 托管：

```toml
[agents.my-tui-agent]
runtime = "herdr"          # 或 "rex"
command = "my-cli"
args = ["--interactive"]
hooks = false
```

---

## 2. Hook 增强：什么时候需要、什么时候不需要

Hook 是**按需开启的临时会话级增强**（只对当次启动的新会话生效，不会改动本机全局 `~/.claude` 或其他工具配置）。

### 什么时候**不需要**开 Hook（保持默认 `hooks = false`）

- **`runtime = "acp"` 的所有 Agent**：ACP 协议本身已经原生覆盖流式、审批与取消，不需要 Hook。
- **只需要普通问答、改代码和看最终结果的终端 Agent**：`claude`、`codex`、`pi` 默认免 Hook 就能在 IM 线程里正常输出回复和持续对话。
- **使用 `spindle attach` 接管已有终端**：已运行的进程无法注入启动期 Hook。

### 什么时候**需要**开 Hook 增强（`hooks = true`）

- **在 `herdr` / `rex` 中运行 Claude Code，且希望人在 IM 里直接审批/答题**：开启后，Claude Code 触发的权限审批和 `AskUserQuestion` 会直接渲染成 IM 里的交互卡片按钮，用户在线程里点选后自动回传继续执行，不需要切回终端操作。
- **在 `herdr` / `rex` 中运行 `pi` / `jimu`**，希望获得更即时的工具执行和轮次结束事件同步。

### 怎么开启或关闭

在 `~/.config/spindle/config.toml` 的对应预设中配置：

```toml
[agents.claude]
runtime = "herdr"
command = "claude"
hooks = true
```

也可以单次启动时覆盖预设：

```sh
spindle claude "重构鉴权模块" --hooks       # 本次开启
spindle claude "只读分析代码" --no-hooks    # 本次关闭
```

> 接入**自研 Agent** 时，如果需要完整的流式、审批和提问卡片体验，优先让工具支持 ACP 协议（`runtime = "acp"`），比依赖终端 Hook 更稳定。

---

## 3. 接入自定义 IM 平台（stdio JSON-RPC 2.0）

飞书、Slack、Discord 已经原生内置。如果需要接入其他平台（如 Telegram、企业微信、钉钉或内部 IM），用任意语言写一个可执行程序，按行（NDJSON）通过 stdio 说话即可，**无需修改 Spindle 源码**。

### 配置方式

在 `~/.config/spindle/config.toml` 中增加 `[im.plugins.<平台名>]`（`<平台名>` 只能包含小写字母、数字、`-`、`_`，且不能与内置平台重名）：

```toml
[im.plugins.telegram]
command = "spindle-im-telegram"
args = ["--mode", "polling"]
# 可选：额外非敏感环境变量；凭据请放在 ~/.config/spindle/dev.env（自动透传给插件进程）
```

重启服务后即可直接指定 `--platform telegram`（如同时只启用了它，也会自动成为默认平台）：

```sh
spindle claude "排查线上报警" --platform telegram --chat-id -100123456 --cwd /path/to/repo
```

### JSON-RPC 2.0 协议契约

每行一条 UTF-8 JSON，以 `\n` 结尾。

**1）Spindle → 插件（请求，需返回同 `id` 的 `result` 或 `error`）**

| method | 说明 | 返回 `result` |
| --- | --- | --- |
| `bot_identity` | 获取机器人身份 | `{"platform":"<name>","bot_id":"...","bot_name":"..."}` |
| `start_inbound` | 开始监听入站消息并推送通知 | `{}` |
| `create_thread` | 创建新线程（参数为 `CreateThreadRequest`） | `{"platform":"<name>","chat_id":"...","thread_id":"...","root_message_id":"...","thread_url":null,"p2p_entry_message_id":null}` |
| `post_in_thread` | 在线程内发消息（含 `attachments`） | `{"message_id":"..."}` |
| `start_stream_card` | 打开流式卡片 | `{"message_id":"..."}` |
| `stream_update` | 更新流式 Markdown 内容 | `{}` |
| `stream_finish` | 结束流式卡片（带 `title` / `markdown` / `status_tag`） | `{}` |
| `post_approval_card` | 发送审批卡片 | `{"message_id":"..."}` |
| `update_approval_card` | 更新审批卡片最终状态 | `{}` |
| `post_question_card` | 发送交互提问卡片 | `{"message_id":"..."}` |
| `update_question_card` | 更新提问卡片最终状态 | `{}` |
| `post_status_note` | 发送会话关闭/状态提示 | `{"message_id":"..."}` |

**2）插件 → Spindle（单向通知，无 `id`）**

收到用户消息或卡片交互时，向 stdout 输出 `method: "inbound_event"` 通知：

```json
{"jsonrpc":"2.0","method":"inbound_event","params":{"type":"thread_message","platform":"telegram","chat_id":"-100123","root_message_id":"msg_1","thread_id":"thr_1","message_id":"msg_2","sender":{"kind":"human","id":"u_1","name":"Alice"},"text":"@worker 修一下测试","mentions":[{"id":"bot_1","name":"worker"}],"attachments":[]}}
```

交互卡片回调对应的 `params.type`：
- 审批操作：`"type": "approval_action"`（含 `platform`、`session_id`、`approval_id`、`option_id`、`operator`）
- 提问回复：`"type": "question_answered"`（含 `platform`、`session_id`、`question_id`、`selected_option_ids`、`free_text`、`cancelled`、`operator`）

> 提示：插件返回的 `error.message` 不会原样暴露给上层（避免意外泄露凭据），仅透出 `error.code`；调试日志请写到独立日志文件，不要污染 stdout。
