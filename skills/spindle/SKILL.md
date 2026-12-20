---
name: spindle
description: 用 spindle 把后台编码 Agent（Claude Code、Codex、Jimu、Pi 或自定义工具）1:1 绑定到飞书、Slack、Discord 或自定义 IM 线程，让用户、IM Bot 和编码 Worker 在同一线程里协作。当用户或 IM Bot 说「拉个线程让 Claude/Codex 做」「开个话题跟进」「把终端接到飞书/Slack/Discord」「用 spindle 派个 worker」「看下线程进度」「关掉这个会话」「接入自定义 Agent/IM」，或需要把耗时编码、修 Bug、Code Review 交给后台 Agent 在独立线程完成时使用。普通问答或只需本机终端运行、不需要 IM 线程协作时不用。
metadata:
  version: "0.1.0" # x-release-please-version
  requires: "spindle>=0.1.0"
---

# spindle

把后台编码 Agent 会话 1:1 绑定到飞书、Slack 或 Discord 线程，让人类、宿主 Bot 和编码 Worker 在同一线程中协作。

## 环境准备

默认本机已安装并运行 `spindle`，直接执行业务命令即可，不需要每次先查版本或健康状态。

只有命令不存在时，安装后重试一次：

```sh
curl -fsSL https://raw.githubusercontent.com/what1f/spindle/main/install.sh | sh
```

Windows PowerShell（支持 x64 与 ARM64）：

```powershell
& ([scriptblock]::Create((irm https://raw.githubusercontent.com/what1f/spindle/main/install.ps1)))
```

当前环境已提供 `spindle_*` MCP 工具时优先用 MCP，否则用 `spindle` CLI（客户端子命令默认输出 JSON）。不确定有哪些在线机器或可用预设时运行 `spindle nodes` / `spindle agents`，用户未指定时用默认的。命令报无法连接服务或缺少 IM 凭据时，停止重试，读 [references/setup.md](references/setup.md) 引导用户初始化。

## 常用命令

用 `spindle <command> --help` 查看完整参数。

```sh
# 查看服务健康、自检、在线节点与可用预设
spindle status
spindle doctor
spindle reload
spindle nodes
spindle agents

# 派发新 worker（简写：spindle <preset> "<任务>"；多机场景可加 --node 指定目标机器）
spindle claude "排查登录接口偶发超时" --cwd /path/to/repo --platform feishu --chat-id oc_xxx
spindle claude "排查 Windows 构建失败" --node win11-arm --cwd C:\repo --platform feishu --chat-id oc_xxx
# 派发并在完成/需审批/失败时自动 @ 宿主 Bot 唤醒（飞书传 open_id:名称）
spindle jimu "审查最近的 PR 改动" --cwd /path/to/repo --platform feishu --chat-id oc_xxx --notify ou_host:Dora
# 给预设追加透传参数
spindle claude "修复单测" --cwd /path/to/repo -- --model opus

# 接管本机已有的 herdr / rex 终端到新线程
spindle attach t2 --title "联调支付回调" --platform feishu --owner-open-id ou_xxx

# 向线程发消息（默认静默记录上下文；加 --mention-worker 才触发 worker 处理）
spindle post <sid> "补充：报错只发生在 staging 环境"
spindle post <sid> "优先修复鉴权逻辑，日志见附件" --mention-worker --attach ./trace.log
spindle post <sid> "先停一下，需求改成方案 B" --mention-worker --interrupt

# 发交互式选择题卡片并等待用户回复
spindle ask <sid> "目标发布环境？" --option "Staging:预发验证" --option "Prod:生产发布" --free-text

# 阻塞等待本轮完成/审批/提问/失败并直接拿到最终回复（替代 sleep 轮询）
spindle wait <sid> --timeout-secs 300

# 查看会话列表、线程上下文（--messages-only 过滤工具调用噪音）和事件流
spindle sessions
spindle context <sid> --messages-only
spindle events --session-id <sid> --after-seq 0

# 取消当前轮次 / 关闭会话 / 重启后台服务
spindle cancel <sid>
spindle close <sid> --summary "已完成修复并合并"
spindle service restart
```

核心路由参数（`spawn` / `<preset>` / `attach` 通用）：

- `--node <name>`：目标执行机器名（通过 `spindle nodes` 查看）；省略时优先使用本机，或自动匹配唯一拥有该预设的在线节点。
- `--platform <name>`：目标 IM 平台（内置 `feishu` / `slack` / `discord`，或自定义的插件平台名）；省略时使用服务默认平台。
- `--chat-id <id>` 与 `--owner-open-id <id>` 二选一：群聊/频道传 `--chat-id`，私聊发起传 `--owner-open-id`（可附加 `--collaborator <id>` 拉协作者）。省略时落回配置文件里的默认目标。
- `--cwd <dir>`：worker 工作目录；从 IM Bot 调用时务必显式传入目标仓库路径，不要依赖 Bot 自身当前目录。
- `--title <text>`：线程标题，不传时按任务自动生成。
- `--notify <id[:name]>`：在完成、需要审批、提问或失败时于线程中 `@` 指定成员/宿主 Bot（可多次传入），配合 `--watch` 可筛选触发事件。
- `--sender-name <name>`：标注发起或发言的宿主 Bot 名称，便于线程中区分角色。

## 工作流

1. **判断是否拉起线程**：简单查询或几句话能答完的问题直接回复用户；涉及改代码、跑测试、长耗时排查或需要人在线程里反复确认的任务，拉起一个 Spindle 会话。
2. **透传当前会话上下文**：调用 `spindle <preset>` / `spindle spawn`（或 `spindle_spawn`）时，尽量带上当前对话所在的 `--platform`、目标（`--chat-id` 或 `--owner-open-id`）以及项目 `--cwd`；希望异步自动唤醒时加上 `--notify <host_open_id>:<name>`。
3. **在主聊天给出清晰入口**：启动成功后，把线程标题/入口和 `session_id` 简明告知用户，不把 worker 的长篇过程重复刷到主聊天里。
4. **按需协作与跟进**：
   - 只是补充背景信息、不想打断 worker 时，用 `spindle post <sid> "..."`（不加 `--mention-worker`）。
   - 需要 worker 立刻响应时，加 `--mention-worker`；需要打断正在跑的轮次再切换方向时，同时加 `--interrupt`。
   - 需要同步等本轮结果时，直接用 `spindle wait <sid>`（或 MCP `spindle_wait`），不要手写 `sleep` 循环。
   - 需要向主聊天汇报进展时，优先用 `spindle context <sid> --messages-only` 过滤掉工具调用细节，再提炼总结。
   - 修改 `config.toml` 新增或调整 `[agents.*]` 预设后会自动热加载，也可运行 `spindle reload` 立即校验生效；修改 IM 凭据后用 `spindle service restart`。
5. **收口清理**：任务结束或用户取消时，调用 `spindle close <sid>` 关闭会话并附上简短 `--summary`。

## 扩展与 Hook 增强

需要配置自定义编码 Agent/工具、判断是否开启 Hook 增强，或通过 stdio JSON-RPC 接入自定义 IM 平台时，读 [references/extending.md](references/extending.md)。

## 规则

- 每次 `spindle status` 失败或报错提示缺少 IM 凭据时，不要反复重试，按 [references/setup.md](references/setup.md) 明确告知用户缺哪一项配置或如何启动服务。
- 绝不读取、打印或在命令行参数中明文传递任何 Bot 凭据、App Secret 或 Token；凭据只存放在 `~/.config/spindle/dev.env`（`chmod 600`）或受控环境变量中。
- 遇到线程中的审批请求或提问卡片时，交给用户本人决定，不要擅自调用 `approve` 替用户放行。
- 返工或追问直接在原 `session_id` 上用 `post --mention-worker`，不要为同一任务重复 `spawn` 多个线程。
- 只关闭自己创建的会话；通过 `attach` 接管的已有终端在 `close` 时只会解除线程绑定，不会终止原终端进程。
