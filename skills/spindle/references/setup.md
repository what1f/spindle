# Spindle 首次配置与服务启动

当 `spindle` 无法连接服务，或提示缺少 IM 凭据时，按以下步骤引导用户完成初始化。

## 1. 安装 CLI（未安装时）

macOS / Linux：

```sh
curl -fsSL https://raw.githubusercontent.com/what1f/spindle/main/install.sh | sh
```

Windows PowerShell（支持 x64 与 ARM64）：

```powershell
& ([scriptblock]::Create((irm https://raw.githubusercontent.com/what1f/spindle/main/install.ps1)))
```

## 2. 生成配置

```sh
# 单机一体（同时跑网关与本机 Agent）
spindle init

# 多机架构：纯消息网关机器
spindle init --server

# 多机架构：仅接入统一网关的执行机器（不需要配置任何 IM 机器人凭据）
spindle init --node
```

`spindle init` 会自动探测本机已安装的编码 Agent CLI 并生成 `~/.config/spindle/config.toml`。需要覆盖重建时加 `--force`。

## 3. 配置 IM 机器人（仅 Server 机器需要）

### 飞书 / Lark（推荐一键扫码）

```sh
spindle setup feishu          # 国际版加 --lark
```

终端会直接显示二维码：手机扫码确认即可自动创建机器人、引导授权并把凭据写入 `~/.config/spindle/dev.env`（`chmod 600`）和 `config.toml`，无需去开放平台手动复制。

### Slack

```sh
spindle setup slack
```

会输出预填好权限和 Socket Mode 的 App Manifest 链接，创建应用后按提示粘贴 Bot Token（`xoxb-...`）与 App Token（`xapp-...`）即可。

### 手动填写凭据（任意平台通用）

也可以直接写入 `~/.config/spindle/dev.env` 并限制权限为 `chmod 600`（严禁在对话里打印明文）：

- **飞书**：`SPINDLE_WORKER_APP_ID`、`SPINDLE_WORKER_APP_SECRET`
- **Slack**：`SPINDLE_SLACK_BOT_TOKEN`、`SPINDLE_SLACK_APP_TOKEN`
- **Discord**：`SPINDLE_DISCORD_BOT_TOKEN`（需开启 Message Content Intent）
- **多机鉴权（Server 监听非本机地址时必填）**：`SPINDLE_TOKEN`（Server 与各 Node 填写相同值）

## 4. 启动服务

### Server 机器（单机或统一网关）

安装为后台常驻服务（支持 macOS `launchd` 与 Windows 任务计划程序）：

```sh
spindle service install
```

或前台直接运行：

```sh
spindle server
```

### 远端执行节点（Node 机器）

在 `~/.config/spindle/config.toml` 的 `[node]` 段填好 `server_url`（例如 `wss://hub.example.com` 或内网地址），并在 `dev.env` 写入与 Server 相同的 `SPINDLE_TOKEN` 后启动：

```sh
# 前台运行
spindle node

# 或安装为后台常驻节点服务
spindle service install --role node
```

启动完成后运行 `spindle status` 和 `spindle nodes` 确认在线，即可开始派发任务。

## 5. 可选：为 IM Bot 接入 MCP

如果宿主 IM Bot 支持 Streamable HTTP MCP，将端点指向 `http://<server>/mcp`（开启鉴权时附带 `Authorization: Bearer <SPINDLE_TOKEN>`）即可获得 `spindle_*` 全套工具；不接 MCP 时直接走 `spindle` CLI 同样完整可用。
