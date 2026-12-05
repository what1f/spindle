# Spindle 首次配置与服务启动

当 `spindle` 无法连接本地服务，或提示缺少 IM 凭据时，按以下步骤引导用户完成初始化。

## 1. 安装 CLI（未安装时）

macOS / Linux：

```sh
curl -fsSL https://raw.githubusercontent.com/what1f/spindle/main/install.sh | sh
```

Windows PowerShell：

```powershell
& ([scriptblock]::Create((irm https://raw.githubusercontent.com/what1f/spindle/main/install.ps1)))
```

## 2. 生成配置

```sh
spindle init
```

这会自动探测本机已安装的编码 Agent CLI（`jimu`、`claude`、`codex`、`pi`、`hc`、`rex`）并生成 `~/.config/spindle/config.toml`。需要覆盖重建时加 `--force`。

## 3. 配置 IM 凭据（按实际使用的平台选填）

只需要配你实际使用的那一个（或多个）IM 平台，**不用的平台完全不用填**。只要填了某平台的凭据，Spindle 启动时会自动启用它，无需额外开关。

将凭据写入 `~/.config/spindle/dev.env` 并限制权限为 `chmod 600`（严禁在对话里打印明文）：

### 飞书（Feishu）

| 参数 | 作用 | 何时需要 |
| --- | --- | --- |
| `SPINDLE_WORKER_APP_ID` | 飞书开放平台中 Worker Bot 应用的 App ID | 使用飞书时**必填** |
| `SPINDLE_WORKER_APP_SECRET` | 对应的 App Secret，用于建立本地长连接和发送交互卡片（无需公网域名） | 使用飞书时**必填** |

### Slack

| 参数 | 作用 | 何时需要 |
| --- | --- | --- |
| `SPINDLE_SLACK_BOT_TOKEN`（`xoxb-...`） | Bot Token，用于在频道/线程里发消息、更新 Block Kit 卡片和上传文件 | 使用 Slack 时**必填** |
| `SPINDLE_SLACK_APP_TOKEN`（`xapp-...`） | 开启 Socket Mode 后生成的 App-Level Token，用于本地 WebSocket 收事件（无需公网回调地址） | 使用 Slack 时**必填** |

### Discord

| 参数 | 作用 | 何时需要 |
| --- | --- | --- |
| `SPINDLE_DISCORD_BOT_TOKEN` | Discord Developer Portal 生成的 Bot Token（需在后台开启 Message Content Intent），用于连 Gateway 和创建频道线程 | 使用 Discord 时**必填** |

## 4. 按需补充 `config.toml` 默认值（大多场景可不改）

`~/.config/spindle/config.toml` 里只有以下场景才需要手动补字段：

| 配置项 | 作用 | 什么场景需要 / 不需要 |
| --- | --- | --- |
| `default_agent` | 调用 `spindle spawn` 没指定预设时的默认 Agent | `spindle init` 会自动选一个；想换默认 Agent 时才改 |
| `[im].default` | 未传 `--platform` 时默认使用的 IM 平台（`feishu` / `slack` / `discord`） | **只配了一个平台时不需要设**；同时启用多个平台时才需要指定 |
| `[im].default_owner_open_id` | 飞书未传目标时，默认给谁建独立话题群（`ou_xxx`） | **IM Bot 每次都会传 `--chat-id` 或 `--owner-open-id` 时不需要填**；本机命令行随手拉任务不想每次传目标时填 |
| `[im].default_chat_id` | 飞书未传目标时，默认发到哪个群（`oc_xxx`），与上面二选一 | 同上，仅省略目标参数时作为兜底 |
| `[im.slack].default_channel_id` / `[im.discord].default_channel_id` | Slack / Discord 未传 `--chat-id` 时的默认频道 ID | 每次调用都会显式传 `--chat-id` 时**不需要填**；命令行随手发起时才需要 |
| `[im].locale` | 卡片和提示文案语言（`auto` / `zh` / `en`） | 默认 `auto` 自动跟随内容，想强制固定语言时才改 |
| `[im.<platform>].enabled = false` | 临时禁用已配置凭据的某个平台 | 不需要启用时不用写 `true`（有凭据即自动启用）；只在想临时关掉某平台时写 `false` |

## 5. 启动本地服务

macOS 推荐安装为后台常驻服务：

```sh
spindle service install
```

或前台直接运行（默认监听 `127.0.0.1:7841`）：

```sh
spindle daemon --listen 127.0.0.1:7841
```

启动完成后运行 `spindle status` 确认返回正常，即可回到正常命令使用。

## 6. 可选：为 IM Bot 接入 MCP

如果宿主 IM Bot 支持 Streamable HTTP MCP，将端点指向 `http://127.0.0.1:7841/mcp` 即可获得 `spindle_*` 全套工具；不接 MCP 时直接走 `spindle` CLI 同样完整可用。
