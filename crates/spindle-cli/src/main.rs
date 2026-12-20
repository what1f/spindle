mod config;
mod hook;
mod service;
mod setup;

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use base64::Engine as _;
use clap::{Parser, Subcommand, ValueEnum};
use serde_json::{Value, json};
use spindle_acp::AcpRuntime;
use spindle_cluster::{HubHookSink, NodeClient, NodeClientConfig, NodeHub, ws_router};
use spindle_core::{
    Actor, ActorKind, AgentRuntime, EventKind, ImPlatform, ImTransport, Mention, QuestionOption,
    RuntimeHookEvent, RuntimeInteractRequest, RuntimeInteractResponse, SessionId, SpindleError,
    SpindleResult, ThreadTarget,
};
use spindle_gateway::{ConfigReloader, SpindleGateway, build_router_with_options};
use spindle_herdr::HerdrRuntime;
use spindle_im_discord::DiscordTransport;
use spindle_im_feishu::FeishuTransport;
use spindle_im_slack::SlackTransport;
use spindle_plugin::PluginImTransport;
use spindle_rex::RexRuntime;
use spindle_store::SqliteStore;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::SystemTime;
use tokio::sync::watch;

#[derive(Debug, Parser)]
#[command(
    name = "spindle",
    version,
    about = "Bridge coding agents to IM threads across local or remote machines"
)]
struct Cli {
    /// Gateway HTTP base URL for client subcommands (defaults to config/env or http://127.0.0.1:7841).
    #[arg(long, global = true)]
    endpoint: Option<String>,

    /// Bearer auth token for server/client/node requests (defaults to SPINDLE_TOKEN or config).
    #[arg(long, global = true)]
    token: Option<String>,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, clap::Args)]
struct SpawnArgs {
    /// Optional initial prompt message.
    prompt_pos: Option<String>,
    /// Target execution node (`local` or connected remote node name).
    #[arg(long)]
    node: Option<String>,
    /// Named agent preset defined on the target node (`[agents.<name>]`).
    #[arg(long)]
    agent: Option<String>,
    /// Target IM platform (`feishu`, `slack`, `discord`). Defaults to server default platform.
    #[arg(long)]
    platform: Option<ImPlatform>,
    /// Optional thread title (auto-derived if omitted).
    #[arg(long)]
    title: Option<String>,
    /// Working directory (defaults to current directory).
    #[arg(long)]
    cwd: Option<String>,
    #[arg(long, conflicts_with = "owner_open_id")]
    chat_id: Option<String>,
    #[arg(long, conflicts_with = "chat_id")]
    owner_open_id: Option<String>,
    #[arg(long = "collaborator")]
    collaborators: Vec<String>,
    #[arg(long)]
    p2p_chat_id: Option<String>,
    /// Runtime backend: `acp`, `herdr`, or `rex`.
    #[arg(long)]
    runtime: Option<String>,
    /// Attach an existing herdr terminal or rex block instead of spawning a new command.
    #[arg(long, alias = "attach")]
    attach_ref: Option<String>,
    /// Enable opt-in temporary session-scoped hooks.
    #[arg(long, alias = "hooks", conflicts_with = "no_hooks")]
    enable_hooks: bool,
    /// Explicitly disable hooks (overrides preset `hooks = true`).
    #[arg(long)]
    no_hooks: bool,
    #[arg(long)]
    prompt: Option<String>,
    #[arg(long)]
    command: Option<String>,
    #[arg(long = "arg")]
    args: Vec<String>,
    #[arg(long)]
    model: Option<String>,
    #[arg(long, value_delimiter = ',')]
    watch: Vec<String>,
    /// Mention platform user/bot IDs (`id` or `id:Name`) on turn completion, approval, question, or failure.
    #[arg(long = "notify")]
    notify: Vec<String>,
    #[arg(long)]
    sender_name: Option<String>,
    /// Trailing command and arguments after `--` (or extra args when `--agent` is set).
    #[arg(last = true)]
    trailing: Vec<String>,
}

#[derive(Debug, clap::Args)]
struct AttachArgs {
    /// Existing terminal or block reference (e.g. `t2` or `session:xxx:block:yyy`).
    attach_ref: String,
    /// Optional initial prompt message.
    prompt: Option<String>,
    /// Target execution node (`local` or remote node name).
    #[arg(long)]
    node: Option<String>,
    #[arg(long)]
    platform: Option<ImPlatform>,
    #[arg(long)]
    title: Option<String>,
    #[arg(long)]
    cwd: Option<String>,
    #[arg(long, conflicts_with = "owner_open_id")]
    chat_id: Option<String>,
    #[arg(long, conflicts_with = "chat_id")]
    owner_open_id: Option<String>,
    #[arg(long = "collaborator")]
    collaborators: Vec<String>,
    #[arg(long)]
    p2p_chat_id: Option<String>,
    #[arg(long)]
    runtime: Option<String>,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum ServiceRoleArg {
    Server,
    Node,
}

impl From<ServiceRoleArg> for service::ServiceRole {
    fn from(value: ServiceRoleArg) -> Self {
        match value {
            ServiceRoleArg::Server => Self::Server,
            ServiceRoleArg::Node => Self::Node,
        }
    }
}

#[derive(Debug, Subcommand)]
enum ServiceAction {
    /// Install and start a background service (macOS launchd / Windows Task Scheduler).
    Install {
        /// Optional listen address override when installing a server service.
        #[arg(long)]
        listen: Option<String>,
        /// Service role (`server` or `node`). Auto-detected from config if omitted.
        #[arg(long, value_enum)]
        role: Option<ServiceRoleArg>,
    },
    /// Refresh and restart the background service.
    Restart {
        #[arg(long)]
        listen: Option<String>,
        #[arg(long, value_enum)]
        role: Option<ServiceRoleArg>,
    },
    /// Stop and remove the background service.
    Uninstall,
    /// Show PID and background service status.
    Status,
}

#[derive(Debug, Subcommand)]
enum SetupAction {
    /// Scan a QR code to create and authorize a Feishu/Lark bot in one step.
    Feishu {
        /// Use international Lark (`open.larksuite.com`) instead of Feishu (`open.feishu.cn`).
        #[arg(long)]
        lark: bool,
    },
    /// Open a pre-configured Slack App Manifest link and save Bot/App tokens.
    Slack,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Print the spindle CLI version.
    Version,
    /// Detect installed agent CLIs and generate ~/.config/spindle/config.toml.
    Init {
        /// Overwrite an existing config.toml.
        #[arg(long)]
        force: bool,
        /// Optional output path (defaults to ~/.config/spindle/config.toml).
        #[arg(long)]
        path: Option<PathBuf>,
        /// Generate a dedicated Hub server config (`[server]` + `[im]`).
        #[arg(long, conflicts_with = "node")]
        server: bool,
        /// Generate a remote execution node config (`[node]` + `[agents]`).
        #[arg(long, conflicts_with = "server")]
        node: bool,
    },
    /// Provision an IM bot interactively (`spindle setup feishu` / `spindle setup slack`).
    Setup {
        #[command(subcommand)]
        action: SetupAction,
    },
    /// Start the unified Spindle gateway server (IM + SQLite + MCP + HTTP/SSE + remote node hub).
    #[command(alias = "daemon")]
    Server {
        /// Listen address (overrides `[server].listen`; defaults to `127.0.0.1:7841`).
        #[arg(long)]
        listen: Option<String>,
        #[arg(long)]
        db: Option<PathBuf>,
        #[arg(long)]
        config: Option<PathBuf>,
        #[arg(long)]
        env_file: Option<PathBuf>,
        /// Run as a pure IM/routing hub without registering the local machine as an execution node.
        #[arg(long)]
        hub_only: bool,
    },
    /// Connect this machine as a remote execution node to a Spindle server.
    Node {
        /// Spindle server URL (e.g. `wss://hub.example.com` or `http://192.168.1.10:7841`).
        #[arg(long)]
        server: Option<String>,
        /// Logical node name (defaults to `[node].name` or hostname).
        #[arg(long)]
        name: Option<String>,
        #[arg(long)]
        config: Option<PathBuf>,
        #[arg(long)]
        env_file: Option<PathBuf>,
    },
    /// Stop the running Spindle server or node process recorded in PID files.
    Stop,
    /// Manage background service registration (macOS launchd / Windows Task Scheduler).
    Service {
        #[command(subcommand)]
        action: ServiceAction,
    },
    /// Check server health.
    Status,
    /// Reload agent presets and gateway settings from config.toml without restarting the server.
    Reload,
    /// Check local config, agent CLI availability in PATH, background service, and server health.
    Doctor {
        #[arg(long)]
        json: bool,
    },
    /// List online execution nodes (local and connected remote nodes).
    Nodes,
    /// List configured agent presets across local and connected nodes.
    Agents,
    /// Spawn or attach a worker session bound to a new IM thread.
    Spawn(Box<SpawnArgs>),
    /// Attach an existing herdr terminal or rex block to a new IM thread.
    Attach(Box<AttachArgs>),
    /// Post a message to a session thread (pass --mention-worker to trigger the worker).
    Post {
        session_id: String,
        text: String,
        #[arg(long)]
        mention_worker: bool,
        /// Interrupt the active turn before sending this message.
        #[arg(long)]
        interrupt: bool,
        /// Optional local file or image paths to upload with the message.
        #[arg(long = "attach")]
        attachments: Vec<String>,
        #[arg(long)]
        sender_name: Option<String>,
        #[arg(long)]
        sender_id: Option<String>,
    },
    /// Cancel the currently active turn without closing the session.
    Cancel { session_id: String },
    /// Resolve a pending approval request.
    Approve {
        session_id: String,
        approval_id: String,
        option_id: String,
        #[arg(long)]
        cancel: bool,
    },
    /// Post an interactive AskUserQuestion card and wait for the answer.
    Ask {
        session_id: String,
        prompt: String,
        #[arg(long)]
        title: Option<String>,
        #[arg(long = "option")]
        options: Vec<String>,
        #[arg(long)]
        multi_select: bool,
        #[arg(long)]
        free_text: bool,
        #[arg(long)]
        placeholder: Option<String>,
        #[arg(long)]
        timeout_secs: Option<u64>,
    },
    /// Read unified context entries for a session thread.
    Context {
        session_id: String,
        #[arg(long)]
        after_entry_id: Option<i64>,
        /// Filter by entry kinds (comma-separated: message,tool_call,approval_request,approval_resolution,question,question_answer,system_note).
        #[arg(long, value_delimiter = ',')]
        kinds: Vec<String>,
        /// Shorthand for `--kinds message` to omit tool call noise.
        #[arg(long)]
        messages_only: bool,
        #[arg(long)]
        limit: Option<usize>,
    },
    /// Wait for a session to emit a matching event and print the event + latest worker reply.
    Wait {
        session_id: String,
        #[arg(long, default_value_t = 0)]
        after_seq: u64,
        /// Event kinds to wait for (defaults to session's --watch or turn_completed/approval_requested/question_asked/session_failed/session_closed).
        #[arg(long = "until", value_delimiter = ',')]
        until: Vec<String>,
        #[arg(long)]
        timeout_secs: Option<u64>,
    },
    /// Query or stream gateway events.
    Events {
        #[arg(long)]
        session_id: Option<String>,
        #[arg(long, default_value_t = 0)]
        after_seq: u64,
        #[arg(long)]
        kinds: Option<String>,
        #[arg(long)]
        limit: Option<usize>,
        #[arg(long)]
        stream: bool,
    },
    /// List sessions.
    Sessions {
        #[arg(long)]
        all: bool,
    },
    /// Close a session and terminate its worker process (or detach an attached terminal).
    Close {
        session_id: String,
        #[arg(long)]
        summary: Option<String>,
    },
    /// Internal cross-platform hook bridge invoked by agent ephemeral hooks.
    #[command(name = "_hook", hide = true)]
    Hook,
    /// Shorthand for `spindle spawn --agent <preset> [prompt] [-- <extra_args...>]`.
    #[command(external_subcommand)]
    Preset(Vec<String>),
}

struct GatewayHookSink(Arc<SpindleGateway>);

#[async_trait]
impl HubHookSink for GatewayHookSink {
    async fn ingest_hook_event(
        &self,
        session_id: &SessionId,
        event: RuntimeHookEvent,
    ) -> SpindleResult<()> {
        self.0.ingest_hook_event(session_id, event).await
    }

    async fn handle_hook_interact(
        &self,
        session_id: &SessionId,
        req: RuntimeInteractRequest,
    ) -> SpindleResult<RuntimeInteractResponse> {
        self.0.handle_hook_interact(session_id, req).await
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();

    // Keep stdout completely clean JSON for Claude Code's ephemeral hook command.
    if matches!(cli.command, Commands::Hook) {
        return hook::run_claude_hook().await;
    }

    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "spindle=info".into()),
        )
        .init();

    let (endpoint, client_token) =
        config::resolve_client_connection(cli.endpoint.as_deref(), cli.token.as_deref());
    let http = reqwest::Client::new();

    match cli.command {
        Commands::Version => println!("spindle {}", env!("CARGO_PKG_VERSION")),
        Commands::Hook => unreachable!(),
        Commands::Init {
            force,
            path,
            server,
            node,
        } => {
            let mode = if server {
                service::InitMode::Server
            } else if node {
                service::InitMode::Node
            } else {
                service::InitMode::AllInOne
            };
            service::run_init(path, force, mode)?;
        }
        Commands::Setup { action } => match action {
            SetupAction::Feishu { lark } => setup::run_setup_feishu(lark).await?,
            SetupAction::Slack => setup::run_setup_slack().await?,
        },
        Commands::Server {
            listen,
            db,
            config,
            env_file,
            hub_only,
        } => run_server(listen, db, config, env_file, cli.token, hub_only).await?,
        Commands::Node {
            server,
            name,
            config,
            env_file,
        } => run_node(server, name, cli.token, config, env_file).await?,
        Commands::Stop => service::stop_daemon().await?,
        Commands::Service { action } => match action {
            ServiceAction::Install { listen, role } => {
                service::service_install(listen.as_deref(), role.map(Into::into))?
            }
            ServiceAction::Restart { listen, role } => {
                service::service_restart(listen.as_deref(), role.map(Into::into))?
            }
            ServiceAction::Uninstall => service::service_uninstall()?,
            ServiceAction::Status => service::service_status()?,
        },
        Commands::Status => {
            let resp: Value = send_json(with_auth(
                http.get(format!("{endpoint}/api/v1/health")),
                client_token.as_deref(),
            ))
            .await?;
            println!("{}", serde_json::to_string_pretty(&resp)?);
        }
        Commands::Reload => {
            let resp: Value = send_json(with_auth(
                http.post(format!("{endpoint}/api/v1/reload")),
                client_token.as_deref(),
            ))
            .await?;
            println!("{}", serde_json::to_string_pretty(&resp)?);
        }
        Commands::Doctor { json } => {
            service::run_doctor(&endpoint, client_token.as_deref(), json).await?
        }
        Commands::Nodes => {
            let resp: Value = send_json(with_auth(
                http.get(format!("{endpoint}/api/v1/nodes")),
                client_token.as_deref(),
            ))
            .await?;
            println!("{}", serde_json::to_string_pretty(&resp)?);
        }
        Commands::Agents => {
            let resp: Value = send_json(with_auth(
                http.get(format!("{endpoint}/api/v1/agents")),
                client_token.as_deref(),
            ))
            .await?;
            println!("{}", serde_json::to_string_pretty(&resp)?);
        }
        Commands::Spawn(spawn) => {
            let resp = dispatch_spawn(&http, &endpoint, client_token.as_deref(), *spawn).await?;
            println!("{}", serde_json::to_string_pretty(&resp)?);
        }
        Commands::Attach(attach) => {
            let spawn = SpawnArgs {
                prompt_pos: attach.prompt,
                node: attach.node,
                agent: None,
                platform: attach.platform,
                title: attach.title,
                cwd: attach.cwd,
                chat_id: attach.chat_id,
                owner_open_id: attach.owner_open_id,
                collaborators: attach.collaborators,
                p2p_chat_id: attach.p2p_chat_id,
                runtime: attach.runtime,
                attach_ref: Some(attach.attach_ref),
                enable_hooks: false,
                no_hooks: false,
                prompt: None,
                command: None,
                args: Vec::new(),
                model: None,
                watch: Vec::new(),
                notify: Vec::new(),
                sender_name: None,
                trailing: Vec::new(),
            };
            let resp = dispatch_spawn(&http, &endpoint, client_token.as_deref(), spawn).await?;
            println!("{}", serde_json::to_string_pretty(&resp)?);
        }
        Commands::Preset(raw) => {
            let Some((preset_name, rest)) = raw.split_first() else {
                bail!("missing agent preset name (run `spindle agents` to list presets)");
            };
            let spawn = parse_preset_shorthand(preset_name, rest)?;
            let resp = dispatch_spawn(&http, &endpoint, client_token.as_deref(), spawn)
                .await
                .with_context(|| {
                    format!(
                        "failed to start preset '{preset_name}' (run `spindle agents` to see configured presets)"
                    )
                })?;
            println!("{}", serde_json::to_string_pretty(&resp)?);
        }
        Commands::Post {
            session_id,
            text,
            mention_worker,
            interrupt,
            attachments,
            sender_name,
            sender_id,
        } => {
            let sender = sender_name.map(|name| Actor {
                kind: ActorKind::HostBot,
                id: sender_id.unwrap_or_else(|| "cli".into()),
                name,
            });
            let encoded_attachments = prepare_post_attachments(&endpoint, attachments)?;
            let body = json!({
                "text": text,
                "attachments": encoded_attachments,
                "sender": sender,
                "mention_worker": mention_worker,
                "interrupt": interrupt,
            });
            let resp: Value = send_json(with_auth(
                http.post(format!("{endpoint}/api/v1/sessions/{session_id}/post"))
                    .json(&body),
                client_token.as_deref(),
            ))
            .await?;
            println!("{}", serde_json::to_string_pretty(&resp)?);
        }
        Commands::Cancel { session_id } => {
            let resp: Value = send_json(with_auth(
                http.post(format!("{endpoint}/api/v1/sessions/{session_id}/cancel")),
                client_token.as_deref(),
            ))
            .await?;
            println!("{}", serde_json::to_string_pretty(&resp)?);
        }
        Commands::Approve {
            session_id,
            approval_id,
            option_id,
            cancel,
        } => {
            let body = json!({
                "approval_id": approval_id,
                "option_id": option_id,
                "cancelled": cancel,
            });
            let resp: Value = send_json(with_auth(
                http.post(format!("{endpoint}/api/v1/sessions/{session_id}/approve"))
                    .json(&body),
                client_token.as_deref(),
            ))
            .await?;
            println!("{}", serde_json::to_string_pretty(&resp)?);
        }
        Commands::Ask {
            session_id,
            prompt,
            title,
            options,
            multi_select,
            free_text,
            placeholder,
            timeout_secs,
        } => {
            let parsed_options: Vec<QuestionOption> = options
                .into_iter()
                .enumerate()
                .map(|(idx, raw)| {
                    let (label, description) = match raw.split_once(':') {
                        Some((l, d)) => (l.trim().to_owned(), Some(d.trim().to_owned())),
                        None => (raw.trim().to_owned(), None),
                    };
                    QuestionOption {
                        id: format!("opt_{}", idx + 1),
                        label,
                        description,
                    }
                })
                .collect();
            let body = json!({
                "title": title,
                "prompt": prompt,
                "options": parsed_options,
                "multi_select": multi_select,
                "allow_free_text": free_text,
                "placeholder": placeholder,
                "timeout_secs": timeout_secs,
            });
            let resp: Value = send_json(with_auth(
                http.post(format!("{endpoint}/api/v1/sessions/{session_id}/ask"))
                    .json(&body),
                client_token.as_deref(),
            ))
            .await?;
            println!("{}", serde_json::to_string_pretty(&resp)?);
        }
        Commands::Context {
            session_id,
            after_entry_id,
            mut kinds,
            messages_only,
            limit,
        } => {
            let mut req = with_auth(
                http.get(format!("{endpoint}/api/v1/sessions/{session_id}/context")),
                client_token.as_deref(),
            );
            if let Some(after) = after_entry_id {
                req = req.query(&[("after_entry_id", after)]);
            }
            if messages_only && !kinds.iter().any(|k| k.eq_ignore_ascii_case("message")) {
                kinds.push("message".into());
            }
            if !kinds.is_empty() {
                req = req.query(&[("kinds", kinds.join(","))]);
            }
            if let Some(limit) = limit {
                req = req.query(&[("limit", limit)]);
            }
            let resp: Value = send_json(req).await?;
            println!("{}", serde_json::to_string_pretty(&resp)?);
        }
        Commands::Wait {
            session_id,
            after_seq,
            until,
            timeout_secs,
        } => {
            let mut req = with_auth(
                http.get(format!("{endpoint}/api/v1/sessions/{session_id}/wait")),
                client_token.as_deref(),
            );
            req = req.query(&[("after_seq", after_seq.to_string())]);
            if !until.is_empty() {
                let parsed = parse_event_kinds(&until)?;
                let csv: Vec<String> = parsed
                    .iter()
                    .map(|k| {
                        serde_json::to_value(k)
                            .expect("event kind serializes")
                            .as_str()
                            .expect("event kind tag")
                            .to_owned()
                    })
                    .collect();
                req = req.query(&[("kinds", csv.join(","))]);
            }
            if let Some(secs) = timeout_secs {
                req = req.query(&[("timeout_secs", secs.to_string())]);
            }
            let resp: Value = send_json(req).await?;
            println!("{}", serde_json::to_string_pretty(&resp)?);
        }
        Commands::Events {
            session_id,
            after_seq,
            kinds,
            limit,
            stream,
        } => {
            let mut req = with_auth(
                http.get(format!("{endpoint}/api/v1/events")),
                client_token.as_deref(),
            );
            req = req.query(&[("after_seq", after_seq.to_string())]);
            if let Some(sid) = session_id {
                req = req.query(&[("session_id", sid)]);
            }
            if let Some(kinds) = kinds {
                req = req.query(&[("kinds", kinds)]);
            }
            if let Some(limit) = limit {
                req = req.query(&[("limit", limit.to_string())]);
            }
            if stream {
                req = req
                    .query(&[("stream", "true")])
                    .header("accept", "text/event-stream");
                let mut resp = req.send().await?;
                if !resp.status().is_success() {
                    bail!("events stream failed: HTTP {}", resp.status());
                }
                while let Some(chunk) = resp.chunk().await? {
                    print!("{}", String::from_utf8_lossy(&chunk));
                }
            } else {
                let resp: Value = send_json(req).await?;
                println!("{}", serde_json::to_string_pretty(&resp)?);
            }
        }
        Commands::Sessions { all } => {
            let resp: Value = send_json(with_auth(
                http.get(format!("{endpoint}/api/v1/sessions"))
                    .query(&[("include_closed", all)]),
                client_token.as_deref(),
            ))
            .await?;
            println!("{}", serde_json::to_string_pretty(&resp)?);
        }
        Commands::Close {
            session_id,
            summary,
        } => {
            let body = json!({ "summary": summary });
            let resp: Value = send_json(with_auth(
                http.post(format!("{endpoint}/api/v1/sessions/{session_id}/close"))
                    .json(&body),
                client_token.as_deref(),
            ))
            .await?;
            println!("{}", serde_json::to_string_pretty(&resp)?);
        }
    }
    Ok(())
}

fn with_auth(req: reqwest::RequestBuilder, token: Option<&str>) -> reqwest::RequestBuilder {
    match token.filter(|t| !t.trim().is_empty()) {
        Some(t) => req.bearer_auth(t),
        None => req,
    }
}

fn prepare_post_attachments(endpoint: &str, attachments: Vec<String>) -> Result<Vec<Value>> {
    if config::is_loopback_url(endpoint) {
        return Ok(attachments.into_iter().map(Value::String).collect());
    }
    let mut out = Vec::with_capacity(attachments.len());
    for raw in attachments {
        let path = Path::new(&raw);
        let filename = path
            .file_name()
            .and_then(|s| s.to_str())
            .ok_or_else(|| anyhow::anyhow!("invalid attachment path '{raw}'"))?
            .to_owned();
        let bytes =
            std::fs::read(path).with_context(|| format!("failed to read attachment '{raw}'"))?;
        let encoded = base64::engine::general_purpose::STANDARD.encode(bytes);
        out.push(json!({
            "filename": filename,
            "content_base64": encoded,
        }));
    }
    Ok(out)
}

fn parse_preset_shorthand(preset: &str, rest: &[String]) -> Result<SpawnArgs> {
    let mut argv = Vec::with_capacity(rest.len() + 3);
    argv.push("spindle-spawn".to_owned());
    argv.push("--agent".to_owned());
    argv.push(preset.to_owned());
    argv.extend(rest.iter().cloned());

    #[derive(Parser)]
    struct Wrapper {
        #[command(flatten)]
        spawn: SpawnArgs,
    }
    let parsed = Wrapper::try_parse_from(argv)?;
    Ok(parsed.spawn)
}

async fn dispatch_spawn(
    http: &reqwest::Client,
    endpoint: &str,
    token: Option<&str>,
    spawn: SpawnArgs,
) -> Result<Value> {
    let cwd = match spawn.cwd {
        Some(cwd) if !cwd.trim().is_empty() => cwd,
        _ => std::env::current_dir()
            .context("failed to determine current directory")?
            .to_string_lossy()
            .into_owned(),
    };
    let target = match (spawn.chat_id, spawn.owner_open_id) {
        (Some(chat_id), None) => Some(ThreadTarget::Group { chat_id }),
        (None, Some(owner_open_id)) => Some(ThreadTarget::DirectUser {
            owner_open_id,
            collaborator_open_ids: spawn.collaborators,
            p2p_chat_id: spawn.p2p_chat_id,
        }),
        (None, None) => None,
        (Some(_), Some(_)) => bail!("provide either --chat-id or --owner-open-id"),
    };

    let (command, args, extra_args) = if spawn.agent.is_some() {
        let explicit_args = (!spawn.args.is_empty()).then_some(spawn.args);
        (spawn.command, explicit_args, spawn.trailing)
    } else if !spawn.trailing.is_empty() && spawn.command.is_none() {
        let mut iter = spawn.trailing.into_iter();
        let cmd = iter.next();
        let mut combined: Vec<String> = iter.collect();
        combined.extend(spawn.args);
        (cmd, Some(combined), Vec::new())
    } else {
        let explicit_args = (!spawn.args.is_empty()).then_some(spawn.args);
        (spawn.command, explicit_args, spawn.trailing)
    };

    let enable_hooks = if spawn.enable_hooks {
        Some(true)
    } else if spawn.no_hooks {
        Some(false)
    } else {
        None
    };

    let prompt = spawn.prompt.or(spawn.prompt_pos);
    let watch_events = parse_event_kinds(&spawn.watch)?;
    let notify_mentions = parse_notify_mentions(&spawn.notify);
    let initiated_by = spawn.sender_name.map(|name| Actor {
        kind: ActorKind::HostBot,
        id: "cli".into(),
        name,
    });

    let body = json!({
        "platform": spawn.platform,
        "node": spawn.node,
        "agent": spawn.agent,
        "title": spawn.title,
        "target": target,
        "cwd": cwd,
        "runtime": spawn.runtime,
        "attach_ref": spawn.attach_ref,
        "enable_hooks": enable_hooks,
        "command": command,
        "args": args,
        "extra_args": extra_args,
        "model": spawn.model,
        "prompt": prompt,
        "watch_events": watch_events,
        "notify_mentions": notify_mentions,
        "initiated_by": initiated_by,
    });
    send_json(with_auth(
        http.post(format!("{endpoint}/api/v1/sessions")).json(&body),
        token,
    ))
    .await
}

fn build_local_runtimes(
    default_runtime: &str,
    hc_bin: String,
    hc_session: Option<String>,
    rex_bin: String,
    rex_session: String,
) -> Vec<Arc<dyn AgentRuntime>> {
    let acp: Arc<dyn AgentRuntime> = Arc::new(AcpRuntime::new());
    let mut herdr_rt = HerdrRuntime::new().with_bin(hc_bin);
    if let Some(session) = hc_session {
        herdr_rt = herdr_rt.with_session(session);
    }
    let herdr: Arc<dyn AgentRuntime> = Arc::new(herdr_rt);
    let rex: Arc<dyn AgentRuntime> = Arc::new(
        RexRuntime::new()
            .with_bin(rex_bin)
            .with_default_session(rex_session),
    );
    let mut runtimes = vec![acp, herdr, rex];
    if let Some(pos) = runtimes.iter().position(|r| r.kind() == default_runtime) {
        let default_rt = runtimes.remove(pos);
        runtimes.insert(0, default_rt);
    }
    runtimes
}

async fn run_server(
    listen: Option<String>,
    db_override: Option<PathBuf>,
    config_file: Option<PathBuf>,
    env_file: Option<PathBuf>,
    token_override: Option<String>,
    hub_only: bool,
) -> Result<()> {
    let cfg = config::load_server_config(
        listen,
        db_override,
        config_file,
        env_file,
        token_override,
        hub_only,
    )?;
    let _pid = service::PidGuard::acquire(cfg.pid_path)?;
    let store = Arc::new(SqliteStore::open(&cfg.db_path)?);

    let runtimes = if cfg.hub_only {
        Vec::new()
    } else {
        build_local_runtimes(
            &cfg.default_runtime,
            cfg.hc_bin,
            cfg.hc_session,
            cfg.rex_bin,
            cfg.rex_session,
        )
    };

    let mut transports: Vec<Arc<dyn ImTransport>> = Vec::with_capacity(cfg.ims.len());
    let mut platform_names = Vec::with_capacity(cfg.ims.len());
    for im_cfg in cfg.ims {
        platform_names.push(im_cfg.platform().to_string());
        let transport: Arc<dyn ImTransport> = match im_cfg {
            config::ImBackendConfig::Feishu(feishu) => Arc::new(FeishuTransport::new(*feishu)?),
            config::ImBackendConfig::Slack(slack) => Arc::new(SlackTransport::new(*slack)?),
            config::ImBackendConfig::Discord(discord) => Arc::new(DiscordTransport::new(*discord)?),
            config::ImBackendConfig::Plugin(plugin) => Arc::new(PluginImTransport::new(*plugin)?),
        };
        transports.push(transport);
    }

    let hub = Arc::new(NodeHub::new());
    let gateway = SpindleGateway::new_multi(
        store,
        transports,
        Some(cfg.default_platform.clone()),
        runtimes,
        cfg.gateway,
    )?;
    gateway.set_node_registry(hub.registry());
    hub.set_hook_sink(Arc::new(GatewayHookSink(gateway.clone())));
    gateway.set_config_reloader(make_config_reloader(
        cfg.listen.clone(),
        cfg.auth_token.clone(),
        cfg.hub_only,
        cfg.config_path.clone(),
        cfg.env_path.clone(),
        cfg.default_platform.clone(),
    ));
    gateway
        .start()
        .await
        .context("failed to start Spindle gateway")?;

    let router = build_router_with_options(gateway, cfg.auth_token.clone(), Some(ws_router(hub)));
    let listener = tokio::net::TcpListener::bind(&cfg.listen)
        .await
        .with_context(|| format!("failed to bind {}", cfg.listen))?;
    tracing::info!(
        addr = %cfg.listen,
        hub_only = cfg.hub_only,
        auth_enabled = cfg.auth_token.is_some(),
        db = %cfg.db_path.display(),
        platforms = %platform_names.join(","),
        default_platform = %cfg.default_platform,
        "spindle server listening"
    );
    axum::serve(listener, router)
        .with_graceful_shutdown(shutdown_signal())
        .await?;
    Ok(())
}

async fn run_node(
    server_override: Option<String>,
    name_override: Option<String>,
    token_override: Option<String>,
    config_file: Option<PathBuf>,
    env_file: Option<PathBuf>,
) -> Result<()> {
    let cfg = config::load_node_config(
        server_override,
        name_override,
        token_override,
        config_file,
        env_file,
    )?;
    let _pid = service::PidGuard::acquire(cfg.pid_path)?;
    let runtimes = build_local_runtimes(
        &cfg.default_runtime,
        cfg.hc_bin,
        cfg.hc_session,
        cfg.rex_bin,
        cfg.rex_session,
    );
    let client = NodeClient::new(
        NodeClientConfig {
            node_id: cfg.node_id.clone(),
            server_url: cfg.server_url.clone(),
            token: cfg.auth_token,
            default_agent: cfg.default_agent,
            default_runtime: cfg.default_runtime,
            agents: cfg.agents,
            attachment_dir: cfg.attachment_dir,
        },
        runtimes,
    )?;
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    tokio::spawn(async move {
        shutdown_signal().await;
        let _ = shutdown_tx.send(true);
    });
    tracing::info!(
        node = %cfg.node_id,
        server = %cfg.server_url,
        "spindle node connecting"
    );
    client.run(shutdown_rx).await?;
    Ok(())
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("install SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = sigterm.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
    tracing::info!("shutting down spindle");
}

fn file_mtime(path: &Path) -> Option<SystemTime> {
    std::fs::metadata(path).ok()?.modified().ok()
}

fn make_config_reloader(
    listen: String,
    auth_token: Option<String>,
    hub_only: bool,
    config_path: PathBuf,
    env_path: PathBuf,
    default_platform: ImPlatform,
) -> ConfigReloader {
    let last_seen = Mutex::new((file_mtime(&config_path), file_mtime(&env_path)));
    Arc::new(move |force: bool| {
        let current = (file_mtime(&config_path), file_mtime(&env_path));
        if !force {
            let guard = last_seen.lock().unwrap_or_else(|e| e.into_inner());
            if *guard == current {
                return Ok(None);
            }
        }
        let next = config::reload_gateway_config(
            &listen,
            auth_token.as_deref(),
            hub_only,
            &config_path,
            &env_path,
            &default_platform,
        )
        .map_err(|e| SpindleError::InvalidInput(e.to_string()))?;
        *last_seen.lock().unwrap_or_else(|e| e.into_inner()) = current;
        Ok(Some(next))
    })
}

async fn send_json(req: reqwest::RequestBuilder) -> Result<Value> {
    let resp = req.send().await?;
    let status = resp.status();
    let text = resp.text().await?;
    if !status.is_success() {
        if let Ok(body) = serde_json::from_str::<Value>(&text)
            && let Some(msg) = body["error"].as_str()
        {
            if let Some(code) = body["code"].as_str() {
                bail!("HTTP {status} [{code}]: {msg}");
            }
            bail!("HTTP {status}: {msg}");
        }
        bail!("HTTP {status}: {text}");
    }
    if text.trim().is_empty() {
        return Ok(Value::Null);
    }
    Ok(serde_json::from_str(&text)?)
}

fn parse_notify_mentions(raw: &[String]) -> Vec<Mention> {
    raw.iter()
        .filter_map(|item| {
            let trimmed = item.trim();
            if trimmed.is_empty() {
                return None;
            }
            let (id, name) = match trimmed.split_once(':') {
                Some((id, name)) if !name.trim().is_empty() => (id.trim(), name.trim()),
                _ => (trimmed, trimmed),
            };
            if id.is_empty() {
                return None;
            }
            Some(Mention {
                id: id.to_owned(),
                name: name.to_owned(),
                is_worker: false,
            })
        })
        .collect()
}

fn parse_event_kinds(raw: &[String]) -> Result<Vec<EventKind>> {
    let mut out = Vec::new();
    for item in raw {
        let trimmed = item.trim();
        if trimmed.is_empty() {
            continue;
        }
        let kind: EventKind = serde_json::from_value(Value::String(trimmed.to_owned()))
            .with_context(|| format!("unknown event kind '{trimmed}'"))?;
        out.push(kind);
    }
    Ok(out)
}
