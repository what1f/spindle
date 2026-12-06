mod config;
mod service;

use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand};
use serde_json::{Value, json};
use spindle_acp::AcpRuntime;
use spindle_core::{
    Actor, ActorKind, AgentRuntime, EventKind, ImPlatform, ImTransport, Mention, QuestionOption,
    SpindleError, ThreadTarget,
};
use spindle_gateway::{ConfigReloader, SpindleGateway, build_router};
use spindle_herdr::HerdrRuntime;
use spindle_im_discord::DiscordTransport;
use spindle_im_feishu::FeishuTransport;
use spindle_im_slack::SlackTransport;
use spindle_plugin::PluginImTransport;
use spindle_rex::RexRuntime;
use spindle_store::SqliteStore;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::SystemTime;

#[derive(Debug, Parser)]
#[command(
    name = "spindle",
    version,
    about = "Bridge coding agents to IM threads"
)]
struct Cli {
    /// Gateway HTTP base URL for client subcommands.
    #[arg(long, global = true, default_value = "http://127.0.0.1:7841")]
    endpoint: String,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, clap::Args)]
struct SpawnArgs {
    /// Optional initial prompt message.
    prompt_pos: Option<String>,
    /// Named agent preset defined in config.toml (`[agents.<name>]`).
    #[arg(long)]
    agent: Option<String>,
    /// Target IM platform (`feishu`, `slack`, `discord`). Defaults to daemon default platform.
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

#[derive(Debug, Subcommand)]
enum ServiceAction {
    /// Install and start a macOS launchd agent for `spindle daemon`.
    Install {
        #[arg(long, default_value = "127.0.0.1:7841")]
        listen: String,
    },
    /// Refresh the launchd plist (including PATH) and restart the daemon service.
    Restart {
        #[arg(long)]
        listen: Option<String>,
    },
    /// Stop and remove the macOS launchd agent.
    Uninstall,
    /// Show daemon PID and launchd status.
    Status,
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
    },
    /// Start the resident Spindle gateway daemon (Feishu/Slack/Discord + ACP/Herdr/Rex + MCP + HTTP/SSE).
    Daemon {
        #[arg(long, default_value = "127.0.0.1:7841")]
        listen: String,
        #[arg(long)]
        db: Option<PathBuf>,
        #[arg(long)]
        config: Option<PathBuf>,
        #[arg(long)]
        env_file: Option<PathBuf>,
    },
    /// Stop the running Spindle daemon recorded in daemon.pid.
    Stop,
    /// Manage background service registration (macOS launchd).
    Service {
        #[command(subcommand)]
        action: ServiceAction,
    },
    /// Check daemon health.
    Status,
    /// Reload agent presets and gateway settings from config.toml without restarting the daemon.
    Reload,
    /// Check local config, agent CLI availability in PATH, launchd service, and daemon health.
    Doctor {
        #[arg(long)]
        json: bool,
    },
    /// List configured agent presets (`[agents.<name>]`).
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
    /// Shorthand for `spindle spawn --agent <preset> [prompt] [-- <extra_args...>]`.
    #[command(external_subcommand)]
    Preset(Vec<String>),
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "spindle=info".into()),
        )
        .init();

    let cli = Cli::parse();
    let endpoint = cli.endpoint.trim_end_matches('/').to_owned();
    let http = reqwest::Client::new();

    match cli.command {
        Commands::Version => println!("spindle {}", env!("CARGO_PKG_VERSION")),
        Commands::Init { force, path } => service::run_init(path, force)?,
        Commands::Daemon {
            listen,
            db,
            config,
            env_file,
        } => run_daemon(listen, db, config, env_file).await?,
        Commands::Stop => service::stop_daemon().await?,
        Commands::Service { action } => match action {
            ServiceAction::Install { listen } => service::service_install(&listen)?,
            ServiceAction::Restart { listen } => service::service_restart(listen.as_deref())?,
            ServiceAction::Uninstall => service::service_uninstall()?,
            ServiceAction::Status => service::service_status()?,
        },
        Commands::Status => {
            let resp: Value = send_json(http.get(format!("{endpoint}/api/v1/health"))).await?;
            println!("{}", serde_json::to_string_pretty(&resp)?);
        }
        Commands::Reload => {
            let resp: Value = send_json(http.post(format!("{endpoint}/api/v1/reload"))).await?;
            println!("{}", serde_json::to_string_pretty(&resp)?);
        }
        Commands::Doctor { json } => service::run_doctor(&endpoint, json).await?,
        Commands::Agents => {
            let resp: Value = send_json(http.get(format!("{endpoint}/api/v1/agents"))).await?;
            println!("{}", serde_json::to_string_pretty(&resp)?);
        }
        Commands::Spawn(spawn) => {
            let resp = dispatch_spawn(&http, &endpoint, *spawn).await?;
            println!("{}", serde_json::to_string_pretty(&resp)?);
        }
        Commands::Attach(attach) => {
            let spawn = SpawnArgs {
                prompt_pos: attach.prompt,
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
            let resp = dispatch_spawn(&http, &endpoint, spawn).await?;
            println!("{}", serde_json::to_string_pretty(&resp)?);
        }
        Commands::Preset(raw) => {
            let Some((preset_name, rest)) = raw.split_first() else {
                bail!("missing agent preset name (run `spindle agents` to list presets)");
            };
            let spawn = parse_preset_shorthand(preset_name, rest)?;
            let resp = dispatch_spawn(&http, &endpoint, spawn)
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
            let body = json!({
                "text": text,
                "attachments": attachments,
                "sender": sender,
                "mention_worker": mention_worker,
                "interrupt": interrupt,
            });
            let resp: Value = send_json(
                http.post(format!("{endpoint}/api/v1/sessions/{session_id}/post"))
                    .json(&body),
            )
            .await?;
            println!("{}", serde_json::to_string_pretty(&resp)?);
        }
        Commands::Cancel { session_id } => {
            let resp: Value =
                send_json(http.post(format!("{endpoint}/api/v1/sessions/{session_id}/cancel")))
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
            let resp: Value = send_json(
                http.post(format!("{endpoint}/api/v1/sessions/{session_id}/approve"))
                    .json(&body),
            )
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
            let resp: Value = send_json(
                http.post(format!("{endpoint}/api/v1/sessions/{session_id}/ask"))
                    .json(&body),
            )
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
            let mut req = http.get(format!("{endpoint}/api/v1/sessions/{session_id}/context"));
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
            let mut req = http.get(format!("{endpoint}/api/v1/sessions/{session_id}/wait"));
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
            let mut req = http.get(format!("{endpoint}/api/v1/events"));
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
            let resp: Value = send_json(
                http.get(format!("{endpoint}/api/v1/sessions"))
                    .query(&[("include_closed", all)]),
            )
            .await?;
            println!("{}", serde_json::to_string_pretty(&resp)?);
        }
        Commands::Close {
            session_id,
            summary,
        } => {
            let body = json!({ "summary": summary });
            let resp: Value = send_json(
                http.post(format!("{endpoint}/api/v1/sessions/{session_id}/close"))
                    .json(&body),
            )
            .await?;
            println!("{}", serde_json::to_string_pretty(&resp)?);
        }
    }
    Ok(())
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

async fn dispatch_spawn(http: &reqwest::Client, endpoint: &str, spawn: SpawnArgs) -> Result<Value> {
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
    send_json(http.post(format!("{endpoint}/api/v1/sessions")).json(&body)).await
}

async fn run_daemon(
    listen: String,
    db_override: Option<PathBuf>,
    config_file: Option<PathBuf>,
    env_file: Option<PathBuf>,
) -> Result<()> {
    let cfg = config::load_daemon_config(listen, db_override, config_file, env_file)?;
    let _pid = service::PidGuard::acquire(cfg.pid_path)?;
    let store = Arc::new(SqliteStore::open(&cfg.db_path)?);

    let acp: Arc<dyn AgentRuntime> = Arc::new(AcpRuntime::new());
    let mut herdr_rt = HerdrRuntime::new().with_bin(cfg.hc_bin);
    if let Some(session) = cfg.hc_session {
        herdr_rt = herdr_rt.with_session(session);
    }
    let herdr: Arc<dyn AgentRuntime> = Arc::new(herdr_rt);
    let rex: Arc<dyn AgentRuntime> = Arc::new(
        RexRuntime::new()
            .with_bin(cfg.rex_bin)
            .with_default_session(cfg.rex_session),
    );
    let mut runtimes = vec![acp, herdr, rex];
    if let Some(pos) = runtimes
        .iter()
        .position(|r| r.kind() == cfg.default_runtime)
    {
        let default_rt = runtimes.remove(pos);
        runtimes.insert(0, default_rt);
    }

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

    let gateway = SpindleGateway::new_multi(
        store,
        transports,
        Some(cfg.default_platform.clone()),
        runtimes,
        cfg.gateway,
    )?;
    gateway.set_config_reloader(make_config_reloader(
        cfg.listen.clone(),
        cfg.config_path.clone(),
        cfg.env_path.clone(),
        cfg.default_platform.clone(),
    ));
    gateway
        .start()
        .await
        .context("failed to start Spindle gateway")?;

    let router = build_router(gateway);
    let listener = tokio::net::TcpListener::bind(&cfg.listen)
        .await
        .with_context(|| format!("failed to bind {}", cfg.listen))?;
    tracing::info!(
        addr = %cfg.listen,
        db = %cfg.db_path.display(),
        platforms = %platform_names.join(","),
        default_platform = %cfg.default_platform,
        "spindle daemon listening"
    );
    axum::serve(listener, router)
        .with_graceful_shutdown(shutdown_signal())
        .await?;
    Ok(())
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        let mut sigterm =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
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
    tracing::info!("shutting down spindle daemon");
}

fn file_mtime(path: &std::path::Path) -> Option<SystemTime> {
    std::fs::metadata(path).ok()?.modified().ok()
}

fn make_config_reloader(
    listen: String,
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
        let next =
            config::reload_gateway_config(&listen, &config_path, &env_path, &default_platform)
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
