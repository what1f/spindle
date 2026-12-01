mod config;

use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand};
use serde_json::{Value, json};
use spindle_acp::AcpRuntime;
use spindle_core::{Actor, ActorKind, AgentRuntime, EventKind, ThreadTarget};
use spindle_gateway::{SpindleGateway, build_router};
use spindle_herdr::HerdrRuntime;
use spindle_im_feishu::FeishuTransport;
use spindle_rex::RexRuntime;
use spindle_store::SqliteStore;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

#[derive(Debug, Parser)]
#[command(name = "spindle", about = "Bridge coding agents to IM threads")]
struct Cli {
    /// Gateway HTTP base URL for client subcommands.
    #[arg(long, global = true, default_value = "http://127.0.0.1:7841")]
    endpoint: String,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, clap::Args)]
struct SpawnArgs {
    #[arg(long)]
    title: String,
    #[arg(long)]
    cwd: String,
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
    #[arg(long)]
    attach_ref: Option<String>,
    /// Enable opt-in temporary session-scoped hooks (defaults to false).
    #[arg(long)]
    enable_hooks: bool,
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
    #[arg(long)]
    sender_name: Option<String>,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Start the resident Spindle gateway daemon (Feishu WS + ACP/Herdr/Rex + MCP + HTTP/SSE).
    Daemon {
        #[arg(long, default_value = "127.0.0.1:7841")]
        listen: String,
        #[arg(long)]
        db: Option<PathBuf>,
        #[arg(long)]
        env_file: Option<PathBuf>,
    },
    /// Check daemon health.
    Status,
    /// Spawn or attach a worker session bound to a new IM thread.
    Spawn(Box<SpawnArgs>),
    /// Post a message to a session thread (pass --mention-worker to trigger the worker).
    Post {
        session_id: String,
        text: String,
        #[arg(long)]
        mention_worker: bool,
        #[arg(long)]
        sender_name: Option<String>,
        #[arg(long)]
        sender_id: Option<String>,
    },
    /// Resolve a pending approval request.
    Approve {
        session_id: String,
        approval_id: String,
        option_id: String,
        #[arg(long)]
        cancel: bool,
    },
    /// Read unified context entries for a session thread.
    Context {
        session_id: String,
        #[arg(long)]
        after_entry_id: Option<i64>,
        #[arg(long)]
        limit: Option<usize>,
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
    /// Close a session and terminate its worker process.
    Close {
        session_id: String,
        #[arg(long)]
        summary: Option<String>,
    },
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
        Commands::Daemon {
            listen,
            db,
            env_file,
        } => run_daemon(listen, db, env_file).await?,
        Commands::Status => {
            let resp: Value = send_json(http.get(format!("{endpoint}/api/v1/health"))).await?;
            println!("{}", serde_json::to_string_pretty(&resp)?);
        }
        Commands::Spawn(spawn) => {
            let SpawnArgs {
                title,
                cwd,
                chat_id,
                owner_open_id,
                collaborators,
                p2p_chat_id,
                runtime,
                attach_ref,
                enable_hooks,
                prompt,
                command,
                args,
                model,
                watch,
                sender_name,
            } = *spawn;
            let target = match (chat_id, owner_open_id) {
                (Some(chat_id), None) => ThreadTarget::Group { chat_id },
                (None, Some(owner_open_id)) => ThreadTarget::DirectUser {
                    owner_open_id,
                    collaborator_open_ids: collaborators,
                    p2p_chat_id,
                },
                _ => bail!("provide either --chat-id or --owner-open-id"),
            };
            let watch_events = parse_event_kinds(&watch)?;
            let initiated_by = sender_name.map(|name| Actor {
                kind: ActorKind::HostBot,
                id: "cli".into(),
                name,
            });
            let body = json!({
                "title": title,
                "target": target,
                "cwd": cwd,
                "runtime": runtime,
                "attach_ref": attach_ref,
                "enable_hooks": enable_hooks,
                "command": command,
                "args": args,
                "model": model,
                "prompt": prompt,
                "watch_events": watch_events,
                "initiated_by": initiated_by,
            });
            let resp: Value =
                send_json(http.post(format!("{endpoint}/api/v1/sessions")).json(&body)).await?;
            println!("{}", serde_json::to_string_pretty(&resp)?);
        }
        Commands::Post {
            session_id,
            text,
            mention_worker,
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
                "sender": sender,
                "mention_worker": mention_worker,
            });
            let resp: Value = send_json(
                http.post(format!("{endpoint}/api/v1/sessions/{session_id}/post"))
                    .json(&body),
            )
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
        Commands::Context {
            session_id,
            after_entry_id,
            limit,
        } => {
            let mut req = http.get(format!("{endpoint}/api/v1/sessions/{session_id}/context"));
            if let Some(after) = after_entry_id {
                req = req.query(&[("after_entry_id", after)]);
            }
            if let Some(limit) = limit {
                req = req.query(&[("limit", limit)]);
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

async fn run_daemon(
    listen: String,
    db_override: Option<PathBuf>,
    env_file: Option<PathBuf>,
) -> Result<()> {
    let cfg = config::load_daemon_config(listen, db_override, env_file)?;
    let store = Arc::new(SqliteStore::open(&cfg.db_path)?);
    let mut runtimes: HashMap<String, Arc<dyn AgentRuntime>> = HashMap::new();
    runtimes.insert("acp".into(), Arc::new(AcpRuntime::new()));
    let mut herdr = HerdrRuntime::new().with_bin(cfg.hc_bin);
    if let Some(session) = cfg.hc_session {
        herdr = herdr.with_session(session);
    }
    runtimes.insert("herdr".into(), Arc::new(herdr));
    runtimes.insert(
        "rex".into(),
        Arc::new(
            RexRuntime::new()
                .with_bin(cfg.rex_bin)
                .with_default_session(cfg.rex_session),
        ),
    );
    let im = Arc::new(FeishuTransport::new(cfg.feishu)?);
    let gateway =
        SpindleGateway::with_runtimes(store, cfg.default_runtime, runtimes, im, cfg.gateway);
    gateway
        .start()
        .await
        .context("failed to start Spindle gateway")?;

    let router = build_router(gateway);
    let listener = tokio::net::TcpListener::bind(&cfg.listen)
        .await
        .with_context(|| format!("failed to bind {}", cfg.listen))?;
    tracing::info!(addr = %cfg.listen, db = %cfg.db_path.display(), "spindle daemon listening");
    axum::serve(listener, router)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
            tracing::info!("shutting down spindle daemon");
        })
        .await?;
    Ok(())
}

async fn send_json(req: reqwest::RequestBuilder) -> Result<Value> {
    let resp = req.send().await?;
    let status = resp.status();
    let text = resp.text().await?;
    if !status.is_success() {
        bail!("HTTP {status}: {text}");
    }
    if text.trim().is_empty() {
        return Ok(Value::Null);
    }
    Ok(serde_json::from_str(&text)?)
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
