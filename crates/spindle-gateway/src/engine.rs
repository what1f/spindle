mod approvals;
mod context;
mod questions;
mod reconcile;
mod requests;
mod turns;

use chrono::Utc;
use serde_json::{Value, json};
use spindle_core::*;
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, RwLock as StdRwLock};
use std::time::Duration;
use tokio::sync::{Mutex, OnceCell, RwLock, broadcast, mpsc, oneshot};

pub type ConfigReloader = Arc<dyn Fn(bool) -> SpindleResult<Option<GatewayConfig>> + Send + Sync>;

pub use reconcile::ReconcileReport;
pub use requests::*;

struct ActiveSession {
    session: SessionRecord,
    handle: Arc<dyn AgentSessionHandle>,
    turn: Option<Turn>,
    queued: VecDeque<String>,
    approvals: HashMap<ApprovalId, Vec<ApprovalOption>>,
    hook_approvals: HashMap<ApprovalId, oneshot::Sender<ApprovalDecision>>,
    pending_questions: HashMap<QuestionId, questions::PendingQuestion>,
    discard_cancelled_updates: bool,
    exited: bool,
}

impl ActiveSession {
    fn new_live(session: SessionRecord, handle: Box<dyn AgentSessionHandle>) -> LiveSession {
        Arc::new(Mutex::new(Self {
            session,
            handle: Arc::from(handle),
            turn: None,
            queued: VecDeque::new(),
            approvals: HashMap::new(),
            hook_approvals: HashMap::new(),
            pending_questions: HashMap::new(),
            discard_cancelled_updates: false,
            exited: false,
        }))
    }
}

struct Turn {
    card: Box<dyn StreamCardHandle>,
    segments: Vec<StreamSegment>,
    next_segment: usize,
    thinking_started: HashMap<String, tokio::time::Instant>,
    tool_started: HashMap<String, tokio::time::Instant>,
}

type LiveSession = Arc<Mutex<ActiveSession>>;

#[derive(Default)]
struct PlatformState {
    dedicated_group: Mutex<()>,
    bot: OnceCell<BotIdentity>,
    inbound: OnceCell<()>,
}

pub struct SpindleGateway {
    active: RwLock<HashMap<SessionId, LiveSession>>,
    platforms: HashMap<ImPlatform, PlatformState>,
    default_platform: ImPlatform,
    recovery: Mutex<()>,
    publish: Mutex<()>,
    store: Arc<dyn SpindleStore>,
    default_runtime: String,
    runtimes: HashMap<String, Arc<dyn AgentRuntime>>,
    ims: HashMap<ImPlatform, Arc<dyn ImTransport>>,
    config: StdRwLock<GatewayConfig>,
    config_reloader: StdRwLock<Option<ConfigReloader>>,
    node_registry: StdRwLock<Option<Arc<dyn NodeRegistry>>>,
    started_at: chrono::DateTime<Utc>,
    events_tx: broadcast::Sender<SpindleEvent>,
}

impl SpindleGateway {
    /// Register a single transport. The first runtime is the default.
    pub fn new(
        store: Arc<dyn SpindleStore>,
        im: Arc<dyn ImTransport>,
        runtimes: Vec<Arc<dyn AgentRuntime>>,
        config: GatewayConfig,
    ) -> Arc<Self> {
        Self::new_multi(store, vec![im], None, runtimes, config)
            .expect("register at least one runtime and use distinct runtime kinds")
    }

    /// The first transport and runtime are the defaults unless explicitly selected.
    pub fn new_multi(
        store: Arc<dyn SpindleStore>,
        ims: Vec<Arc<dyn ImTransport>>,
        default_platform: Option<ImPlatform>,
        runtimes: Vec<Arc<dyn AgentRuntime>>,
        config: GatewayConfig,
    ) -> SpindleResult<Arc<Self>> {
        let messages = crate::copy::text(config.copy.locale.as_deref());
        let default_runtime = runtimes
            .first()
            .map(|r| r.kind().to_owned())
            .or_else(|| (!config.local_node_enabled).then(|| "acp".to_owned()))
            .ok_or_else(|| SpindleError::InvalidInput(messages.missing_runtime.into()))?;
        let mut registered = HashMap::new();
        for runtime in runtimes {
            if registered
                .insert(runtime.kind().to_owned(), runtime)
                .is_some()
            {
                return Err(SpindleError::InvalidInput(
                    messages.duplicate_runtime.into(),
                ));
            }
        }
        Self::registered(
            store,
            ims,
            default_platform,
            registered,
            default_runtime,
            config,
        )
    }

    pub fn with_runtimes(
        store: Arc<dyn SpindleStore>,
        default_runtime: impl Into<String>,
        runtimes: HashMap<String, Arc<dyn AgentRuntime>>,
        im: Arc<dyn ImTransport>,
        config: GatewayConfig,
    ) -> Arc<Self> {
        Self::registered(
            store,
            vec![im],
            None,
            runtimes,
            default_runtime.into(),
            config,
        )
        .expect("single transport registered")
    }

    fn registered(
        store: Arc<dyn SpindleStore>,
        transports: Vec<Arc<dyn ImTransport>>,
        default_platform: Option<ImPlatform>,
        runtimes: HashMap<String, Arc<dyn AgentRuntime>>,
        default_runtime: String,
        config: GatewayConfig,
    ) -> SpindleResult<Arc<Self>> {
        let messages = crate::copy::text(config.copy.locale.as_deref());
        let default_platform = default_platform
            .or_else(|| transports.first().map(|im| im.platform()))
            .ok_or_else(|| SpindleError::InvalidInput(messages.missing_platform.into()))?;
        let mut ims = HashMap::new();
        for im in transports {
            if ims.insert(im.platform(), im).is_some() {
                return Err(SpindleError::InvalidInput(
                    messages.duplicate_platform.into(),
                ));
            }
        }
        if !ims.contains_key(&default_platform) {
            return Err(SpindleError::InvalidInput(
                messages.unavailable_platform.into(),
            ));
        }
        let platforms = ims
            .keys()
            .map(|p| (p.clone(), PlatformState::default()))
            .collect();
        let (events_tx, _) = broadcast::channel(1024);
        Ok(Arc::new(Self {
            store,
            runtimes,
            default_runtime,
            ims,
            default_platform,
            platforms,
            config: StdRwLock::new(config),
            config_reloader: StdRwLock::new(None),
            node_registry: StdRwLock::new(None),
            started_at: Utc::now(),
            events_tx,
            active: RwLock::default(),
            recovery: Mutex::new(()),
            publish: Mutex::new(()),
        }))
    }

    pub fn subscribe_events(&self) -> broadcast::Receiver<SpindleEvent> {
        self.events_tx.subscribe()
    }

    pub fn store(&self) -> &Arc<dyn SpindleStore> {
        &self.store
    }

    pub fn runtime(&self) -> &Arc<dyn AgentRuntime> {
        self.runtimes
            .get(&self.default_runtime)
            .expect("default runtime registered")
    }

    pub fn runtime_kinds(&self) -> Vec<String> {
        let mut kinds: Vec<String> = self.runtimes.keys().cloned().collect();
        kinds.sort();
        kinds
    }

    pub fn im(&self) -> &Arc<dyn ImTransport> {
        &self.ims[&self.default_platform]
    }

    pub fn config(&self) -> GatewayConfig {
        self.config
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub fn set_config_reloader(&self, reloader: ConfigReloader) {
        *self
            .config_reloader
            .write()
            .unwrap_or_else(|e| e.into_inner()) = Some(reloader);
    }

    pub fn set_node_registry(&self, registry: Arc<dyn NodeRegistry>) {
        *self
            .node_registry
            .write()
            .unwrap_or_else(|e| e.into_inner()) = Some(registry);
    }

    fn node_registry(&self) -> Option<Arc<dyn NodeRegistry>> {
        self.node_registry
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub(crate) fn is_local_node(&self, node_id: &str) -> bool {
        let cfg = self.config();
        node_id == LOCAL_NODE_ID || node_id == cfg.local_node_id
    }

    pub(crate) async fn stage_attachment_if_remote(
        &self,
        session: &SessionRecord,
        attachment: &Attachment,
    ) -> Attachment {
        if self.is_local_node(&session.node_id) {
            return attachment.clone();
        }
        let Some(registry) = self.node_registry() else {
            return attachment.clone();
        };
        match registry
            .stage_attachment(&session.node_id, &session.id, attachment)
            .await
        {
            Ok(staged) => staged,
            Err(err) => {
                tracing::warn!(
                    session = %session.id,
                    node = %session.node_id,
                    file = %attachment.filename,
                    error = %err,
                    "failed to stage attachment on remote node"
                );
                attachment.clone()
            }
        }
    }

    pub async fn list_nodes(&self) -> Vec<NodeInfo> {
        self.refresh_config_if_changed();
        let cfg = self.config();
        let mut nodes = Vec::new();
        if cfg.local_node_enabled {
            nodes.push(NodeInfo {
                id: cfg.local_node_id.clone(),
                os: std::env::consts::OS.to_owned(),
                arch: std::env::consts::ARCH.to_owned(),
                is_local: true,
                status: NodeStatus::Online,
                default_agent: cfg.default_agent.clone(),
                default_runtime: self.default_runtime.clone(),
                runtimes: self.runtime_kinds(),
                agents: cfg.agents.clone(),
                connected_at: self.started_at,
            });
        }
        if let Some(registry) = self.node_registry() {
            nodes.extend(registry.list_nodes().await);
        }
        nodes
    }

    pub async fn list_agents_with_nodes(&self) -> Value {
        self.refresh_config_if_changed();
        let config = self.config();
        let agents: serde_json::Map<_, _> = config
            .agents
            .iter()
            .map(|(name, p)| {
                (
                    name.clone(),
                    json!({
                        "runtime": p.runtime,
                        "command": p.command,
                        "args": p.args,
                        "model": p.model,
                        "hooks": p.hooks,
                        "node": config.local_node_id,
                    }),
                )
            })
            .collect();
        let nodes_info = self.list_nodes().await;
        let nodes: Vec<Value> = nodes_info
            .into_iter()
            .map(|node| {
                let node_agents: serde_json::Map<_, _> = node
                    .agents
                    .iter()
                    .map(|(name, p)| {
                        (
                            name.clone(),
                            json!({
                                "runtime": p.runtime,
                                "command": p.command,
                                "args": p.args,
                                "model": p.model,
                                "hooks": p.hooks,
                            }),
                        )
                    })
                    .collect();
                json!({
                    "id": node.id,
                    "os": node.os,
                    "arch": node.arch,
                    "is_local": node.is_local,
                    "status": node.status,
                    "default_agent": node.default_agent,
                    "runtimes": node.runtimes,
                    "agents": node_agents,
                })
            })
            .collect();
        json!({
            "local_node": config.local_node_enabled.then_some(config.local_node_id),
            "default_agent": config.default_agent,
            "agents": agents,
            "nodes": nodes,
        })
    }

    pub fn reload_config(&self) -> SpindleResult<Value> {
        let reloader = self
            .config_reloader
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if let Some(reloader) = reloader
            && let Some(next) = reloader(true)?
        {
            *self.config.write().unwrap_or_else(|e| e.into_inner()) = next;
        }
        Ok(self.agents_snapshot())
    }

    fn refresh_config_if_changed(&self) {
        let reloader = self
            .config_reloader
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if let Some(reloader) = reloader {
            match reloader(false) {
                Ok(Some(next)) => {
                    *self.config.write().unwrap_or_else(|e| e.into_inner()) = next;
                    tracing::info!("reloaded spindle config");
                }
                Ok(None) => {}
                Err(err) => {
                    tracing::warn!(error = %err, "failed to auto-reload spindle config");
                }
            }
        }
    }

    fn messages(&self) -> &'static crate::copy::Messages {
        let locale = self
            .config
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .copy
            .locale
            .clone();
        crate::copy::text(locale.as_deref())
    }

    fn agents_snapshot(&self) -> Value {
        let config = self.config.read().unwrap_or_else(|e| e.into_inner());
        // The launch environment can contain credentials.
        let agents: serde_json::Map<_, _> = config.agents.iter().map(|(name, p)| {
            (name.clone(), json!({"runtime":p.runtime,"command":p.command,"args":p.args,"model":p.model,"hooks":p.hooks}))
        }).collect();
        json!({"default_agent": config.default_agent, "agents": agents})
    }

    pub fn list_agents(&self) -> Value {
        self.refresh_config_if_changed();
        self.agents_snapshot()
    }

    fn transport(&self, platform: &ImPlatform) -> SpindleResult<&dyn ImTransport> {
        self.ims
            .get(platform)
            .map(Arc::as_ref)
            .ok_or_else(|| SpindleError::InvalidInput(self.messages().unavailable_platform.into()))
    }

    async fn bot(&self, platform: &ImPlatform) -> SpindleResult<&BotIdentity> {
        let im = self.transport(platform)?;
        self.platforms[platform]
            .bot
            .get_or_try_init(|| im.bot_identity())
            .await
    }

    pub async fn start(self: &Arc<Self>) -> SpindleResult<()> {
        self.reconcile_on_startup().await?;
        for (platform, im) in &self.ims {
            self.bot(platform).await?;
            self.platforms[platform]
                .inbound
                .get_or_try_init(|| async {
                    let (tx, mut rx) = mpsc::unbounded_channel();
                    im.start_inbound(tx).await?;
                    let gateway = Arc::downgrade(self);
                    let source = platform.clone();
                    tokio::spawn(async move {
                        while let Some(event) = rx.recv().await {
                            let Some(gateway) = gateway.upgrade() else {
                                break;
                            };
                            if gateway.receive(source.clone(), event).await.is_err() {
                                tracing::warn!(platform = %source, "Could not process an incoming message");
                            }
                        }
                    });
                    Ok::<(), SpindleError>(())
                })
                .await?;
        }
        Ok(())
    }

    async fn receive(
        self: &Arc<Self>,
        source: ImPlatform,
        event: InboundImEvent,
    ) -> SpindleResult<()> {
        match event {
            InboundImEvent::ThreadMessage {
                platform,
                chat_id,
                root_message_id,
                thread_id,
                message_id,
                sender,
                text,
                mentions,
                attachments,
            } => {
                if platform != source || sender.id == self.bot(&platform).await?.bot_id {
                    return Ok(());
                }
                let mut session = self
                    .store
                    .find_session_by_thread(platform.clone(), &chat_id, &root_message_id)
                    .await?;
                if session.is_none()
                    && let Some(thread) = thread_id.filter(|id| id != &root_message_id)
                {
                    session = self
                        .store
                        .find_session_by_thread(platform.clone(), &chat_id, &thread)
                        .await?;
                }
                let Some(session) = session else {
                    return Ok(());
                };
                let live = self.live(&session.id).await;
                let mut active = match &live {
                    Some(live) => Some(live.lock().await),
                    None => None,
                };
                // The outbound sender records its message ID before releasing this session lock.
                if self
                    .store
                    .is_outbound_message_id(platform, &message_id)
                    .await?
                {
                    return Ok(());
                }
                let message = OutboundMessage {
                    text,
                    mentions,
                    attachments,
                    author_label: None,
                };
                let entry = self.message(&session, sender, message, message_id).await?;
                if let Some(active) = active.as_deref_mut() {
                    self.trigger(active, &entry, false).await?;
                }
                Ok(())
            }
            InboundImEvent::ApprovalAction {
                platform,
                session_id,
                approval_id,
                option_id,
                operator,
            } => {
                if platform != source
                    || self.require_session(&session_id).await?.thread.platform != platform
                {
                    return Ok(());
                }
                self.approve_for(
                    &session_id,
                    ApproveRequest {
                        approval_id,
                        option_id,
                        cancelled: false,
                        resolved_by: Some(operator),
                    },
                )
                .await
            }
            InboundImEvent::QuestionAnswered {
                platform,
                session_id,
                question_id,
                selected_option_ids,
                free_text,
                cancelled,
                operator,
            } => {
                if platform == source
                    && self.require_session(&session_id).await?.thread.platform == platform
                {
                    self.answer_question(
                        &session_id,
                        AnswerQuestionRequest {
                            question_id,
                            selected_option_ids,
                            free_text,
                            cancelled,
                            answered_by: Some(operator),
                        },
                    )
                    .await?;
                }
                Ok(())
            }
        }
    }

    async fn create_thread(
        &self,
        platform: &ImPlatform,
        target: &ThreadTarget,
        title: &str,
        prompt: Option<String>,
        id: &SessionId,
    ) -> SpindleResult<ThreadRef> {
        let im = self.transport(platform)?;
        let owner = match target {
            ThreadTarget::DirectUser { owner_open_id, .. } => Some(owner_open_id),
            ThreadTarget::Group { .. } => None,
        };
        // Concurrent spawns for a direct user must see the first newly created group.
        let _guard = if owner.is_some() {
            Some(self.platforms[platform].dedicated_group.lock().await)
        } else {
            None
        };
        let existing_topic_group_id = match owner {
            Some(owner) => {
                self.store
                    .get_dedicated_group(platform.clone(), owner)
                    .await?
            }
            None => None,
        };
        let thread = im
            .create_thread(CreateThreadRequest {
                session_id: id.clone(),
                target: target.clone(),
                existing_topic_group_id,
                title: title.to_owned(),
                subtitle: None,
                initial_prompt: prompt,
            })
            .await?;
        if let Some(owner) = owner {
            self.store
                .set_dedicated_group(platform.clone(), owner, &thread.chat_id)
                .await?;
        }
        self.record_outbound(&thread, &thread.root_message_id)
            .await?;
        if let Some(id) = &thread.p2p_entry_message_id {
            self.record_outbound(&thread, id).await?;
        }
        Ok(thread)
    }

    pub async fn spawn_session(
        self: &Arc<Self>,
        mut req: SpawnRequest,
    ) -> SpindleResult<SessionRecord> {
        self.refresh_config_if_changed();
        let config = self.config();
        let registry = self.node_registry();

        // Resolve target node: explicit `--node` first, then local node if enabled,
        // otherwise auto-match unique remote node advertising the requested preset.
        let requested_node = req
            .node
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let remote_node: Option<NodeInfo> = match requested_node {
            Some(ref node_id) => {
                if config.local_node_enabled
                    && (node_id == LOCAL_NODE_ID || node_id == &config.local_node_id)
                {
                    None
                } else {
                    let Some(reg) = registry.as_ref() else {
                        return Err(SpindleError::NotFound(format!(
                            "Node '{node_id}' is not connected"
                        )));
                    };
                    Some(reg.get_node(node_id).await.ok_or_else(|| {
                        SpindleError::NotFound(format!("Node '{node_id}' is not connected"))
                    })?)
                }
            }
            None => {
                let local_has_requested_agent = req
                    .agent
                    .as_ref()
                    .is_none_or(|name| config.agents.contains_key(name));
                if config.local_node_enabled && local_has_requested_agent {
                    None
                } else if let Some(reg) = registry.as_ref() {
                    let online = reg.list_nodes().await;
                    if let Some(agent_name) = &req.agent {
                        let matches: Vec<NodeInfo> = online
                            .into_iter()
                            .filter(|n| n.agents.contains_key(agent_name))
                            .collect();
                        match matches.len() {
                            1 => Some(matches.into_iter().next().unwrap()),
                            0 => {
                                return Err(SpindleError::NotFound(format!(
                                    "{}: '{agent_name}' (run `spindle agents` to list presets)",
                                    self.messages().agent_not_found
                                )));
                            }
                            _ => {
                                let names: Vec<&str> =
                                    matches.iter().map(|n| n.id.as_str()).collect();
                                return Err(SpindleError::InvalidInput(format!(
                                    "Agent '{agent_name}' is available on multiple nodes ({}); specify `--node`",
                                    names.join(", ")
                                )));
                            }
                        }
                    } else if !config.local_node_enabled {
                        match online.len() {
                            1 => Some(online.into_iter().next().unwrap()),
                            0 => {
                                return Err(SpindleError::InvalidInput(
                                    "No execution nodes connected to this hub".into(),
                                ));
                            }
                            _ => {
                                let names: Vec<&str> =
                                    online.iter().map(|n| n.id.as_str()).collect();
                                return Err(SpindleError::InvalidInput(format!(
                                    "Multiple nodes connected ({}); specify `--node`",
                                    names.join(", ")
                                )));
                            }
                        }
                    } else {
                        None
                    }
                } else if !config.local_node_enabled {
                    return Err(SpindleError::InvalidInput(
                        "No execution nodes connected to this hub".into(),
                    ));
                } else {
                    None
                }
            }
        };

        let (target_node_id, node_agents, node_default_agent, node_default_runtime) =
            match &remote_node {
                Some(node) => (
                    node.id.clone(),
                    &node.agents,
                    node.default_agent.as_deref(),
                    node.default_runtime.as_str(),
                ),
                None => (
                    config.local_node_id.clone(),
                    &config.agents,
                    config.default_agent.as_deref(),
                    self.default_runtime.as_str(),
                ),
            };

        let preset = if let Some(name) = &req.agent {
            Some(node_agents.get_key_value(name).ok_or_else(|| {
                SpindleError::NotFound(format!(
                    "{}: '{name}' on node '{target_node_id}' (run `spindle agents` to list presets)",
                    self.messages().agent_not_found
                ))
            })?)
        } else if req.runtime.is_none() && req.command.is_none() && req.attach_ref.is_none() {
            node_default_agent.and_then(|name| node_agents.get_key_value(name))
        } else {
            None
        };
        let preset_name = preset.map(|(name, _)| name.as_str());
        let preset = preset.map(|(_, preset)| preset);
        let attached_runtime = req.attach_ref.as_deref().map(|reference| {
            if reference.contains("block:") {
                "rex"
            } else {
                "herdr"
            }
        });
        let runtime_name = req
            .runtime
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or(attached_runtime)
            .or_else(|| preset.map(|p| p.runtime.as_str()))
            .unwrap_or(node_default_runtime);
        let runtime: Arc<dyn AgentRuntime> = match &remote_node {
            Some(node) => {
                let reg = registry
                    .as_ref()
                    .ok_or_else(|| SpindleError::Internal("node registry unavailable".into()))?;
                reg.runtime_for(&node.id, runtime_name).await?
            }
            None => self.runtimes.get(runtime_name).cloned().ok_or_else(|| {
                SpindleError::InvalidInput(format!("Unknown runtime '{runtime_name}'"))
            })?,
        };
        let target = req
            .target
            .as_ref()
            .or(config.default_target.as_ref())
            .ok_or_else(|| SpindleError::InvalidInput(self.messages().missing_target.into()))?;
        let is_default_acp = runtime.kind() == "acp";
        let mut args = match preset {
            Some(p) => req.args.unwrap_or_else(|| p.args.clone()),
            None if req.command.is_none()
                && is_default_acp
                && req.args.as_ref().is_none_or(Vec::is_empty) =>
            {
                config.default_agent_args.clone()
            }
            None => req.args.unwrap_or_default(),
        };
        args.extend(req.extra_args);
        let command = req
            .command
            .or_else(|| preset.map(|p| p.command.clone()))
            .unwrap_or_else(|| {
                if is_default_acp {
                    config.default_agent_command.clone()
                } else {
                    String::new()
                }
            });
        let enable_hooks = req
            .enable_hooks
            .unwrap_or_else(|| preset.is_some_and(|p| p.hooks));
        let mut env = preset.map(|p| p.env.clone()).unwrap_or_default();
        env.extend(req.env);
        if enable_hooks
            && remote_node.is_none()
            && let Some(token) = config
                .hook_token
                .as_deref()
                .filter(|t| !t.trim().is_empty())
        {
            env.insert("SPINDLE_HOOK_TOKEN".into(), token.to_owned());
        }
        req.prompt = req.prompt.filter(|p| !p.trim().is_empty());
        let title = req
            .title
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| {
                if let Some(prompt) = &req.prompt {
                    return prompt.trim().chars().take(36).collect();
                }
                let name = preset_name.unwrap_or(if command.is_empty() {
                    runtime_name
                } else {
                    &command
                });
                let dir = std::path::Path::new(&req.cwd)
                    .file_name()
                    .and_then(|s| s.to_str())
                    .unwrap_or(&req.cwd);
                format!("{name} @ {dir}")
            });
        let platform = req
            .platform
            .or_else(|| config.default_platform.clone())
            .unwrap_or_else(|| self.default_platform.clone());
        let bot = self.bot(&platform).await?;
        let id = SessionId::new();
        let hook_endpoint = if enable_hooks {
            config
                .hook_base_url
                .as_deref()
                .map(|base| format!("{}/api/v1/internal/hooks/{id}", base.trim_end_matches('/')))
        } else {
            None
        };
        let spec = SpawnAgentSpec {
            session_id: id.clone(),
            command: command.clone(),
            args,
            cwd: req.cwd.clone(),
            env,
            model: req
                .model
                .or_else(|| preset.and_then(|p| p.model.clone()))
                .or_else(|| {
                    if is_default_acp {
                        config.default_model.clone()
                    } else {
                        None
                    }
                }),
            preserve_on_close: req.attach_ref.is_some(),
            attach_ref: req.attach_ref.clone(),
            enable_hooks,
            hook_endpoint,
        };
        // Start the local worker before posting the IM thread root card so runtime
        // startup failures (e.g. missing command/PATH) never leave orphan IM threads.
        let (tx, rx) = mpsc::unbounded_channel();
        let handle = runtime.spawn(spec, tx).await?;
        let thread = match self
            .create_thread(&platform, target, &title, req.prompt.clone(), &id)
            .await
        {
            Ok(thread) => thread,
            Err(err) => {
                let _ = handle.close().await;
                return Err(err);
            }
        };
        let runtime_meta = handle.metadata();
        let metadata = match (req.metadata, runtime_meta) {
            (Value::Null, rt) => rt,
            (user, Value::Null) => user,
            (Value::Object(mut user), Value::Object(rt)) => {
                user.insert("runtime".into(), Value::Object(rt));
                Value::Object(user)
            }
            (user, rt) => json!({ "user": user, "runtime": rt }),
        };
        let now = Utc::now();
        let session = SessionRecord {
            id: id.clone(),
            title,
            node_id: target_node_id,
            runtime_kind: runtime_name.to_owned(),
            runtime_ref: handle.runtime_ref(),
            owned_runtime: req.attach_ref.is_none(),
            last_seen_entry_id: 0,
            agent_command: if command.is_empty() {
                req.attach_ref.unwrap_or_else(|| runtime.kind().into())
            } else {
                command
            },
            cwd: req.cwd,
            state: SessionState::Idle,
            thread,
            worker_bot_id: bot.bot_id.clone(),
            worker_bot_name: bot.bot_name.clone(),
            watch_events: req.watch_events,
            notify_mentions: req.notify_mentions,
            metadata,
            created_at: now,
            updated_at: now,
        };
        // Publish the stored session and its live handle together with respect to recovery.
        let recovery = self.recovery.lock().await;
        if let Err(error) = self.store.create_session(session.clone()).await {
            let _ = handle.close().await;
            return Err(error);
        }
        let live = ActiveSession::new_live(session, handle);
        let mut active = live.lock().await;
        self.active.write().await.insert(id.clone(), live.clone());
        drop(recovery);
        self.drive_agent_events(live.clone(), rx);
        self.emit(
            &id,
            EventKind::SessionCreated,
            json!({"session": active.session}),
        )
        .await?;
        if let Some(prompt) = req.prompt {
            let session = &active.session;
            let entry = self
                .message(
                    session,
                    req.initiated_by.unwrap_or_else(host),
                    OutboundMessage {
                        text: prompt.clone(),
                        mentions: vec![],
                        attachments: vec![],
                        author_label: None,
                    },
                    session.thread.root_message_id.clone(),
                )
                .await?;
            self.mark_seen(&mut active.session, entry.id).await?;
            self.start_turn(&mut active, prompt).await?;
        }
        Ok(active.session.clone())
    }

    async fn live(&self, id: &SessionId) -> Option<LiveSession> {
        self.active.read().await.get(id).cloned()
    }

    async fn require_live(&self, id: &SessionId) -> SpindleResult<LiveSession> {
        self.live(id)
            .await
            .ok_or_else(|| SpindleError::NotFound("Session not found".into()))
    }

    async fn require_session(&self, id: &SessionId) -> SpindleResult<SessionRecord> {
        self.get_session(id)
            .await?
            .ok_or_else(|| SpindleError::NotFound("Session not found".into()))
    }

    async fn record_outbound(&self, thread: &ThreadRef, id: &str) -> SpindleResult<()> {
        self.store
            .record_outbound_message_id(thread.platform.clone(), id)
            .await
    }

    async fn post_status_note(&self, session: &SessionRecord, body: &str) -> SpindleResult<()> {
        let id = self
            .transport(&session.thread.platform)?
            .post_status_note(&session.thread, &session.title, body)
            .await?;
        self.record_outbound(&session.thread, &id).await
    }

    async fn emit(&self, id: &SessionId, kind: EventKind, payload: Value) -> SpindleResult<()> {
        // Keep broadcast order identical to the sequence assigned by the store.
        let _publishing = self.publish.lock().await;
        let event = self.store.append_event(id, kind, payload).await?;
        let _ = self.events_tx.send(event);
        Ok(())
    }

    async fn set_state(
        &self,
        session: &mut SessionRecord,
        state: SessionState,
    ) -> SpindleResult<()> {
        let from = session.state;
        if from != state {
            self.store.update_session_state(&session.id, state).await?;
            session.state = state;
            session.updated_at = Utc::now();
            self.emit(
                &session.id,
                EventKind::StateChanged,
                json!({"from":from,"to":state,"state":state}),
            )
            .await?;
        }
        Ok(())
    }

    async fn message(
        &self,
        session: &SessionRecord,
        actor: Actor,
        message: OutboundMessage,
        message_id: String,
    ) -> SpindleResult<ContextEntry> {
        let notify = message.mentions.iter().any(|m| !is_worker(session, m));
        let entry = self
            .store
            .append_context(NewContextEntry {
                session_id: session.id.clone(),
                kind: ContextEntryKind::Message,
                actor,
                text: message.text,
                mentions: message.mentions,
                im_message_id: Some(message_id),
                metadata: json!({"attachments": message.attachments}),
            })
            .await?;
        let payload = json!({"entry_id":entry.id, "actor":entry.actor, "text":entry.text,
            "mentions":entry.mentions, "im_message_id":entry.im_message_id});
        self.emit(&session.id, EventKind::MessagePosted, payload.clone())
            .await?;
        if notify {
            self.emit(&session.id, EventKind::Mentioned, payload)
                .await?;
        }
        Ok(entry)
    }

    pub async fn post_message(self: &Arc<Self>, req: PostRequest) -> SpindleResult<ContextEntry> {
        let live = self.live(&req.session_id).await;
        let mut active = match &live {
            Some(live) => Some(live.lock().await),
            None => None,
        };
        let session = self.require_session(&req.session_id).await?;
        if session.state == SessionState::Closed {
            return Err(SpindleError::Conflict("Session is closed".into()));
        }
        let sender = req.sender.unwrap_or_else(host);
        let mut mentions = req.mentions;
        if req.mention_worker && !mentions.iter().any(|m| is_worker(&session, m)) {
            mentions.push(Mention {
                id: session.worker_bot_id.clone(),
                name: session.worker_bot_name.clone(),
                is_worker: true,
            });
        }
        if active.as_ref().is_none_or(|a| a.exited)
            && mentions.iter().any(|m| is_worker(&session, m))
        {
            return Err(SpindleError::Conflict("Worker is offline".into()));
        }
        let message = OutboundMessage {
            text: req.text,
            mentions,
            attachments: req.attachments,
            author_label: Some(sender.name.clone()),
        };
        let id = self
            .transport(&session.thread.platform)?
            .post_in_thread(&session.thread, message.clone())
            .await?;
        self.record_outbound(&session.thread, &id).await?;
        let entry = self.message(&session, sender, message, id).await?;
        if let Some(active) = active.as_deref_mut() {
            self.trigger(active, &entry, req.interrupt && req.mention_worker)
                .await?;
        }
        Ok(entry)
    }

    async fn trigger(
        self: &Arc<Self>,
        active: &mut ActiveSession,
        entry: &ContextEntry,
        interrupt: bool,
    ) -> SpindleResult<()> {
        if !active.exited
            && active.session.state != SessionState::Closed
            && entry.mentions.iter().any(|m| is_worker(&active.session, m))
        {
            let prompt = self.worker_prompt(&active.session, entry).await?;
            if interrupt && active.turn.is_some() {
                self.cancel_active_turn(active).await?;
            }
            self.mark_seen(&mut active.session, entry.id).await?;
            if active.turn.is_some()
                || (active.discard_cancelled_updates && active.session.runtime_kind == "acp")
            {
                active.queued.push_back(prompt);
            } else {
                self.start_turn(active, prompt).await?;
            }
        }
        Ok(())
    }

    pub async fn get_context(&self, query: ContextQuery) -> SpindleResult<Vec<ContextEntry>> {
        self.store
            .list_context(
                &query.session_id,
                query.after_entry_id,
                &query.kinds,
                query.limit,
            )
            .await
    }

    pub async fn query_events(&self, query: EventQuery) -> SpindleResult<Vec<SpindleEvent>> {
        self.store.query_events(query).await
    }

    pub async fn wait_for_event(&self, req: WaitRequest) -> SpindleResult<WaitResult> {
        let initial = self.require_session(&req.session_id).await?;
        let kinds = if !req.kinds.is_empty() {
            req.kinds
        } else if !initial.watch_events.is_empty() {
            initial.watch_events
        } else {
            vec![
                EventKind::TurnCompleted,
                EventKind::ApprovalRequested,
                EventKind::QuestionAsked,
                EventKind::SessionFailed,
                EventKind::SessionClosed,
            ]
        };

        // Subscribe before reading the durable log so no event between query and await is missed.
        let mut rx = self.subscribe_events();
        let mut cursor = req.after_seq;
        if let Some(event) = self
            .store
            .query_events(EventQuery {
                session_id: Some(req.session_id.clone()),
                after_seq: cursor,
                kinds: kinds.clone(),
                limit: Some(1),
            })
            .await?
            .into_iter()
            .next()
        {
            return self
                .build_wait_result(false, Some(event), &req.session_id)
                .await;
        }
        if initial.state == SessionState::Closed {
            return self.build_wait_result(false, None, &req.session_id).await;
        }

        let deadline = req
            .timeout_secs
            .map(|secs| tokio::time::Instant::now() + Duration::from_secs(secs));
        loop {
            let next = match deadline {
                Some(until) => match tokio::time::timeout_at(until, rx.recv()).await {
                    Ok(item) => item,
                    Err(_) => {
                        return self.build_wait_result(true, None, &req.session_id).await;
                    }
                },
                None => rx.recv().await,
            };
            match next {
                Ok(event) => {
                    if event.session_id == req.session_id
                        && event.seq > cursor
                        && kinds.contains(&event.kind)
                    {
                        return self
                            .build_wait_result(false, Some(event), &req.session_id)
                            .await;
                    }
                    if event.session_id == req.session_id && event.seq > cursor {
                        cursor = event.seq;
                        if event.kind == EventKind::SessionClosed {
                            return self.build_wait_result(false, None, &req.session_id).await;
                        }
                    }
                }
                Err(broadcast::error::RecvError::Lagged(_)) => {
                    if let Some(event) = self
                        .store
                        .query_events(EventQuery {
                            session_id: Some(req.session_id.clone()),
                            after_seq: cursor,
                            kinds: kinds.clone(),
                            limit: Some(1),
                        })
                        .await?
                        .into_iter()
                        .next()
                    {
                        return self
                            .build_wait_result(false, Some(event), &req.session_id)
                            .await;
                    }
                    let current = self.require_session(&req.session_id).await?;
                    if current.state == SessionState::Closed {
                        return self.build_wait_result(false, None, &req.session_id).await;
                    }
                }
                Err(broadcast::error::RecvError::Closed) => {
                    return self.build_wait_result(false, None, &req.session_id).await;
                }
            }
        }
    }

    async fn build_wait_result(
        &self,
        timed_out: bool,
        event: Option<SpindleEvent>,
        session_id: &SessionId,
    ) -> SpindleResult<WaitResult> {
        let session = self.require_session(session_id).await?;
        let messages = self
            .store
            .list_context(session_id, None, &[ContextEntryKind::Message], None)
            .await?;
        let last_worker_message = messages
            .into_iter()
            .rev()
            .find(|entry| entry.actor.kind == ActorKind::WorkerAgent && !entry.text.is_empty())
            .map(|entry| entry.text);
        Ok(WaitResult {
            timed_out,
            event,
            session,
            last_worker_message,
        })
    }

    pub(super) async fn notify_watchers(
        &self,
        session: &SessionRecord,
        kind: EventKind,
        note: &str,
    ) {
        if session.notify_mentions.is_empty() {
            return;
        }
        if !session.watch_events.is_empty() && !session.watch_events.contains(&kind) {
            return;
        }
        let Ok(transport) = self.transport(&session.thread.platform) else {
            return;
        };
        match transport
            .post_in_thread(
                &session.thread,
                OutboundMessage {
                    text: note.to_owned(),
                    mentions: session.notify_mentions.clone(),
                    author_label: None,
                    attachments: vec![],
                },
            )
            .await
        {
            Ok(id) => {
                let _ = self.record_outbound(&session.thread, &id).await;
            }
            Err(err) => {
                tracing::warn!(session_id = %session.id, error = %err, "Failed to post watcher notification");
            }
        }
    }

    pub async fn list_sessions(&self, include_closed: bool) -> SpindleResult<Vec<SessionRecord>> {
        self.store.list_sessions(include_closed).await
    }

    pub async fn get_session(&self, id: &SessionId) -> SpindleResult<Option<SessionRecord>> {
        self.store.get_session(id).await
    }

    pub async fn ingest_hook_event(
        &self,
        session_id: &SessionId,
        event: RuntimeHookEvent,
    ) -> SpindleResult<()> {
        let Some(live) = self.live(session_id).await else {
            return Err(SpindleError::NotFound("Session not found".into()));
        };
        let handle = live.lock().await.handle.clone();
        handle.ingest_hook_event(event).await
    }

    pub async fn close_session(self: &Arc<Self>, req: CloseRequest) -> SpindleResult<()> {
        let live = self.live(&req.session_id).await;
        let mut active = match &live {
            Some(live) => Some(live.lock().await),
            None => None,
        };
        let mut stored = self.require_session(&req.session_id).await?;
        if stored.state == SessionState::Closed {
            return Ok(());
        }
        let session = if let Some(active) = active.as_deref_mut() {
            if !active.exited {
                active.handle.close().await?;
            }
            active.exited = true;
            active.queued.clear();
            if let Some(mut turn) = active.turn.take() {
                turn.finalize_thinking();
                let _ = turn
                    .card
                    .finish(&active.session.title, &turn.snapshot(), "closed")
                    .await;
            }
            &mut active.session
        } else {
            &mut stored
        };
        self.set_state(session, SessionState::Closed).await?;
        self.active.write().await.remove(&req.session_id);
        let body = req.summary.as_deref().unwrap_or(self.messages().closed);
        let note = self.post_status_note(session, body).await;
        self.emit(
            &session.id,
            EventKind::SessionClosed,
            json!({"summary":req.summary}),
        )
        .await?;
        note
    }
}

fn is_worker(session: &SessionRecord, mention: &Mention) -> bool {
    mention.is_worker || mention.id == session.worker_bot_id
}

fn host() -> Actor {
    Actor {
        kind: ActorKind::HostBot,
        id: "host".into(),
        name: "Host".into(),
    }
}

fn worker(session: &SessionRecord) -> Actor {
    Actor {
        kind: ActorKind::WorkerAgent,
        id: session.worker_bot_id.clone(),
        name: session.worker_bot_name.clone(),
    }
}
