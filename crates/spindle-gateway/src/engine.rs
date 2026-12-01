mod approvals;
mod questions;
mod requests;
mod turns;

use chrono::Utc;
use serde_json::{Value, json};
use spindle_core::*;
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use tokio::sync::{Mutex, OnceCell, RwLock, broadcast, mpsc, oneshot};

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

struct Turn {
    card: Box<dyn StreamCardHandle>,
    markdown: String,
    tools: VecDeque<(String, String)>,
}

type LiveSession = Arc<Mutex<ActiveSession>>;

pub struct SpindleGateway {
    active: RwLock<HashMap<SessionId, LiveSession>>,
    bot: OnceCell<BotIdentity>,
    inbound: OnceCell<()>,
    dedicated_group: Mutex<()>,
    publish: Mutex<()>,
    store: Arc<dyn SpindleStore>,
    default_runtime: String,
    runtimes: HashMap<String, Arc<dyn AgentRuntime>>,
    im: Arc<dyn ImTransport>,
    config: GatewayConfig,
    events_tx: broadcast::Sender<SpindleEvent>,
}

impl SpindleGateway {
    pub fn new(
        store: Arc<dyn SpindleStore>,
        runtime: Arc<dyn AgentRuntime>,
        im: Arc<dyn ImTransport>,
        config: GatewayConfig,
    ) -> Arc<Self> {
        let default_kind = runtime.kind().to_owned();
        let mut runtimes = HashMap::new();
        runtimes.insert(default_kind.clone(), runtime);
        Self::with_runtimes(store, default_kind, runtimes, im, config)
    }

    pub fn with_runtimes(
        store: Arc<dyn SpindleStore>,
        default_runtime: impl Into<String>,
        runtimes: HashMap<String, Arc<dyn AgentRuntime>>,
        im: Arc<dyn ImTransport>,
        config: GatewayConfig,
    ) -> Arc<Self> {
        let (events_tx, _) = broadcast::channel(1024);
        Arc::new(Self {
            store,
            default_runtime: default_runtime.into(),
            runtimes,
            im,
            config,
            events_tx,
            active: RwLock::default(),
            bot: OnceCell::new(),
            inbound: OnceCell::new(),
            dedicated_group: Mutex::new(()),
            publish: Mutex::new(()),
        })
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
        &self.im
    }

    pub fn config(&self) -> &GatewayConfig {
        &self.config
    }

    fn messages(&self) -> &'static crate::copy::Messages {
        crate::copy::text(self.config.copy.locale.as_deref())
    }

    pub fn list_agents(&self) -> Value {
        // The launch environment can contain credentials.
        let agents: serde_json::Map<_, _> = self.config.agents.iter().map(|(name, p)| {
            (name.clone(), json!({"runtime":p.runtime,"command":p.command,"args":p.args,"model":p.model,"hooks":p.hooks}))
        }).collect();
        json!({"default_agent": self.config.default_agent, "agents": agents})
    }

    async fn bot(&self) -> SpindleResult<&BotIdentity> {
        self.bot.get_or_try_init(|| self.im.bot_identity()).await
    }

    pub async fn start(self: &Arc<Self>) -> SpindleResult<()> {
        self.bot().await?;
        self.inbound
            .get_or_try_init(|| async {
                let (tx, mut rx) = mpsc::unbounded_channel();
                self.im.start_inbound(tx).await?;
                let gateway = Arc::downgrade(self);
                tokio::spawn(async move {
                    while let Some(event) = rx.recv().await {
                        let Some(gateway) = gateway.upgrade() else {
                            break;
                        };
                        if gateway.receive(event).await.is_err() {
                            tracing::warn!("Could not process an incoming message");
                        }
                    }
                });
                Ok(())
            })
            .await
            .copied()
    }

    async fn receive(self: &Arc<Self>, event: InboundImEvent) -> SpindleResult<()> {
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
            } => {
                if sender.id == self.bot().await?.bot_id {
                    return Ok(());
                }
                let mut session = self
                    .store
                    .find_session_by_thread(platform, &chat_id, &root_message_id)
                    .await?;
                if session.is_none()
                    && let Some(thread) = thread_id.filter(|id| id != &root_message_id)
                {
                    session = self
                        .store
                        .find_session_by_thread(platform, &chat_id, &thread)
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
                let notify = mentions.iter().any(|m| !is_worker(&session, m));
                let entry = self
                    .message(&session, sender, text, mentions, message_id, notify)
                    .await?;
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
                if platform != self.im.platform() {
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
                if platform == self.im.platform() {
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
        target: &ThreadTarget,
        title: &str,
        prompt: Option<String>,
        id: &SessionId,
    ) -> SpindleResult<ThreadRef> {
        let platform = self.im.platform();
        let owner = match target {
            ThreadTarget::DirectUser { owner_open_id, .. } => Some(owner_open_id),
            ThreadTarget::Group { .. } => None,
        };
        // Concurrent spawns for a direct user must see the first newly created group.
        let _guard = if owner.is_some() {
            Some(self.dedicated_group.lock().await)
        } else {
            None
        };
        let existing_topic_group_id = match owner {
            Some(owner) => self.store.get_dedicated_group(platform, owner).await?,
            None => None,
        };
        let thread = self
            .im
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
                .set_dedicated_group(platform, owner, &thread.chat_id)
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
        let preset =
            if let Some(name) = &req.agent {
                Some(self.config.agents.get_key_value(name).ok_or_else(|| {
                    SpindleError::NotFound(self.messages().agent_not_found.into())
                })?)
            } else if req.runtime.is_none() && req.command.is_none() && req.attach_ref.is_none() {
                self.config
                    .default_agent
                    .as_ref()
                    .and_then(|name| self.config.agents.get_key_value(name))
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
            .unwrap_or(&self.default_runtime);
        let runtime = self.runtimes.get(runtime_name).cloned().ok_or_else(|| {
            SpindleError::InvalidInput(format!("Unknown runtime '{runtime_name}'"))
        })?;
        let target = req
            .target
            .as_ref()
            .or(self.config.default_target.as_ref())
            .ok_or_else(|| SpindleError::InvalidInput(self.messages().missing_target.into()))?;
        let is_default_acp = runtime.kind() == "acp";
        let mut args = match preset {
            Some(p) => req.args.unwrap_or_else(|| p.args.clone()),
            None if req.command.is_none()
                && is_default_acp
                && req.args.as_ref().is_none_or(Vec::is_empty) =>
            {
                self.config.default_agent_args.clone()
            }
            None => req.args.unwrap_or_default(),
        };
        args.extend(req.extra_args);
        let command = req
            .command
            .or_else(|| preset.map(|p| p.command.clone()))
            .unwrap_or_else(|| {
                if is_default_acp {
                    self.config.default_agent_command.clone()
                } else {
                    String::new()
                }
            });
        let enable_hooks = req
            .enable_hooks
            .unwrap_or_else(|| preset.is_some_and(|p| p.hooks));
        let mut env = preset.map(|p| p.env.clone()).unwrap_or_default();
        env.extend(req.env);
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
        let bot = self.bot().await?;
        let id = SessionId::new();
        let thread = self
            .create_thread(target, &title, req.prompt.clone(), &id)
            .await?;
        let hook_endpoint = if enable_hooks {
            self.config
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
                        self.config.default_model.clone()
                    } else {
                        None
                    }
                }),
            attach_ref: req.attach_ref.clone(),
            enable_hooks,
            hook_endpoint,
        };
        let (tx, rx) = mpsc::unbounded_channel();
        let handle = runtime.spawn(spec, tx).await?;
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
            runtime_kind: runtime.kind().into(),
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
            metadata,
            created_at: now,
            updated_at: now,
        };
        if let Err(error) = self.store.create_session(session.clone()).await {
            let _ = handle.close().await;
            return Err(error);
        }
        let live = Arc::new(Mutex::new(ActiveSession {
            session,
            handle: Arc::from(handle),
            turn: None,
            queued: VecDeque::new(),
            approvals: HashMap::new(),
            hook_approvals: HashMap::new(),
            pending_questions: HashMap::new(),
            discard_cancelled_updates: false,
            exited: false,
        }));
        let mut active = live.lock().await;
        self.active.write().await.insert(id.clone(), live.clone());
        self.drive_agent_events(live.clone(), rx);
        self.emit(
            &id,
            EventKind::SessionCreated,
            json!({"session": active.session}),
        )
        .await?;
        if let Some(prompt) = req.prompt {
            let session = &active.session;
            self.message(
                session,
                req.initiated_by.unwrap_or_else(host),
                prompt.clone(),
                vec![],
                session.thread.root_message_id.clone(),
                false,
            )
            .await?;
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
            .record_outbound_message_id(thread.platform, id)
            .await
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
        text: String,
        mentions: Vec<Mention>,
        message_id: String,
        notify: bool,
    ) -> SpindleResult<ContextEntry> {
        let entry = self
            .store
            .append_context(NewContextEntry {
                session_id: session.id.clone(),
                kind: ContextEntryKind::Message,
                actor,
                text,
                mentions,
                im_message_id: Some(message_id),
                metadata: Value::Null,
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
        let id = self
            .im
            .post_in_thread(
                &session.thread,
                OutboundMessage {
                    text: req.text.clone(),
                    mentions: mentions.clone(),
                    author_label: Some(sender.name.clone()),
                },
            )
            .await?;
        self.record_outbound(&session.thread, &id).await?;
        let notify = mentions.iter().any(|m| !is_worker(&session, m));
        let entry = self
            .message(&session, sender, req.text, mentions, id, notify)
            .await?;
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
            if interrupt && active.turn.is_some() {
                self.cancel_active_turn(active).await?;
            }
            if active.turn.is_some()
                || (active.discard_cancelled_updates && active.session.runtime_kind == "acp")
            {
                active.queued.push_back(entry.text.clone());
            } else {
                self.start_turn(active, entry.text.clone()).await?;
            }
        }
        Ok(())
    }

    pub async fn get_context(&self, query: ContextQuery) -> SpindleResult<Vec<ContextEntry>> {
        self.store
            .list_context(&query.session_id, query.after_entry_id, query.limit)
            .await
    }

    pub async fn query_events(&self, query: EventQuery) -> SpindleResult<Vec<SpindleEvent>> {
        self.store.query_events(query).await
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
            if let Some(turn) = active.turn.take() {
                let _ = turn
                    .card
                    .finish(&active.session.title, &turn.markdown, "closed")
                    .await;
            }
            &mut active.session
        } else {
            &mut stored
        };
        self.set_state(session, SessionState::Closed).await?;
        self.active.write().await.remove(&req.session_id);
        let body = req.summary.as_deref().unwrap_or(self.messages().closed);
        let note = self
            .im
            .post_status_note(&session.thread, &session.title, body)
            .await;
        if let Ok(id) = &note {
            self.record_outbound(&session.thread, id).await?;
        }
        self.emit(
            &session.id,
            EventKind::SessionClosed,
            json!({"summary":req.summary}),
        )
        .await?;
        note.map(|_| ())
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
