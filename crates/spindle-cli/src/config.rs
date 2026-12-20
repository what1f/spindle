use anyhow::{Context, Result, bail};
use serde::Deserialize;
use spindle_core::{
    AgentPreset, CopyOverrides, ImPlatform, ImPluginConfig, LOCAL_NODE_ID, ThreadTarget,
};
use spindle_gateway::GatewayConfig;
use spindle_im_discord::DiscordConfig;
use spindle_im_feishu::FeishuConfig;
use spindle_im_slack::SlackConfig;
use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

#[derive(Clone)]
pub enum ImBackendConfig {
    Feishu(Box<FeishuConfig>),
    Slack(Box<SlackConfig>),
    Discord(Box<DiscordConfig>),
    Plugin(Box<ImPluginConfig>),
}

impl ImBackendConfig {
    pub fn platform(&self) -> ImPlatform {
        match self {
            Self::Feishu(_) => ImPlatform::Feishu,
            Self::Slack(_) => ImPlatform::Slack,
            Self::Discord(_) => ImPlatform::Discord,
            Self::Plugin(cfg) => cfg.platform.clone(),
        }
    }
}

#[derive(Clone)]
pub struct ServerConfig {
    pub listen: String,
    pub auth_token: Option<String>,
    pub hub_only: bool,
    pub config_path: PathBuf,
    pub env_path: PathBuf,
    pub db_path: PathBuf,
    pub pid_path: PathBuf,
    pub ims: Vec<ImBackendConfig>,
    pub default_platform: ImPlatform,
    pub gateway: GatewayConfig,
    pub default_runtime: String,
    pub hc_bin: String,
    pub hc_session: Option<String>,
    pub rex_bin: String,
    pub rex_session: String,
}

#[derive(Clone)]
pub struct NodeConfig {
    pub node_id: String,
    pub server_url: String,
    pub auth_token: Option<String>,
    pub pid_path: PathBuf,
    pub attachment_dir: PathBuf,
    pub default_agent: Option<String>,
    pub default_runtime: String,
    pub agents: BTreeMap<String, AgentPreset>,
    pub hc_bin: String,
    pub hc_session: Option<String>,
    pub rex_bin: String,
    pub rex_session: String,
}

#[derive(Debug, Default, Deserialize)]
struct FileConfig {
    #[serde(default)]
    server: ServerSection,
    #[serde(default)]
    node: NodeSection,
    #[serde(default)]
    default_agent: Option<String>,
    #[serde(default)]
    default_runtime: Option<String>,
    #[serde(default)]
    im: ImSection,
    #[serde(default)]
    copy: CopyOverrides,
    #[serde(default)]
    herdr: HerdrSection,
    #[serde(default)]
    rex: RexSection,
    #[serde(default)]
    agents: BTreeMap<String, AgentPreset>,
}

#[derive(Debug, Default, Deserialize)]
struct ServerSection {
    #[serde(default)]
    listen: Option<String>,
    #[serde(default)]
    db: Option<PathBuf>,
    #[serde(default)]
    token: Option<String>,
    #[serde(default)]
    hub_only: Option<bool>,
}

#[derive(Debug, Default, Deserialize)]
struct NodeSection {
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    server_url: Option<String>,
    #[serde(default)]
    token: Option<String>,
    #[serde(default)]
    default_agent: Option<String>,
    #[serde(default)]
    default_runtime: Option<String>,
    #[serde(default)]
    attachment_dir: Option<PathBuf>,
}

#[derive(Debug, Default, Deserialize)]
struct ImSection {
    #[serde(default)]
    default: Option<ImPlatform>,
    #[serde(default)]
    default_owner_open_id: Option<String>,
    #[serde(default)]
    default_chat_id: Option<String>,
    #[serde(default)]
    collaborator_open_ids: Vec<String>,
    #[serde(default)]
    p2p_chat_id: Option<String>,
    #[serde(default)]
    locale: Option<String>,
    #[serde(default)]
    attachment_dir: Option<PathBuf>,
    #[serde(default)]
    feishu: FeishuSection,
    #[serde(default)]
    slack: SlackSection,
    #[serde(default)]
    discord: DiscordSection,
    #[serde(default)]
    plugins: BTreeMap<String, PluginSection>,
}

#[derive(Debug, Default, Deserialize)]
struct PluginSection {
    #[serde(default)]
    enabled: Option<bool>,
    command: String,
    #[serde(default)]
    args: Vec<String>,
    #[serde(default)]
    env: BTreeMap<String, String>,
}

#[derive(Debug, Default, Deserialize)]
struct FeishuSection {
    #[serde(default)]
    enabled: Option<bool>,
    #[serde(default)]
    base_url: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
struct SlackSection {
    #[serde(default)]
    enabled: Option<bool>,
    #[serde(default)]
    api_base_url: Option<String>,
    #[serde(default)]
    default_channel_id: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
struct DiscordSection {
    #[serde(default)]
    enabled: Option<bool>,
    #[serde(default)]
    api_base_url: Option<String>,
    #[serde(default)]
    gateway_url: Option<String>,
    #[serde(default)]
    default_channel_id: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
struct HerdrSection {
    #[serde(default)]
    bin: Option<String>,
    #[serde(default)]
    session: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
struct RexSection {
    #[serde(default)]
    bin: Option<String>,
    #[serde(default)]
    session: Option<String>,
}

pub fn home_dir() -> Option<PathBuf> {
    if let Some(home) = std::env::var_os("HOME").filter(|v| !v.is_empty()) {
        return Some(PathBuf::from(home));
    }
    #[cfg(windows)]
    {
        if let Some(profile) = std::env::var_os("USERPROFILE").filter(|v| !v.is_empty()) {
            return Some(PathBuf::from(profile));
        }
        if let (Some(drive), Some(path)) = (
            std::env::var_os("HOMEDRIVE").filter(|v| !v.is_empty()),
            std::env::var_os("HOMEPATH").filter(|v| !v.is_empty()),
        ) {
            let mut full = drive;
            full.push(path);
            return Some(PathBuf::from(full));
        }
    }
    None
}

pub fn default_config_dir() -> PathBuf {
    home_dir()
        .unwrap_or_else(|| PathBuf::from("."))
        .join(".config")
        .join("spindle")
}

pub fn default_config_file() -> PathBuf {
    default_config_dir().join("config.toml")
}

pub fn default_env_file() -> PathBuf {
    default_config_dir().join("dev.env")
}

pub fn default_db_path() -> PathBuf {
    default_config_dir().join("spindle.db")
}

pub fn default_pid_path() -> PathBuf {
    default_config_dir().join("daemon.pid")
}

pub fn default_node_pid_path() -> PathBuf {
    default_config_dir().join("node.pid")
}

pub fn default_attachment_dir() -> PathBuf {
    default_config_dir().join("attachments")
}

pub fn default_node_name() -> String {
    std::env::var("SPINDLE_NODE_NAME")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .or_else(|| {
            std::env::var("COMPUTERNAME")
                .ok()
                .filter(|s| !s.trim().is_empty())
        })
        .or_else(|| {
            std::env::var("HOSTNAME")
                .ok()
                .filter(|s| !s.trim().is_empty())
        })
        .or_else(|| {
            std::process::Command::new("hostname")
                .output()
                .ok()
                .filter(|o| o.status.success())
                .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_owned())
                .filter(|s| !s.is_empty())
        })
        .map(|raw| {
            raw.trim()
                .trim_end_matches(".local")
                .to_ascii_lowercase()
                .chars()
                .map(|c| {
                    if c.is_ascii_alphanumeric() || matches!(c, '-' | '_') {
                        c
                    } else {
                        '-'
                    }
                })
                .collect()
        })
        .filter(|s: &String| !s.is_empty())
        .unwrap_or_else(|| LOCAL_NODE_ID.to_owned())
}

pub fn load_env_file(path: &Path) -> Result<HashMap<String, String>> {
    let mut map = HashMap::new();
    if !path.exists() {
        return Ok(map);
    }
    let content = std::fs::read_to_string(path)
        .with_context(|| format!("failed to read env file {}", path.display()))?;
    for raw_line in content.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let Some((key, value)) = line.split_once('=') else {
            continue;
        };
        let value = value.trim().trim_matches('"').trim_matches('\'');
        map.insert(key.trim().to_owned(), value.to_owned());
    }
    Ok(map)
}

fn load_toml_config(path: &Path) -> Result<FileConfig> {
    if !path.exists() {
        return Ok(FileConfig::default());
    }
    let content = std::fs::read_to_string(path)
        .with_context(|| format!("failed to read config file {}", path.display()))?;
    toml::from_str(&content)
        .with_context(|| format!("failed to parse TOML config {}", path.display()))
}

fn resolve(file_env: &HashMap<String, String>, key: &str) -> Option<String> {
    std::env::var(key)
        .ok()
        .filter(|v| !v.trim().is_empty())
        .or_else(|| file_env.get(key).cloned().filter(|v| !v.trim().is_empty()))
}

pub fn is_loopback_listen(listen: &str) -> bool {
    if let Ok(addr) = listen.parse::<SocketAddr>() {
        return addr.ip().is_loopback();
    }
    let host = listen
        .rsplit_once(':')
        .map(|(h, _)| h.trim_matches(|c| c == '[' || c == ']'))
        .unwrap_or(listen);
    matches!(host, "127.0.0.1" | "localhost" | "::1")
}

pub fn is_loopback_url(endpoint: &str) -> bool {
    url::Url::parse(endpoint)
        .ok()
        .and_then(|u| u.host_str().map(str::to_owned))
        .is_some_and(|h| matches!(h.as_str(), "127.0.0.1" | "localhost" | "::1"))
}

fn local_hook_base_url(listen: &str) -> String {
    if let Ok(addr) = listen.parse::<SocketAddr>()
        && addr.ip().is_unspecified()
    {
        return format!("http://127.0.0.1:{}", addr.port());
    }
    if let Some((host, port)) = listen.rsplit_once(':')
        && matches!(host, "0.0.0.0" | "::" | "[::]" | "*")
    {
        return format!("http://127.0.0.1:{port}");
    }
    format!("http://{listen}")
}

/// Resolve CLI client `(http_endpoint, optional_bearer_token)` from explicit flags, env, or config.
pub fn resolve_client_connection(
    endpoint_override: Option<&str>,
    token_override: Option<&str>,
) -> (String, Option<String>) {
    let file_cfg = load_toml_config(&default_config_file()).unwrap_or_default();
    let file_env = load_env_file(&default_env_file()).unwrap_or_default();

    let raw_endpoint = endpoint_override
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .or_else(|| resolve(&file_env, "SPINDLE_SERVER_URL"))
        .or(file_cfg.node.server_url)
        .or_else(|| file_cfg.server.listen.map(|l| local_hook_base_url(&l)))
        .unwrap_or_else(|| "http://127.0.0.1:7841".to_owned());

    let http_endpoint = normalize_http_endpoint(&raw_endpoint);

    let token = token_override
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .or_else(|| resolve(&file_env, "SPINDLE_TOKEN"))
        .or(file_cfg.node.token)
        .or(file_cfg.server.token)
        .filter(|s| !s.trim().is_empty());

    (http_endpoint, token)
}

fn normalize_http_endpoint(raw: &str) -> String {
    let trimmed = raw.trim().trim_end_matches('/');
    let replaced = if let Some(rest) = trimmed.strip_prefix("wss://") {
        format!("https://{rest}")
    } else if let Some(rest) = trimmed.strip_prefix("ws://") {
        format!("http://{rest}")
    } else if !trimmed.contains("://") {
        format!("http://{trimmed}")
    } else {
        trimmed.to_owned()
    };
    replaced
        .strip_suffix("/ws/node")
        .unwrap_or(&replaced)
        .trim_end_matches('/')
        .to_owned()
}

pub fn load_server_config(
    listen_override: Option<String>,
    db_override: Option<PathBuf>,
    config_file: Option<PathBuf>,
    env_file: Option<PathBuf>,
    token_override: Option<String>,
    hub_only_flag: bool,
) -> Result<ServerConfig> {
    let cfg_path = config_file.unwrap_or_else(default_config_file);
    let mut file_cfg = load_toml_config(&cfg_path)?;
    let env_path = env_file.unwrap_or_else(default_env_file);
    let file_env = load_env_file(&env_path)?;

    let listen = listen_override
        .filter(|s| !s.trim().is_empty())
        .or_else(|| resolve(&file_env, "SPINDLE_LISTEN"))
        .or(file_cfg.server.listen.clone())
        .unwrap_or_else(|| "127.0.0.1:7841".into());

    let auth_token = token_override
        .filter(|s| !s.trim().is_empty())
        .or_else(|| resolve(&file_env, "SPINDLE_TOKEN"))
        .or(file_cfg.server.token.clone())
        .filter(|s| !s.trim().is_empty());

    if !is_loopback_listen(&listen) && auth_token.is_none() {
        bail!(
            "binding non-loopback address '{listen}' requires an auth token; set SPINDLE_TOKEN in {} or [server].token (or pass --token)",
            env_path.display()
        );
    }

    let hub_only = hub_only_flag || file_cfg.server.hub_only.unwrap_or(false);

    if file_cfg.copy.locale.is_none() {
        file_cfg.copy.locale = file_cfg.im.locale.clone();
    }

    let attachment_dir = file_cfg
        .im
        .attachment_dir
        .clone()
        .or_else(|| resolve(&file_env, "SPINDLE_ATTACHMENT_DIR").map(PathBuf::from))
        .unwrap_or_else(default_attachment_dir);
    std::fs::create_dir_all(&attachment_dir)
        .with_context(|| format!("failed to create directory {}", attachment_dir.display()))?;

    let mut ims = Vec::new();

    // Feishu
    let feishu_id = resolve(&file_env, "SPINDLE_WORKER_APP_ID");
    let feishu_secret = resolve(&file_env, "SPINDLE_WORKER_APP_SECRET");
    let feishu_enabled = match file_cfg.im.feishu.enabled {
        Some(flag) => flag,
        None => feishu_id.is_some() && feishu_secret.is_some(),
    };
    if feishu_enabled {
        let app_id =
            feishu_id.ok_or_else(|| anyhow::anyhow!("SPINDLE_WORKER_APP_ID is required"))?;
        let app_secret = feishu_secret
            .ok_or_else(|| anyhow::anyhow!("SPINDLE_WORKER_APP_SECRET is required"))?;
        let mut feishu = FeishuConfig::new(app_id, app_secret).with_copy(file_cfg.copy.clone());
        feishu.attachment_dir = Some(attachment_dir.clone());
        if let Some(base_url) = file_cfg
            .im
            .feishu
            .base_url
            .clone()
            .or_else(|| resolve(&file_env, "SPINDLE_FEISHU_BASE_URL"))
        {
            feishu.base_url = base_url;
        }
        ims.push(ImBackendConfig::Feishu(Box::new(feishu)));
    }

    // Slack
    let slack_bot = resolve(&file_env, "SPINDLE_SLACK_BOT_TOKEN");
    let slack_app = resolve(&file_env, "SPINDLE_SLACK_APP_TOKEN");
    let slack_enabled = match file_cfg.im.slack.enabled {
        Some(flag) => flag,
        None => slack_bot.is_some() && slack_app.is_some(),
    };
    if slack_enabled {
        let bot_token =
            slack_bot.ok_or_else(|| anyhow::anyhow!("SPINDLE_SLACK_BOT_TOKEN is required"))?;
        let app_token =
            slack_app.ok_or_else(|| anyhow::anyhow!("SPINDLE_SLACK_APP_TOKEN is required"))?;
        let slack = SlackConfig {
            bot_token,
            app_token,
            api_base_url: file_cfg
                .im
                .slack
                .api_base_url
                .clone()
                .or_else(|| resolve(&file_env, "SPINDLE_SLACK_API_BASE_URL")),
            attachment_dir: Some(attachment_dir.clone()),
            default_channel_id: file_cfg
                .im
                .slack
                .default_channel_id
                .clone()
                .or_else(|| resolve(&file_env, "SPINDLE_SLACK_CHANNEL_ID")),
            copy: file_cfg.copy.clone(),
        };
        ims.push(ImBackendConfig::Slack(Box::new(slack)));
    }

    // Discord
    let discord_bot = resolve(&file_env, "SPINDLE_DISCORD_BOT_TOKEN");
    let discord_enabled = match file_cfg.im.discord.enabled {
        Some(flag) => flag,
        None => discord_bot.is_some(),
    };
    if discord_enabled {
        let bot_token =
            discord_bot.ok_or_else(|| anyhow::anyhow!("SPINDLE_DISCORD_BOT_TOKEN is required"))?;
        let discord = DiscordConfig {
            bot_token,
            api_base_url: file_cfg
                .im
                .discord
                .api_base_url
                .clone()
                .or_else(|| resolve(&file_env, "SPINDLE_DISCORD_API_BASE_URL")),
            gateway_url: file_cfg
                .im
                .discord
                .gateway_url
                .clone()
                .or_else(|| resolve(&file_env, "SPINDLE_DISCORD_GATEWAY_URL")),
            attachment_dir: Some(attachment_dir.clone()),
            default_channel_id: file_cfg
                .im
                .discord
                .default_channel_id
                .clone()
                .or_else(|| resolve(&file_env, "SPINDLE_DISCORD_CHANNEL_ID")),
            copy: file_cfg.copy.clone(),
        };
        ims.push(ImBackendConfig::Discord(Box::new(discord)));
    }

    // External stdio JSON-RPC IM plugins (`[im.plugins.<name>]`)
    for (name, plugin) in &file_cfg.im.plugins {
        if plugin.enabled == Some(false) {
            continue;
        }
        let platform: ImPlatform = name
            .parse()
            .map_err(|e: String| anyhow::anyhow!("invalid IM plugin name '{name}': {e}"))?;
        if ims.iter().any(|im| im.platform() == platform) {
            bail!("duplicate IM platform '{platform}' in [im.plugins.{name}]");
        }
        if plugin.command.trim().is_empty() {
            bail!("[im.plugins.{name}].command cannot be empty");
        }
        let mut env: BTreeMap<String, String> = file_env
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        env.extend(plugin.env.clone());
        ims.push(ImBackendConfig::Plugin(Box::new(ImPluginConfig {
            platform,
            command: plugin.command.clone(),
            args: plugin.args.clone(),
            env,
        })));
    }

    if ims.is_empty() {
        bail!(
            "no IM backend configured; run `spindle setup feishu` or set credentials in {} (SPINDLE_WORKER_APP_ID/SECRET, SPINDLE_SLACK_BOT_TOKEN/APP_TOKEN, SPINDLE_DISCORD_BOT_TOKEN)",
            env_path.display()
        );
    }

    let default_platform = match &file_cfg.im.default {
        Some(platform) => {
            if !ims.iter().any(|im| im.platform() == *platform) {
                bail!("configured default IM platform '{platform}' is not enabled");
            }
            platform.clone()
        }
        None => ims[0].platform(),
    };

    let db_path = db_override
        .or_else(|| resolve(&file_env, "SPINDLE_DB_PATH").map(PathBuf::from))
        .or(file_cfg.server.db.clone())
        .unwrap_or_else(default_db_path);
    if let Some(parent) = db_path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("failed to create directory {}", parent.display()))?;
    }

    let gateway = build_gateway_config(
        &listen,
        auth_token.as_deref(),
        hub_only,
        &attachment_dir,
        &file_cfg,
        &file_env,
        default_platform.clone(),
    );

    let default_runtime = resolve(&file_env, "SPINDLE_DEFAULT_RUNTIME")
        .or(file_cfg.node.default_runtime.clone())
        .or(file_cfg.default_runtime.clone())
        .unwrap_or_else(|| "acp".into());
    if !matches!(default_runtime.as_str(), "acp" | "herdr" | "rex") {
        bail!("unsupported default_runtime '{default_runtime}'; expected acp, herdr, or rex");
    }

    let hc_bin = file_cfg
        .herdr
        .bin
        .or_else(|| resolve(&file_env, "SPINDLE_HC_BIN"))
        .unwrap_or_else(|| "hc".into());
    let hc_session = file_cfg
        .herdr
        .session
        .or_else(|| resolve(&file_env, "SPINDLE_HC_SESSION"));
    let rex_bin = file_cfg
        .rex
        .bin
        .or_else(|| resolve(&file_env, "SPINDLE_REX_BIN"))
        .unwrap_or_else(|| "rex".into());
    let rex_session = file_cfg
        .rex
        .session
        .or_else(|| resolve(&file_env, "REX_SESSION"))
        .unwrap_or_else(|| "spindle".into());

    Ok(ServerConfig {
        listen,
        auth_token,
        hub_only,
        config_path: cfg_path,
        env_path,
        db_path,
        pid_path: default_pid_path(),
        ims,
        default_platform,
        gateway,
        default_runtime,
        hc_bin,
        hc_session,
        rex_bin,
        rex_session,
    })
}

pub fn load_node_config(
    server_override: Option<String>,
    name_override: Option<String>,
    token_override: Option<String>,
    config_file: Option<PathBuf>,
    env_file: Option<PathBuf>,
) -> Result<NodeConfig> {
    let cfg_path = config_file.unwrap_or_else(default_config_file);
    let file_cfg = load_toml_config(&cfg_path)?;
    let env_path = env_file.unwrap_or_else(default_env_file);
    let file_env = load_env_file(&env_path)?;

    let server_url = server_override
        .filter(|s| !s.trim().is_empty())
        .or_else(|| resolve(&file_env, "SPINDLE_SERVER_URL"))
        .or(file_cfg.node.server_url)
        .ok_or_else(|| {
            anyhow::anyhow!(
                "missing server URL; pass --server <url> or set [node].server_url in {}",
                cfg_path.display()
            )
        })?;

    let node_id = name_override
        .filter(|s| !s.trim().is_empty())
        .or_else(|| resolve(&file_env, "SPINDLE_NODE_NAME"))
        .or(file_cfg.node.name)
        .unwrap_or_else(default_node_name);

    let auth_token = token_override
        .filter(|s| !s.trim().is_empty())
        .or_else(|| resolve(&file_env, "SPINDLE_TOKEN"))
        .or(file_cfg.node.token)
        .or(file_cfg.server.token)
        .filter(|s| !s.trim().is_empty());

    let default_agent = file_cfg.node.default_agent.or(file_cfg.default_agent);
    let default_runtime = resolve(&file_env, "SPINDLE_DEFAULT_RUNTIME")
        .or(file_cfg.node.default_runtime)
        .or(file_cfg.default_runtime)
        .unwrap_or_else(|| "acp".into());
    if !matches!(default_runtime.as_str(), "acp" | "herdr" | "rex") {
        bail!("unsupported default_runtime '{default_runtime}'; expected acp, herdr, or rex");
    }

    let attachment_dir = file_cfg
        .node
        .attachment_dir
        .or_else(|| resolve(&file_env, "SPINDLE_ATTACHMENT_DIR").map(PathBuf::from))
        .unwrap_or_else(default_attachment_dir);
    std::fs::create_dir_all(&attachment_dir)
        .with_context(|| format!("failed to create directory {}", attachment_dir.display()))?;

    let hc_bin = file_cfg
        .herdr
        .bin
        .or_else(|| resolve(&file_env, "SPINDLE_HC_BIN"))
        .unwrap_or_else(|| "hc".into());
    let hc_session = file_cfg
        .herdr
        .session
        .or_else(|| resolve(&file_env, "SPINDLE_HC_SESSION"));
    let rex_bin = file_cfg
        .rex
        .bin
        .or_else(|| resolve(&file_env, "SPINDLE_REX_BIN"))
        .unwrap_or_else(|| "rex".into());
    let rex_session = file_cfg
        .rex
        .session
        .or_else(|| resolve(&file_env, "REX_SESSION"))
        .unwrap_or_else(|| "spindle".into());

    Ok(NodeConfig {
        node_id,
        server_url,
        auth_token,
        pid_path: default_node_pid_path(),
        attachment_dir,
        default_agent,
        default_runtime,
        agents: file_cfg.agents,
        hc_bin,
        hc_session,
        rex_bin,
        rex_session,
    })
}

pub fn infer_is_node_only(config_file: Option<&Path>, env_file: Option<&Path>) -> bool {
    let cfg_path = config_file
        .map(Path::to_path_buf)
        .unwrap_or_else(default_config_file);
    let env_path = env_file
        .map(Path::to_path_buf)
        .unwrap_or_else(default_env_file);
    let file_cfg = load_toml_config(&cfg_path).unwrap_or_default();
    let file_env = load_env_file(&env_path).unwrap_or_default();
    let has_node_server =
        file_cfg.node.server_url.is_some() || resolve(&file_env, "SPINDLE_SERVER_URL").is_some();
    let has_im = resolve(&file_env, "SPINDLE_WORKER_APP_ID").is_some()
        || resolve(&file_env, "SPINDLE_SLACK_BOT_TOKEN").is_some()
        || resolve(&file_env, "SPINDLE_DISCORD_BOT_TOKEN").is_some()
        || !file_cfg.im.plugins.is_empty();
    has_node_server && !has_im
}

fn build_gateway_config(
    listen: &str,
    auth_token: Option<&str>,
    hub_only: bool,
    attachment_dir: &Path,
    file_cfg: &FileConfig,
    file_env: &HashMap<String, String>,
    default_platform: ImPlatform,
) -> GatewayConfig {
    let default_target = if let Some(chat_id) = &file_cfg.im.default_chat_id {
        Some(ThreadTarget::Group {
            chat_id: chat_id.clone(),
        })
    } else {
        file_cfg
            .im
            .default_owner_open_id
            .clone()
            .or_else(|| resolve(file_env, "SPINDLE_WORKER_OWNER_OPEN_ID"))
            .map(|owner_open_id| ThreadTarget::DirectUser {
                owner_open_id,
                collaborator_open_ids: file_cfg.im.collaborator_open_ids.clone(),
                p2p_chat_id: file_cfg.im.p2p_chat_id.clone(),
            })
    };

    let mut copy = file_cfg.copy.clone();
    if copy.locale.is_none() {
        copy.locale = file_cfg.im.locale.clone();
    }

    let local_node_id = file_cfg
        .node
        .name
        .clone()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| LOCAL_NODE_ID.to_owned());

    let mut gateway = GatewayConfig {
        agents: file_cfg.agents.clone(),
        default_agent: file_cfg
            .node
            .default_agent
            .clone()
            .or_else(|| file_cfg.default_agent.clone()),
        default_platform: Some(default_platform),
        default_target,
        copy,
        attachment_dir: Some(attachment_dir.to_path_buf()),
        local_node_id,
        local_node_enabled: !hub_only,
        ..GatewayConfig::default()
    };

    if let Some(cmd) = resolve(file_env, "SPINDLE_DEFAULT_AGENT_CMD") {
        gateway.default_agent_command = cmd;
    }
    if let Some(args) = resolve(file_env, "SPINDLE_DEFAULT_AGENT_ARGS") {
        gateway.default_agent_args = args.split_whitespace().map(str::to_owned).collect();
    }
    if let Some(model) = resolve(file_env, "SPINDLE_DEFAULT_MODEL") {
        gateway.default_model = Some(model);
    }
    gateway.hook_base_url = Some(local_hook_base_url(listen));
    gateway.hook_token = auth_token.map(str::to_owned);
    gateway
}

pub fn reload_gateway_config(
    listen: &str,
    auth_token: Option<&str>,
    hub_only: bool,
    cfg_path: &Path,
    env_path: &Path,
    fallback_platform: &ImPlatform,
) -> Result<GatewayConfig> {
    let file_cfg = load_toml_config(cfg_path)?;
    let file_env = load_env_file(env_path)?;
    let default_platform = file_cfg
        .im
        .default
        .clone()
        .unwrap_or_else(|| fallback_platform.clone());
    let attachment_dir = file_cfg
        .im
        .attachment_dir
        .clone()
        .or_else(|| resolve(&file_env, "SPINDLE_ATTACHMENT_DIR").map(PathBuf::from))
        .unwrap_or_else(default_attachment_dir);
    Ok(build_gateway_config(
        listen,
        auth_token,
        hub_only,
        &attachment_dir,
        &file_cfg,
        &file_env,
        default_platform,
    ))
}
