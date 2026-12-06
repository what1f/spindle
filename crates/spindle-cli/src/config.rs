use anyhow::{Context, Result, bail};
use serde::Deserialize;
use spindle_core::{AgentPreset, CopyOverrides, ImPlatform, ImPluginConfig, ThreadTarget};
use spindle_gateway::GatewayConfig;
use spindle_im_discord::DiscordConfig;
use spindle_im_feishu::FeishuConfig;
use spindle_im_slack::SlackConfig;
use std::collections::{BTreeMap, HashMap};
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
pub struct DaemonConfig {
    pub listen: String,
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

#[derive(Debug, Default, Deserialize)]
struct FileConfig {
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

pub fn default_config_dir() -> PathBuf {
    std::env::var_os("HOME")
        .map(PathBuf::from)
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

pub fn default_attachment_dir() -> PathBuf {
    default_config_dir().join("attachments")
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

pub fn load_daemon_config(
    listen: String,
    db_override: Option<PathBuf>,
    config_file: Option<PathBuf>,
    env_file: Option<PathBuf>,
) -> Result<DaemonConfig> {
    let cfg_path = config_file.unwrap_or_else(default_config_file);
    let mut file_cfg = load_toml_config(&cfg_path)?;
    let env_path = env_file.unwrap_or_else(default_env_file);
    let file_env = load_env_file(&env_path)?;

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
            "no IM backend configured; set credentials in {} or env (SPINDLE_WORKER_APP_ID/SECRET, SPINDLE_SLACK_BOT_TOKEN/APP_TOKEN, SPINDLE_DISCORD_BOT_TOKEN) or configure [im.plugins.<name>]",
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
        .unwrap_or_else(default_db_path);
    if let Some(parent) = db_path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("failed to create directory {}", parent.display()))?;
    }

    let gateway = build_gateway_config(&listen, &file_cfg, &file_env, default_platform.clone());

    let default_runtime = resolve(&file_env, "SPINDLE_DEFAULT_RUNTIME")
        .or(file_cfg.default_runtime)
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

    Ok(DaemonConfig {
        listen,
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

fn build_gateway_config(
    listen: &str,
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

    let mut gateway = GatewayConfig {
        agents: file_cfg.agents.clone(),
        default_agent: file_cfg.default_agent.clone(),
        default_platform: Some(default_platform),
        default_target,
        copy,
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
    gateway.hook_base_url = Some(format!("http://{listen}"));
    gateway
}

pub fn reload_gateway_config(
    listen: &str,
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
    Ok(build_gateway_config(
        listen,
        &file_cfg,
        &file_env,
        default_platform,
    ))
}
