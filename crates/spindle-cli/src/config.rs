use anyhow::{Context, Result, bail};
use serde::Deserialize;
use spindle_core::{AgentPreset, CopyOverrides, ImPluginConfig, ThreadTarget};
use spindle_gateway::GatewayConfig;
use spindle_im_feishu::FeishuConfig;
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};

#[derive(Clone)]
pub enum ImBackendConfig {
    Feishu(Box<FeishuConfig>),
    Plugin(ImPluginConfig),
}

#[derive(Clone)]
pub struct DaemonConfig {
    pub listen: String,
    pub db_path: PathBuf,
    pub im: ImBackendConfig,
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
    plugin: Option<ImPluginConfig>,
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

    let im = if let Some(plugin) = file_cfg.im.plugin {
        ImBackendConfig::Plugin(plugin)
    } else {
        let app_id = resolve(&file_env, "SPINDLE_WORKER_APP_ID")
            .ok_or_else(|| anyhow::anyhow!("SPINDLE_WORKER_APP_ID is required"))?;
        let app_secret = resolve(&file_env, "SPINDLE_WORKER_APP_SECRET")
            .ok_or_else(|| anyhow::anyhow!("SPINDLE_WORKER_APP_SECRET is required"))?;
        let mut feishu = FeishuConfig::new(app_id, app_secret).with_copy(file_cfg.copy.clone());
        if let Some(base_url) = resolve(&file_env, "SPINDLE_FEISHU_BASE_URL") {
            feishu.base_url = base_url;
        }
        ImBackendConfig::Feishu(Box::new(feishu))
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

    let default_target = if let Some(chat_id) = file_cfg.im.default_chat_id {
        Some(ThreadTarget::Group { chat_id })
    } else {
        file_cfg
            .im
            .default_owner_open_id
            .or_else(|| resolve(&file_env, "SPINDLE_WORKER_OWNER_OPEN_ID"))
            .map(|owner_open_id| ThreadTarget::DirectUser {
                owner_open_id,
                collaborator_open_ids: file_cfg.im.collaborator_open_ids.clone(),
                p2p_chat_id: file_cfg.im.p2p_chat_id.clone(),
            })
    };

    let mut gateway = GatewayConfig {
        agents: file_cfg.agents,
        default_agent: file_cfg.default_agent,
        default_target,
        copy: file_cfg.copy,
        ..GatewayConfig::default()
    };

    if let Some(cmd) = resolve(&file_env, "SPINDLE_DEFAULT_AGENT_CMD") {
        gateway.default_agent_command = cmd;
    }
    if let Some(args) = resolve(&file_env, "SPINDLE_DEFAULT_AGENT_ARGS") {
        let parsed: Vec<String> = args.split_whitespace().map(str::to_owned).collect();
        if !parsed.is_empty() {
            gateway.default_agent_args = parsed;
        }
    } else {
        gateway.default_agent_args = vec![
            "acp".into(),
            "--provider".into(),
            "openai-codex".into(),
            "--model".into(),
            "gpt-6-luna".into(),
        ];
    }
    if let Some(model) = resolve(&file_env, "SPINDLE_DEFAULT_MODEL") {
        gateway.default_model = Some(model);
    }

    if listen.trim().is_empty() {
        bail!("listen address must not be empty");
    }
    gateway.hook_base_url = Some(format!("http://{listen}"));

    let default_runtime = resolve(&file_env, "SPINDLE_DEFAULT_RUNTIME")
        .or(file_cfg.default_runtime)
        .unwrap_or_else(|| "acp".into());
    let hc_bin = resolve(&file_env, "SPINDLE_HC_BIN")
        .or(file_cfg.herdr.bin)
        .unwrap_or_else(|| "hc".into());
    let hc_session = resolve(&file_env, "SPINDLE_HC_SESSION").or(file_cfg.herdr.session);
    let rex_bin = resolve(&file_env, "SPINDLE_REX_BIN")
        .or(file_cfg.rex.bin)
        .unwrap_or_else(|| "rex".into());
    let rex_session = resolve(&file_env, "SPINDLE_REX_SESSION")
        .or(file_cfg.rex.session)
        .or_else(|| std::env::var("REX_SESSION").ok().filter(|v| !v.is_empty()))
        .unwrap_or_else(|| "spindle".into());

    Ok(DaemonConfig {
        listen,
        db_path,
        im,
        gateway,
        default_runtime,
        hc_bin,
        hc_session,
        rex_bin,
        rex_session,
    })
}
