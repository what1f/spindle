use anyhow::{Context, Result, bail};
use spindle_gateway::GatewayConfig;
use spindle_im_feishu::FeishuConfig;
use std::collections::HashMap;
use std::path::{Path, PathBuf};

#[derive(Clone)]
pub struct DaemonConfig {
    pub listen: String,
    pub db_path: PathBuf,
    pub feishu: FeishuConfig,
    pub gateway: GatewayConfig,
    pub default_runtime: String,
    pub hc_bin: String,
    pub hc_session: Option<String>,
    pub rex_bin: String,
    pub rex_session: String,
}

pub fn default_config_dir() -> PathBuf {
    std::env::var_os("HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."))
        .join(".config")
        .join("spindle")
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

fn resolve(file_env: &HashMap<String, String>, key: &str) -> Option<String> {
    std::env::var(key)
        .ok()
        .filter(|v| !v.trim().is_empty())
        .or_else(|| file_env.get(key).cloned().filter(|v| !v.trim().is_empty()))
}

pub fn load_daemon_config(
    listen: String,
    db_override: Option<PathBuf>,
    env_file: Option<PathBuf>,
) -> Result<DaemonConfig> {
    let env_path = env_file.unwrap_or_else(default_env_file);
    let file_env = load_env_file(&env_path)?;

    let app_id = resolve(&file_env, "SPINDLE_WORKER_APP_ID")
        .ok_or_else(|| anyhow::anyhow!("SPINDLE_WORKER_APP_ID is required"))?;
    let app_secret = resolve(&file_env, "SPINDLE_WORKER_APP_SECRET")
        .ok_or_else(|| anyhow::anyhow!("SPINDLE_WORKER_APP_SECRET is required"))?;
    let mut feishu = FeishuConfig::new(app_id, app_secret);
    if let Some(base_url) = resolve(&file_env, "SPINDLE_FEISHU_BASE_URL") {
        feishu.base_url = base_url;
    }

    let db_path = db_override
        .or_else(|| resolve(&file_env, "SPINDLE_DB_PATH").map(PathBuf::from))
        .unwrap_or_else(default_db_path);
    if let Some(parent) = db_path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("failed to create directory {}", parent.display()))?;
    }

    let mut gateway = GatewayConfig::default();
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

    let default_runtime =
        resolve(&file_env, "SPINDLE_DEFAULT_RUNTIME").unwrap_or_else(|| "acp".into());
    let hc_bin = resolve(&file_env, "SPINDLE_HC_BIN").unwrap_or_else(|| "hc".into());
    let hc_session = resolve(&file_env, "SPINDLE_HC_SESSION");
    let rex_bin = resolve(&file_env, "SPINDLE_REX_BIN").unwrap_or_else(|| "rex".into());
    let rex_session = resolve(&file_env, "SPINDLE_REX_SESSION")
        .or_else(|| std::env::var("REX_SESSION").ok().filter(|v| !v.is_empty()))
        .unwrap_or_else(|| "spindle".into());

    Ok(DaemonConfig {
        listen,
        db_path,
        feishu,
        gateway,
        default_runtime,
        hc_bin,
        hc_session,
        rex_bin,
        rex_session,
    })
}
