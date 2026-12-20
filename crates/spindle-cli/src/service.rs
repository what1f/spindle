use crate::config::{
    default_config_dir, default_config_file, default_env_file, default_node_name,
    default_node_pid_path, default_pid_path, infer_is_node_only, load_node_config,
    load_server_config,
};
use anyhow::{Context, Result, bail};
use serde_json::json;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

#[cfg(target_os = "macos")]
const LAUNCHD_LABEL: &str = "dev.what1f.spindle";
#[cfg(windows)]
const WINDOWS_TASK_NAME: &str = "Spindle";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InitMode {
    AllInOne,
    Server,
    Node,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServiceRole {
    Server,
    Node,
}

pub struct PidGuard {
    path: PathBuf,
}

impl PidGuard {
    pub fn acquire(path: PathBuf) -> Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::write(&path, format!("{}\n", std::process::id()))
            .with_context(|| format!("failed to write PID file {}", path.display()))?;
        Ok(Self { path })
    }
}

impl Drop for PidGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

/// Cross-platform executable lookup across `PATH` (and `PATHEXT` on Windows).
pub fn find_in_path(bin: &str) -> Option<PathBuf> {
    let trimmed = bin.trim();
    if trimmed.is_empty() {
        return None;
    }
    let candidate = Path::new(trimmed);
    if candidate.components().count() > 1 {
        return is_executable_file(candidate).then(|| candidate.to_path_buf());
    }
    let path_var = std::env::var_os("PATH")?;
    #[cfg(windows)]
    let exts: Vec<String> = {
        let raw = std::env::var("PATHEXT").unwrap_or_else(|_| ".COM;.EXE;.BAT;.CMD".into());
        let list: Vec<String> = raw
            .split(';')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| {
                if s.starts_with('.') {
                    s.to_ascii_lowercase()
                } else {
                    format!(".{}", s.to_ascii_lowercase())
                }
            })
            .collect();
        if list.is_empty() {
            vec![".com".into(), ".exe".into(), ".bat".into(), ".cmd".into()]
        } else {
            list
        }
    };

    for dir in std::env::split_paths(&path_var) {
        if dir.as_os_str().is_empty() {
            continue;
        }
        #[cfg(windows)]
        {
            let lower = trimmed.to_ascii_lowercase();
            let has_known_ext = exts.iter().any(|ext| lower.ends_with(ext));
            if has_known_ext {
                let full = dir.join(trimmed);
                if full.is_file() {
                    return Some(full);
                }
            } else {
                for ext in &exts {
                    let full = dir.join(format!("{trimmed}{ext}"));
                    if full.is_file() {
                        return Some(full);
                    }
                }
                let exact = dir.join(trimmed);
                if exact.is_file() {
                    return Some(exact);
                }
            }
        }
        #[cfg(not(windows))]
        {
            let full = dir.join(trimmed);
            if is_executable_file(&full) {
                return Some(full);
            }
        }
    }
    None
}

fn is_executable_file(path: &Path) -> bool {
    if !path.is_file() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::metadata(path).is_ok_and(|m| m.permissions().mode() & 0o111 != 0)
    }
    #[cfg(not(unix))]
    {
        true
    }
}

fn which_exists(bin: &str) -> bool {
    find_in_path(bin).is_some()
}

pub fn run_init(path_override: Option<PathBuf>, force: bool, mode: InitMode) -> Result<()> {
    let path = path_override.unwrap_or_else(default_config_file);
    if path.exists() && !force {
        bail!(
            "config already exists at {} (pass --force to overwrite)",
            path.display()
        );
    }
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }

    let has_jimu = which_exists("jimu");
    let has_claude = which_exists("claude");
    let has_codex = which_exists("codex");
    let has_pi = which_exists("pi");
    let has_hc = which_exists("hc");
    let has_rex = which_exists("rex");

    let mux_runtime = if has_hc {
        Some("herdr")
    } else if has_rex {
        Some("rex")
    } else {
        None
    };

    let mut default_agent = None;
    let mut presets = String::new();

    if has_jimu {
        default_agent.get_or_insert("jimu");
        presets.push_str(
            r#"
[agents.jimu]
runtime = "acp"
command = "jimu"
args = ["acp"]
"#,
        );
    }
    if has_claude && let Some(rt) = mux_runtime {
        default_agent.get_or_insert("claude");
        presets.push_str(&format!(
            r#"
[agents.claude]
runtime = "{rt}"
command = "claude"
hooks = true
"#
        ));
    }
    if has_codex && let Some(rt) = mux_runtime {
        default_agent.get_or_insert("codex");
        presets.push_str(&format!(
            r#"
[agents.codex]
runtime = "{rt}"
command = "codex"
hooks = false
"#
        ));
    }
    if has_pi && let Some(rt) = mux_runtime {
        default_agent.get_or_insert("pi");
        presets.push_str(&format!(
            r#"
[agents.pi]
runtime = "{rt}"
command = "pi"
hooks = true
"#
        ));
    }

    let node_name = default_node_name();
    let default_agent_line = match default_agent {
        Some(name) => format!("default_agent = \"{name}\""),
        None => "# default_agent = \"claude\"".into(),
    };

    let content = match mode {
        InitMode::Server => {
            r#"# Spindle server configuration (generated by `spindle init --server`)
# Put bot credentials and shared auth token in ~/.config/spindle/dev.env (chmod 600):
#   SPINDLE_TOKEN=<random-secret-token>
#   SPINDLE_WORKER_APP_ID=...
#   SPINDLE_WORKER_APP_SECRET=...
#   SPINDLE_SLACK_BOT_TOKEN=xoxb-...
#   SPINDLE_SLACK_APP_TOKEN=xapp-...
#   SPINDLE_DISCORD_BOT_TOKEN=...
#
# Tip: Run `spindle setup feishu` to provision a Feishu bot in one step.

[server]
listen = "0.0.0.0:7841"
hub_only = true

[im]
# default = "feishu" # feishu | slack | discord (auto-selects first configured IM)
# default_owner_open_id = "ou_..."
# default_chat_id = "oc_..."
locale = "auto"

# [im.feishu]
# enabled = true

# [im.slack]
# enabled = true
# default_channel_id = "C01234567"

# [im.discord]
# enabled = true
# default_channel_id = "123456789012345678"
"#
            .to_owned()
        }
        InitMode::Node => format!(
            r#"# Spindle node configuration (generated by `spindle init --node`)
# Put the hub auth token in ~/.config/spindle/dev.env:
#   SPINDLE_TOKEN=<same-token-as-server>

[node]
name = "{node_name}"
server_url = "ws://127.0.0.1:7841"
{default_agent_line}
{presets}"#
        ),
        InitMode::AllInOne => format!(
            r#"# Spindle configuration (generated by `spindle init`)
# Put bot credentials (and SPINDLE_TOKEN for remote nodes) in ~/.config/spindle/dev.env:
#   SPINDLE_TOKEN=<optional-token-for-remote-nodes>
#   SPINDLE_WORKER_APP_ID=...
#   SPINDLE_WORKER_APP_SECRET=...
#   SPINDLE_SLACK_BOT_TOKEN=xoxb-...
#   SPINDLE_SLACK_APP_TOKEN=xapp-...
#   SPINDLE_DISCORD_BOT_TOKEN=...
#
# Tip: Run `spindle setup feishu` to provision a Feishu bot in one step.

[server]
listen = "127.0.0.1:7841"

[im]
# default = "feishu" # feishu | slack | discord (auto-selects first configured IM)
# default_owner_open_id = "ou_..."
# default_chat_id = "oc_..."
locale = "auto"

# [im.feishu]
# enabled = true

# [im.slack]
# enabled = true
# default_channel_id = "C01234567"

# [im.discord]
# enabled = true
# default_channel_id = "123456789012345678"

[node]
name = "{node_name}"
{default_agent_line}
{presets}"#
        ),
    };

    std::fs::write(&path, content)
        .with_context(|| format!("failed to write {}", path.display()))?;

    println!("Wrote {}", path.display());
    if mode != InitMode::Server {
        println!(
            "Detected CLIs: jimu={has_jimu}, claude={has_claude}, codex={has_codex}, pi={has_pi}, hc={has_hc}, rex={has_rex}"
        );
    }
    Ok(())
}

fn read_pid(path: &Path) -> Result<Option<u32>> {
    if !path.exists() {
        return Ok(None);
    }
    let raw = std::fs::read_to_string(path)?;
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    let pid: u32 = trimmed
        .parse()
        .with_context(|| format!("invalid PID in {}", path.display()))?;
    Ok(Some(pid))
}

fn pid_alive(pid: u32) -> bool {
    #[cfg(unix)]
    {
        Command::new("kill")
            .args(["-0", &pid.to_string()])
            .output()
            .is_ok_and(|out| out.status.success())
    }
    #[cfg(windows)]
    {
        let filter = format!("PID eq {pid}");
        Command::new("tasklist")
            .args(["/FI", &filter, "/NH", "/FO", "CSV"])
            .output()
            .is_ok_and(|out| {
                out.status.success()
                    && String::from_utf8_lossy(&out.stdout).contains(&format!("\"{pid}\""))
            })
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = pid;
        false
    }
}

fn terminate_pid(pid: u32) -> Result<()> {
    #[cfg(unix)]
    {
        let status = Command::new("kill")
            .args(["-TERM", &pid.to_string()])
            .status()
            .context("failed to send SIGTERM to spindle process")?;
        if !status.success() {
            bail!("failed to stop spindle process pid {pid}");
        }
        Ok(())
    }
    #[cfg(windows)]
    {
        let status = Command::new("taskkill")
            .args(["/PID", &pid.to_string(), "/T", "/F"])
            .status()
            .context("failed to invoke taskkill")?;
        if !status.success() {
            bail!("failed to stop spindle process pid {pid}");
        }
        Ok(())
    }
    #[cfg(not(any(unix, windows)))]
    {
        bail!("stopping PID {pid} is unsupported on this OS")
    }
}

#[cfg(target_os = "macos")]
fn xml_escape(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&apos;")
}

#[cfg(target_os = "macos")]
fn build_daemon_path(home: Option<&str>) -> String {
    let mut entries = Vec::new();
    let mut seen = std::collections::HashSet::new();
    let mut push = |dir: String| {
        if !dir.is_empty() && seen.insert(dir.clone()) {
            entries.push(dir);
        }
    };
    if let Ok(current) = std::env::var("PATH") {
        for part in current.split(':') {
            push(part.trim().to_owned());
        }
    }
    if let Some(home) = home {
        push(format!("{home}/.local/bin"));
        push(format!("{home}/.cargo/bin"));
    }
    for standard in [
        "/opt/homebrew/bin",
        "/opt/homebrew/sbin",
        "/usr/local/bin",
        "/usr/bin",
        "/bin",
        "/usr/sbin",
        "/sbin",
    ] {
        push(standard.to_owned());
    }
    entries.join(":")
}

#[cfg(target_os = "macos")]
fn launchd_plist_path() -> Result<PathBuf> {
    let home = crate::config::home_dir().context("HOME environment variable is not set")?;
    Ok(home
        .join("Library")
        .join("LaunchAgents")
        .join(format!("{LAUNCHD_LABEL}.plist")))
}

#[cfg(target_os = "macos")]
fn gui_domain() -> Result<String> {
    let out = Command::new("id").arg("-u").output()?;
    if !out.status.success() {
        bail!("failed to determine current user UID");
    }
    Ok(format!(
        "gui/{}",
        String::from_utf8_lossy(&out.stdout).trim()
    ))
}

#[cfg(target_os = "macos")]
fn launchd_service_loaded() -> bool {
    let Ok(domain) = gui_domain() else {
        return false;
    };
    Command::new("launchctl")
        .args(["print", &format!("{domain}/{LAUNCHD_LABEL}")])
        .output()
        .is_ok_and(|out| out.status.success())
}

#[cfg(target_os = "macos")]
fn read_plist_listen(plist_path: &Path) -> Option<String> {
    let content = std::fs::read_to_string(plist_path).ok()?;
    let after = content.split("<string>--listen</string>").nth(1)?;
    let start = after.find("<string>")? + "<string>".len();
    let rest = &after[start..];
    let end = rest.find("</string>")?;
    let val = rest[..end].trim();
    (!val.is_empty()).then(|| val.to_owned())
}

#[cfg(target_os = "macos")]
fn read_plist_role(plist_path: &Path) -> Option<ServiceRole> {
    let content = std::fs::read_to_string(plist_path).ok()?;
    if content.contains("<string>node</string>") {
        Some(ServiceRole::Node)
    } else if content.contains("<string>server</string>")
        || content.contains("<string>daemon</string>")
    {
        Some(ServiceRole::Server)
    } else {
        None
    }
}

#[cfg(windows)]
fn windows_task_exists() -> bool {
    Command::new("schtasks")
        .args(["/Query", "/TN", WINDOWS_TASK_NAME])
        .output()
        .is_ok_and(|out| out.status.success())
}

pub async fn stop_daemon() -> Result<()> {
    let server_pid_path = default_pid_path();
    let node_pid_path = default_node_pid_path();
    let server_pid = read_pid(&server_pid_path)?;
    let node_pid = read_pid(&node_pid_path)?;

    #[cfg(target_os = "macos")]
    if launchd_service_loaded() {
        let domain = gui_domain()?;
        let plist_path = launchd_plist_path()?;
        let target = format!("{domain}/{LAUNCHD_LABEL}");
        let status = if plist_path.exists() {
            Command::new("launchctl")
                .args(["bootout", &domain, &plist_path.to_string_lossy()])
                .status()
        } else {
            Command::new("launchctl")
                .args(["bootout", &target])
                .status()
        }
        .context("failed to invoke launchctl bootout")?;
        if !status.success() {
            bail!("launchctl bootout failed for {LAUNCHD_LABEL}");
        }
        for pid in [server_pid, node_pid].into_iter().flatten() {
            for _ in 0..30 {
                if !pid_alive(pid) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
        let _ = std::fs::remove_file(&server_pid_path);
        let _ = std::fs::remove_file(&node_pid_path);
        println!(
            "Stopped launchd service {LAUNCHD_LABEL} (run `spindle service restart` to start it again)."
        );
        return Ok(());
    }

    #[cfg(windows)]
    if windows_task_exists() {
        let _ = Command::new("schtasks")
            .args(["/End", "/TN", WINDOWS_TASK_NAME])
            .output();
    }

    let mut stopped_any = false;
    for (label, pid_path, maybe_pid) in [
        ("server", &server_pid_path, server_pid),
        ("node", &node_pid_path, node_pid),
    ] {
        let Some(pid) = maybe_pid else {
            continue;
        };
        if !pid_alive(pid) {
            let _ = std::fs::remove_file(pid_path);
            println!("Removed stale {label} PID file for exited process {pid}.");
            stopped_any = true;
            continue;
        }
        terminate_pid(pid)?;
        for _ in 0..30 {
            if !pid_alive(pid) {
                let _ = std::fs::remove_file(pid_path);
                println!("Stopped spindle {label} (pid {pid}).");
                stopped_any = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        if pid_alive(pid) {
            bail!("spindle {label} (pid {pid}) did not exit within 3s");
        }
    }

    if !stopped_any {
        println!("Spindle is not running (no PID file).");
    }
    Ok(())
}

pub fn resolve_service_role(explicit: Option<ServiceRole>) -> ServiceRole {
    explicit.unwrap_or_else(|| {
        if infer_is_node_only(None, None) {
            ServiceRole::Node
        } else {
            ServiceRole::Server
        }
    })
}

pub fn service_install(listen: Option<&str>, role: Option<ServiceRole>) -> Result<()> {
    let role = resolve_service_role(role);
    let exe = std::env::current_exe().context("failed to resolve current spindle binary path")?;
    let log_dir = default_config_dir();
    std::fs::create_dir_all(&log_dir)?;

    #[cfg(target_os = "macos")]
    {
        let plist_path = launchd_plist_path()?;
        if let Some(parent) = plist_path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let log_path = log_dir.join("daemon.log");
        let home = crate::config::home_dir().map(|p| p.to_string_lossy().into_owned());
        let daemon_path = build_daemon_path(home.as_deref());
        let home_entry = home
            .as_deref()
            .map(|h| {
                format!(
                    "\n        <key>HOME</key>\n        <string>{}</string>",
                    xml_escape(h)
                )
            })
            .unwrap_or_default();

        let mut args = vec![exe.display().to_string()];
        match role {
            ServiceRole::Server => {
                args.push("server".into());
                if let Some(listen) = listen.filter(|s| !s.trim().is_empty()) {
                    args.push("--listen".into());
                    args.push(listen.to_owned());
                }
            }
            ServiceRole::Node => {
                args.push("node".into());
            }
        }
        let args_xml = args
            .iter()
            .map(|a| format!("        <string>{}</string>", xml_escape(a)))
            .collect::<Vec<_>>()
            .join("\n");

        let plist = format!(
            r#"<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
    <key>Label</key>
    <string>{LAUNCHD_LABEL}</string>
    <key>ProgramArguments</key>
    <array>
{args_xml}
    </array>
    <key>EnvironmentVariables</key>
    <dict>
        <key>PATH</key>
        <string>{}</string>{home_entry}
    </dict>
    <key>RunAtLoad</key>
    <true/>
    <key>KeepAlive</key>
    <true/>
    <key>StandardOutPath</key>
    <string>{}</string>
    <key>StandardErrorPath</key>
    <string>{}</string>
</dict>
</plist>
"#,
            xml_escape(&daemon_path),
            xml_escape(&log_path.display().to_string()),
            xml_escape(&log_path.display().to_string()),
        );
        std::fs::write(&plist_path, plist)?;

        let domain = gui_domain()?;
        let _ = Command::new("launchctl")
            .args(["bootout", &domain, &plist_path.to_string_lossy()])
            .output();
        let status = Command::new("launchctl")
            .args(["bootstrap", &domain, &plist_path.to_string_lossy()])
            .status()
            .context("failed to invoke launchctl bootstrap")?;
        if !status.success() {
            bail!("launchctl bootstrap failed for {}", plist_path.display());
        }
        println!(
            "Installed and started launchd service {LAUNCHD_LABEL} ({:?}, {})",
            role,
            plist_path.display()
        );
        Ok(())
    }

    #[cfg(windows)]
    {
        let cmd_str = match role {
            ServiceRole::Server => {
                if let Some(listen) = listen.filter(|s| !s.trim().is_empty()) {
                    format!("\"{}\" server --listen {}", exe.display(), listen)
                } else {
                    format!("\"{}\" server", exe.display())
                }
            }
            ServiceRole::Node => format!("\"{}\" node", exe.display()),
        };
        let status = Command::new("schtasks")
            .args([
                "/Create",
                "/TN",
                WINDOWS_TASK_NAME,
                "/TR",
                &cmd_str,
                "/SC",
                "ONLOGON",
                "/RL",
                "LIMITED",
                "/F",
            ])
            .status()
            .context("failed to invoke schtasks /Create")?;
        if !status.success() {
            bail!("schtasks /Create failed for task '{WINDOWS_TASK_NAME}'");
        }
        let _ = Command::new("schtasks")
            .args(["/Run", "/TN", WINDOWS_TASK_NAME])
            .status();
        println!(
            "Installed and started Windows Scheduled Task '{WINDOWS_TASK_NAME}' ({:?}, interactive limited level).",
            role
        );
        Ok(())
    }

    #[cfg(not(any(target_os = "macos", windows)))]
    {
        let _ = (listen, role, exe, log_dir);
        bail!(
            "background service registration is currently supported on macOS (launchd) and Windows (Task Scheduler); on Linux run `spindle server` or `spindle node` under systemd"
        )
    }
}

pub fn service_restart(listen: Option<&str>, role: Option<ServiceRole>) -> Result<()> {
    #[cfg(target_os = "macos")]
    {
        let plist_path = launchd_plist_path()?;
        let effective_role = role.or_else(|| read_plist_role(&plist_path));
        let effective_listen = listen
            .map(str::to_owned)
            .or_else(|| read_plist_listen(&plist_path));
        service_install(effective_listen.as_deref(), effective_role)
    }

    #[cfg(windows)]
    {
        if windows_task_exists() && listen.is_none() && role.is_none() {
            let _ = Command::new("schtasks")
                .args(["/End", "/TN", WINDOWS_TASK_NAME])
                .output();
            let status = Command::new("schtasks")
                .args(["/Run", "/TN", WINDOWS_TASK_NAME])
                .status()
                .context("failed to invoke schtasks /Run")?;
            if !status.success() {
                bail!("schtasks /Run failed for task '{WINDOWS_TASK_NAME}'");
            }
            println!("Restarted Windows Scheduled Task '{WINDOWS_TASK_NAME}'.");
            return Ok(());
        }
        service_install(listen, role)
    }

    #[cfg(not(any(target_os = "macos", windows)))]
    {
        let _ = (listen, role);
        bail!("service restart is supported on macOS and Windows")
    }
}

pub fn service_uninstall() -> Result<()> {
    #[cfg(target_os = "macos")]
    {
        let plist_path = launchd_plist_path()?;
        let domain = gui_domain()?;
        let _ = Command::new("launchctl")
            .args(["bootout", &domain, &plist_path.to_string_lossy()])
            .output();
        if plist_path.exists() {
            std::fs::remove_file(&plist_path)?;
        }
        println!("Uninstalled launchd service {LAUNCHD_LABEL}.");
        Ok(())
    }

    #[cfg(windows)]
    {
        let _ = Command::new("schtasks")
            .args(["/End", "/TN", WINDOWS_TASK_NAME])
            .output();
        let status = Command::new("schtasks")
            .args(["/Delete", "/TN", WINDOWS_TASK_NAME, "/F"])
            .status()
            .context("failed to invoke schtasks /Delete")?;
        if !status.success() {
            bail!("schtasks /Delete failed for task '{WINDOWS_TASK_NAME}'");
        }
        println!("Uninstalled Windows Scheduled Task '{WINDOWS_TASK_NAME}'.");
        Ok(())
    }

    #[cfg(not(any(target_os = "macos", windows)))]
    {
        bail!("service uninstall is supported on macOS and Windows")
    }
}

pub fn service_status() -> Result<()> {
    let server_pid_path = default_pid_path();
    let node_pid_path = default_node_pid_path();
    let server_pid = read_pid(&server_pid_path)?;
    let node_pid = read_pid(&node_pid_path)?;
    let server_running = server_pid.is_some_and(pid_alive);
    let node_running = node_pid.is_some_and(pid_alive);

    println!(
        "Server PID: {} ({})",
        server_pid
            .map(|p| p.to_string())
            .unwrap_or_else(|| "none".into()),
        if server_running { "running" } else { "stopped" }
    );
    if node_pid.is_some() || node_running {
        println!(
            "Node PID:   {} ({})",
            node_pid
                .map(|p| p.to_string())
                .unwrap_or_else(|| "none".into()),
            if node_running { "running" } else { "stopped" }
        );
    }

    #[cfg(target_os = "macos")]
    {
        let plist_path = launchd_plist_path()?;
        let installed = plist_path.exists();
        let loaded = launchd_service_loaded();
        println!(
            "launchd:    installed={installed}, loaded={loaded} ({})",
            plist_path.display()
        );
    }

    #[cfg(windows)]
    {
        let installed = windows_task_exists();
        println!("Task Scheduler ({WINDOWS_TASK_NAME}): installed={installed}");
    }

    Ok(())
}

fn command_available(cmd: &str) -> bool {
    find_in_path(cmd).is_some()
}

pub async fn run_doctor(endpoint: &str, token: Option<&str>, json_out: bool) -> Result<()> {
    let cfg_path = default_config_file();
    let env_path = default_env_file();
    let is_node_only = infer_is_node_only(Some(&cfg_path), Some(&env_path));

    let mut checks = Vec::new();
    let mut ok = true;

    if is_node_only {
        match load_node_config(
            None,
            None,
            token.map(str::to_owned),
            Some(cfg_path.clone()),
            Some(env_path.clone()),
        ) {
            Ok(cfg) => {
                checks.push(json!({
                    "check": "config",
                    "ok": true,
                    "role": "node",
                    "node_id": cfg.node_id,
                    "server_url": cfg.server_url,
                    "config_file": cfg_path.display().to_string(),
                    "env_file": env_path.display().to_string(),
                    "agents": cfg.agents.keys().cloned().collect::<Vec<_>>(),
                }));
                for (name, preset) in &cfg.agents {
                    let cmd_ok = command_available(&preset.command);
                    if !cmd_ok {
                        ok = false;
                    }
                    checks.push(json!({
                        "check": format!("agent:{name}"),
                        "ok": cmd_ok,
                        "runtime": preset.runtime,
                        "command": preset.command,
                    }));
                }
            }
            Err(err) => {
                ok = false;
                checks.push(json!({
                    "check": "config",
                    "ok": false,
                    "role": "node",
                    "error": err.to_string(),
                }));
            }
        }
    } else {
        match load_server_config(
            None,
            None,
            Some(cfg_path.clone()),
            Some(env_path.clone()),
            token.map(str::to_owned),
            false,
        ) {
            Ok(cfg) => {
                let platforms: Vec<String> =
                    cfg.ims.iter().map(|i| i.platform().to_string()).collect();
                checks.push(json!({
                    "check": "config",
                    "ok": true,
                    "role": if cfg.hub_only { "hub" } else { "server" },
                    "listen": cfg.listen,
                    "auth_configured": cfg.auth_token.is_some(),
                    "config_file": cfg_path.display().to_string(),
                    "env_file": env_path.display().to_string(),
                    "platforms": platforms,
                    "default_platform": cfg.default_platform.to_string(),
                    "agents": cfg.gateway.agents.keys().cloned().collect::<Vec<_>>(),
                }));
                for (name, preset) in &cfg.gateway.agents {
                    let cmd_ok = command_available(&preset.command);
                    if !cmd_ok {
                        ok = false;
                    }
                    checks.push(json!({
                        "check": format!("agent:{name}"),
                        "ok": cmd_ok,
                        "runtime": preset.runtime,
                        "command": preset.command,
                    }));
                }
            }
            Err(err) => {
                ok = false;
                checks.push(json!({
                    "check": "config",
                    "ok": false,
                    "role": "server",
                    "error": err.to_string(),
                }));
            }
        }
    }

    for tool in ["jimu", "claude", "codex", "pi", "hc", "rex"] {
        checks.push(json!({
            "check": format!("cli:{tool}"),
            "ok": command_available(tool),
            "optional": true,
        }));
    }

    let pid_path = if is_node_only {
        default_node_pid_path()
    } else {
        default_pid_path()
    };
    let pid = read_pid(&pid_path).ok().flatten();
    let pid_running = pid.is_some_and(pid_alive);
    checks.push(json!({
        "check": "process",
        "ok": pid_running,
        "pid": pid,
        "pid_file": pid_path.display().to_string(),
    }));

    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(3))
        .build()?;
    let health_url = format!("{}/api/v1/health", endpoint.trim_end_matches('/'));
    let mut req = client.get(&health_url);
    if let Some(t) = token {
        req = req.bearer_auth(t);
    }
    match req.send().await {
        Ok(resp) if resp.status().is_success() => {
            let body: serde_json::Value = resp.json().await.unwrap_or_else(|_| json!({}));
            checks.push(json!({
                "check": "server_health",
                "ok": true,
                "endpoint": endpoint,
                "response": body,
            }));
        }
        Ok(resp) => {
            ok = false;
            checks.push(json!({
                "check": "server_health",
                "ok": false,
                "endpoint": endpoint,
                "status": resp.status().as_u16(),
            }));
        }
        Err(err) => {
            ok = false;
            checks.push(json!({
                "check": "server_health",
                "ok": false,
                "endpoint": endpoint,
                "error": err.to_string(),
            }));
        }
    }

    let report = json!({
        "ok": ok,
        "os": std::env::consts::OS,
        "arch": std::env::consts::ARCH,
        "checks": checks,
    });

    if json_out {
        println!("{}", serde_json::to_string_pretty(&report)?);
    } else {
        println!(
            "Spindle Doctor ({}/{}, {})",
            std::env::consts::OS,
            std::env::consts::ARCH,
            if ok { "OK" } else { "ISSUES FOUND" }
        );
        for check in checks {
            let name = check["check"].as_str().unwrap_or("?");
            let passed = check["ok"].as_bool().unwrap_or(false);
            let optional = check["optional"].as_bool().unwrap_or(false);
            let mark = if passed {
                "✓"
            } else if optional {
                "-"
            } else {
                "✗"
            };
            if let Some(err) = check["error"].as_str() {
                println!("  {mark} {name}: {err}");
            } else if let Some(cmd) = check["command"].as_str() {
                let rt = check["runtime"].as_str().unwrap_or("");
                println!("  {mark} {name}: {cmd} ({rt})");
            } else if let Some(ep) = check["endpoint"].as_str() {
                println!("  {mark} {name}: {ep}");
            } else if let Some(role) = check["role"].as_str() {
                println!("  {mark} {name}: role={role}");
            } else {
                println!("  {mark} {name}");
            }
        }
    }

    Ok(())
}
