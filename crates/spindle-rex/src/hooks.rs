use crate::copy::copy;
use serde_json::json;
use spindle_core::{SpawnAgentSpec, SpindleError, SpindleResult};
use std::{
    fs, io,
    path::{Path, PathBuf},
};

pub(crate) struct HookDir(PathBuf);

impl Drop for HookDir {
    fn drop(&mut self) {
        if let Err(error) = fs::remove_dir_all(&self.0) {
            tracing::warn!(kind = ?error.kind(), "Failed to remove temporary Rex hooks");
        }
    }
}

impl HookDir {
    pub fn prepare(spec: &mut SpawnAgentSpec) -> SpindleResult<Option<Self>> {
        let Some(endpoint) = spec
            .hook_endpoint
            .as_ref()
            .filter(|_| spec.enable_hooks && spec.attach_ref.is_none())
        else {
            return Ok(None);
        };
        let name = format!("spindle-rex-hooks-{}", spec.session_id);
        if Path::new(&name).components().count() != 1 || name.contains('/') || name.contains('\\') {
            return Err(SpindleError::InvalidInput(copy().invalid_session.into()));
        }
        let path = std::env::temp_dir().join(name);
        #[cfg_attr(not(unix), allow(unused_mut))]
        let mut builder = fs::DirBuilder::new();
        #[cfg(unix)]
        std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
        builder.create(&path).map_err(hook_error)?;
        let dir = Self(path);
        spec.env
            .insert("SPINDLE_SESSION_ID".into(), spec.session_id.to_string());
        spec.env.insert(
            "SPINDLE_HOOK_INTERACT_URL".into(),
            format!("{}/interact", endpoint.trim_end_matches('/')),
        );
        spec.env.insert("SPINDLE_HOOK_URL".into(), endpoint.clone());

        let flags = &spec.args[..spec
            .args
            .iter()
            .position(|arg| arg == "--")
            .unwrap_or(spec.args.len())];
        let has = |flag: &str| {
            flags
                .iter()
                .any(|a| a == flag || a.strip_prefix(flag).is_some_and(|s| s.starts_with('=')))
        };
        let extra = match command_name(&spec.command).as_deref() {
            Some("claude") if !has("--settings") => {
                let handler = json!({"type": "command", "command": claude_hook_command()});
                let group = json!([{"hooks": [handler]}]);
                let hooks = json!({
                    "SessionStart": group,
                    "PreToolUse": [{"matcher": "AskUserQuestion", "hooks": [handler]}],
                    "PostToolUse": group,
                    "PermissionRequest": group,
                    "Stop": group,
                    "Notification": [{"matcher": "permission_prompt", "hooks": [handler]}],
                });
                Some((
                    "--settings",
                    dir.write("settings.json", &json!({"hooks":hooks}).to_string())?,
                ))
            }
            Some("pi") if !has("-e") && !has("--extension") => Some((
                "-e",
                dir.write("extension.js", include_str!("hooks/pi.js"))?,
            )),
            Some("jimu") if !has("--extension") => {
                let script = include_str!("hooks/jimu.js")
                    .replace("HOOK_ENDPOINT", &json!(endpoint).to_string());
                Some(("--extension", dir.write("extension.js", &script)?))
            }
            _ => None,
        };
        if let Some((flag, path)) = extra {
            spec.args
                .splice(flags.len()..flags.len(), [flag.into(), path]);
        }
        Ok(Some(dir))
    }

    fn write(&self, name: &str, content: &str) -> SpindleResult<String> {
        let path = self.0.join(name);
        fs::write(&path, content).map_err(hook_error)?;
        path.into_os_string()
            .into_string()
            .map_err(|_| SpindleError::Runtime(copy().hook_setup.into()))
    }
}

fn command_name(command: &str) -> Option<String> {
    let name = Path::new(command).file_name()?.to_str()?;
    #[cfg(windows)]
    {
        let lower = name.to_ascii_lowercase();
        let stripped = lower
            .strip_suffix(".exe")
            .or_else(|| lower.strip_suffix(".cmd"))
            .or_else(|| lower.strip_suffix(".bat"))
            .unwrap_or(&lower);
        Some(stripped.to_owned())
    }
    #[cfg(not(windows))]
    {
        Some(name.to_owned())
    }
}

fn claude_hook_command() -> String {
    let exe = std::env::current_exe()
        .ok()
        .filter(|path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.to_ascii_lowercase().starts_with("spindle"))
        })
        .map(|path| path.to_string_lossy().into_owned())
        .unwrap_or_else(|| "spindle".to_owned());
    #[cfg(windows)]
    let escaped = exe.replace('"', "\\\"");
    #[cfg(not(windows))]
    let escaped = exe
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('$', "\\$")
        .replace('`', "\\`");
    format!("\"{escaped}\" _hook")
}

fn hook_error(_: io::Error) -> SpindleError {
    SpindleError::Runtime(copy().hook_setup.into())
}
