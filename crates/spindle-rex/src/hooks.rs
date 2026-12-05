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
        if Path::new(&name).components().count() != 1 || name.contains('/') {
            return Err(SpindleError::InvalidInput(copy().invalid_session.into()));
        }
        let path = std::env::temp_dir().join(name);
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
        let extra = match Path::new(&spec.command)
            .file_name()
            .and_then(|s| s.to_str())
        {
            Some("claude") if !has("--settings") => {
                let script = dir.write("hook.sh", include_str!("hooks/claude.sh"))?;
                let quoted = script.replace('\'', "'\\''");
                let handler = json!({"type": "command", "command": format!("sh '{quoted}'")});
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

fn hook_error(_: io::Error) -> SpindleError {
    SpindleError::Runtime(copy().hook_setup.into())
}
