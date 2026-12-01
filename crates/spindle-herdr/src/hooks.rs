use crate::copy::messages;
use serde_json::{Map, Value, json};
use spindle_core::{SpawnAgentSpec, SpindleError, SpindleResult};
use std::{
    fs, io,
    path::{Path, PathBuf},
};

pub(crate) struct HookDir(PathBuf);

impl Drop for HookDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

impl HookDir {
    pub(crate) fn prepare(spec: &mut SpawnAgentSpec) -> SpindleResult<Option<Self>> {
        let Some(endpoint) = spec
            .hook_endpoint
            .clone()
            .filter(|_| spec.enable_hooks && spec.attach_ref.is_none())
        else {
            return Ok(None);
        };
        let id = spec.session_id.as_str();
        if id.is_empty()
            || !id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
        {
            return Err(SpindleError::InvalidInput(messages().hook_setup.into()));
        }
        let path = std::env::temp_dir().join(format!("spindle-hc-hooks-{id}"));
        let mut builder = fs::DirBuilder::new();
        #[cfg(unix)]
        std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
        // Refuse an existing directory or symlink. Drop only removes what we created.
        builder.create(&path).map_err(|_| setup_error())?;
        let dir = Self(path);
        spec.env.insert("SPINDLE_SESSION_ID".into(), id.into());
        spec.env.insert(
            "SPINDLE_HOOK_INTERACT_URL".into(),
            format!("{}/interact", endpoint.trim_end_matches('/')),
        );
        spec.env.insert("SPINDLE_HOOK_URL".into(), endpoint.clone());
        dir.configure(spec, &endpoint).map_err(|_| setup_error())?;
        Ok(Some(dir))
    }

    fn configure(&self, spec: &mut SpawnAgentSpec, endpoint: &str) -> io::Result<()> {
        let command = Path::new(&spec.command)
            .file_name()
            .and_then(|name| name.to_str());
        let option_end = spec
            .args
            .iter()
            .position(|arg| arg == "--")
            .unwrap_or(spec.args.len());
        let options = &spec.args[..option_end];
        let has = |flag: &str| {
            options.iter().any(|arg| {
                arg == flag || arg.strip_prefix(flag).is_some_and(|s| s.starts_with('='))
            })
        };
        let (flag, path) = match command {
            Some("claude") if !has("--settings") => {
                let script = self.0.join("hook.sh");
                fs::write(&script, include_str!("hooks/claude.sh"))?;
                let quoted = script.to_string_lossy().replace('\'', "'\\''");
                let handler = json!({"type": "command", "command": format!("sh '{quoted}'")});
                let mut hooks = Map::new();
                for name in ["SessionStart", "PostToolUse", "Stop", "Notification"] {
                    let mut group = json!({"hooks": [handler]});
                    if name == "Notification" {
                        group["matcher"] = Value::from("permission_prompt");
                    }
                    hooks.insert(name.into(), json!([group]));
                }
                let path = self.0.join("settings.json");
                fs::write(&path, json!({"hooks": hooks}).to_string())?;
                ("--settings", path)
            }
            Some("pi") if !has("-e") && !has("--extension") => {
                let path = self.0.join("extension.js");
                fs::write(&path, include_str!("hooks/pi.js"))?;
                ("-e", path)
            }
            Some("jimu") if !has("--extension") => {
                let path = self.0.join("extension.js");
                let source = include_str!("hooks/jimu.js")
                    .replace("SPINDLE_ENDPOINT", &json!(endpoint).to_string());
                fs::write(&path, source)?;
                ("--extension", path)
            }
            _ => return Ok(()),
        };
        spec.args.splice(
            option_end..option_end,
            [flag.into(), path.to_string_lossy().into_owned()],
        );
        Ok(())
    }
}

fn setup_error() -> SpindleError {
    SpindleError::Runtime(messages().hook_setup.into())
}
