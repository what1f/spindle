//! Read-only zero-hook transcript JSONL discovery for common coding CLIs
//! (`claude`, `codex`, `pi`). Never mutates any user config or session files.

use crate::terminal::extract_latest_assistant_from_jsonl;
use std::fs::{self, File};
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

/// Discover the most recently modified JSONL transcript matching `(command, cwd)`
/// whose modification time is at or after `since` (with a small filesystem clock slack).
pub fn discover_latest_transcript(command: &str, cwd: &str, since: SystemTime) -> Option<PathBuf> {
    let bin = Path::new(command)
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or(command);
    let home = home_dir()?;
    let cutoff = since.checked_sub(Duration::from_secs(2)).unwrap_or(since);
    discover_latest_transcript_in(&home, bin, cwd, cutoff)
}

/// Same as [`discover_latest_transcript`] with an explicit home directory (useful for tests
/// or custom `CLAUDE_CONFIG_DIR` / `CODEX_HOME` / `PI_CODING_AGENT_DIR` overrides).
pub fn discover_latest_transcript_in(
    home: &Path,
    bin: &str,
    cwd: &str,
    cutoff: SystemTime,
) -> Option<PathBuf> {
    match bin {
        "claude" => discover_claude(home, cwd, cutoff),
        "codex" => discover_codex(home, cwd, cutoff),
        "pi" => discover_pi(home, cwd, cutoff),
        _ => None,
    }
}

/// Read the latest assistant message from a JSONL transcript file.
pub async fn read_latest_assistant_from_file(path: &Path) -> Option<String> {
    let content = tokio::fs::read_to_string(path).await.ok()?;
    extract_latest_assistant_from_jsonl(&content)
}

fn home_dir() -> Option<PathBuf> {
    if let Some(home) = std::env::var_os("HOME").filter(|s| !s.is_empty()) {
        return Some(PathBuf::from(home));
    }
    #[cfg(windows)]
    {
        if let Some(profile) = std::env::var_os("USERPROFILE").filter(|s| !s.is_empty()) {
            return Some(PathBuf::from(profile));
        }
        if let (Some(drive), Some(path)) = (
            std::env::var_os("HOMEDRIVE").filter(|s| !s.is_empty()),
            std::env::var_os("HOMEPATH").filter(|s| !s.is_empty()),
        ) {
            let mut combined = drive;
            combined.push(path);
            return Some(PathBuf::from(combined));
        }
    }
    None
}

fn discover_claude(home: &Path, cwd: &str, cutoff: SystemTime) -> Option<PathBuf> {
    let base = std::env::var_os("CLAUDE_CONFIG_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| home.join(".claude"))
        .join("projects");
    for candidate in cwd_variants(cwd) {
        if let Some(found) = newest_jsonl_in_dir(&base.join(encode_claude_cwd(&candidate)), cutoff)
        {
            return Some(found);
        }
    }
    None
}

fn discover_pi(home: &Path, cwd: &str, cutoff: SystemTime) -> Option<PathBuf> {
    let base = std::env::var_os("PI_CODING_AGENT_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| home.join(".pi").join("agent"))
        .join("sessions");
    for candidate in cwd_variants(cwd) {
        if let Some(found) = newest_jsonl_in_dir(&base.join(encode_pi_cwd(&candidate)), cutoff) {
            return Some(found);
        }
        if let Some(found) = newest_jsonl_in_dir(&base.join(encode_claude_cwd(&candidate)), cutoff)
        {
            return Some(found);
        }
    }
    None
}

fn discover_codex(home: &Path, cwd: &str, cutoff: SystemTime) -> Option<PathBuf> {
    let base = std::env::var_os("CODEX_HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| home.join(".codex"))
        .join("sessions");
    if !base.is_dir() {
        return None;
    }
    let variants = cwd_variants(cwd);
    let mut candidates: Vec<(SystemTime, PathBuf)> = Vec::new();
    collect_recent_jsonl(&base, cutoff, 4, &mut candidates);
    candidates.sort_by_key(|(mtime, _)| std::cmp::Reverse(*mtime));

    candidates
        .into_iter()
        .take(24)
        .map(|(_, path)| path)
        .find(|path| codex_session_matches_cwd(path, &variants))
}

fn codex_session_matches_cwd(path: &Path, variants: &[String]) -> bool {
    let Ok(file) = File::open(path) else {
        return false;
    };
    let reader = BufReader::new(file);
    for line in reader.lines().take(5).flatten() {
        let Ok(v) = serde_json::from_str::<serde_json::Value>(&line) else {
            continue;
        };
        let found_cwd = v["payload"]["cwd"].as_str().or_else(|| v["cwd"].as_str());
        if let Some(c) = found_cwd {
            let norm = normalize_path(c);
            return variants.iter().any(|v| v == &norm);
        }
    }
    false
}

fn cwd_variants(cwd: &str) -> Vec<String> {
    let mut out = vec![normalize_path(cwd)];
    if let Ok(canon) = fs::canonicalize(cwd)
        && let Some(s) = canon.to_str()
    {
        let norm = normalize_path(s);
        if !out.contains(&norm) {
            out.push(norm);
        }
    }
    out
}

fn newest_jsonl_in_dir(dir: &Path, cutoff: SystemTime) -> Option<PathBuf> {
    let entries = fs::read_dir(dir).ok()?;
    let mut best: Option<(SystemTime, PathBuf)> = None;
    for entry in entries.flatten() {
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) != Some("jsonl") {
            continue;
        }
        let Ok(meta) = entry.metadata() else {
            continue;
        };
        if !meta.is_file() {
            continue;
        }
        let Ok(mtime) = meta.modified() else {
            continue;
        };
        if mtime < cutoff {
            continue;
        }
        if best.as_ref().is_none_or(|(t, _)| mtime > *t) {
            best = Some((mtime, path));
        }
    }
    best.map(|(_, p)| p)
}

fn collect_recent_jsonl(
    dir: &Path,
    cutoff: SystemTime,
    depth: usize,
    out: &mut Vec<(SystemTime, PathBuf)>,
) {
    if depth == 0 {
        return;
    }
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(meta) = entry.metadata() else {
            continue;
        };
        if meta.is_dir() {
            collect_recent_jsonl(&path, cutoff, depth - 1, out);
        } else if meta.is_file()
            && path.extension().and_then(|e| e.to_str()) == Some("jsonl")
            && let Ok(mtime) = meta.modified()
            && mtime >= cutoff
        {
            out.push((mtime, path));
        }
    }
}

fn encode_claude_cwd(cwd: &str) -> String {
    normalize_path(cwd)
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '-' | '_') {
                c
            } else {
                '-'
            }
        })
        .collect()
}

fn encode_pi_cwd(cwd: &str) -> String {
    let trimmed = normalize_path(cwd);
    let inner = trimmed
        .trim_start_matches('/')
        .replace(['/', '\\', ':'], "-");
    format!("--{inner}--")
}

fn normalize_path(raw: &str) -> String {
    let trimmed = raw.trim_end_matches('/');
    if trimmed.is_empty() {
        "/".into()
    } else {
        trimmed.to_owned()
    }
}
