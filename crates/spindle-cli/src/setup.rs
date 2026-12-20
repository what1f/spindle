//! Interactive one-click bot provisioning (`spindle setup feishu` / `spindle setup slack`).

use crate::config::{default_config_file, default_env_file};
use anyhow::{Context, Result, bail};
use qrcode::{Color, QrCode};
use spindle_im_feishu::setup::{FeishuDomain, FeishuRegistrar, FeishuRegistrationPoll};
use std::io::{self, Write};
use std::path::Path;
use std::time::{Duration, Instant};

pub async fn run_setup_feishu(lark: bool) -> Result<()> {
    let initial_domain = if lark {
        FeishuDomain::Lark
    } else {
        FeishuDomain::Feishu
    };
    let registrar = FeishuRegistrar::new(initial_domain.clone())?;
    let brand_label = if lark { "Lark" } else { "Feishu" };

    println!("Starting {brand_label} one-click bot registration...");
    let reg = registrar
        .start()
        .await
        .context("failed to start Feishu app registration")?;

    println!();
    print_terminal_qr(&reg.verification_uri);
    println!();
    println!("Scan the QR code with your {brand_label} mobile app (or open in browser):");
    println!("  {}", reg.verification_uri);
    if !reg.user_code.is_empty() {
        println!("  Code: {}", reg.user_code);
    }
    println!();
    println!("Waiting for confirmation...");

    let deadline = Instant::now() + reg.expires_in;
    let mut interval = reg.interval.max(Duration::from_secs(2));
    let cred = loop {
        if Instant::now() >= deadline {
            bail!("registration timed out before confirmation; run `spindle setup feishu` again");
        }
        tokio::time::sleep(interval).await;
        match registrar.poll(&reg.device_code).await? {
            FeishuRegistrationPoll::Pending { slow_down } => {
                if slow_down {
                    interval = (interval + Duration::from_secs(2)).min(Duration::from_secs(15));
                }
            }
            FeishuRegistrationPoll::Complete(cred) => break cred,
            FeishuRegistrationPoll::Denied => {
                bail!("registration was cancelled in {brand_label}");
            }
            FeishuRegistrationPoll::Expired => {
                bail!("registration QR code expired; run `spindle setup feishu` again");
            }
        }
    };

    let effective_domain = initial_domain.resolve_tenant_brand(cred.tenant_brand.as_deref());
    let registrar = registrar.with_domain(effective_domain.clone());

    // Persist credentials safely without ever printing app_secret.
    let env_path = default_env_file();
    upsert_env_entries(
        &env_path,
        &[
            ("SPINDLE_WORKER_APP_ID", cred.app_id.as_str()),
            ("SPINDLE_WORKER_APP_SECRET", cred.app_secret()),
        ],
    )?;

    let cfg_path = default_config_file();
    let custom_base_url = matches!(effective_domain, FeishuDomain::Lark)
        .then(|| effective_domain.api_base().to_owned());
    upsert_feishu_config(
        &cfg_path,
        (!cred.creator_open_id.is_empty()).then_some(cred.creator_open_id.as_str()),
        custom_base_url.as_deref(),
    )?;

    println!();
    println!("Registered bot app: {}", cred.app_id);
    if !cred.creator_open_id.is_empty() {
        println!("Default owner:      {}", cred.creator_open_id);
    }
    println!("Saved credentials:  {}", env_path.display());
    println!("Updated config:     {}", cfg_path.display());

    // Check required permissions & events; guide one-click authorization if needed.
    match registrar
        .check_capabilities(&cred.app_id, cred.app_secret())
        .await
    {
        Ok(mut status) => {
            if !status.is_complete() {
                println!();
                println!(
                    "App created, but {} permission(s) and {} event(s) need approval.",
                    status.missing_scopes.len(),
                    status.missing_events.len()
                );
                if let Some(auth_url) = status.authorization_url.as_deref() {
                    println!();
                    print_terminal_qr(auth_url);
                    println!();
                    println!("Scan or open to approve required permissions and publish the bot:");
                    println!("  {auth_url}");
                    println!();
                    println!("Waiting for permission approval (press Ctrl+C to finish later)...");
                    let auth_deadline = Instant::now() + Duration::from_secs(300);
                    while Instant::now() < auth_deadline {
                        tokio::select! {
                            _ = tokio::time::sleep(Duration::from_secs(3)) => {}
                            _ = tokio::signal::ctrl_c() => {
                                println!("\nStopped waiting. Run `spindle doctor` once permissions are approved.");
                                return Ok(());
                            }
                        }
                        if let Ok(next) = registrar
                            .check_capabilities(&cred.app_id, cred.app_secret())
                            .await
                            && next.is_complete()
                        {
                            status = next;
                            break;
                        }
                    }
                }
            }
            if status.is_complete() {
                println!("Permissions and events verified.");
            } else {
                println!(
                    "Still waiting for {} permission(s) / {} event(s); open the authorization link above and publish the app.",
                    status.missing_scopes.len(),
                    status.missing_events.len()
                );
            }
        }
        Err(err) => {
            tracing::debug!(error = %err, "capability check unavailable right after registration");
            if let Ok(auth_url) = registrar.authorization_url(&cred.app_id) {
                println!();
                println!("If permissions are not active yet, approve them here:");
                println!("  {auth_url}");
            }
        }
    }

    if let Ok(bot) = registrar.verify_bot(&cred.app_id, cred.app_secret()).await {
        println!("Verified bot:       {} ({})", bot.bot_name, bot.bot_id);
    }

    println!();
    println!("Next step: run `spindle server` (or `spindle service install`).");
    Ok(())
}

pub async fn run_setup_slack() -> Result<()> {
    let manifest = serde_json::json!({
        "display_information": {
            "name": "Spindle",
            "description": "Bridge background coding agents to Slack threads"
        },
        "features": {
            "bot_user": {
                "display_name": "Spindle",
                "always_online": true
            }
        },
        "oauth_config": {
            "scopes": {
                "bot": [
                    "app_mentions:read",
                    "channels:history",
                    "channels:read",
                    "chat:write",
                    "files:read",
                    "files:write",
                    "groups:history",
                    "groups:read",
                    "im:history",
                    "im:read",
                    "im:write",
                    "users:read"
                ]
            }
        },
        "settings": {
            "event_subscriptions": {
                "bot_events": [
                    "app_mention",
                    "message.channels",
                    "message.groups",
                    "message.im"
                ]
            },
            "interactivity": {
                "is_enabled": true
            },
            "socket_mode_enabled": true
        }
    });
    let encoded = urlencoding_component(&manifest.to_string());
    let create_url = format!("https://api.slack.com/apps?new_app=1&manifest_json={encoded}");

    println!("Create a pre-configured Slack app via App Manifest:");
    println!("  {create_url}");
    println!();
    println!("After creating the app:");
    println!("  1. Install to Workspace -> copy Bot User OAuth Token (xoxb-...)");
    println!(
        "  2. Basic Information -> App-Level Tokens -> create token with `connections:write` (xapp-...)"
    );
    println!();

    let bot_token = prompt_line("Bot Token (xoxb-...): ")?;
    let app_token = prompt_line("App Token (xapp-...): ")?;
    if !bot_token.starts_with("xoxb-") {
        bail!("expected Bot Token starting with xoxb-");
    }
    if !app_token.starts_with("xapp-") {
        bail!("expected App Token starting with xapp-");
    }

    let env_path = default_env_file();
    upsert_env_entries(
        &env_path,
        &[
            ("SPINDLE_SLACK_BOT_TOKEN", bot_token.as_str()),
            ("SPINDLE_SLACK_APP_TOKEN", app_token.as_str()),
        ],
    )?;
    println!("Saved Slack credentials to {}", env_path.display());
    println!("Next step: run `spindle server` (or `spindle service install`).");
    Ok(())
}

fn prompt_line(label: &str) -> Result<String> {
    print!("{label}");
    io::stdout().flush()?;
    let mut line = String::new();
    io::stdin().read_line(&mut line)?;
    Ok(line.trim().to_owned())
}

fn urlencoding_component(input: &str) -> String {
    let mut out = String::with_capacity(input.len() * 2);
    for b in input.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char)
            }
            _ => {
                use std::fmt::Write;
                let _ = write!(out, "%{b:02X}");
            }
        }
    }
    out
}

/// Render a compact QR code in the terminal using Unicode half-block characters.
pub fn print_terminal_qr(data: &str) {
    let Ok(code) = QrCode::new(data.as_bytes()) else {
        return;
    };
    let width = code.width();
    let is_dark = |x: isize, y: isize| -> bool {
        if x < 0 || y < 0 || x >= width as isize || y >= width as isize {
            false
        } else {
            code[(x as usize, y as usize)] == Color::Dark
        }
    };
    let quiet = 1isize;
    let total = width as isize + quiet * 2;
    let mut y = -quiet;
    while y < width as isize + quiet {
        let mut line = String::with_capacity(total as usize);
        for x in -quiet..(width as isize + quiet) {
            let top = is_dark(x, y);
            let bottom = is_dark(x, y + 1);
            let ch = match (top, bottom) {
                (true, true) => '█',
                (true, false) => '▀',
                (false, true) => '▄',
                (false, false) => ' ',
            };
            line.push(ch);
        }
        println!("{line}");
        y += 2;
    }
}

pub fn upsert_env_entries(path: &Path, pairs: &[(&str, &str)]) -> Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let existing = if path.exists() {
        std::fs::read_to_string(path)?
    } else {
        String::new()
    };
    let mut lines: Vec<String> = existing.lines().map(str::to_owned).collect();
    for &(key, val) in pairs {
        let entry = format!("{key}={val}");
        if let Some(slot) = lines.iter_mut().find(|line| {
            line.trim_start()
                .split_once('=')
                .is_some_and(|(k, _)| k.trim() == key)
        }) {
            *slot = entry;
        } else {
            lines.push(entry);
        }
    }
    let mut output = lines.join("\n");
    if !output.ends_with('\n') {
        output.push('\n');
    }
    std::fs::write(path, output)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600));
    }
    Ok(())
}

fn upsert_feishu_config(
    path: &Path,
    owner_open_id: Option<&str>,
    base_url: Option<&str>,
) -> Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let mut doc: toml::Table = if path.exists() {
        let raw = std::fs::read_to_string(path)
            .with_context(|| format!("failed to read {}", path.display()))?;
        raw.parse::<toml::Table>()
            .with_context(|| format!("failed to parse {}", path.display()))?
    } else {
        toml::Table::new()
    };

    let im = doc
        .entry("im")
        .or_insert_with(|| toml::Value::Table(toml::Table::new()))
        .as_table_mut()
        .context("[im] in config.toml must be a table")?;

    im.entry("default")
        .or_insert_with(|| toml::Value::String("feishu".into()));
    if let Some(owner) = owner_open_id {
        im.insert(
            "default_owner_open_id".into(),
            toml::Value::String(owner.to_owned()),
        );
    }

    let feishu = im
        .entry("feishu")
        .or_insert_with(|| toml::Value::Table(toml::Table::new()))
        .as_table_mut()
        .context("[im.feishu] in config.toml must be a table")?;
    feishu.insert("enabled".into(), toml::Value::Boolean(true));
    if let Some(url) = base_url {
        feishu.insert("base_url".into(), toml::Value::String(url.to_owned()));
    }

    let rendered = toml::to_string_pretty(&doc)?;
    std::fs::write(path, rendered)?;
    Ok(())
}
