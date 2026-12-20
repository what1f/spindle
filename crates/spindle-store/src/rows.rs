//! Decode SQLite columns using the core types' wire representations.
use chrono::{DateTime, SecondsFormat, Utc};
use rusqlite::{Result, Row, types::Type};
use serde_json::Value;
use spindle_core::{ApprovalRecord, ContextEntry, SessionRecord, SpindleEvent, ThreadRef};

pub(super) fn timestamp(date: DateTime<Utc>) -> String {
    date.to_rfc3339_opts(SecondsFormat::Nanos, true)
}

pub(super) fn tag(value: Value) -> String {
    value
        .as_str()
        .expect("core enum serializes to a string")
        .to_owned()
}

fn column_error(
    row: &Row<'_>,
    name: &str,
    err: impl std::error::Error + Send + Sync + 'static,
) -> rusqlite::Error {
    rusqlite::Error::FromSqlConversionFailure(
        row.as_ref().column_index(name).expect("selected column"),
        Type::Text,
        Box::new(err),
    )
}

macro_rules! json_column {
    ($row:expr, $name:literal) => {
        serde_json::from_str(&$row.get::<_, String>($name)?)
            .map_err(|err| column_error($row, $name, err))?
    };
}

macro_rules! tag_column {
    ($row:expr, $name:literal) => {
        serde_json::from_value(Value::String($row.get($name)?))
            .map_err(|err| column_error($row, $name, err))?
    };
}

fn date(row: &Row<'_>, name: &str) -> Result<DateTime<Utc>> {
    row.get::<_, String>(name)?
        .parse()
        .map_err(|err| column_error(row, name, err))
}

pub(super) fn session(row: &Row<'_>) -> Result<SessionRecord> {
    Ok(SessionRecord {
        id: row.get::<_, String>("id")?.into(),
        title: row.get("title")?,
        node_id: row.get("node_id")?,
        runtime_kind: row.get("runtime_kind")?,
        agent_command: row.get("agent_command")?,
        cwd: row.get("cwd")?,
        state: tag_column!(row, "state"),
        thread: ThreadRef {
            platform: tag_column!(row, "platform"),
            chat_id: row.get("chat_id")?,
            root_message_id: row.get("root_message_id")?,
            thread_id: row.get("thread_id")?,
            thread_url: row.get("thread_url")?,
            p2p_entry_message_id: row.get("p2p_entry_message_id")?,
        },
        worker_bot_id: row.get("worker_bot_id")?,
        worker_bot_name: row.get("worker_bot_name")?,
        runtime_ref: row.get("runtime_ref")?,
        owned_runtime: row.get::<_, i64>("owned_runtime")? != 0,
        last_seen_entry_id: row.get("last_seen_entry_id")?,
        watch_events: json_column!(row, "watch_events_json"),
        notify_mentions: json_column!(row, "notify_mentions_json"),
        metadata: json_column!(row, "metadata_json"),
        created_at: date(row, "created_at")?,
        updated_at: date(row, "updated_at")?,
    })
}

pub(super) fn context(row: &Row<'_>) -> Result<ContextEntry> {
    Ok(ContextEntry {
        id: row.get("id")?,
        session_id: row.get::<_, String>("session_id")?.into(),
        kind: tag_column!(row, "kind"),
        actor: json_column!(row, "actor_json"),
        text: row.get("text")?,
        mentions: json_column!(row, "mentions_json"),
        im_message_id: row.get("im_message_id")?,
        metadata: json_column!(row, "metadata_json"),
        created_at: date(row, "created_at")?,
    })
}

pub(super) fn event(row: &Row<'_>) -> Result<SpindleEvent> {
    Ok(SpindleEvent {
        seq: row.get("seq")?,
        session_id: row.get::<_, String>("session_id")?.into(),
        kind: tag_column!(row, "kind"),
        payload: json_column!(row, "payload_json"),
        created_at: date(row, "created_at")?,
    })
}

pub(super) fn approval(row: &Row<'_>) -> Result<ApprovalRecord> {
    Ok(ApprovalRecord {
        id: row.get::<_, String>("id")?.into(),
        session_id: row.get::<_, String>("session_id")?.into(),
        title: row.get("title")?,
        summary: row.get("summary")?,
        options: json_column!(row, "options_json"),
        status: tag_column!(row, "status"),
        selected_option_id: row.get("selected_option_id")?,
        resolved_by: row
            .get::<_, Option<String>>("resolved_by_json")?
            .map(|v| serde_json::from_str(&v))
            .transpose()
            .map_err(|err| column_error(row, "resolved_by_json", err))?,
        im_message_id: row.get("im_message_id")?,
        created_at: date(row, "created_at")?,
        resolved_at: row
            .get::<_, Option<String>>("resolved_at")?
            .map(|v| v.parse())
            .transpose()
            .map_err(|err| column_error(row, "resolved_at", err))?,
    })
}
