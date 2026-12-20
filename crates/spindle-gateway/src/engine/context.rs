use super::*;
use serde::Deserialize;
use std::fmt::Write;

impl SpindleGateway {
    pub(super) async fn worker_prompt(
        &self,
        session: &SessionRecord,
        current: &ContextEntry,
    ) -> SpindleResult<String> {
        let unread = self
            .store
            .list_context(
                &session.id,
                Some(session.last_seen_entry_id),
                &[ContextEntryKind::Message],
                None,
            )
            .await?;
        let mut prompt = String::new();
        for entry in unread
            .iter()
            .take_while(|entry| entry.id < current.id)
            .filter(|entry| {
                entry.kind == ContextEntryKind::Message
                    && entry.actor.kind != ActorKind::WorkerAgent
            })
        {
            if prompt.is_empty() {
                prompt.push_str("[Thread context since your last turn]\n");
            }
            write!(prompt, "- {}: ", entry.actor.name).unwrap();
            self.append_message(&mut prompt, session, entry).await?;
            prompt.push('\n');
        }
        if !prompt.is_empty() {
            writeln!(prompt, "\n[Current message from {}]", current.actor.name).unwrap();
        }
        self.append_message(&mut prompt, session, current).await?;
        Ok(prompt)
    }

    pub(super) async fn mark_seen(
        &self,
        session: &mut SessionRecord,
        id: EntryId,
    ) -> SpindleResult<()> {
        self.store.update_session_last_seen(&session.id, id).await?;
        session.last_seen_entry_id = id;
        Ok(())
    }

    async fn append_message(
        &self,
        prompt: &mut String,
        session: &SessionRecord,
        entry: &ContextEntry,
    ) -> SpindleResult<()> {
        prompt.push_str(&entry.text);
        if let Some(files) = entry.metadata.get("attachments") {
            let attachments = Vec::<Attachment>::deserialize(files)
                .map_err(|e| SpindleError::Internal(e.to_string()))?;
            if !attachments.is_empty() {
                if !entry.text.is_empty() {
                    prompt.push_str("\n\n");
                }
                prompt.push_str("[Attached files]");
                for file in attachments {
                    let delivered = self.stage_attachment_if_remote(session, &file).await;
                    write!(
                        prompt,
                        "\n- {} ({})",
                        delivered.local_path, delivered.filename
                    )
                    .unwrap();
                }
            }
        }
        Ok(())
    }
}
