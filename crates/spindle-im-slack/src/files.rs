use crate::client::{SlackClient, field, http_error, required};
use serde_json::{Value, json};
use spindle_core::{Attachment, SpindleError, SpindleResult, ThreadRef};
use std::{io, path::Path};
use tokio::{fs, io::AsyncWriteExt};
use url::Url;

fn file_error(e: io::Error) -> SpindleError {
    SpindleError::Im(format!("Slack attachment: {e}"))
}

impl SlackClient {
    pub async fn upload_files(
        &self,
        files: &[Attachment],
        thread: &ThreadRef,
    ) -> SpindleResult<Option<String>> {
        let mut uploaded = Vec::with_capacity(files.len());
        let mut last_id = None;
        for file in files {
            let id = self.upload_bytes(file).await?;
            uploaded.push(json!({"id": id, "title": file.filename}));
            last_id = Some(id);
        }
        if !uploaded.is_empty() {
            // Share the group only after every file's bytes have reached Slack.
            Self::call(self.post("files.completeUploadExternal").json(&json!({
                "files": uploaded, "channel_id": thread.chat_id, "thread_ts": thread.thread_id
            })))
            .await?;
        }
        Ok(last_id)
    }

    async fn upload_bytes(&self, file: &Attachment) -> SpindleResult<String> {
        let data = fs::read(&file.local_path).await.map_err(file_error)?;
        let slot = Self::call(self.post("files.getUploadURLExternal").form(&[
            ("filename", file.filename.as_str()),
            ("length", &data.len().to_string()),
        ]))
        .await?;
        let id = required(&slot, "file_id")?;
        self.http
            .post(required(&slot, "upload_url")?)
            .header(reqwest::header::CONTENT_TYPE, "application/octet-stream")
            .body(data)
            .send()
            .await
            .map_err(http_error)?
            .error_for_status()
            .map_err(http_error)?;
        Ok(id.into())
    }

    pub async fn download(&self, file: &Value) -> SpindleResult<Attachment> {
        let raw_url = field(file, "url_private_download")
            .or_else(|| field(file, "url_private"))
            .ok_or_else(|| SpindleError::Im("No Slack file download URL".into()))?;
        let url =
            Url::parse(raw_url).map_err(|_| SpindleError::Im("Invalid Slack file URL".into()))?;
        // A remote file must never receive the workspace bot token.
        let slack_host = url
            .domain()
            .is_some_and(|d| d.ends_with(".slack.com") || d.ends_with(".slack-gov.com"));
        if !(url.origin() == self.base.origin() || (url.scheme() == "https" && slack_host)) {
            return Err(SpindleError::Im("Untrusted Slack file URL".into()));
        }
        let mut response = self
            .http
            .get(url)
            .bearer_auth(&self.config.bot_token)
            .send()
            .await
            .map_err(http_error)?
            .error_for_status()
            .map_err(http_error)?;
        let filename = Path::new(field(file, "name").unwrap_or("file"))
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("file");
        let dir = self
            .config
            .attachment_dir
            .clone()
            .unwrap_or_else(|| std::env::temp_dir().join("spindle-attachments"));
        fs::create_dir_all(&dir).await.map_err(file_error)?;
        let mut destination = dir.join(filename);
        let mut suffix = 0u64;
        let mut options = fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        options.mode(0o600);
        let mut output = loop {
            match options.open(&destination).await {
                Ok(handle) => break handle,
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                    suffix += 1;
                    destination = dir.join(format!("{suffix}-{filename}"));
                }
                Err(e) => return Err(file_error(e)),
            }
        };
        let result = async {
            let mut size = 0;
            while let Some(chunk) = response.chunk().await.map_err(http_error)? {
                output.write_all(&chunk).await.map_err(file_error)?;
                size += chunk.len() as u64;
            }
            output.flush().await.map_err(file_error)?;
            Ok(size)
        }
        .await;
        let size = match result {
            Ok(size) => size,
            Err(e) => {
                let _ = fs::remove_file(destination).await;
                return Err(e);
            }
        };
        Ok(Attachment {
            filename: filename.into(),
            mime_type: field(file, "mimetype").map(str::to_owned),
            local_path: destination.to_string_lossy().into_owned(),
            size_bytes: Some(size),
            im_file_key: field(file, "id").map(str::to_owned),
        })
    }
}
