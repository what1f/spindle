use std::time::Duration;

use reqwest::{
    Method, Response,
    header::{AUTHORIZATION, HeaderValue},
    multipart::{Form, Part},
};
use serde_json::{Value, json};
use spindle_core::{Attachment, BotIdentity, ImPlatform, SpindleError, SpindleResult};
use tokio::sync::OnceCell;

use crate::{DiscordConfig, components::limit, copy::Copy};

pub(crate) struct Client {
    pub config: DiscordConfig,
    pub http: reqwest::Client,
    base: String,
    auth: HeaderValue,
    identity: OnceCell<BotIdentity>,
}

pub(crate) fn http_error(error: reqwest::Error) -> SpindleError {
    // The URL can contain a callback token or a signed attachment URL.
    SpindleError::Im(error.without_url().to_string())
}

pub(crate) fn field<'a>(value: &'a Value, key: &str) -> SpindleResult<&'a str> {
    value[key]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| SpindleError::Im(format!("Discord did not return {key}")))
}

enum Upload<'a> {
    File(&'a Attachment),
    Markdown { filename: &'a str, text: String },
}

impl Upload<'_> {
    fn filename(&self) -> &str {
        match self {
            Self::File(file) => &file.filename,
            Self::Markdown { filename, .. } => filename,
        }
    }

    async fn part(&self) -> SpindleResult<Part> {
        let part = match self {
            Self::File(file) => {
                let bytes = tokio::fs::read(&file.local_path)
                    .await
                    .map_err(|e| SpindleError::Im(format!("Cannot read attachment: {e}")))?;
                let part = Part::bytes(bytes);
                match &file.mime_type {
                    Some(mime) => part.mime_str(mime).map_err(http_error)?,
                    None => part,
                }
            }
            Self::Markdown { text, .. } => Part::text(text.clone())
                .mime_str("text/markdown")
                .map_err(http_error)?,
        };
        Ok(part.file_name(self.filename().to_owned()))
    }
}

impl Client {
    pub fn new(mut config: DiscordConfig) -> SpindleResult<Self> {
        let token = config.bot_token.trim();
        config.bot_token = token
            .strip_prefix("Bot ")
            .unwrap_or(token)
            .trim()
            .to_owned();
        if config.bot_token.is_empty() {
            return Err(SpindleError::InvalidInput(
                "Missing Discord bot token".into(),
            ));
        }
        let mut auth = HeaderValue::from_str(&format!("Bot {}", config.bot_token))
            .map_err(|_| SpindleError::InvalidInput("Invalid Discord bot token".into()))?;
        auth.set_sensitive(true);
        let base = config
            .api_base_url
            .as_deref()
            .unwrap_or("https://discord.com/api/v10")
            .trim_end_matches('/')
            .into();
        let http = reqwest::Client::builder()
            .user_agent(concat!("Spindle/", env!("CARGO_PKG_VERSION")))
            .timeout(Duration::from_secs(60))
            .build()
            .map_err(http_error)?;
        Ok(Self {
            config,
            http,
            base,
            auth,
            identity: OnceCell::new(),
        })
    }

    pub async fn identity(&self) -> SpindleResult<&BotIdentity> {
        self.identity
            .get_or_try_init(|| async {
                let user = self.get("/users/@me").await?;
                Ok(BotIdentity {
                    platform: ImPlatform::Discord,
                    bot_id: field(&user, "id")?.into(),
                    bot_name: field(&user, "global_name")
                        .or_else(|_| field(&user, "username"))?
                        .into(),
                })
            })
            .await
    }

    async fn request(
        &self,
        method: Method,
        path: &str,
        payload: Option<&Value>,
        files: &[Upload<'_>],
    ) -> SpindleResult<Response> {
        let url = format!("{}{path}", self.base);
        for attempt in 0..=3 {
            let mut request = self
                .http
                .request(method.clone(), &url)
                .header(AUTHORIZATION, &self.auth);
            if let Some(payload) = payload {
                request = if files.is_empty() {
                    request.json(payload)
                } else {
                    let mut form = Form::new().part(
                        "payload_json",
                        Part::text(payload.to_string())
                            .mime_str("application/json")
                            .map_err(http_error)?,
                    );
                    for (index, file) in files.iter().enumerate() {
                        form = form.part(format!("files[{index}]"), file.part().await?);
                    }
                    request.multipart(form)
                };
            }
            let response = request.send().await.map_err(http_error)?;
            if response.status() != reqwest::StatusCode::TOO_MANY_REQUESTS || attempt == 3 {
                return response.error_for_status().map_err(http_error);
            }
            let delay = response.json::<Value>().await.map_err(http_error)?["retry_after"]
                .as_f64()
                .and_then(|s| Duration::try_from_secs_f64(s).ok())
                .ok_or_else(|| SpindleError::Im("Discord rate limit has no retry time".into()))?;
            tokio::time::sleep(delay).await;
        }
        unreachable!()
    }

    pub async fn get(&self, path: &str) -> SpindleResult<Value> {
        self.request(Method::GET, path, None, &[])
            .await?
            .json()
            .await
            .map_err(http_error)
    }

    pub async fn post(&self, path: &str, payload: &Value) -> SpindleResult<Value> {
        self.request(Method::POST, path, Some(payload), &[])
            .await?
            .json()
            .await
            .map_err(http_error)
    }

    async fn message(
        &self,
        method: Method,
        path: &str,
        mut payload: Value,
        files: &[Attachment],
    ) -> SpindleResult<Response> {
        let mut uploads: Vec<_> = files.iter().map(Upload::File).collect();
        if let Some(body) = payload
            .pointer("/embeds/0/description")
            .and_then(Value::as_str)
            && limit(body, 4096) != body
        {
            // Keep the whole answer or approval details accessible on the same Discord message.
            let preview = format!("{}…", limit(body, 4095));
            uploads.push(Upload::Markdown {
                filename: Copy::new(&self.config.copy).full_text,
                text: body.into(),
            });
            payload["embeds"][0]["description"] = preview.into();
        }
        if !uploads.is_empty() {
            payload["attachments"] = uploads
                .iter()
                .enumerate()
                .map(|(id, file)| json!({"id": id, "filename": file.filename()}))
                .collect();
        }
        self.request(method, path, Some(&payload), &uploads).await
    }

    pub async fn send(
        &self,
        channel: &str,
        payload: Value,
        files: &[Attachment],
    ) -> SpindleResult<String> {
        let response = self
            .message(
                Method::POST,
                &format!("/channels/{channel}/messages"),
                payload,
                files,
            )
            .await?;
        Ok(field(&response.json::<Value>().await.map_err(http_error)?, "id")?.into())
    }

    pub async fn patch(&self, channel: &str, message: &str, payload: Value) -> SpindleResult<()> {
        self.message(
            Method::PATCH,
            &format!("/channels/{channel}/messages/{message}"),
            payload,
            &[],
        )
        .await?;
        Ok(())
    }

    pub async fn acknowledge(&self, id: &str, token: &str, response: &Value) -> SpindleResult<()> {
        // Interaction callbacks use the interaction token and have a three-second deadline.
        self.http
            .post(format!("{}/interactions/{id}/{token}/callback", self.base))
            .json(response)
            .send()
            .await
            .map_err(http_error)?
            .error_for_status()
            .map_err(http_error)?;
        Ok(())
    }
}
