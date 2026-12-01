use crate::{SlackConfig, blocks::Card};
use reqwest::{Client, RequestBuilder};
use serde_json::{Value, json};
use spindle_core::{BotIdentity, ImPlatform, SpindleError, SpindleResult, ThreadRef};
use std::{collections::HashMap, time::Duration};
use tokio::sync::{OnceCell, RwLock};
use url::Url;

pub(crate) struct Identity {
    pub bot: BotIdentity,
    pub bot_id: Option<String>,
}

pub(crate) struct SlackClient {
    pub config: SlackConfig,
    pub http: Client,
    pub base: Url,
    identity: OnceCell<Identity>,
    users: RwLock<HashMap<String, String>>,
}

pub(crate) fn field<'a>(value: &'a Value, key: &str) -> Option<&'a str> {
    value[key].as_str().filter(|s| !s.is_empty())
}

pub(crate) fn required<'a>(value: &'a Value, key: &str) -> SpindleResult<&'a str> {
    field(value, key).ok_or_else(|| SpindleError::Im(format!("Slack response is missing {key}")))
}

pub(crate) fn http_error(error: reqwest::Error) -> SpindleError {
    SpindleError::Im(error.without_url().to_string())
}

impl SlackClient {
    pub fn new(config: SlackConfig) -> SpindleResult<Self> {
        let base = config
            .api_base_url
            .as_deref()
            .unwrap_or("https://slack.com/api");
        let base = Url::parse(base.trim_end_matches('/'))
            .ok()
            .filter(|u| {
                matches!(u.scheme(), "http" | "https")
                    && u.host().is_some()
                    && u.query().is_none()
                    && u.fragment().is_none()
            })
            .ok_or_else(|| SpindleError::InvalidInput("Invalid Slack API URL".into()))?;
        let http = Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(120))
            .build()
            .map_err(http_error)?;
        Ok(Self {
            config,
            base,
            http,
            identity: OnceCell::new(),
            users: RwLock::default(),
        })
    }

    fn endpoint(&self, method: &str) -> String {
        format!("{}/{method}", self.base.as_str().trim_end_matches('/'))
    }

    pub fn post(&self, method: &str) -> RequestBuilder {
        self.http
            .post(self.endpoint(method))
            .bearer_auth(&self.config.bot_token)
    }

    pub async fn call(request: RequestBuilder) -> SpindleResult<Value> {
        let value: Value = request
            .send()
            .await
            .map_err(http_error)?
            .error_for_status()
            .map_err(http_error)?
            .json()
            .await
            .map_err(http_error)?;
        if value["ok"] != true {
            return Err(SpindleError::Im(format!(
                "Slack: {}",
                field(&value, "error").unwrap_or("request failed")
            )));
        }
        Ok(value)
    }

    pub async fn identity(&self) -> SpindleResult<&Identity> {
        self.identity
            .get_or_try_init(|| async {
                let response = Self::call(self.post("auth.test")).await?;
                Ok(Identity {
                    bot: BotIdentity {
                        platform: ImPlatform::Slack,
                        bot_id: required(&response, "user_id")?.into(),
                        bot_name: required(&response, "user")?.into(),
                    },
                    bot_id: field(&response, "bot_id").map(str::to_owned),
                })
            })
            .await
    }

    pub async fn socket_url(&self) -> SpindleResult<String> {
        let response = Self::call(
            self.http
                .post(self.endpoint("apps.connections.open"))
                .bearer_auth(&self.config.app_token),
        )
        .await?;
        Ok(required(&response, "url")?.into())
    }

    pub async fn display_name(&self, id: &str) -> String {
        if let Some(name) = self.users.read().await.get(id) {
            return name.clone();
        }
        let request = self
            .http
            .get(self.endpoint("users.info"))
            .bearer_auth(&self.config.bot_token)
            .query(&[("user", id)]);
        if let Ok(response) = Self::call(request).await {
            let user = &response["user"];
            if let Some(name) = field(&user["profile"], "display_name")
                .or_else(|| field(&user["profile"], "real_name"))
                .or_else(|| field(user, "real_name"))
                .or_else(|| field(user, "name"))
            {
                self.users.write().await.insert(id.into(), name.into());
                return name.into();
            }
        }
        id.into()
    }

    pub async fn direct_channel(&self, user: &str) -> SpindleResult<String> {
        let channel = Self::call(
            self.post("conversations.open")
                .json(&json!({"users": user})),
        )
        .await
        .and_then(|v| required(&v["channel"], "id").map(str::to_owned));
        channel.or_else(|err| {
            self.config
                .default_channel_id
                .clone()
                .filter(|s| !s.is_empty())
                .ok_or(err)
        })
    }

    pub async fn message(
        &self,
        channel: &str,
        thread_ts: Option<&str>,
        mut body: Value,
    ) -> SpindleResult<String> {
        body["channel"] = json!(channel);
        if let Some(ts) = thread_ts {
            body["thread_ts"] = json!(ts);
        }
        let response = Self::call(self.post("chat.postMessage").json(&body)).await?;
        Ok(required(&response, "ts")?.into())
    }

    pub async fn reply(&self, thread: &ThreadRef, card: Card) -> SpindleResult<String> {
        self.message(&thread.chat_id, Some(&thread.thread_id), card.payload())
            .await
    }

    pub async fn update(&self, channel: &str, ts: &str, card: Card) -> SpindleResult<()> {
        let mut body = card.payload();
        body["channel"] = json!(channel);
        body["ts"] = json!(ts);
        Self::call(self.post("chat.update").json(&body)).await?;
        Ok(())
    }
}
