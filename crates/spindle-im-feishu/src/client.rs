//! Feishu REST requests. Only HTTP status and platform error codes leave this module.
mod attachments;
pub(crate) use attachments::Resource;

use std::{
    collections::HashMap,
    time::{Duration, Instant},
};

use reqwest::{Method, RequestBuilder};
use serde_json::{Value, json};
use spindle_core::{
    BotIdentity, CopyOverrides, ImPlatform, SessionId, SpindleError, SpindleResult,
};
use tokio::sync::{Mutex, OnceCell, RwLock};

use crate::FeishuConfig;

pub(crate) struct Client {
    http: reqwest::Client,
    config: FeishuConfig,
    token: Mutex<Option<(String, Instant)>>,
    identity: OnceCell<BotIdentity>,
    names: RwLock<HashMap<String, String>>,
}

struct ApiError {
    status: u16,
    code: Option<i64>,
    unsupported_mode: bool,
}

enum RequestError {
    Api(ApiError),
    Other(SpindleError),
}

impl From<RequestError> for SpindleError {
    fn from(err: RequestError) -> Self {
        match err {
            RequestError::Api(e) => Self::Im(match e.code {
                Some(code @ (230002 | 232011)) => format!(
                    "Feishu error (code {code}): bot is not a member of the target chat; add the worker bot to the group first"
                ),
                Some(code @ (41050 | 99991672 | 99991676 | 99991679)) => format!(
                    "Feishu permission denied (code {code}): missing required app scope in Feishu Open Platform"
                ),
                Some(232017) => {
                    "Feishu error (code 232017): only group owner or admins can add members".into()
                }
                Some(232019) => {
                    "Feishu error (code 232019): concurrent group member update conflict; retry"
                        .into()
                }
                Some(code @ (10003 | 10014 | 99991663 | 99991668)) => {
                    format!("Feishu authentication failed (code {code}): check app credentials")
                }
                Some(code) => format!("Feishu returned HTTP {} (code {code})", e.status),
                None => format!("Feishu returned HTTP {}", e.status),
            }),
            RequestError::Other(e) => e,
        }
    }
}

pub(crate) fn field<'a>(value: &'a Value, key: &str) -> Option<&'a str> {
    value.get(key)?.as_str().filter(|s| !s.trim().is_empty())
}

pub(crate) fn path_segment(value: &str) -> String {
    url::form_urlencoded::byte_serialize(value.as_bytes()).collect()
}

pub(crate) fn required(value: &Value, key: &str) -> SpindleResult<String> {
    field(value, key)
        .map(str::to_owned)
        .ok_or_else(|| SpindleError::Im(format!("Incomplete Feishu response (missing {key})")))
}

impl Client {
    pub(crate) fn new(mut config: FeishuConfig) -> SpindleResult<Self> {
        config
            .base_url
            .truncate(config.base_url.trim_end_matches('/').len());
        if config.app_id.trim().is_empty() || config.app_secret.trim().is_empty() {
            return Err(SpindleError::InvalidInput(
                "Feishu credentials are required".into(),
            ));
        }
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(30))
            .redirect(reqwest::redirect::Policy::none())
            .user_agent(concat!("spindle/", env!("CARGO_PKG_VERSION")))
            .build()
            .map_err(|_| SpindleError::Im("Could not initialize Feishu client".into()))?;
        Ok(Self {
            http,
            config,
            token: Mutex::default(),
            identity: OnceCell::new(),
            names: RwLock::default(),
        })
    }

    pub(crate) fn copy(&self) -> &CopyOverrides {
        &self.config.copy
    }

    pub(crate) fn app_id(&self) -> &str {
        &self.config.app_id
    }

    fn request(&self, method: Method, path: &str) -> RequestBuilder {
        self.http
            .request(method, format!("{}{path}", self.config.base_url))
    }

    async fn execute(request: RequestBuilder) -> Result<Value, RequestError> {
        let response = request
            .send()
            .await
            .map_err(|_| RequestError::Other(SpindleError::Im("Could not reach Feishu".into())))?;
        let status = response.status();
        let body = response.json::<Value>().await.unwrap_or(Value::Null);
        let code = body["code"].as_i64();
        if status.is_success() && code == Some(0) {
            return Ok(body);
        }
        // A generic invalid-parameter code can also mean an invalid owner.
        // Change the group mode only if Feishu identifies that specific field.
        let invalid_mode_field = body["error"]["field_violations"]
            .as_array()
            .into_iter()
            .flatten()
            .any(|v| field(v, "field") == Some("chat_mode"));
        let message = body["msg"]
            .as_str()
            .unwrap_or_default()
            .to_ascii_lowercase();
        let names_mode = ["chat_mode", "chat mode", "topic mode"]
            .iter()
            .any(|s| message.contains(s));
        let rejects_mode = [
            "unsupported",
            "not support",
            "only support",
            "invalid",
            "oneof",
            "must be one of",
        ]
        .iter()
        .any(|s| message.contains(s));
        let unsupported_mode = (status.is_client_error() || status.is_success())
            && (invalid_mode_field || (names_mode && rejects_mode));
        Err(RequestError::Api(ApiError {
            status: status.as_u16(),
            code,
            unsupported_mode,
        }))
    }

    async fn token(&self) -> SpindleResult<String> {
        let mut cache = self.token.lock().await;
        let now = Instant::now();
        if let Some((token, refresh_at)) = &*cache
            && now < *refresh_at
        {
            return Ok(token.clone());
        }
        let value = Self::execute(
            self.request(
                Method::POST,
                "/open-apis/auth/v3/tenant_access_token/internal",
            )
            .json(&json!({"app_id": self.config.app_id, "app_secret": self.config.app_secret})),
        )
        .await?;
        let token = field(&value, "tenant_access_token")
            .ok_or_else(|| SpindleError::Im("Feishu authentication failed".into()))?
            .to_owned();
        let ttl = value["expire"]
            .as_u64()
            .filter(|v| *v > 0)
            .ok_or_else(|| SpindleError::Im("Missing Feishu credential lifetime".into()))?;
        let refresh_at = now
            .checked_add(Duration::from_secs(ttl - (ttl / 5).min(60)))
            .ok_or_else(|| SpindleError::Im("Invalid Feishu credential lifetime".into()))?;
        *cache = Some((token.clone(), refresh_at));
        Ok(token)
    }

    async fn with_token<T, F: Future<Output = Result<T, RequestError>>>(
        &self,
        send: impl Fn(String) -> F,
    ) -> Result<T, RequestError> {
        let mut refreshed = false;
        loop {
            let token = self.token().await.map_err(RequestError::Other)?;
            match send(token.clone()).await {
                Err(RequestError::Api(e))
                    if !refreshed && matches!(e.code, Some(99991663 | 99991668)) =>
                {
                    refreshed = true;
                    let mut cache = self.token.lock().await;
                    if cache.as_ref().is_some_and(|(current, _)| *current == token) {
                        *cache = None;
                    }
                }
                result => return result,
            }
        }
    }

    async fn authorized(
        &self,
        method: Method,
        path: &str,
        body: Option<&Value>,
    ) -> Result<Value, RequestError> {
        self.with_token(|token| {
            let mut request = self.request(method.clone(), path).bearer_auth(token);
            if let Some(body) = body {
                request = request.json(body);
            }
            Self::execute(request)
        })
        .await
    }

    pub(crate) async fn sender_name(&self, id: &str, supplied: &str) -> String {
        if supplied != id {
            self.names.write().await.insert(id.into(), supplied.into());
            return supplied.into();
        }
        if let Some(name) = self.names.read().await.get(id) {
            return name.clone();
        }
        let path = format!(
            "/open-apis/contact/v3/users/{}?user_id_type=open_id",
            path_segment(id)
        );
        let name = match self.authorized(Method::GET, &path, None).await {
            Ok(response) => field(&response["data"]["user"], "name")
                .unwrap_or(id)
                .to_owned(),
            Err(RequestError::Api(e))
                if e.status == 403
                    || matches!(e.code, Some(41050 | 99991672 | 99991676 | 99991679)) =>
            {
                id.to_owned()
            }
            Err(_) => return id.to_owned(),
        };
        self.names.write().await.insert(id.into(), name.clone());
        name
    }

    pub(crate) async fn get_json(&self, path: &str) -> SpindleResult<Value> {
        Ok(self.authorized(Method::GET, path, None).await?)
    }

    pub(crate) async fn api(
        &self,
        method: Method,
        path: &str,
        body: &Value,
    ) -> SpindleResult<Value> {
        Ok(self.authorized(method, path, Some(body)).await?["data"].take())
    }

    pub(crate) async fn bot_identity(&self) -> SpindleResult<BotIdentity> {
        self.identity
            .get_or_try_init(|| async {
                let response = self
                    .authorized(Method::GET, "/open-apis/bot/v3/info", None)
                    .await?;
                let bot = &response["bot"];
                Ok(BotIdentity {
                    platform: ImPlatform::Feishu,
                    bot_id: required(bot, "open_id")?,
                    bot_name: required(bot, "app_name")?,
                })
            })
            .await
            .cloned()
    }

    pub(crate) async fn ws_endpoint(&self) -> SpindleResult<Value> {
        let response = Self::execute(
            self.request(Method::POST, "/callback/ws/endpoint")
                .header("locale", "zh")
                .json(&json!({"AppID": self.config.app_id, "AppSecret": self.config.app_secret})),
        )
        .await?;
        Ok(response["data"].clone())
    }

    pub(crate) async fn create_group(
        &self,
        owner: &str,
        collaborators: &[String],
        session: &SessionId,
    ) -> SpindleResult<String> {
        let query = url::form_urlencoded::Serializer::new(String::new())
            .append_pair("user_id_type", "open_id")
            .append_pair("set_bot_manager", "true")
            .append_pair("uuid", session.as_str())
            .finish();
        let path = format!("/open-apis/im/v1/chats?{query}");
        let mut group = json!({"name":"Spindle", "chat_mode":"topic", "chat_type":"private",
            "owner_id":owner, "user_id_list":[owner]});
        let response = match self.authorized(Method::POST, &path, Some(&group)).await {
            Err(RequestError::Api(e)) if e.unsupported_mode => {
                group["chat_mode"] = json!("group");
                group["group_message_type"] = json!("thread");
                self.authorized(Method::POST, &path, Some(&group)).await?
            }
            result => result?,
        };
        let chat = required(&response["data"], "chat_id")?;
        for id in collaborators {
            let id_type = if id.starts_with("cli_") {
                "app_id"
            } else {
                "open_id"
            };
            let path = format!("/open-apis/im/v1/chats/{chat}/members?member_id_type={id_type}");
            // Invitations are optional. One rejected ID must not prevent other invitations.
            match self
                .api(Method::POST, &path, &json!({"id_list":[id]}))
                .await
            {
                Ok(data)
                    if [
                        "invalid_id_list",
                        "not_existed_id_list",
                        "pending_approval_id_list",
                    ]
                    .iter()
                    .all(|key| data[key].as_array().is_none_or(Vec::is_empty)) => {}
                _ => tracing::warn!("Feishu collaborator invitation was not confirmed"),
            }
        }
        Ok(chat)
    }

    pub(crate) async fn send_card(
        &self,
        id_type: &str,
        id: &str,
        card: Value,
        uuid: &str,
    ) -> SpindleResult<Value> {
        self.api(Method::POST, &format!("/open-apis/im/v1/messages?receive_id_type={id_type}"),
            &json!({"receive_id":id, "msg_type":"interactive", "content":card.to_string(), "uuid":uuid})).await
    }

    pub(crate) async fn reply(
        &self,
        root: &str,
        kind: &str,
        content: Value,
    ) -> SpindleResult<String> {
        let data = self
            .api(
                Method::POST,
                &format!("/open-apis/im/v1/messages/{root}/reply"),
                &json!({"msg_type":kind, "content":content.to_string(), "reply_in_thread":true}),
            )
            .await?;
        required(&data, "message_id")
    }

    pub(crate) async fn patch_card(&self, message: &str, card: Value) -> SpindleResult<()> {
        self.api(
            Method::PATCH,
            &format!("/open-apis/im/v1/messages/{message}"),
            &json!({"content":card.to_string()}),
        )
        .await?;
        Ok(())
    }
}
