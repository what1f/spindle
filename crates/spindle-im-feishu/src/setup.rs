//! Feishu one-click bot registration and capability onboarding.

use std::time::Duration;

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use spindle_core::{BotIdentity, SpindleError, SpindleResult};
use url::Url;

use crate::{
    FeishuConfig,
    client::{Client, path_segment},
};

const REGISTRATION_PATH: &str = "/oauth/v1/app/registration";
const FEISHU_ACCOUNTS_BASE: &str = "https://accounts.feishu.cn";
const FEISHU_API_BASE: &str = "https://open.feishu.cn";
const LARK_ACCOUNTS_BASE: &str = "https://accounts.larksuite.com";
const LARK_API_BASE: &str = "https://open.larksuite.com";

/// Tenant scopes required by Spindle's Feishu transport and onboarding checks.
pub const REQUIRED_TENANT_SCOPES: [&str; 13] = [
    "application:application:self_manage",
    "application:bot.basic_info:read",
    "cardkit:card:write",
    "contact:user.base:readonly",
    "im:chat:create",
    "im:chat:read",
    "im:chat.members:write_only",
    "im:message.group_msg.include_bot:read",
    "im:message.p2p_msg:readonly",
    "im:message:readonly",
    "im:message:send_as_bot",
    "im:message:update",
    "im:resource",
];

/// Event subscriptions required by Spindle over Feishu WebSocket long connection.
pub const REQUIRED_EVENTS: [&str; 2] = ["im.message.receive_v1", "card.action.trigger"];

/// Target Feishu/Lark deployment domain.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub enum FeishuDomain {
    #[default]
    Feishu,
    Lark,
    Custom {
        accounts_base: String,
        api_base: String,
    },
}

impl FeishuDomain {
    /// Builds a custom domain endpoint pair (primarily for mock testing).
    pub fn custom(accounts_base: impl Into<String>, api_base: impl Into<String>) -> Self {
        Self::Custom {
            accounts_base: accounts_base.into().trim_end_matches('/').to_owned(),
            api_base: api_base.into().trim_end_matches('/').to_owned(),
        }
    }

    /// Maps Feishu's `tenant_brand` string to the matching public domain.
    pub fn from_tenant_brand(brand: &str) -> Self {
        if brand.trim().eq_ignore_ascii_case("lark") {
            Self::Lark
        } else {
            Self::Feishu
        }
    }

    /// Switches public domains based on `tenant_brand`, leaving [`Self::Custom`] unchanged.
    pub fn resolve_tenant_brand(&self, tenant_brand: Option<&str>) -> Self {
        match (self, tenant_brand.filter(|s| !s.trim().is_empty())) {
            (Self::Custom { .. }, _) => self.clone(),
            (_, Some(brand)) => Self::from_tenant_brand(brand),
            (domain, None) => domain.clone(),
        }
    }

    pub fn accounts_base(&self) -> &str {
        match self {
            Self::Feishu => FEISHU_ACCOUNTS_BASE,
            Self::Lark => LARK_ACCOUNTS_BASE,
            Self::Custom { accounts_base, .. } => accounts_base.trim_end_matches('/'),
        }
    }

    pub fn api_base(&self) -> &str {
        match self {
            Self::Feishu => FEISHU_API_BASE,
            Self::Lark => LARK_API_BASE,
            Self::Custom { api_base, .. } => api_base.trim_end_matches('/'),
        }
    }

    /// Builds the Feishu/Lark launcher authorization URL pre-populated with required scopes and events.
    pub fn authorization_url(&self, app_id: &str) -> SpindleResult<String> {
        let app_id = app_id.trim();
        if app_id.is_empty() {
            return Err(SpindleError::InvalidInput(
                "Feishu app_id is required".into(),
            ));
        }
        #[derive(Serialize)]
        struct Addons<'a> {
            scopes: Scopes<'a>,
            events: Events<'a>,
        }
        #[derive(Serialize)]
        struct Scopes<'a> {
            tenant: &'a [&'a str],
            user: &'a [&'a str],
        }
        #[derive(Serialize)]
        struct Events<'a> {
            items: EventItems<'a>,
        }
        #[derive(Serialize)]
        struct EventItems<'a> {
            tenant: &'a [&'a str],
            user: &'a [&'a str],
        }

        let raw = serde_json::to_vec(&Addons {
            scopes: Scopes {
                tenant: &REQUIRED_TENANT_SCOPES,
                user: &[],
            },
            events: Events {
                items: EventItems {
                    tenant: &REQUIRED_EVENTS,
                    user: &[],
                },
            },
        })
        .map_err(|_| SpindleError::Im("Could not encode Feishu authorization request".into()))?;
        let addons = URL_SAFE_NO_PAD.encode(gzip_stored(&raw));
        let mut url = Url::parse(&format!("{}/page/launcher", self.api_base()))
            .map_err(|_| SpindleError::Im("Could not build Feishu authorization URL".into()))?;
        url.query_pairs_mut()
            .append_pair("clientID", app_id)
            .append_pair("addons", &addons);
        Ok(url.into())
    }
}

/// Active device-flow registration session returned by [`FeishuRegistrar::start`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FeishuRegistration {
    pub device_code: String,
    pub verification_uri: String,
    pub user_code: String,
    pub interval: Duration,
    pub expires_in: Duration,
}

/// Registered bot application credentials. `app_secret` is redacted in `Debug`.
pub struct FeishuRegistrationCredential {
    pub app_id: String,
    pub creator_open_id: String,
    pub tenant_brand: Option<String>,
    app_secret: String,
}

impl std::fmt::Debug for FeishuRegistrationCredential {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FeishuRegistrationCredential")
            .field("app_id", &self.app_id)
            .field("creator_open_id", &self.creator_open_id)
            .field("tenant_brand", &self.tenant_brand)
            .field("app_secret", &"<redacted>")
            .finish()
    }
}

impl FeishuRegistrationCredential {
    pub fn app_secret(&self) -> &str {
        &self.app_secret
    }
}

/// Result of a single [`FeishuRegistrar::poll`] call.
#[derive(Debug)]
pub enum FeishuRegistrationPoll {
    Pending { slow_down: bool },
    Complete(FeishuRegistrationCredential),
    Denied,
    Expired,
}

/// Snapshot of the bot's latest published scopes and event subscriptions.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CapabilityStatus {
    pub version: Option<String>,
    pub granted_scopes: Vec<String>,
    pub granted_events: Vec<String>,
    pub missing_scopes: Vec<String>,
    pub missing_events: Vec<String>,
    pub authorization_url: Option<String>,
}

impl CapabilityStatus {
    pub fn is_complete(&self) -> bool {
        self.missing_scopes.is_empty() && self.missing_events.is_empty()
    }
}

/// Computes missing required tenant scopes and event subscriptions.
pub fn capability_gaps(
    granted_scopes: &[String],
    granted_events: &[String],
) -> (Vec<String>, Vec<String>) {
    let missing_scopes = REQUIRED_TENANT_SCOPES
        .iter()
        .filter(|required| !granted_scopes.iter().any(|actual| actual == **required))
        .map(|scope| (*scope).to_owned())
        .collect();
    let missing_events = REQUIRED_EVENTS
        .iter()
        .filter(|required| !granted_events.iter().any(|actual| actual == **required))
        .map(|event| (*event).to_owned())
        .collect();
    (missing_scopes, missing_events)
}

/// Client for Feishu/Lark Personal Agent device-flow registration and onboarding checks.
#[derive(Clone)]
pub struct FeishuRegistrar {
    http: reqwest::Client,
    domain: FeishuDomain,
}

impl FeishuRegistrar {
    pub fn new(domain: FeishuDomain) -> SpindleResult<Self> {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(30))
            .redirect(reqwest::redirect::Policy::none())
            .user_agent(concat!("spindle/", env!("CARGO_PKG_VERSION")))
            .build()
            .map_err(|_| SpindleError::Im("Could not initialize Feishu setup client".into()))?;
        Ok(Self { http, domain })
    }

    pub fn domain(&self) -> &FeishuDomain {
        &self.domain
    }

    /// Returns a registrar sharing the underlying HTTP client against a different domain.
    pub fn with_domain(&self, domain: FeishuDomain) -> Self {
        Self {
            http: self.http.clone(),
            domain,
        }
    }

    pub fn authorization_url(&self, app_id: &str) -> SpindleResult<String> {
        self.domain.authorization_url(app_id)
    }

    /// Starts the Personal Agent device-flow registration session.
    pub async fn start(&self) -> SpindleResult<FeishuRegistration> {
        #[derive(Deserialize)]
        struct BeginResponse {
            #[serde(default)]
            device_code: String,
            #[serde(default)]
            verification_uri: String,
            #[serde(default)]
            verification_uri_complete: String,
            #[serde(default)]
            user_code: String,
            #[serde(default)]
            interval: u64,
            #[serde(default)]
            expires_in: u64,
        }

        let (status, response): (u16, BeginResponse) = self
            .post_form(&[
                ("action", "begin"),
                ("archetype", "PersonalAgent"),
                ("auth_method", "client_secret"),
                ("request_user_info", "open_id tenant_brand"),
            ])
            .await?;
        if !(200..300).contains(&status) {
            return Err(SpindleError::Im(format!(
                "Feishu app registration failed (HTTP {status})"
            )));
        }
        if response.device_code.is_empty() {
            return Err(SpindleError::Im(
                "Incomplete Feishu response (missing device_code)".into(),
            ));
        }
        let verification_uri = if !response.verification_uri_complete.is_empty() {
            response.verification_uri_complete
        } else if !response.user_code.is_empty() {
            format!(
                "{}/page/cli?user_code={}",
                self.domain.api_base(),
                path_segment(&response.user_code)
            )
        } else {
            response.verification_uri
        };
        if verification_uri.is_empty() {
            return Err(SpindleError::Im(
                "Incomplete Feishu response (missing verification_uri)".into(),
            ));
        }
        Ok(FeishuRegistration {
            device_code: response.device_code,
            verification_uri,
            user_code: response.user_code,
            interval: Duration::from_secs(response.interval.max(1)),
            expires_in: Duration::from_secs(response.expires_in.max(60)),
        })
    }

    /// Polls an active device-flow registration session once.
    pub async fn poll(&self, device_code: &str) -> SpindleResult<FeishuRegistrationPoll> {
        #[derive(Default, Deserialize)]
        struct UserInfo {
            #[serde(default)]
            open_id: String,
            #[serde(default)]
            tenant_brand: String,
        }
        #[derive(Default, Deserialize)]
        struct PollResponse {
            #[serde(default)]
            client_id: String,
            #[serde(default)]
            client_secret: String,
            #[serde(default)]
            user_info: UserInfo,
            #[serde(default)]
            error: String,
            #[serde(default)]
            error_description: String,
        }

        if device_code.trim().is_empty() {
            return Err(SpindleError::InvalidInput(
                "Feishu device_code is required".into(),
            ));
        }
        let (status, response): (u16, PollResponse) = self
            .post_form(&[("action", "poll"), ("device_code", device_code)])
            .await?;
        if !(200..300).contains(&status) && response.error.is_empty() {
            return Err(SpindleError::Im(format!(
                "Feishu app registration failed (HTTP {status})"
            )));
        }
        match response.error.as_str() {
            "authorization_pending" => Ok(FeishuRegistrationPoll::Pending { slow_down: false }),
            "slow_down" => Ok(FeishuRegistrationPoll::Pending { slow_down: true }),
            "access_denied" => Ok(FeishuRegistrationPoll::Denied),
            "expired_token" => Ok(FeishuRegistrationPoll::Expired),
            "" if !response.client_id.is_empty() && !response.client_secret.is_empty() => {
                let tenant_brand = Some(response.user_info.tenant_brand.trim())
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned);
                Ok(FeishuRegistrationPoll::Complete(
                    FeishuRegistrationCredential {
                        app_id: response.client_id,
                        creator_open_id: response.user_info.open_id,
                        tenant_brand,
                        app_secret: response.client_secret,
                    },
                ))
            }
            "" => Ok(FeishuRegistrationPoll::Pending { slow_down: false }),
            _ => Err(SpindleError::Im(if response.error_description.is_empty() {
                "Feishu app registration failed".into()
            } else {
                response.error_description
            })),
        }
    }

    /// Inspects the app's latest published tenant scopes and event subscriptions.
    pub async fn check_capabilities(
        &self,
        app_id: &str,
        app_secret: &str,
    ) -> SpindleResult<CapabilityStatus> {
        #[derive(Default, Deserialize)]
        struct AppVersionPage {
            #[serde(default)]
            items: Vec<AppVersion>,
        }
        #[derive(Default, Deserialize)]
        struct AppVersion {
            #[serde(default)]
            version: String,
            #[serde(default)]
            status: i64,
            #[serde(default)]
            publish_time: Option<Value>,
            #[serde(default)]
            event_infos: Vec<AppVersionEvent>,
            #[serde(default)]
            scopes: Vec<AppVersionScope>,
        }
        #[derive(Default, Deserialize)]
        struct AppVersionEvent {
            #[serde(default)]
            event_type: String,
        }
        #[derive(Default, Deserialize)]
        struct AppVersionScope {
            #[serde(default)]
            scope: String,
            #[serde(default)]
            token_types: Vec<String>,
        }

        let client = self.api_client(app_id, app_secret)?;
        let path = format!(
            "/open-apis/application/v6/applications/{}/app_versions?lang=zh_cn&page_size=20",
            path_segment(app_id.trim())
        );
        let body = client.get_json(&path).await?;
        let page: AppVersionPage = serde_json::from_value(body["data"].clone())
            .map_err(|_| SpindleError::Im("Could not parse Feishu app versions response".into()))?;
        let published = page
            .items
            .into_iter()
            .find(|item| item.status == 1 && item.publish_time.is_some());

        let (version, granted_scopes, granted_events) = match published {
            Some(item) => (
                Some(item.version).filter(|v| !v.trim().is_empty()),
                item.scopes
                    .into_iter()
                    .filter(|scope| scope.token_types.iter().any(|kind| kind == "tenant"))
                    .map(|scope| scope.scope)
                    .filter(|scope| !scope.trim().is_empty())
                    .collect(),
                item.event_infos
                    .into_iter()
                    .map(|event| event.event_type)
                    .filter(|event| !event.trim().is_empty())
                    .collect(),
            ),
            None => (None, Vec::new(), Vec::new()),
        };

        let (missing_scopes, missing_events) = capability_gaps(&granted_scopes, &granted_events);
        let authorization_url = if missing_scopes.is_empty() && missing_events.is_empty() {
            None
        } else {
            Some(self.domain.authorization_url(app_id)?)
        };
        Ok(CapabilityStatus {
            version,
            granted_scopes,
            granted_events,
            missing_scopes,
            missing_events,
            authorization_url,
        })
    }

    /// Verifies app credentials against Feishu Open Platform and returns the bot identity.
    pub async fn verify_bot(&self, app_id: &str, app_secret: &str) -> SpindleResult<BotIdentity> {
        self.api_client(app_id, app_secret)?.bot_identity().await
    }

    fn api_client(&self, app_id: &str, app_secret: &str) -> SpindleResult<Client> {
        let mut config = FeishuConfig::new(app_id, app_secret);
        config.base_url = self.domain.api_base().to_owned();
        Client::new(config)
    }

    async fn post_form<R: for<'de> Deserialize<'de>>(
        &self,
        fields: &[(&str, &str)],
    ) -> SpindleResult<(u16, R)> {
        let body = url::form_urlencoded::Serializer::new(String::new())
            .extend_pairs(fields)
            .finish();
        let url = format!("{}{REGISTRATION_PATH}", self.domain.accounts_base());
        let response = self
            .http
            .post(url)
            .header(
                reqwest::header::CONTENT_TYPE,
                "application/x-www-form-urlencoded",
            )
            .body(body)
            .send()
            .await
            .map_err(|_| SpindleError::Im("Could not reach Feishu registration service".into()))?;
        let status = response.status().as_u16();
        let parsed = response
            .json::<R>()
            .await
            .map_err(|_| SpindleError::Im("Could not parse Feishu registration response".into()))?;
        Ok((status, parsed))
    }
}

/// Encodes `input` as a valid RFC 1952 gzip stream using uncompressed DEFLATE stored blocks.
fn gzip_stored(input: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(input.len() + 23);
    out.extend_from_slice(&[0x1f, 0x8b, 0x08, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xff]);
    let chunks: Vec<&[u8]> = if input.is_empty() {
        vec![&[]]
    } else {
        input.chunks(u16::MAX as usize).collect()
    };
    let last_index = chunks.len() - 1;
    for (idx, chunk) in chunks.into_iter().enumerate() {
        let bfinal = u8::from(idx == last_index);
        let len = chunk.len() as u16;
        out.push(bfinal);
        out.extend_from_slice(&len.to_le_bytes());
        out.extend_from_slice(&(!len).to_le_bytes());
        out.extend_from_slice(chunk);
    }
    let crc = crc32(input);
    out.extend_from_slice(&crc.to_le_bytes());
    out.extend_from_slice(&(input.len() as u32).to_le_bytes());
    out
}

fn crc32(bytes: &[u8]) -> u32 {
    let mut crc = 0xffff_ffffu32;
    for &byte in bytes {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0xedb8_8320 & mask);
        }
    }
    !crc
}
