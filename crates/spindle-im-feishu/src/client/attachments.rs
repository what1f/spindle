//! Message resource downloads and multipart uploads.
use std::{
    fs::OpenOptions,
    io::{self, Write},
    path::Path,
    sync::atomic::{AtomicU64, Ordering},
};

use reqwest::{Method, header, multipart};
use serde_json::{Value, json};
use spindle_core::{Attachment, SpindleError, SpindleResult};

use super::{ApiError, Client, RequestError, path_segment, required};

pub(crate) enum Resource {
    Image(String),
    File { key: String, filename: String },
}

const IMAGE_FORMATS: &[(&str, &str)] = &[
    ("png", "image/png"),
    ("jpg", "image/jpeg"),
    ("jpeg", "image/jpeg"),
    ("gif", "image/gif"),
    ("webp", "image/webp"),
];

fn safe_filename(name: &str) -> String {
    let leaf = name.rsplit(['/', '\\']).next().unwrap_or_default();
    let mut result = String::new();
    for c in leaf.trim().trim_matches('.').chars() {
        if result.len() + c.len_utf8() > 200 {
            break;
        }
        result.push(
            if c.is_control() || matches!(c, ':' | '<' | '>' | '"' | '|' | '?' | '*') {
                '_'
            } else {
                c
            },
        );
    }
    if result.is_empty() {
        "attachment".into()
    } else {
        result
    }
}

fn image_format(filename: &str, mime: Option<&str>) -> Option<&'static str> {
    let mime = mime.unwrap_or_default().split(';').next()?.trim();
    if mime.eq_ignore_ascii_case("image/jpg") {
        return Some("image/jpeg");
    }
    let ext = Path::new(filename)
        .extension()
        .and_then(|s| s.to_str())
        .unwrap_or_default();
    IMAGE_FORMATS
        .iter()
        .find(|(_, ty)| ty.eq_ignore_ascii_case(mime))
        .or_else(|| {
            IMAGE_FORMATS
                .iter()
                .find(|(suffix, _)| suffix.eq_ignore_ascii_case(ext))
        })
        .map(|(_, ty)| *ty)
}

fn image_mime(bytes: &[u8]) -> Option<&'static str> {
    if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        Some("image/png")
    } else if bytes.starts_with(&[0xff, 0xd8, 0xff]) {
        Some("image/jpeg")
    } else if bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a") {
        Some("image/gif")
    } else if bytes.starts_with(b"RIFF") && bytes.get(8..12) == Some(b"WEBP") {
        Some("image/webp")
    } else {
        None
    }
}

fn save(directory: &Path, filename: &str, bytes: &[u8]) -> io::Result<String> {
    static SEQUENCE: AtomicU64 = AtomicU64::new(0);
    std::fs::create_dir_all(directory)?;
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    loop {
        let seq = SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let path = directory.join(format!("{}-{seq}-{filename}", std::process::id()));
        let path = path
            .to_str()
            .ok_or_else(|| io::Error::other("Invalid attachment directory"))?;
        match options.open(path) {
            Ok(mut file) => {
                if let Err(e) = file.write_all(bytes) {
                    drop(file);
                    let _ = std::fs::remove_file(path);
                    return Err(e);
                }
                return Ok(path.to_owned());
            }
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e),
        }
    }
}

impl Client {
    pub(crate) async fn download(
        &self,
        message: &str,
        resource: Resource,
    ) -> SpindleResult<Attachment> {
        let (kind, key, filename) = match resource {
            Resource::Image(key) => ("image", key, None),
            Resource::File { key, filename } => ("file", key, Some(filename)),
        };
        let path = format!(
            "/open-apis/im/v1/messages/{}/resources/{}?type={kind}",
            path_segment(message),
            path_segment(&key)
        );
        let (bytes, mut mime) = self
            .with_token(|token| {
                let request = self.request(Method::GET, &path).bearer_auth(token);
                async move {
                    let read_error = || {
                        RequestError::Other(SpindleError::Im(
                            "Could not download the Feishu attachment".into(),
                        ))
                    };
                    let response = request.send().await.map_err(|_| read_error())?;
                    let status = response.status();
                    let mime = response
                        .headers()
                        .get(header::CONTENT_TYPE)
                        .and_then(|h| h.to_str().ok())
                        .and_then(|s| s.split(';').next())
                        .map(|s| s.trim().to_ascii_lowercase());
                    let json_response = mime.as_deref() == Some("application/json")
                        && !response.headers().contains_key(header::CONTENT_DISPOSITION);
                    let bytes = response.bytes().await.map_err(|_| read_error())?;
                    if !status.is_success() || json_response {
                        let code = serde_json::from_slice::<Value>(&bytes)
                            .ok()
                            .and_then(|v| v["code"].as_i64());
                        if !status.is_success() || code.is_some_and(|c| c != 0) {
                            return Err(RequestError::Api(ApiError {
                                status: status.as_u16(),
                                code,
                                unsupported_mode: false,
                            }));
                        }
                    }
                    Ok((bytes, mime))
                }
            })
            .await?;
        let filename = match filename {
            Some(name) => safe_filename(&name),
            None => {
                if let Some(ty) = image_mime(&bytes) {
                    mime = Some(ty.to_owned());
                }
                IMAGE_FORMATS
                    .iter()
                    .find(|(_, ty)| Some(*ty) == mime.as_deref())
                    .map_or_else(|| "image".to_owned(), |(ext, _)| format!("image.{ext}"))
            }
        };
        let directory = self
            .config
            .attachment_dir
            .clone()
            .unwrap_or_else(|| std::env::temp_dir().join("spindle-attachments"));
        let size = bytes.len() as u64;
        let name = filename.clone();
        let local_path = tokio::task::spawn_blocking(move || save(&directory, &name, &bytes))
            .await
            .ok()
            .and_then(Result::ok)
            .ok_or_else(|| SpindleError::Im("Could not save the Feishu attachment".into()))?;
        Ok(Attachment {
            filename,
            mime_type: mime,
            size_bytes: Some(size),
            im_file_key: Some(key),
            local_path,
        })
    }

    pub(crate) async fn reply_attachment(
        &self,
        root: &str,
        attachment: &Attachment,
    ) -> SpindleResult<String> {
        let filename = &attachment.filename;
        let image = image_format(filename, attachment.mime_type.as_deref());
        let (kind, endpoint, key) = if image.is_some() {
            ("image", "/open-apis/im/v1/images", "image_key")
        } else {
            ("file", "/open-apis/im/v1/files", "file_key")
        };
        let response = self
            .with_token(|token| {
                let filename = filename.clone();
                async move {
                    let bytes = tokio::fs::read(&attachment.local_path).await.map_err(|_| {
                        RequestError::Other(SpindleError::Im(
                            "Could not read the attachment".into(),
                        ))
                    })?;
                    let part = multipart::Part::bytes(bytes)
                        .file_name(filename.clone())
                        .mime_str(image.unwrap_or("application/octet-stream"))
                        .expect("static MIME type");
                    let form = if image.is_some() {
                        multipart::Form::new().text("image_type", "message")
                    } else {
                        multipart::Form::new()
                            .text("file_type", "stream")
                            .text("file_name", filename)
                    };
                    Self::execute(
                        self.request(Method::POST, endpoint)
                            .bearer_auth(token)
                            .multipart(form.part(kind, part)),
                    )
                    .await
                }
            })
            .await?;
        self.reply(
            root,
            kind,
            json!({(key): required(&response["data"], key)?}),
        )
        .await
    }
}
