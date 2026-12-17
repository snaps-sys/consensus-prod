use crate::broker::callback::{CallbackError, CallbackEvent, CallbackFuture, VisionCallback};
use serde_json::json;
use std::fmt;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

#[derive(Debug, Clone)]
pub struct HttpVisionCallback {
    host: String,
    port: u16,
    base_path: String,
    timeout: Duration,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UrlError(String);

impl fmt::Display for UrlError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for UrlError {}

impl HttpVisionCallback {
    /// # Errors
    /// returns an error for non-http URLs or malformed host/port.
    pub fn new(url: &str, timeout: Duration) -> Result<Self, UrlError> {
        // shortcut: http only; add a TLS-capable client if achtung is exposed over https.
        let rest = url
            .strip_prefix("http://")
            .ok_or_else(|| UrlError("callback URL must start with http://".into()))?;
        let (authority, path) = match rest.split_once('/') {
            Some((authority, path)) => (authority, format!("/{path}")),
            None => (rest, String::new()),
        };
        let (host, port) = parse_authority(authority)?;
        Ok(Self {
            host,
            port,
            base_path: path.trim_end_matches('/').to_string(),
            timeout,
        })
    }

    async fn patch(&self, event: &CallbackEvent) -> Result<(), CallbackError> {
        let body = callback_body(event)?;
        let incident = encode_segment(event.incident_id.get());
        let path = format!("{}/api/v1/incidents/{incident}/vision", self.base_path);
        let host_header = if self.host.contains(':') {
            format!("[{}]", self.host)
        } else {
            self.host.clone()
        };
        let request = format!(
            "PATCH {path} HTTP/1.1\r\nHost: {host_header}:{}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            self.port,
            body.len()
        );
        tokio::time::timeout(self.timeout, async {
            let mut stream = TcpStream::connect((self.host.as_str(), self.port))
                .await
                .map_err(|error| {
                    CallbackError::Transient(format!("callback connect failed: {error}"))
                })?;
            stream
                .write_all(request.as_bytes())
                .await
                .map_err(|error| {
                    CallbackError::Transient(format!("callback write failed: {error}"))
                })?;
            stream.write_all(body.as_bytes()).await.map_err(|error| {
                CallbackError::Transient(format!("callback write failed: {error}"))
            })?;
            let status = read_status(&mut stream).await?;
            classify_status(status)
        })
        .await
        .map_err(|_| CallbackError::Transient("callback timed out".into()))?
    }
}

impl VisionCallback for HttpVisionCallback {
    fn deliver(&self, event: CallbackEvent) -> CallbackFuture<'_> {
        Box::pin(async move { self.patch(&event).await })
    }
}

fn parse_authority(authority: &str) -> Result<(String, u16), UrlError> {
    if authority.is_empty() {
        return Err(UrlError("callback URL has no host".into()));
    }
    let (host, port) = if let Some(rest) = authority.strip_prefix('[') {
        let Some((host, after)) = rest.split_once(']') else {
            return Err(UrlError("callback URL has invalid IPv6 host".into()));
        };
        let port = if after.is_empty() {
            80
        } else if let Some(port) = after.strip_prefix(':') {
            port.parse::<u16>()
                .map_err(|_| UrlError("callback URL has invalid port".into()))?
        } else {
            return Err(UrlError("callback URL has invalid authority".into()));
        };
        (host.to_string(), port)
    } else if let Some((host, port)) = authority.rsplit_once(':') {
        let port = port
            .parse::<u16>()
            .map_err(|_| UrlError("callback URL has invalid port".into()))?;
        (host.to_string(), port)
    } else {
        (authority.to_string(), 80)
    };
    if host.is_empty() {
        return Err(UrlError("callback URL has no host".into()));
    }
    Ok((host, port))
}

fn callback_body(event: &CallbackEvent) -> Result<String, CallbackError> {
    let value = match &event.outcome {
        crate::types::outcome::Outcome::Success(result) => json!({
            "job_id": event.job_id.get(),
            "status": "tagged",
            "label": result.label(),
            "confidence": result.confidence(),
        }),
        crate::types::outcome::Outcome::Failure(failure) => json!({
            "job_id": event.job_id.get(),
            "status": "failed",
            "failure_reason": failure.to_string(),
        }),
    };
    serde_json::to_string(&value)
        .map_err(|error| CallbackError::Permanent(format!("callback encode failed: {error}")))
}

fn classify_status(status: u16) -> Result<(), CallbackError> {
    let error = match status {
        200..=299 => return Ok(()),
        408 | 429 | 500..=599 => CallbackError::Transient,
        400..=499 => CallbackError::Permanent,
        _ => {
            return Err(CallbackError::Permanent(format!(
                "callback returned unexpected HTTP {status}"
            )));
        }
    };
    Err(error(format!("callback returned HTTP {status}")))
}

fn encode_segment(value: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut encoded = String::with_capacity(value.len());
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            encoded.push(char::from(byte));
        } else {
            encoded.push('%');
            encoded.push(char::from(HEX[usize::from(byte >> 4)]));
            encoded.push(char::from(HEX[usize::from(byte & 0x0f)]));
        }
    }
    encoded
}

async fn read_status(stream: &mut TcpStream) -> Result<u16, CallbackError> {
    let mut response = Vec::new();
    let mut buffer = [0u8; 512];
    loop {
        let read = stream
            .read(&mut buffer)
            .await
            .map_err(|error| CallbackError::Transient(format!("callback read failed: {error}")))?;
        if read == 0 {
            break;
        }
        response.extend_from_slice(&buffer[..read]);
        if response.windows(4).any(|window| window == b"\r\n\r\n") {
            break;
        }
        if response.len() > 8192 {
            return Err(CallbackError::Permanent(
                "callback response headers too large".into(),
            ));
        }
    }
    let line = response
        .split(|byte| *byte == b'\n')
        .next()
        .and_then(|line| std::str::from_utf8(line).ok())
        .ok_or_else(|| CallbackError::Permanent("callback response has no status line".into()))?;
    line.split_whitespace()
        .nth(1)
        .and_then(|code| code.parse::<u16>().ok())
        .ok_or_else(|| CallbackError::Permanent("callback response status is invalid".into()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn assert_transient(status: u16) {
        assert!(
            matches!(classify_status(status), Err(CallbackError::Transient(_))),
            "status {status} should be transient"
        );
    }

    fn assert_permanent(status: u16) {
        assert!(
            matches!(classify_status(status), Err(CallbackError::Permanent(_))),
            "status {status} should be permanent"
        );
    }

    #[test]
    fn classify_status_success() {
        for status in [200, 204, 299] {
            assert_eq!(classify_status(status), Ok(()), "status {status}");
        }
    }

    #[test]
    fn classify_status_transient() {
        for status in [408, 429, 500, 503, 599] {
            assert_transient(status);
        }
    }

    #[test]
    fn classify_status_permanent() {
        for status in [400, 404, 422] {
            assert_permanent(status);
        }
    }

    #[test]
    fn classify_status_unexpected_permanent() {
        for status in [300, 301, 302, 399, 600] {
            assert_permanent(status);
        }
    }
}
