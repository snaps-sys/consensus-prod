use crate::broker::callback::{CallbackError, CallbackEvent, CallbackFuture, VisionCallback};
use reqwest::header::HeaderValue;
use reqwest::{Client, Url};
use serde_json::json;
use std::fmt;
use std::time::Duration;

#[derive(Debug, Clone)]
pub struct HttpVisionCallback {
    client: Client,
    base_url: Url,
    token: Option<HeaderValue>,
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
    /// returns an error for invalid or non-http(s) URLs, missing host, or client build failure.
    pub fn new(url: &str, timeout: Duration) -> Result<Self, UrlError> {
        let base_url =
            Url::parse(url).map_err(|error| UrlError(format!("invalid callback URL: {error}")))?;
        if !matches!(base_url.scheme(), "http" | "https") {
            return Err(UrlError("callback URL must use http or https".into()));
        }
        if base_url.host_str().is_none() {
            return Err(UrlError("callback URL has no host".into()));
        }
        let client = Client::builder()
            .timeout(timeout)
            .build()
            .map_err(|error| UrlError(format!("failed to build callback client: {error}")))?;
        Ok(Self {
            client,
            base_url,
            token: None,
        })
    }

    /// validates and attaches an optional bearer token header.
    ///
    /// # Errors
    /// returns an error if the token contains whitespace, control bytes, or non-ASCII characters.
    pub fn with_token(mut self, token: Option<String>) -> Result<Self, UrlError> {
        self.token = match token.filter(|value| !value.is_empty()) {
            Some(value) => Some(validate_bearer_token(&value)?),
            None => None,
        };
        Ok(self)
    }

    fn endpoint(&self, incident_id: &str) -> Result<Url, CallbackError> {
        let mut url = self.base_url.clone();
        let mut segments = url.path_segments_mut().map_err(|()| {
            CallbackError::Permanent("callback URL cannot accept path segments".into())
        })?;
        segments.pop_if_empty();
        segments.extend(["api", "v1", "incidents", incident_id, "vision"]);
        drop(segments);
        Ok(url)
    }

    async fn patch(&self, event: &CallbackEvent) -> Result<(), CallbackError> {
        let url = self.endpoint(event.incident_id.get())?;
        let mut request = self.client.patch(url).json(&callback_body(event));
        if let Some(token) = &self.token {
            request = request.header(reqwest::header::AUTHORIZATION, token.clone());
        }
        let response = request.send().await.map_err(|error| {
            if error.is_timeout() {
                CallbackError::Transient("callback timed out".into())
            } else {
                CallbackError::Transient(format!("callback request failed: {error}"))
            }
        })?;
        classify_status(response.status().as_u16())
    }
}

impl VisionCallback for HttpVisionCallback {
    fn deliver(&self, event: CallbackEvent) -> CallbackFuture<'_> {
        Box::pin(async move { self.patch(&event).await })
    }
}

fn validate_bearer_token(token: &str) -> Result<HeaderValue, UrlError> {
    if !token.bytes().all(|byte| byte.is_ascii_graphic()) {
        return Err(UrlError(
            "callback token must contain only printable non-whitespace ASCII characters".into(),
        ));
    }
    let mut header = HeaderValue::from_str(&format!("Bearer {token}"))
        .map_err(|_| UrlError("callback token is not a valid HTTP header value".into()))?;
    header.set_sensitive(true);
    Ok(header)
}

fn callback_body(event: &CallbackEvent) -> serde_json::Value {
    match &event.outcome {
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
    }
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

    #[test]
    fn with_token_validates_bearer_header() {
        let base = HttpVisionCallback::new("http://127.0.0.1:8080", Duration::from_secs(1))
            .expect("callback");
        assert!(base.clone().with_token(None).expect("none").token.is_none());
        assert!(
            base.clone()
                .with_token(Some(String::new()))
                .expect("empty")
                .token
                .is_none()
        );
        let with = base
            .clone()
            .with_token(Some("secret-token".into()))
            .expect("valid token");
        let header = with.token.expect("header present");
        assert!(header.is_sensitive());
        assert_eq!(header.to_str().expect("ascii"), "Bearer secret-token");

        for bad in ["bad\r\nX-Inject: 1", "bad\ntoken", "bad token", "héllo"] {
            assert!(
                base.clone().with_token(Some(bad.into())).is_err(),
                "expected {bad:?} to be rejected"
            );
        }
    }

    #[test]
    fn endpoint_appends_encoded_incident_segment() {
        let cb =
            HttpVisionCallback::new("https://achtung.local:8443/prefix/", Duration::from_secs(1))
                .expect("https callback");
        let url = cb.endpoint("inc/1 2").expect("url");
        assert_eq!(
            url.as_str(),
            "https://achtung.local:8443/prefix/api/v1/incidents/inc%2F1%202/vision"
        );
    }
}
