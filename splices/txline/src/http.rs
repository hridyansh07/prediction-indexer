//! TxLINE's guest session and event streams.

use std::time::Duration;

use reqwest::header::{
    ACCEPT, ACCEPT_ENCODING, AUTHORIZATION, CACHE_CONTROL, CONTENT_ENCODING, HeaderValue,
};
use reqwest::{Client, Response, StatusCode};

const ANSWER_TIMEOUT: Duration = Duration::from_secs(30);

/// One socket's client: its own connection, and its own guest session.
pub struct TxLine {
    client: Client,
    url: String,
    key: HeaderValue,
    session: Option<HeaderValue>,
}

/// A header the HTTP stack never prints.
pub fn secret(value: &str) -> Result<HeaderValue, String> {
    // The error is replaced: nothing derived from a secret goes into a message.
    let mut header =
        HeaderValue::from_str(value).map_err(|_| "a secret is not a valid header value")?;
    header.set_sensitive(true);
    Ok(header)
}

impl TxLine {
    pub fn new(url: &str, key: HeaderValue) -> Result<Self, String> {
        let client = Client::builder()
            .http1_only()
            .tcp_nodelay(true)
            .connect_timeout(Duration::from_secs(15))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(describe)?;
        Ok(TxLine {
            client,
            url: url.trim_end_matches('/').to_owned(),
            key,
            session: None,
        })
    }

    /// Opens a stream, first starting a guest session if there is none.
    pub async fn open(&mut self, path: &str, after: Option<&str>) -> Result<Response, String> {
        let session = match &self.session {
            Some(session) => session.clone(),
            None => self.session.insert(self.start_session().await?).clone(),
        };
        let mut request = self
            .client
            .get(format!("{}{path}", self.url))
            .header(AUTHORIZATION, session)
            .header("X-Api-Token", self.key.clone())
            .header(ACCEPT, "text/event-stream")
            .header(CACHE_CONTROL, "no-cache")
            // The server compresses unless told not to, which would hold messages back.
            .header(ACCEPT_ENCODING, "identity");
        if let Some(id) = after.and_then(|id| HeaderValue::from_str(id).ok()) {
            request = request.header("Last-Event-ID", id);
        }
        let response = within(request.send()).await?;
        if response.status() == StatusCode::UNAUTHORIZED {
            self.session = None;
        }
        if response.status() != StatusCode::OK {
            return Err(format!(
                "{path} answered http {}",
                response.status().as_u16()
            ));
        }
        match response.headers().get(CONTENT_ENCODING) {
            Some(encoding) if encoding != "identity" => {
                Err(format!("{path} is compressed: {encoding:?}"))
            }
            _ => Ok(response),
        }
    }

    async fn start_session(&self) -> Result<HeaderValue, String> {
        #[derive(serde::Deserialize)]
        struct Session {
            token: String,
        }
        let response = within(
            self.client
                .post(format!("{}/auth/guest/start", self.url))
                .send(),
        )
        .await?;
        if !response.status().is_success() {
            return Err(format!(
                "the guest session answered http {}",
                response.status().as_u16()
            ));
        }
        let body = within(response.bytes()).await?;
        let session: Session =
            serde_json::from_slice(&body).map_err(|_| "the guest session answer holds no token")?;
        secret(&format!("Bearer {}", session.token))
    }
}

async fn within<T>(request: impl Future<Output = reqwest::Result<T>>) -> Result<T, String> {
    match tokio::time::timeout(ANSWER_TIMEOUT, request).await {
        Ok(answer) => answer.map_err(describe),
        Err(_) => Err(format!("no answer within {} s", ANSWER_TIMEOUT.as_secs())),
    }
}

/// The error with its causes; reqwest prints only the outermost.
pub fn describe(error: reqwest::Error) -> String {
    let mut text = error.to_string();
    let mut cause = std::error::Error::source(&error);
    while let Some(error) = cause {
        text = format!("{text}: {error}");
        cause = error.source();
    }
    text
}
