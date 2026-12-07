use reqwest::{Client, Response, StatusCode, Url, header};

use super::{CONNECT_TIMEOUT, USER_AGENT};
use crate::error::HttpError;

const MAX_REDIRECTS: usize = 10;

pub(super) struct RequestOptions {
    client: Client,
    headers: header::HeaderMap,
    allow_request: Box<dyn Fn() -> bool + Send + Sync>,
}

impl RequestOptions {
    pub(super) fn new(
        headers: &[(String, String)],
        allow_request: impl Fn() -> bool + Send + Sync + 'static,
    ) -> Result<Self, HttpError> {
        let mut parsed = header::HeaderMap::new();
        for (name, value) in headers {
            let name = header::HeaderName::from_bytes(name.as_bytes())
                .map_err(|_| HttpError::Transport("Invalid HTTP header name".into()))?;
            if matches!(
                name.as_str(),
                "host" | "range" | "if-range" | "accept-encoding" | "connection"
                    | "content-length" | "transfer-encoding" | "proxy-authorization"
                    | "proxy-connection" | "upgrade" | "keep-alive" | "te" | "trailer"
            ) {
                return Err(HttpError::Transport("Reserved HTTP header".into()));
            }
            let mut value = header::HeaderValue::from_str(value)
                .map_err(|_| HttpError::Transport("Invalid HTTP header value".into()))?;
            value.set_sensitive(true);
            parsed.append(name, value);
        }
        let client = Client::builder()
            .connect_timeout(CONNECT_TIMEOUT)
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(safe_transport)?;
        Ok(Self { client, headers: parsed, allow_request: Box::new(allow_request) })
    }

    pub(super) async fn get_range(
        &self,
        url: &str,
        offset: u64,
    ) -> Result<Response, HttpError> {
        let mut url = Url::parse(url)
            .map_err(|_| HttpError::Transport("Invalid HTTP audio URL".into()))?;
        let mut forward_headers = true;
        let range = format!("bytes={offset}-");
        for hop in 0..=MAX_REDIRECTS {
            if !(self.allow_request)() {
                return Err(HttpError::Status(410));
            }
            if !matches!(url.scheme(), "http" | "https") {
                return Err(HttpError::Transport("Invalid HTTP audio URL scheme".into()));
            }
            let mut request = self.client.get(url.clone())
                .header(header::RANGE, range.as_str())
                .header(header::ACCEPT_ENCODING, "identity");
            if !forward_headers || !self.headers.contains_key(header::USER_AGENT) {
                request = request.header(header::USER_AGENT, USER_AGENT);
            }
            if forward_headers {
                request = request.headers(self.headers.clone());
            }
            let response = request.send().await.map_err(safe_transport)?;
            if !matches!(response.status(), StatusCode::MOVED_PERMANENTLY | StatusCode::FOUND
                | StatusCode::SEE_OTHER | StatusCode::TEMPORARY_REDIRECT | StatusCode::PERMANENT_REDIRECT)
            {
                return Ok(response);
            }
            if hop == MAX_REDIRECTS {
                break;
            }
            let location = response.headers().get(header::LOCATION).and_then(|value| value.to_str().ok())
                .ok_or_else(|| HttpError::Transport("Invalid HTTP redirect location".into()))?;
            let target = url.join(location)
                .map_err(|_| HttpError::Transport("Invalid HTTP redirect URL".into()))?;
            forward_headers &= url.origin() == target.origin();
            url = target;
        }
        Err(HttpError::Transport("Too many HTTP redirects".into()))
    }
}

fn safe_transport(error: reqwest::Error) -> HttpError {
    let message = if error.is_timeout() {
        "HTTP request timeout"
    } else if error.is_connect() {
        "HTTP connection failed"
    } else {
        "HTTP request failed"
    };
    HttpError::Transport(message.into())
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{Arc, atomic::{AtomicUsize, Ordering}},
        time::Duration,
    };

    use tokio::{io::{AsyncReadExt, AsyncWriteExt}, net::TcpListener};

    use super::*;

    async fn serve(listener: &TcpListener, response: impl AsRef<[u8]>) -> String {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            assert!(request.len() < 8192);
            request.push(socket.read_u8().await.unwrap());
        }
        socket.write_all(response.as_ref()).await.unwrap();
        String::from_utf8(request).unwrap().to_ascii_lowercase()
    }

    #[tokio::test]
    async fn range_requests_keep_custom_headers_only_on_the_original_origin() {
        let first = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let second = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let first_address = first.local_addr().unwrap();
        let second_address = second.local_addr().unwrap();
        let redirect = "HTTP/1.1 302 Found\r\nLocation: /same\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
        let upstream = tokio::spawn(async move {
            let initial = serve(&first, redirect).await;
            let same = serve(&first, format!("HTTP/1.1 307 Temporary Redirect\r\nLocation: http://{second_address}/audio\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")).await;
            let other = serve(&second, "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 42-42/43\r\nContent-Length: 1\r\nConnection: close\r\n\r\nx").await;
            (initial, same, other)
        });
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_for_guard = calls.clone();
        let requests = RequestOptions::new(&[("X-Token".into(), "fixture".into())], move || {
            calls_for_guard.fetch_add(1, Ordering::Relaxed);
            true
        }).unwrap();
        let url = format!("http://{first_address}/audio");
        let response = tokio::time::timeout(Duration::from_secs(5), requests.get_range(&url, 42)).await.unwrap().unwrap();
        assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT);
        let (initial, same, other) = upstream.await.unwrap();
        for request in [&initial, &same, &other] {
            assert!(request.contains("\r\nrange: bytes=42-\r\n"));
        }
        for request in [initial, same] {
            assert!(request.contains("\r\nx-token: fixture\r\n"));
        }
        assert!(!other.contains("x-token:"));
        assert_eq!(calls.load(Ordering::Relaxed), 3);
    }

    #[tokio::test]
    async fn guard_rejects_a_request_before_connecting() {
        let requests = RequestOptions::new(&[], || false).unwrap();
        assert!(matches!(requests.get_range("http://127.0.0.1:1/", 0).await, Err(HttpError::Status(410))));
        assert!(RequestOptions::new(&[("Range".into(), "bytes=0-2".into())], || true).is_err());
    }
}
