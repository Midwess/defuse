use crate::report::{Event, Report};
use async_trait::async_trait;
use bytes::BytesMut;
use defuse_elastic::io::*;
use futures_util::{StreamExt, TryStreamExt};
use hero::cancellation::{CancellationToken, FutureExtension};
use serde_json::json;
use std::time::Instant;

pub struct Http {
    pub client: reqwest::Client,
    pub report: Report,
    pub clients: usize,
    pub id: usize,
    pub scenario: usize,
}

impl Http {
    fn send_event(
        &self,
        name: &'static str,
        start: Instant,
        bytes: u64,
        status: &'static str,
        details: serde_json::Value,
    ) {
        let mut event = Event::new("s3-client", name, details);
        event.clients = self.clients;
        event.client = Some(self.id);
        event.scenario = self.scenario;
        event.elapsed = start.elapsed();
        event.bytes = bytes;
        event.status = status;
        self.report.record(event);
    }

    async fn send(
        &self,
        request: HttpRequest,
        token: &CancellationToken,
    ) -> IoResult<HttpResponse> {
        let start = Instant::now();
        let bytes = request.body.len() as u64;
        let upload = request.method == HttpMethod::Put;
        let name = if upload { "put-headers" } else { "get-headers" };
        let method = if upload {
            reqwest::Method::PUT
        } else {
            reqwest::Method::GET
        };
        let mut call = self.client.request(method, request.url).body(request.body);
        for (key, value) in request.headers {
            call = call.header(key, value);
        }
        let result = call.send().with_cancel(token).await;
        let response = match result {
            Ok(Ok(response)) => response,
            Ok(Err(error)) => {
                self.send_event(
                    name,
                    start,
                    bytes,
                    "failed",
                    json!({
                        "timeout": error.is_timeout(),
                        "connect": error.is_connect(),
                        "request": error.is_request(),
                        "body": error.is_body(),
                    }),
                );
                return Err(IoError::Failed("signed S3 request failed".into()));
            }
            Err(error) => {
                self.send_event(name, start, bytes, "cancelled", json!({}));
                return Err(error.into());
            }
        };
        let status = response.status();
        self.send_event(
            name,
            start,
            bytes,
            if status.is_success() { "ok" } else { "failed" },
            json!({"http_status":status.as_u16()}),
        );
        let headers = response
            .headers()
            .iter()
            .filter_map(|(k, v)| v.to_str().ok().map(|v| (k.to_string(), v.into())))
            .collect();
        let mut bytes_read = 0;
        let report = self.report.clone();
        let (clients, id, scenario) = (self.clients, self.id, self.scenario);
        let stream = response
            .bytes_stream()
            .map_err(|_| IoError::Failed("signed S3 body failed".into()));
        // A terminal stream item records transfer time after the final body chunk.
        let body = stream
            .map(Some)
            .chain(futures_util::stream::once(async { None }))
            .filter_map(move |item| {
                let item = match item {
                    Some(Ok(chunk)) => {
                        bytes_read += chunk.len() as u64;
                        Some(Ok(chunk))
                    }
                    terminal => {
                        let mut event = Event::new(
                            "s3-client",
                            if upload { "put-body" } else { "get-body" },
                            json!({"http_status":status.as_u16()}),
                        );
                        event.clients = clients;
                        event.client = Some(id);
                        event.scenario = scenario;
                        event.elapsed = start.elapsed();
                        event.bytes = bytes_read;
                        event.status = if terminal.is_none() && status.is_success() {
                            "ok"
                        } else {
                            "failed"
                        };
                        report.record(event);
                        terminal
                    }
                };
                std::future::ready(item)
            });
        Ok(HttpResponse {
            status: status.as_u16(),
            headers,
            body: Box::pin(body),
        })
    }
}

#[async_trait]
impl HttpIo for Http {
    async fn execute(
        &self,
        request: HttpRequest,
        token: &CancellationToken,
    ) -> IoResult<HttpResponse> {
        self.send(request, token).await
    }

    async fn execute_upload(
        &self,
        mut request: HttpRequest,
        length: u64,
        mut body: HttpUploadBody<'_>,
        token: &CancellationToken,
    ) -> IoResult<HttpResponse> {
        // Elastic currently authorizes bounded multipart parts. Keep the same write
        // path as the browser's buffered mode without creating a temporary file.
        let length = usize::try_from(length).map_err(|_| IoError::Capacity)?;
        if length > 8 * 1024 * 1024 {
            return Err(IoError::Capacity);
        }
        let start = Instant::now();
        let mut bytes = BytesMut::with_capacity(length);
        while let Some(chunk) = body.next().with_cancel(token).await? {
            let chunk = chunk?;
            if chunk.len() > length - bytes.len() {
                return Err(IoError::InvalidData("upload exceeded signed length"));
            }
            bytes.extend_from_slice(&chunk);
        }
        if bytes.len() != length {
            return Err(IoError::InvalidData("short upload body"));
        }
        self.send_event("prepare-upload", start, length as u64, "ok", json!({}));
        request.body = bytes.freeze();
        self.send(request, token).await
    }
}
