use std::collections::HashMap;

use reqwest::Url;
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

/// Each test fixture owns a listener, keeping parallel tests off both the real
/// OpenCode port and each other's status maps. Dropping it stops the listener.
pub struct OpenCodeServer {
    pub url: String,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for OpenCodeServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl OpenCodeServer {
    pub async fn start(response: impl Fn(&Url) -> (u16, Value) + Send + Sync + 'static) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                let mut stream = BufReader::new(stream);
                let mut request = String::new();
                if stream.read_line(&mut request).await.is_err() {
                    continue;
                }
                let mut words = request.split_whitespace();
                let method = words.next();
                let target = words.next().unwrap_or("/");
                let url = Url::parse(&format!("http://fixture{target}")).unwrap();
                loop {
                    let mut header = String::new();
                    match stream.read_line(&mut header).await {
                        Ok(0) | Err(_) => break,
                        Ok(_) if header == "\r\n" => break,
                        Ok(_) => {}
                    }
                }
                let (status, body) = if method == Some("GET") {
                    response(&url)
                } else {
                    (405, json!({"error":"method not allowed"}))
                };
                let body = body.to_string();
                let reason = match status {
                    200 => "OK",
                    404 => "Not Found",
                    405 => "Method Not Allowed",
                    _ => "Fixture Error",
                };
                let reply = format!(
                    "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.get_mut().write_all(reply.as_bytes()).await;
            }
        });
        Self { url, task }
    }
}

/// Translate the host bridge's `state: active/idle` status into OpenCode's native
/// sparse status map. An omitted idle entry proves nothing about session existence;
/// the separate session lookup must still succeed in the same directory.
pub fn activity_response(
    url: &Url,
    status: &Value,
    sessions: &HashMap<String, String>,
    exists: bool,
) -> (u16, Value) {
    let directory = url
        .query_pairs()
        .find(|(key, _)| key == "directory")
        .map(|(_, value)| value.into_owned());
    let in_directory = |dir: &String| directory.as_deref() == Some(dir.as_str());
    if url.path() == "/session/status" {
        let mut map = serde_json::Map::new();
        if exists {
            for (session, dir) in sessions {
                if !in_directory(dir) {
                    continue;
                }
                let native = match status.get("state").and_then(Value::as_str) {
                    Some("active") => Some(json!({"type":"busy"})),
                    Some("idle" | "interrupted" | "completed" | "errored") => None,
                    None if status.is_null() => None,
                    _ => Some(json!({"type":"unknown"})),
                };
                if let Some(native) = native {
                    map.insert(session.clone(), native);
                }
            }
        }
        return (200, Value::Object(map));
    }
    if let Some(session) = url.path().strip_prefix("/session/") {
        if exists && sessions.get(session).is_some_and(in_directory) {
            return (200, json!({"id":session,"directory":directory}));
        }
    }
    (404, json!({"error":"not found"}))
}

/// The fixture stores either CanonicalMessage arrays or a scripted transcript
/// page. `host.session_transcript` needs the message array, including when empty.
pub fn transcript_messages(transcript: &Value) -> Value {
    if transcript.is_null() {
        json!([])
    } else if let Some(messages) = transcript.get("messages") {
        messages.clone()
    } else {
        transcript.clone()
    }
}

pub fn transcript_page(transcript: &Value, exists: bool) -> Value {
    if transcript.is_null() || transcript.is_array() {
        let messages = transcript_messages(transcript);
        let mut page = json!({"messages":messages,"nextBeforeOrdinal":null});
        if !exists && messages.as_array().is_some_and(Vec::is_empty) {
            page["emptyReason"] = json!("session_not_found");
        }
        page
    } else {
        transcript.clone()
    }
}
