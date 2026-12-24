//! Read OpenCode activity without depending on a plugin's ambiguous null status.

use reqwest::{Client, Url};
use serde_json::Value;

use super::activity::HeadActivityReading;

/// A sparse map establishes idle only after a same-directory session lookup
/// confirms the session exists. Failed, unsupported and malformed reads grant
/// no idle permission. The caller bounds the entire probe with a timeout.
pub async fn read_opencode_activity(
    server: &str,
    session: &str,
    directory: &str,
) -> Result<HeadActivityReading, String> {
    if directory.is_empty() {
        return Err("OpenCode session directory is unknown".into());
    }
    let mut base = Url::parse(server).map_err(|error| error.to_string())?;
    // Registry residences may retain a server's bind address. Connect to its
    // loopback endpoint rather than sending traffic to an unspecified address.
    let loopback = match base.host_str() {
        Some("0.0.0.0") => Some("127.0.0.1"),
        Some("[::]" | "::") => Some("[::1]"),
        _ => None,
    };
    if let Some(loopback) = loopback {
        base.set_host(Some(loopback))
            .map_err(|error| error.to_string())?;
    }
    if !base.path().ends_with('/') {
        base.set_path(&format!("{}/", base.path()));
    }
    let mut status_url = base
        .join("session/status")
        .map_err(|error| error.to_string())?;
    status_url
        .query_pairs_mut()
        .append_pair("directory", directory);
    let client = Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .map_err(|error| error.to_string())?;
    let status: Value = client
        .get(status_url)
        .send()
        .await
        .and_then(|response| response.error_for_status())
        .map_err(|error| error.to_string())?
        .json()
        .await
        .map_err(|error| error.to_string())?;
    let Some(map) = status.as_object() else {
        return Ok(HeadActivityReading::Unknown);
    };
    if let Some(status) = map.get(session) {
        return Ok(match status.get("type").and_then(Value::as_str) {
            Some("busy" | "retry" | "running") => HeadActivityReading::Busy,
            Some("idle" | "interrupted") => HeadActivityReading::Idle,
            _ => HeadActivityReading::Unknown,
        });
    }
    let mut session_url = base.join("session/").map_err(|error| error.to_string())?;
    session_url
        .path_segments_mut()
        .map_err(|_| "OpenCode server cannot be a base URL")?
        .pop_if_empty()
        .push(session);
    session_url
        .query_pairs_mut()
        .append_pair("directory", directory);
    let Ok(response) = client.get(session_url).send().await else {
        return Ok(HeadActivityReading::Unknown);
    };
    if !response.status().is_success() {
        return Ok(HeadActivityReading::Unknown);
    }
    // A successful status map with an unconfirmed session is still unknown;
    // it must not use transcript fallback as if the status request had failed.
    let Ok(info) = response.json::<Value>().await else {
        return Ok(HeadActivityReading::Unknown);
    };
    Ok(if info.get("id").and_then(Value::as_str) == Some(session) {
        HeadActivityReading::Idle
    } else {
        HeadActivityReading::Unknown
    })
}
