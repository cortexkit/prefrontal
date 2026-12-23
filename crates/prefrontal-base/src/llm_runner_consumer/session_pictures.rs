use std::path::Path;

use base64::{engine::general_purpose::STANDARD, Engine as _};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use subc_client_rs::ScopeSelector;

use super::{LlmRunnerConsumer, LlmRunnerConsumerError};

pub const ADOPT_OPEN: &str = "adopt_open";

impl LlmRunnerConsumer {
    pub async fn adopt_open_advertised(&self) -> bool {
        self.role_description(self.connection_epoch())
            .await
            .is_some_and(|description| crate::runner_head::declares_group(&description, ADOPT_OPEN))
    }
}

/// Calls for the same session and owner scope that will carry the first message.
/// The caller checks the runner's declaration and records progress before sending.
pub struct PictureSession<'a> {
    pub consumer: &'a LlmRunnerConsumer,
    pub root: &'a Path,
    pub session: &'a str,
    pub scope: &'a ScopeSelector,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct OpenedSession {
    pub applied_plan_digest: String,
    pub owner_bound: bool,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct BegunUpload {
    pub upload_id: String,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct AppendedUpload {
    pub received: u64,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct CommittedUpload {
    pub state: String,
    pub bytes: u64,
    pub sha256: String,
    pub mime: String,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct UploadStatus {
    pub state: String,
    pub received: u64,
}

impl PictureSession<'_> {
    /// Record a verified adoption so the first message does not try to open the
    /// chat or set its retention policy again.
    pub fn remember_opened(&self) {
        self.consumer
            .opened_sessions
            .lock()
            .expect("opened sessions poisoned")
            .remember((self.root.to_owned(), self.session.to_owned()));
    }

    async fn call<T: serde::de::DeserializeOwned>(
        &self,
        method: &str,
        params: Value,
    ) -> Result<T, LlmRunnerConsumerError> {
        self.consumer
            .call_typed_in(self.root, self.session, Some(self.scope), method, params)
            .await
    }

    pub async fn open(
        &self,
        send_id: &str,
        plan: &Value,
        retention_policy: Option<&Value>,
    ) -> Result<OpenedSession, LlmRunnerConsumerError> {
        let mut params = json!({"send_id":send_id,"plan":plan});
        if let Some(policy) = retention_policy {
            params["retention_policy"] = policy.clone();
        }
        self.call(crate::runner_head::OP_SESSION_ADOPT, params)
            .await
    }

    pub async fn begin(
        &self,
        mime: &str,
        bytes: u64,
        sha256: &str,
    ) -> Result<BegunUpload, LlmRunnerConsumerError> {
        self.call(
            "session.upload_begin",
            json!({"mime":mime,"bytes":bytes,"sha256":sha256}),
        )
        .await
    }

    pub async fn append(
        &self,
        upload_id: &str,
        offset: u64,
        bytes: &[u8],
    ) -> Result<AppendedUpload, LlmRunnerConsumerError> {
        self.call(
            "session.upload_append",
            json!({"upload_id":upload_id,"offset":offset,"data":STANDARD.encode(bytes)}),
        )
        .await
    }

    pub async fn commit(&self, upload_id: &str) -> Result<CommittedUpload, LlmRunnerConsumerError> {
        self.call("session.upload_commit", json!({"upload_id":upload_id}))
            .await
    }

    pub async fn status(&self, upload_id: &str) -> Result<UploadStatus, LlmRunnerConsumerError> {
        self.call("session.upload_status", json!({"upload_id":upload_id}))
            .await
    }

    pub async fn plan_view(&self) -> Result<Value, LlmRunnerConsumerError> {
        self.call("session.plan_view", json!({})).await
    }
}

pub fn upload_content(upload_id: &str) -> Value {
    json!({"type":"upload","upload_id":upload_id})
}

#[cfg(test)]
#[path = "session_pictures_tests.rs"]
mod tests;
