//! OpenAI-compatible HTTP embedding calls for knowhow.

use std::{num::NonZeroUsize, sync::Arc};

use cortexkit_claustrum_client::CredentialResolver;
use futures_util::future::BoxFuture;
use reqwest::{header::HeaderValue, Client, StatusCode, Url};
use serde::Deserialize;
use serde_json::{json, Value};

use super::{
    pieces::shorter_prefix,
    provider::{OpenAiSettings, QUERY_INSTRUCTION},
};

#[derive(Debug, PartialEq, Eq)]
pub enum OpenAiError {
    /// Connection, credential, or server failure unrelated to the embedding input.
    Unavailable,
    /// The endpoint rejected the request without a recognized input length error.
    Refused,
    /// The provider returned an unusable success reply. Do not suppress pieces.
    InvalidReply,
    InputTooLong(InputTooLong),
}

#[derive(Debug, PartialEq, Eq)]
pub struct InputTooLong {
    /// Zero-based input index. Without one, isolate the refused piece before cutting.
    pub index: Option<usize>,
}

impl InputTooLong {
    /// Remote providers need not return the measured token count. Halve the
    /// submitted piece and leave retry and cache keys to the fill caller.
    pub fn shorter_text<'a>(&self, submitted: &'a str) -> Option<&'a str> {
        shorter_prefix(submitted, submitted.len() / 2)
    }
}

pub struct HttpReply {
    pub status: StatusCode,
    pub body: Vec<u8>,
}

/// The transport never passes through HTTP error details, URLs or headers.
#[derive(Debug)]
pub struct TransportUnavailable;

pub trait OpenAiTransport: Send + Sync {
    fn post<'a>(
        &'a self,
        url: &'a Url,
        authorization: HeaderValue,
        body: Value,
    ) -> BoxFuture<'a, Result<HttpReply, TransportUnavailable>>;
}

struct HttpTransport(Client);

impl OpenAiTransport for HttpTransport {
    fn post<'a>(
        &'a self,
        url: &'a Url,
        authorization: HeaderValue,
        body: Value,
    ) -> BoxFuture<'a, Result<HttpReply, TransportUnavailable>> {
        Box::pin(async move {
            let response = self
                .0
                .post(url.clone())
                .header(reqwest::header::AUTHORIZATION, authorization)
                .json(&body)
                .send()
                .await
                .map_err(|_| TransportUnavailable)?;
            let status = response.status();
            let body = if status.is_success() || input_refusal_status(status) {
                response
                    .bytes()
                    .await
                    .map_err(|_| TransportUnavailable)?
                    .to_vec()
            } else {
                Vec::new()
            };
            Ok(HttpReply { status, body })
        })
    }
}

#[derive(Clone)]
pub struct OpenAiClient {
    transport: Arc<dyn OpenAiTransport>,
}

#[derive(Debug)]
pub struct OpenAiEmbeddings {
    pub dimensions: NonZeroUsize,
    /// Vectors in request order, independently of the provider's reply order.
    pub vectors: Vec<Vec<f32>>,
}

impl OpenAiClient {
    pub fn new(transport: Arc<dyn OpenAiTransport>) -> Self {
        Self { transport }
    }

    pub fn from_http() -> Result<Self, OpenAiError> {
        // Skill text and the key go only to the configured URL, so no redirect is
        // followed. A proxy sees them only when that URL isn't encrypted. The fill
        // caller owns any retry.
        let client = crate::internet_http::client_builder()
            .map_err(|_| OpenAiError::Unavailable)?
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .build()
            .map_err(|_| OpenAiError::Unavailable)?;
        Ok(Self::new(Arc::new(HttpTransport(client))))
    }

    pub async fn embed_query(
        &self,
        settings: &OpenAiSettings,
        vault: &dyn CredentialResolver,
        query: &str,
    ) -> Result<OpenAiEmbeddings, OpenAiError> {
        let input = format!("{QUERY_INSTRUCTION}{query}");
        self.embed_batch(settings, vault, &[&input]).await
    }

    /// Send the prepared documents verbatim so their cache hashes remain valid.
    pub async fn embed_batch(
        &self,
        settings: &OpenAiSettings,
        vault: &dyn CredentialResolver,
        inputs: &[&str],
    ) -> Result<OpenAiEmbeddings, OpenAiError> {
        if inputs.is_empty() {
            return Err(OpenAiError::Unavailable);
        }
        let reply = self
            .post(
                settings,
                vault,
                json!({"model": settings.model, "input": inputs, "encoding_format": "float"}),
                inputs.len(),
            )
            .await?;
        decode_embeddings(&reply, inputs.len())
    }

    async fn post(
        &self,
        settings: &OpenAiSettings,
        vault: &dyn CredentialResolver,
        body: Value,
        input_count: usize,
    ) -> Result<Vec<u8>, OpenAiError> {
        let key = settings
            .read_key(vault)
            .await
            .ok_or(OpenAiError::Unavailable)?;
        if key.expose().is_empty() {
            return Err(OpenAiError::Unavailable);
        }
        let mut authorization = HeaderValue::from_bytes(&[b"Bearer ", key.expose()].concat())
            .map_err(|_| OpenAiError::Unavailable)?;
        authorization.set_sensitive(true);
        let reply = self
            .transport
            .post(&settings.endpoint, authorization, body)
            .await
            .map_err(|_| OpenAiError::Unavailable)?;
        if reply.status.is_success() {
            return Ok(reply.body);
        }
        if input_refusal_status(reply.status) {
            if let Some(refusal) = input_too_long(&reply.body, input_count) {
                return Err(OpenAiError::InputTooLong(refusal));
            }
        }
        Err(match reply.status {
            StatusCode::BAD_REQUEST
            | StatusCode::PAYLOAD_TOO_LARGE
            | StatusCode::UNPROCESSABLE_ENTITY
            | StatusCode::TOO_MANY_REQUESTS => OpenAiError::Refused,
            _ => OpenAiError::Unavailable,
        })
    }
}

fn input_refusal_status(status: StatusCode) -> bool {
    matches!(
        status,
        StatusCode::BAD_REQUEST | StatusCode::UNPROCESSABLE_ENTITY
    )
}

fn input_too_long(body: &[u8], input_count: usize) -> Option<InputTooLong> {
    let body: Value = serde_json::from_slice(body).ok()?;
    let error = body.get("error").unwrap_or(&body);
    let code = error.get("code").and_then(Value::as_str);
    let message = error.get("message").or_else(|| error.get("detail"));
    let length_code = matches!(
        code,
        Some("context_length_exceeded" | "input_too_long" | "sequence_too_long")
    );
    let length_message = message.and_then(Value::as_str).is_some_and(|message| {
        let message = message.to_ascii_lowercase();
        message.starts_with("this model's maximum context length is ")
            || message.starts_with("input is too long")
    });
    if !length_code && !length_message {
        return None;
    }
    let index = error
        .get("index")
        .and_then(Value::as_u64)
        .and_then(|index| usize::try_from(index).ok())
        .filter(|index| *index < input_count);
    Some(InputTooLong { index })
}

#[derive(Deserialize)]
struct EmbeddingRow {
    index: usize,
    embedding: Vec<f32>,
}

fn decode_embeddings(body: &[u8], count: usize) -> Result<OpenAiEmbeddings, OpenAiError> {
    #[derive(Deserialize)]
    struct Reply {
        data: Vec<EmbeddingRow>,
    }
    let reply: Reply = serde_json::from_slice(body).map_err(|_| OpenAiError::InvalidReply)?;
    let dimensions = reply
        .data
        .first()
        .and_then(|row| NonZeroUsize::new(row.embedding.len()))
        .ok_or(OpenAiError::InvalidReply)?;
    if !reply.data.iter().all(|row| {
        row.embedding.len() == dimensions.get()
            && row.embedding.iter().all(|value| value.is_finite())
    }) {
        return Err(OpenAiError::InvalidReply);
    }
    let vectors = in_request_order(
        count,
        reply.data.into_iter().map(|row| (row.index, row.embedding)),
    )?;
    Ok(OpenAiEmbeddings {
        dimensions,
        vectors,
    })
}

fn in_request_order<T>(
    count: usize,
    rows: impl ExactSizeIterator<Item = (usize, T)>,
) -> Result<Vec<T>, OpenAiError> {
    if rows.len() != count {
        return Err(OpenAiError::InvalidReply);
    }
    let mut ordered: Vec<_> = std::iter::repeat_with(|| None).take(count).collect();
    for (index, value) in rows {
        let slot = ordered.get_mut(index).ok_or(OpenAiError::InvalidReply)?;
        if slot.replace(value).is_some() {
            return Err(OpenAiError::InvalidReply);
        }
    }
    ordered
        .into_iter()
        .collect::<Option<_>>()
        .ok_or(OpenAiError::InvalidReply)
}

#[cfg(test)]
mod tests;
