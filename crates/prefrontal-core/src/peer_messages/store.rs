//! The peer-message store TRAIT (pure; the SQLite impl lives in prefrontal-core-store).
//! Delivery belongs to the PEER/WAKE cursors; this surface serves inbox reads.

use super::types::{EnqueueMessageInput, ListInboxInput, ListInboxResult, PeerMessageRecord};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PeerMessageStoreError {
    /// The caller-provided message ID violates the format required for peer-message framing.
    InvalidMessageId,
    AcceptedBeforeExchange,
    /// A persistence or query operation failed.
    Storage(String),
}

impl std::fmt::Display for PeerMessageStoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidMessageId => write!(
                f,
                "peer-message store: invalid_message_id: id must match [A-Za-z0-9_-]{{1,64}}"
            ),
            Self::Storage(message) => write!(f, "peer-message store: {message}"),
            Self::AcceptedBeforeExchange => f.write_str("accepted_before_exchange"),
        }
    }
}

impl std::error::Error for PeerMessageStoreError {}

pub type PeerMessageStoreResult<T> = Result<T, PeerMessageStoreError>;

/// Storage contract for the peer inbox. Peers are
/// registry agents; this store keeps no roster of its own.
pub trait PeerMessageStore {
    fn enqueue_message(
        &self,
        input: &EnqueueMessageInput,
    ) -> PeerMessageStoreResult<PeerMessageRecord>;
    fn get_message(&self, id: &str) -> PeerMessageStoreResult<Option<PeerMessageRecord>>;

    /// Scoping fields are optional to admit the pre-scoped wire shape from plugins that
    /// have not restarted onto the consumer that sends them; None skips that predicate.
    fn mark_read(
        &self,
        id: &str,
        to_session_id: Option<&str>,
        to_directory: Option<&str>,
        read_at: i64,
    ) -> PeerMessageStoreResult<bool>;

    fn list_inbox(&self, input: &ListInboxInput) -> PeerMessageStoreResult<ListInboxResult>;
    fn count_inbox(&self, to_session_id: &str, to_directory: &str) -> PeerMessageStoreResult<i64>;
    fn get_inbox_message(
        &self,
        id: &str,
        to_session_id: &str,
        to_directory: &str,
    ) -> PeerMessageStoreResult<Option<PeerMessageRecord>>;
    fn discard_message(
        &self,
        id: &str,
        to_session_id: &str,
        to_directory: &str,
        discarded_at: i64,
    ) -> PeerMessageStoreResult<bool>;
}
