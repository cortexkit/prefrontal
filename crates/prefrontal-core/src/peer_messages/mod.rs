//! peer-messages: cross-session/cross-harness message store (second prefrontal-core
//! domain). The STORE (registry + message queue + atomic directory-claim) moves to
//! the module; the delivery SWEEPER (recipient status reads + wake) stays
//! plugin-side until the effect seam exists. Designed harness-agnostic so a
//! per-harness delivery adapter is a non-breaking extension later.

pub mod store;
pub mod types;

pub use store::{PeerMessageStore, PeerMessageStoreError, PeerMessageStoreResult};
pub use types::{
    EnqueueMessageInput, InboxScopeMismatch, ListInboxInput, PeerMessageRecord, PeerMessageUrgency,
    DEFAULT_HARNESS,
};
