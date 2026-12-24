//! The canonical host vocabulary types: the wire shapes the module consumes. The ADAPTER (plugin-side, per harness) maps its raw
//! transcript/event/status into these, and the module owns all semantics over them.
//!
//! Three models:
//!  - [`CanonicalEvent`] (model A): forwarded via `manager.ingest_event`. Drives CANDIDACY
//!    only (when to run the gate): NEVER the completion signals (events cannot carry
//!    per-message `is_compaction` or assembled-trimmed text).
//!  - [`CanonicalMessage`]/[`CanonicalPart`] (model C): the recovery transcript pull
//!    (`host.session_transcript`); the SOLE input the gate's `compute_signals` fold reads.
//!  - [`CanonicalTodos`] (model D): the dedicated todo read (`host.session_todos`); canonical
//!    messages do NOT carry todos.
//!
//! [`CanonicalStatus`] (model B) lives in `session_status.rs`.

use serde::{Deserialize, Serialize};

use super::session_status::CanonicalStatus;

/// A per-session order token, not a message identity. Ordinals must never be
/// compared as decimal strings. OpenCode's `Identifier.ascending("message")`
/// ids have a fixed-width, 12-hex-digit time/counter prefix followed by a random
/// suffix. The native-shaped id in `worker_liveness/degeneration.rs`
/// has the same width. Lexical order
/// is correct for those ids, but not for Broca or Pi ordinals.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MessageOrder {
    Ordinal(u64),
    OpenCodeId(String),
}

impl crate::held_memory::HeldBytes for MessageOrder {
    fn held_bytes(&self, meter: &mut crate::held_memory::Meter) -> usize {
        match self {
            Self::Ordinal(_) => 0,
            Self::OpenCodeId(id) => id.held_bytes(meter),
        }
    }
}

impl Serialize for MessageOrder {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        // Canonical seq is a legacy string field on the wire. A core upgrade
        // can precede a plugin bundle restart, so numeric in-memory ordering
        // must not change the type an older decoder receives. Transcript-page
        // ordinal fields belong to separate DTOs and remain JSON numbers.
        serializer.collect_str(self)
    }
}

impl MessageOrder {
    /// Decimal strings are the legacy stored representation of an ordinal.
    /// A decimal value outside u64 is corrupt, not an opaque OpenCode id.
    pub fn from_stored(value: &str) -> Result<Self, std::num::ParseIntError> {
        if !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_digit()) {
            value.parse().map(Self::Ordinal)
        } else {
            Ok(Self::OpenCodeId(value.to_string()))
        }
    }
}

impl From<String> for MessageOrder {
    fn from(value: String) -> Self {
        match value.parse::<u64>() {
            Ok(ordinal) => Self::Ordinal(ordinal),
            Err(_) => Self::OpenCodeId(value),
        }
    }
}

impl From<&str> for MessageOrder {
    fn from(value: &str) -> Self {
        value.to_string().into()
    }
}

impl<'de> Deserialize<'de> for MessageOrder {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum WireOrder {
            Ordinal(u64),
            LegacyString(String),
        }
        // Historical progress JSON stored both decimal ordinals and OpenCode ids
        // as strings. Read it at the edge without changing its stored schema.
        Ok(match WireOrder::deserialize(deserializer)? {
            WireOrder::Ordinal(value) => Self::Ordinal(value),
            WireOrder::LegacyString(value) => {
                Self::from_stored(&value).map_err(serde::de::Error::custom)?
            }
        })
    }
}

impl std::fmt::Display for MessageOrder {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Ordinal(value) => value.fmt(formatter),
            Self::OpenCodeId(value) => value.fmt(formatter),
        }
    }
}

impl PartialOrd for MessageOrder {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        match (self, other) {
            (Self::Ordinal(left), Self::Ordinal(right)) => Some(left.cmp(right)),
            (Self::OpenCodeId(left), Self::OpenCodeId(right)) => Some(left.cmp(right)),
            _ => None,
        }
    }
}

/// Compare progress watermarks from the same session. Incomparable substrate
/// tokens cannot establish progress: only the timestamp can do that.
pub fn message_recency_cmp(
    left: (i64, Option<&MessageOrder>),
    right: (i64, Option<&MessageOrder>),
) -> std::cmp::Ordering {
    left.0.cmp(&right.0).then_with(|| match (left.1, right.1) {
        (Some(left), Some(right)) => left.partial_cmp(right).unwrap_or(std::cmp::Ordering::Equal),
        (None, Some(_)) => std::cmp::Ordering::Less,
        (Some(_), None) => std::cmp::Ordering::Greater,
        (None, None) => std::cmp::Ordering::Equal,
    })
}

/// Shared ordering policy for a single snapshot. A mixed-substrate snapshot
/// ignores ALL tokens, not just mixed pairs: pairwise fallbacks would make a
/// three-message sort non-transitive. Input positions break remaining ties.
pub struct TranscriptOrder {
    mixed: bool,
}

impl TranscriptOrder {
    pub fn new(messages: &[CanonicalMessage]) -> Self {
        let has_ordinal = messages
            .iter()
            .any(|m| matches!(m.seq, Some(MessageOrder::Ordinal(_))));
        let has_id = messages
            .iter()
            .any(|m| matches!(m.seq, Some(MessageOrder::OpenCodeId(_))));
        Self {
            mixed: has_ordinal && has_id,
        }
    }

    /// Call once at the transcript read edge, rather than once per comparison.
    pub fn warning(&self) -> Option<&'static str> {
        self.mixed.then_some("transcript mixes MessageOrder::Ordinal and MessageOrder::OpenCodeId; using timestamps and input positions")
    }

    pub fn cmp(
        &self,
        left: (usize, &CanonicalMessage),
        right: (usize, &CanonicalMessage),
    ) -> std::cmp::Ordering {
        message_recency_cmp(
            (
                left.1.created_at,
                (!self.mixed).then_some(left.1.seq.as_ref()).flatten(),
            ),
            (
                right.1.created_at,
                (!self.mixed).then_some(right.1.seq.as_ref()).flatten(),
            ),
        )
        .then_with(|| left.0.cmp(&right.0))
    }

    pub fn oldest_first(messages: &[CanonicalMessage]) -> Vec<&CanonicalMessage> {
        let order = Self::new(messages);
        let mut sorted: Vec<_> = messages.iter().enumerate().collect();
        sorted.sort_by(|left, right| order.cmp(*left, *right));
        sorted.into_iter().map(|(_, message)| message).collect()
    }
}

/// A canonical event (model A). The adapter forwards these; the module updates only its
/// per-session CANDIDACY tracker from them. The `session_id` keys the tracker.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum CanonicalEvent {
    /// The session produced streaming activity (a part delta / message update). Bumps the
    /// activity clock and means the session is working (clears an idle deferral).
    SessionActivity {
        #[serde(rename = "sessionID")]
        session_id: String,
    },
    /// The session's execution status changed (the event-side status signal; the slow
    /// sweep is the poll-side one). `Idle` makes the session a completion candidate.
    SessionStatus {
        #[serde(rename = "sessionID")]
        session_id: String,
        status: CanonicalStatus,
    },
    /// A turn ended (terminal stop). Drives candidacy; `saw_turn_end` itself is computed
    /// by the fresh-read fold, NOT from this event.
    TurnEnded {
        #[serde(rename = "sessionID")]
        session_id: String,
        stop_reason: StopReason,
    },
    /// The session was compacted (work, not idle: the false-completion guard).
    SessionCompacted {
        #[serde(rename = "sessionID")]
        session_id: String,
    },
    /// An assistant/session error, with the pre-extracted `(name, message)` pair the
    /// module's `error_classifier` consumes (the adapter digs these out of the raw
    /// harness error envelope).
    SessionError {
        #[serde(rename = "sessionID")]
        session_id: String,
        name: String,
        message: String,
    },
    /// A todo set changed (drives candidacy re-evaluation; the answer is still a fresh read).
    TodoUpdated {
        #[serde(rename = "sessionID")]
        session_id: String,
    },
    /// A tool was invoked (the death-loop / circuit-breaker signal). Carries the tool
    /// name + input so the module folds the consecutive-identical-call window. Also counts
    /// as activity (a working session), so it clears the idle deferral like SessionActivity.
    ToolCall {
        #[serde(rename = "sessionID")]
        session_id: String,
        name: String,
        #[serde(default)]
        input: serde_json::Value,
        /// The canonical message id that contained this part. The manager fold currently dedupes only
        /// the last counted part, but the plugin-side forwarder uses this to avoid suppressing reused
        /// part ids across distinct messages before the event reaches this process.
        #[serde(rename = "messageID", default, skip_serializing_if = "Option::is_none")]
        message_id: Option<String>,
        /// The OC message-part id: the candidacy fold dedupes by this so the many streaming
        /// updates of ONE physical tool part count once. Absent (`None`) → counted every
        /// time (no id to dedup on).
        #[serde(rename = "partID", default, skip_serializing_if = "Option::is_none")]
        part_id: Option<String>,
    },
    /// The session was DELETED at the host (user/host removed it). A terminal lifecycle
    /// signal: the task bound to this session must be CANCELLED, not later mistaken for a
    /// crash. Drives a manager cancel cascade, not candidacy.
    SessionDeleted {
        #[serde(rename = "sessionID")]
        session_id: String,
    },
}

impl CanonicalEvent {
    /// The session this event is about (all variants carry one).
    pub fn session_id(&self) -> &str {
        match self {
            CanonicalEvent::SessionActivity { session_id }
            | CanonicalEvent::SessionStatus { session_id, .. }
            | CanonicalEvent::TurnEnded { session_id, .. }
            | CanonicalEvent::SessionCompacted { session_id }
            | CanonicalEvent::SessionError { session_id, .. }
            | CanonicalEvent::TodoUpdated { session_id }
            | CanonicalEvent::ToolCall { session_id, .. }
            | CanonicalEvent::SessionDeleted { session_id } => session_id,
        }
    }
}

/// Why a turn ended. Only `Stop` (the agent finished its turn) is a TERMINAL stop that
/// `saw_turn_end` counts; the others are non-terminal boundaries the adapter must NOT
/// emit as a `turn.ended`, but the enum carries them so a
/// future adapter can be explicit rather than dropping information.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StopReason {
    /// The agent ended its turn cleanly (TS `step-finish reason==='stop'`). Terminal.
    Stop,
    /// Truncated by the model's max output length. A partial text answer is incomplete and routes
    /// to the continuation/stall path so the worker can finish it. A reasoning-only truncation has
    /// no answer to continue and terminalizes separately as `model_output_truncated`. Neither case
    /// counts as a clean completed turn.
    Length,
    /// Aborted/cancelled. NOT a clean completion.
    Aborted,
}

impl StopReason {
    /// Whether this stop counts as a completed turn for `saw_turn_end`. ONLY a clean `Stop` (the
    /// agent finished its turn) counts: matching the StopReason doc above. `Length` is either an
    /// incomplete partial answer or a separately typed truncation failure, and `Aborted` is a
    /// cancellation, so neither is a terminal completion.
    pub fn is_terminal_stop(self) -> bool {
        matches!(self, StopReason::Stop)
    }
}

/// Whether a canonical tool-call part is still in flight or has already closed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolCallState {
    Pending,
    Running,
    Completed,
    Error,
}

impl ToolCallState {
    pub fn is_finished(self) -> bool {
        matches!(self, ToolCallState::Completed | ToolCallState::Error)
    }
}

/// A canonical message (model C). The adapter maps its native message shape into this.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CanonicalMessage {
    /// "user" | "assistant" | "tool".
    pub role: String,
    /// Whether the runner marked this message as a notice rather than a person's words.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub notice: bool,
    pub parts: Vec<CanonicalPart>,
    /// Epoch-ms the message was created (for the post-start scoping vs the module clock).
    #[serde(rename = "createdAt")]
    pub created_at: i64,
    /// Epoch-ms when the harness marked the message completed. Present only for messages whose
    /// turn finished at the message layer; absent for in-flight or harnesses without this signal.
    #[serde(
        rename = "completedAt",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub completed_at: Option<i64>,
    /// Per-session order, parsed by the adapter. Broca and Pi supply numeric ordinals;
    /// OpenCode supplies fixed-width monotonic message ids. `None` means no order
    /// token is available, so readers fall back to creation time and vector order.
    /// Serialized tokens retain the legacy JSON string type for rolling upgrades.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seq: Option<MessageOrder>,
    /// Stable runner identity, independent of the ordinal assigned by a history read.
    #[serde(rename = "messageId", default, skip_serializing_if = "Option::is_none")]
    pub message_id: Option<String>,
    /// True for a background-compaction message (excluded from ALL signals).
    #[serde(rename = "isCompaction", default)]
    pub is_compaction: bool,
    /// A message-level error (OpenCode carries it on `message.info.error`), pre-extracted
    /// by the adapter into `(name, message)`. Used to derive the LATEST assistant error from
    /// a transcript read, so an error that arrived without a live event (or after a restart)
    /// is still seen. `None` for a normal message.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<CanonicalMessageError>,
}
crate::held_bytes!(serialized: CanonicalMessage);

impl CanonicalMessage {
    pub fn identity(&self) -> Option<String> {
        self.message_id
            .clone()
            .or_else(|| self.seq.as_ref().map(ToString::to_string))
    }

    /// Legacy checkpoints contain the sequence token rather than a runner message id.
    pub fn matches_checkpoint(&self, checkpoint: &str) -> bool {
        self.message_id.as_deref() == Some(checkpoint)
            || self
                .seq
                .as_ref()
                .is_some_and(|seq| seq.to_string() == checkpoint)
    }
}

/// A pre-extracted message-level error.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct CanonicalMessageError {
    pub name: String,
    pub message: String,
}

/// A canonical message part (model C). The kinds the signal fold inspects.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum CanonicalPart {
    /// Assistant/user text.
    Text { text: String },
    /// Assistant chain-of-thought (counts as valid output).
    Reasoning { text: String },
    /// An assistant tool invocation.
    ToolCall {
        name: String,
        #[serde(default)]
        input: serde_json::Value,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        state: Option<ToolCallState>,
        /// A runner's read mark, independent of the native tool state. Only `Some(true)`
        /// is evidence of an in-flight call; `Some(false)` does not prove it has finished.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        in_flight: Option<bool>,
        /// The harness's own id for this call (OpenCode `callID`, Pi and Broca
        /// `toolCallId`). It names one physical call across repeated transcript reads, so a
        /// watcher can tell "the same call is still running" from "a new call started".
        #[serde(default, skip_serializing_if = "Option::is_none")]
        call_id: Option<String>,
        /// Epoch-ms the call began executing, when the harness records it (OpenCode
        /// `state.time.start`; Pi and Broca: when the assistant step that issued it ended).
        /// Absent when unknown; readers must not substitute the message creation time,
        /// which can precede the call by a whole reasoning stream.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        started_at: Option<i64>,
    },
    /// A tool result (counts as valid output when non-empty).
    ToolResult {
        /// Identity of the invocation answered by this result. Absent in older
        /// adapters, which require positional matching instead.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        call_id: Option<String>,
        #[serde(default)]
        content: serde_json::Value,
        #[serde(default)]
        is_error: bool,
    },
    /// A turn-end marker inside the transcript (the model-C analog of the `turn.ended`
    /// event; the fold reads `saw_turn_end` from this).
    TurnEnd { stop_reason: StopReason },
}

/// Canonical todo state (model D). `None` (the read returned absent) ⇒ the harness has no
/// todo concept ⇒ not blocking. `Some(items)` ⇒ evaluate; an item whose `status` is not a
/// completed state means incomplete.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CanonicalTodos {
    pub items: Vec<CanonicalTodoItem>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CanonicalTodoItem {
    /// "pending" | "in_progress" | "completed" | "cancelled".
    pub status: String,
}

impl CanonicalTodos {
    /// Whether at least one todo is not in a terminal (completed/cancelled) state.
    pub fn has_incomplete(&self) -> bool {
        self.items
            .iter()
            .any(|i| i.status != "completed" && i.status != "cancelled")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::manager::session_status::TerminalKind;

    #[test]
    fn order_tokens_preserve_native_order_without_comparing_variants() {
        assert!(MessageOrder::Ordinal(9) < MessageOrder::Ordinal(10));
        assert!(MessageOrder::Ordinal(99) < MessageOrder::Ordinal(100));
        let old = MessageOrder::OpenCodeId("msg_Example0000000000000000101".into());
        let new = MessageOrder::OpenCodeId("msg_Example0000000000000000102".into());
        assert!(old < new);
        assert_eq!(MessageOrder::Ordinal(1).partial_cmp(&old), None);
        assert_eq!(
            serde_json::from_str::<MessageOrder>("\"0000000100\"").unwrap(),
            MessageOrder::Ordinal(100)
        );
        assert_eq!(
            serde_json::to_string(&MessageOrder::Ordinal(100)).unwrap(),
            "\"100\""
        );
        assert!(serde_json::from_str::<MessageOrder>("\"18446744073709551616\"").is_err());
        assert!(serde_json::from_str::<MessageOrder>("-1").is_err());
    }

    #[test]
    fn canonical_seq_outbound_bytes_remain_legacy_strings() {
        assert_eq!(
            serde_json::to_vec(&MessageOrder::Ordinal(100)).unwrap(),
            br#""100""#
        );
        assert_eq!(
            serde_json::to_vec(&MessageOrder::Ordinal(u64::MAX)).unwrap(),
            br#""18446744073709551615""#,
        );
        let mut message = CanonicalMessage {
            notice: false,
            message_id: None,
            role: "assistant".into(),
            parts: vec![],
            created_at: 1_000,
            completed_at: None,
            seq: Some(MessageOrder::Ordinal(100)),
            is_compaction: false,
            error: None,
        };
        let bytes = serde_json::to_vec(&message).unwrap();
        assert_eq!(
            bytes,
            br#"{"role":"assistant","parts":[],"createdAt":1000,"seq":"100","isCompaction":false}"#
        );

        // Pin acceptance by the former Option<String> field without changing
        // that decoder to accept numeric tokens.
        #[derive(Deserialize)]
        struct LegacyMessage {
            seq: Option<String>,
        }
        let legacy: LegacyMessage = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(legacy.seq.as_deref(), Some("100"));
        for input in [
            br#"{"role":"assistant","parts":[],"createdAt":1000,"seq":100,"isCompaction":false}"#.as_slice(),
            br#"{"role":"assistant","parts":[],"createdAt":1000,"seq":"0000000100","isCompaction":false}"#.as_slice(),
        ] {
            assert_eq!(serde_json::from_slice::<CanonicalMessage>(input).unwrap(), message);
        }
        assert!(serde_json::from_slice::<LegacyMessage>(br#"{"seq":100}"#).is_err());

        message.seq = Some(MessageOrder::OpenCodeId(
            "msg_Example0000000000000000101".into(),
        ));
        assert_eq!(serde_json::to_vec(&message).unwrap(), br#"{"role":"assistant","parts":[],"createdAt":1000,"seq":"msg_Example0000000000000000101","isCompaction":false}"#);
    }

    #[test]
    fn mixed_transcript_orders_by_timestamp_then_input_position_without_panicking() {
        let message = |created_at, seq| CanonicalMessage {
            notice: false,
            message_id: None,
            role: "assistant".into(),
            parts: vec![],
            created_at,
            completed_at: None,
            seq: Some(seq),
            is_compaction: false,
            error: None,
        };
        let messages = [
            message(2_000, MessageOrder::Ordinal(1)),
            message(
                1_000,
                MessageOrder::OpenCodeId("msg_Example0000000000000000101".into()),
            ),
            message(2_000, MessageOrder::Ordinal(0)),
        ];
        let order = TranscriptOrder::new(&messages);
        assert!(order
            .warning()
            .unwrap()
            .contains("Ordinal and MessageOrder::OpenCodeId"));
        let sorted = TranscriptOrder::oldest_first(&messages);
        assert!(std::ptr::eq(sorted[0], &messages[1]));
        assert!(std::ptr::eq(sorted[1], &messages[0]));
        assert!(std::ptr::eq(sorted[2], &messages[2]));
        assert!(order.cmp((0, &messages[0]), (1, &messages[1])).is_gt());
    }

    #[test]
    fn event_session_id_is_uniform_across_variants() {
        let ev = CanonicalEvent::SessionStatus {
            session_id: "ses_1".into(),
            status: CanonicalStatus::Idle,
        };
        assert_eq!(ev.session_id(), "ses_1");
        let ev2 = CanonicalEvent::TurnEnded {
            session_id: "ses_2".into(),
            stop_reason: StopReason::Stop,
        };
        assert_eq!(ev2.session_id(), "ses_2");
    }

    #[test]
    fn stop_reason_terminal_classification() {
        // ONLY a clean Stop is a terminal completion. Length (max-output truncation, mid-answer)
        // and Aborted (cancellation) are NOT: a length-truncated turn must continue, not complete
        // on a partial answer.
        assert!(StopReason::Stop.is_terminal_stop());
        assert!(!StopReason::Length.is_terminal_stop());
        assert!(!StopReason::Aborted.is_terminal_stop());
    }

    #[test]
    fn todos_incomplete_detection() {
        let none_left = CanonicalTodos {
            items: vec![
                CanonicalTodoItem {
                    status: "completed".into(),
                },
                CanonicalTodoItem {
                    status: "cancelled".into(),
                },
            ],
        };
        assert!(!none_left.has_incomplete());
        let some_left = CanonicalTodos {
            items: vec![
                CanonicalTodoItem {
                    status: "completed".into(),
                },
                CanonicalTodoItem {
                    status: "in_progress".into(),
                },
            ],
        };
        assert!(some_left.has_incomplete());
        assert!(!CanonicalTodos { items: vec![] }.has_incomplete());
    }

    #[test]
    fn event_wire_shape_round_trips() {
        let ev = CanonicalEvent::SessionError {
            session_id: "ses_x".into(),
            name: "ProviderConnectionError".into(),
            message: "ECONNRESET".into(),
        };
        let json = serde_json::to_string(&ev).unwrap();
        assert_eq!(serde_json::from_str::<CanonicalEvent>(&json).unwrap(), ev);
        // status event carries the nested canonical status tag.
        let st = CanonicalEvent::SessionStatus {
            session_id: "s".into(),
            status: CanonicalStatus::Terminal {
                kind: TerminalKind::Crashed,
            },
        };
        let j = serde_json::to_string(&st).unwrap();
        assert!(j.contains(r#""type":"session_status""#) && j.contains(r#""state":"terminal""#));
        assert_eq!(serde_json::from_str::<CanonicalEvent>(&j).unwrap(), st);
    }

    #[test]
    fn message_part_wire_shape_round_trips() {
        let msg = CanonicalMessage {
            notice: false,
            message_id: None,
            role: "assistant".into(),
            parts: vec![
                CanonicalPart::Text {
                    text: "hello".into(),
                },
                CanonicalPart::TurnEnd {
                    stop_reason: StopReason::Stop,
                },
            ],
            created_at: 1234,
            completed_at: None,
            is_compaction: false,
            error: None,
            seq: None,
        };
        let json = serde_json::to_string(&msg).unwrap();
        assert_eq!(
            serde_json::from_str::<CanonicalMessage>(&json).unwrap(),
            msg
        );
    }
}
