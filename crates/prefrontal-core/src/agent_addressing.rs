//! Shared addressing vocabulary used below the caller-facing tool decoder.
//!
//! Callers choose an agent identity or an explicit external residence.  Lower
//! layers receive only these decoded values, so a stale bare session cannot be
//! mistaken for an external identity.

use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const DEFAULT_EXTERNAL_HARNESS: &str = "opencode";
pub const KNOWN_EXTERNAL_HARNESSES: [&str; 2] = ["opencode", "broca"];

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ExternalTarget {
    #[serde(rename = "session_id", alias = "sessionId")]
    pub session_id: String,
    #[serde(default)]
    pub harness: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExternalResidence {
    pub harness: String,
    pub session_id: String,
}

impl ExternalTarget {
    pub fn into_residence(self) -> Result<ExternalResidence, RefusalCode> {
        if self.session_id.trim().is_empty() {
            return Err(RefusalCode::ExternalRequired);
        }
        let harness = self
            .harness
            .unwrap_or_else(|| DEFAULT_EXTERNAL_HARNESS.to_string());
        if harness.trim().is_empty() {
            return Err(RefusalCode::ExternalRequired);
        }
        if !KNOWN_EXTERNAL_HARNESSES.contains(&harness.as_str()) {
            return Err(RefusalCode::ExternalHarnessUnsupported {
                message: format!(
                    "external harness '{harness}' is unsupported; legal harnesses: {}",
                    KNOWN_EXTERNAL_HARNESSES.join(", ")
                ),
            });
        }
        Ok(ExternalResidence {
            harness,
            session_id: self.session_id,
        })
    }
}

/// Decode only the one uniform external object.  A string, an old boolean flag,
/// or a partially shaped object remains a refusal instead of becoming a route.
pub fn decode_external_target(value: &Value) -> Result<ExternalResidence, RefusalCode> {
    serde_json::from_value::<ExternalTarget>(value.clone())
        .map_err(|_| RefusalCode::ExternalRequired)?
        .into_residence()
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "code", rename_all = "snake_case")]
pub enum RefusalCode {
    /// The optional message names the address that matched no live registry
    /// agent and how to find the right one. It is omitted from the wire when
    /// absent, so the bare refusal keeps its `{"code":"name_unknown"}` shape.
    NameUnknown {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        message: Option<String>,
    },
    /// The name matched several live registry agents; `candidates` lists them
    /// as `workspace/name`, each an address that resolves unambiguously.
    NameAmbiguous {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        message: Option<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        candidates: Vec<String>,
    },
    AgentUnknown,
    /// The optional message names what was not found (a reply pmid, say).
    /// It is omitted from the wire when absent, so the bare refusal keeps its
    /// original `{"code":"unknown_recipient"}` shape.
    UnknownRecipient {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        message: Option<String>,
    },
    /// `reply_to_pmid` named a message the caller itself sent. Replying to it
    /// would address the caller, so the refusal says who the message went to
    /// and how to write to them directly.
    ReplyToOwnMessage {
        message: String,
    },
    OneWayNotice {
        message: String,
    },
    ExternalRequired,
    ExternalHarnessUnsupported {
        message: String,
    },
    /// An external (non-registry) session that no live source knows: no agent
    /// resides in it and neither the host session registry nor the primary
    /// session registry has a directory for it. Nothing could ever claim a
    /// message filed for it, so the send is refused instead of queued.
    ExternalSessionUnknown {
        message: String,
    },
    /// A conflicting reply address names the stored sender and the other field.
    /// Ordinary address conflicts omit the message to keep their existing wire shape.
    IdentityConflict {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        message: Option<String>,
    },
    RemoteInviteRequiresSharedRoom {
        message: String,
    },
    RemoteInviteUnavailable {
        message: String,
    },
    DeliveryError {
        delivery_code: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum DeliveryOutcome {
    Delivered { pmid: String },
    Queued { pmid: String },
    Refused { refusal: RefusalCode },
}

/// Outcome for an addressed stage grant. The regular room mutation fields stay
/// alongside this value so existing clients can still render the new lease.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum GrantStageAddressOutcome {
    Granted,
    Refused { refusal: RefusalCode },
}

/// The delivery wrapper is deliberately total: every internal error reaches a
/// caller as a typed refusal rather than escaping a delivery surface.
pub fn delivery_error(code: impl Into<String>) -> DeliveryOutcome {
    DeliveryOutcome::Refused {
        refusal: RefusalCode::DeliveryError {
            delivery_code: code.into(),
        },
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "seated", rename_all = "snake_case")]
pub enum SeatingOutcome {
    Seated,
    AlreadyMember,
    Refused { refusal: RefusalCode },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "notice", rename_all = "snake_case")]
pub enum InviteNoticeOutcome {
    Delivered,
    Queued,
    Refused { refusal: RefusalCode },
    Skipped,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InviteeOutcome {
    #[serde(rename = "ref")]
    pub reference: String,
    pub seated: SeatingOutcome,
    pub notice: InviteNoticeOutcome,
}

impl InviteeOutcome {
    pub fn refused(reference: impl Into<String>, refusal: RefusalCode) -> Self {
        Self {
            reference: reference.into(),
            seated: SeatingOutcome::Refused { refusal },
            notice: InviteNoticeOutcome::Skipped,
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn external_object_defaults_harness_and_rejects_bare_session_strings() {
        assert_eq!(
            decode_external_target(&json!({ "session_id": "external-session" })).unwrap(),
            ExternalResidence {
                harness: "opencode".to_string(),
                session_id: "external-session".to_string(),
            }
        );
        assert_eq!(
            decode_external_target(&json!("external-session")).unwrap_err(),
            RefusalCode::ExternalRequired
        );
    }

    /// Callers built before the optional message decode the bare refusal; it
    /// must keep its exact wire shape and still decode back.
    #[test]
    fn unknown_recipient_without_message_keeps_its_bare_wire_shape() {
        let bare = RefusalCode::UnknownRecipient { message: None };
        assert_eq!(
            serde_json::to_value(&bare).unwrap(),
            json!({ "code": "unknown_recipient" })
        );
        assert_eq!(
            serde_json::from_value::<RefusalCode>(json!({ "code": "unknown_recipient" })).unwrap(),
            bare
        );
    }

    #[test]
    fn mutation_proof_external_harness_refusal_lists_closed_vocabulary() {
        for harness in ["Broca", "broca-runner", "broca "] {
            let refusal = decode_external_target(&json!({
                "session_id": "external-session",
                "harness": harness,
            }))
            .expect_err("non-canonical external harnesses must be refused");
            let refusal = serde_json::to_string(&refusal).unwrap();
            assert!(
                refusal.contains("opencode"),
                "refusal omitted opencode: {refusal}"
            );
            assert!(
                refusal.contains("broca"),
                "refusal omitted broca: {refusal}"
            );
        }
        for harness in ["opencode", "broca"] {
            assert_eq!(
                decode_external_target(&json!({
                    "session_id": "external-session",
                    "harness": harness,
                }))
                .unwrap()
                .harness,
                harness
            );
        }
    }

    /// The name refusals gained optional detail; the bare wire shapes older
    /// callers send and decode must still round-trip unchanged.
    #[test]
    fn name_refusals_without_detail_keep_their_bare_wire_shape() {
        for (refusal, wire) in [
            (
                RefusalCode::NameUnknown { message: None },
                json!({ "code": "name_unknown" }),
            ),
            (
                RefusalCode::NameAmbiguous {
                    message: None,
                    candidates: Vec::new(),
                },
                json!({ "code": "name_ambiguous" }),
            ),
        ] {
            assert_eq!(serde_json::to_value(&refusal).unwrap(), wire);
            assert_eq!(
                serde_json::from_value::<RefusalCode>(wire).unwrap(),
                refusal
            );
        }
    }

    #[test]
    fn delivery_error_wrapper_is_the_total_default_arm() {
        assert_eq!(
            delivery_error("idempotency_conflict"),
            DeliveryOutcome::Refused {
                refusal: RefusalCode::DeliveryError {
                    delivery_code: "idempotency_conflict".to_string(),
                },
            }
        );
    }

    #[test]
    fn refused_seating_suppresses_notice_delivery() {
        let outcome =
            InviteeOutcome::refused("unknown", RefusalCode::NameUnknown { message: None });
        assert!(matches!(outcome.seated, SeatingOutcome::Refused { .. }));
        assert_eq!(outcome.notice, InviteNoticeOutcome::Skipped);
    }
}
