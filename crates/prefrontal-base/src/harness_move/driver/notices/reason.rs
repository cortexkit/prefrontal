use super::*;
use crate::harness_move::ports::{NOT_ENOUGH_SPACE, SEALED_HISTORY_UNAVAILABLE};

pub(super) fn given_up_reason(stopped: &SwitchStopped) -> ChangeStop {
    use SwitchStopCode::*;

    let detail = stopped.detail.as_ref();
    let reason = detail.and_then(|d| d["reason"].as_str());
    let module = detail
        .and_then(|d| d["module"].as_str())
        .filter(|id| !id.is_empty());
    let part = |module: &str, how| ChangeStop::PartFailed {
        module: Thing::new(module, super::super::owner::module_title(module)),
        how,
    };
    let why = match stopped.code {
        WrapUpFailed => match reason {
            Some("session_unknown") => ChangeWhy::UnknownChat,
            Some("session_moving") => ChangeWhy::MemoryMoving,
            Some("session_moved") => ChangeWhy::MemoryMoved,
            Some("chat_held") => ChangeWhy::Busy,
            Some("not_ready") => ChangeWhy::NeedsAnAnswer,
            Some("transcript_behind") => ChangeWhy::MemoryBehind,
            Some("summarizer_off") => ChangeWhy::SummariesOff,
            Some("request_conflict") => ChangeWhy::OtherChangeOpen,
            Some("no_safe_boundary") => ChangeWhy::NoCut,
            Some("nothing_to_do") => ChangeWhy::NoHistory,
            Some(SPEND_LIMIT) => ChangeWhy::SpendingLimit,
            _ => ChangeWhy::Other,
        },
        MemoryNotReady => ChangeWhy::MemoryNotReady,
        CheckFailed if reason == Some("move_list_missing") => ChangeWhy::MemoryLeftBehind,
        CheckFailed if detail.is_some_and(|d| d["obstacles"].is_array()) => {
            ChangeWhy::MemoryRefused
        }
        MoveFailed if reason == Some("move_list_missing") => ChangeWhy::MemoryLeftBehind,
        SealedHistoryMismatch => ChangeWhy::OlderMessagesDiffer,
        SealedHistoryUnavailable => match reason {
            Some("format_unreadable") => ChangeWhy::OlderMessagesNotRead,
            Some(NOT_ENOUGH_SPACE) => ChangeWhy::NotEnoughSpace,
            Some("source_cannot_seal") => ChangeWhy::OlderMessagesNotSaved,
            _ if detail.and_then(|d| d["code"].as_str()) == Some(SEALED_HISTORY_UNAVAILABLE) => {
                ChangeWhy::OlderMessagesNotSaved
            }
            _ => ChangeWhy::Other,
        },
        OwnerRefused
            if detail.and_then(|d| d["code"].as_str())
                == Some("harness_move_newest_not_standalone") =>
        {
            ChangeWhy::NeedsAnAnswer
        }
        TranslateRefused => return part("thalamus-harness", PartFailure::Refused),
        ImportRefused => return part("broca", PartFailure::Refused),
        OwnerRefused | CheckFailed | MoveFailed | ViewRejected => {
            if let Some(module) = module {
                return part(module, PartFailure::Refused);
            }
            ChangeWhy::Other
        }
        OwnerUnreachable => {
            if let Some(module) = module {
                return part(module, PartFailure::Silent);
            }
            ChangeWhy::Other
        }
        OwnerReplyUnreadable => {
            if let Some(module) = module {
                return part(module, PartFailure::NotUnderstood);
            }
            ChangeWhy::Other
        }
        Cancelled | FreezeRefused | WrapUpStalled | SourceReceived | DestinationConflict
        | TimedOut | AbortUnconfirmed | SourceAdvanced | SealStalled => ChangeWhy::Other,
    };
    ChangeStop::NotPossible(why)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use SwitchStopCode::*;

    fn stop(code: SwitchStopCode, detail: Option<Value>) -> SwitchStopped {
        SwitchStopped {
            code,
            detail,
            message: "Unrelated diagnostic text, never the source of the notice".into(),
        }
    }

    #[test]
    fn given_up_notices_explain_stop_codes_and_structured_reasons() {
        use ChangeWhy as Why;

        for (code, detail, why) in [
            (Cancelled, None, Why::Other),
            (FreezeRefused, None, Why::Other),
            (WrapUpFailed, None, Why::Other),
            (
                WrapUpFailed,
                Some(json!({"reason":"session_unknown"})),
                Why::UnknownChat,
            ),
            (
                WrapUpFailed,
                Some(json!({"reason":"session_moving"})),
                Why::MemoryMoving,
            ),
            (
                WrapUpFailed,
                Some(json!({"reason":"session_moved"})),
                Why::MemoryMoved,
            ),
            (WrapUpFailed, Some(json!({"reason":"chat_held"})), Why::Busy),
            (
                WrapUpFailed,
                Some(json!({"reason":"not_ready"})),
                Why::NeedsAnAnswer,
            ),
            (
                WrapUpFailed,
                Some(json!({"reason":"transcript_behind"})),
                Why::MemoryBehind,
            ),
            (
                WrapUpFailed,
                Some(json!({"reason":"summarizer_off"})),
                Why::SummariesOff,
            ),
            (
                WrapUpFailed,
                Some(json!({"reason":"request_conflict"})),
                Why::OtherChangeOpen,
            ),
            (
                WrapUpFailed,
                Some(json!({"reason":"no_safe_boundary"})),
                Why::NoCut,
            ),
            (
                WrapUpFailed,
                Some(json!({"reason":"nothing_to_do"})),
                Why::NoHistory,
            ),
            (
                WrapUpFailed,
                Some(json!({"reason":"spend_limit","resets_at_ms":1})),
                Why::SpendingLimit,
            ),
            (
                MemoryNotReady,
                Some(json!({"reason":"not_ready"})),
                Why::MemoryNotReady,
            ),
            (WrapUpStalled, None, Why::Other),
            (CheckFailed, None, Why::Other),
            (
                CheckFailed,
                Some(json!({"obstacles":[{"code":"history_changed"}]})),
                Why::MemoryRefused,
            ),
            (
                CheckFailed,
                Some(json!({"reason":"move_list_missing"})),
                Why::MemoryLeftBehind,
            ),
            (SourceReceived, None, Why::Other),
            (DestinationConflict, None, Why::Other),
            (TimedOut, None, Why::Other),
            (AbortUnconfirmed, None, Why::Other),
            (MoveFailed, None, Why::Other),
            (
                MoveFailed,
                Some(json!({"reason":"move_list_missing"})),
                Why::MemoryLeftBehind,
            ),
            (SourceAdvanced, None, Why::Other),
            (ViewRejected, None, Why::Other),
            (OwnerRefused, None, Why::Other),
            (OwnerReplyUnreadable, None, Why::Other),
            (OwnerUnreachable, None, Why::Other),
            (SealStalled, None, Why::Other),
            (SealedHistoryMismatch, None, Why::OlderMessagesDiffer),
            (SealedHistoryUnavailable, None, Why::Other),
            (
                SealedHistoryUnavailable,
                Some(json!({"reason":"source_cannot_seal"})),
                Why::OlderMessagesNotSaved,
            ),
            (
                SealedHistoryUnavailable,
                Some(json!({"code":SEALED_HISTORY_UNAVAILABLE,"module":"thalamus-harness"})),
                Why::OlderMessagesNotSaved,
            ),
            (
                SealedHistoryUnavailable,
                Some(json!({"reason":"format_unreadable"})),
                Why::OlderMessagesNotRead,
            ),
        ] {
            let stopped = stop(code, detail);
            assert!(
                matches!(given_up_reason(&stopped), ChangeStop::NotPossible(actual) if actual == why),
                "{stopped:?}: expected {why:?}"
            );
        }

        let module = Some(json!({"module":"magic-context"}));
        for (code, detail, id, name, how) in [
            (
                TranslateRefused,
                None,
                "thalamus-harness",
                "Third-Party Harnesses",
                "refused",
            ),
            (ImportRefused, None, "broca", "Model Runner", "refused"),
            (
                CheckFailed,
                module.clone(),
                "magic-context",
                "Magic Context",
                "refused",
            ),
            (
                MoveFailed,
                module.clone(),
                "magic-context",
                "Magic Context",
                "refused",
            ),
            (
                ViewRejected,
                module.clone(),
                "magic-context",
                "Magic Context",
                "refused",
            ),
            (
                OwnerRefused,
                module.clone(),
                "magic-context",
                "Magic Context",
                "refused",
            ),
            (
                OwnerUnreachable,
                module.clone(),
                "magic-context",
                "Magic Context",
                "silent",
            ),
            (
                OwnerReplyUnreadable,
                module,
                "magic-context",
                "Magic Context",
                "not_understood",
            ),
        ] {
            let reason = given_up_reason(&stop(code, detail));
            let notice = ChangeGivenUp {
                fonso: Thing::new("head-a", "Mara"),
                from: program("opencode2"),
                to: program("claude-code"),
                reason,
            }
            .content();
            let words: Value = serde_json::from_str(&notice.words_json.unwrap()).unwrap();
            assert_eq!(words["body"]["code"], "change_part_failed", "{code:?}");
            assert_eq!(
                words["body"]["values"]["module"],
                json!({"id":id,"name":name}),
                "{code:?}"
            );
            assert_eq!(words["body"]["values"]["how"], how, "{code:?}");
        }
    }
}
