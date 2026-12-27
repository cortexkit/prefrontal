//! Room store errors travel through SQLite closures as an encoded
//! `InvalidParameterName`, so a typed refusal survives `rusqlite::Error`;
//! these helpers encode, decode and raise them.

use super::*;

pub(super) fn room_error(code: RoomStoreErrorCode, message: impl Into<String>) -> RoomStoreError {
    RoomStoreError::new(code, message)
}

pub(super) fn sql_room_error(err: RoomStoreError) -> rusqlite::Error {
    let retry = err
        .retry_after_ms
        .map(|n| n.to_string())
        .unwrap_or_default();
    let detail = err
        .detail
        .map(|detail| detail.to_string().replace('|', "\\u007c"))
        .unwrap_or_default();
    rusqlite::Error::InvalidParameterName(format!(
        "{ROOM_ERR_PREFIX}|{}|{retry}|{detail}|{}",
        err.code.as_str(),
        err.message.replace('|', "/")
    ))
}

pub(crate) fn sql_room_error_code(error: &rusqlite::Error) -> Option<RoomStoreErrorCode> {
    let rusqlite::Error::InvalidParameterName(encoded) = error else {
        return None;
    };
    let fields = encoded.strip_prefix(ROOM_ERR_PREFIX)?.strip_prefix('|')?;
    parse_room_error_code(fields.split('|').next()?)
}

pub(super) fn sql_bail<T>(
    code: RoomStoreErrorCode,
    message: impl Into<String>,
) -> rusqlite::Result<T> {
    Err(sql_room_error(room_error(code, message)))
}

pub(super) fn sql_bail_with_fact<T>(
    code: RoomStoreErrorCode,
    message: impl Into<String>,
    name: &str,
    value: &str,
) -> rusqlite::Result<T> {
    let mut error = room_error(code, message);
    error.detail = Some(serde_json::json!({name: value}));
    Err(sql_room_error(error))
}

pub(super) fn parse_room_error_code(s: &str) -> Option<RoomStoreErrorCode> {
    match s {
        "not_found" => Some(RoomStoreErrorCode::NotFound),
        "already_exists" => Some(RoomStoreErrorCode::AlreadyExists),
        "forbidden" => Some(RoomStoreErrorCode::Forbidden),
        "invalid_state" => Some(RoomStoreErrorCode::InvalidState),
        "terminal" => Some(RoomStoreErrorCode::Terminal),
        "unknown_member" => Some(RoomStoreErrorCode::UnknownMember),
        "payload_too_large" => Some(RoomStoreErrorCode::PayloadTooLarge),
        "rate_limited" => Some(RoomStoreErrorCode::RateLimited),
        "stale_lease" => Some(RoomStoreErrorCode::StaleLease),
        "driver_cap_exceeded" => Some(RoomStoreErrorCode::DriverCapExceeded),
        "quarantined" => Some(RoomStoreErrorCode::Quarantined),
        "invalid_request" => Some(RoomStoreErrorCode::InvalidRequest),
        "validation" => Some(RoomStoreErrorCode::Validation),
        "storage_error" => Some(RoomStoreErrorCode::Storage),
        "poll_already_open" => Some(RoomStoreErrorCode::PollAlreadyOpen),
        "poll_not_open" => Some(RoomStoreErrorCode::PollNotOpen),
        "invalid_option" => Some(RoomStoreErrorCode::InvalidOption),
        "wrong_kind" => Some(RoomStoreErrorCode::WrongKind),
        "signal_target_not_post" => Some(RoomStoreErrorCode::SignalTargetNotPost),
        "join_policy_denied" => Some(RoomStoreErrorCode::JoinPolicyDenied),
        "target_not_present" => Some(RoomStoreErrorCode::TargetNotPresent),
        "unknown_block" => Some(RoomStoreErrorCode::UnknownBlock),
        "chat_lane_retired" => Some(RoomStoreErrorCode::ChatLaneRetired),
        "item_not_found" => Some(RoomStoreErrorCode::ItemNotFound),
        "not_waited_on" => Some(RoomStoreErrorCode::NotWaitedOn),
        "not_a_peer_wait" => Some(RoomStoreErrorCode::NotAPeerWait),
        "board_wait_flow_not_owned" => Some(RoomStoreErrorCode::WaitFlowNotOwned),
        "board_wait_holder_unreachable" => Some(RoomStoreErrorCode::WaitHolderUnreachable),
        "eta_beyond_cap" => Some(RoomStoreErrorCode::EtaBeyondCap),
        "lane_emptying_refused" => Some(RoomStoreErrorCode::LaneEmptyingRefused),
        "board_update_split_required" => Some(RoomStoreErrorCode::BoardUpdateSplitRequired),
        _ => None,
    }
}

pub(super) fn err(e: impl std::fmt::Display) -> RoomStoreError {
    let s = e.to_string();
    if let Some(start) = s.find(ROOM_ERR_PREFIX) {
        let encoded = &s[start..];
        let mut parts = encoded.splitn(5, '|').skip(1);
        if let (Some(code), Some(retry), Some(detail), Some(message)) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        {
            if let Some(code) = parse_room_error_code(code) {
                return RoomStoreError {
                    code,
                    message: message.to_string(),
                    retry_after_ms: retry.parse::<i64>().ok(),
                    detail: serde_json::from_str(detail).ok(),
                };
            }
        }
    }
    room_error(RoomStoreErrorCode::Storage, s)
}

pub(super) fn json_err(e: impl std::fmt::Display) -> rusqlite::Error {
    rusqlite::Error::InvalidParameterName(format!("rooms json: {e}"))
}
