use super::OpError;

pub(super) fn invalid(message: impl Into<String>) -> OpError {
    OpError {
        detail: None,
        code: "invalid_request",
        message: message.into(),
        retry_after_ms: None,
    }
}

pub(crate) fn store_err(message: impl Into<String>) -> OpError {
    let message = message.into();
    if prefrontal_core_store::CoreStoreError::is_move_frozen_message(&message) {
        return OpError {
            detail: None,
            code: "agent_move_frozen",
            message: prefrontal_core_store::agent_move::FROZEN_REFUSAL.into(),
            retry_after_ms: Some(1000),
        };
    }
    if let Some(holder) = prefrontal_core_store::CoreStoreError::move_released_detail(&message) {
        return OpError {
            detail: None,
            code: "agent_move_released",
            message: prefrontal_core_store::agent_move::released_refusal(holder),
            retry_after_ms: None,
        };
    }
    OpError {
        detail: None,
        code: "store_error",
        message,
        retry_after_ms: None,
    }
}

pub(super) fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}
