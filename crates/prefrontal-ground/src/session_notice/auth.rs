use crate::op_error::ManagerOpError;
use subc_protocol::Principal;

pub const OP: &str = "session.notice";

pub fn error(code: &'static str, message: impl Into<String>) -> ManagerOpError {
    ManagerOpError {
        code,
        message: message.into(),
    }
}

pub fn authorize(principal: Option<&Principal>) -> Result<(), ManagerOpError> {
    if matches!(principal, Some(Principal::Reserved { module_id }) if module_id == "cingulate") {
        Ok(())
    } else {
        Err(error(
            "unauthorized_caller",
            "session.notice requires reserved:cingulate",
        ))
    }
}
