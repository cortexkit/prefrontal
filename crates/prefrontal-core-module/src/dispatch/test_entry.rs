use super::*;

// Store fixtures without a real route still resolve the operation in the table.
pub fn dispatch(
    method: &str,
    params: Value,
    store: &SharedStore,
    route_project_root: Option<&Path>,
) -> Result<Value, OpError> {
    use crate::management_request::store::{call, StoreContext};
    let op = crate::operations::Op::from_name(method).ok_or_else(|| OpError {
        detail: None,
        code: "unknown_method",
        message: format!("unknown method '{method}'"),
        retry_after_ms: None,
    })?;
    call(
        op,
        params,
        store,
        StoreContext {
            route_project_root,
            unbound_ask_for_test: true,
            ..Default::default()
        },
    )
}
