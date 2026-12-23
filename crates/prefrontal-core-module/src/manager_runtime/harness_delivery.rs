use super::*;

impl ManagerRuntime {
    pub fn dispatch_harness_delivery(
        &self,
        principal: Option<&subc_protocol::Principal>,
        method: &str,
        params: Value,
    ) -> Result<Value, subc_protocol::ErrorBody> {
        crate::harness_delivery_ops::dispatch(
            self.store.as_ref(),
            principal,
            method,
            params,
            now_ms(),
        )
    }
}
