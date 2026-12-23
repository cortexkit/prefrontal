use super::*;
use crate::web_search_relay::WebSearchRelayError;

impl ManagerRuntime {
    #[cfg(any(test, feature = "test-support"))]
    #[doc(hidden)]
    pub fn bind_sidekick_web_search_for_test(
        &self,
        session: String,
        budget: Arc<crate::sidekick::lanes::web_search::WebSearchBudget>,
    ) -> impl Drop {
        self.sidekick_web_search.bind(session, budget)
    }

    #[cfg(test)]
    pub async fn web_search_call(&self, params: Value) -> Result<Value, WebSearchRelayError> {
        let session = params["callerSession"]
            .as_str()
            .unwrap_or_default()
            .to_owned();
        self.web_search_call_scoped(None, &session, || Ok(params))
            .await
    }

    pub async fn web_search_call_scoped(
        &self,
        scope: Option<&subc_protocol::scope::ScopeStamp>,
        session: &str,
        params: impl FnOnce() -> Result<Value, WebSearchRelayError>,
    ) -> Result<Value, WebSearchRelayError> {
        // Check the bound session before reading its project or building a relay request.
        let budget = self
            .sidekick_web_search
            .get(session)
            .ok_or_else(|| WebSearchRelayError {
                code: "web_search_caller_not_registered",
                message: "prefrontal serves web_search only to sidekick readers, and this session isn't one. Fonsos call web_search from Service Connections directly.".into(),
            })?;
        self.sidekick_reader_web_search_call(scope, &params()?, &budget)
            .await
    }
}
