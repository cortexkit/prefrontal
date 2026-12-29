//! A loaded model list. A switch waits up to 15 seconds for a list that isn't
//! loaded.

use futures_util::future::BoxFuture;
use prefrontal_core_module::routing_cooldown::{
    RouteCooldownRecorder, RouteCooldownUpdate, RouteModelFact, RouteSelectInput, RouteSelectResult,
};

/// The window of every model in this list.
pub(super) const WINDOW: u64 = 200_000;

pub(super) struct Loaded;

impl RouteCooldownRecorder for Loaded {
    fn cached_budget_fact(&self, _: &str) -> Option<RouteModelFact> {
        Some(RouteModelFact {
            known: true,
            supports_vision: None,
            family: None,
            family_source: None,
            max_output_tokens: None,
            context_window: Some(WINDOW),
        })
    }

    fn record_cooldown(&self, _: RouteCooldownUpdate) -> BoxFuture<'_, Result<(), String>> {
        Box::pin(async { Err("no routing in this test".into()) })
    }

    fn select_route(
        &self,
        _: RouteSelectInput,
    ) -> BoxFuture<'_, Result<RouteSelectResult, String>> {
        Box::pin(async { Err("no routing in this test".into()) })
    }
}
