use super::{system_text::ResolvedText, ServedTools};
use serde_json::Value;
use std::collections::VecDeque;
use std::sync::Mutex;

const CAPACITY: usize = 32;

#[derive(Clone, PartialEq)]
pub(super) struct RenderKey {
    pub arguments: Value,
    pub served: ServedTools,
    pub resolved: Option<ResolvedText>,
    pub offer_runner_head: bool,
    pub runner_capabilities: Value,
}

impl prefrontal_core::held_memory::HeldBytes for RenderKey {
    fn held_bytes(&self, meter: &mut prefrontal_core::held_memory::Meter) -> usize {
        // The resolved text is a few names; the tool lists are the large part.
        self.arguments.held_bytes(meter)
            + self.served.held_bytes(meter)
            + self.runner_capabilities.held_bytes(meter)
    }
}

#[derive(Default)]
struct State {
    served: Option<(bool, ServedTools)>,
    answers: VecDeque<(RenderKey, Value)>,
    #[cfg(any(test, feature = "test-support"))]
    renders: usize,
    #[cfg(any(test, feature = "test-support"))]
    served_builds: usize,
}
prefrontal_core::held_bytes!(entries(answers) State { served, answers });

/// Bounded, process-local memoization of pure catalog rendering. Authorization and
/// persona resolution still run on every fetch; only equal resolved inputs reuse bytes.
#[derive(Default)]
pub struct CatalogRenderCache(Mutex<State>);

impl CatalogRenderCache {
    pub fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.collection("catalog.renders", &self.0);
    }
}

impl CatalogRenderCache {
    pub fn served(&self, modules: &[Value]) -> ServedTools {
        // Keep only facts read by ServedTools, not unrelated provider status or roles.
        let inputs = super::plexus_call_yield(modules);
        let mut state = self.0.lock().expect("catalog render cache poisoned");
        if let Some((key, served)) = &state.served {
            if key == &inputs {
                return served.clone();
            }
        }
        let served = ServedTools::from_catalog_modules(modules);
        state.served = Some((inputs, served.clone()));
        #[cfg(any(test, feature = "test-support"))]
        {
            state.served_builds += 1;
        }
        served
    }

    pub(super) fn get(&self, key: &RenderKey) -> Option<Value> {
        let mut state = self.0.lock().expect("catalog render cache poisoned");
        let index = state.answers.iter().position(|(stored, _)| stored == key)?;
        let entry = state.answers.remove(index).expect("cached index");
        let answer = entry.1.clone();
        state.answers.push_back(entry);
        Some(answer)
    }

    pub(super) fn insert(&self, key: RenderKey, answer: Value) {
        let mut state = self.0.lock().expect("catalog render cache poisoned");
        if state.answers.len() == CAPACITY {
            state.answers.pop_front();
        }
        state.answers.push_back((key, answer));
        #[cfg(any(test, feature = "test-support"))]
        {
            state.renders += 1;
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn counts(&self) -> (usize, usize) {
        let state = self.0.lock().unwrap();
        (state.served_builds, state.renders)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::forwarding_provider::{answer_catalog_offering, answer_catalog_offering_cached};
    use serde_json::json;

    #[test]
    fn render_cache_keys_surface_configuration_and_stays_bounded() {
        let cache = CatalogRenderCache::default();
        let served = ServedTools::from_catalog_modules(&[]);
        let caps = json!(["plan/v1"]);
        for (index, (request, tools)) in [
            (json!({"preset":"head"}), served.clone()),
            (
                json!({"preset":"head", "params":{"exclude":["web_search"]}}),
                served.clone(),
            ),
            (json!({"preset":"reader"}), served.clone()),
            (json!({"preset":"runner_head"}), served.clone()),
            (
                json!({"preset":"runner_head"}),
                served
                    .clone()
                    .with_runner_head_config(json!({"codemode":false})),
            ),
        ]
        .into_iter()
        .enumerate()
        {
            let fresh = answer_catalog_offering(&request, &tools, None, true).unwrap();
            for _ in 0..2 {
                let cached = answer_catalog_offering_cached(
                    &request,
                    &tools,
                    None,
                    true,
                    Some((&cache, &caps)),
                )
                .unwrap();
                assert_eq!(
                    serde_json::to_vec(&cached).unwrap(),
                    serde_json::to_vec(&fresh).unwrap()
                );
            }
            assert_eq!(cache.counts().1, index + 1);
        }
        for n in 0..CAPACITY + 1 {
            let request = json!({"preset":"head", "composition":{"revision":n}});
            answer_catalog_offering_cached(&request, &served, None, true, Some((&cache, &caps)))
                .unwrap();
        }
        assert_eq!(cache.0.lock().unwrap().answers.len(), CAPACITY);
    }
}
