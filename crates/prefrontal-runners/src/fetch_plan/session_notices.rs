//! Session-local evidence for tool providers allowed to send completion notices.

use std::collections::{BTreeMap, BTreeSet};

use cortexkit_role_tool_provider::SESSION_NOTICES_V1;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Missing daemon metadata uses the same bounded grace as app-server discovery.
/// An explicit capability withdrawal revokes the grant immediately.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct State {
    providers: BTreeMap<String, Option<i64>>,
}

impl State {
    pub(super) fn is_empty(&self) -> bool {
        self.providers.is_empty()
    }

    /// Head refresh may restore tool items after an inconclusive probe. Admit
    /// notices against that final item list, using only the resolved declarations.
    pub fn apply_to_plan(&self, plan: &mut Value) -> Result<(), super::plan::PlanError> {
        if self.is_empty() {
            return Ok(());
        }
        // Declaration resolution stores no evidence for runners without delivery
        // order. An enabled runner's candidate may still omit an empty sender list.
        let mut senders = plan
            .get("senders")
            .map(|senders| serde_json::from_value(senders.clone()))
            .transpose()
            .map_err(|_| super::plan::PlanError::Mode3Field("plan.senders"))?
            .unwrap_or_default();
        super::plan::add_notice_senders(
            &mut senders,
            plan["tool_items"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|item| item["provider"].as_str()),
            &self.providers.keys().cloned().collect(),
        );
        plan["senders"] = serde_json::to_value(senders)
            .map_err(|_| super::plan::PlanError::Mode3Field("plan.senders"))?;
        Ok(())
    }

    /// Discovery can run ahead of an accepted plan. Never retain a grant the
    /// session did not actually receive, or one whose tool item was removed.
    pub fn for_plan(mut self, plan: &Value) -> Self {
        self.providers.retain(|module, _| {
            plan["tool_items"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|item| item["provider"] == *module)
                && plan["senders"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .any(|sender| sender["module"] == *module)
        });
        self
    }

    pub(super) fn resolve(&mut self, modules: &[Value], now: i64) -> BTreeSet<String> {
        let declarations: BTreeMap<_, _> = modules
            .iter()
            .filter_map(|entry| {
                let module = entry["module_id"].as_str()?;
                let provides = entry.pointer("/capabilities/provides")?.as_array()?;
                Some((
                    module.to_owned(),
                    provides.iter().any(|cap| cap == SESSION_NOTICES_V1),
                ))
            })
            .collect();
        self.providers
            .retain(|module, absent_since| match declarations.get(module) {
                Some(true) => {
                    *absent_since = None;
                    true
                }
                Some(false) => false,
                None => {
                    let since = *absent_since.get_or_insert(now);
                    now.saturating_sub(since) < super::app_server::ABSENCE_GRACE_MS
                }
            });
        for (module, declares) in declarations {
            if declares {
                self.providers.insert(module, None);
            }
        }
        self.providers.keys().cloned().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fetch_plan::plan::{PlanItem, PlanSpec, RunnerCapabilities, ToolItem};
    use serde_json::json;

    fn modules(provides: &[&str]) -> Vec<Value> {
        vec![json!({"module_id":"notice-provider", "capabilities":{"provides":provides}})]
    }

    fn spec(delivery_order: bool) -> PlanSpec {
        PlanSpec {
            tool_items: vec![ToolItem {
                item: PlanItem::new("notice-provider", "head", json!({})),
                tools: Vec::new(),
            }],
            runner_capabilities: RunnerCapabilities {
                declares_delivery_order: delivery_order,
                ..Default::default()
            },
            ..Default::default()
        }
    }

    #[test]
    fn session_notices_only_admit_declared_providers_with_plan_tool_items() {
        for declares in [false, true] {
            let provides = if declares {
                vec![SESSION_NOTICES_V1]
            } else {
                vec![]
            };
            let providers = State::default().resolve(&modules(&provides), 1_000);
            let mut plan = spec(true);
            plan.add_session_notice_senders(&providers);
            assert_eq!(
                json!(plan.senders),
                if declares {
                    json!([{"module":"notice-provider", "idle_start":true}])
                } else {
                    json!([])
                }
            );
            plan.tool_items.clear();
            plan.senders.clear();
            plan.add_session_notice_senders(&providers);
            assert!(plan.senders.is_empty());
        }
    }

    #[test]
    fn session_notices_never_start_repository_runs_on_workers() {
        use crate::fetch_plan::plan::{session_spec, worker_role_item, Manifests, SessionKind};
        for (kind, role) in [
            (SessionKind::Head, "head"),
            (SessionKind::Worker, "mason"),
            (SessionKind::Worker, "spec"),
            (SessionKind::ReadOnlyWorker, "consult"),
            (SessionKind::Reader, "sidekick.explore"),
            (SessionKind::Reader, "sidekick.reader"),
        ] {
            let mut plan = session_spec(
                kind,
                worker_role_item(role),
                &Manifests {
                    aft: Some(vec![]),
                    ..Default::default()
                },
                RunnerCapabilities {
                    declares_delivery_order: true,
                    ..Default::default()
                },
            );
            // The repository tool provider is found by capability, so it may be a module other than AFT.
            plan.tool_items[0].item.provider = "repository".into();
            let modules = vec![
                json!({"module_id":"repository", "capabilities":{"provides":[SESSION_NOTICES_V1]}}),
            ];
            plan.apply_session_notice_declarations(&modules, 1_000, kind, "repository");
            plan.apply_session_notice_declarations(&[], 2_000, kind, "repository");
            assert_eq!(
                json!(plan.senders),
                if kind == SessionKind::Head {
                    json!([{"module":"repository", "idle_start":true}])
                } else {
                    json!([{"module":"repository"}])
                },
                "{kind:?} {role}"
            );
        }
    }

    #[test]
    fn session_notices_need_runner_delivery_order() {
        let providers = State::default().resolve(&modules(&[SESSION_NOTICES_V1]), 1_000);
        let mut plan = spec(false);
        plan.add_session_notice_senders(&providers);
        assert!(plan.senders.is_empty());
        plan.apply_session_notice_declarations(
            &modules(&[SESSION_NOTICES_V1]),
            1_000,
            super::super::plan::SessionKind::Head,
            "notice-provider",
        );
        let mut wire = json!({"tool_items":[{"provider":"notice-provider"}]});
        plan.app_server_state
            .apply_session_notices(&mut wire)
            .unwrap();
        assert!(wire.get("senders").is_none());
    }

    #[test]
    fn session_notices_merge_with_existing_context_grants() {
        use cortexkit_role_llm_runner::delivery_order::PlanSender;
        let providers = State::default().resolve(&modules(&[SESSION_NOTICES_V1]), 1_000);
        let mut plan = spec(true);
        let context = PlanSender::new("notice-provider").with_succeeds("previous-context");
        plan.senders.push(context.clone());
        plan.add_session_notice_senders(&providers);
        plan.add_session_notice_senders(&providers);
        assert_eq!(plan.senders, vec![context.with_idle_start()]);
        assert!(!plan.senders[0].interrupt);
    }

    #[test]
    fn session_notices_keep_missing_declarations_only_for_the_original_grace_window() {
        for missing in [vec![], vec![json!({"module_id":"notice-provider"})]] {
            let mut state = State::default();
            let declared = state.resolve(&modules(&[SESSION_NOTICES_V1]), 1_000);
            assert_eq!(declared, BTreeSet::from(["notice-provider".to_owned()]));
            let start = 2_000;
            assert_eq!(state.resolve(&missing, start), declared);
            let mut restored: State = serde_json::from_value(json!(state)).unwrap();
            assert_eq!(restored.resolve(&missing, start + 119_999), declared);
            assert!(restored.resolve(&missing, start + 120_000).is_empty());
            assert!(restored.resolve(&missing, start + 120_001).is_empty());
        }
    }

    #[test]
    fn session_notices_withdrawal_revokes_grace_and_reappearance_resets_it() {
        let mut state = State::default();
        let declared = modules(&[SESSION_NOTICES_V1]);
        let providers = state.resolve(&declared, 1_000);
        assert_eq!(state.resolve(&[], 2_000), providers);
        assert_eq!(state.resolve(&declared, 121_999), providers);
        assert_eq!(state.resolve(&[], 122_000), providers);
        assert!(state.resolve(&modules(&[]), 122_001).is_empty());
        assert!(state.resolve(&[], 122_002).is_empty());
    }

    #[test]
    fn session_notices_retain_only_authorization_in_the_accepted_plan() {
        let mut state = State::default();
        state.resolve(&modules(&[SESSION_NOTICES_V1]), 1_000);
        let plan = json!({"tool_items":[{"provider":"notice-provider"}],
            "senders":[{"module":"notice-provider", "idle_start":true}]});
        assert_eq!(state.clone().for_plan(&plan), state);
        let passive =
            json!({"tool_items":plan["tool_items"], "senders":[{"module":"notice-provider"}]});
        assert_eq!(state.clone().for_plan(&passive), state);
        for unauthorized in [
            json!({"tool_items":[], "senders":plan["senders"]}),
            json!({"tool_items":plan["tool_items"], "senders":[]}),
        ] {
            assert!(state.clone().for_plan(&unauthorized).is_empty());
        }
    }

    #[test]
    fn old_app_server_state_decodes_without_notice_grants() {
        let state: crate::fetch_plan::app_server::State = serde_json::from_value(json!({
            "module":null, "sender":null, "reader":false, "absent_since_ms":null
        }))
        .unwrap();
        assert!(state.session_notices.is_empty());
    }
}
