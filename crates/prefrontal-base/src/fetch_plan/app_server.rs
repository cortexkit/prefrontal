//! The apps' server (the module that serves the apps' chat reads, sends and
//! Stop) is selected by its daemon capability, never by module name.

use std::collections::BTreeSet;
use std::sync::{Mutex, OnceLock};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::plan::PlanSpec;

/// Shared two-minute daemon-absence window for app servers and the optional
/// context provider retained by `runner_head_provider_refresh::retain_unavailable`.
pub const ABSENCE_GRACE_MS: i64 = 120_000;

/// Owner-side evidence from this session's previous composition, never wire data.
/// Carries two records that keep sender grants for up to 120 seconds while
/// declarations are missing: the app server and tool providers declaring
/// session notices. Explicit capability withdrawals revoke grants immediately.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct State {
    module: Option<String>,
    sender: Option<cortexkit_role_llm_runner::delivery_order::PlanSender>,
    reader: bool,
    absent_since_ms: Option<i64>,
    #[serde(default)]
    grace_logged: bool,
    #[serde(
        default,
        skip_serializing_if = "super::session_notices::State::is_empty"
    )]
    pub(super) session_notices: super::session_notices::State,
}

pub(super) struct Selection {
    pub module: Option<String>,
    retained: bool,
}

impl State {
    pub fn apply_session_notices(&self, plan: &mut Value) -> Result<(), super::plan::PlanError> {
        self.session_notices.apply_to_plan(plan)
    }

    /// Older owner records have no capability snapshot. Succession is positive
    /// evidence that a sender was composed as the apps' replacement server.
    pub fn from_plan(plan: &Value) -> Self {
        let senders: Vec<_> = plan["senders"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|sender| sender["succeeds"] == super::plan::RETIRED_APP_SENDER)
            .collect();
        let [sender] = senders.as_slice() else {
            return Self::default();
        };
        let Some(module) = sender["module"].as_str() else {
            return Self::default();
        };
        Self {
            module: Some(module.to_owned()),
            sender: serde_json::from_value((*sender).clone()).ok(),
            reader: plan["readers"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|reader| reader == module),
            ..Default::default()
        }
    }

    /// A failed refresh can leave newer discovery evidence than the accepted
    /// plan. Only retain authorization that the session actually named.
    pub fn for_plan(mut self, plan: &Value) -> Self {
        self.session_notices = self.session_notices.for_plan(plan);
        if let Some(module) = self.module.as_deref() {
            self.sender = plan["senders"]
                .as_array()
                .into_iter()
                .flatten()
                .find(|sender| sender["module"] == module)
                .and_then(|sender| serde_json::from_value(sender.clone()).ok());
            self.reader = plan["readers"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|reader| reader == module);
            if self.sender.is_none() && !self.reader {
                self.module = None;
                self.absent_since_ms = None;
            }
        }
        self
    }

    pub(super) fn resolve(
        &mut self,
        modules: &[Value],
        session: &str,
        kind: super::plan::SessionKind,
        now: i64,
    ) -> Selection {
        if let Some(module) = select(modules) {
            self.absent_since_ms = None;
            return Selection {
                module: Some(module.to_owned()),
                retained: false,
            };
        }
        let multiple = modules
            .iter()
            .filter(|entry| claims(entry))
            .filter_map(|entry| entry["module_id"].as_str())
            .collect::<BTreeSet<_>>()
            .len()
            > 1;
        let capability_missing = self.module.as_deref().is_some_and(|previous| {
            // Registration can precede capability metadata during startup. Only
            // a known provides list proves withdrawal; an unhydrated entry uses
            // the same bounded grace as an absent module.
            modules.iter().any(|entry| {
                entry["module_id"].as_str() == Some(previous)
                    && entry
                        .pointer("/capabilities/provides")
                        .is_some_and(Value::is_array)
            })
        });
        if !multiple && !capability_missing {
            if let Some(module) = self.module.as_ref() {
                let since = *self.absent_since_ms.get_or_insert(now);
                if now.saturating_sub(since) < ABSENCE_GRACE_MS {
                    if !self.grace_logged {
                        tracing::warn!(
                            session,
                            ?kind,
                            module,
                            "plan_app_server_retained reason=daemon_absence_grace"
                        );
                        self.grace_logged = true;
                    }
                    return Selection {
                        module: Some(module.clone()),
                        retained: true,
                    };
                }
            }
        } else {
            // Positive withdrawal or ambiguity revokes the old declaration, even
            // if a later catalog also loses the modules involved in the decision.
            self.module = None;
            self.sender = None;
            self.reader = false;
            self.absent_since_ms = None;
        }
        let reason = if multiple {
            "two_declared"
        } else if capability_missing {
            "capability_missing"
        } else {
            "none_declared"
        };
        tracing::warn!(session, ?kind, reason, "plan_app_server_omitted");
        Selection {
            module: None,
            retained: false,
        }
    }

    pub(super) fn finish(&mut self, spec: &mut PlanSpec, selection: &Selection) {
        let Some(module) = selection.module.as_deref() else {
            return;
        };
        if selection.retained {
            // Do not rebuild authorization from today's defaults: retain the
            // exact grants and succession marker from this session's old plan.
            spec.senders.retain(|sender| sender.module != module);
            if let Some(sender) = &self.sender {
                spec.senders.insert(0, sender.clone());
            }
            spec.readers.retain(|reader| reader != module);
            if self.reader {
                spec.readers.insert(0, module.to_owned());
            }
        } else {
            self.sender = spec
                .senders
                .iter()
                .find(|sender| sender.module == module)
                .cloned();
            self.reader = spec.readers.iter().any(|reader| reader == module);
            self.module = (self.sender.is_some() || self.reader).then(|| module.to_owned());
        }
    }
}

pub(super) const PROVIDES: &str = "app-server/v1";

fn claims(entry: &Value) -> bool {
    entry
        .pointer("/capabilities/provides")
        .and_then(Value::as_array)
        .is_some_and(|provides| provides.iter().any(|role| role.as_str() == Some(PROVIDES)))
}

/// The one module declaring [`PROVIDES`], or none. Two or more declarers name
/// no app server rather than whichever the catalog lists first, and the
/// conflict is logged once per claimant set in this process.
pub fn select(modules: &[Value]) -> Option<&str> {
    select_capability(modules, PROVIDES)
}

/// Select the sole live module advertising the requested capability in the daemon catalog.
pub fn select_capability<'a>(modules: &'a [Value], capability: &str) -> Option<&'a str> {
    let claimants: BTreeSet<&str> = modules
        .iter()
        .filter(|entry| {
            entry
                .pointer("/capabilities/provides")
                .and_then(Value::as_array)
                .is_some_and(|provides| {
                    provides
                        .iter()
                        .any(|role| role.as_str() == Some(capability))
                })
        })
        .filter_map(|entry| entry["module_id"].as_str())
        .collect();
    match claimants.len() {
        0 => None,
        1 => claimants.into_iter().next(),
        _ => {
            static LOGGED: OnceLock<Mutex<BTreeSet<String>>> = OnceLock::new();
            let set = format!(
                "{capability}: {}",
                claimants.iter().copied().collect::<Vec<_>>().join(", ")
            );
            if LOGGED
                .get_or_init(Mutex::default)
                .lock()
                .expect("app server log poisoned")
                .insert(set.clone())
            {
                eprintln!("[preflight] capability server skipped: multiple claimants: {set}");
            }
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn module(id: &str, provides: &[&str]) -> Value {
        json!({"module_id": id, "capabilities": {"provides": provides}})
    }

    #[test]
    fn the_single_declarer_is_the_app_server() {
        let modules = [
            module("thalamus-harness", &["tool-provider/v1"]),
            module("occipital", &["tool-provider/v1", PROVIDES]),
        ];
        assert_eq!(select(&modules), Some("occipital"));
    }

    #[test]
    fn no_declarer_or_two_declarers_name_none() {
        assert_eq!(select(&[module("thalamus-harness", &[])]), None);
        let two = [
            module("occipital", &[PROVIDES]),
            module("other", &[PROVIDES]),
        ];
        assert_eq!(select(&two), None);
    }

    #[test]
    fn grace_preserves_authorization_instead_of_rebuilding_it() {
        let mut original = cortexkit_role_llm_runner::delivery_order::PlanSender::new("occipital")
            .with_interrupt();
        original.succeeds = Some(super::super::plan::RETIRED_APP_SENDER.to_owned());
        let mut state = State::from_plan(&json!({
            "senders": [original],
            "readers": ["occipital"]
        }));
        assert_eq!(state.sender, Some(original.clone()));
        let selection = state.resolve(&[], "session", super::super::plan::SessionKind::Head, 1);
        assert_eq!(selection.module.as_deref(), Some("occipital"));
        let mut spec = PlanSpec::default();
        state.finish(&mut spec, &selection);
        assert_eq!(spec.senders, [original]);
        assert_eq!(spec.readers, ["occipital"]);
        assert!(state
            .for_plan(&json!({"readers":[], "senders":[]}))
            .module
            .is_none());
    }

    #[test]
    fn grace_logs_once_per_session_and_every_omission_names_its_reason() {
        #[derive(Clone, Default)]
        struct Log(std::sync::Arc<Mutex<Vec<String>>>);
        impl tracing::Subscriber for Log {
            fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
                true
            }
            fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
                tracing::span::Id::from_u64(1)
            }
            fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
            fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
            fn enter(&self, _: &tracing::span::Id) {}
            fn exit(&self, _: &tracing::span::Id) {}
            fn event(&self, event: &tracing::Event<'_>) {
                struct Fields(String);
                impl tracing::field::Visit for Fields {
                    fn record_debug(
                        &mut self,
                        field: &tracing::field::Field,
                        value: &dyn std::fmt::Debug,
                    ) {
                        self.0.push_str(&format!(" {}={value:?}", field.name()));
                    }
                }
                let mut fields = Fields(String::new());
                event.record(&mut fields);
                self.0.lock().unwrap().push(fields.0);
            }
        }
        let log = Log::default();
        tracing::subscriber::with_default(log.clone(), || {
            let mut state = State::from_plan(&json!({
                "senders": [{"module":"occipital", "succeeds":"thalamus-harness"}],
                "readers": ["occipital"]
            }));
            let kind = super::super::plan::SessionKind::Head;
            state.resolve(&[], "head-session", kind, 1);
            state.resolve(&[], "head-session", kind, 2);
            state.resolve(&[], "head-session", kind, 120_001);
            state.resolve(&[module("occipital", &[])], "head-session", kind, 120_002);
            state.resolve(
                &[module("one", &[PROVIDES]), module("two", &[PROVIDES])],
                "head-session",
                kind,
                120_003,
            );
        });
        let lines = log.0.lock().unwrap();
        assert_eq!(
            lines
                .iter()
                .filter(|line| line.contains("plan_app_server_retained"))
                .count(),
            1
        );
        let omitted: Vec<_> = lines
            .iter()
            .filter(|line| line.contains("plan_app_server_omitted"))
            .collect();
        assert_eq!(omitted.len(), 3);
        for reason in ["none_declared", "capability_missing", "two_declared"] {
            assert!(
                omitted.iter().any(|line| line.contains(reason)),
                "{lines:?}"
            );
        }
    }
}
