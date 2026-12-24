use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

use super::evidence::canonical_json_bytes;
use super::types::{ConsultClass, ConsultRole, CONSERVATIVE_REQUESTED_PLAN_JSON};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SeededPlanEnvelope {
    pub requested_plan: Value,
    pub executed_plan: Value,
    pub clamps: Vec<String>,
    pub requested_panel_of_one: bool,
    pub parent_plan_digest: String,
}

impl SeededPlanEnvelope {
    pub fn canonical_json(&self) -> String {
        let value =
            serde_json::to_value(self).expect("seeded plan envelope serialization cannot fail");
        String::from_utf8(canonical_json_bytes(&value)).expect("canonical JSON is UTF-8")
    }

    pub fn canonical_digest(&self) -> String {
        let value =
            serde_json::to_value(self).expect("seeded plan envelope serialization cannot fail");
        let digest = Sha256::digest(canonical_json_bytes(&value));
        format!("{digest:x}")
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsultPlanView {
    role: ConsultRole,
    requested_plan: Value,
    executed_plan: Option<Value>,
    clamps: Vec<String>,
    consult_class: ConsultClass,
    frozen_panel_of_one: bool,
    class_policy_applied: bool,
    classifier_default_applied: bool,
}
crate::held_bytes!(ConsultPlanView {
    requested_plan,
    executed_plan,
    clamps
});

impl ConsultPlanView {
    pub fn from_standalone_sources(
        role: ConsultRole,
        requested_plan_json: Option<&str>,
        qualified_plan_json: Option<&str>,
        classifier_default_applied: bool,
    ) -> Result<Option<Self>, String> {
        if role == ConsultRole::PartitionChild {
            return Err("partition children resolve plans only from their seeded envelope".into());
        }
        let qualified = qualified_plan_json
            .map(|raw| serde_json::from_str::<Value>(raw).map_err(|error| error.to_string()))
            .transpose()?;
        let requested = if classifier_default_applied {
            Some(
                serde_json::from_str(CONSERVATIVE_REQUESTED_PLAN_JSON)
                    .map_err(|error| error.to_string())?,
            )
        } else if let Some(raw) = requested_plan_json {
            Some(serde_json::from_str(raw).map_err(|error| error.to_string())?)
        } else {
            qualified.as_ref().map(|value| {
                value
                    .get("requestedPlan")
                    .cloned()
                    .unwrap_or_else(|| value.clone())
            })
        };
        let Some(requested_plan) = requested else {
            return Ok(None);
        };
        let executed_plan = qualified.as_ref().map(|value| {
            value
                .get("executedPlan")
                .cloned()
                .unwrap_or_else(|| value.clone())
        });
        let clamps = match qualified.as_ref().and_then(|value| value.get("clamps")) {
            None => Vec::new(),
            Some(Value::Array(items)) if items.iter().all(Value::is_string) => items
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect(),
            Some(_) => return Err("qualified plan clamps are not a string array".into()),
        };
        let explicit_panel_of_one = qualified
            .as_ref()
            .and_then(|value| value.get("requestedPanelOfOne"))
            .and_then(Value::as_bool);
        let has_qualified_envelope = qualified.as_ref().is_some_and(|value| {
            value.get("requestedPlan").is_some() || value.get("executedPlan").is_some()
        });
        if has_qualified_envelope && explicit_panel_of_one.is_none() {
            return Err("qualified plan omitted requestedPanelOfOne".into());
        }
        let frozen_panel_of_one = explicit_panel_of_one
            .unwrap_or_else(|| requested_panel_size(&requested_plan) == Some(1));
        let consult_class = class_from_plans(executed_plan.as_ref(), &requested_plan);
        Ok(Some(Self {
            role,
            requested_plan,
            executed_plan,
            clamps,
            consult_class,
            frozen_panel_of_one,
            class_policy_applied: false,
            classifier_default_applied,
        }))
    }

    pub fn from_seeded_envelope(envelope: &SeededPlanEnvelope) -> Result<Self, String> {
        if envelope.parent_plan_digest.is_empty() {
            return Err("seeded plan envelope has no parent plan digest".into());
        }
        Ok(Self {
            role: ConsultRole::PartitionChild,
            requested_plan: envelope.requested_plan.clone(),
            executed_plan: Some(envelope.executed_plan.clone()),
            clamps: envelope.clamps.clone(),
            consult_class: class_from_plans(
                Some(&envelope.executed_plan),
                &envelope.requested_plan,
            ),
            frozen_panel_of_one: envelope.requested_panel_of_one,
            class_policy_applied: false,
            classifier_default_applied: false,
        })
    }

    pub fn role(&self) -> ConsultRole {
        self.role
    }

    pub fn requested_plan(&self) -> &Value {
        &self.requested_plan
    }

    pub fn executed_plan(&self) -> Option<&Value> {
        self.executed_plan.as_ref()
    }

    pub fn clamps(&self) -> &[String] {
        &self.clamps
    }

    pub fn consult_class(&self) -> ConsultClass {
        self.consult_class
    }

    pub fn frozen_panel_of_one(&self) -> bool {
        self.frozen_panel_of_one
    }

    /// Copy routing's requested member count and IQ floor into the requested and
    /// executed plans. Admission, synthesis and reports must use these policy
    /// values, not earlier classifier hints or the possibly smaller seated count.
    ///
    /// The panel-of-one flag is deliberately left alone: it stays the request's
    /// intent (`requestedPanelOfOne`). Whether a seated consult is a panel of one
    /// is decided from its round-zero policy width, which the consult runtime
    /// reads with [`seated_policy_width`]; the flag only answers for a pre-cut
    /// round record that carries no width.
    pub fn apply_selection_policy(&mut self, policy: &Value) {
        let Some(width) = class_policy_panel_size(policy) else {
            return;
        };
        for plan in std::iter::once(&mut self.requested_plan).chain(self.executed_plan.iter_mut()) {
            let camel_case = plan.get("panelSpec").is_some();
            let panel = if camel_case {
                &mut plan["panelSpec"]
            } else {
                &mut plan["panel_spec"]
            };
            panel["size"] = Value::from(width);
            // Without a numeric policy floor, remove earlier IQ-floor hints so
            // reports do not claim routing enforced a minimum it never used.
            if let Some(panel) = panel.as_object_mut() {
                panel.remove("iq_floor");
                panel.remove("iqFloor");
            }
            if let Some(floor) = policy.get("floor").filter(|floor| floor.is_number()) {
                panel[if camel_case { "iqFloor" } else { "iq_floor" }] = floor.clone();
            }
        }
        self.class_policy_applied = true;
    }

    pub fn class_policy_applied(&self) -> bool {
        self.class_policy_applied
    }

    pub fn classifier_default_applied(&self) -> bool {
        self.classifier_default_applied
    }
}

/// A positive width from a `class_policy` selection supplies the requested size;
/// other selection modes leave the earlier plan's size in force.
pub fn class_policy_panel_size(policy: &Value) -> Option<usize> {
    if policy.get("selection")?.as_str()? != "class_policy" {
        return None;
    }
    usize::try_from(policy.get("width")?.as_u64()?)
        .ok()
        .filter(|width| *width > 0)
}

/// The fields of routing's `route.select_panel` reply `policy` that core reads
/// back from a stored round's `selection_meta_json`. Every other field is
/// ignored. `selection` is any string: post-cut replies write `class_policy`,
/// while rows stored before the class-policy cut carry values such as `mixed`,
/// `n_pick` or `roster`, and those rows must keep decoding.
#[derive(Debug, Deserialize)]
struct SeatedRoundPolicy {
    #[serde(default)]
    // Decoded only so a non-string selection is refused as corrupt; no reader
    // branches on its value.
    #[allow(dead_code)]
    selection: Option<String>,
    #[serde(default)]
    width: Option<Value>,
}

/// The panel width routing chose for a seated round (`topK + extra`), read from
/// the round's stored policy object. `Ok(None)` means the record predates the
/// width field (or carries `null`), and callers fall back to the request's
/// sizing. A width that is present but not a positive integer is an error: the
/// record is corrupt, and guessing a width would silently change how breadth
/// and panel-of-one are judged.
pub fn seated_policy_width(policy: &Value) -> Result<Option<usize>, String> {
    let decoded: SeatedRoundPolicy = serde_json::from_value(policy.clone())
        .map_err(|error| format!("panel selection policy: {error}"))?;
    match decoded.width {
        None | Some(Value::Null) => Ok(None),
        Some(width) => width
            .as_u64()
            .and_then(|width| usize::try_from(width).ok())
            .filter(|width| *width > 0)
            .map(Some)
            .ok_or_else(|| {
                format!("panel selection policy width {width} is not a positive integer")
            }),
    }
}

/// [`seated_policy_width`] for a stored `selection_meta_json` column; a round
/// with no stored policy has no width.
pub fn seated_policy_width_json(
    selection_meta_json: Option<&str>,
) -> Result<Option<usize>, String> {
    let Some(raw) = selection_meta_json else {
        return Ok(None);
    };
    let policy = serde_json::from_str::<Value>(raw)
        .map_err(|error| format!("panel selection policy: {error}"))?;
    seated_policy_width(&policy)
}

fn class_from_plans(executed: Option<&Value>, requested: &Value) -> ConsultClass {
    executed
        .and_then(plan_class)
        .or_else(|| plan_class(requested))
        .unwrap_or(ConsultClass::Evaluate)
}

fn plan_class(value: &Value) -> Option<ConsultClass> {
    value
        .get("class")
        .and_then(Value::as_str)
        .map(|class| class.to_ascii_uppercase().replace('-', "_"))
        .and_then(|class| ConsultClass::parse_alias(&class))
}

fn requested_panel_size(value: &Value) -> Option<usize> {
    value
        .get("panel_spec")
        .or_else(|| value.get("panelSpec"))
        .and_then(|panel| panel.get("size"))
        .and_then(Value::as_u64)
        .map(|size| size as usize)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn frozen_class_policy_overrides_classifier_width_and_floor() {
        let plan =
            json!({"class": "EXPLAIN", "panel_spec": {"size": 3, "iq_floor": 70}}).to_string();
        let mut view = ConsultPlanView::from_standalone_sources(
            ConsultRole::Standalone,
            Some(&plan),
            Some(&plan),
            false,
        )
        .unwrap()
        .unwrap();
        view.apply_selection_policy(&json!({"selection": "class_policy", "width": 1, "floor": 50}));
        assert_eq!(view.requested_plan()["panel_spec"]["size"], 1);
        assert_eq!(view.executed_plan().unwrap()["panel_spec"]["iq_floor"], 50);
        // The flag keeps the request's intent (size 3); the round's policy
        // width, read by the runtime's panel-of-one helper, decides instead.
        assert!(!view.frozen_panel_of_one());

        view.apply_selection_policy(
            &json!({"selection": "class_policy", "width": 3, "floor": null}),
        );
        assert_eq!(view.executed_plan().unwrap()["panel_spec"]["size"], 3);
        assert!(view.requested_plan()["panel_spec"]
            .get("iq_floor")
            .is_none());
        assert!(!view.frozen_panel_of_one());
        for policy in [
            json!({"selection": "roster", "width": 1, "floor": 10}),
            json!({"selection": "class_policy", "width": 0}),
            json!({"selection": "class_policy"}),
        ] {
            let before = view.clone();
            view.apply_selection_policy(&policy);
            assert_eq!(view, before);
        }
    }

    #[test]
    fn selection_policy_flag_stays_the_requested_panel_of_one() {
        let plan = json!({"class": "AUDIT", "panel_spec": {"size": 1}}).to_string();
        let mut view = ConsultPlanView::from_standalone_sources(
            ConsultRole::Standalone,
            Some(&plan),
            Some(&plan),
            false,
        )
        .unwrap()
        .unwrap();
        assert!(view.frozen_panel_of_one());
        view.apply_selection_policy(&json!({"selection": "class_policy", "width": 3}));
        assert_eq!(view.executed_plan().unwrap()["panel_spec"]["size"], 3);
        assert!(view.frozen_panel_of_one());
    }

    #[test]
    fn seated_policy_width_decodes_class_policy_and_pre_cut_selections() {
        for (policy, width) in [
            (
                json!({"selection": "class_policy", "width": 3, "floor": 80}),
                Some(3),
            ),
            (json!({"selection": "class_policy", "width": 1}), Some(1)),
            // Width is read whatever the selection token says.
            (json!({"selection": "mixed", "width": 2}), Some(2)),
            // Pre-cut records have no width.
            (json!({"selection": "mixed", "packageTokens": 10}), None),
            (json!({"selection": "n_pick"}), None),
            (json!({"selection": "class_policy", "width": null}), None),
            (json!({}), None),
        ] {
            assert_eq!(seated_policy_width(&policy), Ok(width), "{policy}");
            assert_eq!(
                seated_policy_width_json(Some(&policy.to_string())),
                Ok(width),
                "{policy}"
            );
        }
        assert_eq!(seated_policy_width_json(None), Ok(None));
        for corrupt in [
            json!({"selection": "class_policy", "width": 0}),
            json!({"selection": "class_policy", "width": -1}),
            json!({"selection": "class_policy", "width": 2.5}),
            json!({"selection": "class_policy", "width": "3"}),
            json!({"selection": 7, "width": 3}),
            json!([3]),
        ] {
            assert!(seated_policy_width(&corrupt).is_err(), "{corrupt}");
        }
        assert!(seated_policy_width_json(Some("{not json")).is_err());
    }

    #[test]
    fn child_view_is_closed_over_the_seeded_envelope() {
        let envelope = SeededPlanEnvelope {
            requested_plan: json!({"class":"AUDIT","panel_spec":{"size":3}}),
            executed_plan: json!({"class":"AUDIT","panel_spec":{"size":3},"gather":true}),
            clamps: vec!["evidence_mode:independent->shared".into()],
            requested_panel_of_one: false,
            parent_plan_digest: "a".repeat(64),
        };
        let view = ConsultPlanView::from_seeded_envelope(&envelope).unwrap();
        assert_eq!(view.role(), ConsultRole::PartitionChild);
        assert_eq!(view.consult_class(), ConsultClass::Audit);
        assert!(!view.frozen_panel_of_one());
        assert_eq!(view.requested_plan(), &envelope.requested_plan);
        assert_eq!(view.executed_plan(), Some(&envelope.executed_plan));
    }

    #[test]
    fn standalone_view_centralizes_default_and_qualified_plan_decoding() {
        let qualified = json!({
            "requestedPlan": {"class":"EVALUATE","panel_spec":{"size":3}},
            "executedPlan": {"class":"EVALUATE","panel_spec":{"size":1}},
            "clamps": ["panel_size:3->1"],
            "requestedPanelOfOne": false
        });
        let view = ConsultPlanView::from_standalone_sources(
            ConsultRole::Standalone,
            None,
            Some(&qualified.to_string()),
            true,
        )
        .unwrap()
        .unwrap();
        assert!(view.classifier_default_applied());
        assert!(!view.frozen_panel_of_one());
        assert_eq!(view.clamps(), ["panel_size:3->1"]);
    }

    /// A spec campaign's plan names its class SPEC. The view must carry that
    /// class to every per-class reader (gather budget, list rendering); with no
    /// variant it decoded as Evaluate and every spec gather ran at the
    /// evaluate ceiling.
    #[test]
    fn spec_plan_view_keeps_the_spec_class_for_per_class_readers() {
        let qualified = json!({
            "requestedPlan": {"class":"SPEC","panel_spec":{"size":5}},
            "executedPlan": {"class":"SPEC","panel_spec":{"size":5}},
            "clamps": [],
            "requestedPanelOfOne": false
        });
        let view = ConsultPlanView::from_standalone_sources(
            ConsultRole::Standalone,
            None,
            Some(&qualified.to_string()),
            false,
        )
        .unwrap()
        .unwrap();
        assert_eq!(view.consult_class(), ConsultClass::Spec);
        assert_eq!(view.consult_class().canonical_name(), "SPEC");
        assert_eq!(ConsultClass::parse_alias("SPEC"), Some(ConsultClass::Spec));
    }
}
