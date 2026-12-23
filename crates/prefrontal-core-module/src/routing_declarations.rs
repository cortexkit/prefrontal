//! The routing consumers core declares in its module manifest.

use serde_json::{json, Value};

/// Core's `role_declarations["routing/v1"]` slot, which the daemon relays to
/// routing. `CONSUMER_DECLARATIONS` admits demand defaults, `CONSUMER_PRIORITY`
/// scheduling classes and `SELECT_WORKLOAD` the workload that picks a model's
/// effort; dotted children inherit each, and a router lacking one ignores it.
/// Worker consumers declare no runner placement, because a declared placement
/// can't be moved by settings: the user's and project's routing settings pick
/// the runner and harness for workers. Only `.scenario` keeps Broca.
pub(crate) fn core_routing_role_declarations(
) -> std::collections::BTreeMap<String, serde_json::Map<String, Value>> {
    let declarations = cortexkit_role_routing::parse_consumer_declarations_serving(
        &json!({"consumers": [
            {"name": prefrontal_core::module_name!(".athena"), "title": "Athena reviews", "description": "Several models judge the same question", "priority": "worker", "tools": "required", "workload": "reason"},
            {"name": prefrontal_core::module_name!(".athena.classifier"), "title": "Athena reviews: sort the question", "priority": "blocking", "iq": 30, "eq": 0, "tools": "none"},
            {"name": prefrontal_core::module_name!(".athena.gather"), "title": "Athena reviews: gather evidence", "priority": "blocking", "iq": 30, "eq": 0, "workload": "lookup"},
            {"name": prefrontal_core::module_name!(".athena.synthesizer"), "title": "Athena reviews: write the answer", "iq": 90, "eq": 0, "workload": "synthesize"},
            {"name": prefrontal_core::module_name!(".lab"), "title": "Experiments", "priority": "background", "tools": "required", "workload": "reason"},
            {"name": prefrontal_core::module_name!(".mason"), "title": "Workers", "description": "Coding and other jobs Fonsos hand off", "priority": "worker", "iq": 70, "eq": 0, "tools": "required", "workload": "code"},
            {"name": prefrontal_core::module_name!(".scenario"), "title": "Test scenarios", "priority": "interactive", "iq": 30, "eq": 0, "tools": "required", "placement": {"module": "broca"}},
            {"name": prefrontal_core::module_name!(".sidekick"), "title": "Lookups", "description": "Quick questions about code and documents", "priority": "blocking", "eq": 0, "tools": "required", "workload": "lookup"},
            {"name": prefrontal_core::module_name!(".sidekick.explore"), "title": "Lookups: answer a question", "iq": 50},
            {"name": prefrontal_core::module_name!(".sidekick.map"), "title": "Lookups: find code for a change", "iq": 45},
            {"name": prefrontal_core::module_name!(".sidekick.review"), "title": "Lookups: review comments", "iq": 35},
            {"name": prefrontal_core::module_name!(".wake"), "title": "Wake summaries", "priority": "background", "iq": 30, "eq": 0, "tools": "none"}
        ]}),
        &[
            cortexkit_role_routing::capabilities::CONSUMER_DECLARATIONS,
            cortexkit_role_routing::capabilities::CONSUMER_PRIORITY,
            cortexkit_role_routing::capabilities::SELECT_WORKLOAD,
            cortexkit_role_routing::capabilities::CONSUMER_TITLES,
            cortexkit_role_routing::capabilities::CONSUMER_DESCRIPTIONS,
        ],
    )
    .expect("core routing consumers satisfy the routing/v1 declaration schema");
    let value = serde_json::to_value(&declarations).expect("consumer declarations serialize");
    [(
        cortexkit_role_routing::ROLE_DECLARATIONS_KEY.to_owned(),
        value
            .as_object()
            .expect("declaration serializes as an object")
            .clone(),
    )]
    .into_iter()
    .collect()
}
