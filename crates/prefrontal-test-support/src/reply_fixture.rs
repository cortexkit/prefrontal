use serde_json::{json, Value};

/// A member name that reply fixtures must not already use.
const UNKNOWN_MEMBER: &str = "from_a_later_version";

/// Simulate an additive reply change in every object, including objects inside lists.
pub fn add_unknown_members(value: &mut Value) {
    match value {
        Value::Object(members) => {
            members.values_mut().for_each(add_unknown_members);
            assert!(!members.contains_key(UNKNOWN_MEMBER));
            members.insert(UNKNOWN_MEMBER.into(), json!({"nested": [1]}));
        }
        Value::Array(items) => items.iter_mut().for_each(add_unknown_members),
        _ => {}
    }
}
