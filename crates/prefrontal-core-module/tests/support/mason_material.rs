use prefrontal_base::persona::{
    context::v2::PERSONA_CONTEXT_V2, role::contract::sections::ContractSection,
};
use serde_json::{json, Value};

#[track_caller]
pub fn assert_mason_material(reply: &Value, role_text: &str) {
    let bytes = reply["bytes_utf8"]
        .as_str()
        .unwrap_or_else(|| panic!("expected Mason material: {reply}"));
    let suffix = bytes
        .strip_prefix(role_text)
        .unwrap_or_else(|| panic!("expected Mason role text {role_text:?}: {reply}"));
    // These fixtures have not negotiated a submit tool.
    let expected_suffix = ContractSection::for_role("mason")
        .unwrap()
        .render_joined(
            String::new(),
            PERSONA_CONTEXT_V2,
            &json!({"contract": {"submit_tool": false}}),
        )
        .unwrap();
    assert_eq!(suffix, expected_suffix, "Mason contract suffix");
}
