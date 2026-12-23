use prefrontal_core_module::provider::role_send::{
    build_role_send_payload, DynamicMessage, RoleSendParameters,
};

fn main() {
    let hand_assembled_prefix = String::from("You are an unregistered role.");
    let dynamic_message = DynamicMessage::new(String::from("module-built payload"));
    let _ = build_role_send_payload(
        "compile-fail-session",
        "compile-fail-send",
        &hand_assembled_prefix,
        dynamic_message,
        RoleSendParameters::new("anthropic", "claude-sonnet"),
    );
}
