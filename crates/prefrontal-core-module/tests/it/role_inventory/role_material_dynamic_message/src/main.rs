use prefrontal_core_module::persona::role::RoleMaterial;
use prefrontal_core_module::provider::role_send::{
    build_role_send_payload, DynamicMessage, RoleSendParameters,
};

fn module_built_send(material: &RoleMaterial) {
    let dynamic_message = DynamicMessage::new(format!("member payload for round {}", 3));
    let _ = build_role_send_payload(
        "pass-session",
        "pass-send",
        material,
        dynamic_message,
        RoleSendParameters::new("anthropic", "claude-sonnet"),
    );
}

fn main() {
    let _ = module_built_send as fn(&RoleMaterial);
}
