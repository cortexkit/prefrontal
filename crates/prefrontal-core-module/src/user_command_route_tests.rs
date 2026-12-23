use super::*;

fn app(harness: &str) -> RouteContext {
    RouteContext {
        held_reply_v1: false,
        daemon_stamped_desktop: false,
        tool_result_v1: false,
        call_keepalive_v1: false,
        call_yield_v1: false,
        route_origin_path: "/work".into(),
        classified_project_id: None,
        provisional: true,
        provisional_since: None,
        generation: None,
        active_identity_aware: false,
        harness: harness.into(),
        session: "connection-1".into(),
        surface: RouteSurface::Management,
        fed_operator: true,
        principal: Some("reserved:callosum".into()),
        carrier: Some(subc_protocol::Principal::Reserved {
            module_id: "callosum".into(),
        }),
        scope: None,
    }
}

#[test]
fn user_command_retry_namespace_uses_attested_device_not_reconnecting_session() {
    let phone = app("fed-phone:device-1");
    let mut retry = phone.clone();
    retry.session = "reconnected".into();
    assert_eq!(
        user_command_caller(Some(&phone)),
        user_command_caller(Some(&retry))
    );
    assert_ne!(
        user_command_caller(Some(&phone)),
        user_command_caller(Some(&app("fed-desktop:device-2")))
    );
    retry.carrier = None;
    assert!(user_command_caller(Some(&retry)).is_none());
    assert!(user_command_caller(None).is_none());
}

#[test]
fn user_command_ops_are_registered_and_handled_by_manager() {
    let operations = manager_manifest_operations();
    for method in [
        prefrontal_core_module::user_commands::INVOKE,
        prefrontal_core_module::user_commands::STATUS,
    ] {
        assert!(ManagerRuntime::handles(method));
        assert_eq!(operations.iter().filter(|op| op.name == method).count(), 1);
    }
}
