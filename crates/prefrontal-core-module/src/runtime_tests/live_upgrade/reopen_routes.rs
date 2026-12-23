use super::*;
use subc_client_rs::{ModuleHandler, RouteBindRequest};
use subc_protocol::{BindIdentity, Principal, RouteTarget};

#[tokio::test]
async fn the_cut_frees_phone_and_desktop_slots_and_keeps_bind_history() {
    let (handler, root) = crate::bind_identity_tests::initialized_handler_at();
    let core = handler.state().unwrap();
    let watches = &handler.inner.phone_watches;
    let phone = RouteHandle::detached(41, 1);
    let desktop = RouteHandle::detached(42, 1);
    let bind = |handle, harness| {
        RouteBindRequest::new(
            handle,
            RouteTarget::ManagementSurface {
                module_id: prefrontal_core::MODULE_ID.into(),
            },
            BindIdentity::new(harness, "test"),
        )
        .with_principal(Principal::Direct)
    };
    handler.on_bind(&bind(phone, "phone")).await;
    handler.on_bind(&bind(desktop, "desktop")).await;
    let old_phone = watches.open(0, phone).unwrap();
    let old_desktop = watches.open(0, desktop).unwrap();
    let history = {
        let mut bindings = core.route_contexts.lock().unwrap();
        assert_eq!(bindings.active_handle, Some(desktop));
        bindings
            .last_successful_classify
            .insert(root.join("classified"), 17);
        (
            bindings.next_identity_generation,
            bindings.published_success_generation,
            bindings.last_successful_classify.clone(),
        )
    };

    handler.inner.retire_routes(0, 1);
    assert_eq!(
        watches.open_count(),
        0,
        "retirement, not watch-task polling, releases capacity"
    );
    assert!(*old_phone.ended.borrow() && *old_desktop.ended.borrow());
    assert!(
        watches.open(0, phone).is_err(),
        "an old request may not claim a new slot"
    );
    {
        let bindings = core.route_contexts.lock().unwrap();
        assert!(bindings.records.is_empty());
        assert_eq!(bindings.active_handle, None);
        assert_eq!(bindings.next_identity_generation, history.0);
        assert_eq!(bindings.published_success_generation, history.1);
        assert_eq!(bindings.last_successful_classify, history.2);
    }

    handler.on_bind(&bind(desktop, "desktop")).await;
    let new_desktop = watches.open(1, desktop).unwrap();
    handler.route_gone(0, &desktop);
    handler.inner.retire_routes(0, 1);
    drop(old_desktop);
    assert_eq!(watches.open_count(), 1);
    assert!(!*new_desktop.ended.borrow());
    {
        let bindings = core.route_contexts.lock().unwrap();
        assert!(bindings.get(0, &desktop).is_none());
        assert!(bindings.get(1, &desktop).is_some());
        assert_eq!(bindings.active_handle, Some(desktop));
        assert!(bindings.published_success_generation > history.1);
    }
    handler.on_route_gone(&desktop).await;
    assert!(*new_desktop.ended.borrow());
}
