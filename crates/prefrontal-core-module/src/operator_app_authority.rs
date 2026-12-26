//! Operator authority from daemon-attested routes, never from caller labels.

use super::{error_outcome, HandlerOutcome, RouteContext};
use serde_json::Value;

/// Wire and stored attribution for the local desktop app. This is not a route
/// credential or a paired device fingerprint.
pub(crate) const LOCAL_DESKTOP_OPERATOR: &str = "operator:local-direct";
pub(crate) const DESKTOP_APP: &str = "alfonso-desktop";

/// Proves an attested, Callosum-paired device whose class is phone, not which human
/// is using it. The daemon verifies the Callosum consumer's supervised launch nonce;
/// only then do we trust the phone-class harness that Callosum stamps after pairing.
pub(crate) fn paired_phone_caller(route: Option<&RouteContext>) -> bool {
    route.is_some_and(|route| {
        route.fed_operator
            && route
                .harness
                .strip_prefix("fed-phone:")
                .is_some_and(|fingerprint| !fingerprint.is_empty())
    })
}

/// The method of a paired phone's attachment read, so its refusal can be logged.
pub(crate) fn phone_attachment_read(route: Option<&RouteContext>, method: &str) -> Option<String> {
    (paired_phone_caller(route)
        && (super::dispatch::artifact_range::handles(method) || method == "ask.attachment_content"))
        .then(|| method.to_owned())
}

/// Log a refused phone attachment read once, with its code and no payload. The
/// phone shows one sentence for most codes, so this is where the code is kept.
pub(crate) fn log_phone_attachment_refusal(method: Option<String>, outcome: &HandlerOutcome) {
    let Some(method) = method else { return };
    if let HandlerOutcome::Error { code, .. } | HandlerOutcome::ErrorWithDetail { code, .. } =
        outcome
    {
        tracing::warn!(method, code, "Paired phone attachment read refused");
    }
}

/// The person's attested paired phone or desktop, not other Callosum profiles.
pub(crate) fn paired_app_caller(route: Option<&RouteContext>) -> bool {
    matches!(paired_device_class(route), "phone" | "app")
}

/// The class Callosum stamps in a paired device's `fed-<class>:<fingerprint>`
/// harness, on an attested route only.
fn paired_device_class(route: Option<&RouteContext>) -> &str {
    route
        .filter(|route| route.fed_operator)
        .and_then(|route| route.harness.strip_prefix("fed-"))
        .and_then(|bind| bind.split_once(':'))
        .filter(|(class, fingerprint)| !class.is_empty() && !fingerprint.is_empty())
        .map(|(class, _)| class)
        .unwrap_or("not a paired device")
}

#[cfg(test)]
pub(crate) fn desktop_operator_peer() -> subc_protocol::peer::RouteBindPeer {
    use subc_protocol::peer::{OperatorApp, RouteBindPeer};
    RouteBindPeer::new().with_operator_app(Some(OperatorApp::new(DESKTOP_APP, 4242)))
}

#[cfg(test)]
pub(crate) fn desktop_bind_request(
    channel: u16,
    harness: &str,
    session: &str,
) -> crate::RouteBindRequest {
    use crate::{RouteBindRequest, RouteHandle, RouteTarget};
    RouteBindRequest::new(
        RouteHandle::detached(channel, 1),
        RouteTarget::ManagementSurface {
            module_id: prefrontal_core::MODULE_ID.into(),
        },
        subc_protocol::BindIdentity::new(harness, session),
    )
    .with_principal(subc_protocol::Principal::Direct)
    .with_peer(desktop_operator_peer())
}

/// The scope a route is authorized under. Connected Devices forwards a paired
/// phone's, simulator's or app's call under a federated scope once prefrontal declares
/// `scope-federated/v1`. That scope only names the peer: the same call arrived
/// unscoped before, and its handlers authorize it from the route's paired-device
/// identity, so such a route counts as unscoped. Every other peer keeps its
/// federated scope: the cross-computer share reads check a paired computer's.
pub(crate) fn authorization_scope(
    scope: Option<subc_protocol::scope::ScopeStamp>,
    principal: Option<&subc_protocol::Principal>,
) -> Option<subc_protocol::scope::ScopeStamp> {
    use subc_protocol::scope::{FederatedPeerClass, ScopeKind};
    scope.filter(|scope| {
        let paired_device = scope.kind == ScopeKind::Federated
            && matches!(principal, Some(subc_protocol::Principal::Reserved { module_id })
                if module_id == "callosum")
            && scope.attributes.federated.as_ref().is_none_or(|facts| {
                matches!(
                    facts.peer_class,
                    FederatedPeerClass::Phone | FederatedPeerClass::App | FederatedPeerClass::Sim
                )
            });
        !paired_device
    })
}

pub(crate) fn operator_desktop(route: &RouteContext) -> bool {
    route.daemon_stamped_desktop && route.scope.is_none()
}

/// Admission for Callosum-attested operators and the attested local desktop app.
/// The paired desktop class must name a device even on an attested route.
pub(crate) fn operator_route(route: Option<&RouteContext>) -> bool {
    route.is_some_and(|route| {
        (route.fed_operator
            && !paired_computer_route(route)
            && !invalid_paired_desktop_claim(Some(route)))
            || operator_desktop(route)
    })
}

pub(crate) fn dnd_move_hold_owner(
    route: Option<&RouteContext>,
) -> Option<prefrontal_core_store::inbox::MoveHoldOwner> {
    use prefrontal_core_store::inbox::MoveHoldOwner;
    let route = route.filter(|route| route.scope.is_none())?;
    // A command-line caller can release its own restart hold, not the person's hold.
    if route.daemon_stamped_desktop || paired_app_caller(Some(route)) {
        Some(MoveHoldOwner::Person)
    } else if crate::runner_head_maintenance::attested_terminal_route(route) {
        Some(MoveHoldOwner::Restart)
    } else {
        None
    }
}

fn invalid_paired_desktop_claim(route: Option<&RouteContext>) -> bool {
    route.is_some_and(|route| route.harness.starts_with("fed-app:")) && !paired_app_caller(route)
}

/// A program of the person on this computer: a plain connection or the desktop
/// app, without the scope of a Fonso, a worker or a flow, and not relayed from a
/// phone or a paired computer.
pub(super) fn local_program(route: &RouteContext) -> bool {
    route.scope.is_none()
        && !route.fed_operator
        && (crate::runner_head_maintenance::attested_terminal_route(route)
            || operator_desktop(route))
}

/// Paired devices that the person acts from. The phone app in a simulator is one of
/// them, because the person pairs it with a code like a phone.
const PERSON_DEVICES: [&str; 3] = ["phone:", "app:", "sim:"];

/// A paired computer, or a kind of paired device that core doesn't know. A new kind
/// gets no more than a computer until core knows what it is.
fn paired_computer_route(route: &RouteContext) -> bool {
    route.harness.strip_prefix("fed-").is_some_and(|label| {
        label.starts_with("computer:")
            || (route.fed_operator && !PERSON_DEVICES.iter().any(|kind| label.starts_with(kind)))
    })
}

pub(super) fn refuse_paired_computer(route: Option<&RouteContext>) -> Option<HandlerOutcome> {
    route.filter(|route| paired_computer_route(route)).map(|_| {
        error_outcome(
            "operator_carrier_required",
            "A paired computer can't act as the person's app; only their phone or desktop app may call this operation.",
        )
    })
}

pub(super) fn admit_fleet_reader(
    method: &str,
    route: Option<&RouteContext>,
) -> Result<(), HandlerOutcome> {
    // Fleet reads serve non-operators as well, but a claimed paired desktop
    // still needs Callosum's attestation.
    if method == prefrontal_core_module::fleet_status::OP_FLEET_STATUS
        && invalid_paired_desktop_claim(route)
    {
        return Err(error_outcome(
            "operator_carrier_required",
            format!("{method} requires an attested operator app route"),
        ));
    }
    Ok(())
}

pub(crate) fn head_reader_route(
    route: Option<&RouteContext>,
) -> Option<prefrontal_core_store::head_reader::AppRoute> {
    use prefrontal_core_store::head_reader::AppRoute;
    let route = route.filter(|route| route.scope.is_none() && operator_route(Some(route)))?;
    Some(
        if route.fed_operator && route.harness.starts_with("fed-phone:") {
            AppRoute::Phone
        } else {
            AppRoute::Desktop
        },
    )
}

/// Only the daemon's attested module identity can surrender a voice lease.
/// Head and worker scopes never carry this module-wide authority.
pub(crate) fn head_reader_end_module(route: Option<&RouteContext>) -> Option<&str> {
    route
        .filter(|route| route.scope.is_none())?
        .principal
        .as_deref()?
        .strip_prefix("reserved:")
}

pub(crate) fn answer_channel(
    route: Option<&RouteContext>,
) -> Option<prefrontal_core::attestation::AnswerChannel> {
    use prefrontal_core::attestation::AnswerChannel;
    let route = route.filter(|route| operator_route(Some(route)))?;
    Some(
        if route.fed_operator && route.harness.starts_with("fed-phone:") {
            AnswerChannel::Phone
        } else if operator_desktop(route) {
            AnswerChannel::DesktopApp
        } else {
            AnswerChannel::Apps
        },
    )
}

/// Admission for the paired phone, paired desktop, and the attested local app.
pub(crate) fn operator_app(route: Option<&RouteContext>) -> bool {
    paired_app_caller(route) || route.is_some_and(operator_desktop)
}

pub(super) fn desktop_app(route: Option<&RouteContext>) -> bool {
    let route = route.filter(|route| route.scope.is_none());
    paired_device_class(route) == "app" || route.is_some_and(operator_desktop)
}

pub(super) fn admit_consult_list(
    route: Option<&RouteContext>,
    params: &mut Value,
) -> Result<(), HandlerOutcome> {
    // The wire list serves the apps. Runner heads read their own consults
    // through the Athena tool instead of relaxing their wire carrier grants.
    if !operator_app(route.filter(|route| route.scope.is_none())) {
        return Err(error_outcome("operator_carrier_required", "athena.list_consults serves the Alfonso apps only. A Fonso reads its own consults with the athena tool."));
    }
    if let Some(params) = params.as_object_mut() {
        params.remove("callerSession");
    }
    Ok(())
}

/// A plain local route cannot act as the person. Keep the specific refusal for
/// scoped sessions, modules, and federated routes at each operation's own gate.
pub(super) fn admit_local_app_request(
    method: &str,
    params: &serde_json::Value,
    route: Option<&RouteContext>,
) -> Result<(), HandlerOutcome> {
    if method == prefrontal_base::awaited_work::approvals::READ {
        return crate::phone_watch::awaited_work_approvals::admit(params, route);
    }
    use prefrontal_core_module::{
        content_lists, head_reader, inbox::phone, operator_file, presence_delivery, reviews,
        runner_head, scope_owner::describe_agent, work_score_report, workspace_document,
    };

    let unstamped_local = route.is_some_and(crate::runner_head_maintenance::terminal_route);
    if !unstamped_local {
        return Ok(());
    }
    let user_dnd = phone::handles(method)
        && matches!(params["scope"]["kind"].as_str(), Some("agent" | "fleet"));
    if user_dnd && method == "dnd.set" && params.get("until_ms").is_none() {
        let refusal = phone::user_dnd_person_route_required();
        return Err(error_outcome(refusal.code, refusal.message));
    }
    // Watches come through under the name of the read they replace. Fleet
    // status and restart holds also serve the terminal without an app stamp.
    let app_operation = manager_app_read(method)
        || content_lists::handles(method)
        || operator_file::handles(method)
        || reviews::handles(method)
        || crate::rooms_admission::is_observer_op(method)
        || method.starts_with("notice.")
        || user_dnd
        || matches!(
            method,
            "ask.get"
                | "ask.list_pending_for_user"
                | "ask.persist_answer"
                | "ask.request_clarification"
                | "ask.resolve_user_ask"
                | "ask.resolve_user_ask_checked"
                | "board.state"
                | "board.versions"
                | "rooms.post"
                | "attribution.read"
                | describe_agent::OP
                | head_reader::GRANT
                | head_reader::END
                | head_reader::LIST
                | presence_delivery::OP
                | runner_head::OP_LOCATE
                | work_score_report::OP
                | workspace_document::OP
        );
    #[cfg(feature = "heap-profile")]
    let app_operation = app_operation || method == prefrontal_core_module::heap_profile::OP;
    if app_operation {
        return Err(error_outcome(
            "operator_carrier_required",
            format!("{method} is admitted only for the desktop app the daemon trusts; trust this build with `ck app trust`"),
        ));
    }
    Ok(())
}

fn manager_app_read(method: &str) -> bool {
    matches!(
        method,
        prefrontal_core_module::agent_details::OP
            | prefrontal_core_module::worker_roles::OP
            | prefrontal_core_module::agent_details::OPEN_WORK_OP
            | prefrontal_core_module::agent_details::WORK_ROW_OP
            | prefrontal_core_module::agent_persona::CHOICES_OP
            | "work.graph"
            | prefrontal_core_module::peer_thread::OP
            | prefrontal_core_module::page_bundle::OP
    )
}

pub(crate) fn manager_app_read_refusal(
    method: &str,
    route: Option<&RouteContext>,
) -> Option<HandlerOutcome> {
    if method == prefrontal_core_module::work_score_report::OP {
        return score_report_refusal(route).map(crate::error_body_outcome);
    }
    (manager_app_read(method) && !operator_app(route)).then(|| {
        error_outcome(
            "operator_carrier_required",
            format!("{method} requires an attested operator app route"),
        )
    })
}

pub(crate) fn score_report_refusal(
    route: Option<&RouteContext>,
) -> Option<subc_protocol::ErrorBody> {
    (!route.is_some_and(|route| route.scope.is_none() && operator_app(Some(route)))).then(|| {
        subc_protocol::ErrorBody::new(
            "operator_carrier_required",
            prefrontal_core_module::work_score_report::OPERATOR_ONLY,
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::*;
    use subc_client_rs::test_support::{ModuleHarness, OperatorAnswer, OperatorRefusal};
    use subc_protocol::scope::{ScopeKind, ScopeStamp};
    use subc_protocol::Principal;

    /// A paired phone's or app's call keeps the authority it had unscoped; a
    /// paired computer's federated scope and every other scope stay.
    #[test]
    fn a_paired_device_federated_scope_counts_as_unscoped() {
        use subc_protocol::scope::{FederatedAttributes, FederatedPeerClass, ScopeAttributes};
        let reserved = |name: &str| Principal::Reserved {
            module_id: name.into(),
        };
        let federated = |class: Option<FederatedPeerClass>| {
            let stamp = ScopeStamp::new(reserved("callosum"), "fed", 1, ScopeKind::Federated);
            match class {
                Some(class) => stamp.with_attributes(ScopeAttributes::default().with_federated(
                    Some(FederatedAttributes::new(
                        class,
                        "a".repeat(32),
                        "a".repeat(32),
                        "Peer".into(),
                    )),
                )),
                None => stamp,
            }
        };
        let callosum = reserved("callosum");
        for class in [
            Some(FederatedPeerClass::Phone),
            Some(FederatedPeerClass::App),
            Some(FederatedPeerClass::Sim),
            None,
        ] {
            assert_eq!(
                authorization_scope(Some(federated(class.clone())), Some(&callosum)),
                None,
                "{class:?}"
            );
        }
        for class in [FederatedPeerClass::Computer, FederatedPeerClass::Unknown] {
            let other = federated(Some(class));
            assert_eq!(
                authorization_scope(Some(other.clone()), Some(&callosum)),
                Some(other),
                "{class:?}"
            );
        }
        let phone = federated(Some(FederatedPeerClass::Phone));
        assert_eq!(
            authorization_scope(Some(phone.clone()), Some(&reserved("broca"))),
            Some(phone)
        );
        let head = ScopeStamp::new(reserved("prefrontal"), "head", 1, ScopeKind::Head);
        assert_eq!(
            authorization_scope(Some(head.clone()), Some(&callosum)),
            Some(head)
        );
        assert_eq!(authorization_scope(None, Some(&callosum)), None);
    }

    fn route(carrier: Option<Principal>, harness: &str, session: &str) -> RouteContext {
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
            session: session.into(),
            surface: RouteSurface::Management,
            fed_operator: bind_is_fed_operator(carrier.as_ref()),
            principal: route_principal_label(carrier.as_ref()),
            carrier,
            scope: None,
        }
    }

    fn reserved(module_id: &str) -> Option<Principal> {
        Some(Principal::Reserved {
            module_id: module_id.into(),
        })
    }

    fn scoped(kind: ScopeKind) -> RouteContext {
        RouteContext {
            scope: Some(ScopeStamp::new(
                Principal::Reserved {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                "0123456789abcdef0123456789abcdef",
                1,
                kind,
            )),
            ..route(Some(Principal::Direct), "opencode", "ses_scoped")
        }
    }

    #[test]
    fn only_unscoped_programs_on_this_computer_are_local() {
        let terminal = route(Some(Principal::Direct), "script", "any");
        let desktop = RouteContext {
            daemon_stamped_desktop: true,
            ..terminal.clone()
        };
        for local in [&terminal, &desktop] {
            assert!(local_program(local));
        }
        let scoped_desktop = RouteContext {
            scope: scoped(ScopeKind::Head).scope,
            ..desktop
        };
        for other in [
            scoped(ScopeKind::Head),
            scoped(ScopeKind::Worker),
            scoped(ScopeKind::Ephemeral),
            scoped_desktop,
            route(reserved("callosum"), "fed-phone:fp", "ckios"),
            route(reserved("callosum"), "fed-app:fp", "desktop"),
            route(reserved("callosum"), "fed-computer:fp", "computer"),
            route(reserved("basal"), "basal", "flow"),
            route(None, "script", "any"),
        ] {
            assert!(!local_program(&other), "{}", other.harness);
        }
    }

    #[test]
    fn move_hold_owner_distinguishes_person_from_restart_window() {
        use prefrontal_core_store::inbox::MoveHoldOwner::{Person, Restart};

        let terminal = route(Some(Principal::Direct), "alfonso", "restart");
        let desktop = RouteContext {
            daemon_stamped_desktop: true,
            ..terminal.clone()
        };
        let scoped_desktop = RouteContext {
            scope: scoped(ScopeKind::Head).scope,
            ..desktop.clone()
        };
        for (route, owner) in [
            (terminal, Some(Restart)),
            (
                route(Some(Principal::Direct), "alfonso", "prefrontal"),
                Some(Restart),
            ),
            (desktop, Some(Person)),
            (
                route(reserved("callosum"), "fed-phone:fp", "ckios"),
                Some(Person),
            ),
            (
                route(reserved("callosum"), "fed-app:fp", "ckmac"),
                Some(Person),
            ),
            (route(reserved("callosum"), "fed-desktop:fp", "ckmac"), None),
            (
                route(Some(Principal::Direct), "fed-app:fp", "ckmac"),
                Some(Restart),
            ),
            (scoped_desktop, None),
            (route(Some(Principal::Unverified), "script", "any"), None),
            (route(None, "script", "any"), None),
        ] {
            assert_eq!(
                dnd_move_hold_owner(Some(&route)),
                owner,
                "{}",
                route.harness
            );
        }
    }

    #[test]
    fn head_reader_admission_is_only_the_unscoped_operator_route() {
        use prefrontal_core_store::head_reader::AppRoute;
        let mut desktop = route(Some(Principal::Direct), "ck-desktop", "app");
        desktop.daemon_stamped_desktop = true;
        assert_eq!(head_reader_route(Some(&desktop)), Some(AppRoute::Desktop));
        assert_eq!(
            head_reader_route(Some(&route(reserved("callosum"), "fed-phone:fp", "ckios"))),
            Some(AppRoute::Phone)
        );
        assert_eq!(
            head_reader_route(Some(&route(reserved("callosum"), "fed-app:fp", "ckmac"))),
            Some(AppRoute::Desktop)
        );
        for route in [
            route(Some(Principal::Direct), "ck-desktop", "app"),
            route(reserved("colliculus"), "ck-desktop", "app"),
            route(Some(Principal::Unverified), "ck-desktop", "app"),
            route(None, "ck-desktop", "app"),
            route(Some(Principal::Direct), "fed-phone:fp", "ckios"),
            route(reserved("callosum"), "fed-desktop:fp", "ckmac"),
            route(
                Some(Principal::Direct),
                "alfonso",
                prefrontal_core::MODULE_ID,
            ),
            scoped(ScopeKind::Head),
            scoped(ScopeKind::Worker),
        ] {
            assert_eq!(head_reader_route(Some(&route)), None);
        }
        assert_eq!(head_reader_route(None), None);
        let mut scoped_phone = scoped(ScopeKind::Head);
        scoped_phone.fed_operator = true;
        assert_eq!(head_reader_route(Some(&scoped_phone)), None);
    }

    #[test]
    fn head_reader_module_end_requires_attested_unscoped_module() {
        let module = route(reserved("colliculus"), "colliculus", "module");
        assert_eq!(head_reader_end_module(Some(&module)), Some("colliculus"));
        for route in [
            route(Some(Principal::Direct), "colliculus", "module"),
            route(Some(Principal::Unverified), "colliculus", "module"),
            route(None, "colliculus", "module"),
            scoped(ScopeKind::Head),
            scoped(ScopeKind::Worker),
        ] {
            assert_eq!(head_reader_end_module(Some(&route)), None);
        }
        let mut scoped_module = scoped(ScopeKind::Head);
        scoped_module.principal = module.principal;
        scoped_module.carrier = module.carrier;
        assert_eq!(head_reader_end_module(Some(&scoped_module)), None);
    }

    #[test]
    fn operator_admission_requires_daemon_attestation() {
        let mut desktop = route(Some(Principal::Direct), "ck-desktop", "ckdesk-install");
        desktop.daemon_stamped_desktop = true;
        assert!(operator_route(Some(&desktop)));
        assert!(operator_app(Some(&desktop)));
        assert_eq!(
            answer_channel(Some(&desktop)),
            Some(prefrontal_core::attestation::AnswerChannel::DesktopApp)
        );
        let refused = [
            (
                "unstamped desktop",
                route(Some(Principal::Direct), "ck-desktop", "ckdesk-install"),
            ),
            (
                "daemon key",
                route(Some(Principal::Direct), "opencode", "ses_x"),
            ),
            ("basal module", route(reserved("basal"), "ck-desktop", "s")),
            ("broca module", route(reserved("broca"), "runner", "s")),
            (
                "core module",
                route(reserved(prefrontal_core::MODULE_ID), "pi", "s"),
            ),
            (
                "plexus module",
                route(reserved("plexus"), "ck-desktop", "s"),
            ),
            (
                "unverified",
                route(Some(Principal::Unverified), "ck-desktop", "s"),
            ),
            ("no principal", route(None, "ck-desktop", "s")),
            ("head scope", scoped(ScopeKind::Head)),
            ("worker scope", scoped(ScopeKind::Worker)),
            (
                "device harness without Callosum",
                route(Some(Principal::Direct), "fed-phone:abc", "ckios"),
            ),
            (
                "desktop harness without Callosum",
                route(Some(Principal::Direct), "fed-app:abc", "ckmac"),
            ),
            (
                "desktop harness without a device",
                route(reserved("callosum"), "fed-app:", "ckmac"),
            ),
            (
                "paired computer is not an operator app",
                route(reserved("callosum"), "fed-computer:fp", "s"),
            ),
            (
                "plugin channel",
                route(
                    Some(Principal::Direct),
                    "alfonso",
                    prefrontal_core::MODULE_ID,
                ),
            ),
        ];
        for (name, route) in &refused {
            assert!(!operator_route(Some(route)), "{name}");
            assert!(!operator_app(Some(route)), "{name}");
        }
        assert!(!operator_route(None));
        assert!(!operator_app(None));

        // The attested phone keeps its own gates; it is not this admission.
        let phone = route(reserved("callosum"), "fed-phone:fp", "ckios");
        assert!(!operator_desktop(&phone));
        assert!(operator_route(Some(&phone)));
        assert!(operator_app(Some(&phone)));
        let desktop = route(reserved("callosum"), "fed-app:fp", "ckmac");
        assert!(!operator_desktop(&desktop));
        assert!(operator_route(Some(&desktop)));
        assert!(operator_app(Some(&desktop)));
        assert!(!paired_phone_caller(Some(&desktop)));
        assert_eq!(
            answer_channel(Some(&desktop)),
            Some(prefrontal_core::attestation::AnswerChannel::Apps)
        );
        for known in [&phone, &desktop] {
            assert!(refuse_paired_computer(Some(known)).is_none());
        }
        // A kind of paired device that core doesn't know is refused like a computer.
        for harness in ["fed-computer:fp", "fed-desktop:fp", "fed-sim"] {
            let device = route(reserved("callosum"), harness, "ckmac");
            assert!(refuse_paired_computer(Some(&device)).is_some(), "{harness}");
            assert!(!operator_route(Some(&device)), "{harness}");
            assert!(!operator_app(Some(&device)), "{harness}");
            assert_eq!(answer_channel(Some(&device)), None, "{harness}");
        }
        // A simulator passes the operator gates, but not those of the paired app.
        let simulator = route(reserved("callosum"), "fed-sim:fp", "ckios");
        assert!(refuse_paired_computer(Some(&simulator)).is_none());
        assert!(operator_route(Some(&simulator)));
        assert!(!operator_app(Some(&simulator)));
    }

    #[test]
    fn worker_control_is_only_for_attested_desktop_and_phone_apps() {
        use crate::app_operation::worker_control_app::admitted;

        let mut local = route(Some(Principal::Direct), "ck-desktop", "installation");
        local.daemon_stamped_desktop = true;
        for (label, route, allowed) in [
            ("local desktop", Some(local), true),
            (
                "paired desktop",
                Some(route(
                    reserved("callosum"),
                    "fed-app:device",
                    "installation",
                )),
                true,
            ),
            (
                "paired phone",
                Some(route(
                    reserved("callosum"),
                    "fed-phone:device",
                    "installation",
                )),
                true,
            ),
            (
                "paired computer",
                Some(route(
                    reserved("callosum"),
                    "fed-computer:device",
                    "installation",
                )),
                false,
            ),
            (
                "plain connection",
                Some(route(Some(Principal::Direct), "ck-desktop", "installation")),
                false,
            ),
            (
                "spoofed phone",
                Some(route(
                    Some(Principal::Direct),
                    "fed-phone:device",
                    "installation",
                )),
                false,
            ),
            ("Fonso", Some(scoped(ScopeKind::Head)), false),
            ("worker", Some(scoped(ScopeKind::Worker)), false),
            ("unbound", None, false),
        ] {
            assert_eq!(admitted(route.as_ref()), allowed, "{label}");
        }
    }

    #[test]
    fn paired_app_admission_matches_phone_for_configuration_and_harness_switch() {
        use crate::app_operation::agent_configuration_app;

        for (harness, principal, allowed) in [
            ("fed-phone:device", reserved("callosum"), true),
            ("fed-app:device", reserved("callosum"), true),
            ("fed-app:device", Some(Principal::Direct), false),
            ("fed-computer:device", reserved("callosum"), false),
        ] {
            let route = route(principal, harness, "installation");
            assert_eq!(
                agent_configuration_app::admitted(Some(&route)),
                allowed,
                "{harness}"
            );
            assert_eq!(
                crate::harness_switch_app::admit(Some(&route)).is_ok(),
                allowed,
                "{harness}"
            );
        }
    }

    #[test]
    fn literal_no_project_origin_does_not_supply_a_folder_without_a_scoped_workdir() {
        let mut direct = route(Some(Principal::Direct), "ck-desktop", "ckdesk-install");
        direct.classified_project_id = Some("must-not-leak".into());
        for root in ["/", "//", "/.", "/home/example", "/home", "/work/project"] {
            direct.route_origin_path = root.into();
            let caller = direct.caller_project_from_stamp_or_unstamped_route();
            if root == "/" {
                assert_eq!(caller.folder, None);
                assert_eq!(caller.project_id, None);
            } else {
                assert_eq!(caller.folder, Some(Path::new(root)), "{root}");
                assert_eq!(caller.project_id, Some("must-not-leak"), "{root}");
            }
        }
        for mut excluded in [
            route(reserved("callosum"), "fed-phone:fp", "ckios"),
            route(Some(Principal::Direct), "fed-phone:fp", "ckios"),
            route(
                Some(Principal::Direct),
                "alfonso",
                prefrontal_core::MODULE_ID,
            ),
            route(Some(Principal::Unverified), "ck-desktop", "ckdesk-install"),
            route(None, "ck-desktop", "ckdesk-install"),
            scoped(ScopeKind::Head),
            RouteContext {
                surface: RouteSurface::Other,
                ..direct
            },
        ] {
            excluded.route_origin_path = "/".into();
            assert_eq!(
                excluded
                    .caller_project_from_stamp_or_unstamped_route()
                    .folder,
                None,
                "{} {:?}",
                excluded.harness,
                excluded.carrier
            );
        }
    }

    async fn bind(
        module: &mut ModuleHarness,
        channel: u16,
        principal: Principal,
        stamped: bool,
    ) -> RouteHandle {
        module
            .bind_route(
                RouteBindRequest::new(
                    RouteHandle::detached(channel, 1),
                    RouteTarget::ManagementSurface {
                        module_id: prefrontal_core::MODULE_ID.into(),
                    },
                    subc_protocol::BindIdentity::new("ck-desktop", "ckdesk-install"),
                )
                .with_principal(principal)
                .with_peer(if stamped {
                    desktop_operator_peer()
                } else {
                    Default::default()
                }),
            )
            .await
    }

    async fn call(
        module: &mut ModuleHarness,
        route: RouteHandle,
        method: &str,
        params: Value,
    ) -> Value {
        let corr = module
            .send_request(
                route,
                serde_json::to_vec(&json!({"method": method, "params": params})).unwrap(),
            )
            .await;
        serde_json::from_slice(&module.read_reply(route, corr).await.body).unwrap()
    }

    fn record_user_ask(state: &CoreState, id: &str) {
        crate::dispatch::dispatch(
            "ask.record",
            json!({"requestID": id, "recipientKind": "user", "askerSessionID": "ses_caller",
                "question": format!("Proceed with {id}?"), "askedAt": 1000}),
            &state.store,
            None,
        )
        .unwrap();
    }

    #[tokio::test]
    async fn paired_desktop_reads_and_answers_user_asks_but_is_not_a_push_device() {
        let (handler, _) =
            crate::bind_identity_tests::session_state_fixture("opencode", true).await;
        let state = handler.state().unwrap();
        record_user_ask(&state, "ask-paired-answer");
        record_user_ask(&state, "ask-paired-clarify");
        let mut module = ModuleHarness::start(|_| handler.clone(), []).await;

        for (channel, harness, principal, admitted) in [
            (961, "fed-app:fp", Principal::Direct, false),
            (962, "fed-app:", reserved("callosum").unwrap(), false),
            (963, "fed-app:fp", reserved("callosum").unwrap(), true),
        ] {
            let handle = module
                .bind_route(
                    RouteBindRequest::new(
                        RouteHandle::detached(channel, 1),
                        RouteTarget::ManagementSurface {
                            module_id: "prefrontal-core".into(),
                        },
                        subc_protocol::BindIdentity::new(harness, "ckdesk-paired"),
                    )
                    .with_principal(principal),
                )
                .await;
            let get = call(
                &mut module,
                handle,
                "ask.get",
                json!({"requestID":"ask-paired-answer"}),
            )
            .await;
            let answer = call(
                &mut module,
                handle,
                "ask.persist_answer",
                json!({"requestID":"ask-paired-answer","answer":"Yes","callerOperatorAuthenticated":true}),
            ).await;
            let clarification = call(
                &mut module,
                handle,
                "ask.request_clarification",
                json!({"requestID":"ask-paired-clarify","requestText":"Which one?","callerOperatorAuthenticated":true}),
            ).await;
            if admitted {
                assert_eq!(get["result"]["requestID"], "ask-paired-answer", "{get}");
                assert_eq!(answer["result"]["ok"], true, "{answer}");
                assert_eq!(
                    clarification["result"]["requestID"], "ask-paired-clarify",
                    "{clarification}"
                );
                let push = call(&mut module, handle, "push.sender_keys", json!({})).await;
                assert_eq!(push["code"], "caller_not_phone", "{push}");
            } else {
                for (method, reply) in [
                    ("get", get),
                    ("persist_answer", answer),
                    ("request_clarification", clarification),
                ] {
                    assert!(
                        reply["code"].is_string() && reply.get("result").is_none(),
                        "{harness} ask.{method}: {reply}"
                    );
                }
                assert!(state
                    .store
                    .get("ask-paired-answer")
                    .unwrap()
                    .unwrap()
                    .answer
                    .is_none());
            }
        }
        module.shutdown().await;
    }

    async fn paired_details_fixture() -> (
        ModuleHarness,
        Arc<CoreState>,
        String,
        RouteHandle,
        RouteHandle,
    ) {
        let (handler, _) =
            crate::bind_identity_tests::session_state_fixture("opencode", true).await;
        let state = handler.state().unwrap();
        let id = state
            .store
            .find_live_agent_id_by_residence_session("opencode", "ses_caller")
            .unwrap()
            .unwrap();
        let mut module = ModuleHarness::start(|_| handler.clone(), []).await;
        let request = |channel, principal| {
            RouteBindRequest::new(
                RouteHandle::detached(channel, 1),
                RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                subc_protocol::BindIdentity::new("fed-app:details", "ckdesk-paired"),
            )
            .with_principal(principal)
        };
        let spoof = module.bind_route(request(971, Principal::Direct)).await;
        let paired = module
            .bind_route(request(972, reserved("callosum").unwrap()))
            .await;
        (module, state, id, spoof, paired)
    }

    #[tokio::test]
    async fn paired_desktop_can_set_persona_only_with_attestation() {
        let (mut module, state, id, spoof, paired) = paired_details_fixture().await;
        let catalog = prefrontal_test_support::ScratchDir::new("persona-paired-catalog");
        crate::agent_details_vectors::publish_picker_catalog(&state.manager, catalog.path()).await;
        let store = &state.store;
        let method = agent_registry_ops::OP_SET_PERSONA;
        let params = json!({"agent_id":id,"persona":"@example/persona"});

        // A Direct route can ask for confirmation, but cannot apply a change on its own.
        let refused = call(&mut module, spoof, method, params.clone()).await;
        assert_eq!(
            refused["code"], "operator_presence_unavailable",
            "{refused}"
        );
        assert!(store.agent_configuration(&id).unwrap().is_none());

        let reply = call(&mut module, paired, method, params).await;
        assert_eq!(
            reply["result"],
            json!({"agent_id":id,"persona":"@example/persona","plan_sent":false}),
            "{reply}"
        );
        assert_eq!(
            store.agent_configuration(&id).unwrap().unwrap().persona_id,
            "@example/persona"
        );
        module.shutdown().await;
    }

    #[tokio::test]
    async fn paired_desktop_can_set_purpose_only_with_attestation() {
        let (mut module, state, id, spoof, paired) = paired_details_fixture().await;
        let store = &state.store;
        let method = dispatch::agent_purpose::OP;
        let purpose = "Review the next release";
        let params = json!({"agent_id":id,"purpose":purpose});

        let refused = call(&mut module, spoof, method, params.clone()).await;
        assert_eq!(refused["code"], "caller_not_admitted", "{refused}");
        assert!(store.agent_hire_metadata(&id).unwrap().purpose.is_none());

        let reply = call(&mut module, paired, method, params).await;
        assert_eq!(
            reply["result"],
            json!({"agent_id":id,"purpose":purpose}),
            "{reply}"
        );
        assert_eq!(
            store.agent_hire_metadata(&id).unwrap().purpose.as_deref(),
            Some(purpose)
        );
        module.shutdown().await;
    }

    #[tokio::test]
    async fn paired_desktop_can_list_persona_flows_only_with_attestation() {
        let (mut module, _, id, spoof, paired) = paired_details_fixture().await;
        let method = prefrontal_core_module::persona_flows_ops::OP_LIST;
        let params = json!({"agent":id});

        let refused = call(&mut module, spoof, method, params.clone()).await;
        assert_eq!(refused["code"], "unauthorized", "{refused}");

        let reply = call(&mut module, paired, method, params).await;
        assert_eq!(reply["result"]["agent_id"], id, "{reply}");
        assert_eq!(reply["result"]["flows"], json!([]), "{reply}");
        module.shutdown().await;
    }

    #[tokio::test]
    async fn paired_desktop_can_read_open_work_only_with_attestation() {
        let (mut module, _, id, spoof, paired) = paired_details_fixture().await;
        let method = prefrontal_core_module::agent_details::OPEN_WORK_OP;
        let params = json!({"agentId": id});

        let refused = call(&mut module, spoof, method, params.clone()).await;
        assert_eq!(refused["code"], "operator_carrier_required", "{refused}");

        let reply = call(&mut module, paired, method, params.clone()).await;
        assert_eq!(
            reply["result"],
            json!({"open_work": [], "total": 0}),
            "{reply}"
        );

        let desktop = bind(&mut module, 973, Principal::Direct, true).await;
        let reply = call(&mut module, desktop, method, params).await;
        assert_eq!(
            reply["result"],
            json!({"open_work": [], "total": 0}),
            "{reply}"
        );
        module.shutdown().await;
    }

    /// A desktop bind needs the daemon stamp to act as the operator.
    #[tokio::test]
    async fn agent_set_persona_requires_an_operator_route_and_a_known_head_persona() {
        use prefrontal_core_store::agent_registry::{
            AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
        };
        let (handler, _) =
            crate::bind_identity_tests::session_state_fixture("opencode", true).await;
        let state = handler.state().unwrap();
        let catalog = prefrontal_test_support::ScratchDir::new("persona-operator-catalog");
        crate::agent_details_vectors::publish_picker_catalog(&state.manager, catalog.path()).await;
        let machine = state.store.ensure_local_machine_binding().unwrap();
        let agent = state
            .store
            .create_agent_row(&CreateAgentRow {
                name: "Persona trial head".into(),
                tag: "trial".into(),
                role: AgentRole::Head,
                project_id: Some("project-persona-trial".into()),
                workspace_id: None,
                persona_ref: None,
                residence: AgentResidence {
                    machine_id: machine.machine_id,
                    harness: ResidenceHarness::OpenCode2,
                    address_json: r#"{"session":"ses_persona_trial"}"#.into(),
                    epoch: 1,
                    state: ResidenceState::Live,
                },
                created_at_ms: 1,
            })
            .unwrap();
        let agent_id = agent.agent_id.as_str();
        let method = agent_registry_ops::OP_SET_PERSONA;
        let mut module = ModuleHarness::start(|_| handler.clone(), []).await;
        let desktop = bind(&mut module, 981, Principal::Direct, true).await;
        let unstamped = bind(&mut module, 983, Principal::Direct, false).await;
        let other_app = module
            .bind_route(
                desktop_bind_request(984, "ck-desktop", "ckdesk-install").with_peer(
                    subc_protocol::peer::RouteBindPeer::new().with_operator_app(Some(
                        subc_protocol::peer::OperatorApp::new("another-app", 4242),
                    )),
                ),
            )
            .await;
        let basal = bind(
            &mut module,
            982,
            Principal::Reserved {
                module_id: "basal".into(),
            },
            false,
        )
        .await;
        let set = json!({"agent_id":agent_id,"persona":"@example/persona"});
        let refused = call(&mut module, basal, method, set.clone()).await;
        assert_eq!(refused["code"], "operator_required", "{refused}");
        // The terminal can ask for confirmation, but this harness has no channel.
        // A daemon stamp naming a different app is not desktop authorization.
        for route in [unstamped, other_app] {
            let refused = call(&mut module, route, method, set.clone()).await;
            assert_eq!(
                refused["code"], "operator_presence_unavailable",
                "{refused}"
            );
            assert!(refused["message"]
                .as_str()
                .unwrap()
                .contains("isn't connected"));
        }
        let missing = call(&mut module, desktop, method, json!({"agent_id":agent_id})).await;
        assert_eq!(missing["code"], "invalid_params", "{missing}");
        let unknown = call(
            &mut module,
            desktop,
            method,
            json!({"agent_id":agent_id,"persona":"mason"}),
        )
        .await;
        assert_eq!(unknown["code"], "unknown_persona", "{unknown}");
        assert!(state.store.agent_configuration(agent_id).unwrap().is_none());

        let reply = call(&mut module, desktop, method, set).await;
        assert_eq!(
            reply["result"],
            json!({"agent_id":agent_id,"persona":"@example/persona","plan_sent":false}),
            "{reply}"
        );
        assert_eq!(
            state
                .store
                .agent_configuration(agent_id)
                .unwrap()
                .unwrap()
                .persona_id,
            "@example/persona"
        );
        let reply = call(
            &mut module,
            desktop,
            method,
            json!({"agent_id":agent_id,"persona":null}),
        )
        .await;
        assert_eq!(
            reply["result"],
            json!({"agent_id":agent_id,"persona":null,"plan_sent":false}),
            "{reply}"
        );
        assert_eq!(
            state
                .store
                .agent_configuration(agent_id)
                .unwrap()
                .unwrap()
                .persona_id,
            prefrontal_base::persona::catalog::loader::DEFAULT_HEAD_PERSONA
        );
        module.shutdown().await;
    }

    #[tokio::test]
    async fn runner_head_flush_batch_admits_desktop_and_paired_phone() {
        let (handler, _) =
            crate::bind_identity_tests::session_state_fixture("opencode", true).await;
        let mut module = ModuleHarness::start(move |_| handler.clone(), []).await;
        let desktop = bind(&mut module, 931, Principal::Direct, true).await;
        let phone = module
            .bind_route(
                RouteBindRequest::new(
                    RouteHandle::detached(932, 1),
                    RouteTarget::ManagementSurface {
                        module_id: prefrontal_core::MODULE_ID.into(),
                    },
                    subc_protocol::BindIdentity::new("fed-phone:flush", "ckios"),
                )
                .with_principal(Principal::Reserved {
                    module_id: "callosum".into(),
                }),
            )
            .await;
        let ids = ["missing_head", "missing_other_head"];
        for route in [desktop, phone] {
            let reply = call(
                &mut module,
                route,
                "runner_head.flush",
                json!({"agent_ids":ids}),
            )
            .await;
            let results = reply["result"]["results"].as_array().expect("batch result");
            assert_eq!(results.len(), ids.len());
            for (result, id) in results.iter().zip(ids) {
                assert_eq!(result["agent_id"], id);
                assert_eq!(result["code"], "runner_head_not_runner_head");
            }
        }
    }

    #[tokio::test]
    async fn worker_roles_admits_desktop_and_paired_phone_but_not_modules() {
        use prefrontal_core_module::worker_roles::OP;

        let (handler, _) = crate::bind_identity_tests::initialized_handler_at();
        let mut module = ModuleHarness::start(move |_| handler.clone(), []).await;
        let desktop = bind(&mut module, 931, Principal::Direct, true).await;
        let phone = module
            .bind_route(
                RouteBindRequest::new(
                    RouteHandle::detached(932, 1),
                    RouteTarget::ManagementSurface {
                        module_id: prefrontal_core::MODULE_ID.into(),
                    },
                    subc_protocol::BindIdentity::new("fed-phone:worker-roles", "ckios"),
                )
                .with_principal(Principal::Reserved {
                    module_id: "callosum".into(),
                }),
            )
            .await;
        for route in [desktop, phone] {
            let reply = call(&mut module, route, OP, json!({})).await;
            let contracts = reply["result"]["contracts"]
                .as_array()
                .expect("query result");
            assert_eq!(contracts.len(), 3);
            assert!(contracts.iter().all(|role| role["state"] == "unknown"));
        }
        let module_caller = bind(
            &mut module,
            933,
            Principal::Reserved {
                module_id: "basal".into(),
            },
            false,
        )
        .await;
        let refusal = call(&mut module, module_caller, OP, json!({})).await;
        assert_eq!(refusal["code"], "operator_carrier_required");
        module.shutdown().await;
    }

    #[tokio::test]
    async fn desktop_route_passes_phone_gates_modules_do_not_and_confirmations_stay() {
        let (handler, _) =
            crate::bind_identity_tests::session_state_fixture("opencode", true).await;
        let state = handler.state().unwrap();
        prefrontal_core_store::agent_details_fixtures::seed(&state.store).unwrap();
        record_user_ask(&state, "ask-desk-answer");
        record_user_ask(&state, "ask-desk-clarify");
        let mut module = ModuleHarness::start(
            |handle| {
                assert!(handler.inner.confirm_handle.set(handle).is_ok());
                handler.clone()
            },
            [OperatorAnswer::Refused {
                refusal: OperatorRefusal::PresenceUnavailable,
                reason: "no_provider".into(),
            }],
        )
        .await;
        let desktop = bind(&mut module, 931, Principal::Direct, true).await;
        let basal = bind(
            &mut module,
            932,
            Principal::Reserved {
                module_id: "basal".into(),
            },
            false,
        )
        .await;

        // Paired-phone gate: agent identity.
        let details = json!({"agentId": "agent_aaaaaaaa"});
        let admitted = call(&mut module, desktop, "agent.details", details.clone()).await;
        assert!(admitted.get("result").is_some(), "{admitted}");
        let refused = call(&mut module, basal, "agent.details", details).await;
        assert_eq!(refused["code"], "operator_carrier_required", "{refused}");

        let flush = json!({"agent_id":"agent_aaaaaaaa"});
        let admitted = call(&mut module, desktop, "runner_head.flush", flush.clone()).await;
        assert_eq!(
            admitted["code"], "runner_head_not_runner_head",
            "{admitted}"
        );
        let refused = call(&mut module, basal, "runner_head.flush", flush).await;
        assert_eq!(refused["code"], "operator_required", "{refused}");

        let params = json!({"agent_id":"agent_aaaaaaaa"});
        let admitted = call(
            &mut module,
            desktop,
            "runner_head.pending_changes",
            params.clone(),
        )
        .await;
        assert_eq!(
            admitted["code"], "runner_head_not_runner_head",
            "{admitted}"
        );
        let refused = call(&mut module, basal, "runner_head.pending_changes", params).await;
        assert_eq!(refused["code"], "operator_required", "{refused}");

        // fed_operator gate: reviews.
        let admitted = call(&mut module, desktop, "review.list", json!({})).await;
        assert!(admitted.get("result").is_some(), "{admitted}");
        let refused = call(&mut module, basal, "review.list", json!({})).await;
        assert_eq!(refused["code"], "operator_route_required", "{refused}");

        // Session-authority gate: the person's pending asks.
        let pending = call(&mut module, desktop, "ask.list_pending_for_user", json!({})).await;
        let ids: Vec<_> = pending["result"]
            .as_array()
            .unwrap_or_else(|| panic!("{pending}"))
            .iter()
            .filter_map(|ask| ask["requestID"].as_str())
            .collect();
        assert!(ids.contains(&"ask-desk-answer"), "{pending}");
        let refused = call(&mut module, basal, "ask.list_pending_for_user", json!({})).await;
        assert!(refused.get("result").is_none(), "{refused}");

        // Board read for one agent: the head-scope caller gate.
        let board = json!({"agentId": state.store.find_live_agent_id_by_residence_session("opencode", "ses_caller").unwrap().unwrap()});
        let admitted = call(&mut module, desktop, "board.state", board.clone()).await;
        assert!(admitted.get("result").is_some(), "{admitted}");
        let refused = call(&mut module, basal, "board.state", board).await;
        assert!(refused.get("result").is_none(), "{refused}");

        // Answering an ask as the person, attributed to the local-direct operator.
        let answer =
            json!({"requestID": "ask-desk-answer", "answer": "Yes", "answeredBy": "ses_claimed"});
        let refused = call(&mut module, basal, "ask.persist_answer", answer.clone()).await;
        assert!(refused.get("result").is_none(), "{refused}");
        assert!(state
            .store
            .get("ask-desk-answer")
            .unwrap()
            .unwrap()
            .answer
            .is_none());
        let answered = call(&mut module, desktop, "ask.persist_answer", answer).await;
        assert_eq!(answered["result"]["ok"], true, "{answered}");
        let stored = state.store.get("ask-desk-answer").unwrap().unwrap();
        assert_eq!(stored.answer.as_deref(), Some("Yes"));
        assert_eq!(stored.answered_by.as_deref(), Some(LOCAL_DESKTOP_OPERATOR));

        // Clarification is a user action restricted to operator routes.
        let clarify = json!({"requestID": "ask-desk-clarify", "requestText": "Which one?"});
        let refused = call(
            &mut module,
            basal,
            "ask.request_clarification",
            clarify.clone(),
        )
        .await;
        assert!(refused.get("result").is_none(), "{refused}");
        let admitted = call(&mut module, desktop, "ask.request_clarification", clarify).await;
        assert!(admitted.get("result").is_some(), "{admitted}");

        // A widening op still asks the operator to confirm the direct caller.
        let confirmed = call(&mut module, desktop, "store.vacuum", json!({})).await;
        assert_eq!(
            confirmed["code"], "operator_presence_unavailable",
            "{confirmed}"
        );
        let requests: Vec<_> = module.confirm_requests().collect();
        assert_eq!(requests.len(), 1);
        assert!(requests[0]
            .1
            .summary
            .starts_with("Agent Coordination: store.vacuum"));
        module.shutdown().await;
    }

    /// Posting as the person: the author is the operator member and the recorded
    /// device is the local-direct marker, never the app's chosen harness. A route
    /// under a worker scope cannot claim the operator.
    #[tokio::test]
    async fn desktop_route_posts_as_the_person_with_the_local_direct_device() {
        use prefrontal_core::rooms::types::{CreateRoomInput, RoomEventAuthor, RoomKind};
        let (handler, head) =
            crate::bind_identity_tests::session_state_fixture("opencode", true).await;
        let state = handler.state().unwrap();
        let mut input = CreateRoomInput::meeting("Desktop room", vec![]);
        input.room_id = Some("rm_desktop".into());
        input.mode = RoomKind::Channel;
        input.chair_display_name = Some("Host".into());
        input.now = Some(1_800_000_000_000);
        state
            .store
            .create_room_with_events(&RoomIdentity::new("opencode", "ses_room_host"), &input)
            .unwrap();
        let desktop = RouteContext {
            harness: "ck-desktop".into(),
            session: "ckdesk-install".into(),
            fed_operator: false,
            daemon_stamped_desktop: true,
            carrier: Some(Principal::Direct),
            principal: Some("direct".into()),
            scope: None,
            ..head.clone()
        };
        let room_call = |route: &RouteContext, method: &str, mut params: Value| {
            check_scoped_carrier_operation(&state, Some(route), method, &params)
                .and_then(|()| {
                    stamp_session_state_caller(
                        &state,
                        prefrontal_core::MODULE_ID,
                        Some(route),
                        method,
                        &mut params,
                    )
                })
                .map_err(|error| error.code)?;
            dispatch_room(
                method,
                params,
                &state.store,
                Some(&route.route_origin_path),
                None,
            )
            .map(|reply| reply.value)
            .map_err(|error| error.code.to_string())
        };
        let read = room_call(
            &desktop,
            "rooms.read_for_user",
            json!({"roomId": "rm_desktop", "sinceSeq": 0}),
        )
        .unwrap();
        assert_eq!(read["canPost"], true, "{read}");
        let posted = room_call(
            &desktop,
            "rooms.post",
            json!({"roomId": "rm_desktop", "harness": "ck-desktop", "sessionId": "ckdesk-install",
                "text": "From the desktop", "sendId": "desk-post",
                "callerOperatorDevice": {"harness": "fed-phone:forged", "sessionId": "forged"}}),
        )
        .unwrap();
        // The post answers with a receipt; read the room to see the event it names.
        assert_eq!(posted["state"], "committed", "{posted}");
        let read = room_call(
            &desktop,
            "rooms.read_for_user",
            json!({"roomId": "rm_desktop", "sinceSeq": 0}),
        )
        .unwrap();
        let event = read["events"]
            .as_array()
            .unwrap()
            .iter()
            .find(|event| event["eventId"] == posted["eventId"])
            .unwrap_or_else(|| panic!("receipt event missing from {read}"))
            .clone();
        assert_eq!(
            event["author"],
            serde_json::to_value(RoomEventAuthor::member(
                &prefrontal_core_store::operator_identity()
            ))
            .unwrap()
        );
        assert_eq!(
            event["body"]["operatorDevice"],
            json!({"harness": LOCAL_DESKTOP_OPERATOR, "sessionId": "ckdesk-install"})
        );

        let worker = RouteContext {
            scope: scoped(ScopeKind::Worker).scope,
            ..desktop.clone()
        };
        let mut params =
            json!({"roomId": "rm_desktop", "text": "Worker", "callerOperatorAuthenticated": true});
        assert!(stamp_session_state_caller(
            &state,
            prefrontal_core::MODULE_ID,
            Some(&worker),
            "rooms.post",
            &mut params
        )
        .is_err());
        assert!(params.get("callerOperatorAuthenticated").is_none());
    }
}

#[cfg(test)]
mod content_list_tests {
    use crate::*;
    use subc_client_rs::test_support::ModuleHarness;
    use subc_protocol::Principal;

    #[tokio::test]
    async fn content_lists_admit_desktop_and_phone_but_refuse_agents_and_modules() {
        let (handler, head) =
            crate::bind_identity_tests::session_state_fixture("opencode", true).await;
        let state = handler.state().unwrap();
        prefrontal_core_store::agent_details_fixtures::seed(&state.store).unwrap();
        let mut module = ModuleHarness::start(move |_| handler.clone(), []).await;
        let cases = [
            ("ck-desktop", "ckdesk-install", Principal::Direct, true),
            (
                "fed-phone:content-list",
                "ckios",
                Principal::Reserved {
                    module_id: "callosum".into(),
                },
                true,
            ),
            ("opencode", "head-a", Principal::Direct, false),
            ("opencode", "ses_caller", Principal::Direct, false),
            (
                "fed-app:content-list",
                "desktop",
                Principal::Reserved {
                    module_id: "callosum".into(),
                },
                true,
            ),
            (
                "ck-desktop",
                "ckdesk-install",
                Principal::Reserved {
                    module_id: "basal".into(),
                },
                false,
            ),
            ("fed-phone:forged", "ckios", Principal::Direct, false),
        ];
        for (i, (harness, session, principal, admitted)) in cases.into_iter().enumerate() {
            let mut request = RouteBindRequest::new(
                RouteHandle::detached(950 + i as u16, 1),
                RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                subc_protocol::BindIdentity::new(harness, session),
            )
            .with_principal(principal);
            if i == 0 {
                request = request.with_peer(super::desktop_operator_peer());
            }
            if session == "ses_caller" {
                request = request.with_scope(head.scope.clone().unwrap());
            }
            let route = module.bind_route(request).await;
            for method in ["artifact.list_for_user", "review.list_for_user"] {
                let corr = module
                    .send_request(
                        route,
                        serde_json::to_vec(&json!({"method":method,"params":{}})).unwrap(),
                    )
                    .await;
                let reply: Value =
                    serde_json::from_slice(&module.read_reply(route, corr).await.body).unwrap();
                if admitted {
                    assert!(reply.get("result").is_some(), "{harness}: {reply}");
                } else {
                    let code = if session == "ses_caller" {
                        "carrier_op_not_permitted"
                    } else if matches!(harness, "opencode" | "fed-phone:forged") {
                        "operator_carrier_required"
                    } else {
                        "operator_required"
                    };
                    assert_eq!(reply["code"], code, "{harness}: {reply}");
                    let corr = module.send_request(route,serde_json::to_vec(&json!({"method":method,"params":{"callerOperatorAuthenticated":true,"agentId":"agent_aaaaaaaa"}})).unwrap()).await;
                    let forged: Value =
                        serde_json::from_slice(&module.read_reply(route, corr).await.body).unwrap();
                    assert_eq!(forged["code"], code, "{harness}: {forged}");
                }
                assert_eq!(
                    dispatch::manifest_operations()
                        .iter()
                        .filter(|op| op.name == method)
                        .count(),
                    1
                );
            }
        }
    }
}
