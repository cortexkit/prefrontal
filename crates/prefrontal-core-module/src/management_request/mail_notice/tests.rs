use super::*;
use crate::{bind_identity_tests::initialized_handler_at, desktop_operator_vectors::exchange};
use prefrontal_core_store::mail_notice::MailAssignment;
use sha2::{Digest, Sha256};
use subc_client_rs::{test_support::ModuleHarness, RouteBindRequest, RouteHandle};
use subc_protocol::{
    scope::{ScopeAttributes, ScopeKind, ScopeStamp},
    BindIdentity, RouteTarget,
};

fn params() -> Value {
    json!({"batch_id":"batch-1","assignment_id":"assigned","revision":"12","source":"gmail",
        "address":"billing@example.com","count":3,"checked_at_ms":100,"reference":"ref-3"})
}

#[test]
fn mail_notice_retries_when_the_assignment_arrives_before_the_head() {
    let (handler, _root) = initialized_handler_at();
    let store = &handler.state().unwrap().store;
    let assignment = MailAssignment {
        assignment_id: "assigned".into(),
        agent_id: "head".into(),
        revision: "12".into(),
        source: "gmail".into(),
        module_id: "plexus".into(),
        address: "billing@example.com".into(),
    };
    store
        .refresh_mail_assignments(std::slice::from_ref(&assignment), 100)
        .unwrap();
    assert!(store.mail_tool_modules("head").unwrap().is_empty());
    let refusal = run(store, Op::MailNoticeSubmit, params(), 101)
        .expect_err("the current assignment is waiting for its head, not withdrawn");
    assert_eq!(refusal.detail.unwrap()["retryable"], true);
    assert_eq!(
        run(
            store,
            Op::MailNoticeRead,
            json!({"batch_id":"batch-1"}),
            101
        )
        .unwrap()["state"],
        "unknown"
    );
    let mut stale = params();
    stale["revision"] = json!("11");
    assert_eq!(
        run(store, Op::MailNoticeSubmit, stale, 101).unwrap()["state"],
        "assignment_not_current"
    );
    store.refresh_mail_assignments(&[], 101).unwrap();
    assert_eq!(
        run(store, Op::MailNoticeSubmit, params(), 101).unwrap()["state"],
        "assignment_not_current"
    );
    store
        .refresh_mail_assignments(std::slice::from_ref(&assignment), 101)
        .unwrap();

    store
        .register_inbox_test_head("head", "pi", "session")
        .unwrap();
    let update = store.refresh_mail_assignments(&[assignment], 102).unwrap();
    assert_eq!(update.changed_providers, ["head".to_owned()].into());
    assert_eq!(
        store.mail_tool_modules("head").unwrap(),
        ["plexus".to_owned()].into()
    );
    assert_eq!(
        run(store, Op::MailNoticeSubmit, params(), 103).unwrap()["state"],
        "accepted"
    );
}

fn setup(store: &AlfonsoCoreStore) {
    store
        .register_inbox_test_head("head", "pi", "session")
        .unwrap();
    store
        .replace_mail_assignments(
            &[MailAssignment {
                assignment_id: "assigned".into(),
                agent_id: "head".into(),
                revision: "12".into(),
                source: "gmail".into(),
                module_id: "plexus".into(),
                address: "billing@example.com".into(),
            }],
            100,
        )
        .unwrap();
}

fn reserved(module_id: &str) -> Principal {
    Principal::Reserved {
        module_id: module_id.into(),
    }
}

#[tokio::test]
async fn mail_notice_management_only_admits_unscoped_basal() {
    let (handler, _root) = initialized_handler_at();
    let state = handler.state().unwrap();
    setup(&state.store);
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let stamp = |kind| {
        ScopeStamp::new(
            reserved("basal"),
            "0123456789abcdef0123456789abcdef",
            1,
            kind,
        )
    };
    let flow = stamp(ScopeKind::Head)
        .with_attributes(
            ScopeAttributes::new()
                .with_flow_id(Some("inventory".into()))
                .with_flow_version(Some(1)),
        )
        .with_owner_authorized(true);
    for (channel, principal, scope, refusal) in [
        (1, None, None, Some("not_permitted")),
        (2, Some(reserved("occipital")), None, Some("not_permitted")),
        (3, Some(reserved("callosum")), None, Some("not_permitted")),
        (
            4,
            Some(reserved("basal")),
            Some(stamp(ScopeKind::Worker)),
            Some("not_permitted"),
        ),
        (
            5,
            Some(reserved("basal")),
            Some(flow),
            Some(prefrontal_core_module::flow_scope_gate::REFUSED),
        ),
        (6, Some(reserved("basal")), None, None),
    ] {
        let mut bind = RouteBindRequest::new(
            RouteHandle::detached(channel, 1),
            RouteTarget::ManagementSurface {
                module_id: prefrontal_core::MODULE_ID.into(),
            },
            BindIdentity::new("basal", "fixture"),
        );
        if let Some(principal) = principal {
            bind = bind.with_principal(principal);
        }
        if let Some(scope) = scope {
            bind = bind.with_scope(scope);
        }
        let route = module.bind_route(bind).await;
        for (method, body) in [
            ("mail_notice.submit", params()),
            ("mail_notice.read", json!({"batch_id":"batch-1"})),
            (
                "mail_notice.withdraw",
                json!({"assignment_id":"assigned","revision":"12"}),
            ),
            ("mail_notice.close", json!({"batch_id":"unseen"})),
        ] {
            let reply = exchange(
                &mut module,
                route.clone(),
                &json!({"channel":channel}),
                method,
                body,
            )
            .await;
            if let Some(refusal) = refusal {
                assert_eq!(reply["reply"]["code"], refusal, "{method}: {reply}");
            } else {
                assert_eq!(reply["frame"], "response", "{method}: {reply}");
            }
        }
    }
    module.shutdown().await;
}

#[test]
fn mail_notice_request_validation_is_strict_without_closing_source_names() {
    for (field, invalid_values) in [
        (
            "batch_id",
            vec![json!(""), json!("a\n"), json!("é".repeat(101))],
        ),
        ("assignment_id", vec![json!(""), json!("a".repeat(257))]),
        (
            "revision",
            vec![
                json!("+12"),
                json!("012"),
                json!("-1"),
                json!("18446744073709551616"),
                json!(12),
            ],
        ),
        (
            "source",
            vec![json!("Mail"), json!("source-name"), json!("a".repeat(33))],
        ),
        (
            "address",
            vec![
                json!(""),
                json!("a b"),
                json!("test\u{7f}"),
                json!("büro@example.com"),
                json!("a".repeat(101)),
            ],
        ),
        ("count", vec![json!(0), json!(10000), json!(1.5)]),
        ("checked_at_ms", vec![json!("100"), json!(1.5)]),
        (
            "reference",
            vec![json!(""), json!("a b"), json!("é"), json!("a".repeat(257))],
        ),
    ] {
        for value in invalid_values {
            let mut request = params();
            request[field] = value;
            assert!(
                decode::<Submit>(request).and_then(Submit::checked).is_err(),
                "{field}"
            );
        }
    }
    let mut request = params();
    request["agent_id"] = json!("another-head");
    assert!(decode::<Submit>(request).is_err());
    let mut request = params();
    request["source"] = json!("future_mail");
    let (_, about) = decode::<Submit>(request).unwrap().checked().unwrap();
    assert_eq!(about.source, "future_mail");
    assert!(revision_valid("0") && revision_valid("18446744073709551615"));
}

#[test]
fn mail_notice_management_samples() {
    let (handler, _root) = initialized_handler_at();
    let state = handler.state().unwrap();
    let store = &state.store;
    let batch = json!({"batch_id":"batch-1"});
    let requests = [
        (Op::MailNoticeSubmit, params()),
        (Op::MailNoticeSubmit, params()),
        (Op::MailNoticeRead, batch.clone()),
        (
            Op::MailNoticeWithdraw,
            json!({"assignment_id":"assigned","revision":"12"}),
        ),
        (Op::MailNoticeClose, batch),
        (Op::MailNoticeClose, json!({"batch_id":"never-submitted"})),
    ];
    let mut exchanges = Vec::new();
    for (i, (op, params)) in requests.into_iter().enumerate() {
        if i == 1 {
            setup(store);
        }
        let reply = run(store, op, params.clone(), 100 + i as i64);
        exchanges.push(
            json!({"request":{"method":op.row().name,"params":params},"reply":match reply {
                Ok(result) => json!({"result":result}),
                Err(error) => json!({"error":error}),
            }}),
        );
    }
    assert_eq!(
        exchanges[0]["reply"]["error"]["code"],
        "assignments_unknown"
    );
    assert_eq!(exchanges[0]["reply"]["error"]["detail"]["retryable"], true);
    assert_eq!(exchanges[4]["reply"]["result"]["state"], "withdrawn");
    let formatted = format!("{}\n", serde_json::to_string_pretty(&exchanges).unwrap());
    let dir =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/mail-notice-v1");
    if let Some(update) = std::env::var_os("MAIL_NOTICE_SAMPLES_DIR") {
        let update = std::path::PathBuf::from(update);
        std::fs::create_dir_all(&update).unwrap();
        std::fs::write(update.join("lifecycle.json"), &formatted).unwrap();
        std::fs::write(
            update.join("SHA256SUMS"),
            format!(
                "{:x}  lifecycle.json\n",
                Sha256::digest(formatted.as_bytes())
            ),
        )
        .unwrap();
    } else {
        assert_eq!(
            std::fs::read_to_string(dir.join("lifecycle.json")).unwrap(),
            formatted
        );
    }
}

#[test]
fn mail_notices_manifest_promises_four_operations_checks_at_acceptance_and_delivery_and_assignment_following(
) {
    let manifest = serde_json::to_value(crate::manifest(
        crate::DEFAULT_MODULE_ID,
        &crate::ProjectsRegistryConfig::default(),
    ))
    .unwrap();
    assert!(manifest["capabilities"]["provides"]
        .as_array()
        .unwrap()
        .contains(&json!("mail-notices/v1")));
    let operations: std::collections::BTreeSet<_> = crate::served_operations()
        .into_iter()
        .map(|op| op.name)
        .filter(|name| name.starts_with("mail_notice."))
        .collect();
    assert_eq!(
        operations,
        [
            "mail_notice.submit",
            "mail_notice.withdraw",
            "mail_notice.read",
            "mail_notice.close"
        ]
        .map(str::to_owned)
        .into()
    );

    let (handler, _root) = initialized_handler_at();
    let state = handler.state().unwrap();
    let store = &state.store;
    assert_eq!(
        run(store, Op::MailNoticeSubmit, params(), 100)
            .unwrap_err()
            .code,
        "assignments_unknown"
    );
    setup(store);
    run(store, Op::MailNoticeSubmit, params(), 100).unwrap();
    assert_eq!(store.inbox_listing("head", 101).unwrap().entries.len(), 1);
    store.mark_mail_assignments_unknown().unwrap();
    assert!(store.inbox_listing("head", 101).unwrap().entries.is_empty());
    let update = store
        .refresh_mail_assignments(
            &[MailAssignment {
                assignment_id: "assigned".into(),
                agent_id: "head".into(),
                revision: "12".into(),
                source: "gmail".into(),
                module_id: "plexus".into(),
                address: "billing@example.com".into(),
            }],
            102,
        )
        .unwrap();
    assert!(update.changed);
    assert!(update.changed_providers.is_empty());
    assert_eq!(store.inbox_listing("head", 102).unwrap().entries.len(), 1);
}
