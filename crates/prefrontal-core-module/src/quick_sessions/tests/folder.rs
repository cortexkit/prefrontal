use super::*;

fn caller(module: &str) -> Principal {
    Principal::Reserved {
        module_id: module.into(),
    }
}

fn modules() -> impl Future<Output = Result<Vec<Value>, ()>> {
    std::future::ready(Ok(vec![
        json!({"module_id":"example-chat-views","capabilities":{"provides":["app-server/v1"]}}),
        json!({"module_id":"occipital","capabilities":{"provides":[]}}),
    ]))
}

fn params(session: &str) -> Value {
    json!({"runner":"broca","harness":"broca","session":session})
}

pub(in crate::app_operation) async fn samples(
    store: &AlfonsoCoreStore,
    projectless_session: &str,
) -> Value {
    let principal = caller("example-chat-views");
    let mut samples = Vec::new();
    for (chat, expected) in [
        (
            "quick-session-folder",
            Some(json!({"folder":"/Projects/Second","project_id":"proj_two_roots"})),
        ),
        (
            projectless_session,
            Some(json!({"folder":"/Example/worktrees/quick-sessions/qs_open-without-project"})),
        ),
        ("no-such-session", None),
    ] {
        let params = params(chat);
        let answer = read(store, Some(&principal), modules(), params.clone()).await;
        let (frame, reply) = match expected {
            Some(expected) => {
                let mut value = answer.unwrap();
                if chat == projectless_session {
                    let row = store
                        .quick_session_for_chat("broca", "broca", chat)
                        .unwrap()
                        .unwrap();
                    assert_eq!(value["folder"], row.folder);
                    value["folder"] = expected["folder"].clone();
                }
                assert_eq!(value, expected);
                ("response", json!({"result":value}))
            }
            None => {
                let error = answer.unwrap_err();
                assert_eq!(error.code, "session_unknown");
                ("error", json!(error))
            }
        };
        samples.push(json!({"request":{"method":METHOD,"params":params},
            "route":{"principal":"reserved:example-chat-views","surface":"management"},
            "frame":frame,"reply":reply}));
    }

    assert_eq!(
        read(
            store,
            Some(&caller("occipital")),
            modules(),
            params(projectless_session)
        )
        .await
        .unwrap_err()
        .code,
        "occipital_required"
    );
    let ambiguous = async {
        let mut entries = modules().await?;
        entries
            .push(json!({"module_id":"other-app","capabilities":{"provides":["app-server/v1"]}}));
        Ok::<_, ()>(entries)
    };
    assert_eq!(
        read(
            store,
            Some(&principal),
            ambiguous,
            params(projectless_session)
        )
        .await
        .unwrap_err()
        .code,
        "occipital_required"
    );
    let mut unknown_member = params(projectless_session);
    unknown_member["project_id"] = json!("ignored?");
    assert_eq!(
        read(store, Some(&principal), modules(), unknown_member)
            .await
            .unwrap_err()
            .code,
        "invalid_params"
    );
    assert_eq!(
        read(
            store,
            Some(&principal),
            async { Err("catalog unavailable") },
            params(projectless_session)
        )
        .await
        .unwrap_err()
        .code,
        "session_store_unavailable"
    );

    let mut pending = store
        .quick_session_for_chat("broca", "broca", projectless_session)
        .unwrap()
        .unwrap();
    pending.id = "qs_pending_folder_lookup".into();
    pending.session = "quick-session-pending-folder-lookup".into();
    pending.scope = "pending-folder-lookup-scope".into();
    pending.open_request_key = "open-pending-folder-lookup".into();
    assert!(store.reserve_quick_session(&pending, "pending").unwrap());
    assert_eq!(
        read(store, Some(&principal), modules(), params(&pending.session))
            .await
            .unwrap_err()
            .code,
        "session_unknown"
    );

    store
        .begin_quick_session_delete("delete-folder-lookup", "qs_open-without-project")
        .unwrap();
    assert_eq!(
        read(
            store,
            Some(&principal),
            modules(),
            params(projectless_session)
        )
        .await
        .unwrap_err()
        .code,
        "session_unknown"
    );
    json!(samples)
}
