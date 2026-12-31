use super::*;

fn params(id: &str, key: &str, title: Value) -> Value {
    json!({"id":id,"request_key":key,"title":title})
}

pub(super) async fn samples(
    module: &mut ModuleHarness,
    paired: RouteHandle,
    label: &Value,
    service: &Service,
    deleting: Value,
) -> Value {
    let watch = module
        .send_request(
            paired,
            json!({"method":WATCH,"params":{}}).to_string().into_bytes(),
        )
        .await;
    let baseline = watch_event(module, watch).await;
    let (_, mut other_watch) = service.subscribe().unwrap();

    let request = params("qs_code", "rename-code", json!("  Review the release  "));
    let renamed = exchange(module, paired, label, RENAME, request.clone()).await;
    let row = &renamed["reply"]["result"]["session"];
    assert_eq!(row["title"], "Review the release", "{renamed}");
    assert_eq!(row["title_by"], "person");
    assert_eq!(row["auto_title"], "Hello");
    let notice = module
        .observed_frames()
        .iter()
        .filter(|frame| frame.header.corr == watch && frame.header.ty == FrameType::StreamData)
        .nth(1)
        .map(|frame| serde_json::from_slice::<Value>(&frame.body).unwrap());
    let notice = match notice {
        Some(notice) => notice,
        None => watch_event(module, watch).await,
    };
    let version = baseline["version"].as_i64().unwrap() + 1;
    assert_eq!(notice, json!({"version":version,"changed":["qs_code"]}));
    assert_eq!(watch::notice(other_watch.try_recv().unwrap()), notice);
    module.cancel_request(paired, watch).await;
    let _ = module.read_reply(paired, watch).await;

    let replayed = exchange(module, paired, label, RENAME, request).await;
    assert_eq!(renamed, replayed);
    let unchanged = exchange(
        module,
        paired,
        label,
        RENAME,
        params(
            "qs_code",
            "rename-code-unchanged",
            json!("Review the release"),
        ),
    )
    .await;
    assert_eq!(unchanged["reply"]["result"], json!({"session":row}));
    assert_eq!(service.store.quick_session_version().unwrap(), version);
    assert!(matches!(
        other_watch.try_recv(),
        Err(tokio::sync::broadcast::error::TryRecvError::Empty)
    ));

    let listed = exchange(
        module,
        paired,
        label,
        LIST,
        json!({"project_id":"proj_example"}),
    )
    .await;
    assert!(listed["reply"]["result"]["sessions"]
        .as_array()
        .unwrap()
        .contains(row));
    let opened = exchange(module, paired, label, OPEN, open(SESSION_CODE)).await;
    assert_eq!(opened["reply"]["result"]["session"], *row);

    let reset = exchange(
        module,
        paired,
        label,
        RENAME,
        params("qs_code", "rename-code-reset", Value::Null),
    )
    .await;
    let automatic = &reset["reply"]["result"]["session"];
    assert_eq!(automatic["title"], "Hello");
    assert!(automatic.get("title_by").is_none());
    assert!(automatic.get("auto_title").is_none());
    assert_eq!(
        watch::notice(other_watch.try_recv().unwrap()),
        json!({"version":version+1,"changed":["qs_code"]})
    );

    let too_long = exchange(
        module,
        paired,
        label,
        RENAME,
        params("qs_code", "rename-code-too-long", json!("字".repeat(121))),
    )
    .await;
    assert_eq!(too_long["reply"]["code"], "invalid_params");
    assert_eq!(too_long["reply"]["detail"]["field"], "title");
    json!({"renamed":renamed,"replayed":replayed,"list":listed,"notice":notice,
        "reset":reset,"too_long":too_long,"deleting":deleting})
}

#[tokio::test]
async fn rename_request_key_returns_the_current_row_after_reopening_without_retaining_a_title() {
    use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests};

    let fixture = Fixture::default();
    let (handler, root) = initialized_handler_at();
    let state = handler.state().unwrap();
    let catalog = install_session_catalog(&state, &root).await;
    let quick = service(&state);
    quick
        .open(open(SESSION_CHAT), &fixture, Some(&catalog))
        .await
        .unwrap();
    let name = "字𐐷".repeat(60);
    let request = params("qs_chat", "rename-first", json!(format!(" {name}\u{3000}")));
    let renamed = quick.rename(request.clone(), &fixture).await.unwrap();
    assert_eq!(renamed["session"]["title"], name);
    drop(catalog);
    drop(state);
    drop(handler);

    let descriptor = dev_descriptor(
        "route-bind-scope-test",
        root.join("store.sqlite").to_string_lossy(),
    );
    let quick = Service::new(Arc::new(open_migrated_for_tests(&descriptor).unwrap()));
    assert_eq!(
        quick.listed("qs_chat", &fixture).unwrap(),
        renamed["session"]
    );
    assert_eq!(
        quick
            .claim("rename-first", RENAME, &request)
            .unwrap()
            .unwrap()
            .unwrap(),
        json!({"id":"qs_chat"})
    );

    let model = json!({"provider":"example","model":"second-model"});
    quick
        .set_model(json!({"id":"qs_chat","model":model}), &fixture)
        .await
        .unwrap();
    let after_model = quick.listed("qs_chat", &fixture).unwrap();
    assert_eq!(after_model["model"], model);
    assert_eq!(after_model["title"], name);
    let newer = quick
        .rename(
            params("qs_chat", "rename-newer", json!("A later title")),
            &fixture,
        )
        .await
        .unwrap();
    assert_eq!(
        quick.rename(request.clone(), &fixture).await.unwrap(),
        newer
    );

    let different = quick
        .rename(params("qs_chat", "rename-first", Value::Null), &fixture)
        .await;
    assert_eq!(different.unwrap_err().code, "request_key_reused");
    let cross_operation = quick
        .delete(
            json!({"id":"qs_chat","request_key":"rename-first"}),
            &fixture,
        )
        .await;
    assert_eq!(cross_operation.unwrap_err().code, "request_key_reused");
    assert_eq!(quick.listed("qs_chat", &fixture).unwrap(), newer["session"]);

    // An unchanged rename may save its receipt, but must not even update the session row.
    quick
        .store
        .with_board_write_for_test(|conn| {
            conn.execute_batch(
                "CREATE TRIGGER forbid_title_update BEFORE UPDATE OF person_title ON quick_sessions
         BEGIN SELECT RAISE(ABORT, 'unchanged title was written'); END;",
            )
        })
        .unwrap();
    let unchanged = params("qs_chat", "rename-unchanged", json!("A later title"));
    assert_eq!(quick.rename(unchanged, &fixture).await.unwrap(), newer);
    fixture
        .erase_samples
        .lock()
        .unwrap()
        .push_back(EraseSample(ERASED));
    quick
        .delete(
            json!({"id":"qs_chat","request_key":"delete-renamed"}),
            &fixture,
        )
        .await
        .unwrap();
    quick.cleanup_delete("qs_chat", &fixture).await;
    assert_eq!(
        quick.rename(request, &fixture).await.unwrap_err().code,
        "session_unknown"
    );
}

#[tokio::test]
async fn rename_refuses_missing_titles_control_characters_and_each_kind_of_line_break() {
    let (handler, _) = initialized_handler_at();
    let state = handler.state().unwrap();
    let quick = service(&state);
    let fixture = Fixture::default();
    let invalid = [
        json!(" "),
        json!(17),
        json!("\nLeading"),
        json!("Trailing\r"),
        json!("a\tb"),
        json!("a\u{0085}b"),
        json!("a\u{2028}b"),
        json!("a\u{2029}b"),
        json!("a\u{007f}b"),
    ];
    for (i, title) in invalid.into_iter().enumerate() {
        let error = quick
            .rename(params("qs_gone", &format!("bad-{i}"), title), &fixture)
            .await
            .unwrap_err();
        assert_eq!(error.code, "invalid_params", "case {i}");
        assert_eq!(error.detail.unwrap()["field"], "title", "case {i}");
    }
    let error = quick
        .rename(
            json!({"id":"qs_gone","request_key":"missing-title"}),
            &fixture,
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, "invalid_params");
    assert_eq!(error.detail.unwrap()["field"], "title");
    let error = quick
        .rename(params("qs_gone", "unknown-id", json!("Valid")), &fixture)
        .await
        .unwrap_err();
    assert_eq!(error.code, "session_unknown");
}
