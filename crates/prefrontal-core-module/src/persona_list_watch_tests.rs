async fn persona_watch_read(rig: &mut Rig, caller: RouteHandle) -> Value {
    rig.read(caller, WatchOp::PersonaList.read_method(), json!({}))
        .await
        .unwrap()
}

async fn persona_watch_delete(rig: &mut Rig, caller: RouteHandle, digest: &Value) {
    rig.read(
        caller,
        prefrontal_core_module::persona_authoring::DELETE,
        json!({"request_key":"delete-watch-persona", "digest":digest}),
    )
    .await
    .unwrap();
}

async fn persona_watch_assert_change(rig: &mut Rig, caller: RouteHandle, corr: u64) -> Value {
    let frame = rig.next(caller, corr).await.notice();
    let read = persona_watch_read(rig, caller).await;
    assert_snapshot(&frame, &read);
    rig.quiet(caller, corr, Duration::from_millis(1150)).await;
    read
}

#[tokio::test]
async fn persona_list_watch_tracks_save_renewal_delete_and_applied_install() {
    use prefrontal_core_module::persona_authoring::SAVE;
    use prefrontal_core_module::persona_selection_test_support::{catalog_fixture, package_pin};

    const BASE: &str = "@example/persona-maps";
    let mut rig = Rig::new().await;
    let state = rig.state();
    let catalog = catalog_fixture(&state.manager, &rig.root);
    let root = rig.root.clone();
    let pin = |version: &str| {
        package_pin(
            &root,
            json!({"schema":"ck-package/v1", "kind":"persona", "name":BASE, "version":version,
                "summary":"Read maps.", "license":"MIT", "source":"https://example.test/personas",
                "requires":{"capabilities":[], "packages":{}},
                "body":{"prompt":"PROMPT.md", "capabilities":[], "skills":[], "flows":[], "options":[]}}),
            None,
            &format!("Read the map using guide {version}.\n"),
            true,
        )
    };
    catalog.publish(3, &[pin("1.0.0")]).await;

    let desktop = rig.desktop(197).await;
    let phone = rig.phone(198).await;
    let corr = rig.send(desktop, WatchOp::PersonaList.method(), json!({})).await;
    assert_snapshot(&rig.next(desktop, corr).await.notice(), &json!({"personas":[]}));

    let first = rig.read(phone, SAVE, json!({"request_key":"save-watch-persona", "slug":"trail-guide",
        "extends":BASE, "title":"Trail guide", "summary":"Plan a walk.", "prompt":"Mark the trail.\n",
        "capabilities":[], "skills":[], "flows":[], "options":[]})).await.unwrap();
    let saved = persona_watch_assert_change(&mut rig, desktop, corr).await;
    assert_eq!(saved["personas"][0]["digest"], first["digest"]);

    catalog.publish(4, &[pin("1.1.0")]).await;
    {
        let following = state.manager.follow_catalog_plan_changes(&catalog.consumer);
        tokio::pin!(following);
        assert!(futures_util::poll!(following).is_pending());
    }
    let renewed = persona_watch_assert_change(&mut rig, desktop, corr).await;
    let rows = renewed["personas"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    let latest = rows.iter().find(|row| row["latest"] == true).unwrap();
    assert_eq!(latest["renewed"], true);
    assert_eq!(latest["version"], 2);

    persona_watch_delete(&mut rig, phone, &first["digest"]).await;
    let deleted = persona_watch_assert_change(&mut rig, desktop, corr).await;
    assert_eq!(deleted["personas"], json!([latest]));

    // A major base update changes the list before anyone edits the persona.
    catalog.publish(5, &[pin("2.0.0")]).await;
    let updated = persona_watch_assert_change(&mut rig, desktop, corr).await;
    assert_eq!(updated["personas"][0]["update"], json!({
        "package":BASE, "from":"1.1.0", "to":"2.0.0", "reason":"major_version"
    }));

    let slot = latest["slot"].as_str().unwrap();
    state.store.set_quick_session_personas([slot, "@example/persona-other", "@example/persona-other"]).unwrap();
    let used = persona_watch_assert_change(&mut rig, desktop, corr).await;
    assert_eq!(used["personas"][0]["used_by"]["slots"], json!([{"slot":0, "version":2}]));

    rig.cancel(desktop, corr).await;
    assert!(matches!(rig.next(desktop, corr).await, Reply::End));
    rig.module.shutdown().await;
}

fn seed_persona_watch_vector(rig: &Rig, slug: &str, lineage: &str, summary: String) -> String {
    use prefrontal_base::{catalog_blob::BlobCache, persona::private};
    use prefrontal_core_module::persona_selection_test_support::private_persona_layer;

    // Keep lineage IDs and timestamps fixed so the recorded digests match the wire bytes.
    let layer = private::AuthoredLayer {
        slug: slug.into(),
        title: "Trail guide".into(),
        summary,
        ..private_persona_layer("Mark the trail.\n", None)
    };
    let bytes = private::compile(
        &layer,
        &Default::default(),
        &BlobCache::for_database(&rig.root.join("store.sqlite")),
    )
    .unwrap();
    let name = bytes.checked_package().unwrap().name;
    rig.state()
        .store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "INSERT INTO private_persona_lineage (id,name,high_water) VALUES (?1,?2,1)",
                [lineage, &name],
            )?;
            conn.execute(
                "INSERT INTO private_persona (digest,name,package_json,lineage,version,message_tool_snapshot_json,created_at_ms,updated_at_ms)
                 VALUES (?1,?2,?3,?4,1,'{}',1000,1000)",
                rusqlite::params![bytes.digest, name, bytes.package_json, lineage],
            )
        })
        .unwrap();
    bytes.digest
}

#[tokio::test]
async fn persona_list_watch_snapshot_and_hint_vectors() {
    let op = WatchOp::PersonaList;
    for (case, summary) in [
        ("snapshot", "Plan a walk.".into()),
        ("hint", "x".repeat(NOTICE_BOUND + 1)),
    ] {
        let mut rig = Rig::new().await;
        let digest = seed_persona_watch_vector(&rig, "trail-guide", "01".repeat(16).as_str(), summary);
        let desktop = rig.desktop(197).await;
        let read = persona_watch_read(&mut rig, desktop).await;
        let corr = rig.send(desktop, op.method(), json!({})).await;
        let Reply::Notice(initial, bytes) = rig.next(desktop, corr).await else {
            panic!("expected a persona watch frame");
        };
        if case == "hint" {
            assert_hint(&bytes, &read);
        } else {
            assert_eq!(bytes, encoded_snapshot(&read));
        }

        seed_persona_watch_vector(&rig, "ridge-guide", "02".repeat(16).as_str(), "Find a safe route.".into());
        let Reply::Notice(changed, bytes) = rig.next(desktop, corr).await else {
            panic!("expected a changed persona watch frame");
        };
        let fresh = persona_watch_read(&mut rig, desktop).await;
        assert_ne!(initial["digest"], changed["digest"]);
        let request = json!({"method":op.method(), "params":{}});
        let sample = if case == "hint" {
            assert_hint(&bytes, &fresh);
            json!({"request":request, "readBytes":encode(&read).len(), "hint":initial,
                "changedReadBytes":encode(&fresh).len(), "changedHint":changed})
        } else {
            assert_eq!(bytes, encoded_snapshot(&fresh));
            json!({"request":request, "read":read, "snapshot":initial, "changedRead":fresh, "changed":changed})
        };
        app_vector(op, case, sample);

        rig.state().store.with_board_write_for_test(|conn| {
            conn.execute("UPDATE private_persona SET updated_at_ms=updated_at_ms WHERE digest=?1", [&digest])
        }).unwrap();
        rig.quiet(desktop, corr, Duration::from_millis(1150)).await;

        rig.cancel(desktop, corr).await;
        assert!(matches!(rig.next(desktop, corr).await, Reply::End));
        rig.module.shutdown().await;
    }
}

#[tokio::test]
async fn persona_list_watch_refusal_vector_matches_read() {
    let mut rig = Rig::new().await;
    let caller = rig.spoofed_phone(197).await;
    let op = WatchOp::PersonaList;
    let mut refusals = Vec::new();
    for method in [op.read_method(), op.method()] {
        let corr = rig.send(caller, method, json!({})).await;
        let frame = rig.next_frame_within(caller, corr, FRAME_WAIT).await.unwrap();
        assert_eq!(frame.header.ty, FrameType::Error);
        refusals.push(serde_json::from_slice::<Value>(&frame.body).unwrap());
    }
    assert_eq!(refusals[0], refusals[1]);
    assert_eq!(refusals[1]["code"], "caller_not_admitted");
    app_vector(op, "refused", json!({
        "request":{"method":op.method(), "params":{}}, "error":refusals[1],
    }));
    rig.module.shutdown().await;
}
