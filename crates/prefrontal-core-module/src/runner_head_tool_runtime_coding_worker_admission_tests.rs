use super::*;

#[tokio::test]
async fn coding_worker_admission_workspace_head_work_refused_but_research_admitted() {
    let f = Fixture::new(&["work", "athena", "sidekick"]).await;
    f.state.store.with_board_write_for_test(|conn| conn.execute(
        "UPDATE agent SET role='workspace_head', project_id=NULL, workspace_id='test-workspace' WHERE agent_id=?1",
        [&f.agent_id],
    )).unwrap();
    let mut module = ModuleHarness::start(|_| f.handler.clone(), std::iter::empty()).await;
    let route = f.bind(&mut module, 971).await;
    let draft = f.head.route_origin_path.join("draft.md");
    for args in [
        json!({"action":"run", "title":"Write a patch", "prompt":"Implement the change", "iq":65}),
        json!({"action":"spec", "draft":draft}),
        json!({"action":"spec", "id":"ct_previous"}),
    ] {
        let (text, is_error, code) = call(&mut module, route, "work", args.clone()).await;
        assert!(is_error, "{args}: {text}");
        assert_eq!(code, "workspace_head_no_coding_workers", "{args}: {text}");
    }

    let (text, is_error, _) = call(
        &mut module,
        route,
        "athena",
        json!({
            "action":"start", "prompt":"Review the head tools."
        }),
    )
    .await;
    assert!(!is_error && text.starts_with("Consult ct_"), "{text}");
    let (text, is_error, _) = call(
        &mut module,
        route,
        "sidekick",
        json!({
            "tasks":[{"explore":"Where do the head tools live?"}], "background":true
        }),
    )
    .await;
    assert!(!is_error && text.contains("sk_"), "{text}");
    module.shutdown().await;
}
