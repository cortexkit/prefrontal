#[cfg(feature = "test-support")]
#[test]
#[ignore = "requires WORK_PROMPT_COPY pointing to a disposable live-store clone"]
fn work_prompt_parked_answer_live_copy_profile() {
    let path = std::path::PathBuf::from(std::env::var("WORK_PROMPT_COPY").unwrap())
        .canonicalize()
        .unwrap();
    assert!(path.components().any(|part| part.as_os_str() == "scratch"));
    let store = std::sync::Arc::new(
        prefrontal_core_store::open_production_copy(
            path.to_string_lossy(),
            prefrontal_core_store::AlfonsoCoreStore::open_store_copy_unmigrated_for_timing,
        )
        .unwrap(),
    );
    let id = std::env::var("WORK_PROMPT_ASK").unwrap();
    let ask = store.get(&id).unwrap().unwrap();
    let item = store
        .work_item_for_execution(ask.task_id.as_deref().unwrap())
        .unwrap()
        .unwrap();
    let answer = ask.answer.clone().unwrap();
    let caller = ask.parent_session_id.clone().unwrap();
    let connection = rusqlite::Connection::open(&path).unwrap();
    // Recreate the held question's unanswered state only on the disposable clone.
    connection.execute("UPDATE ask_requests SET answer=NULL,answered_at=NULL,consumed_at=NULL,answered_revision=NULL,resolution_at=NULL,resolution=NULL WHERE request_id=?1", [&id]).unwrap();
    connection
        .execute(
            "UPDATE held_worker_ask SET state='held' WHERE request_id=?1",
            [&id],
        )
        .unwrap();
    connection.execute("UPDATE manager_task SET task_state='running',status_snapshot='running',finalized_at=NULL,completed_at=NULL,started_at=?2 WHERE background_task_id=?1", rusqlite::params![ask.task_id,ask.asked_at-1]).unwrap();
    eprintln!("work-prompt phase=parked-answer");
    let started = std::time::Instant::now();
    let preflight = dispatch(
        "prompt_campaign",
        json!({"taskID":item,"callerSession":caller,"prompt":answer}),
        &store,
        None,
    )
    .unwrap();
    assert_eq!(preflight["handled"], false);
    let reply = dispatch(
        "persist_answer",
        json!({"requestID":id,"answer":answer,"callerSession":caller,"answeredBy":caller}),
        &store,
        None,
    )
    .unwrap();
    eprintln!(
        "work-prompt parked-answer elapsed_us={} ok={}",
        started.elapsed().as_micros(),
        reply["ok"]
    );
    assert_eq!(reply["ok"], true, "{reply}");
    assert_eq!(reply["alreadyAnswered"], false, "{reply}");
}
