use super::*;

fn notes(fixture: &Fixture, n: usize) -> FrozenProject {
    let mut project = fixture.project(n, "pi", false);
    project.head = None;
    project
}

#[tokio::test]
async fn resumes_and_retries_the_only_knowledge_row_after_reopening_the_store() {
    let pause = Arc::new(Semaphore::new(0));
    let refuse = AtomicBool::new(true);
    let fixture = Fixture::new(
        move |req| {
            assert_eq!(req.call, OwnerCall::Knowledge);
            assert!(req.pick.is_none());
            if refuse.swap(false, Ordering::SeqCst) {
                return stop("store_unavailable", Value::Null);
            }
            None
        },
        Some(pause.clone()),
    );
    fixture.start(vec![notes(&fixture, 0)]);
    {
        let driver = fixture.driver();
        tokio::select! {
            result = driver.run(RUN) => panic!("driver ended before the checkpoint: {result:?}"),
            entered = fixture.owners.entered.acquire() => entered.unwrap().forget(),
        }
    }
    let fixture = fixture.reopen();
    assert_eq!(
        fixture.store.running_import_id().unwrap().as_deref(),
        Some(RUN)
    );
    let run = fixture.run();
    assert_eq!(run.rows.len(), 1);
    let row = &run.rows[0];
    assert_eq!(row.state, ImportRowState::Running);
    assert_eq!(row.calls["knowledge"].reply, None);

    pause.add_permits(2);
    let driver = fixture.driver();
    driver.run(RUN).await.unwrap();
    let stopped = fixture.run();
    assert_eq!(stopped.state, ImportRunState::Stopped);
    assert_eq!(
        stopped.rows[0].failure.as_ref().unwrap().message,
        "The project's memories and notes couldn't be brought over."
    );
    assert_eq!(fixture.notice(1).unwrap(), "The memories and notes of your projects couldn’t be brought over. See in the import what stopped it, and try again.");
    retry_row(
        &fixture.store,
        RUN,
        &row.row_id,
        None,
        None,
        fixture.clock.now_ms(),
    )
    .unwrap()
    .unwrap();
    driver.run(RUN).await.unwrap();
    let done = fixture.run();
    assert_eq!(done.state, ImportRunState::Done);
    assert_eq!(done.rows[0].state, ImportRowState::Done);
    assert_eq!(done.rows[0].attempt, row.attempt);
    assert!(fixture.relay.sends.lock().unwrap().is_empty());
    let calls = fixture.owners.calls.lock().unwrap();
    assert_eq!(calls.len(), 3);
    assert_eq!(calls[0].2, calls[1].2);
    assert_eq!(calls[0].2, calls[2].2);
    assert_eq!([calls[0].3, calls[1].3, calls[2].3], [false, true, true]);
}

#[tokio::test]
async fn knowledge_only_notices_count_projects_when_several_are_selected() {
    for (number_failed, expected_state, notice) in [
        (0, ImportRunState::Done, "The memories and notes of your projects are here. Every Fonso of these projects can use these memories and notes."),
        (1, ImportRunState::Stopped, "The memories and notes of 1 of 2 projects came over. See in the import what stopped the others, and try them again."),
    ] {
        let fixture = Fixture::new(
            move |req| {
                assert_eq!(req.call, OwnerCall::Knowledge);
                if number_failed != 0 && req.row.project_id == "project-0" {
                    return stop("not_found", Value::Null);
                }
                None
            },
            None,
        );
        fixture.start(vec![notes(&fixture, 0), notes(&fixture, 1)]);
        fixture.driver().run(RUN).await.unwrap();
        assert_eq!(fixture.run().state, expected_state);
        assert_eq!(fixture.notice(1).as_deref(), Some(notice));
        assert!(fixture.relay.sends.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn an_import_that_ends_mixed_counts_the_chats_and_names_the_rest() {
    let fixture = Fixture::new(
        |req| match (req.call, req.row.project_id.as_str()) {
            // Its chat waits for the project, so only the chat is counted.
            (OwnerCall::Knowledge, "project-1") => stop("not_found", Value::Null),
            (OwnerCall::Knowledge, "project-2") => stop("store_unavailable", Value::Null),
            _ => None,
        },
        None,
    );
    fixture.start(vec![
        fixture.project(0, "opencode2", true),
        fixture.project(1, "opencode2", false),
        notes(&fixture, 2),
    ]);
    fixture.driver().run(RUN).await.unwrap();
    assert_eq!(
        fixture.notice(1).as_deref(),
        Some(
            "2 of 3 chats came over. The memories and notes of one project couldn’t be brought over. See in the import what stopped the others, and try them again. A long chat can take a few minutes to show all its messages."
        )
    );
}
