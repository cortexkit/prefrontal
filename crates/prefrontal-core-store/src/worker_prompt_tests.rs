use super::*;

fn store() -> (crate::ScratchDir, AlfonsoCoreStore) {
    let scratch = crate::ScratchDir::new("worker-prompt");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "worker-prompt",
        scratch.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    store
        .with_conn(|conn| {
            conn.execute_batch(
                "INSERT INTO manager_task(background_task_id,description,substrate,task_state,status_snapshot,
                   time_created,time_updated,prompt,initial_prompt_json)
                 VALUES('worker','worker','broca','error','error',1,1,'brief','{}')",
            )
        })
        .unwrap();
    (scratch, store)
}

#[test]
fn prompts_keep_their_order_and_what_became_of_their_send() {
    let (_scratch, store) = store();
    for (key, body, at) in [
        ("late", "second", 20),
        ("early", "first", 10),
        ("early", "a repeated call", 30),
        ("paused", "third", 40),
    ] {
        store.record_worker_prompt("worker", key, body, at).unwrap();
    }
    store
        .record_worker_prompt("no-such-task", "key", "text", 1)
        .unwrap();
    // A settled send is deleted after an hour and leaves only its tombstone.
    store
        .with_conn(|conn| {
            conn.execute_batch(
                "INSERT INTO effect_intent(effect_id,task_id,effect_type,owner_provider,intent_epoch,payload_json,status,created_at,settled_at)
                 VALUES('early','worker','prompt_session','p',0,'{}','completed',10,11),
                       ('late','worker','prompt_session','p',0,'{}','terminal',20,21);
                 DELETE FROM effect_intent WHERE effect_id='early';
                 INSERT INTO manager_task_pause(background_task_id,paused_by,paused_at,reason)
                 VALUES('worker','head',35,'hold');
                 INSERT INTO manager_task_pause_message(background_task_id,message_key,body,created_at)
                 VALUES('worker','paused','third',40);",
            )
        })
        .unwrap();
    let rows = |store: &AlfonsoCoreStore| {
        store
            .worker_prompts("worker")
            .unwrap()
            .into_iter()
            .map(|prompt| (prompt.body, prompt.send_status, prompt.waits_for_resume))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        rows(&store),
        [
            ("first".into(), Some("completed".into()), false),
            ("second".into(), Some("terminal".into()), false),
            ("third".into(), None, true),
        ]
    );
    store
        .with_conn(|conn| conn.execute("UPDATE manager_task_pause SET resumed_at=50", []))
        .unwrap();
    assert_eq!(rows(&store)[2], ("third".into(), None, false));
}

#[test]
fn a_draft_counts_once_its_send_or_its_place_in_the_queue_is_on_record() {
    use prefrontal_core::effects::store::EffectStore;
    use prefrontal_core::effects::types::RecordIntentInput;

    let (_scratch, store) = store();
    for (key, at) in [("checked", 10), ("sent", 20), ("queued", 30)] {
        store.draft_worker_prompt("worker", key, key, at).unwrap();
    }
    assert!(store.worker_prompts("worker").unwrap().is_empty());
    store
        .record_intent(
            &RecordIntentInput {
                effect_id: "sent".into(),
                task_id: Some("worker".into()),
                effect_type: "prompt_session".into(),
                target_session: None,
                owner_provider: "p".into(),
                intent_epoch: 0,
                transport: None,
                payload_json: "{}".into(),
                reconcile_deadline: None,
            },
            40,
        )
        .unwrap();
    store
        .with_conn(|conn| {
            conn.execute(
                "INSERT INTO manager_task_pause(background_task_id,paused_by,paused_at,reason)
                 VALUES('worker','head',35,'hold')",
                [],
            )
        })
        .unwrap();
    assert!(store
        .queue_paused_task_message("worker", "queued", "queued", 50)
        .unwrap());
    assert_eq!(
        store
            .worker_prompts("worker")
            .unwrap()
            .into_iter()
            .map(|prompt| (prompt.body, prompt.sent_at_ms))
            .collect::<Vec<_>>(),
        [("sent".into(), 20), ("queued".into(), 30)]
    );
}

#[test]
fn prompts_go_when_the_workers_instructions_are_deleted() {
    let (_scratch, store) = store();
    store
        .record_worker_prompt("worker", "key", "text", 1)
        .unwrap();
    let after = |sql: &str| {
        store.with_conn(|conn| conn.execute(sql, [])).unwrap();
        store.worker_prompts("worker").unwrap().len()
    };
    assert_eq!(after("UPDATE manager_task SET prompt=NULL"), 1);
    // Moving the instructions to the archive doesn't delete them.
    assert_eq!(
        after(
            "UPDATE manager_task SET initial_prompt_json=NULL,initial_prompt_archive_sha256='hash'"
        ),
        1
    );
    assert_eq!(
        after("UPDATE manager_task SET initial_prompt_archive_sha256=NULL"),
        0
    );
}

#[test]
fn answers_leave_out_permissions_and_unanswered_questions_but_not_unread_answers() {
    let (_scratch, store) = store();
    store
        .with_conn(|conn| {
            conn.execute_batch(
                "INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,task_id,question,asked_at,answered_at,canceled_at,answer,purpose)
                 VALUES('b','parent_session','s','worker','Second?',5,30,NULL,'Two.','general'),
                       ('a','parent_session','s','worker','First?',1,20,NULL,'One.','general'),
                       ('c','parent_session','s','worker','May I?',1,25,NULL,'allow','tool_permission'),
                       ('d','parent_session','s','worker','Third?',1,26,27,'Three.','general'),
                       ('f','parent_session','s','worker','Withdrawn?',1,NULL,27,NULL,'general');
                 INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,task_id,question,asked_at)
                 VALUES('e','parent_session','s','worker','Open?',40);",
            )
        })
        .unwrap();
    assert_eq!(
        store.worker_answers("worker").unwrap(),
        [
            (20, "First?", "One."),
            (26, "Third?", "Three."),
            (30, "Second?", "Two."),
        ]
        .map(|(at, question, answer)| {
            WorkerAnswer {
                answered_at_ms: at,
                question: question.into(),
                answer: answer.into(),
            }
        })
    );
}
