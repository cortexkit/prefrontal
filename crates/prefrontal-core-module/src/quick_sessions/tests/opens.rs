//! What a repeated `session.open` answers, and what becomes of an open that
//! nobody repeats.
use super::*;

/// What the store keeps for the request `key`.
fn kept(state: &CoreState, key: &str, request: &Value) -> RequestState {
    let digest = prefrontal_base::fetch_plan::plan::jcs_digest(request).unwrap();
    let store = &state.store;
    store
        .claim_quick_session_request(key, OPEN, &digest)
        .unwrap()
}

#[tokio::test]
async fn a_repeated_open_shows_the_session_as_the_list_does_and_nothing_after_its_deletion() {
    let (handler, root) = initialized_handler_at();
    let state = handler.state().unwrap();
    let catalog = install_session_catalog(&state, &root).await;
    let service = service(&state);
    let fixture = Fixture::default();
    let request = open(SESSION_CHAT);
    let opened = service
        .open(request.clone(), &fixture, Some(&catalog))
        .await
        .unwrap();
    assert_eq!(opened["session"]["title"], "Hello");
    // The receipt outlives the session, so it keeps nothing that a person wrote.
    let RequestState::Replay(receipt) = kept(&state, "open-chat", &request) else {
        panic!("the open has a receipt");
    };
    assert_eq!(receipt, r#"{"Ok":{"id":"qs_chat"}}"#);

    let second = json!({"provider":"example","model":"second-model"});
    service
        .set_model(json!({"id":"qs_chat","model":second}), &fixture)
        .await
        .unwrap();
    let repeated = service.open(request.clone(), &fixture, None).await.unwrap();
    assert_eq!(repeated["session"]["model"], second);
    assert_eq!(
        service.list(json!({}), &fixture).unwrap(),
        json!({"sessions":[repeated["session"]]})
    );

    fixture
        .erase_samples
        .lock()
        .unwrap()
        .push_back(EraseSample(ERASED));
    service
        .delete(
            json!({"request_key":"delete-chat","id":"qs_chat"}),
            &fixture,
        )
        .await
        .unwrap();
    let hidden = service.open(request.clone(), &fixture, None).await;
    assert_eq!(hidden.unwrap_err().code, "session_unknown");
    service.cleanup_delete("qs_chat", &fixture).await;
    let gone = service.open(request, &fixture, None).await;
    assert_eq!(gone.unwrap_err().code, "session_unknown");
    assert_eq!(fixture.sent.lock().unwrap().len(), 1);
}

/// A session without a project whose runner answered the first send to nobody.
struct Lost {
    state: Arc<CoreState>,
    fixture: Fixture,
    folder: PathBuf,
}

impl Lost {
    async fn new(fates: impl IntoIterator<Item = SendFate>) -> Self {
        Self::start(fates, false).await.0
    }

    async fn start(fates: impl IntoIterator<Item = SendFate>, picked: bool) -> (Self, Value) {
        let (handler, root) = initialized_handler_at();
        let state = handler.state().unwrap();
        let catalog = install_session_catalog(&state, &root).await;
        let fixture = Fixture {
            lose_first_reply: true.into(),
            fates: Mutex::new(fates.into_iter().collect()),
            ..Default::default()
        };
        let request = if picked {
            let path = root.join("picked");
            std::fs::create_dir(&path).unwrap();
            picked_request("lost", &path)
        } else {
            without_project("lost")
        };
        let opened = service(&state)
            .open(request.clone(), &fixture, Some(&catalog))
            .await;
        assert_eq!(opened.unwrap_err().code, OPEN_UNCONFIRMED);
        let row = state.store.pending_quick_session_open("lost").unwrap();
        let folder = PathBuf::from(row.unwrap().folder);
        assert!(folder.is_dir());
        (
            Self {
                state,
                fixture,
                folder,
            },
            request,
        )
    }

    /// Settle it as the next process does at its start.
    async fn settle(&self) {
        let next = Service::new(Arc::clone(&self.state.store));
        next.settle_open("lost", &self.fixture).await;
    }

    fn pending(&self) -> bool {
        let row = self.state.store.pending_quick_session_open("lost");
        row.unwrap().is_some()
    }

    fn sends(&self) -> usize {
        self.fixture.sent.lock().unwrap().len()
    }
}

#[tokio::test]
async fn final_unknown_send_quick_open_is_cached_and_a_different_request_opens() {
    let (handler, root) = initialized_handler_at();
    let state = handler.state().unwrap();
    let catalog = install_session_catalog(&state, &root).await;
    let quick = service(&state);
    let fixture = Fixture {
        first_send_error: Mutex::new(Some(FirstSendError::FinalUnknown)),
        ..Default::default()
    };
    let request = without_project("uncertain");
    let first = quick
        .open(request.clone(), &fixture, Some(&catalog))
        .await
        .unwrap_err();
    assert_eq!(first.code, OPEN_UNCONFIRMED);
    assert_eq!(first.detail, Some(json!({"id":"qs_uncertain"})));
    let next = Service::new(Arc::clone(&state.store));
    let again = next
        .open(request, &fixture, Some(&catalog))
        .await
        .unwrap_err();
    assert_eq!(encoded_reply(&Err(first)), encoded_reply(&Err(again)));
    assert!(state
        .store
        .pending_quick_session_opens()
        .unwrap()
        .is_empty());
    assert_eq!(fixture.sent.lock().unwrap().len(), 1);
    let opened = next
        .open(without_project("different"), &fixture, Some(&catalog))
        .await
        .unwrap();
    assert_eq!(opened["session"]["id"], "qs_different");
    assert_eq!(fixture.sent.lock().unwrap().len(), 2);
}

#[tokio::test(start_paused = true)]
async fn final_unknown_send_quick_open_status_preserves_the_folder_until_deletion() {
    use prefrontal_base::llm_runner_consumer::first_send_probe::test_broca::FINAL_UNKNOWN_SEND_ERROR;
    let final_status = lost_opens::read_fate(Err(subc_client_rs::CallError::Module(
        serde_json::from_str(FINAL_UNKNOWN_SEND_ERROR).unwrap(),
    )));
    let (lost, request) = Lost::start([final_status], false).await;
    let file = lost.folder.join("work.txt");
    std::fs::write(&file, "keep until deletion").unwrap();
    tokio::time::timeout(Duration::from_secs(1), lost.settle())
        .await
        .unwrap();
    assert!(!lost.pending());
    assert!(file.is_file());
    let next = Service::new(Arc::clone(&lost.state.store));
    let reply = next
        .open(request.clone(), &lost.fixture, None)
        .await
        .unwrap_err();
    assert_eq!(reply.detail, Some(json!({"id":"qs_lost"})));
    lost.fixture
        .erase_samples
        .lock()
        .unwrap()
        .push_back(EraseSample(ERASED));
    assert_eq!(
        next.delete(
            json!({"id":"qs_lost","request_key":"delete-lost"}),
            &lost.fixture
        )
        .await
        .unwrap(),
        json!({"deleted":true})
    );
    next.cleanup_delete("qs_lost", &lost.fixture).await;
    assert!(!lost.folder.exists());
    let repeated = next.open(request, &lost.fixture, None).await.unwrap_err();
    assert_eq!(encoded_reply(&Err(reply)), encoded_reply(&Err(repeated)));
    assert_eq!(lost.sends(), 1);
}

#[tokio::test(start_paused = true)]
async fn unfinished_work_is_read_again_when_the_first_read_fails() {
    static DENIED: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let lost = Lost::new([]).await;
    let store = &lost.state.store;
    // Without a saved send nothing went out, so the open ends without a runner.
    store
        .with_board_write_for_test(|conn| {
            conn.execute("UPDATE quick_sessions SET first_send_json=NULL", [])
        })
        .unwrap();
    store.deny_sql_table_read("quick_sessions", &DENIED);
    resume_unfinished(&lost.state);
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert!(DENIED.load(std::sync::atomic::Ordering::SeqCst) > 0);

    // The store can be read again.
    store.deny_sql_table_read("no_such_table", &DENIED);
    assert!(lost.pending());
    tokio::time::sleep(Duration::from_secs(60)).await;
    assert!(!lost.pending());
}

#[tokio::test(start_paused = true)]
async fn a_lost_open_that_the_runner_took_is_listed_without_a_repeat() {
    // The runner answers only the third time.
    let lost = Lost::new([SendFate::Unknown, SendFate::NotTaken, SendFate::Taken]).await;
    lost.settle().await;
    let service = service(&lost.state);
    let listed = service.list(json!({}), &lost.fixture).unwrap();
    assert_eq!(listed["sessions"][0]["id"], "qs_lost", "{listed}");
    assert_eq!(lost.sends(), 1);
    // The app comes back after all, and later the person deletes the session.
    let repeated = service
        .open(without_project("lost"), &lost.fixture, None)
        .await
        .unwrap();
    assert_eq!(repeated["session"], listed["sessions"][0]);
    assert_eq!(lost.sends(), 1);
    lost.fixture
        .erase_samples
        .lock()
        .unwrap()
        .push_back(EraseSample(ERASED));
    service
        .delete(
            json!({"request_key":"delete-lost","id":"qs_lost"}),
            &lost.fixture,
        )
        .await
        .unwrap();
    service.cleanup_delete("qs_lost", &lost.fixture).await;
    assert!(!lost.folder.exists());
    assert!(lost
        .state
        .store
        .live_quick_session_scopes()
        .unwrap()
        .is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_lost_open_that_the_runner_never_got_leaves_nothing_and_can_be_repeated() {
    let lost = Lost::new([
        SendFate::NotTaken,
        SendFate::Unknown,
        SendFate::NotTaken,
        SendFate::NotTaken,
    ])
    .await;
    lost.settle().await;
    assert!(
        lost.fixture.fates.lock().unwrap().is_empty(),
        "one answer isn't enough: the message can still be on its way"
    );
    assert!(!lost.pending());
    assert!(!lost.folder.exists());
    assert!(lost
        .state
        .store
        .live_quick_session_scopes()
        .unwrap()
        .is_empty());
    assert_eq!(lost.sends(), 1);

    // No answer is kept, so the app can send the same request again.
    assert!(matches!(
        kept(&lost.state, "lost", &without_project("lost")),
        RequestState::Pending
    ));
}

#[tokio::test(start_paused = true)]
async fn a_repeated_send_makes_the_runners_earlier_no_worthless() {
    let lost = Lost::new([SendFate::NotTaken, SendFate::NotTaken, SendFate::Taken]).await;
    let service = service(&lost.state);
    let repeat = async {
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(lost.fixture.fates.lock().unwrap().len(), 2, "asked once");
        let lose = &lost.fixture.lose_first_reply;
        lose.store(true, std::sync::atomic::Ordering::Relaxed);
        let repeated = service
            .open(without_project("lost"), &lost.fixture, None)
            .await;
        assert_eq!(repeated.unwrap_err().code, OPEN_UNCONFIRMED);
    };
    tokio::join!(service.settle_open("lost", &lost.fixture), repeat);
    assert_eq!(lost.sends(), 2);
    let listed = service.list(json!({}), &lost.fixture).unwrap();
    assert_eq!(listed["sessions"][0]["id"], "qs_lost", "{listed}");
    assert!(lost.folder.is_dir());
}

#[tokio::test(start_paused = true)]
async fn a_dropped_open_leaves_a_folder_with_files_in_it() {
    let lost = Lost::new([SendFate::NotTaken, SendFate::NotTaken]).await;
    let file = lost.folder.join("notes.md");
    std::fs::write(&file, b"put there by somebody").unwrap();
    let asked = tokio::time::Instant::now();
    lost.settle().await;
    assert!(
        asked.elapsed() >= Duration::from_secs(45),
        "a message can still arrive while its send waits for an answer"
    );
    assert!(!lost.pending());
    assert_eq!(std::fs::read(&file).unwrap(), b"put there by somebody");
}

#[tokio::test(start_paused = true)]
async fn a_lost_open_waits_for_a_runner_that_does_not_answer() {
    let lost = Lost::new([]).await;
    let hour = Duration::from_secs(60 * 60);
    assert!(tokio::time::timeout(hour, lost.settle()).await.is_err());
    assert!(lost.pending());
    assert!(lost.folder.is_dir());
    assert_eq!(
        lost.state.store.pending_quick_session_opens().unwrap(),
        ["lost"]
    );
}

#[tokio::test]
async fn an_open_that_lost_its_answer_is_settled_without_another_request() {
    let (handler, root) = initialized_handler_at();
    let state = handler.state().unwrap();
    install_session_catalog(&state, &root).await;
    let fixture = Arc::new(Fixture {
        lose_first_reply: true.into(),
        fates: Mutex::new([SendFate::Taken].into()),
        ..Default::default()
    });
    service(&state).fixture.set(fixture.clone()).ok().unwrap();
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let desktop = module
        .bind_route(operator_app_authority::desktop_bind_request(
            1110,
            "ck-desktop",
            "example-install",
        ))
        .await;
    let (_, mut changes) = service(&state).subscribe().unwrap();
    let opened = exchange(&mut module, desktop, &json!({}), OPEN, open(SESSION_CHAT)).await;
    assert_eq!(opened["reply"]["code"], OPEN_UNCONFIRMED, "{opened}");
    let change = tokio::time::timeout(Duration::from_secs(5), changes.recv()).await;
    assert_eq!(change.unwrap().unwrap().id, "qs_chat");
    assert_eq!(fixture.sent.lock().unwrap().len(), 1);
    module.shutdown().await;
}

#[test]
fn only_a_runner_that_knows_nothing_of_a_send_proves_that_it_never_got_it() {
    use subc_client_rs::CallError;
    let state = |state: &str| Ok(json!({"result":{"state":state}}));
    let refused = |code: &str| {
        Err(CallError::Module(ErrorBody::new(
            code,
            "The runner's words.",
        )))
    };
    for (answer, fate) in [
        (state("active"), SendFate::Taken),
        (state("pending"), SendFate::Taken),
        // A turn that failed is still a turn of this chat.
        (
            Ok(json!({"result":{"state":"finished","reason":"error"}})),
            SendFate::Taken,
        ),
        // Model Runner had refused the exact repeat of this send as a different message.
        (
            Ok(serde_json::from_str(include_str!(
                "../../../../../test-vectors/broca-creating-repeat-0297/1-session.send_status.response.json"
            ))
            .unwrap()),
            SendFate::Taken,
        ),
        (state("not_delivered"), SendFate::NotTaken),
        (refused("unknown_send"), SendFate::NotTaken),
        (state("something-new"), SendFate::Unknown),
        (refused("runner_restarting"), SendFate::Unknown),
        (
            Err(CallError::NotSent("route closed".into())),
            SendFate::Unknown,
        ),
        (
            Err(CallError::OutcomeUnknown("connection closed".into())),
            SendFate::Unknown,
        ),
    ] {
        let said = format!("{answer:?}");
        assert_eq!(lost_opens::read_fate(answer), fate, "{said}");
    }
}

/// The first message arrived and the session wrote a file, but the answer got
/// lost. The app repeats the request, and that attempt fails on this computer.
#[tokio::test]
async fn a_refused_repeat_keeps_a_session_that_the_runner_already_started() {
    for picked in [false, true] {
        refused_repeats(picked).await;
    }
}

async fn refused_repeats(picked: bool) {
    let (lost, request) = Lost::start([SendFate::Taken], picked).await;
    let file = lost.folder.join("notes.md");
    std::fs::write(&file, b"written by the session").unwrap();
    let store = &lost.state.store;
    let frozen = || {
        store
            .saved_quick_session_first_send("qs_lost")
            .unwrap()
            .unwrap()
    };
    let original = frozen();
    let scopes = store.live_quick_session_scopes().unwrap();
    let next = Service::new(Arc::clone(store));
    for error in [
        FirstSendError::Refused(refusal("session_persona_archive_missing")),
        FirstSendError::BackupUnsupported,
        FirstSendError::SpendingWaitRefused(SpendingWait::CheckUnavailable),
    ] {
        *lost.fixture.first_send_error.lock().unwrap() = Some(error);
        let repeated = next.open(request.clone(), &lost.fixture, None).await;
        assert_eq!(repeated.unwrap_err().code, OPEN_UNCONFIRMED);
        assert!(lost.pending());
        assert_eq!(frozen(), original);
        assert_eq!(store.live_quick_session_scopes().unwrap(), scopes);
    }
    assert_eq!(lost.sends(), 4);

    lost.settle().await;
    assert!(!lost.pending());
    assert_eq!(std::fs::read(&file).unwrap(), b"written by the session");
    let listed = service(&lost.state)
        .open(request, &lost.fixture, None)
        .await
        .unwrap();
    assert_eq!(listed["session"]["folder"], json!(lost.folder));
    assert_eq!(listed["session"]["id"], "qs_lost");
    assert_eq!(
        next.list(json!({}), &lost.fixture).unwrap(),
        json!({"sessions":[listed["session"]]})
    );
}
