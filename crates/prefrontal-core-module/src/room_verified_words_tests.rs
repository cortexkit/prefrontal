mod room_verified_words {
    use super::*;
    use prefrontal_core::attestation::{AnswerChannel, VerifiedWords};
    use prefrontal_core_module::attestation::{self, TagReadPort, TagReadReply, TagReadRequest};
    use sha2::{Digest, Sha256};
    use std::collections::BTreeMap;
    use subc_protocol::ErrorBody;

    struct UserTag {
        description: Value,
        plan: Value,
        entry: cortexkit_role_llm_runner::read::ReadMessage,
    }

    #[async_trait::async_trait]
    impl TagReadPort for UserTag {
        fn description(&self) -> &Value {
            &self.description
        }

        fn plan(&self) -> &Value {
            &self.plan
        }

        async fn read_tag(&self, request: TagReadRequest) -> Result<TagReadReply, ErrorBody> {
            assert_eq!(request.tag, 42);
            assert_eq!(request.call_key, "room-post-user-message");
            Ok(TagReadReply::new(self.entry.clone(), 1))
        }
    }

    #[tokio::test]
    async fn room_post_distinguishes_missing_mismatched_and_extra_attestation_words() {
        use prefrontal_core::rooms::types::CreateRoomInput;
        use prefrontal_core::rooms::{RoomEventKind, RoomStore};

        let rig = Rig::new().await;
        let store = &rig.state().store;
        let room = "rm_attest_refusal";
        let mut input = CreateRoomInput::meeting("Attestation refusal", vec![]);
        input.room_id = Some(room.into());
        input.mode = RoomKind::Channel;
        store.create_room(&host(), &input).unwrap();
        let first = VerifiedWords::AskClarification {
            entry_number: None,
            ask_id: "ask-first".into(),
            question: "Release when?".into(),
            text: "After the trial.".into(),
            clarified_at: 1,
            channel: None,
        };
        let second = VerifiedWords::AskClarification {
            entry_number: None,
            ask_id: "ask-second".into(),
            question: "Release where?".into(),
            text: "On staging.".into(),
            clarified_at: 2,
            channel: None,
        };
        let unrelated = VerifiedWords::AskClarification {
            entry_number: None,
            ask_id: "ask-unrelated".into(),
            question: "Other work?".into(),
            text: "Leave it alone.".into(),
            clarified_at: 3,
            channel: None,
        };
        let refs = json!([{"ask":"ask-first"},{"ask":"ask-second"}]);
        for (verified, location_and_reason) in [
            (&[][..], "attest[0]: missing_verified_words"),
            (std::slice::from_ref(&first), "attest[1]: missing_verified_words"),
            (&[first.clone(), unrelated][..], "attest[1]: mismatched_verified_words"),
            (&[first.clone(), second.clone(), first.clone()][..], "verified[2]: unexpected_verified_words"),
        ] {
            let error = crate::dispatch::dispatch_room_with_attestation(
                crate::operations::Op::RoomsPost,
                json!({"harness":"opencode", "sessionId":"ses_room_host", "callerDirectory":rig.root,
                    "roomId":room, "text":"Do not post", "attest":refs}),
                store, Some(&rig.root), None, verified,
            ).unwrap_err();
            assert_eq!(error.code, "attest_unresolved");
            assert!(error.message.contains(location_and_reason), "{}", error.message);
        }
        assert!(store.list_room_events(room).unwrap().iter().all(|event| {
            event.kind != RoomEventKind::Post
        }));
    }

    #[tokio::test]
    async fn app_reads_capture_room_verified_words_unchanged() {
        use prefrontal_core::rooms::types::{CreateRoomInput, JoinPolicy};
        use prefrontal_core_store::InjectedClock;

        let mut rig = Rig::new().await;
        let state = rig.state();
        let phone = rig.phone(174).await;
        let room = "rm_verified_words";
        let clock = InjectedClock::set(1_800_000_000_000);
        let mut input = CreateRoomInput::meeting("Verified words sample", vec![]);
        input.room_id = Some(room.into());
        input.mode = RoomKind::Channel;
        input.join_policy = JoinPolicy::Open;
        input.chair_display_name = Some("Host".into());
        state
            .store
            .create_room_with_events(&host(), &input)
            .unwrap();
        rig.read(phone, "rooms.join", json!({"roomId":room}))
            .await
            .unwrap();
        let start = rig
            .read(
                phone,
                "rooms.read_for_user",
                json!({"roomId":room,"sinceSeq":0}),
            )
            .await
            .unwrap()["servedSeq"]
            .as_i64()
            .unwrap();

        state.store.record(&serde_json::from_value(json!({
            "requestID":"ask-room-fixture", "recipientKind":"user",
            "askerSessionID":"ses_room_host", "question":"Ship the reviewed patch?",
            "options":[{"label":"Ship reviewed patch","description":"Keep the scope narrow","recommended":true},{"label":"Wait"}],
            "askedAt":1_700_000_000_000_i64
        })).unwrap()).unwrap();
        state
            .store
            .persist_answer_by_at_revision_with_channel(
                "ask-room-fixture",
                "Ship only the reviewed patch.",
                1_700_000_001_000,
                None,
                None,
                Some(AnswerChannel::Phone),
            )
            .unwrap();

        let text = "Please keep the rollout small.\nLeave <scope> unchanged.";
        let mut entry = cortexkit_role_llm_runner::read::ReadMessage::new(
            1, "runner-message-fixture",
            json!({"parts":[{"type":"text","text":"An earlier, uncited part."},{"type":"text","text":text}]}),
        ).with_role("user");
        entry.sender = Some("occipital".into());
        entry.client_message_id = Some("app-message-fixture".into());
        let tag = UserTag {
            description: json!({"capabilities":["tag_read","message_senders","message_marks","client_message_id","read_display_facts"]}),
            plan: json!({"senders":[{"module":"occipital","person":true}]}),
            entry,
        };
        let citations = [
            json!([{"ask":"ask-room-fixture"}]),
            json!([{"user_message":{"tag":42}}]),
            json!([]),
        ];
        let expected_words = [
            json!([{"kind":"ask","ask_id":"ask-room-fixture","question":"Ship the reviewed patch?",
                "options":[{"label":"Ship reviewed patch","description":"Keep the scope narrow","recommended":true},{"label":"Wait"}],
                "clarification_count":0,"answer":"Ship only the reviewed patch.","answered_at":1_700_000_001_000_i64,"channel":"phone"}]),
            json!([{"kind":"user_message","message_id":"app-message-fixture","part_index":1,"text":text}]),
            json!([]),
        ];
        let mut bodies = Vec::new();
        for (index, text) in [
            "The user approved the reviewed patch.",
            "The user requested a narrow rollout.",
            "Ordinary progress update.",
        ]
        .into_iter()
        .enumerate()
        {
            let refs = attestation::references(Some(&citations[index])).unwrap();
            let words = attestation::resolve(
                &state.store,
                "ses_room_host",
                None,
                &refs,
                Some("room-post-user-message"),
                Some(&tag),
            )
            .await
            .unwrap();
            assert_eq!(serde_json::to_value(&words).unwrap(), expected_words[index]);
            clock.set_now(1_800_000_060_000 + index as i64 * 60_000);
            let posted = crate::dispatch::dispatch_room_with_attestation(
                crate::operations::Op::RoomsPost,
                json!({"harness":"opencode","sessionId":"ses_room_host","callerDirectory":rig.root,
                    "roomId":room,"text":text,"sendId":format!("fixture-post-{index}"),"attest":citations[index]}),
                &state.store, Some(&rig.root), None, &words,
            ).unwrap().value;
            let events = posted["events"].as_array().unwrap();
            let post = events.iter().find(|event| event["kind"] == "post").unwrap();
            if index < 2 {
                assert_eq!(post["body"]["verifiedWords"], expected_words[index]);
                let decoded: Vec<VerifiedWords> =
                    serde_json::from_value(post["body"]["verifiedWords"].clone()).unwrap();
                assert_eq!(decoded, words);
            } else {
                assert!(post["body"].get("verifiedWords").is_none());
            }
            bodies.push(post["body"].clone());
        }

        let params = json!({"roomId":room,"sinceSeq":start,"limit":100});
        // Operator rooms.read retains the explicit member selector; observer reads
        // and watches instead use the operator identity stamped by the route gate.
        let mut member_params = params.clone();
        member_params["harness"] = json!("opencode");
        member_params["sessionId"] = json!("ses_room_host");
        member_params["callerDirectory"] = json!(rig.root);
        let member = rig
            .read(phone, "rooms.read", member_params.clone())
            .await
            .unwrap();
        let observer = rig
            .read(phone, "rooms.read_for_user", params.clone())
            .await
            .unwrap();
        check_posts(&member["events"], &bodies);
        check_posts(&observer["events"], &bodies);
        let mut observer_events = observer["events"].clone();
        for event in observer_events.as_array_mut().unwrap() {
            let id = event.as_object_mut().unwrap().remove("eventId").unwrap();
            assert!(id.as_str().is_some_and(|id| !id.is_empty()));
        }
        assert_eq!(member["events"], observer_events);

        let watch_params = json!({"roomId":room,"sinceSeq":start,"limit":3});
        let corr = rig
            .send(phone, "rooms.posts_watch", watch_params.clone())
            .await;
        let mut notices = Vec::new();
        let mut watched = Vec::new();
        while watched.len() < 3 {
            let notice = rig.next(phone, corr).await.notice();
            assert_eq!(notice["kind"], "changes");
            watched.extend(notice["events"].as_array().unwrap().iter().cloned());
            notices.push(notice);
        }
        check_posts(&json!(watched), &bodies);
        assert_eq!(json!(watched), observer["events"]);
        rig.cancel(phone, corr).await;

        state.store.record(&serde_json::from_value(json!({
            "requestID":"ask-room-clarification", "recipientKind":"user",
            "askerSessionID":"ses_room_host", "question":"Which checks should run?",
            "askedAt":1_700_000_002_000_i64
        })).unwrap()).unwrap();
        state.store.request_ask_clarification("ask-room-clarification", "Which environment?\nKeep <scope> unchanged.", 1_700_000_003_000).unwrap();
        state.store.append_ask_context_with_artifacts("ask-room-clarification", "Agent context must not be quoted.", &[], &[], 0, 1_700_000_004_000).unwrap();
        state.store.request_ask_clarification("ask-room-clarification", "Which version?", 1_700_000_005_000).unwrap();
        let citations = json!([{"ask":"ask-room-clarification","entries":[1]}]);
        let refs = attestation::references(Some(&citations)).unwrap();
        let words = attestation::resolve(&state.store, "ses_room_host", None, &refs, None, None).await.unwrap();
        let expected = json!([
            {"kind":"ask_clarification","ask_id":"ask-room-clarification","entry_number":1,"question":"Which checks should run?","text":"Which environment?\nKeep <scope> unchanged.","clarified_at":1_700_000_003_000_i64}
        ]);
        assert_eq!(serde_json::to_value(&words).unwrap(), expected);
        clock.set_now(1_800_000_240_000);
        let posted = crate::dispatch::dispatch_room_with_attestation(
            crate::operations::Op::RoomsPost,
            json!({"harness":"opencode","sessionId":"ses_room_host","callerDirectory":rig.root,
                "roomId":room,"text":"The user asked for clarification, not approval.","sendId":"fixture-post-clarification","attest":citations}),
            &state.store, Some(&rig.root), None, &words,
        ).unwrap().value;
        let post = posted["events"].as_array().unwrap().iter().find(|event| event["kind"] == "post").unwrap();
        assert_eq!(post["body"]["verifiedWords"], expected);
        let mut clarification_params = member_params.clone();
        clarification_params["sinceSeq"] = observer["servedSeq"].clone();
        let clarification = rig.read(phone, "rooms.read", clarification_params.clone()).await.unwrap();
        assert_eq!(clarification["events"].as_array().unwrap().len(), 1);
        assert_eq!(clarification["events"][0]["body"], post["body"]);

        finish(
            &rig.root,
            BTreeMap::from([
                (
                    "rooms-read.json",
                    json!({"consumers":["desktop","phone"],"request":{"method":"rooms.read","params":member_params},"reply":{"result":member}}),
                ),
                (
                    "rooms-read-for-user.json",
                    json!({"consumers":["desktop","phone"],"request":{"method":"rooms.read_for_user","params":params},"reply":{"result":observer}}),
                ),
                (
                    "rooms-posts-watch.json",
                    json!({"consumers":["desktop","phone"],"request":{"method":"rooms.posts_watch","params":watch_params},"notices":notices}),
                ),
                (
                    "rooms-read-clarification.json",
                    json!({"consumers":["desktop","phone"],"request":{"method":"rooms.read","params":clarification_params},"reply":{"result":clarification}}),
                ),
            ]),
        );
    }

    #[tokio::test]
    async fn app_reads_capture_form_verified_words_v2() {
        use prefrontal_core::rooms::types::{CreateRoomInput, JoinPolicy};

        let mut rig = Rig::new().await;
        let state = rig.state();
        let phone = rig.phone(175).await;
        let room = "rm_verified_words_form_v2";
        let mut input = CreateRoomInput::meeting("Verified form words sample", vec![]);
        input.room_id = Some(room.into());
        input.mode = RoomKind::Channel;
        input.join_policy = JoinPolicy::Open;
        input.chair_display_name = Some("Host".into());
        state
            .store
            .create_room_with_events(&host(), &input)
            .unwrap();
        rig.read(phone, "rooms.join", json!({"roomId":room}))
            .await
            .unwrap();
        rig.read(
            phone,
            "rooms.read_for_user",
            json!({"roomId":room,"sinceSeq":0}),
        )
        .await
        .unwrap();

        state
            .store
            .record_form_with_attachments_and_artifacts(
                &serde_json::from_value(json!({
                    "requestID":"ask-room-form-v2","recipientKind":"user",
                    "askerSessionID":"ses_room_host","question":"Release approval",
                    "askedAt":1_700_000_000_000_i64
                }))
                .unwrap(),
                &json!("Release approval"),
                &json!([
                    {
                        "id":"manifest","kind":"single","title":"Approve this exact list",
                        "subtitle":"Manifest sha256:abc123",
                        "options":[
                            {"id":"approve","label":"Approve","detail":"Ship exactly sha256:abc123"},
                            {"id":"reject","label":"Reject","detail":"Do not ship"}
                        ],
                        "recommended":"reject"
                    },
                    {
                        "id":"note","kind":"text","title":"Deployment note",
                        "recommended":""
                    }
                ]),
                &[],
                &[],
                0,
            )
            .unwrap();
        state
            .store
            .persist_form_answers_by_at_revision_with_channel(
                "ask-room-form-v2",
                &json!({"manifest":"approve","note":"Ship reviewed only"}),
                1_700_000_001_000,
                None,
                Some(1),
                Some(AnswerChannel::Phone),
            )
            .unwrap();
        let citations = json!([{"ask":"ask-room-form-v2"}]);
        let refs = attestation::references(Some(&citations)).unwrap();
        let words = attestation::resolve(
            &state.store,
            "ses_room_host",
            None,
            &refs,
            None,
            None,
        )
        .await
        .unwrap();
        let expected = json!([{
            "kind":"ask","ask_id":"ask-room-form-v2","question":"Release approval",
            "clarification_count":0,
            "options":[],
            "form_answers":[
                {
                    "question_id":"manifest","title":"Approve this exact list",
                    "subtitle":"Manifest sha256:abc123",
                    "selected_options":[{
                        "label":"Approve","detail":"Ship exactly sha256:abc123"
                    }]
                },
                {"question_id":"note","title":"Deployment note"}
            ],
            "answer":"- Approve this exact list [manifest]: Approve (answered)\n- Deployment note [note]: Ship reviewed only (answered)",
            "answered_at":1_700_000_001_000_i64,"channel":"phone"
        }]);
        assert_eq!(serde_json::to_value(&words).unwrap(), expected);
        let posted = crate::dispatch::dispatch_room_with_attestation(
            crate::operations::Op::RoomsPost,
            json!({"harness":"opencode","sessionId":"ses_room_host",
                "callerDirectory":rig.root,"roomId":room,
                "text":"The user approved manifest sha256:abc123.",
                "sendId":"fixture-form-post-v2","attest":citations}),
            &state.store,
            Some(&rig.root),
            None,
            &words,
        )
        .unwrap()
        .value;
        let post = posted["events"]
            .as_array()
            .unwrap()
            .iter()
            .find(|event| event["kind"] == "post")
            .unwrap();
        assert_eq!(post["body"]["verifiedWords"], expected);

        let params = json!({
            "harness":"opencode","sessionId":"ses_room_host",
            "callerDirectory":rig.root,"roomId":room,"sinceSeq":0,"limit":100
        });
        let member = rig.read(phone, "rooms.read", params.clone()).await.unwrap();
        let stored = member["events"]
            .as_array()
            .unwrap()
            .iter()
            .find(|event| event["kind"] == "post")
            .unwrap();
        assert_eq!(stored["body"], post["body"]);
        finish_form_v2(&rig.root, params, member);
    }

    fn finish_form_v2(route_root: &std::path::Path, params: Value, reply: Value) {
        let root = std::env::var_os("ROOM_VERIFIED_WORDS_FORM_VECTOR_OUTPUT")
            .map(std::path::PathBuf::from)
            .unwrap_or_else(|| std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../test-vectors/room-verified-words-v2"));
        let record = std::env::var_os("RECORD_ROOM_VERIFIED_WORDS_FORM_SAMPLES").is_some();
        if record {
            std::fs::create_dir_all(&root).unwrap();
        }
        let mut sample = json!({
            "consumers":["desktop","phone"],
            "request":{"method":"rooms.read","params":params},
            "reply":{"result":reply}
        });
        placeholders(&mut sample);
        let bytes = mask_route_root(&sample, route_root, "/fixture/room-verified-words-form");
        let sums = format!("{:x}  rooms-read.json\n", Sha256::digest(bytes.as_bytes()));
        if record {
            std::fs::write(root.join("rooms-read.json"), &bytes).unwrap();
            std::fs::write(root.join("SHA256SUMS"), &sums).unwrap();
        }
        assert_eq!(
            std::fs::read_to_string(root.join("rooms-read.json")).unwrap_or_default(),
            bytes,
            "sample drifted: rooms-read.json"
        );
        assert_eq!(
            std::fs::read_to_string(root.join("SHA256SUMS")).unwrap_or_default(),
            sums
        );
    }

    fn check_posts(events: &Value, expected: &[Value]) {
        let events = events.as_array().unwrap();
        assert_eq!(events.len(), 3);
        for (event, body) in events.iter().zip(expected) {
            assert_eq!(event["kind"], "post");
            assert_eq!(&event["body"], body);
        }
        assert!(events[2]["body"].get("verifiedWords").is_none());
    }

    fn mask_route_root(sample: &Value, route_root: &std::path::Path, marker: &str) -> String {
        // Event lastRoute fields carry a JSON string inside the outer sample.
        let escaped = serde_json::to_string(route_root).unwrap();
        let inner = &escaped[1..escaped.len() - 1];
        let embedded = serde_json::to_string(inner).unwrap();
        format!("{}\n", serde_json::to_string_pretty(sample).unwrap())
            .replace(&embedded[1..embedded.len() - 1], marker)
            .replace(inner, marker)
    }

    fn finish(route_root: &std::path::Path, samples: BTreeMap<&str, Value>) {
        let root = std::env::var_os("ROOM_VERIFIED_WORDS_VECTOR_OUTPUT")
            .map(std::path::PathBuf::from)
            .unwrap_or_else(|| std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../test-vectors/room-verified-words-v1"));
        let print = std::env::var_os("PRINT_ROOM_VERIFIED_WORDS_SAMPLES").is_some();
        let record = !print && std::env::var_os("RECORD_ROOM_VERIFIED_WORDS_SAMPLES").is_some();
        if record {
            std::fs::create_dir_all(&root).unwrap();
        }
        let mut sums = String::new();
        let mut printed = BTreeMap::new();
        for (name, mut sample) in samples {
            // Normalize volatile route paths, timestamps and the incarnation field only
            // after comparing the frozen words in the actual handler replies.
            placeholders(&mut sample);
            let bytes = mask_route_root(&sample, route_root, "/fixture/room-verified-words");
            sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(bytes.as_bytes())));
            if print {
                printed.insert(name, bytes);
                continue;
            }
            if record {
                std::fs::write(root.join(name), &bytes).unwrap();
            }
            assert_eq!(
                std::fs::read_to_string(root.join(name)).unwrap_or_default(),
                bytes,
                "sample drifted: {name}"
            );
        }
        if print {
            use base64::Engine;
            println!("ROOM_VERIFIED_WORDS_SAMPLES={}", base64::engine::general_purpose::STANDARD
                .encode(serde_json::to_vec(&printed).unwrap()));
            return;
        }
        if record {
            std::fs::write(root.join("SHA256SUMS"), &sums).unwrap();
        }
        assert_eq!(
            std::fs::read_to_string(root.join("SHA256SUMS")).unwrap_or_default(),
            sums
        );
    }
}
