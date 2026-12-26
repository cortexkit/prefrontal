use super::*;
use cortexkit_presence::Watching;

fn sample(name: &str) -> Value {
    let root =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/cingulate-presence-v1");
    serde_json::from_slice(&std::fs::read(root.join(name)).unwrap()).unwrap()
}

#[test]
fn presence_get_ignores_malformed_sender_summary() {
    let mut result = sample("get-merged.json")["result"].clone();
    result["watching"] = json!("not a watching list");
    let reply: GetReply = serde_json::from_value(result).unwrap();
    assert!(!reply.devices.is_empty());
}

#[test]
fn pinned_presence_replies_decode_and_routes_match() {
    for name in [
        "get-merged.json",
        "where-away.json",
        "where-computer.json",
        "where-phone.json",
        "where-unknown.json",
    ] {
        let result = sample(name)["result"].clone();
        let reply: GetReply = serde_json::from_value(result.clone()).unwrap();
        let summary: Summary = serde_json::from_value(result).unwrap();
        assert_eq!(
            cortexkit_presence::summarize(&reply.devices, 1_700_000_000_000),
            summary,
            "{name}"
        );
    }
    #[derive(Deserialize)]
    struct Case {
        summary: Summary,
        kind: String,
        agent_id: String,
        now_ms: i64,
        deliver: Deliver,
    }
    let cases: Vec<Case> = serde_json::from_value(sample("route.json")).unwrap();
    assert!(!cases.is_empty());
    for case in cases {
        assert_eq!(
            cortexkit_presence::route(&case.summary, &case.kind, &case.agent_id, case.now_ms),
            case.deliver
        );
    }
    for frame in sample("watch-sequence.json")["frames"].as_array().unwrap() {
        serde_json::from_value::<Summary>(frame["frame"].clone()).unwrap();
    }
    #[derive(Deserialize)]
    struct ReportReply {
        device_id: String,
        expires_at_ms: i64,
    }
    for name in [
        "report-cktui.json",
        "report-desktop.json",
        "report-phone.json",
    ] {
        let reply: ReportReply =
            serde_json::from_value(sample(name)["response"]["result"].clone()).unwrap();
        assert!(!reply.device_id.is_empty());
        assert!(reply.expires_at_ms > 1_700_000_000_000);
    }
    #[derive(Deserialize)]
    struct ErrorReply {
        code: String,
        message: String,
    }
    for name in [
        "refuse-device-caller.json",
        "refuse-device-computer.json",
        "refuse-device-simulator.json",
        "refuse-focus.json",
        "refuse-read.json",
        "refuse-shows-inline.json",
        "refuse-state.json",
        "refuse-ttl-ms.json",
    ] {
        let reply: ErrorReply =
            serde_json::from_value(sample(name)["response"]["error"].clone()).unwrap();
        assert!(!reply.code.is_empty());
        assert!(!reply.message.is_empty());
    }
}

#[test]
fn only_phone_delivery_pushes() {
    let presence = Presence::default();
    assert_eq!(
        presence.should_push("unknown", "ask", "a", 100),
        (Deliver::Phone, true)
    );
    for location in [Where::Computer, Where::Phone, Where::Away] {
        presence.update(
            Summary {
                location,
                watching: vec![],
            },
            1000,
        );
        // At the computer the desktop raises its own notification, so the
        // phone gets no push; elsewhere the phone does.
        let expected = if location == Where::Computer {
            (Deliver::Desktop, false)
        } else {
            (Deliver::Phone, true)
        };
        assert_eq!(presence.should_push("unwatched", "ask", "a", 100), expected);
    }
    for kind in ["ask", "mention", "card"] {
        presence.update(
            Summary {
                location: Where::Phone,
                watching: vec![Watching {
                    agent_id: "a".into(),
                    shows_inline: vec![kind.into()],
                    seen_at_ms: 100,
                }],
            },
            1000,
        );
        assert_eq!(
            presence.should_push(kind, kind, "a", 100),
            (Deliver::None, false)
        );
        assert_eq!(
            presence.should_push("other-agent", kind, "b", 100),
            (Deliver::Phone, true)
        );
        assert_eq!(
            presence.should_push("other-kind", "unlisted", "a", 100),
            (Deliver::Phone, true)
        );
    }
}

#[test]
fn status_is_per_agent_for_every_location_and_unknown_is_absent() {
    let presence = Presence::default();
    assert_eq!(presence.segment("a", 100), None);
    for (location, expected) in [
        (Where::Computer, "U:C"),
        (Where::Phone, "U:P"),
        (Where::Away, "U:A"),
    ] {
        presence.update(
            Summary {
                location,
                watching: vec![Watching {
                    agent_id: "a".into(),
                    shows_inline: vec![],
                    seen_at_ms: 100,
                }],
            },
            1000,
        );
        assert_eq!(presence.segment("a", 100), Some(format!("{expected}*")));
        assert_eq!(presence.segment("b", 100), Some(expected.into()));
    }
    presence.update(
        Summary {
            location: Where::Unknown,
            watching: vec![],
        },
        1000,
    );
    assert_eq!(presence.segment("a", 100), None);
}

#[test]
fn disconnected_or_expired_presence_is_unknown() {
    let presence = Presence::default();
    let summary = Summary {
        location: Where::Computer,
        watching: vec![Watching {
            agent_id: "a".into(),
            shows_inline: vec!["ask".into()],
            seen_at_ms: 100,
        }],
    };
    presence.update(summary.clone(), 1000);
    presence.disconnected();
    assert_eq!(presence.route("ask", "a", 101), Deliver::Phone);
    assert_eq!(presence.segment("a", 101), None);
    presence.update(summary, 1000);
    assert_eq!(presence.route("ask", "a", 1000), Deliver::Phone);
    assert_eq!(presence.segment("a", 1000), None);
}

#[test]
fn discovery_uses_capability_not_module_name() {
    assert_eq!(
        provider(&[
            json!({"module_id":"not-cingulate", "capabilities":{"provides":["presence/v1"]}})
        ])
        .unwrap(),
        "not-cingulate"
    );
    assert!(provider(&[json!({"module_id":"cingulate", "capabilities":{"provides":[]}})]).is_err());
}

#[tokio::test]
async fn every_push_reads_get_instead_of_reusing_a_watch_timestamp() {
    let presence = Presence::default();
    let fresh = Summary {
        location: Where::Computer,
        watching: vec![Watching {
            agent_id: "a".into(),
            shows_inline: vec!["ask".into()],
            seen_at_ms: 61_001,
        }],
    };
    presence.set_get_for_test(fresh.clone(), 120_000);
    let mut old = fresh;
    old.watching[0].seen_at_ms = 1;
    presence.update(old, 120_000);
    assert_eq!(
        presence.push_decision("ask", "ask", "a", 61_002).await,
        (Deliver::None, false)
    );
}

#[tokio::test(start_paused = true)]
async fn get_error_timeout_or_missing_subscription_pushes_despite_a_cached_none() {
    struct Unavailable(bool);
    impl PresenceGet for Unavailable {
        fn get(&self) -> GetFuture<'_> {
            Box::pin(async {
                if self.0 {
                    std::future::pending::<()>().await;
                }
                Err("unavailable".into())
            })
        }
    }
    let presence = Presence::default();
    for reader in [
        None,
        Some(Arc::new(Unavailable(false)) as Arc<dyn PresenceGet>),
        Some(Arc::new(Unavailable(true))),
    ] {
        presence.update(
            Summary {
                location: Where::Computer,
                watching: vec![Watching {
                    agent_id: "a".into(),
                    shows_inline: vec!["ask".into()],
                    seen_at_ms: 100,
                }],
            },
            1000,
        );
        *presence.reader.write().unwrap() = reader;
        assert_eq!(
            presence.push_decision("ask", "ask", "a", 100).await,
            (Deliver::Phone, true)
        );
        assert_eq!(presence.segment("a", 100), None);
    }
}

#[tokio::test]
async fn losing_the_watch_clears_the_summary_and_disables_get_until_reconnected() {
    struct Available;
    impl PresenceGet for Available {
        fn get(&self) -> GetFuture<'_> {
            Box::pin(async {
                Ok((
                    Summary {
                        location: Where::Computer,
                        watching: vec![],
                    },
                    i64::MAX,
                ))
            })
        }
    }
    let holder = Arc::new(crate::status_line::StatusLineHolder::default());
    let (send, mut events) = tokio::sync::mpsc::channel(1);
    send.send(serde_json::to_vec(&json!({"where":"computer","watching":[]})).unwrap())
        .await
        .unwrap();
    let running = holder.clone();
    let watch =
        tokio::spawn(async move { watch_stream(&mut events, Arc::new(Available), &running).await });
    holder.changed().await;
    assert_eq!(holder.presence.segment("a", 100), Some("U:C".into()));
    drop(send);
    assert!(watch.await.unwrap().is_err());
    assert_eq!(holder.presence.segment("a", 100), None);
    assert_eq!(
        holder.presence.push_decision("ask", "ask", "a", 100).await,
        (Deliver::Phone, true)
    );
}

#[tokio::test]
async fn a_get_started_before_the_watch_drops_cannot_restore_presence() {
    struct Dropped(std::sync::Weak<Presence>);
    impl PresenceGet for Dropped {
        fn get(&self) -> GetFuture<'_> {
            Box::pin(async {
                self.0.upgrade().unwrap().disconnected();
                Ok((
                    Summary {
                        location: Where::Computer,
                        watching: vec![Watching {
                            agent_id: "a".into(),
                            shows_inline: vec!["ask".into()],
                            seen_at_ms: 100,
                        }],
                    },
                    1000,
                ))
            })
        }
    }
    let presence = Arc::new(Presence::default());
    *presence.reader.write().unwrap() = Some(Arc::new(Dropped(Arc::downgrade(&presence))));
    assert_eq!(
        presence.push_decision("ask", "ask", "a", 100).await,
        (Deliver::Phone, true)
    );
    assert_eq!(presence.segment("a", 100), None);
}

/// Connected Devices can start together with this program, or alone. Until Alfonso
/// reports to it again, it knows of nobody, and a question must not go ahead for that.
#[tokio::test(start_paused = true)]
async fn an_unknown_location_or_a_lost_connection_holds_defaults_for_a_minute() {
    let presence = Presence::default();
    let update = |location| {
        let watching = vec![];
        presence.update(Summary { location, watching }, i64::MAX);
    };
    let second = Duration::from_secs(1);

    presence.await_first_read();
    update(Where::Unknown);
    assert!(presence.holds_defaults_until_first_read());
    update(Where::Computer);
    assert!(!presence.holds_defaults_until_first_read());

    presence.disconnected();
    tokio::time::advance(FIRST_READ_LIMIT - second).await;
    // A failed attempt to connect again doesn't start the minute anew.
    presence.disconnected();
    update(Where::Unknown);
    assert!(presence.holds_defaults_until_first_read());
    tokio::time::advance(second).await;
    assert!(!presence.holds_defaults_until_first_read());
    presence.disconnected();
    assert!(!presence.holds_defaults_until_first_read());
}

#[test]
fn the_computer_announces_until_a_phone_is_known_to_ring() {
    use RingingPhones::{None as NoPhone, NoneListed, Some as APhone};
    let presence = Presence::default();
    for (answer, none_rings) in [
        (None, false),
        (Some(NoneListed), true),
        (Some(APhone), false),
        // One list may leave the phone out.
        (Some(NoneListed), false),
        (None, false),
        (Some(NoPhone), true),
        (None, true),
    ] {
        assert_eq!(presence.no_phone_rings(answer, 1), none_rings, "{answer:?}");
    }
}
