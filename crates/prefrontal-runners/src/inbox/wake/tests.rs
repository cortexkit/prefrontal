use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

fn notice(text: &str) -> WakeItem {
    WakeItem::new(
        "notice",
        json!({"family":"module_notice", "title":"Sample module notice title"})
            .as_object()
            .unwrap()
            .clone(),
        1700000000000,
        text,
    )
}

#[test]
fn excerpt_is_exact_at_200_and_counts_unicode_scalars() {
    for scalar in ["a", "🦀", "é", "界"] {
        let exact = scalar.repeat(200);
        assert_eq!(excerpt(&exact), exact);
        assert_eq!(
            excerpt(&scalar.repeat(201)),
            format!("{}…", scalar.repeat(199))
        );
        assert_eq!(excerpt(&scalar.repeat(201)).chars().count(), 200);
    }
}

#[test]
fn display_excerpt_is_plain_text_and_cuts_at_a_word_boundary() {
    assert_eq!(
        display_excerpt("## Build ready\n- Check **the** _new_ [report](https://example.com) for `wi_123` soon."),
        Some("Build ready Check the new report for soon.".into())
    );
    let words = "界 ".repeat(98);
    assert_eq!(
        display_excerpt(&format!("{words}🦀🦀🦀🦀 🦀")),
        Some(format!("{}…", words.trim_end()))
    );
    let exact = format!("{words}🦀🦀🦀🦀");
    assert_eq!(display_excerpt(&exact).as_deref(), Some(exact.as_str()));
    assert_eq!(
        display_excerpt(&"界".repeat(201)),
        Some(format!("{}…", "界".repeat(199)))
    );
}

#[test]
fn display_excerpt_drops_whole_routing_refs_and_their_empty_wrappers() {
    for reference in [
        "item:agent_01234567/05cbade2",
        "work:wi_123",
        "ask:ask_123",
        "consult:ct_123",
        "peer:ALF/pm_123",
        "pm_123",
        "../inbox/cache/agent_01234567",
        r"C:\inbox\cache\agent_01234567",
    ] {
        assert_eq!(
            display_excerpt(&format!("Check [(`{reference}`)] now.")).as_deref(),
            Some("Check now."),
            "{reference}"
        );
    }
    assert_eq!(
        display_excerpt("Only peer:ALF replied.").as_deref(),
        Some("Only peer:ALF replied.")
    );
    assert_eq!(
        display_excerpt("Waiting on `ask:ask_123`.").as_deref(),
        Some("Waiting.")
    );
    assert_eq!(
        display_excerpt("Join with room_wait(room_id=\"rm_123\") now.").as_deref(),
        Some("Join with room_wait now.")
    );
    assert_eq!(
        display_excerpt(r#"From "first" pm_123 "second"."#).as_deref(),
        Some(r#"From "first" "second"."#)
    );
}

#[test]
fn count_and_canonical_size_limits_preserve_prefix_and_count_omissions() {
    let record = bounded_record((0..70).map(|i| notice(&i.to_string())).collect()).unwrap();
    assert_eq!(record.items.len(), 64);
    assert_eq!(record.omitted_items, Some(6));
    assert_eq!(record.items.last().unwrap().excerpt, "63");
    record.check_writer().unwrap();
    let record = bounded_record((0..64).map(|_| notice(&"🦀".repeat(200))).collect()).unwrap();
    assert!(record.items.len() < 64);
    assert_eq!(record.omitted_items, Some((64 - record.items.len()) as u64));
    let bytes = serde_jcs::to_vec(&record).unwrap();
    assert!(bytes.len() <= MAX_WAKE_RECORD_BYTES);
    let mut too_many = record.clone();
    too_many.items.push(notice(&"🦀".repeat(200)));
    too_many.omitted_items = record.omitted_items.map(|n| n - 1);
    assert!(serde_jcs::to_vec(&too_many).unwrap().len() > MAX_WAKE_RECORD_BYTES);
    record.check_writer().unwrap();
}

#[test]
fn display_principal_bridge_preserves_json() {
    for principal in [
        subc_protocol::Principal::Reserved {
            module_id: "thalamus-harness".into(),
        },
        subc_protocol::Principal::Direct,
        subc_protocol::Principal::Unverified,
    ] {
        assert_eq!(
            serde_json::to_vec(&display_principal(&principal).unwrap()).unwrap(),
            serde_json::to_vec(&principal).unwrap()
        );
    }
}

#[test]
fn published_wake_samples_pin_writer_acceptance_and_refusals() {
    let (_, raw) = cortexkit_role_tool_display::vectors::FILES
        .iter()
        .find(|(name, _)| *name == "wakes.json")
        .unwrap();
    let samples: Value = serde_json::from_str(raw).unwrap();
    let writer = Principal::Reserved {
        module_id: prefrontal_core::MODULE_ID.into(),
    };
    let writes = samples["writes"].as_array().unwrap();
    assert_eq!(
        writes
            .iter()
            .map(|sample| sample["tag"].as_str().unwrap())
            .collect::<Vec<_>>(),
        [
            "all_kinds",
            "at_caps",
            "keyed_riding_notice",
            "awaited_work_notice_record",
            "chat_message_full_source",
            "chat_message_required_source_members",
        ],
    );
    for sample in writes {
        let write: WakeWrite = serde_json::from_value(sample["write"].clone()).unwrap();
        write.body.check_writer().unwrap();
        write.check(&writer).unwrap();
        assert_eq!(
            write.body.notice_record.is_some(),
            sample["tag"] == "awaited_work_notice_record"
        );
    }
    for sample in samples["refusals"].as_array().unwrap() {
        let write: WakeWrite = serde_json::from_value(sample["write"].clone()).unwrap();
        let writer: Principal = serde_json::from_value(sample["writer"].clone()).unwrap();
        assert_eq!(
            write.check(&writer).unwrap_err().code,
            sample["code"].as_str().unwrap(),
            "{}",
            sample["tag"]
        );
    }
}

struct Port {
    mode: &'static str,
    writes: AtomicUsize,
}

#[async_trait::async_trait]
impl DisplayPort for Port {
    async fn server(&self) -> Result<Option<String>, String> {
        let entry =
            json!({"module_id":"display", "capabilities":{"provides":["wake-record-display/v1"]}});
        let modules = match self.mode {
            "missing" => vec![],
            "ambiguous" => vec![
                entry,
                json!({"module_id":"other", "capabilities":{"provides":["wake-record-display/v1"]}}),
            ],
            _ => vec![entry],
        };
        Ok(crate::fetch_plan::app_server::select_capability(
            &modules,
            cortexkit_role_tool_display::WAKE_RECORD_DISPLAY_CAPABILITY,
        )
        .map(str::to_owned))
    }
    async fn write(&self, _: &str, _: Value) -> Result<Value, subc_client_rs::CallError> {
        self.writes.fetch_add(1, Ordering::SeqCst);
        if self.mode == "timeout" {
            std::future::pending::<()>().await;
        }
        if self.mode == "stored" || self.mode == "already_stored" {
            return Ok(json!({"status":self.mode}));
        }
        Err(subc_client_rs::CallError::Module(
            subc_protocol::ErrorBody::new(self.mode, "refused"),
        ))
    }
}

#[tokio::test(start_paused = true)]
async fn missing_ambiguous_refused_transport_and_timeout_display_never_prevent_send() {
    let write = WakeWrite::new(
        Principal::Reserved {
            module_id: "broca".into(),
        },
        "session",
        "inbox-send_0123456789abcdef",
        WakeRecord::new(vec![notice("model text")]),
    );
    let bytes = serde_jcs::to_vec(&write).unwrap();
    for mode in [
        "missing",
        "ambiguous",
        "display_write_conflict",
        "display_too_large",
        "invalid_params",
        "display_writer_unverified",
        "transport_error",
        "timeout",
        "stored",
        "already_stored",
    ] {
        let port = Port {
            mode,
            writes: AtomicUsize::new(0),
        };
        let start = tokio::time::Instant::now();
        let sent = async {
            write_before_send(&port, &bytes).await;
            true
        }
        .await;
        assert!(sent);
        assert!(start.elapsed() <= Duration::from_secs(2), "{mode}");
        assert_eq!(
            port.writes.load(Ordering::SeqCst),
            usize::from(!["missing", "ambiguous"].contains(&mode))
        );
    }
}
