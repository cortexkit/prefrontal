//! Reader check for Thalamus hosts that declare `block_order`
//! (thalamus-block-order-declared-v1, extended to -v2.1). Each host's
//! `role.describe` declares the capability, and each `session.read` page holds
//! one ordered assistant entry (`Ordered reply` plus tool call `call_ordered`)
//! carrying ordered display facts (`part_orders`). Prefrontal never opts into
//! block order on subscribe and never projects the facts; these tests pin that
//! every sample still decodes through the real readers, keeping prose and
//! tool data without projecting the order facts. The closing test replays
//! Model Runner's own display-facts fixture through the same decoders to show
//! Thalamus reads decode the same way.
//!
//! v2.1 adds one `*-history-session.read.json` page per host: the earlier
//! assistant reply taken in as history carries no `part_orders`, and the live
//! reply after the new user prompt carries them. The history pages hold
//! display facts but no tool calls. The battery over the six read pages runs
//! every prefrontal decoder that reads `session.read`: the transport and
//! typed-contract decodes, the display page/snapshot/transcript projections,
//! the full-message read, the history reader diagnostics relies on, the
//! sidekick history projection, the citation check over that projection, and
//! the stall watchdog's in-flight read. A row with no `part_orders` must
//! decode everywhere and keep its text and calls in stored order.

use super::*;
use crate::llm_runner_consumer::capability_retry::mode3_capability_advertised;
use prefrontal_core::manager::canonical::CanonicalPart;

const HOSTS: [&str; 3] = ["opencode2", "pi", "claude-code"];

/// Model Runner's own display-facts fixture, replayed here as the comparison
/// baseline: its assistant entries carry `part_keys` with matching
/// `part_orders` (the Thalamus fixtures serve part-digest keys instead).
const FALLBACK_READ: &[u8] = include_bytes!(
    "../../../../test-vectors/broca-head-fallback-v1/session-read-display-facts.json"
);

fn describe_bytes(host: &str) -> &'static [u8] {
    match host {
        "opencode2" => include_bytes!(
            "../../../../test-vectors/thalamus-block-order-declared-v1/opencode2-role.describe.json"
        ) as &[u8],
        "pi" => include_bytes!(
            "../../../../test-vectors/thalamus-block-order-declared-v1/pi-role.describe.json"
        ) as &[u8],
        "claude-code" => include_bytes!(
            "../../../../test-vectors/thalamus-block-order-declared-v1/claude-code-role.describe.json"
        ) as &[u8],
        _ => unreachable!(),
    }
}

fn read_bytes(host: &str) -> &'static [u8] {
    match host {
        "opencode2" => include_bytes!(
            "../../../../test-vectors/thalamus-block-order-declared-v1/opencode2-session.read.json"
        ) as &[u8],
        "pi" => include_bytes!(
            "../../../../test-vectors/thalamus-block-order-declared-v1/pi-session.read.json"
        ) as &[u8],
        "claude-code" => include_bytes!(
            "../../../../test-vectors/thalamus-block-order-declared-v1/claude-code-session.read.json"
        ) as &[u8],
        _ => unreachable!(),
    }
}

/// Thalamus fixtures contain bare result bodies; the runner wraps them in `result`.
fn wrapped(body: &[u8]) -> Value {
    let bare: Value = serde_json::from_slice(body).unwrap();
    serde_json::from_slice(&serde_json::to_vec(&json!({ "result": bare })).unwrap()).unwrap()
}

/// Stored display-fact keys for one entry: its `part_keys` when served, else
/// its part-digest parts.
fn stored_keys(entry: &Value) -> Vec<&str> {
    if let Some(keys) = entry.get("part_keys").and_then(Value::as_array) {
        return keys.iter().map(|key| key.as_str().unwrap()).collect();
    }
    entry["part_digests"]
        .as_array()
        .unwrap()
        .iter()
        .map(|digest| digest["part"].as_str().unwrap())
        .collect()
}

#[test]
fn block_order_role_describe_decodes_and_advertises_the_capability() {
    for host in HOSTS {
        let envelope = wrapped(describe_bytes(host));
        // The same envelope read the `role.describe` transport path uses.
        let reply: Value = parse_envelope("role.describe", &serde_json::to_vec(&envelope).unwrap())
            .unwrap_or_else(|error| panic!("{host}: role.describe refused: {error}"));
        // The typed contract decode stays lenient over the new capability.
        let typed: cortexkit_role_llm_runner::describe::RoleDescribe =
            serde_json::from_value(reply.clone())
                .unwrap_or_else(|error| panic!("{host}: typed describe refused: {error}"));
        assert!(
            typed
                .capabilities
                .iter()
                .any(|group| group == "block_order"),
            "{host}: typed describe keeps block_order"
        );
        // Prefrontal's own capability check reads the declaration.
        assert!(
            mode3_capability_advertised(&reply, "block_order"),
            "{host}: block_order reads as advertised"
        );
        // The companions the contract requires beside the declaration.
        for companion in ["live_events", "read_display_facts", "history_display"] {
            assert!(
                mode3_capability_advertised(&reply, companion),
                "{host}: companion {companion} advertised"
            );
        }
    }
}

#[test]
fn block_order_session_read_decodes_with_tool_call_intact() {
    for (host, ordinal) in [("opencode2", 2), ("pi", 3), ("claude-code", 2)] {
        let bare: Value = serde_json::from_slice(read_bytes(host)).unwrap();
        let entry = &bare["messages"][0];
        // The fixture really carries ordered display facts on an assistant entry.
        assert_eq!(entry["role"], "assistant", "{host}");
        assert!(
            entry["part_orders"]
                .as_array()
                .is_some_and(|orders| orders.len() == 3),
            "{host}: entry carries three part_orders"
        );
        // The runner contract's own order check holds for the fixture.
        let typed_page: cortexkit_role_llm_runner::read::ReadPage =
            serde_json::from_value(bare.clone())
                .unwrap_or_else(|error| panic!("{host}: typed read refused: {error}"));
        assert_eq!(typed_page.messages.len(), 1, "{host}");
        typed_page.messages[0]
            .check_part_orders("assistant", &stored_keys(entry))
            .unwrap_or_else(|error| panic!("{host}: part_orders fail the contract: {error}"));

        // Prefrontal's real page decoder: no refusal, one assistant message.
        let envelope = wrapped(read_bytes(host));
        let wire: Value = parse_envelope("session.read", &serde_json::to_vec(&envelope).unwrap())
            .unwrap_or_else(|error| panic!("{host}: session.read refused: {error}"));
        let page = decode_read_page(wire)
            .unwrap_or_else(|error| panic!("{host}: read page refused: {error}"));
        assert_eq!(page.messages.len(), 1, "{host}");
        assert_eq!(page.messages[0].ordinal, ordinal, "{host}");
        assert_eq!(page.messages[0].role, "assistant", "{host}");

        // The canonical projection keeps text and tool calls without the order facts.
        let snapshot =
            read_snapshot_from_wire_value(serde_json::from_slice(read_bytes(host)).unwrap())
                .unwrap_or_else(|error| panic!("{host}: read snapshot refused: {error}"));
        assert_eq!(snapshot.messages.len(), 1, "{host}");
        let mut saw_text = false;
        let mut saw_call = false;
        for message in &snapshot.messages {
            for part in &message.parts {
                match part {
                    CanonicalPart::Text { text } => {
                        saw_text |= text.contains("Ordered reply");
                    }
                    CanonicalPart::ToolCall { name, call_id, .. } => {
                        saw_call |= name == "conformance_echo"
                            && call_id.as_deref() == Some("call_ordered");
                    }
                    _ => {}
                }
            }
        }
        assert!(saw_text, "{host}: ordered text in the projection");
        assert!(saw_call, "{host}: tool call survives the projection");

        // The transcript projection reports the same turn. It names
        // the tool but never the call id, and carries no display facts.
        let transcript = crate::llm_runner_consumer::service_items::runner_transcript_page(page);
        assert_eq!(
            transcript["messages"].as_array().unwrap().len(),
            1,
            "{host}"
        );
        let flat = serde_json::to_string(&transcript).unwrap();
        assert!(
            flat.contains("Ordered reply"),
            "{host}: transcript keeps text"
        );
        assert!(
            flat.contains("conformance_echo"),
            "{host}: transcript keeps tool name"
        );
        assert!(
            !flat.contains("part_orders"),
            "{host}: transcript carries no display facts"
        );
    }
}

#[test]
fn block_order_display_facts_do_not_change_the_projection() {
    for host in HOSTS {
        let mut bare: Value = serde_json::from_slice(read_bytes(host)).unwrap();
        let with_facts = read_snapshot_from_wire_value(bare.clone())
            .unwrap_or_else(|error| panic!("{host}: read snapshot refused: {error}"));
        for message in bare["messages"].as_array_mut().unwrap() {
            message.as_object_mut().unwrap().remove("part_orders");
            message.as_object_mut().unwrap().remove("part_keys");
            message.as_object_mut().unwrap().remove("part_digests");
        }
        let without_facts = read_snapshot_from_wire_value(bare)
            .unwrap_or_else(|error| panic!("{host}: stripped read refused: {error}"));
        assert_eq!(
            with_facts.messages, without_facts.messages,
            "{host}: part_orders change nothing the readers report"
        );
    }
}

#[test]
fn block_order_model_runner_fallback_facts_decode_the_same_way() {
    // Model Runner's fixture is already result-wrapped; feed it to the envelope
    // read directly.
    let envelope: Value = serde_json::from_slice(FALLBACK_READ).unwrap();
    let wire: Value = parse_envelope("session.read", &serde_json::to_vec(&envelope).unwrap())
        .unwrap_or_else(|error| panic!("fallback: session.read refused: {error}"));
    let page = decode_read_page(wire)
        .unwrap_or_else(|error| panic!("fallback: read page refused: {error}"));
    assert_eq!(page.messages.len(), 4, "fallback: four entries decode");
    // The runner contract's own order check holds for its assistant entries.
    let typed_page: cortexkit_role_llm_runner::read::ReadPage =
        serde_json::from_value(envelope["result"].clone())
            .unwrap_or_else(|error| panic!("fallback: typed read refused: {error}"));
    for (typed_entry, entry) in typed_page
        .messages
        .iter()
        .zip(envelope["result"]["messages"].as_array().unwrap())
    {
        if entry["role"] == "assistant" {
            typed_entry
                .check_part_orders("assistant", &stored_keys(entry))
                .unwrap_or_else(|error| panic!("fallback: part_orders fail the contract: {error}"));
        }
    }
    // Same treatment as the Thalamus reads: answers project, facts ride nowhere.
    let snapshot = read_snapshot_from_wire_value(envelope["result"].clone())
        .unwrap_or_else(|error| panic!("fallback: read snapshot refused: {error}"));
    assert_eq!(
        snapshot.messages.len(),
        4,
        "fallback: four messages project"
    );
    let transcript = crate::llm_runner_consumer::service_items::runner_transcript_page(page);
    let flat = serde_json::to_string(&transcript).unwrap();
    assert!(
        !flat.contains("part_orders"),
        "fallback: transcript carries no display facts"
    );
    let mut stripped = envelope["result"].clone();
    for message in stripped["messages"].as_array_mut().unwrap() {
        message.as_object_mut().unwrap().remove("part_orders");
        message.as_object_mut().unwrap().remove("part_keys");
        message.as_object_mut().unwrap().remove("part_digests");
    }
    let without_facts = read_snapshot_from_wire_value(stripped)
        .unwrap_or_else(|error| panic!("fallback: stripped read refused: {error}"));
    assert_eq!(
        snapshot.messages, without_facts.messages,
        "fallback: part_orders change nothing the readers report"
    );
}
/// v2.1 role.describe bodies (v2.1 keeps the v2 declarations).
fn v2_1_describe_bytes(host: &str) -> &'static [u8] {
    match host {
        "opencode2" => include_bytes!(
            "../../../../test-vectors/thalamus-block-order-declared-v2.1/opencode2-role.describe.json"
        ) as &[u8],
        "pi" => include_bytes!(
            "../../../../test-vectors/thalamus-block-order-declared-v2.1/pi-role.describe.json"
        ) as &[u8],
        "claude-code" => include_bytes!(
            "../../../../test-vectors/thalamus-block-order-declared-v2.1/claude-code-role.describe.json"
        ) as &[u8],
        _ => unreachable!(),
    }
}

/// v2.1 read pages: `kind` is `"session"` for the v2 live page or `"history"`
/// for the new page whose adopted reply carries no `part_orders`.
fn v2_1_read_bytes(host: &str, kind: &str) -> &'static [u8] {
    match (host, kind) {
        ("opencode2", "session") => include_bytes!(
            "../../../../test-vectors/thalamus-block-order-declared-v2.1/opencode2-session.read.json"
        ) as &[u8],
        ("pi", "session") => include_bytes!(
            "../../../../test-vectors/thalamus-block-order-declared-v2.1/pi-session.read.json"
        ) as &[u8],
        ("claude-code", "session") => include_bytes!(
            "../../../../test-vectors/thalamus-block-order-declared-v2.1/claude-code-session.read.json"
        ) as &[u8],
        ("opencode2", "history") => include_bytes!(
            "../../../../test-vectors/thalamus-block-order-declared-v2.1/opencode2-history-session.read.json"
        ) as &[u8],
        ("pi", "history") => include_bytes!(
            "../../../../test-vectors/thalamus-block-order-declared-v2.1/pi-history-session.read.json"
        ) as &[u8],
        ("claude-code", "history") => include_bytes!(
            "../../../../test-vectors/thalamus-block-order-declared-v2.1/claude-code-history-session.read.json"
        ) as &[u8],
        _ => unreachable!(),
    }
}

#[test]
fn block_order_v2_1_role_describe_decodes_and_advertises_the_capability() {
    for host in HOSTS {
        let label = format!("{host}-role.describe.json");
        let envelope = wrapped(v2_1_describe_bytes(host));
        let reply: Value = parse_envelope("role.describe", &serde_json::to_vec(&envelope).unwrap())
            .unwrap_or_else(|error| panic!("{label}: role.describe refused: {error}"));
        let typed: cortexkit_role_llm_runner::describe::RoleDescribe =
            serde_json::from_value(reply.clone())
                .unwrap_or_else(|error| panic!("{label}: typed describe refused: {error}"));
        assert!(
            typed
                .capabilities
                .iter()
                .any(|group| group == "block_order"),
            "{label}: typed describe keeps block_order"
        );
        assert!(
            mode3_capability_advertised(&reply, "block_order"),
            "{label}: block_order reads as advertised"
        );
        for companion in ["live_events", "read_display_facts", "history_display"] {
            assert!(
                mode3_capability_advertised(&reply, companion),
                "{label}: companion {companion} advertised"
            );
        }
    }
}

/// Every decoder that reads `session.read`, over every v2.1 read page. Each
/// assertion names the file and the decoder stage, so a failure reports
/// pass/fail per file and decoder.
#[tokio::test]
async fn block_order_v2_1_all_read_files_decode_through_every_reader() {
    let scratch = prefrontal_core_store::ScratchDir::new("thalamus-block-order-v2-1-reads");
    for (host, kind) in [
        ("opencode2", "session"),
        ("pi", "session"),
        ("claude-code", "session"),
        ("opencode2", "history"),
        ("pi", "history"),
        ("claude-code", "history"),
    ] {
        let file = format!("{host}-{kind}-session.read.json");
        let (ordinals, roles): (Vec<u64>, Vec<&str>) = match (host, kind) {
            ("opencode2", "session") => (vec![2], vec!["assistant"]),
            ("pi", "session") => (vec![3], vec!["assistant"]),
            ("claude-code", "session") => (vec![2], vec!["assistant"]),
            ("opencode2", "history") => (vec![2, 3, 4], vec!["assistant", "user", "assistant"]),
            ("pi", "history") => (
                vec![3, 4, 5, 6],
                vec!["assistant", "system", "user", "assistant"],
            ),
            ("claude-code", "history") => (vec![2, 3, 4], vec!["assistant", "user", "assistant"]),
            _ => unreachable!(),
        };
        let expected_texts: &[&str] = match kind {
            "session" => &["", "Ordered reply"],
            "history" => &[
                "Reply from moved history.",
                "Write a new reply.",
                "Reply from the live turn.",
            ],
            _ => unreachable!(),
        };

        let bare: Value = serde_json::from_slice(v2_1_read_bytes(host, kind))
            .unwrap_or_else(|error| panic!("{file}: fixture is not JSON: {error}"));
        let rows = bare["messages"]
            .as_array()
            .unwrap_or_else(|| panic!("{file}: no messages"));
        assert_eq!(
            rows.len(),
            ordinals.len(),
            "{file}: display facts reader row count"
        );

        // The v2.1 property: a history page mixes one adopted reply with no
        // `part_orders` and one live reply with them; a plain page carries
        // them on its single ordered entry.
        let orders_present: Vec<bool> = rows
            .iter()
            .map(|row| {
                row.get("part_orders")
                    .is_some_and(|orders| orders.as_array().is_some_and(|list| !list.is_empty()))
            })
            .collect();
        match kind {
            "session" => assert!(
                orders_present.iter().all(|present| *present),
                "{file}: typed contract reader fact presence"
            ),
            "history" => {
                assert!(
                    !orders_present[0],
                    "{file}: typed contract reader adopted row carries no part_orders"
                );
                assert!(
                    *orders_present.last().unwrap(),
                    "{file}: typed contract reader live row carries part_orders"
                );
            }
            _ => unreachable!(),
        }

        // The transport decode keeps the bare result body.
        let envelope = wrapped(v2_1_read_bytes(host, kind));
        let wire: Value = parse_envelope("session.read", &serde_json::to_vec(&envelope).unwrap())
            .unwrap_or_else(|error| panic!("{file}: transport reader refused: {error}"));
        assert_eq!(wire, bare, "{file}: transport reader body");

        // The runner contract's own order check holds for every assistant
        // row; empty facts make no claim, so the adopted row passes too.
        let typed_page: cortexkit_role_llm_runner::read::ReadPage =
            serde_json::from_value(bare.clone())
                .unwrap_or_else(|error| panic!("{file}: typed contract reader refused: {error}"));
        assert_eq!(
            typed_page.messages.len(),
            rows.len(),
            "{file}: typed contract reader row count"
        );
        for (typed_entry, entry) in typed_page.messages.iter().zip(rows) {
            if entry["role"] == "assistant" {
                typed_entry
                    .check_part_orders("assistant", &stored_keys(entry))
                    .unwrap_or_else(|error| {
                        panic!("{file}: typed contract reader part_orders: {error}")
                    });
            }
        }

        // Prefrontal's real page decoder: no refusal, rows stay in order.
        let page = decode_read_page(wire)
            .unwrap_or_else(|error| panic!("{file}: display page reader refused: {error}"));
        assert_eq!(
            page.messages.len(),
            rows.len(),
            "{file}: display page reader row count"
        );
        assert_eq!(
            page.messages
                .iter()
                .map(|message| message.ordinal)
                .collect::<Vec<_>>(),
            ordinals,
            "{file}: display page reader ordinal order"
        );
        assert_eq!(
            page.messages
                .iter()
                .map(|message| message.role.as_str())
                .collect::<Vec<_>>(),
            roles,
            "{file}: display page reader roles"
        );

        // The canonical snapshot keeps text and calls in stored order.
        let snapshot = read_snapshot_from_wire_value(bare.clone())
            .unwrap_or_else(|error| panic!("{file}: display snapshot reader refused: {error}"));
        assert_eq!(
            snapshot.messages.len(),
            rows.len(),
            "{file}: display snapshot reader row count"
        );
        let texts: Vec<&str> = snapshot
            .messages
            .iter()
            .flat_map(|message| message.parts.iter())
            .filter_map(|part| match part {
                CanonicalPart::Text { text } => Some(text.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(
            texts, expected_texts,
            "{file}: display snapshot reader text order"
        );
        let mut saw_call = false;
        for message in &snapshot.messages {
            for part in &message.parts {
                if let CanonicalPart::ToolCall { name, call_id, .. } = part {
                    saw_call |=
                        name == "conformance_echo" && call_id.as_deref() == Some("call_ordered");
                }
            }
        }
        assert_eq!(
            saw_call,
            kind == "session",
            "{file}: display snapshot reader tool call"
        );

        // Display facts ride nowhere: stripping them changes nothing.
        let mut stripped = bare.clone();
        for message in stripped["messages"].as_array_mut().unwrap() {
            message.as_object_mut().unwrap().remove("part_orders");
            message.as_object_mut().unwrap().remove("part_keys");
            message.as_object_mut().unwrap().remove("part_digests");
        }
        let without_facts = read_snapshot_from_wire_value(stripped)
            .unwrap_or_else(|error| panic!("{file}: stripped snapshot reader refused: {error}"));
        assert_eq!(
            snapshot.messages, without_facts.messages,
            "{file}: display snapshot reader ignores display facts"
        );

        // The transcript projection reports the same turn in order and never
        // carries the facts.
        let transcript =
            crate::llm_runner_consumer::service_items::runner_transcript_page(page.clone());
        assert_eq!(
            transcript["messages"].as_array().unwrap().len(),
            rows.len(),
            "{file}: transcript reader row count"
        );
        let flat = serde_json::to_string(&transcript).unwrap();
        for text in [
            "Ordered reply",
            "Reply from moved history.",
            "Write a new reply.",
            "Reply from the live turn.",
        ] {
            assert_eq!(
                flat.contains(text),
                expected_texts.contains(&text),
                "{file}: transcript reader keeps text"
            );
        }
        assert_eq!(
            flat.contains("conformance_echo"),
            kind == "session",
            "{file}: transcript reader keeps tool name"
        );
        assert!(
            !flat.contains("part_orders"),
            "{file}: transcript reader carries no display facts"
        );

        // The full-message read quotes prose and tools in place. Pi's system
        // row has no model or user prose.
        for (message, (ordinal, role)) in
            page.messages.iter().zip(ordinals.iter().zip(roles.iter()))
        {
            assert_eq!(
                message.ordinal, *ordinal,
                "{file}: full-message reader ordinal"
            );
            let full =
                crate::llm_runner_consumer::full_message::message_page(&page.messages, *ordinal)
                    .unwrap_or_else(|error| panic!("{file}: full-message reader refused: {error}"));
            assert_eq!(
                full["messages"][0]["role"], *role,
                "{file}: full-message reader role"
            );
            assert_eq!(
                full["messages"][0]["parts"].as_array().unwrap().is_empty(),
                *role == "system",
                "{file}: full-message reader kept parts"
            );
            let full_flat = serde_json::to_string(&full).unwrap();
            assert_eq!(
                full_flat.contains("conformance_echo"),
                kind == "session",
                "{file}: full-message reader keeps tool name"
            );
        }

        // The history reader diagnostics relies on replays the same rows with
        // no gap. The served page drops its continuation cursor so the reader
        // finishes on this page; the cursor is reader mechanics, not fixture
        // content.
        let mut served = page.clone();
        served.next_from_ordinal = None;
        let (observed, gap) =
            crate::llm_runner_consumer::read_complete_transcript_observed(|from| {
                assert_eq!(from, 0, "{file}: history reader starts at zero");
                let served = served.clone();
                async move { Ok::<_, crate::llm_runner_consumer::LlmRunnerConsumerError>(served) }
            })
            .await
            .unwrap_or_else(|error| panic!("{file}: history reader refused: {error}"));
        assert!(gap.is_none(), "{file}: history reader reports no gap");
        assert_eq!(
            observed, snapshot.messages,
            "{file}: history reader matches the snapshot"
        );

        // Sidekick history: no file-reading tool results anywhere in the set,
        // so the projection runs clean and stays empty.
        let reads = crate::sidekick::lanes::reads::from_transcript(scratch.path(), &page);
        assert!(
            reads.is_empty(),
            "{file}: sidekick history reader finds no source reads"
        );

        // Citation reads: the decoded text carries no path:line references.
        let answer = texts.join("\n");
        let failures = crate::sidekick::lanes::citations::check(&answer, scratch.path(), &reads);
        assert!(
            failures.is_empty(),
            "{file}: citation reader reports no failures"
        );

        // Stall watchdog: nothing is in flight without tool calls; the v2
        // live call already completed with its result on OpenCode 2, while
        // the Pi and Claude Code live calls still await theirs.
        let in_flight = crate::worker_liveness::stall_watchdog::in_flight_tool(&snapshot.messages);
        match (host, kind) {
            (_, "history") => assert!(
                in_flight.is_none(),
                "{file}: watchdog reader finds no in-flight call"
            ),
            ("opencode2", "session") => assert!(
                in_flight.is_none(),
                "{file}: watchdog reader finds no in-flight call"
            ),
            (_, "session") => {
                let tool = in_flight
                    .unwrap_or_else(|| panic!("{file}: watchdog reader misses the awaiting call"));
                assert_eq!(
                    tool.name, "conformance_echo",
                    "{file}: watchdog reader call name"
                );
                assert_eq!(tool.key, "call_ordered", "{file}: watchdog reader call key");
            }
            _ => unreachable!(),
        }
    }
}
