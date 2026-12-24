use crate::llm_runner_consumer::broca_head_provider_code_tests::thalamus_block_order::{
    stored_keys, wrapped,
};
use crate::llm_runner_consumer::*;
use prefrontal_core::manager::canonical::CanonicalPart;
use serde_json::Value;

/// v2.1 read pages: `kind` is `"session"` for the v2 live page or `"history"`
/// for the new page whose adopted reply carries no `part_orders`.
fn v2_1_read_bytes(host: &str, kind: &str) -> &'static [u8] {
    match (host, kind) {
        ("opencode2", "session") => include_bytes!(
            "../../../../../../test-vectors/thalamus-block-order-declared-v2.1/opencode2-session.read.json"
        ) as &[u8],
        ("pi", "session") => include_bytes!(
            "../../../../../../test-vectors/thalamus-block-order-declared-v2.1/pi-session.read.json"
        ) as &[u8],
        ("claude-code", "session") => include_bytes!(
            "../../../../../../test-vectors/thalamus-block-order-declared-v2.1/claude-code-session.read.json"
        ) as &[u8],
        ("opencode2", "history") => include_bytes!(
            "../../../../../../test-vectors/thalamus-block-order-declared-v2.1/opencode2-history-session.read.json"
        ) as &[u8],
        ("pi", "history") => include_bytes!(
            "../../../../../../test-vectors/thalamus-block-order-declared-v2.1/pi-history-session.read.json"
        ) as &[u8],
        ("claude-code", "history") => include_bytes!(
            "../../../../../../test-vectors/thalamus-block-order-declared-v2.1/claude-code-history-session.read.json"
        ) as &[u8],
        _ => unreachable!(),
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
