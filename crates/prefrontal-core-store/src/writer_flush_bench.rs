//! Measure writer calls on a fresh store, with the production WAL checkpoint policy.
//!
//! Run from the workspace root on macOS, with TMPDIR on the internal disk:
//! `cargo test --release --locked -p prefrontal-core-store --lib writer_flush_bench::writer_flush_latency -- --ignored --exact --nocapture --test-threads=1`

use std::time::{Duration, Instant};

use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};
use prefrontal_core::rooms::types::{BoardUpdateInput, RoomIdentity};
use prefrontal_test_support::ScratchDir;
use serde_json::json;

use crate::agent_registry::AgentRole;
use crate::inbox::{
    ActivityObservation, BytesCommit, BytesReply, ClaimReply, ClaimTrigger, InboxClaim,
    InboxContext, InboxTarget, ReceiptOutcome, RenderedMember,
};
use crate::{dev_descriptor, AlfonsoCoreStore};

const SAMPLES: usize = 500;
const WARMUP: usize = 20;
const HEAD: &str = "ag_writer_flush_bench";
const HEAD_SESSION: &str = "bench-head-session";
const TASK: &str = "bg_writer_flush_bench";
const NOW_MS: i64 = 1_800_000_000_000;
const INBOX_PARAGRAPH: &str = "The verification run completed, but the follow-up is still open. \
    Review the stored output, compare the affected rows against the expected result, and post \
    your conclusion to the project room before closing the item. ";

fn report_writer_pragmas(store: &AlfonsoCoreStore) {
    store
        .with_conn(|conn| {
            let sqlite: String = conn.query_row("SELECT sqlite_version()", [], |row| row.get(0))?;
            let journal: String =
                conn.pragma_query_value(None, "journal_mode", |row| row.get(0))?;
            let pragma = |name| conn.pragma_query_value::<i64, _>(None, name, |row| row.get(0));
            let synchronous = pragma("synchronous")?;
            let fullfsync = pragma("fullfsync")?;
            let checkpoint_fullfsync = pragma("checkpoint_fullfsync")?;
            let wal_autocheckpoint = pragma("wal_autocheckpoint")?;
            assert_eq!(journal, "wal");
            println!(
                "sqlite={sqlite} journal_mode={journal} synchronous={synchronous} \
                 fullfsync={fullfsync} checkpoint_fullfsync={checkpoint_fullfsync} \
                 wal_autocheckpoint={wal_autocheckpoint}"
            );
            Ok(())
        })
        .unwrap();
}

fn summarize(label: &str, samples: &mut [Duration]) {
    assert_eq!(samples.len(), SAMPLES);
    samples.sort_unstable();
    let quantile_ms = |percent: usize| {
        let rank = (percent * samples.len()).div_ceil(100);
        samples[rank - 1].as_secs_f64() * 1_000.0
    };
    let mean_ms = samples.iter().sum::<Duration>().as_secs_f64() * 1_000.0 / samples.len() as f64;
    println!(
        "{label}: n={} p50={:.3} ms p95={:.3} ms p99={:.3} ms mean={mean_ms:.3} ms",
        samples.len(),
        quantile_ms(50),
        quantile_ms(95),
        quantile_ms(99),
    );
}

fn inbox_writes(
    store: &AlfonsoCoreStore,
    target: &InboxTarget,
    epoch: i64,
    i: usize,
    now: i64,
) -> [Duration; 3] {
    let text = format!("Follow-up {i}: {}", INBOX_PARAGRAPH.repeat(6));
    let notice = Notice::new(
        format!("bench-notice-{i}"),
        Content::text(text.clone()),
        Attention::Wake,
    );
    let context = InboxContext::core("writer-flush-bench", Attention::Wake);
    let start = Instant::now();
    let result = store.inbox_insert(&context, target, &notice, &[], now);
    let insert = start.elapsed();
    let reply = result.unwrap().unwrap();
    assert_ne!(reply.replayed, Some(true));
    let item_id = reply.item_id.unwrap();

    let request = InboxClaim {
        target: target.clone(),
        candidate_ids: vec![item_id.clone()],
        trigger: ClaimTrigger::Wake,
        expected_residence_epoch: epoch,
        observation: ActivityObservation {
            boot_id: "bench-adapter".into(),
            sequence: i as i64 + 1,
            idle: true,
            capabilities: json!({}),
        },
        ride_only_ids: vec![],
        now_ms: now + 1,
    };
    let start = Instant::now();
    let result = store.inbox_claim(&request);
    let claim = start.elapsed();
    let reply = result.unwrap();
    let ClaimReply::Claimed(claimed) = reply else {
        panic!("expected a new claim, got {reply:?}");
    };
    assert_eq!(claimed.items.len(), 1);

    // Prepare a real sending attempt, but only time the receipt that settles it.
    let bytes = text.into_bytes();
    let attempt_id = claimed.attempt.attempt_id;
    assert_eq!(
        store
            .inbox_commit_bytes(&BytesCommit {
                attempt_id: attempt_id.clone(),
                members: vec![RenderedMember {
                    item_id,
                    kept: true,
                    render_failed: false,
                    counted_only: false,
                }],
                bytes_hash: blake3::hash(&bytes).to_hex().to_string(),
                bytes,
                wire_request: json!({"session": HEAD_SESSION}),
                named_unconfirmed: vec![],
                ride_only_ids: vec![],
                now_ms: now + 2,
            })
            .unwrap(),
        BytesReply::Ready
    );
    assert!(store.inbox_mark_sending(&attempt_id, now + 3).unwrap());
    let start = Instant::now();
    let result = store.inbox_receipt(&attempt_id, &ReceiptOutcome::Landed, now + 4);
    let receipt = start.elapsed();
    assert_eq!(result.unwrap().changed_items, 1);
    [insert, claim, receipt]
}

fn seed_board(store: &AlfonsoCoreStore, owner: &RoomIdentity) -> (String, String) {
    let reply = store
        .board_owner_tool_update(
            owner,
            &BoardUpdateInput {
                ops: vec![json!({"op":"lane", "lane":{
                    "title":"Store rollout",
                    "status":"Validating the upgrade against the current writer workload",
                    "items":[
                        {"text":"Collect latency measurements for all writer paths", "state":"active"},
                        {"text":"Review the durability trade-off with the team", "state":"pending"}
                    ]
                }})],
                now: Some(NOW_MS - 1),
            },
        )
        .unwrap();
    let result = &reply.results[0]["result"];
    (
        result["blockId"].as_str().unwrap().into(),
        result["items"][0]["id"].as_str().unwrap().into(),
    )
}

fn update_board(
    store: &AlfonsoCoreStore,
    owner: &RoomIdentity,
    lane: &str,
    item: &str,
    i: usize,
    now: i64,
) -> Duration {
    let state = if i % 2 == 0 { "pending" } else { "active" };
    let input = BoardUpdateInput {
        ops: vec![json!({"op":"item", "lane":lane, "item":item, "state":state,
            "follow_up":format!("Review the checkout result after verification step {i}")})],
        now: Some(now),
    };
    let start = Instant::now();
    let result = store.board_owner_tool_update(owner, &input);
    let elapsed = start.elapsed();
    let reply = &result.unwrap().results[0];
    assert_eq!(reply["result"]["rev"], i + 2, "{reply}");
    elapsed
}

fn seed_run(store: &AlfonsoCoreStore) {
    store.with_conn(|conn| conn.execute(
        "INSERT INTO manager_task(background_task_id,session_id,parent_session_id,owner_provider_id,
           launch_idempotency_key,substrate,agent,status_snapshot,task_state,recovery_state,
           time_created,time_updated,started_at,progress_json,worktree_json,substrate_run_json)
         VALUES(?1,'bench-worker','bench-parent','broca','bench-launch','broca','mason','running','running','live',
           ?2,?2,?2,'{}','{}','{}')",
        rusqlite::params![TASK, NOW_MS - 1],
    )).unwrap();
}

fn observe_run(store: &AlfonsoCoreStore, i: usize, now: i64) -> Duration {
    let raw = json!({
        "active_run_id":"run_writer_flush_bench",
        "latest_run_id":"run_writer_flush_bench",
        "last_control_event_at":now,
        "control_step_cursor":i,
        "usage":{"input_tokens":2800 + 80 * i,"output_tokens":120 + 20 * i}
    })
    .to_string();
    let start = Instant::now();
    let result = store.set_task_run_observation(TASK, Some(&raw), None, now);
    let elapsed = start.elapsed();
    result.unwrap();
    elapsed
}

#[test]
#[ignore = "manual macOS internal-disk writer latency benchmark"]
fn writer_flush_latency() {
    let scratch = ScratchDir::new("writer-flush-bench");
    let path = scratch.path().join("store.sqlite");
    println!("store={}", path.display());
    let store = AlfonsoCoreStore::open_cut_release(&dev_descriptor(
        "writer-flush-bench",
        path.to_string_lossy(),
    ))
    .unwrap();
    report_writer_pragmas(&store);

    let owner = RoomIdentity::new("opencode", HEAD_SESSION);
    store
        .seed_board_agent_for_tests(HEAD, &owner, AgentRole::Head)
        .unwrap();
    let target = InboxTarget::Head(HEAD.into());
    let epoch = store
        .inbox_target_residence(&target)
        .unwrap()
        .unwrap()
        .epoch;
    let (lane, item) = seed_board(&store, &owner);
    seed_run(&store);

    let mut samples: [Vec<Duration>; 5] = std::array::from_fn(|_| Vec::with_capacity(SAMPLES));
    for i in 0..WARMUP + SAMPLES {
        let now = NOW_MS + 10 * i as i64;
        let [insert, claim, receipt] = inbox_writes(&store, &target, epoch, i, now);
        let board = update_board(&store, &owner, &lane, &item, i, now + 5);
        let run = observe_run(&store, i, now + 6);
        if i >= WARMUP {
            for (samples, elapsed) in samples.iter_mut().zip([insert, claim, receipt, board, run]) {
                samples.push(elapsed);
            }
        }
    }
    for (label, samples) in [
        "inbox insert",
        "claim + attempt",
        "delivery receipt",
        "board item update",
        "hot run observation",
    ]
    .into_iter()
    .zip(&mut samples)
    {
        summarize(label, samples);
    }
}
