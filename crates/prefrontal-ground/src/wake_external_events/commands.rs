//! Delivery policy for inbox readiness and ask push, and receipt recovery for
//! peer messages shown in already-completed legacy wakes.

use chrono::{NaiveDate, TimeZone, Timelike, Utc};

use chrono_tz::Tz;
use prefrontal_core::wakes::render::sanitize_wake_value;
use prefrontal_core_store::agent_registry::AgentRow;
use prefrontal_core_store::wake_policy::{
    resolve_effective_policy, EffectiveWakePolicy, QuietWindow, ScopeStamp, UrgencyAction,
    WakeScopeKind, WakeSourceKind,
};
use prefrontal_core_store::{AlfonsoCoreStore, CoreStoreError};
use serde_json::Value;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeliveryPolicyDecision {
    pub action: UrgencyAction,
    pub quiet: bool,
    pub held_until_ms: Option<i64>,
}

pub use prefrontal_core::wakes::render::RenderMode;

/// The workspace rung is the workspace the agent's project is placed in (see
/// `placement_workspace_sql`), not the agent row's stored workspace_id, which
/// often holds the project id instead of a workspace.
fn scope_chain(
    store: &AlfonsoCoreStore,
    agent: &AgentRow,
) -> Result<Vec<ScopeStamp>, CoreStoreError> {
    let mut chain = vec![ScopeStamp {
        kind: WakeScopeKind::Agent,
        key: agent.agent_id.clone(),
    }];
    if let Some(project_id) = &agent.project_id {
        chain.push(ScopeStamp {
            kind: WakeScopeKind::Project,
            key: project_id.clone(),
        });
    }
    if let Some(workspace_id) = store.agent_placement_workspace(agent)? {
        chain.push(ScopeStamp {
            kind: WakeScopeKind::Workspace,
            key: workspace_id,
        });
    }
    chain.push(ScopeStamp {
        kind: WakeScopeKind::Global,
        key: String::new(),
    });
    Ok(chain)
}

pub fn effective_policy_for_agent(
    store: &AlfonsoCoreStore,
    agent: &AgentRow,
    source_kind: WakeSourceKind,
    source_key: &str,
) -> Result<EffectiveWakePolicy, CoreStoreError> {
    let rows = store
        .wake_policy_rows_for_source(source_kind, source_key)
        .map_err(|error| CoreStoreError::new(error.to_string()))?;
    Ok(resolve_effective_policy(
        &scope_chain(store, agent)?,
        source_kind,
        source_key,
        &rows,
    ))
}

pub fn effective_policy_for_readiness_agent(
    store: &AlfonsoCoreStore,
    agent: &prefrontal_core_store::inbox::read_cache::ReadinessAgent,
    source_kind: WakeSourceKind,
    source_key: &str,
) -> Result<EffectiveWakePolicy, CoreStoreError> {
    let mut chain = vec![ScopeStamp {
        kind: WakeScopeKind::Agent,
        key: agent.agent_id.clone(),
    }];
    if let Some(project) = &agent.project_id {
        chain.push(ScopeStamp {
            kind: WakeScopeKind::Project,
            key: project.clone(),
        });
    }
    if let Some(workspace) = &agent.placement_workspace_id {
        chain.push(ScopeStamp {
            kind: WakeScopeKind::Workspace,
            key: workspace.clone(),
        });
    }
    chain.push(ScopeStamp {
        kind: WakeScopeKind::Global,
        key: String::new(),
    });
    let rows = store
        .wake_policy_rows_for_source(source_kind, source_key)
        .map_err(|error| CoreStoreError::new(error.to_string()))?;
    Ok(resolve_effective_policy(
        &chain,
        source_kind,
        source_key,
        &rows,
    ))
}

fn parse_hh_mm(raw: &str) -> Option<(u32, u32)> {
    let (hour, minute) = raw.split_once(':')?;
    let hour = hour.parse::<u32>().ok()?;
    let minute = minute.parse::<u32>().ok()?;
    (hour < 24 && minute < 60).then_some((hour, minute))
}

fn local_minute_at(now_ms: i64, zone: Tz) -> Option<(NaiveDate, u32)> {
    let utc = Utc.timestamp_millis_opt(now_ms).single()?;
    let local = utc.with_timezone(&zone);
    Some((
        local.date_naive(),
        local.time().hour() * 60 + local.time().minute(),
    ))
}

fn quiet_minutes(window: &QuietWindow) -> Option<(u32, u32)> {
    let (start_hour, start_minute) = parse_hh_mm(&window.start_local)?;
    let (end_hour, end_minute) = parse_hh_mm(&window.end_local)?;
    Some((start_hour * 60 + start_minute, end_hour * 60 + end_minute))
}

/// Evaluate a wall-clock window in its stored IANA zone. An equal start and
/// end denotes an all-day quiet window; an overnight window wraps midnight.
/// A zone absent from this build's timezone data remains quiet: delayed wakes
/// are visible to the operator, while an unintended overnight delivery is not.
pub fn quiet_window_contains(window: &QuietWindow, now_ms: i64) -> bool {
    let zone = match window.zone.parse::<Tz>() {
        Ok(zone) => zone,
        Err(_) => return true,
    };
    let Some((start, end)) = quiet_minutes(window) else {
        return false;
    };
    let Some((_, minute)) = local_minute_at(now_ms, zone) else {
        return false;
    };
    match start.cmp(&end) {
        std::cmp::Ordering::Less => (start..end).contains(&minute),
        std::cmp::Ordering::Greater => minute >= start || minute < end,
        std::cmp::Ordering::Equal => true,
    }
}

/// Find the first permitted instant using the same predicate as delivery.
/// Searching real time includes the first close in a repeated hour and skips
/// nonexistent spring-forward minutes without choosing a different wall-time rule.
pub fn quiet_window_end_ms(window: &QuietWindow, now_ms: i64) -> Option<i64> {
    window.zone.parse::<Tz>().ok()?;
    let (start, end) = quiet_minutes(window)?;
    if start == end || !quiet_window_contains(window, now_ms) {
        return None;
    }
    let mut held = now_ms;
    for _ in 0..2880 {
        let allowed = held.checked_add(60_000)?;
        if !quiet_window_contains(window, allowed) {
            let mut low = held;
            let mut high = allowed;
            while high - low > 1 {
                let middle = low + (high - low) / 2;
                if quiet_window_contains(window, middle) {
                    low = middle;
                } else {
                    high = middle;
                }
            }
            return Some(high);
        }
        held = allowed;
    }
    None
}

/// Find a permission shared by every attached room policy. A union that never
/// opens is held indefinitely rather than spinning or emitting a partial digest.
pub fn first_permitted_quiet_instant(windows: &[QuietWindow], now: i64) -> i64 {
    let mut permission = now;
    for _ in 0..4096 {
        let mut next = permission;
        for window in windows {
            if quiet_window_contains(window, permission) {
                let Some(end) =
                    quiet_window_end_ms(window, permission).filter(|end| *end > permission)
                else {
                    return i64::MAX;
                };
                next = next.max(end);
            }
        }
        if next == permission {
            return permission;
        }
        permission = next;
    }
    i64::MAX
}

/// Apply the delivery-time policy. A blocked wake always degrades to a rider;
/// it is never deleted. `last_delivered_at` is source-instance specific.
/// Evaluate the delivery policy for one item. Urgent channel posts bypass
/// quiet hours and pacing; other sources may do so when their policy allows
/// a breakthrough.
pub fn evaluate_delivery_policy(
    policy: &EffectiveWakePolicy,
    now_ms: i64,
    last_delivered_at: Option<i64>,
    snooze_until_ms: Option<i64>,
    is_breakthrough: bool,
    is_urgent: bool,
) -> DeliveryPolicyDecision {
    let mut action = policy.urgency_action.value.unwrap_or(UrgencyAction::Wake);
    let break_through = policy.break_through.value.unwrap_or(false) && is_breakthrough;
    let urgent = is_urgent;
    let quiet = policy
        .quiet
        .value
        .as_ref()
        .is_some_and(|window| quiet_window_contains(window, now_ms));
    let held_until_ms = policy
        .quiet
        .value
        .as_ref()
        .and_then(|window| quiet_window_end_ms(window, now_ms));

    if action == UrgencyAction::Wake
        && !break_through
        && !urgent
        && (quiet || snooze_until_ms.is_some_and(|until| now_ms < until))
    {
        action = UrgencyAction::Piggyback;
    }
    if action == UrgencyAction::Wake && !break_through && !urgent {
        if let (Some(floor), Some(last)) = (policy.min_interval_ms.value, last_delivered_at) {
            if now_ms.saturating_sub(last) < floor {
                action = UrgencyAction::Piggyback;
            }
        }
    }
    DeliveryPolicyDecision {
        action,
        quiet,
        held_until_ms: quiet.then_some(held_until_ms).flatten(),
    }
}

const PEER_BODY_BYTE_CAP: usize = 4096;
const PEER_BODY_PREVIEW_CHAR_CAP: usize = 160;

fn peer_render_mode(value: &Value, mode: RenderMode) -> RenderMode {
    if value.get("urgency").and_then(Value::as_str) == Some("high") {
        RenderMode::Idle
    } else {
        mode
    }
}

fn peer_value_is_fully_rendered(value: &Value, mode: RenderMode) -> bool {
    if let Some(body) = value.get("body").and_then(Value::as_str) {
        !peer_body_needs_read(body, peer_render_mode(value, mode))
    } else {
        // Before raw fields, high and low summaries included the whole
        // body, while normal inbox messages were only read pointers.
        value.get("summary").and_then(Value::as_str).is_some()
            && matches!(
                value.get("peer_urgency").and_then(Value::as_str),
                Some("high" | "low")
            )
    }
}

/// For a delivery made before the planner recorded full renders: whether the
/// prompt text the host acknowledged shows this message whole, with no read
/// hint for it. The render mode was not stored, so either mode qualifies when
/// its full rendering is present in the text. A busy teaser is shorter than
/// the whole body and an over-long idle body is cut, so neither can match.
pub fn peer_value_shown_whole_in(value: &Value, pmid: &str, delivered: &str) -> bool {
    let Some(body) = value.get("body").and_then(Value::as_str) else {
        return peer_value_is_fully_rendered(value, RenderMode::Idle);
    };
    let pmid = value.get("pmid").and_then(Value::as_str).unwrap_or(pmid);
    if delivered.contains(&peer_read_hint(&sanitize_wake_value(pmid))) {
        return false;
    }
    [RenderMode::Idle, RenderMode::Busy]
        .into_iter()
        .any(|mode| {
            let mode = peer_render_mode(value, mode);
            !peer_body_needs_read(body, mode) && delivered.contains(&render_peer_body(body, mode))
        })
}

/// Boot pass: mark read the peer messages that an already-completed wake
/// delivery showed whole before full-render records existed. Each qualifying
/// message gets its full-render record; because its delivery prompt already
/// completed, the store marks it read on insert. Idempotent: a recorded or
/// read message is never offered again. Returns the number of records written.
pub fn backfill_peer_full_render_reads(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    now: i64,
) -> Result<usize, prefrontal_core_store::CoreStoreError> {
    let mut recorded = 0;
    for candidate in store.bus_peer_full_render_candidates()? {
        let Ok(value) = serde_json::from_str::<Value>(&candidate.machine_value_json) else {
            continue;
        };
        if peer_value_shown_whole_in(&value, &candidate.message_id, &candidate.delivered_text) {
            // If recording one message fails, log it and carry on with the rest.
            match store.bus_record_peer_full_render(
                &candidate.recipient_agent_id,
                &candidate.effect_id,
                std::slice::from_ref(&candidate.message_id),
                now,
            ) {
                Ok(inserted) => recorded += inserted,
                Err(error) => eprintln!(
                    "[wake] peer full-render backfill skipped {}: {error}",
                    candidate.message_id
                ),
            }
        }
    }
    Ok(recorded)
}

fn render_peer_body(body: &str, mode: RenderMode) -> String {
    if mode == RenderMode::Busy {
        let collapsed = body.split_whitespace().collect::<Vec<_>>().join(" ");
        let mut chars = collapsed.chars();
        let mut teaser: String = chars.by_ref().take(PEER_BODY_PREVIEW_CHAR_CAP).collect();
        if chars.next().is_some() {
            teaser.push('…');
        }
        return sanitize_wake_value(&teaser);
    }
    let mut end = body.len().min(PEER_BODY_BYTE_CAP);
    while !body.is_char_boundary(end) {
        end -= 1;
    }
    // Sanitize each line with the shared wake sanitizer, then restore the line
    // breaks as indented continuations. Untrusted headings stay inside the item.
    let mut rendered = body[..end]
        .replace("\r\n", "\n")
        .replace('\r', "\n")
        .split('\n')
        .map(sanitize_wake_value)
        .collect::<Vec<_>>()
        .join("\n  ");
    if end < body.len() {
        rendered.push_str(&format!(
            "… ({} more bytes; read the full text)",
            body.len() - end
        ));
    }
    rendered
}

fn peer_body_needs_read(body: &str, mode: RenderMode) -> bool {
    match mode {
        RenderMode::Busy => {
            let collapsed = body.split_whitespace().collect::<Vec<_>>().join(" ");
            collapsed.chars().count() > PEER_BODY_PREVIEW_CHAR_CAP
        }
        RenderMode::Idle => body.len() > PEER_BODY_BYTE_CAP,
    }
}

fn peer_read_hint(sanitized_pmid: &str) -> String {
    format!("peer_inbox(action=\"read\", pmid={sanitized_pmid})")
}

#[cfg(test)]
mod tests {
    use prefrontal_core::rooms::RoomIdentity;
    use prefrontal_core_store::agent_registry::{
        AgentResidence, AgentRole, AgentRow, CreateAgentRow, ResidenceHarness, ResidenceState,
    };
    use prefrontal_core_store::wake_policy::{
        EffectiveField, ScopeStamp, WakeScopeKind, RESOLUTION_MOST_SPECIFIC_WINS,
    };
    use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests};
    use serde_json::json;

    use super::*;

    fn field<T>(value: Option<T>) -> EffectiveField<T> {
        EffectiveField {
            value,
            winning_scope: Some(ScopeStamp {
                kind: WakeScopeKind::Project,
                key: "project-a".to_owned(),
            }),
            resolution: RESOLUTION_MOST_SPECIFIC_WINS,
        }
    }

    fn policy(action: UrgencyAction) -> EffectiveWakePolicy {
        EffectiveWakePolicy {
            urgency_action: field(Some(action)),
            min_interval_ms: field(None),
            coalesce_window_ms: field(Some(0)),
            debounce_ms: field(None),
            debounce_cap_ms: field(None),
            quiet: field(None),
            break_through: field(Some(false)),
        }
    }

    #[test]
    fn peer_boot_backfill_marks_only_completed_full_deliveries_read() {
        use prefrontal_core::effects::store::EffectStore;
        let (store, agent, path) = delivery_fixture_with_path("peer-backfill");
        let writer_before = store.writer_access_call_count();
        assert_eq!(backfill_peer_full_render_reads(&store, 0).unwrap(), 0);
        assert_eq!(store.writer_access_call_count(), writer_before);
        let long = format!("{}\nFinish with this detail.", "full message ".repeat(30));
        let mut next_fire = 0_u64;
        let mut deliver = |id: &str, mode: RenderMode, complete: bool| {
            next_fire += 1;
            let body = json!({"kind":"peer_message","from_agent":"MAPLE","from_session_id":"maple","from_harness":"opencode","content":long});
            store
                .queue_agent_delivery(
                    &agent.agent_id,
                    Some(id),
                    &"c".repeat(64),
                    body.to_string().as_bytes(),
                    "normal",
                    None,
                    None,
                    None,
                    false,
                )
                .unwrap();
            // Build the pre-inbox records directly: this test checks historical
            // receipt backfill, not the current peer admission path.
            rusqlite::Connection::open(&path)
                .unwrap()
                .execute_batch("DELETE FROM inbox_receipt; DELETE FROM inbox_item;")
                .unwrap();
            let effect = format!("wake-{id}");
            let text = if mode == RenderMode::Idle {
                long.replace('\n', "\n  ")
            } else {
                format!("A preview. peer_inbox(action=\"read\", pmid={id})")
            };
            let conn = rusqlite::Connection::open(&path).unwrap();
            prefrontal_core_store::bus_peer::register_functions(&conn).unwrap();
            let tx = conn.unchecked_transaction().unwrap();
            tx.execute("INSERT INTO effect_intent(effect_id,effect_type,target_session,owner_provider,intent_epoch,transport,payload_json,status,next_reconcile_at,created_at) VALUES(?1,'prompt_session','session','prov',0,'live_server',?2,'sent_pending',30010,10)",rusqlite::params![effect,json!({"parts":[{"type":"text","text":text}]}).to_string()]).unwrap();
            let fire_id = format!("wf_{next_fire:016x}");
            tx.execute("INSERT INTO wake_fire(fire_id,agent_id,source_kind,source_key,input_key,user_prose,machine_value_json,delivery_action,due_at,created_at)
                VALUES(?1,?2,'peer_message','MAPLE',?3,'Peer delivery',?4,'wake',1,1)",
                rusqlite::params![fire_id, agent.agent_id, id, json!({"sender":"MAPLE","pmid":id,"body":long,"urgency":"normal","one_way":false}).to_string()]).unwrap();
            // Stamping the old fire also stamps the message via the legacy trigger.
            tx.execute("UPDATE wake_fire SET delivered_at=10,acked_at=10,effect_id=?2,payload_hash=?3 WHERE fire_id=?1",
                rusqlite::params![fire_id, effect, "d".repeat(64)]).unwrap();
            tx.commit().unwrap();
            if complete {
                store
                    .settle_intent(
                        &effect,
                        0,
                        &prefrontal_core::effects::types::IntentOutcome::Completed {
                            result_json: "{}".into(),
                        },
                        20,
                    )
                    .unwrap();
            }
        };
        deliver("pm_idle_done", RenderMode::Idle, true);
        deliver("pm_busy_done", RenderMode::Busy, true);
        deliver("pm_idle_pending", RenderMode::Idle, false);
        let read = |id: &str| -> Option<i64> {
            rusqlite::Connection::open(&path)
                .unwrap()
                .query_row("SELECT read_at FROM peer_messages WHERE id=?1", [id], |r| {
                    r.get(0)
                })
                .unwrap()
        };
        assert_eq!(read("pm_idle_done"), None);
        assert_eq!(backfill_peer_full_render_reads(&store, 30).unwrap(), 1);
        assert_eq!(read("pm_idle_done"), Some(20));
        assert_eq!(read("pm_busy_done"), None, "a teaser is not a read");
        assert_eq!(
            read("pm_idle_pending"),
            None,
            "an unsettled delivery is not a read"
        );
        let writer_before = store.writer_access_call_count();
        assert_eq!(backfill_peer_full_render_reads(&store, 40).unwrap(), 0);
        assert_eq!(store.writer_access_call_count(), writer_before);
        store
            .settle_intent(
                "wake-pm_idle_pending",
                0,
                &prefrontal_core::effects::types::IntentOutcome::Completed {
                    result_json: "{}".into(),
                },
                45,
            )
            .unwrap();
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.execute_batch(
            "CREATE TRIGGER reject_test_peer_render BEFORE INSERT ON peer_full_render
             WHEN NEW.message_id = 'pm_idle_pending' BEGIN SELECT RAISE(ABORT, 'test write failure'); END;",
        )
        .unwrap();
        assert_eq!(backfill_peer_full_render_reads(&store, 46).unwrap(), 0);
        assert_eq!(read("pm_idle_pending"), None);
        conn.execute_batch("DROP TRIGGER reject_test_peer_render;")
            .unwrap();
        assert_eq!(backfill_peer_full_render_reads(&store, 50).unwrap(), 1);
        assert_eq!(read("pm_idle_pending"), Some(45));
    }

    fn delivery_fixture(label: &str) -> (AlfonsoCoreStore, AgentRow) {
        let (store, agent, _) = delivery_fixture_with_path(label);
        (store, agent)
    }

    /// [`delivery_fixture`], also returning the SQLite file so a test can set
    /// state that no store operation writes directly.
    fn delivery_fixture_with_path(label: &str) -> (AlfonsoCoreStore, AgentRow, std::path::PathBuf) {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root = prefrontal_test_support::scratch_root().join(format!(
            "prefrontal-wake-{label}-{}-{nonce}",
            std::process::id()
        ));
        std::fs::create_dir_all(&root).unwrap();
        let store = open_migrated_for_tests(&dev_descriptor(
            &format!("wake-{label}-{nonce}"),
            root.join("core.sqlite").to_string_lossy(),
        ))
        .unwrap();
        let local_machine = store.ensure_local_machine_binding().unwrap();
        let agent = store
            .create_agent_row(&CreateAgentRow {
                name: "Wake Head".to_owned(),
                tag: "head".to_owned(),
                role: AgentRole::Head,
                project_id: Some("project-a".to_owned()),
                workspace_id: None,
                persona_ref: None,
                residence: AgentResidence {
                    machine_id: local_machine.machine_id,
                    harness: ResidenceHarness::OpenCode,
                    address_json: r#"{"server":"server","session":"session","version":1}"#
                        .to_owned(),
                    epoch: 0,
                    state: ResidenceState::Live,
                },
                created_at_ms: 1,
            })
            .unwrap();
        (store, agent, root.join("core.sqlite"))
    }

    #[test]
    fn iana_quiet_window_flips_between_zone_east_and_west_at_same_instant() {
        let instant = Utc
            .with_ymd_and_hms(2026, 1, 15, 12, 0, 0)
            .single()
            .unwrap()
            .timestamp_millis();
        let tokyo = QuietWindow {
            start_local: "20:00".to_owned(),
            end_local: "23:00".to_owned(),
            zone: "Asia/Tokyo".to_owned(),
        };
        let los_angeles = QuietWindow {
            zone: "America/Los_Angeles".to_owned(),
            ..tokyo.clone()
        };
        assert!(quiet_window_contains(&tokyo, instant));
        assert!(!quiet_window_contains(&los_angeles, instant));
    }

    #[test]
    fn unparseable_quiet_zone_suppresses_delivery_during_every_hour() {
        let window = QuietWindow {
            start_local: "20:00".to_owned(),
            end_local: "23:00".to_owned(),
            zone: "Not/AZone".to_owned(),
        };
        for hour in 0..24 {
            let instant = Utc
                .with_ymd_and_hms(2026, 1, 15, hour, 0, 0)
                .single()
                .unwrap()
                .timestamp_millis();
            assert!(
                quiet_window_contains(&window, instant),
                "unparseable zones must remain quiet at hour {hour}"
            );
        }
    }

    #[test]
    fn min_interval_suppression_degrades_to_piggyback() {
        let mut policy = policy(UrgencyAction::Wake);
        policy.min_interval_ms = field(Some(60_000));
        let decision = evaluate_delivery_policy(&policy, 100_000, Some(50_001), None, false, false);
        assert_eq!(decision.action, UrgencyAction::Piggyback);
    }

    #[test]
    fn board_retired_item_wait_is_distinct_from_done_in_reads() {
        use prefrontal_core::rooms::BoardUpdateInput;

        let (store, waiter) = delivery_fixture("board-retired-item-wait");
        let peer = "ag_retiring_peer";
        store
            .seed_board_boot_agent_for_tests(peer, "session-peer", AgentRole::Head)
            .unwrap();
        store.with_board_write_for_test(|conn| conn.execute(
            "INSERT INTO flow_template_instance(flow_id,template,version,agent_id,expires_at,seq,state,next_fire_at_ms,fire_is_due) VALUES('timer','reminder',1,?1,9999999999999,1,'live',3600000,1)",
            [peer],
        )).unwrap();
        let update = |session, now, ops| {
            let result = store
                .board_owner_update(
                    &RoomIdentity::new("opencode", session),
                    &BoardUpdateInput {
                        now: Some(now),
                        ops,
                    },
                )
                .unwrap();
            assert_eq!(result.refused_count, 0, "{result:?}");
            result
        };
        let targets = update(
            "session-peer",
            1000,
            vec![json!({"op":"lane","lane":{
                "title":"Peer deliveries", "status":"open", "items":[
                    {"text":"Timer work", "state":"blocked", "wait":{"ref":"flow:timer"}},
                    {"text":"Finished work", "state":"active"}
                ]
            }})],
        );
        let target_lane = &targets.results[0]["result"];
        let target_lane_id = target_lane["blockId"].as_str().unwrap();
        let refs = [0, 1].map(|index: usize| {
            format!(
                "item:{peer}/{}",
                target_lane["items"][index]["id"].as_str().unwrap()
            )
        });
        let created = update(
            "session",
            2000,
            vec![json!({"op":"lane","lane":{
                "title":"Dependents", "status":"open", "items":[
                    {"text":"Wait for timer work", "state":"blocked", "wait":{"ref":refs[0]}},
                    {"text":"Wait for finished work", "state":"blocked", "wait":{"ref":refs[1]}}
                ]
            }})],
        );
        let waiting_lane = &created.results[0]["result"];
        let waiting_id = |index: usize| waiting_lane["items"][index]["id"].as_str().unwrap();
        update(
            "session-peer",
            3000,
            vec![json!({
                "op":"item", "lane":target_lane_id, "item":"Finished work", "state":"done"
            })],
        );
        let board = |now| {
            store
                .board_agent_state_with_change_seq(&waiter.agent_id, now)
                .unwrap()
                .1
        };
        let before = board(3500);
        let before_wire = json!(before);
        assert_eq!(
            before_wire["laneBlocks"][0]["items"][0]["wait"]["ref_state"],
            "pending"
        );
        assert_eq!(before_wire["laneBlocks"][0]["items"][0]["eta_ms"], 3600000);
        update(
            "session-peer",
            4000,
            vec![json!({"op":"retire_lane", "id":target_lane_id})],
        );
        let now = 2_000_000;
        let after = board(now);
        assert_ne!(before.version, after.version);
        let wire = json!(after);
        let items = &wire["laneBlocks"][0]["items"];
        let retired = &items[0]["wait"];
        assert_eq!(retired["ref_state"], "terminal");
        assert_eq!(retired["ref_terminal_at_ms"], 4000);
        assert_eq!(retired["resolution"], "ended_without_resolving");
        assert_eq!(retired["target_item_state"], "blocked");
        assert!(items[0].get("eta_ms").is_none());
        let done = &items[1]["wait"];
        assert_eq!(done["ref_state"], "terminal");
        assert_eq!(done["ref_terminal_at_ms"], 3000);
        assert!(done.get("target_item_state").is_none());
        assert!(done.get("resolution").is_none());
        let reply = crate::board_render::render(
            &json!({"args":{"verb":"show"}, "reply":{"state":wire}, "now_ms":now}),
        )
        .unwrap();
        let rendered = reply["rendered_text"].as_str().unwrap();
        let line = |reference: &str| {
            rendered
                .lines()
                .find(|line| line.contains(reference))
                .unwrap()
        };
        assert!(
            line(&refs[0]).contains("lane retired, item not done: blocked"),
            "{rendered}"
        );
        assert!(!line(&refs[0]).contains("DONE"), "{rendered}");
        assert!(line(&refs[1]).contains("(DONE "), "{rendered}");

        let incoming = store
            .flow_board_waits_on_agent(peer, None, 16, now)
            .unwrap();
        let row = |index| {
            incoming
                .iter()
                .map(|(_, row)| row)
                .find(|row| row["item_id"] == waiting_id(index))
                .unwrap()
        };
        assert_eq!(row(0)["ref_state"], "terminal");
        assert_eq!(row(0)["resolution"], "ended_without_resolving");
        assert_eq!(row(0)["target_item_state"], "blocked");
        assert_eq!(row(1)["ref_state"], "terminal");
        assert!(row(1).get("target_item_state").is_none());
        assert!(row(1).get("resolution").is_none());
        let reverse = crate::board_render::render_waits_on_me([row(0), row(1)]);
        assert!(
            reverse.lines().any(|line| line.contains(waiting_id(0))
                && line.ends_with("(lane retired, item not done: blocked)")),
            "{reverse}"
        );
        assert!(
            reverse
                .lines()
                .any(|line| line.contains(waiting_id(1)) && line.ends_with("(DONE)")),
            "{reverse}"
        );
    }
}
