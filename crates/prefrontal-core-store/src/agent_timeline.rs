//! Read the status and item events shown in an agent's board timeline.

use std::collections::BTreeMap;

#[cfg(test)]
use prefrontal_core::rooms::types::RoomIdentity;
use prefrontal_core::rooms::{BoardLane, BoardLaneItemState};
use serde_json::{json, Value};

use crate::board_records::{self, Change, ChangeEntry, Item};
use crate::{AlfonsoCoreStore, CoreStoreError};

pub struct TimelineRow {
    pub seq: i64,
    pub ordinal: usize,
    /// Opaque native entry identity, `b<seq>.<ordinal>`. The prefix separates
    /// it from pre-switch room IDs; the pair is also the cursor key, so the ID
    /// survives re-reads and page splits.
    pub id: String,
    pub event: Value,
}

fn entry(seq: i64, ordinal: usize, event: Value) -> TimelineRow {
    TimelineRow {
        seq,
        ordinal,
        id: format!("b{seq}.{ordinal}"),
        event,
    }
}

#[cfg(test)]
fn items(body: &Value) -> BTreeMap<&str, &Value> {
    body["props"]["items"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|item| Some((item["id"].as_str()?, item)))
        .collect()
}

#[cfg(test)]
fn wait(item: &Value) -> Option<Value> {
    Some(json!({"on":item["wait"]["on"].as_str()?, "ref":item["wait"]["ref"].as_str()?}))
}

#[cfg(test)]
fn diff(body: &Value, previous: Option<&Value>, at: i64) -> Vec<Value> {
    let lane_id = body["blockId"].as_str().unwrap_or_default();
    let lane_title = body["digest"]["title"]
        .as_str()
        .or_else(|| body["props"]["title"].as_str())
        .unwrap_or_default();
    if body["retired"] == true {
        return vec![
            json!({"kind":"lane","atMs":at,"laneId":lane_id,"laneTitle":lane_title,"change":"retired"}),
        ];
    }
    let current = items(body);
    let Some(previous) = previous else {
        return vec![
            json!({"kind":"lane","atMs":at,"laneId":lane_id,"laneTitle":lane_title,"change":"added","itemCount":current.len()}),
        ];
    };
    let old = items(previous);
    let mut events = Vec::new();
    for (id, item) in &current {
        let prior = old.get(id);
        let change = match prior {
            None => "added",
            Some(prior)
                if item["state"] != prior["state"]
                    || (item["state"] == "blocked" && wait(prior) != wait(item)) =>
            {
                "state"
            }
            _ => continue,
        };
        let mut event = json!({"kind":"item","atMs":at,"laneId":lane_id,"laneTitle":lane_title,
            "itemId":id,"itemText":item["text"].as_str().unwrap_or_default(),"change":change});
        if let Some(prior) = prior {
            for (key, value) in [("from", &prior["state"]), ("to", &item["state"])] {
                if value
                    .as_str()
                    .is_some_and(|state| matches!(state, "pending" | "active" | "blocked" | "done"))
                {
                    event[key] = value.clone();
                }
            }
            if item["state"] == "blocked" {
                if let Some(wait) = wait(item) {
                    event["wait"] = wait;
                }
            }
        }
        events.push(event);
    }
    for (id, item) in old {
        if !current.contains_key(id) {
            events.push(json!({"kind":"item","atMs":at,"laneId":lane_id,"laneTitle":lane_title,
                "itemId":id,"itemText":item["text"].as_str().unwrap_or_default(),"change":"removed"}));
        }
    }
    // Within a snapshot, ascending change and item ID define a stable diff ordinal.
    events.sort_by(|a, b| {
        a["change"]
            .as_str()
            .cmp(&b["change"].as_str())
            .then_with(|| a["itemId"].as_str().cmp(&b["itemId"].as_str()))
    });
    events
}

impl AlfonsoCoreStore {
    /// Page by time, then operation sequence and a stable presentation ordinal.
    pub fn agent_timeline(
        &self,
        agent: &str,
        before: Option<(i64, usize)>,
        limit: usize,
    ) -> Result<Vec<TimelineRow>, CoreStoreError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        self.with_read(|conn| {
            let mut operation = Vec::<ChangeEntry>::new();
            let mut result = Vec::new();
            board_records::visit_changes_backwards(conn, agent, before.map(|c| c.0), |entry| {
                if operation
                    .first()
                    .is_some_and(|first| first.seq != entry.seq)
                {
                    append_operation(&mut result, &operation, before, limit)?;
                    operation.clear();
                    if result.len() == limit {
                        return Ok(false);
                    }
                }
                operation.push(entry);
                Ok(true)
            })?;
            append_operation(&mut result, &operation, before, limit)?;
            Ok(result)
        })
    }
}

fn item_wait(item: &Item) -> Option<(&str, &str)> {
    let wait = item.wait.as_ref()?;
    Some((&wait.on, wait.reference.as_deref()?))
}

fn append_operation(
    result: &mut Vec<TimelineRow>,
    operation: &[ChangeEntry],
    before_cursor: Option<(i64, usize)>,
    limit: usize,
) -> rusqlite::Result<()> {
    let Some(first) = operation.first().filter(|_| result.len() < limit) else {
        return Ok(());
    };
    let mut lanes = BTreeMap::new();
    let mut events = Vec::new();
    for change in operation.iter().rev() {
        match &change.change {
            Change::Lane { before, after, .. } => {
                let lane = &after.value.lane;
                let at = change.occurred_at;
                let own_event = if lane.retired_at.is_some() {
                    Some(
                        json!({"kind":"lane","atMs":at,"laneId":lane.id,"laneTitle":lane.title,"change":"retired"}),
                    )
                } else if before.is_none() {
                    let items = operation
                        .iter()
                        .filter(|change| {
                            matches!(&change.change,
                        Change::Item { after: Some(item), .. } if item.lane_id == lane.id)
                        })
                        .count();
                    Some(
                        json!({"kind":"lane","atMs":at,"laneId":lane.id,"laneTitle":lane.title,"change":"added","itemCount":items}),
                    )
                } else {
                    None
                };
                lanes.insert(lane.id.as_str(), (lane.title.as_str(), own_event.is_some()));
                events.extend(own_event);
            }
            Change::Block { after, .. }
                if after.value.lane == BoardLane::Status
                    && after.value.kind == "status"
                    && after.value.retired_at.is_none() =>
            {
                let props: Value = serde_json::from_str(&after.value.props)
                    .map_err(|err| rusqlite::Error::ToSqlConversionFailure(Box::new(err)))?;
                if let Some(text) = props["text"].as_str().or_else(|| props["title"].as_str()) {
                    let mut status = json!({"kind":"status","atMs":change.occurred_at,"text":text});
                    if let Some(state) = props["state"].as_str() {
                        status["state"] = json!(state);
                    }
                    events.push(status);
                }
            }
            _ => {}
        }
    }
    for change in operation {
        let Change::Item { before, after, .. } = &change.change else {
            continue;
        };
        let Some(item) = after.as_ref().or(before.as_ref()) else {
            continue;
        };
        let Some(&(title, false)) = lanes.get(item.lane_id.as_str()) else {
            continue;
        };
        let blocked = item.state == BoardLaneItemState::Blocked;
        let kind = match (before, after) {
            (None, Some(_)) => "added",
            (Some(_), None) => "removed",
            (Some(old), Some(_))
                if old.state != item.state || (blocked && item_wait(old) != item_wait(item)) =>
            {
                "state"
            }
            _ => continue,
        };
        let mut event = json!({"kind":"item","atMs":change.occurred_at,"laneId":item.lane_id,
            "laneTitle":title,"itemId":item.id,"itemText":item.text,"change":kind});
        if kind == "state" {
            event["from"] = json!(before.as_ref().unwrap().state);
            event["to"] = json!(item.state);
            if blocked {
                if let Some((on, reference)) = item_wait(item) {
                    event["wait"] = json!({"on":on,"ref":reference});
                }
            }
        }
        events.push(event);
    }
    events.sort_by(|a, b| {
        a["change"]
            .as_str()
            .cmp(&b["change"].as_str())
            .then_with(|| a["itemId"].as_str().cmp(&b["itemId"].as_str()))
    });
    for (ordinal, event) in events.into_iter().enumerate() {
        if before_cursor.is_some_and(|c| c.0 == first.seq && ordinal <= c.1) {
            continue;
        }
        result.push(entry(first.seq, ordinal, event));
        if result.len() == limit {
            break;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_core::rooms::types::BoardPostInput;
    use prefrontal_core::rooms::types::BoardUpdateInput;

    fn snapshot(items: Value) -> Value {
        json!({"blockId":"ln_test","kind":"lane","rev":1,"digest":{"title":"Delivery"},"props":{"items":items}})
    }

    #[test]
    fn agent_timeline_diff_add_remove_state_block_and_reopen() {
        let initial = snapshot(json!([
            {"id":"done","text":"Ship","state":"active"},
            {"id":"block","text":"Review","state":"active"},
            {"id":"removed","text":"Old wording","state":"active","changed_at_ms":1}
        ]));
        assert_eq!(
            diff(&initial, None, 10),
            [
                json!({"kind":"lane","atMs":10,"laneId":"ln_test","laneTitle":"Delivery","change":"added","itemCount":3})
            ]
        );
        let next = snapshot(json!([
            {"id":"done","text":"Ship","state":"done","changed_at_ms":18},
            {"id":"block","text":"Review","state":"blocked","changed_at_ms":19,"wait":{"on":"CI","ref":"artifact:ci","since_ms":15}},
            {"id":"new","text":"New wording","state":"active"}
        ]));
        let events = diff(&next, Some(&initial), 20);
        assert_eq!(
            events
                .iter()
                .map(|e| (e["change"].as_str().unwrap(), e["itemId"].as_str().unwrap()))
                .collect::<Vec<_>>(),
            [
                ("added", "new"),
                ("removed", "removed"),
                ("state", "block"),
                ("state", "done")
            ]
        );
        assert!(events.iter().all(|e| e["atMs"] == 20));
        assert_eq!(events[2]["from"], "active");
        assert_eq!(events[2]["to"], "blocked");
        assert_eq!(events[2]["wait"], json!({"on":"CI","ref":"artifact:ci"}));
        assert_eq!(events[3]["to"], "done");
        let reopened = diff(&initial, Some(&next), 30);
        assert!(reopened
            .iter()
            .any(|e| e["itemId"] == "done" && e["from"] == "done" && e["to"] == "active"));
        let mut retired = next.clone();
        retired["retired"] = json!(true);
        assert_eq!(
            diff(&retired, Some(&next), 40),
            [
                json!({"kind":"lane","atMs":40,"laneId":"ln_test","laneTitle":"Delivery","change":"retired"})
            ]
        );
        for from in ["pending", "active", "blocked", "done"] {
            for to in ["pending", "active", "blocked", "done"] {
                let before = snapshot(json!([{"id":"x","text":"Work","state":from}]));
                let after = snapshot(json!([{"id":"x","text":"Work","state":to}]));
                let changes = diff(&after, Some(&before), 50);
                assert_eq!(changes.len(), usize::from(from != to));
                if from != to {
                    assert_eq!(changes[0]["from"], from);
                    assert_eq!(changes[0]["to"], to);
                }
            }
        }
    }

    #[test]
    fn agent_timeline_restate_ignores_metadata_but_observes_wait_identity() {
        let initial = snapshot(
            json!([{"id":"a","text":"Ship","state":"blocked","wait":{"on":"CI","ref":"artifact:ci","since_ms":10}}]),
        );
        let mut restated = initial.clone();
        restated["props"]["items"][0]["eta_ms"] = json!(200);
        restated["props"]["items"][0]["follow_up"] = json!("Tomorrow");
        restated["props"]["items"][0]["changed_at_ms"] = json!(100);
        restated["props"]["items"][0]["wait"]["since_ms"] = json!(50);
        restated["props"]["items"][0]["wait"]["resolution"] = json!("pending");
        assert!(diff(&restated, Some(&initial), 100).is_empty());
        for key in ["on", "ref"] {
            let mut changed = restated.clone();
            changed["props"]["items"][0]["wait"][key] = json!("changed");
            let events = diff(&changed, Some(&initial), 100);
            assert_eq!(events.len(), 1);
            assert_eq!(events[0]["change"], "state");
            assert_eq!(events[0]["from"], "blocked");
            assert_eq!(events[0]["to"], "blocked");
        }
    }

    /// Native IDs carry the same position as the cursor, with a separate prefix.
    fn assert_ids_match_cursor_keys(rows: &[TimelineRow]) {
        for row in rows {
            assert_eq!(row.id, format!("b{}.{}", row.seq, row.ordinal));
        }
    }

    fn ids(rows: &[TimelineRow]) -> Vec<String> {
        rows.iter().map(|row| row.id.clone()).collect()
    }

    #[test]
    fn agent_timeline_native_ids_do_not_parse_as_pre_switch_ids() {
        use crate::agent_registry::AgentRole;
        use crate::board_test_fixture::Fixture;

        let parse_pre_switch_id = |id: &str| -> Option<(i64, usize)> {
            let (seq, ordinal) = id.split_once('.')?;
            Some((seq.parse().ok()?, ordinal.parse().ok()?))
        };
        let fixture = Fixture::fresh();
        let store = AlfonsoCoreStore::open(&fixture.descriptor).unwrap();
        store
            .seed_board_boot_agent_for_tests("ag_timeline", "timeline-head", AgentRole::Head)
            .unwrap();
        let owner = RoomIdentity::new("opencode", "timeline-head");
        store
            .board_owner_post(
                &owner,
                &BoardPostInput {
                    lane: prefrontal_core::rooms::BoardWriteLane::Status,
                    block_type: Some("status".into()),
                    rev: Some(1),
                    props: Some(json!({"text":"Working"})),
                    text: None,
                    block_id: Some("status.main".into()),
                    send_id: "timeline-status".into(),
                    now: Some(100),
                },
            )
            .unwrap();
        let rows = store.agent_timeline("ag_timeline", None, 50).unwrap();
        assert_eq!(rows.len(), 1);
        let row = &rows[0];
        let pre_switch_id = format!("{}.{}", row.seq, row.ordinal);
        assert_eq!(
            parse_pre_switch_id(&pre_switch_id),
            Some((row.seq, row.ordinal))
        );
        assert_eq!(
            parse_pre_switch_id(&row.id),
            None,
            "native ID {} parses as a pre-switch ID",
            row.id
        );
    }

    #[test]
    fn agent_timeline_ids_stay_unique_across_a_first_and_next_page() {
        let (_dir, store) = fixture();
        // One board update changes two items in the same lane, so a single
        // board operation yields several diff entries that only the ordinal separates.
        let owner = RoomIdentity::new("opencode", "head-b");
        let update = |first: &str, second: &str, at| {
            let result = store
                .board_owner_update(
                    &owner,
                    &BoardUpdateInput {
                        ops: vec![json!({"op":"lane","lane":{"title":"Paged lane","status":"Working","items":[{"text":"First","state":first},{"text":"Second","state":second}]}})],
                        now: Some(at),
                    },
                )
                .unwrap();
            assert_eq!(result.refused_count, 0);
        };
        update("active", "active", 20_000_000_100);
        update("done", "done", 20_000_000_200);
        // The next page is read the way the module reads it: one more row than
        // the limit, so a limit of 1 still looks ahead past its own last row.
        let page = |before: Option<(i64, usize)>| {
            let mut rows = store.agent_timeline("agent_bbbbbbbb", before, 2).unwrap();
            rows.truncate(1);
            rows
        };
        let mut first = page(None);
        let cursor = first.last().map(|row| (row.seq, row.ordinal));
        let next = page(cursor);
        first.extend(next);
        let page = first;
        assert!(page.len() > 1);
        assert!(
            page.windows(2).any(|rows| rows[0].seq == rows[1].seq),
            "the page boundary splits one event's diff"
        );
        assert_ids_match_cursor_keys(&page);
        let mut unique = ids(&page);
        unique.sort();
        unique.dedup();
        assert_eq!(unique.len(), page.len(), "ids repeat across the page split");
        let all = store.agent_timeline("agent_bbbbbbbb", None, 50).unwrap();
        assert_ids_match_cursor_keys(&all);
        assert!(page
            .iter()
            .all(|row| all.iter().any(|other| other.id == row.id)));
    }

    #[test]
    fn agent_timeline_rereads_and_equal_clock_status_posts_keep_distinct_ids() {
        let (_dir, store) = fixture();
        let reread = || ids(&store.agent_timeline("agent_aaaaaaaa", None, 50).unwrap());
        let before = reread();
        assert!(!before.is_empty());
        assert_eq!(before, reread());
        for send_id in ["equal-clock-a", "equal-clock-b"] {
            store
                .board_owner_post(
                    &RoomIdentity::new("opencode", "head-a"),
                    &BoardPostInput {
                        lane: prefrontal_core::rooms::BoardWriteLane::Status,
                        block_type: Some("status".into()),
                        rev: None,
                        props: Some(json!({"text":"Same words","state":"working"})),
                        text: None,
                        block_id: Some("status.main".into()),
                        send_id: send_id.into(),
                        now: Some(20_000_000_500),
                    },
                )
                .unwrap();
        }
        let rows = store.agent_timeline("agent_aaaaaaaa", None, 50).unwrap();
        assert_ids_match_cursor_keys(&rows);
        let statuses: Vec<_> = rows
            .iter()
            .filter(|row| row.event["text"] == "Same words")
            .collect();
        assert_eq!(statuses.len(), 2);
        assert_eq!(statuses[0].event["atMs"], statuses[1].event["atMs"]);
        assert_ne!(statuses[0].id, statuses[1].id);
        let mut unique = ids(&rows);
        unique.sort();
        unique.dedup();
        assert_eq!(unique.len(), rows.len());
    }

    fn fixture() -> (crate::ScratchDir, AlfonsoCoreStore) {
        let dir = crate::ScratchDir::new("agent-timeline");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "timeline",
            dir.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        crate::agent_details_fixtures::seed(&store).unwrap();
        crate::agent_details_fixtures::seed_timeline(&store, 20_000_000_000).unwrap();
        (dir, store)
    }

    #[test]
    fn agent_timeline_merges_equal_clocks_and_pages_stably_with_old_status() {
        let (_dir, store) = fixture();
        let agent = "agent_aaaaaaaa";
        let all = store.agent_timeline(agent, None, 50).unwrap();
        assert_eq!(all[0].event["kind"], "status");
        assert_eq!(all[1].event["kind"], "lane");
        assert_eq!(all[0].event["atMs"], all[1].event["atMs"]);
        assert!(all[0].seq > all[1].seq);
        assert_eq!(all.last().unwrap().event["text"], "An early status post");
        let history = store.agent_status_history(agent, 20_000_000_000).unwrap();
        assert!(history
            .iter()
            .all(|r| r.text.as_deref() != Some("An early status post")));
        let mut cursor = None;
        let mut seen = Vec::new();
        loop {
            let page = store.agent_timeline(agent, cursor, 1).unwrap();
            let Some(row) = page.into_iter().next() else {
                break;
            };
            cursor = Some((row.seq, row.ordinal));
            seen.push(row.event);
            if seen.len() == 1 {
                post_status(&store, "head-a", "Newer post", "newer", 20_000_000_001);
            }
        }
        assert_eq!(seen, all.into_iter().map(|r| r.event).collect::<Vec<_>>());
    }

    fn post_status(store: &AlfonsoCoreStore, session: &str, text: &str, send_id: &str, now: i64) {
        store
            .board_owner_post(
                &RoomIdentity::new("opencode", session),
                &BoardPostInput {
                    lane: prefrontal_core::rooms::BoardWriteLane::Status,
                    block_type: Some("status".into()),
                    rev: None,
                    props: Some(json!({"text":text,"state":"working"})),
                    text: None,
                    block_id: Some("status.main".into()),
                    send_id: send_id.into(),
                    now: Some(now),
                },
            )
            .unwrap();
    }

    #[test]
    fn agent_timeline_only_reads_the_selected_agents_board() {
        let (_dir, store) = fixture();
        assert!(store
            .agent_timeline("agent_bbbbbbbb", None, 50)
            .unwrap()
            .is_empty());
        let before = ids(&store.agent_timeline("agent_aaaaaaaa", None, 50).unwrap());
        post_status(
            &store,
            "head-b",
            "Foreign status",
            "foreign",
            20_000_000_000,
        );
        let own = store.agent_timeline("agent_aaaaaaaa", None, 50).unwrap();
        assert_eq!(ids(&own), before);
        assert!(own.iter().all(|r| r.event["text"] != "Foreign status"));
        let foreign = store.agent_timeline("agent_bbbbbbbb", None, 50).unwrap();
        assert_eq!(foreign.len(), 1);
        assert_eq!(foreign[0].event["text"], "Foreign status");
    }

    #[test]
    fn agent_timeline_real_lane_writes_link_consecutive_snapshots() {
        let (_dir, store) = fixture();
        let owner = RoomIdentity::new("opencode", "head-b");
        let update = |state: &str, at| {
            let result=store.board_owner_update(&owner,&BoardUpdateInput{ops:vec![json!({"op":"lane","lane":{"title":"Real lane","status":"Working","items":[{"text":"Ship it","state":state}]}})],now:Some(at)}).unwrap();
            assert_eq!(result.refused_count, 0);
        };
        update("active", 100);
        update("done", 200);
        update("done", 300);
        let rows = store.agent_timeline("agent_bbbbbbbb", None, 50).unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].id, format!("b{}.0", rows[0].seq));
        assert_eq!(rows[1].id, format!("b{}.0", rows[1].seq));
        assert_ne!(rows[0].id, rows[1].id);
        assert_eq!(rows[0].event["change"], "state");
        assert_eq!(rows[0].event["to"], "done");
        assert_eq!(rows[0].event["atMs"], 200);
        assert_eq!(rows[1].event["kind"], "lane");
        assert_eq!(rows[1].event["change"], "added");
        assert_eq!(rows[0].event["laneId"], rows[1].event["laneId"]);
    }
}
