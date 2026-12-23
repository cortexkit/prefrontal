use super::*;
use prefrontal_core::rooms::{RoomIdentity, RoomMemberRecord};

#[cfg(test)]
thread_local! {
    static ENCODED_BYTES: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
}

fn encode(value: &Value) -> Vec<u8> {
    let bytes = super::encode(value);
    #[cfg(test)]
    ENCODED_BYTES.with(|counter| {
        if let Some(total) = counter.get() {
            counter.set(Some(total + bytes.len()));
        }
    });
    bytes
}

struct PostState {
    can_post: Value,
    can_ack: Value,
    extras: RoomExtras,
    agent_seats: BTreeMap<String, RoomIdentity>,
}

impl PostState {
    fn from_reply(mut reply: Value, members: &[RoomMemberRecord]) -> Self {
        let extras = RoomExtras::take_from(&mut reply);
        Self {
            can_post: reply["canPost"].take(),
            can_ack: reply["canAck"].take(),
            extras,
            agent_seats: members
                .iter()
                .filter_map(|member| Some((member.agent_id.clone()?, member.identity.clone())))
                .collect(),
        }
    }
}

struct PostNotice {
    body: Value,
    served: i64,
    backlog: bool,
}

impl Watch {
    async fn read_posts(
        &self,
        served_seq: i64,
        limit: u64,
    ) -> Result<(PostState, Option<PostNotice>), ReadFailure> {
        let mut params = self.readmit().map_err(ReadFailure::Refusal)?;
        params["sinceSeq"] = json!(served_seq);
        params["limit"] = json!(limit);
        let state = Arc::clone(&self.state);
        let route = self.route.clone();
        blocking(move || {
            let route_root = route.as_ref().and_then(|route| {
                route
                    .caller_project_from_stamp_or_unstamped_route()
                    .folder
                    .map(std::path::Path::to_path_buf)
            });
            let (mut room, notice) = crate::dispatch::read_wire::dispatch_room_posts_read(
                params,
                &state.store,
                route_root.as_deref(),
                |reply, members, events| {
                    let room = PostState::from_reply(reply, members);
                    let notice = pack_posts(events, limit as usize, &room)?;
                    Ok((room, notice))
                },
            )?;
            room.extras.resolve_expiry(&state)?;
            Ok((room, notice))
        })
        .await
        .ok_or_else(ReadFailure::worker_failed)?
        .map_err(op_failure)
    }
}

fn event_seq(event: &Value) -> Option<i64> {
    event.get("seq").and_then(Value::as_i64)
}

fn posts_changes(events: &[Value], served_seq: i64, read: &PostState) -> Value {
    read.extras.attach(json!({
        "kind": "changes",
        "events": events,
        "servedSeq": served_seq,
        "canPost": read.can_post,
        "canAck": read.can_ack,
    }))
}

/// Pull only what fits in one notice plus the first event that doesn't fit.
/// Do not advance past that event unless the notice sends a resync marker for its sequence.
fn pack_posts<E>(
    mut events: impl Iterator<Item = Result<Value, E>>,
    limit: usize,
    room: &PostState,
) -> Result<Option<PostNotice>, E> {
    let Some(first) = events.next().transpose()? else {
        return Ok(None);
    };
    // Measure the fixed fields with an empty event array and subtract the
    // placeholder zero so each candidate can use its own servedSeq width.
    let envelope_bytes = encode(&posts_changes(&[], 0, room)).len() - 1;
    let mut events_bytes = 0;
    let mut taken = Vec::new();
    let mut served = 0;
    let mut backlog = false;
    for event in std::iter::once(Ok(first)).chain(events).take(limit) {
        let event = event?;
        let seq = event_seq(&event).expect("rendered room event has an integer sequence");
        let next_bytes = events_bytes + encode(&event).len() + usize::from(!taken.is_empty());
        let seq_bytes = seq.unsigned_abs().checked_ilog10().unwrap_or(0) as usize
            + 1
            + usize::from(seq.is_negative());
        if envelope_bytes + next_bytes + seq_bytes > NOTICE_BOUND {
            if taken.is_empty() {
                return Ok(Some(PostNotice {
                    body: posts_resync(seq, room),
                    served: seq,
                    backlog: true,
                }));
            }
            backlog = true;
            break;
        }
        events_bytes = next_bytes;
        served = seq;
        taken.push(event);
    }
    Ok(Some(PostNotice {
        body: posts_changes(&taken, served, room),
        served,
        backlog: backlog || taken.len() == limit,
    }))
}

fn posts_resync(served_seq: i64, read: &PostState) -> Value {
    read.extras
        .resync(json!({"kind": "resync", "servedSeq": served_seq}))
}

#[cfg(test)]
pub(super) mod perf_tests {
    use super::*;

    fn pack(events: &[Value], limit: usize, room: &PostState) -> (Value, i64) {
        let packed = pack_posts(
            events
                .iter()
                .cloned()
                .map(Ok::<_, std::convert::Infallible>),
            limit,
            room,
        )
        .unwrap()
        .unwrap();
        (packed.body, packed.served)
    }

    /// Build a reference notice by greedily packing an eagerly read store page.
    pub(in crate::phone_watch) fn eager_notice(
        reply: Value,
        limit: usize,
    ) -> Option<(Value, i64, bool)> {
        let room = PostState::from_reply(reply.clone(), &[]);
        let events = reply["events"].as_array().unwrap();
        let mut served = event_seq(events.first()?)?;
        let fixed_bytes = encode(&posts_changes(&[], 0, &room)).len() - 1;
        let mut bytes = 0;
        let mut taken = 0;
        for event in events.iter().take(limit) {
            let seq = event_seq(event).unwrap();
            let next_bytes = bytes + encode(event).len() + usize::from(taken != 0);
            if fixed_bytes + next_bytes + seq.to_string().len() > NOTICE_BOUND {
                if taken == 0 {
                    return Some((posts_resync(seq, &room), seq, true));
                }
                break;
            }
            bytes = next_bytes;
            served = seq;
            taken += 1;
        }
        let more = events.len() >= limit || taken < events.len();
        Some((posts_changes(&events[..taken], served, &room), served, more))
    }

    #[test]
    fn room_posts_notice_encodes_linear_bytes_for_a_full_page() {
        fn measure(count: usize) -> (usize, usize) {
            let events = (1..=count)
                .map(|seq| json!({"seq": seq, "kind": "post", "text": "x".repeat(256)}))
                .collect::<Vec<_>>();
            let read = PostState {
                can_post: json!(true),
                can_ack: json!(true),
                extras: RoomExtras::default(),
                agent_seats: BTreeMap::new(),
            };
            ENCODED_BYTES.with(|counter| counter.set(Some(0)));
            let (notice, served) = pack(&events, count, &read);
            let emitted = encode(&notice).len();
            let processed = ENCODED_BYTES.with(|counter| counter.replace(None).unwrap());
            assert_eq!(served, count as i64);
            assert_eq!(notice["events"].as_array().unwrap().len(), count);
            assert!(emitted <= NOTICE_BOUND);
            (processed, emitted)
        }

        let small = measure(16);
        let large = measure(256);
        eprintln!("encoded vs emitted bytes: 16 events={small:?}, 256 events={large:?}");
        assert!(
            large.0 <= 4 * large.1,
            "encoded vs emitted bytes: 16 events={small:?}, 256 events={large:?}"
        );
    }

    #[test]
    fn room_posts_notice_preserves_wire_bytes_at_the_bound() {
        let mut events = vec![
            json!({"seq": 9, "text": "quote: \"\nλ"}),
            json!({"seq": 10, "text": ""}),
        ];
        let read = PostState {
            can_post: json!(true),
            can_ack: json!(false),
            extras: RoomExtras {
                hub: Some(json!({"work": "a\\b"})),
                entries: Some(json!([{"state": "pending"}])),
                expires_at: None,
            },
            agent_seats: BTreeMap::new(),
        };
        let initial_size = encode(&posts_changes(&events, 10, &read)).len();
        let padding = "x".repeat(NOTICE_BOUND - initial_size);
        events[1]["text"] = json!(padding);
        let exactly = encode(&posts_changes(&events, 10, &read));
        assert_eq!(exactly.len(), NOTICE_BOUND);
        let (notice, served) = pack(&events, 2, &read);
        assert_eq!(served, 10);
        assert!(encode(&notice) == exactly, "the exact-bound notice changed");

        events[1]["text"] = json!(padding + "x");
        let (notice, served) = pack(&events, 2, &read);
        assert_eq!(served, 9);
        assert_eq!(notice, posts_changes(&events[..1], 9, &read));

        let (notice, served) = pack(&events[1..], 1, &read);
        assert_eq!(served, 10);
        assert_eq!(notice, posts_changes(&events[1..], 10, &read));

        events[1]["text"] = json!("x".repeat(NOTICE_BOUND));
        let (notice, served) = pack(&events[1..], 1, &read);
        assert_eq!(served, 10);
        assert_eq!(notice, posts_resync(10, &read));
    }
}

pub(super) async fn run_posts(w: Watch) -> HandlerOutcome {
    let mut served_seq = w
        .params
        .get("sinceSeq")
        .and_then(Value::as_i64)
        .unwrap_or(0);
    // The byte bound can stop the scan before this per-notice event cap.
    let limit = w
        .params
        .get("limit")
        .and_then(Value::as_u64)
        .unwrap_or(MAX_ROOM_EVENTS_PER_READ)
        .clamp(1, MAX_ROOM_EVENTS_PER_READ);
    let store = Arc::clone(&w.state.store);
    let tables = w.op.input_tables().expect("room posts read store tables");
    let mut feed = FeedWake::new(&store, &tables);
    let notify = Arc::clone(&feed.notify);
    let mut delivered_permissions: Option<(Value, Value)> = None;
    let mut delivered_extras = RoomExtras::default();
    let mut delivered_seats: Option<BTreeMap<String, RoomIdentity>> = None;
    let mut expiry = None;
    let mut retry_at: Option<Instant> = None;
    let mut backlog = true;
    let mut next_read = Instant::now();
    loop {
        if !backlog {
            loop {
                let feed_due = feed.dirty().then_some(next_read);
                let due = due_at(next_read, &[feed_due, retry_at, expiry]);
                tokio::select! {
                    biased;
                    _ = w.stopped() => return HandlerOutcome::Streamed,
                    _ = notify.notified() => { feed.absorb(); }
                    _ = tokio::time::sleep_until(due.unwrap_or_else(Instant::now)), if due.is_some() => break,
                }
            }
        }
        feed.take_tables();
        // Feed wakes coalesce once caught up; a full page still drains the backlog at once.
        next_read = Instant::now() + SNAPSHOT_MIN_INTERVAL;
        retry_at = None;
        expiry = None;
        let (read, packed) = match w.read_posts(served_seq, limit).await {
            Ok(read) => read,
            Err(failure) => {
                let first = delivered_permissions.is_none();
                match failure {
                    ReadFailure::Transient(outcome) if first => return outcome,
                    ReadFailure::Transient(_) => {
                        backlog = false;
                        retry_at = Some(Instant::now() + RETRY_AFTER);
                        continue;
                    }
                    ReadFailure::Refusal(outcome) if first => return outcome,
                    // A room deleted under an open watch ends it normally.
                    ReadFailure::Refusal(HandlerOutcome::Error { code, .. })
                        if code == "not_found" =>
                    {
                        return HandlerOutcome::Streamed
                    }
                    ReadFailure::Refusal(outcome) => return outcome,
                }
            }
        };
        expiry = read.extras.expires_at;
        let permissions = (read.can_post.clone(), read.can_ack.clone());
        // A shared Seat changes a member's address without appending an event.
        // Even a coalesced page of new posts doesn't include the new member
        // snapshot. Previously served events keep their original addresses.
        let seat_rekeyed = delivered_seats.as_ref().is_some_and(|previous| {
            previous.iter().any(|(agent, identity)| {
                read.agent_seats
                    .get(agent)
                    .is_some_and(|current| current != identity)
            })
        });
        let notice = match packed {
            Some(PostNotice {
                body,
                served,
                backlog: more,
            }) => {
                served_seq = served;
                backlog = more;
                Some(if seat_rekeyed {
                    posts_resync(served_seq, &read)
                } else {
                    body
                })
            }
            None => {
                backlog = false;
                if delivered_seats
                    .as_ref()
                    .is_some_and(|previous| *previous != read.agent_seats)
                {
                    Some(posts_resync(served_seq, &read))
                } else {
                    // The app's permissions and pending/hub state come from its
                    // own earlier read, which this watch never saw. The first
                    // read is sent even with no events, so whatever changed
                    // between that read and this one replaces the app's copy.
                    let changed = delivered_permissions
                        .as_ref()
                        .is_none_or(|delivered| *delivered != permissions)
                        || read.extras.visible_changed(&delivered_extras);
                    changed.then(|| {
                        let notice = posts_changes(&[], served_seq, &read);
                        if encode(&notice).len() > NOTICE_BOUND {
                            posts_resync(served_seq, &read)
                        } else {
                            notice
                        }
                    })
                }
            }
        };
        if notice.is_some() {
            delivered_permissions = Some(permissions);
            delivered_extras = read.extras;
            delivered_seats = Some(read.agent_seats);
        }
        if let Some(notice) = notice {
            if w.emit(encode(&notice)).await.is_err() {
                return HandlerOutcome::Streamed;
            }
        }
    }
}
