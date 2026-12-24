use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use prefrontal_core::peer_messages::types::{EnqueueMessageInput, PeerMessageUrgency};
use prefrontal_core::rooms::types::{
    RoomEventKind, RoomEventRecord, RoomIdentity, RoomKind, RoomMemberRecord, RoomMemberRole,
    RoomSnapshot,
};
use serde_json::Value;

use crate::core_context::CoreContext;
use crate::op_error::ManagerOpError;

const BOARD_OWNER_HARNESS: &str = "opencode";
static ROOM_HINT_RETIRE_SEQ: AtomicU64 = AtomicU64::new(1);

/// Owns room hints and handles room membership lookups and notices.
pub struct RoomService {
    ctx: Arc<CoreContext>,
    /// Coalesced lossy room-event hints, keyed by target member and room. The transcript cursor is
    /// the durable reliability layer; this map only bounds in-process push pressure.
    room_hints: Arc<Mutex<HashMap<RoomHintKey, RoomHint>>>,
    retired_room_hint_watermarks: Arc<Mutex<HashMap<RoomHintKey, RetiredRoomHint>>>,
}

impl RoomService {
    pub fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.collection("rooms.hints", &self.room_hints);
        report.collection("rooms.retired_hints", &self.retired_room_hint_watermarks);
    }
}

impl RoomService {
    pub fn new(ctx: Arc<CoreContext>) -> Self {
        Self {
            ctx,
            room_hints: Arc::new(Mutex::new(HashMap::new())),
            retired_room_hint_watermarks: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn room_hint_key_for_tests(
        &self,
        member: &RoomIdentity,
        room_id: &str,
    ) -> Result<RoomHintKey, String> {
        self.room_hint_key(member, room_id)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn room_hints_for_tests(&self) -> &Mutex<HashMap<RoomHintKey, RoomHint>> {
        &self.room_hints
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn retired_room_hint_watermarks_for_tests(
        &self,
    ) -> &Mutex<HashMap<RoomHintKey, RetiredRoomHint>> {
        &self.retired_room_hint_watermarks
    }

    /// Resolve the key a member's hints and waiters are filed under. A store
    /// error is returned, not replaced by the member's external key: hints for
    /// a registered agent are filed under its agent id, so a waiter parked
    /// under a guessed external key would never be woken.
    fn room_hint_key(&self, member: &RoomIdentity, room_id: &str) -> Result<RoomHintKey, String> {
        #[cfg(any(test, feature = "test-support"))]
        room_hint_resolution_probe::observe(&self.room_hints);
        let resolved = self
            .ctx
            .store
            .resolve_room_member(room_id, member)
            .map_err(|error| format!("room member resolution failed: {error}"))?;
        let member = match resolved {
            Some(member) => match member.agent_id {
                Some(agent_id) => RoomHintMemberKey::Agent(agent_id),
                None => RoomHintMemberKey::External(member.identity),
            },
            None => RoomHintMemberKey::External(member.clone()),
        };
        Ok(RoomHintKey {
            member,
            room_id: room_id.to_string(),
        })
    }

    /// The channel members a channel-mode event hints: those whose resolved key
    /// matches the resolved key of an entered member. The result depends only on
    /// the snapshot, so it is resolved once per delivery, before any hint lock
    /// is taken.
    fn entered_channel_members<'a>(
        &self,
        snapshot: &'a RoomSnapshot,
    ) -> Result<Vec<&'a RoomMemberRecord>, String> {
        let room_id = &snapshot.room.room_id;
        let entered = snapshot
            .entered_members
            .iter()
            .map(|entered| Ok(self.room_hint_key(entered, room_id)?.member))
            .collect::<Result<std::collections::HashSet<_>, String>>()?;
        let mut members = Vec::new();
        for member in &snapshot.members {
            if entered.contains(&self.room_hint_key(&member.identity, room_id)?.member) {
                members.push(member);
            }
        }
        Ok(members)
    }

    /// Retire a member's hint up to `watermark_seq`. A failed member resolution
    /// is returned and nothing is retired, rather than retiring a guessed key.
    pub fn retire_room_hint(
        &self,
        member: &RoomIdentity,
        room_id: &str,
        watermark_seq: i64,
    ) -> Result<(), String> {
        const RETIRED_WATERMARK_CAP: usize = 1024;
        let key = self.room_hint_key(member, room_id)?;
        let mut hints = self.room_hints.lock().expect("room hints poisoned");
        let mut retired = self
            .retired_room_hint_watermarks
            .lock()
            .expect("retired room hints poisoned");
        if hints
            .get(&key)
            .is_some_and(|hint| hint.seq <= watermark_seq)
        {
            hints.remove(&key);
        } else if let Some(hint) = hints.get_mut(&key) {
            hint.retired_seq = hint.retired_seq.max(watermark_seq);
        }
        retired
            .entry(key)
            .and_modify(|watermark| {
                watermark.seq = watermark.seq.max(watermark_seq);
                watermark.retired_at = ROOM_HINT_RETIRE_SEQ.fetch_add(1, Ordering::Relaxed);
            })
            .or_insert(RetiredRoomHint {
                seq: watermark_seq,
                retired_at: ROOM_HINT_RETIRE_SEQ.fetch_add(1, Ordering::Relaxed),
            });
        if retired.len() > RETIRED_WATERMARK_CAP {
            if let Some(oldest_key) = retired
                .iter()
                .min_by_key(|(_, watermark)| watermark.retired_at)
                .map(|(key, _)| key.clone())
            {
                retired.remove(&oldest_key);
            }
        }
        Ok(())
    }

    pub fn outstanding_room_hint_count(&self) -> usize {
        let hints = self.room_hints.lock().expect("room hints poisoned");
        hints
            .values()
            .filter(|hint| hint.seq > hint.retired_seq && !hint.last_route.is_empty())
            .count()
    }

    /// Record a hint (and wake a parked waiter) for every member each
    /// actionable event targets. A failed channel-member resolution records
    /// nothing and is returned: the room stream delivery path then negatively
    /// acknowledges, so the redelivered events are recorded under the right
    /// keys instead of guessed ones.
    pub fn record_room_hints(
        &self,
        snapshot: &RoomSnapshot,
        events: &[RoomEventRecord],
    ) -> Result<(), String> {
        let Some(room_id) = events.first().map(|event| event.room_id.clone()) else {
            return Ok(());
        };
        let chair = snapshot
            .members
            .iter()
            .find(|member| member.role == RoomMemberRole::Chair);
        // Channel targets come from the store, so resolve them before taking
        // the hint locks, and only when some event can use them.
        let channel_targets = if snapshot.room.mode == RoomKind::Channel
            && events
                .iter()
                .any(|event| room_event_is_actionable_in_mode(snapshot.room.mode, event.kind))
        {
            self.entered_channel_members(snapshot)?
        } else {
            Vec::new()
        };
        let mut hints = self.room_hints.lock().expect("room hints poisoned");
        let mut retired = self
            .retired_room_hint_watermarks
            .lock()
            .expect("retired room hints poisoned");
        for event in events {
            let actionable = room_event_is_actionable_in_mode(snapshot.room.mode, event.kind);
            let targets: Vec<&RoomMemberRecord> = if !actionable {
                Vec::new()
            } else if snapshot.room.mode == RoomKind::Channel {
                channel_targets.clone()
            } else if matches!(event.kind, RoomEventKind::Signal | RoomEventKind::PollVote) {
                chair.into_iter().collect()
            } else {
                snapshot.members.iter().collect()
            };
            for member in targets {
                let key = RoomHintKey {
                    member: match &member.agent_id {
                        Some(agent_id) => RoomHintMemberKey::Agent(agent_id.clone()),
                        None => RoomHintMemberKey::External(member.identity.clone()),
                    },
                    room_id: room_id.clone(),
                };
                let durable_seq = member.served_seq.max(member.ack_cursor);
                let retired_seq = retired
                    .get(&key)
                    .map(|watermark| watermark.seq)
                    .unwrap_or(0)
                    .max(durable_seq);
                if retired
                    .get(&key)
                    .is_some_and(|watermark| event.seq > watermark.seq)
                {
                    retired.remove(&key);
                }
                if event.seq <= retired_seq {
                    continue;
                }

                let Some(route) = member.last_route.as_ref().filter(|route| !route.is_empty())
                else {
                    continue;
                };
                let hint = hints.entry(key).or_insert(RoomHint {
                    seq: 0,
                    retired_seq,
                    last_route: String::new(),
                });
                if event.seq < hint.seq {
                    continue;
                }
                hint.seq = event.seq;
                hint.last_route = route.clone();
            }
        }
        drop(retired);
        drop(hints);
        Ok(())
    }

    pub fn enqueue_room_invite_notices(
        &self,
        caller: &RoomIdentity,
        snapshot: &RoomSnapshot,
        events: &[RoomEventRecord],
    ) {
        let mut invites = events
            .iter()
            .filter(|event| event.kind == RoomEventKind::Invite)
            .peekable();
        if invites.peek().is_none() {
            return;
        }
        let from_name = if caller == &prefrontal_core_store::operator_identity() {
            snapshot
                .members
                .iter()
                .find(|member| &member.identity == caller)
                .and_then(|member| member.display_name.as_deref())
                .unwrap_or(&caller.session_id)
        } else {
            &caller.session_id
        };
        for event in invites {
            let Some(event_target) = room_event_target(&event.body) else {
                continue;
            };
            if &event_target == caller {
                continue;
            }
            let member = snapshot
                .members
                .iter()
                .find(|member| member.identity == event_target);
            // Room events retain the residence that was seated, but a stable
            // member is contacted at its CURRENT registry residence. This lookup
            // belongs at enqueue time so a rotation between invitation and the
            // delivery sweep cannot strand the notice at the historical session.
            let prior_member = if member.is_none() {
                match self
                    .ctx
                    .store
                    .room_member_agent_by_prior_address(&snapshot.room.room_id, &event_target)
                {
                    Ok(agent_id) => agent_id,
                    Err(error) => {
                        tracing::error!(room_id = %snapshot.room.room_id, %error, "room invite seat lookup failed");
                        continue;
                    }
                }
            } else {
                None
            };
            let recipient = member
                .and_then(|m| m.agent_id.as_deref())
                .or(prior_member.as_deref());
            let target = if let Some(agent_id) = recipient {
                // After a move, the former holder can still have the old session on record.
                match self.ctx.store.agent_held_here(agent_id) {
                    Ok(true) => {}
                    Ok(false) => continue,
                    Err(error) => {
                        tracing::error!(agent_id, %error, "room invite residence lookup failed");
                        continue;
                    }
                }
                match crate::agent_registry_ops::resolve_addressed_agent_id(
                    &self.ctx.store,
                    agent_id,
                ) {
                    Ok(agent) => agent.identity,
                    Err(error)
                        if matches!(
                            error.code,
                            "residence_unavailable" | "unknown_agent" | "gone"
                        ) =>
                    {
                        continue
                    }
                    Err(error) => {
                        tracing::error!(agent_id, error = %error.message, "room invite recipient lookup failed");
                        continue;
                    }
                }
            } else {
                // A session-only invite can be delivered locally, but it does not
                // identify a holder to enqueue a notice on a shared-room replica.
                match self.ctx.store.room_uses_hub(&snapshot.room.room_id) {
                    Ok(false) => event_target.clone(),
                    Ok(true) => continue,
                    Err(error) => {
                        tracing::error!(room_id = %snapshot.room.room_id, %error, "room invite route lookup failed");
                        continue;
                    }
                }
            };
            let display = member
                .and_then(|member| member.display_name.clone())
                .unwrap_or_else(|| target.session_id.clone());
            // Recipient identity is copied from its current registry residence.
            let to_directory = String::new();
            // A re-key can change the address but not the invited agent. Hash
            // the invite and recipient together to keep the message ID valid.
            let invite_key = {
                use sha2::{Digest, Sha256};
                let mut hasher = Sha256::new();
                hasher.update(snapshot.room.room_id.as_bytes());
                hasher.update([0]);
                hasher.update(event.seq.to_le_bytes());
                hasher.update([0]);
                if let Some(agent_id) = recipient {
                    hasher.update(agent_id.as_bytes());
                } else {
                    hasher.update(event_target.harness.as_bytes());
                    hasher.update([0]);
                    hasher.update(event_target.session_id.as_bytes());
                }
                let digest = hasher.finalize();
                let mut hex = String::with_capacity(32);
                for byte in &digest[..16] {
                    hex.push_str(&format!("{byte:02x}"));
                }
                hex
            };
            let input = EnqueueMessageInput {
                reply_to_pmid: None,
                one_way: false,
                // The room event sequence is the logical invitation id.
                // Replaying delivery after a restart must not enqueue a second
                // peer message for the same invite.
                send_id: Some(format!("room-invite-{invite_key}")),
                from_name: from_name.to_owned(),
                from_session_id: caller.session_id.clone(),
                from_harness: Some(caller.harness.clone()),
                to_name: display,
                to_session_id: target.session_id.clone(),
                to_harness: Some(target.harness.clone()),
                to_directory,
                // The bare room id leads the body because the delivery notice
                // truncates previews to 50 chars: a 34-char id survives the cut
                // only in first position, and an invitee that sees a truncated id may
                // guess a wrong room from the peer-message id. The full body carries the exact join call
                // so reading the message is sufficient to act.
                body: format!(
                    "{} invites you: room '{}'. Join and read in one call: room_wait(room_id=\"{}\") - it auto-enters you.",
                    snapshot.room.room_id, snapshot.room.title, snapshot.room.room_id
                ),
                // Medium, not Low: an invite is time-sensitive (meetings carry a
                // start deadline and a quorum that waits on the invitee), and Low
                // delivery parks until the recipient goes idle - a busy fleet never
                // goes idle inside a start window, so every invite to an active
                // seat arrived after the meeting it announced. Medium lands a
                // short notice immediately without interrupting the turn.
                urgency: Some(PeerMessageUrgency::Medium),
                created_at: Some(event.created_at),
            };
            let enqueue = match recipient {
                Some(agent_id) => crate::inbox::family_c::enqueue_room_notice_for_agent(
                    &self.ctx.store,
                    &input,
                    caller,
                    agent_id,
                    None,
                ),
                None => {
                    crate::inbox::family_c::enqueue_room_notice(&self.ctx.store, &input, caller)
                }
            };
            if let Err(e) = enqueue {
                eprintln!(
                    "[rooms] low-urgency invite notice enqueue failed for {}: {e}",
                    target.session_id
                );
            }
        }
    }

    /// Tell each agent the operator removed from a room, once, through the same
    /// peer queue invite notices use. Low urgency: the notice waits for the
    /// agent's next wake digest rather than interrupting it. The removed agent
    /// is no longer in `snapshot`, so its stable id comes from the key its
    /// leave event recorded.
    pub fn enqueue_room_removal_notices(
        &self,
        snapshot: &RoomSnapshot,
        events: &[RoomEventRecord],
    ) {
        let operator = prefrontal_core_store::operator_identity();
        for event in events.iter().filter(|event| {
            event.kind == RoomEventKind::Leave
                && event.body.get("reason").and_then(Value::as_str)
                    == Some(prefrontal_core_store::REMOVED_BY_OPERATOR_REASON)
        }) {
            let Some(agent_id) = event
                .body
                .pointer("/memberKey/agent_id")
                .and_then(Value::as_str)
            else {
                continue;
            };
            let agent = match crate::agent_registry_ops::resolve_addressed_agent_id(
                &self.ctx.store,
                agent_id,
            ) {
                Ok(agent) => agent,
                Err(error) => {
                    eprintln!(
                        "[rooms] resolve removed member {agent_id} before notice enqueue failed: {}",
                        error.message
                    );
                    continue;
                }
            };
            // Hashed for the peer-message id charset, as invite notices are; the
            // room event names the removal, so a redelivered announcement
            // reuses the same send id and enqueues nothing new.
            let removal_key = {
                use sha2::{Digest, Sha256};
                let mut hasher = Sha256::new();
                hasher.update(snapshot.room.room_id.as_bytes());
                hasher.update([0]);
                hasher.update(event.seq.to_le_bytes());
                hasher.update([0]);
                hasher.update(agent_id.as_bytes());
                let digest = hasher.finalize();
                digest[..16]
                    .iter()
                    .map(|byte| format!("{byte:02x}"))
                    .collect::<String>()
            };
            let input = EnqueueMessageInput {
                reply_to_pmid: None,
                one_way: false,
                send_id: Some(format!("room-removal-{removal_key}")),
                from_name: operator.session_id.clone(),
                from_session_id: operator.session_id.clone(),
                from_harness: Some(operator.harness.clone()),
                to_name: agent.name.clone(),
                to_session_id: agent.identity.session_id.clone(),
                to_harness: Some(agent.identity.harness.clone()),
                to_directory: String::new(),
                // The title goes in as invite notices put it; the digest's peer
                // section sanitizes message bodies when it renders them.
                body: format!(
                    "The user removed you from room '{}' ({}). You get no more posts or wakes from it.",
                    snapshot.room.title, snapshot.room.room_id
                ),
                urgency: Some(PeerMessageUrgency::Low),
                created_at: Some(event.created_at),
            };
            if let Err(e) =
                crate::inbox::family_c::enqueue_room_notice(&self.ctx.store, &input, &operator)
            {
                eprintln!(
                    "[rooms] removal notice enqueue failed for {}: {e}",
                    agent.identity.session_id
                );
            }
        }
    }

    pub fn board_room_display_name(
        &self,
        caller_session: Option<&str>,
        caller_harness: Option<&str>,
    ) -> Result<Option<String>, ManagerOpError> {
        let Some(caller_session) = caller_session else {
            return Ok(None);
        };
        let caller = RoomIdentity::new(
            caller_harness.unwrap_or(BOARD_OWNER_HARNESS),
            caller_session,
        );
        let Some(agent) = self
            .ctx
            .store
            .find_live_agent_id_by_residence_session(&caller.harness, &caller.session_id)
            .map_err(ManagerOpError::store)?
        else {
            return Ok(None);
        };
        Ok(self
            .ctx
            .store
            .get_agent_row(&agent)
            .map_err(ManagerOpError::store)?
            .map(|row| row.name)
            .filter(|name| !name.trim().is_empty()))
    }

    pub fn board_room_is_primary_for_session(&self, session_id: &str) -> bool {
        crate::agent_registry_ops::is_primary_board_session(&self.ctx.store, Some(session_id))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum RoomHintMemberKey {
    Agent(String),
    External(RoomIdentity),
}

impl prefrontal_core::held_memory::HeldBytes for RoomHintMemberKey {
    fn held_bytes(&self, meter: &mut prefrontal_core::held_memory::Meter) -> usize {
        match self {
            Self::Agent(agent) => agent.held_bytes(meter),
            Self::External(identity) => prefrontal_core::held_memory::serialized_bytes(identity),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct RoomHintKey {
    pub member: RoomHintMemberKey,
    pub room_id: String,
}
prefrontal_core::held_bytes!(RoomHintKey { member, room_id });

/// Test-only count of the store resolutions made for room hint keys on the
/// current thread, and of how many of them ran while that thread held the
/// hint map lock. Tests use it to pin how often and under which lock hint
/// recording reads the store.
#[cfg(any(test, feature = "test-support"))]
pub mod room_hint_resolution_probe {
    use std::cell::Cell;
    use std::sync::{Mutex, TryLockError};

    thread_local! {
        static RESOLUTIONS: Cell<(usize, usize)> = const { Cell::new((0, 0)) };
    }

    pub(super) fn observe<T>(hints: &Mutex<T>) {
        let under_hint_lock = matches!(hints.try_lock(), Err(TryLockError::WouldBlock));
        RESOLUTIONS.with(|cell| {
            let (total, locked) = cell.get();
            cell.set((total + 1, locked + usize::from(under_hint_lock)));
        });
    }

    /// Return `(resolutions, resolutions under the hint lock)` and reset both.
    pub fn take() -> (usize, usize) {
        RESOLUTIONS.with(|cell| cell.replace((0, 0)))
    }
}

#[derive(Debug, Clone)]
pub struct RoomHint {
    pub seq: i64,
    pub retired_seq: i64,
    pub last_route: String,
}
prefrontal_core::held_bytes!(RoomHint { last_route });

pub fn room_event_is_actionable_in_mode(mode: RoomKind, kind: RoomEventKind) -> bool {
    match mode {
        RoomKind::Channel => matches!(
            kind,
            RoomEventKind::Post
                | RoomEventKind::Signal
                | RoomEventKind::Joined
                | RoomEventKind::Enter
                | RoomEventKind::Leave
                | RoomEventKind::PollOpen
                | RoomEventKind::PollVote
                | RoomEventKind::PollClose
                | RoomEventKind::Adjourn
        ),
        RoomKind::Meeting | RoomKind::Board => {
            matches!(kind, RoomEventKind::Signal | RoomEventKind::PollVote) || kind.is_beat_anchor()
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct RetiredRoomHint {
    pub seq: i64,
    pub retired_at: u64,
}
prefrontal_core::held_bytes!(none: RetiredRoomHint);

fn room_event_target(body: &Value) -> Option<RoomIdentity> {
    let target = body.get("target")?;
    let harness = target.get("harness")?.as_str()?;
    let session_id = target
        .get("sessionId")
        .or_else(|| target.get("session_id"))?
        .as_str()?;
    Some(RoomIdentity::new(
        harness.to_string(),
        session_id.to_string(),
    ))
}
