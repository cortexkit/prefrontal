use super::{RoomIdentity, RoomKind, RoomMemberRecord};

/// The already-loaded facts about one room post needed by cadence decisions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CadencePost<'a> {
    pub seq: i64,
    pub author: &'a RoomIdentity,
    pub author_is_chair: bool,
    pub room_mode: RoomKind,
    /// Only the immediate parent author is addressed by a channel reply.
    pub reply_to_author: Option<&'a RoomIdentity>,
    pub text: &'a str,
    /// The transitive root for a reply, or `None` for a root post.
    pub thread_root: Option<i64>,
    pub urgent: bool,
}

/// A membership paired with the result of its already-completed registry lookup.
#[derive(Debug, Clone, Copy)]
pub struct CadenceMember<'a> {
    pub record: &'a RoomMemberRecord,
    pub resolves_to_live_agent: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Addressing {
    Addressed {
        mention: bool,
        thread_root: Option<i64>,
    },
    /// A channel broadcast is addressed, but cannot open a turn without urgency.
    Broadcast,
    Unaddressed,
}

impl Addressing {
    pub fn is_addressed(self) -> bool {
        self != Self::Unaddressed
    }

    pub fn wakes(self, urgent: bool) -> bool {
        matches!(self, Self::Addressed { .. }) || (self == Self::Broadcast && urgent)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CadencePolicy {
    pub min_interval_ms: i64,
    pub debounce_ms: i64,
    pub debounce_cap_ms: i64,
}

/// The fixed room-post policy ladder. Variant order matches evaluation order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LadderStep {
    QuietWindowFold,
    MinIntervalFold,
    Wake,
    UnaddressedFold,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FoldAttachment {
    AttachFolds,
    LeaveOpen,
}

/// An evaluator for the quiet-window representation already used by wake policy.
///
/// The module adapter should delegate to its IANA-zone evaluator rather than
/// interpreting stored `HH:MM` values again in this pure crate.
pub trait QuietWindowEvaluator {
    fn enclosing_window_end(&self, instant_ms: i64) -> Option<i64>;
}

impl<F> QuietWindowEvaluator for F
where
    F: Fn(i64) -> Option<i64>,
{
    fn enclosing_window_end(&self, instant_ms: i64) -> Option<i64> {
        self(instant_ms)
    }
}

/// Whether `text` addresses the whole room with `@all`.
pub fn mentions_everyone(text: &str) -> bool {
    mention_names(text).any(|name| name.eq_ignore_ascii_case("all"))
}

/// Mention spans are shared with the apps, including Markdown exclusions.
fn mention_names(text: &str) -> impl Iterator<Item = String> {
    occipital_refs::references(text, &occipital_refs::Project { repository: None })
        .into_iter()
        .filter(|reference| reference.kind == occipital_refs::MENTION)
        .map(|reference| reference.target)
}

/// Detect the broadcast mention using the same references the apps draw as chips.
pub fn contains_all_mention(text: &str) -> bool {
    mention_names(text).any(|name| name.eq_ignore_ascii_case("all"))
}

impl CadencePost<'_> {
    /// Resolve broadcast and member names together over eligible post-time members.
    /// Duplicate canonical names are ambiguous, so they do not address either seat.
    pub fn canonical_mentions(&self, members: &[&RoomMemberRecord]) -> (Vec<RoomIdentity>, bool) {
        self.canonical_mentions_with(members, |name| Some(name.to_lowercase()))
    }

    /// Resolve shared mention spans with the registry's canonical normalizer.
    /// Callers supply eligible members with current registry names projected into
    /// `display_name` for agents, and room display names for other members.
    pub fn canonical_mentions_with(
        &self,
        members: &[&RoomMemberRecord],
        normalize: impl Fn(&str) -> Option<String>,
    ) -> (Vec<RoomIdentity>, bool) {
        let mut mentioned = Vec::new();
        let mut broadcast = false;
        let canonical_members = members
            .iter()
            .filter_map(|member| {
                let canonical = normalize(member.display_name.as_deref()?)?;
                (!canonical.is_empty()).then_some((canonical, &member.identity))
            })
            .collect::<Vec<_>>();
        for name in mention_names(self.text) {
            if name.eq_ignore_ascii_case("all") {
                broadcast = true;
                continue;
            }
            let Some(canonical) = normalize(&name) else {
                continue;
            };
            let mut matches = canonical_members
                .iter()
                .filter(|(name, _)| *name == canonical)
                .map(|(_, identity)| *identity);
            if let Some(identity) = matches.next() {
                if !matches.any(|other| other != identity) && !mentioned.contains(identity) {
                    mentioned.push(identity.clone());
                }
            }
        }
        (mentioned, broadcast)
    }

    /// Use the canonical post-time mention fact without parsing the text again.
    pub fn addressing_with_mention(
        &self,
        member: &CadenceMember<'_>,
        participants: &[RoomIdentity],
        mode: RoomKind,
        mention: bool,
        broadcast: bool,
    ) -> Addressing {
        addressing_fact(self, member, participants, mode, mention, broadcast)
    }
}

/// Decide whether a post addresses one already-loaded room membership.
///
/// Individual mentions match `RoomMemberRecord::display_name`, because the room
/// store projects the live registry name into that field. `agent_id` is used for
/// eligibility, not mention text: it is the durable registry key and is not the
/// user-facing registry name. The explicit live-resolution bit keeps stale agent
/// rows and residence-only memberships out of the wake plane.
pub fn addressing(
    post: &CadencePost<'_>,
    member: &CadenceMember<'_>,
    thread_participants: &[RoomIdentity],
    room_mode: RoomKind,
) -> Addressing {
    let (mentions, all) = post.canonical_mentions(&[member.record]);
    addressing_fact(
        post,
        member,
        thread_participants,
        room_mode,
        mentions.contains(&member.record.identity),
        all,
    )
}

fn addressing_fact(
    post: &CadencePost<'_>,
    member: &CadenceMember<'_>,
    thread_participants: &[RoomIdentity],
    room_mode: RoomKind,
    mention: bool,
    broadcast: bool,
) -> Addressing {
    if member.record.agent_id.as_deref().is_none_or(str::is_empty) || !member.resolves_to_live_agent
    {
        return Addressing::Unaddressed;
    }
    addressing_rules(
        post,
        &member.record.identity,
        thread_participants,
        room_mode,
        mention,
        broadcast,
    )
}

/// Channel replies address only their immediate parent author. Meetings retain
/// thread-wide addressing and chair roots; authors never address themselves.
fn addressing_rules(
    post: &CadencePost<'_>,
    identity: &RoomIdentity,
    thread_participants: &[RoomIdentity],
    room_mode: RoomKind,
    mention: bool,
    broadcast: bool,
) -> Addressing {
    if post.author == identity {
        return Addressing::Unaddressed;
    }
    let thread_participant = room_mode == RoomKind::Meeting
        && post.thread_root.is_some()
        && thread_participants
            .iter()
            .any(|participant| participant == identity);
    let meeting_chair_root =
        post.thread_root.is_none() && post.author_is_chair && room_mode == RoomKind::Meeting;
    let direct_reply = room_mode == RoomKind::Channel && post.reply_to_author == Some(identity);

    if mention
        || direct_reply
        || thread_participant
        || meeting_chair_root
        || (broadcast && room_mode == RoomKind::Meeting)
    {
        Addressing::Addressed {
            mention: mention || (broadcast && room_mode == RoomKind::Meeting),
            thread_root: post.thread_root,
        }
    } else if broadcast {
        Addressing::Broadcast
    } else {
        Addressing::Unaddressed
    }
}

pub fn ladder_step(
    addressing: Addressing,
    post: &CadencePost<'_>,
    policy: &CadencePolicy,
    quiet_window_active: bool,
    last_room_post_wake_at: Option<i64>,
    now: i64,
) -> LadderStep {
    if post.room_mode == RoomKind::Channel && post.urgent && addressing.is_addressed() {
        return LadderStep::Wake;
    }
    if quiet_window_active {
        return LadderStep::QuietWindowFold;
    }
    if matches!(addressing, Addressing::Addressed { .. })
        && policy.min_interval_ms > 0
        && last_room_post_wake_at
            .is_some_and(|last| last.saturating_add(policy.min_interval_ms) > now)
    {
        return LadderStep::MinIntervalFold;
    }
    if matches!(addressing, Addressing::Addressed { .. }) {
        LadderStep::Wake
    } else {
        LadderStep::UnaddressedFold
    }
}

/// Whether a held fold may become due and be delivered as a wake of its own.
///
/// A channel fold that holds only unaddressed posts never does: in a wide
/// channel every post would otherwise cost every member a full turn for
/// nothing actionable. It rides along with the member's next wake for any
/// other reason, and the posts stay readable through `room_wait`. A fold with
/// at least one addressed post (held by quiet hours or the minimum
/// interval) and every meeting fold keep flushing at their deadline.
///
/// The decision is made from the room mode and the fold's addressed count at
/// delivery time, so folds opened before this rule existed follow it too.
pub fn fold_flushes_on_its_own(room_mode: RoomKind, addressed_count: i64) -> bool {
    room_mode != RoomKind::Channel || addressed_count > 0
}

pub fn flush_deadline(fold_opened_at: i64, policy: &CadencePolicy) -> i64 {
    fold_opened_at.saturating_add(policy.debounce_ms.min(policy.debounce_cap_ms))
}

/// Return the deadline, or the close of every quiet window enclosing it.
///
/// The close instant is re-evaluated because adjacent or overlapping policy
/// windows must not create a delivery instant that is still quiet.
pub fn deliverable_at<W>(deadline: i64, quiet_windows: &[W]) -> i64
where
    W: QuietWindowEvaluator,
{
    let mut delivery = deadline;
    loop {
        let next = quiet_windows
            .iter()
            .filter_map(|window| window.enclosing_window_end(delivery))
            .filter(|end| *end > delivery)
            .max();
        match next {
            Some(end) => delivery = end,
            None => return delivery,
        }
    }
}

/// A wake attaches live folds exactly when its delivery instant is not quiet.
pub fn fold_attachment(_delivery_instant: i64, quiet_window_active: bool) -> FoldAttachment {
    if quiet_window_active {
        FoldAttachment::LeaveOpen
    } else {
        FoldAttachment::AttachFolds
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rooms::{RoomMemberRole, RoomRsvp};

    const MINUTE: i64 = 60_000;
    const HOUR: i64 = 60 * MINUTE;

    #[derive(Clone, Copy)]
    struct FixedWindow {
        start: i64,
        end: i64,
    }

    impl QuietWindowEvaluator for FixedWindow {
        fn enclosing_window_end(&self, instant_ms: i64) -> Option<i64> {
            (self.start..self.end)
                .contains(&instant_ms)
                .then_some(self.end)
        }
    }

    fn identity(name: &str) -> RoomIdentity {
        RoomIdentity::new("opencode", name)
    }

    fn member_record(name: &str, display_name: Option<&str>) -> RoomMemberRecord {
        RoomMemberRecord {
            room_id: "room-1".to_owned(),
            identity: identity(name),
            agent_id: Some(format!("agent-{name}")),
            display_name: display_name.map(str::to_owned),
            role: RoomMemberRole::Member,
            rsvp: RoomRsvp::Accepted,
            ack_cursor: 0,
            signal_watermark: 0,
            served_seq: 0,
            last_route: None,
            created_at: 0,
            updated_at: 0,
        }
    }

    fn post<'a>(author: &'a RoomIdentity, text: &'a str) -> CadencePost<'a> {
        CadencePost {
            seq: 9,
            author,
            author_is_chair: false,
            room_mode: RoomKind::Channel,
            reply_to_author: None,
            text,
            thread_root: None,
            urgent: false,
        }
    }

    fn policy() -> CadencePolicy {
        CadencePolicy {
            min_interval_ms: 0,
            debounce_ms: 30 * MINUTE,
            debounce_cap_ms: HOUR,
        }
    }

    fn addressed() -> Addressing {
        Addressing::Addressed {
            mention: true,
            thread_root: None,
        }
    }

    #[test]
    fn channel_reply_addresses_only_the_immediate_parent_author() {
        let author = identity("author");
        let target = member_record("target", Some("PINE"));
        let member = CadenceMember {
            record: &target,
            resolves_to_live_agent: true,
        };
        let mut reply = post(&author, "status update");
        reply.thread_root = Some(3);

        assert_eq!(
            addressing(&reply, &member, &[], RoomKind::Channel),
            Addressing::Unaddressed
        );
        assert_eq!(
            addressing(
                &reply,
                &member,
                std::slice::from_ref(&target.identity),
                RoomKind::Channel,
            ),
            Addressing::Unaddressed
        );
        reply.reply_to_author = Some(&target.identity);
        assert_eq!(
            addressing(&reply, &member, &[], RoomKind::Channel),
            Addressing::Addressed {
                mention: false,
                thread_root: Some(3),
            }
        );
    }

    #[test]
    fn all_mention_helper_matches_room_parser_token_boundaries() {
        let author = identity("author");
        for (text, expected) in [
            ("@all", true),
            ("hi @all.", true),
            ("\n@ALL!", true),
            (".@all", true),
            ("@allison", false),
            ("robin@all.example.com", false),
            ("word@all", false),
            ("_@all", false),
            ("é@all", false),
            ("@all-ops", false),
            ("@all_ops", false),
            ("@allé", false),
            ("@all\u{301}", true),
            ("`@all`", false),
            ("```\n@all\n```", false),
            ("[@all](https://example.com)", false),
            (
                "[@all][broadcast]\n\n[broadcast]: https://example.com",
                false,
            ),
            ("[broadcast]: https://example.com \"@all\"", false),
            ("<b title=\"@all\">", false),
            ("<https://example.com/@all>", false),
            ("https://example.com/@all", false),
        ] {
            assert_eq!(contains_all_mention(text), expected, "helper: {text}");
            assert_eq!(
                post(&author, text).canonical_mentions(&[]).1,
                expected,
                "room parser: {text}"
            );
        }
    }

    /// Normalization visits names and shared mention spans, not trailing prose.
    #[test]
    fn mention_matching_normalizes_only_member_names_and_mention_spans() {
        use std::cell::Cell;
        let author = identity("author");
        let alice = member_record("alice", Some("alice"));
        let strasse = member_record("strasse", Some("stra\u{df}e"));
        let two_words = member_record("two", Some("two words"));
        let members = [&alice, &strasse, &two_words];
        let text = format!("@alice @STRASSE @two words {}", "word ".repeat(2_048));
        let post = post(&author, &text);
        let input_bytes = Cell::new(0usize);
        let counting = |name: &str| {
            input_bytes.set(input_bytes.get() + name.len());
            (name.trim() == name).then(|| {
                name.chars()
                    .flat_map(|c| match c {
                        '\u{df}' => "ss".chars().collect::<Vec<_>>(),
                        c => c.to_lowercase().collect(),
                    })
                    .collect::<String>()
            })
        };
        let (mentioned, broadcast) = post.canonical_mentions_with(&members, counting);
        assert_eq!(
            mentioned,
            vec![alice.identity.clone(), strasse.identity.clone()]
        );
        assert!(!broadcast);
        assert_eq!(
            input_bytes.get(),
            ["alice", "straße", "two words", "alice", "STRASSE", "two"]
                .iter()
                .map(|name| name.len())
                .sum::<usize>()
        );
    }

    #[test]
    fn code_span_mention_does_not_address_member() {
        let author = identity("author");
        let target = member_record("meadow", Some("MEADOW"));
        let member = CadenceMember {
            record: &target,
            resolves_to_live_agent: true,
        };
        assert_eq!(
            addressing(&post(&author, "`@MEADOW`"), &member, &[], RoomKind::Channel),
            Addressing::Unaddressed
        );
    }

    #[test]
    fn mention_uses_registry_display_name_and_marks_reply_root() {
        let author = identity("author");
        let target = member_record("target", Some("PINE"));
        let member = CadenceMember {
            record: &target,
            resolves_to_live_agent: true,
        };
        let mut reply = post(&author, "can @pine review this?");
        reply.thread_root = Some(3);

        assert_eq!(
            addressing(&reply, &member, &[], RoomKind::Channel),
            Addressing::Addressed {
                mention: true,
                thread_root: Some(3),
            }
        );
        reply.text = "robin@example.com is not a mention";
        assert_eq!(
            addressing(&reply, &member, &[], RoomKind::Channel),
            Addressing::Unaddressed
        );
    }

    #[test]
    fn chair_root_addresses_a_meeting_but_not_a_channel() {
        let chair = identity("chair");
        let target = member_record("target", Some("PINE"));
        let member = CadenceMember {
            record: &target,
            resolves_to_live_agent: true,
        };
        let mut root = post(&chair, "agenda");
        root.author_is_chair = true;

        assert_eq!(
            addressing(&root, &member, &[], RoomKind::Meeting),
            Addressing::Addressed {
                mention: false,
                thread_root: None,
            }
        );
        assert_eq!(
            addressing(&root, &member, &[], RoomKind::Channel),
            Addressing::Unaddressed
        );
    }

    #[test]
    fn addressing_skips_author_and_members_without_live_agents() {
        let author = identity("target");
        let mut target = member_record("target", Some("PINE"));
        let root = post(&author, "@all");
        let own_member = CadenceMember {
            record: &target,
            resolves_to_live_agent: true,
        };
        assert_eq!(
            addressing(&root, &own_member, &[], RoomKind::Channel),
            Addressing::Unaddressed
        );

        target.identity = identity("other");
        target.agent_id = None;
        let residence_only = CadenceMember {
            record: &target,
            resolves_to_live_agent: true,
        };
        assert_eq!(
            addressing(&root, &residence_only, &[], RoomKind::Channel),
            Addressing::Unaddressed
        );

        target.agent_id = Some("agent-other".to_owned());
        let stale_registry_member = CadenceMember {
            record: &target,
            resolves_to_live_agent: false,
        };
        assert_eq!(
            addressing(&root, &stale_registry_member, &[], RoomKind::Channel),
            Addressing::Unaddressed
        );
    }

    #[test]
    fn urgent_addressed_channel_posts_wake_without_waiting_for_quiet_or_pacing() {
        let chair = identity("chair");
        let mut urgent = post(&chair, "urgent");
        urgent.room_mode = RoomKind::Channel;
        urgent.urgent = true;
        let mut policy = policy();
        policy.min_interval_ms = 10_000;

        assert_eq!(
            ladder_step(addressed(), &urgent, &policy, true, Some(999), 1_000),
            LadderStep::Wake
        );
    }

    #[test]
    fn ladder_step_3_quiet_window_holds_an_addressed_post() {
        let author = identity("author");
        assert_eq!(
            ladder_step(
                addressed(),
                &post(&author, "hello"),
                &policy(),
                true,
                None,
                1_000,
            ),
            LadderStep::QuietWindowFold
        );
    }

    #[test]
    fn ladder_step_4_min_interval_holds_only_recent_addressed_posts() {
        let author = identity("author");
        let mut policy = policy();
        policy.min_interval_ms = 500;
        assert_eq!(
            ladder_step(
                addressed(),
                &post(&author, "hello"),
                &policy,
                false,
                Some(750),
                1_000,
            ),
            LadderStep::MinIntervalFold
        );
    }

    #[test]
    fn ladder_step_5_wakes_an_unheld_addressed_post() {
        let author = identity("author");
        assert_eq!(
            ladder_step(
                addressed(),
                &post(&author, "hello"),
                &policy(),
                false,
                None,
                1_000,
            ),
            LadderStep::Wake
        );
    }

    #[test]
    fn ladder_step_6_folds_an_unaddressed_post() {
        let author = identity("author");
        assert_eq!(
            ladder_step(
                Addressing::Unaddressed,
                &post(&author, "hello"),
                &policy(),
                false,
                None,
                1_000,
            ),
            LadderStep::UnaddressedFold
        );
    }

    #[test]
    fn quiet_deadlines_are_not_paused_inside_the_window() {
        let policy = policy();
        let p_deadline = flush_deadline(22 * HOUR, &policy);
        let q_deadline = flush_deadline(21 * HOUR + 50 * MINUTE, &policy);
        let r_deadline = flush_deadline(21 * HOUR, &policy);
        assert_eq!(p_deadline, 22 * HOUR + 30 * MINUTE);
        assert_eq!(q_deadline, 22 * HOUR + 20 * MINUTE);
        assert_eq!(r_deadline, 21 * HOUR + 30 * MINUTE);

        let overnight_window = FixedWindow {
            start: 22 * HOUR,
            end: 24 * HOUR,
        };
        assert_eq!(
            (
                deliverable_at(p_deadline, &[overnight_window]),
                deliverable_at(q_deadline, &[overnight_window]),
                deliverable_at(r_deadline, &[overnight_window]),
            ),
            (24 * HOUR, 24 * HOUR, r_deadline)
        );
    }

    #[test]
    fn deliverable_deadline_crosses_adjacent_quiet_windows() {
        let windows = [
            FixedWindow {
                start: 100,
                end: 200,
            },
            FixedWindow {
                start: 200,
                end: 300,
            },
        ];

        assert_eq!(deliverable_at(150, &windows), 300);
    }

    #[test]
    fn noon_wake_attaches_folds_regardless_of_break_through() {
        assert_eq!(
            fold_attachment(12 * HOUR, false),
            FoldAttachment::AttachFolds
        );
    }

    #[test]
    fn in_window_wake_leaves_every_fold_open() {
        assert_eq!(
            fold_attachment(22 * HOUR + 30 * MINUTE, true),
            FoldAttachment::LeaveOpen
        );
    }

    #[test]
    fn only_unaddressed_channel_folds_wait_for_another_wake() {
        assert!(!fold_flushes_on_its_own(RoomKind::Channel, 0));
        assert!(fold_flushes_on_its_own(RoomKind::Channel, 1));
        assert!(fold_flushes_on_its_own(RoomKind::Meeting, 0));
        assert!(fold_flushes_on_its_own(RoomKind::Meeting, 2));
    }
}
