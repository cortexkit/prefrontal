//! Step timings for individual room, hub delivery, and board writer holds.

use std::cell::RefCell;
use std::time::{Duration, Instant};

#[derive(Clone, Copy)]
#[repr(usize)]
pub(crate) enum Step {
    Begin,
    RoomCheck,
    DriverBefore,
    Validate,
    History,
    Snapshot,
    Address,
    EventPrep,
    EventInsert,
    PersonMention,
    Announce,
    EventState,
    BoardProject,
    LifecycleWake,
    OperatorRead,
    Obligations,
    Recipients,
    FanoutQueue,
    Reply,
    DriverAfter,
    FanoutLoad,
    Inbox,
    InboxAdmit,
    InboxCount,
    FanoutDequeue,
    FlowAuth,
    FlowLoad,
    FlowEdit,
    BoardLoad,
    BoardValidate,
    BoardBuild,
    Receipt,
    BoardGen,
    Commit,
    Ledger,
    Publish,
    HubApply,
    HubFanout,
    HubReserveSeats,
}

const NAMES: [&str; 39] = [
    "begin",
    "room_check",
    "driver_before",
    "validate",
    "history",
    "snapshot",
    "address",
    "event_prep",
    "event_insert",
    "person_mention",
    "announce",
    "event_state",
    "board_project",
    "lifecycle_wake",
    "operator_read",
    "obligations",
    "recipients",
    "fanout_queue",
    "reply",
    "driver_after",
    "fanout_load",
    "inbox",
    "inbox_admit",
    "inbox_count",
    "fanout_dequeue",
    "flow_auth",
    "flow_load",
    "flow_edit",
    "board_load",
    "board_validate",
    "board_build",
    "receipt",
    "board_gen",
    "commit",
    "ledger",
    "publish",
    "intake_settle",
    "fanout",
    "reserve_seats",
];

struct Timer {
    start: Instant,
    last: Instant,
    current: Step,
    durations: [Duration; NAMES.len()],
    seen: u64,
}

impl Timer {
    fn record(&mut self, now: Instant) {
        let duration = now.duration_since(self.last);
        #[cfg(test)]
        let duration = TEST_HOOK.with_borrow(|hook| {
            hook.as_ref()
                .map_or(duration, |hook| hook.durations[self.current as usize])
        });
        self.durations[self.current as usize] += duration;
        self.seen |= 1 << self.current as usize;
        self.last = now;
    }
}

struct Context {
    label: &'static str,
    room: String,
    agent: Option<String>,
    members: usize,
    timer: Option<Timer>,
    hub: Option<HubDelivery>,
}

struct HubDelivery {
    payload_kind: &'static str,
    history_read: Duration,
}

thread_local! {
    // Store closures are synchronous. The scope follows their thread, not other
    // requests contending for the writer, and starts no timer during lock waits.
    static ACTIVE: RefCell<Option<Context>> = const { RefCell::new(None) };
}

pub(crate) struct Scope(Option<Context>);

impl Scope {
    pub(crate) fn room(room: &str) -> Self {
        Self::new("slow_room_post", room, None)
    }

    pub(crate) fn board(agent: &str) -> Self {
        Self::new("slow_board_write", "unresolved", Some(agent.to_owned()))
    }

    pub(crate) fn hub(
        room: Option<&str>,
        payload_kind: &'static str,
        history_read: Duration,
    ) -> Self {
        let scope = Self::new("slow_hub_delivery", room.unwrap_or("unknown"), None);
        ACTIVE.with_borrow_mut(|active| {
            if let Some(context) = active {
                context.hub = Some(HubDelivery {
                    payload_kind,
                    history_read,
                });
            }
        });
        scope
    }

    fn new(label: &'static str, room: &str, agent: Option<String>) -> Self {
        Self(ACTIVE.replace(Some(Context {
            label,
            room: room.to_owned(),
            agent,
            members: 0,
            timer: None,
            hub: None,
        })))
    }
}

impl Drop for Scope {
    fn drop(&mut self) {
        ACTIVE.set(self.0.take());
    }
}

pub(crate) fn members(members: usize) {
    ACTIVE.with_borrow_mut(|active| {
        if let Some(context) = active {
            context.members = members;
        }
    });
}

pub(crate) fn step(step: Step) {
    ACTIVE.with_borrow_mut(|active| {
        let Some(context) = active else { return };
        // Hub timing groups ordinary room mutation steps under intake/settle.
        // Hub-only markers must not interrupt another writer's step timing.
        let hub_step = matches!(
            step,
            Step::HubApply | Step::HubFanout | Step::HubReserveSeats
        );
        let shared_step = matches!(
            step,
            Step::BoardGen | Step::Commit | Step::Ledger | Step::Publish
        );
        if (context.hub.is_some() && !hub_step && !shared_step)
            || (context.hub.is_none() && hub_step)
        {
            return;
        }
        if let Some(timer) = context.timer.as_mut() {
            timer.record(Instant::now());
            timer.current = step;
        }
    });
}

/// Ends before the connection guard drops, including commit, ledger sampling
/// and change-feed publication, even when the store closure returns an error.
pub(crate) struct Hold;

impl Hold {
    pub(crate) fn start() -> Self {
        ACTIVE.with_borrow_mut(|active| {
            if let Some(context) = active {
                let now = Instant::now();
                context.timer = Some(Timer {
                    start: now,
                    last: now,
                    current: Step::Begin,
                    durations: [Duration::ZERO; NAMES.len()],
                    seen: 0,
                });
            }
        });
        Self
    }
}

impl Drop for Hold {
    fn drop(&mut self) {
        ACTIVE.with_borrow_mut(|active| {
            let Some(context) = active else { return };
            let Some(mut timer) = context.timer.take() else {
                return;
            };
            let now = Instant::now();
            timer.record(now);
            let total = now.duration_since(timer.start);
            #[cfg(test)]
            let total = TEST_HOOK.with_borrow(|hook| {
                if hook.is_some() {
                    timer.durations.iter().sum()
                } else {
                    total
                }
            });
            if context.hub.is_some() {
                if total <= crate::access_timing::LOG_THRESHOLD {
                    return;
                }
            } else if total < Duration::from_millis(500) {
                return;
            }
            use std::fmt::Write;
            let mut line = format!("{} room={}", context.label, context.room.escape_debug());
            if let Some(agent) = &context.agent {
                let _ = write!(line, " agent={}", agent.escape_debug());
            }
            if let Some(hub) = &context.hub {
                let _ = write!(
                    line,
                    " kind={} history_read_ms={}",
                    hub.payload_kind,
                    hub.history_read.as_millis()
                );
            }
            let _ = write!(
                line,
                " members={} total_ms={} steps=",
                context.members,
                total.as_millis()
            );
            let mut separator = "";
            for (index, name) in NAMES.iter().enumerate() {
                if timer.seen & (1 << index) != 0 {
                    let _ = write!(
                        line,
                        "{separator}{name}:{}",
                        timer.durations[index].as_millis()
                    );
                    separator = ",";
                }
            }
            #[cfg(test)]
            TEST_HOOK.with_borrow_mut(|hook| {
                if let Some(hook) = hook {
                    hook.lines.push(line.clone());
                }
            });
            eprintln!("{line}");
        });
    }
}

#[cfg(test)]
struct TestHook {
    durations: [Duration; NAMES.len()],
    lines: Vec<String>,
}

#[cfg(test)]
thread_local! {
    static TEST_HOOK: RefCell<Option<TestHook>> = const { RefCell::new(None) };
}

/// Replace step durations, not database work, and capture the emitted lines.
#[cfg(test)]
pub(crate) fn capture(steps: &[(Step, u64)], f: impl FnOnce()) -> Vec<String> {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            TEST_HOOK.set(None);
        }
    }
    let mut durations = [Duration::ZERO; NAMES.len()];
    for &(step, ms) in steps {
        durations[step as usize] = Duration::from_millis(ms);
    }
    TEST_HOOK.set(Some(TestHook {
        durations,
        lines: Vec::new(),
    }));
    let _reset = Reset;
    f();
    TEST_HOOK.with_borrow_mut(|hook| std::mem::take(&mut hook.as_mut().unwrap().lines))
}
